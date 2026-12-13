import datetime
import os
import pathlib
import shlex
import stat
import urllib.error

import pytest

from dandi_compute_code.backup import _dandi, backup_dandi_blobs, is_embargoed
from dandi_compute_code.backup._checksums import S3Object

_HEAD = 2
_PREFIX = "2ab"

# Stands in for s5cmd. `run` copies each blob of its command file and prints the line s5cmd prints, and `cp`
# prints its arguments. Every call is also appended to S5CMD_CALLS.
_FAKE_S5CMD = """#!/usr/bin/env python3
import os, pathlib, shlex, sys
with open(os.environ["S5CMD_CALLS"], "a") as calls:
    calls.write(shlex.join(sys.argv[1:]) + "\\n")
arguments = sys.argv[1:]
while arguments[0].startswith("--"):
    arguments = arguments[1:] if arguments[0] == "--no-sign-request" else arguments[2:]
if arguments[0] == "run":
    for line in pathlib.Path(arguments[1]).read_text().splitlines():
        _, _, source, destination = shlex.split(line)
        path = pathlib.Path(destination)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(b"x" * int(os.environ["S5CMD_SIZE"]))
        print(f"cp {source} {destination}", flush=True)
"""


@pytest.fixture
def mirror(tmp_path, monkeypatch):
    """A mirror under tmp_path, a fake s5cmd first on PATH, and the ledger of blob copies under tmp_path."""
    from dandi_compute_code.backup import _blob_copies

    monkeypatch.setattr(_dandi, "MIRROR_ROOT", tmp_path / "mirror")
    monkeypatch.setattr(_blob_copies, "BLOB_COPIES_PATH", tmp_path / "blob_copies.tsv")
    monkeypatch.setattr(_dandi, "EVICTION_PLAN_PATH", tmp_path / "eviction_plan.tsv")
    bin_directory = tmp_path / "bin"
    bin_directory.mkdir()
    s5cmd = bin_directory / "s5cmd"
    s5cmd.write_text(_FAKE_S5CMD)
    s5cmd.chmod(s5cmd.stat().st_mode | stat.S_IXUSR)
    monkeypatch.setenv("PATH", f"{bin_directory}{os.pathsep}{os.environ['PATH']}")
    monkeypatch.setenv("S5CMD_CALLS", str(tmp_path / "s5cmd_calls.txt"))
    monkeypatch.setenv("S5CMD_SIZE", "5")
    monkeypatch.setattr(_dandi.tempfile, "tempdir", str(tmp_path / "commands"))
    monkeypatch.setattr(_dandi, "is_embargoed", lambda key: False)
    (tmp_path / "commands").mkdir()
    return tmp_path / "mirror" / "001" / "s3dandiarchive" / "blobs"


def _bucket(objects: dict[str, int]):
    """A stand-in for list_s3_objects over a bucket holding these keys at these sizes, counting its calls."""
    listed = []

    def list_s3_objects(prefix):
        listed.append(prefix)
        return [
            S3Object(key=key, size=size, etag="0" * 32)
            for key, size in sorted(objects.items())
            if key.startswith(prefix)
        ]

    return list_s3_objects, listed


def _s5cmd_calls(tmp_path: pathlib.Path) -> list[list[str]]:
    path = tmp_path / "s5cmd_calls.txt"
    calls = [shlex.split(line) for line in path.read_text().splitlines()] if path.exists() else []
    return calls


def _write(path: pathlib.Path, size: int) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(b"x" * size)


@pytest.mark.ai_generated
def test_only_missing_and_resized_blobs_are_copied(mirror, tmp_path, monkeypatch, capsys):
    same = f"blobs/{_PREFIX}/000/{_PREFIX}00000-same"
    resized = f"blobs/{_PREFIX}/111/{_PREFIX}11111-resized"
    missing = f"blobs/{_PREFIX}/222/{_PREFIX}22222-missing"
    _write(mirror / same.removeprefix("blobs/"), 5)
    _write(mirror / resized.removeprefix("blobs/"), 3)
    gone_from_bucket = mirror / _PREFIX / "333" / f"{_PREFIX}33333-gone"
    _write(gone_from_bucket, 7)
    checksum_cache = mirror / _PREFIX / "000" / f".{_PREFIX}00000-same.checksum"
    _write(checksum_cache, 1)
    list_s3_objects, listed = _bucket({same: 5, resized: 5, missing: 5})
    monkeypatch.setattr(_dandi, "list_s3_objects", list_s3_objects)

    backup_dandi_blobs(_HEAD)

    assert len(listed) == 256
    calls = _s5cmd_calls(tmp_path)
    assert [call[3] for call in calls] == ["run"]
    output = capsys.readouterr().out
    copied = sorted(line.split()[1] for line in output.splitlines() if line.startswith("cp "))
    assert copied == [f"s3://dandiarchive/{resized}", f"s3://dandiarchive/{missing}"]
    assert (mirror / resized.removeprefix("blobs/")).stat().st_size == 5
    assert (mirror / missing.removeprefix("blobs/")).stat().st_size == 5
    assert gone_from_bucket.exists()
    assert checksum_cache.exists()
    ledger_keys = sorted(line.split("\t")[2] for line in (tmp_path / "blob_copies.tsv").read_text().splitlines()[1:])
    assert ledger_keys == [resized, missing]
    assert "listed through 2ff: 3 blobs in the bucket, 2 of them missing from the mirror or of another size" in output


_PLAN_HEADER = "key\tpartition\taction\tsize\tlast_modified\tbytes_sent\tscore\n"


def _plan_row(key: str, action: str) -> str:
    return f"{key}\t001\t{action}\t5\t2021-06-01T00:00:00.000Z\t0\t0\n"


@pytest.mark.ai_generated
def test_blobs_the_eviction_plan_keeps_off_the_mirror_are_not_copied(mirror, tmp_path, monkeypatch, capsys):
    evicted = f"blobs/{_PREFIX}/444/{_PREFIX}44444-evicted"
    skipped = f"blobs/{_PREFIX}/555/{_PREFIX}55555-skipped"
    resized = f"blobs/{_PREFIX}/666/{_PREFIX}66666-resized-but-evicted"
    missing = f"blobs/{_PREFIX}/777/{_PREFIX}77777-missing"
    _write(mirror / resized.removeprefix("blobs/"), 3)
    (tmp_path / "eviction_plan.tsv").write_text(
        _PLAN_HEADER + _plan_row(evicted, "evict") + _plan_row(skipped, "skip") + _plan_row(resized, "evict")
    )
    list_s3_objects, _ = _bucket({evicted: 5, skipped: 5, resized: 5, missing: 5})
    monkeypatch.setattr(_dandi, "list_s3_objects", list_s3_objects)

    backup_dandi_blobs(_HEAD)

    output = capsys.readouterr().out
    copied = [line.split()[1] for line in output.splitlines() if line.startswith("cp ")]
    assert copied == [f"s3://dandiarchive/{missing}"]
    assert not (mirror / evicted.removeprefix("blobs/")).exists()
    assert (mirror / resized.removeprefix("blobs/")).stat().st_size == 3
    assert "4 blobs in the bucket, 1 of them missing from the mirror or of another size, 3 kept off it" in output


@pytest.mark.ai_generated
@pytest.mark.parametrize(("planned_prefix", "expected_calls"), [(_PREFIX, 0), ("2ac", 1)])
def test_a_prefix_that_cannot_be_listed_is_left_alone_when_the_plan_keeps_a_blob_of_it_off(
    mirror, tmp_path, monkeypatch, planned_prefix, expected_calls
):
    (tmp_path / "eviction_plan.tsv").write_text(
        _PLAN_HEADER + _plan_row(f"blobs/{planned_prefix}/444/{planned_prefix}44444-evicted", "evict")
    )

    def list_s3_objects(prefix):
        if prefix == f"blobs/{_PREFIX}/":
            raise urllib.error.URLError("unreachable")
        return []

    monkeypatch.setattr(_dandi, "list_s3_objects", list_s3_objects)

    backup_dandi_blobs(_HEAD)

    assert len(_s5cmd_calls(tmp_path)) == expected_calls


@pytest.mark.ai_generated
def test_blobs_of_every_prefix_go_to_one_run_with_bounded_workers(mirror, tmp_path, monkeypatch):
    keys = [f"blobs/{prefix}/666/{prefix}66666-new" for prefix in ("200", "2ab", "2ff")]
    list_s3_objects, _ = _bucket({key: 5 for key in keys})
    monkeypatch.setattr(_dandi, "list_s3_objects", list_s3_objects)

    backup_dandi_blobs(_HEAD)

    calls = _s5cmd_calls(tmp_path)
    assert [call[:4] for call in calls] == [["--no-sign-request", "--numworkers", str(_dandi.S5CMD_WORKERS), "run"]]
    assert all((mirror / key.removeprefix("blobs/")).stat().st_size == 5 for key in keys)


@pytest.mark.ai_generated
def test_command_file_names_each_blob_as_a_raw_cp_and_is_removed(mirror, tmp_path, monkeypatch):
    key = f"blobs/{_PREFIX}/444/{_PREFIX}44444-new"
    list_s3_objects, _ = _bucket({key: 5})
    monkeypatch.setattr(_dandi, "list_s3_objects", list_s3_objects)
    command_lines = []

    def copy_and_record(*, command, found_missing):
        command_lines.extend(pathlib.Path(command.split()[-1]).read_text().splitlines())
        return 0

    monkeypatch.setattr(_dandi, "copy_and_record", copy_and_record)

    backup_dandi_blobs(_HEAD)

    expected = [["cp", "--raw", f"s3://dandiarchive/{key}", str(mirror / key.removeprefix("blobs/"))]]
    assert [shlex.split(line) for line in command_lines] == expected
    assert list((tmp_path / "commands").iterdir()) == []


@pytest.mark.ai_generated
def test_a_prefix_the_mirror_holds_whole_costs_no_s5cmd(mirror, tmp_path, monkeypatch):
    key = f"blobs/{_PREFIX}/555/{_PREFIX}55555-held"
    _write(mirror / key.removeprefix("blobs/"), 5)
    list_s3_objects, _ = _bucket({key: 5})
    monkeypatch.setattr(_dandi, "list_s3_objects", list_s3_objects)

    backup_dandi_blobs(_HEAD)

    assert _s5cmd_calls(tmp_path) == []


@pytest.mark.ai_generated
@pytest.mark.parametrize(
    "error", [urllib.error.URLError("unreachable"), TimeoutError("slow"), ConnectionError("reset")]
)
def test_a_prefix_that_cannot_be_listed_is_copied_as_s5cmd_compares_it(mirror, tmp_path, monkeypatch, error):
    def list_s3_objects(prefix):
        if prefix == f"blobs/{_PREFIX}/":
            raise error
        return []

    monkeypatch.setattr(_dandi, "list_s3_objects", list_s3_objects)

    backup_dandi_blobs(_HEAD)

    expected = [
        ["--no-sign-request", "cp", "--if-size-differ", f"s3://dandiarchive/blobs/{_PREFIX}/*", f"{mirror / _PREFIX}/"]
    ]
    assert _s5cmd_calls(tmp_path) == expected


@pytest.mark.ai_generated
def test_each_blob_is_recorded_as_found_missing_when_its_prefix_listing_started(mirror, monkeypatch):
    # Every prefix is listed before the one run copies anything, so a blob of an early prefix is found
    # missing long before the run starts. The ledger takes that as when its copy started.
    early = "blobs/200/666/20066666-early"
    late = "blobs/2ff/666/2ff66666-late"
    list_s3_objects, _ = _bucket({early: 5, late: 5})
    listing_returned: dict[str, datetime.datetime] = {}

    def timed_list_s3_objects(prefix):
        objects = list_s3_objects(prefix)
        listing_returned[prefix] = datetime.datetime.now(tz=datetime.timezone.utc)
        return objects

    handed: dict[str, datetime.datetime] = {}

    def copy_and_record(*, command, found_missing):
        handed.update(found_missing)
        handed["run started"] = datetime.datetime.now(tz=datetime.timezone.utc)
        return 0

    monkeypatch.setattr(_dandi, "list_s3_objects", timed_list_s3_objects)
    monkeypatch.setattr(_dandi, "copy_and_record", copy_and_record)

    backup_dandi_blobs(_HEAD)

    assert handed[early] <= listing_returned["blobs/200/"]
    assert listing_returned["blobs/200/"] <= handed[late] <= listing_returned["blobs/2ff/"]
    assert listing_returned["blobs/2ff/"] <= handed["run started"]


@pytest.mark.ai_generated
@pytest.mark.parametrize(
    ("embargoed_names", "expected_runs"),
    [({"aaa"}, 1), ({"aaa", "bbb"}, 0)],
)
def test_an_embargoed_blob_is_not_copied(mirror, tmp_path, monkeypatch, capsys, embargoed_names, expected_runs):
    keys = {name: f"blobs/{_PREFIX}/{name}/{_PREFIX}{name}-blob" for name in ("aaa", "bbb")}
    list_s3_objects, _ = _bucket({key: 5 for key in keys.values()})
    monkeypatch.setattr(_dandi, "list_s3_objects", list_s3_objects)
    embargoed_keys = {keys[name] for name in embargoed_names}
    monkeypatch.setattr(_dandi, "is_embargoed", lambda key: key in embargoed_keys)

    backup_dandi_blobs(_HEAD)

    output = capsys.readouterr().out
    assert len(_s5cmd_calls(tmp_path)) == expected_runs
    assert sorted(line.split()[1] for line in output.splitlines() if line.startswith("[EMBARGOED]")) == sorted(
        f"s3://dandiarchive/{key}:" for key in embargoed_keys
    )
    for name, key in keys.items():
        assert (mirror / key.removeprefix("blobs/")).exists() is (name not in embargoed_names)


class _Response:
    def __enter__(self):
        return self

    def __exit__(self, *exception):
        return False


@pytest.mark.ai_generated
@pytest.mark.parametrize(
    ("outcome", "expected"),
    [
        (None, False),
        (urllib.error.HTTPError("url", 403, "Forbidden", {}, None), True),
        (urllib.error.HTTPError("url", 404, "Not Found", {}, None), False),
        (urllib.error.URLError("unreachable"), False),
        (TimeoutError("slow"), False),
    ],
)
def test_is_embargoed_is_an_anonymous_head_refused(monkeypatch, outcome, expected):
    requests = []

    def urlopen(request, timeout):
        requests.append((request.get_method(), request.full_url))
        if outcome is not None:
            raise outcome
        return _Response()

    monkeypatch.setattr(_dandi.urllib.request, "urlopen", urlopen)

    actual = is_embargoed("blobs/2ab/cde/2abcde-blob")

    assert actual is expected
    assert requests == [("HEAD", "https://dandiarchive.s3.amazonaws.com/blobs/2ab/cde/2abcde-blob")]
