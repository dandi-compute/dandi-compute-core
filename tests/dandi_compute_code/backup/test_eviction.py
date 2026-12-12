import datetime
import gzip
import io
import json
import tarfile

import pytest

from dandi_compute_code.backup import (
    Candidate,
    _eviction,
    credit_usage,
    describe_plan,
    load_asset_usage,
    load_usage_paths,
    plan_eviction,
    rank_partition,
)
from dandi_compute_code.backup._checksums import S3Object

_OLD = "2025-01-01T00:00:00.000Z"
_NEWER = "2025-06-01T00:00:00.000Z"


def _candidate(name: str, *, size: int = 10, sent: int = 0, mirrored: bool = True, **fields) -> Candidate:
    values = dict(
        key=f"blobs/000/000/{name}",
        size=size,
        mirrored=mirrored,
        last_modified=_OLD,
        bytes_sent=sent,
        protected=False,
    )
    values.update(fields)
    return Candidate(**values)


def _names(rows: list[Candidate]) -> list[str]:
    return sorted(row.key.rsplit("/", 1)[-1] for row in rows)


@pytest.mark.ai_generated
@pytest.mark.parametrize(
    ("candidates", "expected_kept", "expected_evict", "expected_skip"),
    [
        # Room for two of the four at 10 bytes each: the two most used for their size stay.
        (
            [_candidate("a", sent=50), _candidate("b", sent=5), _candidate("c", sent=500), _candidate("d")],
            ["a", "c"],
            ["b", "d"],
            [],
        ),
        # A protected blob stays whatever its use, and takes its room first.
        (
            [_candidate("a", sent=50), _candidate("b", protected=True), _candidate("c", sent=500)],
            ["b", "c"],
            ["a"],
            [],
        ),
        # An unused blob not mirrored yet is skipped, not evicted.
        ([_candidate("a", sent=50), _candidate("b", sent=40), _candidate("c", mirrored=False)], ["a", "b"], [], ["c"]),
        # Between equal scores the older goes first.
        (
            [_candidate("a", last_modified=_NEWER), _candidate("b"), _candidate("c", sent=500)],
            ["a", "c"],
            ["b"],
            [],
        ),
        # Strictly by rank: once one does not fit, a smaller one ranked below it does not stay either.
        (
            [_candidate("a", size=15, sent=150), _candidate("b", size=10, sent=50), _candidate("c", size=2, sent=2)],
            ["a"],
            ["b", "c"],
            [],
        ),
    ],
)
def test_rank_partition_keeps_the_most_used_within_the_target(
    candidates: list[Candidate], expected_kept: list[str], expected_evict: list[str], expected_skip: list[str]
) -> None:
    # 100 bytes used of 100, 80 of them other data: at a target of 100% that leaves 20 bytes for blobs.
    mirrored = sum(candidate.size for candidate in candidates if candidate.mirrored)
    plan = rank_partition(partition="001", candidates=candidates, disk=(80 + mirrored, 100), target=1.0, trigger=0.9)

    assert _names(plan.kept) == expected_kept
    assert _names(plan.evict) == expected_evict
    assert _names(plan.skip) == expected_skip
    assert plan.other_bytes == 80
    assert plan.budget_bytes == 20


@pytest.mark.ai_generated
def test_rank_partition_keeps_everything_that_fits() -> None:
    plan = rank_partition(
        partition="002", candidates=[_candidate("a"), _candidate("b")], disk=(20, 100), target=0.9, trigger=0.92
    )

    assert _names(plan.kept) == ["a", "b"]
    assert plan.evict == []
    assert plan.cutoff is None
    assert plan.triggered is False
    assert "Evict 0 blobs" in describe_plan(plan)


@pytest.mark.ai_generated
def test_load_asset_usage_sums_the_weeks_since(tmp_path) -> None:
    table = "week_start\tsub-1/a.nwb\tsub-2/b.nwb\n2024-01-01\t1000\t7\n2025-06-02\t30\t0\n2025-06-09\t12\t0\n"
    archive = tmp_path / "content.tar.gz"
    with tarfile.open(archive, "w:gz") as tar:
        data = table.encode()
        member = tarfile.TarInfo("content/summaries/000123/by_asset_per_week.tsv")
        member.size = len(data)
        tar.addfile(member, io.BytesIO(data))

    usage = load_asset_usage(since=datetime.date(2025, 1, 1), url=archive.as_uri())

    assert usage == {("000123", "sub-1/a.nwb"): 42}


@pytest.mark.ai_generated
def test_load_usage_paths_reads_each_blobs_dandiset_and_path(tmp_path) -> None:
    mapping = tmp_path / "content_id_to_usage_dandiset_path.jsonl.gz"
    lines = [{"aaa": {"000123": "sub-1/a.nwb"}}, {"bbb": {"000123": "sub-2/b.nwb"}}]
    mapping.write_bytes(gzip.compress("".join(json.dumps(line) + "\n" for line in lines).encode()))

    usage_paths = load_usage_paths(mapping.as_uri())

    assert usage_paths == {"aaa": ("000123", "sub-1/a.nwb"), "bbb": ("000123", "sub-2/b.nwb")}


@pytest.mark.ai_generated
def test_credit_usage_gives_a_paths_use_to_its_newest_blob() -> None:
    # Two versions of one asset share its path; a third blob's path was not used.
    candidates = [_candidate("v1"), _candidate("v2", last_modified=_NEWER), _candidate("other")]
    usage_paths = {"v1": ("000123", "a.nwb"), "v2": ("000123", "a.nwb"), "other": ("000123", "b.nwb")}

    credited = credit_usage(candidates=candidates, usage_paths=usage_paths, asset_usage={("000123", "a.nwb"): 42})

    assert [candidate.bytes_sent for candidate in credited] == [0, 42, 0]


@pytest.mark.ai_generated
def test_plan_eviction_writes_the_blobs_to_evict_and_skip(tmp_path, monkeypatch) -> None:
    mirror_root = tmp_path / "mirror"
    blobs = mirror_root / "001" / "s3dandiarchive" / "blobs"
    bucket = {
        "blobs/000/111/used": 10,
        "blobs/000/111/unused": 10,
        "blobs/000/111/pinned": 10,
        "blobs/0ff/222/not-mirrored": 10,
    }
    for key in ("blobs/000/111/used", "blobs/000/111/unused", "blobs/000/111/pinned"):
        path = blobs / key.removeprefix("blobs/")
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(b"x" * 10)

    def list_s3_objects(prefix):
        return [
            S3Object(key=key, size=size, etag="0" * 32, last_modified=_OLD)
            for key, size in bucket.items()
            if key.startswith(prefix)
        ]

    monkeypatch.setattr(_eviction, "MIRROR_ROOT", mirror_root)
    monkeypatch.setattr(_eviction, "BLOBS_HEAD_TO_PARTITION", {0: "001"})
    monkeypatch.setattr(_eviction, "list_s3_objects", list_s3_objects)
    # 30 of 50 bytes are the three mirrored blobs; a target of 60% leaves them 30 - 20 = 10 bytes.
    monkeypatch.setattr(_eviction, "partition_disk", lambda partition: (50, 50))
    output = tmp_path / "eviction_plan.tsv"

    plans = plan_eviction(
        target=0.6,
        output=output,
        asset_usage={("000123", "used.nwb"): 1000},
        usage_paths={"used": ("000123", "used.nwb")},
        pinned={"pinned"},
    )

    rows = [line.split("\t") for line in output.read_text().splitlines()]
    assert rows[0] == ["key", "partition", "action", "size", "last_modified", "bytes_sent", "score"]
    actions = sorted((row[0], row[2]) for row in rows[1:])
    assert actions == [
        ("blobs/000/111/unused", "evict"),
        ("blobs/000/111/used", "evict"),
        ("blobs/0ff/222/not-mirrored", "skip"),
    ]
    assert _names(plans[0].kept) == ["pinned"]
    assert plans[0].triggered is True
