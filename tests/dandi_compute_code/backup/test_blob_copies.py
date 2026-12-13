import datetime
import os
import pathlib

import pytest
from click.testing import CliRunner

from dandi_compute_code._cli import _dandicompute_group
from dandi_compute_code.backup import backfill_blob_copies, copy_and_record, report_blob_copies

_KEY_A = "blobs/000/aaa/aaaaaaaa-0000-0000-0000-000000000000"
_KEY_B = "blobs/000/bbb/bbbbbbbb-0000-0000-0000-000000000000"
_KEY_C = "blobs/001/ccc/cccccccc-0000-0000-0000-000000000000"
_HEADER = "copied_after\tcopied_before\tkey\tjob\tsize\tsource\n"


def _now(*, days: float = 0.0) -> str:
    moment = datetime.datetime.now(tz=datetime.timezone.utc) - datetime.timedelta(days=days)
    return moment.strftime("%Y-%m-%dT%H:%M:%SZ")


def _row(*, after: str, before: str, key: str, job: str, size: str = "10", source: str = "live") -> str:
    return "\t".join((after, before, key, job, size, source)) + "\n"


@pytest.fixture
def paths(tmp_path: pathlib.Path) -> dict[str, pathlib.Path]:
    paths = {name: tmp_path / f"{name}.tsv" for name in ("ledger", "checksums", "not_in_bucket", "evicted", "repeats")}
    return paths


def _report(paths: dict[str, pathlib.Path], *, days: float = 3.0):
    report = report_blob_copies(
        days=days,
        ledger_path=paths["ledger"],
        checksum_ledger_path=paths["checksums"],
        not_in_bucket_path=paths["not_in_bucket"],
        evicted_path=paths["evicted"],
        repeats_path=paths["repeats"],
    )
    return report


@pytest.mark.ai_generated
def test_copy_and_record_passes_output_on_and_records_each_copy(
    tmp_path: pathlib.Path, capfd: pytest.CaptureFixture, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("SLURM_ARRAY_JOB_ID", "123")
    monkeypatch.setenv("SLURM_ARRAY_TASK_ID", "4")
    local_path = tmp_path / "blob"
    local_path.write_bytes(b"12345")
    ledger_path = tmp_path / "ledger.tsv"
    command = f"echo 'cp s3://dandiarchive/{_KEY_A} {local_path}'; echo 'ERROR something else'"

    status = copy_and_record(command=command, ledger_path=ledger_path)

    assert status == 0
    assert capfd.readouterr().out == f"cp s3://dandiarchive/{_KEY_A} {local_path}\nERROR something else\n"
    lines = ledger_path.read_text().splitlines()
    assert lines[0] == _HEADER.rstrip("\n")
    assert lines[1].split("\t")[2:] == [_KEY_A, "123_4", "5", "live"]
    assert len(lines) == 2


@pytest.mark.ai_generated
def test_report_without_repeats(paths: dict[str, pathlib.Path]) -> None:
    paths["ledger"].write_text(
        _HEADER
        + _row(after=_now(days=10), before=_now(days=10), key=_KEY_A, job="1_0")
        + _row(after=_now(days=1), before=_now(days=1), key=_KEY_B, job="2_0")
    )

    report = _report(paths)

    assert report.recent_unexplained == 0
    assert "holds 2 copies of 2 distinct blobs" in report.text
    assert "In the last 3 days: 1 copies of 1 distinct blobs." in report.text
    assert "No blob was ever copied more than once." in report.text
    assert paths["repeats"].read_text() == (
        "copied_after\tcopied_before\tkey\tjob\tsize\tsource\tcopy\texplanation\tprevious_job"
        "\tprevious_copied_after\tprevious_copied_before\tprevious_size\n"
    )


@pytest.mark.ai_generated
def test_report_explains_each_later_copy(paths: dict[str, pathlib.Path]) -> None:
    first, deleted, second = _now(days=10), _now(days=5), _now(days=1)
    paths["ledger"].write_text(
        _HEADER
        # Out of order, as a backfill appends older copies after newer ones.
        + _row(after=second, before=second, key=_KEY_A, job="2_0")
        + _row(after=first, before=first, key=_KEY_A, job="1_0")
        + _row(after=first, before=first, key=_KEY_B, job="1_0")
        + _row(after=second, before=second, key=_KEY_B, job="2_0", size="12")
        + _row(after=first, before=first, key=_KEY_C, job="1_1")
        + _row(after=second, before=second, key=_KEY_C, job="2_1")
    )
    paths["checksums"].write_text(
        "time\tevent\tkey\tpath\tobserved\texpected\tjob\n"
        f"{deleted}\tetag-mismatch\t{_KEY_A}\t/p\ta\tb\t9_0\n"
        f"{deleted}\tdeleted\t{_KEY_A}\t/p\ta\tb\t9_0\n"
    )

    report = _report(paths)

    explanations = {line.split("\t")[2]: line.split("\t")[7] for line in paths["repeats"].read_text().splitlines()[1:]}
    assert explanations == {
        _KEY_A: f"checksum-deleted {deleted}",
        _KEY_B: "size-changed 10 12",
        _KEY_C: "unexplained",
    }
    assert report.recent_unexplained == 1
    assert "3 blobs were ever copied more than once, in 3 later copies: 1 unexplained" in report.text


@pytest.mark.ai_generated
def test_report_explains_a_copy_after_an_eviction(paths: dict[str, pathlib.Path]) -> None:
    first, evicted, second = _now(days=10), _now(days=5), _now(days=1)
    paths["ledger"].write_text(
        _HEADER
        + _row(after=first, before=first, key=_KEY_A, job="1_0")
        + _row(after=second, before=second, key=_KEY_A, job="2_0")
    )
    paths["evicted"].write_text("time\tevent\tkey\tpath\tsize\tjob\n" f"{evicted}\tevicted\t{_KEY_A}\t/p\t10\tmanual\n")

    report = _report(paths)

    explanations = [line.split("\t")[7] for line in paths["repeats"].read_text().splitlines()[1:]]
    assert explanations == [f"evicted {evicted}"]
    assert report.recent_unexplained == 0


@pytest.mark.ai_generated
def test_report_counts_a_copy_recorded_live_and_from_the_log_once(paths: dict[str, pathlib.Path]) -> None:
    # As on 2026-12-09, when the backfill read the ledger just before a running task recorded a copy, then
    # read the task's log, which by then named it, and added it again.
    started, copied, backfilled = _now(days=1.7), _now(days=0.1), _now(days=0.09)
    paths["ledger"].write_text(
        _HEADER
        + _row(after=_now(days=0.12), before=copied, key=_KEY_A, job="32010471_9")
        + _row(after=started, before=backfilled, key=_KEY_A, job="32010471_9", source="log")
        + _row(after=started, before=backfilled, key=_KEY_B, job="32010471_9", source="log")
    )

    report = _report(paths)

    assert report.recent_unexplained == 0
    assert "holds 2 copies of 2 distinct blobs" in report.text
    assert "No blob was ever copied more than once." in report.text


@pytest.mark.ai_generated
@pytest.mark.parametrize(
    ("array_after", "array_before", "expected_explanation", "expected_unexplained"),
    [
        # As on 2026-12-10: priority job 32437533 copied the blob from 21:47 to 05:08, and array task
        # 32316583_3 copied it from 22:53 to 01:16, each having found it missing.
        (0.50, 0.40, "priority-race 32437533", 0),
        # The array copied it again well after the priority copy was in place.
        (0.10, 0.05, "unexplained", 1),
    ],
)
def test_report_explains_a_race_with_the_priority_backup(
    paths: dict[str, pathlib.Path],
    array_after: float,
    array_before: float,
    expected_explanation: str,
    expected_unexplained: int,
) -> None:
    paths["ledger"].write_text(
        _HEADER
        + _row(after=_now(days=0.55), before=_now(days=0.30), key=_KEY_A, job="32437533", size="22940412363")
        + _row(
            after=_now(days=array_after),
            before=_now(days=array_before),
            key=_KEY_A,
            job="32316583_3",
            size="22940412363",
        )
    )

    report = _report(paths)

    explanations = [line.split("\t")[7] for line in paths["repeats"].read_text().splitlines()[1:]]
    assert explanations == [expected_explanation]
    assert report.recent_unexplained == expected_unexplained


@pytest.mark.ai_generated
@pytest.mark.parametrize(
    ("previous_job", "expected_explanation"),
    [
        # As in the Check backup email of 2026-12-13. Priority job 32732909 (dc-Backup-Priority-Blobs) found
        # the blob missing at 05:43:57 and copied it by 13:24:09. Array task 32316583_14, which ran without a
        # requeue from 04:49, copied it from 10:53:12 to 14:09:55. The rows are those the email read.
        ("32732909", "priority-race 32732909"),
        # The same rows with two array tasks stay unexplained.
        ("32316583_13", "unexplained"),
    ],
)
def test_report_explains_the_priority_race_of_2026_12_12(
    paths: dict[str, pathlib.Path], previous_job: str, expected_explanation: str
) -> None:
    key = "blobs/e23/409/e2340969-2c88-4480-92a5-5685f5d58127"
    paths["ledger"].write_text(
        _HEADER
        + _row(
            after="2026-12-12T05:43:57Z", before="2026-12-12T13:24:09Z", key=key, job=previous_job, size="63462072773"
        )
        + _row(
            after="2026-12-12T10:53:12Z", before="2026-12-12T14:09:55Z", key=key, job="32316583_14", size="63462072773"
        )
    )

    _report(paths, days=36500.0)

    repeats = [line.split("\t") for line in paths["repeats"].read_text().splitlines()[1:]]
    assert [(row[3], row[7], row[8]) for row in repeats] == [("32316583_14", expected_explanation, previous_job)]


@pytest.mark.ai_generated
@pytest.mark.parametrize(
    ("array_found_missing", "expected_explanation"),
    [
        # The array task listed the prefix at 06:00 and its run reached the blob at 14:00. The priority
        # copy (07:00 to 08:00) landed in between, so the array's copy, recorded from 06:00, overlaps it.
        ("2026-12-12T06:00:00Z", "priority-race 32732909"),
        # Listed after the priority copy was in place, the array should have found it.
        ("2026-12-12T09:00:00Z", "unexplained"),
    ],
)
def test_report_explains_a_priority_copy_between_the_array_s_listing_and_copy(
    paths: dict[str, pathlib.Path], array_found_missing: str, expected_explanation: str
) -> None:
    paths["ledger"].write_text(
        _HEADER
        + _row(after="2026-12-12T07:00:00Z", before="2026-12-12T08:00:00Z", key=_KEY_A, job="32732909")
        + _row(after=array_found_missing, before="2026-12-12T14:00:00Z", key=_KEY_A, job="32316583_14")
    )

    _report(paths, days=36500.0)

    explanations = [line.split("\t")[7] for line in paths["repeats"].read_text().splitlines()[1:]]
    assert explanations == [expected_explanation]


@pytest.mark.ai_generated
def test_copy_and_record_records_when_each_blob_was_found_missing(
    tmp_path: pathlib.Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    local_path = tmp_path / "blob"
    local_path.write_bytes(b"12345")
    ledger_path = tmp_path / "ledger.tsv"
    command = f"echo 'cp s3://dandiarchive/{_KEY_A} {local_path}'; echo 'cp s3://dandiarchive/{_KEY_B} {local_path}'"
    found = datetime.datetime(2026, 12, 12, 6, tzinfo=datetime.timezone.utc)
    started = datetime.datetime.now(tz=datetime.timezone.utc).replace(microsecond=0)

    copy_and_record(command=command, ledger_path=ledger_path, found_missing={_KEY_A: found})

    rows = [line.split("\t") for line in ledger_path.read_text().splitlines()[1:]]
    copied_after = {row[2]: row[0] for row in rows}
    assert copied_after[_KEY_A] == "2026-12-12T06:00:00Z"
    assert datetime.datetime.fromisoformat(copied_after[_KEY_B].replace("Z", "+00:00")) >= started


@pytest.mark.ai_generated
def test_report_counts_an_older_unexplained_copy_without_failing(paths: dict[str, pathlib.Path]) -> None:
    paths["ledger"].write_text(
        _HEADER
        + _row(after=_now(days=20), before=_now(days=20), key=_KEY_A, job="1_0")
        + _row(after=_now(days=10), before=_now(days=10), key=_KEY_A, job="2_0")
    )
    paths["not_in_bucket"].write_text("time\tevent\tkey\tpath\tjob\n")

    report = _report(paths)

    assert report.recent_unexplained == 0
    assert "None in the last 3 days is unexplained. The latest unexplained ones:" in report.text


@pytest.mark.ai_generated
def test_report_without_a_ledger(paths: dict[str, pathlib.Path]) -> None:
    report = _report(paths)

    assert report.recent_unexplained == 0
    assert "No ledger of blob copies" in report.text


@pytest.mark.ai_generated
# Both the current job name and the pre-rename one, since task logs under the old name may still be
# in the backup log directory's retention window when the rename deploys.
@pytest.mark.parametrize("blob_log_prefix", ["dc-Backup-Blobs", "DANDI-Backup-Blobs"])
def test_backfill_adds_each_logged_copy_once(blob_log_prefix: str, tmp_path: pathlib.Path) -> None:
    log_directory = tmp_path / "logs"
    log_directory.mkdir()
    blob_path = tmp_path / "blob"
    blob_path.write_bytes(b"123")
    log_path = log_directory / f"{blob_log_prefix}-100_3.log"
    log_path.write_text(
        "2026-11-01T22:00:05-05:00 starting backup_blobs task 3 (job 100 on node)\n"
        f"s5cmd cp --if-size-differ s3://dandiarchive/blobs/000/* {tmp_path}/\n"
        f"cp s3://dandiarchive/{_KEY_A} {blob_path}\n"
        f"cp s3://dandiarchive/{_KEY_B} {tmp_path / 'missing'}\n"
    )
    os.utime(log_path, (1_764_000_000, 1_764_000_000))
    (log_directory / "dc-Backup-Nonblobs-5.log").write_text(f"cp s3://dandiarchive/{_KEY_C} /x\n")
    ledger_path = tmp_path / "ledger.tsv"

    first_added = backfill_blob_copies(log_directory=log_directory, ledger_path=ledger_path)
    second_added = backfill_blob_copies(log_directory=log_directory, ledger_path=ledger_path)

    assert (first_added, second_added) == (2, 0)
    assert ledger_path.read_text().splitlines()[1:] == [
        f"2026-11-02T03:00:05Z\t2025-11-24T16:00:00Z\t{_KEY_A}\t100_3\t3\tlog",
        f"2026-11-02T03:00:05Z\t2025-11-24T16:00:00Z\t{_KEY_B}\t100_3\t\tlog",
    ]


@pytest.mark.ai_generated
@pytest.mark.parametrize(("days", "expected_exit_code"), [(3.0, 1), (0.0, 0)])
def test_copies_report_command_exits_one_on_a_recent_unexplained_copy(
    days: float, expected_exit_code: int, monkeypatch: pytest.MonkeyPatch, paths: dict[str, pathlib.Path]
) -> None:
    from dandi_compute_code.backup import _blob_copies

    paths["ledger"].write_text(
        _HEADER
        + _row(after=_now(days=2), before=_now(days=2), key=_KEY_A, job="1_0")
        + _row(after=_now(days=1), before=_now(days=1), key=_KEY_A, job="2_0")
    )
    monkeypatch.setattr(_blob_copies, "BLOB_COPIES_PATH", paths["ledger"])
    monkeypatch.setattr(_blob_copies, "LEDGER_PATH", paths["checksums"])
    monkeypatch.setattr(_blob_copies, "NOT_IN_BUCKET_RECORD_PATH", paths["not_in_bucket"])

    result = CliRunner().invoke(_dandicompute_group, ["backup", "copies", "report", "--days", str(days)])

    assert result.exit_code == expected_exit_code
