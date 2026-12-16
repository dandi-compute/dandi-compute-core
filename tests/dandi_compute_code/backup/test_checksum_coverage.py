"""Tests of the checksum coverage the dashboard gathers from the records of each head's last run."""

import dataclasses
import datetime
import pathlib

import pytest

from dandi_compute_code.backup import (
    ChecksumCoverageRecord,
    build_checksums_table_json,
    summarize_checksum_coverage,
    write_checksum_coverage,
)

_NOW = datetime.datetime(2026, 12, 16, 12, tzinfo=datetime.timezone.utc)
TB = 10**12


def _record(*, head: str, ended: datetime.datetime, **changes) -> ChecksumCoverageRecord:
    record = ChecksumCoverageRecord(
        head=head,
        started=(ended - datetime.timedelta(hours=12)).isoformat(),
        ended=ended.isoformat(),
        finished=True,
        stopped_by=None,
        listed=True,
        rehash_days=90.0,
        mirrored_blobs=100,
        mirrored_bytes=50 * TB,
        current_blobs=90,
        current_bytes=40 * TB,
        never_read_blobs=4,
        never_read_bytes=2 * TB,
        overdue_blobs=6,
        overdue_bytes=8 * TB,
        unverifiable_blobs=1,
        mismatched_blobs=0,
        oldest_checksum=f"2026-08-{int(head, 16) + 1:02d}T00:00:00+00:00",
    )
    return dataclasses.replace(record, **changes)


@pytest.fixture
def coverage_directory(tmp_path: pathlib.Path) -> pathlib.Path:
    """Records for every head but f; head e last ran 8 days ago, and head 1 was stopped."""
    for task_id in range(15):
        head = f"{task_id:x}"
        ended = _NOW - datetime.timedelta(days=8 if head == "e" else 1)
        changes = {"finished": False, "stopped_by": "SIGTERM"} if head == "1" else {}
        write_checksum_coverage(_record(head=head, ended=ended, **changes), directory=tmp_path)
    return tmp_path


@pytest.mark.ai_generated
def test_write_coverage_replaces_the_last_record(tmp_path: pathlib.Path) -> None:
    write_checksum_coverage(_record(head="a", ended=_NOW - datetime.timedelta(days=1)), directory=tmp_path)
    path = write_checksum_coverage(_record(head="a", ended=_NOW, current_blobs=95), directory=tmp_path)

    summary = summarize_checksum_coverage(directory=tmp_path, now=_NOW)

    assert path == tmp_path / "a.json"
    assert [item.name for item in tmp_path.iterdir()] == ["a.json"]
    assert summary["heads"][10]["current_blobs"] == 95


@pytest.mark.ai_generated
def test_summarize_coverage_totals_and_flags_stale_heads(coverage_directory: pathlib.Path) -> None:
    summary = summarize_checksum_coverage(directory=coverage_directory, now=_NOW)

    total = summary["total"]
    assert (total["mirrored_bytes"], total["current_bytes"]) == (15 * 50 * TB, 15 * 40 * TB)
    assert (total["never_read_bytes"], total["overdue_bytes"]) == (15 * 2 * TB, 15 * 8 * TB)
    assert total["oldest_checksum"] == "2026-08-01T00:00:00+00:00"
    assert total["last_run"] == (_NOW - datetime.timedelta(days=1)).isoformat()
    assert total["stale_heads"] == ["e", "f"]
    assert [entry["recorded"] for entry in summary["heads"]] == [True] * 15 + [False]


@pytest.mark.ai_generated
def test_checksums_table_has_a_row_per_head_and_a_total(coverage_directory: pathlib.Path) -> None:
    table = build_checksums_table_json(summarize_checksum_coverage(directory=coverage_directory, now=_NOW))

    data = table["data"]
    assert table["subtitle"] == "Checksum Coverage"
    assert data["Head"][0] == "`0`"
    assert data["Head"][-1] == "**Total**"
    assert data["Current (size)"][0] == "40.00 TB / 50.00 TB (80%)"
    assert data["Current (blobs)"][-1] == "1,350 / 1,500 (90%)"
    assert data["Never read"][0] == "4 (2.00 TB)"
    assert data["Oldest checksum"][-1] == "2026-08-01"
    assert data["Last run"][0] == "2026-12-15 12:00"
    assert data["Last run"][1] == "2026-12-15 12:00 (stopped)"
    assert data["Last run"][14] == "⚠️ 2026-12-08 12:00"
    assert data["Last run"][15] == "⚠️ none recorded"
    assert data["Last run"][-1] == "latest 2026-12-15; ⚠️ 2 stale"
