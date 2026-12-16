"""Tests of the Check backup email, composed from what the runner's checks found."""

import copy
import json
import pathlib

import pytest
from click.testing import CliRunner

from dandi_compute_code._cli import _dandicompute_group
from dandi_compute_code.backup import compose_check_email

_SAMPLES = pathlib.Path(__file__).parent / "check_email"


def _sample() -> dict:
    """The checks of 2026-12-05, as that day's email reported them."""
    needs = json.loads((_SAMPLES / "2026-12-05.json").read_text())
    return needs


def _set_data(*, needs: dict, job: str, rows: list[list[str]], key: str = "data") -> None:
    needs[job]["outputs"][key] = "\n".join("\t".join(row) for row in rows)


@pytest.mark.ai_generated
def test_compose_check_email_renders_the_sample() -> None:
    email = compose_check_email(_sample())

    assert email.subject == "Backup check: 1 failed (Nonblobs), 2 warnings"
    assert email.body == (_SAMPLES / "2026-12-05.txt").read_text()


@pytest.mark.ai_generated
def test_compose_check_email_summary_is_short() -> None:
    email = compose_check_email(_sample())

    summary = email.body.split("\n\n")[0].splitlines()
    assert len(summary) <= 8
    assert max(len(line) for line in summary) <= 100


@pytest.mark.ai_generated
def test_compose_check_email_checksum_mismatches() -> None:
    needs = _sample()
    rows = [["job", "dc-Verify-Checksums", "ran", "15", "1", "0", "0", "0", ""], ["mismatches", "7"]]
    _set_data(needs=needs, job="CheckBackupJobs", rows=rows)
    needs["CheckBackupJobs"]["outputs"]["mismatches"] = "\n".join(
        f"  blobs/abc/def/{number}: size differs" for number in range(7)
    )

    email = compose_check_email(needs)

    assert email.subject == "Backup check: 1 failed (Verify-Checksums)"
    assert "❌ Verify-Checksums: 7 blobs mismatched, copies deleted · 15 done" in email.body
    assert "    blobs/abc/def/4: size differs" in email.body
    assert "blobs/abc/def/5" not in email.body
    assert "    +2 more in the checksum mismatch ledger" in email.body


@pytest.mark.ai_generated
def test_compose_check_email_placement_problem_shows_three_log_lines() -> None:
    needs = _sample()
    rows = [
        ["job", "dc-Verify-Blobs", "ran", "0", "0", "1", "0", "0", ""],
        ["task", "dc-Verify-Blobs", "failed", "123", "FAILED", "1:0", "00:10:00"],
        ["placement", "dc-Verify-Blobs", "1"],
    ] + [["log", "dc-Verify-Blobs", "123", line] for line in "abcd"]
    _set_data(needs=needs, job="CheckBackupJobs", rows=rows)

    email = compose_check_email(needs)

    assert "❌ Verify-Blobs: misplaced or missing blob heads · failed (exit 1:0) after 10 min (123)" in email.body
    assert "[MISPLACED]/[MISSING]" in email.body
    assert "    | b\n    | c\n    | d\n" in email.body
    assert "    | a\n" not in email.body


@pytest.mark.ai_generated
def test_compose_check_email_not_submitted_and_still_running() -> None:
    needs = _sample()
    rows = [
        ["window", "24"],
        ["job", "dc-Backup-Nonblobs", "missing", "0", "0", "0", "0", "0", ""],
        ["job", "dc-Backup-Blobs", "waiting", "0", "0", "0", "0", "3", "2026-12-04T22:00:05"],
    ]
    _set_data(needs=needs, job="CheckBackupJobs", rows=rows)

    email = compose_check_email(needs)

    assert email.subject == "Backup check: 1 failed (Nonblobs)"
    assert "❌ Nonblobs: not submitted in 24 h\n" in email.body
    assert "✅ Blobs running since 12-04 22:00\n" in email.body


@pytest.mark.ai_generated
def test_compose_check_email_lists_many_task_ids_compactly() -> None:
    needs = _sample()
    rows = [["job", "dc-Backup-Blobs", "ran", "0", "0", "0", "20", "0", ""]] + [
        ["task", "dc-Backup-Blobs", "other", f"9_{number}", "PREEMPTED", "0:0", "01:00:00"] for number in range(20)
    ]
    _set_data(needs=needs, job="CheckBackupJobs", rows=rows)

    email = compose_check_email(needs)

    assert "⚠️ Blobs: 20 preempted at 1 h · 0 done" in email.body
    assert "- Blobs preempted: 9_[0,1,2,3,4,5,6,7,8,9,10,11] +8 more" in email.body


@pytest.mark.ai_generated
def test_compose_check_email_mirror_not_growing_with_repeats() -> None:
    needs = _sample()
    needs["CheckMirrorGrowth"]["result"] = "failure"
    rows = [
        ["days", "3"],
        ["logs", "16", "1", "0", "0"],
        ["bucket", "100", "150", "a", "b"],
        ["ledger_status", "1"],
        ["not_growing", "1"],
    ]
    _set_data(needs=needs, job="CheckMirrorGrowth", rows=rows)
    needs["CheckMirrorGrowth"]["outputs"]["ledger"] = "\n".join(
        [
            "The ledger of blob copies (x) holds 10 copies of 9 distinct blobs since 2026-11-22T15:01:35Z.",
            "In the last 3 days: 0 copies of 0 distinct blobs.",
            "1 blobs were ever copied more than once, in 1 later copies: 1 unexplained, none explained.",
            "1 unexplained copies of blobs copied before, in the last 3 days:",
            "  blobs/aaa copy 2 by 5_1 (the one before by 4_1), before 2026-12-04: unexplained",
        ]
    )

    email = compose_check_email(needs)

    assert "2 failed (Nonblobs, Copies)" in email.subject
    assert "❌ Copies (3 d): NOT GROWING · 0 blobs · 1 unexplained repeats in 3 d · bucket +50" in email.body
    assert "    blobs/aaa copy 2 by 5_1" in email.body


@pytest.mark.ai_generated
def test_compose_check_email_overdue_deletions_and_full_partition() -> None:
    needs = _sample()
    needs["CheckDeletions"]["outputs"]["report"] = (
        "2 mirrored blobs are more than 7 days past their deletion date (183 days after first found missing), "
        "so the checksum job is not deleting them:\n  blobs/a (due x, 9 days ago)\n  blobs/b (due y, 8 days ago)"
    )
    rows = [
        ["updated", "2026-12-01T06:07:04-05:00", "1", "3"],
        ["partition", "001", "950 TB / 967 TB (98.2%)", "98.2", "1", "93"],
    ]
    _set_data(needs=needs, job="CheckDashboard", rows=rows)

    email = compose_check_email(needs)

    assert email.subject == "Backup check: 3 failed, 2 warnings"
    assert "❌ Deletions: 2 overdue by >7 d" in email.body
    assert "    blobs/b (due y, 8 days ago)" in email.body
    assert "❌ Dashboard: NOT UPDATED for >3 d (last 12-01 06:07) · 001 98.2% FULL (>93%)" in email.body


@pytest.mark.ai_generated
@pytest.mark.parametrize(
    ("result", "expected_line"),
    [("failure", "❌ Deletions: no report (failure); see the run"), ("cancelled", "❔ Deletions: not run (cancelled)")],
)
def test_compose_check_email_check_without_report(result: str, expected_line: str) -> None:
    needs = copy.deepcopy(_sample())
    needs["CheckDeletions"] = {"result": result, "outputs": {}}

    email = compose_check_email(needs)

    assert expected_line in email.body


@pytest.mark.ai_generated
def test_compose_check_email_runner_offline() -> None:
    needs = _sample()
    needs["CheckEngaging"]["outputs"]["online"] = "false"
    for job in ("CheckBackupJobs", "CheckMirrorGrowth", "CheckDeletions"):
        needs[job] = {"result": "skipped", "outputs": {}}

    email = compose_check_email(needs)

    assert email.subject == "Backup check: 1 not checked"
    assert email.body.startswith("❔ Runner offline")


@pytest.mark.ai_generated
def test_cli_check_email_writes_the_github_output(tmp_path: pathlib.Path) -> None:
    output_path = tmp_path / "github_output"

    runner = CliRunner()
    result = runner.invoke(
        _dandicompute_group,
        ["backup", "check-email", "--needs", str(_SAMPLES / "2026-12-05.json"), "--output", str(output_path)],
    )

    assert result.exit_code == 0, result.output
    assert result.output.startswith("Subject: Backup check: 1 failed (Nonblobs), 2 warnings\n\n❌ Nonblobs")
    written = output_path.read_text()
    assert written.startswith("subject=Backup check: 1 failed (Nonblobs), 2 warnings\nbody<<BODY_")
    assert (_SAMPLES / "2026-12-05.txt").read_text() in written


_DASHBOARD_ROWS = [
    ["updated", "2026-12-05T06:07:04-05:00", "0", "3"],
    ["partition", "001", "801.07 TB / 967.57 TB (82.79%)", "82.79", "0", "93"],
]


def _checksums_total(**changes) -> str:
    total = {
        "mirrored_bytes": 820 * 10**12,
        "current_bytes": 712 * 10**12,
        "never_read_bytes": 12 * 10**11,
        "overdue_bytes": 30 * 10**12,
        "oldest_checksum": "2026-08-01T03:00:00+00:00",
        "last_run": "2026-12-04T22:00:00+00:00",
        "stale_heads": [],
        "stale_days": 7,
    }
    total.update(changes)
    return json.dumps(total, separators=(",", ":"))


@pytest.mark.ai_generated
@pytest.mark.parametrize(
    ("changes", "expected_line"),
    [
        ({}, "✅ Checksums: 86% current (712 TB/820 TB) · 1.2 TB never read · 30 TB overdue · oldest 2026-08-01"),
        (
            {"never_read_bytes": 0, "overdue_bytes": 0, "current_bytes": 820 * 10**12},
            "✅ Checksums: 100% current (820 TB/820 TB) · oldest 2026-08-01",
        ),
        (
            {"stale_heads": ["3", "a"]},
            "⚠️ Checksums: 86% current (712 TB/820 TB) · 1.2 TB never read · 30 TB overdue · oldest 2026-08-01"
            " · no run in 7 d: 3, a",
        ),
        (
            {"never_read_bytes": 0, "overdue_bytes": 0, "stale_heads": list("abcdef")},
            "⚠️ Checksums: 86% current (712 TB/820 TB) · oldest 2026-08-01 · no run in 7 d: 6 heads",
        ),
        ({"mirrored_bytes": 0, "current_bytes": 0}, "⚠️ Checksums: no coverage recorded"),
    ],
)
def test_compose_check_email_checksum_coverage(changes: dict, expected_line: str) -> None:
    needs = _sample()
    _set_data(needs=needs, job="CheckDashboard", rows=[*_DASHBOARD_ROWS, ["checksums", _checksums_total(**changes)]])

    email = compose_check_email(needs)

    checksum_lines = [line for line in email.body.splitlines() if " Checksums: " in f" {line}"]
    assert checksum_lines[0] == expected_line
    assert len(checksum_lines[0]) <= 120


@pytest.mark.ai_generated
def test_compose_check_email_without_checksum_coverage_has_no_line() -> None:
    email = compose_check_email(_sample())

    assert " Checksums: " not in email.body
