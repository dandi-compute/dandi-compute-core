"""
The scripts of the ``dandi-compute-debug`` agent skill, run offline on fixed text.

The scripts are standalone tools in ``skills/``, not part of the package, so they are loaded by path.
They decide which failed jobs are grouped together, and so which ones an assessment investigates.
"""

import importlib.util
import json
import pathlib
import sys
import types
import urllib.error

import pytest

_SCRIPTS_DIRECTORY = pathlib.Path(__file__).parents[2] / "skills" / "dandi-compute-debug" / "scripts"


def _load_script(name: str, /) -> types.ModuleType:
    specification = importlib.util.spec_from_file_location(name, _SCRIPTS_DIRECTORY / f"{name}.py")
    module = importlib.util.module_from_spec(specification)
    # `issues` imports `fetch_job` by name, so the loaded module must be the one it finds
    sys.modules[name] = module
    specification.loader.exec_module(module)
    return module


fetch_job = _load_script("fetch_job")
issues = _load_script("issues")
build_report = _load_script("build_report")

_TRACEBACK_LOG = """\
Nov-29 10:00:00.000 [Task monitor] ERROR nextflow.processor.TaskProcessor - Error executing process > \
'spikesort_lupin (spikesort-lupin)'

Caused by:
  Process `spikesort_lupin (spikesort-lupin)` terminated with an error exit status (1)

Command executed:

  ./run_capsule.sh

Command exit status:
  1

Command output:
  Running lupin

Command error:
  Traceback (most recent call last):
    File "run_capsule.py", line 10, in <module>
  ZeroDivisionError: division by zero

Work dir:
  /scratch/work/ab/cdef
"""

_KILLED_LOG = """\
Nov-29 10:00:00.000 [Task monitor] ERROR nextflow.processor.TaskProcessor - Error executing process > \
'preprocessing (preprocessing-1)'

Command exit status:
  137

Command error:
  .command.sh: line 2:   812 Killed                  python run_capsule.py

Work dir:
  /scratch/work/12/3456
"""


@pytest.mark.ai_generated
@pytest.mark.parametrize(
    ("log_text", "expected_failure"),
    [
        (_TRACEBACK_LOG, ("spikesort_lupin", 1, "ZeroDivisionError: division by zero")),
        (_KILLED_LOG, ("preprocessing", 137, "Killed (exit status 137 — likely out of memory)")),
        ("", (None, None, None)),
    ],
    ids=["traceback", "killed", "empty"],
)
def test_extract_failure(log_text: str, expected_failure: tuple) -> None:
    """The process, exit status and key error line come from the last failed-process block."""
    failure = issues.extract_failure(log_text)
    assert failure == expected_failure


@pytest.mark.ai_generated
@pytest.mark.parametrize(
    "message",
    [
        "nextflow.exception.AbortOperationException: Join mismatch for the following entries: key=[block0] values=[]",
        "nextflow.exception.AbortOperationException: Join mismatch for the following entries: key=[block1] values=[]",
        "Recording block0_imec0.ap: spikesort produced no output",
    ],
    ids=["join-mismatch", "join-mismatch-other-recording", "produced-no-output"],
)
def test_signature_groups_every_head_job_stop(message: str) -> None:
    """The pre-1.5.3 and 1.5.3 messages of a head-job stop form one group, whatever the recording."""
    message_signature = issues.signature(message)
    assert message_signature == issues.signature(
        "nextflow.exception.AbortOperationException: Join mismatch for the following entries: key=[a] values=[]"
    )


@pytest.mark.ai_generated
def test_signature_normalizes_numbers_and_addresses() -> None:
    message_signature = issues.signature("ValueError: got 384 channels at 0x7f3a2b")
    assert message_signature == "ValueError: got <n> channels at <addr>"


@pytest.mark.ai_generated
def test_scan_reports_a_log_that_could_not_be_read(monkeypatch: pytest.MonkeyPatch) -> None:
    """A failed download forms a group of its own instead of passing for a job with no error details."""

    def fail_to_get(url: str, /) -> bytes:
        raise urllib.error.URLError("timed out")

    monkeypatch.setattr(issues, "get", fail_to_get)
    job = dict(job_id="job-x", prefix="p/job-x/", logs={"p/job-x/logs/nextflow.log": "0123456789"})

    scanned = issues.scan(job)

    assert scanned["message"].startswith("nextflow.log not read: URLError")
    assert scanned["signature"] is not None


def _queue_row(*, job_id: str, pipeline: str, failed_at: str, status: str = "failed") -> dict:
    return dict(
        job_id=job_id,
        dandiset_id="000123",
        within_dandiset_path="sub-a/sub-a_ecephys.nwb",
        pipeline=pipeline,
        version="1.5.2",
        status=status,
        created_at="2026-11-20T00:05:00-05:00",
        job_completion_time=failed_at,
    )


@pytest.mark.ai_generated
def test_main_keeps_aind_jobs_that_failed_in_the_interval(
    monkeypatch: pytest.MonkeyPatch, tmp_path: pathlib.Path
) -> None:
    """The interval applies to the day a job failed, and jobs of other pipelines are skipped."""
    rows = [
        _queue_row(job_id="job-kept", pipeline="aind+ephys", failed_at="2026-11-30T12:00:00-05:00"),
        _queue_row(job_id="job-lfp", pipeline="lfp", failed_at="2026-11-30T12:00:00-05:00"),
        _queue_row(job_id="job-earlier", pipeline="aind+ephys", failed_at="2026-11-29T12:00:00-05:00"),
    ]
    paths = [dict(job_id=row["job_id"], path=f"d/{row['job_id']}/logs/nextflow.log", content_id="0") for row in rows]

    def load_queue(dandiset: str, /) -> tuple[list[dict], list[dict]]:
        return rows, paths

    def get(url: str, /) -> bytes:
        return _TRACEBACK_LOG.encode()

    monkeypatch.setattr(issues, "load_queue", load_queue)
    monkeypatch.setattr(issues, "get", get)
    json_file_path = tmp_path / "issues.json"
    monkeypatch.setattr(
        sys, "argv", ["issues.py", "--since", "2026-11-30", "--until", "2026-11-30", "--json", str(json_file_path)]
    )

    issues.main()

    groups = json.loads(json_file_path.read_text())
    job_ids = [job["job_id"] for group in groups for job in group["jobs"]]
    assert job_ids == ["job-kept"]


@pytest.mark.ai_generated
def test_main_keeps_partial_successes_and_skips_jobs_that_did_not_fail(
    monkeypatch: pytest.MonkeyPatch, tmp_path: pathlib.Path
) -> None:
    """A partial success did not succeed either, so it is triaged with the failed jobs and keeps its own status."""
    failed_at = "2026-11-30T12:00:00-05:00"
    rows = [
        _queue_row(job_id=f"job-{status}", pipeline="aind+ephys", failed_at=failed_at, status=status)
        for status in ["failed", "partial_success", "successful", "stalled", "pending", "unknown"]
    ]
    paths = [dict(job_id=row["job_id"], path=f"d/{row['job_id']}/logs/nextflow.log", content_id="0") for row in rows]

    def load_queue(dandiset: str, /) -> tuple[list[dict], list[dict]]:
        return rows, paths

    def get(url: str, /) -> bytes:
        return _TRACEBACK_LOG.encode()

    monkeypatch.setattr(issues, "load_queue", load_queue)
    monkeypatch.setattr(issues, "get", get)
    json_file_path = tmp_path / "issues.json"
    monkeypatch.setattr(sys, "argv", ["issues.py", "--json", str(json_file_path)])

    issues.main()

    groups = json.loads(json_file_path.read_text())
    statuses = {job["job_id"]: job["status"] for group in groups for job in group["jobs"]}
    assert statuses == {"job-failed": "failed", "job-partial_success": "partial_success"}


@pytest.mark.ai_generated
def test_main_writes_an_empty_list_when_nothing_failed(monkeypatch: pytest.MonkeyPatch, tmp_path: pathlib.Path) -> None:
    """An empty triage replaces an issues.json left by an earlier run."""

    def load_queue(dandiset: str, /) -> tuple[list[dict], list[dict]]:
        return [], []

    monkeypatch.setattr(issues, "load_queue", load_queue)
    json_file_path = tmp_path / "issues.json"
    json_file_path.write_text('[{"rank": 1}]')
    monkeypatch.setattr(sys, "argv", ["issues.py", "--json", str(json_file_path)])

    issues.main()

    groups = json.loads(json_file_path.read_text())
    assert groups == []


_ROW = dict(
    within_dandiset_path="sub-mouse1/sub-mouse1_ses-day2_ecephys.nwb",
    dandiset_id="000123",
    status="failed",
    job_id="job-1",
)


@pytest.mark.ai_generated
@pytest.mark.parametrize(
    ("query", "expected_match"),
    [
        ({"dandiset": ["000123"]}, True),
        ({"dandiset": ["000999"]}, False),
        ({"subject": ["mouse1"], "session": ["day2"]}, True),
        ({"subject": ["mouse2"]}, False),
        ({"dandiset": ["000123"], "status": ["success"]}, False),
        ({"job": ["job-1"], "status": ["failed"]}, True),
    ],
    ids=["dandiset", "other-dandiset", "subject-and-session", "other-subject", "other-status", "job-and-status"],
)
def test_matches_page_filter(query: dict, expected_match: bool) -> None:
    match = fetch_job.matches_page_filter(row=_ROW, query=query)
    assert match == expected_match


@pytest.mark.ai_generated
@pytest.mark.parametrize(
    ("page_status", "expected_statuses"),
    [("failed", ["failed", "partial_success"]), ("success", ["successful"]), ("queued", ["pending"])],
)
def test_matches_page_filter_selects_the_statuses_the_page_shows_alike(
    page_status: str, expected_statuses: list[str]
) -> None:
    """The page shows a partial success as failed, so a link to its failed jobs selects both."""
    query = {"job": ["job-1"], "status": [page_status]}
    statuses = ["pending", "stalled", "failed", "partial_success", "successful", "unknown"]

    matches = [
        status for status in statuses if fetch_job.matches_page_filter(row={**_ROW, "status": status}, query=query)
    ]

    assert matches == expected_statuses


@pytest.mark.ai_generated
def test_main_refuses_a_page_link_without_filters(monkeypatch: pytest.MonkeyPatch) -> None:
    """A link that would select every job is refused before any queue is read."""

    def load_queue(dandiset: str, /) -> tuple[list[dict], list[dict]]:
        pytest.fail("the queue was read for an unfiltered page link")

    monkeypatch.setattr(fetch_job, "load_queue", load_queue)
    monkeypatch.setattr(
        sys, "argv", ["fetch_job.py", "https://dandi-compute.github.io/dandi-compute-page/?view=issues"]
    )

    with pytest.raises(SystemExit):
        fetch_job.main()


@pytest.mark.ai_generated
def test_first_error_block_ends_before_the_work_dir() -> None:
    block = fetch_job.first_error_block(_TRACEBACK_LOG)
    assert block.splitlines()[-1] == "  ZeroDivisionError: division by zero"


_REPORT = """\
# ZeroDivisionError (spikesort_lupin)

- **Verdict:** PIPELINE.

## A. First cause

### Evidence

- a log line

### Reproduce

```bash
# a shell comment, not a heading
```

## B. Second cause

Text.
"""


@pytest.mark.ai_generated
def test_collapse_heads_each_cause_over_a_collapsed_section() -> None:
    title, parts, block = build_report.collapse(text=_REPORT, number="003")

    assert title == "Cause 3: ZeroDivisionError (spikesort_lupin)"
    assert parts == ["Cause 3A: First cause", "Cause 3B: Second cause"]
    assert "### Cause 3\n\n<details><summary><b>ZeroDivisionError (spikesort_lupin)</b></summary>" in block
    assert "#### Cause 3A\n\n<details><summary><b>First cause</b></summary>" in block
    assert "#### Cause 3B\n\n<details><summary><b>Second cause</b></summary>" in block
    assert "<details><summary><b>Evidence</b></summary>" in block
    assert "<details><summary><b>Reproduce</b></summary>" in block
    assert block.count("<details>") == 5
    assert block.count("</details>") == 5
    assert "# a shell comment, not a heading" in block


@pytest.mark.ai_generated
@pytest.mark.parametrize("heading", ["### Cause 3\n", "#### Cause 3A\n", "#### Cause 3B\n"])
def test_collapse_keeps_cause_headings_outside_every_details(heading: str) -> None:
    """A link to #cause-3a lands on a heading that a collapsed section does not hide."""
    _, _, block = build_report.collapse(text=_REPORT, number="003")

    before = block[: block.index(heading)]
    assert before.count("<details>") == before.count("</details>")


@pytest.mark.ai_generated
def test_main_writes_a_record_with_one_final_newline(monkeypatch: pytest.MonkeyPatch, tmp_path: pathlib.Path) -> None:
    """The record passes the end-of-file-fixer hook as written."""
    intro_file_path = tmp_path / "intro.md"
    intro_file_path.write_text("# Report: v1.5.2 common issues investigation\n\n## Summary\n\nOne cause.\n")
    report_file_path = tmp_path / "001-zero-division.md"
    report_file_path.write_text(_REPORT)
    record_file_path = tmp_path / "record.md"
    monkeypatch.setattr(
        sys,
        "argv",
        ["build_report.py", "--intro", str(intro_file_path), "--out", str(record_file_path), str(report_file_path)],
    )

    build_report.main()

    record = record_file_path.read_text()
    assert record.endswith("</details>\n")
    assert not record.endswith("\n\n")


@pytest.mark.ai_generated
def test_main_puts_the_reports_under_their_own_section(monkeypatch: pytest.MonkeyPatch, tmp_path: pathlib.Path) -> None:
    """GitHub anchors a "### Cause 3B" heading as #cause-3b, which later records link to."""
    intro_file_path = tmp_path / "intro.md"
    intro_file_path.write_text("# Report: v1.5.2 common issues investigation\n\n## Summary\n\nOne cause.\n")
    report_file_path = tmp_path / "003-zero-division.md"
    report_file_path.write_text(_REPORT)
    record_file_path = tmp_path / "record.md"
    monkeypatch.setattr(
        sys,
        "argv",
        ["build_report.py", "--intro", str(intro_file_path), "--out", str(record_file_path), str(report_file_path)],
    )

    build_report.main()

    record = record_file_path.read_text()
    assert "- Reports, one section per new cause:\n  - Cause 3: ZeroDivisionError (spikesort_lupin)\n" in record
    assert "\n## Reports\n" in record
    assert record.index("## Reports") < record.index("### Cause 3\n") < record.index("#### Cause 3B\n")


@pytest.mark.ai_generated
def test_main_separates_one_report_from_the_next(monkeypatch: pytest.MonkeyPatch, tmp_path: pathlib.Path) -> None:
    intro_file_path = tmp_path / "intro.md"
    intro_file_path.write_text("# Report: v1.5.2 common issues investigation\n\n## Summary\n\nTwo causes.\n")
    first_report_file_path = tmp_path / "001-killed.md"
    first_report_file_path.write_text("# Killed (preprocessing)\n\n- **Verdict:** INFRA.\n")
    second_report_file_path = tmp_path / "002-zero-division.md"
    second_report_file_path.write_text(_REPORT)
    record_file_path = tmp_path / "record.md"
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "build_report.py",
            "--intro",
            str(intro_file_path),
            "--out",
            str(record_file_path),
            str(first_report_file_path),
            str(second_report_file_path),
        ],
    )

    build_report.main()

    record = record_file_path.read_text()
    assert "</details>\n\n---\n\n### Cause 2\n" in record
    assert "</details>\n\n---\n\n#### Cause 2A\n" in record
    assert "</details>\n\n---\n\n#### Cause 2B\n" in record
    assert record.count("\n---\n") == 3


@pytest.mark.ai_generated
def test_main_builds_a_record_without_reports(monkeypatch: pytest.MonkeyPatch, tmp_path: pathlib.Path) -> None:
    """When every cause was seen before, the record is the intro with its Contents and nothing after it."""
    intro_file_path = tmp_path / "intro.md"
    intro_file_path.write_text(
        "# Report: v1.5.2 common issues investigation\n\n## Summary\n\nNo new cause.\n\n## Seen before\n\n"
        "- [2026-11-30 cause 2](2026-11-30.md#cause-2): Join mismatch (Nextflow head), 1 job: job-26120184e82a\n"
    )
    record_file_path = tmp_path / "record.md"
    monkeypatch.setattr(
        sys, "argv", ["build_report.py", "--intro", str(intro_file_path), "--out", str(record_file_path)]
    )

    build_report.main()

    record = record_file_path.read_text()
    assert "## Contents\n\n- Summary\n- Seen before\n\n## Summary" in record
    assert "## Reports" not in record
    assert record.endswith("job-26120184e82a\n")


_EARLIER_RECORD = """\
# Report: v1.5.2 common issues investigation

## Seen before

- [2026-11-23 cause 1](2026-11-23.md#cause-1): Resampling produced nonfinite values, 1 job: job-261130aaaaaa

## Actions by owner

- [ ] Archive job-261130bbbbbb (2).

## Reports

### Cause 2

**Join mismatch**

| job-261130bbbbbb | 000552 |

### Cause 4

**Tasks lost**

| job-261130cccccc | 001697 |

#### Cause 4A

**Work directory missing**

| job-261130cccccc-2 | 001873 |

### Cause 5 is not a cause heading, and job-261130eeeeee stays under cause 4A
"""


@pytest.mark.ai_generated
def test_listed_before_names_the_cause_of_each_job(tmp_path: pathlib.Path) -> None:
    (tmp_path / "2026-11-30.md").write_text(_EARLIER_RECORD)
    (tmp_path / "README.md").write_text("| job-261130dddddd | an id in the index is not a listing |\n")

    listed = issues.listed_before(tmp_path)

    assert listed == {
        "job-261130aaaaaa": ["2026-11-23.md#cause-1"],
        "job-261130bbbbbb": ["2026-11-30.md", "2026-11-30.md#cause-2"],
        "job-261130cccccc": ["2026-11-30.md#cause-4"],
        "job-261130cccccc-2": ["2026-11-30.md#cause-4a"],
        "job-261130eeeeee": ["2026-11-30.md#cause-4a"],
    }
