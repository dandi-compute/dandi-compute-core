"""Tests of the email announcing a weekly assessment."""

import pathlib

import pytest
from click.testing import CliRunner

from dandi_compute_code._cli import _dandicompute_group
from dandi_compute_code.queue import JobCapsule, JobInfo, PipelineQueue, compose_assessment_email

_RECORD = "# Report: 2026-12-21_2026-12-27 common issues investigation\n\nSee 2026-01-01_2026-01-02.\n"
_LINK = "https://github.com/dandi-compute/dandi-compute-core/pull/1"


def _entry(
    *,
    number: int,
    status: str,
    completed: str | None,
    size: int | None = 1_500_000_000,
    pipeline: str = "aind+ephys",
    params: str = "82a9959",
    dandiset_id: str = "000409",
    failure_step: str | None = None,
) -> JobCapsule:
    job = JobInfo(
        job_id=f"job-26122{number:07d}",
        dandiset_id=dandiset_id,
        within_dandiset_path="sub-1/sub-1.nwb",
        pipeline=pipeline,
        version="1.5.3",
        params=params,
        config="",
        codebase="",
    )
    return JobCapsule(
        job=job,
        content_id=None,
        asset_size_bytes=size,
        status=status,
        failure_step=failure_step,
        created_at="2026-12-20T23:00:00-05:00",
        job_completion_time=completed,
    )


def _entries() -> list[JobCapsule]:
    entries = [
        _entry(number=1, status="successful", completed="2026-12-21T00:00:00-05:00"),
        _entry(number=2, status="successful", completed="2026-12-27T23:59:00-05:00", pipeline="lfp", params="2f6768c"),
        _entry(
            number=3, status="failed", completed="2026-12-22T01:00:00-05:00", failure_step="job_dispatch (job-dispatch)"
        ),
        _entry(number=4, status="failed", completed="2026-12-22T01:00:00-05:00", params="unknown", size=None),
        _entry(number=5, status="successful", completed="2026-12-20T23:59:00-05:00"),
        _entry(number=6, status="failed", completed="2026-12-28T00:00:00-05:00"),
        _entry(number=7, status="pending", completed=None),
        _entry(number=8, status="failed", completed="2026-12-22T01:00:00-05:00", dandiset_id="001849"),
    ]
    return entries


@pytest.mark.ai_generated
def test_compose_assessment_email() -> None:
    entries = _entries()

    # A capsule listed by both tables counts once.
    email = compose_assessment_email(
        record=_RECORD, entries=[*entries, entries[2]], title="Added it", link=_LINK, description="\nTwo failed.\n\n- x"
    )

    assert email.subject == "DANDI Compute week 2026-12-21 to 2026-12-27: 2 succeeded, 2 failed"
    assert email.body == f"""Added it
{_LINK}

Two failed.

WHAT RAN, 2026-12-21 to 2026-12-27
4 jobs: 2 succeeded, 2 failed, 3 GB processed
- AIND lupin-v1.5.3: 1 succeeded, 1 failed, 2 GB processed
- AIND unknown: 0 succeeded, 1 failed, 0 B processed
- LFP: 1 succeeded, 0 failed, 2 GB processed
0 new jobs were formed.

FAILED AT
- job_dispatch: 1
- no step recorded: 1

SUCCESSFUL JOBS, AIND lupin-v1.5.3 (1)
261220000001

SUCCESSFUL JOBS, LFP (1)
261220000002

FAILED JOBS, AIND lupin-v1.5.3 (1)
261220000003

FAILED JOBS, AIND unknown (1)
261220000004
"""


@pytest.mark.ai_generated
@pytest.mark.parametrize("scope", ["v1.5.2", "2026-12-21_open", "all"])
def test_compose_assessment_email_requires_an_interval(scope: str) -> None:
    with pytest.raises(ValueError, match="names no interval"):
        compose_assessment_email(record=f"# Report: {scope} common issues\n", entries=[], title="Added it", link=_LINK)


@pytest.mark.ai_generated
def test_jobs_email_command_writes_the_output(tmp_path: pathlib.Path) -> None:
    record_path = tmp_path / "record.md"
    record_path.write_text(_RECORD)
    table_path = tmp_path / "jobs.tsv"
    PipelineQueue(entries=_entries()).to_tsv(table_path)
    output_path = tmp_path / "output"

    arguments = ["jobs", "email", str(record_path), "--table", str(table_path), "--title", "Added it", "--link", _LINK]
    result = CliRunner().invoke(_dandicompute_group, [*arguments, "--output", str(output_path)])

    assert result.exit_code == 0, result.output
    lines = output_path.read_text().splitlines()
    assert lines[0] == "subject=DANDI Compute week 2026-12-21 to 2026-12-27: 2 succeeded, 2 failed"
    assert lines[1].startswith("body<<BODY_")
    assert lines[-1] == lines[1].removeprefix("body<<")
