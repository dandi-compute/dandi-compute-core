"""
The email sent when a weekly assessment pull request opens (`.github/workflows/email_assessment.yml`).

It gives the pull request's link and what ran in the days the assessment covers, read from the
``jobs.tsv`` tables of the queue and its archive. The assessment itself covers only failed AIND jobs.
"""

import collections
import dataclasses
import datetime
import re
from collections.abc import Iterable

import beartype

from ._globals import _PARAMS_REGISTRIES
from ._job_capsule import JobCapsule

#: The assessments leave this Dandiset out, since it only holds test runs.
_TEST_DANDISET_ID = "001849"
_INTERVAL_RE = re.compile(r"^# Report: .*?(\d{4}-\d{2}-\d{2})_(\d{4}-\d{2}-\d{2})\b", re.MULTILINE)
_PIPELINE_LABELS = {"aind+ephys": "AIND", "lfp": "LFP"}


@beartype.beartype
@dataclasses.dataclass(frozen=True)
class AssessmentEmail:
    """The subject and plain-text body of the assessment email."""

    subject: str
    body: str


@beartype.beartype
def _format_bytes(size: int, /) -> str:
    value = float(size)
    for unit in ("B", "kB", "MB", "GB"):
        if value < 1000:
            return f"{value:.0f} {unit}"
        value /= 1000
    return f"{value:.2f} TB"


@beartype.beartype
def _label(entry: JobCapsule, /) -> str:
    """The pipeline and parameter set of a job, such as ``AIND lupin-v1.5.3``."""
    pipeline = _PIPELINE_LABELS.get(entry.job.pipeline, entry.job.pipeline)
    if entry.job.pipeline == "lfp":
        return pipeline
    registry = _PARAMS_REGISTRIES.get(entry.job.pipeline, {})
    keys = [key for key, value in registry.items() if entry.job.params and value["md5"].startswith(entry.job.params)]
    params = next((key for key in keys if "-v" in key), keys[0] if keys else entry.job.params)
    return f"{pipeline} {params}"


@beartype.beartype
def _size(entries: Iterable[JobCapsule], /) -> int:
    return sum(entry.asset_size_bytes or 0 for entry in entries)


@beartype.beartype
def _result(entries: list[JobCapsule], /) -> str:
    successful = [entry for entry in entries if entry.status == "successful"]
    return (
        f"{len(successful)} succeeded, {len(entries) - len(successful)} failed, "
        f"{_format_bytes(_size(successful))} processed"
    )


@beartype.beartype
def _job_ids(entries: list[JobCapsule], /) -> str:
    return ",".join(sorted(entry.job.job_id.removeprefix("job-") for entry in entries))


@beartype.beartype
def compose_assessment_email(
    *, record: str, entries: Iterable[JobCapsule], title: str, link: str, description: str = ""
) -> AssessmentEmail:
    """
    Compose the email announcing an assessment pull request.

    A job counts for the day it ended, as in the assessment. Bytes processed are the sizes of the
    input files of the successful jobs.

    Parameters
    ----------
    record : str
        The text of the assessment record, whose title names the days it covers.
    entries : iterable of JobCapsule
        The job capsules of the queue and of its archive.
    title : str
        The title of the pull request.
    link : str
        The URL of the pull request.
    description : str, optional
        The description of the pull request. Its first line is quoted.

    Raises
    ------
    ValueError
        If the record's title names no closed interval of days.
    """
    interval = _INTERVAL_RE.search(record)
    if interval is None:
        message = "The title of the assessment record names no interval of days."
        raise ValueError(message)
    since, until = (datetime.date.fromisoformat(day).isoformat() for day in interval.groups())

    # An archived capsule can be in both tables until it is pruned from the queue.
    unique = {entry.job.job_id: entry for entry in entries if entry.job.dandiset_id != _TEST_DANDISET_ID}
    ran = [
        entry
        for entry in unique.values()
        if entry.status in ("successful", "failed") and since <= (entry.job_completion_time or "")[:10] <= until
    ]
    formed = sum(since <= (entry.created_at or "")[:10] <= until for entry in unique.values())
    groups = collections.defaultdict(list)
    for entry in ran:
        groups[_label(entry)].append(entry)
    by_status = {status: [entry for entry in ran if entry.status == status] for status in ("successful", "failed")}
    # A step is recorded as "job_dispatch (job-dispatch)", the process and its task's tag.
    steps = collections.Counter(
        re.sub(r" \([^)]*\)", "", entry.failure_step or "no step recorded") for entry in by_status["failed"]
    )

    lines = [title, link]
    quoted = next((line.strip() for line in description.splitlines() if line.strip()), "")
    if quoted:
        lines += ["", quoted]
    lines += ["", f"WHAT RAN, {since} to {until}", f"{len(ran)} jobs: {_result(ran)}"]
    lines += [f"- {label}: {_result(group)}" for label, group in sorted(groups.items())]
    lines += [f"{formed} new jobs were formed."]
    if steps:
        lines += ["", "FAILED AT"]
        lines += [f"- {step}: {count}" for step, count in sorted(steps.items(), key=lambda item: (-item[1], item[0]))]
    for status, heading in (("successful", "SUCCESSFUL JOBS"), ("failed", "FAILED JOBS")):
        for label, group in sorted(groups.items()):
            selected = [entry for entry in group if entry.status == status]
            if selected:
                lines += ["", f"{heading}, {label} ({len(selected)})", _job_ids(selected)]

    subject = (
        f"DANDI Compute week {since} to {until}: "
        f"{len(by_status['successful'])} succeeded, {len(by_status['failed'])} failed"
    )
    return AssessmentEmail(subject=subject, body="\n".join(lines) + "\n")
