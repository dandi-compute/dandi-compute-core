"""
The email sent when a weekly assessment pull request opens (`.github/workflows/email_assessment.yml`).

It gives the pull request's link and what ran in the days the assessment covers, read from the
``jobs.tsv`` tables of the queue and its archive. The assessment itself covers only failed AIND jobs.
The email is kept short enough to read in 30 seconds. The job IDs go in the workflow run's summary.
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
#: The sentence that opens the pull request's description (see `docs/assessments/README.md`).
_CAUSES_RE = re.compile(
    r"(?P<new_jobs>\d+) falls? under (?P<new>\d+) new causes?, "
    r"and (?P<old_jobs>\d+) under (?P<old>\d+) causes? seen before"
)
#: The sorter each kind of AIND parameter set selects, where its name does not say so.
_SORTER_LABELS = {"default": "Kilosort 4", "lupin": "Lupin", "dartsort": "DARTsort"}
_STEPS_SHOWN = 3


@beartype.beartype
@dataclasses.dataclass(frozen=True)
class AssessmentEmail:
    """The subject and plain-text body of the assessment email, and the job IDs in Markdown."""

    subject: str
    body: str
    job_ids: str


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
    """What a job ran, whatever the version: the sorter of an AIND job, or else the pipeline."""
    if entry.job.pipeline == "lfp":
        return "LFP"
    registry = _PARAMS_REGISTRIES.get(entry.job.pipeline, {})
    keys = (key for key, value in registry.items() if entry.job.params and value["md5"].startswith(entry.job.params))
    name = next(keys, entry.job.params).split("-v")[0]
    return _SORTER_LABELS.get(name, name)


@beartype.beartype
def _counts(entries: list[JobCapsule], /) -> str:
    successful = sum(entry.status == "successful" for entry in entries)
    return f"{successful} ✅  {len(entries) - successful} ❌"


@beartype.beartype
def _job_ids(entries: list[JobCapsule], /) -> str:
    return ",".join(sorted(entry.job.job_id.removeprefix("job-") for entry in entries))


@beartype.beartype
def compose_assessment_email(
    *, record: str, entries: Iterable[JobCapsule], link: str, ids_link: str, description: str = ""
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
    link : str
        The URL of the pull request.
    ids_link : str
        The URL of the page that shows the job IDs.
    description : str, optional
        The description of the pull request, which counts the causes of the failures.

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
    groups = collections.defaultdict(list)
    for entry in ran:
        groups[_label(entry)].append(entry)
    ordered = sorted(groups.items(), key=lambda item: (-len(item[1]), item[0]))
    successful = [entry for entry in ran if entry.status == "successful"]
    failed = [entry for entry in ran if entry.status == "failed"]
    # A step is recorded as "job_dispatch (job-dispatch)", the process and its task's tag.
    steps = collections.Counter(re.sub(r" \([^)]*\)", "", entry.failure_step or "unknown") for entry in failed)
    processed = _format_bytes(sum(entry.asset_size_bytes or 0 for entry in successful))

    lines = [f"{len(ran)} jobs ran: {_counts(ran)}  ({processed} processed)", ""]
    lines += [f"{label}: {_counts(group)}" for label, group in ordered]
    lines += [""]
    if steps:
        top_steps = sorted(steps.items(), key=lambda item: (-item[1], item[0]))[:_STEPS_SHOWN]
        lines += ["Failed most at: " + ", ".join(f"{step} ({count})" for step, count in top_steps)]
    causes = _CAUSES_RE.search(description)
    if causes is not None:
        lines += [
            "AIND causes: {new} new ({new_jobs} jobs), {old} known ({old_jobs} jobs)".format(**causes.groupdict())
        ]
    lines += ["", f"Review: {link}", f"Job IDs: {ids_link}"]

    id_lines = [f"### Jobs that ran {since} to {until}"]
    for label, group in ordered:
        for status in ("successful", "failed"):
            selected = [entry for entry in group if entry.status == status]
            if selected:
                id_lines += ["", f"**{label}, {status} ({len(selected)})**", "", "```", _job_ids(selected), "```"]

    subject = f"DANDI Compute {since[5:]} to {until[5:]}: {len(successful)} succeeded, {len(failed)} failed"
    return AssessmentEmail(subject=subject, body="\n".join(lines) + "\n", job_ids="\n".join(id_lines) + "\n")
