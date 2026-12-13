"""
The ledger of every blob the blob backup copied, kept for good, and the report of blobs copied twice.

The blob backup copies a blob only when the mirror has no copy of the bucket's size, so each blob should
be copied once, ever. As it copies, it appends one line per blob to the ledger (``BLOB_COPIES_PATH``),
with these tab-separated columns:

- ``copied_after`` and ``copied_before``: when it was copied, in UTC. For a copy recorded as it was
  made, that is when the backup found the blob missing and the moment s5cmd reported it. A task finds a
  blob missing when it starts listing the blob's prefix (the blob array) or checking the blob (the priority
  blob backup), and only copies it once every prefix or blob is checked, maybe hours later. Copies recorded
  before 0.13.20, and those of a prefix that could not be listed, start at the s5cmd command instead.
- ``key``: the blob's key in the bucket, ``blobs/...``.
- ``job``: the SLURM array job and task, ``{array job}_{task}``, or ``manual``.
- ``size``: the size of the local copy once copied, empty when it could not be read.
- ``source``: ``live`` when recorded as it was made, ``log`` when recovered from a task's log by
  ``backfill_blob_copies``.

A task copies a blob at most once, so two rows of one blob by one job are one copy recorded twice:
the report keeps one of them, the ``live`` one when there is one. Nothing about repeats is stored, so a
backfill can come at any time. ``report_blob_copies`` orders each
blob's copies and explains every copy after the first by what the other ledgers say happened in between:

- ``checksum-deleted {time}``: the checksum verification deleted the copy before as not matching the
  bucket (a ``deleted`` event of ``checksum_mismatches.tsv``).
- ``not-in-bucket-deleted {time}`` or ``not-in-bucket-gone {time}``: the copy before was deleted, or went,
  from the mirror as no longer in the bucket, and the blob came back (``not_in_bucket.tsv``).
- ``evicted {time}``: the copy before was deleted to keep its partition under its target share of disk,
  and a later eviction plan no longer kept it off the mirror (``evicted.tsv``).
- ``size-changed {before} {now}``: the copy before had another size, so the blob changed in the bucket.
- ``priority-race {job}``: the priority blob backup (``{job}``, a job without an array task) and a task of the
  blob array copied it at overlapping times, from finding it missing to copying it. Each found it missing
  before the other's copy was in place.
- ``unexplained``: none of those.
"""

import collections
import dataclasses
import datetime
import fcntl
import os
import pathlib
import re
import subprocess
import typing

import beartype

from ._checksums import LEDGER_PATH
from ._evicted import EVICTED_COLUMNS, EVICTED_PATH
from ._not_in_bucket import NOT_IN_BUCKET_RECORD_PATH

BLOB_COPIES_PATH = pathlib.Path("/orcd/data/dandi/001/backup/blob_copies.tsv")
BLOB_COPY_REPEATS_PATH = pathlib.Path("/orcd/data/dandi/001/backup/blob_copy_repeats.tsv")
BACKUP_LOG_DIRECTORY = pathlib.Path("/orcd/data/dandi/001/backup/logs")
UNEXPLAINED = "unexplained"
PRIORITY_RACE = "priority-race"

_COLUMNS = ("copied_after", "copied_before", "key", "job", "size", "source")
_REPEAT_COLUMNS = (
    "copied_after",
    "copied_before",
    "key",
    "job",
    "size",
    "source",
    "copy",
    "explanation",
    "previous_job",
    "previous_copied_after",
    "previous_copied_before",
    "previous_size",
)
_CHECKSUM_LEDGER_COLUMNS = ("time", "event", "key", "path", "observed", "expected", "job")
_NOT_IN_BUCKET_COLUMNS = ("time", "event", "key", "path", "job")
_DELETION_LABELS = (
    (_CHECKSUM_LEDGER_COLUMNS, {"deleted": "checksum-deleted"}),
    (_NOT_IN_BUCKET_COLUMNS, {"deleted": "not-in-bucket-deleted", "gone": "not-in-bucket-gone"}),
    (EVICTED_COLUMNS, {"evicted": "evicted"}),
)
_COPY_PREFIX = "s3://dandiarchive/"
# Both the current and the pre-rename job name, so task logs written before the ``dc-`` rename that
# are still inside the backup log directory's retention window keep being read into the ledger.
_BLOB_LOG_NAME = re.compile(r"(?:dc-Backup-Blobs|DANDI-Backup-Blobs)-(\d+)_(\d+)\.log")
_TASK_START = re.compile(r"^(\S+) starting backup_blobs task ")
_TIME_FORMAT = "%Y-%m-%dT%H:%M:%SZ"


@dataclasses.dataclass
class BlobCopiesReport:
    #: The report, as text.
    text: str
    #: How many copies of blobs copied before, in the window, nothing explains.
    recent_unexplained: int


@beartype.beartype
def format_time(moment: datetime.datetime | None, /) -> str:
    """A UTC time as the ledgers write it, or an empty string."""
    text = "" if moment is None else moment.astimezone(datetime.timezone.utc).strftime(_TIME_FORMAT)
    return text


@beartype.beartype
def parse_time(text: str, /) -> datetime.datetime | None:
    """An ISO 8601 time, taken as UTC when it has no offset, or None when it is not one."""
    try:
        moment = datetime.datetime.fromisoformat(text.strip().replace("Z", "+00:00"))
    except ValueError:
        return None
    if moment.tzinfo is None:
        moment = moment.replace(tzinfo=datetime.timezone.utc)
    return moment


@beartype.beartype
def parse_copy_line(line: str, /) -> tuple[str, str] | None:
    """The key and local path of a blob s5cmd reports copying, ``cp s3://dandiarchive/blobs/... <path>``."""
    fields = line.split()
    if len(fields) >= 3 and fields[0] == "cp" and fields[1].startswith(_COPY_PREFIX + "blobs/"):
        return fields[1][len(_COPY_PREFIX) :], fields[2]
    return None


@beartype.beartype
def current_job() -> str:
    """The SLURM job this runs in, as the ledgers name it: ``{array job}_{task}``, the job ID, or ``manual``."""
    job = os.environ.get("SLURM_JOB_ID", "manual")
    if "SLURM_ARRAY_JOB_ID" in os.environ:
        job = f"{os.environ['SLURM_ARRAY_JOB_ID']}_{os.environ.get('SLURM_ARRAY_TASK_ID', '')}"
    return job


@beartype.beartype
def _file_size(path: str | pathlib.Path, /) -> str:
    try:
        size = str(os.stat(path).st_size)
    except OSError:
        size = ""
    return size


@beartype.beartype
def _write_rows(
    *, stream: typing.BinaryIO, path: pathlib.Path, columns: tuple[str, ...], rows: list[dict[str, str]]
) -> None:
    """Append rows to a stream opened on ``path`` for appending and locked, after the header or a cut-short write."""
    end = stream.seek(0, os.SEEK_END)
    text = ""
    if end == 0:
        text = "\t".join(columns) + "\n"
    else:
        with path.open(mode="rb") as reader:
            reader.seek(end - 1)
            if reader.read(1) != b"\n":
                text = "\n"
    text += "".join("\t".join(" ".join(row[column].split()) for column in columns) + "\n" for row in rows)
    stream.write(text.encode("utf-8"))


@beartype.beartype
def _append_rows(*, path: pathlib.Path, columns: tuple[str, ...], rows: list[dict[str, str]]) -> None:
    """Append rows under a lock, after the header when the file is new and a newline if a write was cut short."""
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open(mode="ab") as stream:
        fcntl.flock(stream, fcntl.LOCK_EX)
        _write_rows(stream=stream, path=path, columns=columns, rows=rows)


@beartype.beartype
def record_blob_copy(
    *,
    key: str,
    local_path: str | pathlib.Path,
    copied_after: datetime.datetime,
    ledger_path: pathlib.Path | None = None,
) -> None:
    """Append one copy the blob backup just made to the ledger. A failure is printed, not raised."""
    ledger_path = ledger_path or BLOB_COPIES_PATH
    row = {
        "copied_after": format_time(copied_after),
        "copied_before": format_time(datetime.datetime.now(tz=datetime.timezone.utc)),
        "key": key,
        "job": current_job(),
        "size": _file_size(local_path),
        "source": "live",
    }
    try:
        _append_rows(path=ledger_path, columns=_COLUMNS, rows=[row])
    except OSError as error:
        print(f"[NOT IN LEDGER] could not record the copy of {key} in {ledger_path}: {error}", flush=True)


@beartype.beartype
def copy_and_record(
    *,
    command: str,
    ledger_path: pathlib.Path | None = None,
    found_missing: dict[str, datetime.datetime] | None = None,
) -> int:
    """
    Run an s5cmd command, pass its output on as it comes, and record each blob it reports copying.

    A copy is recorded before its line is passed on, so a copy whose line is in the task's log is already
    in the ledger, and ``backfill_blob_copies`` does not add it again. Returns the command's exit status.

    ``found_missing`` maps a blob's key to when the caller found it missing, which the ledger records as
    when its copy started. A blob not in it started with the command.
    """
    found_missing = found_missing or {}
    started = datetime.datetime.now(tz=datetime.timezone.utc)
    process = subprocess.Popen(
        command, shell=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, encoding="utf-8", bufsize=1
    )
    for line in process.stdout:
        copy = parse_copy_line(line)
        if copy is not None:
            copied_after = found_missing.get(copy[0], started)
            record_blob_copy(key=copy[0], local_path=copy[1], copied_after=copied_after, ledger_path=ledger_path)
        print(line, end="", flush=True)
    status = process.wait()
    return status


@beartype.beartype
def _read_rows(path: pathlib.Path, /, *, columns: tuple[str, ...]):
    """The complete rows of a tab-separated file with these columns, as dicts. Malformed lines are skipped."""
    with path.open(encoding="utf-8", errors="replace") as stream:
        for line in stream:
            if not line.endswith("\n"):
                break
            fields = line[:-1].split("\t")
            if len(fields) != len(columns) or fields[0] == columns[0]:
                continue
            yield dict(zip(columns, fields))


@beartype.beartype
def backfill_blob_copies(*, log_directory: pathlib.Path | None = None, ledger_path: pathlib.Path | None = None) -> int:
    """
    Add to the ledger the copies the blob backup's task logs name that it does not hold yet.

    For the copies made before the backup recorded them itself. A copy counts as held when the ledger has
    the same key for the same job, so running this again adds nothing. Its time is between the task's last
    ``starting backup_blobs task`` line before it and the log's last change.

    Returns how many copies were added. The logs and the ledger default to their places on the cluster.
    """
    log_directory = log_directory or BACKUP_LOG_DIRECTORY
    ledger_path = ledger_path or BLOB_COPIES_PATH
    ledger_path.parent.mkdir(parents=True, exist_ok=True)
    # The ledger stays locked from reading what it holds to appending, so a running task's own record of a
    # copy (which it makes before the copy's line reaches its log) lands either before this reads the
    # ledger or after it appends, never in between, where it would be added again from the log.
    with ledger_path.open(mode="ab") as stream:
        fcntl.flock(stream, fcntl.LOCK_EX)
        held = {(row["key"], row["job"]) for row in _read_rows(ledger_path, columns=_COLUMNS)}
        rows = _logged_copies(log_directory=log_directory, held=held)
        if rows:
            _write_rows(stream=stream, path=ledger_path, columns=_COLUMNS, rows=rows)
    return len(rows)


@beartype.beartype
def _logged_copies(*, log_directory: pathlib.Path, held: set[tuple[str, str]]) -> list[dict[str, str]]:
    """The copies the blob backup's task logs name that are not in ``held``, as ledger rows."""
    logs = []
    for path in log_directory.iterdir():
        match = _BLOB_LOG_NAME.fullmatch(path.name)
        if match is not None:
            logs.append((int(match.group(1)), int(match.group(2)), path))
    rows = []
    for array_job, task, path in sorted(logs):
        job = f"{array_job}_{task}"
        modified = datetime.datetime.fromtimestamp(path.stat().st_mtime, tz=datetime.timezone.utc)
        started = None
        with path.open(encoding="utf-8", errors="replace") as stream:
            for line in stream:
                if not line.endswith("\n"):
                    break
                start = _TASK_START.match(line)
                if start is not None:
                    started = parse_time(start.group(1))
                    continue
                copy = parse_copy_line(line)
                if copy is None or (copy[0], job) in held:
                    continue
                held.add((copy[0], job))
                rows.append(
                    {
                        "copied_after": format_time(started),
                        "copied_before": format_time(modified),
                        "key": copy[0],
                        "job": job,
                        "size": _file_size(copy[1]),
                        "source": "log",
                    }
                )
    return rows


@beartype.beartype
def _read_deletions(*, keys: set[str], paths: tuple[pathlib.Path, pathlib.Path, pathlib.Path]) -> dict[str, list]:
    """Each of these blobs' deletions from the mirror, as (time, label), oldest first, from every ledger."""
    deletions = collections.defaultdict(list)
    for path, (columns, labels) in zip(paths, _DELETION_LABELS):
        if not path.exists():
            continue
        for row in _read_rows(path, columns=columns):
            if row["key"] in keys and row["event"] in labels:
                moment = parse_time(row["time"])
                if moment is not None:
                    deletions[row["key"]].append((moment, f"{labels[row['event']]} {format_time(moment)}"))
    for events in deletions.values():
        events.sort()
    return dict(deletions)


@beartype.beartype
def _explain(*, previous: dict[str, str], row: dict[str, str], deletions: list) -> str:
    """Why a blob copied before (``previous``) was copied again (``row``), or ``UNEXPLAINED``."""
    after = parse_time(previous["copied_after"])
    before = parse_time(row["copied_before"])
    for moment, label in deletions:
        if (after is None or moment >= after) and (before is None or moment <= before):
            return label
    if previous["size"] and row["size"] and previous["size"] != row["size"]:
        return f"size-changed {previous['size']} {row['size']}"
    priority_jobs = [copy["job"] for copy in (previous, row) if copy["job"].isdigit()]
    array_jobs = [copy["job"] for copy in (previous, row) if "_" in copy["job"]]
    if len(priority_jobs) == 1 and len(array_jobs) == 1 and _overlap(first=previous, second=row):
        return f"{PRIORITY_RACE} {priority_jobs[0]}"
    return UNEXPLAINED


@beartype.beartype
def _overlap(*, first: dict[str, str], second: dict[str, str]) -> bool:
    """Whether two copies' times overlap, taking a missing bound as open."""
    first_after, first_before = parse_time(first["copied_after"]), parse_time(first["copied_before"])
    second_after, second_before = parse_time(second["copied_after"]), parse_time(second["copied_before"])
    starts_in_time = first_after is None or second_before is None or first_after <= second_before
    ends_in_time = second_after is None or first_before is None or second_after <= first_before
    overlap = starts_in_time and ends_in_time
    return overlap


@beartype.beartype
def _distinct_copies(path: pathlib.Path, /) -> list[dict[str, str]]:
    """The ledger's rows, one per blob and job, the ``live`` one where a backfill also added it from the log."""
    copies: dict[tuple[str, str], dict[str, str]] = {}
    for row in _read_rows(path, columns=_COLUMNS):
        held = copies.setdefault((row["key"], row["job"]), row)
        if held["source"] != "live" and row["source"] == "live":
            copies[(row["key"], row["job"])] = row
    rows = list(copies.values())
    return rows


@beartype.beartype
def _order(row: dict[str, str], /) -> tuple[str, str]:
    return (row["copied_after"] or row["copied_before"], row["copied_before"])


@beartype.beartype
def report_blob_copies(
    *,
    days: float = 3.0,
    shown: int = 20,
    ledger_path: pathlib.Path | None = None,
    checksum_ledger_path: pathlib.Path | None = None,
    not_in_bucket_path: pathlib.Path | None = None,
    evicted_path: pathlib.Path | None = None,
    repeats_path: pathlib.Path | None = None,
) -> BlobCopiesReport:
    """
    Report how many blobs were copied ever and in the last ``days`` days, and which were copied more than once.

    With ``repeats_path``, every copy after a blob's first is also written there, with the copy before it
    and its explanation, for the runner to publish. The ledgers default to their places on the cluster.
    """
    ledger_path = ledger_path or BLOB_COPIES_PATH
    checksum_ledger_path = checksum_ledger_path or LEDGER_PATH
    not_in_bucket_path = not_in_bucket_path or NOT_IN_BUCKET_RECORD_PATH
    evicted_path = evicted_path or EVICTED_PATH
    if not ledger_path.exists():
        report = BlobCopiesReport(text=f"No ledger of blob copies at {ledger_path} yet.", recent_unexplained=0)
        return report

    since = datetime.datetime.now(tz=datetime.timezone.utc) - datetime.timedelta(days=days)
    seen = set()
    repeated = set()
    copies = window_copies = 0
    window_keys = set()
    first = None
    ledger_rows = _distinct_copies(ledger_path)
    for row in ledger_rows:
        copies += 1
        key = row["key"]
        if key in seen:
            repeated.add(key)
        seen.add(key)
        moment = parse_time(row["copied_before"])
        if moment is not None and (first is None or moment < first):
            first = moment
        if moment is not None and moment >= since:
            window_copies += 1
            window_keys.add(key)

    by_key = collections.defaultdict(list)
    for row in ledger_rows:
        if row["key"] in repeated:
            by_key[row["key"]].append(row)
    deletions = _read_deletions(keys=repeated, paths=(checksum_ledger_path, not_in_bucket_path, evicted_path))

    later_copies = []
    for key, rows in by_key.items():
        rows.sort(key=_order)
        for number, (previous, row) in enumerate(zip(rows, rows[1:]), start=2):
            explanation = _explain(previous=previous, row=row, deletions=deletions.get(key, []))
            later_copies.append(
                dict(
                    row,
                    copy=str(number),
                    explanation=explanation,
                    previous_job=previous["job"],
                    previous_copied_after=previous["copied_after"],
                    previous_copied_before=previous["copied_before"],
                    previous_size=previous["size"],
                )
            )
    later_copies.sort(key=_order)

    def is_recent(row: dict[str, str]) -> bool:
        moment = parse_time(row["copied_before"])
        return moment is not None and moment >= since

    unexplained = [row for row in later_copies if row["explanation"] == UNEXPLAINED]
    recent_unexplained = [row for row in unexplained if is_recent(row)]
    recent_explained = [row for row in later_copies if row["explanation"] != UNEXPLAINED and is_recent(row)]
    explained_counts = collections.Counter(
        row["explanation"].split(" ")[0] for row in later_copies if row["explanation"] != UNEXPLAINED
    )

    def describe(rows: list[dict[str, str]]) -> list[str]:
        lines = [
            f"  {row['key']} copy {row['copy']} by {row['job']} (the one before by {row['previous_job']}), "
            f"before {row['copied_before']}: {row['explanation']}"
            for row in rows[-shown:]
        ]
        if len(rows) > shown:
            lines.insert(0, f"  ... {len(rows) - shown} earlier ones, then:")
        return lines

    lines = [
        f"The ledger of blob copies ({ledger_path}) holds {copies} copies of {len(seen)} distinct blobs since "
        f"{format_time(first) or '-'}.",
        f"In the last {days:g} days: {window_copies} copies of {len(window_keys)} distinct blobs.",
    ]
    if not repeated:
        lines.append("No blob was ever copied more than once.")
    else:
        explained_text = ", ".join(f"{count} {label}" for label, count in sorted(explained_counts.items()))
        lines.append(
            f"{len(repeated)} blobs were ever copied more than once, in {len(later_copies)} later copies: "
            f"{len(unexplained)} unexplained, {explained_text or 'none explained'}."
        )
    if recent_unexplained:
        lines.append(f"{len(recent_unexplained)} unexplained copies of blobs copied before, in the last {days:g} days:")
        lines.extend(describe(recent_unexplained))
    elif unexplained:
        lines.append(f"None in the last {days:g} days is unexplained. The latest unexplained ones:")
        lines.extend(describe(unexplained))
    if recent_explained:
        lines.append(f"{len(recent_explained)} explained copies of blobs copied before, in the last {days:g} days:")
        lines.extend(describe(recent_explained))

    if repeats_path is not None:
        temporary_path = repeats_path.with_name(repeats_path.name + ".tmp")
        temporary_path.unlink(missing_ok=True)
        _append_rows(path=temporary_path, columns=_REPEAT_COLUMNS, rows=later_copies)
        os.replace(temporary_path, repeats_path)

    report = BlobCopiesReport(text="\n".join(lines), recent_unexplained=len(recent_unexplained))
    return report
