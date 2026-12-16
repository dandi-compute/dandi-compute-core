"""
How much of the blob mirror has a current checksum, per head and in total.

Each run of ``verify-checksums`` writes what it found for its head to ``CHECKSUM_COVERAGE_DIRECTORY/{head}.json``
when it ends, also when SLURM stops it. The dashboard gathers the sixteen records into ``data/checksums.json``
and a table, and the Check backup email gives their total on one line.

A blob is current when its checksum matched the bucket and was computed less than the rehash interval ago. The
figures are those at the end of the run, so a blob it read counts as current and one it did not reach is still
never read or overdue.
"""

import dataclasses
import datetime
import json
import pathlib

import beartype

#: Where each run of ``verify-checksums`` writes the coverage of its head.
CHECKSUM_COVERAGE_DIRECTORY = pathlib.Path("/orcd/data/dandi/001/backup/checksum_coverage")

#: A head whose last run ended longer ago than this is flagged. The array is submitted every day.
STALE_DAYS = 7

#: The figures that are summed over the heads for the total.
_SUMMED = (
    "mirrored_blobs",
    "mirrored_bytes",
    "current_blobs",
    "current_bytes",
    "never_read_blobs",
    "never_read_bytes",
    "overdue_blobs",
    "overdue_bytes",
    "unverifiable_blobs",
    "mismatched_blobs",
)


@beartype.beartype
@dataclasses.dataclass(frozen=True)
class ChecksumCoverageRecord:
    """What one run of ``verify-checksums`` found for its head, as it was when the run ended."""

    head: str
    started: str
    ended: str
    #: Whether the run read all it had to, rather than being stopped first.
    finished: bool
    #: The signal that stopped it, if one did.
    stopped_by: str | None
    #: Whether every prefix of the head was listed. If not, the figures cover only those that were.
    listed: bool
    rehash_days: float | None
    mirrored_blobs: int
    mirrored_bytes: int
    current_blobs: int
    current_bytes: int
    never_read_blobs: int
    never_read_bytes: int
    overdue_blobs: int
    overdue_bytes: int
    unverifiable_blobs: int
    mismatched_blobs: int
    #: When the oldest checksum of the head was computed (ISO 8601, UTC). None if no blob has one.
    oldest_checksum: str | None


@beartype.beartype
def write_checksum_coverage(record: ChecksumCoverageRecord, /, *, directory: pathlib.Path) -> pathlib.Path:
    """Write the record to ``{directory}/{head}.json``, replacing the last run's at once."""
    directory.mkdir(parents=True, exist_ok=True)
    path = directory / f"{record.head}.json"
    partial_path = directory / f".{record.head}.json.partial"
    partial_path.write_text(json.dumps(dataclasses.asdict(record), indent=2) + "\n")
    partial_path.replace(path)
    return path


@beartype.beartype
def _read_record(path: pathlib.Path, /) -> dict | None:
    try:
        record = json.loads(path.read_text())
    except (OSError, ValueError):
        return None
    return record if isinstance(record, dict) else None


@beartype.beartype
def summarize_checksum_coverage(*, directory: pathlib.Path, now: datetime.datetime) -> dict:
    """
    The last record of each head, flagged ``stale`` when missing or older than ``STALE_DAYS``, and their total.

    The total holds the sums of the figures, the oldest checksum, the latest run, and the stale heads.
    """
    stale_before = now - datetime.timedelta(days=STALE_DAYS)
    heads = []
    for task_id in range(16):
        head = f"{task_id:x}"
        record = _read_record(directory / f"{head}.json")
        if record is None:
            heads.append({"head": head, "recorded": False, "stale": True})
            continue
        try:
            ended = datetime.datetime.fromisoformat(record["ended"])
        except (KeyError, TypeError, ValueError):
            ended = None
        stale = ended is None or ended < stale_before
        heads.append({**record, "head": head, "recorded": True, "stale": stale})

    recorded = [entry for entry in heads if entry["recorded"]]
    oldest = [entry["oldest_checksum"] for entry in recorded if entry.get("oldest_checksum")]
    ended = [entry["ended"] for entry in recorded if entry.get("ended")]
    total = {key: sum(int(entry.get(key) or 0) for entry in recorded) for key in _SUMMED}
    total.update(
        {
            "oldest_checksum": min(oldest, default=None),
            "last_run": max(ended, default=None),
            "stale_heads": [entry["head"] for entry in heads if entry["stale"]],
            "stale_days": STALE_DAYS,
        }
    )
    summary = {"updated": now.isoformat(timespec="seconds"), "stale_days": STALE_DAYS, "heads": heads, "total": total}
    return summary
