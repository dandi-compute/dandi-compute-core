"""
Summarize the mirrored blobs the bucket no longer has, for the disk usage snapshot.

The checksum job (DANDI-Verify-Checksums) finds the mirrored blobs that are no
longer in the bucket and keeps each for `not_in_bucket_grace_days` of its partitions.json (183) from
when it first found it missing, then deletes it from the mirror. Every event is appended to the record
(`time`, `event`, `key`, `path`, `job`): `missing` when first found, `reappeared` when back in the
bucket, `deleted` when deleted from the mirror, `gone` when gone from the mirror by other means. A
blob is pending while its last event is `missing`, and its grace period runs from the first
`missing` since its last other event.

    dandicompute backup pending-deletions [--list-to DIR] [--cache FILE]
    dandicompute backup pending-deletions --overdue DAYS

The partitions, which head goes on which, and the grace period come from the backup's partitions.json.

This prints, as the blocks of the disk usage snapshot (launcher/disk.sh):

- what the record is, how long a blob is kept, when the record last changed, and the list's length;
- per partition, how many pending blobs it holds, their size, and their share of its used space,
  which is what deleting them frees;
- how many are due to be deleted within a week, a month, three months or later, with the soonest.
  One already due goes at the next checksum run of its head.

With --list-to, the pending blobs are also written there as blobs-not-in-bucket.tsv, soonest to be
deleted first: `key`, `partition`, `size` (bytes, empty when the file cannot be read), `missing_since`
and `deletion_due`. It holds no time that changes from one snapshot to the next, so git stores it
once for as long as the record stays the same.

With --overdue, it only checks that the deletions happen: it lists the pending blobs more than that
many days past their deletion date, and exits 1 when there is any (the runner's Check backup workflow).

Each pending blob's size is read from the mirror. The sizes are cached in --cache, with the record's
size and modification time, and read again only once the record has changed. A size that could not
be read is read again every time, and the summary says how many blobs count as 0B for want of one.
"""

import datetime
import math
import os
import pathlib
import re
import sys

import beartype

from ._globals import MIRROR_ROOT, NOT_IN_BUCKET_GRACE_DAYS, PARTITIONS, PARTITIONS_SPEC
from ._not_in_bucket import NOT_IN_BUCKET_RECORD_PATH

RECORD_COLUMNS = ("time", "event", "key", "path", "job")
LAYOUT = {
    "mirror_root": str(MIRROR_ROOT),
    "partitions": PARTITIONS,
    "blobs": {str(head).lower(): str(partition) for head, partition in PARTITIONS_SPEC["blobs"].items()},
}
LIST_NAME = "blobs-not-in-bucket.tsv"
LIST_COLUMNS = ("key", "partition", "size", "missing_since", "deletion_due")
CACHE_COLUMNS = ("key", "partition", "size", "missing_since", "path")
TIME_FORMAT = "%Y-%m-%dT%H:%M:%SZ"
DAY_SECONDS = 24 * 3600
# The rows of the time left table: (label, upper bound in days, or None for no bound).
DELETION_BANDS = (
    ("due", 0),
    ("under-7-days", 7),
    ("7-to-30-days", 30),
    ("30-to-90-days", 90),
    ("over-90-days", None),
)
ISO_TIME = re.compile(r"(\d{4})-(\d{2})-(\d{2})[T ](\d{2}):(\d{2}):(\d{2})(?:\.\d+)?(Z|[+-]\d{2}:?\d{2})?$")


def utc_now():
    return datetime.datetime.now(datetime.timezone.utc).replace(tzinfo=None, microsecond=0)


@beartype.beartype
def parse_time(text):
    """A UTC time from an ISO 8601 text, with or without its offset (UTC when none); None when it is not one."""
    match = ISO_TIME.match(text or "")
    if not match:
        return None
    # A time of the right shape can still be no time at all (month 13, hour 25), which the checksum job
    # skips as it does any time it cannot read.
    try:
        moment = datetime.datetime(*(int(part) for part in match.groups()[:6]))
        offset = match.group(7)
        if offset and offset != "Z":
            sign = 1 if offset[0] == "+" else -1
            digits = offset[1:].replace(":", "")
            moment -= sign * datetime.timedelta(hours=int(digits[:2]), minutes=int(digits[2:]))
    except (ValueError, OverflowError):
        return None
    return moment


@beartype.beartype
def format_time(moment):
    return moment.strftime(TIME_FORMAT) if moment else ""


@beartype.beartype
def human_size(size):
    """A size the way `df -h` writes it (1024-based, one decimal below 10, rounded up)."""
    value = float(size)
    unit = "B"
    for unit in "BKMGTPE":
        if value < 1024 or unit == "E":
            break
        value /= 1024
    if unit == "B":
        return "{}B".format(int(value))
    tenths = math.ceil(value * 10) / 10
    if tenths < 10:
        return "{:.1f}{}".format(tenths, unit)
    return "{}{}".format(int(math.ceil(value)), unit)


@beartype.beartype
def human_duration(seconds):
    """`2d4h`, `5h12m` or `40m`, without spaces so that it stays one cell of a table."""
    minutes = max(0, int(seconds // 60))
    days, minutes = divmod(minutes, 24 * 60)
    hours, minutes = divmod(minutes, 60)
    if days:
        return "{}d{}h".format(days, hours)
    if hours:
        return "{}h{}m".format(hours, minutes)
    return "{}m".format(minutes)


@beartype.beartype
def percent(part, whole):
    if not whole:
        return "-"
    text = "{:.2f}%".format(100.0 * part / whole)
    # A share too small to show is not shown as none.
    return "<0.01%" if part and text == "0.00%" else text


@beartype.beartype
def partition_of(key, path):
    """The partition a blob is mirrored on, from its path, or else from its head as the backup splits them."""
    prefix = LAYOUT["mirror_root"].rstrip("/") + "/"
    if path.startswith(prefix):
        partition = path[len(prefix) :].split("/", 1)[0]
        if partition in LAYOUT["partitions"]:
            return partition
    head = key[len("blobs/") : len("blobs/") + 1].lower() if key.startswith("blobs/") else ""
    return LAYOUT["blobs"].get(head, "") if head else ""


@beartype.beartype
def pending_blobs(record):
    """
    The pending blobs of the record, as the checksum job reads it: {key: (missing since, path)}.

    The first `missing` of a blob starts its grace period, and any other event ends it.
    """
    pending = {}
    with open(record) as stream:
        for line in stream:
            fields = line.rstrip("\n").split("\t")
            if len(fields) != len(RECORD_COLUMNS) or fields[0] == RECORD_COLUMNS[0]:
                continue
            moment, event, key, path, _ = fields
            if event == "missing":
                since = parse_time(moment)
                if since is not None and key not in pending:
                    pending[key] = (since, path)
            else:
                pending.pop(key, None)
    return pending


@beartype.beartype
def record_signature(record):
    stat = os.stat(record)
    return "{} {}".format(stat.st_size, stat.st_mtime_ns)


@beartype.beartype
def read_cache(cache, signature):
    """The cached rows, when they were made from the record as it is now and are whole; else None."""
    try:
        with open(cache) as stream:
            if stream.readline().rstrip("\n") != "# " + signature:
                return None
            if stream.readline().rstrip("\n").split("\t") != list(CACHE_COLUMNS):
                return None
            rows = []
            for line in stream:
                cells = line.rstrip("\n").split("\t")
                if len(cells) != len(CACHE_COLUMNS):
                    return None
                rows.append(dict(zip(CACHE_COLUMNS, cells)))
            return rows
    except OSError:
        return None


@beartype.beartype
def write_cache(cache, signature, rows):
    # A file of its own for each run, so that two runs at once (a slow one and the next, or one by hand)
    # never write into each other's.
    partial = "{}.{}-{}.partial".format(cache, os.uname()[1], os.getpid())
    try:
        directory = os.path.dirname(cache)
        if directory:
            os.makedirs(directory, exist_ok=True)
        with open(partial, "w") as stream:
            stream.write("# " + signature + "\n" + "\t".join(CACHE_COLUMNS) + "\n")
            for row in rows:
                stream.write("\t".join(row[column] for column in CACHE_COLUMNS) + "\n")
        os.replace(partial, cache)
    except OSError as error:
        try:
            os.remove(partial)
        except OSError:
            pass
        print("Could not cache the sizes in {}: {}".format(cache, error), file=sys.stderr)


@beartype.beartype
def size_of(path):
    """A mirrored file's size in bytes, as text; empty when it cannot be read."""
    try:
        return str(os.stat(path).st_size)
    except OSError:
        return ""


@beartype.beartype
def blob_rows(record, cache=None):
    """
    One row per pending blob: its partition, its size (empty when unreadable) and when it went missing.

    The sizes come from the cache while the record is as it was when the cache was written, except
    those that could not be read then, which are read again every time.
    """
    signature = record_signature(record)
    rows = read_cache(cache, signature) if cache else None
    if rows is None:
        rows = [
            {
                "key": key,
                "partition": partition_of(key, path),
                "size": size_of(path),
                "missing_since": format_time(since),
                "path": path,
            }
            for key, (since, path) in pending_blobs(record).items()
        ]
    else:
        unknown = [row for row in rows if not row["size"]]
        for row in unknown:
            row["size"] = size_of(row["path"])
        if not any(row["size"] for row in unknown):
            return rows
    if cache:
        write_cache(cache, signature, rows)
    return rows


@beartype.beartype
def partition_usage(partition):
    """The used and total bytes of a partition, as df counts them; (None, None) when it cannot be read."""
    try:
        stat = os.statvfs(os.path.join(LAYOUT["mirror_root"], partition))
    except OSError:
        return None, None
    return (stat.f_blocks - stat.f_bfree) * stat.f_frsize, stat.f_blocks * stat.f_frsize


@beartype.beartype
def table(rows):
    """Rows of cells as text columns, the first left-aligned and the rest right-aligned, as df prints them."""
    widths = [max(len(row[index]) for row in rows) for index in range(len(rows[0]))]
    lines = []
    for row in rows:
        cells = [row[0].ljust(widths[0])] + [cell.rjust(width) for cell, width in zip(row[1:], widths[1:])]
        lines.append(" ".join(cells).rstrip())
    return "\n".join(lines)


@beartype.beartype
def summary_blocks(rows, days, source, updated, now, usage=partition_usage):
    """The blocks the disk snapshot shows: what this is, the share of each partition, the time left."""
    grace = datetime.timedelta(days=days)
    about = "\n".join(
        [
            "Not in bucket: mirrored blobs that are no longer in the bucket",
            "Deleted from the mirror: {:g} days after first found missing ({})".format(days, source),
            "Record updated: {}".format(format_time(updated)),
            "List: {} ({} blobs)".format(LIST_NAME, len(rows)),
        ]
    )
    unknown = sum(1 for row in rows if not row["size"])
    if unknown:
        about += "\nUnknown size: {} blob{} whose file could not be read, counted as 0B".format(
            unknown, "" if unknown == 1 else "s"
        )

    share = [["Mirror", "Blobs", "Size", "Used", "Share%"]]
    total_blobs = total_bytes = total_used = 0
    used_known = True
    for partition in LAYOUT["partitions"]:
        mine = [row for row in rows if row["partition"] == partition]
        size = sum(int(row["size"]) for row in mine if row["size"])
        used, _ = usage(partition)
        total_blobs += len(mine)
        total_bytes += size
        if used is None:
            used_known = False
        else:
            total_used += used
        share.append(
            [
                os.path.join(LAYOUT["mirror_root"], partition),
                str(len(mine)),
                human_size(size),
                human_size(used) if used is not None else "-",
                percent(size, used) if used is not None else "-",
            ]
        )
    share.append(
        [
            "all",
            str(total_blobs),
            human_size(total_bytes),
            human_size(total_used) if used_known else "-",
            percent(total_bytes, total_used) if used_known else "-",
        ]
    )

    left = []
    for row in rows:
        since = parse_time(row["missing_since"])
        if since is not None:
            left.append(((since + grace - now).total_seconds(), row))
    remaining = [["Deletion", "Blobs", "Size", "Soonest", "SoonestDue"]]
    lower = float("-inf")
    for label, upper in DELETION_BANDS:
        upper_seconds = float("inf") if upper is None else upper * DAY_SECONDS
        # Due from the very second the grace period ends, as the checksum job counts it.
        if upper == 0:
            band = [(seconds, row) for seconds, row in left if seconds <= 0]
        else:
            band = [(seconds, row) for seconds, row in left if 0 < seconds and lower <= seconds < upper_seconds]
        soonest = min((seconds for seconds, _ in band), default=None)
        remaining.append(
            [
                label,
                str(len(band)),
                human_size(sum(int(row["size"]) for _, row in band if row["size"])),
                human_duration(soonest) if soonest is not None and soonest > 0 else "-",
                format_time(now + datetime.timedelta(seconds=soonest)) if soonest is not None else "-",
            ]
        )
        lower = upper_seconds
    return [about, table(share), table(remaining)]


@beartype.beartype
def list_text(rows, days):
    grace = datetime.timedelta(days=days)
    lines = ["\t".join(LIST_COLUMNS)]
    keyed = []
    for row in rows:
        since = parse_time(row["missing_since"])
        due = format_time(since + grace) if since is not None else ""
        keyed.append(((due or "~", row["key"]), [row["key"], row["partition"], row["size"], row["missing_since"], due]))
    lines.extend("\t".join(cells) for _, cells in sorted(keyed))
    return "\n".join(lines) + "\n"


@beartype.beartype
def overdue_report(pending, days, overdue_days, now, shown=10):
    """What the check of the deletions says, and whether a blob is overdue."""
    grace = datetime.timedelta(days=days)
    late = datetime.timedelta(days=overdue_days)
    due = sorted((since + grace, key) for key, (since, _) in pending.items())
    overdue = [(when, key) for when, key in due if now - when > late]
    if not overdue:
        upcoming = [when for when, _ in due if when > now]
        late_within = len(due) - len(upcoming)
        notes = ["{} waiting".format(len(due))]
        if late_within:
            notes.append("{} past due by under {:g} days".format(late_within, overdue_days))
        if upcoming:
            notes.append("the next due {}".format(format_time(upcoming[0])))
        message = "No mirrored blob is more than {:g} days past its deletion date ({}).".format(
            overdue_days, ", ".join(notes)
        )
        return message, False
    lines = [
        "{} mirrored blob{} more than {:g} days past {} deletion date ({:g} days after first found missing), "
        "so the checksum job is not deleting {}:".format(
            len(overdue),
            " is" if len(overdue) == 1 else "s are",
            overdue_days,
            "its" if len(overdue) == 1 else "their",
            days,
            "it" if len(overdue) == 1 else "them",
        )
    ]
    for when, key in overdue[:shown]:
        ago = human_duration((now - when).total_seconds())
        lines.append("  {} (due {}, {} ago)".format(key, format_time(when), ago))
    if len(overdue) > shown:
        lines.append("  ... and {} more".format(len(overdue) - shown))
    return "\n".join(lines), True


@beartype.beartype
def report_pending_deletions(
    *,
    record_path: pathlib.Path | None = None,
    grace_days: float | None = None,
    overdue_days: float | None = None,
    list_directory: pathlib.Path | None = None,
    cache_path: pathlib.Path | None = None,
) -> int:
    """
    Print the summary of the blobs waiting to be deleted, or with ``overdue_days`` check none is overdue.

    Returns the exit status: 1 when a blob is overdue, 2 when the record cannot be read for that check, else 0.
    A record that does not exist yet in an existing directory counts as nothing pending.
    """
    record = str(record_path or NOT_IN_BUCKET_RECORD_PATH)
    if grace_days is not None:
        days, source = grace_days, "given"
    else:
        days, source = float(NOT_IN_BUCKET_GRACE_DAYS), "partitions.json"
    if overdue_days is not None:
        try:
            pending = pending_blobs(record)
        except FileNotFoundError as error:
            # The record is created on the first blob found missing, but a missing directory means a wrong path.
            if not os.path.isdir(os.path.dirname(os.path.abspath(record))):
                print("Could not read the record {}: {}".format(record, error))
                return 2
            print("No blob found missing from the bucket yet, so nothing is pending deletion.")
            return 0
        except OSError as error:
            print("Could not read the record {}: {}".format(record, error))
            return 2
        message, overdue = overdue_report(pending, days, overdue_days, utc_now())
        print(message)
        return 1 if overdue else 0
    try:
        rows = blob_rows(record, str(cache_path) if cache_path else None)
        modified = os.stat(record).st_mtime
    except FileNotFoundError:
        print("Not in bucket: no record yet ({})".format(record))
        return 0
    except OSError as error:
        # Still a "Not in bucket:" block, so the Status page shows why.
        print("Not in bucket: could not read the record ({}): {}".format(record, error.strerror or error))
        return 0
    updated = datetime.datetime.fromtimestamp(int(modified), datetime.timezone.utc).replace(tzinfo=None)
    print("\n\n".join(summary_blocks(rows, days, source, updated, utc_now())))
    if list_directory is not None:
        try:
            with open(os.path.join(list_directory, LIST_NAME), "w") as stream:
                stream.write(list_text(rows, days))
        except OSError as error:
            print("Could not write {} to {}: {}".format(LIST_NAME, list_directory, error), file=sys.stderr)
    return 0
