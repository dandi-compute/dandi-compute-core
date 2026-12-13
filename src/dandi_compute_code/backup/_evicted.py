"""
The blobs kept off the mirror so that each partition stays under its target share of disk (#431).

``dandicompute backup evict`` scores every blob of the bucket by its size, age and accesses, and writes the plan
to ``EVICTION_PLAN_PATH``, a tab-separated file with the columns ``key``, ``partition``, ``action``, ``size``,
``last_modified``, ``accesses`` and ``score``. Its ``action`` is ``evict`` for a mirrored blob to delete, and
``skip`` for one never copied that would be deleted if it were. The blob backup copies neither.

It then deletes the ``evict`` blobs of each partition over its trigger. It appends one line per blob to
``EVICTED_PATH``, with the columns ``time``, ``event`` (``evicted``), ``key``, ``path``, ``size`` and ``job``. The
report of blob copies reads it to explain a blob copied again after it was evicted.

A blob newer than the plan is not in it, so it is copied as usual. A later plan replaces the file, and a blob it
no longer lists is copied back.
"""

import csv
import pathlib

import beartype

EVICTION_PLAN_PATH = pathlib.Path("/orcd/data/dandi/001/backup/eviction_plan.tsv")
EVICTED_PATH = pathlib.Path("/orcd/data/dandi/001/backup/evicted.tsv")
EVICTED_COLUMNS = ("time", "event", "key", "path", "size", "job")

_EXCLUDED_ACTIONS = frozenset({"evict", "skip"})


@beartype.beartype
def read_excluded_keys(path: pathlib.Path, /) -> frozenset[str]:
    """The keys of the blobs the eviction plan at ``path`` keeps off the mirror, or none without a plan."""
    if not path.exists():
        return frozenset()
    with path.open(encoding="utf-8", newline="") as stream:
        reader = csv.DictReader(stream, delimiter="\t")
        keys = frozenset(row["key"] for row in reader if row.get("action") in _EXCLUDED_ACTIONS and row.get("key"))
    return keys
