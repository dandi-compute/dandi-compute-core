"""
Which blobs the mirror keeps, evicts or never copies, to stay under a target share of each partition.

The bucket outgrows the cluster, so the mirror keeps the blobs that are used. Each partition's heads are
ranked over every blob in the bucket, mirrored or not, by how many times over their size they were sent in
the last ``weeks`` weeks (from dandi/access-summaries). Blobs uploaded less than ``grace_days`` ago and blobs
the pipelines need (``pinned``) are kept first, then the highest scores, oldest last, until the room the target
leaves for blobs is spent. A mirrored blob outside the kept set is to be evicted, and one not mirrored yet is to
be skipped, so that it is never copied only to be evicted.

This only plans. Nothing is deleted, and the blob backup does not read the plan yet.
"""

import collections.abc
import csv
import dataclasses
import datetime
import gzip
import json
import os
import pathlib
import re
import tarfile
import urllib.request

import beartype

from ._checksums import _local_blob_paths, list_s3_objects
from ._globals import BLOBS_HEAD_TO_PARTITION, MIRROR_ROOT

ACCESS_SUMMARIES_URL = "https://raw.githubusercontent.com/dandi/access-summaries/dist/content.tar.gz"
CONTENT_ID_TO_USAGE_PATH_URL = (
    "https://raw.githubusercontent.com/dandi-cache/content-id-to-usage-dandiset-path/dist/"
    "derivatives/content_id_to_usage_dandiset_path.jsonl.gz"
)
EVICTION_PLAN_PATH = pathlib.Path("/orcd/data/dandi/001/backup/eviction_plan.tsv")

_SUMMARY_MEMBER = re.compile(r"(?:^|/)content/summaries/(\d{6})/by_asset_per_week\.tsv$")
_PLAN_COLUMNS = ("key", "partition", "action", "size", "last_modified", "bytes_sent", "score")
# Some dandisets have thousands of assets, so one row of their weekly table outgrows csv's default field limit.
csv.field_size_limit(1 << 30)


@beartype.beartype
@dataclasses.dataclass(frozen=True)
class Candidate:
    key: str
    #: The mirrored copy's size, or the bucket's for a blob not mirrored yet.
    size: int
    mirrored: bool
    last_modified: str
    bytes_sent: int
    #: Kept whatever its score: new, or needed by a pipeline.
    protected: bool

    @property
    def score(self) -> float:
        score = self.bytes_sent / self.size if self.size else 0.0
        return score


@beartype.beartype
@dataclasses.dataclass
class PartitionPlan:
    partition: str
    size_bytes: int
    used_bytes: int
    #: What the partition holds besides mirrored blobs: zarr, the Nextflow cache, logs.
    other_bytes: int
    #: What the target leaves for blobs.
    budget_bytes: int
    #: Whether the partition is over the trigger, when evicting would start.
    triggered: bool
    kept: list[Candidate]
    evict: list[Candidate]
    skip: list[Candidate]
    #: The lowest score kept that was not protected, or None when every blob fits.
    cutoff: float | None


@beartype.beartype
def load_asset_usage(*, since: datetime.date, url: str = ACCESS_SUMMARIES_URL) -> dict[tuple[str, str], int]:
    """
    The bytes sent of each asset since ``since``, by (Dandiset, path), from dandi/access-summaries.

    Each Dandiset's ``by_asset_per_week.tsv`` has a row per week and a column per asset path. The archive is
    streamed, one member at a time, as it is about 56 MB compressed.
    """
    usage: dict[tuple[str, str], int] = {}
    with urllib.request.urlopen(url, timeout=300) as response, tarfile.open(fileobj=response, mode="r|gz") as archive:
        for member in archive:
            match = _SUMMARY_MEMBER.search(member.name)
            if match is None or not member.isfile():
                continue
            stream = archive.extractfile(member)
            if stream is None:
                continue
            lines = (line.decode("utf-8") for line in stream)
            usage.update(_weekly_usage(dandiset_id=match[1], lines=lines, since=since))
    return usage


@beartype.beartype
def _weekly_usage(
    *, dandiset_id: str, lines: collections.abc.Iterable[str], since: datetime.date
) -> dict[tuple[str, str], int]:
    reader = csv.reader(lines, delimiter="\t")
    header = next(reader, None)
    if not header:
        return {}
    paths = header[1:]
    totals = [0] * len(paths)
    for row in reader:
        try:
            week = datetime.date.fromisoformat(row[0])
        except (IndexError, ValueError):
            continue
        if week < since:
            continue
        for column, value in enumerate(row[1 : len(paths) + 1]):
            if value and value != "0":
                totals[column] += int(float(value))
    usage = {(dandiset_id, path): total for path, total in zip(paths, totals) if total}
    return usage


@beartype.beartype
def load_usage_paths(url: str = CONTENT_ID_TO_USAGE_PATH_URL, /) -> dict[str, tuple[str, str]]:
    """The (Dandiset, path) under which dandi/access-summaries counts each blob's use, by content ID."""
    usage_paths: dict[str, tuple[str, str]] = {}
    with urllib.request.urlopen(url, timeout=300) as response, gzip.GzipFile(fileobj=response) as lines:
        for line in lines:
            if not line.strip():
                continue
            for content_id, dandiset_path in json.loads(line).items():
                for pair in dandiset_path.items():
                    usage_paths[content_id] = pair
                    break
    return usage_paths


@beartype.beartype
def credit_usage(
    *,
    candidates: list[Candidate],
    usage_paths: dict[str, tuple[str, str]],
    asset_usage: dict[tuple[str, str], int],
) -> list[Candidate]:
    """
    The candidates with each path's bytes sent credited to the newest blob at that path.

    The summaries count use by path, and the older versions of an asset share its path, so crediting every blob
    at a path would keep each old version as if it were the one in use.
    """
    newest: dict[tuple[str, str], Candidate] = {}
    for candidate in candidates:
        pair = usage_paths.get(candidate.key.rsplit("/", 1)[-1])
        if pair is None or pair not in asset_usage:
            continue
        held = newest.get(pair)
        if held is None or candidate.last_modified > held.last_modified:
            newest[pair] = candidate
    sent = {candidate.key: asset_usage[pair] for pair, candidate in newest.items()}
    credited = [dataclasses.replace(candidate, bytes_sent=sent.get(candidate.key, 0)) for candidate in candidates]
    return credited


@beartype.beartype
def partition_disk(partition: str, /) -> tuple[int, int]:
    """The used and total bytes of a partition, as df counts them."""
    stat = os.statvfs(MIRROR_ROOT / partition)
    disk = ((stat.f_blocks - stat.f_bfree) * stat.f_frsize, stat.f_blocks * stat.f_frsize)
    return disk


@beartype.beartype
def _head_candidates(*, head: int, partition: str, pinned: set[str], new_after: str) -> list[Candidate]:
    """Every blob of one head in the bucket, with its mirrored size where there is a copy and no use credited yet."""
    blobs_directory = MIRROR_ROOT / partition / "s3dandiarchive" / "blobs"
    candidates = []
    for prefix in range(256):
        subdirectory = f"{head:01x}{prefix:02x}"
        local = _local_blob_paths(blobs_directory / subdirectory)
        for s3_object in list_s3_objects(prefix=f"blobs/{subdirectory}/"):
            content_id = s3_object.key.rsplit("/", 1)[-1]
            path = local.get(s3_object.key)
            size = s3_object.size
            if path is not None:
                try:
                    size = path.stat().st_size
                except FileNotFoundError:
                    path = None
            candidates.append(
                Candidate(
                    key=s3_object.key,
                    size=size,
                    mirrored=path is not None,
                    last_modified=s3_object.last_modified,
                    bytes_sent=0,
                    protected=content_id in pinned or s3_object.last_modified > new_after,
                )
            )
    return candidates


@beartype.beartype
def rank_partition(
    *,
    partition: str,
    candidates: list[Candidate],
    disk: tuple[int, int],
    target: float,
    trigger: float,
) -> PartitionPlan:
    """Keep the protected blobs, then the highest scores, until the room the target leaves for blobs is spent."""
    used, size = disk
    mirrored_bytes = sum(candidate.size for candidate in candidates if candidate.mirrored)
    other = max(0, used - mirrored_bytes)
    budget = int(target * size) - other
    # Protected first; then the most used for their size, and among equals the newest, so the oldest go first.
    ordered = sorted(candidates, key=lambda candidate: (candidate.protected, candidate.score, candidate.last_modified))
    ordered.reverse()
    kept, evict, skip = [], [], []
    spent = 0
    cutoff = None
    # Strictly by rank: once a blob does not fit, no blob ranked below it is kept, even a smaller one that would.
    full = False
    for candidate in ordered:
        full = full or not (candidate.protected or spent + candidate.size <= budget)
        if not full:
            kept.append(candidate)
            spent += candidate.size
            if not candidate.protected:
                cutoff = candidate.score
        elif candidate.mirrored:
            evict.append(candidate)
        else:
            skip.append(candidate)
    if not evict and not skip:
        cutoff = None
    plan = PartitionPlan(
        partition=partition,
        size_bytes=size,
        used_bytes=used,
        other_bytes=other,
        budget_bytes=budget,
        triggered=used > trigger * size,
        kept=kept,
        evict=evict,
        skip=skip,
        cutoff=cutoff,
    )
    return plan


@beartype.beartype
def plan_eviction(
    *,
    target: float = 0.90,
    trigger: float = 0.92,
    grace_days: float = 90.0,
    weeks: int = 52,
    output: pathlib.Path | None = None,
    asset_usage: dict[tuple[str, str], int] | None = None,
    usage_paths: dict[str, tuple[str, str]] | None = None,
    pinned: set[str] | None = None,
) -> list[PartitionPlan]:
    """
    Plan, for each partition, which mirrored blobs to evict and which blobs never to copy. Deletes nothing.

    Writes every blob to evict or skip to ``output`` (``EVICTION_PLAN_PATH`` by default), one per line, with
    its partition, size, upload time, bytes sent in the window and score. ``asset_usage``, ``usage_paths`` and
    ``pinned`` default to the archive's use over the last ``weeks`` weeks, the paths it is counted under, and
    the content IDs the pipelines qualify.
    """
    # Imported here: the queue package imports this one, through the partitions spec, while it loads.
    from ..queue._fetch_qualifying_aind_content_ids import _fetch_qualifying_aind_content_ids
    from ..queue._fetch_qualifying_lfp_content_ids import _fetch_qualifying_lfp_content_ids

    now = datetime.datetime.now(tz=datetime.timezone.utc)
    if asset_usage is None:
        asset_usage = load_asset_usage(since=(now - datetime.timedelta(weeks=weeks)).date())
    if usage_paths is None:
        usage_paths = load_usage_paths()
    if pinned is None:
        pinned = set(_fetch_qualifying_aind_content_ids()) | set(_fetch_qualifying_lfp_content_ids())
    new_after = (now - datetime.timedelta(days=grace_days)).strftime("%Y-%m-%dT%H:%M:%S")

    # Every partition's blobs are gathered before any is credited, since a path's versions can be on either.
    partition_candidates: dict[str, list[Candidate]] = {}
    for head, partition in sorted(BLOBS_HEAD_TO_PARTITION.items()):
        partition_candidates.setdefault(partition, []).extend(
            _head_candidates(head=head, partition=partition, pinned=pinned, new_after=new_after)
        )
    credited = credit_usage(
        candidates=[candidate for candidates in partition_candidates.values() for candidate in candidates],
        usage_paths=usage_paths,
        asset_usage=asset_usage,
    )
    sent = {candidate.key: candidate.bytes_sent for candidate in credited if candidate.bytes_sent}
    plans = [
        rank_partition(
            partition=partition,
            candidates=[
                dataclasses.replace(candidate, bytes_sent=sent.get(candidate.key, 0)) for candidate in candidates
            ],
            disk=partition_disk(partition),
            target=target,
            trigger=trigger,
        )
        for partition, candidates in sorted(partition_candidates.items())
    ]

    output = output or EVICTION_PLAN_PATH
    temporary = output.with_name(output.name + ".tmp")
    with temporary.open("w", encoding="utf-8") as stream:
        stream.write("\t".join(_PLAN_COLUMNS) + "\n")
        for plan in plans:
            for action, rows in (("evict", plan.evict), ("skip", plan.skip)):
                for candidate in rows:
                    fields = (
                        candidate.key,
                        plan.partition,
                        action,
                        str(candidate.size),
                        candidate.last_modified,
                        str(candidate.bytes_sent),
                        f"{candidate.score:.6g}",
                    )
                    stream.write("\t".join(fields) + "\n")
    os.replace(temporary, output)
    return plans


@beartype.beartype
def describe_plan(plan: PartitionPlan, /) -> str:
    """A partition's plan in a few lines, for the log and the email."""

    def terabytes(count: int) -> str:
        return f"{count / 1e12:,.1f} TB"

    def total(rows: list[Candidate]) -> str:
        return f"{len(rows):,} blobs, {terabytes(sum(row.size for row in rows))}"

    kept_mirrored = [row for row in plan.kept if row.mirrored]
    to_copy = [row for row in plan.kept if not row.mirrored]
    state = "over" if plan.triggered else "under"
    cutoff = "every blob fits" if plan.cutoff is None else f"lowest score kept {plan.cutoff:.3g}"
    lines = [
        f"Partition {plan.partition}: {terabytes(plan.used_bytes)} of {terabytes(plan.size_bytes)} used "
        f"({plan.used_bytes / plan.size_bytes:.1%}), {state} the trigger. {terabytes(plan.other_bytes)} is not "
        f"mirrored blobs, which leaves {terabytes(plan.budget_bytes)} for blobs at the target.",
        f"  Keep {total(plan.kept)}: {total(kept_mirrored)} mirrored and {total(to_copy)} still to copy "
        f"({sum(row.protected for row in plan.kept):,} new or pinned). {cutoff}.",
        f"  Evict {total(plan.evict)}. Never copy {total(plan.skip)}.",
    ]
    text = "\n".join(lines)
    return text
