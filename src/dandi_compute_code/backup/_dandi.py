import concurrent.futures
import datetime
import pathlib
import shlex
import shutil
import tempfile
import urllib.error
import urllib.request
import xml.etree.ElementTree

import beartype

from ._blob_copies import copy_and_record
from ._checksums import _BUCKET, _BUCKET_URL, S3Object, _local_blob_paths, is_checksum_cache, list_s3_objects
from ._evicted import EVICTION_PLAN_PATH, read_excluded_keys
from ._globals import BLOBS_HEAD_TO_PARTITION, MIRROR_ROOT, PARTITIONS, S5CMD, ZARR_HEAD_TO_PARTITION
from ._utils import _deploy_subprocess

# How many blobs one `s5cmd run` downloads at once. One task downloaded about 10 MB/s with one blob at a time.
S5CMD_WORKERS = 8


def backup_dandi_nonblobs() -> None:
    backup_directory = MIRROR_ROOT / "001" / "s3dandiarchive"

    ls_command = f"{S5CMD} ls s3://dandiarchive"
    ls_output = _deploy_subprocess(command=ls_command, ignore_errors=True)

    skip_keys = ("blobs", "zarr", "dandiarchive")
    ls_locations = [
        line.split(" ")[-1] for line in ls_output.splitlines() if not any(skip_key in line for skip_key in skip_keys)
    ]

    for location in ls_locations:
        source = f"{location}*" if location.endswith("/") else location
        destination = f"{backup_directory}/{location}"
        command = f"{S5CMD} cp --if-size-differ --if-source-newer s3://dandiarchive/{source} {destination}"
        print(command)
        _deploy_subprocess(command=command, ignore_errors=True)


@beartype.beartype
def backup_dandi_blobs(task_id: int, /) -> None:
    """
    Copy each blob of the head ``task_id`` that the mirror lacks, or holds at another size than the bucket's.

    Each of the head's 256 prefixes is listed anonymously, about one request per 1000 blobs, and compared
    with the mirror by size. ``s5cmd cp --if-size-differ`` sent one HEAD request for every blob of the bucket,
    every day, for the few it then copied.

    The blobs to copy from every prefix go to one ``s5cmd run`` once the walk ends, which downloads
    ``S5CMD_WORKERS`` of them at once. A run per prefix held about one new blob each, so a task downloaded one
    blob at a time and waited on each large one before listing the next prefix.

    The blobs the eviction plan keeps off the mirror are not copied. A prefix that cannot be listed is
    copied as s5cmd compares it only when the plan holds none of its blobs, and is otherwise left for the
    next run.
    """
    partition = BLOBS_HEAD_TO_PARTITION[task_id]
    blobs_backup_directory = _blobs_directory(partition=partition)
    excluded = read_excluded_keys(EVICTION_PLAN_PATH)
    excluded_prefixes = {key.split("/")[1] for key in excluded}

    top_blob_hexcode = f"{task_id:01x}"
    listed = kept_off = 0
    blobs: list[tuple[str, pathlib.Path, datetime.datetime]] = []
    for sub_blob_hexcode_1 in range(16):
        for sub_blob_hexcode_2 in range(16):
            blob_subdirectory = f"{top_blob_hexcode}{sub_blob_hexcode_1:01x}{sub_blob_hexcode_2:01x}"
            prefix_directory = blobs_backup_directory / blob_subdirectory
            listing_started = datetime.datetime.now(tz=datetime.timezone.utc)
            try:
                s3_objects = list_s3_objects(prefix=f"blobs/{blob_subdirectory}/")
            except (urllib.error.URLError, TimeoutError, ConnectionError, xml.etree.ElementTree.ParseError) as error:
                if blob_subdirectory in excluded_prefixes:
                    print(f"[NOT LISTED] blobs/{blob_subdirectory}/: {error}; left for the next run", flush=True)
                    continue
                print(f"[NOT LISTED] blobs/{blob_subdirectory}/: {error}; copying it as s5cmd compares it", flush=True)
                _copy_prefix_with_s5cmd_comparison(prefix_directory)
                continue

            listed += len(s3_objects)
            kept_off += sum(s3_object.key in excluded for s3_object in s3_objects)
            blobs.extend(
                _blobs_to_copy(
                    s3_objects=s3_objects,
                    prefix_directory=prefix_directory,
                    found_missing=listing_started,
                    excluded=excluded,
                )
            )
        print(
            f"{datetime.datetime.now():%Y-%m-%d %H:%M:%S} listed through {top_blob_hexcode}{sub_blob_hexcode_1:01x}f:"
            f" {listed} blobs in the bucket, {len(blobs)} of them missing from the mirror or of another size,"
            f" {kept_off} kept off it by the eviction plan",
            flush=True,
        )
    if blobs:
        copy_blobs(blobs, description=f"blobs/{top_blob_hexcode}/")


@beartype.beartype
def _blobs_to_copy(
    *,
    s3_objects: list[S3Object],
    prefix_directory: pathlib.Path,
    found_missing: datetime.datetime,
    excluded: frozenset[str],
) -> list[tuple[str, pathlib.Path, datetime.datetime]]:
    """
    The key, local path and ``found_missing`` of each listed blob the mirror lacks, or holds at another size,
    that is not ``excluded``.
    """
    local_blob_paths = _local_blob_paths(prefix_directory)
    blobs = []
    for s3_object in s3_objects:
        if s3_object.key in excluded:
            continue
        blob_path = local_blob_paths.get(s3_object.key)
        if blob_path is not None:
            try:
                if blob_path.stat().st_size == s3_object.size:
                    continue
            except FileNotFoundError:
                pass
        else:
            blob_path = prefix_directory.parent / s3_object.key.removeprefix("blobs/")
        blobs.append((s3_object.key, blob_path, found_missing))
    return blobs


@beartype.beartype
def copy_blobs(blobs: list[tuple[str, pathlib.Path, datetime.datetime]], /, *, description: str) -> None:
    """
    Copy these blobs with one ``s5cmd run``, which prints ``cp s3://... <path>`` for each, as ``cp`` does.

    Each blob is given by its key, its local path, and when it was found missing, which the ledger of blob
    copies records as when its copy started. The run starts only once every blob to copy is known, so a
    blob found missing early waits for it. Another backup can copy the blob meanwhile.

    It downloads ``S5CMD_WORKERS`` blobs at once rather than s5cmd's default of 256, to bound what one task
    puts on the network and on the partition's disks.

    An embargoed blob is not copied. The bucket lists it to anyone, but refuses an anonymous read of it, so
    each blob is first asked for anonymously with one HEAD request. s5cmd also reads anonymously, so one
    embargoed after that check fails to copy rather than being mirrored.

    Without ``--if-size-differ`` its ``cp`` sends no HEAD request, and a source without a wildcard is not
    listed either.
    """
    with concurrent.futures.ThreadPoolExecutor(max_workers=S5CMD_WORKERS) as executor:
        embargoed = list(executor.map(is_embargoed, [key for key, _, _ in blobs]))
    for (key, _, _), is_withheld in zip(blobs, embargoed):
        if is_withheld:
            print(f"[EMBARGOED] s3://{_BUCKET}/{key}: not copied", flush=True)
    blobs = [blob for blob, is_withheld in zip(blobs, embargoed) if not is_withheld]
    if not blobs:
        return
    with tempfile.NamedTemporaryFile(mode="w", prefix="backup-blobs-", suffix=".txt") as command_file:
        for key, blob_path, _ in blobs:
            source = shlex.quote(f"s3://{_BUCKET}/{key}")
            command_file.write(f"cp --raw {source} {shlex.quote(str(blob_path))}\n")
        command_file.flush()
        command = f"{S5CMD} --numworkers {S5CMD_WORKERS} run {command_file.name}"
        # Flushed first, so that each command comes before its output.
        print(f"{command}  # {len(blobs)} blobs of {description}", flush=True)
        copy_and_record(command=command, found_missing={key: found for key, _, found in blobs})


@beartype.beartype
def _copy_prefix_with_s5cmd_comparison(prefix_directory: pathlib.Path, /) -> None:
    """Copy one prefix as before its listing was compared here, for when listing it fails."""
    source = f"s3://{_BUCKET}/blobs/{prefix_directory.name}/*"
    # Size alone: blobs never change once uploaded, and s5cmd lets the last condition decide, so
    # with --if-source-newer the newer local mtime would keep a truncated copy forever.
    command = f"{S5CMD} cp --if-size-differ {source} {prefix_directory}/"
    print(command, flush=True)
    copy_and_record(command=command)


@beartype.beartype
def is_embargoed(key: str, /) -> bool:
    """
    Whether the bucket refuses an anonymous read of ``key``, as it does for an embargoed blob.

    Any other failure counts as not embargoed, and leaves the blob to s5cmd, which reads anonymously too.
    """
    request = urllib.request.Request(f"{_BUCKET_URL}/{key}", method="HEAD")
    try:
        with urllib.request.urlopen(request, timeout=60):
            embargoed = False
    except urllib.error.HTTPError as error:
        embargoed = error.code == 403
    except (urllib.error.URLError, TimeoutError, ConnectionError):
        embargoed = False
    return embargoed


_BLOBS_SUBPATH = "s3dandiarchive/blobs"


@beartype.beartype
def _blobs_directory(partition: str) -> pathlib.Path:
    return MIRROR_ROOT / partition / _BLOBS_SUBPATH


@beartype.beartype
def _head_subdirectories(partition: str, head_hexcode: str) -> list[pathlib.Path]:
    """The blob sub-directories `blobs/{head}??` on `partition` for the single-hex `head_hexcode`."""
    directory = _blobs_directory(partition)
    if not directory.exists():
        return []
    return sorted(path for path in directory.glob(f"{head_hexcode}??") if path.is_dir())


def count_blob_head_subdirectories() -> dict[int, dict[str, int]]:
    """
    For each head (0-15), the number of `blobs/{head}??` sub-directories on each partition.

    Shared by `verify-blobs` and the dashboard. It lists the top of each blobs directory only and never
    walks the files, so it takes seconds however large the mirror is.
    """
    return {
        task_id: {
            partition: len(_head_subdirectories(partition=partition, head_hexcode=f"{task_id:01x}"))
            for partition in PARTITIONS
        }
        for task_id in range(16)
    }


@beartype.beartype
def blob_head_placement(task_id: int, subdirectories: dict[str, int]) -> tuple[bool, list[str]]:
    """
    Whether the head is missing from its assigned partition, and the other partitions it is misplaced on.
    """
    assigned_partition = BLOBS_HEAD_TO_PARTITION[task_id]
    missing = subdirectories.get(assigned_partition, 0) == 0
    misplaced_on = [
        partition for partition, count in subdirectories.items() if partition != assigned_partition and count > 0
    ]
    return missing, misplaced_on


def verify_dandi_blobs() -> None:
    """
    Verify that every blob head lives on its assigned partition, and only there.

    Each top-level hash head (0-f) maps to a storage partition via ``partitions.json``. This guard counts
    the head's sub-directories on each partition and alerts loudly if a head is either:

    * *missing* - its assigned partition holds none of its sub-directories (e.g. the array tasks of one
      partition never ran), or
    * *misplaced* - present on a partition it is not assigned to. This is the failure that left every a-f
      head stranded in 001: those heads used to route to 001 before the split, and ``s5cmd cp`` never
      deletes, so the stale copies remained after the mapping changed.

    Raises
    ------
    RuntimeError
        If any head is missing from its assigned partition, or present on another one.
    """
    counts = count_blob_head_subdirectories()
    correctly_placed: dict[str, int] = {partition: 0 for partition in PARTITIONS}
    missing_heads: list[tuple[str, str]] = []  # (head, assigned_partition)
    misplaced: list[tuple[str, str, str]] = []  # (head, wrong_partition, assigned_partition)

    for task_id, subdirectories in counts.items():
        assigned_partition = BLOBS_HEAD_TO_PARTITION[task_id]
        head_hexcode = f"{task_id:01x}"
        missing, misplaced_on = blob_head_placement(task_id=task_id, subdirectories=subdirectories)

        count = subdirectories[assigned_partition]
        correctly_placed[assigned_partition] += count
        print(
            f"[{'MISSING' if missing else 'OK'}] head {head_hexcode} -> partition {assigned_partition}: "
            f"{count} sub-directories"
        )
        if missing:
            missing_heads.append((head_hexcode, assigned_partition))
        for partition in misplaced_on:
            misplaced.append((head_hexcode, partition, assigned_partition))
            print(
                f"[MISPLACED] head {head_hexcode} found on partition {partition} "
                f"({subdirectories[partition]} sub-directories) but belongs on {assigned_partition}"
            )

    print("")
    for partition in PARTITIONS:
        print(f"Partition {partition}: {correctly_placed[partition]} correctly-placed blob sub-directories")

    problems = []
    if missing_heads:
        details = ", ".join(f"head {head} (belongs on {assigned})" for head, assigned in missing_heads)
        problems.append(f"heads missing from their assigned partition: {details}")
    if misplaced:
        details = ", ".join(f"head {head} on {wrong} (belongs on {assigned})" for head, wrong, assigned in misplaced)
        problems.append(f"misplaced heads found: {details}")

    if problems:
        message = (
            "\nALERT: "
            + "; ".join(problems)
            + (
                "\nRun `dandicompute backup cleanup-misplaced-blobs` to remove misplaced copies once the correct "
                "partition holds them."
                if misplaced
                else ""
            )
        )
        raise RuntimeError(message)

    print("\nVerification passed: every head is on its assigned partition, and nowhere else.")


@beartype.beartype
def cleanup_misplaced_dandi_blobs(apply: bool = False) -> None:
    """
    Remove blob sub-directories stranded on the wrong storage partition.

    Before the 001/002 split, all heads were backed up to 001; heads a-f now route to 002, but the
    old copies remain in 001 because ``s5cmd cp`` never deletes (and earlier mapping churn on heads
    7 and 9 may have left stale copies in 002 too). This deletes each misplaced head's
    sub-directories from the partition it does not belong to - but only when the correct partition
    already holds a byte-for-byte complete copy, so no data is lost.

    Parameters
    ----------
    apply : bool, default False
        When False (the default) this is a dry run that only reports what would be removed. Pass
        True to actually delete the misplaced directories.
    """
    removed = 0
    reclaimed_bytes = 0
    skipped: list[str] = []

    for task_id in range(16):
        correct_partition = BLOBS_HEAD_TO_PARTITION[task_id]
        head_hexcode = f"{task_id:01x}"
        correct_directory = _blobs_directory(partition=correct_partition)

        for partition in PARTITIONS:
            if partition == correct_partition:
                continue
            for misplaced_subdirectory in _head_subdirectories(partition=partition, head_hexcode=head_hexcode):
                correct_copy = correct_directory / misplaced_subdirectory.name
                is_safe, reason = _blob_subdirectory_is_fully_copied(source=misplaced_subdirectory, target=correct_copy)
                if not is_safe:
                    skipped.append(str(misplaced_subdirectory))
                    print(
                        f"[SKIP] {misplaced_subdirectory} (head {head_hexcode} belongs on "
                        f"{correct_partition}): {reason}"
                    )
                    continue

                size = sum(path.stat().st_size for path in misplaced_subdirectory.rglob("*") if path.is_file())
                if apply:
                    shutil.rmtree(misplaced_subdirectory)
                    print(f"[REMOVED] {misplaced_subdirectory} ({size} bytes reclaimed)")
                else:
                    print(f"[DRY-RUN] would remove {misplaced_subdirectory} ({size} bytes)")
                removed += 1
                reclaimed_bytes += size

    print("")
    if apply:
        print(f"Removed {removed} misplaced blob sub-directories; {reclaimed_bytes} bytes reclaimed.")
    else:
        print(f"Would remove {removed} misplaced blob sub-directories; {reclaimed_bytes} bytes would be reclaimed.")
    if skipped:
        print(
            f"\n{len(skipped)} sub-directories were NOT removed because the correct partition does not yet "
            "hold a complete copy. Run the blob backup so the correct partition is fully populated, then "
            "re-run this cleanup."
        )
    if not apply:
        print("\nThis was a DRY RUN. Re-run with `--apply` to actually delete the misplaced directories.")


@beartype.beartype
def _blob_subdirectory_is_fully_copied(source: pathlib.Path, target: pathlib.Path) -> tuple[bool, str]:
    """Return (True, "") only if every file under `source` exists under `target` with the same size."""
    if not target.exists():
        return False, f"no copy on the correct partition ({target})"

    # A checksum cached beside a blob is not part of the copy, so one missing on the target does not matter.
    source_files = [path for path in source.rglob("*") if path.is_file() and not is_checksum_cache(path)]
    if not source_files:
        return True, ""  # An empty stray directory is safe to remove.

    for source_file in source_files:
        relative_path = source_file.relative_to(source)
        target_file = target / relative_path
        if not target_file.exists():
            return False, f"missing on correct partition: {relative_path}"
        if target_file.stat().st_size != source_file.stat().st_size:
            return False, f"size mismatch on correct partition: {relative_path}"

    return True, ""


@beartype.beartype
def backup_dandi_zarr(task_id: int) -> None:
    top_zarr_hexcode = f"{task_id:02x}"
    partition_key = int(top_zarr_hexcode[0], 16)
    partition = ZARR_HEAD_TO_PARTITION[partition_key]
    zarr_backup_directory = MIRROR_ROOT / partition / "s3dandiarchive" / "zarr"

    for sub_zarr_hexcode_1 in range(16):
        zarr_subdirectory = f"{top_zarr_hexcode}{sub_zarr_hexcode_1:01x}"
        source = f"s3://dandiarchive/zarr/{zarr_subdirectory}*"
        destination = zarr_backup_directory  # No nested structure yet
        command = f"{S5CMD} cp --if-size-differ --if-source-newer {source} {destination}"
        print(command)
        _deploy_subprocess(command=command, ignore_errors=True)
