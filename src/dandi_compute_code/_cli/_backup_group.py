import json
import os
import pathlib
import secrets
import signal

import click

from ..backup import (
    EVICTION_PLAN_PATH,
    REHASH_DAYS,
    backfill_blob_copies,
    backup_dandi_blobs,
    backup_dandi_nonblobs,
    backup_dandi_zarr,
    backup_priority_blobs,
    cleanup_misplaced_dandi_blobs,
    compose_check_email,
    describe_eviction,
    describe_plan,
    evict_blobs,
    plan_eviction,
    report_blob_copies,
    report_pending_deletions,
    update_display,
    update_manifest,
    verify_dandi_blob_checksums,
    verify_dandi_blobs,
)


# dandicompute backup
@click.group(name="backup")
def _backup_group() -> None:
    """
    Keep the cluster's mirror of the DANDI S3 bucket, and check it.
    """
    pass


# dandicompute backup manifest
@_backup_group.command(name="manifest")
@click.option(
    "--limit",
    type=int,
    required=False,
    default=None,
)
def _backup_manifest(limit: int | None = None) -> None:
    """
    Form the latest manifest of what assets require backup.
    """
    update_manifest(limit=limit)


# dandicompute backup nonblobs
@_backup_group.command(name="nonblobs")
def _backup_nonblobs() -> None:
    """
    Backup all DANDI bucket non-blob directories.
    """
    backup_dandi_nonblobs()


# dandicompute backup blobs <int>
@_backup_group.command(name="blobs")
@click.argument("task_id", type=int)
def _backup_blobs(task_id: int) -> None:
    """
    Backup DANDI blob directories correspond to the `task_id`.
    """
    backup_dandi_blobs(task_id)


# dandicompute backup evict
@_backup_group.command(name="evict")
@click.option("--target", type=float, default=0.90, show_default=True, help="Share of each partition to stay under.")
@click.option(
    "--trigger", type=float, default=0.92, show_default=True, help="Share of a partition over which evicting starts."
)
@click.option("--grace", type=float, default=182.0, show_default=True, help="Days a new blob is kept whatever its use.")
@click.option(
    "--small",
    type=int,
    default=1_000_000_000,
    show_default=True,
    help="Bytes under which a blob is kept whatever its use.",
)
@click.option(
    "--dry",
    is_flag=True,
    default=False,
    help="Only plan, to eviction_plan.dry-run.tsv beside the plan the backup reads. Deletes nothing.",
)
def _backup_evict(target: float, trigger: float, grace: float, small: int, dry: bool) -> None:
    """
    Keep each partition under the target by evicting its largest, oldest, least used blobs.

    Scores every blob of a partition's heads by its size times its age over its accesses, from
    dandi/access-summaries, and writes the plan the blob backup reads, which keeps the highest scores off the
    mirror. Then, on each partition over the trigger, deletes those blobs, highest score first, until the
    partition is at the target.
    """
    output = EVICTION_PLAN_PATH.with_name("eviction_plan.dry-run.tsv") if dry else None
    plans = plan_eviction(target=target, trigger=trigger, grace_days=grace, small_bytes=small, output=output)
    for plan in plans:
        click.echo(describe_plan(plan))
    if dry:
        click.echo(f"Dry run: wrote {output} and deleted nothing.")
        return
    for eviction in evict_blobs(plans=plans, target=target):
        click.echo(describe_eviction(eviction))


# dandicompute backup priority-blobs
@_backup_group.command(name="priority-blobs")
def _backup_priority_blobs() -> None:
    """
    Copy the blobs of qualifying AIND assets that the mirror does not hold yet.

    Leaves every other blob, and any blob already mirrored, to `dandicompute backup blobs`.
    """
    backup_priority_blobs()


# dandicompute backup zarr <int>
@_backup_group.command(name="zarr")
@click.argument("task_id", type=int)
def _backup_zarr(task_id: int) -> None:
    """
    Backup DANDI zarr directories correspond to the `task_id`.
    """
    backup_dandi_zarr(task_id=task_id)


# dandicompute backup verify-blobs
@_backup_group.command(name="verify-blobs")
def _backup_verify_blobs() -> None:
    """
    Verify each blob head is on its assigned partition and nowhere else; exit non-zero otherwise.
    """
    verify_dandi_blobs()


# The exit code of `verify-checksums` when it found copies that do not match and deleted them, and had no other
# problem: DANDI Compute's Check backup workflow tells it from other failures by this code.
_CHECKSUM_MISMATCH_EXIT_CODE = 3


# dandicompute backup verify-checksums <int>
@_backup_group.command(name="verify-checksums")
@click.argument("task_id", type=click.IntRange(0, 15))
@click.option(
    "--rehash-older-than",
    "rehash_older_than_days",
    type=click.FloatRange(min=0),
    default=REHASH_DAYS,
    show_default=True,
    metavar="DAYS",
    help=(
        "Read a file again when its checksum was computed DAYS days ago or more, even if the file has not "
        "changed since; 0 reads every file again. A file changed since its checksum was computed is always "
        "read again."
    ),
)
@click.option(
    "--repair",
    is_flag=True,
    default=False,
    help=(
        "Copy a blob again from the bucket when its local copy does not match. Without it, that copy and its "
        "cached checksum are deleted, for the next blob backup to copy afresh."
    ),
)
def _backup_verify_checksums(task_id: int, rehash_older_than_days: float = REHASH_DAYS, repair: bool = False) -> None:
    """
    Verify the content of the mirrored blobs whose ID starts with hex digit `task_id` against the bucket.

    Each blob's ETag is computed as DANDI uploads it and compared with the ETag of its object in the bucket.
    The ETag is cached beside the blob in `.{blob_id}.checksum`, with when it was computed; the blob is read
    again once that is --rehash-older-than days ago, or as soon as it changes. The blobs never read, or changed
    since, are read first, then the overdue ones, oldest first. Each mismatch, and what became of it, is
    recorded in the ledger /orcd/data/dandi/001/backup/checksum_mismatches.tsv. A copy that does not match is
    deleted, with its cached checksum, for the next blob backup to copy afresh (or copied again with --repair).

    Exits 1 if part of the bucket could not be listed or a copy that does not match could be neither deleted
    nor repaired, otherwise 3 if a copy that does not match was deleted, otherwise 0. Stopped by a SIGTERM
    (as SLURM stops a task at its time limit or on preemption), it prints its summary, then dies of that signal.
    """
    counts = verify_dandi_blob_checksums(task_id=task_id, rehash_older_than_days=rehash_older_than_days, repair=repair)
    if counts.stopped_by is not None:
        signal.signal(signal.SIGTERM, signal.SIG_DFL)
        os.kill(os.getpid(), signal.SIGTERM)
    if counts.unrepaired or counts.unlisted_prefixes:
        raise SystemExit(1)
    if counts.deleted:
        raise SystemExit(_CHECKSUM_MISMATCH_EXIT_CODE)


# dandicompute backup cleanup-misplaced-blobs
@_backup_group.command(name="cleanup-misplaced-blobs")
@click.option(
    "--apply",
    is_flag=True,
    default=False,
    help="Actually delete the misplaced directories. Without this flag the command is a dry run.",
)
def _backup_cleanup_misplaced_blobs(apply: bool = False) -> None:
    """
    Remove blob heads stranded on the wrong partition (e.g. a-f left in 001 before the 001/002 split).

    Safe by default: a directory is only deleted once the correct partition holds a complete copy.
    """
    cleanup_misplaced_dandi_blobs(apply=apply)


# dandicompute backup dashboard
@_backup_group.command(name="dashboard")
def _backup_dashboard() -> None:
    """
    Pretty rendering for summary of current backup status.
    """
    update_display()


# dandicompute backup copies
@_backup_group.group(name="copies")
def _copies_group() -> None:
    """
    The ledger of every blob the blob backup copied, kept for good.
    """
    pass


# dandicompute backup copies report
@_copies_group.command(name="report")
@click.option(
    "--days",
    type=click.FloatRange(min=0),
    default=3.0,
    show_default=True,
    help="The window, in days, whose copies are counted and whose unexplained copies fail the report.",
)
@click.option("--shown", type=click.IntRange(min=0), default=20, show_default=True, help="How many copies to name.")
@click.option(
    "--repeats",
    "repeats_path",
    type=click.Path(dir_okay=False, path_type=pathlib.Path),
    default=None,
    help="Also write every copy of a blob copied before, with why, to this file.",
)
def _copies_report(days: float = 3.0, shown: int = 20, repeats_path: pathlib.Path | None = None) -> None:
    """
    Report how many blobs were copied ever and lately, and which were copied more than once.

    Exits 1 when, in the window, a blob copied before was copied again for no reason the ledgers know of:
    neither a checksum mismatch nor a blob no longer in the bucket deleted the copy before, and its size
    did not change.
    """
    report = report_blob_copies(days=days, shown=shown, repeats_path=repeats_path)
    click.echo(report.text)
    if report.recent_unexplained:
        raise SystemExit(1)


# dandicompute backup copies backfill
@_copies_group.command(name="backfill")
@click.option(
    "--logs",
    "log_directory",
    type=click.Path(exists=True, file_okay=False, path_type=pathlib.Path),
    default=None,
    help="The directory of the blob backup's task logs. [default: /orcd/data/dandi/001/backup/logs]",
)
def _copies_backfill(log_directory: pathlib.Path | None = None) -> None:
    """
    Add to the ledger the copies the blob backup's task logs name that it does not hold yet.

    For the copies made before the blob backup recorded them itself. Running it again adds nothing.
    """
    added = backfill_blob_copies(log_directory=log_directory)
    click.echo(f"Added {added} copies from the blob backup's logs to the ledger of blob copies.")


# dandicompute backup pending-deletions
@_backup_group.command(name="pending-deletions")
@click.option(
    "--overdue",
    "overdue_days",
    type=click.FloatRange(min=0),
    default=None,
    help="Only check that no blob is more than this many days past its deletion date; exit 1 if one is.",
)
@click.option(
    "--list-to",
    "list_directory",
    type=click.Path(file_okay=False, path_type=pathlib.Path),
    default=None,
    help="Also write the list of pending blobs into this directory.",
)
@click.option(
    "--cache",
    "cache_path",
    type=click.Path(dir_okay=False, path_type=pathlib.Path),
    default=None,
    help="Cache the pending blobs' sizes in this file.",
)
def _pending_deletions(
    overdue_days: float | None = None,
    list_directory: pathlib.Path | None = None,
    cache_path: pathlib.Path | None = None,
) -> None:
    """
    Summarize the mirrored blobs no longer in the bucket that wait to be deleted, as the disk snapshot shows them.
    """
    status = report_pending_deletions(overdue_days=overdue_days, list_directory=list_directory, cache_path=cache_path)
    if status:
        raise SystemExit(status)


# dandicompute backup check-email
@_backup_group.command(name="check-email")
@click.option(
    "--needs",
    "needs_file",
    type=click.File("r"),
    default="-",
    show_default=True,
    help="The Check backup workflow's `needs` context, as JSON.",
)
@click.option(
    "--output",
    "output_path",
    type=click.Path(dir_okay=False, path_type=pathlib.Path),
    default=None,
    help="Also append the subject and body to this GitHub Actions output file.",
)
def _check_email(needs_file, output_path: pathlib.Path | None = None) -> None:
    """
    Compose the email of the runner's Check backup workflow from what its checks found.
    """
    email = compose_check_email(json.load(needs_file))
    click.echo(f"Subject: {email.subject}\n\n{email.body}", nl=False)
    if output_path is not None:
        delimiter = f"BODY_{secrets.token_hex(8)}"
        with output_path.open(mode="a", encoding="utf-8") as stream:
            stream.write(f"subject={email.subject}\nbody<<{delimiter}\n{email.body}{delimiter}\n")
