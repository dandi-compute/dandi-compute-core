import json
import logging
import os
import pathlib
import re
import secrets

import beartype
import click
import tabulate2

from ._backup_group import _backup_group
from ._clean_work_directory import clean_work_directory
from ._styled_echo import _styled_echo
from .._base_directory import _DEFAULT_BASE_DIRECTORY
from .._configure_logging import _configure_logging
from ..aind_ephys_pipeline import prepare_aind_ephys_job, submit_job
from ..dandiset import CapsuleCopyReport, CapsulePruneReport, copy_job_capsules, prune_job_capsules
from ..dandiset._globals import _FAILED_RUNS_ARCHIVE_DANDISET_ID, _JOB_CAPSULES_DANDISET_ID
from ..dandiset._job_id import _normalize_job_id
from ..queue import (
    TEST_QUEUE_CONTENT_ID,
    CapsuleArchiveError,
    JobCapsule,
    PipelineQueue,
    clean_dispatch_directories,
    compose_assessment_email,
)

logging.basicConfig(level=logging.INFO)

_BARE_JOB_ID_RE = re.compile(r"[0-9a-f]{12}(?:-\d+)?")

_base_option = click.option(
    "--base",
    "base_directory",
    help="Path to the structured base directory, which holds code/, processing/, work/ and aind-ephys-pipeline/.",
    required=False,
    type=click.Path(exists=True, file_okay=False, path_type=pathlib.Path),
    default=_DEFAULT_BASE_DIRECTORY,
    show_default=True,
)


def _require_dandi_api_key() -> None:
    """
    Verify that the ``DANDI_API_KEY`` environment variable is set and non-empty.

    Raises
    ------
    click.ClickException
        If ``DANDI_API_KEY`` is unset or empty.  The CLI catches this and exits
        with a user-facing error message.
    """
    if "DANDI_API_KEY" not in os.environ or not os.environ["DANDI_API_KEY"]:
        raise click.ClickException("`DANDI_API_KEY` environment variable is not set.")


def _require_dandi_devel() -> None:
    """
    Verify that the ``DANDI_DEVEL`` environment variable is set and non-empty.

    Raises
    ------
    click.ClickException
        If ``DANDI_DEVEL`` is unset or empty.
    """
    if "DANDI_DEVEL" not in os.environ or not os.environ["DANDI_DEVEL"]:
        raise click.ClickException("`DANDI_DEVEL` environment variable is not set.")


# dandicompute
@click.group(name="dandicompute")
def _dandicompute_group():
    """Run compute workflows and job management tasks for DANDI assets."""
    pass


_dandicompute_group.add_command(_backup_group)


# dandicompute clean [OPTIONS]
@_dandicompute_group.command(name="clean")
@_base_option
@click.option(
    "--work",
    "work",
    help="Clean the base directory's work/ (all contents except 'apptainer_cache' and 'bazel' will be deleted).",
    required=False,
    is_flag=True,
    default=False,
)
@click.option(
    "--dispatch",
    "dispatch",
    help="Remove finished dispatch directories from the base directory's processing/.",
    required=False,
    is_flag=True,
    default=False,
)
@click.option(
    "--unsubmitted",
    "unsubmitted",
    help="Delete job capsules that were prepared but never submitted from the job capsules Dandiset.",
    required=False,
    is_flag=True,
    default=False,
)
@click.option(
    "--age",
    "minimum_age_hours",
    help="Leave dispatch directories formed more recently than this many hours alone.",
    required=False,
    type=click.FloatRange(min=0),
    default=24.0,
    show_default=True,
)
@click.option(
    "--silent",
    help="Suppress informational log output.",
    required=False,
    is_flag=True,
    default=False,
)
def _clean_command(
    base_directory: pathlib.Path = _DEFAULT_BASE_DIRECTORY,
    work: bool = False,
    dispatch: bool = False,
    unsubmitted: bool = False,
    minimum_age_hours: float = 24.0,
    silent: bool = False,
) -> None:
    """Clean work, finished dispatch directories or unsubmitted capsules."""
    if not work and not dispatch and not unsubmitted:
        raise click.UsageError("Nothing to clean. Pass any combination of --work, --dispatch and --unsubmitted.")

    _configure_logging(silent=silent)
    if unsubmitted:
        _require_dandi_api_key()

    if work:
        clean_work_directory(base_directory)
        if not silent:
            _styled_echo(text="\nWork directory cleaned!", color="green")

    if dispatch:
        removed_directories = clean_dispatch_directories(
            base_directory=base_directory,
            minimum_age_hours=minimum_age_hours,
        )
        if not silent and removed_directories:
            noun = "directory" if len(removed_directories) == 1 else "directories"
            _styled_echo(text=f"\nRemoved {len(removed_directories)} finished dispatch {noun}.", color="green")
        elif not silent:
            _styled_echo(text="\nNo dispatch directories were ready to be removed.", color="yellow")

    if unsubmitted:
        removed_capsules = PipelineQueue.from_dandi().clean_unsubmitted_capsules()
        if not silent and removed_capsules:
            for capsule_path in removed_capsules:
                _styled_echo(text=f"  Removed: {capsule_path}", color="yellow")
            noun = "capsule" if len(removed_capsules) == 1 else "capsules"
            _styled_echo(text=f"\nCleaned {len(removed_capsules)} unsubmitted {noun}.", color="green")
        elif not silent:
            _styled_echo(text="\nNo unsubmitted capsules found.", color="yellow")


# dandicompute submit [OPTIONS]
@_dandicompute_group.command(name="submit")
@click.option(
    "--script",
    "script_file_path",
    help="Path to the submission script file.",
    required=True,
    type=click.Path(exists=True, dir_okay=False, path_type=pathlib.Path),
)
@click.option(
    "--silent",
    help="Suppress informational log output.",
    required=False,
    is_flag=True,
    default=False,
)
def _submit_command(script_file_path: pathlib.Path, silent: bool = False) -> None:
    """Submit a previously prepared pipeline script via sbatch."""
    _configure_logging(silent=silent)
    submit_job(script_file_path=script_file_path)


# dandicompute prepare
@_dandicompute_group.group(name="prepare")
def _prepare_group() -> None:
    """Run preparation workflows that generate submission scripts."""
    pass


# dandicompute prepare aind [OPTIONS]
@_prepare_group.command(name="aind")
@click.option(
    "--test",
    "test",
    help="Create test job capsules for all configured AIND ephys params combinations.",
    required=False,
    is_flag=True,
    default=False,
)
@click.option(
    "--id",
    "content_id",
    help="The content ID for the data to be processed. Required if --dandiset and --dandipath are not provided.",
    required=False,
    type=None,
)
@click.option(
    "--dandiset",
    "dandiset_id",
    help="The Dandiset ID for the data to be processed (e.g., '000409'). Required if --id is not provided.",
    required=False,
    type=str,
    default=None,
)
@click.option(
    "--dandipath",
    "dandiset_path",
    help="The path of the asset within its Dandiset on the archive (e.g., 'sub-01/sub-01_ecephys.nwb'). "
    "Required if --id is not provided (ignored with --test).",
    required=False,
    type=str,
    default=None,
)
@click.option(
    "--config",
    "config_key",
    help="Registered configuration key to use.",
    required=False,
    type=str,
    default="default",
)
@_base_option
@click.option(
    "--version",
    "pipeline_version",
    help="The version of the pipeline to use (ignored with --test).",
    required=False,
    type=str,
    default=None,
)
@click.option(
    "--params",
    "parameters_key",
    help="The name of the parameters to use (ignored with --test).",
    required=False,
    type=str,
    default="default",
)
@click.option(
    "--submit",
    help="Automatically submit the job after preparation (ignored with --test).",
    required=False,
    is_flag=True,
    default=False,
)
@click.option(
    "--silent",
    help="Suppress output messages (ignored with --test).",
    required=False,
    is_flag=True,
    default=False,
)
def _prepare_aind_command(
    test: bool = False,
    pipeline_version: str | None = None,
    content_id: str | None = None,
    dandiset_id: str | None = None,
    dandiset_path: str | None = None,
    config_key: str = "default",
    base_directory: pathlib.Path = _DEFAULT_BASE_DIRECTORY,
    parameters_key: str = "default",
    submit: bool = False,
    silent: bool = False,
) -> None:
    """Prepare an AIND ephys job, or create test job capsules with --test."""
    _configure_logging(silent=silent)
    if "DANDI_API_KEY" not in os.environ:
        raise click.ClickException("`DANDI_API_KEY` environment variable is not set.")

    if test:
        PipelineQueue.create_job_capsules(
            content_ids=[TEST_QUEUE_CONTENT_ID],
            base_directory=base_directory,
            config_key=config_key,
        )
        return

    if pipeline_version is None:
        raise click.UsageError("--version is required when not using --test.")

    script_file_path = prepare_aind_ephys_job(
        content_id=content_id,
        dandiset_id=dandiset_id,
        dandiset_path=dandiset_path,
        config_key=config_key,
        base_directory=base_directory,
        pipeline_version=pipeline_version,
        parameters_key=parameters_key,
        silent=silent,
    )

    if script_file_path is None:
        if not silent:
            _styled_echo(text="\nA job capsule already exists for this asset; nothing was prepared.", color="yellow")
        return

    if submit:
        submit_job(script_file_path=script_file_path)

    if silent:
        return

    _styled_echo(text="\nPreparation complete!", color="green")

    if submit and not silent:
        _styled_echo(text=f"\n\nProcessing script at: {script_file_path}\n\n", color="yellow")
        return

    _styled_echo(
        text=f"\n\nTo submit the job, run:\n\n\tdandicompute submit --script {script_file_path}\n\n",
        color="yellow",
    )


# dandicompute jobs
@_dandicompute_group.group(name="jobs")
def _jobs_group() -> None:
    """Create, dispatch and report on job capsules."""
    pass


# dandicompute jobs create [OPTIONS]
@_jobs_group.command(name="create")
@_base_option
@click.option(
    "--pipeline",
    "only_pipeline",
    help="Create capsules only for the named pipeline (e.g. 'lfp' or 'aind+ephys'). "
    "Defaults to all configured pipelines.",
    required=False,
    type=str,
    default=None,
)
@click.option(
    "--params",
    "only_params_key",
    help="Create capsules only for the named parameter set (e.g. 'lupin'). "
    "Defaults to every parameter set the pipeline is configured with.",
    required=False,
    type=str,
    default=None,
)
@click.option(
    "--config",
    "config_key",
    help="Registered configuration key to use.",
    required=False,
    type=str,
    default="default",
)
@click.option(
    "--limit",
    "limit",
    help="Create at most N job capsules in total. Defaults to no limit.",
    required=False,
    type=click.IntRange(min=1),
    default=None,
)
@click.option(
    "--daily",
    "max_new_capsules_per_day",
    help="Override the pipeline's cap on new job capsules per UTC day. Capsules already created "
    "today count against it. Requires --pipeline.",
    required=False,
    type=click.IntRange(min=1),
    default=None,
)
@click.option(
    "--latest",
    "force_latest_versions",
    help="Create a capsule for every qualifying asset against the latest locally available "
    "pipeline and codebase versions, even where one already exists.",
    required=False,
    is_flag=True,
    default=False,
)
@click.option(
    "--silent",
    help="Suppress informational log output.",
    required=False,
    is_flag=True,
    default=False,
)
def _jobs_create_command(
    base_directory: pathlib.Path = _DEFAULT_BASE_DIRECTORY,
    only_pipeline: str | None = None,
    only_params_key: str | None = None,
    config_key: str = "default",
    limit: int | None = None,
    max_new_capsules_per_day: int | None = None,
    force_latest_versions: bool = False,
    silent: bool = False,
) -> None:
    """Create a job capsule for every qualifying asset that does not have one yet."""
    if max_new_capsules_per_day is not None and only_pipeline is None:
        raise click.UsageError("--daily overrides one pipeline's daily creation cap, so it requires --pipeline.")

    _configure_logging(silent=silent)
    _require_dandi_api_key()

    created_count = PipelineQueue.create_job_capsules(
        config_key=config_key,
        limit=limit,
        max_new_capsules_per_day=max_new_capsules_per_day,
        only_pipeline=only_pipeline,
        only_params_key=only_params_key,
        force_latest_versions=force_latest_versions,
        base_directory=base_directory,
    )
    if not silent:
        noun = "job capsule" if created_count == 1 else "job capsules"
        _styled_echo(text=f"\nCreated {created_count} {noun}.", color="green" if created_count else "yellow")


# dandicompute jobs creatable [OPTIONS]
@_jobs_group.command(name="creatable")
@click.option(
    "--pipeline",
    "only_pipeline",
    help="Check only the named pipeline (e.g. 'lfp' or 'aind+ephys'). Defaults to all configured pipelines.",
    required=False,
    type=str,
    default=None,
)
@click.option(
    "--params",
    "only_params_key",
    help="Check only the named parameter set (e.g. 'lupin'). "
    "Defaults to every parameter set the pipeline is configured with.",
    required=False,
    type=str,
    default=None,
)
@click.option(
    "--config",
    "config_key",
    help="Registered configuration key to check against.",
    required=False,
    type=str,
    default="default",
)
@click.option(
    "--daily",
    "max_new_capsules_per_day",
    help="Override the pipeline's cap on new job capsules per UTC day. Capsules already created "
    "today count against it. Requires --pipeline.",
    required=False,
    type=click.IntRange(min=1),
    default=None,
)
@click.option(
    "--silent",
    help="Suppress informational log output and the printed result.",
    required=False,
    is_flag=True,
    default=False,
)
@click.pass_context
def _jobs_creatable_command(
    context: click.Context,
    only_pipeline: str | None = None,
    only_params_key: str | None = None,
    config_key: str = "default",
    max_new_capsules_per_day: int | None = None,
    silent: bool = False,
) -> None:
    """Report whether any job capsules are waiting to be created.

    Prints how many and exits with code 0 when at least one qualifying asset has no job capsule
    yet. Prints ``0`` and exits with code 1 when there is nothing to create. This lets a crontab
    skip capsule creation entirely when there is no work, for example:

        dandicompute jobs creatable --silent && dandicompute jobs create ...

    Exits with code 2 when the check itself fails (for example a cache that cannot be read), so
    a caller can tell a failure apart from there being nothing to create.

    A pipeline that has already reached its daily creation cap contributes nothing.
    """
    if max_new_capsules_per_day is not None and only_pipeline is None:
        raise click.UsageError("--daily overrides one pipeline's daily creation cap, so it requires --pipeline.")

    _configure_logging(silent=silent)
    try:
        labels = PipelineQueue.creatable_job_labels(
            only_pipeline=only_pipeline,
            only_params_key=only_params_key,
            config_key=config_key,
            max_new_capsules_per_day=max_new_capsules_per_day,
        )
    except Exception as exception:  # noqa: BLE001 -- any failure must stay distinct from "nothing to create"
        click.echo(f"Unable to check for job capsules to create: {exception!r}", err=True)
        context.exit(2)
    if not silent:
        _styled_echo(text=str(len(labels)), color="green" if labels else "yellow")
    context.exit(0 if labels else 1)


# dandicompute jobs retryable [OPTIONS]
@_jobs_group.command(name="retryable")
@click.option(
    "--pipeline",
    "only_pipeline",
    help="List only the named pipeline's jobs (e.g. 'lfp' or 'aind+ephys'). Defaults to all configured pipelines.",
    required=False,
    type=str,
    default=None,
)
@click.option(
    "--config",
    "config_key",
    help="Registered configuration key new job capsules are formed with.",
    required=False,
    type=str,
    default="default",
)
@click.option(
    "--days",
    "max_age_days",
    help="Leave out job capsules created more than this many days ago.",
    required=False,
    type=click.IntRange(min=1, max=3650),
    default=30,
    show_default=True,
)
@_base_option
def _jobs_retryable_command(
    only_pipeline: str | None = None,
    config_key: str = "default",
    max_age_days: int = 30,
    base_directory: pathlib.Path = _DEFAULT_BASE_DIRECTORY,
) -> None:
    """List the failed jobs that a newer pipeline version could get through.

    Prints their job IDs on one line, in the form the --job option of the archive commands takes, and
    nothing when there are none. It changes nothing. Archiving the listed capsules returns their
    assets to those `dandicompute jobs create` picks from, in its usual order and under its daily cap.

    A job is listed when it failed on an older version than new job capsules would run now, with the
    same parameters and config, and no other capsule of its asset would remain.

    Exits with code 0 whether or not any job is listed.
    """
    _configure_logging(silent=True)
    configured_pipelines = PipelineQueue.load_pipeline_config().get("pipelines", {})
    if only_pipeline is not None and only_pipeline not in configured_pipelines:
        message = f"'{only_pipeline}' is not configured. Configured pipelines are: {', '.join(configured_pipelines)}."
        raise click.BadParameter(message, param_hint="'--pipeline'")
    job_ids = PipelineQueue.from_dandi().retryable_job_ids(
        only_pipeline=only_pipeline,
        config_key=config_key,
        max_age_days=max_age_days,
        base_directory=base_directory,
    )
    if job_ids:
        click.echo(",".join(map(_bare_job_id, job_ids)))


# dandicompute jobs coverage [OPTIONS]
@_jobs_group.command(name="coverage")
@click.option(
    "--pipeline",
    "pipeline",
    help="The pipeline to report on (e.g. 'lfp' or 'aind+ephys').",
    required=False,
    type=str,
    default="aind+ephys",
    show_default=True,
)
@click.option(
    "--output",
    "output_file_path",
    help="Also write the figures to this file, as JSON.",
    required=False,
    type=click.Path(dir_okay=False, path_type=pathlib.Path),
    default=None,
)
@click.option(
    "--silent",
    help="Suppress informational log output and the printed result.",
    required=False,
    is_flag=True,
    default=False,
)
def _jobs_coverage_command(
    pipeline: str = "aind+ephys",
    output_file_path: pathlib.Path | None = None,
    silent: bool = False,
) -> None:
    """Report how many qualifying assets have been processed, per Dandiset.

    An asset counts as successful when any job capsule of the pipeline succeeded for it, whatever
    its version, parameters or config.

    The column of each parameter set only counts capsules formed with the file the set's key points
    at now. It starts over when a release points the key at a new file.

    Reads only public data, so it needs no DANDI_API_KEY, and uploads nothing.
    """
    _configure_logging(silent=silent)
    configured_pipelines = PipelineQueue.load_pipeline_config().get("pipelines", {})
    if pipeline not in configured_pipelines:
        message = f"'{pipeline}' is not configured. Configured pipelines are: {', '.join(configured_pipelines)}."
        raise click.BadParameter(message, param_hint="'--pipeline'")

    coverage = PipelineQueue.summarize_job_coverage(pipeline)
    if output_file_path is not None:
        output_file_path.parent.mkdir(parents=True, exist_ok=True)
        output_file_path.write_text(json.dumps(coverage, indent=2) + "\n")
    if silent:
        return

    total = coverage["total"]
    _styled_echo(
        text=f"\n{total['successful']} of {total['qualifying']} qualifying assets have a successful {pipeline} "
        f"job capsule ({_format_percent(total)}).\n",
        color="green" if total["successful"] else "yellow",
    )
    click.echo(_coverage_table(coverage))


@beartype.beartype
def _format_percent(counts: dict, /) -> str:
    """The successful share of the qualifying assets, rounded down so that only full coverage reads 100%."""
    tenths = counts["successful"] * 1000 // counts["qualifying"] if counts["qualifying"] else 0
    return f"{tenths / 10}%"


@beartype.beartype
def _coverage_table(coverage: dict, /) -> str:
    """One row per Dandiset of :meth:`PipelineQueue.summarize_job_coverage`, then their total."""
    headers = ["Dandiset", "qualifying", "successful", "percent", *coverage["params"]]
    rows = [
        [
            counts["dandiset_id"],
            counts["qualifying"],
            counts["successful"],
            _format_percent(counts),
            *(counts["successful_by_params"][params_key] for params_key in coverage["params"]),
        ]
        for counts in [*coverage["dandisets"], {**coverage["total"], "dandiset_id": "Total"}]
    ]
    column_alignments = ("left", *("right" for _ in headers[1:]))
    table = tabulate2.tabulate(rows, headers=headers, tablefmt="github", colalign=column_alignments)
    return table


# dandicompute jobs refresh [OPTIONS]
@_jobs_group.command(name="refresh")
@click.option(
    "--dandiset-id",
    "dandiset_id",
    help="Source (job capsules) Dandiset ID whose state is refreshed.",
    required=False,
    type=str,
    default=_JOB_CAPSULES_DANDISET_ID,
    show_default=True,
)
@click.option(
    "--archive-dandiset-id",
    "archive_dandiset_id",
    help="Archived (failed runs archive) Dandiset ID whose state is refreshed.",
    required=False,
    type=str,
    default=_FAILED_RUNS_ARCHIVE_DANDISET_ID,
    show_default=True,
)
@_base_option
@click.option(
    "--test",
    "test",
    help=(
        "Preserve the temporary working trees used to write each jobs.tsv, paths.tsv and their JSON sidecars "
        "instead of cleaning them up."
    ),
    required=False,
    is_flag=True,
    default=False,
)
@click.option(
    "--silent",
    help="Suppress informational log output.",
    required=False,
    is_flag=True,
    default=False,
)
def _jobs_refresh_command(
    dandiset_id: str,
    archive_dandiset_id: str,
    base_directory: pathlib.Path = _DEFAULT_BASE_DIRECTORY,
    test: bool = False,
    silent: bool = False,
) -> None:
    """
    Rewrite jobs.tsv into both Dandisets.

    Only the tables whose content changed are uploaded.

    Ephemerally rebuilds and rewrites derivatives/jobs.tsv within both the source and
    archived Dandisets themselves (see PipelineQueue.write_dandiset_jobs_table), so each always
    reflects its current state fetched fresh from its own assets.jsonld. The asset paths of
    each job are written beside it to derivatives/paths.tsv, and each table is accompanied by
    its JSON sidecar (derivatives/jobs.json and derivatives/paths.json) describing its columns.
    """
    _configure_logging(silent=silent)
    _require_dandi_api_key()
    _require_dandi_devel()

    for target_dandiset_id in (dandiset_id, archive_dandiset_id):
        uploaded_relative_paths = PipelineQueue.write_dandiset_jobs_table(
            dandiset_id=target_dandiset_id,
            base_directory=base_directory,
            test=test,
        )
        if silent:
            continue
        if uploaded_relative_paths:
            _styled_echo(
                text=f"\nWrote {', '.join(uploaded_relative_paths)} to Dandiset {target_dandiset_id}.",
                color="green",
            )
        else:
            _styled_echo(text=f"\nDandiset {target_dandiset_id} is already up to date.", color="yellow")


# dandicompute jobs pending [OPTIONS]
@_jobs_group.command(name="pending")
@click.option(
    "--silent",
    help="Suppress informational log output and the printed result.",
    required=False,
    is_flag=True,
    default=False,
)
@click.pass_context
def _jobs_pending_command(context: click.Context, silent: bool = False) -> None:
    """Report whether any queued jobs are awaiting submission.

    Prints ``true`` and exits with code 0 when at least one job is pending.
    Prints ``false`` and exits with code 1 when nothing is pending. This lets a
    crontab skip the dispatch entirely when there is no work, for example:

        dandicompute jobs pending --silent && dandicompute jobs dispatch ...
    """
    _configure_logging(silent=silent)
    pending = PipelineQueue.has_pending_jobs()
    if not silent:
        _styled_echo(text="true" if pending else "false", color="green" if pending else "yellow")
    context.exit(0 if pending else 1)


# dandicompute jobs email RECORD [OPTIONS]
@_jobs_group.command(name="email")
@click.argument("record_path", metavar="RECORD", type=click.Path(exists=True, dir_okay=False, path_type=pathlib.Path))
@click.option(
    "--table",
    "table_paths",
    help="A jobs.tsv table to read the jobs from. Give it once for the queue and once for its archive.",
    required=True,
    multiple=True,
    type=click.Path(exists=True, dir_okay=False, path_type=pathlib.Path),
)
@click.option("--link", help="URL of the pull request that adds the record.", required=True)
@click.option("--ids", "ids_link", help="URL of the page that shows the job IDs.", required=True)
@click.option("--description", help="Description of that pull request.", default="", show_default=False)
@click.option(
    "--output",
    "output_path",
    help="Also append the subject and body to this GitHub Actions output file.",
    type=click.Path(dir_okay=False, path_type=pathlib.Path),
    default=None,
)
@click.option(
    "--summary",
    "summary_path",
    help="Also append the job IDs, in Markdown, to this GitHub Actions summary file.",
    type=click.Path(dir_okay=False, path_type=pathlib.Path),
    default=None,
)
def _jobs_email_command(
    record_path: pathlib.Path,
    table_paths: tuple[pathlib.Path, ...],
    link: str,
    ids_link: str,
    description: str = "",
    output_path: pathlib.Path | None = None,
    summary_path: pathlib.Path | None = None,
) -> None:
    """Compose the email announcing the assessment RECORD, with what ran in the days it covers."""
    entries = [entry for table_path in table_paths for entry in PipelineQueue.from_tsv(table_path)]
    email = compose_assessment_email(
        record=record_path.read_text(encoding="utf-8"),
        entries=entries,
        link=link,
        ids_link=ids_link,
        description=description,
    )
    click.echo(f"Subject: {email.subject}\n\n{email.body}", nl=False)
    if output_path is not None:
        delimiter = f"BODY_{secrets.token_hex(8)}"
        with output_path.open(mode="a", encoding="utf-8") as stream:
            stream.write(f"subject={email.subject}\nbody<<{delimiter}\n{email.body}{delimiter}\n")
    if summary_path is not None:
        with summary_path.open(mode="a", encoding="utf-8") as stream:
            stream.write(email.job_ids)


# dandicompute jobs dispatch [OPTIONS]
@_jobs_group.command(name="dispatch")
@_base_option
@click.option(
    "--pipeline",
    "only_pipeline",
    help="Dispatch only this pipeline instead of every configured one.",
    required=False,
    type=str,
    default=None,
)
@click.option(
    "--max",
    "max_concurrent",
    help="Override how many capsules the dispatched pipeline may run at once. Applies to each of its "
    "dispatchers, the pipeline's own and any dedicated to a parameter set. Requires --pipeline.",
    required=False,
    type=click.IntRange(min=1),
    default=None,
)
@click.option(
    "--silent",
    help="Suppress informational log output.",
    required=False,
    is_flag=True,
    default=False,
)
@click.option(
    "--test",
    "test",
    help="Preserve temporary processing directories instead of cleaning them up.",
    required=False,
    is_flag=True,
    default=False,
)
@click.option(
    "--jitter",
    "jitter_seconds",
    help="Maximum seconds of random sleep applied before processing to spread concurrent invocations.",
    required=False,
    type=click.FloatRange(min=0),
    default=30.0,
    show_default=True,
)
def _jobs_dispatch_command(
    base_directory: pathlib.Path = _DEFAULT_BASE_DIRECTORY,
    only_pipeline: str | None = None,
    max_concurrent: int | None = None,
    silent: bool = False,
    test: bool = False,
    jitter_seconds: float = 30.0,
) -> None:
    """Hand every pending job capsule to its SLURM array dispatcher."""
    # The concurrency limit is a per-pipeline setting, so an override that silently applied to
    # every pipeline at once would not mean the same thing as the setting it overrides.
    if max_concurrent is not None and only_pipeline is None:
        raise click.UsageError("--max overrides one pipeline's concurrency limit, so it requires --pipeline.")

    _configure_logging(silent=silent)
    _require_dandi_api_key()
    _require_dandi_devel()

    results = PipelineQueue.dispatch_jobs(
        base_directory=base_directory,
        only_pipeline=only_pipeline,
        max_concurrent=max_concurrent,
        jitter_seconds=jitter_seconds,
        test=test,
    )
    if silent:
        return

    if not results:
        _styled_echo(text="\nNo pipelines are configured for dispatch.", color="yellow")
        return
    for result in results.values():
        color = "green" if result.status == "dispatched" else "yellow"
        _styled_echo(text="\n" + "\n".join(result.summary_lines()), color=color)


# dandicompute issues
@_dandicompute_group.group(name="issues")
def _issues_group() -> None:
    """Scan logs and write per-capsule and aggregate issue reports."""
    pass


# dandicompute issues dump [OPTIONS]
@_issues_group.command(name="dump")
@click.option(
    "--dandiset-id",
    "dandiset_id",
    help="Dandiset ID the issue dump JSON is written into.",
    required=False,
    type=str,
    default=_JOB_CAPSULES_DANDISET_ID,
    show_default=True,
)
@_base_option
@click.option(
    "--test",
    "test",
    help="Preserve the temporary working tree used to write the issue dump JSON instead of cleaning it up.",
    required=False,
    is_flag=True,
    default=False,
)
@click.option(
    "--silent",
    help="Suppress informational log output.",
    required=False,
    is_flag=True,
    default=False,
)
def _issues_dump_command(
    dandiset_id: str = _JOB_CAPSULES_DANDISET_ID,
    base_directory: pathlib.Path = _DEFAULT_BASE_DIRECTORY,
    test: bool = False,
    silent: bool = False,
) -> None:
    """Scan nextflow and slurm logs and write per-capsule issue records."""
    _configure_logging(silent=silent)

    PipelineQueue.dump_issues(
        dandiset_id=dandiset_id,
        base_directory=base_directory,
        test=test,
    )
    if not silent:
        _styled_echo(text=f"\nWrote derivatives/issues_dump.json to Dandiset {dandiset_id}.", color="green")


# dandicompute issues summarize [OPTIONS]
@_issues_group.command(name="summarize")
@click.option(
    "--dandiset-id",
    "dandiset_id",
    help="Dandiset ID the issue summary JSON (and its issue dump) is written into.",
    required=False,
    type=str,
    default=_JOB_CAPSULES_DANDISET_ID,
    show_default=True,
)
@_base_option
@click.option(
    "--test",
    "test",
    help="Preserve the temporary working tree used to write the issue summary JSON instead of cleaning it up.",
    required=False,
    is_flag=True,
    default=False,
)
@click.option(
    "--silent",
    help="Suppress informational log output.",
    required=False,
    is_flag=True,
    default=False,
)
def _issues_summarize_command(
    dandiset_id: str = _JOB_CAPSULES_DANDISET_ID,
    base_directory: pathlib.Path = _DEFAULT_BASE_DIRECTORY,
    test: bool = False,
    silent: bool = False,
) -> None:
    """Summarize discovered issue lines by descending occurrence count."""
    _configure_logging(silent=silent)

    PipelineQueue.summarize_issues(
        dandiset_id=dandiset_id,
        base_directory=base_directory,
        test=test,
    )
    if not silent:
        _styled_echo(text=f"\nWrote derivatives/issues_summary.json to Dandiset {dandiset_id}.", color="green")


@beartype.beartype
def _bare_job_id(job_id: str, /) -> str:
    """Drop the ``job-`` prefix, which ``archive add --job`` leaves off."""
    bare_job_id = job_id.removeprefix("job-")
    return bare_job_id


@beartype.beartype
def _parse_bare_job_ids(job_ids: str, /) -> list[str]:
    """
    Split the comma-separated bare job IDs of ``archive add --job`` and give each its ``job-`` prefix.

    Blank entries are ignored. An entry carrying the ``job-`` prefix, or not of the form
    ``YYMMDDhhhhhh`` with an optional ``-N`` counter, is rejected with every offender named.
    """
    entries = [entry.strip() for entry in job_ids.split(",") if entry.strip()]
    if not entries:
        message = "provide at least one job ID, e.g. '260916a1b2c3' or '260916a1b2c3,260917d4e5f6-2'."
        raise click.BadParameter(message, param_hint="'--job'")
    prefixed = [entry for entry in entries if entry.startswith("job-")]
    malformed = [entry for entry in entries if not entry.startswith("job-") and not _BARE_JOB_ID_RE.fullmatch(entry)]
    problems = []
    if prefixed:
        problems.append(
            f"drop the 'job-' prefix from {', '.join(prefixed)} (e.g. '{prefixed[0].removeprefix('job-')}')"
        )
    if malformed:
        problems.append(
            f"{', '.join(malformed)} not of the form 12 lowercase hex characters with an optional '-N' "
            "(e.g. '260916a1b2c3' or '260916a1b2c3-2')"
        )
    if problems:
        message = "; ".join(problems) + "."
        raise click.BadParameter(message, param_hint="'--job'")
    parsed = list(dict.fromkeys(f"job-{entry}" for entry in entries))
    return parsed


# dandicompute archive
@_dandicompute_group.group(name="archive")
def _archive_group() -> None:
    """Move, copy, prune or delete capsules of the failed runs archive (001873)."""
    pass


# dandicompute archive add [OPTIONS]
@_archive_group.command(name="add")
@click.option(
    "--job",
    "job_ids",
    help="Archive the capsules with these job IDs, separated by commas, without the 'job-' prefix "
    "(e.g. '260916a1b2c3' or '260916a1b2c3,260917d4e5f6-2').",
    required=True,
    type=str,
)
@click.option(
    "--dandiset-id",
    "dandiset_id",
    help="Dandiset ID capsules are archived from.",
    required=False,
    type=str,
    default=_JOB_CAPSULES_DANDISET_ID,
    show_default=True,
)
@click.option(
    "--archive-dandiset-id",
    "archive_dandiset_id",
    help="Dandiset ID capsules are archived to.",
    required=False,
    type=str,
    default=_FAILED_RUNS_ARCHIVE_DANDISET_ID,
    show_default=True,
)
@_base_option
@click.option(
    "--test",
    "test",
    help="Preserve the temporary working tree instead of cleaning it up.",
    required=False,
    is_flag=True,
    default=False,
)
@click.option(
    "--silent",
    help="Suppress informational log output.",
    required=False,
    is_flag=True,
    default=False,
)
def _archive_add_command(
    job_ids: str,
    dandiset_id: str,
    archive_dandiset_id: str,
    base_directory: pathlib.Path = _DEFAULT_BASE_DIRECTORY,
    test: bool = False,
    silent: bool = False,
) -> None:
    """
    Archive the capsules of the given --job IDs.

    A --job ID missing from --dandiset-id but already in --archive-dandiset-id is reported and skipped,
    so a retry list can be reused after a partial success. An ID found in neither is rejected before
    anything moves.
    """
    requested_job_ids = _parse_bare_job_ids(job_ids)

    _configure_logging(silent=silent)
    _require_dandi_api_key()
    _require_dandi_devel()

    state = PipelineQueue.from_dandi(dandiset_id=dandiset_id)
    known_job_ids = {entry.job.job_id for entry in state}
    missing_job_ids = [job_id for job_id in requested_job_ids if job_id not in known_job_ids]
    already_archived_job_ids: list[str] = []
    if missing_job_ids:
        # Only pay for building the archive's state when some IDs are not in the source Dandiset.
        archived_job_ids = {entry.job.job_id for entry in PipelineQueue.from_dandi(dandiset_id=archive_dandiset_id)}
        unknown_job_ids = [job_id for job_id in missing_job_ids if job_id not in archived_job_ids]
        if unknown_job_ids:
            message = (
                f"no job capsule in Dandiset {dandiset_id} or {archive_dandiset_id} "
                f"has the job ID(s) {', '.join(_bare_job_id(job_id) for job_id in unknown_job_ids)}."
            )
            raise click.BadParameter(message, param_hint="'--job'")
        already_archived_job_ids = missing_job_ids
    job_ids_to_move = [job_id for job_id in requested_job_ids if job_id in known_job_ids]

    archived: list[str] = []
    failures: dict[str, str] = {}
    if job_ids_to_move != []:
        try:
            archived = state.archive_capsules(
                job_ids=job_ids_to_move,
                dandiset_id=dandiset_id,
                archive_dandiset_id=archive_dandiset_id,
                base_directory=base_directory,
                test=test,
            )
        except CapsuleArchiveError as error:
            archived = error.archived
            failures = error.failures

    if not silent:
        if already_archived_job_ids:
            _styled_echo(
                text=f"\nSkipped {len(already_archived_job_ids)} job capsule(s) already archived "
                f"in Dandiset {archive_dandiset_id}:",
                color="yellow",
            )
            for job_id in already_archived_job_ids:
                _styled_echo(text=f"  {_bare_job_id(job_id)}", color="yellow")
        if archived:
            _styled_echo(text=f"\nArchived {len(archived)} job capsule(s):", color="green")
            for capsule_path in archived:
                _styled_echo(text=f"  {capsule_path}", color="green")
        elif not failures and not already_archived_job_ids:
            _styled_echo(text="\nNo job capsules to archive.", color="yellow")

    if failures:
        lines = [f"\nFailed to archive {len(failures)} job capsule(s). Their sources were left in place:"]
        for capsule_path, error_message in failures.items():
            lines.append(f"  {capsule_path}")
            lines.extend(f"    {line}" for line in error_message.splitlines())
        failed_job_ids = ",".join(_bare_job_id(capsule_path.rsplit("/", maxsplit=1)[-1]) for capsule_path in failures)
        retry_command = f"dandicompute archive add --job {failed_job_ids}"
        if dandiset_id != _JOB_CAPSULES_DANDISET_ID:
            retry_command += f" --dandiset-id {dandiset_id}"
        if archive_dandiset_id != _FAILED_RUNS_ARCHIVE_DANDISET_ID:
            retry_command += f" --archive-dandiset-id {archive_dandiset_id}"
        lines.append(f"Once the cause is fixed, retry them with `{retry_command}`. A half-moved capsule is completed.")
        click.secho("\n".join(lines), fg="red", err=True)
        raise SystemExit(1)


_workers_option = click.option(
    "--workers",
    "workers",
    help="How many capsules are handled at once.",
    required=False,
    type=click.IntRange(min=1),
    default=4,
    show_default=True,
)


# dandicompute archive copy [OPTIONS]
@_archive_group.command(name="copy")
@click.option(
    "--job",
    "job_ids",
    help="Copy the capsules with these job IDs, separated by commas, without the 'job-' prefix "
    "(e.g. '260916a1b2c3' or '260916a1b2c3,260917d4e5f6-2').",
    required=True,
    type=str,
)
@click.option(
    "--dandiset-id",
    "dandiset_id",
    help="Dandiset ID capsules are copied from. It is never modified.",
    required=False,
    type=str,
    default=_JOB_CAPSULES_DANDISET_ID,
    show_default=True,
)
@click.option(
    "--archive-dandiset-id",
    "archive_dandiset_id",
    help="Dandiset ID capsules are copied to.",
    required=False,
    type=str,
    default=_FAILED_RUNS_ARCHIVE_DANDISET_ID,
    show_default=True,
)
@_workers_option
@click.option(
    "--base",
    "base_directory",
    help="Path to the structured base directory. Zarr assets are staged in its processing/ directory. "
    f"Defaults to {_DEFAULT_BASE_DIRECTORY} when it exists, and otherwise to the system's temporary directory.",
    required=False,
    type=click.Path(exists=True, file_okay=False, path_type=pathlib.Path),
    default=None,
)
@click.option(
    "--test",
    "test",
    help="Preserve the temporary tree used to copy Zarr assets instead of cleaning it up.",
    required=False,
    is_flag=True,
    default=False,
)
@click.option(
    "--silent",
    help="Suppress informational log output.",
    required=False,
    is_flag=True,
    default=False,
)
def _archive_copy_command(
    job_ids: str,
    dandiset_id: str,
    archive_dandiset_id: str,
    workers: int = 4,
    base_directory: pathlib.Path | None = None,
    test: bool = False,
    silent: bool = False,
) -> None:
    """
    Copy the --job capsules into the archive, leaving the source untouched.

    Blob assets are copied on the server, reusing the same blob. Zarr assets are downloaded
    and uploaded again. An asset already in the archive with the same content is skipped, and
    one at the same path with different content is reported as a conflict and left alone.
    Running it again is safe. Remove the copied capsules from --dandiset-id with `archive prune`.
    """
    requested_job_ids = _parse_bare_job_ids(job_ids)
    if dandiset_id == archive_dandiset_id:
        raise click.UsageError("--dandiset-id and --archive-dandiset-id must differ.")

    _configure_logging(silent=silent)
    _require_dandi_api_key()
    _require_dandi_devel()

    if base_directory is None and _DEFAULT_BASE_DIRECTORY.is_dir():
        base_directory = _DEFAULT_BASE_DIRECTORY
    reports = copy_job_capsules(
        job_ids=requested_job_ids,
        source_dandiset_id=dandiset_id,
        target_dandiset_id=archive_dandiset_id,
        workers=workers,
        base_directory=base_directory,
        test=test,
    )
    for report in reports:
        _echo_copy_report(report)

    failed = [report for report in reports if report.failed]
    summary = f"\nCopied {len(reports) - len(failed)} of {len(reports)} capsule(s) into Dandiset {archive_dandiset_id}."
    _styled_echo(text=summary, color="red" if failed else "green")
    if failed:
        failed_job_ids = ",".join(_bare_job_id(report.job_id) for report in failed)
        click.secho(
            f"Once the cause is fixed, retry with `dandicompute archive copy --job {failed_job_ids}`.",
            fg="red",
            err=True,
        )
        raise SystemExit(1)


@beartype.beartype
def _echo_copy_report(report: CapsuleCopyReport, /) -> None:
    """Print one capsule's copy outcome."""
    color = "red" if report.failed else "green"
    _styled_echo(text=f"\n{_bare_job_id(report.job_id)}: {report.capsule_path or '(not found)'}", color=color)
    _styled_echo(
        text=f"  copied {len(report.copied)}, skipped {len(report.skipped)}, "
        f"conflicts {len(report.conflicts)}, errors {len(report.errors)}",
        color=color,
    )
    for path, reason in report.conflicts.items():
        _styled_echo(text=f"  conflict {path}: {reason}", color="red")
    for path, reason in report.errors.items():
        _styled_echo(text=f"  error {path}: {reason}", color="red")


# dandicompute archive prune [OPTIONS]
@_archive_group.command(name="prune")
@click.option(
    "--job",
    "job_ids",
    help="Prune the capsules with these job IDs, separated by commas, without the 'job-' prefix "
    "(e.g. '260916a1b2c3' or '260916a1b2c3,260917d4e5f6-2').",
    required=True,
    type=str,
)
@click.option(
    "--dry-run",
    "dry_run",
    help="Report what would be deleted, and why each capsule passes or fails, without deleting anything.",
    required=False,
    is_flag=True,
    default=False,
)
@click.option(
    "--dandiset-id",
    "dandiset_id",
    help="Dandiset ID capsules are deleted from.",
    required=False,
    type=str,
    default=_JOB_CAPSULES_DANDISET_ID,
    show_default=True,
)
@click.option(
    "--archive-dandiset-id",
    "archive_dandiset_id",
    help="Dandiset ID that must already hold each capsule's content. It is never modified.",
    required=False,
    type=str,
    default=_FAILED_RUNS_ARCHIVE_DANDISET_ID,
    show_default=True,
)
@_workers_option
@click.option(
    "--silent",
    help="Suppress informational log output.",
    required=False,
    is_flag=True,
    default=False,
)
def _archive_prune_command(
    job_ids: str,
    dry_run: bool,
    dandiset_id: str,
    archive_dandiset_id: str,
    workers: int = 4,
    silent: bool = False,
) -> None:
    """
    Delete the --job capsules from --dandiset-id once the archive holds them.

    Both Dandisets are read from the live API right before deleting. Every asset of a capsule
    must be in --archive-dandiset-id at the same path with identical content (the same blob,
    the same digest, or the same checksum of a fully uploaded Zarr). If any asset fails,
    nothing of that capsule is deleted. Only the asset IDs that were checked are deleted.
    """
    requested_job_ids = _parse_bare_job_ids(job_ids)
    if dandiset_id.strip() == archive_dandiset_id.strip():
        raise click.UsageError("--dandiset-id and --archive-dandiset-id must differ.")

    _configure_logging(silent=silent)
    if not dry_run:
        _require_dandi_api_key()

    reports = prune_job_capsules(
        job_ids=requested_job_ids,
        source_dandiset_id=dandiset_id,
        target_dandiset_id=archive_dandiset_id,
        dry_run=dry_run,
        workers=workers,
    )
    for report in reports:
        _echo_prune_report(report)

    failed = [report for report in reports if report.failed]
    verb = "would pass" if dry_run else "were pruned from"
    summary = f"\n{len(reports) - len(failed)} of {len(reports)} capsule(s) {verb} Dandiset {dandiset_id}."
    _styled_echo(text=summary, color="red" if failed else "green")
    if failed:
        raise SystemExit(1)


@beartype.beartype
def _echo_prune_report(report: CapsulePruneReport, /) -> None:
    """Print one capsule's prune outcome, with the reason for every asset that failed the check."""
    color = "red" if report.failed else ("yellow" if report.dry_run else "green")
    _styled_echo(text=f"\n{_bare_job_id(report.job_id)}: {report.capsule_path or '(not found)'}", color=color)
    if report.error is not None:
        _styled_echo(text=f"  FAIL, nothing deleted: {report.error}", color="red")
        return
    if report.note is not None:
        _styled_echo(text=f"  nothing to delete: {report.note}", color=color)
        return
    if report.failures:
        _styled_echo(
            text=f"  FAIL, nothing deleted: {len(report.failures)} of "
            f"{len(report.failures) + len(report.verified)} asset(s) are not confirmed in the archive",
            color="red",
        )
        for path, reason in report.failures.items():
            _styled_echo(text=f"    {path}: {reason}", color="red")
        return
    if report.dry_run:
        _styled_echo(text=f"  PASS, would delete {len(report.verified)} verified asset(s):", color=color)
        for path, asset_id in report.verified.items():
            _styled_echo(text=f"    {path} ({asset_id})", color=color)
        return
    _styled_echo(text=f"  deleted {len(report.deleted)} verified asset(s)", color=color)
    if report.not_deleted:
        _styled_echo(
            text=f"  {len(report.not_deleted)} asset(s) changed after the check and were left in place:", color="red"
        )
        for path in report.not_deleted:
            _styled_echo(text=f"    {path}", color="red")


# dandicompute archive delete [OPTIONS]
@_archive_group.command(name="delete")
@click.option(
    "--job",
    "job_ids",
    help="Delete the capsules with these job IDs, separated by commas, with or without the 'job-' prefix "
    "(e.g. '260916a1b2c3' or '260916a1b2c3,260917d4e5f6-2'). Every one must be pending unless --force is given. "
    "Mutually exclusive with --version.",
    required=False,
    type=str,
    default=None,
)
@click.option(
    "--version",
    "version",
    help="Delete every capsule recorded with this pipeline version (e.g. 'v1.4.0'). "
    "A version without build metadata also selects its builds, such as 'v1.4.0+b268fd2'. Requires --pipeline.",
    required=False,
    type=str,
    default=None,
)
@click.option(
    "--pipeline",
    "pipeline",
    help="The pipeline whose capsules of --version are deleted (e.g. 'lfp' or 'aind+ephys'). Required with --version.",
    required=False,
    type=str,
    default=None,
)
@click.option(
    "--force",
    "allow_any_status",
    help="Delete the capsules of --job whatever their status, including those holding logs or outputs.",
    required=False,
    is_flag=True,
    default=False,
)
@click.option(
    "--preview",
    "dry_run",
    help="List the capsules that would be deleted, with the provenance of each, without deleting them.",
    required=False,
    is_flag=True,
    default=False,
)
@click.option(
    "--silent",
    help="Suppress informational log output.",
    required=False,
    is_flag=True,
    default=False,
)
def _archive_delete_command(
    job_ids: str | None,
    version: str | None,
    pipeline: str | None,
    allow_any_status: bool = False,
    dry_run: bool = False,
    silent: bool = False,
) -> None:
    """
    Delete capsules from the failed runs archive (001873).

    Select capsules by ID with --job, or every capsule of one pipeline version with --version and
    --pipeline together. --preview lists the selection with each capsule's provenance instead.

    If any --job capsule is not pending, nothing is deleted unless --force is given.
    """
    selects_jobs = job_ids is not None and version is None and pipeline is None
    selects_a_pipeline_version = job_ids is None and version is not None and pipeline is not None
    if not (selects_jobs or selects_a_pipeline_version):
        message = "Provide either --job JOB_IDS, or both --version VERSION and --pipeline NAME."
        raise click.UsageError(message)
    if selects_a_pipeline_version and allow_any_status:
        message = "--force only applies to --job. --version already selects every status."
        raise click.UsageError(message)
    requested_job_ids = None if job_ids is None else [entry for entry in job_ids.split(",") if entry.strip()]

    _configure_logging(silent=silent)
    if not dry_run:
        _require_dandi_api_key()

    state = PipelineQueue.from_dandi(dandiset_id=_FAILED_RUNS_ARCHIVE_DANDISET_ID)
    try:
        deleted = state.delete_capsules(
            job_ids=requested_job_ids,
            version=version,
            pipeline=pipeline,
            allow_any_status=allow_any_status,
            dandiset_id=_FAILED_RUNS_ARCHIVE_DANDISET_ID,
            dry_run=dry_run,
        )
    except ValueError as exception:
        raise click.UsageError(str(exception)) from exception

    if silent:
        return
    if requested_job_ids is None:
        description = f"{pipeline} {version}"
    elif len(requested_job_ids) == 1:
        description = _normalize_job_id(requested_job_ids[0])
    else:
        description = "requested"
        found_job_ids = {entry.job.job_id for entry in deleted.values()}
        missing_job_ids = [
            job_id for job_id in dict.fromkeys(map(_normalize_job_id, requested_job_ids)) if job_id not in found_job_ids
        ]
        if deleted and missing_job_ids:
            _styled_echo(
                text=f"\nSkipped {len(missing_job_ids)} job ID(s) not in Dandiset "
                f"{_FAILED_RUNS_ARCHIVE_DANDISET_ID}: {', '.join(missing_job_ids)}",
                color="yellow",
            )
    if not deleted:
        _styled_echo(
            text=f"\nNo {description} job capsules in Dandiset {_FAILED_RUNS_ARCHIVE_DANDISET_ID}.", color="yellow"
        )
        return

    color = "yellow" if dry_run else "green"
    verb = "Would delete" if dry_run else "Deleted"
    _styled_echo(
        text=f"\n{verb} {len(deleted)} {description} job capsule(s) from Dandiset {_FAILED_RUNS_ARCHIVE_DANDISET_ID}:",
        color=color,
    )
    for capsule_path, entry in deleted.items():
        _styled_echo(text=f"  {capsule_path}", color=color)
        if dry_run:
            for line in _provenance_lines(entry):
                _styled_echo(text=f"    {line}", color=color)
    if not dry_run:
        _styled_echo(text="\nRun `dandicompute jobs refresh` to update the archive's jobs.tsv.", color="yellow")


@beartype.beartype
def _provenance_lines(entry: JobCapsule, /) -> list[str]:
    """Describe where a job capsule came from and how it was run, one ``field: value`` per line."""
    job = entry.job
    lines = [
        f"job_id: {job.job_id}",
        f"status: {entry.status}",
        f"asset: {job.dandiset_id}/{job.within_dandiset_path}",
        f"pipeline: {job.pipeline}",
        f"version: {job.version}",
        f"params: {job.params}",
        f"config: {job.config}",
        f"codebase: {job.codebase}",
    ]
    return lines
