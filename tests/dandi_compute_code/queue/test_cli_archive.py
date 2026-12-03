"""Unit tests for the ``dandicompute archive add --job`` CLI."""

import os
import pathlib
from collections.abc import Callable
from unittest import mock

import pytest
from click.testing import CliRunner

from dandi_compute_code._cli import _dandicompute_group
from dandi_compute_code.dandiset._globals import _FAILED_RUNS_ARCHIVE_DANDISET_ID, _JOB_CAPSULES_DANDISET_ID
from dandi_compute_code.queue import CapsuleArchiveError, PipelineQueue

_GROUP = "dandi_compute_code._cli._dandicompute_group"
_MOVABLE_JOB_ID = "job-240101aa0003"
_ARCHIVED_JOB_ID = "job-240101aa000a"
_MOVABLE_BARE_JOB_ID = _MOVABLE_JOB_ID.removeprefix("job-")
_ARCHIVED_BARE_JOB_ID = _ARCHIVED_JOB_ID.removeprefix("job-")


def _states_by_dandiset_id(*, source: PipelineQueue, archive: PipelineQueue) -> Callable[..., PipelineQueue]:
    """A stand-in for ``PipelineQueue.from_dandi`` returning *source* or *archive* by Dandiset ID."""

    def from_dandi(*, dandiset_id: str) -> PipelineQueue:
        return {_JOB_CAPSULES_DANDISET_ID: source, _FAILED_RUNS_ARCHIVE_DANDISET_ID: archive}[dandiset_id]

    return from_dandi


@pytest.mark.ai_generated
def test_cli_archive_forwards_custom_dandiset_ids(
    example_pipeline_queue: PipelineQueue, base_directory: pathlib.Path
) -> None:
    """dandicompute archive add forwards --dandiset-id, --archive-dandiset-id, --base and --test."""
    runner = CliRunner()

    with (
        mock.patch.dict(os.environ, {"DANDI_API_KEY": "test-key", "DANDI_DEVEL": "1"}),
        mock.patch(f"{_GROUP}.PipelineQueue.from_dandi", return_value=example_pipeline_queue) as mock_from_dandi,
        mock.patch.object(PipelineQueue, "archive_capsules", return_value=["derivatives/a"]) as mock_archive,
    ):
        result = runner.invoke(
            _dandicompute_group,
            [
                "archive",
                "add",
                "--job",
                _MOVABLE_BARE_JOB_ID,
                "--dandiset-id",
                "000123",
                "--archive-dandiset-id",
                "000456",
                "--base",
                str(base_directory),
                "--test",
            ],
        )

    assert result.exit_code == 0, result.output
    mock_from_dandi.assert_called_once_with(dandiset_id="000123")
    mock_archive.assert_called_once_with(
        job_ids=[_MOVABLE_JOB_ID],
        dandiset_id="000123",
        archive_dandiset_id="000456",
        base_directory=base_directory,
        test=True,
    )


@pytest.mark.ai_generated
@pytest.mark.parametrize(
    ("arguments", "expected_message"),
    [
        pytest.param([], "Missing option '--job'", id="no_job"),
        pytest.param(["--status", "failed"], "No such option '--status'", id="status_removed"),
        pytest.param(["--pipeline", "lfp"], "No such option '--pipeline'", id="pipeline_removed"),
        pytest.param(["--job", " , ,"], "provide at least one job ID", id="blank_job_ids"),
        pytest.param(
            ["--job", "240101aa0003,job-240101aa000a"],
            "drop the 'job-' prefix from job-240101aa000a (e.g. '240101aa000a')",
            id="prefixed",
        ),
        pytest.param(
            ["--job", "240101aa0003,240101aa00,240101AA0003,240101aa0003-x"],
            "240101aa00, 240101AA0003, 240101aa0003-x not of the form 12 lowercase hex characters",
            id="malformed",
        ),
        pytest.param(["--job", "`240101aa0003`"], "`240101aa0003` not of the form", id="backticks"),
    ],
)
def test_cli_archive_rejects_invalid_job_ids(
    arguments: list[str], expected_message: str, base_directory: pathlib.Path
) -> None:
    """dandicompute archive add needs --job with bare job IDs and names each bad entry before loading the queue."""
    runner = CliRunner()

    with (
        mock.patch.dict(os.environ, {"DANDI_API_KEY": "test-key", "DANDI_DEVEL": "1"}),
        mock.patch(f"{_GROUP}.PipelineQueue.from_dandi") as mock_from_dandi,
    ):
        result = runner.invoke(_dandicompute_group, ["archive", "add", *arguments, "--base", str(base_directory)])

    assert result.exit_code == 2
    assert expected_message in " ".join(result.output.split())
    mock_from_dandi.assert_not_called()


@pytest.mark.ai_generated
@pytest.mark.parametrize(
    ("job_argument", "expected_job_ids"),
    [
        pytest.param("240101aa0003", ["job-240101aa0003"], id="one"),
        pytest.param("240101aa0003,240101aa000a", ["job-240101aa0003", "job-240101aa000a"], id="several"),
        pytest.param(" 240101aa0003 , 240101aa000a, ", ["job-240101aa0003", "job-240101aa000a"], id="spaced"),
        pytest.param("240101aa0003,240101aa0003", ["job-240101aa0003"], id="duplicated"),
    ],
)
def test_cli_archive_forwards_job_ids(
    job_argument: str,
    expected_job_ids: list[str],
    example_pipeline_queue: PipelineQueue,
    base_directory: pathlib.Path,
) -> None:
    """dandicompute archive add --job splits its comma-separated job IDs and archives exactly those capsules."""
    runner = CliRunner()

    with (
        mock.patch.dict(os.environ, {"DANDI_API_KEY": "test-key", "DANDI_DEVEL": "1"}),
        mock.patch(f"{_GROUP}.PipelineQueue.from_dandi", return_value=example_pipeline_queue) as mock_from_dandi,
        mock.patch.object(
            PipelineQueue, "archive_capsules", return_value=["derivatives/a", "derivatives/b"]
        ) as mock_archive,
    ):
        result = runner.invoke(
            _dandicompute_group, ["archive", "add", "--job", job_argument, "--base", str(base_directory)]
        )

    assert result.exit_code == 0, result.output
    assert "Archived 2 job capsule(s)" in result.output
    mock_from_dandi.assert_called_once_with(dandiset_id=_JOB_CAPSULES_DANDISET_ID)
    mock_archive.assert_called_once_with(
        job_ids=expected_job_ids,
        dandiset_id=_JOB_CAPSULES_DANDISET_ID,
        archive_dandiset_id=_FAILED_RUNS_ARCHIVE_DANDISET_ID,
        base_directory=base_directory,
        test=False,
    )


@pytest.mark.ai_generated
def test_cli_archive_rejects_unknown_job_ids(
    example_pipeline_queue: PipelineQueue, base_directory: pathlib.Path
) -> None:
    """dandicompute archive add --job names every job ID in neither Dandiset and archives nothing."""
    runner = CliRunner()

    with (
        mock.patch.dict(os.environ, {"DANDI_API_KEY": "test-key", "DANDI_DEVEL": "1"}),
        mock.patch(
            f"{_GROUP}.PipelineQueue.from_dandi",
            side_effect=_states_by_dandiset_id(source=example_pipeline_queue, archive=PipelineQueue(entries=[])),
        ) as mock_from_dandi,
        mock.patch.object(PipelineQueue, "archive_capsules") as mock_archive,
    ):
        result = runner.invoke(
            _dandicompute_group,
            [
                "archive",
                "add",
                "--job",
                "240101aa0003,999999ffffff,888888eeeeee",
                "--base",
                str(base_directory),
            ],
        )

    assert result.exit_code != 0
    assert "999999ffffff, 888888eeeeee" in result.output
    assert "240101aa0003" not in result.output
    assert f"Dandiset {_JOB_CAPSULES_DANDISET_ID} or {_FAILED_RUNS_ARCHIVE_DANDISET_ID}" in result.output
    assert mock_from_dandi.call_args_list == [
        mock.call(dandiset_id=_JOB_CAPSULES_DANDISET_ID),
        mock.call(dandiset_id=_FAILED_RUNS_ARCHIVE_DANDISET_ID),
    ]
    mock_archive.assert_not_called()


@pytest.mark.ai_generated
def test_cli_archive_rejects_unknown_job_ids_even_when_others_are_already_archived(
    example_pipeline_queue: PipelineQueue, base_directory: pathlib.Path
) -> None:
    """An ID in neither Dandiset rejects the whole call up front, even alongside IDs that are already archived."""
    runner = CliRunner()
    source = PipelineQueue(entries=[entry for entry in example_pipeline_queue if entry.job.job_id != _ARCHIVED_JOB_ID])
    archive = PipelineQueue(entries=[entry for entry in example_pipeline_queue if entry.job.job_id == _ARCHIVED_JOB_ID])

    with (
        mock.patch.dict(os.environ, {"DANDI_API_KEY": "test-key", "DANDI_DEVEL": "1"}),
        mock.patch(
            f"{_GROUP}.PipelineQueue.from_dandi", side_effect=_states_by_dandiset_id(source=source, archive=archive)
        ),
        mock.patch.object(PipelineQueue, "archive_capsules") as mock_archive,
    ):
        result = runner.invoke(
            _dandicompute_group,
            [
                "archive",
                "add",
                "--job",
                f"{_MOVABLE_BARE_JOB_ID},{_ARCHIVED_BARE_JOB_ID},999999ffffff",
                "--base",
                str(base_directory),
            ],
        )

    assert result.exit_code != 0
    assert "999999ffffff" in result.output
    mock_archive.assert_not_called()


@pytest.mark.ai_generated
@pytest.mark.parametrize(
    ("job_argument", "expected_moved_job_ids", "expected_archived_message"),
    [
        pytest.param(
            f"{_MOVABLE_BARE_JOB_ID},{_ARCHIVED_BARE_JOB_ID}",
            [_MOVABLE_JOB_ID],
            "Archived 1 job capsule(s)",
            id="some_already_archived",
        ),
        pytest.param(_ARCHIVED_BARE_JOB_ID, None, None, id="all_already_archived"),
    ],
)
def test_cli_archive_skips_already_archived_job_ids(
    job_argument: str,
    expected_moved_job_ids: list[str] | None,
    expected_archived_message: str | None,
    example_pipeline_queue: PipelineQueue,
    base_directory: pathlib.Path,
) -> None:
    """An ID absent from the source but present in the archive is reported as already archived and skipped."""
    runner = CliRunner()
    source = PipelineQueue(entries=[entry for entry in example_pipeline_queue if entry.job.job_id != _ARCHIVED_JOB_ID])
    archive = PipelineQueue(entries=[entry for entry in example_pipeline_queue if entry.job.job_id == _ARCHIVED_JOB_ID])

    with (
        mock.patch.dict(os.environ, {"DANDI_API_KEY": "test-key", "DANDI_DEVEL": "1"}),
        mock.patch(
            f"{_GROUP}.PipelineQueue.from_dandi", side_effect=_states_by_dandiset_id(source=source, archive=archive)
        ) as mock_from_dandi,
        mock.patch.object(
            PipelineQueue, "archive_capsules", return_value=[f"derivatives/{_MOVABLE_JOB_ID}"]
        ) as mock_archive,
    ):
        result = runner.invoke(
            _dandicompute_group, ["archive", "add", "--job", job_argument, "--base", str(base_directory)]
        )

    assert result.exit_code == 0, result.output
    assert f"Skipped 1 job capsule(s) already archived in Dandiset {_FAILED_RUNS_ARCHIVE_DANDISET_ID}" in result.output
    assert f"  {_ARCHIVED_BARE_JOB_ID}\n" in result.output
    assert "No job capsules to archive" not in result.output
    assert mock_from_dandi.call_args_list == [
        mock.call(dandiset_id=_JOB_CAPSULES_DANDISET_ID),
        mock.call(dandiset_id=_FAILED_RUNS_ARCHIVE_DANDISET_ID),
    ]
    if expected_moved_job_ids is None:
        mock_archive.assert_not_called()
    else:
        assert expected_archived_message in result.output
        assert mock_archive.call_args.kwargs["job_ids"] == expected_moved_job_ids


@pytest.mark.ai_generated
def test_cli_archive_moves_half_moved_capsule_normally(
    example_pipeline_queue: PipelineQueue, base_directory: pathlib.Path
) -> None:
    """An ID in both Dandisets is moved as usual, without reading the archive's state, which completes the move."""
    runner = CliRunner()

    with (
        mock.patch.dict(os.environ, {"DANDI_API_KEY": "test-key", "DANDI_DEVEL": "1"}),
        mock.patch(
            f"{_GROUP}.PipelineQueue.from_dandi",
            side_effect=_states_by_dandiset_id(source=example_pipeline_queue, archive=example_pipeline_queue),
        ) as mock_from_dandi,
        mock.patch.object(
            PipelineQueue, "archive_capsules", return_value=[f"derivatives/{_ARCHIVED_JOB_ID}"]
        ) as mock_archive,
    ):
        result = runner.invoke(
            _dandicompute_group, ["archive", "add", "--job", _ARCHIVED_BARE_JOB_ID, "--base", str(base_directory)]
        )

    assert result.exit_code == 0, result.output
    assert "already archived" not in result.output
    mock_from_dandi.assert_called_once_with(dandiset_id=_JOB_CAPSULES_DANDISET_ID)
    assert mock_archive.call_args.kwargs["job_ids"] == [_ARCHIVED_JOB_ID]


@pytest.mark.ai_generated
def test_cli_archive_retry_command_excludes_skipped_job_ids(
    example_pipeline_queue: PipelineQueue, base_directory: pathlib.Path
) -> None:
    """After a partial failure the retry command names only the failures, and the summary lists the skipped IDs."""
    runner = CliRunner()
    source = PipelineQueue(entries=[entry for entry in example_pipeline_queue if entry.job.job_id != _ARCHIVED_JOB_ID])
    archive = PipelineQueue(entries=[entry for entry in example_pipeline_queue if entry.job.job_id == _ARCHIVED_JOB_ID])
    error = CapsuleArchiveError(archived=[], failures={f"derivatives/{_MOVABLE_JOB_ID}": "dandi upload failed"})

    with (
        mock.patch.dict(os.environ, {"DANDI_API_KEY": "test-key", "DANDI_DEVEL": "1"}),
        mock.patch(
            f"{_GROUP}.PipelineQueue.from_dandi", side_effect=_states_by_dandiset_id(source=source, archive=archive)
        ),
        mock.patch.object(PipelineQueue, "archive_capsules", side_effect=error),
    ):
        result = runner.invoke(
            _dandicompute_group,
            [
                "archive",
                "add",
                "--job",
                f"{_MOVABLE_BARE_JOB_ID},{_ARCHIVED_BARE_JOB_ID}",
                "--base",
                str(base_directory),
            ],
        )

    assert result.exit_code == 1
    assert "Skipped 1 job capsule(s) already archived" in result.output
    assert f"dandicompute archive add --job {_MOVABLE_BARE_JOB_ID}`" in result.output


@pytest.mark.ai_generated
@pytest.mark.parametrize(
    ("environment", "expected_message"),
    [
        pytest.param({}, "DANDI_API_KEY", id="without_api_key"),
        pytest.param({"DANDI_API_KEY": "test-key"}, "DANDI_DEVEL", id="without_dandi_devel"),
    ],
)
def test_cli_archive_job_requires_credentials(
    environment: dict[str, str], expected_message: str, base_directory: pathlib.Path
) -> None:
    """dandicompute archive add --job errors before loading the queue when DANDI_API_KEY or DANDI_DEVEL is missing."""
    runner = CliRunner()

    with (
        mock.patch.dict(os.environ, environment, clear=True),
        mock.patch(f"{_GROUP}.PipelineQueue.from_dandi") as mock_from_dandi,
    ):
        result = runner.invoke(
            _dandicompute_group, ["archive", "add", "--job", "240101aa0003", "--base", str(base_directory)]
        )

    assert result.exit_code != 0
    assert expected_message in result.output
    mock_from_dandi.assert_not_called()


@pytest.mark.ai_generated
@pytest.mark.parametrize(
    ("archived", "expected_moved_message"),
    [
        pytest.param(["derivatives/moved/job-240101aa0001"], "Archived 1 job capsule(s)", id="some_moved"),
        pytest.param([], None, id="none_moved"),
    ],
)
def test_cli_archive_summarizes_moved_and_failed_capsules(
    archived: list[str],
    expected_moved_message: str | None,
    example_pipeline_queue: PipelineQueue,
    base_directory: pathlib.Path,
) -> None:
    """dandicompute archive add lists moved and failed capsules, with a retry command, and exits non-zero."""
    runner = CliRunner()
    failures = {
        "derivatives/failed/job-260624041e54-2": "dandi upload failed\n  block0.nwb  ERROR",
        "derivatives/failed/job-260625aabbcc": "dandi download failed",
    }

    with (
        mock.patch.dict(os.environ, {"DANDI_API_KEY": "test-key", "DANDI_DEVEL": "1"}),
        mock.patch(f"{_GROUP}.PipelineQueue.from_dandi", return_value=example_pipeline_queue),
        mock.patch.object(
            PipelineQueue,
            "archive_capsules",
            side_effect=CapsuleArchiveError(archived=archived, failures=failures),
        ),
    ):
        result = runner.invoke(
            _dandicompute_group,
            ["archive", "add", "--job", "240101aa0001,240101aa0003", "--base", str(base_directory)],
        )

    assert result.exit_code == 1
    if expected_moved_message is not None:
        assert expected_moved_message in result.output
        assert archived[0] in result.output
    assert "No job capsules to archive" not in result.output
    assert "Failed to archive 2 job capsule(s)" in result.output
    assert "block0.nwb  ERROR" in result.output
    assert "dandicompute archive add --job 260624041e54-2,260625aabbcc`" in result.output
