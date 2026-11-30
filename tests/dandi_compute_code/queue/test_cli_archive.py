"""Unit tests for the ``dandicompute archive add`` CLI options ``--status``, ``--pipeline`` and ``--job``."""

import os
import pathlib
from unittest import mock

import pytest
from click.testing import CliRunner

from dandi_compute_code._cli import _dandicompute_group
from dandi_compute_code.dandiset._globals import _FAILED_RUNS_ARCHIVE_DANDISET_ID, _JOB_CAPSULES_DANDISET_ID
from dandi_compute_code.queue import CapsuleArchiveError, PipelineQueue

_GROUP = "dandi_compute_code._cli._dandicompute_group"


@pytest.mark.ai_generated
@pytest.mark.parametrize("status", ["failed", "pending", "stalled"])
def test_cli_archive_capsules_fails_without_api_key(status: str, base_directory: pathlib.Path) -> None:
    """CLI errors immediately when DANDI_API_KEY is missing."""
    runner = CliRunner()
    env_without_key = {key: value for key, value in os.environ.items() if key != "DANDI_API_KEY"}

    with mock.patch.dict(os.environ, env_without_key, clear=True):
        result = runner.invoke(
            _dandicompute_group, ["archive", "add", "--status", status, "--base", str(base_directory)]
        )

    assert result.exit_code != 0
    assert "DANDI_API_KEY" in result.output


@pytest.mark.ai_generated
def test_cli_archive_capsules_rejects_unknown_status() -> None:
    """CLI rejects a --status value other than 'failed'/'pending'/'stalled' before touching the queue."""
    runner = CliRunner()

    with mock.patch.dict(os.environ, {"DANDI_API_KEY": "test-key"}):
        result = runner.invoke(_dandicompute_group, ["archive", "add", "--status", "successful"])

    assert result.exit_code != 0
    assert "Invalid value for '--status'" in result.output


@pytest.mark.ai_generated
def test_cli_archive_capsules_fails_without_dandi_devel(base_directory: pathlib.Path) -> None:
    """CLI errors when DANDI_DEVEL is missing, since archive_capsules relies on `dandi upload`'s devel-only flags."""
    runner = CliRunner()

    with mock.patch.dict(os.environ, {"DANDI_API_KEY": "test-key"}, clear=True):
        result = runner.invoke(
            _dandicompute_group, ["archive", "add", "--status", "failed", "--base", str(base_directory)]
        )

    assert result.exit_code != 0
    assert "DANDI_DEVEL" in result.output


@pytest.mark.ai_generated
@pytest.mark.parametrize("status", ["failed", "pending", "stalled"])
def test_cli_archive_capsules_invokes_archive_capsules_with_defaults(status: str, base_directory: pathlib.Path) -> None:
    """dandicompute archive add --status calls PipelineQueue.archive_capsules with the default Dandiset IDs."""
    runner = CliRunner()

    with (
        mock.patch.dict(os.environ, {"DANDI_API_KEY": "test-key", "DANDI_DEVEL": "1"}),
        mock.patch(f"{_GROUP}.PipelineQueue.from_dandi") as mock_from_dandi,
    ):
        mock_archive = mock_from_dandi.return_value.archive_capsules
        mock_archive.return_value = ["derivatives/example-capsule"]
        result = runner.invoke(
            _dandicompute_group, ["archive", "add", "--status", status, "--base", str(base_directory)]
        )

    assert result.exit_code == 0, result.output
    assert f"Archived 1 {status} job capsule(s)" in result.output
    assert "derivatives/example-capsule" in result.output
    mock_from_dandi.assert_called_once_with(dandiset_id=_JOB_CAPSULES_DANDISET_ID)
    mock_archive.assert_called_once_with(
        status=status,
        pipeline=None,
        job_ids=None,
        dandiset_id=_JOB_CAPSULES_DANDISET_ID,
        archive_dandiset_id=_FAILED_RUNS_ARCHIVE_DANDISET_ID,
        base_directory=base_directory,
        test=False,
    )


@pytest.mark.ai_generated
def test_cli_archive_capsules_forwards_custom_dandiset_ids(base_directory: pathlib.Path) -> None:
    """dandicompute archive add --status forwards --dandiset-id/--archive-dandiset-id and other options."""
    runner = CliRunner()

    with (
        mock.patch.dict(os.environ, {"DANDI_API_KEY": "test-key", "DANDI_DEVEL": "1"}),
        mock.patch(f"{_GROUP}.PipelineQueue.from_dandi") as mock_from_dandi,
    ):
        mock_archive = mock_from_dandi.return_value.archive_capsules
        mock_archive.return_value = ["derivatives/example-capsule"]
        result = runner.invoke(
            _dandicompute_group,
            [
                "archive",
                "add",
                "--status",
                "failed",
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
        status="failed",
        pipeline=None,
        job_ids=None,
        dandiset_id="000123",
        archive_dandiset_id="000456",
        base_directory=base_directory,
        test=True,
    )


@pytest.mark.ai_generated
@pytest.mark.parametrize("status", ["failed", "pending", "stalled"])
def test_cli_archive_capsules_reports_nothing_to_archive(status: str, base_directory: pathlib.Path) -> None:
    """dandicompute archive add --status reports when there are no matching capsules to archive."""
    runner = CliRunner()

    with (
        mock.patch.dict(os.environ, {"DANDI_API_KEY": "test-key", "DANDI_DEVEL": "1"}),
        mock.patch(f"{_GROUP}.PipelineQueue.from_dandi") as mock_from_dandi,
    ):
        mock_archive = mock_from_dandi.return_value.archive_capsules
        mock_archive.return_value = []
        result = runner.invoke(
            _dandicompute_group, ["archive", "add", "--status", status, "--base", str(base_directory)]
        )

    assert result.exit_code == 0, result.output
    assert f"No {status} job capsules to archive" in result.output
    mock_archive.assert_called_once_with(
        status=status,
        pipeline=None,
        job_ids=None,
        dandiset_id=_JOB_CAPSULES_DANDISET_ID,
        archive_dandiset_id=_FAILED_RUNS_ARCHIVE_DANDISET_ID,
        base_directory=base_directory,
        test=False,
    )


@pytest.mark.ai_generated
@pytest.mark.parametrize(
    ("extra_arguments", "expected_status", "expected_message"),
    [
        pytest.param([], None, "Archived 1 lfp job capsule(s)", id="pipeline_only"),
        pytest.param(
            ["--status", "failed"], "failed", "Archived 1 failed lfp job capsule(s)", id="pipeline_and_status"
        ),
    ],
)
def test_cli_archive_forwards_pipeline(
    extra_arguments: list[str], expected_status: str | None, expected_message: str, base_directory: pathlib.Path
) -> None:
    """dandicompute archive add --pipeline forwards the pipeline, alone or alongside --status."""
    runner = CliRunner()

    with (
        mock.patch.dict(os.environ, {"DANDI_API_KEY": "test-key", "DANDI_DEVEL": "1"}),
        mock.patch(f"{_GROUP}.PipelineQueue.from_dandi") as mock_from_dandi,
    ):
        mock_archive = mock_from_dandi.return_value.archive_capsules
        mock_archive.return_value = ["derivatives/example-capsule"]
        result = runner.invoke(
            _dandicompute_group,
            ["archive", "add", "--pipeline", "lfp", *extra_arguments, "--base", str(base_directory)],
        )

    assert result.exit_code == 0, result.output
    assert expected_message in result.output
    mock_archive.assert_called_once_with(
        status=expected_status,
        pipeline="lfp",
        job_ids=None,
        dandiset_id=_JOB_CAPSULES_DANDISET_ID,
        archive_dandiset_id=_FAILED_RUNS_ARCHIVE_DANDISET_ID,
        base_directory=base_directory,
        test=False,
    )


@pytest.mark.ai_generated
@pytest.mark.parametrize(
    "arguments",
    [
        pytest.param(["--pipeline", "lfp", "--job", "job-240101aa0003"], id="pipeline_with_job"),
        pytest.param(["--status", "failed", "--job", "job-240101aa0003"], id="status_with_job"),
        pytest.param(
            ["--pipeline", "lfp", "--status", "failed", "--job", "job-240101aa0003"],
            id="pipeline_and_status_with_job",
        ),
        pytest.param([], id="no_selection"),
        pytest.param(["--job", " , ,"], id="blank_job_ids"),
    ],
)
def test_cli_archive_rejects_invalid_selection(arguments: list[str], base_directory: pathlib.Path) -> None:
    """dandicompute archive add needs either job IDs or a status/pipeline filter, never both or neither."""
    runner = CliRunner()

    with (
        mock.patch.dict(os.environ, {"DANDI_API_KEY": "test-key", "DANDI_DEVEL": "1"}),
        mock.patch(f"{_GROUP}.PipelineQueue.from_dandi") as mock_from_dandi,
    ):
        result = runner.invoke(_dandicompute_group, ["archive", "add", *arguments, "--base", str(base_directory)])

    assert result.exit_code != 0
    assert "Provide either --job JOB_ID[,JOB_ID...]" in result.output
    mock_from_dandi.assert_not_called()


@pytest.mark.ai_generated
@pytest.mark.parametrize(
    ("job_argument", "expected_job_ids"),
    [
        pytest.param("job-240101aa0003", ["job-240101aa0003"], id="one"),
        pytest.param("job-240101aa0003,job-240101aa000a", ["job-240101aa0003", "job-240101aa000a"], id="several"),
        pytest.param(" job-240101aa0003 , job-240101aa000a, ", ["job-240101aa0003", "job-240101aa000a"], id="spaced"),
        pytest.param("240101aa0003, 240101aa000a", ["job-240101aa0003", "job-240101aa000a"], id="without_prefix"),
        pytest.param("240101aa0003,job-240101aa000a", ["job-240101aa0003", "job-240101aa000a"], id="mixed_prefix"),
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
        status=None,
        pipeline=None,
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
    """dandicompute archive add --job names every unknown job ID and archives nothing."""
    runner = CliRunner()

    with (
        mock.patch.dict(os.environ, {"DANDI_API_KEY": "test-key", "DANDI_DEVEL": "1"}),
        mock.patch(f"{_GROUP}.PipelineQueue.from_dandi", return_value=example_pipeline_queue),
        mock.patch.object(PipelineQueue, "archive_capsules") as mock_archive,
    ):
        result = runner.invoke(
            _dandicompute_group,
            [
                "archive",
                "add",
                "--job",
                "240101aa0003,999999ffffff,job-888888eeeeee",
                "--base",
                str(base_directory),
            ],
        )

    assert result.exit_code != 0
    assert "job-999999ffffff, job-888888eeeeee" in result.output
    assert "job-240101aa0003" not in result.output
    mock_archive.assert_not_called()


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
            _dandicompute_group, ["archive", "add", "--job", "job-240101aa0003", "--base", str(base_directory)]
        )

    assert result.exit_code != 0
    assert expected_message in result.output
    mock_from_dandi.assert_not_called()


@pytest.mark.ai_generated
@pytest.mark.parametrize(
    ("archived", "expected_moved_message"),
    [
        pytest.param(["derivatives/moved/job-240101aa0001"], "Archived 1 failed job capsule(s)", id="some_moved"),
        pytest.param([], None, id="none_moved"),
    ],
)
def test_cli_archive_summarizes_moved_and_failed_capsules(
    archived: list[str], expected_moved_message: str | None, base_directory: pathlib.Path
) -> None:
    """dandicompute archive add lists moved and failed capsules, with a retry command, and exits non-zero."""
    runner = CliRunner()
    failures = {
        "derivatives/failed/job-260624041e54-2": "dandi upload failed\n  block0.nwb  ERROR",
        "derivatives/failed/job-260625aabbcc": "dandi download failed",
    }

    with (
        mock.patch.dict(os.environ, {"DANDI_API_KEY": "test-key", "DANDI_DEVEL": "1"}),
        mock.patch(f"{_GROUP}.PipelineQueue.from_dandi") as mock_from_dandi,
    ):
        mock_from_dandi.return_value.archive_capsules.side_effect = CapsuleArchiveError(
            archived=archived, failures=failures
        )
        result = runner.invoke(
            _dandicompute_group, ["archive", "add", "--status", "failed", "--base", str(base_directory)]
        )

    assert result.exit_code == 1
    if expected_moved_message is not None:
        assert expected_moved_message in result.output
        assert archived[0] in result.output
    assert "No failed job capsules to archive" not in result.output
    assert "Failed to archive 2 failed job capsule(s)" in result.output
    assert "block0.nwb  ERROR" in result.output
    assert "dandicompute archive add --job job-260624041e54-2,job-260625aabbcc`" in result.output
