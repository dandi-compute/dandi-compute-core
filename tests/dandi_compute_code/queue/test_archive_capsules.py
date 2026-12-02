import os
import pathlib
from unittest import mock

import pytest

from dandi_compute_code.dandiset import AssetMetadata, AssetsJsonldMetadata
from dandi_compute_code.dandiset._globals import _FAILED_RUNS_ARCHIVE_DANDISET_ID, _JOB_CAPSULES_DANDISET_ID
from dandi_compute_code.queue import CapsuleArchiveError, PipelineQueue

#: Two distinct example entries (by within_dandiset_path) per status in the committed example queue.
_STATUS_EXAMPLE_SELECTORS = {
    "failed": [
        {"within_dandiset_path": "sub-failed/ses-one"},
        {"within_dandiset_path": "sub-failed/ses-two"},
    ],
    "pending": [
        {"within_dandiset_path": "sub-pending"},
        {"within_dandiset_path": "sub-fresh"},
    ],
    "stalled": [
        {"within_dandiset_path": "sub-stalled/ses-one"},
        {"within_dandiset_path": "sub-stalled/ses-two"},
    ],
}

_DUMMY_ASSET_METADATA = AssetMetadata(path="", date_modified="2025-01-01T00:00:00", content_size=1, content_id="dummy")


def _metadata_with_capsules_at(*capsule_paths: str) -> AssetsJsonldMetadata:
    """Build assets metadata whose paths include a ``code/submit.sh`` asset under each capsule path."""
    path_to_asset_metadata = {f"{capsule_path}/code/submit.sh": _DUMMY_ASSET_METADATA for capsule_path in capsule_paths}
    return AssetsJsonldMetadata(content_id_to_asset={}, path_to_asset_metadata=path_to_asset_metadata)


@pytest.mark.ai_generated
def test_archive_capsules_raises_without_dandi_api_key(example_pipeline_queue: PipelineQueue) -> None:
    """archive_capsules raises RuntimeError when DANDI_API_KEY is not set."""
    with mock.patch.dict(os.environ, {}, clear=True):
        with pytest.raises(RuntimeError, match="DANDI_API_KEY"):
            example_pipeline_queue.archive_capsules(job_ids=["job-240101aa0003"])


@pytest.mark.ai_generated
@pytest.mark.parametrize("status", ["failed", "pending", "stalled"])
def test_archive_capsules_moves_every_named_entry(
    status: str, example_pipeline_queue: PipelineQueue, base_directory: pathlib.Path, dandi_api_key: None
) -> None:
    """archive_capsules calls move_job_capsule once per named entry, with its resolved capsule path."""
    entries = [example_pipeline_queue.entry_for(**selector) for selector in _STATUS_EXAMPLE_SELECTORS[status]]
    state = PipelineQueue(entries=entries)
    expected_paths = [entry.capsule_path() for entry in entries]
    metadata = _metadata_with_capsules_at(*expected_paths)

    with (
        mock.patch("dandi_compute_code.queue._pipeline_queue.move_job_capsule") as mock_move,
        mock.patch("dandi_compute_code.queue._pipeline_queue.load_assets_jsonld_metadata", return_value=metadata),
    ):
        archived = state.archive_capsules(
            job_ids=[entry.job.job_id for entry in entries], base_directory=base_directory
        )

    assert archived == expected_paths
    assert mock_move.call_count == len(expected_paths)
    for expected_path in expected_paths:
        mock_move.assert_any_call(
            capsule_path=expected_path,
            source_dandiset_id=_JOB_CAPSULES_DANDISET_ID,
            target_dandiset_id=_FAILED_RUNS_ARCHIVE_DANDISET_ID,
            base_directory=base_directory,
            test=False,
        )


@pytest.mark.ai_generated
def test_archive_capsules_forwards_dandiset_ids_base_directory_and_test_flag(
    example_pipeline_queue: PipelineQueue, base_directory: pathlib.Path, dandi_api_key: None
) -> None:
    """archive_capsules forwards custom Dandiset IDs, base_directory and test through to the move."""
    single_entry = example_pipeline_queue.entry_for(**_STATUS_EXAMPLE_SELECTORS["failed"][0])
    expected_path = single_entry.capsule_path()
    metadata = _metadata_with_capsules_at(expected_path)

    with (
        mock.patch("dandi_compute_code.queue._pipeline_queue.move_job_capsule") as mock_move,
        mock.patch(
            "dandi_compute_code.queue._pipeline_queue.load_assets_jsonld_metadata", return_value=metadata
        ) as mock_load_metadata,
    ):
        PipelineQueue(entries=[single_entry]).archive_capsules(
            job_ids=[single_entry.job.job_id],
            dandiset_id="000123",
            archive_dandiset_id="000456",
            base_directory=base_directory,
            test=True,
        )

    mock_load_metadata.assert_called_once_with(dandiset_id="000123")
    mock_move.assert_called_once_with(
        capsule_path=expected_path,
        source_dandiset_id="000123",
        target_dandiset_id="000456",
        base_directory=base_directory,
        test=True,
    )


@pytest.mark.ai_generated
def test_archive_capsules_moves_entries_named_by_job_ids(
    example_pipeline_queue: PipelineQueue, base_directory: pathlib.Path, dandi_api_key: None
) -> None:
    """archive_capsules moves each given job ID's entry once, in order, with or without the job- prefix."""
    job_ids = ["job-240101aa000a", "240101aa0002", " 240101aa000a "]
    expected_entries = [
        next(entry for entry in example_pipeline_queue if entry.job.job_id == job_id)
        for job_id in ("job-240101aa000a", "job-240101aa0002")
    ]
    expected_paths = [entry.capsule_path() for entry in expected_entries]
    metadata = _metadata_with_capsules_at(*expected_paths)

    with (
        mock.patch("dandi_compute_code.queue._pipeline_queue.move_job_capsule") as mock_move,
        mock.patch("dandi_compute_code.queue._pipeline_queue.load_assets_jsonld_metadata", return_value=metadata),
    ):
        archived = example_pipeline_queue.archive_capsules(job_ids=job_ids, base_directory=base_directory)

    assert [entry.status for entry in expected_entries] == ["stalled", "successful"]
    assert archived == expected_paths
    assert [call.kwargs["capsule_path"] for call in mock_move.call_args_list] == expected_paths


@pytest.mark.ai_generated
def test_archive_capsules_rejects_unknown_job_ids_before_moving(
    example_pipeline_queue: PipelineQueue, dandi_api_key: None
) -> None:
    """archive_capsules names every job ID missing from the queue and moves nothing, not even the known ones."""
    with (
        mock.patch("dandi_compute_code.queue._pipeline_queue.move_job_capsule") as mock_move,
        mock.patch("dandi_compute_code.queue._pipeline_queue.load_assets_jsonld_metadata") as mock_load_metadata,
    ):
        with pytest.raises(ValueError, match="job-999999ffffff, job-888888eeeeee"):
            example_pipeline_queue.archive_capsules(
                job_ids=["job-240101aa0003", "job-999999ffffff", "job-888888eeeeee"]
            )

    mock_move.assert_not_called()
    mock_load_metadata.assert_not_called()


@pytest.mark.ai_generated
@pytest.mark.parametrize(
    ("job_ids", "expected_message"),
    [
        pytest.param([], "at least one job", id="empty"),
        pytest.param(["job-240101aa0003", "  "], "none of them blank", id="blank"),
    ],
)
def test_archive_capsules_rejects_empty_or_blank_job_ids(
    job_ids: list[str], expected_message: str, example_pipeline_queue: PipelineQueue, dandi_api_key: None
) -> None:
    """archive_capsules refuses an empty job ID list or one holding a blank ID."""
    with mock.patch("dandi_compute_code.queue._pipeline_queue.move_job_capsule") as mock_move:
        with pytest.raises(ValueError, match=expected_message):
            example_pipeline_queue.archive_capsules(job_ids=job_ids)

    mock_move.assert_not_called()


@pytest.mark.ai_generated
def test_archive_capsules_continues_past_a_failed_move(
    example_pipeline_queue: PipelineQueue, base_directory: pathlib.Path, dandi_api_key: None
) -> None:
    """A capsule that fails to move is reported at the end, after every other capsule has still been moved."""
    entries = [example_pipeline_queue.entry_for(**selector) for selector in _STATUS_EXAMPLE_SELECTORS["failed"]]
    entries += [example_pipeline_queue.entry_for(**selector) for selector in _STATUS_EXAMPLE_SELECTORS["stalled"]]
    capsule_paths = [entry.capsule_path() for entry in entries]
    failing_path = capsule_paths[1]
    metadata = _metadata_with_capsules_at(*capsule_paths)

    def _move(*, capsule_path: str, **kwargs: object) -> None:
        if capsule_path == failing_path:
            message = "dandi upload failed"
            raise RuntimeError(message)

    with (
        mock.patch("dandi_compute_code.queue._pipeline_queue.move_job_capsule", side_effect=_move) as mock_move,
        mock.patch("dandi_compute_code.queue._pipeline_queue.load_assets_jsonld_metadata", return_value=metadata),
    ):
        with pytest.raises(CapsuleArchiveError) as exception_info:
            PipelineQueue(entries=entries).archive_capsules(
                job_ids=[entry.job.job_id for entry in entries], base_directory=base_directory
            )

    assert [call.kwargs["capsule_path"] for call in mock_move.call_args_list] == capsule_paths
    assert exception_info.value.archived == [capsule_paths[0], *capsule_paths[2:]]
    assert exception_info.value.failures == {failing_path: "dandi upload failed"}
    assert failing_path in str(exception_info.value)


@pytest.mark.ai_generated
def test_archive_capsules_moves_the_rest_after_a_failure_among_job_ids(
    example_pipeline_queue: PipelineQueue, base_directory: pathlib.Path, dandi_api_key: None
) -> None:
    """A failure in the middle of a --job list still leaves every later capsule tried and moved."""
    job_ids = ["job-240101aa000a", "job-240101aa0002"]
    entries = [next(entry for entry in example_pipeline_queue if entry.job.job_id == job_id) for job_id in job_ids]
    capsule_paths = [entry.capsule_path() for entry in entries]
    metadata = _metadata_with_capsules_at(*capsule_paths)

    with (
        mock.patch(
            "dandi_compute_code.queue._pipeline_queue.move_job_capsule",
            side_effect=[RuntimeError("dandi upload failed"), None],
        ) as mock_move,
        mock.patch("dandi_compute_code.queue._pipeline_queue.load_assets_jsonld_metadata", return_value=metadata),
    ):
        with pytest.raises(CapsuleArchiveError) as exception_info:
            example_pipeline_queue.archive_capsules(job_ids=job_ids, base_directory=base_directory)

    assert mock_move.call_count == 2
    assert exception_info.value.archived == [capsule_paths[1]]
    assert list(exception_info.value.failures) == [capsule_paths[0]]
