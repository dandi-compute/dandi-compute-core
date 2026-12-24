import logging
import os
from unittest import mock

import pytest
from testing_utilities import InMemoryArchive, job_capsule_files

from dandi_compute_code.queue import PipelineQueue

_JOB_CAPSULES_DANDISET_ID = "001697"


def _archive(files: dict[str, str], *, undeletable_paths: tuple[str, ...] = ()) -> InMemoryArchive:
    return InMemoryArchive(dandiset_id=_JOB_CAPSULES_DANDISET_ID, paths=files, undeletable_paths=undeletable_paths)


@pytest.mark.ai_generated
def test_clean_unsubmitted_capsules_raises_without_dandi_api_key() -> None:
    """clean_unsubmitted_capsules raises RuntimeError when DANDI_API_KEY is not set."""
    with mock.patch.dict(os.environ, {}, clear=True):
        with pytest.raises(RuntimeError, match="DANDI_API_KEY"):
            PipelineQueue(entries=[]).clean_unsubmitted_capsules()


@pytest.mark.ai_generated
def test_clean_unsubmitted_capsules_removes_queued_capsules(
    example_pipeline_queue: PipelineQueue, dandi_api_key: None
) -> None:
    """clean_unsubmitted_capsules deletes the assets of capsules that are queued (code, no logs, no output) by ID."""
    queued_entry = example_pipeline_queue.entry_for(within_dandiset_path="sub-pending")
    queued_path = queued_entry.capsule_path()
    archive = _archive(job_capsule_files(entry=queued_entry) | {f"{queued_path}/dataset_description.json": "{}\n"})
    expected_deletions = [archive.asset_ids_under(queued_path)]

    removed = example_pipeline_queue.clean_unsubmitted_capsules(client=archive)

    assert removed == [queued_path]
    assert archive.deletions == expected_deletions
    assert archive.asset_ids == {}


@pytest.mark.ai_generated
def test_clean_unsubmitted_capsules_creates_a_client_when_none_is_given(
    example_pipeline_queue: PipelineQueue, dandi_api_key: None
) -> None:
    """Without *client*, the capsules are read from and deleted on the DANDI Archive."""
    queued_entry = example_pipeline_queue.entry_for(within_dandiset_path="sub-pending")
    archive = _archive(job_capsule_files(entry=queued_entry))

    with mock.patch("dandi_compute_code.queue._pipeline_queue.DandiArchiveClient", return_value=archive) as mock_client:
        removed = example_pipeline_queue.clean_unsubmitted_capsules()

    assert removed == [queued_entry.capsule_path()]
    assert archive.asset_ids == {}
    mock_client.assert_called_once_with()


@pytest.mark.ai_generated
@pytest.mark.parametrize("within_dandiset_path", ["sub-successful", "sub-failed/ses-one", "sub-stalled/ses-one"])
def test_clean_unsubmitted_capsules_skips_entries_that_are_not_pending(
    example_pipeline_queue: PipelineQueue, dandi_api_key: None, within_dandiset_path: str
) -> None:
    """A capsule the queue records with another status is left on the archive, whatever it holds there."""
    archive = _archive(
        job_capsule_files(entry=example_pipeline_queue.entry_for(within_dandiset_path=within_dandiset_path))
    )

    removed = example_pipeline_queue.clean_unsubmitted_capsules(client=archive)

    assert removed == []
    assert archive.deletions == []


@pytest.mark.ai_generated
@pytest.mark.parametrize(
    "capsule_kwargs",
    [
        pytest.param({"submitted": True}, id="submitted-marker"),
        pytest.param({"with_logs": True}, id="logs"),
        pytest.param({"with_output": True}, id="output"),
    ],
)
def test_clean_unsubmitted_capsules_keeps_a_capsule_claimed_after_the_queue_was_read(
    example_pipeline_queue: PipelineQueue,
    dandi_api_key: None,
    caplog: pytest.LogCaptureFixture,
    capsule_kwargs: dict[str, bool],
) -> None:
    """A capsule the queue still calls pending is logged and kept when the live archive shows it was claimed."""
    claimed_entry = example_pipeline_queue.entry_for(within_dandiset_path="sub-pending")
    queued_entry = example_pipeline_queue.entry_for(within_dandiset_path="sub-fresh")
    archive = _archive(job_capsule_files(entry=claimed_entry, **capsule_kwargs) | job_capsule_files(entry=queued_entry))
    expected_deletions = [archive.asset_ids_under(queued_entry.capsule_path())]
    claimed_asset_ids = archive.asset_ids_under(claimed_entry.capsule_path())

    with caplog.at_level(logging.INFO):
        removed = example_pipeline_queue.clean_unsubmitted_capsules(client=archive)

    assert claimed_entry.status == "pending"
    assert removed == [queued_entry.capsule_path()]
    assert archive.deletions == expected_deletions
    assert archive.asset_ids_under(claimed_entry.capsule_path()) == claimed_asset_ids
    assert f"Keeping {claimed_entry.capsule_path()}" in caplog.text


@pytest.mark.ai_generated
def test_clean_unsubmitted_capsules_ignores_dataset_description_in_logs(
    example_pipeline_queue: PipelineQueue, dandi_api_key: None
) -> None:
    """A logs/ directory holding only dataset_description.json does not protect a queued capsule."""
    queued_entry = example_pipeline_queue.entry_for(within_dandiset_path="sub-pending")
    queued_path = queued_entry.capsule_path()
    archive = _archive(job_capsule_files(entry=queued_entry) | {f"{queued_path}/logs/dataset_description.json": "{}\n"})

    removed = example_pipeline_queue.clean_unsubmitted_capsules(client=archive)

    assert removed == [queued_path]
    assert archive.asset_ids == {}


@pytest.mark.ai_generated
def test_clean_unsubmitted_capsules_returns_empty_list_when_nothing_is_on_the_archive(
    example_pipeline_queue: PipelineQueue, dandi_api_key: None
) -> None:
    """clean_unsubmitted_capsules returns an empty list when no capsule has any remote assets."""
    archive = _archive({})

    removed = example_pipeline_queue.clean_unsubmitted_capsules(client=archive)

    assert removed == []
    assert archive.deletions == []


@pytest.mark.ai_generated
def test_clean_unsubmitted_capsules_leaves_a_sibling_capsule_with_output(
    example_pipeline_queue: PipelineQueue, dandi_api_key: None
) -> None:
    """Only the queued capsule is deleted when a sibling under the same pipeline has output."""
    queued_entry = example_pipeline_queue.entry_for(within_dandiset_path="sub-two/ses-capsules", config="cfgtwoa")
    remaining_entry = example_pipeline_queue.entry_for(within_dandiset_path="sub-two/ses-capsules", config="cfgtwob")
    remaining_files = job_capsule_files(entry=remaining_entry, with_output=True)
    archive = _archive(job_capsule_files(entry=queued_entry) | remaining_files)

    removed = example_pipeline_queue.clean_unsubmitted_capsules(client=archive)

    assert removed == [queued_entry.capsule_path()]
    assert set(archive.asset_ids) == set(remaining_files)


@pytest.mark.ai_generated
def test_clean_unsubmitted_capsules_raises_and_names_what_was_not_deleted(
    example_pipeline_queue: PipelineQueue, dandi_api_key: None
) -> None:
    """A capsule the archive deleted only in part is an error naming the capsule and the paths that are left."""
    queued_entry = example_pipeline_queue.entry_for(within_dandiset_path="sub-pending")
    queued_path = queued_entry.capsule_path()
    remaining_path = f"{queued_path}/dataset_description.json"
    archive = _archive(
        job_capsule_files(entry=queued_entry) | {remaining_path: "{}\n"}, undeletable_paths=(remaining_path,)
    )

    with pytest.raises(RuntimeError, match="were not deleted") as error:
        example_pipeline_queue.clean_unsubmitted_capsules(client=archive)

    assert f"1 of 2 asset(s) of {queued_path} " in str(error.value)
    assert remaining_path in str(error.value)
    assert "submit.sh" not in str(error.value)
    assert set(archive.asset_ids) == {remaining_path}


@pytest.mark.ai_generated
def test_clean_unsubmitted_capsules_removes_entry_via_fallback_capsule_resolution(
    example_pipeline_queue: PipelineQueue, dandi_api_key: None
) -> None:
    """clean_unsubmitted_capsules deletes a queued entry whose within_dandiset_path differs from its remote path."""
    # The "sourcedata" entry's remote capsule lives under sub-mouse01, so it must be
    # located via fallback resolution rather than the recorded within_dandiset_path.
    capsule_path = "derivatives/dandisets-001/dandiset-001849/sub-mouse01/pipeline-aind+ephys/job-240101aa0009"
    archive = _archive({f"{capsule_path}/code/submit.sh": "#!/bin/bash\necho hello\n"})
    expected_deletions = [archive.asset_ids_under(capsule_path)]

    removed = example_pipeline_queue.clean_unsubmitted_capsules(client=archive)

    assert removed == [capsule_path]
    assert archive.deletions == expected_deletions
