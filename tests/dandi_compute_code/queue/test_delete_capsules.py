import dataclasses
import os
from unittest import mock

import pytest
from testing_utilities import InMemoryArchive, job_capsule_files

from dandi_compute_code.queue import PipelineQueue

_FAILED_RUNS_ARCHIVE_DANDISET_ID = "001873"

_SOLE_AIND_PATH = "sub-sole/ses-capsule"  # recorded version v1.1.1+b268fd2
_SOURCEDATA_AIND_PATH = "sourcedata/sub-test+bids"  # recorded version v1.1.1+b268fd2+a66c8df


def _archive_of(
    queue: PipelineQueue,
    *within_dandiset_paths: str,
    with_logs: bool = True,
    undeletable_paths: tuple[str, ...] = (),
) -> InMemoryArchive:
    files: dict[str, str] = {}
    for within_dandiset_path in within_dandiset_paths:
        entry = queue.entry_for(within_dandiset_path=within_dandiset_path)
        files |= job_capsule_files(entry=entry, with_logs=with_logs)
    archive = InMemoryArchive(
        dandiset_id=_FAILED_RUNS_ARCHIVE_DANDISET_ID, paths=files, undeletable_paths=undeletable_paths
    )
    return archive


@pytest.mark.ai_generated
def test_delete_capsules_deletes_every_capsule_of_the_version_on_the_archive(
    example_pipeline_queue: PipelineQueue, dandi_api_key: None
) -> None:
    """Every capsule of the pipeline's version on the archive is deleted by asset ID, and the rest are left."""
    failed_path = example_pipeline_queue.entry_for(within_dandiset_path="sub-failed/ses-one").capsule_path()
    stalled_path = example_pipeline_queue.entry_for(within_dandiset_path="sub-stalled/ses-one").capsule_path()
    archive = _archive_of(example_pipeline_queue, "sub-failed/ses-one", "sub-stalled/ses-one", _SOLE_AIND_PATH)
    expected_deletions = [archive.asset_ids_under(failed_path), archive.asset_ids_under(stalled_path)]

    deleted = example_pipeline_queue.delete_capsules(version="v1.0", pipeline="test", client=archive)

    assert list(deleted) == [failed_path, stalled_path]
    assert [entry.job.job_id for entry in deleted.values()] == ["job-240101aa0003", "job-240101aa000a"]
    assert archive.deletions == expected_deletions


@pytest.mark.ai_generated
@pytest.mark.parametrize(
    ("version", "expected_within_dandiset_paths"),
    [
        pytest.param("v1.1.1", [_SOLE_AIND_PATH, _SOURCEDATA_AIND_PATH], id="release-selects-its-builds"),
        pytest.param("1.1.1", [_SOLE_AIND_PATH, _SOURCEDATA_AIND_PATH], id="without-leading-v"),
        pytest.param("v1.1.1+b268fd2", [_SOLE_AIND_PATH], id="exact-build"),
        pytest.param("v1.1.1+b268fd2+a66c8df", [_SOURCEDATA_AIND_PATH], id="exact-longer-build"),
        pytest.param("v1.1", [], id="no-prefix-match"),
    ],
)
def test_delete_capsules_matches_versions(
    example_pipeline_queue: PipelineQueue,
    dandi_api_key: None,
    version: str,
    expected_within_dandiset_paths: list[str],
) -> None:
    """A release matches itself and its builds, and a build matches only itself."""
    archive = _archive_of(example_pipeline_queue, _SOLE_AIND_PATH, _SOURCEDATA_AIND_PATH)

    deleted = example_pipeline_queue.delete_capsules(version=version, pipeline="aind+ephys", client=archive)

    expected = [
        example_pipeline_queue.entry_for(within_dandiset_path=path).capsule_path()
        for path in expected_within_dandiset_paths
    ]
    assert list(deleted) == expected


@pytest.mark.ai_generated
@pytest.mark.parametrize(
    ("pipeline", "expected_within_dandiset_paths"),
    [
        pytest.param("aind+ephys", [_SOLE_AIND_PATH, _SOURCEDATA_AIND_PATH], id="matching-pipeline"),
        pytest.param("lfp", [], id="other-pipeline"),
    ],
)
def test_delete_capsules_narrows_to_one_pipeline(
    example_pipeline_queue: PipelineQueue,
    dandi_api_key: None,
    pipeline: str,
    expected_within_dandiset_paths: list[str],
) -> None:
    """*pipeline* keeps only that pipeline's capsules of the version."""
    archive = _archive_of(example_pipeline_queue, _SOLE_AIND_PATH, _SOURCEDATA_AIND_PATH)
    expected = [
        example_pipeline_queue.entry_for(within_dandiset_path=path).capsule_path()
        for path in expected_within_dandiset_paths
    ]
    expected_deletions = [archive.asset_ids_under(path) for path in expected]

    deleted = example_pipeline_queue.delete_capsules(version="v1.1.1", pipeline=pipeline, client=archive)

    assert list(deleted) == expected
    assert archive.deletions == expected_deletions


@pytest.mark.ai_generated
def test_delete_capsules_dry_run_lists_without_deleting_or_an_api_key(example_pipeline_queue: PipelineQueue) -> None:
    """A dry run returns what would be deleted, deletes nothing and needs no DANDI_API_KEY."""
    sole_path = example_pipeline_queue.entry_for(within_dandiset_path=_SOLE_AIND_PATH).capsule_path()
    archive = _archive_of(example_pipeline_queue, _SOLE_AIND_PATH)

    with mock.patch.dict(os.environ, {}, clear=True):
        deleted = example_pipeline_queue.delete_capsules(
            version="v1.1.1+b268fd2", pipeline="aind+ephys", dry_run=True, client=archive
        )

    assert list(deleted) == [sole_path]
    assert deleted[sole_path].job.version == "v1.1.1+b268fd2"
    assert archive.deletions == []


@pytest.mark.ai_generated
def test_delete_capsules_creates_a_client_when_none_is_given(
    example_pipeline_queue: PipelineQueue, dandi_api_key: None
) -> None:
    """Without *client*, the capsules are read from and deleted on the DANDI Archive."""
    sole_path = example_pipeline_queue.entry_for(within_dandiset_path=_SOLE_AIND_PATH).capsule_path()
    archive = _archive_of(example_pipeline_queue, _SOLE_AIND_PATH)

    with mock.patch("dandi_compute_code.queue._pipeline_queue.DandiArchiveClient", return_value=archive) as mock_client:
        deleted = example_pipeline_queue.delete_capsules(version="v1.1.1+b268fd2", pipeline="aind+ephys")

    assert list(deleted) == [sole_path]
    assert archive.asset_ids == {}
    mock_client.assert_called_once_with()


@pytest.mark.ai_generated
def test_delete_capsules_raises_without_dandi_api_key() -> None:
    """delete_capsules raises RuntimeError when DANDI_API_KEY is not set and this is not a dry run."""
    with mock.patch.dict(os.environ, {}, clear=True):
        with pytest.raises(RuntimeError, match="DANDI_API_KEY"):
            PipelineQueue(entries=[]).delete_capsules(version="v1.0", pipeline="test")


@pytest.mark.ai_generated
def test_delete_capsules_needs_no_dandi_api_key_with_a_client(example_pipeline_queue: PipelineQueue) -> None:
    """A client that is passed in brings its own token, so DANDI_API_KEY is not asked for."""
    archive = _archive_of(example_pipeline_queue, _SOLE_AIND_PATH)

    with mock.patch.dict(os.environ, {}, clear=True):
        example_pipeline_queue.delete_capsules(version="v1.1.1+b268fd2", pipeline="aind+ephys", client=archive)

    assert archive.asset_ids == {}


@pytest.mark.ai_generated
@pytest.mark.parametrize("job_id", ["job-240101aa000c", "240101aa000c", " 240101aa000c "])
def test_delete_capsules_deletes_one_job_by_id(
    job_id: str, example_pipeline_queue: PipelineQueue, dandi_api_key: None
) -> None:
    """An entry of *job_ids*, with or without its ``job-`` prefix, selects exactly that capsule and no other."""
    sole_path = example_pipeline_queue.entry_for(within_dandiset_path=_SOLE_AIND_PATH).capsule_path()
    archive = _archive_of(example_pipeline_queue, _SOLE_AIND_PATH, _SOURCEDATA_AIND_PATH)
    expected_deletions = [archive.asset_ids_under(sole_path)]

    deleted = example_pipeline_queue.delete_capsules(job_ids=[job_id], allow_any_status=True, client=archive)

    assert list(deleted) == [sole_path]
    assert deleted[sole_path].job.job_id == "job-240101aa000c"
    assert archive.deletions == expected_deletions


@pytest.mark.ai_generated
def test_delete_capsules_with_an_unknown_job_id_deletes_nothing(
    example_pipeline_queue: PipelineQueue, dandi_api_key: None
) -> None:
    """A job ID the archive does not record selects nothing rather than erroring."""
    archive = _archive_of(example_pipeline_queue, _SOLE_AIND_PATH)

    deleted = example_pipeline_queue.delete_capsules(job_ids=["job-000000000000"], client=archive)

    assert deleted == {}
    assert archive.deletions == []


@pytest.mark.ai_generated
@pytest.mark.parametrize(
    ("kwargs", "match"),
    [
        pytest.param({}, "either `job_ids`, or `version` together with `pipeline`", id="nothing"),
        pytest.param({"version": "v1.0"}, "must be paired with `pipeline`", id="version-alone"),
        pytest.param(
            {"pipeline": "test"}, "either `job_ids`, or `version` together with `pipeline`", id="pipeline-alone"
        ),
        pytest.param(
            {"job_ids": ["job-240101aa000c"], "version": "v1.0", "pipeline": "test"},
            "either `job_ids`, or `version` together with `pipeline`",
            id="job-and-version",
        ),
        pytest.param(
            {"job_ids": ["job-240101aa000c"], "pipeline": "test"}, "only narrows `version`", id="job-and-pipeline"
        ),
    ],
)
def test_delete_capsules_requires_a_job_id_or_a_version_with_its_pipeline(
    kwargs: dict[str, str | list[str]], match: str, dandi_api_key: None
) -> None:
    """A version alone is refused so it cannot clobber every pipeline sharing it, and a job ID stands alone."""
    with pytest.raises(ValueError, match=match):
        PipelineQueue(entries=[]).delete_capsules(**kwargs)


@pytest.mark.ai_generated
@pytest.mark.parametrize(
    "kwargs",
    [
        pytest.param({"version": "", "pipeline": "test"}, id="empty-version"),
        pytest.param({"version": "   ", "pipeline": "test"}, id="spaces-version"),
        pytest.param({"version": "v", "pipeline": "test"}, id="bare-v"),
        pytest.param({"version": "v1.0", "pipeline": " "}, id="blank-pipeline"),
        pytest.param({"job_ids": [" "]}, id="blank-job-id"),
        pytest.param({"job_ids": []}, id="no-job-ids"),
    ],
)
def test_delete_capsules_rejects_a_blank_selection(kwargs: dict[str, str | list[str]], dandi_api_key: None) -> None:
    """A blank selector is refused rather than matching nothing or everything."""
    with pytest.raises(ValueError, match="must not be blank"):
        PipelineQueue(entries=[]).delete_capsules(**kwargs)


def _queue_with_statuses(queue: PipelineQueue, statuses: dict[str, str]) -> PipelineQueue:
    entries = [
        dataclasses.replace(queue.entry_for(within_dandiset_path=path), status=status)
        for path, status in statuses.items()
    ]
    return PipelineQueue(entries=entries)


@pytest.mark.ai_generated
def test_delete_capsules_deletes_every_pending_job_of_a_list(
    example_pipeline_queue: PipelineQueue, dandi_api_key: None
) -> None:
    """Each named pending capsule is deleted once, and an ID the archive does not hold is skipped."""
    queue = _queue_with_statuses(example_pipeline_queue, {_SOLE_AIND_PATH: "pending", _SOURCEDATA_AIND_PATH: "pending"})
    archive = _archive_of(queue, _SOLE_AIND_PATH, _SOURCEDATA_AIND_PATH, with_logs=False)
    job_ids = [entry.job.job_id for entry in queue]
    expected = [entry.capsule_path() for entry in queue]
    expected_deletions = [archive.asset_ids_under(path) for path in expected]

    deleted = queue.delete_capsules(job_ids=[*job_ids, job_ids[0], "job-000000000000"], client=archive)

    assert list(deleted) == expected
    assert archive.deletions == expected_deletions


@pytest.mark.ai_generated
@pytest.mark.parametrize("dry_run", [False, True])
@pytest.mark.parametrize("status", ["stalled", "failed", "successful", "unknown"])
def test_delete_capsules_deletes_nothing_when_a_job_is_not_pending(
    example_pipeline_queue: PipelineQueue, dandi_api_key: None, status: str, dry_run: bool
) -> None:
    """One capsule that is not pending refuses the whole list, naming it and its status."""
    queue = _queue_with_statuses(example_pipeline_queue, {_SOLE_AIND_PATH: "pending", _SOURCEDATA_AIND_PATH: status})
    archive = _archive_of(queue, _SOLE_AIND_PATH, _SOURCEDATA_AIND_PATH, with_logs=False)
    pending_job_id, refused_job_id = (entry.job.job_id for entry in queue)

    with pytest.raises(ValueError, match="not pending") as error:
        queue.delete_capsules(job_ids=[pending_job_id, refused_job_id], dry_run=dry_run, client=archive)

    assert f"{refused_job_id} ({status})" in str(error.value)
    assert pending_job_id not in str(error.value)
    assert archive.deletions == []


@pytest.mark.ai_generated
@pytest.mark.parametrize("dry_run", [False, True])
@pytest.mark.parametrize(
    ("capsule_kwargs", "live_status"),
    [
        pytest.param({"submitted": True}, "stalled", id="submitted-marker"),
        pytest.param({"with_logs": True}, "failed", id="logs"),
        pytest.param({"with_output": True}, "successful", id="output"),
    ],
)
def test_delete_capsules_deletes_nothing_when_a_job_was_claimed_after_the_queue_was_read(
    example_pipeline_queue: PipelineQueue,
    dandi_api_key: None,
    capsule_kwargs: dict[str, bool],
    live_status: str,
    dry_run: bool,
) -> None:
    """One capsule the live archive shows as claimed refuses the whole list, though the queue calls it pending."""
    queue = _queue_with_statuses(example_pipeline_queue, {_SOLE_AIND_PATH: "pending", _SOURCEDATA_AIND_PATH: "pending"})
    pending_entry, claimed_entry = queue
    files = job_capsule_files(entry=pending_entry) | job_capsule_files(entry=claimed_entry, **capsule_kwargs)
    archive = InMemoryArchive(dandiset_id=_FAILED_RUNS_ARCHIVE_DANDISET_ID, paths=files)

    with pytest.raises(ValueError, match="not pending on the live archive") as error:
        queue.delete_capsules(
            job_ids=[pending_entry.job.job_id, claimed_entry.job.job_id], dry_run=dry_run, client=archive
        )

    assert f"{claimed_entry.job.job_id} ({live_status})" in str(error.value)
    assert pending_entry.job.job_id not in str(error.value)
    assert archive.deletions == []


@pytest.mark.ai_generated
def test_delete_capsules_ignores_dataset_description_in_logs(
    example_pipeline_queue: PipelineQueue, dandi_api_key: None
) -> None:
    """A logs/ directory holding only dataset_description.json leaves a capsule pending."""
    entry = example_pipeline_queue.entry_for(within_dandiset_path=_SOLE_AIND_PATH)
    capsule_path = entry.capsule_path()
    files = job_capsule_files(entry=entry) | {f"{capsule_path}/logs/dataset_description.json": "{}\n"}
    archive = InMemoryArchive(dandiset_id=_FAILED_RUNS_ARCHIVE_DANDISET_ID, paths=files)

    deleted = example_pipeline_queue.delete_capsules(job_ids=[entry.job.job_id], client=archive)

    assert list(deleted) == [capsule_path]
    assert archive.asset_ids == {}


@pytest.mark.ai_generated
def test_delete_capsules_raises_and_names_what_was_not_deleted(
    example_pipeline_queue: PipelineQueue, dandi_api_key: None
) -> None:
    """A partial deletion is an error naming what is left, and stops before the next capsule."""
    paths = [
        example_pipeline_queue.entry_for(within_dandiset_path=path).capsule_path()
        for path in ("sub-successful", "sub-failed/ses-one", "sub-stalled/ses-one")
    ]
    deleted_path, partial_path, untouched_path = paths
    remaining_path = f"{partial_path}/logs/run.log"
    archive = _archive_of(
        example_pipeline_queue,
        "sub-successful",
        "sub-failed/ses-one",
        "sub-stalled/ses-one",
        undeletable_paths=(remaining_path,),
    )

    with pytest.raises(RuntimeError, match="were not deleted") as error:
        example_pipeline_queue.delete_capsules(version="v1.0", pipeline="test", client=archive)

    assert f"1 of 2 asset(s) of {partial_path} " in str(error.value)
    assert remaining_path in str(error.value)
    assert "submit.sh" not in str(error.value)
    assert archive.asset_ids_under(deleted_path) == []
    assert set(archive.asset_ids) == {
        remaining_path,
        f"{untouched_path}/code/submit.sh",
        f"{untouched_path}/logs/run.log",
    }
