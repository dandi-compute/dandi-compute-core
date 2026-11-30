import csv
import io
from unittest import mock

import pytest
from testing_utilities import job_capsule_files, serve_remote_dandiset

from dandi_compute_code.dandiset import AssetsJsonldMetadata
from dandi_compute_code.queue import PipelineQueue


def _refreshed_claims(files: dict[str, str]) -> dict[str, str]:
    """Refresh the jobs table over *files* and return each written row's claim, keyed by job ID."""
    empty_upstream_metadata = AssetsJsonldMetadata(content_id_to_asset={}, path_to_asset_metadata={})
    with (
        serve_remote_dandiset(files),
        mock.patch(
            "dandi_compute_code.queue._queue_utils._load_upstream_assets_jsonld_metadata",
            return_value=empty_upstream_metadata,
        ),
        mock.patch("dandi_compute_code.queue._pipeline_queue.write_dandiset_file") as mock_write_file,
    ):
        PipelineQueue.write_dandiset_jobs_table()

    jobs_tsv = next(
        call.kwargs["content"]
        for call in mock_write_file.call_args_list
        if call.kwargs["relative_path"] == "derivatives/jobs.tsv"
    )
    claims = {row["job_id"]: row["claim"] for row in csv.DictReader(io.StringIO(jobs_tsv), delimiter="\t")}
    return claims


@pytest.mark.ai_generated
@pytest.mark.parametrize(
    ("markers", "expected_claim"),
    [
        pytest.param({"submitted_date-2026+11+30_time-00+18+50": "31036014_1\n"}, "31036014_1", id="one-marker"),
        pytest.param(
            {
                "submitted_date-2026+11+29_time-13+02+29": "30967995_9\n",
                "submitted_date-2026+11+30_time-00+18+50": "31036014_1\n",
            },
            "31036014_1",
            id="newest-marker",
        ),
        pytest.param({"submitted_date-2026+11+30_time-00+18+50": "not a claim\n"}, "", id="malformed"),
        pytest.param({"submitted_date-2026+11+30_time-00+18+50": ""}, "", id="empty"),
    ],
)
def test_refresh_records_claim_of_stalled_capsule(
    example_pipeline_queue: PipelineQueue, markers: dict[str, str], expected_claim: str
) -> None:
    """The refreshed jobs.tsv records the claim ID in a stalled capsule's newest marker, if it holds one."""
    entry = example_pipeline_queue.entry_for(within_dandiset_path="sub-stalled/ses-one")
    files = {
        **job_capsule_files(entry=entry),
        **{f"{entry.capsule_path()}/code/{name}": content for name, content in markers.items()},
    }

    claims = _refreshed_claims(files)

    assert claims == {entry.job.job_id: expected_claim}


@pytest.mark.ai_generated
def test_refresh_leaves_claim_empty_unless_stalled(example_pipeline_queue: PipelineQueue) -> None:
    """Only a stalled capsule's claim is read, since only its task can still be in the queue."""
    failed_entry = example_pipeline_queue.entry_for(within_dandiset_path="sub-failed/ses-one")
    pending_entry = example_pipeline_queue.entry_for(within_dandiset_path="sub-pending")
    files = {
        **job_capsule_files(entry=failed_entry, with_logs=True),
        f"{failed_entry.capsule_path()}/code/submitted_date-2026+11+30_time-00+18+50": "31036014_1\n",
        **job_capsule_files(entry=pending_entry),
    }

    claims = _refreshed_claims(files)

    assert claims == {failed_entry.job.job_id: "", pending_entry.job.job_id: ""}
