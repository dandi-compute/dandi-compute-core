"""A capsule's status and failure step, as read from its Nextflow ``logs/trace.txt``."""

import pathlib
from unittest import mock

import pytest
from testing_utilities import job_capsule_files, serve_remote_dandiset

from dandi_compute_code.dandiset import AssetsJsonldMetadata
from dandi_compute_code.queue import JobCapsule, PipelineQueue

_HEADER = "task_id\thash\tnative_id\tname\tstatus\texit\tsubmit\tduration\trealtime"
_HEADER_WITH_ATTEMPT = "task_id\thash\tnative_id\tname\tattempt\tstatus\texit\tsubmit\tduration\trealtime"


def _trace(*rows: str, header: str = _HEADER) -> str:
    trace_text = "\n".join([header, *rows]) + "\n"
    return trace_text


#: An output that is neither a postprocessed Zarr nor a spike sorting NWB file.
_OTHER_OUTPUT_SUBPATHS = ("derivatives/visualization/psd.png",)


def _refreshed_entry(
    *, entry: JobCapsule, trace_text: str | None, subpaths: tuple[str, ...] = _OTHER_OUTPUT_SUBPATHS
) -> JobCapsule:
    """
    Rebuild the queue over *entry*'s capsule and return its entry.

    The capsule holds a log, *trace_text* as its trace, and a file at each of *subpaths*.
    """
    files = job_capsule_files(entry=entry, with_logs=True, submitted=True)
    for subpath in subpaths:
        files[f"{entry.capsule_path()}/{subpath}"] = ""
    if trace_text is not None:
        files[f"{entry.capsule_path()}/logs/trace.txt"] = trace_text
    empty_upstream_metadata = AssetsJsonldMetadata(content_id_to_asset={}, path_to_asset_metadata={})
    with (
        serve_remote_dandiset(files),
        mock.patch(
            "dandi_compute_code.queue._queue_utils._load_upstream_assets_jsonld_metadata",
            return_value=empty_upstream_metadata,
        ),
    ):
        pipeline_queue = PipelineQueue.from_dandi()
    (refreshed_entry,) = pipeline_queue.entries
    return refreshed_entry


@pytest.mark.ai_generated
@pytest.mark.parametrize(
    ("trace_text", "expected_status", "expected_failure_step"),
    [
        pytest.param(None, "successful", None, id="no-trace"),
        pytest.param(
            _trace(
                "1\taa/000001\t101\tjob_dispatch\tCOMPLETED\t0\t2026-07-16 10:00:00.000\t1m\t50s",
                "2\taa/000002\t102\tquality_control\tCACHED\t0\t2026-07-16 10:01:00.000\t1m\t50s",
            ),
            "successful",
            None,
            id="every-step-done",
        ),
        pytest.param(
            _trace(
                "1\taa/000001\t101\tjob_dispatch\tCOMPLETED\t0\t2026-07-16 10:00:00.000\t1m\t50s",
                "2\taa/000002\t102\tquality_control\tFAILED\t1\t2026-07-16 10:01:00.000\t1m\t50s",
            ),
            "failed",
            "quality_control",
            id="last-attempt-failed",
        ),
        pytest.param(
            _trace("1\taa/000001\t101\tnwb_units\tABORTED\t-\t2026-07-16 10:00:00.000\t1m\t-"),
            "failed",
            "nwb_units",
            id="aborted",
        ),
        pytest.param(
            _trace(
                "1\taa/000001\t101\tnwb_units\t1\tFAILED\t137\t2026-07-16 10:00:00.000\t1m\t50s",
                "2\taa/000002\t102\tnwb_units\t2\tCOMPLETED\t0\t2026-07-16 10:01:00.000\t1m\t50s",
                header=_HEADER_WITH_ATTEMPT,
            ),
            "successful",
            None,
            id="retried-by-attempt",
        ),
        pytest.param(
            _trace(
                "1\taa/000001\t101\tnwb_units\tFAILED\t137\t2026-07-16 10:00:00.000\t1m\t50s",
                "2\taa/000002\t102\tnwb_units\tCOMPLETED\t0\t2026-07-16 10:01:00.000\t1m\t50s",
            ),
            "successful",
            None,
            id="retried-after-it-ended",
        ),
        pytest.param(
            _trace(
                "1\taa/000001\t101\tspikesort\tFAILED\t1\t2026-07-16 10:00:00.000\t10m\t9m",
                "2\taa/000002\t102\tspikesort\tCOMPLETED\t0\t2026-07-16 10:00:00.000\t10m\t9m",
            ),
            "failed",
            "spikesort",
            id="parallel-instance-is-not-a-retry",
        ),
        pytest.param(
            _trace(
                "1\taa/000001\t101\tnwb_units\tFAILED\t1\t2026-07-16 10:00:00.000\t1m\t50s",
                "2\taa/000002\t102\tquality_control\tFAILED\t1\t2026-07-16 10:01:00.000\t1m\t50s",
            ),
            "failed",
            "nwb_units,quality_control",
            id="several-failed-steps",
        ),
    ],
)
def test_capsule_with_output_is_failed_when_a_steps_last_attempt_failed(
    example_pipeline_queue: PipelineQueue,
    trace_text: str | None,
    expected_status: str,
    expected_failure_step: str | None,
) -> None:
    """Output alone does not make a run successful, since a run whose last step failed may still upload some."""
    entry = example_pipeline_queue.entry_for(within_dandiset_path="sub-successful")

    refreshed_entry = _refreshed_entry(entry=entry, trace_text=trace_text)

    assert (refreshed_entry.status, refreshed_entry.failure_step) == (expected_status, expected_failure_step)


@pytest.mark.ai_generated
def test_failed_capsule_without_output_records_its_failure_step(example_pipeline_queue: PipelineQueue) -> None:
    """A run that uploaded only its logs is failed either way, and its trace still names the step that failed."""
    entry = example_pipeline_queue.entry_for(within_dandiset_path="sub-successful")
    trace_text = _trace("1\taa/000001\t101\tjob_dispatch\tFAILED\t1\t2026-07-16 10:00:00.000\t1m\t50s")

    refreshed_entry = _refreshed_entry(entry=entry, trace_text=trace_text, subpaths=())

    assert (refreshed_entry.status, refreshed_entry.failure_step) == ("failed", "job_dispatch")


_FAILED_TRACE = _trace(
    "1\taa/000001\t101\tnwb_units\tCOMPLETED\t0\t2026-07-16 10:00:00.000\t1m\t50s",
    "2\taa/000002\t102\tquality_control\tFAILED\t1\t2026-07-16 10:01:00.000\t1m\t50s",
)
_DONE_TRACE = _trace(
    "1\taa/000001\t101\tnwb_units\tCOMPLETED\t0\t2026-07-16 10:00:00.000\t1m\t50s",
    "2\taa/000002\t102\tquality_control\tCOMPLETED\t0\t2026-07-16 10:01:00.000\t1m\t50s",
)


@pytest.mark.ai_generated
@pytest.mark.parametrize(
    ("subpaths", "trace_text", "expected_status", "expected_failure_step"),
    [
        pytest.param(
            ("derivatives/postprocessed/recording1.zarr",),
            _FAILED_TRACE,
            "partial_success",
            "quality_control",
            id="postprocessed-zarr",
        ),
        pytest.param(
            ("derivatives/nwb/recording1.nwb",), _FAILED_TRACE, "partial_success", "quality_control", id="nwb-folder"
        ),
        pytest.param(
            ("derivatives/recording1.nwb", "derivatives/visualization/psd.png"),
            _FAILED_TRACE,
            "partial_success",
            "quality_control",
            id="nwb-file-directly-under-derivatives",
        ),
        pytest.param(
            ("logs/intermediate/postprocessed/recording1.zarr",),
            _FAILED_TRACE,
            "partial_success",
            "quality_control",
            id="postprocessed-zarr-kept-with-the-logs",
        ),
        pytest.param(
            ("logs/intermediate/nwb/recording1.nwb",),
            _FAILED_TRACE,
            "partial_success",
            "quality_control",
            id="nwb-kept-with-the-logs",
        ),
        pytest.param(
            ("logs/intermediate/nwb/recording1.nwb",), None, "partial_success", None, id="kept-with-the-logs-no-trace"
        ),
        pytest.param(
            ("derivatives/visualization/psd.png", "logs/intermediate/nwb/recording1.nwb"),
            _FAILED_TRACE,
            "partial_success",
            "quality_control",
            id="kept-with-the-logs-beside-other-output",
        ),
        pytest.param(
            ("derivatives/quality_control.json", "derivatives/visualization/recording1/psd.png"),
            _FAILED_TRACE,
            "failed",
            "quality_control",
            id="output-without-zarr-or-nwb",
        ),
        pytest.param(
            ("logs/intermediate/visualization/psd.png",),
            _FAILED_TRACE,
            "failed",
            "quality_control",
            id="kept-with-the-logs-without-zarr-or-nwb",
        ),
        pytest.param(
            ("derivatives/postprocessed_report/summary.txt", "derivatives/nwb_report.txt"),
            _FAILED_TRACE,
            "failed",
            "quality_control",
            id="folder-names-that-only-start-alike",
        ),
        pytest.param(
            ("derivatives/postprocessed/recording1.zarr", "derivatives/nwb/recording1.nwb"),
            _DONE_TRACE,
            "successful",
            None,
            id="every-step-done",
        ),
        pytest.param(
            ("derivatives/nwb/recording1.nwb", "logs/intermediate/nwb/recording1.nwb"),
            _DONE_TRACE,
            "successful",
            None,
            id="every-step-done-after-an-earlier-failed-run",
        ),
    ],
)
def test_run_that_did_not_succeed_is_a_partial_success_when_it_kept_a_zarr_or_nwb_output(
    example_pipeline_queue: PipelineQueue,
    subpaths: tuple[str, ...],
    trace_text: str | None,
    expected_status: str,
    expected_failure_step: str | None,
) -> None:
    """A postprocessed Zarr or a spike sorting NWB file sets a failed run apart, and changes nothing else."""
    entry = example_pipeline_queue.entry_for(within_dandiset_path="sub-successful")

    refreshed_entry = _refreshed_entry(entry=entry, trace_text=trace_text, subpaths=subpaths)

    assert (refreshed_entry.status, refreshed_entry.failure_step) == (expected_status, expected_failure_step)


@pytest.mark.ai_generated
def test_failure_step_round_trips_through_the_table(
    example_pipeline_queue: PipelineQueue, tmp_path: pathlib.Path
) -> None:
    """The failure step written to ``jobs.tsv`` reads back unchanged."""
    entry = example_pipeline_queue.entry_for(within_dandiset_path="sub-successful")
    entry.status = "failed"
    entry.failure_step = "nwb_units (nwb-units),quality_control (quality-control)"
    jobs_file = tmp_path / "jobs.tsv"
    PipelineQueue(entries=[entry]).to_tsv(jobs_file)

    (read_entry,) = PipelineQueue.from_tsv(jobs_file).entries

    assert read_entry.failure_step == "nwb_units (nwb-units),quality_control (quality-control)"
