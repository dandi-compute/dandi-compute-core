"""What the queue does when a capsule's small files cannot be downloaded."""

import contextlib
import http.client
import json
import urllib.error
import urllib.request
from collections.abc import Iterator
from unittest import mock

import pytest
from testing_utilities import job_capsule_files, serve_remote_dandiset

from dandi_compute_code.queue import JobCapsule, PipelineQueue

_UTILS_MODULE = "dandi_compute_code.queue._queue_utils"
_TRACE = "task_id\tname\tstatus\n1\tquality_control\tFAILED\n"


def _http_error(code: int, /) -> urllib.error.HTTPError:
    return urllib.error.HTTPError(url="https://example.com", code=code, msg="", hdrs=None, fp=None)


@pytest.fixture
def entry(example_pipeline_queue: PipelineQueue) -> JobCapsule:
    return example_pipeline_queue.entries[0]


@contextlib.contextmanager
def _failing_downloads(*, entry: JobCapsule, subpath: str, failures: list[Exception]) -> Iterator[mock.MagicMock]:
    """
    Serve *entry*'s capsule, whose one failed step only its trace shows.

    Downloads of *subpath* raise each of *failures* before they succeed. Yields the mock of the
    wait between two downloads.
    """
    files = job_capsule_files(entry=entry, with_logs=True, submitted=True)
    files[f"{entry.capsule_path()}/derivatives/visualization/psd.png"] = ""
    files[f"{entry.capsule_path()}/logs/trace.txt"] = _TRACE
    files[f"{entry.capsule_path()}/dataset_description.json"] = json.dumps({"DandiCompute": {"params": "abc1234"}})
    failing_index = sorted(files).index(f"{entry.capsule_path()}/{subpath}")
    remaining = list(failures)

    with serve_remote_dandiset(files):
        open_blob = urllib.request.urlopen

        def _open(url: str, timeout: float | None = None) -> contextlib.AbstractContextManager:
            if url.endswith(f"-{failing_index:012d}") and remaining:
                raise remaining.pop(0)
            return open_blob(url, timeout=timeout)

        with (
            mock.patch(f"{_UTILS_MODULE}.urllib.request.urlopen", side_effect=_open),
            mock.patch(f"{_UTILS_MODULE}.time.sleep") as mock_sleep,
        ):
            yield mock_sleep


@pytest.mark.ai_generated
@pytest.mark.parametrize("subpath", ["dataset_description.json", "logs/trace.txt"])
@pytest.mark.parametrize(
    "failures",
    [
        pytest.param([_http_error(503), _http_error(503)], id="slow-down"),
        pytest.param([ConnectionResetError(), http.client.IncompleteRead(b"")], id="dropped-connection"),
    ],
)
def test_a_download_that_fails_is_tried_again(entry: JobCapsule, subpath: str, failures: list[Exception]) -> None:
    """A failure that passes changes nothing about the capsule."""
    with _failing_downloads(entry=entry, subpath=subpath, failures=failures) as mock_sleep:
        (refreshed_entry,) = PipelineQueue.from_dandi(strict=True).entries

    assert mock_sleep.call_count == 2
    assert refreshed_entry.job.params == "abc1234"
    assert refreshed_entry.failure_step == "quality_control"


@pytest.mark.ai_generated
@pytest.mark.parametrize("subpath", ["dataset_description.json", "logs/trace.txt"])
@pytest.mark.parametrize(
    ("failures", "expected_waits"),
    [
        pytest.param([_http_error(503)] * 3, 2, id="slow-down"),
        pytest.param([http.client.IncompleteRead(b"")] * 3, 2, id="dropped-connection"),
        pytest.param([_http_error(404)], 0, id="missing"),
        pytest.param([_http_error(403)], 0, id="refused"),
    ],
)
def test_strict_raises_when_a_file_stays_unreadable(
    entry: JobCapsule, subpath: str, failures: list[Exception], expected_waits: int
) -> None:
    """The error names the file. A missing one is not asked for again."""
    with (
        _failing_downloads(entry=entry, subpath=subpath, failures=failures) as mock_sleep,
        pytest.raises(RuntimeError, match=rf"Could not read 1 job capsule file\(s\), such as .*{subpath}"),
    ):
        PipelineQueue.from_dandi(strict=True)

    assert mock_sleep.call_count == expected_waits


@pytest.mark.ai_generated
@pytest.mark.parametrize(
    "failure",
    [pytest.param(_http_error(503), id="slow-down"), pytest.param(ConnectionResetError(), id="dropped-connection")],
)
def test_an_unreadable_file_is_only_logged_by_default(entry: JobCapsule, failure: Exception) -> None:
    """Dispatching and refreshing carry on without the file."""
    with _failing_downloads(entry=entry, subpath="logs/trace.txt", failures=[failure] * 3):
        (refreshed_entry,) = PipelineQueue.from_dandi().entries

    assert refreshed_entry.status == "successful"
    assert refreshed_entry.failure_step is None
