"""Tests for ``PipelineQueue.summarize_job_coverage`` and ``dandicompute jobs coverage``."""

import contextlib
import datetime
import json
import logging
import pathlib
from collections.abc import Iterator
from unittest import mock

import pytest
from click.testing import CliRunner

from dandi_compute_code._cli import _dandicompute_group
from dandi_compute_code.queue import JobCapsule, JobInfo, JobStatus, PipelineQueue

_MODULE = "dandi_compute_code.queue._pipeline_queue"
_AIND_MODULE = "dandi_compute_code.queue._aind_ephys_pipeline_queue"
_UTILS_MODULE = "dandi_compute_code.queue._queue_utils"

_PIPELINE_CONFIG = {
    "pipelines": {
        "aind+ephys": {"params": ["default", "lupin"], "excluded_dandisets": {"000897": "https://example.com/84"}},
        "lfp": {"params": ["default"]},
    }
}
_CURRENT_DEFAULT_PARAMS = PipelineQueue.resolve_params_key_to_id(pipeline="aind+ephys", params_key="default")
_CURRENT_LUPIN_PARAMS = PipelineQueue.resolve_params_key_to_id(pipeline="aind+ephys", params_key="lupin")
_EARLIER_PARAMS = "0000000"


def _capsule(
    *,
    content_id: str | None,
    status: JobStatus = "successful",
    pipeline: str = "aind+ephys",
    version: str = "v1.0.0",
    params: str = _EARLIER_PARAMS,
    config: str = "1111111",
) -> JobCapsule:
    job = JobInfo(
        job_id="job-240101aaaaaa",
        dandiset_id="000001",
        within_dandiset_path="sub-01/sub-01_ecephys.nwb",
        pipeline=pipeline,
        version=version,
        params=params,
        config=config,
        codebase="v0.1.0",
    )
    return JobCapsule(job=job, content_id=content_id, asset_size_bytes=1, status=status)


@contextlib.contextmanager
def _archive(
    *, qualifying: list[str], usage: dict[str, list[str]] | None = None, capsules: list[JobCapsule] | None = None
) -> Iterator[None]:
    """
    Stand in for everything the summary reads from the network.

    *usage* maps a content ID to the Dandisets that use it. Without it, every qualifying asset is
    used in Dandiset 000001 only.
    """
    usage = {content_id: ["000001"] for content_id in qualifying} if usage is None else usage
    content_id_to_dandiset_path = {
        content_id: {dandiset_id: "sub-01/sub-01_ecephys.nwb" for dandiset_id in dandiset_ids}
        for content_id, dandiset_ids in usage.items()
    }
    with (
        mock.patch(f"{_MODULE}._load_pipeline_config", return_value=_PIPELINE_CONFIG),
        mock.patch(f"{_AIND_MODULE}._fetch_qualifying_aind_content_ids", return_value=qualifying),
        mock.patch(f"{_MODULE}._fetch_qualifying_lfp_content_ids", return_value=qualifying),
        mock.patch(f"{_MODULE}._load_content_id_to_usage_dandiset_path", return_value=content_id_to_dandiset_path),
        mock.patch(
            f"{_UTILS_MODULE}._load_content_id_to_usage_dandiset_path", return_value=content_id_to_dandiset_path
        ),
        mock.patch(f"{_MODULE}.PipelineQueue.from_dandi", return_value=PipelineQueue(entries=capsules or [])),
    ):
        yield


@pytest.mark.ai_generated
def test_reports_the_total_and_every_dandiset_sorted_by_id() -> None:
    """The counts are given in total and per Dandiset, including Dandisets with nothing successful yet."""
    before = datetime.datetime.now(datetime.timezone.utc)
    with _archive(
        qualifying=["asset-c", "asset-a", "asset-b"],
        usage={"asset-a": ["000409"], "asset-b": ["000409"], "asset-c": ["001374"]},
        capsules=[_capsule(content_id="asset-a", params=_CURRENT_LUPIN_PARAMS)],
    ):
        coverage = PipelineQueue.summarize_job_coverage()

    generated_at = datetime.datetime.fromisoformat(coverage.pop("generated_at"))
    assert generated_at.utcoffset() == datetime.timedelta(0)
    assert before <= generated_at <= datetime.datetime.now(datetime.timezone.utc)
    assert coverage == {
        "pipeline": "aind+ephys",
        "params": ["default", "lupin"],
        "total": {"qualifying": 3, "successful": 1, "successful_by_params": {"default": 0, "lupin": 1}},
        "dandisets": [
            {
                "dandiset_id": "000409",
                "qualifying": 2,
                "successful": 1,
                "successful_by_params": {"default": 0, "lupin": 1},
            },
            {
                "dandiset_id": "001374",
                "qualifying": 1,
                "successful": 0,
                "successful_by_params": {"default": 0, "lupin": 0},
            },
        ],
    }


@pytest.mark.ai_generated
def test_several_versions_and_configs_of_one_asset_count_once() -> None:
    """An asset is successful once, however many capsules succeeded for it."""
    with _archive(
        qualifying=["asset-a"],
        capsules=[
            _capsule(content_id="asset-a", version="v1.0.0", params=_CURRENT_DEFAULT_PARAMS),
            _capsule(content_id="asset-a", version="v1.1.0", params=_CURRENT_DEFAULT_PARAMS, config="2222222"),
            _capsule(content_id="asset-a", version="v1.1.0", params=_CURRENT_LUPIN_PARAMS),
        ],
    ):
        coverage = PipelineQueue.summarize_job_coverage()

    assert coverage["total"] == {
        "qualifying": 1,
        "successful": 1,
        "successful_by_params": {"default": 1, "lupin": 1},
    }


@pytest.mark.ai_generated
@pytest.mark.parametrize(
    "capsule",
    [
        pytest.param(_capsule(content_id="asset-a", status="failed", params=_CURRENT_DEFAULT_PARAMS), id="failed"),
        pytest.param(_capsule(content_id="asset-a", status="stalled", params=_CURRENT_DEFAULT_PARAMS), id="stalled"),
        pytest.param(_capsule(content_id="asset-a", status="pending", params=_CURRENT_DEFAULT_PARAMS), id="pending"),
        pytest.param(
            _capsule(content_id="asset-a", pipeline="lfp", params=_CURRENT_DEFAULT_PARAMS), id="another-pipeline"
        ),
        pytest.param(_capsule(content_id="asset-z", params=_CURRENT_DEFAULT_PARAMS), id="asset-not-qualifying"),
        pytest.param(_capsule(content_id=None, params=_CURRENT_DEFAULT_PARAMS), id="no-content-id"),
    ],
)
def test_capsules_that_do_not_count(capsule: JobCapsule) -> None:
    """Only a successful capsule of the reported pipeline, for a qualifying asset, adds to the counts."""
    with _archive(qualifying=["asset-a"], capsules=[capsule]):
        coverage = PipelineQueue.summarize_job_coverage()

    assert coverage["total"] == {
        "qualifying": 1,
        "successful": 0,
        "successful_by_params": {"default": 0, "lupin": 0},
    }


@pytest.mark.ai_generated
def test_excluded_dandisets_and_unmapped_content_ids_are_left_out(caplog: pytest.LogCaptureFixture) -> None:
    """Neither an asset of an excluded Dandiset nor one that maps to no Dandiset qualifies."""
    with (
        caplog.at_level(logging.WARNING),
        _archive(
            qualifying=["asset-a", "asset-excluded", "asset-shared", "asset-unmapped"],
            usage={
                "asset-a": ["000409"],
                "asset-excluded": ["000897"],
                "asset-shared": ["000409", "000897"],
            },
            capsules=[
                _capsule(content_id="asset-excluded"),
                _capsule(content_id="asset-shared"),
                _capsule(content_id="asset-unmapped"),
            ],
        ),
    ):
        coverage = PipelineQueue.summarize_job_coverage()

    assert coverage["total"]["qualifying"] == 1
    assert coverage["total"]["successful"] == 0
    assert [counts["dandiset_id"] for counts in coverage["dandisets"]] == ["000409"]
    assert "Left out 1 qualifying content IDs that map to no Dandiset" in caplog.text


@pytest.mark.ai_generated
def test_an_asset_belongs_to_the_first_dandiset_listed_for_it() -> None:
    """An asset used in several Dandisets is counted once, where its capsules are formed."""
    with _archive(
        qualifying=["asset-a"],
        usage={"asset-a": ["001374", "000409"]},
        capsules=[_capsule(content_id="asset-a")],
    ):
        coverage = PipelineQueue.summarize_job_coverage()

    assert coverage["total"]["qualifying"] == 1
    assert [counts["dandiset_id"] for counts in coverage["dandisets"]] == ["001374"]


@pytest.mark.ai_generated
def test_the_count_per_parameter_set_follows_its_current_file_only() -> None:
    """A capsule formed with an earlier file of a parameter set only counts in the overall figure."""
    with _archive(
        qualifying=["asset-a", "asset-b"],
        capsules=[
            _capsule(content_id="asset-a", params=_EARLIER_PARAMS),
            _capsule(content_id="asset-b", params=_CURRENT_DEFAULT_PARAMS),
        ],
    ):
        coverage = PipelineQueue.summarize_job_coverage()

    assert coverage["total"] == {
        "qualifying": 2,
        "successful": 2,
        "successful_by_params": {"default": 1, "lupin": 0},
    }


@pytest.mark.ai_generated
def test_reports_on_another_pipeline() -> None:
    """The LFP pipeline is reported on with its own qualifying list, capsules and parameter sets."""
    lfp_params = PipelineQueue.resolve_params_key_to_id(pipeline="lfp", params_key="default")
    with _archive(
        qualifying=["asset-a"], capsules=[_capsule(content_id="asset-a", pipeline="lfp", params=lfp_params, config="")]
    ):
        coverage = PipelineQueue.summarize_job_coverage("lfp")

    assert coverage["pipeline"] == "lfp"
    assert coverage["params"] == ["default"]
    assert coverage["total"] == {"qualifying": 1, "successful": 1, "successful_by_params": {"default": 1}}


@pytest.mark.ai_generated
def test_unknown_pipeline_is_rejected() -> None:
    """An unconfigured pipeline name is an error that names the configured ones."""
    with _archive(qualifying=[]), pytest.raises(ValueError, match="Configured pipelines are: .*aind.ephys.*lfp"):
        PipelineQueue.summarize_job_coverage("nope")


@pytest.mark.ai_generated
def test_no_job_capsules_at_all_is_an_error() -> None:
    """An empty queue means that 001697 could not be read, not that nothing has succeeded."""
    with _archive(qualifying=["asset-a"], capsules=[]), pytest.raises(RuntimeError, match="the coverage is unknown"):
        PipelineQueue.summarize_job_coverage()


@pytest.mark.ai_generated
def test_capsule_files_that_cannot_be_read_are_an_error() -> None:
    """The summary asks for a strict queue state, which raises rather than count without them."""
    with (
        _archive(qualifying=["asset-a"]),
        mock.patch(f"{_MODULE}.PipelineQueue.from_dandi", side_effect=RuntimeError("could not be read")) as mock_read,
        pytest.raises(RuntimeError, match="could not be read"),
    ):
        PipelineQueue.summarize_job_coverage()

    mock_read.assert_called_once_with(strict=True)


@pytest.mark.ai_generated
def test_cli_prints_the_total_and_a_row_per_dandiset() -> None:
    """dandicompute jobs coverage needs no DANDI_API_KEY, and keeps the leading zeros of a Dandiset ID."""
    with _archive(
        qualifying=["asset-a", "asset-b", "asset-c"],
        usage={"asset-a": ["000409"], "asset-b": ["000409"], "asset-c": ["001374"]},
        capsules=[
            _capsule(content_id="asset-a", params=_CURRENT_LUPIN_PARAMS),
            _capsule(content_id="asset-c", params=_EARLIER_PARAMS),
        ],
    ):
        result = CliRunner().invoke(_dandicompute_group, ["jobs", "coverage"], env={"DANDI_API_KEY": None})

    assert result.exit_code == 0, result.output
    assert "2 of 3 qualifying assets have a successful aind+ephys job capsule (66.6%)." in result.output
    rows = [
        [cell.strip() for cell in line.strip("|").split("|")]
        for line in result.output.splitlines()
        if line.startswith("|") and not line.startswith("| :")
    ]
    assert rows == [
        ["Dandiset", "qualifying", "successful", "percent", "default", "lupin"],
        ["000409", "2", "1", "50.0%", "0", "1"],
        ["001374", "1", "1", "100.0%", "0", "0"],
        ["Total", "3", "2", "66.6%", "0", "1"],
    ]


@pytest.mark.ai_generated
def test_cli_prints_zeros_when_nothing_qualifies() -> None:
    """An empty qualifying list is reported as zeros rather than dividing by zero."""
    with _archive(qualifying=[], capsules=[_capsule(content_id="asset-a")]):
        result = CliRunner().invoke(_dandicompute_group, ["jobs", "coverage"])

    assert result.exit_code == 0, result.output
    assert "0 of 0 qualifying assets have a successful aind+ephys job capsule (0.0%)." in result.output


@pytest.mark.ai_generated
def test_cli_writes_the_figures_as_json_even_when_silent(tmp_path: pathlib.Path) -> None:
    """--output writes what summarize_job_coverage returns, and --silent leaves out the printed result."""
    output_file_path = tmp_path / "status" / "aind_coverage.json"
    coverage = {
        "generated_at": "2026-12-24T00:00:00+00:00",
        "pipeline": "lfp",
        "params": ["default"],
        "total": {"qualifying": 1, "successful": 0, "successful_by_params": {"default": 0}},
        "dandisets": [
            {"dandiset_id": "000409", "qualifying": 1, "successful": 0, "successful_by_params": {"default": 0}}
        ],
    }

    with mock.patch(f"{_MODULE}.PipelineQueue.summarize_job_coverage", return_value=coverage) as mock_summarize:
        result = CliRunner().invoke(
            _dandicompute_group,
            ["jobs", "coverage", "--pipeline", "lfp", "--output", str(output_file_path), "--silent"],
        )

    assert result.exit_code == 0, result.output
    assert result.output == ""
    mock_summarize.assert_called_once_with("lfp")
    assert json.loads(output_file_path.read_text()) == coverage


@pytest.mark.ai_generated
def test_cli_keeps_the_last_figures_when_no_job_capsules_can_be_read(tmp_path: pathlib.Path) -> None:
    """A failed read exits with an error, and leaves the file of an earlier run as it was."""
    output_file_path = tmp_path / "coverage.json"
    output_file_path.write_text("the last good figures")

    with _archive(qualifying=["asset-a"], capsules=[]):
        result = CliRunner().invoke(_dandicompute_group, ["jobs", "coverage", "--output", str(output_file_path)])

    assert result.exit_code == 1
    assert isinstance(result.exception, RuntimeError)
    assert output_file_path.read_text() == "the last good figures"


@pytest.mark.ai_generated
def test_cli_rejects_an_unknown_pipeline(tmp_path: pathlib.Path) -> None:
    """An unconfigured pipeline is a usage error that names the configured ones, and writes nothing."""
    output_file_path = tmp_path / "coverage.json"

    with _archive(qualifying=[]):
        result = CliRunner().invoke(
            _dandicompute_group, ["jobs", "coverage", "--pipeline", "nope", "--output", str(output_file_path)]
        )

    assert result.exit_code == 2
    assert "'nope' is not configured. Configured pipelines are: aind+ephys, lfp." in result.output
    assert not output_file_path.exists()
