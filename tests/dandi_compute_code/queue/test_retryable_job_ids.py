import datetime
import pathlib
from unittest import mock

import pytest
from click.testing import CliRunner

from dandi_compute_code._cli import _dandicompute_group
from dandi_compute_code.queue import JobCapsule, JobInfo, PipelineQueue

_MODULE = "dandi_compute_code.queue._pipeline_queue"
_PIPELINE_CONFIG = {"pipelines": {"aind+ephys": {"params": ["default", "lupin"]}, "lfp": {"params": ["default"]}}}
_LATEST_VERSIONS = {"aind+ephys": "v1.5.3", "lfp": "v0.13.33"}


def _capsule(
    *,
    job_id: str = "job-270101aaaaaa",
    pipeline: str = "aind+ephys",
    version: str = "1.5.2",
    params_key: str = "default",
    config: str | None = None,
    status: str = "failed",
    age_days: float = 1,
    content_id: str | None = "asset",
    created_at: str | None = "from age_days",
) -> JobCapsule:
    """A capsule that is retryable unless an argument says otherwise."""
    if config is None:
        config = PipelineQueue.resolve_config_key_to_id(pipeline=pipeline, config_key="default")
    if created_at == "from age_days":
        created = datetime.datetime.now(datetime.timezone.utc) - datetime.timedelta(days=age_days)
        created_at = created.isoformat()
    job = JobInfo(
        job_id=job_id,
        dandiset_id="000001",
        within_dandiset_path="sub-01/sub-01_ecephys.nwb",
        pipeline=pipeline,
        version=version,
        params=PipelineQueue.resolve_params_key_to_id(pipeline=pipeline, params_key=params_key),
        config=config,
        codebase="v0.1.0",
    )
    return JobCapsule(job=job, content_id=content_id, asset_size_bytes=1, status=status, created_at=created_at)


def _retryable(capsules: list[JobCapsule], /, **kwargs) -> list[str]:
    def _latest_version(*, pipeline: str, base_directory: pathlib.Path) -> str:
        return _LATEST_VERSIONS[pipeline]

    with (
        mock.patch(f"{_MODULE}._load_pipeline_config", return_value=_PIPELINE_CONFIG),
        mock.patch(f"{_MODULE}.PipelineQueue.resolve_latest_pipeline_version", side_effect=_latest_version),
    ):
        return PipelineQueue(entries=capsules).retryable_job_ids(**kwargs)


@pytest.mark.ai_generated
@pytest.mark.parametrize(
    ("overrides", "is_retryable"),
    [
        pytest.param({}, True, id="older-version"),
        pytest.param({"version": "v1.5.2+b268fd2"}, True, id="older-version-with-build"),
        pytest.param({"version": "1.5.3"}, False, id="latest-version"),
        pytest.param({"version": "1.10.0"}, False, id="newer-version-compared-as-numbers"),
        pytest.param({"params_key": "lupin"}, True, id="another-current-parameter-set"),
        pytest.param({"params_key": "default-v1.5.2"}, False, id="parameters-no-longer-used"),
        pytest.param({"config": "23065ee"}, False, id="config-no-longer-used"),
        pytest.param({"age_days": 29}, True, id="within-30-days"),
        pytest.param({"age_days": 31}, False, id="older-than-30-days"),
        pytest.param({"created_at": None}, False, id="creation-time-unknown"),
        pytest.param({"content_id": None}, False, id="asset-unknown"),
        pytest.param({"status": "successful"}, False, id="successful"),
        pytest.param({"status": "stalled"}, False, id="stalled"),
        pytest.param({"status": "pending"}, False, id="pending"),
        pytest.param({"pipeline": "lfp", "version": "v0.13.31"}, True, id="lfp"),
    ],
)
def test_retryable_job_ids_selects_failures_a_newer_version_could_fix(overrides: dict, is_retryable: bool) -> None:
    """Only a recent failure on an older version, in the way of a new capsule, is retryable."""
    job_ids = _retryable([_capsule(**overrides)])

    assert job_ids == (["job-270101aaaaaa"] if is_retryable else [])


@pytest.mark.ai_generated
@pytest.mark.parametrize(
    ("sibling", "expected"),
    [
        pytest.param({"version": "1.5.3"}, [], id="failed-on-the-latest-version"),
        pytest.param({"version": "1.5.3", "status": "successful"}, [], id="succeeded-since"),
        pytest.param({"age_days": 40}, [], id="failed-too-long-ago"),
        pytest.param({}, ["job-261228bbbbbb", "job-270101aaaaaa"], id="retryable-too"),
        pytest.param({"params_key": "lupin", "version": "1.5.3"}, ["job-270101aaaaaa"], id="other-parameters"),
    ],
)
def test_retryable_job_ids_requires_every_capsule_of_the_asset_to_go(sibling: dict, expected: list[str]) -> None:
    """A capsule that stays behind would still keep the asset from being given a new one."""
    capsules = [_capsule(), _capsule(**{"job_id": "job-261228bbbbbb", "age_days": 5, **sibling})]

    assert _retryable(capsules) == expected


@pytest.mark.ai_generated
@pytest.mark.parametrize("version", ["", "unknown", "v1.5"])
def test_retryable_job_ids_skips_a_version_it_cannot_read(version: str) -> None:
    """One odd version does not hide the other jobs."""
    capsules = [_capsule(), _capsule(job_id="job-261228bbbbbb", params_key="lupin", version=version)]

    assert _retryable(capsules) == ["job-270101aaaaaa"]


@pytest.mark.ai_generated
def test_retryable_job_ids_uses_the_given_config_and_base_directory(tmp_path: pathlib.Path) -> None:
    """The config new capsules are formed with, and the checkout the latest version comes from, can be chosen."""
    capsules = [_capsule(config="23065ee"), _capsule(job_id="job-261228bbbbbb")]
    with (
        mock.patch(f"{_MODULE}._load_pipeline_config", return_value=_PIPELINE_CONFIG),
        mock.patch(f"{_MODULE}.PipelineQueue.resolve_latest_pipeline_version", return_value="v1.5.3") as mock_latest,
    ):
        job_ids = PipelineQueue(entries=capsules).retryable_job_ids(
            only_pipeline="aind+ephys", config_key="v14", base_directory=tmp_path
        )

    assert job_ids == ["job-270101aaaaaa"]
    mock_latest.assert_called_once_with(pipeline="aind+ephys", base_directory=tmp_path)


@pytest.mark.ai_generated
def test_retryable_job_ids_lists_the_oldest_first_across_pipelines() -> None:
    """The order is by creation, whichever pipeline a capsule belongs to."""
    capsules = [
        _capsule(job_id="job-270101aaaaaa", age_days=1),
        _capsule(job_id="job-261228bbbbbb", age_days=5, pipeline="lfp", version="v0.13.31"),
        _capsule(job_id="job-261230cccccc", age_days=3, content_id="other-asset"),
    ]

    assert _retryable(capsules) == ["job-261228bbbbbb", "job-261230cccccc", "job-270101aaaaaa"]


@pytest.mark.ai_generated
def test_retryable_job_ids_narrows_by_pipeline_and_age() -> None:
    """A pipeline and an age limit narrow the list."""
    capsules = [
        _capsule(job_id="job-270101aaaaaa", age_days=1),
        _capsule(job_id="job-261228bbbbbb", age_days=5, pipeline="lfp", version="v0.13.31"),
        _capsule(job_id="job-261230cccccc", age_days=3, content_id="other-asset"),
    ]

    assert _retryable(capsules, only_pipeline="aind+ephys", max_age_days=2) == ["job-270101aaaaaa"]


@pytest.mark.ai_generated
def test_retryable_job_ids_rejects_an_unconfigured_pipeline() -> None:
    """A mistyped pipeline is an error rather than an empty list."""
    with pytest.raises(ValueError, match="'nope' is not configured"):
        _retryable([], only_pipeline="nope")


@pytest.mark.ai_generated
@pytest.mark.parametrize(
    ("job_ids", "expected_output"),
    [
        pytest.param(["job-261228bbbbbb", "job-270101aaaaaa-2"], "261228bbbbbb,270101aaaaaa-2\n", id="some"),
        pytest.param([], "", id="none"),
    ],
)
def test_cli_jobs_retryable_prints_what_archive_takes(
    tmp_path: pathlib.Path, job_ids: list[str], expected_output: str
) -> None:
    """dandicompute jobs retryable prints bare job IDs separated by commas, and nothing when there are none."""
    with mock.patch("dandi_compute_code._cli._dandicompute_group.PipelineQueue.from_dandi") as mock_from_dandi:
        mock_from_dandi.return_value.retryable_job_ids.return_value = job_ids
        result = CliRunner().invoke(
            _dandicompute_group, ["jobs", "retryable", "--pipeline", "lfp", "--days", "7", "--base", str(tmp_path)]
        )

    assert result.exit_code == 0, result.output
    assert result.output == expected_output
    mock_from_dandi.return_value.retryable_job_ids.assert_called_once_with(
        only_pipeline="lfp", config_key="default", max_age_days=7, base_directory=tmp_path
    )


@pytest.mark.ai_generated
def test_cli_jobs_retryable_names_the_pipelines_when_one_is_mistyped(tmp_path: pathlib.Path) -> None:
    """A mistyped pipeline is a usage error, raised before anything is fetched."""
    with mock.patch("dandi_compute_code._cli._dandicompute_group.PipelineQueue.from_dandi") as mock_from_dandi:
        result = CliRunner().invoke(
            _dandicompute_group, ["jobs", "retryable", "--pipeline", "nope", "--base", str(tmp_path)]
        )

    assert result.exit_code == 2
    assert "Configured pipelines are: aind+ephys, lfp." in result.output
    mock_from_dandi.assert_not_called()
