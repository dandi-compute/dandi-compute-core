import datetime
import pathlib
from unittest import mock

import pytest

from dandi_compute_code.queue import JobCapsule, JobInfo, PipelineQueue

_MODULE = "dandi_compute_code.queue._pipeline_queue"
_AIND_MODULE = "dandi_compute_code.queue._aind_ephys_pipeline_queue"

_SCRIPT_FILE_PATH = pathlib.Path("submit.sh")

_NOW = datetime.datetime.now(tz=datetime.timezone.utc)
_TODAY = _NOW.isoformat()
_TODAY_WITH_Z = _NOW.replace(tzinfo=None).isoformat() + "Z"
_TWO_DAYS_AGO = (_NOW - datetime.timedelta(days=2)).isoformat()

_LFP_CAPPED_CONFIG = {"pipelines": {"lfp": {"params": ["default"], "max_new_capsules_per_day": 2}}}
_MIXED_CONFIG = {
    "pipelines": {
        "aind+ephys": {"params": ["default"]},
        "lfp": {"params": ["default"], "max_new_capsules_per_day": 2},
    }
}


@pytest.fixture(autouse=True)
def mock_latest_pipeline_version() -> mock.MagicMock:
    with mock.patch(f"{_MODULE}.PipelineQueue.resolve_latest_pipeline_version", return_value="v9.9.9") as mocked:
        yield mocked


def _capsule(*, pipeline: str, content_id: str, created_at: str | None) -> JobCapsule:
    job = JobInfo(
        job_id=f"job-240101{content_id[-6:]}",
        dandiset_id="000001",
        within_dandiset_path=f"sub-01/{content_id}.nwb",
        pipeline=pipeline,
        version="v0.0.1",
        params=PipelineQueue.resolve_params_key_to_id(pipeline=pipeline, params_key="default"),
        config=PipelineQueue.resolve_config_key_to_id(pipeline=pipeline, config_key="default"),
        codebase="v0.1.0",
    )
    return JobCapsule(job=job, content_id=content_id, asset_size_bytes=1, status="pending", created_at=created_at)


def _lfp_queue(*created_ats: str | None) -> PipelineQueue:
    entries = [
        _capsule(pipeline="lfp", content_id=f"existing-{index:06d}", created_at=created_at)
        for index, created_at in enumerate(created_ats)
    ]
    return PipelineQueue(entries=entries)


@pytest.mark.ai_generated
def test_count_created_on_counts_only_the_pipelines_capsules_from_that_utc_day() -> None:
    """Capsules of other pipelines, other days, or with no created_at are not counted."""
    queue = PipelineQueue(
        entries=[
            _capsule(pipeline="lfp", content_id="asset-000001", created_at=_TODAY),
            _capsule(pipeline="lfp", content_id="asset-000002", created_at=_TODAY_WITH_Z),
            _capsule(pipeline="lfp", content_id="asset-000003", created_at=_TWO_DAYS_AGO),
            _capsule(pipeline="lfp", content_id="asset-000004", created_at=None),
            _capsule(pipeline="aind+ephys", content_id="asset-000005", created_at=_TODAY),
        ]
    )

    created_count = queue.count_created_on(pipeline="lfp", date=_NOW.date())

    assert created_count == 2


@pytest.mark.ai_generated
@pytest.mark.parametrize(
    ("state", "expected_created_count"),
    [
        pytest.param(_lfp_queue(), 2, id="nothing-created-today"),
        pytest.param(_lfp_queue(_TODAY), 1, id="one-created-today"),
        pytest.param(_lfp_queue(_TODAY, _TODAY), 0, id="cap-reached"),
        pytest.param(_lfp_queue(_TODAY, _TODAY, _TODAY), 0, id="cap-exceeded"),
        pytest.param(_lfp_queue(_TWO_DAYS_AGO, _TWO_DAYS_AGO), 2, id="only-older-capsules"),
    ],
)
def test_daily_cap_counts_capsules_already_created_today(state: PipelineQueue, expected_created_count: int) -> None:
    """A capped pipeline forms only what is left of its daily cap after today's existing capsules."""
    with (
        mock.patch(f"{_MODULE}._load_pipeline_config", return_value=_LFP_CAPPED_CONFIG),
        mock.patch(f"{_MODULE}.PipelineQueue.from_dandi", return_value=state),
        mock.patch(f"{_MODULE}.prepare_lfp_job", return_value=_SCRIPT_FILE_PATH) as mock_lfp,
    ):
        created_count = PipelineQueue.create_job_capsules(content_ids=["asset-1", "asset-2", "asset-3", "asset-4"])

    assert created_count == expected_created_count
    assert mock_lfp.call_count == expected_created_count


@pytest.mark.ai_generated
def test_daily_cap_takes_assets_in_order() -> None:
    """The cap is filled by the first qualifying assets in creation order."""
    with (
        mock.patch(f"{_MODULE}._load_pipeline_config", return_value=_LFP_CAPPED_CONFIG),
        mock.patch(f"{_MODULE}.prepare_lfp_job", return_value=_SCRIPT_FILE_PATH) as mock_lfp,
    ):
        PipelineQueue.create_job_capsules(content_ids=["asset-1", "asset-2", "asset-3"])

    prepared_ids = [call.kwargs["content_id"] for call in mock_lfp.call_args_list]
    assert prepared_ids == ["asset-1", "asset-2"]


@pytest.mark.ai_generated
def test_daily_cap_skip_does_not_count_toward_the_cap() -> None:
    """An asset the job builder skips does not use up the daily cap."""
    with (
        mock.patch(f"{_MODULE}._load_pipeline_config", return_value=_LFP_CAPPED_CONFIG),
        mock.patch(f"{_MODULE}.prepare_lfp_job", side_effect=[None, _SCRIPT_FILE_PATH, _SCRIPT_FILE_PATH]) as mock_lfp,
    ):
        created_count = PipelineQueue.create_job_capsules(content_ids=["asset-1", "asset-2", "asset-3", "asset-4"])

    assert created_count == 2
    assert mock_lfp.call_count == 3


@pytest.mark.ai_generated
def test_daily_cap_leaves_uncapped_pipelines_alone() -> None:
    """The LFP cap does not limit a pipeline that configures no daily cap."""
    with (
        mock.patch(f"{_MODULE}._load_pipeline_config", return_value=_MIXED_CONFIG),
        mock.patch(f"{_MODULE}.prepare_lfp_job", return_value=_SCRIPT_FILE_PATH) as mock_lfp,
        mock.patch(f"{_AIND_MODULE}.prepare_aind_ephys_job", return_value=_SCRIPT_FILE_PATH) as mock_aind,
    ):
        created_count = PipelineQueue.create_job_capsules(content_ids=["asset-1", "asset-2", "asset-3", "asset-4"])

    assert mock_aind.call_count == 4
    assert mock_lfp.call_count == 2
    assert created_count == 6


@pytest.mark.ai_generated
def test_reached_daily_cap_skips_resolving_the_pipeline_version(mock_latest_pipeline_version: mock.MagicMock) -> None:
    """A pipeline with no room left today is skipped before anything is resolved for it."""
    with (
        mock.patch(f"{_MODULE}._load_pipeline_config", return_value=_LFP_CAPPED_CONFIG),
        mock.patch(f"{_MODULE}.PipelineQueue.from_dandi", return_value=_lfp_queue(_TODAY, _TODAY)),
        mock.patch(f"{_MODULE}.prepare_lfp_job", return_value=_SCRIPT_FILE_PATH) as mock_lfp,
    ):
        created_count = PipelineQueue.create_job_capsules(content_ids=["asset-1"])

    assert created_count == 0
    mock_lfp.assert_not_called()
    mock_latest_pipeline_version.assert_not_called()


@pytest.mark.ai_generated
@pytest.mark.parametrize(
    ("max_new_capsules_per_day", "expected_created_count"),
    [pytest.param(1, 1, id="lower"), pytest.param(3, 3, id="higher")],
)
def test_max_new_capsules_per_day_overrides_the_configured_cap(
    max_new_capsules_per_day: int, expected_created_count: int
) -> None:
    """An explicit max_new_capsules_per_day replaces the pipeline's configured cap."""
    with (
        mock.patch(f"{_MODULE}._load_pipeline_config", return_value=_LFP_CAPPED_CONFIG),
        mock.patch(f"{_MODULE}.prepare_lfp_job", return_value=_SCRIPT_FILE_PATH),
    ):
        created_count = PipelineQueue.create_job_capsules(
            content_ids=["asset-1", "asset-2", "asset-3", "asset-4"],
            max_new_capsules_per_day=max_new_capsules_per_day,
        )

    assert created_count == expected_created_count


@pytest.mark.ai_generated
def test_daily_cap_applies_to_latest_versions() -> None:
    """--latest ignores existing capsules but still respects the daily cap."""
    with (
        mock.patch(f"{_MODULE}._load_pipeline_config", return_value=_LFP_CAPPED_CONFIG),
        mock.patch(f"{_MODULE}.PipelineQueue.from_dandi", return_value=_lfp_queue(_TODAY)) as mock_from_dandi,
        mock.patch(f"{_MODULE}.prepare_lfp_job", return_value=_SCRIPT_FILE_PATH),
    ):
        created_count = PipelineQueue.create_job_capsules(
            content_ids=["asset-1", "asset-2", "asset-3"], force_latest_versions=True
        )

    assert created_count == 1
    mock_from_dandi.assert_called_once()


@pytest.mark.ai_generated
@pytest.mark.parametrize(
    ("state", "expected_labels"),
    [
        pytest.param(_lfp_queue(), ["lfp/default/asset-1", "lfp/default/asset-2"], id="full-cap"),
        pytest.param(_lfp_queue(_TODAY), ["lfp/default/asset-1"], id="one-left"),
        pytest.param(_lfp_queue(_TODAY, _TODAY), [], id="cap-reached"),
    ],
)
def test_creatable_job_labels_respects_the_daily_cap(state: PipelineQueue, expected_labels: list[str]) -> None:
    """jobs creatable reports only what creation would form today under the daily cap."""
    qualifying = ["asset-1", "asset-2", "asset-3"]
    with (
        mock.patch(f"{_MODULE}._load_pipeline_config", return_value=_LFP_CAPPED_CONFIG),
        mock.patch(f"{_MODULE}.PipelineQueue._qualifying_content_ids", return_value=qualifying),
        mock.patch(
            f"{_MODULE}._load_content_id_to_usage_dandiset_path",
            return_value={content_id: {"000001": "sub-01/sub-01_ecephys.nwb"} for content_id in qualifying},
        ),
        mock.patch(f"{_MODULE}.PipelineQueue.from_dandi", return_value=state),
    ):
        labels = PipelineQueue.creatable_job_labels()

    assert labels == expected_labels


@pytest.mark.ai_generated
def test_packaged_config_caps_lfp_at_two_new_capsules_per_day() -> None:
    """The packaged configuration caps LFP creation at 2 per day and leaves AIND uncapped."""
    pipelines = PipelineQueue.load_pipeline_config()["pipelines"]

    assert pipelines["lfp"]["max_new_capsules_per_day"] == 2
    assert "max_new_capsules_per_day" not in pipelines["aind+ephys"]
