import gzip
import json
import pathlib
from collections.abc import Iterator
from unittest import mock

import pytest

from dandi_compute_code.dandiset import UnsupportedAssetError
from dandi_compute_code.queue import JobCapsule, JobInfo, PipelineQueue

_MODULE = "dandi_compute_code.queue._pipeline_queue"
_AIND_MODULE = "dandi_compute_code.queue._aind_ephys_pipeline_queue"

#: What a mocked job builder hands back for a capsule it formed. The queue's hooks are typed to
#: return a script path or ``None``, so a bare mock would be rejected as the return value.
_SCRIPT_FILE_PATH = pathlib.Path("submit.sh")


@pytest.fixture(autouse=True)
def mock_latest_pipeline_version() -> Iterator[mock.MagicMock]:
    """
    Resolve every pipeline's latest version without touching a local repository checkout.

    Tests that care which version was used read it back from ``return_value``.
    """
    with mock.patch(
        f"{_MODULE}.PipelineQueue.resolve_latest_pipeline_version",
        return_value="v9.9.9",
    ) as mock_resolve:
        yield mock_resolve


_AIND_PIPELINE_CONFIG = {"pipelines": {"aind+ephys": {"params": ["default"]}}}
_SORTERS_PIPELINE_CONFIG = {"pipelines": {"aind+ephys": {"params": ["default", "dartsort", "lupin"]}}}
_LFP_PIPELINE_CONFIG = {"pipelines": {"lfp": {"params": ["default"]}}}
_MULTI_PIPELINE_CONFIG = {"pipelines": {"aind+ephys": {"params": ["default"]}, "lfp": {"params": ["default"]}}}


def _mock_urlopen_response(qualifying_content_ids: list[str]) -> mock.MagicMock:
    """Build a mock response matching the real ``{content_id: qualifies}``-per-line JSONL format."""
    mock_response = mock.MagicMock()
    jsonl = "\n".join(json.dumps({content_id: True}) for content_id in qualifying_content_ids)
    mock_response.read.return_value = gzip.compress(jsonl.encode())
    mock_response.__enter__.return_value = mock_response
    mock_response.__exit__.return_value = False
    return mock_response


def _pipeline_queue_with_capsule(*, content_id: str, params: str, config: str, version: str) -> PipelineQueue:
    """A live queue state holding one job capsule for *content_id*, keyed like a real capsule."""
    job = JobInfo(
        job_id="job-240101aaaaaa",
        dandiset_id="000001",
        within_dandiset_path="sub-01/sub-01_ecephys.nwb",
        pipeline="aind+ephys",
        version=version,
        params=PipelineQueue.resolve_params_key_to_id(pipeline="aind+ephys", params_key=params),
        config=PipelineQueue.resolve_config_key_to_id(pipeline="aind+ephys", config_key=config),
        codebase="v0.1.0",
    )
    entry = JobCapsule(job=job, content_id=content_id, asset_size_bytes=1024, status="pending")
    return PipelineQueue(entries=[entry])


@pytest.mark.ai_generated
def test_creates_a_capsule_for_each_qualifying_asset() -> None:
    """A capsule is formed for every qualifying content ID that does not have one."""
    with (
        mock.patch(f"{_MODULE}._load_pipeline_config", return_value=_AIND_PIPELINE_CONFIG),
        mock.patch("urllib.request.urlopen") as mock_urlopen,
        mock.patch(
            "dandi_compute_code.queue._queue_utils._load_content_id_to_usage_dandiset_path",
            return_value={},
        ),
        mock.patch(f"{_AIND_MODULE}.prepare_aind_ephys_job", return_value=_SCRIPT_FILE_PATH) as mock_prepare,
    ):
        mock_urlopen.return_value = _mock_urlopen_response(["asset-bbb", "asset-ccc"])
        created_count = PipelineQueue.create_job_capsules()

    assert created_count == 2
    prepared_ids = {call.kwargs["content_id"] for call in mock_prepare.call_args_list}
    assert prepared_ids == {"asset-bbb", "asset-ccc"}


@pytest.mark.ai_generated
def test_forms_capsules_against_the_latest_pipeline_version(mock_latest_pipeline_version: mock.MagicMock) -> None:
    """The version handed to the job builder is the latest one available locally."""
    with (
        mock.patch(f"{_MODULE}._load_pipeline_config", return_value=_AIND_PIPELINE_CONFIG),
        mock.patch(f"{_AIND_MODULE}.prepare_aind_ephys_job", return_value=_SCRIPT_FILE_PATH) as mock_prepare,
    ):
        PipelineQueue.create_job_capsules(content_ids=["asset-bbb"])

    assert mock_prepare.call_args.kwargs["pipeline_version"] == mock_latest_pipeline_version.return_value


@pytest.mark.ai_generated
def test_skips_an_asset_that_already_has_a_capsule(mock_latest_pipeline_version: mock.MagicMock) -> None:
    """An asset with a capsule for this params and config combination is left alone."""
    state = _pipeline_queue_with_capsule(
        content_id="asset-bbb", params="default", config="default", version=mock_latest_pipeline_version.return_value
    )

    with (
        mock.patch(f"{_MODULE}._load_pipeline_config", return_value=_AIND_PIPELINE_CONFIG),
        mock.patch(f"{_MODULE}.PipelineQueue.from_dandi", return_value=state),
        mock.patch(f"{_AIND_MODULE}.prepare_aind_ephys_job", return_value=_SCRIPT_FILE_PATH) as mock_prepare,
    ):
        created_count = PipelineQueue.create_job_capsules(content_ids=["asset-bbb", "asset-zzz"])

    assert created_count == 1
    prepared_ids = [call.kwargs["content_id"] for call in mock_prepare.call_args_list]
    assert prepared_ids == ["asset-zzz"]


@pytest.mark.ai_generated
def test_skips_an_existing_capsule_formed_against_an_older_version() -> None:
    """Existence does not depend on the version a capsule was formed against."""
    state = _pipeline_queue_with_capsule(content_id="asset-bbb", params="default", config="default", version="v0.0.1")

    with (
        mock.patch(f"{_MODULE}._load_pipeline_config", return_value=_AIND_PIPELINE_CONFIG),
        mock.patch(f"{_MODULE}.PipelineQueue.from_dandi", return_value=state),
        mock.patch(f"{_AIND_MODULE}.prepare_aind_ephys_job", return_value=_SCRIPT_FILE_PATH) as mock_prepare,
    ):
        created_count = PipelineQueue.create_job_capsules(content_ids=["asset-bbb"])

    assert created_count == 0
    assert mock_prepare.call_count == 0


@pytest.mark.ai_generated
def test_creates_a_capsule_for_different_params_on_the_same_asset(
    mock_latest_pipeline_version: mock.MagicMock,
) -> None:
    """A capsule for other parameters does not stand in for the requested combination."""
    state = _pipeline_queue_with_capsule(
        content_id="asset-bbb", params="other", config="default", version=mock_latest_pipeline_version.return_value
    )

    with (
        mock.patch(f"{_MODULE}._load_pipeline_config", return_value=_AIND_PIPELINE_CONFIG),
        mock.patch(f"{_MODULE}.PipelineQueue.from_dandi", return_value=state),
        mock.patch(f"{_AIND_MODULE}.prepare_aind_ephys_job", return_value=_SCRIPT_FILE_PATH) as mock_prepare,
    ):
        created_count = PipelineQueue.create_job_capsules(content_ids=["asset-bbb"])

    assert created_count == 1
    assert mock_prepare.call_count == 1


@pytest.mark.ai_generated
def test_latest_versions_forms_a_capsule_even_where_one_exists(mock_latest_pipeline_version: mock.MagicMock) -> None:
    """--latest bypasses the existence check and forces a new capsule."""
    state = _pipeline_queue_with_capsule(
        content_id="asset-bbb", params="default", config="default", version=mock_latest_pipeline_version.return_value
    )

    with (
        mock.patch(f"{_MODULE}._load_pipeline_config", return_value=_AIND_PIPELINE_CONFIG),
        mock.patch(f"{_MODULE}.PipelineQueue.from_dandi", return_value=state) as mock_from_dandi,
        mock.patch(f"{_AIND_MODULE}.prepare_aind_ephys_job", return_value=_SCRIPT_FILE_PATH) as mock_prepare,
    ):
        created_count = PipelineQueue.create_job_capsules(content_ids=["asset-bbb"], force_latest_versions=True)

    assert created_count == 1
    assert mock_from_dandi.call_count == 0
    assert mock_prepare.call_args.kwargs["force_new_capsule"] is True


@pytest.mark.ai_generated
def test_does_not_force_a_new_capsule_by_default() -> None:
    """Without --latest the job builder keeps its own skip-if-it-exists behaviour."""
    with (
        mock.patch(f"{_MODULE}._load_pipeline_config", return_value=_AIND_PIPELINE_CONFIG),
        mock.patch(f"{_AIND_MODULE}.prepare_aind_ephys_job", return_value=_SCRIPT_FILE_PATH) as mock_prepare,
    ):
        PipelineQueue.create_job_capsules(content_ids=["asset-bbb"])

    assert mock_prepare.call_args.kwargs["force_new_capsule"] is False


@pytest.mark.ai_generated
def test_each_asset_gets_every_parameter_set_before_the_next_asset() -> None:
    """With several sorters configured, an asset is given all of them together, with the one config."""
    with (
        mock.patch(f"{_MODULE}._load_pipeline_config", return_value=_SORTERS_PIPELINE_CONFIG),
        mock.patch(f"{_AIND_MODULE}.prepare_aind_ephys_job", return_value=_SCRIPT_FILE_PATH) as mock_prepare,
    ):
        created_count = PipelineQueue.create_job_capsules(content_ids=["asset-aaa", "asset-bbb"], config_key="v7")

    assert created_count == 6
    prepared = [(call.kwargs["content_id"], call.kwargs["parameters_key"]) for call in mock_prepare.call_args_list]
    assert prepared == [
        ("asset-aaa", "default"),
        ("asset-aaa", "dartsort"),
        ("asset-aaa", "lupin"),
        ("asset-bbb", "default"),
        ("asset-bbb", "dartsort"),
        ("asset-bbb", "lupin"),
    ]
    assert {call.kwargs["config_key"] for call in mock_prepare.call_args_list} == {"v7"}


@pytest.mark.ai_generated
def test_limit_covers_the_same_assets_with_every_sorter() -> None:
    """A limit is spent across the sorters of the first assets rather than on the first sorter alone."""
    with (
        mock.patch(f"{_MODULE}._load_pipeline_config", return_value=_SORTERS_PIPELINE_CONFIG),
        mock.patch(f"{_AIND_MODULE}.prepare_aind_ephys_job", return_value=_SCRIPT_FILE_PATH) as mock_prepare,
    ):
        created_count = PipelineQueue.create_job_capsules(content_ids=["asset-aaa", "asset-bbb", "asset-ccc"], limit=4)

    assert created_count == 4
    prepared = [(call.kwargs["content_id"], call.kwargs["parameters_key"]) for call in mock_prepare.call_args_list]
    assert prepared == [
        ("asset-aaa", "default"),
        ("asset-aaa", "dartsort"),
        ("asset-aaa", "lupin"),
        ("asset-bbb", "default"),
    ]


@pytest.mark.ai_generated
def test_only_params_key_creates_just_that_parameter_set() -> None:
    """only_params_key restricts creation to one of the pipeline's parameter sets."""
    with (
        mock.patch(f"{_MODULE}._load_pipeline_config", return_value=_SORTERS_PIPELINE_CONFIG),
        mock.patch(f"{_AIND_MODULE}.prepare_aind_ephys_job", return_value=_SCRIPT_FILE_PATH) as mock_prepare,
    ):
        created_count = PipelineQueue.create_job_capsules(
            content_ids=["asset-aaa", "asset-bbb"], only_params_key="lupin"
        )

    assert created_count == 2
    assert {call.kwargs["parameters_key"] for call in mock_prepare.call_args_list} == {"lupin"}


@pytest.mark.ai_generated
@pytest.mark.parametrize(
    ("pipeline_config", "only_pipeline", "expected_message"),
    [
        (_SORTERS_PIPELINE_CONFIG, None, "not configured for any pipeline"),
        (_MULTI_PIPELINE_CONFIG, "lfp", "not configured for pipeline 'lfp'"),
    ],
)
def test_only_params_key_unknown_raises(
    pipeline_config: dict, only_pipeline: str | None, expected_message: str
) -> None:
    """A parameter set no selected pipeline forms capsules for is an error, naming the configured ones."""
    with (
        mock.patch(f"{_MODULE}._load_pipeline_config", return_value=pipeline_config),
        pytest.raises(ValueError, match=expected_message),
    ):
        PipelineQueue.create_job_capsules(content_ids=["asset-1"], only_pipeline=only_pipeline, only_params_key="nope")


@pytest.mark.ai_generated
def test_limit_stops_after_n_assets() -> None:
    """Creation stops after exactly limit capsules when a limit is set."""
    with (
        mock.patch(f"{_MODULE}._load_pipeline_config", return_value=_AIND_PIPELINE_CONFIG),
        mock.patch(f"{_AIND_MODULE}.prepare_aind_ephys_job", return_value=_SCRIPT_FILE_PATH) as mock_prepare,
    ):
        created_count = PipelineQueue.create_job_capsules(content_ids=["asset-aaa", "asset-bbb", "asset-ccc"], limit=2)

    assert mock_prepare.call_count == 2
    assert created_count == 2


@pytest.mark.ai_generated
def test_no_limit_creates_every_capsule() -> None:
    """A limit of None means every qualifying asset without a capsule gets one."""
    with (
        mock.patch(f"{_MODULE}._load_pipeline_config", return_value=_AIND_PIPELINE_CONFIG),
        mock.patch(f"{_AIND_MODULE}.prepare_aind_ephys_job", return_value=_SCRIPT_FILE_PATH) as mock_prepare,
    ):
        created_count = PipelineQueue.create_job_capsules(
            content_ids=["asset-aaa", "asset-bbb", "asset-ccc"], limit=None
        )

    assert mock_prepare.call_count == 3
    assert created_count == 3


@pytest.mark.ai_generated
def test_capsule_that_already_existed_is_not_counted_or_limited() -> None:
    """A None from the job builder (capsule already on the archive) is not counted against the limit."""
    with (
        mock.patch(f"{_MODULE}._load_pipeline_config", return_value=_AIND_PIPELINE_CONFIG),
        mock.patch(f"{_AIND_MODULE}.prepare_aind_ephys_job", return_value=_SCRIPT_FILE_PATH) as mock_prepare,
    ):
        mock_prepare.side_effect = [None, pathlib.Path("submit.sh"), None]
        created_count = PipelineQueue.create_job_capsules(content_ids=["asset-bbb", "asset-ccc", "asset-ddd"], limit=1)

    assert mock_prepare.call_count == 2
    assert created_count == 1


@pytest.mark.ai_generated
def test_skips_an_asset_jobs_do_not_support(mock_latest_pipeline_version: mock.MagicMock) -> None:
    """One such asset is skipped, and the assets after it still get their capsules."""
    with (
        mock.patch(f"{_MODULE}._load_pipeline_config", return_value=_AIND_PIPELINE_CONFIG),
        mock.patch(
            f"{_AIND_MODULE}.prepare_aind_ephys_job",
            side_effect=[UnsupportedAssetError("unsupported"), _SCRIPT_FILE_PATH],
        ) as mock_prepare,
    ):
        created_count = PipelineQueue.create_job_capsules(
            content_ids=["asset-unsupported", "asset-new"], force_latest_versions=True
        )

    assert mock_prepare.call_count == 2
    assert created_count == 1


@pytest.mark.ai_generated
def test_limit_samples_uniformly_over_dandisets() -> None:
    """Qualifying assets are interleaved so --limit is not biased by asset-rich Dandisets."""
    content_id_mapping = {
        "asset-a1": {"000001": "sub-a1/sub-a1_ecephys.nwb"},
        "asset-a2": {"000001": "sub-a2/sub-a2_ecephys.nwb"},
        "asset-b1": {"000002": "sub-b1/sub-b1_ecephys.nwb"},
    }

    with (
        mock.patch(f"{_MODULE}._load_pipeline_config", return_value=_AIND_PIPELINE_CONFIG),
        mock.patch("urllib.request.urlopen") as mock_urlopen,
        mock.patch(
            "dandi_compute_code.queue._queue_utils._load_content_id_to_usage_dandiset_path",
            return_value=content_id_mapping,
        ),
        mock.patch("dandi_compute_code.queue._queue_utils.random.shuffle", side_effect=lambda items: None),
        mock.patch(f"{_AIND_MODULE}.prepare_aind_ephys_job", return_value=_SCRIPT_FILE_PATH) as mock_prepare,
    ):
        mock_urlopen.return_value = _mock_urlopen_response(["asset-a1", "asset-a2", "asset-b1"])
        PipelineQueue.create_job_capsules(limit=2)

    prepared_ids = [call.kwargs["content_id"] for call in mock_prepare.call_args_list]
    assert prepared_ids == ["asset-a1", "asset-b1"]


@pytest.mark.ai_generated
def test_excludes_non_qualifying_content_ids() -> None:
    """Only content IDs whose remote cache entry is True are given a capsule."""
    mock_response = mock.MagicMock()
    jsonl = "\n".join(
        json.dumps({content_id: qualifies}) for content_id, qualifies in [("asset-bbb", True), ("asset-ccc", False)]
    )
    mock_response.read.return_value = gzip.compress(jsonl.encode())
    mock_response.__enter__.return_value = mock_response
    mock_response.__exit__.return_value = False

    with (
        mock.patch(f"{_MODULE}._load_pipeline_config", return_value=_AIND_PIPELINE_CONFIG),
        mock.patch("urllib.request.urlopen", return_value=mock_response),
        mock.patch(
            "dandi_compute_code.queue._queue_utils._load_content_id_to_usage_dandiset_path",
            return_value={},
        ),
        mock.patch(f"{_AIND_MODULE}.prepare_aind_ephys_job", return_value=_SCRIPT_FILE_PATH) as mock_prepare,
    ):
        PipelineQueue.create_job_capsules()

    assert mock_prepare.call_count == 1
    assert mock_prepare.call_args.kwargs["content_id"] == "asset-bbb"


@pytest.mark.ai_generated
def test_explicit_content_ids_skip_the_network_fetch() -> None:
    """Provided content IDs are used directly instead of the qualifying-asset download."""
    with (
        mock.patch(f"{_MODULE}._load_pipeline_config", return_value=_AIND_PIPELINE_CONFIG),
        mock.patch("urllib.request.urlopen") as mock_urlopen,
        mock.patch(f"{_AIND_MODULE}.prepare_aind_ephys_job", return_value=_SCRIPT_FILE_PATH) as mock_prepare,
    ):
        PipelineQueue.create_job_capsules(content_ids=["explicit-asset-001"])

    mock_urlopen.assert_not_called()
    assert mock_prepare.call_count == 1
    assert mock_prepare.call_args.kwargs["content_id"] == "explicit-asset-001"


@pytest.mark.ai_generated
def test_passes_optional_args_through(tmp_path: pathlib.Path) -> None:
    """The base directory and config key reach the job builder."""
    fake_base_dir = tmp_path / "base"
    fake_base_dir.mkdir()

    with (
        mock.patch(f"{_MODULE}._load_pipeline_config", return_value=_AIND_PIPELINE_CONFIG),
        mock.patch(f"{_AIND_MODULE}.prepare_aind_ephys_job", return_value=_SCRIPT_FILE_PATH) as mock_prepare,
    ):
        PipelineQueue.create_job_capsules(
            content_ids=["asset-bbb"],
            base_directory=fake_base_dir,
            config_key="v1",
        )

    call_kwargs = mock_prepare.call_args.kwargs
    assert call_kwargs["base_directory"] == fake_base_dir
    assert call_kwargs["config_key"] == "v1"


@pytest.mark.ai_generated
def test_dispatches_lfp_to_the_lfp_job_builder(mock_latest_pipeline_version: mock.MagicMock) -> None:
    """The 'lfp' pipeline is routed to prepare_lfp_job, not the AIND builder."""
    with (
        mock.patch(f"{_MODULE}._load_pipeline_config", return_value=_LFP_PIPELINE_CONFIG),
        mock.patch(f"{_MODULE}.prepare_lfp_job", return_value=_SCRIPT_FILE_PATH) as mock_lfp,
        mock.patch(f"{_AIND_MODULE}.prepare_aind_ephys_job", return_value=_SCRIPT_FILE_PATH) as mock_aind,
    ):
        PipelineQueue.create_job_capsules(content_ids=["asset-1", "asset-2"])

    assert mock_aind.call_count == 0
    assert mock_lfp.call_count == 2
    assert {call.kwargs["content_id"] for call in mock_lfp.call_args_list} == {"asset-1", "asset-2"}
    assert all(
        call.kwargs["pipeline_version"] == mock_latest_pipeline_version.return_value for call in mock_lfp.call_args_list
    )


@pytest.mark.ai_generated
def test_lfp_skip_does_not_count_toward_limit() -> None:
    """A prepare_lfp_job that returns None is not counted against --limit."""
    with (
        mock.patch(f"{_MODULE}._load_pipeline_config", return_value=_LFP_PIPELINE_CONFIG),
        mock.patch(f"{_MODULE}.prepare_lfp_job", return_value=None) as mock_lfp,
    ):
        PipelineQueue.create_job_capsules(content_ids=["asset-1", "asset-2", "asset-3"], limit=2)

    assert mock_lfp.call_count == 3


@pytest.mark.ai_generated
def test_only_pipeline_creates_just_that_pipeline() -> None:
    """only_pipeline restricts creation to the named pipeline."""
    with (
        mock.patch(f"{_MODULE}._load_pipeline_config", return_value=_MULTI_PIPELINE_CONFIG),
        mock.patch(f"{_MODULE}.prepare_lfp_job", return_value=_SCRIPT_FILE_PATH) as mock_lfp,
        mock.patch(f"{_AIND_MODULE}.prepare_aind_ephys_job", return_value=_SCRIPT_FILE_PATH) as mock_aind,
    ):
        PipelineQueue.create_job_capsules(content_ids=["asset-1"], only_pipeline="lfp")

    assert mock_aind.call_count == 0
    assert mock_lfp.call_count == 1


@pytest.mark.ai_generated
def test_only_pipeline_unknown_raises() -> None:
    """A pipeline name that is not configured raises a clear error."""
    with mock.patch(f"{_MODULE}._load_pipeline_config", return_value=_LFP_PIPELINE_CONFIG):
        with pytest.raises(ValueError, match="is not configured"):
            PipelineQueue.create_job_capsules(content_ids=["asset-1"], only_pipeline="does-not-exist")


_EXCLUDING_PIPELINE_CONFIG = {
    "pipelines": {
        "aind+ephys": {
            "params": ["default"],
            "excluded_dandisets": {"000897": "https://github.com/dandi-cache/qualifying-aind-content-ids/issues/84"},
        }
    }
}


@pytest.mark.ai_generated
@pytest.mark.parametrize(
    ("content_id_to_dandiset_path", "expected_prepared_ids"),
    [
        pytest.param(
            {"asset-bad": {"000897": "sub-a/sub-a_ecephys.nwb"}, "asset-ok": {"000001": "sub-b/sub-b_ecephys.nwb"}},
            ["asset-ok"],
            id="excluded-dandiset-dropped",
        ),
        pytest.param(
            {"asset-bad": {"000001": "sub-a/sub-a_ecephys.nwb", "000897": "sub-a/sub-a_ecephys.nwb"}},
            ["asset-ok"],
            id="excluded-when-any-usage-is-excluded",
        ),
        pytest.param({}, ["asset-bad", "asset-ok"], id="unmapped-asset-kept"),
    ],
)
def test_skips_qualifying_assets_from_excluded_dandisets(
    content_id_to_dandiset_path: dict, expected_prepared_ids: list[str]
) -> None:
    """A qualifying asset used in a Dandiset the pipeline excludes gets no capsule."""
    with (
        mock.patch(f"{_MODULE}._load_pipeline_config", return_value=_EXCLUDING_PIPELINE_CONFIG),
        mock.patch("urllib.request.urlopen") as mock_urlopen,
        mock.patch(
            "dandi_compute_code.queue._queue_utils._load_content_id_to_usage_dandiset_path",
            return_value=content_id_to_dandiset_path,
        ),
        mock.patch(f"{_AIND_MODULE}.prepare_aind_ephys_job", return_value=_SCRIPT_FILE_PATH) as mock_prepare,
    ):
        mock_urlopen.return_value = _mock_urlopen_response(["asset-bad", "asset-ok"])
        PipelineQueue.create_job_capsules()

    prepared_ids = sorted(call.kwargs["content_id"] for call in mock_prepare.call_args_list)
    assert prepared_ids == expected_prepared_ids


@pytest.mark.ai_generated
def test_explicit_content_ids_are_not_filtered_by_excluded_dandisets() -> None:
    """Content IDs requested by hand bypass the Dandiset exclusion, as they bypass qualification."""
    with (
        mock.patch(f"{_MODULE}._load_pipeline_config", return_value=_EXCLUDING_PIPELINE_CONFIG),
        mock.patch(
            "dandi_compute_code.queue._queue_utils._load_content_id_to_usage_dandiset_path",
            return_value={"asset-bad": {"000897": "sub-a/sub-a_ecephys.nwb"}},
        ),
        mock.patch(f"{_AIND_MODULE}.prepare_aind_ephys_job", return_value=_SCRIPT_FILE_PATH) as mock_prepare,
    ):
        created_count = PipelineQueue.create_job_capsules(content_ids=["asset-bad"])

    assert created_count == 1
    assert mock_prepare.call_args.kwargs["content_id"] == "asset-bad"
