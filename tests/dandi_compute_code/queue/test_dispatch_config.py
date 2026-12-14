import pathlib
import re

import pytest

import dandi_compute_code
from dandi_compute_code.queue import DispatchConfig, PipelineQueue

_PIPELINE_CONFIG = {
    "pipelines": {
        "aind+ephys": {
            "params": ["default", "lupin", "dartsort"],
            "dispatch": {"max_concurrent": 3, "max_array_tasks": 40, "time_min": "12:00:00"},
            "params_dispatch": {"lupin": {"max_concurrent": 12}},
        },
        "unbounded": {"params": ["default"], "dispatch": {"max_array_tasks": None}},
        "bare": {"params": ["default"]},
    }
}


@pytest.mark.ai_generated
def test_from_pipeline_config_reads_every_declared_setting() -> None:
    """A declared dispatch block is read field for field."""
    dispatch_config = DispatchConfig.from_pipeline_config(pipeline="aind+ephys", pipeline_config=_PIPELINE_CONFIG)

    assert dispatch_config.max_concurrent == 3
    assert dispatch_config.max_array_tasks == 40


@pytest.mark.ai_generated
def test_from_pipeline_config_falls_back_to_defaults_without_a_dispatch_block() -> None:
    """A pipeline declaring no dispatch block still dispatches, on the built-in defaults."""
    dispatch_config = DispatchConfig.from_pipeline_config(pipeline="bare", pipeline_config=_PIPELINE_CONFIG)

    assert dispatch_config == DispatchConfig(pipeline="bare")


@pytest.mark.ai_generated
def test_from_pipeline_config_reads_a_null_max_array_tasks_as_no_upper_bound() -> None:
    """An explicit null means no cap, as opposed to an omitted key which takes the default."""
    unbounded = DispatchConfig.from_pipeline_config(pipeline="unbounded", pipeline_config=_PIPELINE_CONFIG)
    omitted = DispatchConfig.from_pipeline_config(pipeline="bare", pipeline_config=_PIPELINE_CONFIG)

    assert unbounded.max_array_tasks is None
    assert omitted.max_array_tasks == 500


@pytest.mark.ai_generated
def test_max_array_tasks_accepts_none() -> None:
    """None is a valid value for the cap rather than a validation error."""
    assert DispatchConfig(pipeline="lfp", max_array_tasks=None).max_array_tasks is None


@pytest.mark.ai_generated
def test_from_pipeline_config_max_concurrent_override_wins_over_the_configured_limit() -> None:
    """An explicit max_concurrent replaces the configured per-pipeline limit."""
    dispatch_config = DispatchConfig.from_pipeline_config(
        pipeline="aind+ephys", pipeline_config=_PIPELINE_CONFIG, max_concurrent=9
    )

    assert dispatch_config.max_concurrent == 9
    assert dispatch_config.max_array_tasks == 40


@pytest.mark.ai_generated
def test_from_pipeline_config_reads_a_dedicated_dispatcher_over_the_pipelines_own_limits() -> None:
    """A params_dispatch entry overrides the pipeline's dispatch block field by field."""
    dispatch_config = DispatchConfig.from_pipeline_config(
        pipeline="aind+ephys", pipeline_config=_PIPELINE_CONFIG, params_key="lupin"
    )

    assert dispatch_config.params_key == "lupin"
    assert dispatch_config.max_concurrent == 12
    assert dispatch_config.max_array_tasks == 40


@pytest.mark.ai_generated
def test_from_pipeline_config_raises_for_a_parameter_set_without_a_dedicated_dispatcher() -> None:
    """A parameter set the pipeline does not dispatch apart has no dispatcher of its own."""
    with pytest.raises(ValueError, match="no dedicated dispatcher for parameter set 'dartsort'"):
        DispatchConfig.from_pipeline_config(
            pipeline="aind+ephys", pipeline_config=_PIPELINE_CONFIG, params_key="dartsort"
        )


@pytest.mark.ai_generated
def test_all_from_pipeline_config_lists_dedicated_dispatchers_before_the_pipelines_own() -> None:
    """Every dispatcher of a pipeline, dedicated ones first so they take their capsules before the rest."""
    dispatch_configs = DispatchConfig.all_from_pipeline_config(
        pipeline="aind+ephys", pipeline_config=_PIPELINE_CONFIG, max_concurrent=5
    )

    assert [config.params_key for config in dispatch_configs] == ["lupin", None]
    assert [config.label for config in dispatch_configs] == ["aind+ephys/lupin", "aind+ephys"]
    assert {config.max_concurrent for config in dispatch_configs} == {5}


@pytest.mark.ai_generated
def test_all_from_pipeline_config_is_the_pipelines_own_dispatcher_alone_without_params_dispatch() -> None:
    """A pipeline that dispatches nothing apart has exactly one dispatcher."""
    dispatch_configs = DispatchConfig.all_from_pipeline_config(pipeline="bare", pipeline_config=_PIPELINE_CONFIG)

    assert dispatch_configs == [DispatchConfig(pipeline="bare")]


@pytest.mark.ai_generated
def test_from_pipeline_config_raises_for_an_unconfigured_pipeline() -> None:
    """An unconfigured pipeline name is rejected, naming the ones that are configured."""
    with pytest.raises(ValueError, match="Pipeline 'nope' is not configured"):
        DispatchConfig.from_pipeline_config(pipeline="nope", pipeline_config=_PIPELINE_CONFIG)


@pytest.mark.ai_generated
@pytest.mark.parametrize(
    ("pipeline", "params_key", "expected_job_name"),
    [
        ("aind+ephys", None, "dc-dispatch-aind-ephys"),
        ("lfp", None, "dc-dispatch-lfp"),
        ("some pipeline", None, "dc-dispatch-some-pipeline"),
        ("aind+ephys", "lupin", "dc-dispatch-aind-ephys-lupin"),
        ("aind+ephys", "no motion", "dc-dispatch-aind-ephys-no-motion"),
    ],
)
def test_job_name_folds_characters_a_slurm_job_name_should_not_carry(
    pipeline: str, params_key: str | None, expected_job_name: str
) -> None:
    """The dispatcher job name is the pipeline name, and any dedicated parameter set, with awkward characters folded."""
    assert DispatchConfig(pipeline=pipeline, params_key=params_key).job_name == expected_job_name


@pytest.mark.ai_generated
@pytest.mark.parametrize(
    ("task_count", "max_concurrent", "expected_specification"),
    [(1, 2, "1-1%2"), (12, 2, "1-12%2"), (500, 25, "1-500%25")],
)
def test_array_specification_is_one_based_and_carries_the_concurrency_throttle(
    task_count: int, max_concurrent: int, expected_specification: str
) -> None:
    """Array indices start at 1 so a task index reads as a manifest line number."""
    dispatch_config = DispatchConfig(pipeline="lfp", max_concurrent=max_concurrent)

    assert dispatch_config.array_specification(task_count) == expected_specification


@pytest.mark.ai_generated
def test_array_specification_rejects_an_empty_array() -> None:
    """An array with no tasks is not a valid specification."""
    with pytest.raises(ValueError, match="needs at least one task"):
        DispatchConfig(pipeline="lfp").array_specification(0)


@pytest.mark.ai_generated
@pytest.mark.parametrize(
    ("field_name", "expected_message"),
    [
        ("max_concurrent", "max_concurrent must be at least 1"),
        ("max_array_tasks", "max_array_tasks must be at least 1"),
    ],
)
def test_non_positive_counts_are_rejected(field_name: str, expected_message: str) -> None:
    """Counts that would make an unrunnable array are rejected at construction."""
    with pytest.raises(ValueError, match=expected_message):
        DispatchConfig(pipeline="lfp", **{field_name: 0})


@pytest.mark.ai_generated
@pytest.mark.parametrize("pipeline", ["aind+ephys", "lfp"])
def test_packaged_configuration_declares_dispatch_limits_for_every_pipeline(pipeline: str) -> None:
    """Every pipeline shipped in this repo carries its own dispatcher limits."""
    dispatch_config = DispatchConfig.from_pipeline_config(
        pipeline=pipeline, pipeline_config=PipelineQueue.load_pipeline_config()
    )

    assert dispatch_config.max_concurrent >= 1


@pytest.mark.ai_generated
def test_packaged_configuration_declares_no_resource_settings() -> None:
    """Resources come from each pipeline's submission template, so the config must not carry them."""
    pipelines = PipelineQueue.load_pipeline_config()["pipelines"]

    for pipeline_data in pipelines.values():
        assert set(pipeline_data.get("dispatch", {})) <= {"max_concurrent", "max_array_tasks", "time_min"}
        for params_dispatch in pipeline_data.get("params_dispatch", {}).values():
            assert set(params_dispatch) <= {"max_concurrent", "max_array_tasks", "time_min"}


@pytest.mark.ai_generated
def test_packaged_configuration_dispatches_only_configured_parameter_sets_apart() -> None:
    """A dedicated dispatcher is for a parameter set the pipeline forms capsules for."""
    pipelines = PipelineQueue.load_pipeline_config()["pipelines"]

    for pipeline_data in pipelines.values():
        assert set(pipeline_data.get("params_dispatch", {})) <= set(pipeline_data.get("params", []))


@pytest.mark.ai_generated
def test_packaged_configuration_runs_lupin_apart_and_at_a_higher_concurrency() -> None:
    """Lupin needs no GPU, so it has a dispatcher of its own that runs more capsules at once than the GPU sorters."""
    pipeline_config = PipelineQueue.load_pipeline_config()
    lupin = DispatchConfig.from_pipeline_config(
        pipeline="aind+ephys", pipeline_config=pipeline_config, params_key="lupin"
    )
    shared = DispatchConfig.from_pipeline_config(pipeline="aind+ephys", pipeline_config=pipeline_config)

    assert lupin.max_concurrent > shared.max_concurrent


@pytest.mark.ai_generated
@pytest.mark.parametrize(
    ("pipeline", "template_module"),
    [("aind+ephys", "aind_ephys_pipeline"), ("lfp", "lfp_pipeline")],
)
def test_resources_are_read_back_from_the_pipelines_submission_template(pipeline: str, template_module: str) -> None:
    """
    An array task runs its capsule, so its allocation has to match the capsule's own request.

    Reading the values back out of the template is what keeps the two from drifting apart, so
    this asserts against the template text rather than against hardcoded numbers.
    """
    template = (
        pathlib.Path(dandi_compute_code.__file__).parent / template_module / "templates" / "submission_template.txt"
    ).read_text()
    directives = dict(re.findall(r"^#SBATCH\s+--([A-Za-z-]+)(?:=|\s+)(\S+)\s*$", template, flags=re.MULTILINE))

    dispatch_config = DispatchConfig.from_pipeline_config(
        pipeline=pipeline, pipeline_config=PipelineQueue.load_pipeline_config()
    )

    assert dispatch_config.memory == directives["mem"]
    assert dispatch_config.partition == directives["partition"]
    assert dispatch_config.time_limit == directives["time"]
    assert dispatch_config.cpus_per_task == int(directives["cpus-per-task"])
    assert dispatch_config.signal == directives.get("signal", "")


@pytest.mark.ai_generated
def test_resources_fall_back_when_a_pipeline_has_no_packaged_template() -> None:
    """
    A pipeline with no template still dispatches, on requests generous enough not to truncate.

    Under-provisioning an array task means the capsule inside it is killed mid-run, so the
    fallback deliberately errs high rather than low.
    """
    dispatch_config = DispatchConfig.from_pipeline_config(pipeline="bare", pipeline_config=_PIPELINE_CONFIG)

    assert dispatch_config.memory == "16GB"
    assert dispatch_config.time_limit == "48:00:00"


@pytest.mark.ai_generated
@pytest.mark.parametrize(
    ("pipeline", "params_key", "expected_time_min"),
    [
        ("aind+ephys", None, "12:00:00"),
        ("aind+ephys", "lupin", "12:00:00"),
        ("bare", None, ""),
    ],
)
def test_from_pipeline_config_reads_time_min(pipeline: str, params_key: str | None, expected_time_min: str) -> None:
    """A dedicated dispatcher inherits the pipeline's time_min unless it sets its own, and none is set by default."""
    dispatch_config = DispatchConfig.from_pipeline_config(
        pipeline=pipeline, pipeline_config=_PIPELINE_CONFIG, params_key=params_key
    )

    assert dispatch_config.time_min == expected_time_min


@pytest.mark.ai_generated
def test_from_pipeline_config_reads_a_dedicated_dispatchers_own_time_min() -> None:
    """A dedicated dispatcher's own time_min wins over the pipeline's."""
    pipeline_config = {
        "pipelines": {
            "aind+ephys": {
                "params": ["default", "dartsort"],
                "dispatch": {"time_min": "12:00:00"},
                "params_dispatch": {"dartsort": {"time_min": "1-00:00:00"}},
            }
        }
    }
    dispatch_config = DispatchConfig.from_pipeline_config(
        pipeline="aind+ephys", pipeline_config=pipeline_config, params_key="dartsort"
    )

    assert dispatch_config.time_min == "1-00:00:00"


@pytest.mark.ai_generated
@pytest.mark.parametrize(("pipeline", "expected_time_min"), [("aind+ephys", "12:00:00"), ("lfp", "36:00:00")])
def test_packaged_configuration_sets_time_min(pipeline: str, expected_time_min: str) -> None:
    """Every packaged dispatcher may start shortened ahead of a maintenance reservation."""
    for dispatch_config in DispatchConfig.all_from_pipeline_config(
        pipeline=pipeline, pipeline_config=PipelineQueue.load_pipeline_config()
    ):
        assert dispatch_config.time_min == expected_time_min
