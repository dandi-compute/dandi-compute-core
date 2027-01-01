import os
import pathlib
import shutil
import signal
import subprocess
import time
from unittest import mock

import pytest

from dandi_compute_code.queue import CapsuleResources, DispatchConfig, DispatchResult, dispatch_pipeline_jobs

# dispatch_pipeline_jobs reaches the cluster through two subprocess calls that cannot run in
# CI: `squeue` (is a dispatcher still working through its array?) and `sbatch` (submit the
# array). Both are mocked here; the manifest and the generated script are the observable
# results and are asserted directly.

_AIND_CODE_DIR_PATHS = [
    "derivatives/dandiset-000409/sub-mouse01/pipeline-aind+ephys/job-240101abc123/code",
    "derivatives/dandiset-000409/sub-mouse02/pipeline-aind+ephys/job-240101abc124/code",
    "derivatives/dandiset-000409/sub-mouse03/pipeline-aind+ephys/job-240101abc125/code",
]
_LFP_CODE_DIR_PATH = "derivatives/dandiset-000409/sub-mouse01/pipeline-lfp/job-240101abc126/code"


def _mock_subprocess_run(*, squeue_stdout: str = "", sbatch_stdout: str = "Submitted batch job 4242\n"):
    """A subprocess.run replacement answering the squeue and sbatch calls dispatch makes."""

    def run(command: list[str], **_: object) -> mock.MagicMock:
        result = mock.MagicMock()
        result.returncode = 0
        result.stderr = ""
        result.stdout = squeue_stdout if command[0] == "squeue" else sbatch_stdout
        return result

    return run


def _dispatch(
    *,
    base_directory: pathlib.Path,
    code_dir_paths: list[str],
    dispatch_config: DispatchConfig | None = None,
    capsule_resources: dict | None = None,
    squeue_stdout: str = "",
    test: bool = False,
):
    """Dispatch the aind+ephys pipeline with the cluster calls mocked, returning the result."""
    with mock.patch(
        "dandi_compute_code.queue._dispatch.subprocess.run",
        side_effect=_mock_subprocess_run(squeue_stdout=squeue_stdout),
    ):
        return dispatch_pipeline_jobs(
            pipeline="aind+ephys",
            code_dir_paths=code_dir_paths,
            base_directory=base_directory,
            dispatch_config=dispatch_config or DispatchConfig(pipeline="aind+ephys"),
            dandiset_id="001697",
            capsule_resources=capsule_resources,
            test=test,
        )


def _script(result, index: int = 1) -> str:
    """The generated dispatch script for one resource group."""
    return result.arrays[index - 1].script_file_path.read_text()


def _manifest(result, index: int = 1) -> list[str]:
    """The manifest lines for one resource group."""
    return result.arrays[index - 1].manifest_file_path.read_text().splitlines()


@pytest.mark.ai_generated
def test_dispatch_places_every_pending_capsule_of_the_pipeline_in_one_array(
    base_directory: pathlib.Path,
) -> None:
    """All of a pipeline's pending capsules go out as a single array job."""
    result = _dispatch(base_directory=base_directory, code_dir_paths=_AIND_CODE_DIR_PATHS)

    assert result.status == "dispatched"
    assert result.task_count == 3
    assert tuple(a.array_job_id for a in result.arrays) == ("4242",)


@pytest.mark.ai_generated
def test_dispatch_writes_one_manifest_line_per_capsule(base_directory: pathlib.Path) -> None:
    """The manifest maps array task index to capsule, one capsule per line."""
    result = _dispatch(base_directory=base_directory, code_dir_paths=_AIND_CODE_DIR_PATHS)

    manifest_lines = _manifest(result)
    assert manifest_lines == _AIND_CODE_DIR_PATHS


@pytest.mark.ai_generated
def test_dispatch_ignores_capsules_belonging_to_another_pipeline(base_directory: pathlib.Path) -> None:
    """A pipeline's array covers only its own capsules."""
    result = _dispatch(
        base_directory=base_directory,
        code_dir_paths=[*_AIND_CODE_DIR_PATHS, _LFP_CODE_DIR_PATH],
    )

    manifest_lines = _manifest(result)
    assert manifest_lines == _AIND_CODE_DIR_PATHS


@pytest.mark.ai_generated
def test_dispatch_script_carries_the_job_name_and_configured_throttle(
    base_directory: pathlib.Path,
) -> None:
    """The name and the throttle are what the dispatch settings put into the array script."""
    result = _dispatch(
        base_directory=base_directory,
        code_dir_paths=_AIND_CODE_DIR_PATHS,
        dispatch_config=DispatchConfig(pipeline="aind+ephys", max_concurrent=2),
    )

    script = _script(result)
    assert "#SBATCH --job-name=dc-dispatch-aind-ephys" in script
    assert "#SBATCH --array=1-3%2" in script


@pytest.mark.ai_generated
def test_dispatch_script_requests_what_the_capsule_itself_asks_for(
    base_directory: pathlib.Path,
) -> None:
    """
    The array task's allocation is the one its capsule gets, so it matches the capsule's own.

    The requests come from the pipeline's submission template rather than the dispatch
    settings, which keeps the template the only place they are written.
    """
    dispatch_config = DispatchConfig(
        pipeline="aind+ephys",
        max_concurrent=2,
        partition="mit_preemptable",
        memory="16GB",
        cpus_per_task=4,
        time_limit="48:00:00",
    )

    result = _dispatch(
        base_directory=base_directory,
        code_dir_paths=_AIND_CODE_DIR_PATHS,
        dispatch_config=dispatch_config,
    )

    script = _script(result)
    assert "#SBATCH --mem=16GB" in script
    assert "#SBATCH --cpus-per-task=4" in script
    assert "#SBATCH --partition=mit_preemptable" in script
    assert "#SBATCH --time=48:00:00" in script


@pytest.mark.ai_generated
def test_dispatch_places_every_capsule_in_one_array_when_uncapped(
    base_directory: pathlib.Path,
) -> None:
    """A null max_array_tasks holds nothing back for the next dispatch."""
    result = _dispatch(
        base_directory=base_directory,
        code_dir_paths=_AIND_CODE_DIR_PATHS,
        dispatch_config=DispatchConfig(pipeline="aind+ephys", max_array_tasks=None),
    )

    assert result.task_count == len(_AIND_CODE_DIR_PATHS)
    manifest_lines = _manifest(result)
    assert manifest_lines == _AIND_CODE_DIR_PATHS


@pytest.mark.ai_generated
def test_dispatch_script_runs_each_capsule_inside_its_array_task(
    base_directory: pathlib.Path,
) -> None:
    """
    The capsule runs in the task, so the task finishing is the work finishing.

    That is what makes the array's throttle a limit on concurrent pipeline runs without any
    waiting process to keep alive in between.
    """
    result = _dispatch(base_directory=base_directory, code_dir_paths=_AIND_CODE_DIR_PATHS)

    script = _script(result)
    assert 'bash "${CAPSULE_CODE_DIRECTORY}/submit.sh"' in script
    assert "sbatch" not in script


@pytest.mark.ai_generated
def test_dispatch_script_reproduces_the_capsules_own_slurm_log_path(
    base_directory: pathlib.Path,
) -> None:
    """
    The capsule's `#SBATCH --output` has to be reproduced by hand.

    Running the capsule inside an array task makes its `#SBATCH` header inert, but that path
    points into the capsule's own logs directory, which is where the capsule uploads its SLURM
    log from and where `issues dump` reads it back.
    """
    result = _dispatch(base_directory=base_directory, code_dir_paths=_AIND_CODE_DIR_PATHS)

    script = _script(result)
    assert "sed -n 's/^#SBATCH[[:space:]]\\+--output=//p'" in script
    assert 'CAPSULE_LOG_FILE_PATH="${CAPSULE_LOG_FILE_PATH//%j/${SLURM_JOB_ID}}"' in script
    assert 'exec tee -a "$CAPSULE_LOG_FILE_PATH") 2>&1 &' in script


@pytest.mark.ai_generated
def test_dispatch_script_fails_the_array_task_when_its_capsule_fails(base_directory: pathlib.Path) -> None:
    """The capsule runs in the background, so its exit status is carried over by hand."""
    result = _dispatch(base_directory=base_directory, code_dir_paths=_AIND_CODE_DIR_PATHS)

    script = _script(result)
    assert 'wait "$CAPSULE_PID" || CAPSULE_STATUS=$?' in script
    assert 'exit "$CAPSULE_STATUS"' in script


@pytest.mark.ai_generated
@pytest.mark.parametrize(
    ("script", "expected_signal"),
    [
        ("#SBATCH --time=12:00:00\n#SBATCH --signal=B:USR1@600\n", "B:USR1@600"),
        ("#SBATCH --time=12:00:00\n", ""),
    ],
)
def test_capsule_resources_read_the_signal_directive(script: str, expected_signal: str) -> None:
    """A capsule asking to be warned ahead of its time limit keeps that request through dispatch."""
    resources = CapsuleResources.from_submission_script(script)

    assert resources.signal == expected_signal


@pytest.mark.ai_generated
def test_dispatch_script_passes_a_requested_signal_on_to_the_capsule(base_directory: pathlib.Path) -> None:
    """
    SLURM sends a `B:` signal to the array task's batch shell only.

    The capsule runs as a child of that shell, so the shell has to pass the signal on for the
    capsule to hear it.
    """
    result = _dispatch(
        base_directory=base_directory,
        code_dir_paths=_AIND_CODE_DIR_PATHS,
        dispatch_config=DispatchConfig(pipeline="aind+ephys", signal="B:USR1@600"),
    )

    script = _script(result)
    assert "#SBATCH --signal=B:USR1@600" in script
    assert 'kill -s "$SIGNAL_NAME" "$CAPSULE_PID"' in script


@pytest.mark.ai_generated
def test_dispatch_script_sets_no_signal_when_the_capsule_asks_for_none(base_directory: pathlib.Path) -> None:
    """A capsule that does not handle the warning is left to run until the time limit."""
    result = _dispatch(
        base_directory=base_directory,
        code_dir_paths=_AIND_CODE_DIR_PATHS,
        dispatch_config=DispatchConfig(pipeline="aind+ephys"),
    )

    script = _script(result)
    assert "#SBATCH --signal=" not in script
    assert 'kill -s "$SIGNAL_NAME"' not in script


@pytest.mark.ai_generated
@pytest.mark.parametrize(
    ("time_min", "expected_directive"), [("12:00:00", "#SBATCH --time-min=12:00:00\n"), ("", None)]
)
def test_dispatch_script_sets_time_min_only_when_configured(
    base_directory: pathlib.Path, time_min: str, expected_directive: str | None
) -> None:
    """A configured time_min lets SLURM start a task shortened before a reservation, and is left out otherwise."""
    result = _dispatch(
        base_directory=base_directory,
        code_dir_paths=_AIND_CODE_DIR_PATHS,
        dispatch_config=DispatchConfig(pipeline="aind+ephys", time_min=time_min),
    )

    script = _script(result)
    if expected_directive is None:
        assert "--time-min" not in script
    else:
        assert expected_directive in script


@pytest.mark.ai_generated
def test_dispatch_submits_the_generated_script_with_sbatch(base_directory: pathlib.Path) -> None:
    """The array script is what gets handed to sbatch."""
    with mock.patch(
        "dandi_compute_code.queue._dispatch.subprocess.run", side_effect=_mock_subprocess_run()
    ) as mock_run:
        result = dispatch_pipeline_jobs(
            pipeline="aind+ephys",
            code_dir_paths=_AIND_CODE_DIR_PATHS,
            base_directory=base_directory,
            dispatch_config=DispatchConfig(pipeline="aind+ephys"),
            dandiset_id="001697",
        )

    sbatch_command = mock_run.call_args_list[-1].args[0]
    assert sbatch_command == ["sbatch", str(result.arrays[0].script_file_path.absolute())]


@pytest.mark.ai_generated
def test_dispatch_asks_squeue_only_about_this_pipelines_dispatcher(base_directory: pathlib.Path) -> None:
    """The liveness check is scoped to this user and this pipeline's dispatcher job name."""
    with mock.patch(
        "dandi_compute_code.queue._dispatch.subprocess.run", side_effect=_mock_subprocess_run()
    ) as mock_run:
        dispatch_pipeline_jobs(
            pipeline="aind+ephys",
            code_dir_paths=_AIND_CODE_DIR_PATHS,
            base_directory=base_directory,
            dispatch_config=DispatchConfig(pipeline="aind+ephys"),
            dandiset_id="001697",
        )

    squeue_command = mock_run.call_args_list[0].args[0]
    assert squeue_command[0] == "squeue"
    assert "--me" in squeue_command
    assert squeue_command[squeue_command.index("--name") + 1] == "dc-dispatch-aind-ephys"


@pytest.mark.ai_generated
def test_dispatch_does_not_resubmit_while_the_dispatcher_is_still_active(
    base_directory: pathlib.Path,
) -> None:
    """A live dispatcher already owns the pending capsules, so no second array is submitted."""
    with mock.patch(
        "dandi_compute_code.queue._dispatch.subprocess.run",
        side_effect=_mock_subprocess_run(squeue_stdout="1234_[3-12%2]\n"),
    ) as mock_run:
        result = dispatch_pipeline_jobs(
            pipeline="aind+ephys",
            code_dir_paths=_AIND_CODE_DIR_PATHS,
            base_directory=base_directory,
            dispatch_config=DispatchConfig(pipeline="aind+ephys"),
            dandiset_id="001697",
        )

    assert result.status == "dispatcher-active"
    assert result.active_job_ids == ("1234_[3-12%2]",)
    assert mock_run.call_count == 1
    assert list((base_directory / "processing").iterdir()) == []


@pytest.mark.ai_generated
def test_dispatch_reports_no_pending_without_touching_the_cluster(base_directory: pathlib.Path) -> None:
    """With nothing pending for the pipeline, neither squeue nor sbatch is called."""
    with mock.patch("dandi_compute_code.queue._dispatch.subprocess.run") as mock_run:
        result = dispatch_pipeline_jobs(
            pipeline="aind+ephys",
            code_dir_paths=[_LFP_CODE_DIR_PATH],
            base_directory=base_directory,
            dispatch_config=DispatchConfig(pipeline="aind+ephys"),
            dandiset_id="001697",
        )

    assert result.status == "no-pending"
    assert result.task_count == 0
    mock_run.assert_not_called()


@pytest.mark.ai_generated
def test_dispatch_holds_capsules_beyond_the_array_size_limit_back(base_directory: pathlib.Path) -> None:
    """Capsules past max_array_tasks stay pending for the next dispatch rather than overflowing."""
    dispatch_config = DispatchConfig(pipeline="aind+ephys", max_array_tasks=2)

    result = _dispatch(
        base_directory=base_directory,
        code_dir_paths=_AIND_CODE_DIR_PATHS,
        dispatch_config=dispatch_config,
    )

    assert result.task_count == 2
    manifest_lines = _manifest(result)
    assert manifest_lines == _AIND_CODE_DIR_PATHS[:2]


@pytest.mark.ai_generated
@pytest.mark.parametrize(("test_mode", "expected_removal"), [(False, True), (True, False)])
def test_dispatch_script_removes_task_directories_unless_running_in_test_mode(
    base_directory: pathlib.Path, test_mode: bool, expected_removal: bool
) -> None:
    """Test mode leaves each array task's working tree on disk for debugging."""
    result = _dispatch(
        base_directory=base_directory,
        code_dir_paths=_AIND_CODE_DIR_PATHS,
        test=test_mode,
    )

    script = _script(result)
    assert ('rm -rf "$TASK_DIRECTORY"' in script) is expected_removal


@pytest.mark.ai_generated
def test_dispatch_raises_when_sbatch_fails(base_directory: pathlib.Path) -> None:
    """A failed array submission is surfaced rather than reported as dispatched."""
    failed_result = mock.MagicMock(returncode=1, stdout="", stderr="boom")

    def run(command: list[str], **_: object) -> mock.MagicMock:
        if command[0] == "squeue":
            return mock.MagicMock(returncode=0, stdout="", stderr="")
        return failed_result

    with (
        mock.patch("dandi_compute_code.queue._dispatch.subprocess.run", side_effect=run),
        pytest.raises(RuntimeError, match="sbatch submission of the array dispatcher failed"),
    ):
        dispatch_pipeline_jobs(
            pipeline="aind+ephys",
            code_dir_paths=_AIND_CODE_DIR_PATHS,
            base_directory=base_directory,
            dispatch_config=DispatchConfig(pipeline="aind+ephys"),
            dandiset_id="001697",
        )


@pytest.mark.ai_generated
def test_dispatch_raises_when_sbatch_reports_no_job_id(base_directory: pathlib.Path) -> None:
    """Output without a job ID means the array cannot be tracked, so it is an error."""
    with (
        mock.patch(
            "dandi_compute_code.queue._dispatch.subprocess.run",
            side_effect=_mock_subprocess_run(sbatch_stdout="nothing useful\n"),
        ),
        pytest.raises(RuntimeError, match="Unable to read an array job ID"),
    ):
        dispatch_pipeline_jobs(
            pipeline="aind+ephys",
            code_dir_paths=_AIND_CODE_DIR_PATHS,
            base_directory=base_directory,
            dispatch_config=DispatchConfig(pipeline="aind+ephys"),
            dandiset_id="001697",
        )


@pytest.mark.ai_generated
def test_dispatch_raises_when_squeue_fails(base_directory: pathlib.Path) -> None:
    """Without a usable answer from squeue there is no way to tell a live dispatcher apart."""
    failed_result = mock.MagicMock(returncode=1, stdout="", stderr="squeue: error")

    with (
        mock.patch("dandi_compute_code.queue._dispatch.subprocess.run", return_value=failed_result),
        pytest.raises(RuntimeError, match="squeue: error"),
    ):
        dispatch_pipeline_jobs(
            pipeline="aind+ephys",
            code_dir_paths=_AIND_CODE_DIR_PATHS,
            base_directory=base_directory,
            dispatch_config=DispatchConfig(pipeline="aind+ephys"),
            dandiset_id="001697",
        )


# Capsules of one pipeline normally agree on resources, since one template renders them all.
# They can diverge when a template changed between the releases that prepared them, and an
# array carries a single `#SBATCH` header, so a divergent capsule needs an array of its own.

_LIGHT = CapsuleResources(memory="1GB", cpus_per_task=1, partition="mit_normal", time_limit="12:00:00")
_HEAVY = CapsuleResources(memory="16GB", cpus_per_task=1, partition="mit_preemptable", time_limit="48:00:00")


@pytest.mark.ai_generated
def test_dispatch_splits_capsules_that_ask_for_different_resources(
    base_directory: pathlib.Path,
) -> None:
    """Capsules asking for different things get an array each, so neither is truncated."""
    capsule_resources = {
        _AIND_CODE_DIR_PATHS[0]: _LIGHT,
        _AIND_CODE_DIR_PATHS[1]: _HEAVY,
        _AIND_CODE_DIR_PATHS[2]: _LIGHT,
    }

    result = _dispatch(
        base_directory=base_directory,
        code_dir_paths=_AIND_CODE_DIR_PATHS,
        capsule_resources=capsule_resources,
    )

    assert result.task_count == 3
    assert len(result.arrays) == 2
    assert _manifest(result, 1) == [_AIND_CODE_DIR_PATHS[0], _AIND_CODE_DIR_PATHS[2]]
    assert _manifest(result, 2) == [_AIND_CODE_DIR_PATHS[1]]
    assert "#SBATCH --mem=1GB" in _script(result, 1)
    assert "#SBATCH --mem=16GB" in _script(result, 2)
    assert "#SBATCH --partition=mit_preemptable" in _script(result, 2)


@pytest.mark.ai_generated
def test_dispatch_shares_the_concurrency_limit_across_resource_groups(
    base_directory: pathlib.Path,
) -> None:
    """
    The limit is what the pipeline may run at once in total, not per array.

    Applying it to each array would let a pipeline that split into groups quietly run several
    times its configured limit.
    """
    capsule_resources = {_AIND_CODE_DIR_PATHS[0]: _LIGHT, _AIND_CODE_DIR_PATHS[1]: _HEAVY}

    result = _dispatch(
        base_directory=base_directory,
        code_dir_paths=_AIND_CODE_DIR_PATHS[:2],
        dispatch_config=DispatchConfig(pipeline="aind+ephys", max_concurrent=4),
        capsule_resources=capsule_resources,
    )

    assert "#SBATCH --array=1-1%2" in _script(result, 1)
    assert "#SBATCH --array=1-1%2" in _script(result, 2)


@pytest.mark.ai_generated
def test_dispatch_keeps_one_array_when_every_capsule_agrees(base_directory: pathlib.Path) -> None:
    """The common case stays a single array per pipeline rather than fragmenting."""
    capsule_resources = dict.fromkeys(_AIND_CODE_DIR_PATHS, _LIGHT)

    result = _dispatch(
        base_directory=base_directory,
        code_dir_paths=_AIND_CODE_DIR_PATHS,
        capsule_resources=capsule_resources,
    )

    assert len(result.arrays) == 1
    assert result.task_count == 3


@pytest.mark.ai_generated
def test_dispatch_groups_an_unreadable_capsule_with_the_pipeline_template(
    base_directory: pathlib.Path,
) -> None:
    """A capsule whose own script could not be read falls back rather than being dropped."""
    dispatch_config = DispatchConfig(
        pipeline="aind+ephys",
        memory="1GB",
        cpus_per_task=1,
        partition="mit_normal",
        time_limit="12:00:00",
    )
    capsule_resources = {_AIND_CODE_DIR_PATHS[0]: _LIGHT}

    result = _dispatch(
        base_directory=base_directory,
        code_dir_paths=_AIND_CODE_DIR_PATHS,
        dispatch_config=dispatch_config,
        capsule_resources=capsule_resources,
    )

    assert len(result.arrays) == 1
    assert _manifest(result) == _AIND_CODE_DIR_PATHS


@pytest.mark.ai_generated
def test_dispatch_summary_lines_name_each_arrays_group(base_directory: pathlib.Path) -> None:
    """
    The summary shows one line per array with what that group asked for.

    The grouping decides how the pipeline's limit is shared out, so it is worth reading off
    the dispatch output rather than out of the generated scripts.
    """
    capsule_resources = {_AIND_CODE_DIR_PATHS[0]: _LIGHT, _AIND_CODE_DIR_PATHS[1]: _HEAVY}

    result = _dispatch(
        base_directory=base_directory,
        code_dir_paths=_AIND_CODE_DIR_PATHS[:2],
        dispatch_config=DispatchConfig(pipeline="aind+ephys", max_concurrent=4),
        capsule_resources=capsule_resources,
    )

    lines = result.summary_lines()
    assert lines[0] == "aind+ephys: dispatched 2 capsules as 2 array jobs, one per distinct set of requested resources."
    assert lines[1] == "  array 4242: 1 capsule requesting 1GB / 1 CPU / mit_normal / 12:00:00, at most 2 at a time"
    assert lines[2] == (
        "  array 4242: 1 capsule requesting 16GB / 1 CPU / mit_preemptable / 48:00:00, at most 2 at a time"
    )
    assert lines[3] == f"  logs, manifests and scripts: {result.log_directory}"


@pytest.mark.ai_generated
@pytest.mark.parametrize("status", ["no-pending", "dispatcher-active"])
def test_dispatch_summary_lines_are_a_single_line_when_nothing_was_dispatched(status: str) -> None:
    """With no arrays submitted there are no group lines to show."""
    result = DispatchResult(pipeline="lfp", status=status)

    assert len(result.summary_lines()) == 1


@pytest.mark.ai_generated
def test_dispatch_records_manifests_and_scripts_in_the_central_log_directory(
    base_directory: pathlib.Path,
) -> None:
    """Every minted manifest and generated script is kept under the pipeline's central log directory."""
    capsule_resources = {_AIND_CODE_DIR_PATHS[0]: _LIGHT, _AIND_CODE_DIR_PATHS[1]: _HEAVY}

    result = _dispatch(
        base_directory=base_directory,
        code_dir_paths=_AIND_CODE_DIR_PATHS[:2],
        capsule_resources=capsule_resources,
    )

    expected_log_directory = base_directory / "processing" / "derivatives" / "logs" / "dc-dispatch-aind-ephys"
    assert result.log_directory == expected_log_directory
    timestamp = result.dispatch_directory.name.removeprefix("dc-dispatch-aind-ephys-")
    recorded_file_names = sorted(path.name for path in expected_log_directory.iterdir())
    assert recorded_file_names == [
        f"{timestamp}-dispatch-1.sh",
        f"{timestamp}-dispatch-2.sh",
        f"{timestamp}-manifest-1.txt",
        f"{timestamp}-manifest-2.txt",
    ]


@pytest.mark.ai_generated
def test_dispatch_script_writes_its_output_to_the_central_log_directory(
    base_directory: pathlib.Path,
) -> None:
    """Array task output goes to the central log directory, named after the dispatch and its group."""
    result = _dispatch(base_directory=base_directory, code_dir_paths=_AIND_CODE_DIR_PATHS)

    timestamp = result.dispatch_directory.name.removeprefix("dc-dispatch-aind-ephys-")
    expected_log_file_path = result.log_directory.absolute() / f"{timestamp}-dispatch-1-%A_%a.log"
    script = _script(result)
    assert f"#SBATCH --output={expected_log_file_path}" in script
    assert f'MANIFEST_FILE_PATH="{result.arrays[0].manifest_file_path.absolute()}"' in script


@pytest.mark.ai_generated
def test_dispatch_leaves_only_working_trees_to_the_dispatch_directory(base_directory: pathlib.Path) -> None:
    """Nothing worth keeping is written to the dispatch directory, since cleaning removes it."""
    result = _dispatch(base_directory=base_directory, code_dir_paths=_AIND_CODE_DIR_PATHS)

    assert list(result.dispatch_directory.iterdir()) == []
    script = _script(result)
    assert f'TASK_DIRECTORY="{result.dispatch_directory.absolute()}/task-' in script


# The tests below run the generated array script for real under bash, with `dandi` replaced by
# a stub that "downloads" a fake capsule, optionally with a claim marker already on it. The
# SLURM variables a real array task sees are set by hand.

_NEEDS_BASH = pytest.mark.skipif(shutil.which("bash") is None, reason="needs bash")

_CLAIM_ID = "100_1"

#: Loops until it hears USR1, so it finishes only if the batch shell passes that signal on.
_CAPSULE_WAITING_FOR_USR1 = """#!/bin/bash
#SBATCH --output={log_directory}/job-%j_slurm.log
trap 'echo heard > "{record_directory}/capsule_heard_usr1"; exit 1' USR1
echo "capsule started"
while true; do sleep 0.1; done
"""

#: Takes a moment to wrap up after TERM and logs while doing so, as the AIND capsule does.
_CAPSULE_WRAPPING_UP_ON_TERM = """#!/bin/bash
#SBATCH --output={log_directory}/job-%j_slurm.log
trap 'sleep 0.5; echo "capsule wrapping up"; exit 3' TERM
echo "capsule started"
while true; do sleep 0.1; done
"""

_CAPSULE_FINISHING_AT_ONCE = """#!/bin/bash
#SBATCH --output={log_directory}/job-%j_slurm.log
echo ran > "{record_directory}/capsule_ran"
echo "capsule started"
"""

_FAKE_DANDI = """#!/bin/bash
echo "$1" >> "$FAKE_RECORD_DIRECTORY/dandi_calls"
if [ "$1" = "download" ]; then
    target="${*: -1}"
    target="${target#dandi://dandi/}"
    mkdir -p "$target"
    cp "$FAKE_CAPSULE_SCRIPT" "$target/submit.sh"
    if [ -n "${FAKE_MARKER_CONTENT:-}" ]; then
        echo "$FAKE_MARKER_CONTENT" > "$target/submitted_date-2026+01+01_time-00+00+00"
    fi
fi
"""


def _wait_for(file_path: pathlib.Path, /, *, text: str = "", timeout_seconds: float = 20.0) -> None:
    deadline = time.monotonic() + timeout_seconds
    while not file_path.exists() or text not in file_path.read_text():
        if time.monotonic() > deadline:
            message = f"{file_path} never appeared with {text!r}"
            raise TimeoutError(message)
        time.sleep(0.05)


def _start_array_task(
    *,
    script_file_path: pathlib.Path,
    tmp_path: pathlib.Path,
    capsule_script: str,
    marker_content: str = "",
) -> subprocess.Popen:
    """Run array task 1 of array job 100 with `dandi` stubbed, in a process group of its own."""
    record_directory = tmp_path / "records"
    record_directory.mkdir(exist_ok=True)
    fake_capsule_script_path = tmp_path / "fake_submit.sh"
    fake_capsule_script_path.write_text(
        capsule_script.format(log_directory=tmp_path / "capsule_logs", record_directory=record_directory)
    )
    stub_directory = tmp_path / "stubs"
    stub_directory.mkdir(exist_ok=True)
    fake_dandi_path = stub_directory / "dandi"
    fake_dandi_path.write_text(_FAKE_DANDI)
    fake_dandi_path.chmod(0o755)

    environment = {
        **os.environ,
        "PATH": f"{stub_directory}{os.pathsep}{os.environ['PATH']}",
        "FAKE_CAPSULE_SCRIPT": str(fake_capsule_script_path),
        "FAKE_MARKER_CONTENT": marker_content,
        "FAKE_RECORD_DIRECTORY": str(record_directory),
        "SLURM_ARRAY_TASK_ID": "1",
        "SLURM_ARRAY_JOB_ID": "100",
        "SLURM_JOB_ID": "101",
    }
    process = subprocess.Popen(
        ["bash", str(script_file_path)],
        env=environment,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        start_new_session=True,
    )
    return process


def _finish(process: subprocess.Popen, /) -> str:
    try:
        output, _ = process.communicate(timeout=30)
    finally:
        if process.poll() is None:
            os.killpg(process.pid, signal.SIGKILL)
    return output


@pytest.mark.ai_generated
@_NEEDS_BASH
def test_array_task_passes_the_time_limit_warning_on_to_its_capsule(
    base_directory: pathlib.Path,
    tmp_path: pathlib.Path,
) -> None:
    """
    SLURM warns only the batch shell, so the capsule hears USR1 only because it is passed on.

    The capsule's own exit status then has to come back out as the array task's.
    """
    result = _dispatch(
        base_directory=base_directory,
        code_dir_paths=_AIND_CODE_DIR_PATHS[:1],
        dispatch_config=DispatchConfig(pipeline="aind+ephys", signal="B:USR1@600"),
    )
    process = _start_array_task(
        script_file_path=result.arrays[0].script_file_path,
        tmp_path=tmp_path,
        capsule_script=_CAPSULE_WAITING_FOR_USR1,
    )
    _wait_for(tmp_path / "capsule_logs" / "job-101_slurm.log", text="capsule started")

    process.send_signal(signal.SIGUSR1)
    output = _finish(process)

    assert (tmp_path / "records" / "capsule_heard_usr1").exists()
    assert process.returncode == 1, output
    assert "exited with status 1" in output


@pytest.mark.ai_generated
@_NEEDS_BASH
def test_array_task_lets_its_capsule_wrap_up_when_slurm_stops_it(
    base_directory: pathlib.Path,
    tmp_path: pathlib.Path,
) -> None:
    """
    SLURM stops a task by sending TERM to every process in it at once.

    The batch shell and the `tee` keeping the capsule's log have to outlast the capsule, or the
    capsule's wrap-up is cut short and goes unlogged.
    """
    result = _dispatch(base_directory=base_directory, code_dir_paths=_AIND_CODE_DIR_PATHS[:1])
    process = _start_array_task(
        script_file_path=result.arrays[0].script_file_path,
        tmp_path=tmp_path,
        capsule_script=_CAPSULE_WRAPPING_UP_ON_TERM,
    )
    capsule_log_file_path = tmp_path / "capsule_logs" / "job-101_slurm.log"
    _wait_for(capsule_log_file_path, text="capsule started")

    os.killpg(process.pid, signal.SIGTERM)
    output = _finish(process)

    assert process.returncode == 3, output
    assert "capsule wrapping up" in capsule_log_file_path.read_text()


#: Stops as the AIND capsule does once it has had its task requeued after the time limit warning.
_CAPSULE_REQUEUED_ON_USR1 = """#!/bin/bash
#SBATCH --output={log_directory}/job-%j_slurm.log
trap 'echo "attempt ${{SLURM_RESTART_COUNT:-0}} requeued"; exit 75' USR1
echo "attempt ${{SLURM_RESTART_COUNT:-0}} started"
while true; do sleep 0.1; done
"""


@pytest.mark.ai_generated
def test_dispatch_script_lets_slurm_requeue_its_tasks(base_directory: pathlib.Path) -> None:
    """A capsule cut off by its time limit or by preemption asks for its array task to be requeued."""
    result = _dispatch(base_directory=base_directory, code_dir_paths=_AIND_CODE_DIR_PATHS)

    script = _script(result)
    assert "#SBATCH --requeue" in script
    assert "#SBATCH --open-mode=append" in script


@pytest.mark.ai_generated
@_NEEDS_BASH
def test_requeued_array_task_runs_its_capsule_again_and_appends_to_its_log(
    base_directory: pathlib.Path,
    tmp_path: pathlib.Path,
) -> None:
    """
    A task requeued after its capsule's time limit keeps its IDs and its claim, so it runs the capsule again.

    The earlier attempt's log is kept, and its working tree is left in place for the next attempt.
    """
    result = _dispatch(
        base_directory=base_directory,
        code_dir_paths=_AIND_CODE_DIR_PATHS[:1],
        dispatch_config=DispatchConfig(pipeline="aind+ephys", signal="B:USR1@600"),
    )
    capsule_log_file_path = tmp_path / "capsule_logs" / "job-101_slurm.log"

    first_attempt = _start_array_task(
        script_file_path=result.arrays[0].script_file_path,
        tmp_path=tmp_path,
        capsule_script=_CAPSULE_REQUEUED_ON_USR1,
    )
    _wait_for(capsule_log_file_path, text="attempt 0 started")
    first_attempt.send_signal(signal.SIGUSR1)
    first_output = _finish(first_attempt)

    second_attempt = _start_array_task(
        script_file_path=result.arrays[0].script_file_path,
        tmp_path=tmp_path,
        capsule_script=_CAPSULE_REQUEUED_ON_USR1.replace("${{SLURM_RESTART_COUNT:-0}}", "1"),
        marker_content=_CLAIM_ID,
    )
    _wait_for(capsule_log_file_path, text="attempt 1 started")
    second_attempt.send_signal(signal.SIGUSR1)
    second_output = _finish(second_attempt)

    assert first_attempt.returncode == 75, first_output
    assert "stopped for a requeue of this task" in first_output
    assert "running it again" in second_output
    assert second_attempt.returncode == 75, second_output
    assert capsule_log_file_path.read_text().splitlines() == [
        "attempt 0 started",
        "attempt 0 requeued",
        "attempt 1 started",
        "attempt 1 requeued",
    ]
    assert (result.dispatch_directory / "task-100-1").is_dir()


@pytest.mark.ai_generated
@_NEEDS_BASH
@pytest.mark.parametrize(
    ("marker_content", "expected_to_run", "expected_to_claim"),
    [
        pytest.param("", True, True, id="unclaimed"),
        pytest.param(_CLAIM_ID, True, False, id="claimed-by-this-task-before-a-requeue"),
        pytest.param("1", False, False, id="claimed-by-another-run"),
    ],
)
def test_array_task_runs_a_capsule_only_under_its_own_claim(
    base_directory: pathlib.Path,
    tmp_path: pathlib.Path,
    marker_content: str,
    expected_to_run: bool,
    expected_to_claim: bool,
) -> None:
    """
    A requeued task keeps its IDs, so a claim carrying them is its own from before the requeue.

    Any other claim belongs to a run that still owns the capsule.
    """
    result = _dispatch(base_directory=base_directory, code_dir_paths=_AIND_CODE_DIR_PATHS[:1], test=True)
    process = _start_array_task(
        script_file_path=result.arrays[0].script_file_path,
        tmp_path=tmp_path,
        capsule_script=_CAPSULE_FINISHING_AT_ONCE,
        marker_content=marker_content,
    )
    output = _finish(process)

    assert process.returncode == 0, output
    assert (tmp_path / "records" / "capsule_ran").exists() == expected_to_run
    dandi_calls = (tmp_path / "records" / "dandi_calls").read_text().split()
    assert ("upload" in dandi_calls) == expected_to_claim
    if expected_to_claim:
        capsule_code_directory = result.dispatch_directory / "task-100-1" / "001697" / _AIND_CODE_DIR_PATHS[0]
        markers = list(capsule_code_directory.glob("submitted_date-*"))
        assert [marker.read_text().strip() for marker in markers] == [_CLAIM_ID]


@pytest.mark.ai_generated
@_NEEDS_BASH
@pytest.mark.parametrize("signal_request", ["B:USR1@600", ""])
def test_generated_array_script_is_valid_bash(base_directory: pathlib.Path, signal_request: str) -> None:
    """The template renders to a script bash can parse, with or without a signal."""
    result = _dispatch(
        base_directory=base_directory,
        code_dir_paths=_AIND_CODE_DIR_PATHS,
        dispatch_config=DispatchConfig(pipeline="aind+ephys", signal=signal_request),
    )

    check = subprocess.run(["bash", "-n", str(result.arrays[0].script_file_path)], capture_output=True, text=True)

    assert check.returncode == 0, check.stderr


@pytest.mark.ai_generated
def test_dispatch_leaves_out_a_capsule_whose_path_jobs_do_not_support(
    base_directory: pathlib.Path, caplog: pytest.LogCaptureFixture
) -> None:
    """A capsule formed before preparation checked its asset's path can still be pending."""
    unsupported_code_dir_path = "derivatives/dandiset-000409/sub-`a`/pipeline-aind+ephys/job-240101abc127/code"
    with caplog.at_level("WARNING"):
        result = _dispatch(
            base_directory=base_directory, code_dir_paths=[unsupported_code_dir_path, *_AIND_CODE_DIR_PATHS]
        )

    assert _manifest(result) == _AIND_CODE_DIR_PATHS
    assert "contains characters that jobs do not support" in caplog.text


@pytest.mark.ai_generated
def test_dispatch_script_turns_off_core_dumps_before_running_the_capsule(base_directory: pathlib.Path) -> None:
    """A capsule formed before its own script did so must not upload a core dump."""
    script = _script(_dispatch(base_directory=base_directory, code_dir_paths=_AIND_CODE_DIR_PATHS))

    assert script.index("ulimit -c 0") < script.index("dandi download")
