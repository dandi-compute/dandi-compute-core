import os
import pathlib
import shutil
import signal
import subprocess
import time

import pytest

from dandi_compute_code.aind_ephys_pipeline import generate_aind_ephys_submission_script

# The submission script is run for real under bash, with every cluster tool it calls replaced
# by a stub on PATH. The Nextflow stub records its arguments and then runs until it is
# terminated, standing in for a run whose steps are still queued when the time limit nears.

_NEXTFLOW_STUB = """#!/bin/bash
echo "$@" > "$STUB_RECORD_DIRECTORY/nextflow_arguments"
trap 'echo terminated > "$STUB_RECORD_DIRECTORY/nextflow_terminated"; exit 143' TERM
while true; do sleep 0.1; done
"""
_DANDI_STUB = """#!/bin/bash
echo "$PWD $*" >> "$STUB_RECORD_DIRECTORY/dandi_calls"
"""
_NO_OP_STUB = "#!/bin/bash\n"
# Answers `show job` with the line the test sets and `requeue` with the exit status it sets.
_SCONTROL_STUB = """#!/bin/bash
echo "$*" >> "$STUB_RECORD_DIRECTORY/scontrol_calls"
if [ "$1" = "show" ]; then
    echo "$FAKE_SCONTROL_SHOW_JOB"
fi
if [ "$1" = "requeue" ]; then
    exit "${FAKE_SCONTROL_REQUEUE_STATUS:-0}"
fi
"""


_LEAK_STUB = """#!/bin/bash
echo leak >> "$STUB_RECORD_DIRECTORY/leaks"
"""
_SHELL_SYNTAX_DIRECTORY_NAMES = [
    "with space (a) & b",
    "`leak`",
    "$(leak)",
    "a;leak;b",
    'a"leak"b',
    "a'leak'b",
]


@pytest.fixture
def capsule_directory_name() -> str:
    return "capsule"


@pytest.fixture
def capsule(
    request: pytest.FixtureRequest, tmp_path: pathlib.Path, capsule_directory_name: str
) -> dict[str, pathlib.Path]:
    """
    A rendered capsule script, its directories, and stubs standing in for the cluster tools.

    The pipeline version is v1.1.0 unless a test parametrizes this fixture indirectly with another.
    """
    pipeline_version = getattr(request, "param", "v1.1.0")
    capsule_directory = tmp_path / "001697" / capsule_directory_name
    log_directory = capsule_directory / "logs"
    results_directory = capsule_directory / "intermediate"
    log_directory.mkdir(parents=True)
    results_directory.mkdir()
    (results_directory / "partial_output.txt").write_text("partial")

    # Blobs in the archive mirror are named by content ID alone, with no `.nwb` suffix.
    nwb_file_path = tmp_path / "blobs" / "db5" / "42d" / "db542d25-ecb9-4a27-a784-548f38deffa4"
    nwb_file_path.parent.mkdir(parents=True)
    nwb_file_path.write_text("nwb")
    work_directory = tmp_path / "work" / "job-test"

    script_file_path = capsule_directory / "submit.sh"
    generate_aind_ephys_submission_script(
        script_file_path=script_file_path,
        log_directory=str(log_directory),
        nwb_file_path=str(nwb_file_path),
        results_directory=str(results_directory),
        work_directory=str(work_directory),
        apptainer_cache_directory=str(tmp_path / "work" / "apptainer_cache"),
        environment_directory=str(tmp_path / "environment"),
        config_file_path=str(tmp_path / "pipeline.config"),
        pipeline_file_path=str(tmp_path / "main_multi_backend.nf"),
        pipeline_repo_directory=str(tmp_path / "pipeline_repo"),
        pipeline_version=pipeline_version,
        temp_name="prepare-job-test",
        done_tracker_file_path=str(tmp_path / "done.txt"),
        params_file_path=str(tmp_path / "params.json"),
    )

    stub_directory = tmp_path / "stubs"
    stub_directory.mkdir()
    stubs = {"nextflow": _NEXTFLOW_STUB, "dandi": _DANDI_STUB, "scontrol": _SCONTROL_STUB}
    stubs.update({"pip": _NO_OP_STUB, "git": _NO_OP_STUB, "leak": _LEAK_STUB})
    stubs.update({"conda": _NO_OP_STUB, "module": _NO_OP_STUB, "tree": _NO_OP_STUB})
    for name, content in stubs.items():
        stub_file_path = stub_directory / name
        stub_file_path.write_text(content)
        stub_file_path.chmod(0o755)

    record_directory = tmp_path / "records"
    record_directory.mkdir()

    paths = {
        "script": script_file_path,
        "capsule": capsule_directory,
        "results": results_directory,
        "stubs": stub_directory,
        "records": record_directory,
        "done_tracker": tmp_path / "done.txt",
        "nwb_file": nwb_file_path,
        "work": work_directory,
    }
    return paths


def _wait_for(file_path: pathlib.Path, /, *, timeout_seconds: float = 20.0) -> None:
    deadline = time.monotonic() + timeout_seconds
    while not file_path.exists():
        if time.monotonic() > deadline:
            message = f"{file_path} never appeared"
            raise TimeoutError(message)
        time.sleep(0.05)


@pytest.mark.ai_generated
def test_submission_script_asks_to_be_warned_ahead_of_its_time_limit(capsule: dict[str, pathlib.Path]) -> None:
    """The warning is what gives the script time to upload its logs before SLURM kills it."""
    script = capsule["script"].read_text()

    assert "#SBATCH --signal=B:USR1@600" in script


@pytest.mark.ai_generated
def test_submission_script_lets_slurm_requeue_it(capsule: dict[str, pathlib.Path]) -> None:
    """A capsule submitted on its own, outside a dispatch array, can still be requeued."""
    script = capsule["script"].read_text()

    assert "#SBATCH --requeue" in script


_RUNNING = "JobId=101 ArrayJobId=100 ArrayTaskId=1 JobState=RUNNING Reason=None Requeue=1 PreemptTime=None"
_PREEMPTED = "JobId=101 ArrayJobId=100 ArrayTaskId=1 JobState=RUNNING Requeue=1 PreemptTime=2026-12-01T10:00:00"
_REQUEUED = "JobId=101 ArrayJobId=100 ArrayTaskId=1 JobState=REQUEUED Requeue=1 PreemptTime=None"
_CANCELLED = "JobId=101 ArrayJobId=100 ArrayTaskId=1 JobState=CANCELLED Requeue=1 PreemptTime=None"
_IN_ARRAY_TASK = {"SLURM_ARRAY_JOB_ID": "100", "SLURM_ARRAY_TASK_ID": "1", "SLURM_JOB_ID": "101"}


def _stop_while_running(
    *, capsule: dict[str, pathlib.Path], stop_signal: signal.Signals, slurm_environment: dict[str, str]
) -> tuple[subprocess.Popen, str]:
    """Run the script until Nextflow starts, send the signal, and return the finished process and its output."""
    environment = {key: value for key, value in os.environ.items() if not key.startswith("SLURM_")} | {
        "PATH": f"{capsule['stubs']}{os.pathsep}{os.environ['PATH']}",
        "STUB_RECORD_DIRECTORY": str(capsule["records"]),
        **slurm_environment,
    }
    process = subprocess.Popen(
        ["bash", str(capsule["script"])],
        env=environment,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
    )
    try:
        _wait_for(capsule["records"] / "nextflow_arguments")
        process.send_signal(stop_signal)
        output, _ = process.communicate(timeout=60)
    finally:
        if process.poll() is None:
            process.kill()
    return process, output


def _calls(file_path: pathlib.Path, /) -> list[str]:
    calls = file_path.read_text().splitlines() if file_path.exists() else []
    return calls


@pytest.mark.ai_generated
@pytest.mark.skipif(shutil.which("bash") is None, reason="needs bash")
@pytest.mark.parametrize(
    ("stop_signal", "slurm_environment", "show_job", "expected_scontrol_calls"),
    [
        pytest.param(signal.SIGUSR1, _IN_ARRAY_TASK, _RUNNING, ["requeue 100_1"], id="time-limit-in-array-task"),
        pytest.param(
            signal.SIGUSR1,
            {**_IN_ARRAY_TASK, "SLURM_RESTART_COUNT": "5"},
            _RUNNING,
            ["requeue 100_1"],
            id="time-limit-on-last-requeue",
        ),
        pytest.param(signal.SIGUSR1, {"SLURM_JOB_ID": "555"}, _RUNNING, ["requeue 555"], id="time-limit-alone"),
        pytest.param(
            signal.SIGTERM,
            _IN_ARRAY_TASK,
            _PREEMPTED,
            ["show job -o 100_1", "show job -o 100_1", "requeue 100_1"],
            id="preempted-in-grace-period",
        ),
        pytest.param(
            signal.SIGTERM,
            _IN_ARRAY_TASK,
            _REQUEUED,
            ["show job -o 100_1", "show job -o 100_1"],
            id="already-requeued-by-slurm",
        ),
    ],
)
def test_submission_script_requeues_a_run_cut_off_by_its_time_limit_or_preemption(
    capsule: dict[str, pathlib.Path],
    stop_signal: signal.Signals,
    slurm_environment: dict[str, str],
    show_job: str,
    expected_scontrol_calls: list[str],
) -> None:
    """
    A run cut off before its steps could finish is requeued, not failed, so it resumes from the finished steps.

    Nextflow is stopped first, which cancels the steps it submitted. Nothing is uploaded, since
    any log on the archive marks the capsule failed. Partial results are removed, while the work
    directory that `-resume` reads is left alone.
    """
    capsule["work"].mkdir(parents=True)
    (capsule["work"] / "cached_step").write_text("cached")

    process, output = _stop_while_running(
        capsule=capsule,
        stop_signal=stop_signal,
        slurm_environment={**slurm_environment, "FAKE_SCONTROL_SHOW_JOB": show_job},
    )

    assert process.returncode == 75, output
    assert (capsule["records"] / "nextflow_terminated").exists()
    assert "-resume" in (capsule["records"] / "nextflow_arguments").read_text().split()
    assert _calls(capsule["records"] / "scontrol_calls") == expected_scontrol_calls
    assert _calls(capsule["records"] / "dandi_calls") == []
    assert not capsule["results"].exists()
    assert (capsule["work"] / "cached_step").read_text() == "cached"
    assert not capsule["done_tracker"].exists()


@pytest.mark.ai_generated
@pytest.mark.skipif(shutil.which("bash") is None, reason="needs bash")
@pytest.mark.parametrize(
    ("stop_signal", "slurm_environment", "show_job", "requeue_status"),
    [
        pytest.param(
            signal.SIGUSR1, {**_IN_ARRAY_TASK, "SLURM_RESTART_COUNT": "6"}, _RUNNING, "0", id="time-limit-past-the-cap"
        ),
        pytest.param(signal.SIGUSR1, _IN_ARRAY_TASK, _RUNNING, "1", id="time-limit-requeue-refused"),
        pytest.param(signal.SIGUSR1, {}, _RUNNING, "0", id="time-limit-outside-slurm"),
        pytest.param(signal.SIGTERM, _IN_ARRAY_TASK, _CANCELLED, "0", id="cancelled"),
        pytest.param(
            signal.SIGTERM, {**_IN_ARRAY_TASK, "SLURM_RESTART_COUNT": "6"}, _PREEMPTED, "0", id="preempted-past-the-cap"
        ),
        pytest.param(signal.SIGTERM, _IN_ARRAY_TASK, _PREEMPTED, "1", id="preempted-requeue-refused"),
        pytest.param(signal.SIGTERM, _IN_ARRAY_TASK, "", "0", id="stopped-without-scontrol-answer"),
    ],
)
def test_submission_script_stops_nextflow_and_uploads_logs_when_it_cannot_be_requeued(
    capsule: dict[str, pathlib.Path],
    stop_signal: signal.Signals,
    slurm_environment: dict[str, str],
    show_job: str,
    requeue_status: str,
) -> None:
    """
    A run cut off early that will not run again reads as failed, with logs, rather than stalled without any.

    That covers a run past its requeue cap, one SLURM refuses to requeue, and one stopped by
    `scancel`. Partial results are removed first so that they are not uploaded as the capsule's output.
    """
    process, output = _stop_while_running(
        capsule=capsule,
        stop_signal=stop_signal,
        slurm_environment={
            **slurm_environment,
            "FAKE_SCONTROL_SHOW_JOB": show_job,
            "FAKE_SCONTROL_REQUEUE_STATUS": requeue_status,
        },
    )

    assert process.returncode == 1, output
    assert (capsule["records"] / "nextflow_terminated").exists()
    assert not capsule["results"].exists()
    assert _calls(capsule["records"] / "dandi_calls") == [f"{capsule['capsule']} upload --validation skip"]
    assert not capsule["done_tracker"].exists()


# Stands in for a run that finishes, leaving the outputs a 1.5.0 release publishes.
_COMPLETING_NEXTFLOW_STUB = """#!/bin/bash
echo "$NXF_SYNTAX_PARSER" > "$STUB_RECORD_DIRECTORY/nextflow_syntax_parser"
ulimit -c > "$STUB_RECORD_DIRECTORY/nextflow_core_limit"
mkdir -p "$RESULTS_PATH/nwb" "$RESULTS_PATH/nextflow" "$RESULTS_PATH/visualization" "$RESULTS_PATH/postprocessed"
echo trace > "$RESULTS_PATH/nextflow/trace.txt"
echo provenance > "$RESULTS_PATH/provenance.json"
"""


def _run_to_completion(
    *, capsule: dict[str, pathlib.Path], nextflow_stub: str = _COMPLETING_NEXTFLOW_STUB
) -> subprocess.CompletedProcess:
    (capsule["stubs"] / "nextflow").write_text(nextflow_stub)
    environment = {
        **os.environ,
        "PATH": f"{capsule['stubs']}{os.pathsep}{os.environ['PATH']}",
        "STUB_RECORD_DIRECTORY": str(capsule["records"]),
    }
    completed = subprocess.run(
        ["bash", str(capsule["script"])], env=environment, capture_output=True, text=True, timeout=60
    )
    return completed


@pytest.mark.ai_generated
@pytest.mark.skipif(shutil.which("bash") is None, reason="needs bash")
def test_submission_script_uploads_the_run_provenance_with_the_logs(capsule: dict[str, pathlib.Path]) -> None:
    """The `provenance.json` releases from 1.5.0 write beside their results is kept, not deleted with them."""
    completed = _run_to_completion(capsule=capsule)

    assert completed.returncode == 0, completed.stdout + completed.stderr
    assert (capsule["capsule"] / "logs" / "provenance.json").read_text() == "provenance\n"
    assert (capsule["capsule"] / "logs" / "trace.txt").read_text() == "trace\n"
    assert not capsule["results"].exists()


@pytest.mark.ai_generated
@pytest.mark.skipif(shutil.which("bash") is None, reason="needs bash")
def test_submission_script_fails_and_keeps_the_outputs_when_the_final_upload_fails(
    capsule: dict[str, pathlib.Path],
) -> None:
    """A run whose outputs never reached the archive must not be marked done."""
    (capsule["stubs"] / "dandi").write_text(_DANDI_STUB + "exit 3\n")

    completed = _run_to_completion(capsule=capsule)

    assert completed.returncode == 3, completed.stdout + completed.stderr
    assert "The final upload exited with status 3" in completed.stdout
    assert not capsule["done_tracker"].exists()
    assert (capsule["capsule"] / "derivatives" / "nwb").is_dir()
    assert (capsule["capsule"] / "logs" / "trace.txt").read_text() == "trace\n"


@pytest.mark.ai_generated
@pytest.mark.skipif(shutil.which("bash") is None, reason="needs bash")
@pytest.mark.parametrize("capsule_directory_name", _SHELL_SYNTAX_DIRECTORY_NAMES)
def test_submission_script_runs_in_a_directory_named_with_shell_syntax(capsule: dict[str, pathlib.Path]) -> None:
    completed = _run_to_completion(capsule=capsule)

    assert completed.returncode == 0, completed.stdout + completed.stderr
    assert (capsule["capsule"] / "derivatives" / "nwb").is_dir()
    assert (capsule["capsule"] / "logs" / "trace.txt").read_text() == "trace\n"
    assert not capsule["results"].exists()
    assert _calls(capsule["records"] / "dandi_calls") == [f"{capsule['capsule']} upload --validation skip"]
    assert not (capsule["records"] / "leaks").exists()


@pytest.mark.ai_generated
@pytest.mark.skipif(shutil.which("bash") is None, reason="needs bash")
def test_submission_script_runs_nextflow_with_the_syntax_parser_the_pipeline_is_written_for(
    capsule: dict[str, pathlib.Path],
) -> None:
    """Nextflow 26.04 and later parse with a stricter syntax by default, which the pipeline does not follow."""
    completed = _run_to_completion(capsule=capsule)

    assert completed.returncode == 0, completed.stdout + completed.stderr
    assert (capsule["records"] / "nextflow_syntax_parser").read_text() == "v1\n"


@pytest.mark.ai_generated
@pytest.mark.skipif(shutil.which("bash") is None, reason="needs bash")
@pytest.mark.usefixtures("core_dumps_allowed")
def test_submission_script_runs_nextflow_without_core_dumps(capsule: dict[str, pathlib.Path]) -> None:
    """A core dump would land in the capsule's logs/ folder, where Nextflow runs, and be uploaded."""
    completed = _run_to_completion(capsule=capsule)

    assert completed.returncode == 0, completed.stdout + completed.stderr
    assert (capsule["records"] / "nextflow_core_limit").read_text() == "0\n"


# Records each argument on its own line, so a quoted argument holding spaces reads back whole.
_ARGUMENT_RECORDING_NEXTFLOW_STUB = """#!/bin/bash
printf '%s\\n' "$@" > "$STUB_RECORD_DIRECTORY/nextflow_arguments"
echo "$DATA_PATH" > "$STUB_RECORD_DIRECTORY/nextflow_data_path"
"""


@pytest.mark.ai_generated
@pytest.mark.skipif(shutil.which("bash") is None, reason="needs bash")
@pytest.mark.parametrize("capsule", ["v1.4.1", "1.4.1"], indirect=True)
def test_submission_script_passes_the_blob_as_nwb_files_before_1_5_0(capsule: dict[str, pathlib.Path]) -> None:
    """Up to release 1.4.1 the job dispatch step takes the blob through `--nwb-files`, from its own directory."""
    completed = _run_to_completion(capsule=capsule, nextflow_stub=_ARGUMENT_RECORDING_NEXTFLOW_STUB)

    assert completed.returncode == 0, completed.stdout + completed.stderr
    arguments = (capsule["records"] / "nextflow_arguments").read_text().splitlines()
    assert arguments[-2:] == ["--job_dispatch_args", f"--nwb-files {capsule['nwb_file']}"]
    data_path = (capsule["records"] / "nextflow_data_path").read_text().strip()
    assert data_path == str(capsule["nwb_file"].parent)
    assert not (capsule["work"] / "input").exists()


@pytest.mark.ai_generated
@pytest.mark.skipif(shutil.which("bash") is None, reason="needs bash")
@pytest.mark.parametrize("capsule", ["v1.5.0", "1.5.0", "1.6.0"], indirect=True)
def test_submission_script_links_the_blob_into_an_input_folder_from_1_5_0(capsule: dict[str, pathlib.Path]) -> None:
    """
    From release 1.5.0 the parameters schema rejects `--nwb-files`, which fails the run before any step starts.

    The pipeline is given an input folder instead, holding the blob as its one `.nwb` file.
    """
    completed = _run_to_completion(capsule=capsule, nextflow_stub=_ARGUMENT_RECORDING_NEXTFLOW_STUB)

    assert completed.returncode == 0, completed.stdout + completed.stderr
    arguments = (capsule["records"] / "nextflow_arguments").read_text().splitlines()
    assert not any("job_dispatch_args" in argument or "nwb-files" in argument for argument in arguments)
    data_path = pathlib.Path((capsule["records"] / "nextflow_data_path").read_text().strip())
    assert data_path == capsule["work"] / "input"
    assert sorted(path.name for path in data_path.iterdir()) == [f"{capsule['nwb_file'].name}.nwb"]
    link = data_path / f"{capsule['nwb_file'].name}.nwb"
    assert link.is_symlink()
    assert pathlib.Path(os.readlink(link)) == capsule["nwb_file"]


@pytest.mark.ai_generated
@pytest.mark.skipif(shutil.which("bash") is None, reason="needs bash")
@pytest.mark.parametrize("capsule", ["v1.5.0"], indirect=True)
def test_submission_script_leaves_the_input_folder_unchanged_when_run_again(capsule: dict[str, pathlib.Path]) -> None:
    """A requeued run finds the input folder as the first run left it, so Nextflow can resume its cached steps."""
    first_run = _run_to_completion(capsule=capsule, nextflow_stub=_ARGUMENT_RECORDING_NEXTFLOW_STUB)
    input_folder = capsule["work"] / "input"
    link = input_folder / f"{capsule['nwb_file'].name}.nwb"
    folder_status_after_first_run = input_folder.stat()
    link_status_after_first_run = link.lstat()

    capsule["results"].mkdir()
    second_run = _run_to_completion(capsule=capsule, nextflow_stub=_ARGUMENT_RECORDING_NEXTFLOW_STUB)

    assert first_run.returncode == 0, first_run.stdout + first_run.stderr
    assert second_run.returncode == 0, second_run.stdout + second_run.stderr
    assert input_folder.stat().st_mtime_ns == folder_status_after_first_run.st_mtime_ns
    assert link.lstat().st_ino == link_status_after_first_run.st_ino


# Stands in for a 1.5.2 run on a recording with two probes. The quality control collector writes each
# probe's plots under its own subfolder with the same file names, and the visualization step does the
# same per recording.
_MULTI_PROBE_NEXTFLOW_STUB = """#!/bin/bash
mkdir -p "$RESULTS_PATH/nextflow" "$RESULTS_PATH/nwb" "$RESULTS_PATH/postprocessed"
echo trace > "$RESULTS_PATH/nextflow/trace.txt"
for probe in ProbeA ProbeB; do
    mkdir -p "$RESULTS_PATH/quality_control/$probe" "$RESULTS_PATH/visualization/$probe"
    echo "$probe drift" > "$RESULTS_PATH/quality_control/$probe/drift_map.png"
    echo "$probe traces" > "$RESULTS_PATH/quality_control/$probe/traces_raw.pdf"
    echo "$probe error" > "$RESULTS_PATH/visualization/$probe/error.txt"
done
echo qc > "$RESULTS_PATH/quality_control.json"
echo links > "$RESULTS_PATH/visualization_output.json"
"""

# Stands in for a run whose visualization and quality control steps failed or were skipped.
_NO_VISUALIZATION_NEXTFLOW_STUB = """#!/bin/bash
mkdir -p "$RESULTS_PATH/nextflow" "$RESULTS_PATH/nwb" "$RESULTS_PATH/postprocessed"
echo trace > "$RESULTS_PATH/nextflow/trace.txt"
"""


def _relative_files(directory: pathlib.Path, /) -> dict[str, str]:
    files = {
        path.relative_to(directory).as_posix(): path.read_text() for path in directory.rglob("*") if path.is_file()
    }
    return files


_EXPECTED_MULTI_PROBE_OUTPUTS = {
    "quality_control.json": "qc\n",
    "visualization/visualization_output.json": "links\n",
    "visualization/ProbeA/error.txt": "ProbeA error\n",
    "visualization/ProbeB/error.txt": "ProbeB error\n",
    "quality_control/ProbeA/drift_map.png": "ProbeA drift\n",
    "quality_control/ProbeA/traces_raw.pdf": "ProbeA traces\n",
    "quality_control/ProbeB/drift_map.png": "ProbeB drift\n",
    "quality_control/ProbeB/traces_raw.pdf": "ProbeB traces\n",
}


@pytest.mark.ai_generated
@pytest.mark.skipif(shutil.which("bash") is None, reason="needs bash")
def test_submission_script_keeps_each_probes_visualization_and_quality_control_output(
    capsule: dict[str, pathlib.Path],
) -> None:
    """
    Plots of the same name from several probes all survive, as do files other than PNGs.

    `quality_control.json` sits beside `quality_control/`, which its plot references are relative to.
    """
    completed = _run_to_completion(capsule=capsule, nextflow_stub=_MULTI_PROBE_NEXTFLOW_STUB)

    assert completed.returncode == 0, completed.stdout + completed.stderr
    derivatives = capsule["capsule"] / "derivatives"
    assert sorted(path.name for path in derivatives.iterdir()) == [
        "nwb",
        "postprocessed",
        "quality_control",
        "quality_control.json",
        "visualization",
    ]
    assert _relative_files(derivatives) == _EXPECTED_MULTI_PROBE_OUTPUTS
    assert not capsule["results"].exists()


@pytest.mark.ai_generated
@pytest.mark.skipif(shutil.which("bash") is None, reason="needs bash")
def test_submission_script_moves_the_other_outputs_when_visualization_and_quality_control_are_missing(
    capsule: dict[str, pathlib.Path],
) -> None:
    """A run whose visualization or quality control step did not finish still has its other outputs uploaded."""
    completed = _run_to_completion(capsule=capsule, nextflow_stub=_NO_VISUALIZATION_NEXTFLOW_STUB)

    assert completed.returncode == 0, completed.stdout + completed.stderr
    assert "mv:" not in completed.stderr
    derivatives = capsule["capsule"] / "derivatives"
    assert sorted(path.name for path in derivatives.iterdir()) == ["nwb", "postprocessed"]
    assert (capsule["capsule"] / "logs" / "trace.txt").read_text() == "trace\n"


# Stands in for a run without FIGPACK_API_KEY. The visualization step publishes no links, so the
# results collector writes neither `visualization_output.json` nor `visualization/`. Only the quality
# control collector's output is left, with one subfolder per stream.
_QUALITY_CONTROL_ONLY_NEXTFLOW_STUB_TEMPLATE = """#!/bin/bash
mkdir -p "$RESULTS_PATH/nextflow" "$RESULTS_PATH/nwb" "$RESULTS_PATH/postprocessed"
echo trace > "$RESULTS_PATH/nextflow/trace.txt"
for stream in {streams}; do
    mkdir -p "$RESULTS_PATH/quality_control/$stream"
    echo "$stream drift" > "$RESULTS_PATH/quality_control/$stream/drift_map.png"
    echo "$stream traces" > "$RESULTS_PATH/quality_control/$stream/traces_raw.pdf"
done
echo qc > "$RESULTS_PATH/quality_control.json"
{visualization_command}
"""


@pytest.mark.ai_generated
@pytest.mark.skipif(shutil.which("bash") is None, reason="needs bash")
@pytest.mark.parametrize(
    "streams",
    [("ProbeA",), ("ProbeA", "ProbeB"), ("ProbeA_shank0", "ProbeA_shank1", "ProbeB")],
    ids=["one-stream", "two-streams", "three-streams"],
)
@pytest.mark.parametrize(
    "visualization_command",
    ["", 'mkdir -p "$RESULTS_PATH/visualization"'],
    ids=["no-visualization-folder", "empty-visualization-folder"],
)
def test_submission_script_keeps_each_streams_quality_control_output_without_visualization_output(
    capsule: dict[str, pathlib.Path], streams: tuple[str, ...], visualization_command: str
) -> None:
    """Every stream's quality control plots are kept when the run leaves no visualization output."""
    nextflow_stub = _QUALITY_CONTROL_ONLY_NEXTFLOW_STUB_TEMPLATE.format(
        streams=" ".join(streams), visualization_command=visualization_command
    )
    completed = _run_to_completion(capsule=capsule, nextflow_stub=nextflow_stub)

    assert completed.returncode == 0, completed.stdout + completed.stderr
    assert "mv:" not in completed.stderr
    derivatives = capsule["capsule"] / "derivatives"
    assert sorted(path.name for path in derivatives.iterdir()) == [
        "nwb",
        "postprocessed",
        "quality_control",
        "quality_control.json",
    ]
    expected_files = {"quality_control.json": "qc\n"}
    for stream in streams:
        expected_files[f"quality_control/{stream}/drift_map.png"] = f"{stream} drift\n"
        expected_files[f"quality_control/{stream}/traces_raw.pdf"] = f"{stream} traces\n"
    assert _relative_files(derivatives) == expected_files
    assert not capsule["results"].exists()


@pytest.mark.ai_generated
@pytest.mark.skipif(shutil.which("bash") is None, reason="needs bash")
def test_submission_script_drops_visualization_output_an_earlier_run_left_when_a_requeued_run_has_none(
    capsule: dict[str, pathlib.Path],
) -> None:
    """Links and folders from an earlier run are not kept beside the quality control output of a run without any."""
    first_run = _run_to_completion(capsule=capsule, nextflow_stub=_MULTI_PROBE_NEXTFLOW_STUB)
    capsule["results"].mkdir()
    nextflow_stub = _QUALITY_CONTROL_ONLY_NEXTFLOW_STUB_TEMPLATE.format(
        streams="ProbeA ProbeB", visualization_command=""
    )
    second_run = _run_to_completion(capsule=capsule, nextflow_stub=nextflow_stub)

    assert first_run.returncode == 0, first_run.stdout + first_run.stderr
    assert second_run.returncode == 0, second_run.stdout + second_run.stderr
    derivatives = capsule["capsule"] / "derivatives"
    assert not (derivatives / "visualization").exists()
    assert _relative_files(derivatives) == {
        "quality_control.json": "qc\n",
        "quality_control/ProbeA/drift_map.png": "ProbeA drift\n",
        "quality_control/ProbeA/traces_raw.pdf": "ProbeA traces\n",
        "quality_control/ProbeB/drift_map.png": "ProbeB drift\n",
        "quality_control/ProbeB/traces_raw.pdf": "ProbeB traces\n",
    }


# Stands in for a run whose last step failed for good after the others wrote their outputs.
_FAILING_NEXTFLOW_STUB = """#!/bin/bash
mkdir -p "$RESULTS_PATH/nextflow" "$RESULTS_PATH/nwb" "$RESULTS_PATH/postprocessed" "$RESULTS_PATH/visualization"
echo trace > "$RESULTS_PATH/nextflow/trace.txt"
echo provenance > "$RESULTS_PATH/provenance.json"
echo units > "$RESULTS_PATH/nwb/units.nwb"
exit 1
"""


@pytest.mark.ai_generated
@pytest.mark.skipif(shutil.which("bash") is None, reason="needs bash")
def test_submission_script_keeps_partial_outputs_under_the_logs_when_nextflow_fails(
    capsule: dict[str, pathlib.Path],
) -> None:
    """
    A run in which a step failed for good never reads as successful, since nothing goes under derivatives/.

    The Nextflow reports and the run provenance go into the logs, since the trace names the
    failed step. The partial outputs of the steps that finished go into `logs/intermediate/` for
    debugging, along with anything else left in the results directory.
    """
    completed = _run_to_completion(capsule=capsule, nextflow_stub=_FAILING_NEXTFLOW_STUB)

    assert completed.returncode == 1, completed.stdout + completed.stderr
    logs = capsule["capsule"] / "logs"
    assert not (capsule["capsule"] / "derivatives").exists()
    assert not capsule["results"].exists()
    assert (logs / "trace.txt").read_text() == "trace\n"
    assert (logs / "provenance.json").read_text() == "provenance\n"
    assert _relative_files(logs / "intermediate") == {"nwb/units.nwb": "units\n", "partial_output.txt": "partial"}
    assert sorted(path.name for path in (logs / "intermediate").iterdir()) == [
        "nwb",
        "partial_output.txt",
        "postprocessed",
        "visualization",
    ]
    dandi_calls = (capsule["records"] / "dandi_calls").read_text().splitlines()
    assert dandi_calls == [f"{capsule['capsule']} upload --validation skip"]
    assert not capsule["done_tracker"].exists()


@pytest.mark.ai_generated
@pytest.mark.skipif(shutil.which("bash") is None, reason="needs bash")
def test_submission_script_replaces_partial_outputs_a_failed_requeued_run_left(
    capsule: dict[str, pathlib.Path],
) -> None:
    """A second failed run replaces the first one's partial outputs rather than nesting inside them."""
    first_run = _run_to_completion(capsule=capsule, nextflow_stub=_FAILING_NEXTFLOW_STUB)
    capsule["results"].mkdir()
    second_run = _run_to_completion(capsule=capsule, nextflow_stub=_FAILING_NEXTFLOW_STUB)

    assert (first_run.returncode, second_run.returncode) == (1, 1)
    intermediate = capsule["capsule"] / "logs" / "intermediate"
    assert sorted(path.name for path in intermediate.iterdir()) == ["nwb", "postprocessed", "visualization"]


@pytest.mark.ai_generated
@pytest.mark.skipif(shutil.which("bash") is None, reason="needs bash")
def test_submission_script_replaces_outputs_a_requeued_run_already_moved(capsule: dict[str, pathlib.Path]) -> None:
    """Moving onto the folders an earlier run left behind replaces them rather than nesting the new ones inside."""
    first_run = _run_to_completion(capsule=capsule, nextflow_stub=_MULTI_PROBE_NEXTFLOW_STUB)
    capsule["results"].mkdir()
    second_run = _run_to_completion(capsule=capsule, nextflow_stub=_MULTI_PROBE_NEXTFLOW_STUB)

    assert first_run.returncode == 0, first_run.stdout + first_run.stderr
    assert second_run.returncode == 0, second_run.stdout + second_run.stderr
    derivatives = capsule["capsule"] / "derivatives"
    assert sorted(path.name for path in derivatives.iterdir()) == [
        "nwb",
        "postprocessed",
        "quality_control",
        "quality_control.json",
        "visualization",
    ]
    assert _relative_files(derivatives) == _EXPECTED_MULTI_PROBE_OUTPUTS
    assert list((derivatives / "nwb").iterdir()) == []
