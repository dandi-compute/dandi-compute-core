import dataclasses
import os
import pathlib
import re
import shutil
import signal
import subprocess
import time

import pytest

from dandi_compute_code.lfp_pipeline import generate_lfp_submission_script

_CONTAINER_IMAGE = "ghcr.io/dandi-compute/dandi-compute-lfp:v0.0.0"
_TEMP_NAME = "prepare-job-xyz"
_MODULES_INIT_FILE_PATH = "/etc/profile.d/modules.sh"

_requires_bash = pytest.mark.skipif(
    shutil.which("bash") is None or os.name != "posix", reason="The submission script runs under bash on POSIX."
)

# Stand-ins for the cluster's tools. Each records how it was called, and each can be told to fail.
_STUB_MODULES_INIT = """
module() {
    echo "module $*" >> "$STUB_CALLS"
    return "${STUB_MODULE_STATUS:-0}"
}
"""
# The apptainer stub runs the command it is given, as `apptainer exec` would inside the image. With
# --cleanenv only the stubs' own settings, PATH and HOME get through, plus the APPTAINERENV_ variables
# under their unprefixed names. The dandi stub refuses --allow-any-path without DANDI_DEVEL, as the
# real DANDI CLI does, and can be told to fail only inside the image.
_STUB_EXECUTABLES = {
    "apptainer": """#!/bin/bash
echo "apptainer $*" >> "$STUB_CALLS"
if [ "$1" = "pull" ]; then
    echo "image" > "$3"
    if [ -n "${STUB_IMAGE_PLACED_DURING_PULL:-}" ]; then
        echo "placed" > "${3%.partial-*}"
    fi
    exit "${STUB_PULL_STATUS:-0}"
fi
shift
clean=""
while [ "${1#--}" != "$1" ]; do
    case "$1" in
        --cleanenv) clean=1 ;;
        --bind) shift ;;
    esac
    shift
done
image="$1"
shift
[ -f "$image" ] || exit 255
if [ -n "$clean" ]; then
    kept=(PATH="$PATH" HOME="$HOME")
    while IFS= read -r line; do
        kept+=("$line")
    done < <(env | grep '^STUB_')
    while IFS= read -r line; do
        kept+=("${line#APPTAINERENV_}")
    done < <(env | grep '^APPTAINERENV_')
    exec env -i STUB_IN_IMAGE=1 "${kept[@]}" "$@"
fi
exec env STUB_IN_IMAGE=1 "$@"
""",
    "duct": """#!/bin/bash
echo "duct $*" >> "$STUB_CALLS"
while [ "${1#--}" != "$1" ]; do
    case "$1" in
        --clobber) shift ;;
        *) shift 2 ;;
    esac
done
exec "$@"
""",
    "python": """#!/bin/bash
echo "python $*" >> "$STUB_CALLS"
output=""
while [ $# -gt 0 ]; do
    if [ "$1" = "--output" ]; then
        output="$2"
    fi
    shift
done
echo "partial" > "$output"
if [ -n "${STUB_CORE_LIMIT_FILE_PATH:-}" ]; then
    ulimit -c > "$STUB_CORE_LIMIT_FILE_PATH"
fi
if [ -n "${STUB_RUN_STARTED_FILE_PATH:-}" ]; then
    touch "$STUB_RUN_STARTED_FILE_PATH"
    sleep 60
fi
exit "${STUB_RUN_STATUS:-0}"
""",
    "leak": """#!/bin/bash
echo "leak" >> "$STUB_CALLS"
""",
    "dandi": """#!/bin/bash
echo "dandi $* from $PWD with token ${DANDI_API_KEY:-none}" >> "$STUB_CALLS"
if [[ " $* " == *" --allow-any-path "* ]] && [ -z "${DANDI_DEVEL:-}" ]; then
    echo "Error: No such option '--allow-any-path'." >&2
    exit 2
fi
if [ -n "${STUB_IN_IMAGE:-}" ] && [ -n "${STUB_IMAGE_UPLOAD_STATUS:-}" ]; then
    exit "$STUB_IMAGE_UPLOAD_STATUS"
fi
exit "${STUB_UPLOAD_STATUS:-0}"
""",
}
_SHELL_SYNTAX_DIRECTORY_NAMES = [
    "with space (a) & b",
    "`leak`",
    "$(leak)",
    "a;leak;b",
    'a"leak"b',
    "a'leak'b",
]
_PID_PLACEHOLDER = "PID"
_UPLOAD_CALL_TEMPLATE = "dandi upload --allow-any-path --validation skip from {dataset_directory} with token {token}"


def _mask_pid(call: str) -> str:
    """Replace the process ID a partial image is named after, which differs on every run."""
    masked_call = re.sub(pattern=r"\.partial-\d+", repl=f".partial-{_PID_PLACEHOLDER}", string=call)
    return masked_call


@dataclasses.dataclass(frozen=True)
class _Capsule:
    script_file_path: pathlib.Path
    dataset_directory: pathlib.Path
    output_nwb_file_path: pathlib.Path
    image_file_path: pathlib.Path
    done_tracker_file_path: pathlib.Path
    calls_file_path: pathlib.Path
    environment: dict[str, str]

    def calls(self) -> list[str]:
        if not self.calls_file_path.exists():
            return []
        return self.calls_file_path.read_text().splitlines()

    def upload_call(self) -> str:
        upload_call = _UPLOAD_CALL_TEMPLATE.format(dataset_directory=self.dataset_directory, token="secret")
        return upload_call

    def run(self, **stub_settings: str) -> subprocess.CompletedProcess:
        result = subprocess.run(
            ["bash", str(self.script_file_path)],
            env={**self.environment, **stub_settings},
            capture_output=True,
            text=True,
            timeout=60,
        )
        return result


def _render(tmp_path: pathlib.Path) -> str:
    script_file_path = tmp_path / "submit.sh"
    generate_lfp_submission_script(
        script_file_path=script_file_path,
        log_directory="/dataset/logs",
        dataset_directory="/dataset",
        container_image=_CONTAINER_IMAGE,
        image_file_path="/work/apptainer_cache/image.img",
        nwb_file_path="/data/blobs/abc/def/0123456789",
        output_nwb_file_path="/dataset/derivatives/nwb/sub-01_desc-lfp_ecephys.nwb",
        parameters_key="default",
        temp_name=_TEMP_NAME,
        done_tracker_file_path="/processing/done.txt",
    )
    return script_file_path.read_text()


@pytest.fixture
def capsule_directory_name() -> str:
    return "job-abc"


@pytest.fixture
def capsule(tmp_path: pathlib.Path, capsule_directory_name: str) -> _Capsule:
    """A rendered capsule in a temporary tree, run against stubs of the cluster's tools."""
    dataset_directory = tmp_path / "001697" / "derivatives" / capsule_directory_name
    log_directory = dataset_directory / "logs"
    log_directory.mkdir(parents=True)
    output_nwb_file_path = dataset_directory / "derivatives" / "nwb" / "sub-01_desc-lfp_ecephys.nwb"
    image_file_path = tmp_path / "work" / "apptainer_cache" / "image.img"
    done_tracker_file_path = tmp_path / "done.txt"
    script_file_path = dataset_directory / "code" / "submit.sh"
    script_file_path.parent.mkdir()

    generate_lfp_submission_script(
        script_file_path=script_file_path,
        log_directory=str(log_directory),
        dataset_directory=str(dataset_directory),
        container_image=_CONTAINER_IMAGE,
        image_file_path=str(image_file_path),
        nwb_file_path=str(tmp_path / "blob"),
        output_nwb_file_path=str(output_nwb_file_path),
        parameters_key="default",
        temp_name=_TEMP_NAME,
        done_tracker_file_path=str(done_tracker_file_path),
    )

    # The module system only exists on the cluster, so its init script is swapped for the stub.
    modules_init_file_path = tmp_path / "modules.sh"
    modules_init_file_path.write_text(_STUB_MODULES_INIT)
    script = script_file_path.read_text()
    script_file_path.write_text(script.replace(_MODULES_INIT_FILE_PATH, str(modules_init_file_path)))

    stub_directory = tmp_path / "bin"
    stub_directory.mkdir()
    for name, content in _STUB_EXECUTABLES.items():
        stub_file_path = stub_directory / name
        stub_file_path.write_text(content)
        stub_file_path.chmod(0o755)

    calls_file_path = tmp_path / "calls.txt"
    environment = {
        "PATH": f"{stub_directory}{os.pathsep}{os.environ['PATH']}",
        "HOME": str(tmp_path),
        "STUB_CALLS": str(calls_file_path),
        "DANDI_API_KEY": "secret",
    }
    return _Capsule(
        script_file_path=script_file_path,
        dataset_directory=dataset_directory,
        output_nwb_file_path=output_nwb_file_path,
        image_file_path=image_file_path,
        done_tracker_file_path=done_tracker_file_path,
        calls_file_path=calls_file_path,
        environment=environment,
    )


@pytest.mark.ai_generated
def test_rendered_script_has_sbatch_header(tmp_path) -> None:
    script = _render(tmp_path)

    assert script.startswith("#!/bin/bash")
    assert "#SBATCH --job-name=dc-LFP" in script
    assert "#SBATCH --output=/dataset/logs/job-%j_slurm.log" in script


@pytest.mark.ai_generated
def test_rendered_script_runs_every_step_from_the_image(tmp_path) -> None:
    script = _render(tmp_path)

    assert "datalad" not in script
    assert "conda" not in script
    assert "miniforge" not in script
    assert "module load apptainer" in script
    assert "duct --fail-time 0 --clobber --output-prefix /dataset/logs/duct_ " in script
    assert "export APPTAINERENV_DANDI_DEVEL=1" in script
    assert f'apptainer pull --disable-cache "$PARTIAL_IMAGE_FILE_PATH" docker://{_CONTAINER_IMAGE}' in script
    assert "IMAGE_FILE_PATH=/work/apptainer_cache/image.img\n" in script
    assert 'BIND_PATHS="/orcd/data/dandi/001:/orcd/data/dandi/001,/orcd/data/dandi/002:/orcd/data/dandi/002"' in script
    assert 'apptainer exec --cleanenv --bind "$BIND_PATHS" "$IMAGE_FILE_PATH" "$@"' in script


@pytest.mark.ai_generated
def test_rendered_script_invokes_pipeline_on_input_path(tmp_path) -> None:
    script = _render(tmp_path)

    assert "python -m dandi_compute_code.lfp_pipeline" in script
    assert "--input /data/blobs/abc/def/0123456789 " in script
    assert "--output /dataset/derivatives/nwb/sub-01_desc-lfp_ecephys.nwb " in script
    assert "--params default\n" in script


@pytest.mark.ai_generated
def test_rendered_script_uploads_from_an_exit_trap_set_before_any_setup(tmp_path) -> None:
    script = _render(tmp_path)

    assert script.index("trap upload_capsule EXIT") < script.index(f"source {_MODULES_INIT_FILE_PATH}")
    assert "run_in_image dandi upload --allow-any-path --validation skip" in script
    assert "DANDI_DEVEL=1 dandi upload --allow-any-path --validation skip" in script
    assert f"echo {_TEMP_NAME} >> /processing/done.txt" in script


@_requires_bash
@pytest.mark.ai_generated
def test_successful_run_keeps_its_output_and_uploads_the_capsule(capsule: _Capsule, tmp_path: pathlib.Path) -> None:
    result = capsule.run()

    assert result.returncode == 0, result.stdout + result.stderr
    assert capsule.output_nwb_file_path.read_text() == "partial\n"
    assert capsule.image_file_path.read_text() == "image\n"
    assert capsule.done_tracker_file_path.read_text() == f"{_TEMP_NAME}\n"
    exec_prefix = (
        "apptainer exec --cleanenv --bind "
        "/orcd/data/dandi/001:/orcd/data/dandi/001,/orcd/data/dandi/002:/orcd/data/dandi/002 "
        f"{capsule.image_file_path}"
    )
    pipeline_call = (
        f"python -m dandi_compute_code.lfp_pipeline --input {tmp_path / 'blob'} "
        f"--output {capsule.output_nwb_file_path} --params default"
    )
    duct_call = (
        f"duct --fail-time 0 --clobber --output-prefix {capsule.dataset_directory / 'logs'}/duct_ {pipeline_call}"
    )
    upload_call = "dandi upload --allow-any-path --validation skip"
    expected_calls = [
        "module load apptainer",
        f"apptainer pull --disable-cache {capsule.image_file_path}.partial-{_PID_PLACEHOLDER} docker://{_CONTAINER_IMAGE}",
        f"{exec_prefix} {duct_call}",
        duct_call,
        pipeline_call,
        f"{exec_prefix} {upload_call}",
        capsule.upload_call(),
    ]
    calls = [_mask_pid(call) for call in capsule.calls()]
    assert calls == expected_calls


@_requires_bash
@pytest.mark.ai_generated
@pytest.mark.parametrize("capsule_directory_name", _SHELL_SYNTAX_DIRECTORY_NAMES)
def test_capsule_runs_in_a_directory_named_with_shell_syntax(capsule: _Capsule) -> None:
    result = capsule.run()

    assert result.returncode == 0, result.stdout + result.stderr
    assert capsule.output_nwb_file_path.read_text() == "partial\n"
    assert capsule.calls()[-1] == capsule.upload_call()
    assert "leak" not in capsule.calls()


@pytest.mark.ai_generated
def test_directory_with_a_line_break_is_refused(tmp_path: pathlib.Path) -> None:
    """The log directory is on an `#SBATCH` line, which a line break would end."""
    with pytest.raises(ValueError, match="`log_directory` contains a control character"):
        generate_lfp_submission_script(
            script_file_path=tmp_path / "submit.sh",
            log_directory="/dataset\n/logs",
            dataset_directory="/dataset",
            container_image=_CONTAINER_IMAGE,
            image_file_path="/work/image.img",
            nwb_file_path="/blob",
            output_nwb_file_path="/dataset/output.nwb",
            parameters_key="default",
            temp_name=_TEMP_NAME,
            done_tracker_file_path="/processing/done.txt",
        )

    assert not (tmp_path / "submit.sh").exists()


@pytest.mark.ai_generated
def test_rendered_script_turns_off_core_dumps_before_any_setup(tmp_path) -> None:
    script = _render(tmp_path)

    assert "ulimit -c 0" in script
    assert script.index("ulimit -c 0") < script.index("trap upload_capsule EXIT")


@_requires_bash
@pytest.mark.ai_generated
@pytest.mark.usefixtures("core_dumps_allowed")
def test_pipeline_runs_without_core_dumps(capsule: _Capsule, tmp_path: pathlib.Path) -> None:
    core_limit_file_path = tmp_path / "core_limit.txt"
    result = capsule.run(STUB_CORE_LIMIT_FILE_PATH=str(core_limit_file_path))

    assert result.returncode == 0, result.stdout + result.stderr
    assert core_limit_file_path.read_text() == "0\n"


@_requires_bash
@pytest.mark.ai_generated
def test_cached_image_is_not_pulled_again(capsule: _Capsule) -> None:
    capsule.image_file_path.parent.mkdir(parents=True)
    capsule.image_file_path.write_text("cached\n")

    result = capsule.run()

    assert result.returncode == 0, result.stdout + result.stderr
    assert [call for call in capsule.calls() if call.startswith("apptainer pull")] == []
    assert capsule.image_file_path.read_text() == "cached\n"


@_requires_bash
@pytest.mark.ai_generated
def test_image_placed_by_another_capsule_during_the_pull_is_kept(capsule: _Capsule) -> None:
    result = capsule.run(STUB_IMAGE_PLACED_DURING_PULL="1")

    assert result.returncode == 0, result.stdout + result.stderr
    assert capsule.image_file_path.read_text() == "placed\n"
    assert list(capsule.image_file_path.parent.iterdir()) == [capsule.image_file_path]


@_requires_bash
@pytest.mark.ai_generated
def test_empty_log_files_are_removed_before_the_upload(capsule: _Capsule) -> None:
    empty_log_file_path = capsule.dataset_directory / "logs" / "duct_stdout"
    empty_log_file_path.touch()
    kept_log_file_path = capsule.dataset_directory / "logs" / "duct_stderr"
    kept_log_file_path.write_text("text\n")

    result = capsule.run()

    assert result.returncode == 0, result.stdout + result.stderr
    assert empty_log_file_path.exists() is False
    assert kept_log_file_path.read_text() == "text\n"


@_requires_bash
@pytest.mark.ai_generated
@pytest.mark.parametrize(
    ("stub_settings", "expected_status"),
    [
        pytest.param({"STUB_MODULE_STATUS": "5"}, 5, id="setup"),
        pytest.param({"STUB_RUN_STATUS": "3"}, 3, id="run"),
    ],
)
def test_failure_with_the_image_cached_still_uploads_the_logs(
    capsule: _Capsule, stub_settings: dict[str, str], expected_status: int
) -> None:
    capsule.image_file_path.parent.mkdir(parents=True)
    capsule.image_file_path.write_text("cached\n")

    result = capsule.run(**stub_settings)

    assert result.returncode == expected_status, result.stdout + result.stderr
    assert capsule.calls()[-1] == capsule.upload_call()
    assert capsule.output_nwb_file_path.exists() is False
    assert capsule.done_tracker_file_path.exists() is False


@_requires_bash
@pytest.mark.ai_generated
def test_failed_image_pull_uploads_the_logs_with_the_dandi_cli_of_the_job(capsule: _Capsule) -> None:
    result = capsule.run(STUB_PULL_STATUS="4")

    assert result.returncode == 1, result.stdout + result.stderr
    assert f"Unable to pull {_CONTAINER_IMAGE}" in result.stdout
    assert "Uploading with the DANDI CLI of the job's environment" in result.stdout
    assert [call for call in capsule.calls() if call.startswith("apptainer exec")] == []
    assert capsule.calls()[-1] == capsule.upload_call()
    assert capsule.image_file_path.exists() is False
    assert list(capsule.image_file_path.parent.glob("*.partial-*")) == []
    assert capsule.done_tracker_file_path.exists() is False


@_requires_bash
@pytest.mark.ai_generated
def test_failed_image_pull_without_a_dandi_cli_skips_the_upload(capsule: _Capsule, tmp_path: pathlib.Path) -> None:
    (tmp_path / "bin" / "dandi").unlink()
    system_path = os.pathsep.join(["/usr/bin", "/bin"])
    if shutil.which("dandi", path=system_path) is not None:
        pytest.skip("A DANDI CLI is installed system-wide.")

    result = capsule.run(STUB_PULL_STATUS="4", PATH=f"{tmp_path / 'bin'}{os.pathsep}{system_path}")

    assert result.returncode == 1, result.stdout + result.stderr
    assert "No DANDI CLI is on PATH, so the capsule cannot be uploaded" in result.stdout
    assert [call for call in capsule.calls() if call.startswith("dandi")] == []
    assert capsule.done_tracker_file_path.exists() is False


@_requires_bash
@pytest.mark.ai_generated
@pytest.mark.parametrize(
    "stub_settings",
    [pytest.param({}, id="success"), pytest.param({"STUB_RUN_STATUS": "3"}, id="failure")],
)
def test_failed_upload_from_the_image_falls_back_to_the_dandi_cli_of_the_job(
    capsule: _Capsule, stub_settings: dict[str, str]
) -> None:
    capsule.image_file_path.parent.mkdir(parents=True)
    capsule.image_file_path.write_text("cached\n")

    result = capsule.run(STUB_IMAGE_UPLOAD_STATUS="2", **stub_settings)

    expected_status = int(stub_settings.get("STUB_RUN_STATUS", "0"))
    assert result.returncode == expected_status, result.stdout + result.stderr
    assert "The upload from the image ended with status 2" in result.stdout
    assert capsule.calls()[-2:] == [capsule.upload_call(), capsule.upload_call()]
    assert capsule.done_tracker_file_path.exists() is (expected_status == 0)


@_requires_bash
@pytest.mark.ai_generated
def test_failed_upload_after_a_successful_run_is_not_recorded_as_done(capsule: _Capsule) -> None:
    result = capsule.run(STUB_UPLOAD_STATUS="2")

    assert result.returncode == 2, result.stdout + result.stderr
    assert capsule.done_tracker_file_path.exists() is False


@_requires_bash
@pytest.mark.ai_generated
def test_run_stopped_by_slurm_uploads_its_logs(capsule: _Capsule, tmp_path: pathlib.Path) -> None:
    run_started_file_path = tmp_path / "run_started"
    process = subprocess.Popen(
        ["bash", str(capsule.script_file_path)],
        env={**capsule.environment, "STUB_RUN_STARTED_FILE_PATH": str(run_started_file_path)},
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        start_new_session=True,
    )
    deadline = time.monotonic() + 30
    while not run_started_file_path.exists() and time.monotonic() < deadline:
        time.sleep(0.05)

    # SLURM signals every process of a job it stops, not only the batch shell.
    os.killpg(process.pid, signal.SIGTERM)
    output, _ = process.communicate(timeout=30)

    assert process.returncode == 143, output
    assert capsule.calls()[-1] == capsule.upload_call()
    assert capsule.output_nwb_file_path.exists() is False
    assert capsule.done_tracker_file_path.exists() is False
