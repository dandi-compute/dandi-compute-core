"""
The check of the queue's AIND parameter sets against the newest pipeline release, run offline.

The script is a standalone tool under ``.github/``, not part of the package, so it is loaded by path.
The schema a release ships is stood in for by one served in place of the download.
"""

import importlib.util
import json
import pathlib
import subprocess
import types

import click.testing
import pytest

import dandi_compute_code

_SCRIPT_FILE_PATH = pathlib.Path(__file__).parents[2] / ".github" / "aind_params" / "check_latest_release.py"
_PIPELINE_DIRECTORY = pathlib.Path(dandi_compute_code.__file__).parent / "aind_ephys_pipeline"
_PARAMS_REGISTRY = json.loads((_PIPELINE_DIRECTORY / "registries" / "registered_params.json").read_text())
# In the major series the parameter sets target, and newer than any of them.
_FUTURE_RELEASE = "1.99.0"


def _load_script() -> types.ModuleType:
    specification = importlib.util.spec_from_file_location("check_latest_release", _SCRIPT_FILE_PATH)
    module = importlib.util.module_from_spec(specification)
    specification.loader.exec_module(module)
    return module


check_latest_release = _load_script()


def _serve_schema(*, monkeypatch: pytest.MonkeyPatch, schema: dict) -> None:
    """Serve *schema* as the parameters schema of every pipeline release."""
    monkeypatch.setattr(
        "dandi_compute_code.aind_ephys_pipeline._validate_parameters._fetch_params_schema",
        lambda pipeline_version, /: ("https://example.com/default_params_schema.json", schema),
    )


def _schema_for_release(release_pattern: str, /) -> dict:
    schema = {
        "$schema": "https://json-schema.org/draft/2020-12/schema",
        "type": "object",
        "properties": {"pipeline_version": {"type": "string", "pattern": release_pattern}},
    }
    return schema


@pytest.mark.ai_generated
def test_queue_parameters_keys_are_registered() -> None:
    """The check reads the parameter sets the queue is configured with, each of which is registered."""
    parameters_keys = check_latest_release.load_queue_parameters_keys()

    assert parameters_keys != []
    assert set(parameters_keys) - set(_PARAMS_REGISTRY) == set()


@pytest.mark.ai_generated
def test_find_problems_is_empty_when_every_parameter_set_passes(monkeypatch: pytest.MonkeyPatch) -> None:
    """A release whose schema the parameter sets pass leaves nothing to report."""
    _serve_schema(monkeypatch=monkeypatch, schema=_schema_for_release(r"^\d+\.\d+\.\d+$"))
    parameters_keys = check_latest_release.load_queue_parameters_keys()

    problems = check_latest_release.find_problems(parameters_keys=parameters_keys, pipeline_version=_FUTURE_RELEASE)

    assert problems == {}


@pytest.mark.ai_generated
def test_find_problems_names_each_parameter_set_of_another_major_version(monkeypatch: pytest.MonkeyPatch) -> None:
    """A parameter set the schema accepts is still reported when it targets another major version."""
    _serve_schema(monkeypatch=monkeypatch, schema=_schema_for_release(r"^\d+\.\d+\.\d+$"))
    parameters_keys = check_latest_release.load_queue_parameters_keys()

    problems = check_latest_release.find_problems(parameters_keys=parameters_keys, pipeline_version="99.0.0")

    assert list(problems) == parameters_keys
    for parameters_key, problem in problems.items():
        assert _PARAMS_REGISTRY[parameters_key]["path"] in problem
        assert "different major series" in problem


@pytest.mark.ai_generated
def test_find_problems_names_each_parameter_set_that_fails(monkeypatch: pytest.MonkeyPatch) -> None:
    """A release whose schema refuses the parameter sets is reported for each of them, with where it fails."""
    _serve_schema(monkeypatch=monkeypatch, schema=_schema_for_release(r"^1\.99\.[0-9]+$"))
    parameters_keys = check_latest_release.load_queue_parameters_keys()

    problems = check_latest_release.find_problems(parameters_keys=parameters_keys, pipeline_version=_FUTURE_RELEASE)

    assert list(problems) == parameters_keys
    for parameters_key, problem in problems.items():
        assert _PARAMS_REGISTRY[parameters_key]["path"] in problem
        assert "$.pipeline_version" in problem


@pytest.mark.ai_generated
@pytest.mark.parametrize(
    ("release_pattern", "expected_exit_code", "expected_outcome"),
    [
        pytest.param(r"^\d+\.\d+\.\d+$", 0, "PASS", id="passes"),
        pytest.param(r"^1\.99\.[0-9]+$", 1, "FAIL", id="fails"),
    ],
)
def test_main_fails_only_when_a_parameter_set_does_not_pass(
    monkeypatch: pytest.MonkeyPatch,
    release_pattern: str,
    expected_exit_code: int,
    expected_outcome: str,
) -> None:
    """The command exits non-zero on a parameter set that fails, and names the release either way."""
    _serve_schema(monkeypatch=monkeypatch, schema=_schema_for_release(release_pattern))
    parameters_keys = check_latest_release.load_queue_parameters_keys()

    result = click.testing.CliRunner().invoke(check_latest_release.main, ["--version", _FUTURE_RELEASE])

    assert result.exit_code == expected_exit_code
    for parameters_key in parameters_keys:
        assert f"{expected_outcome}  {parameters_key!r}" in result.output
    assert f"release {_FUTURE_RELEASE}" in result.output


@pytest.mark.ai_generated
def test_main_checks_against_the_newest_release_by_default(
    monkeypatch: pytest.MonkeyPatch, tmp_path: pathlib.Path
) -> None:
    """Without a version, the release checked is the highest tag of the pipeline repository."""
    _serve_schema(monkeypatch=monkeypatch, schema=_schema_for_release(r"^\d+\.\d+\.\d+$"))
    identity = ["-c", "user.name=Test", "-c", "user.email=test@example.com"]
    subprocess.run(["git", "init", "--quiet"], cwd=tmp_path, check=True)
    subprocess.run(
        ["git", *identity, "commit", "--quiet", "--allow-empty", "--message", "initial"], cwd=tmp_path, check=True
    )
    for tag in ["1.9.0", "1.10.0", "si-0.101.2"]:
        subprocess.run(["git", "tag", tag], cwd=tmp_path, check=True)
    monkeypatch.setattr(check_latest_release, "_PIPELINE_REPOSITORY_URL", tmp_path.as_uri())

    result = click.testing.CliRunner().invoke(check_latest_release.main, [])

    assert result.exit_code == 0
    assert "release 1.10.0" in result.output
