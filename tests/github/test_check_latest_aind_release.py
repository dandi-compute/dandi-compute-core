"""
The check of the queue's AIND parameter sets against the newest pipeline release, run offline.

The script is a standalone tool under ``.github/``, not part of the package, so it is loaded by path.
The schema a release ships is stood in for by one served in place of the download.
"""

import importlib.util
import io
import json
import pathlib
import types

import click.testing
import pytest

import dandi_compute_code

_SCRIPT_FILE_PATH = pathlib.Path(__file__).parents[2] / ".github" / "aind_params" / "check_latest_release.py"
_PIPELINE_DIRECTORY = pathlib.Path(dandi_compute_code.__file__).parent / "aind_ephys_pipeline"
_PARAMS_REGISTRY = json.loads((_PIPELINE_DIRECTORY / "registries" / "registered_params.json").read_text())


def _load_script() -> types.ModuleType:
    specification = importlib.util.spec_from_file_location("check_latest_release", _SCRIPT_FILE_PATH)
    module = importlib.util.module_from_spec(specification)
    specification.loader.exec_module(module)
    return module


check_latest_release = _load_script()


def _serve_schema(*, monkeypatch: pytest.MonkeyPatch, schema: dict) -> None:
    """Serve *schema* as the parameters schema of every pipeline release."""

    def _open_schema(url: str) -> io.BytesIO:
        return io.BytesIO(json.dumps(schema).encode())

    monkeypatch.setattr(
        "dandi_compute_code.aind_ephys_pipeline._validate_parameters.urllib.request.urlopen", _open_schema
    )


def _schema_for_release(release_pattern: str, /) -> dict:
    schema = {
        "$schema": "https://json-schema.org/draft/2020-12/schema",
        "type": "object",
        "properties": {"pipeline_version": {"type": "string", "pattern": release_pattern}},
    }
    return schema


@pytest.mark.ai_generated
@pytest.mark.parametrize(
    ("tags", "expected_release"),
    [
        pytest.param(["0.1.0", "0.103.0", "1.9.0", "1.10.0", "1.2.4"], "1.10.0", id="numeric-order"),
        pytest.param(["1.5.3", "si-0.100.7", "si-0.101.2", "latest"], "1.5.3", id="other-tags-ignored"),
        pytest.param(["v1.4.0", "v1.5.0"], "v1.5.0", id="v-prefix"),
    ],
)
def test_find_latest_release_takes_the_highest_release_tag(tags: list[str], expected_release: str) -> None:
    """The newest release is the highest version among the tags, however the listing orders them."""
    listing = "".join(f"{index:040x}\trefs/tags/{tag}\n" for index, tag in enumerate(tags))

    latest_release = check_latest_release.find_latest_release(listing)

    assert latest_release == expected_release


@pytest.mark.ai_generated
def test_find_latest_release_refuses_a_listing_without_a_release() -> None:
    """A repository with no release tag is reported rather than read as nothing to check."""
    listing = f"{0:040x}\trefs/tags/si-0.101.2\n"

    with pytest.raises(ValueError, match="No release tag found"):
        check_latest_release.find_latest_release(listing)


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

    problems = check_latest_release.find_problems(parameters_keys=parameters_keys, pipeline_version="96.0.0")

    assert problems == {}


@pytest.mark.ai_generated
def test_find_problems_names_each_parameter_set_that_fails(monkeypatch: pytest.MonkeyPatch) -> None:
    """A release whose schema refuses the parameter sets is reported for each of them, with where it fails."""
    _serve_schema(monkeypatch=monkeypatch, schema=_schema_for_release(r"^97\.0\.[0-9]+$"))
    parameters_keys = check_latest_release.load_queue_parameters_keys()

    problems = check_latest_release.find_problems(parameters_keys=parameters_keys, pipeline_version="97.0.0")

    assert list(problems) == parameters_keys
    for parameters_key, problem in problems.items():
        assert _PARAMS_REGISTRY[parameters_key]["path"] in problem
        assert "$.pipeline_version" in problem


@pytest.mark.ai_generated
@pytest.mark.parametrize(
    ("pipeline_version", "release_pattern", "expected_exit_code", "expected_outcome"),
    [
        pytest.param("98.0.0", r"^\d+\.\d+\.\d+$", 0, "PASS", id="passes"),
        pytest.param("93.0.0", r"^93\.0\.[0-9]+$", 1, "FAIL", id="fails"),
    ],
)
def test_main_fails_only_when_a_parameter_set_does_not_pass(
    monkeypatch: pytest.MonkeyPatch,
    pipeline_version: str,
    release_pattern: str,
    expected_exit_code: int,
    expected_outcome: str,
) -> None:
    """The command exits non-zero on a parameter set that fails, and names the release either way."""
    _serve_schema(monkeypatch=monkeypatch, schema=_schema_for_release(release_pattern))
    parameters_keys = check_latest_release.load_queue_parameters_keys()

    result = click.testing.CliRunner().invoke(check_latest_release.main, ["--version", pipeline_version])

    assert result.exit_code == expected_exit_code
    for parameters_key in parameters_keys:
        assert f"{expected_outcome}  {parameters_key!r}" in result.output
    assert f"release {pipeline_version}" in result.output


@pytest.mark.ai_generated
def test_main_checks_against_the_newest_release_by_default(monkeypatch: pytest.MonkeyPatch) -> None:
    """Without a version, the release checked is the highest tag of the pipeline repository."""
    _serve_schema(monkeypatch=monkeypatch, schema=_schema_for_release(r"^\d+\.\d+\.\d+$"))
    listing = f"{1:040x}\trefs/tags/94.0.0\n{2:040x}\trefs/tags/95.0.0\n"
    monkeypatch.setattr(check_latest_release, "list_remote_tags", lambda: listing)

    result = click.testing.CliRunner().invoke(check_latest_release.main, [])

    assert result.exit_code == 0
    assert "release 95.0.0" in result.output
