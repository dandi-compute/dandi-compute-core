"""
Check the parameter sets the queue forms AIND capsules with against the newest pipeline release.

The queue forms new capsules at the highest release tag of the pipeline repository, with the
parameter sets named in `queue/pipeline_configs.json`. Preparing a capsule refuses parameters that
do not pass the schema of its release. So a release whose schema those parameter sets no longer
pass stops capsule creation. This reports that before the cluster does.
"""

import json
import pathlib
import re
import subprocess

import beartype
import click

import dandi_compute_code.aind_ephys_pipeline
import dandi_compute_code.queue

_PIPELINE_REPOSITORY_URL = "https://github.com/AllenNeuralDynamics/aind-ephys-pipeline"
_PIPELINE_PACKAGE_DIRECTORY = pathlib.Path(dandi_compute_code.aind_ephys_pipeline.__file__).parent
_PIPELINE_CONFIGS_FILE_PATH = pathlib.Path(dandi_compute_code.queue.__file__).parent / "pipeline_configs.json"
# The tags the queue takes for releases when it resolves the version of new capsules.
_RELEASE_REF_RE = re.compile(
    r"refs/tags/(?P<tag>v?(?P<major>\d+)\.(?P<minor>\d+)\.(?P<patch>\d+)(?:[-+][0-9A-Za-z.+-]+)?)"
)


@beartype.beartype
def list_remote_tags() -> str:
    """The tags of the pipeline repository, as `git ls-remote` prints them."""
    listing = subprocess.check_output(["git", "ls-remote", "--tags", "--refs", _PIPELINE_REPOSITORY_URL], text=True)
    return listing


@beartype.beartype
def find_latest_release(listing: str, /) -> str:
    """The highest release tag in a `git ls-remote --tags --refs` listing."""
    releases: dict[str, tuple[int, int, int]] = {}
    for line in listing.splitlines():
        match = _RELEASE_REF_RE.fullmatch(line.split("\t")[-1].strip())
        if match is not None:
            releases[match["tag"]] = (int(match["major"]), int(match["minor"]), int(match["patch"]))
    if not releases:
        message = f"No release tag found in the tags of {_PIPELINE_REPOSITORY_URL}."
        raise ValueError(message)

    latest_release = max(releases, key=releases.__getitem__)
    return latest_release


@beartype.beartype
def load_queue_parameters_keys() -> list[str]:
    """The registry keys of the parameter sets the queue forms AIND capsules with."""
    pipeline_configs = json.loads(_PIPELINE_CONFIGS_FILE_PATH.read_text())
    parameters_keys = pipeline_configs["pipelines"]["aind+ephys"]["params"]
    return parameters_keys


@beartype.beartype
def find_problems(*, parameters_keys: list[str], pipeline_version: str) -> dict[str, str]:
    """
    Validate registered parameter sets against the schema the pipeline ships at *pipeline_version*.

    Returns the error of each parameter set that does not pass, by its registry key.
    """
    registry = json.loads((_PIPELINE_PACKAGE_DIRECTORY / "registries" / "registered_params.json").read_text())
    problems: dict[str, str] = {}
    for parameters_key in parameters_keys:
        parameters_file_name = registry[parameters_key]["path"]
        parameters = json.loads((_PIPELINE_PACKAGE_DIRECTORY / "params" / parameters_file_name).read_text())
        try:
            dandi_compute_code.aind_ephys_pipeline.validate_aind_ephys_parameters(
                parameters=parameters, pipeline_version=pipeline_version, parameters_file_name=parameters_file_name
            )
        except dandi_compute_code.aind_ephys_pipeline.InvalidParametersError as error:
            problems[parameters_key] = str(error)
    return problems


@click.command()
@click.option(
    "--version",
    "pipeline_version",
    default=None,
    help="The pipeline release to check against. Defaults to the newest release of the pipeline repository.",
)
def main(pipeline_version: str | None):
    """Fail when a parameter set of the queue does not pass the schema of the newest pipeline release."""
    if pipeline_version is None:
        pipeline_version = find_latest_release(list_remote_tags())
    parameters_keys = load_queue_parameters_keys()

    problems = find_problems(parameters_keys=parameters_keys, pipeline_version=pipeline_version)

    for parameters_key in parameters_keys:
        outcome = "FAIL" if parameters_key in problems else "PASS"
        click.echo(f"{outcome}  {parameters_key!r} against the parameters schema of release {pipeline_version}")
    for problem in problems.values():
        click.echo(problem)
    if problems:
        message = (
            f"{len(problems)} of the {len(parameters_keys)} parameter sets the queue forms AIND capsules with "
            f"do not pass the schema of release {pipeline_version}. No capsule can be formed with them at that "
            "release. Add parameter files written for it and re-point the keys, as 'Adding a parameter set' in "
            "`.github/CONTRIBUTING.md` describes."
        )
        raise click.ClickException(message)


if __name__ == "__main__":
    main()
