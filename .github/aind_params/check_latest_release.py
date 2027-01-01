"""
Check the parameter sets the queue forms AIND capsules with against the newest pipeline release.

The queue forms new capsules at the highest release tag in the cluster's checkout of the pipeline
repository, with the parameter sets named in `queue/pipeline_configs.json`. Preparing a capsule
refuses parameters that do not pass the schema of its release or that target another major version.
So once that checkout has a release those parameter sets cannot be used at, capsule creation stops.
This reports that before the cluster does.
"""

import json
import pathlib
import subprocess
import tempfile

import beartype
import click

import dandi_compute_code.aind_ephys_pipeline
import dandi_compute_code.queue

_PIPELINE_REPOSITORY_URL = "https://github.com/AllenNeuralDynamics/aind-ephys-pipeline"
_PIPELINE_PACKAGE_DIRECTORY = pathlib.Path(dandi_compute_code.aind_ephys_pipeline.__file__).parent


@beartype.beartype
def find_latest_release() -> str:
    """The release the queue would take from an up-to-date checkout of the pipeline repository."""
    with tempfile.TemporaryDirectory() as temporary_directory:
        base_directory = pathlib.Path(temporary_directory)
        clone_directory = base_directory / "aind-ephys-pipeline"
        # Only the tags are read, so the clone leaves out the files.
        subprocess.run(
            ["git", "clone", "--quiet", "--bare", "--filter=tree:0", _PIPELINE_REPOSITORY_URL, str(clone_directory)],
            check=True,
        )
        latest_release = dandi_compute_code.queue.PipelineQueue.resolve_latest_pipeline_version(
            pipeline="aind+ephys", base_directory=base_directory
        )
    return latest_release


@beartype.beartype
def load_queue_parameters_keys() -> list[str]:
    """The registry keys of the parameter sets the queue forms AIND capsules with."""
    pipeline_config = dandi_compute_code.queue.PipelineQueue.load_pipeline_config()
    parameters_keys = pipeline_config["pipelines"]["aind+ephys"]["params"]
    return parameters_keys


@beartype.beartype
def find_problems(*, parameters_keys: list[str], pipeline_version: str) -> dict[str, str]:
    """
    Check that registered parameter sets can be used at *pipeline_version* of the pipeline.

    Each has to pass the schema the pipeline ships at that version, and to target the same major version.
    Returns the error of each parameter set that does not, by its registry key.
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
            continue
        target_version = parameters["pipeline_version"]
        if target_version.removeprefix("v").split(".")[0] != pipeline_version.removeprefix("v").split(".")[0]:
            problems[parameters_key] = (
                f"Parameters file '{parameters_file_name}' targets pipeline version {target_version!r}, which is in "
                f"a different major series than release {pipeline_version!r}."
            )
    return problems


@click.command()
@click.option(
    "--version",
    "pipeline_version",
    default=None,
    help="The release to check against, 1.2.0 or later. Defaults to the newest release of the pipeline repository.",
)
def main(pipeline_version: str | None):
    """Fail when a parameter set of the queue cannot be used at the newest pipeline release."""
    if pipeline_version is None:
        pipeline_version = find_latest_release()
    parameters_keys = load_queue_parameters_keys()

    problems = find_problems(parameters_keys=parameters_keys, pipeline_version=pipeline_version)

    for parameters_key in parameters_keys:
        outcome = "FAIL" if parameters_key in problems else "PASS"
        click.echo(f"{outcome}  {parameters_key!r} at release {pipeline_version}")
    for problem in problems.values():
        click.echo(problem)
    if problems:
        message = (
            f"{len(problems)} of the queue's {len(parameters_keys)} AIND parameter sets cannot be used at release "
            f"{pipeline_version}. Add parameter files written for it and re-point the keys, as 'Adding a parameter "
            "set' in `.github/CONTRIBUTING.md` describes. Run `git fetch --tags` in the cluster's "
            "`aind-ephys-pipeline/` checkout at the same time as the re-pointed keys are pulled there. Either step "
            "without the other stops capsule creation."
        )
        raise click.ClickException(message)


if __name__ == "__main__":
    main()
