"""
Render an LFP capsule's `submit.sh` the way `prepare_lfp_job` does, for a run on a GitHub runner.

The script is the packaged submission template, rendered with `generate_lfp_submission_script`.
Two things differ from a capsule on the cluster. The module system only exists there, so its init
script is swapped for a stub. The image is the one built from this checkout, already in place, so
nothing is pulled unless the capsule names an image that is not there.
"""

import pathlib

import beartype
import click

from dandi_compute_code.lfp_pipeline import build_lfp_output_file_name, generate_lfp_submission_script

_SOURCE_ASSET_PATH = "sub-test/sub-test_ses-test_ecephys.nwb"

_MODULES_INIT_FILE_PATH = "/etc/profile.d/modules.sh"
_STUB_MODULES_INIT = """module() {
    echo "module $*"
}
"""


@beartype.beartype
def render_capsule(
    *,
    capsule_directory: pathlib.Path,
    container_image: str,
    image_file_path: pathlib.Path,
    blob_file_path: pathlib.Path,
    parameters_key: str,
    done_tracker_file_path: pathlib.Path,
) -> pathlib.Path:
    code_directory = capsule_directory / "code"
    log_directory = capsule_directory / "logs"
    code_directory.mkdir(parents=True)
    log_directory.mkdir()

    output_nwb_file_path = capsule_directory / "derivatives" / "nwb" / build_lfp_output_file_name(_SOURCE_ASSET_PATH)
    script_file_path = code_directory / "submit.sh"
    generate_lfp_submission_script(
        script_file_path=script_file_path,
        log_directory=str(log_directory),
        dataset_directory=str(capsule_directory),
        container_image=container_image,
        image_file_path=str(image_file_path),
        nwb_file_path=str(blob_file_path),
        output_nwb_file_path=str(output_nwb_file_path),
        parameters_key=parameters_key,
        temp_name=capsule_directory.name,
        done_tracker_file_path=str(done_tracker_file_path),
    )

    modules_init_file_path = code_directory / "modules.sh"
    modules_init_file_path.write_text(_STUB_MODULES_INIT)
    script = script_file_path.read_text()
    script_file_path.write_text(script.replace(_MODULES_INIT_FILE_PATH, str(modules_init_file_path)))
    return script_file_path


@click.command()
@click.option("--capsule", required=True, type=click.Path(path_type=pathlib.Path, exists=False))
@click.option("--image", required=True, help="The image reference the capsule pulls when its image file is missing.")
@click.option("--image-file", required=True, type=click.Path(path_type=pathlib.Path))
@click.option("--blob", required=True, type=click.Path(path_type=pathlib.Path, exists=True, dir_okay=False))
@click.option("--params", default="default", show_default=True)
@click.option("--done-tracker", required=True, type=click.Path(path_type=pathlib.Path, dir_okay=False))
def main(
    capsule: pathlib.Path,
    image: str,
    image_file: pathlib.Path,
    blob: pathlib.Path,
    params: str,
    done_tracker: pathlib.Path,
) -> None:
    script_file_path = render_capsule(
        capsule_directory=capsule,
        container_image=image,
        image_file_path=image_file,
        blob_file_path=blob,
        parameters_key=params,
        done_tracker_file_path=done_tracker,
    )
    click.echo(f"Rendered {script_file_path}.")


if __name__ == "__main__":
    main()
