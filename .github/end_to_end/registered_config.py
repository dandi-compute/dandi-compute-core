"""
Print the path of the registered default Nextflow config, the one new capsules get.

The file is checked against its registered MD5, as a capsule would check it.
"""

import hashlib
import json
import pathlib

import beartype
import click

import dandi_compute_code.aind_ephys_pipeline

_PIPELINE_PACKAGE_DIRECTORY = pathlib.Path(dandi_compute_code.aind_ephys_pipeline.__file__).parent


@beartype.beartype
def find_registered_config(config_key: str, /) -> pathlib.Path:
    registry = json.loads((_PIPELINE_PACKAGE_DIRECTORY / "registries" / "registered_configs.json").read_text())
    entry = registry[config_key]
    config_file_path = _PIPELINE_PACKAGE_DIRECTORY / "configs" / entry["path"]
    actual_md5 = hashlib.md5(config_file_path.read_bytes()).hexdigest()
    if actual_md5 != entry["md5"]:
        message = f"MD5 mismatch for {config_file_path.name}: expected {entry['md5']!r}, got {actual_md5!r}."
        raise ValueError(message)
    return config_file_path


@click.command()
def _main():
    click.echo(find_registered_config("default"))


if __name__ == "__main__":
    _main()
