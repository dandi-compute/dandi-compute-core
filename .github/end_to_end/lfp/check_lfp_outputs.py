"""
Check that an LFP capsule run left the outputs and logs a capsule needs.

This runs inside the LFP image, which has pynwb. It checks that the output NWB file holds one LFP
`ElectricalSeries` under `processing/ecephys`, at the rate the parameters resample to and spanning
the input recording, and that duct recorded the run's resource usage in the capsule's `logs/`. The summary goes to the
job summary.
"""

import json
import os
import pathlib
import sys

import beartype
import click
import numpy
import pynwb

from dandi_compute_code.lfp_pipeline import build_lfp_output_file_name, load_lfp_parameters

_SOURCE_ASSET_PATH = "sub-test/sub-test_ses-test_ecephys.nwb"

# How far the output's duration may drift from the input's, since resampling rounds the sample count.
_DURATION_TOLERANCE_SECONDS = 0.01


@beartype.beartype
def _read_source(input_file_path: pathlib.Path, /) -> dict:
    with pynwb.NWBHDF5IO(path=str(input_file_path), mode="r") as io:
        nwbfile = io.read()
        series = [
            neurodata_object
            for neurodata_object in nwbfile.acquisition.values()
            if isinstance(neurodata_object, pynwb.ecephys.ElectricalSeries)
        ]
        source = {
            "channels": series[0].data.shape[1],
            "duration_seconds": series[0].data.shape[0] / series[0].rate,
        }
    return source


@beartype.beartype
def find_lfp_problems(
    *, input_file_path: pathlib.Path, output_file_path: pathlib.Path, parameters: dict
) -> tuple[list[str], dict]:
    if not output_file_path.exists():
        problems = [f"The run wrote no output at '{output_file_path}'."]
        return problems, {}

    source = _read_source(input_file_path)
    problems = []
    with pynwb.NWBHDF5IO(path=str(output_file_path), mode="r") as io:
        nwbfile = io.read()
        if "ecephys" not in nwbfile.processing:
            problems = ["The output has no 'ecephys' processing module."]
            return problems, {}
        containers = list(nwbfile.processing["ecephys"].data_interfaces.values())
        lfp_containers = [container for container in containers if isinstance(container, pynwb.ecephys.LFP)]
        if len(lfp_containers) != 1:
            problems = [f"Expected one LFP container under 'ecephys', found {len(lfp_containers)}."]
            return problems, {}
        all_series = list(lfp_containers[0].electrical_series.values())
        if len(all_series) != 1:
            problems = [f"Expected one ElectricalSeries in the LFP container, found {len(all_series)}."]
            return problems, {}

        series = all_series[0]
        samples, channels = series.data.shape
        rate = series.rate
        duration_seconds = samples / rate
        data_are_finite = bool(numpy.isfinite(series.data[: min(samples, int(rate) * 10)]).all())

    expected_rate = float(parameters["resample_target_fs"])
    if rate != expected_rate:
        problems.append(f"The LFP is at {rate} Hz, not the {expected_rate} Hz the parameters resample to.")
    if abs(duration_seconds - source["duration_seconds"]) > _DURATION_TOLERANCE_SECONDS:
        problems.append(
            f"The LFP spans {duration_seconds:.3f} s but the input spans {source['duration_seconds']:.3f} s."
        )
    if not 1 <= channels <= source["channels"]:
        problems.append(f"The LFP has {channels} channels, outside 1 to the input's {source['channels']}.")
    if not data_are_finite:
        problems.append("The first ten seconds of the LFP hold non-finite values.")

    summary = {
        "input_channels": source["channels"],
        "lfp_channels": channels,
        "lfp_samples": samples,
        "lfp_rate_hz": rate,
        "duration_seconds": round(duration_seconds, 3),
        "output_bytes": output_file_path.stat().st_size,
    }
    return problems, summary


@beartype.beartype
def find_log_problems(log_directory: pathlib.Path, /) -> list[str]:
    info_file_path = log_directory / "duct_info.json"
    if not info_file_path.exists():
        problems = [f"duct left no 'duct_info.json' in '{log_directory}'."]
        return problems

    execution_summary = json.loads(info_file_path.read_text())["execution_summary"]
    problems = []
    if not execution_summary["num_samples"] or execution_summary["peak_rss"] is None:
        problems.append("duct recorded no resource usage. Its sampler needs `ps` in the image.")
    return problems


@click.command()
@click.option("--input", "input_file_path", required=True, type=click.Path(path_type=pathlib.Path, exists=True))
@click.option("--capsule", required=True, type=click.Path(path_type=pathlib.Path, exists=True, file_okay=False))
@click.option("--params", default="default", show_default=True)
def main(input_file_path: pathlib.Path, capsule: pathlib.Path, params: str) -> None:
    parameters = load_lfp_parameters(params)
    output_file_path = capsule / "derivatives" / "nwb" / build_lfp_output_file_name(_SOURCE_ASSET_PATH)
    problems, summary = find_lfp_problems(
        input_file_path=input_file_path, output_file_path=output_file_path, parameters=parameters
    )
    problems += find_log_problems(capsule / "logs")

    report = f"### LFP outputs\n\n```json\n{json.dumps(summary, indent=2)}\n```\n"
    click.echo(report)
    if "GITHUB_STEP_SUMMARY" in os.environ:
        with open(os.environ["GITHUB_STEP_SUMMARY"], "a") as step_summary:
            step_summary.write(report)

    for problem in problems:
        click.echo(f"::error::{problem}")
    if problems:
        sys.exit(1)
    click.echo("The LFP capsule left everything it needs.")


if __name__ == "__main__":
    main()
