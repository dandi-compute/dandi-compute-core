import datetime
import pathlib

import numpy
import pynwb
import pynwb.ecephys
import pytest

from dandi_compute_code.lfp_pipeline import read_source_recording, select_electrical_series_path


def _electrical_series(*, nwbfile: pynwb.NWBFile, name: str, data: numpy.ndarray) -> pynwb.ecephys.ElectricalSeries:
    region = nwbfile.create_electrode_table_region(region=list(range(data.shape[1])), description="all electrodes")
    series = pynwb.ecephys.ElectricalSeries(name=name, data=data, electrodes=region, rate=1000.0, conversion=1e-6)
    return series


def _nwbfile(*, acquisition_names: list[str], processed: bool, dtype: str = "int16") -> pynwb.NWBFile:
    nwbfile = pynwb.NWBFile(
        session_description="test",
        identifier="test",
        session_start_time=datetime.datetime(2026, 1, 1, tzinfo=datetime.timezone.utc),
    )
    device = nwbfile.create_device(name="probe")
    group = nwbfile.create_electrode_group(name="shank", description="shank", location="brain", device=device)
    for _ in range(4):
        nwbfile.add_electrode(group=group, location="brain")
    data = numpy.arange(400, dtype=dtype).reshape(100, 4)
    for name in acquisition_names:
        nwbfile.add_acquisition(_electrical_series(nwbfile=nwbfile, name=name, data=data))
    if processed:
        module = nwbfile.create_processing_module(name="ecephys", description="processed")
        module.add(_electrical_series(nwbfile=nwbfile, name="own_lfp", data=data.astype("float64")))
    return nwbfile


def _write(nwbfile: pynwb.NWBFile, file_path: pathlib.Path) -> pathlib.Path:
    with pynwb.NWBHDF5IO(path=str(file_path), mode="w") as io:
        io.write(nwbfile)
    return file_path


@pytest.mark.ai_generated
def test_select_electrical_series_path_ignores_processed_series() -> None:
    nwbfile = _nwbfile(acquisition_names=["ElectricalSeries"], processed=True)

    electrical_series_path = select_electrical_series_path(nwbfile)

    assert electrical_series_path == "acquisition/ElectricalSeries"


@pytest.mark.ai_generated
@pytest.mark.parametrize(
    ("acquisition_names", "expected_message"),
    [
        pytest.param([], "no ElectricalSeries under acquisition", id="none"),
        pytest.param(["sweep_0", "sweep_1"], "2 ElectricalSeries under acquisition (sweep_0, sweep_1)", id="several"),
    ],
)
def test_select_electrical_series_path_refuses_an_ambiguous_file(
    acquisition_names: list[str], expected_message: str
) -> None:
    nwbfile = _nwbfile(acquisition_names=acquisition_names, processed=True)

    with pytest.raises(ValueError) as error:
        select_electrical_series_path(nwbfile)

    assert expected_message in str(error.value)


@pytest.mark.ai_generated
@pytest.mark.parametrize(("stored_dtype", "expected_kind"), [("uint16", "i"), ("int16", "i"), ("float32", "f")])
def test_read_source_recording_reads_a_signed_recording(
    tmp_path: pathlib.Path, stored_dtype: str, expected_kind: str
) -> None:
    file_path = _write(
        _nwbfile(acquisition_names=["ElectricalSeries"], processed=True, dtype=stored_dtype), tmp_path / "blob"
    )

    recording = read_source_recording(file_path=file_path, electrical_series_path="acquisition/ElectricalSeries")

    assert recording.get_dtype().kind == expected_kind
    assert recording.get_num_channels() == 4
