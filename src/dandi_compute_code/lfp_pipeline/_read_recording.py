import logging
import pathlib

import beartype
import pynwb
import spikeinterface.extractors
import spikeinterface.preprocessing

_log = logging.getLogger(__name__)


@beartype.beartype
def select_electrical_series_path(nwbfile: pynwb.NWBFile, /) -> str:
    """
    Choose the raw ``ElectricalSeries`` of an NWB file to extract the LFP from.

    Only series under ``acquisition`` are raw recordings. Files on the archive often also hold
    processed series, such as an LFP of their own, which SpikeInterface would otherwise count as
    candidates and then refuse to choose between.

    Returns
    -------
    str
        The series' path within the file, for example ``acquisition/ElectricalSeries``.

    Raises
    ------
    ValueError
        If the file has no ``ElectricalSeries`` under ``acquisition``, or more than one.
    """
    series_names = [
        name for name, neurodata in nwbfile.acquisition.items() if isinstance(neurodata, pynwb.ecephys.ElectricalSeries)
    ]
    if len(series_names) == 0:
        message = "The NWB file has no ElectricalSeries under acquisition to extract the LFP from."
        raise ValueError(message)
    if len(series_names) > 1:
        message = (
            f"The NWB file has {len(series_names)} ElectricalSeries under acquisition ({', '.join(series_names)}). "
            "The LFP pipeline runs on one continuous recording and cannot tell which of them to use."
        )
        raise ValueError(message)
    electrical_series_path = f"acquisition/{series_names[0]}"
    return electrical_series_path


@beartype.beartype
def read_source_recording(*, file_path: str | pathlib.Path, electrical_series_path: str):
    """
    Read the raw recording the LFP is extracted from.

    SpikeInterface's filters refuse unsigned samples, which many acquisition systems store, so those
    are shifted to the signed type of the same width first.

    Returns
    -------
    The SpikeInterface recording of the series.
    """
    recording = spikeinterface.extractors.read_nwb_recording(
        file_path=str(file_path), electrical_series_path=electrical_series_path
    )
    if recording.get_dtype().kind == "u":
        _log.info(f"Converting the unsigned {recording.get_dtype()} samples of {electrical_series_path} to signed.")
        recording = spikeinterface.preprocessing.unsigned_to_signed(recording)
    return recording
