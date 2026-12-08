import logging
import math
import pathlib

import beartype
import neuroconv.tools.spikeinterface
import pynwb

from ._extract_lfp import extract_lfp
from ._load_parameters import load_lfp_parameters

_log = logging.getLogger(__name__)

# Each block the writer asks for is computed from the matching span of the source recording, which
# every stage then holds whole as its own array. A block's peak memory was measured at about twelve
# times the size of its source span. This bound kept the peak at 6 GB for 384 channels, whatever the
# length of the recording, well inside the 16 GB of the job.
_SOURCE_BYTES_PER_BLOCK = 500e6
_PEAK_PER_SOURCE_BYTE = 12
# The bandpass filter widens every request by three periods of its low cutoff on each side.
_FILTER_MARGIN_PERIODS = 3
_RESAMPLE_MARGIN_SECONDS = 0.1
_MIN_BLOCK_SECONDS = 1.0
_CHUNK_BYTES = 10e6
_CHUNK_CHANNELS = 64


@beartype.beartype
def bound_lfp_iterator_options(*, source_recording, lfp_recording, freq_min: float | int) -> dict:
    """
    Size the blocks that the LFP is written in, so that each block's source span fits in memory.

    The writer requests the LFP one block at a time. Each request reaches back to the source recording
    at its higher sampling rate, plus the filter and resampling margins, and every stage holds that
    span whole. So the block is sized by the source span it needs, not by its own size.

    Parameters
    ----------
    source_recording
        The raw SpikeInterface recording the LFP is extracted from.
    lfp_recording
        The LFP SpikeInterface recording to write.
    freq_min : float or int
        The low cutoff of the bandpass filter in Hz, which sets the filter's margin.

    Returns
    -------
    dict
        The ``buffer_shape`` and ``chunk_shape`` iterator options for ``add_recording_to_nwbfile``.
    """
    source_bytes_per_second = (
        source_recording.get_num_channels()
        * source_recording.get_dtype().itemsize
        * source_recording.get_sampling_frequency()
    )
    margin_seconds = _FILTER_MARGIN_PERIODS / freq_min + _RESAMPLE_MARGIN_SECONDS
    block_seconds = _SOURCE_BYTES_PER_BLOCK / source_bytes_per_second - 2 * margin_seconds
    if block_seconds < _MIN_BLOCK_SECONDS:
        block_seconds = _MIN_BLOCK_SECONDS
        peak_gb = _PEAK_PER_SOURCE_BYTE * source_bytes_per_second * (block_seconds + 2 * margin_seconds) / 1e9
        _log.warning(
            f"The recording has too many channels for the block bound. Each block needs about {peak_gb:.1f} GB."
        )

    num_frames = lfp_recording.get_num_samples(segment_index=0)
    num_channels = lfp_recording.get_num_channels()
    chunk_channels = min(num_channels, _CHUNK_CHANNELS)
    chunk_frames = max(1, math.floor(_CHUNK_BYTES / (chunk_channels * lfp_recording.get_dtype().itemsize)))
    buffer_frames = max(1, math.floor(block_seconds * lfp_recording.get_sampling_frequency()))
    if buffer_frames >= num_frames:
        buffer_frames = num_frames
        chunk_frames = min(chunk_frames, num_frames)
    elif buffer_frames < chunk_frames:
        chunk_frames = buffer_frames
    else:
        buffer_frames = buffer_frames // chunk_frames * chunk_frames

    iterator_options = {
        "buffer_shape": (buffer_frames, num_channels),
        "chunk_shape": (chunk_frames, chunk_channels),
    }
    return iterator_options


@beartype.beartype
def add_lfp_to_nwbfile(*, recording, nwbfile, iterator_options: dict | None = None):
    """
    Add an LFP recording to an NWBFile as an ``ElectricalSeries`` under the processing group.

    The series is placed inside an ``LFP`` container within the ``ecephys``
    processing module, following the NWB best practice for processed LFP.

    Parameters
    ----------
    recording
        The LFP SpikeInterface recording to add.
    nwbfile : pynwb.NWBFile
        The in-memory NWBFile to augment.
    iterator_options : dict, optional
        Options for the iterator the series is written through, such as the ones from
        :func:`bound_lfp_iterator_options`. Defaults to neuroconv's own.

    Returns
    -------
    pynwb.NWBFile
        The same NWBFile, with the LFP ``ElectricalSeries`` added.
    """
    neuroconv.tools.spikeinterface.add_recording_to_nwbfile(
        recording=recording, nwbfile=nwbfile, parent_container="processing/LFP", iterator_options=iterator_options
    )
    return nwbfile


@beartype.beartype
def run_lfp_pipeline(
    *,
    recording,
    nwbfile,
    parameters: dict | None = None,
    nwbfile_path: str | pathlib.Path | None = None,
):
    """
    Run the LFP pipeline and produce an NWBFile containing the LFP under the processing group.

    Extracts LFP from the raw recording and adds the resulting
    ``ElectricalSeries`` to ``nwbfile`` inside the ``ecephys`` processing
    module. When ``nwbfile_path`` is provided the NWBFile is written to disk.

    Parameters
    ----------
    recording
        The raw SpikeInterface recording to process.
    nwbfile : pynwb.NWBFile
        The in-memory NWBFile to augment with the extracted LFP.
    parameters : dict, optional
        The validated LFP parameters. Defaults to the registered ``default``
        parameters.
    nwbfile_path : str or pathlib.Path, optional
        Where to write the resulting NWB file. When ``None`` the NWBFile is only
        augmented in memory and not written to disk.

    Returns
    -------
    pynwb.NWBFile
        The augmented NWBFile.
    """
    parameters = parameters if parameters is not None else load_lfp_parameters()
    lfp_recording = extract_lfp(recording=recording, parameters=parameters)
    iterator_options = bound_lfp_iterator_options(
        source_recording=recording, lfp_recording=lfp_recording, freq_min=parameters["filter_band"][0]
    )
    _log.info(f"Writing the LFP in blocks of {iterator_options['buffer_shape'][0]} frames.")
    add_lfp_to_nwbfile(recording=lfp_recording, nwbfile=nwbfile, iterator_options=iterator_options)
    if nwbfile_path is not None:
        _log.info(f"Writing LFP NWB file to {nwbfile_path}.")
        with pynwb.NWBHDF5IO(path=str(nwbfile_path), mode="w") as io:
            io.write(nwbfile)
    return nwbfile
