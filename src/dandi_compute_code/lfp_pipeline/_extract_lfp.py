import logging

import beartype
import numpy
import spikeinterface.full

from ._load_parameters import load_lfp_parameters
from ._resolve import resolve_filter_kwargs, resolve_reference_spec

_log = logging.getLogger(__name__)


@beartype.beartype
def _shank_groups(recording, /) -> list[list]:
    """Group channel ids by their SpikeInterface channel group (one group per shank)."""
    channel_groups = recording.get_channel_groups()
    channel_ids = recording.channel_ids
    grouped: dict = {}
    for channel_id, channel_group in zip(channel_ids, channel_groups):
        grouped.setdefault(channel_group, []).append(channel_id)
    ordered_groups = [grouped[key] for key in sorted(grouped)]
    return ordered_groups


@beartype.beartype
def _decimate_channel_ids(recording, *, factor: int) -> list:
    """
    Select every ``factor``-th channel id ordered by increasing depth.

    A recording without a probe has no depths, so its channels are taken in their stored order.
    """
    channel_ids = recording.channel_ids
    if recording.has_probe():
        depth_order = numpy.argsort(recording.get_channel_locations()[:, 1])
        channel_ids = channel_ids[depth_order]
    kept_channel_ids = channel_ids[::factor].tolist()
    return kept_channel_ids


@beartype.beartype
def _bad_channel_detection_obstacle(recording, /) -> str | None:
    """
    Say why the 'coherence+psd' bad channel detection cannot run on a recording, if it cannot.

    It orders channels by their probe locations and sets its thresholds in microvolts. Many NWB files
    on the archive store neither electrode positions nor conversion factors.
    """
    if not recording.has_probe():
        obstacle = "the recording has no electrode locations"
    elif not recording.has_scaleable_traces():
        obstacle = "the recording's traces cannot be scaled to microvolts"
    else:
        obstacle = None
    return obstacle


@beartype.beartype
def extract_lfp(*, recording, parameters: dict | None = None):
    """
    Extract an LFP recording from a raw SpikeInterface recording.

    Adapted from the vandermeerlab neuropixels hackathon LFP extraction script.
    The steps are applied in order: bad channel detection and removal, bandpass
    filtering, re-referencing, resampling, and spatial decimation. Any step
    whose parameter selects "none" or an identity value is skipped. Bad channel
    detection is also skipped, with a warning, on a recording without electrode
    locations or microvolt scaling, which it needs.

    Parameters
    ----------
    recording
        The raw SpikeInterface recording to process.
    parameters : dict, optional
        The validated LFP parameters. Defaults to the registered ``default``
        parameters loaded via :func:`.load_lfp_parameters`.

    Returns
    -------
    The processed LFP SpikeInterface recording.
    """
    parameters = parameters if parameters is not None else load_lfp_parameters()

    processed_recording = recording
    bad_channel_method = parameters["bad_channel_method"]
    if bad_channel_method != "none":
        bad_channel_obstacle = _bad_channel_detection_obstacle(processed_recording)
        if bad_channel_obstacle is not None:
            _log.warning(f"Skipping bad channel detection via '{bad_channel_method}', since {bad_channel_obstacle}.")
        else:
            bad_channel_ids, _ = spikeinterface.full.detect_bad_channels(processed_recording, method=bad_channel_method)
            _log.info(f"Removing {len(bad_channel_ids)} bad channels detected via '{bad_channel_method}'.")
            processed_recording = processed_recording.remove_channels(bad_channel_ids)

    filter_kwargs = resolve_filter_kwargs(parameters)
    _log.info(f"Applying {parameters['filter_family']} bandpass filter over {tuple(parameters['filter_band'])} Hz.")
    processed_recording = spikeinterface.full.bandpass_filter(processed_recording, **filter_kwargs)

    reference_spec = resolve_reference_spec(parameters)
    if reference_spec["apply"]:
        groups = _shank_groups(processed_recording) if reference_spec["per_shank"] else None
        _log.info(f"Applying '{parameters['reference_scheme']}' reference.")
        processed_recording = spikeinterface.full.common_reference(
            processed_recording, reference="global", operator=reference_spec["operator"], groups=groups
        )

    _log.info(f"Resampling to {parameters['resample_target_fs']} Hz.")
    processed_recording = spikeinterface.full.resample(
        processed_recording, resample_rate=parameters["resample_target_fs"]
    )

    if parameters["spatial_factor"] != 1:
        kept_channel_ids = _decimate_channel_ids(processed_recording, factor=parameters["spatial_factor"])
        _log.info(f"Spatially decimating by {parameters['spatial_factor']} to {len(kept_channel_ids)} channels.")
        processed_recording = processed_recording.channel_slice(channel_ids=kept_channel_ids)

    return processed_recording
