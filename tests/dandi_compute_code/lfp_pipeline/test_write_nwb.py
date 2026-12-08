import neuroconv.tools.spikeinterface
import numpy
import pynwb
import pynwb.testing.mock.file
import pytest
import spikeinterface.core
import spikeinterface.full
import spikeinterface.generation

from dandi_compute_code.lfp_pipeline import add_lfp_to_nwbfile, bound_lfp_iterator_options, run_lfp_pipeline

_VALID_PARAMETERS = {
    "filter_family": "butter",
    "filter_band": [1, 400],
    "filter_order": 4,
    "filter_direction": "zero-phase",
    "reference_scheme": "CMR",
    "resample_target_fs": 1250,
    "spatial_factor": 1,
    "bad_channel_method": "coherence+psd",
}


class _FakeRecording:
    def __init__(self, events):
        self.channel_ids = numpy.asarray([0, 1, 2, 3])
        self._events = events

    def has_probe(self):
        return True

    def get_num_channels(self):
        return len(self.channel_ids)

    def get_dtype(self):
        return numpy.dtype("int16")

    def get_sampling_frequency(self):
        return 30000.0

    def get_num_samples(self, segment_index=0):
        return 30000

    def has_scaleable_traces(self):
        return True

    def remove_channels(self, bad_channel_ids):
        self._events.append(("remove_channels", list(bad_channel_ids)))
        return self


def _patch_spikeinterface_passthrough(monkeypatch):
    monkeypatch.setattr(spikeinterface.full, "detect_bad_channels", lambda recording, *, method: ([], None))
    monkeypatch.setattr(spikeinterface.full, "bandpass_filter", lambda recording, **kwargs: recording)
    monkeypatch.setattr(
        spikeinterface.full, "common_reference", lambda recording, *, reference, operator, groups: recording
    )
    monkeypatch.setattr(spikeinterface.full, "resample", lambda recording, *, resample_rate: recording)


def _patch_add_recording(monkeypatch, calls):
    def add_recording_to_nwbfile(*, recording, nwbfile, parent_container, iterator_options):
        calls.append(
            {
                "recording": recording,
                "nwbfile": nwbfile,
                "parent_container": parent_container,
                "iterator_options": iterator_options,
            }
        )

    monkeypatch.setattr(neuroconv.tools.spikeinterface, "add_recording_to_nwbfile", add_recording_to_nwbfile)


class _FakeIO:
    def __init__(self, *, path, mode):
        self.path = path
        self.mode = mode

    def __enter__(self):
        return self

    def __exit__(self, *exception):
        return False

    def write(self, nwbfile):
        _FakeIO.written.append({"path": self.path, "mode": self.mode, "nwbfile": nwbfile})


@pytest.mark.ai_generated
def test_add_lfp_to_nwbfile_uses_processing_lfp_container(monkeypatch) -> None:
    calls: list = []
    _patch_add_recording(monkeypatch, calls)
    recording = object()
    nwbfile = object()

    returned = add_lfp_to_nwbfile(recording=recording, nwbfile=nwbfile)

    assert returned is nwbfile
    assert len(calls) == 1
    assert calls[0]["recording"] is recording
    assert calls[0]["nwbfile"] is nwbfile
    assert calls[0]["parent_container"] == "processing/LFP"
    assert calls[0]["iterator_options"] is None


@pytest.mark.ai_generated
def test_run_lfp_pipeline_adds_extracted_lfp_without_writing(monkeypatch) -> None:
    _patch_spikeinterface_passthrough(monkeypatch)
    calls: list = []
    _patch_add_recording(monkeypatch, calls)
    events: list = []
    recording = _FakeRecording(events)
    nwbfile = object()

    returned = run_lfp_pipeline(recording=recording, nwbfile=nwbfile, parameters=dict(_VALID_PARAMETERS))

    assert returned is nwbfile
    assert len(calls) == 1
    assert calls[0]["nwbfile"] is nwbfile
    assert calls[0]["parent_container"] == "processing/LFP"
    assert set(calls[0]["iterator_options"]) == {"buffer_shape", "chunk_shape"}


@pytest.mark.ai_generated
def test_run_lfp_pipeline_writes_nwbfile_when_path_given(monkeypatch, tmp_path) -> None:
    _patch_spikeinterface_passthrough(monkeypatch)
    _patch_add_recording(monkeypatch, [])
    _FakeIO.written = []
    monkeypatch.setattr(pynwb, "NWBHDF5IO", _FakeIO)
    events: list = []
    recording = _FakeRecording(events)
    nwbfile = object()
    nwbfile_path = tmp_path / "lfp.nwb"

    run_lfp_pipeline(
        recording=recording, nwbfile=nwbfile, parameters=dict(_VALID_PARAMETERS), nwbfile_path=nwbfile_path
    )

    assert len(_FakeIO.written) == 1
    assert _FakeIO.written[0]["nwbfile"] is nwbfile
    assert _FakeIO.written[0]["mode"] == "w"
    assert _FakeIO.written[0]["path"] == str(nwbfile_path)


def _noise_recording(*, num_channels: int, sampling_frequency: float, seconds: float):
    recording = spikeinterface.generation.NoiseGeneratorRecording(
        num_channels=num_channels,
        sampling_frequency=sampling_frequency,
        durations=[seconds],
        dtype="float32",
        strategy="on_the_fly",
    )
    return recording


@pytest.mark.ai_generated
@pytest.mark.parametrize("num_channels", [16, 384, 1536])
def test_bounded_blocks_keep_their_source_span_small(num_channels: int) -> None:
    source_recording = _noise_recording(num_channels=num_channels, sampling_frequency=30000.0, seconds=3600.0)
    lfp_recording = _noise_recording(num_channels=num_channels, sampling_frequency=1250.0, seconds=3600.0)

    iterator_options = bound_lfp_iterator_options(
        source_recording=source_recording, lfp_recording=lfp_recording, freq_min=1
    )

    buffer_frames, buffer_channels = iterator_options["buffer_shape"]
    chunk_frames, chunk_channels = iterator_options["chunk_shape"]
    source_bytes_per_second = num_channels * 4 * 30000.0
    margin_seconds = 3 / 1 + 0.1
    block_seconds = max(buffer_frames / 1250.0, 1.0)
    source_span_bytes = (block_seconds + 2 * margin_seconds) * source_bytes_per_second
    assert source_span_bytes <= max(500e6, (1.0 + 2 * margin_seconds) * source_bytes_per_second)
    assert buffer_frames < lfp_recording.get_num_samples(segment_index=0)
    assert buffer_channels == num_channels
    assert buffer_frames % chunk_frames == 0
    assert chunk_channels == min(num_channels, 64)


@pytest.mark.ai_generated
def test_short_recording_is_written_in_one_block() -> None:
    source_recording = _noise_recording(num_channels=4, sampling_frequency=30000.0, seconds=2.0)
    lfp_recording = _noise_recording(num_channels=4, sampling_frequency=1250.0, seconds=2.0)

    iterator_options = bound_lfp_iterator_options(
        source_recording=source_recording, lfp_recording=lfp_recording, freq_min=1
    )

    assert iterator_options == {"buffer_shape": (2500, 4), "chunk_shape": (2500, 4)}


@pytest.mark.ai_generated
def test_bounded_blocks_write_the_same_lfp_as_one_block(tmp_path) -> None:
    source_recording = spikeinterface.core.generate_recording(
        num_channels=4, sampling_frequency=30000.0, durations=[20.0], seed=0
    )
    lfp_recording = spikeinterface.full.resample(
        spikeinterface.full.bandpass_filter(source_recording, freq_min=1, freq_max=400, ignore_low_freq_error=True),
        resample_rate=1250,
    )
    expected_traces = lfp_recording.get_traces()
    iterator_options = {"buffer_shape": (1000, 4), "chunk_shape": (500, 4)}
    nwbfile = pynwb.testing.mock.file.mock_NWBFile()
    nwbfile_path = tmp_path / "lfp.nwb"

    add_lfp_to_nwbfile(recording=lfp_recording, nwbfile=nwbfile, iterator_options=iterator_options)
    with pynwb.NWBHDF5IO(path=str(nwbfile_path), mode="w") as io:
        io.write(nwbfile)

    with pynwb.NWBHDF5IO(path=str(nwbfile_path), mode="r") as io:
        written = io.read().processing["ecephys"]["LFP"]
        series = next(iter(written.electrical_series.values()))
        written_traces = series.data[:]
        written_chunks = series.data.chunks
    numpy.testing.assert_allclose(written_traces, expected_traces, rtol=0, atol=1e-3)
    assert written_chunks == (500, 4)
