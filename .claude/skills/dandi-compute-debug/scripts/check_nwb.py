"""Sanity-check the raw ElectricalSeries of an NWB file (local path or DANDI S3 URL).

usage: python check_nwb.py <file.nwb | https://dandiarchive.s3.amazonaws.com/blobs/...>
                           [--es acquisition/ElectricalSeriesX] [--chunks N] [--full]

Prints dtype, shape, duration, value range and non-finite counts over N evenly spaced
1 s chunks (or every chunk with --full), and whether the LFP chain of nwb_ecephys
(bandpass 0.1-500 Hz, then resample to 2500 Hz) runs on the first chunk.
Remote files are streamed with remfile; use --full only on local files.
Needs numpy, scipy, h5py, remfile and spikeinterface 0.105 or later.
"""

import argparse

import numpy
import spikeinterface.extractors
import spikeinterface.preprocessing


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("path")
    ap.add_argument("--es", default=None, help="electrical_series_path, needed if the file has several")
    ap.add_argument("--chunks", type=int, default=50)
    ap.add_argument("--full", action="store_true")
    args = ap.parse_args()

    remote = args.path.startswith(("http://", "https://", "s3://"))
    kw = dict(stream_mode="remfile") if remote else {}
    rec = spikeinterface.extractors.read_nwb_recording(args.path, electrical_series_path=args.es, **kw)
    fs = rec.sampling_frequency
    print(rec)
    print(
        f"dtype={rec.get_dtype()} channels={rec.get_num_channels()} fs={fs} "
        f"duration={rec.get_total_duration() / 60:.1f} min segments={rec.get_num_segments()}"
    )

    chunk = int(fs)
    bad_chunks, checked, lo, hi = [], 0, numpy.inf, -numpy.inf
    for seg in range(rec.get_num_segments()):
        n = rec.get_num_samples(seg)
        starts = numpy.arange(0, n, chunk) if args.full else numpy.linspace(0, n - chunk, args.chunks).astype(int)
        for s in starts:
            tr = rec.get_traces(segment_index=seg, start_frame=int(s), end_frame=min(int(s) + chunk, n))
            checked += 1
            fin = numpy.isfinite(tr)
            if not fin.all():
                bad_chunks.append((seg, int(s), int((~fin).sum())))
            if fin.any():
                lo, hi = min(lo, tr[fin].min()), max(hi, tr[fin].max())
    print(f"checked {checked} chunks of 1 s: {len(bad_chunks)} contain non-finite values; finite range [{lo}, {hi}]")
    for seg, s, k in bad_chunks[:10]:
        print(f"  seg {seg} frame {s} (t={s / fs:.1f} s): {k} non-finite")

    if numpy.issubdtype(rec.get_dtype(), numpy.floating) and (bad_chunks or abs(hi) > 1e10):
        # garbage floats usually mean integer samples were written into a float dataset
        tr = rec.get_traces(start_frame=0, end_frame=chunk, return_in_uV=False)
        as_i16 = numpy.ascontiguousarray(tr).view("<i2")
        print(
            f"HINT: float data looks like garbage. Bytes viewed as int16: shape {as_i16.shape}, "
            f"std {as_i16.std():.1f}, first values {as_i16[0, :8]} (a plausible signal => wrong dtype on write)"
        )

    seg, s = (bad_chunks[0][0], bad_chunks[0][1]) if bad_chunks else (0, 0)
    lfp = spikeinterface.preprocessing.resample(
        spikeinterface.preprocessing.bandpass_filter(rec, freq_min=0.1, freq_max=500, ignore_low_freq_error=True), 2500
    )
    s_lfp = int(s * 2500 / fs)
    try:
        lfp.get_traces(segment_index=seg, start_frame=s_lfp, end_frame=min(s_lfp + 2500, lfp.get_num_samples(seg)))
        print("nwb_ecephys LFP chain (bandpass + resample): OK on that chunk")
    except ValueError as e:
        print(f"nwb_ecephys LFP chain (bandpass + resample): {e}")


if __name__ == "__main__":
    main()
