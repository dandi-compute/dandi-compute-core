from ._handle_template import generate_lfp_submission_script
from ._prepare_job import build_lfp_job_hash, build_lfp_output_file_name, build_lfp_pipeline_path, prepare_lfp_job
from ._resolve import resolve_filter_kwargs, resolve_reference_spec

# Describing a job as a capsule of generic-stamped-capsule needs the `capsule` extra.
try:
    from ._capsule_specification import build_lfp_capsule_specification, write_lfp_capsule_specification
except ImportError:
    pass

# The runtime processing modules require the LFP container environment
# (SpikeInterface, neuroconv, pynwb, jsonschema). Keep them optional so the
# orchestration side (job capsule creation) can import this package in the base
# environment without that heavy stack installed.
try:
    from ._load_parameters import load_lfp_parameters, validate_lfp_parameters
    from ._extract_lfp import extract_lfp
    from ._read_recording import read_source_recording, select_electrical_series_path
    from ._write_nwb import add_lfp_to_nwbfile, bound_lfp_iterator_options, run_lfp_pipeline
except ImportError:
    pass

__all__ = [
    "generate_lfp_submission_script",
    "prepare_lfp_job",
    "build_lfp_job_hash",
    "build_lfp_pipeline_path",
    "build_lfp_output_file_name",
    "build_lfp_capsule_specification",
    "write_lfp_capsule_specification",
    "resolve_filter_kwargs",
    "resolve_reference_spec",
    "load_lfp_parameters",
    "validate_lfp_parameters",
    "extract_lfp",
    "read_source_recording",
    "select_electrical_series_path",
    "add_lfp_to_nwbfile",
    "bound_lfp_iterator_options",
    "run_lfp_pipeline",
]
