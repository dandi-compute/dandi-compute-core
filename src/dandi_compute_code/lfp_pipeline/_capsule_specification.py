"""
Describe an LFP job as a capsule of generic-stamped-capsule, for one asset.

The submission template (``templates/submission_template.txt``) wraps a six-line operation in the
rest of a job: pulling the image, binding the cluster's mirror of the archive into it, duct, and
uploading the capsule however the job ends. As a capsule of generic-stamped-capsule, the operation
is all that is left to describe. The asset is a source of one record, minted from the URL of its
blob, its size and its SHA-256, and the framework forms, claims, runs and records the capsule, with
duct and a ``[DATALAD RUNCMD]`` record of the run.

What stays this repository's own is everything around one run: the registries, the job IDs, the
queue and its SLURM arrays, and the upload of capsules to the job capsules Dandiset.
"""

import importlib.metadata
import json
import pathlib
import shutil

import beartype
import generic_stamped_capsule

from ._globals import _LFP_CONTAINER_IMAGE_TEMPLATE
from ._prepare_job import _resolve_parameters_file, build_lfp_job_hash, build_lfp_output_file_name
from .._codebase_commit_hash import _codebase_commit_hash
from ..dandiset._job_id import _PROVENANCE_KEY, _next_available_job_id

_CAPSULE_NAME = "lfp"
_CONTAINER_NAME = "dandi-compute-lfp"
_MANIFEST_FILE_NAME = "asset.urls.jsonl"
_SPECIFICATION_FILE_NAME = "capsule.toml"
_OUTPUT_DIRECTORY = "derivatives/nwb"
_SHA256_DIGEST = "dandi:sha2-256"


@beartype.beartype
def _blob_url(asset: dict, /) -> str:
    blob_urls = [url for url in asset.get("contentUrl", []) if "/blobs/" in url]
    if not blob_urls:
        message = f"The asset {asset.get('path')!r} has no blob, such as a Zarr asset has, so it cannot be one record."
        raise ValueError(message)
    return blob_urls[0]


@beartype.beartype
def _asset_record(asset: dict, /) -> dict:
    """The URL record of the asset, as the framework's ``urls`` manifest holds it."""
    record = {"path": asset["path"], "url": _blob_url(asset), "size": asset["contentSize"]}
    sha256 = asset.get("digest", {}).get(_SHA256_DIGEST)
    # Without a SHA-256, the framework keys the file by its URL, and git-annex asks S3 for its size.
    if sha256 is not None:
        record["sha256"] = sha256
    return record


@beartype.beartype
def build_lfp_capsule_specification(
    *,
    asset: dict,
    dandiset_id: str,
    pipeline_version: str,
    parameters_key: str = "default",
    download: bool = False,
    time_limit_minutes: int | float = 0,
    job_id: str | None = None,
) -> dict:
    """
    Build the specification of a generic-stamped-capsule capsule that runs the LFP pipeline on one asset.

    The asset is the source of the capsule, minted from its record of the Dandiset's
    ``assets.jsonld`` as ``sourcedata/{dandiset_id}/{path}``. The LFP extraction reads every sample
    of the recording's traces, so how they reach the image matters more here than for a pipeline
    that reads a little of each file:

    - By default the capsule is mounted with datalad-fuse, and the image reads the asset as a plain
      file whose bytes are fetched from S3 as they are read. Nothing needs a mirror of the archive
      or bind paths into it, and the image needs nothing of the framework. But every byte of the
      traces crosses HTTP, through one Python process that serves the mount, on every run, where
      the mirror on the cluster serves them from local disk.
    - With ``download``, the asset is downloaded whole before the run instead, by git-annex, which
      checks it against its SHA-256. The run then reads a local file, at the cost of holding the
      whole asset on disk for the run.

    Parameters
    ----------
    asset : dict
        The asset's record of its Dandiset's ``assets.jsonld``: its ``path``, ``contentSize``,
        ``contentUrl`` and ``digest``.
    dandiset_id : str
        The Dandiset the asset belongs to.
    pipeline_version : str
        The tag of the LFP image to run, for example ``v0.4.0``.
    parameters_key : str, optional
        The registered LFP parameters key.
    download : bool, optional
        Whether to download the asset whole before the run, rather than stream it as it is read.
    time_limit_minutes : int or float, optional
        Stop the run after this many minutes (0 for no limit).
    job_id : str, optional
        The job ID the capsule records, if not that of today for the job's hash.

    Returns
    -------
    dict
        The specification, as the TOML document of the capsule's ``code/capsule.toml``.
    """
    within_dandiset_path = asset["path"]
    content_id = _blob_url(asset).rstrip("/").split("/")[-1]
    parameters_file_path, params_id = _resolve_parameters_file(parameters_key)
    bidsy_pipeline_version = pipeline_version.replace("-", "+")
    codebase_version = importlib.metadata.version("dandi-compute-code")
    container_image = _LFP_CONTAINER_IMAGE_TEMPLATE.format(version=pipeline_version)
    input_path = f"sourcedata/{dandiset_id}/{within_dandiset_path}"
    output_path = f"{_OUTPUT_DIRECTORY}/{build_lfp_output_file_name(within_dandiset_path)}"
    if job_id is None:
        job_hash = build_lfp_job_hash(
            dandiset_id=dandiset_id,
            within_dandiset_path=within_dandiset_path,
            bidsy_version=bidsy_pipeline_version,
            params_id=params_id,
            content_id=content_id,
        )
        job_id = _next_available_job_id(job_hash=job_hash, taken_job_ids=())

    specification = {
        "capsule": {
            "name": _CAPSULE_NAME,
            "description": f"LFP extraction of {within_dandiset_path} of Dandiset {dandiset_id}",
        },
        "sources": [
            {
                "name": dandiset_id,
                "manifest": _MANIFEST_FILE_NAME,
                "url": f"https://dandiarchive.org/dandiset/{dandiset_id}/",
            },
        ],
        "container": {"name": _CONTAINER_NAME, "image": f"docker://{container_image}", "options": ["--cleanenv"]},
        "run": {
            "command": [
                "python",
                "-m",
                "dandi_compute_code.lfp_pipeline",
                "--input",
                input_path,
                "--output",
                output_path,
                "--params",
                parameters_key,
            ],
            "code": [parameters_file_path.name],
            "outputs": [_OUTPUT_DIRECTORY],
            # Downloaded whole, the asset is a local file that the image reads itself, so nothing is mounted.
            "stream": "adapter" if download else "mount",
            "fetch": [input_path] if download else [],
            "timeout": time_limit_minutes,
        },
        "dataset_description": {
            "Name": f"DANDI Compute: LFP pipeline output for Dandiset {dandiset_id}",
            "GeneratedBy": [
                {
                    "Name": "DANDI Compute: LFP Pipeline",
                    "Description": "A minimal SpikeInterface-based LFP extraction pipeline run from a container.",
                    "Version": pipeline_version,
                    "CodeURL": container_image,
                },
                {
                    "Name": "DANDI Compute: Code",
                    "Description": "The primary source code for orchestration on MIT Engaging.",
                    "Version": f"v{codebase_version}+{_codebase_commit_hash()}",
                    "CodeURL": "https://github.com/dandi-compute/dandi-compute-core",
                },
            ],
            # The same block as a capsule prepared for the cluster records, which the queue reads back.
            _PROVENANCE_KEY: {
                "job_id": job_id,
                "dandiset_id": dandiset_id,
                "within_dandiset_path": within_dandiset_path,
                "content_id": content_id,
                "pipeline": "lfp",
                "version": bidsy_pipeline_version,
                "codebase": f"v{codebase_version}",
                "params": params_id,
                "config": "",
                "params_key": parameters_key,
            },
        },
    }
    return specification


@beartype.beartype
def write_lfp_capsule_specification(
    *,
    directory: pathlib.Path,
    asset: dict,
    dandiset_id: str,
    pipeline_version: str,
    parameters_key: str = "default",
    download: bool = False,
    time_limit_minutes: int | float = 0,
    job_id: str | None = None,
) -> pathlib.Path:
    """
    Write the specification of an LFP capsule for one asset, with the files it names, into a directory.

    The directory then holds ``capsule.toml``, the asset's one-record manifest
    (``asset.urls.jsonl``) and the registered parameters file, which is what
    ``generic-stamped-capsule execute`` runs.

    Parameters
    ----------
    directory : pathlib.Path
        Where to write them.
    asset : dict
        The asset's record of its Dandiset's ``assets.jsonld``.
    dandiset_id : str
        The Dandiset the asset belongs to.
    pipeline_version : str
        The tag of the LFP image to run.
    parameters_key : str, optional
        The registered LFP parameters key.
    download : bool, optional
        Whether to download the asset whole before the run (see ``build_lfp_capsule_specification``).
    time_limit_minutes : int or float, optional
        Stop the run after this many minutes (0 for no limit).
    job_id : str, optional
        The job ID the capsule records, if not that of today for the job's hash.

    Returns
    -------
    pathlib.Path
        The specification's file.
    """
    specification = build_lfp_capsule_specification(
        asset=asset,
        dandiset_id=dandiset_id,
        pipeline_version=pipeline_version,
        parameters_key=parameters_key,
        download=download,
        time_limit_minutes=time_limit_minutes,
        job_id=job_id,
    )
    directory.mkdir(parents=True, exist_ok=True)
    (directory / _MANIFEST_FILE_NAME).write_text(json.dumps(_asset_record(asset)) + "\n")
    parameters_file_path, _ = _resolve_parameters_file(parameters_key)
    shutil.copyfile(parameters_file_path, directory / parameters_file_path.name)
    specification_file_path = directory / _SPECIFICATION_FILE_NAME
    specification_file_path.write_text(generic_stamped_capsule.format_toml(specification))
    return specification_file_path
