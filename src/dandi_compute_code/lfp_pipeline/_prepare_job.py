import contextlib
import hashlib
import importlib.metadata
import io
import json
import logging
import os
import pathlib
import tempfile

import beartype
import dandi
import dandi.dandiapi
import dandi.download
import dandi.upload

from ._globals import _JOB_CAPSULES_DANDISET_ID, _LFP_CONTAINER_IMAGE_TEMPLATE
from ._handle_template import generate_lfp_submission_script
from .._base_directory import _DEFAULT_BASE_DIRECTORY, _processing_directory, _work_directory
from .._codebase_commit_hash import _codebase_commit_hash
from ..aind_ephys_pipeline import UnmappedContentIDError
from ..dandiset._blob_mirror import resolve_blob_path
from ..dandiset._globals import _dandiset_derivatives_relative_dir
from ..dandiset._job_id import (
    _PROVENANCE_KEY,
    _capsule_names_from_asset_paths,
    _compute_job_hash,
    _find_existing_capsule_path,
    _next_available_job_id,
)
from ..dandiset._load_content_id_to_usage_dandiset_path import _load_content_id_to_usage_dandiset_path
from ..dandiset._validate_source_asset import validate_source_asset

_log = logging.getLogger(__name__)


@beartype.beartype
def build_lfp_pipeline_path(*, dandiset_id: str, output_within_dandiset_path: str) -> str:
    """
    Build the path of the LFP pipeline directory that holds an asset's job capsules.

    Returns
    -------
    str
        The pipeline directory path under the job capsules Dandiset.
    """
    derivatives_relative_dir = _dandiset_derivatives_relative_dir(dandiset_id)
    pipeline_path = f"derivatives/{derivatives_relative_dir}/{output_within_dandiset_path}/pipeline-lfp"
    return pipeline_path


@beartype.beartype
def build_lfp_output_file_name(within_dandiset_path: str, /) -> str:
    """
    Build the file name of the NWB file an LFP capsule writes for a source asset.

    The name keeps the BIDS entities of the source asset and marks the output with ``desc-lfp``.
    A ``desc`` entity of the source is replaced, and its modality suffix becomes ``ecephys``,
    since the output holds only the LFP. For example ``sub-01/sub-01_ses-a_desc-raw_ecephys.nwb``
    gives ``sub-01_ses-a_desc-lfp_ecephys.nwb``.

    Parameters
    ----------
    within_dandiset_path : str
        The path of the source asset within its Dandiset.

    Returns
    -------
    str
        The output file name, always ending in ``.nwb``.
    """
    stem = pathlib.PurePosixPath(within_dandiset_path).name.removesuffix(".nwb")
    parts = stem.split("_")
    if "-" not in parts[-1]:
        parts = parts[:-1]
    entities = [part for part in parts if not part.startswith("desc-")]
    output_file_name = "_".join([*entities, "desc-lfp", "ecephys"]) + ".nwb"
    return output_file_name


@beartype.beartype
def build_lfp_job_hash(
    *,
    dandiset_id: str,
    within_dandiset_path: str,
    bidsy_version: str,
    params_id: str,
    content_id: str,
) -> str:
    """
    Build the six-character hash that identifies one LFP job.

    The LFP pipeline has no config, so an empty config takes part in the hash. The codebase
    version is left out for the same reason it is on the AIND side: a job is the same logical
    job whichever release of this package formed it.

    Returns
    -------
    str
        The hash half of the job ID naming the capsule directory.
    """
    job_hash = _compute_job_hash(
        dandiset_id=dandiset_id,
        within_dandiset_path=within_dandiset_path,
        pipeline="lfp",
        version=bidsy_version,
        params=params_id,
        config="",
        content_id=content_id,
    )
    return job_hash


@beartype.beartype
def _image_file_name(container_image: str, /) -> str:
    """
    The file an image is kept under in the shared Apptainer cache.

    It follows the naming Nextflow gives the AIND images in the same cache, so every image there
    is named the one way.
    """
    image_file_name = f"{container_image.replace('/', '-').replace(':', '-')}.img"
    return image_file_name


@beartype.beartype
def _resolve_parameters_file(parameters_key: str, /) -> tuple[pathlib.Path, str]:
    """Resolve a registered parameters key to its file path and short MD5 identifier."""
    params_registry_path = pathlib.Path(__file__).parent / "registries" / "registered_params.json"
    params_registry = json.loads(params_registry_path.read_text())
    if parameters_key not in params_registry:
        registered_keys = list(params_registry.keys())
        message = (
            f"Parameters key '{parameters_key}' is not registered. "
            f"Registered keys are: {registered_keys}. "
            "To register a new parameters file, add the JSON file to the `params/` directory "
            "and add an entry to `registries/registered_params.json` mapping the short name to its "
            "relative `path` and full MD5 `md5`."
        )
        raise ValueError(message)
    parameters_file_path = pathlib.Path(__file__).parent / "params" / params_registry[parameters_key]["path"]
    actual_md5 = hashlib.md5(parameters_file_path.read_bytes()).hexdigest()
    expected_md5 = params_registry[parameters_key]["md5"]
    if actual_md5 != expected_md5:
        message = (
            f"MD5 mismatch for parameters file '{parameters_file_path.name}': "
            f"expected {expected_md5!r}, got {actual_md5!r}. "
            "The file may have been modified. Update the `md5` in `registries/registered_params.json` "
            "to reflect the new file contents."
        )
        raise ValueError(message)
    return parameters_file_path, actual_md5[0:7]


@beartype.beartype
def prepare_lfp_job(
    *,
    pipeline_version: str,
    content_id: str | None = None,
    dandiset_id: str | None = None,
    dandiset_path: str | None = None,
    parameters_key: str = "default",
    base_directory: pathlib.Path = _DEFAULT_BASE_DIRECTORY,
    force_new_capsule: bool = False,
    silent: bool = False,
) -> pathlib.Path | None:
    """
    Prepare a single LFP job capsule for an asset, or skip it if one already exists.

    This mirrors :func:`~dandi_compute_code.aind_ephys_pipeline.prepare_aind_ephys_job`
    but is much simpler. The job runs a container with Apptainer, with duct inside it,
    so there is no pipeline repository checkout and no Nextflow config. Exactly one
    capsule is ever prepared per asset. When a capsule already exists for the
    resolved output path, the function returns ``None`` without preparing another.

    Parameters
    ----------
    pipeline_version : str
        The container image tag to run, for example ``v0.4.0``.
    content_id : str, optional
        The content ID for the data to be processed.
    dandiset_id : str, optional
        The Dandiset ID, used to look up the content ID if it is not provided.
    dandiset_path : str, optional
        The asset path, used to look up the content ID if it is not provided.
    parameters_key : str, optional
        The registered LFP parameters key.
    base_directory : pathlib.Path, optional
        The structured base directory. This repository's checkout and the
        processing directory are read from their fixed places under it.
    force_new_capsule : bool, optional
        Whether to form a new capsule even when one already exists for this job,
        under a job ID disambiguated with a counter when the existing one was
        formed on the same day.
    silent : bool, optional
        Whether to suppress DANDI client output.

    Returns
    -------
    pathlib.Path or None
        The path to the generated submission script, or ``None`` if a capsule
        already existed.

    Raises
    ------
    UnsupportedAssetError
        The content ID, Dandiset ID or path of the asset contains characters that jobs do
        not support.
    """
    if not content_id and not (dandiset_id and dandiset_path):
        message = "Either content_id or both dandiset_id and dandiset_path must be provided."
        raise ValueError(message)
    if pipeline_version == "":
        message = f"Pipeline version passed for `{content_id=}` is empty!"
        raise ValueError(message)

    parameters_file_path, params_id = _resolve_parameters_file(parameters_key)

    if content_id is None:
        client = dandi.dandiapi.DandiAPIClient()
        source_dandiset = client.get_dandiset(dandiset_id=dandiset_id)
        asset = source_dandiset.get_asset_by_path(path=dandiset_path)
        metadata = asset.get_raw_metadata()
        content_id = metadata["contentUrl"][1].split("/")[-1]

    content_id_to_usage_dandiset_path = _load_content_id_to_usage_dandiset_path()
    if content_id not in content_id_to_usage_dandiset_path:
        message = (
            f"Content ID {content_id} not found in content ID to usage Dandiset path mapping. "
            "This likely means that the content ID is not associated with a Dandiset, "
            "or that the mapping file is out of date."
        )
        raise UnmappedContentIDError(message)

    dandiset_id, dandiset_path = next(iter(content_id_to_usage_dandiset_path[content_id].items()))
    validate_source_asset(content_id=content_id, dandiset_id=dandiset_id, within_dandiset_path=dandiset_path)
    output_within_dandiset_path = dandiset_path.removesuffix(".nwb")

    dandi_compute_code_commit_hash = _codebase_commit_hash()

    codebase_version = importlib.metadata.version("dandi-compute-code")
    bidsy_pipeline_version = pipeline_version.replace("-", "+")
    pipeline_dandiset_path = build_lfp_pipeline_path(
        dandiset_id=dandiset_id, output_within_dandiset_path=output_within_dandiset_path
    )
    job_hash = build_lfp_job_hash(
        dandiset_id=dandiset_id,
        within_dandiset_path=dandiset_path,
        bidsy_version=bidsy_pipeline_version,
        params_id=params_id,
        content_id=content_id,
    )

    client = dandi.dandiapi.DandiAPIClient(token=os.environ["DANDI_API_KEY"])
    dandiset = client.get_dandiset(dandiset_id=_JOB_CAPSULES_DANDISET_ID)
    existing_capsule_names = _capsule_names_from_asset_paths(
        asset_paths=(asset.path for asset in dandiset.get_assets_with_path_prefix(path=f"{pipeline_dandiset_path}/")),
        pipeline_dandiset_path=pipeline_dandiset_path,
    )
    existing_capsule_path = _find_existing_capsule_path(
        capsule_names=existing_capsule_names,
        pipeline_dandiset_path=pipeline_dandiset_path,
        job_hash=job_hash,
    )
    if existing_capsule_path is not None and not force_new_capsule:
        _log.info(f"LFP capsule already exists at {existing_capsule_path}; skipping preparation.")
        return None

    job_id = _next_available_job_id(job_hash=job_hash, taken_job_ids=existing_capsule_names)
    output_dandiset_path_base = f"{pipeline_dandiset_path}/{job_id}"

    nwbfile_path = str(resolve_blob_path(content_id=content_id))

    processing_directory = _processing_directory(base_directory)
    temporary_processing_directory = pathlib.Path(tempfile.mkdtemp(dir=processing_directory, prefix="prepare-job-"))
    dandi.download.download(
        urls=f"DANDI:{_JOB_CAPSULES_DANDISET_ID}",
        output_dir=temporary_processing_directory,
        get_metadata=True,
        get_assets=False,
    )

    dandiset_output_dir = temporary_processing_directory / _JOB_CAPSULES_DANDISET_ID / output_dandiset_path_base
    code_dir = dandiset_output_dir / "code"
    script_file_path = code_dir / "submit.sh"
    code_parameters_file_path = code_dir / parameters_file_path.name
    dataset_description_file_path = dandiset_output_dir / "dataset_description.json"
    log_directory = dandiset_output_dir / "logs"

    code_dir.mkdir(parents=True)
    log_directory.mkdir()

    # Outputs go under derivatives/, which is what marks a capsule successful once uploaded. The
    # directory is left for the submission script to create, so it only appears once the run does.
    output_nwb_file_path = dandiset_output_dir / "derivatives" / "nwb" / build_lfp_output_file_name(dandiset_path)
    container_image = _LFP_CONTAINER_IMAGE_TEMPLATE.format(version=pipeline_version)
    image_file_path = _work_directory(base_directory) / "apptainer_cache" / _image_file_name(container_image)
    done_tracker_file_path = processing_directory / "done.txt"

    dataset_description = {
        "Name": f"DANDI Compute: LFP pipeline output for Dandiset {dandiset_id}",
        "BIDSVersion": "1.10",
        "DatasetType": "derivative",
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
                "Version": f"v{codebase_version}+{dandi_compute_code_commit_hash}",
                "CodeURL": "https://github.com/dandi-compute/dandi-compute-core",
            },
        ],
        "SourceDatasets": [{"URL": f"https://dandiarchive.org/dandiset/{dandiset_id}/"}],
        # Everything the capsule directory name used to spell out. This block is what the
        # queue jobs table reads back to describe the job.
        _PROVENANCE_KEY: {
            "job_id": job_id,
            "dandiset_id": dandiset_id,
            "within_dandiset_path": dandiset_path,
            "content_id": content_id,
            "pipeline": "lfp",
            "version": bidsy_pipeline_version,
            "codebase": f"v{codebase_version}",
            "params": params_id,
            "config": "",
            "params_key": parameters_key,
        },
    }

    _log.info(f"Writing LFP job files to {dandiset_output_dir.absolute()}")
    generate_lfp_submission_script(
        script_file_path=script_file_path,
        log_directory=str(log_directory),
        dataset_directory=str(dandiset_output_dir),
        container_image=container_image,
        image_file_path=str(image_file_path),
        nwb_file_path=nwbfile_path,
        output_nwb_file_path=str(output_nwb_file_path),
        parameters_key=parameters_key,
        temp_name=temporary_processing_directory.name,
        done_tracker_file_path=str(done_tracker_file_path),
    )
    code_parameters_file_path.write_text(data=parameters_file_path.read_text())
    dataset_description_file_path.write_text(data=json.dumps(obj=dataset_description, indent=2))

    if silent:
        with contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
            dandi.upload.upload(
                paths=[dandiset_output_dir],
                allow_any_path=True,
                validation=dandi.upload.UploadValidation.SKIP,
            )
    else:
        dandi.upload.upload(
            paths=[dandiset_output_dir],
            allow_any_path=True,
            validation=dandi.upload.UploadValidation.SKIP,
        )

    return script_file_path
