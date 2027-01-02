"""
Private helpers for the :mod:`._pipeline_queue` model.

This companion module holds the lower-level utilities the ``PipelineQueue`` /
``JobCapsule`` model depends on (assets-path parsing, capsule-record construction,
upstream-metadata lookup, queue-config validation, content-id ordering, and log
parsing).
"""

from __future__ import annotations

import collections
import concurrent.futures
import datetime
import http.client
import json
import logging
import pathlib
import random
import subprocess
import time
import urllib.error
import urllib.request
from collections.abc import Collection
from dataclasses import dataclass

import beartype

from ._globals import (
    _CLAIM_ID_RE,
    _DURATION_PART_RE,
    _PACKAGED_PIPELINE_CONFIGS_PATH,
    _VERSION_TAG_RE,
)
from ._job_capsule import _derive_job_status
from ._job_info import JobInfo
from ..aind_ephys_pipeline._pipeline_version import _parse_pipeline_version
from ..dandiset._job_id import _JOB_ID_RE, _PROVENANCE_KEY
from ..dandiset._load_assets_jsonld_metadata import (
    AssetMetadata,
    AssetsJsonldMetadata,
    _build_asset_metadata,
)
from ..dandiset._load_content_id_to_usage_dandiset_path import _load_content_id_to_usage_dandiset_path
from ..schemas import validate_against_schema

_log = logging.getLogger(__name__)

_UPSTREAM_JSONLD_URL_TEMPLATE = "https://dandiarchive.s3.amazonaws.com/dandisets/{dandiset_id}/draft/assets.jsonld"
_BLOB_URL_TEMPLATE = "https://dandiarchive.s3.amazonaws.com/blobs/{prefix}/{infix}/{content_id}"

#: Where a capsule keeps a postprocessed Zarr (``postprocessed``) or a spike sorting NWB file
#: (``nwb``). Outputs go under ``derivatives``. A run that failed keeps what its finished steps
#: wrote under ``logs/intermediate`` instead, unless it ran before the submission script checked
#: Nextflow's exit status.
_SORTING_OUTPUT_DIRECTORIES = (
    "derivatives/postprocessed",
    "derivatives/nwb",
    "logs/intermediate/postprocessed",
    "logs/intermediate/nwb",
)


@beartype.beartype
def _find_segment_index(parts: tuple[str, ...], prefix: str, start: int = 0) -> int | None:
    """Return the index of the first part starting with ``prefix`` at or after ``start``."""
    for index in range(start, len(parts)):
        if parts[index].startswith(prefix):
            return index
    return None


@beartype.beartype
@dataclass(frozen=True)
class _CapsuleLocation:
    """Where one job capsule sits in a Dandiset."""

    dandiset_id: str
    within_dandiset_path: str
    pipeline: str
    capsule_path: str
    job_id: str


@beartype.beartype
def _parse_capsule_location(asset_path: str, /) -> tuple[_CapsuleLocation, str] | None:
    """
    Parse an asset path of the form
    ``derivatives/dandiset-XXX/.../pipeline-NAME/job-{YYMMDD}{hash}/<subpath>`` into a
    :class:`_CapsuleLocation` and the subpath beneath the job capsule directory. Returns
    ``None`` if the path does not match that layout.
    """
    parts = pathlib.PurePosixPath(asset_path).parts

    dandiset_index = _find_segment_index(parts, "dandiset-")
    if dandiset_index is None:
        return None

    pipeline_index = _find_segment_index(parts, "pipeline-", start=dandiset_index + 1)
    if pipeline_index is None or pipeline_index <= dandiset_index + 1:
        return None

    pipeline = parts[pipeline_index][len("pipeline-") :]
    if not pipeline:
        return None

    capsule_dir_index = pipeline_index + 1
    if capsule_dir_index >= len(parts):
        return None

    job_id = parts[capsule_dir_index]
    if _JOB_ID_RE.fullmatch(job_id) is None:
        return None

    within_dandiset_path = "/".join(parts[dandiset_index + 1 : pipeline_index]) + ".nwb"
    subpath = "/".join(parts[capsule_dir_index + 1 :])

    location = _CapsuleLocation(
        dandiset_id=parts[dandiset_index][len("dandiset-") :],
        within_dandiset_path=within_dandiset_path,
        pipeline=pipeline,
        capsule_path="/".join(parts[: capsule_dir_index + 1]),
        job_id=job_id,
    )
    return location, subpath


@beartype.beartype
def _subpath_is_under(subpath: str, directory: str) -> bool:
    """True if ``subpath`` equals ``directory`` or lives inside it."""
    return subpath == directory or subpath.startswith(f"{directory}/")


@beartype.beartype
def _is_sorting_output(subpath: str, /) -> bool:
    """
    Whether a path beneath a capsule directory is part of a postprocessed Zarr or a spike sorting NWB file.

    Capsules formed before v0.12.11 hold their NWB files directly under ``derivatives``, with no
    ``nwb`` folder around them.
    """
    if any(_subpath_is_under(subpath, directory) for directory in _SORTING_OUTPUT_DIRECTORIES):
        return True
    parts = pathlib.PurePosixPath(subpath).parts
    is_unnested_nwb_file = len(parts) == 2 and parts[0] == "derivatives" and parts[1].endswith(".nwb")
    return is_unnested_nwb_file


@beartype.beartype
def _load_upstream_assets_jsonld_metadata(dandiset_id: str) -> AssetsJsonldMetadata:
    """Fetch and index ``assets.jsonld`` for another dandiset by id."""
    url = _UPSTREAM_JSONLD_URL_TEMPLATE.format(dandiset_id=dandiset_id)
    content_id_to_asset: dict[str, dict[str, object]] = {}
    path_to_asset_metadata: dict[str, AssetMetadata] = {}

    try:
        with urllib.request.urlopen(url, timeout=30) as response:
            assets = json.load(response)
    except (urllib.error.URLError, TimeoutError, json.JSONDecodeError) as exception:
        _log.warning("Unable to load upstream metadata from %s: %s", url, exception)
        return AssetsJsonldMetadata(
            content_id_to_asset=content_id_to_asset,
            path_to_asset_metadata=path_to_asset_metadata,
        )

    if not isinstance(assets, list):
        _log.warning("Expected a JSON array from %s, got %s", url, type(assets).__name__)
        return AssetsJsonldMetadata(
            content_id_to_asset=content_id_to_asset,
            path_to_asset_metadata=path_to_asset_metadata,
        )

    for asset in assets:
        if not isinstance(asset, dict):
            continue
        try:
            content_id, metadata = _build_asset_metadata(asset)
        except ValueError as exception:
            _log.debug("Skipping malformed upstream asset in %s: %s", url, exception)
            continue
        content_id_to_asset[content_id] = asset
        path_to_asset_metadata[metadata.path] = metadata

    return AssetsJsonldMetadata(
        content_id_to_asset=content_id_to_asset,
        path_to_asset_metadata=path_to_asset_metadata,
    )


@beartype.beartype
def _load_blob_size(content_id: str, /) -> int | None:
    """The size in bytes of the DANDI blob *content_id*, or ``None`` when it cannot be read."""
    url = _BLOB_URL_TEMPLATE.format(prefix=content_id[0:3], infix=content_id[3:6], content_id=content_id)
    try:
        with urllib.request.urlopen(urllib.request.Request(url, method="HEAD"), timeout=30) as response:
            content_length = response.headers.get("Content-Length")
    except (urllib.error.URLError, TimeoutError) as exception:
        _log.warning("Unable to read the size of blob %s: %s", url, exception)
        return None
    blob_size = int(content_length) if content_length is not None and content_length.isdigit() else None
    return blob_size


@beartype.beartype
class _UpstreamMetadataCache:
    """Per-call cache of upstream ``assets.jsonld`` lookups, keyed by dandiset id."""

    def __init__(self) -> None:
        self._cache: dict[str, AssetsJsonldMetadata] = {}
        self._content_id_index: dict[str, dict[str, AssetMetadata]] = {}
        self._blob_sizes: dict[str, int | None] = {}

    def get(self, dandiset_id: str) -> AssetsJsonldMetadata:
        if dandiset_id not in self._cache:
            self._cache[dandiset_id] = _load_upstream_assets_jsonld_metadata(dandiset_id)
        return self._cache[dandiset_id]

    def get_by_content_id(self, dandiset_id: str, /) -> dict[str, AssetMetadata]:
        """The upstream assets of *dandiset_id* keyed by content ID, which survives a rename."""
        if dandiset_id not in self._content_id_index:
            path_to_asset_metadata = self.get(dandiset_id).path_to_asset_metadata
            self._content_id_index[dandiset_id] = {
                asset_metadata.content_id: asset_metadata for asset_metadata in path_to_asset_metadata.values()
            }
        return self._content_id_index[dandiset_id]

    def get_blob_size(self, content_id: str, /) -> int | None:
        """The size of a blob read from the archive itself, for content no longer in a draft."""
        if content_id not in self._blob_sizes:
            self._blob_sizes[content_id] = _load_blob_size(content_id)
        return self._blob_sizes[content_id]


#: How long to wait before asking for a small file again, one entry per retry.
_READ_RETRY_DELAYS_SECONDS = (1, 4)


@beartype.beartype
def _read_blob(url: str, /) -> bytes:
    """Download a small file, asking again when the failure may pass."""
    for delay_seconds in _READ_RETRY_DELAYS_SECONDS:
        try:
            with urllib.request.urlopen(url, timeout=30) as response:
                return response.read()
        except (OSError, http.client.HTTPException) as exception:
            if isinstance(exception, urllib.error.HTTPError) and exception.code in (403, 404):
                raise
            _log.info("Reading %s again in %d s: %s", url, delay_seconds, exception)
            time.sleep(delay_seconds)
    with urllib.request.urlopen(url, timeout=30) as response:
        return response.read()


@beartype.beartype
def _read_asset_json(asset: dict[str, object], /) -> dict:
    """Download and parse a small JSON asset from its DANDI blob URL."""
    content_urls = asset.get("contentUrl")
    for url in content_urls if isinstance(content_urls, list) else []:
        if not isinstance(url, str) or "/blobs/" not in url:
            continue
        try:
            payload = json.loads(_read_blob(url))
        except (urllib.error.URLError, TimeoutError, json.JSONDecodeError) as exception:
            _log.warning("Unable to read JSON asset from %s: %s", url, exception)
            continue
        if isinstance(payload, dict):
            return payload
    return {}


@beartype.beartype
class _CapsuleProvenanceCache:
    """
    Per-call cache of job provenance read from each capsule's ``dataset_description.json``.

    A capsule directory name carries only the job ID, so the pipeline version, codebase
    version, parameters and config are read back from the provenance block written into the
    capsule at preparation time.

    ``unreadable_paths`` lists the files that are there but could not be read.
    """

    def __init__(self, metadata: AssetsJsonldMetadata, /) -> None:
        self.unreadable_paths: list[str] = []
        self._metadata = metadata
        self._cache: dict[str, dict] = {}

    def prefetch(self, capsule_paths: Collection[str], /, *, max_workers: int = 8) -> None:
        """Warm the cache for many capsules at once, since each entry costs one HTTP request."""
        missing = [capsule_path for capsule_path in capsule_paths if capsule_path not in self._cache]
        if not missing:
            return
        with concurrent.futures.ThreadPoolExecutor(max_workers=min(max_workers, len(missing))) as executor:
            for capsule_path, provenance in zip(missing, executor.map(self._load, missing)):
                self._cache[capsule_path] = provenance

    def get(self, capsule_path: str, /) -> dict:
        if capsule_path not in self._cache:
            self._cache[capsule_path] = self._load(capsule_path)
        return self._cache[capsule_path]

    def _load(self, capsule_path: str, /) -> dict:
        asset_metadata = self._metadata.path_to_asset_metadata.get(f"{capsule_path}/dataset_description.json")
        if asset_metadata is None:
            _log.warning("Job capsule %s has no dataset_description.json asset", capsule_path)
            return {}
        asset = self._metadata.content_id_to_asset.get(asset_metadata.content_id)
        if asset is None:
            return {}
        dataset_description = _read_asset_json(asset)
        if not dataset_description:
            self.unreadable_paths.append(asset_metadata.path)
        provenance = dataset_description.get(_PROVENANCE_KEY)
        return provenance if isinstance(provenance, dict) else {}


@beartype.beartype
def _resolve_job_info(*, location: _CapsuleLocation, provenance_cache: _CapsuleProvenanceCache) -> JobInfo:
    """Build the full job identity for a capsule from its provenance."""
    fields = provenance_cache.get(location.capsule_path)
    if not fields:
        _log.warning(
            "No job provenance for capsule %s; version, codebase, params and config are left blank",
            location.capsule_path,
        )

    job_info = JobInfo(
        job_id=location.job_id,
        dandiset_id=location.dandiset_id,
        within_dandiset_path=location.within_dandiset_path,
        pipeline=location.pipeline,
        version=str(fields.get("version") or ""),
        params=str(fields.get("params") or ""),
        config=str(fields.get("config") or ""),
        codebase=str(fields.get("codebase") or ""),
    )
    return job_info


@beartype.beartype
def _resolve_source_asset(
    *,
    job_info: JobInfo,
    recorded_content_id: str | None,
    upstream_cache: _UpstreamMetadataCache,
) -> tuple[str | None, int | None]:
    """
    The content ID and size in bytes of the source asset a capsule's job ran on.

    The content ID recorded in the capsule's provenance names exactly what the job ran on and
    never changes. A path in a draft Dandiset does not have that guarantee. It can be renamed,
    or overwritten with new content. So the recorded content ID wins, and its size is found
    wherever that content now sits upstream. Content no longer in the draft at all is still in
    the archive's blob store, which gives its size. Capsules formed before provenance recorded
    a content ID fall back to the asset currently at their path.
    """
    if recorded_content_id is None:
        upstream_metadata = upstream_cache.get(job_info.dandiset_id)
        source_metadata = upstream_metadata.path_to_asset_metadata.get(job_info.within_dandiset_path)
        if source_metadata is None:
            _log.warning(
                "Source asset not found in upstream dandiset %s for within_dandiset_path=%s; "
                "emitting record with null content_id/asset_size_bytes",
                job_info.dandiset_id,
                job_info.within_dandiset_path,
            )
            return None, None
        return source_metadata.content_id, source_metadata.content_size

    source_metadata = upstream_cache.get_by_content_id(job_info.dandiset_id).get(recorded_content_id)
    if source_metadata is None:
        return recorded_content_id, upstream_cache.get_blob_size(recorded_content_id)
    return recorded_content_id, source_metadata.content_size


#: Presence markers accumulated while walking the assets, collapsed into ``status`` once
#: the walk is done (see :func:`_finalize_job_capsule_records`).
_PRESENCE_MARKERS = ("has_code", "has_been_submitted", "has_output", "has_logs", "has_sorting_output")


def _new_capsule_record() -> dict[str, object]:
    return {
        **{marker: False for marker in _PRESENCE_MARKERS},
        "dataset_description_path": {},
        "output_paths": {},
        "log_paths": {},
    }


@beartype.beartype
@dataclass
class _JobCapsuleCollection:
    """Bookkeeping accumulated while walking ``assets.jsonld`` once, keyed by capsule path."""

    records_by_capsule: dict[str, dict[str, object]]
    locations_by_capsule: dict[str, _CapsuleLocation]
    log_timestamps_by_capsule: dict[str, list[str]]
    submit_sh_timestamps_by_capsule: dict[str, str]
    submitted_marker_timestamps_by_capsule: dict[str, list[str]]


@beartype.beartype
def _collect_job_capsules(local_metadata: AssetsJsonldMetadata, /) -> _JobCapsuleCollection:
    """
    Walk every asset path, group by job capsule directory, record presence flags, and
    capture the ``code/submit.sh`` timestamp per capsule (used for ``created_at``) along
    with the ``code/submitted*`` marker timestamps (used for ``job_submission_time``).
    """
    records_by_capsule: dict[str, dict[str, object]] = {}
    locations_by_capsule: dict[str, _CapsuleLocation] = {}
    log_timestamps_by_capsule: dict[str, list[str]] = {}
    submit_sh_timestamps_by_capsule: dict[str, str] = {}
    submitted_marker_timestamps_by_capsule: dict[str, list[str]] = {}

    for asset_path, asset_metadata in local_metadata.path_to_asset_metadata.items():
        parsed = _parse_capsule_location(asset_path)
        if parsed is None:
            continue
        location, subpath = parsed
        capsule_path = location.capsule_path

        locations_by_capsule.setdefault(capsule_path, location)
        record = records_by_capsule.setdefault(capsule_path, _new_capsule_record())

        if _subpath_is_under(subpath, "code"):
            record["has_code"] = True
        if subpath.startswith("code/submitted"):
            record["has_been_submitted"] = True
            submitted_marker_timestamps_by_capsule.setdefault(capsule_path, []).append(asset_metadata.date_modified)
        if subpath == "dataset_description.json":
            record["dataset_description_path"][asset_path] = asset_metadata.content_id
        elif _subpath_is_under(subpath, "derivatives"):
            record["has_output"] = True
            record["output_paths"][asset_path] = asset_metadata.content_id
        elif subpath.startswith("logs/"):
            log_relative_path = subpath.removeprefix("logs/")
            if log_relative_path and log_relative_path != "dataset_description.json":
                record["has_logs"] = True
                record["log_paths"][asset_path] = asset_metadata.content_id
                log_timestamps_by_capsule.setdefault(capsule_path, []).append(asset_metadata.date_modified)
        if _is_sorting_output(subpath):
            record["has_sorting_output"] = True

        if subpath == "code/submit.sh":
            submit_sh_timestamps_by_capsule[capsule_path] = asset_metadata.date_modified

    return _JobCapsuleCollection(
        records_by_capsule=records_by_capsule,
        locations_by_capsule=locations_by_capsule,
        log_timestamps_by_capsule=log_timestamps_by_capsule,
        submit_sh_timestamps_by_capsule=submit_sh_timestamps_by_capsule,
        submitted_marker_timestamps_by_capsule=submitted_marker_timestamps_by_capsule,
    )


@beartype.beartype
def _finalize_job_capsule_records(
    *,
    collection: _JobCapsuleCollection,
    upstream_cache: _UpstreamMetadataCache,
    provenance_cache: _CapsuleProvenanceCache,
    trace_failure_cache: _TraceFailureCache,
) -> list[dict[str, object]]:
    """
    Resolve each capsule's full identity, then attach source-asset fields (``content_id``,
    ``asset_size_bytes``, see :func:`_resolve_source_asset`), and ``created_at`` /
    ``job_submission_time`` / ``job_completion_time`` from local timestamps.

    The presence markers gathered during the walk are collapsed into the single ``status``
    field the table carries. A capsule with output is also checked against its Nextflow trace,
    and is not ``successful`` when a step's last attempt failed. A run that did not succeed is
    ``partial_success`` when it kept a postprocessed Zarr or a spike sorting NWB file, and
    ``failed`` otherwise. The steps that failed are recorded as ``failure_step`` for every
    capsule whose trace shows them.
    """
    provenance_cache.prefetch(collection.locations_by_capsule)
    capsule_paths_that_ran = [
        capsule_path
        for capsule_path, record in collection.records_by_capsule.items()
        if record["has_output"] or record["has_logs"]
    ]
    trace_failure_cache.prefetch(capsule_paths_that_ran)

    finalized: list[dict[str, object]] = []
    for capsule_path, record in collection.records_by_capsule.items():
        location = collection.locations_by_capsule[capsule_path]
        job_info = _resolve_job_info(location=location, provenance_cache=provenance_cache)
        record.update(job_info.to_dict())

        recorded_content_id = provenance_cache.get(capsule_path).get("content_id")
        if not isinstance(recorded_content_id, str) or not recorded_content_id:
            recorded_content_id = None
        content_id, asset_size_bytes = _resolve_source_asset(
            job_info=job_info,
            recorded_content_id=recorded_content_id,
            upstream_cache=upstream_cache,
        )

        completion_times = collection.log_timestamps_by_capsule.get(capsule_path, [])
        # A capsule can carry several submitted markers (e.g. a resubmission); the earliest
        # one is when the job actually left the queue.
        submission_times = collection.submitted_marker_timestamps_by_capsule.get(capsule_path, [])
        presence = {marker: bool(record.pop(marker)) for marker in _PRESENCE_MARKERS}
        ran = presence["has_output"] or presence["has_logs"]
        failed_steps = trace_failure_cache.get(capsule_path) if ran else ()
        record.update(
            {
                "status": _derive_job_status(**presence, has_failed_step=bool(failed_steps)),
                "failure_step": ",".join(failed_steps) or None,
                "content_id": content_id,
                "asset_size_bytes": asset_size_bytes,
                "created_at": collection.submit_sh_timestamps_by_capsule.get(capsule_path),
                "job_submission_time": min(submission_times) if submission_times else None,
                "job_completion_time": max(completion_times) if completion_times else None,
            }
        )
        finalized.append(record)
    return finalized


@beartype.beartype
def _sort_key(record: dict[str, object]) -> tuple[str, str, str, str]:
    # content_id may be None for capsules whose upstream source wasn't resolvable;
    # coerce to "" so sorting stays total.
    return (
        str(record["dandiset_id"]),
        str(record["within_dandiset_path"]),
        str(record["content_id"]) if record["content_id"] is not None else "",
        str(record["job_id"]),
    )


@beartype.beartype
def _validate_pipeline_config(*, pipeline_config: dict) -> None:
    """Validate the pipeline config (top-level ``pipelines`` mapping) against the LinkML schema."""
    validate_against_schema(pipeline_config, schema="pipeline_config", description="pipeline configuration")


@beartype.beartype
def _latest_repository_version_tag(pipeline_directory: pathlib.Path, /) -> str:
    """
    The highest release tag in a local pipeline repository checkout.

    Raises
    ------
    ValueError
        If the checkout carries no release tags.
    """
    tag_output = subprocess.check_output(["git", "tag", "--list"], cwd=pipeline_directory, text=True)
    version_tags = [tag.strip() for tag in tag_output.splitlines() if _VERSION_TAG_RE.fullmatch(tag.strip())]
    if not version_tags:
        message = (
            f"No release tags found in the pipeline repository at '{pipeline_directory}'. "
            "Fetch its tags (`git fetch --tags`) so the latest version can be resolved."
        )
        raise ValueError(message)

    latest_version_tag = max(version_tags, key=lambda tag: _parse_pipeline_version(tag, label="pipeline tag"))
    return latest_version_tag


def _load_pipeline_config() -> dict:
    """
    Read the packaged pipeline configuration and validate it against the LinkML schema.

    Always reads the pipeline configuration packaged with this repo (see
    ``_PACKAGED_PIPELINE_CONFIGS_PATH``) -- there is no local override.

    Raises
    ------
    FileNotFoundError
        If the packaged pipeline configuration file is missing.
    ValueError
        If the pipeline configuration fails LinkML validation.
    """
    if not _PACKAGED_PIPELINE_CONFIGS_PATH.exists():
        message = f"Packaged pipeline configuration is missing: '{_PACKAGED_PIPELINE_CONFIGS_PATH}'."
        raise FileNotFoundError(message)

    pipeline_config = json.loads(_PACKAGED_PIPELINE_CONFIGS_PATH.read_text())
    _validate_pipeline_config(pipeline_config=pipeline_config)
    return pipeline_config


@beartype.beartype
def _drop_excluded_dandisets(*, content_ids: list[str], excluded_dandiset_ids: Collection[str]) -> list[str]:
    """Return *content_ids* without those used in any of *excluded_dandiset_ids*, keeping their order."""
    if not excluded_dandiset_ids:
        return content_ids

    content_id_to_dandiset_path = _load_content_id_to_usage_dandiset_path()
    kept_content_ids = [
        content_id
        for content_id in content_ids
        if not any(
            dandiset_id in excluded_dandiset_ids for dandiset_id in content_id_to_dandiset_path.get(content_id, {})
        )
    ]
    dropped_count = len(content_ids) - len(kept_content_ids)
    if dropped_count:
        _log.info("Dropped %d content IDs from excluded Dandisets %s", dropped_count, sorted(excluded_dandiset_ids))
    return kept_content_ids


@beartype.beartype
def _order_content_ids_for_uniform_dandiset_sampling(*, content_ids: list[str]) -> list[str]:
    """Return content IDs ordered by randomized round-robin across source Dandisets."""
    content_id_to_dandiset_path = _load_content_id_to_usage_dandiset_path()
    content_ids_by_dandiset: dict[str | tuple[str, str], list[str]] = {}
    for content_id in content_ids:
        content_id_mapping = content_id_to_dandiset_path.get(content_id, {})
        if len(content_id_mapping) == 1:
            dandiset_key: str | tuple[str, str] = next(iter(content_id_mapping))
        else:
            dandiset_key = ("content-id", content_id)
        content_ids_by_dandiset.setdefault(dandiset_key, []).append(content_id)

    grouped_content_ids = list(content_ids_by_dandiset.values())
    random.shuffle(grouped_content_ids)
    grouped_content_id_queues: list[collections.deque[str]] = []
    for content_ids_for_dandiset in grouped_content_ids:
        random.shuffle(content_ids_for_dandiset)
        grouped_content_id_queues.append(collections.deque(content_ids_for_dandiset))

    ordered_content_ids: list[str] = []
    while grouped_content_id_queues:
        next_grouped_content_id_queues: list[collections.deque[str]] = []
        for content_ids_for_dandiset in grouped_content_id_queues:
            ordered_content_ids.append(content_ids_for_dandiset.popleft())
            if content_ids_for_dandiset:
                next_grouped_content_id_queues.append(content_ids_for_dandiset)
        grouped_content_id_queues = next_grouped_content_id_queues
    return ordered_content_ids


@beartype.beartype
def _duration_string_to_seconds(duration_string: str) -> float:
    """Parse a Nextflow duration string (for example ``1m 5s``) into seconds."""
    total_seconds = 0.0
    for match in _DURATION_PART_RE.finditer(duration_string):
        value = float(match.group("value"))
        unit = match.group("unit")
        if unit == "ms":
            total_seconds += value / 1000.0
        elif unit == "s":
            total_seconds += value
        elif unit == "m":
            total_seconds += value * 60.0
        elif unit == "h":
            total_seconds += value * 3600.0
        elif unit == "d":
            total_seconds += value * 86400.0
    return total_seconds


@beartype.beartype
def _extract_nextflow_timeline_data(*, timeline_html: str) -> dict | None:
    """Extract the ``window.data`` JSON payload from a Nextflow timeline HTML report."""
    marker = "window.data ="
    marker_index = timeline_html.find(marker)
    if marker_index == -1:
        return None

    object_start = timeline_html.find("{", marker_index)
    if object_start == -1:
        return None

    depth = 0
    in_string = False
    escape = False
    object_end = -1
    for index in range(object_start, len(timeline_html)):
        character = timeline_html[index]
        if in_string:
            if escape:
                escape = False
            elif character == "\\":
                escape = True
            elif character == '"':
                in_string = False
            continue
        if character == '"':
            in_string = True
        elif character == "{":
            depth += 1
        elif character == "}":
            depth -= 1
            if depth == 0:
                object_end = index
                break

    if object_end == -1:
        return None

    try:
        payload = json.loads(timeline_html[object_start : object_end + 1])
    except json.JSONDecodeError:
        return None
    return payload if isinstance(payload, dict) else None


@beartype.beartype
def _read_asset_text(asset: dict[str, object], /) -> str | None:
    """Download a small text asset from its DANDI blob URL."""
    content_urls = asset.get("contentUrl")
    for url in content_urls if isinstance(content_urls, list) else []:
        if not isinstance(url, str) or "/blobs/" not in url:
            continue
        try:
            return _read_blob(url).decode("utf-8", errors="replace")
        except (urllib.error.URLError, TimeoutError, UnicodeDecodeError) as exception:
            _log.warning("Unable to read a text asset from %s: %s", url, exception)
    return None


@beartype.beartype
def _read_text_asset_at_path(*, metadata: AssetsJsonldMetadata, path: str) -> str | None:
    """Download the text of the asset at *path*, or ``None`` when it is absent or unreadable."""
    asset_metadata = metadata.path_to_asset_metadata.get(path)
    if asset_metadata is None:
        return None
    asset = metadata.content_id_to_asset.get(asset_metadata.content_id)
    if asset is None:
        return None
    text = _read_asset_text(asset)
    return text


@beartype.beartype
def _timeline_process_wall_time_seconds(timeline_html: str, /) -> int | None:
    """
    Whole seconds summed over every process duration in a Nextflow ``timeline.html`` report.

    ``None`` when the report carries no readable process list.
    """
    timeline_data = _extract_nextflow_timeline_data(timeline_html=timeline_html)
    processes = timeline_data.get("processes") if timeline_data is not None else None
    if not isinstance(processes, list):
        return None

    total_seconds = 0.0
    for process in processes:
        times = process.get("times") if isinstance(process, dict) else None
        for step in times if isinstance(times, list) else []:
            duration_label = step.get("label") if isinstance(step, dict) else None
            if not isinstance(duration_label, str):
                continue
            total_seconds += _duration_string_to_seconds(duration_label.split("/", 1)[0].strip())
    wall_time_seconds = round(total_seconds)
    return wall_time_seconds


@beartype.beartype
def _read_process_wall_times(
    *, metadata: AssetsJsonldMetadata, capsule_paths: Collection[str], max_workers: int = 8
) -> dict[str, int]:
    """
    Read the summed Nextflow process wall time of every capsule that has a ``logs/timeline.html``.

    The reports are downloaded concurrently, since each one costs an HTTP request. A capsule
    whose report is missing or unreadable is left out of the returned mapping.
    """
    timeline_paths = {
        capsule_path: f"{capsule_path}/logs/timeline.html"
        for capsule_path in capsule_paths
        if f"{capsule_path}/logs/timeline.html" in metadata.path_to_asset_metadata
    }
    if not timeline_paths:
        return {}

    def _load(timeline_path: str) -> int | None:
        timeline_html = _read_text_asset_at_path(metadata=metadata, path=timeline_path)
        return _timeline_process_wall_time_seconds(timeline_html) if timeline_html is not None else None

    with concurrent.futures.ThreadPoolExecutor(max_workers=min(max_workers, len(timeline_paths))) as executor:
        wall_times = dict(zip(timeline_paths, executor.map(_load, timeline_paths.values())))
    process_wall_times = {
        capsule_path: wall_time for capsule_path, wall_time in wall_times.items() if wall_time is not None
    }
    return process_wall_times


#: Trace statuses that fail a run when a step's last attempt ends with one.
_TRACE_FAILED_STATUSES = frozenset({"FAILED", "ABORTED"})

#: Slack allowed when matching a retry's submit time against the end of the attempt it retries.
_RETRY_SUBMIT_TOLERANCE_SECONDS = 1.0


@beartype.beartype
@dataclass
class _TraceRow:
    """One attempt of one step, as a row of a Nextflow ``trace.txt``."""

    task_id: int
    attempt: int | None
    submit: datetime.datetime | None
    duration_seconds: float | None
    name: str
    status: str


@beartype.beartype
def _parse_trace_integer(text: str, /) -> int | None:
    integer = int(text) if text.isdigit() else None
    return integer


@beartype.beartype
def _parse_trace_time(text: str, /) -> datetime.datetime | None:
    try:
        timestamp = datetime.datetime.fromisoformat(text)
    except ValueError:
        return None
    return timestamp


@beartype.beartype
def _parse_trace_duration_seconds(text: str, /) -> float | None:
    if _DURATION_PART_RE.search(text) is None:
        return None
    duration_seconds = _duration_string_to_seconds(text)
    return duration_seconds


@beartype.beartype
def _is_retry_of(*, candidate: _TraceRow, failed: _TraceRow) -> bool:
    """
    Whether *candidate* retries the *failed* attempt of the same step.

    Parallel instances of a step (one per probe, say) share its name and are submitted
    together, while a retry is only submitted once the failed attempt has ended. So a later
    row is the retry when it is the failed attempt's successor (if the trace records attempts)
    or was submitted after it ended (if it records times), and otherwise by order alone.
    """
    if candidate.name != failed.name or candidate.task_id <= failed.task_id:
        return False
    if candidate.attempt is not None and failed.attempt is not None:
        return candidate.attempt == failed.attempt + 1
    if candidate.submit is None or failed.submit is None or failed.duration_seconds is None:
        return True
    elapsed_seconds = (candidate.submit - failed.submit).total_seconds()
    is_retry = elapsed_seconds >= failed.duration_seconds - _RETRY_SUBMIT_TOLERANCE_SECONDS
    return is_retry


@beartype.beartype
def _trace_failed_steps(trace_text: str, /) -> tuple[str, ...]:
    """
    The names of the steps whose last attempt failed or was aborted in a Nextflow ``trace.txt``.

    Each step is settled by its last attempt, on the same rule the dashboard applies to the
    same file. A failed attempt that a later attempt retried does not fail the run. Empty when
    every step ended done, and also when the trace carries no readable rows.
    """
    lines = [line for line in trace_text.strip().split("\n") if line]
    if len(lines) < 2:
        return ()
    headers = lines[0].split("\t")

    rows: list[_TraceRow] = []
    for index, line in enumerate(lines[1:]):
        cells = dict(zip(headers, line.split("\t")))
        task_id = _parse_trace_integer(cells.get("task_id", ""))
        rows.append(
            _TraceRow(
                task_id=task_id if task_id is not None else index + 1,
                attempt=_parse_trace_integer(cells.get("attempt", "")),
                submit=_parse_trace_time(cells.get("submit", "")),
                duration_seconds=_parse_trace_duration_seconds(cells.get("duration", "")),
                name=cells.get("name", ""),
                status=cells.get("status", ""),
            )
        )

    ordered_indices = sorted(range(len(rows)), key=lambda index: rows[index].task_id)
    retry_indices: set[int] = set()
    retried_indices: set[int] = set()
    for failed_index in ordered_indices:
        if rows[failed_index].status != "FAILED":
            continue
        retry_index = next(
            (
                index
                for index in ordered_indices
                if index not in retry_indices and _is_retry_of(candidate=rows[index], failed=rows[failed_index])
            ),
            None,
        )
        if retry_index is not None:
            retry_indices.add(retry_index)
            retried_indices.add(failed_index)

    failed_steps = tuple(
        sorted(
            {
                row.name
                for index, row in enumerate(rows)
                if row.status in _TRACE_FAILED_STATUSES and index not in retried_indices
            }
        )
    )
    return failed_steps


@beartype.beartype
class _TraceFailureCache:
    """
    Per-call cache of the failed steps in each capsule's Nextflow ``logs/trace.txt``.

    A trace is a small blob addressed by its content ID, so it is keyed by that ID and each
    one is downloaded once.

    ``unreadable_paths`` lists the traces that are there but could not be read.
    """

    def __init__(self, metadata: AssetsJsonldMetadata, /) -> None:
        self.unreadable_paths: list[str] = []
        self._metadata = metadata
        self._cache: dict[str, tuple[str, ...]] = {}

    def _trace_content_id(self, capsule_path: str, /) -> str | None:
        asset_metadata = self._metadata.path_to_asset_metadata.get(f"{capsule_path}/logs/trace.txt")
        content_id = asset_metadata.content_id if asset_metadata is not None else None
        return content_id

    def prefetch(self, capsule_paths: Collection[str], /, *, max_workers: int = 16) -> None:
        """Warm the cache for many capsules at once, since each trace costs one HTTP request."""
        content_ids = {self._trace_content_id(capsule_path) for capsule_path in capsule_paths}
        missing = sorted(
            content_id for content_id in content_ids if content_id is not None and content_id not in self._cache
        )
        if not missing:
            return
        with concurrent.futures.ThreadPoolExecutor(max_workers=min(max_workers, len(missing))) as executor:
            for content_id, failed_steps in zip(missing, executor.map(self._load, missing)):
                self._cache[content_id] = failed_steps

    def get(self, capsule_path: str, /) -> tuple[str, ...]:
        """The failed steps of *capsule_path*'s trace. Empty when it has none, or no readable trace."""
        content_id = self._trace_content_id(capsule_path)
        if content_id is None:
            return ()
        if content_id not in self._cache:
            self._cache[content_id] = self._load(content_id)
        return self._cache[content_id]

    def _load(self, content_id: str, /) -> tuple[str, ...]:
        asset = self._metadata.content_id_to_asset.get(content_id)
        trace_text = _read_asset_text(asset) if asset is not None else None
        if asset is not None and trace_text is None:
            self.unreadable_paths.append(str(asset["path"]))
        failed_steps = _trace_failed_steps(trace_text) if trace_text is not None else ()
        return failed_steps


@beartype.beartype
def _read_claims(
    *, metadata: AssetsJsonldMetadata, capsule_paths: Collection[str], max_workers: int = 8
) -> dict[str, str]:
    """
    Read the claim ID (``{array job}_{task}``) of every capsule that carries a ``code/submitted_date-*`` marker.

    A capsule's newest marker is the one read, since its name sorts by the time it was made.
    A capsule whose marker is unreadable or holds anything other than a claim ID is left out.
    """
    marker_paths: dict[str, str] = {}
    for capsule_path in capsule_paths:
        prefix = f"{capsule_path}/code/submitted_date-"
        markers = [path for path in metadata.path_to_asset_metadata if path.startswith(prefix)]
        if markers:
            marker_paths[capsule_path] = max(markers)
    if not marker_paths:
        return {}

    def _load(marker_path: str) -> str | None:
        text = _read_text_asset_at_path(metadata=metadata, path=marker_path)
        claim = text.strip() if text is not None else None
        return claim if claim is not None and _CLAIM_ID_RE.fullmatch(claim) else None

    with concurrent.futures.ThreadPoolExecutor(max_workers=min(max_workers, len(marker_paths))) as executor:
        loaded = dict(zip(marker_paths, executor.map(_load, marker_paths.values())))
    claims = {capsule_path: claim for capsule_path, claim in loaded.items() if claim is not None}
    return claims


@beartype.beartype
def _extract_error_lines(text: str, /) -> list[str]:
    """Return non-empty log lines containing 'error' (case-insensitive)."""
    return [line.strip() for line in text.splitlines() if line.strip() and "error" in line.lower()]


@beartype.beartype
def _capsule_log_paths(asset_paths: Collection[str], /) -> dict[str, list[str]]:
    """Map each job capsule path to the sorted paths of the files directly in its ``logs/`` directory."""
    capsule_log_paths: collections.defaultdict[str, list[str]] = collections.defaultdict(list)
    for path in asset_paths:
        parts = pathlib.PurePosixPath(path).parts
        if len(parts) < 4 or parts[0] != "derivatives" or parts[-2] != "logs":
            continue
        if _JOB_ID_RE.fullmatch(parts[-3]) is None:
            continue
        capsule_log_paths[pathlib.PurePosixPath(*parts[:-2]).as_posix()].append(path)
    sorted_capsule_log_paths = {
        capsule_path: sorted(log_paths) for capsule_path, log_paths in sorted(capsule_log_paths.items())
    }
    return sorted_capsule_log_paths
