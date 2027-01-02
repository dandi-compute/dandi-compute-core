"""
PipelineQueue — typed container for ``jobs.tsv``.

``jobs.tsv`` is a tab-separated table where each row is one job
capsule. The asset paths of each capsule are kept apart in a sibling ``paths.tsv`` table,
one row per path, so that ``jobs.tsv`` stays narrow enough to render as a table. Each
table is accompanied by a BIDS-style JSON sidecar (``jobs.json`` and ``paths.json``)
describing its columns.
:class:`PipelineQueue` is the container over both, a list of
:class:`~._job_capsule.JobCapsule` objects (the typed row model, defined in
:mod:`._job_capsule`) with convenience helpers for filtering and round-trip I/O.

The container itself is pipeline agnostic. Everything that differs between pipelines
is reached through the hooks at the bottom of the class, which a pipeline specific
subclass overrides. See :class:`~._aind_ephys_pipeline_queue.AindEphysPipelineQueue`.
"""

from __future__ import annotations

import collections
import csv
import datetime
import importlib.metadata
import io
import json
import logging
import os
import pathlib
import random
import time
from collections.abc import Iterator
from dataclasses import dataclass
from typing import ClassVar

import beartype

from ._capsule_archive_error import CapsuleArchiveError
from ._capsule_params import read_capsule_params
from ._capsule_resources import read_capsule_resources
from ._dispatch import DispatchResult, _partition_by_params, dispatch_pipeline_jobs
from ._dispatch_config import DispatchConfig
from ._fetch_qualifying_lfp_content_ids import _fetch_qualifying_lfp_content_ids
from ._globals import _CONFIGS_REGISTRIES, _PARAMS_REGISTRIES
from ._job_capsule import (
    _JOBS_TSV_FIELD_NAMES,
    _PATHS_TSV_FIELD_NAMES,
    JobCapsule,
    JobStatus,
    _parse_timestamp,
    _path_field_name,
)
from ._job_coverage import _count_job_coverage, _group_content_ids_by_dandiset
from ._live_capsule import _LiveCapsule, _read_live_capsule
from ._queue_utils import (
    _capsule_log_paths,
    _CapsuleProvenanceCache,
    _collect_job_capsules,
    _drop_excluded_dandisets,
    _extract_error_lines,
    _finalize_job_capsule_records,
    _is_older_pipeline_version,
    _load_pipeline_config,
    _order_content_ids_for_uniform_dandiset_sampling,
    _read_claims,
    _read_process_wall_times,
    _read_text_asset_at_path,
    _sort_key,
    _TraceFailureCache,
    _UpstreamMetadataCache,
)
from ._tsv_sidecar import _tsv_sidecar_string
from .._base_directory import _DEFAULT_BASE_DIRECTORY
from ..aind_ephys_pipeline import UnmappedContentIDError
from ..dandiset import (
    DandiArchiveClient,
    UnsupportedAssetError,
    is_supported_path,
    move_job_capsule,
    write_dandiset_file,
)
from ..dandiset._globals import (
    _FAILED_RUNS_ARCHIVE_DANDISET_ID,
    _JOB_CAPSULES_DANDISET_ID,
)
from ..dandiset._job_id import _normalize_job_id
from ..dandiset._load_assets_jsonld_metadata import (
    AssetMetadata,
    AssetsJsonldMetadata,
    _build_asset_metadata,
    load_assets_jsonld_metadata,
)
from ..dandiset._load_content_id_to_usage_dandiset_path import _load_content_id_to_usage_dandiset_path
from ..lfp_pipeline import prepare_lfp_job

_log = logging.getLogger(__name__)

#: Dandiset whose assets back the pending/submission queries (the job capsules Dandiset).
_DANDISET_ID = _JOB_CAPSULES_DANDISET_ID

#: Default subpath (relative to a Dandiset root) that ``jobs.tsv`` is written to.
_JOBS_TSV_RELATIVE_PATH = "derivatives/jobs.tsv"

#: File name of the ``paths.tsv`` table, which always sits beside its ``jobs.tsv``.
_PATHS_TSV_FILE_NAME = "paths.tsv"


@beartype.beartype
@dataclass
class PipelineQueue:
    """
    Container for all entries in ``jobs.tsv``.

    Also the base class every pipeline specific queue derives from. The base class
    itself owns any pipeline no subclass claims, which is how the LFP pipeline is
    served, since it ships inside this package and needs no behaviour of its own.
    """

    #: Pipeline names, as they appear in the packaged pipeline configuration, that this
    #: class owns the creation behaviour of. Empty on the base class, which is the fallback.
    pipelines: ClassVar[tuple[str, ...]] = ()

    entries: list[JobCapsule]

    def __iter__(self) -> Iterator[JobCapsule]:
        return iter(self.entries)

    def __len__(self) -> int:
        return len(self.entries)

    def with_status(self, status: JobStatus, /) -> list[JobCapsule]:
        """Entries whose recorded :attr:`~._job_capsule.JobCapsule.status` is *status*."""
        return [entry for entry in self.entries if entry.status == status]

    @property
    def pending(self) -> list[JobCapsule]:
        """Entries with code prepared but not yet submitted."""
        return self.with_status("pending")

    @property
    def stalled(self) -> list[JobCapsule]:
        """Entries submitted to the scheduler with no logs or output yet."""
        return self.with_status("stalled")

    @property
    def successful(self) -> list[JobCapsule]:
        """Entries whose output directory is present."""
        return self.with_status("successful")

    @property
    def failed(self) -> list[JobCapsule]:
        """Entries whose run did not succeed and kept neither a postprocessed Zarr nor a spike sorting NWB file."""
        return self.with_status("failed")

    @property
    def partial_success(self) -> list[JobCapsule]:
        """Entries whose run did not succeed but kept a postprocessed Zarr or a spike sorting NWB file."""
        return self.with_status("partial_success")

    def entry_for(self, *, within_dandiset_path: str, config: str | None = None) -> JobCapsule:
        """
        Return the entry with the given ``within_dandiset_path`` (and ``config``).

        Parameters
        ----------
        within_dandiset_path : str
            The ``within_dandiset_path`` recorded on the target entry.
        config : str, optional
            Disambiguates scenarios that hold more than one job capsule for the
            same asset. Any config matches when omitted.

        Raises
        ------
        KeyError
            If no entry matches *within_dandiset_path* and *config*.
        """
        for entry in self.entries:
            if entry.job.within_dandiset_path == within_dandiset_path and config in (None, entry.job.config):
                return entry
        message = f"No entry with within_dandiset_path={within_dandiset_path!r} and config={config!r}"
        raise KeyError(message)

    def count_created_on(self, *, pipeline: str, date: datetime.date) -> int:
        """
        The number of *pipeline*'s job capsules created on *date*, a UTC calendar day.

        A capsule's ``created_at`` is when its ``code/submit.sh`` was uploaded. A capsule
        with no ``created_at`` is not counted.
        """
        created_count = sum(
            1
            for entry in self.entries
            if entry.job.pipeline == pipeline
            and (created_at := _parse_timestamp(entry.created_at)) is not None
            and created_at.astimezone(datetime.timezone.utc).date() == date
        )
        return created_count

    @classmethod
    def for_pipeline(cls, pipeline: str, /) -> type[PipelineQueue]:
        """
        The queue class owning the pipeline specific behaviour of *pipeline*.

        A subclass claims a pipeline by naming it in :attr:`pipelines`. Subclasses are
        discovered rather than registered, so a new pipeline queue only has to be imported
        by :mod:`dandi_compute_code.queue` to take effect.

        Parameters
        ----------
        pipeline : str
            The pipeline name as it appears in the packaged pipeline
            configuration.

        Returns
        -------
        type of PipelineQueue
            The claiming subclass, or :class:`PipelineQueue` when no subclass
            claims it.
        """
        for subclass in PipelineQueue.__subclasses__():
            if pipeline in subclass.pipelines:
                return subclass
        return PipelineQueue

    @staticmethod
    def pending_code_dirs() -> list[str]:
        """
        Identify job capsule ``code`` directories awaiting submission from DANDI assets metadata.

        Loads the DANDI ``assets.jsonld`` metadata and collects every job capsule
        directory that contains a ``code/submit.sh`` asset but no adjacent
        submitted-marker asset. An entry is considered submitted when a sibling
        ``submitted`` asset exists, or when a sibling asset whose name starts with
        ``submitted_date-`` exists.

        Returns
        -------
        list of str
            Sorted list of ``code`` directory paths (relative to the Dandiset
            root) that are pending submission. Empty when nothing is awaiting
            submission.
        """
        metadata = load_assets_jsonld_metadata()
        paths = set(metadata.path_to_asset_metadata.keys())

        pending_entries: list[str] = []
        for asset_path in sorted(paths):
            if asset_path.endswith("/code/submit.sh"):
                code_dir_path = asset_path[: -len("/submit.sh")]
                submitted_marker_prefix = f"{code_dir_path}/submitted_date-"
                has_submitted_marker = any(
                    path == f"{code_dir_path}/submitted" or path.startswith(submitted_marker_prefix) for path in paths
                )
                if not has_submitted_marker:
                    pending_entries.append(code_dir_path)

        return pending_entries

    @classmethod
    def has_pending_jobs(cls) -> bool:
        """
        Report whether any queued jobs are awaiting submission.

        Lightweight check intended to gate queue dispatch: it inspects the DANDI
        assets metadata for job capsule directories that contain a ``code/submit.sh``
        asset without an adjacent submitted marker. It does not submit anything
        and does not require SLURM access.
        """
        pending_entries = cls.pending_code_dirs()
        _log.info("Found %d pending queue entries", len(pending_entries))
        return len(pending_entries) > 0

    @staticmethod
    def load_pipeline_config() -> dict:
        """
        Read and validate the packaged pipeline configuration.

        Always reads the pipeline configuration packaged with this repo -- there is no local
        override.

        Raises
        ------
        FileNotFoundError
            If the packaged pipeline configuration file is missing.
        ValueError
            If the pipeline configuration fails LinkML validation.
        """
        return _load_pipeline_config()

    @staticmethod
    def resolve_params_key_to_id(*, pipeline: str, params_key: str) -> str:
        """
        Resolve a human-readable parameters key to its 7-character hash ID.

        The lookup is performed against the pipeline's registered params registry. For a
        pipeline without one, or if the key is not found, *params_key* is returned unchanged
        so callers that already store raw hash IDs continue to work.
        """
        entry = _PARAMS_REGISTRIES.get(pipeline, {}).get(params_key)
        params_id = entry["md5"][:7] if entry else params_key
        return params_id

    @classmethod
    def resolve_config_key_to_id(cls, *, pipeline: str, config_key: str) -> str:
        """
        Resolve a human-readable config key to its 7-character hash ID.

        Delegates to the queue class that owns *pipeline* (see :meth:`for_pipeline`).
        """
        queue_class = cls.for_pipeline(pipeline)
        config_id = queue_class._resolve_config_key_to_id(pipeline=pipeline, config_key=config_key)
        return config_id

    @classmethod
    def from_metadata(cls, metadata: AssetsJsonldMetadata, /) -> PipelineQueue:
        """
        Build a queue state from indexed DANDI assets metadata.

        Each entry represents one job capsule inferred from the
        ``derivatives/dandiset-*/.../pipeline-*/job-*`` path structure. Its ``content_id`` is
        the one recorded in the capsule's provenance, and ``asset_size_bytes`` is looked up by
        that content ID in the upstream source Dandiset's ``assets.jsonld``, so a renamed
        source still resolves. Content no longer in that draft is sized from its blob.

        A job capsule directory name carries only the job ID, so the pipeline version,
        codebase version, parameters and config of each capsule are read back from the
        provenance block in its ``dataset_description.json``.

        Parameters
        ----------
        metadata : AssetsJsonldMetadata
            Indexed assets metadata, as produced by :meth:`from_jsonld` or
            :meth:`from_dandi`.
        """
        collection = _collect_job_capsules(metadata)
        upstream_cache = _UpstreamMetadataCache()
        provenance_cache = _CapsuleProvenanceCache(metadata)
        trace_failure_cache = _TraceFailureCache(metadata)
        records = _finalize_job_capsule_records(
            collection=collection,
            upstream_cache=upstream_cache,
            provenance_cache=provenance_cache,
            trace_failure_cache=trace_failure_cache,
        )
        records.sort(key=_sort_key)
        return cls(entries=[JobCapsule.from_dict(record) for record in records])

    @classmethod
    def from_jsonld(cls, *, file_path: pathlib.Path) -> PipelineQueue:
        """
        Build a queue state from a local DANDI ``assets.jsonld`` file.

        The file should be a JSON file whose content is a list of asset dicts
        with ``path``, ``contentSize``, ``dateModified``, and ``contentUrl``
        fields (matching the ``assets.jsonld`` layout from DANDI).  The
        ``.jsonld`` file is preferred over its ``assets.yaml`` counterpart at
        the same S3 location because JSON parsing is many times faster than
        YAML for identical content.

        Parameters
        ----------
        file_path : pathlib.Path
            Path to a local assets JSON-LD file.

        Raises
        ------
        ValueError
            If the file content is not a JSON array.
        """
        raw = json.loads(file_path.read_text())
        if not isinstance(raw, list):
            raise ValueError(f"Expected a JSON array in {file_path}, got {type(raw).__name__}")
        content_id_to_asset: dict[str, dict] = {}
        path_to_asset_metadata: dict[str, AssetMetadata] = {}
        for asset in raw:
            if not isinstance(asset, dict):
                continue
            try:
                content_id, metadata = _build_asset_metadata(asset)
            except ValueError as exception:
                _log.debug("Skipping malformed asset in %s: %s", file_path, exception)
                continue
            content_id_to_asset[content_id] = asset
            path_to_asset_metadata[metadata.path] = metadata
        return cls.from_metadata(
            AssetsJsonldMetadata(
                content_id_to_asset=content_id_to_asset,
                path_to_asset_metadata=path_to_asset_metadata,
            )
        )

    @classmethod
    def from_dandi(cls, *, dandiset_id: str = _JOB_CAPSULES_DANDISET_ID) -> PipelineQueue:
        """
        Build a queue state from a Dandiset's remote ``assets.jsonld`` metadata.

        Fetches ``assets.jsonld`` for *dandiset_id* from the DANDI S3 bucket
        over the network.

        Parameters
        ----------
        dandiset_id : str, optional
            The Dandiset whose ``assets.jsonld`` is read. Defaults to the job
            capsules Dandiset (``001697``).
        """
        return cls.from_metadata(load_assets_jsonld_metadata(dandiset_id=dandiset_id))

    def to_tsv_string(self) -> str:
        """Serialise all entries to a tab-separated ``jobs.tsv`` table (including header)."""
        buffer = io.StringIO()
        writer = csv.DictWriter(buffer, fieldnames=_JOBS_TSV_FIELD_NAMES, delimiter="\t", lineterminator="\n")
        writer.writeheader()
        for entry in self.entries:
            writer.writerow(entry.to_tsv_row())
        return buffer.getvalue()

    def to_paths_tsv_string(self) -> str:
        """Serialise the asset paths of all entries to a tab-separated ``paths.tsv`` table (including header)."""
        buffer = io.StringIO()
        writer = csv.DictWriter(buffer, fieldnames=_PATHS_TSV_FIELD_NAMES, delimiter="\t", lineterminator="\n")
        writer.writeheader()
        for entry in self.entries:
            writer.writerows(entry.to_paths_tsv_rows())
        return buffer.getvalue()

    @staticmethod
    def to_tsv_sidecar_string() -> str:
        """Serialise the BIDS-style ``jobs.json`` sidecar describing each ``jobs.tsv`` column."""
        return _tsv_sidecar_string(class_name="JobCapsule", field_names=_JOBS_TSV_FIELD_NAMES)

    @staticmethod
    def to_paths_tsv_sidecar_string() -> str:
        """Serialise the BIDS-style ``paths.json`` sidecar describing each ``paths.tsv`` column."""
        return _tsv_sidecar_string(class_name="PathEntry", field_names=_PATHS_TSV_FIELD_NAMES)

    def _tables_by_relative_path(self, jobs_relative_path: pathlib.PurePath, /) -> dict[pathlib.PurePath, str]:
        """The content of ``jobs.tsv``, ``paths.tsv`` and their JSON sidecars, keyed by where each is written."""
        paths_relative_path = jobs_relative_path.with_name(_PATHS_TSV_FILE_NAME)
        tables = {
            jobs_relative_path: self.to_tsv_string(),
            jobs_relative_path.with_suffix(".json"): self.to_tsv_sidecar_string(),
            paths_relative_path: self.to_paths_tsv_string(),
            paths_relative_path.with_suffix(".json"): self.to_paths_tsv_sidecar_string(),
        }
        return tables

    def to_tsv(self, file_path: pathlib.Path, /) -> None:
        """
        Write all entries to *file_path* as a tab-separated ``jobs.tsv`` table.

        The asset paths of the entries are written to a ``paths.tsv`` table beside it, and
        each table is accompanied by its JSON sidecar (``jobs.json`` and ``paths.json``).

        Parameters
        ----------
        file_path : pathlib.Path
            Destination path. The file, and the ``paths.tsv`` and sidecars beside
            it, are overwritten if they already exist.
        """
        for table_file_path, content in self._tables_by_relative_path(file_path).items():
            table_file_path.write_text(content)

    @classmethod
    def write_dandiset_jobs_table(
        cls,
        *,
        dandiset_id: str = _JOB_CAPSULES_DANDISET_ID,
        relative_path: str = _JOBS_TSV_RELATIVE_PATH,
        base_directory: pathlib.Path = _DEFAULT_BASE_DIRECTORY,
        test: bool = False,
    ) -> list[str]:
        """
        Write this Dandiset's queue state as a ``jobs.tsv`` table within itself.

        Builds the state from *dandiset_id*'s remote ``assets.jsonld`` metadata (see
        :meth:`from_dandi`) and uploads it as a tab-separated table to *relative_path* within
        *dandiset_id* (default ``derivatives/jobs.tsv``) via
        :func:`~dandi_compute_code.dandiset.write_dandiset_file`. The asset paths of the
        entries are uploaded the same way to a ``paths.tsv`` beside it, and each table is
        accompanied by its JSON sidecar (``jobs.json`` and ``paths.json``).

        Unlike :meth:`from_dandi`, this also reads each capsule's Nextflow ``logs/timeline.html``
        to fill in :attr:`~._job_capsule.JobCapsule.process_wall_time_seconds`. The reports are
        only downloaded here, since the table is the one place the column is recorded.

        It also reads the ``code/submitted_date-*`` marker of each stalled capsule to fill in
        :attr:`~._job_capsule.JobCapsule.claim`, the array task that claimed it. That lets a
        reader check whether the task is still in the SLURM queue without reading every marker.

        Intended to be called once for the job capsules ("source") Dandiset and once for the
        failed runs archive ("archived") Dandiset. There is no local queue directory or local
        state file involved -- the state is always rebuilt fresh from *dandiset_id*'s remote
        ``assets.jsonld`` and rewritten directly.

        A table whose content is the same as the one already in the Dandiset is not uploaded
        again, so a refresh that finds nothing changed costs only the reads.

        Parameters
        ----------
        dandiset_id : str, optional
            The Dandiset whose ``assets.jsonld`` portrays the state, and which
            the table is written into. Defaults to the job capsules Dandiset.
        relative_path : str, optional
            Path (relative to the Dandiset root) the ``jobs.tsv`` table is
            written to. The ``paths.tsv`` table and both JSON sidecars are
            written beside it.
        base_directory : pathlib.Path, optional
            The structured base directory. The temporary working tree used to upload the table is
            created in its ``processing/`` directory.
        test : bool, optional
            When ``True``, leave the temporary working tree on disk after a
            successful upload for debugging.

        Returns
        -------
        list[str]
            The paths, relative to the Dandiset root, of the tables that were uploaded. Empty
            when every table was already up to date.

        Raises
        ------
        RuntimeError
            If ``DANDI_API_KEY`` is unset or blank, or if the upload fails.
        """
        metadata = load_assets_jsonld_metadata(dandiset_id=dandiset_id)
        state = cls.from_metadata(metadata)
        asset_paths = set(metadata.path_to_asset_metadata)
        capsule_paths = [entry.resolve_capsule_path(asset_paths) for entry in state]
        process_wall_times = _read_process_wall_times(metadata=metadata, capsule_paths=capsule_paths)
        for entry, capsule_path in zip(state, capsule_paths):
            entry.process_wall_time_seconds = process_wall_times.get(capsule_path)
        stalled_capsule_paths = {
            capsule_path: entry for entry, capsule_path in zip(state, capsule_paths) if entry.status == "stalled"
        }
        claims = _read_claims(metadata=metadata, capsule_paths=stalled_capsule_paths)
        for capsule_path, entry in stalled_capsule_paths.items():
            entry.claim = claims.get(capsule_path)

        uploaded_relative_paths = []
        for table_relative_path, content in state._tables_by_relative_path(
            pathlib.PurePosixPath(relative_path)
        ).items():
            current_content = _read_text_asset_at_path(metadata=metadata, path=str(table_relative_path))
            if current_content == content:
                _log.info("%s in Dandiset %s is unchanged; not uploading it", table_relative_path, dandiset_id)
                continue
            write_dandiset_file(
                dandiset_id=dandiset_id,
                relative_path=str(table_relative_path),
                content=content,
                base_directory=base_directory,
                test=test,
            )
            uploaded_relative_paths.append(str(table_relative_path))
        return uploaded_relative_paths

    def clean_unsubmitted_capsules(
        self, *, dandiset_id: str = _JOB_CAPSULES_DANDISET_ID, client: DandiArchiveClient | None = None
    ) -> list[str]:
        """
        Delete every queued (unsubmitted) job capsule from a Dandiset on the archive.

        A capsule is *queued* when its entry's status is ``"pending"`` and the live archive
        still shows no submitted marker, logs or outputs for it. Each capsule is read from the
        live API right before it is deleted, since the queue is built from ``assets.jsonld``,
        which can lag the archive by hours. One that was claimed since is logged and left alone.
        Exactly the assets that were read are deleted, by asset ID.

        An entry whose status is ``"unknown"`` goes through the same check. That is what a queued
        capsule becomes when an earlier deletion failed after removing its ``code/`` directory.

        Parameters
        ----------
        dandiset_id : str, optional
            The Dandiset the capsules are deleted from. Defaults to the job
            capsules Dandiset.
        client : DandiArchiveClient, optional
            The API client. Defaults to one for the DANDI Archive authenticated with ``DANDI_API_KEY``.

        Returns
        -------
        list of str
            Capsule paths (relative to the Dandiset root) that were deleted.

        Raises
        ------
        RuntimeError
            If *client* is not given and ``DANDI_API_KEY`` is not set or is blank. Also if the
            archive did not delete every asset of a capsule. Capsules deleted before the failure
            stay deleted.
        requests.RequestException
            If a capsule could not be read from the live API. Capsules deleted before the failure
            stay deleted.
        """
        if client is None and not os.environ.get("DANDI_API_KEY", "").strip():
            message = "`DANDI_API_KEY` environment variable is not set or is blank."
            raise RuntimeError(message)

        client = client if client is not None else DandiArchiveClient()

        removed: list[str] = []
        for entry in self.with_status("pending") + self.with_status("unknown"):
            live_capsule = _read_live_capsule(entry=entry, dandiset_id=dandiset_id, client=client)
            if not live_capsule.asset_ids:
                continue
            if not live_capsule.is_pending:
                _log.info("Keeping %s, which is no longer pending on the archive", live_capsule.capsule_path)
                continue
            live_capsule.delete(client)
            removed.append(live_capsule.capsule_path)

        return removed

    def delete_capsules(
        self,
        *,
        job_ids: list[str] | None = None,
        version: str | None = None,
        pipeline: str | None = None,
        dandiset_id: str = _FAILED_RUNS_ARCHIVE_DANDISET_ID,
        allow_any_status: bool = False,
        dry_run: bool = False,
        client: DandiArchiveClient | None = None,
    ) -> dict[str, JobCapsule]:
        """
        Delete the named job capsules, or every capsule of one pipeline's version, from a Dandiset on the archive.

        Give either *job_ids* alone, or *version* together with *pipeline*. A version must be
        paired with its pipeline so that one version number cannot clobber the capsules of
        every pipeline that happens to share it.

        Capsules named by *job_ids* must be ``pending``, meaning they were never claimed and hold no
        logs or outputs. If any of them has another status, nothing is deleted. The live archive must
        agree, since the queue is built from ``assets.jsonld``, which can lag it by hours. Pass
        *allow_any_status* to delete them anyway. A job ID the Dandiset does not hold is skipped, so
        a list can be given again after a partial failure. A capsule that was left half deleted may
        by then have the status ``unknown``, and need *allow_any_status*.

        An entry matches *version* when its recorded version is *version*, with or without a
        leading ``v``. A *version* without build metadata also matches its builds, so ``v1.4.0``
        selects ``v1.4.0+b268fd2`` as well.

        Every selected capsule is read from the live API before any is deleted. Exactly the assets
        that were read are then deleted, by asset ID. Capsules with no assets left on the archive
        are skipped.

        Parameters
        ----------
        job_ids : list of str, optional
            The ``job-{YYMMDD}{hash}`` IDs of the capsules to delete, as recorded in ``jobs.tsv``.
            The ``job-`` prefix may be left off.
        version : str, optional
            The pipeline version whose capsules are deleted, as recorded in ``jobs.tsv``.
            Requires *pipeline*.
        pipeline : str, optional
            The pipeline whose capsules of *version* are deleted, such as ``"lfp"`` or
            ``"aind+ephys"``. Requires *version*.
        dandiset_id : str, optional
            The Dandiset the capsules are deleted from. Defaults to the failed runs
            archive Dandiset (``001873``).
        allow_any_status : bool, optional
            When ``True``, capsules named by *job_ids* are deleted whatever their status. Has no
            effect with *version*, which always selects every status.
        dry_run : bool, optional
            When ``True``, return the capsules that would be deleted without deleting them.
        client : DandiArchiveClient, optional
            The API client. Defaults to one for the DANDI Archive authenticated with ``DANDI_API_KEY``.

        Returns
        -------
        dict of str to JobCapsule
            Each deleted capsule's path (relative to the Dandiset root) mapped to its entry, in
            queue order. When *dry_run* is ``True``, the capsules that would be deleted instead.

        Raises
        ------
        ValueError
            If neither or both of *job_ids* and *version* are given, if *version* is given
            without *pipeline* or *pipeline* without *version*, or if any of them is blank. Also if
            a capsule named by *job_ids* is not pending, in the queue or on the live archive, and
            *allow_any_status* is ``False``.
        RuntimeError
            If ``DANDI_API_KEY`` is not set or is blank, *client* is not given and *dry_run* is
            ``False``. Also if the archive did not delete every asset of a capsule. Capsules
            deleted before the failure stay deleted.
        requests.RequestException
            If a capsule could not be read from the live API. Nothing is deleted then.
        """
        if (job_ids is None) == (version is None):
            message = "Give either `job_ids`, or `version` together with `pipeline`."
            raise ValueError(message)
        if job_ids is not None and pipeline is not None:
            message = "`pipeline` only narrows `version`, not `job_ids`."
            raise ValueError(message)
        if version is not None and pipeline is None:
            message = "`version` must be paired with `pipeline`, so it cannot clobber every pipeline sharing it."
            raise ValueError(message)
        if job_ids is not None and (not job_ids or any(not job_id.strip() for job_id in job_ids)):
            message = "`job_ids` must not be blank."
            raise ValueError(message)
        release = None if version is None else version.strip().removeprefix("v")
        if release is not None and not release:
            message = "`version` must not be blank."
            raise ValueError(message)
        if pipeline is not None and not pipeline.strip():
            message = "`pipeline` must not be blank."
            raise ValueError(message)
        if client is None and not dry_run and not os.environ.get("DANDI_API_KEY", "").strip():
            message = "`DANDI_API_KEY` environment variable is not set or is blank."
            raise RuntimeError(message)

        requested_job_ids = None if job_ids is None else set(map(_normalize_job_id, job_ids))
        entries = []
        for entry in self.entries:
            if requested_job_ids is not None:
                matches = entry.job.job_id in requested_job_ids
            else:
                recorded = entry.job.version.removeprefix("v")
                matches_version = recorded == release or recorded.partition("+")[0] == release
                matches = matches_version and entry.job.pipeline == pipeline.strip()
            if matches:
                entries.append(entry)
        if requested_job_ids is not None and not allow_any_status:
            refused = [f"{entry.job.job_id} ({entry.status})" for entry in entries if entry.status != "pending"]
            if refused:
                message = f"Nothing was deleted, because these job capsules are not pending: {', '.join(refused)}."
                raise ValueError(message)
        client = client if client is not None else DandiArchiveClient()

        live_capsules: dict[str, _LiveCapsule] = {}
        for entry in entries:
            live_capsule = _read_live_capsule(entry=entry, dandiset_id=dandiset_id, client=client)
            if live_capsule.asset_ids:
                live_capsules[live_capsule.capsule_path] = live_capsule
        if requested_job_ids is not None and not allow_any_status:
            claimed = [
                f"{live_capsule.entry.job.job_id} ({live_capsule.status})"
                for live_capsule in live_capsules.values()
                if not live_capsule.is_pending
            ]
            if claimed:
                message = (
                    "Nothing was deleted, because these job capsules are not pending on the live archive any more: "
                    f"{', '.join(claimed)}."
                )
                raise ValueError(message)
        if not dry_run:
            for live_capsule in live_capsules.values():
                live_capsule.delete(client)

        deleted = {capsule_path: live_capsule.entry for capsule_path, live_capsule in live_capsules.items()}
        return deleted

    def archive_capsules(
        self,
        *,
        job_ids: list[str],
        dandiset_id: str = _JOB_CAPSULES_DANDISET_ID,
        archive_dandiset_id: str = _FAILED_RUNS_ARCHIVE_DANDISET_ID,
        base_directory: pathlib.Path = _DEFAULT_BASE_DIRECTORY,
        test: bool = False,
    ) -> list[str]:
        """
        Move every entry named by *job_ids* into the failed runs archive.

        Every one of *job_ids* must be in the queue, so a mistyped ID stops the call before
        anything is moved. For each selected entry, resolves its capsule path
        against *dandiset_id*'s remote ``assets.jsonld`` (see
        :meth:`JobCapsule.resolve_capsule_path`) and moves the
        corresponding capsule from *dandiset_id* to *archive_dandiset_id* via
        :func:`~dandi_compute_code.dandiset.move_job_capsule`. Both Dandisets are
        addressed purely by ID -- everything is resolved and moved ephemerally over
        the network, with no local Dandiset clone required.

        Parameters
        ----------
        job_ids : list of str
            Archive the entries with these ``job-{YYMMDD}{hash}`` IDs, in the order given. The
            ``job-`` prefix may be left off.
        dandiset_id : str, optional
            Dandiset entries are archived *from*. Defaults to the job capsules
            Dandiset.
        archive_dandiset_id : str, optional
            Dandiset entries are archived *to*. Defaults to the failed runs
            archive Dandiset.
        base_directory : pathlib.Path, optional
            The structured base directory. The temporary working tree used by each move is
            created in its ``processing/`` directory.
        test : bool, optional
            When ``True``, leave each temporary working tree on disk after a
            successful move for debugging.

        Returns
        -------
        list of str
            Capsule paths (relative to the Dandiset root) that were archived, in
            the order they were processed.

        Raises
        ------
        ValueError
            If *job_ids* is empty or holds a blank ID, or if any of *job_ids* is not in the queue.
        RuntimeError
            If ``DANDI_API_KEY`` is unset or blank.
        CapsuleArchiveError
            If any individual capsule could not be moved (see :func:`move_job_capsule`). A
            failure is logged and the remaining capsules are still tried. The error is raised
            once all of them have been, and lists what was archived and what failed. The source
            of a failed move is never deleted, and calling this again completes it.
        """
        requested_job_ids = list(dict.fromkeys(map(_normalize_job_id, job_ids)))
        if not requested_job_ids or "" in requested_job_ids:
            message = "`job_ids` must name at least one job, and none of them blank."
            raise ValueError(message)
        if not os.environ.get("DANDI_API_KEY", "").strip():
            message = "`DANDI_API_KEY` environment variable is not set or is blank."
            raise RuntimeError(message)

        entries_by_job_id: dict[str, list[JobCapsule]] = collections.defaultdict(list)
        for entry in self.entries:
            entries_by_job_id[entry.job.job_id].append(entry)
        unknown_job_ids = [job_id for job_id in requested_job_ids if job_id not in entries_by_job_id]
        if unknown_job_ids:
            message = f"No job capsule in the queue has the job ID(s): {', '.join(unknown_job_ids)}."
            raise ValueError(message)
        entries = [entry for job_id in requested_job_ids for entry in entries_by_job_id[job_id]]
        archived: list[str] = []
        if not entries:
            return archived

        failures: dict[str, str] = {}
        asset_paths = set(load_assets_jsonld_metadata(dandiset_id=dandiset_id).path_to_asset_metadata)
        for entry in entries:
            capsule_path = entry.job.job_id
            try:
                capsule_path = entry.resolve_capsule_path(asset_paths)
                move_job_capsule(
                    capsule_path=capsule_path,
                    source_dandiset_id=dandiset_id,
                    target_dandiset_id=archive_dandiset_id,
                    base_directory=base_directory,
                    test=test,
                )
            except Exception as exception:
                _log.exception("Could not archive capsule %s; continuing with the rest", capsule_path)
                failures[capsule_path] = str(exception)
                continue
            archived.append(capsule_path)

        if failures:
            raise CapsuleArchiveError(archived=archived, failures=failures)
        return archived

    @classmethod
    def dispatch_jobs(
        cls,
        *,
        base_directory: pathlib.Path = _DEFAULT_BASE_DIRECTORY,
        only_pipeline: str | None = None,
        max_concurrent: int | None = None,
        jitter_seconds: float = 30.0,
        dandiset_id: str = _DANDISET_ID,
        test: bool = False,
    ) -> dict[str, DispatchResult]:
        """
        Hand every pending job capsule to its SLURM array dispatcher.

        Each configured pipeline is run on the cluster by one array job, which is the only
        thing that triggers actual capsule runs. How many of its tasks run at once is the
        pipeline's ``dispatch.max_concurrent`` setting in the packaged pipeline configuration,
        applied by SLURM itself as the array's throttle. A parameter set named in the
        pipeline's ``params_dispatch`` block has an array job of its own under its own
        limits, so a CPU spike sorter can run many capsules at once while the GPU sorters
        stay at theirs. A dispatcher that is still working through its array is skipped, so
        repeated invocations from a crontab never stack a second array on top of a live one.

        The queue state is always fetched fresh. Pending capsules are read live from the DANDI
        assets metadata (see :meth:`pending_code_dirs`), so there is no local queue directory.

        Parameters
        ----------
        base_directory : pathlib.Path, optional
            The structured base directory. The per-pipeline dispatch directories
            are created in its ``processing/`` directory, along with the central
            ``derivatives/logs/`` directory that keeps each dispatcher's
            manifests, scripts and output. Both have to stay
            readable from the compute nodes for as long as an array lives.
        only_pipeline : str, optional
            Dispatch only this pipeline instead of every configured one.
        max_concurrent : int, optional
            Overrides the configured concurrency limit of every dispatcher of
            every dispatched pipeline.
        jitter_seconds : float, optional
            Maximum random delay (seconds) before processing. ``0`` disables it.
            Spreads concurrent invocations out so they do not read the cluster
            state at once.
        dandiset_id : str, optional
            The Dandiset capsules are downloaded from and uploaded back to.
        test : bool, optional
            If ``True``, array tasks leave their working trees on disk for
            debugging.

        Returns
        -------
        dict of str to DispatchResult
            The dispatch outcome per dispatcher, keyed by pipeline name, or by
            ``pipeline/params`` for a dispatcher dedicated to one parameter set.

        Raises
        ------
        ValueError
            If *jitter_seconds* is negative, if *max_concurrent* is less than 1,
            or if *only_pipeline* is not configured.
        """
        if jitter_seconds < 0:
            message = "jitter_seconds must be non-negative"
            raise ValueError(message)
        if max_concurrent is not None and max_concurrent < 1:
            message = "max_concurrent must be at least 1"
            raise ValueError(message)

        pipeline_config = _load_pipeline_config()
        pipelines = pipeline_config.get("pipelines", {})
        if only_pipeline is not None and only_pipeline not in pipelines:
            configured = list(pipelines.keys())
            message = f"Pipeline '{only_pipeline}' is not configured. Configured pipelines are: {configured}."
            raise ValueError(message)

        if jitter_seconds > 0:
            delay = random.uniform(0, jitter_seconds)
            _log.info("Sleeping %.2f seconds (jitter) before dispatching jobs", delay)
            time.sleep(delay)

        code_dir_paths = cls.pending_code_dirs()
        _log.info("Found %d pending queue entries", len(code_dir_paths))
        capsule_resources = read_capsule_resources(code_dir_paths)

        results: dict[str, DispatchResult] = {}
        for pipeline_name in pipelines:
            if only_pipeline is not None and pipeline_name != only_pipeline:
                continue
            dispatch_configs = DispatchConfig.all_from_pipeline_config(
                pipeline=pipeline_name,
                pipeline_config=pipeline_config,
                max_concurrent=max_concurrent,
            )
            code_dir_paths_by_params_key = cls._partition_pending_by_dispatcher(
                pipeline=pipeline_name,
                code_dir_paths=code_dir_paths,
                dispatch_configs=dispatch_configs,
            )
            for dispatch_config in dispatch_configs:
                results[dispatch_config.label] = dispatch_pipeline_jobs(
                    pipeline=pipeline_name,
                    code_dir_paths=code_dir_paths_by_params_key[dispatch_config.params_key],
                    base_directory=base_directory,
                    dispatch_config=dispatch_config,
                    dandiset_id=dandiset_id,
                    capsule_resources=capsule_resources,
                    test=test,
                )
        return results

    @classmethod
    def _partition_pending_by_dispatcher(
        cls,
        *,
        pipeline: str,
        code_dir_paths: list[str],
        dispatch_configs: list[DispatchConfig],
    ) -> dict[str | None, list[str]]:
        """
        Hand *pipeline*'s pending capsules out to its dispatchers, keyed by their ``params_key``.

        A pipeline with a single dispatcher gets every capsule under ``None`` without any
        capsule being read. Otherwise each capsule's parameters ID is read back from its
        provenance and matched against the IDs the dedicated parameter sets resolve to, so a
        capsule is matched by the file it was formed with rather than by the key's name.
        """
        pipeline_code_dir_paths = [
            code_dir_path for code_dir_path in code_dir_paths if f"/pipeline-{pipeline}/" in code_dir_path
        ]
        dedicated_params_keys = [config.params_key for config in dispatch_configs if config.params_key is not None]
        if not dedicated_params_keys:
            return {None: pipeline_code_dir_paths}

        params_ids_by_key = {
            params_key: cls.resolve_params_key_to_id(pipeline=pipeline, params_key=params_key)
            for params_key in dedicated_params_keys
        }
        partition = _partition_by_params(
            code_dir_paths=pipeline_code_dir_paths,
            capsule_params=read_capsule_params(pipeline_code_dir_paths),
            params_ids_by_key=params_ids_by_key,
        )
        return partition

    def existing_capsule_keys(self) -> set[tuple[str, str, str, str]]:
        """
        Keys of the job capsules that already exist, as
        ``(pipeline, params, config, content_id)`` tuples.

        Used to skip forming a capsule for an asset that already has one, whatever point of
        the lifecycle it has reached. The pipeline and codebase versions are deliberately
        left out: a capsule already covers its asset for a parameters and config combination
        whichever version formed it.
        """
        return {
            (entry.job.pipeline, entry.job.params, entry.job.config, entry.content_id)
            for entry in self.entries
            if entry.content_id
        }

    def retryable_job_ids(
        self,
        *,
        only_pipeline: str | None = None,
        config_key: str = "default",
        max_age_days: int = 30,
        base_directory: pathlib.Path = _DEFAULT_BASE_DIRECTORY,
    ) -> list[str]:
        """
        Job IDs of the failed capsules that a newer pipeline version could get through.

        A failed capsule keeps its asset from being given another one, whatever version it ran
        (see :meth:`existing_capsule_keys`). One is listed here when all of these hold:

        - Its status is ``"failed"``.
        - It was created in the last *max_age_days* days.
        - It ran an older version than new capsules would run now.
        - It uses the parameters and config that new capsules are formed with. Any other capsule
          does not stand in the way of a new one.
        - Every other capsule of the same asset, parameters and config is listed too. One that is
          not would still keep the asset from being given a new one.

        A new capsule runs the latest version, so a job that fails again is listed again only
        after the next one.

        Nothing is archived or formed. Archiving the listed capsules returns their assets to those
        :meth:`create_job_capsules` picks from, in its usual order and under its daily cap.

        Parameters
        ----------
        only_pipeline : str, optional
            List only this pipeline's capsules instead of every pipeline's in the configuration.
            Raises if the name is not configured.
        config_key : str, optional
            Key for the registered job configuration new capsules are formed with.
        max_age_days : int, optional
            Leave out capsules created longer ago than this.
        base_directory : pathlib.Path, optional
            The structured base directory, holding the checkout of the pipeline repository for
            pipelines that live in one.

        Returns
        -------
        list[str]
            The job IDs, oldest capsule first.
        """
        params_keys_by_pipeline = self._params_keys_to_create(
            pipelines=_load_pipeline_config().get("pipelines", {}), only_pipeline=only_pipeline, only_params_key=None
        )
        oldest_created_at = datetime.datetime.now(datetime.timezone.utc) - datetime.timedelta(days=max_age_days)
        created_at_by_job_id = {}
        for pipeline_name, params_keys in params_keys_by_pipeline.items():
            latest_version = self.resolve_latest_pipeline_version(pipeline=pipeline_name, base_directory=base_directory)
            config_id = self.resolve_config_key_to_id(pipeline=pipeline_name, config_key=config_key)
            params_ids = {
                self.resolve_params_key_to_id(pipeline=pipeline_name, params_key=params_key)
                for params_key in params_keys
            }
            entries_by_key = collections.defaultdict(list)
            for entry in self.entries:
                job = entry.job
                if job.pipeline == pipeline_name and job.params in params_ids and job.config == config_id:
                    entries_by_key[(job.params, entry.content_id)].append(entry)
            for (_, content_id), entries in entries_by_key.items():
                # Archiving frees the asset only when it leaves no other capsule behind.
                if content_id and all(
                    entry.status == "failed"
                    and (created_at := _parse_timestamp(entry.created_at)) is not None
                    and created_at >= oldest_created_at
                    and _is_older_pipeline_version(entry.job.version, than=latest_version)
                    for entry in entries
                ):
                    created_at_by_job_id.update(
                        {entry.job.job_id: _parse_timestamp(entry.created_at) for entry in entries}
                    )
        job_ids = sorted(created_at_by_job_id, key=lambda job_id: (created_at_by_job_id[job_id], job_id))
        return job_ids

    @classmethod
    def resolve_latest_pipeline_version(
        cls, *, pipeline: str, base_directory: pathlib.Path = _DEFAULT_BASE_DIRECTORY
    ) -> str:
        """
        The latest version of *pipeline* available on this machine.

        New job capsules always run the latest locally available pipeline version, so there is
        no version priority list to maintain. What "locally available" means depends on the
        pipeline, so the answer comes from the queue class that owns *pipeline* (see
        :meth:`for_pipeline`).

        Parameters
        ----------
        pipeline : str
            The pipeline name as it appears in the packaged pipeline
            configuration.
        base_directory : pathlib.Path, optional
            The structured base directory, holding the checkout of the pipeline
            repository for pipelines that live in one.

        Returns
        -------
        str
            The version string to form new job capsules against.
        """
        queue_class = cls.for_pipeline(pipeline)
        latest_version = queue_class._resolve_latest_pipeline_version(base_directory=base_directory)
        return latest_version

    @classmethod
    def _unordered_qualifying_content_ids(cls, pipeline: str, /) -> list[str]:
        """
        Content IDs qualifying for *pipeline*, in no particular order.

        Assets used in a Dandiset the pipeline's ``excluded_dandisets`` lists are left out.
        """
        queue_class = cls.for_pipeline(pipeline)
        pipeline_data = _load_pipeline_config().get("pipelines", {}).get(pipeline, {})
        content_ids = _drop_excluded_dandisets(
            content_ids=queue_class._fetch_qualifying_content_ids(),
            excluded_dandiset_ids=pipeline_data.get("excluded_dandisets", {}).keys(),
        )
        return content_ids

    @classmethod
    def _qualifying_content_ids(cls, pipeline: str, /) -> list[str]:
        """The :meth:`_unordered_qualifying_content_ids`, ordered so a limit samples Dandisets uniformly."""
        content_ids = cls._unordered_qualifying_content_ids(pipeline)
        ordered_content_ids = _order_content_ids_for_uniform_dandiset_sampling(content_ids=content_ids)
        return ordered_content_ids

    @staticmethod
    def _params_keys_to_create(
        *,
        pipelines: dict,
        only_pipeline: str | None,
        only_params_key: str | None,
    ) -> dict[str, list[str]]:
        """
        The parameter sets creation forms capsules for, per selected pipeline.

        Raises
        ------
        ValueError
            If *only_pipeline* is not configured, or if *only_params_key* is not
            among the parameter sets of any selected pipeline.
        """
        if only_pipeline is not None and only_pipeline not in pipelines:
            configured = list(pipelines.keys())
            message = f"Pipeline '{only_pipeline}' is not configured. Configured pipelines are: {configured}."
            raise ValueError(message)

        params_keys_by_pipeline = {
            pipeline_name: [
                params_key
                for params_key in pipeline_data.get("params", [])
                if only_params_key is None or params_key == only_params_key
            ]
            for pipeline_name, pipeline_data in pipelines.items()
            if only_pipeline is None or pipeline_name == only_pipeline
        }
        if only_params_key is not None and not any(params_keys_by_pipeline.values()):
            configured = sorted(
                {
                    params_key
                    for pipeline_name in params_keys_by_pipeline
                    for params_key in pipelines[pipeline_name].get("params", [])
                }
            )
            message = (
                f"Parameter set '{only_params_key}' is not configured for "
                f"{'pipeline ' + repr(only_pipeline) if only_pipeline is not None else 'any pipeline'}. "
                f"Configured parameter sets are: {configured}."
            )
            raise ValueError(message)
        return params_keys_by_pipeline

    @staticmethod
    def _daily_creation_allowances(
        *,
        pipelines: dict,
        pipeline_names: list[str],
        state: PipelineQueue,
        max_new_capsules_per_day: int | None,
    ) -> dict[str, int | None]:
        """
        How many more capsules each pipeline may form today, or ``None`` where it has no daily cap.

        The cap is the pipeline's ``max_new_capsules_per_day`` unless *max_new_capsules_per_day*
        overrides it. Capsules already in *state* with a ``created_at`` on the current UTC day
        count against it, so several runs on one day share the one cap.
        """
        today = datetime.datetime.now(tz=datetime.timezone.utc).date()
        allowances: dict[str, int | None] = {}
        for pipeline_name in pipeline_names:
            daily_cap = (
                max_new_capsules_per_day
                if max_new_capsules_per_day is not None
                else pipelines[pipeline_name].get("max_new_capsules_per_day")
            )
            if daily_cap is None:
                allowances[pipeline_name] = None
                continue

            created_today = state.count_created_on(pipeline=pipeline_name, date=today)
            allowance = max(0, daily_cap - created_today)
            _log.info(
                f"{pipeline_name}: {created_today} job capsules already created on {today.isoformat()} (UTC), "
                f"{allowance} more allowed by its daily cap of {daily_cap}."
            )
            allowances[pipeline_name] = allowance
        return allowances

    @classmethod
    def creatable_job_labels(
        cls,
        *,
        only_pipeline: str | None = None,
        only_params_key: str | None = None,
        config_key: str = "default",
        max_new_capsules_per_day: int | None = None,
    ) -> list[str]:
        """
        Labels of the job capsules :meth:`create_job_capsules` would form, without forming any.

        Lightweight check intended to gate capsule creation, as :meth:`has_pending_jobs` gates
        dispatch: it crosses every pipeline and parameters combination with the qualifying
        content IDs, as creation does, and keeps those that have no capsule yet and that resolve
        to a Dandiset path that jobs support (creation skips the others too). A pipeline's
        daily creation cap is applied as creation applies it, so a pipeline that has used up
        today's cap contributes nothing. It reads only from the network, so it needs no local
        pipeline checkout and no SLURM access.

        Parameters
        ----------
        only_pipeline : str, optional
            Check only this pipeline instead of every pipeline in the configuration. Raises if
            the name is not configured.
        only_params_key : str, optional
            Check only this parameter set instead of every one the pipeline forms
            capsules for. Raises if no selected pipeline configures it.
        config_key : str, optional
            Key for a registered job configuration.
        max_new_capsules_per_day : int, optional
            Overrides the daily creation cap of every selected pipeline.

        Returns
        -------
        list[str]
            One ``pipeline/params/content_id`` label per capsule creation would form, in the
            order creation would form them. Empty when there is nothing to create.
        """
        pipelines = _load_pipeline_config().get("pipelines", {})
        params_keys_by_pipeline = cls._params_keys_to_create(
            pipelines=pipelines, only_pipeline=only_pipeline, only_params_key=only_params_key
        )

        state = cls.from_dandi()
        existing_capsule_keys = state.existing_capsule_keys()
        content_id_to_usage_dandiset_path = _load_content_id_to_usage_dandiset_path()
        allowances = cls._daily_creation_allowances(
            pipelines=pipelines,
            pipeline_names=list(params_keys_by_pipeline),
            state=state,
            max_new_capsules_per_day=max_new_capsules_per_day,
        )

        labels = []
        for pipeline_name, params_keys in params_keys_by_pipeline.items():
            config_id = cls.resolve_config_key_to_id(pipeline=pipeline_name, config_key=config_key)
            params_ids = {
                params_key: cls.resolve_params_key_to_id(pipeline=pipeline_name, params_key=params_key)
                for params_key in params_keys
            }
            pipeline_labels = []
            for content_id in cls._qualifying_content_ids(pipeline_name):
                usage_dandiset_path = content_id_to_usage_dandiset_path.get(content_id)
                if usage_dandiset_path is None or not is_supported_path(next(iter(usage_dandiset_path.values()))):
                    continue
                pipeline_labels.extend(
                    f"{pipeline_name}/{params_key}/{content_id}"
                    for params_key, params_id in params_ids.items()
                    if (pipeline_name, params_id, config_id, content_id) not in existing_capsule_keys
                )
            allowance = allowances[pipeline_name]
            labels.extend(pipeline_labels if allowance is None else pipeline_labels[:allowance])
        _log.info("Found %d job capsules to create", len(labels))
        return labels

    @classmethod
    def summarize_job_coverage(cls, pipeline: str = "aind+ephys", /) -> dict:
        """
        How many of the assets that qualify for *pipeline* it has processed, in total and per Dandiset.

        An asset counts as processed when at least one of the pipeline's job capsules for it is
        ``"successful"``, whatever version, parameters or config the capsule was formed with. An
        asset with several such capsules counts once.

        The counts per parameter set are narrower. They only cover capsules formed with the file
        the parameter set's key points at now, so they start over when a release points the key at
        a new file.

        Assets in a Dandiset the pipeline's ``excluded_dandisets`` lists do not qualify. An asset
        used in several Dandisets is counted under the one its capsules are formed for. A content
        ID that maps to no Dandiset is left out, since no capsule can be formed for it.

        It reads only public data from the network, so it needs no ``DANDI_API_KEY``.

        Parameters
        ----------
        pipeline : str, optional
            The pipeline name as it appears in the packaged pipeline configuration.

        Returns
        -------
        dict
            ``generated_at`` is when the figures were read (ISO 8601, UTC). ``pipeline`` and
            ``params`` name the pipeline and its parameter sets. ``total`` holds the counts
            ``qualifying``, ``successful`` and ``successful_by_params``, the last keyed by
            parameter set. ``dandisets`` lists the same counts for every Dandiset with a
            qualifying asset, each with its ``dandiset_id`` and sorted by it.

        Raises
        ------
        ValueError
            If *pipeline* is not configured.
        RuntimeError
            If one of the inputs cannot be read. That includes finding no job capsules at all.
        """
        pipelines = _load_pipeline_config().get("pipelines", {})
        params_keys = cls._params_keys_to_create(pipelines=pipelines, only_pipeline=pipeline, only_params_key=None)[
            pipeline
        ]

        content_ids_by_dandiset = _group_content_ids_by_dandiset(
            content_ids=cls._unordered_qualifying_content_ids(pipeline),
            content_id_to_dandiset_path=_load_content_id_to_usage_dandiset_path(),
        )

        state = cls.from_dandi()
        # A failed read of assets.jsonld is only logged, and looks like a Dandiset without capsules.
        if not state.entries:
            message = f"No job capsules could be read from {_JOB_CAPSULES_DANDISET_ID}, so the coverage is unknown."
            raise RuntimeError(message)

        successful_content_ids_by_params_id: dict[str, set[str]] = collections.defaultdict(set)
        for entry in state.successful:
            if entry.job.pipeline == pipeline and entry.content_id:
                successful_content_ids_by_params_id[entry.job.params].add(entry.content_id)
        successful_content_ids = set().union(*successful_content_ids_by_params_id.values())
        successful_content_ids_by_params = {
            params_key: successful_content_ids_by_params_id.get(
                cls.resolve_params_key_to_id(pipeline=pipeline, params_key=params_key), set()
            )
            for params_key in params_keys
        }

        coverage = {
            "generated_at": datetime.datetime.now(datetime.timezone.utc).isoformat(),
            "pipeline": pipeline,
            "params": params_keys,
            "total": _count_job_coverage(
                qualifying_content_ids=set().union(*content_ids_by_dandiset.values()),
                successful_content_ids=successful_content_ids,
                successful_content_ids_by_params=successful_content_ids_by_params,
            ),
            "dandisets": [
                {
                    "dandiset_id": dandiset_id,
                    **_count_job_coverage(
                        qualifying_content_ids=content_ids,
                        successful_content_ids=successful_content_ids,
                        successful_content_ids_by_params=successful_content_ids_by_params,
                    ),
                }
                for dandiset_id, content_ids in content_ids_by_dandiset.items()
            ],
        }
        return coverage

    @classmethod
    def create_job_capsules(
        cls,
        *,
        only_pipeline: str | None = None,
        only_params_key: str | None = None,
        config_key: str = "default",
        content_ids: list[str] | None = None,
        limit: int | None = None,
        max_new_capsules_per_day: int | None = None,
        force_latest_versions: bool = False,
        base_directory: pathlib.Path = _DEFAULT_BASE_DIRECTORY,
    ) -> int:
        """
        Form new job capsules for qualifying assets that do not have one yet.

        The rule is deliberately narrow. Every pipeline and parameters combination declared in
        the packaged pipeline configuration (see :meth:`load_pipeline_config`) is crossed with the
        qualifying content IDs, and an asset that already has a capsule for that combination is
        skipped. What already exists is read from the live queue state (see :meth:`from_dandi`),
        which is why creation lives on this class. New capsules are formed against the latest
        versions available locally.

        Assets are taken one at a time, and each is given a capsule for every parameter set
        of the pipeline, all with the one config, before the next asset is started. With
        several spike sorters configured as parameter sets, a limit therefore covers the
        same assets with every sorter rather than spending itself on the first sorter alone.

        A pipeline configured with ``max_new_capsules_per_day`` forms at most that many capsules
        per UTC day. Capsules the live queue state shows as created earlier the same day count
        against the cap, so running creation several times a day does not exceed it. Assets are
        taken in the usual order, a randomized round-robin over source Dandisets, until the cap
        is reached.

        ``force_latest_versions`` breaks that rule on purpose. It forms a fresh capsule against
        the latest versions for every qualifying asset, whether or not one already exists, which
        is how a new pipeline release gets rolled out over assets that have already been
        processed.

        Parameters
        ----------
        only_pipeline : str, optional
            Form capsules only for this pipeline instead of every pipeline in
            the configuration. Raises if the name is not configured.
        only_params_key : str, optional
            Form capsules only for this parameter set instead of every one the
            pipeline forms capsules for. Raises if no selected pipeline
            configures it.
        config_key : str, optional
            Key for a registered job configuration.
        content_ids : list of str, optional
            Explicit content IDs to form capsules for. The qualifying list is
            not fetched from the network when these are provided.
        limit : int, optional
            Form at most this many capsules in total. Unlimited when ``None``.
        max_new_capsules_per_day : int, optional
            Overrides the daily creation cap of every selected pipeline. When ``None``,
            each pipeline's configured ``max_new_capsules_per_day`` applies, and a
            pipeline that configures none has no daily cap.
        force_latest_versions : bool, optional
            Form a capsule for every qualifying asset against the latest
            pipeline and codebase versions, whether or not one already exists.
        base_directory : pathlib.Path, optional
            The structured base directory each capsule is prepared from.

        Returns
        -------
        int
            The number of job capsules that were formed.
        """
        pipeline_config = _load_pipeline_config()
        pipelines = pipeline_config.get("pipelines", {})
        params_keys_by_pipeline = cls._params_keys_to_create(
            pipelines=pipelines, only_pipeline=only_pipeline, only_params_key=only_params_key
        )

        pipeline_names = list(params_keys_by_pipeline)
        has_daily_cap = max_new_capsules_per_day is not None or any(
            pipelines[pipeline_name].get("max_new_capsules_per_day") is not None for pipeline_name in pipeline_names
        )
        state = cls.from_dandi() if has_daily_cap or not force_latest_versions else PipelineQueue(entries=[])
        existing_capsule_keys = set() if force_latest_versions else state.existing_capsule_keys()
        allowances = cls._daily_creation_allowances(
            pipelines=pipelines,
            pipeline_names=pipeline_names,
            state=state,
            max_new_capsules_per_day=max_new_capsules_per_day,
        )

        created_count = 0
        for pipeline_name, params_keys in params_keys_by_pipeline.items():
            if limit is not None and created_count >= limit:
                break

            allowance = allowances[pipeline_name]
            if allowance == 0:
                _log.info(f"Skipping {pipeline_name}: its daily creation cap is already reached.")
                continue
            pipeline_created_count = 0

            version = cls.resolve_latest_pipeline_version(pipeline=pipeline_name, base_directory=base_directory)
            config_id = cls.resolve_config_key_to_id(pipeline=pipeline_name, config_key=config_key)
            pipeline_content_ids = (
                content_ids if content_ids is not None else cls._qualifying_content_ids(pipeline_name)
            )
            params_ids = {
                params_key: cls.resolve_params_key_to_id(pipeline=pipeline_name, params_key=params_key)
                for params_key in params_keys
            }

            for content_id in pipeline_content_ids:
                if allowance is not None and pipeline_created_count >= allowance:
                    _log.info(f"Reached the daily creation cap of {pipeline_name}.")
                    break

                for params_key, params_id in params_ids.items():
                    if limit is not None and created_count >= limit:
                        _log.info(f"Reached the creation limit of {limit} job capsules.")
                        return created_count
                    if allowance is not None and pipeline_created_count >= allowance:
                        break

                    label = f"{pipeline_name}/{version}/{params_key}/{content_id}"
                    if (pipeline_name, params_id, config_id, content_id) in existing_capsule_keys:
                        _log.info(f"Skipping {label}: a job capsule already exists.")
                        continue

                    _log.info(f"Creating a job capsule for {label}.")
                    try:
                        script_file_path = cls.for_pipeline(pipeline_name)._prepare_job(
                            content_id=content_id,
                            parameters_key=params_key,
                            pipeline_version=version,
                            base_directory=base_directory,
                            config_key=config_key,
                            force_new_capsule=force_latest_versions,
                        )
                    except (UnmappedContentIDError, UnsupportedAssetError) as error:
                        _log.warning(f"Skipping {label}: {error}")
                        continue
                    if script_file_path is None:
                        _log.info(f"Skipped {label}: a job capsule already exists.")
                        continue
                    created_count += 1
                    pipeline_created_count += 1

        return created_count

    @staticmethod
    def dump_issues(
        *,
        dandiset_id: str = _JOB_CAPSULES_DANDISET_ID,
        relative_path: str = "derivatives/issues_dump.json",
        base_directory: pathlib.Path = _DEFAULT_BASE_DIRECTORY,
        test: bool = False,
    ) -> list[dict]:
        """
        Scan nextflow/slurm logs and write per-capsule error lines into a Dandiset.

        Each capsule's ``logs/nextflow.log`` and ``logs/*slurm.log`` are read straight from
        *dandiset_id* on the archive, located through its remote ``assets.jsonld``, so no
        local Dandiset clone is involved. The resulting records are written to *relative_path* within
        *dandiset_id* (default ``derivatives/issues_dump.json``) via
        :func:`~dandi_compute_code.dandiset.write_dandiset_file`, rather than written to local
        disk.
        """
        metadata = load_assets_jsonld_metadata(dandiset_id=dandiset_id)
        records: list[dict] = []
        for capsule_path, log_paths in _capsule_log_paths(metadata.path_to_asset_metadata).items():
            nextflow_log_path = f"{capsule_path}/logs/nextflow.log"
            has_nextflow_log = nextflow_log_path in log_paths
            nextflow_errors = (
                _extract_error_lines(_read_text_asset_at_path(metadata=metadata, path=nextflow_log_path) or "")
                if has_nextflow_log
                else []
            )

            slurm_errors: dict[str, list[str]] = {}
            for log_path in log_paths:
                if not log_path.endswith("slurm.log"):
                    continue
                errors = _extract_error_lines(_read_text_asset_at_path(metadata=metadata, path=log_path) or "")
                if errors:
                    slurm_errors[pathlib.PurePosixPath(log_path).name] = errors
            if not nextflow_errors and not slurm_errors:
                continue

            records.append(
                {
                    "capsule_path": capsule_path,
                    "nextflow_log": nextflow_log_path if has_nextflow_log else None,
                    "nextflow_errors": nextflow_errors,
                    "slurm_errors": {
                        log_name: errors for log_name, errors in sorted(slurm_errors.items(), key=lambda item: item[0])
                    },
                }
            )

        payload = {
            "generated_at": datetime.datetime.now(datetime.timezone.utc).isoformat(),
            "capsule_count": len(records),
            "records": records,
        }
        write_dandiset_file(
            dandiset_id=dandiset_id,
            relative_path=relative_path,
            content=json.dumps(payload, indent=2, sort_keys=True) + "\n",
            base_directory=base_directory,
            test=test,
        )
        return records

    @staticmethod
    def summarize_issues(
        *,
        dandiset_id: str = _JOB_CAPSULES_DANDISET_ID,
        dump_relative_path: str = "derivatives/issues_dump.json",
        relative_path: str = "derivatives/issues_summary.json",
        base_directory: pathlib.Path = _DEFAULT_BASE_DIRECTORY,
        test: bool = False,
    ) -> dict[str, list[str]]:
        """
        Write a descending error-frequency summary (keys are counts, values are error strings).

        Calls :meth:`dump_issues` (writing its own dump to *dump_relative_path* within
        *dandiset_id*), then writes the summary to *relative_path* within *dandiset_id*
        (default ``derivatives/issues_summary.json``) via
        :func:`~dandi_compute_code.dandiset.write_dandiset_file`.
        """
        records = PipelineQueue.dump_issues(
            dandiset_id=dandiset_id,
            relative_path=dump_relative_path,
            base_directory=base_directory,
            test=test,
        )

        counts: collections.Counter[str] = collections.Counter()
        for record in records:
            counts.update(record.get("nextflow_errors", []))
            for errors in record.get("slurm_errors", {}).values():
                counts.update(errors)

        errors_by_count: dict[str, list[str]] = collections.defaultdict(list)
        for message, count in sorted(counts.items(), key=lambda message_count: (-message_count[1], message_count[0])):
            errors_by_count[str(count)].append(message)

        summary = {
            count: messages
            for count, messages in sorted(
                errors_by_count.items(),
                key=lambda count_messages: int(count_messages[0]),
                reverse=True,
            )
        }
        output_payload = {
            "generated_at": datetime.datetime.now(datetime.timezone.utc).isoformat(),
            "summary": summary,
        }
        write_dandiset_file(
            dandiset_id=dandiset_id,
            relative_path=relative_path,
            content=json.dumps(output_payload, indent=2, sort_keys=True) + "\n",
            base_directory=base_directory,
            test=test,
        )
        return summary

    @classmethod
    def from_tsv(cls, file_path: pathlib.Path, /) -> PipelineQueue:
        """
        Load from an existing ``jobs.tsv`` file.

        The inverse of :meth:`to_tsv`/:meth:`to_tsv_string`: parses the tab-separated
        table (via :class:`csv.DictReader`, using :data:`_JOBS_TSV_FIELD_NAMES` as
        the expected column order) back into :class:`JobCapsule` objects via
        :meth:`JobCapsule.from_tsv_row`.

        The asset paths are read from the ``paths.tsv`` beside it, and attached to each
        entry by ``job_id``. Which mapping a path belongs in is read from where it sits
        beneath the capsule directory. Entries are left without paths when that table is absent.

        Parameters
        ----------
        file_path : pathlib.Path
            Path to the ``jobs.tsv`` file to read.

        Raises
        ------
        FileNotFoundError
            If *file_path* does not exist.
        """
        if not file_path.exists():
            message = f"State file not found: {file_path}"
            raise FileNotFoundError(message)
        with file_path.open(newline="") as file_stream:
            reader = csv.DictReader(file_stream, delimiter="\t")
            entries = [JobCapsule.from_tsv_row(row) for row in reader]

        paths_file_path = file_path.with_name(_PATHS_TSV_FILE_NAME)
        if paths_file_path.exists():
            job_id_to_entry = {entry.job.job_id: entry for entry in entries}
            with paths_file_path.open(newline="") as file_stream:
                for row in csv.DictReader(file_stream, delimiter="\t"):
                    entry = job_id_to_entry.get(row["job_id"])
                    field_name = _path_field_name(job_id=row["job_id"], path=row["path"])
                    if entry is None or field_name is None:
                        _log.debug("Skipping unmatched row in %s: %s", paths_file_path, row)
                        continue
                    getattr(entry, field_name)[row["path"]] = row["content_id"]
        return cls(entries=entries)

    @classmethod
    def _resolve_latest_pipeline_version(cls, *, base_directory: pathlib.Path = _DEFAULT_BASE_DIRECTORY) -> str:
        """
        The latest version of a pipeline that ships inside this package, which is this
        package's own version. *base_directory* is unused for such a pipeline.
        """
        latest_version = f"v{importlib.metadata.version('dandi-compute-code')}"
        return latest_version

    @classmethod
    def _resolve_config_key_to_id(cls, *, pipeline: str, config_key: str) -> str:
        """
        Resolve *config_key* against the registered configs of *pipeline*.

        The LFP pipeline has no config of its own, so it resolves to the empty string, which
        is what its job capsules record. A pipeline with no registered configs, or a key that
        is already a raw hash ID, resolves to *config_key* unchanged.
        """
        if pipeline == "lfp":
            return ""
        entry = _CONFIGS_REGISTRIES.get(pipeline, {}).get(config_key)
        config_id = entry["md5"][:7] if entry else config_key
        return config_id

    @classmethod
    def _fetch_qualifying_content_ids(cls) -> list[str]:
        """Content IDs qualifying for this queue's pipelines, in no particular order."""
        content_ids = _fetch_qualifying_lfp_content_ids()
        return content_ids

    @classmethod
    def _prepare_job(
        cls,
        *,
        content_id: str,
        parameters_key: str,
        pipeline_version: str,
        base_directory: pathlib.Path,
        config_key: str,
        force_new_capsule: bool,
    ) -> pathlib.Path | None:
        """
        Form one job capsule and return its submission script, or ``None`` when a capsule
        already exists on the archive. *config_key* is unused by pipelines that ship inside
        this package.
        """
        script_file_path = prepare_lfp_job(
            content_id=content_id,
            parameters_key=parameters_key,
            pipeline_version=pipeline_version,
            base_directory=base_directory,
            force_new_capsule=force_new_capsule,
            silent=True,
        )
        return script_file_path
