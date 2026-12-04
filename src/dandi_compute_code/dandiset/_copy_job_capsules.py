import concurrent.futures
import logging
import pathlib
import shutil
import tempfile
import threading
from dataclasses import dataclass, field

import beartype

from ._capsule_content import _assets_under, _capsule_paths, _content_difference
from ._dandi_archive_client import DandiArchiveClient
from ._globals import _FAILED_RUNS_ARCHIVE_DANDISET_ID, _JOB_CAPSULES_DANDISET_ID
from ._job_id import _normalize_job_id
from .._base_directory import _processing_directory

_log = logging.getLogger(__name__)

_CAPSULE_KEY = "(capsule)"


@beartype.beartype
@dataclass
class CapsuleCopyReport:
    """
    What ``copy_job_capsules`` did with one capsule.

    ``conflicts`` and ``errors`` map an asset path to the reason. A capsule-wide error is
    keyed by ``"(capsule)"``.
    """

    job_id: str
    capsule_path: str | None = None
    copied: list[str] = field(default_factory=list)
    skipped: list[str] = field(default_factory=list)
    conflicts: dict[str, str] = field(default_factory=dict)
    errors: dict[str, str] = field(default_factory=dict)

    @property
    def failed(self) -> bool:
        failed = bool(self.conflicts or self.errors)
        return failed


@beartype.beartype
class _SharedDandisetYaml:
    """The target's ``dandiset.yaml``, downloaded at most once per run and only when a Zarr needs it."""

    def __init__(self, *, client: DandiArchiveClient, dandiset_id: str, directory: pathlib.Path) -> None:
        self._client = client
        self._dandiset_id = dandiset_id
        self._directory = directory
        self._lock = threading.Lock()
        self._path: pathlib.Path | None = None

    def get(self) -> pathlib.Path:
        with self._lock:
            if self._path is None:
                self._path = self._client.download_dandiset_yaml(
                    dandiset_id=self._dandiset_id, directory=self._directory
                )
            return self._path


@beartype.beartype
def copy_job_capsules(
    *,
    job_ids: list[str],
    source_dandiset_id: str = _JOB_CAPSULES_DANDISET_ID,
    target_dandiset_id: str = _FAILED_RUNS_ARCHIVE_DANDISET_ID,
    workers: int = 4,
    base_directory: pathlib.Path | None = None,
    test: bool = False,
    client: DandiArchiveClient | None = None,
) -> list[CapsuleCopyReport]:
    """
    Copy job capsules from one Dandiset into another, leaving the source untouched.

    Each capsule's assets are read from the live API of both Dandisets. A blob asset is
    copied on the server, as a new asset in the target that reuses the source's blob and
    metadata. A Zarr asset cannot be shared across Dandisets, so it is downloaded and
    uploaded again. An asset already in the target at the same path with the same content
    is skipped. One at the same path with different content is reported as a conflict and
    left alone. Running this again is therefore safe, and it completes a half-copied capsule.

    Capsules are copied in parallel, and a failure in one never stops the others.

    Parameters
    ----------
    job_ids : list of str
        The ``job-{YYMMDD}{hash}`` IDs of the capsules. The ``job-`` prefix may be left off.
    source_dandiset_id : str, optional
        Dandiset copied from. Defaults to the job capsules Dandiset (``001697``).
    target_dandiset_id : str, optional
        Dandiset copied to. Defaults to the failed runs archive Dandiset (``001873``).
    workers : int, optional
        How many capsules are copied at once.
    base_directory : pathlib.Path, optional
        The structured base directory. Zarr copies are staged in its ``processing/`` directory,
        or in the system's temporary directory when it is not given.
    test : bool, optional
        Leave the staging directory in place afterwards.
    client : DandiArchiveClient, optional
        The API client. Defaults to one for the DANDI Archive authenticated with ``DANDI_API_KEY``.

    Returns
    -------
    list of CapsuleCopyReport
        One report per capsule, in the order of *job_ids*.

    Raises
    ------
    ValueError
        If *job_ids* is empty or blank, *workers* is below 1, or the two Dandisets are the same.
    """
    normalized_job_ids = list(dict.fromkeys(_normalize_job_id(job_id) for job_id in job_ids))
    if not normalized_job_ids or "" in normalized_job_ids:
        message = "`job_ids` must name at least one job, and none of them blank."
        raise ValueError(message)
    if workers < 1:
        message = "`workers` must be at least 1."
        raise ValueError(message)
    if source_dandiset_id == target_dandiset_id:
        message = f"The source and target Dandiset are both {source_dandiset_id}."
        raise ValueError(message)
    client = client if client is not None else DandiArchiveClient()

    staging_parent = None if base_directory is None else _processing_directory(base_directory)
    staging_root = pathlib.Path(tempfile.mkdtemp(dir=staging_parent, prefix="copy-capsules-"))
    dandiset_yaml = _SharedDandisetYaml(client=client, dandiset_id=target_dandiset_id, directory=staging_root)
    with concurrent.futures.ThreadPoolExecutor(max_workers=workers) as executor:
        reports = list(
            executor.map(
                lambda job_id: _copy_one_capsule(
                    job_id=job_id,
                    source_dandiset_id=source_dandiset_id,
                    target_dandiset_id=target_dandiset_id,
                    client=client,
                    dandiset_yaml=dandiset_yaml,
                    staging_root=staging_root,
                ),
                normalized_job_ids,
            )
        )

    if not test and not any(report.failed for report in reports):
        shutil.rmtree(staging_root, ignore_errors=True)
    return reports


@beartype.beartype
def _copy_one_capsule(
    *,
    job_id: str,
    source_dandiset_id: str,
    target_dandiset_id: str,
    client: DandiArchiveClient,
    dandiset_yaml: _SharedDandisetYaml,
    staging_root: pathlib.Path,
) -> CapsuleCopyReport:
    report = CapsuleCopyReport(job_id=job_id)
    try:
        source_assets = client.list_job_assets(dandiset_id=source_dandiset_id, job_id=job_id)
        target_assets = client.list_job_assets(dandiset_id=target_dandiset_id, job_id=job_id)
        source_capsule_paths = _capsule_paths(assets=source_assets, job_id=job_id)
        if len(source_capsule_paths) > 1:
            report.errors[_CAPSULE_KEY] = (
                f"{job_id} names several capsules in {source_dandiset_id}: {', '.join(source_capsule_paths)}"
            )
            return report
        if not source_capsule_paths:
            target_capsule_paths = _capsule_paths(assets=target_assets, job_id=job_id)
            if target_capsule_paths:
                report.capsule_path = target_capsule_paths[0]
                return report
            report.errors[_CAPSULE_KEY] = f"{job_id} is in neither {source_dandiset_id} nor {target_dandiset_id}"
            return report

        report.capsule_path = source_capsule_paths[0]
        source_by_path = _assets_under(assets=source_assets, capsule_path=report.capsule_path)
        target_by_path = _assets_under(assets=target_assets, capsule_path=report.capsule_path)
        for path, source in sorted(source_by_path.items()):
            try:
                target = target_by_path.get(path)
                if target is not None:
                    difference = _content_difference(source=source, target=target, client=client)
                    if difference is None:
                        report.skipped.append(path)
                    else:
                        report.conflicts[path] = difference
                    continue
                if source.get("zarr") is not None:
                    working_directory = pathlib.Path(tempfile.mkdtemp(dir=staging_root, prefix="zarr-"))
                    client.copy_zarr_asset(
                        source_dandiset_id=source_dandiset_id,
                        target_dandiset_id=target_dandiset_id,
                        path=path,
                        dandiset_yaml=dandiset_yaml.get(),
                        working_directory=working_directory,
                    )
                    shutil.rmtree(working_directory, ignore_errors=True)
                else:
                    metadata = {**source["metadata"], "path": path}
                    client.create_blob_asset(dandiset_id=target_dandiset_id, blob_id=source["blob"], metadata=metadata)
                report.copied.append(path)
            except Exception as exception:
                _log.exception("Could not copy %s", path)
                report.errors[path] = str(exception)
    except Exception as exception:
        _log.exception("Could not copy capsule %s", job_id)
        report.errors[_CAPSULE_KEY] = str(exception)
    return report
