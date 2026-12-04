import concurrent.futures
import logging
from dataclasses import dataclass, field

import beartype

from ._capsule_content import _assets_under, _capsule_paths, _content_difference
from ._dandi_archive_client import DandiArchiveClient
from ._globals import _FAILED_RUNS_ARCHIVE_DANDISET_ID, _JOB_CAPSULES_DANDISET_ID
from ._job_id import _normalize_job_id

_log = logging.getLogger(__name__)


@beartype.beartype
@dataclass
class CapsulePruneReport:
    """
    What ``prune_job_capsules`` found and did for one capsule.

    ``verified`` maps each source asset path to the asset ID confirmed in the target.
    ``failures`` maps each asset path that failed the check to the reason. When there is any
    failure, or an ``error``, nothing of the capsule was deleted. ``not_deleted`` lists
    verified paths the server did not delete, because they changed after the check.
    """

    job_id: str
    dry_run: bool
    capsule_path: str | None = None
    verified: dict[str, str] = field(default_factory=dict)
    failures: dict[str, str] = field(default_factory=dict)
    deleted: list[str] = field(default_factory=list)
    not_deleted: list[str] = field(default_factory=list)
    error: str | None = None
    note: str | None = None

    @property
    def failed(self) -> bool:
        failed = bool(self.failures or self.not_deleted or self.error)
        return failed


@beartype.beartype
def prune_job_capsules(
    *,
    job_ids: list[str],
    source_dandiset_id: str = _JOB_CAPSULES_DANDISET_ID,
    target_dandiset_id: str = _FAILED_RUNS_ARCHIVE_DANDISET_ID,
    dry_run: bool = False,
    workers: int = 4,
    client: DandiArchiveClient | None = None,
) -> list[CapsulePruneReport]:
    """
    Delete job capsules from *source_dandiset_id* once their content is confirmed in *target_dandiset_id*.

    Right before deleting, both Dandisets are read from the live API. Every asset of the
    capsule in the source must have an asset in the target at the same path with identical
    content. For a blob that is the same blob ID, or the same SHA-256 or DANDI ETag digest.
    For a Zarr it is the same checksum, with the target's upload complete. If any asset fails,
    nothing of that capsule is deleted. Otherwise exactly the verified asset IDs are deleted,
    so an asset added or replaced after the check, which has a new ID, is never touched.
    Nothing in *target_dandiset_id* is ever modified.

    Parameters
    ----------
    job_ids : list of str
        The ``job-{YYMMDD}{hash}`` IDs of the capsules. The ``job-`` prefix may be left off.
    source_dandiset_id : str, optional
        Dandiset the capsules are deleted from. Defaults to the job capsules Dandiset (``001697``).
    target_dandiset_id : str, optional
        Dandiset that must hold the content. Defaults to the failed runs archive (``001873``).
    dry_run : bool, optional
        Check every capsule and report what would be deleted, without deleting anything.
    workers : int, optional
        How many capsules are checked and pruned at once.
    client : DandiArchiveClient, optional
        The API client. Defaults to one for the DANDI Archive authenticated with ``DANDI_API_KEY``.

    Returns
    -------
    list of CapsulePruneReport
        One report per capsule, in the order of *job_ids*.

    Raises
    ------
    ValueError
        If *job_ids* is empty or blank, *workers* is below 1, or the two Dandisets are the same.
    """
    if source_dandiset_id.strip() == target_dandiset_id.strip():
        message = f"Refusing to prune: the source and target Dandiset are both {source_dandiset_id}."
        raise ValueError(message)
    normalized_job_ids = list(dict.fromkeys(_normalize_job_id(job_id) for job_id in job_ids))
    if not normalized_job_ids or "" in normalized_job_ids:
        message = "`job_ids` must name at least one job, and none of them blank."
        raise ValueError(message)
    if workers < 1:
        message = "`workers` must be at least 1."
        raise ValueError(message)
    client = client if client is not None else DandiArchiveClient()

    with concurrent.futures.ThreadPoolExecutor(max_workers=workers) as executor:
        reports = list(
            executor.map(
                lambda job_id: _prune_one_capsule(
                    job_id=job_id,
                    source_dandiset_id=source_dandiset_id,
                    target_dandiset_id=target_dandiset_id,
                    dry_run=dry_run,
                    client=client,
                ),
                normalized_job_ids,
            )
        )
    return reports


@beartype.beartype
def _prune_one_capsule(
    *,
    job_id: str,
    source_dandiset_id: str,
    target_dandiset_id: str,
    dry_run: bool,
    client: DandiArchiveClient,
) -> CapsulePruneReport:
    report = CapsulePruneReport(job_id=job_id, dry_run=dry_run)
    try:
        source_assets = client.list_job_assets(dandiset_id=source_dandiset_id, job_id=job_id)
        target_assets = client.list_job_assets(dandiset_id=target_dandiset_id, job_id=job_id)
        source_capsule_paths = _capsule_paths(assets=source_assets, job_id=job_id)
        if len(source_capsule_paths) > 1:
            report.error = f"{job_id} names several capsules in {source_dandiset_id}: {', '.join(source_capsule_paths)}"
            return report
        if not source_capsule_paths:
            target_capsule_paths = _capsule_paths(assets=target_assets, job_id=job_id)
            if not target_capsule_paths:
                report.error = f"{job_id} is in neither {source_dandiset_id} nor {target_dandiset_id}"
                return report
            report.capsule_path = target_capsule_paths[0]
            report.note = f"already absent from {source_dandiset_id}"
            return report

        report.capsule_path = source_capsule_paths[0]
        source_by_path = _assets_under(assets=source_assets, capsule_path=report.capsule_path)
        target_by_path = _assets_under(assets=target_assets, capsule_path=report.capsule_path)
        for path, source in sorted(source_by_path.items()):
            target = target_by_path.get(path)
            if target is None:
                report.failures[path] = f"missing from {target_dandiset_id}"
                continue
            difference = _content_difference(source=source, target=target, client=client)
            if difference is not None:
                report.failures[path] = difference
                continue
            report.verified[path] = source["asset_id"]

        if report.failures or dry_run:
            return report

        verified_ids = list(report.verified.values())
        deleted_ids = set(client.delete_assets(dandiset_id=source_dandiset_id, asset_ids=verified_ids))
        for path, asset_id in report.verified.items():
            if asset_id in deleted_ids:
                report.deleted.append(path)
            else:
                report.not_deleted.append(path)
    except Exception as exception:
        _log.exception("Could not prune capsule %s", job_id)
        report.error = str(exception)
    return report
