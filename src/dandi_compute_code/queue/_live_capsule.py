"""One job capsule as the live DANDI Archive holds it, for deleting exactly what was checked."""

from __future__ import annotations

import logging
from dataclasses import dataclass

import beartype
import requests

from ._job_capsule import JobCapsule, JobStatus, _derive_job_status
from ._queue_utils import _subpath_is_under
from ..dandiset import DandiArchiveClient
from ..dandiset._capsule_content import _assets_under

_log = logging.getLogger(__name__)


@beartype.beartype
@dataclass(frozen=True)
class _LiveCapsule:
    """The capsule of one queue entry. ``asset_ids`` maps its asset paths to their IDs and is empty when it is gone."""

    entry: JobCapsule
    dandiset_id: str
    capsule_path: str
    asset_ids: dict[str, str]

    @property
    def status(self) -> JobStatus:
        """
        The status the listed assets give the capsule, on the rules of the queue.

        The Nextflow trace is not read, so any capsule with outputs is ``"successful"`` here.
        """
        subpaths = [path.removeprefix(f"{self.capsule_path}/") for path in self.asset_ids]
        status = _derive_job_status(
            has_code=any(_subpath_is_under(subpath, "code") for subpath in subpaths),
            has_been_submitted=any(subpath.startswith("code/submitted") for subpath in subpaths),
            has_logs=any(
                subpath.startswith("logs/") and subpath != "logs/dataset_description.json" for subpath in subpaths
            ),
            has_output=any(_subpath_is_under(subpath, "derivatives") for subpath in subpaths),
        )
        return status

    @property
    def is_pending(self) -> bool:
        """
        Whether the capsule was neither claimed nor run.

        ``"unknown"`` counts too. It is what is left of a pending capsule once a deletion that
        failed part way has removed its ``code/`` directory.
        """
        is_pending = self.status in ("pending", "unknown")
        return is_pending

    def delete(self, client: DandiArchiveClient, /) -> None:
        """
        Delete exactly the listed assets.

        Raises
        ------
        RuntimeError
            If a request to the archive failed, or if the archive did not delete all of them.
        """
        try:
            deleted = client.delete_assets(dandiset_id=self.dandiset_id, asset_ids=list(self.asset_ids.values()))
        except requests.RequestException as exception:
            message = (
                f"Deleting {self.capsule_path} from Dandiset {self.dandiset_id} failed, "
                f"so some of its {len(self.asset_ids)} asset(s) may be left: {exception}"
            )
            raise RuntimeError(message) from exception
        deleted_ids = set(deleted)
        remaining_paths = [path for path, asset_id in self.asset_ids.items() if asset_id not in deleted_ids]
        if remaining_paths:
            message = (
                f"{len(remaining_paths)} of {len(self.asset_ids)} asset(s) of {self.capsule_path} were not deleted "
                f"from Dandiset {self.dandiset_id}: {', '.join(remaining_paths)}"
            )
            raise RuntimeError(message)
        _log.info("Deleted %s from Dandiset %s", self.capsule_path, self.dandiset_id)


@beartype.beartype
def _read_live_capsule(*, entry: JobCapsule, dandiset_id: str, client: DandiArchiveClient) -> _LiveCapsule:
    """Read the capsule of *entry* from the live draft of *dandiset_id*."""
    assets = client.list_job_assets(dandiset_id=dandiset_id, job_id=entry.job.job_id)
    capsule_path = entry.resolve_capsule_path({asset["path"] for asset in assets})
    capsule_assets = _assets_under(assets=assets, capsule_path=capsule_path)
    live_capsule = _LiveCapsule(
        entry=entry,
        dandiset_id=dandiset_id,
        capsule_path=capsule_path,
        asset_ids={path: asset["asset_id"] for path, asset in sorted(capsule_assets.items())},
    )
    return live_capsule
