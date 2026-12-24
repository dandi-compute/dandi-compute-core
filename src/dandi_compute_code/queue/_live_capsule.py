"""One job capsule as the live DANDI Archive holds it, for deleting exactly what was checked."""

from __future__ import annotations

from dataclasses import dataclass

import beartype

from ._job_capsule import JobCapsule
from ..dandiset import DandiArchiveClient
from ..dandiset._capsule_content import _assets_under


@beartype.beartype
@dataclass(frozen=True)
class _LiveCapsule:
    """The capsule of one queue entry. ``asset_ids`` maps its asset paths to their IDs and is empty when it is gone."""

    entry: JobCapsule
    dandiset_id: str
    capsule_path: str
    asset_ids: dict[str, str]

    @property
    def is_pending(self) -> bool:
        """
        Whether the capsule carries no submitted marker, no logs and no outputs.

        These are the rules the queue's own status follows, so ``logs/dataset_description.json``
        does not count as a log. The ``code/`` directory is not required, so that a capsule left
        half deleted can still be deleted.
        """
        code_marker_prefix = f"{self.capsule_path}/code/submitted"
        logs_prefix = f"{self.capsule_path}/logs/"
        outputs_prefix = f"{self.capsule_path}/derivatives/"
        is_pending = not any(
            path.startswith((code_marker_prefix, logs_prefix, outputs_prefix))
            and path != f"{logs_prefix}dataset_description.json"
            for path in self.asset_ids
        )
        return is_pending

    def delete(self, *, client: DandiArchiveClient) -> None:
        """
        Delete exactly the listed assets.

        Raises
        ------
        RuntimeError
            If the archive did not delete all of them.
        """
        deleted_ids = set(client.delete_assets(dandiset_id=self.dandiset_id, asset_ids=list(self.asset_ids.values())))
        remaining_paths = [path for path, asset_id in self.asset_ids.items() if asset_id not in deleted_ids]
        if remaining_paths:
            message = (
                f"{len(remaining_paths)} of {len(self.asset_ids)} asset(s) of {self.capsule_path} were not deleted "
                f"from Dandiset {self.dandiset_id}: {', '.join(remaining_paths)}"
            )
            raise RuntimeError(message)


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
