"""
A small client for the live DANDI Archive REST API.

``archive copy`` and ``archive prune`` read the current state of both Dandisets from here,
never from ``assets.jsonld``, which can lag the archive by hours. ``archive delete`` and
``clean --unsubmitted`` find their capsules in ``assets.jsonld``, then read each one again from
here and delete what was read.
"""

import os
import pathlib
import shutil
import subprocess
import threading

import beartype
import requests

_DANDI_API_URL = "https://api.dandiarchive.org/api"
_BULK_DELETE_BATCH_SIZE = 100
_TIMEOUT_SECONDS = 120


@beartype.beartype
class DandiArchiveClient:
    """
    Read and write assets of draft Dandisets through the DANDI Archive REST API.

    Each thread gets its own HTTP session, so one client can be shared by a thread pool.

    Parameters
    ----------
    api_url : str, optional
        Base URL of the API. Defaults to ``https://api.dandiarchive.org/api``.
    token : str, optional
        API token. Defaults to the ``DANDI_API_KEY`` environment variable. Reads of public
        Dandisets work without one.
    """

    def __init__(self, *, api_url: str = _DANDI_API_URL, token: str | None = None) -> None:
        self.api_url = api_url.rstrip("/")
        self._token = token if token is not None else os.environ.get("DANDI_API_KEY", "").strip()
        self._local = threading.local()

    def _session(self) -> requests.Session:
        session = getattr(self._local, "session", None)
        if session is None:
            session = requests.Session()
            if self._token:
                session.headers["Authorization"] = f"token {self._token}"
            self._local.session = session
        return session

    def _request(
        self,
        *,
        method: str,
        url: str,
        params: dict | None = None,
        payload: dict | None = None,
        allowed_statuses: tuple[int, ...] = (),
    ) -> requests.Response:
        full_url = url if url.startswith("http") else f"{self.api_url}/{url.lstrip('/')}"
        response = self._session().request(method, full_url, params=params, json=payload, timeout=_TIMEOUT_SECONDS)
        if response.status_code not in allowed_statuses:
            response.raise_for_status()
        return response

    def list_job_assets(self, *, dandiset_id: str, job_id: str) -> list[dict]:
        """
        List every draft asset of *dandiset_id* that sits under a ``{job_id}/`` directory.

        The server matches the glob case-insensitively, so results are filtered again here to
        paths with a directory named exactly *job_id*. Each asset carries its ``asset_id``,
        ``path``, ``blob`` or ``zarr`` ID and full ``metadata``.
        """
        params: dict | None = {"glob": f"*/{job_id}/*", "metadata": "true", "page_size": 1000}
        url = f"dandisets/{dandiset_id}/versions/draft/assets/"
        assets: list[dict] = []
        while url:
            body = self._request(method="GET", url=url, params=params).json()
            assets.extend(body.get("results", []))
            url = body.get("next")
            params = None
        matching = [asset for asset in assets if job_id in asset["path"].split("/")[:-1]]
        for asset in matching:
            if "metadata" not in asset:
                asset["metadata"] = self.get_asset_metadata(dandiset_id=dandiset_id, asset_id=asset["asset_id"])
        return matching

    def get_asset_metadata(self, *, dandiset_id: str, asset_id: str) -> dict:
        """The full metadata of one draft asset."""
        url = f"dandisets/{dandiset_id}/versions/draft/assets/{asset_id}/info/"
        info = self._request(method="GET", url=url).json()
        metadata = info["metadata"]
        return metadata

    def get_zarr(self, zarr_id: str, /) -> dict:
        """The Zarr archive record, with its ``status`` and ``checksum``."""
        zarr = self._request(method="GET", url=f"zarr/{zarr_id}/").json()
        return zarr

    def create_blob_asset(self, *, dandiset_id: str, blob_id: str, metadata: dict) -> dict:
        """
        Add an asset to the draft of *dandiset_id* that reuses the existing blob *blob_id*.

        The server sets the asset's path from ``metadata["path"]`` and recomputes the
        fields it owns, so the metadata of the asset being copied can be sent as it is.
        """
        url = f"dandisets/{dandiset_id}/versions/draft/assets/"
        asset = self._request(method="POST", url=url, payload={"blob_id": blob_id, "metadata": metadata}).json()
        return asset

    def delete_assets(self, *, dandiset_id: str, asset_ids: list[str]) -> list[str]:
        """
        Delete exactly the assets with *asset_ids* from the draft of *dandiset_id*.

        Uses the bulk deletion endpoint, or one request per asset when the server lacks it.
        An asset that no longer belongs to the draft, for example because it was replaced and
        so given a new ID, is left alone.

        Returns
        -------
        list of str
            The IDs that were deleted. Requested IDs missing from it were not.
        """
        deleted: list[str] = []
        bulk_url = f"dandisets/{dandiset_id}/versions/draft/assets/bulk-delete/"
        for start in range(0, len(asset_ids), _BULK_DELETE_BATCH_SIZE):
            batch = asset_ids[start : start + _BULK_DELETE_BATCH_SIZE]
            response = self._request(method="POST", url=bulk_url, payload={"asset_ids": batch}, allowed_statuses=(404,))
            if response.status_code != 404:
                body = response.json()
                if not isinstance(body, list) or not all(isinstance(asset_id, str) for asset_id in body):
                    message = f"Bulk deletion returned {body!r}, not a list of asset IDs."
                    raise RuntimeError(message)
                removed = {asset_id.lower() for asset_id in body}
                deleted.extend(asset_id for asset_id in batch if asset_id.lower() in removed)
                continue
            self._request(method="GET", url=f"dandisets/{dandiset_id}/versions/draft/")
            for asset_id in batch:
                single_url = f"dandisets/{dandiset_id}/versions/draft/assets/{asset_id}/"
                single = self._request(method="DELETE", url=single_url, allowed_statuses=(404,))
                if single.status_code != 404:
                    deleted.append(asset_id)
        return deleted

    def download_dandiset_yaml(self, *, dandiset_id: str, directory: pathlib.Path) -> pathlib.Path:
        """Download the ``dandiset.yaml`` of *dandiset_id* into ``{directory}/{dandiset_id}/``."""
        _run_dandi(
            arguments=["download", "--download", "dandiset.yaml", f"dandi://dandi/{dandiset_id}/"],
            working_directory=directory,
        )
        dandiset_yaml = directory / dandiset_id / "dandiset.yaml"
        return dandiset_yaml

    def copy_zarr_asset(
        self,
        *,
        source_dandiset_id: str,
        target_dandiset_id: str,
        path: str,
        dandiset_yaml: pathlib.Path,
        working_directory: pathlib.Path,
    ) -> None:
        """
        Copy one Zarr asset by downloading it and uploading it again.

        The server never lets one Dandiset reuse another's Zarr, so this is the only way across.
        """
        _run_dandi(
            arguments=["download", "--preserve-tree", f"dandi://dandi/{source_dandiset_id}/{path}"],
            working_directory=working_directory,
        )
        target_root = working_directory / target_dandiset_id
        target_root.mkdir(parents=True, exist_ok=True)
        shutil.copy2(dandiset_yaml, target_root / "dandiset.yaml")
        target_zarr = target_root / path
        target_zarr.parent.mkdir(parents=True, exist_ok=True)
        shutil.move(working_directory / source_dandiset_id / path, target_zarr)
        _run_dandi(
            arguments=["upload", "--allow-any-path", "--existing", "refresh", "--validation", "skip", path],
            working_directory=target_root,
        )


@beartype.beartype
def _run_dandi(*, arguments: list[str], working_directory: pathlib.Path) -> None:
    completed = subprocess.run(["dandi", *arguments], capture_output=True, text=True, cwd=working_directory)
    if completed.returncode != 0:
        message = f"`dandi {' '.join(arguments)}` failed:\n{completed.stdout}\n{completed.stderr}".rstrip()
        raise RuntimeError(message)
