"""Locate a job capsule in a Dandiset's live assets and compare asset content across Dandisets."""

import beartype

from ._dandi_archive_client import DandiArchiveClient

_ZARR_COMPLETE = "Complete"
_BLOB_DIGEST_KEYS = ("dandi:sha2-256", "dandi:dandi-etag")


@beartype.beartype
def _capsule_paths(*, assets: list[dict], job_id: str) -> list[str]:
    """The distinct capsule directories, ending in *job_id*, that *assets* sit under."""
    capsule_paths = set()
    for asset in assets:
        parts = asset["path"].split("/")
        capsule_paths.add("/".join(parts[: parts.index(job_id) + 1]))
    sorted_paths = sorted(capsule_paths)
    return sorted_paths


@beartype.beartype
def _assets_under(*, assets: list[dict], capsule_path: str) -> dict[str, dict]:
    """The assets under *capsule_path*, keyed by path."""
    prefix = f"{capsule_path}/"
    by_path = {asset["path"]: asset for asset in assets if asset["path"].startswith(prefix)}
    return by_path


@beartype.beartype
def _content_difference(*, source: dict, target: dict, client: DandiArchiveClient) -> str | None:
    """
    Why *target* does not hold the same content as *source*, or ``None`` when it does.

    A blob matches on the same blob ID, or else on every digest both assets record, of which
    there must be at least one. A Zarr matches only when the target's upload is complete and
    its checksum equals the source's.
    """
    if source.get("zarr") is not None:
        if target.get("zarr") is None:
            return "the source is a Zarr but the target is a blob"
        target_zarr = client.get_zarr(target["zarr"])
        if target_zarr.get("status") != _ZARR_COMPLETE:
            return f"the target Zarr upload is incomplete (status {target_zarr.get('status')!r})"
        source_checksum = client.get_zarr(source["zarr"]).get("checksum")
        target_checksum = target_zarr.get("checksum")
        if not source_checksum:
            return "the source Zarr has no checksum yet"
        if source_checksum != target_checksum:
            return f"Zarr checksum mismatch (source {source_checksum}, target {target_checksum})"
        return None

    if target.get("blob") is None:
        return "the source is a blob but the target is a Zarr"
    if source["blob"] == target["blob"]:
        return None
    source_digests = source.get("metadata", {}).get("digest", {})
    target_digests = target.get("metadata", {}).get("digest", {})
    shared_keys = [key for key in _BLOB_DIGEST_KEYS if source_digests.get(key) and target_digests.get(key)]
    if not shared_keys:
        return "different blob IDs and no digest recorded on both to compare"
    for key in shared_keys:
        if source_digests[key] != target_digests[key]:
            return f"digest mismatch on {key} (source {source_digests[key]}, target {target_digests[key]})"
    return None
