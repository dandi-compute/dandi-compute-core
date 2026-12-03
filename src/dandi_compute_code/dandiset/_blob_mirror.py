"""
The cluster's mirror of the archive's S3 blobs.

The mirror is kept by the backup jobs of :mod:`dandi_compute_code.backup`, which split the blobs across
partitions by the first hex digit of their content ID. That split and the mirror root are specified by
the backup's ``partitions.json``, which is the one copy of them and ships with this package. It is read on
first use, not on import. The split has changed over time, so a blob is looked for on every partition
before the current split is assumed.
"""

import functools
import importlib.resources
import json
import logging
import pathlib

import beartype

_log = logging.getLogger(__name__)

_PARTITIONS_SPEC_PATH = pathlib.Path(str(importlib.resources.files("dandi_compute_code.backup") / "partitions.json"))


@functools.cache
@beartype.beartype
def _load_partitions_spec() -> dict[str, object]:
    """Load the backup's ``partitions.json``."""
    spec = json.loads(_PARTITIONS_SPEC_PATH.read_text())
    return spec


@beartype.beartype
def resolve_blob_path(*, content_id: str, mirror_root: pathlib.Path | None = None) -> pathlib.Path:
    """
    Find a blob in the cluster's mirror of the archive.

    The partition that holds the blob is used. When neither holds it, the blob has not been
    mirrored yet, and the path it is expected at under the current split is returned.

    Parameters
    ----------
    content_id : str
        The content ID of the blob.
    mirror_root : pathlib.Path, optional
        The directory the partitions of the mirror are mounted under.
        Defaults to the ``mirror_root`` of the backup's ``partitions.json``.

    Returns
    -------
    pathlib.Path
        The path of the blob, ``{mirror_root}/{partition}/s3dandiarchive/blobs/{id[0:3]}/{id[3:6]}/{id}``.
    """
    spec = _load_partitions_spec()
    if mirror_root is None:
        mirror_root = pathlib.Path(spec["mirror_root"])

    expected_partition = spec["blobs"].get(content_id[0:1].lower())
    if expected_partition is None:
        message = f"Content ID {content_id!r} does not start with a hex digit."
        raise ValueError(message)

    partitions = sorted(spec["partitions"], key=lambda partition: partition != expected_partition)
    candidate_paths = [
        mirror_root / partition / "s3dandiarchive" / "blobs" / content_id[0:3] / content_id[3:6] / content_id
        for partition in partitions
    ]
    blob_path = next((path for path in candidate_paths if path.is_file()), None)
    if blob_path is None:
        blob_path = candidate_paths[0]
        _log.warning(f"Blob {content_id} is not in the cluster's mirror yet. It is expected at {blob_path}.")
    return blob_path
