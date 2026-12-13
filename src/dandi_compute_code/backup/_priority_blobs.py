"""
Copying the blobs of newly qualifying AIND assets ahead of the daily blob backup.

The daily blob backup goes through every prefix of the bucket and can take up to two days, so a blob that
newly qualifies for the AIND ephys pipeline can wait that long before a job capsule can read it. This copies
only the qualifying blobs the mirror does not hold yet, to where ``resolve_blob_path`` will look for them.
"""

import datetime
import pathlib
import urllib.error
import xml.etree.ElementTree

import beartype

from ._checksums import _BUCKET, list_s3_objects
from ._dandi import copy_blobs


@beartype.beartype
def backup_priority_blobs(*, content_ids: list[str] | None = None) -> int:
    """
    Copy each qualifying AIND blob the cluster's mirror does not hold yet.

    A blob already on any partition is left to the daily backup, which also replaces a copy of the wrong
    size. Each missing blob is listed by its key, one request, to confirm it is in the bucket. Those that are
    go to one ``s5cmd run``, which prints a ``cp s3://... <path>`` line for each and records it in the ledger
    of blob copies, as the daily backup does.

    Parameters
    ----------
    content_ids : list of str, optional
        The content IDs to make sure of. Defaults to those currently qualifying for the AIND ephys pipeline.

    Returns
    -------
    int
        How many blobs were handed to s5cmd to copy.
    """
    # Imported here: both packages import this one, through the partitions spec, while they load.
    from ..dandiset import resolve_blob_path
    from ..queue._fetch_qualifying_aind_content_ids import _fetch_qualifying_aind_content_ids

    if content_ids is None:
        content_ids = _fetch_qualifying_aind_content_ids()

    blobs: list[tuple[str, pathlib.Path, datetime.datetime]] = []
    not_listed = not_in_bucket = 0
    for content_id in sorted(content_ids):
        check_started = datetime.datetime.now(tz=datetime.timezone.utc)
        blob_path = resolve_blob_path(content_id=content_id)
        if blob_path.is_file():
            continue
        key = f"blobs/{content_id[0:3]}/{content_id[3:6]}/{content_id}"
        try:
            s3_objects = list_s3_objects(prefix=key)
        except (urllib.error.URLError, TimeoutError, ConnectionError, xml.etree.ElementTree.ParseError) as error:
            print(f"[NOT LISTED] {key}: {error}", flush=True)
            not_listed += 1
            continue
        if not any(s3_object.key == key for s3_object in s3_objects):
            print(f"[NOT IN BUCKET] s3://{_BUCKET}/{key}", flush=True)
            not_in_bucket += 1
            continue
        blobs.append((key, blob_path, check_started))

    print(
        f"{len(content_ids)} qualifying AIND blobs: {len(blobs)} missing from the mirror to copy,"
        f" {not_in_bucket} not in the bucket, {not_listed} could not be listed",
        flush=True,
    )
    if blobs:
        copy_blobs(blobs, description="qualifying AIND assets missing from the mirror")
    copied = len(blobs)
    return copied
