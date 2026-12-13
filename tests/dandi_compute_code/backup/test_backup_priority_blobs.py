import datetime
import pathlib
import urllib.error

import pytest

from dandi_compute_code.backup import _priority_blobs, backup_priority_blobs
from dandi_compute_code.backup._checksums import S3Object

_HELD = "0aa11111-0000-0000-0000-000000000000"
_HELD_ELSEWHERE = "1bb22222-0000-0000-0000-000000000000"
_MISSING = "2cc33333-0000-0000-0000-000000000000"
_MISSING_HEX_HEAD = "acc44444-0000-0000-0000-000000000000"
_NOT_IN_BUCKET = "3dd55555-0000-0000-0000-000000000000"


@pytest.fixture
def blob_partitions_spec(tmp_path: pathlib.Path) -> dict[str, object]:
    """The conftest stand-in spec, with its mirror under tmp_path."""
    hex_digits = "0123456789abcdef"
    spec = {
        "mirror_root": str(tmp_path / "mirror"),
        "partitions": ["001", "002"],
        "blobs": {digit: "001" if digit.isdigit() else "002" for digit in hex_digits},
        "zarr": {digit: "001" if digit.isdigit() else "002" for digit in hex_digits},
        "not_in_bucket_grace_days": 183,
    }
    return spec


def _blob_path(tmp_path: pathlib.Path, partition: str, content_id: str) -> pathlib.Path:
    path = tmp_path / "mirror" / partition / "s3dandiarchive" / "blobs" / content_id[:3] / content_id[3:6] / content_id
    return path


@pytest.fixture
def bucket(monkeypatch):
    """Every content ID but _NOT_IN_BUCKET is in the bucket. Returns the keys listed and the blobs copied."""
    listed: list[str] = []
    copied: list[tuple[str, pathlib.Path]] = []

    def list_s3_objects(prefix):
        listed.append(prefix)
        objects = [] if _NOT_IN_BUCKET in prefix else [S3Object(key=prefix, size=5, etag="0" * 32)]
        return objects

    def copy_blobs(blobs, /, *, description):
        copied.extend((key, path) for key, path, _ in blobs)

    monkeypatch.setattr(_priority_blobs, "list_s3_objects", list_s3_objects)
    monkeypatch.setattr(_priority_blobs, "copy_blobs", copy_blobs)
    return listed, copied


@pytest.mark.ai_generated
def test_only_qualifying_blobs_missing_from_every_partition_are_copied(tmp_path, bucket, capsys):
    listed, copied = bucket
    for partition, content_id in (("001", _HELD), ("002", _HELD_ELSEWHERE)):
        path = _blob_path(tmp_path, partition, content_id)
        path.parent.mkdir(parents=True)
        path.write_bytes(b"x")

    count = backup_priority_blobs(content_ids=[_HELD, _HELD_ELSEWHERE, _MISSING, _MISSING_HEX_HEAD, _NOT_IN_BUCKET])

    expected_copies = [
        (f"blobs/2cc/333/{_MISSING}", _blob_path(tmp_path, "001", _MISSING)),
        (f"blobs/acc/444/{_MISSING_HEX_HEAD}", _blob_path(tmp_path, "002", _MISSING_HEX_HEAD)),
    ]
    assert copied == expected_copies
    assert count == 2
    assert listed == [
        f"blobs/2cc/333/{_MISSING}",
        f"blobs/3dd/555/{_NOT_IN_BUCKET}",
        f"blobs/acc/444/{_MISSING_HEX_HEAD}",
    ]
    output = capsys.readouterr().out
    assert f"[NOT IN BUCKET] s3://dandiarchive/blobs/3dd/555/{_NOT_IN_BUCKET}" in output
    assert "5 qualifying AIND blobs: 2 missing from the mirror to copy, 1 not in the bucket" in output


@pytest.mark.ai_generated
def test_nothing_missing_starts_no_copy(tmp_path, bucket):
    listed, copied = bucket
    path = _blob_path(tmp_path, "001", _HELD)
    path.parent.mkdir(parents=True)
    path.write_bytes(b"x")

    count = backup_priority_blobs(content_ids=[_HELD])

    assert (count, listed, copied) == (0, [], [])


@pytest.mark.ai_generated
def test_a_blob_that_cannot_be_listed_is_skipped(monkeypatch, bucket, capsys):
    _, copied = bucket

    def list_s3_objects(prefix):
        raise urllib.error.URLError("unreachable")

    monkeypatch.setattr(_priority_blobs, "list_s3_objects", list_s3_objects)

    count = backup_priority_blobs(content_ids=[_MISSING])

    assert (count, copied) == (0, [])
    assert f"[NOT LISTED] blobs/2cc/333/{_MISSING}" in capsys.readouterr().out


@pytest.mark.ai_generated
def test_qualifying_content_ids_are_fetched_by_default(monkeypatch, bucket):
    from dandi_compute_code.queue import _fetch_qualifying_aind_content_ids as fetch_module

    _, copied = bucket
    monkeypatch.setattr(fetch_module, "_fetch_qualifying_aind_content_ids", lambda: [_MISSING])

    count = backup_priority_blobs()

    assert count == 1
    assert [key for key, _ in copied] == [f"blobs/2cc/333/{_MISSING}"]


@pytest.mark.ai_generated
def test_each_blob_is_handed_on_with_when_it_was_found_missing(monkeypatch):
    handed: list[tuple[str, pathlib.Path, datetime.datetime]] = []

    def list_s3_objects(prefix):
        return [S3Object(key=prefix, size=5, etag="0" * 32)]

    def copy_blobs(blobs, /, *, description):
        handed.extend(blobs)

    monkeypatch.setattr(_priority_blobs, "list_s3_objects", list_s3_objects)
    monkeypatch.setattr(_priority_blobs, "copy_blobs", copy_blobs)
    before = datetime.datetime.now(tz=datetime.timezone.utc)

    backup_priority_blobs(content_ids=[_MISSING, _MISSING_HEX_HEAD])

    after = datetime.datetime.now(tz=datetime.timezone.utc)
    found_missing = [found for _, _, found in handed]
    assert len(found_missing) == 2
    assert before <= found_missing[0] <= found_missing[1] <= after
