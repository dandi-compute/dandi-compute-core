"""
The blob mirror reads the backup's ``partitions.json``, which ships with the package.

The shared ``partitions_spec_path`` fixture puts a stand-in spec in its place for every test.
"""

import json
import pathlib

import pytest

from dandi_compute_code.dandiset import _blob_mirror


@pytest.mark.ai_generated
def test_load_partitions_spec_reads_the_spec_in_place(
    partitions_spec_path: pathlib.Path, blob_partitions_spec: dict[str, object]
) -> None:
    spec = _blob_mirror._load_partitions_spec()

    assert spec == blob_partitions_spec


@pytest.mark.ai_generated
def test_load_partitions_spec_is_read_once(partitions_spec_path: pathlib.Path) -> None:
    first_spec = _blob_mirror._load_partitions_spec()
    partitions_spec_path.write_text(json.dumps({"changed": True}))

    second_spec = _blob_mirror._load_partitions_spec()

    assert second_spec == first_spec


@pytest.mark.ai_generated
def test_packaged_partitions_spec_assigns_every_head(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.undo()
    _blob_mirror._load_partitions_spec.cache_clear()
    packaged_path = pathlib.Path(str(_blob_mirror._PARTITIONS_SPEC_PATH))

    spec = json.loads(packaged_path.read_text())

    assert sorted(spec["blobs"]) == list("0123456789abcdef")
    assert set(spec["blobs"].values()) <= set(spec["partitions"])
