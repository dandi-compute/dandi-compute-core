"""The specification of an LFP job as a capsule of generic-stamped-capsule, which the `capsule` extra provides."""

import json
import pathlib
import re

import pytest

generic_stamped_capsule = pytest.importorskip("generic_stamped_capsule")

from dandi_compute_code.lfp_pipeline import (  # noqa: E402
    build_lfp_capsule_specification,
    build_lfp_job_hash,
    write_lfp_capsule_specification,
)

DANDISET_ID = "001849"
SHA256 = "879277af14b6557716de7a47ce70dcca7b60b4f282b08148de919521f02883d0"
CONTENT_ID = "048d1ee9-83b7-491f-8f02-1ca615b1d455"
BLOB_URL = f"https://dandiarchive.s3.amazonaws.com/blobs/048/d1e/{CONTENT_ID}"
# The record of the repository's end-to-end example in its Dandiset's assets.jsonld.
ASSET = {
    "path": "sourcedata/aind-sample.nwb",
    "contentSize": 580204232,
    "contentUrl": [
        "https://api.dandiarchive.org/api/assets/7c1e2502-b7ba-4269-afb3-9a1dd431c767/download/",
        BLOB_URL,
    ],
    "digest": {"dandi:dandi-etag": "687c20b03cc7cf6c3c88f76eaf9f2001-9", "dandi:sha2-256": SHA256},
    "encodingFormat": "application/x-nwb",
}
INPUT_PATH = f"sourcedata/{DANDISET_ID}/sourcedata/aind-sample.nwb"


@pytest.mark.ai_generated
def test_the_specification_runs_the_pipeline_on_the_minted_asset() -> None:
    specification = build_lfp_capsule_specification(asset=ASSET, dandiset_id=DANDISET_ID, pipeline_version="v0.4.0")

    assert specification["container"] == {
        "name": "dandi-compute-lfp",
        "image": "docker://ghcr.io/dandi-compute/dandi-compute-lfp:v0.4.0",
        "options": ["--cleanenv"],
    }
    assert specification["run"]["command"] == [
        "python",
        "-m",
        "dandi_compute_code.lfp_pipeline",
        "--input",
        INPUT_PATH,
        "--output",
        "derivatives/nwb/aind-sample_desc-lfp_ecephys.nwb",
        "--params",
        "default",
    ]
    assert specification["run"]["outputs"] == ["derivatives/nwb"]
    assert specification["run"]["code"] == ["name-default.json"]
    assert specification["sources"] == [
        {
            "name": DANDISET_ID,
            "manifest": "asset.urls.jsonl",
            "url": f"https://dandiarchive.org/dandiset/{DANDISET_ID}/",
        },
    ]


@pytest.mark.ai_generated
@pytest.mark.parametrize(
    ("download", "stream", "fetch"),
    [(False, "mount", []), (True, "adapter", [INPUT_PATH])],
    ids=["streamed through the mount", "downloaded whole"],
)
def test_the_asset_is_streamed_or_downloaded_whole(download: bool, stream: str, fetch: list[str]) -> None:
    specification = build_lfp_capsule_specification(
        asset=ASSET,
        dandiset_id=DANDISET_ID,
        pipeline_version="v0.4.0",
        download=download,
    )

    assert (specification["run"]["stream"], specification["run"]["fetch"]) == (stream, fetch)


@pytest.mark.ai_generated
def test_the_specification_records_the_provenance_of_a_prepared_job() -> None:
    specification = build_lfp_capsule_specification(asset=ASSET, dandiset_id=DANDISET_ID, pipeline_version="v0.4.0")

    provenance = specification["dataset_description"]["DandiCompute"]
    job_hash = build_lfp_job_hash(
        dandiset_id=DANDISET_ID,
        within_dandiset_path=ASSET["path"],
        bidsy_version="v0.4.0",
        params_id="2f6768c",
        content_id=CONTENT_ID,
    )
    assert re.fullmatch(rf"job-\d{{6}}{job_hash}", provenance.pop("job_id")) is not None
    assert provenance == {
        "dandiset_id": DANDISET_ID,
        "within_dandiset_path": "sourcedata/aind-sample.nwb",
        "content_id": CONTENT_ID,
        "pipeline": "lfp",
        "version": "v0.4.0",
        "codebase": provenance["codebase"],
        "params": "2f6768c",
        "config": "",
        "params_key": "default",
    }
    names = [entry["Name"] for entry in specification["dataset_description"]["GeneratedBy"]]
    assert names == ["DANDI Compute: LFP Pipeline", "DANDI Compute: Code"]


@pytest.mark.ai_generated
def test_the_written_specification_is_one_of_generic_stamped_capsule(tmp_path: pathlib.Path) -> None:
    specification_file_path = write_lfp_capsule_specification(
        directory=tmp_path / "operation",
        asset=ASSET,
        dandiset_id=DANDISET_ID,
        pipeline_version="v0.4.0",
        job_id="job-261219abcdef",
    )

    spec = generic_stamped_capsule.load_spec(specification_file_path)
    assert spec.name == "lfp"
    assert spec.inputs == ["code/name-default.json", f"sourcedata/{DANDISET_ID}"]
    assert spec.operation.outputs == ("derivatives/nwb",)
    assert spec.dataset_description["DandiCompute"]["job_id"] == "job-261219abcdef"
    assert spec.operation.time_limit_minutes == 0
    assert sorted(path.name for path in specification_file_path.parent.iterdir()) == [
        "asset.urls.jsonl",
        "capsule.toml",
        "name-default.json",
    ]

    # The source is the one asset, minted by its key of its SHA-256 and its size, without a download.
    plan = generic_stamped_capsule.plan_source(source=spec.sources[0], base=spec.directory)
    assert plan.manifest.records == [
        generic_stamped_capsule.Record(
            path="sourcedata/aind-sample.nwb",
            urls=(BLOB_URL,),
            size=580204232,
            algorithm="sha256",
            digest=SHA256,
        ),
    ]
    assert json.loads((spec.directory / "asset.urls.jsonl").read_text())["sha256"] == SHA256


@pytest.mark.ai_generated
def test_an_asset_without_a_sha256_is_keyed_by_its_url(tmp_path: pathlib.Path) -> None:
    asset = {**ASSET, "digest": {"dandi:dandi-etag": "687c20b03cc7cf6c3c88f76eaf9f2001-9"}}

    specification_file_path = write_lfp_capsule_specification(
        directory=tmp_path,
        asset=asset,
        dandiset_id=DANDISET_ID,
        pipeline_version="v0.4.0",
    )

    record = json.loads((specification_file_path.parent / "asset.urls.jsonl").read_text())
    assert record == {"path": "sourcedata/aind-sample.nwb", "url": BLOB_URL, "size": 580204232}


@pytest.mark.ai_generated
def test_an_asset_without_a_blob_cannot_be_one_record() -> None:
    zarr_asset = {**ASSET, "contentUrl": ["https://dandiarchive.s3.amazonaws.com/zarr/0a1b2c3d/"]}

    with pytest.raises(ValueError, match="has no blob"):
        build_lfp_capsule_specification(asset=zarr_asset, dandiset_id=DANDISET_ID, pipeline_version="v0.4.0")
