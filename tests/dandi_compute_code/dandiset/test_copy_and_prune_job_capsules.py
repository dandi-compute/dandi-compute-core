"""Tests for copying job capsules into the archive and pruning them from the source, against a mocked API."""

import copy
import os
import pathlib
from unittest import mock

import pytest
import requests
from click.testing import CliRunner

from dandi_compute_code._cli import _dandicompute_group
from dandi_compute_code.dandiset import DandiArchiveClient, copy_job_capsules, prune_job_capsules

_SOURCE = "001697"
_TARGET = "001873"
_JOB_ID = "job-260624041e54"
_OTHER_JOB_ID = "job-260625aaaaaa"
_CAPSULE = f"derivatives/dandisets-000/dandiset-000409/sub-01/pipeline-aind+ephys/{_JOB_ID}"
_OTHER_CAPSULE = f"derivatives/dandisets-000/dandiset-000409/sub-01/pipeline-aind+ephys/{_OTHER_JOB_ID}"
_GROUP = "dandi_compute_code._cli._dandicompute_group"


class FakeArchive(DandiArchiveClient):
    """An in-memory stand-in for the DANDI API holding the draft assets of several Dandisets."""

    def __init__(self) -> None:
        super().__init__(token="fake")
        self.assets: dict[str, list[dict]] = {_SOURCE: [], _TARGET: []}
        self.zarrs: dict[str, dict] = {}
        self.deleted: list[tuple[str, list[str]]] = []
        self.created: list[tuple[str, str, dict]] = []
        self.zarr_copies: list[tuple[str, str, str]] = []
        self.dandiset_yaml_downloads = 0
        self.after_listing = None
        self._counter = 0

    def _new_id(self) -> str:
        self._counter += 1
        return f"asset-{self._counter:04d}"

    def add_blob(self, *, dandiset_id: str, path: str, blob_id: str, digests: dict | None = None) -> dict:
        asset = {
            "asset_id": self._new_id(),
            "path": path,
            "blob": blob_id,
            "zarr": None,
            "metadata": {"path": path, "digest": digests if digests is not None else {}},
        }
        self.assets[dandiset_id].append(asset)
        return asset

    def add_zarr(self, *, dandiset_id: str, path: str, zarr_id: str, checksum: str | None, status: str) -> dict:
        self.zarrs[zarr_id] = {"zarr_id": zarr_id, "checksum": checksum, "status": status, "dandiset": dandiset_id}
        asset = {"asset_id": self._new_id(), "path": path, "blob": None, "zarr": zarr_id, "metadata": {"path": path}}
        self.assets[dandiset_id].append(asset)
        return asset

    def list_job_assets(self, *, dandiset_id: str, job_id: str) -> list[dict]:
        listed = [copy.deepcopy(asset) for asset in self.assets[dandiset_id] if job_id in asset["path"].split("/")[:-1]]
        if self.after_listing is not None and dandiset_id == _TARGET:
            self.after_listing()
        return listed

    def get_zarr(self, zarr_id: str, /) -> dict:
        return dict(self.zarrs[zarr_id])

    def create_blob_asset(self, *, dandiset_id: str, blob_id: str, metadata: dict) -> dict:
        self.created.append((dandiset_id, blob_id, metadata))
        return self.add_blob(
            dandiset_id=dandiset_id, path=metadata["path"], blob_id=blob_id, digests=metadata.get("digest")
        )

    def delete_assets(self, *, dandiset_id: str, asset_ids: list[str]) -> list[str]:
        self.deleted.append((dandiset_id, list(asset_ids)))
        present = {asset["asset_id"] for asset in self.assets[dandiset_id]}
        removed = [asset_id for asset_id in asset_ids if asset_id in present]
        self.assets[dandiset_id] = [asset for asset in self.assets[dandiset_id] if asset["asset_id"] not in removed]
        return removed

    def download_dandiset_yaml(self, *, dandiset_id: str, directory: pathlib.Path) -> pathlib.Path:
        self.dandiset_yaml_downloads += 1
        path = directory / dandiset_id / "dandiset.yaml"
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text("identifier: DANDI:001873\n")
        return path

    def copy_zarr_asset(
        self,
        *,
        source_dandiset_id: str,
        target_dandiset_id: str,
        path: str,
        dandiset_yaml: pathlib.Path,
        working_directory: pathlib.Path,
    ) -> None:
        self.zarr_copies.append((source_dandiset_id, target_dandiset_id, path))
        source = next(asset for asset in self.assets[source_dandiset_id] if asset["path"] == path)
        source_zarr = self.zarrs[source["zarr"]]
        self.add_zarr(
            dandiset_id=target_dandiset_id,
            path=path,
            zarr_id=f"{source['zarr']}-copy",
            checksum=source_zarr["checksum"],
            status="Complete",
        )


def _paths(archive: FakeArchive, dandiset_id: str) -> set[str]:
    paths = {asset["path"] for asset in archive.assets[dandiset_id]}
    return paths


@pytest.fixture
def archive() -> FakeArchive:
    """A source capsule of two blobs, nothing in the target yet."""
    fake = FakeArchive()
    fake.add_blob(
        dandiset_id=_SOURCE,
        path=f"{_CAPSULE}/code/submit.sh",
        blob_id="blob-submit",
        digests={"dandi:sha2-256": "sha-submit", "dandi:dandi-etag": "etag-submit"},
    )
    fake.add_blob(
        dandiset_id=_SOURCE,
        path=f"{_CAPSULE}/logs/run.log",
        blob_id="blob-log",
        digests={"dandi:sha2-256": "sha-log", "dandi:dandi-etag": "etag-log"},
    )
    return fake


@pytest.mark.ai_generated
def test_copy_reuses_blobs_and_leaves_source(archive: FakeArchive, base_directory: pathlib.Path) -> None:
    source_before = copy.deepcopy(archive.assets[_SOURCE])

    (report,) = copy_job_capsules(job_ids=[_JOB_ID], base_directory=base_directory, client=archive)

    assert report.failed is False
    assert report.capsule_path == _CAPSULE
    assert sorted(report.copied) == [f"{_CAPSULE}/code/submit.sh", f"{_CAPSULE}/logs/run.log"]
    assert [(dandiset_id, blob_id) for dandiset_id, blob_id, _ in archive.created] == [
        (_TARGET, "blob-submit"),
        (_TARGET, "blob-log"),
    ]
    assert archive.assets[_SOURCE] == source_before
    assert archive.deleted == []


@pytest.mark.ai_generated
def test_copy_is_idempotent_and_completes_half_copied(archive: FakeArchive, base_directory: pathlib.Path) -> None:
    archive.add_blob(dandiset_id=_TARGET, path=f"{_CAPSULE}/code/submit.sh", blob_id="blob-submit")

    (first,) = copy_job_capsules(job_ids=[_JOB_ID], base_directory=base_directory, client=archive)
    (second,) = copy_job_capsules(job_ids=[_JOB_ID], base_directory=base_directory, client=archive)

    assert first.copied == [f"{_CAPSULE}/logs/run.log"]
    assert first.skipped == [f"{_CAPSULE}/code/submit.sh"]
    assert second.copied == []
    assert sorted(second.skipped) == [f"{_CAPSULE}/code/submit.sh", f"{_CAPSULE}/logs/run.log"]


@pytest.mark.ai_generated
def test_copy_reports_conflict_without_overwriting(archive: FakeArchive, base_directory: pathlib.Path) -> None:
    archive.add_blob(
        dandiset_id=_TARGET,
        path=f"{_CAPSULE}/code/submit.sh",
        blob_id="blob-other",
        digests={"dandi:sha2-256": "sha-other"},
    )

    (report,) = copy_job_capsules(job_ids=[_JOB_ID], base_directory=base_directory, client=archive)

    assert report.failed is True
    assert list(report.conflicts) == [f"{_CAPSULE}/code/submit.sh"]
    assert "digest mismatch" in report.conflicts[f"{_CAPSULE}/code/submit.sh"]
    assert report.copied == [f"{_CAPSULE}/logs/run.log"]
    assert [asset["blob"] for asset in archive.assets[_TARGET] if asset["path"].endswith("submit.sh")] == ["blob-other"]


@pytest.mark.ai_generated
def test_copy_falls_back_to_transfer_for_zarrs_and_reads_dandiset_yaml_once(
    archive: FakeArchive, base_directory: pathlib.Path
) -> None:
    archive.add_zarr(
        dandiset_id=_SOURCE, path=f"{_CAPSULE}/derivatives/a.zarr", zarr_id="z1", checksum="c1", status="Complete"
    )
    archive.add_zarr(
        dandiset_id=_SOURCE,
        path=f"{_OTHER_CAPSULE}/derivatives/b.zarr",
        zarr_id="z2",
        checksum="c2",
        status="Complete",
    )

    reports = copy_job_capsules(
        job_ids=[_JOB_ID, _OTHER_JOB_ID], workers=2, base_directory=base_directory, client=archive
    )

    assert [report.failed for report in reports] == [False, False]
    assert sorted(path for _, _, path in archive.zarr_copies) == [
        f"{_CAPSULE}/derivatives/a.zarr",
        f"{_OTHER_CAPSULE}/derivatives/b.zarr",
    ]
    assert archive.dandiset_yaml_downloads == 1
    assert all(blob_id != "z1" for _, blob_id, _ in archive.created)


@pytest.mark.ai_generated
def test_copy_isolates_failures_per_capsule(archive: FakeArchive, base_directory: pathlib.Path) -> None:
    reports = copy_job_capsules(job_ids=["job-260101ffffff", _JOB_ID], base_directory=base_directory, client=archive)

    assert [report.failed for report in reports] == [True, False]
    assert "neither" in reports[0].errors["(capsule)"]
    assert len(reports[1].copied) == 2


@pytest.mark.ai_generated
def test_prune_deletes_verified_capsule(archive: FakeArchive, base_directory: pathlib.Path) -> None:
    copy_job_capsules(job_ids=[_JOB_ID], base_directory=base_directory, client=archive)
    target_before = copy.deepcopy(archive.assets[_TARGET])

    (report,) = prune_job_capsules(job_ids=[_JOB_ID], client=archive)

    assert report.failed is False
    assert sorted(report.deleted) == [f"{_CAPSULE}/code/submit.sh", f"{_CAPSULE}/logs/run.log"]
    assert _paths(archive, _SOURCE) == set()
    assert archive.assets[_TARGET] == target_before
    assert [dandiset_id for dandiset_id, _ in archive.deleted] == [_SOURCE]


@pytest.mark.ai_generated
def test_prune_accepts_separately_uploaded_blob_with_same_digest(archive: FakeArchive) -> None:
    archive.add_blob(
        dandiset_id=_TARGET,
        path=f"{_CAPSULE}/code/submit.sh",
        blob_id="blob-reuploaded",
        digests={"dandi:sha2-256": "sha-submit"},
    )
    archive.add_blob(
        dandiset_id=_TARGET,
        path=f"{_CAPSULE}/logs/run.log",
        blob_id="blob-reuploaded-2",
        digests={"dandi:dandi-etag": "etag-log"},
    )

    (report,) = prune_job_capsules(job_ids=[_JOB_ID], client=archive)

    assert report.failed is False
    assert _paths(archive, _SOURCE) == set()


@pytest.mark.ai_generated
@pytest.mark.parametrize(
    ("make_target", "expected_reason"),
    [
        pytest.param(lambda fake: None, "missing from 001873", id="asset_missing"),
        pytest.param(
            lambda fake: fake.add_blob(
                dandiset_id=_TARGET,
                path=f"{_CAPSULE}/data.bin",
                blob_id="blob-other",
                digests={"dandi:sha2-256": "sha-other", "dandi:dandi-etag": "etag-data"},
            ),
            "digest mismatch",
            id="digest_mismatch",
        ),
        pytest.param(
            lambda fake: fake.add_blob(dandiset_id=_TARGET, path=f"{_CAPSULE}/data.bin", blob_id="blob-other"),
            "no digest recorded on both",
            id="no_digest_to_compare",
        ),
        pytest.param(
            lambda fake: fake.add_zarr(
                dandiset_id=_TARGET, path=f"{_CAPSULE}/data.bin", zarr_id="zt", checksum="c", status="Complete"
            ),
            "the source is a blob but the target is a Zarr",
            id="blob_replaced_by_zarr",
        ),
    ],
)
def test_prune_refuses_unconfirmed_blob(make_target, expected_reason: str) -> None:
    fake = FakeArchive()
    fake.add_blob(
        dandiset_id=_SOURCE,
        path=f"{_CAPSULE}/data.bin",
        blob_id="blob-data",
        digests={"dandi:sha2-256": "sha-data", "dandi:dandi-etag": "etag-data"},
    )
    make_target(fake)
    source_before = copy.deepcopy(fake.assets[_SOURCE])

    (report,) = prune_job_capsules(job_ids=[_JOB_ID], client=fake)

    assert report.failed is True
    assert expected_reason in report.failures[f"{_CAPSULE}/data.bin"]
    assert fake.deleted == []
    assert fake.assets[_SOURCE] == source_before


@pytest.mark.ai_generated
@pytest.mark.parametrize(
    ("target_checksum", "target_status", "expected_reason"),
    [
        pytest.param("different", "Complete", "Zarr checksum mismatch", id="zarr_checksum_mismatch"),
        pytest.param(None, "Pending", "upload is incomplete", id="zarr_pending"),
        pytest.param("same", "Ingesting", "upload is incomplete", id="zarr_ingesting"),
        pytest.param("same", "Uploaded", "upload is incomplete", id="zarr_uploaded_not_complete"),
    ],
)
def test_prune_refuses_unconfirmed_zarr(target_checksum: str | None, target_status: str, expected_reason: str) -> None:
    fake = FakeArchive()
    path = f"{_CAPSULE}/derivatives/out.zarr"
    fake.add_zarr(dandiset_id=_SOURCE, path=path, zarr_id="zs", checksum="same", status="Complete")
    fake.add_zarr(dandiset_id=_TARGET, path=path, zarr_id="zt", checksum=target_checksum, status=target_status)

    (report,) = prune_job_capsules(job_ids=[_JOB_ID], client=fake)

    assert report.failed is True
    assert expected_reason in report.failures[path]
    assert fake.deleted == []


@pytest.mark.ai_generated
def test_prune_accepts_complete_zarr_with_same_checksum() -> None:
    fake = FakeArchive()
    path = f"{_CAPSULE}/derivatives/out.zarr"
    fake.add_zarr(dandiset_id=_SOURCE, path=path, zarr_id="zs", checksum="same", status="Complete")
    fake.add_zarr(dandiset_id=_TARGET, path=path, zarr_id="zt", checksum="same", status="Complete")

    (report,) = prune_job_capsules(job_ids=[_JOB_ID], client=fake)

    assert report.failed is False
    assert report.deleted == [path]


@pytest.mark.ai_generated
def test_prune_one_bad_asset_deletes_nothing_from_capsule(archive: FakeArchive) -> None:
    archive.add_blob(dandiset_id=_TARGET, path=f"{_CAPSULE}/code/submit.sh", blob_id="blob-submit")
    source_before = copy.deepcopy(archive.assets[_SOURCE])

    (report,) = prune_job_capsules(job_ids=[_JOB_ID], client=archive)

    assert report.failed is True
    assert report.failures == {f"{_CAPSULE}/logs/run.log": "missing from 001873"}
    assert report.deleted == []
    assert archive.deleted == []
    assert archive.assets[_SOURCE] == source_before


@pytest.mark.ai_generated
def test_prune_never_deletes_an_asset_added_after_the_check(archive: FakeArchive, base_directory: pathlib.Path) -> None:
    copy_job_capsules(job_ids=[_JOB_ID], base_directory=base_directory, client=archive)
    late_path = f"{_CAPSULE}/logs/late.log"
    archive.after_listing = lambda: archive.add_blob(dandiset_id=_SOURCE, path=late_path, blob_id="blob-late")

    (report,) = prune_job_capsules(job_ids=[_JOB_ID], client=archive)

    late_ids = [asset["asset_id"] for asset in archive.assets[_SOURCE] if asset["path"] == late_path]
    assert len(late_ids) == 1
    ((dandiset_id, deleted_ids),) = archive.deleted
    assert dandiset_id == _SOURCE
    assert late_ids[0] not in deleted_ids
    assert _paths(archive, _SOURCE) == {late_path}
    assert late_path not in report.deleted


@pytest.mark.ai_generated
def test_prune_reports_an_asset_replaced_after_the_check(archive: FakeArchive, base_directory: pathlib.Path) -> None:
    copy_job_capsules(job_ids=[_JOB_ID], base_directory=base_directory, client=archive)
    replaced_path = f"{_CAPSULE}/logs/run.log"

    def replace() -> None:
        archive.assets[_SOURCE] = [asset for asset in archive.assets[_SOURCE] if asset["path"] != replaced_path]
        archive.add_blob(dandiset_id=_SOURCE, path=replaced_path, blob_id="blob-new")

    archive.after_listing = replace

    (report,) = prune_job_capsules(job_ids=[_JOB_ID], client=archive)

    assert report.failed is True
    assert report.not_deleted == [replaced_path]
    assert [asset["blob"] for asset in archive.assets[_SOURCE]] == ["blob-new"]


@pytest.mark.ai_generated
@pytest.mark.parametrize("function", [prune_job_capsules, copy_job_capsules])
def test_same_source_and_target_dandiset_is_refused(archive: FakeArchive, function) -> None:
    with pytest.raises(ValueError, match="both 001697"):
        function(job_ids=[_JOB_ID], source_dandiset_id=_SOURCE, target_dandiset_id=_SOURCE, client=archive)

    assert archive.deleted == []
    assert archive.created == []


@pytest.mark.ai_generated
def test_prune_dry_run_deletes_nothing(archive: FakeArchive, base_directory: pathlib.Path) -> None:
    copy_job_capsules(job_ids=[_JOB_ID], base_directory=base_directory, client=archive)

    (report,) = prune_job_capsules(job_ids=[_JOB_ID], dry_run=True, client=archive)

    assert report.failed is False
    assert sorted(report.verified) == [f"{_CAPSULE}/code/submit.sh", f"{_CAPSULE}/logs/run.log"]
    assert archive.deleted == []
    assert len(archive.assets[_SOURCE]) == 2


@pytest.mark.ai_generated
def test_prune_of_capsule_already_gone_from_source_is_not_a_failure(archive: FakeArchive) -> None:
    for asset in archive.assets[_SOURCE]:
        archive.assets[_TARGET].append(dict(asset))
    archive.assets[_SOURCE] = []

    (report,) = prune_job_capsules(job_ids=[_JOB_ID], client=archive)

    assert report.failed is False
    assert report.note == "already absent from 001697"
    assert archive.deleted == []


@pytest.mark.ai_generated
@pytest.mark.parametrize("command", ["copy", "prune"])
def test_cli_refuses_same_source_and_target(command: str) -> None:
    runner = CliRunner()

    with mock.patch.dict(os.environ, {"DANDI_API_KEY": "test-key", "DANDI_DEVEL": "1"}):
        result = runner.invoke(
            _dandicompute_group,
            ["archive", command, "--job", "260624041e54", "--dandiset-id", _SOURCE, "--archive-dandiset-id", _SOURCE],
        )

    assert result.exit_code == 2
    assert "must differ" in result.output


@pytest.mark.ai_generated
def test_cli_prune_dry_run_reports_and_exits_nonzero_on_failure(archive: FakeArchive) -> None:
    archive.add_blob(dandiset_id=_TARGET, path=f"{_CAPSULE}/code/submit.sh", blob_id="blob-submit")
    runner = CliRunner()

    with mock.patch(
        f"{_GROUP}.prune_job_capsules", side_effect=lambda **kwargs: prune_job_capsules(**kwargs, client=archive)
    ):
        result = runner.invoke(_dandicompute_group, ["archive", "prune", "--job", "260624041e54", "--dry-run"])

    assert result.exit_code == 1
    assert "FAIL, nothing deleted" in result.output
    assert f"{_CAPSULE}/logs/run.log: missing from 001873" in result.output
    assert archive.deleted == []


@pytest.mark.ai_generated
def test_cli_copy_summarizes_each_capsule(archive: FakeArchive, base_directory: pathlib.Path) -> None:
    runner = CliRunner()

    with (
        mock.patch.dict(os.environ, {"DANDI_API_KEY": "test-key", "DANDI_DEVEL": "1"}),
        mock.patch(
            f"{_GROUP}.copy_job_capsules", side_effect=lambda **kwargs: copy_job_capsules(**kwargs, client=archive)
        ),
    ):
        result = runner.invoke(
            _dandicompute_group,
            ["archive", "copy", "--job", "260624041e54", "--workers", "2", "--base", str(base_directory)],
        )

    assert result.exit_code == 0, result.output
    assert "copied 2, skipped 0, conflicts 0, errors 0" in result.output
    assert "Copied 1 of 1 capsule(s)" in result.output


@pytest.mark.ai_generated
def test_client_deletes_by_explicit_ids_with_per_asset_fallback() -> None:
    client = DandiArchiveClient(api_url="https://example.org/api", token="t")
    calls: list[tuple[str, str, dict | None]] = []

    def request(method: str, url: str, params=None, json=None, timeout=None):
        calls.append((method, url, json))
        response = mock.Mock(spec=requests.Response)
        response.status_code = 404 if url.endswith("bulk-delete/") or url.endswith("/gone/") else 200
        response.raise_for_status = mock.Mock()
        return response

    with mock.patch.object(requests.Session, "request", side_effect=request):
        deleted = client.delete_assets(dandiset_id=_SOURCE, asset_ids=["a1", "gone"])

    assert deleted == ["a1"]
    assert calls[0] == (
        "POST",
        f"https://example.org/api/dandisets/{_SOURCE}/versions/draft/assets/bulk-delete/",
        {"asset_ids": ["a1", "gone"]},
    )
    assert [(method, url) for method, url, _ in calls[2:]] == [
        ("DELETE", f"https://example.org/api/dandisets/{_SOURCE}/versions/draft/assets/a1/"),
        ("DELETE", f"https://example.org/api/dandisets/{_SOURCE}/versions/draft/assets/gone/"),
    ]
    assert all(_TARGET not in url for _, url, _ in calls)


@pytest.mark.ai_generated
def test_client_lists_only_paths_under_an_exact_job_directory() -> None:
    client = DandiArchiveClient(api_url="https://example.org/api", token="t")
    pages = [
        {
            "results": [
                {"asset_id": "1", "path": f"{_CAPSULE}/code/submit.sh", "blob": "b", "zarr": None, "metadata": {}},
                {"asset_id": "2", "path": f"{_CAPSULE}-2/code/submit.sh", "blob": "b", "zarr": None, "metadata": {}},
            ],
            "next": "https://example.org/api/next-page",
        },
        {
            "results": [
                {"asset_id": "3", "path": f"{_CAPSULE.upper()}/x", "blob": "b", "zarr": None, "metadata": {}},
            ],
            "next": None,
        },
    ]

    def request(method: str, url: str, params=None, json=None, timeout=None):
        response = mock.Mock(spec=requests.Response)
        response.status_code = 200
        response.json.return_value = pages.pop(0)
        return response

    with mock.patch.object(requests.Session, "request", side_effect=request) as mock_request:
        assets = client.list_job_assets(dandiset_id=_SOURCE, job_id=_JOB_ID)

    assert [asset["asset_id"] for asset in assets] == ["1"]
    assert mock_request.call_args_list[0].kwargs["params"]["glob"] == f"*/{_JOB_ID}/*"
