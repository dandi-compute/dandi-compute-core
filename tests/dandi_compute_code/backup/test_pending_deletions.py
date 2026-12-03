import datetime
import pathlib

import pytest

from dandi_compute_code.backup import report_pending_deletions

_KEY = "blobs/abc/def/abcdef00-0000-0000-0000-000000000000"


def _write_record(*, path: pathlib.Path, missing_days_ago: float, blob_path: pathlib.Path) -> None:
    moment = datetime.datetime.now(tz=datetime.timezone.utc) - datetime.timedelta(days=missing_days_ago)
    path.write_text(
        "time\tevent\tkey\tpath\tjob\n" f"{moment.strftime('%Y-%m-%dT%H:%M:%SZ')}\tmissing\t{_KEY}\t{blob_path}\t1_10\n"
    )


@pytest.mark.ai_generated
@pytest.mark.parametrize(("missing_days_ago", "expected_status"), [(10.0, 0), (200.0, 1)])
def test_report_pending_deletions_flags_overdue_blobs(
    missing_days_ago: float, expected_status: int, tmp_path: pathlib.Path
) -> None:
    record_path = tmp_path / "not_in_bucket.tsv"
    _write_record(path=record_path, missing_days_ago=missing_days_ago, blob_path=tmp_path / "blob")

    status = report_pending_deletions(record_path=record_path, grace_days=183.0, overdue_days=7.0)

    assert status == expected_status


@pytest.mark.ai_generated
def test_report_pending_deletions_summarizes_and_lists(tmp_path: pathlib.Path, capsys: pytest.CaptureFixture) -> None:
    blob_path = tmp_path / "blob"
    blob_path.write_bytes(b"x" * 2048)
    record_path = tmp_path / "not_in_bucket.tsv"
    _write_record(path=record_path, missing_days_ago=10.0, blob_path=blob_path)

    status = report_pending_deletions(record_path=record_path, list_directory=tmp_path)

    assert status == 0
    assert capsys.readouterr().out.startswith("Not in bucket:")
    listed = (tmp_path / "blobs-not-in-bucket.tsv").read_text().splitlines()
    assert listed[1].split("\t")[:3] == [_KEY, "002", "2048"]


@pytest.mark.ai_generated
def test_report_pending_deletions_without_a_record(tmp_path: pathlib.Path, capsys: pytest.CaptureFixture) -> None:
    status = report_pending_deletions(record_path=tmp_path / "missing.tsv")

    assert status == 0
    assert "no record yet" in capsys.readouterr().out


@pytest.mark.ai_generated
@pytest.mark.parametrize(
    ("record_name", "expected_status", "expected_output"),
    [
        ("not_in_bucket.tsv", 0, "No blob found missing from the bucket yet"),
        ("absent/not_in_bucket.tsv", 2, "Could not read the record"),
    ],
)
def test_report_pending_deletions_overdue_check_without_a_record(
    record_name: str, expected_status: int, expected_output: str, tmp_path: pathlib.Path, capsys: pytest.CaptureFixture
) -> None:
    status = report_pending_deletions(record_path=tmp_path / record_name, overdue_days=7.0)

    assert status == expected_status
    assert expected_output in capsys.readouterr().out
