"""
Unit tests for move_job_capsule.
"""

import os
import pathlib
from unittest import mock

import pytest

from dandi_compute_code.dandiset import move_job_capsule

_SOURCE_DANDISET_ID = "001697"
_TARGET_DANDISET_ID = "001873"
_EXAMPLE_CAPSULE_PATH = (
    "derivatives/dandisets-000/dandiset-000409/sub-mouse01/pipeline-aind+ephys/"
    "version-v1.0_codebase-v0.3.0_params-default_config-abc123"
)


def _make_run_side_effect(
    *, upload_returncode: int = 0, upload_stdout: str = "", remote_target_paths: set | None = None
):
    """
    Build a subprocess.run side effect that materializes the downloaded trees.

    When *remote_target_paths* is given, it stands in for the target Dandiset's assets. An upload
    adds every capsule file to it, skipping those already there as ``--existing refresh`` would.
    """

    def _side_effect(command: list, **kwargs: object) -> mock.MagicMock:
        result = mock.MagicMock()
        result.returncode = 0
        result.stdout = ""
        result.stderr = ""
        cwd = pathlib.Path(str(kwargs.get("cwd", ".")))
        if command[:3] == ["dandi", "download", "--preserve-tree"]:
            url = command[-1]
            _, relative = url.split(f"/{_SOURCE_DANDISET_ID}/", 1)
            capsule_dir = cwd / _SOURCE_DANDISET_ID / relative.strip("/")
            (capsule_dir / "code").mkdir(parents=True, exist_ok=True)
            (capsule_dir / "code" / "submit.sh").write_text("#!/bin/bash\n")
            (cwd / _SOURCE_DANDISET_ID / "dandiset.yaml").write_text("identifier: DANDI:001697\n")
        elif command[:4] == ["dandi", "download", "--download", "dandiset.yaml"]:
            (cwd / _TARGET_DANDISET_ID).mkdir(parents=True, exist_ok=True)
            (cwd / _TARGET_DANDISET_ID / "dandiset.yaml").write_text("identifier: DANDI:001873\n")
        elif command[:2] == ["dandi", "upload"]:
            result.returncode = upload_returncode
            result.stdout = upload_stdout
            if remote_target_paths is not None and upload_returncode == 0:
                capsule_dir = cwd / command[-1]
                local_paths = {path.relative_to(cwd).as_posix() for path in capsule_dir.rglob("*") if path.is_file()}
                remote_target_paths.update(local_paths)
        return result

    return _side_effect


@pytest.mark.ai_generated
def test_move_job_capsule_raises_without_dandi_api_key(tmp_path: pathlib.Path) -> None:
    """move_job_capsule raises RuntimeError when DANDI_API_KEY is not set."""
    env_without_key = {k: v for k, v in os.environ.items() if k != "DANDI_API_KEY"}
    with mock.patch.dict(os.environ, env_without_key, clear=True):
        with pytest.raises(RuntimeError, match="DANDI_API_KEY"):
            move_job_capsule(capsule_path=_EXAMPLE_CAPSULE_PATH)


@pytest.mark.ai_generated
def test_move_job_capsule_downloads_source_with_preserve_tree(tmp_path: pathlib.Path) -> None:
    """move_job_capsule downloads the source capsule with --preserve-tree."""
    scratch = tmp_path / "scratch"
    scratch.mkdir()

    with (
        mock.patch.dict(os.environ, {"DANDI_API_KEY": "test-key"}),
        mock.patch(
            "dandi_compute_code.dandiset._move_job_capsule.tempfile.mkdtemp",
            return_value=str(scratch),
        ),
        mock.patch("dandi_compute_code.dandiset._move_job_capsule.subprocess.run") as mock_run,
        mock.patch("dandi_compute_code.dandiset._move_job_capsule.shutil.rmtree"),
    ):
        mock_run.side_effect = _make_run_side_effect()
        move_job_capsule(capsule_path=_EXAMPLE_CAPSULE_PATH)

    expected_url = f"dandi://dandi/{_SOURCE_DANDISET_ID}/{_EXAMPLE_CAPSULE_PATH}/"
    download_call = mock_run.call_args_list[0]
    assert download_call.args[0] == ["dandi", "download", "--preserve-tree", expected_url]
    assert download_call.kwargs.get("cwd") == scratch


@pytest.mark.ai_generated
def test_move_job_capsule_downloads_target_dandiset_yaml(tmp_path: pathlib.Path) -> None:
    """move_job_capsule fetches only the target dandiset.yaml before uploading."""
    scratch = tmp_path / "scratch"
    scratch.mkdir()

    with (
        mock.patch.dict(os.environ, {"DANDI_API_KEY": "test-key"}),
        mock.patch(
            "dandi_compute_code.dandiset._move_job_capsule.tempfile.mkdtemp",
            return_value=str(scratch),
        ),
        mock.patch("dandi_compute_code.dandiset._move_job_capsule.subprocess.run") as mock_run,
        mock.patch("dandi_compute_code.dandiset._move_job_capsule.shutil.rmtree"),
    ):
        mock_run.side_effect = _make_run_side_effect()
        move_job_capsule(capsule_path=_EXAMPLE_CAPSULE_PATH)

    metadata_call = mock_run.call_args_list[1]
    expected_url = f"dandi://dandi/{_TARGET_DANDISET_ID}/"
    assert metadata_call.args[0] == ["dandi", "download", "--download", "dandiset.yaml", expected_url]
    assert metadata_call.kwargs.get("cwd") == scratch


@pytest.mark.ai_generated
def test_move_job_capsule_copies_capsule_into_target_tree(tmp_path: pathlib.Path) -> None:
    """move_job_capsule copies the capsule subtree under the target Dandiset tree."""
    scratch = tmp_path / "scratch"
    scratch.mkdir()

    with (
        mock.patch.dict(os.environ, {"DANDI_API_KEY": "test-key"}),
        mock.patch(
            "dandi_compute_code.dandiset._move_job_capsule.tempfile.mkdtemp",
            return_value=str(scratch),
        ),
        mock.patch("dandi_compute_code.dandiset._move_job_capsule.subprocess.run") as mock_run,
        mock.patch("dandi_compute_code.dandiset._move_job_capsule.shutil.rmtree"),
    ):
        mock_run.side_effect = _make_run_side_effect()
        move_job_capsule(capsule_path=_EXAMPLE_CAPSULE_PATH, test=True)

    target_capsule = scratch / _TARGET_DANDISET_ID / _EXAMPLE_CAPSULE_PATH
    assert (target_capsule / "code" / "submit.sh").is_file()


@pytest.mark.ai_generated
def test_move_job_capsule_uploads_without_validation(tmp_path: pathlib.Path) -> None:
    """move_job_capsule uploads only the capsule subtree, skipping validation and assets already in the target."""
    scratch = tmp_path / "scratch"
    scratch.mkdir()

    with (
        mock.patch.dict(os.environ, {"DANDI_API_KEY": "test-key"}),
        mock.patch(
            "dandi_compute_code.dandiset._move_job_capsule.tempfile.mkdtemp",
            return_value=str(scratch),
        ),
        mock.patch("dandi_compute_code.dandiset._move_job_capsule.subprocess.run") as mock_run,
        mock.patch("dandi_compute_code.dandiset._move_job_capsule.shutil.rmtree"),
    ):
        mock_run.side_effect = _make_run_side_effect()
        move_job_capsule(capsule_path=_EXAMPLE_CAPSULE_PATH)

    upload_call = mock_run.call_args_list[2]
    assert upload_call.args[0] == [
        "dandi",
        "upload",
        "--allow-any-path",
        "--existing",
        "refresh",
        "--validation",
        "skip",
        _EXAMPLE_CAPSULE_PATH,
    ]
    assert upload_call.kwargs.get("cwd") == scratch / _TARGET_DANDISET_ID


@pytest.mark.ai_generated
def test_move_job_capsule_deletes_source_after_successful_upload(tmp_path: pathlib.Path) -> None:
    """move_job_capsule deletes the source capsule only after a successful upload."""
    scratch = tmp_path / "scratch"
    scratch.mkdir()

    with (
        mock.patch.dict(os.environ, {"DANDI_API_KEY": "test-key"}),
        mock.patch(
            "dandi_compute_code.dandiset._move_job_capsule.tempfile.mkdtemp",
            return_value=str(scratch),
        ),
        mock.patch("dandi_compute_code.dandiset._move_job_capsule.subprocess.run") as mock_run,
        mock.patch("dandi_compute_code.dandiset._move_job_capsule.shutil.rmtree"),
    ):
        mock_run.side_effect = _make_run_side_effect()
        move_job_capsule(capsule_path=_EXAMPLE_CAPSULE_PATH)

    delete_call = mock_run.call_args_list[3]
    expected_source = scratch / _SOURCE_DANDISET_ID / _EXAMPLE_CAPSULE_PATH
    assert delete_call.args[0] == ["dandi", "delete", str(expected_source)]
    assert delete_call.kwargs.get("input") == b"y\n"


@pytest.mark.ai_generated
def test_move_job_capsule_cleans_up_scratch_on_success(tmp_path: pathlib.Path) -> None:
    """move_job_capsule removes the scratch directory when all steps succeed."""
    scratch = tmp_path / "scratch"
    scratch.mkdir()

    with (
        mock.patch.dict(os.environ, {"DANDI_API_KEY": "test-key"}),
        mock.patch(
            "dandi_compute_code.dandiset._move_job_capsule.tempfile.mkdtemp",
            return_value=str(scratch),
        ),
        mock.patch("dandi_compute_code.dandiset._move_job_capsule.subprocess.run") as mock_run,
        mock.patch("dandi_compute_code.dandiset._move_job_capsule.shutil.rmtree") as mock_rmtree,
    ):
        mock_run.side_effect = _make_run_side_effect()
        move_job_capsule(capsule_path=_EXAMPLE_CAPSULE_PATH)

    mock_rmtree.assert_called_once_with(scratch)


@pytest.mark.ai_generated
def test_move_job_capsule_preserves_scratch_in_test_mode(tmp_path: pathlib.Path) -> None:
    """move_job_capsule preserves the scratch directory after success in test mode."""
    scratch = tmp_path / "scratch"
    scratch.mkdir()

    with (
        mock.patch.dict(os.environ, {"DANDI_API_KEY": "test-key"}),
        mock.patch(
            "dandi_compute_code.dandiset._move_job_capsule.tempfile.mkdtemp",
            return_value=str(scratch),
        ),
        mock.patch("dandi_compute_code.dandiset._move_job_capsule.subprocess.run") as mock_run,
        mock.patch("dandi_compute_code.dandiset._move_job_capsule.shutil.rmtree") as mock_rmtree,
    ):
        mock_run.side_effect = _make_run_side_effect()
        move_job_capsule(capsule_path=_EXAMPLE_CAPSULE_PATH, test=True)

    mock_rmtree.assert_not_called()


@pytest.mark.ai_generated
def test_move_job_capsule_does_not_delete_source_when_upload_fails(tmp_path: pathlib.Path) -> None:
    """move_job_capsule never deletes the source nor cleans scratch when upload fails."""
    scratch = tmp_path / "scratch"
    scratch.mkdir()

    with (
        mock.patch.dict(os.environ, {"DANDI_API_KEY": "test-key"}),
        mock.patch(
            "dandi_compute_code.dandiset._move_job_capsule.tempfile.mkdtemp",
            return_value=str(scratch),
        ),
        mock.patch("dandi_compute_code.dandiset._move_job_capsule.subprocess.run") as mock_run,
        mock.patch("dandi_compute_code.dandiset._move_job_capsule.shutil.rmtree") as mock_rmtree,
    ):
        mock_run.side_effect = _make_run_side_effect(upload_returncode=1)
        with pytest.raises(RuntimeError, match="dandi upload failed"):
            move_job_capsule(capsule_path=_EXAMPLE_CAPSULE_PATH)

    delete_calls = [call for call in mock_run.call_args_list if call.args[0][:2] == ["dandi", "delete"]]
    assert delete_calls == []
    mock_rmtree.assert_not_called()


@pytest.mark.ai_generated
def test_move_job_capsule_strips_surrounding_slashes(tmp_path: pathlib.Path) -> None:
    """move_job_capsule normalizes a path with surrounding slashes."""
    scratch = tmp_path / "scratch"
    scratch.mkdir()

    with (
        mock.patch.dict(os.environ, {"DANDI_API_KEY": "test-key"}),
        mock.patch(
            "dandi_compute_code.dandiset._move_job_capsule.tempfile.mkdtemp",
            return_value=str(scratch),
        ),
        mock.patch("dandi_compute_code.dandiset._move_job_capsule.subprocess.run") as mock_run,
        mock.patch("dandi_compute_code.dandiset._move_job_capsule.shutil.rmtree"),
    ):
        mock_run.side_effect = _make_run_side_effect()
        move_job_capsule(capsule_path=f"/{_EXAMPLE_CAPSULE_PATH}/")

    expected_url = f"dandi://dandi/{_SOURCE_DANDISET_ID}/{_EXAMPLE_CAPSULE_PATH}/"
    assert mock_run.call_args_list[0].args[0][-1] == expected_url


_SKIPPED_DANDISET_YAML_OUTPUT = (
    "PATH                                              SIZE     ERRORS UPLOAD STATUS  MESSAGE\n"
    "dandiset.yaml                                     1.2 kB                skipped should be edited online\n"
    f"{_EXAMPLE_CAPSULE_PATH}/code/submit.sh           12 Bytes        0     100%   done\n"
)


@pytest.mark.ai_generated
def test_move_job_capsule_treats_skipped_dandiset_yaml_as_expected(tmp_path: pathlib.Path) -> None:
    """A dandiset.yaml reported as 'skipped, should be edited online' does not stop the source being deleted."""
    scratch = tmp_path / "scratch"
    scratch.mkdir()

    with (
        mock.patch.dict(os.environ, {"DANDI_API_KEY": "test-key"}),
        mock.patch(
            "dandi_compute_code.dandiset._move_job_capsule.tempfile.mkdtemp",
            return_value=str(scratch),
        ),
        mock.patch("dandi_compute_code.dandiset._move_job_capsule.subprocess.run") as mock_run,
        mock.patch("dandi_compute_code.dandiset._move_job_capsule.shutil.rmtree"),
    ):
        mock_run.side_effect = _make_run_side_effect(upload_stdout=_SKIPPED_DANDISET_YAML_OUTPUT)
        move_job_capsule(capsule_path=_EXAMPLE_CAPSULE_PATH)

    commands = [call.args[0][:2] for call in mock_run.call_args_list]
    assert commands[-1] == ["dandi", "delete"]


@pytest.mark.ai_generated
def test_move_job_capsule_upload_failure_names_failing_files(tmp_path: pathlib.Path) -> None:
    """A failed upload raises with the lines dandi reported as errors and says the source was kept."""
    scratch = tmp_path / "scratch"
    scratch.mkdir()
    failing_output = (
        f"{_SKIPPED_DANDISET_YAML_OUTPUT}"
        f"{_EXAMPLE_CAPSULE_PATH}/derivatives/block0.nwb  544.7 MB  1  ERROR  File failed validation.\n"
    )

    with (
        mock.patch.dict(os.environ, {"DANDI_API_KEY": "test-key"}),
        mock.patch(
            "dandi_compute_code.dandiset._move_job_capsule.tempfile.mkdtemp",
            return_value=str(scratch),
        ),
        mock.patch("dandi_compute_code.dandiset._move_job_capsule.subprocess.run") as mock_run,
        mock.patch("dandi_compute_code.dandiset._move_job_capsule.shutil.rmtree"),
    ):
        mock_run.side_effect = _make_run_side_effect(upload_returncode=1, upload_stdout=failing_output)
        with pytest.raises(RuntimeError, match="was not deleted") as exception_info:
            move_job_capsule(capsule_path=_EXAMPLE_CAPSULE_PATH)

    message = str(exception_info.value)
    assert "derivatives/block0.nwb" in message
    assert "should be edited online" not in message


@pytest.mark.ai_generated
def test_move_job_capsule_completes_a_half_moved_capsule(tmp_path: pathlib.Path) -> None:
    """
    Running the move again on a capsule an earlier upload left partly in the target uploads only
    what is missing and then deletes the source.
    """
    scratch = tmp_path / "scratch"
    scratch.mkdir()
    already_uploaded_path = f"{_EXAMPLE_CAPSULE_PATH}/code/submit.sh"
    missing_path = f"{_EXAMPLE_CAPSULE_PATH}/derivatives/block0.nwb"
    remote_target_paths = {already_uploaded_path}
    base_side_effect = _make_run_side_effect(remote_target_paths=remote_target_paths)

    def _side_effect(command: list, **kwargs: object) -> mock.MagicMock:
        result = base_side_effect(command, **kwargs)
        if command[:3] == ["dandi", "download", "--preserve-tree"]:
            source_nwb = scratch / _SOURCE_DANDISET_ID / missing_path
            source_nwb.parent.mkdir(parents=True, exist_ok=True)
            source_nwb.write_bytes(b"partial")
        return result

    with (
        mock.patch.dict(os.environ, {"DANDI_API_KEY": "test-key"}),
        mock.patch(
            "dandi_compute_code.dandiset._move_job_capsule.tempfile.mkdtemp",
            return_value=str(scratch),
        ),
        mock.patch("dandi_compute_code.dandiset._move_job_capsule.subprocess.run") as mock_run,
        mock.patch("dandi_compute_code.dandiset._move_job_capsule.shutil.rmtree"),
    ):
        mock_run.side_effect = _side_effect
        move_job_capsule(capsule_path=_EXAMPLE_CAPSULE_PATH)

    upload_calls = [call for call in mock_run.call_args_list if call.args[0][:2] == ["dandi", "upload"]]
    delete_calls = [call for call in mock_run.call_args_list if call.args[0][:2] == ["dandi", "delete"]]
    assert len(upload_calls) == 1
    assert upload_calls[0].args[0][3:5] == ["--existing", "refresh"]
    assert remote_target_paths == {already_uploaded_path, missing_path}
    assert delete_calls[0].args[0] == ["dandi", "delete", str(scratch / _SOURCE_DANDISET_ID / _EXAMPLE_CAPSULE_PATH)]
