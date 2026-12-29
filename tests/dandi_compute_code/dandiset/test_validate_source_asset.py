import pytest

from dandi_compute_code.dandiset import UnsupportedAssetError, is_supported_path, validate_source_asset

_CONTENT_ID = "048d1ee9-83b7-491f-8f02-1ca615b1d455"


@pytest.mark.ai_generated
@pytest.mark.parametrize(
    "path",
    [
        "sub-01/sub-01_ses-a_behavior+ecephys.nwb",
        "sub-b661-10/sub-b661-10_ses-DRG 1H9 2_ophys.nwb",
        "sub-eGCaMP2(+)-EG010/sub-eGCaMP2(+)-EG010_obj-vzxwvd_ophys.nwb",
        "Electrophysiology/2026_07_21_EKM_NEO1mM,3mM_125PHP.nwb",
        "sub-Animal-1-&-2/sub-Animal-1-&-2.nwb",
        "sub-mouse#1/.hidden/epoch=117~.nwb",
    ],
)
def test_paths_in_use_on_the_archive_are_supported(path: str) -> None:
    assert is_supported_path(path)


@pytest.mark.ai_generated
@pytest.mark.parametrize(
    "path",
    [
        "",
        "/sub-01.nwb",
        "sub-01//a.nwb",
        "sub-01/./a.nwb",
        "sub-01/../a.nwb",
        "sub-01/-a.nwb",
        "sub-01/a.nwb\n",
        "sub-01/a\tb.nwb",
        *[f"sub-01/a{character}b.nwb" for character in "`$\"'\\;|<>*?[]{}^!%\n"],
    ],
)
def test_other_paths_are_not_supported(path: str) -> None:
    assert not is_supported_path(path)


@pytest.mark.ai_generated
def test_supported_asset_passes() -> None:
    validate_source_asset(content_id=_CONTENT_ID, dandiset_id="000409", within_dandiset_path="sub-01/sub-01.nwb")


@pytest.mark.ai_generated
@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("content_id", "a/../../b"),
        ("content_id", _CONTENT_ID.upper()),
        ("content_id", f"{_CONTENT_ID}\n"),
        ("dandiset_id", "409"),
        ("dandiset_id", "../409"),
        ("within_dandiset_path", "sub-01/$b.nwb"),
    ],
)
def test_unsupported_asset_is_refused(field: str, value: str) -> None:
    identifiers = {"content_id": _CONTENT_ID, "dandiset_id": "000409", "within_dandiset_path": "sub-01/sub-01.nwb"}

    with pytest.raises(UnsupportedAssetError):
        validate_source_asset(**{**identifiers, field: value})
