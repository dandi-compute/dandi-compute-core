"""
What the identifiers of a source asset may contain.

They come from the archive and name a capsule's directories. The submission script refers to those by
absolute path, and names one on an ``#SBATCH`` line, where no shell quoting applies.
"""

import re

import beartype

_CONTENT_ID_RE = re.compile(r"[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}")
_DANDISET_ID_RE = re.compile(r"[0-9]{6}")
#: One component of a path. It covers every asset path on the archive as of 2026-12-26.
_PATH_COMPONENT_RE = re.compile(r"(?!-)(?!\.{1,2}\Z)[A-Za-z0-9 ._,()&#+~=-]+")


class UnsupportedAssetError(ValueError):
    """Raised when the identifiers of an asset contain characters that jobs do not support."""


@beartype.beartype
def is_supported_path(path: str, /) -> bool:
    """
    Whether a relative path on the archive only contains characters that jobs support.

    Each component may hold letters, digits, spaces and ``._,()&#+~=-``. It may not start with a dash,
    and may not be empty, ``.`` or ``..``.
    """
    is_supported = all(_PATH_COMPONENT_RE.fullmatch(component) for component in path.split("/"))
    return is_supported


@beartype.beartype
def validate_source_asset(*, content_id: str, dandiset_id: str, within_dandiset_path: str) -> None:
    """
    Check the identifiers of an asset before a job is prepared for it.

    Raises
    ------
    UnsupportedAssetError
        If the content ID is not a lowercase UUID, the Dandiset ID is not six digits, or the path is not
        one :func:`is_supported_path` accepts.
    """
    if not _CONTENT_ID_RE.fullmatch(content_id):
        message = f"Content ID {content_id!r} is not a lowercase UUID."
        raise UnsupportedAssetError(message)
    if not _DANDISET_ID_RE.fullmatch(dandiset_id):
        message = f"Dandiset ID {dandiset_id!r} is not six digits."
        raise UnsupportedAssetError(message)
    if not is_supported_path(within_dandiset_path):
        message = f"The asset path {within_dandiset_path!r} contains characters that jobs do not support."
        raise UnsupportedAssetError(message)
