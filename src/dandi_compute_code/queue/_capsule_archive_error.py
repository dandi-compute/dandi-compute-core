import beartype


@beartype.beartype
class CapsuleArchiveError(RuntimeError):
    """
    Raised by :meth:`PipelineQueue.archive_capsules` after it has tried every selected capsule
    and at least one of them could not be moved.

    Attributes
    ----------
    archived : list of str
        Capsule paths that were moved, in the order they were processed.
    failures : dict of str to str
        The error message of each capsule path that could not be moved, in the order they
        were processed. The source of every one of them was left in place.
    """

    def __init__(self, *, archived: list[str], failures: dict[str, str]) -> None:
        self.archived = archived
        self.failures = failures
        lines = [f"{len(failures)} of {len(archived) + len(failures)} capsule(s) could not be archived:"]
        lines.extend(f"  {capsule_path}: {error}" for capsule_path, error in failures.items())
        super().__init__("\n".join(lines))
