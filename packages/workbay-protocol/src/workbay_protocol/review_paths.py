"""Repository-relative roots for review scratch and governed context payloads."""

REVIEW_SCRATCH_ROOT = ".workbay/review"
LEGACY_REVIEW_SCRATCH_ROOT = ".review"
REVIEW_SCRATCH_ROOTS = (REVIEW_SCRATCH_ROOT, LEGACY_REVIEW_SCRATCH_ROOT)
REVIEW_SCRATCH_PREFIXES = tuple(f"{root}/" for root in REVIEW_SCRATCH_ROOTS)
REVIEW_SCRATCH_GLOBS = tuple(f"{prefix}**" for prefix in REVIEW_SCRATCH_PREFIXES)
REVIEW_SCRATCH_DIFF_EXCLUDES = tuple(f":(top,exclude,glob){glob}" for glob in REVIEW_SCRATCH_GLOBS)


def is_review_scratch_path(path: str, *, include_root: bool = False) -> bool:
    """Match a canonical Git path, including an exact root when the caller allows it."""
    return path.startswith(REVIEW_SCRATCH_PREFIXES) or (include_root and path in REVIEW_SCRATCH_ROOTS)
