"""Shared vocabulary for path-matched Canon security and hook rules.

[ARCH-13] Single source of truth for the whole-word path terms that select the
security (``SEC-01``/``SECD-05``) and hook (``AGT-15``) Canon rules. Two callers
consume it:

- ``workbay_handoff_mcp.canon_telemetry._PATH_RULES`` maps these terms to rule
  IDs when it selects path-matched rules for a brief.
- ``workbay_orchestrator_mcp.orchestration.lane_prompt._canon_rules_in_scope``
  decides whether an ``implement`` brief is high-stakes enough to carry those
  rules at all.

Both callers read the same frozensets, so a path that the selector would match
to a security or hook rule is always in scope for the renderer. Stdlib only:
the orchestrator imports this without pulling in ``workbay_handoff_mcp``.
"""

from __future__ import annotations

import re
from collections.abc import Sequence

#: Whole-word tokenizer. Callers lower-case the path first.
CANON_PATH_TERM_RE = re.compile(r"[a-z0-9]+")

#: Path terms that select ``SEC-01`` and ``SECD-05``.
CANON_SECURITY_PATH_TERMS: frozenset[str] = frozenset(
    {
        "auth",
        "authentication",
        "authorization",
        "git",
        "gitattributes",
        "github",
        "gitignore",
        "gitmodules",
        "sandbox",
        "security",
    }
)

#: Path terms that select ``AGT-15``.
CANON_HOOK_PATH_TERMS: frozenset[str] = frozenset({"hook", "hooks"})

#: Terms whose rules must not be dropped from a routine ``implement`` brief.
CANON_HIGH_STAKES_PATH_TERMS: frozenset[str] = CANON_SECURITY_PATH_TERMS | CANON_HOOK_PATH_TERMS


def extract_canon_path_terms(paths: Sequence[str]) -> set[str]:
    """Return the lower-cased whole-word terms found in *paths*."""
    return {term for path in paths for term in CANON_PATH_TERM_RE.findall(path.lower())}


def is_security_or_hook_canon_path(path: str) -> bool:
    """True when *path* contains a term that selects a security or hook rule."""
    return bool(extract_canon_path_terms((path,)) & CANON_HIGH_STAKES_PATH_TERMS)


__all__ = [
    "CANON_HIGH_STAKES_PATH_TERMS",
    "CANON_HOOK_PATH_TERMS",
    "CANON_PATH_TERM_RE",
    "CANON_SECURITY_PATH_TERMS",
    "extract_canon_path_terms",
    "is_security_or_hook_canon_path",
]
