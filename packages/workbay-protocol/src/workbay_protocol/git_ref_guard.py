"""Single source of truth for git's ``validate_headref`` HEAD-shape check.

Stdlib only, no subprocess: callers use it to decide whether a directory is a
git repository before running any git command against it.

Byte-for-byte AST copies of :func:`validate_headref` still live in

- ``workbay_handoff_mcp/backlog_triage.py`` (``_validate_headref``)
- ``scripts/dev_install.py``, ``scripts/hooks/guard-bash-main-branch.py`` and
  ``scripts/workbay_lifecycle/__main__.py`` plus their ``workbay_system``
  payload mirrors

The script copies run before any workbay package is importable, so they stay
self-contained. ``test_ssot_dedup_contracts`` pins every copy's function body
to this one, so a divergent edit fails instead of drifting [REF-09].
"""

from __future__ import annotations

import os
import stat
from pathlib import Path

# Bytes git treats as whitespace in validate_headref after ``ref:`` (not the
# full Unicode whitespace class that ``str.lstrip()`` would strip).
_GIT_HEADREF_WS = " \t\n\r"


def validate_headref(head: Path) -> bool:
    """Port of git's ``validate_headref`` (refs.c): is *head* a well-formed HEAD.

    Accepts a symlink whose link text begins ``refs/`` (unresolved — a dangling
    symlink to ``refs/heads/main`` is a valid unborn branch), a regular file
    whose first 40 characters are hexadecimal (detached HEAD), or a regular
    file beginning ``ref:`` whose remainder, after leading space/tab/LF/CR only,
    begins ``refs/``. ``PermissionError`` is treated as success (unreadable entry
    pins as a repository; deliberate divergence from git, which walks past —
    this helper has no fatal error channel); other ``OSError`` fails.
    """
    try:
        st = os.lstat(head)
    except PermissionError:
        return True
    except OSError:
        return False

    mode = st.st_mode
    if stat.S_ISLNK(mode):
        try:
            link = os.readlink(head)
        except PermissionError:
            return True
        except OSError:
            return False
        return link.startswith("refs/")

    if not stat.S_ISREG(mode):
        return False

    try:
        with open(head, "rb") as fh:
            data = fh.read(255)
    except PermissionError:
        return True
    except OSError:
        return False

    text = data.decode("utf-8", errors="replace")
    if len(text) >= 40 and all(c in "0123456789abcdefABCDEF" for c in text[:40]):
        return True
    if text.startswith("ref:"):
        return text[4:].lstrip(_GIT_HEADREF_WS).startswith("refs/")
    return False
