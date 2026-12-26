#!/usr/bin/env python3
"""Shared helpers for main-branch branch-isolation guards."""

from __future__ import annotations

import errno
import importlib.util
import math
import os
import re
import stat
import subprocess
import sys
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from _harness_protocol import (
    find_permitted_main_surface,
    is_branch_isolation_protected_path,
    is_state_dirty_path,
)

# Distinct fail-closed wording when the main-branch dirty probe cannot complete.
# Must not reuse the ordinary "already dirty" block text — operators need to
# know the gate blocked because cleanliness is *unknown*, not because a
# specific protected path was proven dirty.
GIT_PROBE_DEGRADED_BLOCK_MESSAGE = (
    "BLOCKED: Could not determine whether protected paths are clean on the "
    "main branch because the git status probe degraded (timeout or non-zero "
    "exit). Run `git status` by hand, then re-try once git is healthy."
)

# internal: per-call budget for status-style guard scans. Operators on
# slow volumes raise it via ``WORKBAY_GUARD_GIT_TIMEOUT`` (seconds, positive
# finite float) instead of editing the hook. See ``_guard_git_timeout_s``.
GUARD_GIT_TIMEOUT_ENV = "WORKBAY_GUARD_GIT_TIMEOUT"
DEFAULT_GUARD_GIT_TIMEOUT_S = 5.0


def _guard_git_timeout_s(default: float = DEFAULT_GUARD_GIT_TIMEOUT_S) -> float:
    """Resolve the guard git timeout from ``WORKBAY_GUARD_GIT_TIMEOUT``.

    Accepts a positive finite float (seconds). Empty, unparsable, non-finite
    (``inf``/``nan``) or non-positive values fall back to *default* silently —
    a bad knob must never turn a 5s scan into an unbounded or zero-length
    one.
    """
    raw = os.environ.get(GUARD_GIT_TIMEOUT_ENV, "")
    raw = raw.strip() if isinstance(raw, str) else ""
    if not raw:
        return default
    try:
        value = float(raw)
    except ValueError:
        return default
    if not math.isfinite(value) or value <= 0:
        return default
    return value


@dataclass(frozen=True)
class DirtyProtectedDegraded:
    """Third state for ``find_dirty_protected_paths``: probe could not complete.

    * ``None`` — nothing to block on (clean tree, or not a protected branch)
    * ``tuple[str, list[str]]`` — ordinary dirty protected paths (block)
    * ``DirtyProtectedDegraded`` — cleanliness unknown; callers must fail
      CLOSED (block) with :attr:`block_message`, not treat this as allow.

    Callers MUST branch with ``isinstance(result, DirtyProtectedDegraded)``
    before any two-tuple unpack. There is intentionally no ``__iter__``
    compat shim: unpacking this object raises ``TypeError`` so forgotten
    call sites fail loudly instead of treating a synthetic diagnostic
    string as a real dirty path.
    """

    branch: str

    @property
    def block_message(self) -> str:
        return GIT_PROBE_DEGRADED_BLOCK_MESSAGE


def _load_task_ref_re() -> re.Pattern[str]:
    """Load the canonical branch regex without requiring MCP runtime deps.

    Editor hooks run under plain ``python3`` in some environments. Importing
    ``workbay_handoff_mcp`` pulls in the full MCP API surface and therefore
    optional runtime dependencies such as pydantic; this guard only needs the
    lightweight branch-naming regex.
    """

    hook_path = Path(__file__).resolve()
    for parent in hook_path.parents:
        candidate = (
            parent
            / "packages"
            / "workbay-protocol"
            / "src"
            / "workbay_protocol"
            / "branch_naming.py"
        )
        if candidate.is_file():
            spec = importlib.util.spec_from_file_location(
                "_workbay_branch_naming_for_hooks",
                candidate,
            )
            if spec is not None and spec.loader is not None:
                module = importlib.util.module_from_spec(spec)
                sys.modules[spec.name] = module
                spec.loader.exec_module(module)
                task_ref_re = getattr(module, "TASK_REF_RE", None)
                if isinstance(task_ref_re, re.Pattern):
                    return task_ref_re

    return re.compile(
        r"^feature/"
        r"(?=[a-z])"
        r"(?=[a-z0-9-]*\d)"
        r"(?P<task_ref>[a-z0-9]+(?:-[a-z0-9]+)+)"
        r"$"
    )


TASK_REF_RE = _load_task_ref_re()

# implementation note branch-class taxonomy. Branches in these sets are
# "protected" — neither the post-checkout warn nor the PreToolUse /
# pre-commit / pre-push hard gates validate naming on them. Listed
# here (not next to the regex in workbay_protocol) because the carve-
# out is a *gate-side* policy: the canonical regex itself only
# expresses conforming feature-branch names.
#
# PROTECTED_EDIT_BRANCHES is the single shared set for main/master edit
# isolation (bash scanner, inline guard, check_file_edit callers). Naming
# protection reuses the same names; release/hotfix remain naming-only via
# the prefix tuple. [ARCH-13]
PROTECTED_EDIT_BRANCHES = frozenset({"main", "master"})
_NAMING_PROTECTED_BRANCH_NAMES = PROTECTED_EDIT_BRANCHES
_NAMING_PROTECTED_BRANCH_PREFIXES: tuple[str, ...] = ("release/", "hotfix/")


def check_branch_naming(branch: str | None) -> str | None:
    """Return ``branch`` when non-conforming, else ``None``.

    Implements the implementation note branch-class taxonomy used by every gate
    (post-checkout / PreToolUse / pre-commit / pre-push):

    - ``protected`` → ``main``, ``master``, ``release/*``, ``hotfix/*``:
      not validated by name (return ``None``).
    - ``conforming feature`` → matches the canonical
      ``workbay_protocol.branch_naming.TASK_REF_RE`` re-exported from
      ``workbay_handoff_mcp``: allowed (return ``None``).
    - ``non-conforming`` → everything else (``feature/<bad>``,
      ``fix/<foo>``, ``chore/<x>``, ``wip-<y>``, bare names): return
      ``branch`` so callers render a rejection message.

    Detached-HEAD / unknown (empty / ``None`` branch) returns ``None``
    so the gate cannot wedge a branchless checkout; the dirty-paths
    guard owns that concern via a separate carve-out.
    """
    if not branch:
        return None
    if branch in _NAMING_PROTECTED_BRANCH_NAMES:
        return None
    for prefix in _NAMING_PROTECTED_BRANCH_PREFIXES:
        if branch.startswith(prefix):
            return None
    if TASK_REF_RE.match(branch):
        return None
    return branch


def build_branch_naming_block_reason(branch: str) -> str:
    """Render the PreToolUse rejection message for a non-conforming branch.

    Cites the canonical module path so the operator can find the rule
    without grepping through gate code, and names the escape-valve
    env var so legitimate one-off work is not stranded.
    """
    return (
        "BLOCKED: Branch name does not match the canonical feature-branch grammar.\n\n"
        f"Branch: {branch}\n\n"
        "Allowed branch classes:\n"
        "  - protected: main, master, release/*, hotfix/*\n"
        "  - conforming feature: feature/<task-ref> matching\n"
        "    workbay_protocol.branch_naming.TASK_REF_RE\n\n"
        "Rename the branch to feature/<task-ref>[-<slug>] (lowercase,\n"
        "task ref must contain a digit), or set\n"
        "WORKBAY_ALLOW_NONCONFORMING_BRANCH=1 to override (the override\n"
        "is audited).\n\n"
        "See: docs/workbay/rules/development-workflow.md"
        "#branch-isolation-protocol-mandatory"
    )


def resolve_path_branch(abs_path: str) -> str | None:
    """Return the git branch of the worktree containing ``abs_path``.

    The harness cwd is always the project root, which by repo convention stays
    on ``main`` even when active work happens in linked feature-branch
    worktrees. Without per-path resolution, the guards misclassify edits to
    files that physically live in a feature-branch worktree as main-branch
    edits and block them.

    Returns the branch reported by ``git branch --show-current`` when run
    inside the worktree containing ``abs_path``. Returns ``None`` when the
    path is not inside a git working tree (so the caller can fall back to
    the harness branch and preserve the conservative default).
    """
    if not abs_path:
        return None
    try:
        candidate = Path(abs_path).expanduser().resolve(strict=False)
    except (OSError, RuntimeError):
        return None
    anchor = candidate if candidate.is_dir() else candidate.parent
    while not anchor.exists():
        parent = anchor.parent
        if parent == anchor:
            return None
        anchor = parent
    try:
        proc = subprocess.run(
            ["git", "-C", str(anchor), "branch", "--show-current"],
            capture_output=True,
            text=True,
            timeout=3,
            check=False,
        )
    except (OSError, subprocess.SubprocessError):
        return None
    if proc.returncode != 0:
        return None
    return proc.stdout.strip() or None


_EDIT_TOOLS = {
    "Edit",
    "Write",
    "apply_patch",
    "create_file",
    "multi_replace_string_in_file",
    "replace_string_in_file",
}


def _payload_value(mapping: dict[str, Any], *keys: str) -> Any:
    for key in keys:
        value = mapping.get(key)
        if value is not None:
            return value
    return None


def normalize_path_token(path: str) -> str:
    """Strip whitespace then surrounding quotes — shared by both isolation guards.

    Both guards must normalize identically before resolution and before
    dedup/reporting. [ARCH-13][WEB-33][SEC-01]
    """
    return path.strip().strip("'\"")


def _walk_protected_inodes(
    base: Path, extensions: tuple[str, ...], inodes: set[tuple[int, int]]
) -> None:
    """Conservative fallback for a directory Git cannot enumerate."""
    for dirpath, _dirnames, filenames in os.walk(base, followlinks=False):
        for name in filenames:
            if extensions and not name.endswith(extensions):
                continue
            try:
                st = (Path(dirpath) / name).stat()
            except OSError:
                continue
            inodes.add((st.st_dev, st.st_ino))


def _path_has_exact_disk_spelling(root: Path, path: Path) -> bool:
    """True when every component under ``root`` matches its parent listing."""
    try:
        rel = path.relative_to(root)
    except ValueError:
        return False
    cur = root
    for part in rel.parts:
        try:
            entries = os.listdir(cur)
        except OSError:
            return False
        if part not in entries:
            return False
        cur = cur / part
    return True


def _symlink_ancestor_state(repo: Path, path: Path) -> bool | None:
    """Return True for a confirmed symlink, False for none, None on error."""
    try:
        rel = path.relative_to(repo)
    except ValueError:
        return None
    cur = repo
    for part in rel.parts:
        cur = cur / part
        try:
            mode = cur.lstat().st_mode
        except OSError:
            return None
        if stat.S_ISLNK(mode):
            return True
    return False


def _code_root_requires_walk(root: Path, base: Path) -> bool:
    """Git cannot list through a symlink, case mismatch, or checkout above a code root."""
    if (
        _path_has_symlink_ancestor(root, base)
        or ".." in base.relative_to(root).parts
        or not _path_has_exact_disk_spelling(root, base)
    ):
        return True
    for parent in base.parents:
        if parent == root or not parent.is_relative_to(root):
            break
        try:
            (parent / ".git").lstat()
        except (FileNotFoundError, NotADirectoryError):
            continue
        except OSError:
            return True
        return True
    return False


def _git_inode_pathspecs(root: Path, bases: list[Path]) -> tuple[list[str], set[Path]]:
    """Scope the listing to code roots and exact names of their ancestors."""
    pathspecs = [f":(literal){base.relative_to(root).as_posix()}" for base in bases]
    ancestors: set[Path] = set()
    for base in bases:
        for parent in base.parents:
            if parent == root or not parent.is_relative_to(root):
                break
            if not any(parent.is_relative_to(other) for other in bases):
                ancestors.add(parent)
    # A gitlink above a code root can make the root's listing empty, even
    # when files exist there and the gitlink has no local .git marker. Query
    # only those ancestor names. A literal directory pathspec would match
    # its descendants too; escaping the final character forces an exact
    # glob match while retaining the literal prefix for Git's path pruning.
    for parent in sorted(ancestors):
        relative = parent.relative_to(root).as_posix()
        pattern = re.sub(r"([\\*?\[])", r"\\\1", relative[:-1]) + "\\" + relative[-1]
        pathspecs.append(":(glob)" + pattern)
    return pathspecs, ancestors


def _git_inode_candidates(
    root: Path, bases: list[Path], extensions: tuple[str, ...]
) -> tuple[set[Path], set[Path]] | None:
    """Get protected file names and opaque directories from one Git listing.

    Return None when the listing is not known to be complete. The stage
    information identifies tracked gitlinks (mode 160000), and untracked
    embedded checkouts have a trailing slash. Both require a local walk.
    [SECD-05]
    """
    try:
        # ls-files from a subdirectory of a checkout can succeed while
        # consulting the wrong index and ignore rules. Verify the path base
        # first, in bytes so whitespace in the top-level name is significant.
        top = _run_git_degraded(
            ["-C", str(root), "rev-parse", "--show-toplevel"],
            timeout=2.0,
            text=False,
            clear_location=True,
        )
        if (
            top is None or top.returncode != 0 or top.stderr
            or top.stdout != os.fsencode(root) + b"\n"
        ):
            return None
        pathspecs, ancestors = _git_inode_pathspecs(root, bases)
        proc = _run_git_degraded(
            ["-C", str(root), "ls-files", "-t", "--stage", "-z", "--cached",
             "--others", "--exclude-standard", "--", *pathspecs],
            text=False,
            clear_location=True,
        )
        if (
            proc is None or proc.returncode != 0 or proc.stderr
            or not isinstance(proc.stdout, bytes)
        ):
            return None
        if proc.stdout and not proc.stdout.endswith(b"\0"):
            return None

        files: set[Path] = set()
        walks: set[Path] = set()
        matched_bases: set[Path] = set()
        for record in proc.stdout.split(b"\0")[:-1]:
            if record.startswith(b"? "):
                name = record[2:]
                embedded = name.endswith(b"/")
            else:
                metadata, separator, name = record.partition(b"\t")
                fields = metadata.split()
                if not separator or len(fields) != 4 or fields[0] not in (b"H", b"S", b"M"):
                    return None
                if fields[1] not in (b"100644", b"100755", b"120000", b"160000"):
                    return None
                embedded = fields[1] == b"160000"
            if embedded:
                name = name.removesuffix(b"/")
            if any(part in (b"", b".", b"..") for part in name.split(b"/")):
                return None
            path = root / os.fsdecode(name)
            if path in ancestors:
                if embedded:
                    walks.update(base for base in bases if base.is_relative_to(path))
                continue
            owners = [base for base in bases if path.is_relative_to(base)]
            if not owners:
                return None
            matched_bases.update(owners)
            if embedded:
                try:
                    st = path.stat()
                except (FileNotFoundError, NotADirectoryError):
                    continue
                if stat.S_ISDIR(st.st_mode):
                    symlink = _symlink_ancestor_state(root, path)
                    if symlink is None:
                        return None
                    if not symlink:
                        walks.add(path)
                    continue
            if not extensions or path.name.endswith(extensions):
                files.add(path)
        for base in bases:
            if base not in matched_bases:
                walks.add(base)
        return files, walks
    except (OSError, ValueError, RuntimeError):
        return None


def collect_protected_inodes(
    repo_root: str | Path,
    policy: Any,
) -> frozenset[tuple[int, int]]:
    """Bounded ``(st_dev, st_ino)`` set for policy-protected files under ``repo_root``.

    Stats tracked and non-ignored ``protected_extensions`` under ``code_roots``,
    plus ``root_protected_files`` regardless of ignore rules. Falls back to
    the full directory walk when Git cannot enumerate a root completely.
    Used by the unrelativizable arm to catch hardlink aliases of protected
    content that live outside the repo tree. [SECD-05]
    """
    inodes: set[tuple[int, int]] = set()
    try:
        root = Path(str(repo_root)).expanduser().resolve(strict=False)
    except (OSError, ValueError, RuntimeError):
        return frozenset()
    if not str(repo_root).strip() or not root.exists():
        return frozenset()

    extensions = tuple(getattr(policy, "protected_extensions", ()) or ())
    code_roots = tuple(getattr(policy, "code_roots", ()) or ())
    bases: list[Path] = []
    walks: set[Path] = set()
    for code_root in code_roots:
        rel = str(code_root).strip().strip("/")
        if not rel:
            continue
        base = root / rel
        if not base.is_dir():
            continue
        if _code_root_requires_walk(root, base):
            walks.add(base)
        else:
            bases.append(base)

    if bases:
        if _repo_has_second_mount(root):
            walks.update(bases)
        else:
            candidates = _git_inode_candidates(root, bases, extensions)
            if candidates is None:
                walks.update(bases)
            else:
                files, opaque = candidates
                walks.update(opaque)
                for path in files:
                    try:
                        st = path.stat()
                    except OSError:
                        continue
                    if not stat.S_ISDIR(st.st_mode):
                        inodes.add((st.st_dev, st.st_ino))

    for base in walks:
        _walk_protected_inodes(base, extensions, inodes)

    for name in tuple(getattr(policy, "root_protected_files", ()) or ()):
        rel = str(name).strip().lstrip("/")
        if not rel:
            continue
        path = root / rel
        try:
            st = path.stat()
        except OSError:
            continue
        inodes.add((st.st_dev, st.st_ino))
    return frozenset(inodes)


def _decode_mountinfo_path(field: str) -> str:
    """Undo the octal escapes ``/proc/self/mountinfo`` applies to paths."""
    return re.sub(r"\\([0-7]{3})", lambda m: chr(int(m.group(1), 8)), field)


def _has_mount_below(root: Path) -> bool:
    """True when a mount point lies strictly below ``root`` (Linux).

    Raises ``OSError`` when the mount table cannot be read; the caller treats
    that as could-not-determine. [SECD-05]
    """
    prefix = str(root).rstrip("/") + "/"
    with open("/proc/self/mountinfo", encoding="utf-8", errors="surrogateescape") as fh:
        for line in fh:
            fields = line.split(" ")
            if len(fields) < 5:
                continue
            if _decode_mountinfo_path(fields[4]).startswith(prefix):
                return True
    return False


def _mountinfo_has_second_mount(root: Path, mount_id: int, mountinfo: str) -> bool:
    """True when ``mountinfo`` shows a submount or overlapping mount for ``root``.

    Walks conservatively when a mount point lies strictly below ``root``, when
    another mount of the same ``major:minor`` has a root equal to, above, or
    below ``root`` inside that filesystem, or when the repository's own mount
    entry is missing or malformed. [SECD-05]
    """
    if not root.is_absolute():
        return True
    entries: list[tuple[str, Path]] = []
    own: tuple[str, Path, Path] | None = None
    for raw_line in mountinfo.split("\n"):
        if not raw_line:
            continue
        fields = raw_line.split(" ")
        if len(fields) < 5:
            return True
        try:
            entry_id = int(fields[0])
        except ValueError:
            return True
        dev = fields[2]
        if ":" not in dev:
            return True
        fs_root = Path(_decode_mountinfo_path(fields[3]))
        mount_point = Path(_decode_mountinfo_path(fields[4]))
        if not mount_point.is_absolute():
            return True
        if mount_point != root and mount_point.is_relative_to(root):
            return True
        if entry_id == mount_id:
            if own is not None:
                return True
            own = (dev, fs_root, mount_point)
        else:
            entries.append((dev, fs_root))
    if own is None:
        return True
    own_dev, own_fs_root, own_mount_point = own
    if not own_fs_root.is_absolute() or ".." in own_fs_root.parts:
        return True
    try:
        rel = root.relative_to(own_mount_point)
    except ValueError:
        return True
    repo_fs_path = own_fs_root / rel
    for dev, fs_root in entries:
        if dev != own_dev:
            continue
        if not fs_root.is_absolute() or ".." in fs_root.parts:
            return True
        if repo_fs_path.is_relative_to(fs_root) or fs_root.is_relative_to(repo_fs_path):
            return True
    return False


def _repo_has_second_mount(root: Path) -> bool:
    """True on Linux when ``root`` can be reached through another mount.

    Returns True (walk all code roots) if the mount id or
    ``/proc/self/mountinfo`` cannot be read or reconciled. [SECD-05]
    """
    if not sys.platform.startswith("linux"):
        return False
    try:
        root_st = os.stat(root)
        mount_id = _mount_id(root, root_st)
        if mount_id is None:
            return True
        with open(
            "/proc/self/mountinfo", encoding="utf-8", errors="surrogateescape"
        ) as fh:
            mountinfo = fh.read()
    except (OSError, ValueError):
        return True
    return _mountinfo_has_second_mount(root, mount_id, mountinfo)


def _mount_id(path: str | Path, expected: os.stat_result) -> int | None:
    """Mount id of ``path`` from ``/proc/self/fdinfo`` of an ``O_PATH`` descriptor.

    Returns None when the id cannot be read or when the opened object is not
    the one ``expected`` describes (the path changed between calls).
    """
    fd = os.open(path, os.O_PATH | os.O_CLOEXEC)
    try:
        st = os.fstat(fd)
        if (st.st_dev, st.st_ino) != (expected.st_dev, expected.st_ino):
            return None
        with open(f"/proc/self/fdinfo/{fd}", encoding="utf-8") as fh:
            for line in fh:
                key, _, value = line.partition(":")
                if key.strip() == "mnt_id":
                    return int(value.strip())
    finally:
        os.close(fd)
    return None


def _committed_symlink_may_resolve_to(root: Path, target: os.stat_result) -> bool:
    """True when a symlink committed in ``root`` may resolve to ``target``.

    Lists the index (``git ls-files -s``, mode ``120000``) instead of walking
    the tree, and stats each link through its whole chain. A link whose
    referent does not exist is skipped. Git missing, failing or timing out,
    and any other stat error, is could-not-determine and returns True.
    [SECD-05][DBG-10]
    """
    proc = _run_git_degraded(
        ["-C", str(root), "ls-files", "-s", "-z"], timeout=2.0, text=False
    )
    if proc is None or proc.returncode != 0:
        return True
    wanted = (target.st_dev, target.st_ino)
    for entry in proc.stdout.split(b"\0"):
        if not entry.startswith(b"120000 "):
            continue
        _meta, sep, name = entry.partition(b"\t")
        if not sep or not name:
            return True
        try:
            link_st = os.stat(root / os.fsdecode(name))
        except (FileNotFoundError, NotADirectoryError):
            continue
        except OSError:
            return True
        if (link_st.st_dev, link_st.st_ino) == wanted:
            return True
    return False


def may_alias_protected_inode(path: str, repo_root: str | Path) -> bool:
    """Cheap pre-check: can ``path`` be a second name for a protected file?

    ``collect_protected_inodes`` can fall back to walking every code root,
    which is too slow to run for every write outside the checkout. It stats
    through symlinks, so a file outside the checkout is protected when it
    has the inode of a protected name. A file gets such a second name in
    three ways:

    1. a hard link (``st_nlink > 1``);
    2. a symlink committed in the repository whose chain ends at the file
       (``Makefile -> /elsewhere/file``);
    3. on Linux, another mount of the same filesystem (bind mount).

    Return False only when none of the three is possible:

    - the target does not exist, or is not a regular file (no git call);
    - it has one link and no symlink in the repository index resolves to it,
      on a platform other than Linux;
    - on Linux, the same, and it lies on another device than the repository,
      or on the same mount as the repository; in both cases only when no
      mount point lies below the repository root (a protected file on such a
      submount could be reached through another mount of it).

    Every could-not-determine answer returns True so the caller keeps the
    walk. [SECD-05][SECD-01][DBG-10]
    """
    token = normalize_path_token(path)
    if not token:
        return False
    try:
        target = os.path.expanduser(token)
        try:
            st = os.stat(target)
        except (FileNotFoundError, NotADirectoryError):
            return False
        if not stat.S_ISREG(st.st_mode):
            return False
        if st.st_nlink > 1:
            return True
        if not str(repo_root).strip():
            return True
        root = Path(str(repo_root)).expanduser().resolve(strict=False)
        if _committed_symlink_may_resolve_to(root, st):
            return True
        if not sys.platform.startswith("linux"):
            return False
        root_st = os.stat(root)
        if _has_mount_below(root):
            return True
        if st.st_dev != root_st.st_dev:
            return False
        target_mnt = _mount_id(target, st)
        root_mnt = _mount_id(root, root_st)
        if target_mnt is None or root_mnt is None:
            return True
        return target_mnt != root_mnt
    except Exception:
        return True


def path_identifies_repo_root(
    path: str,
    repo_root: str | Path,
    *,
    protected_inodes: frozenset[tuple[int, int]] | set[tuple[int, int]] | None = None,
) -> bool:
    """Return True when ``path`` must be treated as the protected checkout.

    Used by the unrelativizable (``None``) arm: refuse spoofed in-repo spellings
    that defeat ``relative_to`` (case/symlink/bind-mount identity) while allowing
    genuine outsiders (``/dev/null``, ``$TMPDIR``, ``~``).

    Fail-closed [SEC-07]: when the identity check cannot complete (missing
    repo root, ``ValueError``/NUL, ``RuntimeError``/ELOOP, other OS errors on
    resolve), return True so protected-surface decisions refuse rather than
    allow. Empty/whitespace tokens remain False (no target).

    Optional ``protected_inodes``: if the candidate file's ``(st_dev, st_ino)``
    matches a protected-surface inode (hardlink outside the tree), refuse even
    when no ancestor is samefile with the repo root. [SECD-05][ARCH-13]
    [WEB-13][WEB-33]
    """
    token = normalize_path_token(path)
    if not token:
        return False
    if not str(repo_root).strip():
        # No basis for a protected-surface decision → refuse. [SEC-07]
        return True
    try:
        root = Path(str(repo_root)).expanduser().resolve(strict=False)
    except (OSError, ValueError, RuntimeError):
        return True
    try:
        if not root.exists():
            return True
    except (OSError, ValueError, RuntimeError):
        return True
    try:
        candidate = Path(token).expanduser().resolve(strict=False)
    except (OSError, ValueError, RuntimeError):
        # Cannot complete identity (NUL, ELOOP, permission) → refuse. [SEC-07]
        return True

    # Platform-robust ambiguity probe [SEC-07]. Path.resolve(strict=False) does
    # NOT raise on a symlink cycle on macOS (it returns the token unresolved),
    # unlike Linux where it raises OSError/ELOOP and is caught above. Without
    # this probe an ELOOP path falls through the parent walk as a genuine
    # outsider (current.exists() swallows ELOOP as False) and is wrongly allowed.
    # Probe with os.stat (follows symlinks; raises the cycle errno on both
    # platforms) and refuse on the inherent-ambiguity errnos only; ENOENT (a
    # not-yet-created write target) must continue to normal evaluation so real
    # in-repo write targets still resolve via the ancestor walk.
    try:
        os.stat(os.path.expanduser(token))
    except ValueError:
        return True
    except OSError as exc:
        if exc.errno in (errno.ELOOP, errno.ENAMETOOLONG):
            return True

    if protected_inodes:
        try:
            st = candidate.stat() if candidate.exists() else None
            if st is None:
                # Candidate may not exist yet (write target); try the raw token.
                try:
                    st = Path(token).expanduser().stat()
                except OSError:
                    st = None
            if st is not None and (st.st_dev, st.st_ino) in protected_inodes:
                return True
        except (OSError, ValueError, RuntimeError):
            # Ambiguous identity under protected-inode mode → refuse. [SEC-07]
            return True

    current = candidate
    seen: set[str] = set()
    while True:
        key = str(current)
        if key in seen:
            # Cycle in parent walk without matching root → refuse. [SEC-07]
            return True
        seen.add(key)
        try:
            if current.exists() and os.path.samefile(current, root):
                return True
        except (OSError, ValueError, RuntimeError):
            pass
        parent = current.parent
        if parent == current:
            break
        current = parent
    return False


def to_repo_relative(path: str, repo_root: str) -> str | None:
    """Map a path to a repo-relative posix string.

    Returns:
        - repo-relative posix string on success
        - ``""`` when the input is empty/whitespace
        - ``""`` when ``repo_root`` is empty (no basis → skip; shared contract
          with ``_bash_isolation_guard._to_repo_relative`` and
          ``guard-task-plan-findings._to_repo_relative``)
        - ``None`` when relativization fails after resolve

    ``None`` is the unrelativizable signal: callers apply ancestor-identity
    refusal (``path_identifies_repo_root``) rather than treating the token as
    absent or as an automatic block. [SECD-05][ARCH-13][WEB-13][WEB-33]

    Relative tokens resolve against ``repo_root``, not the hook process cwd —
    parity with ``_bash_isolation_guard._to_repo_relative`` so the same
    spelling cannot BLOCK via bash and ALLOW via ``check_file_edit`` when the
    hook cwd is outside the checkout. [SEC-01][ARCH-13][F-GA2-03]
    """
    normalized_path = normalize_path_token(path)
    if not normalized_path:
        return ""
    if not repo_root:
        # Shared contract: no basis → skip (empty string), never return the
        # original token (that made protected-path prefix checks miss).
        return ""
    try:
        root = Path(repo_root).expanduser().resolve(strict=False)
    except OSError:
        return None
    candidate = Path(normalized_path).expanduser()
    if not candidate.is_absolute():
        # Anchor relatives to repo_root (not process cwd). [F-GA2-03][SEC-01]
        try:
            candidate = (root / candidate).resolve(strict=False)
        except OSError:
            return normalized_path.replace("\\", "/").lstrip("/")
    else:
        try:
            candidate = candidate.resolve(strict=False)
        except OSError:
            pass
    try:
        # Normalize the relativization result (posix form) before policy match.
        return candidate.relative_to(root).as_posix()
    except ValueError:
        # Unrelativizable after resolve — caller decides via ancestor identity.
        return None


def extract_candidate_paths(tool_name: str, tool_input: dict[str, Any]) -> list[str]:
    file_path = _payload_value(tool_input, "filePath", "file_path")
    if tool_name != "apply_patch":
        if tool_name not in _EDIT_TOOLS and not (isinstance(file_path, str) and file_path.strip()):
            return []
        return [str(file_path)] if isinstance(file_path, str) and file_path.strip() else []

    patch_input = tool_input.get("input")
    if not isinstance(patch_input, str) or not patch_input.strip():
        return []

    paths: list[str] = []
    for line in patch_input.splitlines():
        if not line.startswith("*** ") or " File: " not in line:
            continue
        _, raw_path = line.split(" File: ", 1)
        parsed_path = raw_path.split(" -> ", 1)[0].strip()
        if parsed_path:
            paths.append(parsed_path)
    return paths


def check_file_edit(
    tool_name: str,
    tool_input: dict[str, Any],
    *,
    branch: str,
    repo_root: str,
    policy,
    protected_branches: set[str] | frozenset[str],
) -> tuple[str, list[str]] | None:
    if branch not in protected_branches:
        return None

    blocked_paths: list[str] = []
    seen: set[str] = set()
    protected_inodes: frozenset[tuple[int, int]] | None = None
    for raw_path in extract_candidate_paths(tool_name, tool_input):
        relative_path = to_repo_relative(raw_path, repo_root)
        if relative_path is None:
            # Unrelativizable after resolve: refuse when an existing ancestor
            # is samefile with repo_root (spoofed in-repo spelling) OR when
            # the candidate's inode matches a protected-surface file
            # (hardlink alias outside the tree). Genuine outsiders
            # (/dev/null, $TMPDIR, ~) continue unblocked. Do NOT call
            # resolve_path_branch here: it is cwd-sensitive on padded/quoted
            # tokens (fail-open). [SECD-05][ARCH-13][WEB-13][WEB-33][SEC-07]
            token = normalize_path_token(raw_path) or raw_path
            if token in seen:
                continue
            seen.add(token)
            # Walk the code roots only when this target can be a second
            # name for a protected file; the walk costs seconds. [DBG-10]
            if protected_inodes is None and may_alias_protected_inode(
                token, repo_root
            ):
                protected_inodes = collect_protected_inodes(repo_root, policy)
            if path_identifies_repo_root(
                token, repo_root, protected_inodes=protected_inodes
            ):
                blocked_paths.append(token)
            continue
        if not relative_path:
            continue
        if relative_path in seen:
            continue
        seen.add(relative_path)
        if not is_branch_isolation_protected_path(relative_path, policy):
            continue
        # Per-path worktree resolution: a file living inside a linked
        # worktree on a feature branch is not a main-branch edit even when
        # the harness cwd reports ``main``. Fall back to the harness
        # branch when the path is not inside any git working tree.
        # Normalize first so padded/quoted absolute spellings do not
        # re-anchor to the hook cwd. [SEC-01]
        per_path_branch = resolve_path_branch(normalize_path_token(raw_path) or raw_path)
        effective_branch = per_path_branch if per_path_branch else branch
        if effective_branch in protected_branches:
            blocked_paths.append(relative_path)

    if not blocked_paths:
        return None
    return branch, blocked_paths


def _path_has_symlink_ancestor(repo: Path, path: Path) -> bool:
    """Return True when any component of ``path`` under ``repo`` is a symlink.

    Files reached through a symlinked directory (e.g. ``.github/hooks`` →
    payload) belong to the symlink target. They should not be emitted under
    both that location and the link name when inspecting files on disk.
    """
    try:
        rel = path.relative_to(repo)
    except ValueError:
        return True
    cur = repo
    for part in rel.parts:
        cur = cur / part
        try:
            if cur.is_symlink():
                return True
        except OSError:
            return True
    return False


def find_dirty_protected_paths(
    *,
    branch: str,
    repo_root: str,
    policy,
    protected_branches: set[str] | frozenset[str],
) -> tuple[str, list[str]] | DirtyProtectedDegraded | None:
    """Return dirty protected paths on a protected branch, or a degrade signal.

    Return values (three-state):

    * ``None`` — allow: not a protected branch, or a successful clean probe
      with no dirty protected paths.
    * ``(branch, paths)`` — block: successful probe found dirty protected
      paths (ordinary dirty-paths message).
    * ``DirtyProtectedDegraded`` — block fail-closed: the git status probe
      or index inventory failed, path bases could not be reconciled, or a
      suppress-flagged protected entry could not be inspected.

    Status reports ordinary dirt. The index nominates tracked paths whose
    flags can hide worktree changes from status. A present flagged path
    remains dirty because its cleanliness cannot be established from either
    Git answer. Absent skip-worktree entries can be normal in sparse checkouts.
    """
    # Non-protected branches short-circuit to allow. A falsy scan root on a
    # *protected* branch is "could not determine", not clean — degrade.
    if branch not in protected_branches:
        return None
    if not repo_root:
        return DirtyProtectedDegraded(branch=branch)

    repo = Path(repo_root)

    # Path-base reconciliation: porcelain is always top-level-relative even
    # under ``-C <subdir>``. Unreconciled bases must not silently drop paths
    # (that would ALLOW).
    toplevel = _git_toplevel(repo)
    if toplevel is None:
        return DirtyProtectedDegraded(branch=branch)
    repo_prefix = _repo_prefix_under_toplevel(repo, toplevel)
    if repo_prefix is None:
        return DirtyProtectedDegraded(branch=branch)

    raw_dirty = _git_dirty_paths(repo)
    if raw_dirty is None:
        # Could not determine — fail CLOSED (distinct from clean / None).
        return DirtyProtectedDegraded(branch=branch)

    prefix = f"{repo_prefix}/" if repo_prefix else ""
    pass1_dirty: set[str] = set()
    embedded_repos: set[str] = set()
    for toplevel_rel in raw_dirty:
        if not toplevel_rel.startswith(prefix):
            continue
        candidate = toplevel_rel[len(prefix):]
        if candidate.endswith("/"):
            embedded_repos.add(candidate[:-1])
        pass1_dirty.add(candidate.rstrip("/"))

    index = _run_git_degraded(
        ["-C", str(repo), "ls-files", "-v", "--stage", "-z"],
        text=False,
    )
    if index is None or index.returncode != 0:
        return DirtyProtectedDegraded(branch=branch)

    if index.stdout and not index.stdout.endswith(b"\0"):
        return DirtyProtectedDegraded(branch=branch)
    suppressed: set[str] = set()
    for record in index.stdout.split(b"\0")[:-1]:
        metadata, separator, path = record.partition(b"\t")
        if not separator or not path or metadata[1:2] != b" ":
            return DirtyProtectedDegraded(branch=branch)
        tag = metadata[:1]
        if metadata[2:9] == b"160000 ":
            embedded_repos.add(os.fsdecode(path))
        if tag == b"S" or tag.islower():
            suppressed.add(os.fsdecode(path))

    # The outer Git index and status treat embedded checkouts as single paths.
    # Ask those checkouts for their candidates so protected files under them
    # are still visible, including files ignored by the embedded checkout.
    while embedded_repos:
        candidate = embedded_repos.pop()
        checkout = repo / candidate
        if _path_has_symlink_ancestor(repo, checkout):
            continue
        embedded = _embedded_checkout_paths(checkout)
        if embedded is None:
            return DirtyProtectedDegraded(branch=branch)
        files, gitlinks = embedded
        suppressed.update(f"{candidate}/{path}" for path in files)
        embedded_repos.update(f"{candidate}/{path}" for path in gitlinks)

    dirty_paths: list[str] = []
    for candidate in pass1_dirty | suppressed:
        if not is_branch_isolation_protected_path(candidate, policy):
            continue
        if find_permitted_main_surface(candidate, policy) is not None:
            continue
        if candidate not in pass1_dirty:
            try:
                mode = (repo / candidate).lstat().st_mode
            except (FileNotFoundError, NotADirectoryError):
                continue
            except OSError:
                return DirtyProtectedDegraded(branch=branch)
            if stat.S_ISDIR(mode) or _path_has_symlink_ancestor(repo, repo / candidate):
                continue
        dirty_paths.append(candidate)

    return (branch, sorted(dirty_paths)) if dirty_paths else None


def _embedded_checkout_paths(repo: Path) -> tuple[set[str], set[str]] | None:
    """List files and nested checkouts, including untracked and ignored entries."""
    try:
        (repo / ".git").lstat()
    except (FileNotFoundError, NotADirectoryError):
        return set(), set()
    except OSError:
        return None
    # A broken .git directory can make Git fall back to the outer repository.
    prefix = _run_git_degraded(["-C", str(repo), "rev-parse", "--show-prefix"], text=False)
    if prefix is None or prefix.returncode != 0 or prefix.stdout != b"\n":
        return None
    result = _run_git_degraded(
        ["-C", str(repo), "ls-files", "-t", "--stage", "--cached", "--others", "-z"],
        text=False,
    )
    if result is None or result.returncode != 0:
        return None
    if result.stdout and not result.stdout.endswith(b"\0"):
        return None
    files: set[str] = set()
    gitlinks: set[str] = set()
    for record in result.stdout.split(b"\0")[:-1]:
        if record.startswith(b"? "):
            path = record[2:]
            is_gitlink = path.endswith(b"/")
        else:
            metadata, separator, path = record.partition(b"\t")
            if not separator or metadata[1:2] != b" ":
                return None
            is_gitlink = metadata[2:9] == b"160000 "
        if not path:
            return None
        if is_gitlink:
            gitlinks.add(os.fsdecode(path.rstrip(b"/")))
        else:
            files.add(os.fsdecode(path))
    return files, gitlinks


def _run_git_degraded(
    args: list[str],
    *,
    timeout: float | None = None,
    text: bool = True,
    input: bytes | str | None = None,
    clear_location: bool = False,
) -> subprocess.CompletedProcess | None:
    """Run a guard git command; degrade loudly on timeout/OSError instead of crashing.

    Timeout precedence: an explicit ``timeout=`` from the caller always wins.
    When the caller passes nothing, the budget is ``WORKBAY_GUARD_GIT_TIMEOUT``
    if it holds a positive finite float, else ``DEFAULT_GUARD_GIT_TIMEOUT_S``
    (5.0s). See ``_guard_git_timeout_s``.

    Hardenings (internal, [RES-03]/[AGT-10]):

    * ``-c core.fsmonitor=false`` — the observed 5s stalls come from the
      fsmonitor daemon over a slow volume; the guard's scans must not depend
      on it.
    * ``GIT_OPTIONAL_LOCKS=0`` in the child env plus ``--no-optional-locks``
      (internal, live repro 2026-09-05 after merge 1b900a2bb): ``git
      status`` opportunistically refreshes the index under ``.git/index.lock``;
      when the timeout killed it mid-refresh the stale 0-byte lock survived and
      the next ``make slice-commit`` died with ``git_index_lock_held``. With
      optional locks disabled a read-only scan never takes the lock, so a
      timeout kill cannot poison the repository. The env is a *copy* of
      ``os.environ`` with the key set — the caller's PATH/HOME/etc. are kept.
    * ``GIT_*_PATHSPECS`` mode variables are dropped from that copy. A hook
      inherits them from e.g. ``git --literal-pathspecs push``; literal mode
      would turn the pass-1 surface wildcards into exact names and a scoped
      status would miss dirty state instead of failing.
    * ``WORKBAY_GUARD_GIT_TIMEOUT`` makes the budget operator-tunable and the
      timeout warning names it, so a slow volume is fixed by a knob rather than
      by editing the hook.
    * ``subprocess.TimeoutExpired`` and ``OSError`` (including
      ``[Errno 7] Argument list too long``) are caught and reported as a
      WARNING with a ``None`` return (could-not-determine), so a slow or
      oversized git call degrades the check instead of aborting the whole
      hook with a raw traceback ([OBS-08]: "no answer" is a distinct outcome,
      not a crash). Callers already fail closed on ``None``.
    * ``text`` defaults to True for non-``-z`` callers (stable str return
      type). Callers that request ``git … -z`` MUST pass ``text=False`` so
      path bytes (including CR) are not rewritten by universal-newlines
      before NUL-splitting / ``os.fsdecode``.
    * ``input`` feeds stdin for batched git commands without forking once per
      path.
    * ``clear_location`` drops repository-local Git environment overrides for
      probes that must consult the explicitly selected checkout.
    """
    if timeout is None:
        timeout = _guard_git_timeout_s()
    cmd = ["git", "-c", "core.fsmonitor=false", "--no-optional-locks", *args]
    env = dict(os.environ)
    env["GIT_OPTIONAL_LOCKS"] = "0"
    for key in ("GIT_LITERAL_PATHSPECS", "GIT_GLOB_PATHSPECS", "GIT_NOGLOB_PATHSPECS", "GIT_ICASE_PATHSPECS"):
        env.pop(key, None)
    if clear_location:
        # Git's repository-local environment (git rev-parse --local-env-vars)
        # plus discovery and namespace overrides. Preserve the user's global
        # exclude configuration while preventing another index or worktree
        # from authorizing a smaller inode set.
        for key in (
            "GIT_ALTERNATE_OBJECT_DIRECTORIES", "GIT_CONFIG", "GIT_CONFIG_PARAMETERS",
            "GIT_CONFIG_COUNT", "GIT_OBJECT_DIRECTORY", "GIT_DIR", "GIT_WORK_TREE",
            "GIT_IMPLICIT_WORK_TREE", "GIT_GRAFT_FILE", "GIT_INDEX_FILE",
            "GIT_NO_REPLACE_OBJECTS", "GIT_REPLACE_REF_BASE", "GIT_PREFIX",
            "GIT_SHALLOW_FILE", "GIT_COMMON_DIR", "GIT_NAMESPACE",
            "GIT_CEILING_DIRECTORIES", "GIT_DISCOVERY_ACROSS_FILESYSTEM",
        ):
            env.pop(key, None)
        for key in tuple(env):
            if key.startswith(("GIT_CONFIG_KEY_", "GIT_CONFIG_VALUE_")):
                env.pop(key)
    try:
        return subprocess.run(
            cmd,
            capture_output=True,
            text=text,
            timeout=timeout,
            check=False,
            input=input,
            env=env,
        )
    except subprocess.TimeoutExpired:
        preview = " ".join(args[2:5]) if len(args) > 2 else " ".join(args)
        print(
            f"warning: `git {preview}` timed out after {timeout:g}s; the guard "
            "degrades this scan to could-not-determine instead of crashing. "
            "The scan ran with optional locks disabled (GIT_OPTIONAL_LOCKS=0), "
            "so no stale .git/index.lock was left behind. Raise the budget with "
            f"{GUARD_GIT_TIMEOUT_ENV}=<seconds> on a slow volume. "
            "Verify with `git status` by hand if in doubt.",
            file=sys.stderr,
        )
        return None
    except OSError as exc:
        preview = " ".join(args[2:5]) if len(args) > 2 else " ".join(args)
        print(
            f"warning: `git {preview}` failed ({exc}); the guard degrades this "
            "scan to could-not-determine instead of crashing. Verify with "
            "`git status` by hand if in doubt.",
            file=sys.stderr,
        )
        return None


def _git_dirty_paths(repo_root: Path) -> list[str] | None:
    """Return dirty repo-relative paths, or ``None`` when the probe degraded.

    Distinguishes three outcomes:

    * ``None`` — could not determine (``_run_git_degraded`` returned ``None``,
      or ``git status`` exited non-zero). Callers must fail closed.
    * ``[]`` — successful probe with empty porcelain (genuinely clean tree).
    * non-empty ``list[str]`` — successful probe with dirty paths.

    Bytes mode: ``-z`` paths must not pass through ``text=True`` (CR→LF).
    """
    proc = _run_git_degraded(
        ["-C", str(repo_root), "status", "--porcelain=v1", "-z", "--untracked-files=all"],
        text=False,
    )
    if proc is None or proc.returncode != 0:
        return None
    if not proc.stdout:
        return []
    if not proc.stdout.endswith(b"\0"):
        return None
    return _parse_porcelain_z_paths(proc.stdout, normalize=False)


def _git_toplevel(repo: Path) -> Path | None:
    """Return the absolute git top-level for ``repo``, or ``None`` if unavailable."""
    proc = _run_git_degraded(
        ["-C", str(repo), "rev-parse", "--show-toplevel"],
    )
    if proc is None or proc.returncode != 0:
        return None
    raw = (proc.stdout or "").strip()
    if not raw:
        return None
    try:
        return Path(raw).resolve()
    except OSError:
        return None


def _repo_prefix_under_toplevel(repo: Path, toplevel: Path) -> str | None:
    """Return ``repo`` as a POSIX path relative to ``toplevel``.

    Empty string means ``repo`` *is* the top-level. ``None`` means ``repo`` is
    not under the top-level (cannot reconcile path bases).
    """
    try:
        rel = repo.resolve().relative_to(toplevel.resolve())
    except (ValueError, OSError):
        return None
    text = rel.as_posix()
    return "" if text == "." else text


def _toplevel_path_to_repo_relative(toplevel_rel: str, repo_prefix: str) -> str | None:
    """Map a git top-level-relative path onto ``repo_root``-relative form.

    ``git status --porcelain`` always emits top-level-relative paths, even when
    invoked with ``-C <subdir>``. Pass-2 candidates and ``ls-files`` pathspecs
    are ``repo_root``-relative. Returns ``None`` when the path lies outside
    ``repo_root``.
    """
    normalized = toplevel_rel.replace("\\", "/").lstrip("/").rstrip("/")
    if not repo_prefix:
        return normalized
    if normalized == repo_prefix:
        return ""
    prefix = repo_prefix + "/"
    if normalized.startswith(prefix):
        return normalized[len(prefix) :]
    return None


def find_dirty_state_files(*, repo_root: str, policy) -> list[str]:
    """Return the runtime state files that are dirty on the current worktree.

    The post-merge ``check-main-clean`` tripwire (internal) consumes
    this helper. It combines two passes so state paths that Git reports at
    directory granularity still resolve to concrete files, while ignored
    untracked local projections stay non-blocking:

    1. ``git status --porcelain=v1 --untracked-files=all --ignored`` scoped
       to ``policy.state_dirty_surfaces`` captures tracked-modified,
       untracked, and ignored entries that Git can see on those surfaces.
       Each entry is filtered through ``is_state_dirty_path`` and
       ignored-untracked paths are dropped so planning artefacts, code
       edits, and by-design local handoff files never trip this surface.
       On success, the full porcelain path set is retained so pass 2 can
       decide tracked-cleanliness without re-spawning status per path.
       Porcelain paths are always top-level-relative; they are normalized to
       ``repo_root``-relative form before comparison. When the git top-level
       cannot be resolved (or ``repo_root`` is not under it), pass 1 is
       treated as degraded so subtraction fails closed rather than matching
       against an incompatible path base.
    2. A direct filesystem walk over every pattern in
       ``policy.state_dirty_surfaces`` catches state paths that git
       summarises at the directory level (e.g. ``!! .task-state/``) or
       that exist on disk but are otherwise invisible to Git. The same
       ignored-untracked filter keeps generated local handoff projections
       from making the main control-plane checkout unpushable.

       Pass 2 then *subtracts* paths that are positively proven
       tracked-and-clean: present in a batched ``git ls-files -v`` with a
       plain ``H`` index tag (not ``S`` skip-worktree, not a lowercase
       assume-unchanged tag, not any other flag) **and** absent from the
       pass-1 porcelain dirty set. When pass 1 degraded (timeout /
       non-zero / ``None`` / unreconciled path bases), a path-scoped
       porcelain fallback is used instead of the batched dirty set. Fail
       CLOSED: unknown index tags, missing batch results, timeouts, or
       non-zero git exits keep the path flagged dirty — only the proven
       tracked+clean+no-suppress-flag case is excluded. On-disk existence
       alone does **not** trip the tripwire for a committed, unmodified,
       unflagged state file.

    Returns a sorted, de-duplicated list of repo-relative POSIX paths.
    """
    repo = Path(repo_root) if repo_root else None
    if repo is None or not repo.is_dir():
        return []

    found: set[str] = set()
    pass1_ok = False
    pass1_dirty: set[str] = set()

    # Resolve the git top-level once so porcelain (always top-level-relative)
    # and repo_root-relative candidates share one path base. When this fails,
    # subtraction must not treat mismatched forms as "absent from dirty set".
    toplevel = _git_toplevel(repo)
    repo_prefix: str | None = (
        _repo_prefix_under_toplevel(repo, toplevel) if toplevel is not None else None
    )
    bases_reconciled = repo_prefix is not None

    # Pass 1 — git status with --ignored, restricted to the policy surfaces
    # so ignored trees elsewhere in the checkout are never enumerated. The
    # patterns go in as default (non-``:(glob)``) pathspecs: there ``*`` may
    # cross ``/`` like ``fnmatch`` in ``is_state_dirty_path``, so the scope is
    # a superset of the surfaces. ``:(glob)`` would stop ``packages/*/...`` at
    # one directory level and a deeper dirty path would read as clean. An
    # empty surface list must not become an unscoped status.
    # Bytes mode required for ``-z`` (see ``_run_git_degraded``).
    surface_pathspecs = [surface.pattern for surface in policy.state_dirty_surfaces]
    proc = None
    if surface_pathspecs:
        proc = _run_git_degraded(
            [
                "-C",
                str(repo),
                "status",
                "--porcelain=v1",
                "-z",
                "--untracked-files=all",
                "--ignored",
                "--",
                *surface_pathspecs,
            ],
            text=False,
        )
    if proc is not None and proc.returncode == 0 and bases_reconciled:
        # Only mark pass1 usable when path bases can be reconciled; otherwise
        # fall through to path-scoped porcelain (fail closed on mismatch).
        assert repo_prefix is not None  # for type checkers; gated by bases_reconciled
        pass1_ok = True
        if proc.stdout:
            for toplevel_rel in _parse_porcelain_z_paths(proc.stdout):
                normalized = _toplevel_path_to_repo_relative(toplevel_rel, repo_prefix)
                if normalized is None:
                    continue
                pass1_dirty.add(normalized)
                if is_state_dirty_path(normalized, policy) and not _is_untracked_ignored_path(
                    repo, normalized
                ):
                    found.add(normalized)
    elif proc is not None and proc.returncode == 0 and not bases_reconciled:
        # Status itself succeeded but we cannot safely map paths onto
        # repo_root. Leave pass1_ok False so subtraction uses the path-scoped
        # fallback (or keeps candidates dirty) rather than a vacuous match.
        pass

    # Pass 2 — direct filesystem walk for every state surface pattern.
    # Necessary because ``git status --ignored`` often collapses an
    # ignored directory into one entry (``!! .task-state/``) instead of
    # listing the individual files beneath it, and the tripwire needs to
    # name the specific dirty file. Collect candidates first so index-tag
    # and (when needed) cleanliness checks can be batched / reused.
    candidates: list[str] = []
    for surface in policy.state_dirty_surfaces:
        for path in _surface_filesystem_matches(repo, surface.pattern):
            try:
                rel = path.relative_to(repo).as_posix()
            except ValueError:
                continue
            if is_state_dirty_path(rel, policy) and not _is_untracked_ignored_path(repo, rel):
                candidates.append(rel)

    index_tags = _batch_ls_files_v_tags(repo, candidates)
    for rel in candidates:
        if not _is_tracked_clean_no_suppress(
            repo,
            rel,
            index_tags=index_tags,
            pass1_ok=pass1_ok,
            pass1_dirty=pass1_dirty,
        ):
            found.add(rel)

    return sorted(found)


def _decode_git_z_path(raw: bytes | str) -> str:
    """Decode a single path field from ``git … -z`` output.

    Bytes mode uses ``os.fsdecode`` (surrogateescape) so undecodable path
    bytes round-trip and CR is preserved. Str input is accepted for
    non-``-z`` / test fixtures that already decoded text.
    """
    if isinstance(raw, bytes):
        return os.fsdecode(raw)
    return raw


def _parse_porcelain_z_paths(stdout: bytes | str, *, normalize: bool = True) -> list[str]:
    """Parse ``git status --porcelain=v1 -z`` into normalized repo-relative paths.

    Prefer bytes stdout from ``_run_git_degraded(..., text=False)`` so CR and
    other non-newline path bytes are not rewritten by universal-newlines.
    """
    paths: list[str] = []
    if isinstance(stdout, bytes):
        entries: list[bytes | str] = stdout.split(b"\0")
    else:
        entries = stdout.split("\0")
    index = 0
    while index < len(entries):
        entry = entries[index]
        index += 1
        if not entry:
            continue
        # Status is always two ASCII bytes/chars; path follows the space.
        if isinstance(entry, bytes):
            if len(entry) < 3:
                continue
            status = entry[:2].decode("ascii", errors="replace")
            raw_path = _decode_git_z_path(entry[3:])
        else:
            status = entry[:2]
            raw_path = entry[3:]
        if normalize:
            raw_path = raw_path.replace("\\", "/").lstrip("/").rstrip("/")
        if raw_path:
            paths.append(raw_path)
        if any(code in status for code in "RC") and index < len(entries):
            renamed_text = _decode_git_z_path(entries[index])
            index += 1
            if normalize:
                renamed_text = renamed_text.replace("\\", "/").lstrip("/").rstrip("/")
            if renamed_text:
                paths.append(renamed_text)
    return paths


# Keep spawn count O(1) for ordinary state-surface walks. Chunk only when a
# candidate set is large enough that a single argv risks E2BIG / OSError.
# Bounds chosen well under typical ARG_MAX (~2MiB) while still covering tens of
# thousands of paths via a handful of spawns rather than one-per-path.
_LS_FILES_V_MAX_PATHS = 1024
_LS_FILES_V_MAX_ARGV_BYTES = 64 * 1024


def _chunk_pathspecs(
    paths: list[str],
    *,
    max_paths: int = _LS_FILES_V_MAX_PATHS,
    max_argv_bytes: int = _LS_FILES_V_MAX_ARGV_BYTES,
) -> list[list[str]]:
    """Split pathspecs into argv-safe batches (O(1) spawns in the common case).

    A single pathspec longer than ``max_argv_bytes`` is emitted as its own
    chunk (not co-packed with neighbours). That spawn may still raise
    OSError / degrade to ``None`` (fail-closed dirty) on a tight ARG_MAX —
    preferred over silently packing an oversized path with other pathspecs
    or skipping the path without a documented fail-closed outcome.
    """
    if not paths:
        return []
    chunks: list[list[str]] = []
    current: list[str] = []
    current_bytes = 0
    for path in paths:
        path_bytes = len(path.encode("utf-8", errors="surrogateescape")) + 1
        if current and (
            len(current) >= max_paths or current_bytes + path_bytes > max_argv_bytes
        ):
            chunks.append(current)
            current = []
            current_bytes = 0
        current.append(path)
        current_bytes += path_bytes
        # Note: an oversized singleton (path_bytes > max_argv_bytes) is left
        # in ``current`` and emitted by the loop-top flush on the next path
        # or by the trailing flush — an explicit mid-loop singleton flush is
        # a no-op (same chunk boundaries either way). The docstring above
        # still documents the accepted degrade when that spawn hits ARG_MAX.
    if current:
        chunks.append(current)
    return chunks


def _parse_ls_files_v_z_tags(stdout: bytes | str) -> dict[str, str]:
    """Parse ``git ls-files -v -z`` stdout into ``{path: tag}``.

    Prefer bytes stdout from ``_run_git_degraded(..., text=False)`` so CR in
    paths is preserved (text mode would rewrite CR→LF and break tag lookup).
    """
    tags: dict[str, str] = {}
    if isinstance(stdout, bytes):
        records: list[bytes | str] = (stdout or b"").split(b"\0")
    else:
        records = (stdout or "").split("\0")
    for record in records:
        if not record:
            continue
        # Record shape is still ``<tag><space><path>``; ``-z`` only changes the
        # terminator and disables quotePath (verified against real git output).
        if isinstance(record, bytes):
            if len(record) < 3 or record[1:2] != b" ":
                continue
            tag = chr(record[0])
            path = _decode_git_z_path(record[2:]).replace("\\", "/").lstrip("/")
        else:
            if len(record) < 3 or record[1] != " ":
                continue
            tag = record[0]
            path = record[2:].replace("\\", "/").lstrip("/")
        if path:
            tags[path] = tag
    return tags


def _batch_ls_files_v_tags(repo: Path, rel_paths: list[str]) -> dict[str, str] | None:
    """Return ``{path: index_tag}`` from batched ``git ls-files -v -z`` calls.

    Tags follow ``git ls-files -v``: ``H`` is a normal cached entry, ``S`` is
    skip-worktree, and a **lowercase** letter marks assume-unchanged. ``-z``
    disables C-quoting so non-ASCII paths match the raw pathspecs used as
    dict keys. Pathspecs are chunked so huge candidate sets do not hit
    ``OSError: [Errno 7] Argument list too long``. Returns ``None`` on timeout
    / OSError / non-zero so callers fail closed.

    ``-z`` spawns use bytes mode (``text=False``) so path bytes are matched
    against raw filesystem candidates after ``os.fsdecode``.
    """
    if not rel_paths:
        return {}
    # De-dupe while preserving order for stable command lines in tests.
    unique = list(dict.fromkeys(rel_paths))
    tags: dict[str, str] = {}
    for chunk in _chunk_pathspecs(unique):
        # ``-z``: NUL-terminated records, no quotePath; bytes stdout required.
        proc = _run_git_degraded(
            ["-C", str(repo), "ls-files", "-v", "-z", "--", *chunk],
            text=False,
        )
        if proc is None or proc.returncode != 0:
            return None
        tags.update(_parse_ls_files_v_z_tags(proc.stdout or b""))
    return tags


def _is_tracked_clean_no_suppress(
    repo: Path,
    rel_path: str,
    *,
    index_tags: dict[str, str] | None,
    pass1_ok: bool,
    pass1_dirty: set[str],
) -> bool:
    """Return True only when ``rel_path`` may be subtracted as tracked-and-clean.

    A path is subtractable only when all of the following hold:

    * ``git ls-files -v`` reports it with a plain ``H`` tag (no skip-worktree,
      assume-unchanged, or other index flag that suppresses porcelain);
    * it has no porcelain dirt — taken from the pass-1 dirty set when pass 1
      succeeded, otherwise from a path-scoped status fallback.

    Fail CLOSED: missing/failed index-tag batch, non-``H`` tag, pass-1
    degraded without a successful clean fallback, timeout, or non-zero git
    exit → ``False`` (path stays flagged dirty).
    """
    if index_tags is None:
        return False
    if index_tags.get(rel_path) != "H":
        return False
    if pass1_ok:
        return rel_path not in pass1_dirty
    # Pass 1 degraded: fall back to one path-scoped porcelain check.
    return _path_porcelain_is_clean(repo, rel_path)


def _path_porcelain_is_clean(repo: Path, rel_path: str) -> bool:
    """Fail-closed path-scoped porcelain cleanliness (fallback only)."""
    status = _run_git_degraded(
        [
            "-C",
            str(repo),
            "status",
            "--porcelain=v1",
            "--untracked-files=all",
            "--",
            rel_path,
        ],
    )
    if status is None or status.returncode != 0:
        return False
    return not (status.stdout or "").strip()


def _is_tracked_and_clean(repo: Path, rel_path: str) -> bool:
    """Compatibility helper: tracked + plain ``H`` + porcelain-clean.

    Prefer the batched path inside ``find_dirty_state_files``. This single-path
    form is retained for direct callers/tests and keeps the same fail-closed
    contract (including the index-flag rule).
    """
    tags = _batch_ls_files_v_tags(repo, [rel_path])
    return _is_tracked_clean_no_suppress(
        repo,
        rel_path,
        index_tags=tags,
        pass1_ok=False,
        pass1_dirty=set(),
    )


def _is_untracked_ignored_path(repo: Path, rel_path: str) -> bool:
    """Return True when Git classifies ``rel_path`` as ignored local state.

    Generated handoff projections are intentionally ignored in this repo.
    Their mere existence should not make ``check-main-clean`` fail, but a
    tracked state surface that becomes modified must still block.
    """
    tracked = _run_git_degraded(
        ["-C", str(repo), "ls-files", "--error-unmatch", "--", rel_path],
    )
    if tracked is not None and tracked.returncode == 0:
        return False
    ignored = _run_git_degraded(
        ["-C", str(repo), "check-ignore", "-q", "--", rel_path],
    )
    # Timeout (None) keeps the path flagged — conservative, and the finding
    # names the concrete path so the operator can judge it directly.
    return ignored is not None and ignored.returncode == 0


def _surface_filesystem_matches(repo: Path, pattern: str):
    """Yield existing files under ``repo`` that match a YAML-style glob.

    Supports the subset used by ``state_dirty_surfaces``:

    - literal paths (``CLAUDE.md``)
    - shallow globs handled by ``Path.glob`` (``foo/*.json``)
    - trailing ``**`` recursion (``.task-state/**``,
      ``docs/tasks/archive/**``)

    The walker yields file paths only (directories are skipped) so the
    caller can normalise them to repo-relative POSIX strings without
    re-checking ``is_file``. Paths that only exist through a symlinked
    directory are omitted.
    """
    if "**" in pattern:
        head, _, _ = pattern.partition("**")
        head = head.rstrip("/")
        base = repo / head if head else repo
        try:
            if base.is_symlink():
                return
        except OSError:
            return
        if base.is_file():
            if not _path_has_symlink_ancestor(repo, base):
                yield base
            return
        if base.is_dir():
            # Prefer os.walk(followlinks=False) over Path.rglob so symlink
            # directories under the surface head are never entered.
            for dirpath, dirnames, filenames in os.walk(base, followlinks=False):
                dirnames[:] = [
                    d for d in dirnames if not (Path(dirpath) / d).is_symlink()
                ]
                for name in filenames:
                    entry = Path(dirpath) / name
                    if entry.is_file() and not _path_has_symlink_ancestor(repo, entry):
                        yield entry
        return
    try:
        matches = list(repo.glob(pattern))
    except (OSError, ValueError):
        return
    for match in matches:
        if match.is_file() and not _path_has_symlink_ancestor(repo, match):
            yield match
