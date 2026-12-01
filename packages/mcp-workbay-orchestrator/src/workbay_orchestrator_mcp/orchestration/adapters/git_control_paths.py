"""Git-control-path classifier for remote-exec patch quarantine.

Extracted from ``remote_exec.py`` so fold / hunk-budget / header parsing have a
dedicated seam (the adapter stays the caller of ``patch_touches_git_control_paths``).
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from enum import Enum, auto
from fnmatch import fnmatchcase
from pathlib import Path
from typing import Literal

_C_QUOTED_PATH = re.compile(r'"(?:\\.|[^"\\])*"')
_UNIFIED_TIMESTAMP = re.compile(
    r"[ \t](?:[0-9]{2})?[0-9]{2}-[0-9]{2}-[0-9]{2}"
    r" [0-9]{2}:[0-9]{2}:[0-9]{2}(?:\.[0-9]+)?(?: [+-][0-9]{2}:?[0-9]{2})?$"
)
_UNIFIED_HEADER = re.compile(r"^(---|\+\+\+)[ \t]+(.*)$")
_RENAME_COPY_HEADER = re.compile(r"^(rename|copy) (from|to) (.*)$")
_FILE_CHANGE_HEADER = re.compile(
    r"^(?:old mode|new mode|new file mode|deleted file mode|index|Binary files) |^GIT binary patch$"
)
_MBOX_ENVELOPE = re.compile(r"From (?:[0-9a-fA-F]{40}|[0-9a-fA-F]{64}) ([^\x00]+)")
_FORMAT_PATCH_DATE = "Mon Sep 17 00:00:00 2001"
_MBOX_MAIL_HEADERS = ("From:", "Date:", "Subject:", "Message-Id:")
# Each split copies and dequotes both operands. Bound the number of attempts.
_MAX_GIT_HEADER_SPLITS = 128
_MAX_GIT_HEADER_LENGTH = 32 * 1024
# Counts default to 1. Bound numeric fields before converting them to int.
_HUNK_HEADER_RE = re.compile(r"^@@\s+-[0-9]{1,10}(?:,([0-9]{1,10}))?\s+\+[0-9]{1,10}(?:,([0-9]{1,10}))?\s+@@")
_SYMLINK_MODE_RE = re.compile(
    r"(?:(new file mode|deleted file mode|new mode|old mode)|index [0-9a-f]+\.\.[0-9a-f]+) 120000",
)

#: Paths a remote lane can poison now that ``.git`` is writable. A patch that
#: touches any of these is quarantined on the host before ``git apply``.
#:
#: Host ``core.hooksPath`` is ``scripts/hooks/git``, but those entrypoints
#: resolve GUARD_DIR to the parent and exec sibling helpers
#: (``scripts/hooks/check_branch_naming.py`` and friends). The tracked payload
#: twin under ``packages/workbay-system/.../payload/scripts/hooks/`` is the
#: dogfood-link symlink target — rewriting it is the same hook-exec surface.
#: Harness dispatch configuration and handlers are control paths too: Claude
#: reads root ``.claude/settings*.json``, Codex reads ``.codex/hooks.json``,
#: GitHub handlers live under ``.github/hooks/`` (also in the tracked payload
#: source. Package sources imported by hooks are resolved dynamically by
#: ``hook_reach`` rather than being maintained as a path list here.
_GIT_CONTROL_EXACT = frozenset(
    {
        "packages/workbay-protocol/src/workbay_protocol/branch_naming.py",
        ".gitattributes",
        ".gitmodules",
        ".git",
        ".github/hooks",
        ".codex/hooks.json",
        ".agents/plugins.json",
        ".workbay/generated/plugins/workbay-system/effective/agy/hooks.json",
        ".workbay/generated/plugins/workbay-system/effective/agy/mcp_config.json",
        "scripts/hooks",
        "scripts/hooks/git",
        "packages/workbay-system/workbay_system/payload/.github/hooks",
        "packages/workbay-system/workbay_system/payload/scripts/hooks",
    }
)
_GIT_CONTROL_PREFIXES = (
    ".git/",
    ".github/hooks/",
    "packages/workbay-system/workbay_system/payload/.github/hooks/",
    "scripts/hooks/",
    "packages/workbay-system/workbay_system/payload/scripts/hooks/",
)
_GIT_CONTROL_ROOT_GLOBS = (".claude/settings*.json",)
_GIT_CONTROL_BASENAMES = frozenset({".gitattributes", ".gitmodules"})
_GIT_CONTROL_EXACT_FOLD = frozenset(p.casefold() for p in _GIT_CONTROL_EXACT)
_GIT_CONTROL_PREFIXES_FOLD = tuple(p.casefold() for p in _GIT_CONTROL_PREFIXES)
_GIT_CONTROL_ROOT_GLOBS_FOLD = tuple(p.casefold() for p in _GIT_CONTROL_ROOT_GLOBS)
_GIT_CONTROL_BASENAMES_FOLD = frozenset(p.casefold() for p in _GIT_CONTROL_BASENAMES)

#: Git C-style simple escapes (``quote.c`` / ``unquote_c_style``).
_C_STYLE_SIMPLE_ESCAPES = {
    "a": "\a",
    "b": "\b",
    "t": "\t",
    "n": "\n",
    "v": "\v",
    "f": "\f",
    "r": "\r",
    '"': '"',
    "\\": "\\",
}


def _dequote_c_style(token: str) -> str | None:
    """Undo git's C-style path quoting (``quote.c`` / ``unquote_c_style``)."""
    if not token.startswith('"'):
        return token if token and not any(char in token for char in '"\t') else None
    if not _C_QUOTED_PATH.fullmatch(token):
        return None
    inner = token[1:-1]
    out = bytearray()
    i = 0
    n = len(inner)
    while i < n:
        ch = inner[i]
        if ch != "\\" or i + 1 >= n:
            out.extend(ch.encode("utf-8", "surrogateescape"))
            i += 1
            continue
        nxt = inner[i + 1]
        simple = _C_STYLE_SIMPLE_ESCAPES.get(nxt)
        if simple is not None:
            out.extend(simple.encode("ascii"))
            i += 2
            continue
        octal = inner[i + 1 : i + 4]
        if re.fullmatch(r"[0-3][0-7]{2}", octal):
            out.append(int(octal, 8))
            i += 4
            continue
        return None
    return out.decode("utf-8", "surrogateescape")


def _git_header_pairs(header: str) -> list[tuple[str, str]]:
    """Enumerate valid splits, since Git leaves spaces in filenames unquoted."""
    if len(header) > _MAX_GIT_HEADER_LENGTH:
        return []
    pairs = []
    quote = _C_QUOTED_PATH.match(header)
    start = quote.end() if quote else 0
    for count, separator in enumerate(re.finditer(r"[ \t]", header[start:]), start=1):
        if count > _MAX_GIT_HEADER_SPLITS:
            return []
        split = start + separator.start()
        left = _dequote_c_style(header[:split])
        right = _dequote_c_style(header[split + 1 :])
        if left and right and not left.startswith((" ", "\t")) and not right.startswith((" ", "\t")):
            pairs.append((left, right))
    return pairs


def _unified_path(header: str, *, traditional: bool) -> str | None:
    if header.startswith('"'):
        quote = _C_QUOTED_PATH.match(header)
        if quote and (quote.end() == len(header) or header[quote.end()] in " \t"):
            return _dequote_c_style(quote.group())
        return None
    # Git's traditional parser recognizes a timestamp at the end of the line.
    # Its space-delimited form strips every space preceding the date.
    timestamp = _UNIFIED_TIMESTAMP.search(header) if traditional else None
    if timestamp is not None:
        path = header[: timestamp.start()]
        if header[timestamp.start()] == " ":
            path = path.rstrip(" ")
    else:
        path = header.partition("\t")[0]
        if "\v" in path or "\f" in path:
            return None
    return _dequote_c_style(path)


def _strip_p1_prefix(path: str) -> str:
    """Strip one leading path component, matching host ``git apply -p1``."""
    slash = path.find("/")
    if slash <= 0:
        return path
    return path[slash + 1 :]


def _collapse_dot_slash(path: str) -> str:
    """Fold ``./`` segments and collapse duplicate slashes.

    ``+++ b/./.git/config`` must become ``.git/config`` after p1-strip so the
    ``.git/`` prefix match (and the ``.git`` path-segment reject) can fire.
    ``..`` segments are dropped with their parent so ``foo/../.git/config``
    cannot hide a control path. Fail-closed: an empty result stays empty.
    """
    parts: list[str] = []
    for part in path.split("/"):
        if part in ("", "."):
            continue
        if part == "..":
            if parts:
                parts.pop()
            continue
        parts.append(part)
    collapsed = "/".join(parts)
    if path.startswith("/"):
        return "/" + collapsed if collapsed else "/"
    return collapsed


def _path_has_dot_git_segment(path: str) -> bool:
    """True when any path component is exactly ``.git`` (case-folded)."""
    return any(seg == ".git" for seg in path.split("/"))


def _parse_hunk_header(line: str) -> tuple[int, int] | None:
    """Return ``(oldcount, newcount)`` or ``None`` if *line* is not a hunk header.

    Omitted counts default to 1, matching unified-diff / ``git apply``.
    """
    match = _HUNK_HEADER_RE.match(line)
    if match is None:
        return None
    old, new = match.groups()
    old_count = int(old) if old is not None else 1
    new_count = int(new) if new is not None else 1
    return old_count, new_count


def _folded_is_git_control_path(folded: str) -> bool:
    """Case-insensitive match against the known control-path tokens and globs."""
    if folded in _GIT_CONTROL_EXACT_FOLD:
        return True
    if folded.startswith(_GIT_CONTROL_PREFIXES_FOLD):
        return True
    parent, separator, basename = folded.rpartition("/")
    if separator and any(
        parent == pattern.rpartition("/")[0] and fnmatchcase(basename, pattern.rpartition("/")[2])
        for pattern in _GIT_CONTROL_ROOT_GLOBS_FOLD
    ):
        return True
    basename = folded.rsplit("/", 1)[-1]
    return basename in _GIT_CONTROL_BASENAMES_FOLD


def _is_git_control_path(path: str) -> bool:
    """Return True when *path* is a git control path the host must not apply.

    Tests both the normalized path and the ``-p1``-stripped form so a custom
    first component (or a literal ``a/`` / ``b/``) cannot hide a control path.
    Control-token comparison is case-insensitive (macOS default APFS).

    Git apply treats header paths as C strings and truncates at the first NUL.
    Any token that contains a NUL (raw, or after C-style dequote of ``\\000``)
    is fail-closed as a control path so Python matches that C-string view
    instead of classifying the suffix-padded token as benign.
    """
    if "\x00" in path:
        return True
    cleaned = path.replace("\\", "/").removeprefix("./")
    if not cleaned or cleaned == "/dev/null":
        return False
    candidates = [cleaned]
    stripped = _strip_p1_prefix(cleaned)
    if stripped and stripped != cleaned and stripped != "/dev/null":
        candidates.append(stripped)
    for cand in candidates:
        folded = _collapse_dot_slash(cand).casefold()
        if not folded or folded == "/dev/null":
            continue
        if _folded_is_git_control_path(folded):
            return True
        if _path_has_dot_git_segment(folded):
            return True
    return False


def _normalize_patch_text_for_headers(patch_text: str) -> str:
    """Normalize line endings so header anchors see LF-only lines.

    A trailing CR between the path token and LF (CRLF patches, or a lone CR)
    would otherwise sit under ``$`` and fail-open the control-path classifier.
    All header regexes consume this normalized view so the same CR cannot
    dodge ``diff --git``, unified, or rename/copy matchers independently.
    """
    return patch_text.replace("\r\n", "\n").replace("\r", "\n")


def _is_hunk_body_line(line: str) -> bool:
    """True when *line* is a unified-diff hunk body prefix (``+``/``-``/`` ``/``\\``)."""
    return bool(line) and line[0] in "+- \\"


def _apply_hunk_body_counts(line: str, old_remaining: int, new_remaining: int) -> tuple[int, int]:
    """Consume one unified-diff body line against leftover old/new counts.

    Context (leading space) counts toward both sides. A delete counts toward
    old only; an add toward new only. ``\\ No newline`` does not count. This
    is *not* ``max(old, new)`` and not ``old+new``: a mixed add+delete hunk
    has more body lines than ``max`` and fewer than ``sum``.
    """
    prefix = line[0]
    if prefix == "\\":
        return old_remaining, new_remaining
    if prefix == " ":
        if old_remaining > 0:
            old_remaining -= 1
        if new_remaining > 0:
            new_remaining -= 1
        return old_remaining, new_remaining
    if prefix == "-":
        if old_remaining > 0:
            old_remaining -= 1
        return old_remaining, new_remaining
    if prefix == "+":
        if new_remaining > 0:
            new_remaining -= 1
    return old_remaining, new_remaining


@dataclass(frozen=True)
class PathReach:
    """Typed reach evidence for one patch path."""

    path: str
    reach: Literal["direct", "package_via_hook_import", "none"]
    import_chain: tuple[str, ...] = ()


@dataclass(frozen=True)
class QuarantineVerdict:
    """Patch classification with evidence suitable for trusted review."""

    files: tuple[PathReach, ...]
    status: Literal["ok", "degraded"] = "ok"
    cause: str = ""
    fail_closed: bool = False

    @property
    def quarantined(self) -> bool:
        return self.fail_closed or any(file.reach != "none" for file in self.files)

    def to_dict(self) -> dict[str, object]:
        return {
            "status": self.status,
            "cause": self.cause,
            "fail_closed": self.fail_closed,
            "files": [
                {"path": file.path, "reach": file.reach, "import_chain": list(file.import_chain)} for file in self.files
            ],
        }


class _PatchState(Enum):
    INITIAL = auto()
    MBOX_HEADERS = auto()
    MBOX_BODY = auto()
    MBOX_DIFFSTAT = auto()
    DIFF_GIT_HEADER = auto()
    TRADITIONAL_UNIFIED = auto()
    IN_HUNK = auto()
    EOF_TRAILER = auto()


class _PatchEvent(Enum):
    MBOX_ENVELOPE = auto()
    BLANK = auto()
    SEPARATOR = auto()
    GIT_HEADER = auto()
    MALFORMED_DIFF = auto()
    HUNK_HEADER = auto()
    UNIFIED_HEADER = auto()
    RENAME_COPY_HEADER = auto()
    FILE_CHANGE = auto()
    BARE_MARKER = auto()
    SIGNATURE = auto()
    TEXT = auto()


def _patch_event(line: str, header: str, following: str) -> tuple[_PatchEvent, re.Match[str] | None]:
    if header.startswith("diff --git "):
        return _PatchEvent.GIT_HEADER, None
    if header.startswith("diff --"):
        return _PatchEvent.MALFORMED_DIFF, None
    if line.startswith("@@"):
        return _PatchEvent.HUNK_HEADER, None
    if match := _UNIFIED_HEADER.fullmatch(header):
        return _PatchEvent.UNIFIED_HEADER, match
    if match := _RENAME_COPY_HEADER.fullmatch(header):
        return _PatchEvent.RENAME_COPY_HEADER, match
    if line == "---":
        return _PatchEvent.SEPARATOR, None
    if header in {"---", "+++"}:
        return _PatchEvent.BARE_MARKER, None
    if _FILE_CHANGE_HEADER.match(header):
        return _PatchEvent.FILE_CHANGE, None
    if line == "-- ":
        return _PatchEvent.SIGNATURE, None
    if not line:
        return _PatchEvent.BLANK, None
    if (envelope := _MBOX_ENVELOPE.fullmatch(line)) and (
        envelope[1] == _FORMAT_PATCH_DATE or following.startswith(_MBOX_MAIL_HEADERS)
    ):
        return _PatchEvent.MBOX_ENVELOPE, None
    return _PatchEvent.TEXT, None


def _patch_paths(patch_text: str) -> tuple[dict[str, bool], bool, bool]:
    """Collect paths with their symlink modes and report ambiguous sections."""
    state = _PatchState.INITIAL
    paths: dict[str, bool] = {}
    section_paths: dict[str, set[str]] = {}
    symlink_sides: set[str] = set()
    static_touch = False
    ambiguous = False
    git_header: str | None = None
    unified: dict[str, str] = {}
    extended: dict[tuple[str, str], str] = {}
    file_change = False
    remaining = (0, 0)

    def add(raw: str, side: str, *, prefixed: bool = True) -> None:
        nonlocal static_touch, ambiguous
        static_touch |= _is_git_control_path(raw)
        if "\x00" in raw:
            ambiguous = True
            return
        if raw == "/dev/null":
            return
        for spelling in dict.fromkeys((raw, raw.replace("\\", "/"))):
            normalized = _collapse_dot_slash(spelling.removeprefix("./"))
            if not normalized:
                ambiguous = True
                continue
            if not prefixed or not normalized.startswith(("a/", "b/")):
                section_paths.setdefault(normalized, set()).add(side)
            if prefixed:
                stripped = _collapse_dot_slash(_strip_p1_prefix(normalized))
                section_paths.setdefault(stripped, set()).add(side)

    def add_git_header_paths() -> None:
        nonlocal ambiguous
        if git_header is None:
            ambiguous |= file_change and not (set(unified.values()) | set(extended.values())) - {"/dev/null"}
            return
        pairs = _git_header_pairs(git_header)
        if len(pairs) > 1:
            explicit = (
                unified.get("---") or extended.get(("rename", "from")) or extended.get(("copy", "from")),
                unified.get("+++") or extended.get(("rename", "to")) or extended.get(("copy", "to")),
            )
            if all(explicit):
                pairs = [
                    (left, right)
                    for left, right in pairs
                    if all(
                        item in {"/dev/null", candidate, _strip_p1_prefix(candidate)}
                        for item, candidate in zip(explicit, (left, right), strict=True)
                    )
                ]
            else:
                # Mode-only and binary changes normally repeat the same name
                # with two different prefixes and have no unified headers.
                pairs = [(left, right) for left, right in pairs if _strip_p1_prefix(left) == _strip_p1_prefix(right)]
        if len(pairs) != 1:
            ambiguous = True
            return
        for raw, side in zip(pairs[0], ("old", "new"), strict=True):
            if raw == "/dev/null":
                ambiguous = True
            add(raw, side)

    def finish_section() -> None:
        nonlocal git_header, file_change
        add_git_header_paths()
        for path, sides in section_paths.items():
            paths[path] = paths.get(path, False) or not symlink_sides.isdisjoint(sides)
        section_paths.clear()
        symlink_sides.clear()
        git_header = None
        unified.clear()
        extended.clear()
        file_change = False

    def section_state() -> _PatchState:
        return _PatchState.DIFF_GIT_HEADER if git_header is not None else _PatchState.TRADITIONAL_UNIFIED

    lines = _normalize_patch_text_for_headers(patch_text).split("\n")
    for index, line in enumerate(lines):
        at_section_boundary = state is not _PatchState.IN_HUNK
        if not at_section_boundary:
            if _is_hunk_body_line(line):
                remaining = _apply_hunk_body_counts(line, *remaining)
                if not any(remaining):
                    state = section_state()
                continue
            remaining = (0, 0)
            state = section_state()

        header = line.lstrip(" \t")
        following = lines[index + 1] if index + 1 < len(lines) else ""
        event, fields = _patch_event(line, header, following)
        match state, event:
            case (_PatchState.INITIAL, _PatchEvent.MBOX_ENVELOPE) if index == 0:
                state = _PatchState.MBOX_HEADERS
            case (
                _PatchState.DIFF_GIT_HEADER | _PatchState.TRADITIONAL_UNIFIED | _PatchState.EOF_TRAILER,
                _PatchEvent.MBOX_ENVELOPE,
            ) if at_section_boundary and (git_header is not None or {"---", "+++"} <= unified.keys()):
                finish_section()
                state = _PatchState.MBOX_HEADERS
            case (_PatchState.MBOX_HEADERS, _PatchEvent.BLANK):
                state = _PatchState.MBOX_BODY
            case (
                _PatchState.MBOX_HEADERS | _PatchState.MBOX_BODY | _PatchState.MBOX_DIFFSTAT,
                _PatchEvent.SEPARATOR | _PatchEvent.FILE_CHANGE,
            ):
                # An envelope makes these pre-diff lines mail prose. Structural
                # diff and path headers still take the shared branches below.
                if event is _PatchEvent.SEPARATOR:
                    state = _PatchState.MBOX_DIFFSTAT
            case (_PatchState.DIFF_GIT_HEADER | _PatchState.TRADITIONAL_UNIFIED, _PatchEvent.SIGNATURE):
                state = _PatchState.EOF_TRAILER
            case (_, _PatchEvent.GIT_HEADER):
                finish_section()
                git_header = header.removeprefix("diff --git ")
                state = _PatchState.DIFF_GIT_HEADER
            case (_, _PatchEvent.MALFORMED_DIFF):
                ambiguous = True
            case (_, _PatchEvent.HUNK_HEADER):
                parsed = _parse_hunk_header(line)
                if parsed is None:
                    ambiguous = True
                else:
                    remaining = parsed
                file_change = True
                state = _PatchState.IN_HUNK if any(remaining) else section_state()
            case (_, _PatchEvent.UNIFIED_HEADER):
                assert fields is not None
                side, raw = fields.groups()
                if side == "---" and side in unified:
                    finish_section()
                if (path := _unified_path(raw, traditional=git_header is None)) is None:
                    ambiguous = True
                else:
                    unified[side] = path
                    add(path, "old" if side == "---" else "new")
                state = section_state()
            case (_, _PatchEvent.RENAME_COPY_HEADER):
                assert fields is not None
                kind, side, raw = fields.groups()
                if (path := _dequote_c_style(raw)) is None:
                    ambiguous = True
                else:
                    extended[(kind, side)] = path
                    add(path, "old" if side == "from" else "new", prefixed=False)
                state = section_state()
            case (_, _PatchEvent.FILE_CHANGE | _PatchEvent.SEPARATOR | _PatchEvent.BARE_MARKER):
                file_change = True
                if mode := _SYMLINK_MODE_RE.fullmatch(header):
                    if mode[1] in {None, "old mode", "deleted file mode"}:
                        symlink_sides.add("old")
                    if mode[1] in {None, "new mode", "new file mode"}:
                        symlink_sides.add("new")
                state = section_state()
            case (_, _PatchEvent.BLANK | _PatchEvent.MBOX_ENVELOPE | _PatchEvent.SIGNATURE | _PatchEvent.TEXT):
                continue
    finish_section()
    return paths, static_touch, ambiguous


def _is_package_source_path(path: str) -> bool:
    parts = path.split("/")
    return len(parts) >= 4 and parts[0].casefold() == "packages" and parts[2].casefold() == "src"


def classify_patch_reach(patch_text: str, repo_root: str | Path | None = None) -> QuarantineVerdict:
    """Classify patch paths as direct, hook-imported package, or benign.

    With no repository root, only the direct-path rules apply. With a root, reach is read from the current hook configs and
    interpreter. A degraded probe treats every package ``src`` path as in
    reach and records the quarantine as fail-closed.
    """
    if not patch_text:
        return QuarantineVerdict(())
    paths, static_touch, ambiguous = _patch_paths(patch_text)

    reach_result = None
    if repo_root is not None:
        from .hook_reach import hook_reach_set

        reach_result = hook_reach_set(repo_root)
    files: list[PathReach] = []
    fail_closed = False
    symlink_paths = {path.casefold() for path, symlink in paths.items() if symlink}
    direct_paths = {path.casefold() for path in reach_result.config_paths} if reach_result is not None else set()
    direct_controls = direct_paths | _GIT_CONTROL_EXACT_FOLD | set(_GIT_CONTROL_ROOT_GLOBS_FOLD)

    def has_symlink_component(folded: str) -> bool:
        while folded:
            if folded in symlink_paths:
                return True
            folded = folded.rpartition("/")[0]
        return False

    for path in paths:
        folded_path = path.casefold()
        path_prefix = folded_path.rstrip("/") + "/"
        symlink = folded_path in symlink_paths
        if (
            _is_git_control_path(path)
            or folded_path in direct_paths
            or symlink
            and any(control.startswith(path_prefix) for control in direct_controls)
        ):
            files.append(PathReach(path, "direct", (path,)))
            continue
        if repo_root is None:
            files.append(PathReach(path, "none"))
            continue
        if reach_result is None:
            files.append(PathReach(path, "none"))
            continue
        if reach_result.status == "degraded" and _is_package_source_path(path):
            files.append(PathReach(path, "package_via_hook_import", (path,)))
            fail_closed = True
            continue
        use_module_reach = folded_path.endswith(".py") and not has_symlink_component(folded_path)
        matching = [
            root
            for root in reach_result.paths
            if (
                folded_path == root.casefold()
                or (root and folded_path.startswith(root.rstrip("/").casefold() + "/"))
                or symlink
                and root.casefold().startswith(path_prefix)
            )
            and not (use_module_reach and root in reach_result.package_data_roots)
        ]
        if matching:
            matched_root = max(matching, key=len)
            chain = list(reach_result.chains.get(matched_root, ()))
            if path not in chain:
                chain.append(path)
            files.append(PathReach(path, "package_via_hook_import", tuple(chain)))
        else:
            files.append(PathReach(path, "none"))

    # Preserve the old parser's fail-closed behavior for malformed hunk
    # headers and C-string control paths that do not produce ordinary tokens.
    any_typed_touch = any(file.reach != "none" for file in files)
    if ambiguous or (static_touch and not any_typed_touch):
        files.append(PathReach("<unparsed-patch>", "direct"))
        return QuarantineVerdict(tuple(files), "degraded", "patch_paths_unparsed", fail_closed=True)
    status = "ok" if repo_root is None else (reach_result.status if reach_result else "ok")
    cause = "" if repo_root is None else (reach_result.cause if reach_result else "")
    return QuarantineVerdict(tuple(files), status, cause, fail_closed=fail_closed)


def patch_touches_git_control_paths(patch_text: str, repo_root: str | Path | None = None) -> bool:
    """Return whether the patch touches direct controls or hook-imported code.

    ``repo_root=None`` retains the existing direct-path checks. Production
    callers must supply the active worktree root to include dynamic reach.
    """
    return classify_patch_reach(patch_text, repo_root).quarantined
