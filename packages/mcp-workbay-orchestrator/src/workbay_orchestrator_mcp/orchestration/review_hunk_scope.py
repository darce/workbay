"""Classify re-review blockers against a verified Git remediation range."""

from __future__ import annotations

import codecs
import json
import re
import subprocess
from collections.abc import Collection, Mapping, Sequence, Set
from contextlib import suppress
from dataclasses import dataclass, field, replace
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from pathlib import Path


_SHA = re.compile(r"[0-9a-f]{40}")
_HUNK_HEADER = re.compile(r"@@ -([0-9]+)(?:,([0-9]+))? \+([0-9]+)(?:,([0-9]+))? @@(?: .*)?")
_QUOTED_PATH = re.compile(r'"(?:[^"\\]|\\(?:[abfnrtv"\\]|[0-3][0-7]{2}))*"')
_MODE_HEADER = re.compile(r"((?:new|deleted) file|old|new) mode [0-7]{6}")
_INDEX_HEADER = re.compile(r"index [0-9a-f]+\.\.[0-9a-f]+(?: [0-7]{6})?")
_RULE_ID = re.compile(r"(?<![\w-])(?:SECD|SEC|DATA)-[0-9]+(?![\w-])", re.IGNORECASE)
_LEADING_TAG = re.compile(r"^\[([^\]\n]+)\]\s*")
_LOCATOR = re.compile(r"([^:]+):([0-9]+)(?:-([0-9]+))?")
_HIGH_IMPACT_SIGNALS = frozenset(
    {
        "security",
        "auth",
        "authn",
        "authz",
        "authentication",
        "authorization",
        "injection",
        "data_loss",
        "data_corruption",
        "corruption",
        "custody",
        "crash",
    }
)


@dataclass(frozen=True)
class DiffHunkScope:
    added_files: frozenset[str] = frozenset()
    deleted_files: frozenset[str] = frozenset()
    modified_files: frozenset[str] = frozenset()
    changed_hunks: dict[str, tuple[tuple[int, int], ...]] = field(default_factory=dict)
    previous_gate_head: str | None = None
    tip_sha: str | None = None
    binary_files: frozenset[str] = frozenset()


@dataclass(frozen=True)
class HunkScopeClassification:
    blocking_findings: list[dict[str, Any]]
    downgraded_findings: list[dict[str, Any]]
    summary: dict[str, Any]


def normalize_repo_path(path: object, *, strip_diff_prefix: bool = True) -> str | None:
    """Normalize a relative path, rejecting absolute paths and traversal."""
    if not isinstance(path, str) or not path.strip() or any(ord(ch) < 32 or ord(ch) == 127 for ch in path):
        return None
    path = path.replace("\\", "/")
    while path.startswith("./"):
        path = path[2:]
    if strip_diff_prefix and path.startswith(("a/", "b/")):
        path = path[2:]
    if path.startswith("/") or re.match(r"[A-Za-z]:", path):
        return None
    parts = path.split("/")
    if ".." in parts:
        return None
    return "/".join(part for part in parts if part not in ("", ".")) or None


def _diff_path(path: str, prefix: str, *, patch_header: bool = False) -> str | None:
    if patch_header and path == "/dev/null":
        return None
    # Git appends one tab to patch headers for filenames with spaces, even when quoted.
    if patch_header and " " in path:
        path = path.removesuffix("\t")
    if path.startswith('"'):
        if _QUOTED_PATH.fullmatch(path) is None:
            raise ValueError("invalid quoted path in remediation diff")
        unquoted, _ = codecs.escape_decode(path[1:-1].encode("utf-8", errors="surrogateescape"))
        path = unquoted.decode("utf-8", errors="surrogateescape")
    elif '"' in path or "\\" in path:
        raise ValueError("unquoted special character in remediation diff path")
    if not path.startswith(prefix) or normalize_repo_path(path[len(prefix):], strip_diff_prefix=False) is None:
        raise ValueError("invalid path in remediation diff")
    return path[len(prefix):]


def parse_unified_diff_hunks(diff_text: str) -> DiffHunkScope:
    """Read tip-side intervals from a zero-context Git patch with renames disabled."""
    added: set[str] = set()
    deleted: set[str] = set()
    modified: set[str] = set()
    binary: set[str] = set()
    hunks: dict[str, tuple[tuple[int, int], ...]] = {}
    for block in re.split(r"(?m)(?=^diff --git )", diff_text):
        if not block.strip():
            continue
        header, *lines = block.removesuffix("\n").split("\n")
        if not header.startswith("diff --git "):
            raise ValueError("missing diff --git header in remediation diff")
        paths = header.removeprefix("diff --git ")
        # With renames disabled Git emits the same name and quoting on both
        # sides. The separator is midway even when the path contains spaces.
        midpoint = len(paths) // 2
        if paths[midpoint : midpoint + 1] != " ":
            raise ValueError("invalid diff --git header in remediation diff")
        old_token, new_token = paths[:midpoint], paths[midpoint + 1 :]
        old_path = _diff_path(old_token, "a/")
        new_path = _diff_path(new_token, "b/")
        if old_path is None or old_path != new_path:
            raise ValueError("conflicting diff --git paths in remediation diff")
        path = normalize_repo_path(old_path, strip_diff_prefix=False)
        assert path is not None
        file_headers: list[str | None] = []
        file_modes: set[str] = set()
        seen_index = False
        is_binary = binary_patch = False
        ranges: list[tuple[int, int]] = []
        old_remaining = new_remaining = 0
        old_end = new_end = -1
        for line in lines:
            if line == r"\ No newline at end of file" and ranges:
                continue
            if old_remaining or new_remaining:
                if not line.startswith(("+", "-", " ")):
                    raise ValueError("truncated hunk in remediation diff")
                old_remaining -= not line.startswith("+")
                new_remaining -= not line.startswith("-")
                if old_remaining < 0 or new_remaining < 0:
                    raise ValueError("invalid hunk length in remediation diff")
            elif line.startswith("@@"):
                header = _HUNK_HEADER.fullmatch(line)
                if header is None or len(file_headers) != 2 or is_binary:
                    raise ValueError("invalid hunk header in remediation diff")
                old_start, new_start = int(header[1]), int(header[3])
                old_remaining = int(header[2]) if header[2] is not None else 1
                new_remaining = int(header[4]) if header[4] is not None else 1
                if (
                    (old_remaining and (not old_start or file_headers[0] is None))
                    or (new_remaining and (not new_start or file_headers[1] is None))
                    or not (old_remaining or new_remaining)
                ):
                    raise ValueError("invalid hunk range in remediation diff")
                if old_start <= old_end or new_start <= new_end:
                    raise ValueError("overlapping or out-of-order hunks in remediation diff")
                # An empty range still has an anchor coordinate on that side.
                old_end = old_start + max(0, old_remaining - 1)
                new_end = new_start + max(0, new_remaining - 1)
                if new_remaining:
                    ranges.append((new_start, new_end))
                else:
                    anchor = max(1, new_start)
                    ranges.append((anchor, anchor))
            elif line.startswith(("--- ", "+++ ")):
                is_source = line.startswith("--- ")
                if is_binary or len(file_headers) != (0 if is_source else 1):
                    raise ValueError("unexpected file header in remediation diff")
                file_path = _diff_path(line[4:], "a/" if is_source else "b/", patch_header=True)
                if file_path is not None and file_path != old_path:
                    raise ValueError("conflicting patch paths in remediation diff")
                file_headers.append(file_path)
            elif not (file_headers or is_binary) and (mode := _MODE_HEADER.fullmatch(line)):
                if mode[1] in file_modes:
                    raise ValueError("duplicate file mode in remediation diff")
                file_modes.add(mode[1])
            elif not (file_headers or is_binary) and line.startswith(("Binary files ", "GIT binary patch")):
                binary_patch = line == "GIT binary patch"
                binary_source = "/dev/null" if "new file" in file_modes else old_token
                binary_target = "/dev/null" if "deleted file" in file_modes else new_token
                if not binary_patch and line != f"Binary files {binary_source} and {binary_target} differ":
                    raise ValueError("conflicting binary paths in remediation diff")
                is_binary = True
            elif binary_patch and (not line or re.fullmatch(r"(?:literal|delta) [0-9]+|[A-Za-z][!-~]+", line)):
                continue
            elif not (file_headers or is_binary or seen_index) and _INDEX_HEADER.fullmatch(line):
                seen_index = True
            else:
                raise ValueError("unexpected line in remediation diff")

        if old_remaining or new_remaining or (file_headers and not ranges):
            raise ValueError("incomplete textual patch in remediation diff")
        if file_modes not in (set(), {"new file"}, {"deleted file"}, {"old", "new"}):
            raise ValueError("conflicting file modes in remediation diff")
        if not (ranges or file_modes or is_binary):
            raise ValueError("missing file changes in remediation diff")
        new_file, deleted_file = "new file" in file_modes, "deleted file" in file_modes
        if file_headers:
            source, target = file_headers
            if (
                (new_file and source is not None)
                or (deleted_file and target is not None)
                or ("old" in file_modes and (source is None or target is None))
            ):
                raise ValueError("file mode contradicts patch headers")
            new_file, deleted_file = source is None, target is None
        if new_file and deleted_file:
            raise ValueError("both patch paths are /dev/null")
        files = deleted if deleted_file else added if new_file else modified
        # A type change can have one deletion and one addition at the same path.
        if path in files or path in modified or (files is modified and (path in added or path in deleted)):
            raise ValueError("duplicate file block in remediation diff")
        files.add(path)
        if is_binary:
            binary.add(path)
        if ranges:
            hunks[path] = (*hunks.get(path, ()), *ranges)

    return DiffHunkScope(
        added_files=frozenset(added),
        deleted_files=frozenset(deleted),
        modified_files=frozenset(modified),
        changed_hunks=hunks,
        binary_files=frozenset(binary),
    )


def _git(repo: Path, *args: str) -> str:
    return subprocess.run(
        ["git", "-C", str(repo), *args],
        check=True,
        capture_output=True,
        encoding="utf-8",
        errors="surrogateescape",
        timeout=10,
    ).stdout


def is_resolvable_commit(repo: Path, sha: object) -> bool:
    if not isinstance(sha, str) or _SHA.fullmatch(sha) is None:
        return False
    try:
        return _git(repo, "rev-parse", "--verify", sha + "^{commit}").strip() == sha
    except (OSError, subprocess.SubprocessError):
        return False


def compute_remediation_hunk_scope(repo: Path, previous_gate_head: str, tip_sha: str) -> DiffHunkScope | None:
    """Collect a patch between two exact commit objects, or report unavailable scope."""
    if not all(is_resolvable_commit(repo, sha) for sha in (previous_gate_head, tip_sha)):
        return None
    try:
        patch = _git(
            repo,
            "diff",
            "-U0",
            "--no-renames",
            "--no-ext-diff",
            "--no-textconv",
            "--no-color",
            "--no-relative",
            "--inter-hunk-context=0",
            "--src-prefix=a/",
            "--dst-prefix=b/",
            previous_gate_head,
            tip_sha,
            "--",
        )
        scope = parse_unified_diff_hunks(patch)
    except (OSError, subprocess.SubprocessError, ValueError):
        return None
    return replace(scope, previous_gate_head=previous_gate_head, tip_sha=tip_sha)


def _strings(value: object) -> tuple[str, ...]:
    if isinstance(value, str):
        return (value,)
    if isinstance(value, (Sequence, Set)):
        return tuple(item for item in value if isinstance(item, str))
    return ()


def _high_impact_signal(value: str) -> bool:
    return re.sub(r"[\s-]+", "_", value.strip().casefold()) in _HIGH_IMPACT_SIGNALS


def is_high_impact_escape_hatch(finding: Mapping[str, Any]) -> bool:
    """Recognize affirmative rule identifiers and explicit high-impact signals."""
    if finding.get("threat_model_escalation"):
        return True
    for key in ("threat_class", "threat_classes"):
        value = finding.get(key)
        if isinstance(value, str):
            value = value.strip()
        if value is not None and value is not False and (not isinstance(value, Collection) or len(value) > 0):
            return True
    if any(
        _RULE_ID.search(value)
        for key in (
            "canon_rule_id", "canon_rule", "rule", "rule_id", "canon_rule_ids", "rule_ids",
            "tags", "category", "title", "description", "summary",
        )
        for value in _strings(finding.get(key))
    ):
        return True
    if any(
        _high_impact_signal(value)
        for key in ("category", "tags", "severity", "impact")
        for value in _strings(finding.get(key))
    ):
        return True
    # The findings writer stores the category in the leading description tag.
    description = finding.get("description")
    tag = _LEADING_TAG.match(description) if isinstance(description, str) else None
    reason = finding.get("impact_reason")
    return bool(tag and _high_impact_signal(tag[1])) or (
        isinstance(reason, str) and reason.startswith(("threat_model_escalation:", "threat_model_escalation_executed:"))
    )


def _line_number(value: object) -> int | None:
    if isinstance(value, str) and re.fullmatch(r"[0-9]+", value):
        try:
            value = int(value)
        except ValueError:
            return None
    return value if isinstance(value, int) and not isinstance(value, bool) and value >= 1 else None


@dataclass(frozen=True)
class _FindingLocator:
    path: str | None = None
    start: int | None = None
    end: int | None = None
    invalid: bool = False
    literal_paths: frozenset[str] = frozenset()


def _locator(finding: Mapping[str, Any]) -> _FindingLocator:
    paths = [finding[key] for key in ("file_path", "path", "file") if finding.get(key) is not None]
    starts = [finding[key] for key in ("line", "line_number", "start_line", "line_start") if finding.get(key) is not None]
    ends = [finding[key] for key in ("end_line", "line_end") if finding.get(key) is not None]
    embedded_point = False
    for key in ("location", "locator"):
        location = finding.get(key)
        if location is None:
            continue
        embedded = _LOCATOR.fullmatch(location) if isinstance(location, str) else None
        if embedded is None:
            return _FindingLocator(invalid=True)
        paths.append(embedded[1])
        starts.append(embedded[2])
        if embedded[3] is None:
            embedded_point = True
        else:
            ends.append(embedded[3])

    normalized = {normalize_repo_path(path) for path in paths}
    if None in normalized or len(normalized) > 1:
        return _FindingLocator(invalid=True)
    path = next(iter(normalized), None)
    start_values = {_line_number(value) for value in starts}
    end_values = {_line_number(value) for value in ends}
    if any(None in values or len(values) > 1 for values in (start_values, end_values)):
        return _FindingLocator(path=path, invalid=True)
    start, end = next(iter(start_values), None), next(iter(end_values), None)
    if start is not None and end is not None and (end < start or (embedded_point and end != start)):
        return _FindingLocator(path=path, invalid=True)
    # a/ and b/ also occur as real top-level directories in finding paths.
    literal = frozenset(
        candidate for raw in paths if (candidate := normalize_repo_path(raw, strip_diff_prefix=False)) is not None
    )
    return _FindingLocator(path, start, end, literal_paths=literal)


def extract_finding_locator(finding: Mapping[str, Any]) -> tuple[str | None, int | None, int | None]:
    locator = _locator(finding)
    if locator.path is None or locator.start is None:
        return locator.path, None, None
    return locator.path, locator.start, locator.end


def finding_content_description(finding: Mapping[str, Any]) -> str | None:
    """Recover the reported description from a writer-rekeyed finding row."""
    description, finding_id = finding.get("description"), finding.get("finding_id")
    if not isinstance(description, str):
        return None
    if isinstance(finding_id, str):
        original, separator, attempt = finding_id.rpartition("-R")
        if separator and attempt.isdecimal():
            from .review_runner import _rekeyed_description

            return description.removeprefix(_rekeyed_description(original, ""))
    return description


def finding_scope_keys(finding: Mapping[str, Any]) -> set[str]:
    """Stable keys shared by previous gate rows and current blocker observations."""
    # The ratchet's attribution uses this same content identity.
    from workbay_handoff_mcp.review_findings_recording import _finding_content_fingerprint
    from workbay_handoff_mcp.runtime import RuntimeNotConfiguredError

    keys = {
        value.strip()
        for name in ("finding_id", "fingerprint")
        if isinstance(value := finding.get(name), str) and value.strip()
    }
    locator = _locator(finding)
    path = locator.path
    if path is not None:
        description = finding_content_description(finding)
        if description and description.strip():
            category = finding.get("category")
            if isinstance(category, str) and category.strip():
                description = f"[{category.strip()}] {description}"
            # Direct callers without a handoff runtime can still match legacy and explicit keys.
            with suppress(RuntimeNotConfiguredError):
                return keys | {_finding_content_fingerprint(p, description) for p in {path, *locator.literal_paths}}
        # Older gate rows used whitespace/case-normalized text and free-form tags.
        for field_name in ("title", "summary", "description", "key"):
            value = finding.get(field_name)
            if isinstance(value, str) and value.strip():
                keys.add(json.dumps([path, " ".join(value.casefold().split())], ensure_ascii=False))
                if field_name == "description" and "task_ref" in finding:
                    body = _LEADING_TAG.sub("", value, count=1)
                    if body.strip():
                        keys.add(json.dumps([path, " ".join(body.casefold().split())], ensure_ascii=False))
    return keys


def _hunk_location(
    evidence: Sequence[Mapping[str, Any]], scope: DiffHunkScope | None, margin: int
) -> tuple[bool, bool]:
    if scope is None:
        return False, True
    locators = [_locator(item) for item in evidence]
    paths = {locator.path for locator in locators if locator.path is not None}
    ranges = {(loc.start, loc.end or loc.start) for loc in locators if loc.start is not None}
    ends = {locator.end for locator in locators if locator.end is not None}
    if any(locator.invalid for locator in locators) or len(paths) != 1 or len(ranges) > 1 or len(ends) > 1:
        return False, True
    start, end = next(iter(ranges), (None, None))
    if end is not None and ends and ends != {end}:
        return False, True
    for candidate in paths.union(*(locator.literal_paths for locator in locators)):
        if candidate in scope.added_files or candidate in scope.deleted_files or candidate in scope.binary_files:
            return True, False
        if start is not None and any(
            start <= h_end + margin and (end or start) >= h_start - margin
            for h_start, h_end in scope.changed_hunks.get(candidate, ())
        ):
            return True, False
    return False, start is None


def classify_rereview_blocking_findings(
    blocking_findings: Sequence[Mapping[str, Any]],
    previous_blocking_keys: Set[str],
    hunk_scope: DiffHunkScope | None,
    context_margin: int = 3,
    *,
    source_findings: Mapping[str, Sequence[Mapping[str, Any]]] | None = None,
    listed_open_ids: Set[str] = frozenset(),
) -> HunkScopeClassification:
    """Partition blocker rows. Matching observations retain fields lost during persistence."""
    if type(context_margin) is not int or context_margin < 0:
        raise ValueError("context_margin must be a non-negative integer")
    blocking, downgraded = [], []
    for finding in blocking_findings:
        finding_id = finding.get("finding_id")
        observations = source_findings.get(finding_id, ()) if source_findings and isinstance(finding_id, str) else ()
        evidence = (finding, *observations)
        carried_over = (
            (isinstance(finding_id, str) and finding_id in listed_open_ids)
            or finding.get("listed_open") is True
            or finding.get("origin") == "listed_open"
            or finding.get("disposition") == "listed_open"
            or (
                bool(previous_blocking_keys)
                and any(not previous_blocking_keys.isdisjoint(finding_scope_keys(item)) for item in evidence)
            )
        )
        escape_hatch = any(is_high_impact_escape_hatch(item) for item in evidence)
        in_hunk, unanchored = _hunk_location(evidence, hunk_scope, context_margin)
        scope_downgraded = not (carried_over or escape_hatch or unanchored or in_hunk)
        annotated = dict(
            finding,
            carried_over=carried_over,
            escape_hatch=escape_hatch,
            in_remediation_hunk=in_hunk,
            unanchored=unanchored,
            scope_downgraded=scope_downgraded,
        )
        if scope_downgraded:
            annotated["scope_downgrade_reason"] = "out_of_remediation_hunk"
            downgraded.append(annotated)
        else:
            blocking.append(annotated)

    return HunkScopeClassification(
        blocking_findings=blocking,
        downgraded_findings=downgraded,
        summary=dict(
            applied=hunk_scope is not None,
            reason="remediation_hunk_scope" if hunk_scope is not None else "remediation_diff_unavailable",
            previous_gate_head=hunk_scope.previous_gate_head if hunk_scope else None,
            tip_sha=hunk_scope.tip_sha if hunk_scope else None,
            context_margin=context_margin,
            blocking_before=len(blocking_findings),
            blocking_after=len(blocking),
            downgraded_count=len(downgraded),
            in_hunk_count=sum(row["in_remediation_hunk"] for row in blocking),
            carried_over_count=sum(row["carried_over"] for row in blocking),
            escape_hatch_count=sum(row["escape_hatch"] for row in blocking),
            unanchored_count=sum(row["unanchored"] for row in blocking),
            changed_files_count=len(
                hunk_scope.added_files
                | hunk_scope.deleted_files
                | hunk_scope.modified_files
                | hunk_scope.binary_files
                | hunk_scope.changed_hunks.keys()
            )
            if hunk_scope
            else 0,
        ),
    )
