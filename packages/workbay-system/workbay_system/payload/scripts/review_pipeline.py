#!/usr/bin/env python3
"""Deterministic review-pipeline primitives: stage, harvest, adjudicate, merge-gate.

Mechanism for review-pipeline operations in ``docs/workbay/rules/branch-pipeline.md``
that previously existed only as prose:

* ``stage``       — IMPLEMENTING -> STAGED_FOR_REVIEW: cut the review worktree
  (``worktree add -b feature/rev<r>-<subject>`` from the integration head) when
  ``--worktree`` is not given, write and commit the review input patch there,
  and derive proof-of-reading keys into a dispatcher-held sidecar under
  ``.task-state/review-por/`` (gitignored; the keys must never travel in a
  brief).
* ``harvest``     — commit exactly one review document on its registered
  review branch after refusing any other dirty path.
* ``adjudicate``  — ADJUDICATING -> verdict: re-derive the keys at gate time,
  byte-compare them against each review doc, parse the verdict line, count
  the policy's blocking severities, and write a durable adjudication artifact
  under ``.task-state/review-adjudication/``.
* ``merge-gate``  — MERGING precondition: refuse unless the adjudication
  artifact exists, says MERGE, and is fenced to the subject branch's current
  tip (an adjudication of an older tip is stale evidence, not permission).

Every probe fails closed: a missing file, an unparseable doc, or an unknown
answer refuses, never proceeds. Exit 0 = pass, exit 2 = refuse, with a JSON
receipt on stdout either way. Policy defaults (verdict tokens, severity floor)
are module constants; the active severity set comes from the landing contract.
"""

from __future__ import annotations

import argparse
import contextlib
import hashlib
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
import time
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime, timezone
from enum import Enum
from pathlib import Path

VERDICT_MERGE = "VERDICT: MERGE"
VERDICT_REVISE = "VERDICT: REVISE"
_VERDICT_TOKENS = {VERDICT_MERGE: "MERGE", VERDICT_REVISE: "REVISE"}
# Severities at or above this set survive to block a MERGE verdict.
BLOCKING_SEVERITIES = ("HIGH", "CRITICAL", "BLOCKING")
_LEGACY_BLOCKING_SEVERITIES = ("MEDIUM", "HIGH", "CRITICAL", "BLOCKING")
_ALL_SEVERITIES = ("LOW", "MEDIUM", "HIGH", "CRITICAL", "BLOCKING")
# Mirrors the required-field set in harness_protocol.load_landing_policy.
_LANDING_REQUIRED_FIELDS = (
    "receipt_version",
    "require_gate_receipt",
    "require_review_verdict",
    "blocking_severities",
    "scratch_globs",
)
_LANDING_CONTRACT_PATH = Path("docs/workbay/contracts/harness-protocol.yaml")
# Sampled patch lines for proof-of-reading (1-indexed; clamped to length).
POR_SAMPLE_LINES = (41, 173)
POR_FIELD_NAMES = frozenset({"file_count", "line_count", "md5", "sample_lines"})


def _landing_blocking_severities(root: Path) -> tuple[str, ...]:
    """Read a complete landing policy; unavailable policies use legacy rules.

    The legacy set preserves existing-contract behavior (API-09
    lexicons/engineering.md:510), and unreadable policy warns and blocks more
    rather than less (OBS-08 lexicons/engineering.md:478).
    """

    def fallback(reason: str) -> tuple[str, ...]:
        print(
            f"warning: landing policy {reason}; using legacy blocking severities",
            file=sys.stderr,
        )
        return _LEGACY_BLOCKING_SEVERITIES

    contract = Path(root).expanduser().resolve() / _LANDING_CONTRACT_PATH
    try:
        lines = contract.read_text(encoding="utf-8").splitlines()
    except (OSError, UnicodeError):
        return fallback("contract_unreadable")

    landing_blocks = [index for index, raw in enumerate(lines) if raw == "landing:"]
    if len(landing_blocks) != 1:
        return fallback("landing_block_missing_or_ambiguous")

    landing_indent = 0
    start = landing_blocks[0] + 1
    end = len(lines)
    for index in range(start, len(lines)):
        raw = lines[index]
        stripped = raw.strip()
        if not stripped or stripped.startswith("#"):
            continue
        indent = len(raw) - len(raw.lstrip(" "))
        if indent <= landing_indent:
            end = index
            break

    fields: dict[str, object] = {}
    malformed: set[str] = set()
    explicit_empty_sequences: set[str] = set()
    current_key: str | None = None
    current_indent: int | None = None
    direct_indent: int | None = None
    sequence_fields = {"blocking_severities", "scratch_globs"}
    scalar_fields = {
        "receipt_version",
        "require_gate_receipt",
        "require_review_verdict",
    }

    for raw in lines[start:end]:
        stripped = raw.strip()
        if not stripped or stripped.startswith("#"):
            continue
        indent = len(raw) - len(raw.lstrip(" "))
        if indent <= landing_indent:
            break
        if direct_indent is None:
            direct_indent = indent

        if indent == direct_indent:
            key, separator, value = stripped.partition(":")
            if not separator:
                current_key = None
                current_indent = indent
                continue
            current_key = key.strip()
            current_indent = indent
            if current_key not in _LANDING_REQUIRED_FIELDS:
                continue
            if current_key in fields or current_key in malformed:
                malformed.add(current_key)
                continue

            value = value.split(" #", 1)[0].strip()
            if current_key in sequence_fields:
                if value == "[]":
                    fields[current_key] = []
                    explicit_empty_sequences.add(current_key)
                elif value:
                    malformed.add(current_key)
                else:
                    fields[current_key] = []
            elif current_key in scalar_fields:
                if value:
                    fields[current_key] = value.strip("'\"")
                else:
                    malformed.add(current_key)
            continue

        if current_key is None or current_indent is None or indent <= current_indent:
            continue
        if current_key in sequence_fields:
            if current_key in explicit_empty_sequences:
                malformed.add(current_key)
                continue
            if not stripped.startswith("- "):
                malformed.add(current_key)
                continue
            item = stripped[2:].split(" #", 1)[0].strip().strip("'\"")
            if not item:
                malformed.add(current_key)
                continue
            values = fields.get(current_key)
            if isinstance(values, list):
                values.append(item.upper() if current_key == "blocking_severities" else item)
        elif current_key in scalar_fields:
            malformed.add(current_key)

    for key in sequence_fields:
        if fields.get(key) == [] and key not in explicit_empty_sequences:
            malformed.add(key)

    missing = next(
        (key for key in _LANDING_REQUIRED_FIELDS if key not in fields and key not in malformed),
        None,
    )
    if missing is not None:
        return fallback(f"field_missing:{missing}")
    invalid = next((key for key in _LANDING_REQUIRED_FIELDS if key in malformed), None)
    if invalid is not None:
        return fallback(f"field_malformed:{invalid}")

    raw_version = fields["receipt_version"]
    if not isinstance(raw_version, str) or not raw_version.isdecimal() or int(raw_version) != 1:
        return fallback("field_invalid:receipt_version")

    for key in ("require_gate_receipt", "require_review_verdict"):
        if fields[key] not in {"true", "false"}:
            return fallback(f"field_invalid:{key}")

    raw_severities = fields["blocking_severities"]
    raw_scratch_globs = fields["scratch_globs"]
    if not isinstance(raw_severities, list) or not raw_severities:
        return fallback("field_invalid:blocking_severities")
    if any(severity not in _ALL_SEVERITIES for severity in raw_severities):
        return fallback("field_invalid:blocking_severities")
    if not isinstance(raw_scratch_globs, list):
        return fallback("field_invalid:scratch_globs")
    return tuple(raw_severities)


POR_PREFIXES = ("POR:", "PROOF-OF-READING:", "PROOF:")

POR_DIR = Path(".task-state") / "review-por"
STAGE_SCHEMA = 3
STAGE_TITLE = "review: stage input patch for "
_STAGE_TITLE_RE = re.compile(rf"{STAGE_TITLE}([^/\\\x00-\x1f\x7f]*) at ([0-9a-f]{{9}})")
FULL_OBJECT_ID = re.compile(r"[0-9a-f]{40}(?:[0-9a-f]{24})?")
_BINDING_PREFIX = b"WorkBay-Stage-Evidence: "
_BINDING_FIELDS = (
    "schema_version",
    "slug",
    "subject",
    "subject_tip",
    "integration",
    "integration_tip",
    "base",
    "patch",
    "patch_blob",
    "patch_sha256",
    "review_branch",
    "rev",
)
ADJUDICATION_DIR = Path(".task-state") / "review-adjudication"

# A branch may legitimately need to commit the *text* of a merge marker (a
# fixture, a runbook). The override is explicit and is reported on the receipt;
# no path is exempted implicitly. Mirrors the slice-commit guard's hatch so an
# operator learns one name.
CONFLICT_MARKER_ESCAPE_HATCH_ENV = "WORKBAY_ALLOW_CONFLICT_MARKERS"
_CONFLICT_MARKER_DEFAULT_SIZE = 7
_CONFLICT_MARKER_MIN_SIZE = 2

_ARTIFACT_BRANCH_SLUG_RE = re.compile(r"[^A-Za-z0-9._-]+")
_REVIEW_BRANCH_RE = re.compile(r"feature/rev\d+-[A-Za-z0-9._-]+")
_FINDING_HEADER = re.compile(
    r"^\s*(?:(?:[-*+]\s+)|(?:#{1,6}\s+))?"
    r"(?P<id>(?:F\d+|[HML]-\d+|G\d+-\d+))(?=$|[\s:—–-])(?P<rest>.*)$",
    re.IGNORECASE,
)
_FINDING_CANDIDATE = re.compile(
    r"^\s*(?:(?:[-*+]\s+)|(?:#{1,6}\s+))?"
    r"(?P<id>[FHGML](?:-?\d+)(?:-\d+)?[A-Za-z0-9_-]*)(?=$|[\s:—–-])",
    re.IGNORECASE,
)
_SEVERITY_WORD = r"(?:LOW|MEDIUM|HIGH|CRITICAL|BLOCKING)(?![A-Za-z0-9_-])"
_INLINE_SEVERITY = re.compile(
    rf"(?:\(\s*(?P<paren>{_SEVERITY_WORD})\s*\)"
    rf"|\[\s*(?P<bracket>{_SEVERITY_WORD})\s*\]"
    rf"|\bSeverity\s*:\s*(?P<label>{_SEVERITY_WORD})\b"
    rf"|^[\s:—–-]+(?P<bare>{_SEVERITY_WORD})(?=\s*(?:[:—–-]|$)))",
    re.IGNORECASE,
)
_UNKNOWN_INLINE_SEVERITY = re.compile(
    r"(?:\(\s*[A-Za-z][^)]*\)|\[\s*[A-Za-z][^]]*\]|"
    r"\bSeverity\s*:\s*[A-Za-z]+\b|^[\s:—–-]+"
    r"(?:LOW|MEDIUM|HIGH|CRITICAL|BLOCKING|SEVERE|URGENT)\b)",
    re.IGNORECASE,
)
_FOLLOWING_SEVERITY = re.compile(
    rf"^\s*[*_`#-]*\s*Severity\s*:\s*[*_`]*(?P<severity>{_SEVERITY_WORD})\b"
    rf"\s*[*_`]*\s*$",
    re.IGNORECASE,
)


class DiffOutcome(str, Enum):
    """Typed result for the subject diff probe."""

    FAILED = "failed"
    EMPTY = "empty"
    NONEMPTY = "nonempty"


@dataclass(frozen=True)
class DiffResult:
    """A diff probe result whose failure direction cannot collapse to empty."""

    outcome: DiffOutcome
    base: str
    subject: str
    data: bytes = b""
    stderr: str = ""
    returncode: int = 0


@dataclass(frozen=True)
class FindingResult:
    """Canonical finding parse result, including malformed finding markers."""

    blocking: int
    findings: tuple[dict, ...]
    invalid: tuple[str, ...]


class GitCommandError(RuntimeError):
    """A git probe failed and must be surfaced as a typed refusal."""

    def __init__(self, argv: tuple[str, ...], returncode: int, stderr: str):
        self.argv = argv
        self.returncode = returncode
        self.stderr = stderr
        super().__init__(f"git {' '.join(argv)} failed ({returncode})")


def _coerce_bytes(value: bytes | str | None) -> bytes:
    if isinstance(value, bytes):
        return value
    if isinstance(value, str):
        return value.encode("utf-8")
    return b""


# A named checkout owns Git discovery and storage even when invoked by a hook.
_CHECKOUT_GIT_SELECTORS = (
    "GIT_DIR",
    "GIT_COMMON_DIR",
    "GIT_WORK_TREE",
    "GIT_OBJECT_DIRECTORY",
    "GIT_ALTERNATE_OBJECT_DIRECTORIES",
    "GIT_INDEX_FILE",
    "GIT_NAMESPACE",
    "GIT_CEILING_DIRECTORIES",
    "GIT_GRAFT_FILE",
    "GIT_IMPLICIT_WORK_TREE",
    "GIT_PREFIX",
    "GIT_QUARANTINE_PATH",
    "GIT_REPLACE_REF_BASE",
    "GIT_SHALLOW_FILE",
)


# The sharing script limits itself to well under a minute; this only stops one that hangs.
_WORKTREE_SHARE_TIMEOUT_SECONDS = 120


def checkout_git_env() -> dict[str, str]:
    """Copy the caller's environment with checkout selectors removed."""
    env = os.environ.copy()
    for name in _CHECKOUT_GIT_SELECTORS:
        env.pop(name, None)
    return env


def _run_git(argv: list[str], *, env: dict[str, str] | None = None, **kwargs) -> subprocess.CompletedProcess:
    return subprocess.run(argv, env=checkout_git_env() if env is None else env, **kwargs)


def _worktree_share_script() -> Path | None:
    """Return the sharing script installed beside this program, never one from a checkout under review."""
    script = Path(__file__).resolve().parent / "hooks" / "share_worktree_files.py"
    return script if os.path.isfile(script) else None


def _share_worktree_files(script: Path, worktree: Path, head: str) -> None:
    """Run the sharing script once in a new worktree; a failure is one line on stderr and nothing else."""
    try:
        # stderr is inherited: any amount of any bytes passes through, and stdout stays free for the answer.
        returncode = subprocess.run(
            [sys.executable, str(script), "0" * 40, head, "1"],
            cwd=worktree,
            env=checkout_git_env(),
            stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL,
            timeout=_WORKTREE_SHARE_TIMEOUT_SECONDS,
            check=False,
        ).returncode
        if returncode == 0:
            return
        problem = f"ended with exit code {returncode}" if returncode > 0 else f"was ended by signal {-returncode}"
    except subprocess.TimeoutExpired:
        problem = f"was stopped after {_WORKTREE_SHARE_TIMEOUT_SECONDS} seconds"
    except Exception as exc:  # noqa: BLE001 - sharing is optional, stage must go on
        problem = f"could not be started ({type(exc).__name__})"
    with contextlib.suppress(Exception):
        # Not print(): without a stderr it would write into the answer on stdout.
        sys.stderr.write(f"worktree-share: {script.name} {problem}; stage goes on\n")
        sys.stderr.flush()


def _git(root: Path, *args: str) -> str:
    proc = _run_git(
        ["git", "-C", str(root), *args],
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )
    if proc.returncode != 0:
        raise GitCommandError(tuple(args), proc.returncode, proc.stderr.strip()[:400])
    return proc.stdout.strip()


def _git_bytes(root: Path, *args: str) -> bytes:
    proc = _run_git(
        ["git", "-C", str(root), *args],
        capture_output=True,
        text=False,
        timeout=60,
        check=False,
    )
    if proc.returncode != 0:
        raise GitCommandError(tuple(args), proc.returncode, _coerce_bytes(proc.stderr).decode("utf-8", "replace")[:400])
    return _coerce_bytes(proc.stdout)


def _default_judge_root() -> Path:
    source = Path(__file__).resolve()
    for parent in source.parents:
        if (parent / "Makefile").is_file() and (parent / "packages").is_dir():
            return parent
    return source.parents[5] if len(source.parents) > 5 else source.parent


def _resolve_executable(value: str, *, relative_to: Path | None = None) -> Path:
    resolved = shutil.which(value) if "/" not in value else value
    candidate = Path(resolved or value).expanduser()
    if not candidate.is_absolute() and relative_to is not None:
        candidate = relative_to / candidate
    return candidate.resolve()


def _configured_executable_path(value: str, judge_root: Path) -> Path:
    """Keep the configured path identity before resolving symlinks."""
    if "/" not in value:
        resolved = shutil.which(value)
        return Path(resolved or value).expanduser().absolute()
    candidate = Path(value).expanduser()
    if not candidate.is_absolute():
        candidate = judge_root / candidate
    return candidate.absolute()


def judge_provenance() -> dict:
    """Return the judge root/interpreter identity used for this invocation."""
    source = Path(__file__).resolve()
    judge_root = Path(os.environ.get("JUDGE_ROOT") or _default_judge_root()).expanduser().resolve()
    configured_python = os.environ.get("SYSTEM_PYTHON")
    configured_path = _configured_executable_path(configured_python, judge_root) if configured_python else None
    interpreter_overrides = tuple(
        _configured_executable_path(value, judge_root)
        for name in ("REVIEW_PIPELINE_PYTHON", "REVIEW_PIPELINE_PACKAGE_PYTHON")
        if (value := os.environ.get(name))
    )
    system_python = _resolve_executable(configured_python or sys.executable, relative_to=judge_root)
    executable = Path(sys.executable).resolve()
    return {
        "judge_root": str(judge_root),
        "system_python": str(system_python),
        "configured_python": configured_python,
        "executable": str(executable),
        "source": str(source),
        "verified": (
            source.is_relative_to(judge_root)
            and executable == system_python
            and (
                configured_path is None
                or configured_path.is_relative_to(judge_root)
                or configured_path in interpreter_overrides
            )
        ),
    }


def _judge_provenance_refusal() -> dict | None:
    provenance = judge_provenance()
    if provenance["verified"]:
        return None
    return {"judge_provenance": provenance}


def _emit(payload: dict) -> None:
    output = dict(payload)
    output.setdefault("judge_provenance", judge_provenance())
    print(json.dumps(output, indent=2, sort_keys=True))


def _refuse(reason: str, extra: dict | None = None) -> int:
    payload = {"ok": False, "reason": reason}
    if extra:
        payload.update(extra)
    _emit(payload)
    return 2


def _branch_file_slug(branch: str) -> str:
    return _ARTIFACT_BRANCH_SLUG_RE.sub("-", branch).strip("-")


def _review_branch(subject: str, rev: int) -> str:
    stripped = subject.split("/", 1)[-1]
    return f"feature/rev{rev}-{_branch_file_slug(stripped)}"


def _path_exists_including_broken_symlink(path: Path) -> bool:
    return path.exists() or path.is_symlink()


def derive_por_keys(patch_path: Path) -> dict:
    """Derive the proof-of-reading keys from a patch file's exact bytes."""
    return _por_keys(patch_path.read_bytes())


def _por_keys(data: bytes) -> dict:
    lines = data.decode("utf-8", errors="replace").splitlines()
    nonblank = [(index, line) for index, line in enumerate(lines, start=1) if line.strip()]
    selected: list[tuple[int, str]] = []
    for lineno in POR_SAMPLE_LINES:
        if lineno <= len(lines) and lines[lineno - 1].strip():
            selected.append((lineno, lines[lineno - 1]))
    for candidate in nonblank:
        if len(selected) >= min(2, len(nonblank)):
            break
        if candidate not in selected:
            selected.append(candidate)
    samples = {str(lineno): content for lineno, content in selected}
    return {
        "line_count": len(lines),
        "md5": hashlib.md5(data).hexdigest(),
        "file_count": sum(1 for line in lines if line.startswith("+++ ")),
        "sample_lines": samples,
    }


def _run_subject_diff(root: Path, base: str, subject_tip: str) -> DiffResult:
    """Run the diff probe while preserving failed/empty/nonempty identity."""
    proc = _run_git(
        [
            "git",
            "-C",
            str(root),
            "diff",
            "--binary",
            "--no-color",
            "--no-ext-diff",
            "--no-textconv",
            "--src-prefix=a/",
            "--dst-prefix=b/",
            "--submodule=short",
            "--ignore-submodules=none",
            f"{base}..{subject_tip}",
            "--",
        ],
        capture_output=True,
        text=False,
        timeout=120,
        check=False,
    )
    data = _coerce_bytes(proc.stdout)
    stderr = _coerce_bytes(proc.stderr).decode("utf-8", "replace").strip()[:400]
    if proc.returncode != 0:
        return DiffResult(DiffOutcome.FAILED, base, subject_tip, stderr=stderr, returncode=proc.returncode)
    if not data.strip():
        return DiffResult(DiffOutcome.EMPTY, base, subject_tip, stderr=stderr)
    return DiffResult(DiffOutcome.NONEMPTY, base, subject_tip, data=data, stderr=stderr)


def _stage_git(root: Path, *args: str) -> str | None:
    try:
        return _git(root, *args)
    except (GitCommandError, OSError, subprocess.SubprocessError):
        return None


def review_evidence_root(root: Path) -> Path | None:
    """Resolve the shared evidence directory's checkout without rebasing Git probes."""
    # Keep standalone invocations on the same primary-root convention as RuntimeConfig.
    if (root / ".git").is_dir():
        return root
    common_dir = _stage_git(root, "rev-parse", "--git-common-dir")
    if not common_dir:
        return None
    common_path = (root / common_dir).resolve()
    return common_path.parent if common_path.name == ".git" else common_path


def latest_review_stage(
    root: Path, review_tip: str, *, git: Callable[..., str | None] = _stage_git
) -> tuple[tuple[str, str, str] | None, str]:
    """Find the unique newest stage commit reachable from the exact review tip."""
    # cmd_stage commits the patch before publishing the sidecar. Start with Git
    # so that an interrupted newer stage cannot fall back to an older sidecar.
    log_args = ("log", "-1", "--topo-order", "--no-merges", f"--grep=^{STAGE_TITLE}", "--format=%H%x09%s")
    newest = git(root, *log_args, review_tip, "--")
    if newest is None:
        return None, "stage_history_probe_failed"
    entry = newest.strip()
    if not entry:
        return None, "stage_binding_missing"
    stage, _, title = entry.partition("\t")
    match = _STAGE_TITLE_RE.fullmatch(title)
    if not FULL_OBJECT_ID.fullmatch(stage) or match is None:
        return None, "stage_commit_malformed"

    # A topological sort puts a descendant first, but can order parallel
    # histories arbitrarily. Exclude the selected commit and its ancestors.
    other = git(root, *log_args, review_tip, f"^{stage}", "--")
    if other is None:
        return None, "stage_history_probe_failed"
    if other.strip():
        return None, "stage_binding_ambiguous"
    label, short = match.groups()
    return (stage, label, short), ""


def stage_record_path(root: Path, stage: str) -> Path:
    return root / POR_DIR / f"stage-{stage}.json"


def read_stage_record(path: Path) -> dict | None:
    record = json.loads(path.read_text(encoding="utf-8"))
    return record if isinstance(record, dict) else None


def read_review_stage(root: Path, stage: str, label: str, short: str) -> tuple[dict | None, str, Path]:
    """Read evidence for the selected stage, with its historical filename fallback."""
    sidecar = stage_record_path(root, stage)
    try:
        try:
            record = read_stage_record(sidecar)
        except FileNotFoundError:
            sidecar = root / POR_DIR / f"{label}-{short}.json"
            record = read_stage_record(sidecar)
    except FileNotFoundError:
        return None, "stage_sidecar_missing", sidecar
    except (OSError, UnicodeError, ValueError):
        return None, "stage_sidecar_unreadable", sidecar
    if record is None:
        return None, "stage_sidecar_malformed", sidecar
    current = record.get("schema_version") == STAGE_SCHEMA
    if current != (sidecar == stage_record_path(root, stage)):
        return None, "stage_scope_mismatch", sidecar
    return record, "", sidecar


def stage_binding_line(record: dict) -> bytes:
    binding = json.dumps({key: record.get(key) for key in _BINDING_FIELDS}, sort_keys=True, separators=(",", ":"))
    return _BINDING_PREFIX + hashlib.sha256(binding.encode("ascii")).hexdigest().encode("ascii")


def stage_binding_matches(message: bytes, record: dict) -> bool:
    lines = [line for line in message.splitlines()[1:] if line.startswith(_BINDING_PREFIX)]
    if record.get("schema_version") != STAGE_SCHEMA:
        return not lines
    return lines == [stage_binding_line(record)]


def patch_matches_trees(
    root: Path, base: str, subject_tip: str, patch: bytes, *, timeout: float, historical: bool = False
) -> bool | None:
    """Replay a patch in a private index and compare complete trees."""
    if not patch or base == subject_tip:
        return False
    deadline = time.monotonic() + timeout

    # Keep the primary index and object store read-only. Git apply can write
    # blobs even for an ultimately invalid patch.
    def run(*args: str, env: dict[str, str] | None = None, data: bytes | None = None):
        return _run_git(
            ["git", "--no-replace-objects", "-C", str(root), *args],
            input=data,
            capture_output=True,
            check=False,
            timeout=max(0, deadline - time.monotonic()),
            env=env,
        )

    try:
        objects = run("rev-parse", "--path-format=absolute", "--git-path", "objects")
        if objects.returncode != 0:
            return None
        with tempfile.TemporaryDirectory(prefix="workbay-stage-proof-") as directory:
            scratch = Path(directory)
            scratch_objects = scratch / "objects"
            info = scratch_objects / "info"
            info.mkdir(parents=True)
            (info / "alternates").write_bytes(objects.stdout)
            env = {
                **checkout_git_env(),
                "GIT_INDEX_FILE": str(scratch / "index"),
                "GIT_OBJECT_DIRECTORY": str(scratch_objects),
            }
            if run("-c", "core.splitIndex=false", "read-tree", "--no-sparse-checkout", base, env=env).returncode != 0:
                return None
            applied = run(
                "-c",
                "core.splitIndex=false",
                "-c",
                "apply.ignoreWhitespace=false",
                "apply",
                "--cached",
                "--unidiff-zero",
                "--whitespace=nowarn",
                "-",
                env=env,
                data=patch,
            )
            if applied.returncode == 0:
                actual = run("write-tree", env=env)
                expected = run("rev-parse", "--verify", f"{subject_tip}^{{tree}}")
                if actual.returncode != 0 or expected.returncode != 0:
                    return None
                if actual.stdout == expected.stdout:
                    return True
        if historical:
            # Some old renderings (such as binary summaries) cannot be replayed.
            # Keep their original exact-byte proof when it is reproducible.
            original = run("diff", "--no-ext-diff", "--no-textconv", f"{base}..{subject_tip}", "--")
            return original.stdout == patch if original.returncode == 0 else None
    except (OSError, subprocess.SubprocessError):
        return None
    return False


def _worktree_entries(root: Path) -> list[dict[str, str]]:
    """Parse root-owned porcelain worktree records without trusting a path alone."""
    output = _git(root, "worktree", "list", "--porcelain")
    entries: list[dict[str, str]] = []
    current: dict[str, str] = {}

    def flush() -> None:
        if current:
            entries.append(dict(current))
            current.clear()

    for line in output.splitlines():
        if not line.strip():
            flush()
            continue
        key, separator, value = line.partition(" ")
        if separator:
            current[key] = value
    flush()
    return entries


def _validate_review_worktree(root: Path, worktree: Path, expected_branch: str) -> tuple[bool, dict]:
    """Require a registered worktree on this repo's dedicated review branch."""
    if not worktree.is_dir():
        return False, {"reason": "worktree_missing", "worktree": str(worktree)}
    try:
        entries = _worktree_entries(root)
    except GitCommandError as exc:
        return False, {
            "reason": "review_worktree_probe_failed",
            "worktree": str(worktree),
            "stderr": exc.stderr,
        }
    entry = next(
        (item for item in entries if Path(item.get("worktree", "")).resolve() == worktree),
        None,
    )
    if entry is None:
        return False, {
            "reason": "review_worktree_not_linked",
            "worktree": str(worktree),
            "expected_branch": expected_branch,
        }
    expected_ref = f"refs/heads/{expected_branch}"
    if entry.get("branch") != expected_ref:
        return False, {
            "reason": "review_worktree_not_dedicated",
            "worktree": str(worktree),
            "expected_branch": expected_branch,
            "actual_branch": entry.get("branch"),
        }
    try:
        head = _git(worktree, "rev-parse", "HEAD")
    except GitCommandError as exc:
        return False, {
            "reason": "review_worktree_probe_failed",
            "worktree": str(worktree),
            "stderr": exc.stderr,
        }
    if entry.get("HEAD") and entry["HEAD"] != head:
        return False, {
            "reason": "review_worktree_head_changed_during_probe",
            "worktree": str(worktree),
            "listed_head": entry.get("HEAD"),
            "current_head": head,
        }
    return True, {
        "worktree": str(worktree),
        "review_branch": expected_branch,
        "review_head": head,
    }


def _harvest_refuse(reason: str, extra: dict | None = None) -> int:
    receipt = {"type": "review-harvest", "schema_version": 1, **(extra or {})}
    return _refuse(reason, receipt)


def _status_paths(worktree: Path) -> list[bytes]:
    """Return every path reported by NUL-delimited porcelain status."""
    raw = _git_bytes(worktree, "status", "--porcelain=v1", "-z", "--untracked-files=all")
    records = raw.split(b"\0")
    paths: list[bytes] = []
    index = 0
    while index < len(records):
        record = records[index]
        index += 1
        if not record:
            continue
        if len(record) < 4 or record[2:3] != b" ":
            raise ValueError("malformed_porcelain_status")
        status = record[:2]
        paths.append(record[3:])
        if b"R" in status or b"C" in status:
            if index >= len(records) or not records[index]:
                raise ValueError("malformed_porcelain_rename")
            paths.append(records[index])
            index += 1
    return paths


def _cleanup_created_review_worktree(root: Path, worktree: Path, branch: str) -> dict:
    """Remove only the review tree/branch created by this stage transaction."""
    failures: list[dict] = []
    worktree_removed = False
    branch_deleted = False
    remove = _run_git(
        ["git", "-C", str(root), "worktree", "remove", "--force", str(worktree)],
        capture_output=True,
        text=True,
        timeout=120,
        check=False,
    )
    if remove.returncode == 0:
        worktree_removed = True
    else:
        failures.append(
            {
                "operation": "worktree_remove",
                "returncode": remove.returncode,
                "stderr": remove.stderr.strip()[:400],
            }
        )
    if worktree_removed:
        delete = _run_git(
            ["git", "-C", str(root), "branch", "-D", branch],
            capture_output=True,
            text=True,
            timeout=60,
            check=False,
        )
        if delete.returncode == 0:
            branch_deleted = True
        else:
            failures.append(
                {
                    "operation": "branch_delete",
                    "returncode": delete.returncode,
                    "stderr": delete.stderr.strip()[:400],
                }
            )
    return {
        "attempted": True,
        "ok": not failures,
        "worktree_removed": worktree_removed,
        "branch_deleted": branch_deleted,
        "failures": failures,
    }


def _stage_refusal(
    root: Path,
    reason: str,
    extra: dict | None,
    *,
    created_worktree: Path | None,
    created_branch: str | None,
) -> int:
    """Refuse and roll back only resources owned by this stage invocation."""
    details = dict(extra or {})
    if created_worktree is None or created_branch is None:
        return _refuse(reason, details)
    cleanup = _cleanup_created_review_worktree(root, created_worktree, created_branch)
    details["cleanup"] = cleanup
    if not cleanup["ok"]:
        details["original_reason"] = reason
        return _refuse("cleanup_failed", details)
    return _refuse(reason, details)


def cmd_stage(args: argparse.Namespace) -> int:
    root = Path(args.root).resolve()
    provenance_error = _judge_provenance_refusal()
    if provenance_error is not None:
        return _refuse("judge_provenance_mismatch", provenance_error)
    try:
        subject_tip = _git(root, "rev-parse", "--verify", "--end-of-options", f"{args.subject}^{{commit}}")
        integration_tip = _git(root, "rev-parse", "--verify", "--end-of-options", f"{args.integration}^{{commit}}")
    except GitCommandError as exc:
        return _refuse(
            "git_failed",
            {"argv": list(exc.argv), "returncode": exc.returncode, "stderr": exc.stderr},
        )
    short = subject_tip[:9]
    rev = int(args.rev)
    rev_branch = _review_branch(args.subject, rev)
    evidence_root = review_evidence_root(root)
    if evidence_root is None:
        return _refuse("review_stage_evidence_root_unknown", {"root": str(root)})
    previous_sidecar = evidence_root / POR_DIR / f"{args.slug}-{short}.json"
    if _path_exists_including_broken_symlink(previous_sidecar):
        return _refuse("por_sidecar_exists", {"sidecar": str(previous_sidecar)})
    created_worktree: Path | None = None
    if args.worktree:
        worktree = Path(args.worktree).resolve()
        valid, detail = _validate_review_worktree(root, worktree, rev_branch)
        if not valid:
            return _refuse(detail.pop("reason"), detail)
    else:
        worktree = root.parent / f"{root.name}-rev{rev}-{_branch_file_slug(args.subject.split('/', 1)[-1])}"
        if _path_exists_including_broken_symlink(worktree):
            return _refuse("rev_worktree_path_exists", {"worktree": str(worktree)})
        share_script = _worktree_share_script()
        add = _run_git(
            [
                "git",
                "-C",
                str(root),
                "worktree",
                "add",
                "-b",
                rev_branch,
                str(worktree),
                integration_tip,
            ],
            # The post-checkout hook must not share files inside git's time limit; that happens below.
            env={**checkout_git_env(), "WORKBAY_WORKTREE_SHARE_SECONDS": "0"} if share_script else None,
            capture_output=True,
            text=True,
            timeout=120,
            check=False,
        )
        if add.returncode != 0:
            return _refuse(
                "rev_worktree_add_failed",
                {
                    "branch": rev_branch,
                    "worktree": str(worktree),
                    "stderr": add.stderr.strip()[:400],
                },
            )
        created_worktree = worktree
        if share_script is not None:
            _share_worktree_files(share_script, worktree, integration_tip)
    try:
        base = _git(root, "merge-base", integration_tip, subject_tip)
        diff = _run_subject_diff(root, base, subject_tip)
        diff_detail = {
            "base": base,
            "subject": args.subject,
            "diff_outcome": diff.outcome.value,
            "stderr": diff.stderr,
        }
        if diff.outcome is DiffOutcome.FAILED:
            return _stage_refusal(
                root,
                "diff_failed",
                {**diff_detail, "returncode": diff.returncode},
                created_worktree=created_worktree,
                created_branch=rev_branch if created_worktree else None,
            )
        if diff.outcome is DiffOutcome.EMPTY:
            return _stage_refusal(
                root,
                "empty_diff",
                diff_detail,
                created_worktree=created_worktree,
                created_branch=rev_branch if created_worktree else None,
            )
        if patch_matches_trees(root, base, subject_tip, diff.data, timeout=120) is not True:
            return _stage_refusal(
                root,
                "patch_not_actual_subject_diff",
                diff_detail,
                created_worktree=created_worktree,
                created_branch=rev_branch if created_worktree else None,
            )

        reviews_dir = worktree / "docs" / "reviews"
        reviews_dir.mkdir(parents=True, exist_ok=True)
        patch_name = f"_input-{args.slug}-{short}.patch"
        patch_path = reviews_dir / patch_name
        if _path_exists_including_broken_symlink(patch_path):
            return _stage_refusal(
                root,
                "review_patch_path_exists",
                {"patch": str(patch_path)},
                created_worktree=created_worktree,
                created_branch=rev_branch if created_worktree else None,
            )
        patch_path.write_bytes(diff.data)

        rel = patch_path.relative_to(worktree)
        _git(worktree, "add", "-f", "--", str(rel))
        patch_blob = _git(worktree, "rev-parse", "--verify", f":{rel}")
        if _git_bytes(worktree, "cat-file", "blob", patch_blob) != diff.data:
            return _stage_refusal(
                root,
                "stage_patch_digest_mismatch",
                {"patch": str(rel)},
                created_worktree=created_worktree,
                created_branch=rev_branch if created_worktree else None,
            )
        record = {
            "schema_version": STAGE_SCHEMA,
            "slug": args.slug,
            "rev": rev,
            "subject": args.subject,
            "subject_tip": subject_tip,
            "integration": args.integration,
            "integration_tip": integration_tip,
            "base": base,
            "patch": str(rel),
            "patch_blob": patch_blob,
            "patch_sha256": hashlib.sha256(diff.data).hexdigest(),
            "keys": _por_keys(diff.data),
            "worktree": str(worktree),
            "review_branch": rev_branch,
            "judge_provenance": judge_provenance(),
            "ts": datetime.now(timezone.utc).isoformat(),
        }
        binding = stage_binding_line(record)
        _git(
            worktree,
            "commit",
            "-m",
            f"{STAGE_TITLE}{args.slug} at {short}",
            "-m",
            binding.decode("ascii"),
            "--",
            str(rel),
        )
        staged_commit = _git(worktree, "rev-parse", "HEAD")

        if _git(worktree, "rev-parse", "--verify", f"{staged_commit}:{rel}") != patch_blob or not stage_binding_matches(
            _git_bytes(worktree, "show", "-s", "--format=%B", staged_commit), record
        ):
            return _stage_refusal(
                root,
                "stage_commit_binding_mismatch",
                {"staged_commit": staged_commit},
                created_worktree=created_worktree,
                created_branch=rev_branch if created_worktree else None,
            )
        sidecar = stage_record_path(evidence_root, staged_commit)
        record["staged_commit"] = staged_commit
        sidecar.parent.mkdir(parents=True, exist_ok=True)
        with tempfile.TemporaryDirectory(prefix=".stage-", dir=sidecar.parent) as temp:
            pending = Path(temp) / sidecar.name
            pending.write_text(json.dumps(record, indent=2, sort_keys=True), encoding="utf-8")
            os.link(pending, sidecar)
    except GitCommandError as exc:
        return _stage_refusal(
            root,
            "git_failed",
            {"argv": list(exc.argv), "returncode": exc.returncode, "stderr": exc.stderr},
            created_worktree=created_worktree,
            created_branch=rev_branch if created_worktree else None,
        )
    except OSError as exc:
        return _stage_refusal(
            root,
            "stage_write_failed",
            {"error": str(exc)[:400]},
            created_worktree=created_worktree,
            created_branch=rev_branch if created_worktree else None,
        )

    _emit(
        {
            "ok": True,
            "worktree": str(worktree),
            "rev_branch": rev_branch,
            "patch": str(patch_path),
            "staged_commit": staged_commit,
            "subject_tip": subject_tip,
            "por_sidecar": str(sidecar),
            "diff_outcome": DiffOutcome.NONEMPTY.value,
            "judge_provenance": judge_provenance(),
            "note": "POR keys are dispatcher-held; never copy them into a brief.",
        }
    )
    return 0


def cmd_harvest(args: argparse.Namespace) -> int:
    """Commit one review document after proving it is the only dirty path."""
    root = Path(args.root).resolve()
    provenance_error = _judge_provenance_refusal()
    if provenance_error is not None:
        return _harvest_refuse("judge_provenance_mismatch", provenance_error)

    worktree = Path(args.worktree).expanduser().resolve()
    if not worktree.is_dir():
        return _harvest_refuse("worktree_missing", {"worktree": str(worktree)})
    try:
        branch = _git(worktree, "symbolic-ref", "--short", "HEAD")
    except GitCommandError as exc:
        return _harvest_refuse(
            "review_worktree_not_dedicated",
            {"worktree": str(worktree), "stderr": exc.stderr},
        )
    if _REVIEW_BRANCH_RE.fullmatch(branch) is None:
        return _harvest_refuse(
            "review_worktree_not_dedicated",
            {"worktree": str(worktree), "actual_branch": branch},
        )
    valid, detail = _validate_review_worktree(root, worktree, branch)
    if not valid:
        refusal = dict(detail)
        reason = refusal.pop("reason")
        return _harvest_refuse(reason, refusal)

    raw_doc = Path(args.doc).expanduser()
    doc_path = Path(os.path.abspath(raw_doc if raw_doc.is_absolute() else worktree / raw_doc))
    try:
        relative = doc_path.relative_to(worktree)
    except ValueError:
        return _harvest_refuse(
            "review_doc_outside_worktree",
            {"worktree": str(worktree), "doc": str(doc_path)},
        )
    if relative == Path(".") or not doc_path.is_file():
        return _harvest_refuse("review_doc_missing", {"doc": str(doc_path)})
    component = worktree
    for part in relative.parts:
        component = component / part
        if component.is_symlink():
            return _harvest_refuse("review_doc_symlink", {"doc": str(doc_path)})
    try:
        resolved_doc = doc_path.resolve(strict=True)
    except OSError as exc:
        return _harvest_refuse("review_doc_unreadable", {"doc": str(doc_path), "error": str(exc)[:400]})
    if not resolved_doc.is_relative_to(worktree):
        return _harvest_refuse(
            "review_doc_outside_worktree",
            {"worktree": str(worktree), "doc": str(doc_path)},
        )

    binding, binding_error = _stage_binding_for_review_worktree(root, worktree, branch, detail["review_head"])
    if binding_error is not None:
        return _harvest_refuse(
            "harvest_por_invalid",
            {
                "doc": str(doc_path),
                "por_reason": binding_error.get("reason", "stage_binding_invalid"),
                "missing_keys": sorted(POR_FIELD_NAMES),
                "stage_binding": binding_error,
            },
        )
    assert binding is not None
    if not _review_doc_path_is_adjudicable(relative, binding["relative_patch"]):
        return _harvest_refuse(
            "harvest_document_not_adjudicable",
            {"worktree": str(worktree), "doc": str(doc_path), "path": relative.as_posix()},
        )
    try:
        doc_text = doc_path.read_text(encoding="utf-8")
    except (OSError, UnicodeError) as exc:
        return _harvest_refuse(
            "harvest_por_invalid",
            {
                "doc": str(doc_path),
                "por_reason": "review_doc_unreadable",
                "missing_keys": sorted(POR_FIELD_NAMES),
                "error": str(exc)[:400],
            },
        )
    por_ok, por_reason = _doc_por_passes(doc_text, binding["keys"])
    verdict = _doc_verdict(doc_text)
    if not por_ok or verdict is None:
        return _harvest_refuse(
            "harvest_por_invalid",
            {
                "doc": str(doc_path),
                "por_reason": por_reason if not por_ok else "no_verdict_line",
                "missing_keys": _doc_missing_por_keys(doc_text, binding["keys"]) if not por_ok else [],
                "verdict": verdict,
            },
        )
    finding_result = _parse_findings(doc_text)
    if finding_result.invalid:
        return _harvest_refuse(
            "harvest_findings_invalid",
            {"doc": str(doc_path), "invalid_findings": list(finding_result.invalid)},
        )

    expected_path = os.fsencode(relative.as_posix())
    try:
        dirty_paths = _status_paths(worktree)
    except GitCommandError as exc:
        return _harvest_refuse(
            "git_status_failed",
            {"worktree": str(worktree), "stderr": exc.stderr},
        )
    except ValueError as exc:
        return _harvest_refuse("git_status_malformed", {"worktree": str(worktree), "error": str(exc)})
    unexpected = [path for path in dirty_paths if path != expected_path]
    if unexpected:
        return _harvest_refuse(
            "unexpected_dirty_paths",
            {"paths": [os.fsdecode(path) for path in unexpected], "doc": relative.as_posix()},
        )

    try:
        _git(worktree, "add", "-f", "--", relative.as_posix())
        dirty_paths = _status_paths(worktree)
        staged_paths = [
            path for path in _git_bytes(worktree, "diff", "--cached", "--name-only", "-z").split(b"\0") if path
        ]
    except GitCommandError as exc:
        return _harvest_refuse(
            "git_failed",
            {"argv": list(exc.argv), "returncode": exc.returncode, "stderr": exc.stderr},
        )
    except ValueError as exc:
        return _harvest_refuse("git_status_malformed", {"worktree": str(worktree), "error": str(exc)})
    unexpected = [path for path in dirty_paths if path != expected_path]
    staged_unexpected = [path for path in staged_paths if path != expected_path]
    if unexpected or staged_unexpected:
        return _harvest_refuse(
            "unexpected_dirty_paths",
            {
                "paths": [os.fsdecode(path) for path in sorted(set(unexpected + staged_unexpected))],
                "doc": relative.as_posix(),
            },
        )
    if expected_path not in staged_paths:
        return _harvest_refuse("review_doc_not_dirty", {"doc": relative.as_posix()})

    try:
        _git(worktree, "commit", "-m", "review: harvest review document", "--only", "--", relative.as_posix())
        commit = _git(worktree, "rev-parse", "HEAD")
        committed_paths = [
            path
            for path in _git_bytes(worktree, "diff-tree", "--no-commit-id", "--name-only", "-r", "-z", "HEAD").split(
                b"\0"
            )
            if path
        ]
    except GitCommandError as exc:
        return _harvest_refuse(
            "harvest_commit_failed",
            {"argv": list(exc.argv), "returncode": exc.returncode, "stderr": exc.stderr},
        )
    if committed_paths != [expected_path]:
        return _harvest_refuse(
            "harvest_commit_scope_mismatch",
            {
                "commit": commit,
                "committed_paths": [os.fsdecode(path) for path in committed_paths],
                "expected_path": relative.as_posix(),
            },
        )
    committed, committed_reason = _committed_file_matches(worktree, commit, relative, doc_path)
    if not committed:
        return _harvest_refuse(
            committed_reason,
            {"commit": commit, "doc": str(doc_path), "committed_paths": [relative.as_posix()]},
        )

    _emit(
        {
            "ok": True,
            "type": "review-harvest",
            "schema_version": 1,
            "worktree": str(worktree),
            "review_branch": branch,
            "doc": str(doc_path),
            "commit": commit,
            "committed_paths": [relative.as_posix()],
        }
    )
    return 0


def _doc_por_passes(doc_text: str, keys: dict) -> tuple[bool, str]:
    """Require one exact structured POR object, including every sample field."""
    if not isinstance(keys, dict) or set(keys) != POR_FIELD_NAMES:
        return False, "por_keys_malformed"
    if type(keys.get("line_count")) is not int or type(keys.get("file_count")) is not int:
        return False, "por_counts_malformed"
    samples = keys.get("sample_lines")
    if (
        not isinstance(samples, dict)
        or not samples
        or any(
            not isinstance(line, str)
            or not isinstance(value, str)
            or not value.strip()
            or not line.isdigit()
            or int(line) < 1
            or int(line) > keys["line_count"]
            for line, value in samples.items()
        )
    ):
        return False, "por_samples_empty_or_clamped"
    candidates = []
    for line in doc_text.splitlines():
        stripped = line.strip()
        prefix = next((item for item in POR_PREFIXES if stripped.startswith(item)), None)
        if prefix is not None:
            candidates.append(stripped[len(prefix) :].strip())
    if len(candidates) != 1:
        return False, "por_structure_missing_or_ambiguous"
    try:
        provided = json.loads(candidates[0])
    except (TypeError, json.JSONDecodeError):
        return False, "por_structure_malformed"
    if not isinstance(provided, dict) or set(provided) != POR_FIELD_NAMES:
        return False, "por_fields_mismatch"
    if type(provided.get("line_count")) is not int or type(provided.get("file_count")) is not int:
        return False, "por_counts_malformed"
    if not isinstance(provided.get("md5"), str) or not isinstance(provided.get("sample_lines"), dict):
        return False, "por_fields_malformed"
    if provided != keys:
        return False, "por_values_mismatch"
    return True, "ok"


def _doc_missing_por_keys(doc_text: str, keys: dict) -> list[str]:
    """Name fields absent from a document's POR record for harvest refusals."""
    candidates = []
    for line in doc_text.splitlines():
        stripped = line.strip()
        prefix = next((item for item in POR_PREFIXES if stripped.startswith(item)), None)
        if prefix is not None:
            candidates.append(stripped[len(prefix) :].strip())
    if len(candidates) != 1:
        return sorted(POR_FIELD_NAMES)
    try:
        provided = json.loads(candidates[0])
    except (TypeError, json.JSONDecodeError):
        return sorted(POR_FIELD_NAMES)
    if not isinstance(provided, dict):
        return sorted(POR_FIELD_NAMES)

    missing = set(POR_FIELD_NAMES - provided.keys())
    provided_samples = provided.get("sample_lines")
    expected_samples = keys.get("sample_lines", {}) if isinstance(keys, dict) else {}
    if not isinstance(provided_samples, dict):
        missing.add("sample_lines")
    elif isinstance(expected_samples, dict):
        missing.update(
            f"sample_lines.{line}" for line, value in expected_samples.items() if provided_samples.get(line) != value
        )
    return sorted(missing)


def _doc_verdict(doc_text: str) -> str | None:
    first = doc_text.lstrip().splitlines()[0].strip() if doc_text.strip() else ""
    return _VERDICT_TOKENS.get(first)


def _review_doc_path_is_adjudicable(relative: Path, relative_patch: Path) -> bool:
    """Share adjudication's allowlist for review documents with harvest."""
    return relative.parts[:2] == ("docs", "reviews") and relative != relative_patch


def _inline_severity(rest: str) -> str | None:
    match = _INLINE_SEVERITY.search(rest)
    if match is None:
        return None
    return next((value for value in match.groupdict().values() if value), "").upper()


def _parse_findings(
    doc_text: str,
    *,
    blocking_severities: tuple[str, ...] = BLOCKING_SEVERITIES,
) -> FindingResult:
    """Parse only canonical finding IDs and explicit severity metadata."""
    lines = doc_text.splitlines()
    findings: list[dict] = []
    invalid: list[str] = []
    for index, line in enumerate(lines):
        header = _FINDING_HEADER.match(line)
        if header is None:
            candidate = _FINDING_CANDIDATE.match(line)
            if candidate is not None:
                invalid.append(f"{candidate.group('id').upper()}:unknown_finding_id")
            continue
        finding_id = header.group("id").upper()
        rest = header.group("rest")
        severity = _inline_severity(rest)
        if severity is None and _UNKNOWN_INLINE_SEVERITY.search(rest):
            invalid.append(f"{finding_id}:invalid_inline_severity")
            continue
        if severity is None:
            for following in lines[index + 1 :]:
                if _FINDING_HEADER.match(following):
                    break
                if not following.strip():
                    continue
                marker = _FOLLOWING_SEVERITY.match(following)
                if marker is not None:
                    severity = marker.group("severity").upper()
                    break
                if re.match(r"^\s*[*_`#-]*\s*Severity\s*:", following, re.IGNORECASE):
                    invalid.append(f"{finding_id}:invalid_following_severity")
                    break
        if severity not in _ALL_SEVERITIES:
            invalid.append(f"{finding_id}:missing_or_unknown_severity")
            continue
        findings.append({"id": finding_id, "severity": severity})
    return FindingResult(
        blocking=sum(item["severity"] in blocking_severities for item in findings),
        findings=tuple(findings),
        invalid=tuple(invalid),
    )


def _count_blocking_findings(doc_text: str) -> int:
    return _parse_findings(doc_text).blocking


def _stage_sidecar_for_patch(
    evidence_root: Path, patch_path: Path, subject: str, subject_tip: str
) -> tuple[Path | None, dict | None, dict | None]:
    """Find the unique sidecar that names this exact staged patch."""
    sidecar_dir = evidence_root / POR_DIR
    if not sidecar_dir.is_dir():
        return None, None, {"reason": "stage_sidecar_missing", "sidecar_dir": str(sidecar_dir)}
    candidates = sorted(set(sidecar_dir.glob(f"*-{subject_tip[:9]}.json")) | set(sidecar_dir.glob("stage-*.json")))
    matching: list[tuple[Path, dict]] = []
    malformed: list[str] = []
    for sidecar in candidates:
        try:
            record = read_stage_record(sidecar)
        except (OSError, UnicodeError, json.JSONDecodeError):
            malformed.append(str(sidecar))
            continue
        if record is None:
            malformed.append(str(sidecar))
            continue
        if record.get("subject") != subject or record.get("subject_tip") != subject_tip:
            continue
        try:
            worktree = Path(record["worktree"]).resolve()
            relative_patch = patch_path.relative_to(worktree)
        except (KeyError, TypeError, ValueError):
            continue
        if str(relative_patch) == record.get("patch"):
            matching.append((sidecar, record))
    if len(matching) == 1:
        sidecar, record = matching[0]
        return sidecar, record, None
    if len(matching) > 1:
        return (
            None,
            None,
            {
                "reason": "stage_sidecar_ambiguous",
                "sidecars": [str(path) for path, _ in matching],
            },
        )
    return (
        None,
        None,
        {
            "reason": "stage_sidecar_missing",
            "candidates": [str(path) for path in candidates],
            "malformed_sidecars": malformed,
            "patch": str(patch_path),
        },
    )


def _is_ancestor(root: Path, ancestor: str, descendant: str) -> bool | None:
    proc = _run_git(
        ["git", "-C", str(root), "merge-base", "--is-ancestor", ancestor, descendant],
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )
    if proc.returncode == 0:
        return True
    if proc.returncode == 1:
        return False
    return None


def _committed_file_matches(worktree: Path, commit: str, relative: Path, path: Path) -> tuple[bool, str]:
    try:
        committed = _git_bytes(worktree, "show", f"{commit}:{relative.as_posix()}")
        current = path.read_bytes()
    except (GitCommandError, OSError):
        return False, "review_doc_not_committed"
    if current != committed:
        return False, "review_doc_worktree_changed"
    return True, "ok"


def _validate_stage_binding(
    root: Path, evidence_root: Path, patch_path: Path, sidecar_path: Path, record: dict
) -> tuple[dict | None, dict | None]:
    subject, subject_tip = record.get("subject"), record.get("subject_tip")
    required = {
        "schema_version",
        "subject",
        "subject_tip",
        "integration",
        "base",
        "patch",
        "patch_sha256",
        "keys",
        "staged_commit",
        "worktree",
        "review_branch",
        "rev",
        "judge_provenance",
    }
    schema = record.get("schema_version")
    if type(schema) is not int or schema not in {2, STAGE_SCHEMA} or not required.issubset(record):
        return None, {"reason": "stage_sidecar_malformed", "sidecar": str(sidecar_path)}
    try:
        worktree = Path(record["worktree"]).resolve()
        staged_commit = str(record["staged_commit"])
        relative_patch = patch_path.relative_to(worktree)
        patch_data = patch_path.read_bytes()
    except (KeyError, TypeError, ValueError, OSError) as exc:
        return None, {"reason": "stage_binding_invalid", "error": str(exc)[:400]}
    if not FULL_OBJECT_ID.fullmatch(staged_commit) or (
        (schema == STAGE_SCHEMA) != (sidecar_path == stage_record_path(evidence_root, staged_commit))
    ):
        return None, {"reason": "stage_scope_mismatch", "sidecar": str(sidecar_path)}
    if str(relative_patch) != record["patch"]:
        return None, {"reason": "stage_patch_path_mismatch", "sidecar": str(sidecar_path)}
    try:
        record_rev = int(record["rev"])
    except (KeyError, TypeError, ValueError):
        return None, {"reason": "stage_sidecar_malformed", "sidecar": str(sidecar_path)}
    expected_branch = _review_branch(subject, record_rev)
    if record.get("review_branch") != expected_branch:
        return None, {
            "reason": "stage_review_branch_mismatch",
            "expected_branch": expected_branch,
            "actual_branch": record.get("review_branch"),
        }
    valid_worktree, worktree_detail = _validate_review_worktree(root, worktree, record["review_branch"])
    if not valid_worktree:
        return None, {"reason": "stage_review_worktree_invalid", **worktree_detail}
    current_head = worktree_detail["review_head"]
    descendant = _is_ancestor(root, staged_commit, current_head)
    if descendant is not True:
        return None, {
            "reason": "stage_commit_not_in_review_worktree",
            "staged_commit": staged_commit,
            "review_head": current_head,
        }
    try:
        staged_patch = _git_bytes(worktree, "show", f"{staged_commit}:{relative_patch.as_posix()}")
        message = _git_bytes(worktree, "show", "-s", "--format=%B", staged_commit)
        if schema == STAGE_SCHEMA:
            blob = _git(worktree, "rev-parse", "--verify", f"{staged_commit}:{relative_patch.as_posix()}")
            if blob != record.get("patch_blob"):
                return None, {"reason": "stage_patch_digest_mismatch", "sidecar": str(sidecar_path)}
    except GitCommandError as exc:
        return None, {
            "reason": "stage_patch_not_committed",
            "staged_commit": staged_commit,
            "stderr": exc.stderr,
        }
    if staged_patch != patch_data:
        return None, {
            "reason": "stage_patch_not_committed",
            "staged_commit": staged_commit,
            "patch_sha256": hashlib.sha256(patch_data).hexdigest(),
            "staged_patch_sha256": hashlib.sha256(staged_patch).hexdigest(),
        }
    keys = derive_por_keys(patch_path)
    if record["keys"] != keys or record["patch_sha256"] != hashlib.sha256(patch_data).hexdigest():
        return None, {"reason": "stage_por_mismatch", "sidecar": str(sidecar_path)}
    if not stage_binding_matches(message, record):
        return None, {"reason": "stage_commit_binding_mismatch", "sidecar": str(sidecar_path)}
    try:
        integration_tip = _git(root, "rev-parse", "--verify", "--end-of-options", f"{record['integration']}^{{commit}}")
        base = _git(root, "merge-base", integration_tip, subject_tip)
    except GitCommandError as exc:
        return None, {"reason": "git_failed", "argv": list(exc.argv), "stderr": exc.stderr}
    if base != record["base"]:
        return None, {
            "reason": "stage_base_moved",
            "staged_base": record["base"],
            "current_base": base,
        }
    if schema == 2:
        matches = patch_matches_trees(root, base, subject_tip, staged_patch, timeout=120, historical=True)
        if matches is None:
            return None, {"reason": "diff_failed", "diff_outcome": DiffOutcome.FAILED.value}
        if not matches:
            return None, {"reason": "patch_not_actual_subject_diff", "sidecar": str(sidecar_path)}
    return {
        "sidecar": str(sidecar_path),
        "record": record,
        "worktree": worktree,
        "relative_patch": relative_patch,
        "staged_commit": staged_commit,
        "review_head": current_head,
        "keys": keys,
    }, None


def _stage_binding_for_review_worktree(
    root: Path, worktree: Path, branch: str, review_head: str
) -> tuple[dict | None, dict | None]:
    """Validate the sidecar for the newest stage in this checkout's history."""
    latest, reason = latest_review_stage(worktree, review_head)
    if latest is None:
        return None, {"reason": reason, "review_head": review_head}
    evidence_root = review_evidence_root(root)
    if evidence_root is None:
        return None, {"reason": "review_stage_evidence_root_unknown", "root": str(root)}
    stage, label, short = latest
    record, reason, sidecar = read_review_stage(evidence_root, stage, label, short)
    if record is None:
        return None, {"reason": reason, "sidecar": str(sidecar)}

    subject, subject_tip, relative_patch = (record.get(key) for key in ("subject", "subject_tip", "patch"))
    if not all(isinstance(value, str) and value for value in (subject, subject_tip, relative_patch)):
        return None, {"reason": "stage_sidecar_malformed", "sidecar": str(sidecar)}
    if (
        record.get("staged_commit") != stage
        or record.get("review_branch") != branch
        or not FULL_OBJECT_ID.fullmatch(subject_tip)
        or not subject_tip.startswith(short)
        or relative_patch != f"docs/reviews/_input-{label}-{short}.patch"
    ):
        return None, {"reason": "stage_sidecar_mismatch", "sidecar": str(sidecar)}
    try:
        recorded_worktree = Path(record["worktree"]).resolve()
    except (KeyError, TypeError, OSError, RuntimeError, ValueError):
        return None, {"reason": "stage_sidecar_missing", "malformed_sidecars": [str(sidecar)]}
    if recorded_worktree != worktree:
        return None, {"reason": "stage_scope_mismatch", "sidecar": str(sidecar)}

    binding, error = _validate_stage_binding(root, evidence_root, worktree / relative_patch, sidecar, record)
    if binding is not None and binding["review_head"] != review_head:
        return None, {"reason": "review_worktree_head_changed_during_probe", "review_head": binding["review_head"]}
    return binding, error


def _inspect_review_doc(
    doc_arg: str,
    binding: dict,
    blocking_severities: tuple[str, ...] = BLOCKING_SEVERITIES,
) -> tuple[dict, dict | None]:
    doc_path = Path(doc_arg).resolve()
    if not doc_path.is_file():
        return {"doc": doc_arg, "counted": False, "status": "excluded", "reason": "missing"}, None
    worktree = binding["worktree"]
    try:
        relative = doc_path.relative_to(worktree)
    except ValueError:
        return {
            "doc": doc_arg,
            "counted": False,
            "status": "excluded",
            "reason": "review_doc_outside_worktree",
        }, None
    if not _review_doc_path_is_adjudicable(relative, binding["relative_patch"]):
        return {
            "doc": doc_arg,
            "counted": False,
            "status": "excluded",
            "reason": "review_doc_path_invalid",
        }, None
    committed, committed_reason = _committed_file_matches(worktree, binding["review_head"], relative, doc_path)
    if not committed:
        return {
            "doc": doc_arg,
            "counted": False,
            "status": "excluded",
            "reason": committed_reason,
        }, None
    try:
        text = doc_path.read_text(encoding="utf-8")
    except (OSError, UnicodeError) as exc:
        return {
            "doc": doc_arg,
            "counted": False,
            "status": "excluded",
            "reason": "review_doc_unreadable",
            "error": str(exc)[:400],
        }, None
    if not text.strip():
        return {"doc": doc_arg, "counted": False, "status": "empty", "reason": "empty"}, None
    por_ok, por_reason = _doc_por_passes(text, binding["keys"])
    verdict = _doc_verdict(text)
    if not por_ok or verdict is None:
        return {
            "doc": doc_arg,
            "counted": False,
            "status": "excluded",
            "reason": por_reason if not por_ok else "no_verdict_line",
        }, None
    finding_result = _parse_findings(text, blocking_severities=blocking_severities)
    if finding_result.invalid:
        return {
            "doc": doc_arg,
            "counted": False,
            "status": "excluded",
            "reason": "invalid_finding_grammar",
            "invalid_findings": list(finding_result.invalid),
        }, None
    report = {
        "doc": doc_arg,
        "counted": True,
        "status": "counted",
        "verdict": verdict,
        "blocking_findings": finding_result.blocking,
        "findings": list(finding_result.findings),
    }
    return report, report


def _doc_counts(docs_report: list[dict]) -> dict:
    counted = [item for item in docs_report if item.get("counted")]
    excluded = [item for item in docs_report if item.get("status") == "excluded"]
    empty = [item for item in docs_report if item.get("status") == "empty"]
    return {
        "counted_count": len(counted),
        "excluded_count": len(excluded),
        "empty_count": len(empty),
        "empty": bool(empty),
    }


def _invalidate_prior_adjudication(root: Path, subject: str) -> dict | None:
    """Remove prior gate evidence before reporting a failed adjudication."""
    artifact = root / ADJUDICATION_DIR / f"{_branch_file_slug(subject)}.json"
    if not _path_exists_including_broken_symlink(artifact):
        return None
    try:
        artifact.unlink()
    except OSError as exc:
        return {"artifact": str(artifact), "error": str(exc)[:400]}
    return {"artifact": str(artifact), "invalidated": True}


def cmd_adjudicate(args: argparse.Namespace) -> int:
    root = Path(args.root).resolve()
    blocking_severities = _landing_blocking_severities(root)
    provenance_error = _judge_provenance_refusal()
    if provenance_error is not None:
        return _refuse("judge_provenance_mismatch", provenance_error)
    patch_path = Path(args.patch).resolve()
    if not patch_path.is_file():
        return _refuse("patch_missing", {"patch": str(patch_path)})
    staged = re.search(r"-([0-9a-f]{9})\.patch$", patch_path.name)
    if staged is None:
        return _refuse("patch_name_missing_staged_tip", {"patch": patch_path.name})
    try:
        subject_tip = _git(root, "rev-parse", args.subject)
    except GitCommandError as exc:
        return _refuse(
            "git_failed",
            {"argv": list(exc.argv), "returncode": exc.returncode, "stderr": exc.stderr},
        )
    if not subject_tip.startswith(staged.group(1)):
        return _refuse(
            "subject_tip_moved_since_stage",
            {"staged_tip_short": staged.group(1), "current_tip": subject_tip},
        )
    evidence_root = review_evidence_root(root)
    if evidence_root is None:
        return _refuse("review_stage_evidence_root_unknown", {"root": str(root)})
    sidecar, record, error = _stage_sidecar_for_patch(evidence_root, patch_path, args.subject, subject_tip)
    if error is not None:
        return _refuse(error.pop("reason"), error)
    assert sidecar is not None and record is not None
    binding, binding_error = _validate_stage_binding(root, evidence_root, patch_path, sidecar, record)
    if binding_error is not None:
        return _refuse(binding_error.pop("reason"), binding_error)
    assert binding is not None
    if not args.docs:
        report = {"docs": [], **_doc_counts([])}
        invalidation = _invalidate_prior_adjudication(root, args.subject)
        if invalidation is not None:
            report["prior_adjudication"] = invalidation
            if not invalidation.get("invalidated", False):
                return _refuse("adjudication_artifact_invalidation_failed", report)
        return _refuse("empty_expected_documents", report)
    if len(set(args.docs)) != len(args.docs):
        report = {"docs": args.docs, "duplicate_count": len(args.docs) - len(set(args.docs))}
        invalidation = _invalidate_prior_adjudication(root, args.subject)
        if invalidation is not None:
            report["prior_adjudication"] = invalidation
            if not invalidation.get("invalidated", False):
                return _refuse("adjudication_artifact_invalidation_failed", report)
        return _refuse("duplicate_expected_documents", report)

    docs_report: list[dict] = []
    counted: list[dict] = []
    for doc_arg in args.docs:
        report, counted_report = _inspect_review_doc(
            doc_arg,
            binding,
            blocking_severities=blocking_severities,
        )
        docs_report.append(report)
        if counted_report is not None:
            counted.append(counted_report)
    counts = _doc_counts(docs_report)
    report = {
        "docs": docs_report,
        **counts,
        "stage_binding": {
            "sidecar": binding["sidecar"],
            "worktree": str(binding["worktree"]),
            "review_head": binding["review_head"],
            "staged_commit": binding["staged_commit"],
        },
    }
    if counts["empty_count"]:
        invalidation = _invalidate_prior_adjudication(root, args.subject)
        if invalidation is not None:
            report["prior_adjudication"] = invalidation
            if not invalidation.get("invalidated", False):
                return _refuse("adjudication_artifact_invalidation_failed", report)
        return _refuse("empty_expected_documents", report)
    if counts["excluded_count"]:
        invalidation = _invalidate_prior_adjudication(root, args.subject)
        if invalidation is not None:
            report["prior_adjudication"] = invalidation
            if not invalidation.get("invalidated", False):
                return _refuse("adjudication_artifact_invalidation_failed", report)
        return _refuse("excluded_expected_documents", report)
    if not counted:
        invalidation = _invalidate_prior_adjudication(root, args.subject)
        if invalidation is not None:
            report["prior_adjudication"] = invalidation
            if not invalidation.get("invalidated", False):
                return _refuse("adjudication_artifact_invalidation_failed", report)
        return _refuse("no_counted_reviews", report)

    total_blocking = sum(d["blocking_findings"] for d in counted)
    all_merge = all(d["verdict"] == "MERGE" for d in counted)
    verdict = "MERGE" if (all_merge and total_blocking == 0) else "REVISE"

    artifact_dir = root / ADJUDICATION_DIR
    artifact_dir.mkdir(parents=True, exist_ok=True)
    artifact = artifact_dir / f"{_branch_file_slug(args.subject)}.json"
    # Preserve the policy input alongside its derived verdict (P9 PRINCIPLES.md:134).
    artifact.write_text(
        json.dumps(
            {
                "subject": args.subject,
                "subject_tip": subject_tip,
                "verdict": verdict,
                "blocking_findings": total_blocking,
                "blocking_severities": list(blocking_severities),
                "docs": docs_report,
                "patch": str(patch_path),
                "por_keys_rederived": True,
                "stage_binding": report["stage_binding"],
                "judge_provenance": judge_provenance(),
                "ts": datetime.now(timezone.utc).isoformat(),
            },
            indent=2,
            sort_keys=True,
        ),
        encoding="utf-8",
    )
    _emit(
        {
            "ok": verdict == "MERGE",
            "verdict": verdict,
            "blocking_findings": total_blocking,
            "docs": docs_report,
            "artifact": str(artifact),
            "stage_binding": report["stage_binding"],
            "judge_provenance": judge_provenance(),
        }
    )
    return 0 if verdict == "MERGE" else 2


def _conflict_marker_pattern(root: Path) -> str:
    """Marker matcher honouring this repository's ``merge.conflictMarkerSize``.

    Git writes markers whose width is configurable per repository and per
    attribute, so a matcher hardwired to seven characters misses every marker
    in a repository that widened them. Quantifiers keep this module's own
    source free of a literal marker line, so the gate never rejects itself.
    """
    proc = _run_git(
        ["git", "-C", str(root), "config", "--get", "merge.conflictMarkerSize"],
        capture_output=True,
        text=True,
        timeout=30,
        check=False,
    )
    try:
        size = int(proc.stdout.strip())
    except (TypeError, ValueError):
        size = _CONFLICT_MARKER_DEFAULT_SIZE
    size = max(size, _CONFLICT_MARKER_MIN_SIZE)
    return r"^(<{%d,} |>{%d,} )" % (size, size)


def scan_tip_for_conflict_markers(root: Path, tip: str) -> tuple[list[str], str | None]:
    """Return ``(hits, error)`` for tracked text blobs at ``tip``.

    ``git grep`` against a tree needs no checkout, so the subject branch is
    scanned without disturbing the working copy. ``-I`` skips binary blobs,
    which cannot carry a marker git would have written.

    Exit 1 means "no match" and is the passing case. Any other non-zero exit is
    an unknown answer and is reported as an error rather than as absence: a
    gate that read a scan failure as "clean" would authorise exactly the merge
    it exists to refuse.
    """
    proc = _run_git(
        ["git", "-C", str(root), "grep", "-I", "-n", "-E", _conflict_marker_pattern(root), tip, "--"],
        capture_output=True,
        text=True,
        timeout=120,
        check=False,
    )
    if proc.returncode == 1:
        return [], None
    if proc.returncode != 0:
        return [], (proc.stderr or "").strip()[:200] or f"git grep exit {proc.returncode}"
    hits = [line for line in proc.stdout.splitlines() if line.strip()]
    return hits, None


def check_merge_gate(root: Path, subject: str) -> tuple[bool, dict]:
    """Shared gate: adjudication artifact present, MERGE, fenced to the tip."""
    artifact = root / ADJUDICATION_DIR / f"{_branch_file_slug(subject)}.json"
    if not artifact.is_file():
        return False, {"reason": "adjudication_artifact_missing", "expected": str(artifact)}
    try:
        record = json.loads(artifact.read_text(encoding="utf-8"))
    except (json.JSONDecodeError, OSError) as exc:
        return False, {"reason": "adjudication_artifact_unreadable", "error": str(exc)[:200]}
    if not isinstance(record, dict):
        return False, {"reason": "adjudication_artifact_malformed"}
    if record.get("verdict") != "MERGE":
        return False, {"reason": "verdict_not_merge", "verdict": record.get("verdict")}
    if record.get("subject") != subject:
        return False, {"reason": "subject_mismatch", "recorded_subject": record.get("subject")}
    proc = _run_git(
        ["git", "-C", str(root), "rev-parse", subject],
        capture_output=True,
        text=True,
        timeout=30,
        check=False,
    )
    if proc.returncode != 0:
        return False, {"reason": "subject_tip_unresolvable", "stderr": proc.stderr.strip()[:200]}
    tip = proc.stdout.strip()
    if record.get("subject_tip") != tip:
        return False, {
            "reason": "stale_adjudication_tip",
            "adjudicated_tip": record.get("subject_tip"),
            "current_tip": tip,
        }
    allowed = os.environ.get(CONFLICT_MARKER_ESCAPE_HATCH_ENV, "").strip() == "1"
    hits, scan_error = scan_tip_for_conflict_markers(root, tip)
    if scan_error is not None:
        return False, {"reason": "conflict_marker_scan_failed", "error": scan_error}
    if hits and not allowed:
        return False, {
            "reason": "subject_tip_has_conflict_markers",
            "subject_tip": tip,
            "hit_count": len(hits),
            "hits": hits[:20],
            "escape_hatch": CONFLICT_MARKER_ESCAPE_HATCH_ENV,
        }
    return True, {
        "reason": "ok",
        "artifact": str(artifact),
        "subject_tip": tip,
        "conflict_markers_allowed": bool(hits) and allowed,
    }


def cmd_merge_gate(args: argparse.Namespace) -> int:
    root = Path(args.root).resolve()
    provenance_error = _judge_provenance_refusal()
    if provenance_error is not None:
        return _refuse("judge_provenance_mismatch", provenance_error)
    ok, detail = check_merge_gate(root, args.subject)
    _emit({"ok": ok, "subject": args.subject, **detail})
    return 0 if ok else 2


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="review_pipeline")
    parser.add_argument("--root", default=".", help="integration repo root")
    sub = parser.add_subparsers(dest="command", required=True)

    p_stage = sub.add_parser("stage")
    p_stage.add_argument("--subject", required=True)
    p_stage.add_argument("--slug", required=True)
    p_stage.add_argument("--integration", default="main")
    p_stage.add_argument(
        "--worktree",
        default=None,
        help="existing review worktree to commit into; omitted -> stage cuts one",
    )
    p_stage.add_argument(
        "--rev",
        type=int,
        default=1,
        help="review round number for the created worktree/branch (feature/rev<r>-<subject>)",
    )
    p_stage.set_defaults(func=cmd_stage)

    p_harvest = sub.add_parser("harvest")
    p_harvest.add_argument("--worktree", required=True, help="registered review worktree")
    p_harvest.add_argument("--doc", required=True, help="review document path, relative to the worktree or absolute")
    p_harvest.set_defaults(func=cmd_harvest)

    p_adj = sub.add_parser("adjudicate")
    p_adj.add_argument("--subject", required=True)
    p_adj.add_argument("--patch", required=True)
    p_adj.add_argument("--docs", nargs="*", required=True)
    p_adj.set_defaults(func=cmd_adjudicate)

    p_gate = sub.add_parser("merge-gate")
    p_gate.add_argument("--subject", required=True)
    p_gate.set_defaults(func=cmd_merge_gate)

    args = parser.parse_args(argv)
    try:
        return args.func(args)
    except SystemExit as exc:
        return int(exc.code) if isinstance(exc.code, int) else 2


if __name__ == "__main__":
    raise SystemExit(main())
