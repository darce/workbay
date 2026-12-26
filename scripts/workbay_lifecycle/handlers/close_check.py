"""``close-check`` subcommand (internal).

The local merge gate. Runs every ``review-ready`` check and adds the
close-only ones that prove a branch is safe to land — sub-implementation note.2
covers the mergeability check (``git merge-tree`` against the merge
base). Later sub-slices add the unresolved-blocker and
required-close-decision checks plus the ``handoff-close-check`` alias.
"""

from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
import tempfile
from collections import Counter
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING

import resolver

from . import _common, review_ready

if TYPE_CHECKING:
    from workbay_protocol.state_machine_audit import (
        StateMachine,
        StateMachineAuditReport,
        TlaEscalationRequired,
        UndeclaredStateMachine,
    )

_STATE_MACHINE_REGISTRIES = (
    Path("config/state-machines/state_machine_registry.yaml"),
    Path(".workbay/state_machine_registry.yaml"),
)
_STATE_MACHINE_REGISTRY_PATHS = {path.as_posix() for path in _STATE_MACHINE_REGISTRIES}
_AUDIT_COMMANDS = "Run `make audit-state-machines` or `workbay audit-state-machines --changed` for details."
_FindingFingerprint = tuple[str, str, str, str]


@dataclass(frozen=True)
class _StateMachineAuditProbe:
    summary: dict[str, str | int | bool]
    reason: str | None = None
    warning: str | None = None


def _probe_dirty_main_protected_paths(repo: Path) -> list[str]:
    """Return dirty protected paths on the canonical workspace's main checkout.

    internal (finding internal): post-merge was retuned
    to warn-only in implementation note. The merge gate must therefore pick up the
    same dirty-protected-paths-on-main detection so close-check refuses
    to declare ``ready`` while the canonical workspace still carries
    uncommitted protected-path drift on main.

    Reuses the same hook helpers ``check_main_clean.py`` and the doctor
    facet rely on so all three surfaces agree on what counts as dirty.
    Returns an empty list when:

    - there is no canonical workspace (degraded git state),
    - the canonical workspace's branch is not main/master,
    - the helpers or the harness contract are unavailable,
    - ``find_dirty_protected_paths`` returns ``DirtyProtectedDegraded``
      (git status probe timed out or exited non-zero).

    Degraded probe results intentionally fall through to "no dirty paths"
    rather than blocking the gate or inventing a synthetic dirty path —
    the operator gets the explicit doctor facet for diagnosis. This is
    deliberately softer than the PreToolUse guards, which fail closed on
    the same third state.
    """
    canonical = resolver.canonical_workspace_root(repo) or repo
    canonical_branch = resolver.current_branch(canonical)
    if canonical_branch not in {"main", "master"}:
        return []

    hooks_dir = _common.find_hooks_dir(canonical)
    if hooks_dir is None:
        return []

    sys.path.insert(0, str(hooks_dir))
    try:
        from _branch_isolation_guard import (  # noqa: PLC0415
            DirtyProtectedDegraded,
            find_dirty_protected_paths,
        )
        from _harness_protocol import (  # noqa: PLC0415
            HarnessContractMissingError,
            load_branch_isolation_policy,
        )
    except ImportError:
        return []

    try:
        policy = load_branch_isolation_policy(canonical)
    except HarnessContractMissingError:
        return []
    except Exception:
        return []

    result = find_dirty_protected_paths(
        branch=canonical_branch,
        repo_root=str(canonical),
        policy=policy,
        protected_branches={"main", "master"},
    )
    if result is None:
        return []
    # Degraded probe: not proven dirty. Do not surface a synthetic path
    # and do not block close-check; doctor owns operator-facing diagnosis.
    if isinstance(result, DirtyProtectedDegraded):
        return []
    _resolved_branch, dirty_paths = result
    return list(dirty_paths)


def _is_mergeable(repo: Path, base: str) -> bool:
    """Return True iff merging ``HEAD`` into ``base`` would not conflict.

    Uses ``git merge-tree --write-tree`` (porcelain v2): non-zero exit
    or a ``conflict`` marker in the output means the merge would
    require manual resolution.
    """
    merge_base = resolver.merge_base(repo, base)
    if merge_base is None:
        # No merge base means unrelated histories — treat as mergeable
        # only when there is no shared ancestor *and* no diff; the
        # review-ready foundation already rejects no-changes branches,
        # so this falls through to "treat as mergeable" for the rare
        # detached case.
        return True
    proc = resolver._run_git(repo, "merge-tree", "--write-tree", base, "HEAD")
    if proc is None:
        return False
    if proc.returncode != 0:
        return False
    # `git merge-tree --write-tree` prints the merged tree sha on the
    # first line, then any conflict markers. The presence of "<<<<"
    # blocks indicates conflicts.
    return "<<<<<<<" not in proc.stdout


def _git_bytes(repo: Path, *args: str) -> subprocess.CompletedProcess[bytes]:
    return subprocess.run(  # noqa: S603 - fixed Git commands, without a shell
        ["git", "--no-optional-locks", *args],  # noqa: S607 - Git is resolved on PATH
        cwd=repo,
        stdin=subprocess.DEVNULL,
        capture_output=True,
        check=False,
        timeout=30,
    )


def _finding_fingerprint(finding: UndeclaredStateMachine | TlaEscalationRequired) -> _FindingFingerprint:
    if finding.kind == "undeclared_state_machine":
        return finding.path, finding.kind, finding.smell_kind, finding.symbol
    # TLA+ escalations identify a machine or path and have no AST smell.
    return finding.path or "", finding.kind, "", finding.machine_id or ""


def _git_tree_entries(repo: Path, revision: str, paths: set[str]) -> dict[str, bytes]:
    if not paths:
        return {}
    tree = _git_bytes(
        repo, "--literal-pathspecs", "ls-tree", "-z", "--format=%(objecttype)%x09%(path)",
        "--end-of-options", revision, "--", *sorted(paths),
    )
    tree.check_returncode()
    entries = {}
    for entry in tree.stdout.split(b"\0"):
        object_type, _, raw_path = entry.partition(b"\t")
        path = os.fsdecode(raw_path)
        if path in paths:
            entries[path] = object_type
    return entries


def _materialize_blobs(repo: Path, revision: str, destination: Path, paths: set[str]) -> None:
    for path in sorted(paths):
        blob = _git_bytes(repo, "show", "--end-of-options", f"{revision}:{path}")
        blob.check_returncode()
        source = destination / path
        source.parent.mkdir(parents=True, exist_ok=True)
        source.write_bytes(blob.stdout)


def _baseline_registry_path(entries: dict[str, bytes]) -> Path | None:
    registries = [path for path in _STATE_MACHINE_REGISTRIES if path.as_posix() in entries]
    if len(registries) > 1:
        message = f"Both default state-machine registries exist at merge base ({registries[0]} and {registries[1]})"
        raise ValueError(message)
    if not registries:
        return None
    (registry,) = registries
    if entries[registry.as_posix()] != b"blob":
        message = f"Expected a state-machine registry blob at merge base ({registry})"
        raise ValueError(message)
    return registry


def _registry_affected_paths(repo: Path, merge_base: str, registry_path: Path) -> set[str]:
    """Find existing source paths whose registry declaration or exemption changed."""
    from workbay_protocol.state_machine_audit import StateMachineRegistry, _load_registry

    _, candidate, _ = _load_registry(repo, registry_path)
    baseline_path = _baseline_registry_path(_git_tree_entries(repo, merge_base, _STATE_MACHINE_REGISTRY_PATHS))
    baseline_machines: dict[str, StateMachine] = {}
    patterns: set[str] = set()
    if baseline_path is not None:
        blob = _git_bytes(repo, "show", "--end-of-options", f"{merge_base}:{baseline_path.as_posix()}")
        blob.check_returncode()
        baseline = StateMachineRegistry.model_validate_json(blob.stdout)
        baseline_machines = {machine.id: machine for machine in baseline.machines}
        patterns.update(set(baseline.exempt_paths).difference(candidate.exempt_paths))

    candidate_machines = {machine.id: machine for machine in candidate.machines}
    for machine_id in baseline_machines.keys() | candidate_machines.keys():
        before = baseline_machines.get(machine_id)
        after = candidate_machines.get(machine_id)
        if before == after:
            continue
        for machine in (before, after):
            if machine is not None:
                patterns.update(machine.authority_paths)

    return {
        path.relative_to(repo).as_posix()
        for pattern in patterns
        for path in repo.glob(pattern)
        if path.is_file() and path.resolve().is_relative_to(repo)
    }


def _baseline_fingerprints(
    repo: Path, merge_base: str, paths: set[str], report: StateMachineAuditReport
) -> Counter[_FindingFingerprint]:
    from workbay_protocol.state_machine_audit import _json_text, _load_registry, audit_changed_paths

    implicated = {finding.path for finding in (*report.undeclared_findings, *report.escalation_findings)}
    escalated_machines = {finding.machine_id for finding in report.escalation_findings if finding.path is None}
    for machine in report.covered_machines:
        if machine.machine_id in escalated_machines:
            implicated.update(machine.paths)

    implicated_paths = {path for path in paths if _json_text(path) in implicated}
    entries = _git_tree_entries(repo, merge_base, implicated_paths | _STATE_MACHINE_REGISTRY_PATHS)
    existing_registry = _baseline_registry_path(entries)
    blobs = {path for path, object_type in entries.items() if object_type == b"blob"}
    existing_paths = blobs & implicated_paths
    if not existing_paths:
        return Counter()

    baseline_registry_path = existing_registry or _STATE_MACHINE_REGISTRIES[0]
    with tempfile.TemporaryDirectory(prefix="workbay-state-machine-baseline-") as directory:
        baseline = Path(directory)
        _materialize_blobs(repo, merge_base, baseline, blobs)
        if existing_registry is None:
            registry_file = baseline / baseline_registry_path
            registry_file.parent.mkdir(parents=True, exist_ok=True)
            registry_file.write_text(
                '{"schema": "workbay/state-machine-registry@1", "machines": [], "exempt_paths": []}',
                encoding="utf-8",
            )
        _, registry, _ = _load_registry(baseline, baseline_registry_path)
        spec_paths = {machine.tla_spec for machine in registry.machines if machine.tla_spec is not None} - blobs
        specs = _git_tree_entries(repo, merge_base, spec_paths)
        spec_blobs = {path for path, object_type in specs.items() if object_type == b"blob"}
        _materialize_blobs(repo, merge_base, baseline, spec_blobs)
        baseline_report = audit_changed_paths(baseline, existing_paths, registry_path=baseline_registry_path)

    # Escalations can be reported independently of source analysis, including for incomplete paths.
    uncovered = {entry.path for entry in (*baseline_report.unsupported_paths, *baseline_report.failed_paths)}
    baseline_paths = {_json_text(path) for path in existing_paths} - uncovered
    baseline_machines = {
        machine.machine_id for machine in baseline_report.covered_machines if uncovered.isdisjoint(machine.paths)
    }
    fingerprints = Counter(
        _finding_fingerprint(finding) for finding in baseline_report.undeclared_findings if finding.path in baseline_paths
    )
    fingerprints.update(
        _finding_fingerprint(finding)
        for finding in baseline_report.escalation_findings
        if finding.path in baseline_paths or (finding.path is None and finding.machine_id in baseline_machines)
    )
    return fingerprints


def _state_machine_audit_error(detail: str) -> _StateMachineAuditProbe:
    return _StateMachineAuditProbe(
        {"status": "error", "preexisting_count": 0, "new_count": 1},
        reason="state_machine_audit_failed",
        warning=f"State-machine audit could not complete ({detail}). {_AUDIT_COMMANDS}",
    )


def _probe_state_machine_audit(repo: Path, base: str) -> _StateMachineAuditProbe | None:
    """Ratchet the changed-path audit against the branch's merge base."""
    repo = repo.resolve()
    registries = []
    for path in _STATE_MACHINE_REGISTRIES:
        try:
            (repo / path).lstat()
        except (FileNotFoundError, NotADirectoryError):
            continue
        except OSError as exc:
            return _state_machine_audit_error(str(exc))
        registries.append(path)
    if not registries:
        return None
    if len(registries) > 1:
        return _state_machine_audit_error(
            f"Both default state-machine registries exist at {registries[0]} and {registries[1]}"
        )
    (registry_path,) = registries

    try:
        from workbay.cli import _state_machine_git_paths
        from workbay_protocol.state_machine_audit import audit_changed_paths
    except ImportError as exc:
        return _StateMachineAuditProbe(
            {"status": "skipped"}, warning=f"State-machine audit unavailable ({exc}). {_AUDIT_COMMANDS}"
        )

    try:
        merge_base = resolver.merge_base(repo, base)
        if merge_base is None:
            merge_base = base
            diff = _git_bytes(
                repo, "diff", "--name-only", "--no-renames", "-z", "--end-of-options", f"{base}^{{commit}}", "HEAD", "--"
            )
            diff.check_returncode()
            paths = _state_machine_git_paths(repo, "HEAD")
            paths.update(os.fsdecode(path) for path in diff.stdout.split(b"\0") if path)
        else:
            paths = _state_machine_git_paths(repo, merge_base)
    except (OSError, ValueError, subprocess.SubprocessError) as exc:
        return _StateMachineAuditProbe(
            {"status": "skipped"}, warning=f"State-machine audit skipped for base {base!r}. {exc}. {_AUDIT_COMMANDS}"
        )

    try:
        audit_paths = paths
        if paths & _STATE_MACHINE_REGISTRY_PATHS:
            audit_paths = paths | _registry_affected_paths(repo, merge_base, registry_path)
        report = audit_changed_paths(repo, audit_paths, registry_path=registry_path)
        # Registry authority at the merge base also matters when the candidate audit is clean.
        baseline = _baseline_fingerprints(repo, merge_base, audit_paths, report)
    except (OSError, ValueError, subprocess.SubprocessError) as exc:
        return _state_machine_audit_error(str(exc))

    remaining = baseline.copy()
    new_blocking = []
    preexisting_count = 0
    for finding in report.findings:
        if finding.kind != "missing_tla_spec":
            fingerprint = _finding_fingerprint(finding)
            if remaining[fingerprint] > 0:
                remaining[fingerprint] -= 1
                preexisting_count += 1
                continue
        new_blocking.append(finding)

    # Composition failures are independent of the legacy finding baseline.
    # Older audit reports omit these optional collections.
    composition_error_count = len(getattr(report, "composition_errors", None) or ())
    uncomposed_coupling_count = len(getattr(report, "uncomposed_couplings", None) or ())
    composition_failed = bool(composition_error_count or uncomposed_coupling_count)
    has_blockers = bool(new_blocking) or composition_failed
    coverage_complete = (
        report.coverage_complete
        and report.status != "incomplete_coverage"
        and not report.unsupported_paths
        and not report.failed_paths
    )
    summary: dict[str, str | int | bool] = {
        "status": "fail" if has_blockers else "pass" if coverage_complete else "incomplete_coverage",
        "scanned_file_count": len(report.scanned_files),
        "undeclared_count": len(report.undeclared_findings),
        "escalation_count": len(report.escalation_findings),
        "finding_count": len(report.findings),
        "preexisting_count": preexisting_count,
        "new_count": len(new_blocking),
        "composition_error_count": composition_error_count,
        "uncomposed_coupling_count": uncomposed_coupling_count,
        "coverage_complete": coverage_complete,
        "eligible_count": len(report.eligible_paths),
        "analyzed_count": len(report.analyzed_paths),
        "unsupported_count": len(report.unsupported_paths),
        "failed_count": len(report.failed_paths),
        "exempt_count": len(report.exempt_paths),
        "declaration_only_count": len(report.declaration_only_paths),
        "deleted_count": len(report.deleted_paths),
    }
    coverage_warning = ""
    if not coverage_complete:
        coverage_warning = "State-machine audit coverage is incomplete. "
        gaps = report.unsupported_paths[:3] + report.failed_paths[:3]
        if gaps:
            examples = ", ".join(f"{gap.path} ({gap.reason})" for gap in gaps[:3])
            coverage_warning += f"{examples}. "
        if not has_blockers:
            return _StateMachineAuditProbe(
                summary,
                reason="state_machine_audit_incomplete_coverage",
                warning=f"{coverage_warning}{_AUDIT_COMMANDS}",
            )
    if not has_blockers:
        if preexisting_count:
            noun = "finding" if preexisting_count == 1 else "findings"
            return _StateMachineAuditProbe(
                summary,
                warning=f"State-machine audit passed with {preexisting_count} pre-existing legacy {noun} at the baseline. "
                f"{_AUDIT_COMMANDS}",
            )
        return _StateMachineAuditProbe(summary)

    reason = (
        "undeclared_state_machines"
        if any(finding.kind != "missing_tla_spec" for finding in new_blocking)
        else "state_machine_audit_failed"
    )
    warning = ""
    if new_blocking:
        locations = []
        for finding in new_blocking[:3]:
            if finding.kind == "undeclared_state_machine":
                locations.append(f"{finding.path}:{finding.line} ({finding.symbol})")
            elif finding.kind == "tla_escalation_required":
                locations.append(f"{finding.path or finding.machine_id} (TLA+ escalation required)")
            else:
                locations.append(f"{finding.path} ({finding.machine_id}, missing TLA+ spec)")
        count = f"{len(new_blocking)} {'finding' if len(new_blocking) == 1 else 'findings'}"
        warning = f"State-machine audit found {count}. {', '.join(locations)}. "
    if composition_failed:
        warning += (
            "State-machine composition audit failed "
            f"(composition errors={composition_error_count}, uncomposed couplings={uncomposed_coupling_count}). "
        )
    return _StateMachineAuditProbe(
        summary,
        reason=reason,
        warning=f"{warning}{coverage_warning}{_AUDIT_COMMANDS}",
    )


# --- Threat-model pre-flight (internal) --------------------------------------
#
# Canon v0.31.1 [SECD-03]/[OBS-09]: the audit code (``workbay_protocol/**`` and
# ``workbay/threat_model_audit.py``) is materialized from ``<integration_tip_sha>^{commit}`` and run by
# ``<resolved_python> -I -B -S``, so the candidate's own copy never judges itself. [SECD-05]: every
# probe fault refuses with ``threat_model_audit_failed``; the only skip is the
# fail-closed ``_tm_fast_path`` for ungoverned tips whose registry the candidate leaves untouched.

_THREAT_MODEL_REGISTRY = "config/threat-models/threat_model_registry.yaml"
_THREAT_MODEL_FALLBACK_REGISTRY = ".workbay/threat_model_registry.yaml"
_THREAT_MODEL_PROTOCOL = "packages/workbay-protocol/src/workbay_protocol"
_THREAT_MODEL_DRIVER = "packages/workbay/src/workbay/threat_model_audit.py"
_THREAT_MODEL_SOURCES = (f"{_THREAT_MODEL_PROTOCOL}/threat_model.py", _THREAT_MODEL_DRIVER)
_THREAT_MODEL_COMMANDS = "Run `workbay audit-threat-models scan --changed --base <base>` for details."
_TM_SCRUBBED_ENV = frozenset(
    {
        "GIT_DIR",
        "GIT_WORK_TREE",
        "GIT_INDEX_FILE",
        "GIT_OBJECT_DIRECTORY",
        "GIT_ALTERNATE_OBJECT_DIRECTORIES",
        "GIT_COMMON_DIR",
        "GIT_NAMESPACE",
        "GIT_REPLACE_REF_BASE",
    }
)
_THREAT_MODEL_AUDIT_TIMEOUT = 600
# Runs under ``-I -B -S``: no site.py, no ``.pth`` files, no PYTHON* variables, no cwd entry.
_THREAT_MODEL_TRAMPOLINE = r"""
import json, sys
from pathlib import Path
cfg = json.loads(sys.stdin.read())
if cfg["root"]:
    sys.path.insert(0, cfg["root"])
sys.path.extend(cfg["site_packages"])
def fault(kind, message):
    sys.stdout.write(json.dumps({"status": "fail", "error": {"kind": kind, "message": message[:2000]}}))
    raise SystemExit(3)
try:
    import workbay_protocol, workbay_protocol.threat_model
    from workbay import threat_model_audit as tma
except Exception as exc:
    fault("threat_model_audit_import_failed", type(exc).__name__ + ": " + str(exc))
allowed = [Path(p).resolve() for p in ([cfg["root"]] if cfg["root"] else cfg["site_packages"])]
for module in (workbay_protocol, workbay_protocol.threat_model, tma):
    origin = getattr(module, "__file__", None)
    if origin is None or not any(Path(origin).resolve().is_relative_to(a) for a in allowed):
        fault("threat_model_audit_import_escape", module.__name__ + " resolved to " + str(origin))
raise SystemExit(tma.main(cfg["argv"]))
"""


class _ThreatModelProbeError(RuntimeError):
    """A fail-closed threat-model probe fault."""


@dataclass(frozen=True)
class _ThreatModelAuditProbe:
    summary: dict[str, object]
    reason: str | None = None
    warning: str | None = None


def _tm_env(extra: dict[str, str] | None = None) -> dict[str, str]:
    env = {
        key: value for key, value in os.environ.items() if key not in _TM_SCRUBBED_ENV and not key.startswith("PYTHON")
    }
    env.update(GIT_NO_LAZY_FETCH="1", GIT_NO_REPLACE_OBJECTS="1", GIT_TERMINAL_PROMPT="0")
    env.update(extra or {})
    return env


def _tm_git(
    repo: Path, *args: str, extra_env: dict[str, str] | None = None, accept: frozenset[int] = frozenset({0})
) -> subprocess.CompletedProcess[bytes]:
    try:
        proc = subprocess.run(  # noqa: S603 - fixed Git argv, never a shell
            ["git", "--no-optional-locks", "-C", str(repo), *args],  # noqa: S607 - Git is resolved on PATH
            stdin=subprocess.DEVNULL,
            capture_output=True,
            check=False,
            timeout=60,
            env=_tm_env(extra_env),
        )
    except (OSError, subprocess.SubprocessError) as exc:
        msg = f"git {args[0]} failed: {exc}"
        raise _ThreatModelProbeError(msg) from exc
    if proc.returncode not in accept:
        detail = proc.stderr.decode("utf-8", "replace").strip()[-500:]
        msg = f"git {args[0]} exited {proc.returncode}: {detail}"
        raise _ThreatModelProbeError(msg)
    return proc


def _tm_entry(
    repo: Path, treeish: str, path: str, extra_env: dict[str, str] | None = None
) -> tuple[str, str, str] | None:
    raw = _tm_git(repo, "ls-tree", "-z", "--full-tree", "--end-of-options", treeish, "--", path, extra_env=extra_env)
    for record in raw.stdout.split(b"\0"):
        meta, _, name = record.partition(b"\t")
        if os.fsdecode(name) == path:
            mode, kind, oid = meta.decode("ascii").split(" ")
            return mode, kind, oid
    return None


def _tm_registry_present(repo: Path, treeish: str, extra_env: dict[str, str] | None = None) -> bool:
    """Whether ``treeish`` has a registry slot; a non-directory at a registry ancestor is a fault."""
    found = False
    for rel_path in (_THREAT_MODEL_REGISTRY, _THREAT_MODEL_FALLBACK_REGISTRY):
        parts = rel_path.split("/")
        for depth in range(1, len(parts)):
            prefix = "/".join(parts[:depth])
            ancestor = _tm_entry(repo, treeish, prefix, extra_env)
            if ancestor is None:
                break
            if ancestor[1] != "tree":
                msg = f"unsafe registry ancestor {prefix} ({ancestor[0]} {ancestor[1]})"
                raise _ThreatModelProbeError(msg)
        else:
            found = found or _tm_entry(repo, treeish, rel_path, extra_env) is not None
    return found


def _tm_regular_blob(entry: tuple[str, str, str] | None, path: str) -> str:
    if entry is None or entry[1] != "blob" or entry[0] not in {"100644", "100755"}:
        msg = f"unsafe audit source {path} at the integration tip"
        raise _ThreatModelProbeError(msg)
    return entry[2]


def _tm_write_private(root: Path, rel_path: str, data: bytes) -> None:
    parts = rel_path.split("/")
    if any(part in {"", ".", ".."} for part in parts):
        msg = f"unsafe audit source path {rel_path}"
        raise _ThreatModelProbeError(msg)
    target = root.joinpath(*parts)
    target.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    descriptor = os.open(target, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600)
    with os.fdopen(descriptor, "wb") as stream:
        stream.write(data)


def _tm_materialize(repo: Path, commit: str, root: Path) -> None:
    """Write ``workbay_protocol/**/*.py`` and ``workbay/threat_model_audit.py`` from ``commit`` only."""
    listing = _tm_git(
        repo, "ls-tree", "-r", "-z", "--full-tree", "--end-of-options", commit, "--", _THREAT_MODEL_PROTOCOL
    )
    for record in listing.stdout.split(b"\0"):
        if not record:
            continue
        meta, _, name = record.partition(b"\t")
        path = os.fsdecode(name)
        if not path.endswith(".py"):
            continue
        mode, kind, oid = meta.decode("ascii").split(" ")
        blob = _tm_git(repo, "cat-file", "blob", _tm_regular_blob((mode, kind, oid), path)).stdout
        _tm_write_private(root, "workbay_protocol/" + path.removeprefix(_THREAT_MODEL_PROTOCOL + "/"), blob)
    _tm_write_private(root, "workbay/__init__.py", b"")
    oid = _tm_regular_blob(_tm_entry(repo, commit, _THREAT_MODEL_DRIVER), _THREAT_MODEL_DRIVER)
    _tm_write_private(root, "workbay/threat_model_audit.py", _tm_git(repo, "cat-file", "blob", oid).stdout)


def _tm_audit_python(repo: Path) -> str:
    """``<git-common-dir>/../.venv/bin/python``, else the Studio wheel Python; no ambient fallback.

    Mirrors ``workbay.threat_model_audit.resolve_isolated_audit_python``. Canon v0.31.1 [SECD-05]
    Fail-safe defaults: the interpreter running close_check is never trusted as the auditor, so a
    repository with neither interpreter fails closed instead of auditing under ``sys.executable``.
    """
    common = _tm_git(repo, "rev-parse", "--path-format=absolute", "--git-common-dir").stdout.decode().strip()
    candidates = (
        Path(common).parent / ".venv" / "bin" / "python",
        Path.home() / ".local" / "share" / "uv" / "tools" / "workbay" / "bin" / "python",
    )
    for candidate in candidates:
        if candidate.is_file() and os.access(candidate, os.X_OK):
            # Keep the venv-relative path (no resolve) so site-packages is found beside it.
            return os.path.abspath(candidate)
    raise _ThreatModelProbeError("no audit interpreter among " + ", ".join(map(str, candidates)))


def _tm_site_packages(python: str) -> list[str]:
    probe = subprocess.run(  # noqa: S603 - resolved interpreter, fixed argv
        [python, "-I", "-B", "-S", "-c", "import sys; print('%d.%d' % sys.version_info[:2])"],
        stdin=subprocess.DEVNULL,
        capture_output=True,
        check=False,
        timeout=60,
        env=_tm_env(),
    )
    version = probe.stdout.decode("ascii", "replace").strip()
    if probe.returncode or not version:
        msg = f"audit interpreter {python} failed its version probe"
        raise _ThreatModelProbeError(msg)
    prefix = Path(python).parent.parent
    found: list[str] = []
    for lib in ("lib", "lib64"):
        candidate = prefix / lib / f"python{version}" / "site-packages"
        if candidate.is_dir() and all(os.path.realpath(candidate) != os.path.realpath(seen) for seen in found):
            found.append(str(candidate))
    if not found:
        msg = f"no site-packages beside audit interpreter {python}"
        raise _ThreatModelProbeError(msg)
    return found


def _run_base_protocol_audit(
    repo: Path, integration_tip_sha: str, candidate: str, *, subject_branch: str, base_sourced: bool
) -> dict[str, object]:
    """Run the integration tip's own audit code (or, when the tip does not track it, the installed
    non-editable wheel; ``-S`` keeps editable ``.pth`` checkouts unreachable) under ``-I -B -S``."""
    python = _tm_audit_python(repo)
    argv = [
        "--repo",
        str(repo),
        "--base-sha",
        integration_tip_sha,
        "--candidate",
        candidate,
        "--subject-branch",
        subject_branch,
        "--json",
    ]
    with tempfile.TemporaryDirectory(prefix="wb-tm-close-check-") as scratch:
        root = None
        if base_sourced:
            root = Path(scratch) / "src"
            root.mkdir(mode=0o700)
            _tm_materialize(repo, integration_tip_sha, root)
            argv.append("--no-isolated")
        config = {"root": str(root) if root else None, "site_packages": _tm_site_packages(python), "argv": argv}
        try:
            proc = subprocess.run(  # noqa: S603 - resolved interpreter, fixed argv, no shell
                [python, "-I", "-B", "-S", "-c", _THREAT_MODEL_TRAMPOLINE],
                input=json.dumps(config).encode(),
                capture_output=True,
                check=False,
                timeout=_THREAT_MODEL_AUDIT_TIMEOUT,
                cwd=scratch,
                env=_tm_env(),
            )
        except (OSError, subprocess.SubprocessError) as exc:
            msg = f"audit interpreter failed: {exc}"
            raise _ThreatModelProbeError(msg) from exc
    try:
        report = json.loads(proc.stdout.decode("utf-8").strip().splitlines()[-1])
    except (ValueError, IndexError, UnicodeDecodeError):
        report = None
    if not isinstance(report, dict):
        detail = proc.stderr.decode("utf-8", "replace").strip()[-500:]
        msg = f"audit produced no JSON report (exit {proc.returncode}): {detail}"
        raise _ThreatModelProbeError(msg)
    report["exit_code"] = proc.returncode
    return report


def _tm_merged_tree_has_registry(repo: Path, integration_tip_sha: str, candidate: str) -> bool:
    """Whether the merge of ``candidate`` into the tip carries a registry (objects stay in a scratch odb)."""
    objects = _tm_git(repo, "rev-parse", "--path-format=absolute", "--git-path", "objects").stdout.decode().strip()
    with tempfile.TemporaryDirectory(prefix="wb-tm-close-check-odb-") as scratch:
        env = {"GIT_OBJECT_DIRECTORY": scratch, "GIT_ALTERNATE_OBJECT_DIRECTORIES": objects}
        merged = _tm_git(
            repo, "merge-tree", "--write-tree", "--no-messages", integration_tip_sha, candidate,
            extra_env=env, accept=frozenset({0, 1}),
        )  # fmt: skip
        if merged.returncode:
            msg = f"{candidate[:12]} conflicts with {integration_tip_sha[:12]}"
            raise _ThreatModelProbeError(msg)
        tree = merged.stdout.decode("ascii").split("\n", 1)[0].strip()
        return _tm_registry_present(repo, tree, env)


_GOVERNANCE_SURFACE_ID = "threat_model_governance_v1"
_TM_REGISTRY_PATHS = (_THREAT_MODEL_REGISTRY, _THREAT_MODEL_FALLBACK_REGISTRY)
# Every proper ancestor directory of a registry path (``config``, ``config/threat-models``, ``.workbay``).
_TM_REGISTRY_ANCESTORS = tuple(
    sorted({path.rsplit("/", depth)[0] for path in _TM_REGISTRY_PATHS for depth in range(1, path.count("/") + 1)})
)
_TM_MAX_REGISTRY_BYTES = 1_048_576


def _tm_fast_path_registry_oids(repo: Path, treeish: str) -> list[str] | None:
    """Regular-file registry blob oids in ``treeish``; ``None`` when any registry slot is unsafe."""
    oids: list[str] = []
    for rel_path in _TM_REGISTRY_PATHS:
        parts = rel_path.split("/")
        for depth in range(1, len(parts) + 1):
            entry = _tm_entry(repo, treeish, "/".join(parts[:depth]))
            if entry is None:
                break
            if depth < len(parts):
                if entry[1] != "tree":
                    return None
            elif entry[1] != "blob" or entry[0] not in {"100644", "100755"}:
                return None
            else:
                oids.append(entry[2])
    return oids


def _tm_unique_keys(pairs: list[tuple[str, object]]) -> dict[str, object]:
    """Reject duplicate JSON keys like the protocol parser, so a shadowed ``surfaces`` fails closed."""
    keys = [key for key, _ in pairs]
    if len(set(keys)) != len(keys):
        msg = "duplicate key in threat-model registry"
        raise ValueError(msg)
    return dict(pairs)


def _tm_declares_governance(repo: Path, oid: str) -> bool | None:
    """Whether the registry blob declares the governance surface; ``None`` when it is unreadable."""
    size = _tm_git(repo, "cat-file", "-s", oid).stdout.decode("ascii").strip()
    if not size.isdigit() or int(size) > _TM_MAX_REGISTRY_BYTES:
        return None
    try:
        raw = _tm_git(repo, "cat-file", "blob", oid).stdout.decode("utf-8")
        payload = json.loads(raw, object_pairs_hook=_tm_unique_keys)
    except (ValueError, RecursionError):
        return None
    surfaces = payload.get("surfaces") if isinstance(payload, dict) else None
    if not isinstance(surfaces, list) or not all(isinstance(surface, dict) for surface in surfaces):
        return None
    ids = [surface.get("id") for surface in surfaces]
    if not all(isinstance(surface_id, str) for surface_id in ids):
        return None
    return _GOVERNANCE_SURFACE_ID in ids


def _tm_fast_path(repo: Path, integration_tip_sha: str, candidate: str) -> bool:
    """Whether ``candidate`` needs no threat-model audit against ``integration_tip_sha``.

    Canon v0.31.1 [SECD-08]: routine local tooling edits skip the ``-I -B -S`` audit when nothing it
    guards can change: the tip carries a well-formed registry that does not opt in to
    ``threat_model_governance_v1``, the candidate diff leaves both registry paths and their ancestor
    directories untouched (no ancestor swapped for a symlink), and nothing is deleted or renamed
    (``--no-renames`` reports a rename as a delete), since a removed path can leave a surface's
    ``authority_paths`` pattern unmatched. [SECD-05] Fail-safe defaults: every probe fault, unsafe
    entry, or unreadable registry returns ``False`` and the full audit runs.
    """
    try:
        oids = _tm_fast_path_registry_oids(repo, integration_tip_sha)
        if not oids:
            return False
        diff_args = ("diff", "--no-renames", "--no-ext-diff", "--no-textconv", "--name-only", "-z")
        revisions = ("--end-of-options", integration_tip_sha, candidate, "--")
        if _tm_git(repo, *diff_args, "--diff-filter=D", *revisions).stdout:
            return False
        for raw_path in _tm_git(repo, *diff_args, *revisions).stdout.split(b"\0"):
            path = os.fsdecode(raw_path)
            if path in _TM_REGISTRY_ANCESTORS:
                return False
            if any(path == registry or path.startswith(registry + "/") for registry in _TM_REGISTRY_PATHS):
                return False
        for ancestor in _TM_REGISTRY_ANCESTORS:
            entry = _tm_entry(repo, candidate, ancestor)
            if entry is not None and entry[1] != "tree":
                return False
        return all(_tm_declares_governance(repo, oid) is False for oid in oids)
    except (_ThreatModelProbeError, OSError, ValueError, subprocess.SubprocessError):
        return False


def _tm_integration_report(repo: Path, base: str) -> tuple[str, dict[str, object]] | _ThreatModelAuditProbe | None:
    """Resolve the integration tip and run its audit; ``None``/a probe short-circuit the report."""
    tip = _tm_git(
        repo, "rev-parse", "--verify", "--quiet", "--end-of-options", f"{base}^{{commit}}", accept=frozenset({0, 1})
    )
    candidate = _tm_git(repo, "rev-parse", "--verify", "--end-of-options", "HEAD^{commit}").stdout.decode().strip()
    if tip.returncode:
        # No integration tip to protect locally; a candidate that ships a registry still refuses.
        if _tm_registry_present(repo, candidate):
            msg = f"integration tip {base!r} does not resolve to a commit"
            raise _ThreatModelProbeError(msg)
        return None
    integration_tip_sha = tip.stdout.decode().strip()
    if _tm_fast_path(repo, integration_tip_sha, candidate):
        return None
    present = _tm_registry_present(repo, integration_tip_sha)
    sourced = all(_tm_entry(repo, integration_tip_sha, path) is not None for path in _THREAT_MODEL_SOURCES)
    if not present and not sourced:
        if not _tm_merged_tree_has_registry(repo, integration_tip_sha, candidate):
            return None
        return _ThreatModelAuditProbe(
            {"status": "bootstrap", "mode": "bootstrap", "integration_tip_sha": integration_tip_sha},
            warning=f"Threat-model registry adoption (bootstrap) against {base}. {_THREAT_MODEL_COMMANDS}",
        )
    subject_branch = resolver.current_branch(repo) or "HEAD"
    report = _run_base_protocol_audit(
        repo, integration_tip_sha, candidate, subject_branch=subject_branch, base_sourced=sourced
    )
    return integration_tip_sha, report


def _probe_threat_model_audit(repo: Path, base: str) -> _ThreatModelAuditProbe | None:
    """Audit ``HEAD`` merged into ``<base>^{commit}`` with the base's own threat-model audit code.

    ``None`` (clean no-op) when neither the integration tip nor the merge result has a registry, or
    when ``_tm_fast_path`` proves the audit has nothing to judge. ``"bootstrap"`` only when the tip
    has no registry (and no audit code) while the merge adds one; any other registry present at the
    tip is enforced.
    """
    try:
        outcome = _tm_integration_report(repo.resolve(), base)
    except (_ThreatModelProbeError, OSError, ValueError, subprocess.SubprocessError) as exc:
        return _ThreatModelAuditProbe(
            {"status": "error", "error": str(exc)[:500]},
            reason="threat_model_audit_failed",
            warning=f"Threat-model audit could not complete ({exc}). {_THREAT_MODEL_COMMANDS}",
        )
    if not isinstance(outcome, tuple):
        return outcome
    integration_tip_sha, report = outcome
    # ``outcome`` mirrors the driver's closed ``AuditOutcome`` (pass | fail | bootstrap).
    outcome = report.get("status")
    raw_findings = report.get("findings")
    findings = [item for item in raw_findings if isinstance(item, dict)] if isinstance(raw_findings, list) else []
    kinds = sorted({str(item.get("kind")) for item in findings})
    summary: dict[str, object] = {
        "status": outcome if isinstance(outcome, str) else "error",
        "mode": report.get("mode"),
        "integration_tip_sha": integration_tip_sha,
        "finding_count": len(findings),
        "finding_kinds": kinds,
        "approval_status": report.get("approval_status"),
    }
    error = report.get("error")
    if error is not None or report["exit_code"] or outcome not in {"pass", "bootstrap"}:
        if error is None and outcome == "fail":
            return _ThreatModelAuditProbe(
                summary,
                reason="threat_model_weakening_blocked",
                warning=f"Threat-model audit refused the merge into {base}: {', '.join(kinds) or 'unknown'}. "
                f"{_THREAT_MODEL_COMMANDS}",
            )
        summary["status"] = "error"
        summary["error"] = error
        return _ThreatModelAuditProbe(
            summary,
            reason="threat_model_audit_failed",
            warning=f"Threat-model audit failed ({error or outcome}). {_THREAT_MODEL_COMMANDS}",
        )
    if report.get("base_registry_sha256") is None and report.get("candidate_registry_sha256") is None:
        return None
    return _ThreatModelAuditProbe(summary)


def run(argv: list[str]) -> int:
    parser = argparse.ArgumentParser(prog="lifecycle close-check", add_help=True)
    parser.add_argument("--json", dest="emit_json", action="store_true", default=False)
    parser.add_argument("--base", dest="base", default="main")
    parser.add_argument(
        "--task-ref",
        dest="explicit_task_ref",
        default=None,
        help="Explicit task ref when branch-derived identity is ambiguous.",
    )
    parser.add_argument(
        "--allow-no-active-task",
        dest="allow_no_active_task",
        action="store_true",
        default=False,
        help="On protected bases only, do not block when no active row exists.",
    )
    args = parser.parse_args(argv)

    repo = resolver.repo_root() or Path.cwd()
    branch = resolver.current_branch(repo) or ""
    head = resolver.head_sha(repo) or ""
    known_task_refs = _common._live_task_refs(repo)
    derived_task_ref = args.explicit_task_ref or resolver.derive_task_ref(branch, known_task_refs=known_task_refs)

    reasons = review_ready.evaluate(repo, args.base)
    reasons, findings_open, handoff_projection = review_ready.augment_with_handoff_state(
        repo, derived_task_ref, head, reasons, lane_scope=review_ready._lane_scope(repo, args.base)
    )
    warnings = review_ready._orphan_planning_warnings(repo)

    if branch not in review_ready.PROTECTED_BASES:
        missing_row = False
        if derived_task_ref:
            local_row = _common.local_live_handoff_row_exists(repo, derived_task_ref)
            if local_row is False:
                missing_row = True
            elif local_row is None:
                identity, identity_ok = review_ready._query_active_task_identity(repo, derived_task_ref)
                if identity_ok and identity is None:
                    missing_row = True
        else:
            missing_row = True
        if missing_row:
            if "no_active_task_row" not in reasons:
                reasons.append("no_active_task_row")
            warnings.append(
                "no_active_task_row: no resolvable active handoff row on a "
                "feature branch — run `make task-start` or pass explicit --task-ref"
            )

    if args.explicit_task_ref is None and review_ready.probe_ambiguous_task_ref(
        repo, branch, derived_task_ref, known_task_refs
    ):
        reasons.append("ambiguous_task_ref")
        warnings.append(
            "ambiguous_task_ref: pass explicit --task-ref (or TASK= on "
            "make targets that accept it) so handoff gates are evaluated"
        )

    if branch not in review_ready.PROTECTED_BASES and derived_task_ref is None and "on_protected_base" not in reasons:
        reasons.append("no_active_task")

    # Mergeability is close-only. Skip the check when review-ready
    # already rejected for being on a protected base — we cannot merge
    # main into itself, and the protected-base reason supersedes any
    # mergeability nuance.
    if "on_protected_base" in reasons:
        mergeable = True
    else:
        mergeable = _is_mergeable(repo, args.base)
        if not mergeable:
            reasons.append("unmergeable")

    # internal: close-only dirty-main probe.
    dirty_main_paths = _probe_dirty_main_protected_paths(repo)
    if dirty_main_paths:
        reasons.append("dirty_main_protected_paths")

    # internal: close-only checklist guardrail. Blocks merge
    # while the active task's plan still has `- [ ]` items whose
    # recorded handoff evidence would flip them. ``None`` means the
    # plan lookup failed (no task_ref, no stored plan, parse error,
    # etc.) — that is logged via the existing warnings surface and
    # never blocks the gate.
    pending_count, plan_path = review_ready._probe_checklist_sync_pending(repo, derived_task_ref)
    if pending_count is not None and pending_count > 0:
        reasons.append("checklist_sync_pending")
        warnings.append(
            f"checklist_sync_pending: {pending_count} evidence-backed unchecked "
            f"items in {plan_path} — run `make sync-task-plan-checklist "
            f"TASK={derived_task_ref or '<task-ref>'} APPLY=1`"
        )

    extras: dict[str, object] = {"mergeable": mergeable}
    audit = _probe_state_machine_audit(repo, args.base)
    if audit is not None:
        extras["state_machine_audit"] = audit.summary
        if audit.reason is not None:
            reasons.append(audit.reason)
        if audit.warning is not None:
            warnings.append(audit.warning)
    threat_model = _probe_threat_model_audit(repo, args.base)
    if threat_model is not None:
        extras["threat_model_audit"] = threat_model.summary
        if threat_model.reason is not None:
            reasons.append(threat_model.reason)
        if threat_model.warning is not None:
            warnings.append(threat_model.warning)

    review_ready._emit(
        command="close-check",
        repo=repo,
        branch=branch,
        head=head,
        derived_task_ref=derived_task_ref,
        reasons=reasons,
        findings_open=findings_open,
        handoff_projection=handoff_projection,
        warnings=warnings,
        extras=extras,
        emit_json=args.emit_json,
    )
    if "ambiguous_task_ref" in reasons:
        return 2
    return 0
