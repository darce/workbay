"""``close-check`` subcommand (internal).

The local merge gate. Runs every ``review-ready`` check and adds the
close-only ones that prove a branch is safe to land — sub-implementation note.2
covers the mergeability check (``git merge-tree`` against the merge
base). Later sub-slices add the unresolved-blocker and
required-close-decision checks plus the ``handoff-close-check`` alias.
"""

from __future__ import annotations

import argparse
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
        StateMachineAuditReport,
        TlaEscalationRequired,
        UndeclaredStateMachine,
    )

_STATE_MACHINE_REGISTRY = Path("config/state-machines/state_machine_registry.yaml")
_AUDIT_COMMANDS = "Run `make audit-state-machines` or `workbay audit-state-machines --changed` for details."
_FindingFingerprint = tuple[str, str, str, str]


@dataclass(frozen=True)
class _StateMachineAuditProbe:
    summary: dict[str, str | int]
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


def _git_blob_paths(repo: Path, revision: str, paths: set[str]) -> set[str]:
    if not paths:
        return set()
    tree = _git_bytes(
        repo, "--literal-pathspecs", "ls-tree", "-z", "--format=%(objecttype)%x09%(path)",
        "--end-of-options", revision, "--", *sorted(paths),
    )
    tree.check_returncode()
    return {
        os.fsdecode(entry.removeprefix(b"blob\t")) for entry in tree.stdout.split(b"\0") if entry.startswith(b"blob\t")
    } & paths


def _materialize_blobs(repo: Path, revision: str, destination: Path, paths: set[str]) -> None:
    for path in sorted(paths):
        blob = _git_bytes(repo, "show", "--end-of-options", f"{revision}:{path}")
        blob.check_returncode()
        source = destination / path
        source.parent.mkdir(parents=True, exist_ok=True)
        source.write_bytes(blob.stdout)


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
    if not implicated_paths:
        return Counter()
    registry_path = _STATE_MACHINE_REGISTRY.as_posix()
    blobs = _git_blob_paths(repo, merge_base, implicated_paths | {registry_path})
    existing_paths = blobs & implicated_paths
    if not existing_paths:
        return Counter()

    with tempfile.TemporaryDirectory(prefix="workbay-state-machine-baseline-") as directory:
        baseline = Path(directory)
        _materialize_blobs(repo, merge_base, baseline, blobs)
        if registry_path not in blobs:
            registry_file = baseline / _STATE_MACHINE_REGISTRY
            registry_file.parent.mkdir(parents=True, exist_ok=True)
            registry_file.write_text(
                '{"schema": "workbay/state-machine-registry@1", "machines": [], "exempt_paths": []}',
                encoding="utf-8",
            )
        _, registry = _load_registry(baseline, _STATE_MACHINE_REGISTRY)
        spec_paths = {machine.tla_spec for machine in registry.machines if machine.tla_spec is not None} - blobs
        _materialize_blobs(repo, merge_base, baseline, _git_blob_paths(repo, merge_base, spec_paths))
        baseline_report = audit_changed_paths(baseline, existing_paths, registry_path=_STATE_MACHINE_REGISTRY)

    # Escalation counts can name missing paths. Require an authority at the merge base.
    baseline_paths = {_json_text(path) for path in existing_paths}
    baseline_machines = {machine.machine_id for machine in baseline_report.covered_machines}
    fingerprints = Counter(_finding_fingerprint(finding) for finding in baseline_report.undeclared_findings)
    fingerprints.update(
        _finding_fingerprint(finding)
        for finding in baseline_report.escalation_findings
        if finding.path in baseline_paths or (finding.path is None and finding.machine_id in baseline_machines)
    )
    return fingerprints


def _probe_state_machine_audit(repo: Path, base: str) -> _StateMachineAuditProbe | None:
    """Ratchet the changed-path audit against the branch's merge base."""
    repo = repo.resolve()
    if not (repo / _STATE_MACHINE_REGISTRY).exists():
        return None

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
        report = audit_changed_paths(repo, paths, registry_path=_STATE_MACHINE_REGISTRY)
        baseline = (
            _baseline_fingerprints(repo, merge_base, paths, report)
            if report.undeclared_findings or report.escalation_findings
            else Counter()
        )
    except (OSError, ValueError, subprocess.SubprocessError) as exc:
        return _StateMachineAuditProbe(
            {"status": "error", "preexisting_count": 0, "new_count": 1},
            reason="state_machine_audit_failed",
            warning=f"State-machine audit could not complete ({exc}). {_AUDIT_COMMANDS}",
        )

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

    summary = {
        "status": "fail" if new_blocking else "pass",
        "scanned_file_count": len(report.scanned_files),
        "undeclared_count": len(report.undeclared_findings),
        "escalation_count": len(report.escalation_findings),
        "finding_count": len(report.findings),
        "preexisting_count": preexisting_count,
        "new_count": len(new_blocking),
    }
    if not new_blocking:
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
    locations = []
    for finding in new_blocking[:3]:
        if finding.kind == "undeclared_state_machine":
            locations.append(f"{finding.path}:{finding.line} ({finding.symbol})")
        elif finding.kind == "tla_escalation_required":
            locations.append(f"{finding.path or finding.machine_id} (TLA+ escalation required)")
        else:
            locations.append(f"{finding.path} ({finding.machine_id}, missing TLA+ spec)")
    count = f"{len(new_blocking)} {'finding' if len(new_blocking) == 1 else 'findings'}"
    return _StateMachineAuditProbe(
        summary, reason=reason, warning=f"State-machine audit found {count}. {', '.join(locations)}. {_AUDIT_COMMANDS}"
    )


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
