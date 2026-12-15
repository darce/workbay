#!/usr/bin/env python3
"""Classify a branch diff into a gate tier and build the scoped gate brief.

Modes (exactly one):

``--classify-only``
    Print the ``GateTierDecision`` for ``<base-ref>...<branch>``.
``--build-brief``
    Also render the scoped reviewer brief (lockfile/generated hunks redacted to
    a SHA-256 summary) with Canon rules, prior art, earlier fix paths and
    codemap context, and write it to ``--out`` (stdout when omitted).

This driver is read-only and local: it runs ``git diff`` and, with
``--run-state-machine-audit``, the in-process state-machine audit. It never
opens SSH or calls a model; dispatching the routed reviewer is the caller's job.

Without an audit (``--state-machine-audit-json`` or ``--run-state-machine-audit``)
the router fails closed to Tier 2.

Tier 0 needs typed ``git diff --raw -z`` evidence, not just path names: every
entry must be a regular non-executable ``100644`` text blob added, modified or
deleted without a mode change. Symlinks, gitlinks, typechanges, mode flips and
binary entries are Tier 2 (``non_regular_entry``); unreadable raw evidence is
Tier 2 (``diff_raw_unreadable``).

``--base-ref`` and ``--branch`` are resolved once to commit SHAs and every git
read uses those SHAs. ``--run-state-machine-audit`` scans the working tree, so
it only runs when ``HEAD`` is the ``--branch`` commit, tracked files are
clean, and no index entry is skip-worktree or assume-unchanged; otherwise the audit is reported as ``audit_tree_mismatch`` and treated
as missing, which keeps the decision at Tier 2.

Exit codes: 0 decision produced; 2 usage, git, or input error (including a
refused downgrade, ``cannot_downgrade_gate_tier``).
"""

from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
from collections.abc import Sequence
from pathlib import Path
from typing import Any

try:
    from workbay_orchestrator_mcp.orchestration import tiered_gate_router as tgr
except ImportError:  # Permit direct use from an uninstalled source checkout.
    _repo = Path(__file__).resolve().parents[1]
    sys.path.insert(0, str(_repo / "packages/mcp-workbay-orchestrator/src"))
    sys.path.insert(0, str(_repo / "packages/workbay-protocol/src"))
    from workbay_orchestrator_mcp.orchestration import tiered_gate_router as tgr

EXIT_OK = 0
EXIT_USAGE = 2
_GIT_TIMEOUT_SECONDS = 60


class GateCliError(Exception):
    def __init__(self, code: str, detail: str = "") -> None:
        super().__init__(code)
        self.code = code
        self.detail = detail


def _git(repo: Path, *args: str) -> bytes:
    env = {**os.environ, "GIT_OPTIONAL_LOCKS": "0", "GIT_TERMINAL_PROMPT": "0"}
    try:
        result = subprocess.run(  # noqa: S603 - fixed git argv, no shell
            ["git", "-C", str(repo), "-c", "core.quotepath=false", *args],  # noqa: S607
            capture_output=True,
            check=False,
            timeout=_GIT_TIMEOUT_SECONDS,
            env=env,
        )
    except (OSError, subprocess.SubprocessError) as exc:
        raise GateCliError("git_unavailable", str(exc)) from exc
    if result.returncode != 0:
        raise GateCliError("git_failed", f"git {' '.join(args)}: {result.stderr.decode(errors='replace').strip()}")
    return result.stdout


def _repo_root(raw: str) -> Path:
    top = _git(Path(raw), "rev-parse", "--show-toplevel").decode().strip()
    return Path(top)


def resolve_commit(repo: Path, ref: str) -> str:
    """Exact commit SHA for ``ref``; a ref that does not name a commit is an error."""
    try:
        out = _git(repo, "rev-parse", "--verify", "--quiet", "--end-of-options", f"{ref}^{{commit}}")
    except GateCliError as exc:
        raise GateCliError("unknown_ref", f"{ref!r} does not resolve to a commit") from exc
    sha = out.decode().strip()
    if not sha:
        raise GateCliError("unknown_ref", f"{ref!r} does not resolve to a commit")
    return sha


def hidden_index_entries(repo: Path) -> list[str]:
    """Tracked paths whose edits ``git status`` cannot see.

    ``git ls-files -v`` tags skip-worktree entries ``S`` (``s`` when also
    assume-unchanged) and assume-unchanged entries with a lower-case tag. A
    working-tree edit to such a path is invisible to ``git status``, so the
    tree cannot be shown to equal the branch commit.
    """
    hidden = []
    for record in _git(repo, "ls-files", "-v", "-z").split(b"\0"):
        if not record:
            continue
        entry = record.decode("utf-8", "surrogateescape")
        tag, _, path = entry.partition(" ")
        if tag == "S" or tag.islower():
            hidden.append(f"{tag} {path}")
    return hidden


def audit_tree_mismatch(repo: Path, branch_sha: str) -> dict[str, Any] | None:
    """Why the working tree is not exactly ``branch_sha`` (``None`` when it is)."""
    head = _git(repo, "rev-parse", "--verify", "--quiet", "HEAD^{commit}").decode().strip()
    dirty = [
        line
        for line in _git(repo, "status", "--porcelain", "--untracked-files=no").decode("utf-8", "surrogateescape")
        .splitlines()
        if line.strip()
    ]
    hidden = hidden_index_entries(repo)
    if head == branch_sha and not dirty and not hidden:
        return None
    problems = []
    if head != branch_sha:
        problems.append("head_is_not_branch")
    if dirty:
        problems.append("tracked_changes_present")
    if hidden:
        problems.append("hidden_index_flags_present")
    return {
        "error": "audit_tree_mismatch",
        "detail": ",".join(problems),
        "head": head,
        "branch_sha": branch_sha,
        "dirty": dirty[:50],
        "hidden_index_entries": hidden[:50],
    }


def changed_files_with_counts(
    repo: Path, base_ref: str, branch: str
) -> tuple[list[str], int | None, int | None, list[str]]:
    """Files in ``base...branch``, summed line counts (``None`` when any file is binary), and binary files."""
    raw = _git(repo, "diff", "--numstat", "-z", "--no-renames", "--no-ext-diff", "--no-textconv",
               f"{base_ref}...{branch}", "--")
    files: list[str] = []
    binary: list[str] = []
    added: int | None = 0
    deleted: int | None = 0
    for record in raw.split(b"\0"):
        if not record.strip():
            continue
        parts = record.decode("utf-8", "surrogateescape").split("\t", 2)
        if len(parts) != 3:
            raise GateCliError("git_numstat_unparseable", repr(record[:200]))
        plus, minus, path = parts
        files.append(path)
        if plus.isdigit() and minus.isdigit():
            added = None if added is None else added + int(plus)
            deleted = None if deleted is None else deleted + int(minus)
        else:  # Binary file: its size is unknown, so the line delta is unknown.
            added = deleted = None
            binary.append(path)
    return files, added, deleted, binary


def typed_diff_evidence(
    repo: Path, base_ref: str, branch: str, files: Sequence[str], binary: Sequence[str]
) -> tuple[tgr.RawDiffEvidence, str | None]:
    """Typed ``git diff --raw -z`` mode/type evidence for ``base...branch`` plus an error detail.

    Fails closed: a git failure, a parse error, or a raw path set that differs
    from the ``--numstat`` path set yields ``error='diff_raw_unreadable'``,
    which is never Tier-0 evidence and is a Tier-2 reason.
    """
    try:
        raw = _git(repo, *tgr.GIT_RAW_DIFF_ARGS, f"{base_ref}...{branch}", "--")
    except GateCliError as exc:
        return tgr.RawDiffEvidence((), (), "diff_raw_unreadable"), f"{exc.code}: {exc.detail}"
    evidence = tgr.parse_git_raw_diff_z(raw, binary_paths=binary)
    if evidence.error is not None:
        return tgr.RawDiffEvidence((), (), "diff_raw_unreadable"), evidence.error
    if sorted(evidence.paths) != sorted(files):
        return tgr.RawDiffEvidence((), (), "diff_raw_unreadable"), "diff_raw_numstat_path_mismatch"
    return evidence, None


def branch_diff(repo: Path, base_ref: str, branch: str) -> str:
    raw = _git(repo, "diff", "--no-renames", "--no-color", "--no-ext-diff", "--no-textconv",
               f"{base_ref}...{branch}", "--")
    return raw.decode("utf-8", "surrogateescape")


def _read_json_or_lines(path: str | None) -> Any:
    if path is None:
        return None
    try:
        text = Path(path).read_text(encoding="utf-8")
    except OSError as exc:
        raise GateCliError("input_unreadable", f"{path}: {exc}") from exc
    try:
        return json.loads(text)
    except json.JSONDecodeError:
        return [line.strip() for line in text.splitlines() if line.strip()]


def _read_text_or_json(path: str | None) -> Any:
    if path is None:
        return None
    try:
        text = Path(path).read_text(encoding="utf-8")
    except OSError as exc:
        raise GateCliError("input_unreadable", f"{path}: {exc}") from exc
    try:
        return json.loads(text)
    except json.JSONDecodeError:
        return text


def _as_list(value: Any) -> list[Any]:
    if value is None:
        return []
    if isinstance(value, list):
        return value
    if isinstance(value, dict):
        for key in ("items", "results", "paths", "passes", "rules"):
            if isinstance(value.get(key), list):
                return value[key]
    return [value]


def load_audit(
    args: argparse.Namespace, repo: Path, files: Sequence[str], branch_sha: str
) -> tuple[bool | None, Any]:
    """Return (clean, raw report). An unreadable or unrecognised report is ``None`` (fail closed).

    The in-process audit reads the working tree, so it refuses to run unless the
    working tree is exactly ``branch_sha``.
    """
    if args.state_machine_audit_json:
        try:
            report = json.loads(Path(args.state_machine_audit_json).read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError) as exc:
            return None, {"error": "state_machine_audit_unreadable", "detail": str(exc)}
        return tgr.state_machine_audit_is_clean(report, changed_paths=files), report
    if args.run_state_machine_audit:
        mismatch = audit_tree_mismatch(repo, branch_sha)
        if mismatch is not None:
            return None, mismatch
        try:
            from workbay_protocol.state_machine_audit import audit_changed_paths

            report = audit_changed_paths(repo, files).model_dump(mode="json")
        except Exception as exc:  # noqa: BLE001 - any audit failure fails closed
            return None, {"error": "state_machine_audit_failed", "detail": f"{type(exc).__name__}: {exc}"}
        return tgr.state_machine_audit_is_clean(report, changed_paths=files), report
    return None, None


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="run_tiered_gate.py", description=__doc__.split("\n\n")[0],
                                     allow_abbrev=False)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--classify-only", action="store_true", help="Print the gate tier decision only.")
    mode.add_argument("--build-brief", action="store_true", help="Classify and render the scoped gate brief.")
    parser.add_argument("--repo", default=".", help="Repository checkout (default: current directory).")
    parser.add_argument("--branch", default="HEAD", help="Branch or commit under review (default: HEAD).")
    parser.add_argument("--base-ref", default="main", help="Integration base ref (default: main).")
    audit = parser.add_mutually_exclusive_group()
    audit.add_argument("--state-machine-audit-json", help="`workbay audit-state-machines --json` output file.")
    audit.add_argument("--run-state-machine-audit", action="store_true",
                       help="Run the state-machine audit in-process over the changed files.")
    parser.add_argument("--force-tier", choices=("0", "1", "2"), help="Escalate (or, with a reason, lower) the tier.")
    parser.add_argument("--allow-downgrade-reason", help="Audit reason required to force a lower tier.")
    parser.add_argument("--out", help="Brief output path for --build-brief (default: stdout).")
    parser.add_argument("--canon-rules-file", help="JSON list of rules, or {manifest, rules}.")
    parser.add_argument("--prior-art-file", help="JSON list or newline-separated semantic prior art.")
    parser.add_argument("--previous-passes-file", help="JSON list or newline-separated earlier fix paths.")
    parser.add_argument("--codemap-file", help="Codemap neighbourhood context (JSON or text).")
    parser.add_argument("--json", action="store_true", help="Emit machine-readable JSON.")
    return parser


def _emit_error(as_json: bool, code: str, detail: str) -> int:
    if as_json:
        print(json.dumps({"ok": False, "error": code, "detail": detail}, sort_keys=True))
    else:
        print(f"run_tiered_gate: {code}" + (f": {detail}" if detail else ""), file=sys.stderr)
    return EXIT_USAGE


def run(args: argparse.Namespace) -> int:
    repo = _repo_root(args.repo)
    base_sha = resolve_commit(repo, args.base_ref)
    branch_sha = resolve_commit(repo, args.branch)
    files, added, deleted, binary = changed_files_with_counts(repo, base_sha, branch_sha)
    typed, typed_error = typed_diff_evidence(repo, base_sha, branch_sha, files, binary)
    clean, audit_report = load_audit(args, repo, files, branch_sha)
    audit_error = audit_report.get("error") if isinstance(audit_report, dict) else None
    decision = tgr.classify_gate_tier(
        files,
        added_lines=added,
        deleted_lines=deleted,
        repo_root=repo,
        state_machine_audit_clean=clean,
        force_tier=int(args.force_tier) if args.force_tier is not None else None,
        allow_downgrade_reason=args.allow_downgrade_reason,
        typed_doc_only=typed.typed_doc_only,
        non_regular_paths=typed.non_regular_paths,
        diff_evidence_error=typed.error,
    )
    payload: dict[str, Any] = {
        "ok": True,
        "branch": args.branch,
        "base_ref": args.base_ref,
        "branch_sha": branch_sha,
        "base_sha": base_sha,
        "decision": decision.to_dict(),
        "typed_diff": {
            "typed_doc_only": typed.typed_doc_only,
            "non_regular_paths": list(typed.non_regular_paths),
            "error": typed.error,
            "error_detail": typed_error,
        },
    }
    if isinstance(audit_error, str):
        payload["state_machine_audit_error"] = audit_error
        payload["state_machine_audit_error_detail"] = audit_report
    if args.build_brief:
        canon = _read_text_or_json(args.canon_rules_file)
        brief = tgr.build_scoped_gate_brief(
            decision,
            branch_diff(repo, base_sha, branch_sha),
            state_machine_audit=audit_report,
            canon_rules=_as_list(canon),
            canon_manifest=canon.get("manifest") if isinstance(canon, dict) else None,
            prior_art=_as_list(_read_json_or_lines(args.prior_art_file)),
            previous_fix_paths=_as_list(_read_json_or_lines(args.previous_passes_file)),
            codemap_context=_read_text_or_json(args.codemap_file),
            branch=f"{args.branch} ({branch_sha})",
            base_ref=f"{args.base_ref} ({base_sha})",
        )
        payload["redacted"] = [item.to_dict() for item in brief.redacted]
        payload["rejected_canon_rules"] = list(brief.rejected_canon_rules)
        if args.out:
            Path(args.out).write_text(brief.markdown, encoding="utf-8")
            payload["brief_path"] = str(Path(args.out).resolve())
        elif not args.json:
            print(brief.markdown)
            return EXIT_OK
        else:
            payload["brief"] = brief.markdown
    if args.json:
        print(json.dumps(payload, sort_keys=True))
    else:
        print(f"gate tier {decision.tier} ({decision.tier_name})")
        for label, route in (("primary", decision.primary), ("fallback", decision.fallback)):
            print(f"  {label}: {route.backend} {route.model} {route.effort}" if route else f"  {label}: none")
        for reason in decision.reasons:
            print(f"  reason: {reason}")
        if isinstance(audit_error, str):
            print(f"  state_machine_audit_error: {audit_error}")
        if "brief_path" in payload:
            print(f"  brief: {payload['brief_path']}")
    return EXIT_OK


def main(argv: Sequence[str] | None = None) -> int:
    parser = _parser()
    args = parser.parse_args(argv)
    if args.out and not args.build_brief:
        parser.error("--out requires --build-brief")
    try:
        return run(args)
    except GateCliError as exc:
        return _emit_error(args.json, exc.code, exc.detail)
    except ValueError as exc:
        return _emit_error(args.json, str(exc), "")


if __name__ == "__main__":
    sys.exit(main())
