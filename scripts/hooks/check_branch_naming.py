#!/usr/bin/env python3
"""Branch-naming gate helper used by post-checkout / pre-commit / pre-push.

This single delegate is invoked by all three git-side gates. The
``--trigger`` argument selects gate-specific exit semantics per implementation note:

- ``post-checkout``  : warn-only — always exits 0, even on violations.
- ``pre-commit``     : implementation note — hard block + bounded override.
- ``pre-push``       : implementation note — hard block + distinct override env var.

implementation note ships only the ``post-checkout`` branch; ``pre-commit`` and
``pre-push`` raise ``SystemExit(2)`` so a stale invocation is loud,
not silent. They will be filled in by Slices 4 and 4b.

The helper loads ``TASK_REF_RE`` from the canonical lightweight
``workbay_protocol.branch_naming`` module when available, with a literal
fallback so git hooks keep working under plain ``python3`` before MCP package
imports are on ``sys.path``. The protected-class carve-out
(``main``/``master``/``release/*``/``hotfix/*``) lives next to the
validator in ``_branch_isolation_guard`` to keep the taxonomy in one
place.
"""

from __future__ import annotations

import argparse
import datetime
import importlib.util
import json
import os
import re
import sqlite3
import subprocess
import sys
import threading
import time
from pathlib import Path
from typing import Callable

# Mirror of the validator's protected-class set. Kept inline (rather
# than imported from ``_branch_isolation_guard``) because this helper
# runs in the consumer-bootstrapped ``scripts/hooks/`` surface where
# the import path is the consumer repo, not the monorepo. A tiny
# duplication beats a fragile sys.path manipulation in a hook script.
_PROTECTED_BRANCH_NAMES = frozenset({"main", "master"})
_PROTECTED_BRANCH_PREFIXES: tuple[str, ...] = ("release/", "hotfix/")

# Dedicated non-branch transport namespace for remote_agent.sh dispatches.
# Strictly single-segment slug under refs/workbay/remote-agent/ (alphanumeric
# start, only [A-Za-z0-9_-]; no dots, slashes, or path traversal).
_WORKBAY_REF_PREFIX = "refs/workbay/"
_GATE_TRANSPORT_REF = "refs/workbay/gate"
_REMOTE_AGENT_TRANSPORT_PREFIX = "refs/workbay/remote-agent/"
_REMOTE_AGENT_TRANSPORT_REF_RE = re.compile(r"^refs/workbay/remote-agent/[A-Za-z0-9][A-Za-z0-9_-]*$")
_WAVE_PREFIXES = ("refs/heads/wave-base/", "refs/workbay/wave-inputs/")
# Mirror wave_journal._WAVE_ID_RE without requiring the orchestrator in consumers.
_WAVE_ID_RE = re.compile(r"^(?!.*\.\.)(?!.*\.lock$)(?!.*\.$)[a-z0-9][a-z0-9._-]{0,63}$")

# implementation note — bounded override audit. The 2 s wall-clock timeout is the
# load-bearing invariant: the override path NEVER blocks the commit.
# A hung handoff DB or stuck mcp client must fall through to the
# fallback log, not stall the operator.
_OVERRIDE_LOG_RELPATH = ".task-state/branch_naming_overrides.log"
_OVERRIDE_TIMEOUT_S = 2.0
_OVERRIDE_ENV_VAR = "WORKBAY_ALLOW_NONCONFORMING_BRANCH"
_OVERRIDE_REASON_ENV_VAR = "WORKBAY_ALLOW_NONCONFORMING_BRANCH_REASON"

# implementation note — distinct pre-push override env var. Operators who set the
# commit-side override (often after a series of WIP commits) MUST NOT have
# that leniency silently leak across the publish boundary, so the push
# gate reads its own variable.
_PUSH_OVERRIDE_LOG_RELPATH = ".task-state/branch_naming_push_overrides.log"
_PUSH_OVERRIDE_ENV_VAR = "WORKBAY_ALLOW_NONCONFORMING_BRANCH_PUSH"
_PUSH_OVERRIDE_REASON_ENV_VAR = "WORKBAY_ALLOW_NONCONFORMING_BRANCH_PUSH_REASON"


def _resolve_override_env(env: dict, canonical: str) -> str | None:
    """Resolve a ``WORKBAY_*`` override from the injected ``env`` mapping.

    Unlike the shared ``_interp`` resolver this honors the injected ``env``
    mapping (the gate's dependency-injection seam) rather than ``os.environ``
    directly. A blank/whitespace-only value is treated as unset; the returned
    value is otherwise verbatim, preserving the exact ``!= "1"`` and
    reason-string semantics.
    """
    value = env.get(canonical)
    if value is not None and value.strip():
        return value
    return None


def _fallback_task_ref_re() -> re.Pattern[str]:
    return re.compile(
        r"^feature/"
        r"(?=[a-z])"
        r"(?=[a-z0-9-]*\d)"
        r"(?P<task_ref>[a-z0-9]+(?:-[a-z0-9]+)+)"
        r"$"
    )


def _load_task_ref_re() -> re.Pattern[str]:
    """Load the branch grammar without requiring full MCP runtime imports."""
    hook_path = Path(__file__).resolve()
    for parent in hook_path.parents:
        candidate = parent / "packages" / "workbay-protocol" / "src" / "workbay_protocol" / "branch_naming.py"
        if not candidate.is_file():
            continue
        spec = importlib.util.spec_from_file_location(
            "_workbay_branch_naming_for_hook",
            candidate,
        )
        if spec is None or spec.loader is None:
            continue
        module = importlib.util.module_from_spec(spec)
        sys.modules[spec.name] = module
        spec.loader.exec_module(module)
        task_ref_re = getattr(module, "TASK_REF_RE", None)
        if isinstance(task_ref_re, re.Pattern):
            return task_ref_re

    try:
        from workbay_protocol.branch_naming import TASK_REF_RE as task_ref_re  # noqa: PLC0415

        return task_ref_re
    except Exception:
        pass

    try:
        from workbay_handoff_mcp import TASK_REF_RE as task_ref_re  # noqa: PLC0415

        return task_ref_re
    except Exception:
        return _fallback_task_ref_re()


TASK_REF_RE = _load_task_ref_re()


def _current_branch() -> str | None:
    """Return the current git branch, or None on detached HEAD / error.

    Bounded by a 2 s timeout so a wedged git process never wedges the
    post-checkout hook (warn-only contract demands fast exit on any
    error).
    """
    try:
        proc = subprocess.run(
            ["git", "branch", "--show-current"],
            capture_output=True,
            text=True,
            timeout=2,
            check=False,
        )
    except (OSError, subprocess.SubprocessError):
        return None
    if proc.returncode != 0:
        return None
    return proc.stdout.strip() or None


def _is_conforming_or_protected(branch: str) -> bool:
    """Classify a branch using the canonical branch grammar."""
    if branch in _PROTECTED_BRANCH_NAMES:
        return True
    for prefix in _PROTECTED_BRANCH_PREFIXES:
        if branch.startswith(prefix):
            return True
    return TASK_REF_RE.match(branch) is not None


# Lane statuses, partitioned as workbay_handoff_mcp.enums.LaneStatus (the
# worktree_lanes CHECK admits exactly these seven). Hooks run on the consumer's
# interpreter, so they are literals rather than imports; the repo test
# packages/workbay-system/tests/test_lane_terminal_status_pins.py fails the
# moment LaneStatus gains, loses or renames a status [ARCH-13].
_LIVE_LANE_STATUSES = frozenset({"planned", "active", "blocked", "review", "validated", "gated"})
_TERMINAL_LANE_STATUSES = frozenset({"merged", "closed", "closed_stale"})


def _registered_lane_task(branch: str) -> tuple[str, str] | None:
    """Return the matching active lane identity when this checkout owns it.

    The registry lives beside the primary checkout, so linked worktrees
    locate it through Git's common directory rather than the current
    worktree path. Any lookup failure is deliberately indistinguishable
    from an unregistered branch to keep the naming guard fail-closed, and
    only a live lane status grants: an unknown or empty status never does.
    """
    if not branch:
        return None

    deadline = time.monotonic() + _OVERRIDE_TIMEOUT_S
    try:
        git_timeout = deadline - time.monotonic()
        if git_timeout <= 0:
            return None
        proc = subprocess.run(
            ["git", "rev-parse", "--show-toplevel", "--git-common-dir", "--abbrev-ref", "HEAD"],
            capture_output=True,
            text=True,
            timeout=git_timeout,
            check=False,
        )
        if proc.returncode != 0:
            return None
        git_paths = proc.stdout.splitlines()
        if len(git_paths) != 3:
            return None
        repo_root = Path(git_paths[0]).resolve()
        common_dir = Path(git_paths[1]).resolve()
        if git_paths[2] != branch or time.monotonic() >= deadline:
            return None

        db_path = common_dir.parent / ".task-state" / "handoff.db"
        if not db_path.is_file() or time.monotonic() >= deadline:
            return None
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            return None

        db_uri = f"{db_path.as_uri()}?mode=ro"
        with sqlite3.connect(db_uri, uri=True, timeout=remaining) as connection:
            connection.set_progress_handler(lambda: int(time.monotonic() >= deadline), 100)
            rows = connection.execute(
                "SELECT lane_id, task_ref, worktree_path, status FROM worktree_lanes WHERE branch = ?",
                (branch,),
            ).fetchall()

        for lane_id, task_ref, worktree_path, status in rows:
            if time.monotonic() >= deadline:
                return None
            lane = str(lane_id or "").strip()
            task = str(task_ref or "").strip()
            registered_path = str(worktree_path or "").strip()
            if not lane or not task or not registered_path or status not in _LIVE_LANE_STATUSES:
                continue
            if Path(registered_path).resolve() == repo_root:
                if time.monotonic() < deadline:
                    return lane, task
                return None
    except Exception:  # noqa: BLE001 — an uncertain registry never bypasses the guard
        return None
    return None


def _format_registered_lane_acceptance(branch: str, lane_id: str, task_ref: str) -> str:
    return f"branch-naming accepted registered lane '{lane_id}' for task '{task_ref}' on '{branch}'.\n"


def _suggest_branch_for_active_task() -> str | None:
    """Render a "did you mean ..." suggestion from the active task ref.

    Returns ``None`` on cold-start (no active task) or any failure —
    callers fall back to a generic register-a-task message. The
    warn-only contract requires this never to raise.
    """
    try:
        from workbay_handoff_mcp import (  # noqa: PLC0415
            format_suggested_branch_name,
            get_handoff_state,
        )
    except Exception:
        return None
    try:
        state = get_handoff_state(sections="identity")
    except Exception:
        return None
    if not isinstance(state, dict):
        return None
    data = state.get("data") if "data" in state else state
    if not isinstance(data, dict):
        return None
    active = data.get("active")
    if not isinstance(active, dict):
        return None
    task_ref = active.get("task_ref")
    if not task_ref:
        return None
    try:
        return format_suggested_branch_name(task_ref)
    except Exception:
        return None


def _format_warning(branch: str, suggested: str | None) -> str:
    lines = [
        f"WARNING: Branch '{branch}' does not match the canonical feature-branch grammar.",
        "  Rule: workbay_protocol.branch_naming.TASK_REF_RE",
    ]
    if suggested:
        lines.append(f"  Did you mean: {suggested}")
    else:
        lines.append("  Register a task (e.g. `make task-start TASK=<task-ref>`) then rename to feature/<task-ref>.")
    lines.append(
        "  This is a warn-only gate. pre-commit will hard-block; set "
        "WORKBAY_ALLOW_NONCONFORMING_BRANCH=1 to override (audited)."
    )
    return "\n".join(lines) + "\n"


def run_post_checkout(
    branch: str | None,
    *,
    suggester=_suggest_branch_for_active_task,
    stream=sys.stderr,
) -> int:
    """Warn-only post-checkout entry point.

    Exits 0 unconditionally — operators may still ``git branch -m``
    before any commit, so this layer never blocks. The pre-commit /
    pre-push gates own the hard-block contract.
    """
    if not branch:
        return 0
    if _is_conforming_or_protected(branch):
        return 0
    registered = _registered_lane_task(branch)
    if registered is not None:
        stream.write(_format_registered_lane_acceptance(branch, *registered))
        return 0
    suggested = suggester()
    stream.write(_format_warning(branch, suggested))
    return 0


def _commit_author() -> str:
    try:
        proc = subprocess.run(
            ["git", "config", "user.name"],
            capture_output=True,
            text=True,
            timeout=2,
            check=False,
        )
    except (OSError, subprocess.SubprocessError):
        return "<unknown>"
    return proc.stdout.strip() or "<unknown>"


def _repo_root() -> Path | None:
    try:
        proc = subprocess.run(
            ["git", "rev-parse", "--show-toplevel"],
            capture_output=True,
            text=True,
            timeout=2,
            check=False,
        )
    except (OSError, subprocess.SubprocessError):
        return None
    if proc.returncode != 0:
        return None
    raw = proc.stdout.strip()
    return Path(raw) if raw else None


def _format_pre_commit_block(branch: str) -> str:
    return (
        f"BLOCKED: Cannot commit on '{branch}' — branch name does not "
        "match the canonical feature-branch grammar.\n"
        "  Rule: workbay_protocol.branch_naming.TASK_REF_RE\n"
        "  Allowed classes: protected (main/master/release/*/hotfix/*)\n"
        "                 | conforming feature/<task-ref> (lowercase, must contain a digit)\n"
        "  Override (audited):\n"
        f"    {_OVERRIDE_ENV_VAR}=1            [required]\n"
        f'    {_OVERRIDE_REASON_ENV_VAR}="<why>"  [optional]\n'
        "  Pre-push enforces a separate gate; this override does NOT carry over.\n"
        "  See: docs/workbay/rules/development-workflow.md"
        "#branch-isolation-protocol-mandatory\n"
    )


def _sanitize_branch_for_id(branch: str) -> str:
    """Replace characters disallowed in decision ids with underscores."""
    return re.sub(r"[^A-Za-z0-9-]", "_", branch)


def _record_override_decision_blocking(branch: str, reason: str | None) -> None:
    """Synchronously record an audit decision via record_event.

    Run inside a 2 s timeout-bounded executor so a stalled handoff DB
    cannot block the commit. Any exception propagates to the caller,
    which routes the failure into the fallback log path.
    """
    from workbay_handoff_mcp import record_event  # noqa: PLC0415

    timestamp = datetime.datetime.now(datetime.timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    decision_id = f"branch_naming_override_{_sanitize_branch_for_id(branch)}_{timestamp}"
    record_event(
        event={
            "event_kind": "decision",
            "session": "branch_naming_override",
            "decision": decision_id,
            "rationale": (
                f"WORKBAY_ALLOW_NONCONFORMING_BRANCH override accepted for "
                f"branch '{branch}'.\n"
                f"Reason: {reason or '(not provided)'}\n"
                f"Author: {_commit_author()}\n"
            ),
        }
    )


def _record_override_with_timeout(branch: str, reason: str | None) -> str | None:
    """Return ``None`` on success, an error string on failure/timeout.

    Uses a *daemon* ``threading.Thread`` rather than
    ``ThreadPoolExecutor`` because the executor's ``__exit__`` blocks
    on ``shutdown(wait=True)`` — a hung worker would defeat the 2 s
    wall-clock budget. ``signal.alarm`` is unsuitable here because the
    helper may import third-party code that installs its own signal
    handlers. The daemon thread leaks gracefully when the helper
    subprocess exits (the entire interpreter dies a few ms later
    regardless of whether the worker has unwound).
    """
    state: dict = {"err": None, "done": False}

    def _target() -> None:
        try:
            _record_override_decision_blocking(branch, reason)
            state["done"] = True
        except Exception as exc:  # noqa: BLE001
            state["err"] = f"{type(exc).__name__}: {exc}"
            state["done"] = True

    worker = threading.Thread(target=_target, daemon=True, name="branch-naming-override-recorder")
    worker.start()
    worker.join(timeout=_OVERRIDE_TIMEOUT_S)
    if not state["done"]:
        return "timeout"
    return state["err"]


def _append_fallback_log(
    repo_root: Path,
    branch: str,
    *,
    reason: str | None,
    error: str | None,
) -> None:
    """Append a JSONL audit row when the decision-event write fails.

    The fallback log itself is best-effort — write failures here are
    swallowed so the commit still completes (the override-never-blocks
    invariant out-ranks the audit-coverage invariant).
    """
    log_path = repo_root / _OVERRIDE_LOG_RELPATH
    try:
        log_path.parent.mkdir(parents=True, exist_ok=True)
        row = {
            "timestamp": datetime.datetime.now(datetime.timezone.utc).isoformat(),
            "branch": branch,
            "commit_author": _commit_author(),
            "reason": reason,
            "error": error,
        }
        with log_path.open("a", encoding="utf-8") as fh:
            fh.write(json.dumps(row) + "\n")
    except OSError:
        pass


def run_pre_commit(
    branch: str | None,
    env: dict | None = None,
    *,
    recorder: Callable[[str, str | None], str | None] | None = None,
    log_writer: Callable[..., None] | None = None,
    stream=sys.stderr,
    repo_root: Path | None = None,
) -> int:
    """Hard-block pre-commit entry point with bounded audit override.

    - Conforming or protected branch → exit 0.
    - Non-conforming + no override env var → exit 1 with cited rule.
    - Non-conforming + ``WORKBAY_ALLOW_NONCONFORMING_BRANCH=1`` →
      attempt to record a decision event; on success exit 0; on
      timeout / error / DB contention, append to
      ``.task-state/branch_naming_overrides.log`` and exit 0. The
      override path NEVER blocks the commit.
    """
    env = env if env is not None else os.environ
    if not branch or _is_conforming_or_protected(branch):
        return 0
    registered = _registered_lane_task(branch)
    if registered is not None:
        stream.write(_format_registered_lane_acceptance(branch, *registered))
        return 0
    if _resolve_override_env(env, _OVERRIDE_ENV_VAR) != "1":
        stream.write(_format_pre_commit_block(branch))
        return 1

    reason = _resolve_override_env(env, _OVERRIDE_REASON_ENV_VAR)
    rec = recorder if recorder is not None else _record_override_with_timeout
    err = rec(branch, reason)
    if err is None:
        stream.write(f"branch-naming override accepted for '{branch}' (decision event recorded).\n")
        return 0

    root = repo_root if repo_root is not None else (_repo_root() or Path.cwd())
    writer = log_writer if log_writer is not None else _append_fallback_log
    writer(root, branch, reason=reason, error=err)
    stream.write(
        f"branch-naming override accepted for '{branch}' (audit fallback: {err}; logged to {_OVERRIDE_LOG_RELPATH}).\n"
    )
    return 0


def _format_pre_push_block(branch: str) -> str:
    if branch.startswith(_WAVE_PREFIXES):
        return (
            f"BLOCKED: Cannot push '{branch}' — wave refs are only allowed to the configured gate host "
            "and require a valid wave ID.\n"
            "  Set WORKBAY_REMOTE_GATE_HOST or REMOTE_GATE_HOST in .workbay/remote-gate.env.\n"
        )
    return (
        f"BLOCKED: Cannot push '{branch}' — branch name does not match the "
        "canonical feature-branch grammar.\n"
        "  Rule: workbay_protocol.branch_naming.TASK_REF_RE\n"
        "  Allowed classes: protected (main/master/release/*/hotfix/*)\n"
        "                 | conforming feature/<task-ref> (lowercase, must contain a digit)\n"
        "  Override (audited):\n"
        f"    {_PUSH_OVERRIDE_ENV_VAR}=1            [required]\n"
        f'    {_PUSH_OVERRIDE_REASON_ENV_VAR}="<why>"  [optional]\n'
        "  Note: the commit-side WORKBAY_ALLOW_NONCONFORMING_BRANCH override\n"
        "        does NOT carry over to push — leniency must be re-asserted here.\n"
        "  See: docs/workbay/rules/development-workflow.md"
        "#branch-isolation-protocol-mandatory\n"
    )


def _record_push_override_decision_blocking(branch: str, reason: str | None) -> None:
    """Synchronously record a push-override audit decision.

    Uses ``session='branch_naming_push_override'`` (distinct from the
    commit-side session) so the two override populations are separable
    in audit queries.
    """
    from workbay_handoff_mcp import record_event  # noqa: PLC0415

    timestamp = datetime.datetime.now(datetime.timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    decision_id = f"branch_naming_push_override_{_sanitize_branch_for_id(branch)}_{timestamp}"
    record_event(
        event={
            "event_kind": "decision",
            "session": "branch_naming_push_override",
            "decision": decision_id,
            "rationale": (
                f"WORKBAY_ALLOW_NONCONFORMING_BRANCH_PUSH override accepted for "
                f"branch '{branch}'.\n"
                f"Reason: {reason or '(not provided)'}\n"
                f"Author: {_commit_author()}\n"
            ),
        }
    )


def _record_push_override_with_timeout(branch: str, reason: str | None) -> str | None:
    """Mirror of ``_record_override_with_timeout`` for the push gate.

    Same daemon-thread + 2 s wall-clock contract as the commit-side
    recorder so a hung handoff DB cannot wedge ``git push``.
    """
    state: dict = {"err": None, "done": False}

    def _target() -> None:
        try:
            _record_push_override_decision_blocking(branch, reason)
            state["done"] = True
        except Exception as exc:  # noqa: BLE001
            state["err"] = f"{type(exc).__name__}: {exc}"
            state["done"] = True

    worker = threading.Thread(target=_target, daemon=True, name="branch-naming-push-override-recorder")
    worker.start()
    worker.join(timeout=_OVERRIDE_TIMEOUT_S)
    if not state["done"]:
        return "timeout"
    return state["err"]


def _append_push_fallback_log(
    repo_root: Path,
    branch: str,
    *,
    reason: str | None,
    error: str | None,
) -> None:
    """Push-side mirror of ``_append_fallback_log``.

    Writes to a distinct file (``branch_naming_push_overrides.log``) so
    operators can audit publish-time leniency separately from commit-time.
    Best-effort — write failures are swallowed (override-never-blocks).
    """
    log_path = repo_root / _PUSH_OVERRIDE_LOG_RELPATH
    try:
        log_path.parent.mkdir(parents=True, exist_ok=True)
        row = {
            "timestamp": datetime.datetime.now(datetime.timezone.utc).isoformat(),
            "branch": branch,
            "commit_author": _commit_author(),
            "reason": reason,
            "error": error,
        }
        with log_path.open("a", encoding="utf-8") as fh:
            fh.write(json.dumps(row) + "\n")
    except OSError:
        pass


def _safe_stream_write(stream, message: str) -> None:
    """Best-effort stream write that never lets BlockingIOError/BrokenPipeError escape.

    Used by the pre-push refusal path so a nonblocking/closed stderr still yields
    the fail-closed exit code without a traceback. Retries transient blocks with
    partial-write accounting and short backoff, flushes the text buffer before any
    raw fileno fallback, then falls back to ``os.write`` when available; last
    resort is swallow. Never raises.

    Exit-code policy for callers: this helper is message delivery only. A write
    failure must not flip an override-accept (allow) decision to refuse, and must
    not flip a refusal decision to allow — callers keep their policy exit code.
    """
    if stream is None:
        return
    remaining = message
    # Retry loop: a single BlockingIOError must not discard the explanation.
    for attempt in range(8):
        if not remaining:
            return
        try:
            written = stream.write(remaining)
            if written is None:
                # TextIO often returns None after a full write.
                return
            if written <= 0:
                break
            remaining = remaining[written:]
            if not remaining:
                return
        except BlockingIOError as exc:
            # Partial delivery before the block: advance past characters already
            # accepted so the retry does not re-send the prefix (B-01).
            partial = getattr(exc, "characters_written", 0) or 0
            if partial > 0:
                remaining = remaining[partial:]
            if not remaining:
                return
            # Bounded backoff so a genuinely full nonblocking pipe can drain (B-05).
            try:
                time.sleep(min(0.001 * (2**attempt), 0.05))
            except Exception:  # noqa: BLE001 — sleep is best-effort only
                pass
            continue
        except BrokenPipeError:
            return
        except Exception:  # noqa: BLE001 — last-resort: message delivery only
            return
    if not remaining:
        return
    # Flush buffered prefix before raw fileno writes so order is preserved (B-02).
    # Without this, TextIOWrapper may still hold a counted-as-written prefix that
    # would flush *after* the os.write bytes and garble/lose the refusal text.
    try:
        flush = getattr(stream, "flush", None)
        if callable(flush):
            flush()
    except Exception:  # noqa: BLE001 — proceed to fileno fallback anyway
        pass
    # Fallback: raw fileno write with partial-write accounting.
    try:
        fd = stream.fileno()
    except Exception:  # noqa: BLE001
        return
    if not isinstance(fd, int):
        # Non-int fileno (test doubles / wrappers) would raise TypeError in
        # os.write and escape the Never-raises contract (B-04).
        return
    try:
        data = remaining.encode("utf-8", errors="replace")
    except Exception:  # noqa: BLE001
        return
    offset = 0
    for attempt in range(8):
        if offset >= len(data):
            return
        try:
            n = os.write(fd, data[offset:])
            if n <= 0:
                return
            offset += n
        except (BlockingIOError, InterruptedError):
            try:
                time.sleep(min(0.001 * (2**attempt), 0.05))
            except Exception:  # noqa: BLE001
                pass
            continue
        except (BrokenPipeError, OSError, TypeError, ValueError):
            return
        except Exception:  # noqa: BLE001 — never raise from message delivery (B-04)
            return


def run_pre_push(
    branch: str | None,
    env: dict | None = None,
    *,
    recorder: Callable[[str, str | None], str | None] | None = None,
    log_writer: Callable[..., None] | None = None,
    stream=sys.stderr,
    repo_root: Path | None = None,
) -> int:
    """Hard-block pre-push entry point with a distinct bounded override.

    Mirror of :func:`run_pre_commit` with two key differences:

    - reads ``WORKBAY_ALLOW_NONCONFORMING_BRANCH_PUSH`` (not the commit
      env var) so commit-side leniency does not leak across the publish
      boundary;
    - records to ``session='branch_naming_push_override'`` and falls back
      to ``.task-state/branch_naming_push_overrides.log``.
    """
    env = env if env is not None else os.environ
    if not branch or _is_conforming_or_protected(branch):
        return 0
    registered = _registered_lane_task(branch)
    if registered is not None:
        _safe_stream_write(stream, _format_registered_lane_acceptance(branch, *registered))
        return 0
    if _resolve_override_env(env, _PUSH_OVERRIDE_ENV_VAR) != "1":
        _safe_stream_write(stream, _format_pre_push_block(branch))
        return 1

    reason = _resolve_override_env(env, _PUSH_OVERRIDE_REASON_ENV_VAR)
    rec = recorder if recorder is not None else _record_push_override_with_timeout
    err = rec(branch, reason)
    if err is None:
        _safe_stream_write(
            stream,
            f"branch-naming push override accepted for '{branch}' (decision event recorded).\n",
        )
        return 0

    root = repo_root if repo_root is not None else (_repo_root() or Path.cwd())
    writer = log_writer if log_writer is not None else _append_push_fallback_log
    writer(root, branch, reason=reason, error=err)
    _safe_stream_write(
        stream,
        f"branch-naming push override accepted for '{branch}' (audit "
        f"fallback: {err}; logged to {_PUSH_OVERRIDE_LOG_RELPATH}).\n",
    )
    return 0


def _is_zero_sha(sha: str) -> bool:
    """True when ``sha`` is the all-zeros git delete marker (any length)."""
    return bool(sha) and set(sha) <= {"0"}


def _branch_name_from_ref(ref: str) -> str | None:
    """Extract a branch name from ``refs/heads/<name>``; else None."""
    prefix = "refs/heads/"
    if ref.startswith(prefix) and len(ref) > len(prefix):
        return ref[len(prefix) :]
    return None


class _GateHeadLookupError(RuntimeError):
    """The gate transport source could not be classified as attached or detached."""


def _gate_head_branch() -> str | None:
    try:
        proc = subprocess.run(
            ["git", "symbolic-ref", "--quiet", "--no-recurse", "HEAD"],
            capture_output=True,
            text=True,
            timeout=2,
            check=False,
        )
    except (OSError, subprocess.SubprocessError, UnicodeError) as exc:
        raise _GateHeadLookupError(type(exc).__name__) from exc
    if proc.returncode == 1 and not (proc.stdout or proc.stderr):
        return None
    if proc.returncode != 0:
        raise _GateHeadLookupError(f"git exited {proc.returncode}")
    ref = proc.stdout.removesuffix("\n")
    branch = _branch_name_from_ref(ref)
    if branch is None or any(char.isspace() for char in ref):
        raise _GateHeadLookupError("invalid symbolic ref")
    return branch


def _is_valid_remote_agent_transport_ref(ref: str) -> bool:
    """True iff ``ref`` is a strictly well-formed remote-agent transport ref."""
    return _REMOTE_AGENT_TRANSPORT_REF_RE.match(ref) is not None


def _gate_host() -> str | None:
    """Read remote_gate.sh's literal assignments without shell evaluation."""
    host = os.environ.get("WORKBAY_REMOTE_GATE_HOST")
    if host:
        return host
    try:
        # Match remote_gate.sh: only the main checkout supplies the gate file.
        proc = subprocess.run(
            [
                "git", "rev-parse", "--path-format=absolute",
                "--git-common-dir", "--git-dir", "--show-toplevel",
            ],
            capture_output=True,
            text=True,
            timeout=2,
            check=False,
        )
        if proc.returncode != 0:
            return None
        common_dir, git_dir, top = map(Path, proc.stdout.removesuffix("\n").split("\n"))
        if not all(path.is_absolute() for path in (common_dir, git_dir, top)):
            return None
        if common_dir.name != ".git":
            return None
        if git_dir.samefile(common_dir) and not top.samefile(common_dir.parent):
            return None
        # A linked worktree itself reports non-bare even for a bare repository.
        env = os.environ.copy()
        env.pop("GIT_WORK_TREE", None)
        proc = subprocess.run(
            ["git", f"--git-dir={common_dir}", "rev-parse", "--is-bare-repository"],
            env=env,
            capture_output=True,
            text=True,
            timeout=2,
            check=False,
        )
        if proc.returncode != 0 or proc.stdout.removesuffix("\n") != "false":
            return None
        # Only exit 1 with no output confirms that core.worktree is absent.
        proc = subprocess.run(
            ["git", f"--git-dir={common_dir}", "config", "--get", "core.worktree"],
            env=env,
            capture_output=True,
            text=True,
            timeout=2,
            check=False,
        )
        if proc.returncode != 1 or proc.stdout or proc.stderr:
            return None
        config = common_dir.parent / ".workbay/remote-gate.env"
        if not config.is_file():
            return None
        lines = config.read_bytes().decode("utf-8").split("\n")
    except (OSError, subprocess.SubprocessError, ValueError):
        return None

    for line in lines:
        line = line.removesuffix("\r").strip(" \t")
        if not line or line.startswith("#"):
            continue
        match = re.fullmatch(
            r"(?:export[ \t]+)?([A-Za-z_][A-Za-z0-9_]*)="
            r"""('[^']*'|"[^"$`\\]*"|[A-Za-z0-9@._:/-]*)(?:[ \t]+#.*)?""",
            line,
        )
        if not match:
            return None
        key, value = match.groups()
        if key == "REMOTE_GATE_HOST":
            host = value[1:-1] if value.startswith(("'", '"')) else value
    return host


def _is_gate_destination(push_url: str) -> bool:
    host = _gate_host()
    if not host or not re.fullmatch(r"(?:[A-Za-z0-9_][A-Za-z0-9._-]*@)?[A-Za-z0-9_][A-Za-z0-9_.-]*", host):
        return False
    if push_url.startswith("ssh://"):
        authority, _, path = push_url[6:].partition("/")
    else:
        authority, _, path = push_url.partition(":")
        if path.startswith(("//", ":")):
            return False
    return authority == host and bool(path)


def validate_push_ref(ref: str, *, push_url: str | None = None) -> bool:
    """Validate a full git push ref against the WorkBay pre-push contract.

    Returns ``True`` when the ref is permitted without override, ``False``
    when it must be blocked:
    - ``refs/workbay/gate`` -> ``True``
    - ``refs/workbay/remote-agent/<slug>`` matching the strict transport
      grammar -> ``True``
    - Wave base and input refs require a valid ID and the configured gate URL.
    - Any other ``refs/workbay/...`` ref (empty slug, ``..``, nested path,
      wrong prefix) -> ``False``
    - ``refs/heads/<branch>`` -> ``True`` iff conforming or protected
    - Non-branch, non-workbay refs (e.g. tags, notes) -> ``True``
    """
    if not ref:
        return False
    if ref.startswith(_WAVE_PREFIXES):
        wave = ref.split("/", 3)[-1]
        return bool(push_url and _WAVE_ID_RE.fullmatch(wave) and _is_gate_destination(push_url))
    if ref.startswith(_WORKBAY_REF_PREFIX):
        return ref == _GATE_TRANSPORT_REF or _is_valid_remote_agent_transport_ref(ref)
    branch = _branch_name_from_ref(ref)
    if branch is not None:
        return _is_conforming_or_protected(branch)
    return True


def collect_pre_push_branch_updates(stdin_text: str, *, push_url: str | None = None) -> list[str]:
    """Parse git pre-push stdin ref lines into ref/branch names to validate.

    Each line is ``<local_ref> <local_sha> <remote_ref> <remote_sha>``.
    Deletes (local_sha all zeros) are allowed and omitted. The exact gate
    transport ref, valid remote-agent destinations and gate-bound wave refs
    are allowed with source branch validation. For gate and wave pushes,
    a source spelled ``HEAD`` supplies its attached branch.
    Malformed or forged ``refs/workbay/...`` refs are emitted verbatim so
    ``run_pre_push_refspecs`` blocks them. Other non-branch refs (tags,
    notes, etc.) are ignored. Order is preserved; duplicates are kept so
    each published name is classified.
    """
    branches: list[str] = []
    for raw in stdin_text.splitlines():
        line = raw.strip()
        if not line:
            continue
        parts = line.split()
        if len(parts) != 4:
            continue
        local_ref, local_sha, remote_ref, _remote_sha = parts
        if _is_zero_sha(local_sha):
            continue
        local_branch = _branch_name_from_ref(local_ref)
        is_wave = remote_ref.startswith(_WAVE_PREFIXES)
        if is_wave or remote_ref.startswith(_WORKBAY_REF_PREFIX):
            if validate_push_ref(remote_ref, push_url=push_url):
                if (is_wave or remote_ref == _GATE_TRANSPORT_REF) and local_ref == "HEAD":
                    try:
                        local_branch = _gate_head_branch()
                    except _GateHeadLookupError as exc:
                        raise _GateHeadLookupError(f"cannot resolve HEAD for {remote_ref} ({exc})") from exc
                if local_branch is not None:
                    branches.append(local_branch)
            else:
                branches.append(remote_ref)
            continue
        remote_branch = _branch_name_from_ref(remote_ref)
        if remote_branch is not None:
            if local_branch is not None and local_branch != remote_branch:
                branches.append(local_branch)
            branches.append(remote_branch)
        elif local_branch is not None:
            branches.append(local_branch)
    return branches


def run_pre_push_refspecs(
    branches: list[str],
    env: dict | None = None,
    *,
    recorder: Callable[[str, str | None], str | None] | None = None,
    log_writer: Callable[..., None] | None = None,
    stream=sys.stderr,
    repo_root: Path | None = None,
) -> int:
    """Classify every branch name being published; first refusal wins.

    Empty ``branches`` means no heads updates in the refspec set (deletes
    only, tags only, or empty stdin) — nothing to refuse on naming grounds.
    """
    for branch in branches:
        code = run_pre_push(
            branch,
            env=env,
            recorder=recorder,
            log_writer=log_writer,
            stream=stream,
            repo_root=repo_root,
        )
        if code != 0:
            return code
    return 0


def _read_pre_push_stdin() -> str:
    """Best-effort read of git pre-push ref lines from stdin.

    When stdin is a TTY (manual helper invocation) return empty so callers
    fall back to current-branch checks. For non-TTY pipes (git pre-push /
    tests feeding ``input=``), read the full payload. Never raises.
    """
    try:
        if sys.stdin is None:
            return ""
        try:
            if sys.stdin.isatty():
                return ""
        except (OSError, ValueError):
            return ""
        return sys.stdin.read()
    except (OSError, ValueError):
        return ""


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="implementation note branch-naming gate helper.")
    parser.add_argument(
        "--trigger",
        required=True,
        choices=("post-checkout", "pre-commit", "pre-push"),
        help="Which git gate is calling this helper.",
    )
    parser.add_argument("--push-url", help="Destination URL supplied by git pre-push.")
    args = parser.parse_args(argv)
    if args.trigger == "post-checkout":
        return run_post_checkout(_current_branch())
    if args.trigger == "pre-commit":
        return run_pre_commit(_current_branch())
    # Publish gate: classify the branch/ref names on the ref lines being pushed,
    # not merely ``git branch --show-current``. Pushing a nonconforming ref
    # from main / a conforming branch / detached HEAD must still refuse.
    # When stdin is empty (TTY / direct helper invocation), fall back to the
    # current branch so direct invocations and existing unit tests keep working.
    # When stdin carries ref lines (git pre-push), classify only those lines so
    # valid transport pushes (refs/workbay/remote-agent/...) and deletes are
    # never falsely blocked by an unrelated local HEAD.
    stdin_text = _read_pre_push_stdin()
    if stdin_text.strip():
        try:
            ref_branches = collect_pre_push_branch_updates(stdin_text, push_url=args.push_url)
        except _GateHeadLookupError as exc:
            _safe_stream_write(sys.stderr, f"BLOCKED: {exc}.\n")
            return 1
        return run_pre_push_refspecs(ref_branches)
    return run_pre_push(_current_branch())


if __name__ == "__main__":
    raise SystemExit(main())
