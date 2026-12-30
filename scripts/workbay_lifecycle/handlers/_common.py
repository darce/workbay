"""Shared helpers for lifecycle handler modules."""

from __future__ import annotations

import importlib
import importlib.machinery
import importlib.util
import json
import math
import os
import shlex
import sqlite3
import stat
import subprocess
import sys
import time
from contextlib import closing, suppress
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Callable, Literal, Sequence

import resolver

# Defensive: _common is imported by nearly every handler. A partial
# materialization that lands this module without interpreter_skew must not
# take down every lifecycle verb at import time [INT-01, OBS-08].
try:
    from interpreter_skew import _REEXEC_DEGRADED_ENV
except ImportError:  # cold-start / partial materialization; match entry point
    _REEXEC_DEGRADED_ENV = "WORKBAY_LIFECYCLE_REEXEC_DEGRADED"
from receipts import ReceiptWarning

# Override hook for tests and operators that want to point lifecycle
# at a different ``mcp-workbay-handoff`` invocation (e.g. uvx-launched
# isolated build, test stub).
MCP_BIN_ENV = "MCP_WORKBAY_HANDOFF_BIN"
DEFAULT_MCP_BIN = "mcp-workbay-handoff"
DEFAULT_HANDOFF_TIMEOUT = 6.0
# internal: see task_reap_timeout() for the measurement behind 600.
DEFAULT_TASK_REAP_TIMEOUT = 600.0
# Measured 2026-09-05: 214-row registry, 134.56s wall -> ~0.63 s/row.
TASK_REAP_MEASURED_ROWS = 214
TASK_REAP_MEASURED_WALL_SECONDS = 134.56
TASK_REAP_MEASURED_SECONDS_PER_ROW = 0.63
DEFAULT_LIFECYCLE_AGENT = "workbay-lifecycle"
DEFAULT_AGENT_ENV = "WORKBAY_HANDOFF_DEFAULT_AGENT"

# internal: agent-error spool reclaimer. Must match
# workbay_handoff_mcp.agent_errors.REPLAY_LIFECYCLE_DEFAULT_MAX_BATCH so one
# ``make context`` drains a ~137-line backlog. Shell-out only — do not import
# workbay_handoff_mcp symbols from lifecycle handlers.
AGENT_ERRORS_REPLAY_MAX_BATCH = 500
AGENT_ERRORS_REPLAY_TIMEOUT = 15.0
# internal: same reclaimer drains terminal_guard.jsonl (Planning-Review
# Resolution #2 — one reclaimer, both spools). Timeout matches agent-errors.
TERMINAL_GUARD_REPLAY_TIMEOUT = AGENT_ERRORS_REPLAY_TIMEOUT
# Subsystem spools drained by the reclaimers above — distinct from the
# projection-events queue at .task-state/pending-workflow-events.jsonl.
AGENT_ERRORS_SPOOL_REL = Path(".task-state") / "agent-errors-spool.jsonl"
TERMINAL_GUARD_SPOOL_REL = Path(".task-state") / "terminal_guard.jsonl"
# Bound the timeout-degrade depth scan the way projection_queue does; when the
# cap is hit the rendered label must say so (``N+``), not pretend exact.
SUBSYSTEM_SPOOL_DEPTH_LIMIT = 10_000

_FALLBACK_HARNESS_TRANSCRIPT_ENV_VARS: tuple[str, ...] = (
    "CLAUDE_SESSION_TRANSCRIPT_PATH",
    "CODEX_SESSION_TRANSCRIPT_PATH",
    "VSCODE_TARGET_SESSION_LOG",
    "GROK_SESSION_TRANSCRIPT_PATH",
)

# Mirrors the handoff knob so operators and tests can point the doctor probe at
# a stub orchestrator binary the same way they redirect ``mcp-workbay-handoff``.
MCP_ORCHESTRATOR_BIN_ENV = "MCP_WORKBAY_ORCHESTRATOR_BIN"
DEFAULT_MCP_ORCHESTRATOR_BIN = "mcp-workbay-orchestrator"
DEFAULT_ORCHESTRATOR_TIMEOUT = 6.0

FALLBACK_ACTIVE_STATUSES: tuple[str, ...] = ("in_progress", "review", "blocked")


def live_active_statuses() -> tuple[str, ...]:
    """Resolver/renderer-active task statuses.

    Prefers the canonical ``workbay_handoff_mcp.shared_primitives.LIVE_ACTIVE_STATUSES``
    symbol (internal). Falls back to a hardcoded tuple when the
    handoff package is unavailable, e.g. in workbay-bootstrap consumer-profile
    installs that don't ship handoff. Mirrors the contract documented at
    ``packages/workbay-system/docs/workbay/contracts/workbay-handoff-mcp.md``:
    ``status=done`` rows are archive-eligible only and never active-eligible.
    """
    try:
        shared_primitives = importlib.import_module("workbay_handoff_mcp.shared_primitives")
    except Exception:
        return FALLBACK_ACTIVE_STATUSES
    statuses = getattr(shared_primitives, "LIVE_ACTIVE_STATUSES", None)
    if not isinstance(statuses, tuple) or not all(isinstance(status, str) for status in statuses):
        return FALLBACK_ACTIVE_STATUSES
    return statuses


def snapshot_is_live(active: dict[str, Any]) -> bool:
    """Return True when a task projection represents live work.

    A projection without ``status`` is treated as live so the ambiguity
    guard remains conservative. ``status=done`` (and any other non-live
    label) is not live work.
    """
    status = active.get("status")
    if not isinstance(status, str) or not status:
        return True
    return status in live_active_statuses()


@dataclass(frozen=True)
class GitFacts:
    branch: str
    head: str
    derived_task_ref: str | None
    dirty_summary: dict[str, int]


def _venv_console_script(worktree_path: Path, name: str) -> Path | None:
    """Return a console script from a worktree venv when provisioned."""
    candidates = [
        worktree_path / ".venv" / "bin" / name,
        worktree_path / ".venv" / "Scripts" / f"{name}.exe",
        worktree_path / ".venv" / "Scripts" / name,
    ]
    for candidate in candidates:
        # Require the executable bit so a present-but-non-executable script
        # falls through rather than returning an unspawnable path.
        if candidate.is_file() and os.access(candidate, os.X_OK):
            return candidate
    return None


def _handoff_cli_search_roots(start: Path | None = None) -> list[Path]:
    """Worktree-local venv first, then canonical workspace venv."""
    cwd = Path(start) if start is not None else Path.cwd()
    roots: list[Path] = []
    worktree = resolver.current_worktree(cwd)
    if worktree is not None:
        roots.append(worktree)
    canonical = resolver.canonical_workspace_root(cwd)
    if canonical is not None and canonical not in roots:
        roots.append(canonical)
    return roots


_MAX_NATIVE_RUNTIME_POLICY_CACHE = 8
_NATIVE_RUNTIME_POLICY_CACHE: dict[Path, Any] = {}


def _live_file_stat(path: Path) -> tuple[int, int, int, int] | None:
    try:
        st = path.stat()
    except OSError:
        return None
    if not stat.S_ISREG(st.st_mode):
        return None
    return st.st_dev, st.st_ino, st.st_mtime_ns, st.st_size


class _PolicyLoader(importlib.machinery.SourceFileLoader):
    def get_code(self, fullname: str):
        # Timestamp-based bytecode can mask same-size edits within a second.
        return self.source_to_code(self.get_data(self.path), self.path)


def _sweep_native_runtime_cache() -> None:
    for path in list(_NATIVE_RUNTIME_POLICY_CACHE):
        if _live_file_stat(path) is None:
            _NATIVE_RUNTIME_POLICY_CACHE.pop(path, None)


def _native_runtime_policy(fallback_root: Path | None = None, *, prefer_fallback: bool = False):
    """Keep the shipped policy usable after task-finish removes its worktree."""
    primary_path = Path(__file__).resolve().parents[2] / "hooks" / "_native_runtime.py"
    fallback_path = fallback_root / "scripts/hooks/_native_runtime.py" if fallback_root is not None else None
    candidates = [primary_path]
    if fallback_path is not None and fallback_path != primary_path:
        candidates.insert(0 if prefer_fallback else 1, fallback_path)

    cache = _NATIVE_RUNTIME_POLICY_CACHE
    for path in candidates:
        stat_key = _live_file_stat(path)
        if stat_key is not None:
            break
        cache.pop(path, None)
    else:
        _sweep_native_runtime_cache()
        for path in reversed(list(cache)):
            stat_key = _live_file_stat(path)
            if stat_key is not None:
                break
            cache.pop(path, None)
        else:
            raise FileNotFoundError(primary_path)

    cached = cache.get(path)
    if cached is not None and cached[0] == stat_key:
        return cached[1]
    cache.pop(path, None)
    loader = _PolicyLoader("workbay_native_runtime", str(path))
    spec = importlib.util.spec_from_file_location(loader.name, path, loader=loader)
    policy = importlib.util.module_from_spec(spec)
    loader.exec_module(policy)
    _sweep_native_runtime_cache()
    while len(cache) >= _MAX_NATIVE_RUNTIME_POLICY_CACHE:
        cache.pop(next(iter(cache)))
    cache[path] = (stat_key, policy)
    return policy


def mcp_handoff_bin(start: Path | None = None) -> str:
    """Resolve the handoff CLI, preferring the workspace ``.venv`` console script.

    ``start`` scopes the ``.venv`` search to a specific worktree (defaults to
    the process cwd). Callers that probe a *different* repo than the cwd — e.g.
    ``doctor``'s ``_probe_venv`` — must pass it so resolution stays hermetic to
    the probed repo instead of leaking the running worktree's environment.
    """
    policy = _native_runtime_policy(fallback_root=start)
    try:
        scope = start if start is not None else Path.cwd()
    except OSError as exc:
        raise policy.NativeRuntimeUnavailable(DEFAULT_MCP_BIN, ["workspace_cwd_unavailable"]) from exc
    roots = policy.git_roots(scope)
    return policy.select_console(DEFAULT_MCP_BIN, roots, override=os.environ.get(MCP_BIN_ENV), workspace=scope)


_PROVISION_ENV_HINT = "run `make provision-env` to provision the workspace .venv with mcp-workbay-handoff"


def resolve_handoff_cli_bin(start: Path | None = None) -> str:
    """Resolve a qualified CLI only for the requested Git workspace.

    An unrelated healthy cwd is never authority for a dead or foreign start.
    Missing candidates fail with the policy's typed setup-recovery diagnostic.
    """
    return mcp_handoff_bin(start)


def handoff_cli_required_preflight_error(start: Path | None = None) -> str | None:
    """Return an actionable error when a required gate cannot spawn the handoff CLI.

    ``start`` must be the same repo the subsequent spawn will resolve against so
    the guard cannot green-light a different binary than the one that is gated.
    """
    try:
        resolve_handoff_cli_bin(start)
    except ValueError as exc:
        return str(exc)
    return None


def handoff_command_argv(repo: Path, *argv: str) -> list[str]:
    roots = _native_runtime_policy(fallback_root=repo).git_roots(repo)
    workspace = Path(roots[-1]) if roots else repo
    # Runtime choice does not change the canonical DB route or forwarded args.
    return [resolve_handoff_cli_bin(repo), "--workspace-root", str(workspace), *argv]


def _fallback_harness_transcript_env_vars() -> tuple[str, ...]:
    return _FALLBACK_HARNESS_TRANSCRIPT_ENV_VARS


def _harness_transcript_env_var_names(repo: Path | None) -> list[str]:
    """Single-source harness transcript env var names from the handoff contract."""
    workspace: Path | None = None
    if repo is not None:
        workspace = resolver.canonical_workspace_root(repo) or repo
    if workspace is None:
        workspace = Path.cwd()
    try:
        compaction_contract = importlib.import_module("workbay_handoff_mcp.compaction_contract")
        contract = compaction_contract.load_compaction_contract(workspace)
        return [rule.env_var for rule in contract.transcript_discovery.values()]
    except Exception:
        return list(_FALLBACK_HARNESS_TRANSCRIPT_ENV_VARS)


def _harness_transcript_env_present(env: dict[str, str], repo: Path | None = None) -> bool:
    for var in _harness_transcript_env_var_names(repo):
        if env.get(var, "").strip():
            return True
    return False


def handoff_subprocess_env(
    repo: Path | None = None,
    *,
    base: dict[str, str] | None = None,
) -> dict[str, str]:
    """Build subprocess env for lifecycle handoff CLI invocations.

    Injects ``WORKBAY_HANDOFF_DEFAULT_AGENT=workbay-lifecycle`` only when no
    harness transcript env var is set and the operator has not already set the
    default-agent knob (Q1: never mask a resolvable harness identity).
    """
    merged = dict(base if base is not None else os.environ)
    if merged.get(DEFAULT_AGENT_ENV, "").strip():
        return merged
    if _harness_transcript_env_present(merged, repo):
        return merged
    merged[DEFAULT_AGENT_ENV] = DEFAULT_LIFECYCLE_AGENT
    return merged


def run_handoff_subprocess(
    repo: Path,
    argv: list[str],
    *,
    timeout: float | None = None,
    cwd: str | None = None,
) -> subprocess.CompletedProcess[str]:
    """Run a qualified CLI with lifecycle attribution env injected.

    Requalify the exact console at the spawn boundary: a previously built argv
    is not a cached admission after a provider or interpreter change.
    """
    if not argv:
        raise ValueError("native_runtime_unqualified: empty handoff argv")
    policy = _native_runtime_policy(fallback_root=repo)
    policy.select_console(DEFAULT_MCP_BIN, policy.git_roots(repo), override=argv[0], workspace=repo)
    return run_subprocess(
        argv,
        timeout=timeout,
        cwd=cwd,
        env=handoff_subprocess_env(repo),
    )


def _subsystem_spool_depth_label(
    repo: Path,
    spool_rel: Path,
    *,
    limit: int | None = None,
) -> str:
    """Bounded non-empty-line count for a subsystem spool; never raises.

    Returns a plain number when the full count is known, ``N+`` when the scan
    hit the cap (same machine-keyed grammar as task-start ``spool_depth=N+``),
    or ``unknown`` when the file cannot be read.
    A missing spool is depth 0 (nothing undrained), not unknown.

    Depth is measured at the same root :func:`handoff_command_argv` passes as
    ``--workspace-root`` (canonical primary, else ``repo``), so a linked
    worktree reports the primary spool the drain will act on [OBS-08].
    """
    depth_limit = SUBSYSTEM_SPOOL_DEPTH_LIMIT if limit is None else limit
    try:
        workspace = resolver.canonical_workspace_root(repo) or repo
        spool = workspace / spool_rel
        if not spool.is_file():
            return "0"
        count = 0
        with spool.open("r", encoding="utf-8", errors="replace") as fh:
            for line in fh:
                if not line.strip():
                    continue
                count += 1
                if count > depth_limit:
                    return f"{depth_limit}+"
        return str(count)
    except Exception:  # noqa: BLE001 — never-raise host contract
        return "unknown"


def _timeout_replay_degrade_cause(
    repo: Path,
    *,
    base_cause: str,
    subsystem: str,
    drain_command: str,
    spool_rel: Path,
) -> str:
    """Enrich a timeout degrade cause with subsystem, undrained depth, drain cmd.

    Timeout (returncode 124) is the operator-hostile path: the bare
    ``exit=124 timed out`` line names neither the unavailable subsystem nor
    how much is left undrained nor what to re-run. Depth is measured from the
    subsystem's own spool file — not the projection-events queue [OBS-08][AGT-10].
    """
    depth = _subsystem_spool_depth_label(repo, spool_rel)
    return f"{base_cause}; subsystem={subsystem}; spool_depth={depth}; drain={drain_command}"


def maybe_replay_agent_error_spool(
    repo: Path,
    *,
    warnings: list[str] | None = None,
) -> dict[str, Any] | None:
    """Best-effort agent-error spool drain ([RES-07]/[REF-20]/[AGT-10]).

    Shells out via :func:`handoff_command_argv` to
    ``errors-replay-spool --max-batch <AGENT_ERRORS_REPLAY_MAX_BATCH>``
    (resolved hermetic binary + ``--workspace-root``). On ANY failure
    (nonzero exit, timeout, exception, missing CLI) degrades to a stderr
    log and returns None — never raises, never blocks or fails the host
    lifecycle command. Prefer capturing the JSON count for the
    receipt/log when the subprocess succeeds.

    When ``warnings`` is provided, each degradation path appends the same
    cause string written to stderr so receipt consumers can see why the
    sub-step failed without reading stderr [OBS-08].

    A returned payload does **not** imply a successful drain: when the
    subprocess exits 0 but ``ok`` is not True, this helper still returns the
    payload for reporting while recording the degradation on the warnings
    sink (and stderr). Callers must consult the warnings sink or
    ``payload["ok"]`` rather than treating a non-None return as health
    [OBS-08][AGT-10].
    """

    def _degrade(cause: str) -> None:
        line = f"agent_errors_replay: degraded: {cause}"
        sys.stderr.write(line + "\n")
        if warnings is not None:
            warnings.append(line)

    try:
        argv = handoff_command_argv(
            repo,
            "errors-replay-spool",
            "--max-batch",
            str(AGENT_ERRORS_REPLAY_MAX_BATCH),
        )
        proc = run_handoff_subprocess(repo, argv, timeout=AGENT_ERRORS_REPLAY_TIMEOUT)
    except Exception as exc:  # noqa: BLE001 — never-raise host contract
        _degrade(f"{type(exc).__name__}: {exc}")
        return None
    if proc.returncode != 0:
        err_snip = (proc.stderr or proc.stdout or "").strip().replace("\n", " ")[:200]
        cause = f"exit={proc.returncode}" + (f" {err_snip}" if err_snip else "")
        if proc.returncode == 124:
            # Printed remedy is the argv that timed out (structural; no second
            # derivation that can disagree with the executed list).
            cause = _timeout_replay_degrade_cause(
                repo,
                base_cause=cause,
                subsystem="agent-error spool",
                drain_command=shlex.join(argv),
                spool_rel=AGENT_ERRORS_SPOOL_REL,
            )
        _degrade(cause)
        return None
    try:
        payload = json.loads(proc.stdout or "")
    except (ValueError, json.JSONDecodeError):
        _degrade("non-json stdout")
        return None
    if not isinstance(payload, dict):
        _degrade("unexpected payload")
        return None
    # Surface counts for operators (even on ok=false with remaining backlog).
    sys.stderr.write(
        "agent_errors_replay:"
        f" ok={payload.get('ok')}"
        f" replayed={payload.get('replayed', 0)}"
        f" remaining={payload.get('remaining', 0)}"
        f" failed={payload.get('failed', 0)}"
        f" quarantined={payload.get('quarantined', 0)}\n"
    )
    if payload.get("ok") is not True:
        # A 0-exit subprocess whose payload says ok=false is a failed drain;
        # it must reach the warnings sink, not stderr alone [OBS-08].
        _degrade(f"ok={payload.get('ok')} failed={payload.get('failed', 0)} remaining={payload.get('remaining', 0)}")
    return payload


def maybe_reap_stale_dev_temp(
    repo: Path | None = None,
    *,
    warnings: list[str] | None = None,
) -> dict[str, Any] | None:
    """Reclaim explicitly released private scratch through the native helper.

    Automatic context/finish work has no ambient temp authority. The scope
    keyword is mandatory, including without a repo; version skew holds rather
    than retrying an older helper with unknown deletion scope. Degradation is
    visible in stderr and the lifecycle warnings/receipt.
    """

    def _degrade(cause: str) -> None:
        line = f"stale_dev_temp_reap: degraded: {cause}"
        sys.stderr.write(line + "\n")
        if warnings is not None:
            warnings.append(line)

    try:
        from workbay_bootstrap.dev_temp import reap_stale_dev_temp  # noqa: PLC0415
    except Exception as exc:  # noqa: BLE001 — never-raise host contract
        _degrade(f"import {type(exc).__name__}: {exc}")
        return None
    try:
        report = reap_stale_dev_temp(apply=True, repo=repo, scope="lifecycle")
    except TypeError as exc:
        _degrade(f"lifecycle scope unavailable or failed ({exc}); no unscoped retry")
        return None
    except Exception as exc:  # noqa: BLE001 — never-raise
        _degrade(f"{type(exc).__name__}: {exc}")
        return None
    if not isinstance(report, dict):
        _degrade(f"non-dict report type {type(report).__name__}")
        return None
    if report.get("ok") is False or report.get("errors"):
        _degrade(f"native helper reported errors: {report.get('errors') or report.get('ok')}")
    removed = report.get("removed") or []
    stale_count = report.get("stale_count", 0)
    try:
        n_removed = len(removed) if isinstance(removed, list) else int(removed or 0)
    except (TypeError, ValueError):
        n_removed = 0
    if n_removed or stale_count:
        sys.stderr.write(
            "stale_dev_temp_reap:"
            f" removed={n_removed}"
            f" stale_count={stale_count}"
            f" errors={len(report.get('errors') or [])}\n"
        )
    return report


def maybe_replay_terminal_guard_spool(
    repo: Path,
    *,
    warnings: list[str] | None = None,
) -> dict[str, Any] | None:
    """Best-effort terminal_guard spool drain ([RES-07]; internal).

    Shells out via :func:`handoff_command_argv` to
    ``terminal-guard-replay-spool`` (resolved hermetic binary +
    ``--workspace-root``). No ``--max-batch``: terminal-guard dispatch
    currently discards it for whole-spool drain; making the bound real is
    ``internal``. Same never-raise posture as
    :func:`maybe_replay_agent_error_spool` — missing CLI / timeout /
    non-json degrades to a stderr log and returns None.

    When ``warnings`` is provided, each degradation path appends the same
    cause string written to stderr so receipt consumers can see why the
    sub-step failed without reading stderr [OBS-08].

    A returned payload does **not** imply a successful drain: when the
    subprocess exits 0 but ``ok`` is not True, this helper still returns the
    payload for reporting while recording the degradation on the warnings
    sink (and stderr). Callers must consult the warnings sink or
    ``payload["ok"]`` rather than treating a non-None return as health
    [OBS-08][AGT-10].
    """

    def _degrade(cause: str) -> None:
        line = f"terminal_guard_replay: degraded: {cause}"
        sys.stderr.write(line + "\n")
        if warnings is not None:
            warnings.append(line)

    try:
        # Do not send --max-batch: terminal-guard dispatch currently discards
        # it (whole-spool drain; see internal).
        # Prefer an honest paste-ready remedy over an inert bound. The printed
        # timeout remedy is shlex.join(argv), so omitting the flag here is
        # what keeps all three surfaces (docstring, argv, print) honest.
        argv = handoff_command_argv(
            repo,
            "terminal-guard-replay-spool",
        )
        proc = run_handoff_subprocess(repo, argv, timeout=TERMINAL_GUARD_REPLAY_TIMEOUT)
    except Exception as exc:  # noqa: BLE001 — never-raise host contract
        _degrade(f"{type(exc).__name__}: {exc}")
        return None
    if proc.returncode != 0:
        err_snip = (proc.stderr or proc.stdout or "").strip().replace("\n", " ")[:200]
        cause = f"exit={proc.returncode}" + (f" {err_snip}" if err_snip else "")
        if proc.returncode == 124:
            # Printed remedy is the argv that timed out (structural; no second
            # derivation that can disagree with the executed list). Bound is
            # absent because it is absent from argv (see above /
            # internal).
            cause = _timeout_replay_degrade_cause(
                repo,
                base_cause=cause,
                subsystem="terminal-guard spool",
                drain_command=shlex.join(argv),
                spool_rel=TERMINAL_GUARD_SPOOL_REL,
            )
        _degrade(cause)
        return None
    try:
        payload = json.loads(proc.stdout or "")
    except (ValueError, json.JSONDecodeError):
        _degrade("non-json stdout")
        return None
    if not isinstance(payload, dict):
        _degrade("unexpected payload")
        return None
    # terminal_guard envelope uses processed/ingested/deduped/invalid.
    data = payload.get("data") if isinstance(payload.get("data"), dict) else payload
    sys.stderr.write(
        "terminal_guard_replay:"
        f" ok={payload.get('ok')}"
        f" processed={data.get('processed', payload.get('processed', 0))}"
        f" ingested={data.get('ingested', payload.get('ingested', 0))}"
        f" deduped={data.get('deduped', payload.get('deduped', 0))}"
        f" invalid={data.get('invalid', payload.get('invalid', 0))}\n"
    )
    if payload.get("ok") is not True:
        # A 0-exit subprocess whose payload says ok=false is a failed drain;
        # it must reach the warnings sink, not stderr alone [OBS-08].
        _degrade(
            f"ok={payload.get('ok')}"
            f" invalid={data.get('invalid', payload.get('invalid', 0))}"
            f" processed={data.get('processed', payload.get('processed', 0))}"
        )
    return payload


def maybe_drain_lifecycle_reexec_degrades(
    repo: Path | None = None,
    *,
    warnings: list[str] | None = None,
) -> list[str] | None:
    """Pull re-exec heal degrades into the receipt warnings sink [OBS-08, AGT-10].

    Reads both the entry-module accumulator (same process: heal gave up without
    ``execve``) and ``WORKBAY_LIFECYCLE_REEXEC_DEGRADED`` (parent observations
    carried across re-exec). Consumes both sources exactly once — pops the env
    var and clears the accumulator — so a later lifecycle process (or a
    detached Popen child that inherits ambient env) cannot re-report the same
    cause [RES-03, ARCH-13]. Never raises. When ``warnings`` is provided,
    appends each distinct line so a receipt consumer need not read stderr.
    ``repo`` is unused but kept for call-site parity with sibling reclaimers.

    Each line must start with the typed prefix; at most 20 lines are kept and
    each is truncated to 200 characters so unvalidated ambient text cannot
    reach the receipt unbounded [OBS-08, DATA-01].
    """
    del repo  # signature parity with sibling maybe_* reclaimers

    _prefix = "lifecycle_reexec: degraded: "
    _max_lines = 20
    _max_len = 200

    lines: list[str] = []
    seen: set[str] = set()

    def _add(line: str) -> None:
        if len(lines) >= _max_lines:
            return
        text_line = (line or "").strip()
        if not text_line or text_line in seen:
            return
        if not text_line.startswith(_prefix):
            return
        if len(text_line) > _max_len:
            text_line = text_line[:_max_len]
        seen.add(text_line)
        lines.append(text_line)

    raw = os.environ.get(_REEXEC_DEGRADED_ENV, "") or ""
    if raw:
        for part in raw.splitlines():
            _add(part)

    main_mod = sys.modules.get("__main__")
    if main_mod is not None:
        acc = getattr(main_mod, "_REEXEC_DEGRADED_LINES", None)
        if isinstance(acc, list):
            for item in acc:
                if isinstance(item, str):
                    _add(item)
            # Drain in place so a subsequent call (or a long-lived host that
            # reuses this module) cannot re-surface the same lines [RES-03].
            acc.clear()

    # Consumed exactly once, mirroring the re-exec sentinel pop [RES-03].
    os.environ.pop(_REEXEC_DEGRADED_ENV, None)

    if warnings is not None:
        for line in lines:
            if line not in warnings:
                warnings.append(line)

    return lines or None


def worktree_write_context_argv(repo: Path, *, task_ref: str | None = None) -> list[str]:
    """Thread authoritative per-call actor provenance for projecting writes."""
    argv: list[str] = []
    if task_ref:
        argv.extend(["--task-ref", task_ref])
    branch = resolver.current_branch(repo)
    head = resolver.head_sha(repo)
    if branch:
        argv.extend(["--branch", branch])
    if head:
        argv.extend(["--commit-sha", head])
    return argv


def local_live_handoff_row_exists(repo: Path, task_ref: str) -> bool | None:
    """Return whether ``task_ref`` has a live row in the canonical handoff DB.

    ``False`` when the DB is absent or the row is missing/archived;
    ``None`` when the read fails (caller may fall back to MCP).
    """
    db_path = handoff_db_path(repo)
    try:
        if not db_path.is_file():
            return False
        with closing(connect_handoff_db_readonly(db_path)) as conn:
            row = conn.execute(
                f"SELECT 1 FROM handoff_state WHERE task_ref = ? AND {live_handoff_state_predicate()}",
                (task_ref,),
            ).fetchone()
        return row is not None
    except (OSError, sqlite3.Error):
        return None


def run_subprocess(
    argv: list[str],
    *,
    timeout: float | None = None,
    cwd: str | None = None,
    env: dict[str, str] | None = None,
) -> subprocess.CompletedProcess[str]:
    """Run ``argv`` capturing stdout/stderr; never raises on non-zero.

    ``TimeoutExpired`` plus ``OverflowError``/``ValueError`` from an
    unusable ``timeout`` (``inf``, NaN, too-large) all surface as rc 124
    so a bad budget cannot traceback out of a lifecycle verb.
    """
    try:
        return subprocess.run(
            argv,
            capture_output=True,
            text=True,
            check=False,
            timeout=timeout,
            cwd=cwd,
            env=env,
        )
    except FileNotFoundError:
        return subprocess.CompletedProcess(args=argv, returncode=127, stdout="", stderr=f"command not found: {argv[0]}")
    except (subprocess.TimeoutExpired, OverflowError, ValueError):
        return subprocess.CompletedProcess(args=argv, returncode=124, stdout="", stderr="timed out")


def _parse_positive_finite_timeout(raw: str | None, default: float) -> float:
    """Parse an env timeout; invalid/non-finite/out-of-range values fall back.

    ``subprocess.run`` raises ``OverflowError`` on ``inf`` / too-large
    timeouts and ``ValueError`` on NaN; those must never reach the
    subprocess. Accepted values are ``0 < value < 1_000_000``.
    """
    if not raw:
        return default
    try:
        value = float(raw)
    except ValueError:
        return default
    if math.isfinite(value) and 0 < value < 1_000_000:
        return value
    return default


def handoff_timeout() -> float:
    """Wall-clock budget for a single handoff-CLI subprocess on the projection
    write/replay paths.

    A *hung* (not crashed) handoff CLI is the worst failure mode for an
    integration point (Release It!): with no timeout it never returns, so it
    never becomes the synthetic ``124`` that ``run_subprocess`` raises on
    ``TimeoutExpired`` -> the projection circuit breaker (which keys on
    unreachable returncodes), its half-open probe, and the replay
    ``--max-seconds`` governor can never fire, and a detached auto-drain leaks a
    hung process. Bounding each call converts a hang into ``pending``, which the
    breaker and abort-on-pending already handle. Overridable via
    ``WORKBAY_PROJECTION_HANDOFF_TIMEOUT`` (seconds) for tests; defaults to
    ``DEFAULT_HANDOFF_TIMEOUT``.
    """
    return _parse_positive_finite_timeout(
        os.environ.get("WORKBAY_PROJECTION_HANDOFF_TIMEOUT"),
        DEFAULT_HANDOFF_TIMEOUT,
    )


def handoff_read_timeout() -> float:
    """Wall-clock budget for a read-only handoff-CLI query (e.g. ``handoff-rows``).

    Unlike the write/replay path (:func:`handoff_timeout`), a read query's
    *false-empty* result is a silent correctness hazard, not a mere pending
    write: ``_live_handoff_rows`` degrades a timed-out read to ``[]``, so the
    resolver loses the live task-ref registry and can misresolve a
    ``feature/<base>-fu-<slug>`` branch onto its base. The default stays at
    ``DEFAULT_HANDOFF_TIMEOUT`` so production still bounds a hung CLI, but the
    budget is env-overridable (``WORKBAY_HANDOFF_READ_TIMEOUT``, seconds) so a
    heavyweight console-script cold-start (~2-3s) under parallel test load or a
    warming backend cannot trip the timeout and manufacture a false-empty
    registry. Mirrors the write path's tunability rather than leaving the
    correctness-sensitive read hardcoded.
    """
    return _parse_positive_finite_timeout(
        os.environ.get("WORKBAY_HANDOFF_READ_TIMEOUT"),
        DEFAULT_HANDOFF_TIMEOUT,
    )


def task_reap_timeout() -> float:
    """Wall-clock budget for the whole-registry ``task-reap`` sweep.

    Unlike the write/replay path (:func:`handoff_timeout`) and the
    read-only query path (:func:`handoff_read_timeout`), the reap
    classifier walks every live registry row, so its cost scales with
    registry size. Evidence behind the default (internal):

    * Measured 2026-09-05 on this repository's 214-row registry:
      ``WORKBAY_TASK_REAP_TIMEOUT=600 make task-reap REAP_ARGS=--json``
      took 2m14.56s wall (rc=0; closeable=0, active=105, ambiguous=78,
      reaped=0), i.e. ~0.63 s/row.
    * With the previous 120s default every ``make task-reap`` on that
      registry returned ``{"ok": false, "error": "reap_unavailable",
      "warning": {"reason": "timeout", "exception_type":
      "TimeoutExpired"}}`` with rc 2, and the receipt did not say which
      budget had been used.

    The default is therefore 600s (``DEFAULT_TASK_REAP_TIMEOUT``): ~4.5x
    the measured sweep, so production still bounds a hung CLI without
    racing a healthy sweep on a registry of up to ~950 rows at the
    measured per-row cost. Env-overridable via ``WORKBAY_TASK_REAP_TIMEOUT``
    (seconds) for tests and operators; invalid, empty, non-finite,
    non-positive, or oversized (>= 1_000_000) values fall back to
    ``DEFAULT_TASK_REAP_TIMEOUT``. ``_parse_positive_finite_timeout``'s
    upper bound (1_000_000) does not clamp the default.
    """
    return _parse_positive_finite_timeout(
        os.environ.get("WORKBAY_TASK_REAP_TIMEOUT"),
        DEFAULT_TASK_REAP_TIMEOUT,
    )


def task_reap_timeout_hint(budget_seconds: float) -> str:
    """Operator hint for a timed-out reap sweep [AGT-10, OBS-08].

    Names the env knob and the measured per-row cost so the operator can
    size the budget from the registry row count instead of guessing.
    """
    return (
        f"task-reap sweep exceeded its {budget_seconds:g}s budget "
        f"(WORKBAY_TASK_REAP_TIMEOUT). Measured cost is "
        f"~{TASK_REAP_MEASURED_SECONDS_PER_ROW} s/row "
        f"({TASK_REAP_MEASURED_ROWS}-row registry took "
        f"{TASK_REAP_MEASURED_WALL_SECONDS}s on 2026-09-05); set "
        f"WORKBAY_TASK_REAP_TIMEOUT above rows * "
        f"{TASK_REAP_MEASURED_SECONDS_PER_ROW} seconds and retry."
    )


def handoff_envelope_warning(
    payload: Any,
    warning: ReceiptWarning | None,
    *,
    field: str,
) -> ReceiptWarning | None:
    """Return a warning unless a handoff payload passed the strict envelope gate.

    Callers must run this check before flattening a decoded payload. A valid
    envelope is a dict with the literal boolean ``ok is True`` and no warning;
    missing, truthy-non-boolean, non-dict, or otherwise warned payloads remain
    degraded [OBS-08][AGT-10].
    """
    if warning is not None:
        return warning
    if not isinstance(payload, dict):
        return ReceiptWarning(
            field=field,
            reason="malformed",
            exception_type="UnexpectedPayload",
        )
    if payload.get("ok") is not True:
        return ReceiptWarning(field=field, reason="not_ok")
    return None


def run_checklist_sync(repo: Path, task_ref: str, *, apply: bool = True) -> dict[str, Any]:
    """Best-effort post-step: invoke ``sync-task-plan-checklist`` for ``task_ref``.

    Spawns ``python <lifecycle-pkg> sync-task-plan-checklist --task <ref>
    [--apply] --quiet`` as a subprocess so the sync runs in its own
    interpreter (clean argv, isolated stdout for JSON capture). The
    returned dict is the slim shape suitable for embedding under the
    parent receipt's ``checklist_sync`` key. Never raises — every
    failure path collapses to ``{"ok": False, "warning": "<reason>"}``
    so a malformed plan never blocks a real ``slice-commit`` /
    ``task-finish`` close (internal: failure-as-warning).

    ``apply`` defaults to True (write the ticks) for the persisting callers
    (``slice-commit``, ``finalize-plan``). Pass ``apply=False`` for a
    read-only verify sweep: the returned ``ticked`` then counts boxes that
    *would* flip but ``applied`` stays False and the plan file is untouched.
    ``task-finish`` uses this post-merge so it never writes ticks into a
    worktree it is about to discard (which would silently lose them — the
    persisting sweep must run pre-merge via ``finalize-plan``).
    """
    lifecycle_pkg = Path(__file__).resolve().parent.parent
    argv = [
        sys.executable,
        str(lifecycle_pkg),
        "sync-task-plan-checklist",
        "--task",
        task_ref,
        *(["--apply"] if apply else []),
        "--quiet",
    ]
    try:
        proc = subprocess.run(
            argv,
            cwd=str(repo),
            capture_output=True,
            text=True,
            check=False,
            timeout=30.0,
            env=os.environ.copy(),
        )
    except (OSError, subprocess.SubprocessError) as exc:
        return {"ok": False, "warning": f"sync_invoke_failed: {exc!s}"}
    if not proc.stdout.strip():
        return {
            "ok": False,
            "warning": (f"sync_no_output: rc={proc.returncode} stderr={proc.stderr.strip()[:200]!r}"),
        }
    try:
        payload = json.loads(proc.stdout)
    except (ValueError, json.JSONDecodeError) as exc:
        return {"ok": False, "warning": f"sync_stdout_unparseable: {exc!s}"}
    error = payload.get("error")
    # ``plan_unresolved`` and ``plan_not_found`` are soft-skip states for
    # an auto-fire post-step: the task simply has no plan to sync (e.g.
    # MAINT-* rows that never set ``task_plan_path``, or rows whose
    # stored plan path was moved). Treat them as a no-op so the parent
    # receipt does not surface a spurious warning.
    if error in ("plan_unresolved", "plan_not_found"):
        return {
            "ok": True,
            "ticked": 0,
            "kept": 0,
            "unresolved": 0,
            "already_ticked": 0,
            "applied": False,
            "skipped": error,
            "plan_path": payload.get("plan_path"),
        }
    slim: dict[str, Any] = {
        "ok": bool(payload.get("ok")),
        "ticked": int(payload.get("ticked", 0) or 0),
        "kept": int(payload.get("kept", 0) or 0),
        "unresolved": int(payload.get("unresolved", 0) or 0),
        "already_ticked": int(payload.get("already_ticked", 0) or 0),
        "applied": bool(payload.get("applied", False)),
        "plan_path": payload.get("plan_path"),
        "plan_source": payload.get("plan_source"),
    }
    warning = payload.get("warning") or error
    if warning:
        slim["warning"] = warning
    return slim


def run_handoff_json(
    repo: Path,
    *,
    argv: list[str],
    timeout_seconds: float = DEFAULT_HANDOFF_TIMEOUT,
    field: str = "handoff",
    allow_command_error: bool = False,
) -> tuple[Any | None, ReceiptWarning | None]:
    """Bounded handoff-CLI JSON probe with structural success gating.

    Zero-exit stdout is parsed as JSON. The parsed payload is always
    returned when decoding succeeds so reporting callers keep their data,
    but a non-None :class:`ReceiptWarning` is also returned when the
    payload is not a dict or its ``ok`` key is not True — callers treat
    ``warning is None`` as success, so the warning channel is the
    structural place to surface envelope degradation [OBS-08][ARCH-13].

    Probes that interpret command-level errors may opt in to receiving
    an explicit ``ok: false`` envelope from the CLI's exit-code-1 path.
    Such envelopes still carry a warning.
    """
    try:
        proc = run_handoff_subprocess(repo, handoff_command_argv(repo, *argv), timeout=timeout_seconds)
    except ValueError as exc:
        if getattr(exc, "code", None) not in ("native_runtime_unqualified", "native_runtime_unverified"):
            raise
        return None, ReceiptWarning(field=field, reason="unavailable")
    if proc.returncode == 124:
        return None, ReceiptWarning(
            field=field,
            reason="timeout",
            exception_type="TimeoutExpired",
        )
    command_error = allow_command_error and proc.returncode == 1
    if proc.returncode != 0 and not command_error:
        return None, ReceiptWarning(field=field, reason="unavailable")
    try:
        payload = json.loads(proc.stdout)
    except (ValueError, json.JSONDecodeError):
        return None, ReceiptWarning(
            field=field,
            reason="malformed",
            exception_type="JSONDecodeError",
        )
    if command_error and (not isinstance(payload, dict) or payload.get("ok") is not False):
        return None, ReceiptWarning(field=field, reason="unavailable")
    # Hoist dict + ok gates into the shared helper so every call path
    # degrades loudly rather than reading ok=false as success [OBS-08][ARCH-13].
    if not isinstance(payload, dict):
        return payload, ReceiptWarning(
            field=field,
            reason="malformed",
            exception_type="UnexpectedPayload",
        )
    if payload.get("ok") is not True:
        # Distinct from decode/non-dict "malformed": CLI reported failure [OBS-08].
        return payload, ReceiptWarning(field=field, reason="not_ok")
    return payload, None


def mcp_orchestrator_bin() -> str:
    return os.environ.get(MCP_ORCHESTRATOR_BIN_ENV) or DEFAULT_MCP_ORCHESTRATOR_BIN


def orchestrator_command_argv(repo: Path, *argv: str) -> list[str]:
    workspace = resolver.canonical_workspace_root(repo) or repo
    return [mcp_orchestrator_bin(), "--workspace-root", str(workspace), *argv]


def run_orchestrator_json(
    repo: Path,
    *,
    argv: list[str],
    timeout_seconds: float = DEFAULT_ORCHESTRATOR_TIMEOUT,
    field: str = "orchestrator",
) -> tuple[Any | None, ReceiptWarning | None]:
    """internal: bounded JSON probe for the orchestrator CLI.

    Mirrors :func:`run_handoff_json` exactly so the doctor probe can treat
    both endpoints the same way (timeout-as-warning, non-zero-as-warning,
    JSON-malformed-as-warning, non-dict/ok-not-true-as-warning). Callers
    select the read-only orchestrator subcommand (e.g.
    ``["orchestrator-status"]``) — the helper does not pick one so a
    future cheaper surface stays trivially swappable.
    """
    proc = run_subprocess(orchestrator_command_argv(repo, *argv), timeout=timeout_seconds)
    if proc.returncode == 124:
        return None, ReceiptWarning(
            field=field,
            reason="timeout",
            exception_type="TimeoutExpired",
        )
    if proc.returncode != 0:
        return None, ReceiptWarning(field=field, reason="unavailable")
    try:
        payload = json.loads(proc.stdout)
    except (ValueError, json.JSONDecodeError):
        return None, ReceiptWarning(
            field=field,
            reason="malformed",
            exception_type="JSONDecodeError",
        )
    # Same structural gate as run_handoff_json [OBS-08][ARCH-13].
    if not isinstance(payload, dict):
        return payload, ReceiptWarning(
            field=field,
            reason="malformed",
            exception_type="UnexpectedPayload",
        )
    if payload.get("ok") is not True:
        # Distinct from decode/non-dict "malformed": CLI reported failure [OBS-08].
        return payload, ReceiptWarning(field=field, reason="not_ok")
    return payload, None


def repo_root() -> Path | None:
    """Return ``git rev-parse --show-toplevel`` (cwd-anchored) or None."""
    proc = run_subprocess(["git", "rev-parse", "--show-toplevel"])
    if proc.returncode != 0:
        return None
    return Path(proc.stdout.strip()) if proc.stdout.strip() else None


def find_hooks_dir(root: Path) -> Path | None:
    """Return the hooks directory shared by ``check_main_clean.py`` and
    the lifecycle dirty-main probes, supporting both layouts:

    - monorepo: ``<root>/packages/workbay-system/scripts/hooks``
    - bootstrapped consumer: ``<root>/scripts/hooks``

    The first existing directory wins; ``None`` when neither is present
    so callers can fail soft (degrade to "no dirty paths") rather than
    silently miss the consumer layout and let dirty-main slip past
    close-check / the doctor facet.
    """
    monorepo = root / "packages" / "workbay-system" / "scripts" / "hooks"
    if monorepo.is_dir():
        return monorepo
    consumer = root / "scripts" / "hooks"
    if consumer.is_dir():
        return consumer
    return None


HANDOFF_ROWS_PAGE_LIMIT = 500
HANDOFF_ROWS_MAX_PAGES = 50
HANDOFF_ROWS_RESPONSE_BUDGET_BYTES = 1_000_000


@dataclass(frozen=True)
class HandoffRowsReadResult:
    """Complete handoff-row read, or a typed failure with no partial rows."""

    rows: list[dict[str, Any]]
    failure_kind: (
        Literal[
            "timeout",
            "nonzero_exit",
            "malformed_json",
            "not_ok",
            "unexpected_shape",
            "paging",
            "inconsistent",
            "snapshot_invalidated",
        ]
        | None
    ) = None
    failed_process: subprocess.CompletedProcess[str] | None = None

    @property
    def complete(self) -> bool:
        return self.failure_kind is None


def read_handoff_rows(
    repo: Path,
    statuses: Sequence[str],
    *,
    timeout: float | None,
    runner: Callable[..., subprocess.CompletedProcess[str]] | None = None,
) -> HandoffRowsReadResult:
    """Read all matching handoff rows from the paged CLI.

    Both the current success envelope and the legacy top-level list are
    accepted. Envelopes are followed until ``has_more`` is false; any
    transport, shape, cursor, or page-bound failure discards the accumulated
    rows so consumers can never mistake a partial registry for a complete one.

    ``runner`` keeps callers on their existing subprocess seam. It is called
    with ``(argv, timeout=...)``; when omitted, handoff attribution is injected
    through :func:`run_handoff_subprocess`.
    """
    deadline = time.monotonic() + timeout if timeout is not None else None

    def invoke(argv: list[str], page_timeout: float | None) -> subprocess.CompletedProcess[str]:
        try:
            if runner is not None:
                return runner(argv, timeout=page_timeout)
            return run_handoff_subprocess(repo, argv, timeout=page_timeout)
        except ValueError as exc:
            if getattr(exc, "code", None) not in ("native_runtime_unqualified", "native_runtime_unverified"):
                raise
            return subprocess.CompletedProcess(argv, 127, stdout="", stderr=str(exc))

    try:
        base_argv = handoff_command_argv(
            repo,
            "handoff-rows",
            "--status",
            *statuses,
            "--limit",
            str(HANDOFF_ROWS_PAGE_LIMIT),
            "--response-budget-bytes",
            str(HANDOFF_ROWS_RESPONSE_BUDGET_BYTES),
        )
    except ValueError as exc:
        if getattr(exc, "code", None) not in ("native_runtime_unqualified", "native_runtime_unverified"):
            raise
        proc = subprocess.CompletedProcess([], 127, stdout="", stderr=str(exc))
        return HandoffRowsReadResult([], "nonzero_exit", proc)
    for attempt in range(3):
        all_rows: list[dict[str, Any]] = []
        seen_task_refs: set[str] = set()
        expected_total: int | None = None
        cursor: int | str | None = None
        seen_cursors: set[int | str] = set()

        for page_index in range(HANDOFF_ROWS_MAX_PAGES):
            page_timeout = timeout
            if deadline is not None:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    return HandoffRowsReadResult([], "timeout")
                assert timeout is not None
                page_timeout = min(timeout, remaining)
            argv = list(base_argv)
            if cursor is not None:
                argv.extend(("--next-cursor", str(cursor)))
            proc = invoke(argv, page_timeout)
            if page_index == 0 and proc.returncode == 2 and "unrecognized arguments" in (proc.stderr or "").lower():
                # Older installed CLIs only accept --status and return a bare
                # list. Retry that legacy form once, under the same whole-query
                # deadline, so their complete result remains readable.
                legacy_timeout = timeout
                if deadline is not None:
                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        return HandoffRowsReadResult([], "timeout", proc)
                    assert timeout is not None
                    legacy_timeout = min(timeout, remaining)
                try:
                    legacy_argv = handoff_command_argv(repo, "handoff-rows", "--status", *statuses)
                except ValueError as exc:
                    if getattr(exc, "code", None) not in ("native_runtime_unqualified", "native_runtime_unverified"):
                        raise
                    failed = subprocess.CompletedProcess([], 127, stdout="", stderr=str(exc))
                    return HandoffRowsReadResult([], "nonzero_exit", failed)
                proc = invoke(legacy_argv, legacy_timeout)
                if proc.returncode == 124:
                    return HandoffRowsReadResult([], "timeout", proc)
                if proc.returncode != 0:
                    return HandoffRowsReadResult([], "nonzero_exit", proc)
                try:
                    legacy_payload = json.loads(proc.stdout)
                except (ValueError, json.JSONDecodeError):
                    return HandoffRowsReadResult([], "malformed_json", proc)
                if not isinstance(legacy_payload, list):
                    return HandoffRowsReadResult([], "unexpected_shape", proc)
                return HandoffRowsReadResult([row for row in legacy_payload if isinstance(row, dict)])
            if proc.returncode == 124:
                return HandoffRowsReadResult([], "timeout", proc)
            if proc.returncode != 0:
                return HandoffRowsReadResult([], "nonzero_exit", proc)

            try:
                payload = json.loads(proc.stdout)
            except (ValueError, json.JSONDecodeError):
                return HandoffRowsReadResult([], "malformed_json", proc)

            # Older installed handoff packages emitted a bare list and cannot
            # page. That single response remains a complete result.
            if isinstance(payload, list):
                if page_index != 0:
                    return HandoffRowsReadResult([], "unexpected_shape", proc)
                return HandoffRowsReadResult([row for row in payload if isinstance(row, dict)])
            if not isinstance(payload, dict):
                return HandoffRowsReadResult([], "unexpected_shape", proc)
            if payload.get("ok") is not True:
                failure = "not_ok" if payload.get("ok") is False else "unexpected_shape"
                return HandoffRowsReadResult([], failure, proc)

            data = payload.get("data")
            if not isinstance(data, dict) or not isinstance(data.get("rows"), list):
                return HandoffRowsReadResult([], "unexpected_shape", proc)
            if data.get("snapshot_invalidated") is True:
                break
            page_rows = data["rows"]
            if any(not isinstance(row, dict) for row in page_rows):
                return HandoffRowsReadResult([], "unexpected_shape", proc)

            total_matching = data.get("total_matching")
            if type(total_matching) is not int or total_matching < 0:
                return HandoffRowsReadResult([], "unexpected_shape", proc)
            if expected_total is None:
                expected_total = total_matching
            elif total_matching != expected_total:
                return HandoffRowsReadResult([], "inconsistent", proc)

            for row in page_rows:
                task_ref = row.get("task_ref")
                if isinstance(task_ref, str):
                    if task_ref in seen_task_refs:
                        return HandoffRowsReadResult([], "inconsistent", proc)
                    seen_task_refs.add(task_ref)
            all_rows.extend(page_rows)

            has_more = data.get("has_more")
            if has_more is False:
                if len(all_rows) != expected_total:
                    return HandoffRowsReadResult([], "inconsistent", proc)
                return HandoffRowsReadResult(all_rows)
            if has_more is not True:
                return HandoffRowsReadResult([], "unexpected_shape", proc)

            next_cursor = data.get("next_cursor")
            if (
                not (
                    (type(next_cursor) is int and next_cursor > (cursor if type(cursor) is int else 0))
                    or (isinstance(next_cursor, str) and bool(next_cursor))
                )
                or next_cursor in seen_cursors
            ):
                return HandoffRowsReadResult([], "paging", proc)
            if page_index + 1 >= HANDOFF_ROWS_MAX_PAGES:
                return HandoffRowsReadResult([], "paging", proc)
            seen_cursors.add(next_cursor)
            cursor = next_cursor

        else:
            return HandoffRowsReadResult([], "paging")

    return HandoffRowsReadResult([], "snapshot_invalidated")


def _live_handoff_rows(repo: Path) -> list[dict[str, Any]]:
    """Return live handoff rows from the canonical ``handoff-rows`` CLI.

    Returns an empty list on any failure (CLI missing, non-zero exit,
    malformed JSON, timeout) so callers can degrade without crashing
    lifecycle commands.
    """
    statuses = list(live_active_statuses())
    result = read_handoff_rows(
        repo,
        statuses,
        timeout=handoff_read_timeout(),
    )
    return result.rows if result.complete else []


def _live_task_refs(repo: Path) -> set[str]:
    """Read live registered refs for branch-name resolution.

    An absent or unreadable registry leaves the branch grammar as a fallback.
    """
    db_path = handoff_db_path(repo)
    try:
        if not db_path.is_file():
            return set()
        with closing(connect_handoff_db_readonly(db_path)) as conn:
            rows = conn.execute(f"SELECT task_ref FROM handoff_state WHERE {live_handoff_state_predicate()}")
            return {row[0] for row in rows if isinstance(row[0], str) and row[0]}
    except (OSError, sqlite3.Error):
        return set()


def gather_git_facts(repo: Path) -> GitFacts:
    """Collect branch/head/task-ref/dirty facts shared by read-only handlers.

    Threads the live task-ref registry into the resolver so branches like
    ``feature/<base>-<n>-fu-<slug>`` resolve to the registered follow-up
    ref instead of collapsing onto the base when both are live. See
    internal for the registered-ref selector contract.
    """
    branch = resolver.current_branch(repo) or ""
    known = _live_task_refs(repo)
    return GitFacts(
        branch=branch,
        head=resolver.head_sha(repo) or "",
        derived_task_ref=resolver.derive_task_ref(branch, known_task_refs=known),
        dirty_summary=resolver.dirty_summary(repo),
    )


def emit(receipt: dict[str, Any]) -> None:
    """Write ``receipt`` as a single JSON line to stdout."""
    json.dump(receipt, sys.stdout, sort_keys=False)
    sys.stdout.write("\n")


# ---------------------------------------------------------------------------
# Read-only handoff.db access
#
# Lifecycle readers query the canonical ``handoff.db`` directly with stdlib
# ``sqlite3`` opened ``?mode=ro`` + ``PRAGMA query_only=ON``. No reader
# consults a rendered projection file and no read spawns a handoff CLI.
# ---------------------------------------------------------------------------

HANDOFF_STATE_DIR_ENV = "WORKBAY_HANDOFF_STATE_DIR"
HANDOFF_ACTIVE_TASK_ENV = "WORKBAY_HANDOFF_ACTIVE_TASK"
LANE_ID_ENV = "WORKBAY_LANE_ID"
HANDOFF_DB_FILENAME = "handoff.db"
HANDOFF_DB_READ_TIMEOUT_SECONDS = 1.0
WORKSPACE_SUMMARY_UNREADABLE = "workspace_summary_unreadable"


def live_handoff_state_predicate(column: str = "status") -> str:
    """Active-task ``WHERE`` terms for ``handoff_state``, as literal SQL.

    Never bound parameters: SQLite only uses a partial index when it can prove
    the query predicate implies the index predicate, and the ``handoff_state``
    active-set indexes are declared ``WHERE status != 'done'``. Placeholders
    would degrade the read to ``SCAN handoff_state``. The status list is
    pinned to ``FALLBACK_ACTIVE_STATUSES`` by test.
    """
    return f"{column} != 'done' AND {column} IN ('in_progress', 'review', 'blocked')"


# Mirrors ``idx_worktree_lanes_active_status`` (``WHERE status NOT IN ...``).
_TERMINAL_LANE_STATUS_SQL = "('closed', 'closed_stale', 'merged')"


def handoff_db_path(repo: Path) -> Path:
    """Return the ``handoff.db`` the handoff runtime binds for ``repo``.

    The primary worktree anchors relative ``WORKBAY_HANDOFF_STATE_DIR``
    overrides and the default ``.task-state`` directory, matching the
    handoff runtime's state layout.
    """
    override = os.environ.get(HANDOFF_STATE_DIR_ENV, "").strip()
    state_dir = Path(override).expanduser() if override else Path(".task-state")
    if not state_dir.is_absolute():
        workspace = resolver.canonical_workspace_root(repo) or repo
        state_dir = workspace / state_dir
    return state_dir / HANDOFF_DB_FILENAME


def connect_handoff_db_readonly(
    db_path: Path,
    *,
    timeout: float = HANDOFF_DB_READ_TIMEOUT_SECONDS,
) -> sqlite3.Connection:
    """Open ``db_path`` strictly read-only; the caller owns ``close()``.

    Callers can check for absence first to distinguish missing state from
    a failed read. ``mode=ro`` prevents creation even if the file vanishes
    between the presence check and the open.
    """
    conn = sqlite3.connect(
        f"{db_path.resolve().as_uri()}?mode=ro",
        uri=True,
        timeout=timeout,
    )
    try:
        conn.execute("PRAGMA query_only=ON")
    except sqlite3.Error:
        conn.close()
        raise
    conn.row_factory = sqlite3.Row
    return conn


# ---------------------------------------------------------------------------
# Workspace-summary reader (internal)
#
# Every lifecycle reader derives the workspace summary through
# :func:`derive_workspace_summary_view`, which reads live ``handoff_state``
# rows directly and keeps the explicit ``single`` / ``workspace_ambiguous`` /
# ``none`` / ``unreadable`` shapes instead of branching on table contents itself.
# ---------------------------------------------------------------------------


class WorkspaceSummaryRenderError(RuntimeError):
    """Raised when the requested workspace summary cannot be used."""

    code = "workspace_summary_render_error"
    probe_error: str | None = None


class WorkspaceSummaryUnreadableError(WorkspaceSummaryRenderError):
    """Raised by a caller that requires a readable workspace summary."""

    code = WORKSPACE_SUMMARY_UNREADABLE

    def __init__(self, probe_error: str | None) -> None:
        super().__init__(self.code)
        self.probe_error = probe_error


@dataclass(frozen=True)
class WorkspaceSummaryView:
    """Normalized view of the live workspace summary.

    Field semantics:

    - ``shape``: ``"single"`` (exactly one live row), ``"workspace_ambiguous"``
      (two or more live rows), ``"none"`` (no DB or no live row), or
      ``"unreadable"`` (the database probe failed).
    - ``task_ref``: populated only when ``shape == "single"``.
    - ``active``: the single live task projection when ``shape == "single"``.
    - ``tasks``: live task projections, sorted by ``task_ref``, populated only
      when ``shape == "workspace_ambiguous"``. Empty list otherwise (never
      ``None`` — callers iterate it).
    - ``resolved_task_ref`` / ``tiebreak_*``: the Resolution Rule winner for
      the caller's context. These fields let lifecycle readers distinguish a
      resolver-approved winner from an unresolved multi-task summary.
    - ``probe_error``: diagnostic class and detail for an unreadable view.
    """

    shape: Literal["single", "workspace_ambiguous", "none", "unreadable"]
    task_ref: str | None
    active: dict[str, Any] | None
    tasks: list[dict[str, Any]]
    resolved_task_ref: str | None = None
    tiebreak_note: str | None = None
    tiebreak_candidates: tuple[str, ...] | None = None
    probe_error: str | None = None

    def require_readable(self) -> None:
        if self.shape == "unreadable":
            raise WorkspaceSummaryUnreadableError(self.probe_error)


_NONE_VIEW = WorkspaceSummaryView(
    shape="none",
    task_ref=None,
    active=None,
    tasks=[],
)

_TASK_PROJECTION_COLUMNS: tuple[str, ...] = (
    "task_ref",
    "status",
    "objective",
    "focus",
    "target_branch",
    "target_worktree_path",
    "task_plan_path",
    "revision",
    "updated_at",
)


@dataclass(frozen=True)
class _TaskResolution:
    task_ref: str | None
    tiebreak_note: str | None = None
    tiebreak_candidates: tuple[str, ...] | None = None


def _optional_text(value: object) -> str | None:
    if not isinstance(value, str):
        return None
    stripped = value.strip()
    return stripped or None


def _normalize_path_for_match(raw: str) -> str | None:
    try:
        return os.path.normcase(str(Path(raw).expanduser().resolve()))
    except (OSError, RuntimeError, ValueError):
        return None


def _integration_ref(repo: Path) -> str:
    """``origin/HEAD`` of the primary checkout with ``origin/`` stripped, else ``main``."""
    primary = resolver.canonical_workspace_root(repo) or repo
    proc = run_subprocess(["git", "-C", str(primary), "symbolic-ref", "--short", "-q", "refs/remotes/origin/HEAD"])
    if proc.returncode != 0:
        return "main"
    return (proc.stdout or "").strip().removeprefix("origin/") or "main"


def _is_onmain_maint(task: dict[str, Any], integration_ref: str) -> bool:
    """Resolver demotion filter: a ``MAINT-*`` pass whose target is the integration ref."""
    if not str(task.get("task_ref") or "").startswith("MAINT-"):
        return False
    branch = _optional_text(task.get("target_branch"))
    return branch in {"main", "master", integration_ref, f"origin/{integration_ref}"}


def _tiebreak_resolution(chosen_ref: str, candidates: list[dict[str, Any]]) -> _TaskResolution:
    refs = tuple(sorted(str(candidate.get("task_ref") or "") for candidate in candidates))
    return _TaskResolution(
        task_ref=chosen_ref,
        tiebreak_note=(
            f"ambiguous active task: chose {chosen_ref} (most recent); "
            f"set {HANDOFF_ACTIVE_TASK_ENV} to pin; candidates: {', '.join(refs)}"
        ),
        tiebreak_candidates=refs,
    )


def _resolve_demoted_contention(repo: Path, tasks: list[dict[str, Any]]) -> _TaskResolution | None:
    """Demote on-main ``MAINT-*`` rows from contention without hiding them.

    One non-demoted row wins outright; two or more stay ambiguous (``None``).
    When only demoted rows contend, the most recently updated one wins and the
    choice is reported as a tiebreak, never silently [DATA-14].
    """
    integration_ref = (
        _integration_ref(repo)
        if any(str(task.get("task_ref") or "").startswith("MAINT-") for task in tasks)
        else "main"
    )
    onmain = [task for task in tasks if _is_onmain_maint(task, integration_ref)]
    contention = [task for task in tasks if not _is_onmain_maint(task, integration_ref)]
    if len(contention) == 1:
        return _TaskResolution(task_ref=str(contention[0]["task_ref"]))
    if contention:
        return None
    if len(onmain) == 1:
        return _TaskResolution(task_ref=str(onmain[0]["task_ref"]))
    if onmain:
        chosen = max(
            onmain,
            key=lambda task: (str(task.get("updated_at") or ""), str(task.get("task_ref") or "")),
        )
        return _tiebreak_resolution(str(chosen["task_ref"]), onmain)
    return None


def _lane_bound_task_ref(conn: sqlite3.Connection) -> str | None:
    """Resolution Rule step 2: ``WORKBAY_LANE_ID`` bound to a non-terminal lane.

    The lane's task must hold a live ``handoff_state`` row. An unknown or stale
    lane id falls through to the later steps instead of failing.
    """
    lane_id = os.environ.get(LANE_ID_ENV, "").strip()
    if not lane_id:
        return None
    try:
        row = conn.execute(
            "SELECT wl.task_ref FROM worktree_lanes wl "
            "JOIN handoff_state hs ON hs.task_ref = wl.task_ref "
            f"WHERE wl.lane_id = ? AND wl.status NOT IN {_TERMINAL_LANE_STATUS_SQL} "
            f"AND {live_handoff_state_predicate('hs.status')} "
            "ORDER BY wl.updated_at DESC, wl.id DESC LIMIT 1",
            (lane_id,),
        ).fetchone()
    except sqlite3.OperationalError as exc:
        if str(exc) == "no such table: worktree_lanes":
            # Older databases may lack the orchestration-owned lane table.
            return None
        raise
    if row is None:
        return None
    return _optional_text(row[0])


def _pinned_task_ref(conn: sqlite3.Connection, live_refs: set[str]) -> str | None:
    """Resolution Rule step 2.5: the ``WORKBAY_HANDOFF_ACTIVE_TASK`` pin.

    A pin that names no live row fails closed with the handoff resolver's
    diagnostic; it never degrades to an unpinned guess.
    """
    pinned = os.environ.get(HANDOFF_ACTIVE_TASK_ENV, "").strip()
    if not pinned:
        return None
    if pinned in live_refs:
        return pinned
    row = conn.execute("SELECT status FROM handoff_state WHERE task_ref = ?", (pinned,)).fetchone()
    if row is None:
        raise WorkspaceSummaryRenderError(f"{HANDOFF_ACTIVE_TASK_ENV}={pinned!r} does not match any handoff_state row")
    raise WorkspaceSummaryRenderError(
        f"{HANDOFF_ACTIVE_TASK_ENV}={pinned!r} is not a live active task "
        f"(status={row[0]!r}; expected one of {', '.join(FALLBACK_ACTIVE_STATUSES)})"
    )


def _resolve_by_worktree_path(repo: Path, tasks: list[dict[str, Any]]) -> _TaskResolution | None:
    """Resolution Rule step 3: match ``target_worktree_path`` against cwd, then the workspace root.

    Each tier prefers an exact match over an ancestor match; competing matches
    at one tier go through on-main ``MAINT-*`` demotion and otherwise stay
    ambiguous. With no path match, demotion runs over every live row.
    """
    paths = [str(resolver.canonical_workspace_root(repo) or repo)]
    # The caller's directory may have been removed since the command began.
    with suppress(FileNotFoundError):
        paths.insert(0, os.getcwd())
    tiers: list[str] = []
    for raw in paths:
        normalized = _normalize_path_for_match(raw)
        if normalized is not None and normalized not in tiers:
            tiers.append(normalized)
    targets: list[tuple[dict[str, Any], str]] = []
    for task in tasks:
        raw_target = _optional_text(task.get("target_worktree_path"))
        normalized_target = _normalize_path_for_match(raw_target) if raw_target else None
        if normalized_target is not None:
            targets.append((task, normalized_target))
    for candidate in tiers:
        exact = [task for task, target in targets if candidate == target]
        prefix = [task for task, target in targets if candidate != target and candidate.startswith(target + os.sep)]
        for matches in (exact, prefix):
            if len(matches) == 1:
                return _TaskResolution(task_ref=str(matches[0]["task_ref"]))
            if matches:
                return _resolve_demoted_contention(repo, matches)
    return _resolve_demoted_contention(repo, tasks)


def _resolve_active_task(conn: sqlite3.Connection, repo: Path, tasks: list[dict[str, Any]]) -> _TaskResolution:
    """Client-side four-step Resolution Rule over one read-only snapshot.

    Mirrors the handoff resolver used for implicit-task reads: lane binding,
    operator pin, the unique live row, then worktree-path matching with
    on-main ``MAINT-*`` demotion. Unresolved contention yields no winner and no
    ``updated_at`` guess [DATA-14].
    """
    lane_bound = _lane_bound_task_ref(conn)
    if lane_bound is not None:
        return _TaskResolution(task_ref=lane_bound)
    pinned = _pinned_task_ref(conn, {str(task["task_ref"]) for task in tasks})
    if pinned is not None:
        return _TaskResolution(task_ref=pinned)
    if not tasks:
        return _TaskResolution(task_ref=None)
    if len(tasks) == 1:
        return _TaskResolution(task_ref=str(tasks[0]["task_ref"]))
    return _resolve_by_worktree_path(repo, tasks) or _TaskResolution(task_ref=None)


def _unreadable_workspace_summary(exc: OSError | sqlite3.Error) -> WorkspaceSummaryView:
    error_class = type(exc).__name__
    if isinstance(exc, OSError):
        error_kind = "os_error"
        detail = exc.strerror or str(exc)
    else:
        error_kind = "sqlite_error"
        detail = str(exc)
    print(
        f"workspace_summary: {error_kind} class={error_class} site=derive_workspace_summary_view",
        file=sys.stderr,
    )
    return WorkspaceSummaryView(
        shape="unreadable",
        task_ref=None,
        active=None,
        tasks=[],
        probe_error=f"{error_class}: {detail[:300]}",
    )


def derive_workspace_summary_view(repo: Path) -> WorkspaceSummaryView:
    """Derive the workspace summary from live ``handoff_state`` rows.

    Reads the canonical ``handoff.db`` (see :func:`handoff_db_path`) strictly
    read-only over one snapshot: the live rows use the literal
    :func:`live_handoff_state_predicate` so the read stays on the
    active-set partial index, and ``worktree_lanes`` supplies the
    ``WORKBAY_LANE_ID`` binding for ``resolved_task_ref``.

    A missing database or an empty live set has ``shape="none"``. A failed
    probe has ``shape="unreadable"`` and a diagnostic. An operator pin naming
    no live row raises :class:`WorkspaceSummaryRenderError`.
    """
    db_path = handoff_db_path(repo)
    try:
        try:
            mode = db_path.stat().st_mode
        except FileNotFoundError:
            return _NONE_VIEW
        if not stat.S_ISREG(mode):
            return _unreadable_workspace_summary(OSError("handoff.db path must be a regular file"))
        with closing(connect_handoff_db_readonly(db_path)) as conn:
            # One read transaction: the rows and their resolution share a snapshot.
            conn.execute("BEGIN")
            rows = conn.execute(
                f"SELECT {', '.join(_TASK_PROJECTION_COLUMNS)} FROM handoff_state "
                f"WHERE {live_handoff_state_predicate()} ORDER BY task_ref"
            ).fetchall()
            tasks = [{column: row[column] for column in _TASK_PROJECTION_COLUMNS} for row in rows]
            resolution = _resolve_active_task(conn, repo, tasks)
    except (OSError, sqlite3.Error) as exc:
        return _unreadable_workspace_summary(exc)
    if not tasks:
        return _NONE_VIEW
    if len(tasks) == 1:
        only = tasks[0]
        return WorkspaceSummaryView(
            shape="single",
            task_ref=str(only["task_ref"]),
            active=only,
            tasks=[],
            resolved_task_ref=resolution.task_ref,
            tiebreak_note=resolution.tiebreak_note,
            tiebreak_candidates=resolution.tiebreak_candidates,
        )
    return WorkspaceSummaryView(
        shape="workspace_ambiguous",
        task_ref=None,
        active=None,
        tasks=tasks,
        resolved_task_ref=resolution.task_ref,
        tiebreak_note=resolution.tiebreak_note,
        tiebreak_candidates=resolution.tiebreak_candidates,
    )


_AUTO_DRAIN_MAX_ENTRIES = 50
_AUTO_REAP_STAMP_REL = Path(".task-state") / "auto-reap-stale-maint.stamp"
_AUTO_REAP_BACKOFF_SECONDS = 24 * 60 * 60


def maybe_auto_drain_projection_spool(command: str) -> None:
    """Spawn a detached, budgeted spool drain before most lifecycle commands."""
    if command == "project-events-replay":
        return
    if os.environ.get("WORKBAY_DISABLE_AUTO_DRAIN", "").strip().lower() in {
        "1",
        "true",
        "yes",
    }:
        return
    repo = resolver.repo_root()
    if repo is None:
        return
    from handlers import project_events_replay as replay_mod  # noqa: PLC0415

    if replay_mod.auto_drain_skip_reason(repo) is not None:
        return
    if not replay_mod.has_drainable_spool(repo):
        return
    lifecycle_pkg = Path(__file__).resolve().parent.parent
    try:
        subprocess.Popen(
            [
                sys.executable,
                str(lifecycle_pkg),
                "project-events-replay",
                "--max-entries",
                str(_AUTO_DRAIN_MAX_ENTRIES),
            ],
            cwd=str(repo),
            stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            start_new_session=True,
        )
    except OSError:
        # Best-effort detached drain: a spawn failure (EMFILE, fork-limit,
        # missing interpreter) must never crash the foreground lifecycle
        # command. The spool stays put; the next invocation retries.
        return


_DEAD_LETTER_DRAIN_BACKOFF_SECONDS_DEFAULT = 300.0
_DEAD_LETTER_AUTO_DRAIN_MAX_ENTRIES = 50


def _auto_drain_disabled() -> bool:
    return os.environ.get("WORKBAY_DISABLE_AUTO_DRAIN", "").strip().lower() in {
        "1",
        "true",
        "yes",
    }


def _dead_letter_drain_backoff_seconds() -> float:
    raw = os.environ.get("WORKBAY_DEAD_LETTER_DRAIN_BACKOFF_SECONDS")
    if raw is None:
        return _DEAD_LETTER_DRAIN_BACKOFF_SECONDS_DEFAULT
    try:
        return max(0.0, float(raw))
    except ValueError:
        return _DEAD_LETTER_DRAIN_BACKOFF_SECONDS_DEFAULT


def _task_is_archived(repo: Path, task_ref: str) -> bool:
    """Best-effort: True when ``task_ref`` has an archived snapshot.

    Shells out to the canonical ``archive --operation get`` CLI (the same runtime
    in which the SQLite DB path resolves). Any failure — CLI missing, non-zero
    exit, ``ok:false`` (not archived), malformed JSON — degrades to False so a
    dead-letter entry is replayed normally rather than silently discarded.
    """
    if not task_ref:
        return False
    argv = handoff_command_argv(repo, "archive", "--operation", "get", "--task-ref", task_ref)
    proc = run_handoff_subprocess(repo, argv, timeout=DEFAULT_HANDOFF_TIMEOUT)
    if proc.returncode != 0:
        return False
    try:
        payload = json.loads(proc.stdout)
    except (ValueError, json.JSONDecodeError):
        return False
    return isinstance(payload, dict) and payload.get("ok") is True


def maybe_auto_drain_dead_letter(command: str) -> None:
    """Spawn a detached, backoff-gated dead-letter drain before lifecycle commands.

    Sibling of :func:`maybe_auto_drain_projection_spool` for the dead-letter sink
    (the spool's overflow accumulator, which previously had manual-only replay).
    When the live sink is non-empty OR an orphan drain snapshot exists and the
    backoff window has elapsed, a detached ``project-events-replay
    --drain-dead-letter`` child claims the sink and any orphan snapshots by rename
    (so a concurrent ``dead_letter`` append is never lost), tombstone-discards
    archived-task / unsupported / repeatedly-rejected rows, replays the rest, and
    re-appends any remainder to the LIVE sink so nothing is stranded. All the
    blocking work (archived-task probes, replay subprocesses) runs in the detached
    child; the foreground only checks counters and spawns. Every step is
    best-effort: a failure must never crash the foreground command.
    """
    if command == "project-events-replay":
        return
    if _auto_drain_disabled():
        return
    repo = resolver.repo_root()
    if repo is None:
        return
    import projection_queue  # noqa: PLC0415 -- lazy: mirror the spool sibling

    count, _capped = projection_queue.dead_letter_count(repo)
    orphan, _orphan_capped = projection_queue.dead_letter_orphan_count(repo)
    if count <= 0 and orphan <= 0:
        return
    now = time.time()
    last = projection_queue.read_dead_letter_drain_epoch(repo)
    if last is not None and (now - last) < _dead_letter_drain_backoff_seconds():
        return
    # Stamp the backoff/last-drain state before spawning so a concurrent lifecycle
    # command does not spawn a second overlapping drain before this child runs.
    projection_queue.record_dead_letter_drain(repo, epoch=now)
    lifecycle_pkg = Path(__file__).resolve().parent.parent
    try:
        subprocess.Popen(
            [
                sys.executable,
                str(lifecycle_pkg),
                "project-events-replay",
                "--drain-dead-letter",
                "--max-entries",
                str(_DEAD_LETTER_AUTO_DRAIN_MAX_ENTRIES),
            ],
            cwd=str(repo),
            stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            start_new_session=True,
        )
    except OSError:
        # Best-effort detached drain: a spawn failure must never crash the
        # foreground command. The sink/orphans persist and drain on a later pass.
        return


def maybe_auto_reap_stale_rows(command: str) -> None:
    """Spawn a detached stale-row reap on a coarse maintenance cadence."""
    if command == "task-reap":
        return
    if os.environ.get("WORKBAY_DISABLE_AUTO_REAP", "").strip().lower() in {
        "1",
        "true",
        "yes",
    }:
        return
    repo = resolver.repo_root()
    if repo is None:
        return
    # All linked worktrees reap the same handoff database. Share the
    # daily claim, but keep the child's checkout and proof context intact.
    primary = repo if (repo / ".git").is_dir() else resolver.canonical_workspace_root(repo)
    if primary is None:
        return
    from handlers import project_events_replay as replay_mod  # noqa: PLC0415

    stamp = primary / _AUTO_REAP_STAMP_REL
    try:
        if stamp.exists() and time.time() - stamp.stat().st_mtime < _AUTO_REAP_BACKOFF_SECONDS:
            return
        # Only a cold or expired stamp needs exclusion. Recheck under the
        # nonblocking claim so simultaneous commands cannot both launch.
        with replay_mod._drain_lock(primary, lock_rel=_AUTO_REAP_STAMP_REL.with_suffix(".lock")) as acquired:
            if not acquired:
                return
            now = time.time()
            if stamp.exists() and now - stamp.stat().st_mtime < _AUTO_REAP_BACKOFF_SECONDS:
                return
            stamp.write_text(f"{int(now)}\n", encoding="utf-8")
    except OSError:
        return
    lifecycle_pkg = Path(__file__).resolve().parent.parent
    try:
        subprocess.Popen(
            [
                sys.executable,
                str(lifecycle_pkg),
                "task-reap",
                "--apply",
                "--json",
            ],
            cwd=str(repo),
            stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            start_new_session=True,
        )
    except OSError:
        return
