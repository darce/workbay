#!/usr/bin/env python3
"""Non-reporting lane execution primitive: render prompt, run Codex, write structured result.

This module is the reusable inner step for both human ``make lane-run`` and the
autonomous worker daemon.  It does NOT record anything to MCP or trigger handoff
side-effects -- callers decide what to do with the result file.
"""

from __future__ import annotations

import argparse
import importlib
import importlib.util
import json
import logging
import os
import sqlite3
import subprocess
import sys
import tempfile
from pathlib import Path
from typing import Any, Callable

logger = logging.getLogger(__name__)

SCRIPT_DIR = Path(__file__).resolve().parent


def _orchestration_import(modname: str) -> Any:
    """Load a sibling orchestration module without shadowing the package copy.

    This file is both ``workbay_orchestrator_mcp.orchestration.lane_exec`` and a
    bare script. Script mode (and ``spec_from_file_location`` loads) have no
    ``__package__`` and need ``SCRIPT_DIR`` on ``sys.path``. Package imports
    must not insert that path or use bare names: tests already put this
    directory on ``sys.path``, and ``import lane_test_cmd`` then creates a
    second module object whose sentinels/functions are not the ones
    ``lanes.upsert_worktree_lane`` patches.
    """
    if __package__:
        return importlib.import_module(f".{modname}", __package__)
    if str(SCRIPT_DIR) not in sys.path:
        sys.path.insert(0, str(SCRIPT_DIR))
    return importlib.import_module(modname)


_env = _orchestration_import("_env")
WORKER_REASONING_EFFORT_CHOICES = _env.WORKER_REASONING_EFFORT_CHOICES
apply_backend_runtime_hints = _env.apply_backend_runtime_hints
pythonpath_env = _env.pythonpath_env
resolve_lane_python = _env.resolve_lane_python

_backend_registry = _orchestration_import("backend_registry")
backend_supports_adapter_timeout_bounds = _backend_registry.backend_supports_adapter_timeout_bounds
backend_supports_token_budget_cycle_bounds = _backend_registry.backend_supports_token_budget_cycle_bounds
get_adapter = _backend_registry.get_adapter
get_backend_choices = _backend_registry.get_backend_choices
validate_backend = _backend_registry.validate_backend

_bootstrap_mod = _orchestration_import("bootstrap_lane")
bootstrap_lane = _bootstrap_mod._bootstrap
format_missing_lane_manifest_error = _bootstrap_mod.format_missing_lane_manifest_error

_lane_jail = _orchestration_import("lane_jail")
build_jail_prefix = _lane_jail.build_jail_prefix

_lane_manifest = _orchestration_import("lane_manifest")
get_lane_config = _lane_manifest.get_lane_config

_lane_routing = _orchestration_import("lane_routing")
RoutingQuad = _lane_routing.RoutingQuad
normalize_speed = _lane_routing.normalize_speed
resolve_routing_quad = _lane_routing.resolve_routing_quad

_lane_test_cmd = _orchestration_import("lane_test_cmd")
lane_row_test_cmd_read_failure = _lane_test_cmd.lane_row_test_cmd_read_failure

BACKEND_CHOICES = get_backend_choices()


class LaneExecError(RuntimeError):
    """Execution failure annotated with whether the lane agent was jailed."""

    def __init__(self, message: str, *, jailed: bool, cause: BaseException | None = None) -> None:
        super().__init__(message)
        self.jailed = jailed
        source = cause if cause is not None else self.__cause__
        outcome = getattr(source, "outcome", None) if source is not None else None
        degenerate_reason = getattr(source, "degenerate_reason", None) if source is not None else None
        self.outcome = outcome if isinstance(outcome, str) and outcome.strip() else None
        self.degenerate_reason = (
            degenerate_reason if isinstance(degenerate_reason, str) and degenerate_reason.strip() else None
        )


def _execute_path_max_turns(adapter: Any, backend_name: str) -> int | None:
    """Cap the constructed adapter will enforce at execute time (F2).

    Derived from the live adapter so Codex CLI defaults, Cursor's
    timeout-derived bound, and Grok/Claude ``max_turns`` share one source
    with ``adapter.execute(max_turns=...)``.
    """
    from workbay_orchestrator_mcp.orchestration.adapters.remote_exec import (  # noqa: PLC0415
        positive_max_turns,
    )

    if backend_supports_adapter_timeout_bounds(backend_name):
        from workbay_orchestrator_mcp.orchestration.adapters.cursor_cli import (  # noqa: PLC0415
            timeout_derived_max_turns,
        )

        return timeout_derived_max_turns(getattr(adapter, "timeout", None))
    return positive_max_turns(getattr(adapter, "max_turns", None))


def _load_artifact_index_runtime() -> tuple[Any, Any] | None:
    if importlib.util.find_spec("workbay_handoff_mcp") is None:
        return None
    from workbay_handoff_mcp import artifact_index  # noqa: PLC0415
    from workbay_handoff_mcp.config import RuntimeConfig  # noqa: PLC0415

    return artifact_index, RuntimeConfig


# ---------------------------------------------------------------------------
# Prompt / schema helpers
# ---------------------------------------------------------------------------


def _render_prompt(
    *,
    orchestrator_root: Path,
    task_ref: str,
    lane_id: str,
    worktree_path: Path,
    backend: str | None = None,
) -> tuple[str, dict[str, Any]]:
    """Call ``lane_prompt.py`` and return ``(rendered_prompt, context_utilization_metrics)``."""
    cmd = [
        resolve_lane_python(orchestrator_root),
        str(SCRIPT_DIR / "lane_prompt.py"),
        "--orchestrator-root",
        str(orchestrator_root),
        "--task-ref",
        task_ref,
        "--lane-id",
        lane_id,
        "--worktree-path",
        str(worktree_path),
    ]
    if backend:
        cmd.extend(["--backend", backend])
    env = pythonpath_env(orchestrator_root, task_ref=task_ref, lane_id=lane_id)
    completed = subprocess.run(cmd, capture_output=True, text=True, check=False, env=env)
    if completed.returncode != 0:
        raise RuntimeError(f"lane_prompt.py failed (exit {completed.returncode}):\n{completed.stderr.strip()}")
    ctx_metrics: dict[str, Any] = {}
    for line in completed.stderr.splitlines():
        line = line.strip()
        if not line:
            continue
        try:
            parsed = json.loads(line)
            if isinstance(parsed, dict) and "context_utilization" in parsed:
                ctx_metrics = parsed["context_utilization"]
                break
        except (json.JSONDecodeError, ValueError):
            pass
    return completed.stdout, ctx_metrics


_VALID_HANDOFF_ACTIONS = ("merge_ready", "needs_guidance")


def _validate_lane_result_payload(payload: dict[str, Any]) -> dict[str, Any]:
    """Validate a structured lane-worker payload against the lane-result contract.

    Mirrors the JSON Schema in ``lane_result._schema()``. Used by the
    workbay-codex-bridge contract test to assert that bridge-produced
    payloads still satisfy what the orchestrator's lane-result pipeline
    expects, without requiring jsonschema as a runtime dependency.

    Before rejecting empty worker prose, defer to receiver-envelope
    degeneracy so a proving one-turn counted-zero stub is typed
    ``DegenerateHandoffError`` rather than a generic schema error
    (ENG01R3RV-001). Attempted results and documents without a proving
    envelope still take the hard empty-prose rejection (CARD-07 / OBS-08).
    """
    required = ("handoff_action", "summary", "details", "tests_run", "blockers")
    for key in required:
        if key not in payload:
            raise RuntimeError(f"Lane result missing required key '{key}'.")
    if payload["handoff_action"] not in _VALID_HANDOFF_ACTIONS:
        raise RuntimeError(
            f"Lane result 'handoff_action' must be one of {list(_VALID_HANDOFF_ACTIONS)}, "
            f"got {payload['handoff_action']!r}."
        )
    from workbay_orchestrator_mcp.orchestration.lane_result import (  # noqa: PLC0415
        _raise_if_envelope_proves_degenerate,
    )

    _raise_if_envelope_proves_degenerate(payload)
    for text_key in ("summary", "details"):
        value = payload[text_key]
        if not isinstance(value, str) or not value.strip():
            raise RuntimeError(f"Lane result '{text_key}' must be a non-empty string.")
    for list_key in ("tests_run", "blockers"):
        value = payload[list_key]
        if not isinstance(value, list) or not all(isinstance(item, str) for item in value):
            raise RuntimeError(f"Lane result '{list_key}' must be a list of strings.")
    return payload


def _render_schema(orchestrator_root: Path) -> str:
    """Call ``lane_result.py schema`` and return the JSON string."""
    cmd = [
        resolve_lane_python(orchestrator_root),
        str(SCRIPT_DIR / "lane_result.py"),
        "schema",
    ]
    completed = subprocess.run(cmd, capture_output=True, text=True, check=False)
    if completed.returncode != 0:
        raise RuntimeError(f"lane_result.py schema failed (exit {completed.returncode}):\n{completed.stderr.strip()}")
    return completed.stdout


_HANDOFF_INSTRUCTIONS = """
When you finish, do not run `make lane-handoff` or `make lane-report` yourself.
Return a single JSON object that matches the provided output schema.

Set `handoff_action` to:
- `merge_ready` only if you produced lane-owned code changes that are ready for orchestrator review
- `needs_guidance` if you were blocked, verification was blocked, permissions/sandbox prevented progress, or the assigned issue already appears resolved and now needs orchestrator review instead of new lane code
"""


# ---------------------------------------------------------------------------
# Prompt augmentation for fix cycles
# ---------------------------------------------------------------------------


def build_fix_prompt(base_prompt: str, findings: list[dict[str, Any]]) -> str:
    """Augment a base lane prompt with review findings for a fix cycle."""
    if not findings:
        return base_prompt

    lines = [base_prompt.rstrip(), "", "--- REVIEW FINDINGS TO FIX ---", ""]
    for f in findings:
        severity = f.get("severity", "unknown").upper()
        category = f.get("category", "")
        file_path = f.get("file_path", "")
        desc = f.get("description", "")
        fix = f.get("fix", "")
        loc = file_path
        if isinstance(f.get("line_start"), int):
            loc = f"{file_path}:{f['line_start']}"
        lines.append(f"- [{severity}] [{category}] {loc}: {desc}")
        if fix:
            lines.append(f"  Fix: {fix}")

    lines.extend(
        [
            "",
            "Address each finding above. After fixing, return a JSON result per the output schema.",
        ]
    )
    return "\n".join(lines)


# ---------------------------------------------------------------------------
# Subprocess execution with heartbeats
# ---------------------------------------------------------------------------


def _tail_text(text: str | bytes, *, limit: int = 240) -> str:
    if isinstance(text, bytes):
        text = text.decode("utf-8", errors="replace")
    value = " ".join(line.strip() for line in text.splitlines() if line.strip())
    if len(value) <= limit:
        return value
    return value[: limit - 3] + "..."


def _run_lane_preflight(
    *,
    orchestrator_root: Path,
    task_ref: str,
    lane_id: str,
    worktree_path: Path,
    env: dict[str, str],
) -> dict[str, Any]:
    try:
        lane_config = get_lane_config(task_ref, lane_id, orchestrator_root=str(orchestrator_root)) or {}
    except FileNotFoundError:
        return {"ok": True, "commands": [], "capability_tags": []}
    commands = [str(item).strip() for item in lane_config.get("preflight_commands", []) if str(item).strip()]
    capability_tags = [str(item).strip() for item in lane_config.get("capability_tags", []) if str(item).strip()]
    if not commands:
        return {"ok": True, "commands": [], "capability_tags": capability_tags}

    failures: list[dict[str, Any]] = []
    for command in commands:
        completed = subprocess.run(
            ["/bin/bash", "-lc", command],
            cwd=worktree_path,
            capture_output=True,
            text=True,
            check=False,
            env=env,
        )
        if completed.returncode == 0:
            continue
        failures.append(
            {
                "command": command,
                "exit_code": completed.returncode,
                "stderr_tail": _tail_text(completed.stderr or ""),
                "stdout_tail": _tail_text(completed.stdout or ""),
            }
        )

    return {
        "ok": not failures,
        "commands": commands,
        "capability_tags": capability_tags,
        "failures": failures,
        "failure_summary": str(lane_config.get("preflight_failure_summary") or "").strip(),
        "failure_details": str(lane_config.get("preflight_failure_details") or "").strip(),
    }


def _preflight_failure_payload(
    *,
    lane_id: str,
    preflight: dict[str, Any],
) -> dict[str, Any]:
    commands = [str(item) for item in preflight.get("commands", []) if str(item).strip()]
    capability_tags = [str(item) for item in preflight.get("capability_tags", []) if str(item).strip()]
    failures = [item for item in preflight.get("failures", []) if isinstance(item, dict)]
    summary = str(preflight.get("failure_summary") or "").strip()
    if not summary:
        summary = f"Lane preflight failed for {lane_id}; required local capabilities are unavailable."

    default_detail = (
        f"The lane requires local capabilities ({', '.join(capability_tags)}) before execution."
        if capability_tags
        else "The lane requires local prerequisites before execution."
    )
    detail_lines = [str(preflight.get("failure_details") or "").strip() or default_detail, "", "Preflight failures:"]
    blockers: list[str] = []
    for failure in failures:
        command = str(failure.get("command") or "").strip()
        stderr_tail = str(failure.get("stderr_tail") or "").strip()
        stdout_tail = str(failure.get("stdout_tail") or "").strip()
        exit_code = failure.get("exit_code")
        reason = stderr_tail or stdout_tail or f"exit {exit_code}"
        detail_lines.append(f"- `{command}` -> {reason}")
        blockers.append(f"`{command}` failed: {reason}")

    if not blockers:
        blockers.append("Lane preflight failed before execution.")

    return {
        "handoff_action": "needs_guidance",
        "summary": summary,
        "details": "\n".join(detail_lines).strip(),
        "tests_run": commands,
        "blockers": blockers,
    }


# ---------------------------------------------------------------------------
# ---------------------------------------------------------------------------
# Scope-violation helpers
# ---------------------------------------------------------------------------


def _matches_any_owned_path(file_path: str, owned_paths: list[str]) -> bool:
    """Return True if file_path falls under one of the owned glob patterns."""
    import fnmatch

    normalized = file_path.lstrip("/")
    for pattern in owned_paths:
        pat = pattern.rstrip("/")
        # Direct prefix match (handles "apps/foo/**" style)
        stripped = pat.rstrip("*").rstrip("/")
        prefix = stripped.lstrip("/")
        if prefix and (normalized.startswith(prefix + "/") or normalized == prefix):
            return True
        if fnmatch.fnmatch(normalized, pat):
            return True
    return False


def _check_scope_violations(
    worktree_path: Path,
    owned_paths: list[str],
) -> list[str]:
    """Return paths that were modified outside the lane's owned_paths.

    Uses ``git diff --name-only`` (staged + unstaged) and ``git ls-files --others``
    so newly created untracked files are also checked.
    """
    if not owned_paths:
        # No owned_paths defined; skip violation check.
        return []
    changed: list[str] = []
    for git_args in (
        ["git", "-C", str(worktree_path), "diff", "--name-only", "HEAD"],
        ["git", "-C", str(worktree_path), "ls-files", "--others", "--exclude-standard"],
    ):
        try:
            out = subprocess.run(git_args, capture_output=True, text=True, check=False, timeout=15)
            for line in (out.stdout or "").splitlines():
                f = line.strip()
                if f:
                    changed.append(f)
        except (subprocess.TimeoutExpired, OSError):
            pass
    violations = [f for f in sorted(set(changed)) if not _matches_any_owned_path(f, owned_paths)]
    return violations


def _get_effective_owned_paths(
    task_ref: str,
    lane_id: str,
    owned_paths: list[str],
    orchestrator_root: Path,
) -> list[str]:
    """Return owned_paths, optionally overridden by an MCP lane message artifact.

    Looks for the most recent ``orchestrator_to_worker`` lane message that carries
    an ``owned_paths_override`` artifact.  Falls back to the manifest list.
    """
    try:
        import subprocess as _sp

        cmd = [
            sys.executable,
            str(SCRIPT_DIR / "lane_activity.py"),
            "--orchestrator-root",
            str(orchestrator_root),
            "--task-ref",
            task_ref,
            "--lane-id",
            lane_id,
            "--format",
            "json",
        ]
        result = _sp.run(cmd, capture_output=True, text=True, check=False, timeout=10)
        if result.returncode == 0 and result.stdout.strip():
            activity = json.loads(result.stdout)
            messages = activity.get("messages") or []
            for msg in reversed(messages):
                if not isinstance(msg, dict):
                    continue
                if msg.get("direction") != "orchestrator_to_worker":
                    continue
                payload = msg.get("payload")
                if isinstance(payload, dict):
                    override = payload.get("owned_paths_override")
                    if isinstance(override, list) and override:
                        return [str(p) for p in override if str(p).strip()]
                artifacts = msg.get("artifacts")
                if isinstance(artifacts, list):
                    for art in artifacts:
                        # MCP normalizer preserves string items; parse JSON-encoded overrides
                        if isinstance(art, str):
                            try:
                                art = json.loads(art)
                            except (json.JSONDecodeError, ValueError):
                                continue
                        if isinstance(art, dict) and art.get("type") == "owned_paths_override":
                            paths = art.get("paths")
                            if isinstance(paths, list) and paths:
                                return [str(p) for p in paths if str(p).strip()]
    except Exception:  # noqa: BLE001
        pass
    return owned_paths


# Artifact helpers
# ---------------------------------------------------------------------------

_ARTIFACT_INLINE_CHARS = 500


def _compress_large_result_details(
    result_data: dict[str, Any],
    *,
    task_ref: str,
    lane_id: str,
    orchestrator_root: Path,
) -> dict[str, Any]:
    """Index large ``details`` fields and replace inline body with an artifact ref.

    When a result's ``details`` field exceeds the threshold bytes, the full text
    is indexed into the sidecar FTS5 cache and the inline body is replaced with a
    compact excerpt plus a ``details_artifact_ref`` field so callers can retrieve
    the full content on demand.  Non-fatal; returns the original dict on any error.
    """
    artifact_runtime = _load_artifact_index_runtime()
    if artifact_runtime is None:
        return result_data
    artifact_index, artifact_runtime_config = artifact_runtime
    details = result_data.get("details") or ""
    if not isinstance(details, str):
        return result_data
    try:
        art_config = artifact_runtime_config.for_repo(orchestrator_root)
        artifact_db_path = art_config.artifact_db_path
        min_bytes = art_config.artifact_index_min_bytes
        min_lines = art_config.artifact_index_min_lines
    except Exception:  # noqa: BLE001
        artifact_db_path = orchestrator_root / ".task-state" / "mcp-artifacts.db"
        min_bytes = 4096
        min_lines = 80
    if len(details.encode("utf-8")) < min_bytes:
        return result_data
    source_label = f"{lane_id}-exec-details"
    try:
        index_result = artifact_index.maybe_record_artifact(
            task_ref=task_ref,
            lane_id=lane_id,
            app_root=None,
            source_kind="execution-output",
            source_label=source_label,
            content_type="text/plain",
            summary=f"Execution details for lane {lane_id}",
            content=details,
            artifact_db_path=artifact_db_path,
            min_bytes=min_bytes,
            min_lines=min_lines,
        )
        if index_result is not None:
            source_id = index_result["source_id"]
            inline = details[:_ARTIFACT_INLINE_CHARS].rstrip()
            if len(details) > _ARTIFACT_INLINE_CHARS:
                inline += f"\n... [truncated — full output indexed as artifact:{source_id}]"
            return {**result_data, "details": inline, "details_artifact_ref": source_id}
    except Exception:  # noqa: BLE001
        pass
    return result_data


# Result-path helpers (durable lane-state spool with TMPDIR fallback)
# ---------------------------------------------------------------------------


def _lane_state_dir(orchestrator_root: Path) -> Path:
    """Return the orchestrator lane-state directory (sibling of status JSON files)."""
    return Path(orchestrator_root) / ".task-state"


def _spool_file_prefix(lane_id: str) -> str:
    """Filesystem-safe prefix for lane-exec result files (lane ids may contain '/')."""
    safe_lane = "".join(ch if ch.isalnum() or ch in "-_." else "-" for ch in lane_id) or "lane"
    return f"lane-exec-{safe_lane}-"


def _temp_output_path(*, lane_id: str) -> Path:
    """Volatile TMPDIR spool (fallback when durable write is unavailable)."""
    fd, name = tempfile.mkstemp(suffix=".json", prefix=_spool_file_prefix(lane_id))
    os.close(fd)
    return Path(name)


def _durable_output_path(*, orchestrator_root: Path, lane_id: str) -> Path:
    """Create an empty result file under the durable lane-state directory."""
    state_dir = _lane_state_dir(orchestrator_root)
    state_dir.mkdir(parents=True, exist_ok=True)
    fd, name = tempfile.mkstemp(
        suffix=".json",
        prefix=_spool_file_prefix(lane_id),
        dir=str(state_dir),
    )
    os.close(fd)
    return Path(name)


def _resolve_result_output_path(
    *,
    orchestrator_root: Path,
    lane_id: str,
    output_path: Path | None,
) -> tuple[Path, bool]:
    """Resolve where to write the lane exec result.

    Prefer an explicit ``output_path``, else a durable file under the lane state
    directory (``.task-state``). If the durable write cannot be prepared, fall
    back to process TMPDIR and flag the fallback for the envelope.
    """
    if output_path is not None:
        return Path(output_path), False
    try:
        return _durable_output_path(orchestrator_root=orchestrator_root, lane_id=lane_id), False
    except Exception:  # noqa: BLE001 - any durable failure falls back to TMPDIR
        return _temp_output_path(lane_id=lane_id), True


def _stamp_result_path_fields(
    payload: dict[str, Any],
    *,
    result_path: Path,
    tmpdir_fallback: bool,
) -> dict[str, Any]:
    """Surface a stable, machine-readable result location on the envelope."""
    stamped = dict(payload)
    stamped["result_path"] = str(result_path)
    stamped["result_path_tmpdir_fallback"] = bool(tmpdir_fallback)
    return stamped


def _write_result_envelope(
    out: Path,
    payload: dict[str, Any],
    *,
    tmpdir_fallback: bool,
) -> Path:
    """Write the structured result JSON with path fields stamped on the envelope."""
    stamped = _stamp_result_path_fields(
        payload,
        result_path=out,
        tmpdir_fallback=tmpdir_fallback,
    )
    out.write_text(json.dumps(stamped, indent=2))
    return out


# ---------------------------------------------------------------------------
# Core execution
# ---------------------------------------------------------------------------


def _lane_row_test_cmd(orchestrator_root: Path, task_ref: str, lane_id: str) -> tuple[Any, dict[str, Any] | None]:
    """Read ``worktree_lanes.test_cmd`` or return a fail-closed typed failure.

    Same list-lanes read as ``worker_daemon._fetch_mcp_lane_params``. Kept here
    so the lane-exec route can pass the row value as ``lane_test_cmd`` even
    when the downstream ``test_cmd`` carrier is empty.

    Every read failure returns an empty row value so adapter arbitration omits
    a leftover carrier, plus a typed note for the result envelope.
    """
    try:
        from workbay_handoff_mcp import api  # noqa: PLC0415
        from workbay_handoff_mcp.config import RuntimeConfig  # noqa: PLC0415
        from workbay_handoff_mcp.runtime import get_runtime_config, reset_runtime_config  # noqa: PLC0415

        from workbay_orchestrator_mcp.lanes import manage_worktree_lane  # noqa: PLC0415

        try:
            prior_runtime = get_runtime_config()
        except RuntimeError:
            prior_runtime = None
        try:
            api.configure_runtime(RuntimeConfig.for_repo(orchestrator_root))
            data = manage_worktree_lane(operation="list", task_ref=task_ref, status="all")
            if not isinstance(data, dict) or not data.get("ok"):
                error = (
                    data.get("error", "lane list returned not ok") if isinstance(data, dict) else "invalid lane list"
                )
                return None, lane_row_test_cmd_read_failure(
                    task_ref=task_ref, lane_id=lane_id, cause="list_not_ok", error=error
                )
            for lane in data.get("lanes", []):
                if lane.get("lane_id") == lane_id:
                    return lane.get("test_cmd"), None
            return None, lane_row_test_cmd_read_failure(
                task_ref=task_ref, lane_id=lane_id, cause="missing_lane", error="lane row not found"
            )
        finally:
            if prior_runtime is not None:
                api.configure_runtime(prior_runtime)
            else:
                reset_runtime_config()
    except (
        ImportError,
        FileNotFoundError,
        KeyError,
        OSError,
        TypeError,
        ValueError,
        json.JSONDecodeError,
        sqlite3.Error,
    ) as exc:
        logger.warning("lane row test_cmd unavailable for %s/%s: %s", task_ref, lane_id, exc)
        return None, lane_row_test_cmd_read_failure(task_ref=task_ref, lane_id=lane_id, error=exc)


def run_lane_exec(
    *,
    orchestrator_root: Path,
    task_ref: str,
    lane_id: str,
    session: str,
    worktree_path: Path,
    output_path: Path | None = None,
    backend: str = "codex-cli",
    session_mode: str = "fresh_turn",
    reasoning_effort: str | None = None,
    speed: str | None = None,
    model: str | None = None,
    tier: str | None = None,
    routing_row: dict[str, Any] | None = None,
    codex_bin: str | None = None,
    codex_args: list[str] | None = None,
    grok_bin: str | None = None,
    grok_args: list[str] | None = None,
    adapter_max_turns: int | None = None,
    adapter_timeout: int | None = None,
    # Grok-family adapter constructor fields retained for programmatic callers.
    grok_max_turns: int | None = None,
    grok_timeout: int | None = None,
    prompt_override: str | None = None,
    test_cmd: str | None = None,
    heartbeat_interval: int = 20,
    progress_callback: Callable[..., None] | None = None,
    dry_run: bool = False,
    decision_ts: int | None = None,
    capability_receipt_id: str | None = None,
    capability_config_digest: str | None = None,
    pass_id: str | None = None,
    dispatch_id: str | None = None,
    # Total lifecycle deadline (remote_phase_budget.RemotePhaseBudget) for a
    # pass that authorized a smaller model clock in adapter_timeout. None keeps
    # the established contract: adapter_timeout bounds the whole job.
    remote_phase_budget: Any = None,
    # Pass-engine opt-in (worker_daemon._execute_phase when
    # _is_detached_pass_begin holds): a detached turn only submits its job and
    # returns remote_job_pending for the engine to resume. False keeps the
    # collecting run_detached path every other detached caller gets.
    detached_pass_begin: bool = False,
) -> Path:
    """Run Codex for a lane and write a structured result file.

    Returns the path to the result JSON file.  Does NOT trigger any MCP
    recording or handoff side-effects.
    """
    # 1. Load manifest for overrides
    lane_cfg = get_lane_config(task_ref, lane_id, orchestrator_root=str(orchestrator_root)) or {}

    from workbay_orchestrator_mcp.orchestration.codex_lane_config import CODEX_MODEL_TIERS  # noqa: PLC0415

    # Worker cycles pass the atomic row snapshot. Direct legacy callers may
    # still supply individual keyword overrides; the resolver owns even that
    # compatibility merge so selection semantics do not drift between fields.
    caller = None if routing_row is not None else RoutingQuad(backend, model, reasoning_effort, speed, tier)
    resolved_routing = resolve_routing_quad(
        caller=caller,
        row=routing_row,
        manifest_entry=lane_cfg,
        tier_table=CODEX_MODEL_TIERS,
        profile=RoutingQuad(backend=backend),
        allow_partial_caller=routing_row is None,
    )
    backend_name = resolved_routing.backend or backend
    backend_name = validate_backend(backend_name)
    # harm2: pin-honor path must re-check execution_mode on the executing
    # backend (same semantics as review_runner) so a stale/absent pin under
    # remote_only cannot execute a local turn.
    from workbay_orchestrator_mcp.orchestration.offload_profiles import (  # noqa: PLC0415
        resolve_offload_backend_for_execution_mode,
    )

    _, _remote_err = resolve_offload_backend_for_execution_mode(backend_name, repo_root=worktree_path)
    if _remote_err is not None:
        raise RuntimeError(_remote_err)

    model_name = resolved_routing.model
    reasoning_effort = resolved_routing.effort
    speed = normalize_speed(backend_name, resolved_routing.speed)

    env = pythonpath_env(orchestrator_root, task_ref=task_ref, lane_id=lane_id)
    apply_backend_runtime_hints(
        env,
        reasoning_effort=reasoning_effort,
        model=model_name,
        session_mode=session_mode,
        backend=backend_name,
    )

    if not dry_run:
        # implementation note S3 [OBS-08]: fail named before bootstrap when the lane
        # manifest entry is missing (stdout from bootstrap is often swallowed).
        try:
            if get_lane_config(task_ref, lane_id, orchestrator_root=str(orchestrator_root)) is None:
                raise RuntimeError(format_missing_lane_manifest_error(task_ref, lane_id))
        except FileNotFoundError:
            raise RuntimeError(format_missing_lane_manifest_error(task_ref, lane_id)) from None

        bootstrap_result = bootstrap_lane(
            orchestrator_root=orchestrator_root,
            task_ref=task_ref,
            lane_id=lane_id,
            worktree_path=worktree_path,
            backend=backend_name,
            # Thread the effective model so the grok config-env attribution
            # identity is derived from the ACTUAL model, not a hardcoded default
            # (s5-a-006 / s6-a-003).
            model=model_name,
        )
        if bootstrap_result != 0:
            # Re-check missing-manifest so a race/stale read still surfaces the
            # named operator fix instead of bare exit-code-1.
            try:
                still_missing = get_lane_config(task_ref, lane_id, orchestrator_root=str(orchestrator_root)) is None
            except FileNotFoundError:
                still_missing = True
            if still_missing:
                raise RuntimeError(format_missing_lane_manifest_error(task_ref, lane_id))
            raise RuntimeError(f"lane bootstrap failed for {lane_id} with exit code {bootstrap_result}")

        preflight = _run_lane_preflight(
            orchestrator_root=orchestrator_root,
            task_ref=task_ref,
            lane_id=lane_id,
            worktree_path=worktree_path,
            env=env,
        )
        if not preflight.get("ok", True):
            out, tmpdir_fallback = _resolve_result_output_path(
                orchestrator_root=orchestrator_root,
                lane_id=lane_id,
                output_path=output_path,
            )
            _write_result_envelope(
                out,
                _preflight_failure_payload(lane_id=lane_id, preflight=preflight),
                tmpdir_fallback=tmpdir_fallback,
            )
            return out

    # Build prompt
    ctx_metrics: dict[str, Any] = {}
    if prompt_override:
        prompt_text = prompt_override
    else:
        prompt_text, ctx_metrics = _render_prompt(
            orchestrator_root=orchestrator_root,
            task_ref=task_ref,
            lane_id=lane_id,
            worktree_path=worktree_path,
            backend=backend_name,
        )
    prompt_text += _HANDOFF_INSTRUCTIONS

    # Build schema
    schema_text = _render_schema(orchestrator_root)

    if dry_run:
        result: dict[str, Any] = {
            "dry_run": True,
            "backend": backend_name,
            "model": model_name,
            "reasoning_effort": reasoning_effort,
            "speed": speed,
            "tier": resolved_routing.tier,
            "handoff_action": "merge_ready",
            "summary": f"Dry-run lane execution for {lane_id}.",
            "details": "No codex exec was run; this is a simulated structured result.",
            "tests_run": [],
            "blockers": [],
            "prompt": prompt_text,
            "schema": json.loads(schema_text),
        }
        out, tmpdir_fallback = _resolve_result_output_path(
            orchestrator_root=orchestrator_root,
            lane_id=lane_id,
            output_path=output_path,
        )
        _write_result_envelope(out, result, tmpdir_fallback=tmpdir_fallback)
        return out

    # Get adapter and execute. Adapter ctor kwargs are per-backend: passing
    # codex_bin/codex_args to a non-codex CLI adapter (e.g. claude-code, grok-cli)
    # is a TypeError at construction (§0 latent bug), so route by backend.
    # Grok-family backends (capability-gated) also accept derived cycle bounds so
    # RemoteExecAdapter / GrokCliAdapter do not silently fall back to defaults
    # (0144 S5a / [RES-02]).
    # Routing note: supports_token_budget_cycle_bounds implies the grok CTOR
    # kwargs (grok_bin/grok_args/max_turns/timeout). A backend bounded by wall
    # clock alone declares supports_adapter_timeout_bounds instead and takes the
    # branch below, which passes `timeout` and nothing else — so it is never
    # handed grok kwargs it cannot accept.
    adapter_kwargs: dict[str, Any] = {}
    if backend_name == "codex-cli":
        adapter_kwargs = {"codex_bin": codex_bin, "codex_args": codex_args}
    elif backend_supports_token_budget_cycle_bounds(backend_name):
        adapter_kwargs = {"grok_bin": grok_bin, "grok_args": grok_args}
        cycle_max_turns = grok_max_turns if grok_max_turns is not None else adapter_max_turns
        cycle_timeout = grok_timeout if grok_timeout is not None else adapter_timeout
        if cycle_max_turns is not None:
            adapter_kwargs["max_turns"] = cycle_max_turns
        if cycle_timeout is not None:
            adapter_kwargs["timeout"] = cycle_timeout
    elif backend_supports_adapter_timeout_bounds(backend_name):
        # Wall-clock-only family: pass the derived bound and NOTHING else.
        # Without this branch the timeout was derived and advertised but never
        # applied, so the adapter silently used its ctor default.
        if adapter_timeout is not None:
            adapter_kwargs = {"timeout": adapter_timeout}
    adapter = get_adapter(backend_name, **adapter_kwargs)
    execute_max_turns = _execute_path_max_turns(adapter, backend_name)

    # Lane write-jail (implementation note / adoption C). Call-site inventory finding
    # PLAN0084-AN-003: NONE of the subprocess.run sites in lane_exec.py or
    # worker_daemon.py spawn the coding agent -- they run lane_prompt.py /
    # lane_result.py / git / make (all AUXILIARY). The real agent process is the
    # CLI subprocess launched inside adapter.execute() (adapters/*_cli.py). So the
    # jail is gated HERE (where the manifest grants + worktree + primary repo root
    # are known) and threaded into the adapter as an argv prefix it prepends ahead
    # of its binary. build_jail_prefix fail-opens to [] (unjailed) off-darwin,
    # without sandbox-exec, when the opt-in env WORKBAY_LANE_JAIL=1 is not set
    # (the jail is opt-in), or when grants are absent.
    jail_prefix = build_jail_prefix(
        grants=lane_cfg.get("grants"),
        worktree_root=worktree_path,
        primary_repo_root=orchestrator_root,
        env=env,
    )
    jail_capable = bool(getattr(adapter, "supports_jail", False))
    if jail_prefix and not jail_capable:
        print(
            f"lane jail: backend {backend_name!r} does not support jail_argv_prefix; running unjailed.",
            file=sys.stderr,
        )
        jail_prefix = []

    jailed = bool(jail_prefix and jail_capable)
    row_read_note: dict[str, Any] | None = None
    try:
        lane_test_cmd, row_read_note = _lane_row_test_cmd(orchestrator_root, task_ref, lane_id)
        result = adapter.execute(
            prompt=prompt_text,
            schema=json.loads(schema_text),
            worktree_path=worktree_path,
            model=model_name,
            reasoning_effort=reasoning_effort,
            speed=speed,
            session_mode=session_mode,
            env=env,
            heartbeat_interval=heartbeat_interval,
            progress_callback=progress_callback,
            jail_argv_prefix=jail_prefix,
            # Off-box backends (grok-remote) run this self-verify on the VM and
            # return it on off_box_self_verify; on-box adapters ignore the kwarg.
            test_cmd=test_cmd,
            # Producer for the adapter recovery keyword (one read site in
            # remote_exec.resolve_dispatch_test_cmd). Do not fold the row
            # into test_cmd here — that would hide a falsy carrier.
            lane_test_cmd=lane_test_cmd,
            task_ref=task_ref,
            lane_id=lane_id,
            orchestrator_root=orchestrator_root,
            # implementation note S1.3: per-cycle decision_ts for pre_spawn. Adapters that
            # do not know the keyword accept it via **kwargs; None is fail-open.
            decision_ts=decision_ts,
            # Remote capability evidence is explicit at the worker → adapter
            # boundary. The key is present even when absent so a managed remote
            # worker cannot silently use ambient WORKBAY_CAPABILITY_RECEIPT_ID.
            capability_receipt_id=capability_receipt_id,
            capability_config_digest=capability_config_digest,
            pass_id=pass_id,
            dispatch_id=dispatch_id,
            # F2: the cap this execute path enforces (Codex CLI flag, Cursor
            # timeout-derived bound, Grok/Claude max_turns). Same value the
            # adapter stamps and the handoff argv later advertises.
            max_turns=execute_max_turns,
            # Remaining-at-spawn is computed by the adapter from this deadline;
            # absent, execute keeps its pre-existing keyword shape.
            **({"remote_phase_budget": remote_phase_budget} if remote_phase_budget is not None else {}),
            **({"detached_pass_begin": True} if detached_pass_begin else {}),
        )
    except Exception as exc:  # noqa: BLE001 - annotate for daemon telemetry
        raise LaneExecError(str(exc), jailed=jailed, cause=exc) from exc

    out, tmpdir_fallback = _resolve_result_output_path(
        orchestrator_root=orchestrator_root,
        lane_id=lane_id,
        output_path=output_path,
    )
    result_payload = result.to_dict() if hasattr(result, "to_dict") else result
    if not isinstance(result_payload, dict):
        result_payload = {"value": result_payload}

    # Patch result JSON with context_utilization and scope violations in one pass
    result_data = dict(result_payload)
    result_data["jailed"] = jailed
    if ctx_metrics:
        result_data["context_utilization"] = ctx_metrics
    # Scope violation check: flag files modified outside owned_paths
    owned_paths_manifest = [str(item) for item in lane_cfg.get("owned_paths", []) if str(item).strip()]
    effective_paths = _get_effective_owned_paths(
        task_ref,
        lane_id,
        owned_paths=owned_paths_manifest,
        orchestrator_root=orchestrator_root,
    )
    violations = _check_scope_violations(worktree_path, owned_paths=effective_paths)
    if violations:
        result_data["scope_violation"] = True
        result_data["scope_violations"] = violations
    if row_read_note:
        warnings = list(result_data.get("warnings") or [])
        warnings.append(dict(row_read_note))
        result_data["warnings"] = warnings
    # Compress large details fields: index via FTS5 sidecar and replace inline body
    result_data = _compress_large_result_details(
        result_data,
        task_ref=task_ref,
        lane_id=lane_id,
        orchestrator_root=orchestrator_root,
    )
    _write_result_envelope(out, result_data, tmpdir_fallback=tmpdir_fallback)

    return out


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------


def _parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Non-reporting lane execution: render prompt, run Codex, write result."
    )
    parser.add_argument("--orchestrator-root", required=True)
    parser.add_argument("--task-ref", required=True)
    parser.add_argument("--lane-id", required=True)
    parser.add_argument("--session", required=True)
    parser.add_argument("--worktree-path", required=True)
    parser.add_argument("--output-path", help="Where to write the result JSON. Defaults to a temp file.")
    parser.add_argument(
        "--backend", default="codex-cli", choices=BACKEND_CHOICES, help="Execution backend to use (default: codex-cli)."
    )
    parser.add_argument(
        "--reasoning-effort",
        choices=WORKER_REASONING_EFFORT_CHOICES,
        help="Optional reasoning effort hint for codex-subagent turns.",
    )
    parser.add_argument("--model", help="Explicit model to use.")
    parser.add_argument("--speed", choices=("standard", "fast"), help="Codex service speed.")
    parser.add_argument("--tier", choices=("senior", "junior"), help="Model tier selector.")
    parser.add_argument("--codex-bin", help="Explicit path to the codex binary.")
    parser.add_argument("--codex-args", help="Extra args for codex exec (space-separated).")
    parser.add_argument("--grok-bin", help="Explicit path to the grok binary.")
    parser.add_argument("--grok-args", help="Extra args for grok exec (space-separated).")
    parser.add_argument(
        "--adapter-max-turns",
        "--grok-max-turns",
        dest="adapter_max_turns",
        type=int,
        default=None,
        help="Per-invocation adapter turn cap (default: adapter/backend default; --grok-max-turns is deprecated).",
    )
    parser.add_argument(
        "--adapter-timeout",
        "--grok-timeout",
        dest="adapter_timeout",
        type=int,
        default=None,
        help="Per-invocation adapter wall-clock timeout seconds (default: adapter/backend default; --grok-timeout is deprecated).",
    )
    parser.add_argument("--prompt-file", help="Override the lane prompt with contents of this file.")
    parser.add_argument("--capability-receipt-id", default=None, help="Explicit capability receipt for remote turns.")
    parser.add_argument(
        "--capability-config-digest", default=None, help="Worker configuration digest bound to the receipt."
    )
    parser.add_argument("--pass-id", default=None, help="Pass identity bound to the capability receipt.")
    parser.add_argument("--dispatch-id", default=None, help="Dispatch identity bound to the capability receipt.")
    parser.add_argument("--dry-run", action="store_true", help="Print prompt/schema without running Codex.")
    return parser.parse_args()


def main() -> int:
    args = _parse_args()

    orchestrator_root = Path(args.orchestrator_root).expanduser().resolve()
    worktree_path = Path(args.worktree_path).expanduser().resolve()
    output_path = Path(args.output_path).expanduser().resolve() if args.output_path else None
    codex_args = args.codex_args.split() if args.codex_args else None
    grok_args = args.grok_args.split() if args.grok_args else None

    prompt_override = None
    if args.prompt_file:
        prompt_override = Path(args.prompt_file).expanduser().resolve().read_text()

    result_path = run_lane_exec(
        orchestrator_root=orchestrator_root,
        task_ref=args.task_ref,
        lane_id=args.lane_id,
        session=args.session,
        worktree_path=worktree_path,
        output_path=output_path,
        backend=args.backend,
        reasoning_effort=args.reasoning_effort,
        model=args.model,
        speed=args.speed,
        tier=args.tier,
        codex_bin=args.codex_bin,
        codex_args=codex_args,
        grok_bin=args.grok_bin,
        grok_args=grok_args,
        adapter_max_turns=args.adapter_max_turns,
        adapter_timeout=args.adapter_timeout,
        prompt_override=prompt_override,
        capability_receipt_id=args.capability_receipt_id,
        capability_config_digest=args.capability_config_digest,
        pass_id=args.pass_id,
        dispatch_id=args.dispatch_id,
        dry_run=args.dry_run,
    )

    print(json.dumps({"ok": True, "result_path": str(result_path)}, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
