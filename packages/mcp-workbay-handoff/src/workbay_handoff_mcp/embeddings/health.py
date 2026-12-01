"""Durable reconciliation diagnostics and a bounded, read-only health view."""

from __future__ import annotations

import json
import os
import sqlite3
import threading
import time
from collections.abc import Mapping
from contextlib import closing
from pathlib import Path
from typing import Any, Literal

from workbay_handoff_mcp.bounded_call import run_with_daemon_timeout
from workbay_handoff_mcp.shared_schema import _EMBED_DIRTY_PENDING_SQL, bounded_handoff_read, connect_handoff_db

DEFAULT_STALE_AFTER_MS = 40_000
HEALTH_READ_BUDGET_SECONDS = 1.0
_COVERAGE_SLOT = threading.Lock()
_ANCHOR_ONLY_OWNER_NONCE = "anchor-backfill"

ArtifactState = Literal["verified", "missing", "invalid", "unknown"]
RuntimeState = Literal["ready", "cold", "unavailable", "failed", "unknown"]
CoverageState = Literal["unknown", "complete", "partial", "empty"]
HealthState = Literal["unknown", "ok", "stale", "degraded", "disabled"]


def utc_now_ms() -> int:
    return time.time_ns() // 1_000_000


def pending_dirty_count(conn: sqlite3.Connection) -> int:
    return int(conn.execute(f"SELECT count(*) FROM embed_dirty WHERE {_EMBED_DIRTY_PENDING_SQL}").fetchone()[0])


def embedding_policy_disabled(env: Mapping[str, str]) -> bool:
    truthy = {"1", "true", "yes", "on"}
    return any(
        env.get(key, "").strip().lower() in truthy
        for key in ("WORKBAY_HANDOFF_EMBEDDINGS_DISABLED", "WORKBAY_EMBEDD_DISABLE")
    ) or env.get("WORKBAY_EMBEDD_ENABLE", "").strip().lower() in {"0", "false", "no", "off"}


def coverage_state(coverage: Mapping[str, object]) -> CoverageState:
    if coverage["pending"] is None:
        return "unknown"
    if coverage["total"] == 0:
        return "empty"
    return "partial" if coverage["pending"] else "complete"


def _health_state(
    *, disabled: bool, stale: bool, observed: bool, artifact: str, runtime: str, coverage: str, error: object
) -> HealthState:
    if disabled:
        return "disabled"
    if stale:
        return "stale"
    if artifact in {"missing", "invalid"} or runtime in {"failed", "unavailable"} or error:
        return "degraded"
    if observed and artifact == "verified" and runtime == "ready" and coverage != "unknown":
        return "ok"
    return "unknown"


def record_embed_health(
    conn: sqlite3.Connection,
    *,
    owner: Literal["drain", "reconcile"],
    instance_nonce: str,
    heartbeat_at_ms: int | None = None,
    last_progress_at_ms: int | None = None,
    last_sweep_at_ms: int | None = None,
    counters: Mapping[str, object] | None = None,
    artifact_state: ArtifactState = "unknown",
    runtime_state: RuntimeState = "unknown",
    served_revision: str | None = None,
    coverage_state: CoverageState = "unknown",
    query_eligible: bool = False,
    health_state: HealthState | None = None,
    error_code: str | None = None,
    now_ms: int | None = None,
) -> None:
    """Upsert one owner's observation in the caller's transaction."""
    now = utc_now_ms() if now_ms is None else now_ms
    heartbeat = now if heartbeat_at_ms is None else heartbeat_at_ms
    state = health_state or _health_state(
        disabled=False,
        stale=False,
        observed=True,
        artifact=artifact_state,
        runtime=runtime_state,
        coverage=coverage_state,
        error=error_code,
    )
    conn.execute(
        """INSERT INTO embed_health (
               owner, instance_nonce, heartbeat_at_ms, last_progress_at_ms, last_sweep_at_ms, counters_json,
               artifact_state, runtime_state, served_revision, coverage_state, query_eligible,
               health_state, error_code, updated_at_ms
           ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
           ON CONFLICT(owner) DO UPDATE SET
               instance_nonce = excluded.instance_nonce,
               heartbeat_at_ms = excluded.heartbeat_at_ms,
               last_progress_at_ms = max(
                   COALESCE(embed_health.last_progress_at_ms, excluded.last_progress_at_ms),
                   COALESCE(excluded.last_progress_at_ms, embed_health.last_progress_at_ms)),
               last_sweep_at_ms = max(
                   COALESCE(embed_health.last_sweep_at_ms, excluded.last_sweep_at_ms),
                   COALESCE(excluded.last_sweep_at_ms, embed_health.last_sweep_at_ms)),
               counters_json = CASE
                   WHEN (excluded.last_sweep_at_ms IS NULL
                         OR embed_health.last_sweep_at_ms > excluded.last_sweep_at_ms)
                     AND json_valid(embed_health.counters_json)
                   THEN json_patch(excluded.counters_json, json_object('sweep_coverage',
                       json_extract(embed_health.counters_json, '$.sweep_coverage')))
                   ELSE excluded.counters_json END,
               artifact_state = excluded.artifact_state,
               runtime_state = excluded.runtime_state,
               served_revision = excluded.served_revision,
               coverage_state = excluded.coverage_state,
               query_eligible = excluded.query_eligible,
               health_state = excluded.health_state,
               error_code = excluded.error_code,
               updated_at_ms = excluded.updated_at_ms
           WHERE excluded.updated_at_ms >= embed_health.updated_at_ms""",
        (
            owner,
            instance_nonce,
            heartbeat,
            last_progress_at_ms,
            last_sweep_at_ms,
            json.dumps(dict(counters or {}), sort_keys=True),
            artifact_state,
            runtime_state,
            served_revision,
            coverage_state,
            int(query_eligible),
            state,
            error_code,
            now,
        ),
    )


def record_anchor_backfill_health(
    conn: sqlite3.Connection,
    *,
    stamp: str,
    coverage: Mapping[str, int],
    failures: Mapping[str, int],
    made_progress: bool,
) -> None:
    """Update the anchor observation without replacing concept-worker telemetry."""
    now = utc_now_ms()
    observation = json.dumps(
        {
            "anchor_model_id": stamp,
            "anchor_coverage": dict(coverage),
            "anchor_failure_counts": dict(failures),
            "anchor_observed_at_ms": now,
        },
        sort_keys=True,
    )
    conn.execute(
        """INSERT INTO embed_health (
               owner, instance_nonce, heartbeat_at_ms, counters_json, artifact_state, runtime_state,
               coverage_state, query_eligible, health_state, updated_at_ms,
               anchor_backfill_json, anchor_last_progress_at_ms
           ) VALUES ('reconcile', ?, ?, '{}', 'unknown', 'unknown', 'unknown', 0, 'unknown', ?, ?, ?)
           ON CONFLICT(owner) DO UPDATE SET
               anchor_backfill_json = excluded.anchor_backfill_json,
               anchor_last_progress_at_ms = CASE
                   WHEN (CASE WHEN json_valid(embed_health.anchor_backfill_json)
                              THEN json_extract(embed_health.anchor_backfill_json, '$.anchor_model_id')
                         END) IS NOT ? THEN excluded.anchor_last_progress_at_ms
                   ELSE max(
                       COALESCE(embed_health.anchor_last_progress_at_ms, excluded.anchor_last_progress_at_ms),
                       COALESCE(excluded.anchor_last_progress_at_ms, embed_health.anchor_last_progress_at_ms)
                   ) END""",
        (_ANCHOR_ONLY_OWNER_NONCE, now, now, observation, now if made_progress else None, stamp),
    )


def desired_embedding_identity(env: Mapping[str, str]) -> tuple[str | None, str | None]:
    """Return the configured full revision and the compatible vector index key."""
    try:
        from .provider import _provider_spec

        spec = _provider_spec(env)
        return (spec.revision, spec.model_id) if spec is not None else (None, None)
    except (ImportError, ValueError, OSError):
        return None, None


def configured_artifact_problem(env: Mapping[str, str]) -> str | None:
    """Classify artifact configuration without loading the provider."""
    from .provider import ArtifactSpec, _provider_spec

    try:
        spec = _provider_spec(env)
        if isinstance(spec, ArtifactSpec):
            _ = spec.revision  # Validate the pins as well as the declared paths.
            if not (spec.model_path.is_file() and spec.tokenizer_path.is_file()):
                return "missing"
    except ValueError:
        return "invalid_artifact_pin"
    except OSError:
        return "unreadable"
    return None


def _coverage_counts(coverage: Mapping[str, object]) -> dict[str, object]:
    return {"eligible": coverage["total"], "covered": coverage["current"], "pending": coverage["pending"]}


def read_embed_health(
    db_path: str | Path,
    *,
    now_ms: int | None = None,
    stale_after_ms: int = DEFAULT_STALE_AFTER_MS,
    task_ref: str | None = None,
    env: Mapping[str, str] | None = None,
) -> dict[str, Any]:
    """Read owner liveness and dirty lag before attempting the coverage census."""
    environment = os.environ if env is None else env
    now = utc_now_ms() if now_ms is None else now_ms
    disabled = embedding_policy_disabled(environment)
    desired_revision, model_id = desired_embedding_identity(environment)
    unknown_counts = {"eligible": None, "covered": None, "pending": None}
    result: dict[str, Any] = {
        "status": "unavailable",
        "policy_enabled": not disabled,
        "health_state": "disabled" if disabled else "unknown",
        "coverage_state": "unknown",
        "artifact_state": "unknown",
        "runtime_state": "unknown",
        "dirty_pending_count": None,
        "oldest_dirty_age_ms": None,
        "owners": {},
        "desired_revision": desired_revision,
        "served_revision": None,
        "query_eligible": False,
        "last_sweep_at_ms": None,
        "last_progress_at_ms": None,
        "global_coverage": unknown_counts,
        "anchor_coverage": {**unknown_counts, "skipped_foreign_revision": None},
        "anchor_last_progress_at_ms": None,
        "anchor_failure_counts": {},
        "anchor_model_id": None,
        "anchor_observed_at_ms": None,
        "coverage_source": None,
        "error_code": None,
    }
    if task_ref is not None:
        result["active_task_coverage"] = {"task_ref": task_ref, **unknown_counts}

    def read_metadata(conn: sqlite3.Connection) -> dict[str, Any]:
        conn.execute("BEGIN")
        names = conn.execute(
            "SELECT name FROM sqlite_schema WHERE type = 'table' AND name IN ('embed_health','embed_dirty')"
        ).fetchall()
        if len(names) != 2:
            return {**result, "error_code": "embed_health_schema_unavailable"}
        owners = {row["owner"]: dict(row) for row in conn.execute("SELECT * FROM embed_health ORDER BY owner")}
        for owner in owners.values():
            owner["query_eligible"] = bool(owner["query_eligible"])
            try:
                counters = json.loads(owner["counters_json"])
                if not isinstance(counters, dict):
                    raise ValueError("embedding counters must be an object")
                owner["counters"] = counters
            except (TypeError, ValueError):
                owner["counters"] = {}
                owner["error_code"] = "embed_health_counters_invalid"
        reconcile = owners.get("reconcile", {})
        anchor: dict[str, Any] = {}
        if raw_anchor := reconcile.get("anchor_backfill_json"):
            try:
                observation = json.loads(raw_anchor)
                if not isinstance(observation, dict):
                    raise ValueError("anchor observation must be an object")
                anchor = {
                    key: observation[key]
                    for key in ("anchor_model_id", "anchor_coverage", "anchor_failure_counts", "anchor_observed_at_ms")
                    if key in observation
                }
                anchor["anchor_last_progress_at_ms"] = reconcile.get("anchor_last_progress_at_ms")
            except (TypeError, ValueError):
                anchor["anchor_error_code"] = "embed_health_anchor_observation_invalid"
        pending = pending_dirty_count(conn)
        oldest = conn.execute(
            f"SELECT changed_at_ms FROM embed_dirty WHERE {_EMBED_DIRTY_PENDING_SQL} ORDER BY changed_at_ms LIMIT 1"
        ).fetchone()
        runtime_owner = owners.get("drain") or owners.get("reconcile") or {}
        last_sweep = max(
            (owner["last_sweep_at_ms"] for owner in owners.values() if owner["last_sweep_at_ms"] is not None),
            default=None,
        )
        last_progress = max(
            (owner["last_progress_at_ms"] for owner in owners.values() if owner["last_progress_at_ms"] is not None),
            default=None,
        )
        served = runtime_owner.get("served_revision")
        artifact = runtime_owner.get("artifact_state", "unknown")
        runtime = runtime_owner.get("runtime_state", "unknown")
        error = next((owner["error_code"] for owner in owners.values() if owner["error_code"]), None)
        return {
            **result,
            **anchor,
            "status": "available",
            "owners": owners,
            "dirty_pending_count": pending,
            "oldest_dirty_age_ms": max(0, now - oldest[0]) if oldest is not None else None,
            "last_sweep_at_ms": last_sweep,
            "last_progress_at_ms": last_progress,
            "served_revision": served,
            "artifact_state": artifact,
            "runtime_state": runtime,
            "error_code": error,
        }

    deadline = time.monotonic() + HEALTH_READ_BUDGET_SECONDS
    try:
        if not Path(db_path).is_file():
            return {**result, "error_code": "database_missing"}
        resolved = bounded_handoff_read(db_path, read_metadata, deadline=deadline)
    except TimeoutError:
        return {**result, "error_code": "embed_health_read_deadline"}
    except (sqlite3.Error, OSError, ImportError):
        return {**result, "error_code": "embed_health_read_unavailable"}
    if resolved["status"] != "available":
        return resolved
    owners = resolved["owners"]
    runtime_owner = owners.get("drain") or owners.get("reconcile") or {}
    served = resolved["served_revision"]
    if resolved["last_sweep_at_ms"] is not None:
        counters = owners.get("reconcile", {}).get("counters", {})
        census_model = counters.get("model_id")
        index_key = model_id or (census_model if isinstance(census_model, str) else served)
        dim = counters.get("dim")
        expected_dim = dim if isinstance(dim, int) and index_key == census_model else None
        cancel_census = threading.Event()

        def read_coverage() -> tuple[dict[str, object], dict[str, object] | None]:
            from .store import concept_embedding_coverage

            # Coverage gets its own slot so an expired census cannot occupy
            # the reader used for liveness and backlog on subsequent calls.
            if not _COVERAGE_SLOT.acquire(blocking=False):
                raise TimeoutError("coverage census worker occupied")
            try:
                with closing(connect_handoff_db(db_path, read_only=True, deadline=deadline)) as conn:
                    conn.set_progress_handler(lambda: int(time.monotonic() >= deadline), 1000)
                    conn.execute("BEGIN")
                    measured = concept_embedding_coverage(conn, index_key, expected_dim=expected_dim, cancel=cancel_census)
                    task = (
                        concept_embedding_coverage(
                            conn, index_key, task_ref=task_ref, expected_dim=expected_dim, cancel=cancel_census,
                        )
                        if task_ref is not None else None
                    )
                    return measured, task
            finally:
                _COVERAGE_SLOT.release()

        coverage_error = None
        try:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise TimeoutError("coverage census deadline exhausted")
            measured, measured_task = run_with_daemon_timeout(read_coverage, timeout_seconds=remaining)
        except TimeoutError:
            cancel_census.set()
            coverage_error = "coverage_census_deadline"
        except (sqlite3.Error, OSError, ImportError):
            coverage_error = (
                "coverage_census_deadline" if time.monotonic() >= deadline else "coverage_census_unavailable"
            )
        else:
            resolved["coverage_state"] = coverage_state(measured)
            resolved["global_coverage"] = _coverage_counts(measured)
            resolved["coverage_source"] = "live"
            if measured_task is not None:
                resolved["active_task_coverage"] = {"task_ref": task_ref, **_coverage_counts(measured_task)}
        if coverage_error is not None:
            resolved["coverage_error"] = coverage_error
            resolved["error_code"] = resolved["error_code"] or coverage_error
            last_counts = counters.get("sweep_coverage")
            if (
                isinstance(last_counts, dict)
                and last_counts.get("model_id") == index_key
                and all(type(last_counts.get(key)) is int for key in ("total", "current", "pending"))
            ):
                resolved["coverage_state"] = coverage_state(last_counts)
                resolved["global_coverage"] = _coverage_counts(last_counts)
                resolved["coverage_source"] = "last_sweep"
    if desired_revision is not None and served is not None and served != desired_revision:
        resolved["error_code"] = "served_revision_mismatch"
    state = _health_state(
        disabled=disabled,
        stale=any(
            now - owner["heartbeat_at_ms"] > stale_after_ms
            for owner in owners.values()
            if owner["instance_nonce"] != _ANCHOR_ONLY_OWNER_NONCE
        ),
        observed=bool(served),
        artifact=resolved["artifact_state"],
        runtime=resolved["runtime_state"],
        coverage=resolved["coverage_state"],
        error=resolved["error_code"],
    )
    resolved["health_state"] = state
    resolved["query_eligible"] = state == "ok" and runtime_owner.get("query_eligible", False)
    return resolved
