"""shared_schema.py — Handoff database schema, migrations, and connection bootstrap.

Extracted from _shared.py (implementation note of internal, task plan internal-shared-module-extraction-task-plan).

Ownership:
- Ledger-owned DDL: handoff_state, decisions, blockers, next_actions, verified_tests,
  test_traces, review_findings, task_archives, review_runs, FTS virtual tables,
  triggers, indexes.
- Orchestration-owned DDL (currently bootstrapped here because internal moved the Python
  orchestration code but did not relocate the DDL):
  worktree_lanes, worker_reports, lane_messages, plan_cursors, turn_metrics, lane_prep_metrics.
    TODO(internal-followon): Move orchestration-owned DDL to mcp-workbay-orchestrator bootstrap.

State-owner write gate (internal):
- ``_get_db_connection`` arms ``_TrackedConnection`` with ``RuntimeConfig.state_dir``
  after opening the database. Once per writing transaction, while the connection
  holds RESERVED and is in a transaction, ``state_owner.check_owner`` runs in
  Python and rolls back on refusal.
- Armed connections deny mutations of ``main.state_owner`` in the SQLite
  authorizer, return :class:`_TrackedCursor` from ``execute`` / ``executemany`` /
  ``executescript``, and restrict ``cursor(factory)`` to ``_TrackedCursor`` results.
- Not covered in this lane (closed by a follow-on lane before the move):
  ``sqlite3.Cursor(conn)`` or ``sqlite3.Connection.execute(conn, ...)`` called
  on purpose, replacing the authorizer, ``PRAGMA writable_schema``, statements
  in autocommit mode and DDL outside a transaction, a whole transaction inside
  one ``executescript`` (with its own ``COMMIT``), connections opened directly
  instead of through ``_get_db_connection``, and schema migration at open.
"""

from __future__ import annotations

import contextvars
import hashlib
import json
import logging
import os
import sqlite3
import threading
import time
import weakref
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from enum import StrEnum
from pathlib import Path
from typing import TypeVar, cast
from urllib.parse import parse_qs, unquote

from workbay_protocol import resolve_env_alias

from . import lane_close_evidence
from .embeddings.sources import (
    CONCEPT_BACKFILL_SOURCES,
    CONCEPT_ENTITY_KINDS,
    TAXONOMY_TOMBSTONE_ASSIGNMENTS,
    archive_text_sql,
)
from .lane_status_edges import LANE_STATUS_EDGE_DIGEST, LANE_STATUS_EDGES
from .review_findings_retention import (  # noqa: F401
    DEFAULT_REVIEW_FINDINGS_ARCHIVE_RETENTION_DAYS,
    REVIEW_FINDINGS_ARCHIVE_BATCH_LIMIT,
    REVIEW_FINDINGS_ARCHIVE_OPERATOR_VACUUM_SQL,
    TERMINAL_REVIEW_FINDING_STATUSES,
    archive_terminal_review_findings,
)
from .runtime import get_runtime_config
from .sqlite_lock_errors import is_lock_contention_error

_log = logging.getLogger("workbay_handoff_mcp")

# RESERVED-window duration budget (finding 14268 / COMBREV-R1-F5). Observation
# only: never gates, never raises into the write path ([OBS-08], [RES-06]).
# Default 2.0s: healthy handoff writes are sub-100ms; multi-second RESERVED holds
# are the freeze-class signal this complements the hold-path barrier for.
# Override with WORKBAY_HANDOFF_RESERVED_WINDOW_BUDGET_SECONDS.
_RESERVED_WINDOW_BUDGET_DEFAULT_S = 2.0
# In-process counter for tests / process diagnostics (no DB writes).
reserved_window_over_budget_count = 0


def _reserved_window_budget_seconds() -> float:
    """Return the RESERVED-window duration budget in seconds.

    Override with ``WORKBAY_HANDOFF_RESERVED_WINDOW_BUDGET_SECONDS``. A
    non-positive or unparseable value falls back to the default so a bad env
    can never disable the observation.
    """
    raw = resolve_env_alias(
        "WORKBAY_HANDOFF_RESERVED_WINDOW_BUDGET_SECONDS",
        default="",
    ).strip()
    if not raw:
        return _RESERVED_WINDOW_BUDGET_DEFAULT_S
    try:
        value = float(raw)
    except ValueError:
        return _RESERVED_WINDOW_BUDGET_DEFAULT_S
    return value if value > 0 else _RESERVED_WINDOW_BUDGET_DEFAULT_S


def _observe_reserved_window_over_budget(elapsed_s: float, budget_s: float) -> None:
    """Emit one non-gating over-budget observation (logging + in-process counter).

    Must never raise into the write path; callers wrap this in a broad except.
    """
    global reserved_window_over_budget_count
    reserved_window_over_budget_count += 1
    _log.warning(
        "RESERVED write-lock window exceeded budget: elapsed=%.3fs budget=%.3fs "
        "(observation only; does not refuse the write) [OBS-08]",
        elapsed_s,
        budget_s,
    )


class SchemaVersionMismatchError(RuntimeError):
    """Typed refusal when the DB reader floor exceeds this package ([OBS-08]).

    Live migration under a running server produced undefined behavior (T15).
    ``PRAGMA user_version`` is the minimum compatible reader version (compat
    floor), not the true schema version. After bootstrap, refuse only when the
    stamped floor is above this package's ``HANDOFF_SCHEMA_VERSION``; mismatches
    name both versions and the remedy instead of proceeding.
    """

    error_code = "schema_version_mismatch"

    def __init__(self, db_version: int, package_version: int) -> None:
        self.db_version = int(db_version)
        self.package_version = int(package_version)
        if self.db_version < self.package_version:
            remedy = (
                "run the handoff migrator / `mcp-workbay-handoff init-state` "
                "(or reopen after upgrade) so the DB is migrated, then restart the server"
            )
        else:
            remedy = (
                "upgrade the package (or restart the server with a package whose "
                "HANDOFF_SCHEMA_VERSION is at least the DB floor); a newer DB "
                "must not be served by an older package"
            )
        self.remedy = remedy
        super().__init__(
            f"schema_version_mismatch: db user_version={self.db_version} "
            f"package HANDOFF_SCHEMA_VERSION={self.package_version}; remedy: {remedy}"
        )

    def as_data(self) -> dict[str, object]:
        return {
            "error": str(self),
            "error_code": self.error_code,
            "db_version": self.db_version,
            "package_version": self.package_version,
            "remedy": self.remedy,
        }


# Schema version sentinel that gates the warm-start migration path.
# True version is recorded in ``schema_meta``; ``PRAGMA user_version`` is the
# reader floor (see MIN_COMPATIBLE_READER_VERSION).
#
# !!! MANDATORY MAINTENANCE RULE !!!
# Whenever you add a new migration step to _apply_handoff_migrations() (e.g.
# an `ALTER TABLE ... ADD COLUMN ...`), you MUST bump this integer in the
# same commit. Failure to bump it is a SILENT bug: the new migration will
# never run on any database that was bootstrapped under the previous
# version, because `_handoff_schema_bootstrapped()` short-circuits as soon
# as the true schema version (schema_meta, else user_version fallback) is
# >= HANDOFF_SCHEMA_VERSION. Also decide whether the bump is additive or
# breaking for MIN_COMPATIBLE_READER_VERSION (see that constant's rule).
#
# If the new column is referenced unconditionally in INSERT/UPDATE statements,
# you MUST also register it in `_HANDOFF_REQUIRED_COLUMNS` in the same
# commit. Otherwise a same-version incomplete stamp can bypass self-heal.
#
# How the bump propagates the migration:
#   1. _get_db_connection() opens the DB.
#   2. _handoff_schema_bootstrapped() reads the true schema version via
#      handoff_schema_version(). If it is strictly less than
#      HANDOFF_SCHEMA_VERSION, the function returns False even though the
#      tables already exist.
#   3. The bootstrap branch in _open_db_connection() then calls
#      `_bootstrap_handoff_schema(conn)`, which — inside one
#      `BEGIN IMMEDIATE` transaction — re-applies HANDOFF_SCHEMA_SQL
#      statement-by-statement (safe — every CREATE uses `IF NOT EXISTS`),
#      runs `_apply_handoff_migrations(conn)` (idempotent — column adds via
#      `_add_column_if_missing`, other steps use `if not _has_column(...)` /
#      `IF NOT EXISTS`), writes schema_meta.schema_version then stamps
#      user_version to MIN_COMPATIBLE_READER_VERSION as the last statement,
#      and COMMITs. On lock contention the transaction rolls back and the
#      version stays unstamped so the next open retries (implementation note D1).
#
# Regression coverage for this rule lives in
# tests/test_schema_migrations.py — see test_warm_start_migration_runs_when_version_bumped.
#
# History:
#   v1 — initial schema
#   v2 — first wave of column additions (lane_id, model/model_label, etc.)
#   v3 — adds handoff_state.target_worktree_path (originally landed without
#        a version bump, which silently broke `set_handoff_state` on every
#        already-bootstrapped DB until internal fixed it).
#   v4 — adds touched_files task-level file-touch ledger.
#   v5 — re-keys handoff_state by task_ref while retaining id=1 as the
#        current-task sentinel so multiple active task rows can coexist.
#   v6 — adds test_traces for raw verification output archival.
#   v7 — adds handoff_state.task_plan_path so active task plans are
#        first-class structured metadata (repo-relative path, resolved
#        against target_worktree_path at read time) instead of being
#        inferred from freeform `focus` prose. Enables root-visible
#        task-plan discovery without switching the root worktree.
#   v8 — adds session_compactions as the durable cross-harness compaction
#        ledger for structured session summaries.
#   v9 — adds repo_instances plus terminal_guard_events as the durable
#        terminal telemetry ledger foundation.
#   v10 — adds compaction_settings (internal) as the durable runtime
#         disable store for the internal custom-compaction surface. One row
#         per (scope_kind, task_ref); the workspace-default row is the
#         singleton with task_ref NULL, enforced via the unique index on
#         (scope_kind, COALESCE(task_ref,'')).
#   v11 — internal: adds the two-anchor finding lifecycle columns to
#         review_findings (resolved_on_branch_at_commit / _ref / _at_ts
#         and integrated_at_commit / _ref / _at_ts), expands the status
#         CHECK constraint to permit 'resolved_on_branch' and 'integrated',
#         and adds handoff_state.last_observed_integration_sha to debounce
#         the opportunistic integrate-reconcile trigger.
#   v12 — internal (implementation note): adds agent_errors as the durable
#         agent-side error telemetry ledger (error_class taxonomy,
#         redacted summary/detail, package provenance, occurrence_count
#         dedup counter keyed by repo_instance_id like
#         terminal_guard_events).
#   v13 — adds session_compactions.tokens_saved_estimate (nullable) for
#         durable compaction savings telemetry (implementation note).
#   v14 — adds session_reinjections for durable reinject firing telemetry
#         (internal).
#   v15 — adds concept_embeddings (durable per-concept embedding store:
#         canonical little-endian float32 vector BLOBs keyed by
#         (entity_kind, entity_id), with a text_hash re-embed gate) and
#         session_compactions.anchor_vector (persisted transcript-anchor
#         vector for semantic reinjection; writer/reader lands in implementation note)
#         for internal semantic-relevant compaction reinjection.
#   v16 — expands review_findings.status CHECK to permit 'superseded' for
#         merge-managed source-row retirement (review-parallel upstream fix).
#   v17 — adds decisions.slice_number for structured slice-complete binding
#         (internal).
#   v18 — adds session_reinjections.semantic_detail_json for canonical
#         semantic reinjection telemetry (internal).
#   v19 — dedupes duplicate decisions rows, adds unique index on
#         (task_ref, decision, session), and enables idempotent
#         record_decision via ON CONFLICT DO NOTHING (implementation note D2).
#   v20 — adds projection_event_dedupe for stable event-id insert-or-noop
#         replay semantics across projection-backed MCP write surfaces.
#   v21 — adds orientation_reads for read-side orientation telemetry.
#   v22 — adds nullable harness provenance to decisions and review_findings.
#   v23 — adds nullable typed terminal outcome to worker_reports.
#   v25 — adds nullable worktree_lanes.test_cmd (structured self-verify command,
#         implementation note). Bumped so already-stamped v24 DBs re-run the add-column
#         migration; test_cmd is also registered in _HANDOFF_REQUIRED_COLUMNS as
#         the warm-start net (belt-and-suspenders, mirroring the lane_messages
#         dispatch_id/payload_json retrofit).
#   v26 — expands turn_metrics.usage_source CHECK to permit 'grok_context_delta'
#         (internal). SQLite cannot ALTER a CHECK in place, so the
#         migration rebuilds turn_metrics (create-new + copy + swap). Without
#         this version bump, already-stamped v25 DBs would silently skip the
#         rebuild (PR-0094-08 / project_handoff_migrator_gate_unreachable).
#   v27 — internal hygiene-residue CHECK expansions (table rebuilds):
#         worker_reports.outcome gains 'no_actionable_work'/'no_work' (reconcile
#         with WORKER_REPORT_OUTCOMES allowlist; expand-not-contract [DATA-03]);
#         plan_cursors.state gains 'expired' (implementation note reclaimer); worktree_lanes.status
#         gains 'closed_stale' (implementation note reclaimer). Single bump so Slices 2/3 need
#         no further version change. Unregistered migrations are unreachable on
#         already-stamped DBs (project_handoff_migrator_gate_unreachable).
#   v28 — implementation note R8: register agent_errors.workbay_release in
#         _HANDOFF_REQUIRED_COLUMNS + _migrate_add_column_extensions so
#         pre-rebrand DBs retrofit the renamed column (inserts were dark).
#   v29 — implementation note S1: nullable turn_metrics.duration_seconds REAL (wall-clock
#         around adapter execute). Registered via _add_column_if_missing inside
#         _migrate_add_column_extensions + _HANDOFF_REQUIRED_COLUMNS so
#         already-stamped v28 DBs re-run the add-column path.
#   v30 — implementation note S3a: decisions.decision_origin ('agent'|'system') + backfill.
#   v31 — implementation note R3: additive worktree_lanes.lane_kind TEXT NOT NULL DEFAULT
#         'implement' CHECK (lane_kind IN ('implement','review')). Registered via a
#         dedicated _migrate_add_worktree_lanes_lane_kind + _HANDOFF_REQUIRED_COLUMNS
#         so already-stamped v30 DBs retrofit it.
#   v32 — implementation note S2: extends the system-origin classification GLOB list in
#         _migrate_decisions_decision_origin (backfill + trg_decisions_origin_default)
#         and its _HANDOFF_FTS_TRIGGERS_SQL twin with 'lane_landed_*' so lane-landing
#         records are stamped decision_origin='system' at the schema layer when the
#         column is NULL. record_decision accepts an explicit decision_origin kwarg;
#         trg_decisions_origin_default fires only WHEN NEW.decision_origin IS NULL,
#         so it is a default-filler and cannot override an explicit value. No new
#         column, so _HANDOFF_REQUIRED_COLUMNS is unchanged; the bump is what makes
#         the edited trigger re-install on already-stamped v31 DBs —
#         _apply_handoff_migrations replays every migration and this one
#         DROP/CREATEs the trigger unconditionally.
#   v33 — implementation note S1: codemap_reindex_lease singleton table (repo-keyed lease with
#         generation fencing for single-flight codemap reindex) plus
#         codemap_reindex_generation (monotonic watermark). CREATE TABLE IF NOT
#         EXISTS via _migrate_add_codemap_reindex_lease; both registered in
#         _HANDOFF_REQUIRED_TABLES so already-stamped v32 DBs retrofit them.
#         Mutual exclusion is fcntl.flock (not pid/TTL); holder_token was an
#         abandoned pid-identity column and is no longer required. expires_at is
#         a staleness annotation only ([RES-10] fencing stays on generation).
#   v34 — non-unique idx_review_findings_finding_id (finding_id leading) so
#         finding_id-only UPDATEs SEARCH instead of SCAN. Additive: older
#         readers kept serving because this migration did not raise the floor. The
#         index is *not* in HANDOFF_SCHEMA_SQL or _HANDOFF_REQUIRED_*; CREATE
#         INDEX over production-scale review_findings must not run inside
#         _bootstrap_handoff_schema's BEGIN IMMEDIATE. Schema 34 is stamped
#         only after that btree exists; a locked CREATE INDEX leaves the
#         true version at 33 so the next 0.2.19 open retries. See
#         _ensure_review_findings_finding_id_index.
# Predecessor stamp while idx_review_findings_finding_id is still missing.
# Mixed-fleet 0.2.14–0.2.18 readers treat 33 as current and skip bootstrap
# (they have no ensure helper); 0.2.19 sees 33 < 34 and retries the btree.
_PRE_FINDING_ID_INDEX_SCHEMA_VERSION = 33
_REVIEW_FINDINGS_FINDING_ID_INDEX = "idx_review_findings_finding_id"
#   v35 — review_findings_archive cold table (same columns as review_findings
#         plus archived_at) registered in _HANDOFF_REQUIRED_TABLES, plus the
#         bounded archive_terminal_review_findings reaper. Additive: the
#         reader floor stays 32.
#   v36 — additive per-task tool roster used to persist next-boot domain and
#         skill activation intent. The reader floor stays 32.
#   v37 — nullable worker_reports.delivery_id plus a unique index. Existing
#         rows remain NULL and therefore do not collide under SQLite UNIQUE
#         semantics; identified deliveries become atomic insert-or-replay claims.
#         This is deliberately a breaking reader floor: older writers cannot
#         populate delivery claims and would silently weaken exactly-once delivery.
#   v38 — additive nullable branch-identity columns on worktree_lanes
#         (branch_tip_sha / branch_tip_observed_at / branch_tip_source /
#         landing_commit_sha). A lane row previously carried only a branch *name*,
#         so once the ref was collected the row could no longer name the commit it
#         had produced and the row-side disposition became undecidable. Persisting
#         the tip makes it decidable. Registered via a dedicated
#         _migrate_add_worktree_lanes_branch_identity that runs AFTER
#         _migrate_hygiene_residue_check_expansions (whose table rebuild would
#         otherwise drop the columns), plus _HANDOFF_REQUIRED_COLUMNS so
#         already-stamped v37 DBs retrofit them. Additive: the reader floor stays 37
#         — an older reader that ignores the columns loses provenance it never had.
#   v39 — additive blocker lookup index keyed by task and lane. The reader
#         floor stays 37.
#   v40 — additive nullable speed/tier routing columns on worktree_lanes. The
#         reader floor stays 37; older readers safely ignore routing metadata.
#   v41 — additive nullable worktree_lanes.identity_seq, its indexed change
#         cursor, persistent high-water counter, and database triggers that
#         advance it with path/branch writes. The reader floor stays 37; older
#         readers safely ignore the column and counter table.
#   v42 — package version 0.3.10: additive nullable worktree_lanes.reclaim_fence
#         plus two BEFORE triggers (RECLAIM_FENCE_GUARD_TRIGGERS): every UPDATE
#         that leaves a non-NULL fence in place and every DELETE of a fenced row
#         raise worktree_lane_reclaim_fenced. The fence is the durable per-row
#         guard that pins a closed row across the close-authority check and the
#         git actuator, without holding a SQLite lock across git. The reader
#         floor stays 37: older readers ignore the column, and the triggers bind
#         them too, so they cannot change a fenced row.
#   v44 — package version 0.3.12: additive nullable cycle_epoch and a persistent
#         high-water counter. Every insert and actual status change advances it,
#         including writes from older packages. Pre-44 rows remain NULL (unknown
#         cycle authority). Schema 43 / handoff 0.3.11 are retired allocations;
#         DB24 lifecycle_seq objects are inert legacy, never cycle authority.
#         Reader floor stays 37. No DB-wide writable-handle lease is needed.
#   v45 — package version 0.3.13: additive nullable review_findings.impact
#         ('blocking' | 'follow_up') and review_findings.origin ('introduced' |
#         'listed_open' | 'pre_existing') on the hot table and its archive twin.
#         Existing rows stay NULL; NULL impact keeps the legacy severity gate.
#         Reader floor stays 37: older readers ignore the columns.
#   v46 — package version 0.3.14: additive nullable D1 failure_scenario/impact_reason;
#         reader floor unchanged.
#   v47 — additive nullable review rounds and reproduced-damage metadata;
#         reader floor unchanged. Package release is operator-owned.
#   v48 — package version 0.3.19: additive lane_completion_contracts table for
#         immutable obligation revisions. Existing tables and reader semantics
#         are unchanged; reader floor stays 37.
#   v49 — package version 0.3.20: additive lane_completion_events prepared/
#         outcome journal and durable session attention. Existing reader
#         semantics are unchanged; reader floor stays 37.
#   v50 — package version 0.3.21: additive append-only lane production evidence;
#         old readers may ignore the table; reader floor stays 37.
#   v51 — introducing package version 0.3.24 (coordinator-owned pyproject seam):
#         native validation milestones and per-lane authority. Breaking reader
#         floor: older writers do not enforce active-policy gating.
#   v52 — package version 0.3.32: additive private close evidence.
#         Existing readers and writers keep the v51 floor.
#   v53 — package version 0.3.49: additive embedding outbox and workspace health.
#         Source triggers also cover writes from readers at the v51 floor.
#   v54 — package version 0.3.51: versioned compaction anchors and backfill health.
#         Legacy vector updates invalidate anchor provenance; reader floor stays 51.
#   v55 — package version 0.3.52: additive handoff taxonomy. Reader floor stays 51.
HANDOFF_SCHEMA_VERSION = 55
_EMBED_DIRTY_SCHEMA_VERSION = 53
_COMPACTION_ANCHOR_STAMP_SCHEMA_VERSION = 54
TAXONOMY_SCHEMA_VERSION = 55

# Minimum compatible reader version stamped into ``PRAGMA user_version``.
#
# ``user_version`` is the compat floor, not the true schema version. The true
# version lives in ``schema_meta`` (key ``schema_version``). Already-shipped
# packages only gate on ``user_version``; making that field mean "minimum
# reader" lets additive N+1 DBs stay readable by N without upgrading N.
#
# !!! MANDATORY MAINTENANCE RULE (paired with every HANDOFF_SCHEMA_VERSION bump) !!!
# A schema bump is breaking unless its author declares it additive.
# - Additive bump: leave this constant alone (older readers keep serving).
# - Breaking bump: raise this constant to the new HANDOFF_SCHEMA_VERSION in the
#   same commit so older readers fail closed on the raised floor.
# Schema 37 is breaking even though its storage change is additive: readers
# predating delivery claims write NULL ids and silently degrade exactly-once
# report delivery to at-least-once behavior.
MIN_COMPATIBLE_READER_VERSION = 51

# Couples the schema constant to the distribution version so a stale-schema build
# cannot silently wear a fresh version label — the copy-editable / uv-cache skew
# that internal closes ([DATA-03]). Every cache/dist-info/
# pin path keys on the package *version*; if two schemas can share one version
# label, a version-keyed cache can serve stale-schema content indistinguishable
# from fresh.
#
# !!! MANDATORY MAINTENANCE RULE (paired with the HANDOFF_SCHEMA_VERSION bump) !!!
# Whenever you bump HANDOFF_SCHEMA_VERSION, append `(new_schema,
# introducing_package_version)` here AND bump `version` in
# packages/mcp-workbay-handoff/pyproject.toml to that (strictly greater) value in
# the SAME commit. tests/test_schema_version_coupling.py enforces: the registry
# is strictly increasing in both fields, its latest schema equals
# HANDOFF_SCHEMA_VERSION, and the packaged version is >= the current schema's
# introducing version. Version-only releases (schema unchanged) need no edit here.
# This is a source-time bump-discipline forcing function, not a global
# version->schema uniqueness proof; the runtime backstop for a mislabeled build
# is assert_boot_schema_compatible (refuses on DB/package schema mismatch).
SCHEMA_VERSION_PACKAGE_INTRODUCED: tuple[tuple[int, str], ...] = (
    (29, "0.2.9"),
    (30, "0.2.11"),
    (31, "0.2.12"),
    (32, "0.2.13"),
    (33, "0.2.14"),
    (34, "0.2.19"),
    (35, "0.2.20"),
    (36, "0.2.22"),
    (37, "0.2.23"),
    (38, "0.2.24"),
    (39, "0.2.25"),
    (40, "0.2.27"),
    (41, "0.3.8"),
    (42, "0.3.10"),
    (44, "0.3.12"),
    (45, "0.3.13"),
    (46, "0.3.14"),
    (47, "0.3.18"),
    (48, "0.3.19"),
    (49, "0.3.20"),
    (50, "0.3.21"),
    (51, "0.3.24"),
    (52, "0.3.32"),
    (53, "0.3.49"),
    (54, "0.3.51"),
    (55, "0.3.52"),
)

# Allocated schema numbers deliberately retired by a written migration decision,
# not schemas introduced by a package. Together with the registry above, these
# account for every number from its floor through HANDOFF_SCHEMA_VERSION, with
# no overlap. The current schema must remain registered, never retired.
# LC26 / CHANGELOG 0.3.12 retires schema 43 and handoff 0.3.11: neither may be
# registered on this line. Recording the allocation here claims no shipment.
SCHEMA_VERSION_RETIRED_ALLOCATIONS: tuple[int, ...] = (43,)

# Bounded archival constants and archive_terminal_review_findings are defined
# in review_findings_retention.py (FindingStatus-derived terminal set) and
# re-exported above so existing imports and the retention suite keep resolving.

_HANDOFF_REQUIRED_TABLES = frozenset(
    {
        "handoff_state",
        "decisions",
        "blockers",
        "next_actions",
        "verified_tests",
        "projection_event_dedupe",
        "test_traces",
        "touched_files",
        "task_archives",
        "review_findings",
        "review_findings_archive",
        "worktree_lanes",
        "lane_completion_contracts",
        "lane_completion_evidence",
        "lane_completion_events",
        "worktree_lanes_identity_seq_counter",
        "worktree_lanes_cycle_epoch_counter",
        "worker_reports",
        "lane_messages",
        "task_tool_roster",
        "plan_cursors",
        "session_compactions",
        "session_reinjections",
        "concept_embeddings",
        "compaction_settings",
        "repo_instances",
        "terminal_guard_events",
        "agent_errors",
        "turn_metrics",
        "orientation_reads",
        "codemap_reindex_lease",
        "codemap_reindex_generation",
        "schema_meta",
    }
)
# Additive columns that must exist on both the hot table and its archive twin.
# Future review_findings column-add migrations must append here AND ALTER both
# tables (see _add_review_findings_column_extensions).
_REVIEW_FINDINGS_MIRRORED_REQUIRED_COLUMNS = frozenset(
    {
        "harness",
        "impact",
        "origin",
        "failure_scenario",
        "impact_reason",
        "reproduced_on_sha",
        "damage_kind",
        "human_label",
    }
)
# Base keys are checked too, but are not ALTER-addable extension columns.
# In particular SQLite cannot drop/re-add a PRIMARY KEY or UNIQUE column;
# the migration drift guard exercises the extension manifest independently.
_HANDOFF_REQUIRED_BASE_COLUMNS: dict[str, frozenset[str]] = {
    "lane_completion_evidence": frozenset({"evidence_id", "idempotency_key"}),
}
_HANDOFF_REQUIRED_COLUMNS: dict[str, frozenset[str]] = {
    "lane_completion_evidence": frozenset(
        {
            "schema_version",
            "evidence_kind",
            "repository_key",
            "task_ref",
            "lane_id",
            "lane_row_id",
            "identity_seq",
            "admission_id",
            "cycle_id",
            "contract_revision",
            "contract_hash",
            "target_phase",
            "candidate_sha",
            "integration_ref",
            "integration_sha",
            "merge_tree_oid",
            "landing_sha",
            "sequence",
            "previous_evidence_id",
            "operation_id",
            "operation_phase",
            "producer_kind",
            "producer_version",
            "source_cursor",
            "source_digest",
            "writer_authority_ref",
            "payload_sha256",
            "payload_json",
            "created_at",
        }
    ),
    "decisions": frozenset(
        {"slice_number", "changed_files_json", "harness", "decision_origin", "supersedes_decision_id", "reversal_cause"}
    ),
    "review_runs": frozenset(
        {
            "cycle_n",
            "parent_run_id",
            "subject_sha",
            "judge_pin_json",
            "new_findings",
            "carried_findings",
            "regressed_findings",
            "input_tokens",
            "output_tokens",
            "wall_ms",
        }
    ),
    "review_findings": _REVIEW_FINDINGS_MIRRORED_REQUIRED_COLUMNS,
    "review_findings_archive": _REVIEW_FINDINGS_MIRRORED_REQUIRED_COLUMNS | {"archived_at"},
    "worker_reports": frozenset({"outcome", "delivery_id"}),
    # dispatch_id/payload_json were added to lane_messages at commit 19c0f739
    # without registering them here or bumping HANDOFF_SCHEMA_VERSION, so the
    # warm-start net could not re-add them on already-stamped DBs. Registered so
    # a stamped-current DB missing them re-bootstraps (internal).
    "lane_messages": frozenset({"dispatch_id", "payload_json"}),
    # test_cmd was added to worktree_lanes at HANDOFF_SCHEMA_VERSION=25 (implementation note).
    # Registered so a DB already stamped at 24 (missing test_cmd) re-bootstraps and
    # re-adds the column via _migrate_add_column_extensions — same trap/fix as the
    # lane_messages retrofit above.
    # implementation note R3: lane_kind (implement|review) added at HANDOFF_SCHEMA_VERSION=31;
    # register so a stamped-current DB missing it re-bootstraps and re-adds it via
    # _migrate_add_worktree_lanes_lane_kind.
    # v38: the branch-identity quartet, added via
    # _migrate_add_worktree_lanes_branch_identity; registered for the same
    # warm-start reason.
    # v42: reclaim_fence, added with its guard triggers via
    # _migrate_add_worktree_lanes_reclaim_fence; registered for the same reason.
    "worktree_lanes": frozenset(
        {
            "test_cmd",
            "lane_kind",
            "branch_tip_sha",
            "branch_tip_observed_at",
            "branch_tip_source",
            "landing_commit_sha",
            "speed",
            "tier",
            "identity_seq",
            "reclaim_fence",
            "cycle_epoch",
        }
    ),
    # implementation note R8: workbay_release is in the agent_errors CREATE DDL (fresh DBs
    # are fine) but was never registered here, so an already-stamped pre-rebrand
    # DB — whose agent_errors table predates the rename and carries the old
    # workstate_release column instead — never retrofits workbay_release through  brand-check: allow
    # the warm-start net. Error telemetry then goes dark exactly during incidents
    # (agent_errors inserts target workbay_release). Registering it flags the
    # missing column so _migrate_add_column_extensions ADD COLUMNs it (the stale
    # workstate_release column is left in place, harmless).  brand-check: allow
    "agent_errors": frozenset({"workbay_release", "harvested_at"}),
    # implementation note S1: duration_seconds is in CREATE DDL (fresh DBs) and added via
    # _migrate_add_column_extensions; register so a stamped-current DB missing
    # the column re-bootstraps (same trap as worktree_lanes.test_cmd).
    "turn_metrics": frozenset({"duration_seconds"}),
    "handoff_state": frozenset(
        {
            "focus",
            "target_branch",
            "target_worktree_path",
            "task_plan_path",
            "last_observed_integration_sha",
        }
    ),
    # implementation note: generation fencing token is the load-bearing lease column.
    # holder_token is no longer part of the lease contract (flock pivot); leave
    # any pre-existing column in place but do not require it for warm-start.
    "codemap_reindex_lease": frozenset({"generation", "requested_shas"}),
}
_HANDOFF_REQUIRED_FTS_TABLES = frozenset(
    {"decisions_fts", "findings_fts", "blockers_fts", "actions_fts", "verified_tests_fts"}
)
_HANDOFF_REQUIRED_FTS_TRIGGERS = frozenset(
    {
        "decisions_fts_insert",
        "decisions_fts_update",
        "decisions_fts_delete",
        "findings_fts_insert",
        "findings_fts_update",
        "findings_fts_filter_columns_update",
        "findings_fts_delete",
        "blockers_fts_insert",
        "blockers_fts_update",
        "blockers_fts_delete",
        "actions_fts_insert",
        "actions_fts_update",
        "actions_fts_delete",
        "verified_tests_fts_insert",
        "verified_tests_fts_update",
        "verified_tests_fts_delete",
    }
)

# ---------------------------------------------------------------------------
# DDL — schema SQL
# ---------------------------------------------------------------------------

# One column list for the hot table and its archive twin. Archive adds
# archived_at only. Column-add migrations must ALTER both tables.
_REVIEW_FINDINGS_SHARED_COLUMNS_SQL = """
    id            INTEGER PRIMARY KEY AUTOINCREMENT,
    task_ref      TEXT NOT NULL,
    lane_id       TEXT,
    finding_id    TEXT NOT NULL,
    severity      TEXT NOT NULL CHECK (severity IN ('high', 'medium', 'low')),
    file_path     TEXT NOT NULL,
    line_start    INTEGER,
    line_end      INTEGER,
    description   TEXT NOT NULL,
    fix           TEXT,
    status        TEXT NOT NULL DEFAULT 'open'
                  CHECK (status IN ('open', 'fixed', 'wontfix', 'deferred', 'resolved_on_branch', 'integrated', 'superseded')),
    review_mode   TEXT
                  CHECK (review_mode IN ('branch', 'release_audit', 'planning') OR review_mode IS NULL),
    review_run_id TEXT,
    session       TEXT NOT NULL,
    agent         TEXT,
    harness       TEXT,
    branch        TEXT,
    commit_sha    TEXT,
    resolution_notes TEXT,
    reopen_count  INTEGER NOT NULL DEFAULT 0,
    last_reopen_reason TEXT,
    last_reopened_at TEXT,
    resolved_at   TEXT,
    verification_evidence TEXT,
    merged_from_json TEXT,
    resolved_on_branch_at_commit TEXT,
    resolved_on_branch_ref       TEXT,
    resolved_on_branch_at_ts     TEXT,
    integrated_at_commit         TEXT,
    integrated_at_ref            TEXT,
    integrated_at_ts             TEXT,
    impact        TEXT CHECK (impact IS NULL OR impact IN ('blocking', 'follow_up')),
    failure_scenario TEXT,
    impact_reason TEXT,
    reproduced_on_sha TEXT,
    damage_kind   TEXT CHECK (damage_kind IN ('executed', 'doc_check', 'none') OR damage_kind IS NULL),
    human_label   TEXT CHECK (human_label IN ('defect', 'not_defect') OR human_label IS NULL),
    origin        TEXT CHECK (origin IS NULL OR origin IN ('introduced', 'listed_open', 'pre_existing')),
    created_at    TEXT NOT NULL DEFAULT (datetime('now')),
    updated_at    TEXT NOT NULL DEFAULT (datetime('now'))
"""

REVIEW_FINDINGS_MIRRORED_COLUMNS: tuple[str, ...] = (
    "id",
    "task_ref",
    "lane_id",
    "finding_id",
    "severity",
    "file_path",
    "line_start",
    "line_end",
    "description",
    "fix",
    "status",
    "review_mode",
    "review_run_id",
    "session",
    "agent",
    "harness",
    "branch",
    "commit_sha",
    "resolution_notes",
    "reopen_count",
    "last_reopen_reason",
    "last_reopened_at",
    "resolved_at",
    "verification_evidence",
    "merged_from_json",
    "resolved_on_branch_at_commit",
    "resolved_on_branch_ref",
    "resolved_on_branch_at_ts",
    "integrated_at_commit",
    "integrated_at_ref",
    "integrated_at_ts",
    "impact",
    "failure_scenario",
    "impact_reason",
    "reproduced_on_sha",
    "damage_kind",
    "human_label",
    "origin",
    "created_at",
    "updated_at",
)

_REVIEW_FINDINGS_CREATE_SQL = f"""CREATE TABLE IF NOT EXISTS review_findings (
{_REVIEW_FINDINGS_SHARED_COLUMNS_SQL}
);"""

_REVIEW_FINDINGS_ARCHIVE_CREATE_SQL = f"""CREATE TABLE IF NOT EXISTS review_findings_archive (
{_REVIEW_FINDINGS_SHARED_COLUMNS_SQL},
    archived_at   TEXT NOT NULL DEFAULT (datetime('now'))
);"""

HANDOFF_SCHEMA_SQL = (
    """
CREATE TABLE IF NOT EXISTS handoff_state (
    id                   INTEGER UNIQUE CHECK (id IS NULL OR id = 1),
    task_ref             TEXT PRIMARY KEY,
    objective            TEXT NOT NULL,
    focus                TEXT,
    status               TEXT NOT NULL DEFAULT 'in_progress'
                         CHECK (status IN ('in_progress', 'blocked', 'review', 'done')),
    target_branch        TEXT,
    target_worktree_path TEXT,
    task_plan_path       TEXT,
    last_observed_integration_sha TEXT,
    revision             INTEGER NOT NULL DEFAULT 0,
    updated_at           TEXT NOT NULL DEFAULT (datetime('now')),
    updated_by           TEXT,
    updated_branch       TEXT,
    updated_commit_sha   TEXT
);

CREATE TABLE IF NOT EXISTS decisions (
    id            INTEGER PRIMARY KEY AUTOINCREMENT,
    task_ref      TEXT NOT NULL,
    lane_id       TEXT,
    session       TEXT NOT NULL,
    decision      TEXT NOT NULL,
    rationale     TEXT,
    agent         TEXT,
    harness       TEXT,
    model         TEXT,
    model_label   TEXT,
    reasoning_level TEXT,
    input_tokens  INTEGER,
    output_tokens INTEGER,
    total_tokens  INTEGER,
    changed_files_json TEXT NOT NULL DEFAULT '[]',
    slice_number  INTEGER,
    branch        TEXT,
    commit_sha    TEXT,
    decision_origin TEXT
                  CHECK (decision_origin IS NULL OR decision_origin IN ('agent', 'system')),
    created_at    TEXT NOT NULL DEFAULT (datetime('now')),
    supersedes_decision_id INTEGER,
    reversal_cause TEXT
);

CREATE TABLE IF NOT EXISTS blockers (
    id            INTEGER PRIMARY KEY AUTOINCREMENT,
    task_ref      TEXT NOT NULL,
    lane_id       TEXT,
    description   TEXT NOT NULL,
    status        TEXT NOT NULL DEFAULT 'open'
                  CHECK (status IN ('open', 'resolved')),
    agent         TEXT,
    branch        TEXT,
    commit_sha    TEXT,
    resolved_at   TEXT,
    created_at    TEXT NOT NULL DEFAULT (datetime('now')),
    CHECK (
        (status = 'open' AND resolved_at IS NULL)
        OR (status = 'resolved' AND resolved_at IS NOT NULL)
    )
);

CREATE TABLE IF NOT EXISTS next_actions (
    id            INTEGER PRIMARY KEY AUTOINCREMENT,
    task_ref      TEXT NOT NULL,
    lane_id       TEXT,
    action        TEXT NOT NULL,
    priority      INTEGER NOT NULL DEFAULT 100,
    status        TEXT NOT NULL DEFAULT 'pending'
                  CHECK (status IN ('pending', 'done', 'skipped')),
    agent         TEXT,
    branch        TEXT,
    commit_sha    TEXT,
    created_at    TEXT NOT NULL DEFAULT (datetime('now')),
    updated_at    TEXT NOT NULL DEFAULT (datetime('now'))
);

CREATE TABLE IF NOT EXISTS verified_tests (
    id            INTEGER PRIMARY KEY AUTOINCREMENT,
    task_ref      TEXT NOT NULL,
    lane_id       TEXT,
    command       TEXT NOT NULL,
    passed        INTEGER NOT NULL CHECK (passed IN (0, 1)),
    exit_code     INTEGER,
    result        TEXT,
    session       TEXT NOT NULL,
    agent         TEXT,
    branch        TEXT,
    commit_sha    TEXT,
    verified_at   TEXT NOT NULL DEFAULT (datetime('now'))
);

CREATE TABLE IF NOT EXISTS projection_event_dedupe (
    event_id      TEXT PRIMARY KEY,
    tool_name     TEXT NOT NULL,
    target_table  TEXT NOT NULL,
    target_id     INTEGER,
    task_ref      TEXT,
    created_at    TEXT NOT NULL DEFAULT (datetime('now'))
);

CREATE TABLE IF NOT EXISTS test_traces (
    id               INTEGER PRIMARY KEY AUTOINCREMENT,
    verified_test_id INTEGER NOT NULL,
    task_ref         TEXT NOT NULL,
    trace_order      INTEGER NOT NULL DEFAULT 0,
    trace            TEXT NOT NULL,
    created_at       TEXT NOT NULL DEFAULT (datetime('now'))
);

CREATE TABLE IF NOT EXISTS touched_files (
    id            INTEGER PRIMARY KEY AUTOINCREMENT,
    task_ref      TEXT NOT NULL,
    file_path     TEXT NOT NULL,
    change_kind   TEXT NOT NULL CHECK (change_kind IN ('edit', 'add', 'delete')),
    session       TEXT,
    commit_sha    TEXT,
    lane_id       TEXT,
    agent         TEXT,
    branch        TEXT,
    touched_at    TEXT NOT NULL DEFAULT (datetime('now'))
);

CREATE TABLE IF NOT EXISTS task_archives (
    task_ref       TEXT PRIMARY KEY,
    archived_at    TEXT NOT NULL DEFAULT (datetime('now')),
    archived_by    TEXT,
    archived_branch TEXT,
    archived_commit_sha TEXT,
    notes          TEXT,
    snapshot_json  TEXT NOT NULL
);

"""
    + _REVIEW_FINDINGS_CREATE_SQL
    + "\n\n"
    + _REVIEW_FINDINGS_ARCHIVE_CREATE_SQL
    + """

-- Orchestration-owned tables.
-- TODO(internal-followon): Move these to mcp-workbay-orchestrator bootstrap once that
-- package owns its own DB connection setup (tracked in internal follow-on work).

CREATE TABLE IF NOT EXISTS worktree_lanes (
    id            INTEGER PRIMARY KEY AUTOINCREMENT,
    task_ref      TEXT NOT NULL,
    lane_id       TEXT NOT NULL,
    title         TEXT,
    objective     TEXT,
    worktree_path TEXT NOT NULL,
    branch        TEXT NOT NULL,
    owner_agent   TEXT,
    model         TEXT,
    backend       TEXT,
    reasoning_effort TEXT,
    speed         TEXT,
    tier          TEXT,
    status        TEXT NOT NULL DEFAULT 'planned'
                  CHECK (status IN ('planned', 'active', 'blocked', 'review', 'validated', 'gated', 'merged', 'closed', 'closed_stale')),
    lane_kind     TEXT NOT NULL DEFAULT 'implement'
                  CHECK (lane_kind IN ('implement', 'review')),
    -- v38 branch identity. A branch *name* is not an identity: once the ref is
    -- collected the row can no longer name the commit the lane produced. These
    -- four are nullable because identity is resolved, not assumed -- NULL means
    -- "not observed", which is a distinct state from "observed as absent".
    branch_tip_sha        TEXT,
    branch_tip_observed_at TEXT,
    branch_tip_source     TEXT,
    landing_commit_sha    TEXT,
    notes         TEXT,
    created_at    TEXT NOT NULL DEFAULT (datetime('now')),
    updated_at    TEXT NOT NULL DEFAULT (datetime('now')),
    UNIQUE(task_ref, lane_id)
);

-- Handoff-owned immutable completion contract revisions. No assessment or
-- evidence tables are introduced here. Writes append under BEGIN IMMEDIATE.
CREATE TABLE IF NOT EXISTS lane_completion_contracts (
    task_ref        TEXT NOT NULL,
    lane_row_id     INTEGER NOT NULL,
    lane_id         TEXT NOT NULL,
    identity_seq    INTEGER,
    revision        INTEGER NOT NULL CHECK (revision > 0),
    contract_hash   TEXT NOT NULL,
    payload_json    TEXT NOT NULL,
    idempotency_key TEXT NOT NULL UNIQUE,
    PRIMARY KEY (task_ref, lane_id, revision)
);

-- v50: immutable lane-production-v1 receipts. Other completion evidence kinds
-- remain legal. No legacy lane gets an inferred empty admission/history.
CREATE TABLE IF NOT EXISTS lane_completion_evidence (
    evidence_id          TEXT PRIMARY KEY,
    schema_version       TEXT NOT NULL,
    evidence_kind        TEXT NOT NULL,
    repository_key       TEXT NOT NULL,
    task_ref             TEXT NOT NULL,
    lane_id              TEXT NOT NULL,
    lane_row_id          INTEGER NOT NULL,
    identity_seq         INTEGER,
    admission_id         TEXT NOT NULL,
    cycle_id             TEXT,
    contract_revision    INTEGER NOT NULL,
    contract_hash        TEXT NOT NULL,
    target_phase         TEXT,
    candidate_sha        TEXT,
    integration_ref      TEXT,
    integration_sha      TEXT,
    merge_tree_oid       TEXT,
    landing_sha          TEXT,
    sequence             INTEGER NOT NULL CHECK (sequence > 0),
    previous_evidence_id TEXT,
    operation_id         TEXT NOT NULL,
    operation_phase      TEXT NOT NULL,
    producer_kind        TEXT NOT NULL,
    producer_version     TEXT NOT NULL,
    source_cursor        TEXT,
    source_digest        TEXT,
    idempotency_key      TEXT NOT NULL UNIQUE,
    writer_authority_ref TEXT NOT NULL,
    payload_sha256       TEXT NOT NULL,
    payload_json         TEXT NOT NULL,
    created_at           TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now'))
);
CREATE UNIQUE INDEX IF NOT EXISTS idx_lane_completion_evidence_sequence
    ON lane_completion_evidence(repository_key, admission_id, sequence);
CREATE INDEX IF NOT EXISTS idx_lane_completion_evidence_lineage
    ON lane_completion_evidence(repository_key, task_ref, lane_row_id, identity_seq, admission_id, sequence);
CREATE INDEX IF NOT EXISTS idx_lane_completion_evidence_operation
    ON lane_completion_evidence(repository_key, admission_id, operation_id, operation_phase);
CREATE INDEX IF NOT EXISTS idx_lane_completion_evidence_target
    ON lane_completion_evidence(repository_key, task_ref, lane_row_id, identity_seq,
                                contract_revision, contract_hash, target_phase, candidate_sha,
                                integration_ref, integration_sha, merge_tree_oid, landing_sha);

-- Prepared warnings commit before any caller may release storage. Operation
-- event identity is separate from the content-addressed assessment identity.
CREATE TABLE IF NOT EXISTS lane_completion_events (
    event_sequence            INTEGER PRIMARY KEY AUTOINCREMENT,
    event_id                  TEXT NOT NULL UNIQUE,
    assessment_id             TEXT NOT NULL,
    operation_intent          TEXT NOT NULL,
    task_ref                  TEXT NOT NULL,
    lane_id                   TEXT NOT NULL,
    lane_row_id               INTEGER NOT NULL,
    identity_revision         TEXT NOT NULL,
    contract_revision         INTEGER NOT NULL,
    contract_hash             TEXT NOT NULL,
    phase                     TEXT NOT NULL CHECK (phase IN ('candidate', 'integration')),
    verdict                   TEXT NOT NULL CHECK (verdict IN (
                                  'completed', 'superseded', 'unfinished_never_produced',
                                  'unfinished_partial', 'unknown')),
    reason_codes_json         TEXT NOT NULL,
    unmet_finding_ids_json     TEXT NOT NULL,
    unmet_acceptance_ids_json  TEXT NOT NULL,
    missing_evidence_json      TEXT NOT NULL,
    carrier_json              TEXT NOT NULL,
    policy_action             TEXT NOT NULL,
    obligation_fingerprint    TEXT NOT NULL,
    state                     TEXT NOT NULL CHECK (state IN (
                                  'prepared', 'storage_removed', 'held', 'discharged', 'reassigned')),
    storage_outcome            TEXT NOT NULL DEFAULT 'prepared'
                              CHECK (storage_outcome IN ('prepared', 'storage_removed', 'held')),
    next_action               TEXT NOT NULL,
    observer                  TEXT NOT NULL,
    receipt_json              TEXT NOT NULL,
    resolution_json           TEXT,
    created_at                TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now')),
    updated_at                TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now')),
    UNIQUE (assessment_id, operation_intent)
);
CREATE INDEX IF NOT EXISTS idx_lane_completion_attention
    ON lane_completion_events(task_ref, state);

CREATE TABLE IF NOT EXISTS worker_reports (
    id                INTEGER PRIMARY KEY AUTOINCREMENT,
    task_ref          TEXT NOT NULL,
    lane_id           TEXT NOT NULL,
    session           TEXT NOT NULL,
    delivery_id       TEXT,
    summary           TEXT NOT NULL,
    changed_files_json TEXT NOT NULL DEFAULT '[]',
    test_commands_json TEXT NOT NULL DEFAULT '[]',
    blockers_json      TEXT NOT NULL DEFAULT '[]',
    merge_ready       INTEGER NOT NULL DEFAULT 0 CHECK (merge_ready IN (0, 1)),
    status            TEXT NOT NULL DEFAULT 'submitted'
                      CHECK (status IN ('submitted', 'acknowledged', 'superseded')),
    outcome           TEXT CHECK (outcome IS NULL OR outcome IN (
                          'finished', 'failed', 'exhausted', 'stopped',
                          'no_actionable_work', 'no_work'
                      )),
    agent             TEXT,
    branch            TEXT,
    commit_sha        TEXT,
    created_at        TEXT NOT NULL DEFAULT (datetime('now'))
);

CREATE TABLE IF NOT EXISTS lane_messages (
    id            INTEGER PRIMARY KEY AUTOINCREMENT,
    task_ref      TEXT NOT NULL,
    lane_id       TEXT NOT NULL,
    session       TEXT NOT NULL,
    direction     TEXT NOT NULL
                  CHECK (direction IN ('orchestrator_to_worker', 'worker_to_orchestrator')),
    subject       TEXT,
    message       TEXT NOT NULL,
    status        TEXT NOT NULL DEFAULT 'open'
                  CHECK (status IN ('open', 'acknowledged', 'closed')),
    dispatch_id   TEXT,
    payload_json  TEXT,
    agent         TEXT,
    branch        TEXT,
    commit_sha    TEXT,
    created_at    TEXT NOT NULL DEFAULT (datetime('now')),
    updated_at    TEXT NOT NULL DEFAULT (datetime('now'))
);

CREATE TABLE IF NOT EXISTS task_tool_roster (
    task_ref          TEXT PRIMARY KEY,
    skill_slugs       TEXT,
    activated_domains TEXT,
    updated_at        TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS plan_cursors (
    id            INTEGER PRIMARY KEY AUTOINCREMENT,
    task_ref      TEXT NOT NULL,
    plan_item_id  TEXT NOT NULL,
    state         TEXT NOT NULL
                  CHECK (state IN ('dispatched', 'completed', 'skipped', 'escalated', 'expired')),
    lane_id       TEXT,
    mcp_action_id INTEGER,
    worker_message_id INTEGER,
    source_heading TEXT,
    summary       TEXT NOT NULL,
    dispatch_count INTEGER NOT NULL DEFAULT 0,
    dispatched_at TEXT,
    completed_at  TEXT,
    created_at    TEXT NOT NULL DEFAULT (datetime('now')),
    updated_at    TEXT NOT NULL DEFAULT (datetime('now')),
    UNIQUE(task_ref, plan_item_id)
);

CREATE TABLE IF NOT EXISTS turn_metrics (
    id            INTEGER PRIMARY KEY AUTOINCREMENT,
    task_ref      TEXT NOT NULL,
    lane_id       TEXT,
    session       TEXT NOT NULL,
    cycle         INTEGER,
    phase         TEXT NOT NULL,
    backend       TEXT NOT NULL,
    model         TEXT,
    thread_id     TEXT,
    turn_id       TEXT,
    input_tokens  INTEGER,
    output_tokens INTEGER,
    cached_input_tokens INTEGER,
    reasoning_output_tokens INTEGER,
    total_tokens  INTEGER,
    usage_source  TEXT
                  CHECK (usage_source IN ('observed', 'tokenizer_estimate', 'char_estimate', 'grok_context_delta') OR usage_source IS NULL),
    model_context_window INTEGER,
    prompt_tokens INTEGER,
    prompt_chars  INTEGER,
    prompt_token_source TEXT
                  CHECK (prompt_token_source IN ('observed', 'tokenizer_estimate', 'char_estimate') OR prompt_token_source IS NULL),
    utilization_ratio REAL,
    domain_signal_ratio REAL,
    pressure_level TEXT,
    attribution_json TEXT NOT NULL DEFAULT '{}',
    section_sizes_json TEXT NOT NULL DEFAULT '{}',
    raw_usage_json TEXT,
    duration_seconds REAL,
    created_at    TEXT NOT NULL DEFAULT (datetime('now'))
);

CREATE TABLE IF NOT EXISTS lane_prep_metrics (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    task_ref TEXT NOT NULL,
    lane_id TEXT,
    session TEXT NOT NULL,
    cycle INTEGER,
    backend TEXT NOT NULL,
    phys_footprint_mb REAL,
    phys_footprint_source TEXT,
    pid INTEGER,
    cost_class TEXT,
    attribution_json TEXT NOT NULL DEFAULT '{}',
    created_at TEXT NOT NULL DEFAULT (datetime('now'))
);

-- End orchestration-owned tables.

CREATE TABLE IF NOT EXISTS review_runs (
    id               INTEGER PRIMARY KEY AUTOINCREMENT,
    review_run_id    TEXT NOT NULL UNIQUE,
    cycle_n          INTEGER,
    parent_run_id    TEXT,
    subject_sha      TEXT,
    judge_pin_json   TEXT,
    new_findings     INTEGER,
    carried_findings INTEGER,
    regressed_findings INTEGER,
    input_tokens     INTEGER,
    output_tokens    INTEGER,
    wall_ms          INTEGER,
    task_ref         TEXT,
    subject_path     TEXT NOT NULL,
    subject_kind     TEXT NOT NULL DEFAULT 'task_plan'
                     CHECK (subject_kind IN ('task_plan', 'epic', 'branch', 'adr', 'roadmap', 'other')),
    review_mode      TEXT NOT NULL
                     CHECK (review_mode IN ('branch', 'release_audit', 'planning')),
    verdict_decision TEXT,
    verdict          TEXT
                     CHECK (verdict IN ('pass', 'pass_with_findings', 'fail', 'conditional_pass') OR verdict IS NULL),
    reviewed_at      TEXT NOT NULL DEFAULT (datetime('now')),
    agent            TEXT,
    model            TEXT,
    model_label      TEXT,
    branch           TEXT,
    commit_sha       TEXT,
    session          TEXT,
    created_at       TEXT NOT NULL DEFAULT (datetime('now'))
);

CREATE TABLE IF NOT EXISTS session_compactions (
    compaction_id TEXT PRIMARY KEY,
    session_id TEXT NOT NULL,
    harness TEXT NOT NULL,
    task_ref TEXT NOT NULL,
    turn_range TEXT NOT NULL,
    structured_summary_json TEXT NOT NULL,
    prose_residual TEXT,
    tokens_saved_estimate INTEGER,
    anchor_vector BLOB,
    created_at TEXT NOT NULL DEFAULT (datetime('now')),
    anchor_model_id TEXT,
    versioned_anchor_vector BLOB,
    anchor_source_hash TEXT,
    anchor_row_generation TEXT
);

CREATE TABLE IF NOT EXISTS session_reinjections (
    reinjection_id TEXT PRIMARY KEY,
    session_id TEXT NOT NULL,
    harness TEXT NOT NULL,
    task_ref TEXT NOT NULL,
    compaction_id TEXT,
    source TEXT NOT NULL,
    emitted_chars INTEGER NOT NULL,
    arm TEXT,
    semantic_detail_json TEXT,
    created_at TEXT NOT NULL DEFAULT (datetime('now')),
    FOREIGN KEY (compaction_id) REFERENCES session_compactions(compaction_id)
);

CREATE TABLE IF NOT EXISTS orientation_reads (
    id                 INTEGER PRIMARY KEY AUTOINCREMENT,
    tool               TEXT NOT NULL,
    task_ref           TEXT NOT NULL,
    resolution_outcome TEXT NOT NULL,
    harness            TEXT NOT NULL,
    source             TEXT,
    session            TEXT,
    read_profile       TEXT,
    created_at         TEXT NOT NULL DEFAULT (datetime('now'))
);

CREATE TABLE IF NOT EXISTS concept_embeddings (
    entity_kind TEXT NOT NULL,
    entity_id   TEXT NOT NULL,
    task_ref    TEXT NOT NULL,
    text_hash   TEXT NOT NULL,
    dim         INTEGER NOT NULL,
    vector      BLOB NOT NULL,
    model_id    TEXT NOT NULL,
    created_at  TEXT NOT NULL DEFAULT (datetime('now')),
    PRIMARY KEY (entity_kind, entity_id)
);

CREATE TABLE IF NOT EXISTS compaction_settings (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    scope_kind  TEXT NOT NULL CHECK (scope_kind IN ('task', 'workspace')),
    task_ref    TEXT,
    enabled     INTEGER NOT NULL CHECK (enabled IN (0, 1)),
    updated_at  TEXT NOT NULL DEFAULT (datetime('now')),
    updated_by  TEXT
);

CREATE UNIQUE INDEX IF NOT EXISTS uq_compaction_settings_scope
    ON compaction_settings(scope_kind, COALESCE(task_ref, ''));

CREATE TABLE IF NOT EXISTS repo_instances (
    repo_instance_id TEXT PRIMARY KEY,
    workspace_root   TEXT,
    git_common_dir   TEXT,
    created_at       TEXT NOT NULL DEFAULT (datetime('now')),
    last_seen_at     TEXT NOT NULL DEFAULT (datetime('now'))
);

CREATE TABLE IF NOT EXISTS terminal_guard_events (
    event_key        TEXT PRIMARY KEY,
    repo_instance_id TEXT NOT NULL,
    task_ref         TEXT,
    worktree_path    TEXT,
    harness          TEXT NOT NULL,
    tool_name        TEXT NOT NULL,
    decision         TEXT NOT NULL CHECK (decision IN ('ask', 'block')),
    trigger          TEXT,
    native_tool_hint TEXT,
    command_preview  TEXT NOT NULL,
    policy_version   TEXT,
    policy_source    TEXT,
    fallback_source  TEXT,
    created_at       TEXT NOT NULL DEFAULT (datetime('now')),
    FOREIGN KEY (repo_instance_id) REFERENCES repo_instances(repo_instance_id)
);

CREATE TABLE IF NOT EXISTS agent_errors (
    id                INTEGER PRIMARY KEY AUTOINCREMENT,
    repo_instance_id  TEXT NOT NULL DEFAULT '',
    task_ref          TEXT,
    harness           TEXT NOT NULL DEFAULT 'unknown',
    error_class       TEXT NOT NULL,
    summary           TEXT NOT NULL,
    detail            TEXT,
    tool_name         TEXT,
    command_preview   TEXT,
    package_name      TEXT,
    package_version   TEXT,
    workbay_release TEXT,
    occurrence_count  INTEGER NOT NULL DEFAULT 1,
    created_at        TEXT NOT NULL DEFAULT (datetime('now')),
    first_seen_at     TEXT,
    last_seen_at      TEXT NOT NULL DEFAULT (datetime('now')),
    harvested_at      TEXT,
    FOREIGN KEY (repo_instance_id) REFERENCES repo_instances(repo_instance_id)
);

CREATE INDEX IF NOT EXISTS idx_agent_errors_repo_created
    ON agent_errors(repo_instance_id, created_at DESC);
CREATE INDEX IF NOT EXISTS idx_agent_errors_class_created
    ON agent_errors(error_class, created_at DESC);
CREATE INDEX IF NOT EXISTS idx_agent_errors_dedup
    ON agent_errors(error_class, summary, task_ref, last_seen_at DESC);

CREATE TABLE IF NOT EXISTS codemap_reindex_lease (
  repo_instance_id TEXT PRIMARY KEY,
  holder_pid INTEGER NOT NULL,
  generation INTEGER NOT NULL,
  acquired_at TEXT NOT NULL,
  expires_at TEXT NOT NULL,
  target_sha TEXT NOT NULL,
  requested_shas TEXT NOT NULL DEFAULT '[]'
);

CREATE TABLE IF NOT EXISTS codemap_reindex_generation (
  repo_instance_id TEXT PRIMARY KEY,
  last_generation INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS schema_meta (
  key TEXT PRIMARY KEY,
  value INTEGER NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_decisions_task_created
    ON decisions(task_ref, created_at DESC);
CREATE INDEX IF NOT EXISTS idx_blockers_task_status
    ON blockers(task_ref, status, created_at DESC);
CREATE INDEX IF NOT EXISTS idx_blockers_task_lane_status
    ON blockers(task_ref, lane_id, status, created_at DESC);
CREATE INDEX IF NOT EXISTS idx_actions_task_status_priority
    ON next_actions(task_ref, status, priority, created_at);
CREATE INDEX IF NOT EXISTS idx_tests_task_verified
    ON verified_tests(task_ref, verified_at DESC);
CREATE INDEX IF NOT EXISTS idx_projection_event_dedupe_task_created
    ON projection_event_dedupe(task_ref, created_at DESC);
CREATE INDEX IF NOT EXISTS idx_test_traces_test_order
    ON test_traces(verified_test_id, trace_order, id);
CREATE INDEX IF NOT EXISTS idx_test_traces_task_created
    ON test_traces(task_ref, created_at DESC, id DESC);
CREATE INDEX IF NOT EXISTS idx_touched_files_task_touched
    ON touched_files(task_ref, touched_at DESC, id DESC);
CREATE INDEX IF NOT EXISTS idx_task_archives_archived_at
    ON task_archives(archived_at DESC);
CREATE INDEX IF NOT EXISTS idx_review_findings_task_status
    ON review_findings(task_ref, status, severity);
CREATE INDEX IF NOT EXISTS idx_review_findings_lane_status
    ON review_findings(lane_id, status);
-- idx_review_findings_finding_id is intentionally not created here. This
-- script runs inside _bootstrap_handoff_schema's BEGIN IMMEDIATE; a fourth
-- btree over production-scale review_findings must not hold that exclusive
-- lock. See _ensure_review_findings_finding_id_index.
CREATE INDEX IF NOT EXISTS idx_lanes_task_status
    ON worktree_lanes(task_ref, status, updated_at DESC);
CREATE INDEX IF NOT EXISTS idx_worker_reports_task_lane
    ON worker_reports(task_ref, lane_id, created_at DESC);
CREATE UNIQUE INDEX IF NOT EXISTS idx_worker_reports_delivery_id_unique
    ON worker_reports(delivery_id);

CREATE INDEX IF NOT EXISTS idx_lane_messages_task_lane
    ON lane_messages(task_ref, lane_id, updated_at DESC);

CREATE INDEX IF NOT EXISTS idx_plan_cursors_task_state_lane
    ON plan_cursors(task_ref, state, lane_id, updated_at DESC);
CREATE INDEX IF NOT EXISTS idx_turn_metrics_task_lane_created
    ON turn_metrics(task_ref, lane_id, created_at DESC, id DESC);
CREATE INDEX IF NOT EXISTS idx_turn_metrics_task_backend_model
    ON turn_metrics(task_ref, backend, model, created_at DESC, id DESC);
CREATE INDEX IF NOT EXISTS idx_lane_prep_metrics_task_lane_created
    ON lane_prep_metrics(task_ref, lane_id, created_at DESC);
CREATE INDEX IF NOT EXISTS idx_lane_prep_metrics_task_created
    ON lane_prep_metrics(task_ref, created_at DESC);
CREATE INDEX IF NOT EXISTS idx_review_runs_task_reviewed
    ON review_runs(task_ref, reviewed_at DESC);
CREATE INDEX IF NOT EXISTS idx_review_runs_subject_path
    ON review_runs(subject_path, reviewed_at DESC);
CREATE INDEX IF NOT EXISTS idx_session_compactions_task_recent
    ON session_compactions(task_ref, created_at DESC);

CREATE INDEX IF NOT EXISTS idx_session_reinjections_task_recent
    ON session_reinjections(task_ref, created_at DESC);

CREATE INDEX IF NOT EXISTS idx_session_reinjections_compaction
    ON session_reinjections(compaction_id);
CREATE INDEX IF NOT EXISTS idx_concept_embeddings_task
    ON concept_embeddings(task_ref, entity_kind);
CREATE INDEX IF NOT EXISTS idx_repo_instances_last_seen_at
    ON repo_instances(last_seen_at DESC, repo_instance_id);
CREATE INDEX IF NOT EXISTS idx_terminal_guard_events_repo_created
    ON terminal_guard_events(repo_instance_id, created_at DESC, event_key);
CREATE INDEX IF NOT EXISTS idx_terminal_guard_events_task_created
    ON terminal_guard_events(task_ref, created_at DESC, event_key);
"""
)

HANDOFF_FTS_SCHEMA_SQL = """
CREATE VIRTUAL TABLE IF NOT EXISTS decisions_fts USING fts5(
    body,
    record_id UNINDEXED,
    task_ref  UNINDEXED,
    lane_id   UNINDEXED,
    tokenize='porter unicode61'
);

CREATE VIRTUAL TABLE IF NOT EXISTS findings_fts USING fts5(
    body,
    record_id UNINDEXED,
    task_ref  UNINDEXED,
    lane_id   UNINDEXED,
    status    UNINDEXED,
    tokenize='porter unicode61'
);

CREATE VIRTUAL TABLE IF NOT EXISTS blockers_fts USING fts5(
    body,
    record_id UNINDEXED,
    task_ref  UNINDEXED,
    lane_id   UNINDEXED,
    status    UNINDEXED,
    tokenize='porter unicode61'
);

CREATE VIRTUAL TABLE IF NOT EXISTS actions_fts USING fts5(
    body,
    record_id UNINDEXED,
    task_ref  UNINDEXED,
    lane_id   UNINDEXED,
    status    UNINDEXED,
    tokenize='porter unicode61'
);

CREATE VIRTUAL TABLE IF NOT EXISTS verified_tests_fts USING fts5(
    body,
    record_id UNINDEXED,
    task_ref  UNINDEXED,
    lane_id   UNINDEXED,
    tokenize='porter unicode61'
);
"""

_HANDOFF_FTS_TRIGGERS_SQL = """
-- decisions triggers
DROP TRIGGER IF EXISTS decisions_fts_insert;
CREATE TRIGGER decisions_fts_insert AFTER INSERT ON decisions BEGIN
    DELETE FROM decisions_fts WHERE rowid = new.id;
    INSERT INTO decisions_fts(rowid, body, record_id, task_ref, lane_id)
    VALUES (new.id,
            new.decision || ' ' || COALESCE(new.rationale, ''),
            new.id, new.task_ref, new.lane_id);
END;

-- UPDATE OF body-relevant columns only: an AFTER INSERT origin-classification
-- trigger may UPDATE decision_origin, and a full AFTER UPDATE FTS rebuild can
-- race the FTS insert trigger (duplicate rowid) depending on trigger creation
-- order after migrations re-DROP/CREATE the origin trigger (implementation note S3a).
DROP TRIGGER IF EXISTS decisions_fts_update;
CREATE TRIGGER decisions_fts_update
AFTER UPDATE OF id, decision, rationale, task_ref, lane_id ON decisions
BEGIN
    DELETE FROM decisions_fts WHERE rowid = old.id;
    INSERT INTO decisions_fts(rowid, body, record_id, task_ref, lane_id)
    VALUES (new.id,
            new.decision || ' ' || COALESCE(new.rationale, ''),
            new.id, new.task_ref, new.lane_id);
END;

CREATE TRIGGER IF NOT EXISTS decisions_fts_delete AFTER DELETE ON decisions BEGIN
    DELETE FROM decisions_fts WHERE rowid = old.id;
END;

-- implementation note S3a: classify machine-generated decision ids as system when origin is omitted.
-- GLOB keeps '_' literal (segment boundary); equivalent to LIKE + ESCAPE '\\' without
-- Python/SQL string-escaping hazards that collapse ESCAPE '\\' to an empty escape.
CREATE TRIGGER IF NOT EXISTS trg_decisions_origin_default
AFTER INSERT ON decisions
FOR EACH ROW
WHEN NEW.decision_origin IS NULL
BEGIN
    UPDATE decisions
    SET decision_origin = CASE
        -- BR-0146-S3-01: slice-complete ids are ALWAYS agent decisions even
        -- when the slug/work_ref contains a machine segment (e.g.
        -- claude_slice_complete_T_token_usage_metering). Exemption arm first.
        WHEN NEW.decision GLOB 'slice_complete_*'
          OR NEW.decision GLOB '*_slice_complete_*'
        THEN 'agent'
        WHEN NEW.decision GLOB 'integrate_finding_*'
          OR NEW.decision GLOB '*_integrate_finding_*'
          OR NEW.decision GLOB 'repair_provenance_*'
          OR NEW.decision GLOB '*_repair_provenance_*'
          OR NEW.decision GLOB 'tasks_gc_*'
          OR NEW.decision GLOB '*_tasks_gc_*'
          OR NEW.decision GLOB 'cascade_archive_*'
          OR NEW.decision GLOB '*_cascade_archive_*'
          OR NEW.decision GLOB 'token_usage_*'
          OR NEW.decision GLOB '*_token_usage_*'
          OR NEW.decision GLOB 'lane_landed_*'
          OR NEW.decision GLOB '*_lane_landed_*'
        THEN 'system'
        ELSE 'agent'
    END
    WHERE id = NEW.id;
END;

-- review_findings triggers. Re-create these two UPDATE programs when FTS
-- setup discovers an older installation without the content-shadow companion:
-- CREATE TRIGGER IF NOT EXISTS alone would leave its unrestricted rebuild in
-- place. The schema migration below performs the same replacement for v33
-- databases while bootstrap holds its migration transaction.
DROP TRIGGER IF EXISTS findings_fts_insert;
CREATE TRIGGER findings_fts_insert AFTER INSERT ON review_findings BEGIN
    DELETE FROM findings_fts WHERE rowid = new.id;
    INSERT INTO findings_fts(rowid, body, record_id, task_ref, lane_id, status)
    VALUES (new.id,
            new.description || ' ' || COALESCE(new.fix, ''),
            new.id, new.task_ref, new.lane_id, new.status);
END;

DROP TRIGGER IF EXISTS findings_fts_update;
CREATE TRIGGER findings_fts_update
AFTER UPDATE OF id, description, fix ON review_findings
BEGIN
    DELETE FROM findings_fts WHERE rowid = old.id;
    INSERT INTO findings_fts(rowid, body, record_id, task_ref, lane_id, status)
    VALUES (new.id,
            new.description || ' ' || COALESCE(new.fix, ''),
            new.id, new.task_ref, new.lane_id, new.status);
END;

DROP TRIGGER IF EXISTS findings_fts_filter_columns_update;
CREATE TRIGGER findings_fts_filter_columns_update
AFTER UPDATE OF task_ref, lane_id, status ON review_findings
WHEN old.id IS new.id
BEGIN
    -- Keep the UNINDEXED filter columns current via a rowid-preserving
    -- UPDATE on the virtual table itself; direct writes to the
    -- findings_fts_content shadow table are rejected by current SQLite.
    UPDATE findings_fts_content
    SET c2 = new.task_ref,
        c3 = new.lane_id,
        c4 = new.status
    WHERE id = new.id;
END;

CREATE TRIGGER IF NOT EXISTS findings_fts_delete AFTER DELETE ON review_findings BEGIN
    DELETE FROM findings_fts WHERE rowid = old.id;
END;

-- blockers triggers
DROP TRIGGER IF EXISTS blockers_fts_insert;
CREATE TRIGGER blockers_fts_insert AFTER INSERT ON blockers BEGIN
    DELETE FROM blockers_fts WHERE rowid = new.id;
    INSERT INTO blockers_fts(rowid, body, record_id, task_ref, lane_id, status)
    VALUES (new.id, new.description, new.id, new.task_ref, new.lane_id, new.status);
END;

CREATE TRIGGER IF NOT EXISTS blockers_fts_update AFTER UPDATE ON blockers BEGIN
    DELETE FROM blockers_fts WHERE rowid = old.id;
    INSERT INTO blockers_fts(rowid, body, record_id, task_ref, lane_id, status)
    VALUES (new.id, new.description, new.id, new.task_ref, new.lane_id, new.status);
END;

CREATE TRIGGER IF NOT EXISTS blockers_fts_delete AFTER DELETE ON blockers BEGIN
    DELETE FROM blockers_fts WHERE rowid = old.id;
END;

-- next_actions triggers
CREATE TRIGGER IF NOT EXISTS actions_fts_insert AFTER INSERT ON next_actions BEGIN
    INSERT INTO actions_fts(rowid, body, record_id, task_ref, lane_id, status)
    VALUES (new.id, new.action, new.id, new.task_ref, new.lane_id, new.status);
END;

CREATE TRIGGER IF NOT EXISTS actions_fts_update AFTER UPDATE ON next_actions BEGIN
    DELETE FROM actions_fts WHERE rowid = old.id;
    INSERT INTO actions_fts(rowid, body, record_id, task_ref, lane_id, status)
    VALUES (new.id, new.action, new.id, new.task_ref, new.lane_id, new.status);
END;

CREATE TRIGGER IF NOT EXISTS actions_fts_delete AFTER DELETE ON next_actions BEGIN
    DELETE FROM actions_fts WHERE rowid = old.id;
END;

-- verified_tests triggers
CREATE TRIGGER IF NOT EXISTS verified_tests_fts_insert AFTER INSERT ON verified_tests BEGIN
    INSERT INTO verified_tests_fts(rowid, body, record_id, task_ref, lane_id)
    VALUES (new.id,
            new.command || ' ' || COALESCE(new.result, ''),
            new.id, new.task_ref, new.lane_id);
END;

CREATE TRIGGER IF NOT EXISTS verified_tests_fts_update AFTER UPDATE ON verified_tests BEGIN
    DELETE FROM verified_tests_fts WHERE rowid = old.id;
    INSERT INTO verified_tests_fts(rowid, body, record_id, task_ref, lane_id)
    VALUES (new.id,
            new.command || ' ' || COALESCE(new.result, ''),
            new.id, new.task_ref, new.lane_id);
END;

CREATE TRIGGER IF NOT EXISTS verified_tests_fts_delete AFTER DELETE ON verified_tests BEGIN
    DELETE FROM verified_tests_fts WHERE rowid = old.id;
END;
"""

_EMBED_DIRTY_PENDING_SQL = "(lexical_epoch < marker_epoch OR semantic_epoch < marker_epoch)"
_EMBED_DIRTY_CLOCK_SQL = "CAST((julianday('now') - 2440587.5) * 86400000 AS INTEGER)"

_EMBED_DIRTY_SCHEMA_SQL = f"""
CREATE TABLE IF NOT EXISTS embed_dirty (
    entity_kind TEXT NOT NULL, entity_id TEXT NOT NULL,
    marker_epoch INTEGER NOT NULL DEFAULT 1, changed_at_ms INTEGER NOT NULL,
    lexical_epoch INTEGER NOT NULL DEFAULT 0, semantic_epoch INTEGER NOT NULL DEFAULT 0,
    CHECK(lexical_epoch <= marker_epoch AND semantic_epoch <= marker_epoch),
    PRIMARY KEY(entity_kind, entity_id)
);
CREATE INDEX IF NOT EXISTS idx_embed_dirty_changed_at
    ON embed_dirty(changed_at_ms, entity_kind, entity_id) WHERE {_EMBED_DIRTY_PENDING_SQL};

CREATE TABLE IF NOT EXISTS embed_health (
    owner TEXT PRIMARY KEY CHECK(owner IN ('drain','reconcile')),
    instance_nonce TEXT NOT NULL, heartbeat_at_ms INTEGER NOT NULL,
    last_progress_at_ms INTEGER, last_sweep_at_ms INTEGER, counters_json TEXT NOT NULL,
    artifact_state TEXT NOT NULL CHECK(artifact_state IN ('verified','missing','invalid','unknown')),
    runtime_state TEXT NOT NULL CHECK(runtime_state IN ('ready','cold','unavailable','failed','unknown')),
    served_revision TEXT, coverage_state TEXT NOT NULL CHECK(coverage_state IN ('unknown','complete','partial','empty')),
    query_eligible INTEGER NOT NULL CHECK(query_eligible IN (0,1)),
    health_state TEXT NOT NULL CHECK(health_state IN ('unknown','ok','stale','degraded','disabled')),
    error_code TEXT, updated_at_ms INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS embed_source_lexical (
    doc_id INTEGER PRIMARY KEY, entity_kind TEXT NOT NULL, entity_id TEXT NOT NULL,
    task_ref TEXT NOT NULL, body TEXT NOT NULL, UNIQUE(entity_kind, entity_id)
);
"""

_EMBED_SOURCE_FTS_SCHEMA_SQL = """
CREATE VIRTUAL TABLE IF NOT EXISTS embed_source_fts USING fts5(
    body, content='embed_source_lexical', content_rowid='doc_id'
);
CREATE TRIGGER IF NOT EXISTS embed_source_lexical_insert AFTER INSERT ON embed_source_lexical BEGIN
    INSERT INTO embed_source_fts(rowid, body) VALUES(new.doc_id, new.body);
END;
CREATE TRIGGER IF NOT EXISTS embed_source_lexical_delete AFTER DELETE ON embed_source_lexical BEGIN
    INSERT INTO embed_source_fts(embed_source_fts, rowid, body) VALUES('delete', old.doc_id, old.body);
END;
CREATE TRIGGER IF NOT EXISTS embed_source_lexical_update AFTER UPDATE ON embed_source_lexical BEGIN
    INSERT INTO embed_source_fts(embed_source_fts, rowid, body) VALUES('delete', old.doc_id, old.body);
    INSERT INTO embed_source_fts(rowid, body) VALUES(new.doc_id, new.body);
END;
"""

# Uniqueness constraints that can displace a different concept identity. A
# REPLACE on the concept key itself is covered by the ordinary insert trigger.
_EMBED_REPLACE_CONFLICTS = {
    "handoff_state": ("id", "displaced.id = new.id"),
    "decisions": (
        "task_ref, decision, session",
        "displaced.task_ref = new.task_ref AND displaced.decision = new.decision AND displaced.session = new.session",
    ),
    "review_findings": ("task_ref, finding_id", "displaced.task_ref = new.task_ref AND displaced.finding_id = new.finding_id"),
}


def _embed_dirty_trigger_specs():
    """Generate source SQL without runtime UDFs so raw SQLite writers participate."""
    for kind, table, key, column in CONCEPT_BACKFILL_SOURCES:
        yield kind, table, key, column, f"old.{column}", f"new.{column}"
        if table == "handoff_state":
            yield (
                kind, "task_archives", key, "snapshot_json",
                archive_text_sql("old.snapshot_json", column), archive_text_sql("new.snapshot_json", column),
            )


def _embed_dirty_triggers() -> dict[str, str]:
    triggers = {}
    for kind, table, key, column, old_text, new_text in _embed_dirty_trigger_specs():
        prefix = f"embed_dirty_{table}_{kind.split('.')[-1]}"
        upsert = """
            ON CONFLICT(entity_kind, entity_id) DO UPDATE SET
                marker_epoch = embed_dirty.marker_epoch + 1,
                changed_at_ms = excluded.changed_at_ms;
        """
        replace_events = []
        conflict_spec = _EMBED_REPLACE_CONFLICTS.get(table)
        if conflict_spec is not None:
            columns, conflict = conflict_spec
            replace_events.append(("insert", "INSERT", f"{conflict} AND displaced.{key} IS NOT new.{key}"))
            if table != "decisions":
                replace_events.append((
                    "update", f"UPDATE OF {key}, {columns}",
                    f"(({conflict}) OR displaced.{key} = new.{key}) AND displaced.{key} IS NOT old.{key}",
                ))
        elif table == "session_compactions":
            replace_events.append((
                "update", f"UPDATE OF {key}", f"displaced.{key} = new.{key} AND displaced.{key} IS NOT old.{key}",
            ))
        for event, action, conflict in replace_events:
            name = f"{prefix}_before_{event}"
            triggers[name] = f"""
                CREATE TRIGGER IF NOT EXISTS {name} BEFORE {action} ON {table}
                BEGIN
                    INSERT INTO embed_dirty(entity_kind, entity_id, changed_at_ms)
                    SELECT '{kind}', CAST(displaced.{key} AS TEXT), {_EMBED_DIRTY_CLOCK_SQL}
                    FROM {table} AS displaced WHERE {conflict}
                    {upsert}
                END;
            """
        for event, row in (("INSERT", "new"), ("UPDATE", "new"), ("DELETE", "old")):
            # An identity move affects both keys, even if the text is identical.
            action = event
            when = ""
            old_key = ""
            if event == "UPDATE":
                columns = dict.fromkeys((column, key, "task_ref"))
                eligibility_change = ""
                if kind == "decision.rationale":
                    columns["decision"] = None
                    eligibility_change = " OR old.decision IS NOT new.decision"
                action = f"UPDATE OF {', '.join(columns)}"
                when = (
                    f"WHEN ({old_text}) IS NOT ({new_text}) "
                    f"OR old.{key} IS NOT new.{key} OR old.task_ref IS NOT new.task_ref"
                    f"{eligibility_change}"
                )
                old_key = f"""
                    INSERT INTO embed_dirty(entity_kind, entity_id, changed_at_ms)
                    SELECT '{kind}', CAST(old.{key} AS TEXT), {_EMBED_DIRTY_CLOCK_SQL}
                    WHERE old.{key} IS NOT new.{key}
                    {upsert}
                """
            name = f"{prefix}_{event.lower()}"
            triggers[name] = f"""
                CREATE TRIGGER IF NOT EXISTS {name} AFTER {action} ON {table}
                {when}
                BEGIN
                    {old_key}
                    INSERT INTO embed_dirty(entity_kind, entity_id, changed_at_ms)
                    VALUES ('{kind}', CAST({row}.{key} AS TEXT), {_EMBED_DIRTY_CLOCK_SQL})
                    {upsert}
                END;
            """
    return triggers


_EMBED_DIRTY_TRIGGER_DEFINITIONS = _embed_dirty_triggers()
_EMBED_DIRTY_TRIGGERS_SQL = "\n".join(_EMBED_DIRTY_TRIGGER_DEFINITIONS.values())
_EMBED_REQUIRED_TABLES = frozenset({"embed_dirty", "embed_health", "embed_source_lexical"})
_ANCHOR_HEALTH_COLUMNS = {"anchor_backfill_json": "TEXT", "anchor_last_progress_at_ms": "INTEGER"}
_EMBED_SOURCE_FTS_TRIGGERS = frozenset({
    "embed_source_lexical_insert", "embed_source_lexical_update", "embed_source_lexical_delete",
})


_TAXONOMY_TABLES = (
    "taxonomy_observations",
    "taxonomy_aliases",
    "taxonomy_terms",
    "taxonomy_approvals",
    "taxonomy_revisions",
)
_TAXONOMY_DECISION_DELETE_TRIGGER = "taxonomy_decisions_delete"
_CONCEPT_PAYLOAD_OWNER_INDEX = "idx_concept_embeddings_payload_owner"
_TAXONOMY_SCHEMA_SQL = f"""
CREATE INDEX IF NOT EXISTS {_CONCEPT_PAYLOAD_OWNER_INDEX}
    ON concept_embeddings(text_hash, model_id, dim) WHERE length(vector) > 0;

CREATE TABLE IF NOT EXISTS taxonomy_revisions (
    rev_id INTEGER PRIMARY KEY AUTOINCREMENT,
    created_at TEXT NOT NULL
) STRICT;

CREATE TABLE IF NOT EXISTS taxonomy_approvals (
    approval_id TEXT PRIMARY KEY,
    grant_id TEXT NOT NULL UNIQUE,
    subject_kind TEXT NOT NULL CHECK (subject_kind IN ('term', 'alias')),
    subject_id TEXT NOT NULL,
    subject_rev INTEGER NOT NULL,
    operator TEXT NOT NULL,
    signature BLOB NOT NULL,
    approved_at TEXT NOT NULL,
    supersedes_subject_id TEXT,
    supersedes_subject_rev INTEGER
) STRICT;

CREATE TABLE IF NOT EXISTS taxonomy_observations (
    obs_id TEXT PRIMARY KEY,
    scope TEXT NOT NULL,
    raw_phrase TEXT,
    norm_phrase TEXT NOT NULL,
    source_table TEXT NOT NULL CHECK (source_table IN ('decisions', 'review_findings', 'handoff_state')),
    source_id TEXT NOT NULL,
    source_rev TEXT NOT NULL,
    mapped_term_id TEXT,
    mapped_alias_id TEXT,
    status TEXT NOT NULL CHECK (status IN ('open', 'mapped', 'ignored', 'deleted')),
    observed_at TEXT NOT NULL,
    UNIQUE (source_table, source_id, source_rev, norm_phrase)
) STRICT;
CREATE INDEX IF NOT EXISTS idx_taxonomy_observations_active_source
    ON taxonomy_observations(scope, source_table, source_id) WHERE status <> 'deleted';
CREATE INDEX IF NOT EXISTS idx_taxonomy_observations_term
    ON taxonomy_observations(mapped_term_id) WHERE mapped_term_id IS NOT NULL;

CREATE TABLE IF NOT EXISTS taxonomy_terms (
    term_id TEXT PRIMARY KEY,
    scope TEXT NOT NULL,
    canonical TEXT NOT NULL,
    norm_name TEXT NOT NULL,
    category TEXT NOT NULL CHECK (category IN ('invariant', 'failure_mode', 'lifecycle', 'component')),
    definition TEXT NOT NULL,
    status TEXT NOT NULL CHECK (status IN ('proposed', 'approved', 'deprecated')),
    canon_ref TEXT,
    approval_id TEXT REFERENCES taxonomy_approvals(approval_id),
    revision INTEGER NOT NULL DEFAULT 1,
    updated_at TEXT NOT NULL,
    UNIQUE (term_id, scope),
    CHECK (status <> 'approved' OR approval_id IS NOT NULL)
) STRICT;
CREATE UNIQUE INDEX IF NOT EXISTS ux_term_appr ON taxonomy_terms(scope, norm_name) WHERE status = 'approved';

CREATE TABLE IF NOT EXISTS taxonomy_aliases (
    alias_id TEXT PRIMARY KEY,
    scope TEXT NOT NULL,
    alias TEXT NOT NULL,
    norm_alias TEXT NOT NULL,
    term_id TEXT NOT NULL,
    status TEXT NOT NULL CHECK (status IN ('proposed', 'approved', 'rejected')),
    provenance TEXT NOT NULL,
    approval_id TEXT REFERENCES taxonomy_approvals(approval_id),
    revision INTEGER NOT NULL DEFAULT 1,
    updated_at TEXT NOT NULL,
    FOREIGN KEY (term_id, scope) REFERENCES taxonomy_terms(term_id, scope) ON DELETE RESTRICT,
    CHECK (status <> 'approved' OR approval_id IS NOT NULL)
) STRICT;
CREATE UNIQUE INDEX IF NOT EXISTS ux_alias_appr ON taxonomy_aliases(scope, norm_alias) WHERE status = 'approved';
"""
_TAXONOMY_COLLISION_TRIGGERS = {
    f"{table}_reject_collision_{operation.lower()}": f"""
        BEFORE {operation} ON {table}
        WHEN NEW.status = 'approved' AND EXISTS (
            SELECT 1 FROM {other_table}
            WHERE status = 'approved' AND scope = NEW.scope AND {other_column} = NEW.{column}
        )
        BEGIN
            SELECT RAISE(ABORT, 'approved taxonomy term and alias collide');
        END;
    """
    for table, column, other_table, other_column in (
        ("taxonomy_terms", "norm_name", "taxonomy_aliases", "norm_alias"),
        ("taxonomy_aliases", "norm_alias", "taxonomy_terms", "norm_name"),
    )
    for operation in ("INSERT", "UPDATE")
}


def _install_taxonomy_schema(conn: sqlite3.Connection) -> None:
    """Install the same projection schema for bootstrap and host rebuilds."""
    _execute_sql_script(conn, _TAXONOMY_SCHEMA_SQL)
    for trigger, body in _TAXONOMY_COLLISION_TRIGGERS.items():
        conn.execute(f"CREATE TRIGGER IF NOT EXISTS {trigger} {body}")
    if not _sqlite_objects_exist(conn, "trigger", frozenset({_TAXONOMY_DECISION_DELETE_TRIGGER})):
        # Redact observations left by decision deletes on earlier v55 builds.
        conn.execute(
            f"""UPDATE taxonomy_observations AS o SET {TAXONOMY_TOMBSTONE_ASSIGNMENTS}
                WHERE o.source_table = 'decisions' AND o.status <> 'deleted' AND NOT EXISTS (
                    SELECT 1 FROM decisions AS d WHERE d.id = o.source_id AND d.task_ref = o.scope
                )"""
        )
        conn.execute(
            f"""CREATE TRIGGER IF NOT EXISTS {_TAXONOMY_DECISION_DELETE_TRIGGER} AFTER DELETE ON decisions
                BEGIN
                    UPDATE taxonomy_observations SET {TAXONOMY_TOMBSTONE_ASSIGNMENTS}
                    WHERE source_table = 'decisions' AND source_id = CAST(OLD.id AS TEXT)
                      AND scope = OLD.task_ref AND status <> 'deleted';
                END"""
        )
    _ensure_taxonomy_supersession_columns(conn)
    _add_column_if_missing(conn, "session_compactions", "taxonomy_rev_id", "INTEGER")


def _ensure_taxonomy_supersession_columns(conn: sqlite3.Connection) -> None:
    _add_column_if_missing(conn, "taxonomy_approvals", "supersedes_subject_id", "TEXT")
    _add_column_if_missing(conn, "taxonomy_approvals", "supersedes_subject_rev", "INTEGER")


def _taxonomy_metadata_present(conn: sqlite3.Connection) -> bool:
    return HANDOFF_SCHEMA_VERSION < TAXONOMY_SCHEMA_VERSION or (
        {"supersedes_subject_id", "supersedes_subject_rev"}.issubset(
            row[1] for row in conn.execute("PRAGMA table_info(taxonomy_approvals)")
        )
        and any(row[1] == "taxonomy_rev_id" for row in conn.execute("PRAGMA table_info(session_compactions)"))
        and _sqlite_objects_exist(conn, "index", frozenset({_CONCEPT_PAYLOAD_OWNER_INDEX}))
        and _sqlite_objects_exist(conn, "trigger", frozenset({_TAXONOMY_DECISION_DELETE_TRIGGER}))
    )


def _taxonomy_schema_present(conn: sqlite3.Connection) -> bool:
    return HANDOFF_SCHEMA_VERSION < TAXONOMY_SCHEMA_VERSION or (
        _sqlite_objects_exist(conn, "table", frozenset(_TAXONOMY_TABLES))
        and _sqlite_objects_exist(conn, "index", frozenset({"ux_term_appr", "ux_alias_appr"}))
        and _sqlite_objects_exist(conn, "trigger", frozenset(_TAXONOMY_COLLISION_TRIGGERS))
    )


def _embed_dirty_schema_present(conn: sqlite3.Connection) -> bool:
    return (
        HANDOFF_SCHEMA_VERSION < _EMBED_DIRTY_SCHEMA_VERSION
        or (
            _sqlite_objects_exist(conn, "table", _EMBED_REQUIRED_TABLES)
            and _sqlite_objects_exist(conn, "trigger", frozenset(_EMBED_DIRTY_TRIGGER_DEFINITIONS))
        )
    )


def _migrate_embed_dirty(conn: sqlite3.Connection) -> None:
    if HANDOFF_SCHEMA_VERSION < _EMBED_DIRTY_SCHEMA_VERSION:
        return
    seed = not _sqlite_table_exists(conn, "embed_dirty")
    _execute_sql_script(conn, _EMBED_DIRTY_SCHEMA_SQL)
    if HANDOFF_SCHEMA_VERSION >= _COMPACTION_ANCHOR_STAMP_SCHEMA_VERSION:
        for name, column_type in _ANCHOR_HEALTH_COLUMNS.items():
            _add_column_if_missing(conn, "embed_health", name, column_type)
    conn.execute("DROP TRIGGER IF EXISTS embed_dirty_decisions_rationale_update")
    _execute_sql_script(conn, _EMBED_DIRTY_TRIGGERS_SQL)
    _ensure_embed_source_fts(conn)
    if _sqlite_objects_exist(conn, "table", _HANDOFF_REQUIRED_FTS_TABLES):
        try:
            _install_handoff_fts_triggers(conn, _execute_sql_script)
        except sqlite3.OperationalError as exc:
            if not _fts5_module_missing(exc):
                raise
    if seed:
        for kind, table, key, _column, _old_text, new_text in _embed_dirty_trigger_specs():
            archive_only = (
                "AND NOT EXISTS (SELECT 1 FROM handoff_state WHERE task_ref = new.task_ref)"
                if table == "task_archives" else ""
            )
            conn.execute(
                f"""INSERT INTO embed_dirty(entity_kind, entity_id, changed_at_ms)
                    SELECT ?, CAST(new.{key} AS TEXT), {_EMBED_DIRTY_CLOCK_SQL} FROM {table} AS new
                    WHERE trim({new_text}) <> '' {archive_only}
                    ON CONFLICT(entity_kind, entity_id) DO NOTHING""",
                (kind,),
            )
        # Old writers could leave a vector behind after deleting its source.
        kinds = ",".join("?" for _ in CONCEPT_ENTITY_KINDS)
        conn.execute(
            f"""INSERT INTO embed_dirty(entity_kind, entity_id, changed_at_ms)
                SELECT entity_kind, entity_id, {_EMBED_DIRTY_CLOCK_SQL} FROM concept_embeddings
                WHERE entity_kind IN ({kinds})
                ON CONFLICT(entity_kind, entity_id) DO NOTHING""",
            CONCEPT_ENTITY_KINDS,
        )

# ---------------------------------------------------------------------------
# Schema probe helpers (used only by _apply_handoff_migrations)
# ---------------------------------------------------------------------------


def _sqlite_table_exists(conn: sqlite3.Connection, table_name: str) -> bool:
    row = conn.execute(
        "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ? LIMIT 1",
        (table_name,),
    ).fetchone()
    return row is not None


def _has_column(conn: sqlite3.Connection, table_name: str, column_name: str) -> bool:
    rows = conn.execute(f"PRAGMA table_info({table_name})").fetchall()
    return any(row[1] == column_name for row in rows)


def _add_column_if_missing(conn: sqlite3.Connection, table_name: str, column_name: str, column_def: str) -> bool:
    """Add ``column_name`` to ``table_name`` if absent; tolerate a racing ADD.

    The ``_has_column`` guard keeps the steady-state path a no-op, but the
    check-then-ALTER is a TOCTOU window: two connections running the same
    ``v_n -> v_{n+1}`` migration concurrently — or a version-skewed pair of
    writers, e.g. a stale installed package opening a DB the in-tree code is
    bootstrapping — can both observe the column missing before either commits
    its ALTER. SQLite then raises ``OperationalError: duplicate column name``
    for the loser. That is a benign idempotency outcome (the column now
    exists), so swallow *that specific* error and let the migration continue.
    Swallowing at the per-column level is deliberate: a block-level catch
    would skip the remaining migration steps and leave ``user_version`` unset.

    Returns ``True`` when this call performed the ALTER, ``False`` when the
    column was already present or was added concurrently.
    """
    if _has_column(conn, table_name, column_name):
        return False
    try:
        conn.execute(f"ALTER TABLE {table_name} ADD COLUMN {column_name} {column_def}")
    except sqlite3.OperationalError as exc:
        if "duplicate column name" in str(exc).lower():
            return False
        raise
    return True


def _has_index(conn: sqlite3.Connection, table_name: str, index_name: str) -> bool:
    rows = conn.execute(f"PRAGMA index_list({table_name})").fetchall()
    return any(str(row["name"]) == index_name for row in rows)


def _review_findings_finding_id_index_present(conn: sqlite3.Connection) -> bool:
    """Read-only probe for ``idx_review_findings_finding_id``.

    Must not start ``BEGIN IMMEDIATE`` and must not be wired into
    ``_handoff_schema_bootstrapped``: a 34-stamped file whose btree was
    dropped still heals via the post-COMMIT ensure on prepare. Doctor /
    init-state --check use this to distinguish a cured operator DB from a
    skip-scanning one.
    """
    return _has_index(conn, "review_findings", _REVIEW_FINDINGS_FINDING_ID_INDEX)


def _worker_reports_delivery_id_index_present(conn: sqlite3.Connection) -> bool:
    """Read-only probe for the unique worker-report delivery claim index."""
    return _has_index(conn, "worker_reports", "idx_worker_reports_delivery_id_unique")


def _concept_embeddings_hash_model_index_present(conn: sqlite3.Connection) -> bool:
    """Read-only probe for ``idx_concept_embeddings_hash_model``."""
    indexes = conn.execute("PRAGMA index_list(concept_embeddings)").fetchall()
    index = next((row for row in indexes if str(row["name"]) == "idx_concept_embeddings_hash_model"), None)
    if index is None:
        return False
    rows = conn.execute("PRAGMA index_info(idx_concept_embeddings_hash_model)").fetchall()
    columns = tuple(str(row["name"]) for row in sorted(rows, key=lambda row: int(row["seqno"])))
    expected = ("text_hash", "model_id")
    differences: list[str] = []
    if columns != expected:
        differences.append(f"expected columns {expected}, observed {columns}")
    if int(index["partial"]) != 0:
        differences.append(f"expected partial=0, observed partial={index['partial']}")
    if int(index["unique"]) != 0:
        differences.append(f"expected unique=0, observed unique={index['unique']}")
    key_rows = conn.execute("PRAGMA index_xinfo(idx_concept_embeddings_hash_model)").fetchall()
    collations = tuple(str(row["coll"]) for row in key_rows if int(row["key"]) == 1)
    if any(collation != "BINARY" for collation in collations):
        differences.append(f"expected BINARY key collation, observed {collations}")
    if differences:
        _log.warning(
            "idx_concept_embeddings_hash_model %s; left as is (no rebuild)",
            "; ".join(differences),
        )
    return True


def _review_findings_finding_id_index_in_stat1(conn: sqlite3.Connection) -> bool:
    """True when ``sqlite_stat1`` already names ``idx_review_findings_finding_id``.

    A missing ``sqlite_stat1`` table (never ANALYZE'd) or a catalog computed
    before this btree existed both return False so the ensure helper can
    refresh planner stats without rebuilding the index.
    """
    try:
        row = conn.execute(
            "SELECT 1 FROM sqlite_stat1 WHERE idx = ? LIMIT 1",
            (_REVIEW_FINDINGS_FINDING_ID_INDEX,),
        ).fetchone()
    except sqlite3.OperationalError as exc:
        if "no such table" in str(exc).lower():
            return False
        raise
    return row is not None


def _refresh_review_findings_planner_stats(conn: sqlite3.Connection, *, fail_open: bool = False) -> None:
    """Run ``ANALYZE review_findings`` when the finding_id btree is unnamed in ``sqlite_stat1``.

    ANALYZE is a write. The connection-open path must fail open on a busy
    database: stale planner statistics are a performance degradation, not a
    correctness break ([SECD-05 inverted], [RES-17], DBINTG-H-02). The
    explicit maintenance entry point (:func:`vacuum_handoff_connection`)
    calls this with ``fail_open=False`` so an operator vacuum still records
    stats via the exclusive-statement bound. Defense-in-depth skip while
    ``_bootstrap_handoff_schema`` holds BEGIN IMMEDIATE (the production gate
    is :func:`_ensure_review_findings_finding_id_index`).
    """
    global review_findings_analyze_skipped_count
    if _in_exclusive_bootstrap_transaction(conn):
        return
    if not _review_findings_finding_id_index_present(conn):
        return
    if _review_findings_finding_id_index_in_stat1(conn):
        return
    if not fail_open:
        _run_exclusive_sqlite_statement(conn, "ANALYZE review_findings")
        return
    # Deadline refreshes rewrite busy_timeout before every statement. Only the
    # busy_timeout bookkeeping bypasses execute; ANALYZE keeps lock tracking. The
    # tracked ANALYZE window is capped at the planner bound (zero: fail open, no wait).
    tracked = isinstance(conn, _TrackedConnection)
    timeout_execute = sqlite3.Connection.execute.__get__(conn) if tracked else conn.execute
    previous_busy = int(timeout_execute("PRAGMA busy_timeout").fetchone()[0])
    previous_cap = getattr(conn, "_handoff_busy_timeout_cap_ms", None) if tracked else None
    analyze_exc: BaseException | None = None
    work_exc: BaseException | None = None
    restore_exc: sqlite3.Error | None = None
    try:
        if tracked:
            bound = HANDOFF_PLANNER_STATS_BUSY_TIMEOUT_MS
            conn._handoff_busy_timeout_cap_ms = bound if previous_cap is None else min(bound, previous_cap)
        conn.execute(f"PRAGMA busy_timeout={HANDOFF_PLANNER_STATS_BUSY_TIMEOUT_MS};")
        conn.execute("ANALYZE review_findings")
    except sqlite3.OperationalError as exc:
        analyze_exc = exc
        if is_lock_contention_error(exc):
            with _obs_counter_lock:
                review_findings_analyze_skipped_count += 1
            _log.warning(
                "ANALYZE review_findings skipped on connect (database busy/locked); "
                "leaving stale planner stats [OBS-08]"
            )
        else:
            work_exc = exc
    except Exception as exc:
        analyze_exc = exc
        work_exc = exc
    finally:
        if tracked:
            conn._handoff_busy_timeout_cap_ms = previous_cap
        try:
            # A deadline refresh on the restore/readback would replace the saved
            # value, or raise before restoring if the budget expired.
            timeout_execute(f"PRAGMA busy_timeout={previous_busy};")
            restored = int(timeout_execute("PRAGMA busy_timeout").fetchone()[0])
            if restored != previous_busy:
                raise sqlite3.OperationalError(
                    f"PRAGMA busy_timeout restore readback {restored} != intended {previous_busy}"
                )
        except sqlite3.Error as exc:
            restore_exc = exc
            _log.warning(
                "failed to restore PRAGMA busy_timeout (previous=%s intended=%s) "
                "after ANALYZE review_findings: %s [OBS-08]",
                previous_busy,
                previous_busy,
                exc,
            )
    if restore_exc is not None:
        err = RuntimeError(
            "ANALYZE review_findings left busy_timeout unrestored "
            f"(intended {previous_busy} ms); connection is not healthy"
        )
        err.__cause__ = restore_exc
        if analyze_exc is not None:
            err.__context__ = analyze_exc
            err.__suppress_context__ = False
        raise err
    if work_exc is not None:
        raise work_exc


def _stamp_handoff_schema_version(conn: sqlite3.Connection, version: int) -> None:
    conn.execute(
        "INSERT OR REPLACE INTO schema_meta (key, value) VALUES (?, ?)",
        ("schema_version", int(version)),
    )


def _in_exclusive_bootstrap_transaction(conn: sqlite3.Connection) -> bool:
    """True while ``_bootstrap_handoff_schema`` holds ``BEGIN IMMEDIATE``.

    That helper sets ``isolation_level = None`` and then issues
    ``BEGIN IMMEDIATE``. Creating and rebuilding tables can install indexes
    in that window. ANALYZE runs after COMMIT.
    """
    return conn.isolation_level is None and conn.in_transaction


def _handoff_state_uses_task_keyed_rows(conn: sqlite3.Connection) -> bool:
    rows = conn.execute("PRAGMA table_info(handoff_state)").fetchall()
    task_ref_pk = next((int(row["pk"]) for row in rows if str(row["name"]) == "task_ref"), 0)
    id_pk = next((int(row["pk"]) for row in rows if str(row["name"]) == "id"), 0)
    return task_ref_pk == 1 and id_pk == 0


def _sqlite_objects_exist(conn: sqlite3.Connection, object_type: str, names: frozenset[str]) -> bool:
    rows = conn.execute(
        f"SELECT name FROM sqlite_master WHERE type = ? AND name IN ({','.join('?' for _ in names)})",
        (object_type, *sorted(names)),
    ).fetchall()
    return {str(row[0]) for row in rows} == names


def _required_columns_present(conn: sqlite3.Connection) -> bool:
    for manifest in (_HANDOFF_REQUIRED_BASE_COLUMNS, _HANDOFF_REQUIRED_COLUMNS):
        for table, columns in manifest.items():
            for column in columns:
                if not _has_column(conn, table, column):
                    return False
    return True


def handoff_schema_version(conn: sqlite3.Connection) -> int:
    """Return the DB's true schema version.

    Prefers ``schema_meta.schema_version`` when present. Falls back to
    ``PRAGMA user_version`` for pre-floor DBs that only stamped the old
    equality contract. Must not raise on a pre-floor DB.
    """
    try:
        row = conn.execute(
            "SELECT value FROM schema_meta WHERE key = ?",
            ("schema_version",),
        ).fetchone()
    except sqlite3.OperationalError:
        row = None
    if row is not None:
        return int(row[0])
    return int(conn.execute("PRAGMA user_version").fetchone()[0])


def _handoff_schema_bootstrapped(conn: sqlite3.Connection) -> bool:
    # True version lives in schema_meta; user_version is only the reader floor.
    # Comparing the floor to HANDOFF_SCHEMA_VERSION would re-migrate every open
    # after an additive bump (floor < true version).
    #
    # Indexes are intentionally not in this predicate. Putting
    # idx_review_findings_finding_id here would re-enter BEGIN IMMEDIATE on
    # a 34-stamped file whose btree was dropped; that file heals via the
    # post-COMMIT ensure in _prepare_handoff_connection instead. Doctor /
    # init-state --check use _review_findings_finding_id_index_present.
    if handoff_schema_version(conn) < HANDOFF_SCHEMA_VERSION:
        return False
    # A breaking floor bump must also reach databases already stamped at the
    # current true version. Otherwise an older writer can keep opening the DB
    # and append NULL delivery claims indefinitely.
    if int(conn.execute("PRAGMA user_version").fetchone()[0]) < MIN_COMPATIBLE_READER_VERSION:
        return False
    if not _sqlite_objects_exist(conn, "table", _HANDOFF_REQUIRED_TABLES):
        return False
    return (
        _required_columns_present(conn)
        and _sqlite_table_exists(conn, "lane_prep_metrics")
        and _native_validation_schema_present(conn)
        and lane_close_evidence.schema_present(conn)
        and _embed_dirty_schema_present(conn)
        and _taxonomy_schema_present(conn)
        and _taxonomy_metadata_present(conn)
        and (
            HANDOFF_SCHEMA_VERSION < _COMPACTION_ANCHOR_STAMP_SCHEMA_VERSION
            or (
                _compaction_anchor_stamp_schema_present(conn)
                and _compaction_anchor_health_schema_present(conn)
            )
        )
    )


def _handoff_fts_bootstrapped(conn: sqlite3.Connection) -> bool:
    return _sqlite_objects_exist(conn, "table", _HANDOFF_REQUIRED_FTS_TABLES) and _sqlite_objects_exist(
        conn,
        "trigger",
        _HANDOFF_REQUIRED_FTS_TRIGGERS,
    )


# ---------------------------------------------------------------------------
# FTS bootstrap
# ---------------------------------------------------------------------------


def _backfill_handoff_fts(conn: sqlite3.Connection, *, rebuild: bool = False) -> None:
    """Populate FTS tables for rows that existed before triggers were created."""
    pairs: list[tuple[str, str, str]] = [
        (
            "decisions",
            "decisions_fts",
            "INSERT INTO decisions_fts(rowid, body, record_id, task_ref, lane_id) "
            "SELECT id, decision || ' ' || COALESCE(rationale, ''), id, task_ref, lane_id "
            "FROM decisions",
        ),
        (
            "review_findings",
            "findings_fts",
            "INSERT INTO findings_fts(rowid, body, record_id, task_ref, lane_id, status) "
            "SELECT id, description || ' ' || COALESCE(fix, ''), id, task_ref, lane_id, status "
            "FROM review_findings",
        ),
        (
            "blockers",
            "blockers_fts",
            "INSERT INTO blockers_fts(rowid, body, record_id, task_ref, lane_id, status) "
            "SELECT id, description, id, task_ref, lane_id, status FROM blockers",
        ),
        (
            "next_actions",
            "actions_fts",
            "INSERT INTO actions_fts(rowid, body, record_id, task_ref, lane_id, status) "
            "SELECT id, action, id, task_ref, lane_id, status FROM next_actions",
        ),
        (
            "verified_tests",
            "verified_tests_fts",
            "INSERT INTO verified_tests_fts(rowid, body, record_id, task_ref, lane_id) "
            "SELECT id, command || ' ' || COALESCE(result, ''), id, task_ref, lane_id FROM verified_tests",
        ),
    ]
    existing_fts = {
        row[0]
        for row in conn.execute(
            f"SELECT name FROM sqlite_master WHERE type='table' AND name IN ({','.join('?' for _ in _HANDOFF_REQUIRED_FTS_TABLES)})",
            tuple(sorted(_HANDOFF_REQUIRED_FTS_TABLES)),
        ).fetchall()
    }
    for source_table, fts_table, backfill_sql in pairs:
        if fts_table not in existing_fts:
            continue
        if rebuild:
            conn.execute(f"DELETE FROM {fts_table}")
            conn.execute(backfill_sql)
            continue
        # Bounded existence probes, not COUNT(*). Measured 2026-08 on the live
        # 284 MB operator DB (treat as given):
        #   decisions n=9922 COUNT=17.59ms | decisions_fts COUNT=244.13ms | LIMIT 1: 0.05/0.02ms
        #   review_findings n=17883 COUNT=33.01ms | findings_fts COUNT=445.64ms | LIMIT 1: 0.05/0.02ms
        #   blockers n=437 COUNT=0.39ms | blockers_fts COUNT=5.39ms | LIMIT 1: 0.01/0.01ms
        #   next_actions n=66 COUNT=0.14ms | actions_fts COUNT=2.17ms | LIMIT 1: 0.01/0.01ms
        #   verified_tests n=1582 COUNT=0.82ms | verified_tests_fts COUNT=7.56ms | LIMIT 1: 0.02/0.01ms
        # Cold total per open: 756.8 ms. Warm (OS page cache hot): 16 ms.
        # LIMIT 1 equivalent: ~0.2 ms. FTS5 COUNT(*) has no shortcut — it walks
        # the shadow content table — so cost grows linearly with row count
        # forever. Do not "simplify" these probes back to COUNT(*). Semantics
        # unchanged: backfill iff the source has at least one row AND the FTS
        # twin has zero rows. Table names come only from the hardcoded pairs
        # list / _HANDOFF_REQUIRED_FTS_TABLES, never from caller input.
        source_nonempty = conn.execute(f"SELECT 1 FROM {source_table} LIMIT 1").fetchone() is not None
        if source_nonempty:
            fts_empty = conn.execute(f"SELECT 1 FROM {fts_table} LIMIT 1").fetchone() is None
            if fts_empty:
                conn.execute(backfill_sql)


def _fts5_module_missing(exc: sqlite3.OperationalError) -> bool:
    return "no such module: fts5" in str(exc).lower()


def _fts5_available(conn: sqlite3.Connection) -> bool:
    return any(row[0] == "fts5" for row in conn.execute("PRAGMA module_list"))


_HANDOFF_FTS_REBUILD_KEY = "handoff_fts_rebuild"


def _detach_unavailable_fts(conn: sqlite3.Connection) -> None:
    installed = _installed_triggers(conn, tuple(_HANDOFF_REQUIRED_FTS_TRIGGERS | _EMBED_SOURCE_FTS_TRIGGERS))
    if not installed:
        return
    # The module is needed to drop its virtual tables. Detach the write
    # triggers and rebuild the preserved indexes when FTS5 returns.
    conn.execute("SAVEPOINT detach_handoff_fts")
    try:
        for name in installed:
            conn.execute(f"DROP TRIGGER IF EXISTS {name}")
        if _HANDOFF_REQUIRED_FTS_TRIGGERS.intersection(installed):
            conn.execute("INSERT OR IGNORE INTO schema_meta(key, value) VALUES (?, 1)", (_HANDOFF_FTS_REBUILD_KEY,))
    except BaseException:
        conn.execute("ROLLBACK TO detach_handoff_fts")
        raise
    finally:
        conn.execute("RELEASE detach_handoff_fts")


def _install_handoff_fts_triggers(
    conn: sqlite3.Connection, execute_script: Callable[[sqlite3.Connection, str], None]
) -> None:
    if not _fts5_available(conn):
        return
    try:
        execute_script(conn, _HANDOFF_FTS_TRIGGERS_SQL)
    except sqlite3.OperationalError as exc:
        if "shadow table" not in str(exc).lower():
            raise
        _log.warning("FTS shadow-write trigger rejected (%s); using virtual-table fallback.", exc)
        execute_script(
            conn,
            _HANDOFF_FTS_TRIGGERS_SQL.replace(
                "UPDATE findings_fts_content\n    SET c2 = new.task_ref,\n        c3 = new.lane_id,\n        c4 = new.status\n    WHERE id = new.id;",
                "UPDATE findings_fts\n    SET task_ref = new.task_ref,\n        lane_id = new.lane_id,\n        status = new.status\n    WHERE rowid = new.id;",
            ),
        )


def _ensure_embed_source_fts(conn: sqlite3.Connection) -> None:
    """Install optional FTS for the content table and index any existing docs."""
    if not _fts5_available(conn):
        return
    existing = _sqlite_table_exists(conn, "embed_source_fts")
    if existing and _sqlite_objects_exist(conn, "trigger", _EMBED_SOURCE_FTS_TRIGGERS):
        return
    conn.execute("SAVEPOINT embed_source_fts_setup")
    try:
        _execute_sql_script(conn, _EMBED_SOURCE_FTS_SCHEMA_SQL)
        if existing or conn.execute("SELECT 1 FROM embed_source_lexical LIMIT 1").fetchone() is not None:
            conn.execute("INSERT INTO embed_source_fts(embed_source_fts) VALUES('rebuild')")
    except sqlite3.OperationalError as exc:
        conn.execute("ROLLBACK TO embed_source_fts_setup")
        if _fts5_module_missing(exc):
            _log.debug("Embedding source FTS5 unavailable on this SQLite build.")
        elif is_lock_contention_error(exc):
            _log.warning("Embedding source FTS setup skipped (%s); will retry on next connection.", exc)
        else:
            raise
    finally:
        conn.execute("RELEASE embed_source_fts_setup")


def _ensure_handoff_fts(conn: sqlite3.Connection) -> None:
    """Create FTS5 virtual tables, insert/update/delete triggers, and backfill existing rows."""
    if not _fts5_available(conn):
        _detach_unavailable_fts(conn)
        return
    rebuild_sql = "SELECT 1 FROM schema_meta WHERE key = ?"
    if conn.execute(rebuild_sql, (_HANDOFF_FTS_REBUILD_KEY,)).fetchone() is not None:
        with conn:
            conn.execute("BEGIN IMMEDIATE")
            if conn.execute(rebuild_sql, (_HANDOFF_FTS_REBUILD_KEY,)).fetchone() is not None:
                _execute_sql_script(conn, HANDOFF_FTS_SCHEMA_SQL)
                _install_handoff_fts_triggers(conn, _execute_sql_script)
                _backfill_handoff_fts(conn, rebuild=True)
                conn.execute("DELETE FROM schema_meta WHERE key = ?", (_HANDOFF_FTS_REBUILD_KEY,))
        return
    if _handoff_fts_bootstrapped(conn):
        # Existing installations can end up with empty FTS tables after manual
        # cleanup or partial recovery. Re-run the idempotent backfill so search
        # remains self-healing without requiring a schema rebuild.
        try:
            _backfill_handoff_fts(conn)
        except sqlite3.OperationalError as exc:
            if not _fts5_module_missing(exc):
                raise
        return
    try:
        _execute_handoff_setup_script(conn, HANDOFF_FTS_SCHEMA_SQL)
        _fts_expected = set(_HANDOFF_REQUIRED_FTS_TABLES)
        _fts_created = {
            row[0]
            for row in conn.execute(
                f"SELECT name FROM sqlite_master WHERE type='table' AND name IN ({','.join('?' for _ in _fts_expected)})",
                tuple(sorted(_fts_expected)),
            ).fetchall()
        }
        if _fts_created != _fts_expected:
            _log.warning(
                "FTS tables partially created (%s of %s); skipping trigger/backfill setup.",
                len(_fts_created),
                len(_fts_expected),
            )
            return
        _install_handoff_fts_triggers(conn, _execute_handoff_setup_script)
        _backfill_handoff_fts(conn)
    except sqlite3.OperationalError as exc:
        errstr = str(exc).lower()
        if _fts5_module_missing(exc):
            _log.debug("Handoff FTS5 unavailable on this SQLite build; structured search disabled.")
        elif "locked" in errstr or "no such table" in errstr:
            _log.warning("Handoff FTS setup skipped (%s); will retry on next connection.", exc)
        elif "vtable constructor failed" in errstr:
            _log.warning("Handoff FTS5 vtable corrupt (%s); dropping and recreating FTS tables.", exc)
            for _fts_table in sorted(_HANDOFF_REQUIRED_FTS_TABLES):
                conn.execute(f"DROP TABLE IF EXISTS {_fts_table}")
            _execute_handoff_setup_script(conn, HANDOFF_FTS_SCHEMA_SQL)
            _execute_handoff_setup_script(conn, _HANDOFF_FTS_TRIGGERS_SQL)
            _backfill_handoff_fts(conn)
        else:
            raise


# ---------------------------------------------------------------------------
# Schema migrations
# ---------------------------------------------------------------------------


def _ensure_review_findings_unique_index(conn: sqlite3.Connection) -> None:
    conn.execute(
        """
        CREATE UNIQUE INDEX IF NOT EXISTS idx_review_findings_task_finding_unique
        ON review_findings(task_ref, finding_id)
        """
    )


def _ensure_review_findings_finding_id_index(conn: sqlite3.Connection) -> None:
    """Non-unique ``finding_id``-leading index for finding_id-only writes.

    Production uniqueness stays ``(task_ref, finding_id)``; the same
    ``finding_id`` may appear under more than one ``task_ref``, so this
    index must not be UNIQUE.

    Must not run inside ``_bootstrap_handoff_schema``'s ``BEGIN IMMEDIATE``
    on the hot v33→v34 path. Building this btree over a large
    ``review_findings`` table (the operator DB has ~17k rows) would hold an
    exclusive write lock for the duration of the build and reproduce the
    stall this index exists to cure.

    Rebuild migrations (``_migrate_finding_lifecycle_states``,
    ``_migrate_review_findings_superseded_status``) may call this helper
    while ``_apply_handoff_migrations`` still holds that exclusive
    transaction: those paths already DROP/CREATE the table under
    ``BEGIN IMMEDIATE``, and the lock cost is dominated by the table copy,
    not the index restore. The v33 operator upgrade skips those rebuilds,
    so the hot path still creates the index after COMMIT via bootstrap /
    ``_prepare_handoff_connection``.

    ``CREATE INDEX IF NOT EXISTS`` is idempotent, so a concurrent opener
    arriving mid-build is safe; a process holding ``BEGIN IMMEDIATE`` for
    the duration of a standalone btree build (no table rebuild) is not.

    Planner-stats refresh (``ANALYZE review_findings``) is a write: it
    rewrites ``sqlite_stat1``. Unbounded ANALYZE on this helper — which
    ``_prepare_handoff_connection`` runs on every open — self-deadlocks a
    nested second connection while the first still holds RESERVED
    (DBINTG-H-02). The btree is still created here. ANALYZE is fail-open
    on the connect path and the fail-closed refresh lives on
    :func:`vacuum_handoff_connection` (the existing explicit maintenance
    entry point). ANALYZE is skipped while this helper runs inside the
    exclusive bootstrap transaction (rebuild path).

    SQLITE_BUSY/LOCKED on the CREATE INDEX write lock or on the
    ``PRAGMA index_list`` presence probe is in-band: catch via
    ``is_lock_contention_error``, leave the connection usable, and retry
    the idempotent CREATE on the next open. Callers on the bootstrap path
    do not wrap this helper, so an uncaught lock error here breaks schema
    preparation outright. Non-lock ``OperationalError`` still propagates.
    (``_refresh_review_findings_planner_stats(fail_open=True)`` already
    absorbs a locked ANALYZE under its own bounded busy_timeout.)
    """
    try:
        if not _review_findings_finding_id_index_present(conn):
            conn.execute(
                """
                CREATE INDEX IF NOT EXISTS idx_review_findings_finding_id
                ON review_findings(finding_id)
                """
            )
        if _in_exclusive_bootstrap_transaction(conn):
            return
        if not _review_findings_finding_id_index_present(conn):
            return
        _refresh_review_findings_planner_stats(conn, fail_open=True)
    except sqlite3.OperationalError as exc:
        if is_lock_contention_error(exc):
            _log.warning(
                "DB locked creating idx_review_findings_finding_id; CREATE INDEX IF NOT EXISTS will retry on next open"
            )
            return
        raise


def _ensure_worker_reports_delivery_id_index(conn: sqlite3.Connection) -> None:
    """Restore the unique delivery-claim index on every prepared open.

    The index is a syntactic prerequisite of every worker-report INSERT that
    uses ``ON CONFLICT(delivery_id)`` as well as the exactly-once boundary.
    ``CREATE UNIQUE INDEX`` distinguishes a clean dropped-index repair from a
    corrupt database containing duplicate non-NULL delivery ids: the former
    heals and the latter fails closed with ``IntegrityError``.
    """
    if not _worker_reports_delivery_id_index_present(conn):
        conn.execute(
            """
            CREATE UNIQUE INDEX IF NOT EXISTS idx_worker_reports_delivery_id_unique
            ON worker_reports(delivery_id)
            """
        )


def _ensure_concept_embeddings_hash_model_index(conn: sqlite3.Connection) -> None:
    """Index the per-row intern lookups performed under the backfill write lock.

    The backfill's ``BEGIN IMMEDIATE`` chunk runs two ``(text_hash, model_id)``
    lookups per row. On the 60k-row DB they took 1.35–1.62 s each as table
    scans, versus 0.0004 s with this index [DATA-20] [PERF-06].
    Probe-and-CREATE lock waits are bounded by HANDOFF_CONCEPT_EMBEDDINGS_INDEX_BUSY_TIMEOUT_MS
    (min(bound, remaining) on deadline connections); never run inside BEGIN IMMEDIATE.
    """
    # Deadline refreshes must retain the cap for the probe and CREATE. Only
    # busy_timeout bookkeeping bypasses execute; the DDL keeps lock tracking.
    tracked = isinstance(conn, _TrackedConnection)
    timeout_execute = sqlite3.Connection.execute.__get__(conn) if tracked else conn.execute
    previous_busy = int(timeout_execute("PRAGMA busy_timeout").fetchone()[0])
    previous_cap = getattr(conn, "_handoff_busy_timeout_cap_ms", None) if tracked else None
    work_exc: BaseException | None = None
    restore_exc: sqlite3.Error | None = None
    try:
        bound = HANDOFF_CONCEPT_EMBEDDINGS_INDEX_BUSY_TIMEOUT_MS
        if tracked:
            conn._handoff_busy_timeout_cap_ms = bound if previous_cap is None else min(bound, previous_cap)
        conn.execute(f"PRAGMA busy_timeout={bound};")
        if not _concept_embeddings_hash_model_index_present(conn):
            conn.execute(
                """
                CREATE INDEX IF NOT EXISTS idx_concept_embeddings_hash_model
                ON concept_embeddings(text_hash, model_id)
                """
            )
    except sqlite3.OperationalError as exc:
        if is_lock_contention_error(exc):
            _log.warning(
                "DB locked creating idx_concept_embeddings_hash_model; "
                "CREATE INDEX IF NOT EXISTS will retry on next open"
            )
        else:
            work_exc = exc
    except Exception as exc:
        work_exc = exc
    finally:
        if tracked:
            conn._handoff_busy_timeout_cap_ms = previous_cap
        try:
            # A deadline refresh on the restore/readback would replace the
            # saved value, or raise before restoring if the budget expired.
            timeout_execute(f"PRAGMA busy_timeout={previous_busy};")
            restored = int(timeout_execute("PRAGMA busy_timeout").fetchone()[0])
            if restored != previous_busy:
                raise sqlite3.OperationalError(
                    f"PRAGMA busy_timeout restore readback {restored} != intended {previous_busy}"
                )
        except sqlite3.Error as exc:
            restore_exc = exc
            _log.warning(
                "failed to restore PRAGMA busy_timeout (intended=%s) "
                "after idx_concept_embeddings_hash_model ensure: %s",
                previous_busy,
                exc,
            )
    if restore_exc is not None:
        err = RuntimeError(
            "idx_concept_embeddings_hash_model ensure left busy_timeout unrestored "
            f"(intended {previous_busy} ms); connection is not healthy"
        )
        err.__cause__ = restore_exc
        if work_exc is not None:
            err.__context__ = work_exc
            err.__suppress_context__ = False
            # Traceback formatting follows the explicit cause before context.
            restore_exc.__context__ = work_exc
            restore_exc.__suppress_context__ = False
        raise err
    if work_exc is not None:
        raise work_exc


def _dedupe_review_findings(conn: sqlite3.Connection, task_ref: str | None = None) -> int:
    query = """
        SELECT task_ref, finding_id, COUNT(*) AS dup_count
        FROM review_findings
        {where_clause}
        GROUP BY task_ref, finding_id
        HAVING COUNT(*) > 1
    """
    params: tuple[object, ...] = ()
    where_clause = ""
    if task_ref is not None:
        where_clause = "WHERE task_ref = ?"
        params = (task_ref,)
    duplicate_groups = conn.execute(query.format(where_clause=where_clause), params).fetchall()
    removed_rows = 0
    for group in duplicate_groups:
        group_task_ref = str(group["task_ref"])
        group_finding_id = str(group["finding_id"])
        rows = conn.execute(
            """
            SELECT *
            FROM review_findings
            WHERE task_ref = ? AND finding_id = ?
            ORDER BY COALESCE(resolved_at, created_at) DESC, id DESC
            """,
            (group_task_ref, group_finding_id),
        ).fetchall()
        if len(rows) <= 1:
            continue
        keep_row = rows[0]
        keep_id = int(keep_row["id"])
        values_by_column = {column: [row[column] for row in rows] for column in keep_row.keys()}
        merged_created_at = min(
            [str(value) for value in values_by_column["created_at"] if isinstance(value, str) and value.strip() != ""],
            default=keep_row["created_at"],
        )
        reopen_counts = [int(value) for value in values_by_column.get("reopen_count", []) if isinstance(value, int)]
        conn.execute(
            """
            UPDATE review_findings
            SET severity = ?,
                file_path = ?,
                line_start = ?,
                line_end = ?,
                description = ?,
                fix = ?,
                status = ?,
                review_mode = ?,
                session = ?,
                agent = ?,
                branch = ?,
                commit_sha = ?,
                resolution_notes = ?,
                reopen_count = ?,
                last_reopen_reason = ?,
                last_reopened_at = ?,
                resolved_at = ?,
                verification_evidence = ?,
                created_at = ?,
                updated_at = COALESCE(updated_at, ?)
            WHERE id = ?
            """,
            (
                keep_row["severity"],
                keep_row["file_path"],
                keep_row["line_start"],
                keep_row["line_end"],
                keep_row["description"],
                keep_row["fix"],
                keep_row["status"],
                keep_row["review_mode"],
                keep_row["session"],
                keep_row["agent"],
                keep_row["branch"],
                keep_row["commit_sha"],
                keep_row["resolution_notes"],
                max(reopen_counts) if reopen_counts else 0,
                keep_row["last_reopen_reason"],
                keep_row["last_reopened_at"],
                keep_row["resolved_at"],
                keep_row["verification_evidence"],
                merged_created_at,
                merged_created_at,
                keep_id,
            ),
        )
        ids_to_delete = [int(row["id"]) for row in rows if int(row["id"]) != keep_id]
        for row_id in ids_to_delete:
            conn.execute("DELETE FROM review_findings WHERE id = ?", (row_id,))
            removed_rows += 1
    return removed_rows


def _migrate_add_audit_tables(conn: sqlite3.Connection) -> None:
    """Create audit and terminal telemetry extension tables.

    Idempotent — safe to call on a DB that already has these tables.
    """
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS session_compactions (
            compaction_id TEXT PRIMARY KEY,
            session_id TEXT NOT NULL,
            harness TEXT NOT NULL,
            task_ref TEXT NOT NULL,
            turn_range TEXT NOT NULL,
            structured_summary_json TEXT NOT NULL,
            prose_residual TEXT,
            created_at TEXT NOT NULL DEFAULT (datetime('now'))
        )
        """
    )
    if not _has_index(conn, "session_compactions", "idx_session_compactions_task_recent"):
        conn.execute(
            "CREATE INDEX idx_session_compactions_task_recent ON session_compactions(task_ref, created_at DESC)"
        )
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS repo_instances (
            repo_instance_id TEXT PRIMARY KEY,
            workspace_root   TEXT,
            git_common_dir   TEXT,
            created_at       TEXT NOT NULL DEFAULT (datetime('now')),
            last_seen_at     TEXT NOT NULL DEFAULT (datetime('now'))
        )
        """
    )
    if not _has_index(conn, "repo_instances", "idx_repo_instances_last_seen_at"):
        conn.execute(
            "CREATE INDEX idx_repo_instances_last_seen_at ON repo_instances(last_seen_at DESC, repo_instance_id)"
        )
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS terminal_guard_events (
            event_key        TEXT PRIMARY KEY,
            repo_instance_id TEXT NOT NULL,
            task_ref         TEXT,
            worktree_path    TEXT,
            harness          TEXT NOT NULL,
            tool_name        TEXT NOT NULL,
            decision         TEXT NOT NULL CHECK (decision IN ('ask', 'block')),
            trigger          TEXT,
            native_tool_hint TEXT,
            command_preview  TEXT NOT NULL,
            policy_version   TEXT,
            policy_source    TEXT,
            fallback_source  TEXT,
            created_at       TEXT NOT NULL DEFAULT (datetime('now')),
            FOREIGN KEY (repo_instance_id) REFERENCES repo_instances(repo_instance_id)
        )
        """
    )
    if not _has_index(conn, "terminal_guard_events", "idx_terminal_guard_events_repo_created"):
        conn.execute(
            "CREATE INDEX idx_terminal_guard_events_repo_created "
            "ON terminal_guard_events(repo_instance_id, created_at DESC, event_key)"
        )
    if not _has_index(conn, "terminal_guard_events", "idx_terminal_guard_events_task_created"):
        conn.execute(
            "CREATE INDEX idx_terminal_guard_events_task_created "
            "ON terminal_guard_events(task_ref, created_at DESC, event_key)"
        )
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS touched_files (
            id            INTEGER PRIMARY KEY AUTOINCREMENT,
            task_ref      TEXT NOT NULL,
            file_path     TEXT NOT NULL,
            change_kind   TEXT NOT NULL CHECK (change_kind IN ('edit', 'add', 'delete')),
            session       TEXT,
            commit_sha    TEXT,
            lane_id       TEXT,
            agent         TEXT,
            branch        TEXT,
            touched_at    TEXT NOT NULL DEFAULT (datetime('now'))
        )
        """
    )
    if not _has_index(conn, "touched_files", "idx_touched_files_task_touched"):
        conn.execute("CREATE INDEX idx_touched_files_task_touched ON touched_files(task_ref, touched_at DESC, id DESC)")
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS test_traces (
            id               INTEGER PRIMARY KEY AUTOINCREMENT,
            verified_test_id INTEGER NOT NULL,
            task_ref         TEXT NOT NULL,
            trace_order      INTEGER NOT NULL DEFAULT 0,
            trace            TEXT NOT NULL,
            created_at       TEXT NOT NULL DEFAULT (datetime('now'))
        )
        """
    )
    if not _has_index(conn, "test_traces", "idx_test_traces_test_order"):
        conn.execute("CREATE INDEX idx_test_traces_test_order ON test_traces(verified_test_id, trace_order, id)")
    if not _has_index(conn, "test_traces", "idx_test_traces_task_created"):
        conn.execute("CREATE INDEX idx_test_traces_task_created ON test_traces(task_ref, created_at DESC, id DESC)")


_REVIEW_FINDINGS_COLUMN_EXTENSIONS: tuple[tuple[str, str], ...] = (
    ("lane_id", "TEXT"),
    ("resolution_notes", "TEXT"),
    ("reopen_count", "INTEGER NOT NULL DEFAULT 0"),
    ("last_reopen_reason", "TEXT"),
    ("last_reopened_at", "TEXT"),
    ("updated_at", "TEXT"),
    ("verification_evidence", "TEXT"),
    ("review_mode", "TEXT"),
    ("review_run_id", "TEXT"),
    ("merged_from_json", "TEXT"),
    ("harness", "TEXT"),
    ("reproduced_on_sha", "TEXT"),
    ("damage_kind", "TEXT CHECK (damage_kind IN ('executed', 'doc_check', 'none') OR damage_kind IS NULL)"),
    ("human_label", "TEXT CHECK (human_label IN ('defect', 'not_defect') OR human_label IS NULL)"),
)

# v45 review scope v2 columns. Added by _migrate_add_review_findings_impact_origin,
# which runs after every review_findings table rebuild (the v15/v9 rebuilds copy an
# explicit column list and would otherwise drop these). NULL keeps the legacy
# severity gate; the CHECKs mirror workbay_protocol.review_impact.
_REVIEW_FINDINGS_IMPACT_ORIGIN_COLUMNS: tuple[tuple[str, str], ...] = (
    ("failure_scenario", "TEXT"),
    ("impact_reason", "TEXT"),
    ("impact", "TEXT CHECK (impact IS NULL OR impact IN ('blocking', 'follow_up'))"),
    ("origin", "TEXT CHECK (origin IS NULL OR origin IN ('introduced', 'listed_open', 'pre_existing'))"),
)


def _add_review_findings_column_extensions(conn: sqlite3.Connection, table: str) -> bool:
    """ALTER additive review_findings columns onto ``table`` when it exists.

    Used for both the hot table and ``review_findings_archive`` so a later
    column-add cannot leave the archive twin frozen while INSERT copies the
    hot PRAGMA list.
    """
    if not _sqlite_table_exists(conn, table):
        return False
    added = False
    for column, column_def in _REVIEW_FINDINGS_COLUMN_EXTENSIONS:
        if _add_column_if_missing(conn, table, column, column_def):
            added = True
    if table == "review_findings_archive":
        if _add_column_if_missing(
            conn,
            table,
            "archived_at",
            "TEXT NOT NULL DEFAULT (datetime('now'))",
        ):
            added = True
    return added


def _migrate_add_column_extensions(conn: sqlite3.Connection) -> None:
    """Add incremental columns to core tables and backfill review_findings defaults. Idempotent."""
    for table in ("decisions", "blockers", "next_actions", "verified_tests"):
        _add_column_if_missing(conn, table, "lane_id", "TEXT")
    for column in ("model", "model_label", "reasoning_level"):
        _add_column_if_missing(conn, "decisions", column, "TEXT")
    _add_column_if_missing(conn, "decisions", "harness", "TEXT")
    for column in ("input_tokens", "output_tokens", "total_tokens"):
        _add_column_if_missing(conn, "decisions", column, "INTEGER")
    for column in (
        "cycle_n",
        "new_findings",
        "carried_findings",
        "regressed_findings",
        "input_tokens",
        "output_tokens",
        "wall_ms",
    ):
        _add_column_if_missing(conn, "review_runs", column, "INTEGER")
    for column in ("parent_run_id", "subject_sha", "judge_pin_json"):
        _add_column_if_missing(conn, "review_runs", column, "TEXT")
    needs_backfill = _add_review_findings_column_extensions(conn, "review_findings")
    _add_review_findings_column_extensions(conn, "review_findings_archive")
    if not needs_backfill:
        needs_backfill = (
            conn.execute(
                """
            SELECT 1
            FROM review_findings
            WHERE reopen_count IS NULL
               OR updated_at IS NULL
               OR TRIM(updated_at) = ''
            LIMIT 1
            """
            ).fetchone()
            is not None
        )
    if needs_backfill:
        conn.execute(
            """
            UPDATE review_findings
            SET reopen_count = COALESCE(reopen_count, 0),
                updated_at = COALESCE(NULLIF(TRIM(updated_at), ''), resolved_at, created_at, datetime('now'))
            """
        )
    _add_column_if_missing(conn, "lane_messages", "payload_json", "TEXT")
    _add_column_if_missing(conn, "lane_messages", "dispatch_id", "TEXT")
    # implementation note R8: retrofit workbay_release onto a pre-rebrand agent_errors table
    # (the rename left already-stamped DBs with the old workstate_release column  brand-check: allow
    # and no workbay_release, so inserts failed silently and telemetry went dark).
    if _sqlite_table_exists(conn, "agent_errors"):
        _add_column_if_missing(conn, "agent_errors", "workbay_release", "TEXT")
        _add_column_if_missing(conn, "agent_errors", "first_seen_at", "TEXT")
        _add_column_if_missing(conn, "agent_errors", "harvested_at", "TEXT")
    # implementation note S1: wall-clock duration for turn_metrics. Guard table existence:
    # on ancient DBs turn_metrics is first created later in _migrate_add_turn_metrics;
    # _add_column_if_missing would raise OperationalError: no such table.
    turn_metrics_present = (
        conn.execute("SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'turn_metrics' LIMIT 1").fetchone()
        is not None
    )
    if turn_metrics_present:
        _add_column_if_missing(conn, "turn_metrics", "duration_seconds", "REAL")
    if not _has_index(conn, "lane_messages", "idx_lane_messages_dispatch_id"):
        conn.execute(
            """
            CREATE UNIQUE INDEX idx_lane_messages_dispatch_id
            ON lane_messages(task_ref, lane_id, dispatch_id)
            WHERE dispatch_id IS NOT NULL
            """
        )
    # CHECK values must match WORKER_REPORT_OUTCOMES (lanes.py): HARM-A-006 added the
    # canonical 'no_actionable_work' (with 'no_work' retained as a legacy alias), so
    # the constraint must admit both or the daemon's no-work report violates it.
    _add_column_if_missing(
        conn,
        "worker_reports",
        "outcome",
        "TEXT CHECK (outcome IS NULL OR outcome IN "
        "('finished', 'failed', 'exhausted', 'stopped', 'no_actionable_work', 'no_work'))",
    )
    for column in ("model", "backend", "reasoning_effort", "speed", "tier", "test_cmd"):
        _add_column_if_missing(conn, "worktree_lanes", column, "TEXT")
    # Surviving dispatch observers read this column during the migration
    # probes, including when bootstrap has just recreated the lane table.
    _add_column_if_missing(conn, "worktree_lanes", "identity_seq", "INTEGER")
    _add_column_if_missing(conn, "handoff_state", "focus", "TEXT")
    _add_column_if_missing(conn, "decisions", "changed_files_json", "TEXT")
    _add_column_if_missing(conn, "decisions", "slice_number", "INTEGER")
    _add_column_if_missing(conn, "handoff_state", "target_branch", "TEXT")
    _add_column_if_missing(conn, "handoff_state", "target_worktree_path", "TEXT")
    _add_column_if_missing(conn, "handoff_state", "task_plan_path", "TEXT")
    if not _has_index(conn, "review_findings", "idx_review_findings_lane_status"):
        conn.execute("CREATE INDEX idx_review_findings_lane_status ON review_findings(lane_id, status)")
    # idx_review_findings_finding_id is not created here: this helper always
    # runs inside the exclusive bootstrap transaction. The v34 index is
    # installed after that transaction commits.


def _migrate_handoff_state_schema(conn: sqlite3.Connection) -> None:
    """Convert handoff_state from the legacy id-keyed schema to task_ref PRIMARY KEY. Idempotent."""
    if _handoff_state_uses_task_keyed_rows(conn):
        return
    conn.execute("ALTER TABLE handoff_state RENAME TO handoff_state_legacy_v4")
    conn.execute(
        """
        CREATE TABLE handoff_state (
            id                   INTEGER UNIQUE CHECK (id IS NULL OR id = 1),
            task_ref             TEXT PRIMARY KEY,
            objective            TEXT NOT NULL,
            focus                TEXT,
            status               TEXT NOT NULL DEFAULT 'in_progress'
                                 CHECK (status IN ('in_progress', 'blocked', 'review', 'done')),
            target_branch        TEXT,
            target_worktree_path TEXT,
            task_plan_path       TEXT,
            revision             INTEGER NOT NULL DEFAULT 0,
            updated_at           TEXT NOT NULL DEFAULT (datetime('now')),
            updated_by           TEXT,
            updated_branch       TEXT,
            updated_commit_sha   TEXT
        )
        """
    )
    conn.execute(
        """
        INSERT INTO handoff_state (
            id, task_ref, objective, focus, status,
            target_branch, target_worktree_path, revision,
            updated_at, updated_by, updated_branch, updated_commit_sha
        )
        SELECT
            CASE WHEN id = 1 THEN 1 ELSE NULL END,
            task_ref,
            objective,
            focus,
            status,
            target_branch,
            target_worktree_path,
            revision,
            updated_at,
            updated_by,
            updated_branch,
            updated_commit_sha
        FROM handoff_state_legacy_v4
        """
    )
    conn.execute("DROP TABLE handoff_state_legacy_v4")


def _migrate_add_turn_metrics(conn: sqlite3.Connection) -> None:
    """Create turn_metrics table and its query indexes. Idempotent.

    TODO(internal-followon): this DDL belongs in mcp-workbay-orchestrator bootstrap.
    """
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS turn_metrics (
            id            INTEGER PRIMARY KEY AUTOINCREMENT,
            task_ref      TEXT NOT NULL,
            lane_id       TEXT,
            session       TEXT NOT NULL,
            cycle         INTEGER,
            phase         TEXT NOT NULL,
            backend       TEXT NOT NULL,
            model         TEXT,
            thread_id     TEXT,
            turn_id       TEXT,
            input_tokens  INTEGER,
            output_tokens INTEGER,
            cached_input_tokens INTEGER,
            reasoning_output_tokens INTEGER,
            total_tokens  INTEGER,
            usage_source  TEXT
                          CHECK (usage_source IN ('observed', 'tokenizer_estimate', 'char_estimate', 'grok_context_delta') OR usage_source IS NULL),
            model_context_window INTEGER,
            prompt_tokens INTEGER,
            prompt_chars  INTEGER,
            prompt_token_source TEXT
                          CHECK (prompt_token_source IN ('observed', 'tokenizer_estimate', 'char_estimate') OR prompt_token_source IS NULL),
            utilization_ratio REAL,
            domain_signal_ratio REAL,
            pressure_level TEXT,
            attribution_json TEXT NOT NULL DEFAULT '{}',
            section_sizes_json TEXT NOT NULL DEFAULT '{}',
            raw_usage_json TEXT,
            duration_seconds REAL,
            created_at    TEXT NOT NULL DEFAULT (datetime('now'))
        )
        """
    )
    # Belt-and-suspenders for DBs whose turn_metrics was created before v29
    # (CREATE IF NOT EXISTS leaves an older shape untouched).
    _add_column_if_missing(conn, "turn_metrics", "duration_seconds", "REAL")
    if not _has_index(conn, "turn_metrics", "idx_turn_metrics_task_lane_created"):
        conn.execute(
            "CREATE INDEX idx_turn_metrics_task_lane_created "
            "ON turn_metrics(task_ref, lane_id, created_at DESC, id DESC)"
        )
    if not _has_index(conn, "turn_metrics", "idx_turn_metrics_task_backend_model"):
        conn.execute(
            "CREATE INDEX idx_turn_metrics_task_backend_model "
            "ON turn_metrics(task_ref, backend, model, created_at DESC, id DESC)"
        )


def _migrate_lane_prep_metrics(conn: sqlite3.Connection) -> None:
    """Move prep rows under the caller's transaction, retaining the raw attribution."""
    conn.execute(
        """
        WITH legacy AS (
            SELECT *, CASE WHEN json_valid(attribution_json) THEN attribution_json END AS valid_attribution
            FROM turn_metrics
            WHERE phase = 'lane_prep'
        )
        INSERT INTO lane_prep_metrics (
            task_ref, lane_id, session, cycle, backend, phys_footprint_mb,
            phys_footprint_source, pid, cost_class, attribution_json, created_at
        )
        SELECT task_ref, lane_id, session, cycle, backend,
               json_extract(valid_attribution, '$.phys_footprint_mb'),
               json_extract(valid_attribution, '$.phys_footprint_source'),
               json_extract(valid_attribution, '$.pid'),
               json_extract(valid_attribution, '$.cost_class'),
               attribution_json, created_at
        FROM legacy
        ORDER BY id
        """
    )
    conn.execute("DELETE FROM turn_metrics WHERE phase = 'lane_prep'")


def _turn_metrics_usage_source_allows_grok_context_delta(conn: sqlite3.Connection) -> bool:
    """Probe whether turn_metrics.usage_source CHECK accepts grok_context_delta."""
    if not _has_column(conn, "turn_metrics", "usage_source"):
        # Table missing or not yet created — CREATE path lands the widened CHECK.
        return True
    conn.execute("SAVEPOINT grok_context_delta_usage_probe")
    try:
        conn.execute(
            """
            INSERT INTO turn_metrics (
                task_ref, session, phase, backend, total_tokens, usage_source
            ) VALUES ('__probe__', 's', 'execution', 'probe', 1, 'grok_context_delta')
            """
        )
        conn.execute("DELETE FROM turn_metrics WHERE task_ref = '__probe__' AND session = 's'")
        conn.execute("RELEASE SAVEPOINT grok_context_delta_usage_probe")
        return True
    except sqlite3.IntegrityError:
        conn.execute("ROLLBACK TO SAVEPOINT grok_context_delta_usage_probe")
        conn.execute("RELEASE SAVEPOINT grok_context_delta_usage_probe")
        return False


def _migrate_turn_metrics_grok_context_delta(conn: sqlite3.Connection) -> None:
    """v25 -> v26: expand turn_metrics.usage_source CHECK for grok_context_delta.

    Idempotent — probes whether ``grok_context_delta`` inserts succeed before
    rebuilding. SQLite cannot ALTER a CHECK in place; rebuild is create-new +
    copy + drop + rename, then re-create query indexes (PR-0094-08).
    """
    if _turn_metrics_usage_source_allows_grok_context_delta(conn):
        return

    conn.execute("ALTER TABLE turn_metrics RENAME TO turn_metrics_legacy_v25")
    conn.execute(
        """
        CREATE TABLE turn_metrics (
            id            INTEGER PRIMARY KEY AUTOINCREMENT,
            task_ref      TEXT NOT NULL,
            lane_id       TEXT,
            session       TEXT NOT NULL,
            cycle         INTEGER,
            phase         TEXT NOT NULL,
            backend       TEXT NOT NULL,
            model         TEXT,
            thread_id     TEXT,
            turn_id       TEXT,
            input_tokens  INTEGER,
            output_tokens INTEGER,
            cached_input_tokens INTEGER,
            reasoning_output_tokens INTEGER,
            total_tokens  INTEGER,
            usage_source  TEXT
                          CHECK (usage_source IN ('observed', 'tokenizer_estimate', 'char_estimate', 'grok_context_delta') OR usage_source IS NULL),
            model_context_window INTEGER,
            prompt_tokens INTEGER,
            prompt_chars  INTEGER,
            prompt_token_source TEXT
                          CHECK (prompt_token_source IN ('observed', 'tokenizer_estimate', 'char_estimate') OR prompt_token_source IS NULL),
            utilization_ratio REAL,
            domain_signal_ratio REAL,
            pressure_level TEXT,
            attribution_json TEXT NOT NULL DEFAULT '{}',
            section_sizes_json TEXT NOT NULL DEFAULT '{}',
            raw_usage_json TEXT,
            duration_seconds REAL,
            created_at    TEXT NOT NULL DEFAULT (datetime('now'))
        )
        """
    )
    # Copy duration_seconds when the legacy table already has it (v29+ rebuild
    # path); otherwise NULL. PRAGMA-driven SELECT list avoids missing-column errors.
    legacy_cols = {str(row[1]) for row in conn.execute("PRAGMA table_info(turn_metrics_legacy_v25)").fetchall()}
    duration_select = "duration_seconds" if "duration_seconds" in legacy_cols else "NULL"
    conn.execute(
        f"""
        INSERT INTO turn_metrics (
            id, task_ref, lane_id, session, cycle, phase, backend, model,
            thread_id, turn_id, input_tokens, output_tokens, cached_input_tokens,
            reasoning_output_tokens, total_tokens, usage_source, model_context_window,
            prompt_tokens, prompt_chars, prompt_token_source, utilization_ratio,
            domain_signal_ratio, pressure_level, attribution_json, section_sizes_json,
            raw_usage_json, duration_seconds, created_at
        )
        SELECT
            id, task_ref, lane_id, session, cycle, phase, backend, model,
            thread_id, turn_id, input_tokens, output_tokens, cached_input_tokens,
            reasoning_output_tokens, total_tokens, usage_source, model_context_window,
            prompt_tokens, prompt_chars, prompt_token_source, utilization_ratio,
            domain_signal_ratio, pressure_level, attribution_json, section_sizes_json,
            raw_usage_json, {duration_select}, created_at
        FROM turn_metrics_legacy_v25
        """
    )
    conn.execute("DROP TABLE turn_metrics_legacy_v25")
    if not _has_index(conn, "turn_metrics", "idx_turn_metrics_task_lane_created"):
        conn.execute(
            "CREATE INDEX idx_turn_metrics_task_lane_created "
            "ON turn_metrics(task_ref, lane_id, created_at DESC, id DESC)"
        )
    if not _has_index(conn, "turn_metrics", "idx_turn_metrics_task_backend_model"):
        conn.execute(
            "CREATE INDEX idx_turn_metrics_task_backend_model "
            "ON turn_metrics(task_ref, backend, model, created_at DESC, id DESC)"
        )


def _migrate_add_compaction_settings(conn: sqlite3.Connection) -> None:
    """Create the internal compaction_settings table on warm-start.

    Idempotent — safe to call on a DB that already has the table. The
    UNIQUE index on (scope_kind, COALESCE(task_ref,'')) makes the
    workspace-default row a singleton; task-scoped rows carry a non-null
    task_ref and do not collide with the workspace row.
    """
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS compaction_settings (
            id          INTEGER PRIMARY KEY AUTOINCREMENT,
            scope_kind  TEXT NOT NULL CHECK (scope_kind IN ('task', 'workspace')),
            task_ref    TEXT,
            enabled     INTEGER NOT NULL CHECK (enabled IN (0, 1)),
            updated_at  TEXT NOT NULL DEFAULT (datetime('now')),
            updated_by  TEXT
        )
        """
    )
    if not _has_index(conn, "compaction_settings", "uq_compaction_settings_scope"):
        conn.execute(
            "CREATE UNIQUE INDEX uq_compaction_settings_scope "
            "ON compaction_settings(scope_kind, COALESCE(task_ref, ''))"
        )


def _migrate_finding_lifecycle_states(conn: sqlite3.Connection) -> None:
    """internal v10 -> v11: add the two-anchor finding lifecycle columns,
    expand the review_findings.status CHECK to permit 'resolved_on_branch'
    and 'integrated', and add handoff_state.last_observed_integration_sha
    for opportunistic integrate-reconcile debouncing.

    Idempotent — probes for the new column before rebuilding the table.
    The CHECK expansion requires a table rebuild (SQLite cannot ALTER
    a CHECK constraint in place); the same rebuild lands the new
    resolved_on_branch_at_* / integrated_at_* columns.
    """
    if not _has_column(conn, "review_findings", "resolved_on_branch_at_commit"):
        conn.execute("ALTER TABLE review_findings RENAME TO review_findings_legacy_v9")
        conn.execute(
            """
            CREATE TABLE review_findings (
                id            INTEGER PRIMARY KEY AUTOINCREMENT,
                task_ref      TEXT NOT NULL,
                lane_id       TEXT,
                finding_id    TEXT NOT NULL,
                severity      TEXT NOT NULL CHECK (severity IN ('high', 'medium', 'low')),
                file_path     TEXT NOT NULL,
                line_start    INTEGER,
                line_end      INTEGER,
                description   TEXT NOT NULL,
                fix           TEXT,
                status        TEXT NOT NULL DEFAULT 'open'
                              CHECK (status IN ('open', 'fixed', 'wontfix', 'deferred', 'resolved_on_branch', 'integrated', 'superseded')),
                review_mode   TEXT
                              CHECK (review_mode IN ('branch', 'release_audit', 'planning') OR review_mode IS NULL),
                review_run_id TEXT,
                session       TEXT NOT NULL,
                agent         TEXT,
                harness       TEXT,
                branch        TEXT,
                commit_sha    TEXT,
                resolution_notes TEXT,
                reopen_count  INTEGER NOT NULL DEFAULT 0,
                last_reopen_reason TEXT,
                last_reopened_at TEXT,
                resolved_at   TEXT,
                verification_evidence TEXT,
                merged_from_json TEXT,
                resolved_on_branch_at_commit TEXT,
                resolved_on_branch_ref       TEXT,
                resolved_on_branch_at_ts     TEXT,
                integrated_at_commit         TEXT,
                integrated_at_ref            TEXT,
                integrated_at_ts             TEXT,
                created_at    TEXT NOT NULL DEFAULT (datetime('now')),
                updated_at    TEXT NOT NULL DEFAULT (datetime('now'))
            )
            """
        )
        conn.execute(
            """
            INSERT INTO review_findings (
                id, task_ref, lane_id, finding_id, severity, file_path,
                line_start, line_end, description, fix, status,
                review_mode, review_run_id, session, agent, harness, branch, commit_sha,
                resolution_notes, reopen_count, last_reopen_reason,
                last_reopened_at, resolved_at, verification_evidence,
                merged_from_json, created_at, updated_at
            )
            SELECT
                id, task_ref, lane_id, finding_id, severity, file_path,
                line_start, line_end, description, fix, status,
                review_mode, review_run_id, session, agent, harness, branch, commit_sha,
                resolution_notes, reopen_count, last_reopen_reason,
                last_reopened_at, resolved_at, verification_evidence,
                merged_from_json, created_at, updated_at
            FROM review_findings_legacy_v9
            """
        )
        conn.execute("DROP TABLE review_findings_legacy_v9")
        if not _has_index(conn, "review_findings", "idx_review_findings_task_status"):
            conn.execute("CREATE INDEX idx_review_findings_task_status ON review_findings(task_ref, status, severity)")
        if not _has_index(conn, "review_findings", "idx_review_findings_lane_status"):
            conn.execute("CREATE INDEX idx_review_findings_lane_status ON review_findings(lane_id, status)")
        _ensure_review_findings_finding_id_index(conn)
        # Re-create the FTS triggers — they were dropped together with the legacy table.
        # NOTE: must not use ``executescript`` here — it issues an implicit
        # COMMIT, which would break the atomicity of the surrounding
        # ``_bootstrap_handoff_schema`` BEGIN IMMEDIATE transaction.
        try:
            _install_handoff_fts_triggers(conn, _execute_sql_script)
        except sqlite3.OperationalError:
            # No FTS — fine, triggers only matter when the virtual tables exist.
            pass
    _add_column_if_missing(conn, "handoff_state", "last_observed_integration_sha", "TEXT")


def _review_findings_status_check_allows_superseded(conn: sqlite3.Connection) -> bool:
    conn.execute("SAVEPOINT superseded_status_probe")
    try:
        conn.execute(
            """
            INSERT INTO review_findings (
                finding_id, task_ref, severity, status, file_path, description, session
            ) VALUES ('__superseded_status_probe__', '__probe__', 'low', 'superseded', 'p.py', 'probe', 's')
            """
        )
        conn.execute("DELETE FROM review_findings WHERE finding_id = '__superseded_status_probe__'")
        conn.execute("RELEASE SAVEPOINT superseded_status_probe")
        return True
    except sqlite3.IntegrityError:
        conn.execute("ROLLBACK TO SAVEPOINT superseded_status_probe")
        conn.execute("RELEASE SAVEPOINT superseded_status_probe")
        return False


def _migrate_review_findings_superseded_status(conn: sqlite3.Connection) -> None:
    """v15 -> v16: expand review_findings.status CHECK to permit superseded.

    Idempotent — probes whether superseded inserts succeed before rebuilding.
    The CHECK expansion requires a table rebuild; recreate task/lane indexes
    and findings FTS triggers afterward.
    """
    if _review_findings_status_check_allows_superseded(conn):
        return

    conn.execute("ALTER TABLE review_findings RENAME TO review_findings_legacy_superseded_v15")
    conn.execute(
        """
        CREATE TABLE review_findings (
            id            INTEGER PRIMARY KEY AUTOINCREMENT,
            task_ref      TEXT NOT NULL,
            lane_id       TEXT,
            finding_id    TEXT NOT NULL,
            severity      TEXT NOT NULL CHECK (severity IN ('high', 'medium', 'low')),
            file_path     TEXT NOT NULL,
            line_start    INTEGER,
            line_end      INTEGER,
            description   TEXT NOT NULL,
            fix           TEXT,
            status        TEXT NOT NULL DEFAULT 'open'
                          CHECK (status IN ('open', 'fixed', 'wontfix', 'deferred', 'resolved_on_branch', 'integrated', 'superseded')),
            review_mode   TEXT
                          CHECK (review_mode IN ('branch', 'release_audit', 'planning') OR review_mode IS NULL),
            review_run_id TEXT,
            session       TEXT NOT NULL,
            agent         TEXT,
            harness       TEXT,
            branch        TEXT,
            commit_sha    TEXT,
            resolution_notes TEXT,
            reopen_count  INTEGER NOT NULL DEFAULT 0,
            last_reopen_reason TEXT,
            last_reopened_at TEXT,
            resolved_at   TEXT,
            verification_evidence TEXT,
            merged_from_json TEXT,
            resolved_on_branch_at_commit TEXT,
            resolved_on_branch_ref       TEXT,
            resolved_on_branch_at_ts     TEXT,
            integrated_at_commit         TEXT,
            integrated_at_ref            TEXT,
            integrated_at_ts             TEXT,
            created_at    TEXT NOT NULL DEFAULT (datetime('now')),
            updated_at    TEXT NOT NULL DEFAULT (datetime('now'))
        )
        """
    )
    conn.execute(
        """
        INSERT INTO review_findings (
            id, task_ref, lane_id, finding_id, severity, file_path,
            line_start, line_end, description, fix, status,
            review_mode, review_run_id, session, agent, harness, branch, commit_sha,
            resolution_notes, reopen_count, last_reopen_reason,
            last_reopened_at, resolved_at, verification_evidence,
            merged_from_json, resolved_on_branch_at_commit, resolved_on_branch_ref,
            resolved_on_branch_at_ts, integrated_at_commit, integrated_at_ref,
            integrated_at_ts, created_at, updated_at
        )
        SELECT
            id, task_ref, lane_id, finding_id, severity, file_path,
            line_start, line_end, description, fix, status,
            review_mode, review_run_id, session, agent, harness, branch, commit_sha,
            resolution_notes, reopen_count, last_reopen_reason,
            last_reopened_at, resolved_at, verification_evidence,
            merged_from_json, resolved_on_branch_at_commit, resolved_on_branch_ref,
            resolved_on_branch_at_ts, integrated_at_commit, integrated_at_ref,
            integrated_at_ts, created_at, updated_at
        FROM review_findings_legacy_superseded_v15
        """
    )
    conn.execute("DROP TABLE review_findings_legacy_superseded_v15")
    if not _has_index(conn, "review_findings", "idx_review_findings_task_status"):
        conn.execute("CREATE INDEX idx_review_findings_task_status ON review_findings(task_ref, status, severity)")
    if not _has_index(conn, "review_findings", "idx_review_findings_lane_status"):
        conn.execute("CREATE INDEX idx_review_findings_lane_status ON review_findings(lane_id, status)")
    _ensure_review_findings_finding_id_index(conn)
    try:
        _install_handoff_fts_triggers(conn, _execute_sql_script)
    except sqlite3.OperationalError:
        pass


def _migrate_add_compaction_savings(conn: sqlite3.Connection) -> None:
    """Add ``tokens_saved_estimate`` to ``session_compactions`` (v12→v13)."""
    _add_column_if_missing(conn, "session_compactions", "tokens_saved_estimate", "INTEGER")


def _migrate_add_session_reinjection_semantic_detail(conn: sqlite3.Connection) -> None:
    """Add ``session_reinjections.semantic_detail_json`` (v17→v18). Idempotent."""
    _add_column_if_missing(conn, "session_reinjections", "semantic_detail_json", "TEXT")


def _migrate_add_session_reinjections(conn: sqlite3.Connection) -> None:
    """Create ``session_reinjections`` telemetry table (v13→v14). Idempotent."""
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS session_reinjections (
            reinjection_id TEXT PRIMARY KEY,
            session_id TEXT NOT NULL,
            harness TEXT NOT NULL,
            task_ref TEXT NOT NULL,
            compaction_id TEXT,
            source TEXT NOT NULL,
            emitted_chars INTEGER NOT NULL,
            arm TEXT,
            created_at TEXT NOT NULL DEFAULT (datetime('now')),
            FOREIGN KEY (compaction_id) REFERENCES session_compactions(compaction_id)
        )
        """
    )
    if not _has_index(conn, "session_reinjections", "idx_session_reinjections_task_recent"):
        conn.execute(
            "CREATE INDEX idx_session_reinjections_task_recent ON session_reinjections(task_ref, created_at DESC)"
        )
    if not _has_index(conn, "session_reinjections", "idx_session_reinjections_compaction"):
        conn.execute("CREATE INDEX idx_session_reinjections_compaction ON session_reinjections(compaction_id)")


def _migrate_add_orientation_reads(conn: sqlite3.Connection) -> None:
    """Create ``orientation_reads`` telemetry table (v20→v21). Idempotent."""
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS orientation_reads (
            id                 INTEGER PRIMARY KEY AUTOINCREMENT,
            tool               TEXT NOT NULL,
            task_ref           TEXT NOT NULL,
            resolution_outcome TEXT NOT NULL,
            harness            TEXT NOT NULL,
            source             TEXT,
            session            TEXT,
            read_profile       TEXT,
            created_at         TEXT NOT NULL DEFAULT (datetime('now'))
        )
        """
    )
    if not _has_index(conn, "orientation_reads", "idx_orientation_reads_task_recent"):
        conn.execute("CREATE INDEX idx_orientation_reads_task_recent ON orientation_reads(task_ref, created_at DESC)")


def _migrate_add_concept_embeddings(conn: sqlite3.Connection) -> None:
    """Create the ``concept_embeddings`` durable embedding store (v14->v15). Idempotent.

    Canonical little-endian float32 vector BLOBs keyed by
    ``(entity_kind, entity_id)``; ``text_hash`` gates re-embed on text change.
    The vector BLOB is the single source of truth; any sqlite-vec/vec0 ranking
    index is deferred to internal where the ranking consumer exists.
    """
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS concept_embeddings (
            entity_kind TEXT NOT NULL,
            entity_id   TEXT NOT NULL,
            task_ref    TEXT NOT NULL,
            text_hash   TEXT NOT NULL,
            dim         INTEGER NOT NULL,
            vector      BLOB NOT NULL,
            model_id    TEXT NOT NULL,
            created_at  TEXT NOT NULL DEFAULT (datetime('now')),
            PRIMARY KEY (entity_kind, entity_id)
        )
        """
    )
    if not _has_index(conn, "concept_embeddings", "idx_concept_embeddings_task"):
        conn.execute("CREATE INDEX idx_concept_embeddings_task ON concept_embeddings(task_ref, entity_kind)")


def _migrate_add_compaction_anchor_vector(conn: sqlite3.Connection) -> None:
    """Add ``session_compactions.anchor_vector`` BLOB (v14->v15). Idempotent.

    Persisted transcript-anchor vector composed at compaction (Stop) time for
    semantic reinjection; the column writer/reader lands in internal.
    """
    _add_column_if_missing(conn, "session_compactions", "anchor_vector", "BLOB")


_COMPACTION_ANCHOR_COLUMNS = {
    "anchor_model_id": "TEXT",
    "versioned_anchor_vector": "BLOB",
    "anchor_source_hash": "TEXT",
    "anchor_row_generation": "TEXT",
}
_COMPACTION_ANCHOR_TRIGGERS = frozenset(
    {
        "session_compactions_assign_anchor_generation",
        "session_compactions_mark_anchor_stamp",
        "session_compactions_mark_versioned_anchor",
        "session_compactions_finish_anchor_write",
        "session_compactions_clear_stale_anchor_stamp",
        "session_compactions_invalidate_prose_anchor",
    }
)


def _compaction_anchor_stamp_schema_present(conn: sqlite3.Connection) -> bool:
    columns = {row[1] for row in conn.execute("PRAGMA table_info(session_compactions)")}
    return (
        "anchor_vector" in columns
        and _COMPACTION_ANCHOR_COLUMNS.keys() <= columns
        and _sqlite_table_exists(conn, "_anchor_stamp_write_guard")
        and _sqlite_objects_exist(conn, "trigger", _COMPACTION_ANCHOR_TRIGGERS)
    )


def _compaction_anchor_health_schema_present(conn: sqlite3.Connection) -> bool:
    columns = {row[1] for row in conn.execute("PRAGMA table_info(embed_health)")}
    return _ANCHOR_HEALTH_COLUMNS.keys() <= columns


def _migrate_compaction_anchor_stamp(conn: sqlite3.Connection) -> None:
    """Install the v54 columns and mixed-version fence in the bootstrap transaction."""
    if HANDOFF_SCHEMA_VERSION < _COMPACTION_ANCHOR_STAMP_SCHEMA_VERSION or _compaction_anchor_stamp_schema_present(conn):
        return
    for name, column_type in _COMPACTION_ANCHOR_COLUMNS.items():
        _add_column_if_missing(conn, "session_compactions", name, column_type)
    from .embeddings.model_pin import EMBEDDING_DIM, PRODUCTION_ANCHOR_MODEL_ID

    for name in (
        *sorted(_COMPACTION_ANCHOR_TRIGGERS),
        "session_compactions_mark_anchor_vector",
        "session_compactions_finish_anchor_stamp",
    ):
        conn.execute(f"DROP TRIGGER IF EXISTS {name}")

    # SQLite runs these AFTER triggers in reverse creation order. Mark the
    # explicit SET targets on a successful row, apply the vector write, then
    # discard its marks and invalidate any anchor derived from edited prose.
    _execute_sql_script(conn, f"""
        DROP TABLE IF EXISTS _anchor_stamp_write_guard;
        CREATE TABLE _anchor_stamp_write_guard (
            compaction_rowid INTEGER PRIMARY KEY,
            stamp_written INTEGER NOT NULL DEFAULT 0,
            versioned_written INTEGER NOT NULL DEFAULT 0
        );
        CREATE TRIGGER session_compactions_assign_anchor_generation
        AFTER INSERT ON session_compactions
        BEGIN
            UPDATE session_compactions SET anchor_row_generation = lower(hex(randomblob(16)))
            WHERE rowid = NEW.rowid;
        END;
        CREATE TRIGGER session_compactions_invalidate_prose_anchor
        AFTER UPDATE OF prose_residual ON session_compactions
        WHEN OLD.anchor_source_hash IS NOT NULL AND NEW.prose_residual IS NOT OLD.prose_residual
        BEGIN
            UPDATE session_compactions
            SET anchor_vector = NULL, versioned_anchor_vector = NULL, anchor_model_id = NULL, anchor_source_hash = NULL
            WHERE rowid = NEW.rowid;
        END;
        CREATE TRIGGER session_compactions_finish_anchor_write
        AFTER UPDATE OF anchor_model_id, versioned_anchor_vector ON session_compactions
        BEGIN
            DELETE FROM _anchor_stamp_write_guard WHERE compaction_rowid = NEW.rowid;
        END;
        CREATE TRIGGER session_compactions_clear_stale_anchor_stamp
        AFTER UPDATE OF anchor_vector ON session_compactions
        BEGIN
            UPDATE session_compactions
            SET anchor_model_id = NULL, versioned_anchor_vector = NULL, anchor_source_hash = NULL
            WHERE rowid = NEW.rowid
              AND (NEW.anchor_model_id IS NOT NULL OR NEW.versioned_anchor_vector IS NOT NULL
                   OR NEW.anchor_source_hash IS NOT NULL)
              AND NOT EXISTS (
                  SELECT 1 FROM _anchor_stamp_write_guard WHERE compaction_rowid = NEW.rowid AND stamp_written = 1
              );
            UPDATE session_compactions
            SET versioned_anchor_vector = NEW.anchor_vector, anchor_model_id = NEW.anchor_model_id,
                anchor_vector = CASE WHEN NEW.anchor_model_id = '{PRODUCTION_ANCHOR_MODEL_ID}'
                                          AND length(NEW.anchor_vector) = {EMBEDDING_DIM}
                                     THEN NEW.anchor_vector END
            WHERE rowid = NEW.rowid
              AND EXISTS (
                  SELECT 1 FROM _anchor_stamp_write_guard
                  WHERE compaction_rowid = NEW.rowid AND stamp_written = 1 AND versioned_written = 0
              );
        END;
        CREATE TRIGGER session_compactions_mark_anchor_stamp
        AFTER UPDATE OF anchor_model_id ON session_compactions
        WHEN NEW.anchor_model_id IS NOT NULL
        BEGIN
            INSERT INTO _anchor_stamp_write_guard(compaction_rowid, stamp_written) VALUES (NEW.rowid, 1)
            ON CONFLICT(compaction_rowid) DO UPDATE SET stamp_written = 1;
        END;
        CREATE TRIGGER session_compactions_mark_versioned_anchor
        AFTER UPDATE OF versioned_anchor_vector ON session_compactions
        BEGIN
            INSERT INTO _anchor_stamp_write_guard(compaction_rowid, versioned_written) VALUES (NEW.rowid, 1)
            ON CONFLICT(compaction_rowid) DO UPDATE SET versioned_written = 1;
        END;
        UPDATE session_compactions SET anchor_row_generation = lower(hex(randomblob(16)))
        WHERE anchor_row_generation IS NULL;
    """)
    # Move alternate anchors written by the original v54 implementation out of
    # the column consumed by v51–v53 readers. Keep their existing provenance.
    conn.execute(
        """UPDATE session_compactions
           SET versioned_anchor_vector = COALESCE(versioned_anchor_vector, anchor_vector),
               anchor_vector = NULL, anchor_model_id = anchor_model_id
           WHERE anchor_vector IS NOT NULL AND anchor_model_id IS NOT NULL
             AND (anchor_model_id <> ? OR length(anchor_vector) <> ?)""",
        (PRODUCTION_ANCHOR_MODEL_ID, EMBEDDING_DIM),
    )


def _read_compaction_anchor_identity(
    conn: sqlite3.Connection, compaction_id: str, task_ref: str
) -> tuple[int, str, str | None] | None:
    """Fingerprint the persisted source and row incarnation, including on pre-v54 databases."""
    generation = "anchor_row_generation" if _has_column(conn, "session_compactions", "anchor_row_generation") else "NULL"
    row = conn.execute(
        f"""SELECT rowid, prose_residual, structured_summary_json, {generation}
            FROM session_compactions WHERE compaction_id = ? AND task_ref = ?""",
        (compaction_id, task_ref),
    ).fetchone()
    if row is None:
        return None
    return int(row[0]), hashlib.sha256(json.dumps(tuple(row)[1:]).encode("utf-8")).hexdigest(), row[3]


def _migrate_add_agent_errors(conn: sqlite3.Connection) -> None:
    """Create agent_errors table and its query indexes. Idempotent.

    v12 (internal / implementation note): durable agent-side error telemetry
    ledger, modeled on terminal_guard_events.
    """
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS agent_errors (
            id                INTEGER PRIMARY KEY AUTOINCREMENT,
            repo_instance_id  TEXT NOT NULL DEFAULT '',
            task_ref          TEXT,
            harness           TEXT NOT NULL DEFAULT 'unknown',
            error_class       TEXT NOT NULL,
            summary           TEXT NOT NULL,
            detail            TEXT,
            tool_name         TEXT,
            command_preview   TEXT,
            package_name      TEXT,
            package_version   TEXT,
            workbay_release TEXT,
            occurrence_count  INTEGER NOT NULL DEFAULT 1,
            created_at        TEXT NOT NULL DEFAULT (datetime('now')),
            first_seen_at     TEXT,
            last_seen_at      TEXT NOT NULL DEFAULT (datetime('now')),
            harvested_at      TEXT,
            FOREIGN KEY (repo_instance_id) REFERENCES repo_instances(repo_instance_id)
        )
        """
    )
    _add_column_if_missing(conn, "agent_errors", "first_seen_at", "TEXT")
    _add_column_if_missing(conn, "agent_errors", "harvested_at", "TEXT")
    conn.execute(
        "CREATE INDEX IF NOT EXISTS idx_agent_errors_repo_created ON agent_errors(repo_instance_id, created_at DESC)"
    )
    conn.execute(
        "CREATE INDEX IF NOT EXISTS idx_agent_errors_class_created ON agent_errors(error_class, created_at DESC)"
    )
    conn.execute(
        "CREATE INDEX IF NOT EXISTS idx_agent_errors_dedup "
        "ON agent_errors(error_class, summary, task_ref, last_seen_at DESC)"
    )


def _split_sql_script(script: str) -> list[str]:
    """Split a SQL script into individual complete statements.

    ``sqlite3.complete_statement`` gates each candidate split so trigger
    bodies (``CREATE TRIGGER ... BEGIN ...; ...; END;``) are not broken at
    their inner semicolons. Blank and ``--`` comment-only lines are dropped.
    Limitation: a line that ends a statement must end with ``;`` (no
    trailing same-line comment after the semicolon); the schema constants
    in this module follow that convention, and the guard tests in
    tests/test_schema_migrations.py assert split integrity for both
    ``HANDOFF_SCHEMA_SQL`` and ``_HANDOFF_FTS_TRIGGERS_SQL``.
    """
    statements: list[str] = []
    buffer: list[str] = []
    for line in script.splitlines():
        stripped = line.strip()
        if not stripped or stripped.startswith("--"):
            continue
        buffer.append(line)
        if stripped.endswith(";") and sqlite3.complete_statement("\n".join(buffer)):
            statements.append("\n".join(buffer))
            buffer = []
    if buffer:
        statements.append("\n".join(buffer))
    return statements


def _execute_sql_script(conn: sqlite3.Connection, script: str) -> None:
    """Run a multi-statement SQL script without ``executescript``'s implicit commit."""
    for statement in _split_sql_script(script):
        conn.execute(statement)


def _execute_handoff_setup_script(conn: sqlite3.Connection, script: str) -> None:
    """Preserve executescript's initial commit while bounding each setup statement."""
    if getattr(conn, "_handoff_deadline", None) is None:
        conn.executescript(script)
    else:
        conn.commit()
        _execute_sql_script(conn, script)


def _worker_reports_outcome_allows_no_actionable_work(conn: sqlite3.Connection) -> bool:
    """Probe whether worker_reports.outcome CHECK accepts no_actionable_work."""
    if not _has_column(conn, "worker_reports", "outcome"):
        return True
    conn.execute("SAVEPOINT wr_outcome_no_actionable_probe")
    try:
        conn.execute(
            """
            INSERT INTO worker_reports (
                task_ref, lane_id, session, summary, outcome
            ) VALUES ('__probe__', '__probe__', 's', 'probe', 'no_actionable_work')
            """
        )
        return True
    except sqlite3.IntegrityError:
        return False
    finally:
        # A native observer can append an immutable dispatch decision on INSERT.
        conn.execute("ROLLBACK TO SAVEPOINT wr_outcome_no_actionable_probe")
        conn.execute("RELEASE SAVEPOINT wr_outcome_no_actionable_probe")


def _plan_cursors_state_allows_expired(conn: sqlite3.Connection) -> bool:
    """Probe whether plan_cursors.state CHECK accepts expired."""
    if not _sqlite_objects_exist(conn, "table", frozenset({"plan_cursors"})):
        return True
    conn.execute("SAVEPOINT plan_cursor_expired_probe")
    try:
        conn.execute(
            """
            INSERT INTO plan_cursors (
                task_ref, plan_item_id, state, summary
            ) VALUES ('__probe__', '__probe_expired__', 'expired', 'probe')
            """
        )
        conn.execute("DELETE FROM plan_cursors WHERE task_ref = '__probe__' AND plan_item_id = '__probe_expired__'")
        conn.execute("RELEASE SAVEPOINT plan_cursor_expired_probe")
        return True
    except sqlite3.IntegrityError:
        conn.execute("ROLLBACK TO SAVEPOINT plan_cursor_expired_probe")
        conn.execute("RELEASE SAVEPOINT plan_cursor_expired_probe")
        return False


def _worktree_lanes_status_allows_closed_stale(conn: sqlite3.Connection) -> bool:
    """Probe whether worktree_lanes.status CHECK accepts closed_stale."""
    if not _sqlite_objects_exist(conn, "table", frozenset({"worktree_lanes"})):
        return True
    conn.execute("SAVEPOINT worktree_lane_closed_stale_probe")
    try:
        conn.execute(
            """
            INSERT INTO worktree_lanes (
                task_ref, lane_id, worktree_path, branch, status
            ) VALUES ('__probe__', '__probe_closed_stale__', '/tmp/probe', 'probe', 'closed_stale')
            """
        )
        return True
    except sqlite3.IntegrityError:
        return False
    finally:
        # Keep the test insertion out of the observation epoch's lane high-water.
        conn.execute("ROLLBACK TO SAVEPOINT worktree_lane_closed_stale_probe")
        conn.execute("RELEASE SAVEPOINT worktree_lane_closed_stale_probe")


def _rebuild_worker_reports_outcome_check(conn: sqlite3.Connection) -> None:
    """Rebuild worker_reports with expanded outcome CHECK (v26→v27)."""
    delivery_id_expr = "delivery_id" if _has_column(conn, "worker_reports", "delivery_id") else "NULL"
    conn.execute("ALTER TABLE worker_reports RENAME TO worker_reports_legacy_v26")
    conn.execute(
        """
        CREATE TABLE worker_reports (
            id                INTEGER PRIMARY KEY AUTOINCREMENT,
            task_ref          TEXT NOT NULL,
            lane_id           TEXT NOT NULL,
            session           TEXT NOT NULL,
            delivery_id       TEXT,
            summary           TEXT NOT NULL,
            changed_files_json TEXT NOT NULL DEFAULT '[]',
            test_commands_json TEXT NOT NULL DEFAULT '[]',
            blockers_json      TEXT NOT NULL DEFAULT '[]',
            merge_ready       INTEGER NOT NULL DEFAULT 0 CHECK (merge_ready IN (0, 1)),
            status            TEXT NOT NULL DEFAULT 'submitted'
                              CHECK (status IN ('submitted', 'acknowledged', 'superseded')),
            outcome           TEXT CHECK (outcome IS NULL OR outcome IN (
                                  'finished', 'failed', 'exhausted', 'stopped',
                                  'no_actionable_work', 'no_work'
                              )),
            agent             TEXT,
            branch            TEXT,
            commit_sha        TEXT,
            created_at        TEXT NOT NULL DEFAULT (datetime('now'))
        )
        """
    )
    conn.execute(
        """
        INSERT INTO worker_reports (
            id, task_ref, lane_id, session, delivery_id, summary, changed_files_json, test_commands_json,
            blockers_json, merge_ready, status, outcome, agent, branch, commit_sha, created_at
        )
        SELECT
            id, task_ref, lane_id, session, {delivery_id_expr}, summary, changed_files_json, test_commands_json,
            blockers_json, merge_ready, status, outcome, agent, branch, commit_sha, created_at
        FROM worker_reports_legacy_v26
        """.format(delivery_id_expr=delivery_id_expr)
    )
    conn.execute("DROP TABLE worker_reports_legacy_v26")
    if not _has_index(conn, "worker_reports", "idx_worker_reports_task_lane"):
        conn.execute("CREATE INDEX idx_worker_reports_task_lane ON worker_reports(task_ref, lane_id, created_at DESC)")


def _rebuild_plan_cursors_state_check(conn: sqlite3.Connection) -> None:
    """Rebuild plan_cursors with expanded state CHECK (+expired; v26→v27)."""
    conn.execute("ALTER TABLE plan_cursors RENAME TO plan_cursors_legacy_v26")
    conn.execute(
        """
        CREATE TABLE plan_cursors (
            id            INTEGER PRIMARY KEY AUTOINCREMENT,
            task_ref      TEXT NOT NULL,
            plan_item_id  TEXT NOT NULL,
            state         TEXT NOT NULL
                          CHECK (state IN ('dispatched', 'completed', 'skipped', 'escalated', 'expired')),
            lane_id       TEXT,
            mcp_action_id INTEGER,
            worker_message_id INTEGER,
            source_heading TEXT,
            summary       TEXT NOT NULL,
            dispatch_count INTEGER NOT NULL DEFAULT 0,
            dispatched_at TEXT,
            completed_at  TEXT,
            created_at    TEXT NOT NULL DEFAULT (datetime('now')),
            updated_at    TEXT NOT NULL DEFAULT (datetime('now')),
            UNIQUE(task_ref, plan_item_id)
        )
        """
    )
    conn.execute(
        """
        INSERT INTO plan_cursors (
            id, task_ref, plan_item_id, state, lane_id, mcp_action_id, worker_message_id,
            source_heading, summary, dispatch_count, dispatched_at, completed_at, created_at, updated_at
        )
        SELECT
            id, task_ref, plan_item_id, state, lane_id, mcp_action_id, worker_message_id,
            source_heading, summary, dispatch_count, dispatched_at, completed_at, created_at, updated_at
        FROM plan_cursors_legacy_v26
        """
    )
    conn.execute("DROP TABLE plan_cursors_legacy_v26")
    if not _has_index(conn, "plan_cursors", "idx_plan_cursors_task_state_lane"):
        conn.execute(
            "CREATE INDEX idx_plan_cursors_task_state_lane ON plan_cursors(task_ref, state, lane_id, updated_at DESC)"
        )


def _rebuild_worktree_lanes_status_check(conn: sqlite3.Connection) -> None:
    """Rebuild worktree_lanes with expanded status CHECK (+closed_stale; v26→v27)."""
    # Preserve additive routing and self-verify columns when present.
    has_model = _has_column(conn, "worktree_lanes", "model")
    has_backend = _has_column(conn, "worktree_lanes", "backend")
    has_effort = _has_column(conn, "worktree_lanes", "reasoning_effort")
    has_speed = _has_column(conn, "worktree_lanes", "speed")
    has_tier = _has_column(conn, "worktree_lanes", "tier")
    has_test_cmd = _has_column(conn, "worktree_lanes", "test_cmd")
    has_lane_kind = _has_column(conn, "worktree_lanes", "lane_kind")
    # v38 branch identity. This rebuild normally runs *before* the v38 migration
    # adds them, so they are usually absent -- but if the rebuild ever re-fires on
    # a v38+ DB, dropping them would destroy exactly the provenance the columns
    # exist to preserve (same reasoning as lane_kind above).
    branch_identity_columns = (
        "branch_tip_sha",
        "branch_tip_observed_at",
        "branch_tip_source",
        "landing_commit_sha",
    )
    has_branch_identity = {column: _has_column(conn, "worktree_lanes", column) for column in branch_identity_columns}

    conn.execute("ALTER TABLE worktree_lanes RENAME TO worktree_lanes_legacy_v26")
    conn.execute(
        """
        CREATE TABLE worktree_lanes (
            id            INTEGER PRIMARY KEY AUTOINCREMENT,
            task_ref      TEXT NOT NULL,
            lane_id       TEXT NOT NULL,
            title         TEXT,
            objective     TEXT,
            worktree_path TEXT NOT NULL,
            branch        TEXT NOT NULL,
            owner_agent   TEXT,
            model         TEXT,
            backend       TEXT,
            reasoning_effort TEXT,
            speed         TEXT,
            tier          TEXT,
            test_cmd      TEXT,
            status        TEXT NOT NULL DEFAULT 'planned'
                          CHECK (status IN (
                              'planned', 'active', 'blocked', 'review', 'merged', 'closed', 'closed_stale'
                          )),
            lane_kind     TEXT NOT NULL DEFAULT 'implement'
                          CHECK (lane_kind IN ('implement', 'review')),
            branch_tip_sha        TEXT,
            branch_tip_observed_at TEXT,
            branch_tip_source     TEXT,
            landing_commit_sha    TEXT,
            notes         TEXT,
            created_at    TEXT NOT NULL DEFAULT (datetime('now')),
            updated_at    TEXT NOT NULL DEFAULT (datetime('now')),
            UNIQUE(task_ref, lane_id)
        )
        """
    )
    select_model = "model" if has_model else "NULL"
    select_backend = "backend" if has_backend else "NULL"
    select_effort = "reasoning_effort" if has_effort else "NULL"
    select_speed = "speed" if has_speed else "NULL"
    select_tier = "tier" if has_tier else "NULL"
    select_test_cmd = "test_cmd" if has_test_cmd else "NULL"
    # lane_kind is NOT NULL — a legacy table lacking it copies the 'implement' default
    # (implementation note review A1/grok-2: never drop lane_kind if this rebuild re-fires on v31+).
    select_lane_kind = "lane_kind" if has_lane_kind else "'implement'"
    identity_target = ", ".join(branch_identity_columns)
    identity_select = ", ".join(column if has_branch_identity[column] else "NULL" for column in branch_identity_columns)
    conn.execute(
        f"""
        INSERT INTO worktree_lanes (
            id, task_ref, lane_id, title, objective, worktree_path, branch, owner_agent,
            model, backend, reasoning_effort, speed, tier, test_cmd, lane_kind, {identity_target},
            status, notes, created_at, updated_at
        )
        SELECT
            id, task_ref, lane_id, title, objective, worktree_path, branch, owner_agent,
            {select_model}, {select_backend}, {select_effort}, {select_speed}, {select_tier},
            {select_test_cmd}, {select_lane_kind},
            {identity_select},
            status, notes, created_at, updated_at
        FROM worktree_lanes_legacy_v26
        """
    )
    conn.execute("DROP TABLE worktree_lanes_legacy_v26")
    if not _has_index(conn, "worktree_lanes", "idx_lanes_task_status"):
        conn.execute("CREATE INDEX idx_lanes_task_status ON worktree_lanes(task_ref, status, updated_at DESC)")


def _migrate_hygiene_residue_check_expansions(conn: sqlite3.Connection) -> None:
    """v26 → v27: expand CHECKs for implementation note (outcome / expired / closed_stale).

    Idempotent — probes each expanded value before rebuilding. SQLite cannot
    ALTER a CHECK in place; each shortfall rebuilds create-new + copy + swap
    (same pattern as ``_migrate_review_findings_superseded_status`` /
    ``_migrate_turn_metrics_grok_context_delta``).
    """
    if not _worker_reports_outcome_allows_no_actionable_work(conn):
        _rebuild_worker_reports_outcome_check(conn)
    if not _plan_cursors_state_allows_expired(conn):
        _rebuild_plan_cursors_state_check(conn)
    if not _worktree_lanes_status_allows_closed_stale(conn):
        _rebuild_worktree_lanes_status_check(conn)


def _migrate_lane_completion_evidence_columns(conn: sqlite3.Connection) -> None:
    """Repair missing extension structure without inventing/replacing facts.

    Fresh and schema-49 databases get the full constrained DDL in bootstrap.
    A damaged existing table may have lost indexed fields or payloads: restore
    nullable structure only, leaving retained bytes alone. Receipt hash/index
    validation holds such rows if their original facts cannot be read exactly.
    Base PRIMARY KEY/UNIQUE columns cannot be reconstructed by ALTER TABLE.
    """
    if not _sqlite_objects_exist(conn, "table", frozenset({"lane_completion_evidence"})):
        return
    integers = {"lane_row_id", "identity_seq", "contract_revision", "sequence"}
    for column in sorted(_HANDOFF_REQUIRED_COLUMNS["lane_completion_evidence"]):
        _add_column_if_missing(conn, "lane_completion_evidence", column, "INTEGER" if column in integers else "TEXT")


def _native_validation_schema_present(conn: sqlite3.Connection) -> bool:
    row = conn.execute("SELECT sql FROM sqlite_master WHERE type='table' AND name='worktree_lanes'").fetchone()
    return bool(
        row
        and "'validated'" in row[0]
        and "'gated'" in row[0]
        and _sqlite_objects_exist(
            conn,
            "table",
            frozenset({"lane_validation_state", "lane_validation_events"}),
        )
        and _sqlite_objects_exist(
            conn,
            "trigger",
            frozenset({"lane_validation_events_no_update", "lane_validation_events_no_delete"}),
        )
    )


def _migrate_native_validation(conn: sqlite3.Connection) -> None:
    """v51: additive states and per-lane policy; preserve every column/index/trigger.

    No foreign keys reference worktree_lanes. Copy/swap without renaming the old
    table avoids rewriting trigger bodies to a temporary table name. All of this
    runs in the bootstrap transaction; any failure rolls back the entire swap.
    """
    row = conn.execute("SELECT sql FROM sqlite_master WHERE type='table' AND name='worktree_lanes'").fetchone()
    if row is not None and "'validated'" not in row[0]:
        ddl = row[0]
        expanded = ddl.replace("'review',", "'review', 'validated', 'gated',", 1)
        if expanded == ddl:
            raise sqlite3.OperationalError("unrecognized worktree_lanes status CHECK; refusing lossy rebuild")
        dependents = conn.execute(
            "SELECT sql FROM sqlite_master WHERE tbl_name='worktree_lanes' AND sql IS NOT NULL "
            "AND type IN ('index','trigger')"
        ).fetchall()
        conn.execute(expanded.replace("worktree_lanes", "worktree_lanes_native_v51", 1))
        columns = ",".join(
            '"' + r[1].replace('"', '""') + '"' for r in conn.execute("PRAGMA table_info(worktree_lanes)")
        )
        conn.execute(f"INSERT INTO worktree_lanes_native_v51 ({columns}) SELECT {columns} FROM worktree_lanes")
        conn.execute("DROP TABLE worktree_lanes")
        conn.execute("ALTER TABLE worktree_lanes_native_v51 RENAME TO worktree_lanes")
        for dependent in dependents:
            conn.execute(dependent[0])
    conn.execute("""CREATE TABLE IF NOT EXISTS lane_validation_state (
        lane_row_id INTEGER PRIMARY KEY, task_ref TEXT NOT NULL, lane_id TEXT NOT NULL, policy_digest TEXT NOT NULL, attempt_id TEXT NOT NULL,
        milestone TEXT CHECK(milestone IN ('validated','gated')), result_json TEXT)""")
    conn.execute("""CREATE TABLE IF NOT EXISTS lane_validation_events (
        id INTEGER PRIMARY KEY AUTOINCREMENT, task_ref TEXT NOT NULL,
        lane_id TEXT NOT NULL, lane_row_id INTEGER NOT NULL,
        milestone TEXT NOT NULL CHECK(milestone IN ('validated','gated')),
        result_json TEXT NOT NULL, created_at TEXT NOT NULL DEFAULT (datetime('now')))""")
    for operation in ("UPDATE", "DELETE"):
        conn.execute(f"""CREATE TRIGGER IF NOT EXISTS lane_validation_events_no_{operation.lower()}
            BEFORE {operation} ON lane_validation_events
            BEGIN SELECT RAISE(ABORT, 'native_validation_audit_is_immutable'); END""")


def _apply_handoff_migrations(conn: sqlite3.Connection) -> None:
    _migrate_lane_completion_evidence_columns(conn)
    _migrate_add_audit_tables(conn)
    _migrate_add_column_extensions(conn)
    _migrate_handoff_state_schema(conn)
    _migrate_add_turn_metrics(conn)
    _migrate_turn_metrics_grok_context_delta(conn)
    _migrate_add_compaction_settings(conn)
    _migrate_finding_lifecycle_states(conn)
    _migrate_add_agent_errors(conn)
    _migrate_add_compaction_savings(conn)
    _migrate_add_session_reinjections(conn)
    _migrate_add_orientation_reads(conn)
    _migrate_add_session_reinjection_semantic_detail(conn)
    _migrate_add_concept_embeddings(conn)
    _migrate_add_compaction_anchor_vector(conn)
    _migrate_compaction_anchor_stamp(conn)
    _migrate_review_findings_superseded_status(conn)
    _ensure_review_findings_unique_index(conn)
    # Do not create idx_review_findings_finding_id here: this helper runs
    # inside _bootstrap_handoff_schema's BEGIN IMMEDIATE. Rebuild migrations
    # restore the index after DROP/CREATE (same survival idea as the unique
    # composite), and the post-COMMIT ensure in bootstrap / prepare installs
    # it on warm and fresh files without holding the exclusive lock.
    _migrate_dedupe_decisions_and_index(conn)
    _migrate_add_projection_event_dedupe(conn)
    _migrate_hygiene_residue_check_expansions(conn)
    _migrate_decisions_decision_origin(conn)
    _migrate_findings_fts_write_amplification(conn)
    _migrate_add_worktree_lanes_lane_kind(conn)
    # MUST stay after _migrate_hygiene_residue_check_expansions: that step can
    # rebuild worktree_lanes, and a column added before the rebuild is only
    # carried across by an explicit preserve arm.
    _migrate_add_worktree_lanes_branch_identity(conn)
    _migrate_add_worktree_lanes_identity_seq(conn)
    _migrate_add_worktree_lanes_reclaim_fence(conn)
    _migrate_add_worktree_lanes_cycle_epoch(conn)
    _migrate_add_codemap_reindex_lease(conn)
    _migrate_add_schema_meta(conn)
    _migrate_add_review_findings_archive(conn)
    _migrate_add_review_findings_impact_origin(conn)
    # Ancient lifecycle rebuilds copy explicit pre-extension columns. Restore
    # the nullable extensions after those rebuilds as well as on warm-start.
    _add_review_findings_column_extensions(conn, "review_findings")
    _migrate_add_task_tool_roster(conn)
    _migrate_add_worker_report_delivery_claim(conn)
    _migrate_add_blockers_task_lane_status_index(conn)
    _migrate_native_validation(conn)
    # Opt 1C: last, so any earlier worktree_lanes/handoff_state rebuild has
    # already happened and the partial indexes attach to the final tables.
    _migrate_add_worktree_lanes_active_set_and_archive(conn)


def _migrate_add_blockers_task_lane_status_index(conn: sqlite3.Connection) -> None:
    """v38 -> v39: add the lane-specific blocker lookup index."""
    conn.execute(
        """
        CREATE INDEX IF NOT EXISTS idx_blockers_task_lane_status
        ON blockers(task_ref, lane_id, status, created_at DESC)
        """
    )


def _migrate_add_worker_report_delivery_claim(conn: sqlite3.Connection) -> None:
    """v36 -> v37: add the receiver-owned idempotent delivery claim."""
    _add_column_if_missing(conn, "worker_reports", "delivery_id", "TEXT")
    conn.execute(
        """
        CREATE UNIQUE INDEX IF NOT EXISTS idx_worker_reports_delivery_id_unique
        ON worker_reports(delivery_id)
        """
    )


def _migrate_add_task_tool_roster(conn: sqlite3.Connection) -> None:
    """v35 -> v36: persist per-task next-boot tool roster intent."""
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS task_tool_roster (
            task_ref          TEXT PRIMARY KEY,
            skill_slugs       TEXT,
            activated_domains TEXT,
            updated_at        TEXT NOT NULL
        )
        """
    )


def _migrate_add_review_findings_impact_origin(conn: sqlite3.Connection) -> None:
    """v44 -> v45: additive nullable impact/origin on review_findings and its archive.

    Existing rows stay NULL. ``_add_column_if_missing`` keeps it idempotent, so a
    warm-start replay on an already-migrated DB is a no-op.
    """
    for table in ("review_findings", "review_findings_archive"):
        if not _sqlite_table_exists(conn, table):
            continue
        for column, column_def in _REVIEW_FINDINGS_IMPACT_ORIGIN_COLUMNS:
            _add_column_if_missing(conn, table, column, column_def)


def _migrate_add_review_findings_archive(conn: sqlite3.Connection) -> None:
    """v33/v34 → v35: cold twin of ``review_findings`` for terminal-row archival.

    Additive. ``CREATE TABLE IF NOT EXISTS`` is safe to replay. Warm-start on a
    DB already stamped at 35 that is missing the table still re-enters
    bootstrap because the name is in ``_HANDOFF_REQUIRED_TABLES``. Does not
    create ``idx_review_findings_finding_id`` (idxfix must claim schema 36+
    plus a required-index gate). Does not VACUUM: file-size reclaim is an
    operator exclusive-lock step after the bounded reaper has drained
    terminal rows (see ``REVIEW_FINDINGS_ARCHIVE_OPERATOR_VACUUM_SQL``).
    Shares ``_REVIEW_FINDINGS_SHARED_COLUMNS_SQL`` with the hot-table DDL and
    ALTERs mirrored additive columns onto the archive twin.
    """
    conn.execute(_REVIEW_FINDINGS_ARCHIVE_CREATE_SQL)
    _add_review_findings_column_extensions(conn, "review_findings_archive")


# ---------------------------------------------------------------------------
# Opt 1C: active-set partial indexes and the terminal lane archive partition.
# ---------------------------------------------------------------------------

#: Lane statuses the archive partition may hold. Literal SQL (not bound
#: parameters) so SQLite can prove a query predicate implies the partial
#: index predicate; pinned to ``enums.TERMINAL_LANE_STATUSES`` by test.
WORKTREE_LANES_TERMINAL_STATUS_SQL = "('closed', 'closed_stale', 'merged')"
WORKTREE_LANES_ACTIVE_STATUS_INDEX = "idx_worktree_lanes_active_status"
HANDOFF_STATE_ACTIVE_STATUS_INDEX = "idx_handoff_state_active_status"
HANDOFF_STATE_ACTIVE_WORKTREE_INDEX = "idx_handoff_state_active_worktree"
WORKTREE_LANES_ARCHIVE_TABLE = "worktree_lanes_archive"

_WORKTREE_LANES_ACTIVE_STATUS_INDEX_SQL = f"""
CREATE INDEX IF NOT EXISTS {WORKTREE_LANES_ACTIVE_STATUS_INDEX}
ON worktree_lanes(status, task_ref, updated_at DESC)
WHERE status NOT IN {WORKTREE_LANES_TERMINAL_STATUS_SQL}
"""
_HANDOFF_STATE_ACTIVE_STATUS_INDEX_SQL = f"""
CREATE INDEX IF NOT EXISTS {HANDOFF_STATE_ACTIVE_STATUS_INDEX}
ON handoff_state(status, updated_at DESC)
WHERE status != 'done'
"""
_HANDOFF_STATE_ACTIVE_WORKTREE_INDEX_SQL = f"""
CREATE INDEX IF NOT EXISTS {HANDOFF_STATE_ACTIVE_WORKTREE_INDEX}
ON handoff_state(status, target_worktree_path)
WHERE status != 'done'
"""
# Cold twin of ``worktree_lanes``. ``archive_id`` is the archive's own key;
# the hot ``worktree_lanes.id`` is carried as ``source_lane_row_id`` (UNIQUE,
# so a replayed copy is an ``INSERT OR IGNORE`` no-op). No UNIQUE(task_ref,
# lane_id): a lane id may be archived, reopened hot and archived again. The
# status CHECK keeps the partition terminal-only, so a reader that unions the
# archive never needs it for active-set holds. Columns added to the hot table
# later are mirrored as nullable columns by ``_mirror_worktree_lanes_archive_columns``.
_WORKTREE_LANES_ARCHIVE_CREATE_SQL = f"""
CREATE TABLE IF NOT EXISTS {WORKTREE_LANES_ARCHIVE_TABLE} (
    archive_id             INTEGER PRIMARY KEY AUTOINCREMENT,
    source_lane_row_id     INTEGER UNIQUE,
    task_ref               TEXT NOT NULL,
    lane_id                TEXT NOT NULL,
    title                  TEXT,
    objective              TEXT,
    worktree_path          TEXT NOT NULL,
    branch                 TEXT NOT NULL,
    owner_agent            TEXT,
    model                  TEXT,
    backend                TEXT,
    reasoning_effort       TEXT,
    speed                  TEXT,
    tier                   TEXT,
    status                 TEXT NOT NULL CHECK (status IN {WORKTREE_LANES_TERMINAL_STATUS_SQL}),
    lane_kind              TEXT,
    branch_tip_sha         TEXT,
    branch_tip_observed_at TEXT,
    branch_tip_source      TEXT,
    landing_commit_sha     TEXT,
    notes                  TEXT,
    created_at             TEXT,
    updated_at             TEXT,
    test_cmd               TEXT,
    identity_seq           INTEGER,
    reclaim_fence          TEXT,
    cycle_epoch            INTEGER,
    archived_at            TEXT NOT NULL DEFAULT (datetime('now')),
    archive_reason         TEXT NOT NULL
)
"""
_WORKTREE_LANES_ARCHIVE_INDEX_SQL = (
    f"CREATE INDEX IF NOT EXISTS idx_worktree_lanes_archive_task_lane "
    f"ON {WORKTREE_LANES_ARCHIVE_TABLE}(task_ref, lane_id)",
    f"CREATE INDEX IF NOT EXISTS idx_worktree_lanes_archive_branch "
    f"ON {WORKTREE_LANES_ARCHIVE_TABLE}(trim(branch))",
)
_WORKTREE_LANES_ARCHIVE_INDEXES = frozenset(
    {"idx_worktree_lanes_archive_task_lane", "idx_worktree_lanes_archive_branch"}
)
#: Every archived lane keeps its identity anchor: no writer may re-create its
#: ``(task_ref, lane_id)`` hot row, whatever terminal shape it was archived in
#: (``merged``, landing-stamped, ``released_no_work:*``, plain ``closed`` /
#: ``closed_stale``). A bare re-insert would split one lane identity across a
#: hot row and an archive row -- a second registration custody readers
#: cannot reconcile and an exact restore must refuse. The guard lives in
#: SQLite so every writer obeys it with no code change ([ARCH-13]) and is
#: keyed on the archived state alone ([GRPH-27]);
#: ``lane_archival.restore_archived_lanes`` deletes the archive row first
#: inside its own transaction, so an exact operator restore still works.
#: The names predate the widening (they once guarded ``merged`` only) and are
#: kept so the presence probe and an older narrower install converge on one
#: trigger per name; ``_install_worktree_lanes_archived_guards`` replaces a
#: stale body in place.
WORKTREE_LANES_ARCHIVED_MERGED_GUARD_TRIGGERS: tuple[tuple[str, str], ...] = (
    (
        "trg_worktree_lanes_reject_archived_merged_reinsert",
        f"""
        CREATE TRIGGER IF NOT EXISTS trg_worktree_lanes_reject_archived_merged_reinsert
        BEFORE INSERT ON worktree_lanes
        WHEN EXISTS (SELECT 1 FROM {WORKTREE_LANES_ARCHIVE_TABLE} AS a
                     WHERE a.task_ref = NEW.task_ref AND a.lane_id = NEW.lane_id)
        BEGIN
            SELECT RAISE(ABORT, 'lane_reopen_forbidden: terminal lane is archived');
        END
        """,
    ),
    (
        "trg_worktree_lanes_reject_archived_merged_rekey",
        f"""
        CREATE TRIGGER IF NOT EXISTS trg_worktree_lanes_reject_archived_merged_rekey
        BEFORE UPDATE OF task_ref, lane_id ON worktree_lanes
        WHEN (NEW.task_ref IS NOT OLD.task_ref OR NEW.lane_id IS NOT OLD.lane_id)
         AND EXISTS (SELECT 1 FROM {WORKTREE_LANES_ARCHIVE_TABLE} AS a
                     WHERE a.task_ref = NEW.task_ref AND a.lane_id = NEW.lane_id)
        BEGIN
            SELECT RAISE(ABORT, 'lane_reopen_forbidden: terminal lane is archived');
        END
        """,
    ),
)
#: Archive-only columns; every other archive column mirrors a hot column.
WORKTREE_LANES_ARCHIVE_OWN_COLUMNS = frozenset(
    {"archive_id", "source_lane_row_id", "archived_at", "archive_reason"}
)
_SQL_IDENTIFIER_SAFE = frozenset("abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_")


def _normalized_trigger_sql(sql: str) -> str:
    """Whitespace-collapsed trigger DDL; SQLite stores it without ``IF NOT EXISTS``."""
    text = " ".join(sql.split())
    return text.replace("CREATE TRIGGER IF NOT EXISTS ", "CREATE TRIGGER ", 1)


_WORKTREE_LANES_ARCHIVED_GUARD_SQL = {
    name: _normalized_trigger_sql(create_sql) for name, create_sql in WORKTREE_LANES_ARCHIVED_MERGED_GUARD_TRIGGERS
}


def _stale_worktree_lanes_archived_guards(conn: sqlite3.Connection) -> list[str]:
    """Guard trigger names that are missing or whose stored body is not the current one."""
    stored = {
        str(row[0]): str(row[1] or "")
        for row in conn.execute(
            "SELECT name, sql FROM sqlite_master WHERE type = 'trigger' AND tbl_name = 'worktree_lanes'"
        )
    }
    return [
        name
        for name, expected in _WORKTREE_LANES_ARCHIVED_GUARD_SQL.items()
        if name not in stored or _normalized_trigger_sql(stored[name]) != expected
    ]


def _install_worktree_lanes_archived_guards(conn: sqlite3.Connection) -> None:
    """Create each archived-lane guard, replacing an older (narrower) body in place.

    ``CREATE TRIGGER IF NOT EXISTS`` alone would keep a database installed
    with the ``status = 'merged'``-only predicate on that predicate forever.
    Write-mode only: callers are the bootstrap / prepared-open migration, and
    the steady state is DDL-free because the presence probe compares bodies.
    """
    stale = set(_stale_worktree_lanes_archived_guards(conn))
    if not stale:
        return
    # One savepoint: no other writer ever sees a dropped, not-yet-recreated guard.
    conn.execute("SAVEPOINT worktree_lanes_archived_guards")
    try:
        for name, create_sql in WORKTREE_LANES_ARCHIVED_MERGED_GUARD_TRIGGERS:
            if name in stale:
                conn.execute(f"DROP TRIGGER IF EXISTS {name}")
                conn.execute(create_sql)
    except BaseException:
        try:
            conn.execute("ROLLBACK TO SAVEPOINT worktree_lanes_archived_guards")
            conn.execute("RELEASE SAVEPOINT worktree_lanes_archived_guards")
        except sqlite3.OperationalError:
            pass
        raise
    conn.execute("RELEASE SAVEPOINT worktree_lanes_archived_guards")


def _table_columns(conn: sqlite3.Connection, table_name: str) -> list[tuple[str, str]]:
    return [(str(row[1]), str(row[2] or "")) for row in conn.execute(f"PRAGMA table_info({table_name})")]


def _mirror_worktree_lanes_archive_columns(conn: sqlite3.Connection) -> list[str]:
    """Expand-only: add every hot ``worktree_lanes`` column the archive lacks.

    Mirrored columns are nullable with the hot column's declared type and no
    constraint, so ALTER ADD COLUMN never fails on existing archive rows.
    Returns the names added. The hot ``id`` is carried as ``source_lane_row_id``.
    """
    archive = {name for name, _type in _table_columns(conn, WORKTREE_LANES_ARCHIVE_TABLE)}
    added: list[str] = []
    for name, declared_type in _table_columns(conn, "worktree_lanes"):
        if name == "id" or name in archive:
            continue
        if not name or set(name) - _SQL_IDENTIFIER_SAFE:
            # Never abort bootstrap over an exotic name. The archival writer
            # refuses to run while any hot column is unmirrored, so no data
            # can be dropped by skipping it here.
            _log.warning("worktree_lanes column %r not mirrored onto the lane archive", name)
            continue
        column_type = declared_type if declared_type and not set(declared_type) - _SQL_IDENTIFIER_SAFE else ""
        if _add_column_if_missing(conn, WORKTREE_LANES_ARCHIVE_TABLE, name, column_type):
            added.append(name)
    return added


def worktree_lanes_active_set_schema_present(conn: sqlite3.Connection) -> bool:
    """True when partial indexes, the indexed archive partition and its current archived-lane guards exist."""
    names = {
        str(row[0])
        for row in conn.execute(
            "SELECT name FROM sqlite_master WHERE (type = 'index' AND name IN (?, ?, ?, ?, ?)) "
            "OR (type = 'table' AND name = ?)",
            (
                WORKTREE_LANES_ACTIVE_STATUS_INDEX,
                HANDOFF_STATE_ACTIVE_STATUS_INDEX,
                HANDOFF_STATE_ACTIVE_WORKTREE_INDEX,
                *sorted(_WORKTREE_LANES_ARCHIVE_INDEXES),
                WORKTREE_LANES_ARCHIVE_TABLE,
            ),
        )
    }
    required = {
        WORKTREE_LANES_ACTIVE_STATUS_INDEX,
        HANDOFF_STATE_ACTIVE_STATUS_INDEX,
        HANDOFF_STATE_ACTIVE_WORKTREE_INDEX,
        WORKTREE_LANES_ARCHIVE_TABLE,
        *_WORKTREE_LANES_ARCHIVE_INDEXES,
    }
    if names != required:
        return False
    if _stale_worktree_lanes_archived_guards(conn):
        return False
    hot = {name for name, _type in _table_columns(conn, "worktree_lanes")} - {"id"}
    archive = {name for name, _type in _table_columns(conn, WORKTREE_LANES_ARCHIVE_TABLE)}
    return hot <= archive


def _migrate_add_worktree_lanes_active_set_and_archive(conn: sqlite3.Connection) -> None:
    """Opt 1C [DATA-03] expand-only: active-set partial indexes + lane archive.

    Idempotent (``IF NOT EXISTS`` + column mirroring), no version bump: the
    objects are not in ``_HANDOFF_REQUIRED_TABLES``, so an older reader never
    re-enters bootstrap over them, and ``_prepare_handoff_connection`` installs
    them on warm databases already stamped current. Runs after every
    ``worktree_lanes`` / ``handoff_state`` rebuild so a rebuilt table regains
    its partial index in the same transaction.
    """
    if _sqlite_table_exists(conn, "worktree_lanes"):
        conn.execute(_WORKTREE_LANES_ACTIVE_STATUS_INDEX_SQL)
        conn.execute(_WORKTREE_LANES_ARCHIVE_CREATE_SQL)
        for statement in _WORKTREE_LANES_ARCHIVE_INDEX_SQL:
            conn.execute(statement)
        _mirror_worktree_lanes_archive_columns(conn)
        # After the archive table: a ``worktree_lanes`` rebuild drops its
        # triggers, and this migration runs after every rebuild.
        _install_worktree_lanes_archived_guards(conn)
    if _sqlite_table_exists(conn, "handoff_state") and _has_column(conn, "handoff_state", "updated_at"):
        conn.execute(_HANDOFF_STATE_ACTIVE_STATUS_INDEX_SQL)
    if _sqlite_table_exists(conn, "handoff_state") and _has_column(conn, "handoff_state", "target_worktree_path"):
        conn.execute(_HANDOFF_STATE_ACTIVE_WORKTREE_INDEX_SQL)


def _ensure_worktree_lanes_active_set_schema(conn: sqlite3.Connection) -> None:
    """Post-bootstrap repair on every prepared open; a no-op when present.

    The presence probe keeps the steady state free of DDL (no write lock on a
    warm open). Lock contention is fail-open: the next open retries, and every
    reader of the archive checks for the table before querying it.
    """
    try:
        if worktree_lanes_active_set_schema_present(conn):
            return
        _migrate_add_worktree_lanes_active_set_and_archive(conn)
    except sqlite3.OperationalError as exc:
        if is_lock_contention_error(exc):
            _log.warning(
                "DB locked installing worktree lane active-set indexes/archive during prepare; "
                "IF NOT EXISTS DDL will retry on next open"
            )
            return
        raise


def _migrate_findings_fts_write_amplification(conn: sqlite3.Connection) -> None:
    """Replace the wide findings FTS rebuild and install filter-only sync.

    Schema 34 is already newer than the operator's schema-33 stamp, so that
    database re-enters bootstrap and runs this migration. Current databases
    missing the newly required companion are also repaired by FTS setup,
    whose trigger script performs the same idempotent DROP/CREATE sequence.

    Only ``description`` and ``fix`` feed the tokenized body and may rebuild
    the virtual table. The search filter columns are kept current by updating
    the virtual table's UNINDEXED columns in place (rowid-preserving UPDATE;
    direct writes to the ``findings_fts_content`` shadow table are rejected
    by current SQLite: "may not write to shadow table").
    """
    fts_present = (
        conn.execute("SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'findings_fts' LIMIT 1").fetchone()
        is not None
    )
    if not fts_present or not _fts5_available(conn):
        return

    conn.execute("DROP TRIGGER IF EXISTS findings_fts_update")
    conn.execute(
        """
        CREATE TRIGGER findings_fts_update
        AFTER UPDATE OF description, fix ON review_findings
        BEGIN
            DELETE FROM findings_fts WHERE rowid = old.id;
            INSERT INTO findings_fts(rowid, body, record_id, task_ref, lane_id, status)
            VALUES (new.id,
                    new.description || ' ' || COALESCE(new.fix, ''),
                    new.id, new.task_ref, new.lane_id, new.status);
        END
        """
    )
    conn.execute("DROP TRIGGER IF EXISTS findings_fts_filter_columns_update")
    try:
        conn.execute(
            """
        CREATE TRIGGER findings_fts_filter_columns_update
        AFTER UPDATE OF task_ref, lane_id, status ON review_findings
        BEGIN
            UPDATE findings_fts_content
            SET c2 = new.task_ref,
                c3 = new.lane_id,
                c4 = new.status
            WHERE id = new.id;
        END
        """
        )
    except sqlite3.OperationalError as exc:
        if "shadow table" not in str(exc).lower():
            raise
        # Older SQLite rejects shadow writes in triggers; vtab fallback.
        conn.execute(
            """
        CREATE TRIGGER findings_fts_filter_columns_update
        AFTER UPDATE OF task_ref, lane_id, status ON review_findings
        BEGIN
            UPDATE findings_fts
            SET task_ref = new.task_ref,
                lane_id = new.lane_id,
                status = new.status
            WHERE rowid = new.id;
        END
        """
        )


def _migrate_add_schema_meta(conn: sqlite3.Connection) -> None:
    """Introduce ``schema_meta`` and re-stamp ``user_version`` as the reader floor.

    Pre-floor DBs stored the true schema version in ``PRAGMA user_version``.
    After this change the true version lives in ``schema_meta``
    (``key='schema_version'``) and ``user_version`` is the minimum compatible
    reader. An already-stamped v33 DB with no ``schema_meta`` must record
    ``schema_version=33`` and lower ``user_version`` to
    ``MIN_COMPATIBLE_READER_VERSION`` so a v32 package can open it again.

    Idempotent: ``CREATE TABLE IF NOT EXISTS``, insert-if-missing for the
    version row, and only lowers ``user_version`` when it is strictly above
    the floor (never raises a floor, never drops data).
    """
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS schema_meta (
            key TEXT PRIMARY KEY,
            value INTEGER NOT NULL
        )
        """
    )
    user_version = int(conn.execute("PRAGMA user_version").fetchone()[0])
    row = conn.execute(
        "SELECT value FROM schema_meta WHERE key = ?",
        ("schema_version",),
    ).fetchone()
    if row is None:
        # Preserve the pre-floor true-version stamp when present; otherwise the
        # bootstrap tail will write HANDOFF_SCHEMA_VERSION after all migrations.
        true_version = user_version if user_version > 0 else HANDOFF_SCHEMA_VERSION
        conn.execute(
            "INSERT INTO schema_meta (key, value) VALUES (?, ?)",
            ("schema_version", int(true_version)),
        )
    # Old equality stamp (e.g. user_version=33) must become the floor so N-1
    # readers can re-enter additive DBs. Bootstrap also stamps the floor last.
    if user_version > MIN_COMPATIBLE_READER_VERSION:
        conn.execute(f"PRAGMA user_version = {MIN_COMPATIBLE_READER_VERSION}")


def _migrate_add_codemap_reindex_lease(conn: sqlite3.Connection) -> None:
    """v32 → v33 (implementation note S1): ``codemap_reindex_lease`` + generation watermark.

    One row per ``repo_instance_id`` holds the durable reindex queue and the
    generation fencing token. Live mutual exclusion is an OS advisory lock
    (``fcntl.flock``) outside this table; ``generation`` still fences
    paused-then-resumed holders that write after a later grant ([RES-10]).
    ``codemap_reindex_generation`` keeps the monotonic watermark after the lease
    row is deleted. ``expires_at`` is a staleness annotation only.
    Idempotent via ``CREATE TABLE IF NOT EXISTS`` — safe to replay on
    already-stamped DBs. A legacy ``holder_token`` column, if present, is left
    in place and ignored.

    ``generation`` and ``requested_shas`` are also in ``_HANDOFF_REQUIRED_COLUMNS``,
    so warm-start retrofit must re-add them when a stamped-current DB is missing
    either column (CREATE TABLE IF NOT EXISTS is a no-op on an existing table).
    """
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS codemap_reindex_lease (
          repo_instance_id TEXT PRIMARY KEY,
          holder_pid INTEGER NOT NULL,
          generation INTEGER NOT NULL,
          acquired_at TEXT NOT NULL,
          expires_at TEXT NOT NULL,
          target_sha TEXT NOT NULL,
          requested_shas TEXT NOT NULL DEFAULT '[]'
        )
        """
    )
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS codemap_reindex_generation (
          repo_instance_id TEXT PRIMARY KEY,
          last_generation INTEGER NOT NULL
        )
        """
    )
    # Retrofit required columns on pre-existing lease tables (manifest promise).
    # DEFAULT required for NOT NULL ADD COLUMN on tables that may already have rows.
    _add_column_if_missing(
        conn,
        "codemap_reindex_lease",
        "generation",
        "INTEGER NOT NULL DEFAULT 0",
    )
    _add_column_if_missing(
        conn,
        "codemap_reindex_lease",
        "requested_shas",
        "TEXT NOT NULL DEFAULT '[]'",
    )


def _migrate_add_worktree_lanes_lane_kind(conn: sqlite3.Connection) -> None:
    """v30 → v31 (implementation note R3): additive ``worktree_lanes.lane_kind``.

    A lane is ``'implement'`` (default) or ``'review'``. ``run_offload_pass`` reads
    it to type a clean-tree / unchanged-HEAD review handoff as ``review_complete``
    instead of mistaking it for a wedged ``needs_guidance`` transport failure.
    Idempotent via ``_add_column_if_missing``; the ``NOT NULL DEFAULT 'implement'``
    add is legal on an existing table because a constant DEFAULT is supplied
    (existing rows adopt it). No backfill/trigger needed.
    """
    _add_column_if_missing(
        conn,
        "worktree_lanes",
        "lane_kind",
        "TEXT NOT NULL DEFAULT 'implement' CHECK (lane_kind IN ('implement', 'review'))",
    )


WORKTREE_LANE_BRANCH_TIP_SOURCES: tuple[str, ...] = ("branch", "manifest", "backfill")


def _migrate_add_worktree_lanes_branch_identity(conn: sqlite3.Connection) -> None:
    """v37 -> v38: additive nullable branch identity on ``worktree_lanes``.

    A lane row stores a branch *name*. A name stops resolving the moment the ref
    is collected, so a row whose branch has been deleted can no longer say which
    commit the lane produced — the row-side disposition becomes undecidable, and
    no later heuristic can reconstruct it. These columns copy the identity onto
    the row while the ref still resolves:

    * ``branch_tip_sha`` — normalized 40-hex commit id of the lane branch tip.
    * ``branch_tip_observed_at`` — UTC timestamp of the observation. The SHA
      alone cannot say *when* it was true.
    * ``branch_tip_source`` — provenance, one of
      :data:`WORKTREE_LANE_BRANCH_TIP_SOURCES`: ``branch`` (resolved from the
      live ref), ``manifest`` (copied from an identity-bearing record), or
      ``backfill`` (retro-stamped). Not CHECK-constrained: a CHECK cannot be
      ALTERed in place later, and this vocabulary is expected to grow.
    * ``landing_commit_sha`` — the integration event identity, which is a
      *different* commit from the lane tip whenever the product landed
      non-ancestrally.

    All four are nullable with no backfill: NULL means "never observed", which
    is deliberately distinct from "observed as absent". Guessing a value here
    would manufacture the false provenance the columns exist to prevent.
    Idempotent via ``_add_column_if_missing``.
    """
    _add_column_if_missing(conn, "worktree_lanes", "branch_tip_sha", "TEXT")
    _add_column_if_missing(conn, "worktree_lanes", "branch_tip_observed_at", "TEXT")
    _add_column_if_missing(conn, "worktree_lanes", "branch_tip_source", "TEXT")
    _add_column_if_missing(conn, "worktree_lanes", "landing_commit_sha", "TEXT")


# DB-wide observation epochs are immutable system facts outside any task. Each
# one records where uninterrupted trigger coverage (re)began; rows that existed
# before it may have dispatch history that the triggers never saw.
EPOCH_TASK = "__workbay_coordination_observation__"
EPOCH_SESSION = "native-dispatch"
EPOCH_PREFIX = "coordination_observation_epoch:"
EPOCH_SCHEMA = "workbay/coordination-observation-epoch@1"
# Digests of sqlite_master.sql installed by the v41 storage migration in
# shared_schema._migrate_add_worktree_lanes_identity_seq. Pin both definitions:
# the insert assigns the generation, and the update advances it on path/branch changes.
IDENTITY_TRIGGER_SHA256 = {
    "worktree_lanes_identity_seq_after_insert": "f14634e265e57737973129c44f19c9c8921f3dc262c7075765318fa0382cbee7",
    "worktree_lanes_identity_seq_after_identity_update": "3e89ac4271d9ba7b729a56b9faaaac9dfa5d524e87cfad003185f4f429bf3564",
}


def _installed_triggers(conn: sqlite3.Connection, names: tuple[str, ...]) -> dict[str, str]:
    return {
        name: sql
        for name, sql in conn.execute(
            "SELECT name, sql FROM sqlite_master WHERE type='trigger' AND name IN (%s)" % ",".join("?" * len(names)),
            names,
        )
    }


def _stale_identity_triggers(conn: sqlite3.Connection) -> list[str]:
    installed = _installed_triggers(conn, tuple(IDENTITY_TRIGGER_SHA256))
    return [
        name
        for name, digest in IDENTITY_TRIGGER_SHA256.items()
        if name not in installed or hashlib.sha256(installed[name].encode()).hexdigest() != digest
    ]


def _bootstrap_identity_gap(conn: sqlite3.Connection) -> list[str]:
    """Snapshot lapses in an existing observation interval before any repair DDL."""
    stale = _stale_identity_triggers(conn)
    if not stale or not _sqlite_table_exists(conn, "decisions"):
        return []
    # The epoch survives loss of the lane table. Authenticate it before repair
    # can recreate the triggers that would otherwise appear to attest coverage.
    from .coordination_declaration import has_stored_observation_epoch

    return stale if has_stored_observation_epoch(conn) else []


def _record_observation_epoch(conn: sqlite3.Connection, replaced_triggers: list[str]) -> None:
    """Append the coverage boundary inside the caller's write transaction."""
    # One statement under the writer lock: the high-water and the epoch commit together.
    conn.execute(
        """INSERT INTO decisions(task_ref,session,decision,rationale,decision_origin)
        SELECT ?, ?, ? || (SELECT COUNT(*) + 1 FROM decisions WHERE task_ref=? AND session=? AND decision GLOB ?),
          json_object(
            'schema', ?,
            'lanes_high_water', MAX(COALESCE((SELECT seq FROM sqlite_sequence WHERE name='worktree_lanes'), 0),
                                    COALESCE((SELECT MAX(id) FROM worktree_lanes), 0)),
            'lane_messages_high_water', MAX(COALESCE((SELECT seq FROM sqlite_sequence WHERE name='lane_messages'), 0),
                                            COALESCE((SELECT MAX(id) FROM lane_messages), 0)),
            'replaced_triggers', json(?)),
          'system'""",
        (
            EPOCH_TASK,
            EPOCH_SESSION,
            EPOCH_PREFIX,
            EPOCH_TASK,
            EPOCH_SESSION,
            EPOCH_PREFIX + "*",
            EPOCH_SCHEMA,
            json.dumps(sorted(replaced_triggers)),
        ),
    )


def _migrate_add_worktree_lanes_identity_seq(conn: sqlite3.Connection) -> None:
    """v40 -> v41: add an indexed database-owned worktree identity cursor.

    ``identity_seq`` is a bounded per-row change signal, not a retained event
    log. A separate persistent counter supplies its values, so deleting rows
    cannot roll the high-water mark back. The triggers advance it in the same
    SQLite transaction as each insert or path/branch change, so every writer
    participates without a Python dual-write. Status, notes, and other
    non-identity updates leave it alone.
    """
    _add_column_if_missing(conn, "worktree_lanes", "identity_seq", "INTEGER")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_worktree_lanes_identity_seq ON worktree_lanes(identity_seq)")
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS worktree_lanes_identity_seq_counter (
            id INTEGER PRIMARY KEY CHECK (id = 1),
            value INTEGER NOT NULL CHECK (value >= 0)
        )
        """
    )
    conn.execute(
        """
        INSERT INTO worktree_lanes_identity_seq_counter (id, value)
        VALUES (1, COALESCE((SELECT MAX(identity_seq) FROM worktree_lanes), 0))
        ON CONFLICT(id) DO UPDATE SET value = MAX(value, excluded.value)
        """
    )
    conn.execute("DROP TRIGGER IF EXISTS worktree_lanes_identity_seq_after_insert")
    conn.execute("DROP TRIGGER IF EXISTS worktree_lanes_identity_seq_after_identity_update")
    conn.execute(
        """
        CREATE TRIGGER worktree_lanes_identity_seq_after_insert
        AFTER INSERT ON worktree_lanes
        BEGIN
            UPDATE worktree_lanes_identity_seq_counter SET value = value + 1 WHERE id = 1;
            UPDATE worktree_lanes
            SET identity_seq = (SELECT value FROM worktree_lanes_identity_seq_counter WHERE id = 1)
            WHERE id = NEW.id;
        END
        """
    )
    conn.execute(
        """
        CREATE TRIGGER worktree_lanes_identity_seq_after_identity_update
        AFTER UPDATE OF worktree_path, branch ON worktree_lanes
        WHEN NEW.worktree_path IS NOT OLD.worktree_path OR NEW.branch IS NOT OLD.branch
        BEGIN
            UPDATE worktree_lanes_identity_seq_counter SET value = value + 1 WHERE id = 1;
            UPDATE worktree_lanes
            SET identity_seq = (SELECT value FROM worktree_lanes_identity_seq_counter WHERE id = 1)
            WHERE id = NEW.id;
        END
        """
    )


#: The reclaim fence's write guards as ``(name, CREATE TRIGGER statement)`` pairs: the single source
#: the v42 migration installs and the orchestrator's claim proves before it acts.
RECLAIM_FENCE_GUARD_TRIGGERS: tuple[tuple[str, str], ...] = (
    (
        "worktree_lanes_reclaim_fence_update_guard",
        """
        CREATE TRIGGER worktree_lanes_reclaim_fence_update_guard
        BEFORE UPDATE ON worktree_lanes
        WHEN OLD.reclaim_fence IS NOT NULL AND NEW.reclaim_fence IS OLD.reclaim_fence
        BEGIN
            SELECT RAISE(ABORT, 'worktree_lane_reclaim_fenced');
        END
        """,
    ),
    (
        "worktree_lanes_reclaim_fence_delete_guard",
        """
        CREATE TRIGGER worktree_lanes_reclaim_fence_delete_guard
        BEFORE DELETE ON worktree_lanes
        WHEN OLD.reclaim_fence IS NOT NULL
        BEGIN
            SELECT RAISE(ABORT, 'worktree_lane_reclaim_fenced');
        END
        """,
    ),
)


def _migrate_add_worktree_lanes_reclaim_fence(conn: sqlite3.Connection) -> None:
    """v41 -> v42: add the durable per-row reclaim fence and its write guards.

    ``reclaim_fence`` NULL means unfenced. A non-NULL value is the JSON holder
    record written by the orchestrator's claim step. While it is set, the
    triggers refuse every UPDATE that leaves it in place and every DELETE, so
    every writer in every package obeys the fence with no code change. The only
    write that succeeds changes ``reclaim_fence`` itself: the holder's release
    or a takeover. The orchestrator's claim decides when a takeover is allowed;
    the schema does not. Additive: older readers ignore the column.

    Limit: SQLite fires DELETE triggers for a REPLACE conflict resolution only
    when ``recursive_triggers`` is on, so ``INSERT OR REPLACE`` can remove a
    fenced row. No writer uses REPLACE on ``worktree_lanes``; keep it that way.
    """
    _add_column_if_missing(conn, "worktree_lanes", "reclaim_fence", "TEXT")
    for name, _create_sql in RECLAIM_FENCE_GUARD_TRIGGERS:
        conn.execute(f"DROP TRIGGER IF EXISTS {name}")
    for _name, create_sql in RECLAIM_FENCE_GUARD_TRIGGERS:
        conn.execute(create_sql)


def unproven_reclaim_fence_guards(conn: sqlite3.Connection) -> tuple[str, ...]:
    """Names of the ``RECLAIM_FENCE_GUARD_TRIGGERS`` not installed on ``worktree_lanes`` exactly as shipped.

    SQLite keeps a trigger's own text in ``sqlite_master.sql``: ``CREATE TRIGGER`` followed by the
    statement's bytes from the trigger name through ``END``, without the surrounding whitespace. A
    guard is proven only when that text equals its shipped statement stripped of surrounding
    whitespace, byte for byte. A missing guard, or a same-named one with any other body, is
    unproven. Empty means every guard is proven.
    """
    installed = {
        row[0]: row[1]
        for row in conn.execute(
            "SELECT name, sql FROM sqlite_master WHERE type = 'trigger' AND tbl_name = 'worktree_lanes'"
        )
    }
    return tuple(name for name, create_sql in RECLAIM_FENCE_GUARD_TRIGGERS if installed.get(name) != create_sql.strip())


#: Single source for the v44 migration and the reaper's storage-authority proof.
CYCLE_EPOCH_TRIGGERS: tuple[tuple[str, str], ...] = (
    (
        "worktree_lanes_cycle_epoch_after_insert",
        """
        CREATE TRIGGER worktree_lanes_cycle_epoch_after_insert
        AFTER INSERT ON worktree_lanes
        BEGIN
            UPDATE worktree_lanes_cycle_epoch_counter SET value = value + 1 WHERE id = 1;
            UPDATE worktree_lanes
            SET cycle_epoch = (SELECT value FROM worktree_lanes_cycle_epoch_counter WHERE id = 1)
            WHERE id = NEW.id;
        END
        """,
    ),
    (
        "worktree_lanes_cycle_epoch_after_status_change",
        """
        CREATE TRIGGER worktree_lanes_cycle_epoch_after_status_change
        AFTER UPDATE OF status ON worktree_lanes
        WHEN NEW.status IS NOT OLD.status
        BEGIN
            UPDATE worktree_lanes_cycle_epoch_counter SET value = value + 1 WHERE id = 1;
            UPDATE worktree_lanes
            SET cycle_epoch = (SELECT value FROM worktree_lanes_cycle_epoch_counter WHERE id = 1)
            WHERE id = NEW.id;
        END
        """,
    ),
)


def _migrate_add_worktree_lanes_cycle_epoch(conn: sqlite3.Connection) -> None:
    """v42 -> v44: storage-owned cycle authority; never invent legacy history.

    The high-water mark survives deletion of the highest-epoch row and repeated
    migration. DB24's triggers are retired, but its column and counter remain
    inert: their values are neither read nor reinterpreted. A fence claim must
    leave status alone; finalize clears the fence and changes status in one
    statement so the epoch trigger's nested write can pass the v42 guard.
    """
    conn.execute("DROP TRIGGER IF EXISTS worktree_lanes_lifecycle_seq_after_insert")
    conn.execute("DROP TRIGGER IF EXISTS worktree_lanes_lifecycle_seq_after_status_update")
    _add_column_if_missing(conn, "worktree_lanes", "cycle_epoch", "INTEGER")
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS worktree_lanes_cycle_epoch_counter (
            id INTEGER PRIMARY KEY CHECK (id = 1),
            value INTEGER NOT NULL CHECK (value >= 0)
        )
        """
    )
    conn.execute(
        """
        INSERT INTO worktree_lanes_cycle_epoch_counter (id, value)
        VALUES (1, COALESCE((SELECT MAX(cycle_epoch) FROM worktree_lanes), 0))
        ON CONFLICT(id) DO UPDATE SET value = MAX(value, excluded.value)
        """
    )
    for name, _create_sql in CYCLE_EPOCH_TRIGGERS:
        conn.execute(f"DROP TRIGGER IF EXISTS {name}")
    for _name, create_sql in CYCLE_EPOCH_TRIGGERS:
        conn.execute(create_sql)


def unproven_cycle_epoch_triggers(conn: sqlite3.Connection) -> tuple[str, ...]:
    """Names of missing or byte-different cycle triggers, as for the v42 guards."""
    installed = {
        row[0]: row[1]
        for row in conn.execute(
            "SELECT name, sql FROM sqlite_master WHERE type = 'trigger' AND tbl_name = 'worktree_lanes'"
        )
    }
    return tuple(name for name, create_sql in CYCLE_EPOCH_TRIGGERS if installed.get(name) != create_sql.strip())


def _migrate_dedupe_decisions_and_index(conn: sqlite3.Connection) -> None:
    conn.execute(
        """
        DELETE FROM decisions
        WHERE id NOT IN (
            SELECT MIN(id)
            FROM decisions
            GROUP BY task_ref, decision, session
        )
        """
    )
    conn.execute(
        """
        CREATE UNIQUE INDEX IF NOT EXISTS uq_decisions_task_decision_session
        ON decisions(task_ref, decision, session)
        """
    )


def _migrate_decisions_decision_origin(conn: sqlite3.Connection) -> None:
    """v29 → v30: decisions.decision_origin + backfill + classification trigger.

    Idempotent. Adds a nullable ``decision_origin`` column (``agent`` | ``system``),
    stamps existing rows from segment-anchored machine-id patterns, and installs
    ``trg_decisions_origin_default`` so inserts that omit origin are classified
    the same way. Explicit non-NULL inserts keep their override (trigger WHEN).

    Classification uses GLOB so ``_`` is a literal segment boundary (equivalent to
    ``LIKE '%\\_pat%' ESCAPE '\\'`` without escape-string hazards).
    """
    # Drop first so DROP COLUMN decision_origin (manifest drift probes) is not
    # blocked by a trigger that references the column.
    conn.execute("DROP TRIGGER IF EXISTS trg_decisions_origin_default")
    _add_column_if_missing(
        conn,
        "decisions",
        "decision_origin",
        "TEXT CHECK (decision_origin IS NULL OR decision_origin IN ('agent', 'system'))",
    )
    # Stamp every NULL origin from decision-id patterns. Segment boundary:
    # pattern at start OR immediately after '_' (GLOB '*_pat*').
    conn.execute(
        """
        UPDATE decisions
        SET decision_origin = CASE
            -- BR-0146-S3-01: slice-complete ids stay agent (exemption first).
            WHEN decision GLOB 'slice_complete_*'
              OR decision GLOB '*_slice_complete_*'
            THEN 'agent'
            WHEN decision GLOB 'integrate_finding_*'
              OR decision GLOB '*_integrate_finding_*'
              OR decision GLOB 'repair_provenance_*'
              OR decision GLOB '*_repair_provenance_*'
              OR decision GLOB 'tasks_gc_*'
              OR decision GLOB '*_tasks_gc_*'
              OR decision GLOB 'cascade_archive_*'
              OR decision GLOB '*_cascade_archive_*'
              OR decision GLOB 'token_usage_*'
              OR decision GLOB '*_token_usage_*'
              OR decision GLOB 'lane_landed_*'
              OR decision GLOB '*_lane_landed_*'
            THEN 'system'
            ELSE 'agent'
        END
        WHERE decision_origin IS NULL
        """
    )
    conn.execute(
        """
        CREATE TRIGGER trg_decisions_origin_default
        AFTER INSERT ON decisions
        FOR EACH ROW
        WHEN NEW.decision_origin IS NULL
        BEGIN
            UPDATE decisions
            SET decision_origin = CASE
                -- BR-0146-S3-01: slice-complete ids stay agent (exemption first).
                WHEN NEW.decision GLOB 'slice_complete_*'
                  OR NEW.decision GLOB '*_slice_complete_*'
                THEN 'agent'
                WHEN NEW.decision GLOB 'integrate_finding_*'
                  OR NEW.decision GLOB '*_integrate_finding_*'
                  OR NEW.decision GLOB 'repair_provenance_*'
                  OR NEW.decision GLOB '*_repair_provenance_*'
                  OR NEW.decision GLOB 'tasks_gc_*'
                  OR NEW.decision GLOB '*_tasks_gc_*'
                  OR NEW.decision GLOB 'cascade_archive_*'
                  OR NEW.decision GLOB '*_cascade_archive_*'
                  OR NEW.decision GLOB 'token_usage_*'
                  OR NEW.decision GLOB '*_token_usage_*'
                  OR NEW.decision GLOB 'lane_landed_*'
                  OR NEW.decision GLOB '*_lane_landed_*'
                THEN 'system'
                ELSE 'agent'
            END
            WHERE id = NEW.id;
        END
        """
    )
    # Refresh FTS update so origin-only UPDATEs do not rebuild FTS (avoids
    # duplicate-rowid races with decisions_fts_insert when trigger order flips).
    # Only when decisions_fts already exists — FTS bootstrap owns first create,
    # and installing the trigger without the virtual table breaks DROP COLUMN
    # rebuilds during incomplete-bootstrap probes.
    fts_present = (
        conn.execute("SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'decisions_fts' LIMIT 1").fetchone()
        is not None
    )
    if fts_present:
        conn.execute("DROP TRIGGER IF EXISTS decisions_fts_update")
        conn.execute(
            """
            CREATE TRIGGER decisions_fts_update
            AFTER UPDATE OF decision, rationale, task_ref, lane_id ON decisions
            BEGIN
                DELETE FROM decisions_fts WHERE rowid = old.id;
                INSERT INTO decisions_fts(rowid, body, record_id, task_ref, lane_id)
                VALUES (new.id,
                        new.decision || ' ' || COALESCE(new.rationale, ''),
                        new.id, new.task_ref, new.lane_id);
            END
            """
        )


def _migrate_add_projection_event_dedupe(conn: sqlite3.Connection) -> None:
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS projection_event_dedupe (
            event_id      TEXT PRIMARY KEY,
            tool_name     TEXT NOT NULL,
            target_table  TEXT NOT NULL,
            target_id     INTEGER,
            task_ref      TEXT,
            created_at    TEXT NOT NULL DEFAULT (datetime('now'))
        )
        """
    )
    conn.execute(
        """
        CREATE INDEX IF NOT EXISTS idx_projection_event_dedupe_task_created
        ON projection_event_dedupe(task_ref, created_at DESC)
        """
    )


def _bootstrap_handoff_schema(conn: sqlite3.Connection) -> None:
    """Apply base schema, migrations, indexes, and version stamp atomically.

    Runs inside a single ``BEGIN IMMEDIATE`` transaction and COMMITs on
    success, so raw ``_open_db_connection()`` callers cannot silently roll
    back a completed bootstrap by closing without committing (and the write
    lock is released here, not held across the caller's block).

    A new ``review_findings`` table gets its empty finding-ID index in that
    transaction, so the first commit publishes the current schema version
    and the lane status guard together. On an existing populated table,
    a standalone finding-ID index build still runs after COMMIT. Holding
    ``BEGIN IMMEDIATE`` across that build would lengthen the migration's
    write-lock window. ``CREATE INDEX IF NOT EXISTS`` is safe if a second
    opener also tries to build the index.

    On database-lock contention — whether acquiring the ``BEGIN IMMEDIATE``
    write lock or during the migrations — roll back and return without
    raising (fail-open), leaving ``user_version`` unstamped so the next open
    retries the full migration set (implementation note D1). Likewise, if required
    tables or manifest columns are still missing after migrations (implementation note
    Prong 2), roll back and return unstamped rather than poisoning the
    version stamp. In that degraded case the connection is usable but the
    schema tables may be absent; ``_open_db_connection`` detects this and
    skips the FTS ensure step. A lock during the post-commit index build
    leaves the true version at ``_PRE_FINDING_ID_INDEX_SCHEMA_VERSION``
    (33), not 34, so mixed-fleet 0.2.14–0.2.18 readers do not treat a
    partial upgrade as current and the next 0.2.19 open retries bootstrap
    plus the idempotent ``CREATE INDEX IF NOT EXISTS``.
    """
    if HANDOFF_SCHEMA_VERSION >= TAXONOMY_SCHEMA_VERSION:
        _enable_handoff_foreign_keys(conn)
    saved_isolation = conn.isolation_level
    conn.isolation_level = None
    # Migration helpers (_has_index / _has_column / required-table probes) index
    # rows by name; bare sqlite3.connect callers (e.g. the implementation note pin fixture)
    # would otherwise raise TypeError on tuple rows.
    if conn.row_factory is None:
        conn.row_factory = sqlite3.Row
    try:
        try:
            conn.execute("BEGIN IMMEDIATE")
        except sqlite3.OperationalError as exc:
            if "locked" in str(exc).lower():
                _log.warning(
                    "DB locked acquiring bootstrap write lock -- leaving unstamped "
                    "for retry (PRAGMA busy_timeout should serialize subsequent attempts)"
                )
                return
            raise
        try:
            schema_version = handoff_schema_version(conn)
            new_findings_table = not _sqlite_table_exists(conn, "review_findings")
            identity_gap = _bootstrap_identity_gap(conn)
            # Repair existing databases before validating v51 close-evidence upgrade eligibility.
            # Fresh databases get both nullable columns from the base DDL below.
            if _sqlite_objects_exist(conn, "table", frozenset({"decisions"})):
                _add_column_if_missing(conn, "decisions", "supersedes_decision_id", "INTEGER")
                _add_column_if_missing(conn, "decisions", "reversal_cause", "TEXT")
            eligible_close_upgrade = (
                schema_version == 51
                and _sqlite_objects_exist(conn, "table", _HANDOFF_REQUIRED_TABLES)
                and _required_columns_present(conn)
                and _native_validation_schema_present(conn)
                and not unproven_cycle_epoch_triggers(conn)
            )
            # HANDOFF_SCHEMA_SQL now owns the delivery-claim index for fresh
            # databases, but a pre-v37 worker_reports table lacks the indexed
            # column. Reuse the idempotent v37 migration before replaying the
            # base DDL; the normal migration tail still runs afterward so a
            # later table rebuild cannot strand the index.
            if _sqlite_objects_exist(conn, "table", frozenset({"worker_reports"})):
                _migrate_add_worker_report_delivery_claim(conn)
            # Evidence indexes reference extension fields. Restore any lost
            # columns before replaying their CREATE INDEX statements as well
            # as through the normal migration entry point.
            _migrate_lane_completion_evidence_columns(conn)
            if not _sqlite_table_exists(conn, "taxonomy_observations"):
                # Schema repair can leave a source trigger whose projection was dropped.
                conn.execute(f"DROP TRIGGER IF EXISTS {_TAXONOMY_DECISION_DELETE_TRIGGER}")
            _execute_sql_script(conn, HANDOFF_SCHEMA_SQL)
            if not _fts5_available(conn):
                _detach_unavailable_fts(conn)
            _apply_handoff_migrations(conn)
            _migrate_lane_prep_metrics(conn)
            _ensure_released_row_terminal_trigger(conn)
            lane_close_evidence.migrate(conn, eligible_upgrade=eligible_close_upgrade)
            _migrate_embed_dirty(conn)
            if HANDOFF_SCHEMA_VERSION >= TAXONOMY_SCHEMA_VERSION:
                _install_taxonomy_schema(conn)
            if (
                not _sqlite_objects_exist(conn, "table", _HANDOFF_REQUIRED_TABLES)
                or not _required_columns_present(conn)
                or not _worker_reports_delivery_id_index_present(conn)
                or not lane_close_evidence.schema_present(conn)
                or not _embed_dirty_schema_present(conn)
                or not _taxonomy_schema_present(conn)
                or not _taxonomy_metadata_present(conn)
                or (
                    HANDOFF_SCHEMA_VERSION >= _COMPACTION_ANCHOR_STAMP_SCHEMA_VERSION
                    and not (
                        _compaction_anchor_stamp_schema_present(conn)
                        and _compaction_anchor_health_schema_present(conn)
                    )
                )
            ):
                try:
                    conn.execute("ROLLBACK")
                except sqlite3.Error:
                    pass
                _log.warning(
                    "handoff schema bootstrap incomplete -- required structure missing after "
                    "migrations; leaving unstamped for retry"
                )
                return
            if identity_gap:
                _record_observation_epoch(conn, identity_gap)
            # Publish the status guard with the table and version stamp.
            # Raw SQLite writers can see the schema as soon as this commits.
            _ensure_lane_status_transition_trigger(conn)
            if new_findings_table:
                _ensure_review_findings_finding_id_index(conn)
            # True version in schema_meta; user_version is the reader floor.
            # Do not stamp schema 34 until idx_review_findings_finding_id
            # exists: a post-COMMIT CREATE INDEX lock would otherwise leave
            # mixed-fleet readers serving a v34 file that still skip-scans.
            # Fresh tables and rebuilds can already have the index here.
            # The hot v33→v34 path stamps 33 until the post-COMMIT ensure succeeds.
            schema_version_to_stamp = (
                HANDOFF_SCHEMA_VERSION
                if _review_findings_finding_id_index_present(conn)
                else _PRE_FINDING_ID_INDEX_SCHEMA_VERSION
            )
            _stamp_handoff_schema_version(conn, schema_version_to_stamp)
            conn.execute(f"PRAGMA user_version = {MIN_COMPATIBLE_READER_VERSION}")
            conn.execute("COMMIT")
        except sqlite3.OperationalError as exc:
            try:
                conn.execute("ROLLBACK")
            except sqlite3.Error:
                pass
            if "locked" in str(exc).lower():
                _log.warning(
                    "DB locked during bootstrap -- leaving unstamped for retry "
                    "(PRAGMA busy_timeout should serialize subsequent attempts)"
                )
                return
            raise
        except Exception:
            try:
                conn.execute("ROLLBACK")
            except sqlite3.Error:
                pass
            raise
        # isolation_level is still None: CREATE INDEX autocommits outside the
        # exclusive bootstrap transaction. A concurrent opener mid-build hits
        # CREATE INDEX IF NOT EXISTS, which is idempotent. Schema 34 is
        # stamped only after the btree exists.
        try:
            _ensure_review_findings_finding_id_index(conn)
            if (
                schema_version_to_stamp != HANDOFF_SCHEMA_VERSION
                and _review_findings_finding_id_index_present(conn)
            ):
                _stamp_handoff_schema_version(conn, HANDOFF_SCHEMA_VERSION)
        except sqlite3.OperationalError as exc:
            if "locked" in str(exc).lower():
                _log.warning(
                    "DB locked creating idx_review_findings_finding_id after bootstrap "
                    "commit; leaving schema_version at %s so the next 0.2.19 open retries",
                    _PRE_FINDING_ID_INDEX_SCHEMA_VERSION,
                )
            else:
                raise
    finally:
        conn.isolation_level = saved_isolation


# ---------------------------------------------------------------------------
# DB connection factory
# ---------------------------------------------------------------------------


def _assert_schema_version_compatible(conn: sqlite3.Connection) -> None:
    """Refuse when the reader floor exceeds this package ([OBS-08] T15).

    Called only after a successful bootstrap so warm-start migrations still
    run when the DB is behind. ``PRAGMA user_version`` is the compat floor:
    refuse only when it is strictly above ``HANDOFF_SCHEMA_VERSION``. A floor
    at or below this package is served even when the true schema (in
    ``schema_meta``) is ahead via an additive bump, or behind (warm-start
    already handled behind DBs before this assert runs).
    """
    floor = int(conn.execute("PRAGMA user_version").fetchone()[0])
    if floor > HANDOFF_SCHEMA_VERSION:
        raise SchemaVersionMismatchError(floor, HANDOFF_SCHEMA_VERSION)


def assert_boot_schema_compatible(db_path: "os.PathLike[str] | str", *, read_only: bool = False) -> None:
    """Fail-closed BOOT gate for the serving MCP ([OBS-08], [DBG-05], [DATA-03]).

    Moves the per-call :func:`_assert_schema_version_compatible` refusal forward
    to server construction (``build_handoff_mcp``) so a stale package cannot boot
    into a "connected but every tool errors" state against a newer DB — the
    copy-editable schema-skew failure class (internal).

    The probe issues only PRAGMA reads and uses a non-creating URI. Serving
    uses a read-write handle to attach to WAL databases. Diagnostic probes
    use a read-only handle so closing it cannot checkpoint the caller's WAL.
    Exempt — pass through to normal lazy
    bootstrap / warm-start migration / per-call guard — are an absent DB, an
    unstamped DB (``user_version`` 0), a DB whose reader floor is at or below
    this package, and any DB that cannot be opened or read (locked past the
    timeout, corrupt / non-sqlite): those degrade to the existing lazy path
    (and log a warning) rather than aborting boot with a raw traceback. Only
    a readable DB whose stamped floor is strictly above
    ``HANDOFF_SCHEMA_VERSION`` fails closed: the "a newer DB must not be
    served by an older package" case the server would otherwise hit lazily
    on first call. Additive bumps leave the floor alone so N can still serve
    an N+1 DB.
    """
    from pathlib import Path

    path = os.fspath(db_path)
    if not os.path.exists(path):
        return
    mode = "ro" if read_only else "rw"
    uri = f"{Path(os.path.abspath(path)).as_uri()}?mode={mode}"
    try:
        conn = sqlite3.connect(uri, uri=True, timeout=5.0)
    except sqlite3.OperationalError as exc:
        _log.warning(
            "boot schema gate skipped (degraded to lazy path): cannot open %s: %s",
            path,
            exc,
        )
        return
    try:
        conn.execute("PRAGMA busy_timeout=5000")
        floor = int(conn.execute("PRAGMA user_version").fetchone()[0])
    except sqlite3.DatabaseError as exc:
        # Corrupt / non-sqlite file, or a lock still held past the timeout
        # (OperationalError is a DatabaseError subclass): defer to the lazy
        # bootstrap / degraded path, which self-heals, rather than abort boot.
        _log.warning(
            "boot schema gate skipped (degraded to lazy path): cannot read PRAGMA user_version from %s: %s",
            path,
            exc,
        )
        return
    finally:
        conn.close()
    if floor > HANDOFF_SCHEMA_VERSION:
        raise SchemaVersionMismatchError(floor, HANDOFF_SCHEMA_VERSION)


# Authorizer action codes that acquire (or escalate to) a SQLite RESERVED
# write lock. Matched against the resolved statement plan so CTE wrappers,
# leading comments, and unusual whitespace cannot hide a write ([CON-11],
# [DATA-16], internal). Do not include SQLITE_READ / SQLITE_SELECT.
_WRITE_LOCK_AUTHORIZER_ACTIONS: frozenset[int] = frozenset(
    {
        sqlite3.SQLITE_INSERT,
        sqlite3.SQLITE_UPDATE,
        sqlite3.SQLITE_DELETE,
        sqlite3.SQLITE_CREATE_INDEX,
        sqlite3.SQLITE_CREATE_TABLE,
        sqlite3.SQLITE_CREATE_TEMP_INDEX,
        sqlite3.SQLITE_CREATE_TEMP_TABLE,
        sqlite3.SQLITE_CREATE_TEMP_TRIGGER,
        sqlite3.SQLITE_CREATE_TEMP_VIEW,
        sqlite3.SQLITE_CREATE_TRIGGER,
        sqlite3.SQLITE_CREATE_VIEW,
        sqlite3.SQLITE_CREATE_VTABLE,
        sqlite3.SQLITE_DROP_INDEX,
        sqlite3.SQLITE_DROP_TABLE,
        sqlite3.SQLITE_DROP_TEMP_INDEX,
        sqlite3.SQLITE_DROP_TEMP_TABLE,
        sqlite3.SQLITE_DROP_TEMP_TRIGGER,
        sqlite3.SQLITE_DROP_TEMP_VIEW,
        sqlite3.SQLITE_DROP_TRIGGER,
        sqlite3.SQLITE_DROP_VIEW,
        sqlite3.SQLITE_DROP_VTABLE,
        sqlite3.SQLITE_ALTER_TABLE,
        sqlite3.SQLITE_REINDEX,
    }
)

# Write-capable PRAGMAs observed via SQLITE_PRAGMA with a non-None value arg.
# Unqualified pragmas report schema-name None (treated as main). Schema-qualified
# forms supply main or the attach alias in the fourth argument, so attribution is
# possible for those only (internal).
_WRITE_LOCK_PRAGMAS: frozenset[str] = frozenset({"user_version"})

# Authorizer action codes refused on armed connections when targeting
# main.state_owner (case-insensitive; [SECD-05]). Direct actions pass the
# object name in arg1 and schema in dbname; ALTER TABLE passes schema in arg1
# and table in arg2; trigger and index actions pass the object name in arg1,
# target table in arg2, and schema in dbname.
_STATE_OWNER_DIRECT_WRITE_ACTIONS: frozenset[int] = frozenset(
    {
        sqlite3.SQLITE_INSERT,
        sqlite3.SQLITE_UPDATE,
        sqlite3.SQLITE_DELETE,
        sqlite3.SQLITE_CREATE_TABLE,
        sqlite3.SQLITE_CREATE_VIEW,
        sqlite3.SQLITE_CREATE_VTABLE,
        sqlite3.SQLITE_DROP_TABLE,
        sqlite3.SQLITE_DROP_VIEW,
        sqlite3.SQLITE_DROP_VTABLE,
    }
)
_STATE_OWNER_TRIGGER_ACTIONS: frozenset[int] = frozenset(
    {
        sqlite3.SQLITE_CREATE_TRIGGER,
        sqlite3.SQLITE_DROP_TRIGGER,
    }
)
_STATE_OWNER_INDEX_ACTIONS: frozenset[int] = frozenset(
    {
        sqlite3.SQLITE_CREATE_INDEX,
        sqlite3.SQLITE_DROP_INDEX,
    }
)


def _is_main_schema(value: object) -> bool:
    return isinstance(value, str) and value.lower() == "main"


def _is_state_owner_object(value: object) -> bool:
    return isinstance(value, str) and value.lower() == "state_owner"


def _authorizer_denies_state_owner_change(
    action: object,
    arg1: object,
    arg2: object,
    dbname: object,
) -> bool:
    """Return True when an armed authorizer must deny a change to main.state_owner.

    Runs outside the write-lock tracker try block and must itself never raise
    ([SECD-05]).
    """
    if not isinstance(action, int):
        return False
    if action in _STATE_OWNER_DIRECT_WRITE_ACTIONS:
        return _is_main_schema(dbname) and _is_state_owner_object(arg1)
    if action == sqlite3.SQLITE_ALTER_TABLE:
        return _is_main_schema(arg1) and _is_state_owner_object(arg2)
    if action in _STATE_OWNER_TRIGGER_ACTIONS or action in _STATE_OWNER_INDEX_ACTIONS:
        return _is_main_schema(dbname) and (
            _is_state_owner_object(arg2) or _is_state_owner_object(arg1)
        )
    return False


def _strip_leading_sql_comments(sql: str) -> str:
    """Remove leading line and block comments so BEGIN prefix checks see the verb."""
    text = sql.lstrip()
    while True:
        if text.startswith("--"):
            newline = text.find("\n")
            if newline < 0:
                return ""
            text = text[newline + 1 :].lstrip()
            continue
        if text.startswith("/*"):
            end = text.find("*/")
            if end < 0:
                return ""
            text = text[end + 2 :].lstrip()
            continue
        return text


def _authorizer_target_schema(
    action: int,
    arg1: str | None,
    dbname: str | None,
) -> str | None:
    """Resolve the schema name for a write-lock authorizer callback.

    Most action codes deliver the schema in the fourth argument. ALTER TABLE
    (action 26) delivers it in arg1 and always passes None as dbname
    (internal; [CON-11], [DATA-14]).
    """
    if action == sqlite3.SQLITE_ALTER_TABLE:
        return arg1
    return dbname


def _schema_is_main_file(schema: str | None) -> bool:
    """True when *schema* is the main database file (or unattributed / None)."""
    return schema is None or schema == "main"


def _begin_takes_write_lock(sql: str) -> bool:
    """BEGIN IMMEDIATE/EXCLUSIVE take RESERVED without DML authorizer codes.

    The authorizer reports SQLITE_TRANSACTION with arg ``BEGIN`` for deferred,
    immediate, and exclusive forms alike, so those two lock-taking variants
    still need a narrow text check. Plain BEGIN / BEGIN DEFERRED do not.
    Leading comments before BEGIN, and comments between BEGIN and the
    IMMEDIATE/EXCLUSIVE verb, are stripped so they cannot hide the form
    (internal, internal).
    """
    text = _strip_leading_sql_comments(sql)
    if not text:
        return False
    upper = text.upper()
    if not upper.startswith("BEGIN"):
        return False
    # Re-strip after consuming BEGIN so an interior comment cannot hide
    # IMMEDIATE/EXCLUSIVE (internal).
    rest = _strip_leading_sql_comments(upper[5:])
    return rest.startswith("IMMEDIATE") or rest.startswith("EXCLUSIVE")


def _is_begin_statement(sql: str) -> bool:
    """True when *sql* starts with a top-level BEGIN keyword (after comments)."""
    text = _strip_leading_sql_comments(sql)
    if not text:
        return False
    upper = text.upper()
    if not upper.startswith("BEGIN"):
        return False
    return len(upper) == 5 or not (upper[5].isalnum() or upper[5] == "_")


def _split_sql_statements(sql_script: str) -> list[str]:
    """Split *sql_script* into top-level SQLite statements.

    Respects SQL string/identifier quotes, line/block comments, and
    ``CREATE [TEMP|TEMPORARY] TRIGGER ... BEGIN ... END;`` blocks so semicolons
    inside literals, comments, or trigger bodies do not split statements.
    """
    statements: list[str] = []
    n = len(sql_script)
    i = 0
    stmt_start = 0
    leading_words: list[str] = []
    in_trigger = False
    in_trigger_body = False
    case_depth = 0

    while i < n:
        ch = sql_script[i]
        if ch.isspace():
            i += 1
            continue
        if ch == "-" and i + 1 < n and sql_script[i + 1] == "-":
            newline = sql_script.find("\n", i + 2)
            i = n if newline < 0 else newline + 1
            continue
        if ch == "/" and i + 1 < n and sql_script[i + 1] == "*":
            end = sql_script.find("*/", i + 2)
            i = n if end < 0 else end + 2
            continue
        if ch in ("'", '"', "`"):
            quote = ch
            i += 1
            while i < n:
                if sql_script[i] == quote:
                    if i + 1 < n and sql_script[i + 1] == quote:
                        i += 2
                        continue
                    i += 1
                    break
                i += 1
            continue
        if ch == "[":
            end = sql_script.find("]", i + 1)
            i = n if end < 0 else end + 1
            continue
        if ch == ";":
            if not in_trigger_body:
                stmt = sql_script[stmt_start:i].strip()
                if stmt:
                    statements.append(stmt)
                stmt_start = i + 1
                leading_words.clear()
                in_trigger = False
                in_trigger_body = False
                case_depth = 0
            i += 1
            continue
        if ch.isalpha() or ch == "_":
            start = i
            i += 1
            while i < n and (sql_script[i].isalnum() or sql_script[i] == "_"):
                i += 1
            word = sql_script[start:i].upper()
            if len(leading_words) < 3:
                leading_words.append(word)
                if (len(leading_words) == 2 and leading_words[0] == "CREATE" and leading_words[1] == "TRIGGER") or (
                    len(leading_words) == 3
                    and leading_words[0] == "CREATE"
                    and leading_words[1] in ("TEMP", "TEMPORARY")
                    and leading_words[2] == "TRIGGER"
                ):
                    in_trigger = True
            if in_trigger:
                if not in_trigger_body and word == "BEGIN":
                    in_trigger_body = True
                    case_depth = 0
                elif in_trigger_body:
                    if word == "CASE":
                        case_depth += 1
                    elif word == "END":
                        if case_depth > 0:
                            case_depth -= 1
                        else:
                            in_trigger_body = False
                            in_trigger = False
            continue
        i += 1

    tail = sql_script[stmt_start:].strip()
    if tail:
        statements.append(tail)
    return statements


class _TrackedCursor(sqlite3.Cursor):
    """Cursor that feeds write-lock bookkeeping back to its connection."""

    def execute(self, sql, parameters=()):
        conn = self.connection
        tracked = conn if isinstance(conn, _TrackedConnection) else None
        prev_holds = False
        if tracked is not None:
            tracked._note_thread_owner()
            tracked._before_statement_owner_check()
            prev_holds = tracked._holds_write_lock
        try:
            result = super().execute(sql, parameters)
        except BaseException as exc:
            if tracked is not None:
                if not prev_holds and getattr(exc, "sqlite_errorcode", None) == sqlite3.SQLITE_AUTH:
                    tracked._set_holds_write_lock(False)
                tracked._sync_write_lock_after_error(exc)
            raise
        if tracked is not None:
            tracked._note_begin_write_lock(sql)
            tracked._sync_write_lock_after_statement()
        return result

    def executemany(self, sql, parameters):
        conn = self.connection
        tracked = conn if isinstance(conn, _TrackedConnection) else None
        prev_holds = False
        if tracked is not None:
            tracked._note_thread_owner()
            tracked._before_statement_owner_check()
            prev_holds = tracked._holds_write_lock
        try:
            result = super().executemany(sql, parameters)
        except BaseException as exc:
            if tracked is not None:
                if not prev_holds and getattr(exc, "sqlite_errorcode", None) == sqlite3.SQLITE_AUTH:
                    tracked._set_holds_write_lock(False)
                tracked._sync_write_lock_after_error(exc)
            raise
        if tracked is not None:
            tracked._note_begin_write_lock(sql)
            tracked._sync_write_lock_after_statement()
        return result

    def executescript(self, sql_script):
        conn = self.connection
        tracked = conn if isinstance(conn, _TrackedConnection) else None
        prev_script = None
        if tracked is not None:
            tracked._note_thread_owner()
            tracked._before_statement_owner_check()
            prev_script = tracked._begin_executescript_boundary()
        try:
            result = super().executescript(sql_script)
        except BaseException as exc:
            if tracked is not None:
                open_begin_index = tracked._end_executescript_boundary(prev_script)
                if tracked._safe_in_transaction():
                    tracked._note_begin_write_lock_script(sql_script, open_begin_index)
                tracked._sync_write_lock_after_error(exc)
            raise
        if tracked is not None:
            open_begin_index = tracked._end_executescript_boundary(prev_script)
            if tracked.in_transaction:
                tracked._note_begin_write_lock_script(sql_script, open_begin_index)
            tracked._sync_write_lock_after_statement()
        return result


# Live factory connections for hold-path barrier scans. Blocking-work
# chokepoints (subprocess / network / sleep / flock / lane dispatch) have no
# ``conn`` in hand; they consult this registry via
# :func:`process_holds_write_lock` so a RESERVED hold on a tracked connection
# *owned by the calling thread* fails closed ([CON-18], [CON-21]). Hold-and-
# wait is a property of a thread of control, not of a process — a lock-free
# sibling must proceed. WeakSet so closed/GC'd connections drop out without
# explicit unregister. Guarded by an RLock for multi-threaded writers.
_live_tracked_connections: weakref.WeakSet[_TrackedConnection] = weakref.WeakSet()
_live_tracked_connections_lock = threading.RLock()


class _TrackedConnection(sqlite3.Connection):
    """Connection subclass with an exact write-lock flag ([CON-11], [DATA-14]).

    Tracks whether this connection currently holds a SQLite RESERVED write
    lock from the statements it executes, rather than inferring from
    ``isolation_level`` / ``in_transaction`` (which disagrees with real
    lock state on three of four connection shapes).

    DML/DDL is observed via :meth:`set_authorizer` (resolved plan, not SQL
    text). The authorizer fires at PREPARE; connections are opened with
    ``cached_statements=0`` so every execution re-prepares and the callback
    cannot be skipped by a cached plan (internal; [CON-11], [DATA-14],
    [RES-01], [DATA-16]). ``holds_write_lock`` also requires
    ``in_transaction`` so autocommit and SAVEPOINT RELEASE clear the
    reported value without Python hooks (internal, internal).
    Write-lock tracking itself is a signal, never a gate ([RES-01], [RES-02],
    [OBS-08]): on an unarmed connection the authorizer always returns
    ``SQLITE_OK``, and lock-tracking failures or unknown action codes never
    deny.

    On an armed connection — armed only by :func:`_get_db_connection` with
    the runtime config's ``state_dir`` after open — the authorizer refuses
    (``SQLITE_DENY``) every change of ``state_owner`` in the ``main`` schema
    (case-insensitive: DML, DDL, ``ALTER TABLE``, triggers, and indexes)
    while continuing to allow reads and ``temp``/attached objects of the same
    name. ``execute``, ``executemany``, and ``executescript`` run through
    :meth:`cursor` and return that :class:`_TrackedCursor`, and
    ``cursor(factory)`` rejects factories whose result is not a
    :class:`_TrackedCursor` with ``TypeError``. The state-owner check is a
    separate gate in Python that runs after a statement — including when a
    statement ends with an exception while a writing transaction remains
    open — and before the next statement, ``executescript`` implicit commit,
    or ``commit()`` if an unverified write transaction is pending. On refusal
    or check error it rolls back the transaction, resets the tracker's state,
    and raises ([CON-11], [SECD-05]).

    Every instance is also registered in the process-level weak set used by
    :func:`process_holds_write_lock` so chokepoints without a ``conn`` can
    still detect a live RESERVED hold on *this thread*.

    Ownership rule (**last-user-owned**): ``_owner_thread_id`` is set at
    construction and refreshed on every statement path (execute /
    executemany / executescript / commit / rollback). The barrier scan
    attributes a RESERVED hold to the thread that last used the connection,
    not merely the creator. Failure mode of creator-owned: a connection
    opened on thread A and used (with ``check_same_thread=False``) on
    thread B would leave B's hold invisible to B's barrier scan. Last-user
    fail-closed residual: after B returns the connection, A can still see
    B's residual ownership until A touches the connection again — safer
    than a false negative under genuine hold-and-wait.
    """

    def __init__(self, *args, **kwargs) -> None:
        super().__init__(*args, **kwargs)
        # Flag + start stamp are owned exclusively by
        # :meth:`_set_holds_write_lock` after init (finding 14268).
        self._holds_write_lock = False
        self._write_lock_started_at: float | None = None
        # Separate Python-level state-owner gate, armed only by _get_db_connection.
        self._owner_state_dir: Path | None = None
        self._owner_checked_in_txn = False
        # Active executescript transaction-boundary tracking (CON-11).
        self._in_executescript = False
        self._script_begin_count = 0
        self._script_open_begin_index: int | None = None
        # Last-user ownership for thread-scoped barrier scans (see class doc).
        self._owner_thread_id = threading.get_ident()
        # Authorizer covers every statement on this connection (including
        # bootstrap). Unarmed connections always return SQLITE_OK; lock-tracking
        # failures and unknown codes never deny.
        self.set_authorizer(self._write_lock_authorizer)
        with _live_tracked_connections_lock:
            _live_tracked_connections.add(self)

    def _arm_state_owner_gate(self, state_dir: str | os.PathLike[str]) -> None:
        """Arm the Python-level state-owner write gate for this connection."""
        self._owner_state_dir = Path(state_dir)
        self._owner_checked_in_txn = False

    def _safe_in_transaction(self) -> bool:
        try:
            return bool(self.in_transaction)
        except sqlite3.ProgrammingError:
            return False

    def _reset_transaction_tracking(self) -> None:
        self._set_holds_write_lock(False)
        self._owner_checked_in_txn = False

    def _begin_executescript_boundary(self) -> tuple[bool, int, int | None]:
        prev = (
            self._in_executescript,
            self._script_begin_count,
            self._script_open_begin_index,
        )
        self._in_executescript = True
        self._script_begin_count = 0
        self._script_open_begin_index = None
        return prev

    def _end_executescript_boundary(self, prev: tuple[bool, int, int | None] | None) -> int | None:
        open_begin_index = self._script_open_begin_index
        if prev is not None:
            self._in_executescript, self._script_begin_count, self._script_open_begin_index = prev
        else:
            self._in_executescript = False
            self._script_begin_count = 0
            self._script_open_begin_index = None
        return open_begin_index

    def _enforce_state_owner(self) -> None:
        """Enforce state ownership once per writing transaction ([CON-11]).

        Runs only when armed, holding RESERVED, and inside an open
        transaction. Rolls back and resets tracker state on refusal or any
        error inside the check so a caller that swallows the exception and
        commits writes nothing.
        """
        state_dir = self._owner_state_dir
        if state_dir is None or self._owner_checked_in_txn:
            return
        if not self._holds_write_lock or not self.in_transaction:
            return
        try:
            from .state_owner import check_owner

            check_owner(self, state_dir)
        except BaseException:
            try:
                if self._safe_in_transaction():
                    super().rollback()
            finally:
                self._reset_transaction_tracking()
            raise
        self._owner_checked_in_txn = True

    def _before_statement_owner_check(self) -> None:
        """Check pending unverified write transactions before the next statement."""
        if not self.in_transaction:
            self._owner_checked_in_txn = False
            return
        self._enforce_state_owner()

    def _sync_write_lock_after_error(self, exc: BaseException) -> None:
        """Enforce ownership if a failing statement left a write transaction open ([SECD-05])."""
        if not self._safe_in_transaction():
            self._reset_transaction_tracking()
            return
        try:
            self._enforce_state_owner()
        except BaseException as check_exc:
            raise check_exc from exc

    def _set_holds_write_lock(self, value: bool) -> None:
        """Single owner for RESERVED-flag transitions and window timing.

        False→True stamps ``time.monotonic()``; True→False compares elapsed
        against :func:`_reserved_window_budget_seconds` and may emit one
        non-gating observation. Nested True→True does **not** re-stamp
        (outermost window wins). True→False observation is fail-open: any
        exception is swallowed so a broken observer cannot break a write
        ([OBS-08], [RES-01], [RES-02]).
        """
        want = bool(value)
        held = bool(self._holds_write_lock)
        if want and not held:
            # Open the RESERVED window.
            self._holds_write_lock = True
            self._write_lock_started_at = time.monotonic()
            return
        if want and held:
            # Nested / re-entrant hold: keep the outermost start stamp.
            return
        if not want and held:
            # Close the window; observe duration without gating.
            started = self._write_lock_started_at
            self._holds_write_lock = False
            self._write_lock_started_at = None
            try:
                if started is not None:
                    elapsed_s = time.monotonic() - float(started)
                    budget_s = _reserved_window_budget_seconds()
                    if elapsed_s > budget_s:
                        _observe_reserved_window_over_budget(elapsed_s, budget_s)
            except Exception:  # noqa: BLE001 — observation must never break writes
                pass
            return
        # False→False: keep cleared; no observation.
        self._holds_write_lock = False
        self._write_lock_started_at = None

    def _note_thread_owner(self) -> None:
        """Record the calling thread as the last user of this connection."""
        self._owner_thread_id = threading.get_ident()

    def _write_lock_authorizer(
        self,
        action: int,
        arg1: str | None,
        arg2: str | None,
        dbname: str | None,
        source: str | None,
    ) -> int:
        if self._owner_state_dir is not None and _authorizer_denies_state_owner_change(
            action, arg1, arg2, dbname
        ):
            return sqlite3.SQLITE_DENY
        try:
            # Inside executescript, SQLite commits any prior legacy transaction
            # before running the script and may end/start transactions within
            # the script itself. When a new transaction opens while no
            # transaction is open, end the prior transaction's lock, timing,
            # and ownership-check bookkeeping so post-script state reflects
            # only what the script itself left open ([CON-11]).
            if self._in_executescript and not self.in_transaction:
                if action == sqlite3.SQLITE_TRANSACTION and arg1 == "BEGIN":
                    self._reset_transaction_tracking()
                    self._script_begin_count += 1
                    self._script_open_begin_index = self._script_begin_count
                elif action == sqlite3.SQLITE_SAVEPOINT and arg1 == "BEGIN":
                    self._reset_transaction_tracking()
                    self._script_open_begin_index = None
            # Only main-file writes set the flag. Schema resolution is
            # action-code specific via :func:`_authorizer_target_schema`.
            # Unqualified pragmas report schema None (treated as main);
            # qualified forms supply main or the attach alias.
            # False positives here become over-refusals when the guard flips
            # (internal, internal, internal, internal;
            # [CON-11], [DATA-14], [OBS-08]).
            if action == sqlite3.SQLITE_PRAGMA:
                # Write form: arg1 is pragma name, arg2 is the assigned value
                # (string) on a write and None on a read (internal,
                # internal). Gate on schema the same way as other codes
                # (internal).
                if (
                    arg2 is not None
                    and (arg1 or "").lower() in _WRITE_LOCK_PRAGMAS
                    and _schema_is_main_file(_authorizer_target_schema(action, arg1, dbname))
                ):
                    self._set_holds_write_lock(True)
            elif action in _WRITE_LOCK_AUTHORIZER_ACTIONS:
                if _schema_is_main_file(_authorizer_target_schema(action, arg1, dbname)):
                    self._set_holds_write_lock(True)
        except Exception:  # noqa: BLE001 — tracker must never break statements
            pass
        return sqlite3.SQLITE_OK

    def _note_begin_write_lock(self, sql: str) -> None:
        if _begin_takes_write_lock(sql):
            self._set_holds_write_lock(True)

    def _note_begin_write_lock_script(
        self,
        sql_script: str,
        open_begin_index: int | None = None,
    ) -> None:
        if not isinstance(sql_script, str) or open_begin_index is None:
            return
        begin_stmts = [stmt for stmt in _split_sql_statements(sql_script) if _is_begin_statement(stmt)]
        if 1 <= open_begin_index <= len(begin_stmts):
            self._note_begin_write_lock(begin_stmts[open_begin_index - 1])

    def _sync_write_lock_after_statement(self) -> None:
        # Dual release mechanism (internal): clears the tracked flag
        # when no transaction remains (autocommit DML, SAVEPOINT RELEASE).
        # The peer is the ``in_transaction`` conjunct inside
        # :func:`holds_write_lock`, which masks a stale flag even if this
        # sync never ran. Keep both; removing either alone leaves the
        # remaining pins green and the redundancy invisible.
        if not self.in_transaction:
            self._reset_transaction_tracking()
            return
        self._enforce_state_owner()

    def execute(self, sql, parameters=()):
        self._note_thread_owner()
        self._before_statement_owner_check()
        self._refresh_deadline_timeout()
        cur = self.cursor()
        prev_holds = self._holds_write_lock
        try:
            result = sqlite3.Cursor.execute(cur, sql, parameters)
        except BaseException as exc:
            if not prev_holds and getattr(exc, "sqlite_errorcode", None) == sqlite3.SQLITE_AUTH:
                self._set_holds_write_lock(False)
            self._sync_write_lock_after_error(exc)
            raise
        self._note_begin_write_lock(sql)
        self._sync_write_lock_after_statement()
        return result

    def executemany(self, sql, parameters):
        self._note_thread_owner()
        self._before_statement_owner_check()
        self._refresh_deadline_timeout()
        cur = self.cursor()
        prev_holds = self._holds_write_lock
        try:
            result = sqlite3.Cursor.executemany(cur, sql, parameters)
        except BaseException as exc:
            if not prev_holds and getattr(exc, "sqlite_errorcode", None) == sqlite3.SQLITE_AUTH:
                self._set_holds_write_lock(False)
            self._sync_write_lock_after_error(exc)
            raise
        self._note_begin_write_lock(sql)
        self._sync_write_lock_after_statement()
        return result

    def executescript(self, sql_script):
        self._note_thread_owner()
        self._before_statement_owner_check()
        cur = self.cursor()
        prev_script = self._begin_executescript_boundary()
        try:
            result = sqlite3.Cursor.executescript(cur, sql_script)
        except BaseException as exc:
            open_begin_index = self._end_executescript_boundary(prev_script)
            if self._safe_in_transaction():
                self._note_begin_write_lock_script(sql_script, open_begin_index)
            self._sync_write_lock_after_error(exc)
            raise
        open_begin_index = self._end_executescript_boundary(prev_script)
        if self.in_transaction:
            self._note_begin_write_lock_script(sql_script, open_begin_index)
        # sqlite3.executescript issues COMMIT around the script; clear when
        # no transaction remains so the flag matches post-script state.
        self._sync_write_lock_after_statement()
        return result

    def _refresh_deadline_timeout(self) -> None:
        deadline = getattr(self, "_handoff_deadline", None)
        if deadline is not None:
            # Bypass our execute override to avoid recursion. Preparation may
            # issue many statements; each gets only the budget still left.
            timeout_ms = _handoff_deadline_timeout_ms(deadline)
            cap = getattr(self, "_handoff_busy_timeout_cap_ms", None)
            if cap is not None:
                timeout_ms = min(timeout_ms, cap)
            super().execute(f"PRAGMA busy_timeout={timeout_ms}")

    def commit(self) -> None:
        self._note_thread_owner()
        self._enforce_state_owner()
        try:
            super().commit()
        except BaseException:
            if not self._safe_in_transaction():
                self._reset_transaction_tracking()
            raise
        self._reset_transaction_tracking()

    def rollback(self) -> None:
        self._note_thread_owner()
        super().rollback()
        self._reset_transaction_tracking()

    def __exit__(self, exc_type, exc_val, exc_tb):
        if exc_type is None and exc_val is None and exc_tb is None:
            try:
                self.commit()
            except BaseException:
                try:
                    if self._safe_in_transaction():
                        self.rollback()
                    else:
                        self._reset_transaction_tracking()
                except BaseException:
                    self._reset_transaction_tracking()
                raise
        else:
            self.rollback()
        return False

    def cursor(self, factory=None):
        if factory is None:
            factory = _TrackedCursor
        cur = super().cursor(factory)
        if self._owner_state_dir is not None and not isinstance(cur, _TrackedCursor):
            try:
                cur.close()
            except Exception:  # noqa: BLE001 — cleanup must not mask TypeError
                pass
            raise TypeError(
                f"armed _TrackedConnection.cursor() requires a _TrackedCursor factory, got {type(cur).__name__}"
            )
        return cur


def holds_write_lock(conn: sqlite3.Connection) -> bool:
    """Return whether *conn* is tracked and currently holds a write lock.

    Requires both the authorizer/BEGIN flag and an open transaction: a write
    that already released RESERVED (autocommit, RELEASE) reports False
    without a Python-level commit/rollback hook ([CON-22], [OBS-08]).

    Untracked connections (e.g. plain ``sqlite3.connect`` results) return
    False rather than raising ([RES-06]).
    """
    if isinstance(conn, _TrackedConnection):
        # Dual release mechanism (internal): the ``in_transaction``
        # gate masks a stale flag when no transaction is open. The peer is
        # :meth:`_TrackedConnection._sync_write_lock_after_statement`, which
        # clears the flag itself after each statement. Keep both; removing
        # either alone leaves the remaining pins green and the redundancy
        # invisible.
        return bool(conn._holds_write_lock) and bool(conn.in_transaction)
    return False


def process_holds_write_lock() -> bool:
    """Return whether *this thread* currently holds RESERVED on a tracked connection.

    Blocking-work chokepoints (subprocess, network, sleep, flock, lane
    dispatch) rarely hold a ``conn`` reference. They call this view, derived
    from the live :class:`_TrackedConnection` weak set filtered to
    connections last used by ``threading.get_ident()`` — no durable table,
    no sidecar flock ([L067], [L313], [L478]).

    Granularity is thread, not process: [CON-21] hold-and-wait is a property
    of a thread of control. A sibling thread that holds RESERVED must not
    refuse a lock-free caller. A thread that genuinely holds RESERVED and
    then enters a chokepoint still fails closed.

    Thread-safe: the weak set is guarded by an RLock; each connection's
    authorizer flag is then read without holding the set lock so a long
    SQL statement cannot stall other threads registering connections.
    Fail-open on a dead/closed handle (treat as not holding) so a single
    broken connection cannot force a permanent raise.

    Untracked connections (plain ``sqlite3.connect``) are invisible here —
    same documented limit as :func:`holds_write_lock` returning False.
    """
    my_tid = threading.get_ident()
    with _live_tracked_connections_lock:
        conns = list(_live_tracked_connections)
    for conn in conns:
        try:
            if getattr(conn, "_owner_thread_id", None) != my_tid:
                continue
            if holds_write_lock(conn):
                return True
        except (sqlite3.Error, AttributeError, ValueError, TypeError):
            continue
    return False


def _open_db_connection(*, deadline: float | None = None) -> sqlite3.Connection:
    """Open and bootstrap a handoff DB connection. Caller owns ``close()``.

    Most callers should use :func:`_get_db_connection` instead, which
    wraps this in a context manager that auto-commits/rolls back and
    closes the file handle. Use this raw form only when the caller
    explicitly manages the connection lifecycle (e.g. test helpers that
    return a connection across function boundaries).

    Degraded mode: when a cold bootstrap hits lock contention,
    :func:`_bootstrap_handoff_schema` fails open without stamping the
    schema. The returned connection then points at a (possibly) schema-less
    DB — queries may raise ``no such table`` — and the FTS ensure step is
    skipped so no orphan FTS tables are committed. The next open retries
    the full bootstrap and self-heals.

    T14: proactively reaps dead/stale registered writers before open, and
    re-attempts once after a lock-time reaper pass. busy_timeout is set
    to :data:`HANDOFF_SQLITE_BUSY_TIMEOUT_MS` in
    :func:`_connect_handoff_sqlite` — do not re-add.
    An optional monotonic ``deadline`` bounds SQLite setup and subsequent
    SQL lock waits. Sidecar reaping/registration retain their own timeouts.
    """
    config = get_runtime_config()
    # Before mkdir and the sidecar reaper: refuse a forbidden DB first ([AGT-10]).
    _refuse_forbidden_handoff_db_write(config.db_path, via="_open_db_connection")
    config.state_dir.mkdir(parents=True, exist_ok=True)
    # Proactive dead/stale writer cleanup (sidecar registry; never touches a
    # live PID with a fresh heartbeat).
    # Connect-path reaper: non-blocking registry acquire ([L478]). Contention
    # or a held write lock degrades to an observable skip event, not a raise
    # swallowed by a broad except ([OBS-08], [RES-06]).
    try:
        from .db_writer_liveness import reap_stale_db_writers

        reap_stale_db_writers(config.db_path, non_blocking=True)
    except (OSError, RuntimeError, ValueError, TypeError, json.JSONDecodeError):
        # Narrow: genuine reaper faults still surface in logs; barrier /
        # contention skips are returned as events, not raised.
        _log.exception("wedged-writer reaper failed during connect (continuing)")

    connect_kwargs = {"deadline": deadline} if deadline is not None else {}
    conn = _connect_handoff_sqlite(config.db_path, **connect_kwargs)
    try:
        prepared = _prepare_handoff_connection(conn)
        if deadline is not None:
            _handoff_deadline_timeout_ms(deadline)
        return prepared
    except sqlite3.OperationalError as exc:
        if "locked" not in str(exc).lower():
            conn.close()
            raise
        # Lock path: reaper may free a dead/stale holder; retry once.
        conn.close()
        try:
            from .db_writer_liveness import reap_stale_db_writers

            reap_stale_db_writers(config.db_path, non_blocking=True)
        except (OSError, RuntimeError, ValueError, TypeError, json.JSONDecodeError):
            _log.exception("wedged-writer reaper failed after lock (continuing)")
        conn = _connect_handoff_sqlite(config.db_path, **connect_kwargs)
        try:
            prepared = _prepare_handoff_connection(conn)
            if deadline is not None:
                _handoff_deadline_timeout_ms(deadline)
            return prepared
        except BaseException:
            conn.close()
            raise
    except BaseException:
        conn.close()
        raise


# Bound for handoff SQLite lock waits ([RES-02]). Matches the codemap lease /
# runner convention (30s). Set on both sqlite3.connect(timeout=...) and
# PRAGMA busy_timeout so the effective wait does not depend on which of the
# two wins for a given Python/SQLite pairing.
HANDOFF_SQLITE_BUSY_TIMEOUT_MS = 30000

# WAL + NORMAL (1): a power loss can lose the most recent committed
# transactions but cannot corrupt the database. FULL (2, SQLite default)
# fsyncs every commit; under four concurrent Claude sessions that fsync is
# the stall. Documented SQLite tradeoff for a coordination/telemetry DB
# (https://www.sqlite.org/pragma.html#pragma_synchronous — "WAL mode is
# safe from corruption with synchronous=NORMAL"). Per-connection — not
# persistent in the file — unlike journal_mode. Must be set on every writer
# handle before it is handed out. Not applied on mode=ro: setting it takes a
# pager lock (measured 30.018s under DELETE-journal BEGIN EXCLUSIVE).
HANDOFF_SQLITE_SYNCHRONOUS = 1

# Negative cache_size is KiB. Default -2000 is 2 MiB against a measured
# 284 MB operator DB. 64 MiB (-65536) holds the hot coordination set:
# review_findings 39.5 MB + findings_fts_content 19.2 MB + lane_messages
# 9.9 MB ≈ 69 MB. concept_embeddings (130.9 MB) is scan/rebuild oriented
# and is left to the OS page cache rather than pinning ~131 MB per
# connection (four sessions × 131 MB would dwarf the stall we are fixing).
# Per-connection, not persistent.
HANDOFF_SQLITE_CACHE_SIZE = -65536

# In-process counter when a mode=ro connect skips cache_size under a locked
# pager ([OBS-08]). Tests / process diagnostics only — no DB writes.
readonly_cache_size_skipped_count = 0

# Connect-time ANALYZE must not burn the factory 30s busy_timeout [RES-17].
# Stale sqlite_stat1 is a performance degradation, not a correctness break
# ([SECD-05 inverted]). Zero matches the RO cache_size fail-open pattern.
HANDOFF_PLANNER_STATS_BUSY_TIMEOUT_MS = 0

# An absent intern lookup index degrades performance; retry next open rather
# than spend the factory 30s waiting on another writer's lock.
# Stay below _RESERVED_WINDOW_BUDGET_DEFAULT_S: a contended CREATE raises,
# skipping _TrackedConnection.execute's write-lock sync. The authorizer's
# window closes on the next tracked statement; waiting at or above the budget
# would log "RESERVED write-lock window exceeded budget" and increment
# reserved_window_over_budget_count on every contended attempt.
HANDOFF_CONCEPT_EMBEDDINGS_INDEX_BUSY_TIMEOUT_MS = 1500

# In-process counter when connect-time ANALYZE skips under BUSY/LOCKED
# ([OBS-08]). Tests / process diagnostics only — no DB writes.
review_findings_analyze_skipped_count = 0

# LOAD/ADD/STORE on a module int is not atomic across MCP worker threads.
# Both OBS-08 skip counters share this lock so concurrent opens cannot
# under-count the contention they exist to record.
_obs_counter_lock = threading.Lock()


# RES-06 bounded retry for PRAGMA journal_mode=WAL only.
# COLD delete->WAL conversion testing measured failures with waits of 8-23ms
# against a 30000ms busy_timeout: SQLite returns SQLITE_BUSY immediately for
# exclusive journal-mode conversion and never invokes the busy handler, so no
# busy_timeout value can protect this statement
# (FACTORY-JOURNALMODE-RACE-01). RES-01 licenses retry: journal_mode=WAL converges
# to a state rather than accumulating an effect. RES-02: retry only lock classes
# via is_lock_contention_error (BUSY/LOCKED including extended result codes);
# other errors propagate unretried. CARD-07: after
# the attempt ceiling, re-raise — never return a connection that skipped WAL.
# PERF-16: delays escalate from 5ms, cap at 40ms; 6 attempts / ~115ms cumulative
# sleep covers the measured 8-23ms contention window with margin while staying
# far inside any caller's patience. Do NOT read-then-conditionally-write
# (CON-11 / CON-05 check-then-act atomicity violation; inert on COLD arm).
JOURNAL_MODE_WAL_MAX_ATTEMPTS = 6
JOURNAL_MODE_WAL_RETRY_DELAYS_MS: tuple[int, ...] = (5, 10, 20, 40, 40)


def _lock_retry_sleep(attempt: int) -> None:
    """Bounded lock backoff. Must not use blocking_sleep (held-lock barrier)."""
    delay_ms = JOURNAL_MODE_WAL_RETRY_DELAYS_MS[min(attempt, len(JOURNAL_MODE_WAL_RETRY_DELAYS_MS) - 1)]
    # Bounded backoff [CARD-09]. Must NOT use blocking_sleep: under a held
    # write lock that raises WriteLockHeldAcrossBlockingWorkError from
    # inside the handler, destroying the retry and masking last_exc.
    time.sleep(delay_ms / 1000.0)


def _handoff_deadline_timeout_ms(deadline: float, *, min_busy_timeout_ms: int = 0) -> int:
    """Return remaining SQLite patience, refusing an expired monotonic deadline."""
    remaining = deadline - time.monotonic()
    if remaining <= 0:
        raise TimeoutError("handoff connection deadline exceeded")
    return min(HANDOFF_SQLITE_BUSY_TIMEOUT_MS, max(min_busy_timeout_ms, int(remaining * 1000)))


def _apply_journal_mode_wal(conn: sqlite3.Connection, *, deadline: float | None = None) -> None:
    """Issue ``PRAGMA journal_mode=WAL`` with RES-06 bounded lock retry.

    Single enforcement point for this factory ([ARCH-13]). Retries lock
    errors *and* silent no-ops (SQLite returns the current mode with no
    error when conversion cannot take effect). Re-raises the original lock
    exception after the attempt ceiling, or refuses with RuntimeError when
    the reported mode is not WAL ([CARD-07] — never hand out a non-WAL
    writer).
    """
    last_exc: BaseException | None = None
    last_mode: str | None = None
    for attempt in range(JOURNAL_MODE_WAL_MAX_ATTEMPTS):
        if deadline is not None:
            conn.execute(f"PRAGMA busy_timeout={_handoff_deadline_timeout_ms(deadline)}")
        try:
            row = conn.execute("PRAGMA journal_mode=WAL;").fetchone()
            mode = str(row[0]).lower() if row is not None else ""
            if mode == "wal":
                return
            last_mode = mode
            last_exc = None
        except sqlite3.OperationalError as exc:
            if not is_lock_contention_error(exc):
                raise
            last_exc = exc
        if attempt + 1 >= JOURNAL_MODE_WAL_MAX_ATTEMPTS:
            break
        if deadline is None:
            _lock_retry_sleep(attempt)
        else:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise TimeoutError("handoff connection deadline exceeded") from last_exc
            delay_ms = JOURNAL_MODE_WAL_RETRY_DELAYS_MS[min(attempt, len(JOURNAL_MODE_WAL_RETRY_DELAYS_MS) - 1)]
            time.sleep(min(delay_ms / 1000.0, remaining))
    if deadline is not None:
        _handoff_deadline_timeout_ms(deadline)
    if last_exc is not None:
        raise last_exc
    raise RuntimeError(
        f"PRAGMA journal_mode=WAL did not take effect (reported {last_mode!r}); "
        "refusing to hand out a non-WAL writer [CARD-07]"
    )


def _apply_handoff_session_pragmas(conn: sqlite3.Connection) -> None:
    """Apply writer session pragmas that are not persisted in the database file.

    ``journal_mode`` IS persistent and is owned by the WAL retry path; this
    helper must not change it. ``synchronous`` and ``cache_size`` are
    per-connection (like ``busy_timeout``) and must be set on the same handle
    that will write.

    ``HANDOFF_SQLITE_SYNCHRONOUS`` (NORMAL) is applied only after a WAL
    readback. SQLite documents that NORMAL is crash-safe in WAL and is
    **not** equivalent in DELETE/TRUNCATE/PERSIST — a no-op journal_mode
    conversion plus unconditional NORMAL would be a new corruption window.
    Non-WAL handles keep SQLite's default FULL.

    mmap_size is intentionally unset: the stall is commit fsync under WAL
    FULL, which this helper addresses with synchronous=NORMAL. mmap_size
    does not reduce fsyncs and was not measured to help this workload.
    """
    row = conn.execute("PRAGMA journal_mode;").fetchone()
    mode = str(row[0]).lower() if row is not None else ""
    if mode == "wal":
        conn.execute(f"PRAGMA synchronous={HANDOFF_SQLITE_SYNCHRONOUS};")
    conn.execute(f"PRAGMA cache_size={HANDOFF_SQLITE_CACHE_SIZE};")


def _apply_readonly_cache_size(
    conn: sqlite3.Connection, *, deadline: float | None = None, min_busy_timeout_ms: int = 0
) -> None:
    """Set ``cache_size`` on a ``mode=ro`` handle without burning busy_timeout.

    Setting ``PRAGMA cache_size`` (and ``synchronous``) takes a pager lock.
    Under DELETE journal + ``BEGIN EXCLUSIVE`` that wait uses whatever
    busy_timeout is already installed — the factory's 30s — before a caller
    such as a bounded fingerprint read can narrow it to 1s (measured
    20.060s for cache_size, 30.018s for synchronous). WAL readers do not
    contend, so production handoff.db applies cache_size instantly.

    Temporarily set busy_timeout=0 so a locked pager fails immediately,
    then restore the contractual 30s, or the remaining absolute deadline
    budget for bounded readers. Skip the cache_size assignment on
    lock errors; do not skip other failures. The skip is an observable
    event ([OBS-08]): warning log + ``readonly_cache_size_skipped_count``.
    ``synchronous`` is not applied on RO handles: readers never commit,
    and the same pager lock would stall the 1s fingerprint path.
    """
    global readonly_cache_size_skipped_count
    conn.execute("PRAGMA busy_timeout=0;")
    try:
        conn.execute(f"PRAGMA cache_size={HANDOFF_SQLITE_CACHE_SIZE};")
    except sqlite3.OperationalError as exc:
        if not is_lock_contention_error(exc):
            raise
        with _obs_counter_lock:
            readonly_cache_size_skipped_count += 1
        _log.warning(
            "PRAGMA cache_size skipped on read-only connect (pager locked); leaving SQLite default cache [OBS-08]"
        )
    finally:
        timeout_ms = (
            HANDOFF_SQLITE_BUSY_TIMEOUT_MS if deadline is None
            else _handoff_deadline_timeout_ms(deadline, min_busy_timeout_ms=min_busy_timeout_ms)
        )
        conn.execute(f"PRAGMA busy_timeout={timeout_ms};")


# ---------------------------------------------------------------------------
# Fail-closed forbidden handoff.db guard (finding 31879, [SECD-05])
# ---------------------------------------------------------------------------
#
# The handoff test suite exports FORBIDDEN_HANDOFF_DB_ENV (os.pathsep-separated
# DB paths: the operator's production handoff.db) for the whole session. Any
# write-capable open of a listed DB, or of its -wal / -shm / -journal sidecar,
# raises ProductionHandoffDBWriteError *before* SQLite touches the file:
#
# - ``_connect_handoff_sqlite`` checks the env on every writer open, so a CLI
#   child process that inherits the env refuses too;
# - an audit hook (``sys.addaudithook``) refuses direct ``sqlite3.connect`` and
#   write-mode ``open`` / ``os.remove`` / ``os.rename`` / ``os.truncate`` of the
#   same paths. The test conftest installs it in-process; any process importing
#   this module with the env set installs it at import.
#
# A detector at session end cannot undo a write and only sees the rows it is
# keyed on; this refuses the open itself. URI ``mode=ro`` opens stay allowed
# (the session-end pollution detector reads production that way). With the env
# unset and nothing registered, every check is a no-op: production unchanged.

FORBIDDEN_HANDOFF_DB_ENV = "WORKBAY_HANDOFF_FORBIDDEN_DB"
_HANDOFF_DB_SIDECAR_SUFFIXES = ("", "-wal", "-shm", "-journal")
_FORBIDDEN_DB_AUDIT_EVENTS = frozenset({"sqlite3.connect", "open", "os.remove", "os.rename", "os.truncate"})
_OPEN_WRITE_FLAGS = os.O_CREAT | os.O_TRUNC | os.O_APPEND


class ProductionHandoffDBWriteError(Exception):
    """A write-capable open targeted a handoff DB the session declared forbidden.

    Deliberately not ``sqlite3.Error`` / ``OSError`` / ``RuntimeError``: the
    fail-open handlers on the connect path (reaper, registry, cache pragmas)
    catch those and continue; this must surface ([AGT-10]).
    """

    def __init__(self, path: str, *, via: str, test: str | None) -> None:
        self.path = path
        self.via = via
        self.test = test
        super().__init__(
            f"refused write-capable open of forbidden production handoff DB {path} "
            f"via {via} during test {test or '<outside a test call>'} "
            f"({FORBIDDEN_HANDOFF_DB_ENV} is set). Keep test state under a tmp "
            "state_dir= or the hermetic WORKBAY_HANDOFF_STATE_DIR pin."
        )


# Paths registered in-process; consulted alongside the env so a test that
# deletes the env var cannot disarm the in-process hook.
_forbidden_handoff_db_registered: frozenset[str] = frozenset()
_forbidden_handoff_db_env_cache: tuple[str, frozenset[str]] = ("", frozenset())
# (registered, env family, union, union basenames), reused while both inputs are unchanged.
_forbidden_handoff_db_union_cache: tuple[object, object, frozenset[str], frozenset[str]] = (
    None,
    None,
    frozenset(),
    frozenset(),
)
_forbidden_handoff_db_hook_installed = False
_forbidden_handoff_db_hook_state = threading.local()
# Every refusal is recorded, so a caller that swallows the exception under a
# broad ``except Exception`` still leaves evidence the test conftest fails on.
forbidden_handoff_db_violations: list[ProductionHandoffDBWriteError] = []


def _handoff_db_family(path: str | os.PathLike[str]) -> frozenset[str]:
    real = os.path.realpath(os.fspath(path))
    return frozenset(real + suffix for suffix in _HANDOFF_DB_SIDECAR_SUFFIXES)


def forbidden_handoff_db_paths_from_env() -> frozenset[str]:
    """Resolved DB family named by ``WORKBAY_HANDOFF_FORBIDDEN_DB`` (empty when unset)."""
    global _forbidden_handoff_db_env_cache
    raw = os.environ.get(FORBIDDEN_HANDOFF_DB_ENV, "")
    cached_raw, cached_family = _forbidden_handoff_db_env_cache
    if raw == cached_raw:
        return cached_family
    family: set[str] = set()
    for entry in raw.split(os.pathsep):
        if entry.strip():
            family |= _handoff_db_family(entry.strip())
    _forbidden_handoff_db_env_cache = (raw, frozenset(family))
    return _forbidden_handoff_db_env_cache[1]


def _forbidden_handoff_db_family() -> tuple[frozenset[str], frozenset[str]]:
    """(forbidden paths, their basenames): registered in-process plus env."""
    global _forbidden_handoff_db_union_cache
    registered = _forbidden_handoff_db_registered
    from_env = forbidden_handoff_db_paths_from_env()
    cached_registered, cached_env, family, names = _forbidden_handoff_db_union_cache
    if registered is cached_registered and from_env is cached_env:
        return family, names
    family = registered | from_env
    names = frozenset(os.path.basename(path) for path in family)
    _forbidden_handoff_db_union_cache = (registered, from_env, family, names)
    return family, names


def _sqlite_write_target(database: object) -> str | None:
    """Filesystem path ``sqlite3.connect(database)`` may write, or None.

    None for in-memory databases and URI opens whose every ``mode`` is ``ro``.
    Anything else (plain paths, ``mode=rw`` / ``rwc``, no mode) is write-capable.
    """
    if isinstance(database, bytes):
        database = os.fsdecode(database)
    if not isinstance(database, (str, os.PathLike)):
        return None
    database = os.fspath(database)
    if database in ("", ":memory:"):
        return None
    if not database.startswith("file:"):
        return database
    location, _, query = database[len("file:") :].partition("#")[0].partition("?")
    modes = parse_qs(query).get("mode", [])
    if modes and all(mode in ("ro", "memory") for mode in modes):
        return None
    if location.startswith("//"):
        # file://[localhost]/abs/path -> drop the authority.
        slash = location.find("/", 2)
        location = location[slash:] if slash >= 0 else ""
    return unquote(location) or None


def _refuse_forbidden_handoff_db_write(path: str | os.PathLike[str], *, via: str) -> None:
    """Raise ProductionHandoffDBWriteError when *path* is a forbidden handoff DB file."""
    forbidden, _names = _forbidden_handoff_db_family()
    if not forbidden:
        return
    real = os.path.realpath(os.fspath(path))
    if real not in forbidden:
        return
    error = ProductionHandoffDBWriteError(real, via=via, test=os.environ.get("PYTEST_CURRENT_TEST"))
    forbidden_handoff_db_violations.append(error)
    raise error


def _audited_write_targets(event: str, args: tuple) -> tuple[object, ...]:
    if event == "sqlite3.connect":
        target = _sqlite_write_target(args[0])
        return () if target is None else (target,)
    if event == "open":
        # This event fires on every file open: reject reads, then non-matching
        # basenames, before any realpath syscalls.
        path, mode, flags = args
        writes = (
            isinstance(flags, int) and (flags & os.O_ACCMODE != os.O_RDONLY or flags & _OPEN_WRITE_FLAGS)
        ) or bool(mode and any(ch in mode for ch in "wax+"))
        if not writes or not isinstance(path, (str, bytes, os.PathLike)):
            return ()
        if os.path.basename(os.fsdecode(path)) not in _forbidden_handoff_db_family()[1]:
            return ()
        return (path,)
    if event == "os.rename":
        return args[:2]
    return args[:1]  # os.remove / os.truncate


def _forbidden_handoff_db_audit_hook(event: str, args: tuple) -> None:
    if event not in _FORBIDDEN_DB_AUDIT_EVENTS:
        return
    state = _forbidden_handoff_db_hook_state
    if getattr(state, "active", False):
        return
    state.active = True
    try:
        for target in _audited_write_targets(event, args):
            if isinstance(target, (str, bytes, os.PathLike)):
                _refuse_forbidden_handoff_db_write(os.fsdecode(target), via=f"audit hook {event}")
    finally:
        state.active = False


def install_forbidden_handoff_db_guard(paths: tuple[str | os.PathLike[str], ...] = ()) -> None:
    """Forbid write-capable opens of *paths* (plus the env list) in this process.

    Idempotent; audit hooks cannot be removed, so later calls only widen the
    registered set. The hook re-reads the env on every event, so env changes
    (including a test's own ``monkeypatch.setenv``) take effect immediately.
    """
    global _forbidden_handoff_db_registered, _forbidden_handoff_db_hook_installed
    family = set(_forbidden_handoff_db_registered)
    for path in paths:
        family |= _handoff_db_family(path)
    _forbidden_handoff_db_registered = frozenset(family)
    if not _forbidden_handoff_db_hook_installed:
        import sys

        sys.addaudithook(_forbidden_handoff_db_audit_hook)
        _forbidden_handoff_db_hook_installed = True


# Child processes of a guarded test session inherit the env: arm at import so a
# direct sqlite3.connect in a CLI child is refused, not only factory opens.
if forbidden_handoff_db_paths_from_env():
    install_forbidden_handoff_db_guard()


def _enable_handoff_foreign_keys(conn: sqlite3.Connection) -> None:
    conn.execute("PRAGMA foreign_keys = ON")
    row = conn.execute("PRAGMA foreign_keys").fetchone()
    if row is None or row[0] != 1:
        raise sqlite3.OperationalError("handoff writer requires foreign key enforcement")


def _connect_handoff_sqlite(
    db_path, *, deadline: float | None = None, existing_only: bool = False
) -> sqlite3.Connection:
    target = _sqlite_write_target(db_path)
    if target is not None:
        _refuse_forbidden_handoff_db_write(target, via="_connect_handoff_sqlite")
    timeout_ms = HANDOFF_SQLITE_BUSY_TIMEOUT_MS if deadline is None else _handoff_deadline_timeout_ms(deadline)
    options = {}
    if existing_only:
        db_path = Path(db_path).expanduser().resolve().as_uri() + "?mode=rw"
        options["uri"] = True
    conn = sqlite3.connect(
        db_path,
        timeout=timeout_ms / 1000.0,
        factory=_TrackedConnection,
        # Authorizer fires at prepare time; a prepared-statement cache would
        # let a repeated write escape detection. Disable it unconditionally
        # so every execution re-prepares and the callback always runs
        # (internal; ~2.35 µs/statement).
        cached_statements=0,
        **options,
    )
    try:
        conn._handoff_deadline = deadline
        conn.row_factory = sqlite3.Row
        _enable_handoff_foreign_keys(conn)
        # busy_timeout before journal_mode so the connection carries configured
        # patience from the earliest possible statement. Ordering does NOT fix the
        # journal_mode race (exclusive-access statements bypass the busy handler);
        # it is correctness of ordering only, not the remedy (RES-06 retry is).
        conn.execute(f"PRAGMA busy_timeout={timeout_ms};")
        if deadline is None:
            _apply_journal_mode_wal(conn)
        else:
            _apply_journal_mode_wal(conn, deadline=deadline)
        # synchronous=NORMAL is the WAL-mode latency lever; apply after WAL so
        # the pairing is explicit. cache_size is session-scoped on this handle.
        _apply_handoff_session_pragmas(conn)
        if deadline is not None:
            _handoff_deadline_timeout_ms(deadline)
        return conn
    except BaseException:
        conn.close()
        raise


def _close_unpublished_connection(conn: sqlite3.Connection) -> None:
    """Close a factory-owned handle whose setup failed, without masking the setup error.

    The handle was never returned, so no caller can close it ([RES-13]). A
    failing close is logged and dropped: the caller re-raises the original
    setup exception unchanged, and that exception is what it must act on.
    """
    try:
        conn.close()
    except Exception:
        _log.warning(
            "handoff read-only connection close failed after setup error; original error propagates",
            exc_info=True,
        )


def connect_handoff_db(
    db_path,
    *,
    read_only: bool = False,
    deadline: float | None = None,
    existing_only: bool = False,
    min_busy_timeout_ms: int = 0,
) -> sqlite3.Connection:
    """Public handoff.db connection factory ([ARCH-13], [RES-02]).

    Structural busy_timeout contract for every handoff.db handle. Prefer this
    over bare ``sqlite3.connect``: Python's default ``timeout`` is 5.0s, which
    *does* install a busy timeout of 5000 ms — the defect is the wrong bound
    relative to this package's 30s contract (``HANDOFF_SQLITE_BUSY_TIMEOUT_MS``),
    not a missing pragma. Passing ``timeout=30.0`` to ``sqlite3.connect`` yields
    30000 ms; the factory also applies ``PRAGMA busy_timeout`` and the rest of
    the handoff open contract (WAL for writers, row_factory, foreign_keys,
    per-connection ``synchronous`` / ``cache_size``).

    When ``read_only`` is True the file is opened via URI ``mode=ro`` and
    ``journal_mode`` is left alone (WAL cannot be set on a read-only handle and
    must not be mutated by diagnostic/lease readers). ``PRAGMA busy_timeout``
    still applies so readers wait out short writers. ``cache_size`` is applied
    with a lock fail-open so a DELETE-journal exclusive holder cannot burn
    the 30s factory timeout; ``synchronous`` is writer-only.
    For explicit-path read-only connections, ``deadline`` supplies setup-time
    patience from an absolute monotonic timestamp, with no schema/bootstrap or
    journal mutations. The returned handle's ``busy_timeout`` snapshots the
    remaining setup budget; later lock waits can reuse that allowance. Its
    progress handler checks expiry periodically, so it cannot bound lock waits
    or reject every short statement started after expiry. ``query_only`` rejects
    temporary writes as well as main-file writes.
    Use ``bounded_handoff_read`` for an absolute end-to-end deadline on
    open/read/close, including delayed statements and non-SQLite stalls. Ordinary
    callers retain their default 30-second policy. Callers may set a minimum
    busy timeout for a read-only open that starts before its deadline. ([NAME-03])
    An existing-only writer opens with ``mode=rw`` and can supply a deadline.
    This factory does not bootstrap schema.
    """
    if existing_only and not read_only:
        return _connect_handoff_sqlite(db_path, deadline=deadline, existing_only=True)
    if deadline is not None:
        if not read_only:
            raise ValueError("explicit-path deadline requires read_only=True")
        timeout_ms = _handoff_deadline_timeout_ms(deadline, min_busy_timeout_ms=min_busy_timeout_ms)
        conn = _open_bounded_roster_read_connection(db_path, busy_timeout_ms=timeout_ms)
        try:
            conn.set_progress_handler(lambda: int(time.monotonic() >= deadline), 1000)
            conn.execute("PRAGMA query_only=ON")
            _apply_readonly_cache_size(conn, deadline=deadline, min_busy_timeout_ms=min_busy_timeout_ms)
            return conn
        except BaseException:
            conn.close()
            raise
    if read_only:
        from pathlib import Path

        path = Path(db_path).expanduser().resolve()
        uri = f"{path.as_uri()}?mode=ro"
        conn = sqlite3.connect(
            uri,
            uri=True,
            timeout=HANDOFF_SQLITE_BUSY_TIMEOUT_MS / 1000.0,
            cached_statements=0,
        )
        try:
            conn.row_factory = sqlite3.Row
            # No journal_mode=WAL: SQLite refuses WAL mode changes on a read-only
            # connection. busy_timeout still applies so RO readers wait.
            conn.execute(f"PRAGMA busy_timeout={HANDOFF_SQLITE_BUSY_TIMEOUT_MS};")
            _apply_readonly_cache_size(conn)
        except BaseException:
            # Unpublished until every setup step succeeds: the factory owns the
            # handle, closes it, then re-raises the original setup exception.
            _close_unpublished_connection(conn)
            raise
        return conn
    return _connect_handoff_sqlite(db_path)


def _run_exclusive_sqlite_statement(conn: sqlite3.Connection, sql: str) -> None:
    """Execute *sql* at busy_timeout=0 with bounded BUSY/LOCKED retry.

    Exclusive statements (VACUUM, journal_mode conversion) may bypass the
    busy handler or wait the full factory timeout. Fail fast, retry lock
    contention with the journal_mode backoff, then restore the previous
    timeout with a readback. Restore failure is WARNING + raise — never
    return a handle left at busy_timeout=0.
    """
    previous_busy = int(conn.execute("PRAGMA busy_timeout").fetchone()[0])
    work_exc: BaseException | None = None
    restore_exc: sqlite3.Error | None = None
    try:
        conn.execute("PRAGMA busy_timeout=0;")
        last_exc: sqlite3.OperationalError | None = None
        for attempt in range(JOURNAL_MODE_WAL_MAX_ATTEMPTS):
            try:
                conn.execute(sql)
                last_exc = None
                break
            except sqlite3.OperationalError as exc:
                if not is_lock_contention_error(exc):
                    raise
                last_exc = exc
                if attempt + 1 >= JOURNAL_MODE_WAL_MAX_ATTEMPTS:
                    break
                _lock_retry_sleep(attempt)
        if last_exc is not None:
            raise RuntimeError(
                f"{sql.strip()} refused: SQLITE_BUSY/LOCKED after bounded retry; "
                "live writers hold RESERVED — drain MCP writer sessions and retry"
            ) from last_exc
    except Exception as exc:
        work_exc = exc
    finally:
        try:
            conn.execute(f"PRAGMA busy_timeout={previous_busy};")
            restored = int(conn.execute("PRAGMA busy_timeout").fetchone()[0])
            if restored != previous_busy:
                raise sqlite3.OperationalError(
                    f"PRAGMA busy_timeout restore readback {restored} != intended {previous_busy}"
                )
        except sqlite3.Error as exc:
            restore_exc = exc
            _log.warning(
                "failed to restore PRAGMA busy_timeout (previous=%s intended=%s) "
                "after exclusive statement %r: %s [OBS-08]",
                previous_busy,
                previous_busy,
                sql,
                exc,
            )
    if restore_exc is not None:
        raise RuntimeError(
            f"exclusive statement {sql!r} left busy_timeout unrestored "
            f"(intended {previous_busy} ms); connection is not healthy"
        ) from restore_exc
    if work_exc is not None:
        raise work_exc


def vacuum_handoff_connection(conn: sqlite3.Connection) -> dict[str, int]:
    """Run VACUUM on an existing connection. Refuses an open transaction.

    VACUUM takes an exclusive lock and rewrites the whole file. It cannot
    run inside BEGIN, and this package does not invoke it at connect —
    callers must call :func:`vacuum_handoff_db` (or this helper) on purpose.
    After VACUUM, this helper also refreshes ``review_findings`` planner
    stats (fail-closed ``ANALYZE`` through
    :func:`_run_exclusive_sqlite_statement`) so ``sqlite_stat1`` names
    ``idx_review_findings_finding_id`` without putting that write on the
    connection-open path (DBINTG-H-02). A peer that takes BEGIN IMMEDIATE
    in the VACUUM/ANALYZE gap gets the same bounded live-writers envelope
    as VACUUM, not a raw factory-timeout ``OperationalError``.

    Why full VACUUM rather than ``PRAGMA incremental_vacuum``: existing
    operator DBs have ``auto_vacuum=NONE`` (0). Switching to INCREMENTAL
    itself requires a full VACUUM to rewrite the database header, so
    incremental_vacuum is not a cheaper first step on the live 284 MB
    file. Sibling lanes are about to delete ~98 MB of embeddings plus
    tens of MB of review findings in a batch; one exclusive VACUUM after
    those deletes returns that space to the filesystem. incremental_vacuum
    would only help *subsequent* steady-state deletes after that conversion,
    which this package does not own.
    """
    if conn.in_transaction:
        raise RuntimeError(
            "VACUUM refused: connection has an open transaction; "
            "VACUUM takes an exclusive lock and must not run inside BEGIN"
        )
    before = int(conn.execute("PRAGMA page_count").fetchone()[0])
    # VACUUM requires autocommit. The default isolation_level="" wrapper
    # may emit an implicit BEGIN around DML/DDL; force autocommit for the
    # statement and restore afterwards. Re-check in_transaction after the
    # switch in case the page_count query opened one. Exclusive lock
    # retry lives in :func:`_run_exclusive_sqlite_statement`.
    previous_isolation = conn.isolation_level
    try:
        conn.isolation_level = None
        if conn.in_transaction:
            raise RuntimeError(
                "VACUUM refused: connection has an open transaction; "
                "VACUUM takes an exclusive lock and must not run inside BEGIN"
            )
        _run_exclusive_sqlite_statement(conn, "VACUUM")
        # Same autocommit window: ANALYZE after isolation restore would sit
        # in an implicit transaction that sqlite3.close() rolls back.
        # fail_open=False routes through the exclusive-statement bound.
        _refresh_review_findings_planner_stats(conn, fail_open=False)
    finally:
        conn.isolation_level = previous_isolation
    after = int(conn.execute("PRAGMA page_count").fetchone()[0])
    return {"page_count_before": before, "page_count_after": after}


def vacuum_handoff_db(db_path) -> dict[str, int]:
    """Open a writer connection to *db_path*, VACUUM it, and close.

    Must not be called from connection-open. See
    :func:`vacuum_handoff_connection` for the auto_vacuum=NONE rationale.
    """
    conn = _connect_handoff_sqlite(db_path)
    try:
        return vacuum_handoff_connection(conn)
    finally:
        conn.close()


# Dropped embed kinds purged at open without a HANDOFF_SCHEMA_VERSION bump
# (implementation note S2 — next version is claimed by implementation note).
_PURGED_CONCEPT_ENTITY_KINDS: tuple[str, ...] = ("handoff_state.task_plan_path",)


def _transfer_interned_embedding_payload(conn: sqlite3.Connection, entity_kind: str, entity_id: str) -> bool:
    """If this row owns an interned payload, move it to a remaining sharer.

    Duplicate ``(text_hash, model_id)`` rows store the BLOB once; sharers keep
    an empty placeholder. Deleting the owner without transferring leaves
    interned rows unresolvable. Returns True when a payload was moved.
    Numpy-free so connection-open purge can call it without the embeddings extra.
    """
    row = conn.execute(
        """
        SELECT text_hash, model_id, vector, dim
        FROM concept_embeddings
        WHERE entity_kind = ? AND entity_id = ?
        """,
        (entity_kind, entity_id),
    ).fetchone()
    if row is None:
        return False
    blob = bytes(row[2] or b"")
    if not blob:
        return False
    other = conn.execute(
        """
        SELECT entity_kind, entity_id
        FROM concept_embeddings
        WHERE text_hash = ? AND model_id = ? AND dim = ?
          AND NOT (entity_kind = ? AND entity_id = ?)
          AND LENGTH(vector) = 0
        LIMIT 1
        """,
        (str(row[0]), str(row[1]), row[3], entity_kind, entity_id),
    ).fetchone()
    if other is None:
        return False
    conn.execute(
        """
        UPDATE concept_embeddings
        SET vector = ?
        WHERE entity_kind = ? AND entity_id = ?
        """,
        (blob, str(other[0]), str(other[1])),
    )
    return True


def _purge_dropped_concept_embeddings(conn: sqlite3.Connection) -> None:
    """Idempotent cleanup of retired ``concept_embeddings`` kinds (no schema bump).

    Runs on every prepared open after schema is ready. Guarded by a read-only
    existence probe so a steady-state open (nothing left to purge) issues NO
    write: the unconditional per-open ``DELETE`` turned every reader into a
    writer and caused ``database is locked`` contention under nested handoff
    connections (regressed ``test_row25`` after 0140 S2; [RES-07]). Must not
    participate in ``HANDOFF_SCHEMA_VERSION`` migration machinery — implementation note
    owns the next version.

    Before DELETE, owned interned payloads are transferred to a remaining
    sharer so ranking can still resolve empty placeholders.
    """
    if not _sqlite_objects_exist(conn, "table", frozenset({"concept_embeddings"})):
        return
    placeholders = ", ".join("?" for _ in _PURGED_CONCEPT_ENTITY_KINDS)
    present = conn.execute(
        f"SELECT 1 FROM concept_embeddings WHERE entity_kind IN ({placeholders}) LIMIT 1",
        _PURGED_CONCEPT_ENTITY_KINDS,
    ).fetchone()
    if present is None:
        return
    for kind in _PURGED_CONCEPT_ENTITY_KINDS:
        owners = conn.execute(
            """
            SELECT entity_kind, entity_id
            FROM concept_embeddings
            WHERE entity_kind = ? AND LENGTH(vector) > 0
            """,
            (kind,),
        ).fetchall()
        for entity_kind, entity_id in owners:
            _transfer_interned_embedding_payload(conn, str(entity_kind), str(entity_id))
        conn.execute(
            "DELETE FROM concept_embeddings WHERE entity_kind = ?",
            (kind,),
        )
    # Own short transaction: commit (or leave no open write) before the
    # prepared connection is yielded. An uncommitted DELETE leaves RESERVED
    # held across every deferred open, so resolve-first write paths trip the
    # external-resolution guard and roll the purge back (sticky) — DURREV-LOCK-1
    # / [CON-18]. Steady-state opens (no purge work) never reach here.
    conn.commit()


_LANE_STATUS_TRIGGER_PREFIX = "worktree_lanes_status_transition_"
_LANE_STATUS_TRIGGER_DIGEST = LANE_STATUS_EDGE_DIGEST
_LANE_STATUS_TRIGGER_NAME = _LANE_STATUS_TRIGGER_PREFIX + _LANE_STATUS_TRIGGER_DIGEST
_LANE_STATUS_EDGE_VALUES = ",\n            ".join(
    "('" + source.replace("'", "''") + "', '" + target.replace("'", "''") + "')"
    for source, target in sorted(LANE_STATUS_EDGES)
)
_LANE_STATUS_TRIGGER_SQL = f"""CREATE TRIGGER {_LANE_STATUS_TRIGGER_NAME}
BEFORE UPDATE OF status ON worktree_lanes
WHEN NEW.status COLLATE BINARY IS NOT OLD.status
    AND NOT EXISTS (
        SELECT 1 FROM (VALUES
            {_LANE_STATUS_EDGE_VALUES}
        ) AS edges
        WHERE edges.column1 = OLD.status COLLATE BINARY
          AND edges.column2 = NEW.status COLLATE BINARY
    )
BEGIN
    SELECT RAISE(ABORT, 'illegal_transition');
END"""


def _ensure_lane_status_transition_trigger(conn: sqlite3.Connection) -> None:
    """Replace a stale guard in the caller's transaction or in a warm-open repair."""
    lookup = "SELECT name, sql FROM sqlite_master WHERE type='trigger' AND tbl_name='worktree_lanes' AND name GLOB ?"
    params = (_LANE_STATUS_TRIGGER_PREFIX + "*",)
    if dict(conn.execute(lookup, params)) == {_LANE_STATUS_TRIGGER_NAME: _LANE_STATUS_TRIGGER_SQL}:
        return

    def replace() -> None:
        installed = dict(conn.execute(lookup, params))
        for name, sql in installed.items():
            if name != _LANE_STATUS_TRIGGER_NAME or sql != _LANE_STATUS_TRIGGER_SQL:
                quoted_name = name.replace('"', '""')
                conn.execute(f'DROP TRIGGER "{quoted_name}"')
        if installed.get(_LANE_STATUS_TRIGGER_NAME) != _LANE_STATUS_TRIGGER_SQL:
            conn.execute(_LANE_STATUS_TRIGGER_SQL)

    if conn.in_transaction:
        replace()
    else:
        conn.execute("BEGIN IMMEDIATE")
        with conn:
            replace()


def _ensure_released_row_terminal_trigger(conn: sqlite3.Connection) -> None:
    conn.execute("""
        CREATE TRIGGER IF NOT EXISTS worktree_lanes_released_terminal
        BEFORE UPDATE OF status ON worktree_lanes
        WHEN OLD.status = 'closed' AND OLD.notes LIKE 'released_no_work:%'
             AND NEW.status <> 'closed'
        BEGIN
            SELECT RAISE(ABORT, 'released_no_work_row_is_terminal');
        END
    """)

    conn.execute("""
        CREATE TRIGGER IF NOT EXISTS worktree_lanes_released_notes_terminal
        BEFORE UPDATE OF notes ON worktree_lanes
        WHEN OLD.status = 'closed' AND OLD.notes LIKE 'released_no_work:%'
             AND (NEW.notes IS NULL OR NEW.notes NOT LIKE 'released_no_work:%')
        BEGIN
            SELECT RAISE(ABORT, 'released_no_work_row_is_terminal');
        END
    """)


class DispatchAttemptReason(StrEnum):
    REAL_DEFECT = "real_defect"
    FIXTURE_DEFECT = "fixture_defect"
    SCOPE_WIDENING = "scope_widening"
    PROVIDER_REFUSAL = "provider_refusal"
    INFRA_OOM = "infra_oom"
    INFRA_ADMISSION = "infra_admission"
    COLLATERAL_HOLD = "collateral_hold"


def _ensure_blocking_review_schema(conn: sqlite3.Connection) -> None:
    """Install review identities and the release attempt ledger additively."""
    # SQLite omits generated columns from table_info. Probe table_xinfo before
    # using the concurrent-safe additive migration helper.
    for table, name, definition in (
        (
            "review_runs",
            "subject_key",
            """TEXT GENERATED ALWAYS AS (
                CASE
                    WHEN task_ref IS NULL OR (subject_kind = 'branch' AND NULLIF(branch, '') IS NULL) THEN NULL
                    ELSE json_array(task_ref, subject_kind, CASE subject_kind
                        WHEN 'branch' THEN branch ELSE subject_path END)
                END
            ) VIRTUAL""",
        ),
        # The canonical finding ID survives line moves and updates to reviewer
        # wording. Gate settlement compares identities within one subject.
        (
            "review_findings",
            "fingerprint",
            "TEXT GENERATED ALWAYS AS (json_array(task_ref, branch, file_path, finding_id)) VIRTUAL",
        ),
        (
            "review_findings_archive",
            "fingerprint",
            "TEXT GENERATED ALWAYS AS (json_array(task_ref, branch, file_path, finding_id)) VIRTUAL",
        ),
    ):
        if not any(row["name"] == name for row in conn.execute(f"PRAGMA table_xinfo({table})")):
            _add_column_if_missing(conn, table, name, definition)

    # A judgment survives a refused or interrupted review_runs projection.
    # Deliberately no FK to review_runs: a missing projection is observable.
    conn.execute("""
        CREATE TABLE IF NOT EXISTS branch_review_judgments (
            run_id TEXT NOT NULL,
            task_ref TEXT NOT NULL,
            branch TEXT NOT NULL,
            commit_sha TEXT NOT NULL,
            dispatch_id TEXT,
            verdict TEXT CHECK (verdict IN ('pass','pass_with_findings','fail')),
            blocking_ids TEXT,
            cycle_n INTEGER,
            parent_run_id TEXT,
            judge_pin_json TEXT NOT NULL,
            projection_status TEXT NOT NULL DEFAULT 'pending',
            projection_error TEXT,
            sources_json TEXT NOT NULL,
            PRIMARY KEY (run_id, task_ref, branch, commit_sha)
        )
    """)
    conn.execute("""CREATE INDEX IF NOT EXISTS idx_branch_review_judgments_tip
                    ON branch_review_judgments(task_ref, branch, commit_sha)""")
    conn.execute("""CREATE INDEX IF NOT EXISTS idx_branch_review_judgments_dispatch
                    ON branch_review_judgments(dispatch_id) WHERE dispatch_id IS NOT NULL""")
    # The general review writer numbers planning rounds by counting rows. A
    # branch projection can attest only to the round observed by its producer.
    conn.execute("""
        CREATE TRIGGER IF NOT EXISTS branch_review_project_observed_round
        AFTER INSERT ON review_runs
        WHEN EXISTS (SELECT 1 FROM branch_review_judgments WHERE run_id = NEW.review_run_id
                     AND task_ref = NEW.task_ref AND branch = NEW.branch AND commit_sha = NEW.commit_sha)
        BEGIN
            UPDATE review_runs SET (cycle_n, model) = (
                SELECT cycle_n, json_extract(judge_pin_json, '$.model') FROM branch_review_judgments
                WHERE run_id = NEW.review_run_id AND task_ref = NEW.task_ref
                  AND branch = NEW.branch AND commit_sha = NEW.commit_sha
            ) WHERE id = NEW.id;
        END
    """)

    conn.execute("""
        CREATE TABLE IF NOT EXISTS review_snapshot_history (
            task_ref TEXT PRIMARY KEY,
            state TEXT NOT NULL CHECK (state IN ('available', 'unavailable')),
            legacy_sections_json TEXT NOT NULL
        )
    """)

    if not _sqlite_objects_exist(conn, "table", frozenset({"dispatch_attempts"})):
        reasons = tuple(reason.value for reason in DispatchAttemptReason)
        conn.execute(f"""
            CREATE TABLE IF NOT EXISTS dispatch_attempts (
                subject_key TEXT NOT NULL CHECK (length(trim(subject_key)) > 0),
                ordinal INTEGER NOT NULL CHECK (typeof(ordinal) = 'integer' AND ordinal >= 1),
                lane_id TEXT NOT NULL CHECK (length(trim(lane_id)) > 0),
                reason TEXT NOT NULL CHECK (reason IN {reasons}),
                evidence_ref TEXT NOT NULL CHECK (length(trim(evidence_ref)) > 0),
                PRIMARY KEY (subject_key, ordinal, lane_id)
            )
        """)


def review_history_unavailable(conn: sqlite3.Connection, task_ref: str) -> bool:
    if not conn.execute("SELECT 1 FROM sqlite_schema WHERE type='table' AND name='review_snapshot_history'").fetchone():
        return True
    return (
        conn.execute(
            "SELECT 1 FROM review_snapshot_history WHERE task_ref = ? AND state = 'unavailable'", (task_ref,)
        ).fetchone()
        is not None
    )


def _prepare_handoff_connection(conn: sqlite3.Connection) -> sqlite3.Connection:
    """Bootstrap schema, enforce version match, ensure FTS. Mutates ``conn``."""
    if _handoff_schema_bootstrapped is False or not _handoff_schema_bootstrapped(conn):
        _bootstrap_handoff_schema(conn)
        if not _sqlite_objects_exist(conn, "table", _HANDOFF_REQUIRED_TABLES) or not _required_columns_present(conn):
            # Bootstrap fail-open: base schema is absent/unstamped. Skip the
            # FTS ensure — creating FTS tables against missing base tables
            # would commit orphans and confuse the next bootstrap retry.
            # Schema-version floor check is deferred until a successful stamp
            # (degraded opens must still self-heal on the next attempt).
            #
            # A v33 stamp with required tables/columns present is *not*
            # degraded: that is the pending-index state after a locked
            # CREATE INDEX. Fall through to the post-COMMIT ensure below.
            _log.warning(
                "handoff schema bootstrap incomplete (lock contention or structure shortfall) -- "
                "returning degraded connection; FTS ensure skipped, next open retries"
            )
            if _sqlite_table_exists(conn, "worktree_lanes"):
                _ensure_lane_status_transition_trigger(conn)
            return conn
    _assert_schema_version_compatible(conn)
    _ensure_lane_status_transition_trigger(conn)
    _ensure_blocking_review_schema(conn)
    _ensure_released_row_terminal_trigger(conn)
    # Indexes are not in _HANDOFF_REQUIRED_*; a stamped-current DB missing
    # idx_review_findings_finding_id would otherwise skip bootstrap forever.
    # This ensure is outside BEGIN IMMEDIATE (bootstrap already committed)
    # and isolation_level has already been restored — CREATE INDEX is not
    # autocommit here. SQLITE_BUSY is in-band (another opener's btree
    # build). Fail-open like _ensure_handoff_fts: leave the connection
    # usable and retry CREATE INDEX IF NOT EXISTS on the next open. Wrap
    # the presence probe too so a locked PRAGMA index_list cannot escape
    # connection setup. Do not let _open_db_connection's single lock-path
    # retry turn this DDL into a hard open failure.
    try:
        _ensure_review_findings_finding_id_index(conn)
        if (
            handoff_schema_version(conn) < HANDOFF_SCHEMA_VERSION
            and _review_findings_finding_id_index_present(conn)
            and _taxonomy_schema_present(conn)
        ):
            _stamp_handoff_schema_version(conn, HANDOFF_SCHEMA_VERSION)
    except sqlite3.OperationalError as exc:
        if is_lock_contention_error(exc):
            _log.warning(
                "DB locked creating idx_review_findings_finding_id during prepare; "
                "CREATE INDEX IF NOT EXISTS will retry on next open"
            )
        else:
            raise
    # As with the finding-id btree above, the readiness predicate deliberately
    # excludes indexes. Repair this load-bearing unique index on every open so
    # a current-stamped database cannot leave report writers unusable.
    try:
        _ensure_worker_reports_delivery_id_index(conn)
    except sqlite3.OperationalError as exc:
        if is_lock_contention_error(exc):
            _log.warning(
                "DB locked creating idx_worker_reports_delivery_id_unique during prepare; "
                "CREATE UNIQUE INDEX IF NOT EXISTS will retry on next open"
            )
        else:
            raise
    # Opt 1C: warm databases stamped current never re-enter bootstrap, so the
    # additive active-set indexes and lane archive are installed here.
    _ensure_worktree_lanes_active_set_schema(conn)
    if conn.in_transaction:
        conn.commit()
    # Sole post-COMMIT installer for fresh, version-behind and stamped DBs; one
    # attempt per open, lock wait bounded by HANDOFF_CONCEPT_EMBEDDINGS_INDEX_BUSY_TIMEOUT_MS
    # (supersedes design 1d).
    _ensure_concept_embeddings_hash_model_index(conn)
    _ensure_handoff_fts(conn)
    if HANDOFF_SCHEMA_VERSION >= _EMBED_DIRTY_SCHEMA_VERSION and _sqlite_table_exists(conn, "embed_source_lexical"):
        _ensure_embed_source_fts(conn)
    # implementation note S2: drop unresolvable path embeddings without a version bump.
    # Purge commits its own short transaction when it has work; FTS backfill
    # (and any future prep step) may still leave an uncommitted write.
    _purge_dropped_concept_embeddings(conn)
    # Invariant: a prepared deferred open must not yield holding RESERVED
    # ([CON-18] / REV-HARM-01). Any preparation step that wrote without
    # committing (e.g. _backfill_handoff_fts INSERT into an empty FTS twin)
    # is released here generically — special-casing one step reopens on the
    # next prep write. Degraded-bootstrap returns above before FTS/purge.
    if conn.in_transaction:
        conn.commit()
    return conn


# Migrate on the first retention write, in the same transaction as removal.
# A displaced registration need not belong to an archived task.
def _retained_registration_store(conn: sqlite3.Connection, *, create: bool = False) -> bool:
    version = conn.execute(
        "SELECT value FROM schema_meta WHERE key = 'retained_registration_snapshots_version'"
    ).fetchone()
    if version is not None:
        if version[0] != 1:
            raise ValueError("unknown retained lane registration schema")
        # Readers/writers query the table next. A missing table after the
        # migration is loss of evidence and must raise, even on a writer.
        return True
    if conn.execute("SELECT 1 FROM sqlite_schema WHERE name = 'retained_registration_snapshots'").fetchone():
        raise ValueError("unversioned retained lane registration schema")
    if create:
        if not conn.in_transaction:
            raise ValueError("retaining a registration requires the removal transaction")
        conn.execute("""CREATE TABLE retained_registration_snapshots (
            task_ref TEXT NOT NULL, snapshot_json TEXT NOT NULL
        )""")
        conn.execute("INSERT INTO schema_meta(key, value) VALUES ('retained_registration_snapshots_version', 1)")
    return create


def _open_bounded_roster_read_connection(
    db_path: str | os.PathLike[str], *, busy_timeout_ms: int
) -> sqlite3.Connection:
    """Open an existing handoff DB for a bounded, non-bootstrapping roster read.

    This low-level opener backs the public read-only deadline API: it must
    neither create/bootstrap a missing database nor inherit their 30-second
    write-path busy timeout.
    """
    path = Path(os.path.abspath(db_path))
    if not path.exists():
        raise sqlite3.OperationalError(f"handoff database does not exist: {path}")
    uri = f"{path.as_uri()}?mode=ro"
    conn = sqlite3.connect(uri, uri=True, timeout=busy_timeout_ms / 1000)
    try:
        conn.row_factory = sqlite3.Row
        conn.execute(f"PRAGMA busy_timeout={busy_timeout_ms}")
    except BaseException:
        conn.close()
        raise
    return conn


_ROSTER_RESOLVER_WORKER_GUARD = threading.Lock()
_ROSTER_RESOLVER_WORKER: threading.Thread | None = None
T = TypeVar("T")


def bounded_handoff_read(
    db_path: str | os.PathLike[str],
    reader: Callable[[sqlite3.Connection], T],
    *,
    deadline: float,
) -> T:
    """Run an explicit-path read under an absolute monotonic wall-clock bound.

    The callback runs with copied context on a daemon worker and must return
    detached data, never a connection/cursor. The worker owns open and close;
    no bootstrap, writes, or journal changes occur. Timeout (including occupied
    admission) raises TimeoutError; callback/open errors propagate. Late results
    are discarded. This shares the single resolver slot, so a stuck opener,
    reader or close cannot accumulate workers. Interrupt is only best effort.
    The caller's watchdog enforces the deadline even when the raw factory's
    setup-time lock patience or periodic progress handler would allow late work.
    """
    global _ROSTER_RESOLVER_WORKER
    _handoff_deadline_timeout_ms(deadline)
    state: dict[str, object] = {}
    state_guard = threading.Lock()

    def run() -> None:
        global _ROSTER_RESOLVER_WORKER
        conn = None
        try:
            conn = connect_handoff_db(db_path, read_only=True, deadline=deadline)
            with state_guard:
                state["connection"] = conn
            _handoff_deadline_timeout_ms(deadline)
            value = reader(conn)
            with state_guard:
                state["value"] = value
        except BaseException as exc:
            with state_guard:
                state["error"] = exc
        finally:
            try:
                if conn is not None:
                    conn.close()
            except BaseException as exc:
                with state_guard:
                    state["error"] = exc
            finally:
                with _ROSTER_RESOLVER_WORKER_GUARD:
                    if _ROSTER_RESOLVER_WORKER is threading.current_thread():
                        _ROSTER_RESOLVER_WORKER = None

    context = contextvars.copy_context()
    with _ROSTER_RESOLVER_WORKER_GUARD:
        if _ROSTER_RESOLVER_WORKER is not None and _ROSTER_RESOLVER_WORKER.is_alive():
            raise TimeoutError("handoff read worker occupied")
        _handoff_deadline_timeout_ms(deadline)
        worker = threading.Thread(target=context.run, args=(run,), name="workbay-roster-resolver", daemon=True)
        _ROSTER_RESOLVER_WORKER = worker
        worker.start()
    worker.join(max(0.0, deadline - time.monotonic()))
    if worker.is_alive() or time.monotonic() >= deadline:
        with state_guard:
            conn = state.get("connection")
        try:
            if conn is not None:
                cast(sqlite3.Connection, conn).interrupt()
        except Exception:  # noqa: BLE001 — cancellation is best effort
            pass
        raise TimeoutError("handoff read deadline exceeded")
    with state_guard:
        if "error" in state:
            raise cast(BaseException, state["error"])
        return cast(T, state["value"])


def bounded_resolve_active_task_ref(
    db_path: str | os.PathLike[str], *, deadline_s: float = 2.0
) -> tuple[str | None, bool, int, int | None, int | None, tuple[str, ...] | None, str | None]:
    """Resolve the active task on a daemon worker, taking the boot floor on delay.

    Returns ``(task_ref, floor_taken, elapsed_ms, open_ms, query_ms,
    tiebreak_candidates, exception_class)``. A
    missing/locked database, an unresolved task, or expiry of ``deadline_s``
    yields ``task_ref=None`` and ``floor_taken=True``.
    """
    global _ROSTER_RESOLVER_WORKER

    started = time.monotonic()
    budget_s = max(0.0, float(deadline_s))
    deadline = started + budget_s
    if budget_s == 0:
        return (None, True, 0, None, None, None, None)

    state: dict[str, object] = {}
    state_guard = threading.Lock()

    def _resolve() -> None:
        global _ROSTER_RESOLVER_WORKER

        conn: sqlite3.Connection | None = None
        try:
            open_started = time.monotonic()
            if open_started >= deadline:
                with state_guard:
                    state["floor_taken"] = True
                return
            remaining_ms = int((deadline - open_started) * 1000)
            conn = _open_bounded_roster_read_connection(db_path, busy_timeout_ms=remaining_ms)
            with state_guard:
                state["connection"] = conn
                state["open_ms"] = int((time.monotonic() - open_started) * 1000)
            query_started = time.monotonic()
            if query_started >= deadline:
                with state_guard:
                    state["floor_taken"] = True
                return
            # Opening and resolving share one wall-clock budget.  The connect
            # timeout only bounds lock waits during open; do not give the
            # query a fresh copy of that original allowance after open has
            # already consumed part (or all) of it.
            query_remaining_ms = int((deadline - query_started) * 1000)
            conn.execute(f"PRAGMA busy_timeout={query_remaining_ms}")
            from .shared_primitives import resolve_active_task_ref_for_hook  # noqa: PLC0415

            if time.monotonic() >= deadline:
                with state_guard:
                    state["floor_taken"] = True
                return
            resolution = resolve_active_task_ref_for_hook(conn, strict=False)
            completed = time.monotonic()
            with state_guard:
                state["query_ms"] = int((completed - query_started) * 1000)
                if completed >= deadline:
                    state["floor_taken"] = True
                else:
                    state["task_ref"] = resolution.task_ref
                    state["tiebreak_candidates"] = resolution.tiebreak_candidates
        except (ValueError, sqlite3.Error) as exc:
            with state_guard:
                state["floor_taken"] = True
                state["exception_class"] = type(exc).__name__
        finally:
            try:
                if conn is not None:
                    conn.close()
            finally:
                with _ROSTER_RESOLVER_WORKER_GUARD:
                    if _ROSTER_RESOLVER_WORKER is threading.current_thread():
                        _ROSTER_RESOLVER_WORKER = None

    resolver_context = contextvars.copy_context()
    with _ROSTER_RESOLVER_WORKER_GUARD:
        active_worker = _ROSTER_RESOLVER_WORKER
        if active_worker is not None and active_worker.is_alive():
            return (None, True, int((time.monotonic() - started) * 1000), None, None, None, None)
        worker = threading.Thread(
            target=resolver_context.run,
            args=(_resolve,),
            name="workbay-roster-resolver",
            daemon=True,
        )
        _ROSTER_RESOLVER_WORKER = worker
        worker.start()
    worker.join(max(0.0, deadline - time.monotonic()))
    if worker.is_alive():
        # Request cancellation of an in-flight read when supported. A worker
        # that remains wedged retains the single process-wide resolver slot,
        # so later boots take the floor without accumulating more readers.
        with state_guard:
            conn = state.get("connection")
            open_ms = state.get("open_ms")
        interrupt = getattr(conn, "interrupt", None)
        if callable(interrupt):
            try:
                interrupt()
            except Exception:  # noqa: BLE001 — cancellation is best effort
                pass
        return (
            None,
            True,
            int((time.monotonic() - started) * 1000),
            open_ms if isinstance(open_ms, int) else None,
            None,
            None,
            None,
        )

    with state_guard:
        accepted_at = time.monotonic()
        task_ref = state.get("task_ref")
        floor_taken = bool(state.get("floor_taken")) or not isinstance(task_ref, str)
        open_ms = state.get("open_ms")
        query_ms = state.get("query_ms")
        tiebreak_candidates = state.get("tiebreak_candidates")
        exception_class = state.get("exception_class")
    elapsed_ms = int((accepted_at - started) * 1000)
    if accepted_at >= deadline:
        return (
            None,
            True,
            elapsed_ms,
            open_ms if isinstance(open_ms, int) else None,
            query_ms if isinstance(query_ms, int) else None,
            None,
            None,
        )

    return (
        task_ref if isinstance(task_ref, str) else None,
        floor_taken,
        elapsed_ms,
        open_ms if isinstance(open_ms, int) else None,
        query_ms if isinstance(query_ms, int) else None,
        tiebreak_candidates if isinstance(tiebreak_candidates, tuple) else None,
        exception_class if isinstance(exception_class, str) else None,
    )


@contextmanager
def _get_db_connection(
    *, begin_immediate: bool = False, deadline: float | None = None, existing_only: bool = False
) -> Iterator[sqlite3.Connection]:
    # sqlite3.Connection as a context manager only commits/rolls back — it
    # does NOT close the file handle. Wrapping the connection in this
    # contextmanager guarantees close-on-exit so callers using
    # `with _get_db_connection() as conn:` do not leak file descriptors.
    # Auto-commit/rollback is preserved to match the prior raw-connection
    # context-manager semantics.
    #
    # begin_immediate=False (default): Python's implicit DEFERRED transaction
    # — readers stay concurrent under WAL ([ARCH-02] single writer only when
    # a caller mutates).
    #
    # begin_immediate=True: take the write lock at entry via BEGIN IMMEDIATE
    # so a later read-then-write upgrade cannot fail with unretryable
    # SQLITE_BUSY_SNAPSHOT ([RES-01] — acquire correctly rather than retry
    # a non-idempotent upgrade). Contention is resolved by busy_timeout
    # at acquisition ([RES-02]). Opt-in only: unconditional IMMEDIATE would
    # serialize every reader against writers and worsen lock storms.
    #
    # Factory-mediated write-holder registration (internal): every path
    # through this sanctioned factory appears in the sidecar writers registry
    # for the connection lifetime, so DbBusyError can name the holder and the
    # reaper can act ([OBS-01], [OBS-08], [RES-02]). Registration runs *before*
    # BEGIN IMMEDIATE so any residual sidecar work stays outside the SQLite
    # RESERVED window ([CON-18]). Modern register/refresh/unregister write only
    # that writer's shard under ``.writers.d/`` with the in-process
    # ``_registry_lock`` — they do **not** take a cross-process
    # ``_registry_file_lock`` / ``fcntl.LOCK_EX`` on the steady-state path
    # (TAIL-R1-01; flock remains only for legacy single-file RMW + reaper
    # compaction). Holding any blocking cross-process flock inside RESERVED
    # would still violate [CON-18], which is why registration precedes BEGIN.
    from .db_writer_liveness import db_writer_heartbeat

    config = get_runtime_config()
    db_path = config.db_path
    if existing_only:
        # Exact authority callers have already selected an existing database.
        # Opening it cannot create a replacement or run bootstrap migrations.
        conn = connect_handoff_db(db_path, deadline=deadline, existing_only=True)
    else:
        conn = _open_db_connection() if deadline is None else _open_db_connection(deadline=deadline)
    if isinstance(conn, _TrackedConnection):
        conn._arm_state_owner_gate(config.state_dir)
    label = "handoff_db_connection begin_immediate=1" if begin_immediate else "handoff_db_connection"
    try:
        if existing_only:
            _assert_schema_version_compatible(conn)
        # Fail-open: a broken sidecar must not deny the write path; the
        # connection still works, only holder attribution is lost ([RES-06]).
        try:
            heartbeat_cm = db_writer_heartbeat(db_path, label=label)
            heartbeat_cm.__enter__()
            registered = True
        except Exception:  # noqa: BLE001 — registry must never block open
            _log.exception("db writer registration failed during connect (continuing unregistered)")
            heartbeat_cm = None
            registered = False
        try:
            if begin_immediate:
                # isolation_level=None disables implicit BEGIN so we own the
                # transaction boundaries (BEGIN IMMEDIATE / COMMIT / ROLLBACK).
                # Must run *after* registration so flock is never under RESERVED.
                conn.isolation_level = None
                conn.execute("BEGIN IMMEDIATE")
            try:
                yield conn
                conn.commit()
            except Exception:
                conn.rollback()
                raise
        finally:
            if registered and heartbeat_cm is not None:
                try:
                    heartbeat_cm.__exit__(None, None, None)
                except Exception:  # noqa: BLE001
                    _log.exception("db writer unregister failed during connect cleanup")
    finally:
        conn.close()


def init_handoff_db(db_path: Path | str) -> Path:
    """Create or migrate a handoff SQLite database at ``db_path``.

    Idempotent: opens ``db_path`` with the standard handoff connection setup,
    bootstraps schema and additive migrations (including
    ``agent_errors.harvested_at``), and closes the connection cleanly.
    """
    resolved = Path(db_path)
    resolved.parent.mkdir(parents=True, exist_ok=True)
    conn = _connect_handoff_sqlite(resolved)
    try:
        _prepare_handoff_connection(conn)
        # An explicit init also drains rows left by older writers after the table
        # was installed, without scanning turn_metrics on routine warm opens.
        if (
            _sqlite_table_exists(conn, "lane_prep_metrics")
            and conn.execute("SELECT 1 FROM turn_metrics WHERE phase = 'lane_prep' LIMIT 1").fetchone()
        ):
            with conn:
                conn.execute("BEGIN IMMEDIATE")
                _migrate_lane_prep_metrics(conn)
    finally:
        conn.close()
    return resolved
