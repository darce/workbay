"""Compaction helpers.

internal's compaction surfaces (Stop hook, advisory, ``session_compactions``
rows) run alongside the host harness's built-in context compaction — they
are not a replacement for it. The two mechanisms solve different problems
(in-conversation context pressure vs. durable cross-session retained
context). See
``packages/mcp-workbay-handoff/docs/explainers/compaction-vs-default-harness-compaction.md``
for the operator-facing comparison and the explicit note on what the
``test_compression_ratio.py`` benchmark actually measures.
"""

from __future__ import annotations

import hashlib
import json
import logging
import os
import re
import sqlite3
from collections import OrderedDict
from collections.abc import Iterable, Mapping, Sequence
from contextvars import ContextVar, copy_context
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from json import JSONDecodeError
from pathlib import Path
from queue import Empty, Queue
from threading import BoundedSemaphore, Lock, Thread
from typing import BinaryIO, Literal, NotRequired, TypedDict, cast
from weakref import ReferenceType, finalize, ref

from pydantic import BaseModel, Field, ValidationError, field_validator
from workbay_protocol import StructuredSummary, TurnRange
from workbay_protocol.context_reducer import (
    ElisionPolicy,
    elide_tool_output,
    reduce_log_deterministic,
    rehydrate_tool_output,
    verify_log_summary,
)

from .compaction_contract import (
    CompactionContract,
    CompactionContractHarness,
    EffectiveThresholds,
    TranscriptDiscoveryRule,
    _resolve_contract_path,
    build_contract_source_report,
    detect_active_harness,
    load_compaction_contract,
    normalize_compaction_harness,
    resolve_effective_thresholds,
    resolve_min_new_tokens_gate_with_fallback,
)
from .concept_embed_hook import embed_compaction_anchor_on_write, embed_concept_on_write
from .context_compaction_gate import CompactionGateDecision, CompactionGateInput, evaluate_compaction_gate
from .review_findings import list_review_findings
from .shared_primitives import _resolve_task_ref
from .shared_schema import _get_db_connection, _read_compaction_anchor_identity
from .touched_files import get_touched_files
from .verified_tests import get_verified_tests

_log = logging.getLogger("workbay_handoff_mcp")

CompactionHarness = Literal["claude-code", "codex", "grok", "vscode", "agy-cli", "manual"]
CompactionHarnessInput = Literal[
    "claude-code",
    "codex",
    "grok",
    "vscode",
    "agy-cli",
    "manual",
    "cursor",
    "agy",
    "agy-app",
    "agy-ide",
]
COMPACTION_HARNESS_CHOICES: tuple[str, ...] = ("claude-code", "codex", "grok", "vscode", "agy-cli", "manual")
COMPACTION_HARNESS_INPUT_CHOICES: tuple[str, ...] = (
    "claude-code",
    "codex",
    "grok",
    "vscode",
    "agy-cli",
    "manual",
    "cursor",
    "agy",
    "agy-app",
    "agy-ide",
)
PROSE_RESIDUAL_SOFT_LIMIT_CHARS = 4096
PROSE_RESIDUAL_HARD_LIMIT_CHARS = 16384
DEFAULT_MAX_TRANSCRIPT_BYTES = 52_428_800
DEFAULT_MAX_EXTRACT_CHARS = 400_000
_MAX_TRANSCRIPT_BYTES_ENV = "WORKBAY_HANDOFF_COMPACTION_MAX_TRANSCRIPT_BYTES"
_DEFAULT_EXPECTED_REMAINING_TURNS = 1
TRANSCRIPT_CLIP_MARKER_PREFIX = "[transcript clipped:"
TURN_NUMBER_RE = re.compile(r"\bturn\s+(\d+)\b", re.IGNORECASE)
_JSONL_DROP_RECORD_TYPES = frozenset(
    {
        "attachment",
        "file-history-snapshot",
        "last-prompt",
        "mode",
        "permission-mode",
        "progress",
        "queue-operation",
        "system",
    }
)
_AGY_JSONL_TURN_RECORD_TYPES = frozenset({"USER_INPUT", "PLANNER_RESPONSE"})
_JSONL_TURN_RECORD_TYPES = frozenset({"user", "assistant"}) | _AGY_JSONL_TURN_RECORD_TYPES

DEFAULT_MIN_NEW_TURNS = 0
# Emergency fallback for the Stop-hook token gate, used ONLY when the canonical
# compaction contract (harness-protocol.yaml `compaction.threshold_tokens`) cannot
# be loaded (missing/unreadable workspace). The contract is the single source of
# truth for the tunable gate default; this constant is intentionally decoupled and
# need NOT track the contract value — do not re-add an equality assertion against
# it. Resolution order: env > overlay > contract > this constant.
DEFAULT_MIN_NEW_TOKENS = 75_000

_COMPACTION_ENV_FIELDS: tuple[tuple[str, str], ...] = (
    (
        "disabled",
        "WORKBAY_HANDOFF_COMPACTION_DISABLED",
    ),
    (
        "compaction_notify",
        "WORKBAY_HANDOFF_COMPACTION_NOTIFY",
    ),
    (
        "min_new_tokens",
        "WORKBAY_HANDOFF_COMPACTION_MIN_NEW_TOKENS",
    ),
    (
        "max_transcript_bytes",
        _MAX_TRANSCRIPT_BYTES_ENV,
    ),
    (
        "max_extract_chars",
        "WORKBAY_HANDOFF_COMPACTION_MAX_EXTRACT_CHARS",
    ),
)

_FALSY_FLAG_VALUES: frozenset[str] = frozenset({"", "0", "false", "no", "off"})

_CompactionContractCacheKey = tuple[Path, str]
_compaction_contract_cache: tuple[_CompactionContractCacheKey, CompactionContract] | None = None
_compaction_contract_cache_lock = Lock()


def _read_compaction_contract(
    workspace_root: str | Path,
) -> tuple[_CompactionContractCacheKey, bytes]:
    """Read the resolved contract once and return its content identity."""

    root_path = Path(workspace_root).expanduser().resolve()
    contract_path = _resolve_contract_path(root_path)
    if contract_path is None:
        raise FileNotFoundError(f"No compaction contract found under {root_path}")
    resolved_path = contract_path.resolve()
    content = resolved_path.read_bytes()
    return (resolved_path, hashlib.sha256(content).hexdigest()), content


def _compaction_contract_cache_key(workspace_root: str | Path) -> _CompactionContractCacheKey:
    """Return the content-invalidating identity for the resolved contract."""

    cache_key, _ = _read_compaction_contract(workspace_root)
    return cache_key


def _load_compaction_contract_memoized(
    workspace_root: str | Path,
) -> tuple[CompactionContract, _CompactionContractCacheKey]:
    """Load the contract through a bounded, content-invalidated cache."""

    global _compaction_contract_cache

    cache_key, content = _read_compaction_contract(workspace_root)
    with _compaction_contract_cache_lock:
        cached = _compaction_contract_cache
        if cached is not None and cached[0] == cache_key:
            return cached[1], cache_key
        contract = load_compaction_contract(
            workspace_root,
            contract_path=cache_key[0],
            content=content,
        )
        _compaction_contract_cache = (cache_key, contract)
        return contract, cache_key


def _coerce_truthy_flag(value: str) -> bool:
    """Coerce an env string to a boolean flag (truthy unless a falsy token).

    Polarity-neutral: shared by both the ``disabled`` gate and the
    enable-style ``compaction_notify`` knob, so the name must not imply a
    direction. Caller decides what True means for its field.
    """
    return value.strip().lower() not in _FALSY_FLAG_VALUES


def _env_disables_compaction(env: Mapping[str, str]) -> bool:
    raw = env.get("WORKBAY_HANDOFF_COMPACTION_DISABLED", "")
    return raw != "" and _coerce_truthy_flag(raw)


class CompactionSettings(BaseModel):
    """Typed config surface for the compaction hook and library.

    Reads ``WORKBAY_HANDOFF_COMPACTION_*`` env vars at the boundary;
    Bad values raise ``pydantic.ValidationError`` so typos become loud failures
    rather than silent default fallbacks.
    """

    disabled: bool = False
    compaction_notify: bool = True
    min_new_turns: int = Field(default=DEFAULT_MIN_NEW_TURNS, ge=0)
    min_new_tokens: int = Field(default=DEFAULT_MIN_NEW_TOKENS, ge=0)
    max_transcript_bytes: int = Field(default=DEFAULT_MAX_TRANSCRIPT_BYTES, ge=1)
    max_extract_chars: int = Field(default=DEFAULT_MAX_EXTRACT_CHARS, ge=1)

    @field_validator("min_new_turns", "min_new_tokens", "max_transcript_bytes", "max_extract_chars", mode="before")
    @classmethod
    def _strip_int_strings(cls, value: object) -> object:
        if isinstance(value, str):
            return value.strip()
        return value

    @classmethod
    def from_env(
        cls,
        env: Mapping[str, str] | None = None,
        *,
        workspace_root: str | Path | None = None,
    ) -> "CompactionSettings":
        source = env if env is not None else os.environ
        fields: dict[str, object] = {}
        for field_name, canonical in _COMPACTION_ENV_FIELDS:
            raw = source.get(canonical, "")
            if raw == "":
                continue
            if field_name in {"disabled", "compaction_notify"}:
                fields[field_name] = _coerce_truthy_flag(raw)
            else:
                fields[field_name] = raw

        if "min_new_tokens" not in fields:
            resolved_root: Path | None = None
            if workspace_root is not None:
                resolved_root = Path(workspace_root).expanduser().resolve()
            else:
                try:
                    from .runtime import get_runtime_config  # noqa: PLC0415

                    resolved_root = get_runtime_config().compaction_config_root
                except RuntimeError:
                    resolved_root = None
            gate = resolve_min_new_tokens_gate_with_fallback(
                env=source,
                workspace_root=resolved_root,
                constant_fallback=DEFAULT_MIN_NEW_TOKENS,
            )
            fields["min_new_tokens"] = gate.value

        return cls.model_validate(fields)


DisabledSource = Literal["env", "db"]


class CompactionDisabledRow(BaseModel):
    """Row from ``compaction_settings`` exposed to status callers."""

    scope_kind: Literal["task", "workspace"]
    task_ref: str | None
    enabled: bool
    updated_at: str
    updated_by: str | None


class CompactionStatusReceipt(BaseModel):
    """Return shape for ``compaction(operation='status', task_ref=...)``.

    ``env_override`` is ``True`` when the env var is forcing the disabled
    state regardless of any db row, mirroring internal's ``thresholds_source``
    disclosure pattern.
    """

    disabled: bool
    source: DisabledSource | None
    env_override: bool
    db_row: CompactionDisabledRow | None


class CompactionRecord(BaseModel):
    """Read model for a persisted compaction row."""

    summary: StructuredSummary
    tokens_saved_estimate: int | None = None
    taxonomy_rev_id: int | None = None


class CompactionRecordReceipt(BaseModel):
    """Return shape for ``compaction(operation='record', ...)`` (internal).

    The receipt **inlines** the canonical ``StructuredSummary`` rather than
    duplicating its counts (internal fix). Callers read counts as
    ``len(receipt.summary.decisions)``, ``len(receipt.summary.files_touched)``,
    etc.

    ``tokens_saved_estimate`` reuses the ``chars / 4`` divisor documented at
    ``packages/workbay-system/workbay_system/payload/docs/workbay/contracts/harness-protocol.yaml``
    lines 126-127 (internal fix) on slimmed ``input_chars`` only — ``raw_input_bytes``
    is informational for operator receipts and is not part of the divisor math.
    The estimate is clamped non-negative so a summary that ends up larger than the
    input transcript does not surface a negative number.

    ``db_row_id`` is the ``lastrowid`` captured from the ``INSERT`` cursor on
    the ``session_compactions`` table — useful for cross-referencing the
    receipt against the persisted row in tests and reviews.

    ``raw_input_bytes`` is the on-disk transcript size before JSONL slimming or
    extract-char clipping so ``tokens_saved_estimate`` stays interpretable when
    ``input_chars`` reflects the slimmed extractor input. Stop-hook/CLI receipt
    lines emit it immediately after ``input_chars``.

    ``transcript_truncated`` indicates that the source exceeded the read budget.
    ``transcript_bytes_omitted`` counts bytes skipped at the head when the recorder
    reads directly. The Stop hook logs that count when passing pre-sliced text.
    """

    compaction_id: str
    summary: StructuredSummary
    input_chars: int
    raw_input_bytes: int
    summary_chars: int
    prose_residual_chars: int
    tokens_saved_estimate: int
    db_row_id: int
    transcript_truncated: bool = False
    transcript_bytes_omitted: int = Field(default=0, ge=0)
    taxonomy_rev_id: int | None = None


class CompactionAdvisoryThresholds(BaseModel):
    """Integer-valued threshold pair used for both ``thresholds`` and ``observed``."""

    tokens: int | None = None
    chars: int | None = None


class CompactionAdvisoryThresholdSources(BaseModel):
    """String-valued provenance pair for ``thresholds_source`` (enabled branch only)."""

    tokens: str | None = None
    chars: str | None = None


class CompactionAdvisoryTranscript(BaseModel):
    """Transcript locator pair returned under ``transcript``."""

    path: str | None = None
    source: str | None = None


class CompactionAdvisoryMetrics(BaseModel):
    """[OBS-08] measure-only advisory size/frequency telemetry (T19).

    Thresholds are not tuned from these fields; they exist so operators can
    observe advisory payload cost before changing contract thresholds.
    """

    advisory_bytes: int | None = None
    observed_chars: int | None = None
    observed_tokens: int | None = None
    recommended: bool = False


class CompactionAdvisory(BaseModel):
    """Return shape for ``compute_compaction_advisory`` (internal envelope).

    Callers historically consumed the dict form; ``compute_compaction_advisory``
    serialises with ``.model_dump(mode='json')`` to preserve that contract.
    """

    recommended: bool = False
    recommended_action: str | None = None
    thresholds: CompactionAdvisoryThresholds = Field(default_factory=CompactionAdvisoryThresholds)
    thresholds_source: CompactionAdvisoryThresholdSources | None = None
    observed: CompactionAdvisoryThresholds = Field(default_factory=CompactionAdvisoryThresholds)
    harness: str | None = None
    transcript: CompactionAdvisoryTranscript = Field(default_factory=CompactionAdvisoryTranscript)
    transcript_truncated: bool = False
    contract_source: dict | None = None
    latest_compaction_id: str | None = None
    disabled: bool = False
    disabled_source: DisabledSource | None = None
    warnings: list[str] = Field(default_factory=list)
    # [OBS-08] measure-only; do not drive threshold tuning from this field yet.
    metrics: CompactionAdvisoryMetrics | None = None


class VerifiedTestLogReduction(TypedDict):
    """Reduced log, verification of the returned summary, and any candidate rejection."""

    summary: str
    verified: bool
    source: Literal["candidate", "deterministic_fallback"]
    missing_failed_tests: tuple[str, ...]
    missing_locations: tuple[str, ...]
    exit_code_preserved: bool
    candidate_rejection: NotRequired[dict[str, tuple[str, ...] | bool]]


COMPACTION_RECORD_RECEIPT_OPERATOR_FIELDS: tuple[str, ...] = (
    "tokens_saved_estimate",
    "input_chars",
    "raw_input_bytes",
    "summary_chars",
    "prose_residual_chars",
)


def format_compaction_record_receipt_lines(receipt: CompactionRecordReceipt) -> list[str]:
    """Return the stable operator-facing receipt lines for a recorded compaction."""
    lines = [f"compaction_id={receipt.compaction_id}"]
    for field in COMPACTION_RECORD_RECEIPT_OPERATOR_FIELDS:
        lines.append(f"{field}={getattr(receipt, field)}")
    if receipt.transcript_truncated:
        lines.append("transcript_truncated=true")
    if receipt.transcript_bytes_omitted:
        lines.append(f"transcript_bytes_omitted={receipt.transcript_bytes_omitted}")
    if receipt.taxonomy_rev_id is not None:
        lines.append(f"taxonomy_rev_id={receipt.taxonomy_rev_id}")
    return lines


def format_compaction_notify_message(receipt: CompactionRecordReceipt) -> str:
    """Return the one-line user-visible compaction notification."""
    turn_range = receipt.summary.turn_range
    return (
        f"workbay: compacted {receipt.compaction_id} "
        f"(turns {turn_range.start_turn}-{turn_range.end_turn}), "
        f"~{receipt.tokens_saved_estimate} tokens saved"
    )


def format_compaction_stop_notify_stdout(message: str) -> str:
    """Return the Claude Stop-hook stdout JSON envelope for a notify line."""
    return json.dumps({"systemMessage": message})


def format_reinject_notify_message(
    *,
    task_ref: str,
    compaction_id: str | None,
    start_turn: int | None,
    end_turn: int | None,
    source: str | None = None,
    semantic_status: str | None = None,
    semantic_skip_reason: str | None = None,
    selected_count: int | None = None,
    selected_kinds: Sequence[str] | None = None,
    score_hi: float | None = None,
    score_lo: float | None = None,
    chars_used: int | None = None,
    chars_budget: int | None = None,
    max_chars: int | None = None,
) -> str:
    """Return the one-line user-visible reinject notification."""
    parts: list[str] = []
    if semantic_status or semantic_skip_reason or selected_count is not None:
        if source:
            parts.append(f"source={source}")
        parts.append(f"task={task_ref}")
        if compaction_id is not None and start_turn is not None and end_turn is not None:
            parts.append(f"compaction={compaction_id} turns {start_turn}-{end_turn}")
        if semantic_status:
            parts.append(f"semantic={semantic_status}")
        if semantic_skip_reason:
            parts.append(f"skip={semantic_skip_reason}")
        if selected_count is not None:
            kind_text = ",".join(sorted(set(selected_kinds or [])))
            if kind_text:
                parts.append(f"selected={selected_count} kinds={kind_text}")
            else:
                parts.append(f"selected={selected_count}")
        if score_hi is not None and score_lo is not None:
            parts.append(f"rel~{score_hi:.2f}-{score_lo:.2f}")
        if chars_used is not None and chars_budget is not None:
            parts.append(f"chars={chars_used}/{chars_budget}")
        message = "workbay: reinject " + " ".join(parts)
        if max_chars is not None and len(message) > max_chars:
            trimmed = message[: max(0, max_chars - 3)].rstrip()
            while trimmed and trimmed[-1] not in " )":
                trimmed = trimmed[:-1]
            message = trimmed + "..."
        return message
    if compaction_id is not None and start_turn is not None and end_turn is not None:
        return f"workbay: re-fed compaction {compaction_id} (turns {start_turn}-{end_turn}) for {task_ref}"
    return f"workbay: re-fed handoff context for {task_ref}"


def format_reinject_session_start_stdout(*, block: str, system_message: str) -> str:
    """Return the Claude SessionStart stdout JSON envelope for reinjection."""
    return json.dumps(
        {
            "hookSpecificOutput": {
                "hookEventName": "SessionStart",
                "additionalContext": block,
            },
            "systemMessage": system_message,
        }
    )


def reinject_json_envelope_overhead_chars(*, block: str, system_message: str) -> int:
    """Return JSON wrapper bytes beyond ``block`` for budget reservation."""
    wrapped = format_reinject_session_start_stdout(block=block, system_message=system_message)
    return len(wrapped) - len(block)


def _ensure_compaction_settings_table(conn: sqlite3.Connection) -> None:
    """Create ``compaction_settings`` if it does not exist.

    The HANDOFF_SCHEMA_SQL bootstrap and the warm-start migration both
    create this table, but disable/enable/status callers may be invoked
    before the warm-start migration when running against very old DBs.
    This helper makes the runtime write-path tolerant.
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
    conn.execute(
        "CREATE UNIQUE INDEX IF NOT EXISTS uq_compaction_settings_scope "
        "ON compaction_settings(scope_kind, COALESCE(task_ref, ''))"
    )


def get_compaction_disabled_row(
    conn: sqlite3.Connection,
    *,
    scope_kind: Literal["task", "workspace"],
    task_ref: str | None,
) -> CompactionDisabledRow | None:
    """Return the matching compaction_settings row, or ``None`` if absent."""

    _ensure_compaction_settings_table(conn)
    if scope_kind == "workspace":
        row = conn.execute(
            "SELECT scope_kind, task_ref, enabled, updated_at, updated_by "
            "FROM compaction_settings WHERE scope_kind = 'workspace'"
        ).fetchone()
    else:
        if task_ref is None:
            return None
        row = conn.execute(
            "SELECT scope_kind, task_ref, enabled, updated_at, updated_by "
            "FROM compaction_settings WHERE scope_kind = 'task' AND task_ref = ?",
            (task_ref,),
        ).fetchone()
    if row is None:
        return None
    return CompactionDisabledRow(
        scope_kind=str(row["scope_kind"]),  # type: ignore[arg-type]
        task_ref=row["task_ref"] if row["task_ref"] is not None else None,
        enabled=bool(int(row["enabled"])),
        updated_at=str(row["updated_at"]),
        updated_by=str(row["updated_by"]) if row["updated_by"] is not None else None,
    )


def upsert_compaction_disabled(
    conn: sqlite3.Connection,
    *,
    scope_kind: Literal["task", "workspace"],
    task_ref: str | None,
    enabled: bool,
    actor: str | None = None,
) -> CompactionDisabledRow:
    """Upsert a compaction_settings row keyed by (scope_kind, task_ref).

    Uses ``ON CONFLICT (scope_kind, COALESCE(task_ref,'')) DO UPDATE``
    so the workspace-default row is a singleton and repeated task-scoped
    writes for the same task_ref refresh in place.
    """

    _ensure_compaction_settings_table(conn)
    if scope_kind == "task" and not task_ref:
        raise ValueError("task_ref is required when scope_kind='task'")
    if scope_kind == "workspace":
        task_ref = None
    now_iso = datetime.now(UTC).strftime("%Y-%m-%d %H:%M:%S")
    conn.execute(
        """
        INSERT INTO compaction_settings (scope_kind, task_ref, enabled, updated_at, updated_by)
        VALUES (?, ?, ?, ?, ?)
        ON CONFLICT (scope_kind, COALESCE(task_ref, '')) DO UPDATE SET
            enabled = excluded.enabled,
            updated_at = excluded.updated_at,
            updated_by = excluded.updated_by
        """,
        (scope_kind, task_ref, 1 if enabled else 0, now_iso, actor),
    )
    refreshed = get_compaction_disabled_row(conn, scope_kind=scope_kind, task_ref=task_ref)
    if refreshed is None:  # pragma: no cover -- defensive
        raise RuntimeError("compaction_settings upsert returned no row")
    return refreshed


def resolve_compaction_disabled(
    *,
    env: Mapping[str, str],
    conn: sqlite3.Connection,
    task_ref: str | None,
) -> tuple[bool, DisabledSource | None]:
    """Return ``(disabled, source)`` for the unified internal disable surface.

    Precedence (first match wins):
    1. ``WORKBAY_HANDOFF_COMPACTION_DISABLED`` env var.
      2. ``compaction_settings`` row with ``scope_kind='task'`` and a
         matching ``task_ref`` and ``enabled=0``.
      3. ``compaction_settings`` row with ``scope_kind='workspace'`` and
         ``enabled=0``.
      4. Otherwise ``(False, None)``.

    The caller is expected to pass its existing SQLite connection so
    that disable lookups do not double-open the DB (internal).
    """

    if _env_disables_compaction(env):
        return True, "env"

    _ensure_compaction_settings_table(conn)
    if task_ref:
        task_row = get_compaction_disabled_row(conn, scope_kind="task", task_ref=task_ref)
        if task_row is not None and not task_row.enabled:
            return True, "db"
    workspace_row = get_compaction_disabled_row(conn, scope_kind="workspace", task_ref=None)
    if workspace_row is not None and not workspace_row.enabled:
        return True, "db"
    return False, None


def compute_compaction_status(
    *,
    env: Mapping[str, str],
    conn: sqlite3.Connection,
    task_ref: str | None,
) -> CompactionStatusReceipt:
    """Return the structured ``CompactionStatusReceipt`` envelope."""

    env_override = _env_disables_compaction(env)

    db_row: CompactionDisabledRow | None = None
    if task_ref:
        db_row = get_compaction_disabled_row(conn, scope_kind="task", task_ref=task_ref)
    if db_row is None:
        db_row = get_compaction_disabled_row(conn, scope_kind="workspace", task_ref=None)

    disabled, source = resolve_compaction_disabled(env=env, conn=conn, task_ref=task_ref)
    return CompactionStatusReceipt(
        disabled=disabled,
        source=source,
        env_override=env_override,
        db_row=db_row,
    )


def set_compaction_enabled(
    *,
    enabled: bool,
    task_ref: str | None,
    actor: str | None = None,
) -> CompactionStatusReceipt:
    """Top-level helper for the MCP/CLI disable/enable ops.

    Opens its own short-lived connection. Returns the resolved status
    receipt so callers can echo the post-write state back to the user.
    """

    scope_kind: Literal["task", "workspace"] = "task" if task_ref else "workspace"
    with _get_db_connection() as conn:
        upsert_compaction_disabled(
            conn,
            scope_kind=scope_kind,
            task_ref=task_ref,
            enabled=enabled,
            actor=actor,
        )
        conn.commit()
        return compute_compaction_status(env=os.environ, conn=conn, task_ref=task_ref)


def get_compaction_status(task_ref: str | None) -> CompactionStatusReceipt:
    """Top-level helper for the ``status`` MCP op."""

    with _get_db_connection() as conn:
        return compute_compaction_status(env=os.environ, conn=conn, task_ref=task_ref)


def _parse_changed_files_json(raw_value: object) -> list[str]:
    if not isinstance(raw_value, str) or raw_value.strip() == "":
        return []
    try:
        decoded = json.loads(raw_value)
    except JSONDecodeError:
        return []
    if not isinstance(decoded, list):
        return []
    return [item for item in decoded if isinstance(item, str) and item]


class _CompactionQueries:
    """Per-task query bundle binding ``(conn, task_ref)`` for compaction helpers.

    Fowler "Combine Functions into Class" (p. 144): the four primitive
    helpers below all carried the same ``(conn, task_ref)`` clump. Binding
    it once at construction removes the repeated parameters at every call
    site and groups related SQL by domain.
    """

    def __init__(self, conn: sqlite3.Connection, task_ref: str) -> None:
        self._conn = conn
        self._task_ref = task_ref

    def load_task_decisions(self) -> list[dict[str, object]]:
        rows = self._conn.execute(
            "SELECT decision, changed_files_json FROM decisions WHERE task_ref = ? ORDER BY created_at ASC, id ASC",
            (self._task_ref,),
        ).fetchall()
        decisions: list[dict[str, object]] = []
        for row in rows:
            decisions.append(
                {
                    "decision_id": str(row["decision"]),
                    "slug": str(row["decision"]),
                    "changed_files": _parse_changed_files_json(row["changed_files_json"]),
                }
            )
        return decisions

    def next_compaction_id(self) -> str:
        # MAX(compaction_id) is safe because the suffix is fixed-width zero-padded;
        # if that invariant changes, this query must change with it.
        row = self._conn.execute(
            "SELECT MAX(compaction_id) AS compaction_id FROM session_compactions WHERE task_ref = ?",
            (self._task_ref,),
        ).fetchone()
        if row is None or row["compaction_id"] is None:
            next_suffix = 1
        else:
            raw_compaction_id = str(row["compaction_id"])
            suffix_text = raw_compaction_id.rsplit("-", 1)[-1]
            try:
                next_suffix = int(suffix_text) + 1
            except ValueError as exc:
                raise ValueError(
                    f"Malformed compaction_id stored for task {self._task_ref}: {raw_compaction_id}"
                ) from exc
        if next_suffix > 9999:
            raise ValueError(f"compaction_id suffix overflow for task {self._task_ref}")
        return f"C-{self._task_ref}-{next_suffix:04d}"

    def latest_for_session(self, session_id: str) -> sqlite3.Row | None:
        return self._conn.execute(
            """
            SELECT rowid, turn_range, structured_summary_json, tokens_saved_estimate, taxonomy_rev_id
            FROM session_compactions
            WHERE task_ref = ? AND session_id = ?
            ORDER BY created_at DESC, compaction_id DESC
            LIMIT 1
            """,
            (self._task_ref, session_id),
        ).fetchone()

    def count_decisions_after(self, after: datetime) -> int:
        # Stored compaction created_at is ISO with 'T'/'Z'; decisions.created_at is
        # the SQLite default 'YYYY-MM-DD HH:MM:SS'. Compare as ISO strings after
        # normalizing the compaction value to the same shape.
        cutoff = after.strftime("%Y-%m-%d %H:%M:%S")
        row = self._conn.execute(
            "SELECT COUNT(*) AS n FROM decisions WHERE task_ref = ? AND created_at > ?",
            (self._task_ref, cutoff),
        ).fetchone()
        return int(row["n"]) if row is not None else 0

    def observed_token_total(self, since: datetime | None) -> int | None:
        # Exclude 'grok_context_delta' rows: they measure context-fill delta (a
        # different unit than observed input/output usage) and would inflate the
        # compaction advisory total. NULL usage_source = legacy observed rows.
        source_filter = "(usage_source IS NULL OR usage_source != 'grok_context_delta')"
        if since is None:
            row = self._conn.execute(
                f"SELECT COALESCE(SUM(total_tokens), 0) AS s FROM turn_metrics WHERE task_ref = ? AND {source_filter}",
                (self._task_ref,),
            ).fetchone()
        else:
            row = self._conn.execute(
                "SELECT COALESCE(SUM(total_tokens), 0) AS s FROM turn_metrics "
                f"WHERE task_ref = ? AND created_at > ? AND {source_filter}",
                (self._task_ref, since.strftime("%Y-%m-%d %H:%M:%S")),
            ).fetchone()
        if row is None:
            return None
        return int(row["s"] or 0)

    def latest_prompt_tokens(self, since: datetime | None) -> int | None:
        sql = (
            "SELECT prompt_tokens FROM turn_metrics WHERE task_ref = ? "
            "AND prompt_tokens >= 0 AND (usage_source IS NULL OR usage_source != 'grok_context_delta')"
        )
        args: tuple[str, ...] = (self._task_ref,)
        if since is not None:
            sql += " AND created_at > ?"
            args += (since.strftime("%Y-%m-%d %H:%M:%S"),)
        row = self._conn.execute(sql + " ORDER BY created_at DESC, id DESC LIMIT 1", args).fetchone()
        return int(row["prompt_tokens"]) if row is not None else None


class _ReinjectionQueries:
    def __init__(self, conn: sqlite3.Connection, task_ref: str) -> None:
        self._conn = conn
        self._task_ref = task_ref

    def next_reinjection_id(self) -> str:
        row = self._conn.execute(
            "SELECT MAX(reinjection_id) AS reinjection_id FROM session_reinjections WHERE task_ref = ?",
            (self._task_ref,),
        ).fetchone()
        if row is None or row["reinjection_id"] is None:
            next_suffix = 1
        else:
            raw_reinjection_id = str(row["reinjection_id"])
            suffix_text = raw_reinjection_id.rsplit("-", 1)[-1]
            try:
                next_suffix = int(suffix_text) + 1
            except ValueError as exc:
                raise ValueError(
                    f"Malformed reinjection_id stored for task {self._task_ref}: {raw_reinjection_id}"
                ) from exc
        if next_suffix > 9999:
            raise ValueError(f"reinjection_id suffix overflow for task {self._task_ref}")
        return f"R-{self._task_ref}-{next_suffix:04d}"


def _serialize_semantic_detail_json(semantic_detail: Mapping[str, object] | str) -> str:
    if isinstance(semantic_detail, str):
        raise TypeError("semantic_detail must be a structured mapping, not a pre-authored JSON string")
    if not isinstance(semantic_detail, Mapping):
        raise TypeError("semantic_detail must be a structured mapping")
    try:
        return json.dumps(semantic_detail, sort_keys=True, separators=(",", ":"))
    except TypeError as exc:
        raise TypeError("semantic_detail must be JSON-serializable") from exc


def session_reinjection_exists(
    conn: sqlite3.Connection,
    *,
    task_ref: str,
    compaction_id: str,
    compact_event: str | None = None,
) -> bool:
    """Return whether successful semantic reinjection already ran for a key.

    Sticky only for rows whose ``semantic_detail_json.status`` is
    ``selected`` **and** that carry emission evidence (non-empty
    ``selected`` array and/or ``chars_used`` > 0). Generic
    resume/startup/compact telemetry (null detail), non-selected attempts
    (``skipped`` / ``degraded``), and bare ``status=selected`` shells
    without payload must not suppress a later compact semantic arm. When
    ``compact_event`` is given, only matching event detail is considered;
    legacy rows without that key remain available to keyless lookups.
    """
    query = """
        SELECT 1 FROM session_reinjections
        WHERE task_ref = ?
          AND compaction_id = ?
          AND semantic_detail_json IS NOT NULL
          AND json_extract(semantic_detail_json, '$.status') = 'selected'
          AND (
            COALESCE(json_array_length(semantic_detail_json, '$.selected'), 0) > 0
            OR COALESCE(json_extract(semantic_detail_json, '$.chars_used'), 0) > 0
          )
    """
    parameters: tuple[str, ...] = (task_ref, compaction_id)
    if compact_event is not None:
        query += " AND json_extract(semantic_detail_json, '$.compact_event') = ?"
        parameters += (compact_event,)
    query += " LIMIT 1"
    row = conn.execute(query, parameters).fetchone()
    return row is not None


def record_session_reinjection(
    conn: sqlite3.Connection,
    *,
    session_id: str,
    harness: str,
    task_ref: str,
    compaction_id: str | None,
    source: str,
    emitted_chars: int,
    arm: str | None = None,
    semantic_detail: Mapping[str, object] | None = None,
) -> str:
    """Persist one reinject emission row. Caller owns commit."""
    semantic_detail_json: str | None = None
    if semantic_detail is not None:
        semantic_detail_json = _serialize_semantic_detail_json(semantic_detail)
    conn.execute("BEGIN IMMEDIATE")
    reinjection_id = _ReinjectionQueries(conn, task_ref).next_reinjection_id()
    conn.execute(
        """
        INSERT INTO session_reinjections (
            reinjection_id, session_id, harness, task_ref, compaction_id,
            source, emitted_chars, arm, semantic_detail_json
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
        """,
        (
            reinjection_id,
            session_id,
            harness,
            task_ref,
            compaction_id,
            source,
            emitted_chars,
            arm,
            semantic_detail_json,
        ),
    )
    return reinjection_id


def _ordered_unique(items: list[str]) -> list[str]:
    return list(OrderedDict.fromkeys(items))


def _validate_harness(harness: str) -> CompactionHarness:
    return normalize_compaction_harness(harness)


def _iter_jsonl_turn_records(transcript: str):
    ordinal = 0
    for line in transcript.splitlines(keepends=True):
        stripped = line.strip()
        if not stripped:
            continue
        try:
            record = json.loads(stripped)
        except JSONDecodeError:
            continue
        if not isinstance(record, dict):
            continue
        if record.get("type") not in _JSONL_TURN_RECORD_TYPES:
            continue
        ordinal += 1
        yield ordinal, line


def _uses_jsonl_turn_accounting(transcript: str) -> bool:
    """True when turn math should use JSONL user/assistant ordinals."""
    if not _looks_like_jsonl(transcript):
        return False
    for _ordinal, _line in _iter_jsonl_turn_records(transcript):
        return True
    return False


def slice_new_turn_transcript(transcript: str, *, since_turn: int) -> str:
    """Return transcript text for turns strictly after ``since_turn``.

    Stop-hook JSONL reads can carry a slice prepared from a source cursor.
    Other JSONL reads slice on record ordinals, and prose uses ``turn N``.
    """
    if isinstance(transcript, _StopHookTranscript) and transcript.unread is not None:
        return transcript.unread
    if since_turn <= 0:
        return transcript
    if _uses_jsonl_turn_accounting(transcript):
        return "".join(line for ordinal, line in _iter_jsonl_turn_records(transcript) if ordinal > since_turn)
    out: list[str] = []
    keeping = False
    for line in transcript.splitlines(keepends=True):
        match = TURN_NUMBER_RE.search(line)
        if match and int(match.group(1)) > since_turn:
            keeping = True
        if keeping:
            out.append(line)
    return "".join(out)


def _derive_turn_range(transcript: str) -> TurnRange:
    if isinstance(transcript, _StopHookTranscript) and transcript.unread is not None:
        return TurnRange(start_turn=1, end_turn=transcript.end_turn)
    if _uses_jsonl_turn_accounting(transcript):
        ordinals = [ordinal for ordinal, _ in _iter_jsonl_turn_records(transcript)]
        return TurnRange(start_turn=min(ordinals), end_turn=max(ordinals))
    turn_numbers = [int(match.group(1)) for match in TURN_NUMBER_RE.finditer(transcript)]
    if turn_numbers:
        return TurnRange(start_turn=min(turn_numbers), end_turn=max(turn_numbers))
    non_empty_lines = [line for line in transcript.splitlines() if line.strip()]
    line_count = max(1, len(non_empty_lines))
    return TurnRange(start_turn=1, end_turn=line_count)


def _prior_compaction_end_turn(conn: sqlite3.Connection, resolved_task_ref: str) -> int:
    """End turn of the latest stored compaction for the task (``0`` if none).

    Bounds the new-turn slice embedded as the transcript anchor (implementation note
    implementation note). Reads the persisted ``turn_range`` JSON directly; a malformed or
    absent value degrades to ``0`` (anchor over the full transcript).
    """
    row = conn.execute(
        """
        SELECT turn_range
        FROM session_compactions
        WHERE task_ref = ?
        ORDER BY created_at DESC, compaction_id DESC
        LIMIT 1
        """,
        (resolved_task_ref,),
    ).fetchone()
    if row is None or row[0] is None:
        return 0
    try:
        return int(json.loads(row[0]).get("end_turn", 0) or 0)
    except (JSONDecodeError, TypeError, ValueError, AttributeError):
        return 0


def _truncate_residual(residual: str | None) -> str | None:
    if residual is None:
        return None
    if len(residual) <= PROSE_RESIDUAL_SOFT_LIMIT_CHARS:
        return residual
    omitted_guess = len(residual) - PROSE_RESIDUAL_SOFT_LIMIT_CHARS
    marker = f"[truncated; {omitted_guess} chars omitted] ... "
    tail_budget = max(0, PROSE_RESIDUAL_SOFT_LIMIT_CHARS - len(marker))
    omitted = len(residual) - tail_budget
    marker = f"[truncated; {omitted} chars omitted] ... "
    tail_budget = max(0, PROSE_RESIDUAL_SOFT_LIMIT_CHARS - len(marker))
    if len(residual) > PROSE_RESIDUAL_HARD_LIMIT_CHARS:
        _log.warning("Compaction prose_residual exceeded hard limit; clipping %s chars", omitted)
    else:
        _log.warning("Compaction prose_residual exceeded soft limit; truncating %s chars", omitted)
    clipped = marker + residual[-tail_budget:]
    if len(clipped) > PROSE_RESIDUAL_HARD_LIMIT_CHARS:
        clipped = clipped[:PROSE_RESIDUAL_HARD_LIMIT_CHARS]
    return clipped


_JSONL_DETECT_SAMPLE_LINES = 5


def _looks_like_jsonl(text: str) -> bool:
    sampled = 0
    object_lines = 0
    for line in text.splitlines():
        stripped = line.strip()
        if not stripped:
            continue
        sampled += 1
        try:
            parsed = json.loads(stripped)
        except JSONDecodeError:
            parsed = None
        if isinstance(parsed, dict):
            object_lines += 1
        if sampled >= _JSONL_DETECT_SAMPLE_LINES:
            break
    if sampled == 0:
        return False
    return object_lines * 2 > sampled


_HARNESS_BOILERPLATE_PATTERNS: tuple[re.Pattern[str], ...] = (
    re.compile(r"<local-command-caveat>.*?</local-command-caveat>", re.IGNORECASE | re.DOTALL),
    re.compile(r"<command-name>.*?</command-name>", re.IGNORECASE | re.DOTALL),
    re.compile(r"<command-message>.*?</command-message>", re.IGNORECASE | re.DOTALL),
    re.compile(r"<command-args>.*?</command-args>", re.IGNORECASE | re.DOTALL),
    re.compile(r"<system-reminder>.*?</system-reminder>", re.IGNORECASE | re.DOTALL),
    re.compile(r"<agent_skill\b[^>]*>.*?</agent_skill>", re.IGNORECASE | re.DOTALL),
    re.compile(r"<skill_information>.*?</skill_information>", re.IGNORECASE | re.DOTALL),
)


def _strip_harness_boilerplate(text: str) -> str:
    cleaned = text
    for pattern in _HARNESS_BOILERPLATE_PATTERNS:
        cleaned = pattern.sub("", cleaned)
    return re.sub(r"\n{3,}", "\n\n", cleaned).strip()


def _extract_text_from_content(content: object) -> list[str]:
    parts: list[str] = []
    if isinstance(content, str):
        stripped = content.strip()
        if stripped:
            parts.append(stripped)
        return parts
    if not isinstance(content, list):
        return parts
    for block in content:
        if isinstance(block, str):
            stripped = block.strip()
            if stripped:
                parts.append(stripped)
            continue
        if not isinstance(block, dict):
            continue
        if block.get("type") != "text":
            continue
        text = block.get("text")
        if isinstance(text, str):
            stripped = text.strip()
            if stripped:
                parts.append(stripped)
    return parts


_AGY_TOOL_ARG_SUMMARY_KEYS: tuple[str, ...] = (
    "Path",
    "TargetFile",
    "CommandLine",
    "path",
    "command",
    "query",
    "pattern",
)
_AGY_TOOL_SUMMARY_MAX_CHARS = 120


def _extract_agy_content_parts(content: object) -> list[str]:
    if isinstance(content, dict):
        parts: list[str] = []
        for key in ("text", "content", "message"):
            if key in content:
                parts.extend(_extract_text_from_content(content.get(key)))
        return parts
    return _extract_text_from_content(content)


def _format_agy_tool_calls(tool_calls: object) -> list[str]:
    if not isinstance(tool_calls, list):
        return []
    summaries: list[str] = []
    for item in tool_calls:
        if isinstance(item, str):
            stripped = item.strip()
            if stripped:
                summaries.append(stripped)
            continue
        if not isinstance(item, dict):
            continue
        func = item.get("function")
        name_raw = item.get("name") or item.get("tool") or (func.get("name") if isinstance(func, dict) else None)
        name = str(name_raw).strip() if name_raw is not None else ""
        if not name:
            continue
        detail: str | None = None
        summary_raw = item.get("summary")
        if isinstance(summary_raw, str) and summary_raw.strip():
            detail = summary_raw.strip()
        else:
            args = item.get("args")
            if not isinstance(args, dict):
                args = item.get("arguments")
            if isinstance(args, dict):
                for key in _AGY_TOOL_ARG_SUMMARY_KEYS:
                    val = args.get(key)
                    if isinstance(val, str) and val.strip():
                        detail = val.strip()
                        break
        if detail:
            if len(detail) > _AGY_TOOL_SUMMARY_MAX_CHARS:
                detail = detail[: _AGY_TOOL_SUMMARY_MAX_CHARS - 3] + "..."
            summaries.append(f"{name}({detail})")
        else:
            summaries.append(name)
    return summaries


def _slim_agy_jsonl_record(record: dict[str, object]) -> str | None:
    record_type = record.get("type")
    if record_type == "USER_INPUT":
        role = "user"
    elif record_type == "PLANNER_RESPONSE":
        role = "assistant"
    elif record_type == "GENERIC":
        role = "generic"
    else:
        return None
    parts = [_strip_harness_boilerplate(part) for part in _extract_agy_content_parts(record.get("content"))]
    parts = [part for part in parts if part]
    tool_summaries = _format_agy_tool_calls(record.get("tool_calls"))
    segments: list[str] = []
    if parts:
        segments.append(" ".join(parts))
    if tool_summaries:
        segments.append(f"[tools: {', '.join(tool_summaries)}]")
    if not segments:
        return None
    return f"{role}: {' '.join(segments)}"


def _slim_jsonl_record(record: dict[str, object]) -> str | None:
    record_type = record.get("type")
    if record_type in _JSONL_DROP_RECORD_TYPES:
        return None
    if record_type in ("user", "assistant"):
        message = record.get("message")
        if not isinstance(message, dict):
            return None
        parts = [_strip_harness_boilerplate(part) for part in _extract_text_from_content(message.get("content"))]
        parts = [part for part in parts if part]
        if not parts:
            return None
        return f"{record_type}: {' '.join(parts)}"
    if record_type in ("USER_INPUT", "PLANNER_RESPONSE", "GENERIC"):
        return _slim_agy_jsonl_record(record)
    return None


def _slim_jsonl_transcript(text: str) -> str:
    lines_out: list[str] = []
    for line in text.splitlines():
        stripped = line.strip()
        if not stripped:
            continue
        try:
            record = json.loads(stripped)
        except JSONDecodeError:
            lines_out.append(line)
            continue
        if not isinstance(record, dict):
            continue
        slimmed_line = _slim_jsonl_record(record)
        if slimmed_line:
            lines_out.append(slimmed_line)
    if not lines_out:
        return ""
    return "\n".join(lines_out) + "\n"


def _cap_extract_chars(text: str, max_chars: int) -> str:
    if len(text) <= max_chars:
        return text
    omitted = len(text) - max_chars
    marker = f"{TRANSCRIPT_CLIP_MARKER_PREFIX} {omitted} chars omitted]\n"
    tail_budget = max_chars - len(marker)
    if tail_budget <= 0:
        return text[-max_chars:]
    return marker + text[-tail_budget:]


def _process_transcript_text(text: str, settings: CompactionSettings) -> str:
    processed = text
    if _looks_like_jsonl(text):
        slimmed = _slim_jsonl_transcript(text)
        if slimmed:
            processed = slimmed
        else:
            _log.warning("JSONL slimming produced no extractable text; falling back to raw transcript")
    return _cap_extract_chars(processed, settings.max_extract_chars)


class _TranscriptSource(BaseModel):
    """Raw source identity and extraction options for one compaction."""

    device: int
    inode: int
    start_byte: int = Field(ge=0)
    end_byte: int = Field(ge=0)
    sha256: str = Field(pattern=r"^[0-9a-f]{64}$")
    max_extract_chars: int
    use_taxonomy_expansion: bool


def _read_transcript_source(row: sqlite3.Row) -> _TranscriptSource | None:
    try:
        source = _TranscriptSource.model_validate(json.loads(row["turn_range"]).get("transcript_source"))
    except (AttributeError, TypeError, JSONDecodeError, ValidationError):
        return None
    return source if source.start_byte <= source.end_byte else None


@dataclass(frozen=True)
class _TranscriptWindow:
    data: bytes
    stat: os.stat_result
    start_byte: int

    @property
    def end_byte(self) -> int:
        return self.start_byte + len(self.data)

    @property
    def text(self) -> str:
        return self.data.decode("utf-8", errors="replace").replace("\r\n", "\n").replace("\r", "\n")

    def complete_records(self) -> _TranscriptWindow:
        """Leave a trailing partial JSONL record for the next read."""
        if self.data.endswith(b"\n"):
            return self
        boundary = self.data.rfind(b"\n") + 1
        if boundary:
            try:
                json.loads(self.data[boundary:])
            except (JSONDecodeError, UnicodeDecodeError):
                prefix = replace(self, data=self.data[:boundary])
                if _looks_like_jsonl(prefix.text):
                    return prefix
        return self

    def source(self, *, max_extract_chars: int, use_taxonomy_expansion: bool) -> _TranscriptSource:
        return _TranscriptSource(
            device=self.stat.st_dev,
            inode=self.stat.st_ino,
            start_byte=self.start_byte,
            end_byte=self.end_byte,
            sha256=hashlib.sha256(self.data).hexdigest(),
            max_extract_chars=max_extract_chars,
            use_taxonomy_expansion=use_taxonomy_expansion,
        )

    def continues(self, previous: _TranscriptSource, source: BinaryIO, *, max_bytes: int) -> bool:
        if (self.stat.st_dev, self.stat.st_ino) != (previous.device, previous.inode):
            return False
        span_size = previous.end_byte - previous.start_byte
        if self.stat.st_size < previous.end_byte or not 0 <= span_size <= max_bytes:
            return False
        source.seek(previous.start_byte)
        previous_bytes = source.read(span_size)
        return len(previous_bytes) == span_size and hashlib.sha256(previous_bytes).hexdigest() == previous.sha256

    def after(self, end_byte: int) -> _TranscriptWindow:
        start = max(self.start_byte, end_byte)
        return replace(self, data=self.data[start - self.start_byte :], start_byte=start)


class _StopHookTranscript(str):
    """A Stop-hook string that carries the raw bytes used to build it."""

    window: _TranscriptWindow
    unread: _StopHookTranscript | None
    end_turn: int

    def __new__(cls, window: _TranscriptWindow, text: str) -> _StopHookTranscript:
        result = super().__new__(cls, text)
        result.window = window
        result.unread = None
        result.end_turn = 0
        return result


@dataclass(frozen=True)
class _PendingStopTranscript:
    transcript: ReferenceType[_StopHookTranscript]
    source: BinaryIO
    max_bytes: int
    close: finalize


# The Stop hook reads before resolving the task and session. Keep that
# descriptor open for the cursor lookup, or until the hook drops the text.
_pending_stop_transcript: ContextVar[_PendingStopTranscript | None] = ContextVar(
    "_pending_stop_transcript", default=None
)


def _read_transcript_window(source: BinaryIO, max_bytes: int) -> _TranscriptWindow:
    """Read a bounded window from the open transcript descriptor."""
    stat = os.fstat(source.fileno())
    raw_size = stat.st_size
    omitted_bytes = max(0, raw_size - max_bytes)
    starts_mid_line = False
    if omitted_bytes:
        source.seek(omitted_bytes - 1)
        starts_mid_line = source.read(1) != b"\n"
    read_size = min(raw_size, max_bytes)
    raw = source.read(read_size)
    if len(raw) != read_size:
        raise OSError("Transcript shrank during the bounded read")

    if starts_mid_line:
        newline = raw.find(b"\n")
        partial_bytes = len(raw) if newline == -1 else newline + 1
        omitted_bytes += partial_bytes
        raw = raw[partial_bytes:]
    return _TranscriptWindow(raw, stat, omitted_bytes)


def _read_logged_transcript_window(source: BinaryIO, settings: CompactionSettings) -> _TranscriptWindow:
    window = _read_transcript_window(source, settings.max_transcript_bytes)
    if window.start_byte:
        _log.warning(
            "Compaction transcript truncated: raw_input_bytes=%d max_transcript_bytes=%d transcript_bytes_omitted=%d",
            window.stat.st_size,
            settings.max_transcript_bytes,
            window.start_byte,
        )
    return window


def _read_raw_transcript(
    transcript_path: str | Path,
    settings: CompactionSettings | None = None,
) -> str:
    resolved_settings = settings or CompactionSettings.from_env()
    source = Path(transcript_path).open("rb")
    try:
        window = _read_logged_transcript_window(source, resolved_settings).complete_records()
        transcript = _StopHookTranscript(window, window.text)
        _pending_stop_transcript.set(
            _PendingStopTranscript(
                transcript=ref(transcript),
                source=source,
                max_bytes=resolved_settings.max_transcript_bytes,
                close=finalize(transcript, source.close),
            )
        )
    except BaseException:
        source.close()
        raise
    return transcript


def _read_transcript(
    transcript_path: str | Path,
    settings: CompactionSettings | None = None,
) -> str:
    resolved_settings = settings or CompactionSettings.from_env()
    with Path(transcript_path).open("rb") as source:
        window = _read_logged_transcript_window(source, resolved_settings)
    return _process_transcript_text(window.text, resolved_settings)


def _collect_finding_matches(
    transcript_lines: list[str],
    finding_rows: list[dict],
) -> tuple[list[str], list[str], set[int]]:
    findings_fixed: list[str] = []
    findings_opened: list[str] = []
    resolved: set[int] = set()
    for index, line in enumerate(transcript_lines):
        line_lower = line.lower()
        for finding in finding_rows:
            finding_id = str(finding.get("finding_id", ""))
            if not finding_id or finding_id.lower() not in line_lower:
                continue
            if any(word in line_lower for word in ("fixed", "fix", "resolved")):
                findings_fixed.append(finding_id)
                resolved.add(index)
            if any(word in line_lower for word in ("opened", "open", "reopened")):
                findings_opened.append(finding_id)
                resolved.add(index)
    return findings_fixed, findings_opened, resolved


def _collect_test_matches(
    transcript_lines: list[str],
    test_rows: list[dict],
) -> tuple[list[str], set[int]]:
    tests_verified: list[str] = []
    resolved: set[int] = set()
    for index, line in enumerate(transcript_lines):
        for test_row in test_rows:
            command = str(test_row.get("command", ""))
            if command and command in line:
                tests_verified.append(command)
                resolved.add(index)
    return tests_verified, resolved


def _collect_touched_file_matches(
    transcript_lines: list[str],
    touch_rows: list[dict],
) -> tuple[list[str], set[int]]:
    files_touched: list[str] = []
    resolved: set[int] = set()
    for index, line in enumerate(transcript_lines):
        for touch_row in touch_rows:
            file_path = str(touch_row.get("file_path", ""))
            if file_path and file_path in line:
                files_touched.append(file_path)
                resolved.add(index)
    return files_touched, resolved


def _collect_decision_matches(
    transcript_lines: list[str],
    decisions: list[dict[str, object]],
) -> tuple[list[dict[str, str]], list[str], set[int]]:
    resolved_decisions: list[dict[str, str]] = []
    extra_files_touched: list[str] = []
    resolved: set[int] = set()
    for index, line in enumerate(transcript_lines):
        for decision in decisions:
            decision_id = str(decision["decision_id"])
            if decision_id and decision_id in line:
                resolved_decisions.append({"decision_id": decision_id, "slug": str(decision["slug"])})
                resolved.add(index)
        for decision in decisions:
            changed_files = decision["changed_files"]
            if not isinstance(changed_files, list):
                continue
            for changed_file in changed_files:
                if changed_file in line:
                    extra_files_touched.append(changed_file)
                    resolved.add(index)
    return resolved_decisions, extra_files_touched, resolved


def _derive_prose_residual(
    raw_nonempty_lines: list[str],
    transcript: str,
    resolved_line_indexes: set[int],
) -> str | None:
    if not resolved_line_indexes:
        return transcript if transcript else None
    residual_lines = [line for index, line in enumerate(raw_nonempty_lines) if index not in resolved_line_indexes]
    return "".join(residual_lines).rstrip("\n") if residual_lines else None


def _extract_summary_fields(
    conn: sqlite3.Connection,
    *,
    task_ref: str,
    transcript: str,
    turn_range: TurnRange | None = None,
) -> dict[str, object]:
    raw_nonempty_lines = [line for line in transcript.splitlines(keepends=True) if line.strip()]
    transcript_lines = [line.strip() for line in raw_nonempty_lines]

    finding_rows = (
        list_review_findings(task_ref=task_ref, status="all", limit=500, detail="full")
        .get("data", {})
        .get("findings", [])
    )
    findings_fixed, findings_opened, finding_indexes = _collect_finding_matches(transcript_lines, finding_rows)

    test_rows = get_verified_tests(task_ref=task_ref, limit=500).get("data", {}).get("tests", [])
    tests_verified, test_indexes = _collect_test_matches(transcript_lines, test_rows)

    touch_rows = get_touched_files(task_ref=task_ref, limit=500).get("data", {}).get("touches", [])
    files_touched, touch_indexes = _collect_touched_file_matches(transcript_lines, touch_rows)

    decisions = _CompactionQueries(conn, task_ref).load_task_decisions()
    resolved_decisions, decision_files_touched, decision_indexes = _collect_decision_matches(
        transcript_lines, decisions
    )
    files_touched.extend(decision_files_touched)

    resolved_line_indexes = finding_indexes | test_indexes | touch_indexes | decision_indexes
    prose_residual = _derive_prose_residual(raw_nonempty_lines, transcript, resolved_line_indexes)

    return {
        "turn_range": turn_range or _derive_turn_range(transcript),
        "decisions": _ordered_unique([json.dumps(item, sort_keys=True) for item in resolved_decisions]),
        "findings_fixed": _ordered_unique(findings_fixed),
        "findings_opened": _ordered_unique(findings_opened),
        "tests_verified": _ordered_unique(tests_verified),
        "files_touched": _ordered_unique(files_touched),
        "prose_residual": _truncate_residual(prose_residual),
    }


def _build_structured_summary(
    *,
    compaction_id: str,
    session_id: str,
    normalized_harness: CompactionHarness,
    resolved_task_ref: str,
    extracted: dict[str, object],
    created_at: datetime,
) -> StructuredSummary:
    return StructuredSummary(
        compaction_id=compaction_id,
        session_id=session_id,
        harness=normalized_harness,
        task_ref=resolved_task_ref,
        turn_range=cast(TurnRange, extracted["turn_range"]),
        decisions=[json.loads(item) for item in cast(list[str], extracted["decisions"])],
        findings_fixed=cast(list[str], extracted["findings_fixed"]),
        findings_opened=cast(list[str], extracted["findings_opened"]),
        tests_verified=cast(list[str], extracted["tests_verified"]),
        files_touched=cast(list[str], extracted["files_touched"]),
        prose_residual=cast("str | None", extracted["prose_residual"]),
        created_at=created_at,
    )


def _expand_compaction_decisions(
    conn: sqlite3.Connection, task_ref: str, transcript: str, extracted: dict[str, object]
) -> int | None:
    from .core import _use_handoff_search_connection, search_handoff
    from .embeddings.taxonomy import expand_query_with_approved_taxonomy

    expansion = expand_query_with_approved_taxonomy(conn, transcript, scope=task_ref, enabled=True)
    if not expansion.expansions:
        return None
    with _use_handoff_search_connection(conn):
        result = search_handoff(
            queries=list(expansion.expansions),
            task_ref=task_ref,
            record_types=["decision"],
            decision_fields=["decision"],
            limit=10,
        )
    if not result["ok"]:
        raise ValueError(result["data"]["error"])
    decisions = cast(list[str], extracted["decisions"])
    for row in result["data"]["results"]:
        decisions.append(json.dumps({"decision_id": row["decision"], "slug": row["decision"]}, sort_keys=True))
    extracted["decisions"] = _ordered_unique(decisions)
    return expansion.rev_id


def _compute_tokens_saved_estimate(
    *,
    input_chars: int,
    summary: StructuredSummary,
) -> int:
    summary_chars = len(summary.model_dump_json())
    prose_residual_chars = len(summary.prose_residual or "")
    return max(0, (input_chars - summary_chars - prose_residual_chars) // 4)


def _persist_session_compaction(
    conn: sqlite3.Connection,
    summary: StructuredSummary,
    *,
    created_at: datetime,
    tokens_saved_estimate: int,
    taxonomy_rev_id: int | None,
    transcript_source: _TranscriptSource | None,
) -> int | None:
    turn_range = summary.turn_range.model_dump()
    if transcript_source is not None:
        # Keep the protocol's strict StructuredSummary JSON intact.
        turn_range["transcript_source"] = transcript_source.model_dump()
    cursor = conn.execute(
        """
        INSERT INTO session_compactions (
            compaction_id, session_id, harness, task_ref, turn_range,
            structured_summary_json, prose_residual, tokens_saved_estimate,
            created_at, taxonomy_rev_id
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """,
        (
            summary.compaction_id,
            summary.session_id,
            summary.harness,
            summary.task_ref,
            json.dumps(turn_range),
            summary.model_dump_json(),
            summary.prose_residual,
            tokens_saved_estimate,
            created_at.strftime("%Y-%m-%d %H:%M:%S"),
            taxonomy_rev_id,
        ),
    )
    return cursor.lastrowid


def _build_record_receipt(
    summary: StructuredSummary,
    *,
    input_chars: int,
    raw_input_bytes: int,
    transcript_truncated: bool,
    transcript_bytes_omitted: int,
    db_row_id: int,
    tokens_saved_estimate: int,
    taxonomy_rev_id: int | None,
) -> CompactionRecordReceipt:
    summary_chars = len(summary.model_dump_json())
    prose_residual_chars = len(summary.prose_residual or "")
    return CompactionRecordReceipt(
        compaction_id=summary.compaction_id,
        summary=summary,
        input_chars=input_chars,
        raw_input_bytes=raw_input_bytes,
        transcript_truncated=transcript_truncated,
        transcript_bytes_omitted=transcript_bytes_omitted,
        summary_chars=summary_chars,
        prose_residual_chars=prose_residual_chars,
        tokens_saved_estimate=tokens_saved_estimate,
        db_row_id=db_row_id,
        taxonomy_rev_id=taxonomy_rev_id,
    )


def compact_session(
    transcript_path: str | Path,
    task_ref: str,
    harness: CompactionHarnessInput,
    session_id: str,
    settings: CompactionSettings | None = None,
    *,
    transcript_text: str | None = None,
    turn_range: TurnRange | None = None,
    use_taxonomy_expansion: bool = False,
) -> CompactionRecordReceipt:
    """Persist a ``session_compactions`` row and return the typed receipt.

    internal widened the return type from a bare ``compaction_id``
    string to ``CompactionRecordReceipt`` so callers can attribute the
    compression delta without a second round-trip. The receipt inlines the
    canonical ``StructuredSummary`` (internal); the chars/4 divisor used by
    ``tokens_saved_estimate`` is sourced from ``harness-protocol.yaml``
    lines 126-127 (internal). The legacy bare-string wrapper at the
    ``workbay_handoff_mcp.api`` layer was deleted alongside this widening
    after the internal caller audit (decision id 662) confirmed no external
    callers depended on it.
    """
    normalized_harness = _validate_harness(harness)
    resolved_settings = settings or CompactionSettings.from_env()
    transcript_path_obj = Path(transcript_path)
    transcript_bytes_omitted = 0
    window = None
    # internal: when the caller supplies turn_range it has already sliced
    # transcript_text to the new turns (the Stop hook does this). Re-slicing here
    # would double-slice — and JSONL re-numbers ordinals from 1, so the second
    # slice against the absolute prior end_turn matches nothing and the anchor is
    # silently dropped. Track it so the anchor embeds the caller's text as-is.
    caller_supplied_turn_range = turn_range is not None
    if transcript_text is None:
        with transcript_path_obj.open("rb") as source:
            window = _read_transcript_window(source, resolved_settings.max_transcript_bytes).complete_records()
        turn_source_text = window.text
        transcript_bytes_omitted = window.start_byte
    else:
        turn_source_text = transcript_text
        if isinstance(transcript_text, _StopHookTranscript):
            window = transcript_text.window
    raw_input_bytes = window.stat.st_size if window is not None else transcript_path_obj.stat().st_size
    transcript_source = None
    if window is not None:
        transcript_source = window.source(
            max_extract_chars=resolved_settings.max_extract_chars,
            use_taxonomy_expansion=use_taxonomy_expansion,
        )
    transcript_truncated = raw_input_bytes > resolved_settings.max_transcript_bytes
    if turn_range is None:
        turn_range = _derive_turn_range(turn_source_text)
    transcript = _process_transcript_text(turn_source_text, resolved_settings)
    now = datetime.now(UTC)

    with _get_db_connection() as conn:
        conn.execute("BEGIN IMMEDIATE")
        resolved_task_ref = _resolve_task_ref(conn, task_ref)
        queries = _CompactionQueries(conn, resolved_task_ref)
        # Check the positioned raw bytes under the same lock as the insert.
        if transcript_truncated and transcript_source is not None:
            latest = queries.latest_for_session(session_id)
            if latest is not None and _read_transcript_source(latest) == transcript_source:
                previous = _row_to_compaction_record(latest)
                if previous.summary.harness == normalized_harness:
                    return _build_record_receipt(
                        previous.summary,
                        input_chars=len(transcript),
                        raw_input_bytes=raw_input_bytes,
                        transcript_truncated=transcript_truncated,
                        transcript_bytes_omitted=transcript_bytes_omitted,
                        db_row_id=int(latest["rowid"]),
                        tokens_saved_estimate=previous.tokens_saved_estimate or 0,
                        taxonomy_rev_id=previous.taxonomy_rev_id,
                    )
        # Bound the new-turn slice for the transcript anchor (internal).
        # Only needed when the caller did NOT pre-slice (turn_range omitted); the
        # Stop hook pre-slices + supplies turn_range, so skip the query there.
        # A truncated window starts its JSONL ordinals at 1 again.
        prior_end_turn = (
            0
            if caller_supplied_turn_range or transcript_bytes_omitted
            else _prior_compaction_end_turn(conn, resolved_task_ref)
        )
        extracted = _extract_summary_fields(
            conn,
            task_ref=resolved_task_ref,
            transcript=transcript,
            turn_range=turn_range,
        )
        taxonomy_rev_id = (
            _expand_compaction_decisions(conn, resolved_task_ref, transcript, extracted)
            if use_taxonomy_expansion and transcript
            else None
        )
        summary = _build_structured_summary(
            compaction_id=queries.next_compaction_id(),
            session_id=session_id,
            normalized_harness=normalized_harness,
            resolved_task_ref=resolved_task_ref,
            extracted=extracted,
            created_at=now,
        )
        tokens_saved_estimate = _compute_tokens_saved_estimate(
            input_chars=len(transcript),
            summary=summary,
        )
        db_row_id = _persist_session_compaction(
            conn,
            summary,
            created_at=now,
            tokens_saved_estimate=tokens_saved_estimate,
            taxonomy_rev_id=taxonomy_rev_id,
            transcript_source=transcript_source,
        )
        anchor_identity = _read_compaction_anchor_identity(conn, summary.compaction_id, summary.task_ref)
        conn.commit()

    if db_row_id is None or anchor_identity is None:
        raise RuntimeError("session_compactions INSERT did not yield a readable source row")

    # Embed the prose residual after the compaction row committed (best-effort;
    # None residual is a no-op). Keyed by compaction_id, matching backfill.
    # Capture outcome: failed is surfaced via hook WARNING +
    # agent_errors.embedding_failed ([DATA-13], [OBS-08]).
    _prose_outcome = embed_concept_on_write(
        "compaction.prose_residual", summary.compaction_id, summary.task_ref, summary.prose_residual
    )
    if _prose_outcome == "failed":
        _log.warning(
            "compaction prose residual embed failed for compaction_id=%s task_ref=%s",
            summary.compaction_id,
            summary.task_ref,
        )

    # Persist the transcript anchor for semantic reinjection (internal):
    # embed the turns NEW to this compaction so SessionStart can rank concepts by
    # similarity to it. Best-effort, post-commit; provider/extra absent leaves
    # anchor_vector NULL so reinjection degrades to today's selection. When the
    # caller pre-sliced (supplied turn_range) the source text IS the new turns.
    anchor_source_text = (
        turn_source_text
        if caller_supplied_turn_range
        else slice_new_turn_transcript(turn_source_text, since_turn=prior_end_turn)
    )
    # Observe AnchorStoreOutcome rather than discarding it ([ARCH-13], [OBS-08]).
    # The store already logs WARNING + increments process-local counters on fail.
    _anchor_outcome = embed_compaction_anchor_on_write(
        summary.compaction_id,
        summary.task_ref,
        anchor_source_text,
        expected_rowid=anchor_identity[0],
        expected_source_hash=anchor_identity[1],
    )
    if _anchor_outcome == "failed":
        _log.warning(
            "compaction anchor embed failed for compaction_id=%s task_ref=%s",
            summary.compaction_id,
            summary.task_ref,
        )

    return _build_record_receipt(
        summary,
        input_chars=len(transcript),
        raw_input_bytes=raw_input_bytes,
        transcript_truncated=transcript_truncated,
        transcript_bytes_omitted=transcript_bytes_omitted,
        db_row_id=db_row_id,
        tokens_saved_estimate=tokens_saved_estimate,
        taxonomy_rev_id=taxonomy_rev_id,
    )


def _row_to_compaction_record(row: sqlite3.Row) -> CompactionRecord:
    saved_raw = row["tokens_saved_estimate"]
    tokens_saved_estimate = None if saved_raw is None else int(saved_raw)
    return CompactionRecord(
        summary=StructuredSummary.model_validate_json(str(row["structured_summary_json"])),
        tokens_saved_estimate=tokens_saved_estimate,
        taxonomy_rev_id=row["taxonomy_rev_id"],
    )


def get_compaction(compaction_id: str) -> CompactionRecord:
    normalized_compaction_id = compaction_id.strip()
    if not normalized_compaction_id:
        raise ValueError("compaction_id is required")

    with _get_db_connection() as conn:
        row = conn.execute(
            """
            SELECT structured_summary_json, tokens_saved_estimate, taxonomy_rev_id
            FROM session_compactions WHERE compaction_id = ?
            """,
            (normalized_compaction_id,),
        ).fetchone()
        if row is None:
            raise ValueError(f"Unknown compaction_id: {normalized_compaction_id}")
        return _row_to_compaction_record(row)


def render_cold_start_compaction(task_ref: str | None = None) -> str | None:
    """Render the latest compaction as an ID-only cold-start block.

    Returns ``None`` when no compaction row exists for the resolved task,
    so cold-start callers can fall back to the pre-internal baseline
    without emitting any extra bytes.
    """
    with _get_db_connection() as conn:
        resolved_task_ref = _resolve_task_ref(conn, task_ref)
        row = conn.execute(
            """
            SELECT structured_summary_json, created_at
            FROM session_compactions
            WHERE task_ref = ?
            ORDER BY created_at DESC, compaction_id DESC
            LIMIT 1
            """,
            (resolved_task_ref,),
        ).fetchone()
        if row is None:
            return None
        latest = StructuredSummary.model_validate_json(str(row["structured_summary_json"]))
        # Use the row's stored created_at (string) so the comparison is
        # against the same column the row was written with.
        stored_created_at = datetime.strptime(str(row["created_at"]), "%Y-%m-%d %H:%M:%S").replace(tzinfo=UTC)
        newer_decisions = _CompactionQueries(conn, resolved_task_ref).count_decisions_after(stored_created_at)

    lines: list[str] = []
    lines.append(f"Latest compaction: {latest.compaction_id}")
    lines.append(f"Turns {latest.turn_range.start_turn}–{latest.turn_range.end_turn}")
    decision_ids = [decision.decision_id for decision in latest.decisions]
    lines.append(f"Decisions: {', '.join(decision_ids) if decision_ids else '(none)'}")
    lines.append(f"Findings fixed: {', '.join(latest.findings_fixed) if latest.findings_fixed else '(none)'}")
    lines.append(f"Tests verified: {', '.join(latest.tests_verified) if latest.tests_verified else '(none)'}")
    lines.append(f"Files touched: {', '.join(latest.files_touched) if latest.files_touched else '(none)'}")
    if newer_decisions > 0:
        lines.append(f"(compaction stale; {newer_decisions} decisions newer)")
    return "\n".join(lines)


def get_latest_compaction(task_ref: str | None = None) -> CompactionRecord | None:
    with _get_db_connection() as conn:
        resolved_task_ref = _resolve_task_ref(conn, task_ref)
        row = conn.execute(
            """
            SELECT structured_summary_json, tokens_saved_estimate, taxonomy_rev_id
            FROM session_compactions
            WHERE task_ref = ?
            ORDER BY created_at DESC, compaction_id DESC
            LIMIT 1
            """,
            (resolved_task_ref,),
        ).fetchone()
        if row is None:
            return None
        return _row_to_compaction_record(row)


def get_latest_compaction_for_session(
    task_ref: str | None,
    session_id: str,
) -> CompactionRecord | None:
    """Return the latest compaction usable as a predecessor for this Stop."""
    pending = _pending_stop_transcript.get()
    _pending_stop_transcript.set(None)
    try:
        with _get_db_connection() as conn:
            resolved_task_ref = _resolve_task_ref(conn, task_ref)
            row = _CompactionQueries(conn, resolved_task_ref).latest_for_session(session_id)
            if row is None:
                return None
            latest = _row_to_compaction_record(row)

        if pending is None or (transcript := pending.transcript()) is None:
            return latest
        previous = _read_transcript_source(row)
        if previous is None:
            # A legacy row has no absolute cursor. Its ordinal is usable only
            # when the current reader still has the head of the transcript.
            return None if transcript.window.start_byte else latest
        if not transcript.window.continues(previous, pending.source, max_bytes=pending.max_bytes):
            return None
        if _uses_jsonl_turn_accounting(transcript):
            window = transcript.window.after(previous.end_byte)
            lines = [line for _, line in _iter_jsonl_turn_records(window.text)]
            transcript.unread = _StopHookTranscript(window, "".join(lines))
            transcript.end_turn = latest.summary.turn_range.end_turn + len(lines)
        return latest
    finally:
        if pending is not None:
            pending.close()


def _load_latest_compaction_summary(
    conn: sqlite3.Connection,
    resolved_task_ref: str,
) -> tuple[StructuredSummary, int] | None:
    row = conn.execute(
        """
        SELECT structured_summary_json, created_at
        FROM session_compactions
        WHERE task_ref = ?
        ORDER BY created_at DESC, compaction_id DESC
        LIMIT 1
        """,
        (resolved_task_ref,),
    ).fetchone()
    if row is None:
        return None
    latest = StructuredSummary.model_validate_json(str(row["structured_summary_json"]))
    stored_created_at = datetime.strptime(str(row["created_at"]), "%Y-%m-%d %H:%M:%S").replace(tzinfo=UTC)
    newer_decisions = _CompactionQueries(conn, resolved_task_ref).count_decisions_after(stored_created_at)
    return latest, newer_decisions


def _build_refresh_packet_body(
    latest: StructuredSummary,
    *,
    resolved_task_ref: str,
    dedupe_key: str,
    rendered: str | None,
    newer_decisions: int,
    advisory: dict[str, object] | None,
    semantic_reinjection: dict[str, object] | None = None,
) -> dict[str, object]:
    latest_json = latest.model_dump(mode="json")
    body: dict[str, object] = {
        "task_ref": resolved_task_ref,
        "compaction_id": latest.compaction_id,
        "created_at": latest_json.get("created_at"),
        "session_id": latest.session_id,
        "harness": latest.harness,
        "policy": "supersedes_prior_session_detail",
        "dedupe_key": dedupe_key,
        "rendered_cold_start": rendered,
        "stale": {
            "detected": newer_decisions > 0,
            "decisions_newer": newer_decisions,
        },
        "advisory": advisory,
    }
    if semantic_reinjection is not None:
        body["semantic_reinjection"] = semantic_reinjection
    return body


def extract_visible_texts_for_semantic_reinjection(
    state_data: Mapping[str, object],
) -> list[str]:
    """Collect nonblank objective, focus, and pending-action strings from handoff state."""
    active_raw = state_data.get("active")
    active = active_raw if isinstance(active_raw, dict) else {}
    texts: list[str] = []
    for key in ("objective", "focus"):
        value = str(active.get(key) or "").strip()
        if value:
            texts.append(value)
    pending_raw = state_data.get("actions_pending")
    if isinstance(pending_raw, list):
        for item in pending_raw:
            if not isinstance(item, dict):
                continue
            action = str(item.get("action") or "").strip()
            if action:
                texts.append(action)
    return texts


# Actionable remedies for embedding-provider degradation (implementation note S3 / AGT-08:
# a rejection must name its remedy). The runtime libs are a deliberate optional
# extra; when they are absent — or rows were written while the provider was
# broken — the skip payload names the exact repair instead of a bare ImportError.
EMBEDDINGS_INSTALL_HINT = (
    "embedding runtime libs absent: install the optional extra into the serving "
    "interpreter — at the workspace root of a WorkBay git checkout, run "
    "`uv sync --locked --all-packages --extra embeddings`, then serve handoff from that "
    "checkout's `.venv`; or `uv pip install 'numpy>=2.0.0,<3.0.0' 'onnxruntime>=1.20.0' "
    "'tokenizers>=0.20.0'` into the serving venv — then re-embed historical rows via "
    "`python -m workbay_handoff_mcp.scripts.backfill_concept_embeddings`."
)
EMBEDDINGS_BACKFILL_HINT = (
    "rows written while the embedding provider was unavailable stay unembedded; "
    "backfill them via `python -m workbay_handoff_mcp.scripts.backfill_concept_embeddings` "
    "(doctor facet embedding_backfill_coverage reports the gap)."
)


def _build_semantic_reinjection_for_refresh(
    conn: sqlite3.Connection,
    *,
    task_ref: str,
    compaction_id: str,
    visible_texts: Sequence[str],
    semantic_content_budget_chars: int,
) -> dict[str, object]:
    """Build typed semantic reinjection telemetry for the pull-path refresh packet."""
    try:
        from .embeddings.provider import EmbeddingArtifactError, embedding_unavailable_reason
        from .embeddings.reinjection import (
            ReinjectionConfig,
            SkipReason,
            build_semantic_reinjection_packet,
        )
        from .embeddings.retrieval import load_compaction_anchor
        from .embeddings.store import _resolve_provider
    except ImportError as exc:
        # The embeddings subpackage imports numpy et al.; an ImportError here means
        # the optional runtime is absent — a deps-missing condition, not an opaque error.
        return {
            "status": "degraded",
            "skip_reason": "deps_or_model_missing",
            "model_id": None,
            "chars_budget": max(0, semantic_content_budget_chars),
            "detail": str(exc),
            "remedy": EMBEDDINGS_INSTALL_HINT,
        }
    config = ReinjectionConfig.from_env()
    provider = _resolve_provider()
    # When no provider is constructible, distinguish env-off (disabled) from
    # unset artifact pins (unconfigured) instead of the generic provider_unavailable.
    provider_unavailable_reason = embedding_unavailable_reason() if provider is None else None
    persisted = (
        load_compaction_anchor(conn, task_ref=task_ref, provider=provider, compaction_id=compaction_id)
        if provider is not None
        else None
    )
    try:
        result = build_semantic_reinjection_packet(
            conn,
            task_ref=task_ref,
            provider=provider,
            persisted_anchor=persisted,
            visible_texts=list(visible_texts),
            semantic_content_budget_chars=semantic_content_budget_chars,
            config=config,
            provider_unavailable_reason=cast("SkipReason | None", provider_unavailable_reason),
        )
        return result.to_dict()
    except EmbeddingArtifactError as exc:
        # The runtime/model is configured but the deps or artifact are missing at
        # embed time — surface it as a deps-missing condition, not opaque "error".
        return {
            "status": "degraded",
            "skip_reason": "deps_or_model_missing",
            "model_id": getattr(provider, "model_id", None),
            "chars_budget": max(0, semantic_content_budget_chars),
            "detail": str(exc),
            "remedy": EMBEDDINGS_INSTALL_HINT,
        }
    except Exception as exc:  # noqa: BLE001 - fail-open on pull path
        return {
            "status": "degraded",
            "skip_reason": "error",
            "model_id": getattr(provider, "model_id", None),
            "chars_budget": max(0, semantic_content_budget_chars),
            "detail": str(exc),
        }


# A slow provider may outlive its caller; cap outstanding optional work rather
# than starting an unbounded number of orphaned threads on repeated resumes.
_RESUME_SEMANTIC_SLOT = BoundedSemaphore(1)
_RESUME_SEMANTIC_WAIT_SECONDS = 2.0


def _bounded_semantic_for_refresh(
    *,
    task_ref: str,
    compaction_id: str,
    visible_texts: Sequence[str],
    semantic_content_budget_chars: int | None,
) -> dict[str, object]:
    """Try optional semantic enrichment without allowing it to block resume."""
    if not _RESUME_SEMANTIC_SLOT.acquire(blocking=False):
        return {"status": "degraded", "skip_reason": "busy", "retry_tool": "semantic_reinjection_packet"}

    completion: Queue[dict[str, object]] = Queue(maxsize=1)
    context = copy_context()
    texts = tuple(visible_texts)

    def analyze() -> None:
        try:
            from .embeddings.reinjection import ReinjectionConfig

            budget = (
                semantic_content_budget_chars
                if semantic_content_budget_chars is not None
                else ReinjectionConfig.from_env().refresh_budget_chars
            )
            with _get_db_connection() as conn:
                result = _build_semantic_reinjection_for_refresh(
                    conn,
                    task_ref=task_ref,
                    compaction_id=compaction_id,
                    visible_texts=texts,
                    semantic_content_budget_chars=int(budget),
                )
            completion.put_nowait(result)
        except Exception as exc:  # noqa: BLE001 — optional analysis is a named degradation
            completion.put_nowait({"status": "degraded", "skip_reason": "error", "detail": str(exc)})
        finally:
            _RESUME_SEMANTIC_SLOT.release()

    try:
        Thread(target=context.run, args=(analyze,), daemon=True, name="workbay-resume-semantic").start()
    except Exception as exc:  # noqa: BLE001 — thread creation must not fail the baseline
        _RESUME_SEMANTIC_SLOT.release()
        return {"status": "degraded", "skip_reason": "error", "detail": str(exc)}

    try:
        return completion.get(timeout=_RESUME_SEMANTIC_WAIT_SECONDS)
    except Empty:
        return {"status": "degraded", "skip_reason": "timeout", "retry_tool": "semantic_reinjection_packet"}


def _relevant_lines_from_reinjection_payload(payload: dict[str, object]) -> list[str]:
    from .embeddings.reinjection import SelectedConcept, render_readable_relevant_lines

    selected_raw = payload.get("selected")
    if not isinstance(selected_raw, list) or not selected_raw:
        return []
    selected: list[SelectedConcept] = []
    for item in selected_raw:
        if not isinstance(item, dict):
            continue
        selected.append(
            SelectedConcept(
                kind=str(item.get("kind", "")),
                id=str(item.get("id", "")),
                label=str(item.get("label", "")),
                snippet=str(item.get("snippet", "")),
                score=float(item.get("score", 0.0)),
                emitted_chars=int(item.get("emitted_chars", 0)),
            )
        )
    return render_readable_relevant_lines(selected)


def _embeddings_mode_from_ledger() -> Literal["unspecified", "verified", "disabled"]:
    """Echo install-time embeddings capability from the bootstrap ledger (implementation note S5).

    Uses the same workspace root as the rest of the handoff runtime. Missing
    runtime / missing ledger / unknown value all read as ``unspecified`` —
    matching ``load_embeddings_mode`` rollback-safety so absence is expected
    under pre-flag installs.
    """
    try:
        from workbay_protocol.bootstrap import load_embeddings_mode

        from .runtime import get_runtime_config

        return load_embeddings_mode(get_runtime_config().workspace_root)
    except Exception:  # noqa: BLE001 - capability echo must never raise
        return "unspecified"


def _semantic_degrade_reason_from_skip(
    *,
    embeddings_mode: str,
    status: object,
    skip_reason: object,
) -> str | None:
    """Derive the native "flag when not available" signal (implementation note S5).

    Single-source with ``skip_reason``: non-null only when the operator
    installed ``--with-embeddings`` (``embeddings_mode == "verified"``) and
    semantic selection fell back to skip/degrade. Never invent a reason
    independent of the existing skip plumbing; under unspecified/disabled
    the field stays null (no behavior change).
    """
    if embeddings_mode != "verified":
        return None
    if status not in ("skipped", "degraded"):
        return None
    if not isinstance(skip_reason, str) or not skip_reason:
        return None
    return skip_reason


def semantic_reinjection_packet(
    task_ref: str | None = None,
    anchor_texts: list[str] | None = None,
    semantic_content_budget_chars: int | None = None,
) -> dict[str, object]:
    embeddings_mode = _embeddings_mode_from_ledger()
    try:
        from .embeddings.reinjection import (
            REFRESH_BUDGET_CHARS_MAX,
            REFRESH_BUDGET_CHARS_MIN,
            ReinjectionConfig,
        )
    except ImportError as exc:
        # 0128 S3: this top-level import used to crash the whole tool with a bare
        # `No module named 'numpy'` when the optional embeddings extra is absent
        # even though embedding.env is configured. Degrade with the same typed
        # shape as the refresh path and name the remedy (AGT-08).
        skip_reason = "deps_or_model_missing"
        status = "degraded"
        return {
            "ok": True,
            "task_ref": task_ref,
            "status": status,
            "skip_reason": skip_reason,
            "embeddings_mode": embeddings_mode,
            "semantic_degrade_reason": _semantic_degrade_reason_from_skip(
                embeddings_mode=embeddings_mode,
                status=status,
                skip_reason=skip_reason,
            ),
            "relevant_lines": [],
            "semantic_reinjection": {
                "status": status,
                "skip_reason": skip_reason,
                "detail": str(exc),
                "remedy": EMBEDDINGS_INSTALL_HINT,
            },
        }

    with _get_db_connection() as conn:
        resolved_task_ref = _resolve_task_ref(conn, task_ref)
        texts = [text.strip() for text in (anchor_texts or []) if isinstance(text, str) and text.strip()]
        loaded = _load_latest_compaction_summary(conn, resolved_task_ref)
        compaction_id = loaded[0].compaction_id if loaded is not None else ""
        # Clamp a caller-supplied override to the same bounds from_env enforces so
        # an explicit budget cannot bypass the contract ceiling.
        budget = (
            max(REFRESH_BUDGET_CHARS_MIN, min(REFRESH_BUDGET_CHARS_MAX, int(semantic_content_budget_chars)))
            if semantic_content_budget_chars is not None
            else ReinjectionConfig.from_env().refresh_budget_chars
        )
        reinjection = _build_semantic_reinjection_for_refresh(
            conn,
            task_ref=resolved_task_ref,
            compaction_id=compaction_id,
            visible_texts=texts,
            semantic_content_budget_chars=budget,
        )
        # 0128 S3: unembedded-backlog skips name the backfill repair (OBS-08 —
        # the skip must be distinguishable and actionable, not just labeled).
        if reinjection.get("skip_reason") == "no_embeddings" and "remedy" not in reinjection:
            reinjection["remedy"] = EMBEDDINGS_BACKFILL_HINT
        status = reinjection.get("status")
        skip_reason = reinjection.get("skip_reason")
        return {
            "ok": True,
            "task_ref": resolved_task_ref,
            "status": status,
            "skip_reason": skip_reason,
            "embeddings_mode": embeddings_mode,
            "semantic_degrade_reason": _semantic_degrade_reason_from_skip(
                embeddings_mode=embeddings_mode,
                status=status,
                skip_reason=skip_reason,
            ),
            "relevant_lines": _relevant_lines_from_reinjection_payload(reinjection),
            "semantic_reinjection": reinjection,
        }


def build_context_refresh_packet(
    task_ref: str | None = None,
    *,
    last_injected_compaction_id: str | None = None,
    advisory: dict[str, object] | None = None,
    visible_texts: Sequence[str] | None = None,
    semantic_content_budget_chars: int | None = None,
) -> dict[str, object]:
    """Build a refresh packet; semantic enrichment has a bounded wait for every caller."""
    with _get_db_connection() as conn:
        resolved_task_ref = _resolve_task_ref(conn, task_ref)
        loaded = _load_latest_compaction_summary(conn, resolved_task_ref)
        if loaded is None:
            return {
                "available": False,
                "reason": "no_compaction",
                "dedupe_key": None,
                "packet": None,
            }
        latest, newer_decisions = loaded

        dedupe_key = latest.compaction_id
        if last_injected_compaction_id is not None and last_injected_compaction_id.strip() == latest.compaction_id:
            return {
                "available": False,
                "reason": "already_injected",
                "dedupe_key": dedupe_key,
                "packet": None,
            }

        semantic_reinjection: dict[str, object] | None = None
        if visible_texts is not None:
            semantic_reinjection = _bounded_semantic_for_refresh(
                task_ref=resolved_task_ref,
                compaction_id=latest.compaction_id,
                visible_texts=visible_texts,
                semantic_content_budget_chars=semantic_content_budget_chars,
            )

        rendered = render_cold_start_compaction(task_ref=resolved_task_ref)
        packet = _build_refresh_packet_body(
            latest,
            resolved_task_ref=resolved_task_ref,
            dedupe_key=dedupe_key,
            rendered=rendered,
            newer_decisions=newer_decisions,
            advisory=advisory,
            semantic_reinjection=semantic_reinjection,
        )
        # [OBS-08] measure-only packet size + frequency row. Do not tune
        # reinjection thresholds from these counters yet (T19).
        packet_bytes = len(json.dumps(packet, separators=(",", ":")))
        try:
            record_session_reinjection(
                conn,
                session_id=str(latest.session_id or "context_refresh"),
                harness=str(latest.harness),
                task_ref=resolved_task_ref,
                compaction_id=latest.compaction_id,
                source="context_refresh_packet",
                emitted_chars=packet_bytes,
                arm="observability",
                semantic_detail={
                    "kind": "packet_size_metric",
                    "packet_bytes": packet_bytes,
                    "available": True,
                },
            )
            conn.commit()
        except Exception:  # noqa: BLE001 — observability must never fail the read path
            try:
                conn.rollback()
            except Exception:  # noqa: BLE001
                pass
        return {
            "available": True,
            "reason": "new_packet",
            "dedupe_key": dedupe_key,
            "packet": packet,
            "metrics": {
                "packet_bytes": packet_bytes,
                "source": "context_refresh_packet",
            },
        }


def _skip_advisory(warnings: list[str]) -> dict:
    return CompactionAdvisory(warnings=warnings).model_dump(mode="json")


def _disabled_advisory(
    source: DisabledSource,
    *,
    warnings: list[str],
    harness: str | None,
    transcript_path: str | None,
    transcript_source: str | None,
    transcript_truncated: bool,
    contract_source: dict | None = None,
) -> dict:
    """Build the advisory envelope returned when the resolver short-circuits.

    Threshold/observed math is skipped entirely (the resolver short-circuits
    *before* any comparison). The harness/transcript fields remain present
    for traceability so callers can still see what the advisory would have
    measured if it had run.
    """
    return CompactionAdvisory(
        harness=harness,
        transcript=CompactionAdvisoryTranscript(path=transcript_path, source=transcript_source),
        transcript_truncated=transcript_truncated,
        contract_source=contract_source,
        disabled=True,
        disabled_source=source,
        warnings=warnings,
    ).model_dump(mode="json")


def _glob_matches_for_harness(rule: TranscriptDiscoveryRule) -> list[Path]:
    expanded = Path(rule.fallback_glob).expanduser()
    if expanded.is_absolute():
        candidates = list(Path(expanded.anchor or "/").glob(str(expanded.relative_to(expanded.anchor))))
    else:
        candidates = list(Path.cwd().glob(str(expanded)))
    return sorted(candidates, key=lambda p: p.stat().st_mtime if p.exists() else 0, reverse=True)


def _detect_harness_from_fallback_glob(
    contract: CompactionContract,
) -> CompactionContractHarness | None:
    """Resolve harness via fallback_glob when env vars are unset.

    internal follow-up: internal documents transcript discovery as env-var
    first, fallback_glob second. When exactly one harness produces matches on
    disk, use it; ambiguous or empty results remain unresolved.
    """

    matches: list[CompactionContractHarness] = []
    for harness_name, rule in contract.transcript_discovery.items():
        if _glob_matches_for_harness(rule):
            matches.append(normalize_compaction_harness(harness_name))
    if len(matches) == 1:
        return matches[0]
    return None


def _discover_agy_brain_transcripts(
    *,
    home: Path | None = None,
    env: Mapping[str, str] | None = None,
) -> list[Path]:
    """Discover standalone ``agy-cli`` transcripts from brain log directories."""
    source_env = env if env is not None else os.environ
    resolved_home = home if home is not None else Path(source_env.get("HOME") or Path.home())
    search_roots: list[Path] = []
    app_data_raw = source_env.get("ANTIGRAVITY_APP_DATA_DIR", "").strip()
    if app_data_raw:
        search_roots.append(Path(app_data_raw).expanduser())
    search_roots.append(resolved_home / ".agy" / "antigravity-cli")
    # External agy binary default app-data log location (read-only filesystem fallback).
    search_roots.append(resolved_home / ".gemini" / "antigravity-cli")

    candidates: list[Path] = []
    seen: set[Path] = set()
    for root in search_roots:
        brain_dir = root / "brain"
        if not brain_dir.is_dir():
            continue
        for match in brain_dir.glob("*/.system_generated/logs/transcript*.jsonl"):
            if not match.is_file():
                continue
            resolved = match.resolve()
            if resolved in seen:
                continue
            seen.add(resolved)
            candidates.append(match)
    return sorted(
        candidates,
        key=lambda p: (p.stat().st_mtime if p.exists() else 0, p.name == "transcript_full.jsonl"),
        reverse=True,
    )


def _resolve_transcript(
    contract: CompactionContract,
    harness: str | None,
    env: Mapping[str, str],
    *,
    transcript_path: str | Path | None = None,
) -> tuple[str | None, str | None, str | None]:
    """Return (path, source, warning) for the resolved transcript."""
    if transcript_path is not None and str(transcript_path).strip():
        candidate = Path(transcript_path).expanduser()
        if candidate.exists():
            return str(candidate), "explicit", None
        return (
            None,
            None,
            f"explicit transcript path does not exist: {candidate}",
        )

    if harness is None:
        return None, None, None
    normalized_harness = harness
    try:
        normalized_harness = normalize_compaction_harness(harness)
    except ValueError:
        pass

    if normalized_harness not in contract.transcript_discovery:
        if normalized_harness == "agy-cli":
            env_value = env.get("AGY_SESSION_TRANSCRIPT_PATH", "").strip()
            if env_value:
                candidate = Path(env_value).expanduser()
                if candidate.exists():
                    return str(candidate), "env_var", None
                return (
                    None,
                    None,
                    f"transcript path from AGY_SESSION_TRANSCRIPT_PATH does not exist: {candidate}",
                )
            matches = _discover_agy_brain_transcripts(env=env)
            if matches:
                return str(matches[0]), "fallback_glob", None
            return (
                None,
                None,
                "no transcript found for harness 'agy-cli' (env AGY_SESSION_TRANSCRIPT_PATH unset, brain log fallback had no matches)",
            )
        return None, None, None
    rule = contract.transcript_discovery[normalized_harness]
    env_value = env.get(rule.env_var, "").strip()
    if env_value:
        candidate = Path(env_value).expanduser()
        if candidate.exists():
            return str(candidate), "env_var", None
        return (
            None,
            None,
            f"transcript path from {rule.env_var} does not exist: {candidate}",
        )

    matches = _glob_matches_for_harness(rule)
    if matches:
        return str(matches[0]), "fallback_glob", None
    if normalized_harness == "agy-cli":
        brain_matches = _discover_agy_brain_transcripts(env=env)
        if brain_matches:
            return str(brain_matches[0]), "fallback_glob", None
    return (
        None,
        None,
        f"no transcript found for harness {normalized_harness!r} (env {rule.env_var} unset, fallback_glob had no matches)",
    )


def _build_drift_warning(contract_source: Mapping[str, object]) -> str | None:
    drift = contract_source.get("drift")
    if not (isinstance(drift, dict) and drift.get("detected")):
        return None
    drift_thresholds = drift.get("thresholds") or {}
    parts: list[str] = []
    for key in ("tokens", "chars"):
        entry = drift_thresholds.get(key)
        if isinstance(entry, dict):
            parts.append(f"{key} resolved={entry.get('resolved')} package_reference={entry.get('package_reference')}")
    summary = "; ".join(parts) if parts else "thresholds differ"
    return f"compaction_contract_drift: resolved contract differs from package reference ({summary})"


def _resolve_harness_with_fallback(
    contract: CompactionContract,
    env: Mapping[str, str],
) -> tuple[CompactionContractHarness | None, list[str]]:
    resolution = detect_active_harness(contract, env=dict(env))
    harness = resolution.harness
    if harness is None:
        harness = _detect_harness_from_fallback_glob(contract)
    extra_warnings: list[str] = [] if harness is not None else list(resolution.warnings)
    return harness, extra_warnings


def _measure_transcript_chars(
    transcript_path: str | None,
    env: Mapping[str, str],
    warnings: list[str],
) -> tuple[int | None, bool]:
    if transcript_path is None:
        return None, False
    max_bytes = DEFAULT_MAX_TRANSCRIPT_BYTES
    if raw_limit := env.get(_MAX_TRANSCRIPT_BYTES_ENV):
        try:
            max_bytes = CompactionSettings.model_validate({"max_transcript_bytes": raw_limit}).max_transcript_bytes
        except ValueError:
            warnings.append(f"invalid {_MAX_TRANSCRIPT_BYTES_ENV}; using {max_bytes} bytes")
    try:
        with Path(transcript_path).open("rb") as source:
            window = _read_transcript_window(source, max_bytes)
        text, omitted_bytes = window.text, window.start_byte
    except OSError as exc:
        warnings.append(f"unreadable transcript at {transcript_path}: {exc}")
        return None, False
    if omitted_bytes:
        warnings.append(f"transcript_truncated: {omitted_bytes} bytes omitted before counting characters")
    return len(text), bool(omitted_bytes)


@dataclass(frozen=True)
class _CompactionAdvisoryPrecomputed:
    """Workspace/env-derived advisory inputs reusable across task rows."""

    workspace_root: Path
    key: tuple[Path, _CompactionContractCacheKey, tuple[tuple[str, str], ...]] | None
    contract_source: dict | None = None
    effective: EffectiveThresholds | None = None
    harness: CompactionContractHarness | None = None
    transcript_path: str | None = None
    transcript_source: str | None = None
    transcript_truncated: bool = False
    observed_chars: int | None = None
    warnings: tuple[str, ...] = ()
    skip_warning: str | None = None


def _compaction_advisory_env_key(
    contract: CompactionContract,
    env: Mapping[str, str],
) -> tuple[tuple[str, str], ...]:
    """Fingerprint env values consumed by invariant advisory resolution."""

    names = {
        "WORKBAY_HANDOFF_COMPACTION_THRESHOLD_TOKENS",
        "WORKBAY_HANDOFF_COMPACTION_THRESHOLD_CHARS",
        _MAX_TRANSCRIPT_BYTES_ENV,
        *(rule.env_var for rule in contract.transcript_discovery.values()),
    }
    values = [(name, env.get(name, "")) for name in sorted(names)]
    # ``Path.expanduser`` consults the process environment even when callers
    # supply an explicit advisory env mapping.
    values.append(("__process_home__", os.environ.get("HOME", "")))
    values.append(("__process_cwd__", str(Path.cwd().resolve())))
    return tuple(values)


def _precomputed_compaction_advisory_matches(
    precomputed: _CompactionAdvisoryPrecomputed,
    *,
    workspace_root: str | Path,
    env: Mapping[str, str],
) -> bool:
    """Check that a caller-supplied invariant bundle still matches its inputs."""

    requested_root = Path(workspace_root).expanduser().resolve()
    if requested_root != precomputed.workspace_root:
        return False
    if precomputed.key is None:
        return precomputed.skip_warning is not None
    root, contract_key, env_key = precomputed.key
    if requested_root != root:
        return False
    try:
        if _compaction_contract_cache_key(root) != contract_key:
            return False
    except (FileNotFoundError, OSError):
        return False
    current_env_values: list[tuple[str, str]] = []
    for name, _ in env_key:
        if name == "__process_home__":
            value = os.environ.get("HOME", "")
        elif name == "__process_cwd__":
            value = str(Path.cwd().resolve())
        else:
            value = env.get(name, "")
        current_env_values.append((name, value))
    return tuple(current_env_values) == env_key


def _precompute_compaction_advisory(
    *,
    workspace_root: str | Path,
    env: Mapping[str, str] | None = None,
) -> _CompactionAdvisoryPrecomputed:
    """Resolve all workspace/env advisory inputs once for a task collection."""

    source_env: Mapping[str, str] = env if env is not None else os.environ
    resolved_root = Path(workspace_root).expanduser().resolve()
    try:
        contract, contract_key = _load_compaction_contract_memoized(resolved_root)
    except FileNotFoundError as exc:
        return _CompactionAdvisoryPrecomputed(
            workspace_root=resolved_root,
            key=None,
            skip_warning=f"missing compaction contract: {exc}",
        )
    except (ValueError, OSError) as exc:
        return _CompactionAdvisoryPrecomputed(
            workspace_root=resolved_root,
            key=None,
            skip_warning=f"unreadable compaction contract: {exc}",
        )

    invariant_key = (
        resolved_root,
        contract_key,
        _compaction_advisory_env_key(contract, source_env),
    )
    warnings: list[str] = []
    contract_source = build_contract_source_report(contract, workspace_root=resolved_root).model_dump(mode="json")
    drift_warning = _build_drift_warning(contract_source)
    if drift_warning is not None:
        warnings.append(drift_warning)

    harness, harness_warnings = _resolve_harness_with_fallback(contract, source_env)
    warnings.extend(harness_warnings)
    transcript_path, transcript_source, transcript_warning = _resolve_transcript(contract, harness, source_env)
    if transcript_warning:
        warnings.append(transcript_warning)

    observed_chars, transcript_truncated = _measure_transcript_chars(transcript_path, source_env, warnings)

    effective = resolve_effective_thresholds(
        contract,
        env=source_env,
        workspace_root=resolved_root,
    )
    return _CompactionAdvisoryPrecomputed(
        workspace_root=resolved_root,
        key=invariant_key,
        contract_source=contract_source,
        effective=effective,
        harness=harness,
        transcript_path=transcript_path,
        transcript_source=transcript_source,
        transcript_truncated=transcript_truncated,
        observed_chars=observed_chars,
        warnings=tuple(warnings),
    )


def evaluate_economic_compaction_advisory(
    *,
    current_context_tokens: int,
    projected_post_compact_tokens: int,
    expected_remaining_turns: int,
    subtask_boundary: bool = True,
    hard_threshold_tokens: int | None = None,
) -> CompactionGateDecision:
    """Evaluate a potential cache rewrite using the shared economic gate."""
    threshold_override = {} if hard_threshold_tokens is None else {"hard_threshold_tokens": hard_threshold_tokens}
    return evaluate_compaction_gate(
        CompactionGateInput(
            current_context_tokens=current_context_tokens,
            projected_post_compact_tokens=projected_post_compact_tokens,
            expected_remaining_turns=expected_remaining_turns,
            subtask_boundary=subtask_boundary,
            **threshold_override,
        )
    )


def apply_tool_output_elision(
    entries: Iterable[tuple[str, str, int]],
    *,
    current_turn: int,
    store_dir: Path,
    policy: ElisionPolicy | None = None,
) -> list[tuple[str, str, int]]:
    """Preserve entry order and replace elided content with a handle and excerpt."""
    policy = ElisionPolicy() if policy is None else policy
    projected_entries = []
    for tool_name, content, created_turn in entries:
        output = elide_tool_output(
            content,
            tool_name=tool_name,
            created_turn=created_turn,
            current_turn=current_turn,
            policy=policy,
            store_dir=store_dir,
        )
        projected_content = output if isinstance(output, str) else output[1]
        projected_entries.append((tool_name, projected_content, created_turn))
    return projected_entries


def rehydrate_elided_output(
    handle_id: str,
    *,
    store_dir: Path,
    offset_bytes: int = 0,
    limit_bytes: int = 8192,
) -> bytes:
    """Read an exact byte range from a stored tool output."""
    return rehydrate_tool_output(handle_id, store_dir=store_dir, offset_bytes=offset_bytes, limit_bytes=limit_bytes)


def reduce_and_verify_test_log(
    raw_log: str,
    *,
    exit_code: int,
    candidate_summary: str | None = None,
    max_bytes: int = 4096,
) -> VerifiedTestLogReduction:
    """Accept a verified candidate or verify a deterministic reduction.

    The deterministic reducer may exceed its byte budget to preserve evidence.
    """
    source: Literal["candidate", "deterministic_fallback"] = "candidate"
    summary = candidate_summary
    verification = (
        verify_log_summary(raw_log, exit_code=exit_code, candidate_summary=summary) if summary is not None else None
    )
    candidate_rejection = None
    if summary is None or verification is None or not verification.accepted:
        candidate_rejection = verification
        source = "deterministic_fallback"
        summary = reduce_log_deterministic(raw_log, exit_code=exit_code, max_bytes=max_bytes)
        verification = verify_log_summary(raw_log, exit_code=exit_code, candidate_summary=summary)

    result: VerifiedTestLogReduction = {
        "summary": summary,
        "verified": verification.accepted,
        "source": source,
        "missing_failed_tests": verification.missing_failed_tests,
        "missing_locations": verification.missing_locations,
        "exit_code_preserved": verification.exit_code_preserved,
    }
    if candidate_rejection is not None:
        result["candidate_rejection"] = candidate_rejection.model_dump(exclude={"accepted"})
    return result


def compute_compaction_advisory(
    *,
    workspace_root: str | Path,
    task_ref: str,
    env: Mapping[str, str] | None = None,
    precomputed: _CompactionAdvisoryPrecomputed | None = None,
    projected_post_compact_tokens: int | None = None,
    expected_remaining_turns: int | None = None,
    subtask_boundary: bool = True,
    current_context_tokens: int | None = None,
) -> dict:
    """internal — contract-driven compaction advisory evaluator.

    Returns the canonical advisory envelope documented in the internal
    task plan (`recommended`, `thresholds`, `observed`, `harness`,
    `transcript`, `latest_compaction_id`, `warnings`).

    The automatic advisory uses the latest measured prompt size and
    estimates one remaining turn by default. Its default
    post-compaction estimate uses the prior serialized summary with a floor
    of the prose retention budget (four characters per token). A complete
    caller forecast controls the recommendation. With defaulted forecasts,
    the legacy usage and character thresholds can also recommend compaction.
    """

    source_env: Mapping[str, str] = env if env is not None else os.environ
    invariant = precomputed
    if invariant is None or not _precomputed_compaction_advisory_matches(
        invariant,
        workspace_root=workspace_root,
        env=source_env,
    ):
        invariant = _precompute_compaction_advisory(workspace_root=workspace_root, env=source_env)
    if invariant.skip_warning is not None:
        return _skip_advisory([invariant.skip_warning])

    contract_source = invariant.contract_source
    effective = invariant.effective
    if contract_source is None or effective is None:  # pragma: no cover - constructor invariant
        return _skip_advisory(["unreadable compaction advisory precomputed inputs"])
    warnings = list(invariant.warnings)
    harness = invariant.harness
    transcript_path = invariant.transcript_path
    transcript_source = invariant.transcript_source
    observed_chars = invariant.observed_chars

    latest = get_latest_compaction(task_ref=task_ref)
    latest_id = latest.summary.compaction_id if latest else None
    since = latest.summary.created_at if latest else None

    supplied_forecast = projected_post_compact_tokens is not None or expected_remaining_turns is not None
    complete_forecast = projected_post_compact_tokens is not None and expected_remaining_turns is not None
    with _get_db_connection() as conn:
        disabled, disabled_source = resolve_compaction_disabled(env=source_env, conn=conn, task_ref=task_ref)
        if disabled and disabled_source is not None:
            return _disabled_advisory(
                disabled_source,
                warnings=warnings,
                harness=harness,
                transcript_path=transcript_path,
                transcript_source=transcript_source,
                transcript_truncated=invariant.transcript_truncated,
                contract_source=contract_source,
            )
        queries = _CompactionQueries(conn, task_ref)
        observed_tokens = queries.observed_token_total(since)
        if current_context_tokens is None:
            if supplied_forecast:
                current_context_tokens = max(0, observed_tokens or 0)
            else:
                current_context_tokens = queries.latest_prompt_tokens(since) or 0

    warnings.extend(effective.warnings)
    if projected_post_compact_tokens is None:
        last_summary_chars = len(latest.summary.model_dump_json()) if latest else 0
        projected_post_compact_tokens = (max(last_summary_chars, PROSE_RESIDUAL_SOFT_LIMIT_CHARS) + 3) // 4
    if expected_remaining_turns is None:
        expected_remaining_turns = _DEFAULT_EXPECTED_REMAINING_TURNS
    economic_gate = evaluate_economic_compaction_advisory(
        current_context_tokens=current_context_tokens,
        projected_post_compact_tokens=projected_post_compact_tokens,
        expected_remaining_turns=expected_remaining_turns,
        subtask_boundary=subtask_boundary,
        hard_threshold_tokens=effective.tokens,
    )
    recommended = economic_gate.should_compact
    if not complete_forecast:
        if observed_tokens is not None and observed_tokens >= effective.tokens:
            recommended = True
        char_gate_eligible = latest_id is None or (observed_tokens is not None and observed_tokens > 0)
        if char_gate_eligible and observed_chars is not None and observed_chars >= effective.chars:
            recommended = True

    advisory = CompactionAdvisory(
        recommended=recommended,
        recommended_action="compaction(operation=record)" if recommended else None,
        thresholds=CompactionAdvisoryThresholds(tokens=effective.tokens, chars=effective.chars),
        thresholds_source=CompactionAdvisoryThresholdSources(
            tokens=effective.tokens_source,
            chars=effective.chars_source,
        ),
        observed=CompactionAdvisoryThresholds(tokens=observed_tokens, chars=observed_chars),
        harness=harness,
        transcript=CompactionAdvisoryTranscript(path=transcript_path, source=transcript_source),
        transcript_truncated=invariant.transcript_truncated,
        contract_source=contract_source,
        latest_compaction_id=latest_id,
        warnings=warnings,
    )
    payload = advisory.model_dump(mode="json")
    payload["economic_gate"] = economic_gate.model_dump(mode="json")
    # [OBS-08] record advisory size after serialisation so the metric is real-shape.
    payload["metrics"] = CompactionAdvisoryMetrics(
        advisory_bytes=len(json.dumps(payload, separators=(",", ":"))),
        observed_chars=observed_chars,
        observed_tokens=observed_tokens,
        recommended=recommended,
    ).model_dump(mode="json")
    return payload
