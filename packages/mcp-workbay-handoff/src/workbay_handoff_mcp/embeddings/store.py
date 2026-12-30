"""concept_embeddings store: embed-on-write + backfill over handoff concepts.

internal / storage-format GREEN. Canonical storage is a little-endian
int8 vector BLOB (1 byte/dim, dequant ``q / 127``) keyed by ``(entity_kind,
entity_id)``; re-embed is gated on ``(text_hash, model_id)`` so an unchanged
concept embedded by the same model is never re-embedded. Duplicate
``(text_hash, model_id)`` payloads are interned — one physical BLOB, empty
placeholders on sharer rows. Legacy float32 blobs (``dim * 4`` bytes) remain
readable and are rewritten in place without calling the provider. Embedding
runs best-effort *after* the concept row's own write has committed (see
:func:`embed_concept_best_effort`) — never inside the write transaction — so
provider absence or inference failure leaves the write path byte-identical to
today, and any gap is reconciled by the resumable backfill.

Prose-only corpus (implementation note S2 / [OBS-08]): reinjection embeds **task-memory
prose only** — findings, decisions, blockers, objectives/focus, and compaction
residuals. Code and path search belong to codemap, not embeddings.
``handoff_state.task_plan_path`` is dropped: it never resolves in reinjection
(``_REF_KINDS`` / ``_RESOLVER_SPECS``) and a filesystem path encodes nothing
cosine can use. Existing vectors of that kind are purged at DB open (idempotent
DELETE; no schema-version bump).

Numerical paths import NumPy lazily. Dry-run coverage needs only the stored
embedding metadata and blob bytes.
"""

from __future__ import annotations

import itertools
import json
import logging
import math
import os
import sqlite3
import threading
import time
from collections import Counter
from collections.abc import Callable, Iterable, Iterator, Mapping, Sequence
from contextlib import closing, contextmanager, nullcontext
from contextvars import ContextVar
from dataclasses import dataclass, field
from pathlib import Path
from typing import TYPE_CHECKING, Any, Literal, NotRequired, Protocol, TypedDict, cast, overload

from workbay_handoff_mcp.bounded_call import run_with_daemon_timeout
from workbay_handoff_mcp.config import EmbeddingConfigRootDeferred
from workbay_handoff_mcp.embeddings.health import (
    DEFAULT_STALE_AFTER_MS,
    embedding_policy_disabled,
    read_embed_health,
    record_anchor_backfill_health,
    utc_now_ms,
)
from workbay_handoff_mcp.embeddings.model_pin import (
    MODEL_ID,
    canonical_anchor_model_id,
    is_anchor_model_stamp,
    is_production_anchor,
)
from workbay_handoff_mcp.embeddings.provider import (
    EMBEDDING_DIM,
    ENV_API_KEY,
    ENV_API_TIMEOUT,
    ENV_ARENA_SHRINK,
    ENV_EMBEDDING_THREADS,
    ENV_MAX_ATTENTION_BYTES,
    ENV_MODEL,
    ENV_MODEL_SHA256,
    ENV_TOKENIZER,
    ENV_TOKENIZER_SHA256,
    ArtifactSpec,
    EmbeddingArtifactError,
    EmbeddingBatchOutcome,
    EmbeddingBudgetExceeded,
    EmbeddingProvider,
    _EmbeddingSpec,
    _provider_spec,
    embedding_unavailable_reason,
    resolve_embedding_env,
    truncate_embed_text,
)
from workbay_handoff_mcp.embeddings.scan import SourceConcept, _source_tables, iter_source_concepts
from workbay_handoff_mcp.embeddings.sources import (
    CONCEPT_BACKFILL_SOURCES as CONCEPT_BACKFILL_SOURCES,
)
from workbay_handoff_mcp.embeddings.sources import (
    CONCEPT_ENTITY_KINDS as CONCEPT_ENTITY_KINDS,
)
from workbay_handoff_mcp.embeddings.sources import (
    CONCEPT_SOURCES,
    archive_text_sql,
    read_source_row,
    retire_taxonomy_observations,
)
from workbay_handoff_mcp.embeddings.sources import source_key as _source_key
from workbay_handoff_mcp.embeddings.sources import source_row_eligibility_sql as source_row_eligibility_sql
from workbay_handoff_mcp.embeddings.vector_codec import (
    classify_coverage_row,
    deserialize_vector,
    is_compaction_anchor_blob,
    serialize_vector,
    text_hash,
)
from workbay_handoff_mcp.runtime import RuntimeNotConfiguredError, get_runtime_config
from workbay_handoff_mcp.shared_schema import (
    _EMBED_DIRTY_PENDING_SQL,
    HANDOFF_SQLITE_BUSY_TIMEOUT_MS,
    SchemaVersionMismatchError,
    _assert_schema_version_compatible,
    _compaction_anchor_health_schema_present,
    _compaction_anchor_stamp_schema_present,
    _fts5_module_missing,
    _get_db_connection,
    _has_column,
    _read_compaction_anchor_identity,
    _transfer_interned_embedding_payload,
    connect_handoff_db,
)
from workbay_handoff_mcp.sqlite_lock_errors import is_lock_contention_error

if TYPE_CHECKING:
    import numpy as np

_EMPTY_VECTOR_BLOB = b""

_log = logging.getLogger("workbay_handoff_mcp")

# ONNX inference measured 45.33s for 8192 chars and 51.46s for 4096 chars.
# A 5s on-write budget deliberately usually defers a real embed so an ordinary
# handoff write stays responsive; the existing resumable backfill can retry it.
DEFAULT_ONWRITE_EMBED_TIMEOUT_SECONDS = 5.0
ENV_ONWRITE_EMBED_TIMEOUT_SECONDS = "WORKBAY_HANDOFF_ONWRITE_EMBED_TIMEOUT_SECONDS"
DEFAULT_EMBED_LOAD_TIMEOUT_SECONDS = 60.0
ENV_EMBED_LOAD_TIMEOUT_SECONDS = "WORKBAY_HANDOFF_EMBED_LOAD_TIMEOUT_SECONDS"
ENV_EMBED_SIDECAR_DISABLED = "WORKBAY_EMBED_SIDECAR_DISABLED"

_LOOKUP_COVERAGE_SECONDS = 0.5
_LOOKUP_COVERAGE_BATCH_ROWS = 128
_LOOKUP_COVERAGE_PAGES = 4
# A write that bypasses the outbox is discovered at the next full census.
_IDLE_CENSUS_MAX_AGE_MS = 30 * 60 * 1000
_COVERAGE_BUSY_TIMEOUT_MS = 100
_RECONCILIATION_SOURCE_PAGE_ROWS = 128
_lookup_coverage = ContextVar("bounded_embedding_lookup_coverage", default=False)


@contextmanager
def bounded_lookup_coverage() -> Iterator[None]:
    """Apply the interactive coverage budget through the prior-work adapters."""
    token = _lookup_coverage.set(True)
    try:
        yield
    finally:
        _lookup_coverage.reset(token)


def _partial_reconcile_reason(exc: BaseException) -> Literal["timeout", "busy", "interrupted"] | None:
    if isinstance(exc, TimeoutError):
        return "timeout"
    if isinstance(exc, sqlite3.OperationalError):
        code = getattr(exc, "sqlite_errorcode", None)
        if code == sqlite3.SQLITE_INTERRUPT or (code is None and str(exc) == "interrupted"):
            return "interrupted"
        if is_lock_contention_error(exc) or _is_sqlite_lock_error(exc):
            return "busy"
    return None


def resolve_onwrite_embed_timeout_seconds() -> float:
    """Resolve the bounded on-write wait, rejecting unsafe environment values."""
    raw = os.environ.get(ENV_ONWRITE_EMBED_TIMEOUT_SECONDS)
    if raw is None:
        return DEFAULT_ONWRITE_EMBED_TIMEOUT_SECONDS
    try:
        value = float(raw)
    except (TypeError, ValueError) as exc:
        raise ValueError(f"{ENV_ONWRITE_EMBED_TIMEOUT_SECONDS} must be a finite positive number, got {raw!r}") from exc
    if not math.isfinite(value) or value <= 0.0:
        raise ValueError(f"{ENV_ONWRITE_EMBED_TIMEOUT_SECONDS} must be a finite positive number, got {raw!r}")
    return value


def resolve_embed_load_timeout_seconds() -> float:
    """Resolve the bounded cold-model load budget, rejecting unsafe overrides."""
    raw = os.environ.get(ENV_EMBED_LOAD_TIMEOUT_SECONDS)
    if raw is None:
        return DEFAULT_EMBED_LOAD_TIMEOUT_SECONDS
    try:
        value = float(raw)
    except (TypeError, ValueError) as exc:
        raise ValueError(f"{ENV_EMBED_LOAD_TIMEOUT_SECONDS} must be a finite positive number, got {raw!r}") from exc
    if not math.isfinite(value) or value <= 0.0:
        raise ValueError(f"{ENV_EMBED_LOAD_TIMEOUT_SECONDS} must be a finite positive number, got {raw!r}")
    return value


# Interned sharer whose owner BLOB is gone ([OBS-08]). Ranking used to skip
# silently; the counter is the census that skip hid.
interned_payload_missing_owner_count = 0
_interned_payload_lock = threading.Lock()

# Observable anchor outcomes (Canon v0.27.1 [OBS-08], Observability Engineering, ch. 18).
# Counters distinguish "no anchor needed" from "anchor failed N times".
AnchorTargetError = Literal["policy_disabled", "revision_changed"]
AnchorStoreOutcome = Literal[
    "stored", "skipped_no_provider", "skipped_empty", "row_changed", "failed", AnchorTargetError
]

_ANCHOR_STORE_COUNTS: dict[str, int] = {
    "stored": 0,
    "skipped_no_provider": 0,
    "skipped_empty": 0,
    "row_changed": 0,
    "policy_disabled": 0,
    "revision_changed": 0,
    "failed": 0,
}

# Process-local counters for embed_concept_best_effort outcomes ([ARCH-13],
# [OBS-08] F-HB-05). Mirror anchor counters so provider-absent vs empty-text
# vs deferred/failed is distinguishable without re-reading agent_errors.
_CONCEPT_EMBED_COUNTS: dict[str, int] = {
    "stored": 0,
    "skipped": 0,
    "skipped_no_provider": 0,
    "skipped_empty": 0,
    "deferred": 0,
    "embedding_deferred": 0,
    "failed": 0,
}


class SupportsEmbed(Protocol):
    """The embedding and index surface shared by production providers and fakes.

    Provider resolution keys on the configured revision. Callers can still
    supply providers with only this surface. Artifact verification uses the
    separate ``VerifyArtifacts`` protocol.
    """

    @property
    def dim(self) -> int: ...

    @property
    def model_id(self) -> str: ...

    def embed(self, texts: list[str]) -> np.ndarray: ...


class VerifyArtifacts(Protocol):
    """Cheap hash-only artifact check used by the backfill CLI and doctor."""

    def verify_artifacts(self) -> None: ...


def _note_missing_interned_owner(text_hash: str, model_id: str) -> None:
    global interned_payload_missing_owner_count
    with _interned_payload_lock:
        interned_payload_missing_owner_count += 1
    _log.warning(
        "interned embedding payload owner missing for text_hash=%s model_id=%s; dropping row from ranking [OBS-08]",
        text_hash,
        model_id,
    )


def prefetch_owned_vector_blobs(
    conn: sqlite3.Connection,
    keys: Iterable[tuple[str, str]],
    *,
    expected_dim: int | None = None,
) -> dict[tuple[str, str], bytes]:
    """Resolve interned payloads keyed by ``(text_hash, model_id)``.

    Ranking used to call :func:`resolve_vector_blob` per empty row (N+1). The
    lookup matches the exact ``(text_hash, model_id)`` pairs, so rows of other
    models never reach Python, and the row-value IN list is split to the
    connection's bound-variable limit: one IN over every interned hash raised
    "too many SQL variables" above 32,766 distinct hashes (finding 32527).
    """
    from .scan import max_in_list_items, split_for_in_list, values_placeholders

    unique = list(dict.fromkeys((str(text_hash_value), str(model_id)) for text_hash_value, model_id in keys))
    owned: dict[tuple[str, str], bytes] = {}
    parts = split_for_in_list(unique, max_in_list_items(conn, arity=2))
    dimension_sql = "AND dim = ?" if expected_dim is not None else ""
    dimension_params = () if expected_dim is None else (expected_dim,)
    for part in cast(Iterable[Sequence[tuple[str, str]]], parts):
        rows = conn.execute(
            f"""
            WITH wanted(hash, model) AS ({values_placeholders(len(part), 2)})
            SELECT text_hash, model_id, vector
            FROM wanted CROSS JOIN concept_embeddings
            WHERE text_hash = wanted.hash AND model_id = wanted.model
              AND LENGTH(vector) > 0 AND typeof(vector) = 'blob' AND LENGTH(vector) IN (dim, dim * 4) {dimension_sql}
            """,
            (*(value for pair in part for value in pair), *dimension_params),
        ).fetchall()
        for text_hash_value, model_id, vector in rows:
            key = (str(text_hash_value), str(model_id))
            if key not in owned and vector is not None:
                owned[key] = bytes(vector)
    return owned


def resolve_vector_blob(
    conn: sqlite3.Connection,
    blob: bytes | None,
    text_hash: str,
    model_id: str,
    *,
    owned_cache: dict[tuple[str, str], bytes] | None = None,
    expected_dim: int | None = None,
) -> bytes:
    """Return the physical payload for a row, following interned empty blobs."""
    data = bytes(blob or _EMPTY_VECTOR_BLOB)
    if data:
        return data
    key = (str(text_hash), str(model_id))
    if owned_cache is not None:
        cached = owned_cache.get(key, _EMPTY_VECTOR_BLOB)
        if not cached:
            _note_missing_interned_owner(text_hash, model_id)
        return cached
    dimension_sql = "AND dim = ?" if expected_dim is not None else ""
    dimension_params = () if expected_dim is None else (expected_dim,)
    row = conn.execute(
        f"""
        SELECT vector FROM concept_embeddings
        WHERE text_hash = ? AND model_id = ? AND length(vector) > 0 {dimension_sql}
        LIMIT 1
        """,
        (text_hash, model_id, *dimension_params),
    ).fetchone()
    if row is None or row[0] is None:
        _note_missing_interned_owner(text_hash, model_id)
        return _EMPTY_VECTOR_BLOB
    return bytes(row[0])


def _existing_hash_and_model(conn: sqlite3.Connection, entity_kind: str, entity_id: str) -> tuple[str, str] | None:
    row = conn.execute(
        "SELECT text_hash, model_id FROM concept_embeddings WHERE entity_kind = ? AND entity_id = ?",
        (entity_kind, entity_id),
    ).fetchone()
    if row is None:
        return None
    return (str(row[0]), str(row[1]))


def _interned_payload_dim(
    conn: sqlite3.Connection,
    new_hash: str,
    model_id: str,
    *,
    entity_kind: str,
    entity_id: str,
    expected_dim: int,
) -> int | None:
    """Return dim of an already-stored payload for ``(text_hash, model_id)``."""
    row = conn.execute(
        """
        SELECT dim FROM concept_embeddings
        WHERE text_hash = ? AND model_id = ? AND dim = ? AND length(vector) > 0
          AND length(vector) IN (dim, dim * 4)
          AND NOT (entity_kind = ? AND entity_id = ?)
        LIMIT 1
        """,
        (new_hash, model_id, expected_dim, entity_kind, entity_id),
    ).fetchone()
    if row is None:
        return None
    return int(row[0])


def _transfer_owned_payload(conn: sqlite3.Connection, entity_kind: str, entity_id: str) -> None:
    """If this row owns an interned payload, move it to a remaining sharer."""
    _transfer_interned_embedding_payload(conn, entity_kind, entity_id)


def _intern_duplicate_payloads(conn: sqlite3.Connection) -> None:
    """Keep one physical BLOB per ``(text_hash, model_id)``; empty the rest."""
    dupes = conn.execute(
        """
        SELECT text_hash, model_id
        FROM concept_embeddings
        GROUP BY text_hash, model_id
        HAVING COUNT(*) > 1
        """
    ).fetchall()
    for text_hash_value, model_id in dupes:
        rows = conn.execute(
            """
            SELECT entity_kind, entity_id, vector
            FROM concept_embeddings
            WHERE text_hash = ? AND model_id = ?
            ORDER BY LENGTH(vector) DESC, entity_kind, entity_id
            """,
            (str(text_hash_value), str(model_id)),
        ).fetchall()
        for index, (entity_kind, entity_id, blob) in enumerate(rows):
            if index == 0:
                continue
            if blob and len(blob) > 0:
                conn.execute(
                    """
                    UPDATE concept_embeddings
                    SET vector = ?
                    WHERE entity_kind = ? AND entity_id = ?
                    """,
                    (_EMPTY_VECTOR_BLOB, entity_kind, entity_id),
                )


def rewrite_legacy_float32_payloads(conn: sqlite3.Connection) -> int:
    """Requantize leftover ``dim * 4`` float32 blobs to int8 without a provider.

    Live rows were written as little-endian float32. Rewriting them from the
    stored bytes (never ``provider.embed``) is what reclaims the ~80 MB; a
    codec-only change on new writes would leave the existing corpus untouched.
    """
    rows = conn.execute(
        """
        SELECT entity_kind, entity_id, vector
        FROM concept_embeddings
        WHERE LENGTH(vector) = dim * 4
        """
    ).fetchall()
    rewritten = 0
    for entity_kind, entity_id, blob in rows:
        vec = deserialize_vector(bytes(blob))
        conn.execute(
            """
            UPDATE concept_embeddings
            SET vector = ?
            WHERE entity_kind = ? AND entity_id = ?
            """,
            (serialize_vector(vec), entity_kind, entity_id),
        )
        rewritten += 1
    _intern_duplicate_payloads(conn)
    return rewritten


def _upsert_concept_embedding_row(
    conn: sqlite3.Connection,
    *,
    entity_kind: str,
    entity_id: str,
    task_ref: str,
    new_hash: str,
    vector: np.ndarray | None,
    model_id: str,
    blob: bytes | None = None,
    dim: int | None = None,
) -> None:
    """Write one embedding row. No provider work ([ARCH-13], [RES-02]).

    Single copy of the concept_embeddings upsert SQL: both on-write
    :func:`store_concept_embedding` and the backfill flush path route here
    so schema changes cannot silently skew the two writers ([CON-18], [DRY]).

    When another row already holds a payload for ``(text_hash, model_id)`` the
    vector BLOB is interned as empty bytes so entity identity stays while the
    payload is stored once.
    """
    _transfer_owned_payload(conn, entity_kind, entity_id)
    if blob is None:
        if vector is None:
            raise ValueError("vector is required when blob is not provided")
        dim = int(vector.shape[0]) if dim is None else dim
        interned = _interned_payload_dim(
            conn, new_hash, model_id, entity_kind=entity_kind, entity_id=entity_id, expected_dim=dim
        )
        blob = _EMPTY_VECTOR_BLOB if interned is not None else serialize_vector(vector)
    elif dim is None:
        dim = int(vector.shape[0]) if vector is not None else EMBEDDING_DIM
    conn.execute(
        """
        INSERT INTO concept_embeddings
            (entity_kind, entity_id, task_ref, text_hash, dim, vector, model_id, created_at)
        VALUES (?, ?, ?, ?, ?, ?, ?, datetime('now'))
        ON CONFLICT(entity_kind, entity_id) DO UPDATE SET
            task_ref   = excluded.task_ref,
            text_hash  = excluded.text_hash,
            dim        = excluded.dim,
            vector     = excluded.vector,
            model_id   = excluded.model_id,
            created_at = excluded.created_at
        """,
        (entity_kind, entity_id, task_ref, new_hash, dim, blob, model_id),
    )
    _invalidate_coverage_checkpoint(conn)


def store_concept_embedding(
    conn: sqlite3.Connection,
    provider: SupportsEmbed,
    entity_kind: str,
    entity_id: object,
    task_ref: str,
    text: str | None,
    *,
    _target: SemanticTarget | None = None,
) -> str:
    """Embed and upsert one concept within ``conn`` (caller owns the transaction).

    Idempotent: returns ``"skipped"`` without calling ``provider.embed`` when a
    row for ``(entity_kind, entity_id)`` already carries the same text_hash and
    model_id. Returns ``"empty"`` for missing/blank text (no row written),
    ``"stored"`` when a vector was (re-)written. Duplicate text under a new
    entity key stores the payload once (intern) and does not re-embed.
    """
    entity_id = str(entity_id)
    if text is None or not text.strip():
        return "empty"
    new_hash = text_hash(text)
    model_id = provider.model_id if _target is None else _target.model_id
    dim = provider.dim if _target is None else _target.dim
    if _concept_vector_is_current(conn, entity_kind, entity_id, task_ref, new_hash, model_id, dim):
        return "skipped"
    intern_dim = _interned_payload_dim(
        conn, new_hash, model_id, entity_kind=entity_kind, entity_id=entity_id, expected_dim=dim
    )
    vector = None
    if intern_dim is None:
        vectors = _provider_embed_batch(
            provider,
            [truncate_embed_text(text)],
            timeout_seconds=resolve_onwrite_embed_timeout_seconds(),
        )
        if vectors.shape != (1, dim):
            raise RuntimeError(f"provider returned unexpected shape {vectors.shape} for {entity_kind}/{entity_id}")
        vector = vectors[0]
    if _target is not None:
        conn.execute("BEGIN IMMEDIATE")
    with conn if _target is not None else nullcontext():
        if _target is not None:
            if not _target.is_current() or not _source_matches(conn, entity_kind, entity_id, task_ref, new_hash):
                return "embedding_deferred"
            if (
                vector is None
                and _interned_payload_dim(
                    conn, new_hash, model_id, entity_kind=entity_kind, entity_id=entity_id, expected_dim=dim
                )
                is None
            ):
                # The pre-inference check saw an owner that has since disappeared.
                return "embedding_deferred"
        _upsert_concept_embedding_row(
            conn,
            entity_kind=entity_kind,
            entity_id=entity_id,
            task_ref=task_ref,
            new_hash=new_hash,
            vector=vector,
            model_id=model_id,
            blob=_EMPTY_VECTOR_BLOB if vector is None else None,
            dim=dim,
        )
    return "stored"


# --- provider resolution + after-commit hook -------------------------------


@dataclass(frozen=True)
class _ProviderCacheKey:
    route: Literal["sidecar", "inprocess", "empty", "unrecognized"]
    spec: _EmbeddingSpec | None = None
    revision: str | None = None
    state_dir: Path | None = None
    load_timeout_seconds: float | None = None
    scope: str | None = None
    options: tuple[str | int | float | None, ...] = field(default=(), repr=False)


# Retain only the latest configuration so earlier ONNX sessions can be released.
# A None key pins an explicit test override, including an override to None.
_PROVIDER_CACHE: list[tuple[_ProviderCacheKey | None, SupportsEmbed | None]] = []
_PROVIDER_CACHE_LOCK = threading.Lock()
_WARNED_INVALID_SIDECAR_FLAGS: set[str] = set()


def _provider_route(env: Mapping[str, str]) -> Literal["sidecar", "inprocess", "empty", "unrecognized"]:
    raw = env.get(ENV_EMBED_SIDECAR_DISABLED)
    if raw is None or raw == "0":
        return "sidecar"
    if raw.casefold() in ("1", "true", "yes"):
        return "inprocess"
    return "unrecognized" if raw else "empty"


@dataclass(frozen=True)
class SemanticTarget:
    model_id: str
    dim: int
    revision: str | None
    unconfigured: bool = False
    provider: SupportsEmbed | None = field(default=None, compare=False, repr=False)

    @property
    def model_revision(self) -> str | None:
        return self.revision

    def is_current(self, *, env: Mapping[str, str] | None = None) -> bool:
        """Re-evaluate the policy, requested revision and provider at publication."""
        return self == semantic_target(self.provider, env=env)


def semantic_target(provider: SupportsEmbed | None, *, env: Mapping[str, str] | None = None) -> SemanticTarget | None:
    """Capture the enabled index contract without loading, pinging or inferring."""
    try:
        environment = resolve_embedding_env(env)
    except EmbeddingConfigRootDeferred:
        # The pin's owning worktree is unknown. Leave the work pending so the
        # next lock-free pass can discover the root and verify the target.
        return None
    if embedding_policy_disabled(environment) or _provider_route(environment) in ("empty", "unrecognized"):
        return None
    try:
        spec = _provider_spec(environment)
        configured = SemanticTarget(spec.model_id, spec.dim, spec.revision) if spec is not None else None
        if provider is None:
            return configured
        # Library callers can explicitly supply a provider on an unconfigured
        # workspace. Preserve that contract only while it stays unconfigured.
        if configured is None:
            return SemanticTarget(
                provider.model_id, provider.dim, getattr(provider, "model_revision", None), True, provider
            )
        if provider.dim != configured.dim or canonical_anchor_model_id(provider) != canonical_anchor_model_id(
            configured
        ):
            return None
        return SemanticTarget(configured.model_id, configured.dim, configured.revision, provider=provider)
    except (ValueError, OSError):
        return None


def resolve_embedding_model_id(env: Mapping[str, str] | None = None) -> str:
    """Read the configured index identity without constructing or warming a provider."""
    if env is None:
        with _PROVIDER_CACHE_LOCK:
            if _PROVIDER_CACHE and _PROVIDER_CACHE[0][0] is None:
                override = _PROVIDER_CACHE[0][1]
                return override.model_id if override is not None else MODEL_ID
        env = resolve_embedding_env()
    if _provider_route(env) in ("empty", "unrecognized"):
        return MODEL_ID
    try:
        spec = _provider_spec(env)
        return spec.model_id if spec is not None else MODEL_ID
    except ValueError:
        return MODEL_ID


def _numeric_cache_option(raw: str | None, parse: Callable[[str], int | float]) -> str | int | float | None:
    token = (raw or "").strip()
    if not token:
        return None
    try:
        value = parse(token)
    except ValueError:
        return token
    if isinstance(value, float) and not math.isfinite(value):
        return token
    return value


def _provider_cache_key(env: Mapping[str, str]) -> _ProviderCacheKey:
    route = _provider_route(env)
    if route in ("empty", "unrecognized"):
        return _ProviderCacheKey(route)

    spec = _provider_spec(env)
    if spec is None:
        return _ProviderCacheKey(route)
    if not isinstance(spec, ArtifactSpec):
        # The HTTP client has no local model to share and must see the current credentials and deadline.
        return _ProviderCacheKey(
            "inprocess",
            spec,
            spec.revision,
            options=(env.get(ENV_API_KEY, "").strip(), _numeric_cache_option(env.get(ENV_API_TIMEOUT), float)),
        )
    try:
        revision = spec.revision
    except ValueError:
        return _ProviderCacheKey(route, spec)

    options = (
        _numeric_cache_option(env.get(ENV_EMBEDDING_THREADS), int),
        _numeric_cache_option(env.get(ENV_MAX_ATTENTION_BYTES), int),
    )
    if route == "inprocess":
        return _ProviderCacheKey(route, spec, revision, options=options)

    from workbay_handoff_mcp.embeddings.sidecar import (
        ENV_IDLE_SECONDS,
        resolve_load_timeout_seconds,
        resolve_sidecar_scope,
        resolve_state_dir,
    )
    from workbay_handoff_mcp.runtime import RuntimeNotConfiguredError, get_runtime_config

    try:
        state_dir = get_runtime_config().state_dir
    except RuntimeNotConfiguredError:
        # Standalone hooks retain the client's env/cwd resolution.
        state_dir = None
    return _ProviderCacheKey(
        route,
        spec,
        revision,
        state_dir=resolve_state_dir(state_dir),
        load_timeout_seconds=resolve_load_timeout_seconds(env),
        scope=resolve_sidecar_scope(env=env),
        options=(
            *options,
            _numeric_cache_option(env.get(ENV_IDLE_SECONDS), float),
            env.get("HOME"),
            env.get(ENV_ARENA_SHRINK, "1") != "0",
        ),
    )


def _provider_from_key(key: _ProviderCacheKey, env: Mapping[str, str]) -> SupportsEmbed | None:
    if key.route in ("empty", "unrecognized"):
        if key.route not in _WARNED_INVALID_SIDECAR_FLAGS:
            _WARNED_INVALID_SIDECAR_FLAGS.add(key.route)
            _log.warning("%s has %s value; embedding provider unavailable", ENV_EMBED_SIDECAR_DISABLED, key.route)
        return None
    spec = key.spec
    if spec is None:
        return None
    if key.revision is None:
        _log.warning("embedding provider unavailable: invalid artifact pin")
        return None
    if isinstance(spec, ArtifactSpec):
        try:
            if not (spec.model_path.is_file() and spec.tokenizer_path.is_file()):
                return None
        except OSError:
            _log.warning("embedding artifact unavailable", exc_info=True)
            return None

    import numpy  # noqa: F401 - the configured semantic provider needs the numerical extra

    provider = EmbeddingProvider._from_spec(spec, env)
    if key.route == "inprocess" or not isinstance(spec, ArtifactSpec):
        provider._use_index_model_id()
        return provider

    from workbay_handoff_mcp.embeddings.sidecar_adapter import SidecarEmbeddingAdapter
    from workbay_handoff_mcp.embeddings.sidecar_client import EmbeddingClient

    try:
        client = EmbeddingClient(
            key.state_dir,
            model_id=provider.model_id,
            dim=provider.dim,
            load_timeout_seconds=key.load_timeout_seconds,
            model_revision=key.revision,
            scope=key.scope,
            max_attention_bytes=provider.max_attention_bytes,
            env={
                **env,
                ENV_MODEL: str(spec.model_path),
                ENV_TOKENIZER: str(spec.tokenizer_path),
                ENV_MODEL_SHA256: spec.model_sha256,
                ENV_TOKENIZER_SHA256: spec.tokenizer_sha256,
            },
        )
        return SidecarEmbeddingAdapter(client)
    except (OSError, RuntimeError, ValueError):
        _log.warning("embedding sidecar configuration unavailable", exc_info=True)
        return None


def _resolve_provider(*, inprocess: bool = False, env: Mapping[str, str] | None = None) -> SupportsEmbed | None:
    """Reuse the provider for the effective configuration and embedding revision."""
    return _resolve_provider_with_env(inprocess=inprocess, env=env)[0]


def _resolve_provider_with_env(
    *, inprocess: bool = False, env: Mapping[str, str] | None = None
) -> tuple[SupportsEmbed | None, dict[str, str] | None]:
    """Return the configuration snapshot for artifact diagnostics when the env selects a provider."""
    environment = resolve_embedding_env(env)
    if inprocess:
        environment[ENV_EMBED_SIDECAR_DISABLED] = "1"
    with _PROVIDER_CACHE_LOCK:
        if _PROVIDER_CACHE and _PROVIDER_CACHE[0][0] is None:
            return _PROVIDER_CACHE[0][1], None
        try:
            key = _provider_cache_key(environment)
        except (OSError, RuntimeError):
            _log.warning("embedding provider configuration unavailable", exc_info=True)
            return None, None
        if _PROVIDER_CACHE and _PROVIDER_CACHE[0][0] == key:
            return _PROVIDER_CACHE[0][1], environment
        try:
            provider = _provider_from_key(key, environment)
        except ImportError:
            _log.debug("embedding provider unavailable: optional numerical runtime missing")
            return None, environment
        _PROVIDER_CACHE[:] = [(key, provider)] if provider is not None else []
        return provider, environment if key.spec is not None else None


def set_provider_for_testing(provider: SupportsEmbed | None) -> None:
    """Pin a test provider or explicit absence until reset."""
    with _PROVIDER_CACHE_LOCK:
        _PROVIDER_CACHE[:] = [(None, provider)]


def reset_provider_cache() -> None:
    """Drop the cached provider so the next resolve re-reads the env."""
    with _PROVIDER_CACHE_LOCK:
        _PROVIDER_CACHE.clear()
        _WARNED_INVALID_SIDECAR_FLAGS.clear()


# Observable concept outcomes ([OBS-08], Observability Engineering, ch. 18, and [RES-02]).
# Callers that surface degrade (e.g. close_slice) must treat ``failed`` and
# ``deferred`` as typed non-success signals — never infer success from silence.
ConceptEmbedOutcome = Literal[
    "stored",
    "skipped",
    "skipped_no_provider",
    "skipped_empty",
    "deferred",
    "embedding_deferred",
    "failed",
]


def _record_concept_outcome(outcome: ConceptEmbedOutcome) -> ConceptEmbedOutcome:
    _CONCEPT_EMBED_COUNTS[outcome] = _CONCEPT_EMBED_COUNTS.get(outcome, 0) + 1
    return outcome


def _provider_is_warm(provider: SupportsEmbed) -> bool:
    """Providers without a load-state surface are treated as ready (e.g. simple test adapters)."""
    return bool(getattr(provider, "is_loaded", True))


def get_concept_embed_counts() -> dict[str, int]:
    """Snapshot of concept embed-on-write outcomes (process-local counters)."""
    return dict(_CONCEPT_EMBED_COUNTS)


def reset_concept_embed_counts() -> None:
    """Zero the concept embed outcome counters (tests only)."""
    for key in _CONCEPT_EMBED_COUNTS:
        _CONCEPT_EMBED_COUNTS[key] = 0


def _is_sqlite_lock_error(exc: BaseException) -> bool:
    try:
        from workbay_handoff_mcp.write_retry import is_sqlite_lock_error

        return bool(is_sqlite_lock_error(exc))
    except Exception:  # noqa: BLE001 - classifier import/use must not raise
        return False


def _record_best_effort_embedding_failure(
    exc: BaseException,
    *,
    task_ref: str,
    detail: str,
    reason: str | None = None,
) -> None:
    """Record a typed, deduped ``embedding_failed`` row. Never raises.

    Reason class comes from ``embedding_unavailable_reason(exc=...)`` and is
    encoded in ``summary`` so it participates in the
    ``(error_class, summary, task_ref)`` dedupe key. SQLITE lock/busy skips
    recording (F-HB-04: do not re-enter the contended DB).
    """
    if _is_sqlite_lock_error(exc):
        return
    try:
        from workbay_handoff_mcp.agent_errors import record_agent_error
        from workbay_handoff_mcp.embeddings.provider import embedding_unavailable_reason

        resolved_reason = reason or embedding_unavailable_reason(exc=exc) or "error"
        record_agent_error(
            error_class="embedding_failed",
            summary=f"embedding_failed: {resolved_reason}",
            detail=detail,
            task_ref=task_ref,
        )
    except Exception:  # noqa: BLE001 - recording must not raise out of best-effort
        pass


def embed_concept_best_effort(
    entity_kind: str,
    entity_id: object,
    task_ref: str,
    text: str | None,
    provider: SupportsEmbed | None = None,
) -> ConceptEmbedOutcome:
    """Embed+store one concept AFTER its row committed. Best-effort; never raises.

    A ``decision.rationale`` hook also reads and stores the owning row's
    additive ``decision.title`` concept. This keeps the existing numpy-free
    write-hook surface stable while giving the semantic arm both fields that
    the decision FTS body indexes; the rationale concept itself is unchanged.

    A ``None`` provider (artifact/extra absent) is a silent no-op so the write
    path is unchanged. Opens its own short-lived connection — the embedding is a
    derived artifact and must not hold the caller's write transaction across
    inference. Failures never raise, but they return ``\"failed\"`` so callers
    can attach a typed partial-failure signal; a provider timeout returns
    ``\"deferred\"`` because the operation may have executed. The resumable
    backfill reconciles both gaps. Named except arms record a deduped
    ``agent_errors.embedding_failed`` row whose ``summary`` encodes the
    reason class from :func:`embedding_unavailable_reason`; timeout telemetry
    uses the explicit ``timeout`` reason. Outcomes increment
    :func:`get_concept_embed_counts`.
    """
    try:
        if embedding_policy_disabled(os.environ):
            return _record_concept_outcome("skipped_no_provider")
        prov = provider if provider is not None else _resolve_provider()
        if prov is None:
            return _record_concept_outcome("skipped_no_provider")
        if not _provider_is_warm(prov):
            _log.info(
                "embedding_deferred: cold provider for %s/%s task_ref=%s; backfill will load it",
                entity_kind,
                entity_id,
                task_ref,
            )
            return _record_concept_outcome("embedding_deferred")
        target = semantic_target(prov)
        if target is None:
            return _record_concept_outcome("embedding_deferred")
        with _get_db_connection() as conn:
            results: list[str] = []
            if entity_kind == "decision.rationale":
                decision_row = conn.execute(
                    "SELECT decision FROM decisions WHERE id = ? AND task_ref = ?",
                    (entity_id, task_ref),
                ).fetchone()
                if decision_row is not None:
                    results.append(
                        store_concept_embedding(
                            conn,
                            prov,
                            "decision.title",
                            entity_id,
                            task_ref,
                            decision_row[0],
                            _target=target,
                        )
                    )
            results.append(store_concept_embedding(conn, prov, entity_kind, entity_id, task_ref, text, _target=target))
        if "stored" in results:
            return _record_concept_outcome("stored")
        if "embedding_deferred" in results:
            return _record_concept_outcome("embedding_deferred")
        if "skipped" in results:
            return _record_concept_outcome("skipped")
        return _record_concept_outcome("skipped_empty")
    except RuntimeNotConfiguredError:
        _log.debug("[OBS-08] concept embedding skipped: runtime not configured")
        return _record_concept_outcome("skipped_no_provider")
    except TimeoutError as exc:
        # Timeout is UNKNOWN ([DATA-13]): inference may have completed in the
        # orphaned worker, so leave no negative cache row and let backfill retry.
        _record_best_effort_embedding_failure(
            exc,
            task_ref=task_ref,
            detail=f"{entity_kind}/{entity_id}: {exc}",
            reason="timeout",
        )
        _log.warning(
            "embed-on-write deferred for %s/%s task_ref=%s error_type=TimeoutError: %s",
            entity_kind,
            entity_id,
            task_ref,
            exc,
        )
        return _record_concept_outcome("deferred")
    except (EmbeddingArtifactError, ImportError) as exc:
        # Named cause: artifact / optional runtime missing — not an inference error.
        _record_best_effort_embedding_failure(
            exc,
            task_ref=task_ref,
            detail=f"{entity_kind}/{entity_id}: {exc}",
        )
        _log.debug("embed-on-write skipped for %s/%s: %s", entity_kind, entity_id, exc)
        return _record_concept_outcome("failed")
    except Exception as exc:  # noqa: BLE001 - derived artifact; best-effort
        # Residual non-fatal arm: still named via embedding_unavailable_reason
        # (typically "error") so a new exception class cannot impersonate
        # "nothing relevant". SQLITE lock/busy skips recording (F-HB-04).
        if _is_sqlite_lock_error(exc):
            _log.warning(
                "embed-on-write failed under sqlite lock for %s/%s task_ref=%s: %s",
                entity_kind,
                entity_id,
                task_ref,
                exc,
            )
            return _record_concept_outcome("failed")
        _record_best_effort_embedding_failure(
            exc,
            task_ref=task_ref,
            detail=f"{entity_kind}/{entity_id}: {exc}",
        )
        _log.debug("embed-on-write skipped for %s/%s: %s", entity_kind, entity_id, exc)
        return _record_concept_outcome("failed")


def get_anchor_store_counts() -> dict[str, int]:
    """Snapshot of compaction-anchor store outcomes (process-local counters)."""
    return dict(_ANCHOR_STORE_COUNTS)


def reset_anchor_store_counts() -> None:
    """Zero the compaction-anchor outcome counters (tests only)."""
    for key in _ANCHOR_STORE_COUNTS:
        _ANCHOR_STORE_COUNTS[key] = 0


def _record_anchor_outcome(outcome: AnchorStoreOutcome) -> AnchorStoreOutcome:
    _ANCHOR_STORE_COUNTS[outcome] = _ANCHOR_STORE_COUNTS.get(outcome, 0) + 1
    return outcome


def _serialize_compaction_anchor(vector: np.ndarray, dim: int) -> bytes:
    import numpy as np

    if vector.shape != (dim,) or not np.isfinite(vector).all() or not vector.any():
        raise ValueError(f"compaction anchor must be a finite, nonzero vector of dimension {dim}")
    return serialize_vector(vector)


def _write_stamped_compaction_anchor(
    conn: sqlite3.Connection,
    rowid: int,
    blob: bytes,
    stamp: str,
    dim: int,
    *,
    source_hash: str | None = None,
) -> None:
    legacy_blob = blob if is_production_anchor(stamp, dim) else None
    cursor = conn.execute(
        """UPDATE session_compactions
           SET anchor_vector = ?, versioned_anchor_vector = ?, anchor_model_id = ?, anchor_source_hash = ?
           WHERE rowid = ?""",
        (legacy_blob, blob, stamp, source_hash, rowid),
    )
    if cursor.rowcount != 1:
        raise sqlite3.IntegrityError("compaction anchor publication did not update its source row")


def store_compaction_anchor_best_effort(
    compaction_id: object,
    task_ref: str,
    text: str | None,
    provider: SupportsEmbed | None = None,
    timeout_seconds: float | None = None,
    *,
    expected_rowid: int | None = None,
    expected_source_hash: str | None = None,
) -> AnchorStoreOutcome:
    """Embed transcript text and persist its anchor with the serving revision.

    Best-effort on a short-lived connection after inference. Pre-v54 databases
    can store unstamped anchors from the production pin. Failures return a
    typed outcome, leaving the row available for backfill. The store
    increments :func:`get_anchor_store_counts`,
    records a deduped ``agent_errors.embedding_failed`` row with a named
    reason class, and logs a WARNING with the exception class so a silent
    permanent failure (e.g. 87/87 anchors NULL) is visible ([OBS-08],
    Observability Engineering, ch. 18).
    ``timeout_seconds`` defaults to the same configured on-write bound as
    concept embeddings; expiry is a typed ``failed`` outcome.
    """
    try:
        if embedding_policy_disabled(os.environ):
            return _record_anchor_outcome("skipped_no_provider")
        prov = provider if provider is not None else _resolve_provider()
        target = semantic_target(prov) if prov is not None else None
        if prov is None or target is None:
            return _record_anchor_outcome("skipped_no_provider")
        try:
            stamp = canonical_anchor_model_id(target)
        except ValueError:
            return _record_anchor_outcome("skipped_no_provider")
        if text is None or not str(text).strip():
            return _record_anchor_outcome("skipped_empty")
        source_id = str(compaction_id)
        with closing(connect_handoff_db(get_runtime_config().db_path, read_only=True)) as reader:
            identity = _read_compaction_anchor_identity(reader, source_id, task_ref)
        if identity is None:
            return _record_anchor_outcome("row_changed")
        rowid, source_fingerprint, generation = identity
        if (expected_rowid is not None and rowid != expected_rowid) or (
            expected_source_hash is not None and source_fingerprint != expected_source_hash
        ):
            return _record_anchor_outcome("row_changed")
        # Cap before the provider so stub providers receive bounded text.
        capped = truncate_embed_text(str(text))
        embed_timeout_seconds = (
            timeout_seconds if timeout_seconds is not None else resolve_onwrite_embed_timeout_seconds()
        )
        vectors = run_with_daemon_timeout(
            lambda: prov.embed([capped]),
            timeout_seconds=embed_timeout_seconds,
            timeout_message=(
                f"anchor provider.embed timed out after {embed_timeout_seconds}s (compaction_id={compaction_id})"
            ),
        )
        if vectors.shape[0] != 1:
            _log.warning(
                "anchor embed-on-write failed for compaction_id=%s task_ref=%s "
                "error_type=UnexpectedVectorCount vector_rows=%s",
                compaction_id,
                task_ref,
                vectors.shape[0],
            )
            return _record_anchor_outcome("failed")
        blob = _serialize_compaction_anchor(vectors[0], target.dim)
        with _get_db_connection(begin_immediate=True) as conn:
            if error := _anchor_target_error(target, os.environ):
                return _record_anchor_outcome(error)
            if _read_compaction_anchor_identity(conn, source_id, task_ref) != identity:
                return _record_anchor_outcome("row_changed")
            if _has_column(conn, "session_compactions", "anchor_model_id"):
                if generation is None:
                    return _record_anchor_outcome("row_changed")
                if not _compaction_anchor_stamp_schema_present(conn):
                    raise sqlite3.OperationalError("compaction anchor stamp fence unavailable")
                _write_stamped_compaction_anchor(conn, rowid, blob, stamp, target.dim)
            elif is_production_anchor(stamp, target.dim):
                cursor = conn.execute(
                    "UPDATE session_compactions SET anchor_vector = ? WHERE rowid = ?",
                    (blob, rowid),
                )
                if cursor.rowcount != 1:
                    raise LookupError("compaction row disappeared before anchor publication")
            else:
                return _record_anchor_outcome("skipped_no_provider")
            if error := _anchor_target_error(target, os.environ):
                conn.rollback()
                return _record_anchor_outcome(error)
            conn.commit()
        return _record_anchor_outcome("stored")
    except RuntimeNotConfiguredError:
        _log.debug("[OBS-08] anchor embedding skipped: runtime not configured")
        return _record_anchor_outcome("skipped_no_provider")
    except TimeoutError as exc:
        _record_best_effort_embedding_failure(
            exc,
            task_ref=task_ref,
            detail=f"compaction_id={compaction_id}: {exc}",
            reason="timeout",
        )
        _log.warning(
            "anchor embed-on-write timed out for compaction_id=%s task_ref=%s error_type=TimeoutError: %s",
            compaction_id,
            task_ref,
            exc,
        )
        return _record_anchor_outcome("failed")
    except (EmbeddingArtifactError, ImportError) as exc:
        # Named cause: artifact / optional runtime missing — not an inference error.
        _record_best_effort_embedding_failure(
            exc,
            task_ref=task_ref,
            detail=f"compaction_id={compaction_id}: {exc}",
        )
        _log.warning(
            "anchor embed-on-write failed for compaction_id=%s task_ref=%s error_type=%s: %s",
            compaction_id,
            task_ref,
            type(exc).__name__,
            exc,
        )
        return _record_anchor_outcome("failed")
    except Exception as exc:  # noqa: BLE001 - derived artifact; best-effort
        # Residual non-fatal arm: classified as "error" (or lock skip) so a
        # dead provider cannot impersonate a healthy NULL-anchor degrade.
        if _is_sqlite_lock_error(exc):
            _log.warning(
                "anchor embed-on-write failed under sqlite lock for compaction_id=%s task_ref=%s error_type=%s: %s",
                compaction_id,
                task_ref,
                type(exc).__name__,
                exc,
            )
            return _record_anchor_outcome("failed")
        _record_best_effort_embedding_failure(
            exc,
            task_ref=task_ref,
            detail=f"compaction_id={compaction_id}: {exc}",
        )
        _log.warning(
            "anchor embed-on-write failed for compaction_id=%s task_ref=%s error_type=%s: %s",
            compaction_id,
            task_ref,
            type(exc).__name__,
            exc,
        )
        return _record_anchor_outcome("failed")


# --- backfill --------------------------------------------------------------


def _gather_concepts(conn: sqlite3.Connection, task_ref: str | None) -> list[tuple[str, str, str, str | None]]:
    """Collect every embeddable concept as ``(entity_kind, entity_id, task_ref, text)``.

    Whole-corpus list kept for the dry-run CLI and read-only probes; the
    backfill and the coverage census stream the same concepts page by page
    through :func:`~workbay_handoff_mcp.embeddings.scan.iter_source_concepts`
    instead, so they never hold the corpus. The entity_id matches
    embed-on-write: row id for decisions/findings/blockers, task_ref for
    handoff_state, compaction_id for compactions.

    Streaming is safe against the backfill's own writes: each page is one
    SELECT read to completion before the consumer sees it, so every read
    happens between write transactions, never inside one, and
    :func:`_write_backfill_rows` revalidates each source row's text hash
    under ``BEGIN IMMEDIATE`` before publishing a vector, so a source edited
    or deleted after it was paged in cannot publish a stale vector.
    """
    from .scan import iter_source_concepts

    out: list[tuple[str, str, str, str | None]] = []
    for page in iter_source_concepts(conn, task_ref):
        out.extend(page)
    return out


# Public alias so read-only callers share the write-path gather without
# reaching for the private name (same function object).
gather_concepts = _gather_concepts


# Default bound on provider.embed during backfill. Aligns with the writer
# heartbeat stale window so a hung provider fails closed and exits the
# registered writer rather than advertising a live writer indefinitely
# while blocked on inference ([RES-02] / S5-A-04).
DEFAULT_BACKFILL_EMBED_TIMEOUT_SECONDS = 300.0

BackfillClassifyOutcome = Literal["empty", "skipped", "pending"]


class BackfillCounts(TypedDict):
    """Backfill totals, with an additional typed count when rows exceed budget."""

    stored: int
    skipped: int
    empty: int
    skipped_over_ceiling: NotRequired[int]


def _classify_concept_for_backfill(
    conn: sqlite3.Connection,
    entity_kind: str,
    entity_id: str,
    text: str | None,
    *,
    model_id: str | None,
) -> tuple[BackfillClassifyOutcome, str | None]:
    """Classify one concept with the same skip gate as the write path.

    Shared by :func:`backfill_concept_embeddings` and the dry-run CLI so the
    two cannot drift. Looks up the stored ``(text_hash, model_id)`` then
    delegates the comparison to :func:`classify_coverage_row`.
    """
    existing = None
    if text is not None and str(text).strip():
        existing = _existing_hash_and_model(conn, entity_kind, entity_id)
    return classify_coverage_row(text, existing, model_id)


# Public alias for the conn-backed write-path classify. Doctor and other
# read-only counters must use classify_coverage_row with a preloaded index
# so they share the skip gate without per-row SELECTs.
classify_concept_for_backfill = _classify_concept_for_backfill


def _existing_hash_and_model_many(
    conn: sqlite3.Connection,
    keys: Iterable[tuple[str, str]],
    *,
    model_id: str | None = None,
) -> dict[tuple[str, str], tuple[str, str]]:
    """Batched :func:`_existing_hash_and_model`: ``(kind, id) -> (text_hash, model_id)``.

    One SELECT per bound-variable-limit slice (in practice one per batch)
    instead of one per concept. ``model_id`` restricts the lookup in SQL; a
    row of another model is then simply absent, which every caller already
    classifies as not current.
    """
    from .scan import max_in_list_items, split_for_in_list, values_placeholders

    unique = list(dict.fromkeys((str(kind), str(entity_id)) for kind, entity_id in keys))
    found: dict[tuple[str, str], tuple[str, str]] = {}
    model_sql = " AND model_id = ?" if model_id is not None else ""
    parts = split_for_in_list(unique, max_in_list_items(conn, arity=2))
    for part in cast(Iterable[Sequence[tuple[str, str]]], parts):
        params: list[object] = [value for pair in part for value in pair]
        if model_id is not None:
            params.append(model_id)
        for kind, entity_id, hash_value, row_model_id in conn.execute(
            "SELECT entity_kind, entity_id, text_hash, model_id FROM concept_embeddings "
            f"WHERE (entity_kind, entity_id) IN ({values_placeholders(len(part), 2)}){model_sql}",
            params,
        ).fetchall():
            found[(str(kind), str(entity_id))] = (str(hash_value), str(row_model_id))
    return found


def _coverage_rows_for_keys(
    conn: sqlite3.Connection,
    keys: list[tuple[str, str]],
    model_id: str,
) -> dict[tuple[str, str], tuple[object, ...]]:
    """Concept rows of ``model_id`` for one census batch, keyed by ``(kind, id)``."""
    from .scan import max_in_list_items, split_for_in_list, values_placeholders

    found: dict[tuple[str, str], tuple[object, ...]] = {}
    parts = split_for_in_list(keys, max_in_list_items(conn, arity=2))
    for part in cast(Iterable[Sequence[tuple[str, str]]], parts):
        params: list[object] = [*(value for pair in part for value in pair), model_id]
        for row in conn.execute(
            f"""WITH wanted(kind, id) AS ({values_placeholders(len(part), 2)})
                SELECT entity_kind, entity_id, task_ref, text_hash, model_id, vector, dim
                FROM wanted CROSS JOIN concept_embeddings
                WHERE entity_kind = wanted.kind AND entity_id = wanted.id
                  AND model_id = ? AND typeof(vector) = 'blob'""",
            params,
        ).fetchall():
            found[(str(row[0]), str(row[1]))] = tuple(row)
    return found


def _reconcile_health_row(conn: sqlite3.Connection) -> tuple[int | None, dict[str, Any]]:
    """Read the worker's observation by owner PK, including on pre-outbox databases."""
    try:
        row = conn.execute("SELECT last_sweep_at_ms, counters_json FROM embed_health WHERE owner = 'reconcile'").fetchone()
    except sqlite3.OperationalError as exc:
        if str(exc) != "no such table: embed_health":
            raise
        return None, {}
    if row is None:
        return None, {}
    try:
        counters = json.loads(row[1])
    except (TypeError, ValueError):
        counters = {}
    return row[0], counters if isinstance(counters, dict) else {}


def _invalidate_coverage_checkpoint(conn: sqlite3.Connection) -> None:
    """Retire mixed-snapshot progress in the same transaction as a projection change."""
    try:
        conn.execute(
            """UPDATE embed_health SET counters_json = json_remove(
                   CASE WHEN json_type(counters_json, '$.sweep_coverage') = 'object'
                        THEN json_set(counters_json, '$.sweep_coverage.invalidated', 1)
                        ELSE counters_json END,
                   '$.coverage_cursor')
               WHERE owner = 'reconcile' AND CASE WHEN json_valid(counters_json) THEN
                   json_type(counters_json, '$.coverage_cursor') IS NOT NULL OR
                   (json_type(counters_json, '$.sweep_coverage') = 'object' AND
                    json_extract(counters_json, '$.sweep_coverage.invalidated') IS NULL)
               END"""
        )
    except sqlite3.OperationalError as exc:
        if str(exc) != "no such table: embed_health":
            raise


def _census_is_recent(measured_at: object, now: int) -> bool:
    return type(measured_at) is int and 0 <= now - measured_at <= _IDLE_CENSUS_MAX_AGE_MS


def _recent_coverage_observation(
    conn: sqlite3.Connection, model_id: str | None, expected_dim: int | None
) -> dict[str, Any]:
    if model_id is None:
        return {}
    swept_at, counters = _reconcile_health_row(conn)
    now = utc_now_ms()
    if type(swept_at) is not int or not 0 <= now - swept_at <= DEFAULT_STALE_AFTER_MS:
        return {}
    measured = _validated_coverage_observation(counters, model_id, expected_dim, allow_legacy=True)
    if "measured_at_ms" in measured and not _census_is_recent(measured["measured_at_ms"], now):
        return {}
    return measured


def _validated_coverage_observation(
    counters: dict[str, Any], model_id: str, expected_dim: int | None, *, allow_legacy: bool = False
) -> dict[str, Any]:
    measured = counters.get("sweep_coverage")
    fallback_dim = counters.get("dim") if allow_legacy else None
    if (
        not isinstance(measured, dict)
        or measured.get("scope", "all_source_concepts" if allow_legacy else None) != "all_source_concepts"
        or measured.get("model_id") != model_id
        or (not allow_legacy and type(measured.get("dim")) is not int)
        or (expected_dim is not None and measured.get("dim", fallback_dim) != expected_dim)
    ):
        return {}
    total, current, pending = (measured.get(key) for key in ("total", "current", "pending"))
    if not all(type(value) is int for value in (total, current, pending)):
        return {}
    if not 0 <= current <= total or pending != total - current:
        return {}
    return measured


def _has_dirty_work(conn: sqlite3.Connection, *, since_ms: int | None = None) -> bool:
    bounds = "AND changed_at_ms >= ?" if since_ms is not None else ""
    params = (since_ms,) if since_ms is not None else ()
    return conn.execute(
        f"SELECT 1 FROM embed_dirty WHERE {_EMBED_DIRTY_PENDING_SQL} {bounds} LIMIT 1", params
    ).fetchone() is not None


_COVERAGE_SOURCE_TABLES = _source_tables()
_COVERAGE_SOURCE_TABLES.append(
    ("task_archives", "task_ref", next(fields for table, _, fields in _COVERAGE_SOURCE_TABLES if table == "handoff_state"))
)


@dataclass
class _CoverageScan:
    """Tallies through the last fully measured primary-key page."""

    table_index: int = 0
    after: int | str | None = None
    total: int = 0
    current: int = 0

    def measure(
        self,
        conn: sqlite3.Connection,
        model_id: str | None,
        *,
        expected_dim: int | None,
        batch: int,
        before_page: Callable[[], None],
        task_ref: str | None = None,
        max_pages: int | None = None,
    ) -> dict[str, object] | None:
        if batch < 1:
            raise ValueError(f"batch must be >= 1, got {batch}")
        pages = 0
        while self.table_index < len(_COVERAGE_SOURCE_TABLES):
            before_page()
            table, key, fields = _COVERAGE_SOURCE_TABLES[self.table_index]
            bounds = f"WHERE {key} > ?" if self.after is not None else ""
            after = (self.after,) if self.after is not None else ()
            if max_pages is not None and pages >= max_pages:
                if conn.execute(f"SELECT 1 FROM {table} {bounds} LIMIT 1", after).fetchone():
                    return None
                self.table_index += 1
                self.after = None
                continue
            eligible = source_row_eligibility_sql(conn, table)
            columns = ", ".join(column for _, column in fields)
            if table == "task_archives":
                eligible = "NOT EXISTS (SELECT 1 FROM handoff_state WHERE task_ref = task_archives.task_ref)"
                columns = ", ".join(archive_text_sql("snapshot_json", column) for _, column in fields)
            rows = conn.execute(
                f"SELECT {key}, task_ref, {eligible}, {columns} FROM {table} {bounds} ORDER BY {key} LIMIT ?",
                (*after, batch),
            ).fetchall()
            concepts: list[SourceConcept] = [
                (kind, str(row[0]), str(row[1]), row[3 + offset])
                for row in rows
                if row[2] and (not task_ref or row[1] == task_ref)
                for offset, (kind, _) in enumerate(fields)
            ]
            total, current = _coverage_page_counts(conn, concepts, model_id, expected_dim)
            self.total += total
            self.current += current
            if len(rows) < batch:
                self.table_index += 1
                self.after = None
            else:
                self.after = rows[-1][0]
            pages += bool(rows)
        return _coverage_result(model_id, task_ref, self.total, self.current)


def _coverage_result(
    model_id: str | None, task_ref: str | None, total: int, current: int
) -> dict[str, object]:
    return {
        "status": "unknown" if model_id is None else "pending" if current < total else "complete",
        "model_id": model_id,
        "total": total,
        "current": current if model_id is not None else None,
        "pending": total - current if model_id is not None else None,
        "scope": "all_source_concepts" if task_ref is None else "task_source_concepts",
    }


def concept_embedding_coverage(
    conn: sqlite3.Connection,
    model_id: str | None,
    *,
    cancel: threading.Event | None = None,
    batch: int | None = None,
    task_ref: str | None = None,
    expected_dim: int | None = None,
) -> dict[str, object]:
    """Census of all source concepts, independent of query membership filters.

    Unknown model identity never proves current coverage. Counts use the
    existing backfill hash/model gate and require a usable derived payload.
    This is a read-only global census, not a claim about query recall.
    Existing vectors may still be ranked until reconciliation replaces them;
    pending coverage explicitly prevents interpreting that ranking as complete.

    Streamed: source concepts arrive one page at a time and each page looks up
    only its own concept rows of ``model_id`` (plus their interned owners), so
    the census holds O(batch) rows, never the corpus or another model's rows.
    ``cancel`` stops it between pages with
    :class:`~workbay_handoff_mcp.embeddings.scan.ScanCancelled`.

    Interactive lookup probes a fixed number of pages on a separate snapshot.
    If it cannot finish, it can still report the most recent matching sweep's
    counts. A transient SQLite error or deadline explicitly degrades coverage.
    """
    from .scan import DEFAULT_SOURCE_BATCH_ROWS, check_cancelled

    batch = batch or DEFAULT_SOURCE_BATCH_ROWS
    if not _lookup_coverage.get():
        return _measure_concept_embedding_coverage(conn, model_id, cancel, batch, task_ref, expected_dim)

    check_cancelled(cancel)
    deadline = time.monotonic() + _LOOKUP_COVERAGE_SECONDS
    observation: dict[str, Any] = {}
    reason = "page_budget"
    probe = _CoverageScan()

    def before_page() -> None:
        check_cancelled(cancel)
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise TimeoutError("embedding lookup coverage deadline exceeded")
        # A previous statement's lock allowance cannot be reused near the deadline.
        reader.execute(f"PRAGMA busy_timeout={min(_COVERAGE_BUSY_TIMEOUT_MS, int(remaining * 1000))}")

    try:
        # The probe's deadline cannot interrupt the ranked read or a writer.
        with closing(connect_handoff_db(get_runtime_config().db_path, read_only=True, deadline=deadline)) as reader:
            before_page()
            reader.execute("BEGIN")
            if task_ref is None:
                observation = _recent_coverage_observation(reader, model_id, expected_dim)
            measured = probe.measure(
                reader, model_id, expected_dim=expected_dim, batch=min(batch, _LOOKUP_COVERAGE_BATCH_ROWS),
                before_page=before_page, task_ref=task_ref, max_pages=_LOOKUP_COVERAGE_PAGES,
            )
            before_page()
            if measured is not None:
                return measured
            if (
                observation
                and not observation.get("invalidated")
                and probe.current <= observation["current"]
                and probe.total - probe.current <= observation["pending"]
                and reader.execute("SELECT 1 FROM sqlite_schema WHERE type='table' AND name='embed_dirty'").fetchone()
                and not _has_dirty_work(reader)
            ):
                before_page()
                return _coverage_result(model_id, task_ref, observation["total"], observation["current"])
    except (sqlite3.OperationalError, TimeoutError) as exc:
        check_cancelled(cancel)
        failure = _partial_reconcile_reason(exc)
        if failure is None:
            raise
        reason = "timeout" if time.monotonic() >= deadline else failure
    return {
        "status": "partial_reconcile",
        "reason": reason,
        "model_id": model_id,
        "total": observation.get("total"),
        "current": observation.get("current"),
        "pending": observation.get("pending"),
        "scope": "all_source_concepts" if task_ref is None else "task_source_concepts",
    }


def _measure_concept_embedding_coverage(
    conn: sqlite3.Connection,
    model_id: str | None,
    cancel: threading.Event | None,
    batch: int,
    task_ref: str | None,
    expected_dim: int | None,
) -> dict[str, object]:
    from .scan import check_cancelled

    total = current = 0
    for page in iter_source_concepts(conn, task_ref, batch=batch, cancel=cancel):
        check_cancelled(cancel)
        seen, covered = _coverage_page_counts(conn, page, model_id, expected_dim)
        total += seen
        current += covered
    return _coverage_result(model_id, task_ref, total, current)


def _coverage_page_counts(
    conn: sqlite3.Connection, page: list[SourceConcept], model_id: str | None, expected_dim: int | None
) -> tuple[int, int]:
    live = [concept for concept in page if concept[3] is not None and str(concept[3]).strip()]
    if model_id is None or not live:
        return len(live), 0
    index = _coverage_rows_for_keys(conn, [(kind, entity_id) for kind, entity_id, _tref, _text in live], model_id)
    owner_keys = [(str(r[3]), str(r[4])) for r in index.values() if not r[5]]
    owners = prefetch_owned_vector_blobs(conn, owner_keys, expected_dim=expected_dim) if owner_keys else {}
    current = 0
    for kind, entity_id, source_task_ref, text in live:
        row = index.get((kind, entity_id))
        if row is None or str(row[2]) != source_task_ref:
            continue
        dim = int(row[6])  # type: ignore[call-overload]
        if dim <= 0 or (expected_dim is not None and dim != expected_dim):
            continue
        outcome, _ = classify_coverage_row(text, (str(row[3]), str(row[4])), model_id)
        if outcome != "skipped":
            continue
        blob = resolve_vector_blob(conn, row[5], str(row[3]), str(row[4]), owned_cache=owners)  # type: ignore[arg-type]
        if len(blob) in (dim, dim * 4):
            current += 1
    return len(live), current


# Reconciliation recency per source table. INTEGER AUTOINCREMENT keys order
# recency directly; TEXT-keyed tables use their timestamp. Only review_findings
# needs a separate changed-text lane: its text is rewritten under an old key and
# every such writer bumps updated_at. handoff_state recency already is
# updated_at; decisions, blockers and compactions have no updated_at column.
RECONCILIATION_RECENCY: dict[str, str] = {
    "decisions": "id",
    "review_findings": "id",
    "blockers": "id",
    "handoff_state": "updated_at",
    "session_compactions": "created_at",
}
CHANGED_TEXT_TABLES = frozenset({"review_findings"})


def _concept_hash_or_none(text: object) -> str | None:
    """SQL twin of classify_coverage_row's gate: NULL when blank, else text_hash."""
    if text is None or not str(text).strip():
        return None
    return text_hash(str(text))


def read_concept_source(conn: sqlite3.Connection, kind: str, entity_id: str) -> tuple[str, str | None] | None:
    """Look up the authoritative task/text through the source's indexed primary key."""
    spec = CONCEPT_SOURCES.get(kind)
    if spec is None:
        return None
    table, key, column = spec
    bound = _source_key(key, entity_id)
    if bound is None:
        return None
    source = read_source_row(conn, table, key, bound, (column,))
    return (source[0], cast("str | None", source[1][0])) if source is not None else None


def _purge_concept_embedding(conn: sqlite3.Connection, kind: str, entity_id: str, *, source_missing: bool) -> int:
    _transfer_owned_payload(conn, kind, entity_id)
    deleted = conn.execute(
        "DELETE FROM concept_embeddings WHERE entity_kind = ? AND entity_id = ? RETURNING task_ref", (kind, entity_id)
    ).fetchone()
    if deleted is not None:
        _invalidate_coverage_checkpoint(conn)
    spec = CONCEPT_SOURCES.get(kind)
    if source_missing and deleted is not None and spec and spec[0] in {"decisions", "review_findings", "handoff_state"}:
        if conn.execute(
            "SELECT 1 FROM sqlite_schema WHERE name = 'taxonomy_observations' AND type = 'table'"
        ).fetchone():
            retire_taxonomy_observations(conn, spec[0], entity_id, deleted[0])
    return int(deleted is not None)


def _source_matches(conn: sqlite3.Connection, kind: str, entity_id: str, task_ref: str, source_hash: str) -> bool:
    source = read_concept_source(conn, kind, entity_id)
    return source is not None and source[0] == task_ref and _concept_hash_or_none(source[1]) == source_hash


@dataclass(frozen=True)
class DirtyMarker:
    kind: str
    entity_id: str
    epoch: int
    changed_at_ms: int
    lexical_epoch: int
    semantic_epoch: int

    @property
    def order_key(self) -> tuple[int, str, str]:
        return self.changed_at_ms, self.kind, self.entity_id


_DIRTY_COLUMNS = "entity_kind, entity_id, marker_epoch, changed_at_ms, lexical_epoch, semantic_epoch"


def pending_dirty_markers(
    conn: sqlite3.Connection, *, limit: int, after: tuple[int, str, str] | None = None, newest: bool = False
) -> list[DirtyMarker]:
    order = "DESC" if newest else "ASC"
    comparison = "<" if newest else ">"
    bounds = f"AND (changed_at_ms, entity_kind, entity_id) {comparison} (?, ?, ?)" if after is not None else ""
    rows = conn.execute(
        f"""SELECT {_DIRTY_COLUMNS} FROM embed_dirty WHERE {_EMBED_DIRTY_PENDING_SQL} {bounds}
            ORDER BY changed_at_ms {order}, entity_kind {order}, entity_id {order} LIMIT ?""",
        (*(after or ()), limit),
    )
    return [DirtyMarker(*row) for row in rows]


def read_dirty_marker(conn: sqlite3.Connection, kind: str, entity_id: str) -> DirtyMarker | None:
    row = conn.execute(
        f"SELECT {_DIRTY_COLUMNS} FROM embed_dirty WHERE entity_kind = ? AND entity_id = ?",
        (kind, entity_id),
    ).fetchone()
    return DirtyMarker(*row) if row is not None else None


def dirty_vector_is_current(
    conn: sqlite3.Connection, marker: DirtyMarker, task_ref: str, source_hash: str, target: SemanticTarget
) -> bool:
    return _concept_vector_is_current(
        conn,
        marker.kind,
        marker.entity_id,
        task_ref,
        source_hash,
        target.model_id,
        target.dim,
    )


# Accept both codecs and only count an empty, interned row if its payload
# still exists. The owner lookup uses the partial payload-owner index.
_USABLE_VECTOR_SQL = """typeof(e.vector) = 'blob' AND (
    length(e.vector) IN (e.dim, e.dim * 4)
    OR (length(e.vector) = 0 AND EXISTS (
        SELECT 1 FROM concept_embeddings AS owner
        WHERE owner.text_hash = e.text_hash AND owner.model_id = e.model_id AND owner.dim = e.dim
          AND length(owner.vector) > 0 AND typeof(owner.vector) = 'blob'
          AND length(owner.vector) IN (owner.dim, owner.dim * 4)
    ))
)"""


def _concept_vector_is_current(
    conn: sqlite3.Connection,
    kind: str,
    entity_id: str,
    task_ref: str,
    source_hash: str,
    model_id: str,
    expected_dim: int,
) -> bool:
    return (
        expected_dim > 0
        and conn.execute(
            f"""SELECT 1 FROM concept_embeddings AS e
            WHERE entity_kind = ? AND entity_id = ? AND task_ref = ? AND text_hash = ? AND model_id = ? AND dim = ?
              AND {_USABLE_VECTOR_SQL}""",
            (kind, entity_id, task_ref, source_hash, model_id, expected_dim),
        ).fetchone()
        is not None
    )


_LEGACY_LEXICAL = {
    "decision.title": ("decisions_fts", "s.decision || ' ' || COALESCE(s.rationale, '')", ""),
    "decision.rationale": ("decisions_fts", "s.decision || ' ' || COALESCE(s.rationale, '')", ""),
    "finding.description": ("findings_fts", "s.description || ' ' || COALESCE(s.fix, '')", "AND f.status IS s.status"),
    "finding.fix": ("findings_fts", "s.description || ' ' || COALESCE(s.fix, '')", "AND f.status IS s.status"),
    "blocker.description": ("blockers_fts", "s.description", "AND f.status IS s.status"),
}
LEXICAL_INDEXES = frozenset({"embed_source_fts", *(fts for fts, _, _ in _LEGACY_LEXICAL.values())})


def available_lexical_indexes(conn: sqlite3.Connection) -> frozenset[str]:
    present = set()
    for fts in LEXICAL_INDEXES:
        try:
            conn.execute(f"SELECT rowid FROM {fts} LIMIT 0")
        except sqlite3.OperationalError as exc:
            if not _fts5_module_missing(exc) and f"no such table: {fts}" not in str(exc):
                raise
        else:
            present.add(fts)
    return frozenset(present)


def _reconcile_dirty_lexical(
    conn: sqlite3.Connection,
    marker: DirtyMarker,
    source: tuple[str, str | None] | None,
    *,
    blank: bool,
    indexes: frozenset[str],
) -> bool:
    legacy = _LEGACY_LEXICAL.get(marker.kind)
    if legacy is not None:
        fts, body, extra = legacy
        if fts not in indexes:
            return False
        table, key, _column = CONCEPT_SOURCES[marker.kind]
        bound = _source_key(key, marker.entity_id)
        # Existing FTS projects the full source row, including its other fields
        # if this concept was cleared. Its trigger effects must be visible now.
        row = conn.execute(
            f"""SELECT f.rowid IS NOT NULL AND f.body IS ({body})
                      AND f.task_ref IS s.task_ref AND f.record_id IS s.id AND f.lane_id IS s.lane_id {extra}
                FROM {table} AS s LEFT JOIN {fts} AS f ON f.rowid = s.{key}
                WHERE s.{key} = ?""",
            (bound,),
        ).fetchone()
        if row is not None and row[0]:
            return True
        # Older triggers could miss a moved rowid or the DELETE in REPLACE.
        conn.execute(f"DELETE FROM {fts} WHERE rowid = ?", (bound,))
        if row is not None:
            status = ", status" if extra else ""
            conn.execute(
                f"""INSERT INTO {fts}(rowid, body, record_id, task_ref, lane_id{status})
                    SELECT id, {body}, id, task_ref, lane_id{status} FROM {table} AS s WHERE {key} = ?""",
                (bound,),
            )
        return True
    if "embed_source_fts" not in indexes:
        return False
    if source is None or blank:
        conn.execute(
            "DELETE FROM embed_source_lexical WHERE entity_kind = ? AND entity_id = ?",
            (marker.kind, marker.entity_id),
        )
    else:
        conn.execute(
            """INSERT INTO embed_source_lexical(entity_kind, entity_id, task_ref, body) VALUES (?, ?, ?, ?)
               ON CONFLICT(entity_kind, entity_id) DO UPDATE SET task_ref = excluded.task_ref, body = excluded.body
               WHERE task_ref IS NOT excluded.task_ref OR body IS NOT excluded.body""",
            (marker.kind, marker.entity_id, *source),
        )
    return True


def publish_dirty_concept(
    conn: sqlite3.Connection,
    marker: DirtyMarker,
    source: tuple[str, str | None] | None,
    *,
    target: SemanticTarget | None,
    lexical_indexes: frozenset[str],
    source_hash: str | None,
    vector: np.ndarray | None = None,
    should_stop: Callable[[], bool],
) -> tuple[int, bool]:
    """Commit projection effects and epoch CAS under one short writer lock."""
    stored = 0
    conn.execute("BEGIN IMMEDIATE")
    with conn:
        current = read_dirty_marker(conn, marker.kind, marker.entity_id)
        if (
            should_stop()
            or current is None
            or current.epoch != marker.epoch
            or read_concept_source(conn, marker.kind, marker.entity_id) != source
        ):
            return 0, False
        lexical, semantic = current.lexical_epoch, current.semantic_epoch
        if lexical < marker.epoch and _reconcile_dirty_lexical(
            conn,
            marker,
            source,
            blank=source_hash is None,
            indexes=lexical_indexes,
        ):
            lexical = marker.epoch
        if source is None or source_hash is None:
            _purge_concept_embedding(conn, marker.kind, marker.entity_id, source_missing=source is None)
            semantic = marker.epoch
        elif target is not None and target.is_current():
            if dirty_vector_is_current(conn, marker, source[0], source_hash, target):
                semantic = marker.epoch
            elif vector is not None:
                _upsert_concept_embedding_row(
                    conn,
                    entity_kind=marker.kind,
                    entity_id=marker.entity_id,
                    task_ref=source[0],
                    new_hash=source_hash,
                    vector=vector,
                    model_id=target.model_id,
                )
                semantic = marker.epoch
                stored = 1
            elif lexical == semantic == marker.epoch:
                semantic -= 1  # An earlier lexical deferral can outlive its vector's revision.
        elif lexical == semantic == marker.epoch:
            semantic -= 1  # Keep live work pending until the semantic fence can be proved.
        if should_stop():
            conn.rollback()
            return 0, False
        progressed = (lexical, semantic) != (current.lexical_epoch, current.semantic_epoch)
        if progressed:
            conn.execute(
                """UPDATE embed_dirty SET lexical_epoch = ?, semantic_epoch = ?
                   WHERE entity_kind = ? AND entity_id = ? AND marker_epoch = ?""",
                (lexical, semantic, marker.kind, marker.entity_id, marker.epoch),
            )
        if lexical == semantic == marker.epoch:
            deleted = conn.execute(
                """DELETE FROM embed_dirty WHERE entity_kind = ? AND entity_id = ?
                   AND marker_epoch = ? AND lexical_epoch = ? AND semantic_epoch = ?""",
                (marker.kind, marker.entity_id, marker.epoch, marker.epoch, marker.epoch),
            ).rowcount
            if deleted:
                _invalidate_coverage_checkpoint(conn)
            progressed = True
    return stored, progressed


ProjectionTable = Literal["concept_embeddings", "embed_source_lexical"]
ProjectionKey = tuple[str, str]


def clean_projection_orphans(
    conn: sqlite3.Connection,
    table: ProjectionTable,
    *,
    limit: int,
    after: ProjectionKey | None,
    should_stop: Callable[[], bool],
) -> tuple[ProjectionKey | None, int]:
    """Visit one indexed reverse page and recheck deletions under the writer lock."""
    bounds = "WHERE (entity_kind, entity_id) > (?, ?)" if after is not None else ""
    keys: list[ProjectionKey] = [
        (kind, entity_id)
        for kind, entity_id in conn.execute(
            f"SELECT entity_kind, entity_id FROM {table} {bounds} ORDER BY entity_kind, entity_id LIMIT ?",
            (*(after or ()), limit),
        )
    ]

    def orphan(source: tuple[str, str | None] | None) -> bool:
        return source is None or source[1] is None or not source[1].strip()

    orphans = []
    for kind, entity_id in keys:
        if should_stop():
            return after, 0
        if kind in CONCEPT_SOURCES and orphan(read_concept_source(conn, kind, entity_id)):
            orphans.append((kind, entity_id))
    deleted = 0
    if orphans:
        conn.execute("BEGIN IMMEDIATE")
        with conn:
            for kind, entity_id in orphans:
                if should_stop():
                    conn.rollback()
                    return after, 0
                source = read_concept_source(conn, kind, entity_id)
                if not orphan(source):
                    continue
                if table == "concept_embeddings":
                    deleted += _purge_concept_embedding(conn, kind, entity_id, source_missing=source is None)
                else:
                    deleted += conn.execute(
                        "DELETE FROM embed_source_lexical WHERE entity_kind = ? AND entity_id = ?", (kind, entity_id)
                    ).rowcount
    return (keys[-1] if len(keys) == limit else None), deleted


def reconciliation_candidates(
    conn: sqlite3.Connection,
    entity_kind: str,
    model_id: str,
    *,
    limit: int,
    expected_dim: int = EMBEDDING_DIM,
    above: object = None,
    below: object = None,
    changed_since: str | None = None,
) -> list[tuple[object, object, object]]:
    """Newest-first ``(key, task_ref, text)`` rows of a kind with no current vector.

    Scan work is paged by source recency before checking vector currency, so
    each statement hashes and probes at most one source page. Keep paging
    until the requested number of stale rows is found or the source runs out.
    Existing vectors and ineligible rows never consume the candidate limit.
    ``above``/``below`` bound INTEGER keys exclusively. ``changed_since``
    selects the changed-text lane, ordered by update time and then key.
    """
    if limit <= 0:
        return []
    table, key, column = CONCEPT_SOURCES[entity_kind]
    conn.create_function("workbay_concept_hash", 1, _concept_hash_or_none, deterministic=True)
    order = RECONCILIATION_RECENCY[table]
    bounds = ["1"]
    params: list[object] = []
    if changed_since is not None:
        order = "updated_at"
        bounds.append("s.updated_at >= ?")
        params.append(changed_since)
    else:
        if above is not None:
            bounds.append(f"s.{key} > ?")
            params.append(above)
        if below is not None:
            bounds.append(f"s.{key} < ?")
            params.append(below)

    identity = (entity_kind, model_id, expected_dim)
    rows = _scan_reconciliation_source(
        conn,
        table=table, key=key, order=order, text=f"s.{column}", where=" AND ".join(bounds),
        eligible=source_row_eligibility_sql(conn, table, alias="s"), params=params, identity=identity, limit=limit,
    )
    if table == "handoff_state" and changed_since is None and len(rows) < limit:
        rows.extend(_scan_reconciliation_source(
            conn,
            table="task_archives", key="task_ref", order="archived_at", text=archive_text_sql("s.snapshot_json", column),
            where="1", eligible="NOT EXISTS (SELECT 1 FROM handoff_state WHERE task_ref = s.task_ref)",
            params=(), identity=identity, limit=limit - len(rows),
        ))
    return rows


def _scan_reconciliation_source(
    conn: sqlite3.Connection,
    *,
    table: str,
    key: str,
    order: str,
    text: str,
    where: str,
    eligible: str,
    params: Sequence[object],
    identity: tuple[str, str, int],
    limit: int,
) -> list[tuple[object, object, object]]:
    """Seek to each source page and retry only the interrupted page."""
    from .scan import max_in_list_items, values_placeholders

    key_columns = f"s.{key}" if key == order else f"s.{order}, s.{key}"
    order_by = f"s.{key} DESC" if key == order else f"s.{order} DESC, s.{key} DESC"
    batch = min(_RECONCILIATION_SOURCE_PAGE_ROWS, max_in_list_items(conn))
    selected: list[tuple[object, object, object]] = []
    after: tuple[object, ...] = ()

    def read_page() -> tuple[list[tuple[object, ...]], list[tuple[object, object, object]]]:
        boundary = f"AND ({key_columns}) < ({', '.join('?' for _ in after)})" if after else ""
        with closing(conn.execute(
            f"SELECT {key_columns} FROM {table} AS s WHERE {where} {boundary} ORDER BY {order_by} LIMIT ?",
            (*params, *after, batch),
        )) as keys:
            page = [tuple(row) for row in keys]
        if not page:
            return [], []
        sql = f"""
            WITH page(source_id) AS ({values_placeholders(len(page), 1)}),
            hashed(source_id, task_ref, body, recency, source_hash) AS MATERIALIZED (
                SELECT s.{key}, s.task_ref, {text}, s.{order}, workbay_concept_hash({text})
                FROM page CROSS JOIN {table} AS s ON s.{key} = page.source_id
                WHERE {eligible}
            )
            SELECT source_id, task_ref, body FROM hashed
            WHERE source_hash IS NOT NULL AND NOT EXISTS (
                SELECT 1 FROM concept_embeddings AS e
                WHERE e.entity_kind = ? AND e.entity_id = CAST(hashed.source_id AS TEXT)
                  AND e.model_id = ? AND e.dim = ? AND e.task_ref = hashed.task_ref
                  AND e.text_hash = hashed.source_hash AND {_USABLE_VECTOR_SQL}
            )
            ORDER BY recency DESC, source_id DESC LIMIT ?"""
        args = (*(row[-1] for row in page), *identity, limit - len(selected))
        with closing(conn.execute(sql, args)) as candidates:
            return page, [(row[0], row[1], row[2]) for row in candidates]

    while len(selected) < limit:
        try:
            page, candidates = read_page()
        except sqlite3.OperationalError as exc:
            deadline = getattr(conn, "_handoff_deadline", None)
            if _partial_reconcile_reason(exc) is None or (deadline is not None and time.monotonic() >= deadline):
                raise
            page, candidates = read_page()
        selected.extend(candidates)
        if len(page) < batch:
            break
        after = page[-1]
    return selected


def _end_deferred_read_txn(conn: sqlite3.Connection) -> None:
    """End any deferred read transaction opened by classify SELECTs.

    Backfill refuses an open caller transaction at entry, so any open txn here
    is our own read snapshot — rollback (not commit) drops it without implying
    durability of foreign work ([RES-01], [DATA-20] / S5-A-05).
    """
    if conn.in_transaction:
        conn.rollback()


@overload
def _provider_embed_batch(
    provider: SupportsEmbed,
    texts: list[str],
    *,
    timeout_seconds: float | None,
    budget_isolated: Literal[False] = False,
) -> np.ndarray: ...


@overload
def _provider_embed_batch(
    provider: SupportsEmbed,
    texts: list[str],
    *,
    timeout_seconds: float | None,
    budget_isolated: Literal[True],
) -> EmbeddingBatchOutcome: ...


def _provider_embed_batch(
    provider: SupportsEmbed,
    texts: list[str],
    *,
    timeout_seconds: float | None,
    budget_isolated: bool = False,
) -> np.ndarray | EmbeddingBatchOutcome:
    """Call ``provider.embed`` with an optional wall-clock timeout.

    When ``timeout_seconds`` is set, a hung provider raises ``TimeoutError`` so
    the whole-run ``db_writer_heartbeat`` context can exit rather than pulse
    forever while inference is stuck ([RES-02]). The bounded loader is a
    shared daemon thread for providers that support it, so retries time out
    against the same in-flight load instead of accumulating threads waiting on
    a provider lock. Other provider loaders retain the generic bounded-worker
    fallback.
    If the provider returns after the caller has timed out, its result is
    discarded, matching the prior future-based path: no later operation can
    safely claim a timed-out result.
    """
    embed: Callable[[list[str]], np.ndarray | EmbeddingBatchOutcome] = provider.embed
    if budget_isolated:
        isolated_embed = getattr(provider, "embed_with_budget_isolation", None)
        if not callable(isolated_embed):
            raise TypeError("provider does not support adaptive budget isolation")
        embed = isolated_embed

    if not _provider_is_warm(provider):
        loader = getattr(provider, "_ensure_loaded", None)
        if callable(loader):
            load_timeout_seconds = resolve_embed_load_timeout_seconds()
            timeout_message = f"provider.load timed out after {load_timeout_seconds}s"
            shared_loader = getattr(provider, "_ensure_loaded_with_timeout", None)
            if callable(shared_loader):
                shared_loader(timeout_seconds=load_timeout_seconds, timeout_message=timeout_message)
            else:
                run_with_daemon_timeout(
                    loader,
                    timeout_seconds=load_timeout_seconds,
                    timeout_message=timeout_message,
                )
    if timeout_seconds is None:
        return embed(texts)
    # A daemon worker lets a timed-out provider remain isolated without making
    # interpreter shutdown wait for it. This bounds every caller's process exit,
    # not just the backfill loop and its writer-heartbeat cleanup.
    return run_with_daemon_timeout(
        lambda: embed(texts),
        timeout_seconds=timeout_seconds,
        timeout_message=f"provider.embed timed out after {timeout_seconds}s (batch size {len(texts)})",
    )


def _provider_embed_backfill_rows(
    provider: SupportsEmbed,
    indexed_texts: list[tuple[int, str]],
    *,
    timeout_seconds: float | None,
) -> tuple[list[tuple[int, np.ndarray]], list[int]]:
    """Embed indexed rows, isolating and identifying single-item budget failures.

    Providers may report an over-ceiling singleton from inside an adaptive
    batch, without exposing its position in the original input. Prefer their
    partial-result interface so already-completed sub-batches are retained;
    legacy providers are bisected after the typed budget error. Other failures
    keep the existing whole-backfill behavior.
    """
    if not indexed_texts:
        return [], []
    if callable(getattr(provider, "embed_with_budget_isolation", None)):
        outcome = _provider_embed_batch(
            provider,
            [text for _index, text in indexed_texts],
            timeout_seconds=timeout_seconds,
            budget_isolated=True,
        )
        if not isinstance(outcome, EmbeddingBatchOutcome):
            raise RuntimeError("provider returned an invalid adaptive budget-isolation result")
        if outcome.vectors.shape[0] != len(outcome.completed_indexes):
            raise RuntimeError(
                "provider returned unexpected batch size "
                f"{outcome.vectors.shape[0]} for {len(outcome.completed_indexes)} completed backfill rows"
            )
        all_indexes = (*outcome.completed_indexes, *outcome.over_ceiling_indexes)
        if len(all_indexes) != len(indexed_texts) or set(all_indexes) != set(range(len(indexed_texts))):
            raise RuntimeError("provider returned incomplete or duplicate adaptive budget-isolation indexes")
        embedded_rows = [
            (indexed_texts[position][0], outcome.vectors[vector_position])
            for vector_position, position in enumerate(outcome.completed_indexes)
        ]
        over_ceiling_indexes = [indexed_texts[position][0] for position in outcome.over_ceiling_indexes]
        return embedded_rows, over_ceiling_indexes

    try:
        vectors = _provider_embed_batch(
            provider,
            [text for _index, text in indexed_texts],
            timeout_seconds=timeout_seconds,
        )
    except EmbeddingBudgetExceeded as exc:
        if len(indexed_texts) == 1:
            if exc.batch != 1:
                raise
            return [], [indexed_texts[0][0]]
        midpoint = len(indexed_texts) // 2
        left_vectors, left_skipped = _provider_embed_backfill_rows(
            provider,
            indexed_texts[:midpoint],
            timeout_seconds=timeout_seconds,
        )
        right_vectors, right_skipped = _provider_embed_backfill_rows(
            provider,
            indexed_texts[midpoint:],
            timeout_seconds=timeout_seconds,
        )
        return left_vectors + right_vectors, left_skipped + right_skipped

    if vectors.shape[0] != len(indexed_texts):
        raise RuntimeError(
            f"provider returned unexpected batch size {vectors.shape[0]} for backfill chunk of {len(indexed_texts)}"
        )
    return [(index, vectors[position]) for position, (index, _text) in enumerate(indexed_texts)], []


_ANCHOR_PROSE_SQL = "prose_residual IS NOT NULL AND TRIM(prose_residual, char(9, 10, 11, 12, 13, 32)) <> ''"
_ANCHOR_VALUES_SQL = "anchor_vector, versioned_anchor_vector, anchor_model_id, anchor_source_hash"


@dataclass(frozen=True)
class _CompactionAnchorSource:
    rowid: int
    compaction_id: str
    task_ref: str
    session_id: str
    created_at: str
    generation: str | None
    source_hash: str
    text: str
    previous_anchor: tuple[object, ...]

    @classmethod
    def from_row(cls, row: sqlite3.Row) -> _CompactionAnchorSource:
        prose = row["prose_residual"]
        return cls(
            row["rowid"],
            row["compaction_id"],
            row["task_ref"],
            row["session_id"],
            row["created_at"],
            row["anchor_row_generation"],
            text_hash(prose),
            truncate_embed_text(prose),
            (row["anchor_vector"], row["versioned_anchor_vector"], row["anchor_model_id"], row["anchor_source_hash"]),
        )


def _compaction_anchor_census(
    conn: sqlite3.Connection, stamp: str, dim: int, *, limit: int | None = 0
) -> tuple[dict[str, int], int, list[_CompactionAnchorSource]]:
    """Classify and select from the same snapshot without decoding vector blobs."""
    total = int(conn.execute("SELECT COUNT(*) FROM session_compactions").fetchone()[0])
    coverage = dict(eligible=0, covered=0, pending=0, skipped_foreign_revision=0)
    sources: list[_CompactionAnchorSource] = []
    for row in conn.execute(
        f"""SELECT rowid, compaction_id, task_ref, session_id, created_at, anchor_row_generation,
                   prose_residual, {_ANCHOR_VALUES_SQL}
            FROM session_compactions WHERE {_ANCHOR_PROSE_SQL} ORDER BY compaction_id"""
    ):
        prose = row["prose_residual"]
        if not isinstance(prose, str) or not prose.strip():
            continue
        vector = row["versioned_anchor_vector"]
        if vector is None:
            vector = row["anchor_vector"]
        stored_stamp = row["anchor_model_id"]
        if vector is not None and stored_stamp != stamp and is_anchor_model_stamp(stored_stamp):
            coverage["skipped_foreign_revision"] += 1
            continue
        coverage["eligible"] += 1
        source_hash = row["anchor_source_hash"]
        if (
            stored_stamp == stamp
            and is_compaction_anchor_blob(vector, dim)
            and (source_hash is None or source_hash == text_hash(prose))
        ):
            coverage["covered"] += 1
        else:
            coverage["pending"] += 1
            if limit is None or len(sources) < limit:
                sources.append(_CompactionAnchorSource.from_row(row))
    empty = total - coverage["eligible"] - coverage["skipped_foreign_revision"]
    return coverage, empty, sources


def _anchor_target_error(target: SemanticTarget, env: Mapping[str, str]) -> AnchorTargetError | None:
    if embedding_policy_disabled(env):
        return "policy_disabled"
    return None if target.is_current(env=env) else "revision_changed"


def _publish_compaction_anchor_batch(
    path: Path,
    db_identity: os.stat_result,
    *,
    batch: list[_CompactionAnchorSource],
    encoded: dict[int, bytes],
    outcomes: dict[int, str],
    previous_failures: Counter[str],
    target: SemanticTarget,
    stamp: str,
    env: Mapping[str, str],
) -> tuple[dict[int, str], str | None]:
    """Publish the verified batch while the source, prior anchor, and serving target still match."""
    if not os.path.samestat(db_identity, path.stat()):
        return {}, "database_replaced"
    deadline = time.monotonic() + HANDOFF_SQLITE_BUSY_TIMEOUT_MS / 1000.0
    with closing(connect_handoff_db(path, existing_only=True, deadline=deadline)) as conn, conn:
        while True:
            # Take the cohort snapshot with other writers free to proceed.
            # A concurrent commit can change coverage or source eligibility.
            data_version = conn.execute("PRAGMA data_version").fetchone()[0]
            conn.execute("BEGIN")
            _assert_schema_version_compatible(conn)
            if not (_compaction_anchor_stamp_schema_present(conn) and _compaction_anchor_health_schema_present(conn)):
                return {}, "anchor_schema_unavailable"
            coverage, _, _ = _compaction_anchor_census(conn, stamp, target.dim)
            conn.commit()

            conn.execute("BEGIN IMMEDIATE")
            if not os.path.samestat(db_identity, path.stat()):
                return {}, "database_replaced"
            if conn.execute("PRAGMA data_version").fetchone()[0] == data_version:
                break
            conn.rollback()
            if time.monotonic() >= deadline:
                return {}, "database_write_failed"

        def record_health(batch_outcomes: dict[int, str]) -> None:
            backfilled = sum(outcome == "backfilled" for outcome in batch_outcomes.values())
            failures = Counter(outcome for outcome in batch_outcomes.values() if outcome != "backfilled")
            record_anchor_backfill_health(
                conn,
                stamp=stamp,
                coverage={
                    **coverage,
                    "covered": coverage["covered"] + backfilled,
                    "pending": coverage["pending"] - backfilled,
                },
                failures=previous_failures + failures,
                made_progress=backfilled > 0,
            )

        error: str | None = _anchor_target_error(target, env) if encoded else None
        if encoded and error is None:
            conn.execute("SAVEPOINT anchor_batch")
            try:
                outcomes = {**outcomes, **_apply_compaction_anchor_batch(conn, batch, encoded, stamp, target.dim)}
                record_health(outcomes)
                error = _anchor_target_error(target, env)
                if error is None:
                    return outcomes, None
            except sqlite3.Error:
                error = "database_write_failed"
            conn.execute("ROLLBACK TO anchor_batch")
        if error is not None:
            outcomes = {**outcomes, **dict.fromkeys(encoded, error)}
        record_health(outcomes)
        return outcomes, error


def _apply_compaction_anchor_batch(
    conn: sqlite3.Connection, batch: list[_CompactionAnchorSource], encoded: dict[int, bytes], stamp: str, dim: int
) -> dict[int, str]:
    outcomes: dict[int, str] = {}
    for index, blob in encoded.items():
        source = batch[index]
        current = conn.execute(
            f"""SELECT prose_residual, {_ANCHOR_VALUES_SQL} FROM session_compactions
                WHERE rowid = ? AND compaction_id = ? AND task_ref = ? AND session_id = ? AND created_at = ?
                  AND anchor_row_generation = ?""",
            (
                source.rowid,
                source.compaction_id,
                source.task_ref,
                source.session_id,
                source.created_at,
                source.generation,
            ),
        ).fetchone()
        if current is None or not isinstance(current[0], str) or text_hash(current[0]) != source.source_hash:
            outcomes[index] = "source_changed"
        elif tuple(current)[1:] != source.previous_anchor:
            outcomes[index] = "anchor_changed"
        else:
            _write_stamped_compaction_anchor(conn, source.rowid, blob, stamp, dim, source_hash=source.source_hash)
            outcomes[index] = "backfilled"
    return outcomes


def _run_compaction_anchor_backfill(
    path: Path,
    *,
    provider: SupportsEmbed | None,
    dry_run: bool,
    batch_size: int,
    max_rows: int | None,
    env: Mapping[str, str] | None,
    receipt: dict[str, Any],
) -> None:
    environment = os.environ if env is None else env
    if embedding_policy_disabled(environment):
        receipt["error_code"] = "policy_disabled"
        return
    # Dry runs can classify a configured revision without an installed model.
    target = semantic_target(provider, env=environment) if dry_run or provider is not None else None
    if target is None and provider is None:
        try:
            provider = _resolve_provider() if env is None else _resolve_provider(env=env)
        except ValueError:
            _log.warning("Compaction anchor backfill could not resolve the provider configuration")
        if provider is not None:
            target = semantic_target(provider, env=environment)
    if target is None:
        receipt["error_code"] = "provider_unavailable"
        return

    try:
        stamp = canonical_anchor_model_id(target)
    except ValueError:
        receipt["error_code"] = "provider_unavailable"
        return
    receipt["anchor_model_id"] = stamp
    db_identity = path.stat()
    deadline = time.monotonic() + HANDOFF_SQLITE_BUSY_TIMEOUT_MS / 1000.0
    with closing(connect_handoff_db(path, read_only=True, deadline=deadline)) as conn:
        conn.execute("BEGIN")
        _assert_schema_version_compatible(conn)
        if not (_compaction_anchor_stamp_schema_present(conn) and _compaction_anchor_health_schema_present(conn)):
            receipt["error_code"] = "anchor_schema_unavailable"
            return
        # Detach the audited cohort and release the snapshot before inference.
        coverage, empty, sources = _compaction_anchor_census(
            conn, stamp, target.dim, limit=0 if dry_run or provider is None else max_rows
        )
        eligible = coverage["pending"]
        selected = eligible if max_rows is None else min(max_rows, eligible)
        receipt.update(
            eligible=eligible,
            already_current=coverage["covered"],
            skipped_empty=empty,
            selected=selected,
            skipped_foreign_revision=coverage["skipped_foreign_revision"],
        )
    if not sources or provider is None:
        return
    previous_failures: Counter[str] = Counter()
    for start in range(0, len(sources), batch_size):
        if target_error := _anchor_target_error(target, environment):
            receipt["error_code"] = target_error
            return
        batch = sources[start : start + batch_size]
        error: str | None = None
        encoded: dict[int, bytes] = {}
        try:
            embedded, over_ceiling = _provider_embed_backfill_rows(
                provider,
                [(index, source.text) for index, source in enumerate(batch)],
                timeout_seconds=DEFAULT_BACKFILL_EMBED_TIMEOUT_SECONDS,
            )
        except Exception as exc:  # noqa: BLE001 - provider failures are reported in the receipt
            _log.warning("Compaction anchor backfill inference failed (%s)", type(exc).__name__)
            error = "timeout" if isinstance(exc, TimeoutError) else embedding_unavailable_reason(exc=exc) or "error"
            outcomes = dict.fromkeys(range(len(batch)), error)
        else:
            outcomes = dict.fromkeys(over_ceiling, "over_ceiling")
            for index, vector in embedded:
                try:
                    encoded[index] = _serialize_compaction_anchor(vector, target.dim)
                except ValueError:
                    outcomes[index] = "invalid_vector"
        try:
            published, apply_error = _publish_compaction_anchor_batch(
                path,
                db_identity,
                batch=batch,
                encoded=encoded,
                outcomes=outcomes,
                previous_failures=previous_failures,
                target=target,
                stamp=stamp,
                env=environment,
            )
        except (OSError, sqlite3.Error, TimeoutError):
            published, apply_error = {}, "database_write_failed"
        if apply_error is not None:
            outcomes.update(dict.fromkeys(encoded, apply_error))
        outcomes.update(published)

        previous_failures.update(outcome for outcome in outcomes.values() if outcome != "backfilled")
        for index, outcome in sorted(outcomes.items()):
            source = batch[index]
            receipt["rows"].append(
                {
                    "compaction_id": source.compaction_id,
                    "task_ref": source.task_ref,
                    "source_hash": source.source_hash,
                    "outcome": outcome,
                }
            )
            receipt["backfilled" if outcome == "backfilled" else "failed"] += 1
        if apply_error is not None or error is not None:
            receipt["error_code"] = apply_error or error
            return


def backfill_compaction_anchors(
    db_path: str | Path,
    *,
    provider: SupportsEmbed | None = None,
    dry_run: bool = False,
    batch_size: int = 32,
    max_rows: int | None = None,
    env: Mapping[str, str] | None = None,
) -> dict[str, Any]:
    """Backfill missing or stale v54 anchors from their retained prose.

    The read-only census reports the full cohort and the selected subset after
    applying ``max_rows``. Real runs report each attempted row and its retained
    prose hash. Dry runs and empty cohorts use only read-only database handles.
    """
    if batch_size < 1:
        raise ValueError("batch_size must be >= 1")
    if max_rows is not None and max_rows < 0:
        raise ValueError("max_rows must be >= 0")
    path = Path(db_path).expanduser().resolve()
    receipt: dict[str, Any] = {
        "dry_run": dry_run,
        "eligible": 0,
        "selected": 0,
        "already_current": 0,
        "backfilled": 0,
        "skipped_empty": 0,
        "skipped_foreign_revision": 0,
        "failed": 0,
        "anchor_model_id": None,
        "error_code": None,
        "rows": [],
    }
    try:
        _run_compaction_anchor_backfill(
            path, provider=provider, dry_run=dry_run, batch_size=batch_size, max_rows=max_rows, env=env, receipt=receipt
        )
    except SchemaVersionMismatchError:
        receipt["error_code"] = "schema_incompatible"
    except (OSError, sqlite3.Error, TimeoutError):
        receipt["error_code"] = "database_unavailable"
    receipt["ok"] = receipt["error_code"] is None and receipt["failed"] == 0
    receipt["embed_health"] = read_embed_health(path, env=env)
    return receipt


def _write_backfill_rows(
    conn: sqlite3.Connection,
    to_store: list[tuple[str, str, str, str, str]],
    embedded_rows: list[tuple[int, np.ndarray]],
    *,
    target: SemanticTarget,
    should_stop: Callable[[], bool] | None = None,
) -> int:
    """Publish derived vectors while the target and source identity/hash are current.

    Shared by offline backfill and the automatic drain. Inference has already
    finished outside a transaction. Source revalidation under IMMEDIATE also
    prevents a concurrent source edit/delete from publishing an obsolete vector.
    """
    stored = 0
    conn.execute("BEGIN IMMEDIATE")
    try:
        if not target.is_current():
            conn.rollback()
            return 0
        for row_index, vector in embedded_rows:
            if should_stop is not None and should_stop():
                conn.rollback()
                return 0
            kind, entity_id, task_ref, _text, new_hash = to_store[row_index]
            if not _source_matches(conn, kind, entity_id, task_ref, new_hash):
                continue
            _upsert_concept_embedding_row(
                conn,
                entity_kind=kind,
                entity_id=entity_id,
                task_ref=task_ref,
                new_hash=new_hash,
                vector=vector,
                model_id=target.model_id,
            )
            stored += 1
        if should_stop is not None and should_stop():
            conn.rollback()
            return 0
        conn.commit()
    except BaseException:
        if conn.in_transaction:
            conn.rollback()
        raise
    return stored


def backfill_concept_embeddings(
    conn: sqlite3.Connection,
    provider: SupportsEmbed,
    *,
    task_ref: str | None = None,
    commit_every: int = 200,
    embed_timeout_seconds: float | None = DEFAULT_BACKFILL_EMBED_TIMEOUT_SECONDS,
    kinds: tuple[str, ...] | None = None,
    limit: int | None = None,
) -> BackfillCounts:
    """Embed every concept missing or stale in ``concept_embeddings``.

    Idempotent + resumable: the ``(text_hash, model_id)`` gate makes a re-run a
    no-op for already-embedded concepts, so an interrupted run resumes by simply
    running again. Returns ``{stored, skipped, empty}`` counts and includes
    ``skipped_over_ceiling`` when an individually over-budget row is skipped.

    ``kinds`` restricts work to that subset of :data:`CONCEPT_ENTITY_KINDS`
    (default: all). ``limit`` is a cap on rows **stored in this run** — already
    embedded / empty rows are classified but do not consume the budget, so
    ``--limit N`` then ``--limit N`` again continues through the remaining
    corpus instead of stalling on the already-written prefix.

    Provider work never runs under the SQLite write lock (internal /
    [RES-02]): each chunk of at most ``commit_every`` concepts is classified
    with short-lived deferred reads, embedded in **one** ``provider.embed``
    call outside any write transaction, then written under ``BEGIN IMMEDIATE``
    and committed. Crash resume is durable at chunk boundaries.

    Memory bound ([DATA-16]; findings 11175, 11610, 12965, 12971, 16890): the
    gather is streamed. Source rows are paged in with one keyset SELECT of at
    most ``commit_every`` rows (:func:`~workbay_handoff_mcp.embeddings.scan.iter_source_concepts`),
    each chunk of ``commit_every`` concepts is classified with one batched
    SELECT, and pages are read between write transactions, never inside one.
    Resident memory is therefore one source page (``commit_every`` rows, each
    with at most three text columns) plus one chunk, its provider batch and its
    vectors: O(``commit_every``), independent of corpus size. ``kinds`` is
    pushed into SQL (tables with no requested kind are not read; only the
    requested text columns are selected) and ``limit`` stops paging once the
    store budget is spent. Not covered by this bound: the one-time legacy
    float32 rewrite below loads only legacy-format rows, and the provider's own
    model/runtime memory is separate (finding 31768).

    Refuses a connection that already has an open transaction: a callee must
    not commit work it did not begin ([RES-01], [RES-06]). Callers must commit
    or rollback before entry.

    Registers as a long-lived DB writer for the whole run (internal) so the
    sidecar reaper can observe this process while a write phase holds the lock.
    Heartbeats are pulsed by the context manager's side thread (default interval
    30s, well under the 300s stale window). ``embed_timeout_seconds`` (default
    300s; pass ``None`` to disable) bounds each provider batch so a hung embed
    fails with ``TimeoutError`` instead of advertising a live writer forever.
    """
    if commit_every < 1:
        raise ValueError(f"commit_every must be >= 1, got {commit_every}")
    if limit is not None and limit < 0:
        raise ValueError(f"limit must be >= 0, got {limit}")

    # Lazy imports: keep the optional embeddings import graph free of the
    # always-on liveness module at module load; reaper/runtime are cheap.
    from workbay_handoff_mcp.db_writer_liveness import db_writer_heartbeat

    # RES-01 / RES-06: never silently end a transaction the caller began.
    # Guard sits above every connection touch (including gather).
    if conn.in_transaction:
        raise RuntimeError(
            "backfill_concept_embeddings refused an open transaction on the caller connection; commit or rollback first"
        )

    counts: BackfillCounts = {"stored": 0, "skipped": 0, "empty": 0}
    target = semantic_target(provider)
    if target is None:
        return counts

    # Requantize leftover float32 rows from stored bytes (no provider) so a
    # resumed backfill reclaims the live corpus instead of skipping it as
    # hash-fresh. Caller owns the connection; commit the rewrite before
    # classify so skip-gate reads see the compact payload.
    rewrite_legacy_float32_payloads(conn)
    if conn.in_transaction:
        conn.commit()

    label = f"concept_embedding_backfill task_ref={task_ref}" if task_ref else "concept_embedding_backfill"
    db_path = get_runtime_config().db_path
    remaining = limit
    with db_writer_heartbeat(db_path, label=label):
        concepts = itertools.chain.from_iterable(iter_source_concepts(conn, task_ref, kinds=kinds, batch=commit_every))
        while (remaining is None or remaining > 0) and target.is_current():
            chunk = list(itertools.islice(concepts, commit_every))
            if not chunk:
                break
            # One classify SELECT per chunk (was one per concept). Writes in
            # this chunk touch only its own pending keys, so the snapshot stays
            # exact for the rest of the chunk after a mid-chunk flush.
            existing_by_key = _existing_hash_and_model_many(
                conn,
                [(kind, entity_id) for kind, entity_id, _tref, text in chunk if text is not None and str(text).strip()],
            )
            chunk_cursor = 0
            while chunk_cursor < len(chunk):
                if remaining is not None and remaining <= 0:
                    break

                # --- classify (reads only; no write transaction) ------------
                to_store: list[tuple[str, str, str, str, str]] = []  # kind, id, tref, text, hash
                while chunk_cursor < len(chunk):
                    if remaining is not None and remaining <= 0:
                        break
                    entity_kind, entity_id, tref, text = chunk[chunk_cursor]
                    chunk_cursor += 1
                    outcome, new_hash = classify_coverage_row(
                        text,
                        existing_by_key.get((entity_kind, entity_id)),
                        target.model_id,
                    )
                    if outcome == "empty":
                        counts["empty"] += 1
                        continue
                    if outcome == "skipped" or new_hash is None:
                        counts["skipped"] += 1
                        continue
                    to_store.append((entity_kind, entity_id, tref, str(text), new_hash))
                    remaining = remaining - 1 if remaining is not None else None

                if not to_store:
                    continue

                # Drop deferred read snapshot before the provider wait so we never
                # hold a transaction across embed ([DATA-20], [RES-02]).
                _end_deferred_read_txn(conn)

                # --- embed (one provider call on success; split only on budget) -
                capped = [truncate_embed_text(text) for *_, text, _hash in to_store]
                embedded_rows, over_ceiling_indexes = _provider_embed_backfill_rows(
                    provider,
                    list(enumerate(capped)),
                    timeout_seconds=embed_timeout_seconds,
                )
                if over_ceiling_indexes:
                    counts["skipped_over_ceiling"] = counts.get("skipped_over_ceiling", 0) + len(over_ceiling_indexes)
                    if remaining is not None:
                        remaining += len(over_ceiling_indexes)
                if not embedded_rows:
                    continue

                # --- write + commit under BEGIN IMMEDIATE ([RES-02], HARM-A-06) --
                counts["stored"] += _write_backfill_rows(conn, to_store, embedded_rows, target=target)
    return counts
