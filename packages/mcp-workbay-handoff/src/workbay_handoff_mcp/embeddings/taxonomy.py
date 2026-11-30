"""Host-side taxonomy projection and offline query expansion (implementation note S7)."""

from __future__ import annotations

import json
import os
import re
import sqlite3
import unicodedata
from collections.abc import Iterator, Sequence
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Literal
from uuid import uuid4

from cryptography.exceptions import InvalidSignature
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PublicKey

from ..shared_schema import (
    _TAXONOMY_TABLES,
    TAXONOMY_SCHEMA_VERSION,
    SchemaVersionMismatchError,
    _assert_schema_version_compatible,
    _enable_handoff_foreign_keys,
    _ensure_taxonomy_supersession_columns,
    _install_taxonomy_schema,
    _taxonomy_schema_present,
    handoff_schema_version,
)
from .health import DEFAULT_STALE_AFTER_MS, utc_now_ms
from .model_pin import (
    EMBEDDING_DIM,
    MODEL_ID,
    PRODUCTION_ANCHOR_MODEL_ID,
    canonical_anchor_model_id,
    is_anchor_model_stamp,
)
from .sources import (
    CONCEPT_BACKFILL_SOURCES,
    SOURCE_ARCHIVES,
    read_source_row,
    retire_taxonomy_observations,
    source_key,
)
from .store import SemanticTarget, resolve_vector_blob, semantic_target
from .vector_codec import text_hash

DEFAULT_BATCH_SIZE = 128
MAX_BATCH_SIZE = 512
MAX_EXPANSIONS = 8
DEFAULT_QUERY_EXPANSIONS = 4
_VERIFY_KEY_ENV = "WORKBAY_TAXONOMY_VERIFY_KEY"
_PHRASE_BREAK = re.compile(r"[\r\n]+|(?<=[.!?])\s+")
_QUERY_TOKEN = re.compile(r"\w+(?:[./:-]\w+)*")
SubjectKind = Literal["term", "alias"]
_SUBJECTS = {
    "term": ("taxonomy_terms", "term_id", "canonical, norm_name, category, definition, canon_ref"),
    "alias": ("taxonomy_aliases", "alias_id", "alias, norm_alias, term_id, provenance"),
}
_SUBJECT_NAMES = {"term": "norm_name", "alias": "norm_alias"}


class TaxonomyError(ValueError):
    """A taxonomy operation could not establish its prerequisites."""


def _normalize(value: str) -> str:
    return " ".join(unicodedata.normalize("NFKC", value).casefold().split())


def _json(value: object) -> str:
    return json.dumps(value, ensure_ascii=True, separators=(",", ":"), sort_keys=True)


def _now() -> str:
    return datetime.now(UTC).isoformat()


def _observation_id(table: str, source_id: str, source_rev: str | None, phrase: str) -> str:
    return text_hash(_json((table, source_id, source_rev, phrase)))


def _require_schema(conn: sqlite3.Connection) -> None:
    try:
        _assert_schema_version_compatible(conn)
    except SchemaVersionMismatchError as exc:
        raise TaxonomyError(str(exc)) from exc
    if handoff_schema_version(conn) < TAXONOMY_SCHEMA_VERSION or not _taxonomy_schema_present(conn):
        raise TaxonomyError("taxonomy requires an initialized v55 handoff database")


@contextmanager
def _write_batch(conn: sqlite3.Connection) -> Iterator[None]:
    if conn.in_transaction:
        raise TaxonomyError("taxonomy writer requires a transaction-free connection")
    _enable_handoff_foreign_keys(conn)
    conn.execute("BEGIN IMMEDIATE")
    try:
        yield
        conn.execute("COMMIT")
    except BaseException:
        if conn.in_transaction:
            conn.execute("ROLLBACK")
        raise


@contextmanager
def _read_snapshot(conn: sqlite3.Connection) -> Iterator[None]:
    own_transaction = not conn.in_transaction
    if own_transaction:
        conn.execute("BEGIN")
    try:
        yield
    finally:
        if own_transaction:
            conn.execute("ROLLBACK")


@dataclass(frozen=True)
class _Source:
    table: str
    key: str
    fields: tuple[tuple[str, str], ...]

    def read(self, conn: sqlite3.Connection, scope: str, source_id: str) -> tuple[object, ...] | None:
        bound = source_key(self.key, source_id)
        if bound is None:
            return None
        row = read_source_row(conn, self.table, self.key, bound, tuple(column for _, column in self.fields))
        return row[1] if row is not None and row[0] == scope else None


_SOURCES = {
    table: _Source(
        table, key, tuple((kind, column) for kind, source, _, column in CONCEPT_BACKFILL_SOURCES if source == table)
    )
    for table, key in (("decisions", "id"), ("review_findings", "id"), ("handoff_state", "task_ref"))
}


def _model_stamp(conn: sqlite3.Connection, model: str, dim: int) -> str | None:
    """Verify the pinned contract or a fresh, configured writer observation."""
    if model in (MODEL_ID, PRODUCTION_ANCHOR_MODEL_ID):
        return PRODUCTION_ANCHOR_MODEL_ID if dim == EMBEDDING_DIM else None

    target = semantic_target(None)
    if target is None or dim != target.dim or target.revision is None:
        return None
    try:
        stamp = canonical_anchor_model_id(target)
    except ValueError:
        return None
    # An unversioned key is admissible only when the configured writer uses
    # that key. The endpoint descriptor and canonical stamp bind its revision.
    if model not in (target.model_id, stamp) or not is_anchor_model_stamp(stamp):
        return None
    now = utc_now_ms()
    verified = conn.execute(
        """SELECT 1 FROM embed_health
           WHERE owner IN ('reconcile', 'drain') AND artifact_state = 'verified' AND runtime_state = 'ready'
             AND health_state <> 'disabled' AND heartbeat_at_ms BETWEEN ? AND ? AND served_revision = ?
             AND CASE WHEN json_valid(counters_json) THEN json_extract(counters_json, '$.model_id') = ?
                 AND json_extract(counters_json, '$.dim') = ? END
           LIMIT 1""",
        (now - DEFAULT_STALE_AFTER_MS, now, target.revision, target.model_id, target.dim),
    ).fetchone()
    return stamp if verified is not None else None


def _approved_model_stamp(model: str, dim: int, digest: str, recorded: object) -> str | None:
    """Match the current vector to model provenance bound into the approval receipt."""
    if not isinstance(recorded, list) or len(recorded) != 3:
        return None
    source_hash, stamp, approved_dim = recorded
    if source_hash != digest or type(approved_dim) is not int or approved_dim != dim or not isinstance(stamp, str):
        return None
    if model in (MODEL_ID, PRODUCTION_ANCHOR_MODEL_ID):
        return stamp if stamp == PRODUCTION_ANCHOR_MODEL_ID and dim == EMBEDDING_DIM else None
    if not is_anchor_model_stamp(stamp):
        return None
    revision = stamp.rpartition("@")[2]
    try:
        current_stamp = canonical_anchor_model_id(SemanticTarget(model, dim, revision))
    except ValueError:
        return None
    return stamp if current_stamp == stamp else None


def _source_projection(
    conn: sqlite3.Connection,
    source: _Source,
    scope: str,
    source_id: str,
    fields: Sequence[object],
    *,
    approved_concepts: dict[str, object] | None = None,
) -> tuple[str, dict[str, tuple[str, bool]]]:
    """Fingerprint source content and current vector lineage, without loading a model."""
    concepts: dict[str, tuple[str, str, int]] = {}
    phrases: dict[str, tuple[str, bool]] = {}
    for (kind, _), value in zip(source.fields, fields, strict=True):
        if not isinstance(value, str) or not value.strip():
            continue
        digest = text_hash(value)
        vector = conn.execute(
            "SELECT model_id, dim, vector FROM concept_embeddings "
            "WHERE entity_kind = ? AND entity_id = ? AND task_ref = ? AND text_hash = ?",
            (kind, source_id, scope, digest),
        ).fetchone()
        if vector is not None:
            model, dim, blob = vector
            if isinstance(model, str) and type(dim) is int and dim > 0 and isinstance(blob, bytes):
                stamp = (
                    _model_stamp(conn, model, dim) if approved_concepts is None
                    else _approved_model_stamp(model, dim, digest, approved_concepts.get(kind))
                )
                if stamp:
                    payload = resolve_vector_blob(conn, blob, digest, model, expected_dim=dim)
                    if len(payload) in (dim, dim * 4):
                        concepts[kind] = (digest, stamp, dim)
        for part in _PHRASE_BREAK.split(value, maxsplit=16)[:16]:
            raw = part.strip()
            if 0 < len(raw) <= 240 and _QUERY_TOKEN.search(raw) and raw.casefold() != "[redacted]":
                norm = _normalize(raw)
                previous = phrases.get(norm)
                phrases[norm] = (
                    previous[0] if previous else raw,
                    kind in concepts or bool(previous and previous[1]),
                )
    revision = _json({"source_hash": text_hash(_json((scope, fields))), "concepts": concepts})
    return revision, phrases


def _refresh_source(
    conn: sqlite3.Connection,
    source: _Source,
    scope: str,
    source_id: str,
    fields: Sequence[object] | None,
    observed_at: str,
) -> tuple[int, int]:
    if fields is None:
        return 0, retire_taxonomy_observations(conn, source.table, source_id, scope)
    source_rev, phrases = _source_projection(conn, source, scope, source_id, fields)
    retired = retire_taxonomy_observations(conn, source.table, source_id, scope, current_revision=source_rev)
    inserted = conn.executemany(
        """INSERT INTO taxonomy_observations
               (obs_id, scope, raw_phrase, norm_phrase, source_table, source_id, source_rev, status, observed_at)
           VALUES (?, ?, ?, ?, ?, ?, ?, 'open', ?)
           ON CONFLICT(obs_id) DO UPDATE SET raw_phrase = excluded.raw_phrase, norm_phrase = excluded.norm_phrase,
               status = CASE WHEN mapped_term_id IS NULL AND mapped_alias_id IS NULL THEN 'open' ELSE 'mapped' END
           WHERE taxonomy_observations.status = 'deleted'""",
        (
            (
                _observation_id(source.table, source_id, source_rev, norm),
                scope,
                raw,
                norm,
                source.table,
                source_id,
                source_rev,
                observed_at,
            )
            for norm, (raw, _) in phrases.items()
        ),
    ).rowcount
    return inserted, retired


def _source_pages(
    conn: sqlite3.Connection, source: _Source, scope: str | None, batch_size: int
) -> Iterator[list[tuple[str, str]]]:
    tables = [(source.table, source.key)]
    if source.table in SOURCE_ARCHIVES:
        tables.append(SOURCE_ARCHIVES[source.table])
    for table, key in tables:
        # The rowid b-tree supports both the range and ordering on integer
        # IDs. Keep scope discovery outside the write transaction.
        rowid_index = "NOT INDEXED" if key == "id" else ""
        scope_filter = "AND task_ref = ?" if scope is not None else ""
        scope_args = (scope,) if scope is not None else ()
        after: str | int | None = None
        while True:
            bound = f"AND {key} > ?" if after is not None else ""
            after_args = (after,) if after is not None else ()
            rows = conn.execute(
                f"SELECT {key}, task_ref FROM {table} {rowid_index} WHERE 1 {scope_filter} {bound} ORDER BY {key} LIMIT ?",
                (*scope_args, *after_args, batch_size),
            ).fetchall()
            if not rows:
                break
            after = rows[-1][0]
            yield [(str(source_id), task_ref) for source_id, task_ref in rows]


def _missing_source_pages(
    conn: sqlite3.Connection, scope: str | None, batch_size: int
) -> Iterator[list[tuple[str, str, str]]]:
    # Look up old observations in the active-source index even if the
    # actual source row has fallen out of the native scans.
    scope_filter = "AND scope = ?" if scope is not None else ""
    scope_args = (scope,) if scope is not None else ()
    after: tuple[str, str, str] | None = None
    while True:
        bound = "AND (scope, source_table, source_id) > (?, ?, ?)" if after is not None else ""
        rows = conn.execute(
            f"""SELECT DISTINCT scope, source_table, source_id FROM taxonomy_observations
                WHERE status <> 'deleted' {scope_filter} {bound}
                ORDER BY scope, source_table, source_id LIMIT ?""",
            (*scope_args, *(after or ()), batch_size),
        ).fetchall()
        if not rows:
            break
        after = (rows[-1][0], rows[-1][1], rows[-1][2])
        missing = [
            (task_ref, table, source_id)
            for task_ref, table, source_id in rows
            if _SOURCES[table].read(conn, task_ref, source_id) is None
        ]
        if missing:
            yield missing


def extract_taxonomy_observations(
    conn: sqlite3.Connection, *, scope: str | None = None, batch_size: int = DEFAULT_BATCH_SIZE
) -> dict[str, int]:
    """Reconcile a task or the workspace in bounded transactions on an idle writer."""
    if not 1 <= batch_size <= MAX_BATCH_SIZE:
        raise TaxonomyError(f"taxonomy batch size must be between 1 and {MAX_BATCH_SIZE}")
    _require_schema(conn)
    if conn.in_transaction:
        raise TaxonomyError("taxonomy writer requires a transaction-free connection")
    observed_at = _now()
    observed = retired = 0
    for source in _SOURCES.values():
        for rows in _source_pages(conn, source, scope, batch_size):
            with _write_batch(conn):
                for source_id, task_ref in rows:
                    fields = source.read(conn, task_ref, source_id)
                    added, removed = _refresh_source(conn, source, task_ref, source_id, fields, observed_at)
                    observed += added
                    retired += removed
    for missing in _missing_source_pages(conn, scope, batch_size):
        with _write_batch(conn):
            for task_ref, table, source_id in missing:
                if _SOURCES[table].read(conn, task_ref, source_id) is None:
                    retired += retire_taxonomy_observations(conn, table, source_id, task_ref)
    return {"observed": observed, "retired": retired}


def _lineage(
    conn: sqlite3.Connection, scope: str, obs_ids: Sequence[str], *, require_vector: bool, approved: bool = False
) -> list[dict[str, str]]:
    if not obs_ids:
        raise TaxonomyError("taxonomy subject requires source observations")
    bindings = []
    current_sources: dict[tuple[str, str, str | None], tuple[str, dict[str, tuple[str, bool]]]] = {}
    for obs_id in sorted(set(obs_ids)):
        row = conn.execute(
            """SELECT source_table, source_id, source_rev, norm_phrase FROM taxonomy_observations
               WHERE obs_id = ? AND scope = ? AND raw_phrase IS NOT NULL AND status IN ('open', 'mapped')""",
            (obs_id, scope),
        ).fetchone()
        if row is None:
            raise TaxonomyError("taxonomy observation is unavailable in this scope")
        table, source_id, source_rev, norm = row
        projection_key = (table, source_id, source_rev if approved else None)
        if projection_key not in current_sources:
            source = _SOURCES[table]
            current = source.read(conn, scope, source_id)
            if current is None:
                raise TaxonomyError("taxonomy source no longer exists")
            approved_concepts = None
            if approved:
                try:
                    recorded = json.loads(source_rev)
                except json.JSONDecodeError as exc:
                    raise TaxonomyError("taxonomy observation has invalid model lineage") from exc
                if not isinstance(recorded, dict) or not isinstance(recorded.get("concepts"), dict):
                    raise TaxonomyError("taxonomy observation has invalid model lineage")
                approved_concepts = recorded["concepts"]
            current_sources[projection_key] = _source_projection(
                conn, source, scope, source_id, current, approved_concepts=approved_concepts,
            )
        revision, phrases = current_sources[projection_key]
        if (
            source_rev != revision
            or norm not in phrases
            or obs_id != _observation_id(table, source_id, revision, norm)
            or (require_vector and not phrases[norm][1])
        ):
            raise TaxonomyError("taxonomy observation lacks current source and model lineage")
        bindings.append(
            dict(obs_id=obs_id, source_table=table, source_id=source_id, source_rev=source_rev, norm_phrase=norm)
        )
    return bindings


def propose_taxonomy_term(
    conn: sqlite3.Connection,
    *,
    scope: str,
    canonical: str,
    category: str,
    definition: str,
    observation_ids: Sequence[str],
    canon_ref: str | None = None,
) -> str:
    """Stage a scoped term and bind its source observations."""
    norm = _normalize(canonical)
    if not norm:
        raise TaxonomyError("taxonomy term needs a canonical name")
    term_id = uuid4().hex
    with _write_batch(conn):
        _require_schema(conn)
        bindings = _lineage(conn, scope, observation_ids, require_vector=False)
        conn.execute(
            """INSERT INTO taxonomy_terms
                   (term_id, scope, canonical, norm_name, category, definition, status, canon_ref, updated_at)
               VALUES (?, ?, ?, ?, ?, ?, 'proposed', ?, ?)""",
            (term_id, scope, canonical, norm, category, definition, canon_ref, _now()),
        )
        for binding in bindings:
            cur = conn.execute(
                "UPDATE taxonomy_observations SET mapped_term_id = ?, status = 'mapped' "
                "WHERE obs_id = ? AND mapped_term_id IS NULL",
                (term_id, binding["obs_id"]),
            )
            if cur.rowcount != 1:
                raise TaxonomyError("taxonomy observation already belongs to a term proposal")
    return term_id


def propose_taxonomy_alias(
    conn: sqlite3.Connection,
    *,
    scope: str,
    alias: str,
    term_id: str,
    observation_ids: Sequence[str],
) -> str:
    """Stage an alias with explicit observation references and a scope-checked target."""
    norm = _normalize(alias)
    if not norm:
        raise TaxonomyError("taxonomy alias needs a name")
    alias_id = uuid4().hex
    with _write_batch(conn):
        _require_schema(conn)
        bindings = _lineage(conn, scope, observation_ids, require_vector=False)
        conn.execute(
            """INSERT INTO taxonomy_aliases (alias_id, scope, alias, norm_alias, term_id, status, provenance, updated_at)
               VALUES (?, ?, ?, ?, ?, 'proposed', ?, ?)""",
            (alias_id, scope, alias, norm, term_id, _json([binding["obs_id"] for binding in bindings]), _now()),
        )
    return alias_id


def _subject(
    conn: sqlite3.Connection, subject_kind: SubjectKind, subject_id: str, *, status: str
) -> tuple[int, str, dict[str, object], list[dict[str, str]]]:
    table, key, fields = _SUBJECTS[subject_kind]
    row = conn.execute(
        f"SELECT revision, scope, {fields} FROM {table} WHERE {key} = ? AND status = ?", (subject_id, status)
    ).fetchone()
    if row is None:
        raise TaxonomyError(f"taxonomy subject must be {status}")
    revision, scope, *values = row
    content: dict[str, object] = dict(zip(fields.split(", "), values, strict=True))
    if subject_kind == "term":
        obs_ids = [
            entry[0]
            for entry in conn.execute(
                "SELECT obs_id FROM taxonomy_observations WHERE mapped_term_id = ?", (subject_id,)
            )
        ]
    else:
        term_id, provenance = values[2:]
        target = conn.execute(
            """SELECT t.revision, t.approval_id FROM taxonomy_terms t
               JOIN taxonomy_approvals p ON p.approval_id = t.approval_id AND p.subject_kind = 'term'
                 AND p.subject_id = t.term_id AND p.subject_rev = t.revision
               WHERE t.term_id = ? AND t.scope = ? AND t.status = 'approved'""",
            (term_id, scope),
        ).fetchone()
        if target is None:
            raise TaxonomyError("taxonomy alias requires an approved target")
        if status == "proposed" and not _subject_is_current(conn, "term", term_id):
            raise TaxonomyError("taxonomy alias target lacks current approval lineage")
        content.update(target_rev=target[0], target_approval_id=target[1])
        try:
            obs_ids = json.loads(provenance)
        except json.JSONDecodeError as exc:
            raise TaxonomyError("taxonomy alias has invalid observation references") from exc
        if not isinstance(obs_ids, list) or any(not isinstance(obs_id, str) for obs_id in obs_ids):
            raise TaxonomyError("taxonomy alias has invalid observation references")
    return revision, scope, content, _lineage(conn, scope, obs_ids, require_vector=True, approved=status == "approved")


def _grant_payload(
    grant_id: str,
    operator: str,
    kind: SubjectKind,
    subject_id: str,
    subject: tuple[int, str, dict[str, object], list[dict[str, str]]],
    supersession: tuple[str, int] | None = None,
) -> str:
    revision, scope, content, lineage = subject
    grant = {
        "schema": "workbay/taxonomy-grant@1",
        "grant_id": grant_id,
        "operator": operator,
        "subject_kind": kind,
        "subject_id": subject_id,
        "subject_rev": revision,
        "scope": scope,
        "subject": content,
        "lineage": lineage,
    }
    if supersession is not None:
        grant.update(supersedes_subject_id=supersession[0], supersedes_subject_rev=supersession[1])
    return _json(grant)


def _supersession_binding(
    conn: sqlite3.Connection,
    kind: SubjectKind,
    scope: str,
    normalized_name: object,
    previous_id: str | None,
    previous_rev: int | None,
) -> tuple[str, int] | None:
    if previous_id is None and previous_rev is None:
        return None
    if (
        not isinstance(previous_id, str)
        or not previous_id
        or previous_id != previous_id.strip()
        or type(previous_rev) is not int
        or previous_rev < 1
    ):
        raise TaxonomyError("invalid taxonomy supersession binding")

    table, key, _ = _SUBJECTS[kind]
    name_column = _SUBJECT_NAMES[kind]
    previous = conn.execute(
        f"""SELECT 1 FROM {table} s JOIN taxonomy_approvals p ON s.approval_id = p.approval_id
            AND p.subject_kind = ? AND p.subject_id = s.{key} AND p.subject_rev = s.revision
            WHERE s.{key} = ? AND s.revision = ? AND s.scope = ? AND s.{name_column} = ? AND s.status = 'approved'""",
        (kind, previous_id, previous_rev, scope, normalized_name),
    ).fetchone()
    if previous is None:
        raise TaxonomyError("taxonomy supersession requires the approved revision of the same scoped name")
    return previous_id, previous_rev


def taxonomy_approval_payload(
    conn: sqlite3.Connection,
    *,
    grant_id: str,
    subject_kind: SubjectKind,
    subject_id: str,
    subject_rev: int,
    operator: str,
    supersedes_subject_id: str | None = None,
    supersedes_subject_rev: int | None = None,
) -> bytes:
    """Read the canonical bytes for an operator to review and sign outside WorkBay."""
    if (
        subject_kind not in _SUBJECTS
        or type(subject_rev) is not int
        or subject_rev < 1
        or any(
            not isinstance(value, str) or not value or value != value.strip()
            for value in (grant_id, subject_id, operator)
        )
    ):
        raise TaxonomyError("invalid taxonomy grant binding")
    with _read_snapshot(conn):
        _require_schema(conn)
        subject = _subject(conn, subject_kind, subject_id, status="proposed")
        if subject[0] != subject_rev:
            raise TaxonomyError("taxonomy proposal revision changed")
        _, scope, content, _ = subject
        supersession = _supersession_binding(
            conn,
            subject_kind,
            scope,
            content[_SUBJECT_NAMES[subject_kind]],
            supersedes_subject_id,
            supersedes_subject_rev,
        )
        return _grant_payload(grant_id, operator, subject_kind, subject_id, subject, supersession).encode("ascii")


def approve_taxonomy_subject(
    conn: sqlite3.Connection,
    *,
    grant_id: str,
    subject_kind: SubjectKind,
    subject_id: str,
    subject_rev: int,
    operator: str,
    signature: bytes | None = None,
    supersedes_subject_id: str | None = None,
    supersedes_subject_rev: int | None = None,
) -> int:
    """Consume an Ed25519 grant under the configured host verifier and return its revision."""
    try:
        verifier = Ed25519PublicKey.from_public_bytes(bytes.fromhex(os.environ.get(_VERIFY_KEY_ENV, "")))
    except ValueError as exc:
        raise TaxonomyError("taxonomy operator verifier key is unavailable or invalid") from exc
    if not isinstance(signature, bytes) or not signature:
        raise TaxonomyError("taxonomy operator signature is required")
    with _write_batch(conn):
        _require_schema(conn)
        if conn.execute("SELECT 1 FROM taxonomy_approvals WHERE grant_id = ?", (grant_id,)).fetchone():
            raise TaxonomyError("taxonomy grant was already consumed")
        payload = taxonomy_approval_payload(
            conn,
            grant_id=grant_id,
            subject_kind=subject_kind,
            subject_id=subject_id,
            subject_rev=subject_rev,
            operator=operator,
            supersedes_subject_id=supersedes_subject_id,
            supersedes_subject_rev=supersedes_subject_rev,
        )
        try:
            verifier.verify(signature, payload)
        except InvalidSignature as exc:
            raise TaxonomyError("taxonomy operator signature could not be verified") from exc
        approval_id, approved_at = text_hash(payload.decode("ascii")), _now()
        conn.execute(
            """INSERT INTO taxonomy_approvals
                   (approval_id, grant_id, subject_kind, subject_id, subject_rev, operator, signature, approved_at)
               VALUES (?, ?, ?, ?, ?, ?, ?, ?)""",
            (approval_id, grant_id, subject_kind, subject_id, subject_rev, operator, signature, approved_at),
        )
        table, key, _ = _SUBJECTS[subject_kind]
        if supersedes_subject_id is not None:
            _ensure_taxonomy_supersession_columns(conn)
            conn.execute(
                "UPDATE taxonomy_approvals SET supersedes_subject_id = ?, supersedes_subject_rev = ? WHERE approval_id = ?",
                (supersedes_subject_id, supersedes_subject_rev, approval_id),
            )
            conn.execute(
                f"UPDATE {table} SET status = ?, updated_at = ? WHERE {key} = ?",
                ("deprecated" if subject_kind == "term" else "rejected", approved_at, supersedes_subject_id),
            )
        conn.execute(
            f"UPDATE {table} SET status = 'approved', approval_id = ?, updated_at = ? WHERE {key} = ?",
            (approval_id, approved_at, subject_id),
        )
        if subject_kind == "alias":
            conn.execute(
                """UPDATE taxonomy_observations
                   SET mapped_alias_id = ?, status = 'mapped'
                   WHERE obs_id IN (SELECT value FROM taxonomy_aliases a, json_each(a.provenance) WHERE a.alias_id = ?)
                     AND norm_phrase = (SELECT norm_alias FROM taxonomy_aliases WHERE alias_id = ?)""",
                (subject_id, subject_id, subject_id),
            )
        rev_id = conn.execute("INSERT INTO taxonomy_revisions(created_at) VALUES (?) RETURNING rev_id", (approved_at,))
        return int(rev_id.fetchone()[0])


def _revision_id(conn: sqlite3.Connection) -> int | None:
    row = conn.execute("SELECT MAX(rev_id) FROM taxonomy_revisions").fetchone()
    return None if row[0] is None else int(row[0])


def taxonomy_status(conn: sqlite3.Connection, *, scope: str | None = None) -> dict[str, object]:
    """Inspect the projection without bootstrapping or writing to the database."""
    with _read_snapshot(conn):
        _require_schema(conn)
        return {
            "rev_id": _revision_id(conn),
            **{
                table.removeprefix("taxonomy_"): dict(
                    conn.execute(
                        f"SELECT status, COUNT(*) FROM {table} WHERE (? IS NULL OR scope = ?) GROUP BY status",
                        (scope, scope),
                    ).fetchall()
                )
                for table in ("taxonomy_observations", "taxonomy_terms", "taxonomy_aliases")
            },
        }


def rebuild_taxonomy(conn: sqlite3.Connection, *, batch_size: int = DEFAULT_BATCH_SIZE) -> dict[str, int]:
    """Rebuild an unpublished projection from evidence, leaving signed receipts intact."""
    if not 1 <= batch_size <= MAX_BATCH_SIZE:
        raise TaxonomyError(f"taxonomy batch size must be between 1 and {MAX_BATCH_SIZE}")
    with _write_batch(conn):
        _require_schema(conn)
        if conn.execute("SELECT 1 FROM taxonomy_approvals LIMIT 1").fetchone():
            raise TaxonomyError(
                "taxonomy rebuild would discard signed approvals; use taxonomy-extract to refresh evidence"
            )
        for table in _TAXONOMY_TABLES:
            conn.execute(f"DROP TABLE {table}")
        _install_taxonomy_schema(conn)
    return extract_taxonomy_observations(conn, batch_size=batch_size)


@dataclass(frozen=True)
class QueryExpansion:
    query: str
    expansions: tuple[str, ...] = ()
    rev_id: int | None = None

    @property
    def queries(self) -> tuple[str, ...]:
        """Run the original query first, keeping its exact identifiers intact."""
        return (self.query, *self.expansions)


def expand_query_with_approved_taxonomy(
    conn: sqlite3.Connection,
    query: str,
    *,
    scope: str,
    enabled: bool = False,
    max_expansions: int = DEFAULT_QUERY_EXPANSIONS,
) -> QueryExpansion:
    """Read scoped, approved expansions from one snapshot."""
    if not enabled:
        return QueryExpansion(query)
    cap = max(0, min(max_expansions, MAX_EXPANSIONS))
    query_tokens = _QUERY_TOKEN.findall(_normalize(query))
    query_token_set = set(query_tokens)
    exact_ids = set(_QUERY_TOKEN.findall(query))

    def contains(phrase: str) -> bool:
        tokens = _QUERY_TOKEN.findall(phrase)
        size = len(tokens)
        return (
            bool(size)
            and tokens[0] in query_token_set
            and any(query_tokens[start : start + size] == tokens for start in range(len(query_tokens) - size + 1))
        )

    with _read_snapshot(conn):
        _require_schema(conn)
        rev_id = _revision_id(conn)
        if not cap or not query_tokens or rev_id is None:
            return QueryExpansion(query, rev_id=rev_id)
        candidates: dict[str, tuple[int, str]] = {}
        current_terms: dict[str, bool] = {}
        for term_id, canonical, norm_name, alias_id, alias, norm_alias in conn.execute(
            """SELECT t.term_id, t.canonical, t.norm_name, a.alias_id, a.alias, a.norm_alias
               FROM taxonomy_terms t
               LEFT JOIN taxonomy_aliases a ON a.term_id = t.term_id AND a.scope = t.scope AND a.status = 'approved'
               WHERE t.scope = ? AND t.status = 'approved'""",
            (scope,),
        ):
            term_exact = term_id in exact_ids
            alias_exact = alias_id in exact_ids
            term_match = term_exact or contains(norm_name)
            alias_match = alias_exact or (norm_alias is not None and contains(norm_alias))
            if not (term_match or alias_match):
                continue
            if term_id not in current_terms:
                current_terms[term_id] = _subject_is_current(conn, "term", term_id)
            if not current_terms[term_id]:
                continue
            alias_live = alias_id is not None and _subject_is_current(conn, "alias", alias_id)
            exact = term_exact or (alias_exact and alias_live)
            if (term_match or (alias_match and alias_live)) and not contains(norm_name):
                candidate = (0 if exact else 1, canonical)
                candidates[norm_name] = min(candidate, candidates.get(norm_name, candidate))
            if alias_live and norm_alias is not None and not contains(norm_alias):
                candidate = (0 if exact else 1, alias)
                candidates[norm_alias] = min(candidate, candidates.get(norm_alias, candidate))
        ordered = sorted(candidates.values())
        return QueryExpansion(query, tuple(text for _, text in ordered[:cap]), rev_id)


def _subject_is_current(conn: sqlite3.Connection, kind: SubjectKind, subject_id: str) -> bool:
    table, key, _ = _SUBJECTS[kind]
    receipt_cursor = conn.execute(
        f"""SELECT p.*
            FROM {table} s JOIN taxonomy_approvals p ON s.approval_id = p.approval_id
             AND p.subject_kind = ? AND p.subject_id = s.{key} AND p.subject_rev = s.revision
            WHERE s.{key} = ?""",
        (kind, subject_id),
    )
    receipt = receipt_cursor.fetchone()
    if receipt is None:
        return False
    try:
        subject = _subject(conn, kind, subject_id, status="approved")
    except TaxonomyError:
        return False
    stored = dict(zip((column[0] for column in receipt_cursor.description), receipt, strict=True))
    previous_id, previous_rev = stored.get("supersedes_subject_id"), stored.get("supersedes_subject_rev")
    supersession = None
    if previous_id is not None or previous_rev is not None:
        if not isinstance(previous_id, str) or type(previous_rev) is not int:
            return False
        supersession = (previous_id, previous_rev)
    payload = _grant_payload(stored["grant_id"], stored["operator"], kind, subject_id, subject, supersession)
    return text_hash(payload) == stored["approval_id"]
