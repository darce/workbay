"""OffloadPassAdmission: the receipt store behind ``workbay lane preflight|submit|collect``.

Realizes ``docs/specs/tla/OffloadPassAdmission.tla`` (Decision #50707). One
lane runs a bounded set of offload passes keyed by ``(task_ref, lane_id,
pass_id)``. The ``offload_pass_receipts`` row in handoff.db is the system of
record [DATA-14]; its wire shape is ``workbay/lane-receipt@1``.

Receipt states (an absent row is the spec's ``none``)::

    none -> reserved -> running -> sealed -> collected
    none -> refused                    (admission refused)
    reserved -> refused                (SettleReservation)
    running -> abandoned               (ReconcileRunning)

Spec action -> function:

* ``Preflight``          :func:`preflight` (pure read through ``bounded_handoff_read``)
* ``SubmitFresh``        :func:`submit` on an absent row: one CAS step [CON-11]
* ``SubmitReplay``       :func:`submit` on a present row: no store write [FLOW-05]
* ``ProvisionSandbox``   :func:`mark_sandbox_live`
* ``PrepareStart``       :func:`prepare_start` (returns a volatile :class:`StartPermit`)
* ``LaunchWorker``       :func:`record_worker_launch` (consumes the permit; call before spawning)
* ``SettleReservation``  :func:`settle_reservation`
* ``SealReceipt``        :func:`seal_receipt` (status and digest in one row write)
* ``ReconcileRunning``   :func:`reconcile_running` (abandons; never re-grants a start [RES-19])
* ``Harvest``            :func:`collect` without ``ack_digest`` (pure read)
* ``AckCollect``         :func:`collect` with ``ack_digest`` (sealed -> collected)
* ``ReclaimSandbox``     :func:`reclaim_sandbox` (only for a terminal row)

The spec's ``Eligible`` predicate is :func:`_ineligible_reasons`; preflight and
submit both call it, so preflight answers ``eligible`` exactly when a submit in
the same state would reserve (``PreflightPredictsAdmission``). Submit evaluates
it inside the same ``BEGIN IMMEDIATE`` transaction that inserts the row, and a
partial unique index backs ``SingleActivePassPerLane``.

The custody fence (``CustodyFence``) is held when the lane row names an
``owner_agent`` other than the submitting owner. An anonymous submit against a
lane with a named owner is therefore refused (fail closed).

SQLite triggers enforce the legal receipt edges, the immutable request and
content digests, ``AtMostOneWorkerPerPass``, ``SandboxOnlyForAdmittedPass`` and
``ReclaimOnlyTerminalReceipt``, so a write that skips this module still cannot
take an illegal step.

Deviation from the model: the spec has one existing lane. A submit naming a
lane that does not resolve to exactly one ``worktree_lanes`` row has no receipt
keyspace, so it is refused without a durable row.

Every handle comes from ``connect_handoff_db`` or ``bounded_handoff_read``; this
module never calls ``sqlite3.connect`` itself.
"""

from __future__ import annotations

import re
import sqlite3
import time
from collections.abc import Callable, Iterator, Mapping
from contextlib import closing, contextmanager
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, TypeVar

from workbay_handoff_mcp.shared_schema import bounded_handoff_read, connect_handoff_db

RECEIPT_SCHEMA = "workbay/lane-receipt@1"
RECEIPT_TABLE = "offload_pass_receipts"

RESERVED = "reserved"
RUNNING = "running"
SEALED = "sealed"
COLLECTED = "collected"
REFUSED = "refused"
ABANDONED = "abandoned"
ACTIVE_STATES = frozenset({RESERVED, RUNNING})
SEALED_STATES = frozenset({SEALED, COLLECTED})
TERMINAL_STATES = frozenset({COLLECTED, REFUSED, ABANDONED})

SANDBOX_NONE = "none"
SANDBOX_LIVE = "live"
SANDBOX_RECLAIMED = "reclaimed"

# Refusal kinds stored on a refused row, in precedence order.
REFUSAL_CUSTODY_HELD = "custody_held"
REFUSAL_LANE_NOT_ACTIVE = "lane_not_active"
REFUSAL_OTHER_PASS_ACTIVE = "other_pass_active"

_READ_DEADLINE_S = 2.0
_WRITE_DEADLINE_S = 5.0
_IDENTITY = re.compile(r"[A-Za-z0-9][A-Za-z0-9._:/@+-]{0,255}")
_DIGEST = re.compile(r"(?:sha256:)?([0-9a-f]{64})")

T = TypeVar("T")

_SCHEMA_SQL = (
    f"""
    CREATE TABLE IF NOT EXISTS {RECEIPT_TABLE} (
        task_ref        TEXT NOT NULL,
        lane_id         TEXT NOT NULL,
        pass_id         TEXT NOT NULL,
        state           TEXT NOT NULL
                        CHECK (state IN ('reserved', 'running', 'sealed', 'collected', 'refused', 'abandoned')),
        request_digest  TEXT NOT NULL,
        content_digest  TEXT,
        output_ref      TEXT,
        refusal_kind    TEXT,
        sandbox         TEXT NOT NULL DEFAULT 'none' CHECK (sandbox IN ('none', 'live', 'reclaimed')),
        workers_started INTEGER NOT NULL DEFAULT 0 CHECK (workers_started IN (0, 1)),
        created_at      TEXT NOT NULL,
        updated_at      TEXT NOT NULL,
        PRIMARY KEY (task_ref, lane_id, pass_id),
        CHECK ((state IN ('sealed', 'collected')) = (content_digest IS NOT NULL)),
        CHECK ((state = 'refused') = (refusal_kind IS NOT NULL))
    )
    """,
    # SingleActivePassPerLane as a structural backstop to the CAS guard.
    f"""
    CREATE UNIQUE INDEX IF NOT EXISTS {RECEIPT_TABLE}_one_active
    ON {RECEIPT_TABLE} (task_ref, lane_id) WHERE state IN ('reserved', 'running')
    """,
    # First delivery writes only reserved or refused, with nothing provisioned.
    f"""
    CREATE TRIGGER IF NOT EXISTS {RECEIPT_TABLE}_insert_guard
    BEFORE INSERT ON {RECEIPT_TABLE}
    WHEN NEW.state NOT IN ('reserved', 'refused') OR NEW.sandbox <> 'none' OR NEW.workers_started <> 0
    BEGIN SELECT RAISE(ABORT, 'offload_pass_receipt_illegal_insert'); END
    """,
    # Legal edges only; identity and both digests are immutable once bound.
    f"""
    CREATE TRIGGER IF NOT EXISTS {RECEIPT_TABLE}_update_guard
    BEFORE UPDATE ON {RECEIPT_TABLE}
    WHEN NEW.task_ref IS NOT OLD.task_ref OR NEW.lane_id IS NOT OLD.lane_id OR NEW.pass_id IS NOT OLD.pass_id
      OR NEW.request_digest IS NOT OLD.request_digest
      OR NEW.created_at IS NOT OLD.created_at
      OR (OLD.content_digest IS NOT NULL AND NEW.content_digest IS NOT OLD.content_digest)
      OR (OLD.refusal_kind IS NOT NULL AND NEW.refusal_kind IS NOT OLD.refusal_kind)
      OR (NEW.state IS NOT OLD.state AND OLD.state || '>' || NEW.state NOT IN (
            'reserved>running', 'reserved>refused', 'running>sealed', 'running>abandoned', 'sealed>collected'))
      OR (OLD.state = 'running' AND NEW.state = 'sealed' AND OLD.workers_started <> 1)
      OR (NEW.workers_started IS NOT OLD.workers_started AND NOT (
            OLD.workers_started = 0 AND NEW.workers_started = 1 AND OLD.state = 'running' AND NEW.state = 'running'))
      OR (NEW.sandbox IS NOT OLD.sandbox AND NOT (
            (OLD.sandbox = 'none' AND NEW.sandbox = 'live' AND OLD.state = 'reserved' AND NEW.state = 'reserved')
            OR (OLD.sandbox = 'live' AND NEW.sandbox = 'reclaimed'
                AND OLD.state IN ('collected', 'refused', 'abandoned') AND NEW.state = OLD.state)))
    BEGIN SELECT RAISE(ABORT, 'offload_pass_receipt_illegal_update'); END
    """,
)


class AdmissionError(ValueError):
    """A caller argument cannot name a pass (usage error, nothing is read or written)."""


@dataclass(frozen=True, slots=True)
class PassKey:
    task_ref: str
    lane_id: str
    pass_id: str


@dataclass(frozen=True, slots=True)
class LaneRow:
    task_ref: str
    lane_id: str
    status: str
    owner_agent: str | None


@dataclass(frozen=True, slots=True)
class LaneReceipt:
    """One ``workbay/lane-receipt@1`` row."""

    task_ref: str
    lane_id: str
    pass_id: str
    state: str
    request_digest: str
    content_digest: str | None
    output_ref: str | None
    refusal_kind: str | None
    sandbox: str
    workers_started: int
    created_at: str
    updated_at: str

    @property
    def key(self) -> PassKey:
        return PassKey(self.task_ref, self.lane_id, self.pass_id)

    def to_json(self) -> dict[str, Any]:
        return {
            "schema": RECEIPT_SCHEMA,
            "task_ref": self.task_ref,
            "lane_id": self.lane_id,
            "pass_id": self.pass_id,
            "state": self.state,
            "request_digest": self.request_digest,
            "content_digest": self.content_digest,
            "output_ref": self.output_ref,
            "refusal_kind": self.refusal_kind,
            "sandbox": self.sandbox,
            "workers_started": self.workers_started,
            "created_at": self.created_at,
            "updated_at": self.updated_at,
        }


class StartPermit:
    """Volatile, single-use permission to launch the worker for one running pass.

    It lives only in the launcher's memory, so a crash loses it, exactly as the
    spec's ``startPermit``. The durable ``workers_started`` column is the
    second, crash-surviving guard.
    """

    __slots__ = ("key", "_consumed")

    def __init__(self, key: PassKey) -> None:
        self.key = key
        self._consumed = False

    @property
    def consumed(self) -> bool:
        return self._consumed

    def _consume(self) -> None:
        if self._consumed:
            raise AdmissionError("start permit already consumed")
        self._consumed = True


@dataclass(frozen=True, slots=True)
class WorkerObservation:
    """What the reconciler observed about the pass's worker process and sandbox."""

    alive: bool
    output_present: bool


@dataclass(frozen=True, slots=True)
class StepResult:
    """Outcome of one launcher step: whether it wrote, and the row it left."""

    applied: bool
    receipt: LaneReceipt | None
    reason: str | None = None


# --- argument normalization -------------------------------------------------


def normalize_identity(value: str, *, field: str) -> str:
    if not isinstance(value, str) or _IDENTITY.fullmatch(value) is None:
        raise AdmissionError(f"{field} must match {_IDENTITY.pattern}")
    return value


def normalize_digest(value: str, *, field: str) -> str:
    match = _DIGEST.fullmatch(value.strip().lower()) if isinstance(value, str) else None
    if match is None:
        raise AdmissionError(f"{field} must be sha256:<64 lowercase hex>")
    return f"sha256:{match.group(1)}"


def _optional_identity(value: str | None, *, field: str) -> str | None:
    return None if value is None else normalize_identity(value, field=field)


def _now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="microseconds")


# --- SQL helpers (connection supplied by the caller) ------------------------


def _table_exists(conn: sqlite3.Connection) -> bool:
    row = conn.execute("SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?", (RECEIPT_TABLE,)).fetchone()
    return row is not None


def _ensure_schema(conn: sqlite3.Connection) -> None:
    for statement in _SCHEMA_SQL:
        conn.execute(statement)


def _resolve_lanes(conn: sqlite3.Connection, lane_id: str, task_ref: str | None) -> list[LaneRow]:
    rows = conn.execute(
        "SELECT task_ref, lane_id, status, owner_agent FROM worktree_lanes "
        "WHERE lane_id = ? AND (? IS NULL OR task_ref = ?) ORDER BY task_ref LIMIT 2",
        (lane_id, task_ref, task_ref),
    ).fetchall()
    return [LaneRow(str(r[0]), str(r[1]), str(r[2]), None if r[3] is None else str(r[3])) for r in rows]


def _receipt_from_row(row: Any) -> LaneReceipt:
    return LaneReceipt(
        task_ref=row[0],
        lane_id=row[1],
        pass_id=row[2],
        state=row[3],
        request_digest=row[4],
        content_digest=row[5],
        output_ref=row[6],
        refusal_kind=row[7],
        sandbox=row[8],
        workers_started=int(row[9]),
        created_at=row[10],
        updated_at=row[11],
    )


_RECEIPT_COLUMNS = (
    "task_ref, lane_id, pass_id, state, request_digest, content_digest, output_ref, refusal_kind, "
    "sandbox, workers_started, created_at, updated_at"
)


def _load_receipt(conn: sqlite3.Connection, key: PassKey) -> LaneReceipt | None:
    if not _table_exists(conn):
        return None
    row = conn.execute(
        f"SELECT {_RECEIPT_COLUMNS} FROM {RECEIPT_TABLE} WHERE task_ref = ? AND lane_id = ? AND pass_id = ?",
        (key.task_ref, key.lane_id, key.pass_id),
    ).fetchone()
    return None if row is None else _receipt_from_row(row)


def _other_active(conn: sqlite3.Connection, key: PassKey) -> bool:
    if not _table_exists(conn):
        return False
    row = conn.execute(
        f"SELECT 1 FROM {RECEIPT_TABLE} WHERE task_ref = ? AND lane_id = ? AND pass_id <> ? "
        "AND state IN (?, ?) LIMIT 1",
        (key.task_ref, key.lane_id, key.pass_id, RESERVED, RUNNING),
    ).fetchone()
    return row is not None


def custody_held(lane: LaneRow, owner: str | None) -> bool:
    """``custodyHeld``: the lane names an owner and it is not the caller."""
    holder = (lane.owner_agent or "").strip()
    return bool(holder) and holder != owner


def _ineligible_reasons(lane: LaneRow, owner: str | None, *, other_active: bool) -> tuple[str, ...]:
    """The spec's ``Eligible(p)``, as the ordered list of failed conjuncts (empty when eligible)."""
    reasons: list[str] = []
    if custody_held(lane, owner):
        reasons.append(REFUSAL_CUSTODY_HELD)
    if lane.status != "active":
        reasons.append(REFUSAL_LANE_NOT_ACTIVE)
    if other_active:
        reasons.append(REFUSAL_OTHER_PASS_ACTIVE)
    return tuple(reasons)


def _lane_for_key(conn: sqlite3.Connection, key: PassKey) -> LaneRow | None:
    lanes = _resolve_lanes(conn, key.lane_id, key.task_ref)
    return lanes[0] if len(lanes) == 1 else None


def _update(
    conn: sqlite3.Connection,
    key: PassKey,
    set_sql: str,
    set_params: tuple[Any, ...],
    where_sql: str,
    where_params: tuple[Any, ...],
) -> bool:
    """One compare-and-swap row write: applies only when ``where_sql`` still holds."""
    cursor = conn.execute(
        f"UPDATE {RECEIPT_TABLE} SET {set_sql}, updated_at = ? "
        f"WHERE task_ref = ? AND lane_id = ? AND pass_id = ? AND {where_sql}",
        (*set_params, _now(), key.task_ref, key.lane_id, key.pass_id, *where_params),
    )
    return cursor.rowcount == 1


# --- transactions -----------------------------------------------------------


@contextmanager
def _write_txn(db_path: Path) -> Iterator[sqlite3.Connection]:
    """One ``BEGIN IMMEDIATE`` transaction on an existing handoff.db [CON-11]."""
    with closing(
        connect_handoff_db(db_path, existing_only=True, deadline=time.monotonic() + _WRITE_DEADLINE_S)
    ) as conn:
        conn.execute("BEGIN IMMEDIATE")
        try:
            _ensure_schema(conn)
            yield conn
        except BaseException:
            conn.rollback()
            raise
        conn.commit()


def _read(db_path: Path, reader: Callable[[sqlite3.Connection], T]) -> T:
    return bounded_handoff_read(db_path, reader, deadline=time.monotonic() + _READ_DEADLINE_S)


def _lane_failure(lanes: list[LaneRow]) -> str | None:
    if not lanes:
        return "lane_not_found"
    if len(lanes) > 1:
        return "lane_ambiguous"
    return None


# --- verbs: preflight, submit, collect --------------------------------------


@dataclass(frozen=True, slots=True)
class PreflightResult:
    lane_failure: str | None
    lane: LaneRow | None
    reasons: tuple[str, ...]
    receipt: LaneReceipt | None

    @property
    def eligible(self) -> bool:
        return self.lane_failure is None and not self.reasons


def preflight(
    db_path: str | Path,
    *,
    lane_id: str,
    pass_id: str,
    owner: str | None = None,
    task_ref: str | None = None,
) -> PreflightResult:
    """``Preflight(p)``: evaluate the admission predicate. Writes nothing."""
    lane_id = normalize_identity(lane_id, field="lane_id")
    pass_id = normalize_identity(pass_id, field="pass_id")
    task_ref = _optional_identity(task_ref, field="task_ref")

    def reader(conn: sqlite3.Connection) -> PreflightResult:
        lanes = _resolve_lanes(conn, lane_id, task_ref)
        failure = _lane_failure(lanes)
        if failure is not None:
            return PreflightResult(failure, None, (), None)
        lane = lanes[0]
        key = PassKey(lane.task_ref, lane_id, pass_id)
        reasons = _ineligible_reasons(lane, owner, other_active=_other_active(conn, key))
        return PreflightResult(None, lane, reasons, _load_receipt(conn, key))

    return _read(Path(db_path), reader)


@dataclass(frozen=True, slots=True)
class SubmitResult:
    """``outcome`` is ``reserved``, ``refused``, ``replayed``, ``conflict`` or a lane failure."""

    outcome: str
    receipt: LaneReceipt | None


def submit(
    db_path: str | Path,
    *,
    lane_id: str,
    pass_id: str,
    request_digest: str,
    owner: str | None = None,
    task_ref: str | None = None,
) -> SubmitResult:
    """``SubmitFresh`` / ``SubmitReplay``: one CAS step on the receipt row."""
    lane_id = normalize_identity(lane_id, field="lane_id")
    pass_id = normalize_identity(pass_id, field="pass_id")
    task_ref = _optional_identity(task_ref, field="task_ref")
    request_digest = normalize_digest(request_digest, field="request_digest")
    with _write_txn(Path(db_path)) as conn:
        lanes = _resolve_lanes(conn, lane_id, task_ref)
        failure = _lane_failure(lanes)
        if failure is not None:
            return SubmitResult(failure, None)
        lane = lanes[0]
        key = PassKey(lane.task_ref, lane_id, pass_id)
        existing = _load_receipt(conn, key)
        if existing is not None:
            # [FLOW-05] replay: the bound digest returns the stored row, another
            # digest is a typed conflict. Neither writes the store.
            return SubmitResult("replayed" if existing.request_digest == request_digest else "conflict", existing)
        reasons = _ineligible_reasons(lane, owner, other_active=_other_active(conn, key))
        now = _now()
        conn.execute(
            f"INSERT INTO {RECEIPT_TABLE} (task_ref, lane_id, pass_id, state, request_digest, refusal_kind, "
            "created_at, updated_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
            (key.task_ref, lane_id, pass_id, REFUSED if reasons else RESERVED, request_digest,
             reasons[0] if reasons else None, now, now),
        )
        receipt = _load_receipt(conn, key)
    return SubmitResult(REFUSED if reasons else RESERVED, receipt)


@dataclass(frozen=True, slots=True)
class CollectResult:
    """``outcome`` is ``harvest``, ``acked``, ``already_collected``, ``not_sealed``,
    ``ack_digest_mismatch``, ``receipt_not_found`` or a lane failure."""

    outcome: str
    receipt: LaneReceipt | None

    @property
    def ok(self) -> bool:
        return self.outcome in {"harvest", "acked", "already_collected"}


def _classify_collect(receipt: LaneReceipt | None, ack_digest: str | None) -> str:
    if receipt is None:
        return "receipt_not_found"
    if receipt.state not in SEALED_STATES:  # ReadyToCollect: sealed only
        return "not_sealed"
    if ack_digest is None:
        return "harvest" if receipt.state == SEALED else "already_collected"
    if ack_digest != receipt.content_digest:
        return "ack_digest_mismatch"
    return "acked" if receipt.state == SEALED else "already_collected"


def collect(
    db_path: str | Path,
    *,
    lane_id: str,
    pass_id: str,
    task_ref: str | None = None,
    ack_digest: str | None = None,
) -> CollectResult:
    """``Harvest`` (no ack: pure read) or ``AckCollect`` (ack names the harvested digest)."""
    lane_id = normalize_identity(lane_id, field="lane_id")
    pass_id = normalize_identity(pass_id, field="pass_id")
    task_ref = _optional_identity(task_ref, field="task_ref")
    if ack_digest is not None:
        ack_digest = normalize_digest(ack_digest, field="ack_digest")

    def locate(conn: sqlite3.Connection) -> tuple[str | None, LaneReceipt | None]:
        lanes = _resolve_lanes(conn, lane_id, task_ref)
        failure = _lane_failure(lanes)
        if failure is not None:
            return failure, None
        return None, _load_receipt(conn, PassKey(lanes[0].task_ref, lane_id, pass_id))

    if ack_digest is None:
        failure, receipt = _read(Path(db_path), locate)
        return CollectResult(failure or _classify_collect(receipt, None), receipt)
    with _write_txn(Path(db_path)) as conn:
        failure, receipt = locate(conn)
        if failure is not None:
            return CollectResult(failure, None)
        outcome = _classify_collect(receipt, ack_digest)
        if outcome == "acked":
            assert receipt is not None
            if not _update(conn, receipt.key, "state = ?", (COLLECTED,), "state = ? AND content_digest = ?",
                           (SEALED, ack_digest)):
                raise sqlite3.IntegrityError("sealed receipt changed under BEGIN IMMEDIATE")
            receipt = _load_receipt(conn, receipt.key)
    return CollectResult(outcome, receipt)


def read_receipt(db_path: str | Path, key: PassKey) -> LaneReceipt | None:
    return _read(Path(db_path), lambda conn: _load_receipt(conn, key))


# --- launcher, reconciler and reclaimer steps -------------------------------


def mark_sandbox_live(db_path: str | Path, key: PassKey) -> StepResult:
    """``ProvisionSandbox``: record the sandbox for a reserved row (call after creating it)."""
    with _write_txn(Path(db_path)) as conn:
        receipt = _load_receipt(conn, key)
        if receipt is None or receipt.state != RESERVED:
            return StepResult(False, receipt, "not_reserved")
        if receipt.sandbox == SANDBOX_LIVE:
            return StepResult(False, receipt, "already_live")
        applied = _update(conn, key, "sandbox = ?", (SANDBOX_LIVE,), "state = ? AND sandbox = ?", (RESERVED, SANDBOX_NONE))
        return StepResult(applied, _load_receipt(conn, key), None if applied else "sandbox_not_provisionable")


def prepare_start(db_path: str | Path, key: PassKey, *, owner: str | None = None) -> tuple[StartPermit | None, StepResult]:
    """``PrepareStart``: reserved -> running, re-checking custody and lane status.

    Returns a permit only for the call that wrote ``running``; a replay on a
    running row never grants a second start [RES-19].
    """
    with _write_txn(Path(db_path)) as conn:
        receipt = _load_receipt(conn, key)
        if receipt is None or receipt.state != RESERVED:
            return None, StepResult(False, receipt, "not_reserved")
        if receipt.sandbox != SANDBOX_LIVE:
            return None, StepResult(False, receipt, "sandbox_not_live")
        lane = _lane_for_key(conn, key)
        if lane is None:
            return None, StepResult(False, receipt, "lane_not_found")
        reasons = _ineligible_reasons(lane, owner, other_active=False)
        if reasons:
            return None, StepResult(False, receipt, reasons[0])
        if not _update(conn, key, "state = ?", (RUNNING,), "state = ?", (RESERVED,)):
            return None, StepResult(False, receipt, "not_reserved")
        return StartPermit(key), StepResult(True, _load_receipt(conn, key))


def record_worker_launch(db_path: str | Path, permit: StartPermit) -> StepResult:
    """``LaunchWorker``: consume the permit and durably count the launch.

    Call this *before* spawning the worker: a crash after the write and before
    the spawn leaves a running row with no worker and no output, which
    :func:`reconcile_running` abandons.
    """
    permit._consume()
    with _write_txn(Path(db_path)) as conn:
        applied = _update(conn, permit.key, "workers_started = ?", (1,), "state = ? AND workers_started = ?", (RUNNING, 0))
        return StepResult(applied, _load_receipt(conn, permit.key), None if applied else "launch_not_permitted")


def settle_reservation(db_path: str | Path, key: PassKey, *, owner: str | None = None) -> StepResult:
    """``SettleReservation``: reserved -> refused when custody is held or the lane left active."""
    with _write_txn(Path(db_path)) as conn:
        receipt = _load_receipt(conn, key)
        if receipt is None or receipt.state != RESERVED:
            return StepResult(False, receipt, "not_reserved")
        lane = _lane_for_key(conn, key)
        if lane is None:
            reason = REFUSAL_LANE_NOT_ACTIVE
        else:
            settle = _ineligible_reasons(lane, owner, other_active=False)
            if not settle:
                return StepResult(False, receipt, "reservation_still_eligible")
            reason = settle[0]
        applied = _update(conn, key, "state = ?, refusal_kind = ?", (REFUSED, reason), "state = ?", (RESERVED,))
        return StepResult(applied, _load_receipt(conn, key))


def seal_receipt(db_path: str | Path, key: PassKey, *, content_digest: str, output_ref: str | None = None,
                 observation: WorkerObservation) -> StepResult:
    """``SealReceipt``: running -> sealed with its digest in one row write [DATA-14].

    The caller must have observed the worker exit cleanly with output. A replay
    with the sealed digest is a no-op; any other digest is refused.
    """
    content_digest = normalize_digest(content_digest, field="content_digest")
    with _write_txn(Path(db_path)) as conn:
        receipt = _load_receipt(conn, key)
        if receipt is not None and receipt.state in SEALED_STATES:
            reason = "already_sealed" if receipt.content_digest == content_digest else "sealed_digest_immutable"
            return StepResult(False, receipt, reason)
        if receipt is None or receipt.state != RUNNING:
            return StepResult(False, receipt, "not_running")
        if observation.alive or not observation.output_present:
            return StepResult(False, receipt, "worker_not_exited_with_output")
        applied = _update(
            conn, key, "state = ?, content_digest = ?, output_ref = ?", (SEALED, content_digest, output_ref),
            "state = ? AND workers_started = 1", (RUNNING,),
        )
        return StepResult(applied, _load_receipt(conn, key), None if applied else "no_worker_launched")


def reconcile_running(db_path: str | Path, key: PassKey, *, observation: WorkerObservation,
                      outstanding_permit: StartPermit | None = None) -> StepResult:
    """``ReconcileRunning``: running -> abandoned when no permit, no live worker and no output.

    Idempotent [RES-19]: it only ever abandons, never re-grants a start.
    """
    with _write_txn(Path(db_path)) as conn:
        receipt = _load_receipt(conn, key)
        if receipt is None or receipt.state != RUNNING:
            return StepResult(False, receipt, "not_running")
        if outstanding_permit is not None and outstanding_permit.key == key and not outstanding_permit.consumed:
            return StepResult(False, receipt, "start_permit_outstanding")
        if observation.alive:
            return StepResult(False, receipt, "worker_alive")
        if observation.output_present:
            return StepResult(False, receipt, "worker_output_present")
        applied = _update(conn, key, "state = ?", (ABANDONED,), "state = ?", (RUNNING,))
        return StepResult(applied, _load_receipt(conn, key))


def reclaim_sandbox(db_path: str | Path, key: PassKey) -> StepResult:
    """``ReclaimSandbox``: record the reclaim only for a terminal row (call before deleting)."""
    with _write_txn(Path(db_path)) as conn:
        receipt = _load_receipt(conn, key)
        if receipt is None or receipt.sandbox != SANDBOX_LIVE:
            return StepResult(False, receipt, "sandbox_not_live")
        if receipt.state not in TERMINAL_STATES:
            return StepResult(False, receipt, "receipt_not_terminal")
        applied = _update(conn, key, "sandbox = ?", (SANDBOX_RECLAIMED,), "sandbox = ? AND state IN (?, ?, ?)",
                          (SANDBOX_LIVE, COLLECTED, REFUSED, ABANDONED))
        return StepResult(applied, _load_receipt(conn, key))


# --- CLI envelopes ----------------------------------------------------------

_LANE_FAILURE_KINDS: Mapping[str, str] = {"lane_not_found": "lane_not_found", "lane_ambiguous": "lane_ambiguous"}


def _refusal(source: str, kind: str, reason: str, **extra: Any) -> dict[str, Any]:
    return {"ok": False, "source": source, "error": {"kind": kind, "reason": reason}, **extra}


def _receipt_json(receipt: LaneReceipt | None) -> dict[str, Any] | None:
    return None if receipt is None else receipt.to_json()


def _refused_receipt_kind(receipt: LaneReceipt) -> str:
    return "custody_held" if receipt.refusal_kind == REFUSAL_CUSTODY_HELD else "admission_refused"


def preflight_envelope(db_path: str | Path, **kwargs: Any) -> dict[str, Any]:
    source = "workbay lane preflight"
    result = preflight(db_path, **kwargs)
    reasons = (result.lane_failure,) if result.lane_failure else result.reasons
    return {
        "ok": True,
        "source": source,
        "schema": RECEIPT_SCHEMA,
        "lane_id": kwargs["lane_id"],
        "pass_id": kwargs["pass_id"],
        "task_ref": result.lane.task_ref if result.lane else kwargs.get("task_ref"),
        "verdict": "eligible" if result.eligible else "ineligible",
        "reasons": list(reasons),
        "receipt": _receipt_json(result.receipt),
    }


def submit_envelope(db_path: str | Path, **kwargs: Any) -> dict[str, Any]:
    source = "workbay lane submit"
    result = submit(db_path, **kwargs)
    receipt = result.receipt
    if receipt is None:
        return _refusal(source, _LANE_FAILURE_KINDS[result.outcome], result.outcome, receipt=None)
    if result.outcome == "conflict":
        return _refusal(source, "request_conflict", "request_digest_mismatch", outcome="conflict",
                        receipt=receipt.to_json())
    if receipt.state == REFUSED:
        assert receipt.refusal_kind is not None
        return _refusal(source, _refused_receipt_kind(receipt), receipt.refusal_kind, outcome=result.outcome,
                        receipt=receipt.to_json())
    return {"ok": True, "source": source, "schema": RECEIPT_SCHEMA, "outcome": result.outcome,
            "receipt": receipt.to_json()}


def collect_envelope(db_path: str | Path, **kwargs: Any) -> dict[str, Any]:
    source = "workbay lane collect"
    result = collect(db_path, **kwargs)
    receipt = _receipt_json(result.receipt)
    if result.ok:
        return {"ok": True, "source": source, "schema": RECEIPT_SCHEMA, "outcome": result.outcome,
                "receipt": receipt}
    if result.outcome in _LANE_FAILURE_KINDS:
        return _refusal(source, _LANE_FAILURE_KINDS[result.outcome], result.outcome, receipt=None)
    if result.outcome == "receipt_not_found":
        return _refusal(source, "receipt_not_found", result.outcome, receipt=None)
    return _refusal(source, "illegal_transition", result.outcome, outcome=result.outcome, receipt=receipt)


__all__ = [
    "RECEIPT_SCHEMA",
    "RECEIPT_TABLE",
    "AdmissionError",
    "CollectResult",
    "LaneReceipt",
    "LaneRow",
    "PassKey",
    "PreflightResult",
    "StartPermit",
    "StepResult",
    "SubmitResult",
    "WorkerObservation",
    "collect",
    "collect_envelope",
    "custody_held",
    "mark_sandbox_live",
    "normalize_digest",
    "normalize_identity",
    "prepare_start",
    "preflight",
    "preflight_envelope",
    "read_receipt",
    "reclaim_sandbox",
    "reconcile_running",
    "record_worker_launch",
    "seal_receipt",
    "settle_reservation",
    "submit",
    "submit_envelope",
]
