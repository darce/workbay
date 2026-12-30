"""Native review source custody for branch and linked-worktree retirement.

The charged ledger subject and the Git source are separate identities. The
ledger serializes admission, while the protected dispatch receipt identifies
the source. Neither Git ancestry nor a terminal lane proves a review settled.
"""

from __future__ import annotations

import fcntl
import json
import os
import re
import stat
import subprocess
import time
from collections.abc import Iterator
from contextlib import ExitStack, contextmanager
from contextvars import ContextVar
from dataclasses import dataclass, field
from pathlib import Path

from . import review_cycle_dispatch as cycle
from .lane_close_observation import read_native_ledger, unique_json
from .review_cycle_holds import receipt_name
from .review_cycle_ledger import KINDS, ReviewCycleLedger, _encoded, _Hold
from .transport_ref import is_transport_ref

ACTIVE = "review_dispatch_active"
UNKNOWN = "review_dispatch_unknown"
_LEDGER = "review_cycle_ledger.json"
_DISPATCHES = "review_cycle_dispatch"
_RECEIPT_LIMIT = 4 * 1024 * 1024
_INVENTORY_BYTES = 128 * 1024 * 1024
_INVENTORY_ENTRIES = 100_000
_INVENTORY_SECONDS = 60.0
_PROBE_SECONDS = 5.0
_OID = re.compile(r"[0-9a-f]{40}")
_RECEIPT_NAME = re.compile(r"[0-9a-f]{64}\.json")
_DISPATCH_NONCE = re.compile(r"[0-9]+-[0-9a-f]{16}")
_NON_RESERVED_DECISIONS = frozenset({
    "approval_required",
    "cycle_budget_stop",
    "ledger_hold",
    "review_budget_exhausted",
})
_TERMINAL = {"settled", "cycle_budget_stop"}
# These are the fields the canonical ledger advances after reservation.
_SETTLEMENT_FIELDS = {
    "completion", "outcome_class", "settled_sequence", "settlement_status", "provider_refusal", "round_charged",
}
_Stamp = tuple[int, ...]
_Generation = tuple[_Stamp | None, ...]


class _Uncertain(ValueError):
    """Native authority could not establish a complete source inventory."""


class _ReceiptUnusable(ValueError):
    """One receipt file could not be read or validated."""

    def __init__(self, cause: str, receipt: dict | None = None):
        super().__init__(cause)
        self.cause = cause
        self.receipt = receipt


_READ_ERRORS = (OSError, ValueError, TypeError, KeyError, AttributeError, RecursionError, subprocess.SubprocessError, _Hold)


def _stamp(info: os.stat_result) -> _Stamp:
    return (info.st_dev, info.st_ino, info.st_mode, info.st_uid, info.st_nlink,
            info.st_size, info.st_mtime_ns, info.st_ctime_ns)


def _stat(path: Path) -> os.stat_result | None:
    try:
        return path.lstat()
    except FileNotFoundError:
        return None


def _generation(private: Path) -> _Generation:
    result: list[_Stamp | None] = []
    for path in (private, private / _LEDGER, private / _DISPATCHES):
        info = _stat(path)
        if info is None:
            result.append(None)
            continue
        directory = path.name != _LEDGER
        valid = stat.S_ISDIR(info.st_mode) if directory else stat.S_ISREG(info.st_mode)
        # Native mkdir and flock creation use the repository's umask (including
        # group-shared checkouts). The ledger and receipt bytes themselves are
        # owner-authored files. Never follow aliases or accept world-write paths.
        forbidden = 0o002 if directory else 0o022
        if (not valid or info.st_uid != os.geteuid() or info.st_mode & forbidden
                or not info.st_mode & stat.S_IRUSR or (directory and not info.st_mode & stat.S_IXUSR)):
            raise _Uncertain("authority_unreadable")
        if not directory and info.st_nlink != 1:
            raise _Uncertain("ledger_identity")
        result.append(_stamp(info))
    return tuple(result)


@dataclass
class ReviewCustody:
    """One derived inventory, with authority generations for act-time comparison."""

    generation: _Generation = ()
    # Local refs and absolute managed checkout paths cannot collide. None
    # denotes a live managed reservation with an unprovable checkout path.
    holds: dict[str | None, str] = field(default_factory=dict)
    unknown: str = ""
    # Held receipts are also checked for in-place changes. Native publishers
    # replace files atomically, changing the directory generation. Terminal
    # history cannot start a new transport without reserve.
    watched: dict[Path, _Stamp] = field(default_factory=dict)
    settled_sources: dict[str, list[tuple[Path, _Stamp]]] = field(default_factory=dict)
    unpublished_locks: list[Path] = field(default_factory=list)
    # Unsettled or unpublished-receipt items: (lock_path, busy_cause, must_exist).
    open_source_locks: list[tuple[Path, str, bool]] = field(default_factory=list)

    def refusal(self, branch_ref: str, worktree_path: Path | str | None = None) -> str:
        refusal = self.unknown or self.holds.get(branch_ref, "")
        if refusal:
            return refusal
        keys = [branch_ref]
        if worktree_path is not None:
            if refusal := self.holds.get(None, ""):
                return refusal
            try:
                checkout = Path(worktree_path).absolute()
                keys.extend((str(checkout), str(checkout.resolve())))
            except (OSError, RuntimeError, ValueError):
                return f"{UNKNOWN}:worktree_identity"
        # Even a settled receipt for the candidate must still be readable and
        # unchanged. Unrelated terminal records need no per-branch I/O.
        try:
            for key in keys:
                if refusal := self.holds.get(key, ""):
                    return refusal
                if any(_stamp(path.lstat()) != stamp for path, stamp in self.settled_sources.get(key, ())):
                    return f"{UNKNOWN}:receipt_changed"
        except OSError:
            return f"{UNKNOWN}:receipt_unreadable"
        return ""

    def unchanged(self, private: Path) -> bool:
        if self.generation != _generation(private):
            return False
        return all((info := _stat(path)) is not None and _stamp(info) == stamp
                   for path, stamp in self.watched.items())


_MEMO: ContextVar[dict[Path, ReviewCustody] | None] = ContextVar("review_dispatch_custody_memo", default=None)


@contextmanager
def custody_batch() -> Iterator[None]:
    """Reuse one read-only history join for a batch while its native inputs persist."""
    token = _MEMO.set({}) if _MEMO.get() is None else None
    try:
        yield
    finally:
        if token is not None:
            _MEMO.reset(token)


def _branch_refs(value: object) -> set[str]:
    """Include literal short names and Git's qualified/ambiguity-shortened spellings."""
    if not isinstance(value, str) or not value:
        return set()
    # Git ref components, including non-ASCII characters, are case-sensitive.
    if (any(ord(ch) < 32 or ord(ch) == 127 or ch in " ~^:?*[\\" for ch in value)
            or ".." in value or "@{" in value or value.endswith(".")
            or any(not part or part.startswith(".") or part.endswith(".lock") for part in value.split("/"))):
        return set()
    refs = {f"refs/heads/{value}"}
    if value.startswith("refs/heads/"):
        refs.add(value)
    elif value.startswith("heads/"):
        refs.add(f"refs/{value}")
    return refs


def _row_state(row: dict, dispatch_id: str) -> str:
    if (row.get("dispatch_id") != dispatch_id or not isinstance(row.get("subject_branch"), str)
            or not row["subject_branch"] or row.get("kind") not in KINDS):
        raise _Uncertain("ledger_identity")
    decision = row.get("decision")
    if decision != "reserved" and decision not in _NON_RESERVED_DECISIONS:
        raise _Uncertain("ledger_decision")
    if row.get("completion") is None:
        if (row.get("outcome_class") != "pending" or row.get("settlement_status") is not None
                or row.get("settled_sequence") is not None or row.get("legacy_source") is not None):
            raise _Uncertain("ledger_pending_state")
        return "pending" if decision == "reserved" else "not_reserved"
    completion = row["completion"]
    if (decision != "reserved" or not isinstance(completion, dict)
            or not isinstance(completion.get("outcome"), str) or not completion["outcome"]
            or row.get("outcome_class") not in {"verdict", "infra_stop"}
            or row.get("settlement_status") not in _TERMINAL
            or type(row.get("settled_sequence")) is not int or row["settled_sequence"] <= 0):
        raise _Uncertain("ledger_settlement")
    if completion["outcome"] in {"remote_job_pending", "still_running"}:
        raise _Uncertain("ledger_settlement_pending")
    return "finished"


def _receipt_binding(receipt: dict, row: dict, path: Path) -> None:
    identity = {key: row[key] for key in ("dispatch_id", "subject_branch", "kind")}
    decision = receipt.get("decision")
    original = decision.get("row") if isinstance(decision, dict) else None
    if (receipt.get("identity") != identity or path.name != receipt_name(row["dispatch_id"])
            or row["decision"] != "reserved" or not isinstance(original, dict)
            or decision.get("status") != "reserved" or original.get("outcome_class") != "pending"
            or "completion" not in original or original["completion"] is not None
            or original.get("settled_sequence") is not None or original.get("settlement_status") is not None
            or _encoded({k: v for k, v in row.items() if k not in _SETTLEMENT_FIELDS})
            != _encoded({k: v for k, v in original.items() if k not in _SETTLEMENT_FIELDS})):
        raise _ReceiptUnusable("receipt_reservation_mismatch", receipt)


def _read_receipt(path: Path, info: os.stat_result) -> dict:
    if (not stat.S_ISREG(info.st_mode) or info.st_uid != os.geteuid() or info.st_nlink != 1
            or info.st_mode & 0o022 or not info.st_mode & stat.S_IRUSR or info.st_size > _RECEIPT_LIMIT):
        raise _ReceiptUnusable("receipt_unreadable")
    raw = cycle._bounded_regular_bytes(path, _RECEIPT_LIMIT)
    after = _stat(path)
    if after is None or _stamp(after) != _stamp(info):
        raise _Uncertain("receipt_changed")
    if raw is None:
        raise _ReceiptUnusable("receipt_unreadable")
    if len(raw) != info.st_size:
        raise _Uncertain("receipt_changed")
    try:
        receipt = json.loads(raw, object_pairs_hook=unique_json)
    except (UnicodeDecodeError, ValueError, RecursionError) as exc:
        raise _ReceiptUnusable("receipt_json") from exc
    if not isinstance(receipt, dict):
        raise _ReceiptUnusable("receipt_shape")
    return receipt


def _lock_fd(path: Path, *, create: bool = False) -> int:
    flags = os.O_RDWR | os.O_CREAT | os.O_EXCL if create else os.O_RDONLY
    fd = os.open(path, flags | os.O_NOFOLLOW | os.O_NONBLOCK, 0o600)
    try:
        _verify_lock(path, fd)
    except BaseException:
        os.close(fd)
        raise
    return fd


def _verify_lock(path: Path, fd: int) -> None:
    info = os.fstat(fd)
    named = _stat(path)
    if (named is None or not stat.S_ISREG(info.st_mode) or info.st_uid != os.geteuid() or info.st_nlink != 1
            or info.st_mode & 0o002 or not info.st_mode & stat.S_IRUSR or _stamp(info) != _stamp(named)):
        raise _Uncertain("lock_identity")


def _probe_lock(path: Path) -> str:
    """Non-blocking shared probe of a dispatch lock.

    Returns ``"free"``, ``"busy"``, or ``"missing"``. Because
    ``LOCK_SH | LOCK_NB`` never waits, it cannot deadlock with writers that
    acquire ``dispatch.lock`` before ``ledger.lock`` (CON-13).
    """
    try:
        fd = _lock_fd(path)
    except FileNotFoundError:
        return "missing"
    try:
        try:
            fcntl.flock(fd, fcntl.LOCK_SH | fcntl.LOCK_NB)
        except BlockingIOError:
            return "busy"
        _verify_lock(path, fd)
        return "free"
    finally:
        os.close(fd)


def _unusable_receipt_refs(row: dict, receipt: dict | None) -> set[str]:
    """Refs still named by the ledger row and the readable rest of a broken receipt."""
    refs = _branch_refs(row["subject_branch"])
    if not isinstance(receipt, dict):
        return refs
    refs.update(_branch_refs(receipt.get("source_branch")))
    managed_source = receipt.get("managed_source")
    if isinstance(managed_source, dict):
        refs.update(_branch_refs(managed_source.get("branch")))
    scope = receipt.get("source_review_scope")
    if isinstance(scope, dict):
        refs.update(_branch_refs(scope.get("source_branch")))
    managed = receipt.get("managed_identity")
    if isinstance(managed, dict):
        checkout = managed.get("worktree_path")
        if isinstance(checkout, str) and "\0" not in checkout and os.path.isabs(checkout):
            refs.add(os.path.normpath(checkout))
    return refs


def _record_hold(holds: dict[str | None, str], ref: str | None, refusal: str) -> None:
    if ref is None:
        holds.setdefault(None, f"{UNKNOWN}:managed_worktree_unavailable")
        return
    existing = holds.get(ref)
    if existing is None or (existing.startswith(UNKNOWN) and refusal.startswith(ACTIVE)):
        holds[ref] = refusal


def _source_fields(receipt: dict) -> tuple[list[tuple[set[str], object]], bool]:
    """Read all source claims, including managed preparation and gate scope."""
    claims: list[tuple[set[str], object]] = []
    invalid = False
    if receipt.get("managed_identity") is not None and not isinstance(receipt.get("managed_source"), dict):
        raise _ReceiptUnusable("managed_source_unavailable", receipt)
    for container, branch_key, head_key, tree_key in (
        (receipt, "source_branch", "source_head", "source_tree"),
        (receipt.get("managed_source"), "branch", "head_sha", "head_tree"),
        (receipt.get("source_review_scope"), "source_branch", "tip_sha", "source_tree"),
    ):
        if container is None:
            continue
        if not isinstance(container, dict):
            raise _ReceiptUnusable("source_identity", receipt)
        if container is receipt and not any(key in container for key in (branch_key, head_key, tree_key)):
            continue
        refs = _branch_refs(container.get(branch_key))
        if not refs:
            raise _ReceiptUnusable("source_branch_unavailable", receipt)
        head, tree = container.get(head_key), container.get(tree_key)
        invalid |= any(not isinstance(value, str) or not _OID.fullmatch(value) for value in (head, tree))
        claims.append((refs, (head, tree)))
    if claims:
        _, first_commit = claims[0]
        invalid |= not set.intersection(*(refs for refs, _ in claims))
        invalid |= any(commit != first_commit for _, commit in claims[1:])
    return claims, invalid


def _valid_native_dispatch(native: object) -> bool:
    """Return whether native_dispatch has exact keys, a valid nonce, and a transport ref."""
    if not isinstance(native, dict) or set(native) != {"dispatch_nonce", "dispatch_ref"}:
        return False
    nonce, ref = native["dispatch_nonce"], native["dispatch_ref"]
    return (
        isinstance(nonce, str)
        and _DISPATCH_NONCE.fullmatch(nonce) is not None
        and isinstance(ref, str)
        and is_transport_ref(ref, nonce)
    )


def _receipt_hold(
    receipt: dict, row: dict, row_state: str, path: Path, info: os.stat_result
) -> tuple[set[str | None], str, bool]:
    _receipt_binding(receipt, row, path)
    claims, invalid = _source_fields(receipt)
    refs: set[str | None] = set(_branch_refs(row["subject_branch"]))
    for names, _ in claims:
        refs.update(names)
    managed = receipt.get("managed_identity")
    if managed is not None:
        if not isinstance(managed, dict):
            raise _ReceiptUnusable("managed_identity", receipt)
        checkout = managed.get("worktree_path")
        refs.add(
            os.path.normpath(checkout)
            if isinstance(checkout, str) and "\0" not in checkout and os.path.isabs(checkout)
            else None
        )
    state, owner = receipt.get("state"), receipt.get("settlement_owner")
    caller_owner = (
        owner == "caller"
        and row["kind"] == "analysis"
        and state == "prepared"
        and not claims
        and managed is None
    )
    if (state not in {"prepared", "transport_started"}
            or (owner not in {"shell", "engine", "adapter"} and not caller_owner)
            or not isinstance(receipt.get("token"), str) or not receipt["token"]):
        raise _ReceiptUnusable("receipt_state", receipt)
    if state == "transport_started" and not _branch_refs(receipt.get("source_branch")):
        raise _ReceiptUnusable("transport_source_unavailable", receipt)
    if state == "prepared" and any(key in receipt for key in ("source_branch", "native_dispatch", "native_completion")):
        raise _ReceiptUnusable("prepared_source_conflict", receipt)

    finished = row_state == "finished"
    settlement = receipt.get("settlement")
    published = False
    if settlement is not None:
        if not isinstance(settlement, dict):
            invalid = True
        elif settlement.get("status") in _TERMINAL:
            published = (finished and settlement["status"] == row["settlement_status"]
                         and _encoded(settlement.get("row")) == _encoded(row))
            invalid |= not published
        elif settlement.get("status") not in {"pending", "ledger_hold"}:
            invalid = True

    has_native = "native_dispatch" in receipt
    completion = receipt.get("native_completion")
    if completion is not None and not (
        isinstance(completion, dict) and isinstance(completion.get("rc"), str)
        and re.fullmatch(r"-?[0-9]+", completion["rc"]) is not None
        and isinstance(completion.get("outcome"), str) and completion["outcome"]
        and completion["outcome"] not in {"remote_job_pending", "still_running"}
    ):
        invalid = True
    if has_native:
        invalid |= not _valid_native_dispatch(receipt["native_dispatch"])

    if state == "prepared":
        # The raw producer does not publish a source until transfer. Analysis
        # also does not enforce managed_source equality at transfer. A replay
        # can be between its ledger transaction and receipt publication.
        source_bound = (
            row["kind"] != "analysis" and isinstance(receipt.get("managed_source"), dict)
        ) or (row["kind"] == "gate" and isinstance(receipt.get("source_review_scope"), dict))
        if not source_bound or not claims:
            lock_state = _probe_lock(path.with_suffix(".lock"))
            if lock_state == "missing":
                raise _Uncertain("dispatch_lock_missing")
            if lock_state == "busy":
                raise _Uncertain("prepared_source_unpublished")
            after = _stat(path)
            if after is None or _stamp(after) != _stamp(info):
                raise _Uncertain("receipt_changed")
            if finished and not invalid:
                return refs, "", False
            reason = UNKNOWN if invalid or finished else ACTIVE
            return refs, f"{reason}:{path.stem[:12]}", not finished
        if finished and not invalid:
            lock_state = _probe_lock(path.with_suffix(".lock"))
            if lock_state == "missing":
                raise _Uncertain("dispatch_lock_missing")
            if lock_state == "free":
                after = _stat(path)
                if after is None or _stamp(after) != _stamp(info):
                    raise _Uncertain("receipt_changed")
                return refs, "", False
    elif finished and not invalid:
        # Engine/adapter settlement is owned by the canonical ledger after
        # collection/harvest. Shell owners publish their own terminal receipt;
        # a detached native job also needs its completion observation.
        if owner != "shell" or (published and (not has_native or completion is not None)):
            return refs, "", False

    reason = UNKNOWN if invalid or finished else ACTIVE
    return refs, f"{reason}:{path.stem[:12]}", False


def _unpublished_lock(path: Path) -> None:
    """An admission may own its dispatch lock before it creates a ledger row."""
    lock_state = _probe_lock(path)
    if lock_state == "busy":
        raise _Uncertain("dispatch_admission_unpublished")
    if lock_state == "missing":
        raise _Uncertain("inventory_changed")


def _budget_deadline(limit: float = _INVENTORY_SECONDS, *, cause: str = "inventory_deadline") -> float:
    from workbay_orchestrator_mcp import lane_reaping

    now = time.monotonic()
    try:
        remaining = lane_reaping._registry_reap_remaining()
    except TimeoutError as exc:
        raise _Uncertain(cause) from exc
    if remaining is not None and remaining <= 0:
        raise _Uncertain(cause)
    return now + min(limit, remaining if remaining is not None else limit)


def _check_unpublished_locks(snapshot: ReviewCustody) -> None:
    deadline = _budget_deadline(_PROBE_SECONDS, cause="probe_deadline")
    for path in snapshot.unpublished_locks:
        if time.monotonic() >= deadline:
            raise _Uncertain("probe_deadline")
        _unpublished_lock(path)
        if time.monotonic() >= deadline:
            raise _Uncertain("probe_deadline")


def _check_open_source_locks(snapshot: ReviewCustody) -> None:
    """Re-probe open-source dispatch locks under the shared ledger lock (CON-11, CON-13)."""
    deadline = _budget_deadline(_PROBE_SECONDS, cause="probe_deadline")
    for path, busy_cause, must_exist in snapshot.open_source_locks:
        if time.monotonic() >= deadline:
            raise _Uncertain("probe_deadline")
        lock_state = _probe_lock(path)
        if lock_state == "busy":
            raise _Uncertain(busy_cause)
        if lock_state == "missing" and must_exist:
            raise _Uncertain("dispatch_lock_missing")
        if time.monotonic() >= deadline:
            raise _Uncertain("probe_deadline")


def _inventory(repo: Path, private: Path, generation: _Generation) -> ReviewCustody:
    deadline = _budget_deadline(_INVENTORY_SECONDS, cause="inventory_deadline")

    def check_budget() -> None:
        if time.monotonic() >= deadline:
            raise _Uncertain("inventory_deadline")

    result = ReviewCustody(generation)
    rows = {}
    if generation[1] is not None:
        ledger = ReviewCycleLedger(private / _LEDGER, cycle.trusted_policy(), repo=repo)
        rows = read_native_ledger(ledger, private)["rows"]
    by_filename: dict[str, tuple[dict, str]] = {}
    pending: set[str] = set()
    finished: set[str] = set()
    for dispatch_id, row in rows.items():
        check_budget()
        state = _row_state(row, dispatch_id)
        name = receipt_name(dispatch_id)
        by_filename[name] = (row, state)
        if state == "pending":
            pending.add(name)
        elif state == "finished":
            finished.add(name)

    total = 0
    if generation[2] is not None:
        with os.scandir(private / _DISPATCHES) as entries:
            for count, entry in enumerate(entries, 1):
                check_budget()
                if count > _INVENTORY_ENTRIES:
                    raise _Uncertain("inventory_entries")
                if entry.name.endswith(".lock"):
                    name = entry.name.removesuffix(".lock") + ".json"
                    if _RECEIPT_NAME.fullmatch(name) and name not in by_filename:
                        if generation[1] is None:
                            raise _Uncertain("ledger_missing")
                        result.unpublished_locks.append(Path(entry.path))
                    continue
                if not entry.name.endswith(".json"):
                    continue
                if not _RECEIPT_NAME.fullmatch(entry.name) or entry.name not in by_filename:
                    raise _Uncertain("receipt_reservation_missing")
                row, state = by_filename[entry.name]
                if state == "not_reserved":
                    raise _Uncertain("receipt_reservation_mismatch")
                path = Path(entry.path)
                info = entry.stat(follow_symlinks=False)
                total += info.st_size
                if total > _INVENTORY_BYTES:
                    raise _Uncertain("inventory_bytes")
                try:
                    receipt = _read_receipt(path, info)
                    refs, refusal, open_source = _receipt_hold(receipt, row, state, path, info)
                except _ReceiptUnusable as exc:
                    tag = f"{exc.cause}:{path.stem[:12]}"
                    if state != "finished":
                        raise _Uncertain(tag) from exc
                    lock_state = _probe_lock(path.with_suffix(".lock"))
                    if lock_state != "free":
                        raise _Uncertain(tag) from exc
                    after = _stat(path)
                    if after is None or _stamp(after) != _stamp(info):
                        raise _Uncertain("receipt_changed") from exc
                    refs = set(_unusable_receipt_refs(row, exc.receipt))
                    refusal = f"{UNKNOWN}:{tag}"
                    open_source = False
                if refusal:
                    result.watched[path] = _stamp(info)
                    for ref in refs:
                        _record_hold(result.holds, ref, refusal)
                    if open_source:
                        result.open_source_locks.append(
                            (path.with_suffix(".lock"), "prepared_source_unpublished", True)
                        )
                else:
                    for ref in refs:
                        if ref is not None:
                            result.settled_sources.setdefault(ref, []).append((path, _stamp(info)))
                pending.discard(entry.name)
                finished.discard(entry.name)
    for name in pending:
        check_budget()
        # The writer reserves in the ledger before publishing its receipt, under
        # the same dispatch lock. While that lock is busy the source is unknown;
        # once free or never created, hold the subject and re-probe under the
        # shared ledger lock.
        row, _ = by_filename[name]
        lock_path = (private / _DISPATCHES / name).with_suffix(".lock")
        if _probe_lock(lock_path) == "busy":
            raise _Uncertain("dispatch_admission_unpublished")
        refusal = f"{ACTIVE}:{name[:12]}"
        for ref in _branch_refs(row["subject_branch"]):
            _record_hold(result.holds, ref, refusal)
        result.open_source_locks.append((lock_path, "dispatch_admission_unpublished", False))
    for name in finished:
        check_budget()
        # _reserve_resolved commits the ledger row before writing its first
        # receipt, while settle_actual does not take dispatch.lock. Probe any
        # lock for a finished row without a receipt (CON-11, RES-02).
        lock_path = (private / _DISPATCHES / name).with_suffix(".lock")
        lock_state = _probe_lock(lock_path)
        if lock_state == "busy":
            raise _Uncertain("dispatch_admission_unpublished")
        if lock_state == "free":
            result.open_source_locks.append((lock_path, "dispatch_admission_unpublished", False))
    check_budget()
    if not result.unchanged(private):
        raise _Uncertain("inventory_changed")
    return result


def _snapshot(repo: Path, private: Path) -> ReviewCustody:
    generation = _generation(private)
    memo = _MEMO.get()
    if memo is not None:
        old = memo.get(private)
        if old is not None and old.unchanged(private):
            return old
    try:
        result = _inventory(repo, private, generation)
    except _READ_ERRORS as exc:
        cause = str(exc) if isinstance(exc, _Uncertain) else type(exc).__name__
        result = ReviewCustody(generation, unknown=f"{UNKNOWN}:{cause}")
    if memo is not None:
        memo[private] = result
    return result


def _unknown(cause: str) -> ReviewCustody:
    return ReviewCustody(unknown=f"{UNKNOWN}:{cause}")


def review_dispatch_inventory(repo: Path) -> ReviewCustody:
    """Read-only preview. Never activate a ledger or create a publication lock."""
    try:
        private = cycle.authority(repo)
        result = _snapshot(repo, private)
        if result.unknown:
            return result
        _check_unpublished_locks(result)
        path = private / (_LEDGER + ".lock")
        if _stat(path) is None:
            if result.generation[1] is not None or not result.unchanged(private):
                return _unknown("ledger_lock_missing")
            return result
        fd = _lock_fd(path)
        try:
            fcntl.flock(fd, fcntl.LOCK_SH | fcntl.LOCK_NB)
            _verify_lock(path, fd)
            # CON-11, CON-13: re-probe open-source dispatch locks under the
            # shared ledger lock before comparing directory state. Shared
            # non-blocking probes never wait, so they cannot deadlock with
            # writers that acquire dispatch.lock before ledger.lock.
            _check_open_source_locks(result)
            return result if result.unchanged(private) else _unknown("inventory_changed")
        finally:
            os.close(fd)
    except BlockingIOError:
        return _unknown("ledger_busy")
    except _Uncertain as exc:
        return _unknown(str(exc))
    except _READ_ERRORS:
        return _unknown("authority_unavailable")


@contextmanager
def review_dispatch_exclusion(
    repo: Path, branch_ref: str, *, worktree_path: Path | str | None = None
) -> Iterator[str]:
    """Prove source custody while excluding native ledger admission through Git.

    Receipt publication follows its ledger reservation, under its own lock.
    Take the shared ledger lock here; publisher transactions require exclusive
    ownership. Retirement readers are compatible with one another, including
    the existing landing/checkout custody paths. Open-source dispatch locks are
    probed with shared non-blocking flock under the shared ledger lock before
    comparing directory state, and released before yielding; because
    LOCK_SH | LOCK_NB never waits, it cannot deadlock with writers that take
    dispatch.lock before ledger.lock (CON-11, CON-13). Missing or mutable
    source claims refuse the act even after a publisher leaves its transaction.
    """
    from workbay_orchestrator_mcp import lane_reaping

    with ExitStack() as locks:
        try:
            private = cycle.authority(repo)
            generation = _generation(private)
            private.mkdir(exist_ok=True)
            path = private / (_LEDGER + ".lock")
            if _stat(path) is None:
                if generation[1] is not None:
                    raise _Uncertain("ledger_lock_missing")
                # Only the never-activated authority may create the stable
                # inode. An existing ledger's missing lock is evidence loss.
                try:
                    fd = _lock_fd(path, create=True)
                except FileExistsError:
                    fd = _lock_fd(path)
            else:
                fd = _lock_fd(path)
            locks.callback(os.close, fd)
            snapshot = _snapshot(repo, private)
            if snapshot.unknown:
                refusal = snapshot.unknown
            else:
                _check_unpublished_locks(snapshot)
                fcntl.flock(fd, fcntl.LOCK_SH | fcntl.LOCK_NB)
                _verify_lock(path, fd)
                # CON-11, CON-13: re-probe open-source dispatch locks under the
                # shared ledger lock before comparing directory state. Shared
                # non-blocking probes never wait, so they cannot deadlock with
                # writers that acquire dispatch.lock before ledger.lock.
                _check_open_source_locks(snapshot)
                refusal = (
                    snapshot.refusal(branch_ref, worktree_path)
                    if snapshot.unchanged(private) else f"{UNKNOWN}:inventory_changed"
                )
        except BlockingIOError:
            refusal = f"{UNKNOWN}:ledger_busy"
        except _Uncertain as exc:
            refusal = f"{UNKNOWN}:{exc}"
        except _READ_ERRORS:
            refusal = f"{UNKNOWN}:authority_unavailable"
        if refusal:
            yield refusal
            return
        # Reuse the reclaim runner's descriptor inheritance. Close our copy,
        # without LOCK_UN, so an interrupted Git process retains the exclusion.
        with lane_reaping._inherit_reclaim_lock(fd):
            yield ""
