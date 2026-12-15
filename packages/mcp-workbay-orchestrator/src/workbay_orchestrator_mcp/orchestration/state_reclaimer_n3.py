"""N3 bounded reclaimer for orphaned offload-pass and detached-job state.

Decision #53257 (N3). Production state directories accumulated tens of
thousands of files that no existing sweep owned: per-pass lock and status
sidecars left behind after the pass finished and detached-result receipts of
collected jobs. This module reclaims exactly those families, plus its own
interrupted ``.n3-reclaim-*`` tombstones, and nothing else.

Ownership boundary [ARCH-13][CON-11][SECD-05]: ``remote-exec-*`` durable
spools are **not** an N3 family and are never touched by N3, in any slot and
at any age. They already have two authoritative owners:
``remote_exec_staging_reaper`` (daemon Arm 3; an unmerged spool is never
removed, regardless of age) and ``workbay_host_reclaim.sweep_task_state``
(retention window, merge-base proof on ``main``, record-level custody holds,
active lane/branch and process-activity checks, inner locks held through
deletion). N3 never classifies, opens, renames or removes a ``remote-exec-*``
entry.

Layout neutrality [ARCH-13][DATA-14]: every slot comes from
:class:`workbay_protocol.paths.WorkspaceStatePaths`, so one scan covers the
legacy ``.task-state/`` layout and the consolidated ``.workbay/{state,runs,tmp}``
layout. The installer-owned tree is refused through
:func:`workbay_protocol.paths.assert_not_installer_owned`. ``task_state_gc`` is
not modified and keeps its own allowlist.

Families (all fail closed; anything unproven is ``protected``):

``offload_pass_sidecar``
    ``.offload-pass-<id>.json.{publication,api-invocation}[.lifecycle].lock``,
    ``.offload-pass-<id>.lock``, ``.offload-pass-<id>.status.json`` and crashed
    publication temporaries ``offload-pass-<id>.json.tmp-*``. Eligible only
    when the owning ``offload-pass-<id>.json`` record is absent (and carries no
    acceptance or disposition custody) or is provably terminal with no active
    custody hold. The canonical record itself is durable review history and is
    never a candidate.
``detached_result``
    ``detached-result-<id>.json`` (and its ``.tmp-<pid>`` leftovers) whose job
    is not active, pending, rescue-pending or quarantined, and which the
    terminal pass record no longer names as its review carrier or result
    (``carrier_referenced``) [SECD-05].
``reclaim_tombstone``
    ``.n3-reclaim-<pid>-<token>``: a regular file this module already moved
    out of the live namespace whose removal did not finish (failed unlink,
    failed restore or crash). It is finished through the same descriptor-
    verified path once ``<pid>`` is no longer a live process; while the owner
    is alive it is ``protected`` (``tombstone_owner_live``). N3 only ever
    tombstones regular files, so any other entry type under that name is not
    provably its own and is retained.

Records [SECD-05]: pass records, ledger records and the wake-deferral index
are decoded with the engine's canonical strict decoder
(``invocation_disposition._json``, as ``read_pass_state`` and
``task_state_gc`` use), so duplicate keys and non-finite numbers fail closed
here exactly as they do in the engine.

Safety [RES-07][SECD-05][AGT-10]: every open uses ``O_NOFOLLOW`` relative to a
directory descriptor; slot entries that are symlinks are skipped; a candidate
is ``flock``-probed (a held lock is live) and its identity re-checked before
it is renamed to a tombstone; the moved inode is verified again before the
unlink and, on mismatch, restored with ``link`` so a concurrent re-creation at
the original name is never overwritten. A failure after the rename is never
reported as ``protected``: it is counted as ``incomplete``
(``tombstone_incomplete`` or ``tombstone_restore_failed``) and logged at
WARNING, and the tombstone is finished by a later run. ``dry_run`` is the
default and creates nothing. Each run admits at most ``max_items`` candidates
(default ``DEFAULT_MAX_ITEMS``), inspects a bounded number of entries, stops
at a ``max_seconds`` wall-clock budget (``deadline_exceeded``) and returns a
resumable ``next_cursor``.
"""

from __future__ import annotations

import errno
import fcntl
import logging
import math
import os
import re
import stat
import time
import uuid
from collections.abc import Iterable, Iterator, Mapping
from contextlib import contextmanager
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Any, Literal

from workbay_protocol.paths import (
    InstallerOwnedStateError,
    WorkspaceStatePaths,
    assert_not_installer_owned,
    resolve_workspace_state_paths,
)

from .invocation_disposition import _json as _parse_strict_json

__all__ = [
    "DEFAULT_MAX_ITEMS",
    "DEFAULT_MAX_SECONDS",
    "DEFAULT_TTL_SECONDS",
    "FAMILIES",
    "ReclaimFamilyReceipt",
    "ReclaimReceipt",
    "classify_name",
    "reclaim_state",
    "reclaim_workspace_state",
]

logger = logging.getLogger(__name__)

DEFAULT_MAX_ITEMS = 500
DEFAULT_TTL_SECONDS = 86400
# Wall-clock budget per run, matching ``workbay_host_reclaim.sweep_task_state``.
DEFAULT_MAX_SECONDS = 30.0
# Inspection budget per run; admission is separately capped by ``max_items``.
DEFAULT_MAX_SCAN = 8192
_RECORD_LIMIT = 16 * 1024 * 1024
_LEDGER_LIMIT = 4 * 1024 * 1024
_LEDGER_MAX_RECORDS = 100_000

Family = Literal["offload_pass_sidecar", "detached_result", "reclaim_tombstone"]
FAMILIES: tuple[Family, ...] = ("offload_pass_sidecar", "detached_result", "reclaim_tombstone")

_PASS_ID = r"[A-Za-z0-9][A-Za-z0-9._-]*?"
_SIDECAR = re.compile(
    rf"\.offload-pass-(?P<pass_id>{_PASS_ID})"
    r"(?:\.json\.(?:api-invocation|publication)(?:\.lifecycle)?\.lock|\.lock|\.status\.json)"
)
_PASS_TEMP = re.compile(rf"offload-pass-(?P<pass_id>{_PASS_ID})\.json\.tmp-[0-9]+(?:-[0-9]+)?")
_DETACHED = re.compile(rf"detached-result-(?P<pass_id>{_PASS_ID})\.json(?:\.tmp-[0-9]+)?")
_TOMBSTONE_PREFIX = ".n3-reclaim-"
# Exactly the names ``_unlink_verified`` mints: ``.n3-reclaim-<pid>-<uuid4 hex>``.
_TOMBSTONE = re.compile(r"\.n3-reclaim-(?P<owner_pid>[0-9]{1,10})-[0-9a-f]{32}")
_JOB_ID = re.compile(r"j[0-9a-f]{20}")
# Envelope keys of ``wake.deferrals.json`` that are not job ids.
_DEFERRAL_METADATA_KEYS = frozenset({"schema", "schema_version", "jobs"})
_CLOSED_JOB_STAGES = frozenset({"completed", "dead_letter"})
# Pass-record fields that persist a carrier/result location (top level or in ``result``).
_CARRIER_KEYS = ("review_carrier_path", "final_result_path", "result_path")
# Strict-decoder refusals surfaced verbatim; every other decode failure is ``record_unreadable``.
_STRICT_JSON_REFUSALS = frozenset({"duplicate_json_key", "nonfinite_json"})
_DIR_FLAGS = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
_FILE_FLAGS = os.O_RDONLY | os.O_NONBLOCK | os.O_NOFOLLOW
_SAMPLE_LIMIT = 10


@dataclass
class ReclaimFamilyReceipt:
    """Counts for one family.

    ``reasons`` explains every protected candidate. ``incomplete_reasons``
    explains every candidate that left the live namespace but whose removal
    did not finish; those are never counted as protected.
    """

    scanned: int = 0
    eligible: int = 0
    deleted: int = 0
    protected: int = 0
    incomplete: int = 0
    bytes_eligible: int = 0
    bytes_reclaimed: int = 0
    reasons: dict[str, int] = field(default_factory=dict)
    incomplete_reasons: dict[str, int] = field(default_factory=dict)


@dataclass
class ReclaimReceipt:
    """Structured, JSON-safe outcome of one bounded reclaim run."""

    layout: str
    dry_run: bool
    max_items: int
    ttl_seconds: int
    max_seconds: float = DEFAULT_MAX_SECONDS
    slots: list[str] = field(default_factory=list)
    scanned: int = 0
    eligible: int = 0
    deleted: int = 0
    protected: int = 0
    incomplete: int = 0
    bytes_eligible: int = 0
    bytes_reclaimed: int = 0
    truncated: bool = False
    deadline_exceeded: bool = False
    next_cursor: str | None = None
    refused: str | None = None
    families: dict[str, ReclaimFamilyReceipt] = field(default_factory=dict)
    skipped_slots: dict[str, str] = field(default_factory=dict)
    sample_eligible: list[str] = field(default_factory=list)
    sample_incomplete: list[str] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


class _Protected(Exception):
    """A candidate failed a proof; ``reason`` is a stable receipt key."""

    def __init__(self, reason: str) -> None:
        super().__init__(reason)
        self.reason = reason


class _DeadlineExceeded(_Protected):
    """The wall-clock budget ran out before a candidate's proof completed."""

    def __init__(self) -> None:
        super().__init__("deadline_exceeded")


class _Incomplete(Exception):
    """A candidate left the live namespace but its removal did not finish.

    Deliberately not a :class:`_Protected` (nor an ``OSError``): the entry is
    no longer at its name, so reporting it as retained would be false.
    """

    def __init__(self, reason: str, tombstone: str) -> None:
        super().__init__(reason)
        self.reason = reason
        self.tombstone = tombstone


# Name patterns per family, in match order. Families label namespaces; they
# are not lifecycle states.
_FAMILY_PATTERNS: tuple[tuple[Family, re.Pattern[str]], ...] = (
    (FAMILIES[0], _SIDECAR),
    (FAMILIES[0], _PASS_TEMP),
    (FAMILIES[1], _DETACHED),
    (FAMILIES[2], _TOMBSTONE),
)


def classify_name(name: str) -> tuple[Family, str | None] | None:
    """Return ``(family, pass_id)`` for a reclaimable name, else ``None``.

    The canonical ``offload-pass-<id>.json`` record, its custody markers
    (``.acceptance``) and ``remote-exec-*`` spools never classify.
    """
    for family, pattern in _FAMILY_PATTERNS:
        if (match := pattern.fullmatch(name)) is not None:
            return family, match.groupdict().get("pass_id")
    return None


# ---------------------------------------------------------------------------
# Descriptor-relative primitives
# ---------------------------------------------------------------------------


def _lstat(directory: int, name: str) -> os.stat_result:
    return os.stat(name, dir_fd=directory, follow_symlinks=False)


def _exists(directory: int, name: str) -> bool:
    try:
        _lstat(directory, name)
    except FileNotFoundError:
        return False
    return True


def _identity(info: os.stat_result) -> tuple[int, int, int, int, int]:
    return info.st_dev, info.st_ino, stat.S_IFMT(info.st_mode), info.st_size, info.st_mtime_ns


@contextmanager
def _opened(directory: int, name: str, flags: int) -> Iterator[int]:
    fd = os.open(name, flags, dir_fd=directory)
    try:
        yield fd
    finally:
        os.close(fd)


def _read_json(directory: int, name: str, limit: int = _RECORD_LIMIT) -> dict[str, Any] | None:
    """Bounded, non-following, strict JSON object read. ``None`` means absent.

    Decoding is the engine's canonical strict decoder, so a record the engine
    refuses (duplicate keys, ``NaN``/``Infinity``, overflow to infinity, a
    non-object) can never read as terminal here [SECD-05].
    """
    try:
        fd = os.open(name, _FILE_FLAGS, dir_fd=directory)
    except FileNotFoundError:
        return None
    with os.fdopen(fd, "rb") as stream:
        if not stat.S_ISREG(os.fstat(stream.fileno()).st_mode):
            raise _Protected("record_not_regular")
        raw = stream.read(limit + 1)
    if len(raw) > limit:
        raise _Protected("record_too_large")
    try:
        return _parse_strict_json(raw)
    except (ValueError, RecursionError) as exc:  # ``DispositionHold`` is a ``ValueError``.
        reason = str(exc)
        raise _Protected(reason if reason in _STRICT_JSON_REFUSALS else "record_unreadable") from exc


def _flock_probe(fd: int) -> None:
    """A lock another process holds marks the candidate live."""
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError as exc:
        raise _Protected("held_lock") from exc


def _pid_alive(pid: int) -> bool:
    """Fail closed: only a definite ``ESRCH`` proves a tombstone owner is gone."""
    if not 0 < pid < 2**31:
        return False  # No process can hold this identity: the tombstone is orphaned.
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except OSError:
        return True  # ``EPERM``: alive under another user; anything else is unproven.
    return True


def _incomplete(reason: str, name: str, tombstone: str, exc: BaseException, detail: str) -> _Incomplete:
    """Log a post-rename failure loudly and return its receipt exception [AGT-10]."""
    logger.warning(
        "N3 reclaim %s: %r was moved to tombstone %r and %s (%s: %s)",
        reason,
        name,
        tombstone,
        detail,
        type(exc).__name__,
        exc,
    )
    return _Incomplete(reason, tombstone)


def _restore(directory: int, tombstone: str, name: str) -> None:
    """Return a mismatched entry to ``name`` without clobbering a re-creation.

    ``link`` fails with ``EEXIST`` instead of replacing whatever now occupies
    the original name, where a plain rename back would overwrite it.
    """
    try:
        os.link(tombstone, name, src_dir_fd=directory, dst_dir_fd=directory, follow_symlinks=False)
    except OSError as exc:
        raise _incomplete(
            "tombstone_restore_failed",
            name,
            tombstone,
            exc,
            "could not be restored; whatever now occupies the original name was left untouched",
        ) from exc
    try:
        os.unlink(tombstone, dir_fd=directory)
    except OSError as exc:
        # The entry is back under its name; only the extra tombstone link remains.
        raise _incomplete(
            "tombstone_incomplete", name, tombstone, exc, "was restored but the tombstone link remains"
        ) from exc


def _unlink_verified(directory: int, name: str, inspected: os.stat_result) -> None:
    """Move aside, re-verify the moved inode, then unlink; restore on mismatch.

    Every outcome after the rename is explicit: removal, a verified restore
    (``changed``), or :class:`_Incomplete` logged at WARNING. A leftover
    tombstone is finished by the ``reclaim_tombstone`` family on a later run.
    """
    tombstone = f"{_TOMBSTONE_PREFIX}{os.getpid()}-{uuid.uuid4().hex}"
    os.rename(name, tombstone, src_dir_fd=directory, dst_dir_fd=directory)
    try:
        moved = _lstat(directory, tombstone)
    except OSError as exc:
        raise _incomplete("tombstone_incomplete", name, tombstone, exc, "could not be re-verified") from exc
    if _identity(moved) != _identity(inspected):
        _restore(directory, tombstone, name)
        raise _Protected("changed")
    try:
        os.unlink(tombstone, dir_fd=directory)
    except OSError as exc:
        raise _incomplete("tombstone_incomplete", name, tombstone, exc, "could not be unlinked") from exc


# ---------------------------------------------------------------------------
# Custody and terminality proofs
# ---------------------------------------------------------------------------


def _pass_is_terminal(record: Mapping[str, Any]) -> bool:
    """Reuse the engine's own pass terminality vocabulary (no second copy)."""
    # Heavy engine imports stay lazy: the reclaimer module loads without them.
    from .offload_pass import _TERMINAL_NON_DONE_PASS_STATUSES  # noqa: PLC0415
    from .pass_terminality import pass_outcome_is_terminal  # noqa: PLC0415

    status = record.get("status")
    if status in _TERMINAL_NON_DONE_PASS_STATUSES:
        return True
    if status != "done":
        return False
    result = record.get("result")
    return isinstance(result, dict) and pass_outcome_is_terminal(result.get("outcome"))


def _pass_custody_active(record: Mapping[str, Any]) -> str | None:
    hold = record.get("custody_hold")
    if isinstance(hold, dict) and hold.get("active") is True:
        return "quarantined"
    if "queue_intent" in record and record.get("status") != "done":
        return "queued"
    return None


def _carrier_referenced(record: Mapping[str, Any], name: str) -> bool:
    """Whether the pass still names ``name`` as its review carrier or result."""
    for holder in (record, record.get("result")):
        if not isinstance(holder, Mapping):
            continue
        for key in _CARRIER_KEYS:
            value = holder.get(key)
            if isinstance(value, str) and os.path.basename(value.rstrip("/")) == name:
                return True
    return False


def _deferred_job_ids(raw: Mapping[str, Any]) -> tuple[set[str], bool]:
    """Job ids ``wake.deferrals.json`` still holds, and whether it is malformed.

    ``RemoteJobLedger._write_deferrals`` publishes ``{"schema_version": 1,
    "jobs": {<job_id>: {...}}}``; an older writer keyed job ids at the top
    level. Both shapes hold their jobs. Reading only the top-level keys saw
    ``schema_version`` and ``jobs`` and never a deferred job [SECD-05]. Any
    content neither shape explains (a non-object ``jobs``, a key that is not a
    job id, an unknown schema version) is malformed: the caller fails the
    whole index closed rather than guess which jobs it meant to defer.
    """
    held: set[str] = set()
    malformed = "schema_version" in raw and raw["schema_version"] != 1
    if "jobs" in raw:
        nested = raw["jobs"]
        if not isinstance(nested, dict):
            return held, True
        for key in nested:
            if _JOB_ID.fullmatch(key) is None:
                malformed = True
            else:
                held.add(key)
    for key in raw:
        if _JOB_ID.fullmatch(key) is not None:
            held.add(key)  # Legacy flat layout.
        elif key not in _DEFERRAL_METADATA_KEYS:
            malformed = True
    return held, malformed


class _JobIndex:
    """Read-only view of ``remote-jobs`` that never creates its layout."""

    def __init__(self, state_fd: int, deadline: float) -> None:
        self._state_fd = state_fd
        self._deadline = deadline
        self._by_pass: dict[str, set[str]] | None = None
        self._deferred: set[str] | None = None
        self._degraded = False

    def _ledger_fd(self) -> int | None:
        try:
            jobs = os.open("remote-jobs", _DIR_FLAGS, dir_fd=self._state_fd)
        except FileNotFoundError:
            return None
        try:
            return os.open("ledger", _DIR_FLAGS, dir_fd=jobs)
        except FileNotFoundError:
            return None
        finally:
            os.close(jobs)

    def deferred(self) -> set[str]:
        if self._deferred is None:
            self._deferred = set()
            try:
                with _opened(self._state_fd, "remote-jobs", _DIR_FLAGS) as jobs:
                    raw = _read_json(jobs, "wake.deferrals.json", _LEDGER_LIMIT) or {}
            except FileNotFoundError:
                raw = {}
            except (OSError, _Protected):
                self._degraded = True
                raw = {}
            deferred, malformed = _deferred_job_ids(raw)
            if malformed:
                self._degraded = True
            self._deferred = deferred
        return self._deferred

    def job(self, job_id: str) -> dict[str, Any] | None:
        """Return one ledger record, ``None`` when absent; unreadable raises."""
        if _JOB_ID.fullmatch(job_id) is None:
            raise _Protected("job_identity_invalid")
        ledger = self._ledger_fd()
        if ledger is None:
            return None
        try:
            return _read_json(ledger, f"{job_id}.json", _LEDGER_LIMIT)
        finally:
            os.close(ledger)

    def _build(self) -> dict[str, set[str]]:
        """Index ledger records by pass; a scan cut short by the deadline raises.

        A partial index proves nothing, so it is never cached.
        """
        by_pass: dict[str, set[str]] = {}
        ledger = self._ledger_fd()
        if ledger is None:
            return by_pass
        try:
            names = sorted(os.listdir(ledger))
            if len(names) > _LEDGER_MAX_RECORDS:
                self._degraded = True
                return by_pass
            for name in names:
                if time.monotonic() >= self._deadline:
                    raise _DeadlineExceeded()
                if not name.endswith(".json") or _JOB_ID.fullmatch(name[:-5]) is None:
                    continue
                try:
                    record = _read_json(ledger, name, _LEDGER_LIMIT) or {}
                except (OSError, _Protected):
                    self._degraded = True
                    continue
                spec = record.get("spec")
                owner = spec.get("pass_id") if isinstance(spec, dict) else None
                if isinstance(owner, str):
                    by_pass.setdefault(owner, set()).add(name[:-5])
        finally:
            os.close(ledger)
        return by_pass

    def jobs_for_pass(self, pass_id: str) -> set[str]:
        if self._by_pass is None:
            self._by_pass = self._build()
        if self._degraded:
            raise _Protected("ledger_unreadable")
        return self._by_pass.get(pass_id, set())

    def require_closed(self, job_id: str) -> None:
        """Refuse unless the job is closed, collected and not quarantined."""
        if job_id in self.deferred():
            raise _Protected("job_pending")
        if self._degraded:
            raise _Protected("ledger_unreadable")
        record = self.job(job_id)
        if record is None:
            return  # No ledger custody exists for this identity.
        if record.get("quarantined") or record.get("quarantine"):
            raise _Protected("job_quarantined")
        stage = record.get("stage")
        if stage == "done" and record.get("defer_reason") == "rescue_pending":
            raise _Protected("job_rescue_pending")
        if stage not in _CLOSED_JOB_STAGES:
            raise _Protected("job_active")
        rescue = record.get("rescue")
        if isinstance(rescue, dict) and rescue.get("partial") is False and record.get("rescue_confirmed") is False:
            raise _Protected("job_rescue_pending")


class _Context:
    def __init__(
        self,
        state_fd: int,
        *,
        cutoff_ns: int,
        deadline: float,
        active_locks: set[str],
        held_passes: set[str],
    ) -> None:
        self.state_fd = state_fd
        self.cutoff_ns = cutoff_ns
        self.active_locks = active_locks
        self.held_passes = held_passes
        self.jobs = _JobIndex(state_fd, deadline)
        self._records: dict[str, dict[str, Any] | None] = {}

    def pass_record(self, pass_id: str) -> dict[str, Any] | None:
        if pass_id not in self._records:
            self._records[pass_id] = _read_json(self.state_fd, f"offload-pass-{pass_id}.json")
        return self._records[pass_id]

    def require_pass_released(self, pass_id: str, *, orphan_custody: bool) -> dict[str, Any] | None:
        """Refuse a live/held pass; return its terminal record (or ``None``)."""
        if pass_id in self.held_passes:
            raise _Protected("custody")
        if _exists(self.state_fd, "invocation-dispositions"):
            with _opened(self.state_fd, "invocation-dispositions", _DIR_FLAGS) as dispositions:
                if _exists(dispositions, pass_id):
                    raise _Protected("custody")
        record = self.pass_record(pass_id)
        if record is None:
            if orphan_custody and _exists(self.state_fd, f".offload-pass-{pass_id}.json.acceptance"):
                raise _Protected("custody")
            return None
        if (reason := _pass_custody_active(record)) is not None:
            raise _Protected(reason)
        if not _pass_is_terminal(record):
            raise _Protected("pass_active")
        record_info = _lstat(self.state_fd, f"offload-pass-{pass_id}.json")
        if record_info.st_mtime_ns >= self.cutoff_ns:
            raise _Protected("pass_recent")
        return record

    def require_jobs_closed(self, pass_id: str | None, job_ids: Iterable[str]) -> None:
        known = {job for job in job_ids if isinstance(job, str) and job}
        if pass_id is not None:
            known |= self.jobs.jobs_for_pass(pass_id)
        for job_id in sorted(known):
            self.jobs.require_closed(job_id)


# ---------------------------------------------------------------------------
# Family handlers
# ---------------------------------------------------------------------------


def _reclaim_file(slot_fd: int, name: str, initial: os.stat_result, *, dry_run: bool, tombstone: bool = False) -> int:
    """Verify, lock-probe and remove one regular file; return reclaimed bytes."""
    with _opened(slot_fd, name, _FILE_FLAGS) as fd:
        held = os.fstat(fd)
        if _identity(held) != _identity(initial) or not stat.S_ISREG(held.st_mode):
            raise _Protected("changed")
        # A live candidate has exactly one name. A tombstone may still share its
        # inode with the name it was restored to; dropping that link frees nothing.
        if held.st_nlink != 1 and not tombstone:
            raise _Protected("changed")
        _flock_probe(fd)
        if _identity(_lstat(slot_fd, name)) != _identity(initial):
            raise _Protected("changed")
        if not dry_run:
            _unlink_verified(slot_fd, name, initial)
    return initial.st_size if held.st_nlink == 1 else 0


def _sidecar(ctx: _Context, slot_fd: int, name: str, pass_id: str, initial: os.stat_result, *, dry_run: bool) -> int:
    if not stat.S_ISREG(initial.st_mode):
        raise _Protected("unsafe_entry")
    if name in ctx.active_locks:
        raise _Protected("held_lock")
    ctx.require_pass_released(pass_id, orphan_custody=True)
    return _reclaim_file(slot_fd, name, initial, dry_run=dry_run)


def _detached_result(
    ctx: _Context, slot_fd: int, name: str, pass_id: str, initial: os.stat_result, *, dry_run: bool
) -> int:
    if not stat.S_ISREG(initial.st_mode):
        raise _Protected("unsafe_entry")
    record = ctx.require_pass_released(pass_id, orphan_custody=True)
    job_ids: list[str] = []
    if record is not None:
        if _carrier_referenced(record, name):
            raise _Protected("carrier_referenced")
        if isinstance(record.get("job_id"), str):
            job_ids.append(record["job_id"])
    ctx.require_jobs_closed(pass_id, job_ids)
    return _reclaim_file(slot_fd, name, initial, dry_run=dry_run)


def _tombstone(slot_fd: int, name: str, initial: os.stat_result, *, dry_run: bool) -> int:
    """Finish an interrupted N3 removal once its reclaimer process is gone [AGT-10]."""
    match = _TOMBSTONE.fullmatch(name)
    assert match is not None
    if not stat.S_ISREG(initial.st_mode):
        raise _Protected("tombstone_unsafe_entry")
    if _pid_alive(int(match["owner_pid"])):
        raise _Protected("tombstone_owner_live")
    return _reclaim_file(slot_fd, name, initial, dry_run=dry_run, tombstone=True)


def _evaluate(ctx: _Context, slot_fd: int, name: str, family: Family, pass_id: str | None, *, dry_run: bool) -> int:
    initial = _lstat(slot_fd, name)
    if stat.S_ISLNK(initial.st_mode):
        raise _Protected("symlink")
    if initial.st_mtime_ns >= ctx.cutoff_ns:
        raise _Protected("recent")
    if family == "reclaim_tombstone":
        return _tombstone(slot_fd, name, initial, dry_run=dry_run)
    assert pass_id is not None
    if family == "offload_pass_sidecar":
        return _sidecar(ctx, slot_fd, name, pass_id, initial, dry_run=dry_run)
    return _detached_result(ctx, slot_fd, name, pass_id, initial, dry_run=dry_run)


# ---------------------------------------------------------------------------
# Driver
# ---------------------------------------------------------------------------


def _slots(paths: WorkspaceStatePaths) -> list[tuple[str, Path]]:
    return [("state", paths.state_dir), ("runs", paths.runs_dir), ("tmp", paths.tmp_dir)]


def _record(receipt: ReclaimReceipt, family: str, reason: str) -> None:
    row = receipt.families[family]
    row.protected += 1
    row.reasons[reason] = row.reasons.get(reason, 0) + 1
    receipt.protected += 1


def _record_incomplete(receipt: ReclaimReceipt, family: str, label: str, exc: _Incomplete) -> None:
    row = receipt.families[family]
    row.incomplete += 1
    row.incomplete_reasons[exc.reason] = row.incomplete_reasons.get(exc.reason, 0) + 1
    receipt.incomplete += 1
    if len(receipt.sample_incomplete) < _SAMPLE_LIMIT:
        receipt.sample_incomplete.append(f"{label}/{exc.tombstone}")


def reclaim_workspace_state(
    paths: WorkspaceStatePaths,
    *,
    dry_run: bool = True,
    max_items: int = DEFAULT_MAX_ITEMS,
    ttl_seconds: int = DEFAULT_TTL_SECONDS,
    max_scan: int = DEFAULT_MAX_SCAN,
    max_seconds: float = DEFAULT_MAX_SECONDS,
    active_locks: Iterable[str | Path] = (),
    open_custody_holds: Iterable[str | Path] = (),
    after: str | None = None,
    now: float | None = None,
) -> ReclaimReceipt:
    """Reclaim at most ``max_items`` stale N3 candidates from every state slot.

    ``active_locks`` names locks or artifacts to protect (basenames or paths).
    ``open_custody_holds`` names pass IDs in external custody. ``after`` is the
    previous receipt's ``next_cursor``. ``max_seconds`` bounds the run's wall
    clock; when it runs out the receipt sets ``deadline_exceeded`` and
    ``next_cursor`` resumes at the first unfinished candidate. ``dry_run``
    (default) only classifies.
    """
    if type(max_items) is not int or max_items < 1:
        raise ValueError("max_items must be a positive integer")
    if type(ttl_seconds) is not int or ttl_seconds < 0:
        raise ValueError("ttl_seconds must be a nonnegative integer")
    if type(max_scan) is not int or max_scan < 1:
        raise ValueError("max_scan must be a positive integer")
    if type(max_seconds) not in (int, float) or not math.isfinite(max_seconds) or max_seconds < 0:
        raise ValueError("max_seconds must be a finite nonnegative number")
    if type(dry_run) is not bool:
        raise ValueError("dry_run must be a boolean")
    deadline = time.monotonic() + max_seconds
    receipt = ReclaimReceipt(
        layout=paths.layout,
        dry_run=dry_run,
        max_items=max_items,
        ttl_seconds=ttl_seconds,
        max_seconds=float(max_seconds),
        families={family: ReclaimFamilyReceipt() for family in FAMILIES},
    )
    try:
        assert_not_installer_owned(paths)
    except InstallerOwnedStateError:
        receipt.refused = "installer_owned_state"
        return receipt
    clock = time.time() if now is None else now
    cutoff_ns = int((clock - ttl_seconds) * 1_000_000_000)
    active = {Path(item).name for item in active_locks}
    held = {Path(item).name for item in open_custody_holds}

    try:
        state_fd = os.open(paths.state_dir, _DIR_FLAGS)
    except FileNotFoundError:
        receipt.skipped_slots["state"] = "absent"
        return receipt
    except OSError as exc:
        receipt.refused = "state_dir_unsafe" if exc.errno in (errno.ELOOP, errno.ENOTDIR) else "state_dir_unavailable"
        return receipt
    try:
        ctx = _Context(state_fd, cutoff_ns=cutoff_ns, deadline=deadline, active_locks=active, held_passes=held)
        seen: set[tuple[int, int]] = set()
        candidates: list[tuple[str, str]] = []
        slot_fds: dict[str, int] = {}
        try:
            for label, slot in _slots(paths):
                if label == "state":
                    fd = os.dup(state_fd)
                else:
                    try:
                        fd = os.open(slot, _DIR_FLAGS)
                    except FileNotFoundError:
                        receipt.skipped_slots[label] = "absent"
                        continue
                    except OSError:
                        receipt.skipped_slots[label] = "unsafe_slot"
                        continue
                info = os.fstat(fd)
                if (info.st_dev, info.st_ino) in seen:
                    os.close(fd)
                    continue
                seen.add((info.st_dev, info.st_ino))
                slot_fds[label] = fd
                receipt.slots.append(str(slot))
                for name in sorted(os.listdir(fd)):
                    if classify_name(name) is not None:
                        candidates.append((label, name))
            cursor = after if after else None
            ordered = sorted(candidates, key=lambda item: f"{item[0]}/{item[1]}")
            if cursor is not None:
                ordered = [item for item in ordered if f"{item[0]}/{item[1]}" > cursor]
            # Until a candidate finishes, resuming starts where the caller left off.
            receipt.next_cursor = cursor
            inspected = 0
            for label, name in ordered:
                # Admission counts every candidate that left the live namespace.
                if receipt.eligible + receipt.incomplete >= max_items or inspected >= max_scan:
                    receipt.truncated = True
                    break
                if time.monotonic() >= deadline:
                    receipt.truncated = receipt.deadline_exceeded = True
                    break
                classified = classify_name(name)
                assert classified is not None
                family, pass_id = classified
                size = 0
                outcome: str | _Incomplete | None = None
                try:
                    size = _evaluate(ctx, slot_fds[label], name, family, pass_id, dry_run=dry_run)
                except _DeadlineExceeded:
                    # The proof never finished: the cursor stays before this candidate.
                    receipt.truncated = receipt.deadline_exceeded = True
                    break
                except _Protected as exc:
                    outcome = exc.reason
                except _Incomplete as exc:
                    outcome = exc
                except FileNotFoundError:
                    outcome = "vanished"
                except (OSError, ValueError, TypeError, RecursionError):
                    outcome = "unverified"
                inspected += 1
                receipt.next_cursor = f"{label}/{name}"
                row = receipt.families[family]
                row.scanned += 1
                receipt.scanned += 1
                if isinstance(outcome, _Incomplete):
                    _record_incomplete(receipt, family, label, outcome)
                    continue
                if outcome is not None:
                    _record(receipt, family, outcome)
                    continue
                row.eligible += 1
                row.bytes_eligible += size
                receipt.eligible += 1
                receipt.bytes_eligible += size
                if len(receipt.sample_eligible) < _SAMPLE_LIMIT:
                    receipt.sample_eligible.append(f"{label}/{name}")
                if not dry_run:
                    row.deleted += 1
                    row.bytes_reclaimed += size
                    receipt.deleted += 1
                    receipt.bytes_reclaimed += size
            else:
                receipt.next_cursor = None
        finally:
            for fd in slot_fds.values():
                os.close(fd)
    finally:
        os.close(state_fd)
    return receipt


def reclaim_state(
    workspace_root: str | Path,
    *,
    layout: Literal["legacy", "consolidated"] = "legacy",
    state_dir: str | Path | None = None,
    env: Mapping[str, str] | None = None,
    **options: Any,
) -> ReclaimReceipt:
    """Resolve the workspace slots through N1 and run :func:`reclaim_workspace_state`."""
    paths = resolve_workspace_state_paths(workspace_root, state_dir=state_dir, env=env, layout=layout)
    return reclaim_workspace_state(paths, **options)
