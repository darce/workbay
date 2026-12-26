"""Derived per-lane index for durable offload pass records.

Pass JSON files remain the source of truth. One append-only JSONL ledger maps
pass ids to their task and lane and retains prior identities as doubt rows
when sources contradict membership. Readers compare the ledger ids with a
stat-only listing of record filenames and parse the set difference to heal
missed appends without relying on filesystem timestamps.
"""

from __future__ import annotations

import bisect
import fcntl
import hashlib
import json
import logging
import math
import os
import re
import stat
import tempfile
import time
from collections import Counter
from collections.abc import Callable, Iterable, Iterator, Mapping
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass, field, replace
from json.decoder import scanstring
from pathlib import Path
from typing import Any, Literal

logger = logging.getLogger(__name__)

_INDEX_DIRNAME = "offload-pass-index"
_LEDGER_FILENAME = "ledger.jsonl"
_PASS_PREFIX = "offload-pass-"
_PASS_SUFFIX = ".json"
_LEGACY_HIGH_WATER_FILENAME = "high-water-ns"
_LEGACY_MEMBERSHIP_DIRNAME = "membership"
_INDEX_LOCK_TIMEOUT_ENV = "WORKBAY_OFFLOAD_PASS_INDEX_LOCK_TIMEOUT_SECONDS"
_DEFAULT_INDEX_LOCK_TIMEOUT_SECONDS = 3.0
_INDEX_LOCK_RETRY_SECONDS = 0.025
# Sweep only: legacy receipts with doubled routing_history reached 348 MB.
# Bound one decode; retain only the small fields needed by sweep decisions.
SWEEP_PASS_RECORD_MAX_BYTES = 1024 * 1024
# Persisted sweep scan generation (cursor.json); pre-custody projections must start afresh.
_SWEEP_SCAN_STATE_VERSION = 4
# A reconciliation is a stat-free relisting plus reads of changed entries.
# Bound repeated observations even under a continuously changing namespace.
_SWEEP_RECONCILE_ROUNDS = 4
# The small pass fields sweep decisions read. Native harvest validation binds
# every producer identity field, including declared null dispatch/stream values.
_SWEEP_PROJECTION_KEYS = (
    "pass_id",
    "task_ref",
    "lane_id",
    "status",
    "pass_sequence",
    "sequence",
    "started_at",
    "created_at",
    "terminal_at",
    "base_sha",
    "branch",
    "tip_sha",
    "backend",
    "model",
    "reasoning_effort",
    "dispatch_id",
    "agent_stream_path",
)
_PASS_ID_PATTERN = re.compile(r"[^/\\\x00-\x1f]+")


@dataclass(frozen=True)
class LanePassRecord:
    """One parsed pass belonging to a lane, with its filesystem mtime."""

    pass_id: str
    payload: dict[str, object]
    mtime: float


@dataclass(frozen=True)
class LanePassRecords:
    """The matching lane records and whether the lookup had complete evidence."""

    records: tuple[LanePassRecord, ...]
    status: Literal["ok", "unknown"]
    doubtful_pass_ids: tuple[str, ...] = ()
    sources_complete: bool = True
    doubt_reasons: tuple[str, ...] = ()


@dataclass(frozen=True)
class _LedgerSnapshot:
    entries: dict[str, tuple[str, str]]
    needs_rebuild: bool
    # (pass id, task, lane, reason); separate from current source membership.
    doubts: set[tuple[str, str, str, str]] = field(default_factory=set)
    rewrite_blocked: bool = False
    unreadable: bool = False
    # Last membership row's position in this ledger inode. A duplicate append
    # is a new publication even when its task/lane identity stays unchanged.
    publications: dict[str, tuple[int, int, int]] = field(default_factory=dict)
    # (device, inode, byte offset just past the last complete line), or None
    # when no readable ledger file supplied the snapshot.
    ledger_end: tuple[int, int, int] | None = None
    # Number of complete JSONL rows parsed, including duplicate and doubt rows.
    rows: int = 0
    # Complete rows whose publication cannot be attributed to a lane. Normal
    # index readers may rebuild a corrupt ledger; a bounded authority read
    # must not silently discard such a publication.
    unattributed_rows: bool = False
    # True when another reading can remove the snapshot's doubt (transient OS
    # error or ledger change since boundary), False for lasting row damage.
    retryable_doubt: bool = False


class _PassReadDeadline(TimeoutError):
    """The caller's pass-evidence deadline was spent."""


class IndexLockTimeout(TimeoutError):
    """The pass-index directory lock was not available before its deadline."""


def _ledger_path(state_dir: Path) -> Path:
    return Path(state_dir) / _INDEX_DIRNAME / _LEDGER_FILENAME


def _valid_pass_id(pass_id: str) -> bool:
    return _PASS_ID_PATTERN.fullmatch(pass_id) is not None


def _resolve_index_lock_timeout(index_lock_timeout_seconds: float | None) -> float:
    if index_lock_timeout_seconds is None:
        timeout_value = os.environ.get(
            _INDEX_LOCK_TIMEOUT_ENV,
            str(_DEFAULT_INDEX_LOCK_TIMEOUT_SECONDS),
        )
        try:
            index_lock_timeout_seconds = float(timeout_value)
        except ValueError as exc:
            raise ValueError(f"{_INDEX_LOCK_TIMEOUT_ENV} must be a non-negative number") from exc
    if not math.isfinite(index_lock_timeout_seconds) or index_lock_timeout_seconds < 0:
        raise ValueError("index_lock_timeout_seconds must be a finite non-negative number")
    return index_lock_timeout_seconds


@contextmanager
def _index_lock(state_dir: Path, *, timeout: float = _DEFAULT_INDEX_LOCK_TIMEOUT_SECONDS) -> Iterator[Path]:
    """Lock the stable index directory inode across append and ledger replace."""

    index_dir = Path(state_dir) / _INDEX_DIRNAME
    index_dir.mkdir(parents=True, exist_ok=True)
    descriptor = os.open(index_dir, os.O_RDONLY)
    try:
        deadline = time.monotonic() + timeout
        while True:
            try:
                fcntl.flock(descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)
                break
            except BlockingIOError as exc:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise IndexLockTimeout(f"index_lock_timeout after {timeout:g}s for {index_dir}") from exc
                time.sleep(min(_INDEX_LOCK_RETRY_SECONDS, remaining))
        yield index_dir
    finally:
        try:
            fcntl.flock(descriptor, fcntl.LOCK_UN)
        finally:
            os.close(descriptor)


def _remove_legacy_indexes(index_dir: Path) -> None:
    """Remove the obsolete lane shards, reverse shards, and mtime watermark."""

    for path in index_dir.glob("*.ids"):
        try:
            path.unlink()
        except FileNotFoundError:
            pass
    membership_dir = index_dir / _LEGACY_MEMBERSHIP_DIRNAME
    if membership_dir.is_dir():
        for path in membership_dir.glob("*.ids"):
            try:
                path.unlink()
            except FileNotFoundError:
                pass
        try:
            membership_dir.rmdir()
        except OSError:
            pass
    try:
        (index_dir / _LEGACY_HIGH_WATER_FILENAME).unlink()
    except FileNotFoundError:
        pass


class _DuplicateLedgerKey(ValueError):
    """A repeated key makes the fallback row's identity ambiguous."""


def _unique_ledger_pairs(pairs: list[tuple[str, object]]) -> dict[str, object]:
    row: dict[str, object] = {}
    for key, value in pairs:
        if key in row:
            raise _DuplicateLedgerKey("duplicate ledger key")
        row[key] = value
    return row


def _read_ledger(
    path: Path, *, deadline: float | None = None, monotonic: Callable[[], float] = time.monotonic,
    boundary: tuple[int, int, int] | None = None,
) -> _LedgerSnapshot:
    """Read complete ledger lines, optionally limited to an observed prefix."""

    try:
        with path.open("rb") as ledger:
            metadata = os.fstat(ledger.fileno())
            if boundary is not None and (
                (metadata.st_dev, metadata.st_ino) != boundary[:2] or metadata.st_size < boundary[2]
            ):
                return _LedgerSnapshot({}, True, unattributed_rows=True, retryable_doubt=True)
            if deadline is None:
                data = ledger.read() if boundary is None else ledger.read(boundary[2])
            else:
                chunks = []
                remaining = boundary[2] if boundary is not None else None
                while remaining is None or remaining > 0:
                    if monotonic() >= deadline:
                        raise _PassReadDeadline
                    limit = SWEEP_PASS_RECORD_MAX_BYTES + 1
                    chunk = ledger.readline(limit if remaining is None else min(limit, remaining))
                    if not chunk:
                        break
                    if len(chunk) > SWEEP_PASS_RECORD_MAX_BYTES:
                        return _LedgerSnapshot({}, True, rewrite_blocked=True, unreadable=True)
                    chunks.append(chunk)
                    if remaining is not None:
                        remaining -= len(chunk)
                data = b"".join(chunks)
    except _PassReadDeadline:
        raise
    except FileNotFoundError:
        return _LedgerSnapshot({}, True, unattributed_rows=boundary is not None, retryable_doubt=boundary is not None)
    except OSError:
        return _LedgerSnapshot({}, True, rewrite_blocked=True, unreadable=True, retryable_doubt=True)

    if boundary is not None and len(data) != boundary[2]:
        return _LedgerSnapshot({}, True, unattributed_rows=True, retryable_doubt=True)
    if data and not data.endswith(b"\n"):
        data = data[: data.rfind(b"\n") + 1]
    ledger_end = (metadata.st_dev, metadata.st_ino, len(data))
    rows = len(data.splitlines())

    entries: dict[str, tuple[str, str]] = {}
    publications: dict[str, tuple[int, int, int]] = {}
    doubts: set[tuple[str, str, str, str]] = set()
    corrupt = False
    rewrite_blocked = False
    unattributed_rows = False
    for position, raw_line in enumerate(data.splitlines()):
        if deadline is not None and monotonic() >= deadline:
            raise _PassReadDeadline
        if not raw_line:
            corrupt = True
            unattributed_rows = True
            continue
        malformed_row = False
        try:
            row = _parse_ledger_line(raw_line)
        except (UnicodeError, ValueError):
            corrupt = True
            malformed_row = True
            # Recover identities from a doubt row with a non-string value.
            # Unknown identities cannot safely be erased by a source rebuild.
            try:
                row = json.loads(raw_line, object_pairs_hook=_unique_ledger_pairs)
            except _DuplicateLedgerKey:
                rewrite_blocked = True
                unattributed_rows = True
                continue
            except (UnicodeError, ValueError):
                unattributed_rows = True
                if b'"d"' in raw_line:
                    rewrite_blocked = True
                continue
            if not isinstance(row, dict) or "d" not in row:
                unattributed_rows = True
                continue
        pass_id = row.get("p")
        task_ref = row.get("t")
        lane_id = row.get("l")
        if (
            not isinstance(pass_id, str)
            or not _valid_pass_id(pass_id)
            or not isinstance(task_ref, str)
            or not task_ref
            or not isinstance(lane_id, str)
            or not lane_id
        ):
            corrupt = True
            unattributed_rows = True
            if "d" in row:
                rewrite_blocked = True
            continue
        if "d" in row:
            reason = row["d"]
            if malformed_row or reason not in ("ledger_source_contradiction", "doubt_row_malformed"):
                corrupt = True
                reason = "doubt_row_malformed"
            doubts.add((pass_id, task_ref, lane_id, reason))
            continue
        entry = (task_ref, lane_id)
        previous = entries.get(pass_id)
        if previous is not None and previous != entry:
            corrupt = True
            # Keep the last appended identity and evidence for both lanes.
            # Discarding this row hides concurrent publication from a rebuild
            # whose source observations predate the append.
            doubts.add((pass_id, *previous, "ledger_source_contradiction"))
            doubts.add((pass_id, *entry, "ledger_source_contradiction"))
        entries[pass_id] = entry
        publications[pass_id] = (metadata.st_dev, metadata.st_ino, position)
    return _LedgerSnapshot(
        entries,
        corrupt,
        doubts,
        rewrite_blocked,
        publications=publications,
        ledger_end=ledger_end,
        rows=rows,
        unattributed_rows=unattributed_rows,
    )


def _read_ledger_tail(path: Path, snapshot: _LedgerSnapshot) -> _LedgerSnapshot:
    """Merge a clean membership-only append tail, falling back on any doubt."""

    ledger_end = snapshot.ledger_end
    if (
        ledger_end is None
        or snapshot.needs_rebuild
        or snapshot.doubts
        or snapshot.rewrite_blocked
        or snapshot.unreadable
    ):
        return _read_ledger(path)

    device, inode, offset = ledger_end
    try:
        with path.open("rb") as ledger:
            metadata = os.fstat(ledger.fileno())
            if (metadata.st_dev, metadata.st_ino) != (device, inode) or metadata.st_size < offset:
                return _read_ledger(path)
            ledger.seek(offset)
            tail = ledger.read()
            after_read = os.fstat(ledger.fileno())
        current = path.stat()
    except OSError:
        return _read_ledger(path)

    if (
        (after_read.st_dev, after_read.st_ino) != (device, inode)
        or (current.st_dev, current.st_ino) != (device, inode)
        or after_read.st_size != offset + len(tail)
        or current.st_size != after_read.st_size
        or (tail and not tail.endswith(b"\n"))
    ):
        return _read_ledger(path)
    if not tail:
        return snapshot

    entries = dict(snapshot.entries)
    publications = dict(snapshot.publications)
    tail_rows = tail.splitlines()
    for row_offset, raw_line in enumerate(tail_rows):
        if not raw_line:
            return _read_ledger(path)
        try:
            row = _parse_ledger_line(raw_line)
        except (UnicodeError, ValueError):
            return _read_ledger(path)
        if "d" in row:
            return _read_ledger(path)
        pass_id = row.get("p")
        task_ref = row.get("t")
        lane_id = row.get("l")
        if (
            not isinstance(pass_id, str)
            or not _valid_pass_id(pass_id)
            or not isinstance(task_ref, str)
            or not task_ref
            or not isinstance(lane_id, str)
            or not lane_id
        ):
            return _read_ledger(path)
        pair = (task_ref, lane_id)
        previous = entries.get(pass_id)
        if previous is not None and previous != pair:
            return _read_ledger(path)
        entries[pass_id] = pair
        publications[pass_id] = (device, inode, snapshot.rows + row_offset)

    return _LedgerSnapshot(
        entries,
        snapshot.needs_rebuild,
        set(snapshot.doubts),
        snapshot.rewrite_blocked,
        snapshot.unreadable,
        publications,
        (device, inode, offset + len(tail)),
        snapshot.rows + len(tail_rows),
    )


def _parse_ledger_line(raw_line: bytes) -> dict[str, str]:
    """Decode membership or doubt JSON strings without invoking payload ``json.loads``."""

    text = raw_line.decode("utf-8")
    position = 0

    def skip_space() -> None:
        nonlocal position
        while position < len(text) and text[position] in " \t\r\n":
            position += 1

    def parse_string() -> str:
        nonlocal position
        skip_space()
        if position >= len(text) or text[position] != '"':
            raise ValueError("expected JSON string")
        value, position_after = scanstring(text, position + 1, True)
        position = position_after
        return value

    skip_space()
    if position >= len(text) or text[position] != "{":
        raise ValueError("expected JSON object")
    position += 1
    row: dict[str, str] = {}
    while True:
        key = parse_string()
        skip_space()
        if position >= len(text) or text[position] != ":":
            raise ValueError("expected JSON key separator")
        position += 1
        value = parse_string()
        if key not in {"p", "t", "l", "d"} or key in row:
            raise ValueError("unexpected or duplicate ledger key")
        row[key] = value
        skip_space()
        if position >= len(text):
            raise ValueError("unterminated JSON object")
        separator = text[position]
        position += 1
        if separator == "}":
            break
        if separator != ",":
            raise ValueError("expected JSON member separator")
    skip_space()
    if position != len(text) or set(row) not in ({"p", "t", "l"}, {"p", "t", "l", "d"}):
        raise ValueError("invalid ledger object")
    return row


def _bounded_ledger_changes(
    path: Path, snapshot: _LedgerSnapshot, *, deadline: float, monotonic: Callable[[], float]
) -> set[tuple[str, str, str]] | None:
    """Attribute a stable append tail, including repeat publications of an id.

    A replaced, truncated, torn or malformed ledger cannot prove which lanes
    changed. Return unknown rather than treating the tail as empty.
    """
    try:
        with path.open("rb") as ledger:
            metadata = os.fstat(ledger.fileno())
            offset = 0
            if snapshot.ledger_end is not None:
                device, inode, offset = snapshot.ledger_end
                if (device, inode) != (metadata.st_dev, metadata.st_ino) or offset > metadata.st_size:
                    return None
            ledger.seek(offset)
            changes: set[tuple[str, str, str]] = set()
            for _round in range(_SWEEP_RECONCILE_ROUNDS):
                if monotonic() >= deadline:
                    raise _PassReadDeadline
                while ledger.tell() < metadata.st_size:
                    if monotonic() >= deadline:
                        raise _PassReadDeadline
                    position = ledger.tell()
                    line = ledger.readline(min(SWEEP_PASS_RECORD_MAX_BYTES + 1, metadata.st_size - position))
                    if not line.endswith(b"\n") or len(line) > SWEEP_PASS_RECORD_MAX_BYTES:
                        return None
                    row = _parse_ledger_line(line[:-1])
                    pass_id, task, lane = row["p"], row["t"], row["l"]
                    if not _valid_pass_id(pass_id) or not task or not lane:
                        return None
                    if "d" in row and row["d"] not in {"ledger_source_contradiction", "doubt_row_malformed"}:
                        return None
                    changes.add((pass_id, task, lane))
                    previous = snapshot.entries.get(pass_id)
                    if previous is not None:
                        changes.add((pass_id, *previous))
                current = path.stat()
                if (current.st_dev, current.st_ino) != (metadata.st_dev, metadata.st_ino):
                    return None
                if current.st_size > metadata.st_size:
                    metadata = current
                    continue
                if current.st_size != metadata.st_size or current.st_ctime_ns != metadata.st_ctime_ns:
                    return None
                return changes if ledger.tell() == metadata.st_size else None
            return None
    except FileNotFoundError:
        # The caller saw a ledger at its final stat. Disappearance before the
        # tail read is another unattributable source change.
        return None
    except _PassReadDeadline:
        raise
    except (ValueError, UnicodeError):
        return None


def _truncate_torn_suffix(descriptor: int) -> None:
    """Discard an incomplete final line before a later append joins it."""

    end = os.lseek(descriptor, 0, os.SEEK_END)
    if end == 0:
        return
    os.lseek(descriptor, end - 1, os.SEEK_SET)
    if os.read(descriptor, 1) == b"\n":
        return

    cursor = end
    while cursor:
        start = max(0, cursor - 4096)
        os.lseek(descriptor, start, os.SEEK_SET)
        chunk = os.read(descriptor, cursor - start)
        newline = chunk.rfind(b"\n")
        if newline >= 0:
            os.ftruncate(descriptor, start + newline + 1)
            return
        cursor = start
    os.ftruncate(descriptor, 0)


def _append_ledger_entry_locked(path: Path, *, task_ref: str, lane_id: str, pass_id: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    descriptor = os.open(path, os.O_CREAT | os.O_RDWR | os.O_APPEND, 0o600)
    try:
        _truncate_torn_suffix(descriptor)
        line = (
            json.dumps(
                {"p": pass_id, "t": task_ref, "l": lane_id},
                ensure_ascii=False,
                separators=(",", ":"),
            ).encode("utf-8")
            + b"\n"
        )
        written = os.write(descriptor, line)
        if written != len(line):
            raise OSError("short write while appending offload pass ledger")
    finally:
        os.close(descriptor)


def _replace_ledger_locked(
    path: Path,
    entries: dict[str, tuple[str, str]],
    doubts: Iterable[tuple[str, str, str, str]] = (),
) -> None:
    """Write a fresh ledger and atomically cut it over while the dir is locked."""

    body = b"".join(
        json.dumps(
            {"p": pass_id, "t": task_ref, "l": lane_id},
            ensure_ascii=False,
            separators=(",", ":"),
        ).encode("utf-8")
        + b"\n"
        for pass_id, (task_ref, lane_id) in sorted(entries.items())
    )
    body += b"".join(
        json.dumps(
            {"p": pass_id, "t": task_ref, "l": lane_id, "d": reason},
            ensure_ascii=False,
            separators=(",", ":"),
        ).encode("utf-8")
        + b"\n"
        for pass_id, task_ref, lane_id, reason in sorted(set(doubts))
    )
    descriptor, temp_name = tempfile.mkstemp(prefix=f"{path.name}.tmp-", dir=path.parent)
    temp_path = Path(temp_name)
    try:
        with os.fdopen(descriptor, "wb") as temp_file:
            temp_file.write(body)
            temp_file.flush()
            os.fsync(temp_file.fileno())
        os.replace(temp_path, path)
        directory_descriptor = os.open(path.parent, os.O_RDONLY)
        try:
            os.fsync(directory_descriptor)
        finally:
            os.close(directory_descriptor)
    except BaseException:
        try:
            temp_path.unlink()
        except FileNotFoundError:
            pass
        raise


def record_pass_id(
    state_dir: Path,
    *,
    task_ref: str,
    lane_id: str,
    pass_id: str,
    index_lock_timeout_seconds: float | None = None,
) -> None:
    """Append one pass mapping; duplicate rows are harmless and deduped on read.

    The payload must already be atomically published before this function is
    called. A duplicate append is safe because ledger reads deduplicate by id.
    """

    if not _valid_pass_id(pass_id):
        raise ValueError("pass_id must be a non-empty filename-safe single line")
    if not isinstance(task_ref, str) or not task_ref or not isinstance(lane_id, str) or not lane_id:
        raise ValueError("task_ref and lane_id must be non-empty strings")
    timeout = (
        _DEFAULT_INDEX_LOCK_TIMEOUT_SECONDS
        if index_lock_timeout_seconds is None
        else _resolve_index_lock_timeout(index_lock_timeout_seconds)
    )
    with _index_lock(state_dir, timeout=timeout) as index_dir:
        _remove_legacy_indexes(index_dir)
        _append_ledger_entry_locked(
            _ledger_path(state_dir),
            task_ref=task_ref,
            lane_id=lane_id,
            pass_id=pass_id,
        )


def _heal_pass_ids(
    state_dir: Path, *, entries: Mapping[str, tuple[str, str]], index_lock_timeout_seconds: float
) -> None:
    """Validate a source batch against one locked snapshot within the reader budget."""
    if not entries:
        return
    deadline = time.monotonic() + index_lock_timeout_seconds
    with _index_lock(state_dir, timeout=index_lock_timeout_seconds):
        path = _ledger_path(state_dir)
        latest = _read_ledger(path)
        if latest.rewrite_blocked:
            return
        doubts = set(latest.doubts)
        for pass_id, pair in entries.items():
            previous = latest.entries.get(pass_id)
            if previous is not None and previous != pair:
                doubts.add((pass_id, *previous, "ledger_source_contradiction"))
                doubts.add((pass_id, *pair, "ledger_source_contradiction"))
        # Persist conflicts before optional healing; never replace a newer
        # membership with the source observation collected outside this lock.
        if doubts != latest.doubts:
            _replace_ledger_locked(path, latest.entries, doubts)
        for pass_id, (task_ref, lane_id) in entries.items():
            if time.monotonic() >= deadline:
                raise IndexLockTimeout("index_lock_timeout during ledger healing")
            if not _valid_pass_id(pass_id):
                raise ValueError("pass_id must be a non-empty filename-safe single line")
            if pass_id not in latest.entries:
                _append_ledger_entry_locked(path, task_ref=task_ref, lane_id=lane_id, pass_id=pass_id)


def _parse_record(path: Path) -> tuple[dict[str, object], os.stat_result] | None:
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
        metadata = path.stat()
    except (OSError, UnicodeError, json.JSONDecodeError):
        return None
    if not isinstance(payload, dict):
        return None
    return payload, metadata


def _stat_pass_files(state_dir: Path) -> tuple[list[tuple[Path, os.stat_result]], bool]:
    result: list[tuple[Path, os.stat_result]] = []
    try:
        paths = Path(state_dir).glob(f"{_PASS_PREFIX}*{_PASS_SUFFIX}")
        for path in paths:
            try:
                metadata = path.stat()
            except OSError:
                return result, True
            if stat.S_ISREG(metadata.st_mode):
                result.append((path, metadata))
    except OSError:
        return result, True
    return result, False


def _list_pass_names(
    state_dir: Path, *, deadline: float, monotonic: Callable[[], float]
) -> tuple[dict[str, int], bool]:
    """Sweep only: pass-file names with their directory-entry inodes, no stat.

    Sorted, these names are the sweep's stable traversal order: a persisted
    cursor is a position in it, unlike the unordered os.scandir stream.
    Every listed entry is counted against the deadline.
    """
    names: dict[str, int] = {}
    try:
        with os.scandir(state_dir) as entries:
            for entry in entries:
                if monotonic() >= deadline:
                    raise _PassReadDeadline
                if entry.name.startswith(_PASS_PREFIX) and entry.name.endswith(_PASS_SUFFIX):
                    names[entry.name] = entry.inode()
    except _PassReadDeadline:
        raise
    except OSError:
        return names, True
    return names, False


def _rebuild_from_records(
    file_entries: list[tuple[Path, os.stat_result]],
    *,
    previous_entries: dict[str, tuple[str, str]],
    doubts: set[tuple[str, str, str, str]],
    task_ref: str,
    lane_id: str,
) -> tuple[
    dict[str, tuple[str, str]],
    dict[str, LanePassRecord],
    set[str],
    Literal["ok", "unknown"],
    set[str],
]:
    entries: dict[str, tuple[str, str]] = {}
    records: dict[str, LanePassRecord] = {}
    scanned_ids: set[str] = set()
    doubtful_pass_ids: set[str] = set()
    status: Literal["ok", "unknown"] = "ok"
    target = (task_ref, lane_id)

    for path, _listed_metadata in file_entries:
        pass_id = path.name[len(_PASS_PREFIX) : -len(_PASS_SUFFIX)]
        scanned_ids.add(pass_id)
        previous = previous_entries.get(pass_id)
        parsed = _parse_record(path)
        if parsed is None:
            if previous is None or previous == target:
                status = "unknown"
                doubtful_pass_ids.add(pass_id)
            if previous is not None:
                # Preserve known lane identity so another lane's unreadable
                # source record does not poison this lane on its next lookup.
                entries[pass_id] = previous
            continue

        payload, metadata = parsed
        record_task = payload.get("task_ref")
        record_lane = payload.get("lane_id")
        if not isinstance(record_task, str) or not record_task or not isinstance(record_lane, str) or not record_lane:
            if previous is None or previous == target:
                status = "unknown"
                doubtful_pass_ids.add(pass_id)
            if previous is not None:
                entries[pass_id] = previous
            continue

        entry = (record_task, record_lane)
        if previous is not None and previous != entry:
            doubts.add((pass_id, *previous, "ledger_source_contradiction"))
        entries[pass_id] = entry
        if entry == target:
            records[pass_id] = LanePassRecord(pass_id, payload, metadata.st_mtime)

    for pass_id, previous in previous_entries.items():
        if pass_id in scanned_ids:
            continue
        entries[pass_id] = previous
        if previous == target:
            status = "unknown"
            doubtful_pass_ids.add(pass_id)

    return entries, records, scanned_ids, status, doubtful_pass_ids


@dataclass(frozen=True)
class _SweepPassReadBudget:
    deadline: float
    monotonic: Callable[[], float]
    progress: dict[str, Any]


_SWEEP_PASS_READ_BUDGET: ContextVar[_SweepPassReadBudget | None] = ContextVar("sweep_pass_read_budget", default=None)


@contextmanager
def sweep_pass_read_budget(
    *, deadline: float, monotonic: Callable[[], float], progress: dict[str, Any]
) -> Iterator[None]:
    """Carry the sweep deadline through nested authority reads, without changing other callers."""
    token = _SWEEP_PASS_READ_BUDGET.set(_SweepPassReadBudget(deadline, monotonic, progress))
    try:
        yield
    finally:
        _SWEEP_PASS_READ_BUDGET.reset(token)


def record_sweep_pass_progress(progress: dict[str, Any]) -> None:
    """Merge local or child-reader uncertainty into the active sweep summary."""
    budget = _SWEEP_PASS_READ_BUDGET.get()
    if budget is None:
        return
    counts = budget.progress.setdefault("skip_counts", {})
    for reason, count in progress.get("skip_counts", {}).items():
        counts[reason] = max(counts.get(reason, 0), count)
    if progress.get("has_more"):
        budget.progress.update(
            has_more=True, cursor=progress.get("cursor"), scan_progress=progress.get("scan_progress")
        )


def lane_pass_records(
    state_dir: Path, *, task_ref: str, lane_id: str, index_lock_timeout_seconds: float | None = None
) -> LanePassRecords:
    """Return matching passes using ledger membership and source set difference.

    The ledger is read once as cheap JSONL lines. Indexed lane records are the
    only JSON payloads parsed on a warm lookup. Any record filename absent
    from the ledger is parsed regardless of mtime and appended to heal the
    ledger. A missing or corrupt ledger is rebuilt from the pass records.
    """

    budget = _SWEEP_PASS_READ_BUDGET.get()
    if budget is not None:
        reader = TaskLanePassRecordsReader(
            state_dir,
            lanes_by_task={task_ref: [lane_id]},
            deadline=budget.deadline,
            monotonic=budget.monotonic,
            refresh=True,
        )
        indexed = reader.lane_records(task_ref, lane_id)
        record_sweep_pass_progress(
            {
                "skip_counts": dict(reader.skip_counts),
                "has_more": reader.has_more,
                "cursor": reader.cursor,
                "scan_progress": reader.scan_progress,
            }
        )
        return indexed

    timeout = _resolve_index_lock_timeout(index_lock_timeout_seconds)
    deadline = time.monotonic() + timeout
    state_dir = Path(state_dir)
    ledger_path = _ledger_path(state_dir)
    target = (task_ref, lane_id)
    status: Literal["ok", "unknown"] = "ok"
    records_by_id: dict[str, LanePassRecord] = {}
    scanned_ids: set[str] = set()
    doubtful_pass_ids: set[str] = set()
    sources_complete = True
    doubt_reasons: set[str] = set()
    listing: list[tuple[Path, os.stat_result]] | None = None
    append_ledger = True
    source_scan_fallback = False
    snapshot: _LedgerSnapshot | None = None

    try:
        with _index_lock(state_dir, timeout=timeout) as index_dir:
            _remove_legacy_indexes(index_dir)
            snapshot = _read_ledger(ledger_path)
            indexed_entries = snapshot.entries
            doubts = set(snapshot.doubts)
            if snapshot.needs_rebuild:
                listing, listing_unknown = _stat_pass_files(state_dir)
                if listing_unknown:
                    status = "unknown"
                    sources_complete = False
                else:
                    indexed_entries, records_by_id, scanned_ids, status, doubtful_pass_ids = _rebuild_from_records(
                        listing,
                        previous_entries=snapshot.entries,
                        doubts=doubts,
                        task_ref=task_ref,
                        lane_id=lane_id,
                    )
                    sources_complete = status == "ok"
                    try:
                        if not snapshot.rewrite_blocked:
                            _replace_ledger_locked(ledger_path, indexed_entries, doubts)
                    except OSError as exc:
                        status = "unknown"
                        logger.warning("could not rebuild offload pass ledger: %s", exc)
            if snapshot.rewrite_blocked:
                append_ledger = False
                status = "unknown"
                sources_complete = False
                doubt_reasons.add("ledger_unreadable" if snapshot.unreadable else "doubt_row_malformed")
            for pass_id, doubt_task, doubt_lane, reason in doubts:
                if (doubt_task, doubt_lane) == target:
                    status = "unknown"
                    sources_complete = False
                    doubtful_pass_ids.add(pass_id)
                    doubt_reasons.add(reason)
    except OSError as exc:
        # The index is a derived optimization.  If its directory or lock cannot
        # be opened, fall through to the source-file scan below and preserve
        # the fact that the index itself was unavailable.
        logger.warning("could not open offload pass index for %s: %s", state_dir, exc)
        status = "unknown"
        source_scan_fallback = True
        records_by_id = {}
        scanned_ids = set()
        doubtful_pass_ids = set()
        if isinstance(exc, IndexLockTimeout):
            doubt_reasons.add("index_lock_timeout")
        append_ledger = False
        listing = None
        # The ledger is an optimization, so a lock timeout does not stop us
        # from reading its atomic replacement. This preserves durable doubt
        # rows and known source identities while the record files remain the
        # authority for the scan below.
        snapshot = _read_ledger(ledger_path)
        indexed_entries = snapshot.entries
        doubts = set(snapshot.doubts)
        if snapshot.rewrite_blocked:
            sources_complete = False
            doubt_reasons.add("ledger_unreadable" if snapshot.unreadable else "doubt_row_malformed")
        for pass_id, doubt_task, doubt_lane, reason in doubts:
            if (doubt_task, doubt_lane) == target:
                status = "unknown"
                sources_complete = False
                doubtful_pass_ids.add(pass_id)
                doubt_reasons.add(reason)

    if listing is None:
        listing, listing_unknown = _stat_pass_files(state_dir)
        if listing_unknown:
            status = "unknown"
            sources_complete = False

    if source_scan_fallback:
        # A timed-out or unavailable index cannot tell us which files are
        # unindexed, so parse the complete listing and compare it with the
        # last readable ledger snapshot. The scan itself remains authoritative.
        _, records_by_id, scanned_ids, source_status, source_doubts = _rebuild_from_records(
            listing,
            previous_entries=indexed_entries,
            doubts=doubts,
            task_ref=task_ref,
            lane_id=lane_id,
        )
        if source_status == "unknown":
            status = "unknown"
            sources_complete = False
        doubtful_pass_ids.update(source_doubts)
        for pass_id, doubt_task, doubt_lane, reason in doubts:
            if (doubt_task, doubt_lane) == target:
                status = "unknown"
                sources_complete = False
                doubtful_pass_ids.add(pass_id)
                doubt_reasons.add(reason)
        # The full source scan already handled every listed file and every
        # prior target identity that is absent from the listing.
        indexed_entries = {}

    for pass_id, entry in indexed_entries.items():
        if entry != target or pass_id in records_by_id or pass_id in scanned_ids:
            continue
        record_path = _ledger_record_path(state_dir, pass_id)
        try:
            metadata = record_path.stat()
        except FileNotFoundError:
            status = "unknown"
            sources_complete = False
            doubtful_pass_ids.add(pass_id)
            continue
        except OSError:
            status = "unknown"
            sources_complete = False
            doubtful_pass_ids.add(pass_id)
            continue
        if not stat.S_ISREG(metadata.st_mode):
            status = "unknown"
            sources_complete = False
            doubtful_pass_ids.add(pass_id)
            continue
        try:
            payload = json.loads(record_path.read_text(encoding="utf-8"))
        except (OSError, UnicodeError, json.JSONDecodeError):
            status = "unknown"
            sources_complete = False
            doubtful_pass_ids.add(pass_id)
            continue
        if not isinstance(payload, dict):
            status = "unknown"
            sources_complete = False
            doubtful_pass_ids.add(pass_id)
            continue
        record_task = payload.get("task_ref")
        record_lane = payload.get("lane_id")
        if not isinstance(record_task, str) or not isinstance(record_lane, str):
            status = "unknown"
            sources_complete = False
            doubtful_pass_ids.add(pass_id)
            continue
        if (record_task, record_lane) == target:
            records_by_id[pass_id] = LanePassRecord(pass_id, payload, metadata.st_mtime)
        else:
            # The ledger's lane identity and source payload contradict each
            # other; neither side is enough to establish this lane's history.
            status = "unknown"
            sources_complete = False
            doubtful_pass_ids.add(pass_id)
            doubt_reasons.add("ledger_source_contradiction")
            doubts.add((pass_id, *target, "ledger_source_contradiction"))

    pending_entries: dict[str, tuple[str, str]] = {}
    indexed_ids = set(indexed_entries)
    for path, _listed_metadata in listing:
        pass_id = path.name[len(_PASS_PREFIX) : -len(_PASS_SUFFIX)]
        if pass_id in indexed_ids or pass_id in scanned_ids:
            continue
        parsed = _parse_record(path)
        if parsed is None:
            status = "unknown"
            sources_complete = False
            doubtful_pass_ids.add(pass_id)
            continue
        payload, metadata = parsed
        record_task = payload.get("task_ref")
        record_lane = payload.get("lane_id")
        if not isinstance(record_task, str) or not record_task or not isinstance(record_lane, str) or not record_lane:
            status = "unknown"
            sources_complete = False
            doubtful_pass_ids.add(pass_id)
            continue
        if append_ledger:
            pending_entries[pass_id] = (record_task, record_lane)
        if (record_task, record_lane) == target:
            records_by_id[pass_id] = LanePassRecord(pass_id, payload, metadata.st_mtime)

    if pending_entries:
        try:
            _heal_pass_ids(
                state_dir,
                entries=pending_entries,
                index_lock_timeout_seconds=max(0.0, deadline - time.monotonic()),
            )
        except IndexLockTimeout:
            status = "unknown"
            doubt_reasons.add("index_lock_timeout")
        except (OSError, UnicodeError, ValueError) as exc:
            logger.warning("could not heal offload pass ledger: %s", exc)

    # Reconcile on success as well as timeout. Replacements are atomic and
    # _read_ledger ignores a torn final append, so this read needs no lock.
    latest = _read_ledger(ledger_path)
    observations = dict(indexed_entries)
    observations.update({pass_id: target for pass_id in records_by_id})
    doubts.update(
        (pass_id, *previous, "ledger_source_contradiction")
        for pass_id, pair in latest.entries.items()
        if (previous := observations.get(pass_id)) is not None and previous != pair
    )
    if doubts - latest.doubts:
        try:
            # Even after an opening timeout, try the fence with the remaining
            # budget (zero means immediately available). Save source conflicts
            # as well as concurrent membership conflicts for future readers.
            with _index_lock(state_dir, timeout=max(0.0, deadline - time.monotonic())):
                latest = _read_ledger(ledger_path)
                doubts.update(
                    (pass_id, *previous, "ledger_source_contradiction")
                    for pass_id, pair in latest.entries.items()
                    if (previous := observations.get(pass_id)) is not None and previous != pair
                )
                if latest.rewrite_blocked:
                    logger.warning("could not preserve offload pass ledger doubts: ledger rewrite blocked")
                else:
                    _replace_ledger_locked(ledger_path, latest.entries, latest.doubts | doubts)
                    latest = _read_ledger(ledger_path)
        except OSError as exc:
            status = "unknown"
            if isinstance(exc, IndexLockTimeout):
                doubt_reasons.add("index_lock_timeout")
            logger.warning("could not preserve offload pass ledger doubts: %s", exc)
    if latest.rewrite_blocked:
        status = "unknown"
        sources_complete = False
        doubt_reasons.add("ledger_unreadable" if latest.unreadable else "doubt_row_malformed")
    for pass_id, doubt_task, doubt_lane, reason in latest.doubts | doubts:
        if (doubt_task, doubt_lane) == target:
            status = "unknown"
            sources_complete = False
            doubtful_pass_ids.add(pass_id)
            doubt_reasons.add(reason)
    for pass_id, entry in latest.entries.items():
        previous = indexed_entries.get(pass_id)
        if (previous == target and entry != target) or (pass_id in records_by_id and entry != target):
            records_by_id.pop(pass_id, None)
            status = "unknown"
            sources_complete = False
            doubtful_pass_ids.add(pass_id)
            doubt_reasons.add("ledger_source_contradiction")
        if entry == target and pass_id not in records_by_id and pass_id not in doubtful_pass_ids:
            parsed = _parse_record(_ledger_record_path(state_dir, pass_id))
            if parsed is None or (parsed[0].get("task_ref"), parsed[0].get("lane_id")) != target:
                status = "unknown"
                sources_complete = False
                doubtful_pass_ids.add(pass_id)
            else:
                payload, metadata = parsed
                records_by_id[pass_id] = LanePassRecord(pass_id, payload, metadata.st_mtime)

    records = tuple(sorted(records_by_id.values(), key=lambda record: (record.mtime, record.pass_id)))
    return LanePassRecords(
        records, status, tuple(sorted(doubtful_pass_ids)), sources_complete, tuple(sorted(doubt_reasons))
    )


def _ledger_record_path(state_dir: Path, pass_id: str) -> Path:
    return Path(state_dir) / f"{_PASS_PREFIX}{pass_id}{_PASS_SUFFIX}"


@dataclass
class _LanePassRecordsBuilder:
    records: dict[str, LanePassRecord]
    status: Literal["ok", "unknown"] = "ok"
    doubtful_pass_ids: set[str] = field(default_factory=set)
    sources_complete: bool = True
    doubt_reasons: set[str] = field(default_factory=set)


class TaskLanePassRecordsReader:
    """Read several lane histories from one ledger snapshot and source listing.

    The reader owns its cache, so callers can share one instance for a bounded
    operation such as a retire sweep without retaining stale state process-wide.
    """

    def __init__(
        self,
        state_dir: Path,
        *,
        lanes_by_task: Mapping[str, Iterable[str] | None],
        index_lock_timeout_seconds: float | None = None,
        deadline: float | None = None,
        monotonic: Callable[[], float] = time.monotonic,
        cursor: str | None = None,
        refresh: bool = False,
    ) -> None:
        self.deadline = deadline
        self._monotonic = monotonic
        self.cursor = cursor
        self.has_more = False
        self.skip_counts: Counter[str] = Counter()
        self.scan_progress: dict[str, Any] | None = None
        self._refresh = refresh
        self.state_dir = Path(state_dir)
        self._index_lock_timeout_seconds = _resolve_index_lock_timeout(index_lock_timeout_seconds)
        self._all_lanes_for = {task for task, lanes in lanes_by_task.items() if lanes is None}
        self._requested_lanes = {task: None if lanes is None else set(lanes) for task, lanes in lanes_by_task.items()}
        self._builders: dict[tuple[str, str], _LanePassRecordsBuilder] = {}
        self._authority_records: dict[tuple[str, str], dict[str, list[int]]] = {}
        self._authority_publications: dict[tuple[str, str], dict[str, tuple[int, int, int]]] = {}
        self._global_source_doubts: set[str] = set()
        self._global_doubt_reasons: tuple[str, ...] = ()
        self._loaded = False
        self._load_error: Exception | None = None
        self._ledger_compaction_error: Exception | None = None
        for task, lanes in self._requested_lanes.items():
            if lanes is not None:
                for lane in lanes:
                    self._ensure_pair(task, lane)

    def lane_records(self, task_ref: str, lane_id: str) -> LanePassRecords:
        self._ensure_loaded()
        builder = self._builders.get((task_ref, lane_id))
        if builder is None:
            if self._global_doubt_reasons:
                return LanePassRecords((), "unknown", sources_complete=False, doubt_reasons=self._global_doubt_reasons)
            if self.has_more:
                return LanePassRecords((), "unknown", sources_complete=False, doubt_reasons=("budget_exhausted",))
            return LanePassRecords((), "ok")
        return self._freeze(builder)

    def lane_authority(self, task_ref: str, lane_id: str) -> str | None:
        """Bind a complete bounded observation to record and ledger publications."""
        self._ensure_loaded()
        pair = (task_ref, lane_id)
        builder = self._builders.get(pair)
        if self.deadline is None or builder is None or builder.status != "ok" or not builder.sources_complete:
            return None
        evidence = (self._authority_records.get(pair, {}), self._authority_publications.get(pair, {}))
        return hashlib.sha256(json.dumps(evidence, sort_keys=True).encode()).hexdigest()

    def task_lane_pass_records(self, task_ref: str) -> dict[str, LanePassRecords]:
        self._ensure_loaded()
        return {
            lane_id: self._freeze(builder)
            for (record_task, lane_id), builder in self._builders.items()
            if record_task == task_ref
        }

    def _ensure_pair(self, task_ref: str, lane_id: str) -> _LanePassRecordsBuilder:
        return self._builders.setdefault((task_ref, lane_id), _LanePassRecordsBuilder({}))

    def _is_target(self, task_ref: str, lane_id: str) -> bool:
        if (task_ref, lane_id) in self._builders:
            return True
        if task_ref in self._all_lanes_for:
            self._ensure_pair(task_ref, lane_id)
            return True
        return False

    def _mark_unknown(
        self,
        pair: tuple[str, str],
        *,
        pass_id: str | None = None,
        source_incomplete: bool = False,
        doubt_reason: str | None = None,
        retryable: bool = False,
    ) -> None:
        builder = self._ensure_pair(*pair)
        builder.status = "unknown"
        if source_incomplete:
            builder.sources_complete = False
            if self.deadline is not None and retryable:
                self.has_more = True
        if pass_id is not None:
            builder.doubtful_pass_ids.add(pass_id)
        if doubt_reason is not None:
            builder.doubt_reasons.add(doubt_reason)

    def _mark_all_unknown(
        self,
        *,
        source_incomplete: bool = False,
        doubt_reason: str | None = None,
        retryable: bool = False,
    ) -> None:
        for pair in tuple(self._builders):
            self._mark_unknown(
                pair,
                source_incomplete=source_incomplete,
                doubt_reason=doubt_reason,
                retryable=retryable,
            )

    def _ensure_loaded(self) -> None:
        if self._loaded:
            if self._load_error is not None:
                raise self._load_error
            return
        self._loaded = True
        try:
            self._load()
        except Exception as exc:  # noqa: BLE001 — callers treat an unreadable index as unknown
            self._load_error = exc
            raise

    def _load(self) -> None:
        if self.deadline is not None:
            self._load_bounded()
            return
        self._index_lock_deadline = time.monotonic() + self._index_lock_timeout_seconds
        ledger_path = _ledger_path(self.state_dir)
        listing: list[tuple[Path, os.stat_result]]
        listing_unknown = False
        indexed_entries: dict[str, tuple[str, str]] = {}
        index_lock_available = False
        lock_timed_out = False
        rebuilt = False
        global_doubt_reasons: set[str] = set()
        snapshot: _LedgerSnapshot | None = None

        try:
            _remove_legacy_indexes(self.state_dir / _INDEX_DIRNAME)
            with _index_lock(self.state_dir, timeout=self._index_lock_timeout_seconds):
                index_lock_available = True
                snapshot = _read_ledger(ledger_path)
                if (
                    snapshot.rows >= 4096
                    and snapshot.rows > 2 * len(snapshot.entries)
                    and not snapshot.rewrite_blocked
                    and not snapshot.unreadable
                ):
                    uncompacted_snapshot = snapshot
                    try:
                        _replace_ledger_locked(ledger_path, snapshot.entries, snapshot.doubts)
                        compacted_snapshot = _read_ledger(ledger_path)
                        if compacted_snapshot.unreadable:
                            raise OSError("compacted offload pass ledger could not be read back")
                        snapshot = replace(compacted_snapshot, needs_rebuild=uncompacted_snapshot.needs_rebuild)
                    except Exception as exc:  # noqa: BLE001 — continue with the known-good locked snapshot
                        self._ledger_compaction_error = exc
                        snapshot = uncompacted_snapshot
                        logger.warning("could not compact offload pass ledger for %s: %s", ledger_path, exc)
        except OSError as exc:
            # The derived index can be unavailable while source records remain
            # useful. Fall back to one source listing and keep the uncertainty.
            logger.warning("could not open offload pass index for %s: %s", self.state_dir, exc)
            self._builders = {}
            self._global_source_doubts.clear()
            self._seed_explicit_lanes()
            lock_timed_out = isinstance(exc, IndexLockTimeout)
            if lock_timed_out:
                global_doubt_reasons.add("index_lock_timeout")
            # A lock timeout makes the index uncertain, not the source scan.
            # Read the atomically replaced ledger without the lock to retain
            # its target-lane doubts and known pass identities.
            snapshot = _read_ledger(ledger_path)
            index_lock_available = False

        # _index_lock protects ledger reads and writes only. Filesystem
        # listing and pass JSON parsing happen after its context has exited.
        assert snapshot is not None
        indexed_entries = snapshot.entries
        self._seed_all_task_lanes(indexed_entries)
        doubts = set(snapshot.doubts)
        self._apply_doubts(doubts)
        if snapshot.rewrite_blocked:
            global_doubt_reasons.add("ledger_unreadable" if snapshot.unreadable else "doubt_row_malformed")

        listing, listing_unknown = _stat_pass_files(self.state_dir)

        if not index_lock_available:
            # With no usable locked index snapshot, scan every source record
            # and compare it with the last readable ledger identities.
            indexed_entries = self._rebuild_from_listing(listing, snapshot.entries, doubts)
            self._apply_doubts(doubts)
            rebuilt = True
            if not lock_timed_out:
                # Preserve the existing recovery path for a non-timeout open
                # failure: a readable source record may still heal the ledger.
                healing_timed_out = self._read_unindexed_records(
                    listing,
                    indexed_ids=set(),
                    append_ledger=not snapshot.rewrite_blocked,
                )
                if healing_timed_out:
                    global_doubt_reasons.add("index_lock_timeout")
            self._reconcile_ledger(_read_ledger(ledger_path), indexed_entries, global_doubt_reasons)
        elif snapshot.needs_rebuild and not listing_unknown:
            # Rebuild from source outside the lock. Reacquire it only to read
            # the latest append-only rows and atomically replace the ledger.
            indexed_entries = self._rebuild_from_listing(listing, snapshot.entries, doubts)
            self._apply_doubts(doubts)
            rebuilt = True
            if not snapshot.rewrite_blocked:
                remaining = max(0.0, self._index_lock_deadline - time.monotonic())
                concurrent_entries: dict[str, tuple[str, str]] = {}
                try:
                    with _index_lock(self.state_dir, timeout=remaining):
                        latest = _read_ledger(ledger_path)
                        self._apply_doubts(latest.doubts)
                        concurrent_entries = {
                            pass_id: pair
                            for pass_id, pair in latest.entries.items()
                            if snapshot.publications.get(pass_id) != latest.publications.get(pass_id)
                        }
                        self._seed_all_task_lanes(concurrent_entries)
                        if latest.rewrite_blocked:
                            reason = "ledger_unreadable" if latest.unreadable else "doubt_row_malformed"
                            global_doubt_reasons.add(reason)
                            self._mark_all_unknown(source_incomplete=True, doubt_reason=reason)
                        else:
                            latest_entries = dict(indexed_entries)
                            latest_entries.update(concurrent_entries)
                            latest_doubts = set(doubts) | latest.doubts
                            for pass_id, pair in latest.entries.items():
                                rebuilt_pair = indexed_entries.get(pass_id)
                                if rebuilt_pair is not None and rebuilt_pair != pair:
                                    latest_doubts.add((pass_id, *pair, "ledger_source_contradiction"))
                                    if snapshot.publications.get(pass_id) != latest.publications.get(pass_id):
                                        # This row was published after our initial
                                        # snapshot. The out-of-lock scan cannot replace it.
                                        latest_entries[pass_id] = pair
                                        latest_doubts.add((pass_id, *rebuilt_pair, "ledger_source_contradiction"))
                            _replace_ledger_locked(ledger_path, latest_entries, latest_doubts)
                            indexed_entries = latest_entries
                            doubts = latest_doubts
                            self._apply_doubts(latest_doubts)
                except IndexLockTimeout as exc:
                    global_doubt_reasons.add("index_lock_timeout")
                    self._mark_all_unknown(doubt_reason="index_lock_timeout")
                    logger.warning("could not rebuild offload pass ledger: %s", exc)
                    latest = _read_ledger(ledger_path)
                    self._apply_doubts(latest.doubts)
                    if latest.rewrite_blocked:
                        reason = "ledger_unreadable" if latest.unreadable else "doubt_row_malformed"
                        global_doubt_reasons.add(reason)
                    concurrent_entries = {
                        pass_id: pair
                        for pass_id, pair in latest.entries.items()
                        if snapshot.publications.get(pass_id) != latest.publications.get(pass_id)
                    }
                    self._seed_all_task_lanes(concurrent_entries)
                except OSError as exc:
                    self._mark_all_unknown()
                    logger.warning("could not rebuild offload pass ledger: %s", exc)
                self._invalidate_conflicting_records(concurrent_entries)
                self._read_indexed_records(concurrent_entries)

        if not rebuilt:
            if listing_unknown:
                self._mark_all_unknown(source_incomplete=True)
            self._read_indexed_records(indexed_entries)
            healing_timed_out = self._read_unindexed_records(
                listing,
                indexed_ids=set(indexed_entries),
                append_ledger=index_lock_available and not snapshot.rewrite_blocked,
            )
            if healing_timed_out:
                global_doubt_reasons.add("index_lock_timeout")
            self._reconcile_ledger(_read_ledger_tail(ledger_path, snapshot), indexed_entries, global_doubt_reasons)

        if listing_unknown:
            # A partial listing can discover new lane builders during the
            # source pass, so mark every builder after source discovery ends.
            self._mark_all_unknown(source_incomplete=True)
        if not index_lock_available and "index_lock_timeout" not in global_doubt_reasons:
            self._mark_all_unknown()
        for reason in global_doubt_reasons:
            self._mark_all_unknown(
                source_incomplete=reason != "index_lock_timeout",
                doubt_reason=reason,
            )
        for pass_id in self._global_source_doubts:
            for pair in tuple(self._builders):
                self._mark_unknown(pair, pass_id=pass_id, source_incomplete=True)

    def _load_bounded(self) -> None:
        """Read-only, resumable sweep projection; the ordinary reader is unchanged.

        One scan generation visits every name of a sorted, stat-free listing.
        Each bounded invocation persists the evidence it gathered (listed
        inode, stat identity and a small projection per record) with a cursor
        in that order, so equal budgets keep advancing instead of revisiting
        completed records. Targets are actionable only when no listed name is
        left unvisited. Unattributable unread sources make all targets UNKNOWN
        (RES-21, Database Internals, ch. 9). Concurrent publications whose
        identity is known only invalidate the affected lanes. A new name or a
        changed directory-entry inode is unvisited again; removed names drop
        out. The next ordinary sweep after a complete
        generation starts a new one. Final authorization readers re-stat and
        re-read their target records from source. Evidence never replaces
        custody rows.
        """
        assert self.deadline is not None
        state_path = self.state_dir / _INDEX_DIRNAME / "sweep-cache" / "cursor.json"
        # reason -> whether another reading can remove it (combined with OR).
        global_reasons: dict[str, bool] = {}
        raced_names: set[str] = set()
        snapshot = _LedgerSnapshot({}, True)
        records: dict[str, dict[str, Any]] = {}
        before_records: dict[str, dict[str, Any]] = {}
        listing: dict[str, int] = {}
        # Full, size-capped payloads read from source by an authorization reader.
        fresh: dict[str, dict[str, object]] = {}
        generation = 1
        loaded_complete = False
        complete = False
        loaded = False
        visits = 0
        verified = 0
        changed = False

        def add_global_reason(reason: str, *, retryable: bool) -> None:
            global_reasons[reason] = global_reasons.get(reason, False) or retryable

        def expired() -> None:
            if self._monotonic() >= self.deadline:
                raise _PassReadDeadline

        def signature(metadata: os.stat_result) -> list[int]:
            return [metadata.st_dev, metadata.st_ino, metadata.st_size, metadata.st_mtime_ns, metadata.st_ctime_ns]

        def pair_of(payload: object) -> tuple[str, str] | None:
            if not isinstance(payload, dict):
                return None
            task, lane = payload.get("task_ref"), payload.get("lane_id")
            if isinstance(task, str) and task and isinstance(lane, str) and lane:
                return task, lane
            return None

        def evidence_doubts(entry: Mapping[str, Any] | None) -> set[tuple[str, str]]:
            values = entry.get("doubts") if entry else None
            return {
                (pair[0], pair[1])
                for pair in (values if isinstance(values, list) else ())
                if isinstance(pair, list) and len(pair) == 2 and all(isinstance(part, str) and part for part in pair)
            }

        def valid_evidence(entry: object) -> bool:
            if not isinstance(entry, dict) or type(entry.get("gen")) is not int or type(entry.get("dino")) is not int:
                return False
            identity = entry.get("stat")
            if isinstance(entry.get("unknown"), str) and entry["unknown"]:
                return identity is None or isinstance(identity, list)
            return (
                isinstance(identity, list)
                and len(identity) == 5
                and all(type(part) is int for part in identity)
                and pair_of(entry.get("payload")) is not None
                and type(entry.get("mtime")) in (int, float)
            )

        def load_state() -> None:
            # Missing, corrupt, stale or foreign state starts a fresh, empty
            # generation. Nothing in it is visited, so it is never complete.
            nonlocal generation, loaded_complete, records
            try:
                value = json.loads(state_path.read_bytes())
            except (OSError, UnicodeError, ValueError):
                return
            if not (
                isinstance(value, dict)
                and value.get("version") == _SWEEP_SCAN_STATE_VERSION
                and type(value.get("generation")) is int
                and value["generation"] > 0
                and type(value.get("complete")) is bool
                and (value.get("cursor") is None or isinstance(value.get("cursor"), str))
                and isinstance(value.get("records"), dict)
            ):
                return
            generation = value["generation"]
            loaded_complete = value["complete"]
            records = {name: entry for name, entry in value["records"].items() if valid_evidence(entry)}
            if self.cursor is None:
                self.cursor = value["cursor"]

        def save_state() -> None:
            try:
                state_path.parent.mkdir(parents=True, exist_ok=True)
                with tempfile.NamedTemporaryFile(mode="w", dir=state_path.parent, delete=False) as stream:
                    temporary = Path(stream.name)
                    try:
                        json.dump(
                            {
                                "version": _SWEEP_SCAN_STATE_VERSION,
                                "generation": generation,
                                "complete": complete,
                                "cursor": self.cursor,
                                "records": records,
                            },
                            stream,
                            separators=(",", ":"),
                        )
                        stream.close()
                        os.replace(temporary, state_path)
                    finally:
                        temporary.unlink(missing_ok=True)
            except OSError:
                self.skip_counts["pass_cache_unavailable"] += 1

        def unvisited(name: str) -> bool:
            entry = records.get(name)
            return name in raced_names or entry is None or entry["gen"] != generation or entry["dino"] != listing[name]

        def is_target(pair: tuple[str, str] | None) -> bool:
            return pair is not None and self._is_target(*pair)

        def observe(name: str, *, force_source: bool = False) -> dict[str, Any] | None:
            """Stat one listed record and return its evidence; None if it vanished."""
            path = self.state_dir / name
            pass_id = name[len(_PASS_PREFIX) : -len(_PASS_SUFFIX)]
            evidence: dict[str, Any] = {"gen": generation, "dino": listing[name], "stat": None}
            try:
                metadata = path.stat()
            except FileNotFoundError:
                return None
            except OSError:
                return {**evidence, "unknown": "pass_record_unreadable"}
            expired()
            evidence["stat"] = identity = signature(metadata)
            if metadata.st_ino != listing[name]:
                raced_names.add(name)
            if not stat.S_ISREG(metadata.st_mode):
                return {**evidence, "unknown": "pass_record_unreadable"}
            if metadata.st_size > SWEEP_PASS_RECORD_MAX_BYTES:
                return {**evidence, "unknown": "pass_record_oversized"}
            previous = records.get(name)
            previous_pair = pair_of(previous.get("payload")) if previous else None
            doubts = evidence_doubts(previous)
            refresh_target = self._refresh and (
                force_source or is_target(snapshot.entries.get(pass_id)) or is_target(previous_pair)
            )
            if previous and previous_pair and previous.get("stat") == identity and not (refresh_target or force_source):
                # Unchanged since an earlier visit: reuse its evidence without a read.
                return {
                    **evidence,
                    "payload": previous["payload"],
                    "mtime": previous["mtime"],
                    "doubts": sorted(doubts),
                }
            try:
                with path.open("rb") as stream:
                    raw = stream.read(SWEEP_PASS_RECORD_MAX_BYTES + 1)
                    read_identity = signature(os.fstat(stream.fileno()))
            except FileNotFoundError:
                return None
            except OSError:
                return {**evidence, "unknown": "pass_record_unreadable"}
            if len(raw) > SWEEP_PASS_RECORD_MAX_BYTES:
                return {**evidence, "unknown": "pass_record_oversized"}
            if read_identity != identity:
                # Rewritten while being read: not evidence, visit it again.
                self.skip_counts["pass_record_changed"] += 1
                raced_names.add(name)
                return None
            try:
                payload = json.loads(raw)
            except (UnicodeError, ValueError):
                return {**evidence, "unknown": "pass_record_unreadable"}
            pair = pair_of(payload)
            if pair is None:
                return {**evidence, "unknown": "pass_record_unreadable"}
            assert isinstance(payload, dict)
            # No routing_history, reports, prompts or other large fields survive
            # a sweep decode. Default readers retain full payloads.
            projection = {key: payload[key] for key in _SWEEP_PROJECTION_KEYS if key in payload}
            if "custody_hold" in payload:
                hold = payload["custody_hold"]
                active = hold.get("active") if isinstance(hold, dict) else None
                # Retain the boolean and distinguish malformed from absent
                # without caching the collection's potentially large diagnostics.
                projection["custody_hold"] = {"active": active} if type(active) is bool else None
            result = payload.get("result")
            if isinstance(result, dict):
                projection["result"] = {
                    key: result[key] for key in ("outcome", "base_sha", "findings_harvest") if key in result
                }
            if previous_pair is not None and previous_pair != pair:
                doubts.update((previous_pair, pair))
            if self._refresh and is_target(pair):
                fresh[name] = payload
            return {**evidence, "payload": projection, "mtime": metadata.st_mtime, "doubts": sorted(doubts)}

        def apply(name: str, entry: Mapping[str, Any]) -> None:
            pass_id = name[len(_PASS_PREFIX) : -len(_PASS_SUFFIX)]
            previous = snapshot.entries.get(pass_id)
            reason = entry.get("unknown")
            if reason:
                self.skip_counts[reason] += 1
                if previous is None:
                    add_global_reason(reason, retryable=False)
                elif self._is_target(*previous):
                    self._mark_unknown(previous, pass_id=pass_id, source_incomplete=True, doubt_reason=reason)
                return
            pair = pair_of(entry["payload"])
            assert pair is not None
            self._apply_doubts((pass_id, *doubt, "ledger_source_contradiction") for doubt in evidence_doubts(entry))
            if previous is not None and previous != pair:
                self._apply_doubts(
                    {
                        (pass_id, *previous, "ledger_source_contradiction"),
                        (pass_id, *pair, "ledger_source_contradiction"),
                    }
                )
            if self._is_target(*pair):
                if self._refresh and name not in fresh:
                    self._mark_unknown(
                        pair,
                        pass_id=pass_id,
                        source_incomplete=True,
                        doubt_reason="pass_record_unreadable",
                        retryable=True,
                    )
                    return
                # Final guards receive the full freshly read, size-capped
                # payload. The projection is only a filtering optimization.
                payload = fresh[name] if self._refresh else entry["payload"]
                self._ensure_pair(*pair).records[pass_id] = LanePassRecord(pass_id, payload, entry["mtime"])
                self._authority_records.setdefault(pair, {})[pass_id] = entry["stat"]

        def mark_publication(pass_id: str, pairs: set[tuple[str, str]], reason: str) -> None:
            if not pairs:
                add_global_reason(reason, retryable=True)
            affected = False
            for pair in pairs:
                if self._is_target(*pair):
                    affected = True
                    self._mark_unknown(
                        pair, pass_id=pass_id, source_incomplete=True, doubt_reason=reason, retryable=True
                    )
            if affected or not pairs:
                self.skip_counts[reason] += 1

        def reconcile_listing(initial: dict[str, int], current: dict[str, int], *, first_listing_raced: bool) -> None:
            """Attribute inserts, removes and replacements without trusting their evidence this pass."""
            nonlocal changed
            names = set(initial) | set(current)
            if first_listing_raced:
                names.update(before_records)
            for name in sorted(names):
                expired()
                pass_id = name[len(_PASS_PREFIX) : -len(_PASS_SUFFIX)]
                previous = records.get(name)
                before = before_records.get(name)
                # The listing already proves the directory entry is unchanged.
                # Do not restat or reopen thousands of historical sources to
                # attribute a small number of concurrent publications.
                if name in current and initial.get(name) == current[name] and name not in raced_names:
                    if not first_listing_raced:
                        continue
                    entry = previous
                    # A cold observation of a prefix-indexed member with the
                    # same source inode in both listings is sufficient. Any
                    # publication after that prefix is accounted for by the
                    # ledger tail (including duplicate membership rows). A
                    # new, unindexed or contradictory member still needs doubt.
                    if before is None and entry is not None and entry.get("stat") is not None:
                        pair = pair_of(entry.get("payload"))
                        if pair is not None and snapshot.entries.get(pass_id) == pair:
                            continue
                elif name in current:
                    listing[name] = current[name]
                    raced_names.discard(name)
                    entry = observe(name)
                    if entry is None:
                        raced_names.add(name)
                else:
                    raced_names.discard(name)
                    entry = None
                # For a cached member, require its pre-sample source identity
                # to agree across the first listing and reconciliation.
                if (
                    before is not None
                    and previous is not None
                    and entry is not None
                    and name not in raced_names
                    and before.get("stat") is not None
                    and before["stat"] == previous.get("stat") == entry.get("stat")
                    and before["dino"] == initial.get(name) == current.get(name)
                ):
                    continue
                pairs = set()
                for observed in (before, previous):
                    pairs.update(evidence_doubts(observed))
                    if observed is not None and (pair := pair_of(observed.get("payload"))) is not None:
                        pairs.add(pair)
                if (pair := snapshot.entries.get(pass_id)) is not None:
                    pairs.add(pair)
                if name in current:
                    pair = pair_of(entry.get("payload")) if entry else None
                    if pair is None:
                        # Like the ordinary source reader, attribute a failed
                        # read to the ledger's known identity when available.
                        # A record without that membership can belong to any lane.
                        if snapshot.entries.get(pass_id) is None:
                            add_global_reason("pass_directory_changed", retryable=True)
                        if entry is None:
                            records.pop(name, None)
                        else:
                            records[name] = entry
                    else:
                        pairs.add(pair)
                        assert entry is not None
                        records[name] = entry
                else:
                    records.pop(name, None)
                    listing.pop(name, None)
                changed = True
                mark_publication(pass_id, pairs, "pass_directory_changed")

        try:
            expired()
            load_state()
            if loaded_complete and not self._refresh:
                # The last generation was complete and has been acted on. A new
                # one re-stats every record, reusing unchanged evidence.
                generation += 1
                self.cursor = None
            loaded = True
            try:
                state_path.parent.mkdir(parents=True, exist_ok=True)
            except OSError:
                self.skip_counts["pass_cache_unavailable"] += 1
            # Preserve the prior identities before the first directory sample.
            # Visits below can overwrite them with precisely the publications
            # that reconciliation needs to distinguish from unchanged sources.
            before_records = records.copy()
            ledger_path = _ledger_path(self.state_dir)
            # Sample the ledger boundary before the directory observation. A
            # producer may already have published a file and append its row
            # during this read, even before the first directory listing.
            # Any row beyond the sampled prefix belongs to reconciliation.
            try:
                metadata = ledger_path.stat()
                boundary = (metadata.st_dev, metadata.st_ino, metadata.st_size)
            except FileNotFoundError:
                boundary = None
            except OSError:
                boundary = None
                add_global_reason("ledger_unreadable", retryable=True)
            directory_before = self.state_dir.stat()
            if boundary is not None:
                snapshot = _read_ledger(
                    ledger_path, deadline=self.deadline, monotonic=self._monotonic, boundary=boundary,
                )
            self._seed_all_task_lanes(snapshot.entries)
            self._apply_doubts(snapshot.doubts)
            for pass_id, pair in snapshot.entries.items():
                if self._is_target(*pair) and pass_id in snapshot.publications:
                    self._authority_publications.setdefault(pair, {})[pass_id] = snapshot.publications[pass_id]
            if snapshot.rewrite_blocked:
                add_global_reason(
                    "ledger_unreadable" if snapshot.unreadable else "doubt_row_malformed",
                    retryable=snapshot.retryable_doubt,
                )
            if snapshot.unattributed_rows:
                add_global_reason("ledger_changed", retryable=snapshot.retryable_doubt)
            listing, listing_unknown = _list_pass_names(
                self.state_dir, deadline=self.deadline, monotonic=self._monotonic
            )
            first_listing_raced = signature(directory_before) != signature(self.state_dir.stat())
            if listing_unknown:
                add_global_reason("pass_record_unreadable", retryable=True)
            if not listing_unknown:
                records = {name: entry for name, entry in records.items() if name in listing}
            pending = sorted(name for name in listing if unvisited(name))
            start = bisect.bisect_right(pending, self.cursor) if self.cursor else 0
            for name in pending[start:] + pending[:start]:
                expired()
                entry = observe(name)
                visits += 1
                self.cursor = name
                if entry is None:
                    # Keep the previous identity for attribution if the listed
                    # source vanished or raced its read.
                    raced_names.add(name)
                else:
                    records[name] = entry
            if self._refresh:
                for name in sorted(listing):
                    entry = records.get(name)
                    if entry is None or name in fresh or entry.get("unknown"):
                        continue
                    pass_id = name[len(_PASS_PREFIX) : -len(_PASS_SUFFIX)]
                    if not (is_target(pair_of(entry["payload"])) or is_target(snapshot.entries.get(pass_id))):
                        continue
                    expired()
                    entry = observe(name, force_source=True)
                    verified += 1
                    changed = changed or entry != records.get(name)
                    if entry is None:
                        raced_names.add(name)
                    else:
                        records[name] = entry
            expired()
            directory_after = self.state_dir.stat()
            if not listing_unknown and (signature(directory_before) != signature(directory_after) or raced_names):
                # Reconcile only changed pass entries. Other activity in the
                # state directory can overlap a long history scan without
                # invalidating every lane. If it also overlaps reconciliation,
                # take another bounded, cheap namespace observation.
                for _round in range(_SWEEP_RECONCILE_ROUNDS):
                    expired()
                    current, current_unknown = _list_pass_names(
                        self.state_dir, deadline=self.deadline, monotonic=self._monotonic
                    )
                    if current_unknown:
                        listing_unknown = True
                        add_global_reason("pass_record_unreadable", retryable=True)
                        break
                    reconcile_listing(dict(listing), current, first_listing_raced=first_listing_raced)
                    first_listing_raced = False
                    observed_after = self.state_dir.stat()
                    if not raced_names and signature(directory_after) == signature(observed_after):
                        break
                    directory_after = observed_after
                else:
                    add_global_reason("pass_directory_changed", retryable=True)
            complete = not listing_unknown and "pass_directory_changed" not in global_reasons and not any(unvisited(name) for name in listing)
            if not complete and not listing_unknown:
                add_global_reason("pass_directory_changed", retryable=True)
            for name in sorted(listing):
                if name in records:
                    apply(name, records[name])
            for pass_id, pair in snapshot.entries.items():
                if f"{_PASS_PREFIX}{pass_id}{_PASS_SUFFIX}" not in listing and self._is_target(*pair):
                    self._mark_unknown(
                        pair, pass_id=pass_id, source_incomplete=True, doubt_reason="pass_record_unreadable"
                    )
            # A ledger publication during the source scan is uncertainty, never
            # authority to act on an observation from before publication.
            try:
                metadata = ledger_path.stat()
                final_boundary = (metadata.st_dev, metadata.st_ino, metadata.st_size)
                if snapshot.ledger_end != final_boundary:
                    changes = _bounded_ledger_changes(
                        ledger_path, snapshot, deadline=self.deadline, monotonic=self._monotonic
                    )
                    if changes is None:
                        # Same file and size as the initial boundary means a pre-existing torn or
                        # oversized row; only a change since that sample is retryable.
                        add_global_reason("ledger_changed", retryable=final_boundary != boundary)
                    else:
                        for pass_id, task, lane in sorted(changes):
                            pairs = {(task, lane)}
                            observed = records.get(f"{_PASS_PREFIX}{pass_id}{_PASS_SUFFIX}")
                            if observed is not None and (pair := pair_of(observed.get("payload"))) is not None:
                                pairs.add(pair)
                            mark_publication(pass_id, pairs, "ledger_changed")
            except FileNotFoundError:
                if boundary is not None:
                    add_global_reason("ledger_changed", retryable=True)
            except _PassReadDeadline:
                raise
            except OSError:
                add_global_reason("ledger_unreadable", retryable=True)
        except _PassReadDeadline:
            complete = False
            self.has_more = True
            self.skip_counts["budget_exhausted"] += 1
            add_global_reason("budget_exhausted", retryable=True)
        except OSError:
            complete = False
            add_global_reason("pass_record_unreadable", retryable=True)
        finally:
            # Publish state only after loading it and making progress: an
            # invocation that expired early must not erase earlier progress.
            if loaded and (visits or changed or (complete and not loaded_complete)):
                for name in raced_names & records.keys():
                    records[name] = {**records[name], "gen": 0}
                save_state()
            self.scan_progress = {
                "generation": generation,
                "listed": len(listing),
                "visited": sum(1 for name in listing if not unvisited(name)),
                "visited_this_run": visits,
                "verified_this_run": verified,
                "complete": complete,
            }
        self._global_doubt_reasons = tuple(sorted(global_reasons))
        for reason, retryable in global_reasons.items():
            self._mark_all_unknown(source_incomplete=True, doubt_reason=reason, retryable=retryable)
            self.skip_counts[reason] = max(1, self.skip_counts[reason])
        if any(global_reasons.values()):
            self.has_more = True

    def _seed_explicit_lanes(self) -> None:
        # The set was cleared by the index fallback. Recreate the explicitly
        # requested targets from the immutable fallback request list.
        for task_ref, lanes in self._requested_lanes.items():
            if lanes is not None:
                for lane_id in lanes:
                    self._ensure_pair(task_ref, lane_id)

    def _seed_all_task_lanes(self, entries: Mapping[str, tuple[str, str]]) -> None:
        for task_ref, lane_id in entries.values():
            if task_ref in self._all_lanes_for:
                self._ensure_pair(task_ref, lane_id)

    def _apply_doubts(self, doubts: Iterable[tuple[str, str, str, str]]) -> None:
        for pass_id, task_ref, lane_id, reason in doubts:
            pair = (task_ref, lane_id)
            if self._is_target(*pair):
                self._mark_unknown(pair, pass_id=pass_id, source_incomplete=True, doubt_reason=reason)

    def _rebuild_from_listing(
        self,
        listing: list[tuple[Path, os.stat_result]],
        previous_entries: Mapping[str, tuple[str, str]],
        doubts: set[tuple[str, str, str, str]],
    ) -> dict[str, tuple[str, str]]:
        entries: dict[str, tuple[str, str]] = {}
        scanned_ids: set[str] = set()
        for path, _listed_metadata in listing:
            pass_id = path.name[len(_PASS_PREFIX) : -len(_PASS_SUFFIX)]
            scanned_ids.add(pass_id)
            previous = previous_entries.get(pass_id)
            parsed = _parse_record(path)
            if parsed is None:
                if previous is None:
                    self._global_source_doubts.add(pass_id)
                elif self._is_target(*previous):
                    self._mark_unknown(previous, pass_id=pass_id, source_incomplete=True)
                if previous is not None:
                    entries[pass_id] = previous
                continue

            payload, metadata = parsed
            record_task = payload.get("task_ref")
            record_lane = payload.get("lane_id")
            if (
                not isinstance(record_task, str)
                or not record_task
                or not isinstance(record_lane, str)
                or not record_lane
            ):
                if previous is None:
                    self._global_source_doubts.add(pass_id)
                elif self._is_target(*previous):
                    self._mark_unknown(previous, pass_id=pass_id, source_incomplete=True)
                if previous is not None:
                    entries[pass_id] = previous
                continue

            pair = (record_task, record_lane)
            if previous is not None and previous != pair:
                doubts.add((pass_id, *previous, "ledger_source_contradiction"))
            entries[pass_id] = pair
            if self._is_target(*pair):
                self._ensure_pair(*pair).records[pass_id] = LanePassRecord(pass_id, payload, metadata.st_mtime)

        for pass_id, previous in previous_entries.items():
            if pass_id in scanned_ids:
                continue
            entries[pass_id] = previous
            if self._is_target(*previous):
                self._mark_unknown(previous, pass_id=pass_id, source_incomplete=True)
        return entries

    def _reconcile_ledger(
        self, latest: _LedgerSnapshot, observed_entries: Mapping[str, tuple[str, str]], global_doubt_reasons: set[str]
    ) -> None:
        self._apply_doubts(latest.doubts)
        if latest.rewrite_blocked:
            global_doubt_reasons.add("ledger_unreadable" if latest.unreadable else "doubt_row_malformed")
        observations = dict(observed_entries)
        for pair, builder in self._builders.items():
            for pass_id in builder.records:
                observations.setdefault(pass_id, pair)
        conflicts = {
            (pass_id, *previous, "ledger_source_contradiction")
            for pass_id, pair in latest.entries.items()
            if (previous := observations.get(pass_id)) is not None and previous != pair
        }
        if conflicts:
            # Recovery can parse a newer source on its second pass. Preserve
            # the earlier conflict too, so fresh readers retain that evidence.
            self._apply_doubts(conflicts)
            try:
                remaining = max(0.0, self._index_lock_deadline - time.monotonic())
                with _index_lock(self.state_dir, timeout=remaining):
                    latest = _read_ledger(_ledger_path(self.state_dir))
                    if not latest.rewrite_blocked:
                        _replace_ledger_locked(_ledger_path(self.state_dir), latest.entries, latest.doubts | conflicts)
            except OSError as exc:
                if isinstance(exc, IndexLockTimeout):
                    global_doubt_reasons.add("index_lock_timeout")
                else:
                    self._mark_all_unknown()
                logger.warning("could not preserve offload pass ledger doubts: %s", exc)
            self._apply_doubts(latest.doubts)
            if latest.rewrite_blocked:
                global_doubt_reasons.add("ledger_unreadable" if latest.unreadable else "doubt_row_malformed")
        concurrent_entries = {
            pass_id: pair for pass_id, pair in latest.entries.items() if observations.get(pass_id) != pair
        }
        self._seed_all_task_lanes(concurrent_entries)
        for pass_id, pair in concurrent_entries.items():
            previous = observations.get(pass_id)
            if previous is not None:
                self._apply_doubts(
                    {
                        (pass_id, *previous, "ledger_source_contradiction"),
                        (pass_id, *pair, "ledger_source_contradiction"),
                    }
                )
        self._invalidate_conflicting_records(concurrent_entries)
        self._read_indexed_records(concurrent_entries)

    def _invalidate_conflicting_records(self, entries: Mapping[str, tuple[str, str]]) -> None:
        # A cached source observation predates these ledger identities. Drop it
        # before reading the current source so it cannot appear in both lanes.
        for pair, builder in tuple(self._builders.items()):
            for pass_id in tuple(builder.records):
                latest_pair = entries.get(pass_id)
                if latest_pair is None or latest_pair == pair:
                    continue
                del builder.records[pass_id]
                self._mark_unknown(
                    pair, pass_id=pass_id, source_incomplete=True, doubt_reason="ledger_source_contradiction"
                )
                if self._is_target(*latest_pair):
                    self._mark_unknown(
                        latest_pair, pass_id=pass_id, source_incomplete=True, doubt_reason="ledger_source_contradiction"
                    )

    def _read_indexed_records(self, indexed_entries: Mapping[str, tuple[str, str]]) -> None:
        for pass_id, pair in indexed_entries.items():
            if not self._is_target(*pair):
                continue
            # A completed publication can update the payload without changing
            # membership. Never retain the earlier cached payload if its
            # requested refresh fails to read the current source.
            self._ensure_pair(*pair).records.pop(pass_id, None)
            record_path = _ledger_record_path(self.state_dir, pass_id)
            try:
                metadata = record_path.stat()
            except OSError:
                self._mark_unknown(pair, pass_id=pass_id, source_incomplete=True)
                continue
            if not stat.S_ISREG(metadata.st_mode):
                self._mark_unknown(pair, pass_id=pass_id, source_incomplete=True)
                continue
            try:
                payload = json.loads(record_path.read_text(encoding="utf-8"))
            except (OSError, UnicodeError, json.JSONDecodeError):
                self._mark_unknown(pair, pass_id=pass_id, source_incomplete=True)
                continue
            if not isinstance(payload, dict):
                self._mark_unknown(pair, pass_id=pass_id, source_incomplete=True)
                continue
            record_task = payload.get("task_ref")
            record_lane = payload.get("lane_id")
            if not isinstance(record_task, str) or not isinstance(record_lane, str):
                self._mark_unknown(pair, pass_id=pass_id, source_incomplete=True)
                continue
            if (record_task, record_lane) != pair:
                # The ledger points this payload at this lane, so only this
                # lane inherits the contradiction as source doubt.
                self._mark_unknown(pair, pass_id=pass_id, source_incomplete=True)
                continue
            self._ensure_pair(*pair).records[pass_id] = LanePassRecord(pass_id, payload, metadata.st_mtime)

    def _read_unindexed_records(
        self,
        listing: list[tuple[Path, os.stat_result]],
        *,
        indexed_ids: set[str],
        append_ledger: bool = True,
    ) -> bool:
        pending_entries: dict[str, tuple[str, str]] = {}
        for path, _listed_metadata in listing:
            pass_id = path.name[len(_PASS_PREFIX) : -len(_PASS_SUFFIX)]
            if pass_id in indexed_ids:
                continue
            parsed = _parse_record(path)
            if parsed is None:
                self._global_source_doubts.add(pass_id)
                continue
            payload, metadata = parsed
            record_task = payload.get("task_ref")
            record_lane = payload.get("lane_id")
            if (
                not isinstance(record_task, str)
                or not record_task
                or not isinstance(record_lane, str)
                or not record_lane
            ):
                self._global_source_doubts.add(pass_id)
                continue
            pair = (record_task, record_lane)
            if append_ledger:
                pending_entries[pass_id] = pair
            if self._is_target(*pair):
                self._ensure_pair(*pair).records[pass_id] = LanePassRecord(pass_id, payload, metadata.st_mtime)

        if pending_entries:
            try:
                _heal_pass_ids(
                    self.state_dir,
                    entries=pending_entries,
                    index_lock_timeout_seconds=max(0.0, self._index_lock_deadline - time.monotonic()),
                )
            except IndexLockTimeout:
                return True
            except (OSError, UnicodeError, ValueError) as exc:
                logger.warning("could not heal offload pass ledger: %s", exc)
        return False

    @staticmethod
    def _freeze(builder: _LanePassRecordsBuilder) -> LanePassRecords:
        records = tuple(sorted(builder.records.values(), key=lambda record: (record.mtime, record.pass_id)))
        doubtful = tuple(sorted(builder.doubtful_pass_ids))
        reasons = tuple(sorted(builder.doubt_reasons))
        return LanePassRecords(records, builder.status, doubtful, builder.sources_complete, reasons)


def task_lane_pass_records(
    state_dir: Path,
    *,
    task_ref: str,
    lane_ids: Iterable[str] | None = None,
) -> dict[str, LanePassRecords]:
    """Return all matching lanes from one pass-file listing and ledger read."""

    reader = TaskLanePassRecordsReader(state_dir, lanes_by_task={task_ref: lane_ids})
    return reader.task_lane_pass_records(task_ref)
