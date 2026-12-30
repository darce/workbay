"""Handoff database ownership mark and local host identity.

Prevents split-brain writes when a repository's ``.task-state/handoff.db``
moves to another host (for example, from a laptop to the single orchestrator
on a VM). The database carries a single-row ``state_owner`` mark; the owning
host carries a matching ``state-owner.json`` file in its state directory.
Without a mark in the database, behavior is unchanged.

Canon rules enforced here:
- ``CON-11`` (check-then-act atomicity): ownership is checked while the
  SQLite RESERVED write lock is held inside the writing transaction, and
  transfers acquire ``BEGIN IMMEDIATE`` so no transfer fits between a
  writer's check and commit.
- ``SECD-05`` (fail-safe defaults): an unreadable or malformed owner mark or
  local identity refuses writes; it is never treated as "no owner".
- ``DATA-16`` (write() is not durability): ``state-owner.json`` is written
  to a sibling temporary file, flushed and ``fsync``ed before atomic rename,
  and the state directory is ``fsync``ed after rename.

Not covered in this lane (closed by a follow-on lane before the move):
- ``sqlite3.Cursor(conn)`` or ``sqlite3.Connection.execute(conn, ...)`` called on purpose,
- replacing the authorizer,
- ``PRAGMA writable_schema``,
- statements in autocommit mode and DDL outside a transaction,
- a whole transaction inside one ``executescript`` (with its own ``COMMIT``),
- connections opened directly instead of through ``_get_db_connection``,
- schema migration at connection open.
"""

from __future__ import annotations

import json
import os
import sqlite3
import tempfile
from contextlib import closing
from dataclasses import dataclass
from pathlib import Path
from typing import NoReturn

STATE_OWNER_FILENAME = "state-owner.json"
STATE_OWNER_TABLE = "state_owner"
STATE_OWNER_TEXT_MAX_LEN = 255
_IDENTITY_FIELDS = frozenset({"host", "repository", "number"})

STATE_OWNER_ERROR_REASONS: frozenset[str] = frozenset(
    {
        "state_owned_elsewhere",
        "state_owner_identity_missing",
        "state_owner_identity_invalid",
        "state_owner_mark_invalid",
        "state_owner_conflict",
        "state_owner_not_durable",
    }
)


def _validate_text_field(field_name: str, value: object) -> None:
    if not isinstance(value, str):
        raise ValueError(f"{field_name} must be a string")
    if not value or not value.strip():
        raise ValueError(f"{field_name} must not be empty or blank")
    if len(value) > STATE_OWNER_TEXT_MAX_LEN:
        raise ValueError(f"{field_name} must be at most {STATE_OWNER_TEXT_MAX_LEN} characters")
    if not value.isprintable():
        raise ValueError(f"{field_name} must contain only printable characters")


def _validate_number_field(value: object) -> None:
    if type(value) is not int:
        raise ValueError("number must be an integer")
    if value < 1:
        raise ValueError("number must be >= 1")


@dataclass(frozen=True)
class StateOwner:
    """Authoritative owner identity for a handoff state database."""

    host: str
    repository: str
    number: int

    def __post_init__(self) -> None:
        _validate_text_field("host", self.host)
        _validate_text_field("repository", self.repository)
        _validate_number_field(self.number)


class StateOwnerError(RuntimeError):
    """Typed refusal for handoff state ownership checks and transfers."""

    def __init__(self, reason: str, message: str) -> None:
        if reason not in STATE_OWNER_ERROR_REASONS:
            raise ValueError(f"unknown StateOwnerError reason: {reason!r}")
        self.reason = reason
        super().__init__(message)


def _strict_object_pairs_hook(pairs: list[tuple[str, object]]) -> dict[str, object]:
    result: dict[str, object] = {}
    for key, value in pairs:
        if key in result:
            raise ValueError(f"duplicate JSON key: {key!r}")
        result[key] = value
    return result


def _reject_json_constant(token: str) -> NoReturn:
    raise ValueError(f"invalid JSON constant: {token!r}")


def read_owner_mark(conn: sqlite3.Connection) -> StateOwner | None:
    """Read the single-row ``state_owner`` mark from *conn*.

    Uses ``sqlite3.Connection.execute(conn, ...)`` directly so reads bypass
    ``_TrackedConnection`` overrides. Matches ``main.sqlite_master.name``
    without case because SQLite object names are case-insensitive. Returns
    ``None`` only when no schema object matches ``state_owner``; more than one
    match, any non-table match, or a table without exactly one valid ``id = 1``
    row raises ``StateOwnerError('state_owner_mark_invalid', ...)``.
    """
    try:
        with closing(
            sqlite3.Connection.execute(
                conn,
                "SELECT type FROM main.sqlite_master WHERE lower(name) = 'state_owner'",
            )
        ) as cur:
            cur.row_factory = None
            schema_rows = cur.fetchall()
    except sqlite3.Error as exc:
        raise StateOwnerError(
            "state_owner_mark_invalid",
            f"cannot inspect state_owner table: {exc}",
        ) from exc

    if not schema_rows:
        return None
    if len(schema_rows) > 1:
        raise StateOwnerError(
            "state_owner_mark_invalid",
            f"expected a single state_owner schema object, found {len(schema_rows)}",
        )
    if schema_rows[0][0] != "table":
        raise StateOwnerError(
            "state_owner_mark_invalid",
            f"state_owner schema object has type {schema_rows[0][0]!r}, expected 'table'",
        )

    try:
        with closing(
            sqlite3.Connection.execute(
                conn,
                "SELECT id, host, repository, number FROM main.state_owner LIMIT 2",
            )
        ) as cur:
            cur.row_factory = None
            rows = cur.fetchall()
    except sqlite3.Error as exc:
        raise StateOwnerError(
            "state_owner_mark_invalid",
            f"cannot read state_owner mark: {exc}",
        ) from exc

    if len(rows) != 1:
        raise StateOwnerError(
            "state_owner_mark_invalid",
            f"state_owner table must contain exactly one row, found {len(rows)}",
        )

    row_id, host, repository, number = rows[0]
    if type(row_id) is not int or row_id != 1:
        raise StateOwnerError(
            "state_owner_mark_invalid",
            f"state_owner row id must be 1, got {row_id!r}",
        )
    try:
        return StateOwner(host=host, repository=repository, number=number)
    except ValueError as exc:
        raise StateOwnerError(
            "state_owner_mark_invalid",
            f"invalid state_owner row: {exc}",
        ) from exc


def read_local_identity(state_dir: str | os.PathLike[str]) -> StateOwner | None:
    """Read ``state-owner.json`` from *state_dir*.

    Returns ``None`` when the file does not exist. Any unreadable, damaged,
    wrongly typed, missing-field, or extra-field file raises
    ``StateOwnerError('state_owner_identity_invalid', ...)``.
    """
    path = Path(state_dir) / STATE_OWNER_FILENAME
    try:
        raw = path.read_text(encoding="utf-8")
    except FileNotFoundError as exc:
        try:
            is_broken_symlink = path.is_symlink()
        except OSError:
            is_broken_symlink = False
        if is_broken_symlink:
            raise StateOwnerError(
                "state_owner_identity_invalid",
                f"local identity file {path} is a broken symlink",
            ) from exc
        return None
    except (OSError, UnicodeDecodeError) as exc:
        raise StateOwnerError(
            "state_owner_identity_invalid",
            f"cannot read local identity file {path}: {exc}",
        ) from exc

    try:
        parsed = json.loads(
            raw,
            object_pairs_hook=_strict_object_pairs_hook,
            parse_constant=_reject_json_constant,
        )
    except ValueError as exc:
        raise StateOwnerError(
            "state_owner_identity_invalid",
            f"invalid JSON in local identity file {path}: {exc}",
        ) from exc

    if not isinstance(parsed, dict):
        raise StateOwnerError(
            "state_owner_identity_invalid",
            f"local identity file {path} must contain a JSON object",
        )
    if set(parsed.keys()) != _IDENTITY_FIELDS:
        raise StateOwnerError(
            "state_owner_identity_invalid",
            f"local identity file {path} must have exact fields {sorted(_IDENTITY_FIELDS)}, got {sorted(parsed.keys())}",
        )

    try:
        return StateOwner(
            host=parsed["host"],
            repository=parsed["repository"],
            number=parsed["number"],
        )
    except ValueError as exc:
        raise StateOwnerError(
            "state_owner_identity_invalid",
            f"invalid values in local identity file {path}: {exc}",
        ) from exc


def write_local_identity(state_dir: str | os.PathLike[str], owner: StateOwner) -> Path:
    """Durably write ``state-owner.json`` into *state_dir* ([DATA-16]).

    The *state_dir* state folder must exist already before calling this
    function for full crash durability: it writes to a temporary file in
    *state_dir*, flushes and ``fsync``s the file before atomically renaming it
    into place, then ``fsync``s *state_dir* itself (not any newly created
    parent directories). On failure before rename, removes the temporary file
    and leaves any previous ``state-owner.json`` untouched.
    """
    if not isinstance(owner, StateOwner):
        raise TypeError(f"owner must be a StateOwner, got {type(owner).__name__}")

    directory = Path(state_dir)
    directory.mkdir(parents=True, exist_ok=True)
    target = directory / STATE_OWNER_FILENAME
    payload = (
        json.dumps(
            {
                "host": owner.host,
                "repository": owner.repository,
                "number": owner.number,
            },
            indent=2,
            sort_keys=True,
        )
        + "\n"
    )

    fd, tmp_name = tempfile.mkstemp(dir=directory, prefix=".state-owner.", suffix=".tmp")
    tmp_path = Path(tmp_name)
    renamed = False
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            fd = -1
            handle.write(payload)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(tmp_path, target)
        renamed = True
    except BaseException:
        if fd != -1:
            try:
                os.close(fd)
            except OSError:
                pass
        if not renamed:
            try:
                tmp_path.unlink(missing_ok=True)
            except OSError:
                pass
        raise

    dir_flags = os.O_RDONLY | getattr(os, "O_DIRECTORY", 0)
    dir_fd = os.open(directory, dir_flags)
    try:
        os.fsync(dir_fd)
    finally:
        os.close(dir_fd)
    return target


def check_owner(conn: sqlite3.Connection, state_dir: str | os.PathLike[str]) -> None:
    """Verify that *state_dir*'s local identity matches *conn*'s owner mark.

    Returns immediately when *conn* has no ``state_owner`` mark or when the
    local identity matches the mark in all three fields (host, repository,
    number). Raises :class:`StateOwnerError` otherwise.
    """
    mark = read_owner_mark(conn)
    if mark is None:
        return
    identity = read_local_identity(state_dir)
    if identity is None:
        raise StateOwnerError(
            "state_owner_identity_missing",
            f"this state lives on {mark.host} "
            f"(local {STATE_OWNER_FILENAME} missing in {Path(state_dir)}; "
            f"repository={mark.repository!r}, number={mark.number})",
        )
    if identity.host != mark.host or identity.repository != mark.repository or identity.number != mark.number:
        raise StateOwnerError(
            "state_owned_elsewhere",
            f"this state lives on {mark.host} "
            f"(mark: host={mark.host!r}, repository={mark.repository!r}, number={mark.number}; "
            f"local: host={identity.host!r}, repository={identity.repository!r}, number={identity.number})",
        )


def transfer_owner(
    db_path: str | os.PathLike[str],
    *,
    expected: StateOwner | None,
    new: StateOwner,
) -> StateOwner:
    """Atomically compare-and-set the ``state_owner`` mark in *db_path*.

    Opens *db_path* with ``connect_handoff_db(db_path, existing_only=True)``
    so a missing database is never created. In one ``BEGIN IMMEDIATE``
    transaction, compares the stored mark with *expected* (``None`` for an
    unowned database), enforces ``new.number == 1`` for the first owner and
    ``new.number == expected.number + 1`` afterwards, writes *new*, and reads
    the mark back before committing (rolling back with ``state_owner_conflict``
    if a trigger suppressed or altered the write). This is the sole path that
    creates the ``state_owner`` table.

    Success means SQLite committed the mark with ``synchronous=FULL`` so
    the transfer survives power loss. If this connection cannot confirm
    FULL, the transfer fails before starting the transaction.
    """
    if expected is not None and not isinstance(expected, StateOwner):
        raise TypeError(f"expected must be a StateOwner or None, got {type(expected).__name__}")
    if not isinstance(new, StateOwner):
        raise TypeError(f"new must be a StateOwner, got {type(new).__name__}")

    from .shared_schema import connect_handoff_db

    conn = connect_handoff_db(db_path, existing_only=True)
    try:
        conn.isolation_level = None
        try:
            conn.execute("PRAGMA synchronous = FULL")
            level = conn.execute("PRAGMA synchronous").fetchone()
            if level is None or level[0] != 2:
                raise sqlite3.OperationalError("PRAGMA synchronous did not report FULL")
        except sqlite3.Error as exc:
            raise StateOwnerError("state_owner_not_durable", "Cannot guarantee a durable state owner transfer") from exc
        conn.execute("BEGIN IMMEDIATE")
        try:
            current = read_owner_mark(conn)
            if current != expected:
                raise StateOwnerError(
                    "state_owner_conflict",
                    f"state owner conflict: expected {expected!r}, found {current!r}",
                )
            expected_number = 1 if expected is None else expected.number + 1
            if new.number != expected_number:
                raise StateOwnerError(
                    "state_owner_conflict",
                    f"state owner conflict: new owner number must be {expected_number}, got {new.number}",
                )
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS state_owner (
                    id INTEGER PRIMARY KEY CHECK (id = 1),
                    host TEXT NOT NULL CHECK (
                        typeof(host) = 'text' AND length(trim(host)) > 0 AND length(host) <= 255
                    ),
                    repository TEXT NOT NULL CHECK (
                        typeof(repository) = 'text' AND length(trim(repository)) > 0 AND length(repository) <= 255
                    ),
                    number INTEGER NOT NULL CHECK (typeof(number) = 'integer' AND number >= 1)
                )
                """
            )
            if current is None:
                conn.execute(
                    "INSERT INTO state_owner (id, host, repository, number) VALUES (1, ?, ?, ?)",
                    (new.host, new.repository, new.number),
                )
            else:
                conn.execute(
                    "UPDATE state_owner SET host = ?, repository = ?, number = ? WHERE id = 1",
                    (new.host, new.repository, new.number),
                )
            written = read_owner_mark(conn)
            if written != new:
                raise StateOwnerError(
                    "state_owner_conflict",
                    f"state owner conflict: wrote {new!r}, read back {written!r}",
                )
            conn.commit()
        except BaseException:
            if conn.in_transaction:
                conn.rollback()
            raise
    finally:
        conn.close()
    return new
