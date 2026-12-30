"""Mutating ``task-finish`` subcommand.

Wraps the canonical end-of-task close sequence documented at
``packages/workbay-system/skills/branch-lifecycle/body.md`` step 9 in a
single Make-callable target so the order is mechanical and a stalled
operator never leaves an inconsistent / unarchived task row /
orphaned linked worktree behind.

Attached supersession requires Handoff's atomic archive and the native reaper's
incarnation-bound journal. The sequence below applies to ordinary landed tasks.

1. ``mcp-workbay-handoff complete-task --operation done`` — flip the live
   row to ``done`` through the core conditional-completion port, fenced on
   the exact selected row (revision/status/target identity) and a refreshed
   explicit-completion target-source qualification. A changed or no-longer
   qualified row is refused, never overwritten (no revision elision/retry).
2. (Best-effort) auto-reap open worktree lanes for the *finishing*
   task only (T11). Closes via the orchestrator/handoff surface when
   available, else updates the local state DB; status is ``merged``
   when ``target_branch`` is merged into primary HEAD, else ``closed``.
   Each reaped lane is named in the receipt (``reaped_lanes``). Lanes
   that still cannot be closed surface ``lane_close_skipped``. Absent
   a state DB we proceed silently. Other tasks' lanes are never touched.
3. ``sync-task-plan-checklist --quiet`` — final full-plan sweep, VERIFY-ONLY
   (dry-run, no ``--apply``) while the active row's ``task_plan_path`` and
   decision/test evidence are still readable. task-finish runs POST-merge in
   a worktree it is about to delete, and plan docs reach the integration
   branch ONLY via the feature-branch merge — so writing ticks here would
   silently discard them. A non-zero dry-run ``ticked`` therefore means the
   merged plan is missing evidence-backed boxes (the operator skipped the
   pre-merge ``finalize-plan``); it is surfaced as a ``plan_checklist_drift``
   warning rather than written. The persisting sweep lives in the
   ``finalize-plan`` subcommand, run on the feature branch BEFORE merge.
   Failure-as-warning: a malformed plan never blocks the close sequence; the
   slim sync receipt is merged under the ``checklist_sync`` key.
4. ``mcp-workbay-handoff complete-task --operation archive --keep-live`` — snapshot the
   row into ``task_archives``, fenced on the Done revision step 1 returned (or
   the selected live Done row) with the same target identity; the port
   re-qualifies the target, so a writer or target dirt after Done is refused.
   The live Done row is retained, as in the legacy task-finish close sequence.
5. Record the branch identity (``branch_tip_sha`` / ``branch_tip_observed_at``
   / ``branch_tip_source``) on the task's ``worktree_lanes`` rows. This runs
   BEFORE steps 6 and 7 and runs unconditionally, because the failure it
   closes is ordered: lane branch tip -> branch ref -> row-side decision.
   Deleting the ref without first copying its identity onto the row leaves the
   row permanently undecidable — a branch *name* stops resolving the instant
   the ref is collected, and no later heuristic can reconstruct which commit
   the lane produced. An unresolvable tip records nothing rather than
   overwriting an earlier observation with NULL.
6. ``git worktree remove`` for the row's ``target_worktree_path`` when
   it points at a real linked worktree distinct from the primary
   repo — the linked worktree is no longer needed once the task is
   archived. Step 3 is verify-only, so it does not write plan ticks. Automatic
   ``--force`` is allowed only when ``target_branch`` is fully merged into
   primary HEAD and every dirty path is a cache/``.venv`` artifact, the
   checklist-sync sidecar, or a tracked plan modification whose complete
   diff consists of paired checklist lines changed only from ``[ ]`` to
   ``[x]`` or ``[X]``. Untracked, added, deleted, renamed, copied, prose,
   whitespace, or otherwise unparseable plan changes keep the worktree. An
   unmerged/unknown branch never auto-forces (its worktree may hold the only
   copy of unmerged work). A refused or failed remove keeps the durable
    archive intent but returns a retryable ``cleanup_pending`` result. Owned
    targets must be physically absent; a proven primary/integration/MAINT
    no-op is reported separately as not applicable.
7. ``git branch -d`` for the row's ``target_branch`` when it exists
   locally, is fully merged into the current HEAD, is not the branch
   currently checked out, and is not checked out in another linked
   worktree. ``-d`` is the safe variant — git itself refuses unmerged
   branches — so the worst case is a ``skipped_unmerged`` receipt
   field, never a destructive surprise.

Step ordering is load-bearing: archive MUST run before the worktree
remove so the write-side guard still sees a live worktree at the time
the archive write lands. The branch delete MUST run after the worktree
remove because git refuses to delete a branch that is checked out in a
worktree — including the linked worktree we just tore down. Inverting
the archive/worktree order is the failure mode the
``mcp-workbay-handoff`` write-side-guard scope captures (see
``docs/scopes/handoff-write-side-guard-archive-no-worktree-scope.md``).

Folding the branch delete into this target removes the previous
``manual git branch -d`` step from the branch-lifecycle skill and
eliminates the post-merge contingency where the row's ``target_branch``
no longer mapped to a live worktree at the time the close ran (the row
is set/archive-written *before* the branch is deleted here). It also
keeps the cleanup inside an authorized make target, so the auto-mode
classifier never sees a standalone ``git branch -d`` invocation.

Codemap reindex requests are queued by default and a detached runner is
started. Set ``WORKBAY_CODEMAP_REINDEX`` to ``0``, ``off``, ``false``, or
``no`` to keep the queued request for a later manual run without spawning the
runner during task-finish.
"""

from __future__ import annotations

import argparse
import contextvars
import json
import os
import re
import sqlite3
import subprocess
import sys
import time
from collections.abc import Callable
from contextlib import closing, suppress
from pathlib import Path
from typing import Any

import resolver
import session_heartbeat
import uv_provisioning

from . import _common

# Re-export for sibling importers/tests that probe the task-finish surface.
worktree_has_live_session = session_heartbeat.worktree_has_live_session


_CANONICAL_CONNECT_UNRESOLVED = object()
_canonical_connect_handoff_db: Any = _CANONICAL_CONNECT_UNRESOLVED


HANDOFF_SQLITE_BUSY_TIMEOUT_MS = 30_000
TASK_FINISH_GIT_TIMEOUT_S = 10.0


def _busy_timeout_ms() -> int:
    """Return the configured SQLite wait without permitting a sub-contract bound."""
    configured = os.environ.get("HANDOFF_SQLITE_BUSY_TIMEOUT_MS", "")
    try:
        return max(HANDOFF_SQLITE_BUSY_TIMEOUT_MS, int(configured))
    except ValueError:
        return HANDOFF_SQLITE_BUSY_TIMEOUT_MS


def _is_lock_contention(exc: BaseException) -> bool:
    """Recognize the lock failures SQLite may return without using its handler."""
    message = str(exc).lower()
    return "locked" in message or "busy" in message


def _apply_wal_with_deadline(conn: sqlite3.Connection, *, deadline: float) -> None:
    """Apply WAL despite journal-mode conversion bypassing ``busy_timeout``."""
    last_error: sqlite3.OperationalError | None = None
    while True:
        try:
            row = conn.execute("PRAGMA journal_mode=WAL").fetchone()
            if row is not None and str(row[0]).lower() == "wal":
                return
            last_error = sqlite3.OperationalError("PRAGMA journal_mode=WAL did not take effect")
        except sqlite3.OperationalError as exc:
            if not _is_lock_contention(exc):
                raise
            last_error = exc
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            assert last_error is not None
            raise last_error
        time.sleep(min(0.05, remaining))


def _connect(path: Path) -> sqlite3.Connection:
    """Open a handoff writer in WAL mode. The caller owns ``close()``.

    Retry the exclusive journal transition up to the contention deadline
    because SQLite can bypass ``busy_timeout`` for that statement.
    """
    global _canonical_connect_handoff_db
    if _canonical_connect_handoff_db is _CANONICAL_CONNECT_UNRESOLVED:
        try:
            from workbay_handoff_mcp.shared_schema import (  # noqa: PLC0415
                connect_handoff_db,
            )
        except ImportError:
            # The lifecycle payload also runs before/without the handoff package.
            _canonical_connect_handoff_db = None
        else:
            _canonical_connect_handoff_db = connect_handoff_db
    timeout_ms = _busy_timeout_ms()
    deadline = time.monotonic() + timeout_ms / 1000.0
    if _canonical_connect_handoff_db is not None:
        while True:
            try:
                conn = _canonical_connect_handoff_db(path)
            except sqlite3.OperationalError as exc:
                retryable = _is_lock_contention(exc)
                final_error: BaseException = exc
            except RuntimeError as exc:
                # Canonical WAL readback reports a silent conversion no-op as
                # RuntimeError rather than sqlite3.OperationalError.
                retryable = "journal_mode" in str(exc).lower()
                final_error = sqlite3.OperationalError("canonical handoff SQLite connection failed")
                final_error.__cause__ = exc
            else:
                try:
                    conn.execute(f"PRAGMA busy_timeout={timeout_ms}")
                except Exception:
                    conn.close()
                    raise
                return conn
            remaining = deadline - time.monotonic()
            if not retryable or remaining <= 0:
                raise final_error
            time.sleep(min(0.05, remaining))

    conn = sqlite3.connect(path, timeout=timeout_ms / 1000.0)
    try:
        conn.execute(f"PRAGMA busy_timeout={timeout_ms}")
        _apply_wal_with_deadline(conn, deadline=deadline)
    except Exception:
        conn.close()
        raise
    return conn


def _log_sqlite_error(exc: sqlite3.Error, *, site: str) -> None:
    """Make a best-effort SQLite degradation visible without leaking details."""
    print(
        f"task_finish: sqlite_error class={type(exc).__name__} site={site}",
        file=sys.stderr,
    )


def _read_active_task_ref(repo: Path) -> str | None:
    """Derive the active task_ref from the live ``handoff_state`` rows.

    The singular ``task_ref`` is read from ``handoff.db`` (read-only) on
    each call. ``workspace_ambiguous`` and ``none`` both yield
    ``None`` — task-finish must not pick a winner; the operator-supplied
    ``--task`` flag is the disambiguation surface.
    """
    view = _common.derive_workspace_summary_view(repo)
    view.require_readable()
    if view.shape != "single":
        return None
    return view.task_ref if view.task_ref else None


def _read_handoff_identity(repo: Path, task_ref: str) -> dict[str, Any]:
    """Read the row's identity directly from the handoff DB by exact task_ref.

    Goes through the local sqlite store rather than ``mcp-workbay-handoff
    state`` so the lookup is fully bound by the requested ``task_ref``.
    The CLI's ``state`` subcommand falls back to cwd-active resolution
    when its positional argument is dropped or shadowed by argparse —
    that ambiguity has bitten the dogfood close where ``task-finish``
    runs from the primary worktree (whose cwd-active row is a different
    MAINT task) on behalf of the finishing task. A direct row read
    eliminates the fallback surface entirely and mirrors the pattern
    already used by ``_open_lanes_for_task`` below.

    The selected row carries the database file identity observed during its
    read. A missing database or an unverified read carries no selection.

    When no live row exists the lookup falls back to the
    ``task_archives`` snapshot (see ``_read_archived_identity``): a prior
    ``task-finish`` may have archived the row — clearing ``handoff_state``
    — but left the linked worktree behind because the branch was unmerged
    at the time. Recovering identity from the archive lets a re-run AFTER
    a manual merge still reap that orphan worktree.
    """
    lookup_path = _common.handoff_db_path(repo)
    try:
        db_path = lookup_path.resolve(strict=True)
        before = db_path.stat()
        with closing(_common.connect_handoff_db_readonly(db_path, timeout=_busy_timeout_ms() / 1000.0)) as conn:
            # The live row and the archive marker are one SQLite snapshot.
            conn.execute("BEGIN")
            cursor = conn.execute("SELECT * FROM handoff_state WHERE task_ref = ?", (task_ref,))
            row = cursor.fetchone()
            archived = _read_archived_identity(conn, task_ref)
            if row is not None:
                columns = dict(zip((col[0] for col in cursor.description), tuple(row), strict=True))
                revision = columns.get("revision")
                result = {
                    "target_branch": columns.get("target_branch") or "",
                    "target_worktree_path": columns.get("target_worktree_path") or "",
                    "status": columns.get("status") or "",
                    "revision": revision if type(revision) is int else None,
                    "source": "live",
                }
                if archived:
                    result.update(
                        archived_snapshot_present=True,
                        archived_status=str(archived.get("status") or ""),
                        archived_revision=archived.get("revision"),
                        archived_task_ref=str(archived.get("task_ref") or ""),
                        archived_snapshot_corrupt=bool(archived.get("snapshot_corrupt")),
                        archived_target_branch=str(archived.get("target_branch") or ""),
                        archived_target_worktree_path=str(archived.get("target_worktree_path") or ""),
                    )
                # A restored live generation cannot hide prior supersession.
                if "task_supersession" in archived:
                    result["task_supersession"] = archived["task_supersession"]
            elif archived:
                result = {**archived, "source": "archived"}
            else:
                result = {"source": "absent"}
            after = db_path.stat()
            if lookup_path.resolve(strict=True) != db_path or not os.path.samestat(before, after):
                return {"source": "unverified"}
            return {**result, "db_identity": (str(db_path), before.st_dev, before.st_ino)}
    except FileNotFoundError:
        return {"source": "absent"}
    except sqlite3.Error as exc:
        _log_sqlite_error(exc, site="_read_handoff_identity")
    except (OSError, RuntimeError):
        pass
    return {"source": "unverified"}


def _integration_target_branches(repo: Path, task_ref: str) -> set[str]:
    """Return main and per-task slice integration branches."""
    branches = {"main"}
    manifest = repo / "config" / "lane-orchestration" / f"{task_ref}.json"
    try:
        payload = json.loads(manifest.read_text(encoding="utf-8"))
    except (OSError, ValueError, UnicodeError):
        return branches
    if not isinstance(payload, dict):
        return branches
    raw = payload.get("integration_branch")
    values = [raw] if isinstance(raw, str) else raw if isinstance(raw, list) else []
    branches.update(value.strip() for value in values if isinstance(value, str) and value.strip())
    return branches


def _release_target_branches(repo: Path) -> set[str]:
    """Return main and the configured default branch as release targets.

    The primary checkout path and its checked-out branch have separate guards
    in worktree removal and branch deletion.
    """
    branches = {"main"}
    default_ref = _common.run_subprocess(
        ["git", "-C", str(repo), "symbolic-ref", "--quiet", "--short", "refs/remotes/origin/HEAD"],
        timeout=TASK_FINISH_GIT_TIMEOUT_S,
    )
    if default_ref is not None and default_ref.returncode == 0:
        ref = (default_ref.stdout or "").strip()
        default_branch = ref.removeprefix("origin/")
        if default_branch:
            branches.add(default_branch)
    return branches


def _path_resolves_to_primary(primary: Path, target_worktree_path: str) -> bool:
    if not target_worktree_path:
        return False
    try:
        return Path(target_worktree_path).resolve() == primary.resolve()
    except (OSError, RuntimeError, ValueError):
        return False


def _is_on_main_maint_without_owned_worktree(
    primary: Path,
    task_ref: str,
    identity: dict[str, Any],
    target_branch: str,
    target_worktree_path: str,
) -> bool:
    """Recognize a live/archive MAINT task that has no feature cleanup target.

    MAINT tasks are often registered directly on the primary integration
    branch. Treat an empty identity as not applicable only when the task row
    exists, the primary is on an integration branch, and Git has neither the
    canonical task branch nor a linked worktree for it. A missing/shapeless
    task identity for an ordinary feature task remains unverified.
    """
    if not task_ref.strip().upper().startswith("MAINT-"):
        return False
    if (
        identity.get("source") not in {"live", "archived"}
        or identity.get("snapshot_corrupt")
        or target_branch
        or target_worktree_path
    ):
        return False
    integration_branches = _integration_target_branches(primary, task_ref)
    if _current_branch(primary) not in integration_branches:
        return False
    expected_branch = resolver.format_branch_name(task_ref) or f"feature/{task_ref.lower()}"
    branch_exists = _common.run_subprocess(
        [
            "git",
            "-C",
            str(primary),
            "show-ref",
            "--verify",
            "--quiet",
            f"refs/heads/{expected_branch}",
        ],
        timeout=TASK_FINISH_GIT_TIMEOUT_S,
    )
    if branch_exists is None or branch_exists.returncode != 1:
        return False
    worktrees = _common.run_subprocess(
        ["git", "-C", str(primary), "worktree", "list", "--porcelain"],
        timeout=TASK_FINISH_GIT_TIMEOUT_S,
    )
    if worktrees is None or worktrees.returncode != 0:
        return False
    expected_ref = f"refs/heads/{expected_branch}"
    return not any(line.strip() == f"branch {expected_ref}" for line in (worktrees.stdout or "").splitlines())


def _state_sync_identity_from_spools(repo: Path, task_ref: str) -> dict[str, str] | None:
    """Recover the newest complete state_sync identity from the two durable spools."""
    state_dir = repo / ".task-state"
    paths = (
        state_dir / "pending-workflow-events.jsonl",
        state_dir / "projection-dead-letter.jsonl",
    )
    best: tuple[float, int, dict[str, str]] | None = None
    release_branches = _release_target_branches(repo)
    for file_order, path in enumerate(paths):
        try:
            stat = path.stat()
            fallback_time = stat.st_mtime
            lines = path.read_text(encoding="utf-8", errors="replace").splitlines()
        except OSError:
            continue
        for line_number, line in enumerate(lines):
            try:
                event = json.loads(line)
            except (ValueError, TypeError):
                continue
            if not isinstance(event, dict):
                continue
            payload = event.get("payload") if isinstance(event.get("payload"), dict) else event
            if payload.get("kind") != "state_sync":
                continue
            if str(payload.get("task_ref") or "").strip().upper() != task_ref.strip().upper():
                continue
            branch = str(payload.get("target_branch") or payload.get("branch") or "").strip()
            worktree = str(payload.get("target_worktree_path") or "").strip()
            if not branch or branch in release_branches or not worktree:
                continue
            raw_time = event.get("recorded_at_epoch") or payload.get("created_at_epoch")
            try:
                event_time = float(raw_time) if raw_time is not None else fallback_time
            except (TypeError, ValueError):
                event_time = fallback_time
            candidate = (
                event_time,
                file_order * 1_000_000 + line_number,
                {
                    "target_branch": branch,
                    "target_worktree_path": worktree,
                    "source": "state_sync",
                },
            )
            if best is None or candidate[:2] >= best[:2]:
                best = candidate
    return best[2] if best else None


def _registry_identity_for_task_branch(repo: Path, task_ref: str) -> dict[str, str] | None:
    """Find the linked worktree registered for this task's canonical feature branch."""
    expected_branch = resolver.format_branch_name(task_ref) or f"feature/{task_ref.lower()}"
    proc = _common.run_subprocess(
        ["git", "-C", str(repo), "worktree", "list", "--porcelain"],
        timeout=TASK_FINISH_GIT_TIMEOUT_S,
    )
    if proc is None or proc.returncode != 0:
        return None
    current_path = ""
    current_branch = ""
    for raw in (proc.stdout or "").splitlines() + [""]:
        if not raw:
            if current_branch == expected_branch and current_path:
                return {
                    "target_branch": current_branch,
                    "target_worktree_path": current_path,
                    "source": "worktree_registry",
                }
            current_path = ""
            current_branch = ""
        elif raw.startswith("worktree "):
            current_path = raw[len("worktree ") :].strip()
        elif raw.startswith("branch "):
            ref = raw[len("branch ") :].strip()
            current_branch = ref[len("refs/heads/") :] if ref.startswith("refs/heads/") else ref
    return None


def _recover_handoff_identity(repo: Path, task_ref: str) -> dict[str, str] | None:
    """Recover an invalid task identity from durable projection or git registry state."""
    identity = _state_sync_identity_from_spools(repo, task_ref)
    if identity is not None:
        return identity
    identity = _registry_identity_for_task_branch(repo, task_ref)
    if identity is None:
        return None
    if identity["target_branch"] in _release_target_branches(repo):
        return None
    return identity


def _read_archived_identity(conn: sqlite3.Connection, task_ref: str) -> dict[str, Any]:
    """Recover identity from the ``task_archives`` snapshot for ``task_ref``.

    ``archive_task_state`` snapshots the live row BEFORE clearing its
    worktree pointer, so ``snapshot_json["active"]`` retains the pre-clear
    ``target_branch`` / ``target_worktree_path``. Returns those, or ``{}``
    when no archive row exists or the ``task_archives`` table is absent
    (older DB) — the close sequence never raises.

    When an archive row exists but ``snapshot_json`` is unparseable, empty,
    or lacks an ``active`` object from which a worktree path can be read,
    the result is marked ``snapshot_corrupt=True`` so the receipt can emit
    a durable warning instead of looking like a clean ``skipped_unset``
    teardown of a sticky orphan. A well-formed ``active`` object with an
    intentionally empty worktree path is NOT corrupt (worktree already
    reaped on a prior run).

    The snapshot's ``active.target_branch`` is preferred over the
    ``archived_branch`` column: the latter records the archive write
    actor's branch, which is frequently ``main`` resolved from the primary
    worktree rather than the task's real feature branch.
    """
    try:
        arow = conn.execute(
            "SELECT archived_branch, snapshot_json FROM task_archives WHERE task_ref = ?",
            (task_ref,),
        ).fetchone()
    except sqlite3.Error as exc:
        _log_sqlite_error(exc, site="_read_archived_identity")
        return {}
    if arow is None:
        return {}
    archived_branch, snapshot_json = arow[0], arow[1]
    active: dict[str, Any] = {}
    snapshot = None
    snapshot_corrupt = False
    if not snapshot_json:
        # Row present but snapshot body missing — cannot recover worktree.
        snapshot_corrupt = True
    else:
        try:
            snapshot = json.loads(snapshot_json)
        except (ValueError, TypeError):
            snapshot = None
            snapshot_corrupt = True
        if isinstance(snapshot, dict) and isinstance(snapshot.get("active"), dict):
            active = snapshot["active"]
            # active present but no worktree path field at all → cannot
            # distinguish "never had a worktree" from "path lost in a
            # partial snapshot"; only flag when the key is absent AND
            # target_branch is also absent from active (pure junk active).
            if "target_worktree_path" not in active and "target_branch" not in active:
                snapshot_corrupt = True
        elif not snapshot_corrupt:
            # Parseable JSON but wrong shape (no active object) — lacks
            # the worktree path the archive is supposed to carry.
            snapshot_corrupt = True
    target_branch = active.get("target_branch") or archived_branch or ""
    target_worktree_path = active.get("target_worktree_path") or ""
    result: dict[str, Any] = {
        "target_branch": str(target_branch),
        "target_worktree_path": str(target_worktree_path),
        "status": str(active.get("status") or ""),
        "revision": active.get("revision") if type(active.get("revision")) is int else None,
        "task_ref": str(active.get("task_ref") or ""),
    }
    if snapshot_corrupt:
        result["snapshot_corrupt"] = True
    if isinstance(snapshot, dict) and "task_supersession" in snapshot:
        result["task_supersession"] = snapshot["task_supersession"]
        if active.get("task_ref") != task_ref or active.get("status") != "done":
            result["snapshot_corrupt"] = True
    return result


#: Terminal lane statuses that no longer need task-finish teardown (T11): the
#: terminal subset of ``workbay_handoff_mcp.enums.LaneStatus``. A literal because
#: handlers run on the consumer's interpreter; any other status, including one
#: the schema does not know, stays open. The repo test
#: packages/workbay-system/tests/test_lane_terminal_status_pins.py fails the
#: moment LaneStatus gains, loses or renames a status [ARCH-13].
_TERMINAL_LANE_STATUSES = frozenset({"merged", "closed", "closed_stale"})
#: SQL ``IN`` list for ``_TERMINAL_LANE_STATUSES``, built from it rather than re-typed.
_TERMINAL_LANE_STATUSES_SQL = "(" + ", ".join(f"'{status}'" for status in sorted(_TERMINAL_LANE_STATUSES)) + ")"


def _open_lanes_for_task(repo: Path, task_ref: str) -> list[str]:
    """Return open lane_ids for ``task_ref``, empty when state DB absent.

    Reads ``worktree_lanes`` directly from the local handoff DB rather
    than shelling out to the orchestrator — there is no
    ``mcp-workbay-orchestrator`` CLI surface for ``manage_worktree_lane``
    so this is the only way to detect lanes from a Make target. Any
    error path returns empty so the close sequence is not blocked by
    transient detection failures.
    """
    db_path = _common.handoff_db_path(repo)
    if not db_path.is_file():
        return []
    try:
        with closing(_common.connect_handoff_db_readonly(db_path, timeout=_busy_timeout_ms() / 1000.0)) as conn:
            cursor = conn.execute(
                "SELECT lane_id FROM worktree_lanes "
                f"WHERE task_ref = ? AND COALESCE(status, '') NOT IN {_TERMINAL_LANE_STATUSES_SQL}",
                (task_ref,),
            )
            return [str(row[0]) for row in cursor.fetchall() if row[0]]
    except sqlite3.Error as exc:
        _log_sqlite_error(exc, site="_open_lanes_for_task")
        return []


def _orchestrator_lane_close_available() -> bool:
    """True when the orchestrator package can close lanes in-process."""
    try:
        from workbay_orchestrator_mcp.lanes import manage_worktree_lane  # noqa: F401, PLC0415

        return True
    except Exception:
        try:
            from workbay_handoff_mcp.lanes_api import close_lane  # noqa: F401, PLC0415

            return True
        except Exception:
            return False


def _close_lane_via_surface(
    *,
    lane_id: str,
    task_ref: str,
    status: str,
    notes: str,
    warnings: list[str] | None = None,
) -> bool:
    """Close one lane via orchestrator or handoff surface. Never raises."""
    if status == "merged":
        return False
    try:
        from workbay_orchestrator_mcp.lanes import manage_worktree_lane  # noqa: PLC0415

        result = manage_worktree_lane(
            operation="close",
            lane_id=lane_id,
            task_ref=task_ref,
            status=status,
            notes=notes,
        )
        if isinstance(result, dict) and result.get("ok") is True:
            return True
        # Some adapters wrap the envelope under data/ok differently.
        if isinstance(result, dict) and (result.get("data") or {}).get("lane"):
            return True
    except Exception as exc:
        if warnings is not None:
            warnings.append(f"lane_close_surface_error: {type(exc).__name__}")
    try:
        from workbay_handoff_mcp.lanes_api import close_lane  # noqa: PLC0415

        result = close_lane(
            lane_id=lane_id,
            task_ref=task_ref,
            status=status,
            notes=notes,
        )
        if isinstance(result, dict) and result.get("ok") is True:
            return True
    except Exception as exc:
        if warnings is not None:
            warnings.append(f"lane_close_surface_error: {type(exc).__name__}")
    return False


def _close_lane_via_sql(
    repo: Path,
    *,
    lane_id: str,
    task_ref: str,
    status: str,
    notes: str,
) -> dict[str, Any]:
    """Close the exact nonterminal row using the chart, including on old schemas."""
    if status != "closed":
        return {"ok": False, "reason": "unsupported_close_status", "to": status}
    db_path = _common.handoff_db_path(repo)
    if not db_path.is_file():
        return {"ok": False, "reason": "database_missing"}
    try:
        from workbay_handoff_mcp.lane_status_edges import LANE_STATUS_EDGES
    except ImportError:
        return {"ok": False, "reason": "lane_status_edges_unavailable"}
    try:
        with closing(_connect(db_path)) as conn, conn:
            conn.execute("BEGIN IMMEDIATE")
            row = conn.execute(
                "SELECT status FROM worktree_lanes WHERE task_ref = ? AND lane_id = ?",
                (task_ref, lane_id),
            ).fetchone()
            if row is None:
                return {"ok": False, "reason": "lane_not_found"}
            source = row[0]
            if source in _TERMINAL_LANE_STATUSES:
                return {"ok": True, "reason": "already_terminal", "already_terminal": True, "status": source}
            if (source, status) not in LANE_STATUS_EDGES:
                return {"ok": False, "reason": "illegal_transition", "from": source, "to": status}
            columns = {column[1] for column in conn.execute("PRAGMA table_info(worktree_lanes)")}
            assignments = ["status = ?"]
            params = [status]
            if "notes" in columns:
                assignments.append("notes = ?")
                params.append(f"task-finish SQL fallback (no landing proof): {notes or ''}".strip())
            if "updated_at" in columns:
                assignments.append("updated_at = datetime('now')")
            cursor = conn.execute(
                f"UPDATE worktree_lanes SET {', '.join(assignments)} "
                "WHERE task_ref = ? AND lane_id = ? AND status IS ?",
                (*params, task_ref, lane_id, source),
            )
            if cursor.rowcount == 1:
                return {"ok": True, "status": status}
            conn.rollback()
            return {"ok": False, "reason": "lane_status_conflict"}
    except sqlite3.Error as exc:
        _log_sqlite_error(exc, site="_close_lane_via_sql")
        return {"ok": False, "reason": "sqlite_error"}


def _review_lane_ids(repo: Path, task_ref: str) -> set[str]:
    """Return open review lanes the task-finish merge binder must leave alone."""
    db_path = _common.handoff_db_path(repo)
    if not db_path.is_file():
        return set()
    try:
        with closing(_common.connect_handoff_db_readonly(db_path, timeout=_busy_timeout_ms() / 1000.0)) as conn:
            try:
                rows = conn.execute(
                    "SELECT lane_id, branch, lane_kind FROM worktree_lanes "
                    f"WHERE task_ref = ? AND COALESCE(status, '') NOT IN {_TERMINAL_LANE_STATUSES_SQL}",
                    (task_ref,),
                ).fetchall()
            except sqlite3.OperationalError:
                # Legacy schemas infer review lanes from their branch names.
                rows = conn.execute(
                    "SELECT lane_id, branch FROM worktree_lanes "
                    f"WHERE task_ref = ? AND COALESCE(status, '') NOT IN {_TERMINAL_LANE_STATUSES_SQL}",
                    (task_ref,),
                ).fetchall()
    except sqlite3.Error as exc:
        _log_sqlite_error(exc, site="_review_lane_ids")
        return set()
    review_ids: set[str] = set()
    review_branch = re.compile(r"^feature/rev\d+(?:-|$)", re.IGNORECASE)
    for row in rows:
        lane_id = str(row[0] or "").strip()
        branch = str(row[1] or "").strip()
        lane_kind = str(row[2] or "").strip().lower() if len(row) > 2 else ""
        if lane_id and (lane_kind == "review" or review_branch.match(branch)):
            review_ids.add(lane_id)
    return review_ids


def _reap_open_lanes_for_task(
    repo: Path,
    task_ref: str,
    *,
    target_branch: str = "",
    primary: Path | None = None,
    report: dict[str, Any] | None = None,
    warnings: list[str] | None = None,
) -> tuple[list[dict[str, Any]], list[str]]:
    """Close only lanes whose own branch or receipt proves they landed.

    ``close_lanes_merged_into_integration`` records the containing tip as the
    landing SHA. Unproven lanes stay open for the post-archive stale reaper.
    Review lanes are excluded from the binder and can therefore never be
    labelled ``merged`` by task-finish.

    Returns ``(closed, still_open)``; *report* receives the binder's closed,
    skipped, and failed lists for the task-finish receipt.
    """
    del target_branch  # lane proof is independent of the task branch identity
    open_lanes = _open_lanes_for_task(repo, task_ref)
    if report is not None:
        report.clear()
        report.update({"closed": [], "skipped": [], "failed": []})
    if not open_lanes:
        return [], []

    root = primary or (resolver.canonical_workspace_root(repo) or repo)
    review_ids = _review_lane_ids(repo, task_ref)
    try:
        from workbay_orchestrator_mcp.orchestration import offload_pass  # noqa: PLC0415

        close_lane = offload_pass.close_offload_lane_merged

        def _close_without_review_lane(*, lane_id: str, **kwargs: Any) -> dict[str, Any]:
            if lane_id in review_ids:
                return {
                    "ok": False,
                    "lane_id": lane_id,
                    "error": "review_lane_excluded_from_task_finish_merge_close",
                }
            return close_lane(lane_id=lane_id, **kwargs)

        offload_pass.close_offload_lane_merged = _close_without_review_lane
        try:
            result = offload_pass.close_lanes_merged_into_integration(
                orchestrator_root=root,
                task_ref=task_ref,
            )
        finally:
            offload_pass.close_offload_lane_merged = close_lane
    except Exception as exc:  # noqa: BLE001 — leave lanes open and report the failure
        if warnings is not None:
            warnings.append(f"lane_close_surface_error: {type(exc).__name__}")
        result = {"closed": [], "skipped": [], "failed": [{"error": type(exc).__name__}]}

    closed = [item for item in result.get("closed", []) if isinstance(item, dict)] if isinstance(result, dict) else []
    skipped = [item for item in result.get("skipped", []) if isinstance(item, dict)] if isinstance(result, dict) else []
    failed = [item for item in result.get("failed", []) if isinstance(item, dict)] if isinstance(result, dict) else []
    for item in failed[:]:
        lane_id = str(item.get("lane_id") or "")
        if lane_id in review_ids:
            skipped.append({"lane_id": lane_id, "reason": "review_lane_excluded"})
            failed.remove(item)
    if report is not None:
        report.update({"closed": closed, "skipped": skipped, "failed": failed})
    still_open = _open_lanes_for_task(repo, task_ref)
    return closed, still_open


# The exact live row task-finish selected and qualified. The two terminal write
# seams below keep their (repo, task_ref) shape and fence on this selection via
# the core `complete-task` port; it is set by `run()` for every invocation and
# a successful Done carries only its returned revision/status forward, never a
# re-read identity. Absent/mismatched selection fails closed.
_PLANNING_CUSTODY: contextvars.ContextVar[dict[str, Any] | None] = contextvars.ContextVar(
    "planning_custody", default=None
)
# Accepted-planning proof holds meaning "no accepted-planning completion basis".
# Race codes (planning_source_changed / planning_integration_changed) and
# custody failures (planning_thin_custody_required) are deliberately absent.
_PLANNING_BASIS_ABSENT_CODES = frozenset(
    {
        "planning_unmerged_source_commit",
        "planning_integration_unreadable",
        "planning_file_drift",
        "planning_receipt_missing",
        "planning_receipt_invalid",
        "planning_applied_commit_unmerged",
        "planning_evidence_unreadable",
    }
)


_COMPLETION_SELECTION: contextvars.ContextVar[dict[str, Any] | None] = contextvars.ContextVar(
    "task_finish_completion_selection", default=None
)


def _completion_selection(task_ref: str, identity: dict[str, Any], integration_ref: str) -> dict[str, Any] | None:
    revision = identity.get("revision")
    if identity.get("source") != "live" or not isinstance(revision, int):
        return None
    return {
        "task_ref": task_ref,
        "revision": revision,
        "status": str(identity.get("status") or ""),
        "target_branch": str(identity.get("target_branch") or ""),
        "target_worktree_path": str(identity.get("target_worktree_path") or ""),
        "integration_ref": integration_ref,
    }


def _complete_task(
    repo: Path, task_ref: str, operation: str, *, expected_status: str | None = None
) -> tuple[bool, str | None, dict[str, Any]]:
    selection = _COMPLETION_SELECTION.get()
    if selection is None or selection.get("task_ref") != task_ref:
        return False, "completion_selection_unavailable: no exact live-row revision was selected", {}
    status = expected_status if expected_status is not None else selection["status"]
    # Archive is not a row-attribution write (its snapshot captures the Done
    # write's attribution), so only Done threads the provenance argv.
    context_argv = _common.worktree_write_context_argv(repo, task_ref=task_ref) if operation == "done" else []
    argv = _common.handoff_command_argv(
        repo,
        "complete-task",
        "--operation",
        operation,
        "--task-ref",
        task_ref,
        "--expected-revision",
        str(selection["revision"]),
        "--expected-status",
        status,
        "--expected-target-branch",
        selection["target_branch"],
        "--expected-target-worktree-path",
        selection["target_worktree_path"],
        "--integration-ref",
        selection["integration_ref"],
        *context_argv,
        *(["--keep-live"] if operation == "archive" else []),
    )
    return _completion_response(_common.run_handoff_subprocess(repo, argv))


def _completion_response(proc: subprocess.CompletedProcess[str]) -> tuple[bool, str | None, dict[str, Any]]:
    try:
        envelope = json.loads(proc.stdout or "")
    except ValueError:
        envelope = None
    data = envelope.get("data") if isinstance(envelope, dict) else None
    data = data if isinstance(data, dict) else {}
    if proc.returncode == 0 and isinstance(envelope, dict) and envelope.get("ok") is True:
        return True, None, data
    if data.get("outcome"):
        detail = f"{data.get('outcome')}:{data.get('error_code') or ''}: {data.get('error') or ''}"
    else:
        detail = proc.stderr or proc.stdout or ""
    return False, detail.strip()[:300], data


def _set_status_done(repo: Path, task_ref: str) -> tuple[bool, str | None]:
    ok, err, data = _complete_task(repo, task_ref, "done")
    if not ok:
        return False, err
    selection = _COMPLETION_SELECTION.get() or {}
    revision = data.get("revision")
    if (
        not isinstance(revision, int)
        or data.get("previous_revision") != selection.get("revision")
        or data.get("status") != "done"
    ):
        # Done committed but its generation is unproven: archive must not run.
        _COMPLETION_SELECTION.set(None)
        return False, f"completion_response_unverified: {json.dumps(data, default=str)[:200]}"
    # Carry the Done generation only; target identity stays the selected one.
    _COMPLETION_SELECTION.set({**selection, "revision": revision, "status": "done"})
    return True, None


def _archive(repo: Path, task_ref: str) -> tuple[bool, str | None]:
    ok, err, _data = _complete_task(repo, task_ref, "archive", expected_status="done")
    return ok, err


def _task_finish_auto_reap_enabled() -> bool:
    flag = os.environ.get("WORKBAY_HANDOFF_TASK_FINISH_AUTO_REAP")
    if flag is None:
        return True
    return flag.strip().lower() not in {"0", "false", "off", "no"}


def _auto_reap_stale_rows(repo: Path, task_ref: str) -> tuple[list[str], str | None]:
    """Bounded post-finish sweep: reap closeable live rows and done non-scratch rows.

    Scoped to ``task_ref`` so finishing one task cannot archive sibling live rows.
    """
    if not _task_finish_auto_reap_enabled():
        return [], None
    reaped: list[str] = []
    for operation in ("reap", "reap_done"):
        argv = _common.handoff_command_argv(
            repo,
            "archive",
            "--operation",
            operation,
            "--apply",
            "--task-ref",
            task_ref,
        )
        proc = _common.run_handoff_subprocess(repo, argv)
        if proc.returncode != 0:
            return reaped, (proc.stderr or proc.stdout or "").strip()[:300]
        raw = (proc.stdout or "").strip()
        if not raw:
            continue
        try:
            payload = json.loads(raw)
        except json.JSONDecodeError:
            return reaped, f"auto_reap_{operation}_malformed_json"
        data = payload.get("data", payload) if isinstance(payload, dict) else {}
        if isinstance(data, dict):
            for ref in data.get("reaped") or []:
                ref_str = str(ref)
                if ref_str not in reaped:
                    reaped.append(ref_str)
    for ref in reaped:
        sys.stderr.write(f"task-finish: auto-reap archived {ref}\n")
    return reaped, None


#: Verified macOS cwd-under-path probe (implementation note spike). ``+D <worktree>`` appended.
_LSOF_CWD_PROBE = ("lsof", "-a", "-d", "cwd", "+D")

#: Porcelain paths matching these prefixes are close-sequence regenerable artifacts.
_REGENERABLE_PATH_PREFIXES = (
    ".venv/",
    "__pycache__/",
    ".pytest_cache/",
    ".mypy_cache/",
    ".ruff_cache/",
    ".task-state/checklist_sync.json",
)


def _path_is_regenerable(rel_path: str) -> bool:
    normalized = rel_path.replace("\\", "/")
    if any(
        normalized == prefix.rstrip("/") or normalized.startswith(prefix) or f"/{prefix}" in f"/{normalized}/"
        for prefix in _REGENERABLE_PATH_PREFIXES
    ):
        return True
    return False


_PLAN_DIFF_TIMEOUT_S = 10.0
_PLAN_DIFF_HUNK_RE = re.compile(r"^@@ -(\d+)(?:,(\d+))? \+(\d+)(?:,(\d+))? @@(?: .*)?$")
_PLAN_CHECKLIST_LINE_RE = re.compile(
    r"^(?P<prefix>[ \t]*(?:[-*+]|[0-9]+\.)(?:[ \t]*))"
    r"\[(?P<state> |x|X)\](?P<gap>[ \t]+)(?P<body>.*)$"
)


def _is_plan_document(rel_path: str) -> bool:
    normalized = rel_path.replace("\\", "/")
    return normalized.endswith("-task-plan.md") or (normalized.startswith("docs/plans/") and normalized.endswith(".md"))


def _is_checklist_tick_pair(removed: str, added: str) -> bool:
    before = _PLAN_CHECKLIST_LINE_RE.match(removed)
    after = _PLAN_CHECKLIST_LINE_RE.match(added)
    return bool(
        before
        and after
        and before.group("state") == " "
        and after.group("state") in ("x", "X")
        and before.group("prefix") == after.group("prefix")
        and before.group("gap") == after.group("gap")
        and before.group("body") == after.group("body")
    )


def _diff_is_checklist_ticks(diff: str) -> bool:
    """Accept only one or more paired Markdown checklist tick line changes."""
    lines = diff.split("\n")
    if lines and lines[-1] == "":
        lines.pop()
    hunk_removed: list[tuple[str, bool]] = []
    hunk_added: list[tuple[str, bool]] = []
    hunk_counts: tuple[int, int] | None = None
    hunk_count = 0

    def finish_hunk() -> bool:
        nonlocal hunk_count, hunk_counts
        if hunk_counts is None:
            return True
        removed_count, added_count = hunk_counts
        if (
            not removed_count
            or removed_count != added_count
            or len(hunk_removed) != removed_count
            or len(hunk_added) != added_count
        ):
            return False
        if any(
            old_has_newline != new_has_newline or not _is_checklist_tick_pair(old, new)
            for (old, old_has_newline), (new, new_has_newline) in zip(hunk_removed, hunk_added)
        ):
            return False
        hunk_count += removed_count
        hunk_counts = None
        hunk_removed.clear()
        hunk_added.clear()
        return True

    in_hunk = False
    last_change: tuple[str, int] | None = None
    for line in lines:
        hunk_match = _PLAN_DIFF_HUNK_RE.match(line)
        if hunk_match:
            if not finish_hunk():
                return False
            old_count = int(hunk_match.group(2) or "1")
            new_count = int(hunk_match.group(4) or "1")
            hunk_counts = (old_count, new_count)
            in_hunk = True
            last_change = None
            continue
        if in_hunk:
            if line.startswith("-"):
                hunk_removed.append((line[1:], True))
                last_change = ("removed", len(hunk_removed) - 1)
            elif line.startswith("+"):
                hunk_added.append((line[1:], True))
                last_change = ("added", len(hunk_added) - 1)
            elif line == r"\ No newline at end of file" and last_change is not None:
                side, index = last_change
                changed_lines = hunk_removed if side == "removed" else hunk_added
                changed_lines[index] = (changed_lines[index][0], False)
                last_change = None
            else:
                return False
            continue
        if line.startswith(("diff --git ", "index ", "--- ", "+++ ")):
            continue
        if line.startswith(("Binary files ", "GIT binary patch")):
            return False
        return False

    return finish_hunk() and hunk_count > 0


def _plan_diff_is_checklist_ticks(worktree: Path, rel_path: str) -> bool:
    """Read the exact HEAD-to-worktree patch; any git/parse error fails closed."""
    try:
        proc = subprocess.run(
            [
                "git",
                "-C",
                str(worktree),
                "diff",
                "--no-color",
                "--no-ext-diff",
                "-U0",
                "HEAD",
                "--",
                rel_path,
            ],
            capture_output=True,
            timeout=_PLAN_DIFF_TIMEOUT_S,
            check=False,
        )
    except (OSError, subprocess.SubprocessError):
        return False
    if proc.returncode != 0 or not isinstance(proc.stdout, bytes):
        return False
    try:
        diff = proc.stdout.decode("utf-8")
    except UnicodeDecodeError:
        return False
    return _diff_is_checklist_ticks(diff)


def _parse_lsof_pids(stdout: str) -> list[int]:
    pids: list[int] = []
    for line in stdout.splitlines():
        if not line or line.startswith("COMMAND"):
            continue
        parts = line.split()
        if len(parts) >= 2 and parts[1].isdigit():
            pids.append(int(parts[1]))
    return pids


def _run_lsof_cwd_probe(worktree: Path) -> subprocess.CompletedProcess[str]:
    try:
        probe_root = str(worktree.resolve())
    except OSError:
        probe_root = str(worktree)
    return _common.run_subprocess([*_LSOF_CWD_PROBE, probe_root], timeout=TASK_FINISH_GIT_TIMEOUT_S)


def _has_live_process_in(
    worktree: Path,
    *,
    exclude_pid: int,
    lsof_runner: Callable[[Path], subprocess.CompletedProcess[str]] | None = None,
) -> tuple[bool, str | None]:
    """True when a process other than ``exclude_pid`` has cwd under ``worktree``.

    ``lsof`` missing or erroring fails closed (active) — never raises.
    """
    runner = lsof_runner or _run_lsof_cwd_probe
    proc = runner(worktree)
    if proc.returncode == 127:
        return True, "lsof_missing"
    if proc.returncode > 1:
        return True, "lsof_error"
    for pid in _parse_lsof_pids(proc.stdout or ""):
        if pid != exclude_pid:
            return True, f"live_process:{pid}"
    if proc.returncode == 1:
        stderr = (proc.stderr or "").strip().lower()
        # lsof on Linux hosts running containers emits benign mount-table
        # warnings for filesystems unrelated to the probed worktree —
        # "WARNING: can't stat() overlay file system /var/lib/docker/..."
        # (note the EMPTY parens) plus "Output information may be
        # incomplete." — on every invocation. Those must not fail the probe
        # closed or no worktree is ever removable on such hosts. A genuine
        # probe failure names the path inside the parens: "can't stat(<path>)".
        suspicious = [
            line
            for line in stderr.splitlines()
            if ("can't stat" in line or "permission denied" in line) and "can't stat() " not in line
        ]
        if suspicious:
            return True, "lsof_probe_failed"
    return False, None


def _is_hollow_worktree(worktree: Path) -> bool:
    """Confirm every indexed path is gone and only regenerable artifacts remain."""

    def raise_walk_error(error: OSError) -> None:
        raise error

    try:
        proc = subprocess.run(
            ["git", "-C", str(worktree), "ls-files", "-z"],
            capture_output=True,
            timeout=_PLAN_DIFF_TIMEOUT_S,
            check=False,
        )
        if proc.returncode != 0 or not proc.stdout.endswith(b"\0"):
            return False
        tracked = proc.stdout.decode().split("\0")[:-1]
        if not tracked:
            return False
        for name in tracked:
            path = Path(name)
            if not path.parts or path.is_absolute() or ".." in path.parts or path.as_posix() != name:
                return False
            candidate = worktree / path
            if candidate.exists() or candidate.is_symlink():
                return False

        # Include ignored files and directory symlinks that Git status can omit.
        for root, dirs, files in os.walk(worktree, onerror=raise_walk_error, followlinks=False):
            directory = Path(root)
            if directory == worktree:
                dirs[:] = [name for name in dirs if name != ".git"]
                files[:] = [name for name in files if name != ".git"]
            # All files (including symlinks) need checking, plus links listed as dirs.
            files.extend(name for name in dirs if os.path.islink(directory / name))
            for name in files:
                if not _path_is_regenerable((directory / name).relative_to(worktree).as_posix()):
                    return False
    except (OSError, subprocess.SubprocessError, UnicodeDecodeError):
        return False
    return True


def _worktree_dirty_nonregenerable(worktree: Path, *, allow_hollow_merged: bool = False) -> tuple[bool, str | None]:
    """True when ``git status --porcelain`` shows non-regenerable dirty paths."""
    proc = _common.run_subprocess(
        ["git", "-C", str(worktree), "status", "--porcelain", "--untracked-files=all"],
        timeout=_PLAN_DIFF_TIMEOUT_S,
    )
    if proc.returncode != 0:
        return True, "git_status_failed"
    deleted_paths: list[str] = []
    for line in (proc.stdout or "").splitlines():
        if len(line) < 4 or line[2] != " ":
            path_part = line[3:].strip() if len(line) > 3 else line.strip()
            return True, f"dirty:{path_part or '<unknown>'}"
        status_code = line[:2]
        path_part = line[3:]
        if " -> " in path_part:
            path_part = path_part.split(" -> ", 1)[1].strip()
        if _path_is_regenerable(path_part):
            continue
        if allow_hollow_merged and status_code == " D":
            deleted_paths.append(path_part)
            continue
        if (
            _is_plan_document(path_part)
            and status_code in (" M", "M ", "MM")
            and _plan_diff_is_checklist_ticks(worktree, path_part)
        ):
            continue
        return True, f"dirty:{path_part}"
    if deleted_paths and not _is_hollow_worktree(worktree):
        return True, f"dirty:{deleted_paths[0]}"
    return False, None


def _heartbeat_live_in_worktree(
    primary: Path,
    worktree: Path,
    exclude_session_id: str,
) -> tuple[bool, str | None]:
    """PRIMARY liveness signal: durable session heartbeat under ``worktree``."""
    if session_heartbeat.worktree_has_live_session(
        primary,
        str(worktree),
        exclude_session_id=exclude_session_id,
    ):
        return True, "live_session_heartbeat"
    return False, None


def _worktree_is_active(
    worktree: Path | str,
    *,
    primary: Path | None = None,
    self_pid: int | None = None,
    exclude_session_id: str = "",
    live_process_probe: Callable[[Path], tuple[bool, str | None]] | None = None,
    dirty_probe: Callable[[Path], tuple[bool, str | None]] | None = None,
    allow_hollow_merged: bool = False,
    heartbeat_probe: Callable[[Path, Path, str], tuple[bool, str | None]] | None = None,
) -> tuple[bool, str | None]:
    """Return ``(active, reason)`` from OS/filesystem signals only."""
    target = Path(worktree)
    pid = self_pid if self_pid is not None else os.getpid()
    if primary is not None:
        hb = heartbeat_probe or _heartbeat_live_in_worktree
        hb_active, hb_reason = hb(primary, target, exclude_session_id)
        if hb_active:
            return True, hb_reason
    live = live_process_probe or (lambda wt: _has_live_process_in(wt, exclude_pid=pid))
    live_active, live_reason = live(target)
    if live_active:
        return True, live_reason
    if dirty_probe is None:
        return _worktree_dirty_nonregenerable(target, allow_hollow_merged=allow_hollow_merged)
    dirty_active, dirty_reason = dirty_probe(target)
    return (True, dirty_reason) if dirty_active else (False, None)


def _branch_is_merged(primary: Path, branch: str) -> bool:
    """True when ``branch``'s work is preserved on the primary worktree HEAD.

    Two checks, cheapest first (S6-A-01):

    1. ``git merge-base --is-ancestor <branch> HEAD`` — exits 0 iff every
       commit on ``branch`` is reachable from HEAD (regular/ff merges).
    2. Content equivalence via ``git cherry HEAD <branch>`` — a squash or
       rebase merge rewrites SHAs, so the ancestor check is false even
       though the work landed; ``git cherry`` marks each branch commit
       ``-`` when a patch-equivalent change already exists on HEAD. All
       ``-`` (or no commits beyond HEAD) → merged.

    Known limitation: a squash merge that collapses SEVERAL commits into
    one is not patch-equivalent per-commit, so it can still classify as
    NOT merged. That stays on the safe side (never force-discard, lanes
    close as ``closed``); callers should not treat ``closed`` as proof the
    branch was abandoned. An empty branch name or any git error is treated
    as NOT merged (the safe default: do not force).
    """
    if not branch:
        return False
    proc = _common.run_subprocess(
        ["git", "-C", str(primary), "merge-base", "--is-ancestor", branch, "HEAD"],
        timeout=TASK_FINISH_GIT_TIMEOUT_S,
    )
    if proc.returncode == 0:
        return True
    cherry = _common.run_subprocess(
        ["git", "-C", str(primary), "cherry", "HEAD", branch],
        timeout=TASK_FINISH_GIT_TIMEOUT_S,
    )
    if cherry.returncode != 0:
        return False
    lines = [ln for ln in (cherry.stdout or "").splitlines() if ln.strip()]
    if not lines:
        # No commits beyond HEAD — content already present.
        return True
    return all(ln.startswith("-") for ln in lines)


#: Bound the best-effort prune so a slow/contended cache volume cannot hang
#: task-finish after the worktree is already removed and the task archived.
#: A timeout surfaces as rc 124 via ``_common.run_subprocess`` → skip-warning.
_CACHE_PRUNE_TIMEOUT_S = 120.0


def _maybe_prune_uv_cache(events: list[str], warnings: list[str]) -> None:
    """Best-effort ``uv cache prune`` after a worktree (and its venv) is removed."""
    proc = _common.run_subprocess(
        [uv_provisioning.uv_bin(), "cache", "prune"],
        timeout=_CACHE_PRUNE_TIMEOUT_S,
    )
    if proc.returncode == 0:
        events.append("cache_pruned")
        return
    err = (proc.stderr or proc.stdout or f"exit {proc.returncode}").strip()[:300]
    warnings.append(f"cache_prune_skipped: {err}")


# Return codes from ``_ensure_handoff_runtime`` [F1 / G4 / G6].
_HANDOFF_RUNTIME_CONFIGURED = "configured"
_HANDOFF_RUNTIME_ABSENT = "absent"  # package missing → hermetic degrade
_HANDOFF_RUNTIME_NO_DB = "no_db"  # no handoff.db → intentional degrade
_HANDOFF_RUNTIME_FAILED = "failed"  # package present, configure failed → refuse


def _ensure_handoff_runtime(workspace: Path) -> str:
    """Configure the handoff runtime for in-process lane-row reads [F1].

    Fresh lifecycle CLI processes never inherit an MCP-server
    ``configure_runtime`` call. Without this, shared-path readers raise
    ``RuntimeNotConfiguredError`` and the guard degrades to no-block — a
    production no-op. Mirrors ``slice_commit``'s pattern
    (``RuntimeConfig.for_workspace`` / ``for_repo`` + ``configure_runtime``).

    Returns one of:
      * ``configured`` — runtime ready for lane-row reads against THIS
        workspace's existing handoff.db (bound db_path matches expected) [H1 / SECD-03]
      * ``absent`` — handoff package not importable (hermetic degrade)
      * ``no_db`` — ``handoff.db`` missing at the path-derived location;
        intentional degrade (no local lanes to protect). Never *creates*
        handoff.db when absent from this teardown path [G6]. An already-
        present 0-byte/stale file is a real DB path: first reader open may
        migrate it (creation-from-absent is what we refuse, not migrate of
        an existing file).
      * ``failed`` — package present but configuration failed; callers MUST
        refuse teardown as ``cross_task_path_lookup_failed`` [G4 / SECD-05]
    """
    try:
        from workbay_handoff_mcp import (  # noqa: PLC0415
            RuntimeConfig,
            configure_runtime,
            get_runtime_config,
        )
    except ImportError:
        return _HANDOFF_RUNTIME_ABSENT
    not_configured_cls: type[BaseException] | None
    try:
        from workbay_handoff_mcp.runtime import (  # noqa: PLC0415
            RuntimeNotConfiguredError as _NotConfigured,
        )

        not_configured_cls = _NotConfigured
    except ImportError:
        not_configured_cls = None

    # Resolve expected DB path without opening (opening of an *absent* path
    # would mkdir+create; see no_db arm) [G6].
    try:
        db_path = _common.handoff_db_path(workspace)
        runtime = RuntimeConfig.for_repo(workspace, state_dir=db_path.parent)
    except Exception:  # noqa: BLE001 — package present; config construction failed
        return _HANDOFF_RUNTIME_FAILED

    def _db_paths_match(bound_raw: object, expected: Path) -> bool:
        """True when a bound runtime's db_path is the same file as expected."""
        try:
            bound = Path(str(bound_raw))
        except (TypeError, ValueError):
            return False
        try:
            return bound.resolve() == expected.resolve()
        except (OSError, RuntimeError):
            # Resolve failed (missing parents, permissions): compare expanded
            # string form so a present-file path still matches when resolve
            # cannot complete on one side only.
            return str(bound.expanduser()) == str(expected.expanduser())

    if not _db_paths_match(getattr(runtime, "db_path", None), db_path):
        return _HANDOFF_RUNTIME_FAILED

    # Absence is checked before probing a matching runtime binding: an old
    # ContextVar must not make a missing local DB look configured, and no
    # configure/open call may create that DB from this teardown path [G6].
    if not db_path.is_file():
        return _HANDOFF_RUNTIME_NO_DB

    # A wrong-repo bind must reconfigure (or fail), not short-circuit as
    # "configured" while readers still hit the foreign DB. A local DB is
    # required before rebinding so this path never creates one from absence.
    need_configure = True
    try:
        bound = get_runtime_config()
        if _db_paths_match(getattr(bound, "db_path", None), db_path):
            # Already bound to THIS workspace's expected DB.
            need_configure = False
        else:
            # Wrong-DB bind: re-configure below if local DB exists.
            # configure_runtime only swaps a ContextVar — rebinding is safe
            # for this in-process CLI call (no shared global pool to tear
            # down). Refuse-as-failed would be the alternative if rebinding
            # ever becomes unsafe; today rebind is preferred so teardown
            # still mediates THIS workspace's foreign owners [H1 / SECD-03].
            need_configure = True
    except Exception as exc:  # noqa: BLE001 — probe only
        if not_configured_cls is not None and isinstance(exc, not_configured_cls):
            need_configure = True  # typed unconfigured: fall through
        elif isinstance(exc, RuntimeError) and not_configured_cls is None:
            # Older handoff builds raise plain RuntimeError for unconfigured.
            # Gate on typed sentinel ABSENT: on current builds a real
            # RuntimeError must map to failed, not masquerade as unconfigured
            # [REVA3-r0810-runtimeerror-arm-ungated / SECD-05].
            need_configure = True
        else:
            return _HANDOFF_RUNTIME_FAILED

    if not need_configure:
        return _HANDOFF_RUNTIME_CONFIGURED

    try:
        configure_runtime(runtime)
        if _db_paths_match(getattr(get_runtime_config(), "db_path", None), db_path):
            return _HANDOFF_RUNTIME_CONFIGURED
    except Exception:  # noqa: BLE001 — package present; configure failed [G4]
        return _HANDOFF_RUNTIME_FAILED
    return _HANDOFF_RUNTIME_FAILED


def _list_nonterminal_lanes_with_worktree_path() -> dict[str, Any]:
    """All non-terminal path-owner rows for shared-path identity [G1 / SECD-03].

    Full scan + both-sides normalize in the guard; exact-SQL path spelling
    cannot recover a stored symlink alias from a differently-resolved query.
    """
    from workbay_handoff_mcp.lanes_recording import (  # noqa: PLC0415
        list_nonterminal_lanes_with_worktree_path,
    )

    return list_nonterminal_lanes_with_worktree_path()


def _normalize_shared_path(raw: str) -> str:
    """Normalize a worktree path for shared-path identity comparison.

    Applies strip, ``expanduser``, ``resolve``, and trailing-slash collapse so
    alternate spellings of the same directory compare equal (relative vs
    absolute, symlink aliases such as ``/tmp`` vs ``/private/tmp``, trailing
    slash). Falls back to expanduser + trailing-slash strip when resolve fails.

    Limitation [F7]: does not casefold. On case-insensitive volumes (APFS
    default, Windows) two spellings that differ only by letter case may be
    the same directory on disk but compare unequal here. Callers that store
    mixed-case spellings of one path can still miss identity; a future
    casefold step would need an explicit volume-policy decision.
    """
    text = (raw or "").strip()
    if not text:
        return ""
    try:
        return str(Path(text).expanduser().resolve())
    except (OSError, RuntimeError, ValueError):
        collapsed = text.rstrip("/\\")
        try:
            return str(Path(collapsed).expanduser()) if collapsed else text
        except (OSError, RuntimeError, ValueError):
            return collapsed or text


# Terminal statuses for the shared-path predicate (predicate a / lane brief):
# the same object as ``_TERMINAL_LANE_STATUSES``. It includes closed_stale
# (reaper / orphan-backstop terminal) so a dead foreign row cannot permanently
# wedge teardown of a shared path. Any other status, including an unknown,
# empty or missing one, is not evidence the owner is dead, so it blocks
# teardown (fail closed) [SECD-05]. If the schema ever admits a new status,
# test_lane_terminal_status_pins.py fails first and forces a decision here
# [ARCH-13].
_SHARED_PATH_TERMINAL_STATUSES = _TERMINAL_LANE_STATUSES


def _shared_path_active_block_reason(
    target_worktree_path: str,
    target_branch: str,
    *,
    task_ref: str = "",
    exclude_lane_id: str = "",
    handoff_runtime_status: str = _HANDOFF_RUNTIME_CONFIGURED,
) -> str | None:
    """Return a ``skipped_active`` reason when another non-terminal lane holds the path.

    Distinct error dispositions (must not be conflated):

    * ``handoff_runtime_status == failed`` (package present, configure failed)
      → refuse as ``cross_task_path_lookup_failed`` [G4 / SECD-05].
    * ``handoff_runtime_status`` in ``{absent, no_db}`` → degrade (no block):
      package missing is hermetic; missing handoff.db means no lanes to
      protect and must not *create* the DB from absence on teardown [G6].
    * Reader import/query/envelope failure → ``cross_task_path_lookup_failed``;
      malformed lanes/owners → ``cross_task_path_lookup_malformed`` [G7 / SECD-05].
      Expected absence is handled before lookup via ``handoff_runtime_status``;
      once a configured ledger lookup starts, no exception proves an empty
      owner set.

    Predicate (a): refuse when any lane at the path has non-terminal status
    (not in ``closed``/``merged``/``closed_stale``; an unknown or missing
    status counts as non-terminal) and does not have a proven same-task
    exemption. Own-row and same-branch exemptions
    apply only when the owner has the nonempty finishing ``task_ref``; lane IDs
    and branches can both be shared across tasks. Path identity uses a full
    non-terminal path-owner scan and both-sides ``_normalize_shared_path``
    comparison so stored symlink aliases still mediate against resolved
    queries [G1 / SECD-03].
    """
    if handoff_runtime_status in (
        _HANDOFF_RUNTIME_ABSENT,
        _HANDOFF_RUNTIME_NO_DB,
    ):
        return None
    if handoff_runtime_status != _HANDOFF_RUNTIME_CONFIGURED:
        return "cross_task_path_lookup_failed"
    raw = (target_worktree_path or "").strip()
    if not raw:
        # Empty / whitespace-only path: no shared-path evidence to consult.
        # Documented disposition is no-block (caller may still skip_unset /
        # skip_missing). Do not invoke the reader with an empty path.
        return None
    path = _normalize_shared_path(raw) or raw
    try:
        # G1: reader-side identity — full non-terminal path-owner scan.
        # Exact-SQL spelling unions cannot recover a differently-stored
        # symlink alias from a resolved query (live probe: stored alias +
        # resolved query → miss → teardown would proceed).
        cross_env = _list_nonterminal_lanes_with_worktree_path()
    except Exception:  # noqa: BLE001 — a configured lookup must fail closed [SECD-05]
        # Runtime absence and a missing DB were handled above. An ImportError,
        # typed not-configured error, or any other failure after entering the
        # configured lookup is skew, not evidence that no lane owns the path.
        return "cross_task_path_lookup_failed"
    # G7: only ok is True proceeds; missing/falsy ok → refuse (fail-closed).
    if not isinstance(cross_env, dict) or cross_env.get("ok") is not True:
        return "cross_task_path_lookup_failed"
    cross_data = cross_env.get("data") if isinstance(cross_env, dict) else None
    cross_lanes = cross_data.get("lanes") if isinstance(cross_data, dict) else None
    if not isinstance(cross_lanes, list):
        return "cross_task_path_lookup_malformed"
    finishing_task_ref = task_ref.strip() if isinstance(task_ref, str) else ""
    blockers: list[str] = []
    for owner in cross_lanes:
        if not isinstance(owner, dict):
            return "cross_task_path_lookup_malformed"
        # Both-sides path identity: spelling variants of the same directory
        # (trailing slash, symlink alias, relative vs absolute) still match.
        owner_raw = owner.get("worktree_path")
        if not isinstance(owner_raw, str) or not owner_raw.strip():
            continue
        if _normalize_shared_path(owner_raw) != path:
            continue
        status = owner.get("status")
        if status in _SHARED_PATH_TERMINAL_STATUSES:
            continue
        owner_id = owner.get("lane_id")
        owner_task = owner.get("task_ref")
        same_task_scope = bool(finishing_task_ref) and owner_task == finishing_task_ref
        # Lane IDs are unique only within a task, so an owner can be excluded
        # by lane identity only after its task scope is proven [SECD-03].
        if same_task_scope and exclude_lane_id and owner_id is not None and str(owner_id) == exclude_lane_id:
            continue
        owner_branch = owner.get("branch") or ""
        # A foreign task at the same branch/path is still an owner. Branch
        # equality is an exemption only within the authoritative task scope.
        if same_task_scope and owner_branch == target_branch:
            continue
        if owner_task is not None and owner_task != "":
            blockers.append(f"{owner_id}@{owner_task}")
        else:
            blockers.append(f"{owner_id}")
    if not blockers:
        return None
    return "shared_path_active_lanes:" + ",".join(blockers)


def _resolve_finishing_lane_id(
    *,
    task_ref: str,
    target_worktree_path: str,
    open_lanes: list[str],
    reaped_lanes: list[dict[str, Any]],
) -> str:
    """Derive the finishing process's own ``lane_id`` for self-exclusion [F3].

    Authoritative sources already in ``run()`` scope (no new env vars):

    1. Unambiguous remaining open lane for this task (still live after reap).
    2. Path-owner rows whose ``task_ref`` matches the finishing task — same
       identity key task_finish already uses (worktree_path + task_ref) via
       handoff identity resolution.
    3. A single reaped lane_id from this finish (defensive; usually terminal).

    Empty string when no authoritative identity can be established, **or when
    any candidate set is ambiguous** (multiple open / path-owner / reaped
    ids). Ambiguity must not pick ``matches[0]`` / ``cleaned_open[0]`` — that
    is arbitrary and can exclude the wrong lane. Returning "" excludes
    nothing (safe self-wedge direction) [G5 / SECD-05]. Branch-equality
    exclusion still covers the common same-branch case.
    """
    cleaned_open = [str(x) for x in open_lanes if x]
    if len(cleaned_open) == 1:
        return cleaned_open[0]
    # Multiple still-open lanes: ambiguous — do not pick an arbitrary id [G5].
    if len(cleaned_open) > 1:
        return ""

    raw = (target_worktree_path or "").strip()
    if raw and task_ref:
        try:
            env = _list_nonterminal_lanes_with_worktree_path()
        except Exception:  # noqa: BLE001 — exclusion is best-effort
            env = None
        if isinstance(env, dict) and env.get("ok") is True:
            data = env.get("data") if isinstance(env.get("data"), dict) else None
            lanes = data.get("lanes") if isinstance(data, dict) else None
            if isinstance(lanes, list):
                path = _normalize_shared_path(raw) or raw
                matches: list[str] = []
                for row in lanes:
                    if not isinstance(row, dict):
                        continue
                    if str(row.get("task_ref") or "") != task_ref:
                        continue
                    owner_raw = row.get("worktree_path")
                    if isinstance(owner_raw, str) and owner_raw.strip():
                        if _normalize_shared_path(owner_raw) != path:
                            continue
                    lid = row.get("lane_id")
                    if lid is None or lid == "":
                        continue
                    matches.append(str(lid))
                if len(matches) == 1:
                    return matches[0]
                # 0 or >1 matches: unambiguous empty, or ambiguous → "" [G5].
                return ""

    reaped_ids = [
        str(entry.get("lane_id")) for entry in reaped_lanes if isinstance(entry, dict) and entry.get("lane_id")
    ]
    if len(reaped_ids) == 1:
        return reaped_ids[0]
    return ""


def _remove_worktree(
    primary: Path,
    target_worktree_path: str,
    target_branch: str = "",
    *,
    task_ref: str = "",
    operator_force: bool = False,
    self_pid: int | None = None,
    exclude_session_id: str = "",
    exclude_lane_id: str = "",
    handoff_runtime_status: str = _HANDOFF_RUNTIME_CONFIGURED,
) -> tuple[str, str | None]:
    """Remove the linked worktree at ``target_worktree_path``.

    Returns a status string + optional warning. Status values:

    * ``removed`` — the safe ``git worktree remove`` exited 0 (clean worktree).
    * ``removed_force`` — the safe remove refused because the worktree was
      dirty, but ``target_branch`` is fully merged into the primary HEAD, so
      every committed change is already preserved on the integration branch;
      the remove was retried with ``--force``. Unless ``operator_force`` was
      explicitly set, remaining dirty content is limited to ``.venv`` and
      cache paths, ``.task-state/checklist_sync.json``, or tracked plan
      modifications whose complete HEAD-to-worktree diff consists only of
      paired checklist lines changed from ``[ ]`` to ``[x]`` or ``[X]``.
      Plan prose, whitespace changes, untracked/added/deleted/renamed/copied
      plan paths, and diff errors keep the worktree active.
    * ``skipped_active`` — the worktree is active (live session heartbeat, live
      process, non-regenerable dirty work, or a non-terminal owner from another
      task sharing this path) and ``operator_force`` was not set;
      teardown is refused.
    * ``skipped_primary`` — the path resolves to the primary worktree;
      removing it would teardown the operator's main checkout.
    * ``skipped_missing`` — the path does not exist on disk.
    * ``skipped_unset`` — the row had no ``target_worktree_path``.
    * ``failed`` — the safe remove exited non-zero and the worktree could not
      be safely force-removed: ``target_branch`` is unmerged or unknown (its
      worktree may hold the only copy of unmerged commits / genuine
      uncommitted work), or ``--force`` itself errored (e.g. a locked worktree).
    """
    if not target_worktree_path:
        return "skipped_unset", None
    target = Path(target_worktree_path)
    try:
        if target.resolve() == primary.resolve():
            return "skipped_primary", None
    except OSError:
        return "skipped_missing", None
    if not target.exists():
        return "skipped_missing", None
    # A CLEAN worktree's safe ``git worktree remove`` below exits 0, so the
    # active guard further down — only reached when the safe remove REFUSES a
    # dirty tree — never runs for a clean worktree. That bypasses the durable
    # session heartbeat (the PRIMARY liveness signal) in exactly the case it
    # exists for: a live peer session whose work is all committed (clean tree).
    # Consult the cheap, external-binary-free heartbeat up front so a live
    # session blocks teardown regardless of dirty state. The lsof/dirty signals
    # stay on the post-refuse path below: keeping them there preserves the
    # ``unmerged + dirty -> failed`` contract and avoids forcing an lsof walk
    # (which fails closed when lsof is absent) on every clean finish.
    hb_active, hb_reason = _heartbeat_live_in_worktree(
        primary,
        target,
        exclude_session_id,
    )
    if hb_active and not operator_force:
        return "skipped_active", hb_reason
    # Cross-task shared-path mediation [SECD-03]: worktree_path is not unique
    # (schema UNIQUE is only task_ref+lane_id). Full non-terminal path-owner
    # scan + both-sides normalize closes identity (G1); operator_force retains
    # the escape hatch (same as heartbeat).
    if not operator_force:
        shared_reason = _shared_path_active_block_reason(
            target_worktree_path,
            target_branch,
            task_ref=task_ref,
            exclude_lane_id=exclude_lane_id,
            handoff_runtime_status=handoff_runtime_status,
        )
        if shared_reason is not None:
            return "skipped_active", shared_reason
    custody = _PLANNING_CUSTODY.get()
    proc = _common.run_subprocess(
        ["git", "-C", str(primary), "worktree", "remove", str(target)],
        timeout=TASK_FINISH_GIT_TIMEOUT_S,
    )
    if proc.returncode == 0:
        return "removed", None
    if custody and custody["root"] == str(primary) and custody["branch"] == target_branch:
        # Accepted committed bytes never authorize force-removing new user work.
        return "failed", "planning_worktree_changed: preserve dirty or locked source and retry safe removal"
    # The safe remove refuses a dirty worktree. Automatic ``--force`` is
    # allowed ONLY when ``target_branch`` is fully merged into the primary HEAD
    # and the active guard finds no non-regenerable content (see the
    # ``removed_force`` doc above). Plan documents count as regenerable only
    # when their tracked diff consists entirely of checklist ticks. An
    # unmerged/unknown branch never auto-forces — silently discarding the only
    # copy of unmerged work would be the destructive surprise this guard exists
    # to prevent, so the operator keeps the manual ``--force`` escape hatch.
    if not _branch_is_merged(primary, target_branch):
        return "failed", (proc.stderr or proc.stdout or "").strip()[:300]
    active, active_reason = _worktree_is_active(
        target,
        primary=primary,
        allow_hollow_merged=True,
        self_pid=self_pid if self_pid is not None else os.getpid(),
        exclude_session_id=exclude_session_id,
    )
    if active and not operator_force:
        return "skipped_active", active_reason
    forced = _common.run_subprocess(
        ["git", "-C", str(primary), "worktree", "remove", "--force", str(target)],
        timeout=TASK_FINISH_GIT_TIMEOUT_S,
    )
    if forced.returncode == 0:
        return "removed_force", None
    return "failed", (forced.stderr or forced.stdout or "").strip()[:300]


def _current_branch(primary: Path) -> str:
    """Return the branch HEAD points at in the primary worktree, or empty."""
    proc = _common.run_subprocess(
        ["git", "-C", str(primary), "symbolic-ref", "--short", "-q", "HEAD"],
        timeout=TASK_FINISH_GIT_TIMEOUT_S,
    )
    if proc.returncode != 0:
        return ""
    return (proc.stdout or "").strip()


def _branch_checked_out_in_other_worktree(primary: Path, branch: str) -> bool:
    """True when ``branch`` is checked out by any worktree other than primary.

    Uses ``git worktree list --porcelain`` so the result is robust to
    detached HEADs and arbitrary worktree paths.
    """
    proc = _common.run_subprocess(
        ["git", "-C", str(primary), "worktree", "list", "--porcelain"],
        timeout=TASK_FINISH_GIT_TIMEOUT_S,
    )
    if proc.returncode != 0:
        return False
    primary_resolved = ""
    try:
        primary_resolved = str(primary.resolve())
    except OSError:
        primary_resolved = str(primary)
    current_path = ""
    for line in (proc.stdout or "").splitlines():
        if line.startswith("worktree "):
            current_path = line[len("worktree ") :].strip()
        elif line.startswith("branch "):
            ref = line[len("branch ") :].strip()
            short = ref[len("refs/heads/") :] if ref.startswith("refs/heads/") else ref
            if short != branch:
                continue
            try:
                resolved = str(Path(current_path).resolve())
            except OSError:
                resolved = current_path
            if resolved != primary_resolved:
                return True
    return False


def _linked_worktree_path_for_branch(primary: Path, branch: str) -> Path | None:
    """Return the linked worktree path where ``branch`` is checked out, if any."""
    proc = _common.run_subprocess(
        ["git", "-C", str(primary), "worktree", "list", "--porcelain"],
        timeout=TASK_FINISH_GIT_TIMEOUT_S,
    )
    if proc.returncode != 0:
        return None
    current_path = ""
    for line in (proc.stdout or "").splitlines():
        if line.startswith("worktree "):
            current_path = line[len("worktree ") :].strip()
        elif line.startswith("branch "):
            ref = line[len("branch ") :].strip()
            short = ref[len("refs/heads/") :] if ref.startswith("refs/heads/") else ref
            if short == branch and current_path:
                return Path(current_path)
    return None


def _branch_sha(primary: Path, branch: str) -> str | None:
    proc = _common.run_subprocess(
        [
            "git",
            "-C",
            str(primary),
            "rev-parse",
            "--verify",
            f"refs/heads/{branch}^{{commit}}",
        ],
        timeout=TASK_FINISH_GIT_TIMEOUT_S,
    )
    sha = (proc.stdout or "").strip().lower()
    if proc.returncode != 0 or len(sha) != 40:
        return None
    if any(char not in "0123456789abcdef" for char in sha):
        return None
    return sha


def _enqueue_non_deleted_branch_outcome(
    primary: Path,
    target_branch: str,
    reason: str,
    *,
    task_ref: str = "",
    lane_id: str = "",
) -> None:
    if not task_ref or not lane_id or not target_branch or reason == "deleted":
        return
    # The queue treats skipped_identity_unrecorded as an absolute veto.
    sha = _branch_sha(primary, target_branch)
    if sha is None:
        return
    try:
        from workbay_orchestrator_mcp.orchestration.branch_reclaim_queue import (  # noqa: PLC0415
            enqueue_branch_reclaim_outcome,
        )

        enqueue_branch_reclaim_outcome(
            task_ref=task_ref,
            lane_id=lane_id,
            branch=target_branch,
            authorized_sha=sha,
            reason=reason,
        )
    except Exception:  # noqa: BLE001 — finish must not fail through queue persistence
        return


def _delete_merged_branch(
    primary: Path,
    target_branch: str,
    *,
    operator_force: bool = False,
    self_pid: int | None = None,
    exclude_session_id: str = "",
    task_ref: str = "",
    lane_id: str = "",
) -> tuple[str, str | None]:
    """Run ``git branch -d`` and enqueue any non-deleted outcome."""
    status, warning = _delete_merged_branch_status(
        primary,
        target_branch,
        operator_force=operator_force,
        self_pid=self_pid,
        exclude_session_id=exclude_session_id,
    )
    if status != "deleted":
        _enqueue_non_deleted_branch_outcome(
            primary,
            target_branch,
            status,
            task_ref=task_ref,
            lane_id=lane_id,
        )
    return status, warning


def _delete_merged_branch_status(
    primary: Path,
    target_branch: str,
    *,
    operator_force: bool = False,
    self_pid: int | None = None,
    exclude_session_id: str = "",
) -> tuple[str, str | None]:
    if not target_branch:
        return "skipped_unset", None
    if target_branch in _release_target_branches(primary):
        return "skipped_primary", None
    exists = _common.run_subprocess(
        [
            "git",
            "-C",
            str(primary),
            "show-ref",
            "--verify",
            "--quiet",
            f"refs/heads/{target_branch}",
        ],
        timeout=TASK_FINISH_GIT_TIMEOUT_S,
    )
    if exists.returncode != 0:
        return "skipped_missing", None
    if target_branch == _current_branch(primary):
        return "skipped_primary", None
    wt_path = _linked_worktree_path_for_branch(primary, target_branch)
    if wt_path is not None:
        active, active_reason = _worktree_is_active(
            wt_path,
            primary=primary,
            self_pid=self_pid if self_pid is not None else os.getpid(),
            exclude_session_id=exclude_session_id,
        )
        if active and not operator_force:
            return "skipped_active", active_reason
    if _branch_checked_out_in_other_worktree(primary, target_branch):
        return "skipped_checked_out", None
    custody = _PLANNING_CUSTODY.get()
    if custody and custody["branch"] == target_branch and custody["root"] == str(primary):
        try:
            reason = _planning_custody_hold_reason(primary, custody)
        except (
            ImportError,
            OSError,
            ValueError,
            KeyError,
            TypeError,
            RuntimeError,
            sqlite3.Error,
            subprocess.TimeoutExpired,
        ) as exc:
            reason = f"planning_thin_custody_required: restore proof unavailable ({type(exc).__name__})"
        if reason:
            return "failed", reason
        # CAS is mandatory: accepted bytes do not make the original tip merged.
        deleted = _common.run_subprocess(
            ["git", "-C", str(primary), "update-ref", "-d", f"refs/heads/{target_branch}", custody["tip"]],
            timeout=TASK_FINISH_GIT_TIMEOUT_S,
        )
        return (
            ("deleted", None)
            if deleted.returncode == 0
            else ("failed", "planning_source_changed: requalify source ref")
        )
    proc = _common.run_subprocess(
        ["git", "-C", str(primary), "branch", "-d", target_branch],
        timeout=TASK_FINISH_GIT_TIMEOUT_S,
    )
    if proc.returncode == 0:
        return "deleted", None
    stderr = (proc.stderr or proc.stdout or "").strip()
    # ``git branch -d`` prints "not fully merged" for the unmerged case.
    if "not fully merged" in stderr.lower():
        return "skipped_unmerged", None
    return "failed", stderr[:300]


# Provenance vocabulary for ``worktree_lanes.branch_tip_source``, shared with the
# handoff schema: ``branch`` (resolved from the live ref) | ``manifest`` | ``backfill``.
BRANCH_TIP_SOURCE_BRANCH = "branch"

_HEX40_ALPHABET = frozenset("0123456789abcdef")


def _resolve_branch_tip_sha(primary: Path, target_branch: str) -> str | None:
    """Resolve ``target_branch`` to a normalized 40-hex commit id.

    ``None`` means **unresolved** — no branch name was supplied, the ref does
    not exist, or git returned something that is not a full commit id. It never
    means "resolved to nothing", so a caller must not persist it over an
    identity that was recorded earlier.
    """
    if not target_branch:
        return None
    proc = _common.run_subprocess(
        [
            "git",
            "-C",
            str(primary),
            "rev-parse",
            "--verify",
            "--quiet",
            f"refs/heads/{target_branch}^{{commit}}",
        ],
        timeout=TASK_FINISH_GIT_TIMEOUT_S,
    )
    if proc.returncode != 0:
        return None
    sha = (proc.stdout or "").strip().lower()
    if len(sha) != 40 or not set(sha) <= _HEX40_ALPHABET:
        return None
    return sha


def _source_has_git_completion(primary: Path, branch: str, integration_ref: str) -> bool:
    """Keep the existing ancestor and complete cherry proofs on the named ref."""
    ancestor = _common.run_subprocess(
        ["git", "-C", str(primary), "merge-base", "--is-ancestor", "refs/heads/" + branch, integration_ref],
        timeout=TASK_FINISH_GIT_TIMEOUT_S,
    )
    if ancestor.returncode == 0:
        return True
    if ancestor.returncode != 1:
        return False
    cherry = _common.run_subprocess(
        ["git", "-C", str(primary), "cherry", integration_ref, "refs/heads/" + branch],
        timeout=TASK_FINISH_GIT_TIMEOUT_S,
    )
    patches = (cherry.stdout or "").splitlines()
    return cherry.returncode == 0 and bool(patches) and all(re.fullmatch(r"- [0-9a-f]{40}", p) for p in patches)


def _custody_source_hold(primary: Path, custody: dict[str, Any]) -> str | None:
    from workbay_handoff_mcp.import_export import planning_completion_hold_reason

    return planning_completion_hold_reason(
        workspace_root=primary,
        task_ref=custody["task_ref"],
        branch=custody["branch"],
        source_tip=custody["tip"],
        integration_ref=custody["integration_ref"],
    )


def _planning_custody_hold_reason(primary: Path, custody: dict[str, Any]) -> str | None:
    """Recheck source, declared canonical prerequisites, and the restore proof."""
    from workbay_orchestrator_mcp.lane_reaping import _bundle_prerequisite_shas, _verified_bundle_contains

    if custody["root"] != str(primary) or _branch_sha(primary, custody["branch"]) != custody["tip"]:
        return "planning_source_changed: requalify the exact source tip"
    reason = _custody_source_hold(primary, custody)
    if reason:
        return reason
    path = Path(custody["bundle_path"])
    prerequisites = _bundle_prerequisite_shas(path)
    if not prerequisites:
        return "planning_thin_custody_required: full bundle fallback refused"
    for prerequisite in prerequisites:
        if not re.fullmatch(r"[0-9a-f]{40}", prerequisite):
            return "planning_thin_custody_required: malformed canonical prerequisite"
        contained = _common.run_subprocess(
            ["git", "-C", str(primary), "merge-base", "--is-ancestor", prerequisite, "refs/heads/main"],
            timeout=TASK_FINISH_GIT_TIMEOUT_S,
        )
        if contained.returncode != 0:
            return "planning_thin_custody_required: restore the declared canonical-main prerequisite"
    if not _verified_bundle_contains(primary, path, custody["tip"]):
        return "planning_thin_custody_required: restore verification failed"
    return None


def _prepare_planning_custody(
    primary: Path,
    *,
    task_ref: str,
    branch: str,
    integration_ref: str,
) -> tuple[dict[str, Any] | None, str | None]:
    """Use the existing bundle owner; do not introduce another history reaper."""
    try:
        from workbay_orchestrator_mcp.lane_reaping import _bundle_before_reap

        tip = _resolve_branch_tip_sha(primary, branch)
        custody = dict(
            root=str(primary), task_ref=task_ref, branch=branch, tip=tip or "", integration_ref=integration_ref
        )
        reason = _custody_source_hold(primary, custody)
        if reason:
            return None, reason
        # The existing bundler uses canonical main as its exclusion. Refuse an
        # absent/disjoint canonical history before it could create a full fallback.
        common = _common.run_subprocess(
            ["git", "-C", str(primary), "merge-base", tip or "", "refs/heads/main"],
            timeout=TASK_FINISH_GIT_TIMEOUT_S,
        )
        if common.returncode != 0 or not (common.stdout or "").strip():
            return None, "planning_thin_custody_required: restore canonical-main history"
        bundle = _bundle_before_reap(primary, branch)
        if bundle.get("ok") is not True or bundle.get("bundle_mode") != "delta" or bundle.get("tip_sha") != tip:
            return None, "planning_thin_custody_required: " + str(bundle.get("error") or "exact delta bundle required")
        custody.update(bundle_path=str(bundle["bundle_path"]), bundle_mode="delta")
        reason = _planning_custody_hold_reason(primary, custody)
        return (None, reason) if reason else (custody, None)
    except (
        ImportError,
        OSError,
        ValueError,
        KeyError,
        TypeError,
        RuntimeError,
        sqlite3.Error,
        subprocess.TimeoutExpired,
    ) as exc:
        return (
            None,
            f"planning_thin_custody_required: custody unavailable ({type(exc).__name__}); restore evidence and retry",
        )


def _record_branch_tip_identity(
    primary: Path,
    *,
    task_ref: str,
    target_branch: str,
    tip_sha: str | None,
    source: str = BRANCH_TIP_SOURCE_BRANCH,
) -> dict[str, Any]:
    """Persist the lane branch tip on ``worktree_lanes`` before any teardown.

    The ordering is the whole point. The failure this closes is a chain —
    ``lane branch tip -> branch ref -> row-side decision`` — in which deleting
    the middle link without first copying its identity onto the row makes the
    last link undecidable, permanently. A branch *name* stops resolving the
    moment the ref is collected; a recorded SHA does not.

    So this runs before the worktree removal **and** before any branch delete is
    attempted, and it runs unconditionally. All eight of
    :func:`_delete_merged_branch`'s outcome tokens leave the row bound, not just
    the one that deletes — a SHA captured only on the success path records
    exactly the case an operator never needs to investigate.

    Idempotent, and specifically never writes NULL over an existing
    ``branch_tip_sha``: an unresolvable tip is absence of new evidence, not
    evidence of absence, so a second finish over a ref that has already been
    collected preserves the first run's observation instead of erasing it.

    ``updated_at`` is deliberately **not** touched. It is load-bearing
    elsewhere — the reaper orders its FIFO by it, and a row whose
    ``created_at == updated_at`` is how a never-provisioned lane is told apart
    from a collected one. ``branch_tip_observed_at`` already carries this
    write's timestamp.

    A matching lane row is preferred. When no row names this task branch, a
    branch tip already contained in primary HEAD is durably recorded in the
    task archive snapshot before the ref can be deleted. Never raises.
    Returns a disposition dict whose ``disposition`` is one of
    ``recorded`` | ``recorded_task_archive`` | ``unresolved`` | ``no_db`` |
    ``no_rows`` | ``failed``.
    """
    note: dict[str, Any] = {
        "disposition": "unresolved",
        "branch": target_branch,
        "sha": None,
        "source": None,
        "rows": 0,
    }
    if not target_branch or tip_sha is None:
        return note
    db_path = _common.handoff_db_path(primary)
    if not db_path.is_file():
        note["disposition"] = "no_db"
        return note
    try:
        with closing(_connect(db_path)) as conn, conn:
            # Not filtered by status: the auto-reap has already moved these rows
            # terminal by this point, and a terminal row is exactly the one that
            # most needs its identity bound.
            cursor = conn.execute(
                "UPDATE worktree_lanes "
                "SET branch_tip_sha = ?, "
                "    branch_tip_observed_at = datetime('now'), "
                "    branch_tip_source = ? "
                "WHERE task_ref = ? AND branch = ?",
                (tip_sha, source, task_ref, target_branch),
            )
            rows = cursor.rowcount
    except sqlite3.Error as exc:
        _log_sqlite_error(exc, site="_record_branch_tip_identity")
        note["disposition"] = "failed"
        note["error"] = str(exc)[:200]
        return note
    note["sha"] = tip_sha
    note["source"] = source
    note["rows"] = max(rows, 0)
    if rows > 0:
        note["disposition"] = "recorded"
        return note

    contained = _common.run_subprocess(
        ["git", "-C", str(primary), "merge-base", "--is-ancestor", tip_sha, "HEAD"],
        timeout=TASK_FINISH_GIT_TIMEOUT_S,
    )
    custody = _PLANNING_CUSTODY.get()
    qualified_planning = bool(
        custody
        and custody["branch"] == target_branch
        and custody["tip"] == tip_sha
        and custody["task_ref"] == task_ref
        and custody["root"] == str(primary)
    )
    if contained.returncode != 0 and not qualified_planning:
        note["disposition"] = "no_rows"
        return note
    try:
        with closing(_connect(db_path)) as conn, conn:
            archive = conn.execute(
                "SELECT snapshot_json FROM task_archives WHERE task_ref = ?",
                (task_ref,),
            ).fetchone()
            if archive is None:
                note["disposition"] = "no_rows"
                return note
            snapshot = json.loads(archive[0])
            if not isinstance(snapshot, dict):
                note["disposition"] = "no_rows"
                return note
            snapshot["task_branch_identity"] = {"branch": target_branch, "tip_sha": tip_sha}
            cursor = conn.execute(
                "UPDATE task_archives SET snapshot_json = ? WHERE task_ref = ?",
                (json.dumps(snapshot, sort_keys=True), task_ref),
            )
    except (sqlite3.Error, ValueError, TypeError) as exc:
        if isinstance(exc, sqlite3.Error):
            _log_sqlite_error(exc, site="_record_branch_tip_identity")
            note["disposition"] = "failed"
            note["error"] = str(exc)[:200]
        else:
            note["disposition"] = "no_rows"
        return note
    note["archive_rows"] = max(cursor.rowcount, 0)
    note["disposition"] = "recorded_task_archive" if cursor.rowcount > 0 else "no_rows"
    return note


def _delete_branch_with_identity_guard(
    primary: Path,
    target_branch: str,
    branch_tip: dict[str, Any],
    *,
    operator_force: bool = False,
    self_pid: int | None = None,
    exclude_session_id: str = "",
    task_ref: str = "",
    lane_id: str = "",
) -> tuple[str, str | None]:
    """Delete only a row-bound ref; record the guarded non-delete otherwise."""
    if branch_tip.get("disposition") in {"recorded", "recorded_task_archive"}:
        return _delete_merged_branch(
            primary,
            target_branch,
            operator_force=operator_force,
            self_pid=self_pid,
            exclude_session_id=exclude_session_id,
            task_ref=task_ref,
            lane_id=lane_id,
        )

    # The ref is the last recoverable source of branch identity. Worktree
    # removal may proceed because it is regenerable, but deleting the ref
    # without a durable row-side identity would make the lane undecidable.
    status = "skipped_identity_unrecorded"
    warning = f"branch kept: identity unrecorded ({branch_tip.get('disposition', 'unknown')})"
    # The fail-closed guard must still leave a durable outlet. Route the exact
    # refusal token through the same reclaim-outcome seam as every non-deleted
    # result from _delete_merged_branch; a later reaper can drain it without
    # this finish attempt ever deleting an unbound ref.
    _enqueue_non_deleted_branch_outcome(
        primary,
        target_branch,
        status,
        task_ref=task_ref,
        lane_id=lane_id,
    )
    return status, warning


def _verify_cleanup_completion(
    primary: Path,
    target_worktree_path: str,
    target_branch: str,
    branch_status: str,
    *,
    worktree_not_applicable: bool = False,
    branch_not_applicable: bool = False,
) -> dict[str, Any]:
    """Verify physical teardown and branch retirement or deliberate preservation.

    The handoff row is already archived by the time this runs, so its former
    ``active`` classification cannot prove whether cleanup happened. Probe the
    worktree path itself and the local branch ref instead. An unmerged branch
    is a successful preserved-evidence outcome only when Git reports that
    exact safe refusal; other live refs need another bounded finish attempt.
    Primary/integration/MAINT outcomes are complete only when the caller has
    separately established that the corresponding cleanup does not apply.
    """
    pending_reasons: list[str] = []
    if worktree_not_applicable:
        worktree_removed = True
    elif not target_worktree_path:
        worktree_removed = False
        pending_reasons.append("worktree_identity_missing")
    else:
        try:
            target_path = Path(target_worktree_path)
            target_is_primary = target_path.resolve() == primary.resolve()
            if target_is_primary:
                worktree_removed = True
            else:
                os.lstat(target_worktree_path)
        except FileNotFoundError:
            worktree_removed = True
        except (OSError, RuntimeError, ValueError) as exc:
            worktree_removed = False
            pending_reasons.append(f"worktree_state_unverified:{type(exc).__name__}")
        else:
            if not target_is_primary:
                worktree_removed = False
                pending_reasons.append("worktree_still_present")

    branch_retired = False
    branch_preserved = False
    if branch_not_applicable:
        pass
    elif not target_branch:
        pending_reasons.append("branch_identity_missing")
    else:
        ref = f"refs/heads/{target_branch}"
        proc = _common.run_subprocess(
            ["git", "-C", str(primary), "show-ref", "--verify", "--quiet", ref],
            timeout=TASK_FINISH_GIT_TIMEOUT_S,
        )
        if proc.returncode == 1:
            branch_retired = True
        elif proc.returncode != 0:
            pending_reasons.append(f"branch_state_unverified:exit_{proc.returncode}")
        elif branch_status == "skipped_unmerged":
            branch_preserved = True
        else:
            pending_reasons.append(f"branch_retirement_incomplete:{branch_status}")

    cleanup_pending = bool(pending_reasons)
    return {
        "finish_status": "cleanup_pending" if cleanup_pending else "complete",
        "cleanup_pending": cleanup_pending,
        "retryable": cleanup_pending,
        "worktree_removed": worktree_removed,
        "worktree_not_applicable": worktree_not_applicable,
        "branch_retired": branch_retired,
        "branch_preserved": branch_preserved,
        "branch_not_applicable": branch_not_applicable,
        "cleanup_pending_reasons": pending_reasons,
    }


# Bound codemap-reindex.log growth in the state directory ([RES-07] / RB-05).
CODEMAP_REINDEX_LOG_MAX_BYTES = 256 * 1024


def _rotate_codemap_reindex_log(log_path: Path) -> None:
    """Rotate oversized log to ``.log.1`` (single generation) before append."""
    try:
        if not log_path.is_file():
            return
        if log_path.stat().st_size <= CODEMAP_REINDEX_LOG_MAX_BYTES:
            return
        rotated = log_path.with_name(log_path.name + ".1")
        if rotated.is_file():
            rotated.unlink()
        log_path.replace(rotated)
    except OSError:
        # Rotation is best-effort; spawn path still opens the log.
        pass


def _codemap_runner_inflight(state_dir: Path) -> bool:
    """True when a codemap-reindex process holds the spawn-debounce flock (RB-07).

    The CLI runner holds LOCK_EX on ``codemap-reindex.spawn.lock`` for its full
    lifetime. task-finish probes with LOCK_NB; if the lock is busy, skip Popen
    (request alone is enough while the live runner drains). Probe releases
    immediately so the child can re-acquire.
    """
    import fcntl  # noqa: PLC0415 — stdlib; works on macOS and Linux

    gate_path = state_dir / "codemap-reindex.spawn.lock"
    try:
        with open(gate_path, "a+", encoding="utf-8") as gate_fd:
            try:
                fcntl.flock(gate_fd.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                return True
            # We got the lock: no live runner. Release before return so the
            # child we are about to spawn can hold it for the full reindex.
            fcntl.flock(gate_fd.fileno(), fcntl.LOCK_UN)
            return False
    except OSError:
        return False


def _request_codemap_reindex(repo: Path, sha: str) -> dict[str, Any] | None:
    """Request a singleton codemap reindex and spawn one detached runner.

    implementation note S2: task-finish is request-only for coordination — it must
    never block on or fail because of reindexing ([RES-02]). Lazy-imports
    the lease + runner surfaces the same way the optional orchestrator
    imports above do; any failure degrades to a note dict.

    Liveness reporting ([AGT-10] / RB-03): spawn_failed and import/request
    failures return ``ok=False`` so nested consumers cannot treat "queued
    but never scheduled" as success. ``receipt["ok"]`` still stays True
    (non-blocking finish), but warnings are first-class via
    :func:`_note_codemap_reindex_on_receipt`.

    ``WORKBAY_CODEMAP_REINDEX=0|off|false|no`` disables only the detached
    spawn. The request remains queued so a later manual runner can drain it.
    """
    if not sha:
        # No finish sha to reindex against (both primary and repo HEAD were
        # unresolvable). This is an intentional skip, not a failure and not a
        # never-ran hook, so attach an ok=True note rather than staying wholly
        # silent. ok=True keeps it off receipt["warnings"] (see
        # _codemap_warning_token / _CODEMAP_WARN_NOTE_PREFIXES).
        return {
            "ok": True,
            "spawned": False,
            "note": "codemap_skip_no_finish_sha",
        }
    try:
        from workbay_handoff_mcp.codemap_lease import (  # noqa: PLC0415
            read_requested_shas,
            request_reindex,
            resolve_repo_instance_id,
        )
    except Exception as exc:  # noqa: BLE001 — optional surface
        return {
            "ok": False,
            "note": f"codemap_import_failed: {type(exc).__name__}: {exc}",
        }

    try:
        workspace = resolver.canonical_workspace_root(repo) or repo
        db_path = _common.handoff_db_path(workspace)
        if not db_path.is_file():
            return {"ok": False, "note": "handoff_db_missing"}
        state_dir = db_path.parent

        repo_instance_id = resolve_repo_instance_id(db_path, repo_path=workspace)

        # request_reindex returns None by contract (append-only queue write).
        # Populate ``pending`` from the real queue so the note is honest.
        request_reindex(db_path, repo_instance_id=repo_instance_id, sha=sha)
        pending = read_requested_shas(db_path, repo_instance_id=repo_instance_id)

        if os.environ.get("WORKBAY_CODEMAP_REINDEX", "").strip().lower() in {
            "0",
            "off",
            "false",
            "no",
        }:
            return {
                "ok": True,
                "pending": pending,
                "spawned": False,
                "note": "spawn_skipped_disabled_by_env",
                "repo_instance_id": repo_instance_id,
                "sha": sha,
            }

        # RB-07: skip Popen when a codemap-reindex process already holds the
        # spawn gate (live runner). Request alone is enough for that holder
        # to drain the queue; avoids N-1 short-lived held children.
        if _codemap_runner_inflight(state_dir):
            return {
                "ok": True,
                "pending": pending,
                "spawned": False,
                "note": "spawn_skipped_inflight",
                "repo_instance_id": repo_instance_id,
                "sha": sha,
            }

        # Child stdout/stderr go to the state directory's codemap-reindex.log so typed
        # runner statuses (cli_missing/timeout/failed/fenced/pending_remaining)
        # are not lost. Log is rotated when oversized ([RES-07]).
        # Prefer __file__ when still on disk (happy path). When task-finish
        # runs from a linked worktree and has already removed that tree,
        # Path(__file__) points into the deleted worktree — fall back to the
        # primary workspace copy so the detached runner argv remains valid.
        lifecycle_pkg = Path(__file__).resolve().parent.parent
        if not lifecycle_pkg.is_dir():
            candidate = workspace / "scripts" / "workbay_lifecycle"
            if candidate.is_dir():
                lifecycle_pkg = candidate
        log_path = state_dir / "codemap-reindex.log"
        _rotate_codemap_reindex_log(log_path)
        try:
            with open(log_path, "a", encoding="utf-8") as log_f:
                subprocess.Popen(
                    [
                        sys.executable,
                        str(lifecycle_pkg),
                        "codemap-reindex",
                        "--repo-instance-id",
                        repo_instance_id,
                        "--db-path",
                        str(db_path),
                        "--repo-path",
                        str(workspace),
                    ],
                    cwd=str(workspace),
                    stdin=subprocess.DEVNULL,
                    stdout=log_f,
                    stderr=log_f,
                    start_new_session=True,
                )
            spawned = True
        except OSError as spawn_exc:
            # Queue is filled but no runner will start — this is NOT success
            # (RB-03). task-finish still does not fail ([RES-02]); the note
            # is ok=False and surfaces on warnings[].
            return {
                "ok": False,
                "pending": pending,
                "spawned": False,
                "note": f"spawn_failed: {type(spawn_exc).__name__}: {spawn_exc}",
            }
        return {
            "ok": True,
            "pending": pending,
            "spawned": spawned,
            "repo_instance_id": repo_instance_id,
            "sha": sha,
        }
    except Exception as exc:  # noqa: BLE001 — never fail task-finish
        return {
            "ok": False,
            "note": f"codemap_reindex_request_failed: {type(exc).__name__}: {exc}",
        }


# Notes from ``_request_codemap_reindex`` that are real failures and must
# surface on warnings[] (RB-03 / [AGT-10]). Prefix match: notes carry a
# ``: {ExcType}: {msg}`` suffix (e.g. ``spawn_failed: OSError: ...``).
#
# Allowlist (not denylist): expected-absence notes on the optional path —
# ``handoff_db_missing`` (fresh install, no handoff.db) and
# ``codemap_import_failed`` (optional surface import) — stay off warnings[].
# Unrecognised notes default to *no* warning so a future optional-path note
# cannot silently train operators to ignore this channel; the full note still
# lives on ``receipt["codemap_reindex"]`` for scanners. Intentional spawn skips
# are ok=True and never reach this path.
_CODEMAP_WARN_NOTE_PREFIXES: tuple[str, ...] = (
    "spawn_failed",
    "codemap_reindex_request_failed",
)


def _codemap_warning_token(codemap_note: dict[str, Any]) -> str | None:
    """Build a warnings[] entry when the codemap note is a real failure.

    Only known failure-note prefixes warn (see ``_CODEMAP_WARN_NOTE_PREFIXES``).
    Expected absences (``handoff_db_missing``, ``codemap_import_failed``) and
    intentional skips (``spawn_skipped_inflight`` and
    ``spawn_skipped_disabled_by_env``, which are ok=True) do not.
    Unrecognised ok=False notes default to no warning — receipt still carries
    ``codemap_reindex``; ``warnings[]`` stays reserved for confirmed failures.
    """
    if codemap_note.get("ok") is not False:
        return None
    note = str(codemap_note.get("note") or "")
    if not note.startswith(_CODEMAP_WARN_NOTE_PREFIXES):
        return None
    return f"codemap_reindex_failed: {note}"


def _archived_orphan_reap_degradation_warnings(orphan_reap: object) -> list[str]:
    """Surface truncated / error / failed / triage signals from a reaper receipt.

    The archived-orphan backstop already returns these fields; the task-finish
    consumer must not drop them (OBS-08). CAS misses land in ``triage`` (not
    ``failed``), so a non-empty triage list must also surface — otherwise a
    zero-close, zero-fail, triage-only receipt looks byte-identical to a clean
    sweep. Clean receipts yield ``[]`` so the happy path stays byte-stable.
    Never raises (RES-07). ``failed`` / ``triage`` counts use list length only
    so a stray string value cannot emit a misleading character count.
    """
    if not isinstance(orphan_reap, dict):
        return []
    out: list[str] = []
    try:
        if orphan_reap.get("truncated"):
            out.append("archived_orphan_reap_degraded: truncated")
        err = orphan_reap.get("error")
        if err:
            out.append(f"archived_orphan_reap_degraded: error={err}")
        failed = orphan_reap.get("failed") or []
        if isinstance(failed, list) and failed:
            out.append(f"archived_orphan_reap_degraded: failed_rows={len(failed)}")
        # Hostile shapes (absent / None / non-list) degrade to no triage
        # warning — never raise [RES-07].
        triage = orphan_reap.get("triage")
        if isinstance(triage, list) and triage:
            out.append(f"archived_orphan_reap_degraded: triage_rows={len(triage)}")
    except Exception:  # noqa: BLE001 — RES-07 never-raise on the backstop path
        return out
    return out


def _note_codemap_reindex_on_receipt(
    receipt: dict[str, Any],
    repo: Path,
    sha: str,
) -> None:
    """Attach codemap reindex note to a task-finish receipt. Never raises.

    Absolute barrier: even if ``_request_codemap_reindex`` itself raises
    (tests inject this), ``receipt["ok"]`` is left untouched ([RES-02]).

    RB-03 / [AGT-10]: when the nested note is not a clean spawn success,
    append a first-class ``warnings[]`` entry so the human stderr one-liner
    (warnings count) and agent receipt scanners both notice.
    """
    try:
        codemap_note = _request_codemap_reindex(repo, sha)
        if codemap_note is not None:
            receipt["codemap_reindex"] = codemap_note
            warn = _codemap_warning_token(codemap_note)
            if warn is not None:
                warnings = receipt.setdefault("warnings", [])
                if isinstance(warnings, list):
                    warnings.append(warn)
    except Exception as exc:  # noqa: BLE001
        note = f"codemap_reindex_failed: {type(exc).__name__}: {exc}"
        receipt["codemap_reindex"] = {
            "ok": False,
            "note": note,
        }
        warnings = receipt.setdefault("warnings", [])
        if isinstance(warnings, list):
            warnings.append(note)


def _emit_supersession_hold(
    task_ref: str,
    identity: dict[str, Any],
    detail: str,
    warnings: list[str],
) -> int:
    archived = identity.get("source") == "archived" or "task_supersession" in identity
    _common.emit(
        {
            "ok": False,
            "command": "task-finish",
            "task_ref": task_ref,
            "error": "cleanup_incomplete" if archived else "task_completion_held",
            "detail_code": detail.split(":", 1)[0],
            "detail_reason": detail,
            "target_branch": identity.get("target_branch"),
            "target_worktree_path": identity.get("target_worktree_path"),
            "events": [],
            "warnings": warnings,
            **({"finish_status": "cleanup_pending", "cleanup_pending": True, "retryable": True} if archived else {}),
        }
    )
    return 2


def _canonical_supersession_db(primary: Path, db_identity: tuple[str, int, int]) -> Path | None:
    """Return the primary database only when configuration and selection agree."""
    selected_path, device, inode = db_identity
    try:
        # Resolve the primary only so a redirected state path fails comparison.
        canonical_db = primary.resolve() / ".task-state" / _common.HANDOFF_DB_FILENAME
        configured_db = _common.handoff_db_path(primary)
        if (
            configured_db.parent.resolve() != canonical_db.parent
            or configured_db.resolve() != canonical_db
            or Path(selected_path).resolve() != canonical_db
        ):
            return None
        current = canonical_db.stat()
    except (OSError, RuntimeError, ValueError):
        return None
    if (current.st_dev, current.st_ino) != (device, inode):
        return None
    return canonical_db


def _supersession_handoff(
    repo: Path,
    selection: dict[str, Any],
    db_identity: tuple[str, int, int],
    operation: str,
    *,
    generation: str | None = None,
) -> tuple[dict[str, Any] | None, str | None]:
    primary = resolver.canonical_workspace_root(repo) or repo
    canonical_db = _canonical_supersession_db(primary, db_identity)
    if canonical_db is None:
        return None, "supersession_handoff_db_mismatch"
    _, device, inode = db_identity
    try:
        argv = _common.handoff_command_argv(
            repo,
            "--state-dir",
            str(canonical_db.parent),
            "complete-task",
            "--operation",
            operation,
            "--task-ref",
            selection["task_ref"],
            "--expected-revision",
            str(selection["revision"]),
            "--expected-status",
            selection["status"],
            "--expected-target-branch",
            selection["target_branch"],
            "--expected-target-worktree-path",
            selection["target_worktree_path"],
            "--integration-ref",
            selection["integration_ref"],
            "--supersession-receipt",
            selection["receipt"],
            "--supersession-tip",
            selection["tip"],
            "--expected-handoff-db-path",
            str(canonical_db),
            "--expected-handoff-db-identity",
            json.dumps({"st_dev": device, "st_ino": inode}),
            *(["--expected-task-generation", generation] if generation else []),
            *(_common.worktree_write_context_argv(repo) if operation == "archive" else []),
        )
        ok, detail, data = _completion_response(_common.run_handoff_subprocess(repo, argv))
    except (OSError, RuntimeError, ValueError) as exc:
        return None, f"supersession_handoff_unavailable: {type(exc).__name__}"
    if not ok:
        return None, str(data.get("error") or detail or "supersession_handoff_unavailable")
    proof = data.get("task_supersession")
    if not isinstance(proof, dict) or not re.fullmatch(r"[0-9a-f]{64}", str(proof.get("task_generation"))):
        return None, "supersession_handoff_proof_unverified"
    if generation is not None and proof["task_generation"] != generation:
        return None, "supersession_task_generation_changed"
    return proof, None


def _finish_attached_supersession(
    repo: Path,
    primary: Path,
    task_ref: str,
    args: argparse.Namespace,
    identity: dict[str, Any],
    warnings: list[str],
) -> int:
    def hold(detail: str) -> int:
        return _emit_supersession_hold(task_ref, identity, detail, warnings)

    db_identity = identity.get("db_identity")
    if db_identity and _canonical_supersession_db(primary, db_identity) is None:
        return hold("supersession_handoff_db_mismatch")
    if args.operator_force:
        return hold("supersession_requires_exact_linked_target_without_force")
    if "task_supersession" in identity and identity.get("source") == "live":
        return hold("supersession_task_generation_changed")
    if identity.get("source") not in {"live", "archived"} or not db_identity:
        return hold("supersession_selection_unverified")

    try:
        from workbay_orchestrator_mcp.orchestration.supersession_retirement import (  # noqa: PLC0415
            retire_superseded_checkout,
        )
    except ImportError:
        return hold("supersession_native_unavailable")
    if _ensure_handoff_runtime(primary) != _HANDOFF_RUNTIME_CONFIGURED:
        return hold("supersession_native_runtime_unavailable")

    if identity["source"] == "archived":
        proof = identity.get("task_supersession")
        if (
            identity.get("snapshot_corrupt")
            or not isinstance(proof, dict)
            or proof.get("schema_version") != 1
            or proof.get("custody_phase") != "handoff_archived"
            or not isinstance(proof.get("selection"), dict)
            or not re.fullmatch(r"[0-9a-f]{64}", str(proof.get("task_generation")))
        ):
            return hold("supersession_archive_selection_mismatch")
        selection = proof["selection"]
        if (
            selection.get("task_ref") != task_ref
            or selection.get("target_branch") != identity["target_branch"]
            or selection.get("target_worktree_path") != identity["target_worktree_path"]
            or type(selection.get("revision")) is not int
            or any(not isinstance(selection.get(key), str) for key in ("status", "integration_ref", "receipt", "tip"))
            or (args.supersession_receipt is not None and args.supersession_receipt != selection.get("receipt"))
            or (
                args.integration_ref
                and args.integration_ref.removeprefix("refs/heads/") != selection["integration_ref"]
            )
        ):
            return hold("supersession_archive_selection_mismatch")
        proof, detail = _supersession_handoff(
            repo, selection, db_identity, "resume", generation=proof["task_generation"]
        )
    else:
        branch, path = identity["target_branch"], identity["target_worktree_path"]
        release = _release_target_branches(primary)
        if not branch or not path or branch in release or _path_resolves_to_primary(primary, path):
            return hold("supersession_requires_exact_linked_target_without_force")
        if type(identity.get("revision")) is not int:
            return hold("supersession_selection_unverified")

        tip = _resolve_branch_tip_sha(primary, branch.removeprefix("refs/heads/"))
        if tip is None:
            return hold("supersession_source_unreadable")
        selection = {
            "task_ref": task_ref,
            "revision": identity["revision"],
            "status": identity["status"],
            "target_branch": branch,
            "target_worktree_path": path,
            "integration_ref": (args.integration_ref or "main").removeprefix("refs/heads/"),
            "receipt": args.supersession_receipt,
            "tip": tip,
        }
        proof, detail = _supersession_handoff(repo, selection, db_identity, "select")
        if proof is None:
            return hold(detail or "supersession_selection_unverified")
        state, detail = retire_superseded_checkout(primary, proof=proof)
        if state != "prepared":
            return hold(detail)
        proof, detail = _supersession_handoff(
            repo, selection, db_identity, "archive", generation=proof["task_generation"]
        )
        if proof is not None:
            identity = {**identity, "source": "archived", "task_supersession": proof}

    if proof is None:
        return hold(detail or "supersession_archive_unverified")
    state, detail = retire_superseded_checkout(primary, proof=proof)
    if state != "completed":
        return hold(detail)
    _common.emit(
        {
            "ok": True,
            "command": "task-finish",
            "task_ref": task_ref,
            "finish_status": "complete",
            "cleanup_pending": False,
            "retryable": False,
            "cleanup": {"worktree_removed": True, "branch_retired": True},
            "target_branch": selection["target_branch"],
            "target_worktree_path": selection["target_worktree_path"],
            "branch_tip": selection["tip"],
            "events": ["supersession_retired"],
            "warnings": warnings,
        }
    )
    return 0


def run(argv: list[str]) -> int:
    custody_token = _PLANNING_CUSTODY.set(None)
    selection_token = _COMPLETION_SELECTION.set(None)
    try:
        return _run(argv)
    finally:
        _COMPLETION_SELECTION.reset(selection_token)
        _PLANNING_CUSTODY.reset(custody_token)


def _run(argv: list[str]) -> int:
    parser = argparse.ArgumentParser(prog="lifecycle task-finish", add_help=True)
    parser.add_argument("--task", dest="task", default="")
    parser.add_argument("--json", dest="emit_json", action="store_true", default=False)
    parser.add_argument("--supersession-receipt", help="Exact SHA of an operator-reviewed supersession declaration")
    parser.add_argument("--integration-ref", help="Local integration branch named by the supersession declaration")
    parser.add_argument(
        "--force",
        dest="operator_force",
        action="store_true",
        default=False,
        help="Override active-worktree guard and proceed with teardown",
    )
    args = parser.parse_args(argv)
    if args.integration_ref and args.supersession_receipt is None:
        parser.error("--integration-ref requires --supersession-receipt")

    repo = _common.repo_root()
    warnings: list[str] = []
    # Drain before every early-return gate. The drain accepts ``None`` when
    # cwd is not inside a repository and still consumes the inherited re-exec
    # signal so error receipts retain the heal cause [OBS-08 / AGT-10].
    _common.maybe_drain_lifecycle_reexec_degrades(repo, warnings=warnings)
    if repo is None:
        _common.emit(
            {
                "ok": False,
                "command": "task-finish",
                "task_ref": None,
                "events": [],
                "error": "not_in_git_repo",
                "warnings": warnings,
            }
        )
        return 2

    try:
        task_ref = (args.task or "").strip() or _read_active_task_ref(repo)
    except _common.WorkspaceSummaryRenderError as exc:
        receipt = {
            "ok": False,
            "command": "task-finish",
            "task_ref": None,
            "events": [],
            "error": str(exc),
            "warnings": warnings,
        }
        if exc.probe_error is not None:
            receipt["probe_error"] = exc.probe_error
        _common.emit(receipt)
        return 2
    if not task_ref:
        _common.emit(
            {
                "ok": False,
                "command": "task-finish",
                "task_ref": None,
                "events": [],
                "error": "task_ref_required",
                "warnings": warnings,
            }
        )
        return 2

    # Use the same exact-spelling/unique-fallback authority as plan-done.
    # Unconditional uppercasing can select a different live task row.
    from .plan_done import _refuse_unreadable_handoff_identity, _resolve_task_ref, _TaskRefUnreadableError

    try:
        task_ref, candidates = _resolve_task_ref(repo, task_ref)
    except _TaskRefUnreadableError as exc:
        return _refuse_unreadable_handoff_identity(
            task_ref,
            [],
            exc.probe_error,
            command="task-finish",
            warnings=warnings,
        )
    if len(candidates) > 1:
        _common.emit(
            {
                "ok": False,
                "command": "task-finish",
                "task_ref": task_ref,
                "events": [],
                "error": "task_ref_ambiguous_case",
                "candidates": candidates,
                "warnings": warnings,
            }
        )
        return 2

    preflight_err = _common.handoff_cli_required_preflight_error(repo)
    if preflight_err is not None:
        sys.stderr.write(f"task-finish: {preflight_err}\n")
        _common.emit(
            {
                "ok": False,
                "command": "task-finish",
                "task_ref": task_ref,
                "events": [],
                "error": "handoff_cli_unavailable",
                "message": preflight_err,
                "warnings": warnings,
            }
        )
        return 127

    primary = resolver.canonical_workspace_root(repo) or repo
    identity = _read_handoff_identity(repo, task_ref)
    if args.supersession_receipt is not None or "task_supersession" in identity:
        return _finish_attached_supersession(repo, primary, task_ref, args, identity, warnings)

    # internal+3: best-effort dual-spool reclaimer after preflight.
    # Never raise / never fail task-finish ([REF-20]/[AGT-10]).
    # warnings sink carries the degrade cause into the receipt [OBS-08][AGT-10].
    agent_errors_replay = _common.maybe_replay_agent_error_spool(repo, warnings=warnings)
    terminal_guard_replay = _common.maybe_replay_terminal_guard_spool(repo, warnings=warnings)
    if agent_errors_replay is not None or terminal_guard_replay is not None:
        identity = _read_handoff_identity(repo, task_ref)
        if "task_supersession" in identity:
            return _finish_attached_supersession(repo, primary, task_ref, args, identity, warnings)
    # internal: belt-and-suspenders stale /tmp/workbay-* reclaimer.
    stale_dev_temp_reap = _common.maybe_reap_stale_dev_temp(repo, warnings=warnings)
    events_seed: list[str] = []
    if agent_errors_replay is not None:
        events_seed.append("agent_errors_replayed")
    if terminal_guard_replay is not None:
        events_seed.append("terminal_guard_replayed")
    if stale_dev_temp_reap is not None and (stale_dev_temp_reap.get("removed") or []):
        events_seed.append("stale_dev_temp_reaped")

    target_worktree_path = ""
    raw_target = identity.get("target_worktree_path")
    if isinstance(raw_target, str):
        target_worktree_path = raw_target.strip()
    target_branch = ""
    raw_branch = identity.get("target_branch")
    if isinstance(raw_branch, str):
        target_branch = raw_branch.strip()
    verify_target_worktree_path = target_worktree_path
    verify_target_branch = target_branch

    task_identity_valid = bool(
        target_branch and target_branch not in _release_target_branches(primary) and target_worktree_path
    )
    if not task_identity_valid:
        warnings.append("task_identity_invalid")
        recovered_identity = _recover_handoff_identity(primary, task_ref)
        if recovered_identity is not None:
            target_branch = recovered_identity["target_branch"]
            target_worktree_path = recovered_identity["target_worktree_path"]
            verify_target_branch = target_branch
            verify_target_worktree_path = target_worktree_path
            task_identity_valid = True
            events_seed.append("task_identity_recovered")
        else:
            # Do not carry an invalid release branch or path into any
            # subsequent close, worktree, or branch operation.
            target_branch = ""
            target_worktree_path = ""

    release_branches = _release_target_branches(primary)
    trusted_cleanup_identity = not bool(identity.get("snapshot_corrupt"))
    branch_not_applicable = bool(
        trusted_cleanup_identity and verify_target_branch and verify_target_branch in release_branches
    )
    worktree_not_applicable = trusted_cleanup_identity and (
        _path_resolves_to_primary(primary, verify_target_worktree_path)
        or (branch_not_applicable and not verify_target_worktree_path)
    )
    maint_without_worktree = _is_on_main_maint_without_owned_worktree(
        primary,
        task_ref,
        identity,
        verify_target_branch,
        verify_target_worktree_path,
    )
    if maint_without_worktree:
        worktree_not_applicable = True
        branch_not_applicable = True

    events: list[str] = list(events_seed)

    # Archive row with unparseable / shapeless snapshot_json: still treat as
    # terminal (no set-done / re-archive), but never emit a clean receipt —
    # a sticky orphan with a corrupt snapshot must surface as a durable warning.
    if identity.get("source") == "archived" and identity.get("snapshot_corrupt"):
        warnings.append(
            f"corrupt_archive_snapshot: task_ref={task_ref} snapshot_json unparseable or missing worktree identity"
        )

    # An already-terminal task (no live handoff row, but an archive snapshot
    # exists) needs no set-done / archive writes — those are no-ops that would
    # otherwise crash with WriteActorAttributionError when the CLI subprocess
    # lacks agent-attribution env. Recover identity from the snapshot (above)
    # and go straight to teardown so the orphan worktree + merged branch are
    # still reaped. Gate on archive-present, NOT live-absent: never-existed and
    # live-but-active rows must keep the normal set-done path.
    already_terminal = identity.get("source") == "archived"
    live_done = identity.get("source") == "live" and identity.get("status") == "done"
    live_done_archived = (
        live_done
        and bool(identity.get("archived_snapshot_present"))
        and not bool(identity.get("archived_snapshot_corrupt"))
        and type(identity.get("revision")) is int
        and identity.get("archived_revision") == identity.get("revision")
        and identity.get("archived_status") == "done"
        and identity.get("archived_task_ref") == task_ref
        and identity.get("archived_target_branch") == identity.get("target_branch")
        and identity.get("archived_target_worktree_path") == identity.get("target_worktree_path")
    )

    integration_ref = (
        verify_target_branch
        if verify_target_branch in release_branches
        else next(iter(sorted(release_branches - {"main"})), "main")
    )
    hold = None
    _COMPLETION_SELECTION.set(_completion_selection(task_ref, identity, integration_ref))

    # Completion must be guarded BEFORE status/archive; a later teardown
    # refusal cannot restore an active task after its live row was removed.
    if not (already_terminal or live_done_archived):
        hold = "task identity unavailable"
        if identity.get("source") == "live":
            try:
                from workbay_handoff_mcp.import_export import task_completion_hold_reason

                hold = task_completion_hold_reason(
                    task_ref=task_ref,
                    status=str(identity.get("status") or ""),
                    target_branch=identity.get("target_branch"),
                    target_worktree_path=identity.get("target_worktree_path"),
                    workspace_root=primary,
                    integration_ref=integration_ref,
                    explicit_completion=True,
                )
            except (ImportError, OSError, RuntimeError):
                hold = "completion guard unavailable"
    if hold:
        _common.emit(
            {
                "ok": False,
                "command": "task-finish",
                "task_ref": task_ref,
                "events": events,
                "error": "cleanup_incomplete" if already_terminal else "task_completion_held",
                "detail_reason": hold,
                "detail_code": hold.split(":", 1)[0],
                "target_branch": verify_target_branch,
                "target_worktree_path": verify_target_worktree_path,
                "warnings": warnings,
                **(
                    {"finish_status": "cleanup_pending", "cleanup_pending": True, "retryable": True}
                    if already_terminal
                    else {}
                ),
            }
        )
        return 2

    if already_terminal:
        events.append("skipped_terminal")
    elif live_done:
        events.append("skipped_live_done")
    else:
        status_ok, status_err = _set_status_done(repo, task_ref)
        if not status_ok:
            _common.emit(
                {
                    "ok": False,
                    "command": "task-finish",
                    "task_ref": task_ref,
                    "events": events,
                    "error": "set_status_done_failed",
                    "stderr_summary": status_err,
                }
            )
            return 2
        events.append("status_done_set")

    # Configure the runtime before any lane operation. The same disposition
    # controls the archived-orphan backstop below, so setup runs only once.
    handoff_runtime_status = _ensure_handoff_runtime(primary)
    if handoff_runtime_status != _HANDOFF_RUNTIME_CONFIGURED:
        warnings.append(f"lane_close_deferred: runtime={handoff_runtime_status}")

    # T11: close only lanes with a per-lane landing proof. With the runtime
    # verified, the archived-orphan backstop can close leftovers after archive.
    lane_close_report: dict[str, Any] = {"closed": [], "skipped": [], "failed": []}
    if not task_identity_valid:
        reaped_lanes = []
        open_lanes = _open_lanes_for_task(repo, task_ref)
        lane_close_report["skipped"] = [
            {"lane_id": lane_id, "reason": "task_identity_invalid"} for lane_id in open_lanes
        ]
    elif handoff_runtime_status != _HANDOFF_RUNTIME_CONFIGURED:
        reaped_lanes = []
        open_lanes = _open_lanes_for_task(repo, task_ref)
        lane_close_report["skipped"] = [
            {"lane_id": lane_id, "reason": f"runtime_{handoff_runtime_status}"} for lane_id in open_lanes
        ]
    else:
        reaped_lanes, open_lanes = _reap_open_lanes_for_task(
            repo,
            task_ref,
            target_branch=target_branch,
            primary=primary,
            report=lane_close_report,
            warnings=warnings,
        )
    if reaped_lanes:
        events.append("lanes_reaped")
        for entry in reaped_lanes:
            sys.stderr.write(f"task-finish: reaped lane {entry['lane_id']} (status={entry['status']})\n")
    if open_lanes:
        warnings.append(
            "lane_close_skipped: open lanes detected "
            f"({', '.join(sorted(open_lanes))}); close via MCP "
            "manage_worktree_lane(operation='close') before rerunning"
        )

    # Final full-plan checklist sweep, VERIFY-ONLY (apply=False). task-finish
    # runs POST-merge in the linked worktree it is about to delete, and plan
    # docs reach the integration branch ONLY via the feature-branch merge — so
    # a sweep that *wrote* ticks here would silently discard them (the bug this
    # replaces). Instead we dry-run: a non-zero ``ticked`` means the merged
    # plan is missing boxes whose evidence is recorded, i.e. the operator
    # skipped the pre-merge ``make finalize-plan``. Surface that as drift rather
    # than losing it. The lookup still runs BEFORE archive (the row's
    # ``task_plan_path`` is unreadable once archived). Failure stays a warning.
    checklist_sync = _common.run_checklist_sync(repo, task_ref, apply=False)
    if checklist_sync.get("ok"):
        would_tick = checklist_sync.get("ticked", 0)
        if would_tick:
            warnings.append(
                f"plan_checklist_drift: {would_tick} task-plan box(es) are "
                "unticked but their evidence is recorded; these ticks were NOT "
                "persisted (post-merge task-finish cannot write them to the "
                "integration branch). Run `make finalize-plan TASK=<ref>` on the "
                "feature branch BEFORE merging so they ride into the merge."
            )
    else:
        warning_text = checklist_sync.get("warning") or "sync_not_ok"
        warnings.append(f"checklist_sync_failed: {warning_text}")

    archived_now = False
    if live_done_archived:
        events.append("skipped_already_archived")
    elif not already_terminal:
        archive_ok, archive_err = _archive(repo, task_ref)
        if not archive_ok:
            _common.emit(
                {
                    "ok": False,
                    "command": "task-finish",
                    "task_ref": task_ref,
                    "events": events,
                    "open_lanes": open_lanes,
                    "warnings": warnings,
                    "error": "archive_failed",
                    "stderr_summary": archive_err,
                }
            )
            return 2
        events.append("archived")
        archived_now = True

    # 0112 Bug 2 / internal (PMH-F9): daemon-less self-heal BACKSTOP. The task is
    # in task_archives and cleared from handoff_state, so the archived-orphan reaper
    # can CAS-close any non-terminal lane the primary self-reap above
    # (_reap_open_lanes_for_task) failed to close — the daemon reaper is the only
    # other GC and never runs in a daemon-less /wb-offload flow. Runs whenever the task
    # is archived: just now (archived_now) OR already archived by a prior (e.g.
    # crashed) run (already_terminal on entry). Gating this on `not already_terminal`
    # (the prior bug) made it unreachable on exactly the re-invocation crash-recovery
    # path it exists for. Scoped to THIS finishing task; best-effort; never breaks.
    if handoff_runtime_status != _HANDOFF_RUNTIME_CONFIGURED:
        warnings.append(f"archived_orphan_reap_degraded: runtime={handoff_runtime_status}")
    elif archived_now or already_terminal or live_done_archived:
        try:
            from workbay_orchestrator_mcp.lanes import (  # noqa: PLC0415
                reap_task_archived_orphan_lanes,
            )

            orphan_reap = reap_task_archived_orphan_lanes(task_ref=task_ref, apply=True)
            if isinstance(orphan_reap, dict):
                reaped_now: list[str] = []
                for entry in orphan_reap.get("closed") or []:
                    lane_id = entry.get("lane_id")
                    if not lane_id:
                        continue
                    lane_id = str(lane_id)
                    reaped_now.append(lane_id)
                    if not any(r.get("lane_id") == lane_id for r in reaped_lanes):
                        reaped_lanes.append({"lane_id": lane_id, "status": "closed_stale"})
                if reaped_now:
                    events.append("archived_orphan_lanes_reaped")
                    # PMH-F10: reconcile the pre-archive open-lane report. The
                    # backstop just closed these lanes, so they are no longer
                    # "open"; drop the now-stale lane_close_skipped warning (and
                    # rebuild it only if other lanes still remain open) — otherwise
                    # the receipt reports the same lane as both open AND reaped and
                    # tells the operator to manually close an already-closed lane.
                    reaped_set = set(reaped_now)
                    still_open = [lane for lane in open_lanes if lane not in reaped_set]
                    if still_open != open_lanes:
                        open_lanes = still_open
                        warnings[:] = [w for w in warnings if not w.startswith("lane_close_skipped:")]
                        if open_lanes:
                            warnings.append(
                                "lane_close_skipped: open lanes detected "
                                f"({', '.join(sorted(open_lanes))}); close via MCP "
                                "manage_worktree_lane(operation='close') before rerunning"
                            )
                warnings.extend(_archived_orphan_reap_degradation_warnings(orphan_reap))
            else:
                warnings.append(f"archived_orphan_reap_degraded: result_type={type(orphan_reap).__name__}")
        except Exception as exc:  # noqa: BLE001 — backstop must never break the finish
            warnings.append(f"archived_orphan_reap_failed: {exc}")

    operator_force = bool(args.operator_force)
    self_pid = os.getpid()
    session_id, _, _ = session_heartbeat.resolve_session(primary)
    active_guard: dict[str, Any] = {
        "worktree": None,
        "branch": None,
        "forced": operator_force,
    }

    # F3: exclude this finish's own lane_id so empty/mismatched target_branch
    # cannot self-wedge against the finishing task's still-open row.
    # The branch-reclaim queue also requires this verified runtime and lane ID.
    exclude_lane_id = ""
    if handoff_runtime_status == _HANDOFF_RUNTIME_CONFIGURED:
        exclude_lane_id = _resolve_finishing_lane_id(
            task_ref=task_ref,
            target_worktree_path=target_worktree_path,
            open_lanes=open_lanes,
            reaped_lanes=reaped_lanes,
        )

    # C1 — copy the branch identity onto the lane row while the ref still
    # resolves. This MUST precede both the worktree removal and the branch
    # delete below: after either one runs, the tip may be unrecoverable and the
    # row's disposition becomes undecidable rather than merely unknown. It is
    # written on every path, so all eight branch-delete outcomes below (seven of
    # which leave the branch alive) still leave a bound row behind.
    if (
        target_branch
        and _resolve_branch_tip_sha(primary, target_branch) is not None
        and not _source_has_git_completion(primary, target_branch, integration_ref)
    ):
        custody, refusal = _prepare_planning_custody(
            primary,
            task_ref=task_ref,
            branch=target_branch,
            integration_ref=integration_ref,
        )
        if refusal and already_terminal and refusal.split(":", 1)[0] in _PLANNING_BASIS_ABSENT_CODES:
            # A re-run of an archived task skipped the early explicit proof, so
            # planning custody applies only when the accepted-planning proof is
            # the completion basis. Otherwise keep the regular guarded path
            # (safe removal; ``branch -d`` preserves unmerged work). Source and
            # integration races and custody failures still refuse below.
            custody = refusal = None
        if refusal:
            _common.emit(
                {
                    "ok": False,
                    "command": "task-finish",
                    "task_ref": task_ref,
                    "error": "cleanup_incomplete",
                    "finish_status": "cleanup_pending",
                    "cleanup_pending": True,
                    "retryable": True,
                    "detail_code": refusal.split(":", 1)[0],
                    "detail_reason": refusal,
                    "target_branch": target_branch,
                    "target_worktree_path": target_worktree_path,
                    "events": events,
                    "warnings": warnings,
                }
            )
            return 2
        if custody is not None:
            _PLANNING_CUSTODY.set(custody)
            events.append("planning_unique_history_thin_verified")

    custody = _PLANNING_CUSTODY.get()
    observed_tip = _resolve_branch_tip_sha(primary, target_branch)
    branch_tip = _record_branch_tip_identity(
        primary,
        task_ref=task_ref,
        target_branch=target_branch,
        tip_sha=observed_tip,
    )

    if custody is not None:
        # Do not discard even the worktree until both recoverable history and
        # its durable task/lane identity are proven. Safe removal still owns
        # all existing liveness/shared-path/dirt checks below.
        try:
            refusal = _planning_custody_hold_reason(primary, custody)
        except (
            ImportError,
            OSError,
            ValueError,
            KeyError,
            TypeError,
            RuntimeError,
            sqlite3.Error,
            subprocess.TimeoutExpired,
        ) as exc:
            refusal = f"planning_thin_custody_required: restore proof unavailable ({type(exc).__name__})"
        if branch_tip.get("disposition") not in {"recorded", "recorded_task_archive"}:
            refusal = "planning_identity_unrecorded: restore the task archive or registered lane before cleanup"
        if refusal:
            _common.emit(
                {
                    "ok": False,
                    "command": "task-finish",
                    "task_ref": task_ref,
                    "error": "cleanup_incomplete",
                    "finish_status": "cleanup_pending",
                    "cleanup_pending": True,
                    "retryable": True,
                    "detail_code": refusal.split(":", 1)[0],
                    "detail_reason": refusal,
                    "branch_tip": branch_tip,
                    "planning_custody": custody,
                    "target_branch": target_branch,
                    "target_worktree_path": target_worktree_path,
                    "events": events,
                    "warnings": warnings,
                }
            )
            return 2

    # The running handler and its policy may belong to the worktree we remove.
    with suppress(OSError, ImportError, AttributeError):
        _common._native_runtime_policy(fallback_root=primary, prefer_fallback=True)

    worktree_status, worktree_err = _remove_worktree(
        primary,
        target_worktree_path,
        target_branch,
        task_ref=task_ref,
        operator_force=operator_force,
        self_pid=self_pid,
        exclude_session_id=session_id,
        exclude_lane_id=exclude_lane_id,
        handoff_runtime_status=handoff_runtime_status,
    )
    if worktree_status == "skipped_active":
        active_guard["worktree"] = worktree_err
    if worktree_status in ("removed", "removed_force"):
        events.append("worktree_removed")
        _maybe_prune_uv_cache(events, warnings)
    elif worktree_status == "failed":
        warnings.append(f"worktree_remove_failed: {worktree_err}")

    branch_status, branch_err = _delete_branch_with_identity_guard(
        primary,
        target_branch,
        branch_tip,
        operator_force=operator_force,
        self_pid=self_pid,
        exclude_session_id=session_id,
        task_ref=task_ref,
        lane_id=exclude_lane_id,
    )
    if branch_status == "skipped_active":
        active_guard["branch"] = branch_err
    if branch_status == "deleted":
        events.append("feature_branch_deleted")
    elif branch_status == "skipped_identity_unrecorded":
        warnings.append(branch_err or "branch kept: identity unrecorded")
    elif branch_status == "failed":
        warnings.append(f"feature_branch_delete_failed: {branch_err}")

    # Pass primary (not cwd-anchored ``repo``): by this point the linked
    # worktree may already be removed, so ``repo`` can be a deleted path and
    # ``canonical_workspace_root`` soft-fails — the archive sweep would pin
    # --workspace-root at the dead tree instead of the primary DB (R3).
    auto_reaped, auto_reap_err = _auto_reap_stale_rows(primary, task_ref)
    if auto_reaped:
        events.append("auto_reap")
    if auto_reap_err:
        warnings.append(f"auto_reap_failed: {auto_reap_err}")

    cleanup = _verify_cleanup_completion(
        primary,
        verify_target_worktree_path,
        verify_target_branch,
        branch_status,
        worktree_not_applicable=worktree_not_applicable,
        branch_not_applicable=branch_not_applicable,
    )
    if cleanup["cleanup_pending"]:
        warnings.extend(f"cleanup_pending: {reason}" for reason in cleanup["cleanup_pending_reasons"])

    receipt: dict[str, Any] = {
        "ok": not cleanup["cleanup_pending"],
        "command": "task-finish",
        "task_ref": task_ref,
        "finish_status": cleanup["finish_status"],
        "cleanup_pending": cleanup["cleanup_pending"],
        "retryable": cleanup["retryable"],
        "cleanup": cleanup,
        "target_worktree_path": target_worktree_path,
        "worktree_status": worktree_status,
        "target_branch": target_branch,
        "branch_status": branch_status,
        "branch_tip": branch_tip,
        "planning_custody": _PLANNING_CUSTODY.get(),
        "open_lanes": open_lanes,
        "reaped_lanes": reaped_lanes,
        "lane_close": lane_close_report,
        "events": events,
        "warnings": warnings,
        "checklist_sync": checklist_sync,
        "auto_reaped": auto_reaped,
        "active_guard": active_guard,
        "agent_errors_replay": agent_errors_replay,
        "terminal_guard_replay": terminal_guard_replay,
        "stale_dev_temp_reap": stale_dev_temp_reap,
    }
    if cleanup["cleanup_pending"]:
        receipt["error"] = "cleanup_incomplete"

    # implementation note S2: request singleton codemap reindex for the finishing
    # HEAD SHA and spawn one detached runner. Never blocks teardown and
    # never flips ok — codemap problems are at most a receipt note.
    # Pass primary (not cwd-anchored ``repo``): by this point the linked
    # worktree may already be removed, so ``repo`` can be a deleted path
    # and the queue write would silently no-op as handoff_db_missing.
    finish_sha = resolver.head_sha(primary) or resolver.head_sha(repo) or ""
    _note_codemap_reindex_on_receipt(receipt, primary, finish_sha)

    if not args.emit_json:
        sync_summary = f"sync={'ok' if checklist_sync.get('ok') else 'warn'} ticked={checklist_sync.get('ticked', 0)}"
        sys.stderr.write(
            f"task-finish: task_ref={task_ref} archived "
            f"worktree={worktree_status} branch={branch_status} "
            f"finish={cleanup['finish_status']} "
            f"{sync_summary}"
            + (" branch kept: identity unrecorded" if branch_status == "skipped_identity_unrecorded" else "")
            + (f" warnings={len(warnings)}" if warnings else "")
            + "\n"
        )

    _common.emit(receipt)
    return 2 if cleanup["cleanup_pending"] else 0
