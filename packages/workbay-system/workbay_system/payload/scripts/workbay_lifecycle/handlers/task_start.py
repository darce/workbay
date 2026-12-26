"""Mutating ``task-start`` subcommand (internal).

Creates a conforming feature branch from a supplied task ref. The first
sub-slice (3.2) covers ``MODE=here`` — the branch is created in the
current repo and HEAD is moved to it. ``MODE=worktree`` (implementation note.3) and
linked-worktree reuse (implementation note.4) extend this body.

Receipt schema follows the documented §JSON Receipt Schema for the
git-first lifecycle primitives, plus the task-start additive fields
``mode`` / ``created_branch`` / ``reused_worktree`` / ``plan_path``.
"""

from __future__ import annotations

import argparse
import dataclasses
import datetime as _dt
import fcntl
import hashlib
import json
import os
import re
import shlex
import shutil
import subprocess
import sys
import uuid
from collections.abc import Iterable, Mapping
from contextlib import contextmanager
from pathlib import Path
from typing import Any, Literal

import projection
import projection_queue
import resolver
import uv_provisioning

from . import _common, project_events_replay
from .plan_baseline import build_acceptance_next_command, evaluate_plan_baseline

_VALID_MODES = ("worktree", "here", "auto", "claim")

# [REF-19]-style single-sourcing of the branch grammar: prefer the protocol
# module the commit guard loads; fall back to the lifecycle resolver mirror so
# a consumer bootstrap without workbay_protocol still refuses the same set.
try:
    from workbay_protocol.branch_naming import (  # noqa: PLC0415
        TASK_REF_RE as _BRANCH_GRAMMAR_RE,
    )
except Exception:  # pragma: no cover - bootstrap / plain-python path
    _BRANCH_GRAMMAR_RE = resolver._TASK_REF_RE  # type: ignore[attr-defined]


# Bounded foreground reclaim at task-start (RES-07): keep the wall-clock and
# entry budgets small so a huge orphan spool cannot stall every procurement.
_TASK_START_DRAIN_MAX_ENTRIES = 50
_TASK_START_DRAIN_MAX_SECONDS = 5.0

# Pure-skip reasons that deliberately suppress the projection write path.
# Enumerated from every skipped_reason drain_spool can emit (see
# project_events_replay.drain_spool / _drain):
#   projection_breaker_open  — retry-storm breaker open; forbids project writes
#   projection_replay_locked — another drain holds the lock; no reclaim work
#   handoff_cli_unreachable  — mid-drain abort (may have partial reclaim)
#   dead_letter_sink_full    — mid-drain abort (may have partial reclaim)
#   max_entries_exhausted    — budget stop (typically drained > 0)
#   max_seconds_exceeded     — time stop (typically drained > 0)
#   None                     — completed / empty claim / no skip
# Only the first two are pure pre-reclaim suppressions of projection work.
# Unreadable counters on those paths must still be *reported* on both
# surfaces, but must not re-authorize project_state_sync (REVF-SPOOL2-01).
_PROJECTION_SUPPRESSING_SKIP_REASONS = frozenset(
    {
        "projection_breaker_open",
        "projection_replay_locked",
    }
)


def _draining_snapshot_is_orphan(path: Path) -> bool:
    """True when a ``.draining.<pid>-<ts>`` claim is dead or unparseable.

    Delegates to ``projection_queue.draining_snapshot_is_orphan`` so status,
    doctor, and task-start share one pid-aware definition (OBS-08).
    """
    return projection_queue.draining_snapshot_is_orphan(path)


def _has_orphaned_draining_claim(repo: Path) -> bool:
    """Pid-aware orphan probe (aligned with spool_health.has_orphan_draining)."""
    return projection_queue.has_orphaned_draining_claim(repo)


def _format_drain_error(exc: Exception) -> str:
    """Build a single-token drain_failed= value (type + sanitized message).

    The pending line is space-delimited ``key=value`` fields. Return exactly
    one token: collapse every whitespace run to ``_``, replace ``=`` with
    ``:``, strip C0/C1 controls and zero-width characters (so ESC/NUL cannot
    reposition a terminal cursor), then cap at 120 chars. A hostile message
    cannot inject fields or wrap/recolor the stderr line (OBS-08, TEST-06).
    """
    exc_type = type(exc).__name__
    # Never-raise: a hostile __str__ must not escape the drain handler's
    # except Exception arm and abort task-start (R5C-SANITIZER-RERAISES-...).
    try:
        message = str(exc)
    except Exception:
        message = ""
    if message:
        value = f"{exc_type}: {message}"
    else:
        value = exc_type
    # Single token: no spaces and no '=' (immune to positional and key=value
    # last-wins parsers of the space-delimited pending line).
    value = "_".join(value.split())
    value = value.replace("=", ":")
    # Strip C0 (U+0000–U+001F), DEL, C1 (U+0080–U+009F), and common
    # zero-width code points that survive str.split() but still affect a
    # terminal reading this stderr line (R5C-SANITIZER-PASSES-C0-...).
    value = "".join(
        ch
        for ch in value
        if not (
            ord(ch) < 0x20
            or ord(ch) == 0x7F
            or 0x80 <= ord(ch) <= 0x9F
            or ord(ch) in (0x200B, 0x200C, 0x200D, 0xFEFF)
        )
    )
    return value[:120]


def _parse_strict_count(value: object) -> tuple[int | None, bool]:
    """Type-strict non-negative drain counter parse.

    Accept only a real integer: ``isinstance(v, int) and not isinstance(v, bool)``
    and ``v >= 0``. Booleans are ``int`` subclasses and must be rejected.
    Strings, floats, lists, dicts, ``None``, and negatives are unparseable —
    never coerce via ``int()`` (which accepts ``"0"``, ``True``, ``2.7``, …).

    Returns ``(parsed, unparseable)``. On unparseable, ``parsed`` is ``None``
    (callers map that to drained=null+flag / remaining=null+flag — never a
    fabricated confident 0). Integer ``0`` is legal; there is no distinct int
    ``-0`` in Python (``-0 is 0``).
    """
    if isinstance(value, int) and not isinstance(value, bool) and value >= 0:
        return value, False
    return None, True


def _parse_strict_bool(value: object) -> tuple[bool | None, bool]:
    """Type-strict bool parse for the floor bit.

    Accept only a real ``bool`` (``True`` / ``False``). Integers, strings,
    lists, dicts, and ``None`` are unparseable — never coerce via ``bool()``
    (which maps ``0``/``""``/``[]``/``None`` to confident ``False`` and any
    non-empty string such as ``"false"`` to confident ``True``).

    Returns ``(parsed, unparseable)``. On unparseable, ``parsed`` is ``None``.
    """
    if isinstance(value, bool):
        return value, False
    return None, True


def _publish_drain_value(
    value: object,
    parse_completed: bool,
    *,
    unparseable: bool | None = None,
) -> object | None:
    """Publish a drain counter/bit only when a trustworthy value exists.

    Both the JSON receipt and the human stderr line must call this helper so
    they cannot disagree about confidence:

    * never-read (``parse_completed`` false) → ``None``
    * completed-unreadable (``unparseable`` true) → ``None``
    * completed-readable → ``value`` (may itself be ``None`` for optional
      fields such as ``skipped_reason`` with no skip)
    """
    if not parse_completed:
        return None
    if unparseable:
        return None
    return value


def _human_drained_token(
    drained_n: int | None,
    *,
    parse_completed: bool,
    unparseable: bool | None,
) -> str | None:
    """Human ``drained=`` token, or ``None`` to omit the field.

    Derives from the shared publisher so incomplete / unreadable magnitudes
    cannot diverge from the receipt. Completed-unreadable is special-cased
    only because the human grammar emits ``unknown`` where the publisher
    returns ``None`` (omit vs unknown).
    """
    if parse_completed and unparseable:
        # Completed determination — emit even under drain_failed= (L-05).
        return "unknown"
    published = _publish_drain_value(
        drained_n, parse_completed, unparseable=unparseable
    )
    if published is None:
        return None
    return str(published)


def _human_remaining_token(
    pending_remaining: int | None,
    *,
    parse_completed: bool,
    unparseable: bool | None,
    capped: bool | None,
    capped_parse_completed: bool,
    capped_unparseable: bool | None = None,
) -> str | None:
    """Human ``pending_remaining=`` token, or ``None`` to omit the field.

    Floor forms: ``N+`` only when the floor bit finished true; exact ``N`` only
    when it finished false. When the magnitude finished readable but the floor
    is unread or completed-unreadable, emit the decimal magnitude (rule b) and
    require the caller to pair it with ``pending_remaining_capped=unread`` or
    ``=unreadable`` so the line does not claim exact-or-floor. Magnitude
    derives from the shared publisher; floor forms layer on top.
    """
    if parse_completed and unparseable:
        return "unknown"
    published = _publish_drain_value(
        pending_remaining, parse_completed, unparseable=unparseable
    )
    if published is None:
        return None
    if (not capped_parse_completed) or capped_unparseable:
        # Third form: remaining known, floor unread/unreadable — magnitude
        # without N/N+ claim (companion capped=unread|unreadable on the line).
        return str(published)
    capped_pub = _publish_drain_value(
        capped, capped_parse_completed, unparseable=capped_unparseable
    )
    if capped_pub:
        return f"{published}+"
    return str(published)


def _human_floor_companion(
    *,
    remaining_parse_completed: bool,
    remaining_unparseable: bool | None,
    pending_remaining: int | None,
    capped_parse_completed: bool,
    capped_unparseable: bool | None,
) -> str | None:
    """Human ``pending_remaining_capped=`` companion, or ``None`` to omit.

    Emitted only for the third form (remaining readable, floor unread or
    completed-unreadable) so operators can tell magnitude-known/floor-unknown
    from honest exact ``N``. Tokens mirror the receipt's three-state floor
    pair: ``unread`` when the floor get never finished (capped_parse_completed
    false → receipt null/null); ``unreadable`` when the get completed but the
    value is not a real bool (receipt null/true). Never collapse those two.
    """
    if (
        not remaining_parse_completed
        or remaining_unparseable
        or pending_remaining is None
    ):
        return None
    if not capped_parse_completed:
        return "unread"
    if capped_unparseable:
        return "unreadable"
    return None


def _branch_matches_grammar(branch: str) -> bool:
    """True when ``branch`` matches the commit-guard feature grammar."""
    return bool(branch) and _BRANCH_GRAMMAR_RE.match(branch) is not None


def _auto_suffixed_task_ref(task_ref: str) -> str:
    """Return a digit-bearing auto-suffix form of ``task_ref`` (T12).

    The commit guard requires the feature branch's task_ref group to
    contain a digit. Refs like ``internal`` produce
    ``feature/maint-context-receipt-fixture`` (no digit) and fail at first
    commit. Appending ``-01`` yields a conforming branch while keeping the
    original prefix readable.
    """
    base = (task_ref or "").strip().upper()
    if not base:
        return base
    if any(ch.isdigit() for ch in base):
        # Already has a digit but still non-conforming (e.g. single segment
        # "X1"); append a second segment to satisfy the hyphen grammar.
        candidate = f"{base}-01"
        branch = resolver.format_branch_name(candidate)
        if branch and _branch_matches_grammar(branch):
            return candidate
        return f"{base}-task-01"
    return f"{base}-01"


class _ProductionHistoryUnavailable(RuntimeError):
    """An admitted procurement cannot proceed without its durable prepare."""


def _procurement_git(repo: Path, *args: str) -> str:
    result = _common.run_subprocess(["git", "-C", str(repo), *args])
    if result.returncode != 0:
        raise _ProductionHistoryUnavailable("production_history_unavailable: git probe failed")
    return result.stdout.strip()


class _ProductionOperationPending(_ProductionHistoryUnavailable):
    """An original task_start operation of the lane being started stays open."""

    def __init__(self, lane_id: str, operation_id: str, cause: str):
        super().__init__(
            f"production_history_unavailable: task_start operation {operation_id} pending on lane {lane_id} ({cause})"
        )


def _procurement_runtime(repo: Path):
    """One handoff runtime for journaling and recovery, honouring the state-dir override."""
    from workbay_handoff_mcp import RuntimeConfig

    return RuntimeConfig.for_repo(repo, state_dir=os.environ.get("WORKBAY_HANDOFF_STATE_DIR"))


def _procurement_locators(repo: Path, task_ref: str, branch: str) -> Path:
    """Directory of one lane's open task_start operation locators.

    A locator only names the retained root binding, admission and operation;
    storage authenticates all of it. It is written under the fence before
    prepare and dropped once a settle lands, so startup needs no lane scan.
    """
    common = Path(_procurement_git(repo, "rev-parse", "--path-format=absolute", "--git-common-dir"))
    key = hashlib.sha256(json.dumps([task_ref, branch.removeprefix("refs/heads/")]).encode()).hexdigest()[:32]
    return common / "workbay-production" / "task-start" / key


def _write_locator(locator: Path, pointer: dict[str, Any]) -> None:
    locator.parent.mkdir(parents=True, exist_ok=True)
    staged = locator.with_suffix(".tmp")
    staged.write_text(json.dumps(pointer, sort_keys=True))
    os.replace(staged, locator)


def _drop_locator(locator: Path | None) -> None:
    if locator is not None:
        try:
            locator.unlink(missing_ok=True)
        except OSError:
            pass  # The next recovery re-reads the history and drops it.


def _procurement_history(production: Any, admission: dict[str, Any], *, historical: bool = False) -> dict[str, Any]:
    binding, admission_id = admission["binding"], admission["admission_id"]
    data = production.get_lane_production_history(binding, admission_id, historical=historical)["data"]
    if data["next_cursor"] is not None:
        following = production.get_lane_production_history(
            binding, admission_id, historical=historical, cursor=data["next_cursor"]
        )["data"]
        following["history"] = data["history"] + following["history"]
        data = following
    if data["truncated"] or data["has_more"]:
        raise _ProductionHistoryUnavailable("production_history_unavailable: procurement history truncated")
    return data


def _procurement_objects(repo: Path, request: Any) -> dict[str, Any]:
    """Read exact retained commit objects, including commits no longer at HEAD.

    The marker is allocated in prepare, before Git sees it. A match must also
    have the recorded parent and affected path. No projected task tip is used.
    """
    facts = request.facts
    marker = "WorkBay-Production-Operation: " + request.operation_id
    matches = _procurement_git(
        repo, "log", "--all", "--reflog", "--fixed-strings", "--grep=" + marker, "--format=%H"
    ).splitlines()
    matches = list(dict.fromkeys(matches))
    if not matches:
        artifact = None
        path = repo / facts["path"]
        if path.is_file():
            artifact = {"path": facts["path"], "sha256": hashlib.sha256(path.read_bytes()).hexdigest()}
        return {
            "outcome": "incomplete",
            "reason": "procurement_effect_incomplete",
            "commit_oid": None,
            "artifact": artifact,
            "affected_ref": facts["affected_ref"],
            "source_coverage": "unavailable",
        }
    if len(matches) != 1:
        raise _ProductionHistoryUnavailable("production_history_unavailable: ambiguous procurement objects")
    oid = matches[0]
    actual, parents, tree = _procurement_git(repo, "show", "-s", "--format=%H%n%P%n%T", oid).splitlines()
    message = _procurement_git(repo, "show", "-s", "--format=%B", oid)
    if marker not in message.splitlines() or parents.split() != [facts["expected_old_oid"]]:
        raise _ProductionHistoryUnavailable("production_history_unavailable: procurement object mismatch")
    entry = _procurement_git(repo, "ls-tree", oid, "--", facts["path"])
    mode, kind, blob_path = entry.split(" ", 2)
    blob, path = blob_path.split("\t", 1)
    if kind != "blob" or path != facts["path"]:
        raise _ProductionHistoryUnavailable("production_history_unavailable: procurement manifest mismatch")
    return {
        "outcome": "produced",
        "commit_oid": actual,
        "parent_oids": parents.split(),
        "tree_oid": tree,
        "affected_ref": facts["affected_ref"],
        "manifest": {path: {"blob_oid": blob, "mode": mode}},
        "raw_diff": _procurement_git(repo, "diff-tree", "--no-commit-id", "--no-abbrev", "-r", oid),
        "source_coverage": "unavailable",
    }


def _settle_procurement(
    production: Any, admission: dict[str, Any], repo: Path, request: Any, locator: Path | None = None
) -> bool:
    """An evidence failure retains the product, original open operation and locator."""
    try:
        facts = _procurement_objects(repo, request)
        history = _procurement_history(production, admission)
        production.record_production_settle(
            dataclasses.replace(
                request,
                binding=admission["binding"],
                expected_head=production.ProductionHead(**history["head"]),
                facts=facts,
            )
        )
        _drop_locator(locator)
        return facts["outcome"] == "produced"
    except Exception as exc:
        sys.stderr.write(f"task-start: production_history_unavailable: procurement pending ({type(exc).__name__})\n")
        return False


def _procurement_request(production: Any, payload: dict[str, Any]):
    return production.ProductionAppend(
        **{
            key: payload[key]
            for key in (
                "binding",
                "admission_id",
                "operation_id",
                "producer_kind",
                "producer_version",
                "writer_authority_ref",
                "facts",
            )
        },
        expected_head=production.ProductionHead(**payload["expected_head"]),
    )


def _procurement_admission(production: Any, task_ref: str, lane_id: str):
    # A legacy lane may predate contracts as well as admission. Use the public
    # contract reader's typed absence; never branch on an exception's prose.
    from workbay_handoff_mcp import lane_completion_recording as contracts

    try:
        contracts.load_contract(task_ref, lane_id)
    except contracts.ContractRefusal as exc:
        if exc.code == contracts.RefusalCode.CONTRACT_ABSENT:
            return None
        raise
    try:
        return production.get_lane_production_admission(task_ref=task_ref, lane_id=lane_id)["data"]
    except production.ProductionRefusal as exc:
        # A replaced lane (a root on a predecessor identity) holds; it is not legacy.
        if exc.code is production.RefusalCode.ADMISSION_ABSENT and not getattr(exc, "has_predecessor_admission", False):
            return None
        raise


def _reconcile_locator(production: Any, runtime: Any, repo: Path, pointer: dict[str, Any], locator: Path) -> None:
    # Read the pending set through the retained root binding: a stale current
    # binding (an ordinary task revision bump) must not hide or block it.
    history = _procurement_history(production, pointer, historical=True)
    rows = [r for r in history["history"] if r["operation_id"] == pointer["operation_id"]]
    prepared = [r["payload"] for r in rows if r["evidence_kind"] == "production_prepare"]
    if not prepared or any(r["evidence_kind"] == "production_settle" for r in rows):
        _drop_locator(locator)  # never prepared, or already settled
        return
    if prepared[0]["producer_kind"] != "task_start":
        raise _ProductionHistoryUnavailable("production_history_unavailable: foreign operation")
    # Settling is an append: only now authenticate the current binding.
    admission = production.get_lane_production_admission(task_ref=pointer["task_ref"], lane_id=pointer["lane_id"])[
        "data"
    ]
    if admission["admission_id"] != pointer["admission_id"]:
        raise _ProductionHistoryUnavailable("production_history_unavailable: admission replaced")
    if Path(admission["binding"]["identity"]["repository"]).resolve() != runtime.workspace_root.resolve():
        raise _ProductionHistoryUnavailable("production_history_unavailable: repository mismatch")
    request = _procurement_request(production, prepared[0])
    if _procurement_objects(repo, request)["outcome"] != "produced":
        raise _ProductionHistoryUnavailable("production_history_unavailable: procurement object missing")
    if not _settle_procurement(production, admission, repo, request, locator):
        raise _ProductionHistoryUnavailable("production_history_unavailable: settlement failed")


def _recover_task_start_production(repo: Path, task_ref: str, branch: str) -> None:
    """Reconcile the started lane's own interrupted operations before new product.

    Only this task/branch's locators are read; other lanes and lanes that never
    prepared are not looked up. Missing or ambiguous objects, or a binding that
    cannot settle, hold this lane and name the operation; no new ID is minted.
    """
    try:
        directory = _procurement_locators(repo, task_ref, branch)
        locators = sorted(directory.glob("*.json"))
    except Exception:
        return  # No readable locator: nothing is known to be pending (base path).
    for locator in locators:
        lane_id = "unknown"
        try:
            pointer = json.loads(locator.read_text())
            lane_id = pointer["lane_id"]
            runtime = _procurement_runtime(repo)
            if not runtime.db_path.is_file():
                raise _ProductionHistoryUnavailable("production_history_unavailable: journal absent")
            from workbay_handoff_mcp import configure_runtime
            from workbay_handoff_mcp import lane_completion_production as production

            configure_runtime(runtime)
            with (directory.parents[2] / "workbay-landing.lock").open("a") as handle:
                fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
                _reconcile_locator(production, runtime, repo, pointer, locator)
        except Exception as exc:
            if isinstance(exc, _ProductionHistoryUnavailable):
                cause = str(exc).removeprefix("production_history_unavailable: ")
            else:
                cause = getattr(getattr(exc, "code", None), "value", type(exc).__name__)
            raise _ProductionOperationPending(lane_id, locator.stem, cause) from exc


@contextmanager
def _procurement_production(repo: Path, task_ref: str, path: str, kind: str):
    """Journal admitted plan writes; legacy callers keep their existing shapes.

    Use the materializer's common-Git-directory mutation fence. The DB API
    never keeps a write transaction open across Git, file I/O or this flock.
    """
    try:
        runtime = _procurement_runtime(repo)
    except ImportError:
        yield {}
        return
    if not runtime.db_path.is_file():
        yield {}
        return
    try:
        from workbay_handoff_mcp import configure_runtime
        from workbay_handoff_mcp import lane_completion_production as production
        from workbay_handoff_mcp.lanes_recording import list_lanes, list_lanes_by_branch
    except ImportError:
        yield {}
        return
    configure_runtime(runtime)
    try:
        branch = _current_branch(repo)
        lanes, after_id = [], None
        while True:
            result = (
                list_lanes(task_ref=task_ref, limit=100, after_id=after_id)
                if kind == "draft_baseline"
                else list_lanes_by_branch(branch, task_ref=task_ref)
            )
            if not result["ok"]:
                raise _ProductionHistoryUnavailable("production_history_unavailable: lane lookup failed")
            lanes += result["data"]["lanes"]
            if kind != "draft_baseline" or not result["data"]["has_more"]:
                break
            # Keyset pages until exhausted: a long-lived task is not truncated.
            after_id = result["data"]["next_after_id"]
        if kind != "draft_baseline" and result["data"]["total_matching"] != len(lanes):
            raise _ProductionHistoryUnavailable("production_history_unavailable: lane lookup truncated")
        admissions = []
        for lane in lanes:
            admission = _procurement_admission(production, task_ref, lane["lane_id"])
            if admission is None:
                continue
            identity = admission["binding"]["identity"]
            if Path(identity["repository"]).resolve() != runtime.workspace_root.resolve():
                raise _ProductionHistoryUnavailable("production_history_unavailable: repository mismatch")
            admissions.append(admission)
        if not admissions:
            yield {}
            return
        if len(admissions) != 1:
            raise _ProductionHistoryUnavailable("production_history_unavailable: procurement lane ambiguous")
        admission = admissions[0]
        common = Path(_procurement_git(repo, "rev-parse", "--path-format=absolute", "--git-common-dir"))
        handle = (common / "workbay-landing.lock").open("a")
        try:
            fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BaseException:
            handle.close()
            raise
    except Exception as exc:
        raise _ProductionHistoryUnavailable("production_history_unavailable: procurement prepare refused") from exc
    with handle:
        try:
            # Authenticate again after acquiring the same fence as admission.
            admission = production.get_lane_production_admission(
                task_ref=task_ref, lane_id=admission["binding"]["identity"]["lane_id"]
            )["data"]
            identity = admission["binding"]["identity"]
            locators = _procurement_locators(repo, identity["task_ref"], identity["branch"])
            history = _procurement_history(production, admission)
            prepared = [
                r["payload"]
                for r in history["history"]
                if r["evidence_kind"] == "production_prepare"
                and r["payload"]["producer_kind"] == "task_start"
                and r["payload"]["facts"].get("kind") == kind
                and r["payload"]["facts"].get("path") == path
                and r["payload"]["facts"].get("affected_ref") == "refs/heads/" + branch
            ]
            settled = {
                r["operation_id"]: r["payload"] for r in history["history"] if r["evidence_kind"] == "production_settle"
            }
            if prepared:
                original = prepared[-1]
                request = _procurement_request(production, original)
                terminal = settled.get(request.operation_id)
                if terminal is None:
                    facts = _procurement_objects(repo, request)
                    if facts["outcome"] != "produced" or not _settle_procurement(
                        production, admission, repo, request, locators / (request.operation_id + ".json")
                    ):
                        raise _ProductionHistoryUnavailable("production_history_unavailable: procurement pending")
                elif terminal["facts"]["outcome"] != "produced":
                    raise _ProductionHistoryUnavailable("production_history_unavailable: prior procurement incomplete")
                yield {"replayed": True}
                return
            # Follow the existing host adapter's actor resolution, outside any
            # DB write transaction. Actor strings are not caller credentials.
            from workbay_handoff_mcp.shared_schema import _get_db_connection
            from workbay_handoff_mcp.shared_write_context import _resolve_write_actor

            with _get_db_connection() as conn:
                actor = _resolve_write_actor(conn, None, task_ref=task_ref)
            if not actor.agent or not actor.branch or not actor.commit_sha:
                raise _ProductionHistoryUnavailable("production_history_unavailable: host writer unresolved")
            request = production.ProductionAppend(
                binding=admission["binding"],
                admission_id=admission["admission_id"],
                operation_id=str(uuid.uuid4()),
                producer_kind="task_start",
                producer_version="1",
                writer_authority_ref="host-write-context:" + json.dumps(dataclasses.asdict(actor), sort_keys=True),
                expected_head=production.ProductionHead(**history["head"]),
                facts={
                    "kind": kind,
                    "path": path,
                    "affected_repository": str(repo.resolve()),
                    "affected_ref": "refs/heads/" + branch,
                    "expected_old_oid": _procurement_git(repo, "rev-parse", "HEAD"),
                    "expected_old_tree_oid": _procurement_git(repo, "rev-parse", "HEAD^{tree}"),
                },
            )
            locator = locators / (request.operation_id + ".json")
            _write_locator(
                locator,
                {
                    "task_ref": identity["task_ref"],
                    "lane_id": identity["lane_id"],
                    "admission_id": admission["admission_id"],
                    "binding": admission.get("root_binding", admission["binding"]),
                    "operation_id": request.operation_id,
                },
            )
            production.record_production_prepare(request)
        except Exception as exc:
            raise _ProductionHistoryUnavailable("production_history_unavailable: procurement prepare refused") from exc
        try:
            yield {"suffix": "\n\nWorkBay-Production-Operation: " + request.operation_id}
        except Exception:
            _settle_procurement(production, admission, repo, request, locator)
            raise
        else:
            _settle_procurement(production, admission, repo, request, locator)


def _record_draft_plan_baseline(
    repo: Path,
    *,
    task_ref: str,
    plan_path: str,
) -> tuple[bool, str | None]:
    """Commit a net-new untracked plan as the accepted baseline (T21).

    Mirrors plan-accept ``--local`` for the untracked-on-main case without
    requiring a planning-review pass: the draft *is* the baseline at start.
    Preconditions: canonical root, currently on main, dirty paths are empty
    or exactly the plan file. Returns ``(ok, error)``.
    """
    canonical = resolver.canonical_workspace_root(repo) or repo
    try:
        if repo.resolve() != canonical.resolve():
            return False, "draft_baseline_requires_canonical_root"
    except OSError:
        return False, "draft_baseline_requires_canonical_root"

    branch = _current_branch(repo)
    if branch != "main":
        return False, "draft_baseline_requires_main_checkout"

    # Only the plan path may be dirty/untracked ([CON-11]-safe: do not
    # silently stage unrelated operator work).
    porcelain = _common.run_subprocess(
        ["git", "-C", str(repo), "status", "--porcelain", "--untracked-files=all"]
    )
    if porcelain.returncode != 0:
        return False, "draft_baseline_git_status_failed"
    dirty: list[str] = []
    for line in (porcelain.stdout or "").splitlines():
        if len(line) < 4:
            continue
        path_part = line[3:].strip()
        if " -> " in path_part:
            path_part = path_part.split(" -> ", 1)[1].strip()
        dirty.append(path_part)
    if dirty and set(dirty) != {plan_path}:
        return False, "draft_baseline_requires_clean_tree"

    plan_file = repo / plan_path
    if not plan_file.is_file():
        return False, "draft_baseline_plan_missing"

    with _procurement_production(repo, task_ref, plan_path, "draft_baseline") as journal:
        if journal.get("replayed"):
            return True, None
        msg = f"docs({task_ref.lower()}): draft task plan baseline" + journal.get("suffix", "")
        staged = False
        for argv in (
            ["git", "-C", str(repo), "add", "--", plan_path],
            ["git", "-C", str(repo), "commit", "-q", "-m", msg, "--", plan_path],
        ):
            proc = _common.run_subprocess(argv)
            if proc.returncode != 0:
                err = (proc.stderr or proc.stdout or f"exit {proc.returncode}").strip()[
                    :300
                ]
                if staged:
                    # [RES-01] rollback: a successful ``git add`` followed by a
                    # failed commit must not leave the plan staged on main — the
                    # half-start would surprise the next status/commit on the
                    # primary checkout. Best-effort unstage; the file itself is
                    # untouched either way.
                    _common.run_subprocess(
                        ["git", "-C", str(repo), "reset", "-q", "--", plan_path]
                    )
                return False, f"draft_baseline_commit_failed: {err}"
            staged = True
        return True, None


def _utc_stamp() -> str:
    return _dt.datetime.now(_dt.timezone.utc).strftime("%Y%m%dT%H%M%SZ")


def _read_workspace_summary_view(repo: Path) -> _common.WorkspaceSummaryView:
    """Derive the workspace summary view from ``handoff.db``.

    The ambiguity guard reads the live ``handoff_state`` rows directly
    (read-only) on each call, so no rendered projection can go stale
    underneath it.

    A missing database yields ``shape="none"``. A failed probe yields
    ``shape="unreadable"``. An operator pin naming no live row raises
    :class:`_common.WorkspaceSummaryRenderError`.
    """
    return _common.derive_workspace_summary_view(repo)


def _read_active_state(repo: Path) -> dict[str, Any]:
    """Read the live ``active`` block for plan lookup.

    Returns the per-task payload only when the workspace summary
    resolves to ``shape="single"``; ``workspace_ambiguous`` and
    ``none`` both yield an empty dict so plan-path lookup degrades to
    "no active plan" rather than picking an arbitrary listed task.
    """
    view = _read_workspace_summary_view(repo)
    view.require_readable()
    if view.shape == "single" and isinstance(view.active, dict):
        return view.active
    return {}


def _emit_error(
    reason: str,
    *,
    task_ref: str | None = None,
    branch: str = "",
    events: list[str] | None = None,
    handoff_projection: str = "error",
    conflict_kind: str | None = None,
    conflict_category: str | None = None,
    plan_path: str | None = None,
    plan_baseline: dict[str, Any] | None = None,
    recovery_kind: str | None = None,
    safe_next_commands: list[dict[str, str]] | None = None,
    worktree_path: str = "",
    head: str = "",
    claimed_plan_id: str | None = None,
    probe_error: str | None = None,
    base_ref: str | None = None,
    base_sha: str | None = None,
    message: str | None = None,
) -> int:
    receipt: dict[str, Any] = {
        "ok": False,
        "command": "task-start",
        "task_ref": task_ref,
        "branch": branch,
        "worktree_path": worktree_path,
        "head": head,
        "handoff_projection": handoff_projection,
        "events": events if events is not None else [],
        "mode": "",
        "created_branch": False,
        "reused_worktree": False,
        "plan_path": plan_path,
        "claimed_plan_id": claimed_plan_id,
        "plan_baseline": plan_baseline,
        "recovery_kind": recovery_kind,
        "conflict_kind": conflict_kind,
        "conflict_category": conflict_category,
        "error": reason,
    }
    if safe_next_commands is not None:
        receipt["safe_next_commands"] = safe_next_commands
    if probe_error is not None:
        receipt["probe_error"] = probe_error
    if base_ref is not None:
        receipt["base_ref"] = base_ref
    if base_sha is not None:
        receipt["base_sha"] = base_sha
    if message is not None:
        receipt["message"] = message
    _common.emit(receipt)
    return 2


def _checkout_branch_here(
    repo: Path, branch: str, start_point: str | None = None
) -> bool:
    """Create+checkout ``branch`` in ``repo``. Returns True when created.

    ``start_point`` (a resolved commit id from ``--base``) makes the new
    branch start there instead of at the current HEAD. Switching to another
    tree then refuses rather than overwrite an ignored local file that the
    target tree tracks (``--no-overwrite-ignore``).
    """
    argv = ["git", "-C", str(repo), "checkout", "-q", "-b", branch]
    if start_point is not None:
        argv[5:5] = ["--no-overwrite-ignore"]
        argv.append(start_point)
    proc = _common.run_subprocess(argv)
    return proc.returncode == 0


_BASE_SHA_RE = re.compile(r"^(?:[0-9a-f]{40}|[0-9a-f]{64})$")
_BASE_GIT_TIMEOUT_SECONDS = 30.0


def _resolve_base_ref(repo: Path, base_ref: str) -> str | None:
    """Resolve ``--base <ref>`` to a commit id in ``repo`` (issue #96).

    ``repo`` is the checkout where the command was typed, so ``HEAD`` and
    ``HEAD~1`` mean that checkout's commits, not the primary's. Returns
    ``None`` when the ref is empty, starts with ``-`` (it would parse as a git
    option, so it never reaches git), does not name a commit, or git does not
    answer in time. The ``<ref>^{commit}`` form peels tags, and the ref
    travels as one argv item.
    """
    if not base_ref or base_ref.startswith("-"):
        return None
    proc = _common.run_subprocess(
        [
            "git",
            "-C",
            str(repo),
            "rev-parse",
            "--verify",
            "--quiet",
            f"{base_ref}^{{commit}}",
        ],
        timeout=_BASE_GIT_TIMEOUT_SECONDS,
    )
    if proc.returncode != 0:
        return None
    sha = (proc.stdout or "").strip()
    return sha if _BASE_SHA_RE.match(sha) else None


def _base_contained_in_branch(
    primary: Path, base_sha: str, branch: str
) -> tuple[bool | None, str]:
    """Is ``base_sha`` the head of ``branch`` or an ancestor of it?

    ``git merge-base --is-ancestor`` answers 0 (yes) or 1 (no). Any other
    exit, or a timeout, is no answer: ``(None, <git message>)``.
    """
    proc = _common.run_subprocess(
        [
            "git",
            "-C",
            str(primary),
            "merge-base",
            "--is-ancestor",
            base_sha,
            f"refs/heads/{branch}",
        ],
        timeout=_BASE_GIT_TIMEOUT_SECONDS,
    )
    if proc.returncode == 0:
        return True, ""
    if proc.returncode == 1:
        return False, ""
    detail = (proc.stderr or proc.stdout or "").strip()
    return None, detail or f"git merge-base exited {proc.returncode}"


def _base_contains_plan(repo: Path, base_sha: str, plan_path: str) -> bool:
    """True when the tree at ``base_sha`` holds ``plan_path`` at the selected content.

    The selected content is the plan file in the invoking checkout (or its
    ``HEAD`` blob when the file is absent there). Any git failure or timeout
    answers False, so the caller refuses rather than start a lane without
    its plan.
    """
    rel = plan_path.strip()
    if not rel:
        return False
    if (repo / rel).is_file():
        selected = _common.run_subprocess(
            ["git", "-C", str(repo), "hash-object", "--", rel],
            timeout=_BASE_GIT_TIMEOUT_SECONDS,
        )
    else:
        selected = _common.run_subprocess(
            ["git", "-C", str(repo), "rev-parse", "--verify", "--quiet", f"HEAD:{rel}"],
            timeout=_BASE_GIT_TIMEOUT_SECONDS,
        )
    pinned = _common.run_subprocess(
        ["git", "-C", str(repo), "rev-parse", "--verify", "--quiet", f"{base_sha}:{rel}"],
        timeout=_BASE_GIT_TIMEOUT_SECONDS,
    )
    if selected.returncode != 0 or pinned.returncode != 0:
        return False
    selected_blob = (selected.stdout or "").strip()
    return bool(selected_blob) and selected_blob == (pinned.stdout or "").strip()


def _current_branch(repo: Path) -> str:
    """Return the currently checked-out branch in ``repo`` or ''."""
    proc = _common.run_subprocess(["git", "-C", str(repo), "branch", "--show-current"])
    if proc.returncode != 0:
        return ""
    return (proc.stdout or "").strip()


def _rollback_branch_here(repo: Path, previous_branch: str, branch: str) -> None:
    """Best-effort teardown for a here-mode branch created earlier in this run.

    Mirrors ``_rollback_linked_worktree`` for ``MODE=here``: when uv sync
    fails after we created+checked-out the feature branch in the current
    repo, switch back to the prior branch (if known) and delete the new
    branch so the caller does not stay parked on a half-started lifecycle.
    """
    if previous_branch:
        _common.run_subprocess(
            ["git", "-C", str(repo), "checkout", "-q", previous_branch]
        )
    _common.run_subprocess(["git", "-C", str(repo), "branch", "-D", branch])


def _derive_worktree_path(
    primary: Path, task_ref: str, *, plan_id: str | None = None
) -> Path:
    """Sibling-of-primary convention: ``<primary>-<task-ref-lower>``.

    Mirrors the internal worktree layout already in use by this repo
    (``workbay`` + ``-internal-40``). Stays sibling-only
    so the linked worktree never nests inside the primary tree. When the
    task implements a numbered plan doc, a trailing ``-plan<NNNN>`` segment
    is appended so the worktree directory names the plan it implements
    (matching the branch suffix).
    """
    suffix = task_ref.lower()
    if plan_id:
        suffix = f"{suffix}-plan{plan_id.lower()}"
    return primary.parent / f"{primary.name}-{suffix}"


_PLAN_DOC_ID_RE = re.compile(r"(?:^|/)(\d{4})-[^/]+\.md$")


def _allocate_next_plan_id(repo: Path) -> str:
    """Return the next free four-digit plan id, ``max(<id>) + 1`` over **all
    refs and all linked worktrees** (and the working tree), per the canonical
    §Plan Id Allocation recipe (``docs/workbay/rules/planning-artifact-home.md``).

    A plan id is global across every branch: ``git log --all`` covers every ref
    (linked-worktree branches share the primary object store), and the
    working-tree glob additionally catches a plan present on disk but not yet
    committed. Picking ``max(main) + 1`` instead is how two concurrent branches
    collide (the 0053/0054 double-claim). Returns ``"0001"`` when the pipeline
    is empty.
    """
    ids: set[int] = set()
    proc = _common.run_subprocess(
        [
            "git",
            "-C",
            str(repo),
            "log",
            "--all",
            "--pretty=format:",
            "--name-only",
            "--",
            "docs/plans",
        ]
    )
    if proc.returncode == 0:
        for line in (proc.stdout or "").splitlines():
            match = _PLAN_DOC_ID_RE.search(line.strip())
            if match is not None:
                ids.add(int(match.group(1)))
    plans_dir = repo / "docs" / "plans"
    if plans_dir.is_dir():
        for entry in plans_dir.glob("*.md"):
            match = _PLAN_DOC_ID_RE.search(entry.name)
            if match is not None:
                ids.add(int(match.group(1)))
    next_id = (max(ids) + 1) if ids else 1
    return f"{next_id:04d}"


def _write_and_commit_plan_stub(
    worktree_path: Path,
    plan_id: str,
    task_ref: str,
    slug: str | None,
    objective: str,
) -> str | None:
    """Write + commit a ``# Plan <NNNN> — <title>`` stub onto the feature branch
    checked out at ``worktree_path``; return its repo-relative path.

    implementation note D1: the committed-but-unmerged doc *is* the id claim — it makes the
    freshly-allocated id visible to the all-refs allocation scan before any
    concurrent starter can re-pick it. Git/file failures return ``None``; an
    admitted lane refuses before writing if its production prepare cannot land.
    Evidence failure after the effect retains the product and reports pending
    history. Only the stub path is staged, so provisioning artifacts stay out.
    """
    doc_slug = (slug or task_ref).strip().lower()
    rel_path = f"docs/plans/{plan_id}-{doc_slug}.md"
    title = objective.strip() if objective and objective.strip() else task_ref
    target = worktree_path / "docs" / "plans" / f"{plan_id}-{doc_slug}.md"
    with _procurement_production(worktree_path, task_ref, rel_path, "plan_stub") as journal:
        if journal.get("replayed"):
            return rel_path
        try:
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_text(
                f"# Plan {plan_id} — {title}\n\n"
                f"<!-- Plan id {plan_id} claimed at worktree procurement for task "
                f"{task_ref} (`--plan-intent=yes`). The committed-but-unmerged doc "
                f"is the id claim; replace this stub with the real plan before "
                f"planning review. -->\n"
            )
        except OSError:
            return None
        add = _common.run_subprocess(
            ["git", "-C", str(worktree_path), "add", "--", rel_path]
        )
        if add.returncode != 0:
            return None
        commit = _common.run_subprocess(
            [
                "git",
                "-C",
                str(worktree_path),
                "commit",
                "-q",
                "-m",
                f"docs(plan): claim plan {plan_id} for {task_ref} at procurement" + journal.get("suffix", ""),
                "--",
                rel_path,
            ]
        )
        if commit.returncode != 0:
            return None
        return rel_path


def _is_registered_linked_worktree(primary: Path, worktree_path: Path) -> bool:
    """Return True when ``worktree_path`` is a git-linked worktree (not primary)."""
    primary_str = str(primary)
    candidate = str(worktree_path)
    for entry in resolver.linked_worktrees(primary):
        if entry.get("path") == candidate and candidate != primary_str:
            return True
    return False


def _find_linked_worktree_for_branch(primary: Path, branch: str) -> Path | None:
    """Return the path of the linked worktree owning ``branch``, or None.

    Skips the primary worktree itself so a checked-out branch on the
    main repo never masks a real linked worktree pickup.
    """
    primary_str = str(primary)
    for entry in resolver.linked_worktrees(primary):
        if entry.get("branch") == branch and entry.get("path") != primary_str:
            path = entry.get("path")
            if isinstance(path, str) and path:
                return Path(path)
    return None


_ConflictKind = Literal[
    "same_task_elsewhere",
    "branch_collision",
    "worktree_path_collision",
    "mode_here_implementation_conflict",
    "claim_existing_worktree",
]


@dataclasses.dataclass(frozen=True)
class _RealConflict:
    """Structured task-start refusal cause (internal).

    ``category`` partitions the kinds: ``"collision"`` for name clashes
    detectable from git/filesystem state alone (branch / worktree path),
    ``"policy"`` for worktree-singleton-class rules (same task already
    live elsewhere / MODE=here against another implementation primary),
    and ``"recoverable"`` (internal) for the claim path — the requested
    task's own branch already has an unowned linked worktree, which the
    caller can adopt via ``MODE=claim`` rather than being told to delete
    it. See ``docs/workbay/rules/development-workflow.md`` §Task-Start
    Identity Resolution.
    """

    kind: _ConflictKind
    category: Literal["collision", "policy", "recoverable"]
    message: str
    conflicting_task_ref: str | None = None
    conflicting_branch: str | None = None
    conflicting_path: str | None = None


def _existing_worktree_owner(
    live: Iterable[Mapping[str, Any]],
    *,
    task_ref: str,
    existing_path: Path,
) -> str | None:
    """Return the task_ref of a *different* live row claiming ``existing_path``.

    internal: an existing linked worktree on the requested branch
    is only a hard ``branch_collision`` when some other live task already
    owns that exact worktree path. Otherwise it is an unowned worktree
    the caller may claim. Ownership is decided purely by
    ``target_worktree_path`` equality so a stale branch label on the
    worktree never masks a genuine cross-task claim.
    """
    existing_str = str(existing_path)
    for row in live:
        if not isinstance(row, Mapping):
            continue
        row_ref = row.get("task_ref")
        if not isinstance(row_ref, str) or not row_ref or row_ref == task_ref:
            continue
        row_path = row.get("target_worktree_path")
        if isinstance(row_path, str) and row_path == existing_str:
            return row_ref
    return None


def _detect_real_conflict(
    repo: Path,
    *,
    primary: Path,
    task_ref: str,
    target_branch: str,
    mode: str,
    live_tasks: Iterable[Mapping[str, Any]],
    plan_id: str | None = None,
) -> _RealConflict | None:
    """Return the first real conflict that blocks this task-start, or None.

    This is the pure replacement for the pre-internal
    ``workspace_ambiguous`` veto. ``live_tasks`` enumerates the live
    rows from the workspace summary; the helper consults git
    (``_find_linked_worktree_for_branch``, ``git branch --list``,
    ``Path.exists``) for resource collisions and the live-row payload
    for policy conflicts. Order of checks (deterministic):

    1. ``same_task_elsewhere`` — task already claims a different worktree.
    2. ``mode_here_implementation_conflict`` — MODE=here against a
       primary attached to a different implementation task.
    3. ``branch_collision`` — target branch attached to another
       worktree, or present as a local branch on the primary.
    4. ``worktree_path_collision`` — sibling-of-primary derived path is
       already attached to another task / already exists.
    """
    primary_str = str(primary)
    live = [t for t in live_tasks if isinstance(t, Mapping)]

    # internal: probe for an existing linked worktree on the
    # requested ``target_branch`` once up-front. When the live row for
    # ``task_ref`` claims that same worktree path, the request is the
    # canonical "resume in own worktree" case — neither
    # ``same_task_elsewhere`` nor ``branch_collision`` should fire, so
    # the caller's downstream ``_find_linked_worktree_for_branch`` reuse
    # path can run.
    existing_branch_worktree = _find_linked_worktree_for_branch(primary, target_branch)

    for row in live:
        row_ref = row.get("task_ref")
        if row_ref != task_ref:
            continue
        row_path = row.get("target_worktree_path")
        if not (isinstance(row_path, str) and row_path):
            continue
        if row_path == primary_str:
            continue
        if (
            existing_branch_worktree is not None
            and Path(row_path) == existing_branch_worktree
        ):
            return None
        # Plan-suffix recompute may change ``target_branch`` while the live
        # row still points at a legacy linked worktree on the old branch
        # name. Any registered linked worktree at ``row_path`` is still the
        # canonical resume case for this task (internal).
        if _is_registered_linked_worktree(primary, Path(row_path)):
            return None
        return _RealConflict(
            kind="same_task_elsewhere",
            category="policy",
            conflicting_task_ref=task_ref,
            conflicting_path=row_path,
            message=(
                f"task_ref={task_ref!r} is already live at "
                f"worktree {row_path!r}; resume there or finish that "
                f"task before re-starting"
            ),
        )

    if mode == "here":
        current = _current_branch(primary)
        if current and current != target_branch:
            for row in live:
                row_path = row.get("target_worktree_path")
                row_branch = row.get("target_branch")
                row_ref = row.get("task_ref")
                if (
                    isinstance(row_path, str)
                    and row_path == primary_str
                    and isinstance(row_branch, str)
                    and row_branch != "main"
                    and row_branch != target_branch
                    and isinstance(row_ref, str)
                    and row_ref != task_ref
                ):
                    return _RealConflict(
                        kind="mode_here_implementation_conflict",
                        category="policy",
                        conflicting_task_ref=row_ref,
                        conflicting_branch=row_branch,
                        conflicting_path=primary_str,
                        message=(
                            f"MODE=here would overwrite primary checkout "
                            f"currently attached to live implementation "
                            f"task {row_ref!r} (branch={row_branch!r}); "
                            f"switch task or use MODE=worktree"
                        ),
                    )

    if existing_branch_worktree is not None:
        owner = _existing_worktree_owner(
            live, task_ref=task_ref, existing_path=existing_branch_worktree
        )
        if owner is not None:
            return _RealConflict(
                kind="branch_collision",
                category="collision",
                conflicting_task_ref=owner,
                conflicting_branch=target_branch,
                conflicting_path=str(existing_branch_worktree),
                message=(
                    f"target_branch={target_branch!r} is attached to "
                    f"worktree {str(existing_branch_worktree)!r}, owned by "
                    f"live task {owner!r}; finish that task or choose a "
                    f"different branch"
                ),
            )
        # internal: unowned existing worktree on the requested
        # branch is recoverable — the caller can adopt it via MODE=claim
        # instead of being told to delete a valid worktree.
        return _RealConflict(
            kind="claim_existing_worktree",
            category="recoverable",
            conflicting_branch=target_branch,
            conflicting_path=str(existing_branch_worktree),
            message=(
                f"target_branch={target_branch!r} already has an unowned "
                f"worktree at {str(existing_branch_worktree)!r}; claim it "
                f"with MODE=claim"
            ),
        )
    proc = _common.run_subprocess(
        ["git", "-C", str(primary), "branch", "--list", target_branch]
    )
    if proc.returncode == 0 and (proc.stdout or "").strip():
        return _RealConflict(
            kind="branch_collision",
            category="collision",
            conflicting_branch=target_branch,
            message=(
                f"target_branch={target_branch!r} already exists locally; "
                f"choose a different branch or delete the existing one"
            ),
        )

    if mode == "worktree":
        derived = _derive_worktree_path(primary, task_ref, plan_id=plan_id)
        if derived.exists():
            return _RealConflict(
                kind="worktree_path_collision",
                category="collision",
                conflicting_path=str(derived),
                message=(
                    f"derived worktree path {str(derived)!r} already exists; "
                    f"remove it or choose a different task slug"
                ),
            )

    return None


def _create_linked_worktree(
    primary: Path, target: Path, branch: str, start_point: str | None = None
) -> bool:
    """Run ``git worktree add -b <branch> <target> [<start_point>]``.

    ``start_point`` (a resolved commit id from ``--base``) makes the new
    branch start there instead of at the primary checkout HEAD.
    """
    argv = [
        "git",
        "-C",
        str(primary),
        "worktree",
        "add",
        "-q",
        "-b",
        branch,
        str(target),
    ]
    if start_point is not None:
        argv.append(start_point)
    proc = _common.run_subprocess(argv)
    return proc.returncode == 0


_BOOTSTRAP_MARKER = ".workbay-bootstrap.json"
_INSTALL_RECEIPT = ".workbay/install-receipt.json"
_SELFHOST_PAYLOAD = "packages/workbay-system/workbay_system/payload"
_LIFECYCLE_FRAGMENT = "Makefile.d/lifecycle.mk"
_DEFAULT_ADOPT_CMD = ("workbay-bootstrap", "adopt-worktree")


def _read_bootstrap_record(path: Path) -> dict[str, Any]:
    try:
        if not path.is_file():
            return {}
        payload = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return {}
    return payload if isinstance(payload, dict) else {}


def _package_install_record(root: Path) -> dict[str, Any]:
    """Use the install receipt when the marker does not declare a source."""
    record = _read_bootstrap_record(root / _BOOTSTRAP_MARKER)
    if record.get("source_kind") is None:
        record = _read_bootstrap_record(root / _INSTALL_RECEIPT)
    return record if record.get("source_kind") == "package" else {}


def _bootstrap_cli(worktree_path: Path | None) -> str | None:
    """Prefer the provisioned worktree CLI, then either installed entry point."""
    if worktree_path is not None:
        local_script = _common._venv_console_script(worktree_path, "workbay-bootstrap")
        if local_script is not None:
            return str(local_script)
    for name in ("workbay-bootstrap", "workbay"):
        if shutil.which(name) is not None:
            return name
    return None


def _adopt_overlay_command(*, worktree_path: Path | None = None) -> list[str]:
    """Resolve the bootstrap adopt command, overridable via ``WORKBAY_ADOPT_CMD``.

    Set ``WORKBAY_ADOPT_CMD`` to override the command, or to an empty string to
    disable adoption. Without an override, prefer a freshly provisioned
    worktree-local ``.venv`` ``workbay-bootstrap`` script when present, then
    ``workbay-bootstrap`` then ``workbay`` on PATH, else the bare
    ``_DEFAULT_ADOPT_CMD``. This keeps source checkouts on the same bootstrap
    code under review instead of adopting with a mismatched install.
    """
    raw = os.environ.get("WORKBAY_ADOPT_CMD")
    if raw is None:
        cli = _bootstrap_cli(worktree_path)
        if cli is None:
            return list(_DEFAULT_ADOPT_CMD)
        return [cli, "adopt-worktree"]
    return shlex.split(raw)


def _resolve_materialized_overlay_root(start: Path) -> tuple[Path | None, str | None]:
    """Find the nearest package install or marker with a materialized clone."""
    self_host = (start / _SELFHOST_PAYLOAD).is_dir()
    saw_marker = False
    for current in (start, *start.parents):
        has_marker = (current / _BOOTSTRAP_MARKER).is_file()
        saw_marker |= has_marker
        if _package_install_record(current):
            if not self_host:
                return current, "package_consumer"
            continue
        if has_marker and (current / ".workbay" / "remote").exists():
            return current, None
    return None, ("no_overlay_clone" if saw_marker else "no_overlay_marker")


def _package_adopt_args(primary: Path, worktree_path: Path) -> list[str]:
    return ["adopt-worktree", "--target", str(worktree_path), "--primary", str(primary), "--json"]


def _adopt_package_overlay(primary: Path, worktree_path: Path) -> dict[str, Any]:
    result: dict[str, Any] = {"adopted": False, "skipped": "package_consumer", "primary": str(primary)}
    use_default = "WORKBAY_ADOPT_CMD" not in os.environ
    try:
        if use_default:
            # Bootstrap adoption selects its source from the manifest. With
            # receipt-only provenance it could otherwise adopt a stale clone.
            if _read_bootstrap_record(primary / _BOOTSTRAP_MARKER).get("source_kind") != "package":
                return {**result, "reason": "package_manifest_missing"}
            cli = _bootstrap_cli(worktree_path)
            if cli is None:
                return {**result, "reason": "bootstrap_cli_missing"}
            cmd = [cli, *_package_adopt_args(primary, worktree_path)]
        else:
            override = _adopt_overlay_command(worktree_path=worktree_path)
            if not override:
                return {**result, "skipped": "disabled"}
            cmd = [*override, "--target", str(worktree_path)]
        proc = _common.run_subprocess(cmd, timeout=120)
    except (OSError, ValueError):
        return {**result, "reason": "overlay_adopt_failed"}

    result["exit"] = proc.returncode
    if proc.returncode != 0:
        reason = "bootstrap_cli_missing" if proc.returncode == 127 else "overlay_adopt_failed"
        return {**result, "reason": reason}
    if use_default:
        # The bootstrap CLI prints its receipt last, after any surface diagnostics.
        receipt_start = proc.stdout.rfind("\n{") + 1
        try:
            payload = json.loads(proc.stdout[receipt_start:])
        except ValueError:
            payload = None
        if (
            not isinstance(payload, dict)
            or payload.get("ok") is not True
            or payload.get("adopted") is not True
        ):
            return {**result, "reason": "overlay_adopt_failed"}
    return {**result, "adopted": True}


def _adopt_overlay(primary: Path, worktree_path: Path) -> dict[str, Any]:
    """Adopt through the bootstrap CLI and report package provisioning failures."""
    overlay_root, skip_reason = _resolve_materialized_overlay_root(primary)
    if skip_reason == "package_consumer" and overlay_root is not None:
        return _adopt_package_overlay(overlay_root, worktree_path)
    if skip_reason is not None:
        return {"adopted": False, "skipped": skip_reason}
    cmd = _adopt_overlay_command(worktree_path=worktree_path)
    if not cmd:
        return {"adopted": False, "skipped": "disabled"}
    proc = _common.run_subprocess([*cmd, "--target", str(worktree_path)], timeout=120)
    if proc.returncode == 0:
        return {"adopted": True, "skipped": None}
    return {"adopted": False, "skipped": f"exit_{proc.returncode}"}


def _missing_package_surfaces(primary: Path, overlay_root: Path, worktree: Path) -> list[str]:
    """Check required files and primary-provided generated and hook surfaces."""
    profile = _package_install_record(overlay_root).get("profile", "all")
    lifecycle_files = {"Makefile", _LIFECYCLE_FRAGMENT, "scripts/workbay_lifecycle/__main__.py"}
    required_files = lifecycle_files.copy() if profile != "minimal" else set()
    required_dirs = {"scripts/hooks/git"} if profile == "all" else set()
    for root in {primary, overlay_root}:
        required_files.update(
            path
            for path in lifecycle_files | {".codex/hooks.json"}
            if (root / path).is_file()
        )
        required_dirs.update(
            path
            for path in (".workbay/generated", ".github/hooks", "scripts/hooks/git")
            if (root / path).is_dir()
        )
    return sorted([
        *(path for path in required_files if not (worktree / path).is_file()),
        *(path for path in required_dirs if not (worktree / path).is_dir()),
    ])


_DEFAULT_BOOTSTRAP_SURFACES_CMD = ("workbay-bootstrap", "bootstrap-surfaces")
_DEFAULT_SELFHOST_SURFACES_TIMEOUT = 300.0


def _selfhost_surfaces_timeout() -> float:
    """Resolve the self-host surface bootstrap timeout from env, mirroring
    :func:`_worktree_bootstrap_timeout` (``WORKBAY_BOOTSTRAP_SURFACES_TIMEOUT``;
    falls back to the default on unset/empty/non-int)."""
    raw = os.environ.get("WORKBAY_BOOTSTRAP_SURFACES_TIMEOUT")
    if raw is None or raw == "":
        return _DEFAULT_SELFHOST_SURFACES_TIMEOUT
    try:
        return float(int(raw))
    except ValueError:
        return _DEFAULT_SELFHOST_SURFACES_TIMEOUT


def _bootstrap_surfaces_command(*, worktree_path: Path | None = None) -> list[str]:
    """Resolve the ``bootstrap-surfaces`` command, overridable via
    ``WORKBAY_BOOTSTRAP_SURFACES_CMD`` (empty string disables it).

    Mirrors :func:`_adopt_overlay_command`: prefer a freshly provisioned
    worktree-local ``.venv`` ``workbay-bootstrap`` console script (keeps source
    checkouts on the bootstrap code under review), else fall back to the
    installed ``workbay-bootstrap`` then ``workbay`` console script on PATH,
    else the bare ``_DEFAULT_BOOTSTRAP_SURFACES_CMD`` (git-only delivery has
    no per-session ``uvx`` distribution resolve).
    """
    raw = os.environ.get("WORKBAY_BOOTSTRAP_SURFACES_CMD")
    if raw is None:
        cli = _bootstrap_cli(worktree_path)
        if cli is None:
            return list(_DEFAULT_BOOTSTRAP_SURFACES_CMD)
        return [cli, "bootstrap-surfaces"]
    return shlex.split(raw)


def _selfhost_surfaces_receipt(
    proc: subprocess.CompletedProcess[str],
) -> dict[str, Any]:
    """Fold a ``bootstrap-surfaces --json`` subprocess into the additive
    ``selfhost_surfaces`` receipt. The subcommand's own ``ok``/``steps`` win
    when its JSON receipt parses; otherwise the exit code decides ``ok``."""
    ok = proc.returncode == 0
    steps: list[Any] = []
    try:
        payload = json.loads(proc.stdout)
    except (json.JSONDecodeError, ValueError):
        payload = None
    if isinstance(payload, dict):
        if isinstance(payload.get("steps"), list):
            steps = payload["steps"]
        if "ok" in payload:
            ok = bool(payload["ok"])
    return {
        "ran": True,
        "ok": ok,
        "skipped": None,
        "exit": proc.returncode,
        "steps": steps,
    }


def _maybe_run_selfhost_surfaces(
    mode: str,
    overlay_adopt: dict[str, Any],
    primary_root: Path,
    worktree_path: Path,
) -> dict[str, Any]:
    """Best-effort: emit agent surfaces locally for a self-host worktree.

    implementation note — gated on ``_adopt_overlay`` returning ``no_overlay_clone`` (the
    workbay monorepo self-host: tracked marker, no ``.workbay/remote`` clone),
    so the consumer adopt path is skipped and the linked worktree would inherit
    no effective plugin tree / prompts / Cursor surfaces. Runs ``bootstrap-
    surfaces`` against the new worktree. Command failures, including a missing
    CLI, remain best-effort; the caller reports a missing lifecycle surface and
    keeps git state.
    """
    if mode not in ("worktree", "claim") or worktree_path == primary_root:
        return {
            "ran": False,
            "ok": None,
            "skipped": "not_worktree",
            "exit": None,
            "steps": [],
        }
    if overlay_adopt.get("skipped") != "no_overlay_clone":
        return {
            "ran": False,
            "ok": None,
            "skipped": "not_self_host",
            "exit": None,
            "steps": [],
        }
    cmd = _bootstrap_surfaces_command(worktree_path=worktree_path)
    if not cmd:
        return {
            "ran": False,
            "ok": None,
            "skipped": "disabled",
            "exit": None,
            "steps": [],
        }
    proc = _common.run_subprocess(
        [
            *cmd,
            "--target",
            str(worktree_path),
            "--primary",
            str(primary_root),
            "--json",
        ],
        timeout=_selfhost_surfaces_timeout(),
    )
    return _selfhost_surfaces_receipt(proc)


_DEFAULT_WORKTREE_BOOTSTRAP_TIMEOUT = 600.0


def _worktree_bootstrap_command() -> str | None:
    """Resolve the post-provision bootstrap shell command from env."""
    raw = os.environ.get("WORKBAY_WORKTREE_BOOTSTRAP_CMD")
    if raw is None or raw == "":
        return None
    return raw


def _worktree_bootstrap_timeout() -> float:
    raw = os.environ.get("WORKBAY_WORKTREE_BOOTSTRAP_TIMEOUT")
    if raw is None or raw == "":
        return _DEFAULT_WORKTREE_BOOTSTRAP_TIMEOUT
    try:
        return float(int(raw))
    except ValueError:
        return _DEFAULT_WORKTREE_BOOTSTRAP_TIMEOUT


def _stream_captured_subprocess_output(proc: subprocess.CompletedProcess[str]) -> None:
    if proc.stdout:
        sys.stderr.write(proc.stdout)
        if not proc.stdout.endswith("\n"):
            sys.stderr.write("\n")
    if proc.stderr:
        sys.stderr.write(proc.stderr)
        if not proc.stderr.endswith("\n"):
            sys.stderr.write("\n")


def _run_worktree_bootstrap(worktree_path: Path, cmd: str) -> dict[str, Any]:
    """Best-effort: run a shell bootstrap command rooted at the worktree."""
    proc = _common.run_subprocess(
        ["sh", "-c", cmd],
        cwd=str(worktree_path),
        timeout=_worktree_bootstrap_timeout(),
    )
    _stream_captured_subprocess_output(proc)
    return {
        "ran": True,
        "ok": proc.returncode == 0,
        "skipped": None,
        "exit": proc.returncode,
    }


def _maybe_run_worktree_bootstrap(
    mode: str,
    primary_root: Path,
    worktree_path: Path,
) -> dict[str, Any]:
    if mode not in ("worktree", "claim") or worktree_path == primary_root:
        return {"ran": False, "ok": None, "skipped": "not_worktree", "exit": None}
    cmd = _worktree_bootstrap_command()
    if cmd is None:
        return {"ran": False, "ok": None, "skipped": "unset", "exit": None}
    return _run_worktree_bootstrap(worktree_path, cmd)


def _rollback_linked_worktree(primary: Path, target: Path, branch: str) -> None:
    """Best-effort teardown for a worktree created earlier in this run.

    Used when a downstream provisioning step (uv sync) fails so we do not
    leave a half-provisioned worktree behind. Failure-paths are silenced
    because a rollback that itself fails is a strictly worse outcome
    than the already-reported sync error.
    """
    _common.run_subprocess(
        ["git", "-C", str(primary), "worktree", "remove", "--force", str(target)]
    )
    _common.run_subprocess(["git", "-C", str(primary), "branch", "-D", branch])


_PLAN_REVISION_SUFFIX_RE = re.compile(r"-r(\d+)\.md$")


def _plan_revision_rank(path: Path) -> tuple[int, int, str]:
    """Sort key: ``-rN.md`` suffix wins over un-suffixed; higher N wins."""
    match = _PLAN_REVISION_SUFFIX_RE.search(path.name)
    if match is not None:
        return (1, int(match.group(1)), path.name)
    return (0, 0, path.name)


def _resolve_plan_glob(
    repo: Path, plan_glob: str, plan_revision: str | None
) -> tuple[str | None, str | None]:
    """Resolve ``--plan`` glob to a single repo-relative plan path.

    Returns ``(plan_path, error)``. ``plan_path`` is repo-relative, e.g.
    ``docs/plans/0099-multi-plan-demo-r2.md``. ``error`` is non-None on
    failure: ``plan_glob_no_match`` when the glob matches nothing, and
    ``plan_revision_not_in_glob`` when an explicit pin is not among the
    matches. When multiple files match, ``-rN.md`` suffix variants
    outrank the un-suffixed file and higher N wins.
    """
    matches = sorted(repo.glob(plan_glob), key=_plan_revision_rank)
    if not matches:
        return None, "plan_glob_no_match"
    if plan_revision:
        for match in matches:
            if match.name == plan_revision:
                return str(match.relative_to(repo)), None
        return None, "plan_revision_not_in_glob"
    return str(matches[-1].relative_to(repo)), None


_PLAN_GRAPH_TIMEOUT_SECONDS = 30.0


def _start_plan_graph(root: Path, task_ref: str, plan_path: str) -> dict[str, Any]:
    """Reach the optional provider in a bounded subprocess, never import it."""
    unknown: dict[str, Any] = {
        "outcome": "unknown",
        "reason": "plan_graph_unavailable",
        "manifest_path": str(root / "config" / "lane-orchestration" / f"{task_ref}.json"),
        "decomposition_digest": None,
    }
    adapter_detail = ""
    try:
        proc = _common.run_subprocess(
            [
                sys.executable,
                "-m",
                "workbay_orchestrator_mcp.orchestration.plan_graph",
                "--root",
                str(root),
                "--task",
                task_ref,
                "--plan",
                plan_path,
            ],
            cwd=str(root),
            timeout=_PLAN_GRAPH_TIMEOUT_SECONDS,
        )
        adapter_detail = f"rc={proc.returncode}: {proc.stderr[:300]}"
        # Providers may emit diagnostics before their final JSON receipt.
        result = json.loads(proc.stdout.strip().splitlines()[-1])
        if not isinstance(result, dict):
            raise ValueError("adapter receipt is not an object")
        outcome = result.get("outcome")
        success = outcome in {"generated", "matched", "drifted", "untracked"}
        success |= outcome == "skipped" and result.get("reason") == "no_decomposition"
        failed = outcome == "failed" and result.get("reason") in {
            "invalid_decomposition",
            "manifest_publication_failed",
        }
        if not isinstance(result.get("manifest_path"), str) or not result["manifest_path"]:
            raise ValueError("adapter receipt has no manifest_path")
        if "decomposition_digest" not in result:
            raise ValueError("adapter receipt has no decomposition_digest")
        digest = result.get("decomposition_digest")
        if outcome in {"generated", "matched", "drifted"} and (
            not isinstance(digest, str) or re.fullmatch(r"[0-9a-f]{64}", digest) is None
        ):
            raise ValueError("adapter receipt has no valid decomposition_digest")
        if not ((success and proc.returncode == 0) or failed):
            raise ValueError(f"adapter outcome unavailable (rc={proc.returncode}): {proc.stderr[:300]}")
        return result
    except Exception as exc:
        return {**unknown, "detail": f"{type(exc).__name__}: {exc}; {adapter_detail}"[:500]}


def _terminal_plan_cursor_disposition(root: Path, task_ref: str) -> dict[str, Any]:
    """Optional task-scoped dry run; failure belongs only to its own receipt."""
    try:
        from workbay_handoff_mcp import configure_runtime
        from workbay_handoff_mcp.import_export import expire_terminal_plan_cursors

        configure_runtime(_procurement_runtime(root))
        result = expire_terminal_plan_cursors(task_ref=task_ref)
        if not isinstance(result, dict) or not result:
            return {"ok": False, "reason": "empty_disposition_result"}
        return result
    except Exception as exc:
        return {
            "ok": False,
            "reason": "terminal_cursor_disposition_unavailable",
            "detail": f"{type(exc).__name__}: {exc}"[:500],
        }


def run(argv: list[str]) -> int:
    parser = argparse.ArgumentParser(prog="lifecycle task-start", add_help=True)
    parser.add_argument("--task", dest="task", default="")
    parser.add_argument("--objective", dest="objective", default="")
    parser.add_argument("--slug", dest="slug", default=None)
    parser.add_argument(
        "--mode",
        dest="mode",
        default="worktree",
        choices=_VALID_MODES,
    )
    parser.add_argument("--plan", dest="plan", default=None)
    parser.add_argument("--plan-revision", dest="plan_revision", default=None)
    # implementation note D1: opt-in plan-id claim at procurement. ``yes`` is the only
    # path that burns a plan id without an existing ``--plan``/live-row plan;
    # ``no`` (the default for noninteractive callers) keeps the bare
    # ``feature/<task-ref>`` branch so genuinely standalone audits never spend
    # an id.
    parser.add_argument(
        "--plan-intent",
        dest="plan_intent",
        choices=("yes", "no"),
        default="no",
    )
    parser.add_argument(
        "--auto-suffix",
        dest="auto_suffix",
        action="store_true",
        default=False,
        help=(
            "When the task ref would produce a branch the commit guard "
            "rejects, apply the suggested digit-bearing auto-suffix "
            "instead of refusing (T12)."
        ),
    )
    parser.add_argument(
        "--base",
        dest="base",
        default=None,
        help=(
            "Start the task branch at this ref (branch, tag or commit) "
            "instead of the primary checkout HEAD (issue #96)."
        ),
    )
    parser.add_argument("--json", dest="emit_json", action="store_true", default=False)
    args = parser.parse_args(argv)

    task_ref = (args.task or "").strip().upper()
    if not task_ref:
        return _emit_error("task_ref_required")
    # Every claim or retry command printed below carries the pinned commit id,
    # so following it never drops the operator's base (issue #96).
    base_arg = ""

    branch = resolver.format_branch_name(task_ref, slug=args.slug)
    if branch is None:
        return _emit_error("task_ref_required")

    repo = resolver.repo_root()
    if repo is None:
        return _emit_error("not_in_git_repo")

    # Issue #96: ``--base <ref>`` resolves once, in the checkout where the
    # command was typed (so ``HEAD`` means this checkout), before any write;
    # an unresolvable (or option-shaped) ref leaves no branch, worktree or
    # state row behind. Only the pinned commit id travels on to the primary.
    # Without ``--base`` the branch starts at HEAD exactly as before and the
    # receipt and printed commands gain nothing.
    base_ref: str | None = args.base
    base_sha: str | None = None
    if base_ref is not None:
        base_sha = _resolve_base_ref(repo, base_ref)
        if base_sha is None:
            return _emit_error(
                "base_ref_unresolved",
                task_ref=task_ref,
                branch=branch,
                base_ref=base_ref,
            )
        base_arg = f" BASE={base_sha}"

    # internal: ``--plan <glob>`` selects from possibly multiple
    # plan-revision files; lex-latest wins unless ``--plan-revision``
    # pins one. Resolution runs before any git/uv mutation so a failed
    # resolution never leaves a half-started worktree.
    plan_glob_path: str | None = None
    if args.plan:
        plan_glob_path, plan_error = _resolve_plan_glob(
            repo, args.plan, args.plan_revision
        )
        if plan_error is not None:
            return _emit_error(
                plan_error,
                task_ref=task_ref,
                branch=branch,
            )

    try:
        active_state = _read_active_state(repo)
    except _common.WorkspaceSummaryRenderError as exc:
        return _emit_error(str(exc), task_ref=task_ref, branch=branch, probe_error=exc.probe_error)
    plan_path_for_gate = plan_glob_path
    if (
        plan_path_for_gate is None
        and _common.snapshot_is_live(active_state)
        and active_state.get("task_ref") == task_ref
    ):
        active_plan_path = active_state.get("task_plan_path")
        if isinstance(active_plan_path, str):
            plan_path_for_gate = active_plan_path

    # internal: embed the implementing plan id (``plan<NNNN>``) as a
    # trailing branch/worktree segment once the plan path is resolved.
    # Recomputed here (not at the early `format_branch_name`) so the
    # baseline-gate error receipts, the conflict detector, the git
    # mutation and the projection all carry the plan-suffixed branch.
    # ``plan<NNNN>`` parses like a slug segment, so the task-ref resolver
    # is unaffected. No plan -> no suffix (unchanged behavior).
    plan_id = resolver.extract_plan_id(plan_path_for_gate)
    if plan_id:
        branch = resolver.format_branch_name(task_ref, slug=args.slug, plan_id=plan_id)

    # implementation note D1: when no plan is resolvable but the operator marked the task
    # plan-bound (``--plan-intent=yes``), claim the next free id *now* and name
    # branch+worktree ``-plan<NNNN>``. There is no accepted baseline to gate
    # against — the claim precedes the plan — so ``plan_path_for_gate`` stays
    # None and the baseline gate below is intentionally skipped.
    claimed_plan_id: str | None = None
    if plan_id is None and args.plan_intent == "yes":
        claimed_plan_id = _allocate_next_plan_id(repo)
        plan_id = claimed_plan_id
        branch = resolver.format_branch_name(task_ref, slug=args.slug, plan_id=plan_id)

    # implementation note [DBG-05]/[OBS-08]: the ``-plan<NNNN>`` segment is the numbered
    # ``docs/plans/`` convention. When strong evidence resolves the task as
    # numbered-plan-backed (a ``docs/plans/`` path came from ``PLAN=`` or the
    # live row's ``task_plan_path``) but that path carries no extractable
    # ``<NNNN>`` id, refuse rather than silently mint a segment-less
    # plan-backed branch — the invariant "never mint ``feature/<task-ref>``
    # for a task we know is numbered-plan-backed" is enforced here where the
    # plan context exists; the remedy names ``PLAN=`` with a correctly-numbered
    # plan doc ([AGT-08] — rejection is a spec). Tasks backed by an unnumbered
    # per-package ``docs/tasks/`` task-plan doc (a distinct, older convention
    # that never carried a ``-plan<NNNN>`` segment) and non-plan tasks (no
    # resolvable plan path) never reach this branch, so their bare
    # ``feature/<task-ref>`` stays valid.
    if (
        plan_path_for_gate is not None
        and "docs/plans/" in plan_path_for_gate
        and plan_id is None
    ):
        remedy = (
            f"make task-start TASK={task_ref} "
            "PLAN=docs/plans/<NNNN>-*.md"
            + base_arg
            + ' OBJECTIVE="..."'
        )
        return _emit_error(
            "plan_id_unresolved_for_plan_backed_task",
            task_ref=task_ref,
            branch=branch,
            plan_path=plan_path_for_gate,
            safe_next_commands=[
                {
                    "command": remedy,
                    "reason": "plan_id_unresolved_for_plan_backed_task",
                }
            ],
        )

    # Issue #96: an explicit base must already hold the selected plan. The
    # draft-baseline commit below lands on main, not on the pinned base, so a
    # lane started there would lack its plan; refuse before the draft commit,
    # the branch, the worktree and any projection. The base is never moved.
    if (
        base_sha is not None
        and plan_path_for_gate is not None
        and not _base_contains_plan(repo, base_sha, plan_path_for_gate)
    ):
        return _emit_error(
            "base_ref_missing_plan",
            task_ref=task_ref,
            branch=branch,
            plan_path=plan_path_for_gate,
            base_ref=base_ref,
            base_sha=base_sha,
            message=(
                f"base {base_ref!r} ({base_sha}) does not contain plan "
                f"{plan_path_for_gate!r} at its selected content; commit the "
                "plan first and use a base that contains it"
            ),
        )

    # Track draft-baseline side-effect for the success receipt (T21).
    draft_baseline_recorded = False
    pending_draft_baseline: tuple[str, dict[str, Any]] | None = None
    plan_baseline_receipt: dict[str, Any] | None = None
    events_prefix: list[str] = []

    # T12: validate the fully-resolved branch against the same grammar the
    # commit guard uses — refuse early with a suggested auto-suffix form
    # (or apply it when --auto-suffix is set) [REF-19]. Runs *before* the
    # draft-baseline commit so a grammar refusal never leaves a half-start
    # docs commit on main.
    if not _branch_matches_grammar(branch):
        suggested_ref = _auto_suffixed_task_ref(task_ref)
        suggested_branch = resolver.format_branch_name(
            suggested_ref, slug=args.slug, plan_id=plan_id
        )
        if (
            args.auto_suffix
            and suggested_branch
            and _branch_matches_grammar(suggested_branch)
        ):
            task_ref = suggested_ref
            branch = suggested_branch
            events_prefix.append("branch_auto_suffixed")
        else:
            return _emit_error(
                "branch_grammar_invalid",
                task_ref=task_ref,
                branch=branch,
                events=["branch_grammar_checked"],
                plan_path=plan_path_for_gate,
                recovery_kind="auto_suffix_task_ref",
                safe_next_commands=[
                    {
                        "command": (
                            f"make task-start TASK={suggested_ref}"
                            + (f" PLAN={args.plan}" if args.plan else "")
                            + base_arg
                            + ' OBJECTIVE="..."'
                        ),
                        "reason": "branch_grammar_invalid",
                    },
                    {
                        "command": (
                            f"make task-start TASK={task_ref}"
                            + " LIFECYCLE_ARGS=--auto-suffix"
                            + (f" PLAN={args.plan}" if args.plan else "")
                            + base_arg
                            + ' OBJECTIVE="..."'
                        ),
                        "reason": "branch_grammar_invalid_auto_suffix",
                    },
                ],
            )

    # The started lane's branch is final here, and no product exists yet: its
    # own interrupted procurement settles first, or this lane holds (named).
    try:
        _recover_task_start_production(repo, task_ref, branch)
    except _ProductionHistoryUnavailable as exc:
        return _emit_error(str(exc), task_ref=task_ref, branch=branch, recovery_kind="task_start_operation_pending")

    if plan_path_for_gate is not None:
        baseline = evaluate_plan_baseline(
            repo,
            task_ref=task_ref,
            task_plan_path=plan_path_for_gate,
            target_branch=_current_branch(repo) or "main",
        )
        baseline_receipt = baseline.to_dict()
        if plan_glob_path is not None:
            baseline_receipt["plan_path_source"] = "cli_plan_arg"
            if not (
                _common.snapshot_is_live(active_state)
                and active_state.get("task_ref") == task_ref
            ):
                baseline_receipt["identity_state"] = "task_row_missing"
        if baseline.baseline_status == "unknown":
            return _emit_error(
                baseline.reason or "plan_baseline_unknown",
                task_ref=task_ref,
                branch=branch,
                events=list(events_prefix) + ["plan_baseline_checked"],
                plan_path=plan_path_for_gate,
                plan_baseline=baseline_receipt,
            )
        if baseline.baseline_status != "accepted":
            # T21: commit a new draft once the singleton guard permits Git writes.
            if (
                baseline.plan_untracked_on_main
                and baseline.detail_reason == "untracked_draft_on_main"
            ):
                pending_draft_baseline = (plan_path_for_gate, baseline_receipt)
            elif baseline.acceptance_ready or baseline.plan_untracked_on_main:
                baseline_receipt["reason"] = "plan_baseline_missing"
                safe_next_commands = baseline_receipt.get("safe_next_commands") or []
                if safe_next_commands:
                    baseline_receipt["next_command"] = safe_next_commands[0]["command"]
                elif baseline.acceptance_ready:
                    baseline_receipt["next_command"] = build_acceptance_next_command(
                        task_ref
                    )
                error_reason = "plan_baseline_missing"
                return _emit_error(
                    error_reason,
                    task_ref=task_ref,
                    branch=branch,
                    events=list(events_prefix) + ["plan_baseline_checked"],
                    plan_path=plan_path_for_gate,
                    plan_baseline=baseline_receipt,
                )
            else:
                error_reason = baseline.reason or "plan_baseline_not_ready"
                return _emit_error(
                    error_reason,
                    task_ref=task_ref,
                    branch=branch,
                    events=list(events_prefix) + ["plan_baseline_checked"],
                    plan_path=plan_path_for_gate,
                    plan_baseline=baseline_receipt,
                )
        else:
            plan_baseline_receipt = baseline_receipt
            events_prefix.append("plan_baseline_checked")

    # internal: ``uv`` preflight runs before any state mutation
    # so an absent ``uv`` aborts cleanly without a half-created worktree.
    preflight = uv_provisioning.uv_preflight()
    if not preflight.ok:
        return _emit_error(
            f"uv_preflight_failed: {preflight.error}",
            task_ref=task_ref,
            branch=branch,
        )

    mode = args.mode
    if mode == "auto":
        # Auto resolves to worktree until a richer policy is needed.
        mode = "worktree"

    # Pre-mutation ambiguity guard (BR-internal + internal
    # rewrite for OQ2). Pinned discriminator (CTP-internal): a task is
    # planning/maintenance iff ``target_branch == "main"``; otherwise
    # it is implementation and subject to the worktree-singleton
    # invariant. ``task-start`` always derives ``feature/<task-ref>``,
    # so the *incoming* request is uniformly an implementation task.
    try:
        pre_view = _read_workspace_summary_view(repo)
        pre_view.require_readable()
    except _common.WorkspaceSummaryRenderError as exc:
        return _emit_error(str(exc), task_ref=task_ref, branch=branch, probe_error=exc.probe_error)
    refusal_reason: str | None = None
    conflict: _RealConflict | None = None
    if pre_view.shape == "single" and isinstance(pre_view.active, dict):
        active = pre_view.active
        active_task_ref = active.get("task_ref")
        if (
            isinstance(active_task_ref, str)
            and active_task_ref
            and active_task_ref != task_ref
            and _common.snapshot_is_live(active)
            and active.get("target_branch") != "main"
        ):
            # OQ2 case 3: implementation active, different implementation
            # requested → refuse (preserve worktree-singleton). OQ2 case 4
            # (planning/maintenance active, ``target_branch == "main"``)
            # falls through and is allowed: the new feature-branch
            # worktree is a sibling and never displaces the on-main row.
            refusal_reason = (
                f"requested task_ref={task_ref!r} disagrees with active "
                f"handoff snapshot {active_task_ref!r}"
            )
    elif pre_view.shape == "workspace_ambiguous":
        # internal: the pre-internal "uniformly refuse on unlisted" veto
        # is replaced by claim-aware ``_detect_real_conflict`` against
        # the workspace summary plus on-disk git state. Returning None
        # means an explicit fresh task with unclaimed target branch +
        # worktree path is allowed even if the workspace already lists
        # other live siblings (the internal motivating case).
        primary = resolver.canonical_workspace_root(repo) or repo
        conflict = _detect_real_conflict(
            repo,
            primary=primary,
            task_ref=task_ref,
            target_branch=branch,
            mode=mode,
            live_tasks=pre_view.tasks,
            plan_id=plan_id,
        )
        # internal: ``claim_existing_worktree`` is recoverable, not
        # a refusal — it is handled below by the claim recovery surface /
        # MODE=claim binding rather than the generic ambiguity veto.
        if conflict is not None and conflict.kind != "claim_existing_worktree":
            refusal_reason = conflict.message

    if refusal_reason is not None:
        decision_id = f"claude_workflow_ambiguity_resolved_task_start_{task_ref.replace('-', '_').lower()}_{_utc_stamp()}"
        if conflict is not None:
            rationale = (
                f"task-start refused: {refusal_reason}; "
                f"conflict.kind={conflict.kind} "
                f"conflict.category={conflict.category}"
            )
            if conflict.conflicting_task_ref is not None:
                rationale += f" conflicting_task_ref={conflict.conflicting_task_ref!r}"
            if conflict.conflicting_branch is not None:
                rationale += f" conflicting_branch={conflict.conflicting_branch!r}"
            if conflict.conflicting_path is not None:
                rationale += f" conflicting_path={conflict.conflicting_path!r}"
            rationale += "; no git mutation performed"
        else:
            rationale = (
                f"task-start refused: {refusal_reason}; no git mutation performed"
            )
        projection.project_decision(
            repo,
            decision_id=decision_id,
            rationale=rationale,
            session=decision_id,
            task_ref=task_ref,
        )
        return _emit_error(
            "task_ref_ambiguous",
            task_ref=task_ref,
            branch=branch,
            events=["ambiguity_resolved"],
            conflict_kind=conflict.kind if conflict is not None else None,
            conflict_category=conflict.category if conflict is not None else None,
        )

    # Issue #96: the linked worktree a reuse would adopt (worktree pickup or
    # MODE=claim) is looked up once; the same path is checked and adopted.
    reuse_primary = resolver.canonical_workspace_root(repo) or repo
    reuse_existing: Path | None = None
    if mode in ("worktree", "claim"):
        reuse_existing = _find_linked_worktree_for_branch(reuse_primary, branch)
    claim_offered = (
        conflict is not None
        and conflict.kind == "claim_existing_worktree"
        and mode != "claim"
    )

    # Issue #96: reusing an existing branch (linked worktree pickup, the
    # MODE=claim offer or MODE=claim itself) with ``--base`` is allowed only
    # when the base is already contained in that branch. Checked before any
    # claim command is printed and before the draft-baseline commit, so a
    # conflict changes nothing.
    if base_sha is not None and (claim_offered or reuse_existing is not None):
        contained, ancestry_error = _base_contained_in_branch(
            reuse_primary, base_sha, branch
        )
        if contained is None:
            return _emit_error(
                "base_ref_unresolved",
                task_ref=task_ref,
                branch=branch,
                base_ref=base_ref,
                base_sha=base_sha,
                message=ancestry_error,
            )
        if not contained:
            return _emit_error(
                "base_ref_conflict",
                task_ref=task_ref,
                branch=branch,
                base_ref=base_ref,
                base_sha=base_sha,
            )

    # internal: claim recovery surface. A claimable (unowned)
    # existing worktree for the requested branch is recoverable, not a
    # refusal — MODE=worktree/here returns a zero-mutation receipt naming
    # the supported MODE=claim follow-up; MODE=claim falls through to the
    # binding dispatch below.
    if claim_offered and conflict is not None:
        claim_command = f"make task-start TASK={task_ref} MODE=claim"
        if args.slug:
            claim_command += f" SLUG={args.slug}"
        if args.plan:
            claim_command += f" PLAN={args.plan}"
        claim_command += base_arg
        existing_path = conflict.conflicting_path or ""
        claim_head = (
            resolver.head_sha(Path(existing_path)) or "" if existing_path else ""
        )
        return _emit_error(
            "claimable_worktree_exists",
            task_ref=task_ref,
            branch=branch,
            events=["claim_recovery_offered"],
            handoff_projection="pending",
            conflict_kind=conflict.kind,
            conflict_category=conflict.category,
            recovery_kind="claim_existing_worktree",
            worktree_path=existing_path,
            head=claim_head,
            safe_next_commands=[
                {
                    "command": claim_command,
                    "reason": "claimable_worktree_exists",
                }
            ],
        )

    if pending_draft_baseline is not None:
        draft_path, baseline_receipt = pending_draft_baseline
        try:
            draft_ok, draft_err = _record_draft_plan_baseline(
                repo, task_ref=task_ref, plan_path=draft_path
            )
        except _ProductionHistoryUnavailable:
            return _emit_error("production_history_unavailable", task_ref=task_ref, branch=branch)
        if not draft_ok:
            baseline_receipt["reason"] = "plan_baseline_missing"
            baseline_receipt["draft_baseline_error"] = draft_err
            safe_next_commands = baseline_receipt.get("safe_next_commands") or []
            if safe_next_commands:
                baseline_receipt["next_command"] = safe_next_commands[0]["command"]
            return _emit_error(
                "plan_baseline_missing",
                task_ref=task_ref,
                branch=branch,
                events=events_prefix + ["plan_baseline_checked", "draft_baseline_failed"],
                plan_path=draft_path,
                plan_baseline=baseline_receipt,
            )
        draft_baseline_recorded = True
        events_prefix.extend(["draft_baseline_recorded", "plan_baseline_checked"])
        baseline_receipt.update(
            baseline_status="accepted",
            reason="draft_baseline_recorded",
            baseline_exists_on_main=True,
            plan_untracked_on_main=False,
            detail_reason="draft_baseline_recorded",
        )
        plan_baseline_receipt = baseline_receipt

    created_branch = True
    reused_worktree = False
    previous_branch = ""
    if mode == "here":
        previous_branch = _current_branch(repo)
        if not _checkout_branch_here(repo, branch, base_sha):
            if base_sha is not None:
                # Issue #96: e.g. an ignored local file the base tree tracks;
                # git refused, so the branch and the file are as they were.
                return _emit_error(
                    "branch_checkout_failed",
                    task_ref=task_ref,
                    branch=branch,
                    base_ref=base_ref,
                    base_sha=base_sha,
                )
            return _emit_error("branch_checkout_failed")
        worktree_path = repo
        head = resolver.head_sha(repo) or ""
    elif mode == "worktree":
        primary = reuse_primary
        existing = reuse_existing
        if existing is not None:
            worktree_path = existing
            created_branch = False
            reused_worktree = True
        else:
            worktree_path = _derive_worktree_path(primary, task_ref, plan_id=plan_id)
            if not _create_linked_worktree(primary, worktree_path, branch, base_sha):
                return _emit_error("worktree_create_failed")
        head = resolver.head_sha(worktree_path) or ""
    elif mode == "claim":
        # internal: bind a pre-existing unowned worktree for the
        # requested branch to the task row through the normal projection
        # path. No branch/worktree creation — the worktree is adopted
        # as-is. Owned-by-other is re-checked here so MODE=claim is safe
        # even outside the workspace_ambiguous shape that pre-filters it.
        primary = reuse_primary
        existing = reuse_existing
        if existing is None:
            return _emit_error(
                "claim_no_existing_worktree",
                task_ref=task_ref,
                branch=branch,
            )
        owner = _existing_worktree_owner(
            [t for t in pre_view.tasks if isinstance(t, Mapping)],
            task_ref=task_ref,
            existing_path=existing,
        )
        if owner is not None:
            return _emit_error(
                "task_ref_ambiguous",
                task_ref=task_ref,
                branch=branch,
                events=["ambiguity_resolved"],
                conflict_kind="branch_collision",
                conflict_category="collision",
            )
        worktree_path = existing
        created_branch = False
        reused_worktree = True
        head = resolver.head_sha(worktree_path) or ""
    else:
        return _emit_error(f"mode_not_implemented:{mode}")

    # implementation note D3b: workspace repos provision via a single ``uv sync`` from
    # the worktree root; legacy repos keep per-package sync + root editable
    # installs. Failure aborts and rolls back the linked worktree (when we
    # created it ourselves) so the state row is never written.
    sync_root = worktree_path if worktree_path.is_dir() else repo
    root_venv = uv_provisioning.provision_worktree_env(
        sync_root,
        override=uv_provisioning.sync_packages_override(),
        stream=sys.stderr,
    )
    if not root_venv.ok:
        if mode == "worktree" and created_branch and not reused_worktree:
            primary = resolver.canonical_workspace_root(repo) or repo
            _rollback_linked_worktree(primary, worktree_path, branch)
        elif mode == "here" and created_branch:
            _rollback_branch_here(repo, previous_branch, branch)
        if (
            "workspace uv sync" in root_venv.failure_reason
            or "per-package" in root_venv.failure_reason
        ):
            reason = "uv_sync_failed"
        else:
            reason = f"root_venv_provisioning_failed: {root_venv.failure_reason}"
        return _emit_error(reason, task_ref=task_ref, branch=branch)

    # Adopt the overlay before running any consumer post-provision hook.
    primary_root = resolver.canonical_workspace_root(repo) or repo
    if mode in ("worktree", "claim") and worktree_path != primary_root:
        overlay_adopt = _adopt_overlay(primary_root, worktree_path)
    else:
        overlay_adopt = {"adopted": False, "skipped": "not_worktree"}

    # implementation note: when adopt skipped because the primary self-hosts the overlay
    # (marker, no clone), emit the generated agent surfaces locally so the new
    # worktree carries /wb-review-slice et al. Runs before the optional consumer
    # bootstrap hook so surfaces exist before any npm-style post-provision step.
    selfhost_surfaces = _maybe_run_selfhost_surfaces(
        mode, overlay_adopt, primary_root, worktree_path
    )

    worktree_bootstrap = _maybe_run_worktree_bootstrap(
        mode, primary_root, worktree_path
    )

    # implementation note D1: when an id was claimed at procurement (``--plan-intent=yes``),
    # commit the ``# Plan <NNNN>`` stub onto the feature branch now so the claim
    # is durable. Runs after provisioning so only the stub is staged. HEAD moves,
    # so re-read it for the receipt + the state-sync commit_sha projection.
    claimed_plan_path: str | None = None
    if claimed_plan_id and mode in ("worktree", "here"):
        try:
            claimed_plan_path = _write_and_commit_plan_stub(
                worktree_path, claimed_plan_id, task_ref, args.slug, args.objective
            )
        except _ProductionHistoryUnavailable:
            return _emit_error(
                "production_history_unavailable", task_ref=task_ref, branch=branch, worktree_path=str(worktree_path)
            )
        if claimed_plan_path is not None:
            head = resolver.head_sha(worktree_path) or head

    plan_path = (
        active_state.get("task_plan_path")
        if _common.snapshot_is_live(active_state)
        else None
    )
    if not isinstance(plan_path, str):
        plan_path = None
    # implementation note: an explicit ``--plan`` glob always wins over the live
    # snapshot's task_plan_path so callers can re-anchor a task to a
    # specific plan revision without first mutating handoff state.
    if plan_glob_path is not None:
        plan_path = plan_glob_path
    # implementation note D1: the freshly committed claim stub is this task's plan path.
    if claimed_plan_path is not None:
        plan_path = claimed_plan_path

    plan_graph = None
    plan_cursor_disposition = None
    if plan_path is not None:
        plan_graph = _start_plan_graph(worktree_path, task_ref, plan_path)
        plan_cursor_disposition = _terminal_plan_cursor_disposition(worktree_path, task_ref)

    # Forward the objective so the first ``set`` for a brand-new task_ref can
    # INSERT the handoff_state row. Without it ``set_handoff_state`` rejects the
    # insert (objective required) yet the CLI still exits 0, so the projection
    # would report ``synced`` while no row ever lands (internal-* silent
    # no-op). ``args.objective`` defaults to "" — still a valid (empty)
    # objective for the insert, which beats leaving the task unrecorded.
    status = projection.project_state_sync(
        repo,
        task_ref=task_ref,
        target_branch=branch,
        target_worktree_path=str(worktree_path),
        task_plan_path=plan_path,
        objective=args.objective,
    )

    # Deterministic orphan reclaim: mid-drain kills leave `.draining.*`
    # snapshots that the opportunistic auto-drain may never re-claim.
    # task-start is the foreground reconciliation point; bounded and
    # never-raise for exceptions (RES-07/AGT-10) — drain failure degrades
    # to the actionable line below (OBS-08: surface drain_failed=...).
    # BaseException subclasses (KeyboardInterrupt / SystemExit) still
    # propagate so operator interrupts are not swallowed. Gate on the
    # pid-aware orphan probe so a LIVE concurrent drainer's claim does
    # not trigger a competing foreground drain_spool.
    drain_error: str | None = None
    # Counters/bits start as None — a confident 0/False is unreachable until
    # the conversion that produces it finishes. Outer except Exception must
    # not leave initializer zeros/falses that both surfaces would publish.
    drain_ran: bool | None = None
    drain_skipped_reason: str | None = None
    # True only after drain_result.get("skipped_reason") returns (A-08).
    skipped_reason_parse_completed = False
    # Tri-state twin of drained_unparseable for the skip field (A-08 / R4-07):
    # True when get completed but the value is not a usable reason (empty str
    # or non-string); False when completed with None (honest no-skip) or a
    # non-empty str; null when the get never finished.
    skipped_reason_unparseable: bool | None = None
    drain_attempted = False
    drained_n: int | None = None
    drained_unparseable: bool | None = None
    remaining_unparseable: bool | None = None
    # True only after the type-strict parse for that counter completes.
    # Mid-raise before a parse must not treat default locals as readable
    # counter values on either surface (stale-zero / silent-missing).
    drained_parse_completed = False
    remaining_parse_completed = False
    capped_parse_completed = False
    pending_remaining: int | None = None
    # None until the type-strict floor parse completes. Never initialize False:
    # False is a genuine exact-floor reading and must not be the default.
    pending_remaining_capped: bool | None = None
    pending_remaining_capped_unparseable: bool | None = None
    try:
        if _has_orphaned_draining_claim(repo):
            drain_attempted = True
            drain_result = project_events_replay.drain_spool(
                repo,
                max_entries=_TASK_START_DRAIN_MAX_ENTRIES,
                max_seconds=_TASK_START_DRAIN_MAX_SECONDS,
            )
            # "ran" means reclaim work happened (drained > 0), independent of
            # skipped_reason. Partial reclaims pair drained>0 WITH a stop
            # reason (max_entries_exhausted, max_seconds_exceeded, ...).
            # Zero-work skip paths (breaker open, lock held, empty claim)
            # leave drained=0 so ran stays false. Completed-unreadable
            # drained leaves ran None (tri-state; never fabricates false).
            skipped = drain_result.get("skipped_reason")
            if isinstance(skipped, str) and skipped:
                drain_skipped_reason = skipped
                skipped_reason_unparseable = False
            elif skipped is None:
                # Finished no-skip — honest null, not unreadable.
                drain_skipped_reason = None
                skipped_reason_unparseable = False
            else:
                # Empty string or non-string: completed read, unusable reason.
                drain_skipped_reason = None
                skipped_reason_unparseable = True
            skipped_reason_parse_completed = True
            # Type-strict counter parse (R1/R3): only real non-negative ints.
            # int() coercion of foreign types is forbidden — "0"/True/2.7 must
            # not look healthy. Locals are assigned only after conversion
            # finishes: _parse_strict_count returns int subclasses unchanged,
            # so int() still invokes dunders that can raise. Avoid `or` on
            # the subclass (that invokes __bool__ before int()).
            drained_parsed, drained_is_unparseable = _parse_strict_count(
                drain_result.get("drained")
            )
            if drained_is_unparseable:
                # Completed-unreadable: no trustworthy count (A-02). Do not
                # fabricate 0 — that is byte-identical to genuine zero.
                drained_n = None
                drained_unparseable = True
                drain_ran = None
            else:
                # drained_parsed is a non-neg int (possibly a subclass).
                drained_n = int(drained_parsed)  # type: ignore[arg-type]
                drained_unparseable = False
                drain_ran = drained_n > 0
            drained_parse_completed = True
            # Same type rule for pending_remaining (R2/R3). Unparseable leaves
            # remaining as None (null ≠ empty 0) and sets remaining_unparseable
            # so counters_unparseable + the recompute gate see both counters.
            # Normalise with int() symmetrically with drained so a hostile
            # int subclass cannot disagree between stderr and receipt.
            remaining_parsed, remaining_is_unparseable = _parse_strict_count(
                drain_result.get("pending_remaining")
            )
            if remaining_is_unparseable:
                pending_remaining = None
                remaining_unparseable = True
            else:
                pending_remaining = int(remaining_parsed)  # type: ignore[arg-type]
                remaining_unparseable = False
            remaining_parse_completed = True
            # Floor bit: type-strict bool only (REVA-R6-01). Real True/False
            # only — never bool()-coerce strings/ints/None. Still read when
            # remaining is unparseable so a get-raise can surface as
            # drain_failed=; human N+/exact use the bit only when remaining
            # itself is readable (see _human_remaining_token).
            capped_parsed, capped_is_unparseable = _parse_strict_bool(
                drain_result.get("pending_remaining_capped")
            )
            if capped_is_unparseable:
                pending_remaining_capped = None
                pending_remaining_capped_unparseable = True
            else:
                pending_remaining_capped = capped_parsed
                pending_remaining_capped_unparseable = False
            capped_parse_completed = True
    except Exception as exc:
        drain_error = _format_drain_error(exc)

    # Recompute only when drain work may have changed projection state or when
    # counter honesty is unknown: entries reclaimed (drained_n > 0), a mid-drain
    # raise, or unparseable drain counters (drained and/or pending_remaining).
    # Pure skips with honest zero counters (breaker open, lock held, empty
    # claim) must not re-run project_state_sync — that shells out and can
    # double-tick the retry-storm breaker / re-spool a duplicate state_sync
    # row. Unreadable counters still open recompute *except* when
    # skipped_reason is a deliberate projection-path suppression
    # (_PROJECTION_SUPPRESSING_SKIP_REASONS): an unreadable counter must not
    # override the breaker/lock and authorize the write they exist to stop
    # (REVF-SPOOL2-01). Counters stay reported on both surfaces either way.
    # Pure-skip leaves the pre-drain status untouched (CARD-15 / F2):
    # spool absence is not evidence the handoff row landed, so we never upgrade
    # pending→synced from local FS shape here.
    #
    # A-03 dual (round 5): three-valued monotone aggregate.
    #   True  — either per-counter flag IS True (determined fact; do not
    #           wait for the other counter). TRUE OR UNKNOWN = TRUE.
    #   False — both parses completed and both flags are False.
    #   None  — otherwise (partial finish with no determined True; never a
    #           confident False from an unfinished second counter).
    # Direct three-branch: _publish_drain_value's parse_completed gate cannot
    # express "true wins early" without discarding a determined True.
    #
    # Recompute note (REVD-R4-05): bool(None)==bool(False) keeps the recompute
    # gate closed for the partial-False→None sub-row. The True→None sub-row
    # (drained unreadable, remaining unread) would change bool(True)≠bool(None),
    # but every such mid-raise path also sets drain_error non-null, which opens
    # recompute independently. Monotone True on that row is correct for the
    # aggregate and still leaves recompute count unchanged.
    if (drained_unparseable is True) or (remaining_unparseable is True):
        counters_unparseable = True
    elif drained_parse_completed and remaining_parse_completed:
        counters_unparseable = False
    else:
        counters_unparseable = None
    unparseable_opens_recompute = (
        bool(counters_unparseable)
        and drain_skipped_reason not in _PROJECTION_SUPPRESSING_SKIP_REASONS
    )
    if drain_attempted and (
        (drained_n is not None and drained_n > 0)
        or drain_error is not None
        or unparseable_opens_recompute
    ):
        status = projection.project_state_sync(
            repo,
            task_ref=task_ref,
            target_branch=branch,
            target_worktree_path=str(worktree_path),
            task_plan_path=plan_path,
            objective=args.objective,
        )

    is_claim = mode == "claim"
    success_events = list(events_prefix)
    success_events.append("claimed_existing_worktree" if is_claim else "task_started")
    # Post-provision receipt always emits spool_drain (OBS-08) so --json
    # consumers can distinguish clean / skip / failed reclaim without reading
    # the human stderr line. Earlier refusal receipts omit the key.
    # Post-drain orphan probe is outside the drain try/except; guard it so a
    # raise here cannot abort task-start after the worktree exists (no receipt,
    # no telemetry). Degrade to unknown/None and still emit (RES-07).
    try:
        orphan_after: bool | None = _has_orphaned_draining_claim(repo)
    except Exception:
        orphan_after = None
    # Provisioning failures keep valid git state and the task binding so the
    # supplied recovery can repair this worktree in place.
    package_root = Path(overlay_adopt["primary"]) if "primary" in overlay_adopt else None
    missing_surfaces: list[str] = []
    if package_root is not None:
        missing_surfaces = _missing_package_surfaces(primary_root, package_root, worktree_path)
        if missing_surfaces:
            overlay_adopt["adopted"] = False
    elif (
        mode in ("worktree", "claim")
        and worktree_path != primary_root
        and (primary_root / _LIFECYCLE_FRAGMENT).is_file()
        and not (worktree_path / _LIFECYCLE_FRAGMENT).is_file()
    ):
        missing_surfaces = [_LIFECYCLE_FRAGMENT]
    provisioning_reason = overlay_adopt.get("reason")
    if provisioning_reason is None and missing_surfaces:
        provisioning_reason = "lifecycle_surfaces_missing"
    receipt = {
        "ok": provisioning_reason is None,
        "command": "task-start",
        "task_ref": task_ref,
        "branch": branch,
        "worktree_path": str(worktree_path),
        "head": head,
        "handoff_projection": status,
        "handoff_staging_root": str(resolver.canonical_workspace_root(repo) or repo),
        "events": success_events,
        "mode": mode,
        "created_branch": created_branch,
        "reused_worktree": reused_worktree,
        "plan_path": plan_path,
        # implementation note D1: additive — the four-digit plan id claimed at procurement
        # via ``--plan-intent=yes`` (``None`` when no id was claimed: a bare
        # task, or a plan resolved from ``--plan``/the live row).
        "claimed_plan_id": claimed_plan_id,
        "plan_baseline": plan_baseline_receipt,
        "draft_baseline_recorded": draft_baseline_recorded,
        "recovery_kind": "claim_existing_worktree" if is_claim else None,
        "conflict_kind": None,
        "conflict_category": None,
        # internal: additive — names the provisioned worktree-root
        # ``.venv`` when one was created (None when no packages required it).
        "root_venv_path": str(root_venv.venv_dir) if root_venv.created else None,
        # Package adoption also checks that the linked worktree has its required surfaces.
        "overlay_adopted": overlay_adopt["adopted"],
        "overlay_adopt": overlay_adopt,
        # implementation note: additive — self-host local surface bootstrap receipt
        # {ran, ok, skipped, exit, steps}; ran only on no_overlay_clone worktrees.
        "selfhost_surfaces": selfhost_surfaces,
        # implementation note S1: additive — post-provision bootstrap hook receipt.
        "worktree_bootstrap": worktree_bootstrap,
        "spool_drain": {
            # Publisher-gated keys (completion + unparseable flags, A-02):
            # ran, skipped_reason, skipped_reason_unparseable, drained,
            # pending_remaining, pending_remaining_capped,
            # pending_remaining_capped_unparseable, drained_unparseable,
            # pending_remaining_unparseable.
            # Direct assigns (own completion rule): failed (drain_error),
            # orphan_draining (post-drain probe), attempted (bool bookkeeping),
            # counters_unparseable (pre-reduced three-valued monotone aggregate).
            "ran": _publish_drain_value(
                drain_ran, drained_parse_completed, unparseable=drained_unparseable
            ),
            "failed": drain_error,
            "orphan_draining": orphan_after,
            # null + non-null failed after an attempt means unknown, not no-skip
            # (raise at the first drain_result.get can leave this unread).
            # A-08: skipped_reason_unparseable distinguishes never-read (null)
            # from finished-no-skip (false) and completed-unusable (true);
            # skipped_reason itself stays null for all three (L-09).
            "skipped_reason": _publish_drain_value(
                drain_skipped_reason, skipped_reason_parse_completed
            ),
            "skipped_reason_unparseable": _publish_drain_value(
                skipped_reason_unparseable, skipped_reason_parse_completed
            ),
            # Distinguish never-attempted / attempted-zero / reclaimed.
            "attempted": drain_attempted,
            "drained": _publish_drain_value(
                drained_n, drained_parse_completed, unparseable=drained_unparseable
            ),
            # Entries still parked after drain (including self-pid writebacks).
            # When remaining is readable but the floor bit is null, an exact
            # count means "count read, floor unknown" (contract A-01 pick).
            "pending_remaining": _publish_drain_value(
                pending_remaining,
                remaining_parse_completed,
                unparseable=remaining_unparseable,
            ),
            # Floor bit for pending_remaining (true → human N+; false → exact;
            # null → floor never finished or completed-unreadable). Machine-
            # readable twin of the human floor grammar so a floor of 5 and an
            # exact 5 are not byte-identical on the receipt.
            "pending_remaining_capped": _publish_drain_value(
                pending_remaining_capped,
                capped_parse_completed,
                unparseable=pending_remaining_capped_unparseable,
            ),
            "pending_remaining_capped_unparseable": _publish_drain_value(
                pending_remaining_capped_unparseable, capped_parse_completed
            ),
            # True when drained and/or pending_remaining failed the type-strict
            # non-negative-int rule — must not look like a healthy attempted-
            # zero drain (OBS-08). Monotone: True as soon as either per-counter
            # flag is True; False only when both parses completed readable;
            # null otherwise (A-03 dual).
            "counters_unparseable": counters_unparseable,
            # Per-counter attribution (REVD-SPOOL2-JSON-WHICH-COUNTER-AMBIGUOUS):
            # consumers must tell *which* counter was unreadable from the
            # receipt alone. Aggregate flag above stays "at least one".
            # null when that counter's parse never completed.
            "drained_unparseable": _publish_drain_value(
                drained_unparseable, drained_parse_completed
            ),
            "pending_remaining_unparseable": _publish_drain_value(
                remaining_unparseable, remaining_parse_completed
            ),
        },
    }
    # Issue #96: additive only when ``--base`` was given.
    if base_ref is not None:
        receipt["base_ref"] = base_ref
        receipt["base_sha"] = base_sha

    if plan_graph is not None:
        receipt["plan_graph"] = plan_graph
        receipt["plan_cursor_disposition"] = plan_cursor_disposition
        if plan_graph.get("outcome") == "failed":
            receipt["ok"] = False
            receipt["reason"] = plan_graph["reason"]

    if provisioning_reason is not None:
        if package_root is not None:
            recovery = shlex.join([
                _bootstrap_cli(worktree_path) or "workbay",
                *_package_adopt_args(package_root, worktree_path),
            ])
            if provisioning_reason == "package_manifest_missing":
                receipt["recovery_note"] = (
                    f"Restore {_BOOTSTRAP_MARKER} at the primary overlay from the pinned install first."
                )
            elif provisioning_reason == "bootstrap_cli_missing":
                receipt["recovery_note"] = "Install or activate the pinned WorkBay CLI first."
            elif provisioning_reason == "lifecycle_surfaces_missing":
                receipt["recovery_note"] = "Check for local path conflicts at the listed surfaces before retrying."
        else:
            profile = _read_bootstrap_record(primary_root / _BOOTSTRAP_MARKER).get("profile") or "all"
            recovery = shlex.join([
                "workbay", "install", "--target", str(worktree_path),
                "--source", "package", "--profile", str(profile),
            ])
        receipt.update(reason=provisioning_reason, recovery=recovery)
        if missing_surfaces:
            receipt["missing_surfaces"] = missing_surfaces

    if not args.emit_json:
        line = (
            f"task-start: task_ref={task_ref} branch={branch} mode={mode} "
            f"head={head[:12]} projection={status}"
        )
        # Depth/orphan/retain telemetry is gated on drain_attempted or
        # projection=pending — never on pending alone. A retain/skip that
        # leaves projection synced/spooled must still surface (R5-RETAIN-...).
        show_drain_telemetry = status == "pending" or drain_attempted
        if show_drain_telemetry:
            # OBS-08: bare projection=pending is silence-as-success; surface
            # depth, orphan distinction, and the drain command so an operator
            # can act without reading the spool by hand.
            # Depth probe is never-raise + capped: an OSError here must not
            # abort task-start after the worktree exists, and a huge spool
            # must not full-scan on the procurement path.
            depth_token = "unknown"
            try:
                depth_limit = project_events_replay.SPOOL_DEPTH_SUMMARY_LIMIT
                depth = project_events_replay.spool_depth(
                    repo, max_count=depth_limit + 1
                )
                if depth > depth_limit:
                    depth_token = f"{depth_limit}+"
                else:
                    depth_token = str(depth)
            except Exception:
                depth_token = "unknown"
            orphan = orphan_after
            retained = (
                pending_remaining is not None
                and pending_remaining > 0
                and drain_attempted
            )
            # Shared renderer with the receipt: helpers derive magnitude from
            # the publisher, then layer floor forms. Remaining known + floor
            # unread/unreadable emits the magnitude with a
            # capped=unread|unreadable companion (third form; rule b) instead
            # of omitting or claiming exact. remaining_display derives solely
            # from the token — never str(pending_remaining) (A-04).
            remaining_token = _human_remaining_token(
                pending_remaining,
                parse_completed=remaining_parse_completed,
                unparseable=remaining_unparseable,
                capped=pending_remaining_capped,
                capped_parse_completed=capped_parse_completed,
                capped_unparseable=pending_remaining_capped_unparseable,
            )
            floor_companion = _human_floor_companion(
                remaining_parse_completed=remaining_parse_completed,
                remaining_unparseable=remaining_unparseable,
                pending_remaining=pending_remaining,
                capped_parse_completed=capped_parse_completed,
                capped_unparseable=pending_remaining_capped_unparseable,
            )
            remaining_display = remaining_token
            floor_known = (
                capped_parse_completed and not pending_remaining_capped_unparseable
            )

            def _retained_prose() -> str:
                # A-04: prose may name a count only when the kv token states
                # it. Rule (b): when the magnitude finished readable, state
                # it even if the floor is unknown — do not withhold a value
                # a completed read determined. retained requires
                # pending_remaining > 0, which forces a readable remaining
                # parse, so third-form always supplies remaining_display
                # (C-04). An absent display is an invariant break, not a
                # withhold path.
                if remaining_display is None:
                    raise AssertionError(
                        "retained with no remaining_display violates "
                        "third-form invariant (C-04)"
                    )
                if floor_known:
                    return f"{remaining_display} entries retained"
                return f"{remaining_display} entries retained (floor unknown)"

            # Unreadable counters win the prose slot (REVE/REVD nuance pair):
            # the contract promises "spool counters unreadable". Orphan stays
            # visible via orphan_draining= always. Retained is NOT fully
            # carried by kv alone when unreadable wins: pending_remaining=
            # publishes the third-form magnitude when remaining finished
            # readable (rule b), but the retain *prose* would otherwise
            # vanish entirely (REVB-R6-03). Compose retain evidence alongside
            # the unreadable nuance rather than letting one slot suppress the
            # other. Probe failure (orphan is None) degrades to unknown, not
            # true/false, in the kv field only.
            if drain_attempted and counters_unparseable:
                nuance = "spool counters unreadable"
                if retained:
                    nuance = f"{nuance}; {_retained_prose()}"
            elif orphan is True:
                nuance = "a prior claim is orphaned"
            elif retained:
                nuance = _retained_prose()
            elif status == "pending":
                nuance = "queued, will reconcile"
            else:
                nuance = None
            if orphan is None:
                orphan_token = "unknown"
            else:
                orphan_token = str(orphan).lower()
            line += f" spool_depth={depth_token} orphan_draining={orphan_token}"
            # Counter tokens on the human line (R4 / REVF-SPOOL2-02).
            # Shared _human_* helpers derive from the publisher so this
            # surface cannot invent a confident token the receipt would null.
            # Completed unreadable determinations emit unknown even when a
            # later raise set drain_error (L-05). Incomplete parses stay
            # silent. Aggregate token is clean-path only (S-04): under
            # drain_failed= the omission carries no aggregate meaning; on
            # the clean path it is two-state (true / false) — null aggregate
            # only arises with incomplete parse, which always sets
            # drain_error and therefore leaves the clean path (REVE-R6-06).
            if drain_attempted:
                drained_token = _human_drained_token(
                    drained_n,
                    parse_completed=drained_parse_completed,
                    unparseable=drained_unparseable,
                )
                if drained_token is not None:
                    line += f" drained={drained_token}"
                if remaining_token is not None:
                    line += f" pending_remaining={remaining_token}"
                if floor_companion is not None:
                    line += f" pending_remaining_capped={floor_companion}"
                if drain_error is None:
                    if counters_unparseable is True:
                        line += " counters_unparseable=true"
                    elif counters_unparseable is False:
                        line += " counters_unparseable=false"
            # skipped_reason distinguishes breaker/lock/unreachable remediations
            # that otherwise collapse to the same retained prose (R5D-SKIPREASON-...).
            # Human surface mirrors the receipt's three rows with distinct
            # tokens: usable reason → skipped_reason=<token>; completed-
            # unusable → skipped_reason=unreadable; never-read after an
            # attempt → skipped_reason=unread; honest no-skip omits the field
            # (C-02 / REVB-R6-01 / REVE-R6-07). Do not collapse the two
            # degraded arms back to a single unknown.
            if drain_skipped_reason:
                line += f" skipped_reason={drain_skipped_reason}"
            elif drain_attempted and skipped_reason_unparseable is True:
                line += " skipped_reason=unreadable"
            elif drain_attempted and not skipped_reason_parse_completed:
                line += " skipped_reason=unread"
            # All structured kv fields before any prose segment (R5C-PENDING-LINE-...).
            # drain_failed= is independent of projection status: a raise that
            # leaves status synced/spooled must still surface on the default
            # human path (OBS-08). Value is a single token (see _format_drain_error).
            if drain_error is not None:
                line += f" drain_failed={drain_error}"
            if nuance is not None:
                line += f"; {nuance}"
            # Breaker-open refuses replay; do not advise the refused command.
            # Gate on the skip tri-state: completed-unusable or never-read
            # after an attempt may encode a breaker-open stop — suppress
            # remediation rather than treating collapsed None as not-breaker.
            # Both degraded arms must stay in this expression (REVB-R6-01);
            # dropping either re-advises refused replay on that row.
            suppress_remediation = (
                drain_skipped_reason == "projection_breaker_open"
                or skipped_reason_unparseable is True
                or (drain_attempted and not skipped_reason_parse_completed)
            )
            if not suppress_remediation:
                line += "; run `make project-events-replay`"
        elif drain_error is not None:
            # Drain failed with no pending/attempted telemetry arm (e.g. sync
            # path that still raised before attempt bookkeeping). Keep the
            # failed token visible.
            line += f" drain_failed={drain_error}"
        if plan_graph is not None:
            line += f" plan_graph={plan_graph['outcome']}"
            if plan_graph.get("reason"):
                line += f" plan_graph_reason={plan_graph['reason']}"
        if provisioning_reason is not None:
            line += f" reason={provisioning_reason}"
            if missing_surfaces:
                line += f" missing_surfaces={','.join(missing_surfaces)}"
            if receipt.get("recovery_note"):
                line += f" {receipt['recovery_note']}"
            line += f" Run `{receipt['recovery']}`."
        sys.stderr.write(line + "\n")

    _common.emit(receipt)
    if plan_graph is not None and plan_graph.get("outcome") == "failed":
        return 5
    if provisioning_reason is not None:
        return 4 if provisioning_reason == "bootstrap_cli_missing" else 3
    return 0
