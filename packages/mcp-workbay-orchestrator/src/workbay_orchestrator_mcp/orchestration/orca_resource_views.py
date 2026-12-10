"""Replaceable Orca correlation reader and WorkBay connected viewer consumer.

WorkBay owns lifecycle state. Orca is an optional catalogue, never the producer
authority. A process/SSH job is never converted into an Orca Dispatch. This repo
does not contain the external Orca application viewer or its catalogue client;
its host must implement OrcaCatalogue and consume these bounded snapshots.
"""

from __future__ import annotations

import copy
import json
import math
import os
import posixpath
import sqlite3
import subprocess
import time
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Literal, Protocol

from workbay_protocol.resource_lifecycle import Correlation, OrcaIdentity, Owner, WorkBayIdentity

from . import resource_events


class OrcaCatalogue(Protocol):
    """Host-normalized actual records; each blocking lookup must have a timeout.

    The external host translates its real schema to id/run_id/task_id/status.
    None means no record; transport failures raise. No filesystem/command/API
    credentials are accepted by this adapter.
    """

    def run(self, run_id: str) -> Mapping[str, str | None] | None: ...

    def task(self, task_id: str) -> Mapping[str, str | None] | None: ...

    def dispatch(self, dispatch_id: str) -> Mapping[str, str | None] | None: ...


def orca_history(
    conn: sqlite3.Connection,
    *,
    owner: Owner,
    orca: OrcaIdentity,
    workbay: WorkBayIdentity | None = None,
    after_id: int = 0,
    limit: int = 25,
) -> dict:
    from workbay_handoff_mcp.lifecycle_resource_views import history

    # No fallback from a missing Orca filter to all owner events.
    if not any((orca.run, orca.task, orca.dispatch)):
        raise ValueError("explicit Orca identity required")
    return history(
        conn, owner=owner, correlation=Correlation(orca=orca, workbay=workbay), after_id=after_id, limit=limit
    )


def orca_task_view(
    conn: sqlite3.Connection,
    *,
    owner: Owner,
    orca: OrcaIdentity,
    workbay: WorkBayIdentity | None = None,
    catalogue: OrcaCatalogue | None = None,
    after_id: int = 0,
    limit: int = 25,
) -> dict:
    """Host consumer seam: current WorkBay task/lane, Orca joins, and history.

    Catalogue relationships are checked separately from event correlation. A
    ready Orca Task can have no Dispatch. No provider/process ledger is read.
    All current/history data remains available after the target disappears.
    """
    from workbay_handoff_mcp.lifecycle_resource_views import status

    page = orca_history(conn, owner=owner, orca=orca, workbay=workbay, after_id=after_id, limit=limit)
    latest = None
    if page.get("reason") != "resource_store_uninitialized":
        # Latest matching event must be independent of the requested history page.
        clauses, args = ["owner_repository=?"], [owner.repository]
        for identity, fields in (
            (orca, (("run", "orca_run"), ("task", "orca_task"), ("dispatch", "orca_dispatch"))),
            (workbay, (("task", "wb_task"), ("lane", "wb_lane"), ("pass_id", "wb_pass"), ("job", "wb_job"))),
        ):
            for name, column in fields:
                value = getattr(identity, name, None)
                if value is not None:
                    clauses.append(column + "=?")
                    args.append(value)
        row = conn.execute(
            "SELECT id FROM resource_events WHERE " + " AND ".join(clauses) + " ORDER BY id DESC LIMIT 1", args
        ).fetchone()
        latest = (
            resource_events.resource_history(conn, owner=owner, after_id=int(row[0]) - 1, limit=1)["events"][0]
            if row
            else None
        )
    correlation = (
        Correlation.model_validate(latest["payload"]["correlation"])
        if latest
        else Correlation(orca=orca, workbay=workbay)
    )
    wb = correlation.workbay
    current = status(conn, owner=owner, task_ref=wb.task, lane_id=wb.lane) if wb and wb.task else None
    result = {
        "connection": "connected",
        "knowledge": "observed" if latest else "unknown",
        "latest": latest,
        "workbay_status": current,
        "history": page,
        "catalogue": orca_join(correlation, catalogue=catalogue),
        "caller_identity": "unverified",
    }
    if page.get("reason") == "resource_store_uninitialized":
        result["reason"] = "resource_store_uninitialized"
    if len(json.dumps(result, ensure_ascii=True).encode()) > 262_144:
        raise ValueError("orca_view_response_too_large; request a smaller history page")
    return result


def orca_join(correlation: Correlation, *, catalogue: OrcaCatalogue | None = None) -> dict:
    """Verify supplied IDs against actual catalogue relationships, preserving null.

    Matching IDs in an event alone are correlation, not a verified join. Host
    lookup failures do not erase WorkBay history or imply a missing Dispatch.
    The returned join is an observation, never a native execution receipt.
    """
    ids = correlation.orca
    result = {
        "workbay": correlation.workbay.model_dump(mode="json") if correlation.workbay else None,
        "orca": ids.model_dump(mode="json") if ids else None,
        "join": "unknown",
        "catalogue_connection": "unknown",
        "join_scope": "orca_catalogue_only",
        "workbay_join": "unverified",
        "producer_join_proof": (
            correlation.verified_join.model_dump(mode="json") if correlation.verified_join else None
        ),
        "run": None,
        "task": None,
        "dispatch": None,
        "external_work_summary": "No Orca Dispatch is asserted by WorkBay correlation.",
        "caller_identity": "unverified",
    }
    if ids is None or not any((ids.run, ids.task, ids.dispatch)) or catalogue is None:
        result["reason"] = "orca_catalogue_unavailable" if catalogue is None else "orca_correlation_absent"
        return result
    try:
        records = {
            "run": catalogue.run(ids.run) if ids.run else None,
            "task": catalogue.task(ids.task) if ids.task else None,
            "dispatch": catalogue.dispatch(ids.dispatch) if ids.dispatch else None,
        }
    except (OSError, TimeoutError, ConnectionError):
        result.update(catalogue_connection="disconnected", reason="orca_catalogue_disconnected")
        return result
    result["catalogue_connection"] = "connected"
    for kind, record in records.items():
        expected = getattr(ids, kind)
        if expected is not None and (record is None or record.get("id") != expected):
            result.update(join="unresolved", reason="orca_record_missing_or_mismatched")
            return result
    task, dispatch = records["task"], records["dispatch"]
    if task is not None and ids.run is not None and task.get("run_id") != ids.run:
        result.update(join="contradictory", reason="orca_task_run_mismatch")
        return result
    if dispatch is not None and (
        (ids.task is not None and dispatch.get("task_id") != ids.task)
        or (ids.run is not None and dispatch.get("run_id") != ids.run)
    ):
        result.update(join="contradictory", reason="orca_dispatch_parent_mismatch")
        return result
    for kind, record in records.items():
        if record is not None:
            # Explicit allowlist; never copy arbitrary host payloads.
            result[kind] = {key: record.get(key) for key in ("id", "run_id", "task_id", "status")}
    result["join"] = "observed_catalogue_relationships"
    if ids.dispatch is None:
        result["external_work_summary"] = "External work summary; no Orca Dispatch supplied."
    else:
        result["external_work_summary"] = "Observed Orca catalogue relationships; WorkBay remains authoritative."
    return result


def refresh_resource_viewer(
    *,
    db_path: Path,
    owner: Owner,
    consumer: str,
    task_ref: str,
    lane_id: str | None = None,
    now: datetime | None = None,
) -> dict:
    """One bounded connected poll, with durable replay and fresh snapshot.

    Opens only the configured existing authority (mode=rw); a disconnected
    database is never silently replaced by an empty one. The caller's existing
    poll loop repeats this call. Up to 100 unfiltered owner events are projected
    per poll. Snapshot reads latest authority immediately, including backlog.
    """
    from workbay_handoff_mcp.lifecycle_resource_views import consume_page, existing_authority, snapshot

    try:
        with existing_authority(db_path) as conn:
            conn.execute("BEGIN IMMEDIATE")
            page = consume_page(conn, owner=owner, consumer=consumer)
            view = snapshot(conn, owner=owner, task_ref=task_ref, lane_id=lane_id, now=now)
        view["consumer"] = consumer
        view["replay"] = {"next_id": page["next_id"], "has_more": page["has_more"]}
        # Independent wall clock at the consumer, not an inferred commit clock.
        view["observed_at"] = datetime.now(UTC).isoformat()
        return view
    except (sqlite3.Error, OSError):
        return {
            "connection": "disconnected",
            "knowledge": "unknown",
            "reason": "resource_authority_unavailable",
            "consumer": consumer,
        }


def observe_rendered_synthetics(*, db_path: Path, owner: Owner, consumer: str, view: dict) -> list[dict]:
    """Record query/render observations only after the automatic sink succeeded.

    R3 timestamps remain producer supplied. Actual commit-to-sink wall time is
    measured separately by acceptance fixtures, never inferred from this table.
    """
    if view.get("connection") != "connected":
        return []
    receipts = []
    from workbay_handoff_mcp.lifecycle_resource_views import existing_authority

    with existing_authority(db_path) as conn:
        conn.execute("BEGIN IMMEDIATE")
        for record in view.get("history", []):
            payload = record["payload"]
            tag = payload.get("synthetic_tag")
            if tag:
                receipts.append(
                    resource_events.observe_synthetic_event(
                        conn,
                        owner=owner,
                        consumer=consumer,
                        tag=tag,
                        committed_at=datetime.fromisoformat(payload["durable_committed_at"].replace("Z", "+00:00")),
                        now=datetime.now(UTC),
                        connected=True,
                    )
                )
    return receipts


# --- REQUEST-20261107: best-effort release of a reclaimed path's Orca registration -----------
#
# WorkBay stays the lifecycle authority: a release runs only after WorkBay itself confirmed the
# worktree removal, it never changes that result, and every refusal keeps the registration.
# Orca's ``project setup-delete --force`` is not conditional on the setup's path or on terminal
# idleness, so a forced delete is issued only when the operator declares a host-authoritative
# atomic conditional-delete capability; otherwise the release is ``unavailable`` [SECD-05].

ORCA_RELEASE_ENVIRONMENT_ENV = "WORKBAY_ORCA_RELEASE_ENVIRONMENT"
ORCA_LOCAL_ENVIRONMENTS_ENV = "WORKBAY_ORCA_LOCAL_ENVIRONMENTS"
ORCA_CONDITIONAL_DELETE_ENV = "WORKBAY_ORCA_CONDITIONAL_DELETE"
ORCA_BIN_ENV = "WORKBAY_ORCA_BIN"
_ORCA_DEFAULT_TIMEOUT_S = 10.0
_TERMINAL_LOCATION_KEYS = ("cwd", "worktreePath", "path")


@dataclass(frozen=True)
class OrcaReleaseResult:
    """``released`` / ``absent`` / ``refused`` / ``unavailable`` with a typed reason."""

    status: Literal["released", "absent", "refused", "unavailable"]
    reason: str
    setup_id: str | None = None
    host: str | None = None
    path: str | None = None
    released_ids: tuple[str, ...] = ()


class OrcaReleaseCatalogue(Protocol):
    def release_path(self, host: str, path: str) -> OrcaReleaseResult: ...


class _OrcaUnavailable(Exception):
    def __init__(self, reason: str) -> None:
        super().__init__(reason)
        self.reason = reason


def _normal_absolute(value: object) -> str | None:
    """A normalized absolute POSIX path, or ``None`` for blank, relative or non-text values."""
    if not isinstance(value, str) or not value.strip() or "\x00" in value:
        return None
    if not posixpath.isabs(value):
        return None
    return posixpath.normpath(value)


def _under(location: str, root: str) -> bool:
    return location == root or location.startswith(root.rstrip("/") + "/")


def _truthy_env(name: str) -> bool:
    return os.environ.get(name, "").strip().casefold() in {"1", "true", "yes", "on"}


def _env_hosts(name: str) -> frozenset[str]:
    return frozenset(token.strip() for token in os.environ.get(name, "").split(",") if token.strip())


class CliOrcaCatalogue:
    """Reference ``orca`` CLI catalogue for path release; every call carries a bounded timeout.

    ``local_hosts`` names the Orca environments whose filesystem is this machine's. The default
    absence probe answers only for those hosts and is unknown for every other host, so a remote
    path is never declared missing from a local ``stat`` [SECD-05]. ``conditional_delete`` is the
    operator's declaration that the host's setup delete atomically re-checks the expected setup
    binding and terminal idleness at its mutation boundary; without it a release that passed
    every check returns ``unavailable`` / ``conditional_delete_unsupported``.
    """

    def __init__(
        self,
        *,
        orca_bin: str = "orca",
        timeout_s: float = _ORCA_DEFAULT_TIMEOUT_S,
        deadline: float | None = None,
        runner: Callable[..., subprocess.CompletedProcess[str]] | None = None,
        path_probe: Callable[[str, str], bool | None] | None = None,
        default_host: str | None = None,
        local_hosts: Iterable[str] = (),
        conditional_delete: bool = False,
    ) -> None:
        if not (isinstance(timeout_s, (int, float)) and math.isfinite(timeout_s) and timeout_s > 0):
            raise ValueError("timeout_s must be a positive finite number")
        self.orca_bin = orca_bin
        self.timeout_s = float(timeout_s)
        self.deadline = deadline
        self.runner = runner
        self.path_probe = path_probe
        self.default_host = default_host
        self.local_hosts = frozenset(host for host in local_hosts if isinstance(host, str) and host.strip())
        self.conditional_delete = conditional_delete is True

    # -- transport ---------------------------------------------------------------------------

    def _call_timeout(self) -> float:
        timeout = self.timeout_s
        if self.deadline is not None:
            timeout = min(timeout, self.deadline - time.monotonic())
        if timeout <= 0:
            raise _OrcaUnavailable("orca_deadline_exceeded")
        return float(timeout)

    def _orca(self, *args: str) -> object:
        timeout = self._call_timeout()
        argv = [self.orca_bin, *args]
        run = self.runner if self.runner is not None else subprocess.run
        try:
            proc = run(argv, capture_output=True, text=True, timeout=timeout, check=False)
        except subprocess.TimeoutExpired as exc:
            raise _OrcaUnavailable("orca_timeout") from exc
        except FileNotFoundError as exc:
            raise _OrcaUnavailable("orca_not_installed") from exc
        except (OSError, subprocess.SubprocessError) as exc:
            raise _OrcaUnavailable(f"orca_failed:{type(exc).__name__}") from exc
        if proc.returncode != 0:
            raise _OrcaUnavailable(f"orca_failed:rc={proc.returncode}")
        try:
            return json.loads(proc.stdout or "")
        except ValueError as exc:
            raise _OrcaUnavailable("orca_output_invalid") from exc

    # -- inventory ---------------------------------------------------------------------------

    def list_setups(self, host: str) -> list[dict[str, str]]:
        """Strictly parsed ``[{id, path}]``; any malformed record makes the inventory unknown."""
        raw = self._orca("project", "setups", "--environment", host, "--json")
        if not isinstance(raw, list):
            raise _OrcaUnavailable("orca_inventory_invalid")
        setups: list[dict[str, str]] = []
        seen: dict[str, str] = {}
        for record in raw:
            if not isinstance(record, dict):
                raise _OrcaUnavailable("orca_inventory_invalid")
            setup_id, path = record.get("id"), _normal_absolute(record.get("path"))
            if not isinstance(setup_id, str) or not setup_id.strip() or path is None:
                raise _OrcaUnavailable("orca_inventory_invalid")
            if seen.get(setup_id, path) != path:
                # One ID bound to two paths cannot be released unambiguously.
                raise _OrcaUnavailable("orca_inventory_ambiguous")
            seen[setup_id] = path
            setups.append({"id": setup_id, "path": path})
        return setups

    def _terminal_verdict(self, host: str, setup_id: str, path: str) -> str:
        """``""`` when no terminal can be under ``path``; else the refusal reason."""
        raw = self._orca("terminal", "list", "--environment", host, "--json")
        if not isinstance(raw, list):
            raise _OrcaUnavailable("orca_terminal_inventory_invalid")
        unknown = False
        for terminal in raw:
            if not isinstance(terminal, dict):
                unknown = True
                continue
            if terminal.get("setupId") == setup_id:
                return "live_terminal"
            locations = [terminal[key] for key in _TERMINAL_LOCATION_KEYS if key in terminal]
            if not locations:
                unknown = True
                continue
            for location in locations:
                normal = _normal_absolute(location)
                if normal is None:
                    # Blank, relative or unresolved: the terminal may be anywhere, including here.
                    unknown = True
                elif _under(normal, path):
                    return "live_terminal"
        return "terminal_location_unknown" if unknown else ""

    # -- host-bound absence probe --------------------------------------------------------------

    def _local_path_probe(self, host: str, path: str) -> bool | None:
        """True/False only for a declared local host; any other host is unknown."""
        if host not in self.local_hosts:
            return None
        try:
            os.lstat(path)
        except FileNotFoundError:
            return False
        except OSError:
            return None
        return True

    def probe_path(self, host: str, path: str) -> bool | None:
        probe = self.path_probe if self.path_probe is not None else self._local_path_probe
        try:
            exists = probe(host, path)
        except Exception:  # noqa: BLE001 - an unknown path is never missing
            return None
        return exists if isinstance(exists, bool) else None

    # -- release -------------------------------------------------------------------------------

    def release_path(self, host: str, path: str) -> OrcaReleaseResult:
        def result(status: str, reason: str, **extra: Any) -> OrcaReleaseResult:
            return OrcaReleaseResult(status, reason, host=host, path=path, **extra)  # type: ignore[arg-type]

        target = _normal_absolute(path)
        if target is None:
            return result("refused", "path_not_absolute")
        if not isinstance(host, str) or not host.strip():
            return result("refused", "host_missing")
        try:
            self._call_timeout()
            matches = [setup for setup in self.list_setups(host) if setup["path"] == target]
            if not matches:
                return result("absent", "no_setup_at_path")
            if len({setup["id"] for setup in matches}) != 1:
                return result("refused", "setup_binding_ambiguous")
            setup_id = matches[0]["id"]
            exists = self.probe_path(host, target)
            if exists is None:
                return result("unavailable", "path_probe_failed", setup_id=setup_id)
            if exists:
                return result("refused", "path_present", setup_id=setup_id)
            terminal_refusal = self._terminal_verdict(host, setup_id, target)
            if terminal_refusal:
                return result("refused", terminal_refusal, setup_id=setup_id)
            if not self.conditional_delete:
                return result("unavailable", "conditional_delete_unsupported", setup_id=setup_id)
            if self.probe_path(host, target) is not False:
                return result("refused", "path_reappeared", setup_id=setup_id)
            try:
                deleted = self._orca(
                    "project", "setup-delete", "--environment", host, "--setup", setup_id, "--force", "--json"
                )
            except _OrcaUnavailable as exc:
                if exc.reason in {"orca_timeout", "orca_deadline_exceeded", "orca_not_installed"}:
                    raise
                return result("unavailable", f"setup_delete_failed:{exc.reason}", setup_id=setup_id)
            if not isinstance(deleted, dict) or deleted.get("deleted") != setup_id:
                return result("unavailable", "setup_delete_unconfirmed", setup_id=setup_id)
            return result("released", "path_reclaimed", setup_id=setup_id, released_ids=(setup_id,))
        except _OrcaUnavailable as exc:
            return result("unavailable", exc.reason)


def release_orca_path(catalogue: object, host: str, path: str) -> OrcaReleaseResult:
    """Run one release through any catalogue; never raises and never reports success it did not see."""
    if catalogue is None:
        return OrcaReleaseResult("unavailable", "orca_not_configured", host=host, path=path)
    release = getattr(catalogue, "release_path", None)
    if not callable(release):
        return OrcaReleaseResult("unavailable", "orca_release_unsupported", host=host, path=path)
    try:
        outcome = release(host, path)
    except Exception as exc:  # noqa: BLE001 - a host bug never escapes into reclaim
        return OrcaReleaseResult("unavailable", f"orca_release_failed:{type(exc).__name__}", host=host, path=path)
    if not isinstance(outcome, OrcaReleaseResult):
        return OrcaReleaseResult("unavailable", "orca_release_result_invalid", host=host, path=path)
    return outcome


_CONFIGURED_RELEASE: tuple[object, str] | None = None


def configure_orca_release(catalogue: object | None, *, host: str | None = None) -> None:
    """Install (or with ``None`` clear) the process-wide release catalogue and its host."""
    global _CONFIGURED_RELEASE  # noqa: PLW0603 - explicit process configuration
    if catalogue is None:
        _CONFIGURED_RELEASE = None
        return
    resolved = host or getattr(catalogue, "default_host", None)
    if not isinstance(resolved, str) or not resolved.strip():
        raise ValueError("an Orca release host is required")
    _CONFIGURED_RELEASE = (catalogue, resolved)


def configured_orca_release(*, deadline: float | None = None) -> tuple[object, str] | None:
    """The explicit configuration, else one built from the environment, else ``None`` (no-op).

    ``deadline`` (absolute monotonic) bounds every CLI call of the returned catalogue, so a
    release inside a reaper sweep never outlives that sweep's budget [RES-02]. An installed
    :class:`CliOrcaCatalogue` is returned as a copy bound to the earlier of both deadlines.
    """
    if _CONFIGURED_RELEASE is not None:
        catalogue, configured_host = _CONFIGURED_RELEASE
        if deadline is None or not isinstance(catalogue, CliOrcaCatalogue):
            return _CONFIGURED_RELEASE
        bounded = copy.copy(catalogue)
        bounded.deadline = deadline if catalogue.deadline is None else min(catalogue.deadline, deadline)
        return bounded, configured_host
    host = os.environ.get(ORCA_RELEASE_ENVIRONMENT_ENV, "").strip()
    if not host:
        return None
    catalogue = CliOrcaCatalogue(
        orca_bin=os.environ.get(ORCA_BIN_ENV, "").strip() or "orca",
        deadline=deadline,
        default_host=host,
        local_hosts=_env_hosts(ORCA_LOCAL_ENVIRONMENTS_ENV),
        conditional_delete=_truthy_env(ORCA_CONDITIONAL_DELETE_ENV),
    )
    return catalogue, host


def missing_path_orca_setups(
    catalogue: object | None,
    *,
    path_exists: Callable[[str], bool | None] | None = None,
    host: str | None = None,
) -> dict[str, Any]:
    """Doctor gauge: Orca setups whose path is confirmed missing on their host. Read-only."""
    report: dict[str, Any] = {"status": "unavailable", "count": 0, "setup_ids": [], "unknown": []}
    host = host or getattr(catalogue, "default_host", None)
    if catalogue is None or not callable(getattr(catalogue, "list_setups", None)):
        report.update(reason="orca_not_configured", line="Orca setups whose path is missing on their host: unavailable")
        return report
    if not isinstance(host, str) or not host.strip():
        report.update(reason="orca_host_missing", line="Orca setups whose path is missing on their host: unavailable")
        return report
    try:
        setups = catalogue.list_setups(host)  # type: ignore[attr-defined]
    except _OrcaUnavailable as exc:
        report.update(reason=exc.reason, line="Orca setups whose path is missing on their host: unavailable")
        return report
    except Exception as exc:  # noqa: BLE001 - diagnostics never raise
        reason = f"orca_failed:{type(exc).__name__}"
        report.update(reason=reason, line="Orca setups whose path is missing on their host: unavailable")
        return report
    probe = path_exists
    if probe is None:
        probe_path = getattr(catalogue, "probe_path", None)

        def probe(candidate: str) -> bool | None:
            return probe_path(host, candidate) if callable(probe_path) else None

    missing: list[str] = []
    unknown: list[dict[str, str]] = []
    for setup in setups:
        try:
            exists = probe(setup["path"])
        except Exception:  # noqa: BLE001 - unknown, never missing
            exists = None
        if exists is False:
            missing.append(setup["id"])
        elif not isinstance(exists, bool):
            unknown.append({"id": setup["id"], "path": setup["path"]})
    report.update(
        status="ok",
        host=host,
        count=len(missing),
        setup_ids=missing,
        unknown=unknown,
        line=f"Orca setups whose path is missing on their host: {len(missing)}",
    )
    return report
