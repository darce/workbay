"""The ``workbay fleet`` plugin: graphical observatory or explicit finite output."""

from __future__ import annotations

import argparse
import errno
import fcntl
import http.client
import io
import json
import math
import os
import socket
import sys
import time
import webbrowser
from contextlib import contextmanager
from pathlib import Path
from typing import NamedTuple, cast

from workbay_handoff_mcp.config import RuntimeConfig
from workbay_protocol.cli_contract import ExitCode, JsonArgumentParser, emit_json
from workbay_protocol.cli_contract import exit_code_for as protocol_exit_code_for

from . import fleet_lineage
from .fleet_snapshot import (
    NATIVE_RETIRE_FAILED_EXIT,
    _open_fleet_cache,
    _open_fleet_ledger,
    _vm_unknown,
    build_lineage_tree,
    build_snapshot,
    inherited_snapshot_ledger,
    pinned_snapshot_ledger,
    read_snapshot_cache,
    retire_native_groups,
    retire_native_groups_on_sigterm,
    write_snapshot_cache,
)

_REFRESH_COLLECTION_ENV = "WORKBAY_FLEET_REFRESH_COLLECTION"
_FLEET_PROBE_SECONDS = 1.0
_IDENTITY_PROBE_BYTES = 64 * 1024
_SNAPSHOT_PROBE_BYTES = 1024 * 1024
_DAEMON_USAGE_ERRORS = {"studio_unavailable", "stale_executable", "loaded_identity_unverified", "incompatible_startup"}


_STATE_DIR_ENV = "WORKBAY_HANDOFF_STATE_DIR"


@contextmanager
def _collect_from_ledger(state_dir):
    """Point in-process collection at the pinned canonical ledger path."""
    value = str(state_dir)
    if value != value.rstrip():
        value = f"{value}{os.sep}."  # RuntimeConfig strips the environment value.
    previous = os.environ.get(_STATE_DIR_ENV)
    os.environ[_STATE_DIR_ENV] = value
    try:
        yield
    finally:
        if previous is None:
            os.environ.pop(_STATE_DIR_ENV, None)
        else:
            os.environ[_STATE_DIR_ENV] = previous


def _collect_and_publish(root, *, hours, census_days, vm):
    """Collect from and publish to one pinned ledger; refuse if its alias moves.

    Collection reads the ledger through the pinned descriptor (in a child that
    inherits it), so a ledger path swapped and restored mid-collection cannot
    supply another directory's observations.
    """
    with pinned_snapshot_ledger(root) as ledger:
        with _collect_from_ledger(ledger.directory):
            snapshot = build_snapshot(root, hours=hours, census_days=census_days, vm=vm, ledger=ledger)
        if not vm:
            snapshot = dict(snapshot, vm=_vm_unknown(), host_only=True)
        write_snapshot_cache(root, snapshot, ledger=ledger)
    return snapshot


def _positive(value):
    number = float(value)
    if not math.isfinite(number) or number <= 0:
        raise argparse.ArgumentTypeError("must be finite and positive")
    return number


def _positive_integer(value):
    number = int(value)
    if number <= 0:
        raise argparse.ArgumentTypeError("must be a positive integer")
    return number


def _tree_text(tree):
    """Render the bounded graph without implying an execution order or health.

    Quote producer fields as ASCII JSON to keep arbitrary IDs on one line.
    Reserve the final newline and, if needed, an explicit text truncation row.
    """
    lines = [
        f"Fleet tree {tree.get('state', 'unknown').upper()} partial={tree.get('partial', True)} "
        f"root_state={tree.get('root_state', 'unknown')} truncated={tree.get('truncated', False)} "
        f"limit={tree.get('limit', 'unknown')} byte_cap={tree['byte_cap']}",
        "cache=" + json.dumps(tree.get("cache", {}), sort_keys=True, allow_nan=False),
        "issues=" + json.dumps(tree.get("issues", []), sort_keys=True, allow_nan=False),
    ]
    lines.extend("node " + json.dumps(node, sort_keys=True, allow_nan=False) for node in tree["nodes"])
    for edge in tree["edges"]:
        lines.append(
            f"{json.dumps(edge['source'])} --{edge['relation']} inferred={edge['inferred']}--> "
            f"{json.dumps(edge['target'])}"
        )
    if len(("\n".join(lines) + "\n").encode()) <= tree["byte_cap"]:
        return "\n".join(lines)
    marker = "Text truncated=True (byte_cap)"
    retained, used = [], len(marker) + 1
    for line in lines:
        size = len(line.encode()) + 1
        if used + size > tree["byte_cap"]:
            break
        retained.append(line)
        used += size
    return "\n".join([*retained, marker])


def _tree_command(argv) -> int:
    parser = argparse.ArgumentParser(prog="workbay fleet tree", description="Bounded read-only lineage graph.")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--json", action="store_true")
    mode.add_argument("--text", action="store_true", help="text graph (default)")
    parser.add_argument("--root", type=Path, default=Path.cwd())
    parser.add_argument("--root-id", help="observed node ID; follow outgoing containment and lineage edges")
    parser.add_argument("--limit", type=_positive_integer, default=200, help="node limit (clamped to 1–2000)")
    parser.add_argument(
        "--byte-cap", type=_positive_integer, default=65_536, help="output bytes (clamped to 1024–65536)"
    )
    args = parser.parse_args(argv)
    try:
        observed = fleet_lineage.read_lineage_snapshot(args.root)
        tree = fleet_lineage.bound_tree_bytes(
            build_lineage_tree(observed, root_id=args.root_id, limit=args.limit), args.byte_cap
        )
        # Compact JSON leaves room for print's newline within the producer's
        # bound, which counts the larger default-spaced ASCII JSON encoding.
        print(
            json.dumps(tree, sort_keys=True, allow_nan=False, separators=(",", ":")) if args.json else _tree_text(tree)
        )
        return 0  # A valid UNKNOWN/partial observation is a report, never authority.
    except (OSError, ValueError, RuntimeError) as exc:
        print(f"workbay fleet tree: {type(exc).__name__}: {exc}", file=sys.stderr)
        return 2


def _text(snapshot):
    admission = snapshot.get("admission", {})
    admission_reason = admission.get("reason") or "unknown"
    admission_dimension = admission.get("reason_code")
    lines = [
        f"Fleet {snapshot.get('state', 'unknown').upper()} partial={snapshot.get('partial', True)} "
        f"observed_at={snapshot.get('observed_at', 'UNKNOWN')}",
        f"Admission {admission.get('decision', 'unknown').upper()} "
        f"held={admission.get('held_slots')} stock={admission.get('stock', 'not_evaluated')} "
        f"reason={admission_reason}"
        + (f" dimension={admission_dimension}" if admission_dimension else ""),
        "TASK  LANE  PASS  STATUS  LINK  PHASES",
    ]
    seen = set()
    for row in snapshot.get("passes", []):
        seen.add((row.get("task_ref"), row.get("lane_id")))
        phase = row.get("phases", {})
        durations = phase.get("totals")
        rendered = "UNKNOWN" if phase.get("state") == "unknown" else json.dumps(durations, sort_keys=True)
        lines.append(
            "  ".join(str(row.get(k) or "UNKNOWN") for k in ("task_ref", "lane_id", "pass_id", "status", "link"))
            + "  "
            + rendered
        )
    for row in snapshot.get("lanes", []):
        if (row.get("task_ref"), row.get("lane_id")) not in seen:
            lines.append(f"{row['task_ref']}  {row['lane_id']}  UNKNOWN  {row['status']}  UNKNOWN  UNKNOWN")
    lines.append(f"Ledger {snapshot.get('ledger', {}).get('state', 'unknown').upper()}")
    spool = snapshot.get("spool", {})
    lines.append(f"Spool {spool.get('state', 'unknown').upper()} ({spool.get('quantity', 'lower_bound')})")
    for name, row in sorted(spool.get("families", {}).items()):
        lines.append(
            f"  {name}: entries={row['entries']} bytes={row['bytes']} {row['quantity']} "
            f"aged={row['aged_entries']} owner_unknown={row['ownership_unknown']}"
        )
    vm = snapshot.get("vm") or _vm_unknown()

    def measured(value):
        return "UNKNOWN" if value is None else json.dumps(value, sort_keys=True)

    lines.append(
        f"VM {vm.get('state', 'unknown').upper()} observed_at={vm.get('observed_at') or 'UNKNOWN'} "
        f"reason={vm.get('reason', 'none')} sandboxes={measured(vm.get('rows_emitted'))} "
        f"{vm.get('quantity', 'unknown')} truncated={vm.get('truncated', 'UNKNOWN')}"
    )
    psi = vm.get("psi") or {}
    axes = vm.get("axes") or {}
    for axis, label in (("cpu", "CPU"), ("memory", "Memory"), ("io", "IO")):
        source = axes.get(axis, {})
        extra = (
            " load=" + measured(vm.get("load"))
            if axis == "cpu"
            else " available_bytes=" + measured(vm.get("mem_available_bytes"))
            if axis == "memory"
            else ""
        )
        lines.append(
            f"  {label} {source.get('state', vm.get('state', 'unknown')).upper()} "
            f"PSI={measured(psi.get(axis))}{extra} source=/proc/pressure/{axis}"
        )
    lines.append(
        f"  Disk {axes.get('disk', {}).get('state', vm.get('state', 'unknown')).upper()} "
        f"mounts={measured(vm.get('df'))} source=df -P -B1"
    )
    processes = vm.get("processes", [])
    census = vm.get("process_census")
    process_count = (census.get("cwd_known") if census else
                     None if vm.get("processes_quantity", "unknown") == "unknown" else len(processes))
    process_line = f"  Processes={measured(process_count)} {vm.get('processes_quantity', 'unknown')}"
    if census:
        excluded = ",".join(f"{kind}:{census['excluded'][kind]}" for kind in (
            "user_manager", "ssh_session_daemon", "gpg_agent") if kind in census["excluded"])
        process_line += (f" scope=own_uid excluded={excluded or 'none'} "
                         f"exited={measured(census.get('exited_during_scan'))} "
                         f"foreign_uid_not_observed={measured(census.get('foreign_uid_tasks'))}")
    lines.append(process_line)
    reclaim = vm.get("reclaim") or {"state": "unknown", "reason": "not_reported"}
    if reclaim.get("state") != "known":
        lines.append(f"  Reclaimer UNKNOWN reason={reclaim.get('reason', 'UNKNOWN')}")
    else:
        age = reclaim.get("age_seconds")
        age_text = "UNKNOWN" if age is None else f"{int(age // 60)}m"
        counts = reclaim.get("counts") or {}
        held_counts = [count for kind, count in counts.items() if kind.startswith("hold_")]
        held = sum(held_counts) if held_counts and all(v is not None for v in held_counts) else None
        lines.append(
            f"  Reclaimer KNOWN outcome={reclaim.get('outcome') or 'UNKNOWN'} "
            f"finished_at={reclaim.get('finished_at') or 'UNKNOWN'} age={age_text} "
            f"freed={measured(reclaim.get('bytes_freed'))} reclaimed={measured(reclaim.get('reclaimed'))} "
            f"reclaimable={measured(counts.get('reclaimable'))} held={measured(held)} "
            f"alarms={','.join(reclaim.get('alarms') or []) or 'none'}"
        )
    for row in vm.get("sandboxes", []):
        lines.append(
            f"  {row['path']}: bytes={measured(row.get('bytes'))} "
            f"bytes_state={row.get('bytes_state', 'unknown')} "
            f"lock_holder_alive={row.get('lock_holder_alive', 'unknown')} "
            f"git_dirty={row.get('git_dirty', 'unknown')}"
        )
    if snapshot.get("limits_hit"):
        lines.append("Partial reasons: " + ", ".join(snapshot["limits_hit"]))
    if "plan" in snapshot:
        lines.append(_plan_checklist_text(snapshot["plan"]))
    return "\n".join(lines)


def _plan_checklist_text(plan):
    """Ordinary plan observations; harness evidence has its own renderer."""
    lines = [f"Plan {plan.get('state', 'unknown').upper()} partial={plan.get('partial', True)}"]
    for task in plan.get("tasks", []):
        source = task.get("source") or {}
        graph_state = task.get("graph_state", "unknown")
        graph_label = "no plan graph" if graph_state == "no_plan_graph" else graph_state
        lines.append(f"  {task['task_ref']}: {graph_label} source={source.get('state', 'unknown')} "
                     f"{task.get('reason') or source.get('reason') or ''}")
        for node in task.get("nodes", []):
            lines.append(f"    {node['plan_item_id']} {node.get('title', '')}: {node['display_status']} "
                         f"lane={node['lane_id']} cursor={node.get('cursor_state')} "
                         f"lane_status={node.get('lane_status')} binding={node.get('cursor_binding')} "
                         f"cursor_ids={node.get('cursor_ids', [])}")
            for field in ("blockers", "waiting_on", "inconsistency_reasons", "unknown_reasons"):
                if node.get(field):
                    lines.append(f"      {field}: {', '.join(node[field])}")
            if node.get("cursor_binding") == "ambiguous" or len(node.get("lanes", [])) > 1:
                lines.append("      raw cursors=" + json.dumps(node.get("cursors", []), sort_keys=True)
                             + " lanes=" + json.dumps(node.get("lanes", []), sort_keys=True))
            for worker in node.get("workers", []):
                age = worker.get("age_seconds")
                lines.append(f"      worker job={worker.get('job_id')} pid={worker.get('pid')} "
                             f"pids={worker.get('pids', [])} attempt={worker.get('attempt')} "
                             f"{worker.get('presence_kind', 'unknown')} via={worker.get('attribution')} "
                             f"age={'unknown' if age is None else f'{age:g}s'} "
                             f"age_kind={worker.get('age_kind', 'unknown')} started_at={worker.get('started_at')} "
                             f"quality={worker.get('quality', 'unknown')} reason={worker.get('reason')}")
    if plan.get("limits_hit"):
        lines.append("  Plan partial reasons: " + ", ".join(plan["limits_hit"]))
    return "\n".join(lines)


def _summarize_command(argv):
    from .fleet_snapshot import emit_summary_batch, import_summary_results

    parser = argparse.ArgumentParser(
        prog="workbay fleet summarize", description="Offline summary cache; no model calls."
    )
    parser.add_argument("--root", type=Path, default=Path.cwd())
    operation = parser.add_mutually_exclusive_group(required=True)
    operation.add_argument("--emit-batch", type=Path)
    operation.add_argument("--import", dest="results", type=Path)
    args = parser.parse_args(argv)
    try:
        count = (
            emit_summary_batch(args.root, None, args.emit_batch)
            if args.emit_batch
            else import_summary_results(args.root, None, args.results)
        )
        print(json.dumps({"rows": count}))
        return 0
    except (OSError, ValueError, TypeError, KeyError, RuntimeError) as exc:
        print(f"workbay fleet summarize: {exc}", file=sys.stderr)
        return 2


def _checklist_text(report):
    def quote(value):
        return json.dumps(value, ensure_ascii=True, allow_nan=False)

    lines = [
        f"Checklist {quote(report['subject'])} selection={report['selection']} "
        f"partial={report['partial']} pause_point={report['pause_point']}",
        "Observed checks",
    ]
    for row in report["rows"]:
        label = row["state"].upper()
        if row["freshness"] == "stale":
            label += " · STALE"
        lines.append(f"{row['row_id']} {label} reason={row['reason']}")
        if not row["checks"]:
            lines.append(
                f"  owner=validation_battery.run_battery evidence={quote('docs/contracts/harness-checklist-v1.md')}"
            )
        for check in row["checks"]:
            ev = check["evidence"]
            reference = "docs/contracts/harness-checklist-v1.md"
            binding = ""
            if ev:
                reference = ev.get("receipt_path") or (
                    f"test_result:{ev['verified_test_id']}"
                    if ev.get("verified_test_id")
                    else "workbay fleet checklist --task "
                    + quote(ev["scope"]["task_ref"])
                    + (" --lane " + quote(ev["scope"]["lane_id"]) if ev["scope"]["lane_id"] is not None else "")
                )
                if ev["binding"]["freshness"] == "stale":
                    binding = (
                        f" STALE measured_sha={ev['sha']} current_sha={ev['binding']['current_tip_sha']}"
                        f" measured_base={ev['base_sha']} current_base={ev['binding']['current_base_sha']}"
                    )
            lines.append(
                f"  {check['key']} {check['state'].upper()} owner={check['owner']} "
                f"reason={check['reason']} evidence={quote(reference)}{binding}"
            )
    lines.append("Claimed")
    for claim in report["claims"]:
        lines.append(
            f"  {claim['kind']} {quote(claim['text'])} source={quote(claim['source_id'])} "
            f"evidence={quote(claim['evidence_ref'])}"
        )
    lines.append("Judgment")
    for judgment in report["judgments"]:
        lines.append(
            f"  {judgment['kind']} decision={judgment['decision_id']} "
            f"exists={judgment['decision_exists']} pause=true evidence={quote(judgment['evidence_ref'])}"
        )
    if report["limits_hit"]:
        lines.append("Partial reasons: " + ", ".join(report["limits_hit"]))
    if report["diagnostics"]:
        lines.append("Diagnostics: " + ", ".join(report["diagnostics"]))
    return "\n".join(lines)


def _checklist_command(argv):
    from .harness_checklist_collect import collect_checklist, write_checklist_cache

    parser = argparse.ArgumentParser(
        prog="workbay fleet checklist", description="Read recorded checklist evidence on demand."
    )
    parser.add_argument("--task", required=True)
    parser.add_argument("--lane")
    parser.add_argument("--json", action="store_true")
    parser.add_argument("--root", type=Path, default=Path.cwd())
    parser.add_argument("--require-observed", action="store_true")
    parser.add_argument("--no-cache", action="store_true")
    args = parser.parse_args(argv)
    if not args.task or args.lane == "" or len(args.task) > 1024 or (args.lane is not None and len(args.lane) > 1024):
        parser.error("task and lane must be nonempty identities of at most 1024 characters")
    try:
        report = collect_checklist(args.root, args.task, args.lane, deadline=time.monotonic() + 30)
        if not isinstance(report, dict) or report.get("schema") != "harness-checklist-v1":
            raise ValueError("no checklist envelope")
        if not args.no_cache:
            write_checklist_cache(args.root, report)
        print(json.dumps(report, sort_keys=True, allow_nan=False) if args.json else _checklist_text(report))
        # Canon 0.26.2 **Exit status is the outcome contract** [AGT-21],
        # lexicons/engineering.md#agt-21, The UNIX Programming Environment ch. 5.
        if args.require_observed and (
            report["partial"]
            or report["selection"] != "selected"
            or not report["rows"]
            or any(row["state"] != "observed_pass" for row in report["rows"])
        ):
            return 1
        return 0
    except (OSError, ValueError, RuntimeError, TypeError, KeyError) as exc:
        print(f"workbay fleet checklist: {exc}", file=sys.stderr)
        return 2


def exit_code_for(result: dict) -> ExitCode:
    """Map Fleet refusals that require a configuration change to CLI usage."""
    error = result.get("error")
    if result.get("ok") is False and isinstance(error, dict) and error.get("kind") in _DAEMON_USAGE_ERRORS:
        return ExitCode.USAGE
    return protocol_exit_code_for(result)


def _daemon_command(argv: list[str]) -> int:
    from .fleet_launchd import DEFAULT_PORT, manage_daemon

    parser_type = JsonArgumentParser if "--json" in argv else argparse.ArgumentParser
    parser = parser_type(prog="workbay fleet daemon", description="Manage the macOS Fleet LaunchAgent.")
    parser.add_argument("operation", choices=("install", "status", "restart", "uninstall"))
    parser.add_argument("--port", type=int, default=DEFAULT_PORT, help=f"loopback port for install (default {DEFAULT_PORT})")
    parser.add_argument("--root", type=Path, default=Path.cwd(), help="workspace served by the installed agent")
    parser.add_argument("--json", action="store_true")
    args = parser.parse_args(argv)
    if not 1 <= args.port <= 65535:
        parser.error("--port must be between 1 and 65535")

    result = manage_daemon(args.operation, workspace_root=args.root, port=args.port)
    if args.json:
        emit_json(result)
    if not result["ok"]:
        error = result["error"]
        if not args.json or error["kind"] == "studio_unavailable":
            print(error["message"], file=sys.stderr)
    elif not args.json:
        endpoint = f" at 127.0.0.1:{result['port']}" if result["port"] is not None else ""
        print(f"{result['label']} {result['state']}{endpoint}")
    return int(exit_code_for(result))


def _probe_time_left(deadline: float) -> float:
    remaining = deadline - time.monotonic()
    if remaining <= 0:
        raise TimeoutError("Fleet identity probe timed out")
    return remaining


class _FleetProbeStream(io.RawIOBase):
    """Give HTTPResponse a byte budget and one deadline across all socket reads."""

    def __init__(self, connection: socket.socket, deadline: float, limit: int) -> None:
        super().__init__()
        self.connection = connection
        self.deadline = deadline
        self.remaining = limit

    def makefile(self, _mode: str) -> io.BufferedReader:
        return io.BufferedReader(self)

    def readable(self) -> bool:
        return True

    def readinto(self, buffer) -> int:
        if self.remaining <= 0:
            raise ValueError("Fleet probe exceeded its byte limit")
        self.connection.settimeout(_probe_time_left(self.deadline))
        chunk = self.connection.recv(min(len(buffer), self.remaining))
        buffer[:len(chunk)] = chunk
        self.remaining -= len(chunk)
        return len(chunk)


def _read_fleet_probe(port: int, route: str, deadline: float, limit: int) -> tuple[int, bytes]:
    # Use the literal loopback address directly. There is no redirect or proxy client.
    address = "127.0.0.1"
    with socket.create_connection((address, port), timeout=_probe_time_left(deadline)) as connection:
        connection.settimeout(_probe_time_left(deadline))
        connection.sendall(
            f"GET /api/fleet/{route} HTTP/1.1\r\nHost: {address}:{port}\r\nConnection: close\r\n\r\n".encode("ascii")
        )
        stream = _FleetProbeStream(connection, deadline, limit)
        with http.client.HTTPResponse(cast(socket.socket, stream)) as response:
            response.begin()
            if response.status != 200:
                return response.status, b""
            body = response.read(limit + 1)
            if response.length or len(body) > limit:
                raise ValueError("Fleet probe received an incomplete or oversized response")
            return response.status, body


class _FleetEndpoint(NamedTuple):
    root: object
    legacy: bool
    scoped_brief_header: bool
    state_dir_matches: bool | None = None
    scoped_ledger_header: bool = False

    @property
    def has_scoped_headers(self) -> bool:
        return self.scoped_brief_header and self.scoped_ledger_header


def _launch_agent_owns_fleet(
    port: int, workspace_root: Path, deadline: float, *, daemon_status: dict | None = None,
) -> bool:
    from . import fleet_launchd

    if daemon_status is None:
        daemon_status = fleet_launchd.manage_daemon(
            "status", workspace_root=workspace_root, port=port, status_timeout=_probe_time_left(deadline),
        )
    return fleet_launchd._loaded_state_dir_matches(daemon_status, workspace_root) and fleet_launchd._daemon_owns_listener(
        daemon_status, workspace_root, port, timeout=_probe_time_left(deadline),
    )


def _probe_running_fleet(
    port: int, workspace_root: Path, *, daemon_status: dict | None = None,
) -> _FleetEndpoint | None:
    """Read Fleet identity, or read a legacy snapshot from a verified Fleet job."""
    deadline = time.monotonic() + _FLEET_PROBE_SECONDS
    try:
        status, body = _read_fleet_probe(port, "identity", deadline, _IDENTITY_PROBE_BYTES)
        legacy = status == 404
        if legacy:
            if not _launch_agent_owns_fleet(port, workspace_root, deadline, daemon_status=daemon_status):
                return None
            status, body = _read_fleet_probe(port, "snapshot", deadline, _SNAPSHOT_PROBE_BYTES)
        if status != 200:
            return None
        document = json.loads(body)
        if not isinstance(document, dict) or type(document.get("schema_version")) is not int:
            return None
        if document["schema_version"] != 1:
            return None
        if legacy:
            if (
                document.get("state") not in ("fresh", "partial", "stale", "unknown")
                or not isinstance(document.get("lanes"), list)
                or not isinstance(document.get("passes"), list)
            ):
                return None
        elif document.get("kind") != "fleet":
            return None
        state_dir_matches = None
        if not legacy and "state_dir" in document:
            state_dir_matches = _fleet_path_matches(document["state_dir"], RuntimeConfig.for_repo(workspace_root).state_dir)
        return _FleetEndpoint(
            document.get("root"), legacy, not legacy and document.get("scoped_brief_header") is True, state_dir_matches,
            not legacy and document.get("scoped_ledger_header") is True,
        )
    except ConnectionRefusedError:
        raise
    except (OSError, ValueError, http.client.HTTPException, RecursionError):
        return None


def _same_fleet_path(path: str, selected: Path) -> bool:
    """Compare existing filesystem objects, with exact spelling for unresolved paths."""
    try:
        return os.path.samefile(path, selected)
    except (OSError, ValueError):
        return path == str(selected)


def _fleet_path_matches(path: object, selected: Path) -> bool:
    return (
        isinstance(path, str) and os.path.isabs(path)
        and not any(ord(char) < 32 or 127 <= ord(char) <= 159 for char in path)
        and _same_fleet_path(path, selected)
    )


def _open_running_fleet(workspace_root: Path, port: int, *, open_browser: bool, reuse: bool) -> bool:
    from . import fleet_launchd

    status = fleet_launchd.manage_daemon("status", workspace_root=workspace_root, port=port or fleet_launchd.DEFAULT_PORT)
    if status.get("state") not in ("running", "loaded"):
        return False
    existing_port = fleet_launchd.matching_daemon_port(status, workspace_root, port or None)
    if existing_port is None:
        return False
    if "loaded_state_dir_override" not in status:
        raise RuntimeError(
            f"The Fleet daemon on port {existing_port} could not verify its loaded state directory. "
            "Run `workbay fleet daemon install` with the intended WORKBAY_HANDOFF_STATE_DIR."
        )
    if not (
        fleet_launchd._state_dir_matches(workspace_root, status.get("state_dir_override"))
        and fleet_launchd._loaded_state_dir_matches(status, workspace_root)
    ):
        raise RuntimeError(
            f"The Fleet daemon on port {existing_port} uses a different state directory. "
            "Run `workbay fleet daemon install` with the intended WORKBAY_HANDOFF_STATE_DIR."
        )
    try:
        existing = _probe_running_fleet(existing_port, workspace_root, daemon_status=status)
    except ConnectionRefusedError:
        existing = None
    if existing is None or not _fleet_path_matches(existing.root, workspace_root):
        raise RuntimeError(
            f"The matching Fleet daemon on port {existing_port} is still starting or unreachable. "
            "Run `workbay fleet daemon status` for details."
        )
    if existing.state_dir_matches is False:
        raise RuntimeError(
            f"The Fleet server responding on port {existing_port} uses a different state directory. "
            "Stop that server or pass `--port <other>`."
        )
    if not reuse:
        return False
    if (
        existing.state_dir_matches is None and not existing.legacy
        and not fleet_launchd._daemon_owns_listener(status, workspace_root, existing_port, timeout=_FLEET_PROBE_SECONDS)
    ):
        raise RuntimeError(
            f"Port {existing_port} does not have a verified Fleet LaunchAgent listener. "
            "Run `workbay fleet daemon status` for details."
        )

    url = f"http://127.0.0.1:{existing_port}/#/fleet"
    print(json.dumps({"url": url}), flush=True)
    if open_browser:
        try:
            webbrowser.open(url)
        except (webbrowser.Error, OSError):
            pass
    return True


def _snapshot_has_writer(workspace_root: Path) -> bool:
    # Check an existing cache directory without creating it or taking a writer lease.
    try:
        with _open_fleet_ledger(workspace_root) as ledger, _open_fleet_cache(ledger) as fleet_fd:
            try:
                fcntl.flock(fleet_fd, fcntl.LOCK_SH | fcntl.LOCK_NB)
            except OSError as exc:
                if exc.errno not in (errno.EACCES, errno.EAGAIN):
                    raise
                return True
    except FileNotFoundError:
        return False
    return False


def _import_studio_launcher():
    from workbay_canvas_mcp.cli import serve_fleet

    return serve_fleet


def _serve_fresh_fleet(argv: list[str], *, vm: bool, hours: float, census_days: float) -> int:
    from .fleet_launchd import STUDIO_INSTALL_REMEDY

    previous = os.environ.get(_REFRESH_COLLECTION_ENV)
    # Studio starts an isolated collector process for each refresh.
    os.environ[_REFRESH_COLLECTION_ENV] = f"{int(vm)} {hours} {census_days}"
    try:
        return _import_studio_launcher()(argv)
    except ImportError:
        print(STUDIO_INSTALL_REMEDY, file=sys.stderr)
        return 2
    finally:
        if previous is None:
            os.environ.pop(_REFRESH_COLLECTION_ENV, None)
        else:
            os.environ[_REFRESH_COLLECTION_ENV] = previous


def workbay_front_door(argv=None) -> int:
    from . import fleet_launchd

    argv = list(sys.argv[1:] if argv is None else argv)
    if argv[:1] == ["summarize"]:
        return _summarize_command(argv[1:])
    if argv[:1] == ["tree"]:
        return _tree_command(argv[1:])
    if argv[:1] == ["checklist"]:
        return _checklist_command(argv[1:])
    if argv[:1] == ["daemon"]:
        return _daemon_command(argv[1:])
    if argv[:1] == ["watch"]:
        from . import fleet_watch

        return fleet_watch.main(argv[1:])
    if argv[:1] == ["oversee"]:
        from . import state_machine_oversight

        return state_machine_oversight.main(argv[1:])
    parser = argparse.ArgumentParser(
        prog="workbay fleet",
        description=(
            "Launch the Fleet desktop app on macOS or the browser UI on other platforms. "
            "Use --web for the browser UI on macOS, or --json or --text for finite output."
        ),
        epilog="Use 'workbay fleet daemon --help' to manage the macOS LaunchAgent.",
    )
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--json", action="store_true")
    mode.add_argument("--text", action="store_true", help="finite text table")
    mode.add_argument(
        "--serve", action="store_true", help="Refresh and serve the Fleet web UI without opening a browser by default."
    )
    mode.add_argument(
        "--web", action="store_true", help="Open the Fleet web UI, reusing a matching macOS daemon when available."
    )
    parser.add_argument("--root", type=Path, default=Path.cwd())
    parser.add_argument("--hours", type=_positive, default=None)
    parser.add_argument("--census-days", type=_positive, default=None)
    parser.add_argument("--no-cache", action="store_true", help="refresh without writing the snapshot cache")
    parser.add_argument("--cached", action="store_true", help="read existing cache without refreshing")
    parser.add_argument(fleet_launchd._STUDIO_PROBE_FLAG, action="store_true", help=argparse.SUPPRESS)
    parser.add_argument(
        "--vm",
        action=argparse.BooleanOptionalAction,
        default=None,
        help="observe VM inventory (default on); --no-vm skips SSH",
    )
    parser.add_argument(
        "--port",
        type=int,
        default=0,
        help="Fleet port (0 uses the LaunchAgent default port or a free port for web).",
    )
    browser = parser.add_mutually_exclusive_group()
    browser.add_argument("--open", dest="open_browser", action="store_true")
    browser.add_argument("--no-open", dest="open_browser", action="store_false")
    parser.set_defaults(open_browser=None)
    args = parser.parse_args(argv)
    if args.launchd_preflight:
        return fleet_launchd._studio_startup_probe()
    if (args.serve or args.web) and (args.cached or args.no_cache):
        flag = "--web" if args.web else "--serve"
        parser.error(f"{flag} requires a refreshed, written snapshot")
    finite = args.json or args.text or args.cached or args.no_cache
    web_requested = args.serve or args.web or args.open_browser is not None
    collection_requested = any(value is not None for value in (args.vm, args.hours, args.census_days))
    if sys.platform == "darwin" and not finite and not web_requested and not collection_requested:
        from . import fleet_app
        from .fleet_launchd import DEFAULT_PORT

        if not 0 <= args.port <= 65535:
            parser.error("--port must be between 0 and 65535")
        return fleet_app.launch_native_app(workspace_root=args.root, port=args.port or DEFAULT_PORT)

    try:
        open_browser = args.open_browser
        if open_browser is None and (args.serve or args.web):
            open_browser = args.web
        if sys.platform == "darwin" and not finite and not args.serve:
            if _open_running_fleet(args.root, args.port, open_browser=open_browser, reuse=not collection_requested):
                return 0
        if not finite:
            try:
                _import_studio_launcher()
            except ImportError:
                print(fleet_launchd.STUDIO_INSTALL_REMEDY, file=sys.stderr)
                return 2
            if sys.platform == "darwin" and not args.serve and _snapshot_has_writer(args.root):
                print(
                    "workbay fleet: the snapshot writer is already active for this workspace. "
                    "Run `workbay fleet daemon status` for details.",
                    file=sys.stderr,
                )
                return 2

        vm = True if args.vm is None else args.vm
        hours = 24 if args.hours is None else args.hours
        census_days = 7 if args.census_days is None else args.census_days
        if args.cached or args.no_cache:
            if args.cached:
                snapshot = read_snapshot_cache(args.root)
            else:
                # A Fleet writer's collector reads only the ledger descriptor it passed.
                inherited = inherited_snapshot_ledger(args.root)
                pinned = {} if inherited is None else {"ledger": inherited}
                snapshot = build_snapshot(args.root, hours=hours, census_days=census_days, vm=vm, **pinned)
            if snapshot is None:
                print("workbay fleet: snapshot cache missing", file=sys.stderr)
                return 2
            if not vm:
                snapshot = dict(snapshot, vm=_vm_unknown(), host_only=True)
        else:
            # Pin the ledger before collection and publish through that descriptor.
            snapshot = _collect_and_publish(args.root, hours=hours, census_days=census_days, vm=vm)
        if not finite:
            launch = ["--workspace-root", str(args.root), "--port", str(args.port)]
            if open_browser is not None:
                launch.append("--open" if open_browser else "--no-open")
            return _serve_fresh_fleet(launch, vm=vm, hours=hours, census_days=census_days)
        print(json.dumps(snapshot, sort_keys=True, allow_nan=False) if args.json else _text(snapshot))
        return 0  # An explicit UNKNOWN/partial observation is a valid report, not admission authorization.
    except (OSError, ValueError, RuntimeError) as exc:
        print(f"workbay fleet: {type(exc).__name__}: {exc}", file=sys.stderr)
        return 2


def _refresh_collector_args(argv: list[str]) -> list[str]:
    settings = os.environ.get(_REFRESH_COLLECTION_ENV)
    if settings is None or argv[:2] != ["--json", "--no-cache"]:
        return argv
    vm, hours, census_days = settings.split()
    if vm not in ("0", "1"):
        raise ValueError("expected a Fleet refresh VM setting of 0 or 1")
    return ["--vm" if vm == "1" else "--no-vm", f"--hours={hours}", f"--census-days={census_days}", *argv]


def _main() -> int:
    """``python -m``: the collector FleetRefresher runs and stops with SIGTERM.

    The native groups it started (separate sessions) die with it, on that
    signal and on any exit, even while their timeout owner is still running.
    """
    retire_native_groups_on_sigterm()
    try:
        argv = _refresh_collector_args(sys.argv[1:])
    except ValueError as exc:
        print(f"workbay fleet: invalid refresh collection settings: {exc}", file=sys.stderr)
        status = 2
    else:
        status = workbay_front_door(argv)
    finally:
        leaked = retire_native_groups()
        for failure in leaked:
            print(f"workbay fleet: exit: {failure}", file=sys.stderr)
    return NATIVE_RETIRE_FAILED_EXIT if leaked else status


if __name__ == "__main__":
    raise SystemExit(_main())
