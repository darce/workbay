"""Read-only local host footprint census for the WorkBay control plane.

``measure_host_footprint`` takes one ``ps`` snapshot (or injected lines in
tests) and counts the local processes that load the operator's machine:

- WorkBay MCP stdio servers (``workbay-handoff-mcp``,
  ``workbay-orchestrator-mcp``, ``codebase-graph-mcp``), one per launcher chain;
- coordinator sessions: agent harness CLIs with no harness ancestor;
- attached remote turns: ``remote_agent.sh build`` held open locally;
- under ``execution_mode == 'remote_only'``, stray local ``pytest``/``tsc`` runs.

The census only reads. It never signals, kills or reprioritises a process and
never writes a file; remediation is returned as text for the operator.

Bounds [RES-02]: one subprocess with a wall-clock timeout, a byte cap on its
output and a line cap on what is parsed. Measurement failure is fail-closed
[CAL-02]: a missing ``ps``, a timeout, an ``OSError``, a non-zero exit, output
over a cap or no parseable rows all yield ``status='unmeasured'`` with
``ok=False``. It never yields a guessed ``within_budget``.
"""

from __future__ import annotations

import os
import re
import shutil
import subprocess
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Literal, NotRequired, TypedDict

from workbay_protocol.bootstrap import (
    DETACHED_CONTROL_PLANE_BACKENDS,
    LEAN_CONTROL_PLANE_MCP_SERVERS,
    MCP_FOOTPRINT_BUDGET_DEFAULT,
    load_execution_mode,
    load_remote_exec_mode,
)

FootprintStatus = Literal["within_budget", "over_budget", "unmeasured"]

PS_ARGV: tuple[str, ...] = ("ps", "-ww", "-eo", "pid,ppid,rss,command")
MAX_PS_OUTPUT_BYTES = 8 * 1024 * 1024
MAX_PROCESS_LINES = 50_000
MAX_TIMEOUT_S = 30.0
_MAX_ANCESTOR_DEPTH = 256

# Every argv token (by basename) that marks a process as part of one managed
# MCP server's launcher chain: server id, console script, import name and
# package directory.
_MCP_TOKEN_TO_SERVER: Mapping[str, str] = {
    "workbay-handoff-mcp": "workbay-handoff-mcp",
    "mcp-workbay-handoff": "workbay-handoff-mcp",
    "workbay_handoff_mcp": "workbay-handoff-mcp",
    "workbay-orchestrator-mcp": "workbay-orchestrator-mcp",
    "mcp-workbay-orchestrator": "workbay-orchestrator-mcp",
    "workbay_orchestrator_mcp": "workbay-orchestrator-mcp",
    "codebase-graph-mcp": "codebase-graph-mcp",
    "mcp-codebase-graph": "codebase-graph-mcp",
    "codebase_graph_mcp": "codebase-graph-mcp",
}
WORKBAY_MCP_SERVERS: tuple[str, ...] = (*LEAN_CONTROL_PLANE_MCP_SERVERS, "codebase-graph-mcp")

_HARNESS_BINARIES = frozenset({"agy", "claude", "codex", "cursor-agent", "gemini", "grok"})
_SCRIPT_HOSTS = frozenset({"node", "bun", "deno"})
_HARNESS_PACKAGE_MARKERS = ("/@anthropic-ai/claude-code/", "/@openai/codex/")
_PYTHON_RE = re.compile(r"^python(\d+(\.\d+)*)?$")
_TEST_TOOLS = frozenset({"pytest", "py.test", "tsc"})


class HostFootprintReport(TypedDict):
    ok: bool
    status: FootprintStatus
    mcp_server_count: int
    mcp_budget: int
    over_mcp_budget: bool
    total_mcp_rss_mb: float
    coordinator_count: int
    coordinator_budget: int
    attached_remote_exec_count: int
    local_test_storm_pids: list[int]
    detached_backends: list[str]
    remediation: list[str]
    mcp_servers_by_name: dict[str, int]
    execution_mode: str
    reason: NotRequired[str]


@dataclass(frozen=True)
class _Proc:
    pid: int
    ppid: int
    rss_kb: int
    argv: tuple[str, ...]


class _Unmeasured(Exception):
    """The snapshot cannot be trusted; the census reports ``unmeasured``."""


def measure_host_footprint(
    *,
    repo_root: Path,
    mcp_budget: int = MCP_FOOTPRINT_BUDGET_DEFAULT,
    coordinator_budget: int = 1,
    process_lines: Sequence[str] | None = None,
    timeout_s: float = 5.0,
) -> HostFootprintReport:
    """Count the local control-plane footprint against its budgets. Read-only.

    ``process_lines`` replaces the ``ps`` call (header optional). Invalid
    budgets or timeouts raise ``ValueError``; every measurement failure returns
    an ``unmeasured`` report instead of raising.
    """
    if isinstance(mcp_budget, bool) or not isinstance(mcp_budget, int) or mcp_budget < 0:
        msg = "mcp_budget must be a non-negative int"
        raise ValueError(msg)
    if isinstance(coordinator_budget, bool) or not isinstance(coordinator_budget, int) or coordinator_budget < 0:
        msg = "coordinator_budget must be a non-negative int"
        raise ValueError(msg)
    if not 0 < timeout_s <= MAX_TIMEOUT_S:
        msg = f"timeout_s must be in (0, {MAX_TIMEOUT_S}]"
        raise ValueError(msg)

    root = Path(repo_root)
    execution_mode = load_execution_mode(root)
    detached_backends, policy_note = _detached_backends(root)
    try:
        lines = list(process_lines) if process_lines is not None else _ps_snapshot(timeout_s)
        procs = _parse(lines)
    except _Unmeasured as exc:
        return _unmeasured(
            str(exc),
            mcp_budget=mcp_budget,
            coordinator_budget=coordinator_budget,
            detached_backends=detached_backends,
            execution_mode=execution_mode,
        )

    by_pid = {proc.pid: proc for proc in procs}
    mcp_of = {proc.pid: server for proc in procs if (server := _mcp_server(proc.argv)) is not None}
    harness = {proc.pid for proc in procs if _is_harness(proc.argv)}
    attached = {proc.pid for proc in procs if _is_attached_remote_turn(proc.argv)}
    tests = {proc.pid for proc in procs if _is_local_test(proc.argv)}

    mcp_roots = [
        pid
        for pid, server in mcp_of.items()
        if not any(mcp_of.get(ancestor) == server for ancestor in _ancestors(pid, by_pid))
    ]
    servers_by_name = {name: 0 for name in WORKBAY_MCP_SERVERS}
    for pid in mcp_roots:
        servers_by_name[mcp_of[pid]] += 1
    mcp_count = len(mcp_roots)
    total_rss_kb = sum(by_pid[pid].rss_kb for pid in mcp_of)
    coordinators = sum(1 for pid in harness if not _has_ancestor_in(pid, by_pid, harness))
    attached_count = sum(1 for pid in attached if not _has_ancestor_in(pid, by_pid, attached))
    storm = (
        sorted(pid for pid in tests if not _has_ancestor_in(pid, by_pid, tests))
        if execution_mode == "remote_only"
        else []
    )

    over_mcp = mcp_count > mcp_budget
    remediation: list[str] = []
    if over_mcp:
        remediation.append(
            f"{mcp_count} WorkBay MCP stdio servers exceed the host budget of {mcp_budget}; close idle "
            "coordinator sessions (each one spawns its own MCP stdio servers) and register only "
            f"{', '.join(LEAN_CONTROL_PLANE_MCP_SERVERS)} by re-running `workbay-bootstrap mcp-sync "
            "--apply --prune-removed-managed` with an explicit --mcp-servers JSON mapping that lists "
            "just those servers."
        )
    if coordinators > coordinator_budget:
        remediation.append(
            f"{coordinators} local coordinator sessions exceed the budget of {coordinator_budget}; "
            "keep one coordinator and close the rest (operator-owned; this census never kills)."
        )
    if attached_count:
        remediation.append(
            f"{attached_count} attached remote turns are held open locally; set remote_exec_mode "
            "default to detached so remote turns hold no local process."
        )
    if storm:
        remediation.append(
            f"local pytest/tsc processes {storm} run under execution_mode=remote_only; route gates "
            "through the remote gate instead of the local host."
        )
    if policy_note:
        remediation.append(policy_note)
    over = over_mcp or coordinators > coordinator_budget or attached_count > 0 or bool(storm)
    status: FootprintStatus = "over_budget" if over else "within_budget"
    return HostFootprintReport(
        ok=status == "within_budget",
        status=status,
        mcp_server_count=mcp_count,
        mcp_budget=mcp_budget,
        over_mcp_budget=over_mcp,
        total_mcp_rss_mb=round(total_rss_kb / 1024, 2),
        coordinator_count=coordinators,
        coordinator_budget=coordinator_budget,
        attached_remote_exec_count=attached_count,
        local_test_storm_pids=storm,
        detached_backends=detached_backends,
        remediation=remediation,
        mcp_servers_by_name=servers_by_name,
        execution_mode=execution_mode,
    )


def summarize_host_footprint(report: Mapping[str, object]) -> str:
    """One-line human summary of a report, for ``status`` and doctor detail."""
    status = report.get("status")
    if status == "unmeasured":
        return f"unmeasured ({report.get('reason', 'no snapshot')})"
    return (
        f"{status} (mcp {report.get('mcp_server_count')}/{report.get('mcp_budget')}, "
        f"coordinators {report.get('coordinator_count')}/{report.get('coordinator_budget')}, "
        f"attached remote {report.get('attached_remote_exec_count')}, "
        f"mcp rss {report.get('total_mcp_rss_mb')} MB)"
    )


def _ps_snapshot(timeout_s: float) -> list[str]:
    executable = shutil.which(PS_ARGV[0])
    if executable is None:
        msg = "ps unavailable"
        raise _Unmeasured(msg)
    env = {"LC_ALL": "C", "PATH": os.environ.get("PATH", "")}
    try:
        completed = subprocess.run(  # noqa: S603 - fixed argv, no shell
            [executable, *PS_ARGV[1:]],
            capture_output=True,
            timeout=timeout_s,
            check=False,
            env=env,
            stdin=subprocess.DEVNULL,
        )
    except subprocess.TimeoutExpired as exc:
        msg = f"ps timed out after {timeout_s}s"
        raise _Unmeasured(msg) from exc
    except OSError as exc:
        msg = f"ps failed: {exc.__class__.__name__}"
        raise _Unmeasured(msg) from exc
    if completed.returncode != 0:
        msg = f"ps exited {completed.returncode}"
        raise _Unmeasured(msg)
    if len(completed.stdout) > MAX_PS_OUTPUT_BYTES:
        msg = f"ps output exceeds {MAX_PS_OUTPUT_BYTES} bytes"
        raise _Unmeasured(msg)
    return completed.stdout.decode("utf-8", errors="replace").splitlines()


def _parse(lines: Sequence[str]) -> list[_Proc]:
    if len(lines) > MAX_PROCESS_LINES:
        msg = f"process table exceeds {MAX_PROCESS_LINES} lines"
        raise _Unmeasured(msg)
    procs: list[_Proc] = []
    for line in lines:
        fields = line.split(None, 3)
        if len(fields) < 4 or not all(field.isdigit() for field in fields[:3]):
            continue  # header or malformed row
        argv = tuple(fields[3].split())
        procs.append(_Proc(int(fields[0]), int(fields[1]), int(fields[2]), argv))
    if not procs:
        msg = "no parseable process rows"
        raise _Unmeasured(msg)
    return procs


def _ancestors(pid: int, by_pid: Mapping[int, _Proc]) -> list[int]:
    seen = {pid}
    out: list[int] = []
    current = by_pid[pid].ppid
    while current in by_pid and current not in seen and len(out) < _MAX_ANCESTOR_DEPTH:
        out.append(current)
        seen.add(current)
        current = by_pid[current].ppid
    return out


def _has_ancestor_in(pid: int, by_pid: Mapping[int, _Proc], members: set[int]) -> bool:
    return any(ancestor in members for ancestor in _ancestors(pid, by_pid))


def _base(token: str) -> str:
    return token.strip("\"'").rstrip("/").rsplit("/", 1)[-1]


def _mcp_server(argv: Sequence[str]) -> str | None:
    for token in argv:
        server = _MCP_TOKEN_TO_SERVER.get(_base(token))
        if server is not None:
            return server
    return None


def _is_harness(argv: Sequence[str]) -> bool:
    if not argv:
        return False
    head = _base(argv[0])
    if head in _HARNESS_BINARIES:
        return True
    if head in _SCRIPT_HOSTS and len(argv) > 1:
        script = argv[1]
        return _base(script) in _HARNESS_BINARIES or any(marker in script for marker in _HARNESS_PACKAGE_MARKERS)
    return False


def _is_attached_remote_turn(argv: Sequence[str]) -> bool:
    for index, token in enumerate(argv[:-1]):
        if _base(token) == "remote_agent.sh":
            return argv[index + 1] == "build"
    return False


def _is_local_test(argv: Sequence[str]) -> bool:
    if not argv:
        return False
    head = _base(argv[0])
    if head in _TEST_TOOLS:
        return True
    if (_PYTHON_RE.match(head) or head in _SCRIPT_HOSTS) and len(argv) > 1:
        if argv[1] == "-m" and len(argv) > 2:
            return argv[2] in {"pytest", "py.test"}
        return _base(argv[1]) in _TEST_TOOLS
    return False


def _detached_backends(root: Path) -> tuple[list[str], str]:
    try:
        policy = load_remote_exec_mode(root)
    except ValueError:
        return [], "remote_exec_mode policy is unreadable; detached backends unknown (fix the manifest)."
    if policy is None:
        return [], ""
    backends = set(DETACHED_CONTROL_PLANE_BACKENDS) | set(policy.per_backend)
    detached = sorted(backend for backend in backends if policy.per_backend.get(backend, policy.default) == "detached")
    return detached, ""


def _unmeasured(
    reason: str,
    *,
    mcp_budget: int,
    coordinator_budget: int,
    detached_backends: list[str],
    execution_mode: str,
) -> HostFootprintReport:
    return HostFootprintReport(
        ok=False,
        status="unmeasured",
        mcp_server_count=0,
        mcp_budget=mcp_budget,
        over_mcp_budget=False,
        total_mcp_rss_mb=0.0,
        coordinator_count=0,
        coordinator_budget=coordinator_budget,
        attached_remote_exec_count=0,
        local_test_storm_pids=[],
        detached_backends=detached_backends,
        remediation=[f"host footprint unmeasured: {reason}; rerun doctor when ps is available."],
        mcp_servers_by_name={name: 0 for name in WORKBAY_MCP_SERVERS},
        execution_mode=execution_mode,
        reason=reason,
    )
