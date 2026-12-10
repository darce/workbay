"""Stdio MCP handshake probe: implementation note harness AND shared runtime authority.

This module has two roles:

1. **implementation note concurrent-boot harness.** ``concurrent_boot_trials`` fans
   :func:`probe_launch` out to ``parallelism`` simultaneous launches per trial —
   the thundering herd that drives the real boot-time tool-registration miss —
   and reports the pass rate plus the per-launch latency distribution (the
   ``_main`` CLI captures the ``uv run`` vs direct-venv baseline).
2. **Single-authority stdio MCP handshake probe.** :func:`probe_launch` is the
   only place in ``workbay-bootstrap`` that spawns an MCP server and speaks the
   JSON-RPC handshake. :mod:`workbay_bootstrap.mcp_health` delegates to it
   rather than duplicating protocol or process-spawning logic; the install /
   ``mcp-sync`` / ``adopt-worktree`` / ``doctor`` lifecycle commands call
   ``mcp_health`` (internal Stage 2C), so every lifecycle boot
   check reaches the server through this probe. :func:`run_bounded` is the
   matching bounded one-shot runner (used for the shim ``--check``
   failure-classification fallback).

A probe launches the server's stdio command, drives the minimal MCP handshake
(``initialize`` -> ``notifications/initialized`` -> ``tools/list``) under a
fixed wall-clock deadline measured from spawn, and classifies the launch as
*registered* (handshake completed and a non-empty tool set returned in time) or
*missed* (deadline overrun, empty tool set, crash, protocol violation, or
unspawnable).

Hardening (Fable 5.2 audit; canon RES-02 / RES-20 / OBS-08 / SECD-05):

* **Bounded I/O.** Stdout and stderr are read from the raw pipe fds with
  ``os.read`` behind a selector (POSIX) — never a buffered text ``readline`` —
  so a surviving descendant that keeps the pipe open can neither wedge a reader
  thread nor hang ``close()``. Every wait is sliced against the deadline and a
  single stdout line is capped at :data:`MAX_LINE_BYTES` (overlong ->
  ``handshake_error``).
* **Whole-tree teardown.** The launch runs in its own session; its process
  group id is recorded at spawn and teardown always signals the *group* — even
  when the leader already exited — ``SIGTERM`` -> bounded wait -> ``SIGKILL``,
  each guarded by a ``killpg(pgid, 0)`` liveness check. A successful probe
  first closes stdin and grants a short grace period so real servers exit
  cleanly. Teardown runs in a ``finally`` that covers everything after spawn
  (session construction included), so ``KeyboardInterrupt`` / ``SystemExit``
  / a selector ``OSError`` propagate only *after* the group is reaped.
* **Strict JSON-RPC.** Only a ``dict`` reply whose integer ``id`` matches and
  which carries no ``method`` (server-to-client requests are skipped) is
  accepted; its ``result`` must be an object and ``tools`` a list of tool
  objects.
* **Actionable diagnostics.** Stderr is drained continuously into a bounded
  :data:`STDERR_TAIL_BYTES` tail (never an unread pipe), and the tail plus the
  child's return code are attached to every failing :class:`ProbeResult`
  (structured fields, plus a ``detail`` whose embedded stderr portion is
  bounded to :data:`DETAIL_STDERR_CHARS` so the primary reason and
  ``returncode=`` always lead).

Stdlib only, on purpose: it must launch under a bare ``python3`` and stay
runnable in any checkout, mirroring the launcher shim it validates.
"""

from __future__ import annotations

import argparse
import json
import math
import os
import queue
import selectors
import signal
import subprocess
import threading
import time
from collections.abc import Mapping
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field

# Canonical (server_id, project_dir, console_script) for the two managed
# servers — mirrors mcp_servers.yaml / _build_local_default_mcp_servers.
HANDOFF = ("workbay-handoff-mcp", "packages/mcp-workbay-handoff", "mcp-workbay-handoff")
ORCHESTRATOR = (
    "workbay-orchestrator-mcp",
    "packages/mcp-workbay-orchestrator",
    "mcp-workbay-orchestrator",
)
_SERVERS = {"handoff": HANDOFF, "orchestrator": ORCHESTRATOR}

#: Hard cap on one newline-delimited stdout message (RES-02).
MAX_LINE_BYTES = 4 * 1024 * 1024
#: Bounded stderr tail kept for diagnostics (OBS-08).
STDERR_TAIL_BYTES = 4096
#: Raw read size per readiness event.
_READ_CHUNK = 65536
#: Max slice of one blocking wait, so leader exit is noticed promptly.
_POLL_SLICE_S = 0.05
#: Output still accepted after the leader exited (buffered pipe contents).
_LEADER_EXIT_GRACE_S = 0.25
#: Max stderr characters embedded in a failure ``detail`` (the full bounded
#: tail stays in ``ProbeResult.stderr_tail``).
DETAIL_STDERR_CHARS = 1000
#: Max characters of the primary failure reason embedded in a ``detail``.
_DETAIL_PRIMARY_CHARS = 1000
#: Grace between closing stdin and SIGTERM on a successful probe. Returns as
#: soon as the group is quiet, so a prompt exit costs nothing; the headroom is
#: for loaded hosts.
_STDIN_CLOSE_GRACE_S = 0.5
#: Bounded wait after each teardown signal.
_TERM_WAIT_S = 2.0
_KILL_WAIT_S = 2.0
#: Post-teardown stderr drain bound.
_FINAL_DRAIN_S = 0.5


@dataclass(frozen=True)
class LaunchSpec:
    """One way to launch a server: the command, forwarded args, and cwd.

    ``env`` (optional) is overlaid on the inherited environment.
    """

    server_id: str
    command: str
    args: list[str]
    cwd: str
    env: Mapping[str, str] | None = None


@dataclass(frozen=True)
class ProbeResult:
    """Outcome of a single launch probe.

    ``returncode`` and ``stderr_tail`` are diagnostics captured at teardown;
    ``detail`` embeds both on failure.
    """

    server_id: str
    registered: bool
    tool_count: int
    elapsed_s: float
    reason: str  # ok | timeout | no_tools | spawn_error | handshake_error | probe_error
    detail: str = ""
    returncode: int | None = None
    stderr_tail: str = ""


@dataclass(frozen=True)
class BoundedRunResult:
    """Outcome of :func:`run_bounded` (a one-shot, non-protocol command)."""

    returncode: int | None
    timed_out: bool
    stdout_tail: str
    stderr_tail: str
    elapsed_s: float
    spawn_error: str = ""
    #: Pipe / selector failure while draining (after spawn); the process group
    #: was still torn down and the tails hold whatever was read before it.
    io_error: str = ""


@dataclass(frozen=True)
class TrialSummary:
    """Aggregate of ``parallelism`` x ``trials`` probes of one spec."""

    server_id: str
    parallelism: int
    trials: int
    deadline_s: float
    total_launches: int
    registered_count: int
    missed_count: int
    pass_rate: float
    latencies_s: list[float] = field(default_factory=list)

    def percentile(self, q: float) -> float:
        """Nearest-rank percentile of the latency distribution (q in [0,1])."""
        if not self.latencies_s:
            return 0.0
        ordered = sorted(self.latencies_s)
        idx = min(len(ordered) - 1, max(0, round(q * (len(ordered) - 1))))
        return ordered[idx]

    @property
    def p50_s(self) -> float:
        return self.percentile(0.50)

    @property
    def p95_s(self) -> float:
        return self.percentile(0.95)

    @property
    def max_s(self) -> float:
        return max(self.latencies_s) if self.latencies_s else 0.0

    def as_dict(self) -> dict:
        return {
            "server_id": self.server_id,
            "parallelism": self.parallelism,
            "trials": self.trials,
            "deadline_s": self.deadline_s,
            "total_launches": self.total_launches,
            "registered_count": self.registered_count,
            "missed_count": self.missed_count,
            "pass_rate": round(self.pass_rate, 4),
            "p50_s": round(self.p50_s, 3),
            "p95_s": round(self.p95_s, 3),
            "max_s": round(self.max_s, 3),
        }


class _ProbeTimeout(Exception):
    """The handshake deadline elapsed."""


class _ProbeFailure(Exception):
    """Protocol violation or server death; message is the diagnostic."""


class _NoTools(Exception):
    """``tools/list`` returned an unusable (non-list) ``tools`` value."""


# --- bounded pipe pump --------------------------------------------------------


class _Tail:
    """Keep only the last ``limit`` bytes written."""

    def __init__(self, limit: int) -> None:
        self._limit = limit
        self._buf = bytearray()

    def add(self, data: bytes) -> None:
        self._buf += data
        if len(self._buf) > self._limit:
            del self._buf[: len(self._buf) - self._limit]

    def text(self) -> str:
        return self._buf.decode("utf-8", errors="replace").strip()


class _LineSplitter:
    """Split raw stdout bytes into lines, enforcing :data:`MAX_LINE_BYTES`."""

    def __init__(self, limit: int = MAX_LINE_BYTES) -> None:
        self._limit = limit
        self._partial = bytearray()

    def feed(self, data: bytes) -> list[bytes]:
        self._partial += data
        lines: list[bytes] = []
        while True:
            idx = self._partial.find(b"\n")
            if idx < 0:
                break
            if idx > self._limit:
                raise _ProbeFailure(f"stdout line exceeds {self._limit} bytes")
            lines.append(bytes(self._partial[:idx]))
            del self._partial[: idx + 1]
        if len(self._partial) > self._limit:
            raise _ProbeFailure(f"stdout line exceeds {self._limit} bytes")
        return lines


class _Pump:
    """Deadline-sliced reader over a child's raw stdout/stderr fds.

    POSIX uses a selector over the raw fds (no threads, so nothing can stay
    blocked after teardown). Elsewhere (Windows pipes are not selectable) a
    daemon reader thread per stream feeds a queue; both expose the same
    ``wait(timeout) -> [(stream, bytes)]`` contract where ``b""`` is EOF.
    """

    def __init__(self, streams: dict[str, int]) -> None:
        self.open: set[str] = set(streams)
        self._fds = dict(streams)
        self._selector: selectors.BaseSelector | None = None
        self._queue: queue.Queue[tuple[str, bytes]] | None = None
        if os.name == "posix":
            selector = selectors.DefaultSelector()
            try:
                for name, fd in streams.items():
                    selector.register(fd, selectors.EVENT_READ, name)
            except BaseException:
                selector.close()
                raise
            self._selector = selector
        else:  # pragma: no cover - exercised on Windows only
            self._queue = queue.Queue()
            for name, fd in streams.items():
                threading.Thread(target=self._reader, args=(name, fd), daemon=True).start()

    def _reader(self, name: str, fd: int) -> None:  # pragma: no cover - Windows
        assert self._queue is not None
        while True:
            try:
                data = os.read(fd, _READ_CHUNK)
            except OSError:
                data = b""
            self._queue.put((name, data))
            if not data:
                return

    def wait(self, timeout: float) -> list[tuple[str, bytes]]:
        if not self.open:
            if timeout > 0:
                time.sleep(min(timeout, _POLL_SLICE_S))
            return []
        events: list[tuple[str, bytes]] = []
        if self._selector is not None:
            for key, _mask in self._selector.select(max(0.0, timeout)):
                name = key.data
                try:
                    data = os.read(key.fd, _READ_CHUNK)
                except OSError:
                    data = b""
                if not data:
                    self._selector.unregister(key.fd)
                    self.open.discard(name)
                events.append((name, data))
            return events
        assert self._queue is not None  # pragma: no cover - Windows
        try:  # pragma: no cover - Windows
            item = self._queue.get(timeout=max(0.0, timeout))
        except queue.Empty:  # pragma: no cover - Windows
            return []
        while True:  # pragma: no cover - Windows
            events.append(item)
            if not item[1]:
                self.open.discard(item[0])
            try:
                item = self._queue.get_nowait()
            except queue.Empty:
                return events

    def close(self) -> None:
        if self._selector is not None:
            self._selector.close()
            self._selector = None


class _Session:
    """One spawned child plus its pump, stdout framing and stderr tail."""

    def __init__(self, proc: subprocess.Popen, deadline: float) -> None:
        self.proc = proc
        self.deadline = deadline
        assert proc.stdout is not None
        assert proc.stderr is not None
        self.pump = _Pump({"out": proc.stdout.fileno(), "err": proc.stderr.fileno()})
        self.lines = _LineSplitter()
        self.pending: list[bytes] = []
        self.stdout_tail = _Tail(STDERR_TAIL_BYTES)
        self.stderr = _Tail(STDERR_TAIL_BYTES)
        self.stdout_eof = False
        self._leader_exit_at: float | None = None

    def _absorb(self, events: list[tuple[str, bytes]], *, frame: bool) -> None:
        for name, data in events:
            if name == "err":
                self.stderr.add(data)
            elif not data:
                self.stdout_eof = True
            elif frame:
                self.pending.extend(self.lines.feed(data))
            else:
                self.stdout_tail.add(data)

    def next_line(self) -> bytes:
        """Return the next complete stdout line, honouring the deadline.

        Raises :class:`_ProbeTimeout` at the deadline and :class:`_ProbeFailure`
        on EOF, an overlong line, or a leader that exited while a descendant
        still holds stdout open (no reply can ever arrive).
        """
        while not self.pending:
            if self.stdout_eof:
                raise _ProbeFailure("server closed stdout (exited) before replying")
            now = time.monotonic()
            if now >= self.deadline:
                raise _ProbeTimeout()
            if self._leader_exit_at is None and self.proc.poll() is not None:
                self._leader_exit_at = now
            if self._leader_exit_at is not None and now - self._leader_exit_at > _LEADER_EXIT_GRACE_S:
                raise _ProbeFailure(
                    "server process exited before replying (a descendant still holds stdout)"
                )
            self._absorb(self.pump.wait(min(self.deadline - now, _POLL_SLICE_S)), frame=True)
        return self.pending.pop(0)

    def send(self, obj: dict) -> None:
        assert self.proc.stdin is not None
        # Handshake messages are far below PIPE_BUF and the pipe capacity, so a
        # write cannot block on a server that is not (yet) reading stdin.
        data = (json.dumps(obj) + "\n").encode("utf-8")
        try:
            self.proc.stdin.write(data)
            self.proc.stdin.flush()
        except (BrokenPipeError, ConnectionResetError, ValueError, OSError) as exc:
            raise _ProbeFailure(f"server closed stdin ({type(exc).__name__})") from exc

    def drain(self, budget_s: float) -> None:
        """Best-effort read of remaining output until EOF or ``budget_s``."""
        stop = time.monotonic() + budget_s
        while self.pump.open:
            remaining = stop - time.monotonic()
            if remaining <= 0:
                return
            self._absorb(self.pump.wait(min(remaining, _POLL_SLICE_S)), frame=False)

    def close(self) -> None:
        try:
            self.pump.close()
        finally:
            _close(self.proc)


# --- JSON-RPC handshake -------------------------------------------------------


def _matching_reply(line: bytes, expect_id: int) -> dict | None:
    """Return ``line`` decoded when it is the reply to ``expect_id``, else None.

    Non-JSON log lines, non-object messages, notifications, server-to-client
    requests (anything carrying ``method``) and replies to other ids are all
    skipped. ``bool`` ids are rejected even though ``True == 1`` in Python.
    """
    line = line.strip()
    if not line:
        return None
    try:
        msg = json.loads(line)
    except (ValueError, RecursionError):
        return None
    if not isinstance(msg, dict) or "method" in msg:
        return None
    msg_id = msg.get("id")
    if type(msg_id) is not int or msg_id != expect_id:
        return None
    return msg


def _request(session: _Session, msg_id: int, method: str, params: dict) -> dict:
    """Send one request; return its validated ``result`` object."""
    session.send({"jsonrpc": "2.0", "id": msg_id, "method": method, "params": params})
    while True:
        reply = _matching_reply(session.next_line(), msg_id)
        if reply is not None:
            break
    if "error" in reply:
        raise _ProbeFailure(f"{method} returned JSON-RPC error: {reply['error']!r}"[:1000])
    result = reply.get("result")
    if not isinstance(result, dict):
        raise _ProbeFailure(f"{method} reply has missing or non-object 'result'")
    return result


def _do_handshake(session: _Session) -> list[dict]:
    """Run initialize + tools/list; return the validated tool objects."""
    _request(
        session,
        1,
        "initialize",
        {
            "protocolVersion": "2024-11-05",
            "capabilities": {},
            "clientInfo": {"name": "mcp-boot-probe", "version": "0"},
        },
    )
    session.send({"jsonrpc": "2.0", "method": "notifications/initialized"})
    result = _request(session, 2, "tools/list", {})
    tools = result.get("tools")
    if not isinstance(tools, list):
        # A non-list tools value is an unusable surface -> classified as no_tools.
        raise _NoTools(f"tools/list 'tools' is {type(tools).__name__}, not a list")
    for index, tool in enumerate(tools):
        if not isinstance(tool, dict):
            raise _ProbeFailure(f"tools/list tools[{index}] is not an object")
        if not isinstance(tool.get("name"), str) or not tool["name"]:
            raise _ProbeFailure(f"tools/list tools[{index}] has no string 'name'")
    return tools


# --- process lifecycle --------------------------------------------------------


def _spawn(argv: list[str], cwd: str, env: Mapping[str, str] | None) -> subprocess.Popen:
    merged = None
    if env:
        merged = {**os.environ, **{str(k): str(v) for k, v in env.items()}}
    return subprocess.Popen(
        argv,
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,  # always drained by the pump into a bounded tail
        cwd=cwd,
        env=merged,
        bufsize=0,  # raw fds: no buffered reader lock to hang close()
        # Own the launch's process group so teardown reaps the uv-run
        # grandchild too, not just the uv parent (POSIX only).
        start_new_session=(os.name == "posix"),
    )


def _process_group(proc: subprocess.Popen) -> int | None:
    """The launch's pgid, recorded at spawn: ``proc.pid`` under a new session."""
    return proc.pid if os.name == "posix" else None


def _group_alive(pgid: int) -> bool:
    try:
        os.killpg(pgid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        # A group we cannot signal is not ours (recycled id) -> treat as gone.
        return False
    except OSError:
        return False
    return True


def _signal_group(pgid: int, sig: int) -> None:
    try:
        os.killpg(pgid, sig)
    except OSError:
        pass


def _wait_quiet(proc: subprocess.Popen, pgid: int | None, budget_s: float) -> None:
    """Wait up to ``budget_s`` for the leader to exit and the group to empty."""
    stop = time.monotonic() + budget_s
    while True:
        leader_done = proc.poll() is not None
        group_done = pgid is None or not _group_alive(pgid)
        if leader_done and group_done:
            return
        remaining = stop - time.monotonic()
        if remaining <= 0:
            return
        time.sleep(min(remaining, 0.02))


def _terminate(
    proc: subprocess.Popen, pgid: int | None = None, *, grace_s: float = 0.0
) -> None:
    """Tear down the launch: stdin EOF, then SIGTERM/SIGKILL the whole group.

    The group is checked and signalled even when the leader already exited — a
    grandchild that survives its leader still holds the stdio pipes (RES-20).
    Every group signal is guarded by a ``killpg(pgid, 0)`` liveness check so a
    drained group id is never signalled blindly.
    """
    try:
        if proc.stdin is not None:
            proc.stdin.close()
    except OSError:
        pass
    if grace_s > 0:
        _wait_quiet(proc, pgid, grace_s)
    if pgid is not None:
        if _group_alive(pgid):
            _signal_group(pgid, signal.SIGTERM)
            _wait_quiet(proc, pgid, _TERM_WAIT_S)
        if _group_alive(pgid):
            _signal_group(pgid, signal.SIGKILL)
            _wait_quiet(proc, pgid, _KILL_WAIT_S)
    elif proc.poll() is None:
        try:
            proc.terminate()
            proc.wait(timeout=_TERM_WAIT_S)
        except subprocess.TimeoutExpired:
            try:
                proc.kill()
                proc.wait(timeout=_KILL_WAIT_S)
            except (OSError, subprocess.TimeoutExpired):
                pass
        except OSError:
            pass
    try:
        proc.wait(timeout=_KILL_WAIT_S)
    except subprocess.TimeoutExpired:
        pass


def _close(proc: subprocess.Popen) -> None:
    for stream in (proc.stdin, proc.stdout, proc.stderr):
        try:
            if stream is not None:
                stream.close()
        except OSError:
            pass


def _deadline_budget(start: float, deadline_s: float, now: float) -> float:
    """Handshake budget left, charging time already elapsed since launch.

    The deadline must cover process spawn too (the real MCP client times from
    process launch), so the remaining budget is ``deadline_s`` minus the time
    spent spawning. Never negative.
    """
    return max(0.0, deadline_s - (now - start))


def format_diagnostics(detail: str, returncode: int | None, stderr_tail: str) -> str:
    """``<detail>; returncode=N[; stderr_tail=…'<end>']`` with bounded parts.

    The primary ``detail`` is head-bounded and always leads, followed by
    ``returncode=``; only the *stderr* portion is tail-bounded (to
    :data:`DETAIL_STDERR_CHARS`), so no consumer ever has to front-truncate
    the string and lose the reason or return code (OBS-08).
    """
    if len(detail) > _DETAIL_PRIMARY_CHARS:
        detail = detail[:_DETAIL_PRIMARY_CHARS] + "…"
    parts = [detail, f"returncode={returncode}"]
    if stderr_tail:
        tail = stderr_tail[-DETAIL_STDERR_CHARS:]
        elided = "…" if len(tail) < len(stderr_tail) else ""
        parts.append(f"stderr_tail={elided}{tail!r}")
    return "; ".join(parts)


def _teardown(
    proc: subprocess.Popen,
    pgid: int | None,
    session: _Session | None,
    *,
    grace_s: float,
    drain: bool,
) -> None:
    """Reap the whole launch group, then release every fd (RES-20).

    Called from a ``finally``: the group is signalled even when the session
    was never constructed, and the pipes are closed even when teardown itself
    is interrupted.
    """
    if pgid is None:
        # Interrupted before the guarded block recorded it: the launch still
        # leads its own session, so its pgid is the leader pid.
        pgid = _process_group(proc)
    try:
        _terminate(proc, pgid, grace_s=grace_s)
        if drain and session is not None:
            try:
                session.drain(_FINAL_DRAIN_S)
            except OSError:
                # Post-teardown drain is best-effort: a closed / invalid fd
                # must never escape as a raw, unclassified exception.
                pass
    finally:
        if session is not None:
            session.close()
        else:
            _close(proc)


def probe_launch(spec: LaunchSpec, *, deadline_s: float) -> ProbeResult:
    """Launch ``spec`` and classify its boot handshake under ``deadline_s``.

    Ordinary failures are classified into the returned :class:`ProbeResult`.
    ``BaseException`` interrupts (``KeyboardInterrupt``, ``SystemExit``)
    propagate — but only after the launch's whole process group is reaped.
    """
    t0 = time.monotonic()
    if not (isinstance(deadline_s, (int, float)) and math.isfinite(deadline_s) and deadline_s > 0):
        return ProbeResult(spec.server_id, False, 0, 0.0, "probe_error", f"invalid deadline_s: {deadline_s!r}")
    session: _Session | None = None
    pgid: int | None = None
    tools: list[dict] = []
    # Pessimistic until the handshake verdict is in: an interrupt that escapes
    # below gets the no-grace, immediate group teardown.
    reason, detail = "probe_error", "probe interrupted"
    elapsed = 0.0
    try:
        proc = _spawn([spec.command, *spec.args], spec.cwd, spec.env)
    except (OSError, ValueError) as exc:
        return ProbeResult(
            spec.server_id, False, 0, time.monotonic() - t0, "spawn_error", str(exc)
        )
    try:
        # Nothing sits unguarded between spawn and teardown: the pgid is
        # recorded first thing inside the guarded block.
        pgid = _process_group(proc)
        try:
            session = _Session(proc, t0 + deadline_s)  # deadline charges spawn time (A2)
            tools = _do_handshake(session)
            reason, detail = ("ok", "") if tools else ("no_tools", "tools/list returned empty")
        except _ProbeTimeout:
            reason, detail = "timeout", f"no handshake within {deadline_s}s"
        except _NoTools as exc:
            reason, detail = "no_tools", str(exc)
        except _ProbeFailure as exc:
            reason, detail = "handshake_error", str(exc)
        except Exception as exc:  # noqa: BLE001 -- report, don't crash the probe
            reason = "handshake_error" if session is not None else "probe_error"
            detail = f"{type(exc).__name__}: {exc}"
        elapsed = time.monotonic() - t0
    finally:
        _teardown(
            proc,
            pgid,
            session,
            grace_s=_STDIN_CLOSE_GRACE_S if reason == "ok" else 0.0,
            drain=reason != "ok",
        )
    if reason == "ok":
        return ProbeResult(spec.server_id, True, len(tools), elapsed, "ok", returncode=proc.returncode)
    stderr_tail = session.stderr.text() if session is not None else ""
    return ProbeResult(
        spec.server_id,
        False,
        0,
        elapsed,
        reason,
        format_diagnostics(detail, proc.returncode, stderr_tail),
        returncode=proc.returncode,
        stderr_tail=stderr_tail,
    )


def run_bounded(
    argv: list[str],
    *,
    cwd: str,
    timeout_s: float,
    env: Mapping[str, str] | None = None,
) -> BoundedRunResult:
    """Run a one-shot command with the probe's bounded-I/O + group teardown.

    Stdin is closed immediately; stdout/stderr are drained into bounded tails;
    at ``timeout_s`` (or once the leader exits) the whole process group is
    reaped, so a descendant holding a pipe can never hang the caller. An
    ``OSError`` while selecting / draining is classified into ``io_error``
    (returned after teardown, never raised raw); any other exception
    (``KeyboardInterrupt`` included) propagates only after that group teardown.
    """
    t0 = time.monotonic()
    session: _Session | None = None
    pgid: int | None = None
    timed_out = False
    io_error = ""
    try:
        proc = _spawn(argv, cwd, env)
    except (OSError, ValueError) as exc:
        return BoundedRunResult(None, False, "", "", time.monotonic() - t0, spawn_error=str(exc))
    try:
        pgid = _process_group(proc)
        try:
            session = _Session(proc, t0 + max(0.0, timeout_s))
        except OSError as exc:
            # Pipe/selector setup failed after the spawn: classify it (the
            # group is still reaped below) instead of escaping raw.
            detail = f"session setup failed: {type(exc).__name__}: {exc}"
            return BoundedRunResult(None, False, "", "", time.monotonic() - t0, spawn_error=detail)
        try:
            if proc.stdin is not None:
                proc.stdin.close()
        except OSError:
            pass
        try:
            while session.pump.open:
                now = time.monotonic()
                if now >= session.deadline:
                    timed_out = proc.poll() is None
                    break
                if proc.poll() is not None:
                    session.drain(_LEADER_EXIT_GRACE_S)
                    break
                session._absorb(session.pump.wait(min(session.deadline - now, _POLL_SLICE_S)), frame=False)
        except OSError as exc:
            # A selector / pipe fault mid-drain is classified, not raised raw
            # (RES-20 / OBS-08); the group is still reaped below.
            io_error = f"run_bounded I/O failed: {type(exc).__name__}: {exc}"
        if not timed_out and not io_error:
            # Pipes closed (or leader gone): give the leader its remaining budget.
            _wait_quiet(proc, None, max(0.0, session.deadline - time.monotonic()))
            timed_out = proc.poll() is None
    finally:
        _teardown(proc, pgid, session, grace_s=0.0, drain=not io_error)
    return BoundedRunResult(
        returncode=proc.returncode,
        timed_out=timed_out,
        stdout_tail=session.stdout_tail.text(),
        stderr_tail=session.stderr.text(),
        elapsed_s=time.monotonic() - t0,
        io_error=io_error,
    )


def concurrent_boot_trials(
    spec: LaunchSpec, *, parallelism: int, trials: int, deadline_s: float
) -> TrialSummary:
    """Run ``trials`` rounds of ``parallelism`` simultaneous probes of ``spec``.

    Each round launches ``parallelism`` servers at once — the boot thundering
    herd — so the aggregate pass rate reflects contention, not a single
    uncontended launch (which is why ``claude mcp list`` looks healthy).
    """
    if parallelism < 1 or trials < 1:
        raise ValueError("parallelism and trials must both be >= 1")
    results: list[ProbeResult] = []
    for _ in range(trials):
        with ThreadPoolExecutor(max_workers=parallelism) as pool:
            futures = [
                pool.submit(probe_launch, spec, deadline_s=deadline_s)
                for _ in range(parallelism)
            ]
            for future in futures:
                try:
                    results.append(future.result())
                except Exception as exc:  # noqa: BLE001 -- one bad probe must not abort the round
                    results.append(
                        ProbeResult(
                            spec.server_id, False, 0, 0.0, "probe_error", str(exc)
                        )
                    )

    total = len(results)
    registered = sum(1 for r in results if r.registered)
    return TrialSummary(
        server_id=spec.server_id,
        parallelism=parallelism,
        trials=trials,
        deadline_s=deadline_s,
        total_launches=total,
        registered_count=registered,
        missed_count=total - registered,
        pass_rate=(registered / total) if total else 0.0,
        latencies_s=[r.elapsed_s for r in results],
    )


# --- real-launcher spec builders (used by the baseline CLI) ----------------


def uvrun_spec(repo_root: str, server: tuple[str, str, str]) -> LaunchSpec:
    """The current (slow) ``uv run --no-sync --project`` launcher."""
    server_id, project, console = server
    return LaunchSpec(
        server_id=server_id,
        command="uv",
        args=[
            "run",
            "--no-sync",
            "--project",
            project,
            console,
            "--workspace-root",
            ".",
            "serve-stdio",
        ],
        cwd=repo_root,
    )


def direct_spec(repo_root: str, server: tuple[str, str, str]) -> LaunchSpec:
    """The direct per-package venv console script — the shim's fast path.

    Resolves the POSIX ``bin/<console>`` or Windows ``Scripts/<console>.exe``
    layout: whichever exists, else the host-default, so the harness probes the
    real script on either platform (the shim it validates is cross-platform).
    """
    server_id, project, console = server
    venv = os.path.join(repo_root, project, ".venv")
    posix = os.path.join(venv, "bin", console)
    windows = os.path.join(venv, "Scripts", f"{console}.exe")
    if os.path.exists(posix):
        script = posix
    elif os.path.exists(windows):
        script = windows
    else:
        script = windows if os.name == "nt" else posix
    return LaunchSpec(
        server_id=server_id,
        command=script,
        args=["--workspace-root", ".", "serve-stdio"],
        cwd=repo_root,
    )


def _main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="implementation note MCP concurrent-boot probe")
    parser.add_argument("--repo", default=os.getcwd(), help="workspace root")
    parser.add_argument(
        "--server", choices=[*_SERVERS, "both"], default="both"
    )
    parser.add_argument("--mode", choices=["uvrun", "direct", "both"], default="both")
    parser.add_argument("--parallelism", type=int, default=8)
    parser.add_argument("--trials", type=int, default=5)
    parser.add_argument("--deadline", type=float, default=30.0)
    args = parser.parse_args(argv)
    if args.parallelism < 1 or args.trials < 1:
        parser.error("--parallelism and --trials must both be >= 1")

    repo = os.path.abspath(args.repo)
    servers = list(_SERVERS.values()) if args.server == "both" else [_SERVERS[args.server]]
    modes = ["uvrun", "direct"] if args.mode == "both" else [args.mode]
    builders = {"uvrun": uvrun_spec, "direct": direct_spec}

    report = []
    for server in servers:
        for mode in modes:
            spec = builders[mode](repo, server)
            summary = concurrent_boot_trials(
                spec,
                parallelism=args.parallelism,
                trials=args.trials,
                deadline_s=args.deadline,
            )
            row = summary.as_dict()
            row["mode"] = mode
            report.append(row)
    print(json.dumps(report, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(_main())
