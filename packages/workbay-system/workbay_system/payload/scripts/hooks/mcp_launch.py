#!/usr/bin/env python3
"""Stdlib MCP launcher: qualified native workspace, same-Git primary, then tools.

The WorkBay consoles must own and import the required public core contracts in
one interpreter environment. Executability, name and version are insufficient.
Missing capabilities fail with a typed setup-recovery message, including for
init-state; resolution never runs uv or accesses the network. Explicit argv and
the child launch cwd are preserved. The external-binary router is independent.
"""

from __future__ import annotations

import os
import shlex
import shutil
import subprocess
import sys

from _native_runtime import NativeRuntimeUnavailable, git_roots, recheck_console, select_console, uv_tool_bin_dirs

# server-id -> (project dir, console script, forwarded args). Mirrors
# mcp_servers.yaml / _build_local_default_mcp_servers.
SERVERS: dict[str, dict] = {
    "workbay-handoff-mcp": {
        "project": "packages/mcp-workbay-handoff",
        "console": "mcp-workbay-handoff",
        "args": ["--workspace-root", ".", "serve-stdio"],
    },
    "workbay-orchestrator-mcp": {
        "project": "packages/mcp-workbay-orchestrator",
        "console": "mcp-workbay-orchestrator",
        "args": ["--workspace-root", ".", "serve-stdio"],
    },
    "codebase-graph-mcp": {
        "kind": "external-binary",
        "binary": "codebase-memory-mcp",
        "binary_env": "CODEBASE_MEMORY_MCP",
        "args": [],
    },
}


def _git_repo_root() -> str:
    roots = git_roots(os.getcwd())
    return roots[0] if roots else ""


def _primary_checkout_root(repo_root: str) -> str:
    """Root of the *primary* checkout (parent of the shared git dir).

    A linked worktree (feature / review / harness-session) often has no
    ``.venv`` of its own, but the primary checkout does. ``git rev-parse
    --git-common-dir`` resolves to the shared ``.git`` regardless of which
    worktree we are in; its parent is the primary checkout root. Mirrors the
    ``_interp.py`` idiom so the shim heals the same multi-worktree case. Empty
    on failure (graceful no-op).
    """
    roots = git_roots(repo_root)
    return roots[-1] if roots else ""


def _console_path(repo_root: str, project: str, console: str) -> str:
    """Qualified native console; keep implementation note's Git-only venv anchoring."""
    roots = git_roots(repo_root)
    tools = [
        os.path.join(directory, *rel)
        for directory in _uv_tool_bin_dirs()
        for rel in ((console,), ("bin", console), ("Scripts", console + ".exe"))
    ]
    return select_console(console, roots, tools=tools, workspace=repo_root)


def _uv_tool_bin_dirs() -> list[str]:
    """uv's default ``uv tool install`` bin-dir resolution order.

    ``uv tool install`` places console scripts in the first available of:
    ``UV_TOOL_BIN_DIR``, then ``$XDG_BIN_HOME``, then ``$XDG_DATA_HOME/../bin``,
    then ``~/.local/bin``. The shim must probe the same candidates in the same
    order: the harness MCP-launch env frequently has ``UV_TOOL_BIN_DIR`` unset
    while ``XDG_BIN_HOME`` / ``XDG_DATA_HOME`` are set, so a correctly-installed
    console lives under an XDG path the single-probe form missed (→ a false
    "MCP server binaries not installed"). Returns absolute candidate dirs,
    order-preserving and de-duplicated, with ``~/.local/bin`` as the tail.
    """
    return uv_tool_bin_dirs()


def _external_binary_path(binary: str) -> str:
    """Resolve a prebuilt external binary from PATH and uv-tool bin dirs.

    Probes, in order: ``shutil.which`` on PATH, then the uv-tool default bin-dir
    order (``_tool_console_path``). Stdlib-only on purpose.
    """
    which = shutil.which(binary)
    if which and os.path.exists(which) and (os.name == "nt" or os.access(which, os.X_OK)):
        return which
    return _tool_console_path(binary)


def _tool_console_path(console: str) -> str:
    """Console script installed by ``uv tool install`` (Q5 one-time setup).

    Probes uv's default tool bin-dir order (see ``_uv_tool_bin_dirs``) for the
    console under POSIX (``<dir>/<console>`` or ``<dir>/bin/<console>``) or
    Windows (``<dir>/Scripts/<console>.exe``) layouts. A candidate must exist
    *and* be executable (POSIX).
    """
    candidates: list[str] = []
    for bin_dir in _uv_tool_bin_dirs():
        candidates.extend(
            (
                os.path.join(bin_dir, console),
                os.path.join(bin_dir, "bin", console),
                os.path.join(bin_dir, "Scripts", f"{console}.exe"),
            )
        )
    for candidate in candidates:
        if os.path.exists(candidate) and (os.name == "nt" or os.access(candidate, os.X_OK)):
            return candidate
    return ""


def _console_python(console_path: str) -> str:
    """Return the interpreter embedded in an installed console script.

    ``uv tool`` and virtualenv POSIX entrypoints carry an absolute Python
    shebang.  Reading that shebang lets diagnostics ask the selected
    environment for its own distribution metadata without running the console
    itself (which may start a stdio server).  Windows launchers use the sibling
    ``python.exe``.
    """
    if not console_path:
        return ""
    parent = os.path.dirname(console_path)
    if os.name == "nt" or console_path.lower().endswith(".exe"):
        candidate = os.path.join(parent, "python.exe")
        return candidate if os.path.exists(candidate) else ""
    try:
        with open(console_path, "rb") as stream:
            first_line = stream.readline(4096).decode("utf-8", errors="replace")
    except OSError:
        return ""
    if not first_line.startswith("#!"):
        return ""
    try:
        command = shlex.split(first_line[2:].strip())
    except ValueError:
        return ""
    if not command:
        return ""
    interpreter = command[0]
    if os.path.basename(interpreter) == "env":
        args = command[1:]
        if args[:1] == ["-S"]:
            args = args[1:]
        if not args:
            return ""
        interpreter = shutil.which(args[0]) or ""
    return interpreter if interpreter and os.path.exists(interpreter) else ""


def _console_distribution_version(console_path: str, distribution: str) -> str:
    """Return ``distribution``'s version from ``console_path``'s environment."""
    interpreter = _console_python(console_path)
    if not interpreter:
        return ""
    code = "from importlib.metadata import version; import sys; print(version(sys.argv[1]))"
    try:
        proc = subprocess.run(
            [interpreter, "-c", code, distribution],
            capture_output=True,
            text=True,
            timeout=5,
        )
    except (OSError, subprocess.SubprocessError):
        return ""
    if proc.returncode != 0:
        return ""
    return proc.stdout.strip().splitlines()[0] if proc.stdout.strip() else ""


def resolved_builds(server_id: str, repo_root: str) -> dict[str, str]:
    """Describe the launcher-selected and uv-tool builds for ``server_id``.

    This is the shared authority used by update and doctor.  Crucially it
    resolves ``spec['console']`` -- the executable the launcher actually execs
    -- rather than probing the differently named server id.
    """
    spec = SERVERS.get(server_id)
    if spec is None:
        raise ValueError(f"unknown MCP server id: {server_id!r}")
    if spec.get("kind") == "external-binary":
        return {}
    console = str(spec["console"])
    distribution = os.path.basename(str(spec["project"]))
    try:
        repo_console = _console_path(repo_root, str(spec["project"]), console)
        error = ""
    except NativeRuntimeUnavailable as exc:
        repo_console, error = "", str(exc)
    tool_console = _tool_console_path(console)
    launcher_console = repo_console
    return {
        "server_id": server_id,
        "console": console,
        "launcher_path": launcher_console,
        "launcher_error": error,
        "launcher_version": _console_distribution_version(launcher_console, distribution),
        "uv_tool_path": tool_console,
        "uv_tool_version": _console_distribution_version(tool_console, distribution),
    }


def resolve_launch(server_id: str, repo_root: str, extra_args: list[str] | None = None) -> list[str]:
    """Return the argv to exec for ``server_id``.

      ``extra_args`` (the launcher's own ``argv[2:]``) override the default
      ``spec["args"]`` when present, so non-serve invocations forward through.
      The ``.mcp.json`` server-launch form passes only the id, so it keeps the
      default ``--workspace-root . serve-stdio`` args; the bootstrap provisioning
      call ``mcp_launch.py <id> --workspace-root <p> --state-dir <p>/.task-state
      init-state`` forwards its args so the console runs ``init-state`` instead of
      silently booting the stdio server (which has no stdin here and hangs the
      caller until its timeout).

      Q5 (Dist-1): no per-session ``uv run`` fallback — workspace ``.venv`` or
    ``uv tool`` install only; otherwise fail loud with the setup one-liner.
    """
    spec = SERVERS.get(server_id)
    if spec is None:
        raise ValueError(f"unknown MCP server id: {server_id!r}")
    forwarded = list(extra_args) if extra_args else list(spec["args"])
    if spec.get("kind") == "external-binary":
        binary = spec.get("binary")
        if not binary:
            raise ValueError(f"external-binary server {server_id!r} missing 'binary' key")
        binary_env = spec.get("binary_env")
        override = os.environ.get(binary_env, "").strip() if binary_env else ""
        if override:
            script = os.path.expanduser(override)
            if not os.path.isfile(script) or not os.access(script, os.X_OK):
                raise ValueError(f"{binary_env}={override!r} must name an executable regular file")
            # Keep the validated path across the launcher's chdir and execvp.
            return [os.path.join(os.getcwd(), script), *forwarded]
        script = _external_binary_path(binary)
        if script:
            return [script, *forwarded]
        raise ValueError(
            f"MCP server {server_id!r} not installed — install {binary!r} to PATH (e.g. ~/.local/bin) and retry"
        )
    script = _console_path(repo_root, spec["project"], spec["console"])
    return [script, *forwarded]


def _project_roots(repo_root: str) -> list[str]:
    """Repo root plus overlay clone roots that may carry in-tree packages."""
    roots = [repo_root]
    for sub in ((".workbay", "remote"), (".workbay", "clone")):
        candidate = os.path.join(repo_root, *sub)
        if os.path.isdir(candidate):
            roots.append(candidate)
    primary = _primary_checkout_root(repo_root)
    if primary and primary not in roots:
        roots.append(primary)
    return roots


# ---------------------------------------------------------------------------
# ``--verify``: bounded live MCP stdio handshake against the resolved launch.
#
# Everything below is only reached through ``--verify``; its extra stdlib
# modules (json, math, queue, re, signal, threading, time) are imported inside
# the functions so the default exec path and ``--check`` keep their startup
# cost unchanged.
#
# Budget split [RES-02]: ``--timeout`` (0 < t <= 120, default 30) bounds the
# handshake phase measured from ``Popen``. Resolution (``resolve_launch`` /
# ``recheck_console``) runs before that and carries its own bounded
# native-runtime budget (``_native_runtime.probe_budget_seconds``), exactly as
# on the exec path. Teardown is separately bounded (see ``_verify_teardown``).
# ---------------------------------------------------------------------------

VERIFY_DEFAULT_TIMEOUT = 30.0
VERIFY_MAX_TIMEOUT = 120.0
VERIFY_MAX_LINE = 4 * 1024 * 1024  # per JSON-RPC line on the server's stdout
VERIFY_STDERR_TAIL = 4096  # bytes of server stderr kept for diagnostics
VERIFY_EOF_GRACE = 0.5  # clean MCP stdio shutdown after stdin EOF
VERIFY_TERM_GRACE = 2.0  # group SIGTERM -> SIGKILL escalation window
VERIFY_KILL_GRACE = 2.0  # wait for the group to vanish after SIGKILL
VERIFY_EXIT_GRACE = 0.5  # leader gone with stdout still silent -> fail
VERIFY_POLL = 0.05
VERIFY_PROTOCOL_VERSION = "2025-06-18"
_VERIFY_USAGE = "usage: mcp_launch.py --verify <server-id> [--timeout <seconds>] [--json]"


class _VerifyFailure(Exception):
    def __init__(self, reason: str, detail: str):
        super().__init__(detail)
        self.reason = reason
        self.detail = detail


def _parse_verify_timeout(raw: str) -> float:
    """Strict decimal seconds: ASCII digits with an optional fraction only."""
    import math
    import re

    if not re.fullmatch(r"(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+)", raw):
        raise ValueError(f"--timeout must be a plain decimal number of seconds, got {raw!r}")
    value = float(raw)
    if not math.isfinite(value) or value <= 0 or value > VERIFY_MAX_TIMEOUT:
        raise ValueError(f"--timeout must satisfy 0 < seconds <= {VERIFY_MAX_TIMEOUT:g}, got {raw!r}")
    return value


def _parse_verify_args(args: list[str]) -> tuple[str | None, float, bool, str]:
    """Return ``(server_id, timeout, as_json, usage_error)`` for ``--verify``.

    ``as_json`` is reported even when parsing fails so a ``--json`` caller
    always receives typed JSON [SECD-05].
    """
    as_json = "--json" in args
    server_id: str | None = None
    timeout: float | None = None
    error = ""
    index = 0
    while index < len(args) and not error:
        arg = args[index]
        index += 1
        if arg == "--json":
            continue
        if arg == "--timeout":
            if index >= len(args):
                error = "--timeout requires a value"
            elif timeout is not None:
                error = "--timeout given more than once"
            else:
                try:
                    timeout = _parse_verify_timeout(args[index])
                except ValueError as exc:
                    error = str(exc)
                index += 1
            continue
        if arg.startswith("-"):
            error = f"unknown option {arg!r}"
        elif server_id is None:
            server_id = arg
        else:
            error = f"unexpected extra argument {arg!r}"
    if not error and server_id is None:
        error = "--verify requires a <server-id>"
    return server_id, VERIFY_DEFAULT_TIMEOUT if timeout is None else timeout, as_json, error


def _verify_stdout_reader(fd: int, out_q, cap: int) -> None:
    """Raw ``os.read`` line splitter; owns and closes ``fd``.

    Raw reads (not ``TextIOWrapper.readline``) mean no buffered-reader lock is
    held, so the main thread never deadlocks closing a stream a reader is
    blocked on; the reader closes its own fd when the pipe reaches EOF.
    """
    buf = bytearray()
    scanned = 0
    try:
        while True:
            try:
                chunk = os.read(fd, 65536)
            except OSError as exc:
                out_q.put(("error", str(exc)))
                return
            if not chunk:
                if buf:
                    out_q.put(("line", bytes(buf)))
                out_q.put(("eof", None))
                return
            buf += chunk
            while True:
                newline = buf.find(b"\n", scanned)
                if newline < 0:
                    scanned = len(buf)
                    break
                if newline > cap:
                    out_q.put(("overflow", newline))
                    return
                out_q.put(("line", bytes(buf[:newline])))
                del buf[: newline + 1]
                scanned = 0
            if len(buf) > cap:
                out_q.put(("overflow", len(buf)))
                return
    finally:
        os.close(fd)


def _verify_stderr_reader(fd: int, tail: bytearray, lock, cap: int) -> None:
    """Drain stderr (so the server never blocks on it), keeping a bounded tail."""
    try:
        while True:
            try:
                chunk = os.read(fd, 65536)
            except OSError:
                return
            if not chunk:
                return
            with lock:
                tail += chunk
                if len(tail) > cap:
                    del tail[: len(tail) - cap]
    finally:
        os.close(fd)


def _verify_group_alive(pgid: int) -> bool:
    try:
        os.killpg(pgid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return False  # not ours to signal (or recycled); never escalate
    return True


def _verify_signal_group(pgid: int, sig: int) -> None:
    try:
        os.killpg(pgid, sig)
    except (ProcessLookupError, PermissionError):
        return


def _verify_wait_gone(proc, pgid: int | None, seconds: float) -> bool:
    """Bounded wait until the leader is reaped and (POSIX) its group is empty."""
    import time

    deadline = time.monotonic() + seconds
    while True:
        leader_done = proc.poll() is not None
        if leader_done and (pgid is None or not _verify_group_alive(pgid)):
            return True
        if time.monotonic() >= deadline:
            return False
        time.sleep(VERIFY_POLL)


def _verify_teardown(proc, pgid: int | None, stdin_fd: int | None, clean: bool) -> None:
    """Bounded, exception-safe teardown of the whole server process group [RES-20].

    1. Close stdin first: MCP stdio servers shut down on EOF. Give a short
       grace only when the probe finished normally.
    2. Group SIGTERM if the leader or any group member is still present.
    3. Group SIGKILL, but only after ``killpg(pgid, 0)`` proves the group still
       exists (covers leader-exited/grandchild-alive and narrows pgid reuse).
    4. Bounded final reap of the leader.
    """
    import signal
    import subprocess as _subprocess

    if stdin_fd is not None:
        try:
            os.close(stdin_fd)
        except OSError:
            pass
    if clean and _verify_wait_gone(proc, pgid, VERIFY_EOF_GRACE):
        return
    if pgid is None:
        if proc.poll() is None:
            proc.terminate()
        if not _verify_wait_gone(proc, None, VERIFY_TERM_GRACE) and proc.poll() is None:
            proc.kill()
            _verify_wait_gone(proc, None, VERIFY_KILL_GRACE)
    else:
        proc.poll()  # reap a dead leader first so its zombie doesn't look alive
        if proc.returncode is None or _verify_group_alive(pgid):
            _verify_signal_group(pgid, signal.SIGTERM)
            if not _verify_wait_gone(proc, pgid, VERIFY_TERM_GRACE) and _verify_group_alive(pgid):
                _verify_signal_group(pgid, signal.SIGKILL)
                _verify_wait_gone(proc, pgid, VERIFY_KILL_GRACE)
    try:
        proc.wait(timeout=VERIFY_POLL * 4)
    except _subprocess.TimeoutExpired:
        return


def _verify_handshake(write, recv) -> int:
    """Run ``initialize`` -> ``notifications/initialized`` -> ``tools/list``.

    Returns the tool count; raises ``_VerifyFailure`` on any protocol defect.
    """
    import json

    def send(message: dict) -> None:
        write((json.dumps(message, separators=(",", ":")) + "\n").encode("utf-8"))

    def await_reply(expected_id: int, method: str) -> dict:
        while True:
            line = recv(method)
            if not line.strip():
                continue
            try:
                msg = json.loads(line)
            except (ValueError, RecursionError) as exc:
                raise _VerifyFailure(
                    "handshake_error", f"non-JSON line on stdout awaiting {method}: {exc}"
                ) from None
            if not isinstance(msg, dict):
                raise _VerifyFailure(
                    "handshake_error", f"non-object JSON-RPC message awaiting {method}: {type(msg).__name__}"
                )
            # Notifications and server->client requests carry "method"; a
            # request may even reuse our id. Only a true response matches.
            if "method" in msg:
                continue
            reply_id = msg.get("id")
            if type(reply_id) is int and reply_id == expected_id:
                return msg

    def result_of(msg: dict, method: str) -> dict:
        if "error" in msg:
            raise _VerifyFailure("handshake_error", f"{method} returned JSON-RPC error: {msg['error']!r}"[:1024])
        result = msg.get("result")
        if not isinstance(result, dict):
            raise _VerifyFailure("handshake_error", f"{method} reply has no object 'result'")
        return result

    send(
        {
            "jsonrpc": "2.0",
            "id": 1,
            "method": "initialize",
            "params": {
                "protocolVersion": VERIFY_PROTOCOL_VERSION,
                "capabilities": {},
                "clientInfo": {"name": "workbay-mcp-launch-verify", "version": "1"},
            },
        }
    )
    result_of(await_reply(1, "initialize"), "initialize")
    send({"jsonrpc": "2.0", "method": "notifications/initialized"})
    send({"jsonrpc": "2.0", "id": 2, "method": "tools/list", "params": {}})
    tools = result_of(await_reply(2, "tools/list"), "tools/list").get("tools")
    if not isinstance(tools, list):
        raise _VerifyFailure("handshake_error", f"tools/list 'tools' is not a list: {type(tools).__name__}")
    if not tools:
        raise _VerifyFailure("no_tools", "tools/list returned an empty 'tools' list")
    bad = [index for index, tool in enumerate(tools) if not isinstance(tool, dict)]
    if bad:
        raise _VerifyFailure("handshake_error", f"tools/list entries are not objects at indexes {bad[:8]}")
    return len(tools)


def _verify_server(server_id: str, timeout: float) -> tuple[str | None, str, str | None, int | None]:
    """Resolve like the exec path, spawn without a shell, probe, always reap.

    Returns ``(reason, detail, executable, tool_count)``; ``reason`` is
    ``None`` on success.
    """
    import queue
    import signal
    import subprocess as _subprocess
    import threading
    import time

    if server_id not in SERVERS:
        return "unknown_server", f"unknown MCP server id: {server_id!r}", None, None
    repo_root = _git_repo_root() or os.getcwd()
    from _envfile import load_embedding_env

    load_embedding_env(repo_root)
    try:
        cmd = resolve_launch(server_id, repo_root)
        if SERVERS[server_id].get("kind") != "external-binary":
            recheck_console(cmd[0])
    except ValueError as exc:  # NativeRuntimeUnavailable is a ValueError
        return "resolve_error", str(exc), None, None
    executable = cmd[0]

    cancelled: list[int] = []
    previous: dict[int, object] = {}
    if threading.current_thread() is threading.main_thread():
        for name in ("SIGTERM", "SIGHUP"):
            signum = getattr(signal, name, None)
            if signum is None:
                continue
            try:
                previous[signum] = signal.signal(signum, lambda num, _frame: cancelled.append(num))
            except (OSError, ValueError):
                continue

    posix = os.name == "posix"
    proc = None
    pgid: int | None = None
    stdin_w: int | None = None
    pending: list[int] = []
    readers: list[threading.Thread] = []
    stderr_tail = bytearray()
    tail_lock = threading.Lock()
    reason: str | None = "spawn_error"
    detail = ""
    tool_count: int | None = None
    try:
        try:
            stdin_r, stdin_w = os.pipe()
            pending.append(stdin_r)
            stdout_r, stdout_w = os.pipe()
            pending += [stdout_r, stdout_w]
            stderr_r, stderr_w = os.pipe()
            pending += [stderr_r, stderr_w]
            proc = _subprocess.Popen(
                cmd,
                stdin=stdin_r,
                stdout=stdout_w,
                stderr=stderr_w,
                cwd=repo_root if os.path.isdir(repo_root) else None,
                shell=False,
                close_fds=True,
                start_new_session=posix,
            )
        except (OSError, ValueError, _subprocess.SubprocessError) as exc:
            return "spawn_error", f"failed to spawn {executable!r}: {exc}", executable, None
        deadline = time.monotonic() + timeout
        pgid = proc.pid if posix else None
        for fd in (stdin_r, stdout_w, stderr_w):
            pending.remove(fd)
            os.close(fd)
        lines: queue.Queue = queue.Queue()
        readers = [
            threading.Thread(target=_verify_stdout_reader, args=(stdout_r, lines, VERIFY_MAX_LINE), daemon=True),
            threading.Thread(
                target=_verify_stderr_reader, args=(stderr_r, stderr_tail, tail_lock, VERIFY_STDERR_TAIL), daemon=True
            ),
        ]
        for reader in readers:
            reader.start()  # each reader now owns (and closes) its fd
        pending = []

        def write(data: bytes) -> None:
            view = memoryview(data)
            while view:
                try:
                    written = os.write(stdin_w, view)
                except OSError as exc:
                    raise _VerifyFailure("handshake_error", f"server stdin closed: {exc}") from None
                view = view[written:]

        exited_at: list[float] = []

        def recv(method: str) -> bytes:
            while True:
                if cancelled:
                    raise _VerifyFailure("cancelled", f"verification cancelled by signal {cancelled[0]}")
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise _VerifyFailure("timeout", f"no {method} reply within {timeout:g}s")
                try:
                    kind, payload = lines.get(timeout=min(remaining, VERIFY_POLL * 2))
                except queue.Empty:
                    if proc.poll() is not None:
                        exited_at.append(time.monotonic())
                        if exited_at[-1] - exited_at[0] >= VERIFY_EXIT_GRACE:
                            raise _VerifyFailure(
                                "handshake_error", f"server process exited before replying to {method}"
                            ) from None
                    continue
                if kind == "line":
                    return payload
                if kind == "overflow":
                    raise _VerifyFailure(
                        "handshake_error", f"stdout line exceeds {VERIFY_MAX_LINE} byte cap awaiting {method}"
                    )
                if kind == "eof":
                    raise _VerifyFailure("handshake_error", f"server closed stdout before replying to {method}")
                raise _VerifyFailure("handshake_error", f"stdout read failed awaiting {method}: {payload}")

        try:
            tool_count = _verify_handshake(write, recv)
            reason, detail = None, f"handshake ok: {tool_count} tool(s)"
        except _VerifyFailure as failure:
            reason, detail = failure.reason, failure.detail
    finally:
        for fd in pending:
            try:
                os.close(fd)
            except OSError:
                continue
        try:
            if proc is not None:
                _verify_teardown(proc, pgid, stdin_w, clean=reason not in {"timeout", "cancelled"})
            elif stdin_w is not None and stdin_w not in pending:
                os.close(stdin_w)
        finally:
            for signum, handler in previous.items():
                try:
                    signal.signal(signum, handler)
                except (OSError, TypeError, ValueError):
                    continue
    # Readers exit once every writer in the group is gone; never block on one
    # a surviving escapee keeps alive (it closes its own fd when it unblocks).
    for reader in readers:
        reader.join(timeout=1.0)
    if reason is not None and proc is not None:
        with tail_lock:
            tail = bytes(stderr_tail).decode("utf-8", errors="replace").strip()
        detail = f"{detail}; returncode={proc.returncode}"
        if tail:
            detail = f"{detail}; stderr tail: {tail!r}"
    return reason, detail, executable, tool_count


def _verify_main(args: list[str]) -> int:
    import json
    import time

    started = time.monotonic()
    server_id, timeout, as_json, usage = _parse_verify_args(args)
    executable: str | None = None
    tool_count: int | None = None
    if usage or server_id is None:
        reason: str | None = "usage_error"
        detail = f"{usage}; {_VERIFY_USAGE}"
    else:
        reason, detail, executable, tool_count = _verify_server(server_id, timeout)
    elapsed_ms = round((time.monotonic() - started) * 1000)
    ok = reason is None
    if as_json:
        payload = {
            "ok": ok,
            "server_id": server_id,
            "reason": reason,
            "detail": detail,
            "executable": executable,
            "tool_count": tool_count,
            "elapsed_ms": elapsed_ms,
        }
        sys.stdout.write(json.dumps(payload) + "\n")
    elif ok:
        sys.stdout.write(
            f"mcp_launch: verify ok: server={server_id!r} executable={executable!r} "
            f"tool_count={tool_count} elapsed_ms={elapsed_ms}\n"
        )
    else:
        sys.stderr.write(
            f"mcp_launch: verify failed: server={server_id!r} reason={reason} detail={detail!r} "
            f"executable={executable!r} elapsed_ms={elapsed_ms}\n"
        )
    return 0 if ok else 2


def main(argv: list[str]) -> int:
    if len(argv) < 2:
        sys.stderr.write("mcp_launch: missing <server-id> argument\n")
        return 2
    server_id = argv[1]
    if server_id == "--verify":
        # Live stdio handshake probe: resolves exactly like the exec path, then
        # runs initialize -> tools/list against the real server (bounded).
        return _verify_main(argv[2:])
    if server_id == "--check":
        # Resolve-only availability probe (no exec): the single authority for
        # "is this server launchable in this environment?", reused by the
        # install/mcp-sync opt-in advisory. Exit 0 = available, 2 = absent
        # (with the same actionable message the launch path emits on stderr).
        if len(argv) < 3:
            sys.stderr.write("mcp_launch: --check requires a <server-id>\n")
            return 2
        repo_root = _git_repo_root() or os.getcwd()
        try:
            resolve_launch(argv[2], repo_root)
        except ValueError as exc:
            sys.stderr.write(f"mcp_launch: {exc}\n")
            return 2
        return 0
    extra_args = argv[2:]
    # Reject an unknown id before importing the sibling _envfile helper, so the
    # typed error never depends on that helper being importable.
    if server_id not in SERVERS:
        sys.stderr.write(f"mcp_launch: unknown MCP server id: {server_id!r}\n")
        return 2
    repo_root = _git_repo_root() or os.getcwd()
    from _envfile import load_embedding_env

    load_embedding_env(repo_root)
    try:
        cmd = resolve_launch(server_id, repo_root, extra_args)
    except ValueError as exc:
        sys.stderr.write(f"mcp_launch: {exc}\n")
        return 2
    # chdir so the forwarded ``--workspace-root .`` and a relative ``--project``
    # resolve against the repo root regardless of the harness's launch cwd.
    try:
        os.chdir(repo_root)
    except OSError:
        pass
    # resolve_launch already qualified this exact console with the final
    # embedding environment. Recheck its bound stats rather than probing twice.
    try:
        if SERVERS[server_id].get("kind") != "external-binary":
            recheck_console(cmd[0])
    except NativeRuntimeUnavailable as exc:
        sys.stderr.write(f"mcp_launch: {exc}\n")
        return 2
    try:
        os.execvp(cmd[0], cmd)
    except OSError as exc:  # exec failed: nothing left to launch
        sys.stderr.write(f"mcp_launch: failed to exec {cmd[0]!r}: {exc}\n")
        return 127
    return 127  # unreachable on a successful exec


if __name__ == "__main__":
    raise SystemExit(main(sys.argv))
