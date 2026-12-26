#!/usr/bin/env python3
"""Run hook handlers with the failure mode declared by the contract.

Rendered tool-guard hook commands are prefixed with this wrapper:
``python3 scripts/hooks/_run_guard.py [--fail-mode=closed] <handler> [args...]``.

Semantics:

- The handler inherits stdin, stdout and stderr. Exit 0 (including a JSON
  permission decision) and exit 2 pass through unchanged.
- ``--fail-mode=closed`` makes missing, unspawnable or crashing handlers
  deny the tool call with exit 2 and a diagnostic.
- Open mode preserves handler exit codes. Missing or unspawnable handlers
  exit 0 and emit a best-effort ``hook_infra_failure`` record.

Workspace-root resolution (per-harness anchor, verified 2026-06-06):

- Claude Code substitutes ``$CLAUDE_PROJECT_DIR`` in rendered commands and
  exports it to hook processes — both the anchored-absolute and the
  relative handler form resolve through it.
- Grok exports ``${GROK_WORKSPACE_ROOT}`` the same way.
- VS Code (Copilot) spawns hook processes with ``cwd = workspace root``.
- Codex commands are anchored by ``anchor_to_repo_root`` before wrapper execution.
  Codex reads the primary checkout's ``.codex/hooks.json``, so feature-branch
  guard changes are enforced only after merge; real-harness checks use a temporary repository.

Handlers live on BOTH hook surfaces (``scripts/hooks`` and
``.github/hooks``); when the rendered relpath does not resolve, the same
basename is tried on each surface before declaring the handler missing.

The implementation note ``resolve-every-script`` coherence gate resolves this wrapper's
own path in rendered configs (it IS the command path), so a dangling
wrapper is caught by the same detection layer as a dangling handler.
"""

from __future__ import annotations

import contextlib
import importlib.util
import io
import json
import os
import shlex
import shutil
import signal
import stat
import subprocess
import sys
import tempfile
import time
from pathlib import Path

_HOOK_SURFACES = ("scripts/hooks", ".github/hooks")
# Test seam: a command line that replaces the errors-record invocation.
_ERRORS_RECORD_ENV = "WORKBAY_RUN_GUARD_ERRORS_RECORD"
_HOOKS_DIR = Path(__file__).resolve().parent
_WORKSPACE_ROOT_ENV_VARS = ("CLAUDE_PROJECT_DIR", "GROK_WORKSPACE_ROOT")
_MIN_LAUNCH_PYTHON = (3, 9)  # Also used by the stdlib startup probe in _launch_python.sh.
_MIN_POLICY_PYTHON = (3, 10)
# RUN-GUARD-COLD-PROBE-BUDGET-01 measured imports at 1.18–1.94s under
# memory pressure. Spend at most 2.5s on the entire interpreter search, leaving
# 2.5s of the .codex/hooks.json / .claude/settings.json 5s hook timeout for
# re-exec and policy evaluation (Canon v0.26.2 RES-02 / RES-03, Release It!, ch. 5).
_POLICY_INTERPRETER_BUDGET_SECONDS = 2.5
_POLICY_VERDICT_SCHEMA_VERSION = 1
# An ordinary Python handler's interpreter resolution (git anchors plus an
# origin probe of a distinct venv) gets the same order of budget, never the
# resolver's own 5s probe cap that equals the whole hook timeout (RES-07).
_HANDLER_INTERPRETER_BUDGET_SECONDS = 2.0
# Read by _launch_python.sh (LAUNCH_VERDICT_ENTRIES): signature/path line pairs.
_LAUNCH_VERDICT_NAME = "launch-interpreter-v1"
_LAUNCH_VERDICT_MAX_ENTRIES = 8
_LAUNCH_VERDICT_MAX_BYTES = 64 * 1024


def _policy_interpreter_key(candidate: str) -> dict | None:
    try:
        resolved = Path(candidate).resolve(strict=True)
        info = resolved.stat()
    except (OSError, RuntimeError, ValueError):
        return None
    return {
        "schema_version": _POLICY_VERDICT_SCHEMA_VERSION,
        "interpreter": str(resolved),
        "st_ino": info.st_ino,
        "st_mtime_ns": info.st_mtime_ns,
        "st_ctime_ns": info.st_ctime_ns,
        # Venv symlinks may share a resolved binary but have different deps.
        # Isolated probes also have a different import environment.
        "invocation_path": candidate,
        "isolated": bool(sys.flags.isolated),
        "verdict": "eligible",
    }


def _policy_verdict_directory(*, create: bool = False) -> Path:
    # Match WorkBay's per-user ~/.cache/workbay runtime/model state, rather
    # than putting executable-selection evidence in a consumer's shared repo.
    directory = Path.home()
    for component in (".cache", "workbay", "run-guard"):
        directory /= component
        if create:
            directory.mkdir(mode=0o700, exist_ok=True)
        info = directory.lstat()
        if not stat.S_ISDIR(info.st_mode) or info.st_uid != os.getuid() or info.st_mode & 0o022:
            raise OSError("interpreter verdict directory is not private and user-owned")
    return directory


def _read_policy_interpreter_verdict() -> dict | None:
    try:
        path = _policy_verdict_directory() / "policy-interpreter.json"
        fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
        with os.fdopen(fd, encoding="utf-8") as stream:
            info = os.fstat(stream.fileno())
            if not stat.S_ISREG(info.st_mode) or info.st_uid != os.getuid() or stat.S_IMODE(info.st_mode) != 0o600:
                return None
            verdict = json.loads(stream.read(8192))
            return verdict if isinstance(verdict, dict) else None
    except (OSError, ValueError):
        return None


def _cached_policy_interpreter(key: dict | None) -> bool:
    return key is not None and _read_policy_interpreter_verdict() == key


def _cached_policy_python() -> str:
    verdict = _read_policy_interpreter_verdict()
    candidate = verdict.get("invocation_path") if verdict else None
    if not isinstance(candidate, str) or not os.path.isabs(candidate) or "\n" in candidate:
        return ""
    if _policy_interpreter_key(candidate) == verdict and os.path.isfile(candidate) and os.access(candidate, os.X_OK):
        return candidate
    return ""


def _cache_policy_interpreter(key: dict | None) -> None:
    if key is not None:
        _write_interpreter_verdict("policy-interpreter.json", json.dumps(key))


def _write_interpreter_verdict(name: str, content: str) -> None:
    temporary = None
    try:
        directory = _policy_verdict_directory(create=True)
        fd, temporary = tempfile.mkstemp(prefix=".interpreter-verdict-", dir=directory)
        with os.fdopen(fd, "w", encoding="utf-8", errors="surrogateescape") as stream:
            os.fchmod(stream.fileno(), 0o600)
            stream.write(content)
        os.replace(temporary, directory / name)
    except OSError as exc:
        # A cache failure costs another probe; it never supplies a verdict.
        if name == "policy-interpreter.json":
            sys.stderr.write(f"_run_guard: interpreter_cache_unavailable: {type(exc).__name__}\n")
    finally:
        if temporary is not None:
            try:
                os.unlink(temporary)
            except OSError:
                pass


def _read_launch_verdict_entries() -> list[tuple[str, str]]:
    """(signature, interpreter) pairs from a private launch verdict, newest first."""
    try:
        path = _policy_verdict_directory() / _LAUNCH_VERDICT_NAME
        fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
        with os.fdopen(fd, encoding="utf-8", errors="surrogateescape") as stream:
            info = os.fstat(stream.fileno())
            if not stat.S_ISREG(info.st_mode) or info.st_uid != os.getuid() or stat.S_IMODE(info.st_mode) != 0o600:
                return []
            lines = stream.read(_LAUNCH_VERDICT_MAX_BYTES).split("\n")
    except (OSError, ValueError):
        return []
    # The final element follows the last newline: a partial line, never a pair.
    pairs = [(lines[index], lines[index + 1]) for index in range(0, len(lines) - 2, 2)]
    return [(signature, python) for signature, python in pairs if signature and os.path.isabs(python)]


def _launch_cache_interpreter(candidate: str) -> str:
    """The launcher's candidate when it is the executable that started, else "".

    A direct symlink (``.venv/bin/python`` -> a uv or system binary) is the
    same file as the running interpreter. A shim that delegates to another
    binary (a shell wrapper, the macOS ``/usr/bin/python3`` stub) is not, so
    it never gains a warm verdict. Without a candidate (an older launcher),
    record ``sys.executable``, which such a shim never matches.
    """
    executable = sys.executable
    if not candidate:
        return executable if os.path.isabs(executable) else ""
    if not os.path.isabs(candidate) or not os.path.isabs(executable):
        return ""
    try:
        started = os.stat(candidate)
        if not os.path.samestat(started, os.stat(executable)):
            return ""
        # Linux names the binary the kernel actually loaded, which an
        # ``exec -a`` shim cannot spoof through argv[0].
        if os.path.exists("/proc/self/exe") and not os.path.samestat(started, os.stat("/proc/self/exe")):
            return ""
    except OSError:
        return ""
    return candidate


def _cache_launch_interpreter() -> None:
    signature = os.environ.pop("WORKBAY_RUN_GUARD_LAUNCH_SIGNATURE", "")
    candidate = os.environ.pop("WORKBAY_RUN_GUARD_LAUNCH_CANDIDATE", "")
    # Only the isolated guard that actually started can seed the launch cache.
    if not signature or not sys.flags.isolated:
        return
    interpreter = _launch_cache_interpreter(candidate)
    if not interpreter or "\n" in signature + interpreter:
        return
    # One entry per interpreter, newest first, so checkouts and worktrees that
    # alternate between their own venvs keep each other's verdicts warm.
    entries = [(signature, interpreter)]
    entries += [entry for entry in _read_launch_verdict_entries() if entry[1] != interpreter]
    content = "".join(f"{sig}\n{python}\n" for sig, python in entries[:_LAUNCH_VERDICT_MAX_ENTRIES])
    _write_interpreter_verdict(_LAUNCH_VERDICT_NAME, content)


def _signal_launch_ready() -> bool:
    ready = os.environ.pop("WORKBAY_RUN_GUARD_STARTUP_READY", "")
    if not ready:
        return True
    try:
        # The watchdog can reserve this path on expiry. Exclusive creation
        # ensures the handler dispatches only if startup won that race.
        Path(ready).touch(mode=0o600, exist_ok=False)
    except OSError:
        return False
    return True


def _emit_helper_unavailable(name: str, detail: object) -> None:
    sys.stderr.write(f"_run_guard: helper_unavailable: {name}: {detail}\n")


def _load_sibling_module(name: str):
    """Load a same-directory helper by path so python -I still finds it."""
    path = _HOOKS_DIR / f"{name}.py"
    if not path.is_file():
        _emit_helper_unavailable(name, f"missing {path}")
        return None
    spec = importlib.util.spec_from_file_location(f"_run_guard_{name}", path)
    if spec is None or spec.loader is None:
        _emit_helper_unavailable(name, f"unloadable {path}")
        return None
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    try:
        spec.loader.exec_module(module)
    except Exception as exc:  # noqa: BLE001 -- typed diagnostic, then fail open
        sys.modules.pop(spec.name, None)
        _emit_helper_unavailable(name, exc)
        return None
    return module


def _env_anchor() -> str:
    for var in _WORKSPACE_ROOT_ENV_VARS:
        value = os.environ.get(var)
        if value and value.strip():
            return value
    return ""


def _workspace_root() -> str:
    # Isolated launches (`python -I`) omit this directory from sys.path, so
    # sibling helpers load by explicit path (REF-26). If the helper is
    # missing, emit a typed diagnostic (OBS-08) and use the env anchor
    # directly rather than silently falling back to cwd.
    helper = _load_sibling_module("resolve_handoff_src")
    if helper is not None:
        try:
            return helper.workspace_env_anchor() or os.getcwd()
        except Exception as exc:  # noqa: BLE001 -- typed diagnostic, then env/cwd
            _emit_helper_unavailable("resolve_handoff_src", exc)
    return _env_anchor() or os.getcwd()


def _resolve_handler(root: str, handler: str) -> str | None:
    candidate = handler if os.path.isabs(handler) else os.path.join(root, handler)
    if os.path.exists(candidate):
        return candidate
    # Dual-surface fallback: the same basename on the sibling hook surface.
    basename = os.path.basename(handler)
    for surface in _HOOK_SURFACES:
        sibling = os.path.join(root, surface, basename)
        if os.path.exists(sibling):
            return sibling
    return None


def _worktree_git_roots(helper) -> tuple[str, str] | None:
    # A linked checkout at cwd can need both its toplevel and its primary
    # checkout for venv discovery. The gitfile only gates the batched probe.
    if not os.path.isfile(".git"):
        return None
    try:
        cwd = os.getcwd()
        root, common_dir = helper._git_from_dir(
            ".", "rev-parse", "--show-toplevel", "--path-format=absolute", "--git-common-dir"
        ).splitlines()
        if root == cwd == os.getcwd() and os.path.isabs(common_dir):
            return root, os.path.dirname(common_dir)
    except (AttributeError, OSError, ValueError):
        pass
    return None


def _resolve_worktree_deps_python(helper) -> str:
    roots = _worktree_git_roots(helper)
    if roots is None:
        return helper.resolve_deps_python()
    root, primary_root = roots
    return helper.resolve_deps_python(root, primary_root=primary_root)


def _deps_python(
    *,
    repo_root: str | None = None,
    budget_seconds: float | None = None,
    batch_worktree_probes: bool = False,
) -> str:
    """Interpreter carrying the workbay stack deps, for Python subprocesses.

    Python hook handlers and the errors-record module fallback import the
    workbay stack; the launch ``python3`` may lack those deps after a system
    Python upgrade, silently turning guarded hooks / telemetry into no-ops
    (MAINT-postmerge-review REV-B-HOOK-INTERP-01). Route them through the shared
    interpreter resolver. Fail open to the launch interpreter if the helper
    cannot be loaded from this wrapper's directory (python -I omits sys.path[0]).
    """
    deadline = None if budget_seconds is None else time.monotonic() + budget_seconds
    helper = _load_sibling_module("_interp")
    if helper is None:
        return sys.executable
    try:
        if deadline is not None:
            helper._SUBPROCESS_BUDGET = helper._SubprocessTimeoutBudget(max(0.0, deadline - time.monotonic()))
        # Bounded candidate failures get one wrapper diagnostic below;
        # legacy callers retain the resolver's own diagnostics unchanged.
        diagnostics = contextlib.nullcontext() if deadline is None else contextlib.redirect_stderr(io.StringIO())
        with diagnostics:
            if repo_root is None:
                if batch_worktree_probes:
                    return _resolve_worktree_deps_python(helper) or sys.executable
                return helper.resolve_deps_python() or sys.executable
            return helper.resolve_deps_python(repo_root) or sys.executable
    except Exception as exc:  # noqa: BLE001 -- fail open to the launch interpreter
        _emit_helper_unavailable("_interp", exc)
        return sys.executable


def _policy_python_eligible() -> bool:
    if sys.version_info < _MIN_POLICY_PYTHON:
        return False
    try:
        from workbay_protocol.capability_mode import ModeRead, load_codemap_mode
    except Exception:
        return False
    return True


def _native_policy_pythons():
    home = Path.home()
    console_dirs = (os.environ.get("UV_TOOL_BIN_DIR"), os.environ.get("XDG_BIN_HOME"), home / ".local/bin")
    consoles = [shutil.which("workbay"), *(Path(directory) / "workbay" for directory in console_dirs if directory)]
    for console in consoles:
        if console and os.path.isfile(console) and os.access(console, os.X_OK):
            try:
                with open(console, "rb") as stream:
                    first_line = os.fsdecode(stream.readline(4096))
            except OSError:
                continue
            tokens = first_line[2:].split() if first_line.startswith("#!") else []
            if tokens and os.path.isabs(tokens[0]) and "python" in os.path.basename(tokens[0]):
                yield tokens[0]

    data_home = os.environ.get("XDG_DATA_HOME")
    tool_dirs = (
        os.environ.get("UV_TOOL_DIR"),
        Path(data_home) / "uv/tools" if data_home else None,
        home / ".local/share/uv/tools",
    )
    for directory in tool_dirs:
        if directory:
            tool_dir = Path(directory)
            paths = [tool_dir / "workbay/bin/python", *sorted(tool_dir.glob("workbay*/bin/python"))]
            for candidate in paths:
                if candidate.is_file() and os.access(candidate, os.X_OK):
                    yield str(candidate)


def _repo_policy_python(root: str, deadline: float) -> str:
    if sys.version_info < _MIN_POLICY_PYTHON:
        # Unsupported runtimes have one terminal diagnostic, including
        # when resolver origin checks cannot run from an installed copy.
        with contextlib.redirect_stderr(io.StringIO()):
            return _deps_python(repo_root=root, budget_seconds=deadline - time.monotonic())
    return _deps_python(repo_root=root, budget_seconds=deadline - time.monotonic())


def _policy_python_candidates(root: str, deadline: float):
    explicit = os.environ.get("WORKBAY_TOOL_PYTHON")
    if explicit is not None:
        yield explicit, True
    # Keep an existing project venv ahead of installed tools. With no local
    # venv, discover native tools before git and origin probes in the resolver.
    local_venv = any((Path(root) / ".venv" / path).is_file() for path in ("bin/python", "Scripts/python.exe"))
    if local_venv and time.monotonic() < deadline:
        yield _repo_policy_python(root, deadline), False
    if time.monotonic() < deadline:
        for candidate in _native_policy_pythons():
            if time.monotonic() >= deadline:
                return
            yield candidate, False
    if not local_venv and time.monotonic() < deadline:
        yield _repo_policy_python(root, deadline), False


def _probe_policy_python(candidate: str, timeout: float) -> str | None:
    started = time.monotonic()
    code = (
        "import sys; "
        f"sys.exit(3) if sys.version_info < {_MIN_POLICY_PYTHON!r} else None; "
        "from workbay_protocol.capability_mode import ModeRead, load_codemap_mode"
    )
    try:
        proc = subprocess.Popen(
            [candidate, *(["-I"] if sys.flags.isolated else []), "-c", code],
            stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            cwd=str(_HOOKS_DIR),
            start_new_session=True,
        )
    except OSError as exc:
        return f"probe_failed:{type(exc).__name__}"
    try:
        proc.communicate(timeout=timeout)
    except subprocess.TimeoutExpired:
        try:
            os.killpg(proc.pid, signal.SIGKILL)
        except (AttributeError, OSError):
            proc.kill()
        proc.communicate()
        elapsed = time.monotonic() - started
        return f"unverified:probe_timeout elapsed_seconds={elapsed:.3f} budget_seconds={timeout:.3f}"
    return None if proc.returncode == 0 else f"probe_exit_{proc.returncode}"


def _policy_interpreter_outcome(argv: list[str], fail_mode: str, root: str) -> int | None:
    reexecuted = os.environ.pop("WORKBAY_RUN_GUARD_REEXEC", None) is not None
    if _policy_python_eligible():
        return None
    tried: list[str] = []
    unverified = False
    if reexecuted:
        sys.stderr.write(f"_run_guard: reexec_target_ineligible: {sys.executable}\n")
    else:
        started = time.monotonic()
        deadline = started + _POLICY_INTERPRETER_BUDGET_SECONDS
        seen = set()
        for value, explicit in _policy_python_candidates(root, deadline):
            candidate = shutil.which(value) if value and os.path.dirname(value) == "" else value
            reason = None
            if not candidate or not os.path.isfile(candidate) or not os.access(candidate, os.X_OK):
                reason = "not_executable"
            else:
                candidate = os.path.abspath(candidate)
                if candidate in seen:
                    continue
                seen.add(candidate)
                if candidate == os.path.abspath(sys.executable):
                    reason = "current_interpreter_ineligible"
                else:
                    key = _policy_interpreter_key(candidate)
                    if not _cached_policy_interpreter(key):
                        remaining = deadline - time.monotonic()
                        if remaining <= 0:
                            elapsed = time.monotonic() - started
                            reason = (
                                f"unverified:search_deadline elapsed_seconds={elapsed:.3f} "
                                f"budget_seconds={_POLICY_INTERPRETER_BUDGET_SECONDS:.3f}"
                            )
                        else:
                            reason = _probe_policy_python(candidate, remaining)
                            if reason is None and key == _policy_interpreter_key(candidate):
                                _cache_policy_interpreter(key)
            if reason is None:
                os.environ["WORKBAY_RUN_GUARD_REEXEC"] = "1"
                sys.stdout.flush()
                sys.stderr.flush()
                try:
                    os.execv(
                        candidate,
                        [candidate, *(["-I"] if sys.flags.isolated else []), os.path.abspath(__file__), *argv],
                    )
                except OSError as exc:
                    os.environ.pop("WORKBAY_RUN_GUARD_REEXEC", None)
                    reason = f"reexec_failed:{type(exc).__name__}"
                    if not explicit:
                        sys.stderr.write(f"_run_guard: {reason}: {candidate}\n")
            tried.append(f"{value}:{reason}")
            unverified = unverified or reason.startswith("unverified:")
            if explicit:
                display = value.replace("\n", "\\n").replace("\r", "\\r")
                sys.stderr.write(f"_run_guard: tool_python_unusable: WORKBAY_TOOL_PYTHON={display}: {reason}\n")
    if unverified:
        # Canon v0.26.2 CAL-02 (Designing Machine Learning Systems) and AGT-10
        # (The Art of UNIX Programming, ch. 1): report missing evidence honestly.
        # SECD-05 (Security Engineering): no verdict never means permission.
        action = "blocking" if fail_mode == "closed" else "codemap policy not evaluated"
        sys.stderr.write(f"_run_guard: unverified: no eligible policy interpreter (tried {tried!r}); {action}.\n")
        return 2 if fail_mode == "closed" else 0
    if sys.version_info >= _MIN_POLICY_PYTHON:
        return None
    version = ".".join(str(part) for part in sys.version_info[:3])
    attempts = repr(tried)
    if fail_mode == "closed":
        sys.stderr.write(
            f"_run_guard: broken_enforcement: unsupported_interpreter {version} at {sys.executable}; "
            f"no eligible policy interpreter (tried {attempts}); set WORKBAY_TOOL_PYTHON "
            "to a Python with workbay_protocol; blocking.\n"
        )
        return 2
    sys.stderr.write(
        f"_run_guard: unsupported_interpreter {version} at {sys.executable}; "
        f"codemap policy not evaluated (tried {attempts})\n"
    )
    return 0


def _errors_record_argv() -> list[str]:
    """Resolve the errors-record invocation (mirrors capture-agent-errors.py)."""
    override = os.environ.get(_ERRORS_RECORD_ENV)
    if override:
        return shlex.split(override)
    console_script = shutil.which("mcp-workbay-handoff")
    if console_script:
        return [console_script, "errors-record"]
    return [_deps_python(), "-m", "workbay_handoff_mcp", "errors-record"]


def _codemap_handler_name(handler: str) -> bool:
    return os.path.basename(handler) == "guard-codemap-first.py"


def _import_codemap_handler():
    path = _HOOKS_DIR / "guard-codemap-first.py"
    if not path.is_file():
        return None
    spec = importlib.util.spec_from_file_location("guard_codemap_first_runtime", path)
    if spec is None or spec.loader is None:
        return None
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    try:
        spec.loader.exec_module(module)
    except Exception:
        sys.modules.pop(spec.name, None)
        raise
    return module


def _closed_reader_failure_mode_read(module, origin: str):
    """Typed policy_missing result when the policy reader cannot be used.

    ``decide_from_payload`` / ``emit_decision`` stay the sole refusal wording
    (REF-26). Origin names the cause so the refusal is diagnosable (OBS-08).
    """
    sys.stderr.write(f"_run_guard: {origin}\n")
    return module.ModeRead(
        status="policy_missing",
        value=None,
        origin=origin,
        intent="unknown",
    )


def _run_codemap_policy(fail_mode: str, root: str) -> int:
    """Classify before requiring a spawnable handler; honor explicit off.

    Unrelated commands skip the ledger. Source/unknown queries perform one
    ``load_codemap_mode`` read with the wrapper's installed-policy expectation.
    The handler is imported from this wrapper's directory and must not reread
    the ledger. Closed mode never forwards ``None``: a missing, non-callable,
    or raising reader becomes typed ``policy_missing`` before decide.
    """
    raw = sys.stdin.read(64 * 1024 + 1)
    try:
        module = _import_codemap_handler()
    except Exception as exc:
        detail = f"classifier_import_failed:{type(exc).__name__}"
        if fail_mode == "closed":
            sys.stderr.write(f"_run_guard: broken_enforcement: {detail} (workspace root {root}); blocking.\n")
            return 2
        sys.stderr.write(f"_run_guard: {detail}; codemap policy not evaluated\n")
        return 0
    if module is None:
        if fail_mode == "closed":
            sys.stderr.write(
                "_run_guard: broken_enforcement: missing guard-codemap-first "
                f"classifier (workspace root {root}); blocking.\n"
            )
            return 2
        return 0
    payload = module.parse_hook_payload(raw)
    classification = module.classify_source_query(payload)
    mode_read = None
    closed = fail_mode == "closed"
    if classification.kind != "unrelated":
        reader = getattr(module, "load_codemap_mode", None)
        if not callable(reader):
            if closed:
                mode_read = _closed_reader_failure_mode_read(module, "reader_unavailable")
        else:
            try:
                mode_read = reader(root, enforcement_installed=closed)
            except Exception as exc:  # noqa: BLE001 -- typed closed refusal
                if not closed:
                    raise
                mode_read = _closed_reader_failure_mode_read(module, f"reader_raised:{type(exc).__name__}")
        if closed and mode_read is None:
            mode_read = _closed_reader_failure_mode_read(module, "reader_unavailable")
    decision = module.decide_from_payload(payload, mode_read=mode_read, repo_root=root)
    return module.emit_decision(decision)


def _record_infra_failure(handler: str, detail: str) -> None:
    """Best-effort hook_infra_failure telemetry; never raises, never blocks.

    Fire-and-forget: the wrapper must return well inside the smallest hook
    timeout (5s) or the harness kills it and Copilot/Codex treat the timeout
    as a deny — re-creating the incident class fail-open exists to prevent.
    A synchronous errors-record write (cold-MCP/DB contention can exceed 10s)
    is therefore detached and never awaited (REV-A-001).
    """
    try:
        argv = _errors_record_argv() + [
            "--error-class",
            "hook_infra_failure",
            "--summary",
            f"hook handler missing/unspawnable: {handler}",
            "--detail",
            detail,
            "--tool-name",
            "hook",
        ]
        subprocess.Popen(
            argv,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            start_new_session=True,
        )
    except Exception:
        pass


def _handler_exit_code(returncode: int, fail_mode: str, handler: str) -> int:
    if fail_mode == "closed" and returncode not in (0, 2):
        sys.stderr.write(f"_run_guard: fail-closed handler {handler} exited with status {returncode}; blocking.\n")
        return 2
    return returncode


def main(argv: list[str]) -> int:
    args = list(argv)
    fail_mode = "open"
    policy_aware = False
    while args and args[0].startswith("--"):
        flag = args.pop(0)
        if flag == "--fail-mode" or flag.startswith("--fail-mode="):
            _, _, fail_mode = flag.partition("=")
            if fail_mode not in ("open", "closed"):
                sys.stderr.write(f"_run_guard: invalid {flag!r}. Use --fail-mode=open or --fail-mode=closed.\n")
                return 2
        elif flag == "--policy-aware":
            policy_aware = True

    if sys.version_info < _MIN_LAUNCH_PYTHON:
        sys.stderr.write(f"_run_guard: unsupported_interpreter: {sys.executable} requires Python 3.9 or newer.\n")
        return 2 if fail_mode == "closed" else 0
    _cache_launch_interpreter()

    if not args:
        _record_infra_failure("<missing>", "wrapper invoked without a handler argument")
        if fail_mode == "closed":
            sys.stderr.write("_run_guard: fail-closed handler argument missing.\n")
            return 2
        return 0

    handler, *handler_args = args
    root = _workspace_root()
    if policy_aware or _codemap_handler_name(handler):
        try:
            outcome = _policy_interpreter_outcome(argv, fail_mode, root)
            if outcome is None:
                outcome = _run_codemap_policy(fail_mode, root)
        except Exception as exc:
            if fail_mode != "closed":
                raise
            sys.stderr.write(f"_run_guard: fail-closed handler {handler} raised {type(exc).__name__}; blocking.\n")
            return 2
        return _handler_exit_code(outcome, fail_mode, handler)
    resolved = _resolve_handler(root, handler)

    if resolved is None:
        _record_infra_failure(
            handler,
            f"workspace_root={root}; tried direct path and surfaces {_HOOK_SURFACES}",
        )
        if fail_mode == "closed":
            sys.stderr.write(f"_run_guard: fail-closed handler missing: {handler} (workspace root {root}); blocking.\n")
            return 2
        return 0

    if resolved.endswith(".sh"):
        cmd = ["bash", resolved, *handler_args]
    else:
        # Python handlers may import the workbay stack; spawn them under a
        # deps-bearing interpreter, not the (possibly deps-less) launch python3
        # (MAINT-postmerge-review REV-B-HOOK-INTERP-01).
        cmd = [
            _deps_python(batch_worktree_probes=True, budget_seconds=_HANDLER_INTERPRETER_BUDGET_SECONDS),
            resolved,
            *handler_args,
        ]

    try:
        # stdin/stdout/stderr inherited: byte-transparent passthrough.
        completed = subprocess.run(cmd)
    except OSError as exc:
        _record_infra_failure(handler, f"spawn failed: {exc}")
        if fail_mode == "closed":
            sys.stderr.write(f"_run_guard: fail-closed handler unspawnable: {handler}: {exc}\n")
            return 2
        return 0
    return _handler_exit_code(completed.returncode, fail_mode, handler)


if __name__ == "__main__":
    if not _signal_launch_ready():
        sys.exit(1)
    if sys.argv[1:] == ["--cached-policy-python"]:
        candidate = _cached_policy_python()
        if candidate:
            print(candidate)
        sys.exit(0 if candidate else 1)
    sys.exit(main(sys.argv[1:]))
