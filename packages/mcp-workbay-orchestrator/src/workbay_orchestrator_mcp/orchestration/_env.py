from __future__ import annotations

import logging
import os
import re
import signal
import subprocess
import sys
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path

from workbay_protocol.reasoning_effort import (  # noqa: F401 — compatibility exports
    AUTO_EFFORT_LADDER as EFFORT_LADDER,
)
from workbay_protocol.reasoning_effort import (
    CODEX_REASONING_EFFORTS,
    validate_reasoning_effort,
)
from workbay_protocol.reasoning_effort import (
    STANDARD_WORKER_REASONING_EFFORT_CHOICES as STANDARD_WORKER_REASONING_EFFORT_CHOICES,
)
from workbay_protocol.reasoning_effort import (
    WORKER_REASONING_EFFORT_CHOICES as WORKER_REASONING_EFFORT_CHOICES,
)

PYENV_VERSION_PATTERN = re.compile(r"\bPYENV_VERSION=([A-Za-z0-9._-]+)")
logger = logging.getLogger(__name__)

WORKBAY_RUNTIME_MODULES = ("workbay_protocol", "workbay_handoff_mcp", "workbay_orchestrator_mcp")
VENV_PROBE_TIMEOUT_SECONDS = 5.0
_WORKBAY_RUNTIME_PROBE = (
    "import importlib.util, sys; "
    f"sys.exit(0 if all(importlib.util.find_spec(m) for m in {WORKBAY_RUNTIME_MODULES!r}) else 1)"
)
_MISSING_WORKBAY_RUNTIME = f"cannot import the WorkBay runtime ({', '.join(WORKBAY_RUNTIME_MODULES)})"
# Definitive probe answers per venv identity: (venv root, interpreter name,
# mtime_ns of pyvenv.cfg and every site-packages dir). Installing into the venv
# changes site-packages, so a cached answer never outlives the venv it describes.
_WORKBAY_RUNTIME_CACHE: dict[tuple[object, ...], bool] = {}


def _venv_identity(venv: Path, candidate: Path) -> tuple[object, ...]:
    stamped = [venv / "pyvenv.cfg", *sorted(venv.glob("lib*/python*/site-packages")), venv / "Lib" / "site-packages"]
    stamps = tuple((str(path), path.stat().st_mtime_ns) for path in stamped if path.exists())
    # Never resolve the interpreter: venv interpreters symlink to one base
    # Python, so its resolved path cannot tell two environments apart.
    return (str(venv.resolve()), candidate.name, stamps)


def _stop_probe(process: subprocess.Popen) -> None:
    try:
        if os.name == "posix":
            os.killpg(process.pid, signal.SIGKILL)
        else:
            process.kill()
    except OSError:
        pass
    try:
        process.wait(timeout=1.0)
    except subprocess.TimeoutExpired:
        pass


def _workbay_runtime_gap(candidate: Path, *, probe_timeout: float = VENV_PROBE_TIMEOUT_SECONDS) -> str | None:
    """Why ``candidate`` cannot serve WorkBay lanes, or ``None`` when it can.

    Only a real virtual environment (``pyvenv.cfg`` beside ``bin``/``Scripts``)
    is probed; a bare interpreter shim keeps the existence-only contract. The
    probe asks the venv's own interpreter whether it can locate every WorkBay
    runtime package, which covers ``.pth`` and editable installs and
    ``include-system-site-packages``. It ignores ambient ``PYTHON*`` variables
    and the caller's cwd, is bounded by ``probe_timeout`` (RES-02), and kills
    its whole process group on expiry. Only definitive answers are cached, so a
    transient stall is probed again rather than pinning lanes elsewhere.
    """
    venv = candidate.parent.parent
    if not (venv / "pyvenv.cfg").is_file():
        return None
    try:
        identity = _venv_identity(venv, candidate)
    except OSError as exc:
        return f"venv metadata unreadable ({exc})"
    cached = _WORKBAY_RUNTIME_CACHE.get(identity)
    if cached is not None:
        return None if cached else _MISSING_WORKBAY_RUNTIME
    env = {key: value for key, value in os.environ.items() if not key.startswith("PYTHON")}
    try:
        process = subprocess.Popen(
            [str(candidate), "-E", "-c", _WORKBAY_RUNTIME_PROBE],
            cwd=str(venv),
            env=env,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            start_new_session=os.name == "posix",
        )
    except (OSError, ValueError, subprocess.SubprocessError) as exc:
        return f"WorkBay runtime probe could not start ({exc})"
    try:
        returncode = process.wait(timeout=probe_timeout)
    except subprocess.TimeoutExpired:
        _stop_probe(process)
        return f"WorkBay runtime probe timed out after {probe_timeout:g}s"
    if returncode not in (0, 1):
        return f"WorkBay runtime probe exited {returncode}"
    _WORKBAY_RUNTIME_CACHE[identity] = returncode == 0
    return None if returncode == 0 else _MISSING_WORKBAY_RUNTIME


def _venv_has_workbay_runtime(candidate: Path, *, probe_timeout: float = VENV_PROBE_TIMEOUT_SECONDS) -> bool:
    """Whether ``candidate`` may run lane subprocesses (see ``_workbay_runtime_gap``)."""
    return _workbay_runtime_gap(candidate, probe_timeout=probe_timeout) is None


def _skipped_venvs(skipped: Mapping[str, str]) -> str:
    return "; ".join(f"{path}: {reason}" for path, reason in skipped.items())


def _skipped_suffix(skipped: Mapping[str, str]) -> str:
    return f"; skipped .venv interpreter(s) without the WorkBay runtime ({_skipped_venvs(skipped)})" if skipped else ""


def resolve_lane_python(
    orchestrator_root: Path | str | None = None,
    *,
    git_timeout: float | None = None,
    git_env: Mapping[str, str] | None = None,
    venv_probe_timeout: float | None = None,
) -> str:
    """Return the interpreter lane subprocesses must run under.

    ``sys.executable`` is ambient: it is whatever interpreter imported this
    package. A lane subprocess that writes to the handoff DB has to agree with
    that DB's schema, so its interpreter must be resolved from the same root
    that resolves the DB -- not inherited.

    Probe order:
    1. ``<orchestrator_root>/.venv`` -- the checkout's own environment.
    2. the primary checkout's ``.venv``, reached by collapsing a linked git
       worktree through plain ``rev-parse --git-common-dir`` (no
       ``--path-format=absolute``; that flag is git 2.31+ and would diverge
       from the DB side on older git). A relative common dir is normalised
       against ``root``, never the process cwd. The collapse then mirrors
       ``RuntimeConfig.for_repo`` / ``_resolve_primary_worktree_root``: walk
       up only when the path is literally named ``.git`` (bare-repo guard
       otherwise uses the path as-is). Ambient ``GIT_DIR`` /
       ``GIT_COMMON_DIR`` / ``GIT_WORK_TREE`` are stripped so an outer git
       invocation cannot redirect discovery. That strip set is shared with
       ``_resolve_primary_worktree_root`` and must change with it.
    ``git_timeout`` overrides the five-second timeout for the collapse probe;
    callers that need one timeout policy across several Git probes can pass
    their already-scrubbed ``git_env`` as well. The default keeps the existing
    five-second resolver timeout for other callers.

    3. ``sys.executable`` -- last resort, never an error. Any probe failure
       (including non-``OSError``/``SubprocessError`` decode failures) degrades
       here rather than raising into lane spawn. Exactly one warning per
       fallback names the cause: exception text, or returncode plus a capped
       stderr tail, or the terminal "no in-tree .venv" path when collapse
       succeeded but found nothing. Success stays quiet.

    A candidate inside a real virtual environment (``pyvenv.cfg`` present)
    must also be able to import the WorkBay runtime. A consumer repository's
    own application ``.venv`` usually cannot when WorkBay runs from a
    standalone ``uv tool`` install, so it is skipped and named in the single
    warning, and resolution continues toward ``sys.executable`` (ACX decision
    55523). ``venv_probe_timeout`` bounds each venv probe (default
    ``VENV_PROBE_TIMEOUT_SECONDS``).
    """
    if orchestrator_root is None:
        return sys.executable

    root = Path(orchestrator_root)
    probe_timeout = VENV_PROBE_TIMEOUT_SECONDS if venv_probe_timeout is None else venv_probe_timeout
    skipped: dict[str, str] = {}

    def select(base: Path) -> str | None:
        for candidate in (
            base / ".venv" / "bin" / "python",
            base / ".venv" / "Scripts" / "python.exe",
        ):
            if str(candidate) in skipped or not candidate.exists():
                continue
            try:
                gap = _workbay_runtime_gap(candidate, probe_timeout=probe_timeout)
            except Exception as exc:  # the probe must never raise into lane spawn
                gap = f"WorkBay runtime probe failed ({exc})"
            if gap is None:
                if skipped:
                    logger.warning(
                        "resolve_lane_python: skipped .venv interpreter(s) without the WorkBay runtime (%s); using %s",
                        _skipped_venvs(skipped),
                        candidate,
                    )
                return str(candidate)
            skipped[str(candidate)] = gap
        return None

    selected = select(root)
    if selected is not None:
        return selected

    # Step 1 missed: collapse linked worktree to primary checkout via git.
    try:
        clean_env = dict(os.environ if git_env is None else git_env)
        if git_env is None:
            for key in ("GIT_DIR", "GIT_COMMON_DIR", "GIT_WORK_TREE"):
                clean_env.pop(key, None)
        result = subprocess.run(
            [
                "git",
                "-C",
                str(root),
                "rev-parse",
                "--git-common-dir",
            ],
            capture_output=True,
            text=True,
            check=False,
            timeout=5 if git_timeout is None else git_timeout,
            env=clean_env,
        )
        if result.returncode != 0:
            stderr_tail = (result.stderr or "").strip()
            if len(stderr_tail) > 200:
                stderr_tail = stderr_tail[:200]
            logger.warning(
                "resolve_lane_python: git collapse failed for %s "
                "(returncode=%s, stderr=%s); falling back to ambient interpreter %s%s",
                root,
                result.returncode,
                stderr_tail,
                sys.executable,
                _skipped_suffix(skipped),
            )
            return sys.executable

        common_dir = (result.stdout or "").strip()
        if common_dir:
            common_path = Path(common_dir)
            if not common_path.is_absolute():
                common_path = (root / common_path).resolve()
            else:
                common_path = common_path.resolve()
            # Mirror RuntimeConfig.for_repo: walk up only for a .git common dir.
            primary = common_path.parent if common_path.name == ".git" else common_path
            selected = select(primary)
            if selected is not None:
                return selected
    except Exception as exc:
        logger.warning(
            "resolve_lane_python: git collapse failed for %s (%s); falling back toward ambient interpreter%s",
            root,
            exc,
            _skipped_suffix(skipped),
        )
        return sys.executable

    if skipped:
        logger.warning(
            "resolve_lane_python: skipped .venv interpreter(s) under %s without the WorkBay runtime (%s); "
            "using ambient interpreter %s",
            root,
            _skipped_venvs(skipped),
            sys.executable,
        )
        return sys.executable
    logger.warning(
        "resolve_lane_python: no in-tree .venv discoverable under %s; using ambient interpreter %s",
        root,
        sys.executable,
    )
    return sys.executable


def _escalate_effort(current: str) -> str | None:
    """Return the next higher effort level, or None if already at the ceiling."""
    normalized = str(current or "").strip().lower()
    try:
        idx = EFFORT_LADDER.index(normalized)
    except ValueError:
        return None
    if idx + 1 >= len(EFFORT_LADDER):
        return None
    return EFFORT_LADDER[idx + 1]


def extract_pyenv_version(commands: list[str]) -> str | None:
    for command in commands:
        match = PYENV_VERSION_PATTERN.search(str(command))
        if match:
            return match.group(1)
    return None


def _lane_runtime_profile(
    orchestrator_root: Path,
    *,
    task_ref: str | None,
    lane_id: str | None,
) -> tuple[str | None, list[str]]:
    if not task_ref or not lane_id:
        return None, []
    try:
        from workbay_orchestrator_mcp.orchestration.lane_manifest import get_lane_config

        lane = get_lane_config(task_ref, lane_id, orchestrator_root=str(orchestrator_root))
    except (ImportError, FileNotFoundError, KeyError, ValueError) as exc:
        logger.warning("_lane_runtime_profile: could not load lane config: %s", exc)
        return None, []
    if not isinstance(lane, dict):
        return None, []

    pyenv_version = extract_pyenv_version([str(command) for command in lane.get("test_commands", [])])

    extra_paths: list[str] = []
    if pyenv_version:
        pyenv_root = Path.home() / ".pyenv"
        venv_bin = pyenv_root / "versions" / pyenv_version / "bin"
        if venv_bin.exists():
            extra_paths.append(str(venv_bin))
        for candidate in (pyenv_root / "shims", pyenv_root / "bin"):
            if candidate.exists():
                extra_paths.append(str(candidate))
    return pyenv_version, extra_paths


def pythonpath_env(
    orchestrator_root: Path,
    *,
    task_ref: str | None = None,
    lane_id: str | None = None,
) -> dict[str, str]:
    """Return an env dict with local bridge paths, writable temp, and lane runtime hints."""
    env = os.environ.copy()
    pythonpath_parts = [
        str(orchestrator_root / "packages" / "workbay-codex-bridge" / "src"),
    ]
    existing = env.get("PYTHONPATH", "")
    env["PYTHONPATH"] = ":".join([*pythonpath_parts, existing]) if existing else ":".join(pythonpath_parts)

    temp_root = orchestrator_root / ".task-state" / "tmp"
    if lane_id:
        temp_root = temp_root / lane_id
    temp_root.mkdir(parents=True, exist_ok=True)
    temp_text = str(temp_root)
    env["TMPDIR"] = temp_text
    env["TMP"] = temp_text
    env["TEMP"] = temp_text

    pyenv_version, extra_paths = _lane_runtime_profile(
        orchestrator_root,
        task_ref=task_ref,
        lane_id=lane_id,
    )
    if pyenv_version:
        env["PYENV_VERSION"] = pyenv_version
    if extra_paths:
        current_path = env.get("PATH", "")
        env["PATH"] = ":".join([*extra_paths, current_path]) if current_path else ":".join(extra_paths)
    return env


@dataclass(frozen=True)
class _BackendRuntimeHintSpec:
    model_env: str
    effort_env: str
    model_prefixes: tuple[str, ...] = ()
    shared_session_mode_env: str | None = None
    shared_session_mode_value: str = "shared"


# The registry does not yet expose runtime environment hints. Keep the backend
# metadata together here until it does, including the legacy model-inference
# prefixes used when callers omit the backend id.
_BACKEND_RUNTIME_HINTS: dict[str, _BackendRuntimeHintSpec] = {
    "codex-cli": _BackendRuntimeHintSpec(
        model_env="CODEX_MODEL",
        effort_env="CODEX_REASONING_EFFORT",
        model_prefixes=("CODEX", "GPT", "O1", "O3", "O4"),
        shared_session_mode_env="CODEX_SUBAGENT_BRIDGE_SESSION_MODE",
    ),
    "codex-subagent": _BackendRuntimeHintSpec(
        model_env="CODEX_MODEL",
        effort_env="CODEX_REASONING_EFFORT",
        model_prefixes=("CODEX", "GPT", "O1", "O3", "O4"),
        shared_session_mode_env="CODEX_SUBAGENT_BRIDGE_SESSION_MODE",
    ),
    "claude-code": _BackendRuntimeHintSpec(
        model_env="ANTHROPIC_MODEL",
        effort_env="ANTHROPIC_REASONING_EFFORT",
        model_prefixes=("CLAUDE", "ANTHROPIC"),
    ),
}


def _runtime_hints_for_backend(backend: str | None, model: str | None) -> tuple[_BackendRuntimeHintSpec, ...]:
    if backend:
        hints = _BACKEND_RUNTIME_HINTS.get(backend)
        return (hints,) if hints else ()
    if not model:
        return ()

    upper_model = str(model).upper()
    return tuple(
        hints
        for hints in _BACKEND_RUNTIME_HINTS.values()
        if any(prefix in upper_model for prefix in hints.model_prefixes)
    )


def apply_backend_runtime_hints(
    env: dict[str, str],
    *,
    reasoning_effort: str | None = None,
    model: str | None = None,
    session_mode: str | None = None,
    backend: str | None = None,
) -> dict[str, str]:
    """Apply backend-specific runtime hints to an existing environment mapping."""
    runtime_hints = _runtime_hints_for_backend(backend, model)

    if model:
        for hints in runtime_hints:
            env.setdefault(hints.model_env, model)

    normalized_effort = str(reasoning_effort or "").strip().lower()
    if normalized_effort in CODEX_REASONING_EFFORTS:
        for hints in runtime_hints:
            env[hints.effort_env] = normalized_effort

    normalized_session_mode = str(session_mode or "").strip().lower()
    if normalized_session_mode == "shared_lane":
        for hints in runtime_hints:
            if hints.shared_session_mode_env:
                env[hints.shared_session_mode_env] = hints.shared_session_mode_value
    elif normalized_session_mode == "fresh_turn":
        env.pop("CODEX_SUBAGENT_BRIDGE_SESSION_MODE", None)
    return env


# ---------------------------------------------------------------------------
# Shared auto-reasoning effort resolution
# ---------------------------------------------------------------------------

# Markers matched against owned_paths and test_commands only (NOT objectives,
# which can contain repo-specific domain terms that leak across all lanes).
_AUTO_HIGH_PATH_MARKERS = (
    "mcp-workbay-handoff",
    "db/",
    "migrations",
    "scripts/mcp",
)

# Markers matched against lane_id (structural identity of the lane).
_AUTO_HIGH_LANE_ID_MARKERS = (
    "backend",
    "api",
    "infra",
)

_AUTO_MEDIUM_PATH_MARKERS = (
    "api/",
    "composer phpunit",
    "controller",
    "js/admin",
    "npm run test",
    "phpunit",
    "src/",
    "vitest",
)

_AUTO_MEDIUM_LANE_ID_MARKERS = (
    "frontend",
    "ui",
    "proxy",
)


def resolve_auto_reasoning_effort(
    *,
    orchestrator_root: Path,
    task_ref: str,
    lane_id: str,
    requested: str,
    cycle: int,
    prompt_override: str | None,
    previous_run_exhausted: bool = False,
) -> tuple[str | None, list[str]]:
    """Shared reasoning-effort resolver used by all backend adapters.

    Priority: explicit override > manifest preferred_reasoning_effort > auto scoring.
    """
    normalized = validate_reasoning_effort(requested) or "inherit"
    if normalized in {"inherit", ""}:
        return None, ["inherit existing Codex/default reasoning effort"]
    if normalized != "auto":
        return normalized, [f"explicit override: {normalized}"]

    # Load lane manifest
    try:
        from lane_manifest import get_lane_config

        lane = get_lane_config(task_ref, lane_id, orchestrator_root=str(orchestrator_root)) or {}
    except Exception:
        lane = {}

    # Check manifest-level preference first
    manifest_effort = str(lane.get("preferred_reasoning_effort") or "").strip().lower()
    if manifest_effort in CODEX_REASONING_EFFORTS:
        return manifest_effort, [f"manifest preferred_reasoning_effort: {manifest_effort}"]

    # Auto-scoring based on lane structure (not domain objectives)
    score = 0
    reasons: list[str] = []
    if cycle > 0:
        score += 2
        reasons.append("follow-up review/fix cycle")
    if prompt_override:
        score += 2
        reasons.append("fix prompt active")

    lid = lane_id.lower()
    owned_paths = [str(item).strip().lower() for item in lane.get("owned_paths", []) if str(item).strip()]
    test_commands = [str(item).strip().lower() for item in lane.get("test_commands", []) if str(item).strip()]
    path_haystack = "\n".join([*owned_paths, *test_commands])

    if any(marker in lid for marker in _AUTO_HIGH_LANE_ID_MARKERS):
        score += 2
        reasons.append("backend/infra lane id")
    elif any(marker in path_haystack for marker in _AUTO_HIGH_PATH_MARKERS):
        score += 2
        reasons.append("backend/infra owned paths")
    elif any(marker in lid for marker in _AUTO_MEDIUM_LANE_ID_MARKERS):
        score += 1
        reasons.append("application-layer lane id")
    elif any(marker in path_haystack for marker in _AUTO_MEDIUM_PATH_MARKERS):
        score += 1
        reasons.append("application-layer owned paths")

    docs_only = bool(owned_paths) and all(path.startswith("docs/") for path in owned_paths)
    if docs_only:
        score -= 1
        reasons.append("docs-only scope")

    if score >= 2:
        effort = "high"
    elif score <= 0:
        effort = "low"
    else:
        effort = "medium"

    if previous_run_exhausted:
        escalated = _escalate_effort(effort)
        if escalated is not None:
            reasons.append(f"escalated after exhaustion: {effort} -> {escalated}")
            effort = escalated

    return effort, reasons or [f"auto-selected {effort}"]
