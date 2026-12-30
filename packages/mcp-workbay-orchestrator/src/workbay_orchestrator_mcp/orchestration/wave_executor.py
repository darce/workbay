"""Durable, detached local executor for wave-supervisor lane jobs.

The executor keeps job state below the repository's Git directory and runs
trusted, explicitly configured argv in a detached local clone.  It never
integrates lane branches; the wave supervisor remains the sole integrator.
"""

from __future__ import annotations

import fcntl
import hashlib
import json
import math
import os
import re
import selectors
import shutil
import signal
import stat
import subprocess
import sys
import tempfile
import time
from collections.abc import Mapping
from contextlib import ExitStack
from dataclasses import dataclass
from pathlib import Path
from types import MappingProxyType
from typing import Any

from workbay_orchestrator_mcp.orchestration.grok_lane_config import resolve_commit_author_identity
from workbay_orchestrator_mcp.orchestration.wave_scheduler import diff_in_scope, owns_path

_SCHEMA_VERSION = 1
_IDENTIFIER_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$")
_HEX_RE = re.compile(r"^[0-9a-f]+$")
_STAGES = ("implement", "review", "fix", "test")
_MAX_SPEC_BYTES = 256 * 1024
_MAX_PLAN_BYTES = 128 * 1024
_MAX_RESULT_BYTES = 16 * 1024
_MAX_EVIDENCE_BYTES = 4096
_MAX_VERDICT_FINDINGS = 32
_REQUIRED_VERDICT_FIELDS = {"schema_version", "job_id", "plan_digest", "stage", "ok"}
_VERDICT_FIELDS = _REQUIRED_VERDICT_FIELDS | {"findings", "test_summary"}
_MAX_ARG_COUNT = 256
_MAX_ARG_BYTES = 4096
_MAX_TIMEOUT_S = 24 * 60 * 60
DEFAULT_WAVE_SLICE = "wb-wave.slice"
DEFAULT_WAVE_CPU_WEIGHT = 50
DEFAULT_WAVE_MEMORY_HIGH = "75%"
WAVE_SLICE_ENV = "WORKBAY_WAVE_SLICE"
WAVE_CPU_WEIGHT_ENV = "WORKBAY_WAVE_CPU_WEIGHT"
WAVE_MEMORY_HIGH_ENV = "WORKBAY_WAVE_MEMORY_HIGH"
_SLICE_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}\.slice$")
_CPU_WEIGHT_RE = re.compile(r"^[0-9]+$")
_MEMORY_HIGH_PCT_RE = re.compile(r"^[0-9]+(?:\.[0-9]+)?%$")
_MEMORY_HIGH_SIZE_RE = re.compile(r"^[1-9][0-9]*[KMGT]?$")
_FAILURE_CATEGORIES = frozenset(
    {
        "authentication_error",
        "unknown_config_field",
        "configuration_error",
        "schema_error",
        "rate_limit",
        "backend_failed",
        "stage_io_error",
        "invalid_backend_verdict",
    }
)
_REASONS = {
    "budget_exhausted",
    "command_failed",
    "clone_failed",
    "implement_failed",
    "review_failed",
    "review_mutated_tree",
    "fix_failed",
    "test_failed",
    "test_mutated_tree",
    "invalid_verdict",
    "untracked_files",
    "out_of_scope",
    "dirty_worktree",
    "invalid_job_state",
    "worker_exception",
}


class ExecutorError(ValueError):
    """Typed fail-closed executor error; ``status_code`` mirrors HTTP 429/4xx."""

    def __init__(self, reason: str, *, status_code: int = 400) -> None:
        self.reason = reason
        self.status_code = status_code
        super().__init__(reason)


@dataclass(frozen=True, slots=True)
class LanePlan:
    backend: str
    model: str
    effort: str
    speed: str
    commands: Mapping[str, tuple[str, ...]]
    timeout_s: float
    digest: str
    canonical: str
    allow_noop: bool = False


def _canonical(value: Any) -> str:
    try:
        return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False)
    except (TypeError, ValueError) as exc:
        raise ExecutorError("execution_plan_not_strict_json") from exc


def _sha256(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def _safe_identifier(value: object, field: str) -> str:
    if (
        not isinstance(value, str)
        or not _IDENTIFIER_RE.fullmatch(value)
        or ".." in value
        or value.endswith(".")
        or value.lower().endswith(".lock")
    ):
        raise ExecutorError(f"invalid_{field}")
    return value


def _normalise_plan(raw: object, lane_id: str, *, paths: object = ()) -> LanePlan:
    if not isinstance(raw, Mapping):
        raise ExecutorError("execution_lane_missing")
    expected = {"backend", "model", "effort", "speed", "commands", "timeout_s"}
    if not expected <= set(raw) or set(raw) - expected - {"allow_noop"}:
        raise ExecutorError("invalid_execution_lane_fields")
    allow_noop = raw.get("allow_noop", False)
    if type(allow_noop) is not bool:
        raise ExecutorError("invalid_execution_allow_noop")
    values: dict[str, str] = {}
    for key in ("backend", "model", "effort", "speed"):
        value = raw.get(key)
        if not isinstance(value, str) or not value.strip() or len(value) > 256:
            raise ExecutorError(f"invalid_execution_{key}")
        values[key] = value.strip()

    if values["backend"] in {"codex", "codex-remote"} and values["speed"] not in {"fast", "standard"}:
        raise ExecutorError("invalid_execution_speed")

    raw_commands = raw.get("commands")
    if not isinstance(raw_commands, Mapping) or set(raw_commands) != set(_STAGES):
        raise ExecutorError("invalid_execution_commands")
    commands: dict[str, tuple[str, ...]] = {}
    for stage in _STAGES:
        argv = raw_commands.get(stage)
        if not isinstance(argv, (list, tuple)) or not argv or len(argv) > _MAX_ARG_COUNT:
            raise ExecutorError(f"invalid_{stage}_argv")
        if any(not isinstance(arg, str) or not arg or len(arg.encode("utf-8")) > _MAX_ARG_BYTES for arg in argv):
            raise ExecutorError(f"invalid_{stage}_argv")
        commands[stage] = tuple(argv)

    timeout = raw.get("timeout_s")
    if isinstance(timeout, bool) or not isinstance(timeout, (int, float)):
        raise ExecutorError("invalid_execution_timeout")
    try:
        timeout_s = float(timeout)
    except OverflowError as exc:
        raise ExecutorError("invalid_execution_timeout") from exc
    if not math.isfinite(timeout_s) or timeout_s <= 0 or timeout_s > _MAX_TIMEOUT_S:
        raise ExecutorError("invalid_execution_timeout")

    if not isinstance(paths, (tuple, list)) or any(not isinstance(path, str) or not path for path in paths):
        raise ExecutorError("invalid_execution_paths")
    normalized = {
        "paths": sorted(set(paths)),
        "backend": values["backend"],
        "model": values["model"],
        "effort": values["effort"],
        "speed": values["speed"],
        "commands": {stage: list(commands[stage]) for stage in _STAGES},
        "timeout_s": timeout_s,
        "allow_noop": allow_noop,
    }
    canonical = _canonical(normalized)
    if len(canonical.encode("utf-8")) > _MAX_PLAN_BYTES:
        raise ExecutorError("execution_plan_too_large")
    return LanePlan(
        backend=values["backend"],
        model=values["model"],
        effort=values["effort"],
        speed=values["speed"],
        commands=MappingProxyType(commands),
        timeout_s=timeout_s,
        digest=_sha256(canonical),
        canonical=canonical,
        allow_noop=allow_noop,
    )


def _remaining(deadline: float) -> float:
    value = deadline - time.monotonic()
    if value <= 0:
        raise ExecutorError("budget_exhausted", status_code=429)
    return value


def _clean_env() -> dict[str, str]:
    """Do not let inherited Git routing/configuration escape the selected repo."""
    return {key: value for key, value in os.environ.items() if not key.startswith("GIT_")}


def resolve_wave_slice_properties(env: Mapping[str, str] | None = None) -> dict[str, Any]:
    """Return validated bounded systemd slice placement properties for wave workers."""
    source = os.environ if env is None else env

    raw_slice = source.get(WAVE_SLICE_ENV)
    if raw_slice is None:
        slice_name = DEFAULT_WAVE_SLICE
    else:
        if not isinstance(raw_slice, str):
            raise ExecutorError("invalid_wave_slice")
        slice_name = raw_slice.strip()
        if not _SLICE_RE.fullmatch(slice_name) or ".." in slice_name:
            raise ExecutorError("invalid_wave_slice")

    raw_cpu_weight = source.get(WAVE_CPU_WEIGHT_ENV)
    if raw_cpu_weight is None:
        cpu_weight = DEFAULT_WAVE_CPU_WEIGHT
    else:
        if not isinstance(raw_cpu_weight, str):
            raise ExecutorError("invalid_wave_cpu_weight")
        stripped_weight = raw_cpu_weight.strip()
        if not _CPU_WEIGHT_RE.fullmatch(stripped_weight):
            raise ExecutorError("invalid_wave_cpu_weight")
        cpu_weight = int(stripped_weight)
        if not 1 <= cpu_weight <= 10000:
            raise ExecutorError("invalid_wave_cpu_weight")

    raw_memory_high = source.get(WAVE_MEMORY_HIGH_ENV)
    if raw_memory_high is None:
        memory_high = DEFAULT_WAVE_MEMORY_HIGH
    else:
        if not isinstance(raw_memory_high, str):
            raise ExecutorError("invalid_wave_memory_high")
        memory_high = raw_memory_high.strip()
        if _MEMORY_HIGH_PCT_RE.fullmatch(memory_high):
            pct = float(memory_high[:-1])
            if not math.isfinite(pct) or pct <= 0.0 or pct > 100.0:
                raise ExecutorError("invalid_wave_memory_high")
        elif not _MEMORY_HIGH_SIZE_RE.fullmatch(memory_high):
            raise ExecutorError("invalid_wave_memory_high")

    return {
        "slice": slice_name,
        "CPUWeight": cpu_weight,
        "MemoryHigh": memory_high,
    }


def _git(
    repo: Path,
    *args: str,
    timeout: float = 15.0,
    deadline: float | None = None,
    strict: bool = False,
    input_data: bytes | None = None,
) -> str:
    if deadline is not None:
        timeout = min(timeout, _remaining(deadline))
    try:
        result = subprocess.run(
            ["git", "-C", str(repo), *args],
            stdin=subprocess.DEVNULL if input_data is None else None,
            input=input_data,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            timeout=timeout,
            check=False,
            env={**_clean_env(), "GIT_OPTIONAL_LOCKS": "0"},
        )
    except subprocess.TimeoutExpired as exc:
        if deadline is not None and time.monotonic() >= deadline:
            raise ExecutorError("budget_exhausted", status_code=429) from exc
        raise ExecutorError("git_command_failed") from exc
    except OSError as exc:
        raise ExecutorError("git_command_failed") from exc
    if result.returncode != 0 or (strict and result.stderr):
        raise ExecutorError("git_command_failed")
    if "-z" in args:
        return os.fsdecode(result.stdout)
    return result.stdout.decode("utf-8", errors="strict").strip()


def _gitdir(repo: Path) -> Path:
    root = repo.resolve(strict=True)
    if not root.is_dir():
        raise ExecutorError("invalid_repo")
    try:
        raw = _git(root, "rev-parse", "--absolute-git-dir")
    except ExecutorError as exc:
        raise ExecutorError("invalid_repo") from exc
    git_dir = Path(raw).resolve(strict=True)
    if not git_dir.is_dir():
        raise ExecutorError("invalid_repo")
    return git_dir


def _object_format(repo: Path) -> int:
    value = _git(repo, "rev-parse", "--show-object-format")
    if value == "sha1":
        return 40
    if value == "sha256":
        return 64
    raise ExecutorError("unsupported_git_object_format")


def _full_oid(value: object, length: int) -> bool:
    return isinstance(value, str) and len(value) == length and _HEX_RE.fullmatch(value) is not None


def _head(repo: Path, *, deadline: float | None = None) -> str:
    value = _git(repo, "rev-parse", "--verify", "HEAD^{commit}", deadline=deadline)
    if not _full_oid(value, _object_format(repo)):
        raise ExecutorError("invalid_base_commit")
    return value


def _base_for_wave(repo: Path, wave: str, object_length: int, *, deadline: float | None = None) -> str:
    for ref in (f"refs/heads/wave/{wave}", f"refs/heads/wave-base/{wave}"):
        timeout = 15.0 if deadline is None else _remaining(deadline)
        try:
            result = subprocess.run(
                ["git", "-C", str(repo), "rev-parse", "--verify", f"{ref}^{{commit}}"],
                stdin=subprocess.DEVNULL,
                stdout=subprocess.PIPE,
                stderr=subprocess.DEVNULL,
                timeout=timeout,
                check=False,
                env={**_clean_env(), "GIT_OPTIONAL_LOCKS": "0"},
            )
        except subprocess.TimeoutExpired as exc:
            if deadline is not None and time.monotonic() >= deadline:
                raise ExecutorError("budget_exhausted", status_code=429) from exc
            raise ExecutorError("git_command_failed") from exc
        if result.returncode == 0:
            value = result.stdout.decode("ascii", errors="strict").strip()
            if _full_oid(value, object_length):
                return value
        if deadline is not None and time.monotonic() >= deadline:
            raise ExecutorError("budget_exhausted", status_code=429)
    raise ExecutorError("wave_base_missing")


def _mkdir(path: Path) -> None:
    path.mkdir(mode=0o700, parents=True, exist_ok=True)
    try:
        path.chmod(0o700)
    except OSError:
        pass


def _fsync_dir(path: Path) -> None:
    fd = os.open(path, os.O_RDONLY | getattr(os, "O_DIRECTORY", 0))
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def _atomic_json(path: Path, value: Mapping[str, Any]) -> None:
    data = _canonical(value).encode("utf-8")
    if len(data) > _MAX_SPEC_BYTES:
        raise ExecutorError("job_state_too_large")
    _mkdir(path.parent)
    temp = path.with_name(f".{path.name}.{os.getpid()}.{time.time_ns()}.tmp")
    fd = os.open(temp, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    try:
        with os.fdopen(fd, "wb") as stream:
            stream.write(data)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temp, path)
        _fsync_dir(path.parent)
    finally:
        try:
            temp.unlink()
        except FileNotFoundError:
            pass


def _failure_category(path: Path, code: int) -> str | None:
    """Accept only bounded, regular launcher receipts matching this exit."""
    try:
        fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
        with os.fdopen(fd, "rb") as stream:
            if not stat.S_ISREG(os.fstat(fd).st_mode):
                return None
            raw = stream.read(513)
        if len(raw) > 512:
            return None
        data = json.loads(raw)
    except (OSError, ValueError, RecursionError):
        return None
    if not isinstance(data, dict) or type(data.get("exit_code")) is not int or data["exit_code"] != code:
        return None
    reason = data.get("reason")
    return reason if isinstance(reason, str) and reason in _FAILURE_CATEGORIES else None


def _read_json(path: Path, *, max_bytes: int = _MAX_SPEC_BYTES) -> dict[str, Any]:
    try:
        with path.open("rb") as stream:
            raw = stream.read(max_bytes + 1)
    except OSError as exc:
        raise ExecutorError("job_state_missing") from exc
    if len(raw) > max_bytes:
        raise ExecutorError("job_state_too_large")

    def no_duplicate_keys(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
        output: dict[str, Any] = {}
        for key, value in pairs:
            if key in output:
                raise ValueError("duplicate key")
            output[key] = value
        return output

    try:
        value = json.loads(
            raw, object_pairs_hook=no_duplicate_keys, parse_constant=lambda _: (_ for _ in ()).throw(ValueError())
        )
    except (json.JSONDecodeError, UnicodeDecodeError, ValueError) as exc:
        raise ExecutorError("invalid_job_state") from exc
    if not isinstance(value, dict):
        raise ExecutorError("invalid_job_state")
    return value


class _FileLock:
    def __init__(self, path: Path, *, deadline: float | None = None, wait: bool = True) -> None:
        _mkdir(path.parent)
        self._file = path.open("a+b")
        self._locked = False
        while True:
            try:
                fcntl.flock(self._file.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
                self._locked = True
                break
            except BlockingIOError:
                if not wait:
                    self._file.close()
                    raise ExecutorError("coordinator_busy", status_code=429)
                if deadline is not None and time.monotonic() >= deadline:
                    self._file.close()
                    raise ExecutorError("budget_exhausted", status_code=429)
                time.sleep(0.01)

    def close(self) -> None:
        if self._locked:
            fcntl.flock(self._file.fileno(), fcntl.LOCK_UN)
            self._locked = False
        self._file.close()

    def __enter__(self) -> _FileLock:
        return self

    def __exit__(self, _type: object, _value: object, _traceback: object) -> None:
        self.close()


def _proc_start_identity(pid: int) -> str | None:
    try:
        stat = Path(f"/proc/{pid}/stat").read_text(encoding="ascii")
        close = stat.rfind(")")
        fields = stat[close + 2 :].split()
        return fields[19] if close >= 0 and len(fields) > 19 else None
    except (OSError, UnicodeError):
        return None


def _boot_id() -> str:
    try:
        value = Path("/proc/sys/kernel/random/boot_id").read_text(encoding="ascii").strip()
        return value[:64]
    except OSError:
        return "unknown"


def _proc_cmdline(pid: int) -> list[str] | None:
    try:
        raw = Path(f"/proc/{pid}/cmdline").read_bytes()
        return [item.decode("utf-8", errors="replace") for item in raw.split(b"\0") if item]
    except OSError:
        return None


def _worker_process_matches(pid: int, start: object, job_id: str, digest: str) -> bool:
    if type(pid) is not int or _proc_start_identity(pid) != start:
        return False
    argv = _proc_cmdline(pid)
    if not argv:
        return False
    return "--wave-worker" in argv and job_id in argv and digest in argv


def _find_worker(job_id: str, digest: str) -> tuple[int, str] | None:
    proc_root = Path("/proc")
    try:
        entries = list(proc_root.iterdir())
    except OSError:
        return None
    for entry in entries:
        if not entry.name.isdigit():
            continue
        pid = int(entry.name)
        argv = _proc_cmdline(pid)
        if argv and "--wave-worker" in argv and job_id in argv and digest in argv:
            start = _proc_start_identity(pid)
            if start is not None:
                return pid, start
    return None


class LaneExecutor:
    """Durable local job adapter implementing the supervisor LaneExecutor API."""

    def __init__(self, repo: Path, spec: Mapping[str, Any], *, local: bool = False) -> None:
        self.local = local
        if sys.platform != "linux":
            raise ExecutorError("linux_executor_required")
        self.repo = repo.resolve(strict=True)
        self.git_dir = _gitdir(self.repo)
        self.object_length = _object_format(self.repo)
        wave = spec.get("wave")
        self.wave = _safe_identifier(wave, "wave")
        raw_execution = spec.get("execution")
        if not isinstance(raw_execution, Mapping) or set(raw_execution) != {"schema_version", "lanes"}:
            raise ExecutorError("execution_plan_required")
        if type(raw_execution.get("schema_version")) is not int or raw_execution["schema_version"] != _SCHEMA_VERSION:
            raise ExecutorError("unsupported_execution_schema")
        raw_lanes = raw_execution.get("lanes")
        if not isinstance(raw_lanes, Mapping) or not raw_lanes or len(raw_lanes) > 256:
            raise ExecutorError("execution_lanes_required")
        lanes = spec.get("lanes", {})
        if not isinstance(lanes, Mapping):
            raise ExecutorError("invalid_execution_paths")
        plans: dict[str, LanePlan] = {}
        for raw_lane_id, raw_plan in raw_lanes.items():
            lane_id = _safe_identifier(raw_lane_id, "lane_id")
            lane = lanes.get(lane_id, {})
            if not isinstance(lane, Mapping):
                raise ExecutorError("invalid_execution_paths")
            plans[lane_id] = _normalise_plan(raw_plan, lane_id, paths=lane.get("paths", ()))
        self.plans = MappingProxyType(plans)
        self.state_root = self.git_dir / "workbay-waveexecutor" / "waves" / self.wave
        _mkdir(self.state_root)
        self.jobs_root = self.state_root / "jobs"
        self.identities_root = self.state_root / "identities"
        self.locks_root = self.state_root / "locks"
        _mkdir(self.jobs_root)
        _mkdir(self.identities_root)
        _mkdir(self.locks_root)
        try:
            self._coordinator_lock = _FileLock(self.state_root / "coordinator.lock", wait=False)
        except BlockingIOError as exc:  # pragma: no cover - flock uses nonblocking retries
            raise ExecutorError("coordinator_busy", status_code=429) from exc
        except Exception as exc:
            if isinstance(exc, ExecutorError):
                raise
            raise ExecutorError("coordinator_busy", status_code=429) from exc

    def close(self) -> None:
        lock = getattr(self, "_coordinator_lock", None)
        if lock is not None:
            lock.close()
            self._coordinator_lock = None

    def __enter__(self) -> LaneExecutor:
        return self

    def __exit__(self, _type: object, _value: object, _traceback: object) -> None:
        self.close()

    def _plan(self, lane_id: object) -> tuple[str, LanePlan]:
        safe_lane_id = _safe_identifier(lane_id, "lane_id")
        plan = self.plans.get(safe_lane_id)
        if plan is None:
            raise ExecutorError("execution_lane_missing")
        return safe_lane_id, plan

    def _identity(self, lane_id: str, attempt: int) -> str:
        return _sha256(_canonical({"wave": self.wave, "lane_id": lane_id, "attempt": attempt}))[:40]

    def _job_id(self, lane_id: str, attempt: int, digest: str) -> str:
        return _sha256(_canonical({"wave": self.wave, "lane_id": lane_id, "attempt": attempt, "plan_digest": digest}))[
            :40
        ]

    def _job_dir(self, job_id: str) -> Path:
        if not re.fullmatch(r"[0-9a-f]{40}", job_id):
            raise ExecutorError("invalid_job_id")
        return self.jobs_root / job_id

    def _load_job(self, job: object) -> tuple[dict[str, Any], Path]:
        return _load_job_state(self, job)

    def submit(self, wave: str, lane_id: str, attempt: int) -> dict[str, Any]:
        return _submit_job(self, wave, lane_id, attempt)

    def _public_job(self, state: Mapping[str, Any]) -> dict[str, Any]:
        return {
            "job_id": state["job_id"],
            "wave": state["wave"],
            "lane_id": state["lane_id"],
            "attempt": state["attempt"],
            "plan_digest": state["plan_digest"],
        }

    def status(self, job: dict[str, Any]) -> str:
        return _job_status(self, job)

    def _mark_lost(self, job_dir: Path, state: dict[str, Any], reason: str) -> str:
        return _update_state(job_dir / "state.json", status="lost", terminal_reason=reason, finished_at=time.time())

    supports_lost_collection = True

    def collect(self, job: dict[str, Any]) -> dict[str, Any]:
        return _collect_with_salvage(self, job)

    def release_checkouts(self) -> dict[str, str]:
        """Discard only clean clones whose work is pinned in the wave repository."""
        outcomes = {}
        for job_dir in self.jobs_root.iterdir():
            try:
                if not stat.S_ISDIR(job_dir.lstat().st_mode):
                    outcomes[job_dir.name] = "kept"
                    continue
                checkout = job_dir / "checkout"
                releasing = job_dir / ".checkout.releasing"
                if not (_present(checkout) or _present(releasing)):
                    continue
                outcomes[job_dir.name] = "kept"
                deadline = time.monotonic() + 5
                with _FileLock(job_dir / "worker.lock", deadline=deadline):
                    if _present(releasing):
                        _remove_releasing(releasing)
                    if _present(checkout):
                        if not self._can_release(job_dir, deadline) or _present(releasing):
                            continue
                        checkout.rename(releasing)
                        _fsync_dir(job_dir)
                        _remove_releasing(releasing)
                    if not (_present(checkout) or _present(releasing)):
                        outcomes[job_dir.name] = "released"
            except Exception:
                outcomes[job_dir.name] = "kept"
        return outcomes

    def _can_release(self, job_dir: Path, deadline: float) -> bool:
        checkout = job_dir / "checkout"
        if (
            not stat.S_ISDIR(checkout.lstat().st_mode)
            or not stat.S_ISDIR((checkout / ".git").lstat().st_mode)
            or not stat.S_ISREG((job_dir / "state.json").lstat().st_mode)
        ):
            return False
        job = self._public_job(_read_json(job_dir / "state.json"))
        if job["job_id"] != job_dir.name:
            return False
        state, _ = self._load_job(job)
        if state["status"] != "done":
            return False
        if state.get("job_unit"):
            while _unit_state(state["job_unit"], _remaining(deadline)) not in {"inactive", "failed"}:
                time.sleep(min(0.1, _remaining(deadline)))
        if not _pinned_receipt(self, state):
            return False
        tip = state["candidate_tip"]
        _git(self.repo, "--no-replace-objects", "rev-list", "--objects", f"{state['base_sha']}..{tip}", strict=True)
        return _plain_clone(self.repo, checkout, tip, state["base_sha"])

    def gate(self, repo: str | os.PathLike[str], lane_id: str, tip: str) -> dict[str, Any]:
        return _validate_gate_evidence(self, repo, lane_id, tip)

    @staticmethod
    def _valid_verdict_receipt(receipt: object, state: Mapping[str, Any], stage: str, ok: bool) -> bool:
        return _valid_verdict_receipt(receipt, state, stage, ok)


def _load_job_state(executor: LaneExecutor, job: object) -> tuple[dict[str, Any], Path]:
    if not isinstance(job, Mapping):
        raise ExecutorError("invalid_job_record")
    if set(job) != {"job_id", "wave", "lane_id", "attempt", "plan_digest"}:
        raise ExecutorError("invalid_job_record")
    job_id = job.get("job_id")
    if not isinstance(job_id, str) or not re.fullmatch(r"[0-9a-f]{40}", job_id):
        raise ExecutorError("invalid_job_record")
    job_dir = executor._job_dir(job_id)
    state = _read_json(job_dir / "state.json")
    required = {
        "schema_version",
        "job_id",
        "wave",
        "lane_id",
        "attempt",
        "plan_digest",
        "plan",
        "base_sha",
        "branch",
        "checkout",
        "deadline_monotonic",
        "boot_id",
        "created_at",
        "status",
        "stages",
        "terminal_reason",
    }
    if (
        not required.issubset(state)
        or type(state.get("schema_version")) is not int
        or state.get("schema_version") != _SCHEMA_VERSION
        or state.get("job_id") != job_id
    ):
        raise ExecutorError("invalid_job_state")
    if state.get("wave") != executor.wave:
        raise ExecutorError("invalid_job_state")
    if any(job.get(key) != state.get(key) for key in ("job_id", "wave", "lane_id", "attempt", "plan_digest")):
        raise ExecutorError("job_record_mismatch")
    if not isinstance(state.get("lane_id"), str) or state["lane_id"] not in executor.plans:
        raise ExecutorError("invalid_job_state")
    if state.get("plan_digest") != executor.plans[state["lane_id"]].digest:
        raise ExecutorError("job_plan_mismatch")
    if type(state.get("attempt")) is not int or state["attempt"] < 1:
        raise ExecutorError("invalid_job_state")
    plan = executor.plans[state["lane_id"]]
    if state.get("plan") != json.loads(plan.canonical):
        raise ExecutorError("job_plan_mismatch")
    if state.get("job_id") != executor._job_id(state["lane_id"], state["attempt"], state["plan_digest"]):
        raise ExecutorError("invalid_job_state")
    if not _full_oid(state.get("base_sha"), executor.object_length):
        raise ExecutorError("invalid_job_state")
    if state.get("checkout") != str(job_dir / "checkout"):
        raise ExecutorError("invalid_job_state")
    deadline = state.get("deadline_monotonic")
    status_value = state.get("status")
    try:
        valid_deadline = (
            not isinstance(deadline, bool)
            and isinstance(deadline, (int, float))
            and math.isfinite(float(deadline))
            and float(deadline) > 0
        )
    except OverflowError:
        valid_deadline = False
    if (
        not valid_deadline
        or not isinstance(status_value, str)
        or status_value not in {"queued", "starting", "running", "done", "lost", "unknown"}
    ):
        raise ExecutorError("invalid_job_state")
    if state.get("branch") != f"lane/{state['lane_id']}" or not isinstance(state.get("stages"), dict):
        raise ExecutorError("invalid_job_state")
    return state, job_dir


def _submit_job(executor: LaneExecutor, wave: str, lane_id: str, attempt: int) -> dict[str, Any]:
    safe_wave = _safe_identifier(wave, "wave")
    if safe_wave != executor.wave:
        raise ExecutorError("wave_mismatch")
    safe_lane_id, plan = executor._plan(lane_id)
    if type(attempt) is not int or attempt < 1 or attempt > 1_000_000:
        raise ExecutorError("invalid_attempt")
    admission_deadline = time.monotonic() + plan.timeout_s
    identity = executor._identity(safe_lane_id, attempt)
    identity_path = executor.identities_root / f"{identity}.json"
    lock_path = executor.locks_root / f"identity-{identity}.lock"
    with _FileLock(lock_path, deadline=admission_deadline):
        existing_identity: dict[str, Any] | None = None
        if identity_path.exists():
            existing_identity = _read_json(identity_path)
            if existing_identity.get("plan_digest") != plan.digest:
                raise ExecutorError("plan_mismatch")
            job_id = existing_identity.get("job_id")
            if not isinstance(job_id, str):
                raise ExecutorError("invalid_job_state")
            state, _job_dir = executor._load_job(
                {
                    "job_id": job_id,
                    "wave": executor.wave,
                    "lane_id": safe_lane_id,
                    "attempt": attempt,
                    "plan_digest": plan.digest,
                }
            )
            return executor._public_job(state)

        job_id = executor._job_id(safe_lane_id, attempt, plan.digest)
        job_dir = executor._job_dir(job_id)
        if job_dir.exists():
            raise ExecutorError("orphaned_job_intent")
        base_sha = _base_for_wave(executor.repo, executor.wave, executor.object_length, deadline=admission_deadline)
        # Shared clones borrow this history even if the wave branch is reset.
        _git(
            executor.repo,
            "-c",
            "core.fsync=reference",
            "update-ref",
            f"refs/workbay/checkout-bases/{base_sha}",
            base_sha,
            deadline=admission_deadline,
        )
        branch = f"lane/{safe_lane_id}"
        checkout = job_dir / "checkout"
        state: dict[str, Any] = {
            "schema_version": _SCHEMA_VERSION,
            "job_id": job_id,
            "wave": executor.wave,
            "lane_id": safe_lane_id,
            "attempt": attempt,
            "plan_digest": plan.digest,
            "plan": json.loads(plan.canonical),
            "base_sha": base_sha,
            "branch": branch,
            "checkout": str(checkout),
            "deadline_monotonic": admission_deadline,
            "boot_id": _boot_id(),
            "created_at": time.time(),
            "status": "starting",
            "stages": {},
            "terminal_reason": None,
            "candidate_tip": None,
            "tree": None,
            "pipeline_ok": False,
            "current_stage": None,
            "worker_pid": None,
            "worker_start": None,
            "worker_boot_id": None,
            "collected": None,
        }
        _mkdir(job_dir)
        # Identity and durable intent precede Popen: ambiguity never permits
        # a second effect for this wave/lane/attempt.
        _atomic_json(identity_path, {"schema_version": _SCHEMA_VERSION, "plan_digest": plan.digest, "job_id": job_id})
        _atomic_json(job_dir / "state.json", state)
        _fsync_dir(job_dir)
        if admission_deadline <= time.monotonic():
            state.update(status="done", terminal_reason="budget_exhausted", finished_at=time.time())
            _atomic_json(job_dir / "state.json", state)
            raise ExecutorError("budget_exhausted", status_code=429)
        _launch_worker(executor, job_dir, state, plan, admission_deadline)
        return executor._public_job(state)


def _launch_worker(
    executor: LaneExecutor, job_dir: Path, state: dict[str, Any], plan: LanePlan, admission_deadline: float
) -> None:
    """Launch once after the caller has persisted job identity and intent."""
    job_id = state["job_id"]
    command = [
        sys.executable,
        str(Path(__file__).resolve()),
        "--wave-worker",
        "--repo",
        str(executor.repo),
        "--wave",
        executor.wave,
        "--job-id",
        job_id,
        "--plan-digest",
        plan.digest,
    ]
    env = _clean_env()
    src_root = str(Path(__file__).resolve().parents[2])
    env["PYTHONPATH"] = src_root + (os.pathsep + env["PYTHONPATH"] if env.get("PYTHONPATH") else "")
    if not executor.local:
        unit = "workbay-job-" + _sha256(str(executor.git_dir) + ":" + job_id) + ".service"
        _update_state(job_dir / "state.json", job_unit=unit)
        slice_props = resolve_wave_slice_properties(env)
        # env -i also removes Git routing inherited from the user manager.
        command = [
            "systemd-run",
            "--user",
            "--quiet",
            "--collect",
            "--unit=" + unit,
            "--slice=" + str(slice_props["slice"]),
            "--service-type=exec",
            "--expand-environment=no",
            "--property=Restart=no",
            "--property=CPUWeight=" + str(slice_props["CPUWeight"]),
            "--property=MemoryHigh=" + str(slice_props["MemoryHigh"]),
            "--property=WorkingDirectory=" + str(executor.repo),
            "--",
            "/usr/bin/env",
            "-i",
            *[f"{key}={value}" for key, value in env.items()],
            *command,
        ]
        try:
            launched = subprocess.run(
                command,
                stdin=subprocess.DEVNULL,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.PIPE,
                env=env,
                timeout=_remaining(admission_deadline),
                check=False,
            )
            if launched.returncode:
                raise ExecutorError("systemd_job_launch_failed")
        except (OSError, subprocess.TimeoutExpired, ExecutorError) as exc:
            # A timeout has unknown outcome: retain identity and never relaunch.
            _update_state(job_dir / "state.json", status="unknown")
            raise ExecutorError("systemd_job_launch_failed") from exc
    else:
        try:
            process = subprocess.Popen(
                command,
                cwd=executor.repo,
                stdin=subprocess.DEVNULL,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                env=env,
                close_fds=True,
                start_new_session=True,
            )
        except OSError as exc:
            state.update(status="lost", terminal_reason="spawn_failed", finished_at=time.time())
            _atomic_json(job_dir / "state.json", state)
            raise ExecutorError("spawn_failed") from exc
        _update_state(
            job_dir / "state.json",
            worker_pid=process.pid,
            worker_start=_proc_start_identity(process.pid),
            worker_boot_id=_boot_id(),
        )


def _job_status(executor: LaneExecutor, job: dict[str, Any]) -> str:
    state, job_dir = executor._load_job(job)
    if state.get("status") == "done":
        return "done"
    if state.get("status") == "queued":
        return "queued"
    if state.get("status") not in {"starting", "running", "unknown"}:
        return "lost"
    if state.get("boot_id") != _boot_id():
        return executor._mark_lost(job_dir, state, "host_restarted")
    pid = state.get("worker_pid")
    start = state.get("worker_start")
    if _worker_process_matches(pid, start, state["job_id"], state["plan_digest"]):
        if state.get("status") != "running":
            return _update_state(job_dir / "state.json", status="running")
        return "running"
    recovered = _find_worker(state["job_id"], state["plan_digest"])
    if recovered is not None:
        return _update_state(
            job_dir / "state.json",
            status="running",
            worker_pid=recovered[0],
            worker_start=recovered[1],
            worker_boot_id=_boot_id(),
        )
    # A worker can durably finish between the first read and process
    # identity check. Re-read before recording loss so completion wins.
    latest = _read_json(job_dir / "state.json")
    if latest.get("status") == "done":
        return "done"
    if latest.get("status") == "lost":
        return "lost"
    if latest.get("status") == "queued":
        return "queued"
    recovered = _find_worker(latest.get("job_id", ""), latest.get("plan_digest", ""))
    if recovered is not None:
        return _update_state(
            job_dir / "state.json",
            status="running",
            worker_pid=recovered[0],
            worker_start=recovered[1],
            worker_boot_id=_boot_id(),
        )
    if latest.get("job_unit"):
        # Type=exec acknowledges env(1); Python may not have published its
        # process identity yet. The manager owns that startup interval.
        if _unit_state(latest["job_unit"], 5) in {"active", "activating", "reloading"}:
            return "running"
    return executor._mark_lost(job_dir, latest, "worker_identity_missing")


def _unit_state(unit: str, timeout: float) -> str:
    try:
        active = subprocess.run(
            ["systemctl", "--user", "show", unit, "--property=ActiveState", "--value"],
            capture_output=True,
            text=True,
            timeout=timeout,
            env=_clean_env(),
            check=False,
        )
    except (OSError, subprocess.TimeoutExpired) as exc:
        raise ExecutorError("systemd_job_status_unavailable") from exc
    if active.returncode:
        raise ExecutorError("systemd_job_status_unavailable")
    return active.stdout.strip()


def _fetch_candidate(repo: Path, checkout: Path, tip: str, *, timeout_s: float = 30) -> str:
    """Receive candidate objects privately; publish only completed packs."""
    scratch: Path | None = None
    try:
        common = (repo / _git(repo, "rev-parse", "--git-common-dir")).resolve()
        objects = common / "objects"
        scratch = Path(tempfile.mkdtemp(prefix="workbay-wave-fetch-", dir=common))
        received = scratch / "objects"
        received.mkdir()
        env = {
            **_clean_env(),
            "GIT_OPTIONAL_LOCKS": "0",
            "GIT_OBJECT_DIRECTORY": str(received),
            "GIT_ALTERNATE_OBJECT_DIRECTORIES": str(objects),
        }
        with subprocess.Popen(
            [
                "git",
                "-C",
                str(repo),
                "-c",
                "fetch.unpackLimit=1",
                "-c",
                "transfer.unpackLimit=1",
                "fetch",
                "--no-tags",
                str(checkout),
                tip,
            ],
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            env=env,
            start_new_session=True,
        ) as proc:
            try:
                proc.communicate(timeout=timeout_s)
            except subprocess.TimeoutExpired:
                try:
                    os.killpg(proc.pid, signal.SIGKILL)
                except ProcessLookupError:
                    pass
                proc.wait()
                return "local_fetch_timeout"
            if proc.returncode != 0:
                return "local_fetch_failed"
        # Loose objects are unexpected with unpackLimit=1. Validate before
        # publishing anything so a failed receive cannot affect shared objects.
        if any(path.name not in {"pack", "info"} for path in received.iterdir()):
            return "local_fetch_failed"
        packs = sorted((received / "pack").glob("pack-*.pack"))
        if any(not pack.with_suffix(".idx").is_file() for pack in packs):
            return "local_fetch_failed"
        if packs:
            destination = objects / "pack"
            destination.mkdir(exist_ok=True)
            for pack in packs:
                # Git readers discover a pack by its index, so install it last.
                for suffix in (".pack", ".rev", ".idx"):
                    if suffix == ".idx":
                        _fsync_dir(destination)
                    source = pack.with_suffix(suffix)
                    target = destination / source.name
                    existing = target.exists()
                    if suffix == ".rev" and not existing and not source.exists():
                        continue
                    with (target if existing else source).open("rb") as stream:
                        os.fsync(stream.fileno())
                    if not existing:
                        os.replace(source, target)
            _fsync_dir(destination)
        return "ok"
    except (OSError, ExecutorError):
        return "local_fetch_failed"
    finally:
        if scratch is not None:
            shutil.rmtree(scratch, ignore_errors=True)


def _readable_git_entries(path: Path, *, optional: bool = True) -> bool:
    try:
        mode = path.lstat().st_mode
    except FileNotFoundError:
        # A repository can have no reflogs or only packed refs.
        return optional
    if stat.S_ISDIR(mode):
        return all(_readable_git_entries(child, optional=False) for child in path.iterdir())
    return stat.S_ISREG(mode) and os.access(path, os.R_OK)


def _present(path: Path) -> bool:
    try:
        path.lstat()
    except FileNotFoundError:
        return False
    return True


def _remove_releasing(path: Path) -> None:
    if not stat.S_ISDIR(path.lstat().st_mode):
        raise ExecutorError("invalid_release_directory")
    # fwalk opens real directories without following symlinks, including ignored ones.
    for _, _, _, fd in os.fwalk(path, follow_symlinks=False):
        mode = os.fstat(fd).st_mode
        if mode & stat.S_IRWXU != stat.S_IRWXU:
            os.fchmod(fd, stat.S_IMODE(mode) | stat.S_IRWXU)
    shutil.rmtree(path)


def _nested_git(path: Path, root: Path) -> bool:
    with os.scandir(path) as entries:
        for entry in entries:
            if entry.name == ".git" and path != root:
                return True
            if entry.is_dir(follow_symlinks=False) and _nested_git(Path(entry.path), root):
                return True
    return False


def _plain_clone(repo: Path, checkout: Path, tip: str, base: str) -> bool:
    git_dir = checkout / ".git"
    allowed = {
        "HEAD",
        "config",
        "description",
        "index",
        "packed-refs",
        "COMMIT_EDITMSG",
        "refs",
        "logs",
        "objects",
        "hooks",
        "info",
        "branches",
    }
    if any(entry.name not in allowed for entry in git_dir.iterdir()):
        return False
    if _gitdir(checkout) != git_dir or _nested_git(checkout, checkout):
        return False
    if _head(checkout) != tip or _status(checkout, strict=True):
        return False
    files = _git(checkout, "ls-files", "-v", "-z", strict=True)
    if any(not item.startswith("H ") for item in files.split("\0") if item):
        return False
    # Git can silently skip unreadable loose refs or reflogs.
    if not all(_readable_git_entries(git_dir / name) for name in ("refs", "logs")):
        return False
    refs = ("--no-replace-objects", "for-each-ref", "--format=%(objecttype) %(refname) %(objectname)")
    noncommits = {line for line in _git(checkout, *refs, strict=True).split("\n") if not line.startswith("commit ")}
    if noncommits and not noncommits.issubset(_git(repo, *refs, strict=True).split("\n")):
        return False
    # A reset can leave the only copy of a commit in a reflog.
    extra = _git(
        checkout,
        "--no-replace-objects",
        "rev-list",
        "--all",
        "--reflog",
        "--not",
        tip,
        base,
        strict=True,
    )
    return not extra or not _git(
        repo,
        "--no-replace-objects",
        "rev-list",
        "--stdin",
        "--not",
        "--all",
        input_data=(extra + "\n").encode("ascii"),
        strict=True,
    )


def _collection_ref(state: Mapping[str, Any]) -> str:
    return f"refs/workbay-lanes/{state['wave']}/{state['lane_id']}/{state['job_id']}"


def _pinned_receipt(executor: LaneExecutor, state: Mapping[str, Any]) -> bool:
    receipt = state.get("collected")
    tip = state.get("candidate_tip")
    ref = _collection_ref(state)
    if (
        not _full_oid(tip, executor.object_length)
        or not isinstance(state.get("pipeline_ok"), bool)
        or not isinstance(receipt, dict)
        or receipt.get("tip") != tip
        or receipt.get("local_ref") != ref
        or receipt.get("branch") != state["branch"]
        or receipt.get("plan_digest") != state["plan_digest"]
        or not _full_oid(state.get("tree"), executor.object_length)
        or receipt.get("tree") != state.get("tree")
        or receipt.get("pipeline_ok") is not state.get("pipeline_ok")
    ):
        return False
    try:
        repo = executor.repo
        direct = _git(
            repo,
            "--no-replace-objects",
            "for-each-ref",
            "--format=%(refname) %(objecttype) %(objectname):%(symref)",
            ref,
            strict=True,
        )
        if direct != f"{ref} commit {tip}:":
            return False
        if _git(repo, "--no-replace-objects", "rev-parse", "--verify", f"{tip}^{{tree}}", strict=True) != state["tree"]:
            return False
        _git(repo, "--no-replace-objects", "merge-base", "--is-ancestor", state["base_sha"], tip, strict=True)
        return True
    except ExecutorError:
        return False


def _collection_detail(state: Mapping[str, Any]) -> str:
    if state.get("pipeline_ok") is True:
        return "ok"
    detail = str(state.get("terminal_reason") or "pipeline_failed")
    if detail == "implement_failed":
        stage = state["stages"].get("implement", {})
        code = stage.get("exit_code")
        category = stage.get("category")
        if type(code) is int and code:
            label = f"{category} " if isinstance(category, str) and category in _FAILURE_CATEGORIES else ""
            detail = f"implement_failed: {label}exit_{code}"
    return detail


def _collect_with_salvage(executor: LaneExecutor, job: dict[str, Any]) -> dict[str, Any]:
    result = _collect_job(executor, job)
    if result["ok"]:
        return result
    try:
        from . import wave_salvage

        state, directory = executor._load_job(job)
        if state["status"] not in {"done", "lost"}:
            return result
        # A broken pin after successful collection and release is a receipt
        # validation failure. There is no longer a job checkout to save.
        receipt = state.get("collected")
        if (
            isinstance(receipt, dict)
            and receipt.get("pipeline_ok") is True
            and not _present(directory / "checkout")
        ):
            return result
        try:
            with ExitStack() as locks:
                wave_salvage._lock(locks, directory / "state.lock")
                wave_salvage._lock(locks, directory / "worker.lock")
                state, _ = executor._load_job(job)
                if state["status"] not in {"done", "lost"}:
                    return result
                save = wave_salvage.salvage_job(executor.repo, executor.wave, state["job_id"])
        except wave_salvage.SalvageRefused as exc:
            save = {"state": "refused", "reason": exc.reason}
        fields = {key: save[key] for key in ("state", "ref", "tip", "reason") if save.get(key) is not None}
        if "state" not in fields or not all(isinstance(value, str) and value for value in fields.values()):
            raise ValueError("invalid salvage result")
        result["salvage"] = fields
    except Exception:
        result["salvage"] = {"state": "refused", "reason": "salvage_error"}
    return result


def _collect_job(executor: LaneExecutor, job: dict[str, Any]) -> dict[str, Any]:
    state, job_dir = executor._load_job(job)
    status = executor.status(executor._public_job(state))
    if status != "done":
        return {
            "ok": False,
            "branch": state["branch"],
            "tip": state.get("candidate_tip") or state["base_sha"],
            "detail": state.get("terminal_reason") or status,
            **_evidence_fields(state),
        }
    # status() may update process evidence; reload the durable terminal row.
    state, job_dir = executor._load_job(job)
    tip = state.get("candidate_tip")
    result = {
        "ok": False,
        "branch": state["branch"],
        "tip": tip if _full_oid(tip, executor.object_length) else state["base_sha"],
        **_evidence_fields(state),
    }
    checkout = job_dir / "checkout"
    if isinstance(tip, str) and _full_oid(tip, executor.object_length) and checkout.is_dir():
        branch_ref = f"refs/heads/{state['branch']}"
        try:
            checkout_branch = _git(checkout, "rev-parse", "--verify", f"{branch_ref}^{{commit}}")
        except ExecutorError:
            if state.get("pipeline_ok") is not True:
                return {**result, "detail": str(state.get("terminal_reason") or "candidate_ref_missing")}
            return {**result, "detail": "candidate_ref_mismatch"}
        if checkout_branch != tip:
            return {**result, "detail": "candidate_ref_mismatch"}
        fetch = _fetch_candidate(executor.repo, checkout, tip)
        if fetch != "ok":
            return {**result, "detail": fetch}
        try:
            fetched = _git(executor.repo, "rev-parse", "--verify", f"{tip}^{{commit}}")
        except ExecutorError:
            return {**result, "detail": "fetched_tip_mismatch"}
        if fetched != tip:
            return {**result, "detail": "fetched_tip_mismatch"}
        try:
            ancestry = subprocess.run(
                ["git", "-C", str(executor.repo), "merge-base", "--is-ancestor", state["base_sha"], tip],
                stdin=subprocess.DEVNULL,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                timeout=15,
                check=False,
                env={**_clean_env(), "GIT_OPTIONAL_LOCKS": "0"},
            )
        except (subprocess.TimeoutExpired, OSError):
            return {**result, "detail": "candidate_ancestry_check_failed"}
        if ancestry.returncode != 0:
            return {**result, "detail": "candidate_not_based_on_wave"}
        local_ref = _collection_ref(state)
        try:
            _git(executor.repo, "-c", "core.fsync=reference", "update-ref", local_ref, tip)
        except ExecutorError:
            return {**result, "detail": "local_ref_update_failed"}
        collected = {
            "tip": tip,
            "branch": state["branch"],
            "local_ref": local_ref,
            "pipeline_ok": state.get("pipeline_ok") is True,
            "tree": state.get("tree"),
            "plan_digest": state["plan_digest"],
            "collected_at": time.time(),
        }
        _update_state(job_dir / "state.json", collected=collected)
    elif checkout.is_symlink() or checkout.exists() or not _pinned_receipt(executor, state):
        if state.get("collected") is not None:
            return {**result, "detail": "candidate_missing"}
        return {**result, "detail": str(state.get("terminal_reason") or "candidate_missing")}
    return {**result, "ok": state.get("pipeline_ok") is True, "detail": _collection_detail(state)}


def _validate_gate_evidence(
    executor: LaneExecutor, repo: str | os.PathLike[str], lane_id: str, tip: str
) -> dict[str, Any]:
    try:
        safe_lane_id, _plan = executor._plan(lane_id)
        gate_repo = Path(repo).resolve(strict=True)
        if _gitdir(gate_repo) != executor.git_dir:
            return {"ok": False, "reason": "repository_mismatch"}
        if not _full_oid(tip, executor.object_length):
            return {"ok": False, "reason": "invalid_tip"}
        for state_path in sorted(executor.jobs_root.glob("*/state.json")):
            try:
                raw_state = _read_json(state_path)
                state, job_dir = executor._load_job(
                    {
                        "job_id": raw_state.get("job_id"),
                        "wave": raw_state.get("wave"),
                        "lane_id": raw_state.get("lane_id"),
                        "attempt": raw_state.get("attempt"),
                        "plan_digest": raw_state.get("plan_digest"),
                    }
                )
            except ExecutorError:
                continue
            if state.get("lane_id") != safe_lane_id or state.get("candidate_tip") != tip:
                continue
            if state.get("status") != "done" or state.get("pipeline_ok") is not True:
                continue
            if state.get("plan_digest") != executor.plans[safe_lane_id].digest or state.get("wave") != executor.wave:
                continue
            collected = state.get("collected")
            if (
                not isinstance(collected, dict)
                or collected.get("tip") != tip
                or collected.get("pipeline_ok") is not True
            ):
                continue
            if collected.get("plan_digest") != state["plan_digest"] or collected.get("tree") != state.get("tree"):
                continue
            expected_ref = _collection_ref(state)
            if collected.get("branch") != state["branch"] or collected.get("local_ref") != expected_ref:
                continue
            stages = state.get("stages")
            if not isinstance(stages, dict):
                continue
            implement = stages.get("implement")
            reviews = stages.get("reviews")
            fix = stages.get("fix")
            test = stages.get("test")
            if not executor._valid_verdict_receipt(implement, state, "implement", True):
                continue
            if not isinstance(reviews, list) or not reviews or len(reviews) > 2:
                continue
            if reviews[0].get("ok") is False:
                if (
                    len(reviews) != 2
                    or not executor._valid_verdict_receipt(reviews[0], state, "review", False)
                    or not executor._valid_verdict_receipt(fix, state, "fix", True)
                    or not executor._valid_verdict_receipt(reviews[1], state, "review", True)
                ):
                    continue
            elif (
                len(reviews) != 1
                or not executor._valid_verdict_receipt(reviews[0], state, "review", True)
                or fix is not None
            ):
                continue
            if not isinstance(test, dict) or test.get("tip") != tip or test.get("tree") != state.get("tree"):
                continue
            if test.get("exit_code") != 0 or test.get("plan_digest") != state["plan_digest"]:
                continue
            actual_tip = _git(gate_repo, "rev-parse", "--verify", f"{tip}^{{commit}}")
            actual_tree = _git(gate_repo, "rev-parse", "--verify", f"{tip}^{{tree}}")
            actual_ref = _git(gate_repo, "rev-parse", "--verify", f"{expected_ref}^{{commit}}")
            if actual_tip != tip or actual_ref != tip or actual_tree != state.get("tree"):
                continue
            ancestry = subprocess.run(
                ["git", "-C", str(gate_repo), "merge-base", "--is-ancestor", state["base_sha"], tip],
                stdin=subprocess.DEVNULL,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                timeout=15,
                check=False,
                env=_clean_env(),
            )
            if ancestry.returncode == 0:
                _check_diff(gate_repo, set(state["plan"]["paths"]), state["base_sha"], tip)
                if tip == state["base_sha"] and not _plan.allow_noop:
                    return {"ok": False, "detail": "no_change"}
                return {"ok": True, "reason": "exact_tip_receipt"}
        return {"ok": False, "reason": "missing_exact_tip_receipt"}
    except (ExecutorError, OSError, subprocess.SubprocessError):
        return {"ok": False, "reason": "invalid_gate_evidence"}


def _valid_verdict_receipt(receipt: object, state: Mapping[str, Any], stage: str, ok: bool) -> bool:
    if not isinstance(receipt, dict):
        return False
    return (
        receipt.get("schema_version") == _SCHEMA_VERSION
        and type(receipt.get("schema_version")) is int
        and receipt.get("job_id") == state.get("job_id")
        and receipt.get("plan_digest") == state.get("plan_digest")
        and receipt.get("stage") == stage
        and type(receipt.get("ok")) is bool
        and receipt.get("ok") is ok
        and receipt.get("exit_code") == 0
    )


def create(*, repo: Path, spec: dict[str, Any]) -> tuple[LaneExecutor, Any]:
    """Create an executor and its receipt gate for a raw supervisor spec."""
    executor = LaneExecutor(Path(repo), spec)
    return executor, executor.gate


def _valid_evidence_text(value: object, limit: int, *, allow_empty: bool = False) -> bool:
    if not isinstance(value, str) or len(value) > limit or (not value and not allow_empty):
        return False
    try:
        value.encode("utf-8")
    except UnicodeEncodeError:
        return False
    return True


def _valid_finding(value: object) -> bool:
    return (
        isinstance(value, dict)
        and value.keys() <= {"finding_id", "severity", "file_path", "description", "fix"}
        and value.get("severity") in ("high", "medium", "low")
        and _valid_evidence_text(value.get("finding_id"), 128)
        and _valid_evidence_text(value.get("file_path"), 256)
        and _valid_evidence_text(value.get("description"), 512)
        and ("fix" not in value or _valid_evidence_text(value["fix"], 512, allow_empty=True))
    )


def _valid_test_summary(value: object) -> bool:
    return (
        isinstance(value, dict)
        and value.keys() <= {"command", "passed", "exit_code", "summary"}
        and _valid_evidence_text(value.get("command"), 256)
        and type(value.get("passed")) is bool
        and type(value.get("exit_code")) is int
        and ("summary" not in value or _valid_evidence_text(value["summary"], 512, allow_empty=True))
    )


def _bounded_evidence(value: object) -> dict[str, Any]:
    """Copy versioned evidence, preserving record order and bounding serialized bytes."""
    if not isinstance(value, Mapping) or not value:
        return {}
    bounded: dict[str, Any] = {"schema_version": _SCHEMA_VERSION, "test_results": [], "review_findings": []}
    allowed = {*bounded, "truncated"}
    truncated = value.get("truncated") is True or any(key not in allowed for key in value)
    for key, valid in (("test_results", _valid_test_summary), ("review_findings", _valid_finding)):
        entries = value.get(key, [])
        if not isinstance(entries, list):
            truncated = True
            continue
        items = bounded[key]
        for entry in entries:
            if not valid(entry):
                truncated = True
                break
            items.append(dict(entry))
            # ASCII-escaped JSON also bounds the journal's compact UTF-8 JSON.
            try:
                fits = len(json.dumps(bounded, allow_nan=False)) <= _MAX_EVIDENCE_BYTES
            except (TypeError, ValueError):
                fits = False
            if not fits:
                items.pop()
                truncated = True
                break
    if truncated:
        bounded["truncated"] = True
        # Make space for the marker without displacing earlier test results.
        for key in ("review_findings", "test_results"):
            items = bounded[key]
            while items and len(json.dumps(bounded, allow_nan=False)) > _MAX_EVIDENCE_BYTES:
                items.pop()
    return bounded


def _evidence_fields(result: Mapping[str, Any]) -> dict[str, Any]:
    evidence = _bounded_evidence(result.get("evidence"))
    return {"evidence": evidence} if evidence else {}


def _trim_verdict_text(record: object, key: str, limit: int) -> None:
    if not isinstance(record, dict):
        return
    text = record.get(key)
    if isinstance(text, str) and len(text) > limit:
        # Reject invalid Unicode even in the part that would be discarded.
        try:
            text.encode("utf-8")
        except UnicodeEncodeError as exc:
            raise ExecutorError("invalid_verdict") from exc
        marker = "... [truncated]"
        record[key] = text[: limit - len(marker)] + marker


def _read_verdict(path: Path, state: Mapping[str, Any], stage: str) -> dict[str, Any]:
    try:
        receipt = _read_json(path, max_bytes=_MAX_RESULT_BYTES)
    except (ExecutorError, RecursionError) as exc:
        raise ExecutorError("invalid_verdict") from exc
    if (
        not _REQUIRED_VERDICT_FIELDS <= receipt.keys() <= _VERDICT_FIELDS
        or type(receipt.get("schema_version")) is not int
        or receipt.get("schema_version") != _SCHEMA_VERSION
        or receipt.get("job_id") != state["job_id"]
        or receipt.get("plan_digest") != state["plan_digest"]
        or receipt.get("stage") != stage
        or type(receipt.get("ok")) is not bool
    ):
        raise ExecutorError("invalid_verdict")
    if "findings" in receipt:
        findings = receipt["findings"]
        if not isinstance(findings, list) or len(findings) > _MAX_VERDICT_FINDINGS:
            raise ExecutorError("invalid_verdict")
        for finding in findings:
            _trim_verdict_text(finding, "description", 512)
            _trim_verdict_text(finding, "fix", 512)
            if not _valid_finding(finding):
                raise ExecutorError("invalid_verdict")
        if stage == "review" and any(finding["severity"] == "high" for finding in findings):
            receipt["ok"] = False
    if "test_summary" in receipt:
        summary = receipt["test_summary"]
        _trim_verdict_text(summary, "command", 256)
        _trim_verdict_text(summary, "summary", 512)
        if not _valid_test_summary(summary):
            raise ExecutorError("invalid_verdict")
    return receipt


def _tree(repo: Path, *, deadline: float | None = None) -> str:
    return _git(repo, "rev-parse", "--verify", "HEAD^{tree}", deadline=deadline)


def _status(repo: Path, *, deadline: float | None = None, strict: bool = False) -> tuple[str, ...]:
    raw = _git(
        repo,
        "status",
        "--porcelain=v1",
        "--untracked-files=all",
        "--ignore-submodules=none",
        deadline=deadline,
        strict=strict,
    )
    return tuple(line for line in raw.splitlines() if line)


def _check_diff(repo: Path, allowed: set[str], *revisions: str, deadline: float | None = None) -> None:
    # Disable rename detection to check both the removed and added paths.
    raw = _git(repo, "diff", "--no-renames", "--raw", "-z", *revisions, "--", deadline=deadline)
    if not diff_in_scope(raw, allowed):
        raise ExecutorError("out_of_scope")


def _commit_tracked_changes(repo: Path, state: dict[str, Any], *, deadline: float) -> str:
    allowed = set(state["plan"]["paths"])
    base = state["base_sha"]
    # Check each layer separately so a worktree revert cannot mask a staged
    # edit, or an index revert hide an already committed change.
    _check_diff(repo, allowed, base, "HEAD", deadline=deadline)
    _check_diff(repo, allowed, "--cached", deadline=deadline)
    _check_diff(repo, allowed, deadline=deadline)
    raw = _git(repo, "ls-files", "--others", "--exclude-standard", "-z", deadline=deadline)
    untracked = [path for path in raw.split("\0") if path]
    for path in untracked:
        candidate = repo / path
        if not any(owns_path(pattern, path) for pattern in allowed):
            raise ExecutorError("out_of_scope")
        if (
            any((repo / parent).is_symlink() for parent in Path(path).parents)
            or candidate.is_symlink()
            or not candidate.is_file()
        ):
            raise ExecutorError("untracked_files")
    if _status(repo, deadline=deadline):
        if untracked:
            _git(repo, "--literal-pathspecs", "add", "--", *untracked, deadline=deadline)
        _git(repo, "add", "-u", deadline=deadline)
        _check_diff(repo, allowed, "--cached", deadline=deadline)
        try:
            staged = subprocess.run(
                ["git", "-C", str(repo), "diff", "--cached", "--quiet"],
                stdin=subprocess.DEVNULL,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                timeout=_remaining(deadline),
                check=False,
                env=_clean_env(),
            )
        except subprocess.TimeoutExpired as exc:
            raise ExecutorError("budget_exhausted", status_code=429) from exc
        if staged.returncode == 1:
            author_name, author_email = resolve_commit_author_identity(
                "Workbay Wave Executor", "wave-executor@localhost"
            )
            env = {
                **_clean_env(),
                "GIT_AUTHOR_NAME": author_name,
                "GIT_AUTHOR_EMAIL": author_email,
                "GIT_COMMITTER_NAME": author_name,
                "GIT_COMMITTER_EMAIL": author_email,
                "GIT_OPTIONAL_LOCKS": "0",
            }
            try:
                result = subprocess.run(
                    ["git", "-C", str(repo), "commit", "-m", f"wave {state['wave']} lane {state['lane_id']}"],
                    stdin=subprocess.DEVNULL,
                    stdout=subprocess.PIPE,
                    stderr=subprocess.PIPE,
                    timeout=_remaining(deadline),
                    check=False,
                    env=env,
                )
            except subprocess.TimeoutExpired as exc:
                raise ExecutorError("budget_exhausted", status_code=429) from exc
            if result.returncode != 0:
                raise ExecutorError("commit_failed")
        elif staged.returncode != 0:
            raise ExecutorError("commit_failed")
    if _status(repo, deadline=deadline):
        raise ExecutorError("dirty_worktree")
    tip = _head(repo, deadline=deadline)
    _check_diff(repo, allowed, base, tip, deadline=deadline)
    state["candidate_tip"] = tip
    state["tree"] = _tree(repo, deadline=deadline)
    return tip


def _run_command(
    argv: tuple[str, ...],
    *,
    cwd: Path,
    env: Mapping[str, str],
    log_fd: int,
    deadline: float,
) -> tuple[int, bool]:
    remaining = deadline - time.monotonic()
    if remaining <= 0:
        return 124, True
    try:
        process = subprocess.Popen(
            list(argv),
            cwd=cwd,
            env=dict(env),
            stdin=subprocess.DEVNULL,
            stdout=log_fd,
            stderr=log_fd,
            close_fds=True,
            start_new_session=True,
        )
    except OSError:
        return 127, False
    try:
        return process.wait(timeout=remaining), False
    except subprocess.TimeoutExpired:
        _terminate_command_group(process)
        return 124, True


def _terminate_command_group(process: subprocess.Popen[bytes]) -> None:
    start = _proc_start_identity(process.pid)
    if start is not None and _proc_start_identity(process.pid) == start:
        try:
            os.killpg(process.pid, signal.SIGTERM)
        except ProcessLookupError:
            pass
        # Keep the exited group leader unreaped during the grace period so
        # its PID cannot be recycled before the second identity check.
        time.sleep(0.25)
        if _proc_start_identity(process.pid) == start:
            try:
                os.killpg(process.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
        try:
            process.wait(timeout=1.0)
        except subprocess.TimeoutExpired:
            pass


def _run_command_tail(
    argv: tuple[str, ...],
    *,
    cwd: Path,
    env: Mapping[str, str],
    deadline: float,
    max_capture_bytes: int = 4096,
) -> tuple[int, bool, bytes]:
    remaining = deadline - time.monotonic()
    if remaining <= 0:
        return 124, True, b""
    try:
        process = subprocess.Popen(
            list(argv),
            cwd=cwd,
            env=dict(env),
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            close_fds=True,
            start_new_session=True,
        )
    except OSError:
        return 127, False, b""

    buf = bytearray()
    assert process.stdout is not None
    with process.stdout, selectors.DefaultSelector() as selector:
        fd = process.stdout.fileno()
        os.set_blocking(fd, False)
        selector.register(fd, selectors.EVENT_READ)
        while (remaining := deadline - time.monotonic()) > 0:
            if not selector.select(timeout=min(0.05, remaining)):
                # A descendant may still hold the pipe after the leader exits.
                if process.poll() is not None:
                    return process.returncode, False, bytes(buf)
                continue
            try:
                chunk = os.read(fd, 4096)
            except BlockingIOError:
                continue
            if not chunk:
                break
            if max_capture_bytes > 0:
                buf.extend(chunk)
                if len(buf) > max_capture_bytes:
                    del buf[:-max_capture_bytes]
        try:
            return process.wait(timeout=max(0.0, deadline - time.monotonic())), False, bytes(buf)
        except subprocess.TimeoutExpired:
            _terminate_command_group(process)
            return 124, True, bytes(buf)


def _sanitize_output_tail(raw: bytes, *, checkout: Path, state_dir: Path, max_bytes: int = 512) -> str:
    if max_bytes <= 0:
        return ""
    tail = raw.decode("utf-8", errors="replace")
    tail = re.sub(
        r"-----BEGIN [A-Z0-9 ]*PRIVATE KEY-----.*?(?:-----END [A-Z0-9 ]*PRIVATE KEY-----|\Z)",
        "[REDACTED]",
        tail,
        flags=re.DOTALL,
    )
    tail = re.sub(r"(?i)\b(?:Bearer|Basic)\s+[^\s'\",;]+", "[REDACTED]", tail)
    tail = re.sub(r"([A-Za-z][A-Za-z0-9+.-]*://)[^\s/?#'\"\\]+@", r"\1[REDACTED]@", tail)
    tail = re.sub(
        r"(?i)['\"]?((?:\w+[_-])?(?:api[_-]?key|access[_-]?key|secret(?:[_-]?key)?|token|password|passwd|authorization|cookie))"
        r"['\"]?\s*[:=]\s*(?:"
        r'"(?:\\[^\r\n]|[^"\\\r\n]|\\(?=[\r\n]|\Z))*(?:"|\Z|(?=[\r\n]))'
        r"|'(?:\\[^\r\n]|[^'\\\r\n]|\\(?=[\r\n]|\Z))*(?:'|\Z|(?=[\r\n]))"
        r"|[^\s'\",;]+)",
        r"\1=[REDACTED]",
        tail,
    )
    tail = re.sub(
        r"sk-[A-Za-z0-9_-]{8,}|gh[pousr]_[A-Za-z0-9_]{8,}|xox[baprs]-[A-Za-z0-9-]{8,}|AKIA[0-9A-Z]{16}",
        "[REDACTED]",
        tail,
    )
    for path, label in ((checkout, "<checkout>"), (state_dir, "<state>")):
        tail = tail.replace(str(path), label).replace(str(path.resolve()), label)
    home = os.path.expanduser("~")
    if home and home != "/":
        tail = tail.replace(home, "<home>")
    tail = re.sub(r"/(?:Users|home)/[^/\s]+", "<home>", tail)
    tail = "".join(c if c.isprintable() or c in "\n\t" else " " for c in tail).strip()
    return tail.encode("utf-8")[-max_bytes:].decode("utf-8", errors="ignore").strip()


def _update_state(path: Path, **changes: Any) -> str:
    # All coordinator updates are patches against the latest worker receipt.
    with _FileLock(path.with_suffix(".lock")):
        current = _read_json(path)
        if current.get("status") == "done":
            changes = {key: value for key, value in changes.items() if key == "collected"}
        current.update(changes)
        _atomic_json(path, current)
        return str(current["status"])


def _write_worker_state(path: Path, state: dict[str, Any]) -> None:
    with _FileLock(path.with_suffix(".lock")):
        current = _read_json(path)
        collected = current.get("collected")
        current.update(state)
        if collected is not None:
            current["collected"] = collected
        _atomic_json(path, current)


def _set_state(state_path: Path, state: dict[str, Any], **changes: Any) -> None:
    state.update(changes)
    _write_worker_state(state_path, state)


def _stage_env(state: Mapping[str, Any], result_path: Path, stage: str, plan: Mapping[str, Any]) -> dict[str, str]:
    env = _clean_env()
    env.pop("WORKBAY_WAVE_REVIEW_FINDINGS", None)
    env.update(
        {
            "WORKBAY_WAVE_RESULT_PATH": str(result_path),
            "WORKBAY_WAVE_JOB_ID": str(state["job_id"]),
            "WORKBAY_WAVE_PLAN_DIGEST": str(state["plan_digest"]),
            "WORKBAY_WAVE_STAGE": stage,
            "WORKBAY_WAVE_BACKEND": str(plan["backend"]),
            "WORKBAY_WAVE_MODEL": str(plan["model"]),
            "WORKBAY_WAVE_EFFORT": str(plan["effort"]),
            "WORKBAY_WAVE_SPEED": str(plan["speed"]),
        }
    )
    return env


def _run_worker(repo_arg: str, wave: str, job_id: str, plan_digest: str) -> int:
    repo = Path(repo_arg).resolve(strict=True)
    git_dir = _gitdir(repo)
    wave = _safe_identifier(wave, "wave")
    if not re.fullmatch(r"[0-9a-f]{40}", job_id) or not re.fullmatch(r"[0-9a-f]{64}", plan_digest):
        return 2
    job_dir = git_dir / "workbay-waveexecutor" / "waves" / wave / "jobs" / job_id
    state_path = job_dir / "state.json"
    lock = _FileLock(job_dir / "worker.lock")
    checkout_ready = False
    try:
        state = _read_json(state_path)
        if state.get("job_id") != job_id or state.get("wave") != wave or state.get("plan_digest") != plan_digest:
            return 2
        if state.get("status") == "done":
            return 0
        pid = os.getpid()
        start = _proc_start_identity(pid)
        state.update(status="running", worker_pid=pid, worker_start=start, worker_boot_id=_boot_id())
        _write_worker_state(state_path, state)
        plan = state.get("plan")
        if not isinstance(plan, dict) or state.get("boot_id") != _boot_id():
            raise ExecutorError("invalid_job_state")
        if _sha256(_canonical(plan)) != plan_digest:
            raise ExecutorError("invalid_job_state")
        deadline = float(state["deadline_monotonic"])
        if deadline <= time.monotonic():
            raise ExecutorError("budget_exhausted", status_code=429)
        checkout = job_dir / "checkout"
        try:
            clone = subprocess.run(
                ["git", "clone", "--shared", "--no-checkout", "--no-tags", str(repo), str(checkout)],
                stdin=subprocess.DEVNULL,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                timeout=min(120.0, _remaining(deadline)),
                check=False,
                env=_clean_env(),
            )
        except subprocess.TimeoutExpired as exc:
            raise ExecutorError("budget_exhausted", status_code=429) from exc
        if clone.returncode != 0:
            raise ExecutorError("clone_failed")
        _git(checkout, "remote", "remove", "origin", deadline=deadline)
        if _git(checkout, "remote", deadline=deadline):
            raise ExecutorError("clone_remotes_present")
        _git(checkout, "checkout", "--detach", state["base_sha"], timeout=120.0, deadline=deadline)
        # Removing origin leaves the local branch created from the source HEAD.
        for ref in _git(checkout, "for-each-ref", "--format=%(refname)", deadline=deadline).splitlines():
            _git(checkout, "update-ref", "-d", ref, deadline=deadline)
        _git(checkout, "switch", "-c", state["branch"], timeout=120.0, deadline=deadline)
        checkout_ready = True
        author_name, author_email = resolve_commit_author_identity("Workbay Wave Executor", "wave-executor@localhost")
        _git(checkout, "config", "user.name", author_name, deadline=deadline)
        _git(checkout, "config", "user.email", author_email, deadline=deadline)
        _git(checkout, "config", "core.hooksPath", os.devnull, deadline=deadline)
        # Implement/review/fix send stdout and stderr to /dev/null (zero bytes retained).
        # Tests stream into a bounded in-memory buffer without disk or tmpfs logs.
        # Only failures retain a redacted output_tail of at most 512 bytes.
        log_fd = os.open(os.devnull, os.O_WRONLY)
        stage_number = 0
        test_results: list[dict[str, Any]] = []
        review_findings: list[dict[str, Any]] = []
        try:

            def store_evidence() -> None:
                if test_results or review_findings:
                    state["evidence"] = _bounded_evidence(
                        {
                            "schema_version": _SCHEMA_VERSION,
                            "test_results": test_results,
                            "review_findings": review_findings,
                        }
                    )

            def run_verdict(stage: str) -> tuple[dict[str, Any], int, bool]:
                nonlocal stage_number
                stage_number += 1
                result_path = job_dir / f"result-{stage}.json"
                error_path = result_path.with_name(result_path.name + ".error.json")
                result_path.unlink(missing_ok=True)
                error_path.unlink(missing_ok=True)
                _remaining(deadline)
                started = time.time()
                stage_receipt = {"stage": stage, "started_at": started, "attempt": stage_number}
                state["current_stage"] = stage
                state.setdefault("stage_attempts", []).append(stage_receipt)
                _write_worker_state(state_path, state)
                stage_env = _stage_env(state, result_path, stage, plan)
                if stage == "fix":
                    stage_env["WORKBAY_WAVE_REVIEW_FINDINGS"] = _canonical(review_findings)
                rc, timed_out = _run_command(
                    tuple(plan["commands"][stage]),
                    cwd=checkout,
                    env=stage_env,
                    log_fd=log_fd,
                    deadline=deadline,
                )
                finished = time.time()
                verdict: dict[str, Any] | None = None
                if not timed_out:
                    try:
                        verdict = _read_verdict(result_path, state, stage)
                    except ExecutorError:
                        pass
                receipt = {
                    "schema_version": _SCHEMA_VERSION,
                    "job_id": job_id,
                    "plan_digest": plan_digest,
                    "stage": stage,
                    "ok": verdict["ok"] if verdict else False,
                    "exit_code": rc,
                    "timed_out": timed_out,
                    "started_at": started,
                    "finished_at": finished,
                }
                if stage == "review":
                    state.setdefault("stages", {}).setdefault("reviews", []).append(receipt)
                else:
                    state.setdefault("stages", {})[stage] = receipt
                if timed_out:
                    receipt["failure_reason"] = "budget_exhausted"
                elif rc != 0:
                    receipt["failure_reason"] = "command_failed"
                    category = _failure_category(error_path, rc)
                    if category:
                        receipt["category"] = category
                elif verdict is None:
                    receipt["failure_reason"] = "invalid_verdict"
                elif verdict["ok"] is False:
                    receipt["failure_reason"] = "negative_verdict"
                if rc == 0 and verdict is not None:
                    if stage == "review":
                        review_findings.extend(verdict.get("findings", []))
                    if "test_summary" in verdict:
                        test_results.append(verdict["test_summary"])
                    store_evidence()
                _write_worker_state(state_path, state)
                if timed_out:
                    raise ExecutorError("budget_exhausted", status_code=429)
                if rc != 0:
                    raise ExecutorError("command_failed")
                if verdict is None:
                    raise ExecutorError("invalid_verdict")
                return verdict, rc, False

            try:
                implement_verdict, _rc, _ = run_verdict("implement")
            except ExecutorError as exc:
                # Preserve committed tracked work even when the command or its
                # verdict fails; it remains a failed result and cannot gate.
                if exc.reason == "budget_exhausted":
                    raise
                try:
                    _commit_tracked_changes(checkout, state, deadline=deadline)
                except ExecutorError as content_exc:
                    if content_exc.reason in {"out_of_scope", "untracked_files", "budget_exhausted"}:
                        raise
                raise ExecutorError("implement_failed") from exc
            tip = _commit_tracked_changes(checkout, state, deadline=deadline)
            if implement_verdict["ok"] is not True:
                raise ExecutorError("implement_failed")
            initial_tree = _tree(checkout, deadline=deadline)
            initial_head = _head(checkout, deadline=deadline)
            if _status(checkout, deadline=deadline):
                raise ExecutorError("dirty_worktree")
            review_verdict, _rc, _ = run_verdict("review")
            if (
                _head(checkout, deadline=deadline) != initial_head
                or _tree(checkout, deadline=deadline) != initial_tree
                or _status(checkout, deadline=deadline)
            ):
                raise ExecutorError("review_mutated_tree")
            if review_verdict["ok"] is False:
                fix_verdict, _rc, _ = run_verdict("fix")
                _commit_tracked_changes(checkout, state, deadline=deadline)
                if fix_verdict["ok"] is not True:
                    raise ExecutorError("fix_failed")
                tip = _head(checkout, deadline=deadline)
                fixed_tree = _tree(checkout, deadline=deadline)
                if _status(checkout, deadline=deadline):
                    raise ExecutorError("dirty_worktree")
                review_verdict, _rc, _ = run_verdict("review")
                if (
                    _head(checkout, deadline=deadline) != tip
                    or _tree(checkout, deadline=deadline) != fixed_tree
                    or _status(checkout, deadline=deadline)
                ):
                    raise ExecutorError("review_mutated_tree")
            if review_verdict["ok"] is not True:
                raise ExecutorError("review_failed")
            tip = _head(checkout, deadline=deadline)
            tree = _tree(checkout, deadline=deadline)
            if _status(checkout, deadline=deadline):
                raise ExecutorError("dirty_worktree")
            result_path = job_dir / "result-test.json"
            try:
                result_path.unlink()
            except FileNotFoundError:
                pass
            test_started = time.time()
            state["current_stage"] = "test"
            state["stage_attempts"].append({"stage": "test", "started_at": test_started, "attempt": stage_number + 1})
            _write_worker_state(state_path, state)
            test_cmd = tuple(plan["commands"]["test"])
            test_rc, test_timeout, raw_tail = _run_command_tail(
                test_cmd,
                cwd=checkout,
                env=_stage_env(state, result_path, "test", plan),
                deadline=deadline,
            )
            output_tail = ""
            if test_rc != 0:
                output_tail = _sanitize_output_tail(raw_tail, checkout=checkout, state_dir=job_dir)
            test_finished = time.time()
            # Retain the executor-observed result ahead of reported summaries.
            test_results.insert(
                0,
                {
                    "command": " ".join(test_cmd)[:256],
                    "passed": test_rc == 0,
                    "exit_code": int(test_rc),
                    "summary": "pass" if test_rc == 0 else f"exit_{test_rc}",
                },
            )
            store_evidence()
            state["stages"]["test"] = {
                "tip": tip,
                "tree": tree,
                "plan_digest": plan_digest,
                "exit_code": test_rc,
                "timed_out": test_timeout,
                "started_at": test_started,
                "finished_at": test_finished,
            }
            if output_tail:
                state["stages"]["test"]["output_tail"] = output_tail
            state["candidate_tip"] = tip
            state["tree"] = tree
            _write_worker_state(state_path, state)
            unchanged = (
                _head(checkout, deadline=deadline) == tip
                and _tree(checkout, deadline=deadline) == tree
                and not _status(checkout, deadline=deadline)
            )
            if not unchanged:
                raise ExecutorError("test_mutated_tree")
            if test_timeout:
                raise ExecutorError("budget_exhausted", status_code=429)
            if test_rc != 0:
                raise ExecutorError("test_failed")
            state["pipeline_ok"] = True
            _set_state(
                state_path, state, status="done", terminal_reason=None, current_stage=None, finished_at=time.time()
            )
            return 0
        finally:
            os.close(log_fd)
    except ExecutorError as exc:
        try:
            state = _read_json(state_path)
            checkout = job_dir / "checkout"
            if checkout_ready and checkout.is_dir():
                try:
                    state["candidate_tip"] = _head(checkout)
                    state["tree"] = _tree(checkout)
                except ExecutorError:
                    pass
            reason = exc.reason if exc.reason in _REASONS else "worker_exception"
            _set_state(
                state_path,
                state,
                status="done",
                pipeline_ok=False,
                terminal_reason=reason,
                current_stage=None,
                finished_at=time.time(),
            )
        except (ExecutorError, OSError):
            pass
        return 1
    except Exception:
        try:
            state = _read_json(state_path)
            _set_state(
                state_path,
                state,
                status="done",
                pipeline_ok=False,
                terminal_reason="worker_exception",
                current_stage=None,
                finished_at=time.time(),
            )
        except (ExecutorError, OSError):
            pass
        return 1
    finally:
        lock.close()


def _worker_main(argv: list[str]) -> int:
    parser = __import__("argparse").ArgumentParser(add_help=False)
    parser.add_argument("--wave-worker", action="store_true")
    parser.add_argument("--repo", required=True)
    parser.add_argument("--wave", required=True)
    parser.add_argument("--job-id", required=True)
    parser.add_argument("--plan-digest", required=True)
    args = parser.parse_args(argv)
    return _run_worker(args.repo, args.wave, args.job_id, args.plan_digest)


if __name__ == "__main__" and "--wave-worker" in sys.argv:
    raise SystemExit(_worker_main(sys.argv[1:]))
