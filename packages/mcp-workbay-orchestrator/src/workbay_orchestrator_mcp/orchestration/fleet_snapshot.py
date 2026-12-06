"""Bounded, derived host and VM fleet observations. See fleet-vm-inventory-v1.md.

No dispatch/reclaim APIs belong here. The cache functions are the only writers.
"""

from __future__ import annotations

import errno
import fcntl
import json
import math
import os
import signal
import socket
import stat
import subprocess
import tempfile
import threading
import time
from collections import Counter, defaultdict
from collections.abc import Mapping
from contextlib import contextmanager, suppress
from dataclasses import asdict, dataclass, field, replace
from datetime import datetime, timezone
from graphlib import CycleError, TopologicalSorter
from pathlib import Path

from workbay_handoff_mcp.config import RuntimeConfig
from workbay_handoff_mcp.shared_schema import bounded_handoff_read
from workbay_protocol import reasoning_effort as model_routing

from . import host_resources as host
from .fleet_lineage import _id as _node_id
from .fleet_lineage import build_lineage_tree as build_lineage_tree

MAX_RECORD_BYTES = 128 * 1024**2
MAX_TOTAL_BYTES = 512 * 1024**2
MAX_FILES = 200_000
REFRESH_SECONDS = 30.0
CACHE_FRESH_SECONDS = 60.0
VM_FRESH_SECONDS = 120.0
_TERMINAL_LANES = frozenset({"merged", "closed", "closed_stale"})
_OBSERVED_PASS_OWNERSHIP = {"running": "nonterminal", "pending": "nonterminal", "dispatching": "nonterminal"}
_LANE_NODE_FIELDS = dict(
    node_kind="lane", parent_id=None, level=None, in_critical_path=False, remote_exec_mode="unknown", orca_session_id=None,
)
_OBSERVER_SLOT = threading.Lock()
_VM_OBSERVER_SLOT = threading.Lock()
_NATIVE_VM_RUNNER = subprocess.run
# Process groups _run_vm_command started and has not yet retired; see
# retire_native_groups. Once retired, this process starts no further group.
_NATIVE_GROUPS_LOCK = threading.Lock()
_NATIVE_GROUPS: set[int] = set()
_native_retired = False
NATIVE_RETIRE_FAILED_EXIT = 70


def _iso(epoch: float | None = None) -> str:
    return datetime.fromtimestamp(time.time() if epoch is None else epoch, timezone.utc).isoformat()


def _timestamp(value) -> float | None:
    if isinstance(value, (float, int)) and not isinstance(value, bool):
        return float(value) if math.isfinite(value) else None
    if isinstance(value, str):
        try:
            parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
            return parsed.replace(tzinfo=parsed.tzinfo or timezone.utc).timestamp()
        except (ValueError, OverflowError):
            return None
    return None


def _state(observed_at, *, now=None, age=CACHE_FRESH_SECONDS):
    stamp = _timestamp(observed_at)
    if stamp is None:
        return "unknown"
    return "fresh" if 0 <= (time.time() if now is None else now) - stamp <= age else "stale"


def _unknown(reason="not_observed"):
    return {"state": "unknown", "observed_at": None, "reason": reason}


def _dispatch_defaults(root, budget):
    """Top-level backend-ID map of repository defaults, separate from pass history.

    Known entries carry the resolver's mode, backend_id, source, repo_root and
    config_identity, plus state="known" and a UTC observed_at read time. Failed
    policy reads retain backend/repository/read identity with state="unknown",
    null mode/source/config_identity and error={type, code, message}.
    """
    from .backend_registry import get_backend_choices
    from .remote_exec_mode import RemoteExecModeError, resolve_remote_exec_mode

    defaults = {}
    for backend in get_backend_choices():
        budget.check()
        observed_at = _iso()
        try:
            selection = resolve_remote_exec_mode(backend, repo_root=root, effective_env={})
        except RemoteExecModeError as exc:
            defaults[backend] = dict(
                state="unknown", mode=None, backend_id=backend, source=None,
                repo_root=str(Path(root).resolve()), config_identity=None,
                observed_at=observed_at,
                error=dict(type=type(exc).__name__, code=exc.code, message=str(exc)),
            )
            budget.issues.add(f"dispatch_defaults:{backend}:{exc.code}")
        else:
            defaults[backend] = dict(selection.to_mapping(), state="known", observed_at=observed_at)
    return defaults


@dataclass
class _Budget:
    deadline: float
    bytes_read: int = 0
    issues: set[str] = field(default_factory=set)

    def check(self):
        if time.monotonic() >= self.deadline:
            self.issues.add("deadline")
            raise TimeoutError("deadline")

    def read(self, path: Path):
        self.check()
        info = path.lstat()
        if not stat.S_ISREG(info.st_mode):
            raise ValueError("not_regular_file")
        if info.st_size > MAX_RECORD_BYTES:
            self.issues.add("oversize")
            raise ValueError("oversize")
        if info.st_size > MAX_TOTAL_BYTES - self.bytes_read:
            self.issues.add("total_bytes")
            raise ValueError("total_bytes")
        fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
        try:
            # Recheck after open: a producer may have replaced/grown the file.
            opened = os.fstat(fd)
            if not stat.S_ISREG(opened.st_mode):
                raise ValueError("not_regular_file")
            if opened.st_size > MAX_RECORD_BYTES:
                self.issues.add("oversize")
                raise ValueError("oversize")
            chunks = []
            length = 0
            while True:
                self.check()
                remaining = min(MAX_RECORD_BYTES - length, MAX_TOTAL_BYTES - self.bytes_read)
                if remaining <= 0:
                    # EOF is established by size for regular files at the cap;
                    # growth during observation must never turn into an overread.
                    if os.fstat(fd).st_size > length:
                        reason = "oversize" if length >= MAX_RECORD_BYTES else "total_bytes"
                        self.issues.add(reason)
                        raise ValueError(reason)
                    break
                chunk = os.read(fd, min(1024**2, remaining))
                self.bytes_read += len(chunk)
                length += len(chunk)
                if not chunk:
                    break
                chunks.append(chunk)
            self.check()
            payload = json.loads(b"".join(chunks))
            self.check()
            if not isinstance(payload, dict):
                raise ValueError("not_an_object")
            return payload, info
        finally:
            os.close(fd)


def _read(path, budget):
    try:
        payload, info = budget.read(path)
        return payload, {"state": _state(info.st_mtime), "observed_at": _iso(info.st_mtime), "path": str(path)}
    except (OSError, ValueError, UnicodeError, TimeoutError) as exc:
        reason = str(exc) if isinstance(exc, (ValueError, TimeoutError)) else type(exc).__name__
        if not isinstance(exc, FileNotFoundError):
            budget.issues.add(reason)
        return None, dict(_unknown(reason), path=str(path))


def _locks_root_readonly(root: Path, deadline: float) -> Path:
    # host.locks_root creates its namespace, so observers resolve the same
    # git-common-root without invoking it. Never allow ambient GIT_* redirection.
    env = {k: v for k, v in os.environ.items() if k not in {"GIT_DIR", "GIT_COMMON_DIR", "GIT_WORK_TREE"}}
    remaining = deadline - time.monotonic()
    if remaining <= 0:
        raise TimeoutError("deadline")
    result = subprocess.run(
        ["git", "rev-parse", "--path-format=absolute", "--git-common-dir"],
        cwd=root,
        env=env,
        capture_output=True,
        text=True,
        check=True,
        timeout=min(5.0, remaining),
    )
    common = Path(result.stdout.strip())
    if not common.is_absolute():
        raise ValueError("git_common_dir_not_absolute")
    return common.parent / ".workbay" / "locks"


def _held_slots(root: Path, width: int, budget: _Budget) -> int:
    # Same non-blocking flock observation as count_held_heavy_slots, but opening
    # read-only and propagating unreadable/error instead of treating it as free.
    held = 0
    for number in range(max(0, width)):
        budget.check()
        path = root / "admission" / f"slot-{number}"
        try:
            fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
        except FileNotFoundError:
            continue
        try:
            if not stat.S_ISREG(os.fstat(fd).st_mode):
                raise ValueError("slot_not_regular_file")
            try:
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except OSError as exc:
                if exc.errno not in (errno.EAGAIN, errno.EWOULDBLOCK):
                    raise
                held += 1
            else:
                fcntl.flock(fd, fcntl.LOCK_UN)
        finally:
            os.close(fd)
    return held


def _swap_disk_path(resources):
    """Resolve the same measured swap directory as host_resources, read-only."""
    try:
        if resources.platform == "linux":
            path, _ = host._parse_proc_swaps(Path("/proc/swaps").read_text())
            return Path(path).parent if path else None
        if resources.platform == "darwin":
            try:
                prefix = host._sysctl("vm.swapfileprefix")
            except (OSError, subprocess.SubprocessError):
                prefix = "/private/var/vm/swapfile"
            return Path(prefix).parent
    except (OSError, ValueError):
        pass
    return None


def _host_disk(root, resources, policy, budget):
    identity = dict(kind="host", hostname=socket.gethostname())
    loaded = dict(
        values=asdict(policy),
        source="host_resources.load_host_memory_policy",
        source_path=str(host.HARNESS_CONTRACT_RELPATH),
        observed_at=_iso(),
        environment={
            key: os.environ.get(key) for key in ("WORKBAY_HOSTGOV_DISABLE", "WORKBAY_LOCAL_STAGING_DISK_FLOOR_GIB")
        },
    )
    swap = _swap_disk_path(resources)
    state = RuntimeConfig.for_repo(root).state_dir
    rows = []
    for kind, path, free, source, key, classes in (
        (
            "repository",
            root,
            resources.repo_volume_free_gib * 1024**3 if _number(resources.repo_volume_free_gib) else None,
            "host_resources.repo_volume_free_gib",
            "local_staging_disk_floor_gib",
            [host.COST_HEAVY, host.COST_SUITE, host.COST_REMOTE_API],
        ),
        (
            "swap",
            swap,
            resources.swap_volume_free_bytes if resources.swap_volume_free_bytes > 0 else None,
            "host_resources.swap_volume_free_bytes",
            "swap_volume_disk_floor_gib",
            [],
        ),
        ("state", state, None, "os.statvfs", None, []),
    ):
        budget.check()
        volume, total = None, None
        # No swap reading is reusable without a measured path/volume. The
        # producer's legacy zero sentinel does not distinguish a failed probe.
        if path is not None:
            try:
                resolved = path.resolve(strict=True)
                device = resolved.stat().st_dev
                mount = resolved
                while mount.parent != mount and mount.parent.stat().st_dev == device:
                    mount = mount.parent
                volume = dict(device=device, mount=str(mount))
            except OSError:
                pass
            try:
                stats = os.statvfs(path)
                total = stats.f_blocks * stats.f_frsize
                if free is None:
                    free = stats.f_bavail * stats.f_frsize
            except OSError:
                pass
        if kind == "swap" and volume is None:
            free = None
        threshold = getattr(policy, key) if key else None
        effect = "none"
        if _number(free) and threshold is not None and free < threshold * 1024**3:
            if kind == "swap":
                effect = "warning"
            elif policy.enforcement != "off":
                effect = "refusal" if policy.enforcement == "enforce" else "warning"
        rows.append(
            dict(
                kind=kind,
                identity=identity,
                observed_at=_iso(resources.probed_at) if kind != "state" and resources.probed_at else _iso(),
                source=source,
                path=str(path) if path is not None else None,
                volume=volume,
                free_bytes=free if _number(free) else None,
                total_bytes=total if _number(total) else None,
                free_quality="known" if _number(free) else "unknown",
                total_quality="known" if _number(total) else "unknown",
                policy=dict(
                    key=key,
                    threshold_gib=threshold,
                    enforcement=policy.enforcement,
                    cost_classes=classes,
                    effect=effect,
                    source=loaded["source"],
                    source_path=loaded["source_path"],
                ),
            )
        )
    return dict(state=_state(resources.probed_at), observed_at=_iso(), identity=identity, disk=rows, policy=loaded)


def _admission(root: Path, budget: _Budget) -> dict:
    answer = dict(_unknown(), decision="unknown", held_slots=None, width=None, stock="not_evaluated")
    try:
        budget.check()
        resources = replace(
            host.probe_host(workspace_root=root), repo_volume_free_gib=host._probe_repo_volume_free_gib(root)
        )
        answer["snapshot"] = asdict(resources)
        answer["observed_at"] = _iso(resources.probed_at) if resources.probed_at else None
        policy = host.load_host_memory_policy(root)
        answer["host"] = _host_disk(root, resources, policy, budget)
        answer["policy"] = answer["host"]["policy"]
        if resources.probe_error or resources.available_ram is None or resources.pressure == "unknown":
            raise ValueError(resources.probe_error or "host_resources_unknown")
        if resources.repo_volume_free_gib is None:
            raise ValueError("repo_volume_unknown")
        budget.check()
        width, _ = host.reported_width(resources, policy, host.COST_HEAVY)
        answer["width"] = width
        held = _held_slots(_locks_root_readonly(root, budget.deadline), width, budget) if width is not None else 0
        budget.check()
        verdict = host.evaluate_admission(resources, host.COST_HEAVY, policy, held, stock=None)
        answer.update(verdict.to_dict())
        answer.update(state=_state(resources.probed_at), observed_at=_iso(resources.probed_at), stock="not_evaluated")
        return answer
    except Exception as exc:  # Probe failure is evidence uncertainty, never zero occupancy.
        answer.update(state="unknown", decision="unknown", held_slots=None, reason=f"{type(exc).__name__}: {exc}")
        return answer


def _bounded(seed, collect, seconds):
    """One daemon observer limits caller latency even for a stalled filesystem/probe.

    No unbounded thread accumulation: a still-retiring worker holds the slot.
    Published sections are detached and never mutated after publication.
    """
    started = time.monotonic()
    budget = _Budget(started + seconds)
    guard = threading.Lock()
    done = threading.Event()
    result = dict(seed)
    if not _OBSERVER_SLOT.acquire(blocking=False):
        result.update(partial=True, limits_hit=["observer_busy"], state="unknown")
        if "passes" in result:
            result["passes_quantity"] = "lower_bound"
        return result

    def publish(**parts):
        with guard:
            result.update(parts)

    def run():
        try:
            collect(budget, publish)
        except Exception as exc:
            budget.issues.add(f"{type(exc).__name__}: {exc}")
        finally:
            publish(partial=bool(budget.issues), limits_hit=sorted(budget.issues), bytes_parsed=budget.bytes_read)
            _OBSERVER_SLOT.release()
            done.set()

    threading.Thread(target=run, name="workbay-fleet-observer", daemon=True).start()
    done.wait(max(0, budget.deadline - time.monotonic()))
    with guard:
        detached = dict(result)
    if not done.is_set() or time.monotonic() >= budget.deadline:
        detached.update(partial=True, limits_hit=sorted(set(detached.get("limits_hit", [])) | {"deadline"}))
    if detached.get("partial"):
        detached["state"] = "unknown"
        if "passes" in detached:
            detached["passes_quantity"] = "lower_bound"
    detached["elapsed_s"] = time.monotonic() - started
    return detached


def probe_admission(root) -> dict:
    """Observe heavy host admission; unknown stock is explicitly not evaluated."""
    seed = dict(_unknown(), decision="unknown", held_slots=None, width=None, stock="not_evaluated")
    return _bounded(seed, lambda b, p: p(**_admission(Path(root), b)), REFRESH_SECONDS)


def _entries(state: Path, budget: _Budget):
    entries = []
    inspected = 0
    try:
        with os.scandir(state) as scan:
            for entry in scan:
                budget.check()
                if inspected >= MAX_FILES:
                    budget.issues.add("files")
                    break
                inspected += 1
                try:
                    entries.append((Path(entry.path), entry.stat(follow_symlinks=False)))
                except OSError as exc:
                    budget.issues.add(type(exc).__name__)
    except OSError as exc:
        budget.issues.add(type(exc).__name__)
    return entries


def _family(name):
    for prefix in ("remote-exec-", "offload-pass-", "worker-", "review-"):
        if name.startswith(prefix):
            return prefix.rstrip("-")
    return name if name in {"fleet", "handoff.db", "handoff.db-wal", "handoff.db-shm"} else "other"


def _census(state: Path, entries, budget: _Budget, days: float, owners=None):
    families = {}
    scanned = 0
    partial = bool(budget.issues)
    for path, info in entries:
        try:
            budget.check()
            if scanned >= MAX_FILES:
                budget.issues.add("files")
                partial = True
                break
            family = families.setdefault(
                _family(path.name),
                dict(entries=0, bytes=0, aged_entries=0, no_nonterminal_owner=0, ownership_unknown=0, quantity="exact"),
            )
            family["entries"] += 1
            aged = time.time() - info.st_mtime > days * 86400
            family["aged_entries"] += int(aged)
            ownership = (owners or {}).get(str(path), "unknown")
            family["ownership_unknown"] += int(aged and ownership == "unknown")
            family["no_nonterminal_owner"] += int(aged and ownership == "terminal")
            stack = [(path, info)]
            while stack:
                budget.check()
                current, item = stack.pop()
                if scanned >= MAX_FILES:
                    budget.issues.add("files")
                    partial = True
                    break
                scanned += 1
                if stat.S_ISDIR(item.st_mode):
                    # Retain only bounded entries; never follow directory symlinks.
                    with os.scandir(current) as children:
                        for child in children:
                            budget.check()
                            if scanned + len(stack) >= MAX_FILES:
                                budget.issues.add("files")
                                partial = True
                                break
                            stack.append((Path(child.path), child.stat(follow_symlinks=False)))
                else:
                    family["bytes"] += item.st_size
            if partial:
                family["quantity"] = "lower_bound"
        except (OSError, TimeoutError) as exc:
            partial = True
            budget.issues.add(type(exc).__name__)
            if families:
                family["quantity"] = "lower_bound"
        if "deadline" in budget.issues or "files" in budget.issues:
            break
    partial = partial or bool(budget.issues)
    # Any incomplete listing can omit additional entries in any family.
    if partial:
        families = {key: dict(value, quantity="lower_bound") for key, value in families.items()}
    return dict(
        state="unknown" if partial else "fresh",
        observed_at=_iso(),
        partial=partial,
        quantity="lower_bound" if partial else "exact",
        families=families,
        files_scanned=scanned,
        census_days=days,
        limits_hit=sorted(budget.issues),
        reaper={
            "command": "python -m workbay_orchestrator_mcp.orchestration.remote_exec_staging_reaper "
            f"--staging-root {state} --git-repo {state.parent}",
            "mode": "dry_run_default_no_apply",
            "scope": "remote-exec",
            "receipt_path": None,
            "state": "not_run",
        },
    )


def census_spool(root, *, census_days=7, deadline_s=30) -> dict:
    """Host spool bytes/entries by family, with global census and deadline bounds."""
    _positive(census_days, "census_days")
    _positive(deadline_s, "deadline_s")
    seed = dict(_unknown(), partial=True, families={}, files_scanned=0, quantity="lower_bound")

    def collect(budget, publish):
        runtime = RuntimeConfig.for_repo(Path(root))
        publish(**_census(runtime.state_dir, _entries(runtime.state_dir, budget), budget, census_days))

    return _bounded(seed, collect, min(deadline_s, REFRESH_SECONDS))


def _phases(directories, budget):
    rows = []
    keys = set()
    for directory in directories:
        data, source = _read(Path(directory) / "phases.json", budget)
        values = {}
        if data and isinstance(data.get("phases"), dict):
            for name, phase in data["phases"].items():
                duration = phase.get("duration_s") if isinstance(phase, dict) else None
                if (
                    isinstance(duration, (int, float))
                    and not isinstance(duration, bool)
                    and math.isfinite(duration)
                    and duration >= 0
                ):
                    values[name] = duration
        keys.update(values)
        rows.append(dict(source, directory=directory, durations=values, partial=bool(data and data.get("partial"))))
    totals = {}
    observed = {}
    for key in sorted(keys):
        observed[key] = sum(row["durations"].get(key, 0) for row in rows)
        totals[key] = observed[key] if all(key in row["durations"] and not row["partial"] for row in rows) else None
    complete = bool(rows) and all(row["durations"] and row["state"] != "unknown" and not row["partial"] for row in rows)
    complete = complete and all(value is not None for value in totals.values())
    return dict(
        state=("stale" if any(r["state"] == "stale" for r in rows) else "fresh") if complete else "unknown",
        observed_at=_iso() if rows else None,
        totals=totals if rows else None,
        observed_totals=observed,
        cycles=rows,
        quantity="exact" if complete else "lower_bound",
    )


def _safe_directory(value, state):
    try:
        path = Path(value).resolve()
        if (
            path.parent == state.resolve()
            and path.name.startswith("remote-exec-")
            and path.is_dir()
            and not Path(value).is_symlink()
        ):
            return str(path)
    except (OSError, ValueError, TypeError):
        pass
    return None


def _passes(state, entries, budget, hours):
    cutoff = time.time() - hours * 3600
    markers = {}
    ownership = {}
    for path, info in entries:
        budget.check()
        if not path.name.startswith("remote-exec-") or not stat.S_ISDIR(info.st_mode):
            continue
        marker = path / "pass-identity.json"
        try:
            if marker.lstat().st_mtime < cutoff:
                continue
        except FileNotFoundError:
            continue
        except OSError as exc:
            budget.issues.add(type(exc).__name__)
            continue
        data, _ = _read(marker, budget)
        if data and data.get("schema_version") == 1 and isinstance(data.get("pass_id"), str) and data["pass_id"]:
            markers.setdefault(data["pass_id"], []).append((_timestamp(data.get("written_at")), str(path)))
    markers_complete = not budget.issues
    passes = []
    lane_modes = defaultdict(set)
    for path, info in entries:
        budget.check()
        if not (path.name.startswith("offload-pass-") and path.suffix == ".json") or info.st_mtime < cutoff:
            continue
        payload, source = _read(path, budget)
        if payload is None:
            passes.append(
                dict(
                    source,
                    pass_id=path.name[len("offload-pass-") : -5],
                    status="unknown",
                    remote_exec_dirs=[],
                    remote_exec_dir=None,
                    link="unknown",
                    phases=_unknown(),
                    tokens=_unknown(),
                    remote_exec_mode=None,
                    remote_exec_mode_quality="unknown",
                    remote_exec_mode_source=None,
                )
            )
            continue
        config = payload.get("completion_config")
        config = config if isinstance(config, dict) else {}
        pass_id = payload.get("pass_id") or config.get("pass_id")
        # Filenames are producer pass-state identities, never lane-prefix guesses.
        pass_id = pass_id if isinstance(pass_id, str) and pass_id else path.name[len("offload-pass-") : -5]
        row = {
            key: payload.get(key)
            for key in (
                "task_ref",
                "lane_id",
                "session",
                "backend",
                "model",
                "reasoning_effort",
                "worktree_path",
                "branch",
                "status",
                "started_at",
                "terminal_at",
                "job_id",
                "dispatch_nonce",
            )
        }
        row.update(
            source,
            pass_id=pass_id,
            test_cmd=config.get("test_cmd"),
            dispatch_id=payload.get("dispatch_id") or config.get("dispatch_id"),
        )
        mode = payload.get("remote_exec_mode")
        row.update(remote_exec_mode=mode if mode in ("attached", "detached") else None,
                   remote_exec_mode_quality="known" if mode in ("attached", "detached") else "unknown",
                   remote_exec_mode_source="pass_state.remote_exec_mode" if mode in ("attached", "detached") else None)
        selection_mode = _summary_mapping(payload.get("remote_exec_selection")).get("mode")
        if _summary_text(row["task_ref"]) and _summary_text(row["lane_id"]):
            for stamp in (mode, selection_mode):
                if stamp in ("attached", "detached"):
                    lane_modes[row["task_ref"], row["lane_id"]].add(stamp)
        matches = markers.get(pass_id, [])
        matches.sort(key=lambda pair: (pair[0] is None, pair[0] or 0, pair[1]))
        ordered = all(stamp is not None for stamp, _ in matches)
        directories = [directory for _, directory in matches]
        link = "pass_identity" if directories else "unknown"
        if not directories and isinstance(payload.get("agent_stream_path"), str):
            stream = Path(payload["agent_stream_path"])
            if not stream.is_absolute():
                stream = state.parent / stream
            fallback = _safe_directory(stream.parent, state)
            if fallback:
                directories, link = [fallback], "agent_stream_path"
        row.update(
            remote_exec_dirs=directories,
            remote_exec_dir=directories[-1] if directories and ordered else None,
            link=link,
            link_order="known" if ordered else "unknown",
        )
        row["phases"] = _phases(directories, budget)
        row["link_complete"] = markers_complete
        if not markers_complete:
            # The scan may have omitted further cycles for this very pass.
            row["phases"].update(state="unknown", quantity="lower_bound")
            if row["phases"]["totals"] is not None:
                row["phases"]["totals"] = dict.fromkeys(row["phases"]["totals"])
        row["outcome"] = payload.get("result") if isinstance(payload.get("result"), dict) else _unknown()
        row["tokens"] = _pass_tokens(row["outcome"], source)
        row["routing"] = _unknown("no_linked_spec")
        if row["remote_exec_dir"]:
            spec, spec_source = _read(Path(row["remote_exec_dir"]) / "spec.json", budget)
            if spec and isinstance(spec.get("routing_effective"), dict):
                row["routing"] = dict(spec_source, routing_effective=spec["routing_effective"])
        passes.append(row)
        # Reuse the pass producer's conservative terminality predicate. Merely
        # seeing a done label is insufficient (pending remote jobs also use it).
        from .offload_pass import _terminal_pass_terminal_at

        row["terminality"] = "terminal" if _terminal_pass_terminal_at(payload) is not None else "unknown"
        # This is advisory ownership, never deletion eligibility. Unknown states hold.
        # Do not infer terminality from arbitrary status/outcome strings. This
        # is only a positive owner hold; absent proof remains ownership_unknown.
        for directory in directories:
            ownership[directory] = _OBSERVED_PASS_OWNERSHIP.get(row["status"], "unknown")
    return passes, ownership, lane_modes


def _pass_tokens(result, source):
    # offload_pass._build_token_telemetry_payload writes result.tokens.
    # Never substitute a token budget, lane aggregate, or cost estimate.
    tokens = result.get("tokens")
    if not isinstance(tokens, dict):
        return dict(_unknown("no_exact_pass_token_attribution"), total_tokens=None)
    value = tokens.get("cumulative_total")
    known = isinstance(value, int) and not isinstance(value, bool) and value >= 0
    complete = known and tokens.get("usage_source") == "observed" and tokens.get("tokens_complete") is not False
    observed = tokens.get("observed_tokens_lower_bound", value if known else None)
    return dict(
        state=source["state"] if complete else "unknown",
        observed_at=source["observed_at"],
        total_tokens=value if complete else None,
        observed_total_tokens=observed,
        usage_source=tokens.get("usage_source"),
        quantity="exact" if complete else "lower_bound",
        source="pass_state.result.tokens",
        telemetry=tokens,
    )


def _ledger(runtime, budget, hours):
    cutoff = _iso(time.time() - hours * 3600)

    def read(conn):
        # Columns and terminal states verified in shared_schema.HANDOFF_SCHEMA_SQL.
        # No bootstrap/migration or process-global configure_runtime call.
        lanes = [
            dict(row)
            for row in conn.execute(
                "SELECT * FROM worktree_lanes WHERE status NOT IN ('merged','closed','closed_stale') "
                "OR julianday(updated_at) >= julianday(?) ORDER BY id LIMIT ?",
                (cutoff, MAX_FILES + 1),
            )
        ]
        # Attribution is independent of the display window. An old terminal
        # lane can still identify an observed VM directory's repository.
        roots = [
            dict(row)
            for row in conn.execute(
                "SELECT task_ref, lane_id, worktree_path FROM worktree_lanes ORDER BY id LIMIT ?", (MAX_FILES + 1,)
            )
        ]
        metrics = [
            dict(row)
            for row in conn.execute(
                "SELECT id, task_ref, lane_id, session, cycle, phase, backend, model, input_tokens, output_tokens, "
                "cached_input_tokens, reasoning_output_tokens, total_tokens, usage_source, duration_seconds, created_at "
                "FROM turn_metrics WHERE julianday(created_at) >= julianday(?) AND COALESCE(phase,'') != 'lane_prep' ORDER BY id LIMIT ?",
                (cutoff, MAX_FILES + 1),
            )
        ]
        return lanes, metrics, roots

    try:
        lanes, metrics, roots = bounded_handoff_read(runtime.db_path, read, deadline=budget.deadline)
        if len(lanes) > MAX_FILES or len(metrics) > MAX_FILES or len(roots) > MAX_FILES:
            budget.issues.add("db_rows")
        return (
            lanes[:MAX_FILES],
            metrics[:MAX_FILES],
            dict(state="fresh", observed_at=_iso(), path=str(runtime.db_path), worktree_roots=roots[:MAX_FILES]),
        )
    except Exception as exc:
        budget.issues.add(f"ledger:{type(exc).__name__}")
        return [], [], dict(_unknown(f"{type(exc).__name__}: {exc}"), path=str(runtime.db_path))


def _orca_nodes(state_dir, budget):
    if state_dir is None:
        return [], _unknown("state_dir_unavailable")
    path = Path(state_dir) / "orca-sessions.json"
    try:
        payload, source = _read(path, budget)
    except RecursionError:
        budget.issues.add("invalid_json")
        return [], dict(_unknown("invalid_json"), path=str(path))
    if payload is None:
        return [], source
    rows = payload.get("nodes")
    if type(payload.get("schema_version")) is not int or payload["schema_version"] != 1 or not isinstance(rows, list):
        budget.issues.add("invalid_orca_session_state")
        return [], dict(source, state="unknown", reason="invalid_orca_session_state")
    if len(rows) > MAX_FILES:
        budget.issues.add("orca_nodes_limit")
        return [], dict(source, state="unknown", reason="orca_nodes_limit")

    nodes, duplicates = {}, set()
    edges_read = 0
    for row in rows:
        budget.check()
        if not isinstance(row, dict):
            continue
        kind = row.get("node_kind")
        task_ref, local_id = _summary_text(row.get("task_ref")), _summary_text(row.get("id"))
        if kind not in ("subagent", "swarm_worker") or task_ref is None or local_id is None:
            continue
        try:
            node_id = _node_id(kind, task_ref, local_id)
        except UnicodeError:
            continue
        if node_id in nodes:
            duplicates.add(node_id)
            continue
        deps = row.get("depends_on")
        if isinstance(deps, list):
            edges_read += len(deps)
            if edges_read > MAX_FILES:
                budget.issues.add("orca_edges_limit")
                return [], dict(source, state="unknown", reason="orca_edges_limit")
        dependencies = sorted(set(deps)) if isinstance(deps, list) and all(_summary_text(d) for d in deps) else None
        mode = row.get("remote_exec_mode")
        nodes[node_id] = dict(
            _LANE_NODE_FIELDS, id=node_id, task_ref=task_ref, lane_id=None, node_kind=kind,
            parent_id=_summary_text(row.get("parent_id")), depends_on=dependencies,
            remote_exec_mode=mode if mode in ("attached", "detached") else "unknown",
            orca_session_id=_summary_text(row.get("orca_session_id")),
        )
    if duplicates or len(nodes) != len(rows):
        budget.issues.add("invalid_orca_nodes")
        source = dict(source, state="unknown", reason="invalid_orca_nodes")
    return [node for node_id, node in nodes.items() if node_id not in duplicates], source


def _rank_dag(nodes, budget):
    """Rank explicit prerequisites with Kahn's algorithm, then mark longest paths."""
    dependencies = {key: node["depends_on"] for key, node in nodes.items() if node["depends_on"] is not None}
    sorter = TopologicalSorter(dependencies)
    # The sorter can still yield the acyclic portion when a cycle prevents
    # progress. Leave undefined predecessors unfinished so their dependents
    # also keep a null level.
    with suppress(CycleError):
        sorter.prepare()
    order = []
    while ready := sorter.get_ready():
        resolved = [key for key in ready if key in dependencies]
        for key in resolved:
            budget.check()
            nodes[key]["level"] = max((nodes[parent]["level"] + 1 for parent in dependencies[key]), default=0)
        sorter.done(*resolved)
        order.extend(resolved)

    if not order or len(order) != len(nodes):
        return
    deepest = max(nodes[key]["level"] for key in order)
    critical = {key for key in order if nodes[key]["level"] == deepest}
    for key in reversed(order):
        budget.check()
        if key in critical:
            nodes[key]["in_critical_path"] = True
            predecessor_level = nodes[key]["level"] - 1
            critical.update(parent for parent in dependencies[key] if nodes[parent]["level"] == predecessor_level)


def _dag_lane_mode(pass_modes, plan_node):
    stamps = set(pass_modes)
    for worker in plan_node.get("workers", ()):
        mode = _summary_mapping(worker.get("remote_exec_mode")).get("mode")
        if worker.get("presence_kind") == "live" and mode in ("attached", "detached"):
            stamps.add(mode)
    if len(stamps) == 1:
        return stamps.pop()
    return "unknown"


def _project_dag(snapshot, session_nodes, lane_modes, budget):
    lanes = {(row["task_ref"], row["lane_id"]): row for row in snapshot["lanes"]}
    tasks = defaultdict(dict)

    def add_lane(task_ref, lane_id, node_id, plan_node):
        budget.check()
        key = (task_ref, lane_id)
        tasks[task_ref][node_id] = dict(
            _LANE_NODE_FIELDS, id=node_id, task_ref=task_ref, lane_id=lane_id, depends_on=None,
            remote_exec_mode=_dag_lane_mode(lane_modes.get(key, ()), plan_node),
        )

    for task in snapshot["plan"]["tasks"]:
        if task["graph_state"] != "available":
            continue
        task_ref = task["task_ref"]
        plan_ids = {}
        for node in task["nodes"]:
            lane_id = node["lane_id"]
            node_id = _node_id("lane", task_ref, lane_id)
            add_lane(task_ref, lane_id, node_id, node)
            plan_ids[node["id"]] = node_id
        if len(plan_ids) != len(task["nodes"]):
            continue  # Ambiguous plan-item identity leaves the lane graph unresolved.
        prerequisites = defaultdict(set)
        for edge in task["edges"]:
            budget.check()
            prerequisites[plan_ids[edge["target"]]].add(plan_ids[edge["source"]])
        for node_id in plan_ids.values():
            tasks[task_ref][node_id]["depends_on"] = sorted(prerequisites[node_id])

    for task_ref, lane_id in lanes:
        node_id = _node_id("lane", task_ref, lane_id)
        if node_id not in tasks[task_ref]:
            add_lane(task_ref, lane_id, node_id, {})
    for node in session_nodes:
        tasks[node["task_ref"]][node["id"]] = node
    for nodes in tasks.values():
        _rank_dag(nodes, budget)

    lane_rows = []
    for lane in snapshot["lanes"]:
        budget.check()
        task_ref, lane_id = lane["task_ref"], lane["lane_id"]
        node = tasks[task_ref][_node_id("lane", task_ref, lane_id)]
        lane_rows.append(dict(lane, **{field: node[field] for field in _LANE_NODE_FIELDS}))
    return sorted((node for nodes in tasks.values() for node in nodes.values()), key=lambda node: node["id"]), lane_rows


def _positive(value, name):
    if not math.isfinite(value) or value <= 0:
        raise ValueError(f"{name} must be finite and positive")


def _held_unknown(reason="not_reported"):
    return dict(
        held_job_dirs=[],
        held_job_dirs_count=None,
        held_job_dirs_emitted=0,
        held_job_dirs_state="unknown",
        held_job_dirs_count_quality="unknown",
        held_job_dirs_truncated=True,
        held_job_dirs_truncation_reason=reason,
    )


def _repository_labels(vm, lanes=(), source=None, *, cached=False):
    """Producer identity wins; only a complete exact task/lane join may fill it."""
    roots = {}
    if (
        source
        and source.get("state") == "fresh"
        and _state(source.get("observed_at")) == "fresh"
        and source.get("complete", True)
    ):
        for lane in source.get("worktree_roots", lanes):
            key = (lane.get("task_ref"), lane.get("lane_id"))
            path = lane.get("worktree_path")
            if all(isinstance(v, str) and v for v in key) and isinstance(path, str) and Path(path).is_absolute():
                roots.setdefault(key, set()).add(os.path.normpath(path))
    for facet in ("sandboxes", "held_job_dirs"):
        for row in vm.get(facet, []):
            prior = row.get("repository_provenance", {})
            if cached and isinstance(prior, dict) and prior.get("source") == "host_lane_worktree":
                continue  # Retain the observation's join evidence; cached reads do no ledger I/O.
            if (
                isinstance(prior, dict)
                and prior.get("source") == "producer"
                and isinstance(row.get("repository"), str)
                and row["repository"] != "unknown"
            ):
                continue
            explicit = None
            for key in ("repository", "repository_path", "repository_root", "repository_identity", "repo_root"):
                value = row.get(key)
                if isinstance(value, str) and value.strip() and value.strip() != "unknown":
                    explicit = (key, os.path.normpath(value) if value.startswith("/") else value.strip())
                    break
            if explicit:
                key, value = explicit
                row.update(repository=value, repository_provenance=dict(state="known", source="producer", field=key))
                continue
            key = (row.get("task_ref"), row.get("lane_id"))
            matches = roots.get(key, set())
            if len(matches) == 1:
                row.update(
                    repository=next(iter(matches)),
                    repository_provenance=dict(
                        state="known",
                        source="host_lane_worktree",
                        task_ref=key[0],
                        lane_id=key[1],
                        field="worktree_lanes.worktree_path",
                        path=source.get("path"),
                        observed_at=source.get("observed_at"),
                    ),
                )
            else:
                row.update(repository="unknown", repository_provenance=dict(state="unknown", source="unknown"))


def _normalize_held(doc, unknowns):
    rows = doc.get("held_job_dirs")
    count, emitted = doc.get("held_job_dirs_count"), doc.get("held_job_dirs_emitted")
    quality = doc.get("held_job_dirs_count_quality")
    valid = (
        isinstance(rows, list)
        and len(rows) <= 100
        and all(
            isinstance(row, dict)
            and isinstance(row.get("path"), str)
            and row["path"]
            and isinstance(row.get("verdict"), str)
            and row["verdict"].startswith("hold_")
            and isinstance(row.get("reason"), str)
            and row["reason"]
            for row in rows
        )
        and type(emitted) is int
        and emitted == len(rows)
        and quality in ("exact", "lower_bound", "unknown")
        and (
            (quality == "unknown" and count is None)
            or (quality != "unknown" and type(count) is int and count >= emitted)
        )
        and doc.get("held_job_dirs_state") in ("known", "unknown")
        and type(doc.get("held_job_dirs_truncated")) is bool
        and (
            not doc["held_job_dirs_truncated"]
            or isinstance(doc.get("held_job_dirs_truncation_reason"), str)
            and bool(doc["held_job_dirs_truncation_reason"])
        )
        and (quality != "exact" or doc.get("held_job_dirs_state") == "known")
        and (quality != "exact" or count == emitted or doc["held_job_dirs_truncated"])
        and (quality == "exact" or doc.get("held_job_dirs_state") == "unknown" and doc["held_job_dirs_truncated"])
    )
    if not valid:
        doc.update(_held_unknown("invalid_held_inventory" if rows is not None else "not_reported"))
    else:
        for row in rows:
            if row.get("bytes_state") != "known" or not _number(row.get("bytes")):
                row.update(bytes=None, bytes_state="unknown")
            if not _number(row.get("age_seconds")):
                row["age_seconds"] = None
    if doc["held_job_dirs_state"] == "unknown":
        unknowns.add("held_job_dirs")


def _jobs_unknown(reason="not_reported"):
    return dict(
        jobs=[],
        jobs_state="unknown",
        jobs_reason=reason,
        jobs_emitted=None,
        jobs_quantity="unknown",
        jobs_truncated=True,
        jobs_truncation_reason=reason,
        job_processes=[],
        job_processes_state="unknown",
    )


def _normalize_jobs(doc):
    """OBS-07 native job facet. Older inventory without it is a named unknown.

    A cached unknown facet normalizes to itself; no count of zero is invented.
    """
    from .lane_lifecycle_contracts import JOB_ID_RE

    rows = doc.get("jobs")
    reason = doc.get("jobs_reason") or doc.get("jobs_truncation_reason")
    if rows == [] and doc.get("jobs_state") == "unknown" and doc.get("jobs_emitted") is None:
        doc.update(_jobs_unknown(reason if isinstance(reason, str) and reason else "jobs_not_reported"))
        return
    if (
        not isinstance(rows, list)
        or not all(isinstance(row, dict) and isinstance(row.get("job_id"), str) for row in rows)
        or doc.get("jobs_state") not in ("known", "unknown")
        or type(doc.get("jobs_emitted")) is not int
        or doc["jobs_emitted"] != len(rows)
        or type(doc.get("jobs_truncated")) is not bool
    ):
        doc.update(_jobs_unknown("jobs_not_reported" if rows is None else "invalid_jobs_inventory"))
        return
    if any(not JOB_ID_RE.fullmatch(row["job_id"]) for row in rows):
        doc.update(jobs_state="unknown", jobs_reason="invalid_job_identity")
    if doc["jobs_state"] == "known":
        doc["jobs_reason"] = None
    elif not (isinstance(doc.get("jobs_reason"), str) and doc["jobs_reason"]):
        doc["jobs_reason"] = reason if isinstance(reason, str) and reason else "jobs_unavailable"
    doc["jobs_quantity"] = "lower_bound" if doc["jobs_truncated"] or doc["jobs_state"] != "known" else "exact"
    if "job_processes" in doc:
        processes = doc["job_processes"]
        if (
            not isinstance(processes, list)
            or any(
                not isinstance(row, dict)
                or type(row.get("pid")) is not int
                or row["pid"] <= 0
                or not isinstance(row.get("job_ids"), list)
                or any(not isinstance(job, str) or not JOB_ID_RE.fullmatch(job) for job in row["job_ids"])
                for row in processes
            )
            or doc.get("job_processes_state") not in ("known", "unknown")
        ):
            doc.update(job_processes=[], job_processes_state="unknown")


def _vm_unknown(reason="not_observed"):
    return dict(
        _unknown(reason),
        **_held_unknown(reason),
        **_jobs_unknown(reason),
        sandboxes=[],
        processes=[],
        rows_emitted=None,
        sandboxes_state="unknown",
        processes_state="unknown",
        process_census=None,
        reclaim=dict(state="unknown", reason=reason),
        truncated=None,
        quantity="unknown",
        processes_quantity="unknown",
        mem_available_bytes=None,
        psi={axis: None for axis in ("cpu", "memory", "io")},
        load=None,
        df=None,
        axes={
            axis: dict(_unknown(reason), source=source)
            for axis, source in (
                ("cpu", "/proc/pressure/cpu"),
                ("memory", "/proc/pressure/memory"),
                ("io", "/proc/pressure/io"),
                ("disk", "df -P -B1"),
            )
        },
    )


def _run_vm_command(argv, *, timeout, **kwargs):
    """Bound the entire local bash/SSH process group, including inherited pipes.

    subprocess.run kills only its direct child on timeout and can then wait
    indefinitely on a descendant's pipe. The native runner owns a new session;
    only that session's process group is killed, never a remote job or sandbox.
    The group is registered from its start until it is retired, so a stop
    signal that kills this process first can still kill it (retire_native_groups).
    """
    reserve = min(0.1, timeout / 5)
    started = time.monotonic()
    with _NATIVE_GROUPS_LOCK:
        if _native_retired:
            raise ChildProcessError("native runner retired by a stop signal")
        proc = subprocess.Popen(
            argv,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            start_new_session=True,
        )
        _NATIVE_GROUPS.add(proc.pid)
    try:
        stdout, stderr = proc.communicate(timeout=max(0, timeout - reserve - (time.monotonic() - started)))
    except BaseException:
        try:
            os.killpg(proc.pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
        # Do not communicate again: an escaped child could retain a pipe.
        proc.stdout.close()
        proc.stderr.close()
        proc.wait(timeout=reserve)
        raise
    finally:
        with _NATIVE_GROUPS_LOCK:
            _NATIVE_GROUPS.discard(proc.pid)
    return subprocess.CompletedProcess(argv, proc.returncode, stdout, stderr)


def retire_native_groups():
    """SIGKILL every native group still registered; no group starts afterwards.

    Returns one message per group a kill could not reach. Only ESRCH means the
    group is already gone; every other failure is reported, never swallowed.
    """
    global _native_retired
    failures = []
    with _NATIVE_GROUPS_LOCK:
        _native_retired = True
        for pgid in sorted(_NATIVE_GROUPS):
            try:
                os.killpg(pgid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            except OSError as exc:
                failures.append(f"native group {pgid}: {type(exc).__name__}: {exc}")
    return failures


def retire_native_groups_on_sigterm():
    """Make SIGTERM retire this process's native groups, then exit at once.

    For a process entry point, from the main thread. The kernel's SIGTERM
    reaches a retirer thread through the wakeup fd, so retirement neither runs
    inside an interrupted frame (which may hold the registry lock mid-spawn)
    nor waits for the main thread. It exits 128 + SIGTERM, or
    NATIVE_RETIRE_FAILED_EXIT after naming each failed kill on stderr; it never
    joins threads or reads pipes. SIGKILL cannot be handled: a supervisor must
    send SIGTERM and allow a grace first (FleetRefresher does).
    """
    wake, notify = os.pipe()
    os.set_blocking(notify, False)

    def retire():
        while (signum := os.read(wake, 1)) != bytes([signal.SIGTERM]):
            if not signum:
                return
        failures = retire_native_groups()
        for failure in failures:
            os.write(2, f"workbay fleet: stop: {failure}\n".encode())
        os._exit(NATIVE_RETIRE_FAILED_EXIT if failures else 128 + signal.SIGTERM)

    threading.Thread(target=retire, name="workbay-fleet-native-retirer", daemon=True).start()
    # A Python handler installs the C handler; it writes the signal to the fd.
    signal.signal(signal.SIGTERM, lambda signum, frame: None)
    signal.set_wakeup_fd(notify)


def _number(value):
    return isinstance(value, (int, float)) and not isinstance(value, bool) and math.isfinite(value) and value >= 0


def _summary_mapping(value):
    return value if isinstance(value, Mapping) else {}


def _summary_text(value):
    return value if isinstance(value, str) and value.strip() else None


def _summary_count(value):
    return value if type(value) is int and 0 <= value <= (1 << 63) - 1 else None


def _summary_number(value, *, signed=False):
    if type(value) not in (int, float) or (not signed and value < 0):
        return None
    try:
        return value if math.isfinite(value) else None
    except OverflowError:
        return None


def _summary_flag(value):
    return value if isinstance(value, bool) else None


def _summary_quality(source, complete, *, now):
    if not source:
        return None, "unknown", "not_observed"
    value = source.get("observed_at")
    if not isinstance(value, str):
        return None, "unknown", "invalid_observed_at"
    try:
        parsed = datetime.fromisoformat(value)
        if parsed.tzinfo is None:
            return None, "unknown", "invalid_observed_at"
        age = now - parsed.timestamp()
        if not math.isfinite(age) or age < 0:
            return None, "unknown", "invalid_observed_at"
        observed_at = parsed.astimezone(timezone.utc).isoformat()
    except (ValueError, OverflowError, OSError):
        return None, "unknown", "invalid_observed_at"
    reported_state = source.get("state", "fresh")
    if reported_state not in ("fresh", "stale"):
        return observed_at, "unknown", "reported_unknown"
    if not complete:
        return observed_at, "unknown", "incomplete_probe"
    if reported_state == "stale" or age > VM_FRESH_SECONDS:
        return observed_at, "stale", "observation_stale"
    return observed_at, "fresh", None


def build_acx_bulkhead_summary(observation: Mapping | None = None, *, now: float | None = None) -> dict:
    """Normalize a dated ACX reservation, pressure and VM remainder observation.

    Each value must come from the producer. Real zeroes survive and absent
    measurements serialize as null. A fresh timestamp alone cannot certify
    coverage, and this view never recomputes admission from host totals.
    """
    now = time.time() if now is None else now
    source = _summary_mapping(observation)
    reserved = _summary_mapping(source.get("reserved"))
    observed = _summary_mapping(source.get("observed"))
    remainder = _summary_mapping(source.get("vm_remainder"))
    reserved = dict(
        cpu_cores=_summary_number(reserved.get("cpu_cores")),
        ram_mib=_summary_number(reserved.get("ram_mib")),
        disk_gib=_summary_number(reserved.get("disk_gib")),
        pg_max_connections=_summary_count(reserved.get("pg_max_connections")),
    )
    observed = dict(
        pg_active_connections=_summary_count(observed.get("pg_active_connections")),
        pg_lock_waits=_summary_count(observed.get("pg_lock_waits")),
        pg_slow_queries=_summary_count(observed.get("pg_slow_queries")),
        pg_wal_disk_gib=_summary_number(observed.get("pg_wal_disk_gib")),
        acx_service_rss_mib=_summary_number(observed.get("acx_service_rss_mib")),
        acx_service_cpu_pct=_summary_number(observed.get("acx_service_cpu_pct")),
    )
    remainder = dict(
        cpu_available_cores=_summary_number(remainder.get("cpu_available_cores")),
        ram_available_mib=_summary_number(remainder.get("ram_available_mib")),
        disk_free_gib=_summary_number(remainder.get("disk_free_gib")),
        cpu_psi_some=_summary_number(remainder.get("cpu_psi_some")),
        mem_psi_some=_summary_number(remainder.get("mem_psi_some")),
        io_psi_some=_summary_number(remainder.get("io_psi_some")),
        reclaim_starved=_summary_flag(remainder.get("reclaim_starved")),
        admission_verdict=_summary_text(remainder.get("admission_verdict")),
        limiting_resource=_summary_text(remainder.get("limiting_resource")),
    )
    complete = (
        all(value is not None for value in (*reserved.values(), *observed.values()))
        and all(value is not None for key, value in remainder.items() if key != "limiting_resource")
        and remainder["admission_verdict"] != "unknown"
    )
    observed_at, state, reason = _summary_quality(source, complete, now=now)
    return dict(state=state, observed_at=observed_at, reserved=reserved, observed=observed,
                vm_remainder=remainder, reason=_summary_text(source.get("reason")) or reason)


def _reclaim_item(value):
    item = _summary_mapping(value)
    key = _summary_text(item.get("key"))
    location = item.get("location")
    size = _summary_count(item.get("bytes"))
    age = _summary_number(item.get("age_seconds"))
    custody = item.get("custody_state")
    if (key is None or location not in ("vm_sandbox", "local_worktree", "expired_lease")
            or size is None or age is None or custody not in ("auto_reclaimable", "custody_held")):
        return None
    return dict(key=key, location=location, bytes=size, age_seconds=age, custody_state=custody,
                hold_reason=_summary_text(item.get("hold_reason")), task_ref=_summary_text(item.get("task_ref")))


def build_reclaim_custody_summary(observation: Mapping | None = None, *, now: float | None = None) -> dict:
    """Normalize a dated custody census and independent reclaimer measurements.

    Totals and rates require producer observations. An unavailable item list
    is null, and a confirmed empty list is []. Valid rows survive a bad peer
    with unknown overall coverage. Ambiguous duplicate identities are omitted.
    """
    now = time.time() if now is None else now
    source = _summary_mapping(observation)
    raw_items = source.get("items")
    items = None
    if isinstance(raw_items, list):
        rows = [row for row in map(_reclaim_item, raw_items) if row is not None]
        key_counts = Counter(row["key"] for row in rows)
        items = [row for row in rows if key_counts[row["key"]] == 1]
    measurements = dict(
        auto_reclaimable_bytes=_summary_count(source.get("auto_reclaimable_bytes")),
        custody_held_bytes=_summary_count(source.get("custody_held_bytes")),
        reclaim_starved=_summary_flag(source.get("reclaim_starved")),
        disk_growth_bytes_per_hr=_summary_number(source.get("disk_growth_bytes_per_hr"), signed=True),
        reap_rate_bytes_per_hr=_summary_number(source.get("reap_rate_bytes_per_hr")),
    )
    complete = (
        items is not None and len(items) == len(raw_items)
        and all(value is not None for value in measurements.values())
    )
    observed_at, state, _ = _summary_quality(source, complete, now=now)
    return dict(state=state, observed_at=observed_at, items=items, **measurements)


_VM_SUMMARIES = {
    "acx_bulkhead": build_acx_bulkhead_summary,
    "reclaim_custody": build_reclaim_custody_summary,
}


def _vm_document(doc, rc, *, cached=False):
    """Normalize live and cached B1 evidence before any consumer sees its rows."""
    # Failed/disabled observations have no B1 envelope. Never revive any cached
    # measurements attached to such an unknown observation.
    if cached and isinstance(doc, dict) and doc.get("state") == "unknown" and doc.get("observed_at") is None:
        reason = doc.get("reason")
        return _vm_unknown(reason if isinstance(reason, str) else "bad_json")
    source_state = doc.get("state") if cached and isinstance(doc, dict) else None
    if (
        not isinstance(doc, dict)
        or type(doc.get("schema_version")) is not int
        or doc["schema_version"] != 1
        or _timestamp(doc.get("observed_at")) is None
        or _timestamp(doc["observed_at"]) > time.time()
        or not isinstance(doc.get("psi"), dict)
        or type(doc.get("truncated")) is not bool
        or not isinstance(doc.get("unknowns"), list)
        or not all(isinstance(v, str) for v in doc["unknowns"])
    ):
        raise ValueError("invalid inventory envelope")
    source_axes = doc.get("axes", {}) if cached else {}
    if not isinstance(source_axes, dict) or not all(isinstance(axis, dict) for axis in source_axes.values()):
        raise ValueError("invalid inventory axes")
    for key in ("sandboxes", "processes"):
        rows = doc.get(key)
        if (
            not isinstance(rows, list)
            or not all(isinstance(row, dict) for row in rows)
            or doc.get(key + "_state") not in ("known", "unknown")
        ):
            raise ValueError("invalid inventory rows")
    if (
        type(doc.get("rows_emitted")) is not int
        or doc["rows_emitted"] != len(doc["sandboxes"])
        or any(not isinstance(row.get("path"), str) or not row["path"] for row in doc["sandboxes"])
        or any(type(row.get("pid")) is not int or row["pid"] <= 0 for row in doc["processes"])
    ):
        raise ValueError("invalid inventory row identity/count")
    unknowns = set(doc["unknowns"])
    _normalize_jobs(doc)
    _normalize_held(doc, unknowns)
    _repository_labels(doc, cached=cached)

    def integer(value):
        return type(value) is int and value >= 0

    def all_finite(value):
        if isinstance(value, float):
            return math.isfinite(value)
        if isinstance(value, dict):
            return all(all_finite(v) for v in value.values())
        if isinstance(value, list):
            return all(all_finite(v) for v in value)
        return True

    def valid_census(value):
        if not isinstance(value, dict) or not all_finite(value):
            return False
        root = value.get("sandbox_root")
        excluded = value.get("excluded")
        return (
            value.get("scope") == "own_uid" and value.get("foreign_uid_domain") == "not_observed"
            and all(integer(value.get(key)) for key in (
                "uid", "own_uid_tasks", "cwd_known", "unclassified_opaque", "exited_during_scan", "foreign_uid_tasks"))
            and isinstance(excluded, dict)
            and all(key in ("user_manager", "ssh_session_daemon", "gpg_agent") and integer(count)
                    for key, count in excluded.items())
            and "sandbox_root" in value
            and (root is None or (isinstance(root, dict) and integer(root.get("owner_uid"))
                 and isinstance(root.get("mode"), str) and len(root["mode"]) == 4
                 and all(c in "01234567" for c in root["mode"])))
        )

    def receipt_timestamp(value):
        if not isinstance(value, str):
            return None
        try:
            parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
            return parsed.timestamp() if parsed.tzinfo is not None else None
        except (ValueError, OverflowError):
            return None

    def valid_reclaim(value):
        if not isinstance(value, dict) or not all_finite(value):
            return False
        if value.get("state") == "unknown":
            return isinstance(value.get("reason"), str) and bool(value["reason"])
        counts, alarms = value.get("counts"), value.get("alarms")
        return (
            value.get("state") == "known" and "reason" in value and value["reason"] is None
            and value.get("source") == "~/.local/state/workbay/vm-reclaim/last-run.json"
            and value.get("outcome") in ("ok", "degraded", "error")
            and value.get("trigger") in ("timer", "headroom", "manual")
            and all(receipt_timestamp(value.get(key)) is not None for key in ("started_at", "finished_at"))
            and receipt_timestamp(value["finished_at"]) <= time.time()
            and _number(value.get("age_seconds"))
            and all(integer(value.get(key)) for key in ("reclaimed", "recovered", "bytes_freed"))
            and all(key in value and (value[key] is None or integer(value[key]))
                    for key in ("df_free_before", "df_free_after"))
            and isinstance(counts, dict) and all(isinstance(k, str) and integer(v) for k, v in counts.items())
            and "starved" in value and (value["starved"] is None or isinstance(value["starved"], dict))
            and isinstance(alarms, list) and all(isinstance(alarm, str) and alarm in (
                "reaper_stale", "last_run_error", "recover_failed", "reclaim_starved", "census_exhausted")
                for alarm in alarms)
            and value.get("alarms_scope") == "last_run_receipt"
        )

    if doc.get("process_census") is None:
        doc["process_census"] = None
    elif not valid_census(doc["process_census"]):
        doc["process_census"] = None
        doc["processes_state"] = "unknown"
        unknowns.add("processes")
    elif doc["process_census"]["unclassified_opaque"]:
        doc["processes_state"] = "unknown"
        unknowns.add("processes")
    if "reclaim" not in doc:
        doc["reclaim"] = dict(state="unknown", reason="not_reported")
    elif not valid_reclaim(doc["reclaim"]):
        doc["reclaim"] = dict(state="unknown", reason="invalid_reclaim")
    if doc["reclaim"]["state"] == "unknown":
        unknowns.add("reclaim")
    for row in doc["processes"]:
        if not _number(row.get("rss_kib")):
            row["rss_kib"] = None
            doc["processes_state"] = "unknown"
            unknowns.add("processes")
    for axis in ("cpu", "memory", "io"):
        psi = doc["psi"].get(axis)
        if (
            not isinstance(psi, dict)
            or "some" not in psi
            or any(
                not isinstance(values, dict)
                or not all(_number(values.get(k)) for k in ("avg10", "avg60", "avg300", "total"))
                for values in psi.values()
            )
        ):
            doc["psi"][axis] = None
            unknowns.add("psi_" + axis)
    if not _number(doc.get("mem_available_bytes")):
        doc["mem_available_bytes"] = None
        unknowns.add("mem_available_bytes")
    load = doc.get("load")
    if not isinstance(load, list) or len(load) != 3 or not all(_number(v) for v in load):
        doc["load"] = None
        unknowns.add("load")
    mounts = doc.get("df")
    if (
        not isinstance(mounts, list)
        or not mounts
        or any(not isinstance(row, dict) or not isinstance(row.get("mount"), str) for row in mounts)
    ):
        doc["df"] = None
        unknowns.add("df")
    else:
        for row in mounts:
            for key in ("bytes", "used_bytes", "available_bytes"):
                if not _number(row.get(key)):
                    row[key] = None
                    unknowns.add("df")
    for row in doc["sandboxes"]:
        if row.get("bytes_state") != "known" or not _number(row.get("bytes")):
            row.update(bytes=None, bytes_state="unknown")
        for key in ("marker_age_seconds", "lock_holder_pid"):
            if not _number(row.get(key)):
                row[key] = None
        for key in ("git_dirty", "lock_holder_alive"):
            if row.get(key) not in ("yes", "no", "unknown"):
                row[key] = "unknown"

    # Nonfinite values in additive producer metadata cannot escape into JSON/cache.
    def finite(value):
        if isinstance(value, float) and not math.isfinite(value):
            return None
        if isinstance(value, dict):
            return {k: finite(v) for k, v in value.items()}
        if isinstance(value, list):
            return [finite(v) for v in value]
        return value

    doc = finite(doc)
    truncated = rc == 3 or doc["truncated"]
    doc.update(
        state=source_state if source_state in ("unknown", "partial", "stale") else "partial" if rc == 3 else "fresh",
        truncated=truncated,
        quantity="lower_bound" if truncated or doc["sandboxes_state"] == "unknown" else "exact",
        processes_quantity="lower_bound" if truncated or doc["processes_state"] == "unknown" else "exact",
        unknowns=sorted(unknowns),
    )
    axes = {}
    for axis in ("cpu", "memory", "io", "disk"):
        missing = {
            "cpu": {"psi_cpu", "load"},
            "memory": {"psi_memory", "mem_available_bytes"},
            "io": {"psi_io"},
            "disk": {"df"},
        }[axis]
        axes[axis] = dict(
            state="unknown"
            if unknowns & missing or source_state == "unknown" or source_axes.get(axis, {}).get("state") == "unknown"
            else "fresh",
            observed_at=doc["observed_at"],
            source="df -P -B1" if axis == "disk" else "/proc/pressure/" + axis,
        )
    axes["cpu"].update(load=doc["load"], load_source="/proc/loadavg")
    axes["memory"].update(
        mem_available_bytes=doc["mem_available_bytes"], mem_available_source="/proc/meminfo:MemAvailable"
    )
    doc["axes"] = axes
    return _vm_freshness(doc)


def _vm_freshness(vm):
    vm = dict(vm)
    axes = vm.get("axes", {})
    if not isinstance(axes, dict) or not all(isinstance(source, dict) for source in axes.values()):
        return _vm_unknown("bad_json")
    age_state = _state(vm.get("observed_at"), age=VM_FRESH_SECONDS)
    if vm.get("state") in ("fresh", "partial", "stale") and age_state != "fresh":
        vm.update(state=age_state)
    vm["axes"] = {
        axis: dict(source, state=age_state if source.get("state") != "unknown" else "unknown")
        for axis, source in axes.items()
    }
    return vm


def collect_vm_inventory(root, *, runner=subprocess.run, timeout_s=30) -> dict:
    """Observe B1's read-only, one-SSH inventory arm. Never infer empty health."""
    _positive(timeout_s, "timeout_s")
    argv = [
        "bash",
        str(Path(root).absolute() / "scripts" / "remote_agent.sh"),
        "inventory",
        "--json",
        "--deadline-seconds",
        "20",
    ]
    try:
        run = _run_vm_command if runner is _NATIVE_VM_RUNNER else runner
        result = run(argv, capture_output=True, text=True, check=False, timeout=timeout_s)
        if result.returncode not in (0, 3):
            return _vm_unknown(f"ssh_rc_{result.returncode}")
        if len(result.stdout) > MAX_RECORD_BYTES:
            return _vm_unknown("bad_json")
        return _vm_document(json.loads(result.stdout), result.returncode)
    except (subprocess.TimeoutExpired, TimeoutError):
        return _vm_unknown("timeout")
    except (ValueError, TypeError, UnicodeError, RecursionError, OverflowError):
        return _vm_unknown("bad_json")
    except OSError as exc:
        return _vm_unknown(type(exc).__name__)


def _start_vm_observer(root, runner, deadline):
    """At most one VM worker, retained until even a broken injected runner retires."""
    done, result = threading.Event(), {}
    if not _VM_OBSERVER_SLOT.acquire(blocking=False):
        result["vm"] = _vm_unknown("observer_busy")
        done.set()
        return done, result

    def run():
        try:
            remaining = deadline - time.monotonic()
            observation = (
                collect_vm_inventory(root, runner=runner, timeout_s=remaining)
                if remaining > 0
                else _vm_unknown("timeout")
            )
            now = time.time()
            result.update(vm=observation, **{
                key: normalize(observation.get(key), now=now) for key, normalize in _VM_SUMMARIES.items()
            })
        except Exception as exc:
            result["vm"] = _vm_unknown(type(exc).__name__)
        finally:
            _VM_OBSERVER_SLOT.release()
            done.set()

    threading.Thread(target=run, name="workbay-fleet-vm-observer", daemon=True).start()
    return done, result


def _apply_vm_headline(snapshot):
    """Reconcile the headline with the normalized VM; shared by live and cached reads."""
    if snapshot.get("host_only") is True:
        return snapshot  # --no-vm: the VM is out of scope, as in build_snapshot(vm=False).
    observation = snapshot["vm"]
    vm_state = observation["state"]
    reasons = (
        {"vm:unknown:" + facet for facet in observation.get("unknowns", [])}
        if vm_state in ("fresh", "partial")
        else set()
    )
    if vm_state != "fresh":
        reasons.add("vm:" + (observation.get("reason") or vm_state or "unknown"))
    if reasons:
        # Named facet gaps do not erase the VM's measured fresh evidence.
        # An unavailable/aged VM or failed host collection still stays UNKNOWN.
        state = "partial" if vm_state in ("fresh", "partial") else "unknown"
        snapshot.update(partial=True, state=state if snapshot["state"] == "fresh" else snapshot["state"])
        snapshot["limits_hit"] = sorted(set(snapshot.get("limits_hit", [])) | reasons)
    return snapshot


def build_snapshot(root, *, hours=24, census_days=7, vm=True, runner=subprocess.run) -> dict:
    """Join the configured handoff ledger and bounded pass/spool observations.

    Returns a v1 dict even when sources fail. VM inventory is opt-out; no writes.
    """
    _positive(hours, "hours")
    _positive(census_days, "census_days")
    root = Path(root).absolute()
    started = time.monotonic()
    deadline = started + REFRESH_SECONDS
    vm_observer = _start_vm_observer(root, runner, deadline) if vm else None
    seed = dict(
        schema_version=1,
        observed_at=_iso(),
        state="fresh",
        host_only=not vm,
        root=str(root),
        hours=hours,
        census_days=census_days,
        partial=False,
        limits_hit=[],
        lanes=[],
        passes=[],
        passes_quantity="exact",
        admission=dict(_unknown(), decision="unknown", held_slots=None, stock="not_evaluated"),
        host=dict(_unknown(), identity=None, disk=[], policy=_unknown()),
        spool=dict(_unknown(), families={}, quantity="lower_bound"),
        ledger=_unknown(),
        turn_metrics=[],
        **{key: normalize() for key, normalize in _VM_SUMMARIES.items()},
    )

    def collect(budget, publish):
        runtime = RuntimeConfig.for_repo(root)
        publish(state_dir=str(runtime.state_dir))
        publish(dispatch_defaults=_dispatch_defaults(root, budget))
        admission = _admission(root, budget)
        publish(admission=admission, host=admission.get("host", seed["host"]))
        entries = _entries(runtime.state_dir, budget)
        passes, owners, lane_modes = _passes(runtime.state_dir, entries, budget, hours)
        publish(passes=passes, _lane_modes=lane_modes)
        lanes, metrics, source = _ledger(runtime, budget, hours)
        by_lane = {}
        for row in passes:
            by_lane.setdefault((row.get("task_ref"), row.get("lane_id")), []).append(row["pass_id"])
        metrics_by_lane = {}
        for metric in metrics:
            metrics_by_lane.setdefault((metric.get("task_ref"), metric.get("lane_id")), []).append(metric)
        for lane in lanes:
            budget.check()
            key = (lane["task_ref"], lane["lane_id"])
            lane.update(
                _LANE_NODE_FIELDS,
                pass_ids=by_lane.get(key, []), observed_at=lane.get("updated_at"), state=_state(lane.get("updated_at"))
            )
            updated = _timestamp(lane.get("updated_at"))
            lane.update(last_updated_at=lane.get("updated_at"), time_basis="updated_at",
                        last_updated_at_quality="known" if updated is not None else "unknown",
                        last_updated_age_seconds=max(0, time.time() - updated) if updated is not None else None,
                        waiting_since=None, waiting_since_quality="unknown", merged_at=None, merged_at_quality="unknown")
            lane_metrics = metrics_by_lane.get(key, [])
            values = [m.get("total_tokens") for m in lane_metrics]
            known = [v for v in values if isinstance(v, int) and v >= 0]
            lane["tokens"] = dict(
                scope="lane_window",
                total_tokens=sum(known) if known else None,
                state="fresh" if values and len(known) == len(values) else "unknown",
                quantity="exact" if values and len(known) == len(values) else "lower_bound",
                observed_at=source["observed_at"],
            )
        source = dict(source, complete=source["state"] == "fresh" and _state(source.get("observed_at")) == "fresh"
                      and "db_rows" not in budget.issues and source.get("complete", True))
        publish(lanes=lanes, ledger=source, turn_metrics=metrics)
        active_lane_keys = {(row["task_ref"], row["lane_id"]) for row in lanes if row["status"] not in _TERMINAL_LANES}
        for row in passes:
            key = (row.get("task_ref"), row.get("lane_id"))
            for directory in row["remote_exec_dirs"]:
                if key in active_lane_keys:
                    owners[directory] = "nonterminal"
                elif (
                    row.get("terminality") == "terminal"
                    and source["state"] == "fresh"
                    and source["complete"]
                    and row.get("link_complete")
                ):
                    owners[directory] = "terminal"
        publish(spool=_census(runtime.state_dir, entries, budget, census_days, owners))

    snapshot = _bounded(seed, collect, max(0, deadline - time.monotonic()))
    lane_modes = snapshot.pop("_lane_modes", {})
    if vm_observer:
        done, result = vm_observer
        done.wait(max(0, deadline - time.monotonic()))
        if done.is_set():
            snapshot.update(result)
        else:
            snapshot["vm"] = _vm_unknown("timeout")
        _repository_labels(snapshot["vm"], snapshot["lanes"], snapshot["ledger"])
        _apply_vm_headline(snapshot)
    else:
        snapshot["vm"] = _vm_unknown()
    # OBS-07 S2: a derived plan projection rebuilt from its sources after the
    # VM observation it joins, inside the same absolute deadline. Never cached.
    snapshot["plan"] = dict(version=1, state="unknown", partial=True, limits_hit=["deadline"], sources=[], tasks=[])
    if time.monotonic() < deadline:
        completed = {}

        def collect_plan(budget, publish):
            # Module initialization is observation work too. Keep it inside
            # the watchdog and never give a late phase a new absolute bound.
            budget.deadline = min(budget.deadline, deadline)
            budget.check()
            from .fleet_plan import collect_plan_projection

            plan = collect_plan_projection(
                root, vm=snapshot["vm"], budget=budget, publish=lambda value: publish(**value)
            )
            if plan["partial"]:
                budget.issues.update(plan["limits_hit"] or {"incomplete_plan_sources"})
            publish(**plan)
            completed["state"] = plan["state"]

        plan = _bounded(snapshot["plan"], collect_plan, max(0, deadline - time.monotonic()))
        # Collection duration is not part of the projected picture.
        plan.pop("elapsed_s", None)
        if completed and "deadline" not in plan["limits_hit"]:
            plan["state"] = completed["state"]
        snapshot["plan"] = plan

    snapshot.update(nodes=[], orca_sessions=_unknown("deadline"))
    bytes_before_dag = snapshot.get("bytes_parsed", 0) + snapshot["plan"].get("bytes_parsed", 0)
    dag = dict(partial=True, limits_hit=["deadline"], bytes_parsed=bytes_before_dag)
    remaining = deadline - time.monotonic()
    if remaining > 0:
        def collect_dag(budget, publish):
            budget.deadline = min(budget.deadline, deadline)
            budget.bytes_read = bytes_before_dag
            session_nodes, source = _orca_nodes(snapshot.get("state_dir"), budget)
            publish(bytes_parsed=budget.bytes_read, limits_hit=sorted(budget.issues))
            nodes, lanes = _project_dag(snapshot, session_nodes, lane_modes, budget)
            publish(nodes=nodes, lanes=lanes, orca_sessions=source)

        dag = _bounded(dag, collect_dag, remaining)
    if "orca_sessions" in dag:
        snapshot.update(nodes=dag["nodes"], lanes=dag["lanes"], orca_sessions=dag["orca_sessions"])
    elif dag["limits_hit"]:
        snapshot["orca_sessions"] = _unknown(dag["limits_hit"][0])
    snapshot["bytes_parsed"] = dag["bytes_parsed"]
    if dag["partial"]:
        snapshot["partial"] = True
        snapshot["limits_hit"] = sorted(set(snapshot["limits_hit"]).union(dag["limits_hit"]))
        if snapshot["state"] == "fresh":
            snapshot["state"] = "partial"
    snapshot["elapsed_s"] = time.monotonic() - started
    return snapshot


def read_snapshot_cache(root):
    """Return None for missing cache; malformed/unreadable caches are explicit unknown."""
    runtime = RuntimeConfig.for_repo(Path(root))
    path = runtime.state_dir / "fleet" / "snapshot.json"
    if not path.exists():
        return None
    budget = _Budget(time.monotonic() + REFRESH_SECONDS)
    payload, source = _read(path, budget)
    if payload is None or payload.get("schema_version") != 1:
        return dict(_unknown(source.get("reason", "unsupported_schema")), partial=True)
    cache_state = _state(payload.get("observed_at"))
    state = cache_state if cache_state != "fresh" else payload.get("state", "unknown")
    if "vm" in payload:
        vm = payload["vm"]
        try:
            rc = 3 if isinstance(vm, dict) and vm.get("state") == "partial" else 0
            payload["vm"] = _vm_document(vm, rc, cached=True)
        except (ValueError, TypeError, UnicodeError, RecursionError, OverflowError):
            payload["vm"] = _vm_unknown("bad_json")
    else:
        payload["vm"] = _vm_unknown()
    now = time.time()
    for key, normalize in _VM_SUMMARIES.items():
        if key in payload:
            payload[key] = normalize(payload[key], now=now)
    return _apply_vm_headline(dict(payload, state=state, cache_state=cache_state, cache_observed_at=_iso()))


class SnapshotWriterBusy(RuntimeError):
    """Another Fleet publisher owns this cache's writer lease."""


_SNAPSHOT_WRITER_GUARD = threading.RLock()
_SNAPSHOT_WRITERS = {}


class SnapshotWriterLease:
    """An open directory flock, released explicitly or by process exit.

    Descriptors are non-inheritable; collection children must not keep a server's
    lease alive. The registry lets the holding process use the existing writer
    signature while other processes must acquire the same kernel lock.
    """

    def __init__(self, directory, fd):
        self.directory = directory
        self.fd = fd
        self.pid = os.getpid()

    def close(self):
        with _SNAPSHOT_WRITER_GUARD:
            if self.fd is None:
                return
            if _SNAPSHOT_WRITERS.get(self.directory) is self:
                del _SNAPSHOT_WRITERS[self.directory]
            os.close(self.fd)
            self.fd = None


def _take_snapshot_writer(directory):
    directory = directory.resolve()
    with _SNAPSHOT_WRITER_GUARD:
        fd = os.open(directory, os.O_RDONLY | os.O_DIRECTORY)
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError as exc:
            os.close(fd)
            if exc.errno in (errno.EACCES, errno.EAGAIN):
                raise SnapshotWriterBusy(f"writer-busy: {directory / 'snapshot.json'}") from exc
            raise
        lease = SnapshotWriterLease(directory, fd)
        _SNAPSHOT_WRITERS[directory] = lease
        return lease


def acquire_snapshot_writer(root):
    """Take the per-cache, non-blocking writer lease; caller must release it."""
    directory = RuntimeConfig.for_repo(Path(root)).state_dir / "fleet"
    directory.mkdir(parents=True, exist_ok=True)
    return _take_snapshot_writer(directory)


def release_snapshot_writer(lease):
    """Release a lease returned by acquire_snapshot_writer (idempotent)."""
    lease.close()


@contextmanager
def _snapshot_write_access(directory):
    # Keep an ephemeral lease through os.replace, rather than check then write:
    # a Fleet session cannot acquire its lease between those two operations.
    with _SNAPSHOT_WRITER_GUARD:
        lease = _SNAPSHOT_WRITERS.get(directory.resolve())
        if lease is not None and lease.pid == os.getpid():
            yield
        else:
            lease = _take_snapshot_writer(directory)
            try:
                yield
            finally:
                release_snapshot_writer(lease)


def write_snapshot_cache(root, snapshot):
    """Atomically replace only fleet/snapshot.json. Source and ledger stay authoritative."""
    runtime = RuntimeConfig.for_repo(Path(root))
    directory = runtime.state_dir / "fleet"
    directory.mkdir(parents=True, exist_ok=True)
    with _snapshot_write_access(directory):
        fd, name = tempfile.mkstemp(prefix=".snapshot-", suffix=".tmp", dir=directory)
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as stream:
                json.dump(snapshot, stream, sort_keys=True, allow_nan=False)
                stream.write("\n")
            os.replace(name, directory / "snapshot.json")
        finally:
            try:
                os.unlink(name)
            except FileNotFoundError:
                pass


# Offline summary jobs are seeded by the coordinator. This module never calls a model.
MAX_BRIEF_BYTES = 64 * 1024
MAX_SUMMARIES = 50
MAX_SUMMARY_CHARS = 600
SUMMARY_MODEL = model_routing.MODEL_ROUTING_DEFAULTS["fleet_summary"]  # Declared coordinator route; import is not provider telemetry.


def _open_directory_no_symlinks(path):
    """Open every absolute component with O_NOFOLLOW, including workspace ancestors.

    dir_fd traversal keeps the check and read on the same inode under rename races.
    The caller owns the returned descriptor.
    """
    path = Path(os.path.abspath(path))
    fd = os.open(path.anchor, os.O_RDONLY | os.O_DIRECTORY)
    try:
        for part in path.parts[1:]:
            next_fd = os.open(part, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=fd)
            os.close(fd)
            fd = next_fd
        return fd
    except OSError as exc:
        os.close(fd)
        if exc.errno in (errno.ELOOP, errno.ENOTDIR):
            raise PermissionError("symlink component refused") from exc
        raise


def _read_no_symlinks(path, *, limit):
    fd = _open_directory_no_symlinks(Path(path).parent)
    try:
        try:
            file_fd = os.open(Path(path).name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=fd)
        except OSError as exc:
            if exc.errno == errno.ELOOP:
                raise PermissionError("symlink file refused") from exc
            raise
        with os.fdopen(file_fd, "rb") as stream:
            if not stat.S_ISREG(os.fstat(stream.fileno()).st_mode):
                raise PermissionError("regular files only")
            data = stream.read(limit + 1)
            if len(data) > limit:
                raise ValueError("file too large")
            return data
    finally:
        os.close(fd)


def read_fleet_brief(root, snapshot, pass_id, *, limit=MAX_RECORD_BYTES):
    """Read only a cached pass's linked brief; unknown identity/link raises KeyError."""
    rows = [p for p in snapshot.get("passes", []) if isinstance(p, dict) and p.get("pass_id") == pass_id]
    if len(rows) != 1 or not rows[0].get("remote_exec_dir"):
        raise KeyError("unknown pass or link")
    workspace = Path(os.path.abspath(root))
    state = workspace / ".task-state"
    directory = Path(rows[0]["remote_exec_dir"])
    if not directory.is_absolute():
        directory = workspace / directory
    candidate = directory / "brief.md"
    # Refuse '..' rather than normalize away a symlink component before traversal.
    if ".." in candidate.parts:
        raise PermissionError("brief path escape")
    try:
        candidate.relative_to(state)
    except ValueError as exc:
        raise PermissionError("brief path escape") from exc
    return _read_no_symlinks(candidate, limit=limit)


def _current_briefs(root, snapshot):
    import hashlib

    found = {}
    for row in snapshot.get("passes", [])[:10_000]:
        if not isinstance(row, dict) or not isinstance(row.get("pass_id"), str):
            continue
        try:
            raw = read_fleet_brief(root, snapshot, row["pass_id"], limit=MAX_BRIEF_BYTES)
            brief = raw.decode("utf-8")
        except (OSError, ValueError, KeyError, UnicodeError):
            continue
        sha = hashlib.sha256(raw).hexdigest()
        found[sha] = {"brief_sha256": sha, "brief": brief}
    return found


def read_prompt_summary(root, sha):
    """Bounded cache read; malformed, missing or unsafe caches are no summary."""
    import re

    if not isinstance(sha, str) or re.fullmatch(r"[0-9a-f]{64}", sha) is None:
        return None
    path = Path(root) / ".task-state/fleet/summaries" / (sha + ".json")
    try:
        row = json.loads(_read_no_symlinks(path, limit=8192))
        if (
            isinstance(row, dict)
            and row.get("brief_sha256") == sha
            and row.get("source") == "ai"
            and isinstance(row.get("summary"), str)
            and len(row["summary"]) <= MAX_SUMMARY_CHARS
            and isinstance(row.get("model"), str)
            and isinstance(row.get("generated_at"), str)
        ):
            return row
    except (OSError, ValueError, UnicodeError):
        pass
    return None


def prompt_summaries(root, snapshot):
    """Read-only pass-id -> cached AI evidence; raw briefs remain the authority."""
    import hashlib

    summaries = {}
    for row in snapshot.get("passes", [])[:10_000]:
        try:
            pass_id = row["pass_id"]
            raw = read_fleet_brief(root, snapshot, pass_id, limit=MAX_BRIEF_BYTES)
            cached = read_prompt_summary(root, hashlib.sha256(raw).hexdigest())
            if cached is not None:
                summaries[pass_id] = cached
        except (OSError, ValueError, KeyError, TypeError):
            continue
    return summaries


def emit_summary_batch(root, snapshot, output):
    """Emit at most fifty unique missing summaries with exact-byte SHA and inline text."""
    missing = [row for sha, row in _current_briefs(root, snapshot).items() if read_prompt_summary(root, sha) is None]
    selected = missing[:MAX_SUMMARIES]
    with Path(output).open("w", encoding="utf-8", newline="\n") as stream:
        for row in selected:
            stream.write(json.dumps(row, ensure_ascii=True) + "\n")
    return len(selected)


def import_summary_results(root, snapshot, results):
    """Validate the whole bounded result batch before writing its derived cache.

    Input is coordinator-provided output; sha must still identify a CURRENT brief.
    No source path is accepted from the results. Cache writes use no-follow dir fds.
    """
    current = _current_briefs(root, snapshot)
    accepted = {}
    with Path(results).open("rb") as stream:
        for index in range(MAX_SUMMARIES + 1):
            raw = stream.readline(8193)
            if not raw:
                break
            if index == MAX_SUMMARIES or len(raw) > 8192:
                raise ValueError("summary batch exceeds bounds")
            row = json.loads(raw)
            if not isinstance(row, dict):
                raise ValueError("invalid summary row")
            sha, summary = row.get("brief_sha256"), row.get("summary")
            if not isinstance(sha, str) or sha not in current:
                raise ValueError("summary SHA is not in current snapshot")
            if not isinstance(summary, str) or len(summary) > MAX_SUMMARY_CHARS:
                raise ValueError("summary must be at most 600 characters")
            if sha in accepted:
                raise ValueError("duplicate summary SHA")
            accepted[sha] = dict(
                brief_sha256=sha, summary=summary, model=SUMMARY_MODEL, generated_at=_iso(), source="ai"
            )
    parent = Path(root) / ".task-state/fleet"
    fd = _open_directory_no_symlinks(parent)
    try:
        try:
            os.mkdir("summaries", dir_fd=fd)
        except FileExistsError:
            pass
        try:
            cache_fd = os.open("summaries", os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=fd)
        except OSError as exc:
            raise PermissionError("summary cache symlink refused") from exc
        try:
            for sha, row in accepted.items():
                name = "." + sha + "." + os.urandom(8).hex() + ".tmp"
                file_fd = os.open(name, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600, dir_fd=cache_fd)
                try:
                    with os.fdopen(file_fd, "w", encoding="utf-8") as stream:
                        json.dump(row, stream, ensure_ascii=True)
                        stream.write("\n")
                        stream.flush()
                        os.fsync(stream.fileno())
                    os.replace(name, sha + ".json", src_dir_fd=cache_fd, dst_dir_fd=cache_fd)
                    os.fsync(cache_fd)
                finally:
                    try:
                        os.unlink(name, dir_fd=cache_fd)
                    except FileNotFoundError:
                        pass
        finally:
            os.close(cache_fd)
    finally:
        os.close(fd)
    return len(accepted)
