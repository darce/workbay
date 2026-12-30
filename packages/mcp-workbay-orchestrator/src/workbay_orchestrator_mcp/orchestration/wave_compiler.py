"""Freeze lane manifests and UTF-8 briefs into portable VM wave specs."""

from __future__ import annotations

import base64
import hashlib
import json
import re
from collections.abc import Iterable, Mapping
from importlib import import_module
from pathlib import Path
from typing import Any

from . import wave_executor, wave_journal, wave_scheduler, wave_transport

MAX_BRIEF_BYTES = 65536
DEFAULT_TIMEOUT_S = 3600

_DEFAULT_LAUNCHER = Path("scripts/vm/wave-stage-launcher.py")
_STAGES = ("implement", "review", "fix")
_BRIEF_CHUNK_OPTION = "--brief-chunk="
_BRIEF_CHUNK_SIZE = wave_executor._MAX_ARG_BYTES - len(_BRIEF_CHUNK_OPTION)


class WaveCompileError(ValueError):
    """Compilation refusal with a stable reason and structured problems."""

    def __init__(self, reason: str, problems: list[dict[str, object]] | None = None) -> None:
        self.reason = reason
        self.problems = problems if problems is not None else [{"type": reason}]
        super().__init__(reason)


def _lane_error(reason: str, lane_id: str, **details: object) -> WaveCompileError:
    return WaveCompileError(reason, [{"type": reason, "lane_id": lane_id, **details}])


def _base_sha(value: object, repo: Path) -> str:
    if not isinstance(value, str):
        raise WaveCompileError("invalid_base_sha")
    if value == "HEAD":
        try:
            value = wave_executor._git(repo, "rev-parse", "--verify", "HEAD^{commit}")
        except ValueError as exc:
            raise WaveCompileError("invalid_base_sha") from exc
    if not re.fullmatch(r"[0-9a-fA-F]{40}", value):
        raise WaveCompileError("invalid_base_sha")
    return value.lower()


def _manifest_lanes(raw: object) -> dict[str, Mapping[str, Any]]:
    if raw is None:
        raise WaveCompileError("empty_lanes")
    entries: Iterable[tuple[object, object]]
    if isinstance(raw, Mapping):
        entries = raw.items()
    elif isinstance(raw, list):
        entries = (
            (entry.get("lane_id", entry.get("id")) if isinstance(entry, Mapping) else None, entry) for entry in raw
        )
    else:
        raise WaveCompileError("invalid_lane_spec")

    lanes: dict[str, Mapping[str, Any]] = {}
    for raw_id, entry in entries:
        try:
            lane_id = wave_executor._safe_identifier(raw_id, "lane_id")
        except wave_executor.ExecutorError as exc:
            raise WaveCompileError("invalid_lane_spec", [{"type": exc.reason}]) from exc
        if lane_id in lanes or not isinstance(entry, Mapping):
            raise _lane_error("invalid_lane_spec", lane_id)
        lanes[lane_id] = entry
    if not lanes:
        raise WaveCompileError("empty_lanes")
    if len(lanes) > 256:  # LaneExecutor's execution lane count limit.
        raise WaveCompileError("invalid_lane_spec", [{"type": "execution_lanes_required"}])
    return lanes


def _read_brief(lane_id: str, lane: Mapping[str, Any], repo: Path) -> bytes:
    try:
        if "brief_path" in lane:
            source = lane["brief_path"]
            if not isinstance(source, (str, Path)) or not source:
                raise _lane_error("missing_brief", lane_id)
            path = repo / source
            if not path.is_file():
                raise _lane_error("missing_brief", lane_id)
            with path.open("rb") as stream:
                data = stream.read(MAX_BRIEF_BYTES + 1)
        else:
            brief = lane.get("brief")
            if not isinstance(brief, str):
                raise _lane_error("missing_brief", lane_id)
            if len(brief) > MAX_BRIEF_BYTES:
                raise _lane_error("brief_too_large", lane_id)
            data = brief.encode("utf-8")
        if len(data) > MAX_BRIEF_BYTES:
            raise _lane_error("brief_too_large", lane_id)
        data.decode("utf-8")
    except (OSError, UnicodeError) as exc:
        raise _lane_error("missing_brief", lane_id) from exc
    if b"\0" in data:
        raise _lane_error("missing_brief", lane_id, detail="brief contains a NUL byte")
    return data


def _launch_settings(lane_id: str, configured: Mapping[str, Any]) -> dict[str, str]:
    backend = configured.get("backend", "codex-remote")
    values: dict[str, str] = {}
    claude = isinstance(backend, str) and backend.strip() in {"claude", "claude-remote"}
    default_model = "sonnet" if claude else "gpt-6.2-sol"
    default_effort = "high" if claude else "max"
    for field, default in (
        ("backend", "codex-remote"),
        ("model", default_model),
        ("effort", default_effort),
        ("speed", "standard"),
    ):
        value = configured.get(field, default)
        if not isinstance(value, str) or not value.strip() or "\0" in value:
            raise _lane_error("invalid_lane_spec", lane_id, field=field)
        values[field] = value.strip()
    return values


def _compile_lane(
    lane_id: str,
    lane: Mapping[str, Any],
    repo: Path,
    launcher: str,
    configured: Mapping[str, Any],
    paths: tuple[str, ...],
) -> dict[str, Any]:
    settings = _launch_settings(lane_id, configured)
    test_command = lane.get("test_command")
    if (
        not isinstance(test_command, list)
        or not test_command
        or any(not isinstance(arg, str) or not arg or "\0" in arg for arg in test_command)
    ):
        raise _lane_error("invalid_test_command", lane_id)
    try:
        for arg in test_command:
            arg.encode("utf-8")
    except UnicodeError as exc:
        raise _lane_error("invalid_test_command", lane_id) from exc

    brief = _read_brief(lane_id, lane, repo)
    launch_args = ["--brief-file", "wave-brief.txt", "--job-brief-sha256", hashlib.sha256(brief).hexdigest()]
    for field, value in settings.items():
        launch_args.extend((f"--{field}", value))
    commands = {stage: [launcher, stage, *launch_args] for stage in _STAGES}
    # Carry the brief once so it can cross Git transport without a host path or
    # a separate upload. Implement deposits it beside the job's verdicts.
    encoded = base64.b64encode(brief).decode("ascii")
    commands["implement"].extend(
        _BRIEF_CHUNK_OPTION + encoded[offset : offset + _BRIEF_CHUNK_SIZE]
        for offset in range(0, max(1, len(encoded)), _BRIEF_CHUNK_SIZE)
    )
    commands["test"] = list(test_command)

    plan: dict[str, Any] = {
        **settings,
        "commands": commands,
        "timeout_s": lane.get("timeout_s", DEFAULT_TIMEOUT_S),
    }
    if "allow_noop" in lane:
        plan["allow_noop"] = lane["allow_noop"]
    try:
        # This is the executor's pure plan validator. Creating an executor also
        # acquires the coordinator lock and creates durable job directories.
        wave_executor._normalise_plan(plan, lane_id, paths=paths)
    except wave_executor.ExecutorError as exc:
        reason = "invalid_test_command" if exc.reason == "invalid_test_argv" else "invalid_lane_spec"
        raise _lane_error(reason, lane_id, detail=exc.reason) from exc
    except UnicodeError as exc:
        raise _lane_error("invalid_lane_spec", lane_id, detail="invalid UTF-8") from exc
    return plan


def compile_wave_spec(
    manifest: Mapping[str, Any],
    *,
    repo: str | Path,
    launcher_path: str | Path | None = None,
    defaults: Mapping[str, Any] | None = None,
    overrides: Mapping[str, Mapping[str, Any]] | None = None,
) -> dict[str, Any]:
    """Compile trusted launcher commands for a worker's repository checkout.

    Relative brief paths are read from ``repo``. Brief bytes are snapshotted
    into the spec so publication works for inline and file-backed briefs alike.
    The default launcher ships in the checkout and calls the backend CLI on PATH.
    An explicit launcher path selects another location for that launcher.
    """
    if not isinstance(manifest, Mapping):
        raise WaveCompileError("invalid_manifest")
    wave = manifest.get("wave")
    if not isinstance(wave, str):
        raise WaveCompileError("invalid_wave_id")
    try:
        wave_journal.validate_wave_id(wave)
    except wave_journal.JournalError as exc:
        raise WaveCompileError("invalid_wave_id") from exc

    spec: dict[str, Any] = {"wave": wave}
    if "max_width" in manifest:
        width = manifest["max_width"]
        if type(width) is not int or width < 1:
            raise WaveCompileError("invalid_width_bound")
        spec["max_width"] = width
    repo_path = Path(repo)
    spec["base_sha"] = _base_sha(manifest.get("base_sha"), repo_path)
    lanes = _manifest_lanes(manifest.get("lanes"))
    if (defaults is not None and not isinstance(defaults, Mapping)) or (
        overrides is not None and not isinstance(overrides, Mapping)
    ):
        raise WaveCompileError("invalid_lane_spec")
    launcher = str(_DEFAULT_LAUNCHER if launcher_path is None else launcher_path)
    if not launcher or "\0" in launcher:
        raise WaveCompileError("invalid_lane_spec", [{"type": "invalid_launcher_path"}])
    if "/" not in launcher:
        launcher = f"./{launcher}"

    declarations = {
        lane_id: {
            "depends_on": lane.get("depends_on", ()),
            "paths": lane.get("paths", lane.get("owned_paths", ())),
            "weight": lane.get("weight", 1),
        }
        for lane_id, lane in lanes.items()
    }
    try:
        graph = wave_scheduler.WaveSpec.from_dict({"wave": wave, "lanes": declarations})
    except (TypeError, ValueError) as exc:
        raise WaveCompileError(
            "scheduler_validation_failed", [{"type": "invalid_document", "detail": str(exc)}]
        ) from exc
    spec["lanes"] = {
        lane_id: {
            "depends_on": list(lane.depends_on),
            "paths": list(lane.paths),
            **({"weight": lane.weight} if lane.weight != 1 else {}),
        }
        for lane_id, lane in graph.lanes.items()
    }

    plans = {}
    for lane_id in graph.lanes:
        lane = lanes[lane_id]
        override = overrides.get(lane_id, {}) if overrides is not None else {}
        if not isinstance(override, Mapping):
            raise _lane_error("invalid_lane_spec", lane_id, field="overrides")
        plans[lane_id] = _compile_lane(
            lane_id, lane, repo_path, launcher, {**(defaults or {}), **lane, **override}, graph.lanes[lane_id].paths
        )
    spec["execution"] = {"schema_version": 1, "lanes": plans}

    try:
        raw = wave_executor._canonical(spec).encode("utf-8")
    except (wave_executor.ExecutorError, UnicodeError) as exc:
        raise WaveCompileError("invalid_lane_spec") from exc
    if len(raw) > wave_transport._MAX_SPEC_BYTES:
        raise WaveCompileError("spec_too_large")
    document, problems = wave_transport._validate_spec(wave, raw)
    if problems or document is None:
        reason = (
            "invalid_width_bound" if problems == [{"type": "invalid_width_bound"}] else "scheduler_validation_failed"
        )
        raise WaveCompileError(reason, problems)
    return document


def load_and_compile_wave_spec(
    manifest_path: str | Path,
    *,
    repo: str | Path,
    launcher_path: str | Path | None = None,
    defaults: Mapping[str, Any] | None = None,
    overrides: Mapping[str, Mapping[str, Any]] | None = None,
) -> dict[str, Any]:
    """Read a JSON or YAML manifest and compile it against ``repo``."""
    path = Path(manifest_path)
    try:
        raw = path.read_text(encoding="utf-8")
    except (OSError, UnicodeError) as exc:
        raise WaveCompileError("invalid_manifest") from exc
    if path.suffix.lower() in {".yaml", ".yml"}:
        try:
            yaml = import_module("yaml")
        except ImportError as exc:
            raise WaveCompileError("yaml_unavailable") from exc
        try:
            manifest = yaml.safe_load(raw)
        except (yaml.YAMLError, RecursionError) as exc:
            raise WaveCompileError("invalid_manifest") from exc
    else:
        try:
            manifest = json.loads(raw)
        except (ValueError, RecursionError) as exc:
            raise WaveCompileError("invalid_manifest") from exc
    return compile_wave_spec(manifest, repo=repo, launcher_path=launcher_path, defaults=defaults, overrides=overrides)
