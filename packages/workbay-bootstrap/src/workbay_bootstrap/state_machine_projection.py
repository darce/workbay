"""Project a repository's authoritative state-machine registry into its harnesses."""

from __future__ import annotations

import hashlib
import json
import os
import stat
import tempfile
from collections.abc import Mapping
from pathlib import Path
from typing import Any

from workbay_protocol.state_machine_audit import DEFAULT_REGISTRY_PATH, StateMachineRegistry

PROJECTED_REGISTRY_RELPATH = Path("config") / "state_machine_registry.projected.json"
_FALLBACK_REGISTRY_PATH = Path(".workbay") / "state_machine_registry.yaml"


def _path_present(path: Path) -> bool:
    try:
        path.lstat()
    except FileNotFoundError:
        return False
    return True


def _require_regular_file(path: Path, mode: int) -> None:
    if not stat.S_ISREG(mode):
        message = f"refusing symlink or non-regular file {path}"
        raise ValueError(message)


def _read_regular_file(path: Path) -> bytes:
    _require_regular_file(path, path.lstat().st_mode)
    flags = os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK
    with os.fdopen(os.open(path, flags), "rb") as stream:
        _require_regular_file(path, os.fstat(stream.fileno()).st_mode)
        return stream.read()


def _load_authoritative_registry(repo_root: Path) -> tuple[Path, bytes, StateMachineRegistry] | None:
    paths = [
        path for path in (repo_root / DEFAULT_REGISTRY_PATH, repo_root / _FALLBACK_REGISTRY_PATH) if _path_present(path)
    ]
    if len(paths) > 1:
        message = (
            "both config/state-machines/state_machine_registry.yaml and .workbay/state_machine_registry.yaml exist; "
            "keep exactly one"
        )
        raise ValueError(message)
    if not paths:
        return None
    path = paths[0]
    raw = _read_regular_file(path)
    return path, raw, StateMachineRegistry.model_validate_json(raw)


def resolve_authoritative_registry(repo_root: Path) -> tuple[Path, bytes] | None:
    """Return the sole validated registry's path and original bytes, if present."""
    source = _load_authoritative_registry(repo_root)
    return source[:2] if source is not None else None


def _projection_payload(repo_root: Path) -> dict[str, Any] | None:
    source = _load_authoritative_registry(repo_root)
    if source is None:
        return None
    path, raw, registry = source
    return {
        "schema": "workbay/state-machine-registry-projection@1",
        "source_registry_path": path.relative_to(repo_root).as_posix(),
        "source_registry_sha256": hashlib.sha256(raw).hexdigest(),
        "audit_command": "workbay audit-state-machines --changed --strict --json",
        "machine_count": len(registry.machines),
        "machines": [
            machine.model_dump(mode="json", exclude_unset=True)
            for machine in sorted(registry.machines, key=lambda machine: machine.id)
        ],
        "exempt_paths": list(registry.exempt_paths),
    }


def compile_registry_projection(repo_root: Path, *, harness_key: str) -> dict[str, Any]:
    """Compile the canonical projection payload for a single harness."""
    payload = _projection_payload(repo_root)
    if payload is None:
        message = f"no authoritative state-machine registry in {repo_root}"
        raise FileNotFoundError(message)
    return {**payload, "harness": harness_key}


def _projection_bytes(payload: Mapping[str, Any], key: str) -> bytes:
    return (json.dumps({**payload, "harness": key}, indent=2, sort_keys=True) + "\n").encode("utf-8")


def _projection_current(path: Path, content: bytes) -> bool:
    try:
        info = path.lstat()
        if not stat.S_ISREG(info.st_mode) or stat.S_IMODE(info.st_mode) != 0o644 or info.st_size != len(content):
            return False
        return _read_regular_file(path) == content
    except (OSError, ValueError):
        return False


def _write_projection(path: Path, content: bytes) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    if _projection_current(path, content):
        return  # Identical regular 0644 file: keep its identity (idempotent rerun).
    fd, temporary = tempfile.mkstemp(dir=path.parent, prefix=f".{path.name}.")
    try:
        with os.fdopen(fd, "wb") as stream:
            os.fchmod(stream.fileno(), 0o644)
            stream.write(content)
        os.replace(temporary, path)
    finally:
        Path(temporary).unlink(missing_ok=True)


def project_registry_to_harnesses(
    target: Path, harness_dirs: Mapping[str, Path], *, write: bool = True
) -> dict[str, Any]:
    """Project one validated snapshot to each harness, or report planned paths."""
    payload = _projection_payload(target)
    if payload is None:
        return {"status": "no_registry", "source_registry_sha256": None, "paths": {}}

    paths = {key: harness_dirs[key] / PROJECTED_REGISTRY_RELPATH for key in sorted(harness_dirs)}
    if write:
        root = target.resolve()
        for path in paths.values():
            if not path.parent.resolve().is_relative_to(root):
                message = f"refusing projection directory {path.parent} outside {root}"
                raise ValueError(message)
            if _path_present(path):
                _require_regular_file(path, path.lstat().st_mode)
        for key, path in paths.items():
            _write_projection(path, _projection_bytes(payload, key))

    return {
        "status": "projected" if write else "planned",
        "source_registry_sha256": payload["source_registry_sha256"],
        "paths": {key: path.as_posix() for key, path in paths.items()},
    }


def verify_registry_projections(target: Path, harness_dirs: Mapping[str, Path]) -> dict[str, Any]:
    """Verify exact bytes for every harness and detect projections left without a source."""
    payload = _projection_payload(target)
    drifted: list[str] = []
    missing: list[str] = []
    for key in sorted(harness_dirs):
        path = harness_dirs[key] / PROJECTED_REGISTRY_RELPATH
        try:
            actual = _read_regular_file(path)
        except FileNotFoundError:
            if payload is not None:
                missing.append(key)
        except (OSError, ValueError):
            drifted.append(key)
        else:
            if payload is None or actual != _projection_bytes(payload, key):
                drifted.append(key)

    return {
        "ok": not drifted and not missing,
        "drifted": drifted,
        "missing": missing,
        "source_registry_sha256": payload["source_registry_sha256"] if payload is not None else None,
    }
