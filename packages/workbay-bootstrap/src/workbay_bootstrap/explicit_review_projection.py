"""Project repository review routing into the managed harness trees."""

from __future__ import annotations

import hashlib
import json
import os
from collections.abc import Mapping
from pathlib import Path
from typing import Any

from workbay_protocol.bootstrap import load_execution_mode

from workbay_bootstrap.state_machine_projection import (
    _path_present,
    _read_regular_file,
    _require_regular_file,
    _write_projection,
)

PROJECTED_EXPLICIT_REVIEW_RELPATH = Path("config") / "explicit_review_routing.projected.json"
NATIVE_GROK_PROJECTION_KEY = "grok_native"
PRIMARY_ROUTES_PATH = Path("config/review-cycle-routes.v2.json")
FALLBACK_ROUTES_PATH = Path("config/review-cycle-routes.json")


def resolve_authoritative_review_routes(repo_root: Path) -> tuple[Path, bytes] | None:
    """Return the validated source (or Git ref locator) and its original bytes."""
    from workbay_orchestrator_mcp.orchestration.offload_preflight import (
        EXPLICIT_REVIEW_MAIN_REF,
        load_authoritative_explicit_review_routes,
        resolve_explicit_review_worktree_root,
    )

    repo_root = resolve_explicit_review_worktree_root(repo_root)
    source, raw, _ = load_authoritative_explicit_review_routes(repo_root)
    if source is None or raw is None:
        return None
    path = Path(source)
    if "WORKBAY_REVIEW_CYCLE_ROUTES" not in os.environ and not source.startswith(f"{EXPLICIT_REVIEW_MAIN_REF}:"):
        path = repo_root / path
    return path, raw


def _resolve_remote_only(repo_root: Path, remote_only: bool | None) -> bool:
    if remote_only is not None:
        return bool(remote_only)
    return load_execution_mode(repo_root) == "remote_only"


def _projection_payload(repo_root: Path, *, remote_only: bool | None) -> dict[str, Any]:
    from workbay_orchestrator_mcp.orchestration.explicit_review_routing import (
        compile_explicit_review_routing_snapshot,
    )
    from workbay_orchestrator_mcp.orchestration.offload_preflight import (
        load_authoritative_explicit_review_routes,
        resolve_explicit_review_worktree_root,
    )

    repo_root = resolve_explicit_review_worktree_root(repo_root)
    source, raw, gate_policy = load_authoritative_explicit_review_routes(repo_root)
    return {
        **compile_explicit_review_routing_snapshot(
            gate_policy=gate_policy, remote_only=_resolve_remote_only(repo_root, remote_only)
        ),
        "source_policy_path": source,
        "source_policy_sha256": hashlib.sha256(raw).hexdigest() if raw is not None else None,
    }


def compile_explicit_review_projection(
    repo_root: Path, *, harness_key: str, remote_only: bool | None = None
) -> dict[str, Any]:
    """Compile the canonical projection payload for a single harness."""
    return {**_projection_payload(repo_root, remote_only=remote_only), "harness": harness_key}


def _projection_bytes(payload: Mapping[str, Any], key: str) -> bytes:
    harness = "grok" if key == NATIVE_GROK_PROJECTION_KEY else key
    return (json.dumps({**payload, "harness": harness}, indent=2, sort_keys=True) + "\n").encode("utf-8")


def _local_projection_path(target: Path, root: Path, directory: Path) -> Path | None:
    """Resolve local output paths, skipping a harness tree owned by another worktree."""
    resolved = directory.resolve()
    if not resolved.is_relative_to(root):
        absolute = directory.absolute()
        # Adoption redirects whole harness trees. Only accept an external
        # directory reached through a harness path under the consumer.
        if ".." not in directory.parts and (absolute.is_relative_to(target.absolute()) or absolute.is_relative_to(root)):
            return None
        message = f"refusing projection directory {directory} outside {root}"
        raise ValueError(message)

    path = resolved / PROJECTED_EXPLICIT_REVIEW_RELPATH
    parent = path.parent.resolve()
    if not parent.is_relative_to(root):
        message = f"refusing projection directory {path.parent} outside {root}"
        raise ValueError(message)
    return parent / path.name


def project_explicit_review_to_harnesses(
    target: Path,
    harness_dirs: Mapping[str, Path],
    *,
    write: bool = True,
    remote_only: bool | None = None,
    expand_native_grok: bool = True,
) -> dict[str, Any]:
    """Project one routing snapshot into the locally managed harness trees."""
    from workbay_bootstrap.harnesses import explicit_review_harness_dirs

    payload = _projection_payload(target, remote_only=remote_only)
    if expand_native_grok:
        harness_dirs = explicit_review_harness_dirs(target, harness_dirs)
    root = target.resolve()
    paths: dict[str, Path] = {}
    externally_owned: list[str] = []
    for key, directory in sorted(harness_dirs.items()):
        path = _local_projection_path(target, root, directory)
        if path is None:
            externally_owned.append(key)
            continue
        if write and _path_present(path):
            _require_regular_file(path, path.lstat().st_mode)
        paths[key] = path

    if write:
        for key, path in paths.items():
            _write_projection(path, _projection_bytes(payload, key))

    return {
        "status": "projected" if write else "planned",
        "source_policy_sha256": payload["source_policy_sha256"],
        "paths": {key: (harness_dirs[key] / PROJECTED_EXPLICIT_REVIEW_RELPATH).as_posix() for key in paths},
        "externally_owned": externally_owned,
    }


def verify_explicit_review_projections(
    target: Path, harness_dirs: Mapping[str, Path], *, remote_only: bool | None = None
) -> dict[str, Any]:
    """Verify the exact expected bytes for each selected, locally owned harness."""
    from workbay_bootstrap.harnesses import explicit_review_harness_dirs

    payload = _projection_payload(target, remote_only=remote_only)
    harness_dirs = explicit_review_harness_dirs(target, harness_dirs)
    root = target.resolve()
    drifted: list[str] = []
    missing: list[str] = []
    externally_owned: list[str] = []
    for key, directory in sorted(harness_dirs.items()):
        try:
            path = _local_projection_path(target, root, directory)
            if path is None:
                externally_owned.append(key)
                continue
            actual = _read_regular_file(path)
        except FileNotFoundError:
            missing.append(key)
        except (OSError, ValueError):
            drifted.append(key)
        else:
            if actual != _projection_bytes(payload, key):
                drifted.append(key)

    return {
        "ok": not drifted and not missing,
        "drifted": drifted,
        "missing": missing,
        "externally_owned": externally_owned,
        "source_policy_sha256": payload["source_policy_sha256"],
    }
