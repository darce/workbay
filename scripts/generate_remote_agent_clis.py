#!/usr/bin/env python3
"""Generate the shell hook's view of the registry's off-box agent CLIs."""

from __future__ import annotations

import argparse
import difflib
import json
import sys
from pathlib import Path, PurePosixPath

from workbay_orchestrator_mcp.orchestration import backend_registry

PROJECTION = Path("scripts/hooks/_remote_agent_clis.json")
PAYLOAD = Path("packages/workbay-system/workbay_system/payload")


def render_projection() -> bytes:
    clis: dict[str, list[str]] = {}
    for backend_id, spec in sorted(backend_registry.BACKENDS.items()):
        if not spec.capabilities.dispatchable_off_box or spec.kind != "cli":
            continue
        # Off-box registry rows require an AuthPort. Its VM-relative binary
        # names the same executable as the remote AgentSpec.
        binary = PurePosixPath(backend_registry.auth_port(backend_id).binary).name
        if not binary or binary == "..":
            raise ValueError(f"Backend {backend_id!r} has no CLI basename")
        clis.setdefault(binary, []).append(backend_id)

    projection = {"schema": "workbay/remote-agent-cli@1", "clis": clis}
    return (json.dumps(projection, indent=2, sort_keys=True) + "\n").encode("utf-8")


def sync_projection(root: Path, *, check: bool) -> int:
    expected = render_projection()
    drift = False
    for relative in (PROJECTION, PAYLOAD / PROJECTION):
        path = root / relative
        if not check:
            path.write_bytes(expected)
            continue

        try:
            actual = path.read_bytes()
            source = relative.as_posix()
        except FileNotFoundError:
            actual = b""
            source = "/dev/null"
        if actual == expected:
            continue

        drift = True
        diff = difflib.diff_bytes(
            difflib.unified_diff,
            actual.splitlines(keepends=True),
            expected.splitlines(keepends=True),
            fromfile=source.encode(),
            tofile=f"{relative.as_posix()} (generated)".encode(),
        )
        for line in diff:
            print(line.decode("utf-8", errors="replace").removesuffix("\n"), file=sys.stderr)
            if not line.endswith(b"\n"):
                print(r"\ No newline at end of file", file=sys.stderr)

    if drift:
        print("Regenerate with make generate-remote-agent-clis", file=sys.stderr)
    return int(drift)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--check", action="store_true", help="report drift without writing either twin")
    args = parser.parse_args()
    for root in Path(__file__).resolve().parents:
        if (root / "packages/mcp-workbay-orchestrator/pyproject.toml").is_file():
            return sync_projection(root, check=args.check)
    parser.error("run from a WorkBay source checkout with the backend registry")


if __name__ == "__main__":
    raise SystemExit(main())
