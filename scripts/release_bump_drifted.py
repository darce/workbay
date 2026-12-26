#!/usr/bin/env python3
"""One-shot coordinated bump of every drifted git-mirror package.

The v0.1.37 release exposed how manual the coordinated bump is: discover which
packages drifted (`check_release_version_drift`), bump each in dependency order
(`release_prepare` per package), then separately re-sync the front-door
`workbay` anchor's exact `==` member pins (`stack_pins.py sync`) — six
ordering-sensitive steps the operator drives by hand, with `--allow-dirty`
plumbing after the first bump.

This script collapses that into one command (`make release-bump-drifted`):

  1. Read the drift set from `check_release_version_drift`.
  2. Bump each drifted *member* (patch) in dependency order — reusing
     `release_prepare`, so its uvx-pin gate and `>=` downstream-floor cascade
     still run.
  3. Whenever the anchor is prepared, `stack_pins.py sync` rewrites the `workbay` anchor's
     exact `==` pins, and the anchor is bumped too (its shipped `[project]`
     table changed, so it would otherwise drift on the next check).

Use `python scripts/release_bump_drifted.py --json` for a read-only package
audit. Exit zero means planning succeeded. Inspect checks for drift, anchor
pins and current changelogs. Publication and full preflight stay separate.

The default mutating command leaves the working tree dirty for the operator to review, fill in the CHANGELOG
stubs (the `changelog-ready` preflight gate enforces this), and commit. Env-sync
stays off (release_prepare default) so the coordinated bump never stalls.
"""

from __future__ import annotations

import argparse
import json
import re
import subprocess
import sys
import tomllib
from datetime import date
from pathlib import Path
from typing import NamedTuple

# Siblings in scripts/ (sys.path[0] when run as a script).
import check_release_version_drift as drift_mod
import release_prepare as prepare_mod

REPO_ROOT = Path(__file__).resolve().parents[1]
RELEASE_PREPARE = REPO_ROOT / "scripts" / "release_prepare.py"
STACK_PINS = REPO_ROOT / "scripts" / "stack_pins.py"

# The front-door runtime version anchor: it pins every member with an exact
# `==` (not a `>=` floor), so `release_prepare`'s floor cascade does NOT touch
# it — `stack_pins.py sync` is its only writer. Mirrors stack_pins.py's own
# single-anchor assumption (workbay-stack was retired; `workbay` is the anchor).
ANCHOR = "workbay"


def git_mirror_order(repo_root: Path) -> list[str]:
    """git-mirror package names in manifest (dependency) order."""
    return [str(p["name"]) for p in drift_mod._publishable_packages(repo_root)]


def plan_bumps(drifted: list[str], manifest_order: list[str], anchor: str = ANCHOR) -> tuple[list[str], bool]:
    """Decide which members to bump and whether the anchor must follow.

    Returns ``(member_bumps_in_order, bump_anchor)``. A member bump rewrites the
    anchor's exact pins, so the anchor is bumped whenever any member bumped, or
    when the anchor's own payload drifted.
    """
    drifted_set = set(drifted)
    members = [p for p in manifest_order if p in drifted_set and p != anchor]
    bump_anchor = (anchor in drifted_set) or bool(members)
    return members, bump_anchor


def _run(cmd: list[str]) -> None:
    result = subprocess.run(cmd, cwd=REPO_ROOT)
    if result.returncode != 0:
        raise SystemExit(f"release-bump-drifted: step failed ({' '.join(cmd)}) exited {result.returncode}")


class ReleasePlanningError(ValueError):
    """The floor graph cannot produce a safe release plan."""


class _Cascade(NamedTuple):
    ordered: list[str]
    versions: dict[str, tuple[str, str]]
    floors: dict[str, list[dict[str, str]]]


def cascade_bumps(repo_root: Path, drifted: list[str]) -> list[str]:
    """Public list projection of the planner used by both execution and audit."""
    return _cascade(repo_root, drifted).ordered


def _cascade(repo_root: Path, drifted: list[str]) -> _Cascade:
    """Order the floor-rewrite closure upstream first, including private packages.

    Required floors constrain preparation order. All dependency floor rewrites
    by release_prepare, including optional floors, contribute to the bump closure.
    Manifest order breaks ties between ready packages.
    """
    manifest = json.loads((repo_root / "config/release/packages.json").read_text(encoding="utf-8"))["packages"]
    sources = {
        p["name"]: prepare_mod.read_pyproject_version(repo_root / p["path"] / "pyproject.toml") for p in manifest
    }
    required_dependencies = {
        name: tomllib.loads(source).get("project", {}).get("dependencies", [])
        for name, (_, source) in sources.items()
    }
    required_edges = {name: [] for name in sources}
    rewrites = {name: [] for name in sources}
    versions = {}
    floors = {name: [] for name in sources}
    for package in manifest:
        name = package["name"]
        version = prepare_mod.compute_version(sources[name][0], "patch")
        versions[name] = (sources[name][0], version)
        floor_prefix = rf'({re.escape(package["distribution"])}>=)(\d+\.\d+\.\d+)'
        required_floor = re.compile(rf"{floor_prefix},")
        # Use the same source match as release_prepare.update_dependency_floors.
        rewrite_floor = re.compile(rf'{floor_prefix}(,[^"]+")')
        for dependent, (_, source) in sources.items():
            if any(required_floor.match(requirement.strip()) for requirement in required_dependencies[dependent]):
                required_edges[name].append(dependent)
            if dependent == name:
                continue
            for match in rewrite_floor.finditer(source):
                if match[2] != version:
                    rewrites[name].append(dependent)
                    floors[name].append({
                        "package": dependent, "dependency": name, "from": match[2], "to": version,
                    })

    # Diagnose an actual cycle before computing even an empty bump plan.
    visited = set()
    active = []

    def visit(name):
        if name in active:
            cycle = active[active.index(name):] + [name]
            raise ReleasePlanningError("floor dependency cycle: " + " -> ".join(cycle))
        if name in visited:
            return
        active.append(name)
        for dependent in required_edges[name]:
            visit(dependent)
        active.pop()
        visited.add(name)

    for name in sources:
        visit(name)

    incoming = {name: 0 for name in sources}
    for dependents in required_edges.values():
        for dependent in dependents:
            incoming[dependent] += 1
    order = []
    while incoming:
        name = next(name for name, count in incoming.items() if count == 0)
        order.append(name)
        del incoming[name]
        for dependent in required_edges[name]:
            incoming[dependent] -= 1

    planned = set(drifted)
    # An optional rewrite can reach a package earlier in the preparation order.
    pending = [name for name in order if name in planned]
    while pending:
        for dependent in rewrites[pending.pop()]:
            if dependent not in planned:
                planned.add(dependent)
                pending.append(dependent)
    return _Cascade([name for name in order if name in planned], versions, floors)


def _audit(cascade: _Cascade, drifted: list[str], members: list[str], bump_anchor: bool) -> dict:
    """Describe the exact prepare order, including non-published dependents."""
    from dataclasses import asdict

    import check_changelog_ready
    import stack_pins

    ordered = members + ([ANCHOR] if bump_anchor else [])
    if set(drifted) - set(ordered) or set(ordered) - cascade.versions.keys():
        raise ReleasePlanningError("manifest cannot resolve every proposed bump")
    bumps = []
    for name in ordered:
        current, target = cascade.versions[name]
        reason = "payload" if name in drifted else ("pins" if name == ANCHOR else "floor")
        bumps.append({"package": name, "from": current, "to": target, "reason": reason})
    pins_ok, pin_errors = stack_pins.check(REPO_ROOT)
    changelogs = check_changelog_ready.check(REPO_ROOT)
    return {
        "schema": "workbay/release-bumps@1",
        "versions": {key: pair[0] for key, pair in cascade.versions.items()},
        "checks": {
            "version_drift": {"passed": not drifted},
            "anchor_pins": {"passed": pins_ok, "errors": [] if pins_ok else pin_errors},
            "changelogs": {"passed": not changelogs, "errors": [asdict(item) for item in changelogs]},
            "release_preflight": {"passed": None},
        },
        "drifted": drifted,
        "bumps": bumps,
        "floors": [floor for name in ordered for floor in cascade.floors[name]],
        "sync_anchor_pins": bump_anchor,
    }


def ensure_clean_tree(repo_root: Path, allow_dirty: bool) -> None:
    if allow_dirty or not (repo_root / ".git").exists():
        return

    result = subprocess.run(
        ["git", "status", "--short"],
        cwd=repo_root,
        text=True,
        capture_output=True,
        check=False,
    )
    if result.returncode != 0:
        raise SystemExit(result.stderr.strip() or "git status failed")
    if result.stdout.strip():
        raise SystemExit("working tree is dirty; commit/stash unrelated changes or pass --allow-dirty to override")


def ensure_drift_checkable(repo_root: Path) -> None:
    shallow = subprocess.run(
        ["git", "-C", str(repo_root), "rev-parse", "--is-shallow-repository"],
        capture_output=True,
        text=True,
        check=False,
    )
    if shallow.returncode == 0 and shallow.stdout.strip() == "true":
        raise SystemExit(
            "release-bump-drifted: refusing to run on a shallow clone; "
            "git history is required to plan version-drift bumps"
        )


def drifted_names_or_fail(drifts: list[drift_mod.Drift]) -> list[str]:
    hard_failures = [d for d in drifts if d.version_set_commit == "(none)"]
    if hard_failures:
        details = ", ".join(f"{d.name} @ {d.version}" for d in hard_failures)
        raise SystemExit(
            "release-bump-drifted: drift check found version state that cannot "
            f"be auto-bumped safely ({details}); commit or fix the version bump "
            "first, then re-run"
        )
    return [d.name for d in drifts]


def _prepare(pkg: str, release_date: str) -> None:
    # --allow-dirty: the coordinated bump mutates several pyprojects in one pass,
    # so every call after the first sees a dirty tree. --no-env-sync: never stall
    # the release on the installed-metadata re-derive (it is off by default now,
    # but pass it explicitly so this stays correct if that default ever changes).
    _run(
        [
            sys.executable,
            str(RELEASE_PREPARE),
            pkg,
            "patch",
            "--allow-dirty",
            "--no-env-sync",
            "--date",
            release_date,
        ]
    )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="release-bump-drifted")
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Print the coordinated bump plan without writing anything.",
    )
    parser.add_argument(
        "--allow-dirty",
        action="store_true",
        help=(
            "Allow starting from a dirty working tree. By default the command "
            "fails fast before planning/writing so uncommitted release drift "
            "cannot be mixed with the coordinated bump."
        ),
    )
    parser.add_argument(
        "--json", action="store_true", help="Emit a read-only version and floor plan. Implies --dry-run."
    )
    parser.add_argument("--date", dest="release_date", default=date.today().isoformat())
    args = parser.parse_args(argv)

    ensure_clean_tree(REPO_ROOT, args.allow_dirty)
    ensure_drift_checkable(REPO_ROOT)

    drifts = drift_mod.check(REPO_ROOT)
    drifted_names = drifted_names_or_fail(drifts)
    try:
        cascade = _cascade(REPO_ROOT, drifted_names)
        members, bump_anchor = plan_bumps(cascade.ordered, cascade.ordered)
        if args.json:
            print(json.dumps(_audit(cascade, drifted_names, members, bump_anchor), sort_keys=True))
            return 0
    except ReleasePlanningError as exc:
        print(f"release-bump-drifted: {exc}", file=sys.stderr)
        return 1

    if not members and not bump_anchor:
        print("release-bump-drifted: no git-mirror package has drifted — nothing to bump.")
        return 0

    plan_line = ", ".join(members) if members else "(no members)"
    print(f"release-bump-drifted: drifted members to bump (in order): {plan_line}")
    if bump_anchor:
        why = "drifted" if ANCHOR in set(drifted_names) else "member pins changed"
        print(f"release-bump-drifted: will also bump anchor {ANCHOR!r} ({why}) + sync pins")

    if args.dry_run:
        print("release-bump-drifted: dry-run — no files written.")
        return 0

    for pkg in members:
        _prepare(pkg, args.release_date)

    if bump_anchor:
        # Rewrite the anchor's exact `==` pins to the freshly-bumped members.
        _run([sys.executable, str(STACK_PINS), "sync"])

    if bump_anchor:
        _prepare(ANCHOR, args.release_date)

    print(
        "release-bump-drifted: done. Review the diff, fill in each CHANGELOG entry "
        "(replace the TODO stub — the changelog-ready gate enforces this), then "
        "commit and run `make release-public`."
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
