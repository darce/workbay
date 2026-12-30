"""Host operator commands for publishing, collecting, and landing VM waves.

Canon v0.27.1 [OPS-76], Measure and remove toil (Site Reliability Engineering:
How Google Runs Production Systems, ch. 5), and [SECD-05], Fail-safe defaults
(Security Engineering).
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import subprocess
import sys
from collections.abc import Iterator, Mapping
from contextlib import contextmanager
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any
from urllib.parse import unquote, urlsplit

from . import wave_compiler, wave_journal, wave_transport


def _checkout_git_env(env: Mapping[str, str] | None = None) -> dict[str, str]:
    """Copy the environment without Git selectors that override a named checkout."""
    checkout_selectors = (
        "GIT_DIR",
        "GIT_COMMON_DIR",
        "GIT_WORK_TREE",
        "GIT_OBJECT_DIRECTORY",
        "GIT_ALTERNATE_OBJECT_DIRECTORIES",
        "GIT_INDEX_FILE",
        "GIT_NAMESPACE",
        "GIT_CEILING_DIRECTORIES",
        "GIT_GRAFT_FILE",
        "GIT_IMPLICIT_WORK_TREE",
        "GIT_PREFIX",
        "GIT_QUARANTINE_PATH",
        "GIT_REPLACE_REF_BASE",
        "GIT_SHALLOW_FILE",
    )
    copied = dict(os.environ if env is None else env)
    for name in checkout_selectors:
        copied.pop(name, None)
    return copied


class _Refusal(ValueError):
    def __init__(self, reason: str, exit_code: int = 1, **receipt: Any) -> None:
        self.receipt = {**receipt, "ok": False, "reason": reason}
        self.exit_code = exit_code
        super().__init__(reason)


def _git(
    repo: Path, *args: str, allowed: tuple[int, ...] = (0,), reason: str = "git_command_failed"
) -> subprocess.CompletedProcess[str]:
    result = subprocess.run(
        ["git", "--no-optional-locks", "-C", str(repo), *args],
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
        check=False,
        timeout=wave_transport._GIT_TIMEOUT_SECONDS,
    )
    if result.returncode not in allowed:
        raise _Refusal(reason)
    return result


def _commit(repo: Path, ref: str) -> str | None:
    result = _git(repo, "rev-parse", "--verify", "--quiet", "--end-of-options", f"{ref}^{{commit}}", allowed=(0, 1))
    return result.stdout.strip() if result.returncode == 0 else None


def _symbolic_ref(repo: Path, ref: str) -> str | None:
    result = _git(repo, "symbolic-ref", "--quiet", "--no-recurse", ref, allowed=(0, 1))
    return result.stdout.strip() if result.returncode == 0 else None


def _is_ancestor(repo: Path, before: str, after: str) -> bool:
    return _git(repo, "merge-base", "--is-ancestor", before, after, allowed=(0, 1)).returncode == 0


def _update_unchecked_branch(repo: Path, ref: str, new: str, old: str | None) -> None:
    worktrees = _git(repo, "worktree", "list", "--porcelain", "-z").stdout.split("\0")
    if f"branch {ref}" in worktrees:
        raise _Refusal("branch_checked_out", branch=ref)
    _git(repo, "update-ref", "--no-deref", ref, new, old or "0" * len(new), reason="branch_update_failed")


def _require_host_checkout(repo: Path, wave: str) -> None:
    if _git(repo, "rev-parse", "--is-inside-work-tree").stdout.strip() != "true":
        raise _Refusal("host_checkout_required")
    git_dir = Path(_git(repo, "rev-parse", "--absolute-git-dir").stdout.strip())
    common_dir = Path(_git(repo, "rev-parse", "--path-format=absolute", "--git-common-dir").stdout.strip())
    if any((directory / "workbay-waveexecutor" / "waves" / wave).exists() for directory in (git_dir, common_dir)):
        raise _Refusal("host_checkout_required")


@contextmanager
def _temporary_env(updates: dict[str, str | None]) -> Iterator[None]:
    previous = {name: os.environ.get(name) for name in updates}
    try:
        for name, value in updates.items():
            if value is None:
                os.environ.pop(name, None)
            else:
                os.environ[name] = value
        yield
    finally:
        for name, value in previous.items():
            if value is None:
                os.environ.pop(name, None)
            else:
                os.environ[name] = value


@contextmanager
def _pull_remote(repo: Path, remote: str) -> Iterator[str]:
    """Give a URL a Git remote name for the transport's tracking ref."""
    if remote in _git(repo, "remote").stdout.splitlines():
        yield remote
        return
    name = f"workbay-wave-{hashlib.sha256(remote.encode()).hexdigest()[:24]}"
    count = int(os.environ.get("GIT_CONFIG_COUNT", "0"))
    with _temporary_env(
        {
            "GIT_CONFIG_COUNT": str(count + 1),
            f"GIT_CONFIG_KEY_{count}": f"remote.{name}.url",
            f"GIT_CONFIG_VALUE_{count}": remote,
        }
    ):
        yield name


def _ssh_path(repo: Path, remote: str) -> str | None:
    """Return the SSH path, an empty string for unknown host paths, or None for local paths."""
    if remote in _git(repo, "remote").stdout.splitlines():
        remote = _git(repo, "remote", "get-url", "--push", "--", remote).stdout.rstrip("\n")
    if "://" in remote:
        url = urlsplit(remote)
        if url.scheme == "file":
            return None
        if url.scheme not in ("ssh", "git+ssh", "ssh+git"):
            return ""
        path = unquote(url.path, errors="strict")
        if any(char in path for char in "\x00\r\n"):
            raise ValueError("SSH repository paths cannot contain line breaks or NUL")
        # Git drops the leading slash for home-relative SSH URLs.
        return path[1:] if path.startswith("/~") else path
    # Git treats a colon before the first slash as scp syntax. Allow bracketed IPv6 hosts.
    match = re.match(r"(?:[^/:@]+@)?(?:\[[^\]]+\]|[^/:]+):", remote)
    return remote[match.end():] if match else None


def _launch(repo: Path, args: argparse.Namespace) -> dict[str, Any]:
    spec = wave_compiler.load_and_compile_wave_spec(args.manifest.expanduser(), repo=repo, launcher_path=args.launcher)
    wave, base = spec["wave"], spec["base_sha"]
    if _commit(repo, base) != base:
        raise _Refusal("invalid_base_sha", 2, wave=wave)
    if "max_width" in spec and args.width > spec["max_width"]:
        raise _Refusal("invalid_width", 2, wave=wave)
    try:
        for option, value in (("--host-repo", args.host_repo), ("--host-python", args.host_python)):
            if value is not None and not Path(value).is_absolute():
                raise ValueError(f"{option} must be an absolute path")
        ssh_path = _ssh_path(repo, args.remote)
        if ssh_path is None:
            repository = args.host_repo or str(repo)
            python = args.host_python or sys.executable
        else:
            repository = args.host_repo or (ssh_path if Path(ssh_path).is_absolute() else None)
            python = args.host_python
        missing = [name for name, path in (("--host-repo", repository), ("--host-python", python)) if not path]
        # Keep width and argument validation before publication even for an incomplete unit.
        unit = wave_transport.render_unit(wave, repo=repository or "", python=python or "", width=args.width)
    except ValueError as exc:
        raise _Refusal("invalid_unit_arguments", 2, wave=wave, detail=str(exc)) from exc
    unit = unit.replace("[Service]\n", "[Service]\nKillMode=process\n", 1)

    with TemporaryDirectory(prefix="workbay-wave-launch-") as scratch:
        spec_path = Path(scratch) / "wave.json"
        spec_path.write_text(
            json.dumps(spec, sort_keys=True, separators=(",", ":"), ensure_ascii=False), encoding="utf-8"
        )
        pushed = wave_transport.push(repo, wave, spec_path, remote=args.remote, base=base)
    if not pushed["ok"]:
        return pushed
    inputs_oid = pushed.get("inputs") or _commit(repo, f"refs/workbay/wave-inputs/{wave}")
    if inputs_oid is None:
        raise _Refusal("wave_inputs_missing", wave=wave)
    return {
        "ok": True,
        "wave": wave,
        "base_sha": base,
        "inputs_oid": inputs_oid,
        "lanes": sorted(spec["lanes"]),
        "unit": None if missing else unit,
        **({"unit_missing": missing} if missing else {}),
    }


def _status(repo: Path, args: argparse.Namespace) -> dict[str, Any]:
    result = wave_transport.status(repo, args.wave, store_path=args.store_path)
    if not result["ok"]:
        return result
    deferrals = {}
    for event in wave_transport._read_stored_events(args.store_path, args.wave, repo=repo):
        fields = event.get("fields")
        if not isinstance(fields, dict) or not isinstance(lane := fields.get("lane_id"), str):
            continue
        if event.get("kind") == "lane.submitted":
            deferrals.pop(lane, None)
        elif event.get("kind") == "lane.admission_deferred" and isinstance(reason := fields.get("reason"), str):
            deferrals[lane] = reason
    ref = wave_transport._wave_branch(repo, args.wave)
    return {
        **result,
        "deferrals": {lane: reason for lane, reason in deferrals.items() if result["states"].get(lane) == "pending"},
        "wave_tip": _commit(repo, ref) if ref else None,
    }


def _collect(repo: Path, args: argparse.Namespace) -> dict[str, Any]:
    branch = f"refs/heads/wave/{args.wave}"
    if args.task_ref is not None:
        if not args.task_ref.strip():
            raise _Refusal("task_ref_required", 2)
        _require_host_checkout(repo, args.wave)
    if args.dry_run:
        journal = wave_journal.wave_ref(args.wave)
        result = _git(repo, "ls-remote", "--refs", "--", args.remote, branch, journal, reason="remote_unreachable")
        refs = {ref: oid for oid, ref in (line.split("\t", 1) for line in result.stdout.splitlines())}
        if not {branch, journal} <= refs.keys():
            raise _Refusal("wave_refs_missing", wave=args.wave)
        return {"ok": True, "wave": args.wave, "dry_run": True, "wave_tip": refs[branch], "journal_tip": refs[journal]}

    with _pull_remote(repo, args.remote) as remote:
        result = wave_transport.pull(repo, args.wave, remote=remote, store_path=args.store_path)
    if not result["ok"]:
        result.setdefault("reason", "journal_conflict")
        return result

    tip = _commit(repo, f"refs/remotes/{remote}/wave/{args.wave}")
    if tip is None:
        raise _Refusal("wave_ref_missing", **result)
    previous = _commit(repo, branch)
    if _symbolic_ref(repo, branch) is not None or (previous and not _is_ancestor(repo, previous, tip)):
        raise _Refusal("wave_ref_conflict", **result)
    if previous != tip:
        _update_unchecked_branch(repo, branch, tip, previous)
    result.update(wave=args.wave, wave_tip=tip)

    if args.task_ref is not None:
        from .wave_handoff_projection import project_wave_journal_to_handoff

        projection = project_wave_journal_to_handoff(
            repo=repo, wave=args.wave, store_path=args.store_path, task_ref=args.task_ref
        )
        result["projection"] = projection
        if not projection["ok"]:
            result.update(ok=False, reason="handoff_projection_failed")
    return result


def _land(repo: Path, args: argparse.Namespace) -> dict[str, Any]:
    _require_host_checkout(repo, args.wave)
    status = _git(repo, "status", "--porcelain=v1", "--untracked-files=all", "--ignore-submodules=none").stdout
    if status:
        raise _Refusal("dirty_worktree", changes=status.splitlines())
    wave_ref = f"refs/heads/wave/{args.wave}"
    target = args.target_branch.removeprefix("refs/heads/")
    target_ref = f"refs/heads/{target}"
    if _git(repo, "check-ref-format", target_ref, allowed=(0, 1)).returncode:
        raise _Refusal("invalid_target_branch", 2)
    if _symbolic_ref(repo, wave_ref) or _symbolic_ref(repo, target_ref):
        raise _Refusal("symbolic_branch_ref")
    wave_tip = _commit(repo, wave_ref)
    if wave_tip is None:
        raise _Refusal("wave_ref_missing", wave=args.wave)
    target_tip = _commit(repo, target_ref)
    if target_tip is None:
        raise _Refusal("target_branch_missing", target_branch=target)

    already_landed = _is_ancestor(repo, wave_tip, target_tip)
    if not already_landed and not _is_ancestor(repo, target_tip, wave_tip):
        raise _Refusal("target_not_fast_forward", wave_tip=wave_tip, target_before_sha=target_tip)
    applied = args.apply and not already_landed
    if applied:
        if _symbolic_ref(repo, "HEAD") == target_ref:
            _git(repo, "merge", "--ff-only", "--no-autostash", "--no-overwrite-ignore", wave_tip, reason="merge_failed")
        else:
            _update_unchecked_branch(repo, target_ref, wave_tip, target_tip)
    return {
        "ok": True,
        "wave": args.wave,
        "wave_tip": wave_tip,
        "target_branch": target,
        "target_before_sha": target_tip,
        "target_after_sha": wave_tip if applied else target_tip,
        "already_landed": already_landed,
        "dry_run": not args.apply,
        "applied": applied,
    }


def add_subcommands(parser: argparse.ArgumentParser) -> None:
    verbs = parser.add_subparsers(dest="wave_command", required=True)
    launch = verbs.add_parser("launch", help="Publish wave inputs and render a supervisor unit.")
    launch.add_argument("--manifest", type=Path, required=True)
    launch.add_argument("--remote", required=True)
    launch.add_argument("--host-repo", help="Absolute repository path on the supervisor host.")
    launch.add_argument("--host-python", help="Absolute Python interpreter path on the supervisor host.")
    launch.add_argument("--width", type=int, default=4)
    launch.add_argument("--launcher", type=Path)
    launch.set_defaults(wave_handler=_launch)

    status = verbs.add_parser("status", help="Read locally collected wave state.")
    status.set_defaults(wave_handler=_status)

    collect = verbs.add_parser("collect", help="Fetch a wave and replay its journal on the host.")
    collect.add_argument("--remote", required=True)
    collect.add_argument("--task-ref")
    collect.add_argument("--dry-run", action="store_true", help="Inspect remote refs without fetching or projecting.")
    collect.set_defaults(wave_handler=_collect)

    land = verbs.add_parser("land", help="Fast-forward a local branch to a collected wave.", allow_abbrev=False)
    land.add_argument("--target-branch", default="main")
    land.add_argument("--apply", action="store_true", help="Apply the local fast-forward.")
    land.set_defaults(wave_handler=_land)
    for verb in (launch, status, collect, land):
        verb.add_argument("--repo", type=Path)
        verb.add_argument("--json", dest="json_output", action="store_true", help="Emit compact JSON.")
    for verb in (status, collect, land):
        verb.add_argument("--wave", required=True)
    for verb in (status, collect):
        verb.add_argument("--store-path", type=Path, required=True)


def dispatch(args: argparse.Namespace, *, default_repo: Path | None = None) -> int:
    # Canon v0.27.1 [AGT-15] (The Art of UNIX Programming, ch. 11 and The UNIX
    # Programming Environment, ch. 6) and [AGT-21] (The UNIX Programming
    # Environment, ch. 5). Receipts and diagnostics use separate streams.
    exit_code = 1
    overrides: dict[str, str | None] = dict.fromkeys(os.environ.keys() - _checkout_git_env().keys())
    if args.wave_command == "land":
        overrides["GIT_NO_LAZY_FETCH"] = "1"
        overrides["GIT_ALLOW_PROTOCOL"] = ""
    try:
        repo = (args.repo or default_repo or Path.cwd()).expanduser().resolve()
        if args.wave_command != "launch":
            wave_journal.validate_wave_id(args.wave)
        with _temporary_env(overrides):
            result = args.wave_handler(repo, args)
        if result.get("reason") in {"invalid_wave_spec", "pinned_base_mismatch", "spec_too_large"}:
            exit_code = 2
        elif result.get("reason") == "remote_unreachable":
            exit_code = 4
    except _Refusal as exc:
        result, exit_code = exc.receipt, exc.exit_code
    except wave_compiler.WaveCompileError as exc:
        result, exit_code = {"ok": False, "reason": exc.reason, "problems": exc.problems}, 2
    except (wave_journal.JournalError, wave_transport._GitError) as exc:
        result = {"ok": False, "reason": exc.reason}
        if exc.reason == "invalid_wave_id":
            exit_code = 2
    except subprocess.TimeoutExpired:
        result = {"ok": False, "reason": "git_timeout"}
    except (OSError, ValueError, subprocess.SubprocessError) as exc:
        result = {"ok": False, "reason": "wave_command_failed", "detail": str(exc)}

    print(json.dumps(result, sort_keys=True, indent=None if args.json_output else 2))
    if result["ok"]:
        return 0
    print(f"wave {args.wave_command} failed ({result['reason']})", file=sys.stderr)
    return exit_code


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="wave", description="Operate a VM-resident wave from the host.")
    add_subcommands(parser)
    return dispatch(parser.parse_args(argv))


if __name__ == "__main__":
    raise SystemExit(main())
