"""Host-side Git transport and status helpers for VM-resident waves.

The host publishes one immutable input commit with the requested base in an
atomic push. Pull only updates the journal and wave remote-tracking refs, then
imports the journal into the host-local SQLite store.
"""

from __future__ import annotations

import argparse
import json
import os
import re
import sqlite3
import subprocess
import sys
from pathlib import Path
from typing import Any

from . import wave_journal, wave_scheduler
from .grok_lane_config import resolve_commit_author_identity
from .wave_supervisor import _InvalidOperatorWidthBound, _operator_width_bound

_GIT_TIMEOUT_SECONDS = 300
_PUSH_TIMEOUT_SECONDS = 180  # Includes the synchronous pre-push hook.
_MAX_PUSH_DETAIL = 2000
_TERMINAL_ESCAPE = re.compile(
    r"(?:\x1b\[|\x9b)[0-?]*[ -/]*[@-~]"  # CSI
    r"|(?:\x1b\]|\x9d)[^\r\n]*?(?:\x07|\x1b\\|\x9c)"  # OSC
    r"|(?P<open_osc>\x1b\]|\x9d)[^\r\n]*"  # No terminator on this line.
    r"|\x1b[ -/]*[0-~]"
)
_URL_USERINFO = re.compile(r"""://[^\s"']*""")
_MAX_SPEC_BYTES = 1024 * 1024
_DEFAULT_UNIT_WIDTH = 4
_DEFAULT_UNIT_ATTEMPT_BUDGET = 2
_MAX_UNIT_ATTEMPT_BUDGET = 5
_STATE_NAMES = frozenset({"pending", "running", "collected", "gated", "integrated", "failed", "parked"})
_KIND_TO_STATE = {
    "lane_pending": "pending",
    "lane_running": "running",
    "lane_collected": "collected",
    "lane_gated": "gated",
    "lane_integrated": "integrated",
    "lane_failed": "failed",
    "lane_parked": "parked",
    "lane.pending": "pending",
    "lane.admission_deferred": "pending",
    "lane.running": "running",
    "lane.submitted": "running",
    "lane.collected": "collected",
    "lane.gated": "gated",
    "lane.integrated": "integrated",
    "lane.failed": "failed",
    "lane.parked": "parked",
}
_INTEGRATION_SUBJECT = re.compile(r"^(?:integrate|merge)\s+(?:lane\s+)?([A-Za-z0-9._-]+)$", re.IGNORECASE)


class _GitError(RuntimeError):
    def __init__(self, reason: str, stderr: str = "") -> None:
        self.reason = reason
        self.stderr = stderr
        super().__init__(reason)


def _run_git(
    repo: str | os.PathLike[str],
    *args: str,
    input_data: bytes | None = None,
    env: dict[str, str] | None = None,
    timeout: int = _GIT_TIMEOUT_SECONDS,
) -> subprocess.CompletedProcess[bytes]:
    try:
        return subprocess.run(
            ["git", "-C", os.fspath(repo), *args],
            input=input_data,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            timeout=timeout,
            check=False,
            env=env,
        )
    except subprocess.TimeoutExpired as exc:
        raise _GitError("git_timeout") from exc
    except OSError as exc:
        raise _GitError("git_unavailable") from exc


def _checked_git(
    repo: str | os.PathLike[str],
    *args: str,
    input_data: bytes | None = None,
    env: dict[str, str] | None = None,
) -> bytes:
    result = _run_git(repo, *args, input_data=input_data, env=env)
    if result.returncode != 0:
        detail = result.stderr.decode("utf-8", errors="replace").strip()
        raise _GitError("git_command_failed", detail)
    return result.stdout


def _input_ref(wave: str) -> str:
    return f"refs/workbay/wave-inputs/{wave_journal.validate_wave_id(wave)}"


def _base_ref(wave: str) -> str:
    return f"refs/workbay/wave-bases/{wave_journal.validate_wave_id(wave)}"


def _validate_spec(wave: str, raw: bytes) -> tuple[dict[str, Any] | None, list[dict[str, object]]]:
    try:
        document = json.loads(raw.decode("utf-8"))
        if not isinstance(document, dict):
            return None, [{"type": "invalid_document"}]
        if document.get("wave") != wave:
            return None, [{"type": "wave_mismatch", "expected": wave, "actual": document.get("wave")}]
        _operator_width_bound(document)
        problems = wave_scheduler.validate(document)
    except _InvalidOperatorWidthBound:
        return None, [{"type": "invalid_width_bound"}]
    except (UnicodeDecodeError, json.JSONDecodeError, TypeError, ValueError) as exc:
        return None, [{"type": "invalid_document", "detail": str(exc)}]
    return document, problems


def _make_inputs_commit(repo: str | os.PathLike[str], wave: str, raw: bytes) -> str:
    blob = _checked_git(repo, "hash-object", "-w", "--stdin", input_data=raw).decode("ascii").strip()
    tree_input = f"100644 blob {blob}\twave.json\n".encode("ascii")
    tree = _checked_git(repo, "mktree", input_data=tree_input).decode("ascii").strip()
    author_name, author_email = resolve_commit_author_identity("workbay-wave-inputs", "wave-inputs@workbay.invalid")
    env = os.environ.copy()
    env.update(
        {
            "GIT_AUTHOR_NAME": author_name,
            "GIT_AUTHOR_EMAIL": author_email,
            "GIT_AUTHOR_DATE": "2000-01-01T00:00:00Z",
            "GIT_COMMITTER_NAME": author_name,
            "GIT_COMMITTER_EMAIL": author_email,
            "GIT_COMMITTER_DATE": "2000-01-01T00:00:00Z",
        }
    )
    commit = _checked_git(repo, "commit-tree", tree, "-m", f"workbay wave inputs {wave}", env=env)
    return commit.decode("ascii").strip()


def _publication_state(
    repo: str | os.PathLike[str], remote: str, inputs_ref: str, inputs_oid: str, base_ref: str, base_oid: str
) -> str | None:
    """Read both refs in one advertisement. Only an absent pair permits creation."""
    try:
        output = _checked_git(repo, "ls-remote", "--refs", "--", remote, inputs_ref, base_ref)
    except _GitError:
        return "remote_unreachable"
    refs = {}
    for line in output.decode("utf-8", errors="replace").splitlines():
        oid, _, ref = line.partition("\t")
        refs[ref] = oid
    if inputs_ref in refs and refs[inputs_ref] != inputs_oid:
        return "wave_inputs_conflict"
    if base_ref in refs and refs[base_ref] != base_oid:
        return "wave_base_conflict"
    if inputs_ref in refs:
        return "already_pushed" if base_ref in refs else "wave_base_missing"
    return "wave_inputs_missing" if base_ref in refs else None


def _save_local_refs(repo: str | os.PathLike[str], wave: str, inputs_oid: str, base_oid: str) -> None:
    commands = (
        f"start\nupdate {_input_ref(wave)} {inputs_oid}\nupdate {_base_ref(wave)} {base_oid}\nprepare\ncommit\n"
    ).encode("ascii")
    _checked_git(repo, "update-ref", "--stdin", input_data=commands)


def _mask_userinfo(match: re.Match[str]) -> str:
    # Consume the whole token once, even when it contains many :// and no @.
    _, separator, host = match.group().rpartition("@")
    return "://***@" + host if separator else match.group()


def _push_detail(stderr: bytes) -> str:
    # Preserve unmatched OSC openers so we can discard even the text before them.
    # Removing just the suffix could hide the @ needed to redact a password.
    text = _TERMINAL_ESCAPE.sub(r"\g<open_osc>", stderr.decode("utf-8", errors="replace"))
    refusals = []
    in_block = False
    for line in text.split("\n"):
        if "\x1b]" in line or "\x9d" in line:
            in_block = False
            continue
        in_block = line.startswith("BLOCKED: ") or (in_block and line.startswith(" "))
        if in_block:
            refusals.append("".join(char for char in line if char.isprintable()))
    text = "\n".join(refusals).rstrip()
    # Redact before truncating, since the cutoff may fall inside a password.
    text = _URL_USERINFO.sub(_mask_userinfo, text)
    if len(text) > _MAX_PUSH_DETAIL:
        return text[: _MAX_PUSH_DETAIL - 1] + "…"
    return text


def push(
    repo: str | os.PathLike[str],
    wave: str,
    spec_path: str | os.PathLike[str],
    *,
    remote: str,
    base: str,
) -> dict[str, Any]:
    """Publish validated wave inputs and the requested base in one atomic push."""
    try:
        wave_journal.validate_wave_id(wave)
    except wave_journal.JournalError:
        return {"ok": False, "reason": "invalid_wave_id"}
    try:
        with Path(spec_path).open("rb") as stream:
            raw = stream.read(_MAX_SPEC_BYTES + 1)
    except OSError:
        return {"ok": False, "reason": "spec_unreadable", "wave": wave}
    if len(raw) > _MAX_SPEC_BYTES:
        return {"ok": False, "reason": "spec_too_large", "wave": wave}
    _document, problems = _validate_spec(wave, raw)
    if problems:
        return {"ok": False, "reason": "invalid_wave_spec", "wave": wave, "problems": problems}
    try:
        base_oid = (
            _checked_git(repo, "rev-parse", "--verify", "--end-of-options", f"{base}^{{commit}}")
            .decode("ascii")
            .strip()
        )
        if _document is not None and "base_sha" in _document and _document["base_sha"] != base_oid:
            return {"ok": False, "reason": "pinned_base_mismatch", "wave": wave}
        inputs_oid = _make_inputs_commit(repo, wave, raw)
        inputs_ref = _input_ref(wave)
    except _GitError as exc:
        return {"ok": False, "reason": exc.reason, "wave": wave}

    base_destination = f"refs/heads/wave-base/{wave}"

    def publication_state() -> str | None:
        return _publication_state(repo, remote, inputs_ref, inputs_oid, base_destination, base_oid)

    state = publication_state()
    if state is None:
        try:
            result = _run_git(
                repo,
                "push",
                "--atomic",
                "--porcelain",
                f"--force-with-lease={base_destination}:",
                f"--force-with-lease={inputs_ref}:",
                "--",
                remote,
                f"{base_oid}:{base_destination}",
                f"{inputs_oid}:{inputs_ref}",
                timeout=_PUSH_TIMEOUT_SECONDS,
            )
        except _GitError as exc:
            if exc.reason != "git_timeout":
                return {"ok": False, "reason": "remote_unreachable", "wave": wave}
            # The server may have committed both refs before the response was lost.
            state = publication_state() or "git_timeout"
        else:
            state = "pushed" if result.returncode == 0 else publication_state() or "push_failed"
            if state == "push_failed" and (detail := _push_detail(result.stderr)):
                return {"ok": False, "reason": state, "wave": wave, "detail": detail}

    if state not in {"pushed", "already_pushed"}:
        return {"ok": False, "reason": state, "wave": wave}
    try:
        _save_local_refs(repo, wave, inputs_oid, base_oid)
    except _GitError:
        return {"ok": False, "reason": "local_ref_failed", "wave": wave, "published": True}
    if state == "already_pushed":
        return {"ok": True, "reason": state, "wave": wave}
    return {"ok": True, "reason": state, "wave": wave, "inputs": inputs_oid, "base": base_oid}


def pull(
    repo: str | os.PathLike[str],
    wave: str,
    *,
    remote: str,
    store_path: str | os.PathLike[str],
) -> dict[str, Any]:
    """Atomically fetch only this wave's refs, then import its journal."""
    try:
        wave_journal.validate_wave_id(wave)
    except wave_journal.JournalError:
        return {"ok": False, "reason": "invalid_wave_id"}
    remote_branch = f"refs/remotes/{remote}/wave/{wave}"
    try:
        remote_check = _run_git(repo, "check-ref-format", remote_branch)
    except _GitError as exc:
        return {"ok": False, "reason": exc.reason}
    if remote_check.returncode != 0:
        return {"ok": False, "reason": "invalid_remote"}
    journal_spec = wave_journal.fetch_refspec(wave)
    branch_spec = f"+refs/heads/wave/{wave}:{remote_branch}"
    try:
        fetched = _run_git(
            repo,
            "fetch",
            "--atomic",
            "--no-tags",
            "--no-write-fetch-head",
            "--",
            remote,
            journal_spec,
            branch_spec,
        )
    except _GitError:
        return {"ok": False, "reason": "remote_unreachable"}
    if fetched.returncode != 0:
        return {"ok": False, "reason": "remote_unreachable"}
    try:
        return wave_journal.import_journal(repo, wave, store_path)
    except (wave_journal.JournalError, OSError, sqlite3.Error) as exc:
        reason = exc.reason if isinstance(exc, wave_journal.JournalError) else "journal_import_failed"
        return {"ok": False, "reason": reason}


def _fold_lane_states(events: list[dict[str, Any]]) -> tuple[dict[str, str], dict[str, str]]:
    """Fold lane state events in journal order; ignore events for other purposes."""
    states: dict[str, str] = {}
    parked: dict[str, str] = {}
    for event in events:
        kind = event.get("kind")
        fields = event.get("fields")
        if not isinstance(fields, dict):
            continue
        if kind == "lane.gated" and fields.get("ok") is not True:
            continue
        if kind == "lane.collected" and fields.get("lost") is True:
            continue
        lane_id = fields.get("lane_id", fields.get("lane"))
        if not isinstance(lane_id, str) or not lane_id:
            continue
        if kind == "lane.admission_deferred":
            states.setdefault(lane_id, "pending")
            continue
        is_state_kind = isinstance(kind, str) and kind in {
            "lane_state",
            "lane.state",
            "lane_transition",
            "lane.transition",
        }
        state = fields.get("state") if is_state_kind else None
        if state is None and isinstance(kind, str):
            state = _KIND_TO_STATE.get(kind)
        if not isinstance(state, str) or state not in _STATE_NAMES:
            continue
        states[lane_id] = state
        if state == "parked":
            reason = fields.get("reason")
            parked[lane_id] = reason if isinstance(reason, str) and reason else "unspecified"
        else:
            parked.pop(lane_id, None)
    return states, parked


def _read_stored_events(
    store_path: str | os.PathLike[str],
    wave: str,
    *,
    repo: str | os.PathLike[str] | None = None,
) -> list[dict[str, Any]]:
    path = Path(store_path).expanduser().resolve()
    if not path.is_file():
        raise _GitError("journal_store_missing")
    try:
        with wave_journal.open_journal_store(path, repo=repo) as conn:
            rows = conn.execute("SELECT payload FROM journal_events WHERE wave = ? ORDER BY rowid", (wave,)).fetchall()
    except wave_journal.JournalStoreIdentityError as exc:
        raise _GitError(exc.reason) from exc
    except (OSError, sqlite3.Error) as exc:
        raise _GitError("journal_store_read_failed") from exc
    events: list[dict[str, Any]] = []
    for (payload,) in rows:
        try:
            event = json.loads(payload)
        except (TypeError, json.JSONDecodeError):
            continue
        if isinstance(event, dict):
            events.append(event)
    return events


def _wave_branch(repo: str | os.PathLike[str], wave: str) -> str | None:
    refs = _checked_git(repo, "for-each-ref", "--format=%(refname)", "refs/remotes/").decode("utf-8", errors="replace")
    suffix = f"/wave/{wave}"
    matches = sorted(ref for ref in refs.splitlines() if ref.startswith("refs/remotes/") and ref.endswith(suffix))
    if matches:
        return matches[0]
    local = f"refs/heads/wave/{wave}"
    result = _run_git(repo, "rev-parse", "--verify", "--quiet", local)
    return local if result.returncode == 0 else None


def _integration_entries(repo: str | os.PathLike[str], wave: str) -> list[dict[str, str | None]]:
    branch = _wave_branch(repo, wave)
    if branch is None:
        return []
    base = _base_ref(wave)
    base_result = _run_git(repo, "rev-parse", "--verify", "--quiet", base)
    revision = f"{base}..{branch}" if base_result.returncode == 0 else branch
    commits = _checked_git(repo, "rev-list", "--first-parent", "--reverse", revision).decode().splitlines()
    entries: list[dict[str, str | None]] = []
    for commit in commits:
        subject = _checked_git(repo, "show", "-s", "--format=%s", commit).decode("utf-8", errors="replace").strip()
        match = _INTEGRATION_SUBJECT.fullmatch(subject)
        entries.append({"lane_id": match.group(1) if match else None, "commit": commit, "subject": subject})
    return entries


def status(repo: str | os.PathLike[str], wave: str, *, store_path: str | os.PathLike[str]) -> dict[str, Any]:
    """Report folded lane states, integration commits, and current parked reasons."""
    try:
        wave_journal.validate_wave_id(wave)
    except wave_journal.JournalError:
        return {"ok": False, "reason": "invalid_wave_id"}
    try:
        spec_raw = _checked_git(repo, "show", f"{_input_ref(wave)}:wave.json")
    except _GitError:
        return {"ok": False, "reason": "wave_inputs_missing", "wave": wave}
    _document, problems = _validate_spec(wave, spec_raw)
    if problems:
        return {"ok": False, "reason": "invalid_wave_spec", "wave": wave, "problems": problems}
    try:
        events = _read_stored_events(store_path, wave, repo=repo)
        integration_order = _integration_entries(repo, wave)
    except _GitError as exc:
        return {"ok": False, "reason": exc.reason, "wave": wave}
    states, parked = _fold_lane_states(events)
    lane_ids = _document.get("lanes", {}) if isinstance(_document, dict) else {}
    states = {lane_id: states.get(lane_id, "pending") for lane_id in sorted(lane_ids)}
    parked = {lane_id: reason for lane_id, reason in parked.items() if lane_id in lane_ids}
    return {
        "ok": True,
        "wave": wave,
        "states": states,
        "integration_order": integration_order,
        "parked": parked,
    }


def _systemd_arg(value: str) -> str:
    if "\x00" in value or "\n" in value or "\r" in value:
        raise ValueError("unit arguments cannot contain line breaks or NUL")
    escaped = value.replace("\\", "\\\\").replace('"', '\\"').replace("%", "%%").replace("$", "$$")
    return f'"{escaped}"'


def render_unit(
    wave: str,
    *,
    repo: str,
    python: str,
    width: int = _DEFAULT_UNIT_WIDTH,
    attempt_budget: int = _DEFAULT_UNIT_ATTEMPT_BUDGET,
) -> str:
    """Render an operator-installable systemd user service for a wave."""
    wave_journal.validate_wave_id(wave)
    width_bound = _operator_width_bound()
    if type(width) is not int or width < 1:
        raise ValueError("width must be a positive integer")
    if width_bound is not None and width > width_bound:
        raise ValueError(f"width must not exceed configured maximum of {width_bound}")
    if type(attempt_budget) is not int or not 1 <= attempt_budget <= _MAX_UNIT_ATTEMPT_BUDGET:
        raise ValueError("attempt budget must be between 1 and 5")
    executable = _systemd_arg(python)
    repository = _systemd_arg(repo)
    wave_arg = _systemd_arg(wave)
    width_arg = _systemd_arg(str(width))
    attempt_budget_arg = _systemd_arg(str(attempt_budget))
    return (
        f"[Unit]\nDescription=Workbay wave supervisor {wave}\nAfter=network-online.target\n\n"
        "[Service]\nType=simple\n"
        f"ExecStart={executable} -m workbay_orchestrator_mcp.orchestration.wave_supervisor run "
        f"--wave {wave_arg} --repo {repository} --width {width_arg} --attempt-budget {attempt_budget_arg}\n"
        "Restart=on-failure\nRestartPreventExitStatus=2 3\nRestartSec=30\n"
        "KillSignal=SIGTERM\nTimeoutStopSec=120\n\n"
        "[Install]\nWantedBy=default.target\n"
    )


def _print_json(result: dict[str, Any]) -> None:
    print(json.dumps(result, sort_keys=True, ensure_ascii=False))


def _render_status_text(result: dict[str, Any]) -> str:
    lines = [f"wave: {result['wave']}", "states:"]
    lines.extend(f"  {lane}: {state}" for lane, state in result["states"].items())
    lines.append("integration order:")
    for index, entry in enumerate(result["integration_order"], start=1):
        label = entry["lane_id"] or entry["subject"]
        lines.append(f"  {index}. {label} ({entry['commit'][:12]})")
    lines.append("parked:")
    lines.extend(f"  {lane}: {reason}" for lane, reason in result["parked"].items())
    return "\n".join(lines)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="wave_transport")
    commands = parser.add_subparsers(dest="command", required=True)

    push_parser = commands.add_parser("push", help="publish validated wave inputs")
    push_parser.add_argument("repo")
    push_parser.add_argument("wave")
    push_parser.add_argument("spec_path")
    push_parser.add_argument("--remote", required=True)
    push_parser.add_argument("--base", required=True)

    pull_parser = commands.add_parser("pull", help="fetch a wave and import its journal")
    pull_parser.add_argument("repo")
    pull_parser.add_argument("wave")
    pull_parser.add_argument("--remote", required=True)
    pull_parser.add_argument("--store-path", required=True)

    status_parser = commands.add_parser("status", help="print imported wave status")
    status_parser.add_argument("repo")
    status_parser.add_argument("wave")
    status_parser.add_argument("--store-path", required=True)
    status_parser.add_argument("--json", action="store_true")

    unit_parser = commands.add_parser("unit", help="render a systemd user service")
    unit_parser.add_argument("wave")
    unit_parser.add_argument("--repo", required=True)
    unit_parser.add_argument("--python", default=sys.executable)
    unit_parser.add_argument("--width", type=int, default=_DEFAULT_UNIT_WIDTH)
    unit_parser.add_argument("--attempt-budget", type=int, default=_DEFAULT_UNIT_ATTEMPT_BUDGET)

    args = parser.parse_args(argv)
    if args.command == "push":
        result = push(args.repo, args.wave, args.spec_path, remote=args.remote, base=args.base)
    elif args.command == "pull":
        result = pull(args.repo, args.wave, remote=args.remote, store_path=args.store_path)
    elif args.command == "status":
        result = status(args.repo, args.wave, store_path=args.store_path)
        if result.get("ok") and not args.json:
            print(_render_status_text(result))
            return 0
    else:
        try:
            print(
                render_unit(
                    args.wave,
                    repo=args.repo,
                    python=args.python,
                    width=args.width,
                    attempt_budget=args.attempt_budget,
                ),
                end="",
            )
            return 0
        except (ValueError, wave_journal.JournalError):
            return 2

    _print_json(result)
    if result.get("ok") is True:
        return 0
    return 4 if result.get("reason") == "remote_unreachable" else 2


if __name__ == "__main__":
    raise SystemExit(main())
