#!/usr/bin/env python3
"""Host-side current-workspace release writer and scratch reclaimer driver.

The writer owns idle/landed proof and release records. The installed VM service
owns remote deletion. The same reclaimer checks local diagnostic scratch.
"""

from __future__ import annotations

import argparse
import json
import os
import re
import shlex
import subprocess
import sys
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path

DEFAULT_WRITER_TIMEOUT = 900
DF = "df -B1 --output=avail /"
STATUS = "python3 -I ~/.local/lib/workbay/workbay_vm_reclaim.py status --json"
START = "systemctl --user start workbay-vm-reclaim.service"
LOCAL_RECLAIMER = Path(__file__).resolve().parent / "vm/workbay_vm_reclaim.py"


class StepFailure(Exception):
    def __init__(self, step, detail, *, next_command=None):
        self.step = step
        self.next_command = next_command
        super().__init__(f"{step}: {' '.join(str(detail).split())}")


def run_step(runner, step, argv, *, timeout=120, cwd=None, writer_receipt=False):
    try:
        result = runner(argv, capture_output=True, text=True, check=False, timeout=timeout, cwd=cwd)
    except (subprocess.TimeoutExpired, TimeoutError) as exc:
        raise StepFailure(step, "timeout") from exc
    except OSError as exc:
        raise StepFailure(step, str(exc)) from exc
    if writer_receipt and result.returncode == 1:
        # cli.py emits the complete receipt on an apply with no progress.
        # Nothing else may turn a failed command into a successful step.
        try:
            receipt = json.loads(result.stdout)
        except (ValueError, TypeError):
            receipt = None
        if isinstance(receipt, dict) and isinstance(receipt.get("summary"), dict):
            return result.stdout
    if result.returncode != 0:
        detail = (result.stderr or result.stdout or "no diagnostic").strip()
        if writer_receipt and result.returncode == 2 and "unrecognized arguments: --timeout-seconds" in detail:
            raise StepFailure(step, "the installed orchestrator is too old and must be updated.",
                              next_command="update mcp-workbay-orchestrator and retry")
        raise StepFailure(step, f"exit {result.returncode}: {detail}")
    return result.stdout


def resolve_host(workspace, *, runner=subprocess.run):
    """Reuse remote_agent.sh's host precedence, common root and literal grammar.

    File values are never evaluated. As in _remote_gate_env_load, the last valid
    REMOTE_GATE_HOST assignment wins; WORKBAY_REMOTE_GATE_HOST is env-only.
    """
    host = os.environ.get("WORKBAY_REMOTE_GATE_HOST", "")
    if host:
        return host
    common = run_step(runner, "host-config", ["git", "rev-parse", "--path-format=absolute",
                                             "--git-common-dir"], timeout=10, cwd=workspace).strip()
    if not common or not Path(common).is_absolute():
        raise StepFailure("host-config", "git common directory is unavailable")
    config = Path(common).parent / ".workbay/remote-gate.env"
    try:
        lines = config.read_text(encoding="utf-8").splitlines() if config.is_file() else []
    except (OSError, UnicodeError) as exc:
        raise StepFailure("host-config", str(exc)) from exc
    for line in lines:
        line = line.lstrip(" \t")
        line = re.sub(r"^export[ \t]+", "", line)
        if not line.startswith("REMOTE_GATE_HOST="):
            continue
        raw = line.partition("=")[2]
        if raw.startswith("'") and raw.endswith("'") and len(raw) >= 2:
            value = raw[1:-1]
            if "'" in value:
                continue
        elif raw.startswith('"') and raw.endswith('"') and len(raw) >= 2:
            value = raw[1:-1]
            if any(char in value for char in "$`\\"):
                continue
        elif re.fullmatch(r"[A-Za-z0-9@._:/-]*", raw):
            value = raw
        else:
            continue
        host = value
    if not host:
        raise StepFailure("host-config", "host not configured: set WORKBAY_REMOTE_GATE_HOST or "
                          "REMOTE_GATE_HOST in .workbay/remote-gate.env")
    return host


def json_object(text, step):
    try:
        value = json.loads(text)
    except (ValueError, TypeError) as exc:
        raise StepFailure(step, "non-JSON reply") from exc
    if not isinstance(value, dict):
        raise StepFailure(step, "JSON reply must be an object")
    return value


def count(value, step):
    if isinstance(value, list):
        return len(value)
    if type(value) is not int or value < 0:
        raise StepFailure(step, "invalid nonnegative count")
    return value


def hold_rows(value, step):
    if not isinstance(value, list) or any(
        not isinstance(row, dict) or not isinstance(row.get("key"), str)
        or not isinstance(row.get("reason"), str) for row in value
    ):
        raise StepFailure(step, "invalid holds list")
    return value


def free_bytes(text, step):
    lines = text.split()
    if len(lines) != 2 or lines[0] != "Avail" or not lines[1].isdigit():
        raise StepFailure(step, "invalid df available-byte reply")
    return int(lines[1])


def human(value):
    size = float(value)
    for unit in ("B", "KiB", "MiB", "GiB", "TiB", "PiB"):
        if size < 1024 or unit == "PiB":
            return f"{int(size)}B" if unit == "B" else f"{size:.1f}{unit}"
        size /= 1024


def _orchestrator(workspace):
    name = "mcp-workbay-orchestrator"
    program = workspace / ".venv" / "bin" / name
    return str(program) if program.is_file() and os.access(program, os.X_OK) else name


def _writer_selection(task_ref, owner_task_ref, limit, cursor):
    return [arg for flag, value in (("--task-ref", task_ref), ("--owner-task-ref", owner_task_ref),
                                    ("--limit", limit), ("--cursor", cursor))
            if value is not None for arg in (flag, str(value))]


def verdict(workspace, apply, runner, task_ref=None, *, owner_task_ref=None, limit=None, cursor=None,
            writer_timeout_seconds=DEFAULT_WRITER_TIMEOUT):
    started_at = datetime.now(timezone.utc)
    host = resolve_host(workspace, runner=runner)
    # Keep the configured host a single destination, never an SSH option.
    if host.startswith("-") or any(char.isspace() or ord(char) < 32 for char in host):
        raise StepFailure("host-config", "invalid SSH host")
    ssh = ["ssh", "-o", "BatchMode=yes", "-o", "ConnectTimeout=10", "-o", "ServerAliveInterval=30",
           "-o", "ServerAliveCountMax=4", host]
    argv = [_orchestrator(workspace), "--workspace-root", str(workspace), "remote-sandbox-reap", "--json"]
    argv.extend(["--timeout-seconds", str(writer_timeout_seconds).removesuffix(".0")])
    if apply:
        argv.append("--apply")
    argv.extend(_writer_selection(task_ref, owner_task_ref, limit, cursor))
    writer = json_object(run_step(runner, "writer", argv, timeout=writer_timeout_seconds + 60, cwd=workspace,
                                  writer_receipt=True), "writer")
    if writer.get("ok") is not True:
        detail = str(writer.get("error") or "writer did not report ok")
        decision_error = str(writer.get("decision_error") or "")
        if decision_error:
            detail += f": {decision_error}"
        raise StepFailure("writer", detail)
    result = {
        "workspace_root": str(workspace), "mode": "apply" if apply else "dry-run", "writer": writer,
        "partial": writer.get("partial") is True, "next_cursor": writer.get("next_cursor"),
    }
    if "partial_reason" in writer:
        result["partial_reason"] = writer["partial_reason"]
    if result["next_cursor"] is not None and not isinstance(result["next_cursor"], str):
        raise StepFailure("writer", "invalid next_cursor")
    if result["partial"] and "summary" not in writer:
        return result
    summary = writer.get("summary")
    if not isinstance(summary, dict):
        raise StepFailure("writer", "missing summary object")
    holds = list(hold_rows(summary.get("holds", []), "writer"))
    released = count(summary.get("released_to_reclaim", 0), "writer")
    writer_held = count(summary.get("hold_count", len(holds)), "writer")
    before = free_bytes(run_step(runner, "df-before", ssh + [DF]), "df-before")
    if apply:
        # start waits for the Type=oneshot service's job to finish by default.
        # The installed unit has TimeoutStartSec=50min; bound the SSH wait too.
        run_step(runner, "reclaimer-start", ssh + [START], timeout=3060)
    reclaimer = json_object(run_step(runner, "reclaimer-status", ssh + [STATUS]), "reclaimer-status")
    after = free_bytes(run_step(runner, "df-after", ssh + [DF]), "df-after")
    counts = reclaimer.get("counts")
    if not isinstance(counts, dict):
        raise StepFailure("reclaimer-status", "missing counts object")
    hold_counts = {key: count(value, "reclaimer-status") for key, value in counts.items()
                   if key.startswith("hold_") or key == "unclassified"}
    # Current status exposes aggregate counts, not all keys. Preserve that lower
    # bound without double-counting the writer's overlapping workspace holds.
    known = {row["key"] for row in holds}
    for row in hold_rows(reclaimer.get("holds", []), "reclaimer-status"):
        if row["key"] not in known:
            holds.append(row)
            known.add(row["key"])
    held = max(len(holds), writer_held, sum(hold_counts.values()))
    reasons = Counter(row["reason"] for row in holds) if holds else Counter(hold_counts)
    top_reasons = [reason for reason in sorted(reasons, key=lambda key: (-reasons[key], key)) if reasons[reason]][:3]
    last_run = reclaimer.get("last_run") or {}
    if not isinstance(last_run, dict):
        raise StepFailure("reclaimer-status", "stale_last_run" if apply else "invalid last_run object",
                          next_command=shlex.join(ssh + [STATUS]) if apply else None)
    if apply:
        try:
            receipt_start = datetime.fromisoformat(last_run["started_at"].replace("Z", "+00:00"))
            fresh = (receipt_start.tzinfo is not None and receipt_start >= started_at
                     and ("trigger" not in last_run or last_run["trigger"] == "timer"))
        except (KeyError, ValueError, TypeError, AttributeError, OverflowError):
            fresh = False
        if not fresh:
            raise StepFailure("reclaimer-status", "stale_last_run", next_command=shlex.join(ssh + [STATUS]))
    reclaimed = count(last_run.get("reclaimed"), "reclaimer-status") if apply else 0
    freed = count(last_run.get("bytes_freed"), "reclaimer-status") if apply else 0
    local_argv = [sys.executable, "-I", str(LOCAL_RECLAIMER), "idle-host"]
    if apply:
        local_argv.append("--apply")
    host_idle = json_object(run_step(runner, "host-idle-retention", local_argv), "host-idle-retention")
    categories = host_idle.get("categories")
    if not isinstance(categories, dict) or any(not isinstance(row, dict) for row in categories.values()):
        raise StepFailure("host-idle-retention", str(host_idle.get("error") or "missing category totals"))
    if apply:
        reclaimed += sum(count(row.get("reclaimed_count"), "host-idle-retention") for row in categories.values())
        freed += sum(count(row.get("reclaimed_bytes"), "host-idle-retention") for row in categories.values())
    starvation = last_run.get("starved")
    starved = ("yes" if reclaimer.get("health") == "starved" or isinstance(starvation, dict) and starvation
               else "no" if "health" in reclaimer else "unknown")
    return {
        **result,
        "freed_bytes": freed, "df_delta_bytes": after - before, "free_before_bytes": before, "free_after_bytes": after,
        "released": released, "reclaimed": reclaimed, "held": held, "holds": holds,
        "top_reasons": top_reasons, "starved": starved,
        "last_run_age_seconds": reclaimer.get("last_run_age_seconds") if not apply else None,
        "vm_idle_retention": (last_run if apply else reclaimer).get("idle_retention"),
        "host_idle_retention": host_idle,
        "reclaimer": reclaimer,
    }


def main(argv=None, *, runner=None):
    parser = argparse.ArgumentParser(description="Release idle, landed sandboxes for the current workspace "
                                     "and reclaim idle VM and host scratch.")
    parser.add_argument("--workspace-root", type=Path, default=Path.cwd())
    parser.add_argument("--apply", action="store_true",
                        help="write releases, start the VM service, and reclaim host scratch (default: dry run)")
    parser.add_argument("--task-ref", help="task that owns the writer decision receipt (make vm-reap TASK=<ref>)")
    parser.add_argument("--owner-task-ref", help="limit sandbox selection to this owner task")
    parser.add_argument("--limit", type=int, help="maximum sandboxes per page")
    parser.add_argument("--writer-timeout-seconds", type=float, default=DEFAULT_WRITER_TIMEOUT,
                        help="writer budget in seconds (default: %(default)s, maximum: 3000)")
    parser.add_argument("--cursor", help="resume with the previous page's next_cursor")
    parser.add_argument("--json", action="store_true", help="print one JSON object including the original step receipts")
    args = parser.parse_args(argv)
    if not 0 < args.writer_timeout_seconds <= 3000:
        parser.error("--writer-timeout-seconds must be positive and at most 3000")
    if args.limit is not None and args.limit < 1:
        parser.error("--limit must be positive")
    apply = args.apply or os.environ.get("APPLY") == "1"
    try:
        workspace = args.workspace_root.resolve()
        result = verdict(workspace, apply, runner or subprocess.run, args.task_ref,
                         owner_task_ref=args.owner_task_ref, limit=args.limit, cursor=args.cursor,
                         writer_timeout_seconds=args.writer_timeout_seconds)
    except StepFailure as exc:
        next_command = exc.next_command or f"make vm-reap TASK={shlex.quote(args.task_ref) if args.task_ref else '<task-ref>'}"
        if args.json:
            print(json.dumps({"ok": False, "step": exc.step, "error": str(exc), "next": next_command}))
        print(f"vm-reap failed step={exc} next={next_command}", file=sys.stderr)
        return 2
    page = ""
    if result["partial"]:
        reason = result.get("partial_reason") or "unknown"
        page = (f" partial=true next_cursor={shlex.quote(result['next_cursor'] or '')}"
                f" partial_reason={shlex.quote(str(reason))}")
    if result["partial"] and "summary" not in result["writer"]:
        if not result["next_cursor"] or result["next_cursor"] == args.cursor:
            hint = "check the writer deadline and retry with --writer-timeout-seconds 3000"
            result.update(ok=False, step="writer", error="nothing was judged", next=hint)
            print(f"vm-reap mode={result['mode']}{page} nothing was judged next={hint}", file=sys.stderr)
            if args.json:
                print(json.dumps(result, sort_keys=True))
            return 2
        if args.json:
            print(json.dumps(result, sort_keys=True))
        else:
            print(f"vm-reap mode={result['mode']}{page}")
        return 0
    if result["host_idle_retention"].get("errors"):
        rc = 2
        for failure in result["host_idle_retention"]["errors"]:
            print(f"host idle retention failed for {failure['path']}: {failure['reason']}", file=sys.stderr)
    elif result["partial"]:
        rc = 0
    elif apply:
        rc = 0 if result["reclaimed"] >= 1 or result["freed_bytes"] > 0 else 3
    else:
        rc = 3 if result["starved"] == "yes" else 0
    if rc:
        # Dry-run writer output names the held keys, reasons and owners without
        # starting the service. Keep the selected workspace and task explicit.
        inspect = [_orchestrator(workspace), "--workspace-root", result["workspace_root"],
                   "remote-sandbox-reap", "--json"]
        inspect.extend(_writer_selection(args.task_ref, args.owner_task_ref, args.limit, args.cursor))
        result["next"] = shlex.join(inspect)
    if args.json:
        print(json.dumps(result, sort_keys=True))
    else:
        delta = result["df_delta_bytes"]
        age = f" last_run_age_seconds={result['last_run_age_seconds']}" if not apply else ""
        next_step = f" next={result['next']}" if rc else ""
        print(f"vm-reap freed={human(result['freed_bytes'])} "
              f"df_delta={'+' if delta >= 0 else '-'}{human(abs(delta))} free_before={human(result['free_before_bytes'])} "
              f"free_after={human(result['free_after_bytes'])} released={result['released']} "
              f"reclaimed={result['reclaimed']} held={result['held']}({','.join(result['top_reasons'])}) "
              f"starved={result['starved']} mode={result['mode']}{age}{page}{next_step}")
        for row in result["holds"][:20]:
            print(f"held {row['key']} {row['reason']} owner={row.get('owner') or 'unknown'}")
        for report in (result["vm_idle_retention"], result["host_idle_retention"]):
            for name, totals in sorted((report or {}).get("categories", {}).items()):
                print(f"{name} candidates={totals['candidate_count']} ({human(totals['candidate_bytes'])}) "
                      f"reclaimed={totals['reclaimed_count']} ({human(totals['reclaimed_bytes'])})")
    return rc


if __name__ == "__main__":
    sys.exit(main())
