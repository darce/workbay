"""The ``workbay lane`` front-door noun plugin for ``mcp-workbay-orchestrator``.

Verbs:
  status        -> ``api.lane_status(task_ref, limit, byte_cap)``
  list          -> ``manage_worktree_lane(operation="list", ...)``
  inspect       -> one bounded read of the registered lane's VM sandbox
  close         -> ``manage_worktree_lane(operation="close", ...)``
  reclaim-scan  -> ``lane_reclaim_scan.run_lane_reclaim_scan(...)``
  reap          -> ``lane_safe_reap.run_lane_safe_reap(...)``
  plan-dag      -> ``wave_scheduler.plan_dag(...)``
  preflight     -> ``offload_pass_admission.preflight`` (read-only admission probe)
  submit        -> ``offload_pass_admission.submit`` (one CAS step on the receipt row)
  collect       -> ``offload_pass_admission.collect`` (harvest; ``--ack-digest`` acks)

The offload verbs realize ``docs/specs/tla/OffloadPassAdmission.tla`` and emit
``workbay/lane-receipt@1`` receipts (Decision #50707).

All verbs emit one compact JSON object on stdout and exit with
:class:`workbay_protocol.cli_contract.ExitCode`.
"""

from __future__ import annotations

import argparse
import json
import os
import re
import selectors
import shlex
import sqlite3
import subprocess
import sys
import time
from collections.abc import Mapping, Sequence
from contextlib import suppress
from dataclasses import dataclass
from importlib import import_module
from pathlib import Path
from types import MappingProxyType
from typing import TYPE_CHECKING, Any, Literal, NoReturn

from workbay_protocol.cli_contract import (
    ExitCode,
    JsonArgumentParser,
    _internal_envelope,
    emit_json,
    exit_code_for,
    run_json_command,
)
from workbay_protocol.remote_probe import resolve_remote_gate_host
from workbay_protocol.state_layout import resolve_state_layout

from .orchestration import wave_scheduler
from .orchestration.adapters._proc import terminate_process_group
from .orchestration.lane_lifecycle_contracts import lane_key_for_branch
from .orchestration.remote_agent_root import resolve_remote_agent_root

if TYPE_CHECKING:
    from workbay_handoff_mcp.config import RuntimeConfig

SurfaceClass = Literal["query", "action"]

_RUNTIME_IMPORTS = {
    "api": (".api", None),
    "lane_status_module": (".orchestration.lane_status", None),
    "RuntimeConfig": ("workbay_handoff_mcp.config", "RuntimeConfig"),
    "bounded_handoff_read": ("workbay_handoff_mcp.shared_schema", "bounded_handoff_read"),
    "run_lane_reclaim_scan": (".lane_reclaim_scan", "run_lane_reclaim_scan"),
    "run_lane_safe_reap": (".lane_safe_reap", "run_lane_safe_reap"),
    "manage_worktree_lane": (".lanes", "manage_worktree_lane"),
    "offload_pass_admission": (".orchestration.offload_pass_admission", None),
}


def __getattr__(name: str) -> Any:
    if name not in _RUNTIME_IMPORTS:
        raise AttributeError(name)
    module_name, attr = _RUNTIME_IMPORTS[name]
    module = import_module(module_name, __package__)
    return module if attr is None else getattr(module, attr)


def _runtime_hook(name: str) -> Any:
    # Resolve through the module so callers can still replace the existing hooks.
    return getattr(sys.modules[__name__], name)


@dataclass(frozen=True, slots=True)
class LaneVerbSpec:
    """Permission-generator metadata for a ``workbay lane`` verb."""

    noun: str
    verb: str
    surface_class: SurfaceClass
    action_flags: tuple[str, ...] = ()
    description: str = ""
    mediated_safe_prefix: tuple[str, ...] = ()


# Exported table for the Wave 2 permission generator ([SECD-01], [ARCH-13]).
# ``reclaim-scan`` is read-only (query) without ``--lane-id`` nudge; passing
# ``--lane-id`` triggers a nudge (action). ``close``, ``submit`` and ``collect``
# are always actions: ``collect --ack-digest`` performs the irreversible
# sealed -> collected write, so no query wildcard may cover it ([SECD-05]).
LANE_VERB_SPECS: Mapping[str, LaneVerbSpec] = MappingProxyType(
    {
        "status": LaneVerbSpec(
            noun="lane",
            verb="status",
            surface_class="query",
            description="Read-only bounded census snapshot for active lanes.",
        ),
        "list": LaneVerbSpec(
            noun="lane",
            verb="list",
            surface_class="query",
            description="List worktree lanes.",
        ),
        "inspect": LaneVerbSpec(
            noun="lane",
            verb="inspect",
            surface_class="query",
            description="Read bounded Git and log observations from a lane's VM sandbox.",
        ),
        "close": LaneVerbSpec(
            noun="lane",
            verb="close",
            surface_class="action",
            description="Close a worktree lane (terminal status transition).",
        ),
        "reclaim-scan": LaneVerbSpec(
            noun="lane",
            verb="reclaim-scan",
            surface_class="query",
            action_flags=("--lane-id",),
            description="Scan terminal on-disk lanes for reclaim candidates (read-only without --lane-id nudge).",
        ),
        "reap": LaneVerbSpec(
            noun="lane",
            verb="reap",
            surface_class="action",
            description="Preview or reap verified-merged lanes within one task.",
            mediated_safe_prefix=("--merged-only",),
        ),
        "plan-dag": LaneVerbSpec(
            noun="lane",
            verb="plan-dag",
            surface_class="query",
            description="Validate a wave DAG and compute a conflict-free frontier from input files.",
        ),
        "preflight": LaneVerbSpec(
            noun="lane",
            verb="preflight",
            surface_class="query",
            description="Read-only offload admission probe: would a submit reserve this pass now?",
        ),
        "submit": LaneVerbSpec(
            noun="lane",
            verb="submit",
            surface_class="action",
            description="Reserve an offload pass (idempotent per request digest); writes a lane-receipt@1 row.",
        ),
        "collect": LaneVerbSpec(
            noun="lane",
            verb="collect",
            surface_class="action",
            description="Harvest a sealed offload pass receipt; --ack-digest durably acks (sealed -> collected).",
        ),
    }
)

LANE_VERB_SURFACE_CLASS: Mapping[str, SurfaceClass] = MappingProxyType(
    {verb: spec.surface_class for verb, spec in LANE_VERB_SPECS.items()}
)


def verb_surface_class(verb: str, *, nudge: bool = False) -> SurfaceClass:
    """Return the effective surface class for a ``workbay lane`` verb."""
    spec = LANE_VERB_SPECS[verb]
    if nudge and spec.action_flags:
        return "action"
    return spec.surface_class


def _positive_int_arg(raw: str) -> int:
    value = int(raw)
    if value <= 0:
        raise argparse.ArgumentTypeError("must be greater than zero")
    return value


def _nonnegative_int_arg(raw: str) -> int:
    value = int(raw)
    if value < 0:
        raise argparse.ArgumentTypeError("must be zero or greater")
    return value


_INSPECT_TAIL_MAX = 200
_INSPECT_VIEW_BYTES = 8192
_INSPECT_WIRE_BYTES = 6 * 3 * _INSPECT_VIEW_BYTES + 4096
_INSPECT_SSH_TIMEOUT = 12


def _inspect_identity(raw: str) -> str:
    if not raw.strip() or len(raw) > 256 or any(ord(ch) < 32 or ord(ch) == 127 for ch in raw):
        raise argparse.ArgumentTypeError("expected a nonempty identity of at most 256 characters")
    return raw


def _inspect_tail_lines(raw: str) -> int:
    count = int(raw)
    if not 1 <= count <= _INSPECT_TAIL_MAX:
        raise argparse.ArgumentTypeError(f"must be between 1 and {_INSPECT_TAIL_MAX}")
    return count


def _add_common_flags(parser: argparse.ArgumentParser, *, suppress_defaults: bool = False) -> None:
    default_root: Any = argparse.SUPPRESS if suppress_defaults else Path.cwd()
    default_none: Any = argparse.SUPPRESS if suppress_defaults else None
    default_json: Any = argparse.SUPPRESS if suppress_defaults else False
    parser.add_argument(
        "--workspace-root",
        type=Path,
        default=default_root,
        help="Workspace root directory (default: cwd).",
    )
    parser.add_argument(
        "--state-dir",
        type=Path,
        default=default_none,
        help="State directory (default: <workspace-root>/.task-state).",
    )
    parser.add_argument(
        "--exports-dir",
        type=Path,
        default=default_none,
        help="Exports directory (default: <state-dir>/exports).",
    )
    parser.add_argument(
        "--json",
        dest="json_output",
        action="store_true",
        default=default_json,
        help="Emit compact JSON envelope (always on for workbay lane).",
    )


class _SafeJsonArgumentParser(JsonArgumentParser):
    @staticmethod
    def plan_dag_error(message: str) -> NoReturn:
        envelope = {
            "ok": False,
            "source": wave_scheduler._PLAN_SOURCE,
            "error": {"kind": "usage", "message": wave_scheduler._sanitize_diagnostic(message)},
        }
        _write_plan_dag_bytes(wave_scheduler._encode_plan_dag_response(envelope))
        raise SystemExit(int(ExitCode.USAGE))

    def error(self, message: str) -> NoReturn:
        if self.prog == wave_scheduler._PLAN_SOURCE:
            self.plan_dag_error(message)
        super().error(message)


_CSV_FIELD = re.compile(r'"((?:[^"]++|"")*)"|([^",\r\n]*)')


def _active_lane_csv(raw: str) -> list[str]:
    if raw in {"", "\r\n"}:
        return []
    lanes: list[str] = []
    cursor = 0
    while (match := _CSV_FIELD.match(raw, cursor)) is not None:
        quoted, unquoted = match.groups()
        if len(lanes) <= wave_scheduler._MAX_ACTIVE_LANES:
            lanes.append(unquoted if quoted is None else quoted.replace('""', '"'))
        cursor = match.end()
        if cursor == len(raw) or (cursor + 2 == len(raw) and raw.startswith("\r\n", cursor)):
            return lanes
        if raw[cursor] != ",":
            break
        cursor += 1
    raise argparse.ArgumentTypeError("expected one RFC 4180 CSV record")


def _build_parser() -> _SafeJsonArgumentParser:
    parser = _SafeJsonArgumentParser(
        prog="workbay lane",
        description="Manage and inspect WorkBay orchestrator worktree lanes.",
    )
    _add_common_flags(parser, suppress_defaults=False)
    subparsers = parser.add_subparsers(dest="verb", required=True)

    # --- status ---
    status_p = subparsers.add_parser(
        "status",
        help=LANE_VERB_SPECS["status"].description,
    )
    _add_common_flags(status_p, suppress_defaults=True)
    status_p.add_argument("--task-ref", default=None, help="Optional task scope.")
    status_p.add_argument("--limit", type=_positive_int_arg, default=20, help="Max lane rows (default: 20).")
    status_p.add_argument(
        "--byte-cap",
        type=_positive_int_arg,
        default=24_576,
        help="Maximum response bytes (default: 24576).",
    )
    status_p.add_argument(
        "--next-step",
        action="store_true",
        default=False,
        help="Include computed next_step projection for each lane.",
    )

    # --- list ---
    list_p = subparsers.add_parser(
        "list",
        help=LANE_VERB_SPECS["list"].description,
    )
    _add_common_flags(list_p, suppress_defaults=True)
    list_p.add_argument("--task-ref", default=None, help="Optional task scope.")
    list_p.add_argument("--status", default="all", help="Lane status filter (default: all).")
    list_p.add_argument("--limit", type=int, default=100, help="Max lanes to return (default: 100).")
    list_p.add_argument("--offset", type=int, default=0, help="Pagination offset (default: 0).")

    inspect_p = subparsers.add_parser("inspect", help=LANE_VERB_SPECS["inspect"].description)
    _add_common_flags(inspect_p, suppress_defaults=True)
    inspect_p.add_argument("lane_id", type=_inspect_identity)
    inspect_p.add_argument("--task-ref", type=_inspect_identity, help="Disambiguate a lane ID reused across tasks.")
    inspect_p.add_argument("--status", action="store_true", help="Read Git status (default with no views selected).")
    inspect_p.add_argument("--diff", action="store_true", help="Read tracked worktree changes against HEAD.")
    inspect_p.add_argument(
        "--tail", type=_inspect_tail_lines, metavar="N", help=f"Read up to {_INSPECT_TAIL_MAX} run-log lines."
    )

    # --- close ---
    close_p = subparsers.add_parser(
        "close",
        help=LANE_VERB_SPECS["close"].description,
    )
    _add_common_flags(close_p, suppress_defaults=True)
    close_p.add_argument("--lane-id", required=True, help="Lane identifier to close.")
    close_p.add_argument("--status", default="closed", help="Terminal close status (default: closed).")
    close_p.add_argument("--notes", default=None, help="Optional close notes.")
    close_p.add_argument("--task-ref", default=None, help="Optional task scope.")
    close_p.add_argument("--landing-commit-sha", default=None, help="Optional landing commit SHA.")
    close_p.add_argument("--branch-tip-sha", default=None, help="Optional branch tip SHA.")
    close_p.add_argument("--event-id", default=None, help="Optional idempotency event ID.")

    # --- reclaim-scan ---
    reclaim_p = subparsers.add_parser(
        "reclaim-scan",
        help=LANE_VERB_SPECS["reclaim-scan"].description,
    )
    _add_common_flags(reclaim_p, suppress_defaults=True)
    scope = reclaim_p.add_mutually_exclusive_group(required=True)
    scope.add_argument(
        "--task-ref",
        default=None,
        help="Task scope for the reclaim scan (blank/whitespace refused).",
    )
    scope.add_argument(
        "--all-tasks",
        action="store_true",
        default=False,
        help="Explicitly scan terminal lane rows across every task.",
    )
    reclaim_p.add_argument(
        "--lane-id",
        default=None,
        help="When set, also run nudge_reclaim_candidate for this lane after the scan.",
    )
    reclaim_p.add_argument(
        "--limit",
        type=_positive_int_arg,
        default=None,
        help="Evaluate at most N registry rows in this invocation.",
    )
    reclaim_p.add_argument(
        "--offset",
        type=_nonnegative_int_arg,
        default=0,
        help="Skip N registry rows before evaluating this page (default: 0).",
    )

    reap_p = subparsers.add_parser("reap", allow_abbrev=False, help=LANE_VERB_SPECS["reap"].description)
    _add_common_flags(reap_p, suppress_defaults=True)
    reap_p.add_argument("--merged-only", action="store_true", default=False, help="Require verified merge ancestry.")
    reap_p.add_argument("--task-ref", type=str, default=None, help="Required task scope for the reap.")
    reap_p.add_argument("--lane-id", type=str, default=None, help="Limit the reap to one lane within the task.")
    reap_p.add_argument("--apply", action="store_true", default=False, help="Reap eligible lanes (default: dry run).")
    reap_p.add_argument(
        "--integration-ref", type=str, default="main", help="Integration ref to verify (default: main)."
    )
    reap_p.add_argument(
        "--max-lanes", type=_positive_int_arg, default=50, help="Max lane rows to examine (default: 50)."
    )

    plan_p = subparsers.add_parser(
        "plan-dag", prog=wave_scheduler._PLAN_SOURCE, allow_abbrev=False, help=LANE_VERB_SPECS["plan-dag"].description
    )
    plan_p.add_argument("--spec-file", required=True, help="Wave DAG JSON file.")
    plan_p.add_argument("--states-file", help="Optional lane state JSON file.")
    plan_p.add_argument("--active-lanes", default=(), type=_active_lane_csv, help="One CSV record of active lane IDs.")
    plan_p.add_argument("--width", type=int, help="Maximum number of lanes to admit.")
    plan_p.add_argument("--json", action="store_true", help="Emit compact JSON (always on for this verb).")

    # --- preflight / submit / collect (OffloadPassAdmission) ---
    for verb in ("preflight", "submit", "collect"):
        offload_p = subparsers.add_parser(verb, help=LANE_VERB_SPECS[verb].description)
        _add_common_flags(offload_p, suppress_defaults=True)
        offload_p.add_argument("--lane-id", required=True, help="Lane identifier.")
        offload_p.add_argument("--pass-id", required=True, help="Offload pass identifier within the lane.")
        offload_p.add_argument("--task-ref", default=None, help="Disambiguate a lane ID reused across tasks.")
        if verb != "collect":
            offload_p.add_argument(
                "--owner", default=None, help="Submitting owner; must match the lane owner_agent when one is set."
            )
        if verb == "submit":
            offload_p.add_argument(
                "--request-digest", required=True, help="sha256:<hex> of the request; binds the pass_id."
            )
        if verb == "collect":
            offload_p.add_argument(
                "--ack-digest", default=None, help="Durably ack the harvested sealed digest (sealed -> collected)."
            )

    return parser


def _runtime_config(args: argparse.Namespace) -> RuntimeConfig:
    return _runtime_hook("RuntimeConfig").for_repo(
        args.workspace_root,
        state_dir=args.state_dir,
        exports_dir=args.exports_dir,
    )


def _configure_runtime(args: argparse.Namespace) -> RuntimeConfig:
    config = _runtime_config(args)
    _runtime_hook("api").configure_runtime(config)
    return config


# Read the same lane key, marker, rescue binding and run log that remote_agent.sh
# uses. The binding is written for detached jobs and names the exact sandbox and
# marker inodes, so a retained binding must agree with the current generation.
_INSPECT_VM_SCRIPT = r"""
import json
import os
import re
import stat
import subprocess
import sys
from pathlib import Path

limit = int(sys.argv[1])
root, key, status, diff, lines = sys.argv[2:]
root = Path.home() / root
sandbox = root / key
marker = Path('.workbay-lane-sandbox')


def regular_file(path):
    stream = os.fdopen(os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK), 'rb')
    if not stat.S_ISREG(os.fstat(stream.fileno()).st_mode):
        stream.close()
        raise ValueError('expected regular file')
    return stream


def identity(info):
    return [info.st_dev, info.st_ino]


def unavailable(reason):
    return dict(text=None, truncated=False, reason=reason)


def view(raw, truncated):
    return dict(text=raw.decode('utf-8', 'replace'), truncated=truncated)


git_env = dict(PATH=os.defpath, LC_ALL='C', GIT_OPTIONAL_LOCKS='0', GIT_CONFIG_NOSYSTEM='1',
               GIT_CONFIG_GLOBAL='/dev/null', GIT_ATTR_NOSYSTEM='1', GIT_NO_LAZY_FETCH='1')
git = ['git', '--no-pager', '--no-replace-objects', '--git-dir=.git', '--work-tree=.',
       '-c', 'core.fsmonitor=false', '-c', 'core.hooksPath=/dev/null', '-c', 'protocol.allow=never']


def git_config_safe():
    # Validate the plain sandbox Git layout before a command loads local config.
    if Path('.git').is_symlink() or not Path('.git').is_dir() or os.path.lexists('.git/commondir'):
        return False
    with regular_file('.git/config') as stream:
        config = stream.read(limit + 1)
    if len(config) > limit:
        return False
    keys = subprocess.run(
        ['git', 'config', '--file', '-', '--no-includes', '--name-only', '--null', '--list'],
        input=config, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, env=git_env, timeout=2,
    )
    core = {b'core.repositoryformatversion', b'core.filemode', b'core.bare', b'core.logallrefupdates',
            b'core.symlinks', b'core.ignorecase', b'core.precomposeunicode', b'core.autocrlf'}
    return keys.returncode == 0 and all(
        key in core or key.startswith((b'user.', b'advice.', b'commit.'))
        for key in keys.stdout.split(b'\0') if key
    )


def git_view(*args):
    # GNU timeout wraps the VM program and its Git children with a shared deadline.
    with subprocess.Popen([*git, *args], env=git_env, stdin=subprocess.DEVNULL,
                          stdout=subprocess.PIPE, stderr=subprocess.DEVNULL) as proc:
        raw = proc.stdout.read(limit + 1)
        if len(raw) > limit:
            proc.kill()
            return view(raw[:limit], True)
        return view(raw, False) if proc.wait() == 0 else unavailable('git_read_failed')


def tail_view(count):
    try:
        with regular_file('.grok-run.log') as stream:
            offset = max(0, os.fstat(stream.fileno()).st_size - limit)
            stream.seek(offset)
            raw = stream.read(limit)
    except (OSError, ValueError):
        return unavailable('log_unavailable')
    rows = raw.splitlines(keepends=True)
    return view(b''.join(rows[-count:]), offset > 0 and len(rows) <= count)


def inspect():
    try:
        fd = os.open(sandbox, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
        try:
            os.fchdir(fd)
            sandbox_id = identity(os.fstat(fd))
        finally:
            os.close(fd)
        with regular_file(marker) as stream:
            marker_id = identity(os.fstat(stream.fileno()))
            if stream.read(128) != ('lane_key=' + key + '\n').encode():
                return dict(reason='sandbox_unreadable')
    except FileNotFoundError:
        return dict(reason='sandbox_missing')
    except (OSError, ValueError):
        return dict(reason='sandbox_unreadable')

    mode = None
    try:
        with regular_file(root / ('.workbay-rescue-binding-' + key)) as stream:
            raw_binding = stream.read(4097)
        binding = json.loads(raw_binding) if len(raw_binding) <= 4096 else None
        if (isinstance(binding, dict) and binding.get('sandbox') == sandbox_id and binding.get('marker') == marker_id
                and re.fullmatch(r'j[0-9a-f]{20}', str(binding.get('job_id', '')))):
            mode = 'detached'
    except (OSError, ValueError, RecursionError):
        pass

    views = {}
    if status == '1' or diff == '1':
        try:
            safe = git_config_safe()
        except (OSError, ValueError, subprocess.TimeoutExpired):
            safe = False
        for name, selected, args in (
            ('status', status, ('status', '--porcelain=v1', '--untracked-files=normal', '--ignore-submodules=all')),
            ('diff', diff, ('diff', '--no-ext-diff', '--no-textconv', '--ignore-submodules=all', 'HEAD', '--')),
        ):
            if selected == '1':
                views[name] = git_view(*args) if safe else unavailable('git_metadata_unavailable')
    if int(lines):
        views['tail'] = tail_view(int(lines))
    try:
        generation_matches = identity(sandbox.lstat()) == sandbox_id and identity(marker.lstat()) == marker_id
    except OSError:
        generation_matches = False
    if not generation_matches:
        return dict(reason='sandbox_changed')
    return dict(remote_exec_mode=mode, views=views)


print(json.dumps(inspect(), separators=(',', ':')))
"""


class _InspectOutputLimit(Exception):
    """The SSH peer exceeded the wire budget."""


def _run_inspect_ssh(argv: list[str], *, timeout: float) -> subprocess.CompletedProcess[bytes]:
    deadline = time.monotonic() + timeout
    proc = subprocess.Popen(
        argv,
        stdin=subprocess.DEVNULL,
        stdout=subprocess.PIPE,
        stderr=subprocess.DEVNULL,
        start_new_session=True,
    )
    try:
        output = bytearray()
        assert proc.stdout is not None
        with proc.stdout, selectors.DefaultSelector() as reads:
            reads.register(proc.stdout, selectors.EVENT_READ)
            while True:
                remaining = deadline - time.monotonic()
                if remaining <= 0 or not reads.select(remaining):
                    raise subprocess.TimeoutExpired(argv, timeout)
                chunk = os.read(proc.stdout.fileno(), min(16384, _INSPECT_WIRE_BYTES + 1 - len(output)))
                if not chunk:
                    break
                output.extend(chunk)
                if len(output) > _INSPECT_WIRE_BYTES:
                    raise _InspectOutputLimit
        return subprocess.CompletedProcess(argv, proc.wait(timeout=max(0, deadline - time.monotonic())), bytes(output))
    finally:
        if proc.returncode is None:
            terminate_process_group(proc)
            with suppress(subprocess.TimeoutExpired):
                proc.wait(timeout=1)


def _read_inspect_lane(args: argparse.Namespace, db_path: Path) -> list[sqlite3.Row]:
    return _runtime_hook("bounded_handoff_read")(
        db_path,
        lambda conn: conn.execute(
            "SELECT task_ref, branch FROM worktree_lanes WHERE lane_id = ? AND (? IS NULL OR task_ref = ?) LIMIT 2",
            (args.lane_id, args.task_ref, args.task_ref),
        ).fetchall(),
        deadline=time.monotonic() + 2,
    )


def _inspect_argv(host: str, root: str, branch: str, views: set[str], tail: int) -> list[str]:
    command = shlex.join(
        [
            "exec",
            "timeout",
            "-k",
            "1",
            "8",
            "python3",
            "-I",
            "-S",
            "-c",
            _INSPECT_VM_SCRIPT,
            str(_INSPECT_VIEW_BYTES),
            root,
            lane_key_for_branch(branch),
            str(int("status" in views)),
            str(int("diff" in views)),
            str(tail),
        ]
    )
    options = (
        "BatchMode=yes",
        "ConnectTimeout=3",
        "ConnectionAttempts=1",
        "StrictHostKeyChecking=yes",
        "UpdateHostKeys=no",
        "ControlMaster=no",
        "ControlPath=none",
        "ControlPersist=no",
        "ClearAllForwardings=yes",
        "PermitLocalCommand=no",
        "ForkAfterAuthentication=no",
    )
    return ["ssh", "-n", "-T", *(arg for option in options for arg in ("-o", option)), "--", host, command]


def _parse_inspection(raw: bytes, requested: set[str]) -> tuple[str | None, dict, str | None]:
    report = json.loads(raw)
    if not isinstance(report, dict):
        raise ValueError("expected VM inspection object")
    reason = report.get("reason")
    if reason in ("sandbox_missing", "sandbox_unreadable", "sandbox_changed"):
        return None, {}, reason
    mode = report.get("remote_exec_mode")
    views = report.get("views")
    if reason is not None or mode not in (None, "attached", "detached") or not isinstance(views, dict):
        raise ValueError("invalid VM inspection")
    if set(views) != requested:
        raise ValueError("missing VM views")
    for facet in views.values():
        if (
            not isinstance(facet, dict)
            or type(facet.get("truncated")) is not bool
            or set(facet) - {"text", "truncated", "reason"}
            or "text" not in facet
            or (facet["text"] is not None and not isinstance(facet["text"], str))
            or (
                facet.get("reason") is not None
                and facet["reason"]
                not in (
                    "git_read_failed",
                    "git_metadata_unavailable",
                    "log_unavailable",
                )
            )
        ):
            raise ValueError("invalid VM view")
        if isinstance(facet["text"], str) and len(facet["text"].encode()) > 3 * _INSPECT_VIEW_BYTES:
            raise ValueError("oversize VM view")
    if mode is None:
        reason = "remote_exec_mode_unknown"
    elif any(facet["truncated"] or facet["text"] is None for facet in views.values()):
        reason = "incomplete_views"
    return mode, views, reason


def _inspect_lane(args: argparse.Namespace) -> dict:
    envelope = {
        "ok": True,
        "source": "workbay lane inspect",
        "lane_id": args.lane_id,
        "task_ref": args.task_ref,
        "remote_exec_mode": None,
        "views": {},
    }

    def finish(reason: str | None) -> dict:
        return {**envelope, "degraded": reason is not None, "reason": reason}

    try:
        config = _runtime_config(args)
        lanes = _read_inspect_lane(args, config.db_path)
    except (OSError, ValueError, sqlite3.Error):
        return finish("lane_registry_unavailable")
    if not lanes:
        return finish("lane_not_found")
    if len(lanes) != 1:
        return finish("lane_ambiguous")
    task_ref, branch = lanes[0]
    envelope["task_ref"] = task_ref
    if not isinstance(branch, str) or not branch:
        return finish("lane_branch_unknown")
    try:
        host = resolve_remote_gate_host(config.workspace_root)
    except UnicodeError:
        return finish("ssh_host_invalid")
    if not host:
        return finish("ssh_not_configured")
    if host.startswith("-") or re.fullmatch(r"[A-Za-z0-9_@.%:/\[\]-]{1,512}", host) is None:
        return finish("ssh_host_invalid")
    try:
        root = resolve_remote_agent_root()
    except ValueError:
        return finish("sandbox_root_invalid")
    requested = {name for name in ("status", "diff", "tail") if getattr(args, name)} or {"status"}
    argv = _inspect_argv(host, root, branch, requested, args.tail or 0)
    try:
        observed = _run_inspect_ssh(argv, timeout=_INSPECT_SSH_TIMEOUT)
    except _InspectOutputLimit:
        return finish("output_limit")
    except subprocess.TimeoutExpired:
        return finish("ssh_timeout")
    except OSError:
        return finish("ssh_unavailable")
    if observed.returncode in (124, 137):
        return finish("vm_timeout")
    if observed.returncode != 0:
        return finish("ssh_unreachable" if observed.returncode == 255 else "vm_inspect_failed")
    if len(observed.stdout) > _INSPECT_WIRE_BYTES:
        return finish("output_limit")
    try:
        mode, views, reason = _parse_inspection(observed.stdout, requested)
    except (ValueError, RecursionError):
        return finish("vm_response_invalid")
    envelope.update(remote_exec_mode=mode, views=views)
    return finish(reason)


_OFFLOAD_ENVELOPES = {
    "preflight": ("preflight_envelope", ("owner",)),
    "submit": ("submit_envelope", ("owner", "request_digest")),
    "collect": ("collect_envelope", ("ack_digest",)),
}


def _offload_verb(args: argparse.Namespace) -> Mapping[str, Any]:
    source = f"workbay lane {args.verb}"
    admission = _runtime_hook("offload_pass_admission")
    envelope_name, extra = _OFFLOAD_ENVELOPES[args.verb]
    kwargs = {"lane_id": args.lane_id, "pass_id": args.pass_id, "task_ref": args.task_ref}
    kwargs.update({name: getattr(args, name) for name in extra})
    try:
        db_path = _runtime_config(args).db_path
        return getattr(admission, envelope_name)(db_path, **kwargs)
    except admission.AdmissionError as exc:
        return {"ok": False, "source": source, "error": {"kind": "usage", "message": str(exc)}}
    except (OSError, TimeoutError, sqlite3.OperationalError) as exc:
        return {
            "ok": False,
            "source": source,
            "error": {"kind": "unavailable", "reason": "handoff_db_unavailable", "exc_type": type(exc).__name__},
        }


def _dispatch_verb(args: argparse.Namespace) -> Mapping[str, Any]:
    verb = args.verb
    if verb in _OFFLOAD_ENVELOPES:
        return _offload_verb(args)
    if verb == "inspect":
        return _inspect_lane(args)
    if verb == "reclaim-scan":
        run_lane_reclaim_scan = _runtime_hook("run_lane_reclaim_scan")
        # Validate blank/conflicting flags before configuring runtime or calling symbols.
        if (
            (args.task_ref is not None and args.task_ref.strip() == "")
            or (args.all_tasks and args.lane_id is not None)
            or (args.lane_id is not None and args.lane_id.strip() == "")
        ):
            return run_lane_reclaim_scan(
                orchestrator_root=args.workspace_root,
                task_ref=args.task_ref,
                all_tasks=bool(args.all_tasks),
                lane_id=args.lane_id,
                limit=args.limit,
                offset=args.offset,
            ).payload
        config = _configure_runtime(args)
        return run_lane_reclaim_scan(
            orchestrator_root=config.workspace_root,
            task_ref=args.task_ref,
            all_tasks=bool(args.all_tasks),
            lane_id=args.lane_id,
            limit=args.limit,
            offset=args.offset,
        ).payload

    config = _configure_runtime(args)

    if verb == "status":
        if args.next_step:
            status_kwargs: dict[str, Any] = {
                "root": config.workspace_root,
                "limit": args.limit,
                "byte_cap": args.byte_cap,
                "include_next_step": True,
            }
            if args.state_dir is not None:
                status_kwargs["state_dir"] = config.state_dir
            result: Mapping[str, Any] = _runtime_hook("lane_status_module").lane_status(
                args.task_ref,
                **status_kwargs,
            )
            return result
        return _runtime_hook("api").lane_status(
            task_ref=args.task_ref,
            limit=args.limit,
            byte_cap=args.byte_cap,
        )

    if verb == "list":
        return _runtime_hook("manage_worktree_lane")(
            operation="list",
            task_ref=args.task_ref,
            status=args.status,
            limit=args.limit,
            offset=args.offset,
        )

    if verb == "close":
        close_kwargs: dict[str, Any] = {
            "operation": "close",
            "lane_id": args.lane_id,
            "status": args.status,
            "notes": args.notes,
            "task_ref": args.task_ref,
            "landing_commit_sha": args.landing_commit_sha,
            "branch_tip_sha": args.branch_tip_sha,
        }
        if args.event_id is not None:
            close_kwargs["event_id"] = args.event_id
        return _runtime_hook("manage_worktree_lane")(**close_kwargs)

    return {
        "ok": False,
        "source": "workbay lane",
        "error": {"kind": "usage", "message": f"Unknown verb: {verb}"},
    }


def _write_plan_dag_bytes(wire: bytes) -> None:
    stream = sys.stdout.buffer
    stream.write(wire)
    stream.flush()


def _run_plan_dag(args: argparse.Namespace) -> int:
    try:
        result = wave_scheduler.plan_dag(args.spec_file, args.states_file, args.active_lanes, width=args.width)
        code = exit_code_for(result)
        wire = wave_scheduler._encode_plan_dag_response(result)
    except Exception as exc:
        code = ExitCode.INTERNAL
        wire = wave_scheduler._encode_plan_dag_response(
            _internal_envelope(source=wave_scheduler._PLAN_SOURCE, exc_type=type(exc).__name__)
        )
    _write_plan_dag_bytes(wire)
    return int(code)


def _cmd_reap(args: argparse.Namespace) -> int:
    try:
        workspace_root = args.workspace_root
        # A supplied path can confirm the workspace registry. Reap always uses that registry and its locks.
        if args.state_dir is not None or (args.merged_only and args.task_ref and args.task_ref.strip()):
            config = _runtime_hook("RuntimeConfig").for_repo(workspace_root, exports_dir=args.exports_dir)
            workspace_root = config.workspace_root
            if args.state_dir is not None:
                requested_state_dir = resolve_state_layout(workspace_root, state_dir=args.state_dir).state_dir.resolve()
                if requested_state_dir != config.state_dir:
                    emit_json(
                        {
                            "ok": False,
                            "source": "workbay lane reap",
                            "error": {
                                "kind": "usage",
                                "code": "state_dir_not_authoritative",
                                "message": "--state-dir must resolve to the workspace's state directory.",
                            },
                        }
                    )
                    return int(ExitCode.USAGE)
            _runtime_hook("api").configure_runtime(config)
        execution = _runtime_hook("run_lane_safe_reap")(
            workspace_root=workspace_root,
            merged_only=args.merged_only,
            task_ref=args.task_ref,
            lane_id=args.lane_id,
            apply=args.apply,
            integration_ref=args.integration_ref,
            max_lanes=args.max_lanes,
        )
        emit_json(execution.payload)
        return int(execution.exit_code)
    except Exception as exc:
        emit_json(_internal_envelope(source="workbay lane reap", exc_type=type(exc).__name__))
        return int(ExitCode.INTERNAL)


def workbay_front_door(argv: Sequence[str] | None = None) -> int:
    """Entry point registered under ``[project.entry-points."workbay.commands"]`` as ``lane``."""
    args_list = list(sys.argv[1:] if argv is None else argv)
    parser = _build_parser()
    try:
        args, unknown = parser.parse_known_args(args_list)
        if unknown:
            message = f"unrecognized arguments: {' '.join(unknown)}"
            if args.verb == "plan-dag":
                parser.plan_dag_error(message)
            parser.error(message)
    except SystemExit as exc:
        code = exc.code
        if code is None:
            return int(ExitCode.OK)
        if isinstance(code, int):
            return code
        return int(ExitCode.USAGE)

    if args.verb == "plan-dag":
        return _run_plan_dag(args)
    if args.verb == "reap":
        return _cmd_reap(args)
    source = f"workbay lane {args.verb}"
    return run_json_command(lambda: _dispatch_verb(args), source=source)


__all__ = [
    "LANE_VERB_SPECS",
    "LANE_VERB_SURFACE_CLASS",
    "LaneVerbSpec",
    "SurfaceClass",
    "verb_surface_class",
    "workbay_front_door",
]
