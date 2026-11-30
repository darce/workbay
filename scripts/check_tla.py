#!/usr/bin/env python3
"""Run TLC on every cfg in a spec directory and compare against an expected-verdict table.

Promoted from the gdntla00 prototype (decision 48617); ``make tla-check`` runs it
on ``docs/specs/tla`` with ``config/tla/tla2tools.pin.json``. Stdlib only.

The jar is pinned: its path and sha256 come from a pin file (``~`` in ``jar`` is
expanded, a relative path resolves against the pin file's directory). The jar is
copied into the run's scratch directory while it is hashed, and TLC runs from
that copy, so the bytes checked are the bytes executed; a mismatch refuses
before any TLC process starts [SECD-05][SECD-07]. A run that cannot execute
reports a typed ``tlc_unavailable``, never PASS [CAL-02].

Exit codes (the outcome contract):
  0  pass             every cfg ran and matched its expected verdict within budget
  1  mismatch         any verdict/budget differs, a cfg is unlisted, a listed cfg
                      or its root module is missing, or no cfg ran at all
  2  tlc_unavailable  java or the pinned jar is absent, or the runner cannot
                      execute TLC or read its output
  3  refused          pin or table malformed/unset, or the jar sha256 differs

The expected verdicts are ``pass``, ``deadlock``, ``invariant_violated:<Name>``,
``action_property_violated:<Name>``, and ``property_violated`` (an unnamed
temporal violation). They require the corresponding TLC exit code (0, 11, 12,
13, and 13) and diagnostic. The runner also records ``timeout``, ``error``, and
``tlc_unavailable`` outcomes.

TLC runs against a scratch copy of the spec directory (``--scratch``) so trace
files and the states directory never land in the source tree. The report records
SHA-256 digests of the copied specs and the exact bytes parsed as the expected
table. The runner removes the working copy after a pass and retains it for
triage on other run outcomes (``workdir_retained``). The report preserves the
source stream of each diagnostic. Summary counts come from stdout, and progress
or diagnostics on either stream can veto a match.
"""

from __future__ import annotations

import argparse
import errno
import hashlib
import json
import os
import re
import shutil
import stat
import subprocess
import sys
import tempfile
import time
from pathlib import Path
from typing import Any

SCHEMA = "gdntla00/tla-check-report@1"
TABLE_SCHEMA = "gdntla00/expected-verdicts@1"
EXIT = {"pass": 0, "mismatch": 1, "tlc_unavailable": 2, "refused": 3}
_HEX64 = re.compile(r"^[0-9a-f]{64}$")
_NAME = r"[A-Za-z_][A-Za-z0-9_]*"
_VERDICT = re.compile(rf"(?:pass|property_violated|deadlock|(?:invariant|action_property)_violated:{_NAME})")
_INITIAL_INVARIANT = re.compile(rf"Error: Invariant ({_NAME}) is violated by the initial state:")
_PRIMARY_DIAGNOSTICS = (
    (0, "pass", re.compile(r"Model checking completed\. No error has been found\.")),
    (11, "deadlock", re.compile(r"Error: Deadlock reached\.")),
    (12, "invariant_violated", re.compile(rf"Error: Invariant ({_NAME}) is violated\.")),
    (12, "invariant_violated", _INITIAL_INVARIANT),
    (13, "action_property_violated", re.compile(rf"Error: Action property ({_NAME}) is violated\.")),
    (13, "property_violated", re.compile(r"Error: Temporal properties were violated\.")),
)
_TRACE_HEADERS = {
    "Error: The behavior up to this point is:",
    "Error: The error state is:",
    "Error: The following behavior constitutes a counter-example:",
}
_TRACE_STATE = re.compile(r"State [0-9]+:")
_TRACE_END = re.compile(r"(?:State [0-9]+: )?Back to state [0-9]+(?::.*)?|State [0-9]+: Stuttering")
_TRACE_VALUE = re.compile(rf"[ \t]*(?:/\\[ \t]+)?{_NAME}[ \t]+=[ \t]+")
_VALUE_DELIMITERS = {"<<": ">>", "{": "}", "[": "]", "(": ")", '"': '"'}
_VALUE_TOKEN = re.compile(r'\\.|<<|>>|[\[\]{}()"]')
_COMPUTING_INITIAL_STATES = "Computing initial states..."
_FINISHED_INITIAL_STATES = "Finished computing initial states:"
_CHECK_START = (_COMPUTING_INITIAL_STATES, _FINISHED_INITIAL_STATES)
_TLC_BANNER = "TLC2 Version "
_TLC_START = (_TLC_BANNER, "Running breadth-first search Model-Checking", "Starting... (", *_CHECK_START)
# Recognize count records before validating their numbers. Malformed grouping
# invalidates the budget instead of making a progress record disappear.
_COUNT_FIELD = r"[^\r\n]*?"
_LEADING_COUNT_FIELD = rf"(?:\d|[^\w\s]){_COUNT_FIELD}"
_COUNT = re.compile(r"[0-9]+|[1-9][0-9]{0,2}([,. '])[0-9]{3}(?:\1[0-9]{3})*")
_UNGROUP_COUNT = str.maketrans("", "", ",. '")
_STATE_COUNT_PHRASE = re.compile(r"\b(?:initial|(?:total )?distinct) states\b")
_COMPUTED_INITIAL_STATES = re.compile(rf"Computed ({_COUNT_FIELD}) initial states\.\.\.")
_NON_COUNT_STATE_MESSAGES = {_COMPUTING_INITIAL_STATES, "because two distinct states had the same fingerprint:"}
_REPORT_TIME = r"(?:\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}|NOW)"
_FINAL_STATS = re.compile(
    rf"({_LEADING_COUNT_FIELD}) states generated, (?P<distinct>{_COUNT_FIELD}) distinct states found"
    rf"(?:, ({_COUNT_FIELD}) states left on queue)?\."
)
# Keep the exact compact record supported by existing parse_tlc callers.
_COMPACT_STATS = re.compile(rf"(?P<distinct>{_LEADING_COUNT_FIELD}) distinct states found\.")
# These messages count model states. TLC's liveness report sums disk graph nodes across branches.
_DISTINCT_COUNT_RECORDS = (
    re.compile(
        rf"Progress\(-?[0-9]+\)(?: at {_REPORT_TIME})?: "
        rf"(?:({_COUNT_FIELD}) states generated(?: \(({_COUNT_FIELD}) s/min\))?, )?"
        rf"(?P<distinct>{_COUNT_FIELD}) distinct states found(?: \(({_COUNT_FIELD}) ds/min\))?"
        rf"(?:, (?:-1|({_COUNT_FIELD})) states left on queue)?\."
    ),
    re.compile(
        rf"(?:Progress|Starting level [0-9]+): ({_COUNT_FIELD}) states generated, "
        rf"(?P<distinct>{_COUNT_FIELD}) distinct states found\."
    ),
    re.compile(
        rf"{_FINISHED_INITIAL_STATES} (?P<distinct>{_COUNT_FIELD}) distinct states? generated"
        rf"(?: at {_REPORT_TIME})?\.?"
    ),
    re.compile(
        rf"{_FINISHED_INITIAL_STATES} ({_COUNT_FIELD}) states? generated, "
        rf"with (?P<distinct>{_COUNT_FIELD}) of them distinct(?: at {_REPORT_TIME})?\."
    ),
)
_JAVA_ERROR_PREFIX = r'(?:(?:Error:|Caused by:|The exception was a|Exception in thread "[^"]+")[ \t]+)?'
_RMI_FAILURE = re.compile(
    rf"{_JAVA_ERROR_PREFIX}(?:(?:java\.rmi\.server\.)?ExportException|(?:java\.net\.)?BindException|Cannot bind"
    r"|RMI(?: registry)? (?:startup|bind) (?:failed|failure|error)"
    r"|(?:Failed|Unable) to (?:start|bind) (?:the )?RMI)\b",
    re.IGNORECASE,
)
_JVM_STARTUP_FAILURE = re.compile(
    r"(?:Error: )?(?:Could not create the Java Virtual Machine|Invalid (?:initial|maximum) heap size"
    r"|Unrecognized (?:VM )?option|Error occurred during initialization of (?:VM|boot layer)"
    r"|Could not find or load main class|A JNI error has occurred"
    r"|java\.lang\.(?:module\.(?:Find|Resolution)Exception|LayerInstantiationException))\b"
    r"|Error: (?:--[a-z][a-z0-9-]*|-cp|-classpath|-jar)(?:=\S*)?[ \t]+requires\b"
    r"|Error opening argument file\b"
)
_EXCEPTION = re.compile(
    r'(?:Caused by:|Exception in thread "[^"]+")[ \t]+'
    r"|(?:The exception was a[ \t]+)?(?:[A-Za-z_$][\w$]*\.)+[\w$]*(?:Exception|Error)(?::|$)"
)
_TLC_IO_FAILURE = re.compile(
    rf"{_JAVA_ERROR_PREFIX}(?:(?:(?:util\.Assert\$TLCRuntimeException)?:[ \t]+)?"
    r"TLC could not make a directory(?: .+)? for the disk files it needs to write\b"
    r"|java\.nio\.file\.AccessDeniedException:"
    r"|java\.(?:io\.(?:IOException|FileNotFoundException)|nio\.file\.FileSystemException):"
    r".*\b(?:Read-only file system|Permission denied|No space left on device)\b)"
)
_DEFAULT_TIMEOUT = 300
_MAX_TIMEOUT = 86_400
_DEFAULT_BUDGET = 100_000
_TAIL = 2000


class Refused(Exception):
    def __init__(self, reason: str, detail: str = "") -> None:
        super().__init__(reason)
        self.reason, self.detail = reason, detail


class Unavailable(Exception):
    def __init__(self, reason: str, detail: str = "") -> None:
        super().__init__(reason)
        self.reason, self.detail = reason, detail


def _require_no_nul(value: object, field: str) -> None:
    if isinstance(value, (str, Path)) and "\0" in str(value):
        raise Unavailable("input_contains_nul", f"{field} contains an embedded NUL byte")


def _copy_hashing(source: Path, target: Path) -> str:
    """Copy ``source`` to ``target`` and return the sha256 of the bytes written."""
    digest = hashlib.sha256()
    # Validate the open file itself. Nonblocking open handles a replacement by a FIFO.
    flags = os.O_RDONLY | getattr(os, "O_NONBLOCK", 0) | getattr(os, "O_BINARY", 0)
    fd = os.open(source, flags)
    target_created = False
    try:
        if not stat.S_ISREG(os.fstat(fd).st_mode):
            raise OSError(errno.EINVAL, "not a regular file", source)
        with os.fdopen(fd, "rb", closefd=False) as reader, target.open("xb") as writer:
            target_created = True
            for block in iter(lambda: reader.read(1 << 20), b""):
                digest.update(block)
                writer.write(block)
    except OSError:
        if target_created:
            target.unlink(missing_ok=True)
        raise
    finally:
        os.close(fd)
    return digest.hexdigest()


def load_pin(pin_path: Path) -> dict[str, Any]:
    try:
        pin = json.loads(pin_path.read_text(encoding="utf-8"))
    except OSError as exc:
        raise Refused("pin_unreadable", str(exc)) from exc
    except ValueError as exc:
        raise Refused("pin_invalid", str(exc)) from exc
    if not isinstance(pin, dict) or not isinstance(pin.get("jar"), str) or not pin["jar"]:
        raise Refused("pin_invalid", "pin needs a nonempty string 'jar'")
    sha = pin.get("sha256")
    if not isinstance(sha, str) or not _HEX64.fullmatch(sha):
        raise Refused("pin_unset", "pin 'sha256' must be 64 lowercase hex characters")
    opts = pin.get("java_opts", [])
    if not isinstance(opts, list) or not all(isinstance(o, str) for o in opts):
        raise Refused("pin_invalid", "'java_opts' must be a list of strings")
    version = pin.get("tla2tools_version")
    if isinstance(version, str) and "\0" in version:
        raise Refused("pin_invalid", "'tla2tools_version' contains an embedded NUL byte")
    _require_no_nul(pin["jar"], "pin 'jar'")
    for opt in opts:
        _require_no_nul(opt, "pin 'java_opts'")
    jar = Path(os.path.expanduser(pin["jar"]))
    if not jar.is_absolute():
        jar = pin_path.resolve().parent / jar
    return {"jar": jar, "sha256": sha, "java_opts": opts, "version": version}


def load_table(path: Path) -> dict[str, dict[str, Any]]:
    table, _ = _load_table_with_digest(path)
    return table


def _timeout_seconds(value: Any, location: str) -> int:
    if type(value) is not int or not 0 < value <= _MAX_TIMEOUT:
        raise Refused(
            "expected_table_invalid", f"{location}: timeout_seconds must be an integer from 1 to {_MAX_TIMEOUT}"
        )
    return value


def _state_budget(value: Any, location: str) -> int:
    if type(value) is not int or value <= 0:
        raise Refused("expected_table_invalid", f"{location}: max_distinct_states must be a positive integer")
    return value


def _load_table_with_digest(path: Path) -> tuple[dict[str, dict[str, Any]], str]:
    """Validate the table and fingerprint the same input bytes."""
    try:
        raw = path.read_bytes()
        table = json.loads(raw.decode("utf-8"))
    except (OSError, ValueError) as exc:
        raise Refused("expected_table_invalid", str(exc)) from exc
    schema = table.get("schema") if isinstance(table, dict) else None
    cfgs = table.get("cfgs") if isinstance(table, dict) else None
    if schema != TABLE_SCHEMA or not isinstance(cfgs, dict):
        raise Refused("expected_table_invalid", f"schema must be {TABLE_SCHEMA} with a 'cfgs' object")
    defaults = table.get("defaults", {})
    if not isinstance(defaults, dict):
        raise Refused("expected_table_invalid", "'defaults' must be an object")
    default_timeout = _timeout_seconds(defaults.get("timeout_seconds", _DEFAULT_TIMEOUT), "defaults")
    default_budget = _state_budget(defaults.get("max_distinct_states", _DEFAULT_BUDGET), "defaults")
    out: dict[str, dict[str, Any]] = {}
    for name, entry in cfgs.items():
        if "\0" in name:
            raise Refused("expected_table_invalid", f"cfg name {name!r} contains an embedded NUL byte")
        if not isinstance(entry, dict) or not isinstance(entry.get("verdict"), str):
            raise Refused("expected_table_invalid", f"{name}: entry needs a string 'verdict'")
        if not _VERDICT.fullmatch(entry["verdict"]):
            raise Refused("expected_table_invalid", f"{name}: unknown verdict {entry['verdict']!r}")
        budget = _state_budget(entry.get("max_distinct_states", default_budget), name)
        timeout = _timeout_seconds(entry.get("timeout_seconds", default_timeout), name)
        out[name] = {"verdict": entry["verdict"], "max_distinct_states": budget, "timeout_seconds": timeout}
    return out, hashlib.sha256(raw).hexdigest()


def _primary_diagnosis(line: str) -> tuple[int, str] | None:
    for code, verdict, pattern in _PRIMARY_DIAGNOSTICS:
        if match := pattern.fullmatch(line):
            return code, f"{verdict}:{match[1]}" if match.lastindex else verdict
    return None


def _track_state_value(line: str, pending: list[str]) -> None:
    for match in _VALUE_TOKEN.finditer(line):
        token = match[0]
        if pending and token == pending[-1]:
            pending.pop()
        elif (not pending or pending[-1] != '"') and token in _VALUE_DELIMITERS:
            pending.append(_VALUE_DELIMITERS[token])


def _tlc_records(
    output: str, *, awaiting_split_assignment: bool = False
) -> tuple[list[tuple[str, bool]], bool, list[str]]:
    """Collect top-level records with trace status and report any unfinished state."""
    records = []
    pending: list[str] = []
    in_trace = has_value = False
    for raw in output.split("\n"):
        line = raw.removesuffix("\r")
        if pending:
            _track_state_value(line, pending)
            continue
        if _TRACE_END.fullmatch(line):
            in_trace = has_value = awaiting_split_assignment = False
        elif _TRACE_STATE.match(line):
            in_trace, has_value, awaiting_split_assignment = True, False, False
        elif (in_trace or awaiting_split_assignment) and (assignment := _TRACE_VALUE.match(line)):
            in_trace = has_value = True
            awaiting_split_assignment = False
            _track_state_value(line[assignment.end() :], pending)
            continue
        elif has_value and not line.strip(" \t"):
            in_trace = has_value = False
        elif line in _TRACE_HEADERS or _INITIAL_INVARIANT.fullmatch(line):
            in_trace = True
            has_value = awaiting_split_assignment = False
        # A balanced value can be followed by top-level diagnostics or progress
        # before the trace separator. Such counts cannot serve as the summary.
        records.append((line, in_trace))
    return records, in_trace and not has_value, pending


def _progress_record(line: str) -> re.Match[str] | None:
    for pattern in _DISTINCT_COUNT_RECORDS:
        if match := pattern.fullmatch(line):
            return match
    return None


def _distinct_states(record: re.Match[str]) -> int | None:
    if any(field is not None and not _COUNT.fullmatch(field) for field in record.groups()):
        return None
    try:
        return int(record["distinct"].translate(_UNGROUP_COUNT))
    except ValueError:
        return None


def _has_malformed_count_mention(line: str) -> bool:
    if line.strip(" \t") in _NON_COUNT_STATE_MESSAGES:
        return False
    if initial_count := _COMPUTED_INITIAL_STATES.fullmatch(line):
        return _COUNT.fullmatch(initial_count[1]) is None
    payload = line.removeprefix(_FINISHED_INITIAL_STATES).replace("\t", " ")
    for phrase in _STATE_COUNT_PHRASE.finditer(payload):
        token = payload[: phrase.start()].rstrip(" ").rpartition(" ")[2]
        if not _COUNT.fullmatch(token):
            return True
    return False


def _parse_tlc_streams(
    stdout: str, stderr: str, exit_code: int | None, *, from_process: bool = False
) -> tuple[str, int | None, dict[str, list[str]]]:
    primary: set[tuple[int, str]] = set()
    counts: list[tuple[int, bool, bool]] = []
    diagnostics: dict[str, list[str]] = {"stdout": [], "stderr": []}
    stdout_started = stdout_terminal = summary_interrupted = False
    has_trace = unexpected_error = tlc_started = checking_started = False
    rmi_failure = jvm_failure = io_failure = has_verdict_diagnostic = False
    distinct_lower_bound = banner_count = 0
    stderr_records, awaiting_assignment, stderr_pending = _tlc_records(stderr)
    # Separate captures provide no ordering between streams. A pending value
    # can only close at the first stdout line, which is still parsed on its own.
    boundary = stdout.partition("\n")[0].rstrip(" \t\r")
    if stderr_pending and boundary.endswith(stderr_pending[0]):
        _track_state_value(boundary, stderr_pending)
        awaiting_assignment = not stderr_pending
    stdout_records, _, stdout_pending = _tlc_records(stdout, awaiting_split_assignment=awaiting_assignment)
    budget_unparsed = bool(stderr_pending or stdout_pending)
    for stream, records in (("stderr", stderr_records), ("stdout", stdout_records)):
        banners = [index for index, (line, _) in enumerate(records) if line.startswith(_TLC_BANNER)]
        banner_count += len(banners)
        banner_index = banners[-1] if banners else None
        for index, (line, in_trace) in enumerate(records):
            before_banner = banner_index is not None and index < banner_index
            trace_header = line in _TRACE_HEADERS
            diagnosis = _primary_diagnosis(line)
            has_verdict_diagnostic |= diagnosis is not None
            java_line = line.lstrip(" \t")
            rmi = bool(_RMI_FAILURE.match(java_line))
            jvm = bool(_JVM_STARTUP_FAILURE.match(java_line))
            io_error = bool(_TLC_IO_FAILURE.match(java_line))
            error = line.startswith("Error:") or bool(_EXCEPTION.match(java_line)) or io_error
            if diagnosis is not None or rmi or jvm or error:
                diagnostics[stream].append(line)
            unexpected_error |= error and (diagnosis is None or before_banner) and not trace_header
            rmi_failure |= rmi
            jvm_failure |= jvm
            io_failure |= io_error
            progress = _progress_record(line)
            full_stats_record = _FINAL_STATS.fullmatch(line)
            stats = full_stats_record or _COMPACT_STATS.fullmatch(line)
            count_record = progress or stats
            if count_record is None:
                count = None
                budget_unparsed |= _has_malformed_count_mention(line)
            else:
                count = _distinct_states(count_record)
                budget_unparsed |= count is None
            if before_banner:
                continue

            if (
                diagnosis is not None
                and diagnosis[0] == 0
                and banner_index is None
                and (stream == "stderr" or banner_count)
            ):
                # Keep bannerless stdout fragments compatible. A completion
                # in a separate stream cannot borrow the other stream's banner.
                diagnosis = None
            if diagnosis is not None:
                primary.add(diagnosis)
            trace_record = bool(trace_header or _TRACE_STATE.match(line) or _TRACE_END.fullmatch(line))
            startup = line.startswith(_TLC_START)
            if count is not None and (progress is not None or in_trace or stream == "stderr"):
                distinct_lower_bound = max(distinct_lower_bound, count)
            checking = trace_record or progress is not None or line.startswith(_CHECK_START)
            has_trace |= trace_record
            checking_started |= checking
            tlc_started |= startup or checking
            if stream == "stdout":
                if trace_record or (startup and stdout_terminal):
                    summary_interrupted |= bool(counts)
                elif startup and not stdout_started:
                    counts.clear()
                stdout_started |= startup or checking
                stdout_terminal |= trace_record or diagnosis is not None
                if stats is not None and count is not None and not in_trace:
                    counts.append((count, full_stats_record is not None, stdout_terminal))

    distinct = None
    if banner_count <= 1 and len(counts) == 1 and not (summary_interrupted or budget_unparsed):
        [(count, full_stats, terminal)] = counts
        # A verdict on stderr can corroborate the summary when stdout has no
        # verdict or trace boundary of its own. Earlier counts still veto a claim.
        if count >= distinct_lower_bound and (full_stats or primary) and (terminal or not stdout_terminal):
            distinct = count
    infra_failure = (
        rmi_failure
        or (not tlc_started and (jvm_failure or exit_code == 1))
        or (io_failure and not checking_started)
        or (
            from_process
            and (not (stdout or stderr) or (exit_code == 0 and not (banner_count or has_verdict_diagnostic)))
        )
    )
    abnormal_exit = exit_code is not None and (exit_code == 255 or exit_code < 0)
    if abnormal_exit or (infra_failure and not primary):
        return "tlc_unavailable", distinct, diagnostics
    if banner_count <= 1 and len(primary) == 1 and not (rmi_failure or jvm_failure or unexpected_error):
        [(code, verdict)] = primary
        if exit_code == code and (code != 0 or not has_trace):
            return verdict, distinct, diagnostics
    return "error", distinct, diagnostics


def parse_tlc(output: str, exit_code: int | None) -> tuple[str, int | None]:
    """Return the verdict and distinct-state count from a TLC transcript or fragment."""
    verdict, distinct, _ = _parse_tlc_streams(output, "", exit_code)
    return verdict, distinct


def _module_of(cfg: str) -> str:
    return cfg[: -len(".cfg")].split("__", 1)[0]


def run_cfg(java: str, pin: dict[str, Any], workdir: Path, cfg: str, expected: dict[str, Any]) -> dict[str, Any]:
    module = _module_of(cfg)
    metadir = workdir / ".tlc-meta" / cfg[: -len(".cfg")]
    command = [
        java,
        "-Duser.language=en",
        "-Duser.country=US",
        *pin["java_opts"],
        "-cp",
        str(pin["jar"]),
        "tlc2.TLC",
        "-workers",
        "1",
        "-metadir",
        str(metadir),
        "-config",
        cfg,
        f"{module}.tla",
    ]
    started = time.monotonic()
    diagnostics: dict[str, list[str]] = {"stdout": [], "stderr": []}
    raw_stdout = raw_stderr = b""
    try:
        proc = subprocess.run(
            command,
            cwd=workdir,
            stdin=subprocess.DEVNULL,
            capture_output=True,
            timeout=expected["timeout_seconds"],
            check=False,
        )
    except subprocess.TimeoutExpired as exc:
        raw_stdout, raw_stderr = exc.stdout or b"", exc.stderr or b""
        output = (raw_stdout + raw_stderr).decode("utf-8", errors="replace")
        exit_code, verdict, distinct = None, "timeout", None
    except (OSError, OverflowError, ValueError) as exc:
        output, exit_code, verdict, distinct = f"{type(exc).__name__}: {exc}", None, "tlc_unavailable", None
    else:
        exit_code = proc.returncode
        raw_stdout, raw_stderr = proc.stdout, proc.stderr or b""
        encoding_error = None
        try:
            stdout, stderr = raw_stdout.decode("utf-8"), raw_stderr.decode("utf-8")
        except UnicodeDecodeError as exc:
            encoding_error = exc
            stdout = raw_stdout.decode("utf-8", errors="replace")
            stderr = raw_stderr.decode("utf-8", errors="replace")
        verdict, distinct, diagnostics = _parse_tlc_streams(stdout, stderr, exit_code, from_process=True)
        output = f"{stdout}\n{stderr}" if stderr else stdout
        if encoding_error is not None:
            verdict, distinct = "tlc_unavailable", None
            output += f"\n{type(encoding_error).__name__}: {encoding_error}"
    if b"\x00" in raw_stdout or b"\x00" in raw_stderr:
        verdict, distinct = "tlc_unavailable", None
        output += "\nTLC output contains a NUL byte"
    reason = None
    if verdict == "tlc_unavailable":
        reason = "tlc_infra_error"
    elif verdict != expected["verdict"]:
        reason = "verdict_mismatch"
    elif distinct is None:
        reason = "distinct_states_unparsed"
    elif distinct > expected["max_distinct_states"]:
        reason = "state_budget_exceeded"
    return {
        "cfg": cfg,
        "module": module,
        "expected": expected["verdict"],
        "observed": verdict,
        "distinct_states": distinct,
        "max_distinct_states": expected["max_distinct_states"],
        "exit_code": exit_code,
        "seconds": round(time.monotonic() - started, 3),
        "match": reason is None,
        "reason": reason,
        "command": command,
        "diagnostics": diagnostics,
        "output_tail": output[-_TAIL:],
    }


def _report_inputs(args: argparse.Namespace) -> dict[str, Any]:
    return {
        "schema": SCHEMA,
        "specs": str(args.specs),
        "expected_table": str(args.expected),
        "input_digests": {},
    }


def check(args: argparse.Namespace) -> dict[str, Any]:
    report = _report_inputs(args)
    input_digests: dict[str, str] = report["input_digests"]
    workdir: Path | None = None
    try:
        for field in ("pin", "specs", "expected", "scratch", "java", "report"):
            _require_no_nul(getattr(args, field, None), f"--{field}")
        pin = load_pin(args.pin)
        report["pin"] = {"jar": str(pin["jar"]), "sha256": pin["sha256"], "version": pin["version"]}
        table, table_digest = _load_table_with_digest(args.expected)
        input_digests["expected_table"] = table_digest
        try:
            if not pin["jar"].is_file():
                raise Unavailable("jar_missing", str(pin["jar"]))
            args.scratch.mkdir(parents=True, exist_ok=True)
            workdir = Path(tempfile.mkdtemp(prefix="tla-run-", dir=args.scratch))
            run_jar = workdir / "tla2tools.jar"
            observed_sha = _copy_hashing(pin["jar"], run_jar)
        except OSError as exc:
            raise Unavailable("jar_unreadable", f"{type(exc).__name__}: {exc}") from exc
        report["pin"]["observed_sha256"] = observed_sha
        if observed_sha != pin["sha256"]:
            raise Refused("jar_sha256_mismatch", f"expected {pin['sha256']} observed {observed_sha}")
        found = shutil.which(os.path.expanduser(args.java))
        if found is None:
            raise Unavailable("java_not_found", args.java)
        java = os.path.abspath(found)  # TLC runs with cwd=scratch copy; a relative path would not resolve
    except (Refused, Unavailable) as exc:
        if workdir is not None:
            shutil.rmtree(workdir, ignore_errors=True)
        status = "refused" if isinstance(exc, Refused) else "tlc_unavailable"
        return {**report, "status": status, "reason": exc.reason, "detail": exc.detail, "results": []}

    problems = []
    try:
        sources = sorted(source for source in args.specs.iterdir() if source.name.endswith((".tla", ".cfg")))
    except OSError as exc:
        sources = []
        problems.append({"input": str(args.specs), "reason": "specs_unreadable", "detail": str(exc)})
    discovered_cfgs = {source.name for source in sources if source.name.endswith(".cfg")}
    for source in sources:
        try:
            input_digests[source.name] = _copy_hashing(source, workdir / source.name)
        except OSError as exc:
            problem = {"input": source.name, "reason": "unreadable_input", "detail": str(exc)}
            if source.name in discovered_cfgs:
                problem["cfg"] = source.name
            problems.append(problem)
    copied_cfgs = sorted(name for name in input_digests if name.endswith(".cfg"))
    problems += [{"cfg": n, "reason": "unlisted_cfg"} for n in copied_cfgs if n not in table]
    problems += [{"cfg": n, "reason": "missing_cfg"} for n in sorted(table) if n not in discovered_cfgs]
    selected = [n for n in copied_cfgs if n in table]  # no subset mode: a partial run is never PASS
    report["workdir"] = str(workdir)
    run_pin = {**pin, "jar": run_jar}
    results = []
    for name in selected:
        module = _module_of(name)
        if f"{module}.tla" not in input_digests:
            problems.append({"cfg": name, "module": module, "reason": "missing_module"})
            continue
        results.append(run_cfg(java, run_pin, workdir, name, table[name]))
    # Infrastructure failures invalidate the run. Keep actual mismatches visible in the same report.
    mismatches = [r for r in results if not r["match"] and r["observed"] != "tlc_unavailable"] + problems
    if not results:
        mismatches.append({"cfg": None, "reason": "no_cfgs_ran"})
    if any(r["observed"] == "tlc_unavailable" for r in results):
        status = "tlc_unavailable"
    else:
        status = "mismatch" if mismatches else "pass"
    retained = status != "pass"
    if not retained:
        shutil.rmtree(workdir, ignore_errors=True)
    return {
        **report,
        "status": status,
        "results": results,
        "problems": problems,
        "mismatch_count": len(mismatches),
        "matched": sum(1 for r in results if r["match"]),
        "ran": len(results),
        "workdir_retained": retained,
    }


def _write_report(path: Path, report: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp = tempfile.mkstemp(prefix=f".{path.name}.", dir=path.parent)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            json.dump(report, handle, indent=2, sort_keys=True)
            handle.write("\n")
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(tmp, path)
    except BaseException:
        try:
            os.unlink(tmp)
        except FileNotFoundError:
            pass
        raise


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--pin", type=Path, required=True, help="tla2tools pin JSON {jar, sha256, java_opts}")
    parser.add_argument("--specs", type=Path, required=True, help="directory holding *.tla and *.cfg")
    parser.add_argument("--expected", type=Path, required=True, help="expected-verdict table JSON")
    parser.add_argument("--scratch", type=Path, required=True, help="scratch root for TLC working copies")
    parser.add_argument("--java", default="java", help="java executable (name on PATH or path)")
    parser.add_argument("--report", type=Path, default=None, help="also write the JSON report here")
    args = parser.parse_args(argv)
    try:
        report = check(args)
    except UnicodeError as exc:
        report = {
            **_report_inputs(args),
            "status": "tlc_unavailable",
            "reason": "runner_encoding_error",
            "detail": f"{type(exc).__name__}: {exc}",
            "results": [],
        }
    if args.report is not None and "\0" not in str(args.report):
        try:
            _write_report(args.report, report)
        except UnicodeError as exc:
            report["report_error"] = f"{type(exc).__name__}: {exc}"
            report["status"] = "tlc_unavailable"
            report["reason"] = "report_unavailable"
        except OSError as exc:
            report["report_error"] = f"{type(exc).__name__}: {exc}"
            if report["status"] == "pass":  # an unrecorded PASS is not a PASS
                report["status"] = "mismatch"
                report["reason"] = "report_unavailable"
    print(json.dumps(report, indent=2, sort_keys=True))
    return EXIT[report["status"]]


if __name__ == "__main__":
    sys.exit(main())
