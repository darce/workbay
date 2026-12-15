#!/usr/bin/env python3
"""Generate finite TLC action traces and compare them with Python state projections.

Replay JSON has one record per state, numbered from 1. The action is the
transition into that state. Only state 1 uses `Init`. Variables use JSON
values: TLA+ records are objects, and sets and tuples are arrays in TLC's
emitted order. The text reader supports this finite value domain.
"""

# ruff: noqa: TRY003 - diagnostics carry the failing step and input values
from __future__ import annotations

import argparse
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
from collections import deque
from collections.abc import Callable, Collection, Iterator, Mapping
from copy import deepcopy
from pathlib import Path
from typing import Any, TypedDict

if __package__:
    from . import check_tla
else:
    import check_tla

_ROOT = Path(__file__).resolve().parents[1]
DEFAULT_PIN = _ROOT / "config" / "tla" / "tla2tools.pin.json"
DEFAULT_SPECS = _ROOT / "docs" / "specs" / "tla"
DEFAULT_TIMEOUT = 120
_IDENT = r"[A-Za-z_][A-Za-z_0-9]*"
_ACTION_NAME = re.compile(rf"{_IDENT}(?:!{_IDENT})*")
_STATE_LINE = re.compile(r"^[ \t]*State(?![A-Za-z_0-9]*[ \t]*=)[^\r\n]*", re.MULTILINE)
_STATE_HEADER = re.compile(r"[ \t]*State ([^:\r\n]+):[ \t]*(.*)")
_INITIAL_VIOLATION = re.compile(rf"^Error: Invariant {_IDENT} is violated by the initial state:\r?$", re.MULTILINE)
_POSITION = r"line [0-9]+, col [0-9]+"
_LABEL = re.compile(rf"<({_ACTION_NAME.pattern})(?: {_POSITION}(?: to {_POSITION})?(?: of module {_IDENT})?)?>")
_STRAY_LABEL = re.compile(r"(?<!<)<(?!<)[^<>\r\n]+>(?!>)")
_ASSIGNMENT = re.compile(rf"^[ \t]*(?:/\\[ \t]+)?({_IDENT})[ \t]*=[ \t]*", re.MULTILINE)
_TOKEN = re.compile(rf'"(?:\\.|[^"\\])*"|<<|>>|\|->|[][{{}},]|-?\d+|{_IDENT}')
_NO_DUMP = re.compile(r"^Error: (?:Error: )?unrecognized option: -dumpTrace\s*$", re.MULTILINE | re.IGNORECASE)
_SOCKET_DENIED = re.compile(r"java\.net\.SocketException: (?:Operation not permitted|Permission denied)\b")


class TraceFormatError(ValueError):
    """The trace cannot be interpreted as a finite sequence of full states."""


class TraceReplayError(AssertionError):
    """An adapter refused an action or diverged from the expected state."""


class TLCTraceError(RuntimeError):
    """TLC could not produce a trusted trace."""


class TLCUnavailable(TLCTraceError):
    """The runtime is missing or cannot open its local model-checking socket."""


class TraceStep(TypedDict):
    state: int
    action: str
    vars: dict[str, Any]


def _validate_trace(steps: object) -> list[TraceStep]:
    if not isinstance(steps, list) or not steps:
        raise TraceFormatError("expected a non-empty trace")
    for index, step in enumerate(steps, 1):
        if not isinstance(step, dict):
            raise TraceFormatError(f"step {index} (<missing action>): expected a state record")
        state, action, values = step.get("state"), step.get("action"), step.get("vars")
        location = f"step {index} ({action or '<missing action>'})"
        if type(state) is not int or state != index:
            raise TraceFormatError(f"{location}: expected state {index}, got {state!r}")
        if not isinstance(action, str) or not _ACTION_NAME.fullmatch(action):
            raise TraceFormatError(f"{location}: expected a named action")
        if index == 1 and action != "Init":
            raise TraceFormatError(f"{location}: first state must be Init")
        if index > 1 and action == "Init":
            raise TraceFormatError(f"{location}: Init is only allowed in the first state")
        if not isinstance(values, dict) or not all(isinstance(key, str) for key in values):
            raise TraceFormatError(f"{location}: expected a variable object")
        if values.keys() != steps[0]["vars"].keys():
            missing = sorted(steps[0]["vars"].keys() - values.keys())
            extra = sorted(values.keys() - steps[0]["vars"].keys())
            raise TraceFormatError(f"{location}: variable set changed, missing {missing!r}, unexpected {extra!r}")
    return steps


def _unique_object(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    values = {}
    for name, value in pairs:
        if name in values:
            raise TraceFormatError(f"duplicate JSON field {name!r}")
        values[name] = value
    return values


def _reject_json_constant(constant: str) -> None:
    raise TraceFormatError(f"invalid trace JSON constant: {constant}")


def _from_counterexample(data: dict[str, Any]) -> list[TraceStep]:
    # TLC's native JSON is a graph: state tuples and edges (source, action, target).
    graph = data.get("counterexample")
    if (
        not isinstance(graph, dict)
        or not isinstance(graph.get("state"), list)
        or not isinstance(graph.get("action"), list)
    ):
        raise TraceFormatError("expected TLC counterexample.state and counterexample.action arrays")
    states = graph["state"]
    if any(not isinstance(pair, list) or len(pair) != 2 or type(pair[0]) is not int for pair in states):
        raise TraceFormatError("expected numbered TLC state tuples")
    states = sorted(states, key=lambda pair: pair[0])
    actions = {1: "Init"}
    for edge in graph["action"]:
        if (
            not isinstance(edge, list)
            or len(edge) != 3
            or not all(
                isinstance(pair, list) and len(pair) == 2 and type(pair[0]) is int for pair in (edge[0], edge[2])
            )
        ):
            raise TraceFormatError("expected TLC edge (source, action, target)")
        source, label, target = edge
        a, b = source[0], target[0]
        name = label.get("name") if isinstance(label, dict) else None
        if not (1 <= a < len(states) and b == a + 1) or b in actions:
            raise TraceFormatError(f"step {b} ({name}): expected a unique forward edge, got {a} -> {b}")
        if _differences(states[a - 1], source, "source") or _differences(states[b - 1], target, "target"):
            raise TraceFormatError(f"step {b} ({name}): edge endpoints disagree with numbered states")
        actions[b] = name
    return [{"state": n, "action": actions.get(index), "vars": values} for index, (n, values) in enumerate(states, 1)]


def _tla_value(text: str) -> Any:
    tokens = deque(_TOKEN.findall(text))
    if _TOKEN.sub("", text).strip():
        raise TraceFormatError(f"unsupported TLC value {text.strip()!r}")

    def take() -> str:
        if not tokens:
            raise TraceFormatError("incomplete TLC value")
        return tokens.popleft()

    def require(token: str) -> None:
        actual = take()
        if actual != token:
            raise TraceFormatError(f"expected {token!r}, got {actual!r}")

    def items(end: str, read: Callable[[], Any]) -> Iterator[Any]:
        if tokens and tokens[0] == end:
            take()
            return
        while True:
            yield read()
            separator = take()
            if separator == end:
                return
            if separator != ",":
                raise TraceFormatError(f"expected a comma or {end!r}, got {separator!r}")

    def field() -> tuple[str, Any]:
        name = take()
        if name.startswith('"'):
            name = json.loads(name)
        elif not re.fullmatch(_IDENT, name):
            raise TraceFormatError(f"invalid record field {name!r}")
        require("|->")
        return name, value()

    def value() -> Any:
        symbol = take()
        if symbol in {"<<", "{"}:
            return list(items({"<<": ">>", "{": "}"}[symbol], value))
        if symbol == "[":
            return _unique_object(list(items("]", field)))
        if symbol in {"TRUE", "FALSE"}:
            return symbol == "TRUE"
        if symbol.startswith('"'):
            return json.loads(symbol)
        if re.fullmatch(r"-?\d+", symbol):
            return int(symbol)
        if re.fullmatch(_IDENT, symbol):
            return symbol
        raise TraceFormatError(f"unexpected TLC value token {symbol!r}")

    result = value()
    if tokens:
        raise TraceFormatError(f"unexpected tokens after TLC value: {list(tokens)!r}")
    return result


def _from_text(output: str) -> list[TraceStep]:
    if re.search(r"^[ \t]*(?:State [0-9]+:[ \t]*)?Back to state [0-9]+", output, re.MULTILINE):
        raise TraceFormatError("TLC back-to-state edges cannot be replayed as a finite trace")
    # Collect state-like lines first, so malformed headers in a footer cannot
    # disappear between valid states or after the last state.
    headers = list(_STATE_LINE.finditer(output))
    if not headers and (violation := _INITIAL_VIOLATION.search(output)):
        # TLC 2.19 prints the initial state's assignments without a State header.
        output = f"{output[: violation.end()]}\nState 1: <Initial predicate>{output[violation.end() :]}"
        headers = list(_STATE_LINE.finditer(output))
    preamble_end = headers[0].start() if headers else len(output)
    if stray := _STRAY_LABEL.search(output, 0, preamble_end):
        raise TraceFormatError(f"unexpected TLC label outside a state header: {stray[0]!r}")
    steps: list[TraceStep] = []
    for index, header in enumerate(headers):
        parsed = _STATE_HEADER.fullmatch(header[0])
        if parsed is None:
            raise TraceFormatError(f"malformed TLC state header: {header[0].strip()!r}")
        number, label = parsed.groups()
        label = label.rstrip(" \t")
        location = f"step {index + 1} ({label or '<missing action>'})"
        action = _LABEL.fullmatch(label)
        if label == "<Initial predicate>":
            name = "Init"
        elif action is not None:
            name = action[1]
        else:
            raise TraceFormatError(f"{location}: expected a named TLC action")
        if not number.isascii() or not number.isdecimal():
            raise TraceFormatError(f"{location}: invalid state number {number!r}")
        end = headers[index + 1].start() if index + 1 < len(headers) else len(output)
        block, *footer = re.split(r"\n[ \t\r]*\n", output[header.end() : end].lstrip("\r\n"), maxsplit=1)
        if footer and _ASSIGNMENT.search(footer[0]):
            raise TraceFormatError(f"{location}: unexpected state assignment after a blank line")
        if footer and (stray := _STRAY_LABEL.search(footer[0])):
            raise TraceFormatError(f"{location}: unexpected TLC label outside a state header: {stray[0]!r}")
        assignments = list(_ASSIGNMENT.finditer(block))
        if not assignments or block[: assignments[0].start()].strip():
            raise TraceFormatError(f"{location}: missing TLC state assignments")
        values: dict[str, Any] = {}
        for offset, assignment in enumerate(assignments):
            variable = assignment[1]
            if variable in values:
                raise TraceFormatError(f"{location}: duplicate variable {variable!r}")
            stop = assignments[offset + 1].start() if offset + 1 < len(assignments) else len(block)
            try:
                values[variable] = _tla_value(block[assignment.end() : stop])
            except ValueError as exc:
                raise TraceFormatError(f"{location}: {variable}: {exc}") from exc
        steps.append({"state": int(number), "action": name, "vars": values})
    return steps


def parse_trace(document: str) -> list[TraceStep]:
    """Read replay JSON, TLC counterexample JSON, or a full TLC text trace."""
    if not document.lstrip().startswith(("[", "{")):
        return _validate_trace(_from_text(document))
    try:
        data = json.loads(document, object_pairs_hook=_unique_object, parse_constant=_reject_json_constant)
    except json.JSONDecodeError as exc:
        raise TraceFormatError(f"invalid trace JSON: {exc}") from exc
    return _validate_trace(_from_counterexample(data) if isinstance(data, dict) else data)


def _differences(expected: Any, observed: Any, path: str = "") -> list[str]:
    if isinstance(expected, dict) and isinstance(observed, dict):
        differences = []
        for key in sorted(expected.keys() | observed.keys(), key=repr):
            name = f"{path}.{key}" if path else str(key)
            if key not in observed:
                differences.append(f"{name}: expected {expected[key]!r}, observed <missing>")
            elif key not in expected:
                differences.append(f"{name}: expected <missing>, observed {observed[key]!r}")
            else:
                differences.extend(_differences(expected[key], observed[key], name))
        return differences
    if isinstance(expected, list) and isinstance(observed, list) and len(expected) == len(observed):
        return [
            diff
            for index, (left, right) in enumerate(zip(expected, observed, strict=True))
            for diff in _differences(left, right, f"{path}[{index}]")
        ]
    if type(expected) is not type(observed) or expected != observed:
        return [f"{path}: expected {expected!r}, observed {observed!r}"]
    return []


class TraceReplayDriver:
    """Apply every action to an adapter and compare its full observation."""

    def __init__(
        self,
        adapter: Callable[[int, str, dict[str, Any]], Mapping[str, Any]],
        *,
        actions: Collection[str],
    ) -> None:
        self._adapter = adapter
        self._actions = frozenset(actions)

    def replay(self, trace: list[TraceStep]) -> None:
        """Check action names and continuity before invoking the one-based adapter."""
        for step in _validate_trace(trace):
            if step["action"] not in self._actions:
                raise TraceReplayError(f"step {step['state']} ({step['action']}): unknown action")
        for step in trace:
            index, action, expected = step["state"], step["action"], step["vars"]
            location = f"step {index} ({action})"
            try:
                observed = self._adapter(index, action, deepcopy(expected))
            except Exception as exc:
                raise TraceReplayError(f"{location}: adapter failed: {exc}") from exc
            if not isinstance(observed, Mapping):
                raise TraceReplayError(f"{location}: expected a variable mapping, observed {observed!r}")
            differences = _differences(expected, dict(observed))
            if differences:
                raise TraceReplayError(f"{location}: projection mismatch\n" + "\n".join(differences))


def generate_trace(
    module: str,
    cfg: str,
    *,
    specs: Path = DEFAULT_SPECS,
    pin_path: Path = DEFAULT_PIN,
    java: str = "java",
    simulate: bool = False,
    seed: int = 1,
) -> list[TraceStep]:
    """Run the verified jar in scratch and extract one finite counterexample.

    Use labelled text for TLC releases without `-dumpTrace`. If model checking
    cannot open its local socket, a seeded single-worker simulation can still
    produce a witness. A run without a complete counterexample is an error.
    """
    cfg_stem = cfg.removesuffix(".cfg")
    if not re.fullmatch(_IDENT, module) or not re.fullmatch(_IDENT, cfg_stem):
        raise TLCTraceError(f"invalid TLC module or config name: {module!r}, {cfg!r}")
    config = f"{cfg_stem}.cfg"
    if not (specs / config).is_file() or not (specs / f"{module}.tla").is_file():
        raise TLCTraceError(f"missing {module}.tla or {config} in {specs}")
    try:
        pin = check_tla.load_pin(pin_path)
    except (check_tla.Refused, check_tla.Unavailable) as exc:
        raise TLCTraceError(f"{exc.reason}: {exc.detail}") from exc
    if not pin["jar"].is_file():
        raise TLCUnavailable(f"pinned TLC jar missing: {pin['jar']}")
    executable = shutil.which(os.path.expanduser(java))
    if executable is None:
        raise TLCUnavailable(f"Java executable missing: {java}")

    with tempfile.TemporaryDirectory(prefix="tla-trace-") as directory:
        work = Path(directory)
        jar = work / "tla2tools.jar"
        digest = check_tla._copy_hashing(pin["jar"], jar)
        if digest != pin["sha256"]:
            raise TLCTraceError(f"pinned jar SHA-256 mismatch: expected {pin['sha256']}, observed {digest}")
        for source in (*specs.glob("*.tla"), specs / config):
            shutil.copyfile(source, work / source.name)
        dump = work / "trace.json"
        command = [
            os.path.abspath(executable),
            "-Duser.language=en",
            "-Duser.country=US",
            *pin["java_opts"],
            f"-Djava.io.tmpdir={work}",
            "-cp",
            str(jar),
            "tlc2.TLC",
            "-workers",
            "1",
            "-seed",
            str(seed),
        ]

        def run(*options: str) -> subprocess.CompletedProcess[str]:
            # A model-checking attempt can create a timestamped state directory
            # before failing. A same-second simulation retry needs its own path.
            with tempfile.TemporaryDirectory(prefix="states-", dir=work) as state_dir:
                try:
                    return subprocess.run(  # noqa: S603 - executable resolved above, no shell
                        [*command, *options, "-metadir", state_dir, "-config", config, f"{module}.tla"],
                        cwd=work,
                        capture_output=True,
                        encoding="utf-8",
                        check=False,
                        timeout=DEFAULT_TIMEOUT,
                    )
                except subprocess.TimeoutExpired as exc:
                    raise TLCTraceError(f"{module}/{config}: TLC timed out after {DEFAULT_TIMEOUT}s") from exc

        native_json = not simulate
        if native_json:
            proc = run("-dumpTrace", "json", str(dump))
            if proc.returncode == 1 and _NO_DUMP.search(f"{proc.stdout}\n{proc.stderr}"):
                native_json = False
                proc = run()
            simulate = proc.returncode == 255 and bool(_SOCKET_DENIED.search(f"{proc.stdout}\n{proc.stderr}"))
        if simulate:
            native_json = False
            proc = run("-simulate", "num=100", "-depth", "20")
        verdict, _, _ = check_tla._parse_tlc_streams(proc.stdout, proc.stderr, proc.returncode, from_process=True)
        output = f"{proc.stdout}\n{proc.stderr}"
        if verdict == "tlc_unavailable" and _SOCKET_DENIED.search(output):
            raise TLCUnavailable(f"{module}/{config}: TLC's local socket was denied")
        if verdict.split(":", 1)[0] not in {
            "invariant_violated",
            "action_property_violated",
            "property_violated",
            "deadlock",
        }:
            raise TLCTraceError(
                f"{module}/{config}: no TLC counterexample (exit {proc.returncode}, {verdict})\n{output[-2000:]}"
            )
        if native_json and not dump.is_file():
            raise TLCTraceError(f"{module}/{config}: TLC reported a violation without a JSON dump")
        return parse_trace(dump.read_text(encoding="utf-8") if native_json else output)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--module", required=True)
    parser.add_argument("--cfg", required=True)
    parser.add_argument("--out", required=True, type=Path)
    parser.add_argument("--specs", type=Path, default=DEFAULT_SPECS)
    parser.add_argument("--pin", type=Path, default=DEFAULT_PIN)
    parser.add_argument("--java", default="java")
    parser.add_argument("--simulate", action="store_true", help="extract a seeded TLC simulation counterexample")
    parser.add_argument("--seed", type=int, default=1)
    args = parser.parse_args(argv)
    try:
        trace = generate_trace(
            args.module,
            args.cfg,
            specs=args.specs,
            pin_path=args.pin,
            java=args.java,
            simulate=args.simulate,
            seed=args.seed,
        )
        with tempfile.NamedTemporaryFile(dir=args.out.parent, encoding="utf-8", mode="w", delete=False) as stream:
            temporary = Path(stream.name)
            try:
                stream.write(json.dumps(trace, indent=2, sort_keys=True, allow_nan=False) + "\n")
                stream.close()
                temporary.replace(args.out)
            finally:
                temporary.unlink(missing_ok=True)
    except TLCUnavailable as exc:
        print(exc, file=sys.stderr)
        return 2
    except (OSError, ValueError, TLCTraceError) as exc:
        print(exc, file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
