"""Check unbounded calls and suppressed errors that lose the original cause."""

from __future__ import annotations

import ast
from collections import Counter
from collections.abc import Iterator
from itertools import pairwise

from ._python_source import bindings, import_targets, module_call_names, normalize_newlines, qualified_name
from ._runtime_knobs import unbenchmarked_lines

_REQUESTS_CHECK = "python.requests-timeout"
_SILENT_CHECK = "python.silent-except"
_SUBPROCESS_CHECK = "python.subprocess-timeout"
_SUBPROCESS_FUNCTIONS = frozenset({"run", "call", "check_output", "check_call"})
_REQUESTS_FUNCTIONS = frozenset({"request", "get", "options", "head", "post", "put", "patch", "delete"})
_HTTP_FUNCTIONS = {
    "requests": _REQUESTS_FUNCTIONS,
    "httpx": _REQUESTS_FUNCTIONS | {"stream"},
    "urllib.request": frozenset({"urlopen"}),
}


def _unbounded(call: ast.Call, library: str) -> bool:
    for keyword in call.keywords:
        if keyword.arg == "timeout":
            value = keyword.value
            if isinstance(value, ast.Constant):
                return value.value is None
            if isinstance(value, ast.Tuple) and len(value.elts) == 2:
                return any(isinstance(item, ast.Constant) and item.value is None for item in value.elts)
            return False
    if any(keyword.arg is None for keyword in call.keywords):
        return False
    if library == "urllib.request":
        if any(isinstance(arg, ast.Starred) for arg in call.args):
            return False
        if len(call.args) >= 3:
            timeout = call.args[2]
            return isinstance(timeout, ast.Constant) and timeout.value is None
    return True


def _missing_subprocess_timeout(call: ast.Call) -> bool:
    for keyword in call.keywords:
        if keyword.arg == "timeout":
            return isinstance(keyword.value, ast.Constant) and keyword.value.value is None
    return True


def _silent_handler(node: ast.ExceptHandler, bindings: Counter[str]) -> bool:
    broad = node.type is None or (
        isinstance(node.type, ast.Name)
        and node.type.id in {"Exception", "BaseException"}
        and bindings[node.type.id] == 0
    )
    return broad and len(node.body) == 1 and isinstance(node.body[0], ast.Pass)


def _lost_error_handlers(body: list[ast.stmt], bindings: Counter[str]) -> Iterator[ast.ExceptHandler]:
    for attempt, following in pairwise(body):
        if not isinstance(attempt, ast.Try) or attempt.orelse or attempt.finalbody:
            continue
        if len(attempt.body) != 1 or len(attempt.handlers) != 1 or not isinstance(following, ast.Return):
            continue
        assignment = attempt.body[0]
        handler = attempt.handlers[0]
        if not isinstance(assignment, ast.Assign) or len(assignment.targets) != 1:
            continue
        target = assignment.targets[0]
        if not isinstance(target, ast.Name) or not isinstance(following.value, ast.Name):
            continue
        if target.id != following.value.id or bindings[target.id] != 1:
            continue
        if isinstance(assignment.value, (ast.Call, ast.Await)) and _silent_handler(handler, bindings):
            yield handler


def scan(source: str, check_ids: frozenset[str]) -> list[tuple[str, int, str]]:
    """Return only observations in the supported static subset."""
    tree = ast.parse(source)
    nodes = list(ast.walk(tree))
    counts = Counter(name for node in nodes for name in bindings(node))
    http_targets = import_targets(tree.body, counts, _HTTP_FUNCTIONS) if _REQUESTS_CHECK in check_ids else {}
    subprocess_targets = (
        module_call_names(nodes, counts, "subprocess", _SUBPROCESS_FUNCTIONS)
        if _SUBPROCESS_CHECK in check_ids
        else set()
    )
    source = normalize_newlines(source)
    lines = source.split("\n")
    knob_check = "python.unbenchmarked-runtime-knob"
    findings = (
        [(knob_check, line, lines[line - 1].strip()[:240]) for line in unbenchmarked_lines(source, nodes, counts)]
        if knob_check in check_ids
        else []
    )
    for node in nodes:
        if isinstance(node, ast.Call) and (http_targets or subprocess_targets):
            name = qualified_name(node.func)
            library = http_targets.get(name)
            if library and _unbounded(node, library):
                findings.append((_REQUESTS_CHECK, node.lineno, lines[node.lineno - 1].strip()[:240]))
            if name in subprocess_targets and _missing_subprocess_timeout(node):
                findings.append((_SUBPROCESS_CHECK, node.lineno, lines[node.lineno - 1].strip()[:240]))
        elif _SILENT_CHECK in check_ids and isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
            for handler in _lost_error_handlers(node.body, counts):
                findings.append((_SILENT_CHECK, handler.lineno, lines[handler.lineno - 1].strip()[:240]))
    return sorted(findings, key=lambda item: (item[1], item[0]))
