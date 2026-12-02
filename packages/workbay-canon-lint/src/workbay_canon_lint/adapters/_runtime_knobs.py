"""Find literal runtime overrides without a nearby benchmark reference."""

from __future__ import annotations

import ast
import re
import tokenize
from collections import Counter
from collections.abc import Iterator
from io import StringIO

from ._python_source import module_call_names, qualified_name

_MEMORY_SWITCHES = {"enable_cpu_mem_arena", "enable_mem_pattern"}
_THREAD_COUNTS = {"intra_op_num_threads", "inter_op_num_threads"}
_ANCHOR = re.compile(
    r"\b(?:(?:bench|benchmark)\s*:\s*\S|decision\s+#\s*[\w-]+|decision_id(?:\s*[:=]\s*|\s+)[\w-]+)",
    re.IGNORECASE,
)


def _knob_override(name: str | None, value: ast.expr) -> bool:
    if isinstance(value, ast.UnaryOp) and isinstance(value.op, (ast.UAdd, ast.USub)):
        return name in _THREAD_COUNTS and isinstance(value.operand, ast.Constant) and type(value.operand.value) is int
    if not isinstance(value, ast.Constant):
        return False
    literal = value.value
    if name in _MEMORY_SWITCHES:
        return literal is False
    return type(literal) is int and (name in _THREAD_COUNTS or (name == "cache_size" and literal == 0))


def _cache_override(value: ast.expr) -> bool:
    return isinstance(value, ast.Constant) and (value.value is None or (type(value.value) is int and value.value == 0))


def _attribute_or_name(target: ast.expr) -> str | None:
    if isinstance(target, ast.Attribute):
        return target.attr
    if isinstance(target, ast.Name):
        return target.id
    return None


def _overrides(nodes: list[ast.AST], counts: Counter[str]) -> Iterator[tuple[int, int]]:
    gc_calls = module_call_names(nodes, counts, "gc", frozenset({"disable"}))
    cache_calls = module_call_names(nodes, counts, "functools", frozenset({"lru_cache"}))
    if not counts["lru_cache"] and not counts["*"]:
        cache_calls.add("lru_cache")

    for node in nodes:
        if isinstance(node, ast.Call):
            name = qualified_name(node.func)
            if name in gc_calls:
                yield node.lineno, node.lineno
            if name in cache_calls and node.args and _cache_override(node.args[0]):
                yield node.args[0].lineno, node.lineno
            for keyword in node.keywords:
                if _knob_override(keyword.arg, keyword.value) or (
                    name in cache_calls and keyword.arg == "maxsize" and _cache_override(keyword.value)
                ):
                    yield keyword.lineno, node.lineno
        elif isinstance(node, (ast.Assign, ast.AnnAssign, ast.NamedExpr)) and node.value is not None:
            targets = node.targets if isinstance(node, ast.Assign) else (node.target,)
            if any(_knob_override(_attribute_or_name(target), node.value) for target in targets):
                yield node.lineno, node.value.lineno


def unbenchmarked_lines(source: str, nodes: list[ast.AST], counts: Counter[str]) -> set[int]:
    overrides = list(_overrides(nodes, counts))
    if not overrides:
        return set()

    lines = source.split("\n")
    anchors: set[int] = set()
    standalone: set[int] = set()
    for token in tokenize.generate_tokens(StringIO(source).readline):
        if token.type == tokenize.COMMENT:
            line, column = token.start
            if _ANCHOR.search(token.string):
                anchors.add(line)
            if not lines[line - 1][:column].strip():
                standalone.add(line)

    def anchored(line: int) -> bool:
        if line in anchors:
            return True
        for previous in range(line - 1, max(0, line - 3), -1):
            if previous in standalone:
                if previous in anchors:
                    return True
            elif lines[previous - 1].strip():
                break
        return False

    return {line for line, context in overrides if not (anchored(line) or anchored(context))}
