"""Shared AST helpers for resolving simple imported calls and source locations."""

from __future__ import annotations

import ast
from collections import Counter
from collections.abc import Iterable, Iterator, Mapping


def bindings(node: ast.AST) -> Iterator[str]:
    if isinstance(node, ast.Name) and isinstance(node.ctx, (ast.Store, ast.Del)):
        yield node.id
    elif isinstance(node, ast.Attribute) and isinstance(node.ctx, (ast.Store, ast.Del)):
        if isinstance(node.value, ast.Name):
            yield node.value.id
    elif isinstance(node, ast.arg):
        yield node.arg
    elif isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
        yield node.name
    elif isinstance(node, (ast.Import, ast.ImportFrom)):
        for name in node.names:
            yield name.asname or name.name.split(".", 1)[0]
    elif isinstance(node, (ast.ExceptHandler, ast.MatchAs, ast.MatchStar)) and node.name is not None:
        yield node.name
    elif isinstance(node, ast.MatchMapping) and node.rest is not None:
        yield node.rest
    elif isinstance(node, ast.TypeAlias) and isinstance(node.name, ast.Name):
        yield node.name.id
    elif isinstance(node, (ast.TypeVar, ast.TypeVarTuple, ast.ParamSpec)):
        yield node.name
    elif isinstance(node, (ast.Global, ast.Nonlocal)):
        yield from node.names


def import_targets(
    statements: Iterable[ast.AST],
    counts: Counter[str],
    functions: Mapping[str, frozenset[str]],
) -> dict[str, str]:
    """Resolve imports whose binding names are unambiguous in the file."""
    if counts["*"]:
        return {}
    targets = {}
    for statement in statements:
        if isinstance(statement, ast.Import):
            for item in statement.names:
                alias = item.asname or item.name.split(".", 1)[0]
                if counts[alias] == 1:
                    prefix = item.asname or item.name
                    for name in functions.get(item.name, ()):
                        targets[f"{prefix}.{name}"] = item.name
        elif isinstance(statement, ast.ImportFrom) and statement.level == 0 and statement.module:
            for item in statement.names:
                alias = item.asname or item.name
                if counts[alias] != 1:
                    continue
                module = statement.module
                if item.name in functions.get(module, ()):
                    targets[alias] = module
                nested_module = f"{module}.{item.name}"
                for name in functions.get(nested_module, ()):
                    targets[f"{alias}.{name}"] = nested_module
    return targets


def module_call_names(
    nodes: list[ast.AST],
    counts: Counter[str],
    module: str,
    names: frozenset[str],
) -> set[str]:
    targets = set(import_targets(nodes, counts, {module: names}))
    if not counts[module] and not counts["*"]:
        # Also handle source snippets with no local binding for the canonical name.
        targets.update(f"{module}.{name}" for name in names)
    return targets


def qualified_name(node: ast.expr) -> str:
    parts = []
    while isinstance(node, ast.Attribute):
        parts.append(node.attr)
        node = node.value
    if isinstance(node, ast.Name):
        return ".".join([node.id, *reversed(parts)])
    return ""


def normalize_newlines(source: str) -> str:
    """Match the Python parser's physical line boundaries."""
    return source.replace("\r\n", "\n").replace("\r", "\n")
