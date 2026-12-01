"""Check explicit trust and deserialization settings at model-loading calls."""

from __future__ import annotations

import ast
from collections import Counter

from ._python_source import bindings, module_call_names, normalize_newlines, qualified_name

_TRUST_CHECK = "python.no-trust-remote-code"
_TORCH_CHECK = "python.unsafe-torch-load"
_TORCH_FUNCTIONS = frozenset({"load"})


def _true_keyword(node: ast.Call, arg: str) -> ast.keyword | None:
    for keyword in node.keywords:
        if keyword.arg == arg and isinstance(keyword.value, ast.Constant) and keyword.value.value is True:
            return keyword
    return None


def scan(source: str, check_ids: frozenset[str]) -> list[tuple[str, int, str]]:
    if not check_ids & {_TRUST_CHECK, _TORCH_CHECK}:
        return []
    nodes = list(ast.walk(ast.parse(source)))
    torch_targets = set()
    if _TORCH_CHECK in check_ids:
        counts = Counter(name for node in nodes for name in bindings(node))
        torch_targets = module_call_names(nodes, counts, "torch", _TORCH_FUNCTIONS)
    lines = normalize_newlines(source).split("\n")
    findings = []
    for node in nodes:
        if not isinstance(node, ast.Call):
            continue
        if _TRUST_CHECK in check_ids and (keyword := _true_keyword(node, "trust_remote_code")):
            findings.append((_TRUST_CHECK, keyword.lineno, lines[keyword.lineno - 1].strip()[:240]))
        if torch_targets and qualified_name(node.func) in torch_targets and not _true_keyword(node, "weights_only"):
            findings.append((_TORCH_CHECK, node.lineno, lines[node.lineno - 1].strip()[:240]))
    return sorted(findings, key=lambda item: (item[1], item[0]))
