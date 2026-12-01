"""Resolve bracketed citations against the authenticated release index."""

from __future__ import annotations

import ast
import io
import re
import tokenize
from collections.abc import Iterator
from pathlib import PurePosixPath

from ..canon_loader import CanonRelease
from ._python_source import normalize_newlines

_CHECK = "docs.valid-canon-ids"
_CITATION = re.compile(r"\[([A-Z][A-Z0-9]*-[0-9]+)\]")
_DOC_SUFFIXES = frozenset({".md", ".markdown", ".mdx", ".rst", ".adoc", ".txt"})
_DOCSTRING_OWNERS = (ast.Module, ast.ClassDef, ast.FunctionDef, ast.AsyncFunctionDef)


def _python_docstrings(source: str) -> Iterator[tuple[int, str]]:
    spans = []
    for node in ast.walk(ast.parse(source)):
        if isinstance(node, _DOCSTRING_OWNERS) and ast.get_docstring(node, clean=False) is not None:
            value = node.body[0].value
            spans.append(((value.lineno, value.col_offset), (value.end_lineno, value.end_col_offset)))
    pending = iter(sorted(spans))
    span = next(pending, None)
    if span is None:
        return
    # Only source string tokens in docstring expressions count. This retains the
    # physical line even when strings contain escapes or implicit concatenation.
    for token in tokenize.generate_tokens(io.StringIO(source).readline):
        if token.type != tokenize.STRING:
            continue
        line, column = token.start
        position = line, len(token.line[:column].encode("utf-8"))
        while position >= span[1]:
            span = next(pending, None)
            if span is None:
                return
        if position >= span[0]:
            yield line, token.string


def scan(source: str, check_ids: frozenset[str], *, path: str, canon: CanonRelease) -> list[tuple[str, int, str]]:
    if _CHECK not in check_ids:
        return []
    suffix = PurePosixPath(path).suffix.lower()
    source = normalize_newlines(source)
    if suffix in {".py", ".pyi"}:
        sections = _python_docstrings(source)
    elif suffix in _DOC_SUFFIXES:
        sections = iter(((1, source),))
    else:
        return []
    findings = []
    for start, text in sections:
        for line, content in enumerate(text.split("\n"), start):
            for match in _CITATION.finditer(content):
                rule_id = match[1]
                if rule_id in canon.rules:
                    continue
                if rule_id in canon.withdrawn:
                    detail = f"Withdrawn Canon rule ID {match[0]}."
                    if successor := canon.withdrawn[rule_id]:
                        detail += f" Use [{successor}]."
                else:
                    detail = f"Unknown Canon rule ID {match[0]}."
                findings.append((_CHECK, line, detail))
    return findings
