"""Check the neutral skill layout's prompt budget and activation guidance."""

from __future__ import annotations

import re
from collections.abc import Iterator
from pathlib import PurePosixPath

from ._markdown_source import without_html_comments

# Check ID, evidence path, 1-based line, and evidence snippet.
type SkillFinding = tuple[str, str, int, str]

_BUDGET = "skill.budget-overflow"
_NEGATIVE = "skill.missing-negative-trigger"
_STALE = "skill.stale-backend-ref"
_FILENAMES = {"skill.yaml": "body.md", "body.md": "skill.yaml"}
_DESCRIPTION_LIMIT = 400
_CHARS_PER_BUDGET_UNIT = 40
_NEGATIVE_TRIGGER = re.compile(
    r"\b(?:do\s+not\s+(?:use|invoke|apply)|when\s+not\s+to\s+(?:use|invoke|apply)|"
    r"not\s+for|skip\s+(?:this|the)\s+skill\s+(?:when|if))\b",
    re.IGNORECASE,
)
_BACKEND = re.compile(r"(?<![\w-])grok-remote(?![\w-])", re.IGNORECASE)
_DEFAULT = re.compile(r"\b(?:defaults?|recommend(?:ed|s)?|prefer(?:red|s)?|fallback|first choice)\b", re.IGNORECASE)
_RETIRED = re.compile(
    r"\b(?:retir(?:ed|ement)|discontinued|deprecated|formerly|histor(?:y|ical)|no longer|never|"
    r"(?:do not|don't)\s+(?:use|select|recommend))\b",
    re.IGNORECASE,
)
_HEADING = re.compile(r"^ {0,3}(#{1,6})[ \t]+(.+)")
_LIST_ITEM = re.compile(r"^[ \t]*(?:[-*+]|\d+[.)])[ \t]+")
_CLAUSE = re.compile(r"(?:[.!?](?=\s|$)|;)[ \t]*")
_DEFAULT_KEYS = {"agent", "backend", "default", "default_agent", "default_backend", "recommended_backend"}


def companion_path(path: str, check_ids: frozenset[str]) -> str | None:
    file = PurePosixPath(path)
    other = _FILENAMES.get(file.name)
    if other is not None and check_ids & {_BUDGET, _NEGATIVE}:
        return file.with_name(other).as_posix()
    return None


def _load_manifest(source: str) -> tuple[dict, dict[str, int], list[tuple[str, str, int]]]:
    # WorkBay's bootstrap and system dependencies provide PyYAML with workbay[canon].
    # Import it on demand so other adapters also work in standalone installations.
    try:
        import yaml
    except ModuleNotFoundError as exc:
        msg = "The skill-yaml adapter requires PyYAML from the WorkBay runtime"
        raise ValueError(msg) from exc

    try:
        loader = yaml.SafeLoader(source)
        try:
            root = loader.get_single_node()
            if root is None:
                return {}, {}, []
            is_mapping = isinstance(root, yaml.MappingNode)
            if not is_mapping:
                msg = "Expected skill.yaml to contain a mapping"
                raise ValueError(msg)
            fields = loader.construct_document(root)
            locations = {
                key.value: key.start_mark.line + 1 for key, _ in root.value if isinstance(key, yaml.ScalarNode)
            }
        finally:
            loader.dispose()
    except yaml.YAMLError as exc:
        msg = "Invalid skill.yaml"
        raise ValueError(msg) from exc

    texts = []
    pending = [("", root)]
    seen = set()
    while pending:
        key, node = pending.pop()
        if (key, id(node)) in seen:
            continue
        seen.add((key, id(node)))
        if isinstance(node, yaml.MappingNode):
            pending.extend(
                (field.value.lower().replace("-", "_"), value)
                for field, value in reversed(node.value)
                if isinstance(field, yaml.ScalarNode)
            )
        elif isinstance(node, yaml.SequenceNode):
            pending.extend((key, value) for value in reversed(node.value))
        elif node.tag == "tag:yaml.org,2002:str":
            texts.append((key, node.value, node.start_mark.line + 1))
    return fields, locations, texts


def _stale_lines(text: str, start_line: int, *, default: bool = False) -> Iterator[int]:
    start = 0
    for clause in _CLAUSE.split(text):
        backend = _BACKEND.search(clause)
        if backend and (default or _DEFAULT.search(clause)) and not _RETIRED.search(clause):
            yield start_line + text.count("\n", 0, start + backend.start())
        delimiter = _CLAUSE.match(text, start + len(clause))
        if delimiter:
            start = delimiter.end()


def _stale_body_lines(body: str) -> Iterator[int]:
    headings: list[tuple[int, str]] = []
    paragraph = []
    start = 1
    for line_number, line in enumerate([*body.split("\n"), ""], 1):
        heading = _HEADING.match(line)
        if heading or not line.strip() or _LIST_ITEM.match(line):
            if paragraph and not any(_RETIRED.search(title) for _, title in headings):
                default = bool(headings and _DEFAULT.search(headings[-1][1]))
                yield from _stale_lines("\n".join(paragraph), start, default=default)
            paragraph = []
        if heading:
            level, title = len(heading[1]), heading[2]
            headings = [(depth, parent) for depth, parent in headings if depth < level]
            headings.append((level, title))
            if not any(_RETIRED.search(parent) for _, parent in headings):
                yield from _stale_lines(title, line_number)
        elif line.strip():
            if not paragraph:
                start = line_number
            paragraph.append(line)


def scan(
    source: str,
    check_ids: frozenset[str],
    *,
    path: str,
    companion: str | None = None,
) -> list[SkillFinding]:
    file = PurePosixPath(path)
    if file.name not in _FILENAMES or not check_ids & {_BUDGET, _NEGATIVE, _STALE}:
        return []
    manifest_path = file.with_name("skill.yaml").as_posix()
    body_path = file.with_name("body.md").as_posix()
    is_manifest = file.name == "skill.yaml"
    metadata = source if is_manifest else companion
    body = companion if is_manifest else source
    fields, locations, texts = _load_manifest(metadata) if metadata is not None else ({}, {}, [])
    if body is not None:
        body = body.replace("\r\n", "\n").replace("\r", "\n")
    prose = without_html_comments(body) if body is not None else ""

    findings: list[SkillFinding] = []
    if _BUDGET in check_ids:
        description = fields.get("description")
        if is_manifest and isinstance(description, str) and len(description) > _DESCRIPTION_LIMIT:
            evidence = f"description is {len(description)} characters (limit {_DESCRIPTION_LIMIT})."
            findings.append((_BUDGET, manifest_path, locations.get("description", 1), evidence))
        budget = fields.get("context_budget")
        if body is not None and type(budget) is int and budget >= 0:
            limit = budget * _CHARS_PER_BUDGET_UNIT
            if len(body) > limit:
                line = body.count("\n", 0, limit) + 1
                findings.append((_BUDGET, body_path, line, f"body.md is {len(body)} characters (budget {limit})."))

    if _NEGATIVE in check_ids:
        has_negative_trigger = _NEGATIVE_TRIGGER.search(prose) or any(
            _NEGATIVE_TRIGGER.search(text) or (key == "negative_triggers" and text.strip()) for key, text, _ in texts
        )
        if not has_negative_trigger:
            evidence_path = manifest_path if metadata is not None else body_path
            findings.append((_NEGATIVE, evidence_path, 1, "Add an explicit negative trigger to skill.yaml or body.md."))

    if _STALE in check_ids:
        if is_manifest:
            lines = {
                line
                for key, text, line_start in texts
                if not _RETIRED.search(key.replace("_", " "))
                for line in _stale_lines(text, line_start, default=key in _DEFAULT_KEYS)
            }
        else:
            lines = set(_stale_body_lines(prose))
        findings.extend(
            (_STALE, file.as_posix(), line, "Discontinued backend grok-remote is recommended.") for line in lines
        )

    return sorted(findings, key=lambda item: (item[1], item[2], item[0]))
