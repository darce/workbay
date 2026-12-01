"""Check Lean proof hygiene and the commit anchors of verification specs."""

from __future__ import annotations

import re
from pathlib import PurePosixPath

from ._markdown_source import without_html_comments

_LEAN_CHECK = "lean.no-sorry-or-axiom"
_SYNC_CHECK = "formal.sync-commit-missing"
_SYNC_EVIDENCE = "Covered paths require a sync_commit with a full Git commit SHA."
_LEAN_TOKEN = re.compile(
    r"(?P<block>/-)|(?P<comment>--[^\n]*)"
    r'|\br(?P<raw_hashes>#*)"'
    r"""|"(?:\\.|[^"\\])*(?:"|\Z)|«[^»]*»|(?<![\w'])'(?:\\.|[^'\\\n])'"""
    r"|(?<![\w'.])(?P<keyword>sorry|admit|native_decide|axiom)(?![\w'])",
    re.DOTALL,
)
_BLOCK_MARKER = re.compile(r"/-|-/")
_AXIOM_APPROVAL = re.compile(r"--[ \t]*canon-lint:[ \t]*allow-axiom[ \t]+\S")
_MARKDOWN_COVERED_PATHS = re.compile(
    r"^[ \t]*(?:(?:#{1,6}|[-*])[ \t]+)?(?:\*\*|\x60)?covered[_ -]+paths(?:\*\*|\x60)?(?:[ \t]*:|[ \t]*$)",
    re.IGNORECASE,
)
_COMMIT_SHA_PATTERN = r"[0-9a-f]{40}(?:[0-9a-f]{24})?"
_COMMIT_SHA = re.compile(_COMMIT_SHA_PATTERN, re.IGNORECASE)
_MARKDOWN_SYNC_COMMIT = re.compile(
    r"""^[ \t]*(?:[-*][ \t]+)?(?:\*\*|\x60)?sync_commit(?:\*\*|\x60)?[ \t]*:[ \t]*"""
    rf"""(?:\*\*)?(?P<quote>['"\x60]?){_COMMIT_SHA_PATTERN}(?P=quote)(?:\*\*)?[ \t]*(?:#.*)?$""",
    re.IGNORECASE,
)


def _block_end(source: str, start: int) -> int:
    depth = 1
    for marker in _BLOCK_MARKER.finditer(source, start):
        depth += 1 if marker[0] == "/-" else -1
        if depth == 0:
            return marker.end()
    return len(source)


def _raw_string_end(source: str, start: int, hashes: str) -> int:
    delimiter = '"' + hashes
    while (closing := source.find(delimiter, start)) != -1:
        end = closing + len(delimiter)
        if not hashes or not source.startswith("#", end):
            return end
        start = end
    return len(source)


def _lean_findings(source: str) -> list[tuple[str, int, str]]:
    lines = source.split("\n")
    position = previous = 0
    line = 1
    keywords = []
    approvals = set()
    while token := _LEAN_TOKEN.search(source, position):
        line += source.count("\n", previous, token.start())
        previous = token.start()
        position = token.end()
        if token["block"]:
            position = _block_end(source, position)
        elif token["raw_hashes"] is not None:
            position = _raw_string_end(source, position, token["raw_hashes"])
        elif token["comment"] and _AXIOM_APPROVAL.match(token[0]):
            approvals.add(line)
        elif token["keyword"]:
            keywords.append((line, token["keyword"]))
    return [
        (_LEAN_CHECK, line, lines[line - 1].strip()[:240])
        for line, word in keywords
        if word != "axiom" or line not in approvals
    ]


def _markdown_sync_findings(source: str) -> list[tuple[str, int, str]]:
    lines = without_html_comments(source).split("\n")
    covered_paths = next((index for index, line in enumerate(lines, 1) if _MARKDOWN_COVERED_PATHS.match(line)), None)
    if covered_paths is None or any(_MARKDOWN_SYNC_COMMIT.fullmatch(line) for line in lines):
        return []
    return [(_SYNC_CHECK, covered_paths, _SYNC_EVIDENCE)]


def _yaml_sync_findings(source: str) -> list[tuple[str, int, str]]:
    try:
        import yaml
    except ModuleNotFoundError as exc:
        msg = "The formal-hygiene YAML check requires PyYAML from the WorkBay runtime"
        raise ValueError(msg) from exc

    try:
        document = yaml.safe_load(source)
        if not isinstance(document, (dict, list)):
            return []

        # The composed nodes retain the key locations omitted by safe_load.
        loader = yaml.SafeLoader(source)
        try:
            pending = [(document, loader.get_single_node())]
            seen = set()
            findings = []
            while pending:
                value, node = pending.pop()
                if id(value) in seen:
                    continue
                seen.add(id(value))
                if isinstance(value, dict):
                    loader.flatten_mapping(node)
                    fields = {loader.construct_object(key): (key, child) for key, child in node.value}
                    if "covered_paths" in value:
                        commit = value.get("sync_commit")
                        if type(commit) is int:
                            # Keep the original spelling of a SHA that YAML treats as an integer.
                            commit = fields["sync_commit"][1].value
                        if not isinstance(commit, str) or not _COMMIT_SHA.fullmatch(commit):
                            key, _ = fields["covered_paths"]
                            findings.append((_SYNC_CHECK, key.start_mark.line + 1, _SYNC_EVIDENCE))
                    pending.extend((child, fields[key][1]) for key, child in value.items())
                elif isinstance(value, list):
                    pending.extend(zip(value, node.value, strict=True))
            return sorted(findings, key=lambda finding: finding[1])
        finally:
            loader.dispose()
    except yaml.YAMLError as exc:
        msg = "Invalid formal verification YAML"
        raise ValueError(msg) from exc


def scan(source: str, check_ids: frozenset[str], *, path: str) -> list[tuple[str, int, str]]:
    suffix = PurePosixPath(path).suffix.lower()
    source = source.replace("\r\n", "\n").replace("\r", "\n")
    if suffix == ".lean" and _LEAN_CHECK in check_ids:
        return _lean_findings(source)
    if _SYNC_CHECK in check_ids:
        if suffix == ".md":
            return _markdown_sync_findings(source)
        if suffix in {".yaml", ".yml"}:
            return _yaml_sync_findings(source)
    return []
