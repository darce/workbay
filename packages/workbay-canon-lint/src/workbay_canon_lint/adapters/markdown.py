"""Check planning Markdown for unfinished prose and unmeasured claims."""

from __future__ import annotations

import re
from itertools import chain, pairwise
from pathlib import PurePosixPath

from ._markdown_source import FENCE, prose_lines
from ._performance_claims import NUMBER, PERF_DELTA, starts_with_measurement

_SCAFFOLD_CHECK = "markdown.finished-scaffold"
_PERF_CHECK = "markdown.unmeasured-perf-claim"
_PLACEHOLDER = re.compile(r"^ {0,3}\[insert (?:source|citation) here\][ \t]*$", re.IGNORECASE)
_DRAFT = re.compile(
    r"^\s*(?:(?:layout|status)\s*:\s*|#{1,6}\s+)(?:draft|template|proposal|awaiting triage)\b",
    re.IGNORECASE,
)
_QUALIFIER = re.compile(r"\b(?:(?:hypothesis|target)\s*:|unmeasured\b)", re.IGNORECASE)
_CLAIM = re.compile(PERF_DELTA, re.IGNORECASE)
# Keep wrapped prose and decimal measurements together within each clause.
_CLAUSE_BOUNDARY = re.compile(r";|[.!?](?=\s|$)|\n(?=[ \t]*(?:\n|(?:[-+*]|\d+[.)])[ \t]))")
_ATX_HEADING = re.compile(r"^ {0,3}(#{1,6})(?:[ \t]+|$)")
_SETEXT_UNDERLINE = re.compile(r"^ {0,3}(=+|-+)[ \t]*$")
_BENCHMARK_TITLE = re.compile(
    r"^(?:\d+[.)]?\s+)?(?:performance\s+)?"
    r"(?:benchmarks?|benchmarking|measurements?|measured results|performance results)\b",
    re.IGNORECASE,
)
_MEASURED_VALUE = re.compile(
    rf"(?<![\w.]){NUMBER}[ \t]*(?:%|ns|us|\u00b5s|ms|s|(?:nano|micro|milli)?seconds?|minutes?|"
    r"[kmgt]i?b|tok(?:ens?)?(?:/s)?|ops/s|rps|tps)(?!\w)",
    re.IGNORECASE,
)
_EVIDENCE_REFERENCE = re.compile(
    r"\bdecision[ \t]+#[0-9]+\b|\b(?:artifacts?|benchmarks?|evidence|results)/[\w./-]+\.[\w-]+\b",
    re.IGNORECASE,
)
_BASELINE = re.compile(r"\b(?:baseline|before)\b", re.IGNORECASE)
_AFTER = re.compile(r"\bafter\b", re.IGNORECASE)
_DIVIDER = re.compile(r":?-+:?")


def _scaffold_findings(source: str) -> list[tuple[str, int, str]]:
    lines = source.splitlines()
    if any(_DRAFT.match(line) for line in lines[:12]):
        return []

    fence = ""
    comment = False
    findings = []
    for index, line in enumerate(lines):
        marker = FENCE.match(line)
        if fence:
            if marker and marker[1][0] == fence[0] and len(marker[1]) >= len(fence) and not marker[2].strip():
                fence = ""
            continue
        if comment or "<!--" in line:
            if "<!--" in line:
                comment = "-->" not in line.rsplit("<!--", 1)[1]
            elif "-->" in line:
                comment = False
            continue
        if marker:
            fence = marker[1]
            continue
        previous_is_blank = index == 0 or not lines[index - 1].strip()
        next_is_blank = index + 1 == len(lines) or not lines[index + 1].strip()
        if previous_is_blank and next_is_blank and _PLACEHOLDER.fullmatch(line):
            findings.append((_SCAFFOLD_CHECK, index + 1, line.strip()))
    return findings


def _cells(line: str) -> list[str]:
    return [cell.strip() for cell in line.strip().strip("|").split("|")]


def _has_evidence_table(lines: list[str]) -> bool:
    for index, (header, divider) in enumerate(pairwise(lines)):
        if "|" not in header or "|" not in divider:
            continue
        columns, separators = _cells(header), _cells(divider)
        if len(columns) != len(separators) or not all(_DIVIDER.fullmatch(cell) for cell in separators):
            continue
        baseline = next((i for i, column in enumerate(columns) if _BASELINE.search(column)), None)
        after = next((i for i, column in enumerate(columns) if _AFTER.search(column)), None)
        if baseline is None or after is None or baseline == after:
            continue
        for row_index in range(index + 2, len(lines)):
            if "|" not in lines[row_index]:
                break
            row = _cells(lines[row_index])
            if len(row) == len(columns) and all(starts_with_measurement(row[i]) for i in (baseline, after)):
                return True
    return False


def _has_benchmark_evidence(lines: list[str]) -> bool:
    benchmark_level = None
    benchmark_prose = []
    for line, following in pairwise(chain(lines, ("",))):
        if heading := _ATX_HEADING.match(line):
            level, title = len(heading[1]), line[heading.end() :]
        elif line.strip() and (underline := _SETEXT_UNDERLINE.match(following)):
            level, title = (1 if underline[1].startswith("=") else 2), line.strip()
        else:
            if benchmark_level is None or "|" in line or _QUALIFIER.search(line):
                benchmark_prose.append("")
                continue
            if _EVIDENCE_REFERENCE.search(line):
                return True
            benchmark_prose.append(line)
            continue
        benchmark_prose.append("")
        if benchmark_level is None or level <= benchmark_level:
            benchmark_level = level if _BENCHMARK_TITLE.match(title) else None

    return any(
        _MEASURED_VALUE.search(clause) and not _CLAIM.search(clause)
        for clause in _CLAUSE_BOUNDARY.split("\n".join(benchmark_prose))
    )


def _performance_findings(source: str, path: str) -> list[tuple[str, int, str]]:
    relative = PurePosixPath(path)
    if relative.parts[:2] not in {("docs", "plans"), ("docs", "assessments")} or relative.suffix.lower() not in {
        ".md",
        ".markdown",
    }:
        return []
    lines = list(prose_lines(source))
    if _has_benchmark_evidence(lines) or _has_evidence_table(lines):
        return []
    return [
        (_PERF_CHECK, number, line.strip()[:240])
        for number, line in enumerate(lines, 1)
        if _CLAIM.search(line) and not _QUALIFIER.search(line)
    ]


def scan(source: str, check_ids: frozenset[str], *, path: str = "") -> list[tuple[str, int, str]]:
    findings = _scaffold_findings(source) if _SCAFFOLD_CHECK in check_ids else []
    if _PERF_CHECK in check_ids:
        findings.extend(_performance_findings(source, path))
    return sorted(findings, key=lambda item: (item[1], item[0]))
