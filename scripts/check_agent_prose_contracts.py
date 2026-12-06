#!/usr/bin/env python3
"""Check WorkBay's agent-facing prose contracts.

Rules pinned by Canon v0.27.1 in meta/release-manifest.json.

[DATA-14] No dual writes (Designing Data-Intensive Applications, ch. 11).
[SERVE-03] Delete dead experimental codepaths (Hidden Technical Debt in ML Systems).
[FM-02] Context is a budget (AI Engineering).
[SECD-05] Fail-safe defaults (Security Engineering).
"""

from __future__ import annotations

import argparse
import json
import os
import re
import subprocess
from collections.abc import Iterator
from dataclasses import asdict, dataclass
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
PAYLOAD = Path("packages/workbay-system/workbay_system/payload")
INSTRUCTIONS = ("AGENTS.md", "CLAUDE.md", "packages/workbay-system/CLAUDE.md")
COMMAND_MANIFEST = PAYLOAD / "config/agent-workflows/portable_commands.json"
RETIRED_RUNBOOKS = ("docs/runbooks/remote-grok-review-lanes.md",)
HARNESS_SKILLS = (
    ".cursor/skills",
    ".claude/skills",
    ".codex/skills",
    ".agents/skills",
    ".grok/skills",
    ".github/skills",
)

_HTML_COMMENT = re.compile(r"<!--.*?-->", re.DOTALL)
_CLAUSE_BREAK = re.compile(r"[.!?;](?=\s|$)|\n(?=[ \t]*(?:\n|#{1,6}[ \t]|[-+*>][ \t]|\d+[.)][ \t]))")
_MARKDOWN_EMPHASIS = re.compile(r"[`*]+|(?<!\w)_{1,3}|_{1,3}(?!\w)")
_MCP_FIRST = re.compile(r"\bprefer\s+mcp\s+tool\s+calls\b", re.IGNORECASE)
_NEGATED_DIRECTIVE = re.compile(
    r"\b(?:(?:do|must|should)\s+not|don['\u2019]t|never|avoid)\s+"
    r"(?:(?:say|write|instruct\s+agents\s+to)\s+)?[\"“']?[ \t]*$",
    re.IGNORECASE,
)
_DEPRECATED_SYMBOL = re.compile(r"\bfind_related_prior_work\b", re.IGNORECASE)
_MCP_PRIOR_WORK_SKILLS = frozenset({"handoff-lifecycle", "incremental-implementation", "tdd"})
_REDIRECT_FROM = re.compile(
    r"\b(?:(?:(?:do|must|should)\s+not|don['\u2019]t|never)\s+(?:use|call|invoke|recommend)|"
    r"avoid|replace|retire|deprecate|instead of|rather than|replacement for|redirect from|migrate (?:away )?from)"
    r"\s+(?:(?:the|old|legacy|retired|deprecated|discontinued|tool|symbol|command)\s+)*$",
    re.IGNORECASE,
)
_RECOMMENDATION = re.compile(
    r"\b(?:use|prefer|call|invoke|run|try|recommend)\s+"
    r"(?:(?:the|old|legacy|retired|deprecated|discontinued|tool|symbol|command)\s+)*$",
    re.IGNORECASE,
)
_RETIREMENT_LABEL = re.compile(
    r"^[\s>#*+\-\d.)]*(?:\[\!\w+\]\s+)?(?:retired|deprecated|discontinued)"
    r"(?:\s+(?:tool|symbol|command))?[\s:—\u2013-]+$",
    re.IGNORECASE,
)
_RETIREMENT_STATUS = re.compile(
    r"^\s*(?:(?:(?:tool|symbol|command)\s+)?(?:is|was|has been)\s+|[(\[—\u2013-]\s*)"
    r"(?:retired|deprecated|discontinued|removed|replaced by|no longer available)\b"
    r"|^\s*(?:→|->|redirects\s+to\b)",
    re.IGNORECASE,
)
_RETIRED_HEADER = re.compile(
    r"^ {0,3}(?:>[ \t]*)?(?:(?:#{1,6}|\[![A-Z]+\])[ \t]+)?"
    r"(?:\*\*|__|[\[(])?(?:retired|discontinued)(?=$|[ \t:/—\u2013)\]*_-])",
    re.IGNORECASE,
)
_RETIRED_TITLE = re.compile(r"^ {0,3}#{1,6}[ \t]+.*(?:\[(?:retired|discontinued)\]|\((?:retired|discontinued)\))", re.I)
_FENCE = re.compile(r"^ {0,3}(?:>[ \t]*)?(\x60{3,}|~{3,})(.*)$")
_GENERATED_MARKER = re.compile(rb"<!-- (BEGIN|END) GENERATED(?:: ([\w.-]+))? -->[ \t]*")


@dataclass(frozen=True)
class Finding:
    check_id: str
    rule_id: str
    path: str
    line: int | None
    message: str


def _visible_prose(text: str) -> str:
    return _HTML_COMMENT.sub(lambda match: re.sub(r"[^\r\n]", " ", match[0]), text)


def _clauses(text: str) -> Iterator[tuple[int, str]]:
    start = 0
    line = 1
    prose = _visible_prose(text)
    for end in _CLAUSE_BREAK.finditer(prose):
        yield line, _MARKDOWN_EMPHASIS.sub("", prose[start : end.start()])
        line += prose.count("\n", start, end.end())
        start = end.end()
    yield line, _MARKDOWN_EMPHASIS.sub("", prose[start:])


def _cli_first(root: Path) -> Iterator[tuple[str, int, str]]:
    for path in INSTRUCTIONS:
        source = root / path
        if source.is_file():
            for line, clause in _clauses(source.read_text(encoding="utf-8")):
                for match in _MCP_FIRST.finditer(clause):
                    if not _NEGATED_DIRECTIVE.search(clause[: match.start()]):
                        yield (
                            path,
                            line + clause.count("\n", 0, match.start()),
                            (
                                "Use workbay <noun> <verb> --json as the primary contract (docs/workbay/instructions.md)."
                            ),
                        )


def _is_retirement_note(before: str, after: str) -> bool:
    if _REDIRECT_FROM.search(before):
        return True
    if _RECOMMENDATION.search(before):
        return False
    return bool(_RETIREMENT_LABEL.fullmatch(before) or _RETIREMENT_STATUS.match(after))


def _deprecated_retrieval(root: Path) -> Iterator[tuple[str, int, str]]:
    skills = root / PAYLOAD / "skills"
    sources = sorted([*skills.glob("*/body.md"), *skills.glob("*/skill.yaml"), *root.glob("docs/workbay/*.md")])
    for source in sources:
        mcp_skill = source.parent.parent == skills and source.parent.name in _MCP_PRIOR_WORK_SKILLS
        for line, clause in _clauses(source.read_text(encoding="utf-8")):
            for match in _DEPRECATED_SYMBOL.finditer(clause):
                before, after = clause[: match.start()], clause[match.end() :]
                if mcp_skill and (
                    (source.name == "body.md" and after.startswith("("))
                    or (source.name == "skill.yaml" and before.strip() == "-" and not after.strip())
                ):
                    continue
                if not _is_retirement_note(before, after):
                    yield (
                        source.relative_to(root).as_posix(),
                        line + clause.count("\n", 0, match.start()),
                        ("Replace find_related_prior_work with workbay search prior-work --json."),
                    )


def _has_retired_header(text: str) -> bool:
    fence = ""
    for line in _visible_prose(text).splitlines()[:15]:
        if marker := _FENCE.match(line):
            run, rest = marker.groups()
            if not fence:
                fence = run
            elif run.startswith(fence) and not rest.strip():
                fence = ""
        elif not fence and (_RETIRED_HEADER.match(line) or _RETIRED_TITLE.match(line)):
            return True
    return False


def _retired_runbooks(root: Path) -> Iterator[tuple[str, int, str]]:
    for path in RETIRED_RUNBOOKS:
        source = root / path
        if source.is_file() and not _has_retired_header(source.read_text(encoding="utf-8")):
            yield path, 1, "Add a RETIRED or DISCONTINUED notice in the first 15 lines."


def _non_generated_size(source: bytes) -> int:
    prose_size = 0
    block = None
    for line in source.splitlines(keepends=True):
        marker = _GENERATED_MARKER.fullmatch(line.rstrip(b"\r\n"))
        if marker is None:
            if block is None:
                prose_size += len(line)
            continue
        edge, name = marker.groups()
        name = name or b""
        if edge == b"BEGIN" and block is None:
            block = name
        elif edge == b"END" and block == name:
            block = None
        else:
            return len(source)
    return prose_size if block is None else len(source)


def _instruction_size(root: Path) -> Iterator[tuple[str, int, str]]:
    for path in INSTRUCTIONS:
        source = root / path
        if not source.is_file():
            continue
        contents = source.read_bytes()
        if path == "AGENTS.md":
            size, lines = len(contents), len(contents.splitlines())
            if size > 2_000 or lines > 40:
                yield path, 1, f"{size} bytes and {lines} lines against limits of 2,000 bytes and 40 lines."
        elif (size := _non_generated_size(contents)) > 600:
            yield path, 1, f"Found {size} non-generated bytes with a limit of 600."


def _retired_skill_dirs(root: Path) -> Iterator[tuple[str, None, str]]:
    manifest = json.loads((root / COMMAND_MANIFEST).read_text(encoding="utf-8"))
    commands = manifest.get("commands") if isinstance(manifest, dict) else None
    if not isinstance(commands, list):
        msg = f"{COMMAND_MANIFEST} must contain a commands list."
        raise TypeError(msg)
    retired_ids: set[str] = set()
    live_skill_slugs: set[str] = set()
    for command in commands:
        if not isinstance(command, dict) or not isinstance(command.get("command_id"), str):
            msg = f"{COMMAND_MANIFEST} contains a row without a command_id string."
            raise TypeError(msg)
        if command.get("tombstone") is True:
            retired_ids.add(command["command_id"])
            continue
        skill = command.get("skill")
        if not isinstance(skill, str) or not skill.strip():
            msg = f"{COMMAND_MANIFEST} contains a live command without a skill slug."
            raise TypeError(msg)
        live_skill_slugs.add(skill)
    retired_only_slugs = retired_ids - live_skill_slugs

    # NUL termination preserves names with spaces, tabs, newlines or non-UTF-8 bytes.
    result = subprocess.run(  # noqa: S603
        ["git", "ls-files", "-z", "--cached", "--", *HARNESS_SKILLS],  # noqa: S607
        cwd=root,
        capture_output=True,
        check=True,
        timeout=15,
    )
    for path in sorted(set(os.fsdecode(result.stdout).split("\0"))):
        parts = path.split("/")
        if len(parts) >= 3 and "/".join(parts[:2]) in HARNESS_SKILLS and parts[2] in retired_only_slugs:
            yield path, None, f"Remove the tracked skill directory for retired command /{parts[2]}."


CHECKS = (
    ("cli-first", "DATA-14", _cli_first),
    ("deprecated-retrieval", "SERVE-03", _deprecated_retrieval),
    ("retired-runbook", "SERVE-03", _retired_runbooks),
    ("instruction-size", "FM-02", _instruction_size),
    ("retired-skill-dir", "SECD-05", _retired_skill_dirs),
)


def check_repo(root: Path) -> list[Finding]:
    findings = []
    for check_id, rule_id, check in CHECKS:
        try:
            findings.extend(Finding(check_id, rule_id, path, line, message) for path, line, message in check(root))
        except subprocess.CalledProcessError as exc:
            detail = os.fsdecode(exc.stderr).strip()
            findings.append(Finding(check_id, rule_id, ".", None, f"Git could not list tracked paths: {detail}"))
        except (OSError, TypeError, ValueError, subprocess.TimeoutExpired) as exc:
            findings.append(Finding(check_id, rule_id, ".", None, f"Check could not complete: {exc}"))
    return findings


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n", 1)[0])
    parser.add_argument("--json", action="store_true", help="Emit a JSON report.")
    args = parser.parse_args(argv)
    findings = check_repo(ROOT)
    if args.json:
        report = {
            "ok": not findings,
            "checks_run": [check_id for check_id, _, _ in CHECKS],
            "findings": [asdict(finding) for finding in findings],
        }
        print(json.dumps(report))
    elif findings:
        for finding in findings:
            location = f"{finding.path}:{finding.line}" if finding.line is not None else finding.path
            print(f"{location} [{finding.rule_id}] {finding.message}")
    else:
        print(f"Agent prose contracts passed ({len(CHECKS)} checks).")
    return int(bool(findings))


if __name__ == "__main__":
    raise SystemExit(main())
