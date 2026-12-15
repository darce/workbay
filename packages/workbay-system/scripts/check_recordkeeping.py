#!/usr/bin/env python3
"""Lint workflow source files for recordkeeping discipline (internal).

Two regressions are caught:

1. ``record_decision`` calls outside slice/blocker/explicit-checkpoint
   contexts. Per-file-write decisions inflate the decision ledger and
   are explicitly disallowed.
2. ``make dashboard`` in skill and workflow sources; the target is retired.
"""

from __future__ import annotations

import argparse
import re
import sys
from pathlib import Path

DEFAULT_ROOT = Path(__file__).resolve().parents[1]
MAX_SOURCE_BYTES = 256 * 1024

PER_FILE_TRIGGER_PATTERNS = (
    re.compile(r"after each (file|write|edit)", re.IGNORECASE),
    re.compile(r"per[\s-](file|write|edit)", re.IGNORECASE),
    re.compile(r"every (file|write|edit)", re.IGNORECASE),
    re.compile(r"for each (file|write|edit)", re.IGNORECASE),
    re.compile(r"on each (file|write|edit)", re.IGNORECASE),
)
PER_FILE_WRITE_PATTERN = re.compile(r"\brecord_decision\s*\(", re.IGNORECASE)


def _parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=DEFAULT_ROOT)
    return parser.parse_args()


def _iter_source_files(root: Path) -> list[Path]:
    files = sorted((root / "skills").glob("*/body.md"))
    prompts_root = root / "config" / "agent-workflows" / "prompts"
    if prompts_root.is_dir():
        files.extend(sorted(prompts_root.rglob("*.md")))
    return files


def _record_decision_in_per_file_context(text: str) -> list[tuple[int, str]]:
    """Return (line_number, snippet) tuples for offending record_decision mentions."""

    issues: list[tuple[int, str]] = []
    lines = text.splitlines()
    for line_no, line in enumerate(lines, start=1):
        if not PER_FILE_WRITE_PATTERN.search(line):
            continue
        window_start = max(0, line_no - 5)
        window_end = min(len(lines), line_no + 5)
        window_text = "\n".join(lines[window_start:window_end])
        if any(pattern.search(window_text) for pattern in PER_FILE_TRIGGER_PATTERNS):
            issues.append((line_no, line.strip()))
    return issues


def check_root(root: Path) -> list[str]:
    errors: list[str] = []
    for path in _iter_source_files(root):
        if path.stat().st_size > MAX_SOURCE_BYTES:
            continue
        text = path.read_text(encoding="utf-8-sig")
        rel = path.relative_to(root)

        for line_no, line in enumerate(text.splitlines(), start=1):
            if re.search(r"\bmake\s+dashboard\b", line, re.IGNORECASE):
                errors.append(
                    f"{rel}:{line_no}: make dashboard is retired; remove this invocation. "
                    f"Snippet: {line.strip()[:120]}"
                )

        for line_no, snippet in _record_decision_in_per_file_context(text):
            errors.append(
                f"{rel}:{line_no}: record_decision outside slice/blocker boundary — "
                f"record decisions only at close_slice / blocker / explicit checkpoint contexts. "
                f"Snippet: {snippet[:120]}"
            )

    return errors


def main() -> int:
    args = _parse_args()
    errors = check_root(args.root)
    if errors:
        print("recordkeeping check failed:", file=sys.stderr)
        for error in errors:
            print(f"  - {error}", file=sys.stderr)
        return 1
    print("recordkeeping check: OK")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
