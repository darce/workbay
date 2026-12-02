"""Preserve source locations while ignoring hidden Markdown content."""

from __future__ import annotations

import re
from collections.abc import Iterator

_COMMENT = re.compile(r"<!--.*?(?:-->|\Z)", re.DOTALL)
FENCE = re.compile(r"^ {0,3}(\x60{3,}|~{3,})(.*)$")


def without_html_comments(source: str) -> str:
    return _COMMENT.sub(lambda match: "".join("\n" if char == "\n" else " " for char in match[0]), source)


def prose_lines(source: str) -> Iterator[str]:
    """Yield one visible line per source line, blanking fences and HTML comments."""
    fence = ""
    in_comment = False
    for source_line in source.splitlines():
        line = source_line
        marker = FENCE.match(line)
        if fence:
            if marker and marker[1][0] == fence[0] and len(marker[1]) >= len(fence) and not marker[2].strip():
                fence = ""
            yield ""
            continue
        if marker and not in_comment:
            fence = marker[1]
            yield ""
            continue

        if in_comment:
            _, close, line = line.partition("-->")
            if not close:
                yield ""
                continue
            in_comment = False
        visible, start, remainder = line.partition("<!--")
        while start:
            _, close, remainder = remainder.partition("-->")
            if not close:
                in_comment = True
                break
            text, start, remainder = remainder.partition("<!--")
            visible += " " + text
        yield visible
