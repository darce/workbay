"""Preserve source locations while ignoring hidden Markdown comments."""

from __future__ import annotations

import re

_COMMENT = re.compile(r"<!--.*?(?:-->|\Z)", re.DOTALL)


def without_html_comments(source: str) -> str:
    return _COMMENT.sub(lambda match: "".join("\n" if char == "\n" else " " for char in match[0]), source)
