"""Cache exclusion facts only. Callers must verify every returned source record."""

import json
import os
import stat
import sys
import tempfile
from contextlib import suppress
from pathlib import Path
from typing import NamedTuple

from . import invocation_disposition

_HEADER = {"schema": "workbay/pass-branch-index@1"}


class _Fact(NamedTuple):
    signature: tuple[int, ...]
    branch: str | None  # Unknown or publication busy cannot exclude any branch.
    dispatch_id: str | None  # None is unknown, "" also represents absent/null.


def _safe(info: os.stat_result) -> bool:
    return (
        stat.S_ISREG(info.st_mode)
        and info.st_nlink == 1
        and info.st_uid == os.getuid()
        and not info.st_mode & (stat.S_IWGRP | stat.S_IWOTH)
    )


def _classify(path: Path, signature: tuple[int, ...]) -> _Fact | None:
    from .offload_pass import _PUBLICATION_BUSY_REASON
    from .review_ratchet import RatchetRefused, _historical_pass_branch

    record = invocation_disposition._json(invocation_disposition.regular_bytes(path))
    result = record.get("result")
    branch = None
    if not (isinstance(result, dict) and result.get("error") == _PUBLICATION_BUSY_REASON):
        with suppress(RatchetRefused):
            branch = _historical_pass_branch(record)
    dispatch = record.get("review_cycle_dispatch_id")
    if dispatch is None:
        dispatch = ""
    elif not isinstance(dispatch, str):
        dispatch = None
    if branch is None and dispatch is None:
        return None
    return _Fact(signature, branch, dispatch)


def _load(index: Path) -> dict[str, _Fact]:
    try:
        if not _safe(index.lstat()):
            return {}
        raw = invocation_disposition.regular_bytes(index, limit=sys.maxsize)
        header, *rows = raw.splitlines()
        if not raw.endswith(b"\n") or invocation_disposition._json(header) != _HEADER:
            return {}
        facts = {}
        for line in rows:
            row = invocation_disposition._json(line)
            name, signature = row["name"], row["signature"]
            branch, dispatch = row["branch"], row["dispatch_id"]
            if (
                not isinstance(name, str)
                or name in facts
                or not isinstance(signature, list)
                or len(signature) != 4
                or any(type(value) is not int for value in signature)
                or (branch is not None and (not isinstance(branch, str) or not branch))
                or (dispatch is not None and not isinstance(dispatch, str))
            ):
                return {}
            facts[name] = _Fact(tuple(signature), branch, dispatch)
        return facts
    except (OSError, ValueError, KeyError):
        return {}


def _save(index: Path, facts: dict[str, _Fact]) -> None:
    try:
        index.parent.mkdir(mode=0o700, exist_ok=True)
        if not stat.S_ISDIR(index.parent.lstat().st_mode):
            return
        stream = tempfile.NamedTemporaryFile(dir=index.parent, mode="w", encoding="ascii", delete=False)
        try:
            with stream:
                stream.write(json.dumps(_HEADER) + "\n")
                for name, fact in facts.items():
                    stream.write(json.dumps({"name": name, **fact._asdict()}) + "\n")
            os.replace(stream.name, index)
        except OSError:
            os.unlink(stream.name)
    except OSError:
        pass  # Publication and other readers never wait for a cache write.


def passes_to_read(state_dir: Path, *, subject_branch: str | None = None, dispatch_id: str | None = None) -> list[Path]:
    """Return source candidates for exactly one branch or dispatch query."""
    query = subject_branch if subject_branch is not None else dispatch_id
    if (subject_branch is not None and dispatch_id is not None) or not isinstance(query, str) or not query:
        raise ValueError("expected one non-empty subject_branch or dispatch_id")

    try:
        with os.scandir(state_dir) as entries:
            names = sorted(e.name for e in entries if e.name.startswith("offload-pass-") and e.name.endswith(".json"))
    except FileNotFoundError:
        return []

    index = state_dir / "offload-pass-index" / "branches.jsonl"
    cached = _load(index)
    current = {}
    candidates = []
    for name in names:
        path = state_dir / name
        fact = None
        try:
            info = path.lstat()
            if _safe(info):
                # Never attach bytes to a replacement observed after the read.
                signature = (info.st_ino, info.st_size, info.st_mtime_ns, info.st_ctime_ns)
                fact = cached.get(name)
                if fact is None or fact.signature != signature:
                    fact = _classify(path, signature)
        except (OSError, ValueError):
            fact = None
        if fact is not None:
            current[name] = fact
            known = fact.branch if subject_branch is not None else fact.dispatch_id
            if known is not None and known != query:
                continue
        candidates.append(path)

    if current != cached:
        _save(index, current)
    return candidates
