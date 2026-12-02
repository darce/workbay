"""Deterministic tool-output elision and build-log evidence preservation."""

from __future__ import annotations

import hashlib
import os
import re
import stat
from collections.abc import Iterable, Iterator
from contextlib import contextmanager
from pathlib import Path
from tempfile import NamedTemporaryFile
from typing import BinaryIO

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

_MAX_EXCERPT_BYTES = 1024
_HANDLE_PREFIX = "wb-handle://"
_HANDLE = re.compile(r"wb-handle://([0-9a-f]{16})")


class ToolOutputHandle(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    handle_id: str
    sha256: str = Field(pattern=r"^[0-9a-f]{64}$")
    byte_length: int = Field(ge=0)
    excerpt: str
    line_count: int = Field(ge=0)
    tool_name: str
    created_turn: int = Field(ge=0)

    @field_validator("excerpt")
    @classmethod
    def _validate_excerpt(cls, excerpt: str) -> str:
        if len(excerpt.encode("utf-8")) > _MAX_EXCERPT_BYTES:
            message = f"excerpt exceeds {_MAX_EXCERPT_BYTES} UTF-8 bytes"
            raise ValueError(message)
        return excerpt

    @model_validator(mode="after")
    def _validate_handle_id(self) -> ToolOutputHandle:
        if self.handle_id != f"{_HANDLE_PREFIX}{self.sha256[:16]}":
            message = "handle_id must match the SHA-256 prefix"
            raise ValueError(message)
        return self


class ElisionPolicy(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    full_turns: int = Field(default=2, ge=1)
    max_inline_bytes: int = Field(default=2048, ge=0)
    max_excerpt_bytes: int = Field(default=_MAX_EXCERPT_BYTES, ge=0, le=_MAX_EXCERPT_BYTES)


_DEFAULT_ELISION_POLICY = ElisionPolicy()


@contextmanager
def _open_blob(path: Path) -> Iterator[BinaryIO]:
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    try:
        if not stat.S_ISREG(os.fstat(fd).st_mode):
            message = "tool output blob must be a regular file"
            raise ValueError(message)
        with os.fdopen(fd, "rb", closefd=False) as stream:
            yield stream
    finally:
        os.close(fd)


def _persist_blob(store_dir: Path, sha256: str, payload: bytes) -> None:
    store_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
    path = store_dir / sha256[:16]
    if not path.exists():
        with NamedTemporaryFile(dir=store_dir, prefix=".tool-output-", delete=False) as stream:
            temporary = Path(stream.name)
            try:
                stream.write(payload)
                stream.flush()
                os.fchmod(stream.fileno(), 0o600)
                os.fsync(stream.fileno())
                # Publish atomically without replacing a concurrent writer's blob.
                try:
                    os.link(temporary, path)
                except FileExistsError:
                    pass  # Verify the winning blob below.
                else:
                    return
            finally:
                temporary.unlink(missing_ok=True)

    with _open_blob(path) as stream:
        if hashlib.file_digest(stream, "sha256").hexdigest() != sha256:
            message = f"tool output handle prefix collision or corrupt blob at {path.name}"
            raise FileExistsError(message)


def elide_tool_output(
    content: str,
    *,
    tool_name: str,
    created_turn: int,
    current_turn: int,
    policy: ElisionPolicy = _DEFAULT_ELISION_POLICY,
    store_dir: Path | None = None,
) -> str | tuple[ToolOutputHandle, str]:
    """Return inline content or a (handle, stub) pair.

    Callers omitting store_dir retain custody of the original content.
    """
    if current_turn - created_turn < policy.full_turns:
        return content
    payload = content.encode("utf-8")
    if len(payload) <= policy.max_inline_bytes:
        return content

    sha256 = hashlib.sha256(payload).hexdigest()
    # The source is valid UTF-8, so only a partial final character can be skipped.
    excerpt = payload[: policy.max_excerpt_bytes].decode("utf-8", errors="ignore")
    handle = ToolOutputHandle(
        handle_id=f"{_HANDLE_PREFIX}{sha256[:16]}",
        sha256=sha256,
        byte_length=len(payload),
        excerpt=excerpt,
        line_count=len(content.splitlines()),
        tool_name=tool_name,
        created_turn=created_turn,
    )
    if store_dir is not None:
        _persist_blob(store_dir, sha256, payload)

    stub = f"[Tool output elided | {handle.handle_id} | {handle.byte_length} bytes]"
    if excerpt:
        stub = f"{stub}\n{excerpt}"
    return handle, stub


def rehydrate_tool_output(
    handle_id: str,
    *,
    store_dir: Path,
    offset_bytes: int = 0,
    limit_bytes: int = 8192,
) -> bytes:
    """Read an exact byte range, including ranges that split UTF-8 characters."""
    match = _HANDLE.fullmatch(handle_id)
    if match is None:
        message = "invalid tool output handle"
        raise ValueError(message)
    if offset_bytes < 0 or limit_bytes < 0:
        message = "offset_bytes and limit_bytes must be non-negative"
        raise ValueError(message)

    with _open_blob(store_dir / match[1]) as stream:
        available = os.fstat(stream.fileno()).st_size - offset_bytes
        if available <= 0 or limit_bytes == 0:
            return b""
        stream.seek(offset_bytes)
        return stream.read(min(available, limit_bytes))


class LogEvidence(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    exit_code: int
    failed_tests: tuple[str, ...]
    traceback_locations: tuple[str, ...]
    error_lines: tuple[str, ...]


class LogVerificationResult(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    accepted: bool
    missing_failed_tests: tuple[str, ...]
    missing_locations: tuple[str, ...]
    exit_code_preserved: bool
    mislabeled_failed_tests: tuple[str, ...] = ()


_TERMINAL_ESCAPE = re.compile(r"\x1b(?:\[[0-?]*[ -/]*[@-~]|\][^\r\n\x07\x1b]*(?:\x07|\x1b\\))?")
_PYTEST_NODE_ID = r"(?:[A-Za-z]:)?[^:]+::[^\s\[]+(?:\[.*?\])?"
_PYTEST_SOURCE_ANNOTATION = r"(?:[ \t]+<-[ \t]+\S.*?)?"
_PYTEST_PROGRESS = r"(?:[ \t]+\[[ \t]*[0-9]+(?:%|/[0-9]+)\])?"
_PYTEST_VERBOSE_FAILURE = re.compile(
    rf"({_PYTEST_NODE_ID}){_PYTEST_SOURCE_ANNOTATION}[ \t]+(?:FAILED|ERROR){_PYTEST_PROGRESS}"
)
_TEST_FAILURES = (
    re.compile(rf"(?:FAILED|ERROR)[ \t]+({_PYTEST_NODE_ID})(?:[ \t]+-[ \t]+.*)?"),
    _PYTEST_VERBOSE_FAILURE,
    re.compile(r"test (\S+) \.\.\. FAILED"),
    re.compile(r"--- FAIL: (\S+)(?: \([^)]+\))?"),
)
_PYTHON_LOCATION = re.compile(r'\bFile "([^"]+)", line ([0-9]+)\b')
_IDENTIFIER_START = r"(?<![\w./\\:@%+~=-])"
_IDENTIFIER_END = r"(?![\w/\\@%+~=\[\-]|[.:][\w:/\\])"
_FAILURE_LABEL = r"(?i:FAILED|ERROR)\b"
_SUCCESS_STATUS = re.compile(r"\b(?:PASSED|OK|XPASS|PASS)\b", re.I)
_STATUS_SEPARATOR = r"""[ \t"'`*|:-]+"""
_STATUS_END = r"""(?=[ \t]*(?:$|[.!,;:?\[\]|)"'`*]|-[ \t]))"""
_DIAGNOSTIC_LOCATION = re.compile(
    r"""(?<![^\s(\[{"'`<=,])((?:[A-Za-z]:|file:)?[^\s"'`():<>,;=\[\]{}]+)"""
    rf"(?::([0-9]+)(?::[0-9]+)?|\(([0-9]+),[ \t]*[0-9]+\)){_IDENTIFIER_END}"
)
_ERROR_LINE = re.compile(r"\b(?:error|assert(?:ion)?|panic(?:ked)?)\b|\b\w*(?:error|exception)(?=:|$)|^E\s", re.I)
_EXIT_CODE = re.compile(
    r"\b(?:exit(?:[ _-]+(?:code|status))?|exited (?:with )?(?:code|status))[\"']?"
    r"(?:[ \t]*[:=][ \t]*|[ \t]+)([+-]?[0-9]+)(?![\w+-]|[.,][0-9])",
    re.I,
)


def _log_lines(text: str) -> Iterator[str]:
    for line in _TERMINAL_ESCAPE.sub("", text).splitlines():
        yield line.strip()


def _failed_test_match(line: str) -> re.Match[str] | None:
    for pattern in _TEST_FAILURES:
        if match := pattern.fullmatch(line):
            return match
    return None


def _traceback_locations(line: str) -> Iterator[str]:
    for path, line_number in _PYTHON_LOCATION.findall(line):
        yield f"{path}:{line_number}"
    for path, line_number, ts_line_number in _DIAGNOSTIC_LOCATION.findall(_PYTHON_LOCATION.sub("", line)):
        if "." in path or "/" in path or "\\" in path or path in ("Makefile", "Dockerfile"):
            yield f"{path}:{line_number or ts_line_number}"


def extract_log_evidence(raw_log: str, *, exit_code: int) -> LogEvidence:
    """Collect distinct pytest, Rust and Go failures and normalize frames to file:line."""
    failed_tests: dict[str, None] = {}
    locations: dict[str, None] = {}
    errors: dict[str, None] = {}
    for line in _log_lines(raw_log):
        diagnostic = line
        if match := _failed_test_match(line):
            failed_tests[match[1]] = None
            if match.re is _PYTEST_VERBOSE_FAILURE:
                # Verbose records have no separate diagnostic message.
                continue
            diagnostic = line[match.end(1) :]
        if _ERROR_LINE.search(line):
            errors[line] = None
        for location in _traceback_locations(diagnostic):
            locations[location] = None

    return LogEvidence(
        exit_code=exit_code,
        failed_tests=tuple(failed_tests),
        traceback_locations=tuple(locations),
        error_lines=tuple(errors),
    )


def _reported_exit_codes(lines: Iterable[str]) -> set[str]:
    codes = set()
    for line in lines:
        for code in _EXIT_CODE.findall(line):
            digits = code.lstrip("+-").lstrip("0")
            codes.add(("-" if digits and code.startswith("-") else "") + (digits or "0"))
    return codes


def _identifier_pattern(identifier: str) -> str:
    return rf"{_IDENTIFIER_START}{re.escape(identifier)}{_IDENTIFIER_END}"


def _reports_test_failure(text: str, test_id: str) -> bool:
    identifier = _identifier_pattern(test_id)
    prefix = rf"^(?:{_STATUS_SEPARATOR})?\b{_FAILURE_LABEL}{_STATUS_SEPARATOR}{identifier}"
    # A failure word after a node needs to end a clause or introduce details.
    suffix = rf"{identifier}{_PYTEST_SOURCE_ANNOTATION}{_STATUS_SEPARATOR}\b{_FAILURE_LABEL}{_STATUS_END}"
    return re.search(rf"{prefix}|{suffix}", text, re.MULTILINE) is not None


def _reports_test_success(line: str, test_id: str) -> bool:
    # Parameter IDs can themselves contain status words.
    surrounding_text, matches = re.subn(_identifier_pattern(test_id), " ", line)
    return matches > 0 and _SUCCESS_STATUS.search(surrounding_text) is not None


def verify_log_summary(raw_log: str, *, exit_code: int, candidate_summary: str) -> LogVerificationResult:
    """Require explicit failure statuses, traceback locations, and any nonzero exit code."""
    evidence = extract_log_evidence(raw_log, exit_code=exit_code)
    failure_lines = {f"FAILED {test}": test for test in evidence.failed_tests}
    location_lines = {f"At {location}": location for location in evidence.traceback_locations}
    reported_tests = set()
    reported_locations = set()
    prose = []
    success_lines = []
    for line in _log_lines(candidate_summary):
        if _SUCCESS_STATUS.search(line):
            success_lines.append(line)
        # Quoted IDs and paths can contain other IDs or text that resembles an exit status.
        if line in failure_lines:
            reported_tests.add(failure_lines[line])
            continue
        if line in location_lines:
            reported_locations.add(location_lines[line])
            continue
        diagnostic = line
        if match := _failed_test_match(line):
            reported_tests.add(match[1])
            if match.re is _PYTEST_VERBOSE_FAILURE:
                continue
            diagnostic = line[match.end(1) :]
        reported_locations.update(_traceback_locations(diagnostic))
        prose.append(_PYTHON_LOCATION.sub(" ", diagnostic))

    reported_codes = _reported_exit_codes(prose)
    exit_code_preserved = reported_codes == {str(exit_code)} or (exit_code == 0 and not reported_codes)
    text = "\n".join(prose)
    missing_failed_tests = []
    mislabeled_failed_tests = []
    for test in evidence.failed_tests:
        if any(_reports_test_success(line, test) for line in success_lines):
            mislabeled_failed_tests.append(test)
        if test not in reported_tests and not _reports_test_failure(text, test):
            missing_failed_tests.append(test)
    missing_locations = tuple(
        location
        for location in evidence.traceback_locations
        if location not in reported_locations and re.search(_identifier_pattern(location), text) is None
    )
    return LogVerificationResult(
        accepted=exit_code_preserved and not (missing_failed_tests or mislabeled_failed_tests or missing_locations),
        missing_failed_tests=tuple(missing_failed_tests),
        missing_locations=missing_locations,
        exit_code_preserved=exit_code_preserved,
        mislabeled_failed_tests=tuple(mislabeled_failed_tests),
    )


def reduce_log_deterministic(raw_log: str, *, exit_code: int, max_bytes: int = 4096) -> str:
    """Summarize observed evidence, exceeding max_bytes if required evidence needs it."""
    if max_bytes < 0:
        message = "max_bytes must be non-negative"
        raise ValueError(message)
    evidence = extract_log_evidence(raw_log, exit_code=exit_code)
    lines = [f"Exit code: {exit_code}"]
    lines.extend(f"FAILED {test}" for test in evidence.failed_tests)
    lines.extend(f"At {location}" for location in evidence.traceback_locations)
    remaining = max_bytes - len("\n".join(lines).encode("utf-8"))
    required_lines = set(lines)
    for line in evidence.error_lines:
        if line in required_lines:
            continue
        size = 1 + len(line.encode("utf-8"))
        if size > remaining or _reported_exit_codes((line,)) - {str(exit_code)}:
            continue
        if _SUCCESS_STATUS.search(line) and any(_reports_test_success(line, test) for test in evidence.failed_tests):
            continue
        lines.append(line)
        remaining -= size
    return "\n".join(lines)
