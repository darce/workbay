"""Summarize exclusive wall time from nested TIMING markers."""

import re
from collections.abc import Iterable
from dataclasses import dataclass

_OTHER = "agent/other"
_STAGE_NAME = re.compile(r"[A-Za-z0-9_][A-Za-z0-9_.-]{0,63}")
_UNIX_MS = re.compile(r"[0-9]{1,19}")
_WARNING_LIMIT = 32


@dataclass(frozen=True, slots=True)
class TurnTimingSummary:
    """Measured wall time and its attribution to completed spans.

    `unattributed_other_ms` includes every uninstrumented part of the loop,
    such as waiting, setup, or model work.
    """

    loop_ms: int
    stage_ms: dict[str, int]
    longest_stage: str
    longest_ms: int
    unattributed_other_ms: int
    warnings: tuple[str, ...] = ()

    def to_dict(self) -> dict[str, object]:
        """Return a JSON-ready payload for turn_metrics."""
        return {
            "loop_ms": self.loop_ms,
            "stage_ms": dict(self.stage_ms),
            "longest_stage": self.longest_stage,
            "longest_ms": self.longest_ms,
            "unattributed_other_ms": self.unattributed_other_ms,
            "warnings": list(self.warnings),
        }


@dataclass(slots=True)
class _OpenSpan:
    name: str
    start_ms: int
    child_ms: int = 0


class TurnTimingRecorder:
    """Consume marker lines in order, using a merged stream for stdout and stderr.

    Live readers supply the Unix millisecond observation time for markers
    without an explicit timestamp. Historical lines need a recorded timestamp
    to contribute a duration.
    """

    def __init__(self) -> None:
        self._open: list[_OpenSpan] = []
        self._stages: dict[str, int] = {}
        self._warnings: list[str] = []
        self._last_ms = 0

    def _warn(self, message: str) -> None:
        if len(self._warnings) < _WARNING_LIMIT:
            self._warnings.append(message)
        elif len(self._warnings) == _WARNING_LIMIT:
            self._warnings.append("Additional TIMING warnings omitted")

    def observe_line(self, line: str, *, observed_unix_ms: int | None = None) -> None:
        """Consume one line and record malformed markers as advisory warnings."""
        fields = line.split(maxsplit=4)
        if not fields or fields[0] != "TIMING":
            return
        if len(fields) not in {3, 4} or fields[1] not in {"start", "end"}:
            self._warn("Malformed TIMING marker")
            return

        _, action, name, *timestamp = fields
        if name == _OTHER:
            self._warn("TIMING stage name agent/other is reserved")
            return
        if not _STAGE_NAME.fullmatch(name):
            self._warn("Invalid TIMING stage name")
            return
        if timestamp:
            if not _UNIX_MS.fullmatch(timestamp[0]):
                self._warn(f"Invalid TIMING timestamp for {name}")
                return
            at_ms = int(timestamp[0])
        elif observed_unix_ms is None or observed_unix_ms < 0:
            self._warn(f"Missing TIMING timestamp for {name}")
            return
        else:
            at_ms = observed_unix_ms

        if at_ms < self._last_ms:
            self._warn(f"Out-of-order TIMING timestamp for {name}")
            return
        if action == "start":
            self._open.append(_OpenSpan(name, at_ms))
        elif not self._open or self._open[-1].name != name:
            self._warn(f"Unmatched TIMING end for {name}")
            return
        else:
            span = self._open.pop()
            duration = at_ms - span.start_ms
            self._stages[name] = self._stages.get(name, 0) + duration - span.child_ms
            if self._open:
                self._open[-1].child_ms += duration
        self._last_ms = at_ms

    def summary(self, loop_ms: int) -> TurnTimingSummary:
        """Use the caller's elapsed wall time to compute the unattributed remainder."""
        loop_ms = max(0, loop_ms)
        stages = dict(sorted(self._stages.items()))
        remainder = loop_ms - sum(stages.values())
        other = max(0, remainder)
        longest_stage, longest_ms = min(
            {**stages, _OTHER: other}.items(),
            key=lambda stage: (-stage[1], stage[0]),
        )
        warnings = list(self._warnings)
        if self._open:
            warnings.append(f"{len(self._open)} unclosed TIMING span(s)")
        if remainder < 0:
            warnings.append("TIMING spans exceed the measured loop duration")
        return TurnTimingSummary(loop_ms, stages, longest_stage, longest_ms, other, tuple(warnings))


def summarize_turn_timing(lines: Iterable[str] | str, *, loop_ms: int) -> TurnTimingSummary:
    """Read a historical stream of timestamped markers."""
    recorder = TurnTimingRecorder()
    for line in lines.splitlines() if isinstance(lines, str) else lines:
        recorder.observe_line(line)
    return recorder.summary(loop_ms)


def _format_duration(ms: int) -> str:
    if ms < 1000:
        return f"{ms}ms"
    minutes, seconds = divmod(ms // 1000, 60)
    return f"{minutes}m {seconds}s" if minutes else f"{seconds}s"


def format_compact_timing(summary: TurnTimingSummary) -> str:
    """Render stages in name order and include the largest wall-time attribution."""
    parts = [f"Loop {_format_duration(summary.loop_ms)}"]
    parts.extend(f"{name} {_format_duration(ms)}" for name, ms in sorted(summary.stage_ms.items()))
    parts.append(f"longest: {summary.longest_stage} {_format_duration(summary.longest_ms)}")
    return " | ".join(parts)
