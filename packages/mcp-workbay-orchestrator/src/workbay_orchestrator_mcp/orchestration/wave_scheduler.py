"""Pure wave-DAG validation and scheduling helpers.

Dependency edges describe precedence. Owned-path overlaps form a separate
conflict graph and only constrain concurrent admission; they never add DAG
edges.
"""

from __future__ import annotations

import fnmatch
import heapq
import json
import math
import os
import re
import stat
import sys
from collections import deque
from collections.abc import Iterator, Mapping, Sequence
from dataclasses import dataclass
from itertools import chain, islice
from pathlib import Path
from types import MappingProxyType
from typing import Any, NoReturn

_CONFLICT_HOLDING_STATES = frozenset({"running", "collected", "gated"})
_BLOCKING_STATES = frozenset({"failed", "parked"})
_TERMINAL_STATES = _BLOCKING_STATES | {"integrated"}
_LANE_STATES = _CONFLICT_HOLDING_STATES | _TERMINAL_STATES | {"pending"}

_PLAN_SOURCE = "workbay lane plan-dag"
_MAX_INPUT_BYTES = 16 * 1024 * 1024
_MAX_RESPONSE_BYTES = 4 * 1024 * 1024
# One deterministic budget, refused as max_overlap_work, bounds each overlap
# phase: pricing unique globs before compilation, the literal-path index, and
# the remaining glob comparisons.
_MAX_OVERLAP_WORK = 200_000
_GLOB_CLASS_COMPILE_COST = 16
_MAX_ACTIVE_LANES = 10_000
_MAX_CONFLICT_PAIRS = 5_000
_MAX_LANES = 500
_MAX_ID_CHARS = 256
_MAX_DEPENDS_ON_PER_LANE = 64
_MAX_PATHS_PER_LANE = 128
_MAX_PATH_PATTERN_CHARS = 256
_MAX_JSON_DEPTH = 64
_MAX_INT_DIGITS = 640
_MAX_PROBLEMS = 200
_MAX_DIAGNOSTIC_CHARS = 128

_SURROGATE = re.compile("[\ud800-\udfff]")
# Consume a quoted string atomically so brackets and escaped quotes inside it
# cannot affect nesting depth. The JSON decoder handles malformed strings.
_JSON_STRUCTURE = re.compile(r'"(?:[^"\\]++|\\[\s\S])*+"?|[\[\]{}]')


@dataclass(frozen=True)
class LaneSpec:
    """The scheduling-relevant declaration for one lane."""

    depends_on: tuple[str, ...] = ()
    paths: tuple[str, ...] = ()
    weight: int = 1


@dataclass(frozen=True)
class WaveSpec:
    """An immutable, normalized wave DAG."""

    wave: str
    lanes: Mapping[str, LaneSpec]

    def __post_init__(self) -> None:
        if not isinstance(self.wave, str):
            raise TypeError("wave must be a string")
        if not isinstance(self.lanes, Mapping):
            raise TypeError("lanes must be a mapping")

        normalized: dict[str, LaneSpec] = {}
        for lane_id, raw_lane in self.lanes.items():
            if not isinstance(lane_id, str) or not lane_id:
                raise ValueError("lane ids must be non-empty strings")
            normalized[lane_id] = _coerce_lane(raw_lane, lane_id)
        object.__setattr__(self, "lanes", MappingProxyType(dict(sorted(normalized.items()))))

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> WaveSpec:
        """Build an immutable spec from the documented mapping shape."""
        if not isinstance(data, Mapping):
            raise TypeError("wave spec must be a mapping")
        if "wave" not in data:
            raise ValueError("wave spec requires a wave string")
        wave = data["wave"]
        if not isinstance(wave, str):
            raise TypeError("wave must be a string")
        raw_lanes = data.get("lanes")
        if not isinstance(raw_lanes, Mapping):
            raise TypeError("lanes must be a mapping")
        return cls(wave=wave, lanes=raw_lanes)


def _string_tuple(value: object, field: str, lane_id: str) -> tuple[str, ...]:
    if value is None:
        return ()
    if isinstance(value, (str, bytes)) or not isinstance(value, Sequence):
        raise TypeError(f"lane {lane_id!r} {field} must be a sequence of strings")
    values: list[str] = []
    for item in value:
        if not isinstance(item, str) or not item:
            raise ValueError(f"lane {lane_id!r} {field} entries must be non-empty strings")
        values.append(item)
    return tuple(sorted(set(values)))


def _coerce_lane(raw_lane: object, lane_id: str) -> LaneSpec:
    if isinstance(raw_lane, LaneSpec):
        raw_fields: Mapping[str, object] = {
            "depends_on": raw_lane.depends_on,
            "paths": raw_lane.paths,
            "weight": raw_lane.weight,
        }
    elif isinstance(raw_lane, Mapping):
        raw_fields = raw_lane
    else:
        raise TypeError("each lane must be a mapping or LaneSpec")
    depends_on = _string_tuple(raw_fields.get("depends_on", ()), "depends_on", lane_id)
    paths = _string_tuple(raw_fields.get("paths", ()), "paths", lane_id)
    weight = raw_fields.get("weight", 1)
    if isinstance(weight, bool) or not isinstance(weight, int):
        raise TypeError(f"lane weight must be an integer: {weight!r}")
    if weight < 0:
        raise ValueError("lane weight must be non-negative")
    return LaneSpec(depends_on=depends_on, paths=paths, weight=weight)


def _coerce_spec(spec: WaveSpec | Mapping[str, Any]) -> WaveSpec:
    if isinstance(spec, WaveSpec):
        return spec
    return WaveSpec.from_dict(spec)


def _is_canonical_path(path: str) -> bool:
    return "\\" not in path and all(segment not in {"", ".", ".."} for segment in path.split("/"))


def _non_canonical_owned_paths(spec: WaveSpec) -> Iterator[dict[str, object]]:
    for lane_id, lane in spec.lanes.items():
        for path in lane.paths:
            if not _is_canonical_path(path):
                yield {"type": "non_canonical_path", "lane_id": lane_id, "path": path}


def _cycles(spec: WaveSpec) -> Iterator[tuple[str, ...]]:
    """Yield DFS back-edge cycles, rotating each to its smallest lane ID."""
    forward: dict[str, list[str]] = {lane_id: [] for lane_id in spec.lanes}
    for lane_id, lane in spec.lanes.items():
        for dependency in lane.depends_on:
            if dependency in forward and dependency != lane_id:
                forward[dependency].append(lane_id)
    color: dict[str, int] = {}
    path: list[str] = []
    path_index: dict[str, int] = {}

    # WaveSpec sorts lane IDs, so also each forward adjacency list is sorted.
    for root in spec.lanes:
        if color.get(root, 0):
            continue
        color[root] = 1
        path_index[root] = len(path)
        path.append(root)
        stack = [(root, iter(forward[root]))]
        while stack:
            node, children = stack[-1]
            try:
                child = next(children)
            except StopIteration:
                stack.pop()
                color[node] = 2
                path_index.pop(node, None)
                path.pop()
                continue

            child_color = color.get(child, 0)
            if child_color == 0:
                color[child] = 1
                path_index[child] = len(path)
                path.append(child)
                stack.append((child, iter(forward[child])))
            elif child_color == 1:
                cycle = path[path_index[child] :]
                start = cycle.index(min(cycle))
                yield tuple(cycle[start:] + cycle[:start])


def _cycle_problems(spec: WaveSpec) -> list[dict[str, object]]:
    """Return cycles in the public validator's established order."""
    return [{"type": "cycle", "lane_ids": list(cycle)} for cycle in sorted(_cycles(spec))]


def _dependency_problems(spec: WaveSpec) -> Iterator[dict[str, object]]:
    for lane_id, lane in spec.lanes.items():
        for dependency in lane.depends_on:
            if dependency == lane_id:
                yield {"type": "self_dependency", "lane_id": lane_id}
            elif dependency not in spec.lanes:
                yield {"type": "dangling_dependency", "lane_id": lane_id, "dependency": dependency}


def validate(spec: WaveSpec | Mapping[str, Any]) -> list[dict[str, object]]:
    """Return typed graph problems; an empty list means the DAG is valid."""
    wave_spec = _coerce_spec(spec)
    return [
        *_dependency_problems(wave_spec),
        *_non_canonical_owned_paths(wave_spec),
        *_cycle_problems(wave_spec),
    ]


def _topological_order(spec: WaveSpec) -> list[str] | None:
    """Return a lane-id-tied Kahn order, or ``None`` for an invalid graph."""
    if validate(spec):
        return None
    return _kahn_order_for_valid_spec(spec, _successors(spec))


def _successors(spec: WaveSpec) -> dict[str, list[str]]:
    forward: dict[str, list[str]] = {lane_id: [] for lane_id in spec.lanes}
    for lane_id, lane in spec.lanes.items():
        for dependency in lane.depends_on:
            forward[dependency].append(lane_id)
    return forward


def _kahn_order_for_valid_spec(spec: WaveSpec, forward: Mapping[str, Sequence[str]]) -> list[str]:
    indegree = {lane_id: len(lane.depends_on) for lane_id, lane in spec.lanes.items()}
    ready = [lane_id for lane_id, degree in indegree.items() if degree == 0]
    heapq.heapify(ready)
    order: list[str] = []
    while ready:
        lane_id = heapq.heappop(ready)
        order.append(lane_id)
        for child in forward[lane_id]:
            indegree[child] -= 1
            if indegree[child] == 0:
                heapq.heappush(ready, child)

    return order


def _glob_literal_prefix(pattern: str) -> str:
    for index, char in enumerate(pattern):
        if char in "*?[":
            return pattern[:index]
    return pattern


def _class_end(pattern: str, start: int) -> int:
    """Find a bracket closer using the same rules as fnmatch.translate."""
    index = start + 1
    if pattern[index : index + 1] == "!":
        index += 1
    if pattern[index : index + 1] == "]":
        index += 1
    return pattern.find("]", index)


def _is_glob_pattern(pattern: str) -> bool:
    if "*" in pattern or "?" in pattern:
        return True
    start = pattern.find("[")
    return start >= 0 and _class_end(pattern, start) >= 0


_EMPTY, _DOT, _DOT_DOT, _SEGMENT = range(4)
# Character categories, in order: slash, dot, any other permitted character.
_PATH_TRANSITIONS = (
    (None, _DOT, _SEGMENT),
    (None, _DOT_DOT, _SEGMENT),
    (None, _SEGMENT, _SEGMENT),
    (_EMPTY, _SEGMENT, _SEGMENT),
)


def _canonical_targets(slash: bool, dot: bool, other: bool) -> tuple[tuple[int, ...], ...]:
    return tuple(
        tuple(
            sorted(
                {
                    target
                    for allowed, target in zip((slash, dot, other), row, strict=True)
                    if allowed and target is not None
                }
            )
        )
        for row in _PATH_TRANSITIONS
    )


_ANY_TARGETS = _canonical_targets(True, True, True)
_LITERAL_TARGETS = {
    "/": _canonical_targets(True, False, False),
    ".": _canonical_targets(False, True, False),
    "\\": _canonical_targets(False, False, False),
}
_OTHER_TARGETS = _canonical_targets(False, False, True)


@dataclass(frozen=True, slots=True)
class _GlobClass:
    matcher: re.Pattern[str]
    targets: tuple[tuple[int, ...], ...]


_GlobToken = str | _GlobClass


def _compile_class(token: str) -> _GlobClass:
    # Let fnmatch normalize ranges and negation, including when removing a
    # descending range moves '!' to the front of the remaining class.
    matcher = re.compile(fnmatch.translate(token))
    # A class can change membership only at a literal or range endpoint,
    # or immediately after one. Include the excluded path characters as
    # boundaries too, so each interval has a representative when permitted.
    endpoints = {ord(char) for char in token + "/.\\"}
    samples = endpoints | {point + 1 for point in endpoints if point < sys.maxunicode} | {0}
    other = any(matcher.fullmatch(chr(point)) for point in samples if chr(point) not in "/.\\")
    return _GlobClass(
        matcher, _canonical_targets(matcher.fullmatch("/") is not None, matcher.fullmatch(".") is not None, other)
    )


def _compile_glob(pattern: str) -> tuple[_GlobToken, ...]:
    tokens: list[_GlobToken] = []
    index = 0
    while index < len(pattern):
        char = pattern[index]
        if char == "[" and (end := _class_end(pattern, index)) >= 0:
            tokens.append(_compile_class(pattern[index : end + 1]))
            index = end + 1
            continue
        if char != "*" or not tokens or tokens[-1] != "*":
            tokens.append(char)
        index += 1
    return tuple(tokens)


def _glob_compile_cost(pattern: str) -> int:
    """Price _compile_glob without compiling: its length plus 16 per class."""
    classes = 0
    index = pattern.find("[")
    while index >= 0:
        end = _class_end(pattern, index)
        if end < 0:
            break
        classes += 1
        index = pattern.find("[", end + 1)
    return len(pattern) + _GLOB_CLASS_COMPILE_COST * classes


@dataclass(slots=True)
class _OverlapWork:
    used: int = 0

    def charge(self, units: int) -> None:
        self.used += units
        if self.used > _MAX_OVERLAP_WORK:
            _limit("max_overlap_work", _MAX_OVERLAP_WORK)


def _glob_matches_descendant(
    lit_dir: str, glob: str | tuple[_GlobToken, ...], work: _OverlapWork | None = None
) -> bool:
    """Find a glob match in the language of canonical descendants of lit_dir."""
    if not _is_canonical_path(lit_dir):
        return False
    tokens = _compile_glob(glob) if isinstance(glob, str) else glob
    end = len(tokens)
    active = {0, 1} if tokens and tokens[0] == "*" else {0}
    for char in lit_dir + "/":
        if work is not None:
            work.charge(len(active))
        following: set[int] = set()
        for index in active:
            if index == end:
                continue
            token = tokens[index]
            if token == "*":
                following.update((index, index + 1))
            elif token == "?" or token == char or (isinstance(token, _GlobClass) and token.matcher.fullmatch(char)):
                following.add(index + 1)
                if index + 1 < end and tokens[index + 1] == "*":
                    following.add(index + 2)
        if not following:
            return False
        active = following

    # Product of the glob NFA and the path-segment automaton. State indices
    # and targets are ordered, including epsilon edges out of a star.
    pending = deque((index, _EMPTY) for index in sorted(active))
    visited = set(pending)
    while pending:
        index, segment = pending.popleft()
        if work is not None:
            work.charge(1)
        if index == end:
            if segment == _SEGMENT:
                return True
            continue

        token = tokens[index]
        if isinstance(token, _GlobClass):
            targets = token.targets
        elif token in {"*", "?"}:
            targets = _ANY_TARGETS
        else:
            targets = _LITERAL_TARGETS.get(token, _OTHER_TARGETS)

        is_star = token == "*"
        next_index = index if is_star else index + 1
        for target in targets[segment]:
            successor = (next_index, target)
            if successor not in visited:
                visited.add(successor)
                pending.append(successor)
        epsilon = (index + 1, segment)
        if is_star and epsilon not in visited:
            visited.add(epsilon)
            pending.append(epsilon)
    return False


def _glob_matches_ancestor(literal: str, pattern: str, work: _OverlapWork | None = None) -> bool:
    """Match the glob against proper ancestor directories of a literal path.

    A literal ancestor such as ``src/a`` owns ``src/a/b.py``, so a glob naming
    that directory (``src/?``, ``src/[a]``) owns it too. Only ancestors that
    extend the glob's fixed prefix can match; checking longest first, the first
    one that does not extend it proves no shorter one can. Each match attempt
    is charged one unit.
    """
    prefix = _glob_literal_prefix(pattern)
    cut = literal.rfind("/")
    while cut > 0:
        ancestor = literal[:cut]
        if not ancestor.startswith(prefix):
            return False
        if work is not None:
            work.charge(1)
        if fnmatch.fnmatchcase(ancestor, pattern):
            return True
        cut = literal.rfind("/", 0, cut)
    return False


def owns_path(declared: str, concrete: str) -> bool:
    """Only the declaration is a pattern. A match owns the entire subtree."""
    if not _is_canonical_path(declared) or not _is_canonical_path(concrete):
        return False
    if _is_glob_pattern(declared):
        return fnmatch.fnmatchcase(concrete, declared) or _glob_matches_ancestor(concrete, declared)
    return concrete == declared or concrete.startswith(declared + "/")


def diff_in_scope(raw: str, allowed: set[str]) -> bool:
    """Parse --raw -z --no-renames pairs, checking modes in the actual delta."""
    fields = raw.split("\0")
    if fields.pop() or len(fields) % 2:
        return False
    for index in range(0, len(fields), 2):
        header, path = fields[index : index + 2]
        parts = header.split()
        # Only regular files and deletions. Never follow a candidate symlink.
        if len(parts) != 5 or parts[1] not in {"100644", "100755", "000000"}:
            return False
        if not any(owns_path(pattern, path) for pattern in allowed):
            return False
    return True


def _path_overlap(
    left: str,
    right: str,
    *,
    compiled: Mapping[str, tuple[_GlobToken, ...]] | None = None,
    work: _OverlapWork | None = None,
) -> bool:
    if work is not None:
        work.charge(1)
    if left == right:
        return True

    left_glob = _is_glob_pattern(left) if compiled is None else left in compiled
    right_glob = _is_glob_pattern(right) if compiled is None else right in compiled
    if not left_glob and not right_glob:
        left_dir = left.rstrip("/")
        right_dir = right.rstrip("/")
        return bool(left_dir and right_dir) and (
            left_dir == right_dir or left_dir.startswith(f"{right_dir}/") or right_dir.startswith(f"{left_dir}/")
        )

    if left_glob != right_glob:
        literal, pattern = (right, left) if left_glob else (left, right)
        return (
            fnmatch.fnmatchcase(literal, pattern)
            or _glob_matches_ancestor(literal.rstrip("/"), pattern, work)
            or _glob_matches_descendant(literal.rstrip("/"), pattern if compiled is None else compiled[pattern], work)
        )

    if fnmatch.fnmatchcase(left, right) or fnmatch.fnmatchcase(right, left):
        return True

    # Matching each pattern against the other pattern's text cannot detect
    # intersections such as [ab] with [a-c]. If their fixed prefixes do not
    # contradict each other, conservatively keep the lanes out of one frontier.
    left_prefix = _glob_literal_prefix(left)
    right_prefix = _glob_literal_prefix(right)
    return left_prefix.startswith(right_prefix) or right_prefix.startswith(left_prefix)


def conflicts(spec: WaveSpec | Mapping[str, Any]) -> set[frozenset[str]]:
    """Return pairwise path overlaps without adding precedence edges."""
    wave_spec = _coerce_spec(spec)
    if (problem := next(_non_canonical_owned_paths(wave_spec), None)) is not None:
        raise ValueError(f"non_canonical_path for lane {problem['lane_id']!r}: {problem['path']!r}")
    return _conflicts_for_valid_paths(wave_spec)


def _add_conflict(result: set[frozenset[str]], left: str, right: str, work: _OverlapWork | None) -> None:
    result.add(frozenset({left, right}))
    if work is not None and len(result) > _MAX_CONFLICT_PAIRS:
        _limit("max_conflict_pairs", _MAX_CONFLICT_PAIRS)


def _literal_conflicts(
    lanes: Sequence[tuple[str, Sequence[str]]],
    result: set[frozenset[str]],
    work: _OverlapWork | None = None,
) -> None:
    """Add literal-vs-literal overlaps found through an exact-path index.

    Two literals overlap when they are equal or one is a proper ancestor
    directory of the other, so probing the index with every literal and each
    of its proper ancestors finds every overlap in O(total path length).
    Indexing a lane path and every ancestor probe cost one unit each.

    Lanes sharing many paths repeat the same owner sets, so owner sets (and
    ancestor/descendant owner-set pairs) are coalesced before any lane pair is
    enumerated; each enumerated lane pair then costs one unit.
    """
    owners: dict[str, set[str]] = {}
    for lane_id, literals in lanes:
        for literal in literals:
            if work is not None:
                work.charge(1)
            if key := literal.rstrip("/"):
                owners.setdefault(key, set()).add(lane_id)

    frozen = {key: frozenset(lane_ids) for key, lane_ids in owners.items()}
    # Insertion-ordered dictionaries keep the refusal point deterministic.
    shared: dict[frozenset[str], None] = {}
    nested: dict[tuple[frozenset[str], frozenset[str]], None] = {}
    for key, owner_set in frozen.items():
        if len(owner_set) > 1:
            shared[owner_set] = None
        cut = key.rfind("/")
        while cut > 0:
            # Charge every probe: slicing, hashing and looking up an ancestor.
            if work is not None:
                work.charge(1)
            ancestor_owners = frozen.get(key[:cut])
            if ancestor_owners is not None and ancestor_owners != owner_set:
                nested[ancestor_owners, owner_set] = None
            cut = key.rfind("/", 0, cut)

    for owner_set in shared:
        ordered = sorted(owner_set)
        for index, left in enumerate(ordered):
            for right in ordered[index + 1 :]:
                if work is not None:
                    work.charge(1)
                _add_conflict(result, left, right, work)
    for ancestor_owners, descendant_owners in nested:
        for left in sorted(ancestor_owners):
            for right in sorted(descendant_owners):
                if left == right:
                    continue
                if work is not None:
                    work.charge(1)
                _add_conflict(result, left, right, work)


def _conflicts_for_valid_paths(spec: WaveSpec, *, work: _OverlapWork | None = None) -> set[frozenset[str]]:
    paths = {path for lane in spec.lanes.values() for path in lane.paths}
    globs = sorted(path for path in paths if _is_glob_pattern(path))
    if work is not None:
        # Price every unique glob against its own budget before compiling any.
        compile_work = _OverlapWork()
        for pattern in globs:
            compile_work.charge(_glob_compile_cost(pattern))
    compiled = {pattern: _compile_glob(pattern) for pattern in globs}
    # Both lane IDs and each lane's deduplicated paths are sorted by WaveSpec.
    lanes = [
        (
            lane_id,
            lane.paths,
            [path for path in lane.paths if path not in compiled],
            [path for path in lane.paths if path in compiled],
        )
        for lane_id, lane in spec.lanes.items()
    ]
    result: set[frozenset[str]] = set()
    _literal_conflicts(
        [(lane_id, literals) for lane_id, _, literals, _ in lanes],
        result,
        None if work is None else _OverlapWork(),
    )
    # Only comparisons involving a glob remain; literal pairs were indexed.
    for index, (left_id, _, left_literals, left_globs) in enumerate(lanes):
        for right_id, right_paths, _, right_globs in lanes[index + 1 :]:
            if not (left_globs or right_globs) or frozenset({left_id, right_id}) in result:
                continue
            comparisons = chain(
                ((left_path, right_path) for left_path in left_globs for right_path in right_paths),
                ((left_path, right_path) for left_path in left_literals for right_path in right_globs),
            )
            if any(
                _path_overlap(left_path, right_path, compiled=compiled, work=work)
                for left_path, right_path in comparisons
            ):
                _add_conflict(result, left_id, right_id, work)
    return result


def blocked(spec: WaveSpec | Mapping[str, Any], states: Mapping[str, str]) -> dict[str, str]:
    """Map each descendant of failed/parked work to its nearest blocking ancestor.

    If equally near blockers exist, the lexicographically first lane id is used.
    """
    wave_spec = _coerce_spec(spec)
    order = _topological_order(wave_spec)
    if order is None:
        return {}
    return _blocked_for_valid_spec(wave_spec, states, order)


def _blocked_for_valid_spec(spec: WaveSpec, states: Mapping[str, str], order: Sequence[str]) -> dict[str, str]:
    nearest: dict[str, tuple[int, str]] = {}
    for lane_id in order:
        candidates = []
        for dependency in spec.lanes[lane_id].depends_on:
            if states.get(dependency) in _BLOCKING_STATES:
                candidates.append((1, dependency))
            elif dependency in nearest:
                distance, blocker = nearest[dependency]
                candidates.append((distance + 1, blocker))
        if candidates:
            nearest[lane_id] = min(candidates)
    return {lane_id: nearest[lane_id][1] for lane_id in spec.lanes if lane_id in nearest}


def _remaining_path_lengths(order: Sequence[str], forward: Mapping[str, Sequence[str]]) -> dict[str, int]:
    remaining: dict[str, int] = {}
    for lane_id in reversed(order):
        remaining[lane_id] = max((remaining[child] + 1 for child in forward[lane_id]), default=0)
    return remaining


def frontier(
    spec: WaveSpec | Mapping[str, Any],
    states: Mapping[str, str],
    *,
    width: int | None = None,
) -> list[str]:
    """Choose a deterministic maximal conflict-free set of currently ready lanes."""
    wave_spec = _coerce_spec(spec)
    order = _topological_order(wave_spec)
    if order is None:
        return []

    path_conflicts = conflicts(wave_spec)
    return _frontier_with_conflicts(
        wave_spec,
        states,
        order,
        _successors(wave_spec),
        path_conflicts,
        _blocked_for_valid_spec(wave_spec, states, order),
        width=width,
    )


def _frontier_with_conflicts(
    spec: WaveSpec,
    states: Mapping[str, str],
    order: Sequence[str],
    forward: Mapping[str, Sequence[str]],
    path_conflicts: set[frozenset[str]],
    blockers: Mapping[str, str],
    *,
    width: int | None,
) -> list[str]:
    busy = {lane_id for lane_id, state in states.items() if state in _CONFLICT_HOLDING_STATES}
    candidates: list[str] = []
    for lane_id, lane in spec.lanes.items():
        if states.get(lane_id, "pending") != "pending" or lane_id in blockers:
            continue
        if not all(states.get(dependency, "pending") == "integrated" for dependency in lane.depends_on):
            continue
        if any(frozenset({lane_id, other}) in path_conflicts for other in busy):
            continue
        candidates.append(lane_id)

    remaining = _remaining_path_lengths(order, forward)
    candidates.sort(key=lambda lane_id: (-remaining[lane_id], lane_id))

    selected: list[str] = []
    for lane_id in candidates:
        if any(frozenset({lane_id, chosen}) in path_conflicts for chosen in selected):
            continue
        selected.append(lane_id)

    if width is not None:
        if isinstance(width, bool) or not isinstance(width, int):
            raise TypeError("width must be an integer or None")
        selected = selected[: max(0, width)]
    return selected


def integration_order(spec: WaveSpec | Mapping[str, Any], done: set[str]) -> list[str]:
    """Topologically order green lanes whose full prerequisite chains are done."""
    wave_spec = _coerce_spec(spec)
    if validate(wave_spec):
        return []

    candidates = set(done) & set(wave_spec.lanes)
    indegree = {lane_id: len(lane.depends_on) for lane_id, lane in wave_spec.lanes.items() if lane_id in candidates}
    forward: dict[str, list[str]] = {lane_id: [] for lane_id in candidates}
    for lane_id in candidates:
        for dependency in wave_spec.lanes[lane_id].depends_on:
            if dependency in candidates:
                forward[dependency].append(lane_id)

    ready = [lane_id for lane_id, degree in indegree.items() if degree == 0]
    heapq.heapify(ready)
    order: list[str] = []
    while ready:
        lane_id = heapq.heappop(ready)
        order.append(lane_id)
        for child in forward[lane_id]:
            indegree[child] -= 1
            if indegree[child] == 0:
                heapq.heappush(ready, child)
    return order


def levels(spec: WaveSpec | Mapping[str, Any]) -> dict[str, int]:
    """Return each lane's zero-based longest-path layer, or empty for an invalid DAG."""
    wave_spec = _coerce_spec(spec)
    order = _topological_order(wave_spec)
    if order is None:
        return {}
    return _levels_for_order(wave_spec, order)


def _levels_for_order(spec: WaveSpec, order: Sequence[str]) -> dict[str, int]:
    result: dict[str, int] = {}
    for lane_id in order:
        dependencies = spec.lanes[lane_id].depends_on
        result[lane_id] = 0 if not dependencies else 1 + max(result[dependency] for dependency in dependencies)
    return dict(sorted(result.items()))


def critical_path(spec: WaveSpec | Mapping[str, Any]) -> list[str]:
    """Return a deterministic maximum-weight source-to-sink path."""
    wave_spec = _coerce_spec(spec)
    order = _topological_order(wave_spec)
    if order is None:
        return []
    return _critical_path_for_order(wave_spec, order, _successors(wave_spec))


def _critical_path_for_order(spec: WaveSpec, order: Sequence[str], forward: Mapping[str, Sequence[str]]) -> list[str]:
    if not order:
        return []

    weight_from: dict[str, int] = {}
    next_lane: dict[str, str] = {}
    for lane_id in reversed(order):
        children = forward[lane_id]
        if not children:
            weight_from[lane_id] = spec.lanes[lane_id].weight
            continue
        best_child = min(children, key=lambda child: (-weight_from[child], child))
        weight_from[lane_id] = spec.lanes[lane_id].weight + weight_from[best_child]
        next_lane[lane_id] = best_child

    roots = [lane_id for lane_id, lane in spec.lanes.items() if not lane.depends_on]
    current = min(roots, key=lambda lane_id: (-weight_from[lane_id], lane_id))
    path = [current]
    while current in next_lane:
        current = next_lane[current]
        path.append(current)
    return path


def width_profile(spec: WaveSpec | Mapping[str, Any]) -> list[int]:
    """Return lane counts indexed by zero-based longest-path layer."""
    return _width_profile_for_levels(levels(spec))


def _width_profile_for_levels(lane_levels: Mapping[str, int]) -> list[int]:
    if not lane_levels:
        return []
    profile = [0] * (max(lane_levels.values()) + 1)
    for level in lane_levels.values():
        profile[level] += 1
    return profile


class _DagRefusal(Exception):
    def __init__(self, kind: str, **details: object) -> None:
        super().__init__(kind)
        self.problem = {"kind": kind, **details}


def _limit(name: str, maximum: int, **details: object) -> NoReturn:
    raise _DagRefusal("spec_limit_exceeded", limit=name, max=maximum, **details)


def _sanitize_diagnostic(text: str) -> str:
    parts: list[str] = []
    remaining = _MAX_DIAGNOSTIC_CHARS
    for char in text[:_MAX_DIAGNOSTIC_CHARS]:
        if char.isprintable():
            escaped = char
        elif ord(char) <= 0xFFFF:
            escaped = f"\\u{ord(char):04x}"
        else:
            value = ord(char) - 0x10000
            escaped = f"\\u{0xD800 + (value >> 10):04x}\\u{0xDC00 + (value & 0x3FF):04x}"
        if len(escaped) > remaining:
            break
        parts.append(escaped)
        remaining -= len(escaped)
    return "".join(parts)


def _sanitize_problem_value(value: object) -> object:
    if isinstance(value, str):
        return _sanitize_diagnostic(value)
    if isinstance(value, list):
        return [_sanitize_problem_value(item) for item in value]
    return value


def _compact_json_bytes(payload: dict[str, Any]) -> bytes:
    return json.dumps(payload, separators=(",", ":"), ensure_ascii=False, allow_nan=False).encode("utf-8")


def _encode_plan_dag_response(payload: dict[str, Any]) -> bytes:
    return _compact_json_bytes(payload) + b"\n"


def _truncated(shown: int, *, reason: str | None = None) -> dict[str, Any]:
    sentinel = {"kind": "problems_truncated", "shown": shown, "has_more": True}
    if reason is not None:
        sentinel["reason"] = reason
    return sentinel


_TRUNCATION_BYTES = len(_encode_plan_dag_response(_truncated(_MAX_PROBLEMS, reason="max_response_bytes")))


class _PlanProblems:
    """Pack a prefix of the diagnostics with room for the truncation sentinel."""

    def __init__(self) -> None:
        self.items: list[dict[str, Any]] = []
        self.payload: dict[str, Any] = {
            "ok": False,
            "source": _PLAN_SOURCE,
            "error": {
                "kind": "usage",
                "code": "dag_invalid",
                "message": "The lane DAG or planner arguments are invalid.",
                "problems": self.items,
            },
        }
        self.remaining = _MAX_RESPONSE_BYTES - len(_encode_plan_dag_response(self.payload)) - _TRUNCATION_BYTES

    def add(self, problem: dict[str, object]) -> bool:
        if len(self.items) == _MAX_PROBLEMS:
            self.items[-1] = _truncated(_MAX_PROBLEMS - 1)
            return False
        item = {key: _sanitize_problem_value(value) for key, value in problem.items()}
        size = len(_compact_json_bytes(item)) + bool(self.items)
        if size > self.remaining:
            self.items.append(_truncated(len(self.items), reason="max_response_bytes"))
            return False
        self.items.append(item)
        self.remaining -= size
        return True


def _bounded_validate(spec: WaveSpec, problems: _PlanProblems) -> None:
    cycles: Iterator[dict[str, object]] = ({"type": "cycle", "lane_ids": list(cycle)} for cycle in _cycles(spec))
    for problem in chain(_dependency_problems(spec), _non_canonical_owned_paths(spec), cycles):
        if not problems.add(problem):
            break


class _StrictJsonError(ValueError):
    """A JSON admission failure whose message is a fixed reason code."""


def _strict_int(raw: str) -> int:
    if len(raw.removeprefix("-")) > _MAX_INT_DIGITS:
        raise _StrictJsonError("integer_too_long")
    return int(raw)


def _strict_float(raw: str) -> float:
    value = float(raw)
    if not math.isfinite(value):
        raise _StrictJsonError("non_finite_number")
    return value


def _strict_object(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    result: dict[str, Any] = {}
    for key, value in pairs:
        if key in result:
            raise _StrictJsonError("duplicate_key")
        result[key] = value
    return result


def _check_json_depth(text: str) -> None:
    depth = 0
    for token in _JSON_STRUCTURE.finditer(text):
        first = text[token.start()]
        if first in "[{":
            depth += 1
            if depth > _MAX_JSON_DEPTH:
                raise _StrictJsonError("nesting_too_deep")
        elif first in "]}":
            depth -= 1


def _json_location(path: tuple[str | int, ...]) -> str:
    location = "$"
    for part in path:
        if len(location) >= _MAX_DIAGNOSTIC_CHARS:
            break
        location += f"[{part}]" if isinstance(part, int) else f".{part[:_MAX_DIAGNOSTIC_CHARS]}"
    return location


def _check_json_surrogates(value: Any, field: str, path: tuple[str | int, ...] = ()) -> None:
    if isinstance(value, str):
        if _SURROGATE.search(value):
            raise _DagRefusal("invalid_utf8_surrogate", field=field, path=_json_location(path))
    elif isinstance(value, dict):
        for key, item in value.items():
            child_path = (*path, key)
            _check_json_surrogates(key, field, child_path)
            _check_json_surrogates(item, field, child_path)
    elif isinstance(value, list):
        for index, item in enumerate(value):
            _check_json_surrogates(item, field, (*path, index))


def _read_plan_json(path: Path | str, field: str) -> Any:
    try:
        fd = os.open(os.fsdecode(path), os.O_RDONLY | os.O_NONBLOCK)
        try:
            info = os.fstat(fd)
            if not stat.S_ISREG(info.st_mode):
                raise _DagRefusal("file_read_error", field=field, reason="not_regular_file")
            if info.st_size > _MAX_INPUT_BYTES:
                raise _DagRefusal("file_read_error", field=field, reason="file_too_large")
            with os.fdopen(fd, "rb", closefd=False) as stream:
                raw = stream.read(_MAX_INPUT_BYTES + 1)
        finally:
            os.close(fd)
        if len(raw) > _MAX_INPUT_BYTES:
            raise _DagRefusal("file_read_error", field=field, reason="file_too_large")
        text = raw.decode("utf-8")
    except UnicodeError:
        raise _DagRefusal("file_read_error", field=field, reason="invalid_utf8") from None
    except (OSError, ValueError, TypeError):
        raise _DagRefusal("file_read_error", field=field, reason="cannot_read_file") from None

    try:
        _check_json_depth(text)
        value = json.loads(
            text,
            parse_constant=_strict_float,
            parse_int=_strict_int,
            parse_float=_strict_float,
            object_pairs_hook=_strict_object,
        )
    except _StrictJsonError as exc:
        raise _DagRefusal("json_decode_error", field=field, reason=str(exc)) from None
    except (ValueError, RecursionError):
        raise _DagRefusal("json_decode_error", field=field, reason="invalid_json") from None
    _check_json_surrogates(value, field)
    return value


def _require_schema(condition: bool, path: str, reason: str) -> None:
    if not condition:
        raise _DagRefusal("spec_schema_error", path=path, reason=reason)


def _check_spec_schema(data: Any) -> None:
    _require_schema(isinstance(data, dict), "$", "expected_object")
    wave = data.get("wave")
    _require_schema(isinstance(wave, str) and bool(wave), "$.wave", "expected_nonempty_string")
    lanes = data.get("lanes")
    _require_schema(isinstance(lanes, dict) and bool(lanes), "$.lanes", "expected_nonempty_object")
    for lane_id, lane in lanes.items():
        location = _json_location(("lanes", lane_id))
        _require_schema(bool(lane_id), location, "expected_nonempty_lane_id")
        _require_schema(isinstance(lane, dict), location, "expected_object")
        for field in ("depends_on", "paths"):
            values = lane.get(field)
            if values is None:
                continue
            field_path = f"{location}.{field}"
            _require_schema(isinstance(values, list), field_path, "expected_array_or_null")
            for index, value in enumerate(values):
                if not isinstance(value, str) or not value:
                    raise _DagRefusal(
                        "spec_schema_error", path=f"{field_path}[{index}]", reason="expected_nonempty_string"
                    )
        weight = lane.get("weight", 1)
        _require_schema(
            isinstance(weight, int) and not isinstance(weight, bool) and weight >= 0,
            f"{location}.weight",
            "expected_nonnegative_integer",
        )


def _check_spec_limits(data: dict[str, Any]) -> None:
    lanes = data["lanes"]
    if len(lanes) > _MAX_LANES:
        _limit("max_lanes", _MAX_LANES, actual=len(lanes))
    if len(data["wave"]) > _MAX_ID_CHARS:
        _limit("max_wave_id_chars", _MAX_ID_CHARS, actual=len(data["wave"]))
    for lane_id, lane in lanes.items():
        if len(lane_id) > _MAX_ID_CHARS:
            _limit("max_lane_id_chars", _MAX_ID_CHARS, actual=len(lane_id), lane=lane_id)
        dependencies = lane.get("depends_on") or ()
        if len(dependencies) > _MAX_DEPENDS_ON_PER_LANE:
            _limit("max_depends_on_per_lane", _MAX_DEPENDS_ON_PER_LANE, actual=len(dependencies), lane=lane_id)
        paths = lane.get("paths") or ()
        if len(paths) > _MAX_PATHS_PER_LANE:
            _limit("max_paths_per_lane", _MAX_PATHS_PER_LANE, actual=len(paths), lane=lane_id)
        for path in paths:
            if len(path) > _MAX_PATH_PATTERN_CHARS:
                _limit("max_path_pattern_chars", _MAX_PATH_PATTERN_CHARS, actual=len(path), lane=lane_id)


def _effective_states(spec: WaveSpec, states_path: Path | str | None, active_lanes: Sequence[str]) -> dict[str, str]:
    states = dict.fromkeys(spec.lanes, "pending")
    if states_path is not None:
        supplied = _read_plan_json(states_path, "states_file")
        if not isinstance(supplied, dict):
            raise _DagRefusal("invalid_states_map", reason="expected_object")
        for lane, state in supplied.items():
            if lane not in spec.lanes:
                raise _DagRefusal("unknown_lane", field="states_file", lane=lane)
            if not isinstance(state, str) or state not in _LANE_STATES:
                raise _DagRefusal("invalid_lane_state", lane=lane, reason="expected_lane_state")
            states[lane] = state

    if not isinstance(active_lanes, Sequence) or isinstance(active_lanes, (str, bytes, bytearray)):
        raise _DagRefusal("invalid_active_lanes_type", reason="expected_ordered_sequence")
    try:
        count = len(active_lanes)
    except OverflowError:
        _limit("max_active_lanes", _MAX_ACTIVE_LANES)
    if count > _MAX_ACTIVE_LANES:
        _limit("max_active_lanes", _MAX_ACTIVE_LANES, actual=count)
    for index, lane in enumerate(islice(active_lanes, _MAX_ACTIVE_LANES + 1)):
        if index == _MAX_ACTIVE_LANES:
            _limit("max_active_lanes", _MAX_ACTIVE_LANES, actual=index + 1)
        if not isinstance(lane, str):
            raise _DagRefusal("invalid_active_lane", index=index, reason="expected_string")
        if _SURROGATE.search(lane):
            raise _DagRefusal("invalid_utf8_surrogate", field="active_lanes", index=index)
        if lane not in spec.lanes:
            raise _DagRefusal("unknown_lane", field="active_lanes", lane=lane)
        if states[lane] in _TERMINAL_STATES:
            raise _DagRefusal("active_lane_state_conflict", lane=lane, state=states[lane])
        if states[lane] == "pending":
            states[lane] = "running"
    return states


def plan_dag(
    spec_path: Path | str,
    states_path: Path | str | None = None,
    active_lanes: Sequence[str] = (),
    *,
    width: int | None = None,
) -> dict[str, Any]:
    """Validate input files and plan a conflict-free wave without runtime state.

    Refusal payloads keep two problem discriminators for [API-09]
    compatibility: graph validation problems (self/dangling dependencies,
    non-canonical paths, cycles) use ``"type"``, while input, limit and state
    refusals use ``"kind"``. Consumers must accept both.
    """
    problems = _PlanProblems()
    try:
        data = _read_plan_json(spec_path, "spec_file")
        _check_spec_schema(data)
        _check_spec_limits(data)
        if width is not None and (isinstance(width, bool) or not isinstance(width, int) or width < 1):
            raise _DagRefusal("invalid_width", reason="expected_positive_integer")
        spec = WaveSpec.from_dict(data)
        states = _effective_states(spec, states_path, active_lanes)
        _bounded_validate(spec, problems)
        if problems.items:
            return problems.payload

        path_conflicts = _conflicts_for_valid_paths(spec, work=_OverlapWork())
        pairs = sorted(sorted(pair) for pair in path_conflicts)
        busy = {lane for lane, state in states.items() if state in _CONFLICT_HOLDING_STATES}
        for left, right in pairs:
            if (
                left in busy
                and right in busy
                and not problems.add({"kind": "occupied_conflict", "lanes": [left, right]})
            ):
                break
        if problems.items:
            return problems.payload

        forward = _successors(spec)
        order = _kahn_order_for_valid_spec(spec, forward)
        blockers = _blocked_for_valid_spec(spec, states, order)
        lane_levels = _levels_for_order(spec, order)
        result = {
            "ok": True,
            "schema": "workbay/lane-dag-plan@1",
            "wave": spec.wave,
            "valid": True,
            "problems": [],
            "effective_states": states,
            "conflicts": pairs,
            "blocked": blockers,
            "frontier": _frontier_with_conflicts(spec, states, order, forward, path_conflicts, blockers, width=width),
            "levels": lane_levels,
            "critical_path": _critical_path_for_order(spec, order, forward),
            "width_profile": _width_profile_for_levels(lane_levels),
        }
        if len(_encode_plan_dag_response(result)) > _MAX_RESPONSE_BYTES:
            _limit("max_response_bytes", _MAX_RESPONSE_BYTES)
    except _DagRefusal as exc:
        problems.add(exc.problem)
        return problems.payload
    return result
