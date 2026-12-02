"""Surface recurring handoff evidence for human review from a local SQLite snapshot."""

from __future__ import annotations

import hashlib
import json
import posixpath
import re
import sqlite3
from bisect import insort
from collections import defaultdict
from collections.abc import Callable, Iterator
from contextlib import closing
from dataclasses import dataclass, field
from pathlib import Path
from typing import Literal

TargetSurface = Literal["canon_lint_check", "skill_rule", "playbook_note"]
_Source = Literal["review_findings", "blockers", "decisions"]
_SAMPLE_SIZE = 5
_FINDING_CATEGORIES = frozenset(
    {"gap", "antipattern", "dead_code", "complexity", "style", "format", "formatting", "lint", "bug"}
)
_CATEGORY_TAG = re.compile(r"^\[(?:(category\s*[:=]\s*))?([\w -]+)\]\s*", re.IGNORECASE)
_TARGETS: dict[_Source, TargetSurface] = {
    "review_findings": "canon_lint_check",
    "blockers": "skill_rule",
    "decisions": "playbook_note",
}


@dataclass(frozen=True, slots=True)
class CuratorProposal:
    proposal_id: str
    target_surface: TargetSurface
    title: str
    recurrence_count: int
    distinct_tasks: int
    sample_finding_ids: tuple[str, ...]
    evidence_summary: str
    confidence: float


@dataclass(frozen=True, slots=True)
class CuratorReport:
    """An empty report has no qualifying proposals. Diagnostics identify unavailable sources."""

    status: Literal["ok", "empty"]
    proposals: tuple[CuratorProposal, ...] = ()
    observations: int = 0
    diagnostics: tuple[str, ...] = ()


@dataclass(frozen=True, slots=True)
class _ClusterKey:
    source: _Source
    pattern: str
    category: str = ""
    file_path: str = ""


@dataclass(slots=True)
class _Cluster:
    occurrence_count: int = 0
    tasks: set[str] = field(default_factory=set)
    samples: list[tuple[str, str]] = field(default_factory=list)

    def add(self, task_ref: str, record_id: str) -> None:
        self.occurrence_count += 1
        self.tasks.add(task_ref.casefold())
        sample = (task_ref, record_id)
        if sample not in self.samples:
            insort(self.samples, sample)
            if len(self.samples) > _SAMPLE_SIZE:
                self.samples.pop()


def _first_text(row: dict[str, object], *fields: str) -> str:
    for name in fields:
        value = row.get(name)
        if isinstance(value, (int, str)) and (text := str(value).strip()):
            return text
    return ""


def _normalize(text: str) -> str:
    return " ".join(text.casefold().split())


def _category(text: str) -> str:
    return re.sub(r"[\s_-]+", "_", _normalize(text))


def _finding_key(row: dict[str, object]) -> _ClusterKey | None:
    if (
        _normalize(_first_text(row, "human_label")) == "not_defect"
        or _normalize(_first_text(row, "status")) == "superseded"
    ):
        return None
    description = _first_text(row, "description")
    category = _category(_first_text(row, "category"))
    tag = _CATEGORY_TAG.match(description)
    if tag:
        tagged_category = _category(tag[2])
        if tag[1] or tagged_category in _FINDING_CATEGORIES or tagged_category == category:
            category = category or tagged_category
            description = description[tag.end() :]

    file_path = posixpath.normpath(_first_text(row, "file_path", "file", "path").replace("\\", "/"))
    pattern = _normalize(_first_text(row, "pattern") or description)
    if pattern and file_path != ".":
        return _ClusterKey("review_findings", pattern, category or "uncategorized", file_path)
    return None


def _blocker_key(row: dict[str, object]) -> _ClusterKey | None:
    if _first_text(row, "resolved_at"):
        return None
    status = _normalize(_first_text(row, "status"))
    if status not in {"open", "unresolved", "blocked"} and (status or "resolved_at" not in row):
        return None
    pattern = _normalize(_first_text(row, "pattern", "description"))
    return _ClusterKey("blockers", pattern) if pattern else None


def _decision_key(row: dict[str, object]) -> _ClusterKey | None:
    parent_id = row.get("supersedes_decision_id")
    if parent_id is not None and parent_id == row.get("id"):
        return None
    cause = _first_text(row, "reversal_cause", "rollback_reason")
    linked = isinstance(parent_id, int) and parent_id > 0
    if not (linked or cause or _first_text(row, "revisits_run")):
        return None
    pattern = _normalize(cause or _first_text(row, "topic", "decision"))
    return _ClusterKey("decisions", pattern) if pattern else None


def _scan(
    connection: sqlite3.Connection,
    source: _Source,
    key_for: Callable[[dict[str, object]], _ClusterKey | None],
    *,
    required: tuple[tuple[str, ...], ...],
    optional: tuple[str, ...],
    diagnostics: list[str],
) -> Iterator[tuple[_ClusterKey, str, str]]:
    table = connection.execute(
        "SELECT 1 FROM main.sqlite_schema WHERE type = 'table' AND name = ? COLLATE NOCASE", (source,)
    ).fetchone()
    if table is None:
        diagnostics.append(f"{source}: missing table")
        return

    task_fields = ("task_ref", "task_id")
    id_fields = ("finding_id", "id") if source == "review_findings" else ("id",)
    groups = (task_fields, id_fields, *required)
    columns = {row[0] for row in connection.execute("SELECT lower(name) FROM pragma_table_info(?)", (source,))}
    missing = ["/".join(group) for group in groups if columns.isdisjoint(group)]
    if missing:
        diagnostics.append(f"{source}: missing required columns ({', '.join(missing)})")
        return

    # SQL identifiers come from the module's allowlists. The snapshot can
    # only determine which of these known fields are present.
    fields = {column for group in groups for column in group} | set(optional)
    projection = ", ".join(f'"{column}" AS "{column}"' for column in sorted(fields & columns))
    for row in connection.execute(f'SELECT {projection} FROM main."{source}"'):
        data = dict(row)
        task_ref = _first_text(data, *task_fields)
        record_id = _first_text(data, *id_fields)
        if task_ref and record_id and (key := key_for(data)) is not None:
            yield key, task_ref, record_id


def _proposal(key: _ClusterKey, cluster: _Cluster) -> CuratorProposal:
    identity = json.dumps([key.source, key.category, key.file_path, key.pattern], ensure_ascii=True)
    digest = hashlib.sha256(identity.encode("ascii")).hexdigest()[:24]
    excerpt = key.pattern if len(key.pattern) <= 120 else key.pattern[:117] + "..."
    if key.source == "review_findings":
        title = f"Check for {excerpt} in {key.file_path}"
        evidence_type = f"{key.category} findings in {key.file_path}"
    elif key.source == "blockers":
        title = f"Prevent repeated blocker {excerpt}"
        evidence_type = "unresolved blockers"
    else:
        title = f"Document recurring decision reversal for {excerpt}"
        evidence_type = "decision reversals"

    references = ", ".join(f"{task}/{record_id}" for task, record_id in cluster.samples)
    distinct_tasks = len(cluster.tasks)
    count = cluster.occurrence_count
    return CuratorProposal(
        proposal_id=f"sim-{digest}",
        target_surface=_TARGETS[key.source],
        title=title,
        recurrence_count=count,
        distinct_tasks=distinct_tasks,
        sample_finding_ids=tuple(record_id for _, record_id in cluster.samples)
        if key.source == "review_findings"
        else (),
        evidence_summary=f"{count} {evidence_type} across {distinct_tasks} tasks. Pattern {excerpt!r}. "
        f"Evidence from {key.source} includes {references}.",
        confidence=distinct_tasks / count,
    )


def curate_handoff(db_path: str | Path, *, min_occurrences: int = 3, min_distinct_tasks: int = 2) -> CuratorReport:
    """Scan a read-only snapshot for review findings, open blockers, and reversals.

    Match text by case and whitespace normalization. Decision reversals use
    their recorded cause when available and their topic or decision text
    otherwise. Confidence is the fraction of occurrences from distinct tasks.
    """
    for threshold in (min_occurrences, min_distinct_tasks):
        if not isinstance(threshold, int) or isinstance(threshold, bool) or threshold < 1:
            raise ValueError("curator thresholds must be positive integers")

    clusters: dict[_ClusterKey, _Cluster] = defaultdict(_Cluster)
    diagnostics: list[str] = []
    try:
        db_uri = f"{Path(db_path).absolute().as_uri()}?mode=ro"
        with closing(sqlite3.connect(db_uri, uri=True)) as connection:
            connection.row_factory = sqlite3.Row
            connection.execute("PRAGMA query_only = ON")
            connection.execute("BEGIN")
            scans = (
                _scan(
                    connection,
                    "review_findings",
                    _finding_key,
                    required=(("file_path", "file", "path"), ("pattern", "description")),
                    optional=("category", "human_label", "status"),
                    diagnostics=diagnostics,
                ),
                _scan(
                    connection,
                    "blockers",
                    _blocker_key,
                    required=(("status", "resolved_at"), ("pattern", "description")),
                    optional=(),
                    diagnostics=diagnostics,
                ),
                _scan(
                    connection,
                    "decisions",
                    _decision_key,
                    required=(("supersedes_decision_id", "reversal_cause", "rollback_reason", "revisits_run"),),
                    optional=("decision", "topic"),
                    diagnostics=diagnostics,
                ),
            )
            for scan in scans:
                for key, task_ref, record_id in scan:
                    clusters[key].add(task_ref, record_id)
    except (OSError, sqlite3.Error) as exc:
        return CuratorReport("empty", diagnostics=(*diagnostics, f"Cannot read handoff database: {exc}"))

    proposals = [
        _proposal(key, cluster)
        for key, cluster in clusters.items()
        if cluster.occurrence_count >= min_occurrences and len(cluster.tasks) >= min_distinct_tasks
    ]
    proposals.sort(key=lambda proposal: (-proposal.recurrence_count, -proposal.distinct_tasks, proposal.proposal_id))
    return CuratorReport(
        status="ok" if proposals else "empty",
        proposals=tuple(proposals),
        observations=sum(cluster.occurrence_count for cluster in clusters.values()),
        diagnostics=tuple(diagnostics),
    )
