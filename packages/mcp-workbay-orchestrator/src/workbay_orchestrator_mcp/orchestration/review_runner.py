#!/usr/bin/env python3
"""Self-review runner: build a review prompt, execute Codex, validate findings, optionally record to MCP."""

from __future__ import annotations

import argparse
import hashlib
import json
import logging
import os
import re
import sqlite3
import subprocess
import sys
import time
from datetime import datetime, timezone
from pathlib import Path, PurePosixPath
from typing import TYPE_CHECKING, Any, Callable, Literal, Mapping, NamedTuple, NotRequired, TypedDict, get_args

PACKAGE_SRC = Path(__file__).resolve().parents[2]
if str(PACKAGE_SRC) not in sys.path:
    sys.path.insert(0, str(PACKAGE_SRC))

from workbay_protocol.review_impact import (
    FORMAT_STAGE_REASON,
    ThreatModelReviewContext,
    apply_threat_model_scope,
    classify_impact,
    effective_origin,
    escalation_to_finding,
    is_blocking,
    is_threat_model_reason,
    sanitize_model_impact_reason,
)
from workbay_protocol.review_paths import REVIEW_SCRATCH_DIFF_EXCLUDES, REVIEW_SCRATCH_PREFIXES, is_review_scratch_path
from workbay_protocol.threat_model import ThreatClass

from workbay_orchestrator_mcp.orchestration._env import WORKER_REASONING_EFFORT_CHOICES, apply_backend_runtime_hints
from workbay_orchestrator_mcp.orchestration.backend_registry import (
    backend_supports_adapter_timeout_bounds,
    backend_supports_token_budget_cycle_bounds,
    get_adapter,
    get_backend_choices,
    get_backend_spec,
    validate_backend,
)
from workbay_orchestrator_mcp.orchestration.lane_escalation import EscalationSkipReason
from workbay_orchestrator_mcp.orchestration.lane_manifest import get_lane_config

if TYPE_CHECKING:
    from workbay_handoff_mcp.core import ReviewFindingDetails
    from workbay_handoff_mcp.enums import ReviewKind, ReviewScopeSource
    from workbay_handoff_mcp.review_findings import BatchFindingItem

REPO_ROOT = PACKAGE_SRC.parents[2]
from workbay_orchestrator_mcp._assets import bundled_rules_dir  # noqa: E402

DEFAULT_RULES_DIR = bundled_rules_dir()
RULES_DIR = DEFAULT_RULES_DIR

BACKEND_CHOICES = get_backend_choices()
logger = logging.getLogger(__name__)

MAX_REVIEW_DIFF_BYTES = 120_000
REVIEW_GIT_TIMEOUT_SECONDS = 15

RELATED_PRIOR_WORK_LIMIT = 5
RELATED_PRIOR_WORK_SNIPPET_MAX_CHARS = 400
logger = logging.getLogger(__name__)

# Stack guide selection by file extension
STACK_GUIDES: dict[str, str] = {
    ".py": "branch-review-python.md",
    ".ts": "branch-review-typescript.md",
    ".tsx": "branch-review-typescript.md",
    ".js": "branch-review-typescript.md",
    ".jsx": "branch-review-typescript.md",
    ".php": "branch-review-php.md",
}

# internal: the closed threat-class vocabulary owned by workbay-protocol.
_THREAT_CLASSES: tuple[str, ...] = get_args(ThreatClass)

REVIEW_OUTPUT_SCHEMA: dict[str, Any] = {
    "type": "object",
    "additionalProperties": False,
    "required": ["findings", "summary", "result_parse", "threat_model_escalations"],
    "properties": {
        "findings": {
            "type": "array",
            "items": {
                "type": "object",
                "additionalProperties": False,
                "required": [
                    "severity",
                    "category",
                    "file_path",
                    "line_start",
                    "line_end",
                    "description",
                    "fix",
                    "impact",
                    "origin",
                    "failure_scenario",
                    "impact_reason",
                    "evidence",
                    "threat_class",
                ],
                "properties": {
                    "severity": {"type": "string", "enum": ["high", "medium", "low"]},
                    # STYLE carries formatting, lint and style findings. The format stage owns them:
                    # they are recorded as follow_up and never hold the verdict (D6).
                    "category": {
                        "type": "string",
                        "enum": ["ANTIPATTERN", "DEAD_CODE", "COMPLEXITY", "GAP", "STYLE"],
                    },
                    "file_path": {"type": "string"},
                    "line_start": {"type": ["integer", "null"]},
                    "line_end": {"type": ["integer", "null"]},
                    "description": {"type": "string", "minLength": 1},
                    "fix": {"type": ["string", "null"]},
                    # Review scope v2 (workbay_protocol.review_impact): blocking holds the verdict,
                    # follow_up is recorded and never holds it. Origin says what the defect is relative
                    # to the base tree; absent or invalid values fail closed in the protocol module.
                    "impact": {"type": "string", "enum": ["blocking", "follow_up"]},
                    "origin": {"type": "string", "enum": ["introduced", "listed_open", "pre_existing"]},
                    "failure_scenario": {"type": ["string", "null"]},
                    "impact_reason": {"type": ["string", "null"]},
                    "evidence": {"type": ["object", "null"], "additionalProperties": False,
                                 "required": ["test_node_id"],
                                 "properties": {"test_node_id": {"type": "string"}}},
                    # internal: the threat this defect exercises, scoped against the
                    # integration-tip registry. Null when the finding is not a security threat.
                    "threat_class": {"type": ["string", "null"], "enum": [*_THREAT_CLASSES, None]},
                },
            },
        },
        # Observed code that contradicts a declared surface assumption. Each entry is
        # recorded as a follow_up finding; only executed proof promotes a high one.
        "threat_model_escalations": {
            "type": "array",
            "items": {
                "type": "object",
                "additionalProperties": False,
                "required": [
                    "surface_id",
                    "threat_class",
                    "severity",
                    "file_path",
                    "line_start",
                    "contradicted_claim",
                    "evidence_summary",
                    "test_node_id",
                ],
                "properties": {
                    "surface_id": {"type": "string", "minLength": 1},
                    "threat_class": {"type": ["string", "null"], "enum": [*_THREAT_CLASSES, None]},
                    "severity": {"type": "string", "enum": ["high", "medium"]},
                    "file_path": {"type": "string", "minLength": 1},
                    "line_start": {"type": "integer"},
                    "contradicted_claim": {"type": "string", "minLength": 1},
                    "evidence_summary": {"type": "string", "minLength": 1},
                    "test_node_id": {"type": ["string", "null"]},
                },
            },
        },
        "summary": {"type": "string", "minLength": 1},
        # implementation note D9: harvest skips any result whose result_parse is not "ok".
        # Null means "ok" for clean reviews under strict structured outputs.
        "result_parse": {
            "type": ["string", "null"],
            "enum": ["ok", "degraded", None],
        },
    },
}


def strict_output_schema_violations(schema: dict[str, Any]) -> list[str]:
    """Return recursive object-shape violations for a strict output schema."""
    violations: list[str] = []

    def walk(node: Any, path: tuple[str | int, ...]) -> None:
        if isinstance(node, list):
            for index, child in enumerate(node):
                walk(child, (*path, index))
            return
        if not isinstance(node, dict):
            return

        node_type = node.get("type")
        is_object = (
            node_type == "object" or (isinstance(node_type, list) and "object" in node_type) or "properties" in node
        )
        location = "$" + "".join(f"[{part}]" if isinstance(part, int) else f".{part}" for part in path)
        if is_object:
            if node.get("additionalProperties") is not False:
                violations.append(f"{location}: additionalProperties must be false")
            properties = node.get("properties")
            required = node.get("required")
            property_names = set(properties) if isinstance(properties, dict) else set()
            required_names = set(required) if isinstance(required, list) else set()
            if not isinstance(properties, dict):
                violations.append(f"{location}: properties must be an object")
            if not isinstance(required, list):
                violations.append(f"{location}: required must be an array")
            elif property_names != required_names:
                missing = sorted(property_names - required_names)
                extra = sorted(required_names - property_names)
                violations.append(
                    f"{location}: required must include exactly every properties key (missing={missing}, extra={extra})"
                )

        for key, child in node.items():
            walk(child, (*path, key))

    walk(schema, ())
    return violations


_REVIEW_DOCUMENT_KEYS = frozenset({"findings", "summary", "result_parse"})
# internal document key. Strict output requires it; legacy 3-key documents stay valid.
_REVIEW_DOCUMENT_OPTIONAL_KEYS = frozenset({"threat_model_escalations"})
_REVIEW_FINDING_KEYS = frozenset({"severity", "category", "file_path", "line_start", "line_end", "description", "fix"})
# Review scope v2 fields (and the threat-model ``threat_class``). Strict output requires them;
# older harvested results omit them and stay valid.
_REVIEW_FINDING_OPTIONAL_KEYS = frozenset(
    {"impact", "origin", "failure_scenario", "impact_reason", "evidence", "threat_class"}
)
_ESCALATION_KEYS = frozenset(
    {"surface_id", "severity", "file_path", "line_start", "contradicted_claim", "evidence_summary"}
)
_ESCALATION_OPTIONAL_KEYS = frozenset({"threat_class", "test_node_id"})
_REVIEW_SEVERITIES = frozenset({"high", "medium", "low"})
_REVIEW_CATEGORIES = frozenset({"ANTIPATTERN", "DEAD_CODE", "COMPLEXITY", "GAP", "STYLE"})
# Harvest tag for format-stage findings (D6). The reason is not a column: it lives in the stored description.
_FORMAT_STAGE_TAG = f"[{FORMAT_STAGE_REASON}] "


def _json_schema_int(value: Any) -> bool:
    return isinstance(value, int) and not isinstance(value, bool)


def _valid_threat_class(value: Any) -> bool:
    return value is None or (isinstance(value, str) and value in _THREAT_CLASSES)


def _escalation_document_error(item: Any) -> str | None:
    """Why one ``threat_model_escalations`` entry is invalid, else ``None``.

    Canon v0.31.1 [FM-04] Structured output is a contract: the entry must have the
    exact schema keys and convert cleanly through ``escalation_to_finding``.
    """
    if not isinstance(item, dict):
        return "escalation must be an object"
    keys = set(item)
    if not _ESCALATION_KEYS <= keys <= _ESCALATION_KEYS | _ESCALATION_OPTIONAL_KEYS:
        return "escalation keys do not match the schema"
    if not _valid_threat_class(item.get("threat_class")):
        return "escalation threat_class is not a declared threat class"
    try:
        escalation_to_finding(item)
    except ValueError as exc:
        return str(exc)
    return None


def threat_model_review_findings(
    findings: list[dict[str, Any]],
    escalations: Any,
    threat_model: ThreatModelReviewContext | None,
) -> tuple[list[dict[str, Any]], int]:
    """Sanitize model findings, convert escalations, then scope every row (one shared pipeline).

    Canon v0.31.1 [SEC-01] Validate at every trust boundary: model findings lose
    any reserved ``threat_model_*`` reason or ``[threat_model_escalation:`` tag,
    and only this engine step mints them, so escalations are converted exactly
    once from the raw ``threat_model_escalations`` entries. Repeating the
    sanitize step on already-sanitized model rows is a no-op. Returns the rows
    and the number of escalation entries that failed validation.
    """
    rows = [sanitize_model_impact_reason(item) for item in findings if isinstance(item, dict)]
    dropped = 0
    for escalation in escalations if isinstance(escalations, list) else ():
        if _escalation_document_error(escalation) is not None:
            dropped += 1
            continue
        rows.append(escalation_to_finding(escalation))
    return [apply_threat_model_scope(row, threat_model) for row in rows], dropped


def review_schema_document(payload: Any) -> dict[str, Any] | None:
    """Return a sanitized copy of ``payload`` when it matches ``REVIEW_OUTPUT_SCHEMA``.

    Strict: extra keys fail, and booleans are not integers. A self-reported
    ``result_parse`` of ``degraded`` is valid when the rest of the document is.
    Legacy 3-key documents and 4-key documents carrying
    ``threat_model_escalations`` are both valid. This is an untrusted ingress:
    reserved threat-model reasons and description tags are stripped here.
    """
    if not isinstance(payload, dict):
        return None
    keys = set(payload)
    if not _REVIEW_DOCUMENT_KEYS <= keys <= _REVIEW_DOCUMENT_KEYS | _REVIEW_DOCUMENT_OPTIONAL_KEYS:
        return None
    summary = payload.get("summary")
    if not isinstance(summary, str) or not summary:
        return None
    result_parse = payload.get("result_parse")
    if result_parse not in {"ok", "degraded", None}:
        return None
    findings = payload.get("findings")
    if not isinstance(findings, list):
        return None
    normalized: list[dict[str, Any]] = []
    for item in findings:
        if not isinstance(item, dict):
            return None
        item_keys = set(item)
        if not _REVIEW_FINDING_KEYS <= item_keys <= _REVIEW_FINDING_KEYS | _REVIEW_FINDING_OPTIONAL_KEYS:
            return None
        if item.get("severity") not in _REVIEW_SEVERITIES:
            return None
        if item.get("category") not in _REVIEW_CATEGORIES:
            return None
        if not isinstance(item.get("file_path"), str):
            return None
        if item.get("line_start") is not None and not _json_schema_int(item.get("line_start")):
            return None
        if item.get("line_end") is not None and not _json_schema_int(item.get("line_end")):
            return None
        description = item.get("description")
        if not isinstance(description, str) or not description:
            return None
        fix = item.get("fix")
        if fix is not None and not isinstance(fix, str):
            return None
        if not _valid_threat_class(item.get("threat_class")):
            return None
        normalized.append(sanitize_model_impact_reason(item))
    document: dict[str, Any] = {"findings": normalized, "summary": summary, "result_parse": result_parse}
    if "threat_model_escalations" in payload:
        escalations = payload["threat_model_escalations"]
        if not isinstance(escalations, list) or any(_escalation_document_error(item) is not None for item in escalations):
            return None
        document["threat_model_escalations"] = [dict(item) for item in escalations]
    return document


def schema_degraded_document(result: Any) -> dict[str, Any] | None:
    """A schema-valid self-reported degraded review with something to record, else None.

    Empty findings and empty escalations stay unharvestable: a degraded document
    with nothing to record is not a clean review (OBS-08). An escalation-only
    document is harvestable. ``run_review``'s extra-key output never matches.
    """
    document = review_schema_document(result)
    if document is None or document.get("result_parse") != "degraded":
        return None
    if not document["findings"] and not document.get("threat_model_escalations"):
        return None
    return document


def schema_degraded_findings(result: Any) -> list[dict[str, Any]] | None:
    """Rows of a schema-valid self-reported degraded review, else None.

    Model findings come back sanitized and each escalation is converted exactly
    once (unscoped; harvest scopes with its pinned registry).
    """
    document = schema_degraded_document(result)
    if document is None:
        return None
    rows, _dropped = threat_model_review_findings(
        document["findings"], document.get("threat_model_escalations"), None
    )
    return rows or None


def review_result_is_harvestable(result: dict[str, Any] | None) -> bool:
    """Return True when a review result may enter the findings harvest (D9).

    Accepts review-runner output (top-level ``result_parse``) and worker
    ``BackendResult.to_dict()`` terminals (``blockers`` /
    ``raw_payload.result_parse`` / ``raw_payload.result_degraded``).
    Absent or null ``result_parse`` means ``ok`` for clean reviews.
    A schema-valid document that self-reports ``degraded`` and carries findings
    is harvestable; the self-report stays visible and is not a marker.
    """
    if not isinstance(result, dict):
        return False
    if schema_degraded_document(result) is not None:
        return True
    parse = result.get("result_parse")
    if parse is not None and parse != "ok":
        return False
    blockers = result.get("blockers")
    if isinstance(blockers, list) and "result_unparseable" in blockers:
        return False
    raw = result.get("raw_payload")
    if isinstance(raw, dict):
        if raw.get("result_degraded") is True:
            return False
        raw_parse = raw.get("result_parse")
        if raw_parse is not None and raw_parse != "ok":
            return False
    return True


# In-lane smoke review is non-authoritative for grok-cli; unparseable output is an
# expected backend-capability miss, not an engine error ([OBS-08] typed degradation).
REVIEW_SKIPPED_UNPARSEABLE = "skipped_unparseable"
_RAW_TAIL_CHARS = 800


class ReviewAdmissionDeferred(RuntimeError):
    """The review turn was deferred by remote VM admission (retryable).

    Raised when the review backend's result carries the ``admission_deferred``
    marker (remote_agent.sh exit 75): no review ran, so the payload must not
    tolerant-degrade to ``skipped_unparseable`` → converged. Callers translate
    this into the retryable ``admission_deferred`` outcome
    (``worker_daemon._review_phase`` → ``StopIteration("admission_deferred")``)
    instead of a terminal review error.
    """

    def __init__(self, message: str, *, defer_reason: str | None = None) -> None:
        self.defer_reason = defer_reason
        super().__init__(message)


class ReviewTransportFailure(RuntimeError):
    """A review backend failed before producing a review product."""

    def __init__(self, *, provider_error_code: str, retryable: bool) -> None:
        self.provider_error_code = provider_error_code
        self.retryable = retryable
        super().__init__(
            f"review transport failure ({provider_error_code}; retryable={str(retryable).lower()}), no review output"
        )


class ReviewNoProduct(RuntimeError):
    """The review backend returned a typed non-product envelope.

    Raised when exhausted empty salvage is stamped on a non-empty
    ``needs_guidance`` payload (``salvage_patch_cause=patch_empty`` and
    ``redispatch_exhausted=true``): no review ran, so the payload must not
    tolerant-degrade to ``skipped_unparseable`` → converged. Distinct from
    provider-refusal ``ReviewTransportFailure``.
    """


def _is_exhausted_empty_salvage(raw_result: Any) -> bool:
    """True when the backend stamped exhausted empty salvage, not a review product.

    Branch on the public cause fields, never on the provider-refusal action.
    """
    return (
        isinstance(raw_result, dict)
        and raw_result.get("salvage_patch_cause") == "patch_empty"
        and raw_result.get("redispatch_exhausted") is True
    )


def finding_stable_id(finding: dict[str, Any]) -> str:
    """Stable identity for a review finding across fix cycles.

    Shared by ``findings_repeated_state`` and ``worker_daemon._finding_stable_id``
    so both callers use one scheme: severity:category:file_path:line_start.
    """
    return (
        f"{finding.get('severity', '')}:"
        f"{finding.get('category', '')}:"
        f"{finding.get('file_path', '')}:"
        f"{finding.get('line_start', 0)}"
    )


def findings_converged(findings: list[dict[str, Any]], *, review_subject: Mapping[str, Any] | None = None) -> bool:
    """Return True when no finding holds the verdict (review scope v2).

    A finding holds the verdict only when ``is_blocking`` says so: legacy rows
    keep the HIGH/MEDIUM rule, an explicit ``follow_up`` never holds it, and a
    ``pre_existing`` finding holds it only when HIGH. LOW findings without an
    explicit blocking impact remain advisory and do not keep the cycle running.
    An unresolved subject cannot establish convergence, even with no findings.
    """
    if review_subject is not None and review_subject.get("scope_kind") == "unresolved_base":
        return False
    return not any(is_blocking(f) for f in findings)


def blocking_findings(findings: Any) -> list[dict[str, Any]]:
    """Findings that hold the verdict, decided by ``is_blocking`` (review scope v2).

    This is the single gate for another rework cycle, the lane-check residual,
    and residual classification. A ``follow_up`` finding at any severity is not
    returned here, so it never triggers rework or blocks review completion.
    """
    if not isinstance(findings, (list, tuple)):
        return []
    return [item for item in findings if isinstance(item, dict) and is_blocking(item)]


def _review_protocol_fields(finding: Mapping[str, Any]) -> dict[str, Any]:
    """``impact``/``origin`` for the handoff record call, present only when the reviewer set them.

    Legacy findings carry neither key, so the handoff keeps its existing shape.
    Explicit values pass through normalized: an invalid impact is ``blocking``.
    A format-stage finding is always persisted as ``follow_up``, even when the reviewer set no impact (D6).
    """
    fields: dict[str, Any] = {}
    impact, reason = classify_impact(finding)
    if "impact" in finding or reason is not None:
        fields["impact"] = impact
    if "origin" in finding:
        fields["origin"] = effective_origin(finding)
    for key in ("failure_scenario", "impact_reason"):
        if key in finding:
            fields[key] = finding[key]
    if reason is not None:
        fields["impact_reason"] = reason
    return fields


def _mark_format_stage(finding: dict[str, Any]) -> dict[str, Any]:
    """Harvest copy of a format-stage finding carrying ``impact`` and ``impact_reason`` (D6).

    Every other finding is returned as the same object, so legacy and v2 rows keep their shape.
    Severity is never rewritten: the follow_up impact is the only change.
    """
    _impact, reason = classify_impact(finding)
    if reason is None:
        return finding
    return {**finding, "impact": "follow_up", "impact_reason": reason}


def _format_stage_description(description: str) -> str:
    """Stored description with exactly one ``[format_stage] `` tag at the front (idempotent)."""
    return _FORMAT_STAGE_TAG + description.replace(_FORMAT_STAGE_TAG, "")


def residual_max_severity(findings: list[dict[str, Any]]) -> str:
    """Highest residual severity from ``blocking_findings`` (high, else medium, else low)."""
    blocking = blocking_findings(findings)
    if any(str(item.get("severity") or "").strip().upper() == "HIGH" for item in blocking):
        return "high"
    if blocking:
        return "medium"
    return "low"


def _findings_within_lane_scope(
    findings: list[dict[str, Any]],
    *,
    owned_paths: Any,
    changed_files: Any,
) -> tuple[list[dict[str, Any]], int]:
    """Return in-scope findings and the number excluded by lane scope.

    ``owned_paths`` may contain files or directory roots. ``changed_files`` is
    the exact diff scope, so a finding is included when its path matches one of
    those files or is beneath an owned root.
    ``changed_files=None`` means unknown scope: retain every finding unresolved.
    """
    if changed_files is None:
        return [dict(finding, scope="unresolved") for finding in findings], 0

    def _normalize(value: Any, *, allow_repo_root: bool = False) -> str | None:
        if not isinstance(value, str):
            return None
        text = value.strip().replace("\\", "/")
        if not text:
            return "" if allow_repo_root else None
        if text.startswith("/") or re.match(r"^[A-Za-z]:", text):
            return None
        path = PurePosixPath(text)
        if ".." in path.parts:
            return None
        normalized = path.as_posix()
        if normalized in {"", "."}:
            return "" if allow_repo_root else None
        return normalized

    raw_owned = owned_paths if isinstance(owned_paths, (list, tuple, set)) else []
    owned = [path for value in raw_owned if (path := _normalize(value, allow_repo_root=True)) is not None]
    raw_changed = changed_files if isinstance(changed_files, (list, tuple, set)) else []
    changed = {path for value in raw_changed if (path := _normalize(value)) is not None}

    in_scope: list[dict[str, Any]] = []
    excluded_count = 0
    for finding in findings:
        file_path = _normalize(finding.get("file_path"))
        if file_path is not None and (
            file_path in changed
            or "" in owned
            or any(file_path == root or file_path.startswith(root + "/") for root in owned)
        ):
            in_scope.append(finding)
        else:
            excluded_count += 1
    return in_scope, excluded_count


def _out_of_diff_findings(findings: list[dict[str, Any]], changed_files: Any) -> list[dict[str, Any]]:
    """Return typed findings whose paths are not part of the lane's changed-file set."""
    if changed_files is None:
        return []

    def normalize(value: Any) -> str | None:
        if not isinstance(value, str):
            return None
        text = value.strip().replace("\\", "/")
        if not text or text.startswith("/") or re.match(r"^[A-Za-z]:", text):
            return None
        path = PurePosixPath(text)
        if ".." in path.parts:
            return None
        normalized = path.as_posix()
        return normalized if normalized not in {"", "."} else None

    raw_changed = changed_files if isinstance(changed_files, (list, tuple, set)) else []
    changed = {path for value in raw_changed if (path := normalize(value)) is not None}
    return [finding for finding in findings if normalize(finding.get("file_path")) not in changed]


def findings_repeated_state(prev_finding_ids: set[str], findings: list[dict[str, Any]]) -> bool:
    """Return True when the current finding set is identical to the previous cycle.

    Identical means nothing new appeared and nothing was resolved, using the
    shared ``finding_stable_id`` scheme. An unparseable review is not a
    repeated state — callers must not feed ``skipped_unparseable`` into this.
    """
    current_ids = {finding_stable_id(f) for f in findings}
    return current_ids == set(prev_finding_ids)


# ---------------------------------------------------------------------------
# Bounded convergence review protocol (Decision #54217, review side)
# ---------------------------------------------------------------------------

REVIEW_PROTOCOL_FULL_AUDIT = "full_audit"
REVIEW_PROTOCOL_VERIFY_CLOSURE = "verify_closure"
CONVERGENCE_DOWNGRADE_PREFIX = "convergence_downgrade:"
_FULL_COMMIT_SHA = re.compile(r"^[0-9a-f]{40}$")
# Engine-minted facts outrank any scope rule; the protocol never downgrades them.
_ENGINE_FACT_REASONS = frozenset({"executed_lane_damage", "fix_delta", "baseline_damage"})
# Canon [SECD-05] fail-safe allowlist, as for threat-model scoping: high,
# critical, unknown or missing severities keep their blocking impact.
_PROTOCOL_DOWNGRADABLE_SEVERITIES = frozenset({"medium", "low"})
# [N7] Prompt bounds: entries per list and characters per entry keep both
# lists (about 4 KB each) inside the whole-section backstop.
_PROTOCOL_LIST_LIMIT = 25
_PROTOCOL_ENTRY_MAX_CHARS = 160
_PROTOCOL_PROMPT_MAX_CHARS = 12_000
_CATEGORY_TAG = re.compile(r"^\s*\[([A-Za-z_]+)\]")


def _normalized_repo_path(value: Any) -> str | None:
    """Repo-relative POSIX path, or None for absolute, escaping or empty input."""
    if not isinstance(value, str):
        return None
    text = value.strip().replace("\\", "/")
    if not text or text.startswith("/") or re.match(r"^[A-Za-z]:", text):
        return None
    path = PurePosixPath(text)
    if ".." in path.parts:
        return None
    normalized = path.as_posix()
    return normalized if normalized not in {"", "."} else None


def _blocker_key(item: Mapping[str, Any]) -> tuple[str | None, str | None]:
    """Drift-tolerant identity: (file_path, category); never line numbers or wording.

    A stored coordinator row carries its category as the ``[CAT] `` description
    tag; a missing category matches every category in the file (fail-safe).
    """
    category = item.get("category")
    if not isinstance(category, str) or not category.strip():
        tag = _CATEGORY_TAG.match(str(item.get("description") or ""))
        category = tag[1] if tag else None
    return _normalized_repo_path(item.get("file_path")), category.strip().upper() if category else None


class BlockingLedger(NamedTuple):
    """Blockers frozen by the preceding review, pinned to the tip that named them."""

    reviewed_tip: str
    frozen: tuple[Mapping[str, Any], ...] = ()

    @classmethod
    def from_ratchet(cls, ratchet_context: Any) -> BlockingLedger | None:
        """The engine-authenticated D1 named list; a first review has none."""
        if ratchet_context is None or not getattr(ratchet_context, "preceding_pass_id", ""):
            return None
        return cls(str(ratchet_context.prior_reviewed_tip or ""),
                   tuple(dict(item) for item in ratchet_context.listed_findings))

    @property
    def frozen_ids(self) -> list[str]:
        return [str(item["finding_id"]) for item in self.frozen if item.get("finding_id")]

    def matching_ids(self, finding: Mapping[str, Any]) -> list[str]:
        """Frozen ids sharing the finding's file and category (an unknown category matches any)."""
        path, category = _blocker_key(finding)
        if path is None:
            return []
        matched = []
        for item in self.frozen:
            frozen_path, frozen_category = _blocker_key(item)
            if (item.get("finding_id") and frozen_path == path
                    and (category is None or frozen_category is None or category == frozen_category)):
                matched.append(str(item["finding_id"]))
        return matched


class ReviewProtocol(NamedTuple):
    """``full_audit`` judges the whole diff; ``verify_closure`` re-judges frozen blockers."""

    mode: str
    ledger: BlockingLedger | None = None
    #: ``None`` means the delta is unknown: nothing may be downgraded.
    closure_delta_files: frozenset[str] | None = None


def closure_delta_files(worktree_path: Path, ledger: BlockingLedger) -> frozenset[str] | None:
    """Files changed since the frozen tip, or None when that cannot be measured.

    [N1] Only a full 40-hex commit id reaches ``git diff``: anything else (an
    option-like string, a ref name, an abbreviated id) is refused unread.
    """
    tip = ledger.reviewed_tip
    if not isinstance(tip, str) or not _FULL_COMMIT_SHA.fullmatch(tip):
        return None
    try:
        stdout = _git_stdout(worktree_path, "diff", "--name-only", "--no-renames", "-z", tip, "HEAD", "--")
    except ReviewScopeDiscoveryError:
        return None
    if stdout is None:
        return None
    return frozenset(path for raw in stdout.split("\0") if (path := _normalized_repo_path(raw)))


def resolve_review_protocol(worktree_path: Path, ratchet_context: Any) -> ReviewProtocol:
    """``verify_closure`` exactly when the engine names frozen blockers, else ``full_audit``."""
    ledger = BlockingLedger.from_ratchet(ratchet_context)
    if ledger is None or not ledger.frozen_ids:
        return ReviewProtocol(REVIEW_PROTOCOL_FULL_AUDIT)
    return ReviewProtocol(REVIEW_PROTOCOL_VERIFY_CLOSURE, ledger, closure_delta_files(worktree_path, ledger))


def _protocol_downgrade_reason(finding: Mapping[str, Any], protocol: ReviewProtocol) -> str | None:
    """Why ``verify_closure`` may record this blocker as a follow-up, else None.

    Never: a non-blocking finding, any ``listed_open`` finding (B3), a finding
    matching a frozen blocker by drift-tolerant identity, an engine-executed
    fact, a high or unknown severity, or any finding when the closure delta is
    unknown. Only a medium/low claim outside the delta files is downgraded.
    """
    if protocol.mode != REVIEW_PROTOCOL_VERIFY_CLOSURE or protocol.ledger is None or not is_blocking(finding):
        return None
    if effective_origin(finding) == "listed_open" or protocol.ledger.matching_ids(finding):
        return None
    reason = str(finding.get("impact_reason") or "").strip()
    if reason in _ENGINE_FACT_REASONS or is_threat_model_reason(reason):
        return None
    if str(finding.get("severity") or "").strip().casefold() not in _PROTOCOL_DOWNGRADABLE_SEVERITIES:
        return None
    path = _normalized_repo_path(finding.get("file_path"))
    if protocol.closure_delta_files is None or path is None or path in protocol.closure_delta_files:
        return None
    return "outside_closure_delta"


def apply_review_protocol(
    findings: list[dict[str, Any]], protocol: ReviewProtocol
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    """Return processed findings and the protocol report (mode, closure, downgrades).

    ``full_audit`` returns the findings unchanged. ``verify_closure`` keeps
    every frozen blocker the reviewer still reports open, by drift-tolerant
    identity or ``listed_open`` origin, in ``closure["open_ids"]``. When a
    ``listed_open`` finding cannot be attributed to one frozen id, no frozen
    blocker is reported closed. ``closed_ids`` is advisory: the coordinator's
    ``unresolved_listed`` check remains the authority (``run_review`` merges it).
    """
    report: dict[str, Any] = {"mode": protocol.mode, "downgraded_count": 0}
    if protocol.mode != REVIEW_PROTOCOL_VERIFY_CLOSURE or protocol.ledger is None:
        return [dict(item) for item in findings], report
    ledger = protocol.ledger
    frozen = ledger.frozen_ids
    open_ids: set[str] = set()
    unattributed_listed = False
    processed = []
    for finding in findings:
        item = dict(finding)
        matched = ledger.matching_ids(item)
        open_ids.update(matched)
        unattributed_listed |= effective_origin(item) == "listed_open" and not matched
        reason = _protocol_downgrade_reason(item, protocol)
        if reason is not None:
            item.update(impact="follow_up", impact_reason=CONVERGENCE_DOWNGRADE_PREFIX + reason)
            report["downgraded_count"] += 1
        processed.append(item)
    if unattributed_listed:
        open_ids = set(frozen)
    report.update(
        reviewed_tip=ledger.reviewed_tip,
        closure_delta_files=(
            sorted(protocol.closure_delta_files) if protocol.closure_delta_files is not None else None
        ),
        closure=_closure(frozen, open_ids),
    )
    return processed, report


def _closure(frozen: list[str], open_ids: set[str]) -> dict[str, list[str]]:
    return {
        "frozen_ids": list(frozen),
        "open_ids": [fid for fid in frozen if fid in open_ids],
        "closed_ids": [fid for fid in frozen if fid not in open_ids],
    }


def _protocol_entry(value: Any) -> str:
    text = " ".join(str(value).split())
    return text if len(text) <= _PROTOCOL_ENTRY_MAX_CHARS else text[: _PROTOCOL_ENTRY_MAX_CHARS - 3] + "..."


def _bounded_entries(values: list[str], noun: str) -> list[str]:
    lines = [f"- {_protocol_entry(value)}" for value in values[:_PROTOCOL_LIST_LIMIT]]
    if len(values) > _PROTOCOL_LIST_LIMIT:
        lines.append(f"- ... {len(values) - _PROTOCOL_LIST_LIMIT} more {noun} omitted")
    return lines or ["- (none)"]


def _review_protocol_lines(protocol: ReviewProtocol) -> list[str]:
    """The ``verify_closure`` prompt section; ``full_audit`` adds zero bytes.

    [N7] Bounded: each list keeps at most ``_PROTOCOL_LIST_LIMIT`` one-line
    entries of ``_PROTOCOL_ENTRY_MAX_CHARS``, and the whole section at most
    ``_PROTOCOL_PROMPT_MAX_CHARS``. Frozen rows contribute id, path and
    category only, never stored description text.
    """
    if protocol.mode != REVIEW_PROTOCOL_VERIFY_CLOSURE or protocol.ledger is None:
        return []
    ledger = protocol.ledger
    frozen = [
        f"{item['finding_id']} | {_blocker_key(item)[0] or item.get('file_path')} | {_blocker_key(item)[1] or 'ANY'}"
        for item in ledger.frozen
        if item.get("finding_id")
    ]
    lines = [
        f"\n--- REVIEW PROTOCOL: {REVIEW_PROTOCOL_VERIFY_CLOSURE} ---",
        f"Bounded convergence re-review. These blockers were frozen at reviewed tip {_protocol_entry(ledger.reviewed_tip)}.",
        '1. Report every frozen blocker that is still open again, with origin "listed_open" and the same file_path '
        "and category; it keeps blocking. Never treat a frozen blocker as closed without executed evidence.",
        "2. A new medium or low blocking claim is in scope only inside the closure delta files; anywhere else "
        'report it as "follow_up". High-severity damage and executed evidence keep their impact everywhere.',
        "Frozen blockers (finding_id | file_path | category):",
        *_bounded_entries(frozen, "frozen blockers"),
    ]
    if protocol.closure_delta_files is None:
        lines.append("Closure delta files: unknown; every finding keeps its own impact.")
    else:
        lines.append("Closure delta files (frozen tip..HEAD):")
        lines.extend(_bounded_entries(sorted(protocol.closure_delta_files), "delta files"))
    bounded: list[str] = []
    used = 0
    for line in lines:
        if used + len(line) + 1 > _PROTOCOL_PROMPT_MAX_CHARS:
            bounded.append("- ... protocol section truncated")
            break
        bounded.append(line)
        used += len(line) + 1
    return bounded


# ---------------------------------------------------------------------------
# Changed-file discovery
# ---------------------------------------------------------------------------


class ReviewScopeDiscoveryError(RuntimeError):
    """Git could not measure the review subject; no review product is safe to emit."""


def _run_review_git(worktree_path: Path, *args: str) -> subprocess.CompletedProcess[str]:
    """Bound every review Git read; a stalled read leaves the subject unknown."""
    try:
        proc = subprocess.run(
            ["git", *args],
            cwd=worktree_path,
            capture_output=True,
            # NUL-delimited paths must bypass universal newline conversion:
            # carriage returns and newlines can both be literal pathname bytes.
            text="-z" not in args,
            check=False,
            timeout=REVIEW_GIT_TIMEOUT_SECONDS,
        )
        if isinstance(proc.stdout, bytes):
            return subprocess.CompletedProcess(
                proc.args, proc.returncode, os.fsdecode(proc.stdout), os.fsdecode(proc.stderr)
            )
        return proc
    except subprocess.TimeoutExpired as exc:
        raise ReviewScopeDiscoveryError(f"review scope git command timed out: git {' '.join(args)}") from exc
    except OSError as exc:
        raise ReviewScopeDiscoveryError(f"review scope git command could not run: git {' '.join(args)}") from exc


def _git_stdout(worktree_path: Path, *args: str) -> str | None:
    """Return Git stdout (raw for NUL lists), None on failure, or a typed read error."""
    proc = _run_review_git(worktree_path, *args)
    if proc.returncode != 0:
        return None
    return proc.stdout if "-z" in args else proc.stdout.strip()


def _required_git_stdout(worktree_path: Path, *args: str) -> str:
    """Read required scope data without converting a failed command to empty data."""
    stdout = _git_stdout(worktree_path, *args)
    if stdout is None:
        raise ReviewScopeDiscoveryError(f"review scope git command failed: git {' '.join(args)}")
    return stdout


def _changed_files(worktree_path: Path) -> list[str]:
    """Return workspace-relative paths of UNCOMMITTED changes in the lane worktree."""
    diff_paths = ("--", ".", *REVIEW_SCRATCH_DIFF_EXCLUDES)
    result = _run_review_git(worktree_path, "diff", "--name-only", "HEAD", "-z", *diff_paths)
    staged = _run_review_git(worktree_path, "diff", "--name-only", "--cached", "-z", *diff_paths)
    untracked = _run_review_git(worktree_path, "ls-files", "--others", "--exclude-standard", "-z")
    files: set[str] = set()
    for proc in (result, staged, untracked):
        if proc.returncode != 0:
            raise ReviewScopeDiscoveryError(f"review scope git command failed: {proc.args}")
        files.update(path for path in proc.stdout.split("\0") if path)
    return sorted(path for path in files if not is_review_scratch_path(path))


def _synthetic_root_base(worktree_path: Path) -> str | None:
    """Return a verified remote-agent synthetic root, never an ordinary repo root."""
    roots = _required_git_stdout(worktree_path, "rev-list", "--max-parents=0", "HEAD")
    if not roots:
        return None
    commits = [commit for commit in roots.splitlines() if commit]
    if len(commits) != 1:
        return None
    subject = _required_git_stdout(worktree_path, "show", "-s", "--format=%s", commits[0])
    if not subject.startswith("sandbox base (") or not subject.endswith("history-stripped, remote-severed)"):
        return None
    return commits[0]


def _resolve_committed_base(worktree_path: Path, lane_base_sha: str | None = None) -> tuple[str, str] | None:
    """Resolve ``(base_sha, reason)`` for the lane branch's committed diff.

    Prefer a valid ancestral lane SHA, then ``main``, ``origin/main``, ``master``.
    When those miss (repo
    whose trunk is not main/master), falls back to the origin default branch via
    ``refs/remotes/origin/HEAD`` (e.g. ``origin/develop``). Returns None when no
    base resolves (detached repo without a discoverable base, or git failure).
    """
    if isinstance(lane_base_sha, str) and re.fullmatch(r"[0-9a-fA-F]{40}", lane_base_sha):
        commit = _git_stdout(worktree_path, "rev-parse", "--verify", f"{lane_base_sha}^{{commit}}")
        if commit and _git_stdout(worktree_path, "merge-base", "--is-ancestor", commit, "HEAD") is not None:
            return commit, f"lane base_sha {commit[:10]}"
    for base in ("main", "origin/main", "master"):
        if _git_stdout(worktree_path, "rev-parse", "--verify", "--quiet", base) is None:
            continue
        merge_base = _git_stdout(worktree_path, "merge-base", base, "HEAD")
        if merge_base:
            return merge_base, f"fallback merge-base({base})"
    # Trunk is not main/master: use origin's default branch when configured.
    origin_head = _git_stdout(worktree_path, "symbolic-ref", "--short", "-q", "refs/remotes/origin/HEAD")
    if origin_head:
        merge_base = _git_stdout(worktree_path, "merge-base", origin_head, "HEAD")
        if merge_base:
            return merge_base, f"fallback merge-base({origin_head})"
    return None


def _review_subject(
    worktree_path: Path,
    committed_base: tuple[str, str] | None,
    scope: Mapping[str, Any],
) -> dict[str, str]:
    """Return a typed subject matching the diff selected for this review."""
    tip = _git_stdout(worktree_path, "rev-parse", "--verify", "HEAD^{commit}")
    scope_source = getattr(scope.get("scope_source"), "value", scope.get("scope_source"))
    if scope_source == "slice_packet":
        commit_sha = scope.get("commit_sha")
        commit = (
            _git_stdout(worktree_path, "rev-parse", "--verify", f"{commit_sha}^{{commit}}")
            if isinstance(commit_sha, str) and commit_sha
            else None
        )
        if committed_base is not None and commit is not None:
            return {"kind": "bounded", "base_ref": committed_base[0], "tip_ref": commit}
        return {
            "kind": "unbounded",
            "scope_kind": "unresolved_base",
            "reason": "selected slice base or commit could not be resolved",
        }
    if committed_base is not None and tip is not None and _changed_files(worktree_path):
        return {"kind": "working_tree_diff", "base_ref": tip, "tip_ref": "worktree"}
    if committed_base is not None and tip is not None:
        return {"kind": "bounded", "base_ref": committed_base[0], "tip_ref": tip}
    synthetic_base = _synthetic_root_base(worktree_path)
    reason = (
        "no lane base or trunk ref resolved; tried lane base_sha, main, origin/main, "
        "master, refs/remotes/origin/HEAD, and recognized synthetic root"
    )
    if synthetic_base is not None:
        reason += f"; changed paths are recovered from synthetic root {synthetic_base[:10]}"
    return {
        "kind": "unbounded",
        "scope_kind": "synthetic_root" if synthetic_base is not None else "unresolved_base",
        "reason": reason,
    }


def _committed_branch_files(
    worktree_path: Path, committed_base: tuple[str, str] | None = None
) -> tuple[list[str], str | None]:
    """Committed lane scope: files changed on the branch since its base fork point.

    Fallback for a clean worktree where all lane work is already committed —
    e.g. a ported-back grok-remote commit (WIDTH2-H-01): the review must see
    the branch's committed file set, not an empty scope.
    Returns ``(files, base_reason)``; ``([], None)`` when no base resolves.
    A failed diff raises instead of masquerading as a measured empty scope.
    """
    resolved = committed_base or _resolve_committed_base(worktree_path)
    if resolved is None:
        synthetic_base = _synthetic_root_base(worktree_path)
        if synthetic_base is None:
            return [], None
        merge_base, base = synthetic_base, f"synthetic root {synthetic_base[:10]}"
    else:
        merge_base, base = resolved
    diff = _git_stdout(
        worktree_path, "diff", "--name-only", merge_base, "HEAD", "-z", "--", ".", *REVIEW_SCRATCH_DIFF_EXCLUDES
    )
    if diff is None:
        raise ReviewScopeDiscoveryError(f"committed review scope diff failed against {merge_base}")
    files = sorted({path for path in diff.split("\0") if path})
    return files, base


def _branch_diff_scope(
    worktree_path: Path, committed_base: tuple[str, str] | None = None
) -> tuple[list[str], str | None]:
    """Branch-diff scope with committed fallback: ``(changed_files, scope_reason)``.

    Uncommitted changes win (the historical behavior). On a clean worktree the
    scope falls back to the committed branch diff vs the base fork point so a
    freshly-committed lane never reviews an empty file set (WIDTH2-H-01).
    """
    dirty = _changed_files(worktree_path)
    if dirty:
        return dirty, None
    committed, base = (
        _committed_branch_files(worktree_path, committed_base)
        if committed_base is not None
        else _committed_branch_files(worktree_path)
    )
    if committed:
        return committed, f"clean worktree; scope from committed branch diff vs {base}"
    return [], None


def _assert_recordable_review_scope(
    *,
    record_findings: bool,
    dirty_files: list[str],
    scope_source: ReviewScopeSource,
) -> None:
    """Reject recorded branch-diff reviews that still point at dirty local changes.

    Keyed on the actual UNCOMMITTED set, not the resolved scope: a clean
    worktree whose scope fell back to the committed branch diff is exactly the
    committed state findings should map to, so it must record.
    """
    if not record_findings:
        return
    if scope_source != "branch_diff":
        return
    if not dirty_files:
        return
    raise RuntimeError(
        "review_runner.py refuses to record findings for branch_diff scope when the worktree has uncommitted "
        "changes. Commit or stash the dirty paths first, or rerun with --latest-slice so MCP findings map to "
        "a committed slice packet instead of the working tree."
    )


def _diff_stat(worktree_path: Path, committed_base: tuple[str, str] | None = None) -> str:
    """Use the same dirty/committed range as the file list and inline diff."""
    refs = ["HEAD"] if _changed_files(worktree_path) else []
    if not refs:
        resolved = committed_base or _resolve_committed_base(worktree_path)
        if resolved is None:
            synthetic_base = _synthetic_root_base(worktree_path)
            resolved = (synthetic_base, f"synthetic root {synthetic_base[:10]}") if synthetic_base else None
        if resolved is None:
            return ""
        refs = [resolved[0], "HEAD"]
    return _required_git_stdout(worktree_path, "diff", "--stat", *refs, "--", ".", *REVIEW_SCRATCH_DIFF_EXCLUDES)


def _review_diff(worktree_path: Path, committed_base: tuple[str, str] | None = None) -> str:
    """Carry complete file diffs, reserving space for an explicit omission list."""
    dirty = _changed_files(worktree_path)
    refs = ["HEAD"] if dirty else []
    if not refs:
        resolved = committed_base or _resolve_committed_base(worktree_path)
        if resolved is None:
            synthetic_base = _synthetic_root_base(worktree_path)
            resolved = (synthetic_base, f"synthetic root {synthetic_base[:10]}") if synthetic_base else None
        if resolved is None:
            return ""
        refs = [resolved[0], "HEAD"]
    raw = _required_git_stdout(
        worktree_path, "diff", "--no-color", "--no-renames", *refs, "--", ".", *REVIEW_SCRATCH_DIFF_EXCLUDES
    )
    # Untracked files are part of the historical dirty scope as well.
    if dirty:
        untracked = _required_git_stdout(worktree_path, "ls-files", "--others", "--exclude-standard", "-z")
        for filename in untracked.split("\0"):
            if not filename or is_review_scratch_path(filename):
                continue
            result = _run_review_git(
                worktree_path, "diff", "--no-color", "--no-renames", "--no-index", "--", "/dev/null", filename
            )
            if result.returncode == 1:
                raw += "\n" + result.stdout
            elif result.returncode != 0:
                raise ReviewScopeDiscoveryError(f"review scope untracked diff failed: {filename}")
    return _bounded_review_diff(raw)


def _bounded_review_diff(raw: str) -> str:
    if len(raw.encode()) <= MAX_REVIEW_DIFF_BYTES:
        return raw
    chunks = re.split(r"(?=^diff --git )", raw, flags=re.MULTILINE)
    chunks = [chunk for chunk in chunks if chunk.strip()]
    for keep in range(len(chunks) - 1, -1, -1):
        omitted = [chunk.splitlines()[0].split(" b/", 1)[-1] for chunk in chunks[keep:]]
        marker = "\n[DIFF TRUNCATED; omitted files: " + ", ".join(omitted) + "]"
        candidate = "".join(chunks[:keep]) + marker
        if len(candidate.encode()) <= MAX_REVIEW_DIFF_BYTES:
            return candidate
    # A filename list can itself exceed the budget; fail explicitly instead of
    # presenting a partial hunk or silently dropping omitted-file identities.
    raise ValueError("Review diff omission list exceeds MAX_REVIEW_DIFF_BYTES")


def _slice_diff(
    worktree_path: Path, scope: ReviewScope, committed_base: tuple[str, str] | None
) -> tuple[str, str, str] | None:
    """Resolve the packet boundary and read only committed, literal packet paths."""
    commit_sha = scope.get("commit_sha")
    if not isinstance(commit_sha, str) or not commit_sha or committed_base is None:
        return None
    commit_args = ("rev-parse", "--verify", "--end-of-options", f"{commit_sha}^{{commit}}")
    commit_result = _run_review_git(worktree_path, *commit_args)
    if commit_result.returncode != 0:
        if "needed a single revision" in commit_result.stderr.casefold():
            return None
        raise ReviewScopeDiscoveryError(f"review scope git command failed: git {' '.join(commit_args)}")
    commit = commit_result.stdout.strip()
    if not commit:
        return None
    base = committed_base[0]
    paths = [f":(literal){path}" for path in scope["changed_files"]]
    if not paths:
        return "", "", f"{base}..{commit}"
    raw = _required_git_stdout(worktree_path, "diff", "--no-color", "--no-renames", base, commit, "--", *paths)
    stat = _required_git_stdout(worktree_path, "diff", "--stat", base, commit, "--", *paths)
    return _bounded_review_diff(raw), stat, f"{base}..{commit}"


# ---------------------------------------------------------------------------
# Stack guide auto-detection
# ---------------------------------------------------------------------------


def _detect_stack_guides(changed_files: list[str]) -> list[str]:
    """Return deduplicated list of stack guide filenames relevant to the changed files."""
    guides: dict[str, str] = {}
    for file_path in changed_files:
        ext = Path(file_path).suffix.lower()
        guide = STACK_GUIDES.get(ext)
        if guide and guide not in guides:
            guides[guide] = guide
    return list(guides.values())


def _resolve_rules_dir(*, orchestrator_root: str | Path | None = None, rules_dir: str | Path | None = None) -> Path:
    """Resolve the review-rules directory.

    Order: explicit ``rules_dir`` arg > module-level ``RULES_DIR`` override
    (test/CLI hook) > package-bundled defaults. The legacy
    ``<orchestrator_root>/docs/workbay/rules`` lookup is no longer
    consulted: review guides ship with the package itself.
    """
    if rules_dir is not None:
        return Path(rules_dir).expanduser().resolve()
    if RULES_DIR != DEFAULT_RULES_DIR:
        return RULES_DIR
    return RULES_DIR


def _read_guide(
    filename: str, *, orchestrator_root: str | Path | None = None, rules_dir: str | Path | None = None
) -> str:
    """Read a review guide file from the rules directory."""
    guide_path = _resolve_rules_dir(orchestrator_root=orchestrator_root, rules_dir=rules_dir) / filename
    if not guide_path.is_file():
        return ""
    return guide_path.read_text()


# ---------------------------------------------------------------------------
# Prompt rendering
# ---------------------------------------------------------------------------


class ReviewScope(TypedDict):
    changed_files: list[str]
    review_kind: ReviewKind
    scope_source: ReviewScopeSource
    scope_reason: str | None
    commit_sha: NotRequired[str | None]


def _guide_heading(filename: str) -> str:
    return Path(filename).stem.replace("-", " ").replace("_", " ").upper()


def _lookup_related_prior_work(
    *,
    lane_objective: str,
    changed_files: list[str],
    task_ref: str | None,
) -> dict[str, Any] | None:
    """Return advisory semantic matches, omitting typed empty states.

    Expected import, filesystem, and database availability failures are
    observable but non-gating. Unexpected failures propagate so programming
    defects cannot masquerade as an ordinary empty semantic result.
    """
    query_parts: list[str] = []
    objective = lane_objective.strip()
    if objective:
        query_parts.append(f"Lane objective: {objective[:1_200]}")
    if changed_files:
        bounded_files = [path[:300] for path in changed_files[:50]]
        query_parts.append("Changed files:\n" + "\n".join(bounded_files))
    if not query_parts:
        return None

    try:
        from workbay_handoff_mcp import api as handoff_api  # noqa: PLC0415
        from workbay_handoff_mcp.runtime import RuntimeNotConfiguredError  # noqa: PLC0415
    except ImportError as exc:
        logger.warning(
            "prior-work lookup unavailable (%s): %s",
            type(exc).__name__,
            exc,
        )
        return None

    try:
        result = handoff_api.find_related_prior_work(
            text="\n".join(query_parts),
            task_ref=task_ref,
            limit=RELATED_PRIOR_WORK_LIMIT,
        )
    except ImportError as exc:
        if (exc.name or "").split(".", 1)[0] not in {"numpy", "onnxruntime", "tokenizers"}:
            raise
        logger.warning(
            "prior-work lookup unavailable (%s): %s",
            type(exc).__name__,
            exc,
        )
        return None
    except (OSError, RuntimeNotConfiguredError, sqlite3.Error) as exc:
        logger.warning(
            "prior-work lookup unavailable (%s): %s",
            type(exc).__name__,
            exc,
        )
        return None
    if not isinstance(result, dict) or result.get("status") != "ok_with_results":
        return None
    matches = result.get("results")
    if not isinstance(matches, list) or not matches:
        return None
    return result


def _render_related_prior_work(prior_work: Mapping[str, Any] | None) -> list[str]:
    """Render bounded matches without treating empty states as evidence."""
    if not isinstance(prior_work, Mapping) or prior_work.get("status") != "ok_with_results":
        return []
    matches = prior_work.get("results")
    if not isinstance(matches, list):
        return []

    rendered: list[str] = []
    for match in matches[:RELATED_PRIOR_WORK_LIMIT]:
        if not isinstance(match, Mapping):
            continue
        snippet = " ".join(str(match.get("snippet") or "").split())
        if not snippet:
            continue
        snippet = snippet[:RELATED_PRIOR_WORK_SNIPPET_MAX_CHARS]
        score = match.get("score")
        score_text = f"{float(score):.3f}" if isinstance(score, (int, float)) else "?"
        kind = str(match.get("entity_kind") or "?").strip() or "?"
        entity_id = str(match.get("entity_id") or "?").strip() or "?"
        rendered.append(f"- {score_text} {kind} {entity_id}: {snippet}")
    return rendered


THREAT_MODEL_SECTION_HEADER = "--- THREAT MODEL ---"
_THREAT_MODEL_REVIEW_INSTRUCTION = (
    "Threat model. The packet above is read from the integration tip, never from this branch. For each finding "
    "set threat_class to the declared threat class it exercises, or null. Report code that contradicts a "
    "surface's declared assumption in threat_model_escalations (surface_id, threat_class, severity high or "
    "medium, file_path, line_start, contradicted_claim, evidence_summary, test_node_id or null), never as a "
    "finding whose description starts with [threat_model_escalation:. Re-report every previously promoted "
    "escalation blocker that is still open through threat_model_escalations. A medium or low finding whose "
    "threat_class is out of scope for every surface covering its file is recorded as follow_up; high severity "
    "is never downgraded."
)


def _pinned_threat_model_base(repo: Path, pin: Mapping[str, Any]) -> dict[str, Any]:
    """Re-read the pinned registry at the pinned integration tip; any drift raises ``ValueError``.

    Canon v0.31.1 [OBS-09] Independent watcher the optimizer cannot tune: the
    registry comes from the pinned integration-tip commit, never this branch.
    """
    from workbay_orchestrator_mcp.orchestration.review_cycle_dispatch import (  # noqa: PLC0415
        resolve_threat_model_base,
    )

    tip = pin.get("integration_tip_sha")
    if not isinstance(tip, str) or not tip:
        raise ValueError("threat_model_pin_mismatch")
    base = resolve_threat_model_base(repo, integration_tip_sha=tip)
    if (
        base is None
        or base["registry_path"] != pin.get("registry_path")
        or base["registry_sha256"] != pin.get("registry_sha256")
    ):
        raise ValueError("threat_model_pin_mismatch")
    return base


def threat_model_review_context(repo: Path | None, pin: Any) -> ThreatModelReviewContext | None:
    """The scoping context for an exact dispatch pin, or ``None`` (no scoping).

    ``None`` never downgrades anything, so an absent, malformed or drifted pin
    fails safe: every finding keeps its blocking classification.
    """
    if repo is None or not isinstance(pin, Mapping):
        return None
    try:
        base = _pinned_threat_model_base(Path(repo), pin)
    except ValueError as exc:
        logger.warning("threat-model review scope unavailable: %s", exc)
        return None
    return ThreatModelReviewContext(
        registry=base["registry"],
        registry_path=base["registry_path"],
        registry_sha256=base["registry_sha256"],
        integration_tip_sha=base["integration_tip_sha"],
    )


def _threat_model_packet_lines(repo: Path | None, pin: Any) -> list[str]:
    """The bounded (<= 2,048 UTF-8 bytes) packet for the pinned surfaces, or ``[]`` (zero bytes)."""
    if repo is None or not isinstance(pin, Mapping):
        return []
    from workbay_protocol.threat_model import render_threat_model_packet  # noqa: PLC0415

    from workbay_orchestrator_mcp.orchestration.lane_prompt import _pinned_scope  # noqa: PLC0415

    try:
        base = _pinned_threat_model_base(Path(repo), pin)
        scope = _pinned_scope(base, pin)
        if not scope.surfaces:
            return []
        packet = render_threat_model_packet(scope, integration_tip_sha=base["integration_tip_sha"])
    except ValueError as exc:
        logger.warning("threat-model review packet unavailable: %s", exc)
        return []
    return packet.splitlines() if packet else []


def resolve_review_threat_model_pin(
    worktree_path: Path,
    *,
    task_ref: str | None,
    lane_id: str | None,
    orchestrator_root: Path | None,
    changed_files: list[str],
) -> dict[str, Any] | None:
    """The dispatch pin for this review, resolved from the integration tip when not supplied.

    The active dispatch receipt for this exact lane wins (its pin was bound
    before reservation). Otherwise the one hoisted ``resolve_threat_model_base``
    resolver pins ``refs/heads/<integration>`` and the tip..HEAD diff; the lane's
    committed base is never used. A missing integration branch binds no pin.
    """
    from workbay_orchestrator_mcp.orchestration.review_cycle_dispatch import (  # noqa: PLC0415
        ACTIVE_DISPATCH,
        THREAT_MODEL_TIP_UNRESOLVED,
        build_base_threat_model_pin,
    )

    active = ACTIVE_DISPATCH.get()
    if isinstance(active, dict) and isinstance(active.get("threat_model_pin"), dict):
        owner = active.get("managed_identity") or {}
        if (owner.get("task_ref"), owner.get("lane_id")) == (task_ref, lane_id):
            return dict(active["threat_model_pin"])
    head_sha = _git_stdout(worktree_path, "rev-parse", "--verify", "--end-of-options", "HEAD^{commit}") or None
    try:
        return build_base_threat_model_pin(
            Path(worktree_path),
            paths=[path for path in changed_files if isinstance(path, str)],
            task_ref=task_ref,
            lane_id=lane_id,
            orchestrator_root=Path(orchestrator_root) if orchestrator_root is not None else None,
            head_sha=head_sha,
        )
    except ValueError as exc:
        if str(exc) != THREAT_MODEL_TIP_UNRESOLVED:
            logger.warning("threat-model review pin unavailable: %s", exc)
        return None


def _ratchet_context_identity(ratchet_context: Any) -> dict[str, Any]:
    """Carrier binding to the stable receipt identity, never the moving ``baseline_tip``."""
    if ratchet_context is None:
        return {"mode": "context_none"}
    return {
        "mode": "ratcheted",
        "preceding_pass_id": ratchet_context.preceding_pass_id,
        "reviewed_tip": ratchet_context.reviewed_tip,
    }


def _carrier_details(carrier_findings: list[dict[str, Any]], carrier_escalations: list[dict[str, Any]]) -> str:
    """The v2 marker block: pre-ratchet findings plus raw escalations (converted once at harvest)."""
    payload: Any = carrier_findings
    if carrier_escalations:
        payload = {"findings": carrier_findings, "threat_model_escalations": carrier_escalations}
    return "GROK_REVIEW_FINDINGS_JSON\n" + json.dumps(payload)


def _build_review_prompt(
    *,
    changed_files: list[str],
    diff_stat: str,
    unified_diff: str = "",
    diff_base: str = "HEAD",
    diff_label: str | None = None,
    stack_guides: list[str],
    review_subject: Mapping[str, Any] | None = None,
    main_guide_filename: str = "branch-review-guide.md",
    lane_id: str | None = None,
    prior_work: Mapping[str, Any] | None = None,
    orchestrator_root: str | Path | None = None,
    rules_dir: str | Path | None = None,
    threat_model_pin: Mapping[str, Any] | None = None,
    threat_model_repo: str | Path | None = None,
) -> str:
    """Assemble the full review prompt from guide content, stack guides, and diff context.

    With a ``threat_model_pin`` matching at least one surface, a bounded
    ``--- THREAT MODEL ---`` packet follows the review subject. Without one the
    section is omitted entirely (zero bytes).
    """
    sections: list[str] = []

    sections.append("You are a code reviewer. Review the following lane changes using the checklist below.")
    sections.append(
        "Return ONLY a JSON object matching the required output schema. Do not include markdown fences or commentary."
    )

    if lane_id:
        sections.append(f"\nLane: {lane_id}")

    prior_work_lines = _render_related_prior_work(prior_work)
    if prior_work_lines:
        sections.append("\n--- RELATED HISTORICAL PRIOR WORK ---\n")
        sections.append(
            "These rank-only semantic matches are advisory historical context; they do not establish that an issue "
            "was adjudicated or resolved, or that it is absent from this branch. Use them to understand earlier "
            "work, but report any defect independently present in the current diff. They must not filter, gate, "
            "or auto-close any finding you independently identify."
        )
        sections.extend(prior_work_lines)

    # Main review guide
    main_guide = _read_guide(main_guide_filename, orchestrator_root=orchestrator_root, rules_dir=rules_dir)
    if main_guide:
        sections.append(f"\n--- {_guide_heading(main_guide_filename)} ---\n")
        sections.append(main_guide)

    # Stack-specific guides
    for guide_name in stack_guides:
        guide_content = _read_guide(guide_name, orchestrator_root=orchestrator_root, rules_dir=rules_dir)
        if guide_content:
            sections.append(f"\n--- {_guide_heading(guide_name)} ---\n")
            sections.append(guide_content)

    # Changed files
    if review_subject is not None:
        sections.append("\n--- REVIEW SUBJECT ---\n")
        sections.append(json.dumps(dict(review_subject), sort_keys=True))

    packet_lines = _threat_model_packet_lines(
        Path(threat_model_repo) if threat_model_repo is not None else None, threat_model_pin
    )
    if packet_lines:
        sections.append(f"\n{THREAT_MODEL_SECTION_HEADER}\n")
        sections.append("\n".join(packet_lines))
        sections.append(_THREAT_MODEL_REVIEW_INSTRUCTION)

    sections.append("\n--- CHANGED FILES ---\n")
    if changed_files:
        for f in changed_files:
            sections.append(f"- {f}")
    else:
        sections.append("(no changed files detected)")

    # Diff stat
    if diff_stat:
        sections.append("\n--- DIFF STAT ---\n")
        sections.append(diff_stat)

    diff_label = diff_label or (
        "HEAD..worktree (uncommitted)" if diff_base == "uncommitted" else f"{diff_base[:10]}..HEAD"
    )
    sections.append(f"\n--- DIFF ({diff_label}) ---\n")
    sections.append(unified_diff)
    sections.append(
        "Use the typed REVIEW SUBJECT to establish the review boundary; this DIFF section is the authoritative "
        "change under review; "
        f"ignore files under {' or '.join(REVIEW_SCRATCH_PREFIXES)} unless they appear in the diff."
    )
    sections.append("\n--- INSTRUCTIONS ---\n")
    sections.append(
        "Walk through each checklist item for the changed files above. "
        "For each issue found, add a finding to the findings array with severity, category, "
        "file_path, description, impact, origin, and optionally line_start, line_end, and fix. "
        "If no issues are found, return an empty findings array with a summary noting the review was clean."
    )
    sections.append(
        "Blocking scope (review scope v2). Every defect is still reported. Only findings that cause real problems "
        'hold the review. Set impact to "blocking" only when a realistic operator or production path (normal use, '
        "ordinary concurrency, an ordinary crash or restart, input the system actually produces) loses or corrupts "
        "data, deletes unintegrated work, hangs, crashes, leaks a secret or privilege, or makes an existing test red. "
        'Name that path in the description. Use "follow_up" for everything else: contrived synthetic setups no real '
        "workflow produces, hardening, defense in depth, style, naming, missing extra tests, and docs. Do not raise "
        "a severity to make an edge case blocking. "
        'Set origin to "listed_open" for a listed prior finding that is still open, "pre_existing" for a defect '
        'that also reproduces on the base tree, and "introduced" for a defect this diff adds or makes worse. When '
        'unsure, use "introduced". '
        "Judge exactly these: (1) each listed prior finding is closed by executed evidence; (2) regressions this "
        "diff introduces or makes worse; (3) identity, test weakening, and lane-caused reds in existing suites."
    )
    sections.append(
        "Format stage: formatting, lint and style are handled by the formatter stage, not by this review. "
        'Tag every such finding with category "STYLE" and impact "follow_up". A STYLE finding never holds a verdict.'
    )
    sections.append(
        "Gate questions. Answer each with yes or no. A yes holds the review only when you name the realistic path "
        "in the finding's description:\n"
        "1. Does this diff make a realistic operator or production path lose, corrupt, or delete unintegrated data?\n"
        "2. Does this diff make a realistic path hang, crash, or leak a secret or privilege?\n"
        "3. Is any listed prior finding still open, without executed evidence that it is closed?\n"
        "4. Does this diff introduce a regression, or make an existing defect worse?\n"
        "5. Does this diff weaken an identity or test assertion, or turn an existing suite red?"
    )
    sections.append(
        "Not your problem. Record each of these as a follow_up finding; none of them holds the review:\n"
        "- style, formatting, lint, and naming (formatter stage, category STYLE)\n"
        "- hypothetical hardening and defense in depth\n"
        "- defects outside the diff, including pre-existing defects that also reproduce on the base tree"
    )

    return "\n".join(sections)


def _resolve_review_scope(
    *,
    worktree_path: Path,
    task_ref: str | None,
    orchestrator_root: Path | None,
    review_kind: ReviewKind | str | None,
    use_latest_slice: bool,
    committed_base: tuple[str, str] | None = None,
) -> ReviewScope:
    from workbay_handoff_mcp.enums import ReviewKind, ReviewScopeSource  # noqa: PLC0415

    preferred_review_kind = ReviewKind(review_kind) if review_kind is not None else ReviewKind.BRANCH
    if use_latest_slice and task_ref and orchestrator_root is not None:
        from workbay_handoff_mcp import RuntimeConfig, configure_runtime  # noqa: PLC0415

        from workbay_orchestrator_mcp.lanes import get_latest_slice_review_packet  # noqa: PLC0415

        runtime = RuntimeConfig.for_repo(orchestrator_root)
        configure_runtime(runtime)
        payload = _load_mcp_payload(
            get_latest_slice_review_packet(
                task_ref=task_ref,
                review_kind=preferred_review_kind.value,
            )
        )
        if payload.get("ok"):
            packet = payload["packet"]
            return {
                "changed_files": list(packet.get("changed_files") or []),
                "review_kind": ReviewKind(str(packet.get("review_kind") or ReviewKind.BRANCH.value)),
                "scope_source": ReviewScopeSource(
                    str(packet.get("scope_source") or ReviewScopeSource.SLICE_PACKET.value)
                ),
                "scope_reason": None,
                "commit_sha": packet.get("commit_sha"),
            }
        fallback_files, fallback_reason = _branch_diff_scope(worktree_path, committed_base)
        packet_reason = str(payload.get("error") or "latest slice packet lookup failed")
        return {
            "changed_files": fallback_files,
            "review_kind": preferred_review_kind,
            "scope_source": ReviewScopeSource.BRANCH_DIFF,
            "scope_reason": f"{packet_reason}; {fallback_reason}" if fallback_reason else packet_reason,
        }

    branch_files, branch_reason = _branch_diff_scope(worktree_path, committed_base)
    return {
        "changed_files": branch_files,
        "review_kind": preferred_review_kind,
        "scope_source": ReviewScopeSource.BRANCH_DIFF,
        "scope_reason": branch_reason,
    }


# ---------------------------------------------------------------------------
# Finding ID generation
# ---------------------------------------------------------------------------


def _generate_finding_id(lane_id: str | None, index: int, finding: dict[str, Any]) -> str:
    """Return PREFIX-lanehash-S-contenthash; index is ignored for compatibility.

    Lane normalization preserves punctuation; content uses stripped category/path,
    the line number, and whitespace-collapsed lowercase description. Report order
    and operation tokens never enter the key. Recording adds duplicate suffixes.
    """
    lane = (lane_id or "review").strip().lower()
    prefix = lane.upper().replace("-", "")[:6]
    lane_key = hashlib.sha256(lane.encode()).hexdigest()[:16]
    content = [
        str(finding.get("category") or "").strip().lower(),
        str(finding.get("file_path") or "").strip(),
        finding.get("line_start"),
        " ".join(str(finding.get("description") or "").lower().split()),
    ]
    content_key = hashlib.sha256(json.dumps(content, ensure_ascii=False, separators=(",", ":")).encode()).hexdigest()[
        :24
    ]
    severity_char = {"high": "H", "medium": "M", "low": "L"}.get(str(finding.get("severity", "")).strip().lower(), "X")
    return f"{prefix}-{lane_key}-{severity_char}-{content_key}"


# ---------------------------------------------------------------------------
# Codex execution
# ---------------------------------------------------------------------------


# ---------------------------------------------------------------------------
# Result validation
# ---------------------------------------------------------------------------


def _load_mcp_payload(payload: dict[str, Any] | str | bytes | bytearray) -> dict[str, Any]:
    if isinstance(payload, dict):
        return payload
    loaded = json.loads(payload)
    if not isinstance(loaded, dict):
        raise RuntimeError(f"Expected MCP payload object, got {type(loaded).__name__}.")
    return loaded


def _raw_tail(result: Any, *, max_chars: int = _RAW_TAIL_CHARS) -> str:
    """Bounded tail of a review payload for typed degrade diagnostics ([OBS-04])."""
    if isinstance(result, dict):
        try:
            text = json.dumps(result, ensure_ascii=False, sort_keys=True, default=str)
        except (TypeError, ValueError):
            text = str(result)
    else:
        text = str(result)
    if len(text) <= max_chars:
        return text
    return text[-max_chars:]


def _unparseable_review_result(result: Any, *, reason: str) -> dict[str, Any]:
    """Typed degrade for unparseable smoke-review output ([OBS-08], [OBS-04], D9)."""
    harvested = _findings_from_blockers(result)
    if harvested:
        summary = "Smoke review unparseable; salvaged reviewer blockers as findings."
        if isinstance(result, dict):
            original = result.get("summary")
            if isinstance(original, str) and original.strip():
                summary = original
        return {
            "findings": harvested,
            "summary": summary,
            "raw_tail": _raw_tail(result),
            "result_parse": "ok",
        }
    return {
        "review": REVIEW_SKIPPED_UNPARSEABLE,
        "findings": [],
        "summary": f"Smoke review unparseable ({reason}); non-authoritative degrade.",
        "raw_tail": _raw_tail(result),
        # implementation note D9: empty findings + result_parse=degraded is not a clean review.
        "result_parse": "degraded",
    }


# Engine-generated blockers are control markers, not reviewer defects.
_BLOCKER_CONTROL_TOKENS = frozenset({"result_unparseable", "admission_deferred"})
_BLOCKER_CONTROL_PREFIXES = frozenset({"Review did not converge after"})
_BLOCKER_SEVERITY_RE = re.compile(r"\b(HIGH|MEDIUM|LOW)\b", re.IGNORECASE)
_BLOCKER_FILE_PATH_RE = re.compile(r"(?:[A-Za-z0-9_.-]+/)+[A-Za-z0-9_.-]+\.[A-Za-z0-9]+")


def _findings_from_blockers(result: Any) -> list[dict[str, Any]]:
    """Salvage schema-valid findings from a handoff-shaped ``blockers`` list.

    Used only on the tolerant missing-findings path. Unlabelled reviewer
    blockers default to high so the harvest fails closed ([SECD-05]).
    """
    if not isinstance(result, dict):
        return []
    blockers = result.get("blockers")
    if not isinstance(blockers, list) or not blockers:
        return []
    findings: list[dict[str, Any]] = []
    for item in blockers:
        if not isinstance(item, str):
            continue
        text = item.strip()
        if not text:
            continue
        if text in _BLOCKER_CONTROL_TOKENS or any(text.startswith(prefix) for prefix in _BLOCKER_CONTROL_PREFIXES):
            continue
        severity_match = _BLOCKER_SEVERITY_RE.search(text)
        severity = severity_match.group(1).lower() if severity_match else "high"
        path_match = _BLOCKER_FILE_PATH_RE.search(text)
        findings.append(
            {
                "severity": severity,
                "category": "GAP",
                "file_path": path_match.group(0) if path_match else "unknown",
                "description": item,
                "finding_source": "blockers",
            }
        )
    return findings


def _finding_field_error(finding: Any, index: int) -> str | None:
    """Return a per-finding validation error, or None when the item is well-formed."""
    valid_severities = {"high", "medium", "low"}
    valid_categories = {"ANTIPATTERN", "DEAD_CODE", "COMPLEXITY", "GAP", "STYLE"}
    if not isinstance(finding, dict):
        return f"Finding [{index}] is not an object."
    for required in ("severity", "category", "file_path", "description"):
        if required not in finding:
            return f"Finding [{index}] missing required field '{required}'."
    severity = str(finding["severity"]).lower()
    if severity not in valid_severities:
        return f"Finding [{index}] has invalid severity '{finding['severity']}'. Valid: {sorted(valid_severities)}"
    if finding["category"] not in valid_categories:
        return f"Finding [{index}] has invalid category '{finding['category']}'. Valid: {sorted(valid_categories)}"
    if not isinstance(finding["description"], str) or not finding["description"].strip():
        return f"Finding [{index}] has empty description."
    return None


def _tolerant_escalations(raw: Any) -> tuple[list[dict[str, Any]], list[str]]:
    """Schema-valid ``threat_model_escalations`` copies plus a note for every dropped entry."""
    if raw is None:
        return [], []
    if not isinstance(raw, list):
        return [], ["threat_model_escalations is not an array"]
    kept: list[dict[str, Any]] = []
    dropped: list[str] = []
    for i, escalation in enumerate(raw):
        err = _escalation_document_error(escalation)
        if err is None:
            kept.append(dict(escalation))
        else:
            dropped.append(f"Escalation [{i}] is invalid: {err}")
    return kept, dropped


def _validate_review_result(result: Any, *, tolerant: bool = False) -> dict[str, Any]:
    """Validate the review result against the expected schema shape.

    When ``tolerant`` is True (grok-family smoke review):
    - Only a **non-empty** object that fails review-schema parsing degrades to
      typed ``skipped_unparseable`` ([OBS-08]). Empty/missing ``raw_payload`` is a
      transport failure (VM unreachable, exit-78/3, etc.) and raises exactly like
      the strict path so blockers/handoff_action are not masked as converged
      (0144 R3 / HIGH-2).
    - When the findings key is present as a list, salvage well-formed items and
      drop invalid ones with a note in ``raw_tail`` ([OBS-04]).
    Codex / non-tolerant paths stay strict (any field error raises).
    """
    # Empty/missing payload = transport failure: never tolerant-degrade.
    # Strict-path failure shape (mirror RuntimeError messages below).
    if result is None:
        raise RuntimeError(f"Review result must be an object, got {type(result).__name__}.")
    if isinstance(result, dict) and not result:
        raise RuntimeError("Review result missing required 'findings' key.")

    try:
        if not isinstance(result, dict):
            raise RuntimeError(f"Review result must be an object, got {type(result).__name__}.")
        if "summary" not in result:
            raise RuntimeError("Review result missing required 'summary' key.")
        if "findings" not in result:
            if not tolerant:
                raise RuntimeError("Review result missing required 'findings' key.")
            out = dict(result)
            harvested = _findings_from_blockers(result)
            out["raw_tail"] = _raw_tail(result)
            if "threat_model_escalations" in result:
                # [FM-04]: never forward raw model escalations; keep only schema-valid
                # entries and note every drop, exactly like the findings-present branch.
                kept, escalation_drops = _tolerant_escalations(result.get("threat_model_escalations"))
                out["threat_model_escalations"] = kept
                if escalation_drops:
                    note = f"dropped {len(escalation_drops)} invalid escalation(s): "
                    out["raw_tail"] = f"{out['raw_tail']}\n{note}{_raw_tail('; '.join(escalation_drops))}"
            if harvested:
                out["findings"] = harvested
                out["result_parse"] = "ok"
                out.pop("blockers", None)
                return out
            out["findings"] = []
            out["_missing_findings_key"] = True
            return out
        findings = result.get("findings")
        if not isinstance(findings, list):
            raise RuntimeError("Review result 'findings' must be an array.")
        if not isinstance(result["summary"], str) or not result["summary"].strip():
            raise RuntimeError("Review result 'summary' must be a non-empty string.")

        salvaged: list[Any] = []
        dropped: list[str] = []
        for i, finding in enumerate(findings):
            err = _finding_field_error(finding, i)
            if err is None:
                # Untrusted ingress (internal, Canon v0.31.1 [SEC-01]): only the
                # engine mints threat_model_* reasons and [threat_model_escalation:] tags.
                normalized = sanitize_model_impact_reason(finding)
                normalized["severity"] = str(finding["severity"]).lower()
                if not _valid_threat_class(normalized.get("threat_class")):
                    # An unknown class cannot be scoped; null keeps the finding unscoped (fail safe).
                    normalized["threat_class"] = None
                salvaged.append(normalized)
                continue
            if not tolerant:
                raise RuntimeError(err)
            dropped.append(err)

        escalations: list[dict[str, Any]] = []
        raw_escalations = result.get("threat_model_escalations")
        if raw_escalations is not None and not isinstance(raw_escalations, list):
            if not tolerant:
                raise RuntimeError("Review result 'threat_model_escalations' must be an array.")
            dropped.append("threat_model_escalations is not an array")
            raw_escalations = None
        for i, escalation in enumerate(raw_escalations or ()):
            err = _escalation_document_error(escalation)
            if err is None:
                escalations.append(dict(escalation))
                continue
            message = f"Escalation [{i}] is invalid: {err}"
            if not tolerant:
                raise RuntimeError(message)
            dropped.append(message)

        if not dropped:
            out = dict(result)
            out["findings"] = salvaged
            if raw_escalations is not None:
                out["threat_model_escalations"] = escalations
            return out

        # Tolerant salvage: keep valid findings; note drops in raw_tail ([OBS-04]).
        # S1-A-01: the note is bounded via _raw_tail/_RAW_TAIL_CHARS — a large
        # malformed findings array would otherwise inflate raw_tail without limit
        # (50KB+ observed); the drop COUNT survives ahead of the capped detail.
        out = dict(result)
        out["findings"] = salvaged
        if raw_escalations is not None or "threat_model_escalations" in result:
            out["threat_model_escalations"] = escalations
        note = f"dropped {len(dropped)} invalid finding(s): {_raw_tail('; '.join(dropped))}"
        prior_tail = out.get("raw_tail")
        if isinstance(prior_tail, str) and prior_tail.strip():
            out["raw_tail"] = f"{_raw_tail(prior_tail)}\n{note}"
        else:
            out["raw_tail"] = note
        return out
    except RuntimeError as exc:
        if tolerant:
            return _unparseable_review_result(result, reason=str(exc))
        raise


# ---------------------------------------------------------------------------
# MCP recording
# ---------------------------------------------------------------------------


class FindingsPersistResult(TypedDict):
    legacy_reconciliation: Literal["reconciled", "none", "unknown"]
    legacy_cause: str | None
    recorded_ids: list[str]
    unrecorded_ids: list[str]
    unrecorded_findings: list[dict[str, Any]]
    causes: dict[str, str]
    #: B3 annotations: protocol downgrades that were NOT written over an open blocker.
    protocol_advisories: NotRequired[list[dict[str, Any]]]


_TERMINAL_ID_COLLISION_NEEDLE = "is terminal (status="
_TERMINAL_ID_COLLISION_HINT = "Use a new finding_id."
_TERMINAL_ID_REKEY_START = 2
_TERMINAL_ID_REKEY_MAX_ATTEMPTS = 8
_REKEY_DESCRIPTION_TEMPLATE = "[re-keyed from {original_id}: terminal id collision] "


def _is_terminal_finding_id_collision(cause: str) -> bool:
    text = str(cause)
    return _TERMINAL_ID_COLLISION_NEEDLE in text and _TERMINAL_ID_COLLISION_HINT in text


def _rekeyed_finding_id(original_id: str, attempt: int) -> str:
    return f"{original_id}-R{attempt}"


def _rekeyed_description(original_id: str, description: str) -> str:
    prefix = _REKEY_DESCRIPTION_TEMPLATE.format(original_id=original_id)
    if str(description).startswith(prefix):
        return str(description)
    return prefix + str(description)


class FindingsPersistError(RuntimeError):
    """No writes acknowledged; retain reconciliation evidence for rescue."""

    def __init__(self, message: str, persist: FindingsPersistResult):
        super().__init__(message)
        self.persist = persist


class LegacyFindingAmbiguityWarning(UserWarning):
    """Multiple positional rows match a content-addressed finding."""


class LegacyFindingLaneWarning(UserWarning):
    """A positional match has missing or conflicting lane attribution."""


def _persist_result(
    recorded_ids: list[str],
    *,
    unrecorded_ids: list[str] | None = None,
    unrecorded_findings: list[dict[str, Any]] | None = None,
    causes: dict[str, str] | None = None,
    legacy_reconciliation: Literal["reconciled", "none", "unknown"] = "none",
    protocol_advisories: list[dict[str, Any]] | None = None,
) -> FindingsPersistResult:
    result: FindingsPersistResult = {
        "legacy_reconciliation": legacy_reconciliation,
        "legacy_cause": (causes or {}).get("legacy_reconciliation"),
        "recorded_ids": list(recorded_ids),
        "unrecorded_ids": list(unrecorded_ids or []),
        "unrecorded_findings": list(unrecorded_findings or []),
        "causes": dict(causes or {}),
    }
    if protocol_advisories:
        result["protocol_advisories"] = [dict(item) for item in protocol_advisories]
    return result


def _is_convergence_downgrade(item: Mapping[str, Any]) -> bool:
    return str(item.get("impact_reason") or "").startswith(CONVERGENCE_DOWNGRADE_PREFIX)


def _preserves_open_blocker(item: Mapping[str, Any], row: Mapping[str, Any] | None) -> bool:
    """B3: a protocol downgrade never overwrites an open blocking coordinator row."""
    return _is_convergence_downgrade(item) and row is not None and row.get("status") == "open" and is_blocking(row)


def _persist_shortfall_block(source: Any) -> dict[str, Any]:
    """Copy recorded/unrecorded ids, verbatim refused bodies, and causes.

    Accepts a structured persist result or ``FindingsPersistError`` (REF-26).
    Consumers (harvest exception/partial/salvage and ``run_review``) must not
    pick a subset of these keys — a refused body has to stay nameable (OBS-08).
    """
    persist = source.persist if isinstance(source, FindingsPersistError) else source
    if not isinstance(persist, Mapping):
        persist = {}
    findings = persist.get("unrecorded_findings") or []
    return {
        "recorded_ids": list(persist.get("recorded_ids") or []),
        "unrecorded_ids": list(persist.get("unrecorded_ids") or []),
        "unrecorded_findings": [dict(item) for item in findings if isinstance(item, Mapping)],
        "causes": dict(persist.get("causes") or {}),
    }


def _record_findings(
    findings: list[dict[str, Any]],
    *,
    task_ref: str,
    session: str,
    lane_id: str | None = None,
    orchestrator_root: Path,
    reconcile_committed: bool = False,
    operation_token: str | None = None,
    review_context: Any = None,
) -> FindingsPersistResult:
    """Record each finding into MCP, salvaging failed batches row by row.

    Returns recorded/unrecorded ids after salvage. Raises only when zero rows
    landed — a subset write is a persist result, not an exception.

    A per-row persist ``ok`` is commit-ok: the writer committed that row on
    this connection. It is not crash-durable; WAL ``synchronous=NORMAL`` can
    still lose a committed row across a host crash before the next checkpoint.
    """

    from workbay_handoff_mcp import RuntimeConfig, batch_record_review_findings, configure_runtime

    runtime = RuntimeConfig.for_repo(orchestrator_root)
    configure_runtime(runtime)

    import sqlite3

    from workbay_handoff_mcp import list_review_findings
    from workbay_handoff_mcp.runtime import RuntimeNotConfiguredError

    legacy_rows = []
    offset = 0
    legacy_cause = None
    # A fresh state has no positional rows; let the writer initialize it.
    while findings and (runtime.db_path.exists() or reconcile_committed):
        try:
            response = _load_mcp_payload(
                list_review_findings(
                    task_ref=task_ref,
                    status="all",
                    limit=500,
                    offset=offset,
                )
            )
        except (sqlite3.Error, RuntimeNotConfiguredError) as exc:
            legacy_cause = f"{type(exc).__name__}: {exc}"[:500]
            break
        data = response.get("data") or {}
        if not response.get("ok"):
            if data.get("error") == "Finding not found for task.":
                break
            legacy_cause = str(data.get("error") or response.get("error") or "legacy read returned non-ok")
            break
        rows = data.get("findings")
        if not isinstance(rows, list):
            legacy_cause = "legacy finding reconciliation invalid"
            break
        legacy_rows.extend(rows)
        if not data.get("has_more"):
            break
        if not rows:
            legacy_cause = "legacy finding reconciliation pagination stalled"
            break
        offset += len(rows)
    snapshot_state: Literal["none", "ok", "unknown"] = "unknown" if legacy_cause else "ok" if legacy_rows else "none"
    if legacy_cause:
        legacy_cause = legacy_cause[:500]
        # DATA-03 / CARD-03: an unavailable compatibility snapshot must not
        # block writes or masquerade as proof that no legacy rows exist.
        legacy_rows = []
        logger.warning(
            "legacy_reconciliation=unknown (task_ref=%s session=%s lane_id=%s): %s",
            task_ref,
            session,
            lane_id,
            legacy_cause,
        )
    legacy_ids: set[str] = set()
    advisories: dict[str, dict[str, Any]] = {}

    def persist_result(
        recorded_ids: list[str],
        *,
        unrecorded_ids: list[str] | None = None,
        unrecorded_findings: list[dict[str, Any]] | None = None,
        causes: dict[str, str] | None = None,
    ) -> FindingsPersistResult:
        return _persist_result(
            recorded_ids,
            unrecorded_ids=unrecorded_ids,
            unrecorded_findings=unrecorded_findings,
            causes={**(causes or {}), **({"legacy_reconciliation": legacy_cause} if legacy_cause else {})},
            legacy_reconciliation=("unknown" if legacy_cause else "reconciled" if legacy_ids else "none"),
            protocol_advisories=list(advisories.values()),
        )

    def advise(item: Mapping[str, Any], action: str, row: Mapping[str, Any] | None = None) -> None:
        advisories[str(item["finding_id"])] = {
            "finding_id": item["finding_id"],
            "action": action,
            "impact_reason": item.get("impact_reason"),
            **({"stored_impact": row.get("impact"), "stored_impact_reason": row.get("impact_reason")}
               if row is not None else {}),
        }

    from workbay_orchestrator_mcp.orchestration.review_ratchet import review_source_actor

    actor = review_source_actor()
    if lane_id:
        actor["lane_id"] = lane_id

    batch_items: list[BatchFindingItem] = []
    recorded_ids: list[str] = []
    original_findings_by_id: dict[str, dict[str, Any]] = {}
    occurrences: dict[str, int] = {}
    # Canonical order also assigns duplicate ordinals consistently when ancillary
    # fields (such as a suggested fix) differ but the finding identity is equal.
    ordered = sorted(
        findings, key=lambda f: (_generate_finding_id(lane_id, 0, f), json.dumps(f, sort_keys=True, ensure_ascii=False))
    )
    named_ids = {}
    if review_context is not None:
        from workbay_handoff_mcp.review_findings_recording import _finding_content_fingerprint

        named_ids = {_finding_content_fingerprint(row["file_path"], row["description"]): row["finding_id"]
                     for row in review_context.listed_findings}
        # A newly proven regression reuses the controlled-reopened row, including
        # its disposition history, rather than creating another copy for this lane.
        for row in legacy_rows:
            if (review_context.reviewed_tip in str(row.get("last_reopen_reason") or "")
                    and str(row.get("last_reopen_reason") or "").startswith("D1 ")
                    and row.get("status") == "open" and is_blocking(row)):
                named_ids[_finding_content_fingerprint(row["file_path"], row["description"])] = row["finding_id"]
    for finding in ordered:
        base_id = _generate_finding_id(lane_id, 0, finding)
        occurrences[base_id] = occurrences.get(base_id, 0) + 1
        ordinal = occurrences[base_id]
        finding_id = base_id if ordinal == 1 else f"{base_id}-{ordinal}"
        if named_ids:
            fingerprint = _finding_content_fingerprint(finding["file_path"],
                f"[{finding.get('category') or 'GAP'}] {finding.get('description') or ''}")
            finding_id = named_ids.get(fingerprint, finding_id)
        prefix, _, severity, _ = base_id.split("-", 3)
        candidates = [
            row
            for row in legacy_rows
            if re.fullmatch(rf"{re.escape(prefix)}-{severity}-[0-9]+", str(row.get("finding_id") or ""))
            and str(row.get("file_path") or "").strip() == str(finding.get("file_path") or "").strip()
            and row.get("line_start") == finding.get("line_start")
            and " ".join(str(row.get("description") or "").lower().split())
            == " ".join(
                f"[{str(finding.get('category') or '').strip()}] {finding.get('description') or ''}".lower().split()
            )
        ]
        if len(candidates) == 1:
            candidate = candidates[0]
            stored_lane = candidate.get("lane_id")
            # Lane-less historical rows may alias only as the sole content
            # match in this task. A truncated prefix is never lane identity.
            lane_less = stored_lane in (None, "")
            if lane_less or not lane_id or stored_lane != lane_id:
                import warnings

                warnings.warn(
                    f"Legacy finding {candidate['finding_id']} has lane_id={stored_lane!r}; "
                    f"replay lane_id={lane_id!r}: "
                    + ("aliasing sole lane-less content match" if lane_less else "keeping separate hashed finding"),
                    LegacyFindingLaneWarning,
                    stacklevel=2,
                )
            if (lane_less or (lane_id and stored_lane == lane_id)) and candidate["finding_id"] not in legacy_ids:
                # Keep the original row intact, including all lifecycle metadata.
                # Each positional row can alias only one occurrence per report.
                finding_id = candidate["finding_id"]
                legacy_ids.add(finding_id)
        elif len(candidates) > 1:
            import warnings

            warnings.warn(
                f"Ambiguous legacy finding {base_id}: " + ", ".join(sorted(row["finding_id"] for row in candidates)),
                LegacyFindingAmbiguityWarning,
                stacklevel=2,
            )
        recorded_ids.append(finding_id)
        original_findings_by_id[finding_id] = dict(finding)

        details: ReviewFindingDetails = {}
        if "line_start" in finding and isinstance(finding["line_start"], int):
            details["line_start"] = finding["line_start"]
        if "line_end" in finding and isinstance(finding["line_end"], int):
            details["line_end"] = finding["line_end"]
        if "fix" in finding and isinstance(finding["fix"], str):
            details["fix"] = finding["fix"]

        description = f"[{finding['category']}] {finding['description']}"
        if finding.get("severity_coerced") is True:
            # The handoff details parser retains only line references and fix.
            description += f" [severity coerced from {finding.get('severity_raw')!r}]"
        if classify_impact(finding)[1] == FORMAT_STAGE_REASON:
            # Keep the existing D6 description wrapper as well as the structured reason.
            description = _format_stage_description(description)

        batch_items.append(
            {
                "finding_id": finding_id,
                "severity": finding["severity"],
                "file_path": finding["file_path"],
                "description": description,
                "details": details if details else None,
                **_review_protocol_fields(finding),
            }
        )

    def record(items: list[BatchFindingItem]) -> dict[str, Any]:
        def persist_classification(item: BatchFindingItem, row: dict[str, Any]) -> dict[str, Any] | None:
            fields = _review_protocol_fields(item)
            if row.get("status") != "open" or not any(row.get(key) != value for key, value in fields.items()):
                return None
            if _preserves_open_blocker(item, row):
                advise(item, "preserved_open_blocker", row)
                return None
            from workbay_handoff_mcp import review_findings

            response = _load_mcp_payload(
                review_findings(
                    review={
                        "operation": "update",
                        "status": "open",
                        "finding_id": item["finding_id"],
                        "task_ref": task_ref,
                        "session": session,
                        "actor": actor if actor else None,
                        **fields,
                    }
                )
            )
            if not response.get("ok"):
                return response
            # Refresh only after the handoff has committed the classification.
            row.update(fields)
            return None

        acknowledged = []
        guarded: list[BatchFindingItem] = []
        for item in items:
            row = next((row for row in legacy_rows if row.get("finding_id") == item["finding_id"]), None)
            if _preserves_open_blocker(item, row):
                # The existing open blocker keeps its row byte-for-byte, so
                # ``unresolved_listed`` stays authoritative; only annotate.
                advise(item, "preserved_open_blocker", row)
                acknowledged.append({"finding_id": item["finding_id"]})
                continue
            if legacy_cause and _is_convergence_downgrade(item):
                # The legacy read failed, so no snapshot proves the row is not an
                # open blocker: withhold the downgrade so the upsert's COALESCE
                # keeps any stored classification.
                advise(item, "classification_withheld_snapshot_unknown")
                item = {key: value for key, value in item.items()  # type: ignore[assignment]
                        if key not in ("impact", "origin", "impact_reason")}
            guarded.append(item)
        items = guarded
        for item in items:
            if item["finding_id"] in legacy_ids:
                row = next(row for row in legacy_rows if row.get("finding_id") == item["finding_id"])
                failure = persist_classification(item, row)
                if failure is not None:
                    return failure
                acknowledged.append({"finding_id": item["finding_id"]})
        items = [item for item in items if item["finding_id"] not in legacy_ids]
        pending = []
        if reconcile_committed and snapshot_state == "ok":
            # All statuses came from the single complete snapshot. An unknown
            # snapshot skips replay and lets the idempotent writer persist IDs.
            for item in items:
                rows = [row for row in legacy_rows if row.get("finding_id") == item["finding_id"]]
                for row in rows:
                    if (operation_token or row.get("session") == session) and all(
                        row.get(key) == item[key] for key in ("severity", "file_path", "description")
                    ):
                        failure = persist_classification(item, row)
                        if failure is not None:
                            return failure
                if any(
                    row.get("finding_id") == item["finding_id"]
                    and (
                        (operation_token or row.get("session") == session)
                        and all(row.get(key) == item[key] for key in ("severity", "file_path", "description"))
                        and all(row.get(key) == value for key, value in _review_protocol_fields(item).items())
                    )
                    for row in rows
                ):
                    acknowledged.append({"finding_id": item["finding_id"]})
                else:
                    pending.append(item)
                    if rows and not operation_token:
                        # Legacy receipts lack an operation token. An
                        # existing row with changed attribution is ambiguous;
                        # do not reopen it in an attempt to reconcile history.
                        raise RuntimeError("review replay legacy finding identity mismatch")
        else:
            pending = items
        if not pending:
            return {"ok": True, "data": {"written": len(acknowledged), "results": acknowledged}}
        for item in pending:
            row = next((row for row in legacy_rows if row.get("finding_id") == item["finding_id"]), None)
            if row is not None and row.get("status") == "open":
                failure = persist_classification(item, row)
                if failure is not None:
                    return failure
                # Legacy results omit classification; an upsert must retain it.
                for key in ("impact", "origin", "failure_scenario", "impact_reason"):
                    if key not in item and row.get(key) is not None:
                        item[key] = row[key]
        response = _load_mcp_payload(
            batch_record_review_findings(
                session=session,
                findings=pending,
                actor=actor if actor else None,
                task_ref=task_ref,
            )
        )
        if acknowledged and response.get("ok"):
            data = response.get("data") or {}
            data["results"] = list(data.get("results") or []) + acknowledged
            data["written"] = int(data.get("written") or 0) + len(acknowledged)
            response["data"] = data
        return response

    def failure_cause(result: dict[str, Any] | Exception) -> str:
        if isinstance(result, Exception):
            return f"{type(result).__name__}: {result}"
        error = result.get("error")
        data = result.get("data")
        if error is None and isinstance(data, dict):
            error = data.get("error")
        if error is not None and str(error).strip():
            return str(error)
        returned = json.dumps(result, ensure_ascii=False, sort_keys=True, default=str)
        return f"response omitted 'error'; returned payload={returned}"

    def envelope_data(result: dict[str, Any]) -> dict[str, Any]:
        data = result.get("data")
        return data if isinstance(data, dict) else {}

    def acknowledged_count(data: dict[str, Any]) -> int | None:
        for key in ("written", "findings_recorded_count"):
            value = data.get(key)
            if isinstance(value, int) and not isinstance(value, bool):
                return value
        return None

    def acknowledged_ids(result: dict[str, Any], expected_ids: list[str]) -> list[str]:
        """Ids a claimed-ok receipt actually persisted.

        Top-level ``ok`` is not enough. ``data.written`` (or
        ``data.findings_recorded_count``) must be present and compared with
        the submitted batch, and ``data.results`` must name those ids. A
        missing count is unproven, not agreement.
        """
        if not result.get("ok"):
            return []
        expected = list(expected_ids)
        data = envelope_data(result)
        written = acknowledged_count(data)
        results = data.get("results")
        matched: list[str] = []
        if isinstance(results, list):
            seen: set[str] = set()
            expected_set = set(expected)
            for item in results:
                if not isinstance(item, dict):
                    continue
                finding_id = item.get("finding_id")
                if isinstance(finding_id, str) and finding_id in expected_set and finding_id not in seen:
                    seen.add(finding_id)
                    matched.append(finding_id)
        if written is None:
            return []
        if written != len(expected):
            return matched
        if not isinstance(results, list):
            return []
        if set(matched) != set(expected):
            return matched
        return list(expected)

    def persist_receipt_ok(result: dict[str, Any] | Exception, expected_ids: list[str]) -> bool:
        if not isinstance(result, dict):
            return False
        acknowledged = acknowledged_ids(result, expected_ids)
        return len(acknowledged) == len(expected_ids) and set(acknowledged) == set(expected_ids)

    def receipt_cause(result: dict[str, Any] | Exception, expected_ids: list[str]) -> str:
        if persist_receipt_ok(result, expected_ids):
            return failure_cause(result)
        if isinstance(result, dict) and result.get("ok"):
            data = envelope_data(result)
            acknowledged = acknowledged_ids(result, expected_ids)
            unconfirmed = [finding_id for finding_id in expected_ids if finding_id not in acknowledged]
            return (
                "claimed-ok persist receipt did not acknowledge "
                f"{len(expected_ids)} row(s): submitted={len(expected_ids)} "
                f"acknowledged={len(acknowledged)} unconfirmed={unconfirmed!r} "
                f"data.written={data.get('written')!r} "
                f"results={data.get('results')!r}"
            )
        return failure_cause(result)

    try:
        batch_result: dict[str, Any] | Exception = record(batch_items)
    except Exception as exc:
        batch_result = exc
    if persist_receipt_ok(batch_result, recorded_ids):
        return persist_result(recorded_ids)

    # A claimed-ok receipt that names a proper subset is already the
    # acknowledgement. Publish only those ids; do not re-interpret the same
    # envelope as per-row success and do not raise past the caller.
    if isinstance(batch_result, dict) and batch_result.get("ok"):
        acknowledged = acknowledged_ids(batch_result, recorded_ids)
        if acknowledged:
            unrecorded_ids = [finding_id for finding_id in recorded_ids if finding_id not in acknowledged]
            causes = {
                "batch": receipt_cause(batch_result, recorded_ids),
                **{finding_id: "not confirmed by persist receipt" for finding_id in unrecorded_ids},
            }
            unrecorded_findings = [
                dict(original_findings_by_id[finding_id])
                for finding_id in unrecorded_ids
                if finding_id in original_findings_by_id
            ]
            logger.warning(
                "review finding persist shortfall (task_ref=%s session=%s lane_id=%s recorded=%s unrecorded=%s): %s",
                task_ref,
                session,
                lane_id,
                acknowledged,
                unrecorded_ids,
                causes,
            )
            return persist_result(
                acknowledged,
                unrecorded_ids=unrecorded_ids,
                unrecorded_findings=unrecorded_findings,
                causes=causes,
            )

    # Commit-ok authority, not crash-durable storage: a per-row ok means the
    # writer committed that row, not that the bytes survived a host crash
    # (session synchronous=NORMAL under WAL). Salvage stable-ID rows
    # independently, then fail only when zero rows landed ([DATA-14],
    # [RLSE-05], [OBS-04], [OBS-08], [AGT-10], [REF-37]; CARD-07). A subset
    # write returns the recorded/unrecorded ids so harvest can name both sets.
    recorded_after_failure: list[str] = []
    fallback_failures: dict[str, str] = {}
    rekeyed_from: dict[str, str] = {}
    for item in batch_items:
        finding_id = item["finding_id"]
        try:
            item_result: dict[str, Any] | Exception = record([item])
        except Exception as exc:
            item_result = exc
        if persist_receipt_ok(item_result, [finding_id]):
            recorded_after_failure.append(finding_id)
            continue
        cause = receipt_cause(item_result, [finding_id])
        if _is_terminal_finding_id_collision(cause):
            accepted_id: str | None = None
            last_cause = cause
            for attempt in range(
                _TERMINAL_ID_REKEY_START,
                _TERMINAL_ID_REKEY_START + _TERMINAL_ID_REKEY_MAX_ATTEMPTS,
            ):
                candidate_id = _rekeyed_finding_id(finding_id, attempt)
                rekeyed_item = {
                    **item,
                    "finding_id": candidate_id,
                    "description": _rekeyed_description(finding_id, str(item["description"])),
                }
                try:
                    rekey_result: dict[str, Any] | Exception = record([rekeyed_item])
                except Exception as exc:
                    rekey_result = exc
                if persist_receipt_ok(rekey_result, [candidate_id]):
                    accepted_id = candidate_id
                    break
                last_cause = receipt_cause(rekey_result, [candidate_id])
                if not _is_terminal_finding_id_collision(last_cause):
                    break
            if accepted_id is not None:
                recorded_after_failure.append(accepted_id)
                rekeyed_from[finding_id] = accepted_id
                fallback_failures[finding_id] = f"{finding_id} -> {accepted_id}"
                continue
            fallback_failures[finding_id] = last_cause
        else:
            fallback_failures[finding_id] = cause

    unrecorded_ids = [
        finding_id
        for finding_id in recorded_ids
        if finding_id not in recorded_after_failure and finding_id not in rekeyed_from
    ]
    unrecorded_findings = [
        dict(original_findings_by_id[finding_id])
        for finding_id in unrecorded_ids
        if finding_id in original_findings_by_id
    ]
    if not unrecorded_ids:
        logger.warning(
            "review finding batch failed but row-by-row recovery recorded all %d findings "
            "(task_ref=%s session=%s lane_id=%s): %s",
            len(recorded_ids),
            task_ref,
            session,
            lane_id,
            failure_cause(batch_result),
        )
        return persist_result(
            recorded_after_failure,
            causes=fallback_failures or None,
        )

    causes = {"batch": failure_cause(batch_result), **fallback_failures}
    if recorded_after_failure:
        logger.warning(
            "review finding persist shortfall (task_ref=%s session=%s lane_id=%s recorded=%s unrecorded=%s): %s",
            task_ref,
            session,
            lane_id,
            recorded_after_failure,
            unrecorded_ids,
            causes,
        )
        return persist_result(
            recorded_after_failure,
            unrecorded_ids=unrecorded_ids,
            unrecorded_findings=unrecorded_findings,
            causes=causes,
        )

    raise FindingsPersistError(
        "batch_record_review_findings failed: "
        f"{failure_cause(batch_result)}; expected={len(recorded_ids)}, "
        f"recorded={len(recorded_after_failure)}, unrecorded={len(unrecorded_ids)}; "
        f"unrecorded_ids={unrecorded_ids}; fallback_failures={fallback_failures}",
        persist_result(
            [],
            unrecorded_ids=unrecorded_ids,
            unrecorded_findings=unrecorded_findings,
            causes=causes,
        ),
    )


# ---------------------------------------------------------------------------
# Public API for daemon callers
# ---------------------------------------------------------------------------


class DetachedExecutionSettingsResolutionError(ValueError):
    """Detached identity could not be bound to a fully resolved dispatch."""

    code = "detached_execution_settings_unresolved"

    def __init__(self, setting: str) -> None:
        self.setting = setting
        super().__init__(f"cannot resolve detached execution setting: {setting}")


def _detached_execution_mode_enabled(backend_id: str, *, repo_root: Path) -> bool:
    from workbay_orchestrator_mcp.orchestration.remote_exec_mode import (
        current_remote_exec_selection,
        resolve_remote_exec_mode,
    )

    selection = current_remote_exec_selection(backend_id, repo_root=repo_root)
    if selection is None:
        selection = resolve_remote_exec_mode(backend_id, repo_root=repo_root)
    return selection.mode == "detached"


def _digest_setting_value(value: Any) -> Any:
    """Convert dispatch options to stable JSON values without losing their meaning."""
    if isinstance(value, Path):
        return str(value)
    if isinstance(value, Mapping):
        if any(not isinstance(key, str) for key in value):
            raise TypeError("dispatch option keys must be strings")
        return {key: _digest_setting_value(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [_digest_setting_value(item) for item in value]
    if value is None or isinstance(value, (str, int, float, bool)):
        return value
    raise TypeError(f"unsupported dispatch option value: {type(value).__name__}")


def _detached_execution_settings_digest(
    *,
    backend: str,
    model: str | None,
    reasoning_effort: str | None,
    speed: str | None,
    dispatch_options: Mapping[str, Any] | None = None,
    require_resolved: bool = False,
) -> str:
    """Hash the effective settings that select a detached model execution.

    Both review and ACE curation use this single canonical recipe. Backend and
    model defaults are resolved from the backend registry, while explicit
    effort/speed choices are normalized using their dispatch contracts.
    """
    try:
        backend_name = validate_backend(str(backend).strip())
        spec = get_backend_spec(backend_name)
    except (TypeError, ValueError, RuntimeError) as exc:
        raise DetachedExecutionSettingsResolutionError("backend") from exc

    try:
        from workbay_orchestrator_mcp.orchestration.adapters.remote_exec import resolve_effective_model

        if spec.adapter_path != "workbay_orchestrator_mcp.orchestration.adapters.remote_exec.RemoteExecAdapter":
            raise RuntimeError("No detached model resolver for backend")
        effective_model = resolve_effective_model(spec, backend_name, model)
        if not effective_model:
            raise RuntimeError("Unresolved model")
    except (ImportError, TypeError, ValueError, RuntimeError) as exc:
        if require_resolved:
            raise DetachedExecutionSettingsResolutionError("model") from exc
        effective_model = model or ""

    try:
        from workbay_protocol.reasoning_effort import validate_reasoning_effort

        normalized_effort = validate_reasoning_effort(reasoning_effort)
        if normalized_effort in (None, "auto", "inherit") and effective_model:
            from workbay_orchestrator_mcp.orchestration.effort_policy import default_effort_for_model

            normalized_effort = default_effort_for_model(backend_name, effective_model)
    except (TypeError, ValueError, RuntimeError) as exc:
        if require_resolved:
            raise DetachedExecutionSettingsResolutionError("reasoning_effort") from exc
        normalized_effort = str(reasoning_effort) if reasoning_effort is not None else None

    try:
        from workbay_orchestrator_mcp.orchestration.lane_routing import normalize_speed

        normalized_speed = normalize_speed(backend_name, speed)
    except (TypeError, ValueError, RuntimeError) as exc:
        if require_resolved:
            raise DetachedExecutionSettingsResolutionError("speed") from exc
        normalized_speed = str(speed) if speed is not None else None

    try:
        canonical_settings = {
            "backend": backend_name,
            "model": effective_model or None,
            "reasoning_effort": normalized_effort,
            "speed": normalized_speed,
            "dispatch_options": _digest_setting_value(dispatch_options or {}),
        }
        payload = json.dumps(
            canonical_settings,
            sort_keys=True,
            separators=(",", ":"),
            ensure_ascii=False,
            allow_nan=False,
        )
    except (TypeError, ValueError) as exc:
        if require_resolved:
            raise DetachedExecutionSettingsResolutionError("dispatch_options") from exc
        payload = json.dumps(
            {
                "backend": backend_name,
                "model": effective_model or None,
                "reasoning_effort": str(reasoning_effort) if reasoning_effort is not None else None,
                "speed": str(speed) if speed is not None else None,
                "dispatch_options": repr(dispatch_options or {}),
            },
            sort_keys=True,
            separators=(",", ":"),
            ensure_ascii=False,
        )
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()[:16]


def _detached_review_pass_id(
    *,
    task_ref: str,
    lane_id: str,
    reviewed_head_sha: str,
    prompt: str,
    review_round: str | int | None,
    final_result_path: Path | None,
    execution_settings_digest: str,
) -> str:
    """Build a retry-stable job ID bound to the actual rendered review input.

    The prompt digest includes the reviewed diff and scope, so edits to uncommitted
    input change the ID even when HEAD is unchanged. An explicit round or result
    carrier supplies the retry key; standalone calls use the prompt digest instead
    of a shared ``default`` key, keeping identical retries stable without merging
    different review inputs into one detached job.
    """
    input_digest = hashlib.sha256(prompt.encode("utf-8")).hexdigest()
    if review_round is not None:
        round_key: str | int = review_round
    elif final_result_path is not None:
        round_key = str(final_result_path)
    else:
        round_key = f"standalone:{input_digest}"

    pass_digest = hashlib.sha256(
        json.dumps(
            [task_ref, lane_id, reviewed_head_sha, round_key, input_digest, execution_settings_digest],
            separators=(",", ":"),
        ).encode("utf-8")
    ).hexdigest()[:16]
    return f"review-{pass_digest}"



class _ReviewTurnProgress:
    """Forward adapter progress to the caller, naming turn telemetry as the review phase.

    Adapters emit ``SUBAGENT_TURN_COMPLETE`` with a hard-coded
    ``phase='execution'``, so the worker daemon's consumer booked review spend as
    execution spend. Every turn this runner drives is a review turn, so the event
    is re-stamped ``phase='review'``; ``usage_seen`` tells ``run_review`` the
    caller already received (and records) this turn's usage, so it is never
    recorded twice.
    """

    def __init__(self, callback: Callable[..., None] | None) -> None:
        self._callback = callback
        self.usage_seen = False

    def __call__(self, event: Any, **kwargs: Any) -> None:
        from workbay_handoff_mcp.enums import WorkerEventName  # noqa: PLC0415

        if event == WorkerEventName.SUBAGENT_TURN_COMPLETE:
            kwargs["phase"] = "review"
            if isinstance(kwargs.get("token_usage"), dict):
                self.usage_seen = True
        if self._callback is not None:
            self._callback(event, **kwargs)


def _worker_daemon_module() -> Any:
    """Bare-name-first resolution, mirroring ``offload_pass._worker_daemon_module``."""
    module = sys.modules.get("worker_daemon")
    if module is not None:
        return module
    from workbay_orchestrator_mcp.orchestration import worker_daemon  # noqa: PLC0415

    return worker_daemon


def _record_injected_canon_rules(
    prompt: str,
    *,
    surface: str,
    task_ref: str | None,
    lane_id: str | None,
    orchestrator_root: Path | None,
    exclude_text: str = "",
) -> str:
    """Best-effort Stage-2 Canon telemetry via the one lane_prompt producer ([ARCH-13]).

    The import sits inside the guard so even a producer import failure can
    never fail or alter the review dispatch ([OBS-24][SECD-05]).
    """
    try:
        from workbay_orchestrator_mcp.orchestration.lane_prompt import (
            record_injected_canon_rules,
        )

        return record_injected_canon_rules(
            prompt,
            surface=surface,
            task_ref=task_ref,
            lane_id=lane_id,
            orchestrator_root=Path(orchestrator_root) if orchestrator_root is not None else None,
            exclude_text=exclude_text,
        )
    except Exception as exc:  # noqa: BLE001 - telemetry must never fail the review dispatch
        logger.warning("canon injected telemetry skipped (%s): %s", surface, exc)
        return "degraded"


def _record_review_token_telemetry(
    *,
    orchestrator_root: Path,
    task_ref: str,
    lane_id: str,
    session: str,
    backend: str,
    model: str | None,
    reasoning_effort: str | None,
    token_usage: dict[str, Any],
    duration_seconds: float | None,
) -> bool:
    """One ``turn_metrics(phase='review')`` row for a review turn's observed usage (T2).

    Best effort: telemetry never costs the review [AGT-10]; a skipped write is
    logged, never silent [OBS-08].
    """
    try:
        return bool(
            _worker_daemon_module().record_phase_token_usage(
                orchestrator_root=orchestrator_root,
                task_ref=task_ref,
                lane_id=lane_id,
                session=session,
                cycle=0,
                phase="review",
                backend=backend,
                model=model,
                token_usage=token_usage,
                duration_seconds=duration_seconds,
                requested_reasoning_effort=reasoning_effort,
                effective_reasoning_effort=reasoning_effort,
            )
        )
    except Exception as exc:  # noqa: BLE001 - telemetry never costs the review
        logger.warning("review token telemetry skipped for %s/%s: %s", task_ref, lane_id, type(exc).__name__)
        return False


def _usage_count(token_usage: Mapping[str, Any] | None, key: str) -> int | None:
    if not isinstance(token_usage, Mapping):
        return None
    for part in ("total", "last"):
        breakdown = token_usage.get(part)
        value = breakdown.get(key) if isinstance(breakdown, Mapping) else None
        if isinstance(value, int) and not isinstance(value, bool) and value >= 0:
            return value
    return None


def _stamp_review_run_usage(
    review_run_id: str, *, token_usage: Mapping[str, Any] | None, duration_seconds: float | None
) -> str:
    """Fill the recorded ``review_runs`` row's ``input_tokens``/``output_tokens``/``wall_ms`` (T2).

    The run row is written by the branch-judgment projection, which does not
    carry the turn's measurements. This fill is COALESCE-only: it completes the
    NULL columns of that one row and can never overwrite a value its writer
    stored. Returns ``recorded`` / ``no_measurement`` / ``unavailable``.
    """
    input_tokens = _usage_count(token_usage, "input_tokens")
    output_tokens = _usage_count(token_usage, "output_tokens")
    wall_ms = int(round(duration_seconds * 1000)) if duration_seconds is not None and duration_seconds >= 0 else None
    if input_tokens is None and output_tokens is None and wall_ms is None:
        return "no_measurement"
    try:
        from workbay_handoff_mcp.shared_schema import _get_db_connection  # noqa: PLC0415

        with _get_db_connection(begin_immediate=True) as conn:
            conn.execute(
                "UPDATE review_runs SET input_tokens = COALESCE(input_tokens, ?),"
                " output_tokens = COALESCE(output_tokens, ?), wall_ms = COALESCE(wall_ms, ?)"
                " WHERE review_run_id = ?",
                (input_tokens, output_tokens, wall_ms, review_run_id),
            )
    except (sqlite3.Error, OSError, RuntimeError, ValueError) as exc:
        logger.warning("review_runs usage stamp skipped for %s: %s", review_run_id, exc)
        return "unavailable"
    return "recorded"


def run_review(
    *,
    worktree_path: Path,
    lane_id: str | None = None,
    task_ref: str | None = None,
    session: str | None = None,
    orchestrator_root: Path | None = None,
    backend: str = "codex-cli",
    reasoning_effort: str | None = None,
    speed: str | None = None,
    model: str | None = None,
    codex_bin: str | None = None,
    codex_args: list[str] | None = None,
    grok_bin: str | None = None,
    grok_args: list[str] | None = None,
    adapter_max_turns: int | None = None,
    adapter_timeout: int | None = None,
    # Grok-family adapter constructor fields retained for programmatic callers.
    grok_max_turns: int | None = None,
    grok_timeout: int | None = None,
    review_kind: ReviewKind | str | None = None,
    review_round: str | int | None = None,
    use_latest_slice: bool = False,
    record_findings: bool = False,
    final_result_path: Path | None = None,
    dry_run: bool = False,
    progress_callback: Callable[..., None] | None = None,
    rules_dir: str | Path | None = None,
    expected_preceding_pass_id: str | None = None,
    nonblocking: bool = False,
    threat_model_pin: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """Run a full review cycle: discover changes, build prompt, execute backend, validate, optionally record.

    internal: ``threat_model_pin`` is the dispatch's integration-tip
    pin. When omitted it is resolved by ``resolve_review_threat_model_pin`` (the
    active dispatch receipt, else the hoisted integration-tip resolver).

    implementation note S3 (GK-0145-02): when the lane manifest pins ``preferred_backend``, that
    pin is authoritative from *any* starting backend (defense-in-depth; the pin is
    materialized by ``materialize_offload_lane_manifest``). With no pin, the starting
    backend is used unchanged.
    """
    from workbay_handoff_mcp.enums import ReviewKind  # noqa: PLC0415

    started_at = datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")
    # 1. Load manifest for overrides
    lane_cfg: dict[str, Any] = {}
    if task_ref and lane_id:
        try:
            lane_cfg = (
                get_lane_config(
                    task_ref, lane_id, orchestrator_root=str(orchestrator_root) if orchestrator_root else None
                )
                or {}
            )
        except Exception:
            logger.warning("Lane manifest lookup failed; using fallback review base", exc_info=True)
    from workbay_orchestrator_mcp.orchestration.remote_exec_mode import (
        RemoteExecModeError,
        current_remote_exec_selection,
        resolve_remote_exec_mode,
    )

    mode_repo_root = Path(orchestrator_root) if orchestrator_root is not None else Path(worktree_path)
    mode_backend = str(lane_cfg.get("preferred_backend") or backend)
    try:
        mode_selection = current_remote_exec_selection(mode_backend, repo_root=mode_repo_root)
        if mode_selection is None:
            mode_selection = resolve_remote_exec_mode(mode_backend, repo_root=mode_repo_root)
    except RemoteExecModeError as exc:
        return {
            "kind": "refused",
            "review": "refused",
            "refusal_cause": "policy_or_classifier_refusal",
            "failure_reason": exc.code,
            "retryable": False,
            "findings": [],
            "converged": False,
            "summary": str(exc),
            "excluded_findings_count": 0,
        }
    committed_base = _resolve_committed_base(worktree_path, lane_cfg.get("base_sha"))

    # Priority: Manifest pin > starting backend (CLI/default). Pin-honor is Plan
    # 0145 S3 (GK-0145-02) — defense-in-depth for materialize_offload_lane_manifest.
    backend_name = backend
    if lane_cfg.get("preferred_backend"):
        backend_name = str(lane_cfg["preferred_backend"])
    backend_name = validate_backend(backend_name)
    # S3R gate fix: reviews obey the install's execution_mode too — a stale
    # local pin (or explicit local backend) must not route a review locally
    # under remote_only. Same failure semantics as a bad pin: raise, and let
    # the caller's existing review-failure mapping surface it.
    from workbay_orchestrator_mcp.orchestration.offload_profiles import (  # noqa: PLC0415
        resolve_offload_backend_for_execution_mode,
    )

    _, _remote_err = resolve_offload_backend_for_execution_mode(backend_name, repo_root=worktree_path)
    if _remote_err is not None:
        raise RuntimeError(_remote_err)

    model_name = model or lane_cfg.get("preferred_model")
    speed = speed if speed is not None else lane_cfg.get("preferred_speed")

    env = None
    if orchestrator_root is not None:
        from workbay_orchestrator_mcp.orchestration._env import pythonpath_env

        env = pythonpath_env(orchestrator_root, task_ref=task_ref, lane_id=lane_id)
    elif reasoning_effort:
        env = {}
    if env is not None:
        apply_backend_runtime_hints(env, reasoning_effort=reasoning_effort)
    scope = _resolve_review_scope(
        worktree_path=worktree_path,
        task_ref=task_ref,
        orchestrator_root=orchestrator_root,
        review_kind=review_kind,
        use_latest_slice=use_latest_slice,
        committed_base=committed_base,
    )
    changed = scope["changed_files"]
    _assert_recordable_review_scope(
        record_findings=record_findings,
        dirty_files=_changed_files(worktree_path),
        scope_source=scope["scope_source"],
    )
    diff_label = None
    if scope["scope_source"] == "slice_packet":
        slice_diff = _slice_diff(worktree_path, scope, committed_base)
        if slice_diff is None:
            unavailable = "Selected slice diff is unavailable: commit_sha or committed base cannot be resolved."
            if record_findings:
                raise RuntimeError(f"review_runner.py refuses to record findings. {unavailable}")
            unified_diff, stat, diff_label = unavailable, "", "slice diff unavailable"
        else:
            unified_diff, stat, diff_label = slice_diff
    else:
        stat = _diff_stat(worktree_path, committed_base) if committed_base is not None else _diff_stat(worktree_path)
        unified_diff = _review_diff(worktree_path, committed_base)
    review_subject = _review_subject(worktree_path, committed_base, scope)
    from workbay_orchestrator_mcp.orchestration.review_ratchet import (
        RatchetRefused,
        apply,
        load_context,
        render_brief,
        reopen_new_damage,
    )

    ratchet_context = None
    branch = None
    if task_ref and orchestrator_root:
        branch = _git_stdout(worktree_path, "rev-parse", "--abbrev-ref", "HEAD")
        ratchet_context = load_context(worktree_path, Path(orchestrator_root) / ".task-state",
                                       task_ref=task_ref, branch=branch, orchestrator_root=Path(orchestrator_root))
    if orchestrator_root is not None and str(review_round).isdigit() and int(review_round) >= 2 and ratchet_context is None:
        raise RatchetRefused("review_ratchet_previous_receipt_missing")
    # A caller that produced the preceding receipt names it: retained history that
    # is now missing or superseded is refused, never treated as a first review.
    if expected_preceding_pass_id is not None and (
        ratchet_context is None or ratchet_context.preceding_pass_id != expected_preceding_pass_id
    ):
        raise RatchetRefused("review_ratchet_previous_receipt_missing")
    guides = _detect_stack_guides(changed)
    resolved_diff_base = committed_base[0] if committed_base else (_synthetic_root_base(worktree_path) or "HEAD")
    prior_work = _lookup_related_prior_work(
        lane_objective=str(lane_cfg.get("objective") or ""),
        changed_files=changed,
        task_ref=task_ref,
    )
    if threat_model_pin is None:
        threat_model_pin = resolve_review_threat_model_pin(
            worktree_path,
            task_ref=task_ref,
            lane_id=lane_id,
            orchestrator_root=orchestrator_root,
            changed_files=list(changed),
        )
    threat_model_pin = dict(threat_model_pin) if isinstance(threat_model_pin, Mapping) else None
    prompt = _build_review_prompt(
        changed_files=changed,
        diff_stat=stat,
        unified_diff=unified_diff,
        diff_label=diff_label,
        diff_base="uncommitted" if _changed_files(worktree_path) else resolved_diff_base,
        stack_guides=guides,
        review_subject=review_subject,
        main_guide_filename=(
            "planning-review-guide.md" if scope["review_kind"] == ReviewKind.PLANNING else "branch-review-guide.md"
        ),
        lane_id=lane_id,
        prior_work=prior_work,
        orchestrator_root=orchestrator_root,
        rules_dir=rules_dir,
        threat_model_pin=threat_model_pin,
        threat_model_repo=worktree_path,
    )

    if ratchet_context is not None:
        prompt += render_brief(ratchet_context, questions=False)
        review_subject = {**review_subject, "listed_finding_ids": ratchet_context.listed_finding_ids,
                          "prior_reviewed_tip": ratchet_context.prior_reviewed_tip}
    # Bounded convergence (Decision #54217): engine-named blockers freeze the
    # round into verify_closure; every other review is a full_audit whose
    # prompt stays byte-identical.
    review_protocol = resolve_review_protocol(worktree_path, ratchet_context)
    protocol_lines = _review_protocol_lines(review_protocol)
    if protocol_lines:
        prompt += "\n".join(protocol_lines) + "\n"
    if dry_run:
        return {
            "dry_run": True,
            "backend": backend_name,
            "prompt": prompt,
            "findings": [],
            "summary": "Dry-run mode: no review executed.",
            "converged": True,
            "excluded_findings_count": 0,
            "changed_files": changed,
            "review_subject": review_subject,
            "out_of_diff_findings": [],
            "stack_guides": guides,
            "review_kind": scope["review_kind"],
            "scope_source": scope["scope_source"],
            "scope_reason": scope["scope_reason"],
            "review_protocol": {"mode": review_protocol.mode},
        }

    # Get adapter and execute. Per-backend ctor kwargs (a non-codex CLI adapter
    # rejects codex_bin/codex_args at construction), mirroring lane_exec.
    # Grok-family cycle-bounds capability covers grok-cli and grok-remote so
    # derived max_turns/timeout reach RemoteExecAdapter (0144 S5a / [RES-02]).
    # Routing note: supports_token_budget_cycle_bounds implies the grok CTOR
    # kwargs (grok_bin/grok_args/max_turns/timeout). A backend bounded by wall
    # clock alone declares supports_adapter_timeout_bounds instead and takes the
    # branch below, which passes `timeout` and nothing else — so it is never
    # handed grok kwargs it cannot accept.
    adapter_kwargs: dict[str, Any] = {}
    if backend_name == "codex-cli":
        adapter_kwargs = {"codex_bin": codex_bin, "codex_args": codex_args}
    elif backend_supports_token_budget_cycle_bounds(backend_name):
        adapter_kwargs = {"grok_bin": grok_bin, "grok_args": grok_args}
        cycle_max_turns = grok_max_turns if grok_max_turns is not None else adapter_max_turns
        cycle_timeout = grok_timeout if grok_timeout is not None else adapter_timeout
        if cycle_max_turns is not None:
            adapter_kwargs["max_turns"] = cycle_max_turns
        if cycle_timeout is not None:
            adapter_kwargs["timeout"] = cycle_timeout
        # Materialize the worktree-scoped Composer-only config for standalone
        # review turns that never ran the execute-phase bootstrap, so the
        # attribution config-env is present, not just the prompt-suffix belt
        # (s5-a-008). Idempotent (merge-don't-clobber). Best-effort: a review of a
        # worktree without lane context still runs on the prompt-suffix guarantee.
        # Local grok-cli only — remote turns do not consume a local Composer config.
        if backend_name == "grok-cli" and orchestrator_root is not None and task_ref and lane_id:
            try:
                from workbay_orchestrator_mcp.orchestration.bootstrap_lane import (
                    ensure_grok_lane_config,  # noqa: PLC0415
                )

                ensure_grok_lane_config(worktree_path, model_name)
            except Exception as exc:
                # Never fail a review on config — that contract stays — but do
                # not swallow identity/materialize faults into silent degrade
                # with no .grok/config.toml [OBS-08] (RELAND-A-001).
                print(
                    f"WARNING: grok lane config materialization failed during "
                    f"review (continuing without .grok/config.toml): "
                    f"{type(exc).__name__}: {exc}",
                    file=sys.stderr,
                )
    elif backend_supports_adapter_timeout_bounds(backend_name):
        # Wall-clock-only family: pass the derived bound and NOTHING else.
        # Without this branch the timeout was derived and advertised but never
        # applied, so the adapter silently fell back to its ctor default.
        if adapter_timeout is not None:
            adapter_kwargs = {"timeout": adapter_timeout}
    schema_violations = strict_output_schema_violations(REVIEW_OUTPUT_SCHEMA)
    if schema_violations:
        raise RuntimeError(
            "Review output schema violates strict structured-output mode: " + "; ".join(schema_violations)
        )
    review_job_id: str | None = None
    review_state_dir: Path | None = None
    existing_review_job: dict[str, Any] | None = None
    detached_identity: dict[str, str] = {}
    if task_ref and task_ref.strip() and lane_id and lane_id.strip():
        reviewed_head_sha = _git_stdout(worktree_path, "rev-parse", "--verify", "--end-of-options", "HEAD^{commit}")
        if reviewed_head_sha:
            try:
                execution_settings_digest = _detached_execution_settings_digest(
                    backend=backend_name,
                    model=model_name,
                    reasoning_effort=reasoning_effort,
                    speed=speed,
                    dispatch_options=adapter_kwargs,
                    require_resolved=mode_selection.mode == "detached",
                )
            except DetachedExecutionSettingsResolutionError as exc:
                return {
                    "kind": "refused",
                    "refusal_cause": "policy_or_classifier_refusal",
                    "retryable": False,
                    "failure_reason": exc.code,
                    "unresolved_setting": exc.setting,
                    "review": "refused",
                    "findings": [],
                    "converged": False,
                    "excluded_findings_count": 0,
                    "summary": f"detached review refused: unresolved execution setting {exc.setting}",
                    "changed_files": changed,
                    "review_subject": review_subject,
                    "out_of_diff_findings": [],
                    "stack_guides": guides,
                    "review_kind": scope["review_kind"],
                    "scope_source": scope["scope_source"],
                    "scope_reason": scope["scope_reason"],
                }
            detached_identity = {
                "task_ref": task_ref.strip(),
                "lane_id": lane_id.strip(),
                "pass_id": _detached_review_pass_id(
                    task_ref=task_ref.strip(),
                    lane_id=lane_id.strip(),
                    reviewed_head_sha=reviewed_head_sha,
                    prompt=prompt,
                    review_round=review_round,
                    final_result_path=final_result_path,
                    execution_settings_digest=execution_settings_digest,
                ),
            }
            from workbay_orchestrator_mcp.orchestration.adapters import remote_exec as _remote_exec_mod  # noqa: PLC0415
            from workbay_orchestrator_mcp.orchestration.lane_lifecycle_contracts import (  # noqa: PLC0415
                RemoteJobIdentity,
            )

            review_job_id = RemoteJobIdentity(
                detached_identity["task_ref"],
                detached_identity["lane_id"],
                detached_identity["pass_id"],
                0,
            ).job_id
            review_state_dir = _remote_exec_mod._state_dir_for_remote_exec(mode_repo_root, env)
            try:
                existing_review_job = _remote_exec_mod._lookup_persisted_job_record(review_state_dir, review_job_id)
            except Exception:  # noqa: BLE001 — preserve existing review flow on unreadable optional ledger
                existing_review_job = None
            if existing_review_job is not None:
                persisted_selection, persisted_err = _remote_exec_mod.resolve_persisted_remote_exec_selection(
                    existing_review_job,
                    None,
                    expected_job_id=review_job_id,
                    backend_id=backend_name,
                    repo_root=mode_repo_root,
                )
                if persisted_err is not None:
                    return {
                        "kind": "refused",
                        "review": "refused",
                        "refusal_cause": "policy_or_classifier_refusal",
                        "failure_reason": persisted_err,
                        "retryable": True,
                        "findings": [],
                        "converged": False,
                        "summary": "Review job submit-time execution mode is unknown; retaining custody.",
                        "excluded_findings_count": 0,
                        "job_id": review_job_id,
                        "changed_files": changed,
                        "review_subject": review_subject,
                        "out_of_diff_findings": [],
                        "stack_guides": guides,
                        "review_kind": scope["review_kind"],
                        "scope_source": scope["scope_source"],
                        "scope_reason": scope["scope_reason"],
                    }
                mode_selection = persisted_selection

    review_kind_value = (
        scope["review_kind"].value if hasattr(scope["review_kind"], "value") else str(scope["review_kind"])
    )
    nonblocking_detached = bool(nonblocking and mode_selection.mode == "detached")
    if nonblocking_detached and (not detached_identity or review_job_id is None or review_state_dir is None):
        return {
            "kind": "refused",
            "review": "refused",
            "refusal_cause": "policy_or_classifier_refusal",
            "failure_reason": "remote_job_identity_missing",
            "retryable": False,
            "findings": [],
            "converged": False,
            "summary": "Nonblocking detached review requires task_ref, lane_id, and a committed HEAD.",
            "excluded_findings_count": 0,
            "changed_files": changed,
            "review_subject": review_subject,
            "out_of_diff_findings": [],
            "stack_guides": guides,
            "review_kind": scope["review_kind"],
            "scope_source": scope["scope_source"],
            "scope_reason": scope["scope_reason"],
        }

    review_gate_pass_state: dict[str, Any] | None = None
    if nonblocking_detached and review_job_id is not None and review_state_dir is not None:
        from workbay_orchestrator_mcp.orchestration import offload_pass as _offload_pass_mod  # noqa: PLC0415

        if existing_review_job is not None:
            resumed = _offload_pass_mod.complete_remote_pass(
                review_job_id,
                state_dir=review_state_dir,
                orchestrator_root=mode_repo_root,
            )
            if resumed.get("terminal") is False and resumed.get("outcome") == "remote_job_pending":
                return {
                    **resumed,
                    "kind": "pending",
                    "review": "pending",
                    "pending": True,
                    "resumable_work": True,
                    "job_id": review_job_id,
                    "pass_id": detached_identity["pass_id"],
                    "task_ref": detached_identity["task_ref"],
                    "lane_id": detached_identity["lane_id"],
                    "attempt": int(resumed.get("attempt", 0)),
                    "remote_exec_mode": mode_selection.mode,
                    "remote_exec_selection": mode_selection.to_mapping(),
                    "findings": [],
                    "converged": False,
                    "excluded_findings_count": 0,
                    "changed_files": changed,
                    "review_subject": review_subject,
                    "out_of_diff_findings": [],
                    "stack_guides": guides,
                    "review_kind": scope["review_kind"],
                    "scope_source": scope["scope_source"],
                    "scope_reason": scope["scope_reason"],
                    "final_result_path": str(final_result_path) if final_result_path is not None else None,
                }
            return resumed

        review_gate_context = {
            "review_subject": review_subject,
            "changed_files": list(changed),
            "stack_guides": list(guides),
            "review_kind": review_kind_value,
            "scope_source": scope["scope_source"],
            "scope_reason": scope["scope_reason"],
            "owned_paths": list(lane_cfg["owned_paths"]) if isinstance(lane_cfg.get("owned_paths"), list) else None,
            "final_result_path": str(final_result_path) if final_result_path is not None else None,
            "record_findings": bool(record_findings),
            "review_round": review_round,
            "branch": branch,
            "started_at": started_at,
            "prompt_digest": hashlib.sha256(prompt.encode("utf-8")).hexdigest(),
            # The exact dispatch pin, so finalize scopes against what the prompt carried.
            "threat_model_pin": threat_model_pin,
        }
        review_gate_pass_state = {
            "status": "running",
            "kind": "review_gate",
            "task_ref": detached_identity["task_ref"],
            "lane_id": detached_identity["lane_id"],
            "pass_id": detached_identity["pass_id"],
            "job_id": review_job_id,
            "attempt": 0,
            "session": session or f"{detached_identity['task_ref']}-{detached_identity['lane_id']}",
            "worktree_path": str(Path(worktree_path).resolve()),
            "orchestrator_root": str(mode_repo_root.resolve()),
            "backend": backend_name,
            "model": model_name,
            "reasoning_effort": reasoning_effort,
            "speed": speed,
            "remote_exec_mode": mode_selection.mode,
            "remote_exec_selection": mode_selection.to_mapping(),
            "review_gate_context": review_gate_context,
        }
        _offload_pass_mod.write_pass_state(review_state_dir, detached_identity["pass_id"], review_gate_pass_state)

    if existing_review_job is None:
        # Stage-2 Canon usage telemetry, once per fresh dispatch (a resumed job
        # already recorded its prompt). Citations only in the reviewed diff are
        # the subject, not injected guidance. Best effort ([OBS-24][SECD-05]).
        _record_injected_canon_rules(
            prompt,
            surface="review_prompt",
            task_ref=task_ref,
            lane_id=lane_id,
            orchestrator_root=orchestrator_root,
            exclude_text=unified_diff,
        )
    adapter = get_adapter(backend_name, **adapter_kwargs)
    review_progress = _ReviewTurnProgress(progress_callback)
    review_exec_start = time.monotonic()
    result = adapter.execute(
        prompt=prompt,
        schema=REVIEW_OUTPUT_SCHEMA,
        worktree_path=worktree_path,
        model=model_name,
        reasoning_effort=reasoning_effort,
        speed=speed,
        env=env,
        progress_callback=review_progress if progress_callback is not None else None,
        orchestrator_root=mode_repo_root,
        remote_exec_selection=mode_selection,
        **({"detached_pass_begin": True} if nonblocking_detached else {}),
        **detached_identity,
    )
    review_wall_seconds = round(time.monotonic() - review_exec_start, 3)
    review_token_usage = getattr(result, "token_usage", None)
    review_token_usage = review_token_usage if isinstance(review_token_usage, dict) else None
    # T2 [OBS-24]: record the review turn's spend as soon as the adapter returns,
    # before any refusal/transport early exit -- a refused review still spent it.
    # A caller whose event consumer already recorded it owns that observation.
    if review_token_usage is not None and not review_progress.usage_seen and orchestrator_root and task_ref:
        _record_review_token_telemetry(
            orchestrator_root=Path(orchestrator_root),
            task_ref=task_ref,
            lane_id=lane_id or "review",
            session=session or f"{task_ref}-{lane_id or 'review'}",
            backend=backend_name,
            model=model_name,
            reasoning_effort=reasoning_effort,
            token_usage=review_token_usage,
            duration_seconds=review_wall_seconds,
        )
    raw_result = result.raw_payload
    if isinstance(raw_result, dict) and raw_result.get("outcome") == "remote_job_pending":
        pending_job_id = str(raw_result.get("job_id") or review_job_id or "")
        pending_attempt = int(raw_result.get("attempt", 0))
        pending_selection = (
            dict(raw_result["remote_exec_selection"])
            if isinstance(raw_result.get("remote_exec_selection"), dict)
            else mode_selection.to_mapping()
        )
        pending_output: dict[str, Any] = {
            "kind": "pending",
            "review": "pending",
            "outcome": "remote_job_pending",
            "terminal": False,
            "pending": True,
            "resumable_work": True,
            "job_id": pending_job_id,
            "pass_id": detached_identity.get("pass_id"),
            "task_ref": detached_identity.get("task_ref"),
            "lane_id": detached_identity.get("lane_id"),
            "attempt": pending_attempt,
            "unit": raw_result.get("unit"),
            "remote_state": raw_result.get("remote_state") or "submitted",
            "remote_exec_mode": pending_selection.get("mode", mode_selection.mode),
            "remote_exec_selection": pending_selection,
            "findings": [],
            "converged": False,
            "summary": result.summary or "Detached review job submitted; pending collection.",
            "excluded_findings_count": 0,
            "changed_files": changed,
            "review_subject": review_subject,
            "out_of_diff_findings": [],
            "stack_guides": guides,
            "review_kind": scope["review_kind"],
            "scope_source": scope["scope_source"],
            "scope_reason": scope["scope_reason"],
            "final_result_path": str(final_result_path) if final_result_path is not None else None,
        }
        if (
            review_state_dir is not None
            and detached_identity.get("pass_id")
            and review_gate_pass_state is not None
        ):
            from workbay_orchestrator_mcp.orchestration import offload_pass as _offload_pass_mod  # noqa: PLC0415

            persisted_pending = {**pending_output, "review_kind": review_kind_value}
            _offload_pass_mod.write_pass_state(
                review_state_dir,
                detached_identity["pass_id"],
                {
                    **review_gate_pass_state,
                    "status": "done",
                    "job_id": pending_job_id,
                    "attempt": pending_attempt,
                    "remote_exec_selection": pending_selection,
                    "result": persisted_pending,
                },
            )
        return pending_output
    # Retryable VM admission defer (remote_agent.sh exit 75): the marker dict is
    # non-empty, so it would otherwise tolerant-degrade to skipped_unparseable →
    # converged, masking the defer. No review ran — surface the typed defer so
    # the caller re-dispatches instead of converging (r07163433 HIGH-2).
    if isinstance(raw_result, dict) and raw_result.get("admission_deferred"):
        defer_reason = str(raw_result.get("defer_reason") or "vm_admission")
        raise ReviewAdmissionDeferred(
            f"review turn deferred by VM admission ({defer_reason}); retryable, no review output",
            defer_reason=defer_reason,
        )
    # A typed transport result is not review content.  Reject it before the
    # tolerant parser can turn its non-empty marker payload into an empty,
    # converged skipped_unparseable review.
    if result.handoff_action == "transport_failure" or (
        isinstance(raw_result, dict) and raw_result.get("transport_failure")
    ):
        raw_transport = raw_result if isinstance(raw_result, dict) else {}
        raise ReviewTransportFailure(
            provider_error_code=str(raw_transport.get("provider_error_code") or "turn_failed"),
            retryable=bool(raw_transport.get("retryable", False)),
        )
    # Exhausted empty salvage is also not review content. The envelope is a
    # non-empty needs_guidance marker (salvage_patch_cause=patch_empty AND
    # redispatch_exhausted), so the empty-payload hard fail does not fire and
    # the tolerant parser would otherwise return skipped_unparseable /
    # findings=[] / converged. Reject it the same way admission-defer and
    # provider refusal are rejected: no review product, do not converge.
    # Branch on the stamped cause fields, never on the provider-refusal action.
    if _is_exhausted_empty_salvage(raw_result):
        raise ReviewNoProduct(
            "review turn produced exhausted empty salvage "
            "(salvage_patch_cause=patch_empty, redispatch_exhausted); no review output"
        )
    from workbay_orchestrator_mcp.orchestration.lane_result import adapter_refusal_metadata

    refusal = adapter_refusal_metadata(raw_result)
    if refusal is not None:
        # Fail closed: an adapter refusal contains no review product.
        return {
            **refusal,
            "review": "refused",
            "findings": [],
            "converged": False,
            "excluded_findings_count": 0,
            "summary": result.summary,
            "changed_files": changed,
            "review_subject": review_subject,
            "out_of_diff_findings": [],
            "stack_guides": guides,
            "review_kind": scope["review_kind"],
            "scope_source": scope["scope_source"],
            "scope_reason": scope["scope_reason"],
        }

    # Grok --no-subagents smoke review often emits handoff-shaped JSON (or prose
    # fragments) without findings/summary — tolerate that as a typed degrade so a
    # green self-verify is never hard-failed ([OBS-08]). Codex stays strict.
    # Capability-gated (not a grok-cli name literal) so grok-remote gets the same
    # tolerant degrade the grok family needs (0144 R2). Empty raw_payload still
    # fails loud (0144 R3 / HIGH-2): transport failures must not become
    # skipped_unparseable → converged.
    # Two ways a result arrives as prose: the grok family narrates despite
    # carrying --json-schema, and a backend with NO schema flag at all can only
    # narrate. Gating on the grok-family predicate alone inverted the intent —
    # it routed cursor, the one lane CLI that cannot produce structured output,
    # to STRICT validation while schema-capable grok got the tolerant path.
    _spec = get_backend_spec(backend_name)
    tolerant = backend_supports_token_budget_cycle_bounds(backend_name) or not (
        _spec and _spec.capabilities.supports_structured_output
    )
    validated = _validate_review_result(raw_result, tolerant=tolerant)
    review_status = validated.get("review")
    findings = [_mark_format_stage(item) for item in validated.get("findings") or []]
    scope_files = None if review_subject.get("scope_kind") == "unresolved_base" else changed
    # v2 carrier snapshot (internal): pre-ratchet findings, tagged exactly as the
    # unresolved-scope set below, plus raw escalations converted once by every harvest.
    carrier_findings = (
        findings
        if scope_files is not None
        else _findings_within_lane_scope(findings, owned_paths=lane_cfg.get("owned_paths"), changed_files=None)[0]
    )
    raw_escalations = validated.get("threat_model_escalations")
    carrier_escalations = [
        dict(item) for item in (raw_escalations if isinstance(raw_escalations, list) else []) if isinstance(item, dict)
    ]
    findings, _invalid_escalations = threat_model_review_findings(
        findings, carrier_escalations, threat_model_review_context(worktree_path, threat_model_pin)
    )
    attribution_evidence = []
    findings = apply(worktree_path, findings, ratchet_context, evidence_log=attribution_evidence)
    if ratchet_context is not None and record_findings:
        reopen_new_damage(Path(orchestrator_root), findings, ratchet_context, task_ref=task_ref)
    # After engine attribution, so executed facts and listed_open blockers are
    # final and exempt; convergence below is computed on these processed rows.
    findings, protocol_report = apply_review_protocol(findings, review_protocol)
    summary = str(validated.get("summary") or "")

    # implementation note D9: absent result_parse means ok (backward-compatible clean reviews).
    result_parse = str(validated.get("result_parse") or "ok")
    if review_status == REVIEW_SKIPPED_UNPARSEABLE:
        result_parse = "degraded"
    in_scope_findings, excluded_findings_count = _findings_within_lane_scope(
        findings,
        # Preserve manifest-owned findings for convergence; routing and receipt
        # HIGH counts are narrowed separately to the actual lane diff below.
        owned_paths=lane_cfg.get("owned_paths"),
        changed_files=scope_files,
    )
    if scope_files is None:
        findings = in_scope_findings
    # Convergence = "the fix loop may stop"; harvestability = "these findings may
    # be recorded". A non-authoritative degrade is both converged (nothing to fix)
    # and unharvestable (empty findings are not a clean review). Keep them separate.
    output: dict[str, Any] = {
        "findings": findings,
        **({"attribution_evidence": attribution_evidence} if attribution_evidence else {}),
        "summary": summary,
        "converged": findings_converged(in_scope_findings, review_subject=review_subject),
        "excluded_findings_count": excluded_findings_count,
        "changed_files": changed,
        "review_subject": review_subject,
        "out_of_diff_findings": _out_of_diff_findings(findings, scope_files),
        "stack_guides": guides,
        "review_kind": scope["review_kind"],
        "scope_source": scope["scope_source"],
        "scope_reason": scope["scope_reason"],
        "result_parse": result_parse,
        "review_protocol": protocol_report,
    }
    if isinstance(raw_result, dict):
        if raw_result.get("remote_exec_mode") in ("attached", "detached"):
            output["remote_exec_mode"] = raw_result["remote_exec_mode"]
        if isinstance(raw_result.get("remote_exec_selection"), dict):
            output["remote_exec_selection"] = dict(raw_result["remote_exec_selection"])
        if isinstance(raw_result.get("job_id"), str) and raw_result["job_id"]:
            output["job_id"] = raw_result["job_id"]
    if (
        review_subject["kind"] == "unbounded"
        and not changed
        and any(str(item.get("severity") or "").strip().upper() == "HIGH" for item in blocking_findings(findings))
    ):
        output["escalation_skipped"] = EscalationSkipReason.REVIEW_SUBJECT_UNBOUNDED
    if review_status == REVIEW_SKIPPED_UNPARSEABLE:
        # Explicit discriminator so the pass engine can branch without archaeology.
        output["review"] = REVIEW_SKIPPED_UNPARSEABLE
    if ratchet_context is not None:
        from workbay_orchestrator_mcp.orchestration.review_ratchet import unresolved_listed

        # An empty or silent response cannot close an engine-named blocker; only
        # its verified closure in the coordinator store removes it from this list.
        output["unresolved_listed_finding_ids"] = unresolved_listed(
            Path(orchestrator_root), ratchet_context, task_ref=task_ref
        )
        if output["unresolved_listed_finding_ids"]:
            output["converged"] = False
        closure = protocol_report.get("closure")
        if closure is not None:
            # The coordinator store stays authoritative: an unresolved listed
            # blocker is open whatever the reviewer did or did not repeat.
            protocol_report["closure"] = _closure(
                closure["frozen_ids"], {*closure["open_ids"], *output["unresolved_listed_finding_ids"]}
            )
    if validated.pop("_missing_findings_key", False):
        output["review"] = REVIEW_SKIPPED_UNPARSEABLE
        output["result_parse"] = "degraded"
    # Always forward salvage/degrade notes ([OBS-04]): mixed valid/invalid findings
    # keep salvaged items while raw_tail records dropped items — not only on full
    # skipped_unparseable degrade (BR-0108-S1-05).
    if "raw_tail" in validated:
        output["raw_tail"] = validated["raw_tail"]

    if output.get("review") is not None:
        review_status = str(output["review"])
    operation_token = None
    bounded_branch = review_subject.get("kind") == "bounded" and scope["review_kind"] != ReviewKind.PLANNING and branch
    if bounded_branch:
        prompt_digest = hashlib.sha256(prompt.encode()).hexdigest()
        operation_token = hashlib.sha256(json.dumps([
            task_ref, branch, review_subject["base_ref"], review_subject["tip_ref"], lane_id, session,
            str(review_round) if review_round is not None else None, prompt_digest,
        ]).encode()).hexdigest()
    if final_result_path is not None:
        import uuid

        operation_token = operation_token or uuid.uuid4().hex
        from workbay_orchestrator_mcp.orchestration.pass_rescue import _atomic_write

        # Publish the review product before any coordinator side effect. The
        # engine reads this carrier even when recording below raises.
        carrier = {
            **output,
            "review_result_carrier": True,
            "review_operation_token": operation_token,
            "raw_payload": raw_result,
            "details": _carrier_details(carrier_findings, carrier_escalations),
            "carrier_schema": 2,
            "ratchet_context_identity": _ratchet_context_identity(ratchet_context),
        }
        final_result_path.parent.mkdir(parents=True, exist_ok=True)
        _atomic_write(final_result_path, json.dumps(carrier))
    raw_harvestable = isinstance(raw_result, dict) and review_result_is_harvestable(raw_result)
    if (
        record_findings
        and review_status != REVIEW_SKIPPED_UNPARSEABLE
        and (review_result_is_harvestable(output) or raw_harvestable)
    ):
        if not task_ref:
            raise RuntimeError("--task-ref is required when --record-findings is set.")
        if not session:
            raise RuntimeError("--session is required when --record-findings is set.")
        if not orchestrator_root:
            raise RuntimeError("--orchestrator-root is required when --record-findings is set.")
        publication = None
        if bounded_branch:
            from workbay_handoff_mcp import RuntimeConfig, configure_runtime
            from workbay_handoff_mcp.shared_write_context import build_write_actor

            from workbay_orchestrator_mcp.orchestration.native_review_evidence import (
                project_branch_judgment,
                publish_branch_judgment,
            )
            from workbay_orchestrator_mcp.orchestration.review_cycle_dispatch import ACTIVE_DISPATCH

            configure_runtime(RuntimeConfig.for_repo(Path(orchestrator_root)))
            tip = review_subject["tip_ref"]
            blockers = blocking_findings(in_scope_findings)
            carried = output.get("unresolved_listed_finding_ids") or []
            verdict = "fail" if blockers or carried else ("pass_with_findings" if in_scope_findings else "pass")
            active_gate = ACTIVE_DISPATCH.get()
            owner = (active_gate or {}).get("managed_identity") or {}
            source = (active_gate or {}).get("managed_source") or {}
            if ((active_gate or {}).get("identity", {}).get("kind") != "gate"
                    or (owner.get("task_ref"), owner.get("lane_id")) != (task_ref, lane_id)
                    or (source.get("branch"), source.get("head_sha")) != (branch, tip)):
                active_gate = None
            publication = publish_branch_judgment(
                f"internal-review-{operation_token}", task_ref=task_ref, session=session,
                subject_path=f"{review_subject['base_ref']}...{tip}",
                actor=build_write_actor(lane_id=lane_id, branch=branch, commit_sha=tip,
                                        model=model_name, reasoning_level=reasoning_effort),
                verdict=verdict, producer="standalone", receipt=active_gate,
                judge_pin={"backend": backend_name, "model": model_name, "effort": reasoning_effort,
                           "prompt_digest": prompt_digest},
                cycle_n=int(review_round) if str(review_round).isdigit() and int(review_round) > 0 else None,
                parent_run_id=ratchet_context.preceding_pass_id if ratchet_context else None,
            )
        try:
            persist = _record_findings(
                findings,
                task_ref=task_ref,
                session=session,
                lane_id=lane_id,
                orchestrator_root=orchestrator_root,
                **({"operation_token": operation_token} if operation_token else {}),
                **({"review_context": ratchet_context} if ratchet_context is not None else {}),
            )
        except FindingsPersistError as exc:
            shortfall = _persist_shortfall_block(exc)
            output["legacy_reconciliation"] = exc.persist.get("legacy_reconciliation", "none")
            output["legacy_cause"] = exc.persist.get("legacy_cause", shortfall["causes"].get("legacy_reconciliation"))
            output["recorded_finding_ids"] = shortfall["recorded_ids"]
            output["error"] = "record_failed"
            output.update(shortfall)
            if final_result_path is not None:
                carrier.update(output)
                _atomic_write(final_result_path, json.dumps(carrier))
            raise
        if persist.get("protocol_advisories"):
            output["protocol_advisories"] = [dict(item) for item in persist["protocol_advisories"]]
        shortfall = _persist_shortfall_block(persist)
        recorded_ids = shortfall["recorded_ids"]
        unrecorded_ids = shortfall["unrecorded_ids"]
        unrecorded_findings = shortfall["unrecorded_findings"]
        causes = shortfall["causes"]
        output["legacy_reconciliation"] = persist.get("legacy_reconciliation", "none")
        output["legacy_cause"] = persist.get("legacy_cause", causes.get("legacy_reconciliation"))
        if causes:
            output["causes"] = causes
        output["recorded_finding_ids"] = recorded_ids
        if final_result_path is not None:
            # Retain the pre-write carrier until this atomic replacement lands.
            carrier.update(output)
            carrier.update(shortfall)
            _atomic_write(final_result_path, json.dumps(carrier))
        if unrecorded_ids:
            output["unrecorded_ids"] = unrecorded_ids
            output["unrecorded_findings"] = unrecorded_findings
            output["causes"] = causes
            output["error"] = "record_failed"
            logger.warning(
                "review finding persist shortfall (task_ref=%s session=%s lane_id=%s recorded=%s unrecorded=%s): %s",
                task_ref,
                session,
                lane_id,
                recorded_ids,
                unrecorded_ids,
                causes,
            )
            raise RuntimeError(
                "review finding persist shortfall: "
                f"recorded_ids={recorded_ids} unrecorded_ids={unrecorded_ids} causes={causes}"
            )
        if publication is not None:
            run = project_branch_judgment(
                publication, finding_ids=recorded_ids, blocking_ids=carried,
                blocking_paths={item["file_path"] for item in blockers if item.get("file_path")},
            )
            output["review_run_receipt"] = run
            if run["status"] == "recorded":
                output["review_run_id"] = run["review_run_id"]
                output["review_run_usage"] = _stamp_review_run_usage(
                    run["review_run_id"], token_usage=review_token_usage, duration_seconds=review_wall_seconds
                )
        if review_subject.get("kind") == "bounded" and final_result_path is not None and lane_id and branch:
            from workbay_orchestrator_mcp.orchestration.review_receipt_producer import publish_internal_receipt

            # The next internal round loads this canonical receipt; a failure here
            # propagates rather than leaving recorded rows without their history.
            output["review_receipt"] = publish_internal_receipt(
                orchestrator_root=Path(orchestrator_root),
                worktree_path=worktree_path,
                task_ref=task_ref,
                lane_id=lane_id,
                branch=branch,
                base_sha=review_subject["base_ref"],
                tip_sha=review_subject["tip_ref"],
                backend=backend_name,
                model=str(model_name or "default"),
                reasoning_effort=str(reasoning_effort or "default"),
                started_at=started_at,
                operation_token=operation_token,
                recorded_ids=recorded_ids,
                review_context=ratchet_context,
            )
            carrier["review_receipt"] = output["review_receipt"]
            _atomic_write(final_result_path, json.dumps(carrier))

    return output


def finalize_detached_review_gate(
    *,
    job: Mapping[str, Any],
    pass_state: Mapping[str, Any],
    persisted_selection: Any,
    worktree_path: Path,
    orchestrator_root: Path,
    result_file: Path | None,
    debug_file: Path | None = None,
    stream_file: Path | None = None,
    threat_model_pin: Mapping[str, Any] | None = None,
    phases_file: Path | None = None,
) -> dict[str, Any]:
    """Validate and materialize a collected detached review/gate result under its original identity.

    The review turn's observed spend is recorded as ``turn_metrics(phase='review')``
    from the fetched artifacts -- also when the result itself is unreadable (T2/T4)
    -- and carried on the output as ``token_usage`` / ``wall_ms``.

    The threat-model scope uses ``threat_model_pin`` when given, else the exact
    pin ``run_review`` persisted in ``review_gate_context`` at dispatch (never a
    fresh resolution, so the scope matches the prompt the reviewer saw).
    """
    from workbay_orchestrator_mcp.orchestration.adapters import remote_exec as _remote_exec_mod  # noqa: PLC0415
    from workbay_orchestrator_mcp.orchestration.pass_rescue import _atomic_write  # noqa: PLC0415

    spec = job.get("spec")
    spec = spec if isinstance(spec, Mapping) else {}
    ctx = pass_state.get("review_gate_context")
    ctx = ctx if isinstance(ctx, Mapping) else {}
    job_id = str(spec.get("job_id") or pass_state.get("job_id") or "")
    pass_id = str(spec.get("pass_id") or pass_state.get("pass_id") or "")
    task_ref = str(spec.get("task_ref") or pass_state.get("task_ref") or "")
    lane_id = str(spec.get("lane_id") or pass_state.get("lane_id") or "")
    raw_attempt = spec.get("attempt", pass_state.get("attempt", 0))
    attempt = int(raw_attempt) if isinstance(raw_attempt, int) and not isinstance(raw_attempt, bool) else 0
    backend_name = str(pass_state.get("backend") or spec.get("backend") or "codex-remote")
    review_subject = dict(ctx["review_subject"]) if isinstance(ctx.get("review_subject"), Mapping) else {}
    changed = list(ctx.get("changed_files") or [])
    guides = list(ctx.get("stack_guides") or [])
    review_kind = ctx.get("review_kind") or "branch"
    scope_source = ctx.get("scope_source") or "detached_review_gate"
    scope_reason = ctx.get("scope_reason") or "collected_from_detached_job"
    owned_paths = list(ctx["owned_paths"]) if isinstance(ctx.get("owned_paths"), list) else None
    final_result_path_str = ctx.get("final_result_path")
    final_result_path = Path(final_result_path_str) if isinstance(final_result_path_str, str) and final_result_path_str else None
    selection_mapping = (
        persisted_selection.to_mapping()
        if hasattr(persisted_selection, "to_mapping")
        else (dict(persisted_selection) if isinstance(persisted_selection, Mapping) else {})
    )
    persisted_mode = (
        persisted_selection.mode
        if hasattr(persisted_selection, "mode")
        else str(selection_mapping.get("mode") or "detached")
    )

    def _record_detached_review_spend(token_usage: Any, *, result_outcome: str | None) -> dict[str, Any]:
        if not isinstance(token_usage, dict):
            return {}
        usage = {**token_usage, "remote_job_id": job_id, "remote_job_attempt": attempt}
        if result_outcome is not None:
            usage["result_outcome"] = result_outcome
        # Best effort [AGT-10][B2]: VM-authored numbers must never cost the
        # collection; an unreadable interval is an unknown duration.
        try:
            seconds = _remote_exec_mod.remote_turn_duration_seconds(phases_file=phases_file, token_usage=usage)
        except Exception as exc:  # noqa: BLE001 - telemetry never costs the collection
            logger.warning("detached review duration skipped for %s: %s", job_id, type(exc).__name__)
            seconds = None
        if task_ref:
            _record_review_token_telemetry(
                orchestrator_root=Path(orchestrator_root),
                task_ref=task_ref,
                lane_id=lane_id or "review",
                session=str(pass_state.get("session") or f"{task_ref}-{lane_id or 'review'}"),
                backend=backend_name,
                model=pass_state.get("model") if isinstance(pass_state.get("model"), str) else None,
                reasoning_effort=(
                    pass_state.get("reasoning_effort") if isinstance(pass_state.get("reasoning_effort"), str) else None
                ),
                token_usage=usage,
                duration_seconds=seconds,
            )
        spend: dict[str, Any] = {"token_usage": usage}
        if seconds is not None:
            spend["wall_ms"] = int(round(seconds * 1000))
        return spend

    backend_result = _remote_exec_mod._result_from_json(result_file) if result_file is not None else None
    if backend_result is None:
        try:
            salvaged = _remote_exec_mod.harvest_remote_token_usage(
                debug_file=debug_file, stream_file=stream_file, backend_id=backend_name
            )
        except Exception as exc:  # noqa: BLE001 - telemetry never costs the collection
            logger.warning("detached review spend harvest failed for %s: %s", job_id, type(exc).__name__)
            salvaged = None
        unavailable_spend = _record_detached_review_spend(salvaged, result_outcome="persisted_result_unavailable")
        return {
            **unavailable_spend,
            "ok": False,
            "terminal": True,
            "kind": "review_gate",
            "outcome": "review_incomplete",
            "failure_reason": "persisted_result_unavailable",
            "review": "refused",
            "findings": [],
            "converged": False,
            "excluded_findings_count": 0,
            "summary": f"Detached review job {job_id} finished without a readable result artifact.",
            "changed_files": changed,
            "review_subject": review_subject,
            "out_of_diff_findings": [],
            "stack_guides": guides,
            "review_kind": review_kind,
            "scope_source": scope_source,
            "scope_reason": scope_reason,
            "job_id": job_id,
            "pass_id": pass_id,
            "task_ref": task_ref,
            "lane_id": lane_id,
            "attempt": attempt,
            "remote_exec_mode": persisted_mode,
            "remote_exec_selection": selection_mapping,
            "final_result_path": final_result_path_str,
        }

    backend_result = _remote_exec_mod._stamp_backend_result_token_usage(
        backend_result,
        debug_file=debug_file,
        stream_file=stream_file,
        backend_id=backend_name,
    )
    review_spend = _record_detached_review_spend(backend_result.token_usage, result_outcome=None)
    raw_result = dict(backend_result.raw_payload) if isinstance(backend_result.raw_payload, Mapping) else {}
    raw_result.update(
        {
            "job_id": job_id,
            "attempt": attempt,
            "pass_id": pass_id,
            "remote_exec_mode": persisted_mode,
            "remote_exec_selection": selection_mapping,
            "collected_from_persisted_job": True,
        }
    )

    _spec = get_backend_spec(backend_name)
    tolerant = backend_supports_token_budget_cycle_bounds(backend_name) or not (
        _spec and _spec.capabilities.supports_structured_output
    )
    validated = _validate_review_result(raw_result, tolerant=tolerant)
    review_status = validated.get("review")
    findings = [_mark_format_stage(item) for item in validated.get("findings") or []]
    summary = str(validated.get("summary") or "")
    result_parse = str(validated.get("result_parse") or "ok")
    if review_status == REVIEW_SKIPPED_UNPARSEABLE:
        result_parse = "degraded"
    scope_files = None if review_subject.get("scope_kind") == "unresolved_base" else changed
    carrier_findings = (
        findings
        if scope_files is not None
        else _findings_within_lane_scope(findings, owned_paths=owned_paths, changed_files=None)[0]
    )
    raw_escalations = validated.get("threat_model_escalations")
    carrier_escalations = [
        dict(item) for item in (raw_escalations if isinstance(raw_escalations, list) else []) if isinstance(item, dict)
    ]
    if threat_model_pin is None and isinstance(ctx.get("threat_model_pin"), Mapping):
        threat_model_pin = ctx["threat_model_pin"]
    # Scope before convergence: a non-ratcheted gate decides its verdict here.
    findings, _invalid_escalations = threat_model_review_findings(
        findings, carrier_escalations, threat_model_review_context(worktree_path, threat_model_pin)
    )
    in_scope_findings, excluded_findings_count = _findings_within_lane_scope(
        findings,
        owned_paths=owned_paths,
        changed_files=scope_files,
    )
    if scope_files is None:
        findings = in_scope_findings

    output: dict[str, Any] = {
        "ok": True,
        "terminal": True,
        "kind": "review_gate",
        "outcome": "review_complete",
        "findings": findings,
        "summary": summary,
        "converged": findings_converged(in_scope_findings, review_subject=review_subject),
        "excluded_findings_count": excluded_findings_count,
        "changed_files": changed,
        "review_subject": review_subject,
        "out_of_diff_findings": _out_of_diff_findings(findings, scope_files),
        "stack_guides": guides,
        "review_kind": review_kind,
        "scope_source": scope_source,
        "scope_reason": scope_reason,
        "result_parse": result_parse,
        "job_id": job_id,
        "pass_id": pass_id,
        "task_ref": task_ref,
        "lane_id": lane_id,
        "attempt": attempt,
        "remote_exec_mode": persisted_mode,
        "remote_exec_selection": selection_mapping,
        "final_result_path": final_result_path_str,
        **review_spend,
    }
    if review_status == REVIEW_SKIPPED_UNPARSEABLE:
        output["review"] = REVIEW_SKIPPED_UNPARSEABLE
    if validated.pop("_missing_findings_key", False):
        output["review"] = REVIEW_SKIPPED_UNPARSEABLE
        output["result_parse"] = "degraded"
    if "raw_tail" in validated:
        output["raw_tail"] = validated["raw_tail"]

    if final_result_path is not None:
        carrier = {
            **output,
            "review_result_carrier": True,
            "raw_payload": raw_result,
            "details": _carrier_details(carrier_findings, carrier_escalations),
            "carrier_schema": 2,
            "ratchet_context_identity": _ratchet_context_identity(None),
        }
        final_result_path.parent.mkdir(parents=True, exist_ok=True)
        _atomic_write(final_result_path, json.dumps(carrier))

    return output


def collect_pending_review(
    job_id: str,
    *,
    orchestrator_root: Path,
    state_dir: Path | None = None,
) -> dict[str, Any]:
    """Collect or observe a pending detached review/gate job under its original identity."""
    from workbay_orchestrator_mcp.orchestration import offload_pass  # noqa: PLC0415
    from workbay_orchestrator_mcp.orchestration.adapters import remote_exec as _remote_exec_mod  # noqa: PLC0415

    resolved_root = Path(orchestrator_root)
    resolved_state_dir = (
        Path(state_dir)
        if state_dir is not None
        else _remote_exec_mod._state_dir_for_remote_exec(resolved_root, None)
    )
    return offload_pass.complete_remote_pass(
        job_id,
        state_dir=resolved_state_dir,
        orchestrator_root=resolved_root,
    )


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------


def _parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Self-review runner: execute structured code review via Codex.")
    subparsers = parser.add_subparsers(dest="command", required=True)

    subparsers.add_parser("schema", help="Print the review output JSON schema.")

    run_parser = subparsers.add_parser("run", help="Execute a review against a lane worktree.")
    run_parser.add_argument("--worktree-path", required=True, help="Path to the lane worktree.")
    run_parser.add_argument("--lane-id", help="Lane identifier for finding ID generation.")
    run_parser.add_argument("--task-ref", help="Task reference (required with --record-findings).")
    run_parser.add_argument("--session", help="Session identifier (required with --record-findings).")
    run_parser.add_argument("--orchestrator-root", help="Orchestrator root path (required with --record-findings).")
    run_parser.add_argument(
        "--rules-dir",
        help="Optional review-rules directory override. Defaults to the package-bundled rules.",
    )
    run_parser.add_argument(
        "--backend",
        default="codex-cli",
        choices=BACKEND_CHOICES,
        help="Execution backend to use (default: codex-cli).",
    )
    run_parser.add_argument(
        "--reasoning-effort",
        choices=WORKER_REASONING_EFFORT_CHOICES,
        help="Optional reasoning effort hint for codex-subagent review turns.",
    )
    run_parser.add_argument("--model", help="Explicit model to use.")
    run_parser.add_argument("--grok-bin", help="Explicit path to the grok binary.")
    run_parser.add_argument("--grok-args", help="Extra args for grok exec (space-separated).")
    run_parser.add_argument(
        "--adapter-max-turns",
        "--grok-max-turns",
        dest="adapter_max_turns",
        type=int,
        default=None,
        help="Per-invocation adapter turn cap (default: adapter/backend default; --grok-max-turns is deprecated).",
    )
    run_parser.add_argument(
        "--adapter-timeout",
        "--grok-timeout",
        dest="adapter_timeout",
        type=int,
        default=None,
        help="Per-invocation adapter wall-clock timeout seconds (default: adapter/backend default; --grok-timeout is deprecated).",
    )
    run_parser.add_argument(
        "--review-kind",
        choices=("branch", "planning"),
        help="Preferred review workflow. Packet-backed planning reviews only match docs-only slices.",
    )
    run_parser.add_argument(
        "--latest-slice",
        action="store_true",
        help="Resolve changed files from the latest completed slice packet when available, with branch-diff fallback.",
    )
    run_parser.add_argument(
        "--record-findings",
        action="store_true",
        help="Record findings into MCP before returning.",
    )
    run_parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Print the assembled prompt and skip Codex/MCP side effects.",
    )

    return parser.parse_args()


def main() -> int:
    args = _parse_args()

    if args.command == "schema":
        print(json.dumps(REVIEW_OUTPUT_SCHEMA, indent=2))
        return 0

    worktree_path = Path(args.worktree_path).expanduser().resolve()
    orchestrator_root = Path(args.orchestrator_root).expanduser().resolve() if args.orchestrator_root else None
    rules_dir = Path(args.rules_dir).expanduser().resolve() if args.rules_dir else None

    result = run_review(
        worktree_path=worktree_path,
        lane_id=args.lane_id,
        task_ref=args.task_ref,
        session=args.session,
        orchestrator_root=orchestrator_root,
        backend=args.backend,
        reasoning_effort=args.reasoning_effort,
        model=args.model,
        grok_bin=args.grok_bin,
        grok_args=args.grok_args.split() if args.grok_args else None,
        adapter_max_turns=args.adapter_max_turns,
        adapter_timeout=args.adapter_timeout,
        review_kind=args.review_kind,
        use_latest_slice=args.latest_slice,
        record_findings=args.record_findings,
        dry_run=args.dry_run,
        rules_dir=rules_dir,
    )

    print(json.dumps(result, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
