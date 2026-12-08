"""Review finding impact and origin predicates (review scope v2).

Canon 0.26.2 PROD-47 (scope hammering): a review blocks only on findings
that cause real problems on a realistic path; everything else is recorded
as a tracked follow-up. SECD-05 (fail-safe defaults): every value this
module cannot validate fails closed. An invalid or non-string ``impact``
blocks, an invalid or non-string ``origin`` counts as ``introduced``, and
legacy rows with no ``impact`` keep the historical high/medium blocking
rule.

Findings are plain mappings. Two optional fields extend them:

- ``impact``: ``"blocking"`` or ``"follow_up"``.
- ``origin``: ``"introduced"``, ``"listed_open"`` or ``"pre_existing"``.

Format stage (D6): formatting, lint and style are removed by the formatter
stage, so a finding in a ``FORMAT_STAGE_CATEGORIES`` category is always a
follow-up with reason ``"format_stage"``, whatever its impact tag or severity.

Threat-model scoping (internal): callers may pass a keyword-only
``threat_model`` context to ``classify_impact`` and ``is_blocking``. Canon
v0.31.1 [API-09] Don't change it, add it (RESTful Web API Patterns and
Practices Cookbook): the one-argument call keeps its exact historical result.
With a context, a blocking finding whose ``threat_class`` the registry declares
out of scope for every surface covering its path becomes a tracked follow-up
with reason ``threat_model_out_of_scope:<surface_ids>:<threat_class>``. Canon
v0.31.1 [SECD-05] Fail-safe defaults (Security Engineering): any severity other
than ``medium`` or ``low``, ``listed_open`` origin, format-stage categories, an
invalid ``threat_class`` and an invalid or escaping ``file_path`` are never
downgraded.

Pure functions only: no I/O, no reads of anything outside the mapping and the
already-loaded registry.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any, Final

from .threat_model import ThreatModelRegistry, effective_policy_for_path
from .validation_contract import _repo_relative_posix

__all__ = [
    "FORMAT_STAGE_CATEGORIES",
    "FORMAT_STAGE_REASON",
    "IMPACT_VALUES",
    "ORIGIN_VALUES",
    "THREAT_MODEL_ESCALATION_DESCRIPTION_PREFIX",
    "THREAT_MODEL_ESCALATION_EXECUTED_PREFIX",
    "THREAT_MODEL_ESCALATION_PREFIX",
    "THREAT_MODEL_OUT_OF_SCOPE_PREFIX",
    "ThreatModelReviewContext",
    "apply_threat_model_scope",
    "classify_impact",
    "effective_impact",
    "effective_origin",
    "escalation_to_finding",
    "is_blocking",
    "is_threat_model_reason",
    "sanitize_model_impact_reason",
]

IMPACT_VALUES: tuple[str, ...] = ("blocking", "follow_up")
ORIGIN_VALUES: tuple[str, ...] = ("introduced", "listed_open", "pre_existing")
FORMAT_STAGE_CATEGORIES: tuple[str, ...] = ("style", "format", "formatting", "lint")
FORMAT_STAGE_REASON = "format_stage"

THREAT_MODEL_OUT_OF_SCOPE_PREFIX: Final[str] = "threat_model_out_of_scope:"
THREAT_MODEL_ESCALATION_PREFIX: Final[str] = "threat_model_escalation:"
THREAT_MODEL_ESCALATION_EXECUTED_PREFIX: Final[str] = "threat_model_escalation_executed:"
THREAT_MODEL_ESCALATION_DESCRIPTION_PREFIX: Final[str] = "[threat_model_escalation:"

_THREAT_MODEL_REASON_PREFIXES: Final[tuple[str, ...]] = (
    THREAT_MODEL_OUT_OF_SCOPE_PREFIX,
    THREAT_MODEL_ESCALATION_PREFIX,
    THREAT_MODEL_ESCALATION_EXECUTED_PREFIX,
)
_ESCALATION_SEVERITIES: Final[frozenset[str]] = frozenset({"high", "medium"})
# Canon v0.31.1 [SECD-05] Fail-safe defaults: an allowlist, so a high, critical,
# unknown, missing or non-string severity is never downgraded by scoping.
_SCOPE_DOWNGRADABLE_SEVERITIES: Final[frozenset[str]] = frozenset({"medium", "low"})

_LEGACY_BLOCKING_SEVERITIES: frozenset[str] = frozenset({"high", "medium"})
_FORMAT_STAGE_FOLDED: frozenset[str] = frozenset(category.strip().casefold() for category in FORMAT_STAGE_CATEGORIES)


def _normalized_severity(finding: Mapping[str, Any]) -> str | None:
    """Return the severity folded for comparison, or ``None`` if not a string."""
    raw = finding.get("severity")
    if not isinstance(raw, str):
        return None
    return raw.strip().casefold()


def effective_impact(finding: Mapping[str, Any]) -> str:
    """Return ``"blocking"`` or ``"follow_up"`` for one finding.

    An explicit ``impact`` wins when it is one of ``IMPACT_VALUES`` after
    case folding and stripping. A present but invalid ``impact`` (including
    a non-string) fails closed to ``"blocking"``. An absent or ``None``
    ``impact`` falls back to the legacy severity rule: high or medium blocks,
    anything else is a follow-up.
    """
    raw = finding.get("impact")
    if raw is None:
        return "blocking" if _normalized_severity(finding) in _LEGACY_BLOCKING_SEVERITIES else "follow_up"
    if isinstance(raw, str):
        candidate = raw.strip().casefold()
        if candidate in IMPACT_VALUES:
            return candidate
    return "blocking"


def effective_origin(finding: Mapping[str, Any]) -> str:
    """Return the finding origin; absent, ``None`` or invalid means ``"introduced"``.

    Origin is matched exactly against ``ORIGIN_VALUES``. Anything else,
    including a case variant such as ``"PRE_EXISTING"``, fails closed to
    ``"introduced"`` so it can never loosen the gate.
    """
    raw = finding.get("origin")
    if isinstance(raw, str) and raw in ORIGIN_VALUES:
        return raw
    return "introduced"


def _is_format_stage(finding: Mapping[str, Any]) -> bool:
    """True when the finding category is a format-stage category (case-folded, stripped)."""
    raw = finding.get("category")
    return isinstance(raw, str) and raw.strip().casefold() in _FORMAT_STAGE_FOLDED


@dataclass(frozen=True)
class ThreatModelReviewContext:
    """The integration-tip-pinned registry a review is scoped against."""

    registry: ThreatModelRegistry
    registry_path: str
    registry_sha256: str
    integration_tip_sha: str | None = None


def is_threat_model_reason(reason: object) -> bool:
    """True when ``reason`` carries a reserved ``threat_model_*`` impact-reason prefix.

    The comparison is stripped and case-folded so a case variant of a reserved
    prefix is recognized (and therefore sanitized at ingress) as well.
    """
    if not isinstance(reason, str):
        return False
    folded = reason.strip().casefold()
    return any(folded.startswith(prefix) for prefix in _THREAT_MODEL_REASON_PREFIXES)


def _folded_prefix_length(head: str, prefix: str) -> int:
    """Return how many leading characters of ``head`` case-fold to ``prefix``.

    Precondition: ``head.casefold().startswith(prefix)``. Full case folding
    works one code point at a time, so the fold of ``head[:end]`` is a prefix of
    the fold of ``head``. The answer is therefore the shortest ``end`` whose
    folded length reaches ``len(prefix)``. Callers pass only a bounded head
    slice, so each call does constant work.
    """
    target = len(prefix)
    if len(head) == target and len(head.casefold()) == target:
        return target
    folded_length = 0
    for index, char in enumerate(head):
        folded_length += len(char.casefold())
        if folded_length >= target:
            return index + 1
    return len(head)


def _strip_reserved_description_tags(description: str) -> str:
    """Remove every leading ``[threat_model_escalation:...]`` tag, closed or not.

    Canon v0.31.1 [PERF-05] Algorithmic complexity at scale: one integer cursor
    walks ``description`` and every test reads only a head slice of
    ``len(THREAT_MODEL_ESCALATION_DESCRIPTION_PREFIX)`` characters. Full case
    folding never maps a character to an empty string, so that head is enough to
    decide a match. The ``"]"`` scan only moves forward, and once it misses it
    is never repeated, so the work is O(N) in ``len(description)``. A description
    with no leading tag comes back unchanged. Otherwise the remainder after the
    last tag is returned with leading whitespace removed.
    """
    prefix = THREAT_MODEL_ESCALATION_DESCRIPTION_PREFIX
    prefix_length = len(prefix)
    length = len(description)
    pos = 0
    cursor = 0
    stripped = False
    close_exhausted = False
    while True:
        cursor = pos
        while cursor < length and description[cursor].isspace():
            cursor += 1
        head = description[cursor : cursor + prefix_length]
        if not head.casefold().startswith(prefix):
            break
        stripped = True
        close = -1 if close_exhausted else description.find("]", cursor)
        if close < 0:
            close_exhausted = True
            pos = cursor + _folded_prefix_length(head, prefix)
        else:
            pos = close + 1
    return description[cursor:] if stripped else description


def sanitize_model_impact_reason(finding: Mapping[str, Any]) -> dict[str, Any]:
    """Return a copy of an untrusted model finding with reserved threat-model markers removed.

    Canon v0.31.1 [SEC-01] Validate at every trust boundary (The Developer's
    Playbook for LLM Security): only the engine may mint ``threat_model_*``
    impact reasons or ``[threat_model_escalation:...]`` descriptions. A spoofed
    reason is nulled (the key is never added when absent) and every leading
    reserved description tag is stripped. Benign findings are returned as an
    equal copy.
    """
    sanitized = dict(finding)
    if "impact_reason" in sanitized and is_threat_model_reason(sanitized["impact_reason"]):
        sanitized["impact_reason"] = None
    description = sanitized.get("description")
    if isinstance(description, str):
        sanitized["description"] = _strip_reserved_description_tags(description)
    return sanitized


def _required_text(escalation: Mapping[str, Any], key: str) -> str:
    value = escalation.get(key)
    if not isinstance(value, str) or not value.strip() or "\x00" in value:
        msg = f"threat-model escalation field {key!r} must be nonblank text without NUL bytes"
        raise ValueError(msg)
    return value


def escalation_to_finding(escalation: Mapping[str, Any]) -> dict[str, Any]:
    """Map one validated ``ThreatModelEscalation`` to a review finding row.

    Canon v0.31.1 [FM-04] Structured output is a contract (AI Engineering):
    the row shape is exact and every field is validated, failing closed with
    ``ValueError``. Both ``high`` and ``medium`` escalations start as
    ``impact="follow_up"``; only the ratchet promotes an executed escalation.
    Canon v0.31.1 [SEC-01] Validate at every trust boundary: ``file_path`` must
    be a normalized repo-relative POSIX path. A ``None`` or blank
    ``test_node_id`` maps to ``evidence=None``.
    """
    if not isinstance(escalation, Mapping):
        msg = "threat-model escalation must be a mapping"
        # One fail-closed error type for every invalid escalation (callers catch ValueError).
        raise ValueError(msg)  # noqa: TRY004
    surface_id = _required_text(escalation, "surface_id")
    if surface_id != surface_id.strip() or "]" in surface_id or not surface_id.isprintable():
        msg = "threat-model escalation surface_id must be printable, unpadded and free of ']'"
        raise ValueError(msg)
    contradicted_claim = _required_text(escalation, "contradicted_claim")
    file_path = _repo_relative_posix(_required_text(escalation, "file_path"))
    evidence_summary = _required_text(escalation, "evidence_summary")
    line_start = escalation.get("line_start")
    if isinstance(line_start, bool) or not isinstance(line_start, int) or line_start < 1:
        msg = "threat-model escalation line_start must be an integer >= 1"
        raise ValueError(msg)
    severity = escalation.get("severity")
    if not isinstance(severity, str) or severity not in _ESCALATION_SEVERITIES:
        msg = "threat-model escalation severity must be 'high' or 'medium'"
        raise ValueError(msg)
    test_node_id = escalation.get("test_node_id")
    if test_node_id is not None:
        if not isinstance(test_node_id, str) or "\x00" in test_node_id:
            msg = "threat-model escalation field 'test_node_id' must be text without NUL bytes or None"
            raise ValueError(msg)
        if not test_node_id.strip():
            test_node_id = None
    return {
        "file_path": file_path,
        "line_start": line_start,
        "line_end": line_start,
        "fix": None,
        "category": "GAP",
        "severity": severity,
        "origin": "introduced",
        "description": f"{THREAT_MODEL_ESCALATION_DESCRIPTION_PREFIX}{surface_id}] {contradicted_claim}",
        "failure_scenario": evidence_summary,
        "evidence": ({"test_node_id": test_node_id} if test_node_id else None),
        "impact": "follow_up",
        "impact_reason": f"{THREAT_MODEL_ESCALATION_PREFIX}{surface_id}",
    }


def apply_threat_model_scope(
    finding: Mapping[str, Any], threat_model: ThreatModelReviewContext | None
) -> dict[str, Any]:
    """Return a copy of ``finding``, downgraded to a follow-up when its threat is out of scope.

    Only a blocking, ``medium`` or ``low`` severity, non-``listed_open``,
    non-format-stage finding whose exact ``threat_class`` is out of scope for every surface covering its
    repo-relative ``file_path`` is downgraded. Anything this function cannot
    validate is returned unchanged (fail closed). Repeated calls are idempotent.
    """
    scoped = dict(finding)
    if threat_model is None:
        return scoped
    if (
        _is_format_stage(finding)
        or effective_origin(finding) == "listed_open"
        or _normalized_severity(finding) not in _SCOPE_DOWNGRADABLE_SEVERITIES
        or is_threat_model_reason(finding.get("impact_reason"))
        or effective_impact(finding) != "blocking"
    ):
        return scoped
    file_path = finding.get("file_path")
    threat_class = finding.get("threat_class")
    if not isinstance(file_path, str) or not file_path.strip():
        return scoped
    if not isinstance(threat_class, str) or not threat_class.strip():
        return scoped
    try:
        normalized_path = _repo_relative_posix(file_path)
        policy = effective_policy_for_path(threat_model.registry, normalized_path)
    except ValueError:
        return scoped
    if policy.covered and threat_class in policy.effective_out_of_scope:
        scoped["impact"] = "follow_up"
        scoped["impact_reason"] = f"{THREAT_MODEL_OUT_OF_SCOPE_PREFIX}{','.join(policy.surface_ids)}:{threat_class}"
    return scoped


def classify_impact(
    finding: Mapping[str, Any], *, threat_model: ThreatModelReviewContext | None = None
) -> tuple[str, str | None]:
    """Return ``(impact, reason)`` for one finding.

    A format-stage category returns ``("follow_up", "format_stage")`` regardless
    of the impact tag or severity: formatting belongs to the formatter stage and
    never holds a verdict. With a ``threat_model`` context, a finding scoped out
    by ``apply_threat_model_scope`` (or already carrying a threat-model
    follow-up reason) returns ``("follow_up", <threat-model reason>)``. Every
    other finding returns ``(effective_impact(finding), None)``.
    """
    if _is_format_stage(finding):
        return "follow_up", FORMAT_STAGE_REASON
    if threat_model is not None:
        scoped = apply_threat_model_scope(finding, threat_model)
        if is_threat_model_reason(scoped.get("impact_reason")) and scoped.get("impact") == "follow_up":
            return "follow_up", str(scoped["impact_reason"])
    return effective_impact(finding), None


def is_blocking(finding: Mapping[str, Any], *, threat_model: ThreatModelReviewContext | None = None) -> bool:
    """Return True when the finding holds the review verdict.

    A finding blocks when its classified impact is ``"blocking"``, except a
    ``pre_existing`` finding, which blocks only when its severity is high
    (the pre-existing critical case). A format-stage finding never blocks.
    The optional keyword-only ``threat_model`` is forwarded to ``classify_impact``.
    """
    impact, _reason = classify_impact(finding, threat_model=threat_model)
    return impact == "blocking" and not (
        effective_origin(finding) == "pre_existing" and _normalized_severity(finding) != "high"
    )
