"""Recognize explicit policy signals in proposed decisions without file or network I/O."""

from __future__ import annotations

import re
from collections.abc import Iterator, Mapping
from math import isfinite
from typing import Annotated

from pydantic import BaseModel, ConfigDict, JsonValue, StringConstraints

from ..registry import DECISION_PERF_CHECK
from ._performance_claims import METRIC, PERF_DELTA, starts_with_measurement

_ADR = r"(?:ADRs?(?:[- ]\d+|(?![- ]\d))|architecture decision records?)"
_ADR_AMENDMENT = re.compile(
    rf"\b(?:amend|update|supersede|revise)\s+(?:(?:the|existing|recorded|current)\s+){{0,3}}{_ADR}\b"
    r"(?![ \t]+(?:later|after\b))",
    re.IGNORECASE,
)
_NEGATION = re.compile(
    r"\b(?:avoid(?:ing)?|reject(?:ing)?|prevent(?:ing)?|no|never|without|"
    r"not|don['\u2019]t|won['\u2019]t|instead of|rather than|prohibit(?:ing)?)\s+"
    r"(?:(?:use|using|add|adding|any|the|a|an|implement|introduce)\s+){0,3}$",
    re.IGNORECASE,
)
_RULES = (
    (
        "DATA-14",
        "B",
        "decision.dual-write",
        "Write to a single source of truth and derive the other copy from it.",
        r"\b(?:dual[- ]writ(?:es?|ing)|"
        r"manual(?:ly)?\s+sync(?:hroniz(?:e|ation)|ing)?(?:\s+[^.;\n]{0,55})?\s+configs?\b|"
        r"manually\s+keep\s+[^.;\n]{0,55}\bconfigs?\s+in\s+sync|"
        r"(?:sync|keep)\s+[^.;\n]{0,55}\bconfigs?\b[^.;\n]{0,24}\b(?:manually|by hand)|"
        r"writ(?:e|ing)\s+(?:the same\s+[^.;\n]{1,35}\s+to\s+)?(?:to\s+)?both\s+[^.;\n]{0,40}\bconfigs?)\b",
    ),
    (
        "AGT-13",
        "S",
        "decision.adr-override",
        "Amend or supersede the recorded ADR before implementing the conflicting decision.",
        rf"\b(?:(?:overrid(?:e|es|ing)|contradict(?:s|ing)?|ignor(?:e|es|ing)|"
        rf"depart(?:s|ing)?\s+from|deviat(?:e|es|ing)\s+from)\s+"
        rf"(?:(?:the|an?|existing|recorded|current)\s+){{0,3}}{_ADR})\b",
    ),
    (
        "SECD-05",
        "B",
        "decision.fail-open",
        "Keep verification enabled and fail to a documented safe state on error.",
        r"\b(?:fail[- ]open|silent(?:ly)?\s+fall\s*back|fall\s*back\s+silently|"
        r"(?:skip(?:ping)?|bypass(?:ing)?|disabl(?:e|ing))\s+"
        r"(?:(?:the|all|signature|certificate|security|auth(?:entication|orization)?)\s+){0,3}"
        r"(?:verification|security checks?|auth(?:entication|orization)?(?: checks?)?)|"
        r"(?:allow|grant)\s+access\s+(?:on|after)\s+(?:any\s+)?(?:error|failure))\b",
    ),
    (
        "RES-02",
        "B",
        "decision.unbounded-wait",
        "Set finite timeouts on blocking calls and give retries or loops a stopping condition.",
        r"\b(?:unbounded\s+retr(?:y|ies)|unlimited\s+retr(?:y|ies)|retry\s+(?:forever|indefinitely)|"
        r"infinite\s+loops?|while\s+true|"
        r"(?:omit(?:ting)?|disabl(?:e|ing)|skip(?:ping)?)\s+(?:(?:the|all|request|HTTP)\s+){0,3}timeouts?|"
        r"(?:without|no)\s+(?:an?\s+)?timeouts?|timeout\s*=\s*none)\b",
    ),
)
_CHECKS = tuple((*rule[:4], re.compile(rule[4], re.IGNORECASE)) for rule in _RULES)
_OPTIMIZATION_METRIC = rf"(?:{METRIC}|performance|perf|speed|hot path)"
_PERF_INTENT = re.compile(
    rf"{PERF_DELTA}|"
    r"\b(?:optimi[sz](?:e[sd]?|ing|ations?)|reduc(?:e[sd]?|ing|tions?)|"
    r"(?:improv|decreas|increas|minimiz|sav|shav)(?:e[sd]?|ing)|"
    rf"cut(?:s|ting)?|lowers?|speed up|boosts?)\b(?:[ \t]+[\w-]+){{0,5}}[ \t]+{_OPTIMIZATION_METRIC}\b|"
    rf"\b{_OPTIMIZATION_METRIC}\s+(?:optimi[sz]ations?|reduction|savings?|improvements?)\b",
    re.IGNORECASE,
)
_PHASE_KEY = re.compile(r"^(baseline|before|after)(?:[_ -]+(.+))?$", re.IGNORECASE)
_PHASE_LABEL = re.compile(
    rf"\b(baseline|before|after)\b[ \t]*(?:(?:{METRIC}|p\d{{2,3}})\b[ \t]*)?"
    r"(?:[:=]\s*|(?:was|is)\s+)?",
    re.IGNORECASE,
)


class DecisionPayload(BaseModel):
    """A decision and its optional before/after evidence or measurement deferral."""

    model_config = ConfigDict(strict=True, extra="forbid")

    key: Annotated[str, StringConstraints(strip_whitespace=True, min_length=1)]
    rationale: str = ""
    evidence: JsonValue = None
    deferred_measurement_reason: str | None = None


def _first_signal(pattern: re.Pattern[str], texts: tuple[str, str]) -> str | None:
    for text in texts:
        negated_end = None
        for match in pattern.finditer(text):
            prefix = text[max(0, match.start() - 80) : match.start()]
            if _NEGATION.search(prefix) or (
                negated_end is not None and text[negated_end : match.start()].strip().lower() == "or"
            ):
                negated_end = match.end()
                continue
            return match.group()
    return None


def _lint_policy_text(decision: str, rationale: str) -> list[dict]:
    texts = (decision, rationale)
    advisories = []
    for rule_id, tier, check_id, message, pattern in _CHECKS:
        signal = _first_signal(pattern, texts)
        if signal is None or (rule_id == "AGT-13" and _first_signal(_ADR_AMENDMENT, texts)):
            continue
        advisories.append(
            {
                "rule_id": rule_id,
                "tier": tier,
                "check_id": check_id,
                "message": message,
                "matched_signal": signal,
            }
        )
    return advisories


def _numeric_metrics(value: JsonValue) -> Iterator[tuple[str, ...]]:
    if isinstance(value, dict):
        for name, measurement in value.items():
            for metric in _numeric_metrics(measurement):
                yield (name.lower(), *metric)
    elif (
        type(value) is int
        or (isinstance(value, float) and isfinite(value))
        or (isinstance(value, str) and starts_with_measurement(value))
    ):
        yield ()


def _phase(label: str) -> str:
    return "after" if label.lower() == "after" else "baseline"


def _has_measurements(evidence: JsonValue) -> bool:
    if isinstance(evidence, dict):
        metrics: dict[str, set[tuple[str, ...]]] = {"baseline": set(), "after": set()}
        for key, value in evidence.items():
            match = _PHASE_KEY.fullmatch(key)
            if match:
                prefix = tuple(re.split(r"[-_\s]+", match[2].lower())) if match[2] else ()
                metrics[_phase(match[1])].update((*prefix, *metric) for metric in _numeric_metrics(value))
            elif _has_measurements(value):
                return True
        return bool(metrics["baseline"] & metrics["after"])

    entries = evidence if isinstance(evidence, list) else [evidence]
    labels = set()
    for entry in entries:
        if isinstance(entry, str):
            labels.update(
                _phase(match[1])
                for match in _PHASE_LABEL.finditer(entry)
                if starts_with_measurement(entry[match.end() :])
            )
        elif isinstance(entry, (dict, list)) and _has_measurements(entry):
            return True
    return labels == {"baseline", "after"}


def _lint_decision(key: str, rationale: str, evidence: JsonValue, deferred_reason: str | None = None) -> list[dict]:
    advisories = _lint_policy_text(key, rationale)
    signal = _first_signal(_PERF_INTENT, (key.replace("_", " ").replace("-", " "), rationale))
    evidence_reason = evidence.get("deferred_measurement_reason") if isinstance(evidence, dict) else None
    deferred = any(isinstance(reason, str) and reason.strip() for reason in (deferred_reason, evidence_reason))
    if signal is not None and not deferred and not _has_measurements(evidence):
        advisories.append(
            {
                "rule_id": DECISION_PERF_CHECK.rule_id,
                "tier": "S",
                "check_id": DECISION_PERF_CHECK.check_id,
                "message": "Record baseline and after measurements or a deferred_measurement_reason.",
                "matched_signal": signal,
            }
        )
    return advisories


def lint_decision(payload: DecisionPayload | Mapping[str, object]) -> list[dict]:
    """Check policy signals and require comparable numeric evidence for performance decisions."""
    decision = payload if isinstance(payload, DecisionPayload) else DecisionPayload.model_validate(payload)
    return _lint_decision(decision.key, decision.rationale, decision.evidence, decision.deferred_measurement_reason)


def lint_decision_text(decision: str, rationale: str = "") -> list[dict]:
    """Check a text-only decision, taking labeled measurements from the supplied text."""
    return _lint_decision(decision, rationale, [decision, rationale])
