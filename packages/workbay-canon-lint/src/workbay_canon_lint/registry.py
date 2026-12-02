"""Bind executable checks to the published Canon rows they implement."""

from dataclasses import dataclass


@dataclass(frozen=True, slots=True)
class CheckSpec:
    check_id: str
    check_version: str
    adapter_id: str
    rule_id: str
    row_sha256: str


# Shared bindings target the exact UTF-8 rows in Canon v0.27.1 (manifest 92ddf97e06070ced).
_RES_02 = "25dda067e50d99d2b3bb314923015accb410473713da7220b7504bfe6488c9cc"
_FM_02 = "2d02c33b012e525fa4b13066d78cd7580ee5b90e5a990a45486382a594d7a59a"
# [PERF-06] Measure, don't guess (perf). A Philosophy of Software Design, ch. 20.
_PERF_06 = "5408e37dd383b3370bfd84f25ca44f148862efa188a893e0847f9a8c9b6ed568"
DECISION_PERF_CHECK = CheckSpec("decision.unmeasured-perf-claim", "1", "decision", "PERF-06", _PERF_06)

CHECKS = (
    CheckSpec(
        "python.requests-timeout",
        "2",
        "python-ast",
        "RES-02",
        _RES_02,
    ),
    CheckSpec(
        "python.silent-except",
        "1",
        "python-ast",
        "AGT-10",
        "2871530f9a8965e11d8584bce066f7e5f9c695f928c56d553377f50381ff881e",
    ),
    CheckSpec(
        "markdown.finished-scaffold",
        "1",
        "markdown-plan",
        "WRIT-42",
        "3966c43b60a97b1da4e431c64d5e569e6c5dea53b7db988a83f5876a9669beab",
    ),
    CheckSpec("python.subprocess-timeout", "1", "python-ast", "RES-02", _RES_02),
    CheckSpec("skill.budget-overflow", "1", "skill-yaml", "FM-02", _FM_02),
    CheckSpec("skill.missing-negative-trigger", "1", "skill-yaml", "FM-02", _FM_02),
    CheckSpec(
        "skill.stale-backend-ref",
        "1",
        "skill-yaml",
        "SERVE-03",
        "f899f3340e62786a03151404562d69a4a7b6c76665f1fd11a7c52d20e72f08c7",
    ),
    CheckSpec(
        "lean.no-sorry-or-axiom",
        "1",
        "formal-hygiene",
        "TEST-15",
        "870cd91cfb055b84c2d9bd164bc7bac4b0d51a3663a2b89c907d00b9bdf1eb3d",
    ),
    CheckSpec(
        "formal.sync-commit-missing",
        "1",
        "formal-hygiene",
        "OBS-08",
        "31b69be97983e08cf5d5a433ad245fffe0229cb437e5bd5943342480810d8633",
    ),
    CheckSpec(
        "docs.valid-canon-ids",
        "1",
        "canon-citations",
        "AGT-02",
        "c56d879691429f42c5131685652c9ee8c9df96d95ca9b4488a8fb529d6f69c48",
    ),
    CheckSpec(
        "python.no-trust-remote-code",
        "1",
        "ml-weights",
        "SEC-09",
        "14aa89b0050cfab722f492eae4289ae82ca76f2eb669d386e2c13f3a97e81f48",
    ),
    CheckSpec(
        "python.unsafe-torch-load",
        "1",
        "ml-weights",
        "SECD-05",
        "124d8100aa9d19a8b76115b010262eff40206a3f95c547b4b171785e282f5c29",
    ),
    CheckSpec("python.unbenchmarked-runtime-knob", "1", "python-ast", "PERF-06", _PERF_06),
    CheckSpec("markdown.unmeasured-perf-claim", "1", "markdown-plan", "PERF-06", _PERF_06),
    DECISION_PERF_CHECK,
)
