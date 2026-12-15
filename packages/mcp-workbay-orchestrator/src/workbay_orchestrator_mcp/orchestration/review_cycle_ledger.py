"""Durable D3A reservations; this helper does not enforce live dispatch paths.

Consumer contract: trusted runtime supplies ONE absolute authority path, calls
activate once at rollout, reserve before spawn, and settle with the actual D2
outcome and already-classified canonical blocking IDs/fingerprints after harvest.
Only ``reserved`` permits dispatch. Replay returns the stored decision; consumers
must reconcile the same job, never spawn it twice. Pending attempts never expire.

D3B must bind TrustedPolicy to config SSOT and a verified published-canon manifest
and rule index, canonicalize logical subjects across branch renames, emit loud
proposal decisions, enforce returned routes/scope, and cover common submit|build
plus run_offload_pass exactly once. No caller threshold arguments are accepted.
Proposal files are JSON: rule_ids: nonempty list[str], change_from_previous:
nonempty str. Their bytes, digest, pin and correction are retained. Effective
infrastructure stops leave the correction and refunded grant available for
retry, including when the next round shifts. Runtime alone asserts Claude
exhaustion at construction; this module never chooses a fallback.

Kinds: ``implement`` (source), ``gate`` (merge judgment) and ``analysis``, a
read-only classification/diagnosis role whose native consumer must refuse any
source or HEAD change. Analysis charges its own kind and never touches the
subject's fix, gate or repeated state. Only a usable operator grant can
clear a stored terminal flag, for any kind. Analysis is never a source pass or
budget forgiveness. Routes below apply to new rows only; a
replay returns the stored row, so historical ``required_route`` is immutable.

Route policy per kind is either a v1 exact triple ``{backend, model, effort}``
(unchanged semantics) or v2: ``{"mode": "elastic", "allowed_backends": [...],
"default"?: route}`` binds the caller's per-turn ``requested_route`` when its
backend is in the pool (else the default), and ``{"mode": "floor",
"allowed_routes": [...], "default"?: route}`` binds only a listed route. The
bound route is written once on the new row (``route_mode`` marks v2 rows);
replay with a different request is ``review_cycle_reserved_route_immutable``
and ``enforce_route`` holds executed argv to it, so no mid-turn downgrade.
Route refusals never write a row or charge a round. Under ``remote_only`` the
trusted runtime narrows any v2 pool to the registry's off-box backends.
The ``gate`` role is never elastic: every gate route (v1 or floor) must meet
``GATE_ROUTE_FLOOR`` or policy construction fails before ledger I/O.

Pre-activation sources enter only through ``import_legacy_source_history``,
which consumes the A17 verified lineage producer's ``list[dict]`` and keeps
original IDs, routes and charges. Once a subject has source or gate rows, this
ledger is its system of record: it is never rescanned, merged or reset
(DATA-14). An analysis row never joins that migration, so it never proves it.

Historical outcome corrections never rewrite a row. A trusted host producer
appends one idempotent event per dispatch to the append-only ``corrections``
list (``append_outcome_correction``); the original completion, round, route
and settled sequence stay byte-equal. ``effective_outcome_class`` is the one
fold over rows plus events: reserve's charged-row count and the derived
subject ``fixes`` view both read it, so a ledger without corrections behaves
exactly as before (DATA-14 single authority; REF-09 derived, not patched).

Issuance order is native and immutable: every NEW row stores
``issued_sequence`` from the ledger-level ``issuance_sequence`` counter at
reservation. Replay, settlement and correction never change it. Rounds
(reusable charge counts), ``settled_sequence`` (completion order), timestamps
and absent tokens are not issuance proof. Rows written before the counter
existed, and imported legacy rows, stay unproven; no value is fabricated for
them. Decode accepts such ledgers unchanged and fails closed on a malformed,
duplicated or out-of-range issuance value (SECD-05; GRPH-14 lineage).

Bounded convergence (Decision #54217) is an opt-in breaker on
``TrustedPolicy.convergence`` and stays outside ``binding()`` (API-09). A fix
above its approval threshold needs a shrinking blocker set from the two
latest judged gates. Introduced blockers require remediation hunk proof.
Bloat, oscillation, and new escape hatch blockers set the subject's terminal
flag. Only a usable operator grant clears it. Automatic verification
requires a fresh settled fix and can charge one gate per fix. The trusted
round ceiling and optional spend cap apply to both. Analysis always follows
its own approval policy.

D1 and release0173 remain integration prerequisites. No handoff DB/history reads,
model spawning, severity classification, or live infinite-loop enforcement here.
"""

from __future__ import annotations

import copy
import fcntl
import hashlib
import json
import math
import os
import re
import shlex
import tempfile
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
from functools import partial
from pathlib import Path
from typing import Callable, Iterable

from workbay_orchestrator_mcp.orchestration.pass_outcome_class import PassOutcomeClass, classify_pass_outcome

from .review_cycle_grant_policy import select_usable_grant


def _encoded(value: object) -> bytes:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=True).encode()


def _digest(value: bytes) -> str:
    return hashlib.sha256(value).hexdigest()


KINDS = frozenset({"implement", "gate", "analysis"})
LEGACY_PRODUCER = "review_ratchet.verified_legacy_source_history"
_GIT_ID = re.compile(r"[0-9a-f]{40}|[0-9a-f]{64}")
_SHA256 = re.compile(r"[0-9a-f]{64}")
_SEMVER_NUMBER = r"(?:0|[1-9][0-9]*)"
_SEMVER_PRERELEASE_ID = rf"(?:{_SEMVER_NUMBER}|[0-9]*[a-zA-Z-][0-9a-zA-Z-]*)"
_SEMVER = re.compile(
    rf"(?P<core>{_SEMVER_NUMBER}(?:\.{_SEMVER_NUMBER}){{2}})"
    rf"(?:-(?P<prerelease>{_SEMVER_PRERELEASE_ID}(?:\.{_SEMVER_PRERELEASE_ID})*))?"
    r"(?:\+[0-9a-zA-Z-]+(?:\.[0-9a-zA-Z-]+)*)?"
)


def _semver_precedence(version: object) -> tuple | None:
    match = _SEMVER.fullmatch(version) if isinstance(version, str) else None
    if match is None:
        return None
    # Valid numeric identifiers have no leading zeroes, so length then text
    # gives numeric order. Build metadata is ignored for SemVer precedence.
    core = tuple((len(part), part) for part in match["core"].split("."))
    prerelease = match["prerelease"]
    identifiers = () if prerelease is None else tuple(
        (0, len(part), part) if part.isdigit() else (1, 0, part) for part in prerelease.split(".")
    )
    return core, prerelease is None, identifiers


def read_approvals(ledger_dir: Path) -> list[dict]:
    """Return valid grants with their original-byte digest; never mutate files."""
    records = []
    for path in sorted((ledger_dir / "review_cycle_approvals").glob("*.json")):
        raw = path.read_bytes()
        value = json.loads(raw)
        if (not isinstance(value, dict)
                or set(value) != {"approval_id", "subject_branch", "kind", "round", "reason", "approved_by", "created_at"}
                or not all(isinstance(value[key], str) and value[key].strip()
                           for key in ("approval_id", "subject_branch", "reason", "approved_by", "created_at"))
                or value["approval_id"] != path.stem
                or not isinstance(value["kind"], str) or value["kind"] not in KINDS
                or type(value["round"]) is not int or value["round"] < 1):
            raise ValueError("review_cycle_approval_invalid")
        if datetime.fromisoformat(value["created_at"]).tzinfo is None:
            raise ValueError("review_cycle_approval_timestamp_invalid")
        records.append({**value, "sha256": hashlib.sha256(raw).hexdigest()})
    return records


def _legacy_order(source: object, subject_branch: str) -> tuple | None:
    """Verified order key of one actual charged source record, else None.

    The record is the producer's evidence, not a request: the ordinal is
    derived from this order, so a supplied ``round`` is refused. A pending,
    refunded or uncharged call is not settled source history.
    """
    if not isinstance(source, dict) or "round" in source:
        return None
    route, producer, refusal = source.get("required_route"), source.get("producer"), source.get("refusal_reason")
    if (
        not all(
            isinstance(source.get(key), str) and source[key]
            for key in ("dispatch_id", "pass_id", "task_ref", "lane_id", "outcome", "started_at")
        )
        or source.get("subject_branch") != subject_branch
        or source.get("kind", "implement") != "implement"
        or source.get("charged") is not True
        or not isinstance(route, dict)
        or set(route) != {"model", "effort"}
        or not all(isinstance(value, str) and value for value in route.values())
        or not all(
            isinstance(source.get(key), str) and _GIT_ID.fullmatch(source[key])
            for key in ("source_head", "source_tree")
        )
        or not isinstance(producer, dict)
        or not isinstance(producer.get("provenance"), str)
        or not producer["provenance"]
        or not isinstance(producer.get("provenance_sha256"), str)
        or not _SHA256.fullmatch(producer["provenance_sha256"])
        or not isinstance(producer.get("dispatch_nonce"), str)
        or not producer["dispatch_nonce"]
        or not (refusal is None or isinstance(refusal, str))
        or classify_pass_outcome(source["outcome"], refusal_reason=refusal) != PassOutcomeClass.VERDICT
    ):
        return None
    try:
        started = datetime.fromisoformat(source["started_at"])
    except ValueError:
        return None
    return (started, source["dispatch_id"]) if started.tzinfo is not None else None


def _imported(rows: list[dict]) -> list[dict]:
    return sorted((row for row in rows if row.get("legacy_source")), key=lambda row: row["round"])


def _issued(row: dict) -> int | None:
    """The row's authentic native issuance order, else None (unproven).

    Only a native reservation carries it; decode has already rejected any
    malformed or duplicated value. Imported legacy rows are never proven.
    """
    value = row.get("issued_sequence")
    if row.get("legacy_source") is not None or type(value) is not int or value <= 0:
        return None
    return value


def _validate_issuance(data: dict) -> None:
    """Fail closed on issuance proof that is not unique, positive and counted.

    A ledger without ``issuance_sequence`` predates native issuance; it is
    accepted unchanged only while no row claims an ``issued_sequence``.
    """
    counter = data.get("issuance_sequence")
    if "issuance_sequence" in data and (type(counter) is not int or counter < 0):
        raise _Hold("ledger_issuance_integrity")
    seen = set()
    for row in data["rows"].values():
        if not isinstance(row, dict):
            raise _Hold("ledger_shape")
        if "issued_sequence" not in row:
            continue
        value = row["issued_sequence"]
        if (
            counter is None
            or type(value) is not int
            or not 0 < value <= counter
            or value in seen
            or row.get("legacy_source") is not None
        ):
            raise _Hold("ledger_issuance_integrity")
        seen.add(value)


class ReviewCycleRoutesError(ValueError):
    """Invalid deployment routing; construction must fail before ledger I/O."""


ROUTE_KEYS = frozenset({"backend", "model", "effort"})
ROUTE_MODES = frozenset({"elastic", "floor"})
_ELASTIC_KEYS = frozenset({"mode", "allowed_backends", "default"})
_FLOOR_KEYS = frozenset({"mode", "allowed_routes", "default"})


def _is_route(route: object) -> bool:
    """A concrete v1 triple: exactly backend/model/effort, nonempty strings."""
    return (isinstance(route, dict) and set(route) == ROUTE_KEYS
            and all(isinstance(value, str) and value.strip() for value in route.values()))


def _same_route(left: dict, right: dict) -> bool:
    """Equality under the registry's spellings of one model (opus-5.5 aliases)."""
    from workbay_protocol.reasoning_effort import ModelId  # noqa: PLC0415

    aliases = {ModelId.CLAUDE_OPUS: ModelId.CLAUDE_OPUS_SHORT, ModelId.CLAUDE_OPUS_DOTTED: ModelId.CLAUDE_OPUS_SHORT}
    return (left["backend"] == right["backend"] and left["effort"] == right["effort"]
            and aliases.get(left["model"], left["model"]) == aliases.get(right["model"], right["model"]))


#: Backends whose CLI encodes effort in the published model slug (no effort flag).
SLUG_EFFORT_BACKENDS = frozenset({"cursor-remote", "cursor-cli"})
ROUTE_EFFORT_UNPROVABLE = "review_cycle_route_effort_unprovable"
ROUTE_MODEL_QUARANTINED = "review_cycle_route_model_quarantined"


def published_slug_effort(slug: object) -> str | None:
    """The concrete effort a Cursor slug encodes, by EXACT published membership.

    The slug (including any ``-fast`` tail) must itself be a value of the
    published variant table; a stem match never proves an unpublished twin
    (``cursor-grok-4.6-xhigh-fast`` is not ``cursor-grok-4.6-xhigh``).
    Canon v0.31.1 TEST-15.
    """
    from workbay_protocol.reasoning_effort import CONCRETE_EFFORTS  # noqa: PLC0415

    from .cursor_lane_config import CURSOR_EFFORT_VARIANTS  # noqa: PLC0415

    if not isinstance(slug, str) or not slug:
        return None
    for efforts in CURSOR_EFFORT_VARIANTS.values():
        for effort, variants in efforts.items():
            if slug in variants.values():
                return effort if effort in CONCRETE_EFFORTS else None
    return None


def canonical_route(route: dict) -> dict:
    """The concrete route a backend will actually execute for ``route``.

    Flag-effort backends are unchanged. A slug-effort backend executes the
    published slug for (model, effort) — exactly what
    ``build_agent_spec("cursor-remote", ...)`` resolves — and the effort that
    slug encodes; a request the published table cannot honour exactly is
    unprovable and refused (never silently re-bound to another effort).
    """
    route = dict(route)
    if route["backend"] not in SLUG_EFFORT_BACKENDS:
        return route
    from .cursor_lane_config import resolve_cursor_model  # noqa: PLC0415

    slug, encoded, downgrade = resolve_cursor_model(route["model"], route["effort"])
    if downgrade is not None or encoded != route["effort"] or published_slug_effort(slug) != encoded:
        raise ValueError(ROUTE_EFFORT_UNPROVABLE)
    return dict(backend=route["backend"], model=slug, effort=encoded)


def model_quarantined(model: object) -> bool:
    """The shared grok-build family quarantine (one pattern with the provider SSOT)."""
    from .provider_catalogue_ssot import GROK_BUILD_FAMILY  # noqa: PLC0415

    return isinstance(model, str) and GROK_BUILD_FAMILY.search(model) is not None


def _canonical_or_self(route: dict) -> dict:
    try:
        return canonical_route(route)
    except (ValueError, KeyError, TypeError):
        return route


def _same_bound_route(requested: dict, bound: object) -> bool:
    """Replay comparison at the v2 binding boundary.

    A historical row keeps whatever route it bound; the request matches it
    verbatim or after the same Cursor canonicalization the binding applies.
    """
    if not _is_route(bound):
        return False
    return _same_route(requested, bound) or _same_route(_canonical_or_self(requested), _canonical_or_self(bound))


def _validated_route_policy(policy: object) -> None:
    """Validate one kind's route: a v1 exact triple, or an elastic/floor v2 policy.

    v2 policies are additive (backward compatible): a v1 singleton keeps its
    exact semantics byte for byte. ``elastic`` admits any concrete route on an
    allowed backend per turn; ``floor`` admits only listed routes. Any default
    must itself be admissible, so the fallback can never widen the pool.
    """
    if _is_route(policy):
        return
    if not isinstance(policy, dict) or policy.get("mode") not in ROUTE_MODES:
        raise ReviewCycleRoutesError("review_cycle_routes_invalid_route")
    if policy["mode"] == "elastic":
        backends = policy.get("allowed_backends")
        if (set(policy) - _ELASTIC_KEYS or not isinstance(backends, list) or not backends
                or not all(isinstance(item, str) and item.strip() and item == item.strip() for item in backends)
                or len(set(backends)) != len(backends)):
            raise ReviewCycleRoutesError("review_cycle_routes_invalid_route")
        default = policy.get("default")
        if "default" in policy and (not _is_route(default) or default["backend"] not in backends
                                    or not _canonical_effort(default["effort"])):
            raise ReviewCycleRoutesError("review_cycle_routes_invalid_route")
        return
    allowed = policy.get("allowed_routes")
    if (set(policy) - _FLOOR_KEYS or not isinstance(allowed, list) or not allowed
            or not all(_is_route(route) and _canonical_effort(route["effort"]) for route in allowed)
            or any(_same_route(a, b) for i, a in enumerate(allowed) for b in allowed[i + 1:])):
        raise ReviewCycleRoutesError("review_cycle_routes_invalid_route")
    if "default" in policy and not (_is_route(policy["default"])
                                    and any(_same_route(policy["default"], route) for route in allowed)):
        raise ReviewCycleRoutesError("review_cycle_routes_invalid_route")


def _canonical_effort(effort: object) -> bool:
    from workbay_protocol.reasoning_effort import CONCRETE_EFFORTS  # noqa: PLC0415

    return isinstance(effort, str) and effort in CONCRETE_EFFORTS


#: The approved merge-gate floor: model -> (minimum concrete effort, backends
#: that execute it). A gate route meets the floor only on a listed backend at
#: or above the minimum effort (Canon v0.31.1 ARCH-13: the gate role, not the
#: file shape, decides admission). ``claude-opus-5-5-high`` is admitted only on
#: ``agy-remote`` by policies that explicitly enable it. The committed policy
#: still binds ``allowed_routes[0]`` for unrequested gates.
GATE_ROUTE_FLOOR: dict[str, tuple[str, frozenset[str]]] = {
    "claude-fable-5-2": ("high", frozenset({"claude-remote"})),
    "gpt-6.2-astra": ("xhigh", frozenset({"codex-remote"})),
    "gpt-6.3-astra": ("high", frozenset({"codex-remote"})),
    "claude-opus-5-5-high": ("high", frozenset({"agy-remote"})),
}


def meets_gate_floor(route: dict) -> bool:
    """Whether a concrete route meets the approved merge-gate floor."""
    from workbay_protocol.reasoning_effort import CODEX_REASONING_EFFORTS  # noqa: PLC0415

    floor = GATE_ROUTE_FLOOR.get(route.get("model"))
    if floor is None or route.get("backend") not in floor[1] or route.get("effort") not in CODEX_REASONING_EFFORTS:
        return False
    return CODEX_REASONING_EFFORTS.index(route["effort"]) >= CODEX_REASONING_EFFORTS.index(floor[0])


def _validated_gate_policy(policy: dict) -> None:
    """The gate role is never elastic and every route it can bind meets the floor.

    Applies to v1 singletons and v2 floor policies alike, from the committed
    file or a ``WORKBAY_REVIEW_CYCLE_ROUTES`` override, before any ledger I/O.
    Stored rows are never re-validated, so historical reservations still read.
    """
    if _is_route(policy):
        candidates = [policy]
    elif policy.get("mode") == "floor":
        candidates = [*policy["allowed_routes"], *([policy["default"]] if "default" in policy else [])]
    else:
        raise ReviewCycleRoutesError("review_cycle_routes_gate_elastic_refused")
    if not all(meets_gate_floor(route) for route in candidates):
        raise ReviewCycleRoutesError("review_cycle_routes_gate_below_floor")


def _validated_routes(routes: object) -> dict[str, dict]:
    if not isinstance(routes, dict) or set(routes) - KINDS:
        raise ReviewCycleRoutesError("review_cycle_routes_invalid_kinds")
    for role, entry in routes.items():
        _validated_route_policy(entry)
        if role == "gate":
            _validated_gate_policy(entry)
    return copy.deepcopy(routes)


def _validated_thresholds(thresholds: object) -> dict[str, int]:
    if (not isinstance(thresholds, dict) or set(thresholds) - KINDS
            or any(type(value) is not int or value < 1 for value in thresholds.values())):
        raise ReviewCycleRoutesError("review_cycle_approval_thresholds_invalid")
    return dict(thresholds)


CONVERGENCE_SCHEMA = "workbay/review-cycle-convergence@1"
CONVERGENCE_ADMIT = "admit_auto"
CONVERGENCE_TRIP = "trip"
#: Trips that set the subject's ``terminal`` flag (Decision #54217).
CONVERGENCE_TERMINAL_REASONS = frozenset({"non_shrinking_bloat", "oscillating", "escape_hatch_new_blocker"})


def _finite_number(value: object) -> bool:
    try:
        return type(value) in (int, float) and math.isfinite(value)
    except OverflowError:
        return False


def _valid_spend(value: object) -> bool:
    return _finite_number(value) and value >= 0


@dataclass(frozen=True)
class ConvergencePolicy:
    """Trusted bounds for the convergence breaker, never read from a request.

    ``round_ceiling`` is the highest round number the breaker may admit.
    ``spend_cap_usd`` (optional) is the subject's cumulative spend at or beyond
    which no further round is auto-admitted.
    """

    round_ceiling: int
    spend_cap_usd: float | None = None

    def __post_init__(self):
        if type(self.round_ceiling) is not int or self.round_ceiling < 1:
            raise ValueError("review_cycle_convergence_round_ceiling_invalid")
        if self.spend_cap_usd is not None and not (_finite_number(self.spend_cap_usd) and self.spend_cap_usd > 0):
            raise ValueError("review_cycle_convergence_spend_cap_invalid")


def _fingerprint_set(values: object) -> frozenset[str] | None:
    if isinstance(values, (str, bytes)) or not isinstance(values, Iterable):
        return None
    items = list(values)
    if not all(isinstance(item, str) and item for item in items):
        return None
    return frozenset(items)


def _convergence_bound_reason(
    round_number: int, policy: ConvergencePolicy, spend_usd: object, prior_spend_usd: float | None,
) -> str | None:
    if type(round_number) is not int or round_number > policy.round_ceiling:
        return "ceiling_reached"
    if not _valid_spend(spend_usd):
        return "invalid_spend_usd" if spend_usd is not None or policy.spend_cap_usd is not None else None
    if prior_spend_usd is not None and spend_usd < prior_spend_usd:
        return "spend_usd_regressed"
    if policy.spend_cap_usd is not None and spend_usd >= policy.spend_cap_usd:
        return "spend_cap_exceeded"
    return None


def evaluate_convergence_progress(
    previous: Iterable[str],
    current: Iterable[str],
    *,
    round_number: int,
    policy: ConvergencePolicy,
    spend_usd: object = None,
    comparable: bool = True,
    earlier: Iterable[str] = (),
    prior_spend_usd: float | None = None,
    in_remediation_hunk: Iterable[str] = (),
    escape_hatch: Iterable[str] = (),
    unanchored: Iterable[str] = (),
) -> dict:
    """Classify one judged-gate transition ``previous -> current``; pure, no I/O.

    A nonempty shrink may admit a round within the ceiling and spend cap.
    Introduced blockers require hunk proof. Returning blockers, escape hatches,
    and introduced blockers outside the proven shrink trip terminally.
    """
    prev, curr = _fingerprint_set(previous), _fingerprint_set(current)
    in_hunk, esc, unanch = map(_fingerprint_set, (in_remediation_hunk, escape_hatch, unanchored))
    older = _fingerprint_set(earlier) or frozenset()
    record = {
        "schema": CONVERGENCE_SCHEMA,
        "round": round_number,
        "round_ceiling": policy.round_ceiling,
        "spend_usd": spend_usd if _valid_spend(spend_usd) else None,
        "spend_cap_usd": policy.spend_cap_usd,
    }

    def decide(verdict: str, reason: str) -> dict:
        return {**record, "verdict": verdict, "reason": reason,
                "terminal_trip": reason in CONVERGENCE_TERMINAL_REASONS}

    if not comparable or prev is None or curr is None or in_hunk is None or esc is None or unanch is None:
        return decide(CONVERGENCE_TRIP, "stalled")
    introduced = curr - prev
    record.update(previous_count=len(prev), current_count=len(curr),
                  resolved=sorted(prev - curr), introduced=sorted(introduced))
    progress_reason = "strict_progress"
    if introduced:
        eligible_in_hunk = in_hunk - esc - unanch
        record["in_remediation_hunk"] = sorted(introduced & eligible_in_hunk)
        if introduced & older:
            return decide(CONVERGENCE_TRIP, "oscillating")
        if introduced & esc:
            return decide(CONVERGENCE_TRIP, "escape_hatch_new_blocker")
        if len(curr) >= len(prev) or not introduced <= eligible_in_hunk:
            return decide(CONVERGENCE_TRIP, "non_shrinking_bloat")
        progress_reason = "shrinking_in_hunk_progress"
    elif not curr:
        return decide(CONVERGENCE_TRIP, "no_open_blockers")
    elif curr == prev:
        return decide(CONVERGENCE_TRIP, "stalled")

    reason = _convergence_bound_reason(round_number, policy, spend_usd, prior_spend_usd)
    return decide(CONVERGENCE_TRIP, reason) if reason else decide(CONVERGENCE_ADMIT, progress_reason)


@dataclass(frozen=True)
class TrustedPolicy:
    """Construction-only trusted context, never populated from dispatch arguments."""

    canon_version: str
    manifest_digest: str
    rule_ids: frozenset[str]
    dispatch_stop_at: int = 3
    claude_exhausted: bool = False
    routes: dict[str, dict] = field(default_factory=dict)
    approval_thresholds: dict[str, int] = field(default_factory=dict)
    #: Off-box backends admitted under bootstrap ``remote_only``; ``None`` means
    #: the deployment is ``local_ok`` and elastic/floor pools need no narrowing.
    remote_backends: frozenset[str] | None = None
    #: Typed fail-closed hold when the bootstrap manifest that decides the
    #: execution mode could not be read safely. It refuses only new
    #: elastic/floor bindings; replay, recovery and settlement are unaffected.
    execution_mode_hold: str | None = None
    #: Opt-in bounded convergence breaker (Decision #54217). Like routes it is
    #: prospective deployment state: it never enters ``binding()``.
    convergence: ConvergencePolicy | None = None

    def __post_init__(self):
        object.__setattr__(self, "rule_ids", frozenset(self.rule_ids))
        if not self.canon_version or not self.manifest_digest or not self.rule_ids:
            raise ValueError("verified canon pin/index required")
        if type(self.dispatch_stop_at) is not int or self.dispatch_stop_at < 1:
            raise ValueError("dispatch_stop_at must be at least one")
        if not all(isinstance(rule, str) and rule for rule in self.rule_ids):
            raise ValueError("invalid trusted rule index")
        object.__setattr__(self, "routes", _validated_routes(self.routes))
        object.__setattr__(self, "approval_thresholds", _validated_thresholds(self.approval_thresholds))
        if self.remote_backends is not None:
            object.__setattr__(self, "remote_backends", frozenset(self.remote_backends))
        if self.convergence is not None and not isinstance(self.convergence, ConvergencePolicy):
            raise ValueError("review_cycle_convergence_policy_invalid")

    def threshold(self, kind: str) -> int:
        return self.approval_thresholds.get(kind, self.dispatch_stop_at if kind == "implement" else 3)

    def binding(self) -> dict:
        value = asdict(self)
        value["rule_ids"] = sorted(self.rule_ids)
        # Availability can change between restarts; it is captured on each row.
        value.pop("claude_exhausted")
        # Deployment routing also changes prospectively; historical rows retain it.
        value.pop("routes")
        value.pop("approval_thresholds")
        # Execution mode is deployment state, like routes: prospective only.
        value.pop("remote_backends")
        value.pop("execution_mode_hold")
        # The breaker bounds future admissions only; stored pins stay byte-equal.
        value.pop("convergence")
        return value

    def accepts_binding(self, stored: object) -> bool:
        """Accept the trusted binding or a compatible persisted Canon pin."""
        current = self.binding()
        if (
            not isinstance(stored, dict)
            or stored.keys() != current.keys()
            or type(stored["dispatch_stop_at"]) is not int
            or stored["dispatch_stop_at"] != self.dispatch_stop_at
        ):
            return False
        if stored == current:
            return True

        digest, rules = stored["manifest_digest"], stored["rule_ids"]
        if (
            not isinstance(digest, str)
            or not _SHA256.fullmatch(digest.lower())
            or not isinstance(rules, list)
            or not rules
            or not all(isinstance(rule, str) and rule in self.rule_ids for rule in rules)
            or len(set(rules)) != len(rules)
        ):
            return False
        stored_version = _semver_precedence(stored["canon_version"])
        current_version = _semver_precedence(self.canon_version)
        return stored_version is not None and current_version is not None and stored_version <= current_version


@dataclass(frozen=True)
class LedgerDecision:
    """Typed result; a hold/stop must never be treated as permission to spawn."""

    status: str
    reason: str = ""
    row: dict | None = None


PROVIDER_REFUSAL_FREE_ATTEMPTS = 3


@dataclass(frozen=True)
class SettlementDecision(LedgerDecision):
    """A completed round exposes its charge and any bounded provider exception."""

    round_charged: bool = True
    provider_refusal: dict | None = None


def _settled_decision(status: str, reason: str, row: dict) -> SettlementDecision:
    return SettlementDecision(status, reason, copy.deepcopy(row),
                              row["outcome_class"] != PassOutcomeClass.INFRA_STOP.value,
                              copy.deepcopy(row.get("provider_refusal")))


def _provider_refusal_attempt(data: dict, subject: str, kind: str) -> int:
    """Derive the streak from the same durable rows under the charge lock.

    Canon v0.26.2 [FM-08] **Agent loops must be bounded** (AI Engineering).
    Settlement order, rather than reservation order, defines consecutive.
    Any VERDICT for this subject/kind resets the streak, including an error.
    """
    rows = sorted((row for row in data["rows"].values()
                   if row["subject_branch"] == subject and row["kind"] == kind
                   and row.get("settled_sequence") is not None),
                  key=lambda row: row["settled_sequence"], reverse=True)
    count = 0
    for row in rows:
        if effective_outcome_class(data, row) == PassOutcomeClass.VERDICT.value:
            break
        if (row["outcome_class"] == PassOutcomeClass.INFRA_STOP.value
                and row["completion"].get("refusal_reason") == "provider_model_refused"):
            count += 1
    return count + 1


class _Hold(Exception):
    pass


class _Unchanged(_Hold):
    """Typed transaction result that must not write (replay, stale, refusal)."""

    def __init__(self, decision: LedgerDecision):
        super().__init__(decision.reason or decision.status)
        self.decision = decision


CORRECTION_SCHEMA = "workbay/review-cycle-outcome-correction@1"
_ORIGINAL_FIELDS = ("completion", "outcome_class", "round", "required_route", "settled_sequence", "settlement_status")


def _row_digest(row: dict) -> str:
    return _digest(_encoded(row))


def _correction_id(dispatch_id: str, row_sha256: str, observation_sha256: str) -> str:
    return _digest(
        _encoded({"dispatch_id": dispatch_id, "row_sha256": row_sha256, "observation_sha256": observation_sha256})
    )


def _valid_correction(event: object, row: dict) -> bool:
    """An event forgives only the exact, unmodified VERDICT implement row it snapshots."""
    if not isinstance(event, dict) or not isinstance(event.get("original"), dict):
        return False
    original = event["original"]
    digest = _row_digest(row)
    return (
        event.get("schema") == CORRECTION_SCHEMA
        and event.get("effective_outcome_class") == PassOutcomeClass.INFRA_STOP.value
        and (event.get("dispatch_id"), event.get("subject_branch"), event.get("kind"))
        == (row["dispatch_id"], row["subject_branch"], "implement")
        and row["kind"] == "implement"
        and row["outcome_class"] == PassOutcomeClass.VERDICT.value
        and original.get("row_sha256") == digest
        and all(original.get(key) == row.get(key) for key in _ORIGINAL_FIELDS)
        and event.get("producer") == "review_cycle_reconciliation.verified_refusal"
        and event.get("observation_sha256") == _digest(_encoded(event.get("observation")))
        and event.get("correction_id") == _correction_id(row["dispatch_id"], digest, event["observation_sha256"])
    )


HOLDER_RELEASE_SCHEMA = "workbay/review-cycle-holder-release@1"
_HOLDER_RELEASE_CHECKS = (
    "lane_terminal", "branch_absent", "head_on_integration", "receipt_sha256_matches", "unproven_record"
)


def _valid_holder_release(event: object, data: dict) -> bool:
    """The ledger event is a link to exact rows and observations, not a new receipt."""
    if not isinstance(event, dict) or event.get("schema") != HOLDER_RELEASE_SCHEMA:
        return False
    ids, digests, observations = (event.get(key) for key in ("dispatch_ids", "receipt_sha256s", "preconditions"))
    if (not isinstance(ids, list) or not ids or not all(isinstance(item, str) and item for item in ids)
            or ids != sorted(set(ids)) or not isinstance(digests, dict) or set(digests) != set(ids)
            or not all(isinstance(value, str) and _SHA256.fullmatch(value) for value in digests.values())
            or not isinstance(observations, dict) or set(observations) != set(ids)
            or type(event.get("operator_decision_id")) is not int or event["operator_decision_id"] <= 0
            or type(event.get("recorded_sequence")) is not int
            or not 0 < event["recorded_sequence"] <= data.get("sequence", -1)):
        return False
    for dispatch_id in ids:
        row = data["rows"].get(dispatch_id)
        observed = observations[dispatch_id]
        if (not isinstance(row, dict) or not isinstance(observed, dict)
                or row.get("dispatch_id") != dispatch_id or row.get("decision") != "reserved"
                or row.get("kind") not in {"implement", "gate"}
                or row.get("subject_branch") != observed.get("subject_branch")
                or any(observed.get(key) is not True for key in _HOLDER_RELEASE_CHECKS)
                or not all(isinstance(observed.get(key), str) and observed[key] for key in (
                    "task_ref", "lane_id", "source_branch", "source_head", "integration_branch", "integration_head"))):
            return False
    return True


def effective_outcome_class(data: dict, row: dict) -> str:
    """The single accounting fold: the stored class unless one valid event corrects it.

    Two events for one dispatch are ambiguous and forgive nothing (SECD-05).
    """
    corrections = data.get("corrections")
    if corrections:
        events = [event for event in corrections if event.get("dispatch_id") == row["dispatch_id"]]
        if len(events) == 1 and _valid_correction(events[0], row):
            return PassOutcomeClass.INFRA_STOP.value
    return row["outcome_class"]


def _subject_fixes(data: dict, subject_branch: str) -> int:
    """Completed source fixes, exactly the rows settle/import charge as a fix."""
    return sum(
        1
        for row in data["rows"].values()
        if row["subject_branch"] == subject_branch
        and row["kind"] == "implement"
        and row["decision"] == "reserved"
        and row["completion"] is not None
        and effective_outcome_class(data, row) == PassOutcomeClass.VERDICT.value
    )


def _required_route(policy: TrustedPolicy, kind: str, number: int) -> dict | None:
    """The route a new row binds when the caller requests none (v1 route or v2 default)."""
    spec = policy.routes.get(kind)
    if spec is None or _is_route(spec):
        return copy.deepcopy(spec)
    if spec["mode"] == "floor":
        return copy.deepcopy(spec.get("default") or spec["allowed_routes"][0])
    return copy.deepcopy(spec.get("default"))


def _provider_admits_effort(backend: str, effort: str) -> bool:
    """The provider SSOT's concrete effort grammar; backends it does not cover
    (an operator's local pool member) are bounded by the canonical set only."""
    from workbay_orchestrator_mcp.orchestration.provider_catalogue_ssot import (  # noqa: PLC0415
        PROVIDER_SPECS,
        admits_effort,
    )

    return backend not in PROVIDER_SPECS or admits_effort(backend, effort)


def _route_refusal(reason: str, detail: dict) -> _Unchanged:
    """A route refusal is a typed hold that never writes a row or charges a round."""
    return _Unchanged(LedgerDecision("ledger_hold", reason, detail))


def _bind_route(policy: TrustedPolicy, kind: str, number: int, requested: dict | None) -> tuple[dict | None, str | None]:
    """Resolve the immutable ``required_route`` for one new turn, failing closed.

    A v1 singleton (and an unconfigured kind) keeps its exact historical
    behaviour: the configured route binds and the request is ignored here, so
    ``enforce_route`` remains the only v1 check. ``elastic`` binds the caller's
    concrete route when its backend is in the pool, otherwise the configured
    default; ``floor`` binds only a listed route. Under ``remote_only`` a
    backend outside the admitted off-box set is refused for either mode.
    """
    spec = policy.routes.get(kind)
    if spec is None or _is_route(spec):
        return _required_route(policy, kind, number), None
    mode = spec["mode"]
    if policy.execution_mode_hold is not None:
        # The execution mode decides pool narrowing; unknown mode binds nothing.
        raise _route_refusal(policy.execution_mode_hold, {"kind": kind, "mode": mode})
    route = copy.deepcopy(requested) if requested is not None else _required_route(policy, kind, number)
    detail = {"kind": kind, "mode": mode, "requested_route": copy.deepcopy(requested)}
    if route is None:
        raise _route_refusal("review_cycle_route_request_required", detail)
    if not _canonical_effort(route["effort"]) or not _provider_admits_effort(route["backend"], route["effort"]):
        raise _route_refusal("review_cycle_route_effort_invalid", detail)
    if model_quarantined(route["model"]):
        # SECD-03: the grok-build family never binds, requested or default.
        raise _route_refusal(ROUTE_MODEL_QUARANTINED, detail)
    try:
        # ARCH-13: explicit requests and policy defaults bind the same
        # concrete route the backend's spec builder will execute.
        route = canonical_route(route)
    except ValueError:
        raise _route_refusal(ROUTE_EFFORT_UNPROVABLE, detail) from None
    if mode == "elastic" and route["backend"] not in spec["allowed_backends"]:
        raise _route_refusal("review_cycle_route_backend_outside_pool",
                             {**detail, "allowed_backends": list(spec["allowed_backends"])})
    if mode == "floor" and not any(_same_bound_route(route, allowed) for allowed in spec["allowed_routes"]):
        raise _route_refusal("review_cycle_route_below_floor",
                             {**detail, "allowed_routes": copy.deepcopy(spec["allowed_routes"])})
    if policy.remote_backends is not None and route["backend"] not in policy.remote_backends:
        raise _route_refusal("review_cycle_route_remote_required",
                             {**detail, "admitted_remote_backends": sorted(policy.remote_backends)})
    return route, mode


def subject_accounting(data: dict, subject_branch: str, policy: TrustedPolicy) -> dict:
    """Read-only view of what the fold implies for the subject's next reservation."""
    rows = [row for row in data["rows"].values() if row["subject_branch"] == subject_branch]
    charged = {
        kind: sum(1 for row in rows if row["kind"] == kind and _charged(data, row))
        for kind in sorted(KINDS)
    }
    state = data["subjects"].get(subject_branch) or {}
    number = charged["implement"] + 1
    threshold = policy.threshold("implement")
    fixes = _subject_fixes(data, subject_branch)
    return {
        "charged_rows": charged,
        "fixes": fixes,
        "fixes_fold": fixes,
        "continuation": state.get("continuation"),
        "repeated": state.get("repeated", False),
        "terminal": state.get("terminal", False),
        "next_implement_round": number,
        # Compatibility names describe the automatic allowance, never a hard cap.
        "max_implement_rounds": threshold,
        "remaining_implement_rounds": max(0, threshold - charged["implement"]),
        "next_implement_refused": bool(state.get("terminal")),
        "next_implement_needs_operator_approval": bool(state.get("terminal")) or number > threshold,
        "approval_thresholds": {kind: policy.threshold(kind) for kind in sorted(KINDS)},
        "operator_approvals": sum(bool(row.get("operator_approval")) for row in rows),
        "operator_approval_counts": {
            kind: sum(bool(row.get("operator_approval")) for row in rows if row["kind"] == kind)
            for kind in sorted(KINDS)
        },
        "next_implement_route": _required_route(policy, "implement", number),
        "next_implement_needs_canon_correction": number >= threshold or bool(state.get("repeated")),
    }


def correction_eligibility(data: dict, dispatch_id: str) -> LedgerDecision:
    """Whether the live ledger may carry a correction for this row; ``eligible`` or typed.

    The whole subject history is checked. A source reserved after the target
    counted its charge. Rounds are reusable charge counts (refunds let a
    dependent reuse or undercut the target's round) and settled_sequence is
    completion order, so neither proves issuance. Only native
    ``issued_sequence`` on BOTH rows proves that a pending same-kind source was
    issued before the target, so it never counted the target's charge and is
    the original, not a dependent. Every other source row still holds, as does
    unsettled work of another kind, later-issued work and any row lacking
    issuance proof (SECD-05; legacy and imported rows by construction). Missing
    order is an uncertainty hold, never evidence of later dependent work. Gate
    and analysis rounds count only their own kind; they must be provably
    settled before the target.
    """
    row = data["rows"].get(dispatch_id)
    if row is None:
        return LedgerDecision("not_applicable", "no_ledger_row")
    if any(event.get("dispatch_id") == dispatch_id for event in data.get("corrections") or ()):
        return LedgerDecision("not_applicable", "correction_already_recorded")
    if row["decision"] != "reserved":
        return LedgerDecision("not_applicable", "dispatch_was_not_reserved")
    if row["kind"] != "implement":
        return LedgerDecision("ledger_hold", "correction_kind_unsupported")
    if row.get("legacy_source") is not None:
        return LedgerDecision("not_applicable", "imported_legacy_source_row")
    if row["completion"] is None:
        return LedgerDecision("not_applicable", "dispatch_pending")
    if row["outcome_class"] != PassOutcomeClass.VERDICT.value:
        return LedgerDecision("not_applicable", "row_not_verdict_charged", {"outcome_class": row["outcome_class"]})
    sequence = row.get("settled_sequence")
    if type(sequence) is not int or type(row.get("round")) is not int:
        return LedgerDecision("ledger_hold", "row_settlement_unordered")
    subject = row["subject_branch"]
    state = data["subjects"].get(subject)
    if not isinstance(state, dict) or state.get("fixes") != _subject_fixes(data, subject):
        return LedgerDecision("ledger_hold", "subject_fixes_fold_mismatch")
    later, unordered = [], []
    issued = _issued(row)
    for other_id, other in sorted(data["rows"].items()):
        if other_id == dispatch_id or other["subject_branch"] != subject:
            continue
        other_sequence = other.get("settled_sequence")
        if other["decision"] == "reserved" and other.get("completion") is None:
            other_issued = _issued(other)
            if other["kind"] == row["kind"] and None not in (issued, other_issued) and other_issued < issued:
                continue  # proven earlier original source: its reservation preceded the target's charge
            if None in (issued, other_issued):
                unordered.append(other_id)  # an old/imported row has no native chronological proof
            else:
                later.append(other_id)  # pending/unsettled work is never forgiven around
        elif other["kind"] == row["kind"]:
            unordered.append(other_id)  # its round may have counted the target; nothing proves otherwise
        elif type(other_sequence) is int:
            if other_sequence > sequence:
                later.append(other_id)
        else:
            unordered.append(other_id)
    if later:
        return LedgerDecision("contradicted", "later_dependent_subject_row", {"dependent_dispatch_ids": later})
    if unordered:
        return LedgerDecision("ledger_hold", "subject_row_order_unprovable", {"dispatch_ids": unordered})
    last_gate = state.get("last_gate")
    if state.get("terminal") or (isinstance(last_gate, dict) and last_gate.get("fixes", 0) >= state["fixes"]):
        return LedgerDecision("contradicted", "gate_state_depends_on_row")
    return LedgerDecision("eligible", "", copy.deepcopy(row))


def _append_correction(
    data: dict,
    observation: dict,
    observation_sha256: str,
    ledger_sha256_before: str,
    producer: str,
    recorded_at: str,
    dispatch_id: str,
) -> dict:
    """Append one event and refresh only the views derived from it; the row is untouched."""
    row = data["rows"][dispatch_id]
    digest = _row_digest(row)
    data["sequence"] += 1
    event = {
        "schema": CORRECTION_SCHEMA,
        "correction_id": _correction_id(dispatch_id, digest, observation_sha256),
        "dispatch_id": dispatch_id,
        "subject_branch": row["subject_branch"],
        "kind": row["kind"],
        "recorded_at": recorded_at,
        "recorded_sequence": data["sequence"],
        "original": {**{key: copy.deepcopy(row.get(key)) for key in _ORIGINAL_FIELDS}, "row_sha256": digest},
        "effective_outcome_class": PassOutcomeClass.INFRA_STOP.value,
        "observation": copy.deepcopy(observation),
        "observation_sha256": observation_sha256,
        "ledger_sha256_before": ledger_sha256_before,
        "producer": producer,
    }
    data.setdefault("corrections", []).append(event)
    state = data["subjects"][row["subject_branch"]]
    state["fixes"] = _subject_fixes(data, row["subject_branch"])
    # Same derived effect as an infra_stop settlement of the continuation.
    if state["continuation"] == dispatch_id:
        state["continuation"] = None
    return event


def correction_effects(data: dict, dispatch_id: str, policy: TrustedPolicy) -> dict:
    """Proposed accounting effect of a correction, simulated on a copy (no writes)."""
    subject = data["rows"][dispatch_id]["subject_branch"]
    after = copy.deepcopy(data)
    _append_correction(
        after, {}, _digest(_encoded({})), "0" * 64, "review_cycle_reconciliation.verified_refusal", "", dispatch_id
    )
    others = sorted(name for name in data["subjects"] if name != subject)
    return {
        "subject_branch": subject,
        "before": subject_accounting(data, subject, policy),
        "after": subject_accounting(after, subject, policy),
        "rows_unchanged": after["rows"] == data["rows"],
        "unrelated_subjects": len(others),
        "unrelated_subjects_unchanged": all(
            after["subjects"][name] == data["subjects"][name]
            and subject_accounting(after, name, policy) == subject_accounting(data, name, policy)
            for name in others
        ),
    }


def _gate_overlap(previous: dict, latest: dict) -> tuple[int, int, bool]:
    """Return intersection, union and whether a mixed-format comparison lost identity."""
    mixed = ("legacy_blocking_fingerprints" in previous) != ("legacy_blocking_fingerprints" in latest)
    key = "legacy_blocking_fingerprints" if mixed else "blocking_fingerprints"
    left, right = (set(row.get(key, row["blocking_fingerprints"])) for row in (previous, latest))
    common = len(left & right)
    union = len(left | right)
    if mixed:
        # BASE kept two independently sorted sets. A shared ID whose text
        # changed cannot establish either a match or a change of file.
        ids = set(previous["blocking_ids"])
        other = set(latest["blocking_ids"])
        shared_ids = len(ids & other)
        union = len(ids | other)
        common = min(common, shared_ids)
        if shared_ids > common and 2 * shared_ids >= union:
            return common, union, True
    return common, union, False


def _judged_gate(data: dict, row: dict) -> bool:
    """A charged gate VERDICT that actually judged blockers (the reserve() filter)."""
    completion = row.get("completion")
    return (
        row["kind"] == "gate"
        and row["decision"] == "reserved"
        and isinstance(completion, dict)
        and completion.get("judgment") != "incomplete"
        and not row.get("provider_refusal")
        and type(row.get("settled_sequence")) is int
        and effective_outcome_class(data, row) == PassOutcomeClass.VERDICT.value
    )


def _charged(data: dict, row: dict) -> bool:
    return row["decision"] == "reserved" and effective_outcome_class(data, row) != PassOutcomeClass.INFRA_STOP.value


def _prior_convergence_spend(rows: list[dict]) -> float | None:
    # Every recorded observation counts, including trips.
    observed = [row["convergence"].get("spend_usd") for row in rows if isinstance(row.get("convergence"), dict)]
    return max((spend for spend in observed if _valid_spend(spend)), default=None)


def _judged_gate_progress(
    gates: list[dict], number: int, policy: ConvergencePolicy, spend_usd: object, prior_spend_usd: float | None,
) -> dict:
    previous, latest = (gate["completion"] for gate in gates[-2:])
    has_legacy = "legacy_blocking_fingerprints" in latest
    earlier = [value for gate in gates[:-2] if ("legacy_blocking_fingerprints" in gate["completion"]) == has_legacy
               for value in gate["completion"]["blocking_fingerprints"]]
    return evaluate_convergence_progress(
        previous["blocking_fingerprints"], latest["blocking_fingerprints"],
        round_number=number, policy=policy, spend_usd=spend_usd, prior_spend_usd=prior_spend_usd,
        comparable=("legacy_blocking_fingerprints" in previous) == has_legacy, earlier=earlier,
        in_remediation_hunk=latest.get("in_remediation_hunk_fingerprints", ()),
        escape_hatch=latest.get("escape_hatch_fingerprints", ()),
        unanchored=latest.get("unanchored_fingerprints", ()),
    )


def _convergence_decision(data: dict, subject: str, number: int, policy: ConvergencePolicy, spend_usd: object) -> dict:
    """Bind the breaker to fresh, unconsumed judged-gate evidence (OPS-70), then classify it.

    The latest charged source round must have settled strictly between the
    two latest judged gates, and the newer gate must have been reserved after
    that settlement (``settlement_watermark``), so a stale or concurrent
    verdict never counts. A pair already used by a charged automatic
    admission is spent; an effective infrastructure stop releases it for the
    same round's retry, exactly as it releases an operator grant.
    """
    rows = [row for row in data["rows"].values() if row["subject_branch"] == subject]
    base = {"schema": CONVERGENCE_SCHEMA, "round": number, "round_ceiling": policy.round_ceiling,
            "spend_usd": None, "spend_cap_usd": policy.spend_cap_usd,
            "gate_dispatch_ids": [], "fix_dispatch_id": None}

    def no_evidence(detail: str) -> dict:
        return {**base, "verdict": CONVERGENCE_TRIP, "reason": "no_new_evidence",
                "evidence_detail": detail, "terminal_trip": False}

    if any(row["kind"] == "gate" and row["decision"] == "reserved"
           and row["outcome_class"] == PassOutcomeClass.PENDING.value for row in rows):
        return no_evidence("gate_judgment_pending")
    gates = sorted((row for row in rows if _judged_gate(data, row)), key=lambda row: row["settled_sequence"])
    if len(gates) < 2:
        return no_evidence("insufficient_judged_gates")
    previous, latest = gates[-2], gates[-1]
    base["gate_dispatch_ids"] = [previous["dispatch_id"], latest["dispatch_id"]]
    sources = [row for row in rows if row["kind"] == "implement" and _charged(data, row)]
    if not sources:
        return no_evidence("no_charged_source_round")
    if any(row["completion"] is None or type(row.get("settled_sequence")) is not int for row in sources):
        return no_evidence("source_round_unsettled")
    fix = max(sources, key=lambda row: row["settled_sequence"])
    base["fix_dispatch_id"] = fix["dispatch_id"]
    if not previous["settled_sequence"] < fix["settled_sequence"] < latest["settled_sequence"]:
        return no_evidence("latest_source_round_not_judged")
    watermark = latest.get("settlement_watermark")
    if type(watermark) is not int or watermark < fix["settled_sequence"]:
        return no_evidence("gate_reserved_before_source_settled")
    if any(row["convergence"].get("verdict") == CONVERGENCE_ADMIT
           and row["convergence"].get("gate_dispatch_ids") == base["gate_dispatch_ids"]
           and _charged(data, row) for row in rows if isinstance(row.get("convergence"), dict)):
        return no_evidence("gate_pair_consumed")
    decision = _judged_gate_progress(gates, number, policy, spend_usd, _prior_convergence_spend(rows))
    return {**decision, "gate_dispatch_ids": base["gate_dispatch_ids"], "fix_dispatch_id": fix["dispatch_id"]}


def _paired_gate_decision(
    data: dict, subject: str, number: int, policy: ConvergencePolicy, spend_usd: object, *, implement_threshold: int,
) -> dict:
    """Bind an automatic verification gate to one fresh, settled fix."""
    rows = [row for row in data["rows"].values() if row["subject_branch"] == subject]
    binding = {"fix_dispatch_id": None, "gate_dispatch_ids": []}
    record = {"schema": CONVERGENCE_SCHEMA, "round": number, "round_ceiling": policy.round_ceiling,
              "spend_usd": None, "spend_cap_usd": policy.spend_cap_usd}

    def no_evidence(detail: str) -> dict:
        return {**record, **binding, "verdict": CONVERGENCE_TRIP, "reason": "no_new_evidence",
                "evidence_detail": detail, "terminal_trip": False}

    if any(row["kind"] == "gate" and row["decision"] == "reserved"
           and row["outcome_class"] == PassOutcomeClass.PENDING.value for row in rows):
        return no_evidence("gate_judgment_pending")
    sources = [row for row in rows if row["kind"] == "implement" and _charged(data, row)]
    if not sources:
        return no_evidence("no_charged_source_round")
    if any(row["completion"] is None or type(row.get("settled_sequence")) is not int for row in sources):
        return no_evidence("source_round_unsettled")
    fix = max(sources, key=lambda row: row["settled_sequence"])
    binding["fix_dispatch_id"] = fix["dispatch_id"]
    if effective_outcome_class(data, fix) != PassOutcomeClass.VERDICT.value:
        return no_evidence("source_round_unjudged")
    fix_admitted = (fix.get("convergence") or {}).get("verdict") == CONVERGENCE_ADMIT
    fix_granted = fix.get("operator_approval") is not None
    if not (fix["round"] <= implement_threshold or fix_granted or fix_admitted):
        return no_evidence("source_round_not_admitted")

    charged_gates = [row for row in rows if row["kind"] == "gate" and _charged(data, row)]
    gates = sorted((row for row in charged_gates if _judged_gate(data, row)), key=lambda row: row["settled_sequence"])
    binding["gate_dispatch_ids"] = [gate["dispatch_id"] for gate in gates[-2:]]
    fix_sequence = fix["settled_sequence"]
    for row in charged_gates:
        watermark, sequence = row.get("settlement_watermark"), row.get("settled_sequence")
        convergence = row.get("convergence") or {}
        if ((type(watermark) is int and watermark >= fix_sequence)
                or (row.get("completion") is not None and type(sequence) is int and sequence > fix_sequence)
                or (convergence.get("verdict") == CONVERGENCE_ADMIT
                    and convergence.get("fix_dispatch_id") == fix["dispatch_id"])):
            return no_evidence("fix_already_judged")
    if gates and gates[-1]["settled_sequence"] >= fix_sequence:
        return no_evidence("no_new_fix_since_last_gate")

    prior_spend = _prior_convergence_spend(rows)
    if not fix_admitted and not fix_granted and len(gates) >= 2:
        progress = _judged_gate_progress(gates, number, policy, spend_usd, prior_spend)
        if progress["verdict"] != CONVERGENCE_ADMIT:
            return {**progress, **binding}

    record["spend_usd"] = spend_usd if _valid_spend(spend_usd) else None
    reason = _convergence_bound_reason(number, policy, spend_usd, prior_spend)
    return {**record, **binding, "verdict": CONVERGENCE_TRIP if reason else CONVERGENCE_ADMIT,
            "reason": reason or "paired_verification_gate", "terminal_trip": False}


def _legacy_state_dir(repo: Path) -> Path:
    """The authoritative handoff ``state_dir`` for ``repo``'s legacy history.

    Resolved exactly as custody writes it (``RuntimeConfig.for_repo``): a
    linked lane worktree shares its PRIMARY repository's ``.task-state`` (the
    Git common dir), never a lane-local directory that does not exist. A
    resolver failure is unproven history, so it is a typed hold, never a
    silent zero (Canon v0.31.1 SECD-05).
    """
    try:
        from workbay_handoff_mcp.config import RuntimeConfig

        return Path(RuntimeConfig.for_repo(repo).state_dir)
    except Exception as exc:  # resolver unavailable/refused: fail closed
        raise _Unchanged(LedgerDecision(
            "ledger_hold", "review_cycle_legacy_predecessor_accounting_unavailable",
            {"detail": f"handoff state authority unresolved: {str(exc) or type(exc).__name__}"})) from None


def _authenticated_legacy_predecessor_charges(repo: Path, data: dict, subject_branch: str, kind: str) -> int:
    """Charged legacy predecessor rounds for ``kind``, read against the locked ``data``.

    Once a subject has native rows the legacy import no longer scans, so the
    ratchet's authenticated request-less predecessors are counted here. A repo
    without handoff state, or a checkout whose ratchet has no such reader, has
    none. Any failure reading existing history is a typed hold, never zero:
    damaged or unproven history must not reopen the automatic allowance (SECD-05).
    Only a resolved authoritative (primary-repo) ``state_dir`` that truly does
    not exist on disk means "no predecessors".
    """
    state_dir = _legacy_state_dir(repo)
    if not state_dir.is_dir():
        return 0
    from workbay_orchestrator_mcp.orchestration import review_ratchet

    try:
        reader = getattr(review_ratchet, "authenticated_legacy_predecessor_charges", None)
        if reader is not None:
            extra_map, _ = reader(repo, state_dir, subject_branch, ledger=data)
            value = extra_map.get(kind, 0)
        elif (accounting := getattr(review_ratchet, "effective_subject_accounting", None)) is not None:
            acct = accounting(repo, state_dir, subject_branch)
            value = (acct.get("superseded_conservative_rounds") or {}).get(kind, 0)
        else:
            return 0
        if type(value) is not int or value < 0:
            raise TypeError(f"invalid legacy predecessor charge count: {value!r}")
        return value
    except Exception as exc:  # RatchetRefused included: fail closed
        raise _Unchanged(LedgerDecision(
            "ledger_hold", "review_cycle_legacy_predecessor_accounting_unavailable",
            {"detail": str(exc) or type(exc).__name__})) from None


class ReviewCycleLedger:
    def __init__(self, authority_path: Path, policy: TrustedPolicy, *, repo: Path | None = None):
        self.path = Path(authority_path)
        if not self.path.is_absolute():
            raise ValueError("trusted absolute ledger authority path required")
        self.policy = policy
        self.repo = Path(repo).resolve() if repo is not None else None

    def _approval(self, data: dict, subject: str, kind: str, number: int) -> dict | None:
        return select_usable_grant(
            read_approvals(self.path.parent),
            data["rows"].values(),
            subject=subject,
            kind=kind,
            number=number,
            effective_outcome_fn=partial(effective_outcome_class, data),
            infra_stop_value=PassOutcomeClass.INFRA_STOP.value,
            pending_value=PassOutcomeClass.PENDING.value,
        )

    def _announcement(self, data: dict, subject: str, kind: str, number: int, *, extra_legacy: int = 0,
                      convergence: dict | None = None) -> dict:
        account = subject_accounting(data, subject, self.policy)
        charged_rows = dict(account["charged_rows"])
        # Authenticated legacy predecessors are charged rounds too: the operator
        # command must target the exact round reserve() computed (SECD-05).
        charged_rows[kind] = charged_rows.get(kind, 0) + extra_legacy
        # Direct ledger clients can run from their repo; runtime always supplies
        # the actual repository, including when its authority is shared by worktrees.
        repo = str(self.repo) if self.repo is not None else "."
        command = shlex.join(["python", "-m", "workbay_orchestrator_mcp.orchestration.review_cycle_approval",
                              "grant", "--repo", repo, "--subject", subject, "--kind", kind,
                              "--round", str(number), "--reason", "Operator authorizes this additional round"])
        announcement = dict(subject_branch=subject, kind=kind, round=number, threshold=self.policy.threshold(kind),
                            charged_rows=charged_rows,
                            last_gate_blocking_ids=(data["subjects"][subject]["last_gate"] or {}).get(
                                "blocking_ids", []),
                            operator_command=command)
        if convergence is not None:
            # The operator sees why the breaker refused (or stopped) this round.
            announcement["convergence"] = copy.deepcopy(convergence)
        return announcement

    def _read(self, *, project_corrections: bool = True) -> dict:
        try:
            # Explicit mode check also refuses unreadable files under privileged tests.
            if not self.path.stat().st_mode & 0o444:
                raise _Hold("ledger_unreadable")
            return self._decode(self.path.read_bytes(), project_corrections=project_corrections)
        except (OSError, ValueError, KeyError, TypeError) as exc:
            raise _Hold("ledger_unreadable_or_corrupt") from exc

    def _decode(self, raw: bytes, *, project_corrections: bool = True) -> dict:
        """Verify already-read ledger bytes exactly as ``_read`` does (no I/O)."""
        try:
            envelope = json.loads(raw)
            data = envelope["data"]
            if envelope["sha256"] != _digest(_encoded(data)):
                raise _Hold("ledger_integrity")
            if (
                not isinstance(data, dict)
                or type(data.get("version")) is not int
                or data["version"] != 1
                or not self.policy.accepts_binding(data.get("policy"))
            ):
                raise _Hold("ledger_policy_or_version_mismatch")
            if not isinstance(data["activated_at"], str) or not data["activated_at"]:
                raise _Hold("ledger_activation_invalid")
            if not isinstance(data["rows"], dict) or not isinstance(data["subjects"], dict):
                raise _Hold("ledger_shape")
            _validate_issuance(data)
            corrections = data.get("corrections", [])
            if not isinstance(corrections, list) or not all(isinstance(event, dict) for event in corrections):
                raise _Hold("ledger_shape")
            seen = set()
            for event in corrections:
                dispatch_id = event.get("dispatch_id")
                row = data["rows"].get(dispatch_id)
                if dispatch_id in seen or row is None or not _valid_correction(event, row):
                    raise _Hold("ledger_correction_integrity")
                seen.add(dispatch_id)
            releases = data.get("holder_releases", [])
            if not isinstance(releases, list):
                raise _Hold("ledger_holder_release_integrity")
            released_ids: set[str] = set()
            last_sequence = 0
            for event in releases:
                if not _valid_holder_release(event, data) or released_ids.intersection(event["dispatch_ids"]):
                    raise _Hold("ledger_holder_release_integrity")
                if event["recorded_sequence"] <= last_sequence:
                    raise _Hold("ledger_holder_release_integrity")
                released_ids.update(event["dispatch_ids"])
                last_sequence = event["recorded_sequence"]
            # A release must not rewrite even a stale persisted subject projection.
            # Other consumers retain the normal correction-derived read view.
            if project_corrections:
                for event in corrections:
                    subject = event["subject_branch"]
                    data["subjects"][subject]["fixes"] = _subject_fixes(data, subject)
            return data
        except (ValueError, KeyError, TypeError) as exc:
            raise _Hold("ledger_unreadable_or_corrupt") from exc

    def _write(self, data: dict):
        data["policy"] = self.policy.binding()
        raw = _encoded({"data": data, "sha256": _digest(_encoded(data))})
        # Same-directory replacement, fsync file and directory: no partial JSON.
        with tempfile.NamedTemporaryFile(dir=self.path.parent, prefix=self.path.name + ".", delete=False) as handle:
            temporary = Path(handle.name)
            try:
                handle.write(raw)
                handle.flush()
                os.fsync(handle.fileno())
                os.replace(temporary, self.path)
                directory = os.open(self.path.parent, os.O_RDONLY | os.O_DIRECTORY)
                try:
                    os.fsync(directory)
                finally:
                    os.close(directory)
            finally:
                temporary.unlink(missing_ok=True)

    def _transaction(self, operation: Callable, *, activation: bool = False,
                     project_corrections: bool = True) -> LedgerDecision:
        try:
            # Stable sibling lock inode is never replaced/unlinked. Like worker_lock,
            # use kernel flock LOCK_NB; contention is an immediate typed hold.
            with self.path.with_name(self.path.name + ".lock").open("a+b") as lock:
                try:
                    fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
                except BlockingIOError:
                    return LedgerDecision("ledger_hold", "ledger_busy")
                try:
                    if activation and not self.path.exists():
                        from datetime import datetime, timezone

                        data = {
                            "version": 1,
                            "activated_at": datetime.now(timezone.utc).isoformat(),
                            "rows": {},
                            "subjects": {},
                            "sequence": 0,
                        }
                    else:
                        data = self._read(project_corrections=project_corrections)
                        if activation:
                            # Reopening validates the existing rollout anchor.
                            raise _Unchanged(operation(data))
                    result = operation(data)
                    self._write(data)
                    return result
                finally:
                    fcntl.flock(lock, fcntl.LOCK_UN)
        except _Unchanged as exc:
            return exc.decision
        except _Hold as exc:
            return LedgerDecision(
                "ledger_hold", str(exc), {"required_host_evidence": exc.needed} if hasattr(exc, "needed") else None
            )
        except (OSError, ValueError, KeyError, TypeError) as exc:
            return LedgerDecision("ledger_hold", type(exc).__name__)

    def activate(self) -> LedgerDecision:
        """Explicit rollout anchor; never import lifetime or review_runs counts."""
        return self._transaction(lambda data: LedgerDecision("activated", data["activated_at"]), activation=True)

    @staticmethod
    def _subject(data: dict, subject: str) -> dict:
        return data["subjects"].setdefault(
            subject,
            {
                "fixes": 0,
                "last_gate": None,
                "repeated": False,
                "continuation": None,
                "terminal": False,
            },
        )

    def _proposal(self, path: Path | None, data: dict, rows: list[dict]) -> dict | None:
        if path is None:
            return None
        try:
            raw = Path(path).read_bytes()
            proposal = json.loads(raw)
            rules = proposal["rule_ids"]
            change = proposal["change_from_previous"]
            if (
                not isinstance(rules, list)
                or not rules
                or not all(isinstance(rule, str) and rule in self.policy.rule_ids for rule in rules)
                or not isinstance(change, str)
                or not change.strip()
            ):
                return None
            correction = " ".join(change.casefold().split())
            if any(row.get("proposal", {}).get("correction") == correction
                   and effective_outcome_class(data, row) != PassOutcomeClass.INFRA_STOP.value
                   for row in rows):
                return None
            return {
                "path": str(path),
                "sha256": _digest(raw),
                "evidence": raw.decode(),
                "rule_ids": sorted(set(rules)),
                "correction": correction,
                "canon_version": self.policy.canon_version,
                "manifest_digest": self.policy.manifest_digest,
            }
        except (OSError, ValueError, KeyError, TypeError, UnicodeError):
            return None

    def reserve(
        self, dispatch_id: str, subject_branch: str, kind: str, *, canon_proposal_path: Path | None = None,
        requested_route: dict | None = None,
        extra_charged_rounds: int | None = None,
        spend_usd: float | Callable[[dict], float | None] | None = None,
        _verify_close: Callable[[dict], None] | None = None,
    ) -> LedgerDecision:
        """Reserve before spawn, checking the allowance and repeated gate state.

        ``requested_route`` is the caller's concrete (backend, model, effort)
        for this turn. Elastic and floor kinds validate and bind it on the new
        row; v1 kinds ignore it. A replay never rebinds: a different request
        for an existing elastic/floor row is a typed immutability hold.

        ``extra_charged_rounds`` overrides the authenticated legacy predecessor
        count that source/gate rounds otherwise read, under this lock, from the
        repo's review ratchet. Analysis never counts source predecessors.

        ``spend_usd`` is the trusted runtime's observed cumulative spend for the
        subject. An observer receives the same ledger snapshot used to decide
        admission while the reservation lock is held.
        """
        if not dispatch_id or not subject_branch or kind not in KINDS:
            return LedgerDecision("ledger_hold", "invalid_identity")
        if extra_charged_rounds is not None and (
                type(extra_charged_rounds) is not int or extra_charged_rounds < 0):
            return LedgerDecision("ledger_hold", "invalid_extra_charged_rounds")
        if requested_route is not None and not _is_route(requested_route):
            return LedgerDecision("ledger_hold", "review_cycle_requested_route_invalid")

        def operation(data):
            if _verify_close is not None:
                _verify_close(data)
            old = data["rows"].get(dispatch_id)
            if old is not None:
                if (old["subject_branch"], old["kind"]) != (subject_branch, kind):
                    raise _Unchanged(LedgerDecision("ledger_hold", "dispatch_identity_mismatch"))
                if (requested_route is not None and old.get("route_mode") in ROUTE_MODES
                        and not _same_bound_route(requested_route, old["required_route"])):
                    # Mid-turn downgrade/upgrade: the turn's route was bound once.
                    raise _Unchanged(LedgerDecision(
                        "ledger_hold", "review_cycle_reserved_route_immutable", copy.deepcopy(old)))
                raise _Unchanged(LedgerDecision(old["decision"], "replay", copy.deepcopy(old)))
            state = self._subject(data, subject_branch)
            rows = [row for row in data["rows"].values() if row["subject_branch"] == subject_branch]
            charged = [row for row in rows if row["kind"] == kind and _charged(data, row)]
            extra_legacy = 0
            if kind != "analysis":
                if extra_charged_rounds is not None:
                    extra_legacy = extra_charged_rounds
                elif self.repo is not None:
                    extra_legacy = _authenticated_legacy_predecessor_charges(self.repo, data, subject_branch, kind)
            number = len(charged) + extra_legacy + 1
            route, route_mode = _bind_route(self.policy, kind, number, requested_route)
            proposal = None
            status, reason = "reserved", ""
            threshold = self.policy.threshold(kind)
            completed_gates = sorted(
                (
                    row for row in charged
                    if kind == "gate"
                    and effective_outcome_class(data, row) == PassOutcomeClass.VERDICT.value
                    and row.get("completion")
                    and row["completion"].get("judgment") != "incomplete"
                    and not row.get("provider_refusal")
                ),
                key=lambda row: row["settled_sequence"],
            )
            repeated_gate = False
            incomparable = False
            if number >= 3 and len(completed_gates) >= 2:
                overlap, union, incomparable = _gate_overlap(
                    completed_gates[-2]["completion"], completed_gates[-1]["completion"]
                )
                repeated_gate = bool(union) and 2 * overlap >= union
            needs_approval = state["terminal"] or number > threshold or repeated_gate or incomparable
            approval = self._approval(data, subject_branch, kind, number) if needs_approval else None
            convergence = None
            policy = self.policy.convergence
            if (needs_approval and approval is None and policy is not None and not (state["terminal"] or incomparable)
                    and kind in {"implement", "gate"}):
                observed_spend = spend_usd(data) if callable(spend_usd) else spend_usd
                if kind == "implement":
                    convergence = _convergence_decision(data, subject_branch, number, policy, observed_spend)
                else:
                    convergence = _paired_gate_decision(data, subject_branch, number, policy, observed_spend,
                                                        implement_threshold=self.policy.threshold("implement"))
            admitted = convergence is not None and convergence["verdict"] == CONVERGENCE_ADMIT
            if needs_approval and approval is None and not admitted:
                status, reason = "approval_required", (
                    "gate_fingerprint_comparison_unavailable" if incomparable else "operator_approval_required"
                )
                if convergence is not None and convergence["terminal_trip"]:
                    # Only a usable operator grant clears a terminal trip.
                    reason = "convergence_stall"
                    state["terminal"] = True
            elif kind == "gate" and any(
                row["kind"] == "gate"
                and row["decision"] == "reserved"
                and row["outcome_class"] == PassOutcomeClass.PENDING.value
                for row in rows
            ):
                status, reason = "ledger_hold", "gate_judgment_pending"
            elif state["repeated"] and state["continuation"] is not None and kind == "implement":
                status, reason = "cycle_budget_stop", "continuation_awaits_gate"
            elif kind == "implement" and (number >= threshold or state["repeated"]):
                proposal = self._proposal(canon_proposal_path, data, rows)
                if proposal is None:
                    status, reason = "cycle_budget_stop", "new_verified_canon_correction_required"
            elif kind == "gate" and state["repeated"] and not ((repeated_gate or incomparable) and approval is not None):
                continuation = data["rows"].get(state["continuation"])
                if (
                    continuation is None
                    or effective_outcome_class(data, continuation) != PassOutcomeClass.VERDICT.value
                ):
                    status, reason = "cycle_budget_stop", "repeated_blocking_requires_source_correction"
            # Native issuance order: assigned once here, in the same atomic
            # write as the row, and never by replay/settle/correction (DATA-14).
            data["issuance_sequence"] = data.get("issuance_sequence", 0) + 1
            row = {
                "dispatch_id": dispatch_id,
                "subject_branch": subject_branch,
                "kind": kind,
                "decision": status,
                "reason": reason,
                "round": number,
                "outcome_class": PassOutcomeClass.PENDING.value,
                "completion": None,
                "proposal": proposal or {},
                "loud_decision": proposal is not None,
                "required_route": route,
                "listed_open_only": kind == "gate" and number == threshold,
                "listed_blocking_ids": (state["last_gate"] or {}).get("blocking_ids", []),
                "activated_at": data["activated_at"],
                "issued_sequence": data["issuance_sequence"],
                "approval_threshold": threshold,
            }
            if route_mode is not None:
                # v2 rows only; v1 rows stay byte-identical to their history.
                row["route_mode"] = route_mode
                row["route_requested"] = requested_route is not None
            if self.policy.convergence is not None and kind == "gate":
                # Settlement counter at reservation: proves this judge was
                # issued after the source round it may later vouch for.
                row["settlement_watermark"] = data.get("sequence", 0)
            if convergence is not None:
                row["convergence"] = convergence
                row["loud_decision"] = True
            if status == "approval_required":
                row["announcement"] = self._announcement(data, subject_branch, kind, number,
                                                         extra_legacy=extra_legacy, convergence=convergence)
                row["loud_decision"] = True
            if completed_gates:
                row["previous_gate_dispatch_id"] = completed_gates[-1]["dispatch_id"]
            if status == "reserved" and approval is not None:
                row["operator_approval"] = approval
                if state["terminal"]:
                    state["terminal"] = False
                    row["terminal_cleared"] = True
            data["rows"][dispatch_id] = row
            if status == "reserved" and kind == "implement" and state["repeated"]:
                state["continuation"] = dispatch_id
            return LedgerDecision(status, reason, copy.deepcopy(row))

        return self._transaction(operation)

    def settle(
        self,
        dispatch_id: str,
        subject_branch: str,
        kind: str,
        outcome: str,
        *,
        refusal_reason: str | None = None,
        blocking_ids: tuple[str, ...] | None = None,
        blocking_fingerprints: tuple[str, ...] | None = None,
        legacy_blocking_fingerprints: tuple[str, ...] | None = None,
        provider_refusal: dict | None = None,
        in_remediation_hunk_fingerprints: tuple[str, ...] | list[str] | None = None,
        escape_hatch_fingerprints: tuple[str, ...] | list[str] | None = None,
        unanchored_fingerprints: tuple[str, ...] | list[str] | None = None,
        reviewed_head: str | None = None,
    ) -> LedgerDecision:
        """Settle actual D2 outcome; harvest supplies canonical, classified blockers.

        Gate verdicts must explicitly provide both canonical ID and fingerprint
        sets (empty means clear). A source verdict denotes a completed fix pass.
        Infra stops and pending outcomes never mutate gate/repeated-state history.
        """
        proven_provider = (provider_refusal is not None and outcome == "dispatch_refused"
                           and refusal_reason == "provider_model_refused")
        if refusal_reason == "provider_model_refused" and not proven_provider:
            outcome, refusal_reason = "error", None
        classification = (
            classify_pass_outcome(outcome, refusal_reason=refusal_reason) if isinstance(outcome, str) else None
        )
        if (
            kind == "gate"
            and classification == PassOutcomeClass.VERDICT
            and (blocking_ids is None or blocking_fingerprints is None)
        ):
            return LedgerDecision("ledger_hold", "gate_harvest_required")
        blocking_ids = () if blocking_ids is None else blocking_ids
        blocking_fingerprints = () if blocking_fingerprints is None else blocking_fingerprints
        if (
            not isinstance(outcome, str)
            or not outcome
            or kind not in KINDS
            or not all(isinstance(value, str) and value for value in (*blocking_ids, *blocking_fingerprints))
            or bool(blocking_ids) != bool(blocking_fingerprints)
        ):
            return LedgerDecision("ledger_hold", "invalid_completion")
        completion = {
            "outcome": outcome,
            "refusal_reason": refusal_reason,
            "blocking_ids": sorted(set(blocking_ids)),
            "blocking_fingerprints": sorted(set(blocking_fingerprints)),
        }

        if legacy_blocking_fingerprints is not None:
            if (not isinstance(legacy_blocking_fingerprints, (tuple, list))
                    or len(legacy_blocking_fingerprints) != len(blocking_fingerprints)
                    or not all(isinstance(value, str) and value for value in legacy_blocking_fingerprints)):
                return LedgerDecision("ledger_hold", "invalid_completion")
            completion["legacy_blocking_fingerprints"] = sorted(set(legacy_blocking_fingerprints))

        gate_fingerprints = {
            "in_remediation_hunk_fingerprints": in_remediation_hunk_fingerprints,
            "escape_hatch_fingerprints": escape_hatch_fingerprints,
            "unanchored_fingerprints": unanchored_fingerprints,
        }
        blocking_set = set(completion["blocking_fingerprints"])
        for key, values in gate_fingerprints.items():
            if values is None:
                continue
            if (not isinstance(values, (tuple, list))
                    or not all(isinstance(value, str) and value and value in blocking_set for value in values)):
                return LedgerDecision("ledger_hold", "invalid_completion")
            if values:
                completion[key] = sorted(set(values))
        if reviewed_head is not None:
            if not isinstance(reviewed_head, str) or _GIT_ID.fullmatch(reviewed_head) is None:
                return LedgerDecision("ledger_hold", "invalid_completion")
            completion["reviewed_head"] = reviewed_head

        def operation(data):
            nonlocal classification
            actual_completion = dict(completion)
            row = data["rows"].get(dispatch_id)
            if row is None or (row["subject_branch"], row["kind"]) != (subject_branch, kind):
                raise _Unchanged(LedgerDecision("ledger_hold", "dispatch_identity_mismatch"))
            if row["decision"] != "reserved":
                raise _Unchanged(LedgerDecision("ledger_hold", "dispatch_was_not_reserved"))
            if row["completion"] is not None:
                if proven_provider and row.get("provider_refusal") is not None:
                    # Replays use the already committed bound, never the current
                    # streak (which may have advanced on another dispatch).
                    if row["provider_refusal"]["bound_exhausted"]:
                        actual_completion.update(outcome="error", refusal_reason=None)
                    if any(row["provider_refusal"][key] != provider_refusal[key]
                           for key in ("stream_sha256", "message", "http_status", "error_code", "request_id")):
                        raise _Unchanged(LedgerDecision("ledger_hold", "dispatch_outcome_mismatch"))
                if ("legacy_blocking_fingerprints" in actual_completion
                        and "legacy_blocking_fingerprints" not in row["completion"]):
                    # An exact replay of a BASE settlement uses its original format.
                    actual_completion["blocking_fingerprints"] = actual_completion.pop("legacy_blocking_fingerprints")
                optional_evidence = (*gate_fingerprints, "reviewed_head")
                if row["completion"].keys().isdisjoint(optional_evidence):
                    # Older completions replay without backfilling evidence.
                    for key in optional_evidence:
                        actual_completion.pop(key, None)
                if row["completion"] != actual_completion:
                    raise _Unchanged(LedgerDecision("ledger_hold", "dispatch_outcome_mismatch"))
                raise _Unchanged(_settled_decision(row["settlement_status"], "replay", row))
            if classification == PassOutcomeClass.PENDING:
                raise _Unchanged(LedgerDecision("pending", "actual_outcome_required", copy.deepcopy(row)))
            if proven_provider:
                attempt = _provider_refusal_attempt(data, subject_branch, kind)
                exhausted = attempt > PROVIDER_REFUSAL_FREE_ATTEMPTS
                row["provider_refusal"] = dict(
                    attempt=attempt, free_attempts=PROVIDER_REFUSAL_FREE_ATTEMPTS,
                    free_remaining=max(0, PROVIDER_REFUSAL_FREE_ATTEMPTS - attempt),
                    bound_exhausted=exhausted, retry_after_seconds=min(120 * 2 ** (attempt - 1), 900),
                    **{key: provider_refusal[key] for key in
                       ("message", "stream_sha256", "http_status", "error_code", "request_id")},
                    note="provider refused this model; this is not an account quota (quota is reported as rate_limited)")
                if exhausted:
                    actual_completion.update(outcome="error", refusal_reason=None)
                    classification = PassOutcomeClass.VERDICT
                row["round_charged"] = classification != PassOutcomeClass.INFRA_STOP
            row["completion"] = actual_completion
            row["outcome_class"] = classification.value
            data["sequence"] += 1
            row["settled_sequence"] = data["sequence"]
            state = self._subject(data, subject_branch)
            status = "settled"
            if classification == PassOutcomeClass.INFRA_STOP and state["continuation"] == dispatch_id:
                state["continuation"] = None
            # An analysis verdict is charged on its own row only.
            if classification == PassOutcomeClass.VERDICT:
                if kind == "implement":
                    state["fixes"] = _subject_fixes(data, subject_branch)
                elif kind == "gate" and not proven_provider:
                    previous = state["last_gate"]
                    repeated = (
                        previous is not None
                        and state["fixes"] > previous["fixes"]
                        and _gate_overlap(previous, completion)[0] > 0
                    )
                    state["last_gate"] = {**completion, "fixes": state["fixes"], "dispatch_id": dispatch_id}
                    state["repeated"] = bool(repeated)
                    state["continuation"] = None
                    if repeated:
                        status = "cycle_budget_stop"
            row["settlement_status"] = status
            return _settled_decision(status, "", row)

        return self._transaction(operation)

    def settle_unjudged(self, dispatch_id: str, *, authenticate: Callable) -> LedgerDecision:
        """Native-only charged INCOMPLETE completion; no gate judgment effects.

        The producer is re-read under the ledger transaction (CON-11). No proof
        dictionary supplied by the public caller can authorize this transition.
        """
        def operation(data):
            row = data["rows"].get(dispatch_id)
            if row is None or row["kind"] != "gate" or row["decision"] != "reserved":
                return LedgerDecision("ledger_hold", "unjudged_reservation_required")
            evidence = authenticate(copy.deepcopy(row))
            completion = dict(outcome="review_incomplete", refusal_reason=None,
                              blocking_ids=[], blocking_fingerprints=[], judgment="incomplete",
                              usage="UNKNOWN", evidence=evidence)
            if row["completion"] is not None:
                if row["completion"] != completion:
                    return LedgerDecision("ledger_hold", "dispatch_outcome_mismatch")
                raise _Unchanged(LedgerDecision("settled", "replay", copy.deepcopy(row)))
            row.update(completion=completion, outcome_class=PassOutcomeClass.VERDICT.value,
                       settlement_status="settled")
            data["sequence"] += 1
            row["settled_sequence"] = data["sequence"]
            return LedgerDecision("settled", "unjudged_incomplete", copy.deepcopy(row))
        return self._transaction(operation)

    def append_outcome_correction(
        self, *, dispatch_id: str, expected_ledger_sha256: str, expected_observation_sha256: str, authenticate: Callable
    ) -> LedgerDecision:
        """Host-only transaction. Reopen producer evidence under the native NB lock.

        ``authenticate`` is an internal producer, never deserialized input. The
        public reconciler accepts only dispatch identity and two CAS digests.
        """

        def operation(data):
            # Replays still reauthenticate the original evidence; an old preview
            # is an idempotency key, never a continuing authorization.
            observation = authenticate(data)
            digest = _digest(_encoded(observation))
            events = [e for e in data.get("corrections", []) if e["dispatch_id"] == dispatch_id]
            if events:
                event = events[0]
                if (
                    event["observation_sha256"] == expected_observation_sha256 == digest
                    and event["ledger_sha256_before"] == expected_ledger_sha256
                ):
                    raise _Unchanged(LedgerDecision("already_corrected", "replay", copy.deepcopy(event)))
                raise _Unchanged(LedgerDecision("ledger_hold", "correction_conflict"))
            if _digest(self.path.read_bytes()) != expected_ledger_sha256:
                raise _Unchanged(LedgerDecision("ledger_hold", "stale_ledger"))
            if digest != expected_observation_sha256:
                raise _Unchanged(LedgerDecision("ledger_hold", "stale_observation"))
            eligible = correction_eligibility(data, dispatch_id)
            if eligible.status != "eligible":
                raise _Unchanged(eligible)
            event = _append_correction(
                data,
                observation,
                digest,
                expected_ledger_sha256,
                "review_cycle_reconciliation.verified_refusal",
                datetime.now(timezone.utc).isoformat(),
                dispatch_id,
            )
            return LedgerDecision("corrected", "", copy.deepcopy(event))

        return self._transaction(operation)

    def import_legacy_sources(self, subject_branch: str, history: object) -> LedgerDecision:
        """Idempotently carry verified pre-activation source calls into a subject.

        ``history`` is the A17 producer's ``list[dict]``, never a caller count:
        ``[]`` is truly new work, and each record is one actual charged source
        with its original dispatch ID, stored route, outcome, Git identity and
        provenance locators, in the producer's verified (started_at,
        dispatch_id) order. Rounds derive from that order. Gates, pending or
        refunded calls and unrelated reviews are not imported. The same
        verified prefix replays after later native rows; any other difference,
        native history or reuse of an original ID/nonce is a typed conflict.
        Existing rows are never rewritten or reset.
        """
        if not subject_branch or not isinstance(history, list):
            return LedgerDecision("ledger_hold", "legacy_source_history_invalid")
        if not history:
            return LedgerDecision("not_applicable", "no_legacy_source_history")
        records, nonces, previous = [], set(), None
        for source in history:
            order = _legacy_order(source, subject_branch)
            if (
                order is None
                or (previous is not None and order <= previous)
                or (source["producer"]["dispatch_nonce"] in nonces)
            ):
                return LedgerDecision("ledger_hold", "legacy_source_history_invalid")
            previous = order
            nonces.add(source["producer"]["dispatch_nonce"])
            records.append(copy.deepcopy(source))
        imported = {"subject_branch": subject_branch, "dispatch_ids": [record["dispatch_id"] for record in records]}

        def operation(data):
            rows = list(data["rows"].values())
            prior = _imported([row for row in rows if row["subject_branch"] == subject_branch])
            if prior:
                if [row["legacy_source"]["record"] for row in prior] == records:
                    return LedgerDecision("imported", "replay", imported)
                raise _Hold("legacy_source_history_conflict")
            # Native source/gate history for the subject, or an original ID or
            # provenance nonce already held elsewhere, means another authority
            # owns it. Analysis rows do not prove a legacy source migration.
            held = {
                row["legacy_source"]["record"]["producer"]["dispatch_nonce"] for row in rows if row.get("legacy_source")
            }
            if (
                any(row["subject_branch"] == subject_branch and row["kind"] != "analysis" for row in rows)
                or any(record["dispatch_id"] in data["rows"] for record in records)
                or held & nonces
            ):
                raise _Hold("legacy_source_history_conflict")
            state = self._subject(data, subject_branch)
            for number, record in enumerate(records, 1):
                data["sequence"] += 1
                data["rows"][record["dispatch_id"]] = {
                    "dispatch_id": record["dispatch_id"],
                    "subject_branch": subject_branch,
                    "kind": "implement",
                    "decision": "reserved",
                    "reason": "",
                    "round": number,
                    "outcome_class": PassOutcomeClass.VERDICT.value,
                    "completion": {
                        "outcome": record["outcome"],
                        "refusal_reason": record.get("refusal_reason"),
                        "blocking_ids": [],
                        "blocking_fingerprints": [],
                    },
                    "proposal": {},
                    "loud_decision": False,
                    "required_route": dict(record["required_route"]),
                    "listed_open_only": False,
                    "listed_blocking_ids": [],
                    "activated_at": data["activated_at"],
                    "settled_sequence": data["sequence"],
                    "settlement_status": "settled",
                    "legacy_source": {"producer": LEGACY_PRODUCER, "record": record},
                }
                state["fixes"] = _subject_fixes(data, subject_branch)
            return LedgerDecision("imported", "", imported)

        return self._transaction(operation)


def import_legacy_source_history(repo: Path, ledger: ReviewCycleLedger, subject_branch: str) -> LedgerDecision:
    """Named B18 migration adapter over the A17 verified lineage producer.

    A subject that already has source/gate rows is answered from this ledger
    without a legacy scan: a native subject is ``not_applicable`` and an imported
    prefix replays, however many native calls followed it. Analysis-only rows
    do not establish migration, so those subjects still read the late-bound
    producer; its absence or refusal is a typed hold, never a fresh bucket.
    """
    try:
        rows = [row for row in ledger._read()["rows"].values()
                if row["subject_branch"] == subject_branch and row["kind"] != "analysis"]
    except _Hold as exc:
        return LedgerDecision("ledger_hold", str(exc))
    except (KeyError, TypeError, AttributeError):
        return LedgerDecision("ledger_hold", "ledger_shape")
    if rows:
        prior = _imported(rows)
        if not prior:
            return LedgerDecision("not_applicable", "native_ledger_history")
        return LedgerDecision(
            "imported",
            "replay",
            {"subject_branch": subject_branch, "dispatch_ids": [row["dispatch_id"] for row in prior]},
        )
    try:
        from workbay_orchestrator_mcp.orchestration.review_ratchet import verified_legacy_source_history
    except ImportError:
        return LedgerDecision("ledger_hold", "legacy_source_history_producer_unavailable")
    try:
        history = verified_legacy_source_history(Path(repo), subject_branch)
    except Exception as exc:  # any producer failure holds known work; it never proves new work
        detail: dict = {"subject_branch": subject_branch, "producer_reason": str(exc) or type(exc).__name__}
        if hasattr(exc, "lane_ids"):
            detail["lanes"] = sorted(exc.lane_ids)
        return LedgerDecision(
            "ledger_hold",
            "legacy_source_history_unavailable",
            detail,
        )
    return ledger.import_legacy_sources(subject_branch, history)
