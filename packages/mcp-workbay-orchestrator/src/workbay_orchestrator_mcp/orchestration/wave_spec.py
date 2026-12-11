"""Deterministic dispatch_wave lane_spec builder.

Every wave-member spec is derived from the system of record (lane manifest
plus worktree_lanes rows). Callers cannot hand-type a spec: ``build_wave_specs``
has no parameter that accepts one. Failures are returned as typed per-lane
refusals, never raised and never swallowed into an empty frontier.
"""

from __future__ import annotations

import os
import re
import subprocess
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from workbay_orchestrator_mcp.lanes_support import TERMINAL_LANE_STATUSES
from workbay_orchestrator_mcp.orchestration.offload_timeout_ssot import (
    DEFAULT_LANE_TIMEOUT_SECONDS,
    LANE_TIMEOUT_MARGIN_SECONDS,
)

# Margin subtracted from a backend's declared wall-clock cap so the join still
# has slack after the worker's own deadline. Owned by offload_timeout_ssot.
TIMEOUT_MARGIN_SECONDS = LANE_TIMEOUT_MARGIN_SECONDS
DEFAULT_TIMEOUT_SECONDS = DEFAULT_LANE_TIMEOUT_SECONDS
DEFAULT_TOKEN_BUDGET = 120_000
TOKEN_BUDGET_ENV = "WORKBAY_WAVE_TOKEN_BUDGET"
TIMEOUT_DEFAULT_ENV = "WORKBAY_WAVE_TIMEOUT_DEFAULT"

# Terminal worktree_lanes statuses that must never be re-dispatched.
# Matches wave_dispatch._COMPLETED_LANE_STATUSES / LANE_STATUSES: closed_stale
# is the reaper terminal production writes. superseded is a worker_reports
# token (REPORT_STATUSES), not a lane status.
_TERMINAL_STATUSES = TERMINAL_LANE_STATUSES
_FULL_COMMIT_SHA_RE = re.compile(r"^[0-9a-f]{40}$")
_GIT_TIMEOUT_SECONDS = 30
# list_lane_briefs default page. A single unpaged call is a false absence.
_BRIEF_PAGE_SIZE = 20
# Minimal brief projection: wave_spec reads only id, lane_id, status and
# payload["token_budget"]. Summary detail truncates long strings but keeps
# scalar token_budget values exact, so multi-lane waves stay under the 8 KB
# MCP envelope cap instead of tripping projection_budget_exceeded.
_BRIEF_PAGE_DETAIL = "summary"
_BRIEF_PAGE_FIELDS = "id,lane_id,status,payload"
_PROJECTION_BUDGET_EXCEEDED = "projection_budget_exceeded"
BRIEF_LOOKUP_FAILED = "brief_lookup_failed"
ROW_LOOKUP_FAILED = "row_lookup_failed"

LoadManifest = Callable[..., Mapping[str, Any]]
ListRows = Callable[..., object]
ListBriefs = Callable[..., object]
RunGit = Callable[..., object]


@dataclass(frozen=True, slots=True)
class WaveLaneSpec:
    """One derived wave member with its resolved token-budget source."""

    lane_id: str
    backend: str
    model: str
    effort: str | None
    speed: str | None
    tier: str | None
    token_budget: int
    timeout_seconds: int
    lane_kind: str
    brief_id: int | None
    token_budget_source: str = "default"


@dataclass(frozen=True, slots=True)
class WaveSpecRefusal:
    """Typed per-lane refusal; ``kind`` is the stable machine token."""

    lane_id: str
    kind: str
    detail: str


class _BriefLookupError(Exception):
    """Brief lookup returned an error envelope; never coerce it into absence."""

    def __init__(self, error_kind: str, detail: str) -> None:
        super().__init__(detail)
        self.error_kind = error_kind
        self.detail = detail


@dataclass(frozen=True, slots=True)
class WaveSpecResult:
    """Specs that passed plus refusals that did not; never a mixed silent drop."""

    specs: list[WaveLaneSpec]
    refusals: list[WaveSpecRefusal]
    task_ref: str
    manifest_path: str

    def to_lane_specs(self) -> list[dict[str, Any]]:
        """Exactly the item shape ``dispatch_wave`` / ``coordinate_wave`` accepts."""
        lane_specs: list[dict[str, Any]] = []
        for spec in self.specs:
            item: dict[str, Any] = {
                "lane_id": spec.lane_id,
                "backend": spec.backend,
                "token_budget": spec.token_budget,
                "token_budget_source": spec.token_budget_source,
                "timeout_seconds": spec.timeout_seconds,
                "effort": spec.effort,
                "lane_kind": spec.lane_kind,
            }
            if spec.speed is not None:
                item["speed"] = spec.speed
            if spec.tier is not None:
                item["tier"] = spec.tier
            if spec.model or spec.tier is None:
                item["model"] = spec.model
            lane_specs.append(item)
        return lane_specs


def _text(value: object) -> str:
    if value is None:
        return ""
    return str(value).strip()


def _manifest_path_for(root: Path, task_ref: str) -> str:
    return str((Path(root) / "config" / "lane-orchestration" / f"{task_ref}.json"))


def _coerce_dict_list(payload: object, *keys: str) -> list[dict[str, Any]]:
    if isinstance(payload, list):
        return [item for item in payload if isinstance(item, dict)]
    if not isinstance(payload, Mapping):
        return []
    data = payload.get("data") if isinstance(payload.get("data"), Mapping) else payload
    if not isinstance(data, Mapping):
        return []
    for key in keys:
        value = data.get(key)
        if isinstance(value, list):
            return [item for item in value if isinstance(item, dict)]
    return []


def _invoke_load_manifest(load_fn: LoadManifest, task_ref: str, root: Path) -> Mapping[str, Any]:
    try:
        loaded = load_fn(task_ref, orchestrator_root=str(root))
    except TypeError:
        loaded = load_fn(task_ref)
    if not isinstance(loaded, Mapping):
        raise RuntimeError(f"lane manifest must be a JSON object, got {type(loaded).__name__}")
    return loaded


def _invoke_list(fn: Callable[..., object], task_ref: str) -> object:
    try:
        return fn(task_ref)
    except TypeError:
        return fn()


def _git_returncode(result: object) -> int:
    if isinstance(result, bool) or not isinstance(result, int):
        rc = getattr(result, "returncode", None)
        if isinstance(rc, bool) or not isinstance(rc, int):
            return 1
        return rc
    return result


def _default_run_git(args: Sequence[str], *, cwd: Path) -> int:
    try:
        completed = subprocess.run(
            ["git", "-C", str(cwd), *args],
            capture_output=True,
            text=True,
            check=False,
            timeout=_GIT_TIMEOUT_SECONDS,
        )
    except (OSError, subprocess.TimeoutExpired):
        return 1
    return int(completed.returncode)


def _default_list_rows(task_ref: str) -> object:
    from workbay_orchestrator_mcp.lanes import manage_worktree_lane  # noqa: PLC0415

    return manage_worktree_lane(operation="list", task_ref=task_ref, status="all", limit=10_000)


def _payload_mapping(payload: object) -> Mapping[str, Any]:
    if not isinstance(payload, Mapping):
        return {}
    nested = payload.get("data")
    if isinstance(nested, Mapping):
        return nested
    return payload


def _page_has_more(payload: object, *, page_len: int, page_size: int) -> bool:
    flag = _payload_mapping(payload).get("has_more")
    if flag is True:
        return True
    if flag is False:
        return False
    # Missing or non-bool: a full page may still have more. Absence of the
    # flag is not exhaustion — that is the capped-lookup false-absence trap.
    return page_len >= page_size


def _call_brief_page(
    fetch_page: Callable[..., object],
    task_ref: str,
    *,
    limit: int,
    offset: int,
) -> object:
    # Request the minimal projection first; fall back for fakes and legacy
    # callables that do not accept detail/fields.
    try:
        return fetch_page(
            task_ref=task_ref,
            status="open",
            limit=limit,
            offset=offset,
            detail=_BRIEF_PAGE_DETAIL,
            fields=_BRIEF_PAGE_FIELDS,
        )
    except TypeError:
        pass
    try:
        return fetch_page(task_ref=task_ref, status="open", limit=limit, offset=offset)
    except TypeError:
        try:
            return fetch_page(task_ref, status="open", limit=limit, offset=offset)
        except TypeError:
            try:
                return fetch_page(task_ref)
            except TypeError:
                return fetch_page()


def _lookup_failure(payload: object) -> tuple[str, str] | None:
    """Return ``(error_kind, detail)`` when a brief payload is an error envelope."""
    if not isinstance(payload, Mapping):
        return None
    for candidate in (payload, _payload_mapping(payload)):
        if candidate.get("ok") is False:
            error_kind = _text(candidate.get("error_kind"))
            error_msg = _text(candidate.get("error")) or error_kind or BRIEF_LOOKUP_FAILED
            return error_kind or BRIEF_LOOKUP_FAILED, error_msg
    omitted = _payload_mapping(payload).get("omitted_fields") or payload.get("omitted_fields")
    if isinstance(omitted, (list, tuple)) and "payload" in omitted:
        # A dropped payload could hide an explicit token_budget; refuse rather
        # than silently falling back to the default budget.
        return "payload_omitted", "brief page omitted the payload field required for token_budget"
    return None


def _collect_open_briefs(
    fetch_page: Callable[..., object],
    task_ref: str,
    *,
    page_size: int = _BRIEF_PAGE_SIZE,
) -> list[dict[str, Any]]:
    collected: list[dict[str, Any]] = []
    offset = 0
    current_page_size = max(1, int(page_size))
    while True:
        payload = _call_brief_page(fetch_page, task_ref, limit=current_page_size, offset=offset)
        failure = _lookup_failure(payload)
        if failure is not None:
            error_kind, error_msg = failure
            if error_kind == _PROJECTION_BUDGET_EXCEEDED and current_page_size > 1:
                # Adaptive backoff: retry the same offset with a smaller page.
                current_page_size = max(1, current_page_size // 2)
                continue
            raise _BriefLookupError(
                error_kind,
                f"list_lane_briefs failed ({error_kind}) at limit={current_page_size} offset={offset}: {error_msg}",
            )
        page = _coerce_dict_list(payload, "briefs")
        collected.extend(page)
        if not _page_has_more(payload, page_len=len(page), page_size=current_page_size):
            break
        if not page:
            break
        offset += len(page)
    return collected


def _default_list_briefs(
    task_ref: str,
    *,
    fetch_page: Callable[..., object] | None = None,
) -> object:
    fetch = fetch_page
    if fetch is None:
        from workbay_orchestrator_mcp.lanes import list_lane_briefs  # noqa: PLC0415

        fetch = list_lane_briefs
    return _collect_open_briefs(fetch, task_ref)


def _row_lookup_failure(payload: object) -> str | None:
    """Why a worktree_lanes listing cannot prove a row absent; ``None`` when it can.

    A bare list is the legacy row shape. An envelope must succeed, carry a
    ``lanes`` list and be complete: an error envelope, a malformed envelope or
    a truncated page coerced into ``{}`` would misreport every lane as
    ``no_row`` (NB-4, [AGT-10] degrade loudly).
    """
    if isinstance(payload, list):
        return None
    if not isinstance(payload, Mapping):
        return f"list_rows returned {type(payload).__name__}, not a lanes envelope"
    for candidate in (payload, _payload_mapping(payload)):
        if candidate.get("ok") is False:
            error_kind = _text(candidate.get("error_kind")) or ROW_LOOKUP_FAILED
            error_msg = _text(candidate.get("error")) or error_kind
            return f"list_rows failed ({error_kind}): {error_msg}"
    data = _payload_mapping(payload)
    if not isinstance(data.get("lanes"), list):
        return "list_rows envelope carries no lanes list"
    if data.get("has_more") is True:
        return "list_rows page is truncated (has_more=true); a missing row is not proven absent"
    return None


def _rows_by_lane(payload: object) -> dict[str, dict[str, Any]]:
    out: dict[str, dict[str, Any]] = {}
    for row in _coerce_dict_list(payload, "lanes"):
        lane_id = _text(row.get("lane_id"))
        if lane_id and lane_id not in out:
            out[lane_id] = row
    return out


def _brief_id(brief: Mapping[str, Any] | None) -> int | None:
    if brief is None:
        return None
    raw_id = brief.get("id")
    if isinstance(raw_id, bool) or not isinstance(raw_id, int):
        if isinstance(raw_id, str) and raw_id.strip().isdigit():
            return int(raw_id.strip())
        return None
    return raw_id


def _newest_open_brief(payload: object, lane_id: str) -> dict[str, Any] | None:
    best: int | None = None
    newest: dict[str, Any] | None = None
    for brief in _coerce_dict_list(payload, "briefs"):
        if _text(brief.get("lane_id")) != lane_id:
            continue
        status = _text(brief.get("status")).lower() or "open"
        if status != "open":
            continue
        brief_id = _brief_id(brief)
        if brief_id is None:
            continue
        if best is None or brief_id > best:
            best = brief_id
            newest = brief
    return newest


def _parse_positive_int_value(raw: object, key: str) -> tuple[int | None, str | None]:
    try:
        if isinstance(raw, bool) or isinstance(raw, float):
            raise ValueError
        value = int(str(raw).strip())
    except (TypeError, ValueError):
        return None, f"{key} must be a positive int, got {raw!r}"
    if value <= 0:
        return None, f"{key} must be a positive int, got {value}"
    return value, None


def _parse_positive_int(env: Mapping[str, str], key: str, default: int) -> tuple[int | None, str | None]:
    raw = env.get(key) if key in env else None
    if raw is None or _text(raw) == "":
        return default, None
    return _parse_positive_int_value(raw, key)


_MISSING_BUDGET = object()


def _explicit_budget(record: Mapping[str, Any] | None) -> object:
    if record is None:
        return _MISSING_BUDGET
    for candidate in (record, record.get("payload")):
        if not isinstance(candidate, Mapping):
            continue
        raw = candidate.get("token_budget", _MISSING_BUDGET)
        if raw is _MISSING_BUDGET or raw is None or _text(raw) == "":
            continue
        return raw
    return _MISSING_BUDGET


def _resolve_token_budget(
    *,
    lane_id: str,
    entry: Mapping[str, Any],
    brief: Mapping[str, Any],
    env: Mapping[str, str],
) -> tuple[int | None, str | None, WaveSpecRefusal | None]:
    # A brief is dispatch-specific and shortest-lived, followed by the task manifest.
    # Both explicit values outrank the wave-wide environment setting.
    for source, record in (("brief", brief), ("manifest", entry)):
        raw = _explicit_budget(record)
        if raw is _MISSING_BUDGET:
            continue
        budget, error = _parse_positive_int_value(raw, f"{source} token_budget")
        if error is not None or budget is None:
            return None, None, WaveSpecRefusal(lane_id, "bad_budget", error or "token_budget must be positive")
        return budget, source, None

    budget, error = _parse_positive_int(env, TOKEN_BUDGET_ENV, DEFAULT_TOKEN_BUDGET)
    if error is not None or budget is None:
        return None, None, WaveSpecRefusal(lane_id, "bad_env", error or f"{TOKEN_BUDGET_ENV} must be a positive int")
    source = "environment" if _text(env.get(TOKEN_BUDGET_ENV)) else "default"
    return budget, source, None


def _derive_quad(row: Mapping[str, Any], entry: Mapping[str, Any], lane_kind: str):
    from workbay_orchestrator_mcp.orchestration.backend_spec import default_effort_for_model  # noqa: PLC0415
    from workbay_orchestrator_mcp.orchestration.codex_lane_config import CODEX_MODEL_TIERS  # noqa: PLC0415
    from workbay_orchestrator_mcp.orchestration.lane_routing import resolve_routing_quad  # noqa: PLC0415

    profile_backend = _text(row.get("backend")) or _text(entry.get("preferred_backend"))
    profile_model = _text(row.get("model")) or _text(entry.get("preferred_model"))
    profile = {
        "backend": profile_backend,
        "model": profile_model,
        "reasoning_effort": default_effort_for_model(profile_backend, profile_model),
    }
    # Historical DB rows may contain empty strings for omitted columns. The
    # write surfaces normalize explicit clears to NULL; treat legacy blanks as
    # absence rather than manufacturing a disagreement during rollout.
    normalized_row = {key: value for key, value in row.items() if _text(value)}
    return resolve_routing_quad(
        row=normalized_row,
        manifest_entry=entry,
        tier_table=CODEX_MODEL_TIERS,
        profile=profile,
        role=lane_kind,
    )


def _derive_timeout(backend: str, env: Mapping[str, str]) -> tuple[int | None, WaveSpecRefusal | None]:
    from workbay_orchestrator_mcp.orchestration.wave_dispatch import (  # noqa: PLC0415
        describe_lane_spec_error,
        lane_spec_refusal_clauses,
        lane_spec_timeout_cap,
    )

    cap = lane_spec_timeout_cap(backend)
    env_timeout, env_error = _parse_positive_int(env, TIMEOUT_DEFAULT_ENV, DEFAULT_TIMEOUT_SECONDS)
    if cap is None:
        if env_error is not None:
            return None, WaveSpecRefusal(lane_id="", kind="bad_env", detail=env_error)
        timeout = env_timeout if env_timeout is not None else DEFAULT_TIMEOUT_SECONDS
    else:
        timeout = int(cap) - int(TIMEOUT_MARGIN_SECONDS)
    if cap is not None and (timeout <= 0 or timeout > cap):
        return None, WaveSpecRefusal(
            lane_id="",
            kind="timeout_over_cap",
            detail=f"derived timeout {timeout} exceeds cap {cap} for {backend}",
        )
    probe: dict[str, object] = {
        "lane_id": "_",
        "backend": backend,
        "token_budget": DEFAULT_TOKEN_BUDGET,
        "timeout_seconds": timeout,
    }
    clauses = lane_spec_refusal_clauses(probe, enforce_cap=True)
    if any("exceeds cap" in clause for clause in clauses):
        return None, WaveSpecRefusal(
            lane_id="",
            kind="timeout_over_cap",
            detail=describe_lane_spec_error(probe, enforce_cap=True),
        )
    return timeout, None


def _run_git_check(run_git: RunGit, args: Sequence[str], root: Path) -> int:
    try:
        result = run_git(args, cwd=root)
    except TypeError:
        try:
            result = run_git(args)
        except TypeError:
            result = run_git(*args)
    return _git_returncode(result)


def _spec_for_lane(
    *,
    lane_id: str,
    entry: Mapping[str, Any] | None,
    row: Mapping[str, Any] | None,
    briefs: object,
    run_git: RunGit,
    env: Mapping[str, str],
    root: Path,
) -> WaveLaneSpec | WaveSpecRefusal:
    if entry is None:
        return WaveSpecRefusal(lane_id, "no_manifest_entry", f"lane {lane_id!r} is not in the manifest")
    if row is None:
        return WaveSpecRefusal(lane_id, "no_row", f"lane {lane_id!r} has no worktree_lanes row")

    # Materialization can persist an explicit unavailable-write-set note.  Wave
    # dispatch does not pass through the single-lane ensure helper, so consume the
    # same fail-closed scope predicate here rather than treating [] as unscoped.
    from workbay_orchestrator_mcp.orchestration.offload_preflight import (  # noqa: PLC0415
        lane_scope_dispatch_error,
    )

    scope_error = lane_scope_dispatch_error(lane_id, dict(entry))
    if scope_error is not None:
        return WaveSpecRefusal(lane_id, "unknown_scope", scope_error)

    status = _text(row.get("status")).lower()
    if status in _TERMINAL_STATUSES:
        return WaveSpecRefusal(
            lane_id,
            "status_terminal",
            f"lane {lane_id!r} status {status!r} is terminal",
        )

    from workbay_orchestrator_mcp.orchestration.host_resources import (  # noqa: PLC0415
        derive_stock_lane_kind,
    )

    lane_kind = derive_stock_lane_kind(lane_row=row)
    if lane_kind not in ("implement", "review"):
        return WaveSpecRefusal(
            lane_id,
            "routing_disagreement",
            f"lane {lane_id!r} has invalid lane_kind {lane_kind!r}",
        )

    from workbay_orchestrator_mcp.orchestration.lane_routing import RoutingDisagreement  # noqa: PLC0415

    try:
        quad = _derive_quad(row, entry, lane_kind)
    except RoutingDisagreement as exc:
        kind = (
            "backend_mismatch"
            if exc.disagreements and {item[0] for item in exc.disagreements} == {"backend"}
            else "routing_disagreement"
        )
        return WaveSpecRefusal(lane_id, kind, f"{exc.reason}: {exc}")
    backend = quad.backend or ""
    if not backend:
        return WaveSpecRefusal(
            lane_id,
            "backend_mismatch",
            "backend missing from worktree_lanes row and manifest preferred_backend",
        )

    base_sha = _text(entry.get("base_sha"))
    if not _FULL_COMMIT_SHA_RE.fullmatch(base_sha):
        return WaveSpecRefusal(
            lane_id,
            "short_base_sha",
            f"base_sha must be a 40-char lowercase hex commit, got {base_sha!r}",
        )

    branch = _text(row.get("branch")) or _text(entry.get("branch"))
    if not branch:
        return WaveSpecRefusal(lane_id, "branch_missing", f"lane {lane_id!r} has no branch")
    show_rc = _run_git_check(run_git, ["show-ref", "--verify", f"refs/heads/{branch}"], root)
    if show_rc != 0:
        return WaveSpecRefusal(
            lane_id,
            "branch_missing",
            f"git show-ref --verify refs/heads/{branch} failed (rc={show_rc})",
        )
    ancestor_rc = _run_git_check(run_git, ["merge-base", "--is-ancestor", base_sha, branch], root)
    if ancestor_rc != 0:
        return WaveSpecRefusal(
            lane_id,
            "base_not_ancestor",
            f"git merge-base --is-ancestor {base_sha} {branch} failed (rc={ancestor_rc})",
        )

    brief = _newest_open_brief(briefs, lane_id)
    brief_id = _brief_id(brief)
    if brief_id is None:
        return WaveSpecRefusal(lane_id, "no_brief", f"lane {lane_id!r} has no open brief")

    token_budget, token_budget_source, budget_refusal = _resolve_token_budget(
        lane_id=lane_id,
        entry=entry,
        brief=brief,
        env=env,
    )
    if budget_refusal is not None:
        return budget_refusal
    assert token_budget is not None and token_budget_source is not None

    timeout, timeout_refusal = _derive_timeout(backend, env)
    if timeout_refusal is not None:
        return WaveSpecRefusal(lane_id, timeout_refusal.kind, timeout_refusal.detail)
    assert timeout is not None

    return WaveLaneSpec(
        lane_id=lane_id,
        backend=backend,
        model=quad.model or "",
        effort=quad.effort,
        speed=quad.speed,
        tier=quad.tier,
        token_budget=token_budget,
        timeout_seconds=timeout,
        lane_kind=lane_kind,
        brief_id=brief_id,
        token_budget_source=token_budget_source,
    )


def build_wave_specs(
    task_ref: str,
    lane_ids: Sequence[str],
    *,
    root: Path | str,
    load_manifest: LoadManifest | None = None,
    list_rows: ListRows | None = None,
    list_briefs: ListBriefs | None = None,
    run_git: RunGit | None = None,
    env: Mapping[str, str] | None = None,
) -> WaveSpecResult:
    """Derive every ``dispatch_wave`` lane_spec from manifest + worktree_lanes.

    Collaborators default to the real loaders, resolved lazily so importing this
    module has no I/O. Inject fakes in tests. There is no parameter through
    which a caller can supply a spec.
    """
    root_path = Path(root)
    ref = _text(task_ref)
    manifest_path = _manifest_path_for(root_path, ref)
    requested = [lid for lid in (_text(item) for item in lane_ids) if lid]
    # Preserve caller order, drop duplicates.
    seen: set[str] = set()
    ordered: list[str] = []
    for lane_id in requested:
        if lane_id not in seen:
            seen.add(lane_id)
            ordered.append(lane_id)

    load_fn = load_manifest
    if load_fn is None:
        from workbay_orchestrator_mcp.orchestration.lane_manifest import (  # noqa: PLC0415
            load_manifest as load_fn,
        )
    rows_fn = list_rows if list_rows is not None else _default_list_rows
    briefs_fn = list_briefs if list_briefs is not None else _default_list_briefs
    git_fn = run_git if run_git is not None else _default_run_git
    environ: Mapping[str, str] = env if env is not None else os.environ

    try:
        manifest = _invoke_load_manifest(load_fn, ref, root_path)
    except (FileNotFoundError, OSError, RuntimeError, ValueError, TypeError) as exc:
        detail = str(exc)
        return WaveSpecResult(
            specs=[],
            refusals=[WaveSpecRefusal(lane_id, "manifest_invalid", detail) for lane_id in ordered],
            task_ref=ref,
            manifest_path=manifest_path,
        )

    lanes_raw = manifest.get("lanes") if isinstance(manifest, Mapping) else None
    entries = lanes_raw if isinstance(lanes_raw, Mapping) else {}
    rows_payload = _invoke_list(rows_fn, ref)
    row_failure = _row_lookup_failure(rows_payload)
    if row_failure is not None:
        # Degrade loudly: a failed row lookup is not evidence that no row exists.
        return WaveSpecResult(
            specs=[],
            refusals=[WaveSpecRefusal(lane_id, ROW_LOOKUP_FAILED, row_failure) for lane_id in ordered],
            task_ref=ref,
            manifest_path=manifest_path,
        )
    rows = _rows_by_lane(rows_payload)
    try:
        briefs = _invoke_list(briefs_fn, ref)
        failure = _lookup_failure(briefs)
        if failure is not None:
            error_kind, error_msg = failure
            raise _BriefLookupError(error_kind, f"list_briefs failed ({error_kind}): {error_msg}")
    except _BriefLookupError as exc:
        # Degrade loudly: a failed lookup is not evidence that no brief exists.
        return WaveSpecResult(
            specs=[],
            refusals=[WaveSpecRefusal(lane_id, BRIEF_LOOKUP_FAILED, exc.detail) for lane_id in ordered],
            task_ref=ref,
            manifest_path=manifest_path,
        )

    specs: list[WaveLaneSpec] = []
    refusals: list[WaveSpecRefusal] = []
    for lane_id in ordered:
        entry = entries.get(lane_id)
        entry_map = entry if isinstance(entry, Mapping) else None
        outcome = _spec_for_lane(
            lane_id=lane_id,
            entry=entry_map,
            row=rows.get(lane_id),
            briefs=briefs,
            run_git=git_fn,
            env=environ,
            root=root_path,
        )
        if isinstance(outcome, WaveSpecRefusal):
            refusals.append(outcome)
        else:
            specs.append(outcome)
    return WaveSpecResult(specs=specs, refusals=refusals, task_ref=ref, manifest_path=manifest_path)
