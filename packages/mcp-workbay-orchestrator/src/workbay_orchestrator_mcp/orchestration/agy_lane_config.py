"""Antigravity CLI (``agy``) lane configuration (model pin + published slug set).

Single source of truth ([REF-45]) for the ``agy-remote`` backend's binary path,
model pin, and empirically verified ``agy models`` slug allowlist (v1.5.16),
plus the two ``agy usage`` quota pools (Gemini vs. third-party Claude/GPT),
the AGY rate-limit diagnostics and the ``Resets in …`` duration parser.

Like ``cursor-agent`` and ``muse``, ``agy`` has no ``--max-turns`` flag, so an
``agy-remote`` lane is bounded by wall-clock timeout only
(``BOUND_ADAPTER_TIMEOUT``) rather than claiming an unenforced turn cap.
"""

from __future__ import annotations

import json
import math
import os
import re
import shlex
import subprocess
import time
from collections.abc import Callable
from typing import Any

from workbay_protocol import reasoning_effort as model_routing

AGY_REMOTE_BIN = ".local/bin/agy"
AGY_LIST_MODELS_ARGV: tuple[str, ...] = ("agy", "models")
WORKBAY_AGY_MODEL_ENV = "WORKBAY_AGY_MODEL"
TRACKED_AGY_MODEL = model_routing.MODEL_ROUTING_DEFAULTS["agy"]

# Subset of the agy --effort vocabulary admitted by the shared operator-effort grammar.
AGY_EFFORTS = frozenset({"low", "medium", "high", "xhigh", "max"})

# Gemini-pool slugs verified against live `agy models` (v1.5.16). These draw
# on the "Gemini Models" usage group.
AGY_GEMINI_MODELS: frozenset[str] = frozenset(
    {
        "gemini-4-neon-low",
        "gemini-4-neon-medium",
        "gemini-4-neon-high",
        "gemini-4-neon-xhigh",
        "gemini-4-carbon-low",
        "gemini-4-carbon-medium",
        "gemini-4-carbon-high",
        "gemini-4-argon-low",
        "gemini-4-argon-medium",
        "gemini-4-argon-high",
        "gemini-4-hydrogen-low",
        "gemini-4-hydrogen-medium",
        "gemini-4-hydrogen-high",
        "gemini-4-hydrogen-xhigh",
        "gemini-pro-orchestrator-neon",
        "gemini-pro-orchestrator",
        "gemini-pro-orchestrator-argon",
        "gemini-3.8-flash-low",
        "gemini-3.8-flash-medium",
        "gemini-3.8-flash-high",
    }
)

# Third-party ("Claude and GPT models") weekly-allowance slugs. The protocol's
# ``ModelId.AGY_*`` ids are the authority ([REF-45]); each literal is only the
# baseline-safe fallback for a published workbay-protocol that predates them
# (DATA-03), so the allowlist never silently shrinks. Explicit opt-in only.
_AGY_THIRD_PARTY_IDS: tuple[tuple[str, str], ...] = (
    ("AGY_CLAUDE_OPUS_LOW", "claude-opus-5-5-low"),
    ("AGY_CLAUDE_OPUS_MEDIUM", "claude-opus-5-5-medium"),
    ("AGY_CLAUDE_OPUS_HIGH", "claude-opus-5-5-high"),
    ("AGY_CLAUDE_SONNET_LOW", "claude-sonnet-5-5-low"),
    ("AGY_CLAUDE_SONNET_MEDIUM", "claude-sonnet-5-5-medium"),
    ("AGY_CLAUDE_SONNET_HIGH", "claude-sonnet-5-5-high"),
    ("AGY_GPT_OSS_MEDIUM", "gpt-oss-120b-medium"),
)
AGY_THIRD_PARTY_MODELS: frozenset[str] = frozenset(
    getattr(model_routing.ModelId, name, literal) for name, literal in _AGY_THIRD_PARTY_IDS
)

# Published model slugs (union of both quota pools).
AGY_REMOTE_ALLOWED_MODELS: frozenset[str] = AGY_GEMINI_MODELS | AGY_THIRD_PARTY_MODELS

# --- Quota pools (``agy usage --json``) -------------------------------------

AGY_QUOTA_POOL_GEMINI = "gemini"
AGY_QUOTA_POOL_THIRD_PARTY = "third_party"
AGY_USAGE_ARGV: tuple[str, ...] = ("agy", "usage", "--json")
AGY_USAGE_PROBE_TIMEOUT_S = 10.0

#: ``agy usage --json`` bucket id -> (quota pool, window).
_AGY_USAGE_BUCKETS: dict[str, tuple[str, str]] = {
    "gemini-weekly": (AGY_QUOTA_POOL_GEMINI, "weekly"),
    "gemini-5h": (AGY_QUOTA_POOL_GEMINI, "5h"),
    "3p-weekly": (AGY_QUOTA_POOL_THIRD_PARTY, "weekly"),
    "3p-5h": (AGY_QUOTA_POOL_THIRD_PARTY, "5h"),
}

#: S4-H-01 full-diagnostic rate-limit substrings for AGY turns. Exported for
#: ``backend_spec`` / ``remote_agent.sh`` wiring (deferred: custody holds).
AGY_RATE_LIMIT_MATCH_PATTERNS: tuple[str, ...] = (
    "Third-party quota reached",
    "Please switch to Gemini models or upgrade your subscription",
    "429 Too Many Requests",
    "Too Many Requests",
    "RESOURCE_EXHAUSTED",
    "Quota exceeded",
)

# Digit groups are bounded ([SEC-01]): an unbounded ``\d+`` lets a hostile
# diagnostic push ``int()`` past CPython's 4300-digit conversion limit.
_AGY_RESETS_IN_RE = re.compile(r"Resets in (?:(\d{1,6})d)?(?:(\d{1,6})h)?(?:(\d{1,6})m)?(?:(\d{1,6})s)?")
_UNIT_MS = (86_400_000, 3_600_000, 60_000, 1_000)
#: Largest plausible ``Resets in`` horizon (a weekly allowance resets well inside it).
AGY_MAX_RESET_DELTA_MS = 366 * 86_400_000

#: ``reset_time`` strings longer than this are not a timestamp ([SEC-01]).
AGY_RESET_TIME_MAX_LEN = 64
#: ``agy usage`` reports a full (untouched) bucket with the Unix epoch as its
#: ``reset_time``; that means "no reset pending", never "reset in the past".
_AGY_EPOCH_RESET_SENTINELS = frozenset(
    {
        "1970-01-01T00:00:00Z",
        "1970-01-01T00:00:00.000Z",
        "1970-01-01T00:00:00+00:00",
    }
)

#: RFC 2606 / RFC 6761 reserved names: never a real gate, so never ssh to them.
_RESERVED_TEST_TLDS = (".invalid", ".test", ".example")
_RESERVED_TEST_DOMAINS = ("example.com", "example.net", "example.org")


def agy_model_quota_pool(slug: str) -> str | None:
    """Classify an AGY slug into its usage quota pool, or ``None`` when unknown."""
    if not isinstance(slug, str):
        return None
    name = slug.strip()
    if name in AGY_THIRD_PARTY_MODELS:
        return AGY_QUOTA_POOL_THIRD_PARTY
    if name in AGY_GEMINI_MODELS:
        return AGY_QUOTA_POOL_GEMINI
    if name.startswith(("claude-", "gpt-")):
        return AGY_QUOTA_POOL_THIRD_PARTY
    if name.startswith("gemini-"):
        return AGY_QUOTA_POOL_GEMINI
    return None


def parse_agy_resets_in_ms(text: str, *, now_ms: int | None = None) -> int | None:
    """Parse ``Resets in 137h43m27s`` into a future UTC epoch-ms, else ``None``.

    At least one unit must be present and the total must be positive; an
    absent, empty or zero duration is ``None`` (never a fabricated reset).
    Strictly total ([SEC-01]): each unit is capped at six digits and a total
    beyond :data:`AGY_MAX_RESET_DELTA_MS` (366 days) is rejected, so hostile
    text (``Resets in 999999999d``, a 5000-digit run) yields ``None``.
    """
    if not isinstance(text, str):
        return None
    for match in _AGY_RESETS_IN_RE.finditer(text):
        groups = match.groups()
        if all(group is None for group in groups):
            continue
        delta_ms = sum(int(group) * unit for group, unit in zip(groups, _UNIT_MS) if group is not None)
        if delta_ms <= 0 or delta_ms > AGY_MAX_RESET_DELTA_MS:
            continue
        if now_ms is None:
            base = int(time.time() * 1000)
        else:
            try:
                base = int(now_ms)
            except (TypeError, ValueError, OverflowError):
                return None
        return base + delta_ms
    return None


def _valid_fraction(value: Any) -> float | None:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    try:
        fraction = float(value)
    except (TypeError, ValueError, OverflowError):  # e.g. a 400-digit JSON integer
        return None
    if not math.isfinite(fraction) or fraction < 0.0 or fraction > 1.0:
        return None
    return fraction


def _normalize_reset_time(value: Any) -> str | None:
    """Bounded ``reset_time`` string, or ``None`` ("no reset pending" / unusable).

    Non-strings, empty/oversized (> :data:`AGY_RESET_TIME_MAX_LEN`) or
    non-printable values, and the full-quota epoch sentinel, all map to
    ``None`` so no consumer mistakes them for a real past reset ([SEC-01]).
    """
    if not isinstance(value, str) or not value or len(value) > AGY_RESET_TIME_MAX_LEN:
        return None
    if not value.isprintable():
        return None
    if value in _AGY_EPOCH_RESET_SENTINELS:
        return None
    return value


def parse_agy_usage_json(stdout: str) -> dict[str, Any] | None:
    """Parse ``agy usage --json`` into ``{"pools": {pool: {window: bucket}}}``.

    Returns ``None`` for malformed JSON, a non-SUCCESS status, an unexpected
    shape, or any known bucket whose ``remaining_fraction`` is not a finite
    number in ``[0.0, 1.0]`` ([SEC-01], [SECD-05]). A bucket ``id`` that is
    not a string (e.g. an unhashable list/object) is malformed. Unknown string
    bucket ids are ignored; at least one known bucket is required.
    ``reset_time`` is advisory: see :func:`_normalize_reset_time` (the full-quota
    epoch sentinel becomes ``None``). Never raises on any JSON input.
    """
    if not isinstance(stdout, str) or not stdout.strip():
        return None
    try:
        doc = json.loads(stdout)
    except (ValueError, RecursionError):
        return None
    if not isinstance(doc, dict) or doc.get("status") != "SUCCESS":
        return None
    command = doc.get("command")
    data = command.get("data") if isinstance(command, dict) else None
    groups = data.get("groups") if isinstance(data, dict) else None
    if not isinstance(groups, list):
        return None
    pools: dict[str, dict[str, dict[str, Any]]] = {}
    for group in groups:
        buckets = group.get("buckets") if isinstance(group, dict) else None
        if not isinstance(buckets, list):
            return None
        for bucket in buckets:
            if not isinstance(bucket, dict):
                return None
            bucket_id = bucket.get("id")
            if not isinstance(bucket_id, str):
                return None
            mapped = _AGY_USAGE_BUCKETS.get(bucket_id)
            if mapped is None:
                continue
            fraction = _valid_fraction(bucket.get("remaining_fraction"))
            if fraction is None:
                return None
            pool, window = mapped
            pools.setdefault(pool, {})[window] = {
                "remaining_fraction": fraction,
                "reset_time": _normalize_reset_time(bucket.get("reset_time")),
            }
    if not pools:
        return None
    return {"pools": pools}


def _agy_usage_host_refusal(host: object) -> str | None:
    if not isinstance(host, str) or not host:
        return "host_refused"
    if host.startswith("-") or any(ch.isspace() or not ch.isprintable() for ch in host):
        return "host_refused"
    hostname = host.rsplit("@", 1)[-1].split(":", 1)[0].rstrip(".").lower()
    if hostname.endswith(_RESERVED_TEST_TLDS) or any(
        hostname == domain or hostname.endswith("." + domain) for domain in _RESERVED_TEST_DOMAINS
    ):
        return "reserved_test_host"
    return None


def _default_usage_runner(*args: Any, **kwargs: Any) -> Any:
    """Standalone fallback runner; the registry injects ``_probe_subprocess_run``.

    Never inherit the MCP JSON-RPC stdin pipe (internal).
    """
    kwargs.pop("stdin", None)
    return subprocess.run(*args, stdin=subprocess.DEVNULL, **kwargs)  # noqa: S603


def _default_usage_argv(host: str, remote_cmd: str, *, connect_timeout: int) -> list[str]:
    """Standalone fallback argv; the registry injects ``_ssh_probe_argv`` ([REF-45]).

    Kept local so this module stays import-cycle-free (it must not import
    ``backend_registry``, which imports it).
    """
    return ["ssh", "-n", "-o", "BatchMode=yes", "-o", f"ConnectTimeout={connect_timeout}", "--", host, remote_cmd]


def probe_remote_agy_usage(
    host: str,
    *,
    timeout_s: float = AGY_USAGE_PROBE_TIMEOUT_S,
    runner: Callable[..., Any] | None = None,
    argv_builder: Callable[..., list[str]] | None = None,
) -> dict[str, Any]:
    """Bounded ``ssh <host> agy usage --json``. Never raises ([RES-02], [RES-13]).

    Returns ``{"ok": True, "pools": ...}`` or ``{"ok": False, "reason": ...}``.

    Host refusals happen before any subprocess ([SEC-01]):

    * ``host_refused`` -- a malformed host: non-string or empty, a leading
      ``-`` (ssh option injection), or any whitespace/non-printable character.
    * ``reserved_test_host`` -- an RFC 2606 / RFC 6761 reserved name that can
      never be a real gate: a hostname under the ``.invalid``, ``.test`` or
      ``.example`` TLDs, or equal to / under ``example.com``, ``example.net``
      or ``example.org`` (any ``user@`` prefix and ``:port`` suffix are
      ignored; case-insensitive, trailing dot tolerated).

    ``argv_builder(host, remote_cmd, *, connect_timeout)`` and ``runner`` are
    additive seams ([REF-45]): ``backend_registry`` passes its shared
    ``_ssh_probe_argv`` / ``_probe_subprocess_run`` so SSH probe hardening
    reaches this hop; standalone callers get the equivalent local defaults.
    """
    try:
        refusal = _agy_usage_host_refusal(host)
        if refusal is not None:
            return {"ok": False, "reason": refusal}
        try:
            timeout = float(timeout_s)
        except (TypeError, ValueError):
            timeout = AGY_USAGE_PROBE_TIMEOUT_S
        if not math.isfinite(timeout) or timeout <= 0:
            timeout = AGY_USAGE_PROBE_TIMEOUT_S
        connect_timeout = min(5, max(1, int(timeout)))
        remote_cmd = shlex.join((AGY_REMOTE_BIN, *AGY_USAGE_ARGV[1:]))
        build_argv = argv_builder if argv_builder is not None else _default_usage_argv
        argv = build_argv(host, remote_cmd, connect_timeout=connect_timeout)
        run = runner if runner is not None else _default_usage_runner
        try:
            result = run(
                argv,
                capture_output=True,
                text=True,
                errors="replace",
                check=False,
                timeout=timeout,
                stdin=subprocess.DEVNULL,
            )
        except subprocess.TimeoutExpired:
            return {"ok": False, "reason": "usage_timeout"}
        except OSError as exc:
            return {"ok": False, "reason": f"usage_transport_error:{type(exc).__name__}"}
        rc = getattr(result, "returncode", None)
        if isinstance(rc, bool) or not isinstance(rc, int):
            return {"ok": False, "reason": "usage_bad_returncode"}
        if rc != 0:
            return {"ok": False, "reason": f"usage_exit_{rc}"}
        stdout = getattr(result, "stdout", None)
        parsed = parse_agy_usage_json(stdout if isinstance(stdout, str) else "")
        if parsed is None:
            return {"ok": False, "reason": "usage_malformed"}
        return {"ok": True, "pools": parsed["pools"]}
    except Exception as exc:  # noqa: BLE001 - probe must never raise ([RES-13])
        return {"ok": False, "reason": f"usage_probe_error:{type(exc).__name__}"}


def resolve_tracked_or_env_agy_model() -> str:
    """Return WORKBAY_AGY_MODEL if set and non-empty, else the tracked pin."""
    raw = (os.environ.get(WORKBAY_AGY_MODEL_ENV) or "").strip()
    return raw or TRACKED_AGY_MODEL


DEFAULT_AGY_MODEL = resolve_tracked_or_env_agy_model()
