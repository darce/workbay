"""Worktree-scoped grok lane config materialization (implementation note S5, D3+D4; 0094 S4).

Model-pin + attribution guarantees live at the integration seam (Farley Ports
& Adapters / information hiding): a worktree ``./.grok/config.toml`` pins
``model`` / ``ui.fork_secondary_model`` to the configured lane pin
(``WORKBAY_GROK_MODEL`` → :data:`DEFAULT_GROK_MODEL`), disables ``grok-build``
via ``[models].disabled_models``, pins builtin subagent models under
``[subagents.models]``, and sets ``WORKBAY_HANDOFF_DEFAULT_AGENT`` on each
WorkBay MCP server's launch env so the handoff server attributes grok's writes
correctly (``_resolve_write_actor`` precedence slot 2) without depending on the
junior worker's compliance. The operator's global ``~/.grok/config.toml`` is
never mutated — including its ``ui.fork_secondary_model`` (often ``grok-build``
on operator machines), which stays outside WorkBay control.

**Defense-in-depth, not a hard guarantee (PR-0094-07).** Grounded against
grok-cli 0.2.93 (``grok inspect`` + isolated ``HOME`` probes, 2026-07-09):

* Correct key nesting is ``[models].disabled_models`` (alongside
  ``allowed_models`` / ``hidden_models`` in the models config struct) — **not**
  a top-level ``disabled_models`` key.
* The **user** layer (``~/.grok/config.toml``) honors the key: disabled ids are
  removed from the catalog and ``-m <disabled>`` fails closed.
* The **project** layer (worktree ``./.grok/config.toml`` — what WorkBay
  materializes) is listed in ``configSources`` but does **not** apply
  ``disabled_models`` to the catalog on 0.2.93. Emitting the key here is still
  correct shape for merge/future honor and for operators who copy pins into
  user config; it is **not** a hard runtime block by itself.
* Post-turn ``_detect_grok_build_contamination`` in ``adapters/grok_cli.py``
  (debug-log scan for grok-build AssistantItems only) remains the hard
  backstop. Pre-exec model allow-list on the adapter is a second backstop.
  Full Composer pin attestation was retired in implementation note S2.

``[subagents.models]`` pins (docs: ``05-configuration.md`` / ``16-subagents.md``)
route builtin subagent types to the configured pin when subagents are enabled;
junior offload lanes also pass ``--no-subagents``.

Config generation is a pure function (config dict -> TOML text), unit-testable
without a real grok binary (decision #2802).
"""

from __future__ import annotations

import datetime
import fcntl
import logging
import os
import re
import subprocess
import tomllib
from pathlib import Path
from typing import Any

from workbay_protocol import reasoning_effort as model_routing

from workbay_orchestrator_mcp.orchestration.offload_timeout_ssot import (
    GROK_TIMEOUT_CAP,  # noqa: F401  # re-exported for existing importers (worker_daemon, tests)
)
from workbay_orchestrator_mcp.orchestration.provider_catalogue_ssot import PROVIDER_SPECS

logger = logging.getLogger(__name__)

#: grok-remote's provider SSOT row: canonical default, effort grammar and
#: catalogue admission are read from provider_catalogue_ssot, never re-declared
#: here (parity with claude-remote / codex-remote; adapters stay intact).
GROK_REMOTE_SPEC = PROVIDER_SPECS["grok-remote"]
#: Concrete reasoning-effort tiers grok declares (REQUEST A1), SSOT-sourced.
GROK_REASONING_EFFORTS: frozenset[str] = frozenset(GROK_REMOTE_SPEC.effort_grammar)

_ATTRIBUTION_ENV_KEY = "WORKBAY_HANDOFF_DEFAULT_AGENT"
_GROK_CONFIG_RELPATH = ".grok/config.toml"
# Tracked pin (implementation note M3). This is the governing default in repo config —
# not `.claude/settings.local.json`. WORKBAY_GROK_MODEL remains the highest-
# precedence override. Discovery (M2) publishes onto BACKENDS[].allowed_model
# / the offload profile only; probe failure degrades here. DEFAULT_* stays
# the flock/CLI snapshot so a remote catalogue cannot leak onto local CLI.
#
# 2026-08-13: bumped grok-4.5 -> grok-4.6. grok-4.5 is retired as the vendor
# default. Verified against the live catalog on the lane VM rather than assumed
# — `grok models` reports "Default model: grok-4.6" with grok-4.6 marked
# (default) and grok-4.5 demoted to a plain legacy entry.
TRACKED_GROK_MODEL = model_routing.MODEL_ROUTING_DEFAULTS["grok"]
# GROK_REMOTE_SPEC.default_model reads the protocol's ``grok_remote`` default,
# the same ModelId.GROK_CURRENT pin (parity is asserted by the elastic tests).
WORKBAY_GROK_MODEL_ENV = "WORKBAY_GROK_MODEL"
# VM catalogue probe (implementation note M2). Fixture-driven in tests; never invent a slug.
GROK_LIST_MODELS_ARGV: tuple[str, ...] = ("grok", "models")

# VM-relative grok binary (implementation note S1 AuthPort.binary). Home-relative segment
# like CODEX_REMOTE_BIN / CURSOR_REMOTE_BIN; matches the ``.grok/bin`` path
# prepend build_agent_spec emits for the grok-remote AgentSpec.
GROK_REMOTE_BIN = ".grok/bin/grok"

# SHIPPED_GROK_MODEL is the pre-0195 name for the same shipped/vendor-default
# pin; kept as an alias of TRACKED_GROK_MODEL (not a second literal) so the
# retired-model plumbing below and its callers/tests keep one source of truth
# instead of two constants that could drift apart [REF-09]. Split from
# DEFAULT_GROK_MODEL so the shipped pin stays observable even when an operator
# override is active: asserting on the env-resolved value alone would silently
# measure the operator's environment instead of this repo.
SHIPPED_GROK_MODEL = TRACKED_GROK_MODEL

#: Slugs the vendor has retired. Kept as data, not a comment, so a stale pin
#: fails loudly here instead of as an opaque vendor error mid-lane ([ARCH-13]:
#: a property enforced only by everyone-will-be-careful is eventually violated).
#: 2026-08-13 discovery: bumping the code default was NOT sufficient — a stale
#: WORKBAY_GROK_MODEL=grok-4.5 in operator settings silently outranked it, so
#: every dispatch still used the retired slug. Env is the thing to check.
RETIRED_GROK_MODELS: frozenset[str] = frozenset({model_routing.ModelId.GROK_RETIRED})


def resolve_tracked_or_env_grok_model() -> str:
    """Env override if set, else the tracked pin. Does not read settings.local.json."""
    raw = (os.environ.get(WORKBAY_GROK_MODEL_ENV) or "").strip()
    return raw or TRACKED_GROK_MODEL


# Import-time snapshot: env > tracked. Discovery does not rebind this attr.
DEFAULT_GROK_MODEL = resolve_tracked_or_env_grok_model()


def retired_model_warning(model: str | None) -> str | None:
    """Return an operator-facing message when *model* is a retired slug.

    Returns ``None`` for every live slug, so callers can treat a truthy result
    as the whole finding. Kept pure and side-effect free — the caller decides
    whether to log, refuse, or surface it in a doctor facet.
    """
    slug = (model or "").strip()
    if slug in RETIRED_GROK_MODELS:
        return (
            f"grok model {slug!r} is retired by the vendor; the shipped pin is "
            f"{SHIPPED_GROK_MODEL!r}. If this came from WORKBAY_GROK_MODEL, the "
            "environment outranks the code default — update the operator "
            "setting, not just this module."
        )
    return None


if (_retired := retired_model_warning(DEFAULT_GROK_MODEL)) is not None:
    logger.warning("%s", _retired)

# Default flock est_tokens when the manifest omits the column (implementation note S6).
DEFAULT_EST_TOKENS = 80_000

# Shared agent-authored commit identity overrides. Each writer supplies its
# existing defaults to this resolver, so an unset field preserves that writer's
# current identity.
WORKBAY_COMMIT_AUTHOR_NAME_ENV = "WORKBAY_COMMIT_AUTHOR_NAME"
WORKBAY_COMMIT_AUTHOR_EMAIL_ENV = "WORKBAY_COMMIT_AUTHOR_EMAIL"


def resolve_commit_author_identity(default_name: str, default_email: str) -> tuple[str, str]:
    """Resolve the agent commit identity, falling back per field to writer defaults."""
    return (
        os.environ.get(WORKBAY_COMMIT_AUTHOR_NAME_ENV) or default_name,
        os.environ.get(WORKBAY_COMMIT_AUTHOR_EMAIL_ENV) or default_email,
    )


# Engine-authored git identity for offload/remote commits. The process captures
# these resolved flags at import time, with env overrides taking precedence.
# Single-sourced here so remote_exec and offload_pass share byte-identical flags
# without either importing the other (would risk a cycle).
_ENGINE_AUTHOR_NAME, _ENGINE_AUTHOR_EMAIL = resolve_commit_author_identity(
    "workbay-offload-engine",
    "offload-engine@workbay.local",
)
ENGINE_GIT_IDENTITY = [
    "-c",
    f"user.name={_ENGINE_AUTHOR_NAME}",
    "-c",
    f"user.email={_ENGINE_AUTHOR_EMAIL}",
]

# Single-cycle bound ceilings for grok offload lanes (Release It! §5.1).
# The wall-clock cap lives in offload_timeout_ssot; this module owns the turn
# sizing and re-exports the cap for existing importers.
# The two caps are coupled through SECONDS_PER_TURN: a derived pass gets
# min(GROK_TIMEOUT_CAP, max_turns * SECONDS_PER_TURN) seconds.
GROK_MAX_TURNS_CAP = 60
SECONDS_PER_TURN = 30

# implementation note S2 [REF-19]: model_requires_composer_attestation / Composer pin slug
# matcher removed — operator decision retires Composer-model enforcement. The
# pin is DEFAULT_GROK_MODEL (env WORKBAY_GROK_MODEL); grok-build quarantine stays.

# Always disable grok-build at config source (every pin). ``grok-build`` is the
# grounded exact-match id (grok-cli catalog ids are matched exactly).
# ``grok-build-*`` is SPECULATIVE defense-in-depth: a glob catalog-filter
# language has not been confirmed in grok-cli, so the entry is at worst inert;
# the exact id is the load-bearing part. Relative to the configured pin:
# subagent pins use ``model``; build family is never the pin and is always
# listed here. [AGT-02][PERF-06]
_GROK_BUILD_DISABLE_IDS: tuple[str, ...] = (model_routing.ModelId.GROK_BUILD, f"{model_routing.ModelId.GROK_BUILD}-*")

# Builtin subagent types from grok-cli (``grok inspect`` agents[] / docs).
_SUBAGENT_MODEL_PIN_NAMES: tuple[str, ...] = ("general-purpose", "explore", "plan")

# A TOML bare key may contain only ASCII letters, digits, ``-`` and ``_`` (and
# must be non-empty). Anything else (spaces, dots, empty string, unicode, ...)
# must be emitted as a quoted basic-string key so it round-trips with its
# original meaning instead of silently restructuring into nested tables.
_BARE_KEY_RE = re.compile(r"^[A-Za-z0-9_-]+$")


def build_grok_lane_config(
    *,
    model: str,
    fork_secondary_model: str,
    default_agent: str,
    servers: list[dict[str, Any]],
) -> dict[str, Any]:
    """Build the canonical grok lane config dict.

    ``servers`` is a list of ``{name, command, args}`` dicts (from
    ``grok mcp add`` shape). Each server's launch env gets the attribution key
    so writes made through it credit the configured pin identity.

    Emits (in addition to model / fork / mcp pins):

    * ``models.disabled_models`` — always the exact id ``grok-build`` (grounded
      against the grok-cli models struct; nested under ``[models]``) plus the
      speculative ``grok-build-*`` defense-in-depth entry.
    * ``subagents.models.<builtin>`` — each builtin subagent type pinned to
      ``model`` (the configured pin, not a Composer literal).
    """
    mcp_servers: dict[str, Any] = {}
    for server in servers:
        name = server["name"]
        entry: dict[str, Any] = {
            "command": server["command"],
            "args": list(server.get("args", [])),
            "env": {_ATTRIBUTION_ENV_KEY: default_agent},
        }
        # Preserve any caller-provided extra env, attribution key wins.
        extra_env = server.get("env")
        if isinstance(extra_env, dict):
            entry["env"] = {**extra_env, _ATTRIBUTION_ENV_KEY: default_agent}
        mcp_servers[name] = entry
    return {
        "model": model,
        "models": {
            "disabled_models": list(_GROK_BUILD_DISABLE_IDS),
        },
        "ui": {"fork_secondary_model": fork_secondary_model},
        "subagents": {
            "models": {name: model for name in _SUBAGENT_MODEL_PIN_NAMES},
        },
        "mcp_servers": mcp_servers,
    }


def _toml_escape(value: str) -> str:
    out: list[str] = []
    for ch in value:
        if ch == "\\":
            out.append("\\\\")
        elif ch == '"':
            out.append('\\"')
        elif ch == "\n":
            out.append("\\n")
        elif ch == "\t":
            out.append("\\t")
        elif ch == "\r":
            out.append("\\r")
        elif ord(ch) < 0x20 or ord(ch) == 0x7F:
            # TOML basic strings forbid control chars C0 (< 0x20) AND DEL (0x7F).
            out.append(f"\\u{ord(ch):04x}")
        else:
            out.append(ch)
    return "".join(out)


def _toml_key(key: str) -> str:
    """Render ``key`` as a TOML key: bare when safe, else a quoted basic string.

    A bare key is emitted only for a non-empty ``^[A-Za-z0-9_-]+$`` match (e.g.
    ``model``, ``workbay-handoff-mcp``). Anything else -- a space (``my server``),
    a dot (``a.b`` which would otherwise silently nest into ``[a][b]``), or the
    empty string -- is quoted via :func:`_toml_escape` so it survives the
    merge-don't-clobber round trip with its original meaning.
    """
    if key and _BARE_KEY_RE.match(key):
        return key
    return f'"{_toml_escape(key)}"'


def _is_table_array(value: Any) -> bool:
    return isinstance(value, list) and len(value) > 0 and all(isinstance(item, dict) for item in value)


def _fmt_scalar(value: Any) -> str:
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, str):
        return f'"{_toml_escape(value)}"'
    # tomllib legitimately yields date/datetime/time from a valid operator config
    # (``updated = 2026-01-01``); emit their TOML-native (unquoted) literal.
    # NB: ``datetime.datetime`` subclasses ``datetime.date`` so the combined
    # isinstance covers all three, and this must precede the int/float branch.
    if isinstance(value, (datetime.datetime, datetime.date, datetime.time)):
        return value.isoformat()
    if isinstance(value, (int, float)):
        return str(value)
    if isinstance(value, dict):
        # A dict reaches here only as an element of a MIXED array (e.g.
        # ``x = [1, {a = 1}]``): ``_is_table_array`` is False when items aren't
        # all dicts, so the array is a scalar and its inline table serializes here.
        inner = ", ".join(f"{_toml_key(k)} = {_fmt_scalar(v)}" for k, v in value.items())
        return "{" + inner + "}"
    if isinstance(value, list):
        return "[" + ", ".join(_fmt_scalar(item) for item in value) + "]"
    raise TypeError(f"Unsupported TOML scalar type: {type(value)!r}")


def render_config_toml(config: dict[str, Any], _segments: tuple[str, ...] = ()) -> str:
    """Serialize a (possibly nested) config dict to deterministic TOML text.

    Emits the current table's scalar keys first, then each sub-table under a
    dotted ``[a.b]`` header (recursively). ``_segments`` carries the enclosing
    table path as *already-quoted* key segments (via :func:`_toml_key`), so a
    header is assembled by joining safe segments -- e.g. ``mcp_servers`` +
    ``"my server"`` -> ``[mcp_servers."my server"]`` -- instead of string-joining
    raw names, which would corrupt keys that aren't bare-key-safe.
    """
    scalars: dict[str, Any] = {}
    tables: dict[str, Any] = {}
    table_arrays: dict[str, Any] = {}
    for key, value in config.items():
        if isinstance(value, dict):
            tables[key] = value
        elif _is_table_array(value):
            table_arrays[key] = value
        else:
            scalars[key] = value

    lines: list[str] = []
    for key, value in scalars.items():
        lines.append(f"{_toml_key(key)} = {_fmt_scalar(value)}")
    for key, value in tables.items():
        segments = _segments + (_toml_key(key),)
        header = ".".join(segments)
        if lines and lines[-1] != "":
            lines.append("")
        lines.append(f"[{header}]")
        body = render_config_toml(value, segments)
        if body:
            lines.append(body)
    for key, array in table_arrays.items():
        segments = _segments + (_toml_key(key),)
        header = ".".join(segments)
        for item in array:
            if lines and lines[-1] != "":
                lines.append("")
            lines.append(f"[[{header}]]")
            body = render_config_toml(item, segments)
            if body:
                lines.append(body)
    return "\n".join(lines)


# List-valued keys merged as an order-preserving UNION instead of overlay-wins.
# ``disabled_models`` is additive by nature: the operator's own disables (e.g.
# ``legacy-only``) must survive the managed write, and the managed grok-build
# entries must always be present. Other lists (server ``args``, ...) stay
# overlay-wins — replacing them is the correct pin semantics.
_UNION_LIST_KEYS: frozenset[str] = frozenset({"disabled_models"})


def _union_lists(base: list[Any], overlay: list[Any]) -> list[Any]:
    """Order-preserving union: base entries first, then new overlay entries."""
    merged = list(base)
    for item in overlay:
        if item not in merged:
            merged.append(item)
    return merged


def _deep_merge(base: dict[str, Any], overlay: dict[str, Any]) -> dict[str, Any]:
    """Recursively merge ``overlay`` into ``base`` (overlay wins on scalar keys;
    :data:`_UNION_LIST_KEYS` lists merge as a union so user entries survive)."""
    result = dict(base)
    for key, value in overlay.items():
        existing = result.get(key)
        if isinstance(existing, dict) and isinstance(value, dict):
            result[key] = _deep_merge(existing, value)
        elif key in _UNION_LIST_KEYS and isinstance(existing, list) and isinstance(value, list):
            result[key] = _union_lists(existing, value)
        else:
            result[key] = value
    return result


def merge_config_toml(existing_toml: str | None, config: dict[str, Any]) -> str:
    """Merge ``config`` into an existing config's parsed contents (don't clobber).

    Unmanaged keys the operator set survive; the managed pins (``model``,
    ``models.disabled_models``, ``ui.fork_secondary_model``,
    ``subagents.models``, and each server's attribution env) are forced on.
    ``models.disabled_models`` merges as a union so the operator's own disables
    survive alongside the managed grok-build entries. Absent or malformed
    existing TOML degrades to a fresh render of ``config`` (no raise, warning
    logged) so a corrupt worktree config cannot block lane boot. Returns
    rendered TOML text.
    """
    base: dict[str, Any] = {}
    if existing_toml and existing_toml.strip():
        try:
            base = tomllib.loads(existing_toml)
        except tomllib.TOMLDecodeError as exc:
            # Degrade-path: treat corrupt existing as empty rather than fail lane
            # materialization (mandate 0094 S4 degrade-path), but say so — the
            # operator's config is being discarded, not merged. [RES-13][AGT-10]
            logger.warning(
                "Existing grok lane config is not valid TOML; discarding it and rendering a fresh managed config: %s",
                exc,
            )
    merged = _deep_merge(base, config)
    # The union keeps operator disables, but an operator entry disabling the
    # managed pin itself would let the lane refuse/substitute the pinned model —
    # the one entry the pin semantics must win on. Strip it.
    pinned = merged.get("model")
    disabled = merged.get("models", {}).get("disabled_models")
    if pinned and isinstance(disabled, list) and pinned in disabled:
        logger.warning(
            "Operator disabled_models entry %r conflicts with the managed model pin; removing it.",
            pinned,
        )
        merged["models"]["disabled_models"] = [m for m in disabled if m != pinned]
    return render_config_toml(merged) + "\n"


def _resolve_git_exclude_path(worktree_path: str | Path) -> Path | None:
    """Resolve the exclude file git actually honors for ``worktree_path``.

    Uses ``git rev-parse --git-path info/exclude`` so it works for BOTH a
    regular repo (``.git`` is a directory) and a linked worktree (``.git`` is a
    ``gitdir:`` pointer FILE — ``<worktree>/.git/info/exclude`` does not exist and
    ``mkdir`` under the ``.git`` file would raise). Returns None when the path
    can't be resolved (not a git repo / git unavailable).
    """
    try:
        result = subprocess.run(
            ["git", "-C", str(worktree_path), "rev-parse", "--git-path", "info/exclude"],
            capture_output=True,
            text=True,
            check=False,
        )
    except (OSError, subprocess.SubprocessError):
        return None
    if result.returncode != 0 or not result.stdout.strip():
        return None
    resolved = Path(result.stdout.strip())
    if not resolved.is_absolute():
        resolved = (Path(worktree_path) / resolved).resolve()
    return resolved


def append_git_exclude(worktree_path: str | Path, entry: str) -> bool:
    """Idempotently append ``entry`` to the worktree's effective git exclude file.

    Returns True if written, False if already present or unresolvable. Keeps the
    materialized ``.grok/config.toml`` invisible to the post-turn scope gate
    repo-agnostically (this monorepo gitignores ``.grok/`` but consumer repos may
    not). Resolves the exclude path via git so linked worktrees (``.git`` is a
    file) are handled correctly, not just regular repos.

    ``git rev-parse --git-path info/exclude`` intentionally resolves to git's
    SHARED (common-dir) exclude file -- git has no per-worktree exclude -- so the
    entry is repo-shared across every linked worktree by design. That is fine
    here: the entry (``.grok/config.toml``) is deliberately harmless and
    idempotent, so multiple grok lanes converging on the same shared exclude is a
    no-op after the first write.

    The read-check-append critical section is guarded by an exclusive
    ``fcntl.flock`` on the exclude file handle so two grok lanes bootstrapping
    concurrently can't both observe a missing entry and both append (TOCTOU) --
    the in-function idempotence check is authoritative under the lock. Behavior
    is identical to the unlocked path for the single-caller case.
    """
    exclude_path = _resolve_git_exclude_path(worktree_path)
    if exclude_path is None:
        # Fallback for a plain directory whose ``.git`` is a real dir (or absent);
        # never try to mkdir under a ``.git`` FILE (linked worktree without git).
        dot_git = Path(worktree_path) / ".git"
        if dot_git.is_file():
            return False
        exclude_path = dot_git / "info" / "exclude"
    exclude_path.parent.mkdir(parents=True, exist_ok=True)
    # ``a+`` creates the file if absent and appends on write (O_APPEND forces
    # every write to end); we hold an exclusive lock across read + append so the
    # check-then-write is atomic w.r.t. concurrent lane bootstraps.
    with exclude_path.open("a+", encoding="utf-8") as handle:
        fcntl.flock(handle.fileno(), fcntl.LOCK_EX)
        try:
            handle.seek(0)
            existing_lines = handle.read().splitlines()
            if entry in existing_lines:
                return False
            if existing_lines and existing_lines[-1] != "":
                handle.write("\n")
            handle.write(f"{entry}\n")
            # Flush the userspace buffer BEFORE releasing the lock: otherwise
            # the data reaches the file only at ``with``-exit (after LOCK_UN),
            # so a waiter acquiring the lock in that window still reads the
            # entry as absent and appends a duplicate.
            handle.flush()
        finally:
            fcntl.flock(handle.fileno(), fcntl.LOCK_UN)
    return True


def materialize_grok_lane_config(
    worktree_path: str | Path,
    *,
    model: str,
    fork_secondary_model: str,
    default_agent: str,
    servers: list[dict[str, Any]],
) -> Path:
    """Write (merge-don't-clobber) ``./.grok/config.toml`` into the lane worktree.

    Also appends ``.grok/config.toml`` to ``.git/info/exclude`` so the scope gate
    stays clean. Never touches the operator's global config. Returns the config
    path.
    """
    worktree = Path(worktree_path)
    config_path = worktree / _GROK_CONFIG_RELPATH
    config_path.parent.mkdir(parents=True, exist_ok=True)

    config = build_grok_lane_config(
        model=model,
        fork_secondary_model=fork_secondary_model,
        default_agent=default_agent,
        servers=servers,
    )
    existing = config_path.read_text() if config_path.exists() else None
    if existing is not None and existing.strip():
        try:
            tomllib.loads(existing)
        except tomllib.TOMLDecodeError:
            # merge_config_toml will discard the unparseable operator config
            # (degrade-path); keep a .bak alongside so nothing is lost silently.
            backup_path = config_path.with_name(config_path.name + ".bak")
            try:
                backup_path.write_text(existing, encoding="utf-8")
                logger.warning("Preserved unparseable grok lane config at %s", backup_path)
            except OSError:
                # Preservation is best-effort; a failed backup must not block
                # lane materialization (degrade-path mandate).
                logger.warning("Could not preserve unparseable grok lane config at %s", backup_path)
    config_path.write_text(merge_config_toml(existing, config), encoding="utf-8")

    append_git_exclude(worktree, _GROK_CONFIG_RELPATH)
    append_git_exclude(worktree, _GROK_CONFIG_RELPATH + ".bak")
    return config_path
