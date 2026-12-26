"""Installed hook-surface coherence assessment (internal).

Pure/offline module: ``assess_hook_coherence(target)`` inspects an installed
overlay target and returns findings for the four gate families:

- **resolve-every-script** — every ``command`` path named by a rendered hook
  config must stat through the live symlink chain exactly the way the harness
  resolves it. A config naming a deleted/moved guard script is the incident
  class (internal fallout: stale clone config invoking the
  payload-deleted ``terminal-guard.py`` fail-closed an entire Copilot
  session). ERROR — except on an *unmanaged* config (the same predicate that
  fires ``orphan_hook_config``): workbay disowns that file, so refusing on it
  leaves no in-band repair path. There the finding is still emitted (audited,
  never dropped) but downgraded to WARNING with the adopt/delete remedy
  (upstream REQUEST 2026-08-23).
- **same-snapshot provenance** — the config-bearing and script-bearing
  surfaces (and every other ``SHARED_SURFACES`` mount) must resolve to the
  same snapshot. Mixed mounts (one surface → stale ``.workbay/remote``
  clone, another → live payload) are how the incident substrate formed.
  ERROR for the two hook surfaces, WARN for non-hook shared surfaces (they
  degrade behavior — e.g. a stale ``Makefile.d`` recipe — but cannot
  fail-close a harness).
- **stale-clone** — a surface symlinks into ``.workbay/remote`` whose HEAD
  no longer matches the receipt ``remote_sha``. WARN (offline-only by
  design: a long-lagging clone whose configs still resolve only warns).
- **orphan / hybrid-receipt** — an on-disk hook config absent from BOTH the
  receipt (``surfaces[]``/``configs[]``) and the renderer's expected-output
  map is unmanaged:
  update()/doctor will never refresh or flag it (the consumer
  committed-``.codex/hooks.json`` class). WARN. A
  ``source_kind=package`` receipt whose surfaces nevertheless symlink into a
  ``.workbay/remote`` clone is the hybrid incident substrate. WARN.

No network access anywhere; every probe is local stat/readlink/git-plumbing.
"""

from __future__ import annotations

import json
import os
import re
import shlex
import subprocess
from collections.abc import Iterator
from dataclasses import dataclass
from pathlib import Path

from .claude_settings import iter_hook_guard_registrations
from .harnesses import HARNESSES, PLUGIN_GENERATED_ROOT
from .install import (
    BOOTSTRAP_MANIFEST_NAME,
    CLONE_RELPATH,
    CLONE_SUBDIR,
    SCHEMA_VERSION,
    SHARED_SURFACES,
)

# The two surfaces whose skew can fail-close a harness: hook configs live in
# one, the scripts they invoke in the other.
HOOK_SURFACES: tuple[str, ...] = (".github/hooks", "scripts/hooks")

# Where rendered hook configs are looked for on disk when the renderer seam
# is unavailable. This is a *search* list (enumeration for the resolve gate),
# NOT a managed-set assertion — orphan classification only consults the
# receipt and the renderer's expected-output map.
HOOK_CONFIG_CANDIDATE_GLOBS: tuple[str, ...] = (
    ".github/hooks/*.json",
    ".codex/hooks.json",
    # Claude plugin-tree guard channel (implementation note plan-review pin): every
    # hooks-bearing config the generator materializes under the generated
    # plugin tree.
    ".workbay/generated/plugins/**/hooks*.json",
    # internal: Claude project settings carry SessionStart/etc. The
    # Defect 2 unresolved ``.claude/hooks/ensure-agent-surfaces.sh`` path lived
    # here and was invisible to the resolve gate until this glob landed.
    ".claude/settings*.json",
)

# Wholesale-managed Claude settings (``settings.json``, ``settings.hooks.json``)
# resolve *every* hook command. ``settings.local.json`` is user-owned — resolve
# only entries stamped ``_managed_by: workbay-bootstrap`` ([OBS-04]).
_MANAGED_BY_VALUE = "workbay-bootstrap"

# Receipts created before Claude settings config rows were added did not have
# a configs[] key. Keep these paths known only for that legacy receipt shape;
# current receipts must record each wholesale-managed write explicitly.
_LEGACY_WHOLESALE_CLAUDE_SETTINGS = frozenset({".claude/settings.json", ".claude/settings.hooks.json"})

# Tokens we strip before treating command words as candidate paths.
_INTERPRETERS = frozenset({"python", "python3", "bash", "sh", "uv", "uvx"})
_PYTHON_EXECUTABLE = re.compile(r"python(?:3(?:\.[0-9]+)?)?")
# Harness-provided workspace roots and the portable generator token work in
# both script paths and standalone `cd` arguments.
_WORKSPACE_ROOT_VARIABLES = frozenset(
    {"CLAUDE_PROJECT_DIR", "GROK_WORKSPACE_ROOT", "WORKBAY_ROOT", "REPO_ROOT", "WORKSPACE_ROOT"}
)
_HOOK_PATH_ANCHOR = re.compile(
    r"^(?:\$(?:\{(?P<braced>[A-Za-z_]\w*)\}|(?P<bare>[A-Za-z_]\w*))|\{\{consumer_root\}\})(?=/|$)"
)
_SHELL_SEPARATORS = frozenset({";", "&&", "||", "|", "&"})

# Keep in sync with lane_reaping's _MAX_REGENERABLE_LEDGER_ROOTS. The cap
# counts raw rows across both arrays, including duplicates.
_MAX_PROJECTION_LEDGER_ROWS = 64


def _clone_dir(target: Path) -> Path:
    """``<target>/.workbay/remote`` (single-sourced from install.CLONE_SUBDIR)."""
    return target.joinpath(*CLONE_SUBDIR)


@dataclass(frozen=True)
class CoherenceFinding:
    """One coherence gate outcome.

    ``severity`` is ``error`` or ``warning``. ``path`` is target-relative
    where possible. ``detail`` is the human remediation line.
    """

    kind: str
    severity: str
    path: str
    detail: str

    def as_doctor_finding(self) -> dict[str, str]:
        """Project onto the ``subcommands.Finding`` dict shape (implementation note)."""
        return {
            "kind": self.kind,
            "severity": self.severity,
            "path": self.path,
            "detail": self.detail,
        }


def assess_hook_coherence(
    target: Path,
    *,
    package_root: Path | None = None,
    receipt: dict[str, object] | None = None,
) -> list[CoherenceFinding]:
    """Assess installed hook-surface coherence at ``target``.

    ``package_root`` overrides the workbay-system payload root used for
    package-mode content bucketing (tests / pinned installs), mirroring
    ``install._package_source_root``.
    """
    target = Path(target).resolve()
    findings = assess_projection_ledger(target) if receipt is None else []
    if receipt is not None:
        receipt_available = True
    else:
        loaded = _load_receipt(target)
        # ``None`` means the receipt file is missing or unreadable/corrupt --
        # distinct from "parsed fine and does not mention this path". Only a
        # successfully parsed receipt is evidence that workbay disowns a
        # config; absence of evidence of disowning is not disowning.
        receipt_available = loaded is not None
        receipt = loaded if loaded is not None else {}

    configs = _enumerate_hook_configs(target)
    known = _receipt_known_paths(target, receipt, receipt_available=receipt_available)

    for config in configs:
        rel = config.relative_to(target).as_posix()
        resolve_findings = _resolve_every_script(target, config, rel)
        # User-owned Claude local settings are intentionally outside the
        # receipt / renderer map; do not orphan-warn them ([OBS-04]). Managed-
        # stamped entries inside them are still resolve-checked at ERROR.
        if _is_user_owned_claude_settings(rel):
            findings.extend(resolve_findings)
            continue
        if _is_receipt_known(rel, known):
            findings.extend(resolve_findings)
        else:
            # Unmanaged config -- the orphan_hook_config predicate. workbay
            # disowns the file (update()/doctor never refresh it), so an
            # unresolved command in it must not fail-close install/update:
            # downgrade to warning and name the in-band remedy, keeping the
            # audit content intact (upstream REQUEST 2026-08-23).
            #
            # The downgrade requires a PARSED receipt that omits the config
            # (a true orphan). A missing/corrupt receipt on an installed
            # target proves nothing about disowning, so the finding keeps
            # error severity there -- doctor/CI must fail-close rather than
            # let the session fail-close at runtime (review r1 W1).
            if receipt_available:
                findings.extend(_downgrade_unmanaged_unresolved(finding) for finding in resolve_findings)
            else:
                findings.extend(resolve_findings)
            findings.append(
                CoherenceFinding(
                    kind="orphan_hook_config",
                    severity="warning",
                    path=rel,
                    detail=(
                        "hook config exists on disk but is unknown to the "
                        "install receipt and the renderer's expected outputs; "
                        "update()/doctor will never refresh or flag it once "
                        "it goes stale. Adopt it into a managed surface or "
                        "delete it."
                    ),
                )
            )

    findings.extend(_duplicate_hook_guard_gate(target))
    findings.extend(_same_snapshot_gate(target, receipt, package_root))
    findings.extend(_stale_clone_gate(target, receipt))
    findings.extend(_hybrid_receipt_gate(target, receipt))
    findings.extend(_owner_repo_bare_gate(target))
    return findings


def _projection_git(target: Path, *args: str, stdin: bytes | None = None) -> subprocess.CompletedProcess[bytes]:
    return subprocess.run(  # noqa: S603 -- offline Git plumbing with fixed commands
        ["git", *args],  # noqa: S607 -- Git is selected from the normal bootstrap PATH
        cwd=target,
        input=stdin,
        capture_output=True,
        check=False,
        timeout=10,
    )


def _committed_projection_ledger(target: Path) -> bytes | None:
    if not (target / ".git").exists():
        return None
    revision = f"HEAD:{BOOTSTRAP_MANIFEST_NAME}"
    committed = _projection_git(target, "show", revision)
    if committed.returncode == 0:
        return committed.stdout
    if not (target / BOOTSTRAP_MANIFEST_NAME).exists():
        # Only a successful tree query establishes the ledger is absent.
        present = _projection_git(target, "ls-tree", "HEAD", "--", BOOTSTRAP_MANIFEST_NAME)
        if present.returncode == 0 and not present.stdout:
            return None
    message = f"git show {revision} exited with status {committed.returncode}"
    raise ValueError(message)


def _projection_ledger_arrays(ledger: dict[str, object]) -> tuple[list[object], list[object]]:
    version = ledger.get("schema_version")
    if type(version) is not int or version != SCHEMA_VERSION:
        message = f"unsupported bootstrap ledger schema version {version!r}"
        raise ValueError(message)
    surfaces, configs = ledger.get("surfaces"), ledger.get("configs")
    if not isinstance(surfaces, list) or not isinstance(configs, list):
        message = "bootstrap ledger surfaces and configs must be arrays"
        raise TypeError(message)
    _validate_projection_ledger_size(surfaces, configs)
    return surfaces, configs


def _validate_projection_ledger_size(surfaces: list[object], configs: list[object]) -> None:
    count = len(surfaces) + len(configs)
    if count > _MAX_PROJECTION_LEDGER_ROWS:
        message = f"bootstrap ledger has {count} projection rows, exceeding the reclaim limit of {_MAX_PROJECTION_LEDGER_ROWS}"
        raise ValueError(message)


def _ignored_harness_projections(target: Path) -> list[str]:
    paths: set[str] = set()
    for adapter in HARNESSES.values():
        paths.update(adapter.marketplace_paths())
        paths.update(adapter.materialized_paths())
        if adapter.activation_path is not None:
            paths.add(adapter.activation_path.as_posix())
    if not paths:
        return []
    stdin = ("\0".join(sorted(paths)) + "\0").encode()
    ignored = _projection_git(target, "check-ignore", "--no-index", "-z", "--stdin", stdin=stdin)
    if ignored.returncode not in (0, 1):
        raise ValueError(ignored.stderr.decode(errors="replace").strip())
    return ignored.stdout.decode().split("\0")


def assess_projection_ledger(target: Path, *, ledger: dict[str, object] | None = None) -> list[CoherenceFinding]:
    """Check ignored harness projections against the ledger used for reclaim.

    By default inspect HEAD, as reclaim does. Tests may supply a candidate
    ledger to check a proposed commit. Consumer installs with no committed
    ledger are outside this check.
    """
    try:
        if ledger is None:
            committed = _committed_projection_ledger(target)
            if committed is None:
                return []
            ledger = json.loads(committed)
        if not isinstance(ledger, dict):
            return [_projection_ledger_unchecked("bootstrap ledger must be a JSON object")]
        surface_rows, config_rows = _projection_ledger_arrays(ledger)
        if ledger.get("profile") in ("minimal", "lifecycle"):
            return []
        ignored = _ignored_harness_projections(target)
    except (OSError, TypeError, ValueError, subprocess.SubprocessError) as exc:
        return [_projection_ledger_unchecked(str(exc))]

    def declared_paths(entries: list[object]) -> set[str]:
        return {
            row["path"].rstrip("/") for row in entries if isinstance(row, dict) and isinstance(row.get("path"), str)
        }

    # A group config such as .cursor names an activation receipt. Its on-disk
    # members need their own declarations or coverage by a surface root.
    configs = declared_paths(config_rows)
    roots = declared_paths(surface_rows)
    return [
        CoherenceFinding(
            "undeclared_ignored_projection",
            "warning",
            path,
            f"ignored harness projection is missing from the committed {BOOTSTRAP_MANIFEST_NAME}; "
            "refresh the bootstrap ledger and commit the declaration",
        )
        for path in ignored
        if path and path not in configs and not any(path == root or path.startswith(root + "/") for root in roots)
    ]


def _projection_ledger_unchecked(reason: str) -> CoherenceFinding:
    return CoherenceFinding(
        "projection_ledger_unchecked",
        "warning",
        BOOTSTRAP_MANIFEST_NAME,
        f"cannot check ignored harness projections: {reason}",
    )


# --- enumeration -----------------------------------------------------------


def _enumerate_hook_configs(target: Path) -> list[Path]:
    """Rendered hook configs to assess, discovered on disk.

    Primary source SHOULD be the internal ``_expected_hooks_outputs``
    renderer seam so the list stays single-sourced with generation; that seam
    is consulted by ``_expected_renderer_outputs`` below when the installed
    payload carries it. Discovery must additionally sweep the candidate
    globs regardless: coherence runs against already-installed targets whose
    payload may predate the seam, and the orphan gate exists precisely to
    catch configs NO source claims.
    """
    found: dict[Path, None] = {}
    for pattern in HOOK_CONFIG_CANDIDATE_GLOBS:
        for hit in sorted(target.glob(pattern)):
            if hit.is_file():
                found[hit] = None
    for rel in _expected_renderer_outputs(target):
        candidate = target / rel
        if candidate.is_file():
            found[candidate] = None
    return list(found)


def _expected_renderer_outputs(target: Path) -> list[str]:
    """Target-relative hook-config paths the installed renderer expects.

    Probes the internal ``_expected_hooks_outputs`` seam in the
    target's installed ``scripts/generate_agent_workflows.py``. Returns
    ``[]`` when the script or seam is absent (pre-seam payloads) or the
    probe fails for any reason — enumeration then rests on the candidate
    globs alone. Best-effort by design; never raises.
    """
    script = target / "scripts" / "generate_agent_workflows.py"
    if not script.is_file():
        return []
    probe = (
        "import importlib.util, json, sys\n"
        f"spec = importlib.util.spec_from_file_location('gaw', {str(script)!r})\n"
        "mod = importlib.util.module_from_spec(spec)\n"
        "spec.loader.exec_module(mod)\n"
        "fn = getattr(mod, '_expected_hooks_outputs', None)\n"
        "if fn is None:\n"
        "    print('[]')\n"
        "else:\n"
        f"    out = fn({str(target)!r})\n"
        "    print(json.dumps(sorted(str(k) for k in out)))\n"
    )
    from workbay_bootstrap.external import run_external

    try:
        proc = run_external(
            ["python3", "-c", probe],
            call_class="probe",
            check=True,
            capture_output=True,
            text=True,
        )
        return [str(p) for p in json.loads(proc.stdout or "[]")]
    except Exception:  # noqa: BLE001 — best-effort seam probe
        return []


def _load_receipt(target: Path) -> dict[str, object] | None:
    """Parsed bootstrap receipt, or ``None`` when the file is missing or
    unreadable/corrupt. Callers must treat ``None`` as "no receipt evidence
    either way" -- never as an empty (config-disowning) receipt."""
    from workbay_protocol.bootstrap_ledger_view import load_ledger_view

    try:
        loaded = load_ledger_view(target)
    except (OSError, ValueError):
        return None
    return loaded if isinstance(loaded, dict) else None


def _receipt_known_paths(
    target: Path,
    receipt: dict[str, object],
    *,
    receipt_available: bool,
) -> set[str]:
    known: set[str] = set()
    for key in ("surfaces", "configs"):
        entries = receipt.get(key)
        if not isinstance(entries, list):
            continue
        for entry in entries:
            if isinstance(entry, dict) and entry.get("path"):
                known.add(str(entry["path"]))
    if receipt_available and "configs" not in receipt:
        known.update(_LEGACY_WHOLESALE_CLAUDE_SETTINGS)
    known.update(_expected_renderer_outputs(target))
    return known


def _is_receipt_known(rel: str, known: set[str]) -> bool:
    if rel in known:
        return True
    # A config under a receipt-managed surface directory is managed by that
    # surface (e.g. .github/hooks/terminal-guard.json under .github/hooks).
    return any(rel.startswith(prefix + "/") for prefix in known)


# The concrete remedy appended to a downgraded unmanaged-config finding.
# ``workbay install`` adopts the payload copy of the sidecar (see
# ``claude_settings.adopt_payload_settings_hooks``), so re-running install is a
# real in-band repair, not aspiration.
_UNMANAGED_UNRESOLVED_REMEDY = (
    " This config is not receipt-managed (see orphan_hook_config), so the "
    "running harness does not load a workbay-owned copy of it: re-run "
    "`workbay install` to adopt the managed copy, or delete the stale file."
)


def _downgrade_unmanaged_unresolved(finding: CoherenceFinding) -> CoherenceFinding:
    """Project a ``hook_command_unresolved`` finding on an unmanaged config
    down to ``warning``, appending the adopt/delete remedy. Other kinds pass
    through unchanged (defensive; the resolve gate emits only this kind)."""
    if finding.kind != "hook_command_unresolved":
        return finding
    return CoherenceFinding(
        kind=finding.kind,
        severity="warning",
        path=finding.path,
        detail=finding.detail + _UNMANAGED_UNRESOLVED_REMEDY,
    )


# --- duplicate hook guard gate (GH #73) --------------------------------------

_CLAUDE_SETTINGS_REL = ".claude/settings.json"
_CLAUDE_SETTINGS_LOCAL_REL = ".claude/settings.local.json"


def _read_claude_settings_document(path: Path) -> object:
    """Parsed settings JSON, or ``None`` when absent/unreadable.

    Unreadable/corrupt configs are already reported at error severity by the
    resolve gate (``hook_command_unresolved``), so this gate does not double-
    report them.
    """
    try:
        return json.loads(path.read_text())
    except (OSError, ValueError):
        return None


def _duplicate_hook_guard_gate(target: Path) -> list[CoherenceFinding]:
    """Flag a guard registered in both Claude settings files (or twice locally).

    Claude Code merges ``settings.json`` and ``settings.local.json`` hooks, so a
    guard registered for the same ``(stage, matcher, guard_script)`` in both —
    regardless of launcher spelling — runs twice per matching tool call,
    doubling hook latency and tripping per-hook timeouts on loaded hosts.

    Recognition is delegated to the single canonical helper
    ``claude_settings.hook_guard_script_identity`` (via
    ``iter_hook_guard_registrations``), the same one update-time pruning uses:
    only managed wrapper paths, supported ``_run_guard.py`` options and guard
    scripts inside managed hook directories count, so consumer wrappers (e.g.
    ``tools/_run_guard.py --audit ...``) are never reported as duplicates.
    """
    local = _read_claude_settings_document(target / _CLAUDE_SETTINGS_LOCAL_REL)
    if local is None:
        return []
    project = _read_claude_settings_document(target / _CLAUDE_SETTINGS_REL)
    project_registrations = set(iter_hook_guard_registrations(project))
    local_counts: dict[tuple[str, str, str], int] = {}
    for registration in iter_hook_guard_registrations(local):
        local_counts[registration] = local_counts.get(registration, 0) + 1
    findings: list[CoherenceFinding] = []
    for (stage, matcher, script), count in local_counts.items():
        in_project = (stage, matcher, script) in project_registrations
        if not in_project and count < 2:
            continue
        where = (
            f"in both {_CLAUDE_SETTINGS_REL} and {_CLAUDE_SETTINGS_LOCAL_REL}"
            if in_project
            else f"{count} times in {_CLAUDE_SETTINGS_LOCAL_REL}"
        )
        findings.append(
            CoherenceFinding(
                kind="duplicate_hook_guard",
                severity="warning",
                path=_CLAUDE_SETTINGS_LOCAL_REL,
                detail=(
                    f"{stage} hook guard {script!r} (matcher {matcher!r}) is registered {where}; "
                    "Claude Code runs every copy, so each matching tool call pays the guard "
                    "more than once and can hit hook timeouts. Run `workbay-bootstrap update` "
                    "to prune superseded managed copies, or delete the duplicate entry from "
                    f"{_CLAUDE_SETTINGS_LOCAL_REL}."
                ),
            )
        )
    return findings


# --- resolve-every-script gate ---------------------------------------------


def _is_user_owned_claude_settings(rel: str) -> bool:
    """True for ``.claude/settings.local.json`` (user-owned residual/adapter file)."""
    return Path(rel).name == "settings.local.json"


def _filter_managed_hook_entries(data: object) -> object:
    """Keep only array entries stamped ``_managed_by: workbay-bootstrap``.

    Used for user-owned ``settings.local.json`` so consumer-authored hooks
    (no stamp) are never resolve-checked ([OBS-04]). Nested Claude shape::

        {"hooks": {"SessionStart": [{"_managed_by": "...", "hooks": [...]}]}}

    Flat harness shapes with a top-level ``command`` are kept only when the
    entry itself carries the managed stamp.
    """
    if not isinstance(data, dict):
        return data
    hooks = data.get("hooks")
    if not isinstance(hooks, dict):
        return data
    filtered_stages: dict[str, list[object]] = {}
    for stage, entries in hooks.items():
        if not isinstance(entries, list):
            continue
        kept: list[object] = []
        for entry in entries:
            if isinstance(entry, dict) and entry.get("_managed_by") == _MANAGED_BY_VALUE:
                kept.append(entry)
        if kept:
            filtered_stages[stage] = kept
    out = dict(data)
    out["hooks"] = filtered_stages
    return out


def _resolve_every_script(target: Path, config: Path, rel: str) -> list[CoherenceFinding]:
    try:
        data = json.loads(config.read_text())
    except (OSError, ValueError) as exc:
        return [
            CoherenceFinding(
                kind="hook_command_unresolved",
                severity="error",
                path=rel,
                detail=f"hook config unreadable as JSON: {exc}",
            )
        ]
    # internal managed-scoping: wholesale Claude settings → all
    # commands; user-owned settings.local.json → managed entries only.
    # Other harness configs are unchanged (full resolve).
    if _is_user_owned_claude_settings(rel):
        data = _filter_managed_hook_entries(data)
    plugin_config = config.name == "hooks.json" and config.is_relative_to(target.joinpath(*PLUGIN_GENERATED_ROOT[:-1]))
    plugin_root = config.parent if plugin_config else None
    agy_runner = (
        plugin_root / "hooks" / "run.py"
        if plugin_root is not None and plugin_root.name == HARNESSES["agy-cli"].tree_dir_name
        else None
    )
    findings: list[CoherenceFinding] = []
    for command in _iter_command_strings(data):
        for args, cwd in _hook_invocations(command, workspace=target, initial_dir=plugin_root or target):
            handler_index = -1
            first_script_path = True
            for index, token in _command_path_tokens(args):
                if index <= handler_index:
                    continue
                explicit_python = index == 0 and _PYTHON_EXECUTABLE.fullmatch(Path(token).name) is not None
                root = cwd
                if root is None:
                    in_plugin = explicit_python or agy_runner is not None or token.startswith(("./", "../"))
                    root = plugin_root if plugin_root is not None and in_plugin else target
                anchored = _hook_path_root(token, workspace=target, cwd=root)
                if anchored is None:
                    continue
                root, candidate = anchored
                command_path = root / candidate
                if explicit_python:
                    if not (os.access(command_path, os.X_OK) and command_path.is_file()):
                        findings.append(
                            _unresolved_hook_command(rel, command, f"cannot execute Python interpreter {command_path}")
                        )
                    continue
                resolved = command_path.resolve()
                if not resolved.exists():
                    findings.append(
                        _unresolved_hook_command(
                            rel, command, f"names {candidate!r} which does not resolve from {root} (checked {resolved})"
                        )
                    )
                if first_script_path and resolved == agy_runner:
                    handler_index = index + 1
                    while handler_index < len(args):
                        option, equals, _ = args[handler_index].partition("=")
                        if option not in {"--event", "--tools"}:
                            break
                        handler_index += 1 if equals else 2
                    handler = args[handler_index] if handler_index < len(args) else ""
                    problem = _agy_handler_lookup_problem(target, handler)
                    if problem is not None:
                        findings.append(_unresolved_hook_command(rel, command, problem))
                first_script_path = False
    return findings


def _unresolved_hook_command(rel: str, command: str, problem: str) -> CoherenceFinding:
    return CoherenceFinding(
        kind="hook_command_unresolved",
        severity="error",
        path=rel,
        detail=f"command {command!r} {problem}. Regenerate the config or restore the script.",
    )


def _agy_handler_lookup_problem(target: Path, handler: str) -> str | None:
    from workbay_system.payload.scripts.hooks._agy_hook_adapter import (  # type: ignore[import-untyped]
        resolve_hook_script,
    )

    try:
        resolve_hook_script(target, handler)
    except (OSError, ValueError) as exc:
        return f"cannot resolve agy handler {target / 'scripts' / 'hooks' / handler}: {exc}"
    return None


def _iter_command_strings(node: object) -> list[str]:
    """Every ``"command": "<str>"`` value anywhere in the config (flat VS
    Code shape and nested Claude ``hooks[]`` shape alike)."""
    commands: list[str] = []
    if isinstance(node, dict):
        for key, value in node.items():
            if key == "command" and isinstance(value, str):
                commands.append(value)
            else:
                commands.extend(_iter_command_strings(value))
    elif isinstance(node, list):
        for item in node:
            commands.extend(_iter_command_strings(item))
    return commands


def _hook_path_root(token: str, *, workspace: Path, cwd: Path) -> tuple[Path, str] | None:
    anchor = _HOOK_PATH_ANCHOR.match(token)
    if anchor is None:
        return cwd, token
    name = anchor.group("braced") or anchor.group("bare")
    suffix = token[anchor.end() :]
    if name is None or name in _WORKSPACE_ROOT_VARIABLES:
        return workspace, suffix.lstrip("/")
    value = os.environ.get(name)
    # The harness may supply its own environment when it runs the hook.
    return (cwd, value + suffix) if value else None


def _hook_invocations(
    command: str, *, workspace: Path, initial_dir: Path, cwd: Path | None = None
) -> Iterator[tuple[list[str], Path | None]]:
    """Read simple shell invocations, tracking literal or workspace-root `cd`."""
    try:
        lexer = shlex.shlex(command, posix=True, punctuation_chars=";&|")
        lexer.whitespace_split = True
        lexer.commenters = ""
        words = list(lexer)
    except ValueError:
        return
    segment: list[str] = []
    for index, word in enumerate([*words, ";"]):
        if word not in _SHELL_SEPARATORS:
            segment.append(word)
            continue
        if not segment:
            continue
        executable, *args = segment
        segment = []
        if executable == "cd":
            if args[:1] == ["--"]:
                args = args[1:]
            # An exit arm leaves subsequent commands reachable only after cd succeeds.
            exits_on_failure = word == "||" and words[index + 1 : index + 2] == ["exit"]
            if len(args) == 1 and (word in {";", "&&"} or exits_on_failure):
                anchored = _hook_path_root(args[0], workspace=workspace, cwd=cwd or initial_dir)
                if anchored is not None:
                    root, directory = anchored
                    cwd = root / directory
            continue
        if executable == "exec" and args:
            executable, *args = args
        if executable in {"sh", "bash"} and len(args) >= 2 and args[0] == "-c":
            script = re.sub(r"\$\([^)]*\)", "", args[1])
            yield from _hook_invocations(script, workspace=workspace, initial_dir=initial_dir, cwd=cwd)
        else:
            yield [executable, *args], cwd


def _command_path_tokens(args: list[str]) -> Iterator[tuple[int, str]]:
    """Yield executable, script and wrapper argument paths with their original positions."""
    for index, word in enumerate(args):
        if word not in _INTERPRETERS and not word.startswith("-") and ("/" in word or word.endswith((".py", ".sh"))):
            yield index, word


# --- same-snapshot provenance gate ------------------------------------------


def _comparable(a: str, b: str) -> bool:
    """Whether two provenance keys carry the same KIND of evidence.

    Mount identities (``clone:``/``link:`` — where a symlink actually
    resolves) are comparable with each other: differing mounts are the
    incident substrate. Content buckets (``package:`` — a copied surface
    matching the installed payload) are comparable with each other. A mount
    key vs a content bucket is inconclusive — a git_overlay install
    legitimately mixes clone symlinks with carved per-file copies of the
    SAME snapshot, and content cannot prove mount divergence.
    """
    mount = ("clone:", "link:")
    a_mount = a.startswith(mount)
    b_mount = b.startswith(mount)
    return a_mount == b_mount


def _receipt_local_surfaces(receipt: dict[str, object]) -> set[str]:
    """Surface paths the receipt classifies as operator-owned (``source='local'``).

    Install deliberately preserves foreign symlinks (raw target outside
    ``.workbay/remote``) and records them as ``local`` — the operator owns
    that mount, so cross-surface snapshot divergence is a WARN, never an
    install-aborting ERROR.
    """
    local: set[str] = set()
    entries = receipt.get("surfaces")
    if not isinstance(entries, list):
        return local
    for entry in entries:
        if isinstance(entry, dict) and entry.get("source") == "local" and entry.get("path"):
            local.add(str(entry["path"]))
    return local


def _same_snapshot_gate(target: Path, receipt: dict[str, object], package_root: Path | None) -> list[CoherenceFinding]:
    keys: dict[str, str | None] = {}
    for surface in SHARED_SURFACES:
        path = target / surface
        if path.exists() or path.is_symlink():
            keys[surface] = _provenance_key(target, path, package_root)

    local_owned = _receipt_local_surfaces(receipt)
    present_hooks = [s for s in HOOK_SURFACES if s in keys]
    managed_hooks = [s for s in present_hooks if s not in local_owned]
    findings: list[CoherenceFinding] = []

    hook_keys = {s: keys[s] for s in managed_hooks}
    derived = [k for k in hook_keys.values() if k is not None]
    distinct_hook = set(derived)
    if len(distinct_hook) > 1 and _comparable(*sorted(distinct_hook)[:2]):
        findings.append(
            CoherenceFinding(
                kind="hook_surface_skew",
                severity="error",
                path=", ".join(managed_hooks),
                detail=(
                    "config-bearing and script-bearing hook surfaces resolve "
                    f"to different snapshots: {hook_keys}. A config in one "
                    "can name a script deleted from the other (the "
                    "terminal-guard incident). Repoint both surfaces at the "
                    "same snapshot."
                ),
            )
        )

    # Operator-owned (receipt source='local') hook surfaces: divergence from
    # the managed snapshot is deliberate — the operator mounted their own
    # content — so it can never abort install/update. Still worth a WARN:
    # managed configs naming scripts inside an operator mount (or vice versa)
    # re-create the incident shape under operator ownership.
    if len(distinct_hook) == 1:
        reference = next(iter(distinct_hook))
        for surface in present_hooks:
            if surface in managed_hooks:
                continue
            key = keys.get(surface)
            if key is not None and key != reference and _comparable(key, reference):
                findings.append(
                    CoherenceFinding(
                        kind="hook_surface_skew",
                        severity="warning",
                        path=surface,
                        detail=(
                            "receipt classifies this hook surface as "
                            f"operator-owned (source='local'); it resolves to "
                            f"snapshot {key!r} while the managed hook surfaces "
                            f"resolve to {reference!r}. Hook configs in managed "
                            "surfaces must not name scripts inside this mount "
                            "(and vice versa) or a deletion on either side "
                            "fail-closes the harness."
                        ),
                    )
                )

    # Non-hook shared surfaces: compare against the hook surfaces' snapshot
    # (when unanimous). Skew degrades behavior (stale Makefile.d recipes,
    # stale contracts) but cannot fail-close a harness — WARN.
    if len(distinct_hook) == 1:
        reference = next(iter(distinct_hook))
        for surface, key in keys.items():
            if surface in HOOK_SURFACES or key is None:
                continue
            if key != reference and _comparable(key, reference):
                findings.append(
                    CoherenceFinding(
                        kind="hook_surface_skew",
                        severity="warning",
                        path=surface,
                        detail=(
                            f"shared surface resolves to snapshot {key!r} "
                            f"while the hook surfaces resolve to "
                            f"{reference!r}; mixed-provenance mounts serve "
                            "stale content (e.g. a stale Makefile.d recipe) "
                            "even when hooks stay coherent."
                        ),
                    )
                )
    return findings


def _provenance_key(target: Path, path: Path, package_root: Path | None) -> str | None:
    """Snapshot identity for one mounted surface.

    - symlink into ``.workbay/remote`` → ``clone:<HEAD sha>``
    - symlink elsewhere → ``link:<snapshot root>`` — the resolved path with
      the surface's own relpath suffix stripped, so two surfaces mounted
      from one payload root (``payload/.github/hooks`` and
      ``payload/scripts/hooks``) share one key (e.g. the self-host tracked
      in-tree payload symlink — implementation note S3)
    - real dir/file under package mode → content-hash bucket against the
      installed package payload (implementation note machinery): ``package:<version>``
      when identical, else ``content:<digest>``
    - ``None`` when no key can be derived (caller skips, never guesses)
    """
    remote_root = _clone_dir(target).resolve()
    if path.is_symlink():
        resolved = path.resolve()
        if str(resolved).startswith(str(remote_root) + "/") or resolved == remote_root:
            head = _clone_head(target)
            return f"clone:{head}" if head else f"clone:{remote_root}"
        rel = path.relative_to(target).as_posix()
        text = str(resolved)
        if text.endswith("/" + rel):
            text = text[: -(len(rel) + 1)]
        # Portability: a mount into the checkout's OWN tree (the self-host
        # in-tree payload) is checkout-relative by nature. Recording its
        # absolute path poisons the TRACKED manifest for every other checkout —
        # a worktree dogfood-commit stamps that worktree's path onto main, so a
        # later checkout (or the primary, once the worktree is torn down) reads
        # a dead path. Emit a path relative to `target` so the receipt is
        # checkout-independent; the live cross-surface skew comparison in
        # `_same_snapshot_gate` stays consistent (one relative root per
        # checkout). Genuinely-external mounts keep the absolute form.
        try:
            target_root = str(target.resolve())
        except OSError:
            target_root = str(target)
        if text == target_root:
            text = "."
        elif text.startswith(target_root + "/"):
            text = text[len(target_root) + 1 :]
        return f"link:{text}"
    if not path.exists():
        return None
    return _content_bucket(target, path, package_root)


def _content_bucket(target: Path, path: Path, package_root: Path | None) -> str | None:
    """``package:<version>`` when the copied surface matches the installed
    package payload byte-for-byte (implementation note ``_hash_local_files`` machinery),
    else ``None``.

    Deliberately NOT a raw content digest: two different surfaces always hold
    different files, so digest comparison across surfaces would fabricate
    skew for every consumer-modified copy. Unmatched content is inconclusive
    — the caller skips it rather than guessing.
    """
    from .install import _package_source_root, _package_version
    from .subcommands import _hash_local_files

    local_index = _hash_local_files(path)
    if local_index is None:
        return None
    try:
        source_root = _package_source_root(package_root)
    except FileNotFoundError:
        return None
    rel = path.relative_to(target).as_posix()
    payload_equiv = source_root / rel
    if payload_equiv.exists():
        payload_index = _hash_local_files(payload_equiv)
        if payload_index is not None and payload_index == local_index:
            return f"package:{_package_version(source_root)}"
    return None


def _clone_head(target: Path) -> str | None:
    clone = _clone_dir(target)
    if not (clone / ".git").exists():
        return None
    from workbay_bootstrap.external import run_external

    try:
        return run_external(
            ["git", "-C", str(clone), "rev-parse", "HEAD"],
            call_class="git",
            check=True,
            capture_output=True,
            text=True,
        ).stdout.strip()
    except (OSError, subprocess.CalledProcessError):
        return None


# --- stale-clone + hybrid-receipt gates --------------------------------------


def _surfaces_into_clone(target: Path, receipt: dict[str, object]) -> list[str]:
    remote_root = _clone_dir(target).resolve()
    into: list[str] = []
    entries = receipt.get("surfaces")
    if not isinstance(entries, list):
        return into
    for entry in entries:
        if not (isinstance(entry, dict) and entry.get("path")):
            continue
        surface = target / str(entry["path"])
        if surface.is_symlink():
            resolved = surface.resolve()
            if str(resolved).startswith(str(remote_root) + "/"):
                into.append(str(entry["path"]))
    return into


def _stale_clone_gate(target: Path, receipt: dict[str, object]) -> list[CoherenceFinding]:
    recorded = receipt.get("remote_sha")
    if not recorded:
        return []
    linked = _surfaces_into_clone(target, receipt)
    if not linked:
        return []
    head = _clone_head(target)
    if head and head != recorded:
        return [
            CoherenceFinding(
                kind="clone_stale",
                severity="warning",
                path=CLONE_RELPATH,
                detail=(
                    f"clone HEAD {head[:12]} != receipt remote_sha "
                    f"{str(recorded)[:12]} while surfaces "
                    f"{linked} symlink into it; rerun update to refresh "
                    "(offline check — nothing was fetched)."
                ),
            )
        ]
    return []


def _hybrid_receipt_gate(target: Path, receipt: dict[str, object]) -> list[CoherenceFinding]:
    if str(receipt.get("source_kind") or "git_overlay") != "package":
        return []
    linked = _surfaces_into_clone(target, receipt)
    if not linked:
        return []
    return [
        CoherenceFinding(
            kind="hybrid_receipt",
            severity="warning",
            path=", ".join(linked),
            detail=(
                "receipt says source_kind=package but these surfaces still "
                "symlink into the .workbay/remote clone — the mixed-"
                "provenance substrate of the terminal-guard incident. "
                "Reinstall so package mode owns every surface, or re-adopt "
                "as git_overlay."
            ),
        )
    ]


# --- owner-repo bare probe (internal) -------------------------------


def _resolve_owner_repo_root(target: Path) -> Path | None:
    """Return the primary/owner git root for ``target`` (parent of common-dir)."""
    from workbay_bootstrap.external import run_external

    try:
        proc = run_external(
            ["git", "-C", str(target), "rev-parse", "--git-common-dir"],
            call_class="git",
            check=True,
            capture_output=True,
            text=True,
        )
        common = Path(proc.stdout.strip())
        if not common.is_absolute():
            common = (target / common).resolve()
        # For a normal repo/worktree the common dir is `<root>/.git`, so the owner
        # root is its parent. For a CANONICAL bare repo (`project.git` is itself the
        # gitdir, no `.git` subdir) rev-parse returns that bare dir directly — taking
        # `.parent` would overshoot to the containing directory and read bareness /
        # the manifest from the wrong (possibly foreign) repo.
        if common.name == ".git":
            return common.parent
        return common
    except (OSError, subprocess.CalledProcessError, subprocess.TimeoutExpired):
        # ``run_external`` raises ``ExternalCallTimeout`` (a ``TimeoutExpired``
        # subclass) on a hung git; fail open so ``doctor`` degrades, never crashes.
        return None


def _is_bare_repository(repo_root: Path) -> bool | None:
    from workbay_bootstrap.external import run_external

    try:
        proc = run_external(
            ["git", "-C", str(repo_root), "rev-parse", "--is-bare-repository"],
            call_class="git",
            check=True,
            capture_output=True,
            text=True,
        )
        value = proc.stdout.strip()
        if value == "true":
            return True
        if value == "false":
            return False
        return None
    except (OSError, subprocess.CalledProcessError, subprocess.TimeoutExpired):
        # See ``_resolve_owner_repo_root``: a hung git raises ``TimeoutExpired``.
        return None


def _target_relative_path(target: Path, path: Path) -> str:
    try:
        return path.relative_to(target).as_posix()
    except ValueError:
        return path.as_posix()


# Every bootstrap install kind writes its manifest at a WORKING-TREE root and
# checks a tree out there — bootstrap never installs into a bare repo. So any of
# these markers at a now-bare owner root is the contradiction (not just the
# self-host ``worktree`` kind; a consumer ``git_overlay`` install whose root went
# bare is the dominant field case and equally impossible for bootstrap to produce).
_WORKING_TREE_INSTALL_KINDS = frozenset({"worktree", "git_overlay", "package"})


def _records_worktree_install_at(owner: Path) -> bool:
    """True when the owner-root manifest records a working-tree install kind."""
    manifest = _load_receipt(owner) or {}
    return str(manifest.get("source_kind") or "") in _WORKING_TREE_INSTALL_KINDS


def _owner_repo_bare_gate(target: Path) -> list[CoherenceFinding]:
    """Detect a bare owner/primary repo (implementation note, ``owner_repo_bare``).

    Bare-primary + all-linked-worktrees is legitimate git, so bareness alone is
    a warning with a runbook pointer. Severity **error** only when the owner
    is bare AND the bootstrap manifest at that root records a working-tree install
    (``source_kind`` in worktree/git_overlay/package) — a contradiction bootstrap
    never produces.
    """
    owner = _resolve_owner_repo_root(target)
    if owner is None:
        return []
    if _is_bare_repository(owner) is not True:
        return []
    rel = _target_relative_path(target, owner)
    if _records_worktree_install_at(owner):
        return [
            CoherenceFinding(
                kind="owner_repo_bare",
                severity="error",
                path=rel,
                detail=(
                    "owner/primary repo reports bare while "
                    f"{BOOTSTRAP_MANIFEST_NAME} at that root records a "
                    "working-tree install (source_kind in "
                    "worktree/git_overlay/package); bootstrap never produces this "
                    "state — inspect for a core.bare=true leak in the shared git "
                    "config and restore the owner repo per lifecycle-recovery.md "
                    "(Restore: owner repo wrongly bare)."
                ),
            )
        ]
    return [
        CoherenceFinding(
            kind="owner_repo_bare",
            severity="warning",
            path=rel,
            detail=(
                "owner/primary repo reports bare; a bare primary with "
                "linked worktrees can be legitimate, but if git operations "
                "fail with 'this operation must be run in a work tree' restore "
                "the owner repo per lifecycle-recovery.md "
                "(Restore: owner repo wrongly bare)."
            ),
        )
    ]


# --- CLI gate entry point (make check-harness-coherence) ---------------------


def main(argv: list[str] | None = None) -> int:
    """Gate entry point: ``python -m workbay_bootstrap.coherence [target]``.

    Prints every finding; exits 1 when any ``error``-severity finding exists
    (warnings alone stay green so the offline-only stale-clone / hybrid rows
    never block CI — implementation note severity contract).
    """
    import argparse

    parser = argparse.ArgumentParser(description="Assess installed hook-surface coherence.")
    parser.add_argument(
        "target",
        nargs="?",
        default=".",
        help="overlay target to assess (default: cwd)",
    )
    args = parser.parse_args(argv)

    findings = assess_hook_coherence(Path(args.target))
    for finding in findings:
        print(f"{finding.severity.upper():7s} {finding.kind} [{finding.path}] {finding.detail}")
    errors = [f for f in findings if f.severity == "error"]
    if errors:
        print(f"check-harness-coherence: {len(errors)} error(s)")
        return 1
    print("check-harness-coherence: coherent" + (f" ({len(findings)} warning(s))" if findings else ""))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
