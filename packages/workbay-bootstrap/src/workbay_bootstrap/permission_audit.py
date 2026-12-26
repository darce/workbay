"""Lint harness permission files against the managed policy.

The default ``claude`` harness lints a consumer ``.claude/settings.local.json``.
``audit`` is pure. ``--propose`` writes a separate pruned document. Nothing in
this module rewrites ``settings.local.json``.

The ``agy`` harness lints the Antigravity user-home settings file
(``~/.gemini/antigravity-cli/settings.json``) through the read-only
:func:`workbay_bootstrap.agy_permissions.inspect_agy_permissions_drift`. It
flags ``mcp(<server>/*)`` wildcards in ``permissions.allow`` (``broad_grant``)
and required ``deny``/``ask`` rules that are missing (``missing_guard``). It
never writes that file; ``workbay permissions sync --harness agy --apply`` is
the only writer.
"""

from __future__ import annotations

import fnmatch
import json
import os
import re
import secrets
import shlex
import stat
import sys
from collections.abc import Sequence
from copy import deepcopy
from pathlib import Path
from typing import Any, Mapping

Finding = dict[str, str]


class PermissionAuditInputError(ValueError):
    """The consumer permission subtree has an invalid shape."""


class _UnsafeProposalDestination(Exception):
    """The proposal path aliases a protected or unsafe destination."""


KIND_ORDER = (
    "broad_grant",
    "shadowed_by_policy",
    "mcp_path_bypass",
    "mcp_bypass_unresolved",
    "workbay_action_grant",
    "stale_path",
    "one_shot",
    "fixed_cap_env",
)

# Dropped from a proposal. Broad grants and fixed-cap env keys stay so the
# operator can decide; they are still reported.
DROP_KINDS = frozenset(
    {
        "shadowed_by_policy",
        "mcp_path_bypass",
        "mcp_bypass_unresolved",
        "workbay_action_grant",
        "stale_path",
        "one_shot",
    }
)

_CANON = {
    "broad_grant": "SEC-04 lexicons/security.md:69; SECD-02 lexicons/security.md:252",
    "shadowed_by_policy": "SECD-05 lexicons/security.md:255",
    "mcp_path_bypass": "SECD-03 lexicons/security.md:253",
    "mcp_bypass_unresolved": "SECD-05 lexicons/security.md:255",
    "workbay_action_grant": "SECD-01 lexicons/security.md:264; SECD-05 lexicons/security.md:255",
    "stale_path": "P6 PRINCIPLES.md:59",
    "one_shot": "",
    "fixed_cap_env": "COST-03 docs/canon/CANON-internal.md:75",
    "missing_guard": "SECD-05 lexicons/security.md:255",
    "settings_absent": "",
}

# Harness selectors accepted by ``permissions-audit --harness``.
AUDIT_HARNESSES = ("claude", "agy", "all")

# Antigravity findings, in report order. Kept apart from ``KIND_ORDER`` so the
# Claude doctor facet's per-kind counts stay unchanged.
AGY_KIND_ORDER = ("broad_grant", "missing_guard", "settings_absent")
_AGY_HARNESS = "agy-cli"
_CLAUDE_HARNESS = "claude-code"
_AGY_SYNC_REMEDY = "workbay permissions sync --harness agy --apply"
# A schema-2 MCP server id (lowercase letters, digits, hyphens; at most 64
# characters). It is the only operator-supplied server text WorkBay echoes:
# anything else (``Bearer ...``, ``ghp_...``, ``token=...``) is described
# generically so an operator-authored rule cannot leak a secret.
SAFE_MCP_SERVER_ID = re.compile(r"[a-z0-9][a-z0-9-]{0,63}")
# The only broad-grant spellings echoed verbatim: ``mcp(<safe-server>/*)`` and ``mcp(<safe-server>)``.
_AGY_PRINTABLE_BROAD_RULE = re.compile(r"mcp\([a-z0-9][a-z0-9-]{0,63}(?:/\*)?\)")
_GENERIC_MCP_RULE = "MCP permission rule"
_GENERIC_MCP_SERVER = "an MCP server"
# Quoted literals (Python ``repr`` spelling) inside a refusal message, and the
# fixed vocabulary of contents that are safe to keep: the structural names and
# JSON punctuation the Antigravity refusals quote themselves. Everything else
# (a duplicate JSON key, a sidecar value) is operator file content.
# An apostrophe inside a word (``can't``) never opens a literal.
_QUOTED_LITERAL = re.compile(r"(?<![A-Za-z0-9_])(?:'(?:[^'\\\n]|\\.)*'|\"(?:[^\"\\\n]|\\.)*\")")
_SAFE_QUOTED_WORDS = frozenset(
    {
        "permissions",
        "deny",
        "ask",
        "allow",
        "permissions.deny",
        "permissions.ask",
        "permissions.allow",
        "managed",
        "schema",
        "generator",
        "harness",
        "settings_file",
        "scope",
        "policy_digest",
        "settings.json",
        "mcp",
        "global-safe",
        "all",
        "utf-8",
        "..",
        ",",
        ":",
        "NaN",
        "Infinity",
        "-Infinity",
    }
)
_REDACTED = "<redacted>"


def is_safe_mcp_server_id(name: object) -> bool:
    """Return whether ``name`` is a schema-2 MCP server id that is safe to echo."""
    return isinstance(name, str) and SAFE_MCP_SERVER_ID.fullmatch(name) is not None


def redact_untrusted_text(message: str, *, keep: Sequence[str] = ()) -> str:
    """Redact quoted literals in ``message`` unless they are known structural names.

    Refusals raised while reading an operator-authored settings file quote
    file content (a duplicate JSON key, a sidecar value), which may be a
    credential. Each ``'...'``/``"..."`` literal is replaced with
    ``'<redacted>'`` unless its content is in a fixed vocabulary of tier,
    field, and JSON-punctuation names. ``keep`` names trusted strings (such as
    the settings path) that are shielded from the scan, so a quote character
    inside them cannot unbalance it.
    """
    shielded: dict[str, str] = {}
    for index, text in enumerate(sorted({item for item in keep if item}, key=len, reverse=True)):
        placeholder = f"\x00{index}\x00"
        shielded[placeholder] = text
        message = message.replace(text, placeholder)

    def _redact(match: re.Match[str]) -> str:
        literal = match.group(0)
        if literal[1:-1] in _SAFE_QUOTED_WORDS:
            return literal
        return f"'{_REDACTED}'"

    message = _QUOTED_LITERAL.sub(_redact, message)
    for placeholder, text in shielded.items():
        message = message.replace(placeholder, text)
    return message.replace("\x00", "")


# Fallback action surface table used only when ``workbay.cli`` cannot be
# imported in a minimal environment, ensuring ``permission_audit`` fails closed.
_FALLBACK_WORKBAY_ACTION_VERBS: tuple[tuple[str, str], ...] = (
    ("audit-threat-models", "land-branch"),
    ("audit-threat-models", "land-main"),
    ("continuation", "save"),
    ("finding", "record"),
    ("fleet", "*"),
    ("handoff", "decision record"),
    ("lane", "close"),
    ("lane", "collect"),
    ("lane", "reap"),
    ("lane", "submit"),
    ("task", "next"),
    ("task", "set"),
)
_FALLBACK_WORKBAY_ACTION_FLAGS: tuple[tuple[str, str, tuple[str, ...]], ...] = (
    ("lane", "reclaim-scan", ("--lane-id",)),
)
_FALLBACK_WORKBAY_MEDIATED_SAFE_VERBS: frozenset[tuple[str, str, tuple[str, ...]]] = frozenset(
    {("lane", "reap", ("--merged-only",))}
)
# Bootstrap subcommands reached through ``workbay <name>`` that
# ``workbay.cli.collect_commands_manifest`` deliberately omits, so this table is
# merged whether or not the manifest loads. Unlike the conditional flags above,
# a wildcard that could expand to the flag covers it too:
# ``permissions sync --apply`` writes the machine-global Antigravity settings
# file, so ``workbay permissions *`` and ``workbay permissions sync *`` are
# action grants while ``workbay permissions sync --harness agy`` (a preview) is not.
_BOOTSTRAP_WORKBAY_ACTION_FLAGS: tuple[tuple[str, str, tuple[str, ...]], ...] = (("permissions", "sync", ("--apply",)),)
_FALLBACK_WORKBAY_QUERY_VERBS: frozenset[tuple[str, str]] = frozenset(
    {
        ("audit-state-machines", "scan"),
        ("audit-threat-models", "scan"),
        ("canon-telemetry", "report"),
        ("continuation", "load"),
        ("finding", "list"),
        ("handoff", "load-session"),
        ("handoff", "search"),
        ("lane", "inspect"),
        ("lane", "list"),
        ("lane", "plan-dag"),
        ("lane", "preflight"),
        ("lane", "reclaim-scan"),
        ("lane", "status"),
        ("search", "prior-work"),
        ("sim-curate", "report"),
        ("task", "state"),
    }
)
_WORKBAY_VERB_TOKEN_RE = re.compile(r"^[a-z0-9][a-z0-9-]*$")
_WORKBAY_MEDIATED_PREFIX_TOKEN_RE = re.compile(r"^--[a-z0-9][a-z0-9-]*$")
_WORKBAY_QUERY_FORBIDDEN_CHARS = frozenset("?[]=;&|$`<>()\n\r'\"\\")
_WORKBAY_MEDIATED_FORBIDDEN_CHARS = _WORKBAY_QUERY_FORBIDDEN_CHARS | frozenset("{}!#~")

# Longest first so ``python3`` and ``.venv/bin/python`` win over ``python``.
_BROAD_TOOLS = (
    ".venv/bin/python",
    "python3",
    "python",
    "uv run",
    "bash",
    "sh",
    "ssh",
    "curl",
    "cat",
    "cd",
    "find",
    "xargs",
    "rm",
    "node",
    "npx",
    "npm",
    "git",
)

_BROAD_SENTINELS = frozenset({"Bash(*)", "Read(//**)"})

_MCP_TOOL_PREFIX = {
    "mcp-workbay-handoff": "mcp__workbay-handoff-mcp__",
    "mcp-workbay-orchestrator": "mcp__workbay-orchestrator-mcp__",
}

_ABS_PATH = re.compile(r"(?:^|[\s(\"'])(/[^\s\"'`;|&<>()*?]+)")
_SHELL_ASSIGNMENT = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*=.*$", re.DOTALL)
# One directory component of a command path whose only expansions are plain
# variables (``$HOME``, ``${HOME}``), never operators or substitutions.
_PLAIN_EXPANSION_COMPONENT = re.compile(r"(?:[^$`{}]|\$[A-Za-z_][A-Za-z0-9_]*|\$\{[A-Za-z_][A-Za-z0-9_]*\})*")
_EXECUTION_WRAPPERS = frozenset({"env", "command", "exec", "nohup", "nice", "timeout"})
_BROAD_EXECUTABLES = frozenset(tool for tool in _BROAD_TOOLS if " " not in tool and "/" not in tool)

# The WorkBay console scripts and the modules that run them under ``python -m``.
# ``workbay-bootstrap`` serves the same bootstrap subcommands ``workbay`` routes to it.
_WORKBAY_EXECUTABLE = "workbay"
_WORKBAY_EXECUTABLES = frozenset({"workbay", "workbay-bootstrap"})
_WORKBAY_MODULES = frozenset(
    {
        "workbay",
        "workbay.cli",
        "workbay.__main__",
        "workbay_bootstrap",
        "workbay_bootstrap.cli",
        "workbay_bootstrap.__main__",
    }
)
# Script paths that are the WorkBay CLI itself (``python /path/to/workbay lane close``).
_WORKBAY_SCRIPT_SUFFIXES = (
    "workbay/cli.py",
    "workbay/__main__.py",
    "workbay_bootstrap/cli.py",
    "workbay_bootstrap/__main__.py",
)
# Shells whose ``-c`` operand is a command string that runs as its own body.
_SHELL_INTERPRETERS = frozenset({"sh", "bash", "zsh", "dash", "ksh", "mksh", "ash", "fish", "busybox"})
# Launchers that append arguments read from stdin (or substitute ``{}``) to their command.
_STDIN_ARGUMENT_RUNNERS = frozenset({"xargs", "parallel"})
# Launchers that run a command taken from their own argument vector. Their
# options are not modelled: every argument that could start a command is
# tried, which over-approximates (fail closed) instead of missing a nested
# ``workbay`` invocation behind an unknown option.
_COMMAND_RUNNERS = frozenset(
    {
        "uv",
        "uvx",
        "pipx",
        "poetry",
        "pdm",
        "hatch",
        "rye",
        "pixi",
        "conda",
        "mamba",
        "micromamba",
        "npx",
        "bunx",
        "sudo",
        "doas",
        "su",
        "runuser",
        "time",
        "xargs",
        "find",
        "watch",
        "stdbuf",
        "setsid",
        "chrt",
        "ionice",
        "taskset",
        "flock",
        "caffeinate",
        "systemd-run",
        "script",
        "parallel",
        "entr",
        "ssh",
        "unbuffer",
        "direnv",
        "dotenv",
        "chroot",
        "strace",
    }
)
_PYTHON_EXECUTABLE = re.compile(r"python(?:\d+(?:\.\d+)*)?")
# Command strings nest (``sh -c "bash -c '...'"``); deeper nesting fails closed.
_MAX_COMMAND_NESTING = 8
# ``workbay`` (or ``workbay-bootstrap``/``workbay_bootstrap``) as a command word
# (``/usr/bin/workbay``, ``workbay:*``, ``workbay.cli``), not a fragment of another
# name such as an MCP binary (``mcp-workbay-handoff``) or server (``workbay-handoff-mcp``).
_WORKBAY_WORD = re.compile(r"(?<![A-Za-z0-9_.-])workbay(?:[-_]bootstrap)?(?![A-Za-z0-9_-])")
# ``workbay`` as a parameter-expansion default or alternative (``${X:-workbay}``,
# ``${X=workbay}``), where the ``-``/``=`` before it would defeat the lookbehind above.
_WORKBAY_PARAMETER_WORD = re.compile(r"\$\{[^}]*?[-=+?]workbay(?:[-_]bootstrap)?(?![A-Za-z0-9_-])")
_UNRESOLVED_WORKBAY_REASON = (
    "Bash grant names workbay in a command the audit cannot resolve; refusing to treat it as safe"
)

LOCAL_SETTINGS_REL = Path(".claude") / "settings.local.json"


def load_managed_policy(
    source: Path | None = None,
    *,
    include_installed_fragments: bool = False,
) -> dict[str, Any]:
    """Load the managed permission policy as a Claude ``schema: 1`` payload.

    ``source`` is a policy ``.json`` file or a directory holding
    ``config/permissions/policy.json``; ``None`` reads the installed
    workbay-system payload. The semantic ``config/permissions/policy.json``
    (``schema: 2``) is preferred and compiled through
    :func:`workbay_bootstrap.permission_policy.compile_policy_to_claude_dict`.
    The legacy ``config/claude-permissions/policy.json`` is the fallback, and a
    ``schema: 1`` file is returned verbatim (unless installed fragments are
    requested, which always routes through the semantic loader).

    Raises ``OSError`` when no policy file exists and ``ValueError`` (including
    ``SemanticPermissionPolicyError``) when the policy is malformed.
    """
    from workbay_bootstrap.permission_policy import (
        LEGACY_CLAUDE_PERMISSIONS_POLICY_REL,
        LEGACY_CLAUDE_POLICY_SCHEMA,
        PERMISSIONS_POLICY_REL,
        compile_policy_to_claude_dict,
        load_permission_policy,
    )

    if source is None:
        from workbay_system import data_root

        source = data_root()
    source = Path(source)
    path = source
    if source.is_dir():
        candidates = [source / relpath for relpath in (PERMISSIONS_POLICY_REL, LEGACY_CLAUDE_PERMISSIONS_POLICY_REL)]
        path = next((candidate for candidate in candidates if candidate.is_file()), candidates[-1])
    payload = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(payload, dict):
        raise ValueError(f"{path} must be a JSON object")
    if payload.get("schema") == LEGACY_CLAUDE_POLICY_SCHEMA and not include_installed_fragments:
        return payload
    policy = load_permission_policy(
        path,
        fallback_to_packaged=False,
        include_installed_fragments=include_installed_fragments,
    )
    return compile_policy_to_claude_dict(policy)


def audit(local_doc: Mapping[str, Any] | Any, policy: Mapping[str, Any] | Any) -> list[Finding]:
    """Return one finding per offending allow rule or fixed-cap env key.

    A rule matches at most one kind. Dead, bypass, and stale rules outrank a
    broad grant or a one-shot label so the proposal drops them once.
    """
    if not isinstance(local_doc, Mapping) or not isinstance(policy, Mapping):
        return []
    restrictions = _restrictions(policy)
    typed = _typed_mcp_binaries(policy)
    findings: list[Finding] = []
    for index, rule in enumerate(_allow_rules(local_doc)):
        finding = _classify_rule(rule, f"permissions.allow[{index}]", restrictions, typed)
        if finding is not None:
            findings.append(finding)
    findings.extend(_fixed_cap_findings(local_doc))
    return findings


def audit_policy(policy: Mapping[str, Any] | Any) -> list[Finding]:
    """Audit managed policy allow rules for forbidden ``workbay`` action grants."""
    if not isinstance(policy, Mapping):
        return []
    findings: list[Finding] = []
    for index, entry in enumerate(_rules(policy)):
        if entry.get("effect") != "allow":
            continue
        rule = str(entry["rule"])
        reason = _workbay_action_grant_reason(rule)
        if reason is not None:
            findings.append(
                _finding(
                    "workbay_action_grant",
                    f"policy.rules[{index}]",
                    _public_rule_description(rule),
                    reason,
                )
            )
    return findings


def propose(local_doc: Mapping[str, Any] | Any, findings: list[Finding]) -> dict[str, Any]:
    """Return a pruned copy. Broad grants and env keys are kept."""
    if isinstance(local_doc, Mapping):
        pruned: dict[str, Any] = deepcopy(dict(local_doc))
    else:
        pruned = {}
    drop_indices: set[int] = set()
    for finding in findings:
        if finding.get("kind") not in DROP_KINDS:
            continue
        match = re.fullmatch(r"permissions\.allow\[(\d+)\]", finding.get("rule_id", ""))
        if match is not None:
            drop_indices.add(int(match.group(1)))
    permissions = pruned.get("permissions")
    if isinstance(permissions, dict):
        allow = permissions.get("allow")
        if isinstance(allow, list):
            permissions["allow"] = [rule for index, rule in enumerate(allow) if index not in drop_indices]
    return pruned


def run_permissions_audit(
    target: Path,
    *,
    emit_json: bool,
    propose_path: Path | None,
    harness: str = "claude",
    agy_settings_path: Path | None = None,
) -> int:
    """Print findings and optionally write a proposal. Never edits an audited file.

    ``harness`` is ``claude`` (the default; output and exit codes are the
    historical Claude-only audit), ``agy``, or ``all``. ``--propose`` applies
    to the Claude audit only. Exit codes: ``0`` audited (findings or not),
    ``1`` a file or the policy could not be read, ``2`` an audited permission
    subtree is malformed, an Antigravity file was refused, or the request is
    invalid.
    """
    if harness not in AUDIT_HARNESSES:
        print(
            f"permissions-audit: unknown harness {harness!r}; expected one of {', '.join(AUDIT_HARNESSES)}",
            file=sys.stderr,
        )
        return 2
    if harness == "claude":
        if agy_settings_path is not None:
            print(
                "permissions-audit: --agy-settings-path applies to --harness agy or all, not claude",
                file=sys.stderr,
            )
            return 2
        return _run_claude_audit(Path(target), emit_json=emit_json, propose_path=propose_path)
    if harness == "agy" and propose_path is not None:
        print("permissions-audit: --propose applies to the Claude audit only", file=sys.stderr)
        return 2
    agy_rc, agy_findings = _agy_audit(Path(target), agy_settings_path)
    if harness == "agy":
        _print_findings(agy_findings, emit_json=emit_json, empty="permissions-audit: no Antigravity findings.")
        return agy_rc
    return _run_all_audit(
        Path(target),
        emit_json=emit_json,
        propose_path=propose_path,
        agy_rc=agy_rc,
        agy_findings=agy_findings,
    )


def _print_findings(findings: list[Finding], *, emit_json: bool, empty: str) -> None:
    if emit_json:
        print(json.dumps(findings, indent=2))
    elif findings:
        for finding in findings:
            print(_format_finding(finding))
    else:
        print(empty)


def _run_all_audit(
    target: Path,
    *,
    emit_json: bool,
    propose_path: Path | None,
    agy_rc: int,
    agy_findings: list[Finding],
) -> int:
    """Audit Claude and Antigravity together; the worst exit code wins."""
    local_path = target / LOCAL_SETTINGS_REL
    claude_rc = 0
    claude_findings: list[Finding] = []
    local_doc: dict[str, Any] = {}
    try:
        local_doc = _read_local_doc(local_path)
        policy = load_managed_policy()
    except (OSError, UnicodeError, json.JSONDecodeError, ValueError) as exc:
        print(f"permissions-audit: {exc}", file=sys.stderr)
        claude_rc = 1
    else:
        try:
            claude_findings = audit(local_doc, policy)
        except PermissionAuditInputError as exc:
            claude_findings = [_unknown_finding(str(exc))]
            claude_rc = 2
    combined = [{**finding, "harness": _CLAUDE_HARNESS} for finding in claude_findings] + agy_findings
    _print_findings(combined, emit_json=emit_json, empty="permissions-audit: no findings.")
    if propose_path is not None and claude_rc == 0:
        proposal_rc = _write_claude_proposal(local_doc, claude_findings, local_path, propose_path)
        if proposal_rc:
            return proposal_rc
    return max(claude_rc, agy_rc)


def _agy_audit(target: Path, settings_path: Path | None) -> tuple[int, list[Finding]]:
    """Read-only audit of the Antigravity settings file; returns ``(exit_code, findings)``.

    A missing settings file is reported deliberately as one ``settings_absent``
    finding (the per-rule guards are then not listed): there is nothing to
    harden until Antigravity is configured. A refused file is reported as one
    ``unknown`` finding whose detail never quotes the file's content.
    """
    from workbay_bootstrap.agy_permissions import (
        AgyPermissionSyncError,
        default_agy_settings_path,
        inspect_agy_permissions_drift,
    )

    # Same trusted policy as ``permissions sync --harness agy`` and ``doctor``:
    # the installed overlay or packaged payload, never the audited repository.
    from workbay_bootstrap.subcommands import load_trusted_agy_permission_policy

    try:
        policy = load_trusted_agy_permission_policy(target)
    except (OSError, ValueError) as exc:
        print(f"permissions-audit: cannot load the permission policy: {exc}", file=sys.stderr)
        return 1, []
    resolved: Path | None = None
    try:
        resolved = default_agy_settings_path() if settings_path is None else Path(settings_path)
        report = inspect_agy_permissions_drift(policy, settings_path=resolved)
    except AgyPermissionSyncError as exc:
        finding = _unknown_finding(redact_untrusted_text(str(exc), keep=agy_settings_display_paths(resolved)))
        finding.update(harness=_AGY_HARNESS, rule_id="agy:settings", rule="Antigravity settings file")
        return 2, [finding]
    return 0, agy_audit_findings(report)


def agy_settings_display_paths(settings_path: Path | None) -> tuple[str, ...]:
    """Return the trusted path spellings an Antigravity refusal may quote for ``settings_path``.

    They are shielded from :func:`redact_untrusted_text`: the operator chose
    the path, so it is not file content.
    """
    try:
        if settings_path is None:
            from workbay_bootstrap.agy_permissions import default_agy_settings_path

            settings_path = default_agy_settings_path()
        candidate = Path(os.path.expanduser(os.fspath(settings_path)))
        if not candidate.is_absolute():
            candidate = Path.cwd() / candidate
    except (OSError, RuntimeError, TypeError, ValueError):
        return ()
    paths = [candidate, candidate.parent / ".workbay-permissions-managed.json", *candidate.parents]
    return tuple(str(path) for path in paths)


def agy_audit_findings(report: Mapping[str, Any]) -> list[Finding]:
    """Translate an ``inspect_agy_permissions_drift`` report into audit findings.

    ``broad_mcp_grant`` becomes ``broad_grant`` and ``missing_required_rule``
    becomes ``missing_guard``; ``missing_allow_rule`` and
    ``stale_managed_rule`` only cost a prompt or a re-sync and are not
    reported. An absent settings file yields a single ``settings_absent``.

    Operator-authored text is echoed only when it is safe: a broad grant's
    rule only as ``mcp(<server>/*)`` or ``mcp(<server>)`` and its server only
    as a schema-2 server id (see :func:`is_safe_mcp_server_id`); anything
    else is described generically. A ``missing_guard`` rule comes from the
    trusted policy and stays readable.
    """
    settings_display = str(report.get("settings_path") or "~/.gemini/antigravity-cli/settings.json")
    if report.get("status") == "absent":
        finding = _finding(
            "settings_absent",
            "agy:settings",
            "Antigravity settings file",
            f"{settings_display} does not exist; preview with `workbay permissions sync --harness agy`, "
            f"then run `{_AGY_SYNC_REMEDY}` to project WorkBay's MCP permissions",
        )
        return [{**finding, "harness": _AGY_HARNESS}]
    findings: list[Finding] = []
    raw = report.get("findings")
    for entry in raw if isinstance(raw, list) else []:
        if not isinstance(entry, Mapping):
            continue
        kind = entry.get("kind")
        rule = str(entry.get("rule") or "")
        if kind == "broad_mcp_grant":
            server = entry.get("server")
            server_display = f"MCP server {server!r}" if is_safe_mcp_server_id(server) else _GENERIC_MCP_SERVER
            severity = "error" if entry.get("severity") == "error" else "warning"
            finding = _finding(
                "broad_grant",
                "agy:permissions.allow",
                rule if _AGY_PRINTABLE_BROAD_RULE.fullmatch(rule) else _GENERIC_MCP_RULE,
                f"allow entry grants every tool of {server_display} "
                f"(severity {severity}); name each read-only tool explicitly so mutating tools keep "
                "prompting. WorkBay never edits operator-authored entries: narrow or remove it by hand",
            )
        elif kind == "missing_required_rule":
            effect = str(entry.get("effect") or "")
            present_in = entry.get("present_in")
            weaker = f" (only present in the weaker {present_in!r} tier)" if present_in else ""
            finding = _finding(
                "missing_guard",
                f"agy:permissions.{effect}",
                rule,
                f"required {effect!r} rule is missing{weaker}; run `{_AGY_SYNC_REMEDY}`",
            )
        else:
            continue
        findings.append({**finding, "harness": _AGY_HARNESS})
    order = {kind: index for index, kind in enumerate(AGY_KIND_ORDER)}
    findings.sort(key=lambda finding: order.get(finding["kind"], len(order)))
    return findings


def _run_claude_audit(target: Path, *, emit_json: bool, propose_path: Path | None) -> int:
    """The historical Claude-only audit; output and exit codes are unchanged."""
    local_path = target / LOCAL_SETTINGS_REL
    try:
        local_doc = _read_local_doc(local_path)
        policy = load_managed_policy()
    except (OSError, UnicodeError, json.JSONDecodeError, ValueError) as exc:
        print(f"permissions-audit: {exc}", file=sys.stderr)
        return 1
    try:
        findings = audit(local_doc, policy)
    except PermissionAuditInputError as exc:
        unknown = _unknown_finding(str(exc))
        if emit_json:
            print(json.dumps([unknown], indent=2))
        else:
            print(_format_finding(unknown))
        return 2
    _print_findings(findings, emit_json=emit_json, empty="permissions-audit: no findings.")
    if propose_path is not None:
        return _write_claude_proposal(local_doc, findings, local_path, propose_path)
    return 0


def _write_claude_proposal(
    local_doc: Mapping[str, Any],
    findings: list[Finding],
    local_path: Path,
    propose_path: Path,
) -> int:
    destination = Path(propose_path)
    proposal = json.dumps(propose(local_doc, findings), indent=2) + "\n"
    try:
        _write_proposal(destination, local_path, proposal.encode("utf-8"))
    except _UnsafeProposalDestination:
        print("permissions-audit: refusing unsafe proposal destination", file=sys.stderr)
        return 2
    except OSError:
        print("permissions-audit: failed to write proposal", file=sys.stderr)
        return 2
    print(f"permissions-audit: wrote proposal {destination}", file=sys.stderr)
    return 0


def _write_proposal(destination: Path, source: Path, payload: bytes) -> None:
    """Publish through a fresh inode relative to a pinned destination directory."""
    destination = Path(destination)
    destination.parent.mkdir(parents=True, exist_ok=True)
    parent = destination.parent.resolve(strict=True)
    name = destination.name
    if not name or name in {".", ".."}:
        raise _UnsafeProposalDestination
    source_name = source.parent.resolve(strict=False) / source.name
    if parent / name == source_name:
        raise _UnsafeProposalDestination

    flags = os.O_RDONLY | getattr(os, "O_DIRECTORY", 0) | getattr(os, "O_CLOEXEC", 0) | getattr(os, "O_NOFOLLOW", 0)
    directory_fd = os.open(parent, flags)
    temporary_name: str | None = None
    temporary_fd: int | None = None
    try:
        _reject_unsafe_destination(directory_fd, name, source)
        for _attempt in range(10):
            candidate = f".{name}.{secrets.token_hex(8)}.tmp"
            try:
                temporary_fd = os.open(
                    candidate,
                    os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_NOFOLLOW", 0),
                    0o600,
                    dir_fd=directory_fd,
                )
            except FileExistsError:
                continue
            temporary_name = candidate
            break
        if temporary_fd is None or temporary_name is None:
            raise OSError("could not create a temporary proposal file")

        with os.fdopen(temporary_fd, "wb") as stream:
            temporary_fd = None
            stream.write(payload)
            stream.flush()
            os.fsync(stream.fileno())

        _reject_unsafe_destination(directory_fd, name, source)
        os.replace(
            temporary_name,
            name,
            src_dir_fd=directory_fd,
            dst_dir_fd=directory_fd,
        )
        temporary_name = None
        os.fsync(directory_fd)
    finally:
        if temporary_fd is not None:
            os.close(temporary_fd)
        if temporary_name is not None:
            try:
                os.unlink(temporary_name, dir_fd=directory_fd)
            except FileNotFoundError:
                pass
        os.close(directory_fd)


def _reject_unsafe_destination(directory_fd: int, name: str, source: Path) -> None:
    try:
        destination_stat = os.stat(name, dir_fd=directory_fd, follow_symlinks=False)
    except FileNotFoundError:
        return
    if stat.S_ISLNK(destination_stat.st_mode):
        raise _UnsafeProposalDestination
    try:
        source_stat = source.stat()
    except FileNotFoundError:
        return
    if (destination_stat.st_dev, destination_stat.st_ino) == (source_stat.st_dev, source_stat.st_ino):
        raise _UnsafeProposalDestination


def _read_local_doc(local_path: Path) -> dict[str, Any]:
    if not local_path.is_file():
        return {}
    payload = json.loads(local_path.read_text(encoding="utf-8"))
    if not isinstance(payload, dict):
        raise ValueError(f"{local_path} must be a JSON object")
    return payload


def _format_finding(finding: Finding) -> str:
    canon = f" [{finding['canon']}]" if finding["canon"] else ""
    harness = f"{finding['harness']} " if finding.get("harness") else ""
    return f"{harness}{finding['kind']} [{finding['rule_id']}]: {finding['rule']} — {finding['detail']}{canon}"


def _allow_rules(local_doc: Mapping[str, Any]) -> list[str]:
    if "permissions" not in local_doc:
        return []
    permissions = local_doc["permissions"]
    if not isinstance(permissions, Mapping):
        raise PermissionAuditInputError("permissions must be an object")
    if "allow" not in permissions:
        return []
    allow = permissions["allow"]
    if not isinstance(allow, list):
        raise PermissionAuditInputError("permissions.allow must be a list")
    if any(not isinstance(rule, str) for rule in allow):
        raise PermissionAuditInputError("permissions.allow entries must be strings")
    return allow


def _rules(policy: Mapping[str, Any]) -> list[Mapping[str, Any]]:
    rules = policy.get("rules")
    if not isinstance(rules, list):
        return []
    return [rule for rule in rules if isinstance(rule, Mapping) and isinstance(rule.get("rule"), str)]


def _restrictions(policy: Mapping[str, Any]) -> list[tuple[str, str]]:
    ranked = {"deny": 0, "ask": 1}
    rows: list[tuple[int, int, str, str]] = []
    for index, rule in enumerate(_rules(policy)):
        effect = rule.get("effect")
        if effect not in ranked:
            continue
        rows.append((ranked[str(effect)], index, str(rule["rule"]), str(effect)))
    rows.sort()
    return [(pattern, effect) for _rank, _index, pattern, effect in rows]


def _typed_mcp_binaries(policy: Mapping[str, Any]) -> set[str]:
    present: set[str] = set()
    for rule in _rules(policy):
        name = str(rule["rule"])
        for binary, prefix in _MCP_TOOL_PREFIX.items():
            if name.startswith(prefix):
                present.add(binary)
    return present


def _classify_rule(
    rule: str,
    rule_id: str,
    restrictions: list[tuple[str, str]],
    typed_binaries: set[str],
) -> Finding | None:
    mcp_bypass = _mcp_binary(rule, typed_binaries)
    if mcp_bypass is not None:
        kind, binary = mcp_bypass
        if kind == "mcp_bypass_unresolved":
            detail = f"Bash grant contains {binary}, but its executable cannot be established safely"
        else:
            detail = f"Bash grant invokes {binary} where a typed MCP tool exists"
        finding = _finding(
            kind,
            rule_id,
            _public_rule_description(rule),
            detail,
        )
        if _print_mcp_argument_status(rule, typed_binaries) == "destination_not_identifier":
            finding["print_exemption_refusal"] = "destination_not_identifier"
        return finding
    if _print_mcp_argument_status(rule, typed_binaries) == "print_only":
        return None
    effect = _covering_effect(rule, restrictions)
    if effect is not None:
        return _finding(
            "shadowed_by_policy",
            rule_id,
            _public_rule_description(rule),
            f"local allow is covered by a policy {effect} and does not grant the command",
        )
    workbay_action = _workbay_action_grant_reason(rule)
    if workbay_action is not None:
        return _finding(
            "workbay_action_grant",
            rule_id,
            _public_rule_description(rule),
            workbay_action,
        )
    if rule.strip() not in _BROAD_SENTINELS:
        missing = _missing_absolute_paths(rule)
        if missing:
            return _finding(
                "stale_path",
                rule_id,
                _public_rule_description(rule),
                "absolute path does not exist",
            )
    if _is_broad(rule):
        return _finding("broad_grant", rule_id, _public_rule_description(rule), "prefix grant on a general tool")
    if _is_one_shot(rule):
        return _finding("one_shot", rule_id, _public_rule_description(rule), "literal Bash rule with no wildcard")
    return None


def _fixed_cap_findings(local_doc: Mapping[str, Any]) -> list[Finding]:
    env = local_doc.get("env")
    if not isinstance(env, Mapping):
        return []
    findings: list[Finding] = []
    for index, key in enumerate(sorted(str(name) for name in env if isinstance(name, str))):
        if _is_fixed_cap_env(key):
            findings.append(
                _finding(
                    "fixed_cap_env",
                    f"env[{index}]",
                    "fixed-cap environment key",
                    "fixed cap env; admission is measured, not a count",
                )
            )
    return findings


def _finding(kind: str, rule_id: str, description: str, detail: str) -> Finding:
    return {
        "kind": kind,
        "rule_id": rule_id,
        "rule": description,
        "canon": _CANON[kind],
        "detail": detail,
    }


def _unknown_finding(detail: str) -> Finding:
    return {
        "kind": "unknown",
        "rule_id": "permissions",
        "rule": "permissions subtree",
        "canon": "",
        "detail": detail,
    }


def _public_rule_description(rule: str) -> str:
    if _bash_body(rule) is not None:
        return "Bash command permission"
    return "permission rule"


def _bash_body(rule: str) -> str | None:
    text = rule.strip()
    if not (text.startswith("Bash(") and text.endswith(")")):
        return None
    return text[len("Bash(") : -1].strip()


def _is_broad(rule: str) -> bool:
    text = rule.strip()
    if text in _BROAD_SENTINELS:
        return True
    body = _bash_body(text)
    if body is None:
        return False
    try:
        segments = _shell_segments(body)
    except ValueError:
        return False
    for segment in segments:
        if segment[-1] == "*":
            prefix = segment[:-1]
        elif segment[-1].endswith(":*"):
            prefix = [*segment[:-1], segment[-1][:-2]]
        else:
            continue
        resolved = _resolve_executable(prefix)
        if resolved is None:
            continue
        executable, arguments = resolved
        executable_name = _executable_basename(executable)
        if (executable_name in _BROAD_EXECUTABLES and not arguments) or (
            executable_name == "uv" and arguments == ["run"]
        ):
            return True
    return False


def _is_one_shot(rule: str) -> bool:
    if _bash_body(rule) is None:
        return False
    return "*" not in rule and "?" not in rule


def _mcp_binary(rule: str, typed_binaries: set[str]) -> tuple[str, str] | None:
    body = _bash_body(rule)
    if body is None:
        return None
    invocation = body.strip()
    for suffix in (":*", " *"):
        if invocation.endswith(suffix):
            invocation = invocation[: -len(suffix)].rstrip()
    try:
        segments = _shell_segments(invocation)
    except ValueError:
        segments = []
    for segment in segments:
        resolved = _resolve_executable(segment)
        if resolved is not None:
            binary = _token_mcp_name(resolved[0], typed_binaries)
            if binary is not None:
                return "mcp_path_bypass", binary
    candidates = _typed_mcp_tokens(invocation, typed_binaries)
    if not candidates:
        return None
    candidate = candidates[0]
    if _print_mcp_argument_status(rule, typed_binaries) == "print_only":
        return None
    return "mcp_bypass_unresolved", candidate


def _print_mcp_argument_status(rule: str, typed_binaries: set[str]) -> str:
    """Decide the print exemption and expose a typed destination refusal.

    Bash re-evaluates array subscripts in printf -v destinations even when
    single-quoted. Only a static plain identifier can receive this exemption.
    """
    body = _bash_body(rule)
    if body is None:
        return "not_print_only"
    try:
        segments = _shell_segments(body)
    except ValueError:
        return "not_print_only"
    if len(segments) != 1:
        return "not_print_only"
    tokens = segments[0]
    if tokens[0] not in {"echo", "printf"}:
        return "not_print_only"
    if tokens[0] == "printf":
        index = 1
        while index < len(tokens):
            option = tokens[index]
            if option == "--" or not option.startswith("-") or option == "-":
                break
            if option.startswith("-v"):
                destination = option[2:]
                if not destination:
                    index += 1
                    destination = tokens[index] if index < len(tokens) else ""
                # shlex removed one quote layer; nested quotes remain invalid.
                if re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", destination) is None:
                    return "destination_not_identifier"
            else:
                # Unknown options cannot establish inert builtin behavior.
                return "not_print_only"
            index += 1
    if _has_shell_expansion(body):
        return "not_print_only"
    # Control operators split segments; quoted punctuation stays a static word.
    # Redirection operators remain in the segment and are not print arguments.
    arguments = tokens[1:]
    if any(not argument or all(char in "<>" for char in argument) for argument in arguments):
        return "not_print_only"
    if any(_token_mcp_name(argument, typed_binaries) is not None for argument in arguments):
        return "print_only"
    return "not_print_only"


def _has_shell_expansion(text: str) -> bool:
    quote: str | None = None
    escaped = False
    for char in text:
        if quote == "'":
            if char == "'":
                quote = None
            continue
        if escaped:
            escaped = False
            continue
        if char == "\\":
            escaped = True
            continue
        if quote == '"':
            if char == '"':
                quote = None
            elif char in "$`":
                return True
            continue
        if char in "'\"":
            quote = char
            continue
        if char in "$`*?[":
            return True
    return False


def _resolve_executable(invocation: str | list[str]) -> tuple[str, list[str]] | None:
    """Resolve the command after a bounded set of wrappers and assignments.

    Unknown syntax deliberately returns ``None``; callers must not treat that
    as proof that a grant cannot invoke a sensitive executable.
    """
    try:
        tokens = _shell_tokens(invocation) if isinstance(invocation, str) else invocation
    except ValueError:
        return None
    index = _command_word_index(tokens)
    if index is None:
        return None
    executable = tokens[index]
    if _is_dynamic_word(executable) or all(char in ";&|()<>\n" for char in executable):
        return None
    return executable, tokens[index + 1 :]


def _command_word_index(tokens: list[str]) -> int | None:
    """Return the index of the command word after assignments and known wrappers, or ``None``.

    A dynamic word (``$X``, a substitution) stops the walk: it is returned as
    the command word because it cannot be resolved further.
    """
    index = _skip_assignments(tokens, 0)
    for _depth in range(len(tokens) + 1):
        if index >= len(tokens):
            return None
        executable = tokens[index]
        if _is_dynamic_word(executable):
            return index
        wrapper = _executable_basename(executable)
        if wrapper not in _EXECUTION_WRAPPERS:
            return index
        next_index = _skip_wrapper(tokens, index, wrapper)
        if next_index is None:
            return None
        index = _skip_assignments(tokens, next_index)
    return None


def _is_dynamic_word(word: str) -> bool:
    """Whether the shell computes ``word``'s command name at run time.

    ``$X``, ``${X:-...}``, ``$(...)``, and backticks are dynamic. A static
    name under a directory built from plain variables
    (``$HOME/.local/bin/workbay``, ``${HOME}/bin/workbay``) is not: its
    basename is known.
    """
    if "$" not in word and "`" not in word:
        return False
    *directories, name = word.split("/")
    if not directories or "$" in name or "`" in name:
        return True
    return not all(_PLAIN_EXPANSION_COMPONENT.fullmatch(part) for part in directories)


def _skip_wrapper(tokens: list[str], index: int, wrapper: str) -> int | None:
    """Return the wrapped command index, consuming the wrapper's own options."""
    if wrapper == "env":
        return _skip_env_options(tokens, index + 1)
    if wrapper == "command":
        return _skip_simple_options(tokens, index + 1, {"-p"})
    if wrapper == "exec":
        return _skip_exec_options(tokens, index + 1)
    if wrapper == "nohup":
        return _skip_simple_options(tokens, index + 1, set())
    if wrapper == "nice":
        return _skip_nice_options(tokens, index + 1)
    if wrapper == "timeout":
        return _skip_timeout_options(tokens, index + 1)
    return None


def _skip_env_options(tokens: list[str], index: int) -> int | None:
    while index < len(tokens):
        token = tokens[index]
        if token == "--":
            return index + 1
        if token in {"-i", "--ignore-environment", "-0", "--null", "-v", "--debug"}:
            index += 1
            continue
        if token in {"-u", "--unset", "-C", "--chdir"}:
            index += 2
            if index > len(tokens):
                return None
            continue
        if token.startswith("--unset=") or token.startswith("--chdir="):
            index += 1
            continue
        if token.startswith("-u") and len(token) > 2 or token.startswith("-C") and len(token) > 2:
            index += 1
            continue
        if token.startswith("-") and token != "-":
            if token.startswith("-") and all(char in "i0v" for char in token[1:]):
                index += 1
                continue
            return None
        if _SHELL_ASSIGNMENT.fullmatch(token):
            index += 1
            continue
        return index
    return None


def _skip_simple_options(tokens: list[str], index: int, options: set[str]) -> int | None:
    while index < len(tokens):
        token = tokens[index]
        if token == "--":
            return index + 1
        if token in options:
            index += 1
            continue
        if token.startswith("-") and token != "-":
            return None
        return index
    return None


def _skip_exec_options(tokens: list[str], index: int) -> int | None:
    while index < len(tokens):
        token = tokens[index]
        if token == "--":
            return index + 1
        if token in {"-c", "-l"}:
            index += 1
            continue
        if token == "-a":
            index += 2
            if index > len(tokens):
                return None
            continue
        if token.startswith("-a") and len(token) > 2:
            index += 1
            continue
        if token.startswith("-") and token != "-":
            if all(char in "cl" for char in token[1:]):
                index += 1
                continue
            return None
        return index
    return None


def _skip_nice_options(tokens: list[str], index: int) -> int | None:
    while index < len(tokens):
        token = tokens[index]
        if token == "--":
            return index + 1
        if token in {"-n", "--adjustment"}:
            index += 2
            if index > len(tokens):
                return None
            continue
        if token.startswith("--adjustment=") or re.fullmatch(r"-n-?\d+", token) or re.fullmatch(r"-\d+", token):
            index += 1
            continue
        if token.startswith("-") and token != "-":
            return None
        return index
    return None


def _skip_timeout_options(tokens: list[str], index: int) -> int | None:
    while index < len(tokens):
        token = tokens[index]
        if token == "--":
            index += 1
            break
        if token in {"--preserve-status", "--foreground", "--verbose"} or re.fullmatch(r"-[vfp]+", token):
            index += 1
            continue
        if token in {"-k", "--kill-after", "-s", "--signal"}:
            index += 2
            if index > len(tokens):
                return None
            continue
        if token.startswith("--kill-after=") or token.startswith("--signal="):
            index += 1
            continue
        if token.startswith("-k") and len(token) > 2 or token.startswith("-s") and len(token) > 2:
            index += 1
            continue
        if token.startswith("-") and token != "-":
            return None
        break
    if index >= len(tokens):
        return None
    return index + 1 if index + 1 < len(tokens) else None


def _skip_assignments(tokens: list[str], index: int) -> int:
    while index < len(tokens) and _SHELL_ASSIGNMENT.fullmatch(tokens[index]):
        index += 1
    return index


def _shell_tokens(text: str) -> list[str]:
    lexer = shlex.shlex(text, posix=True, punctuation_chars=";&|()<>\n")
    lexer.whitespace = " \t\r"
    lexer.whitespace_split = True
    lexer.commenters = ""
    return list(lexer)


def _shell_segments(text: str) -> list[list[str]]:
    """Split at unquoted control operators and keep every command stage."""
    segments: list[list[str]] = []
    start = 0
    quote: str | None = None
    escaped = False
    for index, char in enumerate(text):
        if quote == "'":
            if char == "'":
                quote = None
            continue
        if escaped:
            escaped = False
            continue
        if char == "\\":
            escaped = True
            continue
        if quote == '"':
            if char == '"':
                quote = None
            continue
        if char in "'\"":
            quote = char
            continue
        if char in ";&|()\n":
            segment = _shell_tokens(text[start:index])
            if segment:
                segments.append(segment)
            start = index + 1
    segment = _shell_tokens(text[start:])
    if segment:
        segments.append(segment)
    return segments


def _typed_mcp_tokens(invocation: str, typed_binaries: set[str]) -> list[str]:
    try:
        tokens = _shell_tokens(invocation)
    except ValueError:
        return [binary for binary in sorted(typed_binaries) if _typed_mcp_pattern(binary).search(invocation)]
    found: list[str] = []
    for token in tokens:
        for binary in _typed_mcp_tokens_in(token, typed_binaries):
            if binary not in found:
                found.append(binary)
    return found


def _typed_mcp_tokens_in(token: str, typed_binaries: set[str]) -> list[str]:
    if _SHELL_ASSIGNMENT.fullmatch(token):
        token = token.split("=", 1)[1]
    candidate = _token_mcp_name(token, typed_binaries)
    if candidate is not None:
        return [candidate]
    try:
        nested = _shell_tokens(token)
    except ValueError:
        return [binary for binary in sorted(typed_binaries) if _typed_mcp_pattern(binary).search(token)]
    if nested == [token]:
        return [binary for binary in sorted(typed_binaries) if _typed_mcp_pattern(binary).search(token)]
    found: list[str] = []
    for part in nested:
        for binary in _typed_mcp_tokens_in(part, typed_binaries):
            if binary not in found:
                found.append(binary)
    return found


def _token_mcp_name(token: str, typed_binaries: set[str]) -> str | None:
    token = token.removesuffix(":*")
    basename = _executable_basename(token)
    return basename if basename in typed_binaries else None


def _typed_mcp_pattern(binary: str) -> re.Pattern[str]:
    return re.compile(rf"(?<![A-Za-z0-9_.-]){re.escape(binary)}(?![A-Za-z0-9_.-])")


def _executable_basename(executable: str) -> str:
    return executable.replace("\\", "/").rsplit("/", 1)[-1]


def _covering_effect(rule: str, restrictions: list[tuple[str, str]]) -> str | None:
    for pattern, effect in restrictions:
        if fnmatch.fnmatchcase(rule, pattern):
            return effect
    return None


def _missing_absolute_paths(rule: str) -> list[str]:
    missing: list[str] = []
    seen: set[str] = set()
    for match in _ABS_PATH.finditer(rule):
        path = match.group(1).rstrip(",:")
        if not path or path in seen:
            continue
        seen.add(path)
        if not Path(path).exists():
            missing.append(path)
    return missing


_FlagTable = tuple[tuple[str, str, tuple[str, ...]], ...]
# ``(action_verbs, conditional_action_flags, wildcard_covered_action_flags)``.
_ActionSurfaces = tuple[tuple[tuple[str, str], ...], _FlagTable, _FlagTable]


def _workbay_action_surfaces() -> _ActionSurfaces:
    """Return the action surfaces from ``workbay.cli`` or fallback, plus the bootstrap flag table.

    ``_BOOTSTRAP_WORKBAY_ACTION_FLAGS`` is merged on both paths because the
    commands manifest never lists bootstrap subcommands.
    """
    action_verbs: set[tuple[str, str]] = set(_FALLBACK_WORKBAY_ACTION_VERBS)
    action_flags: dict[tuple[str, str], set[str]] = {
        (noun, verb): set(flags) for noun, verb, flags in _FALLBACK_WORKBAY_ACTION_FLAGS
    }
    try:
        from workbay.cli import collect_commands_manifest

        for entry in collect_commands_manifest():
            noun = str(entry.get("noun") or "").strip()
            verb = str(entry.get("verb") or "").strip()
            if not noun or not verb:
                continue
            if entry.get("surface_class") == "action":
                action_verbs.add((noun, verb))
            raw_flags = entry.get("action_flags")
            if isinstance(raw_flags, (list, tuple)):
                flag_set = action_flags.setdefault((noun, verb), set())
                for flag in raw_flags:
                    if isinstance(flag, str) and flag.strip():
                        flag_set.add(flag.strip())
    except Exception:
        action_verbs.update((noun, verb) for noun, verb, _ in _FALLBACK_WORKBAY_MEDIATED_SAFE_VERBS)
    return (
        tuple(sorted(action_verbs)),
        tuple((noun, verb, tuple(sorted(flags))) for (noun, verb), flags in sorted(action_flags.items())),
        _BOOTSTRAP_WORKBAY_ACTION_FLAGS,
    )


def _normalize_workbay_args(arguments: list[str]) -> list[str]:
    normalized: list[str] = []
    for token in arguments:
        if token == "{}":
            # ``find -exec``/``xargs -I {}`` substitute arbitrary text here.
            normalized.append("*")
        elif token.endswith(":*") and len(token) > 2:
            normalized.append(token[:-2])
            normalized.append("*")
        else:
            normalized.append(token)
    return normalized


def _strip_leading_flags(tokens: list[str]) -> list[str]:
    index = 0
    while index < len(tokens) and _is_option_token(tokens[index]):
        index += 1
    return tokens[index:]


def _is_option_token(token: str) -> bool:
    return token.startswith("-") and token != "-"


def _workbay_action_grant_reason(rule: str) -> str | None:
    """Return a reason if ``rule`` allows a ``workbay`` action verb or wildcard covering one.

    Beyond a bare ``workbay <noun> <verb>`` grant, this flags an exact action
    command with trailing arguments (``workbay task set done``), options
    interleaved before or between the noun and verb tokens
    (``workbay lane --json close --lane-id x``), a wildcard covering an action
    flag (``workbay permissions sync *`` covers ``--apply``), and ``workbay``
    reached through a runner or shell (``uv run workbay ...``, ``sh -c '...'``
    with options or positional arguments after ``-c``, ``fish --command``,
    ``python -m workbay.cli ...``, ``python /path/to/workbay ...``,
    ``xargs workbay ...``) or a command substitution (``$(...)``, backticks,
    ``<(...)``).

    It fails closed (an "unresolved" reason) when a body that names
    ``workbay`` runs code the audit cannot read: unbalanced quoting, a dynamic
    command word (``X=workbay; $X lane close``, ``${X:-workbay} lane close``),
    ``python -c`` code, positional shell arguments, or a shell or interpreter
    reading its commands from stdin. A rule whose quote-stripped text does not
    contain ``workbay`` is never flagged.
    """
    body = _bash_body(rule)
    if body is None or _WORKBAY_EXECUTABLE not in re.sub(r"[\\'\"]", "", body):
        return None
    surfaces = _workbay_action_surfaces()
    # Only the original body can qualify. Resolving wrappers, shell segments,
    # or quoted tokens would discard information the exception depends on.
    mediated_action = _workbay_mediated_safe_action(body)
    if mediated_action is not None:
        return _workbay_arguments_reason(body.split()[1:], surfaces, mediated_action=mediated_action)
    return _body_action_reason(body, surfaces, depth=0)


def _names_workbay(text: str) -> bool:
    """Whether quote-stripped ``text`` names ``workbay`` as a word or a parameter-expansion value."""
    unquoted = re.sub(r"[\\'\"]", "", text)
    return _WORKBAY_WORD.search(unquoted) is not None or _WORKBAY_PARAMETER_WORD.search(unquoted) is not None


def _body_action_reason(body: str, surfaces: _ActionSurfaces, *, depth: int) -> str | None:
    """Return why a shell command body runs a ``workbay`` action, or ``None``."""
    if _WORKBAY_EXECUTABLE not in re.sub(r"[\\'\"]", "", body):
        return None
    names_workbay = _names_workbay(body)
    if depth > _MAX_COMMAND_NESTING:
        return _UNRESOLVED_WORKBAY_REASON if names_workbay else None
    for nested in _command_substitutions(body):
        reason = _body_action_reason(nested, surfaces, depth=depth + 1)
        if reason is not None:
            return reason
    try:
        segments = _shell_segments(body)
    except ValueError:
        # Unbalanced quoting: the command cannot be resolved, so a named workbay fails closed.
        return _UNRESOLVED_WORKBAY_REASON if names_workbay else None
    for segment in segments:
        resolved = _resolve_executable(segment)
        if resolved is None:
            # Unknown wrapper syntax: try every position that could start a command.
            reason = _runner_arguments_reason(segment, surfaces, depth=depth)
        else:
            reason = _invocation_action_reason(*resolved, surfaces, depth=depth)
        if reason is not None:
            return reason
    if names_workbay and any(_runs_unresolvable_code(segment) for segment in segments):
        # Some stage runs code assembled at run time or read from stdin, and
        # the body names workbay: it may run a workbay action.
        return _UNRESOLVED_WORKBAY_REASON
    return None


def _runs_unresolvable_code(segment: list[str]) -> bool:
    """Whether one command stage runs code the audit cannot read statically.

    That is a dynamic command word (``$X``, ``${X:-...}``, a substitution), a
    dynamic ``eval`` argument, ``source``/``.`` of stdin, or a shell or Python
    interpreter reading its commands from stdin (``... | bash``,
    ``bash <<< '...'``). Under a launcher (``uv run``, ``sudo``) or unknown
    wrapper options, every later non-option position that could start a
    command is checked as well, unless a static ``workbay`` command word is
    present: the runner scan already resolved that one precisely.
    """
    index = _command_word_index(segment)
    if index is not None and _executable_basename(segment[index].removesuffix(":*")) not in _COMMAND_RUNNERS:
        word = segment[index]
        return _is_dynamic_word(word) or _reads_unresolvable_program(
            _executable_basename(word.removesuffix(":*")), segment[index + 1 :]
        )
    start = _skip_assignments(segment, 0) if index is None else index
    if start >= len(segment):
        return False
    candidates = segment[start:]
    if any(_executable_basename(word.removesuffix(":*")) in _WORKBAY_EXECUTABLES for word in candidates):
        return False
    for position, word in enumerate(candidates):
        if _is_option_token(word) or _SHELL_ASSIGNMENT.fullmatch(word):
            continue
        if _is_dynamic_word(word):
            return True
        name = _executable_basename(word.removesuffix(":*"))
        if _reads_unresolvable_program(name, candidates[position + 1 :]):
            return True
    return False


def _reads_unresolvable_program(name: str, arguments: list[str]) -> bool:
    """Whether command ``name`` runs a program that is not spelled out in ``arguments``."""
    if name in _SHELL_INTERPRETERS:
        return _shell_command_operands(arguments) is None and _shell_reads_stdin(arguments)
    if _PYTHON_EXECUTABLE.fullmatch(name):
        return _python_entry(arguments)[0] == "stdin"
    if name == "eval":
        return any(_is_dynamic_word(argument) for argument in arguments)
    if name in {"source", "."}:
        return not arguments or arguments[0] in {"-", "/dev/stdin"} or _is_redirection(arguments[0])
    return False


def _invocation_action_reason(
    executable: str,
    arguments: list[str],
    surfaces: _ActionSurfaces,
    *,
    depth: int,
) -> str | None:
    """Classify one resolved command: ``workbay`` itself, a shell, ``python``, or a runner."""
    if executable.endswith(":*"):
        if _executable_basename(executable[:-2]) in _WORKBAY_EXECUTABLES:
            return "Bash grant on workbay covers action verbs via bare wildcard"
        return None
    name = _executable_basename(executable)
    if name in _WORKBAY_EXECUTABLES:
        return _workbay_arguments_reason(arguments, surfaces)
    if name in _SHELL_INTERPRETERS:
        return _shell_invocation_reason(arguments, surfaces, depth=depth)
    if name == "eval":
        return _body_action_reason(" ".join(arguments), surfaces, depth=depth + 1)
    if _PYTHON_EXECUTABLE.fullmatch(name):
        return _python_invocation_reason(arguments, surfaces)
    if name in _COMMAND_RUNNERS:
        if name in _STDIN_ARGUMENT_RUNNERS:
            # ``xargs``/``parallel`` append arguments read from stdin: a trailing wildcard.
            arguments = [*arguments, "*"]
        return _runner_arguments_reason(arguments, surfaces, depth=depth + 1)
    return None


def _runner_arguments_reason(arguments: list[str], surfaces: _ActionSurfaces, *, depth: int) -> str | None:
    """Try every argument of a launcher that could start a nested command (fail closed).

    A launcher that runs a module itself (``uv run -m workbay_bootstrap ...``,
    ``uv run --module workbay ...``) is classified as ``python -m``.
    """
    if not any(_names_workbay(token) or (token.startswith("-m") and _names_workbay(token[2:])) for token in arguments):
        return None
    if depth > _MAX_COMMAND_NESTING:
        return _UNRESOLVED_WORKBAY_REASON
    for index, token in enumerate(arguments):
        module = _launcher_module_arguments(arguments, index)
        if module is not None:
            reason = _python_invocation_reason(["-m", *module], surfaces)
            if reason is not None:
                return reason
            continue
        if any(char.isspace() for char in token):
            # A quoted command string handed to the launcher (``ssh host '...'``).
            reason = _body_action_reason(token, surfaces, depth=depth + 1)
            if reason is not None:
                return reason
            continue
        name = _executable_basename(token.removesuffix(":*"))
        if name in _COMMAND_RUNNERS:
            # The nested launcher scans the rest of the vector itself.
            return _invocation_action_reason(token, arguments[index + 1 :], surfaces, depth=depth)
        if not (
            name in _WORKBAY_EXECUTABLES
            or name == "eval"
            or name in _SHELL_INTERPRETERS
            or _PYTHON_EXECUTABLE.fullmatch(name)
        ):
            continue
        reason = _invocation_action_reason(token, arguments[index + 1 :], surfaces, depth=depth)
        if reason is not None:
            return reason
    return None


def _launcher_module_arguments(arguments: list[str], index: int) -> list[str] | None:
    """Return ``[module, *rest]`` when ``arguments[index]`` is a launcher's ``-m``/``--module`` option."""
    token = arguments[index]
    if token in {"-m", "--module"}:
        return arguments[index + 1 :] or None
    if token.startswith("--module="):
        return [token.split("=", 1)[1], *arguments[index + 1 :]]
    if token.startswith("-m") and not token.startswith("--"):
        return [token[2:], *arguments[index + 1 :]]
    return None


def _shell_invocation_reason(arguments: list[str], surfaces: _ActionSurfaces, *, depth: int) -> str | None:
    """Classify ``sh -c``/``fish --command``; a shell reading stdin is left to the caller.

    Options after ``-c`` are not modelled, so every operand after it is tried
    as the command string. The operands after the command string reach it as
    ``$0``, ``$1``, ... (``bash -c '$1 $2 $3' _ workbay lane close``), so
    they are also scanned as a command vector, and a positional operand that
    names ``workbay`` without resolving to a known command fails closed.
    """
    operands = _shell_command_operands(arguments)
    if operands is None:
        return None
    for operand in operands:
        reason = _body_action_reason(operand, surfaces, depth=depth + 1)
        if reason is not None:
            return reason
    reason = _runner_arguments_reason(operands, surfaces, depth=depth + 1)
    if reason is not None:
        return reason
    script = next((index for index, operand in enumerate(operands) if not _is_option_token(operand)), len(operands))
    if any(_names_workbay(operand) for operand in operands[script + 1 :]):
        return _UNRESOLVED_WORKBAY_REASON
    return None


def _shell_command_operands(arguments: list[str]) -> list[str] | None:
    """Return the operands after a shell's command-string option, or ``None`` without one.

    Recognizes ``-c`` and short clusters holding it (``-lc``, ``-ec``) plus
    fish's ``--command``/``--command=...``. Everything after the option is
    returned because options may follow it (``bash -c -e '...'``,
    ``bash -c -- '...'``).
    """
    for index, token in enumerate(arguments):
        if token == "--command" or re.fullmatch(r"-[A-Za-z]*c[A-Za-z]*", token):
            return arguments[index + 1 :]
        if token.startswith("--command="):
            return [token.split("=", 1)[1], *arguments[index + 1 :]]
    return None


def _shell_reads_stdin(arguments: list[str]) -> bool:
    """Whether a shell without a command string reads its commands from stdin or a redirection."""
    index = 0
    while index < len(arguments):
        token = arguments[index]
        if _is_redirection(token):
            # ``bash < file``, ``bash <<< '...'``, ``bash <(...)``: commands come from the redirection.
            return token.startswith("<")
        if token == "--":
            return index + 1 >= len(arguments)
        if token in {"-o", "+o", "-O", "+O"}:
            index += 2
            continue
        if token.startswith(("-", "+")) and len(token) > 1:
            if not token.startswith("--") and "s" in token[1:]:
                return True
            index += 1
            continue
        # A script operand: its content is not part of the rule.
        return False
    return True


def _is_redirection(token: str) -> bool:
    return bool(token) and all(char in "<>&" for char in token)


def _python_entry(arguments: list[str]) -> tuple[str, str, list[str]]:
    """Return ``(mode, value, rest)`` for a Python command line.

    ``mode`` is ``"module"`` (``-m``), ``"code"`` (``-c``), ``"script"`` (a
    path), or ``"stdin"`` (no program, ``-``, or a redirection), following
    CPython's option grammar: short options cluster (``-Im``) and ``-W``/``-X``
    take a value.
    """
    index = 0
    while index < len(arguments):
        token = arguments[index]
        if token == "--":
            index += 1
            break
        if token == "-" or _is_redirection(token):
            return "stdin", "", arguments[index + 1 :]
        if token.startswith("--"):
            index += 2 if token == "--check-hash-based-pycs" else 1
            continue
        if token.startswith("-"):
            for position in range(1, len(token)):
                flag = token[position]
                if flag not in "cmWX":
                    continue
                value = token[position + 1 :]
                if not value:
                    index += 1
                    value = arguments[index] if index < len(arguments) else ""
                if flag == "c":
                    return "code", value, arguments[index + 1 :]
                if flag == "m":
                    return "module", value, arguments[index + 1 :]
                break
            index += 1
            continue
        break
    if index < len(arguments):
        return "script", arguments[index], arguments[index + 1 :]
    return "stdin", "", []


def _python_invocation_reason(arguments: list[str], surfaces: _ActionSurfaces) -> str | None:
    """Flag ``python -m workbay[.cli]``/``python /path/to/workbay`` actions and ``python -c`` code naming workbay."""
    mode, value, rest = _python_entry(arguments)
    if mode == "module":
        if value.endswith(":*") and value[:-2] in _WORKBAY_MODULES:
            return "Bash grant on workbay covers action verbs via bare wildcard"
        if value in _WORKBAY_MODULES or (
            any(char in value for char in "*?[")
            and any(fnmatch.fnmatchcase(module, value) for module in _WORKBAY_MODULES)
        ):
            return _workbay_arguments_reason(rest, surfaces)
        return None
    if mode == "code":
        # Python source cannot be resolved; naming workbay in it fails closed.
        return _UNRESOLVED_WORKBAY_REASON if _names_workbay(value) else None
    if mode == "script":
        script = value.removesuffix(":*")
        if _executable_basename(script) in {"workbay", "workbay.py", "workbay-bootstrap"} or script.replace(
            "\\", "/"
        ).endswith(_WORKBAY_SCRIPT_SUFFIXES):
            if value.endswith(":*"):
                return "Bash grant on workbay covers action verbs via bare wildcard"
            return _workbay_arguments_reason(rest, surfaces)
    return None


def _command_substitutions(text: str) -> list[str]:
    """Return the bodies of ``$(...)``, ``<(...)``, ``>(...)`` and backtick substitutions.

    Single-quoted text is literal and skipped; double quotes keep
    substitutions live. An unterminated substitution runs to the end of the
    text, which over-approximates the body instead of dropping it.
    """
    bodies: list[str] = []
    in_double = False
    index = 0
    length = len(text)
    while index < length:
        char = text[index]
        if char == "\\":
            index += 2
            continue
        if char == "'" and not in_double:
            end = text.find("'", index + 1)
            index = length if end == -1 else end + 1
            continue
        if char == '"':
            in_double = not in_double
            index += 1
            continue
        if char == "`":
            end = index + 1
            while end < length and text[end] != "`":
                end += 2 if text[end] == "\\" else 1
            bodies.append(text[index + 1 : min(end, length)])
            index = end + 1
            continue
        if char in "$<>" and index + 1 < length and text[index + 1] == "(":
            end = _matching_paren(text, index + 1)
            bodies.append(text[index + 2 : end])
            index = end + 1
            continue
        index += 1
    return bodies


def _matching_paren(text: str, start: int) -> int:
    """Return the index of the ``)`` closing ``text[start]``, or ``len(text)`` when unbalanced."""
    depth = 0
    quote: str | None = None
    index = start
    while index < len(text):
        char = text[index]
        if quote == "'":
            if char == "'":
                quote = None
        elif char == "\\":
            index += 1
        elif quote == '"':
            if char == '"':
                quote = None
        elif char in "'\"":
            quote = char
        elif char == "(":
            depth += 1
        elif char == ")":
            depth -= 1
            if depth == 0:
                return index
        index += 1
    return len(text)


def _command_tokens_match(command: Sequence[str], tokens: Sequence[str]) -> bool:
    """Return whether ``tokens`` start with ``command``'s words, each matched as a glob.

    Option tokens may appear before and between the words, each optionally
    followed by one value token (``--format json``), because option arity is
    unknown here; that over-approximates rather than missing an action verb.

    The search is an explicit worklist over ``(word, position)`` states, so a
    rule with thousands of option tokens cannot exhaust the recursion limit.
    """
    pending = [(0, 0)]
    seen: set[tuple[int, int]] = set()
    while pending:
        state = pending.pop()
        if state in seen:
            continue
        seen.add(state)
        word, position = state
        if word == len(command):
            return True
        if position >= len(tokens):
            continue
        token = tokens[position]
        if fnmatch.fnmatchcase(command[word], token):
            pending.append((word + 1, position + 1))
        if _is_option_token(token):
            pending.append((word, position + 1))
            if "=" not in token:
                pending.append((word, position + 2))
    return False


def _workbay_arguments_reason(
    arguments: list[str], surfaces: _ActionSurfaces, *, mediated_action: tuple[str, str] | None = None
) -> str | None:
    """Return why ``workbay <arguments>`` reaches a registered action verb or action flag."""
    action_verbs, conditional_flags, covered_flags = surfaces
    norm_args = _normalize_workbay_args(arguments)
    stripped_args = _strip_leading_flags(norm_args)
    positional = [token for token in norm_args if not _is_option_token(token)]
    patterns = {" ".join([_WORKBAY_EXECUTABLE, *tokens]) for tokens in (norm_args, stripped_args, positional)}

    for noun, verb in action_verbs:
        if (noun, verb) == mediated_action:
            continue
        command = [noun] if verb == "*" else [noun, *verb.split()]
        label = " ".join([_WORKBAY_EXECUTABLE, *command])
        tails = ("", " action", " action --flag") if verb == "*" else ("", " --flag")
        samples = tuple(f"{label}{tail}" for tail in tails)
        if any(fnmatch.fnmatchcase(sample, pattern) for sample in samples for pattern in patterns):
            return f"Bash grant on workbay matches action command '{label}'"
        if _command_tokens_match(command, norm_args):
            return f"Bash grant on workbay runs action command '{label}' (arguments or options do not narrow it)"

    for noun, verb, flags in conditional_flags:
        command = [noun, *verb.split()]
        if not _command_tokens_match(command, norm_args):
            continue
        for flag in flags:
            if any(
                token == flag
                or token.startswith(f"{flag}=")
                or (_is_option_token(token) and fnmatch.fnmatchcase(flag, token))
                for token in norm_args
            ):
                return f"Bash grant on workbay enables action flag '{flag}' on 'workbay {noun} {verb}'"

    for noun, verb, flags in covered_flags:
        command = [noun, *verb.split()]
        if not _command_tokens_match(command, norm_args):
            continue
        for flag in flags:
            # Any token that is the flag, or a glob that can expand to it (``*``, ``--*``).
            if any(
                token == flag or token.startswith(f"{flag}=") or fnmatch.fnmatchcase(flag, token) for token in norm_args
            ):
                return f"Bash grant on workbay enables action flag '{flag}' on 'workbay {noun} {verb}'"

    return None


def _workbay_query_surfaces() -> frozenset[tuple[str, str]]:
    """Return registered query-only ``(noun, verb)`` surfaces from ``workbay.cli`` or fallback."""
    try:
        from workbay.cli import collect_commands_manifest

        query_verbs: set[tuple[str, str]] = set()
        for entry in collect_commands_manifest():
            if entry.get("surface_class") != "query":
                continue
            noun = str(entry.get("noun") or "").strip()
            verb = str(entry.get("verb") or "").strip()
            if noun and verb:
                query_verbs.add((noun, verb))
        if query_verbs:
            return frozenset(query_verbs)
    except Exception:
        pass
    return _FALLBACK_WORKBAY_QUERY_VERBS


def is_allowed_workbay_query_wildcard_rule(rule: str) -> bool:
    """Return True iff ``rule`` is a strict trailing-wildcard allow for a registered query verb.

    Fail-closed SSOT shared by ``claude_settings._validate_command_executing_allow_rules``
    and ``permission_audit``: only ``Bash(workbay <noun> <verb> *)`` with plain
    identifier tokens, zero shell metacharacters or bracket/question globs, and a
    registered ``surface_class == "query"`` command passes.
    """
    body = _bash_body(rule)
    if body is None or any(ch in _WORKBAY_QUERY_FORBIDDEN_CHARS for ch in body):
        return False
    tokens = body.split()
    if len(tokens) < 4 or tokens[0] != "workbay" or tokens[-1] != "*":
        return False
    command_tokens = tokens[1:-1]
    if any("*" in tok or not _WORKBAY_VERB_TOKEN_RE.fullmatch(tok) for tok in command_tokens):
        return False
    noun = command_tokens[0]
    verb = " ".join(command_tokens[1:])
    if (noun, verb) not in _workbay_query_surfaces():
        return False
    return _workbay_action_grant_reason(rule) is None


def _workbay_mediated_safe_surfaces() -> frozenset[tuple[str, str, tuple[str, ...]]]:
    """Read the registered prefixes for WorkBay action verbs."""
    try:
        from workbay.cli import collect_commands_manifest
    except Exception:
        return _FALLBACK_WORKBAY_MEDIATED_SAFE_VERBS

    try:
        surfaces: set[tuple[str, str, tuple[str, ...]]] = set()
        for entry in collect_commands_manifest():
            if not isinstance(entry, Mapping) or entry.get("surface_class") != "action":
                continue
            noun, verb, prefix = entry.get("noun"), entry.get("verb"), entry.get("mediated_safe_prefix")
            if not isinstance(noun, str) or not isinstance(verb, str):
                continue
            if (
                isinstance(prefix, (list, tuple))
                and prefix
                and all(
                    isinstance(token, str) and _WORKBAY_MEDIATED_PREFIX_TOKEN_RE.fullmatch(token) for token in prefix
                )
            ):
                surfaces.add((noun, verb, tuple(prefix)))
        return frozenset(surfaces)
    except Exception:
        return frozenset()


def _workbay_mediated_safe_action(body: str) -> tuple[str, str] | None:
    """Identify the one action given its registered prefix in a plain command body."""
    tokens = body.split()
    if len(tokens) < 4 or tokens[0] != _WORKBAY_EXECUTABLE or "--" not in body:
        return None
    if any(char in _WORKBAY_MEDIATED_FORBIDDEN_CHARS or (char.isspace() and char not in " \t") for char in body):
        return None
    wildcard = "*" in body
    if wildcard and (tokens[-1] != "*" or sum(1 for token in tokens if "*" in token) != 1):
        return None
    arguments = tokens[1:-1] if wildcard else tokens[1:]

    for noun, verb, prefix in _workbay_mediated_safe_surfaces():
        verb_tokens = [noun, *verb.split()]
        command = [*verb_tokens, *prefix]
        command_arguments = arguments if wildcard else arguments[: len(command)]
        if command_arguments != command:
            continue
        if (
            prefix
            and all(_WORKBAY_VERB_TOKEN_RE.fullmatch(token) for token in verb_tokens)
            and all(_WORKBAY_MEDIATED_PREFIX_TOKEN_RE.fullmatch(token) for token in prefix)
        ):
            return noun, verb
    return None


def is_allowed_workbay_mediated_safe_wildcard_rule(rule: str) -> bool:
    """Allow a trailing wildcard immediately after a registered action's safety prefix."""
    body = _bash_body(rule)
    return (
        body is not None
        and "*" in body
        and _workbay_mediated_safe_action(body) is not None
        and _workbay_action_grant_reason(rule) is None
    )


def is_allowed_workbay_mediated_safe_exact_rule(rule: str) -> bool:
    """Allow a literal command that begins with a registered action's safety prefix."""
    body = _bash_body(rule)
    return (
        body is not None
        and "*" not in body
        and _workbay_mediated_safe_action(body) is not None
        and _workbay_action_grant_reason(rule) is None
    )


def is_allowed_workbay_wildcard_rule(rule: str) -> bool:
    """Allow a registered query wildcard or a wildcard scoped by a mediated-safe prefix."""
    return is_allowed_workbay_query_wildcard_rule(rule) or is_allowed_workbay_mediated_safe_wildcard_rule(rule)


def _is_fixed_cap_env(key: str) -> bool:
    if not key.startswith("WORKBAY_"):
        return False
    return key.endswith("_MAX_LANES") or key.endswith("_WIDTH") or key.endswith("_CAP")
