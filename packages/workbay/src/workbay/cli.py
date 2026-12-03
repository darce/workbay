"""``workbay`` console-script entry point.

The front door handles embeddings, command discovery, auto-fix, handoff reports,
consumer defect reporting, state-machine audits, and installed command plugins. It delegates bootstrap
commands to ``workbay_bootstrap.cli`` and defaults ``workbay install`` to the
published overlay payload when the caller omits ``--source``.
"""

from __future__ import annotations

import argparse
import sys
from collections.abc import Mapping
from importlib.metadata import EntryPoint, entry_points
from pathlib import Path
from types import MappingProxyType

# Static mirror of ``workbay_bootstrap.cli._build_parser()`` subcommand choices so
# the plugin dispatch path never pays the ``workbay_bootstrap.cli`` import cost.
# Pinned against the live parser by ``tests/test_cli_json_contract.py``.
BOOTSTRAP_SUBCOMMANDS: frozenset[str] = frozenset(
    {
        "adopt-worktree",
        "apply-hooks",
        "bootstrap-surfaces",
        "clean",
        "doctor",
        "embeddings",
        "gc",
        "install",
        "mcp-sync",
        "overrides",
        "permissions-audit",
        "provision-configured-hooks",
        "provision-embeddings",
        "provision-hook-helpers",
        "refresh-lifecycle",
        "refresh-native-launchers",
        "repair",
        "status",
        "update",
        "validate-overrides",
    }
)

# Canonical distribution owners for the core WorkBay command plugins.
NOUN_OWNERS: Mapping[str, str] = MappingProxyType(
    {
        "handoff": "mcp-workbay-handoff",
        "task": "mcp-workbay-handoff",
        "finding": "mcp-workbay-handoff",
        "continuation": "mcp-workbay-handoff",
        "search": "mcp-workbay-handoff",
        "lane": "mcp-workbay-orchestrator",
        "fleet": "mcp-workbay-orchestrator",
    }
)

_HANDOFF_REPORT_COMMANDS = {
    "canon-telemetry": "Summarize Canon lint runs and catches from handoff.db.",
    "sim-curate": "Review recurring findings, blockers, and decision reversals from handoff.db.",
}
_STATE_MACHINE_AUDIT = "audit-state-machines"


def _has_explicit_source(argv: list[str]) -> bool:
    """True when the user already passed ``--source`` (space or ``=`` form)."""
    return any(a == "--source" or a.startswith("--source=") for a in argv)


def _install_argv(argv: list[str]) -> list[str]:
    """Default the ``install`` overlay source to ``package``.

    Inject ``--source package`` only when the first token is exactly
    ``install`` and the user did not pass ``--source`` themselves. All other
    argument vectors pass through untouched.
    """
    if argv[:1] == ["install"] and not _has_explicit_source(argv):
        return ["install", "--source", "package", *argv[1:]]
    return list(argv)


def _embeddings_parser() -> argparse.ArgumentParser:
    """Build the ``workbay embeddings`` parser (implicit cwd; no ``--target``)."""
    parser = argparse.ArgumentParser(prog="workbay embeddings")
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument(
        "--status",
        action="store_true",
        help="Print .workbay/embedding.env file-gate status as JSON (not process-env).",
    )
    mode.add_argument(
        "--enable",
        action="store_true",
        help="Enable embeddings via .workbay/embedding.env file gate (does not clear process-env).",
    )
    mode.add_argument(
        "--disable",
        action="store_true",
        help="Disable embeddings via .workbay/embedding.env file gate.",
    )
    return parser


def _run_embeddings(argv: list[str]) -> int:
    """Handle ``workbay embeddings`` via the single ``embedding_provision`` runner."""
    from workbay_bootstrap.embedding_provision import run_embeddings_cli

    args = _embeddings_parser().parse_args(argv[1:])
    return run_embeddings_cli(
        Path.cwd().resolve(),
        status=args.status,
        enable=args.enable,
        disable=args.disable,
    )


def _plugin_commands() -> dict[str, EntryPoint]:
    """Installed ``workbay.commands`` entry points, keyed by name."""
    return {ep.name: ep for ep in entry_points(group="workbay.commands")}


def _bootstrap_subcommand_names() -> frozenset[str]:
    """Bootstrap subcommand names without importing ``workbay_bootstrap.cli``."""
    return BOOTSTRAP_SUBCOMMANDS


def _wants_json(argv: list[str]) -> bool:
    """True when the caller requested machine-readable ``--json`` output."""
    return "--json" in argv


def _collect_handoff_verbs() -> dict[str, list[dict[str, object]]]:
    """Collect verb metadata for handoff nouns from ``NOUN_VERBS`` and ``ToolEntry.surface_class``."""
    try:
        from workbay_handoff_mcp.api import _build_tool_registry
        from workbay_handoff_mcp.noun_cli import NOUN_VERBS
    except ImportError:
        return {}

    tools_by_cli = {entry.cli_name: entry for entry in _build_tool_registry() if entry.cli_name is not None}
    by_noun: dict[str, list[dict[str, object]]] = {}
    for verb_spec in NOUN_VERBS:
        tool_entry = tools_by_cli.get(verb_spec.cli_entry_name)
        if verb_spec.fixed_args:
            raw_surface = verb_spec.surface_class
        elif tool_entry is not None and tool_entry.surface_class in ("query", "action"):
            raw_surface = tool_entry.surface_class
        else:
            raw_surface = verb_spec.surface_class
        surface_class = raw_surface if raw_surface in ("query", "action") else "action"
        owner = NOUN_OWNERS.get(verb_spec.noun, "mcp-workbay-handoff")
        by_noun.setdefault(verb_spec.noun, []).append(
            {
                "noun": verb_spec.noun,
                "verb": " ".join(verb_spec.path),
                "surface_class": surface_class,
                "owner_package": owner,
            }
        )
    return by_noun


def _collect_lane_verbs() -> dict[str, list[dict[str, object]]]:
    """Collect verb metadata for the orchestrator ``lane`` noun from ``LANE_VERB_SPECS``."""
    try:
        from workbay_orchestrator_mcp.lane_noun_cli import LANE_VERB_SPECS
    except ImportError:
        return {}

    owner = NOUN_OWNERS.get("lane", "mcp-workbay-orchestrator")
    entries: list[dict[str, object]] = []
    for spec in LANE_VERB_SPECS.values():
        surface_class = spec.surface_class if spec.surface_class in ("query", "action") else "action"
        record: dict[str, object] = {
            "noun": spec.noun,
            "verb": spec.verb,
            "surface_class": surface_class,
            "owner_package": owner,
        }
        if spec.action_flags:
            record["action_flags"] = list(spec.action_flags)
        entries.append(record)
    return {"lane": entries}


def _entry_point_owner(ep: EntryPoint, noun: str) -> str:
    """Resolve the owning distribution name for a ``workbay.commands`` entry point."""
    dist = getattr(ep, "dist", None)
    dist_name = getattr(dist, "name", None) if dist is not None else None
    if isinstance(dist_name, str) and dist_name:
        return dist_name
    return NOUN_OWNERS.get(noun, "unknown")


def collect_commands_manifest() -> list[dict[str, object]]:
    """Discover registered ``workbay.commands`` nouns and their verb metadata.

    Returns a deterministic list sorted by ``(noun, verb)`` where every entry
    carries ``noun``, ``verb``, ``surface_class`` (``"query"`` or ``"action"``),
    ``owner_package``, and ``side_effect_class``.
    """
    from workbay_protocol.tool_side_effects import ToolSideEffectClass, classify_surface_action

    plugins = _plugin_commands()
    bootstrap_names = _bootstrap_subcommand_names()
    handoff_verbs = _collect_handoff_verbs()
    lane_verbs = _collect_lane_verbs()

    known_providers: dict[str, list[dict[str, object]]] = {
        **handoff_verbs,
        **lane_verbs,
        _STATE_MACHINE_AUDIT: [
            {"noun": _STATE_MACHINE_AUDIT, "verb": "scan", "surface_class": "query", "owner_package": "workbay"}
        ],
        "report-defect": [
            {"noun": "report-defect", "verb": "submit", "surface_class": "action", "owner_package": "workbay"}
        ],
        "auto-fix": [
            {
                "noun": "auto-fix",
                "verb": "step",
                "surface_class": "action",
                "owner_package": "mcp-workbay-handoff",
            }
        ],
    }
    for noun in _HANDOFF_REPORT_COMMANDS:
        known_providers[noun] = [
            {"noun": noun, "verb": "report", "surface_class": "query", "owner_package": "mcp-workbay-handoff"}
        ]

    discovered_nouns: set[str] = {name for name in plugins if name not in bootstrap_names} | {
        name for name in known_providers if name not in bootstrap_names
    }

    manifest: list[dict[str, object]] = []
    for noun in sorted(discovered_nouns):
        if noun in known_providers:
            built_in = noun in _HANDOFF_REPORT_COMMANDS or noun in {"report-defect", _STATE_MACHINE_AUDIT}
            ep = None if built_in else plugins.get(noun)
            owner_override = _entry_point_owner(ep, noun) if ep is not None else None
            for item in known_providers[noun]:
                entry = dict(item)
                if owner_override is not None and owner_override != "unknown":
                    entry["owner_package"] = owner_override
                manifest.append(entry)
        else:
            ep = plugins[noun]
            # Opaque plugins can have effects beyond the local workspace.
            manifest.append(
                {
                    "noun": noun,
                    "verb": "*",
                    "surface_class": "action",
                    "owner_package": _entry_point_owner(ep, noun),
                }
            )

    for entry in manifest:
        effect = classify_surface_action(
            str(entry["surface_class"]), irreversible=entry["verb"] == "*" or entry["noun"] == "report-defect"
        )
        # The discovery schema calls the protocol's reversible writes local_reversible.
        entry["side_effect_class"] = (
            "local_reversible" if effect is ToolSideEffectClass.REVERSIBLE_WRITE else effect.value
        )

    manifest.sort(key=lambda item: (str(item["noun"]), str(item["verb"])))
    return manifest


def build_commands_manifest() -> dict[str, object]:
    """Build the ``cli_contract`` envelope for ``workbay commands --json``."""
    return {
        "ok": True,
        "source": "workbay commands",
        "schema_version": 1,
        "commands": collect_commands_manifest(),
    }


def _run_commands(argv: list[str]) -> int:
    """Handle ``workbay commands [--json]``."""
    from workbay_protocol.cli_contract import ExitCode, JsonArgumentParser, run_json_command

    parser = JsonArgumentParser(
        prog="workbay commands",
        description="Emit the discovered WorkBay noun/verb command manifest.",
    )
    parser.add_argument(
        "--json",
        action="store_true",
        help="Emit the command manifest as a compact cli_contract JSON envelope.",
    )
    try:
        args = parser.parse_args(argv[1:])
    except SystemExit as exc:
        if exc.code is None:
            return int(ExitCode.OK)
        if isinstance(exc.code, int):
            return exc.code
        return int(ExitCode.USAGE)

    if args.json:
        return run_json_command(build_commands_manifest, source="workbay commands")

    for entry in collect_commands_manifest():
        print(f"{entry['noun']} {entry['verb']} [{entry['surface_class']}] ({entry['owner_package']})")
    return int(ExitCode.OK)


def _handoff_report_db_path() -> Path:
    from workbay_handoff_mcp.config import _resolve_primary_worktree_root
    from workbay_protocol import resolve_env_alias
    from workbay_protocol.state_layout import resolve_state_layout

    start = Path(resolve_env_alias("WORKBAY_HANDOFF_WORKSPACE_ROOT") or Path.cwd()).expanduser().resolve()
    return resolve_state_layout(_resolve_primary_worktree_root(start) or start).state_dir / "handoff.db"


def _canon_telemetry_report(db_path: Path, task_ref: str | None) -> dict[str, object]:
    import sqlite3
    from contextlib import closing

    from workbay_handoff_mcp.canon_telemetry import summarize_canon_lint_telemetry

    if not db_path.is_file():
        return summarize_canon_lint_telemetry(None)
    try:
        with closing(sqlite3.connect(f"{db_path.as_uri()}?mode=ro", uri=True)) as conn:
            return summarize_canon_lint_telemetry(conn, task_ref=task_ref)
    except (OSError, sqlite3.Error, TypeError, ValueError) as exc:
        report = summarize_canon_lint_telemetry(None)
        report["diagnostics"] = [f"Cannot read Canon lint telemetry ({type(exc).__name__})"]
        return report


def _sim_curator_report(db_path: Path, task_ref: str | None) -> dict[str, object]:
    from dataclasses import asdict, replace

    from workbay_handoff_mcp.sim_curator import curate_handoff

    report = curate_handoff(db_path)
    if task_ref is not None:
        # Scope the displayed proposals using the evidence references supplied
        # by the curator. The recurrence thresholds still use the full snapshot.
        wanted = task_ref.casefold()
        proposals = []
        for proposal in report.proposals:
            evidence = proposal.evidence_summary.rpartition(". Evidence from ")[2]
            references = evidence.partition(" includes ")[2].removesuffix(".").split(", ")
            if any(reference.partition("/")[0].casefold() == wanted for reference in references):
                proposals.append(proposal)
        report = replace(report, proposals=tuple(proposals), status="ok" if proposals else "empty")
    return asdict(report)


def _run_handoff_report(argv: list[str]) -> int:
    import json

    from workbay_protocol.cli_contract import ExitCode, JsonArgumentParser, run_json_command

    name = argv[0]
    source = f"workbay {name}"
    parser = JsonArgumentParser(prog=source, description=_HANDOFF_REPORT_COMMANDS[name])
    parser.add_argument("verb", nargs="?", choices=("report",), help="Display the report.")
    task_help = (
        "Summarize lint runs for this task."
        if name == "canon-telemetry"
        else "Show proposals whose sampled evidence includes this task."
    )
    parser.add_argument("--task-ref", help=task_help)
    parser.add_argument("--json", action="store_true", help="Emit the report as a compact JSON envelope.")
    try:
        args = parser.parse_args(argv[1:])
    except SystemExit as exc:
        return exc.code if isinstance(exc.code, int) else int(ExitCode.USAGE)

    reader = _canon_telemetry_report if name == "canon-telemetry" else _sim_curator_report

    def payload() -> dict[str, object]:
        return {"ok": True, "source": source, "data": reader(_handoff_report_db_path(), args.task_ref)}

    if args.json:
        return run_json_command(payload, source=source)
    print(json.dumps(payload()["data"], ensure_ascii=False, indent=2))
    return int(ExitCode.OK)


def _state_machine_git_paths(repo: Path, base: str | None) -> set[str]:
    import os
    import subprocess

    def git(*args: str) -> bytes:
        result = subprocess.run(  # noqa: S603 - fixed Git commands, without a shell
            ["git", "--no-optional-locks", "-C", str(repo), *args],  # noqa: S607 - Git is resolved on PATH
            stdin=subprocess.DEVNULL,
            capture_output=True,
            check=False,
            timeout=30,
        )
        if result.returncode:
            detail = result.stderr.decode(errors="replace").strip()
            msg = f"Git {args[0]} failed ({result.returncode})" + (f": {detail}" if detail else "")
            raise ValueError(msg)
        return result.stdout

    git_root = Path(os.fsdecode(git("rev-parse", "--show-toplevel").removesuffix(b"\n")))
    if git_root.resolve() != repo:
        msg = "--repo must be the Git worktree root for --changed or --all"
        raise ValueError(msg)
    if base is None:
        entries = git("ls-files", "--cached", "-z", "--")
    else:
        commit = git("rev-parse", "--verify", "--end-of-options", f"{base}^{{commit}}").decode().strip()
        diff = ("diff", "--name-only", "--no-renames", "-z")
        entries = b"".join(
            (
                git(*diff, f"{commit}...HEAD", "--"),
                git(*diff, "--cached", "--"),
                git(*diff, "--"),
                git("ls-files", "--others", "--exclude-standard", "-z", "--"),
            )
        )
    return {os.fsdecode(path) for path in entries.split(b"\0") if path}


def _run_state_machine_audit(argv: list[str]) -> int:
    import json
    import subprocess

    from workbay_protocol.cli_contract import ExitCode, JsonArgumentParser
    from workbay_protocol.state_machine_audit import DEFAULT_REGISTRY_PATH, audit_changed_paths, audit_release_paths

    parser_type = JsonArgumentParser if _wants_json(argv) else argparse.ArgumentParser
    parser = parser_type(
        prog=f"workbay {_STATE_MACHINE_AUDIT}",
        description="Audit changed paths or run a release-train sweep for state machines and TLA+ coverage.",
        allow_abbrev=False,
    )
    parser.add_argument("verb", nargs="?", choices=("scan",), help=argparse.SUPPRESS)
    parser.add_argument("--repo", type=Path, default=Path("."), help="Repository root (default is the current directory).")
    parser.add_argument(
        "--registry",
        type=Path,
        help=f"Registry path relative to --repo unless absolute (defaults to {DEFAULT_REGISTRY_PATH} or the .workbay copy).",
    )
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--changed", action="store_true", help="Audit Git changes against --base and local changes.")
    mode.add_argument("--paths", nargs="+", help="Audit the supplied repository paths.")
    mode.add_argument("--all", action="store_true", help="Sweep tracked Python files in the release scope.")
    parser.add_argument("--base", help="Git base ref for --changed (default: main).")
    parser.add_argument("--roots", nargs="+", help="Scope --all to repository paths (defaults to registry authority directories).")
    parser.add_argument(
        "--defect-counts",
        type=Path,
        help="JSON counts by machine ID or path, relative to --repo unless absolute.",
    )
    parser.add_argument("--json", action="store_true", help="Emit the audit report as JSON.")
    parser.add_argument(
        "--strict",
        action=argparse.BooleanOptionalAction,
        help="Exit 1 for findings (enabled by default for --changed and --paths).",
    )
    try:
        args = parser.parse_args(argv)
        if args.roots and not args.all:
            parser.error("--roots requires --all")
        if args.base is not None and not args.changed:
            parser.error("--base requires --changed")
        try:
            repo = args.repo.resolve()
            if not repo.is_dir():
                parser.error("--repo must name a directory")
            counts = json.loads((repo / args.defect_counts).read_bytes()) if args.defect_counts else None
            if args.defect_counts and not isinstance(counts, dict):
                parser.error("--defect-counts must contain a JSON object")
            if args.all:
                report = audit_release_paths(
                    repo,
                    _state_machine_git_paths(repo, None),
                    roots=args.roots or (),
                    registry_path=args.registry,
                    defect_counts=counts,
                )
            else:
                base = args.base if args.base is not None else "main"
                paths = _state_machine_git_paths(repo, base) if args.changed else args.paths
                report = audit_changed_paths(repo, paths, registry_path=args.registry, defect_counts=counts)
        except (OSError, ValueError, subprocess.SubprocessError) as exc:
            parser.error(str(exc))
    except SystemExit as exc:
        return exc.code if isinstance(exc.code, int) else int(ExitCode.USAGE)

    if args.json:
        print(report.model_dump_json())
    else:
        print(f"State-machine audit {report.status}. Scanned {len(report.scanned_files)} Python files.")
        for item in report.triggered_verifications:
            spec = f" ({item.tla_spec})" if item.tla_spec else ""
            print(f"  {item.machine_id} requires {item.verification_tier}{spec}")
        for finding in report.findings:
            if finding.kind == "undeclared_state_machine":
                subject = f"{finding.path}:{finding.line} ({finding.smell_kind}, {finding.symbol})"
            elif finding.kind == "missing_tla_spec":
                subject = f"{finding.machine_id} ({finding.path})"
            else:
                subject = f"{finding.path or finding.machine_id} ({finding.defect_count} defects)"
            print(f"  {finding.kind} {subject}. {finding.remediation}")
    strict = args.strict if args.strict is not None else not args.all
    return int(ExitCode.REFUSED if strict and report.status == "fail" else ExitCode.OK)


def main(argv: list[str] | None = None) -> int:
    if argv is None:
        argv = sys.argv[1:]
    if argv[:1] == ["embeddings"]:
        return _run_embeddings(argv)
    if argv[:1] == ["commands"]:
        return _run_commands(argv)
    if argv[:1] == [_STATE_MACHINE_AUDIT]:
        return _run_state_machine_audit(argv[1:])
    if argv[:1] == ["report-defect"]:
        from .report_defect import run_report_defect

        return run_report_defect(argv[1:])
    if argv and argv[0] in _HANDOFF_REPORT_COMMANDS:
        return _run_handoff_report(argv)
    if argv[:1] == ["auto-fix"]:
        from workbay_handoff_mcp.cli_autofix import run_autofix_cli

        return run_autofix_cli(argv[1:])

    plugins = _plugin_commands()
    bootstrap_names = _bootstrap_subcommand_names()
    visible = sorted(set(plugins) - bootstrap_names - {"report-defect", _STATE_MACHINE_AUDIT})

    if not argv or argv[0] in ("-h", "--help"):
        print("Built-in command: report-defect (submit consumer defects to a configured private GitHub repository)")
        print(f"Built-in command: {_STATE_MACHINE_AUDIT} (audit state-machine declarations and TLA+ coverage)")
        if visible:
            print("Installed commands: " + ", ".join(visible))
    elif argv[0] in plugins:
        name = argv[0]
        if name in bootstrap_names:
            print(
                f"workbay: plugin command '{name}' ignored because it shadows a bootstrap subcommand",
                file=sys.stderr,
            )
        else:
            plugin_argv = argv[1:]
            json_mode = _wants_json(plugin_argv)
            try:
                plugin = plugins[name].load()
            except Exception as exc:
                if json_mode:
                    from workbay_protocol.cli_contract import ExitCode, emit_json

                    emit_json(
                        {
                            "ok": False,
                            "source": f"workbay {name}",
                            "error": {
                                "kind": "plugin_load_failed",
                                "type": type(exc).__name__,
                            },
                        }
                    )
                    return int(ExitCode.UNAVAILABLE)
                print(
                    f"workbay: command '{name}' failed to load: {type(exc).__name__}",
                    file=sys.stderr,
                )
                return 2
            if json_mode:
                try:
                    return plugin(plugin_argv)
                except Exception as exc:
                    from workbay_protocol.cli_contract import ExitCode, emit_json

                    emit_json(
                        {
                            "ok": False,
                            "source": f"workbay {name}",
                            "error": {
                                "kind": "internal",
                                "type": type(exc).__name__,
                            },
                        }
                    )
                    return int(ExitCode.INTERNAL)
            return plugin(plugin_argv)

    if argv and argv[0] in {"studio", "canvas"} and argv[0] not in bootstrap_names:
        print(
            f"workbay: '{argv[0]}' is not installed in this environment; from a checkout run: "
            "bash scripts/install-workbay-studio.sh <checkout>",
            file=sys.stderr,
        )
        return 2

    # Lazy import so ``import workbay.cli`` does not hard-require the bootstrap
    # distribution at module load (keeps the pure argv transform importable on
    # its own and testable without the full dependency tree).
    from workbay_bootstrap.cli import main as bootstrap_main

    return bootstrap_main(_install_argv(argv))


if __name__ == "__main__":  # pragma: no cover - exercised via the console script
    raise SystemExit(main())
