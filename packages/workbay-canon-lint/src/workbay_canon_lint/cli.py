"""Installed WorkBay entry point for deterministic Canon checks and queries."""

from __future__ import annotations

import argparse
import sqlite3
import sys
from pathlib import Path
from typing import NoReturn

from pydantic import ValidationError
from workbay_protocol.canon_lint import CanonDecisionLintReport, CanonLintError, CanonLintReport
from workbay_protocol.canon_pin import (
    PUBLISHED_CANON_LINK,
    CanonPinError,
    resolve_canon_pin,
)
from workbay_protocol.cli_contract import ExitCode, JsonArgumentParser, emit_json, exit_code_for, run_json_command

from . import engine, registry
from .adapters.decision import DecisionPayload, lint_decision, lint_decision_text
from .canon_loader import TRIGGER_INDEX_PATH, CanonLoadError, load_pinned_canon
from .config import load_config
from .query import DEFAULT_LIMIT, MAX_LIMIT, CanonQuery

_QUERY_COMMANDS = {"route", "search", "retrieve"}


class _QueryJsonParser(JsonArgumentParser):
    def error(self, message: str) -> NoReturn:
        print(f"{self.prog}: {message}", file=sys.stderr)
        super().error(message)


def _query_limit(value: str) -> int:
    message = f"expected an integer from 1 to {MAX_LIMIT}"
    try:
        limit = int(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError(message) from exc
    if not 1 <= limit <= MAX_LIMIT:
        raise argparse.ArgumentTypeError(message)
    return limit


def _parser(prog: str, *, json_query: bool = False) -> argparse.ArgumentParser:
    parser_class = _QueryJsonParser if json_query else argparse.ArgumentParser
    parser = parser_class(prog=prog)
    verbs = parser.add_subparsers(dest="command", required=True)
    for verb, help_text in (
        ("lint", "Check workspace files using the repository's configured adapters"),
        ("check-drift", "Verify the release manifest and the registered rule rows"),
    ):
        subparser = verbs.add_parser(verb, help=help_text)
        subparser.add_argument("--workspace-root", type=Path, default=Path.cwd())
        subparser.add_argument("--canon-root", type=Path)
        subparser.add_argument("--require-manifest-sha256", help=argparse.SUPPRESS)
        subparser.add_argument("--json", action="store_true", help="Emit a schema-validated report")
        if verb == "lint":
            selection = subparser.add_mutually_exclusive_group()
            selection.add_argument(
                "--files", nargs="+", metavar="PATH", help="Scan only these workspace-relative files"
            )
            selection.add_argument(
                "--staged",
                action="store_const",
                const="staged",
                dest="mode",
                help="Scan staged changes as stored in the Git index",
            )
            selection.add_argument(
                "--changed",
                action="store_const",
                const="changed",
                dest="mode",
                help="Scan staged, unstaged and untracked changes in the workspace",
            )
            subparser.set_defaults(mode="tracked")
            subparser.add_argument("--quiet", action="store_true", help="Suppress clean results")
    decision = verbs.add_parser("lint-decision", help="Check a decision for policy signals and missing measurements")
    decision_input = decision.add_mutually_exclusive_group()
    decision_input.add_argument("payload", nargs="?", help="Decision JSON object, or - to read from stdin")
    decision_input.add_argument("--payload", dest="payload_option", help="Decision JSON object")
    decision_input.add_argument("--decision", help="Decision text for policy advisories")
    decision.add_argument("--rationale", help="Rationale to check with --decision")
    decision.add_argument("--files", nargs="+", metavar="PATH", help="Associated paths for context")
    decision.add_argument("--json", action="store_true", help="Emit a schema-validated report")
    decision.add_argument("--quiet", action="store_true", help="Suppress clean results")
    bump = verbs.add_parser("bump", help="Verify the active release and report row status for every check")
    bump.add_argument("--workspace-root", type=Path, default=Path.cwd())
    bump.add_argument("--canon-root", type=Path, help=f"Candidate release (default: ~/{PUBLISHED_CANON_LINK})")
    bump.add_argument("--json", action="store_true", help="Emit structured per-check results")
    metrics = verbs.add_parser(
        "reversal-metrics", help="Report Canon-triggered decision reversal metrics from handoff.db"
    )
    metrics.add_argument("--workspace-root", type=Path, default=Path.cwd())
    metrics.add_argument(
        "--db-path", type=Path, help="Path to handoff.db (default: <workspace-root>/.task-state/handoff.db)"
    )
    metrics.add_argument("--task-ref", help="Filter metrics to a single task_ref")
    metrics.add_argument("--json", action="store_true", help="Emit structured JSON output")
    sync_vm = verbs.add_parser("sync-vm", help="Publish the verified host canon release to the remote offload VM")
    sync_vm.add_argument("--host", help="SSH destination (default: WORKBAY_REMOTE_GATE_HOST)")
    sync_vm.add_argument("--canon-root", type=Path, help=f"Host canon release (default: ~/{PUBLISHED_CANON_LINK})")
    sync_vm.add_argument("--json", action="store_true", help="Emit structured JSON receipt")
    route = verbs.add_parser("route", help="Show indexed triggers for an artifact route or list available routes")
    route_selection = route.add_mutually_exclusive_group(required=True)
    route_selection.add_argument("route_name", nargs="?", help="Artifact route name")
    route_selection.add_argument("--list-routes", action="store_true", help="List the available artifact routes")
    search = verbs.add_parser("search", help="Search indexed triggers and rule metadata")
    search.add_argument("query", help="Case-insensitive search terms or a rule ID")
    search.add_argument("--route", help="Filter to an artifact route")
    retrieve = verbs.add_parser("retrieve", help="Read exact published rule rows or look up withdrawn IDs")
    retrieve.add_argument("rule_ids", nargs="+", metavar="RULE_ID", help=f"Up to {MAX_LIMIT} Canon rule IDs")
    retrieve.add_argument(
        "--with-cards", action="store_true", help="Include the reasoning cards' Verification sections"
    )
    for query in (route, search, retrieve):
        query.add_argument("--canon-root", type=Path, help=f"Canon release (default: ~/{PUBLISHED_CANON_LINK})")
        query.add_argument("--require-manifest-sha256", help=argparse.SUPPRESS)
        query.add_argument("--json", action="store_true", help="Emit one structured JSON result")
    for query in (route, search):
        query.add_argument("--tier", choices=("B", "S", "J"), help="Filter to a tier")
        query.add_argument(
            "--limit",
            default=DEFAULT_LIMIT,
            type=_query_limit,
            help=f"Result limit (default {DEFAULT_LIMIT}, max {MAX_LIMIT})",
        )
    return parser


def _print_file_report(report: CanonLintReport) -> None:
    if not report.ok:
        return
    if report.command == "check-drift":
        print(f"Canon {report.canon_version}: verified {report.checks_checked} registered checks")
        return
    for finding in report.findings:
        print(f"{finding.path}:{finding.line}: {finding.tier} {finding.rule_id} {finding.evidence_snippet}")
    print(f"{report.files_checked} files checked, {len(report.findings)} findings, {report.exempted_count} exempted")


def _lint_decision(args: argparse.Namespace, parser: argparse.ArgumentParser) -> int:
    if args.json:
        parser = JsonArgumentParser(prog=f"{parser.prog} lint-decision")
    if args.decision is not None:
        advisories = lint_decision_text(args.decision, args.rationale or "")
    else:
        if args.rationale is not None:
            parser.error("--rationale requires --decision")
        source = args.payload_option if args.payload_option is not None else args.payload
        if source is None and sys.stdin.isatty():
            parser.error("provide a decision JSON object or --decision")
        try:
            payload = DecisionPayload.model_validate_json(sys.stdin.read() if source in (None, "-") else source)
        except (OSError, UnicodeError, ValidationError):
            parser.error("expected a decision JSON object with a nonblank key and optional rationale and evidence")
        advisories = lint_decision(payload)

    degraded = any(advisory["check_id"] == registry.DECISION_PERF_CHECK.check_id for advisory in advisories)
    report = CanonDecisionLintReport(ok=True, advisories=advisories, degraded=degraded)
    payload = report.model_dump(mode="json")
    if report.advisories or not args.quiet:
        if args.json:
            emit_json(payload)
        else:
            for advisory in report.advisories:
                print(f"{advisory.tier} {advisory.rule_id}: {advisory.message} ({advisory.matched_signal})")
            print(f"{len(report.advisories)} advisories")
    return int(exit_code_for(payload))


def _reversal_metrics(args: argparse.Namespace) -> int:
    db_path = (
        args.db_path.expanduser() if args.db_path is not None else (args.workspace_root / ".task-state/handoff.db")
    )
    if not db_path.is_file():
        payload = {"ok": False, "command": "reversal-metrics", "error": f"handoff database not found: {db_path}"}
        if args.json:
            emit_json(payload)
        else:
            print(f"workbay canon: {payload['error']}", file=sys.stderr)
        return int(ExitCode.POLICY_REFUSED)
    conn = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True)
    try:
        cols = {row[1] for row in conn.execute("PRAGMA table_info(decisions)").fetchall()}
        if not {"supersedes_decision_id", "reversal_cause"} <= cols:
            total = int(
                conn.execute(
                    "SELECT COUNT(*) FROM decisions WHERE (? IS NULL OR task_ref = ?)",
                    (args.task_ref, args.task_ref),
                ).fetchone()[0]
            )
            metrics = {
                "total_decisions": total,
                "reversals_total": 0,
                "canon_reversals": 0,
                "canon_reversal_rate": 0.0,
                "by_rule_id": {},
            }
        else:
            groups = conn.execute(
                """
                SELECT CASE
                           WHEN supersedes_decision_id IS NOT NULL
                                AND LOWER(reversal_cause) LIKE 'canon:%'
                                AND LENGTH(TRIM(substr(reversal_cause, 7))) > 0
                           THEN UPPER(TRIM(substr(reversal_cause, 7)))
                       END AS rule_id,
                       COUNT(*) AS decisions_total,
                       COUNT(supersedes_decision_id) AS reversals_total
                FROM decisions
                WHERE (? IS NULL OR task_ref = ?)
                GROUP BY rule_id
                """,
                (args.task_ref, args.task_ref),
            )
            total_decisions = reversals_total = 0
            by_rule_id: dict[str, int] = {}
            for rule_id, decisions_count, reversals_count in groups:
                total_decisions += decisions_count
                reversals_total += reversals_count
                if rule_id is not None:
                    by_rule_id[rule_id] = decisions_count
            canon_reversals = sum(by_rule_id.values())
            metrics = {
                "total_decisions": total_decisions,
                "reversals_total": reversals_total,
                "canon_reversals": canon_reversals,
                "canon_reversal_rate": canon_reversals / total_decisions if total_decisions else 0.0,
                "by_rule_id": by_rule_id,
            }
    finally:
        conn.close()
    payload = {"ok": True, "command": "reversal-metrics", "task_ref": args.task_ref, **metrics}
    if args.json:
        emit_json(payload)
    else:
        scope = args.task_ref or "all tasks"
        print(
            f"Canon reversal metrics ({scope}): {metrics['canon_reversals']} canon reversals / "
            f"{metrics['reversals_total']} total reversals / {metrics['total_decisions']} decisions "
            f"({metrics['canon_reversal_rate']:.2%})"
        )
        for rule_id, count in sorted(metrics["by_rule_id"].items()):
            print(f"  {rule_id}: {count}")
    return int(ExitCode.OK)


def _bump(args: argparse.Namespace) -> int:
    receipt = {"schema": "workbay-canon-lint/bump@2", "command": "bump"}
    try:
        root = engine.workspace_root(args.workspace_root)
        load_config(root, missing_ok=True)
        release = load_pinned_canon(resolve_canon_pin(args.canon_root))
    except (CanonPinError, CanonLoadError, engine.CanonRunError) as exc:
        path = getattr(exc, "path", None)
        print(f"workbay canon: {exc.code}: {exc}" + (f" ({path})" if path else ""), file=sys.stderr)
        if args.json:
            error = CanonLintError(code=exc.code, message=str(exc), path=path if path and path.strip() else None)
            emit_json({**receipt, "ok": False, "errors": [error.model_dump(mode="json")]})
        return int(ExitCode.POLICY_REFUSED)

    checks = [
        {
            "check_id": check.check_id,
            "rule_id": check.rule_id,
            "status": "ok" if engine.row_matches(release, check) else "drift",
        }
        for check in registry.CHECKS
    ]
    ok = all(check["status"] == "ok" for check in checks)
    if args.json:
        emit_json(
            {
                **receipt,
                "ok": ok,
                "canon_version": release.version,
                "manifest_sha256": release.manifest_sha256,
                "checks": checks,
            }
        )
    else:
        print(f"Canon {release.version} ({release.manifest_sha256})")
        for check in checks:
            print(f"{check['check_id']} ({check['rule_id']}): {check['status']}")
    return int(ExitCode.OK if ok else ExitCode.POLICY_REFUSED)


def _sync_vm(args: argparse.Namespace) -> int:
    try:
        from workbay_orchestrator_mcp.orchestration.canon_vm_sync import (
            CanonSyncError,
            sync_vm_canon_over_ssh,
        )
    except ImportError:
        message = "mcp-workbay-orchestrator is required for workbay canon sync-vm"
        if args.json:
            emit_json(
                {"ok": False, "command": "sync-vm", "error": {"code": "orchestrator_unavailable", "message": message}}
            )
        else:
            print(f"workbay canon: {message}", file=sys.stderr)
        return int(ExitCode.UNAVAILABLE)

    try:
        pin, receipt = sync_vm_canon_over_ssh(host=args.host, canon_root=args.canon_root)
    except (CanonPinError, CanonSyncError) as exc:
        if args.json:
            emit_json({"ok": False, "command": "sync-vm", "error": {"code": exc.code, "message": str(exc)}})
        else:
            print(f"workbay canon: {exc.code}: {exc}", file=sys.stderr)
        return int(ExitCode.POLICY_REFUSED)

    payload = {
        "ok": True,
        "command": "sync-vm",
        "canon_version": pin.version,
        "action": receipt.action,
        "vm_manifest_sha256": receipt.vm_manifest_sha256,
    }
    if args.json:
        emit_json(payload)
    else:
        print(f"Canon {pin.version}: {receipt.action} ({receipt.vm_manifest_sha256})")
    return int(ExitCode.OK)


def _query_payload(args: argparse.Namespace, prog: str) -> dict:
    try:
        pin = resolve_canon_pin(args.canon_root, expected_manifest_sha256=args.require_manifest_sha256)
        query = CanonQuery(pin)
        if args.command == "search":
            result = query.search(args.query, route=args.route, tier=args.tier, limit=args.limit)
        elif args.command == "retrieve":
            result = query.retrieve(args.rule_ids, with_cards=args.with_cards)
        elif args.list_routes:
            result = query.list_routes(tier=args.tier, limit=args.limit)
        else:
            result = query.route(args.route_name, tier=args.tier, limit=args.limit)
    except (CanonPinError, CanonLoadError) as exc:
        code, message = exc.code, str(exc)
        path = getattr(exc, "path", None)
        cause = exc.__cause__
        # The published pin checks member paths before the trigger index loader runs.
        if (
            isinstance(exc, CanonPinError)
            and exc.reason == "unreadable"
            and isinstance(cause, FileNotFoundError)
            and cause.filename
            and Path(cause.filename).match(TRIGGER_INDEX_PATH)
        ):
            code, message, path = (
                "trigger_index_missing",
                "The release trigger index is unavailable",
                TRIGGER_INDEX_PATH,
            )
        print(f"{prog}: {code}: {message}" + (f" ({path})" if path else ""), file=sys.stderr)
        return {
            "ok": False,
            "command": args.command,
            "error": {"kind": "policy_refused", "code": code, "message": message, "path": path},
        }
    return {
        "ok": True,
        "command": args.command,
        "canon_version": pin.version,
        "manifest_sha256": pin.manifest_sha256,
        **result,
    }


def _print_query(payload: dict, args: argparse.Namespace) -> None:
    routes = payload.get("routes", ())
    results = payload.get("results", ())
    if payload.get("truncated"):
        shown = len(routes) + len(results)
        print(
            f"truncated: showing {shown} of {payload['total']} (limit={payload['limit']}); "
            "raise --limit or filter with --tier",
            file=sys.stderr,
        )
    if payload.get("unknown_route"):
        route_name = args.route if args.command == "search" else args.route_name
        print(
            f"no such route {route_name!r}; run 'workbay canon route --list-routes' to see valid routes",
            file=sys.stderr,
        )
    for name in routes:
        print(name)
    for result in results:
        rule_id = result["id"]
        match result.get("status"):
            case "active":
                print(result["row"])
                for card in result.get("card_verifications", ()):
                    print(f"\n{card['source_locator']}\n{card['verification']}")
            case "withdrawn":
                successor = result["superseded_by"]
                print(f"{rule_id} withdrawn" + (f" (superseded by {successor})" if successor else ""))
            case "not_found":
                print(f"{rule_id} not found")
            case _:
                print(f"{rule_id} {result['tier']}·{result['phase']} {result['trigger']}")


def canon_main(argv: list[str] | None = None, *, prog: str = "workbay canon") -> int:
    argv = sys.argv[1:] if argv is None else argv
    options = argv[: argv.index("--")] if "--" in argv else argv
    json_query = bool(options and options[0] in _QUERY_COMMANDS and "--json" in options)
    parser = _parser(prog, json_query=json_query)
    args = parser.parse_args(argv)
    if args.command in _QUERY_COMMANDS:
        if args.command == "retrieve" and len(args.rule_ids) > MAX_LIMIT:
            parser.error(f"retrieve accepts at most {MAX_LIMIT} rule IDs")
        if args.json:
            return run_json_command(lambda: _query_payload(args, prog), source=f"{prog} {args.command}")
        payload = _query_payload(args, prog)
        if payload["ok"]:
            _print_query(payload, args)
        return int(exit_code_for(payload))
    if args.command == "lint-decision":
        return _lint_decision(args, parser)
    if args.command == "reversal-metrics":
        return _reversal_metrics(args)
    if args.command == "bump":
        return _bump(args)
    if args.command == "sync-vm":
        return _sync_vm(args)
    try:
        root = engine.workspace_root(args.workspace_root)
        config = load_config(root)
        pin = resolve_canon_pin(args.canon_root, expected_manifest_sha256=args.require_manifest_sha256)
        code, report = engine.run(
            args.command,
            root,
            pin,
            config,
            mode=getattr(args, "mode", "tracked"),
            files=getattr(args, "files", None),
        )
    except (CanonPinError, CanonLoadError, engine.CanonRunError) as exc:
        print(f"workbay canon: {exc.code}: {exc}", file=sys.stderr)
        path = getattr(exc, "path", None)
        report = CanonLintReport(
            command=args.command,
            ok=False,
            errors=[CanonLintError(code=exc.code, message=str(exc), path=path if path and path.strip() else None)],
        )
        code = ExitCode.POLICY_REFUSED
    report.degraded = code == ExitCode.DEGRADED
    payload = report.model_dump(mode="json", by_alias=True)
    if not (getattr(args, "quiet", False) and report.ok and not report.findings):
        if args.json:
            emit_json(payload)
        else:
            _print_file_report(report)
    if code in (ExitCode.REFUSED, ExitCode.POLICY_REFUSED):
        return int(code)
    return int(exit_code_for(payload))
