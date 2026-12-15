"""Issue and inspect operator grants for review-cycle rounds."""
from __future__ import annotations

import argparse
import json
import os
import pwd
import sys
import tempfile
import uuid
from datetime import datetime, timezone
from functools import partial
from pathlib import Path

from .review_cycle_grant_policy import summarize_subject_grants
from .review_cycle_ledger import (
    KINDS,
    LedgerDecision,
    ReviewCycleLedger,
    _authenticated_legacy_predecessor_charges,
    _Hold,
    _Unchanged,
    effective_outcome_class,
    read_approvals,
    subject_accounting,
)


def _write_grant(directory: Path, record: dict) -> None:
    directory.mkdir(parents=True, exist_ok=True)
    raw = json.dumps(record, sort_keys=True, indent=2).encode() + b"\n"
    with tempfile.NamedTemporaryFile(dir=directory, prefix=".grant-", delete=False) as handle:
        temporary = Path(handle.name)
        try:
            handle.write(raw)
            handle.flush()
            os.fsync(handle.fileno())
            os.replace(temporary, directory / (record["approval_id"] + ".json"))
            fd = os.open(directory, os.O_RDONLY | os.O_DIRECTORY)
            try:
                os.fsync(fd)
            finally:
                os.close(fd)
        finally:
            temporary.unlink(missing_ok=True)


def _next_round(ledger: ReviewCycleLedger, data: dict, subject: str, kind: str) -> int:
    charged: int = subject_accounting(data, subject, ledger.policy)["charged_rows"][kind]
    if kind == "analysis" or ledger.repo is None:
        return charged + 1

    if not any(row["subject_branch"] == subject and row["kind"] != "analysis" for row in data["rows"].values()):
        from .review_ratchet import RatchetRefused, verified_legacy_source_history

        # First source or gate dispatch verifies this history and imports one
        # charged implement row per source. Project that import without writing it.
        try:
            history = verified_legacy_source_history(ledger.repo, subject)
        except RatchetRefused as exc:
            raise _Unchanged(LedgerDecision("ledger_hold", str(exc))) from exc
        if kind == "implement":
            charged += len(history)

    # The predecessor reader accounts for separate request-less invocations.
    return charged + _authenticated_legacy_predecessor_charges(ledger.repo, data, subject, kind) + 1


def _with_grant_status(ledger: ReviewCycleLedger, records: list[dict]) -> list[dict]:
    data = ledger._read() if ledger.path.exists() else {"rows": {}, "subjects": {}}
    grants_by_scope: dict[tuple[str, str], list[dict]] = {}
    for record in records:
        grants_by_scope.setdefault((record["subject_branch"], record["kind"]), []).append(record)

    status_by_id: dict[str, dict] = {}
    for (subject, kind), grants in grants_by_scope.items():
        summary = summarize_subject_grants(
            grants,
            data["rows"].values(),
            subject=subject,
            kind=kind,
            next_round=_next_round(ledger, data, subject, kind),
            effective_outcome_fn=partial(effective_outcome_class, data),
        )
        for evaluation in summary["grants"]:
            approval_id = evaluation["approval_id"]
            status_by_id[approval_id] = {
                "grant_state": evaluation["state"],
                "use_count": evaluation["use_count"],
                "reusable_for_next_round": approval_id == summary["selected_approval_id"],
            }
    return [{**record, **status_by_id[record["approval_id"]]} for record in records]


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    grant = commands.add_parser("grant")
    listing = commands.add_parser("list")
    backfill = commands.add_parser("backfill-close")
    backfill.add_argument("--record", type=Path, required=True)
    for command in (grant, listing, backfill):
        command.add_argument("--repo", type=Path, required=True)
    grant.add_argument("--subject", required=True)
    listing.add_argument("--subject")
    listing.add_argument(
        "--with-status", action="store_true", help="Show grant uses and which grant would cover the next round if required."
    )
    grant.add_argument("--kind", choices=sorted(KINDS), required=True)
    grant.add_argument("--round", type=int, required=True)
    grant.add_argument("--reason", required=True)
    args = parser.parse_args(argv)
    if args.command == "backfill-close":
        from .lane_close_backfill import backfill_close

        status, result = backfill_close(args.repo, args.record, local_tty=sys.stdin.isatty())
        print(json.dumps(result, sort_keys=True))
        return status
    if args.command == "grant":
        if not sys.stdin.isatty():
            parser.error("operator approval requires a TTY on stdin")
        if not args.reason.strip() or not args.subject.strip():
            parser.error("subject and reason must be non-empty")
    try:
        # Use the live authority and policy, including linked-worktree handling.
        from .review_cycle_dispatch import runtime_ledger

        ledger = runtime_ledger(args.repo)
        if args.command == "list":
            records = [
                record for record in read_approvals(ledger.path.parent)
                if args.subject is None or record["subject_branch"] == args.subject
            ]
            if args.with_status:
                records = _with_grant_status(ledger, records)
            print(json.dumps(records, sort_keys=True))
            return 0

        def operation(data):
            next_round = _next_round(ledger, data, args.subject, args.kind)
            if args.round < next_round:
                raise _Unchanged(LedgerDecision("ledger_hold", f"round must be at least the subject's next round ({next_round})"))
            record = dict(approval_id=uuid.uuid4().hex, subject_branch=args.subject, kind=args.kind,
                          round=args.round, reason=args.reason.strip(), approved_by=pwd.getpwuid(os.getuid()).pw_name,
                          created_at=datetime.now(timezone.utc).isoformat())
            # The ledger lock serializes the next-round check against reservations.
            # Grant files are atomic; only reserve() can consume one on a new row.
            _write_grant(ledger.path.parent / "review_cycle_approvals", record)
            raise _Unchanged(LedgerDecision("granted", row=record))

        grant_result = ledger._transaction(operation)
        if grant_result.status != "granted":
            parser.error(grant_result.reason)
        print(json.dumps(grant_result.row, sort_keys=True))
        return 0
    except (_Hold, OSError, ValueError) as exc:
        parser.error(str(exc))


if __name__ == "__main__":
    raise SystemExit(main())
