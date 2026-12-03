"""Send redacted consumer defect reports from a local outbox to GitHub Issues."""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import platform
import re
import subprocess
import tempfile
import unicodedata
from datetime import UTC, datetime
from pathlib import Path
from typing import NoReturn, TypedDict, cast

from workbay_protocol.cli_contract import ExitCode, JsonArgumentParser, emit_json, exit_code_for, run_json_command
from workbay_protocol.lifecycle_coordination import LifecycleLease, LifecycleLeaseTimeout

from . import __version__

_SOURCE = "workbay report-defect"
_REPO_ENV = "WORKBAY_DEFECT_REPO"
_REPO_CONFIG = Path(".workbay", "defect-repo")
_REPO = re.compile(r"[a-zA-Z0-9][a-zA-Z0-9-]{0,38}/[a-zA-Z0-9._-]{1,100}")
_SHA = re.compile(r"(?:[0-9a-f]{40}|[0-9a-f]{64})")
_TIMESTAMP = re.compile(r"[0-9]{8}T[0-9]{12}Z")
_SPOOL_DIR = Path(".task-state", "defect-spool")
_REPORT_SCHEMA_VERSION = 2
_REDACTED = "[REDACTED]"
_REDACTED_PRIVATE_KEY = "[REDACTED_PRIVATE_KEY]"
_TEXT_FIELDS = ("title", "summary", "details", "error_excerpt", "error_class", "signature")

_CONTROLS = re.compile(r"\x1b\[[0-?]*[ -/]*[@-~]|[\x00-\x08\x0b-\x1f\x7f-\x9f\ud800-\udfff]")
_PRIVATE_KEY_LABEL = r"[A-Z0-9 ]*PRIVATE KEY(?: BLOCK)?"
_PRIVATE_KEY_BLOCK = re.compile(
    rf"-----BEGIN (?P<label>{_PRIVATE_KEY_LABEL})-----"
    # A second header before the matching footer makes the remainder ambiguous.
    rf"(?:(?:(?!-----BEGIN {_PRIVATE_KEY_LABEL}-----).)*?"
    r"^[ \t]*-----END (?P=label)-----(?=[ \t]*(?:[\"'][ \t]*)?$)|.*\Z)",
    re.MULTILINE | re.DOTALL,
)
_ENV_DUMP = re.compile(
    r"(?im)^[ \t]*(?:env(?:ironment)?(?:[ \t]+(?:dump|variables))?|printenv|os\.environ)"
    r"[ \t]*[:=][^\n]*(?:\n(?![ \t]*$)[^\n]*)*"
)
_QUOTED = r""""(?:[^"\\]|\\[\s\S])*"|'(?:[^'\\]|\\[\s\S])*'"""
_VALUE = rf"(?:(?P<quoted>{_QUOTED})|[^\n]*)"
_ENV_ASSIGNMENT = re.compile(
    rf"""(?m)(^[ \t]*(?:export[ \t]+)?[A-Z_][A-Z0-9_]*[ \t]*=[ \t]*|["'][A-Z_][A-Z0-9_]*["'][ \t]*:[ \t]*){_VALUE}"""
)
_SECRET_ASSIGNMENT = re.compile(
    rf"""(?i)(\b(?:[a-z0-9_]*_)?(?:token|secret|key|password|passwd|credentials?|access_key_id|"""
    rf"""database_url|dsn|authorization)["']?[ \t]*[:=][ \t]*){_VALUE}"""
)
_INLINE_SECRET = re.compile(
    rf"""(?i)\b(?:(?:ghp_|github_pat_|sk-)[a-z0-9._~+/=-]+|bearer[ \t]+(?:{_QUOTED}|[^\s"'<>(),;\[\]{{}}]+))"""
)
_QUOTED_HOME = re.compile(r"""(?i)(["'\x60])/(?:Users|home)/[^\n]*?\1""")
_HOME_PATH = re.compile(r"""(?i)/(?:Users|home)/(?:\\[ \t]|[^\s"'\x60<>()\[\]{},;:])+""")
_FINGERPRINT_MARKER = re.compile(r"\[wb-fp:[0-9a-f]{12}\]", re.IGNORECASE)


class _Provenance(TypedDict):
    workbay_version: str
    git_sha: str | None
    os: str
    python: str


class _Report(TypedDict):
    schema_version: int
    created_at: str
    repo: str
    title: str
    summary: str
    details: str
    error_excerpt: str
    error_class: str
    signature: str
    fingerprint: str
    allow_duplicate: bool
    provenance: _Provenance


class _InvalidReport(ValueError):
    """A spool record failed schema or redaction validation."""


class _LegacyReport(_InvalidReport):
    """The old scrubber could erase a key's header while leaving its body intact."""


class _DefectError(Exception):
    """An expected failure with a message safe to show to the caller."""

    def __init__(self, kind: str, message: str) -> None:
        super().__init__(message)
        self.kind = kind


def _redaction_marker(match: re.Match[str]) -> str:
    return _REDACTED_PRIVATE_KEY if _REDACTED_PRIVATE_KEY in match[0] else _REDACTED


def _redact_assignment(match: re.Match[str]) -> str:
    quoted = match["quoted"]
    quote = quoted[0] if quoted else ""
    return f"{match[1]}{quote}{_redaction_marker(match)}{quote}"


def _scrub(text: str) -> str:
    text = _CONTROLS.sub("", text.replace("\r\n", "\n").replace("\r", "\n"))
    text = _PRIVATE_KEY_BLOCK.sub(_REDACTED_PRIVATE_KEY, text)
    text = _ENV_DUMP.sub(_redaction_marker, text)
    text = _ENV_ASSIGNMENT.sub(_redact_assignment, text)
    text = _SECRET_ASSIGNMENT.sub(_redact_assignment, text)
    text = _INLINE_SECRET.sub(_REDACTED, text)
    text = _QUOTED_HOME.sub(_REDACTED, text)
    text = _HOME_PATH.sub(_REDACTED, text)
    return _FINGERPRINT_MARKER.sub(_REDACTED, text).strip()


def _fingerprint(error_class: str, signature: str) -> str:
    parts = [" ".join(unicodedata.normalize("NFKC", value).casefold().split()) for value in (error_class, signature)]
    digest = hashlib.sha256(json.dumps(parts, separators=(",", ":")).encode()).hexdigest()
    return f"[wb-fp:{digest[:12]}]"


def _valid_repo(repo: object) -> bool:
    return isinstance(repo, str) and bool(_REPO.fullmatch(repo)) and repo.split("/")[1] not in {".", ".."}


def _resolve_repo(explicit_repo: str | None, root: Path) -> str:
    repo = explicit_repo if explicit_repo is not None else os.environ.get(_REPO_ENV) or None
    if repo is None:
        config = root / _REPO_CONFIG
        try:
            if config.is_file():
                repo = config.read_text(encoding="utf-8").removesuffix("\n") or None
        except (OSError, UnicodeError) as exc:
            raise _DefectError("usage", f"Could not read {_REPO_CONFIG}. Provide one GitHub OWNER/REPO.") from exc
    if repo is None:
        raise _DefectError(
            "defect_repo_unconfigured",
            f"Set --repo OWNER/REPO, set {_REPO_ENV}, or write OWNER/REPO to {_REPO_CONFIG} in the worktree root.",
        )
    if not _valid_repo(repo):
        raise _DefectError("usage", "The repository must be a GitHub OWNER/REPO.")
    return repo


def _valid_text(value: object) -> bool:
    return isinstance(value, str) and _scrub(value) == value


def _validate_report(data: object) -> _Report:
    """Check the versioned spool schema and the redaction invariant on replay."""
    if not isinstance(data, dict) or data.keys() != _Report.__required_keys__:
        raise _InvalidReport
    version = data["schema_version"]
    if type(version) is not int:
        raise _InvalidReport
    if version == 1:
        raise _LegacyReport
    if version != _REPORT_SCHEMA_VERSION:
        raise _InvalidReport
    timestamp = data["created_at"]
    if not isinstance(timestamp, str) or not _TIMESTAMP.fullmatch(timestamp) or not _valid_repo(data["repo"]):
        raise _InvalidReport
    if not all(_valid_text(data[key]) for key in _TEXT_FIELDS) or type(data["allow_duplicate"]) is not bool:
        raise _InvalidReport
    if not data["title"] or "\n" in data["title"] or not data["error_class"]:
        raise _InvalidReport
    if data["fingerprint"] != _fingerprint(data["error_class"], data["signature"] or data["title"]):
        raise _InvalidReport
    provenance = data["provenance"]
    if not isinstance(provenance, dict) or provenance.keys() != _Provenance.__required_keys__:
        raise _InvalidReport
    if not all(_valid_text(provenance[key]) and provenance[key] for key in ("workbay_version", "os", "python")):
        raise _InvalidReport
    sha = provenance["git_sha"]
    if sha is not None and (not isinstance(sha, str) or not _SHA.fullmatch(sha)):
        raise _InvalidReport
    return cast("_Report", data)


def _git(*args: str) -> str:
    try:
        result = subprocess.run(  # noqa: S603
            ["git", "rev-parse", *args],  # noqa: S607
            stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL,
            encoding="utf-8",
            errors="surrogateescape",
            timeout=5,
            check=False,
        )
    except (OSError, subprocess.TimeoutExpired):
        return ""
    return result.stdout.rstrip("\n") if result.returncode == 0 else ""


def _make_report(args: argparse.Namespace, repo: str) -> _Report:
    title = _scrub(" ".join(_scrub(args.title).split()))
    error_class = _scrub(args.error_class or "") or "unspecified"
    signature = _scrub(args.signature or "")
    sha = _git("--verify", "HEAD")
    return _validate_report(
        {
            "schema_version": _REPORT_SCHEMA_VERSION,
            "created_at": datetime.now(UTC).strftime("%Y%m%dT%H%M%S%fZ"),
            "repo": repo,
            "title": title,
            "summary": _scrub(args.summary or ""),
            "details": _scrub(args.details or ""),
            "error_excerpt": _scrub("\n".join(args.error_excerpt)),
            "error_class": error_class,
            "signature": signature,
            "fingerprint": _fingerprint(error_class, signature or title),
            "allow_duplicate": args.allow_duplicate,
            "provenance": {
                "workbay_version": _scrub(__version__),
                "git_sha": sha if _SHA.fullmatch(sha) else None,
                "os": _scrub(platform.system() or "unknown"),
                "python": platform.python_version(),
            },
        }
    )


def _spool_name(report: _Report) -> str:
    digest = report["fingerprint"].removeprefix("[wb-fp:").removesuffix("]")
    return f"{report['created_at']}-{digest}.json"


def _enqueue(spool: Path, report: _Report) -> Path:
    spool.mkdir(mode=0o700, parents=True, exist_ok=True)
    path = spool / _spool_name(report)
    with tempfile.NamedTemporaryFile(
        mode="w", encoding="utf-8", dir=spool, prefix=".pending-", delete=False
    ) as pending:
        temp_path = Path(pending.name)
        try:
            json.dump(report, pending, ensure_ascii=False, indent=2)
            pending.write("\n")
            pending.flush()
            os.fsync(pending.fileno())
            # Publish only a complete record and never overwrite another submission.
            os.link(temp_path, path)
        finally:
            temp_path.unlink()
    return path


def _load_report(path: Path) -> _Report:
    if path.is_symlink() or not path.is_file():
        raise _InvalidReport
    report = _validate_report(json.loads(path.read_text(encoding="utf-8")))
    if path.name != _spool_name(report):
        raise _InvalidReport
    return report


def _gh(*args: str, body: str = "") -> str | None:
    # Use the same host for the visibility probe, lookup, and create. Discard
    # diagnostic streams that can contain credentials or local paths.
    env = {**os.environ, "GH_HOST": "github.com", "GH_PROMPT_DISABLED": "1"}
    for name in ("GH_REPO", "GH_DEBUG", "GH_FORCE_TTY"):
        env.pop(name, None)
    try:
        result = subprocess.run(  # noqa: S603
            ["gh", *args],  # noqa: S607
            input=body,
            stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL,
            encoding="utf-8",
            errors="replace",
            env=env,
            timeout=20,
            check=False,
        )
    except (OSError, subprocess.TimeoutExpired):
        return None
    return result.stdout.strip() if result.returncode == 0 else None


def _require_private(repo: str) -> None:
    private = _gh("api", f"repos/{repo}", "--jq", ".private")
    if private == "false":
        raise _DefectError("repo_not_private", "The GitHub repository is public. The report remains queued.")
    if private != "true":
        raise _DefectError(
            "visibility_unverified", "Could not verify private GitHub visibility. The report remains queued."
        )


def _issue_number(repo: str, url: object) -> int | None:
    if not isinstance(url, str):
        return None
    match = re.fullmatch(
        rf"https://github\.com/{re.escape(repo)}/issues/([1-9][0-9]{{0,19}})", url, flags=re.IGNORECASE
    )
    return int(match[1]) if match else None


def _find_duplicate(repo: str, fingerprint: str) -> int | None:
    output = _gh(
        "issue", "list", "--repo", repo, "--state", "open", "--search", f'"{fingerprint}"', "--json", "number,title,url"
    )
    try:
        matches = json.loads(output) if output is not None else None
    except ValueError:
        matches = None
    if not isinstance(matches, list):
        raise _DefectError("provider_unavailable", "Could not search open GitHub issues. The report remains queued.")

    for match in matches:
        if (
            not isinstance(match, dict)
            or not isinstance(match.get("title"), str)
            or type(match.get("number")) is not int
        ):
            raise _DefectError(
                "provider_unavailable", "GitHub returned an invalid issue match. The report remains queued."
            )
        if _issue_number(repo, match.get("url")) != match["number"]:
            raise _DefectError(
                "provider_unavailable", "GitHub returned an invalid issue URL. The report remains queued."
            )
        if fingerprint in match["title"]:
            return cast("int", match["number"])
    return None


def _issue_body(report: _Report) -> str:
    sections = [f"Fingerprint: {report['fingerprint']}", f"Error class: {report['error_class']}"]
    for heading, value in (
        ("Summary", report["summary"]),
        ("Details", report["details"]),
        ("Error excerpt", report["error_excerpt"]),
    ):
        if value:
            sections.append(f"### {heading}\n\n{value}")
    provenance = report["provenance"]
    sections.append(
        "### Provenance\n\n"
        f"- WorkBay: {provenance['workbay_version']}\n"
        f"- Git SHA: {provenance['git_sha'] or 'unavailable'}\n"
        f"- OS: {provenance['os']}\n"
        f"- Python: {provenance['python']}"
    )
    return "\n\n".join(sections) + "\n"


def _deliver(report: _Report, known_issues: dict[str, int]) -> tuple[str, int]:
    repo, fingerprint = report["repo"], report["fingerprint"]
    _require_private(repo)
    if not report["allow_duplicate"]:
        duplicate = known_issues.get(fingerprint) or _find_duplicate(repo, fingerprint)
        if duplicate is not None:
            return "duplicate", duplicate
        # The repository could have changed visibility during issue lookup.
        _require_private(repo)
    url = _gh(
        "issue",
        "create",
        "--repo",
        repo,
        "--title",
        f"{report['title']} {fingerprint}",
        "--body-file",
        "-",
        body=_issue_body(report),
    )
    number = _issue_number(repo, url)
    if number is None:
        raise _DefectError(
            "provider_unavailable", "GitHub issue creation could not be confirmed. The report remains queued."
        )
    return "created", number


def _success(status: str, message: str, **fields: object) -> dict[str, object]:
    return {"ok": True, "source": _SOURCE, "status": status, "message": message, **fields}


def _failure(kind: str, message: str, **fields: object) -> dict[str, object]:
    return {"ok": False, "source": _SOURCE, "error": {"kind": kind, "message": message}, **fields}


def _send(path: Path, report: _Report, known_issues: dict[str, int]) -> dict[str, object]:
    fingerprint = report["fingerprint"]
    spool_path = str(_SPOOL_DIR / path.name)
    try:
        status, number = _deliver(report, known_issues)
    except _DefectError as exc:
        return _failure(exc.kind, str(exc), status="spooled", spool_path=spool_path, fingerprint=fingerprint)

    known_issues[fingerprint] = number
    url = f"https://github.com/{report['repo']}/issues/{number}"
    try:
        path.unlink()
    except OSError:
        return _failure(
            "spool_cleanup_failed",
            "GitHub confirmed the issue but the queue entry could not be removed.",
            spool_path=spool_path,
            fingerprint=fingerprint,
            issue_number=number,
            issue_url=url,
        )
    message = "Created GitHub issue" if status == "created" else "Existing open GitHub issue"
    return _success(status, f"{message} {url}", fingerprint=fingerprint, issue_number=number, issue_url=url)


def _flush(spool: Path, repo: str) -> dict[str, object]:
    results: list[dict[str, object]] = []
    failed: dict[str, object] | None = None
    known_issues: dict[str, int] = {}
    skipped = 0
    for path in sorted(spool.glob("*.json")):
        try:
            report = _load_report(path)
        except (OSError, ValueError, RecursionError) as exc:
            message = "Invalid queue entry. It remains in the spool."
            if isinstance(exc, _LegacyReport):
                message = (
                    "The queue entry predates private-key redaction and remains queued. "
                    "Resubmit the report from its original input."
                )
            invalid = _failure(
                "invalid_spool_record",
                message,
                spool_path=str(_SPOOL_DIR / _scrub(path.name)),
            )
            results.append(invalid)
            failed = failed or invalid
            continue
        if report["repo"].casefold() != repo.casefold():
            skipped += 1
            continue
        result = _send(path, report, known_issues)
        results.append(result)
        if not result["ok"]:
            failed = result
            break

    count = sum(result["ok"] is True for result in results)
    fields = {"flushed": count, "skipped": skipped, "results": results}
    if failed:
        return {"ok": False, "source": _SOURCE, "status": "flush_incomplete", "error": failed["error"], **fields}
    return _success("flushed", f"Processed {count} queued report(s) for {repo}.", **fields)


def _execute(args: argparse.Namespace) -> dict[str, object]:
    root = Path(_git("--show-toplevel") or Path.cwd())
    try:
        repo = _resolve_repo(args.repo, root)
    except _DefectError as exc:
        return _failure(exc.kind, str(exc))

    report = None
    if not args.flush_spool:
        try:
            report = _make_report(args, repo)
        except _InvalidReport:
            return _failure("usage", "Provide a nonempty title and valid report text.")
        if args.dry_run:
            return _success("dry_run", "Redacted defect report.", fingerprint=report["fingerprint"], payload=report)

    spool = root / _SPOOL_DIR
    path = None
    pending: dict[str, object] = {}
    try:
        if report is not None:
            path = _enqueue(spool, report)
            pending = {"spool_path": str(_SPOOL_DIR / path.name), "fingerprint": report["fingerprint"]}
            if args.spool_only:
                return _success("spooled", f"Queued defect report in {pending['spool_path']}.", **pending)
        elif not spool.exists():
            return _success("flushed", "No reports are queued.", flushed=0, skipped=0, results=[])

        # Only one invocation may deliver entries from this worktree at a time.
        # A busy queue still accepts new submissions for the next flush.
        with LifecycleLease(spool / ".delivery", exclusive=True):
            if report is None or path is None:
                return _flush(spool, repo)
            if not path.exists():
                return _success(
                    "processed", "The report was processed by another flush.", fingerprint=report["fingerprint"]
                )
            return _send(path, report, {})
    except LifecycleLeaseTimeout:
        return _failure("spool_busy", "The defect queue is busy. Retry with --flush-spool.", **pending)
    except OSError:
        return _failure("spool_unavailable", "Could not access the local defect queue.", **pending)


class _DefectParser(JsonArgumentParser):
    def error(self, message: str) -> NoReturn:
        super().error(_scrub(message))


def run_report_defect(argv: list[str]) -> int:
    parser = _DefectParser(
        prog=_SOURCE,
        allow_abbrev=False,
        formatter_class=argparse.RawDescriptionHelpFormatter,
        description="File a consumer defect in private GitHub Issues, with a local queue for retries.",
        epilog=(
            f"Destination precedence is --repo, {_REPO_ENV}, then\n"
            f"one OWNER/REPO line in {_REPO_CONFIG} at the worktree root.\n"
            "Use a fine-grained PAT with Issues: Read & Write only on the selected private repository."
        ),
    )
    parser.add_argument("verb", nargs="?", choices=("submit",), help=argparse.SUPPRESS)
    parser.add_argument("--title", help="Issue title. Required for new reports.")
    parser.add_argument("--summary", help="Brief description of the defect.")
    parser.add_argument("--details", help="Reproduction steps or other context.")
    parser.add_argument("--error-excerpt", action="append", default=[], help="Diagnostic excerpt. May be repeated.")
    parser.add_argument("--error-class", help="Error category for duplicate detection.")
    parser.add_argument("--signature", help="Stable error signature to fingerprint instead of the title.")
    parser.add_argument("--repo", help="GitHub OWNER/REPO, for example owner/private-tracker.")
    parser.add_argument(
        "--allow-duplicate", action="store_true", help="Open an issue even when its fingerprint matches."
    )
    parser.add_argument("--json", action="store_true", help="Emit a compact JSON result.")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--dry-run", action="store_true", help="Preview the redacted report as JSON without writing it.")
    mode.add_argument("--spool-only", action="store_true", help="Queue the redacted report without contacting GitHub.")
    mode.add_argument("--flush-spool", action="store_true", help="Deliver reports queued for the selected repository.")
    try:
        args = parser.parse_args(argv)
        if args.flush_spool:
            if any(getattr(args, field) is not None for field in _TEXT_FIELDS if field != "error_excerpt"):
                parser.error("--flush-spool does not take report fields.")
            if args.error_excerpt or args.allow_duplicate:
                parser.error("--flush-spool uses the options saved with each report.")
        elif args.title is None:
            parser.error("--title is required for a new report.")
    except SystemExit as exc:
        return exc.code if isinstance(exc.code, int) else int(ExitCode.USAGE)

    if args.json or args.dry_run:
        return run_json_command(lambda: _execute(args), source=_SOURCE)
    result = _execute(args)
    if result["ok"]:
        print(result["message"])
    else:
        emit_json(result)
    return int(exit_code_for(result))
