#!/usr/bin/env python3
"""Orchestrate the git-only public WorkBay release flow (dry-run by default).

Pipeline: export -> install-check -> push -> tag-sync -> status. Released git-only
from the public darce/workbay mirror and its release tags. ``install-check`` is
a non-mutating pre-push gate that replays the documented consumer install
against the export tree (implementation note S2).

Authoritative playbook: docs/RELEASING.md.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import math
import os
import re
import shlex
import shutil
import subprocess
import sys
import tempfile
import tomllib
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Callable, NamedTuple
from urllib.parse import unquote_to_bytes

REPO_ROOT = Path(__file__).resolve().parents[1]
MANIFEST_HELPER = REPO_ROOT / "scripts" / "release_manifest.py"
EXPORT_PUBLIC = REPO_ROOT / "scripts" / "export_public.py"
CHECK_CONSUMER_INSTALL = REPO_ROOT / "scripts" / "check_consumer_install.py"
RELEASE_SCRIPT = REPO_ROOT / "scripts" / "release.sh"

# Reuse the canonical semver parser from check_mcp_pin_drift rather than
# re-implementing version parsing (implementation note). Both scripts live in scripts/;
# ensure that directory is importable whether release_public.py runs as a script
# (scripts/ is already on sys.path[0]) or is loaded via importlib in a test.
_SCRIPTS_DIR = Path(__file__).resolve().parent
if str(_SCRIPTS_DIR) not in sys.path:
    sys.path.insert(0, str(_SCRIPTS_DIR))
# The gate module is the single source for the resolver-output excerpt (cap
# included) and for the gate's own per-uv-invocation budget, so the two
# scripts cannot drift apart on either.
from check_consumer_install import _UV_TIMEOUT_S as _GATE_UV_TIMEOUT_S  # noqa: E402
from check_consumer_install import excerpt as _resolver_excerpt  # noqa: E402
from check_mcp_pin_drift import _version_triple  # noqa: E402

# The public consumer-facing repository receiving approved fast-forward exports. Git-only
# delivery (Dist-1) from darce/workbay release tags needs no Trusted-Publisher binding.
# Kept literal so this release script stays free of a workbay_protocol import;
# `make distribution-url-check` asserts it equals workbay_protocol.brand.REPO_URL
# so it cannot drift from the SSOT (PPSSOT-URL-02).
PUBLIC_GIT_REMOTE = "git@github.com:darce/workbay.git"
# Ordered list of pipeline steps. ``export``, ``install-check``, and ``status``
# never mutate remote state; ``push`` and ``tag-sync`` are the network-mutating
# steps guarded by the retained publication subject (MUTATING_STEPS). install-check
# always runs (including dry-run) so a skipped gate cannot green-light a broken
# export.
PIPELINE_STEPS = ("export", "install-check", "push", "tag-sync", "status")
MUTATING_STEPS = ("push", "tag-sync")
_GIT_TIMEOUT_S = 120
# Whole-tree export measured 125s and 134s on 2026-09-10; 300s is a small
# 2.2x headroom multiple of the 134s maximum, not a reuse of the git bound.
_EXPORT_TIMEOUT_S = 300
_EXPORT_TIMEOUT_ENV = "RELEASE_PUBLIC_EXPORT_TIMEOUT_S"
# The local manifest and release-plan scripts are non-git children; keep their
# bound separate from the git-invocation budget as well. The release plan took
# 64.95s and 65.55s on 2026-09-10; 180s gives 2.7x headroom over the maximum.
_LOCAL_SCRIPT_TIMEOUT_S = 180
# Outer kill budget for the install-check child. Strictly greater than the
# gate's total internal budget (two sequential uv invocations of
# _GATE_UV_TIMEOUT_S each: venv create + install) so the child's own timeout
# handling always fires first and this outer bound is a genuine hang backstop,
# never the first timeout to trip.
_INSTALL_CHECK_TIMEOUT_S = 2 * _GATE_UV_TIMEOUT_S + 60


def _configured_export_timeout_s() -> int | float:
    """Return the export wall-clock bound, rejecting invalid overrides."""
    raw = os.environ.get(_EXPORT_TIMEOUT_ENV)
    if raw is None:
        return _EXPORT_TIMEOUT_S
    try:
        timeout_s = float(raw)
    except ValueError as exc:
        raise ValueError(f"{_EXPORT_TIMEOUT_ENV} must be a positive finite number of seconds; got {raw!r}") from exc
    if not math.isfinite(timeout_s) or timeout_s <= 0:
        raise ValueError(f"{_EXPORT_TIMEOUT_ENV} must be a positive finite number of seconds; got {raw!r}")
    return timeout_s


# --- Pre-rebrand stale-higher-tag detection (implementation note) ---------------------
# A published ``<pkg>-vX.Y.Z`` tag poisons semver-latest resolution
# (``git tag -l '<pkg>-v*' | sort -V | tail -1``) when its version sits ABOVE the
# package's current declared line yet points at a pre-rebrand publish commit. The
# functional discriminator is version > declared; the safety gate against an
# intentionally-regressed line is the tagged commit predating the rebrand
# baseline. Reachability from ``main`` is NOT used — every package release tag
# anchors to a scrubbed publish commit, so stale and current-line tags are equally
# unreachable (verified non-discriminating; see docs/plans/0079-...).
# Full 40-char SHA (not an 8-hex abbreviation) so resolution can never become
# ambiguous as history grows.
REBRAND_BASELINE_COMMIT = "53222a7fe594a49750c16d9bb44da9d968044c15"
# Retired distributions whose ``packages/<name>`` tree is gone: the entire tag
# family is stale. Enumerated explicitly so other renamed pre-rebrand families
# (the ``agentic-*`` tag line and the prior-brand families that succeeded it)
# stay OUT of scope — they do not poison current ``<pkg>-v*`` resolution and
# are not this plan's concern.
RETIRED_FAMILIES = ("workbay-stack",)
# Sentinel declared-version for a retired family: any real tag outranks it.
REMOVED_DECLARED = "removed"
# Declared-map key for the bare monorepo ``vX.Y.Z`` family (no package prefix).
MONOREPO_FAMILY = ""

_PKG_TAG_RE = re.compile(r"^(?P<pkg>.+)-v(?P<ver>\d+\.\d+\.\d+)$")
_MONOREPO_TAG_RE = re.compile(r"^v(?P<ver>\d+\.\d+\.\d+)$")


class StaleTag(NamedTuple):
    """A tag flagged as a pre-rebrand higher-than-current-line offender."""

    tag: str
    package: str  # family name; MONOREPO_FAMILY ('') for the bare v* line
    version: str
    declared: str  # declared version compared against, or REMOVED_DECLARED
    committed: date | None  # None when the date gate is skipped (release guard)


def _parse_tag(tag: str) -> tuple[str, str] | None:
    """Split a tag into ``(family, version)``.

    ``family`` is ``MONOREPO_FAMILY`` for the bare ``vX.Y.Z`` line. Returns
    ``None`` for anything that is not a three-component release tag
    (pre-release / rc / non-version tags are ignored).
    """
    mono = _MONOREPO_TAG_RE.match(tag)
    if mono:
        return (MONOREPO_FAMILY, mono.group("ver"))
    pkg = _PKG_TAG_RE.match(tag)
    if pkg:
        return (pkg.group("pkg"), pkg.group("ver"))
    return None


def _stale_higher_tags(
    declared: dict[str, str],
    tags: list[str],
    commit_date: Callable[[str], date] | None = None,
    baseline: date | None = None,
) -> list[StaleTag]:
    """Return the tags that are higher-than-declared offenders.

    A tag is an offender when its parsed version exceeds the declared version for
    its family AND (in dated mode) its tagged commit's committer date precedes
    ``baseline``. ``declared`` maps a family (``MONOREPO_FAMILY`` for the bare
    ``v*`` line) to its current declared version, or ``REMOVED_DECLARED`` for a
    retired family whose whole tag family is stale. Families absent from
    ``declared`` are out of scope (renamed pre-rebrand names) and skipped.

    When ``commit_date``/``baseline`` are omitted the pre-baseline date gate is
    skipped and the detector reduces to pure version-higher detection — used by
    the release-time guard, which compares against the mirror's tag NAMES
    (``git ls-remote``) whose commit objects are not present locally. ``commit_date``
    is injected so the dated mode stays hermetically testable.
    """
    if (commit_date is None) != (baseline is None):
        # Fail loud, not open: partial date args would silently disable the
        # pre-rebrand gate on a detector that gates destructive prune/release.
        raise ValueError(
            "commit_date and baseline must be provided together (dated mode) or both omitted (version-only mode)."
        )
    check_date = commit_date is not None
    offenders: list[StaleTag] = []
    for tag in tags:
        parsed = _parse_tag(tag)
        if parsed is None:
            continue
        family, version_str = parsed
        if family not in declared:
            continue
        version = _version_triple(version_str)
        if version is None:
            continue
        declared_str = declared[family]
        if declared_str == REMOVED_DECLARED:
            # Retired family: no current line exists, so the whole family is
            # stale by definition. Flag unconditionally, bypassing the date gate
            # (which only guards a live CURRENT line against an intentional
            # regression — inapplicable when the package is gone).
            committed = commit_date(tag) if check_date else None  # type: ignore[misc]
            offenders.append(StaleTag(tag, family, version_str, declared_str, committed))
            continue
        declared_triple = _version_triple(declared_str)
        if declared_triple is None:
            # Fail closed: a safety detector must never silently drop a family
            # because its declared version is unparseable (e.g. a dev/rc string).
            raise ValueError(
                f"declared version for {family or '(monorepo)'} is not a "
                f"three-part semver: {declared_str!r} — cannot audit safely."
            )
        if version <= declared_triple:
            continue
        committed = commit_date(tag) if check_date else None  # type: ignore[misc]
        if check_date and committed >= baseline:  # type: ignore[operator]
            # Higher, but published at/after the rebrand — a legitimate current
            # or future line, never a pre-rebrand offender.
            continue
        offenders.append(StaleTag(tag, family, version_str, declared_str, committed))
    offenders.sort(key=lambda s: (s.package, _version_triple(s.version) or (0, 0, 0)))
    return offenders


class TagPushRequired(NamedTuple):
    command: tuple[str, ...]


def _advance_local_monorepo_tag(
    repo_root: Path, monorepo_tag: str, distro_sha: str, source_sha: str | None = None,
) -> TagPushRequired:
    """Record the source tag without overwriting an existing version's history."""
    if not _MONOREPO_TAG_RE.fullmatch(monorepo_tag):
        raise ValueError("invalid monorepo version tag")
    monorepo_sha = source_sha or _run_text(["git", "-C", str(repo_root), "rev-parse", "HEAD"]).strip()
    message = f"workbay monorepo release {monorepo_tag}\nmonorepo: {monorepo_sha}\ndistro: darce/workbay@{distro_sha}"
    ref = f"refs/tags/{monorepo_tag}"
    existing = subprocess.run(["git", "-C", str(repo_root), "rev-parse", "--verify", ref + "^{commit}"],
                              capture_output=True, text=True, timeout=_GIT_TIMEOUT_S)
    if existing.returncode == 0:
        if existing.stdout.strip() != monorepo_sha:
            raise ValueError("existing source version tag requires a proper version bump")
        return TagPushRequired(("git", "push", "origin", ref))
    subprocess.run(
        ["git", "-C", str(repo_root), "tag", "-a", "-m", message, monorepo_tag, monorepo_sha],
        check=True,
        timeout=_GIT_TIMEOUT_S,
    )
    return TagPushRequired(("git", "push", "origin", f"refs/tags/{monorepo_tag}"))


def _abort_origin_monorepo_tag(reason: str, command: tuple[str, ...]) -> int:
    """Nonzero abort naming why origin tag publication failed and how to recover."""
    sys.stderr.write(f"[release-public] ABORT: {reason}; recover with: {shlex.join(command)}\n")
    return 1


def _origin_tag_object_sha(monorepo_tag: str) -> str:
    return _run_text(["git", "-C", str(REPO_ROOT), "rev-parse", f"refs/tags/{monorepo_tag}"]).strip()


def _origin_ls_remote_tag_sha(monorepo_tag: str) -> str | None:
    """Exact tag object at origin's resolved push destination, including pushurl."""
    import release_publication as publication

    expected_ref = f"refs/tags/{monorepo_tag}"
    return publication.origin_tag_ref_sha(
        REPO_ROOT, publication.remote_identity(REPO_ROOT, "origin"), expected_ref
    )


def _push_and_verify_origin_monorepo_tag(monorepo_tag: str, command: tuple[str, ...]) -> int:
    """Push the local monorepo tag to origin and verify the remote object SHA.

    CARD-06: exit 0 only when ``git ls-remote origin refs/tags/<tag>`` returns
    the local tag object SHA. OBS-08: a failed or unverified push is nonzero
    with a typed recovery command; never a printed instruction plus exit 0.
    """
    # This owned helper is tag-only, never a caller-selected Git executor.
    # Explicit refs and no-mirror/no-follow-tags prevent implicit main updates.
    if (not _MONOREPO_TAG_RE.fullmatch(monorepo_tag)
            or command != ("git", "push", "origin", f"refs/tags/{monorepo_tag}")):
        return _abort_origin_monorepo_tag("unsupported tag publication command", command)
    try:
        local = _origin_tag_object_sha(monorepo_tag)
        observed = _origin_ls_remote_tag_sha(monorepo_tag)
        if observed == local:
            return 0
        if observed is not None:
            return _abort_origin_monorepo_tag("existing origin version tag requires a proper version bump", command)
        subprocess.run(
            ["git", "push", "--no-mirror", "--no-follow-tags", "origin", f"{local}:refs/tags/{monorepo_tag}"],
            check=True,
            cwd=REPO_ROOT,
            timeout=_GIT_TIMEOUT_S,
        )
    except subprocess.TimeoutExpired:
        return _abort_origin_monorepo_tag(
            f"origin push of monorepo tag {monorepo_tag} timed out after {_GIT_TIMEOUT_S:g}s",
            command,
        )
    except subprocess.CalledProcessError:
        return _abort_origin_monorepo_tag(
            f"origin push of monorepo tag {monorepo_tag} failed",
            command,
        )

    try:
        local_sha = _origin_tag_object_sha(monorepo_tag)
    except (subprocess.CalledProcessError, subprocess.TimeoutExpired):
        return _abort_origin_monorepo_tag(
            f"could not resolve local monorepo tag {monorepo_tag}",
            command,
        )
    if not local_sha:
        return _abort_origin_monorepo_tag(
            f"local monorepo tag {monorepo_tag} has empty object SHA",
            command,
        )

    try:
        origin_sha = _origin_ls_remote_tag_sha(monorepo_tag)
    except subprocess.TimeoutExpired:
        return _abort_origin_monorepo_tag(
            f"origin ls-remote of monorepo tag {monorepo_tag} timed out after {_GIT_TIMEOUT_S:g}s",
            command,
        )
    except subprocess.CalledProcessError:
        return _abort_origin_monorepo_tag(
            f"origin ls-remote of monorepo tag {monorepo_tag} failed",
            command,
        )
    if origin_sha is None:
        return _abort_origin_monorepo_tag(
            f"monorepo tag {monorepo_tag} not found on origin",
            command,
        )
    if origin_sha != local_sha:
        return _abort_origin_monorepo_tag(
            f"origin tag {monorepo_tag} SHA mismatch (local={local_sha} origin={origin_sha})",
            command,
        )
    return 0


def _run_text(args: list[str], *, timeout_s: int | float | None = None) -> str:
    proc = subprocess.run(
        args,
        cwd=REPO_ROOT,
        check=True,
        capture_output=True,
        text=True,
        timeout=_GIT_TIMEOUT_S if timeout_s is None else timeout_s,
    )
    return proc.stdout


def git_mirror_packages() -> list[str]:
    """Git-mirror package names from the release manifest.

    Reuses release_manifest.py's --release-only filter so the public-release
    release pipeline operates on (git_mirror=true members).
    """
    out = _run_text(
        [
            sys.executable,
            str(MANIFEST_HELPER),
            "list",
            "--release-only",
            "--field",
            "name",
        ],
        timeout_s=_LOCAL_SCRIPT_TIMEOUT_S,
    )
    return [line for line in out.splitlines() if line.strip()]


def release_plan(requested_tag: str | None = None) -> dict[str, object]:
    """Canonical machine-readable release plan from scripts/release.sh."""
    argv = ["bash", str(RELEASE_SCRIPT), "plan", "--json"]
    if requested_tag is not None:
        argv.append(requested_tag)
    out = _run_text(argv, timeout_s=_LOCAL_SCRIPT_TIMEOUT_S)
    return json.loads(out)


def build_report(
    *,
    execute: bool,
    confirmed: bool,
    plan: dict[str, object],
    packages: list[str],
    allow_higher_existing_tags: bool = False,
    monorepo_tag_override: str | None = None,
) -> dict[str, object]:
    """Assemble the full release-public report (the --json payload).

    The ``install-check`` step always has ``action: execute`` (it runs in
    dry-run too) and carries a ``verdict`` field (``pass``|``fail``|``pending``)
    plus an optional ``resolver_output`` excerpt populated after the gate runs.
    """
    # Release intent/legacy confirmation is never remote-main authority.
    will_mutate = False

    steps = []
    for name in PIPELINE_STEPS:
        mutating = name in MUTATING_STEPS
        if name == "install-check":
            # Not plan/execute-shaped: the gate always runs so dry-run proves
            # the export is consumer-installable, not merely planned.
            steps.append(
                {
                    "step": name,
                    "mutating": False,
                    "action": "execute",
                    "verdict": "pending",
                }
            )
            continue
        steps.append(
            {
                "step": name,
                "mutating": mutating,
                "action": ("execute" if (mutating and will_mutate) else "plan"),
            }
        )

    package_status = []
    plan_packages = {entry["name"]: entry for entry in plan.get("packages", []) if isinstance(entry, dict)}
    for package in packages:
        entry = plan_packages.get(package, {})
        package_status.append(
            {
                "name": package,
                "private_source_tag": entry.get("state", "unknown"),
                "public_export_branch": "pending_export",
                "public_tag": "pending_tag_sync",
            }
        )

    monorepo = plan.get("monorepo", {}) or {}
    selected_tag = monorepo_tag_override or monorepo.get("requested_tag") or monorepo.get("suggested_next_tag")
    return {
        "mode": "execute" if execute else "dry-run",
        "confirmed": confirmed,
        "will_mutate": will_mutate,
        "public_remote": os.environ.get("RELEASE_PUBLIC_REMOTE", PUBLIC_GIT_REMOTE),
        "monorepo_tag": selected_tag,
        "allow_higher_existing_tags": allow_higher_existing_tags,
        "steps": steps,
        "git_mirror_packages": list(packages),
        "status": package_status,
    }


def _install_check_step(report: dict[str, object]) -> dict[str, object] | None:
    for step in report.get("steps", []):
        if isinstance(step, dict) and step.get("step") == "install-check":
            return step
    return None


def set_install_check_verdict(
    report: dict[str, object],
    *,
    passed: bool,
    resolver_output: str = "",
) -> None:
    """Mutate the install-check step entry with the gate result."""
    step = _install_check_step(report)
    if step is None:
        return
    step["verdict"] = "pass" if passed else "fail"
    if not passed and resolver_output:
        step["resolver_output"] = _resolver_excerpt(resolver_output)


def render_text(report: dict[str, object]) -> str:
    lines: list[str] = []
    mode = report["mode"]
    if report.get("rehearsal_mirror"):
        mode = f"{mode} (local bare mirror rehearsal)"
    lines.append(f"[release-public] mode: {mode}")
    lines.append(f"[release-public] public remote: {report['public_remote']}")
    if report.get("status_table") in {"pre_mutation", "post_mutation"}:
        lines.append(f"[release-public] monorepo tag (executed): {report['monorepo_tag']}")
        if report.get("suggested_next_tag"):
            lines.append(f"[release-public] monorepo tag (suggested next): {report['suggested_next_tag']}")
    else:
        lines.append(f"[release-public] monorepo tag (suggested): {report['monorepo_tag']}")
    lines.append("[release-public] git-mirror packages: " + ", ".join(report.get("git_mirror_packages", [])))
    lines.append("")
    lines.append("Pipeline steps (in order):")
    for index, step in enumerate(report["steps"], start=1):
        marker = "MUTATING" if step["mutating"] else "read-only"
        line = f"  {index}. {step['step']:<14} [{marker}] -> {step['action']}"
        if step.get("step") == "install-check" and step.get("verdict"):
            line += f"  verdict={step['verdict']}"
        lines.append(line)
        if step.get("step") == "install-check" and step.get("verdict") == "fail" and step.get("resolver_output"):
            lines.append("     resolver output (excerpt):")
            for out_line in str(step["resolver_output"]).splitlines():
                lines.append(f"       {out_line}")
    lines.append("")

    if report.get("status_table"):
        lines.append(f"[release-public] status_table: {report['status_table']}")
    lines.append("Release status:")
    header = f"  {'PACKAGE':<28} {'SRC-TAG':<16} {'PUB-BRANCH':<16} {'PUB-TAG':<16}"
    lines.append(header)
    for entry in report["status"]:
        lines.append(
            f"  {entry['name']:<28} {entry['private_source_tag']:<16} "
            f"{entry['public_export_branch']:<16} {entry['public_tag']:<16}"
        )
    lines.append("")
    if report.get("prepared"):
        lines.append("Prepared publication: " + json.dumps(report["prepared"], sort_keys=True))
    if report.get("publication"):
        lines.append("Publication: " + json.dumps(report["publication"], sort_keys=True))

    if report["mode"] == "execute" and not report["confirmed"]:
        lines.append(
            "[release-public] --execute requested but not confirmed — "
            "no network-mutating step ran (git push / tag push skipped)."
        )
    elif report.get("rehearsal_mirror"):
        lines.append("[release-public] Rehearsal plans are discarded after the run.")
    elif report["mode"] == "dry-run":
        lines.append(
            "[release-public] dry-run only — no network mutation performed. "
            "Inspect the retained plan, obtain exact operator approval, then use --execute --prepared <plan_id>."
        )
    return "\n".join(lines) + "\n"


def _emit_report(report: dict[str, object], *, as_json: bool) -> None:
    """Emit a completed or aborted report on the requested output channel."""
    if as_json:
        sys.stdout.write(json.dumps(report, indent=2) + "\n")
    else:
        sys.stdout.write(render_text(report))


def confirm_interactively() -> bool:
    """Legacy release-intent prompt; never used as publication authority."""
    # Write the prompt to stderr so a --json run keeps stdout machine-clean.
    sys.stderr.write(
        "Legacy release intent for darce/workbay (released git-only). "
        "This cannot authorize remote-main publication.\n"
        "Type 'release' to record intent only: "
    )
    sys.stderr.flush()
    try:
        answer = input()
    except EOFError:
        return False
    return answer.strip() == "release"


def run(argv: list[str]) -> int:
    args = parse_args(argv)

    # ``audit-tags`` is a read-only subcommand: it never mutates local or remote
    # state and short-circuits the export/install-check/push/tag-sync pipeline.
    if args.command == "audit-tags":
        return _audit_tags(as_json=bool(args.json))

    execute = bool(args.execute)
    # Automation never opens an implicit prompt. Exact approval is a separate
    # operator-only operation, after a concrete retained plan has been printed.
    if args.command in ("publication-setup", "approve-publication", "verify-publication",
                        "publication-status", "reconcile-publication"):
        import release_publication as publication
        try:
            if args.command == "verify-publication":
                result = publication.verify(REPO_ROOT, args.prepared)
            elif args.command == "publication-status":
                result = publication.publication_status(REPO_ROOT, args.prepared)
            elif args.command == "reconcile-publication":
                result = publication.reconcile(REPO_ROOT, args.prepared)
            else:
                result = publication.operator(REPO_ROOT,
                    "setup" if args.command == "publication-setup" else "approve", args.prepared)
        except (OSError, ValueError, KeyError, TypeError, subprocess.SubprocessError) as exc:
            result = dict(status="publication_held", reason=str(exc))
            sys.stdout.write(json.dumps(result) + "\n")
            return publication.HELD
        sys.stdout.write(json.dumps(result) + "\n")
        return 0
    if args.prepared:
        report = build_report(execute=execute, confirmed=False, plan={}, packages=[])
        if not execute:
            _publication_hold(report, "--prepared effect requires --execute")
            _emit_report(report, as_json=bool(args.json))
            return 3
        rc = _effect_prepared(report, args.prepared)
        _emit_report(report, as_json=bool(args.json))
        return rc

    if args.rehearsal_mirror is not None:
        return _run_rehearsal(args)
    return _run_pipeline(args)


def _run_rehearsal(args: argparse.Namespace) -> int:
    with tempfile.TemporaryDirectory(prefix="workbay-release-rehearsal-") as directory:
        scratch = Path(directory).resolve()
        if args.rehearsal_mirror == "auto":
            import release_publication as publication

            bare_path = scratch / "mirror.git"
            try:
                publication.git(scratch, "init", "--bare", "--initial-branch=main", "--template=", str(bare_path))
            except (OSError, subprocess.SubprocessError) as exc:
                sys.stderr.write(f"[release-public] ABORT: cannot initialize rehearsal mirror: {exc}\n")
                return 1
        else:
            bare_path = args.rehearsal_mirror

        prepared_root = "RELEASE_PUBLIC_PREPARED_ROOT"
        old_root = os.environ.get(prepared_root)
        try:
            os.environ[prepared_root] = str(scratch / "prepared")
            return _run_pipeline(args, rehearsal_remote=bare_path.as_uri())
        finally:
            if old_root is None:
                os.environ.pop(prepared_root, None)
            else:
                os.environ[prepared_root] = old_root


def _run_pipeline(args: argparse.Namespace, *, rehearsal_remote: str | None = None) -> int:
    # These helpers run before the normal report is assembled. Keep their
    # timeout handlers here so an expiry can still build and emit an abort report.
    execute = bool(args.execute)
    packages: list[str] = []
    plan: dict[str, object] = {}
    operation = "release manifest package listing"
    timeout = None
    try:
        packages = git_mirror_packages()
        operation = "release plan"
        plan = release_plan(args.monorepo_tag) if args.monorepo_tag else release_plan()
    except subprocess.TimeoutExpired as exc:
        timeout = exc
    report = build_report(
        execute=execute,
        confirmed=False,
        plan=plan,
        packages=packages,
        allow_higher_existing_tags=bool(args.allow_higher_existing_tags),
        monorepo_tag_override=args.monorepo_tag,
    )
    if rehearsal_remote is not None:
        report.update(rehearsal_mirror=True, public_remote=rehearsal_remote)
    if timeout is not None:
        rc = _abort_local_script_timeout(report, operation=operation, exc=timeout)
        _emit_report(report, as_json=bool(args.json))
        return rc

    latest_tag = (plan.get("monorepo", {}) or {}).get("latest_tag")
    if args.monorepo_tag and isinstance(latest_tag, str) and _MONOREPO_TAG_RE.fullmatch(latest_tag):
        requested_version = _version_triple(args.monorepo_tag[1:])
        latest_version = _version_triple(latest_tag[1:])
        if requested_version is not None and latest_version is not None and requested_version <= latest_version:
            sys.stderr.write(
                f"[release-public] ABORT: requested monorepo tag {args.monorepo_tag} "
                f"must be greater than latest monorepo tag {latest_tag}.\n"
            )
            report["preparation"] = dict(status="preparation_failed")
            _emit_report(report, as_json=bool(args.json))
            return 1

    rc = _execute(report, publish=execute)
    if rc not in (0, 3) and "publication" not in report:
        report["preparation"] = dict(status="preparation_failed")
    _emit_report(report, as_json=bool(args.json))
    return rc


def _package_paths() -> dict[str, str]:
    """Map each publishable package name to its repo-relative directory.

    Sourced from the release manifest's ``path`` field rather than assuming a
    ``packages/<name>`` layout. The name and directory happen to coincide for
    every package today, but the manifest is the authoritative mapping, so a
    future package whose distribution name diverges from its directory still
    resolves correctly.
    """
    out = _run_text(
        [
            sys.executable,
            str(MANIFEST_HELPER),
            "list",
            "--release-only",
            "--format",
            "json",
        ],
        timeout_s=_LOCAL_SCRIPT_TIMEOUT_S,
    )
    data = json.loads(out)
    return {entry["name"]: entry["path"] for entry in data if entry.get("name")}


def _package_version(package_path: str) -> str:
    """Return the declared version from ``package_path``'s pyproject.toml."""
    pyproject = REPO_ROOT / package_path / "pyproject.toml"
    data = tomllib.loads(pyproject.read_text(encoding="utf-8"))
    return str(data["project"]["version"])


def _local_tags() -> list[str]:
    """All tag names in the local repo (``git tag -l``)."""
    try:
        out = _run_text(["git", "-C", str(REPO_ROOT), "tag", "-l"])
    except subprocess.TimeoutExpired as exc:
        raise RuntimeError(f"timed out reading local tags after {_GIT_TIMEOUT_S}s") from exc
    return [line for line in out.splitlines() if line.strip()]


def _ls_remote_tags(remote: str) -> list[str]:
    """Tag names on ``remote`` via ``git ls-remote --tags --refs``.

    ``--refs`` drops peeled ``^{}`` lines. Each line is ``<sha>\\trefs/tags/<tag>``;
    the tag name is the ref with its exact ``refs/tags/`` prefix stripped (not a
    last-``/``-segment split, so a slash-namespaced tag survives intact and is
    rejected by ``_parse_tag`` rather than truncated into a false family match).
    This is the sole read in the tag-sync guard and runs only under ``--execute``
    — no round-trip in ``status``/dry-run. Raises ``RuntimeError`` (not a
    stderr-swallowed ``CalledProcessError``) when the mirror cannot be read.
    """
    try:
        out = _run_text(["git", "ls-remote", "--tags", "--refs", remote])
    except subprocess.TimeoutExpired as exc:
        # A hung mirror must surface as the guard-catchable RuntimeError, not an
        # uncaught TimeoutExpired traceback (implementation note review C176-S2-A2).
        raise RuntimeError(f"timed out reading tags from mirror {remote!r} after {_GIT_TIMEOUT_S}s") from exc
    except subprocess.CalledProcessError as exc:
        detail = (exc.stderr or "").strip()
        raise RuntimeError(f"could not read tags from mirror {remote!r}" + (f": {detail}" if detail else "")) from exc
    tags: list[str] = []
    for line in out.splitlines():
        line = line.strip()
        if not line:
            continue
        ref = line.split("\t", 1)[-1]
        tags.append(ref.removeprefix("refs/tags/"))
    return tags


def _commit_date(ref: str) -> datetime:
    """Committer timestamp of the commit ``ref`` resolves to (tz-aware datetime).

    Returns the FULL ISO-8601 committer timestamp, not a day-truncated calendar
    date: truncating to a date makes the baseline gate fail-open for a pre-rebrand
    tag committed EARLIER on the same calendar day as the rebrand-baseline commit
    — it would compare equal to the baseline and be misclassified as a legitimate
    post-baseline line (implementation note review C176-S1-A1). The audit/guard compares
    timestamps, so second precision is retained here; human/JSON output renders
    the date component only.

    Raises a clear ``RuntimeError`` (rather than leaking git's stderr-swallowed
    ``CalledProcessError`` or an uncaught ``TimeoutExpired``) when the commit
    object is absent — e.g. a shallow clone or the scrubbed public mirror where
    the rebrand-baseline commit is not present — or when the read times out.
    ``audit-tags`` is meant to run against the full source monorepo.
    """
    try:
        out = _run_text(
            [
                "git",
                "-C",
                str(REPO_ROOT),
                "show",
                "-s",
                "--format=%cI",
                f"{ref}^{{commit}}",
            ]
        )
    except subprocess.TimeoutExpired as exc:
        raise RuntimeError(f"timed out resolving commit for {ref!r} after {_GIT_TIMEOUT_S}s.") from exc
    except subprocess.CalledProcessError as exc:
        raise RuntimeError(
            f"could not resolve commit for {ref!r} — run audit-tags against the "
            "full source monorepo, not a shallow clone or a scrubbed mirror."
        ) from exc
    # ``%cI`` is strict ISO-8601 with offset, e.g. 2026-06-22T16:59:54-04:00.
    # Parse the whole timestamp so the baseline comparison is second-precise.
    return datetime.fromisoformat(out.strip())


def _monorepo_current_ceiling(tags: list[str], commit_date: Callable[[str], date], baseline: date) -> str | None:
    """Highest monorepo ``vX.Y.Z`` published at/after the rebrand baseline, or None.

    Serves as the declared ceiling for the bare ``v*`` family. Pre-baseline tags
    are excluded from the ceiling so a stale high ``v`` tag cannot mask itself by
    being the numeric maximum. Returns ``None`` when no current-line monorepo tag
    exists — the caller then omits the ``v*`` family from the audit rather than
    defaulting to a ``0.0.0`` ceiling that would flag every pre-baseline ``v``
    tag as an offender (and, via the reused detector, drive Slice-3 prune to
    delete a legitimate historical ``v`` line).
    """
    best: tuple[int, int, int] | None = None
    for tag in tags:
        mono = _MONOREPO_TAG_RE.match(tag)
        if mono is None or commit_date(tag) < baseline:
            continue
        triple = _version_triple(mono.group("ver"))
        if triple is not None and (best is None or triple > best):
            best = triple
    if best is None:
        return None
    return "%d.%d.%d" % best


def _audit_declared(tags: list[str], commit_date: Callable[[str], date], baseline: date) -> dict[str, str]:
    """Build the family -> declared-version map audited by ``audit-tags``.

    Git-mirrored release-manifest packages (``release_manifest.py list
    --release-only``) contribute their pyproject version; retired families
    contribute the ``REMOVED_DECLARED`` sentinel; the monorepo ``v*`` family
    contributes its current-line ceiling when one exists. Non-mirrored manifest
    packages (``git_mirror=false``) are intentionally out of scope — they
    cannot poison the mirror's ``<pkg>-v*`` resolution.
    """
    try:
        package_paths = _package_paths()
    except subprocess.TimeoutExpired as exc:
        raise RuntimeError(f"timed out reading release package paths after {_LOCAL_SCRIPT_TIMEOUT_S}s") from exc
    declared = {name: _package_version(path) for name, path in package_paths.items()}
    for family in RETIRED_FAMILIES:
        declared[family] = REMOVED_DECLARED
    ceiling = _monorepo_current_ceiling(tags, commit_date, baseline)
    if ceiling is not None:
        declared[MONOREPO_FAMILY] = ceiling
    return declared


def audit_stale_tags(commit_date: Callable[[str], date]) -> tuple[date, list[StaleTag]]:
    """Resolve the baseline + local tags and return the stale-higher offenders.

    Shared by the ``audit-tags`` subcommand and the operator prune tool so both
    key on the identical detection logic. ``commit_date`` is threaded through (a
    memoizing wrapper in the caller) to bound repeated ``git show`` calls.
    """
    baseline = commit_date(REBRAND_BASELINE_COMMIT)
    tags = _local_tags()
    declared = _audit_declared(tags, commit_date, baseline)
    return baseline, _stale_higher_tags(declared, tags, commit_date, baseline)


def _memoizing_commit_date() -> Callable[[str], date]:
    """A ``_commit_date`` wrapper that caches per-ref lookups within one run."""
    cache: dict[str, date] = {}

    def lookup(ref: str) -> date:
        if ref not in cache:
            cache[ref] = _commit_date(ref)
        return cache[ref]

    return lookup


def _audit_tags(*, as_json: bool = False) -> int:
    """Read-only audit: print pre-rebrand stale-higher tags; nonzero if any exist."""
    try:
        baseline, offenders = audit_stale_tags(_memoizing_commit_date())
    except RuntimeError as exc:
        sys.stderr.write(f"[audit-tags] ABORT: {exc}\n")
        return 1

    if as_json:
        sys.stdout.write(
            json.dumps(
                {
                    "rebrand_baseline_commit": REBRAND_BASELINE_COMMIT,
                    "rebrand_baseline_date": baseline.isoformat()[:10],
                    "offenders": [
                        {
                            "tag": o.tag,
                            "package": o.package or "(monorepo)",
                            "version": o.version,
                            "declared": o.declared,
                            "committed": (o.committed.isoformat()[:10] if o.committed is not None else None),
                        }
                        for o in offenders
                    ],
                },
                indent=2,
            )
            + "\n"
        )
        return 1 if offenders else 0

    sys.stdout.write(f"[audit-tags] rebrand baseline: {REBRAND_BASELINE_COMMIT} ({baseline.isoformat()[:10]})\n")
    if not offenders:
        sys.stdout.write("[audit-tags] no stale-higher tags — clean.\n")
        return 0
    sys.stdout.write(f"  {'FAMILY':<28} {'TAG':<34} {'VERSION':<9} {'DECLARED':<9} COMMITTED\n")
    for o in offenders:
        committed = o.committed.isoformat()[:10] if o.committed is not None else "-"
        sys.stdout.write(
            f"  {(o.package or '(monorepo)'):<28} {o.tag:<34} {o.version:<9} {o.declared:<9} {committed}\n"
        )
    families = sorted({o.package for o in offenders})
    sys.stdout.write(
        f"[audit-tags] {len(offenders)} stale-higher tag(s) across "
        f"{len(families)} famil(ies). "
        "Remediation: python scripts/prune_stale_tags.py [--execute]\n"
    )
    return 1


def _export_command() -> list[str]:
    """The export invocation, overridable for hermetic tests.

    Defaults to ``<python> scripts/export_public.py``. The
    ``RELEASE_PUBLIC_EXPORT_CMD`` env seam lets the test suite point the export
    at a stub that materializes an output tree without touching git or the
    network.
    """
    override = os.environ.get("RELEASE_PUBLIC_EXPORT_CMD")
    if override:
        return shlex.split(override)
    return [sys.executable, str(EXPORT_PUBLIC)]


def _install_check_command() -> list[str]:
    """The consumer-install gate invocation, overridable for hermetic tests.

    Defaults to ``<python> scripts/check_consumer_install.py``. The
    ``RELEASE_PUBLIC_INSTALL_CHECK_CMD`` env seam lets the test suite point the
    gate at a stub that exits 0/1 without invoking uv.
    """
    override = os.environ.get("RELEASE_PUBLIC_INSTALL_CHECK_CMD")
    if override:
        return shlex.split(override)
    return [sys.executable, str(CHECK_CONSUMER_INSTALL)]


def _run_install_check(export_dir: Path, report: dict[str, object]) -> int:
    """Run the consumer-install gate against ``export_dir``; record verdict.

    Returns 0 on pass, non-zero on fail. Always updates the install-check step
    in ``report`` so dry-run and --json surfaces carry a real verdict — a hung
    gate (TimeoutExpired) records a fail verdict rather than escaping as a raw
    traceback with no report emitted.
    """
    sys.stderr.write(f"[release-public] install-check -> {export_dir}\n")
    try:
        proc = subprocess.run(
            [*_install_check_command(), str(export_dir)],
            cwd=REPO_ROOT,
            capture_output=True,
            text=True,
            timeout=_INSTALL_CHECK_TIMEOUT_S,
        )
    except subprocess.TimeoutExpired as exc:
        out = exc.stdout if isinstance(exc.stdout, str) else ""
        err = exc.stderr if isinstance(exc.stderr, str) else ""
        message = f"consumer-install gate timed out after {_INSTALL_CHECK_TIMEOUT_S}s\n{out}{err}"
        set_install_check_verdict(report, passed=False, resolver_output=message)
        sys.stderr.write(
            "[release-public] ABORT: consumer-install gate timed out after "
            f"{_INSTALL_CHECK_TIMEOUT_S}s; refusing to publish an unverified "
            "export.\n"
        )
        return 1
    combined = (proc.stdout or "") + (proc.stderr or "")
    report["install_receipt"] = dict(
        command=[*_install_check_command(), str(export_dir)], returncode=proc.returncode,
        stdout_sha256=hashlib.sha256((proc.stdout or "").encode()).hexdigest(),
        stderr_sha256=hashlib.sha256((proc.stderr or "").encode()).hexdigest(),
    )
    passed = proc.returncode == 0
    set_install_check_verdict(report, passed=passed, resolver_output="" if passed else combined)
    if not passed:
        sys.stderr.write(
            "[release-public] ABORT: consumer-install gate failed; refusing to publish an unresolvable export.\n"
        )
        if combined:
            sys.stderr.write(combined)
            if not combined.endswith("\n"):
                sys.stderr.write("\n")
        return proc.returncode if proc.returncode != 0 else 1
    if combined:
        # Pass path may log a one-line status to stderr; forward it.
        sys.stderr.write(combined)
        if not combined.endswith("\n"):
            sys.stderr.write("\n")
    return 0


def _run_export(export_dir: Path, *, timeout_s: int | float) -> None:
    """Run the export child with its stdout captured and forwarded to stderr.

    export_public.py prints prose to its stdout ("exported public WorkBay repo
    to ..."); letting that pass through would corrupt this script's
    machine-clean ``--json`` stdout channel. All child output is forwarded to
    stderr; raises CalledProcessError on failure (after forwarding) and lets
    TimeoutExpired propagate to the caller. The caller resolves the configured
    export timeout before entering its exception-handling scope.
    """
    sys.stderr.write(f"[release-public] export -> {export_dir}\n")
    proc = subprocess.run(
        [*_export_command(), "--out", str(export_dir), "--force"],
        cwd=REPO_ROOT,
        capture_output=True,
        text=True,
        timeout=timeout_s,
    )
    for stream in (proc.stdout, proc.stderr):
        if stream:
            sys.stderr.write(stream)
            if not stream.endswith("\n"):
                sys.stderr.write("\n")
    if proc.returncode != 0:
        raise subprocess.CalledProcessError(proc.returncode, proc.args, output=proc.stdout, stderr=proc.stderr)


def _abort_export_configuration(report: dict[str, object], exc: ValueError) -> int:
    """Record and report an invalid export-timeout environment override."""
    message = f"export timeout configuration invalid: {exc}; install-check not run"
    set_install_check_verdict(report, passed=False, resolver_output=message)
    sys.stderr.write(f"[release-public] ABORT: {message}.\n")
    return 1


def _abort_install_check_payload(report: dict[str, object], exc: ValueError) -> int:
    """Record and report a malformed install-check resolver payload."""
    message = f"install-check payload invalid: {exc}; refusing to publish an unverified export"
    set_install_check_verdict(report, passed=False, resolver_output=message)
    sys.stderr.write(f"[release-public] ABORT: {message}.\n")
    return 1


def _abort_local_script_timeout(report: dict[str, object], *, operation: str, exc: subprocess.TimeoutExpired) -> int:
    """Record a named abort when a non-git release helper exceeds its bound."""
    timeout_s = exc.timeout if exc.timeout is not None else _LOCAL_SCRIPT_TIMEOUT_S
    timeout_text = f"{timeout_s:g}" if isinstance(timeout_s, (int, float)) else str(timeout_s)
    message = f"{operation} timed out after {timeout_text}s; export/install-check not run"
    set_install_check_verdict(report, passed=False, resolver_output=message)
    sys.stderr.write(f"[release-public] ABORT: {message}.\n")
    return 1


def _run_export_and_install_check(report: dict[str, object]) -> int:
    """Dry-run path: export to a temp tree, run install-check, clean up.

    No push / tag-sync. Returns non-zero when the gate fails so dry-run cannot
    green-light a broken export. A hung export (TimeoutExpired) records a fail
    verdict and still emits the report instead of dying with a raw traceback.
    """
    export_dir = Path(tempfile.mkdtemp(prefix="workbay-public-export-"))
    try:
        try:
            export_timeout_s = _configured_export_timeout_s()
        except ValueError as exc:
            return _abort_export_configuration(report, exc)
        _run_export(export_dir, timeout_s=export_timeout_s)
        try:
            return _run_install_check(export_dir, report)
        except ValueError as exc:
            return _abort_install_check_payload(report, exc)
    except subprocess.TimeoutExpired as exc:
        export_timeout_s = exc.timeout if exc.timeout is not None else _EXPORT_TIMEOUT_S
        timeout_text = f"{export_timeout_s:g}"
        set_install_check_verdict(
            report,
            passed=False,
            resolver_output=(f"export timed out after {timeout_text}s; install-check not run"),
        )
        sys.stderr.write(f"[release-public] ABORT: export timed out after {timeout_text}s; install-check not run.\n")
        return 1
    except subprocess.CalledProcessError as exc:
        set_install_check_verdict(
            report,
            passed=False,
            resolver_output=f"export failed before install-check (rc={exc.returncode})",
        )
        sys.stderr.write(f"[release-public] ABORT: export failed (rc={exc.returncode}); install-check not run.\n")
        return exc.returncode if exc.returncode != 0 else 1
    finally:
        shutil.rmtree(export_dir, ignore_errors=True)


def _run_release_gates(report: dict[str, object]) -> int:
    """Bounded checks on the release path, before export or publication effects."""
    gates = report.setdefault("release_gates", [])
    for name, flags in (("check_boundary_runtime_pin", ["-I"]),
                        ("release_consumer_rehearsal", ["-s"])):
        command = [sys.executable, *flags, str(REPO_ROOT / "scripts" / f"{name}.py")]
        gate = dict(check=name, command=command, verdict="pending")
        gates.append(gate)
        try:
            output = _run_text(command, timeout_s=120)
        except subprocess.TimeoutExpired as exc:
            gate.update(verdict="fail", output=str(exc))
            return _abort_local_script_timeout(report, operation=name, exc=exc)
        except subprocess.CalledProcessError as exc:
            output = (exc.stdout or "") + (exc.stderr or "")
            gate.update(verdict="fail", returncode=exc.returncode, output=output)
            sys.stderr.write(f"[release-public] ABORT: {name} failed (rc={exc.returncode}): {output.strip()}\n")
            return 1
        gate.update(verdict="pass", returncode=0, output=output)
    return 0


def _execute(report: dict[str, object], *, publish: bool = True) -> int:
    """Prepare once, retain the checked Git subject, then attempt guarded effect.

    Legacy --execute/--assume-yes selects an attempt, never an approval. A held
    publication keeps the prepared bytes and cannot trigger another source run.
    """
    monorepo_tag = report.get("monorepo_tag")
    if not monorepo_tag:
        sys.stderr.write(
            "[release-public] aborting: no consumer-facing monorepo tag in the release plan; nothing to tag-sync.\n"
        )
        return 1

    drifted = [
        str(entry.get("name"))
        for entry in report.get("status", [])
        if isinstance(entry, dict) and entry.get("private_source_tag") == "drifted"
    ]
    if drifted:
        sys.stderr.write(
            "[release-public] ABORT: release plan marks package payload drift; "
            "run `make release-bump-drifted`, fill CHANGELOG entries, then retry:\n"
        )
        for package in drifted:
            sys.stderr.write(f"    {package}\n")
        return 1

    if publish and _run_release_gates(report) != 0:
        return 1

    rehearsal = report.get("rehearsal_mirror")
    remote = str(report["public_remote"])
    if rehearsal and "%" in remote:
        # Publication's local path checks use literal filesystem paths.
        remote = os.fsdecode(unquote_to_bytes(remote.removeprefix("file://")))
    try:
        package_paths = _package_paths()
    except subprocess.TimeoutExpired as exc:
        return _abort_local_script_timeout(report, operation="release package-path lookup", exc=exc)
    packages = [entry["name"] for entry in report.get("status", []) if isinstance(entry, dict) and entry.get("name")]

    # Tag-sync preflight guard (implementation note, implementation note). Refuse to release while the
    # mirror already carries a HIGHER tag than the version being released for any
    # family — a force-push of our lower tag would not remove it, leaving
    # ``sort -V | tail -1`` poisoned. Runs BEFORE export/push so an abort leaves
    # the mirror untouched (no partial release). Version-only comparison against
    # the mirror's tag NAMES (its commit objects are not local, so no date gate).
    # ``git ls-remote`` is the only read and this path is ``--execute`` only, so
    # there is no new round-trip in status/dry-run.
    allow_higher = bool(report.get("allow_higher_existing_tags"))
    # Scope: active release families + monorepo v* + retired families (version-only
    # on mirror tag names). Dated audit/prune still flags retired families locally.
    guard_declared = {
        package: _package_version(package_paths.get(package, f"packages/{package}")) for package in packages
    }
    for family in RETIRED_FAMILIES:
        guard_declared[family] = REMOVED_DECLARED
    mono_parsed = _parse_tag(str(monorepo_tag))
    if mono_parsed is not None:
        guard_declared[MONOREPO_FAMILY] = mono_parsed[1]
    else:
        sys.stderr.write(
            "[release-public] WARNING: monorepo tag "
            f"{monorepo_tag!r} is not a three-part vX.Y.Z; the bare v* family is "
            "not covered by the tag-sync guard this run.\n"
        )
    try:
        mirror_tags = _ls_remote_tags(remote) if publish else []
    except RuntimeError as exc:
        sys.stderr.write(f"[release-public] ABORT: {exc}\n")
        return 1
    higher_existing = _stale_higher_tags(guard_declared, mirror_tags)
    if higher_existing:
        listing = ", ".join(f"{st.tag} > {st.package or '(monorepo)'} v{st.declared}" for st in higher_existing)
        if not allow_higher:
            sys.stderr.write(
                "[release-public] ABORT: the mirror already carries higher tags than the versions being released:\n"
            )
            for st in higher_existing:
                sys.stderr.write(
                    f"    {st.tag} (on mirror) outranks {st.package or '(monorepo)'} v{st.declared} being released\n"
                )
            sys.stderr.write(
                "[release-public] Prune the stale tags first: "
                "python scripts/prune_stale_tags.py --execute\n"
                "[release-public] If the offender exists on the mirror but not "
                "locally, fetch tags or delete on the remote by hand (prune "
                "enumerates local tags only).\n"
                "[release-public] or re-run with --allow-higher-existing-tags to "
                "override (recorded in the release log).\n"
            )
            return 1
        sys.stderr.write(
            f"[release-public] --allow-higher-existing-tags: proceeding despite higher mirror tags: {listing}\n"
        )

    export_dir = Path(tempfile.mkdtemp(prefix="workbay-public-export-"))

    try:
        # Resolve the export bound in its own tiny scope so only a malformed
        # RELEASE_PUBLIC_EXPORT_TIMEOUT_S can reach _abort_export_configuration.
        try:
            export_timeout_s = _configured_export_timeout_s()
        except ValueError as exc:
            return _abort_export_configuration(report, exc)
        import release_publication as publication
        source_before = publication.source_identity(REPO_ROOT)
        # 1. export (stdout captured/forwarded to stderr; see _run_export)
        _run_export(export_dir, timeout_s=export_timeout_s)

        # 2. install-check (non-mutating): refuse to push an unresolvable export.
        try:
            check_rc = _run_install_check(export_dir, report)
        except ValueError as exc:
            return _abort_install_check_payload(report, exc)
        if check_rc != 0:
            return check_rc
        if rehearsal and _run_release_gates(report) != 0:
            return 1

        if publication.source_identity(REPO_ROOT) != source_before:
            return _publication_hold(report, "source_changed_during_preparation")
        tags = [f"{package}-v{_package_version(package_paths.get(package, f'packages/{package}'))}"
                for package in packages] + [str(monorepo_tag)]
        gate = dict(verdict="pass", export_command=_export_command(),
                    install_command=_install_check_command(),
                    install_step=_install_check_step(report), receipt=report.get("install_receipt"))
        try:
            if rehearsal and publication.remote_identity(REPO_ROOT, remote)["push_url"] != remote:
                return _publication_hold(report, "rehearsal_mirror_url_rewritten")
            plan_id, subject = publication.prepare(REPO_ROOT, export_dir, remote=remote,
                refspecs=["HEAD:refs/heads/main", *[f"HEAD:refs/tags/{tag}" for tag in tags]],
                gate=gate, release=dict(report=report, tags=tags, monorepo_tag=str(monorepo_tag)))
        except (OSError, ValueError, KeyError, TypeError, subprocess.SubprocessError) as exc:
            return _publication_hold(report, str(exc))
        report["prepared"] = dict(plan_id=plan_id, subject=subject,
                                  path=str(publication.store(REPO_ROOT) / plan_id))
        report["preparation"] = dict(status="prepared", plan_id=plan_id)
        if not rehearsal:
            # Report the retained subject before any request for authorization.
            sys.stderr.write("[release-public] prepared " + json.dumps(report["prepared"]) + "\n")
        if not publish:
            report["publication"] = dict(status="prepared", plan_id=plan_id)
            return 0
        return _effect_prepared(report, plan_id)
    except subprocess.TimeoutExpired as exc:
        set_install_check_verdict(report, passed=False, resolver_output=f"export timed out after {exc.timeout}s")
        return 1
    except subprocess.CalledProcessError as exc:
        set_install_check_verdict(report, passed=False, resolver_output=f"export failed (rc={exc.returncode})")
        return 1

    finally:
        # Always remove the throwaway export tree, even on a partial failure,
        # so repeated --execute runs do not accumulate /tmp export dirs.
        shutil.rmtree(export_dir, ignore_errors=True)


def _publication_hold(report: dict, reason: str) -> int:
    publication = dict(status="publication_held", reason=reason,
        next_action="Inspect prepared plan; operator approves its digest; retry --execute --prepared <plan_id>")
    rate_limit = "remote_namespace_unknown:github_rate_limit"
    if reason.startswith(rate_limit):
        message = "GitHub API rate limit exhausted"
        reset = re.fullmatch(r":reset=([0-9]+)", reason.removeprefix(rate_limit))
        if reset is not None:
            try:
                epoch = int(reset[1])
                utc = datetime.fromtimestamp(epoch, UTC).strftime("%Y-%m-%dT%H:%M:%SZ")
            except (ValueError, OverflowError, OSError):
                pass  # Keep the generic retry guidance when the reset time is unusable.
            else:
                publication.update(rate_limit_reset_epoch=epoch, rate_limit_reset_utc=utc)
                message += f" (resets at {utc})"
        publication["next_action"] = (
            f"{message}. Retry --execute --prepared <plan_id> after reset, use --rehearsal-mirror "
            "for dry-runs, or configure RELEASE_PUBLIC_GITHUB_READONLY_TOKEN_FILE."
        )
    report["publication"] = publication
    report["will_mutate"] = False
    sys.stderr.write(f"[release-public] publication_held: {reason}\n")
    return 3


def _effect_prepared(report: dict, plan_id: str) -> int:
    import release_publication as publication
    try:
        subject, _ = publication.load(REPO_ROOT, plan_id)
        # Resume uses the frozen report/version/gate, never another export/plan.
        frozen = subject["release"]["report"]
        report.update(frozen)
        report["mode"] = "execute"
        report["prepared"] = dict(plan_id=plan_id, subject=subject,
                                  path=str(publication.store(REPO_ROOT) / plan_id))
        # A retained plan from a regular dry-run must pass release gates before
        # its first publication effect.
        checked = {gate.get("check") for gate in frozen.get("release_gates", [])
                   if gate.get("verdict") == "pass" and gate.get("returncode") == 0}
        if checked != {"check_boundary_runtime_pin", "release_consumer_rehearsal"}:
            if _run_release_gates(report) != 0:
                return 1
        source_tag = subprocess.run(
            ["git", "-C", str(REPO_ROOT), "rev-parse", "--verify", f"refs/tags/{subject['release']['monorepo_tag']}^{{commit}}"],
            capture_output=True, text=True, timeout=_GIT_TIMEOUT_S,
        )
        if source_tag.returncode == 0 and source_tag.stdout.strip() != subject["source"]["head"]:
            return _publication_hold(report, "existing source version tag requires a proper version bump")
        result = publication.effect(REPO_ROOT, plan_id)
        report["publication"] = result
        report["confirmed"] = True
        report["will_mutate"] = result["status"] == "published"
        # Tags retain their existing release scope, with no new approval policy.
        # The mirror update set is atomic; existing version tags cannot be moved.
        push_required = _advance_local_monorepo_tag(REPO_ROOT,
            subject["release"]["monorepo_tag"], subject["prepared_commit"], subject["source"]["head"])
        if push_required.command is not None:
            rc = _push_and_verify_origin_monorepo_tag(subject["release"]["monorepo_tag"], push_required.command)
            if rc:
                report["origin_tag"] = "publication_failed"
                return rc
        for entry in report.get("status", []):
            entry.update(public_export_branch="published", public_tag="tagged")
        report["status_table"] = "post_mutation"
        sys.stderr.write("[release-public] done: prepared export -> install-check -> approved push -> tag-sync (released git-only).\n")
        return 0
    except (OSError, ValueError, KeyError, TypeError, subprocess.SubprocessError) as exc:
        if report.get("publication", {}).get("status") in ("published", "already_applied"):
            # A later source-origin tag failure cannot erase the main receipt.
            report["origin_tag"] = dict(status="publication_failed", reason=str(exc))
            return 1
        return _publication_hold(report, str(exc))


def _local_bare_mirror(value: str) -> Path:
    import release_publication as publication

    if not value or re.match(r"[^/]+:|//", value):
        raise ValueError("expected a local path")
    path = Path(value).resolve(strict=True)
    # Pin the Git directory so discovery cannot walk up from a nested path.
    if publication.git(path, "--git-dir=.", "rev-parse", "--is-bare-repository") != "true":
        raise ValueError("Git directory is not bare")
    return path


def parse_args(argv: list[str]) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    commands = ("audit-tags", "publication-setup", "approve-publication", "verify-publication",
                "publication-status", "reconcile-publication")
    parser.add_argument(
        "command",
        nargs="?",
        choices=commands,
        default=None,
        help=(
            "'verify-publication' reads back the exact approved mirror refs from the Git vault. "
            "'publication-status' inspects historical mirror completion in the vault. "
            "'reconcile-publication' records completion locally after exact mirror readback. "
            "'audit-tags' lists pre-rebrand "
            "stale-higher tags (version above the declared line on a pre-rebrand "
            "commit) and exits nonzero when any exist. Omit to run the release "
            "pipeline plan."
        ),
    )
    parser.add_argument("--prepared", help="Content-addressed plan ID for a publication operation.")
    parser.add_argument(
        "--rehearsal-mirror",
        nargs="?",
        const="auto",
        default=None,
        metavar="PATH",
        help=(
            "Dry-run against a local bare Git directory with temporary plan storage. "
            "Omit PATH or use 'auto' to create an empty mirror."
        ),
    )
    parser.add_argument(
        "--monorepo-tag",
        default=None,
        help=(
            "Override the default patch increment (suggested_next_tag) with an explicit "
            "three-part consumer monorepo tag vX.Y.Z (for example, v0.2.0)."
        ),
    )
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument(
        "--dry-run",
        action="store_true",
        default=True,
        help="Plan and report only; perform no network mutation (default).",
    )
    mode.add_argument(
        "--execute",
        action="store_true",
        help="Prepare and attempt publication; remote main requires a separate exact operator approval.",
    )
    parser.add_argument(
        "--assume-yes",
        action="store_true",
        help="Legacy automation flag; does not grant remote-main publication authority.",
    )
    parser.add_argument(
        "--json",
        action="store_true",
        help="Emit the machine-readable report instead of the text report.",
    )
    parser.add_argument(
        "--allow-higher-existing-tags",
        action="store_true",
        help=(
            "Override the tag-sync preflight guard: proceed with --execute even "
            "when the mirror already carries a higher tag than the version being "
            "released (the override is logged). Without it, --execute aborts and "
            "names the offenders."
        ),
    )
    args = parser.parse_args(argv)
    if args.rehearsal_mirror is not None:
        if args.execute or args.prepared is not None or args.command is not None or args.rehearsal_mirror in commands:
            parser.error(
                "--rehearsal-mirror is dry-run only and cannot be used with --execute, --prepared, or a subcommand"
            )
        if args.rehearsal_mirror != "auto":
            try:
                args.rehearsal_mirror = _local_bare_mirror(args.rehearsal_mirror)
            except (OSError, RuntimeError, ValueError, subprocess.SubprocessError):
                parser.error("--rehearsal-mirror requires an existing local bare Git directory or 'auto'")
    if args.monorepo_tag is not None:
        if args.command is not None or args.prepared is not None:
            parser.error("--monorepo-tag cannot be used with --prepared or a subcommand")
        if _MONOREPO_TAG_RE.fullmatch(args.monorepo_tag) is None:
            parser.error("--monorepo-tag must be a three-part consumer tag in vX.Y.Z format")
    if args.command in ("verify-publication", "publication-status", "reconcile-publication"):
        if args.execute or not args.prepared:
            parser.error(f"{args.command} requires --prepared and does not accept --execute")
    return args


def main(argv: list[str] | None = None) -> int:
    return run(sys.argv[1:] if argv is None else argv)


if __name__ == "__main__":
    raise SystemExit(main())
