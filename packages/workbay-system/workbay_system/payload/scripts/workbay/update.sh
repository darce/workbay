#!/bin/sh
# One-shot workbay stack update (internal).
#
# Deterministic consumer updater — no LLM, no version archeology:
#   1. locate the Python runtime that owns the workbay console (or the
#      standalone workbay-bootstrap console), and pick one upgrade adapter;
#   2. derive the complete member closure from its recorded source (the
#      manifest's Git pin or the owning runtime's install receipts) and
#      reinstall it in THAT runtime. When uv manages WorkBay tools, refresh
#      their environments and receipts from the same source and policy.
#      An ungrounded or editable source is refused before mutation (exit 3).
#      Update an editable checkout with `uv sync`. A failed install
#      adapter exits 4 and prints the adapter's own status. WorkBay is
#      released git-only, so no member is resolved from a package index. To
#      move to another release, re-run install with --remote-ref. A
#      package pin that is an older release tag than one the owning runtime
#      already has installed is a silent downgrade: refused before mutation
#      (exit 3) with the remedy (`workbay update --target .` records the
#      installed release when it is one release), unless
#      WORKBAY_ALLOW_DOWNGRADE=1. Before any receipt is read the updater
#      locks the shared uv tools root (when uv is available), then the owning
#      runtime (outer, prefix and legacy). It holds these locks through pin
#      verification and overlay refresh. The outer locks record each adapter's
#      pid before it starts: while an interrupted update's adapter still runs,
#      a new update refuses (exit 1,
#      active_adapter_still_running). A pipx runtime is mutated only when
#      PIPX_LOCAL_VENVS/<owner> is the locked prefix itself (never a symlink),
#      probed after every local refusal. Adapter output is captured through
#      write-only pipes (at most 64 KiB per stream kept, the excess discarded)
#      and, like every printed command and diagnostic, has URL credentials
#      redacted;
#   3. refresh the overlay: `workbay update --target <repo>`
#      (package sources take no ref; worktree sources are refused in step 2;
#      git_overlay takes REMOTE_REF=<tag> or refuses before mutation and
#      exits 2). WORKBAY_UPDATE_ALLOW_DOWNGRADE=1 is forwarded only when
#      step 2 accepted a runtime downgrade under WORKBAY_ALLOW_DOWNGRADE=1;
#   4. run doctor through the same console;
#   5. print the stack version table and exit with doctor's code.
#
# Usage: update.sh [TARGET]            (TARGET defaults to the git toplevel)
#   REMOTE_REF=<tag>           git_overlay consumers: ref to update to
#   WORKBAY_UPDATE_DRY_RUN=1 print each mutating step instead of running it
#                            (a preview never clones the recorded ref)
#   WORKBAY_ALLOW_DOWNGRADE=1  deliberately reinstall an older recorded
#                            package pin over a newer owning runtime
#
# This file is a managed payload surface: it self-updates with the stack.

set -eu
# The bootstrap downgrade override reaches a child only when step 2 accepted a
# downgrade under WORKBAY_ALLOW_DOWNGRADE=1 (step 3 forwards it explicitly).
unset WORKBAY_UPDATE_ALLOW_DOWNGRADE

DRY_RUN="${WORKBAY_UPDATE_DRY_RUN:-}"

log() { printf 'workbay-update: %s\n' "$*"; }
fail() { printf 'workbay-update: ERROR: %s\n' "$*" >&2; exit 1; }

run() {
    # Print every mutating command; execute unless dry-run.
    printf 'workbay-update: + %s\n' "$*"
    if [ -z "$DRY_RUN" ]; then
        "$@"
    fi
}

TARGET="${1:-}"
if [ -z "$TARGET" ]; then
    TARGET="$(git rev-parse --show-toplevel 2>/dev/null)" ||
        fail "no TARGET given and not inside a git repository"
fi
[ -d "$TARGET" ] || fail "target directory does not exist: $TARGET"

MANIFEST="$TARGET/.workbay-bootstrap.json"
[ -f "$MANIFEST" ] || fail "no .workbay-bootstrap.json in $TARGET — run workbay install first"

# --- 1. resolve the runtime owning the console --------------------------
console_python() (
    [ -f "$1" ] && [ -x "$1" ] || return 1
    header="$(head -n 1 "$1")" || return 1
    case "$header" in
        '#!/bin/sh')
            # uv and pip use this wrapper for long or space-containing paths.
            wrapper="$(sed -n '2p' "$1")" || return 1
            # Match the literal shell parameters in the wrapper.
            # shellcheck disable=SC2016
            case "$wrapper" in
                "'''exec' "*' "$0" "$@"')
                    interpreter="${wrapper#"'''exec' "}"
                    interpreter="${interpreter%' "$0" "$@"'}"
                    case "$interpreter" in
                        \"*\") interpreter="${interpreter#\"}"; interpreter="${interpreter%\"}" ;;
                        \'*\') interpreter="${interpreter#\'}"; interpreter="${interpreter%\'}" ;;
                    esac
                    ;;
                *) return 1 ;;
            esac
            ;;
        '#!'*)
            interpreter="${header#\#!}"
            case "$interpreter" in
                */env\ *)
                    program="${interpreter#* }"
                    program="${program#-S }"
                    interpreter="$(command -v "${program%% *}")" || return 1
                    ;;
                *) interpreter="${interpreter%% *}" ;;
            esac
            ;;
        *) return 1 ;;
    esac
    case "$interpreter" in
        */shims/*) interpreter="$(pyenv which "${interpreter##*/}" 2>/dev/null)" || return 1 ;;
    esac
    case "${interpreter##*/}" in
        sh|bash|dash|zsh|ksh|fish) return 1 ;;
    esac
    case "$interpreter" in
        /*) [ -f "$interpreter" ] && [ -x "$interpreter" ] || return 1 ;;
        *) return 1 ;;
    esac
    printf '%s\n' "$interpreter"
)

RUNTIME_PY=""
RUNTIME_ERROR="no usable workbay or workbay-bootstrap console found on PATH"
for cli_name in workbay workbay-bootstrap; do
    candidate="$(command -v "$cli_name")" || continue
    if ! python_candidate="$(console_python "$candidate")"; then
        # Resolve the real entry point behind pyenv's shell shim before reading
        # its shebang. The shim's Bash interpreter never owns the runtime.
        candidate="$(pyenv which "$cli_name" 2>/dev/null)" || continue
        python_candidate="$(console_python "$candidate")" || continue
    fi
    # Python < 3.11 rejects -P with exit 2 (the REMOTE_REF usage status).
    if ! version="$("$python_candidate" -c 'import sys; print("%d.%d" % sys.version_info[:2]); raise SystemExit(sys.version_info < (3, 11))' 2>/dev/null)"; then
        RUNTIME_ERROR="runtime $python_candidate is Python ${version:-of unknown version}; the updater requires Python >= 3.11"
        continue
    fi
    proof="$("$python_candidate" -P -c '
import sys
from workbay_bootstrap.cli import main

if sys.argv[1] == "workbay":
    from workbay.cli import main
print("workbay-runtime" if callable(main) else "")
' "$cli_name" 2>/dev/null)" || proof=""
    if [ "$proof" != "workbay-runtime" ]; then
        RUNTIME_ERROR="runtime $python_candidate cannot load the WorkBay entry point for $candidate"
        continue
    fi
    CLI_BIN="$candidate"
    RUNTIME_PY="$python_candidate"
    break
done
[ -n "$RUNTIME_PY" ] || fail "$RUNTIME_ERROR. Install the WorkBay CLI with scripts/install-workbay-cli.sh (docs/CONSUMER.md), then retry."
log "runtime: $RUNTIME_PY (owns $CLI_BIN)"

trap 'exit 129' HUP
trap 'exit 130' INT
trap 'exit 143' TERM

# --- 2. ground the member closure in its recorded source, then install it --
# WorkBay is released git-only: every member is installed from the source the
# manifest pin or the owning runtime's install receipts record, never from a
# bare distribution name (no package index is consulted for WorkBay members).
# Resolution runs in the owning interpreter through workbay_bootstrap's own
# closure helpers; with no grounded source the update refuses before any
# mutation. Editable checkouts are refused, not reinstalled as static copies.
# Exit 2: REMOTE_REF usage error; exit 3: no grounded, a contradictory or an
# editable source, or a refused runtime downgrade; exit 4: the install adapter
# failed (its status is printed).
# Every embedded interpreter call after the version check passes -P (Python
# >= 3.11, as tomllib already requires) so a module or dist-info in the
# caller's cwd cannot shadow imports or the installed-metadata grounding.
# Preserve the caller's stdin for the overlay CLI while Python reads this script.
"$RUNTIME_PY" -P - "$MANIFEST" "$TARGET" "$RUNTIME_PY" "$CLI_BIN" \
    "$DRY_RUN" "${REMOTE_REF:-}" "${WORKBAY_ALLOW_DOWNGRADE:-}" 3<&0 <<'PY'
import fcntl
import hashlib
import importlib.metadata as metadata
import json
import os
import pwd
import re
import selectors
import shlex
import shutil
import signal
import stat
import subprocess
import sys
import tempfile
import time
import tomllib
import zipfile
from contextlib import ExitStack
from email.parser import Parser
from pathlib import Path
from urllib.parse import unquote, urlparse

USAGE_STATUS = 2
SOURCE_STATUS = 3
ADAPTER_STATUS = 4
LOCK_WAIT_SECONDS = 600
CAPTURE_LIMIT = 64 * 1024  # adapter output kept per stream; the excess is drained and discarded
EXIT_DRAIN_SECONDS = 0.25  # pipe drain once the direct adapter has exited
RECEIPT_LIMIT = 1024 * 1024
PIPX_PROBE_SECONDS = 60
OVERLAY_STDIN_FD = 3
RELEASE_TAG = re.compile(r"(?:refs/tags/)?v([0-9]+)\.([0-9]+)\.([0-9]+)")

# The bootstrap downgrade override is never inherited: step 3 forwards it
# explicitly, and only after this step accepted a downgrade.
os.environ.pop("WORKBAY_UPDATE_ALLOW_DOWNGRADE", None)
os.set_inheritable(OVERLAY_STDIN_FD, False)


# --- credential scrubbing (inline on purpose: an installed runtime's helper may
# --- predate a fix, so it is never imported) ---------------------------------
REDACTED = "***"
REDACTED_LINE = "[workbay-update: line redacted: it carried an unparseable credential-bearing URL]"
URL_SCHEME = re.compile(r"[A-Za-z][A-Za-z0-9+.-]*://")
URL_HOST = re.compile(r"(\[[0-9A-Fa-f:.]*\]|[^\[\]:@]*)(:[0-9]*)?")
SCP_REMOTE = re.compile(r"([^\s/:@]+)@[^\s/:@]+:")
SELECTOR_KEY = re.compile(r"[A-Za-z0-9_.-]+")
SAFE_SELECTOR_KEYS = frozenset({"subdirectory", "egg", "rev", "ref", "tag", "branch", "sha256", "sha384", "sha512", "md5"})
SAFE_SELECTOR_VALUE = re.compile(r"[A-Za-z0-9._/+-]+")
TOKEN_OPENERS = "'\"([{<"
TOKEN_CLOSERS = "'\")]}>,;"


class AmbiguousCredential(Exception):
    """Text that might carry a credential this scrubber cannot delimit."""


def safe_selector_value(value):
    decoded = unquote(value)
    return "://" not in decoded and "@" not in decoded and SAFE_SELECTOR_VALUE.fullmatch(decoded) is not None


def scrub_selectors(component):
    """Keep only allowlisted query/fragment selectors whose values are plain, non-URL text."""
    if not component:
        return component
    kept = []
    for item in component.split("&"):
        key, sep, value = item.partition("=")
        if not sep:
            kept.append(item if safe_selector_value(item) else REDACTED)  # a bare `#ref`
        elif key in SAFE_SELECTOR_KEYS and safe_selector_value(value):
            kept.append(item)
        else:
            kept.append(f"{key}={REDACTED}" if SELECTOR_KEY.fullmatch(key) else REDACTED)
    return "&".join(kept)


def scrub_url(url):
    """``url`` starts at its ``scheme://`` and runs to the end of its whitespace token.

    The authority ends at the first ``/``, ``?`` or ``#`` only: an apostrophe or
    other punctuation is valid userinfo, never a boundary.
    """
    # Closing quotes/brackets after the URL (e.g. shlex or repr quoting) are not
    # part of it; userinfo always precedes an `@`, never the token's end.
    body = url.rstrip(TOKEN_CLOSERS)
    url, closers = body, url[len(body) :]
    head = url.index("://") + 3
    rest = url[head:]
    cut = min((i for i in (rest.find(c) for c in "/?#") if i >= 0), default=len(rest))
    authority, tail = rest[:cut], rest[cut:]
    userinfo, at, host = authority.rpartition("@")
    if URL_HOST.fullmatch(host) is None:
        raise AmbiguousCredential  # e.g. `user:pa/ss@host`: the password holds a `/`
    path, hashmark, fragment = tail.partition("#")
    path, qmark, query = path.partition("?")
    if "://" in path or ("@" in path and ":" in path.rpartition("@")[0]):
        raise AmbiguousCredential  # a nested URL or userinfo-shaped text in the path
    cleaned = url[:head] + (f"{REDACTED}@{host}" if at else authority) + path
    if qmark:
        cleaned += "?" + scrub_selectors(query)
    if hashmark:
        cleaned += "#" + scrub_selectors(fragment)
    return cleaned + closers


def scrub_token(token):
    match = URL_SCHEME.search(token)
    if match:
        if "@" in token[: match.start()]:
            raise AmbiguousCredential
        return token[: match.start()] + scrub_url(token[match.start() :])
    if "://" in token:
        raise AmbiguousCredential
    body = token.lstrip(TOKEN_OPENERS)
    lead = token[: len(token) - len(body)]
    scp = SCP_REMOTE.match(body)
    if scp:
        # scp-form remote: the SSH user name is redacted like any other userinfo.
        return lead + REDACTED + body[len(scp.group(1)) :]
    if "@" in token and ":" in token.rpartition("@")[0]:
        raise AmbiguousCredential  # `user:token@host...` with no scheme
    return token


def scrub_git_spec_userinfo(text):
    """Redact URL userinfo (SSH user names included) and unsafe selectors, line by line.

    A line this scrubber cannot delimit is replaced whole; it never returns a
    credential it could not prove absent.
    """
    out = []
    for line in str(text).splitlines(keepends=True) or [""]:
        body = line.rstrip("\r\n")
        try:
            body = "".join(part if not part or part.isspace() else scrub_token(part) for part in re.split(r"(\s+)", body))
        except AmbiguousCredential:
            body = REDACTED_LINE
        out.append(body + line[len(line.rstrip("\r\n")) :])
    return "".join(out)


def refuse(code, detail, status=SOURCE_STATUS, remedy=None):
    print(
        f"workbay-update: ERROR: source_provenance[{code}]: " + scrub_git_spec_userinfo(detail),
        file=sys.stderr,
    )
    print(
        "workbay-update: no package was changed; "
        + scrub_git_spec_userinfo(
            remedy
            or "WorkBay members are never installed from a package index. Re-establish a "
            "grounded source with `workbay-bootstrap install --source package --remote-url "
            "<url> --remote-ref <ref> --target <repo>` (docs/CONSUMER.md)."
        ),
        file=sys.stderr,
    )
    raise SystemExit(status)


def refuse_editable(what, checkout):
    remedy = f"update the checkout with `uv sync` in {checkout}"
    # `uv sync` only updates the checkout's own environment. The venv's bin
    # directory, not the interpreter (a venv python is a symlink to its base
    # interpreter), says whether the runtime lives inside the checkout, as
    # written or resolved (the checkout's .venv may itself be a symlink).
    bin_dir = Path(runtime).parent
    if not (bin_dir.is_relative_to(checkout) or bin_dir.resolve().is_relative_to(Path(checkout).resolve())):
        remedy += (
            f"; the runtime {runtime} is outside that checkout, so reinstall it from there "
            f"(e.g. `uv tool install --force --editable {checkout}/packages/workbay "
            "--with-executables-from workbay-bootstrap`)"
        )
    refuse(
        "editable_source",
        f"{what} is an editable checkout; reinstalling it would replace it with static copies",
        remedy=remedy + f", then run `workbay-bootstrap update --target {target_arg}`.",
    )


manifest_path, target_arg, runtime, console, dry_run, requested_ref, allow_downgrade = sys.argv[1:]
# The runtime this updater mutates, canonical: every lock and the pipx
# destination check are keyed on it.
resolved_prefix = Path(sys.prefix).resolve()
try:
    from workbay_bootstrap.gitonly_closure import (
        GITONLY_BRIDGE_MEMBER,
        GITONLY_EMBEDDINGS_CAPABILITY,
        GITONLY_FRONT_DOOR,
        GITONLY_MCP_PACKAGES,
        GITONLY_RUNTIME_MEMBERS,
        _directory_field_to_member_spec,
        _fallback_uv_tools_root,
        _git_base_from_field,
        _git_url_field_to_member_spec,
        _parent_repo_root_from_member_dir,
        _requirement_with_extras,
        build_uv_tool_install_argv,
        git_member_spec,
        member_specs_from_git_ref,
    )
    from workbay_bootstrap.install import (
        SCHEMA_VERSION,
        _closure_sibling_spec,
        _gitonly_tool_embeddings_mode,
        _resolve_git_overlay_remote_url,
        validate_stack_source,
    )
    from workbay_bootstrap.subcommands import _persisted_gitonly_closure_pin
except ImportError as exc:
    refuse("bootstrap_unavailable", f"the owning runtime lacks the workbay_bootstrap closure helpers ({exc})")

# The members base's workspace maps: runtime members, front door, codex bridge.
MEMBERS = (*GITONLY_RUNTIME_MEMBERS, GITONLY_FRONT_DOOR, GITONLY_BRIDGE_MEMBER)
SPEC_MAP_MEMBERS = (*GITONLY_RUNTIME_MEMBERS, GITONLY_BRIDGE_MEMBER)


def with_front_door(specs):
    specs[GITONLY_FRONT_DOOR] = _closure_sibling_spec(
        specs["workbay-bootstrap"], "workbay-bootstrap", GITONLY_FRONT_DOOR
    )
    return specs


def validate_paths(specs):
    for name, spec in specs.items():
        path = Path(spec)
        if not path.is_absolute() or not (path / "pyproject.toml").is_file():
            refuse("no_grounded_source", f"missing local source for {name}: {spec}")
        project = tomllib.loads((path / "pyproject.toml").read_text(encoding="utf-8")).get("project", {})
        if project.get("name") != name:
            refuse("invalid_source", f"local source {spec} does not name {name}")


def validate_git_pin(url, ref):
    """Refuse a partial or selector-bearing Git pin; return the URL to install from."""
    if not isinstance(url, str) or not url.strip() or not isinstance(ref, str) or not ref.strip():
        refuse("invalid_source", "the recorded Git pin is partial: both a URL and a ref are required")
    if Path(url).is_absolute():
        # A local mirror recorded as a filesystem path; relative paths stay refused.
        url = Path(url).as_uri()
    # SSH shorthand is a Git source; a bare name or a URL carrying a query or
    # fragment (which could override the member subdirectory/ref) is not.
    parsed = urlparse(url)
    if not (parsed.scheme in {"https", "http", "ssh", "file"} or re.fullmatch(r"[^\s/:]+@[^\s/:]+:.+", url)):
        refuse("invalid_source", f"{url!r} is not an explicit Git URL")
    if parsed.scheme in {"https", "http", "ssh"} and not parsed.netloc:
        refuse("invalid_source", "the Git URL has no host")
    if parsed.scheme == "file" and not Path(unquote(parsed.path)).is_absolute():
        refuse("invalid_source", "a file:// Git URL must be absolute")
    if any(c.isspace() for c in url + ref) or "#" in url or "?" in url or any(c in ref for c in "#?@"):
        refuse("invalid_source", "invalid Git URL/ref selector")
    return url


def git_specs(url, ref):
    url = validate_git_pin(url, ref)
    return with_front_door(member_specs_from_git_ref(repo_url=url, tag=ref))


def ledger_pin(manifest, target):
    """The manifest's explicit closure pin, or None when none is recorded."""
    url, ref = _persisted_gitonly_closure_pin(manifest)
    raw = (
        manifest.get("gitonly_closure_url", manifest.get("remote_url")),
        manifest.get("gitonly_closure_ref", manifest.get("remote_ref")),
    )
    if all(value is None for value in raw):
        return None
    if raw[0] is None and ref:
        # The default `install --remote-ref REF` records no URL; install
        # resolves it (managed clone origin, manifest, bootstrap default), so
        # the update resolves it the same way. A URL without a ref still fails.
        url = _resolve_git_overlay_remote_url(target, None)
    return validate_git_pin(url, ref), ref


def receipt_anchor_spec(row):
    if isinstance(row.get("git"), str):
        return _git_url_field_to_member_spec(GITONLY_FRONT_DOOR, row["git"])
    return _directory_field_to_member_spec(GITONLY_FRONT_DOOR, row.get("directory", ""))


def grounded_anchor(specs, anchor_spec):
    expected = with_front_door(dict(specs))[GITONLY_FRONT_DOOR]
    if anchor_spec != expected:
        refuse("invalid_source", "the recorded workbay anchor contradicts its member closure")
    specs[GITONLY_FRONT_DOOR] = expected
    return specs


def receipt_member_specs(entries):
    """workbay_bootstrap's uv-receipt coherence reader over rows already in memory.

    The same contract as ``member_specs_from_uv_receipt`` (every runtime member
    grounded; one source kind, one checkout root and one Git pin; the bridge
    derived from the shared pin or checkout), without reopening a receipt by
    path. None when the rows are incomplete or contradictory.
    """
    specs, git_bases, kinds, roots = {}, set(), set(), set()
    for entry in entries:
        if not isinstance(entry, dict) or entry.get("name") not in MEMBERS:
            continue
        name, git_field, directory = entry["name"], entry.get("git"), entry.get("directory")
        if isinstance(git_field, str) and git_field.strip():
            spec = _git_url_field_to_member_spec(name, git_field)
            if spec is None:
                continue
            specs[name] = spec
            kinds.add("git")
            base = _git_base_from_field(git_field)
            if base is not None:
                git_bases.add(base)
        elif isinstance(directory, str) and directory.strip():
            spec = _directory_field_to_member_spec(name, directory)
            if spec is not None:
                specs[name] = spec
                kinds.add("directory")
                root = _parent_repo_root_from_member_dir(Path(spec))
                roots.add(str(Path(spec).resolve()) if root is None else str(root))
    if any(m not in specs for m in GITONLY_RUNTIME_MEMBERS) or len(kinds) > 1 or len(roots) > 1 or len(git_bases) > 1:
        return None
    if GITONLY_BRIDGE_MEMBER not in specs:
        if git_bases:
            url, rev = next(iter(git_bases))
            specs[GITONLY_BRIDGE_MEMBER] = git_member_spec(GITONLY_BRIDGE_MEMBER, repo_url=url, tag=rev)
        else:
            sample = Path(next(iter(specs.values())))
            bridge = sample.parent / GITONLY_BRIDGE_MEMBER
            if not (
                sample.is_absolute()
                and sample.is_dir()
                and sample.name in MEMBERS
                and sample.parent.name == "packages"
                and (bridge / "pyproject.toml").is_file()
            ):
                return None
            specs[GITONLY_BRIDGE_MEMBER] = str(bridge)
    return {member: specs[member] for member in SPEC_MAP_MEMBERS if member in specs}


def uv_receipt_specs(receipt):
    entries = receipt["tool"]["requirements"]
    if not isinstance(entries, list):
        refuse("invalid_source", "the owning uv receipt has no requirements list")
    known = [e for e in entries if isinstance(e, dict) and e.get("name") in MEMBERS]
    names = [e["name"] for e in known]
    if len(names) != len(set(names)) or any("git" in e and "directory" in e for e in known):
        refuse("invalid_source", "the owning uv receipt has ambiguous member sources")
    specs = receipt_member_specs(entries)
    if specs is None:
        refuse("invalid_source", "the owning uv receipt is incomplete or contradictory")
    # The receipt reader validates the runtime siblings but does not return the
    # anchor; the anchor's own row must name the same closure.
    anchor = [e for e in known if e["name"] == GITONLY_FRONT_DOOR]
    if len(anchor) != 1:
        refuse("invalid_source", "the owning uv receipt lacks one grounded workbay anchor")
    return grounded_anchor(specs, receipt_anchor_spec(anchor[0]))


def pep610_specs():
    # pipx/pip runtimes carry PEP 610 direct_url.json receipts. A complete
    # Git closure must share one URL and commit; a directory closure goes
    # through the receipt reader.
    entries, git_pins, artifact_specs, artifact_roots = [], set(), {}, set()
    for name in MEMBERS:
        try:
            raw = metadata.distribution(name).read_text("direct_url.json")
        except metadata.PackageNotFoundError:
            if name == GITONLY_BRIDGE_MEMBER:
                continue  # optional orchestrator extra; derived from the closure
            refuse("no_grounded_source", f"{name} is not installed in the owning runtime")
        data = json.loads(raw) if raw else {}
        url = data.get("url", "")
        parsed = urlparse(url)
        vcs = data.get("vcs_info", {})
        if vcs.get("vcs") == "git":
            ref = vcs.get("commit_id")
            url = validate_git_pin(url, ref)
            if not re.fullmatch(r"[0-9a-f]{40}", ref):
                refuse("invalid_source", f"the Git receipt for {name} lacks an exact commit")
            if data.get("subdirectory") != f"packages/{name}":
                refuse("invalid_source", f"the Git receipt for {name} names the wrong member subdirectory")
            git_pins.add((url, ref))
        elif parsed.scheme == "file" and "dir_info" in data:
            if parsed.netloc not in {"", "localhost"}:
                refuse("invalid_source", f"the directory receipt for {name} is not local")
            directory = Path(unquote(parsed.path))
            if data["dir_info"].get("editable"):
                checkout = directory.parent.parent if directory.parent.name == "packages" else directory
                refuse_editable(f"the installed {name}", checkout)
            entries.append({"name": name, "directory": str(directory)})
        elif parsed.scheme == "file" and "archive_info" in data:
            path = Path(unquote(parsed.path)).resolve()
            digest = data["archive_info"].get("hashes", {}).get("sha256")
            if parsed.netloc not in {"", "localhost"} or not path.is_file() or path.suffix != ".whl":
                refuse("invalid_source", f"the artifact receipt for {name} names no existing local wheel")
            if not digest or hashlib.sha256(path.read_bytes()).hexdigest() != digest:
                refuse("invalid_source", f"the artifact hash for {name} is missing or mismatched")
            with zipfile.ZipFile(path) as wheel:
                metas = [n for n in wheel.namelist() if n.endswith(".dist-info/METADATA")]
                if len(metas) != 1:
                    refuse("invalid_source", f"the artifact metadata for {name} is ambiguous")
                declared = Parser().parsestr(wheel.read(metas[0]).decode())["Name"]
            if re.sub(r"[-_.]+", "-", declared or "").lower() != name:
                refuse("invalid_source", f"the artifact for {name} names another distribution")
            artifact_roots.add(path.parent)
            artifact_specs[name] = f"{name} @ {path.as_uri()}"
        else:
            refuse("no_grounded_source", f"{name} has no Git, directory or local-artifact receipt")
    if artifact_specs:
        # An artifact closure has no source to derive a missing member from.
        if entries or git_pins or len(artifact_roots) != 1 or set(artifact_specs) != set(MEMBERS):
            refuse("invalid_source", "the local artifact closure is mixed or incomplete")
        return artifact_specs
    if git_pins:
        # Build the specs from the receipt's URL and commit: round-tripping a
        # git+ spec needs a host, which a file:// mirror does not have. Every
        # installed member, the anchor included, shares the one pin.
        if entries or len(git_pins) != 1:
            refuse("invalid_source", "the owning runtime's receipts are mixed or incomplete")
        url, ref = git_pins.pop()
        return with_front_door(member_specs_from_git_ref(repo_url=url, tag=ref))
    specs = receipt_member_specs(entries)
    if specs is None:
        refuse("invalid_source", "the owning runtime's receipts are mixed or incomplete")
    anchor = next(e for e in entries if e["name"] == GITONLY_FRONT_DOOR)
    return grounded_anchor(specs, str(Path(anchor["directory"]).resolve()))


def read_owning_uv_receipt():
    """The locked runtime's own ``uv-receipt.toml``, parsed from one validated snapshot.

    None only when the receipt is genuinely absent (PEP 610 receipts then
    ground the closure). A symlink (dangling included), a non-regular file, a
    receipt another principal owns or can write, or an oversized one refuses:
    install-source authority never moves outside the locked prefix. The bytes
    are read from the checked descriptor and parsed in memory; the receipt is
    never copied or reopened by path.
    """
    path = resolved_prefix / "uv-receipt.toml"
    try:
        fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    except FileNotFoundError:
        try:
            os.lstat(path)
        except FileNotFoundError:
            return None
        except OSError:
            pass
        refuse("invalid_source", f"the owning uv receipt {path} vanished or is not a regular file")
    except OSError as exc:
        refuse("invalid_source", f"the owning uv receipt {path} is a symlink or unreadable ({exc.strerror})")
    try:
        info = os.fstat(fd)
        if not stat.S_ISREG(info.st_mode):
            refuse("invalid_source", f"the owning uv receipt {path} is not a regular file")
        if info.st_uid != os.getuid():
            refuse("invalid_source", f"the owning uv receipt {path} is not owned by this user")
        if stat.S_IMODE(info.st_mode) & 0o022:
            refuse("invalid_source", f"the owning uv receipt {path} is writable by group or others")
        chunks, size = [], 0
        while chunk := os.read(fd, 65536):
            size += len(chunk)
            if size > RECEIPT_LIMIT:
                refuse("invalid_source", f"the owning uv receipt {path} exceeds {RECEIPT_LIMIT} bytes")
            chunks.append(chunk)
    finally:
        os.close(fd)
    return tomllib.loads(b"".join(chunks).decode("utf-8"))


def owning_receipt_specs():
    # Only the owning runtime's own receipt: a default uv tools root could
    # belong to a different interpreter.
    receipt = read_owning_uv_receipt()
    return pep610_specs() if receipt is None else uv_receipt_specs(receipt)


def read_ledger():
    # The shared view is imported here, not with the closure helpers, so a
    # runtime whose workbay_protocol predates it (or fails to import it) still
    # updates a ledger with no host receipt: the tracked file is then the whole
    # view. A host receipt that this runtime cannot read refuses.
    try:
        from workbay_protocol.bootstrap_ledger_view import load_ledger_view
    except ImportError as exc:
        receipt = Path(target_arg) / ".workbay/host-receipt.json"
        try:
            receipt.lstat()
        except FileNotFoundError:
            return json.loads(Path(manifest_path).read_text(encoding="utf-8"))
        except OSError:
            pass  # an inaccessible receipt is not an absent one
        missing = exc.name or "workbay_protocol.bootstrap_ledger_view"
        refuse(
            "ledger_view_unavailable",
            f"{receipt} is present, but the owning runtime cannot import {missing} to read it ({exc})",
            remedy="the host receipt is read only through workbay_protocol.bootstrap_ledger_view; install the "
            "WorkBay closure that ships it into this runtime from its Git source (docs/CONSUMER.md).",
        )
    return load_ledger_view(Path(target_arg))


def release_tag(ref):
    """``(X, Y, Z)`` for a strict ``vX.Y.Z`` repo release tag, else None.

    Branches, SHAs and distribution versions are never compared (the same
    strict tags the bootstrap update's monotonic guard compares).
    """
    match = RELEASE_TAG.fullmatch(ref) if isinstance(ref, str) else None
    return tuple(int(group) for group in match.groups()) if match else None


def installed_release_tags():
    """Each installed member's release tag from its PEP 610 receipt."""
    tags = {}
    for name in MEMBERS:
        try:
            raw = metadata.distribution(name).read_text("direct_url.json")
            vcs = (json.loads(raw) if raw else {}).get("vcs_info") or {}
            ref = vcs.get("requested_revision") if vcs.get("vcs") == "git" else None
        except (metadata.PackageNotFoundError, ValueError, AttributeError):
            continue  # no readable receipt: nothing to compare
        if release_tag(ref):
            tags[name] = ref.removeprefix("refs/tags/")
    return tags


def refuse_runtime_downgrade(manifest, pin_ref):
    """Refuse reinstalling an older recorded release over a newer runtime (#67).

    Runs under the runtime locks, so the receipts read here are the ones the
    install adapter replaces. Return whether WORKBAY_ALLOW_DOWNGRADE=1
    accepted a downgrade so step 3 can forward the bootstrap override.
    """
    pin = release_tag(pin_ref)
    if pin is None:
        return False
    tags = installed_release_tags()
    newer = {name: tag for name, tag in tags.items() if release_tag(tag) > pin}
    if not newer:
        return False
    listing = ", ".join(f"{name} {tag}" for name, tag in sorted(tags.items()))
    if allow_downgrade == "1":
        print(
            f"workbay-update: WARNING: WORKBAY_ALLOW_DOWNGRADE=1: downgrading the owning runtime ({listing}) "
            f"to the recorded gitonly_closure_ref {pin_ref}",
            file=sys.stderr,
            flush=True,
        )
        return True
    # `workbay update` records the installed release as the new pin only when
    # workbay and workbay-system share it, it is the highest installed one,
    # and it is not below the ledger stack_source; anything else is mixed.
    front, system = tags.get(GITONLY_FRONT_DOOR), tags.get("workbay-system")
    highest = max(release_tag(tag) for tag in tags.values())
    stack_source = manifest.get("stack_source")
    git_stack = isinstance(stack_source, dict) and stack_source.get("resolved_from") == "git"
    stack = release_tag(stack_source.get("ref")) if git_stack else None
    override = f"or set WORKBAY_ALLOW_DOWNGRADE=1 to reinstall {pin_ref} deliberately."
    if front and front == system and release_tag(front) == highest and (stack is None or highest >= stack):
        remedy = (
            f"the runtime is one release ({front}): run `workbay update --target .` in {target_arg} "
            f"to advance the recorded gitonly_closure_ref to {front}, then re-run update.sh; {override}"
        )
    else:
        remedy = (
            "the runtime is mixed (workbay and workbay-system must share its highest release, not below the "
            "ledger stack_source), so `workbay update` cannot record it: first reinstall the owning CLI closure "
            "at one chosen release (scripts/install-workbay-cli.sh, docs/CONSUMER.md), then refresh the overlay "
            f"with `workbay update --target .` in {target_arg}; {override}"
        )
    refuse(
        "runtime_downgrade",
        f"the owning runtime has a newer release installed ({listing}) than the recorded "
        f"gitonly_closure_ref {pin_ref}; reinstalling it would silently downgrade the runtime",
        remedy=remedy,
    )


# --- runtime locks --------------------------------------------------------------
def lock_failure(detail, code="runtime_lock"):
    print(f"workbay-update: ERROR: {code}: {detail}; nothing was changed", file=sys.stderr)
    raise SystemExit(1)


def open_private_lock(directory, name, *, private_dir):
    """This user's private regular lock file ``directory/name``; never a followed symlink.

    Returns ``(fd, dir_fd)``; ``dir_fd`` pins the directory for the inode
    parity check after the lock is taken.
    """
    try:
        dir_fd = os.open(directory, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    except OSError as exc:
        lock_failure(f"cannot open the lock directory {directory}: {exc.strerror}")
    try:
        if private_dir:
            info = os.fstat(dir_fd)
            if info.st_uid != os.getuid() or stat.S_IMODE(info.st_mode) & 0o022:
                lock_failure(f"the lock directory {directory} is not a private directory owned by this user")
        try:
            fd = os.open(name, os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW | os.O_NONBLOCK, 0o600, dir_fd=dir_fd)
        except OSError as exc:
            lock_failure(f"cannot open {directory / name}: {exc.strerror}")
        info = os.fstat(fd)
        if not stat.S_ISREG(info.st_mode) or info.st_uid != os.getuid() or stat.S_IMODE(info.st_mode) & 0o077:
            os.close(fd)
            lock_failure(f"{directory / name} is not a private regular file owned by this user")
        return fd, dir_fd
    except BaseException:
        os.close(dir_fd)
        raise


def acquire_update_locks(uv_tools_lock_root):
    """Take update locks in one global order before reading receipts.

    1. tools outer (when uv is available): keyed on the canonical uv tools
       root, so updates launched from different owning prefixes serialize.
    2. runtime outer: keyed on the canonical runtime prefix under the passwd home
       directory, so every process of this user agrees on it whatever its
       HOME, XDG_STATE_HOME or TMPDIR.
    3. prefix: inside the runtime prefix itself.
    4. legacy: the earlier updater's per-runtime lock, so an older update.sh
       and this one exclude each other during a rollout.
    One bounded wait covers the whole sequence. Both outer locks can record
    the running adapter so an interrupted update still excludes other writers.
    """
    home = Path(pwd.getpwuid(os.getuid()).pw_dir)
    outer_dir = home / ".local" / "state" / "workbay" / "update-locks"
    try:
        outer_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
    except OSError as exc:
        lock_failure(f"cannot create the lock directory {outer_dir}: {exc.strerror}")
    prefix_key = hashlib.sha256(str(resolved_prefix).encode()).hexdigest()
    legacy_key = hashlib.sha256(os.path.realpath(runtime).encode()).hexdigest()[:16]
    outer_locks = [(outer_dir, f"{prefix_key}.lock", True)]
    if uv_tools_lock_root is not None:
        tools_key = hashlib.sha256(f"uv-tools:{uv_tools_lock_root}".encode()).hexdigest()
        outer_locks.insert(0, (outer_dir, f"{tools_key}.lock", True))
    plan = (
        *outer_locks,
        (resolved_prefix, ".workbay-update.lock", False),
        (Path(tempfile.gettempdir()), f"workbay-update-{os.getuid()}-{legacy_key}.lock", False),
    )
    deadline = time.monotonic() + LOCK_WAIT_SECONDS
    waiting = False
    held = []
    try:
        for directory, name, private_dir in plan:
            fd, dir_fd = open_private_lock(directory, name, private_dir=private_dir)
            held.append(fd)
            try:
                while True:
                    try:
                        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                        break
                    except BlockingIOError:
                        if time.monotonic() >= deadline:
                            lock_failure(f"another update still holds {directory / name} "
                                         f"after {LOCK_WAIT_SECONDS}s")
                        if not waiting:
                            print(f"workbay-update: waiting for another update holding {directory / name}", flush=True)
                            waiting = True
                        time.sleep(0.2)
                # The locked descriptor must still be the file at that name.
                try:
                    current = os.stat(name, dir_fd=dir_fd, follow_symlinks=False)
                except OSError:
                    current = None
                locked = os.fstat(fd)
                if current is None or (current.st_dev, current.st_ino) != (locked.st_dev, locked.st_ino):
                    lock_failure(f"{directory / name} was replaced while this update waited for it")
            finally:
                os.close(dir_fd)
        return held, held[:len(outer_locks)]
    except BaseException:
        for fd in held:
            os.close(fd)
        raise


def write_adapter_record(fd, pid):
    """Record (or clear) the running adapter in the outer lock file, durably."""
    payload = b"" if pid is None else json.dumps({"pid": pid, "prefix": str(resolved_prefix)}).encode()
    os.ftruncate(fd, 0)
    if payload and os.pwrite(fd, payload, 0) != len(payload):
        raise OSError("incomplete adapter PID record")
    os.fsync(fd)


def adapter_alive(pid):
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True  # the pid now belongs to another principal: fail closed
    try:  # an exited adapter its new parent has not reaped yet (Linux)
        with open(f"/proc/{pid}/stat", "rb") as proc_stat:
            data = proc_stat.read()
        return data[data.rindex(b")") + 2 :][:1] != b"Z"
    except (OSError, ValueError):
        return True


def clear_stale_adapter_record(fd):
    """Refuse while an interrupted update's adapter still runs; clear its record once it exited.

    A supervisor killed mid-mutation releases its locks, but its adapter (in
    its own session) may still be installing into this runtime.
    """
    raw = os.pread(fd, 4096, 0)
    if not raw.strip():
        return
    try:
        record = json.loads(raw)
        pid = record["pid"]
        if not isinstance(pid, int) or isinstance(pid, bool) or pid <= 0:
            raise ValueError(pid)
    except (ValueError, KeyError, TypeError):
        lock_failure("the update lock holds an unreadable adapter record; remove its content once no "
                     f"update of {resolved_prefix} is running")
    if adapter_alive(pid):
        lock_failure(
            f"the install adapter (pid {pid}) of an interrupted update of {record.get('prefix')} is still "
            "running; re-run update.sh once it has exited",
            code="runtime_lock[active_adapter_still_running]",
        )
    write_adapter_record(fd, None)


# --- bounded, write-only adapter capture -----------------------------------------
def drain_adapter_output(proc, *, timeout=None):
    """Drain an adapter's write-only pipes and return ``(status, stdout, stderr)``.

    The child holds only the pipes' write ends, so it can never read back what
    was written before. At most CAPTURE_LIMIT trailing bytes per stream are kept
    in memory; the excess is drained and discarded (nothing is spooled to
    disk). Once the direct child exits, the pipes get one bounded drain and are
    closed, so a detached descendant still holding them cannot stall the update.
    """
    streams = {proc.stdout.fileno(): [bytearray(), False], proc.stderr.fileno(): [bytearray(), False]}
    deadline = None if timeout is None else time.monotonic() + timeout
    drain_until = None
    with selectors.DefaultSelector() as selector:
        for pipe_fd in streams:
            os.set_blocking(pipe_fd, False)
            selector.register(pipe_fd, selectors.EVENT_READ)
        while True:
            now = time.monotonic()
            if drain_until is None and proc.poll() is not None:
                drain_until = now + EXIT_DRAIN_SECONDS
            if drain_until is not None and (now >= drain_until or not selector.get_map()):
                break
            if deadline is not None and now >= deadline:
                os.killpg(proc.pid, signal.SIGKILL)
                proc.wait()
                deadline = None
                continue
            if not selector.get_map():
                time.sleep(0.05)  # the child closed both pipes but still runs
                continue
            wait = 0.05 if drain_until is None else min(0.05, drain_until - now)
            for key, _ in selector.select(wait):
                try:
                    chunk = os.read(key.fd, 65536)
                except BlockingIOError:
                    continue
                if not chunk:
                    selector.unregister(key.fd)
                    continue
                kept = streams[key.fd]
                kept[0] += chunk
                if len(kept[0]) > CAPTURE_LIMIT:
                    del kept[0][: len(kept[0]) - CAPTURE_LIMIT]
                    kept[1] = True

    def text(kept):
        data, cut = bytes(kept[0]), kept[1]
        if cut:
            # Drop the partial first line, so no URL is split at the cut.
            data = data[data.find(b"\n") + 1 :] if b"\n" in data else b""
            data = f"[workbay-update: earlier output truncated to the last {CAPTURE_LIMIT} bytes]\n".encode() + data
        return data.decode("utf-8", "replace")

    out, err = (text(streams[fd]) for fd in streams)
    return proc.returncode, out, err


ADAPTER_START = """\
import os
import sys

fd = int(sys.argv[1])
go = os.read(fd, 1)
os.close(fd)
if go != b'g':
    raise SystemExit(125)
os.execvp(sys.argv[2], sys.argv[2:])
"""


def run_adapter(command, record_fds, *, capture=True, stdin=subprocess.DEVNULL):
    """Release an adapter only after publishing its PID in every outer lock."""
    proc = gate = stopped_by = None
    released = False
    records = ExitStack()

    def stop_startup(signum, _frame):
        # Defer unwinding until the launcher has a child handle. Closing the
        # writer also cancels a signal arriving just as the go byte is sent.
        nonlocal stopped_by
        stopped_by = signum
        if gate is not None:
            gate.close()

    try:
        with ExitStack() as handlers:
            for signum in (signal.SIGHUP, signal.SIGINT, signal.SIGTERM):
                previous = signal.signal(signum, stop_startup)
                handlers.callback(signal.signal, signum, previous)
            try:
                read_fd, write_fd = os.pipe()
                with os.fdopen(write_fd, "wb", buffering=0) as writer:
                    try:
                        proc = subprocess.Popen(
                            [sys.executable, "-I", "-S", "-c", ADAPTER_START, str(read_fd), *command],
                            stdin=stdin,
                            stdout=subprocess.PIPE if capture else None,
                            stderr=subprocess.PIPE if capture else None,
                            pass_fds=(read_fd,),
                            start_new_session=True,
                        )
                    finally:
                        os.close(read_fd)
                    gate = writer
                    for fd in record_fds:
                        if stopped_by is not None:
                            break
                        # A failed write may have already changed the file.
                        records.callback(write_adapter_record, fd, None)
                        write_adapter_record(fd, proc.pid)
                    if stopped_by is not None:
                        raise SystemExit(128 + stopped_by)
                    if writer.write(b"g") != 1:
                        raise OSError("cannot release adapter startup barrier")
                    released = True
            except BaseException:
                # The writer is closed. Reap the trampoline before clearing the
                # records, even if it hasn't had a chance to observe EOF yet.
                if proc is not None and not released:
                    proc.kill()
                    proc.wait()
                if stopped_by is not None:
                    raise SystemExit(128 + stopped_by) from None
                raise
        if stopped_by is not None:
            raise SystemExit(128 + stopped_by)
        if capture:
            return drain_adapter_output(proc)
        return proc.wait(), "", ""
    finally:
        if proc is not None:
            if capture:
                proc.stdout.close()
                proc.stderr.close()
            # A released adapter can outlive the supervisor. Its durable
            # records exclude the next updater until the adapter has exited.
            if proc.poll() is not None:
                records.close()


def verify_pipx_destination(owner):
    """The venv pipx would mutate for ``owner`` is the locked runtime itself, not an alias.

    Runs only after every local check passed, so a refused request never
    invokes pipx.
    """
    try:
        with subprocess.Popen(
            ["pipx", "environment", "--value", "PIPX_LOCAL_VENVS"],
            stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.PIPE, start_new_session=True,
        ) as proc:
            status, out, _ = drain_adapter_output(proc, timeout=PIPX_PROBE_SECONDS)
    except OSError as exc:
        status, out = None, str(exc)
    remedy = (f"reinstall the WorkBay CLI with pipx so its {owner} venv is the real directory that owns "
              f"{console} (scripts/install-workbay-cli.sh, docs/CONSUMER.md), then re-run update.sh.")
    lines = out.strip().splitlines()
    if status != 0 or not lines or not Path(lines[-1].strip()).is_absolute():
        refuse("pipx_destination", "`pipx environment --value PIPX_LOCAL_VENVS` did not name a venvs directory",
               remedy=remedy)
    destination = Path(lines[-1].strip()) / owner
    try:
        entry = os.lstat(destination)
    except OSError as exc:
        refuse("pipx_destination", f"pipx has no venv for {owner} at {destination} ({exc.strerror})", remedy=remedy)
    if stat.S_ISLNK(entry.st_mode):
        refuse("pipx_destination", f"the pipx venv {destination} is a symlink; pipx would mutate whatever it "
               f"points at, not the locked runtime {resolved_prefix}", remedy=remedy)
    if destination.resolve() != resolved_prefix:
        refuse("pipx_destination", f"pipx would mutate {destination}, not the locked runtime {resolved_prefix}",
               remedy=remedy)


# Check the just-installed metadata in a fresh instance of the owning Python.
VERIFY_STACK_PINS = r"""
import importlib.metadata as metadata
import re
import sys

stack_dist = sys.argv[1]
pin_re = re.compile(r"^\s*([A-Za-z0-9._-]+)\s*==\s*([^\s;]+)\s*$")

try:
    stack_version = metadata.version(stack_dist)
except metadata.PackageNotFoundError:
    raise SystemExit(
        f"{stack_dist} did not install into this runtime; adapter mismatch"
    )

pins = []
for requirement in metadata.requires(stack_dist) or []:
    match = pin_re.match(requirement)
    if match:
        pins.append(match.groups())

if not pins:
    raise SystemExit(f"{stack_dist} metadata has no exact member pins")

errors = []
for distribution, expected in pins:
    try:
        installed = metadata.version(distribution)
    except metadata.PackageNotFoundError:
        errors.append(f"{distribution} not installed (requires =={expected})")
        continue
    if installed != expected:
        errors.append(f"{distribution} installed {installed} != required {expected}")

if errors:
    raise SystemExit(
        "stack member verification failed:\n  " + "\n  ".join(errors)
    )

print(
    f"workbay-update: verified {stack_dist}=={stack_version} "
    f"with {len(pins)} pinned member(s)"
)
"""


def refresh_overlay(record_fds, downgrade_accepted):
    # Re-read the tracked manifest for the overlay dispatch, including the
    # refusal if a separate writer changed the source to a worktree.
    source_kind = json.loads(Path(manifest_path).read_text()).get("source_kind") or "git_overlay"
    command = [console, "update", "--target", target_arg]
    if source_kind == "package":
        if downgrade_accepted:
            command[:0] = ["env", "WORKBAY_UPDATE_ALLOW_DOWNGRADE=1"]
    elif source_kind == "worktree":
        print("workbay-update: ERROR: source_kind changed to worktree during the update; re-run update.sh",
              file=sys.stderr)
        raise SystemExit(1)
    elif requested_ref:
        command.extend(["--remote-ref", requested_ref])
    else:
        print("workbay-update: this overlay is git_overlay-sourced; pass REMOTE_REF=<tag> to update it,")
        print("workbay-update: or migrate to the package source (recommended):")
        print(f"workbay-update:     workbay-bootstrap install --source package --target {target_arg}")
        raise SystemExit(USAGE_STATUS)
    print("workbay-update: + " + " ".join(command), flush=True)
    if not dry_run:
        # The overlay takes only its consumer's locks. It can run uv tool
        # install, so the updater's shared tools lock stays held until it exits.
        status, _, _ = run_adapter(command, record_fds, capture=False, stdin=OVERLAY_STDIN_FD)
        if status:
            raise SystemExit(128 - status if status < 0 else status)


lock_fds, record_fds = [], []
try:
    try:
        pipx_owned = "/pipx/venvs/" in console or "/pipx/venvs/" in runtime
        uv_on_path = shutil.which("uv") is not None
        uv_available = uv_on_path and not pipx_owned
        tools_root = _fallback_uv_tools_root().resolve()
        # The overlay can install the first uv tool even when the runtime uses
        # pipx or there is no existing tool to refresh in step 2.
        uv_tools_lock_root = tools_root if uv_on_path else None
        if uv_on_path:
            # The overlay changes cwd before invoking uv. Pin all children to the locked root.
            os.environ["UV_TOOL_DIR"] = str(tools_root)
        tool_packages = (*GITONLY_MCP_PACKAGES, GITONLY_FRONT_DOOR)
        if not dry_run:
            lock_fds, record_fds = acquire_update_locks(uv_tools_lock_root)
            for record_fd in record_fds:
                clear_stale_adapter_record(record_fd)

        uv_owner = None
        if uv_available and resolved_prefix.parent == uv_tools_lock_root:
            uv_owner = resolved_prefix.name
        sync_uv_tools = uv_available and (
            uv_owner is not None or any((tools_root / name).is_dir() for name in tool_packages)
        )

        manifest = read_ledger()
        if not isinstance(manifest, dict) or manifest.get("schema_version") != SCHEMA_VERSION:
            refuse("invalid_manifest", "unsupported manifest schema; re-run workbay-bootstrap install to regenerate it")
        if "stack_source" in manifest:
            validate_stack_source(manifest["stack_source"])
        source_kind = manifest.get("source_kind") or "git_overlay"
        target = Path(target_arg).resolve()
        if source_kind not in {"package", "worktree", "git_overlay"}:
            refuse("invalid_manifest", f"unrecognized source_kind={source_kind!r}")
        if source_kind == "git_overlay" and not requested_ref:
            refuse("remote_ref_required", "this overlay is git_overlay-sourced; pass REMOTE_REF=<tag> to update it",
                   USAGE_STATUS)
        if source_kind != "git_overlay" and requested_ref:
            refuse("remote_ref_invalid", f"REMOTE_REF is invalid for source_kind={source_kind}; replace the pin "
                   "with install --remote-url/--remote-ref instead", USAGE_STATUS)

        # Every local availability check precedes the source resolution (a URL
        # resolver may read the managed clone) and the FastMCP pin resolution
        # below, which may clone the recorded ref.
        pipx_owner = None
        if pipx_owned:
            if not shutil.which("pipx"):
                refuse("adapter_unavailable", "the runtime is pipx-owned but pipx is not on PATH")
            # PEP 503 name: pipx addresses (and names) its venvs by it.
            owner_dir = Path(runtime if "/pipx/venvs/" in runtime else console).parent.parent.name
            pipx_owner = re.sub(r"[-_.]+", "-", owner_dir).lower()
            adapter = "pipx inject"
        elif uv_available:
            adapter = "uv pip (runtime-pinned)"
        else:
            adapter = "python -m pip (runtime-pinned)"

        downgrade_accepted = False
        if source_kind == "worktree":
            refuse_editable(f"the worktree source {target}", target)
        elif source_kind == "git_overlay":
            # install resolves a missing URL (managed clone origin, manifest,
            # bootstrap default) before writing the overlay; resolve it the same way.
            specs = git_specs(_resolve_git_overlay_remote_url(target, manifest.get("remote_url")), requested_ref)
        else:
            # A locally decidable refusal precedes the URL resolution, which
            # may read the managed clone.
            downgrade_accepted = refuse_runtime_downgrade(manifest, _persisted_gitonly_closure_pin(manifest)[1])
            pin = ledger_pin(manifest, target)
            specs = git_specs(*pin) if pin else owning_receipt_specs()
        if not specs["workbay-bootstrap"].startswith(("git+", "workbay-bootstrap @ ")):
            validate_paths(specs)

        if dry_run:
            # A preview never clones: the declared FastMCP pin comes from the
            # native resolver's local sources only (a local member checkout, the
            # installed handoff metadata), else install resolves it from the ref.
            import workbay_bootstrap.gitonly_closure as closure
            from workbay_bootstrap._declared_fastmcp import resolve_declared_fastmcp_requirement

            def preview_fastmcp_requirement(member_specs=None):
                specs = member_specs or {}
                local = {name: spec for name, spec in specs.items()
                         if not spec.removeprefix(f"{name} @ ").startswith("git+")}
                pin = resolve_declared_fastmcp_requirement(local)
                if len(local) != len(specs):
                    detail = "uses an unverified FastMCP pin" if pin else "defers FastMCP pin resolution"
                    print(f"workbay-update: note: dry-run preview {detail} (target ref not cloned)", flush=True)
                return pin or "<fastmcp pin resolved at install time>"

            closure._require_declared_fastmcp_requirement = preview_fastmcp_requirement

        # The native installer owns the closure argv and the declared FastMCP pin;
        # reuse its --with/--from requirements for this runtime's adapter.
        capability = GITONLY_EMBEDDINGS_CAPABILITY
        verified = _gitonly_tool_embeddings_mode(target, "unspecified", uv_tools_root=tools_root) == "verified"
        member_extras = {capability.package: capability.extras} if verified else {}
        argv = build_uv_tool_install_argv(
            package=GITONLY_FRONT_DOOR, from_spec=specs[GITONLY_FRONT_DOOR],
            member_specs=specs, member_extras=member_extras,
        )
        requirements = [argv[i + 1] for i, value in enumerate(argv) if value in {"--with", "--from"}]
        requirements.append(specs[GITONLY_BRIDGE_MEMBER])

        commands = []
        if pipx_owner is not None:
            # pipx inject installs each spec in its own pip call, in sorted order,
            # so the front door's `==` member pins would be resolved by name before
            # those members are reinstalled. Install the whole closure (an owner
            # extra included, so its dependencies resolve) in ONE resolution first;
            # the pipx commands below then only record already-satisfied packages.
            commands.append(["pipx", "runpip", pipx_owner, "install", "--upgrade", *requirements])
            if pipx_owner in specs:
                # The venv's main package is itself a member: an inject would also
                # record it as injected, so reinstall it as the main package.
                # --no-deps: its dependencies come from the resolution above,
                # never from resolving their names.
                owner_spec = _requirement_with_extras(pipx_owner, specs[pipx_owner], member_extras.get(pipx_owner, ()))
                requirements.remove(owner_spec)
                commands.append(["pipx", "install", "--force", "--pip-args=--no-deps", owner_spec])
            # --force: pipx skips a package it already tracks, so without it the
            # anchor could keep its previous build instead of the recorded source.
            commands.append(["pipx", "inject", "--force", "--include-apps", pipx_owner, *requirements,
                             "--pip-args=--upgrade"])
        elif uv_available:
            if uv_owner in tool_packages:
                adapter = "uv tool (runtime-pinned)"
            else:
                commands.append(["uv", "pip", "install", "--no-sources", "--python", runtime, "--upgrade", *requirements])
            if sync_uv_tools:
                # uv pip leaves uv-receipt.toml untouched. Refresh the tools as
                # tools, keeping the owning prefix and its lock in place by
                # using --upgrade without --force.
                for package in sorted(tool_packages, key=lambda name: name == uv_owner):
                    tool_argv = build_uv_tool_install_argv(
                        package=package, from_spec=specs[package], member_specs=specs, force=False,
                        package_extras=member_extras.get(package, ()), member_extras=member_extras,
                        fastmcp_requirement=requirements[0],
                    )
                    if package == uv_owner:
                        # The owning runtime still needs the entire closure for
                        # pin verification and overlay refresh.
                        tool_argv[2:2] = ["--python", sys._base_executable]
                        for member in (GITONLY_FRONT_DOOR, GITONLY_BRIDGE_MEMBER):
                            if specs[member] not in tool_argv:
                                tool_argv[2:2] = ["--with", specs[member]]
                    tool_argv.insert(2, "--upgrade")
                    commands.append(["uv", *tool_argv])
        else:
            commands.append([runtime, "-P", "-m", "pip", "install", "--upgrade", *requirements])
    except (OSError, ValueError, KeyError, TypeError, AttributeError, RuntimeError, zipfile.BadZipFile) as exc:
        refuse("invalid_source", str(exc))

    if pipx_owner is not None:
        # Last, after every local check: a refused request never runs pipx.
        verify_pipx_destination(pipx_owner)

    print(f"workbay-update: adapter: {adapter}", flush=True)
    for applied, command in enumerate(commands):
        print("workbay-update: + " + shlex.join(scrub_git_spec_userinfo(arg) for arg in command), flush=True)
        if dry_run:
            continue
        try:
            status, out, err = run_adapter(command, record_fds)
        except OSError as exc:
            print(scrub_git_spec_userinfo(f"workbay-update: ERROR: cannot run {command[0]}: {exc}"), file=sys.stderr)
            raise SystemExit(1)
        # The adapter's own output, scrubbed: a credentialed source URL echoed
        # by pip or git never reaches the terminal.
        sys.stdout.write(scrub_git_spec_userinfo(out))
        sys.stdout.flush()
        sys.stderr.write(scrub_git_spec_userinfo(err))
        sys.stderr.flush()
        if status:
            # The adapter's own status (uv exits 2 on install errors) would
            # collide with the REMOTE_REF usage status, so report it and exit 4.
            message = f"adapter_failed: {command[0]} exited with status {status}; the overlay was not updated"
            if command[:2] == ["pipx", "install"]:
                # pipx removes the owner venv when its install fails, so a re-run
                # needs the owner reinstalled before either console can be resolved.
                message += (f"; pipx removes the {pipx_owner} venv when its install fails: reinstall the "
                            "closure (docs/CONSUMER.md), then re-run update.sh")
            elif applied:
                message += f"; {applied} earlier step(s) already applied: re-run update.sh to converge"
            print(f"workbay-update: ERROR: {message}", file=sys.stderr)
            raise SystemExit(ADAPTER_STATUS)

    if not dry_run:
        status = subprocess.run([runtime, "-P", "-", GITONLY_FRONT_DOOR], input=VERIFY_STACK_PINS, text=True).returncode
        if status:
            raise SystemExit(128 - status if status < 0 else status)
    refresh_overlay(record_fds, downgrade_accepted)
finally:
    for lock_fd in reversed(lock_fds):
        fcntl.flock(lock_fd, fcntl.LOCK_UN)
        os.close(lock_fd)
PY

# --- 4 + 5. doctor, then the version table ---------------------------------
DOCTOR_STATUS=0
run "$CLI_BIN" doctor --target "$TARGET" || DOCTOR_STATUS=$?

"$RUNTIME_PY" -P -c "
import importlib.metadata as metadata
import json
import sys

manifest = json.load(open(sys.argv[1]))
rows = [('workbay-system', manifest.get('package_version'))]
if manifest.get('stack_distribution'):
    rows.append((manifest['stack_distribution'], manifest.get('stack_version')))
    rows.extend(sorted((manifest.get('stack_members') or {}).items()))
print('workbay-update: stack versions (installed / manifest):')
seen = set()
for dist, recorded in rows:
    if dist in seen:
        continue
    seen.add(dist)
    try:
        installed = metadata.version(dist)
    except metadata.PackageNotFoundError:
        installed = 'NOT INSTALLED'
    marker = '' if installed == (recorded or installed) else '  <-- drift'
    print(f'  {dist:32} {installed:12} / {recorded or \"-\"}{marker}')
" "$MANIFEST" || log "version table unavailable (manifest unreadable)"
# ^ informational only — must not let set -e preempt the doctor exit code.

exit "$DOCTOR_STATUS"
