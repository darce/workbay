#!/usr/bin/env bash
# Remote test-gate offload (isolation-hardened; see docs/runbooks/remote-gate-provisioning.md).
#
# Pushes the current HEAD to a dedicated companion clone on a remote host and
# runs the requested make gate targets there as an UNPRIVILEGED, resource-capped
# user. Output contract for log consumers: one `=== <target> ===` header, then
# `EXIT=<code> (<target>)` per target, then a final `DONE-ALL`; local exit is
# nonzero if any target failed, 75 if the clone lock is busy, 74 if host-memory
# admission deferred the run, 69 if opted-in UI tests lack the capability.
# Only committed state is gated: HEAD is what runs remotely.
#
# Usage:
#   scripts/remote_gate.sh bootstrap            # one-time clone provisioning
#   scripts/remote_gate.sh doctor               # read-only host readiness probe
#   scripts/remote_gate.sh run [target ...]     # push HEAD + run gate targets
#   scripts/remote_gate.sh run lean-check       # Lean 4 proof gate (see below)
#
# Targets are make targets, except `lean-check`, which this script runs itself:
# a `lake build` of formal/lean/WorkBayHolds, a zero-sorry/admit scan of its
# modules, then the Lean differential pytest. It needs elan's Lean/Lake on the
# host under ~/.elan/bin (scripts/vm/provision_vm_lean4.sh); every remote target
# gets that directory on PATH. A missing `lake` fails the stage (exit 2).
#
# Config — env > file (no baked-in host; unset host is a hard error):
#   0. HOST is REQUIRED — set it (no default; see resolution below). Other
#      knobs default (dir src/<repo-slug>, workdir ., targets below).
#   2. .workbay/remote-gate.env at the repo root: REMOTE_GATE_HOST,
#      REMOTE_GATE_DIR, REMOTE_GATE_WORKDIR, REMOTE_GATE_TARGETS,
#      REMOTE_GATE_ENV ("KEY=VALUE ..." injected into the remote run env),
#      REMOTE_GATE_UI_TESTS (0|1 opt-in for Playwright headless Chromium)
#   3. WORKBAY_REMOTE_GATE_{HOST,DIR,WORKDIR,TARGETS,ENV,NICE,MEMORY_MAX,
#      CPU_QUOTA,UI_TESTS} + PYTEST_WORKERS env vars (captured before the file
#      is parsed, so env always wins). The file is never sourced.
#
# The remote user is expected to be a no-sudo, no-service-groups account whose
# user slice is capped (Phase 1 of the runbook); each run additionally wraps
# itself in a systemd-run scope with its own MemoryMax/CPUQuota.
# shellcheck disable=SC2016,SC1003  # single-quoted remote command strings:
# non-expansion is deliberate — those $vars must expand on the REMOTE side.
set -euo pipefail

# Resolve the MAIN checkout root (parent of the git-common-dir), not the linked
# worktree's toplevel — the config file and clone slug must be identical whether
# invoked from the main checkout or a linked session worktree, and `.workbay/`
# is gitignored so it only ever exists in the main checkout.
repo_root="$(dirname "$(git rev-parse --path-format=absolute --git-common-dir)")"
repo_slug="$(basename "$repo_root")"

# Layer 3 capture FIRST: caller env is snapshotted before the file is parsed
# so documented env-over-file precedence cannot invert.
_env_host="${WORKBAY_REMOTE_GATE_HOST:-}"
_env_dir="${WORKBAY_REMOTE_GATE_DIR:-}"
_env_workdir="${WORKBAY_REMOTE_GATE_WORKDIR:-}"
_env_targets="${WORKBAY_REMOTE_GATE_TARGETS:-}"
_env_extra="${WORKBAY_REMOTE_GATE_ENV:-}"
_env_ui_tests="${WORKBAY_REMOTE_GATE_UI_TESTS:-}"
_env_nice="${WORKBAY_REMOTE_GATE_NICE:-}"
_env_workers="${PYTEST_WORKERS:-}"
_env_memmax="${WORKBAY_REMOTE_GATE_MEMORY_MAX:-}"
_env_cpuquota="${WORKBAY_REMOTE_GATE_CPU_QUOTA:-}"

# Literal KEY=VALUE reader for .workbay/remote-gate.env. Never source/execute
# the file (SECD-02). Optional export, single/double-quoted or bare literals,
# # comments, blank lines. No expansion, command substitution, or continuation.
_remote_gate_env_unquote() {
    local raw inner
    raw=$1
    case "$raw" in
        \'*\')
            inner=${raw#\'}
            inner=${inner%\'}
            case "$inner" in *\'*) return 1 ;; esac
            printf '%s' "$inner"
            return 0
            ;;
        \"*\")
            inner=${raw#\"}
            inner=${inner%\"}
            case "$inner" in
                *\$*|*\`*|*\\*) return 1 ;;
            esac
            printf '%s' "$inner"
            return 0
            ;;
        *)
            case "$raw" in
                *[!A-Za-z0-9@._:/-]*) return 1 ;;
            esac
            printf '%s' "$raw"
            return 0
            ;;
    esac
}

_remote_gate_env_load() {
    local file allow line trim key raw val
    file=$1
    shift
    allow=" $* "
    [ -f "$file" ] || return 0
    while IFS= read -r line || [ -n "$line" ]; do
        line=${line%$'\r'}
        trim=$line
        while true; do
            case "$trim" in
                ' '*) trim=${trim# } ;;
                $'\t'*) trim=${trim#$'\t'} ;;
                *) break ;;
            esac
        done
        case "$trim" in
            ''|'#'*) continue ;;
        esac
        case "$trim" in
            export\ *|export$'\t'*)
                trim=${trim#export}
                while true; do
                    case "$trim" in
                        ' '*) trim=${trim# } ;;
                        $'\t'*) trim=${trim#$'\t'} ;;
                        *) break ;;
                    esac
                done
                ;;
        esac
        case "$trim" in
            *=*) ;;
            *) continue ;;
        esac
        key=${trim%%=*}
        raw=${trim#*=}
        case "$key" in
            [A-Za-z_]*) ;;
            *) continue ;;
        esac
        case "$key" in
            *[!A-Za-z0-9_]*) continue ;;
        esac
        case "$allow" in
            *" $key "*) ;;
            *) continue ;;
        esac
        val=$(_remote_gate_env_unquote "$raw") || continue
        printf -v "$key" '%s' "$val"
    done < "$file"
}

# Layer 2: per-repo config file parsed as data (allowlisted keys only).
REMOTE_GATE_HOST="" REMOTE_GATE_DIR="" REMOTE_GATE_WORKDIR="" REMOTE_GATE_TARGETS="" REMOTE_GATE_ENV="" REMOTE_GATE_UI_TESTS=""
config_file="$repo_root/.workbay/remote-gate.env"
_remote_gate_env_load "$config_file" \
    REMOTE_GATE_HOST REMOTE_GATE_DIR REMOTE_GATE_WORKDIR \
    REMOTE_GATE_TARGETS REMOTE_GATE_ENV REMOTE_GATE_UI_TESTS PYTEST_WORKERS

# Resolution: captured env > file. There is deliberately NO baked-in default
# host — a private tailnet address must never ship inside a would-be-distributed
# tool, and a fallback host is fail-open (an unconfigured caller would push HEAD
# to whatever address the default named). Unset => hard error, no fallback.
REMOTE_HOST="${_env_host:-${REMOTE_GATE_HOST:-}}"
if [ -z "$REMOTE_HOST" ]; then
    echo "remote-gate: host not configured — set WORKBAY_REMOTE_GATE_HOST or" \
         "REMOTE_GATE_HOST in .workbay/remote-gate.env (e.g. gate@<your-host>)" >&2
    exit 78
fi
REMOTE_DIR="${_env_dir:-${REMOTE_GATE_DIR:-src/${repo_slug}}}"
WORKDIR="${_env_workdir:-${REMOTE_GATE_WORKDIR:-.}}"
GATE_TARGETS="${_env_targets:-${REMOTE_GATE_TARGETS:-}}"
GATE_EXTRA_ENV="${_env_extra:-${REMOTE_GATE_ENV:-}}"
GATE_UI_TESTS="${_env_ui_tests:-${REMOTE_GATE_UI_TESTS:-0}}"
NICENESS="${_env_nice:-10}"
WORKERS="${_env_workers:-${PYTEST_WORKERS:-3}}"
# Default = remote-stage targets from the ONE authored manifest
# (scripts/gate_manifest.txt, canon v0.26.2 [REF-45]); no third copy here.
DEFAULT_TARGETS=()
if [ -f "$(dirname "$0")/gate_manifest.txt" ]; then
  while read -r _t _s; do
    case "$_t" in ''|'#'*) continue ;; esac
    if [ -n "$_s" ]; then case " $_s " in *" remote "*) ;; *) continue ;; esac; fi
    DEFAULT_TARGETS+=("$_t")
  done < "$(dirname "$0")/gate_manifest.txt"
fi
if [ ${#DEFAULT_TARGETS[@]} -eq 0 ]; then
  echo "remote_gate: gate_manifest.txt missing or has no remote targets — refusing to invent a gate list [REF-45]" >&2; exit 2
fi
# Bootstrap stamps this sentinel; run refuses without it so checkout/clean can
# never fire in a directory this script does not own.
CLONE_SENTINEL=".remote-gate-clone"
# Per-run scope caps (inside the outer user-slice fence from the runbook).
RUN_MEMORY_MAX="${_env_memmax:-6G}"
RUN_CPU_QUOTA="${_env_cpuquota:-200%}"

die() { echo "remote_gate: $*" >&2; exit 2; }

# Warm-venv reuse, executed on the REMOTE inside the workdir [STOR-07][RES-08].
# The key is a SHA-256 over uv.lock, .python-version, uv.toml and every tracked
# pyproject.toml (path + content digest, C-sorted), the uv version and the venv's
# Python minor version. `uv sync` is skipped only when .venv/bin/python is
# executable and .remote-gate-venv-stamp holds exactly that key. Otherwise the
# stamp is removed BEFORE syncing (a failed or interrupted sync can never leave
# a matching stamp) and rewritten atomically (temp file + mv) after success.
# POSIX sh; held in a quoted heredoc so nothing expands locally (bash 3.2 safe:
# no heredoc inside $(...)). scripts/tests/test_remote_gate_cache.py extracts
# and runs this block verbatim.
REMOTE_VENV_SYNC=''
IFS= read -r -d '' REMOTE_VENV_SYNC <<'REMOTE_VENV_SYNC_END' || true
        rg_uv="$HOME/.local/bin/uv"
        rg_stamp_file=.remote-gate-venv-stamp
        rg_sha256() {
            if command -v sha256sum >/dev/null 2>&1; then sha256sum | cut -d' ' -f1
            else shasum -a 256 | cut -d' ' -f1; fi
        }
        rg_inputs_digest() {
            rg_tracked=$(git ls-files -- pyproject.toml '*/pyproject.toml') || return 1
            {
                for rg_f in uv.lock .python-version uv.toml $rg_tracked; do
                    [ -f "$rg_f" ] || continue
                    printf '%s %s\n' "$rg_f" "$(rg_sha256 < "$rg_f")"
                done | LC_ALL=C sort
                printf 'uv %s\n' "$("$rg_uv" --version 2>/dev/null)"
            } | rg_sha256
        }
        rg_python_minor() {
            [ -x .venv/bin/python ] || return 1
            .venv/bin/python -c 'import sys; print("%d.%d" % sys.version_info[:2])' 2>/dev/null
        }
        rg_venv_ready() {
            [ -x .venv/bin/python ] || return 1
            if [ -f uv.lock ] && grep -q '^name = "pytest"$' uv.lock 2>/dev/null; then
                .venv/bin/python -c 'import pytest' >/dev/null 2>&1 || return 1
            fi
            return 0
        }
        rg_key() {
            printf 'remote-gate-venv@1\ninputs=%s\npython=%s\n' "$1" "$2" | rg_sha256
        }
        if [ -f pyproject.toml ]; then
            rg_inputs=$(rg_inputs_digest) || rg_inputs=''
            rg_want=''
            if [ -n "$rg_inputs" ] && rg_py=$(rg_python_minor) && [ -n "$rg_py" ]; then
                rg_want=$(rg_key "$rg_inputs" "$rg_py")
            fi
            rg_have=''
            [ -f "$rg_stamp_file" ] && rg_have=$(cat "$rg_stamp_file")
            if [ -n "$rg_want" ] && [ "$rg_have" = "$rg_want" ] && rg_venv_ready; then
                echo "remote-gate: warm venv hit ($(printf '%s' "$rg_want" | cut -c1-12)) — skipping uv sync"
            else
                rm -f "$rg_stamp_file"
                "$rg_uv" sync -q || { echo 'remote-gate: uv sync failed' >&2; exit 1; }
                if ! rg_venv_ready; then
                    echo 'remote-gate: venv not ready after uv sync — stamp not written' >&2
                    exit 1
                elif [ -n "$rg_inputs" ] && rg_py=$(rg_python_minor) && [ -n "$rg_py" ]; then
                    rg_want=$(rg_key "$rg_inputs" "$rg_py")
                    rg_tmp="$rg_stamp_file.tmp.$$"
                    if printf '%s\n' "$rg_want" > "$rg_tmp" && mv -f "$rg_tmp" "$rg_stamp_file"; then
                        echo "remote-gate: venv synced; stamp $(printf '%s' "$rg_want" | cut -c1-12)"
                    else
                        rm -f "$rg_tmp"
                        echo 'remote-gate: venv stamp not written — next run will sync again' >&2
                    fi
                else
                    echo 'remote-gate: venv key unavailable — stamp not written' >&2
                fi
            fi
        else
            echo 'remote-gate: no pyproject.toml in workdir — skipping uv sync'
        fi
REMOTE_VENV_SYNC_END
[ -n "$REMOTE_VENV_SYNC" ] || die "internal: remote venv sync snippet failed to load"

# `lean-check` stage, run on the REMOTE by `sh -c` from the workdir (the repo
# root by default) under the same runner, caps and env as a make target.
# Fails closed: a missing lake, a failed build, a sorry/admit or a failing
# differential test all give a nonzero exit. The remote command embeds this
# text in single quotes, so it must contain none (checked below).
REMOTE_LEAN_CHECK=''
IFS= read -r -d '' REMOTE_LEAN_CHECK <<'REMOTE_LEAN_CHECK_END' || true
set -u
lc_project=formal/lean/WorkBayHolds
lc_test=packages/mcp-workbay-orchestrator/tests/test_lean4_differential_holds.py
command -v lake >/dev/null 2>&1 || {
    echo "lean-check: lake not on PATH ($HOME/.elan/bin) - provision with scripts/vm/provision_vm_lean4.sh" >&2
    exit 2
}
[ -f "$lc_project/lakefile.toml" ] || { echo "lean-check: $lc_project/lakefile.toml missing (workdir $PWD)" >&2; exit 2; }
[ -x .venv/bin/pytest ] || { echo "lean-check: .venv/bin/pytest missing (workdir $PWD)" >&2; exit 2; }
echo "lean-check: $(lake --version)"
(cd "$lc_project" && lake build) || { echo "lean-check: lake build failed" >&2; exit 1; }
if grep -rnwE "sorry|admit" --include="*.lean" "$lc_project/WorkBayHolds"; then
    echo "lean-check: sorry/admit found in $lc_project (must be 0)" >&2
    exit 1
else
    lc_rc=$?
    [ "$lc_rc" -eq 1 ] || { echo "lean-check: sorry scan failed (grep rc=$lc_rc)" >&2; exit 2; }
fi
echo "lean-check: 0 sorry/admit in $lc_project"
.venv/bin/pytest -q "$lc_test"
REMOTE_LEAN_CHECK_END
[ -n "$REMOTE_LEAN_CHECK" ] || die "internal: remote lean-check snippet failed to load"
case "$REMOTE_LEAN_CHECK" in *"'"*) die "internal: remote lean-check snippet must not contain single quotes" ;; esac

# --- validation (everything below is interpolated into a remote shell) -------
case "$REMOTE_DIR" in
    ""|.|/*|*..*) die "invalid REMOTE_DIR '${REMOTE_DIR}' (empty/./absolute/.. rejected)" ;;
    *"$repo_slug") : ;;
    *) die "REMOTE_DIR '${REMOTE_DIR}' must end with the repo slug '${repo_slug}' (collision guard)" ;;
esac
case "$WORKDIR" in
    /*|*..*) die "invalid REMOTE_GATE_WORKDIR '${WORKDIR}' (absolute/.. rejected)" ;;
esac
case "$REMOTE_DIR" in
    *[!A-Za-z0-9/_.-]*) die "REMOTE_DIR contains characters outside [A-Za-z0-9/_.-]" ;;
esac
case "$WORKDIR" in
    *[!A-Za-z0-9/_.-]*) die "REMOTE_GATE_WORKDIR contains characters outside [A-Za-z0-9/_.-]" ;;
esac
case "$NICENESS" in *[!0-9]*|"") die "WORKBAY_REMOTE_GATE_NICE must be an integer" ;; esac
case "$WORKERS" in *[!0-9]*|"") die "PYTEST_WORKERS must be an integer" ;; esac
case "$RUN_MEMORY_MAX" in *[!0-9GMK]*|"") die "MEMORY_MAX must look like 6G/512M" ;; esac
case "$RUN_CPU_QUOTA" in *[!0-9%]*|"") die "CPU_QUOTA must look like 200%" ;; esac
case "$GATE_UI_TESTS" in
    0|1) : ;;
    *) die "REMOTE_GATE_UI_TESTS must be 0 or 1" ;;
esac

extra_env=()
# Word-split GATE_EXTRA_ENV without pathname expansion — an env value like
# `PATTERN=*` must stay literal, not glob against the cwd (shellcheck does not
# flag this). `set -f` is restored immediately after the split.
set -f
# deliberate unquoted split under noglob (tokens re-validated below)
# shellcheck disable=SC2206
_gate_env_tokens=($GATE_EXTRA_ENV)
set +f
for kv in ${_gate_env_tokens[@]+"${_gate_env_tokens[@]}"}; do
    case "$kv" in
    [A-Za-z_]*=*)
        case "$kv" in
        *'`'*|*'$('*|*';'*|*'&'*|*'|'*|*'<'*|*'>'*|*'\'*)
            die "REMOTE_GATE_ENV entry contains shell metacharacters: ${kv}" ;;
        esac
        extra_env+=("$kv")
        ;;
    *) die "REMOTE_GATE_ENV entries must be KEY=VALUE (got '${kv}')" ;;
    esac
done

# -n / StdinNull: ssh must not read the controlling TTY. A backgrounded gate
# (or any caller that loses the tty) otherwise stops on SIGTTIN and wedges
# forever (MAIN-REMOTEGATE-SIGTTIN-WEDGE-01). ConnectTimeout only bounds the
# TCP handshake — not the session.
SSH_OPTIONS=(-o BatchMode=yes -o ConnectTimeout=10
             -o ServerAliveInterval=30 -o ServerAliveCountMax=4)
SSH=(ssh -n "${SSH_OPTIONS[@]}" "$REMOTE_HOST")
# Wall-clock bound for the remote session when timeout(1) exists. 0 disables.
# macOS bash 3.2 hosts often lack timeout(1); -n still prevents the SIGTTIN wedge.
GATE_RUN_TIMEOUT_S="${WORKBAY_REMOTE_GATE_RUN_TIMEOUT_S:-7200}"
case "$GATE_RUN_TIMEOUT_S" in *[!0-9]*|"") GATE_RUN_TIMEOUT_S=7200 ;; esac
_ssh() {
    local -a ssh_command
    if [ "${1:-}" = "--stdin" ]; then
        shift
        ssh_command=(ssh "${SSH_OPTIONS[@]}" "$REMOTE_HOST")
    else
        ssh_command=("${SSH[@]}")
    fi
    # Avoid "$@" empty-array pitfalls under bash 3.2 set -u by requiring args.
    if [ "$GATE_RUN_TIMEOUT_S" -gt 0 ] 2>/dev/null && command -v timeout >/dev/null 2>&1; then
        timeout -k 30 "$GATE_RUN_TIMEOUT_S" "${ssh_command[@]}" "$@"
    else
        "${ssh_command[@]}" "$@"
    fi
}

_ui_test_missing_json() {
    printf '{"schema":"workbay.ui_test_capability.v1","status":"ui_test_capability_missing","browser":null,"browsers_path":null,"revisions":[],"node":null,"loopback_bind":false,"launch_rc":null,"detail":"%s"}\n' "$1"
}

cmd="${1:-run}"
[ "$#" -gt 0 ] && shift

case "$cmd" in
bootstrap)
    # uv is provisioned by the runbook's Phase 1 (pinned tarball, no curl|sh);
    # bootstrap only prepares the receive clone.
    _ssh 'set -e
        command -v git >/dev/null || { echo "bootstrap: git missing on host" >&2; exit 1; }
        [ -x "$HOME/.local/bin/uv" ] || { echo "bootstrap: uv missing — run runbook Phase 1 first" >&2; exit 1; }
        mkdir -p "$HOME"/'"$REMOTE_DIR"'
        cd "$HOME"/'"$REMOTE_DIR"' || exit 1
        [ "$PWD" != "$HOME" ] || { echo "bootstrap: refusing to init \$HOME as the clone" >&2; exit 1; }
        [ -d .git ] || git init -q
        git config receive.denyCurrentBranch ignore
        # Test suites create fixture repos and commit in them; a fresh gate
        # user has no git identity and every such commit would fail (DBG-05).
        git config --global user.email >/dev/null 2>&1 || git config --global user.email "gate@remote-gate.invalid"
        git config --global user.name  >/dev/null 2>&1 || git config --global user.name  "remote-gate"
        touch '"$CLONE_SENTINEL"'
        echo "bootstrap: ok — $(git --version), clone at $PWD"'
    ;;
doctor)
    probe_urls=()
    for kv in ${extra_env[@]+"${extra_env[@]}"}; do
        case "$kv" in *://*) probe_urls+=("${kv#*=}") ;; esac
    done
    _ssh 'set -e
        echo "user=$(id -un) groups=$(id -Gn)"
        echo "arch=$(uname -m) cores=$(nproc)"
        free -h | awk "NR==2{print \"mem_available=\" \$7}"
        df -h "$HOME" | awk "NR==2{print \"disk_free=\" \$4}"
        du -sh "$HOME/.cache/uv" 2>/dev/null || echo "uv_cache=none"
        if [ -x "$HOME/.local/bin/uv" ]; then "$HOME/.local/bin/uv" --version; else echo "uv: MISSING (runbook Phase 1)"; fi
        command -v make >/dev/null && make --version | head -1 || echo "make: MISSING (apt-get install make)"
        command -v systemd-run >/dev/null || echo "systemd-run: MISSING (per-run caps unavailable)"
        hostgov_found=""
        for cand in "$HOME/'"$REMOTE_DIR"'/'"$WORKDIR"'/.venv/bin/workbay-hostgov" "$HOME/.local/bin/workbay-hostgov" "$(command -v workbay-hostgov 2>/dev/null || true)"; do
            [ -n "$cand" ] && [ -x "$cand" ] && { hostgov_found="$cand"; break; }
        done
        if [ -n "$hostgov_found" ]; then
            echo "workbay-hostgov: present at $hostgov_found (memory admission active)"
        else
            echo "workbay-hostgov: MISSING (admission hook is a no-op; merge internal so uv sync installs it into the clone .venv)"
        fi
        if [ -f "$HOME"/'"$REMOTE_DIR"'/'"$CLONE_SENTINEL"' ]; then echo "clone: present"; else echo "clone: MISSING (run bootstrap)"; fi
        for url in '"${probe_urls[*]:-}"'; do
            hostport="${url#*://}"; hostport="${hostport#*@}"; hostport="${hostport%%/*}"
            host="${hostport%%:*}"; port="${hostport##*:}"
            case "$port" in ""|*[!0-9]*)
                echo "service ${host}: no explicit port in DSN — reachability probe skipped"
                continue ;;
            esac
            if nc -z -w3 "$host" "$port" 2>/dev/null; then echo "service ${host}:${port}: reachable"
            else echo "service ${host}:${port}: UNREACHABLE (tests depending on it may silently skip)"; fi
        done'
    ui_test_script="$repo_root/scripts/ui_test_capability.sh"
    if [ ! -f "$ui_test_script" ]; then
        echo "ui_test_capability: unknown (scripts/ui_test_capability.sh not found)"
    elif ui_test_json=$(_ssh --stdin 'bash -s -- probe' < "$ui_test_script"); then
        printf 'ui_test_capability: %s\n' "$ui_test_json"
    else
        ui_test_json=$(_ui_test_missing_json 'remote UI-test capability probe unavailable')
        printf 'ui_test_capability: %s\n' "$ui_test_json"
    fi
    ;;
run)
    targets=("$@")
    if [ "${#targets[@]}" -eq 0 ] && [ -n "$GATE_TARGETS" ]; then
        read -r -a targets <<< "$GATE_TARGETS"
    fi
    [ "${#targets[@]}" -gt 0 ] || targets=("${DEFAULT_TARGETS[@]}")
    for t in "${targets[@]}"; do
        case "$t" in
        *[!A-Za-z0-9_.-]*) die "refusing target with unsafe characters: ${t}" ;;
        esac
    done
    if [ "$GATE_UI_TESTS" = 1 ]; then
        ui_test_script="$repo_root/scripts/ui_test_capability.sh"
        ui_test_json=''
        ui_test_status=''
        ui_test_probe_rc=0
        if [ ! -f "$ui_test_script" ]; then
            ui_test_json=$(_ui_test_missing_json 'scripts/ui_test_capability.sh not found')
            ui_test_status=ui_test_capability_missing
        elif ui_test_json=$(_ssh --stdin 'bash -s -- probe --require' < "$ui_test_script"); then
            ui_test_probe_rc=0
            ui_test_status=$(printf '%s\n' "$ui_test_json" | sed -n 's/.*"status"[[:space:]]*:[[:space:]]*"\([a-z_]*\)".*/\1/p')
        else
            ui_test_probe_rc=$?
            ui_test_status=$(printf '%s\n' "$ui_test_json" | sed -n 's/.*"status"[[:space:]]*:[[:space:]]*"\([a-z_]*\)".*/\1/p')
        fi
        if [ -z "$ui_test_status" ]; then
            ui_test_json=$(_ui_test_missing_json 'remote UI-test capability probe unavailable')
            ui_test_status=ui_test_capability_missing
        fi
        if [ "$ui_test_status" != ok ] || [ "$ui_test_probe_rc" -ne 0 ]; then
            printf '%s\n' "$ui_test_json"
            printf 'REFUSED: %s\n' "$ui_test_status"
            exit 69
        fi
    fi
    dirty="$(git status --porcelain | wc -l | tr -d ' ')"
    if [ "$dirty" -gt 0 ]; then
        echo "remote_gate: WARNING — ${dirty} dirty path(s) NOT gated (only committed HEAD is pushed)" >&2
    fi
    sha="$(git rev-parse HEAD)"
    echo "remote-gate: pushing ${sha} to ${REMOTE_HOST}:${REMOTE_DIR} (workdir ${WORKDIR})"
    # The remote checks out the commit by SHA. The branch-naming pre-push
    # hook admits the exact refs/workbay/gate destination as a transport
    # anchor and validates the branch attached to HEAD when one exists.
    git push --quiet --force "${REMOTE_HOST}:${REMOTE_DIR}" "HEAD:refs/workbay/gate"
    _ssh "set -u
        cd \"\$HOME/${REMOTE_DIR}\" || exit 1
        [ -f \"${CLONE_SENTINEL}\" ] || { echo 'remote-gate: clone sentinel missing; refusing (re-run bootstrap)' >&2; exit 1; }
        exec 9>.gate.lock
        flock -n 9 || { echo 'remote-gate: gate busy (another run holds the clone lock)' >&2; exit 75; }
        git checkout -qf ${sha} || exit 1
        # A competing checkout can invalidate a running gate even while this
        # process owns the lock. Never publish success for a mixed revision.
        gate_root=\"\$PWD\"
        gate_head_log=\"\$gate_root/.git/logs/HEAD\"
        gate_log_size() {
            if [ -f \"\$gate_head_log\" ]; then
                wc -c < \"\$gate_head_log\"
            else
                echo absent
            fi
        }
        gate_start_size=\$(gate_log_size) || exit 1
        require_gate_checkout() {
            gate_head=\$(git -C \"\$gate_root\" rev-parse --verify HEAD) &&
                gate_size=\$(gate_log_size) &&
                [ \"\$gate_head\" = '${sha}' ] &&
                [ \"\$gate_size\" = \"\$gate_start_size\" ] && return 0
            echo 'remote-gate: checkout changed during validation, discard results' >&2
            exit 1
        }
        # .pytest_cache and the venv stamp survive the clean so warm runs reuse them.
        git clean -fdq -e .venv -e .venv-handoff -e ${CLONE_SENTINEL} -e .gate.lock \
            -e .pytest_cache -e .remote-gate-venv-stamp || exit 1
        cd \"${WORKDIR}\" || exit 1
        # docs/workbay/{rules,contracts} are install-materialized mirrors of
        # the payload canon (implementation note; rules fully gitignored, contracts
        # partially tracked), so a bare clone never carries the full trees and
        # the overlay drift gate could never pass remotely. Re-derive both from
        # the just-checked-out payload every run (git clean wiped the previous
        # untracked copies), matching what dogfood does on a self-host root.
        for surf in rules contracts; do
            canon=\"packages/workbay-system/workbay_system/payload/docs/workbay/\$surf\"
            if [ -d \"\$canon\" ]; then
                rm -rf \"docs/workbay/\$surf\"
                mkdir -p docs/workbay
                cp -R \"\$canon\" \"docs/workbay/\$surf\" || exit 1
            fi
        done
${REMOTE_VENV_SYNC}
        # Admission gate (internal): refuse to start under memory pressure —
        # a deferred run is recoverable; an OOM-killed co-resident service is
        # not. Runs AFTER uv sync so the console script the sync installs into
        # \$PWD/.venv/bin is visible; the hook is a no-op only when the CLI is
        # genuinely absent (logged, so a skip is never silent). Exit 74 (defer,
        # distinct from the lock-busy 75) so automation can tell them apart.
        hostgov=''
        for cand in \"\$PWD/.venv/bin/workbay-hostgov\" \"\$HOME/.local/bin/workbay-hostgov\"; do
            [ -x \"\$cand\" ] && { hostgov=\"\$cand\"; break; }
        done
        [ -n \"\$hostgov\" ] || hostgov=\"\$(command -v workbay-hostgov 2>/dev/null || true)\"
        if [ -n \"\$hostgov\" ]; then
            \"\$hostgov\" probe --json --workspace-root \"\$PWD\" \
                || { echo 'remote-gate: DEFERRED — host memory admission (workbay-hostgov); retryable' >&2; exit 74; }
        else
            echo 'remote-gate: workbay-hostgov not installed — memory admission SKIPPED (systemd caps remain the backstop)' >&2
        fi
        runner='nice -n ${NICENESS} ionice -c3'
        if command -v systemd-run >/dev/null && systemd-run --quiet --user --scope -p MemoryMax=${RUN_MEMORY_MAX} true 2>/dev/null; then
            runner=\"systemd-run --quiet --user --scope -p MemoryMax=${RUN_MEMORY_MAX} -p CPUQuota=${RUN_CPU_QUOTA} nice -n ${NICENESS} ionice -c3\"
        else
            echo 'remote-gate: systemd-run scope unavailable — falling back to nice/ionice only' >&2
        fi
        rg_lean_check='${REMOTE_LEAN_CHECK}'
        overall=0
        for t in ${targets[*]}; do
            require_gate_checkout
            echo \"=== \$t ===\"
            # lean-check is run by this script, not make; any other target is a make target.
            set -- make \"\$t\"
            [ \"\$t\" != lean-check ] || set -- sh -c \"\$rg_lean_check\"
            \$runner env \
                ${extra_env[*]:-} \
                TMPDIR=/tmp \
                WORKBAY_TEST_CPU_WAIT_S=0 \
                WORKBAY_DISABLE_INVOKING_HOOKS=1 \
                WORKBAY_HANDOFF_DEFAULT_AGENT=\${WORKBAY_HANDOFF_DEFAULT_AGENT:-remote-gate} \
                PYTEST_WORKERS=${WORKERS} \
                PATH=\"\$PWD/.venv/bin:\$HOME/.local/bin:\$HOME/.elan/bin:\$PATH\" \
                \"\$@\"
            rc=\$?
            require_gate_checkout
            echo \"EXIT=\$rc (\$t)\"
            [ \"\$rc\" -eq 0 ] || overall=1
        done
        echo DONE-ALL
        exit \$overall"
    ;;
*)
    sed -n '2,27p' "$0" >&2
    exit 2
    ;;
esac
