#!/bin/sh
# Bounded interpreter fallback for hook launches (POSIX /bin/sh only).
# Start the selected _run_guard.py with the original argv and standard streams.

# A healthy venv Python can take 1.1-1.9s to start under macOS load; a 1s
# deadline killed it, dropped its verdict and cascaded into 2s/candidate
# fallbacks past the 5s hook timeout. GRACE (TERM->KILL) applies only to a
# cached _mode=guard run; a stateless _mode=probe (-c throwaway) has no state
# or locks to flush, so it is TERMed then KILLed with no grace sleep.
PROBE_SECS=2
GRACE_SECS=1
# One stall budget shared by every sequential candidate, so stalls never
# multiply past the 5s hook timeout: the first stall may spend its full
# deadline (probe: PROBE = 2s; cached guard: PROBE+GRACE = 3s), later
# candidates get what is left (TERM then KILL with no grace), at least 1s
# each. Two TERM-immune probe stalls cost 2s + 1s = 3s of sleep, leaving ~2s
# of the 5s hook timeout for ps snapshots, a healthy fallback and handler
# dispatch under macOS load.
LAUNCH_STALL_SECS=3
# Hard cap on the sum of all candidate deadlines. The 1s minimum after the
# shared budget is spent is granted only while the cap holds, so however many
# candidates stall the launcher sleeps at most 4s before it gives up
# (RES-02): two stalls still leave a healthy fallback its 1s, a third ends
# the search and the hook fails in its declared mode.
LAUNCH_STALL_CAP_SECS=4
_stall_secs=0
_budget_spent=
# Signature/path pairs read from the launch verdict (_run_guard.py writes at
# most _LAUNCH_VERDICT_MAX_ENTRIES, newest first, one per interpreter path).
LAUNCH_VERDICT_ENTRIES=8
# Finite yield cap for parent arm-wait. See _probe_viable comment.
ARM_READY_YIELDS=4096

_fail_before_python() {
    for _arg in "$@"; do
        case "$_arg" in
            --fail-mode=closed)
                printf '%s\n' '_launch_python found no supported Python interpreter. Blocking the tool call.' >&2
                exit 2
                ;;
        esac
    done
    exit 0
}

_is_pid() {
    case "$1" in
        ''|*[!0-9]*) return 1 ;;
    esac
    [ "$1" -gt 1 ]
}

# Snapshot descendants of $_root_pid (inclusive), descendants first.
# Bounded passes over a portable `ps -e -o pid= -o ppid=` listing.
# Never includes the launcher pid or this helper's pid.
_descendant_list() {
    _root_pid=$1
    _self_pid=$2
    _launch_pid=$3
    _snap=$4
    _list=
    _known="|${_root_pid}|"
    _pass=0
    while [ "$_pass" -lt 8 ]; do
        _added=
        while IFS= read -r _line || [ -n "$_line" ]; do
            set -- $_line
            [ $# -ge 2 ] || continue
            _cpid=$1
            _cppid=$2
            _is_pid "$_cpid" || continue
            _is_pid "$_cppid" || continue
            [ "$_cpid" -eq "$_self_pid" ] && continue
            [ "$_cpid" -eq "$_launch_pid" ] && continue
            [ "$_cpid" -eq "$_root_pid" ] && continue
            case "$_known" in
                *"|${_cppid}|"*)
                    case "$_known" in
                        *"|${_cpid}|"*) ;;
                        *)
                            _known="${_known}${_cpid}|"
                            _added=1
                            _list="${_cpid} ${_list}"
                            ;;
                    esac
                    ;;
            esac
        done < "$_snap"
        [ -n "$_added" ] || break
        _pass=$((_pass + 1))
    done
    printf '%s\n' "${_list}${_root_pid}"
}

_signal_list() {
    _sig=$1
    shift
    for _p in "$@"; do
        _is_pid "$_p" || continue
        [ "$_p" -eq "$$" ] && continue
        kill -s "$_sig" "$_p" 2>/dev/null
    done
}

# Readiness creates a file. Expiry claims the same path as a directory so a
# late guard cannot dispatch a handler after the watchdog commits to killing it.
_claim_startup_timeout() {
    [ "$_mode" = guard ] || return 0
    [ ! -f "$_work/startup" ] || return 1
    command -p mkdir "$_work/startup" 2>/dev/null || [ ! -f "$_work/startup" ]
}

_remove_startup_work() {
    if [ -d "$_work/startup" ]; then
        command -p rmdir "$_work/startup" 2>/dev/null
    fi
    command -p rm -f "$_work/live" "$_work/pid" "$_work/ps" "$_work/ready" "$_work/output" "$_work/startup" "$_work/timed_out"
    command -p rmdir "$_work" 2>/dev/null
}

# Bound isolated Python startup for probes and cached guard launches. Probes
# use /dev/null as stdin. A cached guard inherits the hook payload and disarms
# the startup deadline by signaling readiness before dispatching the handler.
# After an expired deadline, TERM the candidate tree, then KILL (after a grace
# only for guard mode; probes get none).
# Deadline and grace come from the shared stall budget (LAUNCH_STALL_SECS); an
# expiry marks timed_out so the parent charges it to that budget.
#
# Watchdog arm handshake: the child writes a ready token only after
# `_timer=$!` and the TERM/HUP/INT trap are armed. The parent cancels
# the watchdog only after that token exists. Arm-wait is a bounded
# yield loop (ARM_READY_YIELDS, 4096) of `command -p sleep 0` plus
# ready-file and watchdog-liveness checks — not a multi-million
# busy-spin (starves the watchdog) and not `sleep 1` (too coarse for
# the probe deadline). 4096 yields is typically milliseconds on immediate
# readiness and is large enough that a 200000-iteration arithmetic
# gap in the watchdog (deterministic delayed-arm fixture) can
# schedule without starving it. Cap or a dead watchdog uses a
# distinct arm-failure cleanup (snapshot trees, descendant-first
# TERM then KILL, no deadline grace sleep) and returns nonviable.
_bounded_start() {
    _mode=$1
    _interp=$2
    shift 2
    _probe_output=
    _rc=1
    # Start nothing whose 1s minimum would pass the cap on total deadlines.
    if [ $((_stall_secs + 1)) -gt "$LAUNCH_STALL_CAP_SECS" ]; then
        _budget_spent=1
        return 1
    fi
    _launch_pid=$$
    _old_umask=$(umask)
    umask 077
    _work=
    _i=0
    while [ "$_i" -lt 32 ]; do
        _try="/tmp/wb-lp-$$-${_i}"
        if command -p mkdir "$_try" 2>/dev/null; then
            _work=$_try
            break
        fi
        _i=$((_i + 1))
    done
    umask "$_old_umask"
    [ -n "$_work" ] || return 1

    : > "$_work/live" || {
        command -p rmdir "$_work" 2>/dev/null
        return 1
    }

    if [ "$_mode" = guard ]; then
        # A POSIX asynchronous command otherwise starts with /dev/null on stdin.
        {
            WORKBAY_RUN_GUARD_STARTUP_READY="$_work/startup" "$_interp" -I "$@" <&3 3<&- &
            _pid=$!
        } 3<&0
    else
        _probe_stdout=/dev/null
        if [ "$1" != -c ] || [ -n "${_probe_reply:-}" ]; then
            _probe_stdout=$_work/output
        fi
        "$_interp" -I "$@" </dev/null >"$_probe_stdout" 2>/dev/null &
        _pid=$!
    fi
    printf '%s\n' "$_pid" > "$_work/pid"

    _probe_secs=$PROBE_SECS
    _grace_secs=0
    if [ "$_mode" = guard ]; then
        _grace_secs=$GRACE_SECS
    fi
    _stall_left=$((LAUNCH_STALL_SECS - _stall_secs))
    if [ "$_stall_left" -lt $((_probe_secs + _grace_secs)) ]; then
        _probe_secs=$_stall_left
        [ "$_probe_secs" -ge 1 ] || _probe_secs=1
        _grace_secs=0
    fi

    (
        _timer=
        _reap_timer() {
            if _is_pid "$_timer"; then
                kill "$_timer" 2>/dev/null
                wait "$_timer" 2>/dev/null
            fi
            _timer=
            exit 0
        }
        trap '_reap_timer' HUP INT TERM
        command -p sleep "$_probe_secs" &
        _timer=$!
        : > "$_work/ready" || exit 1
        wait "$_timer"
        _timer=
        if [ -f "$_work/live" ] && _claim_startup_timeout; then
            : > "$_work/timed_out"
            _old=
            IFS= read -r _old < "$_work/pid" || _old=
            if _is_pid "$_old"; then
                command -p ps -e -o pid= -o ppid= > "$_work/ps" 2>/dev/null || :
                _tree=$(_descendant_list "$_old" "$$" "$_launch_pid" "$_work/ps")
                set -- $_tree
                if [ "$_grace_secs" -gt 0 ]; then
                    command -p sleep "$_grace_secs" &
                    _timer=$!
                    _signal_list TERM "$@"
                    wait "$_timer"
                    _timer=
                else
                    _signal_list TERM "$@"
                fi
                if [ -f "$_work/live" ]; then
                    command -p ps -e -o pid= -o ppid= > "$_work/ps" 2>/dev/null || :
                    _tree=$(_descendant_list "$_old" "$$" "$_launch_pid" "$_work/ps")
                    set -- $_tree
                    _signal_list KILL "$@"
                    kill -s KILL "$_old" 2>/dev/null
                fi
            fi
        fi
    ) </dev/null >/dev/null 2>&1 &
    _wd=$!

    _armed=
    _arm_i=0
    while [ "$_arm_i" -lt "$ARM_READY_YIELDS" ]; do
        if [ -f "$_work/ready" ]; then
            _armed=1
            break
        fi
        if ! kill -0 "$_wd" 2>/dev/null; then
            break
        fi
        command -p sleep 0
        _arm_i=$((_arm_i + 1))
    done

    if [ -z "$_armed" ] && _claim_startup_timeout; then
        command -p ps -e -o pid= -o ppid= > "$_work/ps" 2>/dev/null || :
        _tree_wd=$(_descendant_list "$_wd" "$$" "$_launch_pid" "$_work/ps")
        _tree_pr=$(_descendant_list "$_pid" "$$" "$_launch_pid" "$_work/ps")
        set -- $_tree_wd $_tree_pr
        _signal_list TERM "$@"
        _signal_list KILL "$@"
        if _is_pid "$_wd"; then
            kill -s KILL "$_wd" 2>/dev/null
            wait "$_wd" 2>/dev/null
        fi
        if _is_pid "$_pid"; then
            kill -s KILL "$_pid" 2>/dev/null
            wait "$_pid" 2>/dev/null
        fi
        _remove_startup_work
        return 1
    fi

    wait "$_pid" 2>/dev/null
    _rc=$?

    # Disarm before reaping the watchdog and removing its scratch files.
    command -p rm -f "$_work/live"
    kill "$_wd" 2>/dev/null
    wait "$_wd" 2>/dev/null
    if [ -f "$_work/timed_out" ]; then
        _stall_secs=$((_stall_secs + _probe_secs + _grace_secs))
    fi
    _started=1
    if [ "$_mode" = guard ]; then
        [ -f "$_work/startup" ] || _started=0
    elif [ "$_rc" -eq 0 ] && [ "$_probe_stdout" != /dev/null ]; then
        IFS= read -r _probe_output < "$_work/output" || _probe_output=
    fi
    _remove_startup_work

    [ "$_started" -eq 1 ]
}

_probe_viable() {
    _bounded_start probe "$@" && [ "$_rc" -eq 0 ]
}

_root=${CLAUDE_PROJECT_DIR:-}
if [ -z "$_root" ]; then
    _root=${GROK_WORKSPACE_ROOT:-}
fi
if [ -z "$_root" ]; then
    _root=${PWD:-$(pwd)}
fi

# The executable signature lets a cached interpreter start the guard directly
# under the watchdog. Site startup can change independently of the binary.
unset WORKBAY_RUN_GUARD_LAUNCH_SIGNATURE WORKBAY_RUN_GUARD_LAUNCH_CANDIDATE WORKBAY_RUN_GUARD_STARTUP_READY
_launch_verdict=
_probe_reply=
_probe_code='raise SystemExit(0)'
case "${1:-}" in
    _run_guard.py|*/_run_guard.py)
        # Keep the stdlib hooks usable on macOS's Python 3.9. Policy-aware
        # hooks enforce their higher minimum in _run_guard.py.
        _probe_reply=workbay-python-ready
        _probe_code='import sys; sys.exit(1) if sys.version_info < (3, 9) else print("workbay-python-ready")'
        case "${HOME:-}" in
            /*) _launch_verdict=$HOME/.cache/workbay/run-guard/launch-interpreter-v1 ;;
        esac
        ;;
esac

_launch_stat() {
    # GNU (Linux) and BSD (macOS). Follow venv symlinks, include device/inode,
    # size, mode and subsecond mtime/ctime, and never resolve stat via PATH.
    LC_ALL=C TZ=UTC0 command -p stat -L -c '%a %d:%i:%s:%y:%z' "$@" 2>/dev/null ||
        LC_ALL=C TZ=UTC0 command -p stat -L -f '%OLp %d:%i:%z:%.9Fm:%.9Fc' "$@" 2>/dev/null
}

_read_cached_launch() {
    [ -f "$_launch_verdict" ] && [ -O "$_launch_verdict" ] && [ ! -L "$_launch_verdict" ] || return 1
    for _dir in "$HOME/.cache" "$HOME/.cache/workbay" "$HOME/.cache/workbay/run-guard"; do
        [ -d "$_dir" ] && [ -O "$_dir" ] && [ ! -L "$_dir" ] || return 1
    done
    _stats=$(_launch_stat "$1" "$HOME/.cache" "$HOME/.cache/workbay" \
        "$HOME/.cache/workbay/run-guard" "$_launch_verdict") || return 1
    {
        IFS= read -r _launch_signature || return 1
        for _dir in 1 2 3; do
            IFS= read -r _cache_info || return 1
            case "${_cache_info%% *}" in
                [0-7][0145][0145]) ;;
                *) return 1 ;;
            esac
        done
        IFS= read -r _cache_info && [ "${_cache_info%% *}" = 600 ] || return 1
    } <<EOF
$_stats
EOF
    # Each interpreter path appears at most once; its own entry decides.
    _entry=0
    {
        while [ "$_entry" -lt "$LAUNCH_VERDICT_ENTRIES" ] &&
            IFS= read -r _cached_signature && IFS= read -r _cached_python; do
            _entry=$((_entry + 1))
            [ "$_cached_python" = "$1" ] || continue
            [ "$_cached_signature" = "$_launch_signature" ] && return 0
            return 1
        done
        return 1
    } < "$_launch_verdict"
}

_seen=
_chosen=
_consider() {
    _c=$1
    shift
    [ -z "$_chosen" ] || return 0
    [ -f "$_c" ] && [ -x "$_c" ] || return 0
    case "$_seen" in
        *"|$_c|"*) return 0 ;;
    esac
    _seen="${_seen}|${_c}|"
    _cacheable=
    case "$_c" in
        /*) _cacheable=$_launch_verdict ;;
    esac
    if [ -n "$_cacheable" ] && _read_cached_launch "$_c"; then
        if _bounded_start guard "$_c" "$@"; then
            exit "$_rc"
        fi
        # A spent cap never started the guard, so its verdict still stands.
        # A concurrent guard may have published a new selection meanwhile.
        if [ -z "$_budget_spent" ] && _read_cached_launch "$_c"; then
            command -p rm -f "$_launch_verdict"
        fi
        return 0
    fi
    if _probe_viable "$_c" -c "$_probe_code" && [ "$_probe_output" = "$_probe_reply" ]; then
        _chosen=$_c
        if [ -n "$_cacheable" ]; then
            # The guard records this exact path only if it is the binary that
            # started (a delegating shim never gains a warm verdict).
            WORKBAY_RUN_GUARD_LAUNCH_SIGNATURE=$(_launch_stat "$_c") || WORKBAY_RUN_GUARD_LAUNCH_SIGNATURE=
            WORKBAY_RUN_GUARD_LAUNCH_CANDIDATE=$_c
            export WORKBAY_RUN_GUARD_LAUNCH_SIGNATURE WORKBAY_RUN_GUARD_LAUNCH_CANDIDATE
        fi
    fi
}

_consider_workbay_shebang() {
    [ -z "$_chosen" ] && [ -f "$1" ] && [ -x "$1" ] || return 0
    IFS= read -r _shebang < "$1" || return 0
    shift
    case "$_shebang" in
        '#!'*)
            _shebang=${_shebang#\#!}
            read -r _python _options <<EOF
$_shebang
EOF
            case "$_python" in /*) ;; *) return 0 ;; esac
            case "${_python##*/}" in
                *python*)
                    _consider "$_python" "$@"
                    ;;
            esac
            ;;
    esac
}

_consider_uv_tools() {
    [ -z "$_chosen" ] && [ -n "$1" ] || return 0
    _tool_dir=$1
    shift
    _consider "$_tool_dir/workbay/bin/python" "$@"
    for _tool_python in "$_tool_dir"/workbay*/bin/python; do
        [ -z "$_chosen" ] || break
        _consider "$_tool_python" "$@"
    done
}

_consider "${_root}/.venv/bin/python" "$@"
if [ -z "$_chosen" ]; then
    case "${WORKBAY_TOOL_PYTHON:-}" in
        */*) _consider "$WORKBAY_TOOL_PYTHON" "$@" ;;
        ?*) _consider "$(command -v "$WORKBAY_TOOL_PYTHON" 2>/dev/null)" "$@" ;;
    esac
    [ -n "$_chosen" ] || _consider_workbay_shebang "$(command -v workbay 2>/dev/null)" "$@"
    [ -z "${UV_TOOL_BIN_DIR:-}" ] || _consider_workbay_shebang "$UV_TOOL_BIN_DIR/workbay" "$@"
    [ -z "${XDG_BIN_HOME:-}" ] || _consider_workbay_shebang "$XDG_BIN_HOME/workbay" "$@"
    [ -z "${HOME:-}" ] || _consider_workbay_shebang "$HOME/.local/bin/workbay" "$@"
    _consider_uv_tools "${UV_TOOL_DIR:-}" "$@"
    [ -z "${XDG_DATA_HOME:-}" ] || _consider_uv_tools "$XDG_DATA_HOME/uv/tools" "$@"
    [ -z "${HOME:-}" ] || _consider_uv_tools "$HOME/.local/share/uv/tools" "$@"
fi

# Native installs need no cache reader. For a custom cached runtime, use the
# bounded bootstrap probe and the guard's existing verdict validation.
if [ -z "$_chosen" ] && [ -n "${HOME:-}" ] &&
    [ -f "$HOME/.cache/workbay/run-guard/policy-interpreter.json" ]; then
    case "${1:-}" in
        _run_guard.py|*/_run_guard.py)
            if _probe_viable /usr/bin/python3 -S "$1" --cached-policy-python; then
                case "$_seen" in
                    *"|$_probe_output|"*) ;;
                    *) _chosen=$_probe_output ;;
                esac
            fi
            ;;
    esac
fi
_consider /usr/bin/python3 "$@"
_consider /opt/homebrew/bin/python3 "$@"
if [ -z "$_chosen" ]; then
    _path_py=$(command -v python3 2>/dev/null) || _path_py=
    _consider "$_path_py" "$@"
fi

if [ -z "$_chosen" ]; then
    _fail_before_python "$@"
fi

# Isolated interpreter options precede the original argv (guard path first).
exec "$_chosen" -I "$@"
