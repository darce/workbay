#!/usr/bin/env python3
# ruff: noqa: E402 -- start the deadline before the remaining imports.
"""Refuse host Python test execution when the repository requires remote gates.

Under execution_mode=remote_only, this guard stops habitual and accidental
workstation runs of the enumerated runners from command text. Test runs go
through make check-remote or /wb-offload. Deliberate evasion (built names,
renamed copies, non-shell readers of produced files, or _pytest imports) is
out of scope. The audited env override is the only sanctioned exception for
a workstation run. Dispatcher-proven remote lane sandboxes may run tests.

This PreToolUse(Bash/Shell/run_in_terminal) hook is deliberately stdlib-only: harness hooks
run under the harness interpreter, which may not have the WorkBay packages
installed. The manifest lookup mirrors the literal ``remote_only`` policy
reader in ``guard-agent-remote-only-implementation.py``.

It enforces pytest, py.test, ``run_named_tests.py`` and deny-by-default make
routing. Make needs a parsed argv, implicit unproduced makefile and explicit
goals admitted by the existing tables or by a static recipe-closure proof.
Lifecycle metadata goals require that proof even in a dry run. Other parsed
dry runs retain their allowance when no alternate source, fed input or
test-runner text is present.
JS runners, unittest, tox, nox, hatch and scripts invoked by path are not
inspected, so a host run of those is not refused.

A shell (``_SHELLS``, ``source`` or ``.``) whose script comes from stdin, a file
operand or the ``-c`` text of a file an earlier segment wrote is scanned as
running that text; runtime-built names and non-shell readers are out of scope.
The remote command of an ssh that may run on this host (a loopback destination,
or one not provably remote) is scanned like ``-c`` text. The hook tracks no
``cd``, so a script path whose basename an earlier segment produced under another
path is treated as that produced file. Launchers that hand a string to a shell
(``su -c``, ``flock -c``, ``watch``) are not modeled.

The hook classifies shell command text only. It never executes a command or
contacts the remote gate. Every command segment is ``test`` (a proven host
test run), ``inert`` (a command proven not to run a test) or ``unknown``
(anything else). ``unknown`` segments are refused when their text names a
test runner, so a shape the parser does not recognize is routed to the
remote gate instead of running on the host. A recorded bypass is the only
way to run a refused command in ``remote_only`` mode.
"""

from __future__ import annotations

# Start the process-wide budget before the remaining imports and before stdin
# is read. The enclosing harness has a five-second timeout of its own.
import os
import signal
import time

_HOOK_STARTED = time.monotonic()
_HOOK_DEADLINE_SECONDS = 3.5


def _deadline_expired(_signum: int, _frame: object) -> None:
    elapsed = time.monotonic() - _HOOK_STARTED
    # Use a fixed-size message and a direct write: the timeout may interrupt a
    # buffered diagnostic, an import, or the read of an incomplete payload.
    message = f"BLOCKED (unverified_deadline): elapsed_seconds={elapsed:.3f}\n".encode("ascii")
    for fd in (2, 1):
        try:
            os.write(fd, message)
            break
        except OSError:
            # A closed diagnostic stream must not turn a deadline into allow.
            continue
    raise SystemExit(2)


def _process_age() -> float | None:
    """Include interpreter startup on Linux; other systems use module entry."""
    try:
        # The command field may contain spaces or parentheses. Field 22 is
        # the process start tick, relative to the same boot clock as BOOTTIME.
        with open("/proc/self/stat", encoding="ascii") as stat:
            fields = stat.read().rsplit(")", 1)[1].split()
        started = int(fields[19]) / os.sysconf("SC_CLK_TCK")
        age = time.clock_gettime(time.CLOCK_BOOTTIME) - started
        return age if age >= 0 else None
    except (OSError, ValueError, IndexError, AttributeError):
        return None


if __name__ == "__main__":
    signal.signal(signal.SIGALRM, _deadline_expired)
    signal.setitimer(signal.ITIMER_REAL, _HOOK_DEADLINE_SECONDS)
    age = _process_age()
    if age is not None:
        _HOOK_STARTED = time.monotonic() - age
        remaining = _HOOK_DEADLINE_SECONDS - age
        if remaining <= 0:
            _deadline_expired(0, None)
        signal.setitimer(signal.ITIMER_REAL, remaining)

import datetime
import fnmatch
import glob
import hashlib
import importlib.util
import ipaddress
import json
import re
import shlex
import shutil
import socket
import subprocess
import sys
import uuid
import zlib
from functools import lru_cache
from pathlib import Path
from types import MappingProxyType
from typing import Any, Callable
from urllib.parse import urlsplit

_BYPASS_ENV = "WORKBAY_ALLOW_LOCAL_GATE_UNDER_REMOTE_ONLY"
_AUDIT_FILE = "remote_gate_routing_bypass.jsonl"
_MANIFEST_NAME_PRECEDENCE = (".workbay-bootstrap.json", ".workbay-overlay.json")
_MAX_SHELL_DEPTH = 3
_MAX_SUBSTITUTION_NESTING = 16
_MAX_COMMAND_BYTES = 64 * 1024
_MAX_DIAGNOSTIC_BYTES = 4096
_MAX_WORD_BYTES = 256
_UNPARSED_SHAPE = "unparsed_shape"

_TEST_TARGETS = frozenset(
    {
        "canvas-check",
        "check-all",
        "check-bootstrap",
        "check-bridge",
        "check-canvas",
        "check-git-overlay-install",
        "check-handoff",
        "check-hook-twin-parity",
        "check-hooks",
        "check-legacy-overlay-guard",
        "check-orchestrator",
        "check-overlay-gates",
        "check-protocol",
        "check-review-pipeline",
        "check-system",
        "check-system-integration",
        "check-workbay",
        "crap-coverage",
        "test",
        "test-bridge",
        "test-canvas",
        "test-contract",
        "test-handoff",
        "test-handoff-acceptance",
        "test-handoff-embeddings-combo",
        "test-orchestrator",
        "test-preflight",
        "test-rehearsal",
        "test-tier-fast",
        "test-tier-e2e",
        "lane-check",
        "test-files",
    }
)

# Evidence: root help prints an awk listing; package help recipes only echo
# their command lists. Root check-remote invokes remote_gate.sh, with no local
# test prerequisite. Decision 34038 also admits the five documented lifecycle
# facades below, and decision 40139 adds the plan-done facade: each has tracked
# recipe-closure evidence and an allowance control. plan-accept stays refused:
# its recipe's `test -n` guard fails the closure check. The recipe-closure guard
# tests every tracked definition.
# slice-commit and task-start pass the same closure check. The shipped Git
# pre-commit hook runs branch/checklist guards.
# A missing goal is an availability cost; adding an unproven goal is a bypass.
_INERT_MAKE_GOALS = frozenset({
    "help", "check-remote", "lane-land", "finalize-plan", "handoff-write",
    "offload-flock", "lane-reap", "plan-done", "slice-commit", "task-start", "vm-reap", "doctor",
})

# Shipped orientation and readiness commands. Their recipes also accept
# arguments and Make variable overrides, so admission is limited to the
# documented read-only forms. In particular, task-reap has an apply mode.
# A goal belongs here only when its whole recipe, handler body and any child
# dispatch included, is proven to write nothing; an unproven goal stays refused.
# handoff-close-check and context are withdrawn (gate rel93g140): the first
# dispatches a child close-check that runs the full maintenance cadence, and the
# context handler replays the error and terminal-guard spools and reaps scratch.
_READ_ONLY_MAKE_ARGS = MappingProxyType({
    "compaction-status": {"TASK"},
    "crap-report": {"COVERAGE", "PATHS", "INCLUDE_UNMEASURED"},
    "review-ready": {"LIFECYCLE_ARGS"},
    "status": {"LIFECYCLE_ARGS"},
    "task-reap": {"LIFECYCLE_ARGS", "TASK", "REAP_ARGS"},
    "tasks": {"LIFECYCLE_ARGS"},
})
_READ_ONLY_MAKE_VALUES = MappingProxyType({
    "COVERAGE": r"[A-Za-z0-9_./-]+",
    "PATHS": r"[A-Za-z0-9_./-]+(?: +[A-Za-z0-9_./-]+)*",
    "INCLUDE_UNMEASURED": r"1?",
    "TASK": r"[A-Za-z0-9][A-Za-z0-9_.-]*",
    "LIFECYCLE_ARGS": r"(?:--json)?",
    "REAP_ARGS": r"",
})
# Shipped review gates (review-pipeline.mk) and the handoff merge-readiness
# gate (lifecycle.mk), admitted by name with only their documented arguments.
# Their recipes and handlers write (commits, review artifacts, receipts) and
# run git and the review or lifecycle Python, but no test runner and no
# caller-supplied command, so they are never read-only. Any other variable can
# select another interpreter, root or runner, so it refuses the goal on the
# command line, as a prefix assignment, or set earlier in the same command, and
# so do -C, -I and a second goal that is not itself admitted by name.
_REVIEW_MAKE_WORD = r"[A-Za-z0-9_./@+,:][A-Za-z0-9_./@+,:-]*"
_REVIEW_MAKE_VALUES = MappingProxyType({
    "SUBJECT": _REVIEW_MAKE_WORD,
    "SLUG": _REVIEW_MAKE_WORD,
    "REV": _REVIEW_MAKE_WORD,
    "INTEGRATION": _REVIEW_MAKE_WORD,
    "REV_WORKTREE": _REVIEW_MAKE_WORD,
    "WORKTREE": _REVIEW_MAKE_WORD,
    "DOC": _REVIEW_MAKE_WORD,
    "PATCH": _REVIEW_MAKE_WORD,
    "DOCS": rf"{_REVIEW_MAKE_WORD}(?: +{_REVIEW_MAKE_WORD})*",
    "TASK": _READ_ONLY_MAKE_VALUES["TASK"],
    "LIFECYCLE_ARGS": _READ_ONLY_MAKE_VALUES["LIFECYCLE_ARGS"],
})
_REVIEW_MAKE_ARGS = MappingProxyType({
    "review-stage": {"SUBJECT", "SLUG", "REV", "INTEGRATION", "REV_WORKTREE"},
    "review-harvest": {"WORKTREE", "DOC"},
    "review-adjudicate": {"SUBJECT", "PATCH", "DOCS"},
    "merge-gate": {"SUBJECT"},
    "handoff-close-check": {"TASK", "LIFECYCLE_ARGS"},
})
# Earlier text that can set or export a variable, or source text that may.
_REVIEW_MAKE_ENV_CHANGE = re.compile(
    r"(?<![\w$.{/-])(?:export|declare|typeset|readonly|local|set|unset|source|eval|\.)(?=\s|$)"
    r"|(?<![\w$.{/-])[A-Za-z_][A-Za-z0-9_]*(?:\[[^\]]*\])?\+?="
)
# These lifecycle goals require a runtime recipe proof even when listed in
# the tracked facade allowlist above. Keep the dry-run reap read-only.
_METADATA_MAKE_ARGS = MappingProxyType({
    "maint-start": {"TASK": _READ_ONLY_MAKE_VALUES["TASK"], "OBJECTIVE": r'[^"\\$`\x00-\x1f]*'},
    "maint-done": {"TASK": _READ_ONLY_MAKE_VALUES["TASK"], "LIFECYCLE_ARGS": _READ_ONLY_MAKE_VALUES["LIFECYCLE_ARGS"]},
    "plan-done": {"TASK": _READ_ONLY_MAKE_VALUES["TASK"], "LIFECYCLE_ARGS": _READ_ONLY_MAKE_VALUES["LIFECYCLE_ARGS"]},
    "task-reap": {
        "TASK": _READ_ONLY_MAKE_VALUES["TASK"],
        "LIFECYCLE_ARGS": _READ_ONLY_MAKE_VALUES["LIFECYCLE_ARGS"],
        "REAP_ARGS": r"(?:--apply)?",
    },
})
# Digests of the recipe bodies and lazy interpreter probe parsed from lifecycle.mk.
# The exact forms include shell string checks, substitutions and Make's eval.
_LIFECYCLE_RECIPE_SHA256 = MappingProxyType({
    "maint-start": (
        "0997c5ce1a1c8a1498ada75a279178a12a5d8802296e1ce6aba6ed2bd134c2be",
        # The wheel build scrubs the example task identifier in the error message.
        "3c400bbcdb693c1e58fe014dec76f5453e71498652f505834a61cd6b42b1926b",
    ),
    "plan-done": ("f2ab81125b01d1a90f0e19d65068282f1f6118cd6126045a0dbf8dc93343b06c",),
    "task-reap": ("3b17a975dde0ddb2d497303e660aa28f8403e9bb90e65c4af6311197c786ba2a",),
})
_LIFECYCLE_PROBE_SHA256 = "3d250819f1b5da5a44d1f2a4ba35493f0a3573c301fc33d36a5cf7c33497e65e"
_MAKE_PAYLOAD = Path("packages/workbay-system/workbay_system/payload")
_SHIPPED_MAKE_FRAGMENT_SHA256 = MappingProxyType({
    "lifecycle.mk": (
        "39476ce5346559288dfb4a46261c2ff5c8518547ce9eaba8a94d11023e23fe7e",
        "14e3d159ce18e1a8d0deda6cd3d91ee562bcdc67cc8f5bc470dcced3b172dae1",  # Wheel payload.
    ),
    "review-pipeline.mk": ("c5851f29757c9fe17057e29aebf767957b2db07d3314ddecba49a8295aa6e6ff",),
    "update.mk": ("2c5469f66b2e6f9922a2cf400d878f51819711d791e7f602d0edb39ff6d3246f",),
})
_READ_ONLY_MAKE_ENV = re.compile(
    r"(?<![\w${])(?:LIFECYCLE(?:_ARGS|_PYTHON|_RUNNER)?|REAP_ARGS|TASK|"
    r"WORKBAY_HANDOFF_COMPACTION_OP_CLI|WORKSPACE_PYTHON|COVERAGE|PATHS|ONE_PATH|"
    r"THRESHOLD|TOP|JSON_OUT|MD_OUT|INCLUDE_UNMEASURED|INCLUDE_TESTS|ALLOW_EMPTY|SCAN_ALL_PATHS)(?!\w)"
)
_READ_ONLY_MAKE_EXPORT = re.compile(
    rf"(?:^|[;&|\n])\s*(?:export|declare|typeset|readonly|local)\s+[^;&|\n]*{_READ_ONLY_MAKE_ENV.pattern}"
)
# A read-only make admission proves one make call, not the shell invocation
# around it. It holds only when every executable segment of the invocation is
# itself proven read-only: another read-only make call, or one of these
# commands, which read or print but never write a file or run a program named
# in their arguments. Output may go only to the inherited descriptors or
# /dev/null, and no prefix assignment, loop variable or writing launcher may
# change what a later segment runs.
_READ_ONLY_COMPANIONS = frozenset(
    {"[", "cat", "cd", "echo", "false", "grep", "head", "jq", "ls", "pwd", "tail", "test", "true", "wc"}
)
_GIT_READ_ONLY_SUBCOMMANDS = frozenset({"blame", "diff", "log", "ls-files", "rev-parse", "show", "status"})
_GIT_WRITING_OPTIONS = ("--output", "--ext-diff", "--textconv", "-O", "--open-files-in-pager")
# nohup may create nohup.out, and uv run may sync or create an environment.
_WRITING_LAUNCHERS = frozenset({"nohup", "uv", "uvx"})

# Drift-scan exemptions: operator flows with their own preflight, and a help
# listing whose echoed text names pytest but whose recipe runs nothing.
_EXEMPT_TARGETS = MappingProxyType(
    {
        "release-monorepo": "Operator release flow runs its own preflight.",
        "overlay-install-venv": "Operator install flow provisions the overlay environment.",
        "help": "Prints the target list; its echoed text names pytest, but no recipe line runs it.",
    }
)

# Commands that never execute their arguments. Conditional members (rg, git,
# gh, find, sort, command) are checked by _is_inert for their executing options.
_INERT_COMMANDS = frozenset(
    {
        "[",
        "cat",
        "cd",
        "cut",
        "echo",
        "false",
        "grep",
        "head",
        "jq",
        "ls",
        "printf",
        "pwd",
        "tail",
        "tee",
        "test",
        "tr",
        "true",
        "type",
        "uniq",
        "wc",
        "which",
    }
)
# git subcommands with no option that runs a program named on the command line.
_GIT_INERT_SUBCOMMANDS = frozenset(
    {
        "add",
        "blame",
        "branch",
        "checkout",
        "commit",
        "diff",
        "grep",
        "log",
        "ls-files",
        "mv",
        "restore",
        "rev-parse",
        "rm",
        "show",
        "stash",
        "status",
        "switch",
        "tag",
    }
)
_FIND_EXEC_ACTIONS = frozenset({"-exec", "-execdir", "-ok", "-okdir"})
_WRAPPERS = frozenset(
    {"caffeinate", "command", "doas", "exec", "nice", "nohup", "stdbuf", "sudo", "time", "timeout", "xargs"}
)
_SHELLS = frozenset({"bash", "sh", "zsh", "dash", "ksh"})
# Shell options that consume the next word, so it is not a script operand.
_SHELL_VALUE_OPTIONS = frozenset({"-o", "+o", "-O", "+O", "--rcfile", "--init-file"})
# Startup files a shell reads before its script: these options and variables name or locate them.
_STARTUP_FILE_OPTIONS = frozenset({"--rcfile", "--init-file"})
# The name alone counts: printf -v, read, declare or a name-only export sets it without NAME=.
_STARTUP_ENV = re.compile(r"(?<![\w${])(?:BASH_ENV|ENV|ZDOTDIR)(?!\w)")
# Wrappers that pass the word after them to the program they launch.
_LAUNCHERS = _WRAPPERS | {"env"}
# Make calls the make path models, so their expansion is not refused as unparsed.
_MAKE_CALL_WORDS = frozenset({"$(MAKE)", "${MAKE}"})
# Program names a glob in a command word may expand into.
_RUNNER_NAMES = ("make", "gmake", "pytest", "py.test", "run_named_tests.py")
# Builtins that run text built from expansions: eval, trap and source run it, alias defines it.
_TEXT_EXECUTORS = frozenset({"alias", "builtin", "eval", "source", "trap", "."})
# Syntax that can lead a simple command before its command word: reserved words and grouping.
_RESERVED_WORDS = frozenset({"(", "{", "!", "if", "then", "elif", "else", "do", "while", "until", "coproc"})
# A function header is NAME() or NAME(){, or `function NAME` with an optional () or (){ token after it.
_FUNCTION_HEADER = re.compile(r"^[A-Za-z_][\w.-]*\(\)\{?$")
_FUNCTION_NAME = re.compile(r"^[A-Za-z_][\w.-]*(?:\(\)\{?)?$")
_FUNCTION_PARENS = frozenset({"()", "(){"})
# A case pattern such as x) or (x). A bare pattern that opens a later arm is followed by a word, not a redirect.
_CASE_PATTERN = re.compile(r"^\(?[^()$`]+\)$")
_REDIRECT_START = re.compile(r"^\d*[<>&]")
# A redirect leading a segment: its target is the rest of the word, or the next word when it is detached.
_LEADING_REDIRECT = re.compile(r"^(\d*(?:>>|>\||>&|&>>|&>|>|<&|<>|<))([^<>()|&;]*)$")
# An output redirect and its target. The shell opens the target before any command in the segment runs.
_OUTPUT_REDIRECT = re.compile(r"""(?<![<>&\w])\d*(?:<>|>>|>\||&>>|&>|>)\s*([^\s;&|<>()'"`$]+)""")
# The words of text an earlier segment printed or wrote, split where the shell splits words.
_PRIOR_WORD_SPLIT = re.compile(r"""[\s;&|<>()'"`=]+""")
# An input redirect word, < s or 0<s; not a heredoc, here-string, <> or process substitution.
_INPUT_REDIRECT = re.compile(r"^\d*<(?![<>&(])(.*)$")

_IMPLICIT_MAKEFILES = frozenset({"GNUmakefile", "makefile", "Makefile"})
# A prefix assignment, including an array element (seen[$k]=1) and an append (n+=1, arr+=(x)).
# It never names the program; substitutions in its subscript or value are scanned on their own.
_ASSIGNMENT = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*(?:\[[^\]]*\])?\+?=.*$", re.ASCII)
_ENV_ASSIGNMENT = re.compile(rf"^{re.escape(_BYPASS_ENV)}=(.*)$", re.ASCII)
# A deliberately smaller grammar than _ASSIGNMENT. Match the spelling before
# shlex removes escapes or quotes from the name. Only the outer value quotes
# can be removed; every byte inside them must already be literal.
_PLAIN_CHARS = r"A-Za-z0-9_./:=,@%+\-"
_LITERAL_STORE = re.compile(
    r"(?P<name>[A-Za-z][A-Za-z0-9_]*)"
    r"(?P<index>\[(?:[0-9]+|\$(?P<index_name>[A-Za-z_][A-Za-z0-9_]*))\])?="
    rf"""(?P<value>'[{_PLAIN_CHARS} \t]*'|"[{_PLAIN_CHARS} \t]*"|[{_PLAIN_CHARS}]*)"""
)
_STORE_SEPARATOR = re.compile(r"[ \t]*(?:;[ \t]*)?[\n \t]*")
_STORE_OUTPUT = re.compile(r"[ \t]*>[ \t]*[A-Za-z0-9_./-]+")
_RUNNER_WORD = re.compile(
    r"(?<![\w.-])(?:pytest|py\.test|run_named_tests\.py)(?![\w.-])"
    # A runner attached to a short option: python -mpytest, git grep -Opytest.
    r"|(?<![\w-])-[A-Za-z]+(?:pytest|py\.test)(?![\w.-])"
)
# Quotes and backslashes the shell removes from a word before it runs, so ma""ke
# names make. The goals after it are unquoted in _raw_test_word.
_SHELL_GAP = r"[\"'\\]*"
_MAKE_WORD = re.compile(
    r"(?<![\w.-])(?:(?:g" + _SHELL_GAP + r")?" + _SHELL_GAP.join("make") + r"|\$\(MAKE\)|\$\{MAKE\})(?![\w.-])"
)
_SHELL_WORD = re.compile(r"""(?:[^\s"'()<>`]|"[^"]*"|'[^']*')+""")
_CASE_WORD = re.compile(r"(?<![\w-])case(?![\w-])")
# Stands in for a command or process substitution inside segment text, so
# shlex never parses substitution source; the substitution is scanned itself.
_SUBSTITUTION = "\x00"
_MAKE_VALUE_OPTIONS = frozenset(
    {
        "-C",
        "-f",
        "-I",
        "-o",
        "-W",
        "-E",
        "--directory",
        "--file",
        "--makefile",
        "--include-dir",
        "--old-file",
        "--what-if",
        "--assume-new",
        "--eval",
    }
)
_MAKE_SHORT_FLAGS = frozenset("bBdehikmnprRqsStvw")
_MAKE_LONG_FLAGS = frozenset({
    "--always-make", "--environment-overrides", "--help", "--ignore-errors",
    "--keep-going", "--no-keep-going", "--stop", "--just-print", "--dry-run",
    "--recon", "--print-data-base", "--question", "--no-builtin-rules",
    "--no-builtin-variables", "--silent", "--quiet", "--print-directory",
    "--no-print-directory", "--touch", "--version", "--warn-undefined-variables", "--trace",
})
_MAKE_NUMERIC_OPTIONS = frozenset({"--jobs", "--load-average", "--max-load"})
# GNU make's optional numeric values: -j/--jobs take digits; -l/--load-average/--max-load take a decimal.
_MAKE_JOBS_VALUE = re.compile(r"[0-9]+")
_MAKE_LOAD_VALUE = re.compile(r"[0-9]+(?:\.[0-9]+)?")
_MAKE_SOURCE_ENV = re.compile(r"(?<![\w${])(?:MAKEFILES|MAKEFLAGS|GNUMAKEFLAGS|MFLAGS)(?!\w)")
_ENV_VALUE_OPTIONS = frozenset({"-u", "--unset", "-C", "--chdir", "-S", "--split-string"})
_UV_VALUE_OPTIONS = frozenset(
    {
        "--allow-insecure-host",
        "--build-constraints",
        "--color",
        "--config-setting",
        "--config-settings-package",
        "--project",
        "-p",
        "--directory",
        "-C",
        "-w",
        "--python",
        "--python-preference",
        "--python-platform",
        "--python-version",
        "--default-index",
        "--extra-index-url",
        "--find-links",
        "--index",
        "--index-strategy",
        "--index-url",
        "--keyring-provider",
        "--link-mode",
        "--with",
        "--with-editable",
        "--with-requirements",
        "--env-file",
        "--config-file",
        "--cache-dir",
        "--script-shell",
        "--package",
        "--extra",
        "--no-extra",
        "--group",
        "--no-group",
        "--only-group",
        "--no-install-package",
        "--no-build-isolation-package",
        "--prerelease",
        "--reinstall-package",
        "--resolution",
        "--exclude-newer",
        "--exclude-newer-package",
        "--fork-strategy",
        "--no-binary-package",
        "--no-build-package",
        "--no-editable-package",
        "--no-sources-package",
        "--refresh-package",
        "--upgrade-group",
        "--upgrade-package",
        "-P",
        "-f",
        "-i",
    }
)


def _repo_root() -> Path:
    return Path(os.environ.get("CLAUDE_PROJECT_DIR") or os.getcwd())


def _policy_roots(workdir: Path | None) -> list[Path]:
    """Directories whose ledger governs a shell call, project root first.

    The project root governs as it did before payload directories were read. A
    payload working directory adds itself and each parent up to its repository
    root (the first holding ``.git``), so a subdirectory without a ledger of its
    own cannot drop a ``remote_only`` ledger declared at the repository root.
    Nothing above that repository root, or above a working directory outside
    any repository, is consulted [SECD-05].
    """
    roots = [_repo_root()]
    if workdir is None:
        return roots
    try:
        start = workdir.resolve()
    except (OSError, RuntimeError):
        start = workdir
    chain: list[Path] = []
    for directory in (start, *start.parents):
        chain.append(directory)
        try:
            if (directory / ".git").exists():
                break
        except OSError:
            continue
    else:
        chain = [start]
    roots.extend(directory for directory in chain if directory not in roots)
    return roots


def _governing_policy(workdir: Path | None) -> tuple[Path, str, str | None]:
    """``(root, mode, ledger_error)`` of the first root whose ledger enforces routing.

    The strictest ledger wins and no later root can relax an earlier one, so
    the lane allowance and the audit receipt stay keyed to the project root
    whenever it enforces.
    """
    roots = _policy_roots(workdir)
    for root in roots:
        mode, ledger_error = _execution_policy(root)
        if mode in {"remote_only", "ledger_unreadable"}:
            return root, mode, ledger_error
    return roots[0], "local_ok", None


def _execution_policy(root: Path) -> tuple[str, str | None]:
    """An absent ledger opts out; a faulty present ledger never opts out."""
    for name in _MANIFEST_NAME_PRECEDENCE:
        candidate = root / name
        try:
            raw = candidate.read_bytes()
        except FileNotFoundError as exc:
            if not candidate.is_symlink():
                continue
            return "ledger_unreadable", f"{candidate}: {exc}"
        except OSError as exc:
            return "ledger_unreadable", f"{candidate}: {exc}"
        try:
            data = json.loads(raw.decode("utf-8"))
        except (ValueError, RecursionError) as exc:
            return "ledger_unreadable", f"{candidate}: {exc}"
        if not isinstance(data, dict):
            return "ledger_unreadable", f"{candidate}: expected a JSON object"
        if data.get("execution_mode") == "remote_only":
            return "remote_only", None
        return "local_ok", None
    return "local_ok", None


def _execution_mode(root: Path) -> str:
    return _execution_policy(root)[0]


def _is_remote_gate_context(root: Path) -> bool:
    """Bind a lane marker to the dispatcher's provenance and shallow base.

    These are plain file reads, not a remote-host switch. The dispatching
    workstation's remote-gate.env rules out a sandbox allowance. The gate
    clone runs make directly with invoking hooks disabled, so its marker is
    not evidence of a harness running remotely.
    """
    root = root.resolve()
    if (root / ".workbay/remote-gate.env").exists():
        return False
    for parent in (root, *root.parents):
        try:
            if (parent / ".workbay-lane-sandbox").read_text(encoding="utf-8") != f"lane_key={parent.name}\n":
                continue
            provenance = (parent / ".workbay-source-provenance").read_text(encoding="utf-8")
            bases = [line.partition("=")[2] for line in provenance.splitlines() if line.startswith("sandbox_base_commit=")]
            if len(bases) != 1 or re.fullmatch(r"[0-9a-f]{40}|[0-9a-f]{64}", bases[0]) is None:
                continue
            if (parent / ".git/shallow").read_text(encoding="utf-8") == bases[0] + "\n":
                return True
        except (OSError, ValueError):
            continue
    return False


class _Segment:
    """One simple command: shlex text, verbatim source, heredocs and substitutions."""

    __slots__ = (
        "bodies", "from_prior", "make_stdin_unprovable", "opaque", "raw", "read_only_make", "substitutions", "text",
        "upstream",
    )

    def __init__(self) -> None:
        self.text: list[str] = []
        self.raw: list[str] = []
        self.bodies: list[str] = []
        self.substitutions: list[list[_Segment]] = []
        # Earlier stages of the same pipeline: their output is this stdin.
        self.upstream: list[_Segment] = []
        # Set for expansions the lexer does not split into commands:
        # arithmetic, expanding heredoc bodies, and substitutions holding case.
        self.opaque = False
        self.make_stdin_unprovable = False
        # Set on the stand-in for a stdin that is the earlier text itself; see _PRIOR_STDIN.
        self.from_prior = False
        # Set when this segment's own make call has only read-only goals with documented arguments.
        self.read_only_make = False

    def add(self, text: str, raw: str | None = None) -> None:
        self.text.append(text)
        self.raw.append(text if raw is None else raw)


_Heredoc = tuple[_Segment, str, bool, bool]
_AMBIGUOUS_QUOTE = re.compile(r"\$(?:'|\\\n)")
_DOUBLE_QUOTE_BOUNDARY = re.compile(r'["\\$`]')
# Stands in for the earlier text where a shell reads a produced file on stdin. The scan merges the earlier
# text itself, so copying it into every reader's text would make a run of readers quadratic.
_PRIOR_STDIN = "\x01prior-stdin\x01"


def _arithmetic_end(command: str, index: int) -> int:
    """Return the index after the ``))`` closing an arithmetic form."""
    depth = 2
    while index < len(command):
        if command[index] == "(":
            depth += 1
        elif command[index] == ")":
            depth -= 1
            if depth == 0:
                return index + 1
        index += 1
    raise ValueError("unterminated arithmetic expansion")


def _lex_heredoc_operator(command: str, index: int, segment: _Segment, pending: list[_Heredoc]) -> int:
    """Record a ``<<`` here-document; its body is read after the next newline."""
    start = index
    index += 2
    strip_tabs = command.startswith("-", index)
    if strip_tabs:
        index += 1
    while index < len(command) and command[index] in " \t":
        index += 1
    delimiter: list[str] = []
    quoted = False
    quote: str | None = None
    while index < len(command):
        char = command[index]
        if quote is not None:
            if char == quote:
                quote = None
            else:
                delimiter.append(char)
            index += 1
            continue
        if char in "'\"":
            quote = char
            quoted = True
            index += 1
            continue
        if char == "\\" and index + 1 < len(command):
            quoted = True
            delimiter.append(command[index + 1])
            index += 2
            continue
        if char in " \t\n;|&<>()":
            break
        delimiter.append(char)
        index += 1
    # Keep the redirect in raw text, but it is not a command argument.
    segment.add(" ", command[start:index])
    if delimiter:
        pending.append((segment, "".join(delimiter), strip_tabs, not quoted))
    return index


def _read_heredoc_bodies(command: str, index: int, pending: list[_Heredoc], *, strict_quotes: bool) -> int:
    """Attach here-document bodies to the segments that declared them."""
    for segment, delimiter, strip_tabs, expands in pending:
        lines: list[str] = []
        while index < len(command):
            newline = command.find("\n", index)
            end = len(command) if newline < 0 else newline
            line = command[index:end]
            index = end + 1 if newline >= 0 else len(command)
            if (line.lstrip("\t") if strip_tabs else line) == delimiter:
                break
            lines.append(line)
        body = "\n".join(lines)
        segment.bodies.append(body)
        if expands:
            if strict_quotes and _AMBIGUOUS_QUOTE.search(body):
                raise _NeedsRawScan
            if "$(" in body or "`" in body:
                segment.opaque = True
    pending.clear()
    return index


def _lex_substitution(command: str, index: int, segment: _Segment, nesting: int, *, strict_quotes: bool) -> int:
    """Lex ``$(...)``, ``<(...)``, ``>(...)``, backquotes or ``$((...))``."""
    if command.startswith("$((", index):
        end = _arithmetic_end(command, index + 3)
        segment.add(command[index:end])
        segment.opaque = True
        return end
    if command[index] == "`":
        end = index + 1
        while end < len(command) and command[end] != "`":
            end += 2 if command[end] == "\\" else 1
        if end >= len(command):
            raise ValueError("unterminated backquote substitution")
        inner, _ = _lex(
            re.sub(r"\\([\\`$])", r"\1", command[index + 1 : end]),
            nesting=nesting + 1, strict_quotes=strict_quotes,
        )
        end += 1
    else:
        inner, end = _lex(command, index + 2, closer=True, nesting=nesting + 1, strict_quotes=strict_quotes)
        if command[index] == "$" and command[index + 2 : end - 1] == "MAKE":
            segment.add(command[index:end])
            return end
        if command[index] == ">":
            # An output process substitution reads what the outer command writes.
            for item in inner:
                item.upstream = [segment, *item.upstream]
    segment.substitutions.append(inner)
    # The closing-paren search does not model case patterns; keep such a
    # substitution away from the inert path rather than trust its bounds.
    if any(_CASE_WORD.search("".join(item.text)) for item in inner):
        segment.opaque = True
    segment.add(_SUBSTITUTION, command[index:end])
    return end


class _Lexer:
    """Scan state for one ``_lex`` call: the cursor, the open segment and quoting."""

    def __init__(self, command: str, index: int, *, closer: bool, nesting: int, strict_quotes: bool) -> None:
        self.command = command
        self.index = index
        self.closer = closer
        self.nesting = nesting
        self.strict_quotes = strict_quotes
        self.segments: list[_Segment] = []
        self.current = _Segment()
        self.pipeline: list[_Segment] = []
        self.pending: list[_Heredoc] = []
        self.quote: str | None = None
        self.word_started = False
        self.depth = 0
        self.heredoc_characters = 0
        self.quoted_characters = 0

    def finish(self) -> _Segment | None:
        """Close a non-empty segment; an empty one keeps its pipeline input."""
        if not "".join(self.current.raw).strip():
            return None
        finished = self.current
        self.segments.append(finished)
        self.current = _Segment()
        return finished

    def step(self) -> bool:
        """Consume one unit of input; True when a substitution's closing parenthesis ends the scan."""
        if self._quoting():
            return False
        return self._operator()

    def _escape(self) -> None:
        """Keep a backslash pair verbatim; a backslash-newline continuation adds nothing."""
        following = self.command[self.index + 1 : self.index + 2]
        if following != "\n":
            self.current.add(self.command[self.index] + following)
            if self.quote == '"':
                self.quoted_characters += 1 + len(following)
            self.word_started = True
        self.index += 2

    def _quoting(self) -> bool:
        """Consume quoted text, escapes, substitutions and comments; False for unquoted syntax."""
        command, char = self.command, self.command[self.index]
        if self.quote == "'":
            end = command.find("'", self.index)
            if end < 0:
                end = len(command)
                next_index = end
            else:
                self.quote = None
                next_index = end + 1
            self.quoted_characters += end - self.index
            self.current.add(command[self.index : next_index])
            self.index = next_index
            return True
        if (
            char == "$" and self.strict_quotes
            and _AMBIGUOUS_QUOTE.match(command, self.index)
            and (self.quote is None or command[self.index + 1] == "\\")
        ):
            raise _NeedsRawScan
        if char == "\\":
            self._escape()
            return True
        if char == "`" or command.startswith("$(", self.index):
            self.index = _lex_substitution(
                command, self.index, self.current, self.nesting, strict_quotes=self.strict_quotes
            )
            self.word_started = True
            return True
        if self.quote == '"':
            end = self.index + 1
            if char == '"':
                self.quote = None
            else:
                # Scan a literal run together. Revisit each escape and expansion boundary.
                boundary = _DOUBLE_QUOTE_BOUNDARY.search(command, end)
                end = boundary.start() if boundary else len(command)
                self.quoted_characters += end - self.index
            self.current.add(command[self.index:end])
            self.index = end
            return True
        if char == "#" and not self.word_started:
            newline = command.find("\n", self.index)
            self.index = len(command) if newline < 0 else newline
            return True
        if char in "'\"":
            self.quote = char
            self.current.add(char)
            self.word_started = True
            self.index += 1
            return True
        return False

    def _operator(self) -> bool:
        """Handle unquoted here-documents, substitutions and arithmetic; else the plain path."""
        command, index, char = self.command, self.index, self.command[self.index]
        if command.startswith("<<<", index):
            self.current.add("<<<")
            self.word_started = True
            self.index += 3
        elif command.startswith("<<", index):
            self.index = _lex_heredoc_operator(command, index, self.current, self.pending)
            if self.strict_quotes and _AMBIGUOUS_QUOTE.search(command, index, self.index):
                raise _NeedsRawScan
            self.word_started = True
        elif command.startswith(("<(", ">("), index):
            self.index = _lex_substitution(
                command, index, self.current, self.nesting, strict_quotes=self.strict_quotes
            )
            self.word_started = True
        elif command.startswith("((", index) and not self.word_started:
            end = _arithmetic_end(command, index + 2)
            self.current.add(command[index:end])
            self.current.opaque = True
            self.word_started = True
            self.index = end
        else:
            return self._plain(char)
        return False

    def _plain(self, char: str) -> bool:
        """Handle parentheses, blanks, redirections, separators and ordinary characters."""
        if self.closer and char == "(":
            self.depth += 1
        elif self.closer and char == ")":
            if self.depth == 0:
                self.index += 1
                return True
            self.depth -= 1
        if char in " \t\r\f\v":
            self.current.add(char)
            self.word_started = False
        elif char == "&" and (
            self.command[self.index - 1 : self.index] in {"<", ">"} or self.command.startswith(">", self.index + 1)
        ):
            self.current.add(char)
            self.word_started = True
        elif char in ";\n|&":
            self._separator(char)
            return False
        else:
            self.current.add(char)
            self.word_started = True
        self.index += 1
        return False

    def _separator(self, char: str) -> None:
        """Close the open segment at ``;``, a newline, ``|`` or ``&`` and link pipelines."""
        command, index = self.command, self.index
        pipe = char == "|" and not command.startswith("|", index + 1)
        if pipe and command.startswith("&", index + 1):
            self.index += 1
        elif char in "|&" and command.startswith(char, index + 1):
            self.index += 1
        finished = self.finish()
        if pipe:
            if finished is not None:
                self.pipeline.append(finished)
            self.current.upstream = list(self.pipeline)
        elif finished is not None or char != "\n":
            # A newline right after a pipe continues that pipeline.
            self.pipeline = []
            self.current.upstream = []
        self.word_started = False
        self.index += 1
        if char == "\n" and self.pending:
            body_start = self.index
            self.index = _read_heredoc_bodies(command, self.index, self.pending, strict_quotes=self.strict_quotes)
            self.heredoc_characters += self.index - body_start


class _ShellTextTooLarge(Exception):
    """The executable shell syntax exceeds the structural scan budget."""


class _NeedsRawScan(Exception):
    """Oversized input has no data boundary or uses ambiguous shell quoting."""


def _lex(
    command: str, index: int = 0, *, closer: bool = False, nesting: int = 0,
    syntax_limit: int | None = None, strict_quotes: bool = False,
) -> tuple[list[_Segment], int]:
    """Split shell text into simple-command segments.

    Separators are ``;``, ``&&``, ``||``, ``|``, ``&`` and newlines outside
    quotes. Here-document bodies are attached to their segment as data, and
    substitutions are lexed recursively. With ``closer`` the scan stops after
    the unmatched ``)`` that ends a substitution. Raises ValueError for a
    substitution that is unterminated or nested too deeply.
    """
    if nesting > _MAX_SUBSTITUTION_NESTING:
        raise ValueError("command substitution nested too deeply")
    if syntax_limit is not None and not any(marker in command for marker in ("<<", "'", '"')):
        raise _NeedsRawScan
    lexer = _Lexer(command, index, closer=closer, nesting=nesting, strict_quotes=strict_quotes)
    start = index
    while lexer.index < len(command):
        if lexer.step():
            lexer.finish()
            return lexer.segments, lexer.index
        # Heredoc bodies and quoted characters are data, not shell operators;
        # the complete words remain available for the command classifier.
        if syntax_limit is not None:
            syntax = lexer.index - start - lexer.heredoc_characters - lexer.quoted_characters
            if syntax > syntax_limit:
                raise _ShellTextTooLarge
    if closer:
        raise ValueError("unterminated command substitution")
    lexer.finish()
    return lexer.segments, len(command)


def _basename(token: str) -> str:
    return token.rsplit("/", 1)[-1]


def _command_name(token: str) -> str | None:
    """Return the name of a PATH-resolved or absolute command, else None."""
    if "/" not in token:
        return token
    if token.startswith("/"):
        return _basename(token)
    return None


def _split_option_value(tokens: list[str], index: int, options: frozenset[str]) -> int:
    """Advance over an option and its separate value where required."""
    token = tokens[index]
    if token in options:
        return min(index + 2, len(tokens))
    if any(token.startswith(option + "=") for option in options if option.startswith("--")):
        return index + 1
    return index + 1


def _strip_env(tokens: list[str], index: int) -> tuple[list[str], dict[str, str]]:
    """Remove env options and assignments, returning the launched argv."""
    assignments: dict[str, str] = {}
    working = list(tokens)
    cursor = index + 1
    while cursor < len(working):
        token = working[cursor]
        if token == "--":
            return working[cursor + 1 :], assignments
        split_string: str | None = None
        suffix_start = cursor + 1
        if token.startswith("-S") and token != "-S":
            split_string = token[2:]
        elif token in {"-S", "--split-string"}:
            if cursor + 1 >= len(working):
                return [], assignments
            split_string = working[cursor + 1]
            suffix_start = cursor + 2
        elif token.startswith("--split-string="):
            split_string = token.split("=", 1)[1]
        if split_string is not None:
            split_tokens = shlex.split(split_string, comments=False, posix=True)
            working = ["env", *split_tokens, *working[suffix_start:]]
            cursor = 1
            continue
        if token in _ENV_VALUE_OPTIONS:
            cursor = min(cursor + 2, len(working))
            continue
        if token.startswith("--unset=") or token.startswith("--chdir="):
            cursor += 1
            continue
        if token.startswith("-"):
            cursor += 1
            continue
        match = _ASSIGNMENT.fullmatch(token)
        if match:
            key, value = token.split("=", 1)
            assignments[key] = value
            cursor += 1
            continue
        return working[cursor:], assignments
    return [], assignments


def _strip_uv_run(tokens: list[str], index: int) -> list[str] | None:
    """Remove ``uv run`` and its options; None for any other uv subcommand."""
    index += 1
    while index < len(tokens) and tokens[index] != "run":
        if tokens[index].startswith("-"):
            index = _split_option_value(tokens, index, _UV_VALUE_OPTIONS)
            continue
        return None
    if index >= len(tokens):
        return None
    index += 1
    while index < len(tokens):
        token = tokens[index]
        if token == "--":
            return tokens[index + 1 :]
        if token == "--script":
            index += 1
            continue
        if token.startswith("--script="):
            return [token.split("=", 1)[1], *tokens[index + 1 :]]
        if not token.startswith("-"):
            return tokens[index:]
        index = _split_option_value(tokens, index, _UV_VALUE_OPTIONS)
    return []


def _skip_wrapper_options(
    tokens: list[str],
    index: int,
    *,
    value_options: frozenset[str] = frozenset(),
    short_flags: str = "",
    flag_options: frozenset[str] = frozenset(),
) -> int | None:
    """Consume known wrapper options; None for lookups and unknown forms.

    The exec/nice/timeout option rules mirror permission_audit's standalone
    wrapper scanner, including separate and attached option arguments.
    """
    while index < len(tokens):
        token = tokens[index]
        if token == "--":
            return index + 1
        if token in value_options:
            index += 2
            if index > len(tokens):
                return None
            continue
        if any(
            token.startswith(option + "=") if option.startswith("--") else token.startswith(option) and len(token) > 2
            for option in value_options
        ):
            index += 1
            continue
        if token in flag_options or (
            token.startswith("-") and len(token) > 1 and all(char in short_flags for char in token[1:])
        ):
            index += 1
            continue
        if token.startswith("-") and token != "-":
            return None
        return index
    return None


def _skip_exec_options(tokens: list[str], index: int) -> int | None:
    return _skip_wrapper_options(tokens, index, value_options=frozenset({"-a"}), short_flags="cl")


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
    duration_index = _skip_wrapper_options(
        tokens,
        index,
        value_options=frozenset({"-k", "--kill-after", "-s", "--signal"}),
        short_flags="vfp",
        flag_options=frozenset({"--preserve-status", "--foreground", "--verbose"}),
    )
    if duration_index is None or duration_index + 1 >= len(tokens):
        return None
    return duration_index + 1


def _skip_wrapper(tokens: list[str], index: int, wrapper: str) -> int | None:
    """Return the launched argv index for a transparent execution wrapper."""
    index += 1
    if wrapper == "timeout":
        return _skip_timeout_options(tokens, index)
    if wrapper == "nice":
        return _skip_nice_options(tokens, index)
    if wrapper == "exec":
        return _skip_exec_options(tokens, index)
    if wrapper == "nohup":
        return _skip_wrapper_options(tokens, index)
    if wrapper in {"time", "command"}:
        return _skip_wrapper_options(tokens, index, short_flags="p")
    if wrapper == "caffeinate":
        return _skip_wrapper_options(tokens, index, value_options=frozenset({"-t", "-w"}), short_flags="dimsu")
    if wrapper == "stdbuf":
        return _skip_wrapper_options(
            tokens, index, value_options=frozenset({"-i", "-o", "-e", "--input", "--output", "--error"})
        )
    if wrapper == "sudo":
        # --preserve-env is a flag; as a value option it would swallow the program word.
        return _skip_wrapper_options(
            tokens,
            index,
            value_options=frozenset(
                {
                    "-u",
                    "-g",
                    "-p",
                    "-C",
                    "-D",
                    "-r",
                    "-t",
                    "-T",
                    "-U",
                    "-R",
                    "--user",
                    "--group",
                    "--prompt",
                    "--close-from",
                    "--chdir",
                    "--role",
                    "--type",
                    "--command-timeout",
                    "--other-user",
                    "--chroot",
                }
            ),
            short_flags="AbEHiKknPSs",
            flag_options=frozenset(
                {
                    "--askpass",
                    "--background",
                    "--preserve-env",
                    "--set-home",
                    "--login",
                    "--remove-timestamp",
                    "--reset-timestamp",
                    "--non-interactive",
                    "--preserve-groups",
                    "--stdin",
                    "--shell",
                }
            ),
        )
    if wrapper == "doas":
        return _skip_wrapper_options(tokens, index, value_options=frozenset({"-u", "-a"}), short_flags="ns")
    if wrapper == "xargs":
        return _skip_wrapper_options(
            tokens,
            index,
            value_options=frozenset(
                {
                    "-n",
                    "-P",
                    "-I",
                    "-L",
                    "-s",
                    "-E",
                    "-d",
                    "--max-args",
                    "--max-procs",
                    "--replace",
                    "--max-lines",
                    "--max-chars",
                    "--eof",
                    "--delimiter",
                }
            ),
            short_flags="0rtpx",
            flag_options=frozenset({"--null", "--no-run-if-empty", "--verbose", "--interactive", "--exit"}),
        )
    return None


def _is_command_lookup(tokens: list[str]) -> bool:
    """``command -v``/``-V`` only resolve names; they never launch them."""
    for token in tokens[1:]:
        if not token.startswith("-") or token == "--":
            return False
        if "v" in token or "V" in token:
            return True
    return False


def _strip_prefixes(tokens: list[str]) -> tuple[list[str], dict[str, str], bool, bool]:
    """Strip assignments and execution wrappers.

    Returns the launched argv, the prefix assignments, whether every prefix
    was understood, and whether xargs appends stdin words to the argv. A
    known wrapper with an option form the parser does not model is not
    understood, so its segment is ``unknown``.
    """
    remaining = list(tokens)
    assignments: dict[str, str] = {}
    stdin_args = False
    while remaining:
        while remaining and _ASSIGNMENT.fullmatch(remaining[0]):
            key, value = remaining.pop(0).split("=", 1)
            assignments[key] = value
        if not remaining:
            break
        name = _command_name(remaining[0])
        if name == "env":
            remaining, env_assignments = _strip_env(remaining, 0)
            assignments.update(env_assignments)
            continue
        if name == "uv":
            launched = _strip_uv_run(remaining, 0)
            if launched is None:
                return remaining, assignments, _package_is_inert(remaining), stdin_args
            remaining = launched
            continue
        if name == "command" and _is_command_lookup(remaining):
            break
        if name in _WRAPPERS:
            wrapped_index = _skip_wrapper(remaining, 0, name)
            if wrapped_index is None:
                return remaining, assignments, False, stdin_args
            stdin_args = stdin_args or name == "xargs"
            remaining = remaining[wrapped_index:]
            continue
        break
    return remaining, assignments, True, stdin_args


def _export_bypass_value(tokens: list[str]) -> bool | None:
    """Return an updated export state for a standalone export segment."""
    if not tokens or tokens[0] != "export":
        return None
    state: bool | None = None
    for token in tokens[1:]:
        match = _ENV_ASSIGNMENT.fullmatch(token)
        if match:
            state = match.group(1) == "1"
    return state


class _MakeArgv:
    """One whole-argv parse shared by structural and bounded raw classification."""

    def __init__(self, command: list[str]) -> None:
        self.goals: list[str] = []
        self.directories: list[str] = []
        self.makefiles: list[str] = []
        self.include_dirs = False
        self.assignments: list[str] = []
        self.environment_overrides = False
        self.touch = False
        self.eval = False
        self.source_env = False
        self.dry_run = False
        self.unparsed: str | None = None
        index = 1
        options_ended = False
        while index < len(command):
            word = command[index]
            index += 1
            if not options_ended and word == "--":
                options_ended = True
                continue
            options: list[tuple[str, str | None]] = []
            if not options_ended and word.startswith("--"):
                option, equals, value = word.partition("=")
                if option in _MAKE_VALUE_OPTIONS:
                    if not equals:
                        if index == len(command):
                            self.unparsed = word
                            return
                        value = command[index]
                        index += 1
                    options.append((option, value))
                elif option in _MAKE_NUMERIC_OPTIONS:
                    pattern = _MAKE_JOBS_VALUE if option == "--jobs" else _MAKE_LOAD_VALUE
                    if not equals and index < len(command) and pattern.fullmatch(command[index]):
                        value = command[index]
                        index += 1
                    if (equals or value) and not pattern.fullmatch(value):
                        self.unparsed = word
                        return
                elif option in _MAKE_LONG_FLAGS and not equals:
                    options.append((option, None))
                else:
                    self.unparsed = word
                    return
            elif not options_ended and word.startswith("-") and word != "-":
                # Scan a single-dash cluster left to right. A required value
                # terminates it: the suffix is data, so -sCn never selects -n.
                cursor = 1
                while cursor < len(word):
                    letter = word[cursor]
                    cursor += 1
                    option = "-" + letter
                    if option in _MAKE_VALUE_OPTIONS:
                        value = word[cursor:]
                        if not value:
                            if index == len(command):
                                self.unparsed = word
                                return
                            value = command[index]
                            index += 1
                        options.append((option, value))
                        break
                    if letter in "jl":
                        # GNU make's optional value is the rest of the cluster, so an attached
                        # value ends it: -ln is load "n", never a dry run. A separated value is
                        # consumed only when numeric, and -j takes digits only.
                        pattern = _MAKE_JOBS_VALUE if letter == "j" else _MAKE_LOAD_VALUE
                        remainder = word[cursor:]
                        if remainder and letter == "j" and not pattern.fullmatch(remainder):
                            self.unparsed = word
                            return
                        if not remainder and index < len(command) and pattern.fullmatch(command[index]):
                            index += 1
                        break
                    elif letter in _MAKE_SHORT_FLAGS:
                        options.append((option, None))
                    else:
                        self.unparsed = word
                        return
            elif _ASSIGNMENT.fullmatch(word):
                self.assignments.append(word)
                self.source_env = self.source_env or word.partition("=")[0].rstrip("+") in {"MAKEFILES", "MAKEFLAGS", "GNUMAKEFLAGS", "MFLAGS"}
            else:
                self.goals.append(word)
            for option, value in options:
                if option in {"-C", "--directory"}:
                    self.directories.append(value or "")
                elif option in {"-f", "--file", "--makefile"}:
                    self.makefiles.append(value or "")
                elif option in {"-I", "--include-dir"}:
                    self.include_dirs = True
                elif option in {"-E", "--eval"}:
                    self.eval = True
                elif option in {"-n", "--just-print", "--dry-run", "--recon"}:
                    self.dry_run = True
                elif option in {"-e", "--environment-overrides"}:
                    self.environment_overrides = True
                elif option in {"-t", "--touch"}:
                    self.touch = True


def _make_arguments_allowed(argv: _MakeArgv, allowed: dict[str, str]) -> bool:
    if argv.environment_overrides or argv.touch:
        return False
    for assignment in argv.assignments:
        name, _, value = assignment.partition("=")
        if name not in allowed or not re.fullmatch(allowed[name], value):
            return False
    return True


def _package_is_inert(command: list[str]) -> bool:
    """Package operands name dependencies rather than Python test runners."""
    name = _command_name(command[0])
    args = command[1:]
    pip_actions = {"show", "list", "install", "download", "uninstall"}
    if name and re.fullmatch(r"python(?:\d+(?:\.\d+)*)?", name):
        index = 1
        while index < len(command):
            token = command[index]
            if token == "-m" and command[index + 1 : index + 2] == ["pip"]:
                args = command[index + 2 :]
                name = "pip"
                break
            if token == "-mpip":
                args = command[index + 1 :]
                name = "pip"
                break
            if token in {"-W", "-X"}:
                index += 2
            elif token.startswith("-") and token not in {"-c", "-m", "--"}:
                index += 1
            else:
                return False
    if name in {"pip", "pip3"}:
        # Only known global flags precede the action; unknown options stay fail-safe.
        while args and args[0] in {"-q", "-v", "--quiet", "--verbose", "--isolated", "--disable-pip-version-check"}:
            args = args[1:]
        return bool(args) and args[0] in pip_actions
    if name == "uv":
        index = 1
        while index < len(command) and command[index].startswith("-"):
            index = _split_option_value(command, index, _UV_VALUE_OPTIONS)
        args = command[index:]
        return bool(args) and (
            args[0] in {"add", "remove"}
            or (len(args) > 1 and args[0] == "pip" and args[1] in pip_actions - {"download"})
        )
    return False


def _is_loopback_destination(destination: str) -> bool:
    if destination.startswith("ssh://"):
        destination = urlsplit(destination).hostname or ""
    else:
        destination = destination.rsplit("@", 1)[-1]
        if destination.startswith("[") and destination.endswith("]"):
            # Bracketed IPv6 addresses are literal SSH hosts, not pathname globs.
            try:
                ipaddress.IPv6Address(destination[1:-1])
            except ValueError:
                return True
            destination = destination[1:-1]
    if _may_expand(destination) or _may_glob(destination) or "%" in destination:
        return True  # cannot prove the destination is remote
    hostname = socket.gethostname().lower().rstrip(".")
    host = destination.lower().rstrip(".")
    if not host or host in {"localhost", hostname, hostname.split(".", 1)[0]}:
        return True
    try:
        address = ipaddress.ip_address(host)
        mapped = address.ipv4_mapped if isinstance(address, ipaddress.IPv6Address) else None
        return address.is_loopback or address.is_unspecified or (
            mapped is not None and (mapped.is_loopback or mapped.is_unspecified)
        )
    except ValueError:
        # inet_aton is a local numeric parser: SSH also accepts shortened,
        # decimal and hexadecimal IPv4 forms such as 127.1 and 0x7f000001.
        try:
            address = ipaddress.IPv4Address(socket.inet_aton(host))
            return address.is_loopback or address.is_unspecified
        except OSError:
            return False


def _ssh_options(command: list[str]) -> tuple[str | None, list[tuple[str, str]], bool, list[str]]:
    """Parse local options, stopping at the remote command (including after --).

    Returns the destination, the options, whether every option was understood and the remote command words.
    """
    index = 1
    destination: str | None = None
    options: list[tuple[str, str]] = []
    value_options = frozenset({"-b", "-c", "-D", "-E", "-e", "-F", "-i", "-J", "-L", "-l", "-m", "-O", "-o", "-p", "-Q", "-R", "-S", "-W", "-w"})
    while index < len(command):
        token = command[index]
        if token == "--":
            index += 1
            if destination is None and index < len(command):
                destination = command[index]
                index += 1
            break
        if not token.startswith("-"):
            if destination is not None:
                break  # The remote command and everything after it are remote argv.
            destination = token
            index += 1
            continue  # OpenSSH also parses options immediately after the destination.
        option = token[:2]
        if option in value_options:
            if token == option:
                if index + 1 >= len(command):
                    return destination, options, False, []
                value = command[index + 1]
                index += 2
            else:
                value = token[2:]
                index += 1
            options.append((option, value))
            continue
        if len(token) > 1 and all(flag in "1246AaCfGgKkMNnqsTtVvXxYy" for flag in token[1:]):
            index += 1
            continue
        return destination, options, False, []
    return destination, options, True, command[index:]


def _ssh_is_remote(command: list[str], scan: _Scan | None = None) -> bool:
    destination, options, valid, _remote = _ssh_options(command)
    if not valid or destination is None:
        return False
    hostname_override: str | None = None
    for option, value in options:
        if option == "-F" and (_may_expand(value) or (scan is not None and _earlier_file(value, scan))):
            return False
        if option == "-o":
            key, _, setting = value.replace("=", " ", 1).partition(" ")
            # Auth paths and user names are data. These SSH options can run
            # command text on the workstation.
            if key.lower() in {"proxycommand", "localcommand", "knownhostscommand"} and _raw_test_word(setting):
                return False
            # OpenSSH keeps the first obtained value, including repeated -o.
            if key.lower() == "hostname" and hostname_override is None:
                hostname_override = setting.strip()
    return destination is not None and not _is_loopback_destination(hostname_override or destination)


def _python_runs_pytest(tokens: list[str]) -> bool:
    """Recognize python interpreter ``-m pytest`` with ordinary options."""
    index = 1
    while index < len(tokens):
        token = tokens[index]
        if token == "-m":
            return index + 1 < len(tokens) and tokens[index + 1] == "pytest"
        if not token.startswith("-"):
            return False
        if token in {"-W", "-X"}:
            index += 2
        else:
            index += 1
    return False


def _python_runs_named_runner(tokens: list[str]) -> bool:
    """Find run_named_tests.py as the Python script after interpreter options."""
    index = 1
    while index < len(tokens):
        token = tokens[index]
        if token == "--":
            index += 1
            break
        if token in {"-c", "-m"}:
            return False
        if token in {"-W", "-X"}:
            index += 2
            continue
        if token.startswith("-"):
            index += 1
            continue
        return token.endswith("run_named_tests.py")
    return index < len(tokens) and tokens[index].endswith("run_named_tests.py")


def _runs_host_tests(command: list[str]) -> bool:
    word = _basename(command[0])
    if word in {"pytest", "py.test"} or command[0].endswith("run_named_tests.py"):
        return True
    return word.startswith("python") and (_python_runs_pytest(command) or _python_runs_named_runner(command))


def _shell_command(tokens: list[str]) -> tuple[str, list[str]] | None:
    if not tokens or _command_name(tokens[0]) not in _SHELLS:
        return None
    # Only leading options select -c: after "--", "-" or the first script operand, -c is a script argument.
    index = 1
    while index < len(tokens):
        token = tokens[index]
        if token == "-c" or token == "--command":
            return (tokens[index + 1], tokens[index + 2 :]) if index + 1 < len(tokens) else None
        if token.startswith("-") and "c" in token[1:] and not token.startswith("--"):
            return (tokens[index + 1], tokens[index + 2 :]) if index + 1 < len(tokens) else None
        if token in {"--", "-"} or not token.startswith(("-", "+")):
            return None
        index += 2 if token in _SHELL_VALUE_OPTIONS else 1
    return None


def _git_is_inert(command: list[str]) -> bool:
    index = 1
    while index < len(command):
        token = command[index]
        if token in {"-C", "--git-dir", "--work-tree"}:
            index += 2
            continue
        if token in {"--no-pager", "-P", "--no-optional-locks"} or token.startswith(("--git-dir=", "--work-tree=")):
            index += 1
            continue
        if token.startswith("-"):
            return False
        break
    if index >= len(command) or command[index] not in _GIT_INERT_SUBCOMMANDS:
        return False
    # git grep -O/--open-files-in-pager runs the named pager.
    return command[index] != "grep" or not any(
        token.startswith(("-O", "--open-files-in-pager")) for token in command[index + 1 :]
    )


def _is_inert(command: list[str], scan: _Scan | None = None) -> bool:
    """Return True when the command word never executes its arguments."""
    name = _command_name(command[0])
    if _package_is_inert(command):
        return True
    if name == "ssh":
        return _ssh_is_remote(command, scan)
    if name in _INERT_COMMANDS:
        # printf -v NAME stores its text in a shell variable that a later segment can eval.
        return not (name == "printf" and any(token.startswith("-v") for token in command[1:]))
    if name == "rg":
        return not any(token.startswith("--pre") for token in command[1:])
    if name == "git":
        return _git_is_inert(command)
    if name == "gh":
        return len(command) > 1 and command[1] in {"issue", "pr"}
    if name == "orca":
        return len(command) > 2 and command[1] == "orchestration" and command[2] == "send"
    if name == "find":
        return not any(token in _FIND_EXEC_ACTIONS for token in command[1:])
    if name == "sort":
        return not any(token.startswith("--compress-program") for token in command[1:])
    if name == "command":
        return _is_command_lookup(command)
    return False


def _strip_shell_group_tokens(tokens: list[str]) -> list[str]:
    """Remove the shell syntax that leads a simple command, up to its command word."""
    result = list(tokens)
    if result[:1] == ["for"]:
        # The for header binds a variable; its body begins in a later do segment.
        return []
    while result:
        head = result[0]
        redirect = _LEADING_REDIRECT.match(head)
        if head in _RESERVED_WORDS | {"fi", "done", "esac"} or head in _FUNCTION_PARENS or _FUNCTION_HEADER.match(head):
            width = 1
        elif head == "case" and len(result) >= 4 and result[2] == "in" and _CASE_PATTERN.match(result[3]):
            width = 4
        elif (
            _CASE_PATTERN.match(head)
            and len(result) > 1
            and result[1] not in {")", "}", "fi", "done", "esac"}
            and not _REDIRECT_START.match(result[1])
        ):
            # A subshell's closing paren is followed by redirects at most, so a word after it opens a case arm.
            width = 1
        elif head == "function" and len(result) >= 2 and _FUNCTION_NAME.match(result[1]):
            width = 2
        elif redirect is not None:
            # A detached target is the next word, so that redirect takes two tokens.
            width = 1 if redirect.group(2) else 2
        else:
            break
        del result[:width]
    if result and result[0].startswith("(") and not result[0].startswith("$("):
        result[0] = result[0].lstrip("(")
    while result and result[-1] in {")", "}", ";"}:
        result.pop()
    if result and _basename(result[0]) not in _SHELLS and not result[-1].startswith("$("):
        last = result[-1]
        # Strip only closers this word leaves unbalanced: "x.py)" but not "{}".
        while last and last[-1] in ")}" and last.count(last[-1]) > last.count("(" if last[-1] == ")" else "{"):
            last = last[:-1]
        result[-1] = last
        if not result[-1]:
            result.pop()
    return result


_Route = tuple[str, str]
# What one reading of a text holds: a runner word, a runner word once quotes are removed, the first
# make goal that names a test target, and the first other make finding. Earlier words win a merge.
_Words = tuple["str | None", "str | None", "_Route | None", "_Route | None"]
_Readings = tuple[_Words, _Words]
_NO_READINGS: _Readings = ((None, None, None, None), (None, None, None, None))


def _merge_readings(first: _Readings, second: _Readings) -> _Readings:
    """The words of the text ``first`` followed by the text ``second``."""
    (joined_a, printed_a), (joined_b, printed_b) = first, second
    return (
        tuple(a if a is not None else b for a, b in zip(joined_a, joined_b)),  # type: ignore[return-value]
        tuple(a if a is not None else b for a, b in zip(printed_a, printed_b)),  # type: ignore[return-value]
    )


def _raw_test_word(
    command: str, *, include_default_make: bool = False, deny_unlisted_make: bool = True,
    prior: _PriorText | None = None,
) -> tuple[str, str] | None:
    """Find a test-run word in text whose shape the parser could not prove.

    This scan never treats text as proof of an audited bypass. It returns only
    the matched word and route, never the surrounding text. With ``prior`` the
    text is read as following the earlier text the scan has collected, without
    reading that text again.
    """
    readings = _text_words(command, include_default_make=include_default_make, deny_unlisted_make=deny_unlisted_make)
    if prior is not None:
        readings = _merge_readings(prior.words(include_default_make, deny_unlisted_make), readings)
    found: _Route | None = None
    for runner, stripped, target, other in readings:
        word = runner or stripped
        candidate = (word, "test-files") if word is not None else (target if target is not None else other)
        if candidate is not None:
            # Both readings refuse. Prefer a named route for the message,
            # instead of a partial/printed-escape word's generic route.
            if candidate[1] != "test-files":
                return candidate
            if found is None:
                found = candidate
    return found


def _text_words(command: str, *, include_default_make: bool, deny_unlisted_make: bool) -> _Readings:
    """The words of the two readings of a text: with continuations joined, and with whitespace escapes printed."""
    # The shell deletes each backslash-newline pair before it splits words, as it
    # does quotes and backslashes, so a continuation can split a make or runner
    # word. Parse normalized text: an unfinished pre-continuation token is not
    # a make goal and must not mask the joined goal or refuse inert help.
    joined = re.sub(r"\\\r?\n", "", command)
    # printf/echo can print whitespace escapes before a literal runner word.
    # Unknown readers of that produced text must see the same word boundary.
    printed_whitespace = re.sub(r"\\[nrt]", " ", joined)
    first, second = (
        _test_word_in(text, include_default_make=include_default_make, deny_unlisted_make=deny_unlisted_make)
        for text in (joined, printed_whitespace)
    )
    return first, second


def _test_word_in(command: str, *, include_default_make: bool = False, deny_unlisted_make: bool = True) -> _Words:
    """Scan one reading of the text for a runner word or a make goal."""
    # Quote concatenation and backslashes split a runner name (py""test), so the
    # text without them is matched as well.
    runner = _RUNNER_WORD.search(command)
    stripped = None if runner is not None else _RUNNER_WORD.search(re.sub(r"[\"'\\]", "", command))
    if runner is not None or stripped is not None:
        # A runner word decides the reading, so the make goals after it cannot change the result.
        return (runner.group() if runner else None, stripped.group() if stripped else None, None, None)
    target, other = _make_words(command, include_default_make=include_default_make, deny_unlisted_make=deny_unlisted_make)
    return None, None, target, other


def _make_goal_name(goal: str) -> str:
    return re.sub(r"^(?:\./)+", "", goal)


def _make_words(command: str, *, include_default_make: bool, deny_unlisted_make: bool) -> tuple["_Route | None", "_Route | None"]:
    """The first test-target goal and the first other finding among the make words of one reading."""
    found: _Route | None = None
    for make in _MAKE_WORD.finditer(command):
        # A quote can close outside this make word (printf '%s ' 'make' 'test'), so
        # the tail is read two ways. Quote-grouped words keep a quoted argv word
        # whole, so make options and assignments still consume their values
        # instead of turning a directory named test into a goal. Plain words
        # cannot merge a goal into a quote that closes elsewhere. A goal from
        # either reading counts. Parentheses and backquotes delimit substitution
        # words, and each goal loses its quotes and backslashes, as the shell does.
        tail = re.split(r"[;|&\n]", command[make.end() :], maxsplit=1)[0]
        if "<" in tail or ">" in tail:
            # Redirect targets are shell data, but goals after the redirect
            # still belong to make. Reuse the redirect parser for quoted
            # targets and adjacent fd numbers. Unbalanced raw quotes retain
            # the conservative two readings below.
            try:
                redirect_segment = _Segment()
                redirect_segment.add(tail)
                redirects = _RedirectCommand(redirect_segment)
                if not redirects.malformed:
                    tail = " ".join(shlex.quote(word) for word in redirects.argv)
            except ValueError:
                pass
        readings = (
            [re.sub(r"[\"'\\]", "", word) for word in _SHELL_WORD.findall(tail)],
            [re.sub(r"[\"'\\]", "", word) for word in re.findall(r"[^\s()<>`]+", tail)],
        )
        for words in readings:
            argv = _MakeArgv([make.group(), *words])
            if argv.unparsed is not None or argv.makefiles or argv.eval or argv.source_env:
                # A known goal can improve the suggested route on a refusal;
                # it never authorizes an unparsed argv or alternate source.
                target = next((goal for goal in argv.goals if goal in _TEST_TARGETS), None)
                if target is not None:
                    return (target, target), found
                if found is None:
                    found = (make.group(), "test-files")
                continue
            if include_default_make and not argv.goals and not argv.dry_run:
                if found is None:
                    found = (make.group(), "test-files")
                continue
            for goal in argv.goals:
                # A goal the shell expands or globs may select a test target at run time.
                if found is None and (_may_expand(goal) or _may_glob(goal)):
                    found = (goal, "test-files")
                elif deny_unlisted_make and _make_goal_name(goal) in _METADATA_MAKE_ARGS:
                    # Even a dry run can expand recipe text. Raw readings cannot prove it.
                    if found is None:
                        found = (goal, "test-files")
                elif not argv.dry_run and (
                    # Read-only goals need the structural, invocation-wide proof; raw text has neither.
                    goal in _TEST_TARGETS or (deny_unlisted_make and goal not in _INERT_MAKE_GOALS)
                ):
                    # The test table chooses message wording, never permission.
                    if goal in _TEST_TARGETS:
                        return (goal, goal), found
                    if found is None:
                        found = (goal, "test-files")
    return None, found


_Finding = tuple[str, str, "str | None", str]


class _Names:
    """Basenames of produced paths.

    The hook tracks no cd, so a path whose basename was produced under another spelling may name the same
    file. Two absolute paths with different directories cannot, so an absolute path matches only a name
    that was produced under a relative path.
    """

    def __init__(self, parent: _Names | None = None) -> None:
        self.every = set(parent.every) if parent is not None else set()
        self.relative = set(parent.relative) if parent is not None else set()
        self.makefile_fragment = parent.makefile_fragment if parent is not None else False

    def add(self, path: str) -> None:
        name = _basename(path)
        self.every.add(name)
        if not path.startswith("/"):
            self.relative.add(name)
        if path.endswith(".mk") or path.startswith("Makefile.d/") or "/Makefile.d/" in path:
            self.makefile_fragment = True

    def may_hold_makefile(self) -> bool:
        """True when a produced path may be a makefile make reads implicitly or includes."""
        return self.makefile_fragment or not _IMPLICIT_MAKEFILES.isdisjoint(self.every)

    def may_alias(self, path: str) -> bool:
        """True when the path's basename was produced under another path; "", "." and ".." name no file."""
        name = _basename(path)
        return name not in {"", ".", ".."} and name in (self.relative if path.startswith("/") else self.every)


class _PriorText:
    """The text earlier segments printed or wrote, and facts about it that later segments reuse.

    Segments only append parts, and every scan rewinds to its starting mark when it ends. Each fact is
    folded once per part, so a long run of segments that read the earlier text costs time linear in the
    command, instead of a rescan of the whole earlier text for every reader.
    """

    def __init__(self) -> None:
        self.parts: list[str] = []
        self._unquoted: list[str] = []
        self._joined: str | None = None
        self._unquoted_joined: str | None = None
        self._folds: dict[object, list] = {}

    def append(self, text: str) -> None:
        self.parts.append(text)
        self._joined = self._unquoted_joined = None

    def mark(self) -> int:
        return len(self.parts)

    def rewind(self, mark: int) -> None:
        """Drop the parts appended after ``mark`` and every fact folded from them."""
        if len(self.parts) > mark:
            del self.parts[mark:]
            del self._unquoted[mark:]
            for folded in self._folds.values():
                del folded[mark:]
            self._joined = self._unquoted_joined = None

    def text(self) -> str:
        if self._joined is None:
            self._joined = "\n".join(self.parts)
        return self._joined

    def unquoted(self) -> str:
        """The text with the quotes and backslashes the shell removes taken out."""
        if self._unquoted_joined is None:
            while len(self._unquoted) < len(self.parts):
                self._unquoted.append(re.sub(r"[\"'\\]", "", self.parts[len(self._unquoted)]))
            self._unquoted_joined = "\n".join(self._unquoted)
        return self._unquoted_joined

    def fold(self, key: object, summarize: Callable[[str], Any], merge: Callable[[Any, Any], Any], empty: Any) -> Any:
        """``summarize`` each part once and ``merge`` the results in order; a part is never summarized twice."""
        folded = self._folds.setdefault(key, [])
        while len(folded) < len(self.parts):
            summary = summarize(self.parts[len(folded)])
            folded.append(merge(folded[-1], summary) if folded else summary)
        return folded[-1] if folded else empty

    def matches(self, pattern: re.Pattern) -> bool:
        """True when the pattern matches inside any part. Patterns used here cannot match across the newline between parts."""
        return self.fold(pattern, lambda part: pattern.search(part) is not None, lambda a, b: a or b, False)

    def words(self, include_default_make: bool, deny_unlisted_make: bool) -> _Readings:
        return self.fold(
            ("words", include_default_make, deny_unlisted_make),
            lambda part: _text_words(part, include_default_make=include_default_make, deny_unlisted_make=deny_unlisted_make),
            _merge_readings,
            _NO_READINGS,
        )


class _Scan:
    """Findings ``(reason, target, via, word)`` plus unparseable-text errors."""

    def __init__(self) -> None:
        self.findings: list[_Finding] = []
        self.make_cwd: Path | None = None
        self.parse_errors: list[str] = []
        self.text_executor = False
        self.text_executor_via: str | None = None
        # Set by any unbypassed text executor, even after a bypassed one marked first.
        self.text_executor_unbypassed = False
        # Normalized output-redirect targets of the whole command, and the text earlier segments produced.
        self.written_files: set[str] = set()
        self.produced_words: set[str] = set()
        # The basenames of the written files and produced words.
        self.produced_names = _Names()
        self.prior = _PriorText()
        self.written_aliases: set[int] = set()
        self.file_production = _FileProduction()
        # The via of each make call admitted only by the read-only table, and every segment the scan
        # classified, nested scripts included. The invocation-wide read-only check reads both at the end.
        self.read_only_admissions: list[str | None] = []
        self.segments: list[tuple[_Segment, _RedirectCommand | None]] = []

    @property
    def prior_text(self) -> str:
        return self.prior.text()

    def add_produced_text(self, text: str) -> None:
        """Index each produced segment once; join its text only if a reader needs it."""
        self.prior.append(text)
        for item in _PRIOR_WORD_SPLIT.split(text):
            if item:
                word = _canonical_path(item)
                self.produced_words.add(word)
                self.produced_names.add(word)


def _mark_text_executor(scan: _Scan, via: str | None) -> None:
    """Record a segment that runs stored text; the first mark sets the via, an unbypassed mark always counts."""
    if not scan.text_executor:
        scan.text_executor = True
        scan.text_executor_via = via
    if via is None:
        scan.text_executor_unbypassed = True


def _stored_runner_word(text: str) -> str | None:
    """Return the first runner or make word in the text, read as the shell would join it."""
    joined = re.sub(r"\\\r?\n", "", text)
    for reading in (text, joined, re.sub(r"[\"'\\]", "", joined)):
        word = _RUNNER_WORD.search(reading) or _MAKE_WORD.search(reading)
        if word is not None:
            return word.group()
    return None


def _record_unknown(
    scan: _Scan, text: str, via: str | None, *, parse_error: str | None = None,
    include_default_make: bool = False, deny_unlisted_make: bool = True, after_prior: bool = False
) -> None:
    """Refuse an ``unknown`` segment that names a test runner; allow the rest.

    With ``after_prior`` the segment runs text an earlier segment produced, so that text is scanned too.
    """
    match = _raw_test_word(
        text, include_default_make=include_default_make, deny_unlisted_make=deny_unlisted_make,
        prior=scan.prior if after_prior else None,
    )
    if match is not None:
        word, target = match
        scan.findings.append(("unparseable" if parse_error is not None else _UNPARSED_SHAPE, target, via, word))
    elif parse_error is not None:
        scan.parse_errors.append(parse_error)


def _stdin_text(segment: _Segment) -> str:
    """Data a segment receives on stdin: pipe input, heredocs, here-strings."""
    parts: list[str] = []
    for item in segment.upstream:
        parts.append("".join(item.raw))
        parts.extend(item.bodies)
    parts.extend(segment.bodies)
    raw = "".join(segment.raw)
    if "<<<" in raw:
        parts.append(raw)
    return "\n".join(parts)


def _reads_prior(segment: _Segment) -> bool:
    """True when the segment's stdin is the earlier text, so its scan must merge that text."""
    return any(item.from_prior for item in segment.upstream)


def _segment_scan_text(segment: _Segment, tokens: list[str] | None) -> str:
    """Text an ``unknown`` segment may execute, including piped-in stdin."""
    parts: list[str] = []
    for item in (*segment.upstream, segment):
        parts.append("".join(item.raw))
        parts.extend(item.bodies)
    if tokens:
        parts.append(" ".join(tokens))
    return "\n".join(parts)


def _redirect_targets(text: str) -> frozenset[str]:
    """Normalized output-redirect targets: files the command may write before a later segment runs them."""
    return frozenset(_canonical_path(target) for target in _OUTPUT_REDIRECT.findall(text))


def _earlier_file(word: str, scan: _Scan) -> bool:
    """True when the word may name a file an earlier segment produced, or may expand to one."""
    if _may_expand(word):
        return True
    literal = word.lstrip("<")
    path = _canonical_path(literal)
    # A bare redirect operator names no file, and "." names the directory, not a file an earlier segment made.
    if not literal or path == ".":
        return False
    if path in scan.written_files:
        return True
    if _PRIOR_WORD_SPLIT.search(literal):
        # A quoted or escaped name holds a separator that the word split would cut, so match the whole name,
        # normalized like the produced side, and as a pattern when it may glob.
        unquoted = scan.prior.unquoted()
        if _may_glob(path):
            return re.search(_glob_pattern(path), unquoted) is not None
        return path in unquoted or literal in unquoted
    if _may_glob(path):
        return any(fnmatch.fnmatchcase(item, path) for item in scan.produced_words | scan.written_files)
    return path in scan.produced_words


def _may_alias_earlier_file(path: str, scan: _Scan) -> bool:
    """True when a path shares its basename with a produced name, so an earlier cd could make them one file.

    The hook cannot prove that sub/s and s are different files; only a name that was never produced stays
    outside the earlier text.
    """
    return scan.produced_names.may_alias(path)


def _glob_pattern(word: str) -> str:
    """Unanchored regex for a pathname pattern: * and ? do not cross a separator, and a bracket matches one character."""
    pattern: list[str] = []
    index = 0
    while index < len(word):
        char = word[index]
        if char == "*":
            pattern.append("[^/]*")
        elif char == "?":
            pattern.append("[^/]")
        elif char == "[" and "]" in word[index + 1 :]:
            index = word.index("]", index + 1)
            pattern.append("[^/]")
        else:
            pattern.append(re.escape(char))
        index += 1
    return "".join(pattern)


# Redirects retain their fd, operator and target independently of command argv.
_Redirect = tuple[int, str, str]
_FdSource = tuple[str, str]
_DESCRIPTOR_PATH = re.compile(r"/(?:dev/fd|proc/(?:self|thread-self)/fd)/([0-9]+)")
_STANDARD_DESCRIPTOR_PATHS = {"/dev/stdin": 0, "/dev/stdout": 1, "/dev/stderr": 2}
_RELATIVE_DESCRIPTOR_PATH = re.compile(r"(?:^|/)fd/[0-9]+$")
_REDIRECT_OPERATOR = re.compile(r"<<<|<<-|<<|<>|<&|>>|>\||>&|&>>|&>|[<>]")
_INPUT_OPERATORS = frozenset({"<", "<>", "<&"})
_PRODUCING_OPERATORS = frozenset({"<>", ">", ">>", ">|", "&>", "&>>"})


def _canonical_path(word: str) -> str:
    """Normalize a pathname, including POSIX's otherwise-preserved pair of leading slashes."""
    path = os.path.normpath(word)
    return "/" + path.lstrip("/") if path.startswith("/") else path


def _descriptor_fd(path: str) -> int | None:
    """Map a canonical, process-local descriptor operand to its fd; all other aliases are unproven."""
    if path in _STANDARD_DESCRIPTOR_PATHS:
        return _STANDARD_DESCRIPTOR_PATHS[path]
    match = _DESCRIPTOR_PATH.fullmatch(path)
    try:
        return int(match[1]) if match is not None else None
    except ValueError:
        # An unbounded fd number remains an unproven /dev/ or /proc/ operand.
        return None


def _unproven_device_path(path: str) -> bool:
    """Unknown device/proc operands and relative descriptor spellings cannot prove file provenance."""
    return path.startswith(("/dev/", "/proc/")) or _RELATIVE_DESCRIPTOR_PATH.search(path) is not None


class _FileProduction:
    """Incremental evidence from parsed earlier segments, excluding input-only redirect operands."""

    def __init__(self, parent: _FileProduction | None = None) -> None:
        self.paths = set(parent.paths) if parent is not None else set()
        self.words = set(parent.words) if parent is not None else set()
        self.names = _Names(parent.names if parent is not None else None)
        self.protected_writer = parent.protected_writer if parent is not None else False

    def add_path(self, path: str) -> None:
        self.paths.add(path)
        self.names.add(path)

    def add_word(self, word: str) -> None:
        self.words.add(word)
        self.names.add(word)

    def matches(self, path: str) -> bool:
        if _may_expand(path) or path in self.paths or path in self.words:
            return True
        return _may_glob(path) and any(fnmatch.fnmatchcase(item, path) for item in self.words | self.paths)

    def may_alias(self, path: str) -> bool:
        return self.names.may_alias(path)


def _redirect_word_end(text: str, start: int) -> int:
    """Find a Bash word boundary without interpreting quoted or escaped metacharacters."""
    index, quote = start, ""
    while index < len(text):
        char = text[index]
        if char == "\\" and quote != "'":
            index += 2
            continue
        if quote:
            if char == quote:
                quote = ""
        elif char in "'\"":
            quote = char
        elif text.startswith(("$(MAKE)", "${MAKE}"), index):
            index += 7
            continue
        elif char.isspace() or char in "|&;()<>":
            break
        index += 1
    return index


def _redirect_words(text: str) -> list[tuple[str, str, int, int]]:
    """Return (value, spelling, start, end), preserving fd/operator adjacency and quoting."""
    words: list[tuple[str, str, int, int]] = []
    index = 0
    while index < len(text):
        if text[index].isspace():
            index += 1
            continue
        start = index
        operator = _REDIRECT_OPERATOR.match(text, index)
        if operator:
            index = operator.end()
        elif text[index] in "|&;()":
            index += 1
        else:
            index = _redirect_word_end(text, index)
        raw = text[start:index]
        value = raw if operator or raw in "|&;()" else shlex.split(raw, comments=False, posix=True)[0]
        words.append((value, raw, start, index))
    return words


class _RedirectCommand:
    """The original segment, argv, redirect records and compound membership."""

    def __init__(self, segment: _Segment) -> None:
        self.segment = segment
        self.text = "".join(segment.text)
        self.legacy = shlex.split(self.text, comments=False, posix=True)
        self.words = _redirect_words(self.text)
        self.redirects: list[_Redirect] = []
        self.offsets: list[int] = []
        self.malformed = False
        self.groups: list[_RedirectGroup] = []
        self.argv = self._extract()

    def _extract(self) -> list[str]:
        """Extract all redirects before leading syntax is stripped; only adjacent bare digits name an fd."""
        spans: list[tuple[int, int]] = []
        index = 0
        while index < len(self.words):
            value, raw, start, end = self.words[index]
            if raw != value or _REDIRECT_OPERATOR.fullmatch(raw) is None:
                index += 1
                continue
            fd = 0 if raw.startswith("<") else 1
            if index and self.words[index - 1][1].isdigit() and self.words[index - 1][3] == start:
                fd, start = int(self.words[index - 1][1]), self.words[index - 1][2]
            if index + 1 >= len(self.words) or self.words[index + 1][1] in {"<", ">", "(", ")", "<&", "<>"}:
                self.malformed = True
                target = ""
            else:
                index += 1
                target, _spelling, _start, end = self.words[index]
            self.redirects.append((fd, raw, target))
            self.offsets.append(start)
            # Here-strings still use _stdin_text; heredocs and process substitutions are handled by _lex.
            if raw != "<<<":
                spans.append((start, end))
            index += 1
        chars = list(self.text)
        for start, end in spans:
            chars[start:end] = " " * (end - start)
        return shlex.split("".join(chars), comments=False, posix=True)

    def tokens(self) -> list[str]:
        """Input argv has no redirects; preserve existing output-only classification and reason codes."""
        records = [*self.redirects, *(record for group in self.groups for record in group.redirects)]
        return self.argv if any(op in _INPUT_OPERATORS for _fd, op, _target in records) else self.legacy


class _RedirectGroup:
    """A compound's range and redirects, plus exec state scoped to that compound."""

    def __init__(self, closer: str, first: int) -> None:
        self.closer = closer
        self.first = first
        self.last: int | None = None
        self.redirects: list[_Redirect] = []
        self.exec_fds: dict[int, _FdSource] = {}


def _compound_redirects(commands: list[_RedirectCommand | None]) -> None:
    """Attribute closer redirects to every command in balanced braces, subshells, conditionals and loops."""
    stack: list[_RedirectGroup] = []
    openers = {"{": "}", "(": ")", "if": "fi", "for": "done", "while": "done", "until": "done", "case": "esac"}
    for index, entry in enumerate(commands):
        if entry is None:
            continue
        words = entry.words
        for position, (word, raw, _start, _end) in enumerate(words):
            if word != raw:
                continue
            # Parentheses in a function header and case patterns do not close a subshell.
            if word == "(" and position and position + 1 < len(words) and words[position + 1][0] == ")":
                continue
            if word == ")" and position and words[position - 1][0] == "(":
                continue
            if word == ")" and stack and stack[-1].closer == "esac":
                continue
            keyword = position == 0 or words[position - 1][0] in {"{", "(", "then", "do", "else"}
            if word in openers and (keyword or word == "("):
                group = _RedirectGroup(openers[word], index)
                stack.append(group)
            elif word in {"}", ")", "fi", "done", "esac"} and (keyword or word in {"}", ")"}):
                if not stack or stack[-1].closer != word:
                    entry.malformed = bool(entry.redirects)
                    continue
                group = stack.pop()
                group.last = index
                # The redirect following a compound closer belongs to the compound, not to its last argv.
                # Stop at the next closer: nested compounds on one segment can have distinct stdin sources.
                limit = next(
                    (
                        start
                        for _word, spelling, start, _stop in words[position + 1 :]
                        if spelling in {"}", ")", "fi", "done", "esac"}
                    ),
                    len(entry.text),
                )
                group.redirects = [
                    record
                    for offset, record in zip(entry.offsets, entry.redirects)
                    if _end <= offset < limit
                ]
                for member in commands[group.first : index + 1]:
                    if member is not None:
                        member.groups.insert(0, group)
                kept = [
                    (offset, record)
                    for offset, record in zip(entry.offsets, entry.redirects)
                    if not _end <= offset < limit
                ]
                entry.offsets = [offset for offset, _record in kept]
                entry.redirects = [record for _offset, record in kept]
    for group in stack:
        for member in commands[group.first :]:
            if member is not None:
                member.groups.insert(0, group)


def _resolve_redirects(fds: dict[int, _FdSource], records: list[_Redirect]) -> bool:
    """Apply records left to right; return whether any fd source cannot be resolved."""
    unknown = False
    for fd, operator, target in records:
        if operator in {"<", "<>"}:
            path = _canonical_path(target) if target else ""
            alias = _descriptor_fd(path)
            source = fds.get(alias, ("unknown", "")) if alias is not None else ("file", path)
            fds[fd] = ("file", source[1]) if source[0] == "output" else source
            if not target:
                fds[fd] = ("unknown", "")
        elif operator in {"<&", ">&"}:
            if target == "-":
                fds[fd] = ("closed", "")
            elif target.isdigit():
                fds[fd] = fds.get(int(target), ("unknown", ""))
            else:
                fds[fd] = ("unknown", "")
        elif operator == "<<<":
            fds[fd] = ("inline", target)
        elif operator.startswith(">") or operator.startswith("&>"):
            path = _canonical_path(target)
            alias = _descriptor_fd(path)
            source = fds.get(alias, ("unknown", "")) if alias is not None else ("file", path)
            fds[fd] = ("output", source[1]) if source[0] in {"file", "output"} else source
            if operator.startswith("&>"):
                fds[2] = fds[fd]
        unknown = unknown or fds.get(fd, ("unknown", ""))[0] == "unknown"
    return unknown


def _segment_fds(entry: _RedirectCommand | None, persistent: dict[int, _FdSource]) -> tuple[dict[int, _FdSource], bool]:
    """Descriptors in force during expansion, before the segment's own redirects apply."""
    fds = {fd: ("inherited", "") for fd in (0, 1, 2)} | persistent
    if entry is None:
        return fds, False
    unknown = entry.malformed
    for group in entry.groups:
        unknown = _resolve_redirects(fds, group.redirects) or unknown
        fds.update(group.exec_fds)
        unknown = unknown or (group.last is None and bool(entry.redirects or group.exec_fds))
    return fds, unknown


def _command_fds(entry: _RedirectCommand, persistent: dict[int, _FdSource]) -> tuple[dict[int, _FdSource], bool]:
    """Combine outer exec state, outer-to-inner compound records, and this command's records."""
    fds, unknown = _segment_fds(entry, persistent)
    unknown = _resolve_redirects(fds, entry.redirects) or unknown
    tokens = _strip_shell_group_tokens(entry.argv)
    command, _assignments, _understood, _stdin_args = _strip_prefixes(tokens)
    commandless_exec = not command or (
        command[:1] == ["exec"] and _skip_exec_options([*command, _SUBSTITUTION], 1) == len(command)
    )
    if commandless_exec and "exec" in tokens and entry.redirects:
        # exec without argv changes this list's descriptors; a subshell's changes stay inside its group.
        scope = entry.groups[-1].exec_fds if entry.groups else persistent
        scope.update(fds)
    return fds, unknown


def _has_shell_reader(entry: _RedirectCommand | None) -> bool:
    """Only a launched shell, source or dot command is in the produced-text protection model."""
    if entry is None:
        return False
    try:
        tokens = _strip_shell_group_tokens(entry.argv)
        command, _assignments, _understood, _stdin_args = _strip_prefixes(tokens)
    except ValueError:
        return False
    if command[:1] == ["builtin"]:
        command = command[2:] if command[1:2] == ["--"] else command[1:]
    return bool(command) and _command_name(command[0]) in _SHELLS | {"source", "."}


def _remember_file_production(scan: _Scan, entry: _RedirectCommand | None, fds: dict[int, _FdSource]) -> None:
    """Index one earlier command once; reads do not turn trusted input into a produced file."""
    if entry is None:
        return
    records = [*entry.redirects, *(record for group in entry.groups for record in group.redirects)]
    outputs = [target for _fd, op, target in records if op in _PRODUCING_OPERATORS and target]
    for fd, op, target in records:
        if op == ">&" and target.isdigit():
            kind, backing = fds.get(fd, ("unknown", ""))
            if kind in {"file", "output"} and backing:
                outputs.append(backing)
    try:
        command, _assignments, _clean, _args = _strip_prefixes(_strip_shell_group_tokens(entry.argv))
    except ValueError:
        command = []
    if command and _command_name(command[0]) in {"tee", "cp", "mv", "install", "touch"}:
        outputs.extend(word for word in command[1:] if not word.startswith("-"))
    produced = scan.file_production
    for target in outputs:
        path = _canonical_path(target)
        produced.add_path(path)
        alias = _descriptor_fd(path)
        if alias is not None:
            scan.written_aliases.add(alias)
            kind, backing = fds.get(alias, ("unknown", ""))
            if kind in {"file", "output"} and backing:
                produced.add_path(_canonical_path(backing))
    # Preserve ordinary argv/tee/body evidence, but never index input-only redirect targets.
    for value in [*entry.argv, *outputs, *entry.segment.bodies]:
        produced.add_word(_canonical_path(value))
        for word in _PRIOR_WORD_SPLIT.split(value):
            if word:
                produced.add_word(_canonical_path(word))
    if outputs and _raw_test_word(_segment_scan_text(entry.segment, None)) is not None:
        produced.protected_writer = True


def _fail_closed_redirect(scan: _Scan, via: str | None) -> bool:
    """An unattributable redirect refuses only when an earlier writer produced protected text."""
    if not scan.file_production.protected_writer:
        return False
    match = _raw_test_word("", prior=scan.prior)
    if match is None:
        return False
    word, target = match
    finding = (_UNPARSED_SHAPE, target, via, word)
    if finding not in scan.findings:
        scan.findings.append(finding)
    return True


def _shell_reads_stdin(tokens: list[str]) -> bool:
    """A shell reads stdin as a script only without a file operand, or with -s or a lone -."""
    command, _assignments, _clean, _args = _strip_prefixes(tokens)
    if not command or _command_name(command[0]) not in _SHELLS:
        return False
    if _shell_command(command) is not None:
        # The -c classifier decides whether the script consumes its supplied stdin.
        return True
    index = 1
    while index < len(command):
        word = command[index]
        redirect = re.fullmatch(r"\d*(<<<|<<-|<<|<>|<&|>>|>\||>&|&>>|&>|[<>])(.*)", word)
        if redirect is not None:
            index += 1 if redirect.group(2) else 2
            continue
        if word == "-" or (word.startswith("-") and not word.startswith("--") and "s" in word[1:]):
            return True
        if word == "--":
            return index + 1 == len(command)
        if not word.startswith(("-", "+")):
            return False
        index += 2 if word in _SHELL_VALUE_OPTIONS else 1
    return True


def _shell_script_index(command: list[str]) -> int | None:
    """Locate the script operand; later words are arguments to that script."""
    index = 1
    options_ended = False
    while index < len(command):
        word = command[index]
        redirect = re.fullmatch(r"\d*(<<<|<<-|<<|<>|<&|>>|>\||>&|&>>|&>|[<>])(.*)", word)
        if redirect is not None:
            index += 1 if redirect.group(2) else 2
            continue
        if options_ended:
            return index
        if word == "--":
            options_ended = True
            index += 1
            continue
        if word == "-":
            return None
        if not word.startswith(("-", "+")):
            return index
        if word.startswith("-") and not word.startswith("--") and "s" in word[1:]:
            return None
        index += 2 if word in _SHELL_VALUE_OPTIONS else 1
    return None


def _earlier_script_file(word: str, scan: _Scan, fds: dict[int, _FdSource]) -> bool:
    """Use one provenance decision for script operands and descriptor-fed stdin."""
    path = _canonical_path(word)
    if path == "/dev/null":
        return False
    fd = _descriptor_fd(path)
    produced = scan.file_production
    if fd is None:
        if _unproven_device_path(path):
            return bool(produced.paths)
        return _earlier_file(path, scan) or _may_alias_earlier_file(path, scan)
    if path in scan.written_files or fd in scan.written_aliases:
        return True
    kind, target = fds.get(fd, ("unknown", ""))
    if kind == "closed":
        return False
    if kind == "inline":
        return _may_expand(target)
    if kind not in {"file", "output"}:
        return bool(produced.paths)
    backing = _canonical_path(target)
    if backing == "/dev/null":
        return False
    if _unproven_device_path(backing):
        return bool(produced.paths)
    return backing in scan.written_files or produced.matches(backing) or produced.may_alias(backing)


def _runs_earlier_text(command: list[str], segment: _Segment, scan: _Scan, fds: dict[int, _FdSource]) -> bool:
    """True when the segment runs a file an earlier segment produced, or input piped from one."""
    if not command:
        return False
    if _canonical_path(command[0]) in scan.written_files:
        return True
    if "/" in command[0] and (_earlier_file(command[0], scan) or _may_alias_earlier_file(_canonical_path(command[0]), scan)):
        return True
    name = _command_name(command[0])
    if name == "ssh":
        _destination, options, _valid, _remote = _ssh_options(command)
        return any(option == "-F" and _earlier_file(value, scan) for option, value in options)
    if name == "builtin" and len(command) > 1:
        # builtin source s runs s like source s; in builtin -- source s, "--" ends builtin's options.
        command = command[2:] if command[1] == "--" else command[1:]
        if not command:
            return False
        name = _command_name(command[0])
    if name in _SHELLS and _shell_command(command) is None:
        if segment.upstream:
            return True
        if _may_expand(_stdin_text(segment)):
            # A here-string such as "$(cat s)" is stdin, not a script argument.
            return True
        index = _shell_script_index(command)
        return index is not None and _earlier_script_file(command[index], scan, fds)
    if name in {"source", "."} and len(command) > 1:
        # In source -- s and . -- s, "--" ends the options, so the operand is the word after it.
        operands = command[2:] if command[1:2] == ["--"] else command[1:]
        return bool(operands) and _earlier_script_file(operands[0], scan, fds)
    return False


def _may_expand(word: str) -> bool:
    """True when the shell may expand text in this word, so it is not provably literal.

    Quotes are not tracked, so a single-quoted ``$`` is refused as well. That
    fails safe, and the audited override covers a literal command name.
    """
    return "$" in word or "`" in word or _SUBSTITUTION in word


def _may_glob(word: str) -> bool:
    """True when pathname expansion may rewrite this word into another name."""
    return any(char in word for char in "*?[")


def _may_glob_into_runner(word: str) -> bool:
    """True when pathname expansion may rewrite this program name into a runner name.

    Only the basename is tested: a literal basename keeps its own rule, and a glob
    in a directory part leaves that rule in place.
    """
    name = _basename(word)
    return _may_glob(name) and any(fnmatch.fnmatchcase(runner, name) for runner in _RUNNER_NAMES)


def _unproven_command_word(command: list[str], understood: bool) -> str | None:
    """Return a command word that may expand or glob into a runner at run time, or None.

    Once every prefix is understood only the first word names the program. A
    launcher the parser does not model may pass any later word to a program,
    so each of its words is checked.
    """
    if not command or command[0] in _MAKE_CALL_WORDS:
        return None
    launched = command if not understood and _command_name(command[0]) in _LAUNCHERS else command[:1]
    word = next((item for item in launched if _may_expand(item) or _may_glob_into_runner(item)), None)
    return None if word is None else word.replace(_SUBSTITUTION, "$(...)")


def _is_make_word(command: list[str]) -> bool:
    return _basename(command[0]) in {"make", "gmake"} or command[0] in _MAKE_CALL_WORDS


def _is_proven_inert(command: list[str], stdin_args: bool, clean: bool, scan: _Scan | None = None) -> bool:
    """True when the command never executes its arguments."""
    # After xargs only unconditionally inert commands stay inert: stdin words
    # could add an executing option the argv does not show.
    return clean and _is_inert(command, scan) and (not stdin_args or _command_name(command[0]) in _INERT_COMMANDS)


def _remote_dispatch_text(command: list[str], scan: _Scan) -> str | None:
    """The tracked dispatcher's build/submit test command is data for the VM."""
    script_index = 0
    if _command_name(command[0]) == "bash":
        operand = _shell_script_index(command)
        if operand is None:
            return None
        script_index = operand
    script = command[script_index]
    if script != "scripts/remote_agent.sh" or _earlier_file(script, scan):
        return None
    if command[script_index + 1 : script_index + 2] not in (["build"], ["submit"]):
        return None
    filtered = command[: script_index + 2]
    index = script_index + 2
    while index < len(command):
        word = command[index]
        if word == "--test-cmd":
            if index + 1 >= len(command):
                return None
            index += 2
        elif word.startswith("--test-cmd="):
            index += 1
        else:
            filtered.append(word)
            index += 1
    return " ".join(filtered)


def _reads_startup_file(command: list[str], assignments: dict[str, str], scan: _Scan) -> bool:
    """True when a shell reads a startup file, which runs before its script and may hold produced text."""
    if not command or _command_name(command[0]) not in _SHELLS:
        return False
    return (
        any(key.rstrip("+") in {"BASH_ENV", "ENV", "ZDOTDIR"} for key in assignments)
        # An export or earlier assignment can name the file the shell reads, as in export BASH_ENV=s; bash -c ...
        or scan.prior.matches(_STARTUP_ENV)
        or any(word in _STARTUP_FILE_OPTIONS for word in command[1:])
    )


def _local_ssh_command(command: list[str], scan: _Scan) -> str | None:
    """The remote command text of an ssh that may run on this host, else None.

    A loopback destination, or one the hook cannot prove remote, runs the command in a local shell. A
    non-loopback ssh stays inert by design, and options the parser does not model leave no command to scan.
    """
    if _command_name(command[0]) != "ssh" or _ssh_is_remote(command, scan):
        return None
    _destination, _options, valid, remote = _ssh_options(command)
    return " ".join(remote) if valid and remote else None


def _classify_shell_text(
    segment: _Segment,
    tokens: list[str],
    command: list[str],
    assignments: dict[str, str],
    depth: int,
    via: str | None,
    scan: _Scan,
    *,
    fds: dict[int, _FdSource],
    stdin_args: bool,
) -> bool:
    """Scan the script of a ``bash -c`` style command; False when it is not one.

    The remote command of an ssh that may run on this host is such a script: sshd hands it to a shell. It
    is handled only when its scan finds something. Otherwise the ssh line is still read as unknown text.
    """
    shell_command = _shell_command(command)
    ssh_text = _local_ssh_command(command, scan) if shell_command is None else None
    local_ssh = ssh_text is not None
    if local_ssh:
        shell_command = (ssh_text or "", [])
    if shell_command is None:
        return False
    shell_text, shell_args = shell_command
    if depth >= _MAX_SHELL_DEPTH or _SUBSTITUTION in shell_text:
        # The script is not scanned, so it may run stored text. Do not recurse further.
        _mark_text_executor(scan, via)
        return False
    stdin = _stdin_text(segment).replace(_PRIOR_STDIN, scan.prior_text)
    # Shell startup and stripped launchers can change cwd or environment
    # before the script runs. Only a plain shell -c inherits proven context.
    inherits_context = (
        not (local_ssh or assignments or stdin_args or segment.opaque)
        and _system_command(command[0]) in {"bash", "dash", "sh"}
        and _make_prefix_preserves_context(tokens, command, assignments)
        and command[1:2] in (["-c"], ["--command"])
        and not (os.environ.get("BASH_ENV") or os.environ.get("ENV"))
        and not scan.prior.matches(_MAKE_CONTEXT_CHANGE)
    )
    nested = _scan_command(
        shell_text, depth + 1, stdin=stdin, parent=scan,
        stdin_unprovable=segment.make_stdin_unprovable or bool(segment.upstream or segment.bodies),
        inherited_fds=dict(fds),
        make_cwd=scan.make_cwd if inherits_context else None,
    )
    scan.findings.extend(
        (reason, target, nested_via or via, word) for reason, target, nested_via, word in nested.findings
    )
    scan.parse_errors.extend(nested.parse_errors)
    scan.read_only_admissions.extend(nested.read_only_admissions)
    scan.segments.extend(nested.segments)
    if nested.text_executor_unbypassed:
        _mark_text_executor(scan, via)
    elif nested.text_executor:
        _mark_text_executor(scan, nested.text_executor_via or via)
    if local_ssh:
        return bool(nested.findings)
    if shell_args or assignments:
        # A script can execute positional arguments through eval,
        # shift or set even without a visible parameter expansion. A prefix
        # assignment can likewise hold the text that eval runs.
        _record_unknown(scan, _segment_scan_text(segment, tokens), via, after_prior=_reads_prior(segment))
    return True


@lru_cache(maxsize=1)
def _make_goal_closure() -> Any:
    path = Path(__file__).resolve().with_name("_make_goal_closure.py")
    spec = importlib.util.spec_from_file_location("_workbay_make_goal_closure", path)
    if spec is None or spec.loader is None:
        raise ImportError(f"cannot load {path}")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    hook_root = path.parents[2]

    def fragment_roots(cwd: Path) -> tuple[Path, ...]:
        return cwd, cwd / _MAKE_PAYLOAD, hook_root, hook_root / _MAKE_PAYLOAD

    class _LifecycleMakefile(module._File):
        def _file_statements(self, path, text):
            path = Path(os.path.abspath(path))
            if path.parent.name == "Makefile.d" and path.parent.parent in fragment_roots(self.cwd):
                digests = _SHIPPED_MAKE_FRAGMENT_SHA256.get(path.name)
                if digests and hashlib.sha256(text.encode()).hexdigest() not in digests:
                    raise module.Unproven(f"unverified shipped fragment {path}")
                if path.name == "review-pipeline.mk":
                    if path == self.cwd / "Makefile.d/review-pipeline.mk":
                        self._check_consumer_review_inputs()
                    # Model the pinned GNU make override define as a recursive
                    # definition. The ordinary effect checks cover its expansion.
                    text = text.replace("\noverride define _RP_PROBES\n", "\ndefine _RP_PROBES\n", 1)
            yield from super()._file_statements(path, text)

        def _check_consumer_review_inputs(self) -> None:
            inputs = {*self.values, *self.cli, *self.env}
            overridden = sorted(name for name in inputs | self.exports if name.startswith(("_RP_", "REVIEW_PIPELINE_")))
            if overridden:
                raise module.Unproven(f"unverified review-pipeline probe input {overridden[0]}")
            root = self._variable("JUDGE_ROOT", (), False, raw=True) if "JUDGE_ROOT" in inputs else ("",)
            if not module._SHELL_PATH.fullmatch(str(self.cwd)) or root not in {("",), (str(self.cwd),)}:
                raise module.Unproven("unverified consumer root for the shipped review-pipeline probes")
            # Review discovery uses git when JUDGE_ROOT is omitted.
            git_overrides = {"GIT_DIR", "GIT_WORK_TREE", "GIT_COMMON_DIR", "GIT_CONFIG_COUNT", "GIT_CONFIG_PARAMETERS"}
            if root == ("",) and (not (self.cwd / ".git").exists() or git_overrides & (self.env.keys() | self.exports)):
                raise module.Unproven("unverified git root for the shipped review-pipeline probes")
            # The source import root is reserved for the source layout.
            import_root = self.cwd / module._REVIEW_PACKAGE.parent
            if os.path.lexists(import_root) or self.proof.produced(str(import_root)):
                raise module.Unproven(f"unverified review-pipeline import root {import_root}")

        def visit(self, goal, visiting, done, depth) -> None:
            goal = _make_goal_name(goal)
            if goal not in _METADATA_MAKE_ARGS:
                super().visit(goal, visiting, done, depth)
                return
            self.budget.check(depth)
            if goal in done:
                return
            digests = _LIFECYCLE_RECIPE_SHA256.get(goal)
            if digests is None:
                raise module.Unproven(f"no shipped lifecycle recipe for {goal}")
            rules = self.rules.get(goal, ())
            if any(rule.unknown or rule.prerequisites for rule in rules):
                raise module.Unproven(f"unexpected prerequisite of {goal}")
            if len(rules) != 1:
                raise module.Unproven(f"{goal} requires one shipped lifecycle rule")
            (rule,) = rules
            if (
                rule.conditional or rule.double_colon or id(rule) not in self.required_recipes
                or goal not in self.phony or ".ONESHELL" in self.rules
                or hashlib.sha256("\n".join(rule.recipe).encode()).hexdigest() not in digests
            ):
                raise module.Unproven(f"unexpected recipe for {goal}")
            if goal in self.target_settings or any("%" in name for name in self.target_settings):
                raise module.Unproven(f"target-specific variables for {goal}")

            if self._variable("LIFECYCLE_PYTHON", (), False, raw=True) != ("$(call _LIFECYCLE_PROBE_PYTHON,LIFECYCLE_PYTHON,workbay_protocol)",):
                raise module.Unproven("unverified lifecycle interpreter selection")
            probe = self._variable("_LIFECYCLE_PROBE_PYTHON", (), False, raw=True)
            if len(probe) != 1 or hashlib.sha256(probe[0].encode()).hexdigest() != _LIFECYCLE_PROBE_SHA256:
                raise module.Unproven("unverified lifecycle interpreter probe")
            if goal != "maint-start" and self._variable("LIFECYCLE", (), False, raw=True) != (
                "$(LIFECYCLE_PYTHON) $(LIFECYCLE_RUNNER)",
            ):
                raise module.Unproven("unverified lifecycle dispatcher")
            # The runner lives beside the fragment in the consumer or source layout.
            sources = {Path(os.path.abspath(self.cwd / source)) for source in self.paths}
            runners = {
                str(root / "scripts/workbay_lifecycle")
                for root in fragment_roots(self.cwd)
                if root / "Makefile.d/lifecycle.mk" in sources
            }
            runner = self._variable("LIFECYCLE_RUNNER", (), False)
            if len(runner) != 1 or runner[0] not in runners or not all(
                module._SHELL_PATH.fullmatch(str(path)) for path in (self.cwd, runner[0])
            ):
                raise module.Unproven("unverified lifecycle runner path")
            for name, pattern in _METADATA_MAKE_ARGS[goal].items():
                if name not in self.cli and name not in self.env and name not in self.values:
                    continue
                value = self.cli.get(name, "")
                if self._variable(name, (), False) != (value,) or (name in self.cli and not re.fullmatch(pattern, value)):
                    raise module.Unproven(f"unverified lifecycle argument {name}")
            done.add(goal)

    # Extend only this hook's private parser instance. Its ordinary source
    # checks still cover Makefile selection, includes and parse-time effects.
    module._File = _LifecycleMakefile
    return module


_MAKE_CONTEXT_CHANGE = re.compile(r"(?:^|[;&|\n])\s*(?:cd|pushd|popd|export|unset|source|\.)\s")
_MAKE_CONTEXT_MUTATORS = frozenset({
    "cd", "pushd", "popd", "export", "unset", "source", ".", "builtin", "eval", "declare", "typeset",
    "local", "readonly", "read", "set", "alias", "unalias", "shopt", "enable", "hash", "trap",
})


def _system_command(word: str) -> str:
    """Recognize ordinary PATH commands and their system-path spellings."""
    prefix = "/usr/bin/" if word.startswith("/usr/bin/") else "/bin/"
    return word.removeprefix(prefix)


def _make_prefix_preserves_context(tokens: list[str], command: list[str], assignments: dict[str, str]) -> bool:
    """The wrapper parser retains only explicit scalar assignments and plain env."""
    return (
        tokens[-len(command):] == command
        and all(_ASSIGNMENT.fullmatch(word) or word == "env" for word in tokens[:-len(command)])
        and all(
            re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", name)
            and not _may_expand(value)
            and not _may_glob(value)
            and not any(char in value for char in "~{}")
            for name, value in assignments.items()
        )
    )


_MAKE_INCLUDE_LIMIT = 256


def _review_goals_named_by_consumer(cwd: Path) -> frozenset[str]:
    """Review goals named as a rule target in a makefile other than a pinned shipped fragment.

    A textual scan from the implicit makefiles through their include lines, not a parse. Variable
    and function references are masked, never expanded: a target they name names every goal, and
    an include they name is followed through the files its text can glob from the checkout. A
    line that only references may expand to a rule, as $(eval) may, so with either in use a goal
    mentioned outside a recipe, comment or plain prerequisite list is named. An unreadable
    makefile, a missing literal include, an include of only a reference, a load, a changed recipe
    prefix or too many files names every goal.
    """
    goals = frozenset(_REVIEW_MAKE_ARGS)
    pinned = {digest for digests in _SHIPPED_MAKE_FRAGMENT_SHA256.values() for digest in digests}
    pending = [(cwd / name, False) for name in ("GNUmakefile", "makefile", "Makefile")]
    seen: set[str] = set()
    named: set[str] = set()
    mentioned: set[str] = set()
    expands = False
    while pending:
        path, required = pending.pop()
        key = os.path.realpath(path)
        if key in seen:
            continue
        seen.add(key)
        if len(seen) > _MAKE_INCLUDE_LIMIT:
            return goals
        try:
            data = Path(key).read_bytes()
        except FileNotFoundError:
            if required:
                return goals
            continue
        except OSError:
            return goals
        if hashlib.sha256(data).hexdigest() in pinned:
            continue
        text = re.sub(r"\\\r?\n", " ", data.decode("utf-8", "surrogateescape"))
        if ".RECIPEPREFIX" in text:
            return goals
        expands = expands or re.search(r"\$[({]eval[\s)}]", text) is not None
        in_rule = False
        defining = 0
        for raw in text.splitlines():
            if in_rule and raw.startswith("\t"):
                continue
            line = re.sub(r"(?<!\\)#.*", "", raw).replace("\0", "")
            found = {goal for goal in goals if re.search(rf"(?<![\w./-]){goal}(?![\w./-])", line)}
            # Mask each reference, innermost first, as one NUL character.
            masked = re.sub(r"\$[^({]", "\0", line)
            while True:
                unmasked, masked = masked, re.sub(r"\$?\([^()]*\)|\$?\{[^{}]*\}", "\0", masked)
                if masked == unmasked:
                    break
            words = masked.split()
            while words and words[0] in {"export", "override", "private", "unexport"}:
                words.pop(0)
            if not words:
                continue
            if words[0] == "define":
                defining += 1
            elif words[0] == "endef" and defining:
                defining -= 1
                continue
            if defining:
                # A define body becomes rules only through an expansion, covered by its mentions.
                in_rule = False
                mentioned |= found
                continue
            if words[0] in {"ifeq", "ifneq", "ifdef", "ifndef", "else", "endif"}:
                continue
            in_rule = False
            if words[0] in {"include", "-include", "sinclude"}:
                for word in words[1:]:
                    if "\0" not in word and not glob.has_magic(word):
                        pending.append((cwd / word, True))
                        continue
                    if word.strip("\0/") == "":
                        return goals
                    patterns = {word.replace("\0", "*")}
                    if word.startswith("\0/"):
                        # $(ROOT)/path conventionally names the checkout that make runs in.
                        patterns.add(word[1:].lstrip("/").replace("\0", "*"))
                    for pattern in sorted(patterns):
                        pending.extend(
                            (Path(match), False) for match in sorted(glob.glob(os.path.join(glob.escape(str(cwd)), pattern)))
                        )
                continue
            if words[0] in {"load", "-load"}:
                # A loaded object can define rules.
                return goals
            if words[0] in {"vpath", "undefine"}:
                continue
            rest = re.sub(r"^\s*(?:(?:export|override|private|unexport)\s+)*", "", masked)
            separator = re.search(r"[:=]", rest)
            if separator is None:
                # A line of references may expand to a rule.
                expands = expands or "\0" in rest
                mentioned |= found
                continue
            head, tail = rest[:separator.start()], rest[separator.start():]
            if not tail.startswith(":") or tail.startswith((":=", "::=", ":::=")):
                # An assigned value may be expanded as a rule.
                mentioned |= found
                continue
            in_rule = True
            if "\0" in tail:
                mentioned |= found
            if "\0" in head:
                return goals
            for target in head.split():
                pattern = target.replace("%", "*") if "%" in target else None
                named.update(
                    goal for goal in goals if goal == target or (pattern and fnmatch.fnmatchcase(goal, pattern))
                )
    if expands:
        named |= mentioned
    return frozenset(named)


def _classify_make_call(
    segment: _Segment, command: list[str], stdin_args: bool, clean: bool, via: str | None, scan: _Scan,
    *, prefix: tuple[str, ...] = (), assignments: dict[str, str] | None = None, context_known: bool = False,
) -> bool:
    """Deny every make call unless one parse proves its explicit goals inert."""
    argv = _MakeArgv(command)

    def refuse(reason: str, word: str) -> bool:
        target = word if word in _TEST_TARGETS else "test-files"
        scan.findings.append((reason, target, via, word.replace(_SUBSTITUTION, "$(...)")))
        return True

    if argv.unparsed is not None or stdin_args or not clean:
        return refuse("make_argv_unparsed", argv.unparsed or "make")
    directory = ""
    for value in argv.directories:
        directory = os.path.normpath(os.path.join(directory, value))
    implicit_files = [os.path.join(directory, name) for name in ("GNUmakefile", "makefile", "Makefile")]
    if (
        argv.makefiles or argv.eval or argv.source_env
        or scan.prior.matches(_MAKE_SOURCE_ENV)
        or segment.make_stdin_unprovable or segment.upstream or segment.bodies
        or "<<<" in "".join(segment.raw)
        or any(_earlier_file(value, scan) for value in implicit_files)
        or (_command_name(command[0]) is None and _earlier_file(command[0], scan))
        or _canonical_path(command[0]) in scan.written_files
        # An earlier cd can change how a produced relative path resolves. If
        # any implicit-source name was produced, its provenance is unproven.
        or scan.produced_names.may_hold_makefile()
    ):
        return refuse("make_makefile_unprovable", "make")
    expanding = next((goal for goal in argv.goals if _may_expand(goal) or _may_glob(goal)), None)
    if expanding is not None:
        return refuse("make_goal_not_allowlisted", expanding)
    # An allowlisted goal's argument text can still carry a make call, and make runs the default goal
    # of a call that names none.
    test_word = _raw_test_word(" ".join(command[1:]), include_default_make=True)
    if test_word is not None:
        return refuse("make_makefile_unprovable", test_word[0])
    names = {goal: _make_goal_name(goal) for goal in argv.goals}
    metadata = set(names.values()) & _METADATA_MAKE_ARGS.keys()
    # A dry run still expands review recipes and runs their + lines and probes.
    review_named = {goal for goal, name in names.items() if name in _REVIEW_MAKE_ARGS}
    if argv.dry_run and not metadata and not review_named:
        # Preserves the existing dry-run controls, including check-hooks/test.
        # No alternate source, fed input or parse-time runner text is allowed.
        return True
    if not argv.goals:
        return refuse("make_goal_missing", "make")
    read_only = {
        goal for goal, name in names.items() if (goal == name or name in metadata) and name in _READ_ONLY_MAKE_ARGS
        and _make_arguments_allowed(argv, {key: _READ_ONLY_MAKE_VALUES[key] for key in _READ_ONLY_MAKE_ARGS[name]})
    }
    if metadata and (
        not context_known or scan.make_cwd is None or prefix or scan.prior.matches(_MAKE_CONTEXT_CHANGE)
        or argv.directories or argv.include_dirs or _system_command(command[0]) not in {"make", "gmake"}
        or any(os.environ.get(name) for name in ("MAKEFILES", "MAKEFLAGS", "MFLAGS", "GNUMAKEFLAGS"))
    ):
        return refuse("make_makefile_unprovable", "metadata goal requires a direct invocation from the checkout")
    if read_only and (
        _READ_ONLY_MAKE_ENV.search(" ".join(prefix)) or scan.prior.matches(_READ_ONLY_MAKE_EXPORT)
    ):
        return refuse("make_makefile_unprovable", "make")
    review = {
        goal for goal in review_named if goal in _REVIEW_MAKE_ARGS
        and _make_arguments_allowed(argv, {key: _REVIEW_MAKE_VALUES[key] for key in _REVIEW_MAKE_ARGS[goal]})
    }
    if review and (
        argv.directories or argv.include_dirs or scan.make_cwd is None or assignments
        or any(_ASSIGNMENT.fullmatch(word) for word in prefix) or scan.prior.matches(_REVIEW_MAKE_ENV_CHANGE)
        or not context_known or _system_command(command[0]) not in {"make", "gmake"}
        or scan.prior.matches(_MAKE_CONTEXT_CHANGE)
        or any(
            value and (
                name in {"MAKEFILES", "MAKEFLAGS", "MFLAGS", "GNUMAKEFLAGS", "JUDGE_ROOT", "LIFECYCLE_RUNNER", "LIFECYCLE_PYTHON"}
                or name.startswith(("_RP_", "REVIEW_PIPELINE_"))
            )
            for name, value in os.environ.items()
        )
        or any(
            goal not in review and (name in metadata or goal not in _INERT_MAKE_GOALS | read_only)
            for goal, name in names.items()
        )
    ):
        return refuse(
            "make_goal_not_allowlisted",
            f"{min(review)}: review goals need a direct make call with only their documented arguments",
        )
    allowed_arguments = read_only | review | {
        goal for goal, name in names.items()
        if name in metadata and _make_arguments_allowed(argv, _METADATA_MAKE_ARGS[name])
    }
    blocked = [
        goal for goal, name in names.items() if name in _TEST_TARGETS
        or ((name in metadata or goal in _READ_ONLY_MAKE_ARGS or goal in review_named) and goal not in allowed_arguments)
    ]
    for goal in blocked:
        refuse("make_goal_not_allowlisted", goal)
    # A review goal that a consumer makefile also names may run other recipes; the proof decides it.
    admitted = _INERT_MAKE_GOALS | read_only | (review - _review_goals_named_by_consumer(scan.make_cwd) if review else review)
    to_prove = [goal for goal, name in names.items() if name in metadata or goal not in admitted]
    if to_prove and not blocked:
        if _system_command(command[0]) not in {"make", "gmake"}:
            return refuse("make_goal_not_allowlisted", f"{to_prove[0]}: unproven make executable {command[0]}")
        if not context_known or scan.make_cwd is None or scan.prior.matches(_MAKE_CONTEXT_CHANGE):
            return refuse("make_makefile_unprovable", "working directory or environment changed before make")
        try:
            closure = _make_goal_closure()
        except (ImportError, OSError, SyntaxError) as exc:
            return refuse("make_makefile_unprovable", f"closure parser unavailable ({type(exc).__name__})")
        source_error, errors = closure.prove(
            argv, to_prove, scan.make_cwd, os.environ, prefix_env=assignments or {},
            parse_argv=_MakeArgv, test_word=lambda text: _raw_test_word(text, deny_unlisted_make=False),
            test_targets=_TEST_TARGETS, make_word=_MAKE_WORD,
            produced=lambda path: _earlier_file(path, scan) or _may_alias_earlier_file(path, scan),
        )
        if source_error:
            return refuse("make_makefile_unprovable", source_error)
        for goal, error in errors.items():
            refuse("make_goal_not_allowlisted", f"{goal}: {error}")
        blocked.extend(errors)
    if not blocked and read_only - _INERT_MAKE_GOALS:
        scan.read_only_admissions.append(via)
    segment.read_only_make = not blocked and all(goal in read_only for goal in argv.goals)
    return True


def _git_reads_only(command: list[str]) -> bool:
    index = 1
    while index < len(command):
        token = command[index]
        if token == "-C":
            index += 2
        elif token in {"--no-pager", "-P", "--no-optional-locks"}:
            index += 1
        else:
            break
    if index >= len(command) or command[index] not in _GIT_READ_ONLY_SUBCOMMANDS:
        return False
    return not any(token.startswith(_GIT_WRITING_OPTIONS) for token in command[index + 1 :])


def _read_only_segment_word(segment: _Segment, entry: _RedirectCommand | None) -> str | None:
    """Return None when the segment is proven read-only, else a word that names it."""
    if entry is None or entry.malformed:
        return "".join(segment.raw).strip()[:64] or "shell syntax"
    if segment.opaque:
        return "$(...)"
    records = [*entry.redirects, *(record for group in entry.groups for record in group.redirects)]
    for _fd, operator, target in records:
        duplicate = operator in {">&", "<&"} and (target.isdigit() or target == "-")
        writes = operator in _PRODUCING_OPERATORS or (operator in {">&", "<&"} and not duplicate)
        if writes and _canonical_path(target) != "/dev/null":
            return target.replace(_SUBSTITUTION, "$(...)").strip() or operator
    if entry.argv[:1] in (["for"], ["select"]):
        # A loop header binds a variable that a later segment's program may read.
        return entry.argv[0]
    try:
        tokens = _strip_shell_group_tokens(entry.argv)
        command, assignments, understood, stdin_args = _strip_prefixes(tokens)
    except ValueError:
        return "env -S"
    if assignments:
        return next(iter(assignments))
    if not command:
        return None
    suffix = len(command) <= len(tokens) and tokens[len(tokens) - len(command) :] == command
    launchers = tokens[: len(tokens) - len(command)] if suffix else tokens
    launcher = next(
        (word for item in launchers for word in item.split() if _basename(word) in _WRITING_LAUNCHERS), None
    )
    if launcher is not None:
        return launcher
    if not understood or stdin_args:
        return command[0]
    if _is_make_word(command):
        return None if segment.read_only_make else command[0]
    name = command[0]
    if name in _READ_ONLY_COMPANIONS:
        return None
    if name == "git" and _git_reads_only(command):
        return None
    return name.replace(_SUBSTITUTION, "$(...)")


def _read_only_invocation_word(scan: _Scan) -> str | None:
    """The first segment of the invocation that is not proven read-only."""
    for segment, entry in scan.segments:
        word = _read_only_segment_word(segment, entry)
        if word is not None:
            return word
    return None


def _classify_segment(
    segment: _Segment, tokens: list[str], depth: int, exported: bool, scan: _Scan,
    *, redirect_argv: list[str] | None = None, fds: dict[int, _FdSource] | None = None,
) -> None:
    """Decide ``test`` / ``inert`` / ``unknown`` for one parsed segment."""
    if fds is None:
        fds = {}
    try:
        command, assignments, understood, stdin_args = _strip_prefixes(tokens)
    except ValueError as exc:  # an env -S string shlex cannot split
        # No assignments were parsed, so only the export state can apply.
        via = "export" if exported else None
        _record_unknown(
            scan, _segment_scan_text(segment, tokens), via, parse_error=f"env -S: {exc}", include_default_make=True,
            after_prior=_reads_prior(segment),
        )
        return
    via = "inline" if assignments.get(_BYPASS_ENV) == "1" else ("export" if exported else None)
    name = _command_name(command[0]) if command else None
    if name in _MAKE_CONTEXT_MUTATORS or (not command and assignments):
        scan.make_cwd = None
    if understood and command and _runs_host_tests(command):
        scan.findings.append(("test", "test-files", via, _basename(command[0])))
        return
    expanding = _unproven_command_word(command, understood)
    if expanding is not None:
        scan.findings.append((_UNPARSED_SHAPE, "test-files", via, expanding))
        return
    if understood and command:
        if _reads_startup_file(command, assignments, scan):
            _record_unknown(
                scan, _segment_scan_text(segment, tokens), via, include_default_make=True, after_prior=True
            )
        if _classify_shell_text(
            segment, tokens, command, assignments, depth, via, scan, fds=fds, stdin_args=stdin_args,
        ):
            return
        # A prefix assignment reaches make's recipes like a command-line one: its text can carry a make call.
        make_call = _is_make_word(command)
        clean = not segment.opaque and not any(
            _raw_test_word(value, include_default_make=make_call) for value in assignments.values()
        )
        dispatch_text = _remote_dispatch_text(command, scan) if clean and not stdin_args else None
        if dispatch_text is not None:
            # Substitutions were scanned independently; all non-test-cmd argv
            # and any stdin remain on the ordinary fail-safe raw-text path.
            _record_unknown(scan, "\n".join((dispatch_text, _stdin_text(segment))), via, after_prior=_reads_prior(segment))
            return
        if make_call:
            if _MAKE_SOURCE_ENV.search(" ".join(assignments)) is not None:
                scan.findings.append(("make_makefile_unprovable", "test-files", via, "make"))
                return
            if _classify_make_call(
                segment, command, stdin_args, clean, via, scan, prefix=tuple(assignments),
                assignments=assignments, context_known=_make_prefix_preserves_context(tokens, command, assignments),
            ):
                return
        elif _is_proven_inert(command, stdin_args, clean, scan):
            return
    if name in _TEXT_EXECUTORS and (name == "alias" or _may_expand(_segment_scan_text(segment, tokens))):
        _mark_text_executor(scan, via)
    text = _segment_scan_text(segment, tokens)
    runs_earlier_text = _runs_earlier_text(command, segment, scan, fds)
    # A stored make name is data until a text executor runs it. Keep the
    # default-goal fallback for actual/unknown launches, not name-only stores.
    include_default_make = bool(command) and name not in {"export", "declare", "typeset", "local", "readonly", "printf", "read"}
    deny_unlisted_make = not understood or runs_earlier_text or name in _SHELLS | _TEXT_EXECUTORS
    if not deny_unlisted_make and include_default_make:
        # Unknown launchers can run a literal make argv. Prose in other argv
        # words is data; it cannot authorize an actual make call. Redirects
        # have already been retained as stdin evidence and are not goals.
        # Name-only stores do not launch their make word; an eventual text
        # executor receives the existing single stored-word finding instead.
        make_command = command
        make_clean = understood and not segment.opaque and not any(_raw_test_word(value) for value in assignments.values())
        if redirect_argv is not None:
            make_command, _assignments, _understood, _stdin_args = _strip_prefixes(
                _strip_shell_group_tokens(redirect_argv)
            )
        index = next((i for i in range(1, len(make_command)) if _is_make_word([make_command[i]])), None)
        if index is not None:
            # Words before make include the launcher's own assignments, as in flock l env MAKEFILES=x make.
            if _MAKE_SOURCE_ENV.search(" ".join([*assignments, *make_command[:index]])) is not None:
                scan.findings.append(("make_makefile_unprovable", "test-files", via, "make"))
            else:
                _classify_make_call(
                    segment, make_command[index:], stdin_args, make_clean, via, scan,
                    prefix=(*assignments, *make_command[:index]), assignments=assignments,
                )
    _record_unknown(
        scan, text, via, include_default_make=include_default_make, deny_unlisted_make=deny_unlisted_make,
        after_prior=runs_earlier_text or _reads_prior(segment),
    )


def _scan_segments(
    segments: list[_Segment], depth: int, scan: _Scan, exported: bool = False,
    *, inherited_fds: dict[int, _FdSource] | None = None, substitution: bool = False,
) -> None:
    """Classify segments with redirect data preserved before stripping syntax and prefixes."""
    entries: list[_RedirectCommand | None] = []
    errors: dict[int, str] = {}
    for index, segment in enumerate(segments):
        try:
            entries.append(_RedirectCommand(segment))
        except ValueError as exc:
            entries.append(None)
            errors[index] = str(exc)
    _compound_redirects(entries)
    has_reader = any(_has_shell_reader(entry) for entry in entries)
    persistent: dict[int, _FdSource] = dict(inherited_fds or {})
    scan.segments.extend(zip(segments, entries))
    outer_prior = scan.prior.mark()
    outer_make_cwd = scan.make_cwd
    outer_words = scan.produced_words.copy()
    outer_names = _Names(scan.produced_names)
    outer_files = scan.file_production
    outer_aliases = scan.written_aliases.copy()
    scan.file_production = _FileProduction(outer_files)
    previous_fds: dict[int, _FdSource] = {}
    for index, (segment, entry) in enumerate(zip(segments, entries)):
        if index:
            scan.add_produced_text(_segment_scan_text(segments[index - 1], None))
            _remember_file_production(scan, entries[index - 1], previous_fds)
        sub_fds, _unknown = _segment_fds(entry, persistent)
        for inner in segment.substitutions:
            _scan_segments(inner, depth, scan, exported, inherited_fds=dict(sub_fds), substitution=True)
        previous_fds = {}
        if entry is None:
            via = "export" if exported else None
            _record_unknown(scan, _segment_scan_text(segment, None), via, parse_error=errors[index], include_default_make=True)
            continue
        tokens = _strip_shell_group_tokens(entry.tokens())
        export_state = _export_bypass_value(tokens)
        if export_state is not None:
            exported = export_state
        try:
            fds, unknown = _command_fds(entry, persistent)
            previous_fds = fds
            _command, assignments, _clean, _args = _strip_prefixes(tokens)
        except ValueError:
            # The existing segment classifier reports env -S errors and refuses protected text.
            _classify_segment(segment, tokens, depth, exported, scan, redirect_argv=entry.argv)
            continue
        via = "inline" if assignments.get(_BYPASS_ENV) == "1" else ("export" if exported else None)
        if unknown and has_reader and _fail_closed_redirect(scan, via):
            continue
        if not tokens:
            _record_unknown(scan, _segment_scan_text(segment, None), via)
            continue
        upstream = segment.upstream
        segment.make_stdin_unprovable = segment.make_stdin_unprovable or fds.get(0, ("inherited", ""))[0] != "inherited"
        if _command and _is_make_word(_command):
            # Output redirections are shell syntax, never make goals. Input
            # redirections have already been retained in the fd evidence.
            tokens = _strip_shell_group_tokens(entry.argv)
        if fds.get(0, ("inherited", ""))[0] == "file":
            # An explicit file redirect replaces pipeline or inherited input.
            segment.upstream = []
        if (
            _shell_reads_stdin(tokens)
            and fds.get(0, ("inherited", ""))[0] != "inherited"
            and _earlier_script_file("/dev/stdin", scan, fds)
        ):
            # Feed produced stdin through the existing shell-text classifier, including nested -c scripts.
            inherited = _Segment()
            inherited.from_prior = True
            inherited.raw.append(_PRIOR_STDIN)
            segment.upstream = [inherited]
        try:
            _classify_segment(segment, tokens, depth, exported, scan, redirect_argv=entry.argv, fds=fds)
        finally:
            segment.upstream = upstream
    if substitution and entries:
        # Expansion-local argv and descriptors expire here. Files created
        # during expansion, including by its final command, outlive it.
        _remember_file_production(scan, entries[-1], previous_fds)
        new_paths = scan.file_production.paths - outer_files.paths
        scan.written_files.update(scan.file_production.paths)
        for path in new_paths:
            outer_files.add_path(path)
            outer_names.add(path)
        outer_aliases.update(scan.written_aliases)
        outer_files.protected_writer |= scan.file_production.protected_writer
        scan.make_cwd = outer_make_cwd
    scan.prior.rewind(outer_prior)
    scan.produced_words = outer_words
    scan.produced_names = outer_names
    scan.file_production = outer_files
    scan.written_aliases = outer_aliases


def _ordinary_store_name(name: str) -> bool:
    # Admit application variables, keeping Bash's uppercase settings and
    # its two special lowercase names outside the proof.
    if name[0].islower():
        return name not in {"auto_resume", "histchars"}
    return len(name) == 1 or name in {"ARGS", "CMD", "COMMAND", "DATA", "DB", "MOD", "RUNNER"}


def _only_literal_stores(command: str) -> bool:
    """Match a whole script of literal assignments and optional literal output redirects."""
    pos = len(command) - len(command.lstrip(" \t\n"))
    count = 0
    indexed_by_name = False
    while pos < len(command):
        store = _LITERAL_STORE.match(command, pos)
        if store is None or not _ordinary_store_name(store["name"]):
            return False
        count += 1
        if store["index_name"]:
            # An index can read a name recursively. Admit a simple $key
            # only on an isolated store, with no value supplied for that key.
            if store["name"] == store["index_name"]:
                return False
            indexed_by_name = True
        output = _STORE_OUTPUT.match(command, store.end())
        end = output.end() if output else store.end()
        separator = _STORE_SEPARATOR.match(command, end)
        assert separator is not None
        pos = separator.end()
        if pos == end and pos < len(command):
            return False
    return count > 0 and (count == 1 or not indexed_by_name)


def _literal_command_call(command: str, segments: list[_Segment]) -> str | None:
    """Resolve one straight-line literal assignment followed by its command word.

    Only a complete two-segment script is proved: no intervening command,
    control flow, expansions, globbing, or shell metacharacters in the value,
    and no expansion after the call that could read the dropped value.
    Everything else keeps the existing unknown-command refusal. The resulting
    argv is sent back through the ordinary classifier, including runner and
    make checks; this function does not grant an executable an exemption.
    """
    if len(segments) != 2:
        return None
    first, second = segments
    if first.bodies or first.substitutions or first.opaque or second.from_prior:
        return None
    first_text = "".join(first.raw)
    if not command.startswith(first_text):
        return None
    assignment = _LITERAL_STORE.fullmatch(first_text.strip(" \t"))
    if assignment is None or assignment["index"] or not _ordinary_store_name(assignment["name"]):
        return None
    name = assignment.group("name")
    rest = command[len(first_text):]
    call = re.match(r";[ \t]*\$(?:" + re.escape(name) + r"|\{" + re.escape(name) + r"\})(?=$|[ \t\n])", rest)
    if call is None:
        return None
    remainder = rest[call.end():]
    if "$" in remainder or "`" in remainder:
        # The rewrite drops the assignment. A later expansion would then read
        # an unset name where the shell reads the stored value.
        return None
    value = assignment.group("value")
    if value[:1] in {"'", '"'}:
        value = value[1:-1]
    words = value.split()
    if not words:
        return None
    # Preserve the unknown-shape route for protected programs and for unknown
    # programs with protected argument text. Inert commands still classify
    # their arguments and heredoc bodies as data in the ordinary scanner.
    if _basename(words[0]) in _RUNNER_NAMES or (
        _command_name(words[0]) not in _INERT_COMMANDS
        and _raw_test_word(" ".join(words) + remainder)
    ):
        return None
    return " ".join(shlex.quote(word) for word in words) + remainder


def _collapse_consecutive_noops(segments: list[_Segment]) -> list[_Segment]:
    """Avoid reclassifying consecutive `true` commands with no shell effects."""
    result: list[_Segment] = []
    previous_noop = False
    for segment in segments:
        noop = (
            not segment.bodies and not segment.substitutions and not segment.upstream and not segment.opaque
            and "".join(segment.raw).strip() == "true"
        )
        if not (noop and previous_noop):
            result.append(segment)
        previous_noop = noop
    return result


def _oversized_direct_test(segments: list[_Segment]) -> _Finding | None:
    """Find a proven direct runner without indexing a large data body first.

    This is used only when no command-text override is present. A finding is
    already enough to refuse, just as the former oversized raw fallback chose
    one finding; otherwise the complete structural scan still runs.
    """
    for segment in segments:
        try:
            tokens = _strip_shell_group_tokens(_RedirectCommand(segment).argv)
            command, _assignments, understood, stdin_args = _strip_prefixes(tokens)
        except ValueError:
            continue
        if understood and not stdin_args and command and _runs_host_tests(command):
            return ("test", "test-files", None, _basename(command[0]))
    return None


def _scan_command(
    command: str, depth: int = 0, *, stdin: str = "", parent: _Scan | None = None, stdin_unprovable: bool = False,
    inherited_fds: dict[int, _FdSource] | None = None, make_cwd: Path | None = None,
) -> _Scan:
    """Scan shell text; ``stdin`` is data a ``-c`` script may read and run."""
    scan = _Scan()
    scan.make_cwd = make_cwd if parent is not None or make_cwd is not None else Path.cwd()
    # Preserve the original command's targets even if it is later rewritten
    # or proved to contain only stores. Substitutions add their parsed writes.
    if ">" in command:
        scan.written_files.update(_redirect_targets(command))
    top_level = depth == 0 and parent is None and not stdin and not stdin_unprovable
    if top_level and _only_literal_stores(command):
        return scan
    # Stdin is data until the classified command actually runs it. Counting it
    # as shell syntax would send even `bash -c 'cat'` through the raw fallback.
    oversized = len(command.encode("utf-8")) > _MAX_COMMAND_BYTES
    try:
        # Let the lexer associate large data with its consumer and bound the
        # surrounding syntax. Fall back for ambiguous quotes in shell syntax,
        # while treating their spelling inside literal data as ordinary text.
        segments, _ = _lex(command, syntax_limit=_MAX_COMMAND_BYTES if oversized else None, strict_quotes=oversized)
    except _NeedsRawScan:
        # The bounded fallback deliberately proves no command-text override.
        # Ambient overrides still use the mandatory receipt path.
        # Default make goals must remain refused when structural parsing is skipped.
        word = _raw_test_word(command + "\n" + stdin if stdin else command, include_default_make=True)
        if word is not None:
            scan.findings.append((_UNPARSED_SHAPE, word[1], None, word[0]))
        return scan
    except _ShellTextTooLarge:
        scan.findings.append(("unverified_size", "test-files", None, "shell syntax"))
        return scan
    except ValueError as exc:
        _record_unknown(scan, "\n".join((command, stdin)), None, parse_error=str(exc), include_default_make=True)
        return scan
    if oversized and depth == 0 and not stdin and parent is None and _BYPASS_ENV not in command:
        direct_test = _oversized_direct_test(segments)
        if direct_test is not None:
            scan.findings.append(direct_test)
            return scan
    if top_level:
        resolved = _literal_command_call(command, segments)
        if resolved is not None:
            command = resolved
            segments, _ = _lex(command)
    segments = _collapse_consecutive_noops(segments)
    scan.written_aliases = {fd for path in scan.written_files if (fd := _descriptor_fd(path)) is not None}
    if parent is not None:
        # A nested script can run what the outer command wrote or printed before it.
        scan.written_files |= parent.written_files
        # Shared, not copied: the nested scan rewinds it to this point when it ends, and the facts it folds
        # stay available to the outer scan.
        scan.prior = parent.prior
        scan.produced_words = parent.produced_words.copy()
        scan.produced_names = _Names(parent.produced_names)
        scan.written_aliases |= parent.written_aliases
        scan.file_production = parent.file_production
    for path in scan.written_files:
        scan.produced_names.add(path)
    if stdin:
        inherited = _Segment()
        inherited.raw.append(stdin)
        for segment in segments:
            segment.upstream = [inherited, *segment.upstream]
    if stdin_unprovable:
        for segment in segments:
            segment.make_stdin_unprovable = True
    _scan_segments(segments, depth, scan, inherited_fds=inherited_fds)
    # An unbypassed executor refuses even after a bypassed finding, but never beside an unbypassed refusal.
    refusal_missing = not scan.findings or (
        scan.text_executor_unbypassed and all(_via is not None for _reason, _target, _via, _word in scan.findings)
    )
    if depth == 0 and scan.text_executor and refusal_missing:
        word = _stored_runner_word(command)
        if word is not None:
            via = None if scan.text_executor_unbypassed else scan.text_executor_via
            scan.findings.append((_UNPARSED_SHAPE, "test-files", via, word))
    if parent is None and scan.read_only_admissions:
        companion = _read_only_invocation_word(scan)
        if companion is not None:
            via = None if None in scan.read_only_admissions else scan.read_only_admissions[0]
            scan.findings.append(("make_companion_unproven", "test-files", via, companion))
    return scan


def _log_bypass(*, command: str, via: str, root: Path) -> str | None:
    """Append the required receipt; return an error instead of bypassing silently."""
    record = {
        "ts": datetime.datetime.now(datetime.timezone.utc).isoformat(),
        "cwd": os.getcwd(),
        "command": command,
        "via": via,
    }
    try:
        state_dir = root / ".task-state"
        state_dir.mkdir(parents=True, exist_ok=True)
        with (state_dir / _AUDIT_FILE).open("a", encoding="utf-8") as handle:
            handle.write(json.dumps(record) + "\n")
    except Exception as exc:  # a failed receipt must never authorize the command
        return f"could not append bypass audit receipt: {exc}"
    return None


def _blocked_message(targets: set[str]) -> str:
    refused_targets = " ".join(sorted(targets)) if targets else "test-files"
    return (
        "BLOCKED: host Python test execution is refused under execution_mode=remote_only.\n"
        "Enforced: pytest, py.test, run_named_tests.py; make is deny-by-default.\n"
        "Not inspected: JS runners, unittest, tox, nox, hatch, and scripts invoked by path.\n\n"
        f"Allowlisted make goals: {', '.join(sorted(_INERT_MAKE_GOALS - _METADATA_MAKE_ARGS.keys()))}.\n\n"
        "Verified lifecycle make goals: maint-start TASK=<task-ref> OBJECTIVE=\"<objective>\", plan-done and "
        "task-reap REAP_ARGS=--apply [TASK=<task-ref>].\n\n"
        f"Read-only make goals (documented read-only arguments, every other command read-only): "
        f"{', '.join(sorted(_READ_ONLY_MAKE_ARGS))}.\n\n"
        "Review make goals (only their documented arguments, never read-only): "
        + "; ".join(f"{goal} [{' '.join(sorted(_REVIEW_MAKE_ARGS[goal]))}]" for goal in sorted(_REVIEW_MAKE_ARGS))
        + ".\n\n"
        "WorkBay monorepo only (from its root, with a configured remote gate):\n"
        f'  make check-remote TARGETS="{refused_targets}"\n'
        '  WORKBAY_REMOTE_GATE_ENV="WORKBAY_TEST_FILES=<files>" '
        "make check-remote TARGETS=test-files\n"
        "\nInstalled consumer repositories:\n"
        "Bootstrap provides no standalone consumer remote test-gate command and does not install "
        "the monorepo targets or their runner scripts.\n"
        "Ask the repository operator to configure a repository-specific remote test runner and suite command "
        "for this repository's checkout on the remote host; then use that command.\n"
        "Setting WORKBAY_REMOTE_GATE_HOST alone does not install that runner.\n"
        "For lane-owned remote work, /wb-offload requires a configured supported remote backend "
        "and declared lane verification commands.\n\n"
        f"Operator override: set or export {_BYPASS_ENV}=1 for this command. "
        f"Every override is recorded in .task-state/{_AUDIT_FILE}."
    )


_REFUSAL_REASONS = (
    ("unverified_size", "executable shell syntax exceeds the structural scan limit"),
    ("make_argv_unparsed", "the hook could not parse the whole make argv"),
    ("make_makefile_unprovable", "makefile source or parse-time text is unprovable"),
    ("make_goal_missing", "make requires an explicit inert goal; the default goal may run tests"),
    ("make_goal_not_allowlisted", "make goal lacked an inert admission or a test-free recipe closure"),
    (
        "make_companion_unproven",
        "a read-only make goal shares its shell invocation with a command the hook cannot prove read-only",
    ),
    ("unparseable", "command could not be parsed"),
    (_UNPARSED_SHAPE, "the hook could not prove this command shape is not a host test run"),
)


def _refusal_message(findings: list[_Finding]) -> str:
    targets = {target for _reason, target, _via, _word in findings}
    for reason, prefix in _REFUSAL_REASONS:
        word = next((word for kind, _target, _via, word in findings if kind == reason), None)
        if word is not None:
            if reason == "unverified_size":
                return (
                    f"BLOCKED (unverified_size): {prefix}. "
                    "Move large data into a quoted heredoc (cat > file <<'EOF') or a separate file, "
                    f"or route test runs through make check-remote.\n\n{_blocked_message(targets)}"
                )
            word = _bounded_text(word, _MAX_WORD_BYTES)
            if reason.startswith("make_"):
                admission = ""
                if reason == "make_goal_not_allowlisted":
                    admission = "Route test runs through make check-remote.\n"
                elif reason == "make_companion_unproven":
                    admission = (
                        "A read-only make goal is admitted only when every command in the same invocation is "
                        "itself read-only: another read-only make goal, a read-only git query, or "
                        f"{', '.join(sorted(_READ_ONLY_COMPANIONS))}, with no prefix assignment and output only to "
                        "the terminal or /dev/null. Run the read-only goal in its own tool call.\n"
                    )
                return (
                    f"BLOCKED ({reason}): {prefix}; refused word '{word}'. {admission}"
                    "Use an explicit proven goal or the audited override.\n\n"
                    f"{_blocked_message(targets)}"
                )
            return (
                f"BLOCKED ({_UNPARSED_SHAPE}): {prefix}; found test-run word '{word}'. "
                f"If this is not a test run, retry once with the audited override {_BYPASS_ENV}=1.\n\n"
                "For selector/spec data or status notes, use cat > file <<'EOF' or orca orchestration send "
                "without running it.\n\n"
                f"{_blocked_message(targets)}"
            )
    return _blocked_message(targets)


def _bounded_text(value: str, limit: int) -> str:
    """Cap encoded output, preserving UTF-8 boundaries and marking truncation."""
    data = value.encode("utf-8", errors="backslashreplace")
    if len(data) <= limit:
        return data.decode("utf-8")
    suffix = b"...[truncated]"
    return data[: limit - len(suffix)].decode("utf-8", errors="ignore") + suffix.decode("ascii")


def _emit_diagnostic(message: str) -> None:
    # Every emitted diagnostic uses this boundary, including recovery paths.
    print(_bounded_text(message, _MAX_DIAGNOSTIC_BYTES - 1), file=sys.stderr)


def _diagnostic(message: str) -> int:
    _emit_diagnostic(message)
    return 0


def _policy_refusal(findings: list[_Finding], ledger_error: str | None) -> str:
    message = _refusal_message(findings)
    if ledger_error is not None:
        return f"BLOCKED (ledger_unreadable): {ledger_error}. Test routing cannot opt out on a faulty ledger.\n\n{message}"
    return message


_TERMINAL_GUARD_SPOOL_FILE = "terminal_guard.jsonl"
_POLICY_VERSION = "remote-gate-routing-v1"
_MAX_SPOOL_LINE_BYTES = 2048


def _spool_policy_refusal(
    *,
    root: Path,
    reason: str,
    harness: str,
    source: str,
    event_key: str,
) -> None:
    """Best-effort bounded, redacted JSONL spool fallback when the CLI recorder cannot run."""
    now = datetime.datetime.now(datetime.timezone.utc)
    record = {
        "ts": now.isoformat(),
        "created_at": now.strftime("%Y-%m-%d %H:%M:%S"),
        "decision": "block",
        "tool_name": "Bash",
        "reason": reason,
        "trigger": reason,
        "policy_revision": _POLICY_VERSION,
        "policy_version": _POLICY_VERSION,
        "policy_source": source,
        "fallback_source": "spool",
        "worktree": str(root),
        "worktree_path": str(root),
        "harness": harness,
        "command_preview": "[REDACTED]",
        "event_key": event_key,
    }
    line = json.dumps(record, separators=(",", ":"))
    if len(line.encode("utf-8")) > _MAX_SPOOL_LINE_BYTES:
        bounded_root = _bounded_text(str(root), 256)
        record["worktree"] = bounded_root
        record["worktree_path"] = bounded_root
        line = json.dumps(record, separators=(",", ":"))
    state_dir = root / ".task-state"
    state_dir.mkdir(parents=True, exist_ok=True)
    with (state_dir / _TERMINAL_GUARD_SPOOL_FILE).open("a", encoding="utf-8") as handle:
        handle.write(line + "\n")


def _record_policy_refusal(
    findings: list[_Finding], ledger_error: str | None, root: Path, payload: dict
) -> None:
    """Launch the terminal recorder after the block, using only safe metadata."""
    try:
        if __name__ == "__main__" and time.monotonic() - _HOOK_STARTED >= _HOOK_DEADLINE_SECONDS - 0.25:
            return
        source = "guard-bash-remote-gate-routing"
        kinds = {kind for kind, _target, _via, _word in findings}
        reason = (
            "ledger_unreadable"
            if ledger_error is not None
            else next((kind for kind, _prefix in _REFUSAL_REASONS if kind in kinds), "test")
        )
        harness = os.environ.get("WORKBAY_HANDOFF_HARNESS", "").strip()
        if not harness:
            harness = "grok" if os.environ.get("GROK_WORKSPACE_ROOT", "").strip() else "claude-code"
        if harness not in {"claude-code", "codex", "grok", "cursor", "manual"}:
            harness = "manual"

        invocation = payload.get("tool_use_id") or payload.get("toolUseId")
        session = payload.get("session_id") or payload.get("sessionId")
        if not isinstance(invocation, str) or not 0 < len(invocation) <= 256:
            invocation = uuid.uuid4().hex
        if not isinstance(session, str) or len(session) > 256:
            session = None
        # Namespace the invocation to the policy, worktree and harness. The
        # spool and ledger can dedupe without persisting any raw payload IDs.
        identity = json.dumps([source, str(root), harness, session, invocation])
        event_key = hashlib.sha256(identity.encode("ascii")).hexdigest()

        override = os.environ.get("WORKBAY_TERMINAL_GUARD_RECORD")
        if override:
            argv = shlex.split(override)
            if not argv:
                return
        else:
            recorder = shutil.which("mcp-workbay-handoff")
            argv = [os.path.abspath(recorder)] if recorder else [sys.executable, "-m", "workbay_handoff_mcp"]
            argv.append("terminal-guard-record")
        argv.extend([
            "--decision", "block",
            "--tool-name", "Bash",
            "--harness", harness,
            "--worktree-path", str(root),
            "--command-preview", "[REDACTED]",
            "--policy-version", _POLICY_VERSION,
            "--policy-source", source,
            "--trigger", reason,
            "--event-key", event_key,
        ])
        try:
            subprocess.Popen(
                argv,
                cwd=root,
                stdin=subprocess.DEVNULL,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                start_new_session=True,
            )
        except OSError:
            _spool_policy_refusal(
                root=root,
                reason=reason,
                harness=harness,
                source=source,
                event_key=event_key,
            )
    except Exception:  # noqa: BLE001 - recorder failures must preserve the guard outcome.
        pass


def _apply_findings(
    command: str,
    findings: list[_Finding],
    ledger_error: str | None,
    root: Path,
    *,
    payload: dict | None = None,
) -> int:
    """Both normal and exception paths require a receipt before any bypass."""
    if _is_remote_gate_context(root):
        # A real remote lane suppresses a finding only after scanning it.
        # Its receipt is best-effort; the workstation override remains strict.
        audit_error = _log_bypass(command=command, via="lane_sandbox", root=root)
        if audit_error is not None:
            _emit_diagnostic(f"ALLOW: lane_sandbox; {audit_error}")
        return 0
    ambient_bypass = os.environ.get(_BYPASS_ENV) == "1"
    unbypassed = [finding for finding in findings if finding[2] is None]
    message = _policy_refusal(findings, ledger_error)
    if unbypassed and not ambient_bypass:
        _emit_diagnostic(message)
        _record_policy_refusal(findings, ledger_error, root, payload or {})
        return 2
    via = "env" if ambient_bypass else (findings[0][2] or "")
    if not via:
        _emit_diagnostic(message)
        _record_policy_refusal(findings, ledger_error, root, payload or {})
        return 2
    audit_error = _log_bypass(command=command, via=via, root=root)
    if audit_error is not None:
        _emit_diagnostic(f"BLOCKED: {audit_error}.\n\n{message}")
        _record_policy_refusal(findings, ledger_error, root, payload or {})
        return 2
    return 0


_SHELL_TOOL_PAYLOAD_PATH = Path(__file__).resolve().parent / "_shell_tool_payload.py"


def _shell_tool_payload() -> Any:
    """Sibling shell-tool payload adapter loaded by path, or None when absent.

    Root and payload twins share basenames, so the module is keyed by its file
    location. A consumer tree holding only this hook (pinned by
    ``test_remote_gate_installed_registration.py``) has no sibling adapter and
    keeps the pre-adapter parse in ``_payload_command``.
    """
    if not _SHELL_TOOL_PAYLOAD_PATH.is_file():
        return None
    name = f"_shell_tool_payload_{zlib.crc32(str(_SHELL_TOOL_PAYLOAD_PATH).encode()):08x}"
    module = sys.modules.get(name)
    if module is None:
        spec = importlib.util.spec_from_file_location(name, _SHELL_TOOL_PAYLOAD_PATH)
        if spec is None or spec.loader is None:
            raise ImportError(f"cannot load {_SHELL_TOOL_PAYLOAD_PATH}")
        module = importlib.util.module_from_spec(spec)
        sys.modules[name] = module
        try:
            spec.loader.exec_module(module)
        except BaseException:
            sys.modules.pop(name, None)
            raise
    return module


def _payload_command(payload: dict) -> tuple[bool, str | None, Path | None]:
    """Normalize the tool aliases and argument envelopes used by harnesses.

    Returns ``(mediated, command, workdir)``. The shared adapter decides what a
    shell call is [SECD-03]; this guard also mediates untyped payloads, a
    top-level ``command`` and an empty command, as it did before the adapter.
    """
    adapter = _shell_tool_payload()
    if adapter is not None:
        call = adapter.extract_shell_call(
            payload, allow_untyped=True, top_level_command=True, allow_empty_command=True
        )
        if call is not None:
            return True, call.command, call.workdir
        return adapter.shell_tool_name(payload) is not None, None, None
    # Standalone copy without the adapter: the pre-adapter parse.
    tool = str(payload.get("tool_name") or payload.get("toolName") or payload.get("tool") or "")
    tool_input = payload.get("tool_input") or payload.get("toolInput") or payload.get("input")
    if not tool_input:
        tool_input = payload.get("toolArgs")
        if isinstance(tool_input, str):
            try:
                tool_input = json.loads(tool_input)
            except (ValueError, RecursionError):
                tool_input = None
    command = tool_input.get("command") if isinstance(tool_input, dict) else payload.get("command")
    command = command if isinstance(command, str) else None
    return tool.lower() in {"bash", "shell", "run_in_terminal"} or (not tool and command is not None), command, None


def main(raw_input: str | None = None) -> int:
    try:
        payload = json.load(sys.stdin) if raw_input is None else json.loads(raw_input)
    except (json.JSONDecodeError, ValueError, RecursionError) as exc:
        return _diagnostic(f"ALLOW: malformed hook JSON: {exc}")
    if not isinstance(payload, dict):
        return _diagnostic("ALLOW: malformed hook payload: expected a JSON object")
    mediated, command, workdir = _payload_command(payload)
    if not mediated:
        return 0
    if command is None:
        return _diagnostic("ALLOW: malformed Bash hook payload: command must be a string")
    root, mode, ledger_error = _governing_policy(workdir)
    if mode not in {"remote_only", "ledger_unreadable"}:
        return 0

    scan = _scan_command(command, make_cwd=(Path.cwd() / workdir) if workdir is not None else None)
    if not scan.findings:
        if ledger_error is not None:
            return _diagnostic(f"ALLOW: ledger_unreadable: {ledger_error}; no host test finding")
        if scan.parse_errors:
            return _diagnostic(f"ALLOW: unparseable command, no test-run word found: {scan.parse_errors[0]}")
        return 0

    return _apply_findings(command, scan.findings, ledger_error, root, payload=payload)


def _exception_bypass(command: str) -> str | None:
    """Prove only simple prefix overrides when the full scanner has failed.

    Complex shell shapes stay refused; a later or revoked override must not
    authorize another segment. Ambient overrides use the shared audit path.
    """
    lexer = shlex.shlex(command, posix=True, punctuation_chars=True)
    lexer.whitespace_split = True
    tokens = list(lexer)
    if tokens[:2] == ["export", f"{_BYPASS_ENV}=1"] and tokens[2:3] == [";"]:
        tokens = tokens[3:]
        via = "export"
    else:
        via = "inline"
    if any(token and all(char in "();<>|&" for char in token) for token in tokens):
        return None
    _command, assignments, understood, _stdin_args = _strip_prefixes(tokens)
    if not understood or assignments.get(_BYPASS_ENV) not in {None, "1"}:
        return None
    return via if via == "export" or assignments.get(_BYPASS_ENV) == "1" else None


def _run() -> int:
    """Degrade loudly, with one bounded, independent look at a failed command."""
    raw_input = ""
    try:
        raw_input = sys.stdin.read()
        return main(raw_input)
    except Exception as exc:  # noqa: BLE001 - one hook bug must not wedge all shell commands.
        error = f"hook error ({type(exc).__name__}): {exc}"
        command: str | None = None
        word: tuple[str, str] | None = None
        try:
            payload = json.loads(raw_input)
            mediated, command, workdir = _payload_command(payload) if isinstance(payload, dict) else (False, None, None)
            if mediated and command is not None:
                word = _raw_test_word(command, include_default_make=True)
                root: Path | None = None
                try:
                    root, mode, ledger_error = _governing_policy(workdir)
                except Exception as policy_exc:
                    mode = "ledger_unreadable"
                    ledger_error = f"policy read failed ({type(policy_exc).__name__}): {policy_exc}"
                if mode in {"remote_only", "ledger_unreadable"} and word is not None:
                    _emit_diagnostic(f"ERROR: {error}; checking raw test-run text")
                    # Failure to prove an inline override refuses that override,
                    # rather than dropping into the second-look fail-open arm.
                    try:
                        via = _exception_bypass(command)
                    except Exception:
                        via = None
                    return _apply_findings(
                        command,
                        [(_UNPARSED_SHAPE, word[1], via, word[0])],
                        ledger_error,
                        _repo_root() if root is None else root,
                        payload=payload if isinstance(payload, dict) else None,
                    )
            return _diagnostic(f"ALLOW: {error}")
        except Exception as second_exc:  # noqa: BLE001 - the recovery path is bounded too.
            if command is not None and word is not None:
                _emit_diagnostic(
                    f"BLOCKED (ledger_unreadable): {error}; second look failed "
                    f"({type(second_exc).__name__}): {second_exc}\n\n"
                    + _refusal_message([(_UNPARSED_SHAPE, word[1], None, word[0])]),
                )
                return 2
            return _diagnostic(f"ALLOW: {error}; second look failed ({type(second_exc).__name__}): {second_exc}")


if __name__ == "__main__":
    try:
        result = _run()
    finally:
        # Do not leave an alarm armed while Python is tearing down its signal
        # handlers after a successful decision or a handled deadline.
        signal.setitimer(signal.ITIMER_REAL, 0)
    sys.exit(result)
