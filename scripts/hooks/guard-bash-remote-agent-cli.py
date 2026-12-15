#!/usr/bin/env python3
"""Require WorkBay dispatch for projected agent CLIs run through raw SSH.

First strip quotes and backslashes and look for the substring ssh in one
linear pass. If it is absent, allow immediately without parsing, loading the
projection, or applying a scan limit.

Otherwise account for every SSH occurrence. It must be proven data, the
executable of a judged SSH invocation, or unmodelled. Quoted heredocs and
operand positions on a closed inert-program table can prove data. Command
options cannot. Judge an SSH-shaped operand of an unknown program as if it
ran, in argv or as shell text. A trailing SSH operand without a destination
is data. So is a literal ssh:// or git+ssh:// repository URL (with a path)
in an operand position of a known repository consumer: workbay install/update
--remote-url, git clone/fetch/pull/ls-remote and remote/submodule add/set-url,
uv tool install/pip install/add/sync (uv run only via --with), and pip
install/download/wheel. Each consumer has a closed option table, and no git
option or config may select a remote program, SSH command or URL rewrite. The
command must have no expansion, name no projected CLI, and not select the SSH
program in text, and the inherited environment must not either (GIT_SSH,
GIT_SSH_COMMAND, GIT_CONFIG_*). Git transport then runs a fixed remote
command. Any other program keeps the refusal. Use the same rules inside
substitutions, including those nested in parameter expansions and arrays. An explicit work stack visits bodies once.
The scan deadline and an unaccounted occurrence both lead to refusal.

At each judged invocation, require a valid, nonempty CLI projection, allowlisted
SSH options, and a literal remote command. Unknown options, command-selecting
config options, expansion, and input-derived arguments are unmodelled.
RemoteCommand is itself remote command text. A remote shell reading code from
stdin needs a literal heredoc, here-string, or echo/printf pipe bound directly
to the SSH stage. By default stdin is opaque, including inherited redirects
and file inputs. Judge the literal script with the same rules as remote argv.
Remote text without a CLI basename substring is clear. Otherwise refuse any
occurrence outside a proven operand position on the remote inert table,
including any option value. Unknown or abbreviated options cannot prove data.

The original frozen acceptance allows a standalone bare login with a valid
projection. The third set requires refusal when a remote shell uses the output
of cat as its command and the local pipe lacks a final newline. Names absent
from the text, e.g. names built by parameter, brace, or glob expansion, aliases,
functions, scripts on disk, make recipes, and the output of command
substitutions used as commands, are outside this static check. Complete
mediation belongs at the VM reference monitor.
"""

# ruff: noqa: TRY003 -- each refusal names the unresolved construct at the raise site.
from __future__ import annotations

import datetime
import importlib.util
import ipaddress
import json
import os
import re
import signal
import sys
import time
import zlib
from collections.abc import Mapping
from functools import cached_property
from pathlib import Path
from typing import NamedTuple

_HOOK_DIR = Path(__file__).resolve().parent
_BYPASS_ENV = "WORKBAY_ALLOW_RAW_REMOTE_AGENT_CLI"
_SCHEMA = "workbay/remote-agent-cli@1"
_DIRECT = "raw_remote_agent_cli"
_UNMODELLED = "raw_remote_agent_cli_unmodelled_form"
_UNAVAILABLE = "projection_unavailable"
_SCAN_SECONDS = 2.0
_HOOK_SECONDS = 4.0

_QUOTES = str.maketrans("", "", "'\"\\")
_SSH = re.compile("ssh")
_ASSIGNMENT = re.compile(r"[a-zA-Z_][a-zA-Z_0-9]*\+?=")
_FIELD = re.compile(r"(?:[a-zA-Z_][a-zA-Z_0-9]*\+?|--?[\w-]+)=")
_SHELLS = frozenset({"sh", "bash", "dash", "ash", "ksh", "zsh"})
_PREFIXES = frozenset({"if", "then", "elif", "else", "while", "until", "do", "!", "time", "coproc"})
_PIPE = frozenset({"|", "|&"})
_REDIRECTS = ("<<<", "<<-", "&>>", "<<", "<>", "<&", ">>", ">|", ">&", "&>", "<", ">")
_SEPARATORS = (";;&", ";;", ";&", "&&", "||", "|&")
_SUBSTITUTION = "\0"
_BACKTICK = re.compile(r"\\([$\x60\\])|\x60")
_ANSI_QUOTE = re.compile(r"'(?:[^'\\]|\\.)*'", re.DOTALL)
_SSH_FLAGS = frozenset("46AaCfnNqTtv")
_SSH_VALUES = frozenset("BEJilop")
_SSH_SETTINGS = frozenset({
    "batchmode", "connecttimeout", "stricthostkeychecking", "serveraliveinterval",
    "userknownhostsfile", "loglevel", "port", "user", "identityfile",
})
_SETTING = re.compile(r"([a-zA-Z]+)(?:\s*=\s*|\s+)(.*)", re.DOTALL)

_LOCAL_DATA = frozenset({"echo", "printf", "logger", "mkdir", "ls", "cat", "grep", "true", "false", ":"})
# Per remote utility, short flags and short options that take a value.
_REMOTE_DATA = {
    "cat": ("AbEnstTuv", ""),
    "du": ("abchHkLmsSx", "Bd"),
    "echo": ("neE", ""),
    "file": ("bEhiLNnprsZz", "efFmP"),
    "grep": ("abcDEFGHhinIlLnoPqrsUvVwxzZ", "ABdefm"),
    "ls": ("aAbBcCdDfFgGhHilLmnopqQrRsStTuUVwxX1", "ITw"),
    "pgrep": ("acfilnovx", "dFgGOPsStuU"),
    "printf": ("", "v"),
    "readlink": ("efmnqsvz", ""),
    "sort": ("bCcdfigMhnRrsuVz", "kSoTt"),
    "stat": ("fLtz", "c"),
}
_RG_FLAGS = "inivwSsuFlcoqnN"
_RG_VALUES = "efgtTAmBC"
_STDIN_PATHS = frozenset({"/dev/stdin", "/dev/fd/0", "/proc/self/fd/0"})
_INPUT_LAUNCHERS = frozenset({"xargs", "parallel"})
# A literal SSH-transport repository URL (git clone, pip/uv git+ssh installs).
# A path is required: bare ssh://host is the destination form ssh itself takes.
# The host is a name or a bracketed IPv6 literal, checked by ipaddress.
_SSH_URL = re.compile(
    r"(?:git\+)?ssh://(?:[A-Za-z0-9_.~%+:-]+@)?"
    r"(?:[A-Za-z0-9_.~%+-]+|\[(?P<ipv6>[0-9A-Fa-f:.]+)\])(?::[0-9]+)?"
    r"(?:/[A-Za-z0-9_.~%+@:#=,-]+)+/?"
)
# Text that selects the program git runs for SSH transport, a remote program,
# git configuration, or a URL rewrite.
_SSH_PROGRAM = re.compile(
    r"git_ssh|sshcommand|git_config|uploadpack|upload-pack|receivepack|receive-pack|insteadof",
    re.IGNORECASE,
)
# Inherited variables that make git run another SSH program or read other config.
_GIT_TRANSPORT_ENV = ("GIT_SSH", "GIT_SSH_COMMAND", "GIT_CONFIG_PARAMETERS", "GIT_CONFIG")
_GIT_CONFIG_FILE_ENV = ("GIT_CONFIG_GLOBAL", "GIT_CONFIG_SYSTEM")
# Options that select a remote program or configuration, for every consumer.
_URL_DENIED_OPTIONS = ("--upload-pack", "--receive-pack", "--exec", "--config", "--template", "-c", "-C", "-u")
# Closed option tables per repository-URL consumer: flags and value options.
_GIT_URL_COMMANDS = frozenset({"clone", "fetch", "pull", "ls-remote", "remote", "submodule"})
_GIT_URL_ACTIONS = {"remote": frozenset({"add", "set-url"}), "submodule": frozenset({"add", "set-url"})}
_GIT_URL_OPTIONS = frozenset({
    "--", "-q", "-v", "-n", "-f", "-b", "-o", "-t", "--quiet", "--verbose", "--progress", "--no-progress",
    "--bare", "--mirror", "--no-checkout", "--single-branch", "--no-single-branch", "--tags", "--no-tags",
    "--recurse-submodules", "--no-recurse-submodules", "--shallow-submodules", "--no-shallow-submodules",
    "--sparse", "--all", "--prune", "--force", "--dry-run", "--heads", "--refs", "--rebase", "--no-rebase",
    "--ff-only", "--ff", "--no-ff", "--append", "--unshallow", "--depth", "--branch", "--origin", "--filter",
    "--jobs", "--shallow-since", "--shallow-exclude", "--fetch",
})
_PACKAGE_URL_OPTIONS = frozenset({
    "--", "-e", "-U", "-q", "-v", "-p", "--editable", "--upgrade", "--user", "--no-deps", "--force-reinstall",
    "--reinstall", "--quiet", "--verbose", "--no-cache", "--no-cache-dir", "--pre", "--system", "--dev",
    "--frozen", "--locked", "--dry-run", "--from", "--with", "--python",
})
_UV_URL_COMMANDS = (("tool", "install"), ("pip", "install"), ("add",), ("sync",), ("run",))
_PIP_URL_COMMANDS = frozenset({"install", "download", "wheel"})
_FIND_EXEC = frozenset({"-exec", "-execdir", "-ok", "-okdir"})


def _sibling(filename: str):
    # Both the source and payload trees may be imported in one process.
    path = _HOOK_DIR / filename
    key = f"_remote_cli_{path.stem}_{zlib.crc32(os.fsencode(path)):08x}"
    if key not in sys.modules:
        spec = importlib.util.spec_from_file_location(key, path)
        if spec is None or spec.loader is None:
            raise ImportError(f"cannot load {filename}")
        module = importlib.util.module_from_spec(spec)
        sys.modules[key] = module
        try:
            spec.loader.exec_module(module)
        except BaseException:
            del sys.modules[key]
            raise
    return sys.modules[key]


def _basename(word: str) -> str:
    return word.rsplit("/", 1)[-1]


def _strip_quotes(text: str) -> str:
    return text.replace("\\\n", "").translate(_QUOTES)


def _ssh_url(text: str) -> bool:
    match = _SSH_URL.fullmatch(text)
    if match is None:
        return False
    if match["ipv6"] is not None:
        try:
            ipaddress.IPv6Address(match["ipv6"])
        except ValueError:
            return False
    return True


def _git_transport_env(env: Mapping[str, str]) -> bool:
    """Whether the inherited environment can change what git runs or reads for SSH."""
    if any(env.get(name) for name in _GIT_TRANSPORT_ENV):
        return True
    if env.get("GIT_CONFIG_COUNT", "0").strip() not in {"", "0"}:
        return True
    if any(name.startswith("GIT_CONFIG_KEY_") or name.startswith("GIT_CONFIG_VALUE_") for name in env):
        return True
    return any(env.get(name) not in (None, "", os.devnull) for name in _GIT_CONFIG_FILE_ENV)


def _options_known(args, allowed) -> bool:
    """Every option word is in ``allowed`` (None: any long option), none denied."""
    for arg in args:
        if not arg.startswith("-") or arg == "-":
            continue
        key = arg.partition("=")[0]
        if key.startswith(_URL_DENIED_OPTIONS) and key != "--":
            return False
        if allowed is None:
            if not key.startswith("--"):
                return False
        elif key not in allowed:
            return False
    return True


def _url_consumer(name, args, position) -> bool:
    """Whether ``args[position]`` is a repository URL operand of a known consumer.

    ``args`` follow the program ``name``. The subcommand must come first, with
    no global option before it, and every option must be in the consumer's
    closed table. Unknown programs and subcommands are not consumers.
    """
    if position < 1:
        return False
    word = args[position]
    if name == "workbay":
        if args[0] not in {"install", "update"} or not _options_known(args[1:], None):
            return False
        return word.startswith("--remote-url=") or args[position - 1] == "--remote-url"
    if word.startswith("-") and (name != "uv" or not word.startswith(("--with=", "--from="))):
        return False
    if name == "git":
        command = args[0]
        if command not in _GIT_URL_COMMANDS:
            return False
        actions = _GIT_URL_ACTIONS.get(command)
        if actions is not None and (len(args) < 2 or args[1] not in actions):
            return False
        return _options_known(args[1:], _GIT_URL_OPTIONS)
    if name == "uv":
        for command in _UV_URL_COMMANDS:
            if tuple(args[:len(command)]) == command:
                break
        else:
            return False
        if position < len(command) or not _options_known(args[len(command):], _PACKAGE_URL_OPTIONS):
            return False
        if command == ("run",):
            return word.startswith("--with=") or args[position - 1] == "--with"
        return True
    if name in {"pip", "pip3"}:
        return args[0] in _PIP_URL_COMMANDS and _options_known(args[1:], _PACKAGE_URL_OPTIONS)
    return False


def _is_cat_substitution(word: _Word) -> bool:
    if word.text != _SUBSTITUTION or len(word.children) != 1:
        return False
    child = word.children[0]
    commands = [stage for stage in child.stages if stage.words or stage.redirects]
    return (
        child.opener in {"$(", "\x60"}
        and len(commands) == 1
        and not commands[0].redirects
        and [w.text for w in commands[0].words] in (["cat"], ["cat", "-"])
    )


class _Unmodelled(Exception):
    """The policy cannot resolve a construct or the scan deadline expired."""


class _Input:
    def __init__(self, text: str | None = None, *, evidence: str = "", kind: str = ""):
        self.text = text
        self.evidence = evidence
        self.kind = kind


class _Word(NamedTuple):
    text: str
    dynamic: bool
    quoted: bool
    assignment: bool
    children: list[_Script]


class _Stage(NamedTuple):
    words: list[_Word]
    redirects: list[_Input]
    stdin: _Input | None
    stdout_redirected: bool
    separator: str
    data_only: bool
    compound: bool


class _Script:
    def __init__(self, opener=""):
        self.opener = opener
        self.stages = []


class _Frame:
    """The lexical state of one script, or of an expandable heredoc body."""

    def __init__(self, text, index=0, opener="", heredoc=None):
        self.text = text
        self.index = index
        self.stop = ")" if opener in {"$(", "<(", ">("} else ""
        self.script = _Script(opener)
        self.heredoc = heredoc
        self.groups = []
        self.quotes = []
        self.double_quotes = 0
        self.cases = []
        self.braces = 0
        self.words = []
        self.parts = []
        self.redirects = []
        self.pending = []
        self.redirect = None
        self.stdin = None
        self.stdout_redirected = False
        self.dynamic = self.quoted = False
        self.assignment = None
        self.children = []

    def command_start(self):
        return all(word.assignment or (word.text in _PREFIXES and not word.quoted) for word in self.words)

    def finish_word(self):
        if not self.parts:
            return
        value = "".join(self.parts)
        if self.redirect is None:
            plain = not self.dynamic and not self.quoted
            phase = self.cases[-1] if self.cases else None
            if phase == "subject":
                self.cases[-1] = "in"
            elif phase == "in" and plain and value == "in":
                self.cases[-1] = "pattern"
            elif plain and value == "esac" and phase in {"pattern", "body"} and self.command_start():
                self.cases.pop()
            elif plain and value == "case" and phase != "pattern" and self.command_start():
                self.cases.append("subject")
            self.words.append(_Word(value, self.dynamic, self.quoted, bool(self.assignment), self.children))
        else:
            op, fd = self.redirect
            if op in {"<<", "<<-"}:
                source = _Input(kind="quoted_heredoc" if self.quoted else "heredoc")
                self.pending.append((source, value, op == "<<-"))
            elif op == "<<<":
                source = (_Input(evidence=value, kind="here_string") if self.dynamic
                          else _Input(value + "\n", kind="here_string"))
            else:
                source = _Input(evidence=value, kind="file")
            self.redirects.append(source)
            if fd == "0":
                self.stdin = source
            self.redirect = None
        self.parts = []
        self.dynamic = self.quoted = False
        self.assignment = None
        self.children = []

    def finish_stage(self, separator):
        self.finish_word()
        if self.redirect is not None:
            raise _Unmodelled("redirect without an operand")
        data_only = self.groups[-1:] == ["array"] or bool(self.cases and self.cases[-1] != "body")
        compound = bool(self.groups or self.braces or self.cases)
        self.script.stages.append(_Stage(
            self.words, self.redirects, self.stdin, self.stdout_redirected, separator, data_only, compound,
        ))
        self.words = []
        self.redirects = []
        self.stdin = None
        self.stdout_redirected = False


def _read_heredocs(frame, check):
    expansions = []
    for source, delimiter, strip_tabs in frame.pending:
        lines = []
        logical = []
        while frame.index < len(frame.text):
            check()
            end = frame.text.find("\n", frame.index)
            end = len(frame.text) if end < 0 else end + 1
            line = frame.text[frame.index:end]
            frame.index = end
            if strip_tabs:
                line = line.lstrip("\t")
            if source.kind == "heredoc" and line.endswith("\\\n"):
                content = line[:-1]
                if (len(content) - len(content.rstrip("\\"))) % 2:
                    logical.append(content[:-1])
                    continue
            if logical:
                logical.append(line)
                line = "".join(logical)
                logical.clear()
            if line.removesuffix("\n") == delimiter:
                break
            lines.append(line)
        lines.extend(logical)
        body = "".join(lines)
        if source.kind == "heredoc" and any(char in body for char in "$\x60\\"):
            expansions.append(_Frame(body, heredoc=source))
        else:
            source.text = body
    frame.pending.clear()
    return expansions


def _backtick(text, start, check):
    parts = []
    for match in _BACKTICK.finditer(text, start):
        check()
        parts.append(text[start:match.start()])
        if match[1] is None:
            return "".join(parts), match.end()
        parts.append(match[1])
        start = match.end()
    raise _Unmodelled("open backtick substitution")


def _lex(text, check):
    """Keep lexical contexts on a stack. Each substitution owns its body."""
    stack = [_Frame(text)]
    scripts = [stack[0].script]
    while stack:
        check()
        frame = stack[-1]
        src, i = frame.text, frame.index
        if i == len(src):
            if frame.heredoc is None:
                frame.finish_word()
            if frame.stop or frame.groups or frame.quotes or frame.cases or frame.braces:
                raise _Unmodelled("open shell construct")
            if frame.heredoc is not None:
                value = "".join(frame.parts)
                if frame.dynamic:
                    frame.heredoc.evidence = value
                else:
                    frame.heredoc.text = value
                stack.pop()
                continue
            frame.finish_stage("")
            stack.pop()
            stack.extend(reversed(_read_heredocs(frame, check)))
            continue

        char = src[i]
        following = src[i + 1:i + 2]
        quote = frame.quotes[-1] if frame.quotes else ""
        delimiter = frame.redirect is not None and frame.redirect[0] in {"<<", "<<-"}
        shell = not quote and frame.heredoc is None
        frame.index += 1

        if char == "\\":
            if not following:
                raise _Unmodelled("unfinished escape")
            if shell or following in ('\n', '\\', '$', '\x60') or (quote == '"' and following == '"'):
                if following != "\n":
                    frame.parts.append(following)
                    if shell:
                        frame.quoted = True
                frame.index += 1
                continue

        if char == ")" and shell:
            frame.finish_word()
            if frame.cases and frame.cases[-1] == "pattern":
                frame.finish_stage(")")
                frame.cases[-1] = "body"
                continue
            if frame.stop and not frame.groups:
                if frame.pending or frame.cases or frame.braces:
                    raise _Unmodelled("unclosed construct in substitution")
                frame.finish_stage("")
                stack.pop()
                stack[-1].index = frame.index
                continue

        opener = ""
        if not delimiter:
            if char == "\x60":
                opener = char
            elif char == "$" and following == "(" and not src.startswith("$((", i):
                opener = "$("
            elif char in "<>" and following == "(" and (shell or (quote == "}" and not frame.double_quotes)):
                opener = char + following
        if opener:
            if opener == "\x60":
                body, frame.index = _backtick(src, frame.index, check)
                child = _Frame(body, opener=opener)
            else:
                child = _Frame(src, i + len(opener), opener)
            scripts.append(child.script)
            frame.parts.append(_SUBSTITUTION)
            frame.dynamic = True
            frame.children.append(child.script)
            stack.append(child)
            continue

        if char == "$" and not delimiter:
            if following == "{":
                frame.parts.append(char + following)
                frame.quotes.append("}")
                frame.dynamic = True
                frame.index += 1
                continue
            if src.startswith("$((", i):
                frame.parts.append("$((")
                frame.quotes.extend((")", ")"))
                frame.dynamic = True
                frame.index += 2
                continue
            if src.startswith("$[", i):
                frame.parts.append("$[")
                frame.quotes.append("]")
                frame.dynamic = True
                frame.index += 1
                continue
            if shell and following == "'":
                quoted = _ANSI_QUOTE.match(src, frame.index)
                if quoted is None:
                    raise _Unmodelled("open ANSI-C quote")
                value = quoted[0][1:-1]
                frame.parts.append(value)
                frame.dynamic |= "\\" in value
                frame.quoted = True
                frame.index = quoted.end()
                continue
            if shell and following == '"':
                frame.dynamic = True  # Locale can change a translated string.
                continue
            frame.dynamic |= bool(following and (following.isalnum() or following in "_?@*#$!-"))

        if frame.heredoc is None and char == "'" and not frame.double_quotes:
            end = src.find("'", frame.index)
            if end < 0:
                raise _Unmodelled("open single quote")
            frame.parts.append(src[frame.index:end])
            frame.index = end + 1
            frame.quoted = True
        elif frame.heredoc is None and char == '"':
            if quote == '"':
                frame.quotes.pop()
                frame.double_quotes -= 1
            else:
                frame.quotes.append('"')
                frame.double_quotes += 1
                frame.parts.append("")
                frame.quoted = True
        elif quote:
            if char == quote:
                frame.quotes.pop()
            elif quote in {")", "]"} and char == ("(" if quote == ")" else "["):
                frame.quotes.append(quote)
            frame.parts.append(char)
        elif frame.heredoc is not None:
            frame.parts.append(char)
        elif char in " \t":
            frame.finish_word()
        elif char == "#" and not frame.parts:
            end = src.find("\n", frame.index)
            frame.index = len(src) if end < 0 else end
        elif char in "<>" or src.startswith("&>", i):
            op = next(op for op in _REDIRECTS if src.startswith(op, i))
            fd = "0" if op.startswith("<") else "1"
            if frame.redirect is None and frame.parts and not frame.quoted:
                value = "".join(frame.parts)
                if re.fullmatch(r"[0-9]+", value):
                    fd = value.lstrip("0") or "0"
                    frame.parts = []
            frame.finish_word()
            if frame.redirect is not None:
                raise _Unmodelled("redirect without an operand")
            frame.redirect = op, fd
            frame.stdout_redirected |= fd == "1" or op.startswith("&")
            frame.index = i + len(op)
        elif char == "(":
            if frame.cases and frame.cases[-1] == "pattern":
                if frame.parts:
                    raise _Unmodelled("ambiguous case pattern")
            else:
                array = frame.assignment and bool(_ASSIGNMENT.fullmatch("".join(frame.parts)))
                frame.finish_stage(char)
                frame.groups.append("array" if array else "group")
        elif char in ";&|\n)" or (
            not frame.parts
            and frame.command_start()
            and (
                (char == "{" and following in {"", " ", "\t", "\n"})
                or (char == "}" and following in {"", " ", "\t", "\n", ";", ")", "&", "|"})
            )
        ):
            sep = next((sep for sep in _SEPARATORS if src.startswith(sep, i)), char)
            frame.index = i + len(sep)
            continued = (char == "\n" and not (frame.words or frame.parts or frame.redirects or frame.redirect)
                         and frame.script.stages and frame.script.stages[-1].separator in {"|", "|&", "&&", "||"})
            if not continued:
                frame.finish_stage(sep)
            if char == ")":
                if not frame.groups:
                    raise _Unmodelled("unexpected closing parenthesis")
                frame.groups.pop()
            elif char == "{":
                frame.braces += 1
            elif char == "}":
                if not frame.braces:
                    raise _Unmodelled("unexpected closing brace")
                frame.braces -= 1
            elif sep in {";;", ";&", ";;&"} and frame.cases:
                frame.cases[-1] = "pattern"
            elif char == "\n":
                stack.extend(reversed(_read_heredocs(frame, check)))
        else:
            if char == "=" and not frame.quoted and frame.assignment is None:
                frame.assignment = bool(_ASSIGNMENT.fullmatch("".join(frame.parts) + "="))
            frame.dynamic |= (char in "*?{}" or (char == "[" and bool(following) and not following.isspace())
                              or (char == "~" and not frame.parts))
            frame.parts.append(char)
    return scripts


def _operand_positions(words, short_flags, short_values, *, flags=(), values=(), option_values=False):
    """Prove operand positions using option arity. Unknown options void proof."""
    pending_value = False
    options = True
    known = True
    for index, operand in enumerate(words):
        word = operand.text
        if pending_value:
            pending_value = False
            if operand.dynamic:
                known = False
            elif option_values:
                yield index
        elif not options:
            yield index
        elif not known:
            continue
        elif operand.dynamic and (
            not word.startswith(("/", "~/", "./", "../")) or "$" in word or _SUBSTITUTION in word
        ):
            known = False
        elif word == "--":
            options = False
        elif word == "-" or not word.startswith("-"):
            yield index
        elif word.startswith("--"):
            key, equal, _value = word.partition("=")
            if key in values:
                pending_value = not equal
                if equal and option_values:
                    yield index
            elif key not in flags or equal:
                known = False
        else:
            for offset, flag in enumerate(word[1:], 2):
                if flag in short_values:
                    pending_value = offset == len(word)
                    if not pending_value and option_values:
                        yield index
                    break
                if flag not in short_flags:
                    known = False
                    break


def _data_positions(name, args, remote):
    """Only these positions can discharge marker evidence as data."""
    argv = [arg.text for arg in args]
    if name == "rg":
        return _operand_positions(
            args, _RG_FLAGS, _RG_VALUES, flags=("--line-number", "--no-heading", "--fixed-strings"),
            values=("--regexp", "--file", "--glob", "--pre-glob", "--type"), option_values=not remote,
        )
    if name == "command" and argv[:1] in (["-v"], ["-V"]):
        return range(1, len(args))
    if remote:
        if name in {"test", "[", "[["}:
            return range(len(args))
        if name == "systemctl":
            verb = next((i for i, arg in enumerate(argv) if arg not in {"--user", "--system"}), len(args))
            if argv[verb:verb + 1] == ["status"]:
                return (verb + 1 + i for i in _operand_positions(
                    args[verb + 1:], "lq", "n", flags=("--no-pager", "--full"), values=("--lines",),
                ))
        if name in _REMOTE_DATA:
            return _operand_positions(args, *_REMOTE_DATA[name])
        return ()
    if name in _LOCAL_DATA:
        return range(len(args))
    if name == "git" and argv[:1] in (["commit"], ["log"], ["status"], ["show"]):
        return (1 + i for i in _operand_positions(
            args[1:], "aqsuv", "mFn", flags=("--oneline", "--short", "--porcelain", "--amend", "--no-edit"),
            values=("--message", "--file", "--author", "--format", "--pretty"), option_values=True,
        ))
    if name == "gh" and argv[:2] in (["pr", "create"], ["pr", "edit"]):
        return (2 + i for i in _operand_positions(
            args[2:], "dw", "abtBHFRT", flags=("--draft", "--fill", "--web"),
            values=("--title", "--body", "--body-file", "--base", "--head", "--assignee", "--reviewer",
                    "--label", "--repo"), option_values=True,
        ))
    if name == "find":
        return _find_patterns(argv)
    return ()


def _find_patterns(argv):
    # Pattern operands have known arity before the first command expression.
    words = iter(enumerate(argv))
    for _, arg in words:
        if arg in _FIND_EXEC:
            break
        if arg in {"-name", "-iname", "-path", "-ipath"}:
            operand = next(words, None)
            if operand:
                yield operand[0]


_ESCAPES = dict(zip("abefnrtv\\", "\a\b\x1b\f\n\r\t\v\\"))  # noqa: B905 - Python 3.9 hook floor
_ESCAPE = re.compile(r"\\(.)", re.DOTALL)
_PRINTF_CONVERSION = re.compile(r"(%[sb%])")


def _expand_escapes(text):
    if any(match[1] not in _ESCAPES for match in _ESCAPE.finditer(text)):
        raise ValueError("unsupported literal escape")
    return _ESCAPE.sub(lambda match: _ESCAPES[match[1]], text)


def _literal_stdout(name, args, check):
    """Render supported literal echo/printf forms without executing either."""
    try:
        if name == "echo":
            index, newline, escapes = 0, True, False
            while index < len(args) and re.fullmatch(r"-[neE]+", args[index]):
                check()
                for option in args[index][1:]:
                    if option == "n":
                        newline = False
                    else:
                        escapes = option == "e"
                index += 1
            text = " ".join(args[index:])
            return (_expand_escapes(text) if escapes else text) + ("\n" if newline else "")

        if args[:1] == ["--"]:
            args = args[1:]
        if not args:
            return ""
        if args[0].startswith("-"):
            return None
        parts = _PRINTF_CONVERSION.split(args[0])
        literals = parts[::2]
        conversions = parts[1::2]
        if any("%" in part for part in literals):
            return None
        literals = [_expand_escapes(part) for part in literals]
        values = iter(args[1:])
        slots = sum(option != "%%" for option in conversions)
        repeats = max(1, (len(args) + slots - 2) // slots) if slots else 1
        output = []
        for _ in range(repeats):
            check()
            output.append(literals[0])
            for option, trailing in zip(conversions, literals[1:]):  # noqa: B905 - Python 3.9 hook floor
                value = "%" if option == "%%" else next(values, "")
                output.extend((_expand_escapes(value) if option == "%b" else value, trailing))
        return "".join(output)
    except ValueError:
        return None


def _ssh_command(words):
    """Resolve OpenSSH options, including packed flags and post-host options."""
    index, host, remote = 0, None, None
    while index < len(words):
        word = words[index]
        text = word.text
        if word.dynamic:
            raise _Unmodelled("dynamic SSH option or host")
        if text == "--":
            index += 1
            if host is None and index < len(words):
                if words[index].dynamic:
                    raise _Unmodelled("dynamic SSH host")
                host = words[index].text
                index += 1
            break
        if not text.startswith("-") or text == "-":
            if host is not None:
                break
            host = text
            index += 1
            continue
        index += 1
        for offset, flag in enumerate(text[1:], 2):
            if flag in _SSH_FLAGS:
                continue
            if flag not in _SSH_VALUES:
                raise _Unmodelled("unknown SSH option")
            value = text[offset:]
            if not value:
                if index == len(words) or words[index].dynamic:
                    raise _Unmodelled("unresolved SSH option value")
                value = words[index].text
                index += 1
            if flag == "o":
                match = _SETTING.fullmatch(value)
                if not match:
                    raise _Unmodelled("missing SSH setting value")
                key, setting = match[1].lower(), match[2]
                if key == "remotecommand" and remote is None:
                    remote = "" if setting.lower() == "none" else setting
                elif key not in _SSH_SETTINGS:
                    raise _Unmodelled("unknown SSH setting")
            break
    if not host or any(word.dynamic for word in words[index:]) or (remote is not None and index < len(words)):
        raise _Unmodelled("unresolved SSH destination or remote command")
    return remote if remote is not None else " ".join(word.text for word in words[index:])


def _shell_mode(words):
    """Find a shell's stdin mode or its -c operand."""
    operands = iter(words)
    for word in operands:
        arg = word.text
        if word.dynamic:
            raise _Unmodelled("dynamic shell options or script")
        if arg in {"-o", "+o", "-O", "+O", "--rcfile", "--init-file"}:
            next(operands, None)
        elif arg == "--":
            script = next(operands, None)
            return script is None or script.text == "-" or script.text in _STDIN_PATHS, None
        elif not arg.startswith(("-", "+")) or arg == "-":
            return arg == "-" or arg in _STDIN_PATHS, None
        elif arg.startswith("-") and not arg.startswith("--"):
            if "c" in arg[1:]:
                return False, next(operands, None)
            if "s" in arg[1:]:
                return True, None
    return True, None


class _Projection:
    def __init__(self, read):
        self.read = read

    @cached_property
    def clis(self):
        value = self.read()
        if not isinstance(value, Mapping) or not value:
            return None
        for name, backends in value.items():
            if not isinstance(name, str) or not re.fullmatch(r"[A-Za-z0-9_.-]+", name) or name in {".", ".."}:
                return None
            if not isinstance(backends, list) or not backends or not all(
                isinstance(backend, str) and re.fullmatch(r"[A-Za-z0-9_.-]+", backend)
                for backend in backends
            ):
                return None
        return value

    @cached_property
    def markers(self):
        names = sorted(self.clis, key=lambda name: (-len(name), name))
        return re.compile("|".join(map(re.escape, names)))


class _Job(NamedTuple):
    text: str
    remote: bool = False
    stdin: _Input | None = None
    appends_input: bool = False
    root: bool = False


class _Scanner:
    def __init__(self, projection):
        self.projection = projection
        self.deadline = time.monotonic() + _SCAN_SECONDS
        self.work = []
        self.parsed = {}
        self.root = ""

    def check(self):
        if time.monotonic() >= self.deadline:
            raise _Unmodelled("scan deadline expired")

    def opaque(self, evidence):
        match = self.projection.markers.search(_strip_quotes(evidence))
        return _UNMODELLED, match[0] if match else None

    def read_input(self, source, remote, *, pipe_ok=True):
        if source is None or source.text is None or (source.kind == "pipe" and not pipe_ok):
            if remote:
                return self.opaque(source.evidence if source else "")
            if (
                source is not None
                and source.text is None
                and source.evidence
                and _SSH.search(_strip_quotes(source.evidence))
            ):
                return _UNMODELLED, None
        elif source.text:
            self.work.append(_Job(source.text, remote))
        return None

    def ssh(self, argv, stdin, appends_input, bare):
        if self.projection.clis is None:
            return _UNAVAILABLE, None
        text = None
        if not (argv[0].dynamic or appends_input):
            try:  # noqa: SIM105 -- an unresolved form falls through to the opaque check.
                text = _ssh_command(argv[1:])
            except _Unmodelled:
                pass
        if text is None:
            return self.opaque(" ".join(word.text for word in argv[1:]))
        if text:
            self.work.append(_Job(text, True, stdin))
        elif not bare:
            return self.read_input(stdin, True)
        return None

    def shell_input(self, words, stdin, remote):
        reads_stdin, operand = _shell_mode(words)
        if reads_stdin:
            return self.read_input(stdin, remote), (stdin is not None and stdin.text is not None)
        if operand is None:
            return None, False
        if _is_cat_substitution(operand):
            # The frozen substitution control uses a partial line from a pipe.
            pipe_ok = not remote or bool(stdin and stdin.text and stdin.text.endswith("\n"))
            consumed = stdin is not None and stdin.text is not None and (stdin.kind != "pipe" or pipe_ok)
            return self.read_input(stdin, remote, pipe_ok=pipe_ok), consumed
        if operand.dynamic:
            if remote:
                return (_UNMODELLED, None), False
            if stdin is not None:
                return self.read_input(stdin, False), (stdin.text is not None)
            return None, False
        if operand.text:
            self.work.append(_Job(operand.text, remote, stdin))
            return None, (stdin is not None and stdin.text is not None)
        return None, False

    def ssh_url_data(self, job, stage, start, name, index, appends, execution_output):
        """Whether the word at ``index`` is a literal SSH-transport URL passed as data.

        Only an operand of a known repository consumer (``_url_consumer``) or a
        plain variable assignment qualifies. Git transport runs a fixed remote
        command unless the text or the inherited environment selects the SSH
        program, git configuration, or a remote program. Any expansion, a
        projected CLI name, a launcher, appended input, or an unavailable
        projection keeps the refusal.
        """
        words = stage.words
        if job.remote or execution_output or appends or index == start:
            return False
        if any(word.dynamic for word in words):
            return False
        text = words[index].text
        if start < len(words):
            # An option value (--remote-url=URL) or a bare operand.
            field = _FIELD.match(text) if text.startswith("-") else None
            if index < start or not _ssh_url(text[field.end():] if field else text):
                return False
            if not _url_consumer(name, [word.text for word in words[start + 1:]], index - start - 1):
                return False
        else:
            # A plain variable assignment (REMOTE=URL) with no command.
            field = _FIELD.match(text)
            if not words[index].assignment or field is None or not _ssh_url(text[field.end():]):
                return False
        if self.projection.clis is None or _git_transport_env(os.environ):
            return False
        for source in (self.root, job.text):
            plain = _strip_quotes(source)
            if "$" in source or "\x60" in source or _SSH_PROGRAM.search(plain):
                return False
            if self.projection.markers.search(plain):
                return False
        return True

    def account(self, stage, marker, job, stdin, bare, execution_output, executable_outputs):
        if stage.data_only and not job.remote:
            return None
        # Prefixes affect argv positioning. The evidence pass still sees them.
        words = stage.words
        start = 0
        while start < len(words) and (
            words[start].assignment or (words[start].text in _PREFIXES and not words[start].quoted)
        ):
            start += 1
        argv = [word.text for word in words]
        name = _basename(argv[start]) if start < len(words) and not words[start].dynamic else ""
        data = {start + 1 + i for i in _data_positions(name, words[start + 1:], job.remote)}
        if start < len(words):
            executable_outputs.update(words[start].children)
        if execution_output:
            for word in words:
                executable_outputs.update(word.children)
        occurrences = [(i, match[0]) for i, value in enumerate(argv)
                       if (match := marker.search(_strip_quotes(value)))]
        appends, previous = job.appends_input, 0
        for i, cli in occurrences:
            self.check()
            if i in data:
                if execution_output:
                    return _UNMODELLED, cli if job.remote else None
                continue
            if job.remote:
                return _DIRECT, cli
            appends |= any(_basename(word) in _INPUT_LAUNCHERS or word in _FIND_EXEC
                           for word in argv[previous:i])
            previous = i
            value = argv[i]
            field = _FIELD.match(value) if i != start else None
            operand = value[field.end():] if field else value
            if i == start and name == "sshpass":
                continue
            if _basename(operand) == "ssh":  # noqa: SIM102 -- the comment below scopes the inner test.
                # A path can contain spaces. In an operand, also consider whether
                # those spaces separate words in a string of shell code.
                if i == start or not re.search(r"\s", operand) or i + 1 < len(words):
                    if i != start and i + 1 == len(words) and not appends:
                        continue
                    if i != start and not words[i].dynamic and re.search(r"\s", operand):
                        self.work.append(_Job(operand, appends_input=appends))
                    found = self.ssh(words[i:], stdin if i == start else None,
                                     appends, bare and i == 0 and len(words) == 2)
                    if found is not None or i == start:
                        return found
                    continue
            if not words[i].dynamic and re.search(r"[\s;|&()'\"]", operand) and operand != job.text:
                self.work.append(_Job(operand, appends_input=appends))
                continue
            if self.ssh_url_data(job, stage, start, name, i, appends, execution_output):
                continue
            return _UNMODELLED, None

        consumed_stdin = False
        for i in range(start, len(words)):
            if i in data:
                continue
            cmd = _basename(argv[i])
            if cmd in _SHELLS:
                found, consumed = self.shell_input(words[i + 1:], stdin, job.remote)
                consumed_stdin |= consumed
                if found is not None:
                    return found
                if i == start:
                    break
            elif cmd in {"source", "."}:
                rest = words[i + 1:]
                if rest and rest[0].text == "--":
                    rest = rest[1:]
                target = rest[0].text if rest else ""
                if target in _STDIN_PATHS:
                    found = self.read_input(stdin, job.remote)
                    consumed_stdin |= stdin is not None and stdin.text is not None
                    if found is not None:
                        return found
                if i == start:
                    break
            elif cmd == "eval":
                if any(_is_cat_substitution(w) for w in words[i + 1:]):
                    pipe_ok = not job.remote or bool(stdin and stdin.text and stdin.text.endswith("\n"))
                    found = self.read_input(stdin, job.remote, pipe_ok=pipe_ok)
                    consumed_stdin |= stdin is not None and stdin.text is not None and (stdin.kind != "pipe" or pipe_ok)
                    if found is not None:
                        return found
        inert_input = name in (_REMOTE_DATA if job.remote else _LOCAL_DATA) or name == "rg"
        if not inert_input:
            for source in stage.redirects:
                if source.kind not in {"heredoc", "here_string"} or (source is stdin and consumed_stdin):
                    continue
                text = source.text if source.text is not None else source.evidence
                match = marker.search(_strip_quotes(text))
                if match and job.remote:
                    return _DIRECT, match[0]
                if match and source.text is None:
                    return _UNMODELLED, None
                if match:
                    self.work.append(_Job(text))
        return None

    def scan(self, command):
        self.root = command
        self.work.append(_Job(command, root=True))
        done = set()
        while self.work:
            self.check()
            job = self.work.pop()
            if job in done:
                continue
            done.add(job)
            marker = self.projection.markers if job.remote else _SSH
            if not job.root and not job.remote and not marker.search(_strip_quotes(job.text)):  # noqa: SIM102
                if job.stdin is None or not marker.search(_strip_quotes(job.stdin.text or job.stdin.evidence)):
                    continue
            if job.text not in self.parsed:
                self.parsed[job.text] = _lex(job.text, self.check)
            scripts = self.parsed[job.text]
            executable_outputs = set()
            for script in scripts:
                incoming = None
                inherited = job.stdin if script is scripts[0] else None
                for stage in script.stages:
                    self.check()
                    stdin = stage.stdin if stage.stdin is not None else incoming
                    if stdin is None and not stage.compound:
                        stdin = inherited
                    bare = job.root and len(scripts) == 1 and len(script.stages) == 1 and not stage.redirects
                    found = self.account(stage, marker, job, stdin, bare,
                                         script in executable_outputs, executable_outputs)
                    if found is not None:
                        return found
                    if stage.stdin is not None and [word.text for word in stage.words] == ["exec"]:
                        inherited = _Input(evidence=stage.stdin.evidence, kind="file")
                    incoming = None
                    if stage.separator in _PIPE:
                        text = None
                        evidence = ""
                        if stage.words and not stage.stdout_redirected and not any(word.dynamic for word in stage.words):
                            cmd0 = stage.words[0].text
                            if cmd0 in {"printf", "echo"}:
                                text = _literal_stdout(
                                    cmd0, [word.text for word in stage.words[1:]], self.check,
                                )
                            elif _basename(cmd0) == "cat" and [w.text for w in stage.words[1:]] in (  # noqa: SIM102
                                [], ["-"], ["--"], ["--", "-"],
                            ):
                                if stdin is not None:
                                    text = stdin.text
                                    if text is None and stdin.kind in {"heredoc", "here_string", "pipe"}:
                                        evidence = stdin.evidence
                        incoming = _Input(text, evidence=evidence, kind="pipe")
        self.check()
        return None


def _decide(command, projection):
    if os.environ.get(_BYPASS_ENV) == "1":
        return {"action": "allow", "reason": "operator_override", "cli": None}
    if not _SSH.search(_strip_quotes(command)):
        return {"action": "allow", "reason": "ok", "cli": None}
    try:
        finding = _Scanner(projection).scan(command)
    except _Unmodelled:
        finding = _UNMODELLED, None
    if finding is None:
        return {"action": "allow", "reason": "ok", "cli": None}
    reason, cli = finding
    return {"action": "block", "reason": reason, "cli": cli}


def decide(command: str, clis: Mapping[str, list[str]] | None) -> dict:
    """Evaluate a shell command. The hook entry point records any override."""
    return _decide(command, _Projection(lambda: clis))


def _load_projection():
    try:
        value = json.loads((_HOOK_DIR / "_remote_agent_clis.json").read_text(encoding="utf-8"))
    except (OSError, ValueError, RecursionError):
        return None
    return value.get("clis") if isinstance(value, dict) and value.get("schema") == _SCHEMA else None


def _audit_override(payload: dict) -> None:
    cwd = payload.get("cwd")
    root = Path(os.environ["CLAUDE_PROJECT_DIR"]) if os.environ.get("CLAUDE_PROJECT_DIR") else (
        Path(cwd) if isinstance(cwd, str) and cwd else Path.cwd()
    )
    directory = root / ".task-state"
    directory.mkdir(parents=True, exist_ok=True)
    record = {
        "event": "remote_agent_cli_guard_bypass",
        "reason": "operator_override",
        "bypass_var": _BYPASS_ENV,
        "bypass_source": "env",
        "ts": datetime.datetime.now(datetime.timezone.utc).isoformat(),  # noqa: UP017 -- hooks may run on Python 3.10
    }
    with (directory / "remote_agent_cli_guard_bypass.jsonl").open("a", encoding="utf-8") as stream:
        stream.write(json.dumps(record) + "\n")


def _shell_call(payload: dict):
    adapter = _sibling("_shell_tool_payload.py")
    if "toolCall" in payload:
        agy = _sibling("_agy_hook_adapter.py")
        payload = agy.normalize_stdin_payload(payload, agy.resolve_workspace_root(payload))
    # agy's hook runner normalizes the envelope but preserves run_command.
    # Adapt the one alias here until the shared extractor recognizes it.
    for key in adapter.TOOL_NAME_KEYS:
        if name := payload.get(key):
            if isinstance(name, str) and name.lower() == "run_command":
                agy = _sibling("_agy_hook_adapter.py")
                args = agy._normalize_tool_input(adapter._tool_input(payload))
                payload = {**payload, key: "Bash", "tool_input": args}
            break
    call = adapter.extract_shell_call(payload, top_level_command=True, allow_empty_command=True)
    if call is None and adapter.shell_tool_name(payload) is not None:
        raise ValueError("shell payload command must be a string")
    return call


def _refusal(decision: dict, clis: Mapping[str, list[str]] | None) -> str:
    reason, cli = decision["reason"], decision["cli"]
    if cli is None:
        route = (
            "SSH call while the CLI projection is unavailable"
            if reason == _UNAVAILABLE
            else "SSH call with an unresolved command or script input"
        )
        dispatch = "run_offload_pass backend=<id>"
    else:
        backends = clis[cli]
        route = f"raw SSH invocation of {cli} (backends: {', '.join(backends)})"
        dispatch = " or ".join(f"run_offload_pass backend={backend}" for backend in backends)
    return (
        f"BLOCKED: {reason}: {route}. Dispatch with {dispatch} "
        "and check auth with list_available_backends(probe=true). "
        'A raw non-login SSH command skips the VM credential environment file and can falsely report "Not logged in".'
    )


def _timeout(_signum, _frame):
    raise TimeoutError("hook deadline exceeded")


def main() -> int:
    try:
        previous_handler = signal.signal(signal.SIGALRM, _timeout)
        try:
            signal.setitimer(signal.ITIMER_REAL, _HOOK_SECONDS)
            payload = json.load(sys.stdin)
            if not isinstance(payload, dict):
                raise ValueError("hook payload must be an object")  # noqa: TRY004 -- reported by type name
            call = _shell_call(payload)
            if call is None:
                return 0
            projection = _Projection(_load_projection)
            decision = _decide(call.command, projection)
            if decision["reason"] == "operator_override":
                _audit_override(payload)
            if decision["action"] == "allow":
                return 0
            print(_refusal(decision, projection.clis if decision["cli"] is not None else None), file=sys.stderr)
            return 2
        finally:
            signal.setitimer(signal.ITIMER_REAL, 0)
            signal.signal(signal.SIGALRM, previous_handler)
    except Exception as exc:  # noqa: BLE001 -- any guard failure must refuse
        # Report the exception type without echoing shell text or credentials.
        print(f"BLOCKED: remote agent CLI guard itself failed ({type(exc).__name__}).", file=sys.stderr)
        return 2


if __name__ == "__main__":
    sys.exit(main())
