"""Conservative, text-only GNU make recipe closure for the remote routing hook."""

# ruff: noqa: TRY003, TRY301 -- The proof reports diagnostics at the failing input.
from __future__ import annotations

import fnmatch
import hashlib
import os
import re
import shlex
import stat
import time
from itertools import chain
from pathlib import Path
from typing import NamedTuple

_MAX_BYTES = 512 * 1024
_MAX_SECONDS = 0.5
_MAX_DEPTH = 24
_MAX_EXPRESSION_NESTING = 128
_MAX_STEPS = 32_768
_MAX_VALUES = 32
_MAKEFILES = ("GNUmakefile", "makefile", "Makefile")
_NAME = r"[A-Za-z0-9_.@/-]+"
_TARGET = re.compile(r"[A-Za-z0-9_.%/@+-]+")
_DELIMITERS = {"(": re.compile(r"[()]"), "{": re.compile(r"[{}]")}
_ASSIGN = re.compile(rf"(?:(override)\s+)?(?:(export)\s+)?({_NAME})\s*(:::=|::=|:=|\+=|\?=|!=|=)\s*(.*)")
_DEFERRED_ASSIGNMENTS = {"=", "?=", "+="}
_RECIPE_ASSIGNMENTS = re.compile(r"(?:[A-Za-z_][A-Za-z0-9_]*=[A-Za-z0-9_./@+:-]*[ \t]+)+")
_TARGET_MODIFIERS = re.compile(r"^(?:(?:override|export|unexport|private)\s+)+")
_EXECUTABLE = re.compile(r"[A-Za-z0-9_./@+:-]+")
_SHELL_SYNTAX = frozenset({
    ".", "case", "coproc", "do", "done", "elif", "else", "esac", "eval", "fi",
    "for", "function", "if", "select", "source", "then", "until", "while",
})
_OPAQUE_LAUNCHERS = frozenset({
    "bash", "builtin", "busybox", "command", "dash", "env", "exec", "fish", "flock", "ksh",
    "nice", "nohup", "sh", "stdbuf", "sudo", "time", "timeout", "uv", "xargs", "zsh",
})
_DEFINE = re.compile(rf"define\s+({_NAME})(?:\s*=)?$")
_INCLUDE = re.compile(r"(include|-include|sinclude)\s+(.+)")
_CONDITIONS = {"ifdef", "ifndef", "ifeq", "ifneq"}
_INTERPRETER_PROBE = re.compile(r"\$\(shell test -x '(.+)' && printf yes\)")
_SHELL_PATH = re.compile(r"[A-Za-z0-9_./@+-]+")
_MANIFEST_HELPER = Path("scripts/release_manifest.py")
_MANIFEST_HELPER_SHA256 = "1968feaacf305541e2cafa8818ea2e3b705b601750059de73750d6bd72db111f"
_WORKFLOW_PYTHON_PROBE = (
    'cand=$$(pyenv which python 2>/dev/null || true); if [ -n "$$cand" ] && "$$cand" '
    '-c \'import yaml\' >/dev/null 2>&1; then echo "$$cand"; else command -v python3; fi'
)
_REVIEW_MK = Path("packages/workbay-system/workbay_system/payload/Makefile.d/review-pipeline.mk")
_REVIEW_PROBE_BOUNDARY = "\nINTEGRATION ?= main\n"
_REVIEW_PROBE_SHA256 = "a86ab9a40cdfabc5aac1e73d48c47a243c729bb460af82188214a31d4d04a1c5"
_REVIEW_PACKAGE = Path("packages/workbay-system/workbay_system")
_REVIEW_PROBE_SOURCES = {
    _REVIEW_PACKAGE / "__init__.py": "551acfd4c27ff95c343e28fb8222c73dc1b7fc271b2f49657a764f50623f2f65",
    _REVIEW_PACKAGE / "review_surface_ownership.py": "6b9399fea50faad321b3e89b14858afc37cc2bbb311c54f30dcd22fb2403c647",
}
_SPECIAL = {
    ".DEFAULT",
    ".DELETE_ON_ERROR",
    ".EXPORT_ALL_VARIABLES",
    ".IGNORE",
    ".INTERMEDIATE",
    ".LOW_RESOLUTION_TIME",
    ".NOTINTERMEDIATE",
    ".NOTPARALLEL",
    ".ONESHELL",
    ".PHONY",
    ".POSIX",
    ".PRECIOUS",
    ".SECONDARY",
    ".SECONDEXPANSION",
    ".SILENT",
    ".SUFFIXES",
}
Rule = tuple[str, Path, tuple[str, ...], str]

_EXECUTABLE_ENV = frozenset({
    "BASH_ENV", "BASHOPTS", "CDPATH", "ENV", "GIT_EXEC_PATH", "PATH", "SHELLOPTS",
    "PYTHONEXECUTABLE", "PYTHONHOME", "PYTHONPATH", "PYTHONPLATLIBDIR", "PYTHONSTARTUP",
    "PYTHONUSERBASE", "__PYVENV_LAUNCHER__",
})


def _changes_executable_resolution(name):
    return name in _EXECUTABLE_ENV or name.startswith(("BASH_FUNC_", "LD_", "DYLD_", "PYENV_"))


class Unproven(ValueError):
    """The static proof could not account for some make semantics."""


class _Limit(Unproven):
    """A limit invalidates the whole proof, including during an unused assignment."""


class _Rule(NamedTuple):
    prerequisites: tuple[str, ...]
    recipe: list[str]
    unknown: Unproven | None
    conditional: bool
    double_colon: bool


class _Budget:
    def __init__(self):
        # The hook has a separate wall-clock deadline covering filesystem I/O.
        self.deadline = time.process_time() + _MAX_SECONDS
        self.bytes_left = _MAX_BYTES
        self.steps = _MAX_STEPS

    def check(self, depth=0, *, work=1):
        self.steps -= work
        if self.steps < 0 or time.process_time() >= self.deadline:
            raise _Limit("Makefile proof time or work limit")
        if depth > _MAX_DEPTH:
            raise _Limit("Makefile proof depth limit")

    def read(self, path):
        self.check()
        # O_NONBLOCK and fstat avoid hanging on a FIFO masquerading as a makefile.
        fd = os.open(path, os.O_RDONLY | os.O_NONBLOCK)
        with os.fdopen(fd, "rb") as stream:
            info = os.fstat(stream.fileno())
            if not stat.S_ISREG(info.st_mode) or not info.st_mode & 0o444:
                raise Unproven(f"unreadable Makefile {path}")
            data = stream.read(self.bytes_left + 1)
        self.bytes_left -= len(data)
        if self.bytes_left < 0:
            raise _Limit("Makefile size limit")
        self.check()
        return data.decode("utf-8")


def _lines(text):
    """Join physical continuations and retain the recipe prefix on logical lines."""
    pending = []
    for physical in text.split("\n"):
        line = physical.removesuffix("\r")
        pending.append(line)
        backslashes = len(line) - len(line.rstrip("\\"))
        if backslashes % 2:
            continue
        separator = "\n" if pending[0].startswith("\t") else " "
        if separator == " ":
            for index in range(len(pending) - 1):
                pending[index] = pending[index][:-1].rstrip()
                pending[index + 1] = pending[index + 1].lstrip()
        yield separator.join(pending)
        pending.clear()
    if pending:
        raise Unproven("unterminated Makefile continuation")


def _without_comment(line):
    return re.split(r"(?<!\\)#", line, maxsplit=1)[0].replace(r"\#", "#")


def _goal_name(word):
    while word.startswith("./"):
        word = word[2:]
    return word


def _statements(text):
    """Yield shared syntax records for the runtime proof and tracked-rule audit."""
    if "\x00" in text:
        raise Unproven("NUL in Makefile")
    definition = None
    body = []
    for line in _lines(text):
        if definition:
            if line.strip() == "endef":
                yield "assignment", (None, None, definition, "=", "\n".join(body))
                definition, body = None, []
            elif _DEFINE.fullmatch(line.strip()):
                raise Unproven("nested define")
            else:
                body.append(line)
            continue
        if line.startswith("\t"):
            yield "recipe", line[1:]
            continue
        code = _without_comment(line).lstrip()
        if not code:
            continue
        match = _DEFINE.fullmatch(code.rstrip())
        if match:
            definition = match[1]
            continue
        match = _ASSIGN.fullmatch(code)
        if match:
            yield "assignment", match.groups()
            continue
        code = code.rstrip()
        match = _INCLUDE.fullmatch(code)
        if match:
            yield "include", match.groups()
            continue
        word = code.split(maxsplit=1)[0]
        if word in _CONDITIONS | {"else", "endif"}:
            yield "condition", code
            continue
        lhs, colon, rhs = code.partition(":")
        if (
            colon
            and not rhs.startswith(("=", ":=", "::="))
            and lhs.split()
            and all(_TARGET.fullmatch(name) for name in lhs.split())
        ):
            double_colon = rhs.startswith(":")
            rhs = rhs.removeprefix(":")
            prerequisites, inline, _ = rhs.partition(";")
            # Inline recipes retain shell comments and literal hashes.
            recipe = line.split(";", 1)[1] if inline else None
            yield "rule", ([_goal_name(word) for word in lhs.split()], prerequisites.strip(), recipe, double_colon)
            continue
        yield "other", code
    if definition:
        raise Unproven(f"unterminated define {definition}")


def tracked_rules(paths):
    """Inventory literal declarations across independent tracked Makefiles."""
    for path in paths:
        targets = ()
        prerequisites = ()
        recipe = []

        statements = _statements(path.read_text(encoding="utf-8"))
        for kind, value in chain(statements, [("end", None)]):
            if kind == "recipe":
                if targets:
                    recipe.append(value.strip())
            elif kind != "condition":
                body = "\n".join(recipe)
                yield from ((name, path, prerequisites, body) for name in targets if name not in _SPECIAL)
                targets, recipe = (), []
                if kind == "rule":
                    targets, deps, inline, _double_colon = value
                    prerequisites = tuple(word for word in deps.split() if word != "|")
                    if inline is not None:
                        recipe.append(inline.strip())


def _split(text, delimiter):
    """Split at a delimiter outside make references and balanced parentheses."""
    start = 0
    brackets = []
    for index, char in enumerate(text):
        if char in "({":
            brackets.append(")" if char == "(" else "}")
        elif brackets and char == brackets[-1]:
            brackets.pop()
        elif char == delimiter and not brackets:
            yield text[start:index]
            start = index + 1
    yield text[start:]


def _references(text, *, effects=False):
    """Yield literal text and full make references, including nested references."""
    start = cursor = 0
    while (dollar := text.find("$", cursor)) != -1:
        opener = text[dollar + 1 : dollar + 2]
        if opener not in {"(", "{"}:
            if not effects:
                raise Unproven(f"unexpanded word {text[dollar : dollar + 16]!r}")
            cursor = dollar + 2
            if opener and opener != "$":
                yield True, opener
            continue
        yield False, text[start:dollar]
        nesting = 1
        for delimiter in _DELIMITERS[opener].finditer(text, dollar + 2):
            nesting += 1 if delimiter[0] == opener else -1
            if nesting == 0:
                end = delimiter.start()
                break
        else:
            raise Unproven(f"unclosed Makefile reference {text[dollar : dollar + 32]!r}")
        yield True, text[dollar + 2 : end]
        start = cursor = end + 1
    yield False, text[start:]


def _glob(cwd, pattern, budget):
    """Check the budget even for directory entries that do not match."""
    path = cwd / pattern
    frontier = [Path(path.anchor)]
    for part in path.parts[1:]:
        budget.check()
        if not any(char in part for char in "*?["):
            frontier = [directory / part for directory in frontier]
            continue
        matches = []
        for directory in frontier:
            try:
                with os.scandir(directory) as entries:
                    for entry in entries:
                        budget.check()
                        if (not entry.name.startswith(".") or part.startswith(".")) and fnmatch.fnmatchcase(
                            entry.name, part
                        ):
                            matches.append(Path(entry.path))
            except (FileNotFoundError, NotADirectoryError):
                continue
        frontier = matches
    return sorted(path for path in frontier if os.path.lexists(path))


class _File:
    def __init__(self, proof, cwd, cli, env, env_wins):
        self.proof = proof
        self.budget = proof.budget
        self.cwd = cwd
        self.cli = cli
        self.env = env
        self.env_wins = env_wins
        self.values = {}
        self.overrides = set()
        self.shadowing_env = set()
        self.possible_lazy_values = {}
        self.paths = []
        self.includes = set()
        self.rules = {}
        self.phony = set()
        self.target_settings = set()
        self.exports = set()
        self.unexports = set()
        self.required_recipes = set()
        self.double_colon = {}
        self.checked_sources = set()

    def _products(self, left, right):
        if len(left) * len(right) > _MAX_VALUES or max(map(len, left)) + max(map(len, right)) > _MAX_BYTES:
            raise _Limit("Makefile expansion size limit")
        return tuple(dict.fromkeys(a + b for a in left for b in right))

    def expand(self, text, stack=(), immediate=False):
        self.budget.check(len(stack))
        values = ("",)
        for reference, part in _references(text):
            if reference:
                values = self._products(values, self._reference(part, stack, immediate))
            else:
                values = self._products(values, (part,))
        return values

    def _variable(self, name, stack, immediate, raw=False):
        self.budget.check(len(stack))
        if name in stack:
            raise Unproven(f"recursive variable {name}")
        if name in self.values:
            value = self.values[name]
        elif name in self.cli:
            value = self.cli[name]
        elif name in self.env and name != "SHELL":
            value = self.env[name]
        elif name == "MAKE":
            value = ("make",)
        elif name == "CURDIR":
            value = (str(self.cwd),)
        elif name == "MAKEFILE_LIST":
            value = (" ".join(self.paths),)
        else:
            raise Unproven(f"undefined variable {name}")
        if isinstance(value, Unproven):
            raise value
        if isinstance(value, tuple):
            return value
        inputs = (value, self.env[name]) if name in self.shadowing_env else (value,)
        if raw:
            return tuple(dict.fromkeys(inputs))
        return tuple(
            dict.fromkeys(expanded for text in inputs for expanded in self.expand(text, (*stack, name), immediate))
        )

    def _reference(self, part, stack, immediate):
        self.budget.check(len(stack))
        if re.fullmatch(_NAME, part):
            return self._variable(part, stack, immediate)
        function, _, arg = part.partition(" ")
        if function == "if":
            args = list(_split(arg, ","))
            if len(args) not in {2, 3}:
                raise Unproven("unparsed if expression")
            condition, yes, *no = args
            # The only opaque condition supported is a parse-time executable
            # path probe. Its output never contributes text to either arm.
            probe = _INTERPRETER_PROBE.fullmatch(condition.strip())
            if immediate and probe:
                paths = self.expand(probe[1], (*stack, "if"))
                if any(not _SHELL_PATH.fullmatch(path) for path in paths):
                    raise Unproven("unproven shell executable-path probe")
            else:
                self.expand(condition, (*stack, "if"), immediate)
            branches = (
                *self.expand(yes.lstrip(), (*stack, "if"), immediate),
                *self.expand(no[0].lstrip() if no else "", (*stack, "if"), immediate),
            )
            if (
                immediate
                and probe
                and any(
                    not re.fullmatch(r"(?:[A-Za-z0-9_./@+-]+/)?python(?:[0-9]+(?:\.[0-9]+)*)?", branch)
                    for branch in branches
                )
            ):
                raise Unproven("shell probe has a nonliteral interpreter branch")
            return tuple(dict.fromkeys(branches))
        if function == "value" and re.fullmatch(_NAME, arg.strip()):
            return self._variable(arg.strip(), stack, immediate, raw=True)
        if function in {"abspath", "dir", "firstword", "lastword", "strip"}:
            values = []
            for value in self.expand(arg, (*stack, function), immediate):
                words = value.split()
                if function == "abspath":
                    words = [os.path.abspath(self.cwd / word) for word in words]
                elif function == "dir":
                    words = [word.rsplit("/", 1)[0] + "/" if "/" in word else "./" for word in words]
                elif function == "firstword":
                    words = words[:1]
                elif function == "lastword":
                    words = words[-1:]
                values.append(" ".join(words))
            return tuple(dict.fromkeys(values))
        raise Unproven(f"unproven Makefile reference $({function[:80]})")

    def _assign(self, override, export, name, operator, value, conditional, reviewed):
        if _changes_executable_resolution(name) and (export or name in self.exports or name in self.env):
            raise Unproven(f"unproven Makefile executable environment variable {name}")
        if name in {
            ".RECIPEPREFIX",
            ".EXTRA_PREREQS",
            "MAKEFILES",
            "MAKEFLAGS",
            "MFLAGS",
            "GNUMAKEFLAGS",
            "MAKEFILE_LIST",
            "CURDIR",
            "VPATH",
            "GPATH",
        }:
            raise Unproven(f"unproven Makefile control variable {name}")
        if export:
            self.exports.add(name)
        self._check_assignment_effects(name, operator, value, reviewed)
        possible = self.possible_lazy_values.get(name)
        if not override and (name in self.cli or name in self.overrides):
            if possible is not None and name not in self.cli and operator in _DEFERRED_ASSIGNMENTS:
                possible[value] = None
            return
        if operator == "?=" and (name in self.values or name in self.env or name in self.cli):
            if possible is not None and name not in self.env and name not in self.cli:
                possible[value] = None
            return
        if self.env_wins and name in self.env and not override and name != "SHELL":
            return
        if operator in {"=", "?="} and (name in self.exports or name in self.env):
            self._check_parse_effects(value, reviewed=reviewed)
        if conditional or operator == "+=":
            # A conditional replacement or append may leave the previous
            # recursive value live even though its expansion is ambiguous.
            possible = self.possible_lazy_values.setdefault(name, {})
            previous = self.values.get(name, self.env.get(name))
            if isinstance(previous, str):
                possible[previous] = None
            if operator in _DEFERRED_ASSIGNMENTS:
                possible[value] = None
        else:
            self.possible_lazy_values.pop(name, None)
        if conditional:
            result = Unproven(f"conditional variable {name}")
        elif operator in {":=", "::="}:
            try:
                result = self.expand(value, immediate=True)
            except _Limit:
                raise
            except Unproven as exc:
                result = Unproven(f"{name} uses {exc}")
        elif operator in {"=", "?="}:
            result = value
        else:
            result = Unproven(f"unproven assignment {name} {operator}")
        self.values[name] = result
        if override:
            self.overrides.add(name)
        # Prove both readings of an environment prefix shadowing a recursive
        # file definition. Delay expansion until use, as make does without -e.
        self.shadowing_env.discard(name)
        if not conditional and operator == "=" and name in self.env and name != "SHELL" and not override:
            self.shadowing_env.add(name)

    def _check_assignment_effects(self, name, operator, value, reviewed=False):
        if operator == "!=":
            raise Unproven(f"unproven parse-time shell assignment {name} !=")
        if operator in {":=", "::=", ":::=", "+="}:
            try:
                self._check_parse_effects(value, reviewed=reviewed)
            except _Limit:
                raise
            except Unproven as exc:
                raise Unproven(f"{name}: {exc}") from exc

    def check_shell_launcher(self):
        if any(self.env.get(name) or self.cli.get(name) or name in self.exports for name in ("BASH_ENV", "ENV")):
            raise Unproven("unproven recipe shell startup file")
        if any(name.startswith("BASH_FUNC_") for name in self.env):
            raise Unproven("unproven exported shell function")
        for setting, allowed in (
            ("SHELL", {"/bin/sh", "/bin/bash", "/usr/bin/env bash"}),
            (".SHELLFLAGS", {"-c", "-ec", "-eu -o pipefail -c"}),
        ):
            defined = setting in self.values or setting in self.cli or (setting in self.env and setting != "SHELL")
            if defined and any(value not in allowed for value in self._variable(setting, (), False)):
                raise Unproven(f"unproven recipe launcher {setting}")

    def _require_probe_source(self, relative, digest):
        if relative in self.checked_sources:
            return
        path = self.cwd / relative
        if (
            self.proof.produced(str(path))
            or self.proof.produced(str(relative))
            or hashlib.sha256(self.budget.read(path).encode("utf-8")).hexdigest() != digest
        ):
            raise Unproven(f"unverified parse-time probe source {relative}")
        self.checked_sources.add(relative)

    def _has_shipped_judge_interpreters(self):
        allowed = {"python3", str(self.cwd / ".venv/bin/python")}
        return all(
            word in allowed and _SHELL_PATH.fullmatch(word)
            for word in self.expand("$(JUDGE_PYTHON)")
        )

    def _check_shell_probe(self, command, reviewed):
        self.check_shell_launcher()
        if reviewed:
            return
        probe = _INTERPRETER_PROBE.fullmatch(f"$(shell {command})")
        if probe and all(_SHELL_PATH.fullmatch(path) for path in self.expand(probe[1])):
            return
        # The shipped workflow discovery only resolves Python and imports
        # PyYAML under the inherited tool environment.
        if command == _WORKFLOW_PYTHON_PROBE:
            return
        if re.fullmatch(r"\$\(JUDGE_PYTHON\) \$\(MANIFEST_HELPER\) list (?:--release-only )?--field name", command):
            helpers = self.expand("$(MANIFEST_HELPER)")
            if (
                helpers == (str(self.cwd / _MANIFEST_HELPER),)
                and _SHELL_PATH.fullmatch(helpers[0])
                and self._has_shipped_judge_interpreters()
            ):
                self._require_probe_source(_MANIFEST_HELPER, _MANIFEST_HELPER_SHA256)
                return
        if (
            command == "$(JUDGE_PYTHON) -c pass >/dev/null 2>&1 && echo 0 || echo $$?"
            and self._has_shipped_judge_interpreters()
        ):
            return
        git = re.fullmatch(r'git -C "(.+)" rev-parse (?:--show-toplevel|HEAD) 2>/dev/null', command)
        if git and all(_SHELL_PATH.fullmatch(path) for path in self.expand(git[1])):
            return
        raise Unproven(f"unproven parse-time shell $(shell {command[:70]})")

    def _check_parse_effects(self, text, seen=frozenset(), depth=0, *, reviewed=False):
        """Reject unverified execution wherever GNU make expands while reading."""
        self.budget.check()
        if depth > _MAX_EXPRESSION_NESTING:
            raise _Limit("Makefile expression nesting limit")
        for reference, part in _references(text, effects=True):
            if not reference:
                continue
            words = part.split(maxsplit=1)
            if not words:
                continue
            name, arguments = [*words, ""][:2]
            if name in {"eval", "file", "guile"} or "$" in name:
                raise Unproven(f"structural Makefile expansion $({name})")
            variable = name.partition(":")[0]
            if name == "call":
                variable = arguments.partition(",")[0].strip()
                if not re.fullmatch(_NAME, variable) or variable in {"eval", "file", "guile", "call"}:
                    raise Unproven(f"unproven parse-time call {variable}")
                if variable == "shell":
                    raise Unproven("unproven parse-time shell via $(call shell)")
            if arguments:
                self._check_parse_effects(arguments, seen, depth + 1, reviewed=reviewed)
            if name == "shell" and arguments:
                self._check_shell_probe(arguments, reviewed)
            if variable not in seen:
                values = self.possible_lazy_values.get(variable, ())
                self.budget.check(work=len(values))
                current = self.values.get(variable, self.cli.get(variable, self.env.get(variable)))
                if variable in self.shadowing_env:
                    values = (*values, self.env[variable])
                for value in chain((current,), values):
                    if isinstance(value, str) and "$" in value:
                        self._check_parse_effects(value, seen | {variable}, depth + 1, reviewed=reviewed)

    def _file_statements(self, path, text):
        # The shipped review fragment has a bounded, self-contained discovery
        # preamble. Approve its exact text and source-layout Python entry points
        # with default probe inputs. Outputs remain opaque to the closure.
        if path == self.cwd / _REVIEW_MK:
            prefix, boundary, rest = text.partition(_REVIEW_PROBE_BOUNDARY)
            if boundary and hashlib.sha256(prefix.encode("utf-8")).hexdigest() == _REVIEW_PROBE_SHA256:
                overridden = next(
                    (name for name in chain(self.values, self.cli, self.env) if name.startswith(("_RP_", "REVIEW_PIPELINE_"))),
                    None,
                )
                if overridden:
                    raise Unproven(f"unverified review-pipeline probe input {overridden}")
                if (
                    not _SHELL_PATH.fullmatch(str(self.cwd))
                    or self.expand("$(JUDGE_ROOT)") != (str(self.cwd),)
                    or not (self.cwd / _REVIEW_PACKAGE / "payload/scripts/review_pipeline.py").is_file()
                ):
                    raise Unproven("unverified source layout for the shipped review-pipeline probes")
                for relative, digest in _REVIEW_PROBE_SOURCES.items():
                    self._require_probe_source(relative, digest)
                yield from ((kind, value, True) for kind, value in _statements(prefix))
                text = boundary + rest
        yield from ((kind, value, False) for kind, value in _statements(text))

    def _include(self, kind, text, active, conditional):
        try:
            self._check_parse_effects(text)
            values = self.expand(text)
            if len(values) != 1:
                raise Unproven("include expands to different paths")
            for value in values:
                for word in value.split():
                    if not re.fullmatch(r"[A-Za-z0-9_.@/+*?\[\]-]+", word):
                        raise Unproven(f"unproven include word {word}")
                    path = self.cwd / word
                    matches = _glob(self.cwd, word, self.budget) if any(char in word for char in "*?[") else [path]
                    if conditional and (kind == "include" or any(os.path.lexists(candidate) for candidate in matches)):
                        raise Unproven(f"conditional include {word}")
                    if not matches:
                        if kind == "include":
                            raise Unproven(f"missing include {word}")
                        self.includes.add(path)
                    for candidate in matches:
                        self.includes.add(candidate)
                        spelling = str(candidate) if word.startswith("/") else os.path.relpath(candidate, self.cwd)
                        self.read(candidate, spelling, active, optional=kind != "include")
        except _Limit:
            raise
        except Unproven as exc:
            raise Unproven(f"include {text}: {exc}") from exc

    def read(self, path, spelling, active=(), optional=False):
        self.budget.check(len(active))
        try:
            # Disallow recursive aliases to the same include.
            real = path.resolve(strict=True)
            if real in active:
                raise Unproven(f"recursive include {path}")
            text = self.budget.read(path)
        except FileNotFoundError:
            # GNU make may search its system include directories next.
            if optional and (
                not path.is_relative_to(self.cwd)
                or not any(
                    (Path(directory) / path.relative_to(self.cwd)).exists()
                    for directory in ("/usr/include", "/usr/local/include", "/usr/gnu/include")
                )
            ):
                return
            raise Unproven(f"missing or external include {path}") from None
        self.paths.append(spelling)
        current = []
        recipe_attachment_known = True
        conditions = []
        for kind, value, reviewed in self._file_statements(path, text):
            self.budget.check()
            if kind == "condition":
                directive = value.split(maxsplit=1)[0]
                if directive in _CONDITIONS:
                    if not value[len(directive) :].strip():
                        raise Unproven(f"missing {directive} condition in {path}")
                    self._check_parse_effects(value, reviewed=reviewed)
                    conditions.append((current, [], False))
                elif not conditions:
                    raise Unproven(f"unmatched {value} in {path}")
                else:
                    before, branches, seen_else = conditions[-1]
                    self.budget.check(work=len(current))
                    branches.extend(current)
                    if directive == "endif" and value == "endif":
                        conditions.pop()
                        if not seen_else:
                            self.budget.check(work=len(before))
                            branches.extend(before)
                        current = list({id(rule): rule for rule in branches}.values())
                        recipe_attachment_known = False
                    elif directive == "else" and not seen_else:
                        clause = value.removeprefix("else").strip()
                        if clause and clause.split(maxsplit=1)[0] not in _CONDITIONS:
                            raise Unproven(f"unparsed {value} in {path}")
                        self._check_parse_effects(clause, reviewed=reviewed)
                        conditions[-1] = (before, branches, not clause)
                        current = before
                    else:
                        raise Unproven(f"unparsed {value} in {path}")
                continue
            if kind == "recipe":
                if not current:
                    raise Unproven(f"recipe without a rule in {path}")
                self.budget.check(work=len(current))
                for rule in current:
                    rule.recipe.append(value)
                    if recipe_attachment_known and not conditions and not rule.conditional:
                        self.required_recipes.add(id(rule))
                continue
            current = []
            recipe_attachment_known = True
            if kind == "assignment":
                self._assign(*value, conditional=bool(conditions), reviewed=reviewed)
            elif kind == "include":
                self._include(*value, (*active, real), conditional=bool(conditions))
            elif kind == "rule":
                names, deps, inline, double_colon = value
                # Target-specific variables are inherited by prerequisites.
                target_assignment = _ASSIGN.fullmatch(deps) or _ASSIGN.fullmatch(_TARGET_MODIFIERS.sub("", deps))
                if target_assignment:
                    self._check_assignment_effects(*target_assignment.groups()[2:])
                    self.target_settings.update(names)
                    continue
                if "!=" in deps:
                    raise Unproven(f"unproven parse-time shell assignment in rule {names[0]}")
                # Prerequisites are expanded as make reads the rule.
                unknown = None
                self._check_parse_effects(deps)
                try:
                    prerequisite_choices = self.expand(deps)
                except _Limit:
                    raise
                except Unproven as exc:
                    prerequisite_choices, unknown = (), exc
                prereqs = tuple(
                    dict.fromkeys(
                        _goal_name(word) for choice in prerequisite_choices for word in choice.split() if word != "|"
                    )
                )
                if names == [".PHONY"] and unknown is None and not conditions:
                    self.phony.update(
                        set.intersection(
                            *({_goal_name(word) for word in choice.split()} for choice in prerequisite_choices)
                        )
                    )
                self.budget.check(work=len(names))
                for name in names:
                    if not conditions and self.double_colon.setdefault(name, double_colon) != double_colon:
                        raise Unproven(f"mixed single- and double-colon rules for {name}")
                    rule = _Rule(prereqs, [] if inline is None else [inline], unknown, bool(conditions), double_colon)
                    if inline is not None:
                        self.required_recipes.add(id(rule))
                    self.rules.setdefault(name, []).append(rule)
                    current.append(rule)
            elif _is_diagnostic(value):
                self._check_parse_effects(value, reviewed=reviewed)
            else:
                export = re.fullmatch(rf"(export|unexport)\s+({_NAME}(?:\s+{_NAME})*)", value)
                if not export:
                    raise Unproven(f"unparsed Makefile statement {value[:90]!r} in {path}")
                names = export[2].split()
                if any(_changes_executable_resolution(name) for name in names):
                    raise Unproven(f"unproven Makefile executable environment directive {value}")
                if export[1] == "export":
                    for name in names:
                        self._check_parse_effects(f"$({name})")
                (self.exports if export[1] == "export" else self.unexports).update(names)
        if conditions:
            raise Unproven(f"unterminated Makefile conditional in {path}")

    def check_recipe(self, text, depth, shared_shell):
        expanded = self.expand(re.sub(r"\\\n\t?", "", text))
        for line in expanded:
            recipe = line.lstrip("@+- \t")
            self.budget.check()
            word = self.proof.test_word(recipe)
            if "$" in recipe or "`" in recipe:
                raise Unproven("unexpanded shell word in recipe")
            if word and word[0] not in {"make", "gmake"}:
                raise Unproven(f"test word {word[0]} in recipe")
            if not recipe or recipe.startswith("#"):
                continue
            lexer = shlex.shlex(recipe, posix=True, punctuation_chars=True)
            lexer.whitespace_split = True
            lexer.commenters = ""
            try:
                words = list(lexer)
            except ValueError as exc:
                raise Unproven(f"unparsed shell syntax in recipe {recipe[:80]!r}") from exc
            prefix = _RECIPE_ASSIGNMENTS.match(recipe)
            index = len(prefix[0].split()) if prefix else 0
            executable = words[index] if index < len(words) else ""
            name = executable.rsplit("/", 1)[-1]
            recursive = name in {"make", "gmake"} or self.proof.make_word.search(recipe)
            simple = "\n" not in recipe and not any(any(char in token for char in ";&|<>()") for token in words)
            if recursive:
                if (
                    not simple
                    or index != 0
                    or words[0] not in {"make", "gmake"}
                    or any(any(char in token for char in "*?[{}~#") for token in words)
                ):
                    raise Unproven(f"unproven recursive make recipe {recipe[:80]!r}")
                if shared_shell:
                    raise Unproven("unproven recursive make working directory or environment in .ONESHELL recipe")
                child = self.proof.parse_argv(words)
                if self.unexports or ".EXPORT_ALL_VARIABLES" in self.rules:
                    raise Unproven("unproven recursive make exports")
                env = dict(self.env)
                for name in self.exports | (self.values.keys() & self.env.keys()):
                    values = self._variable(name, (), False)
                    if len(values) != 1:
                        raise Unproven(f"unproven recursive make environment variable {name}")
                    env[name] = values[0]
                self.proof.invocation(child, self.cwd, self.cli, env, self.env_wins, depth + 1)
            elif (
                not simple or not _EXECUTABLE.fullmatch(executable) or name in _SHELL_SYNTAX | _OPAQUE_LAUNCHERS
                or any(_changes_executable_resolution(token.partition("=")[0]) for token in words[:index])
            ):
                raise Unproven(f"unproven executable or shell syntax in recipe {recipe[:80]!r}")

    def visit(self, goal, visiting, done, depth):
        self.budget.check(depth)
        goal = _goal_name(goal)
        if goal in self.proof.test_targets:
            raise Unproven(f"test prerequisite or goal {goal}")
        if goal in done:
            return
        if goal in visiting:
            raise Unproven(f"recursive prerequisite {goal}")
        if not _TARGET.fullmatch(goal) or "%" in goal or goal in _SPECIAL:
            raise Unproven(f"unproven prerequisite or goal {goal!r}")
        if goal in self.target_settings or any("%" in name for name in self.target_settings):
            raise Unproven(f"target-specific variables for {goal}")
        rules = self.rules.get(goal)
        if not rules:
            raise Unproven(f"no explicit rule for {goal}")
        if all(rule.conditional for rule in rules):
            raise Unproven(f"only conditional declarations for {goal}")
        single_recipe = any(
            not rule.double_colon and not rule.conditional and id(rule) in self.required_recipes for rule in rules
        )
        needs_implicit = any(
            id(rule) not in self.required_recipes if rule.double_colon else not single_recipe for rule in rules
        )
        if goal not in self.phony and needs_implicit:
            if any(_pattern_matches(pattern, goal) for pattern in self.rules if "%" in pattern):
                raise Unproven(f"implicit rule for {goal}")
            if (
                "." in Path(goal).name
                or _glob(self.cwd, goal + ".*", self.budget)
                or any(name.startswith(goal + ".") for name in self.rules)
                or self.has_version_control_prerequisite(goal)
            ):
                raise Unproven(f"unproven implicit prerequisite of {goal}")
            if ".DEFAULT" in self.rules:
                raise Unproven(f"unproven .DEFAULT rule for {goal}")
        visiting.add(goal)
        for rule in rules:
            if rule.unknown:
                raise Unproven(f"{goal} prerequisite uses {rule.unknown}")
            for prerequisite in rule.prerequisites:
                self.visit(prerequisite, visiting, done, depth + 1)
            for line in rule.recipe:
                try:
                    self.check_recipe(line, depth, shared_shell=".ONESHELL" in self.rules and len(rule.recipe) > 1)
                except _Limit:
                    raise
                except Unproven as exc:
                    raise Unproven(f"{goal}: {exc}") from exc
        visiting.remove(goal)
        done.add(goal)

    def has_version_control_prerequisite(self, goal):
        target = self.cwd / goal
        candidates = ("RCS", "SCCS", f"{target.name},v", f"s.{target.name}")
        return any(os.path.lexists(target.parent / name) for name in candidates)


def _pattern_matches(pattern, target):
    if "/" not in pattern:
        target = target.rsplit("/", 1)[-1]
    prefix, _, suffix = pattern.partition("%")
    return target.startswith(prefix) and target.endswith(suffix)


def _is_diagnostic(text):
    """Recognize standalone guards whose textual output can only be empty.

    The shipped Makefiles use error guards, including foreach over a list.
    Reject other standalone expansions, which could generate new syntax.
    """
    if not text.startswith("$("):
        return False
    refs = list(_references(text.replace("$$", "")))
    if len(refs) != 3 or refs[0][1] or refs[-1][1]:
        return False
    part = refs[1][1]
    if part.startswith("error "):
        return True
    name, _, arguments = part.partition(" ")
    args = list(_split(arguments, ","))
    if name == "if" and len(args) == 3:
        return all(not arm.strip() or _is_diagnostic(arm.strip()) for arm in args[1:])
    if name == "foreach" and len(args) == 3:
        return _is_diagnostic(args[2].strip())
    return False


class _Proof:
    def __init__(self, parse_argv, test_word, test_targets, make_word, produced):
        self.parse_argv = parse_argv
        self.test_word = test_word
        self.test_targets = test_targets
        self.make_word = make_word
        self.produced = produced
        self.budget = _Budget()
        self.active = set()

    def invocation(self, argv, cwd, inherited, env, env_wins=False, depth=0, goals=None):
        self.budget.check(depth)
        if argv.unparsed or argv.makefiles or argv.eval or argv.source_env or argv.include_dirs or not argv.goals:
            raise Unproven("unproven recursive or alternate make argv")
        if any(env.get(name) for name in ("MAKEFILES", "MAKEFLAGS", "MFLAGS", "GNUMAKEFLAGS")):
            raise Unproven("unproven make flags or extra files from environment")
        if any(
            env.get(name) for name in ("VPATH", "GPATH", ".EXTRA_PREREQS", ".RECIPEPREFIX", "MAKEFILE_LIST", "CURDIR")
        ):
            raise Unproven("unproven make control variables from environment")
        cwd = cwd.resolve(strict=True)
        for value in argv.directories:
            if not value or any(char in value for char in "$`\x00*?[~"):
                raise Unproven(f"unproven make directory {value!r}")
            cwd = (cwd / value).resolve(strict=True)
            if not cwd.is_dir():
                raise Unproven(f"not a make directory {cwd}")
        cli = dict(inherited)
        for assignment in argv.assignments:
            key, _, value = assignment.partition("=")
            if not re.fullmatch(_NAME, key) or any(char in value for char in "$`\x00*?[{}~"):
                raise Unproven(f"unproven make override {key}")
            if _changes_executable_resolution(key):
                raise Unproven(f"unproven make executable environment override {key}")
            if key in {"CURDIR", "MAKEFILE_LIST", ".RECIPEPREFIX", ".EXTRA_PREREQS", "VPATH", "GPATH"}:
                raise Unproven(f"unproven make control override {key}")
            cli[key] = value
        build = _File(self, cwd, cli, env, env_wins or argv.environment_overrides)
        for name in _MAKEFILES:
            path = cwd / name
            if os.path.lexists(path):
                build.read(path, name)
                break
        else:
            raise Unproven(f"no Makefile in {cwd}")
        for source in {path, *build.includes}:
            relative = os.path.relpath(source, cwd)
            if self.produced(str(source)) or self.produced(relative):
                raise Unproven(f"invocation may write Makefile {source}")
            if (
                any(
                    name in (relative, str(source))
                    or ("%" in name and any(_pattern_matches(name, spelling) for spelling in (relative, str(source))))
                    for name in build.rules
                )
                or ".DEFAULT" in build.rules
                or build.has_version_control_prerequisite(relative)
            ):
                raise Unproven(f"Makefile can be remade by {source}")
        build.check_shell_launcher()
        if ".EXPORT_ALL_VARIABLES" in build.rules:
            raise Unproven("unproven .EXPORT_ALL_VARIABLES environment")
        errors = {}
        done = set()
        for goal in argv.goals if goals is None else goals:
            key = (path.resolve(), _goal_name(goal))
            if key in self.active:
                raise Unproven(f"recursive make loop at {goal}")
            self.active.add(key)
            try:
                build.visit(goal, set(), done, depth)
            except _Limit:
                raise
            except Unproven as exc:
                if goals is None:
                    raise
                errors[goal] = str(exc)
            finally:
                self.active.remove(key)
        return errors


def prove(argv, goals, cwd, env, *, prefix_env, parse_argv, test_word, test_targets, make_word, produced):
    """Return a source error and per-goal errors. Empty results prove the closure."""
    try:
        override = next((name for name in prefix_env if _changes_executable_resolution(name)), None)
        if override:
            raise Unproven(f"unproven make executable environment override {override}")
        proof = _Proof(parse_argv, test_word, test_targets, make_word, produced)
        return None, proof.invocation(argv, cwd, {}, {**env, **prefix_env}, goals=goals)
    except (Unproven, ValueError, OSError, RuntimeError) as exc:
        return str(exc), {}
