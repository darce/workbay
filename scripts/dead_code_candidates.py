#!/usr/bin/env python3
"""Report dead-code candidates without importing or changing scanned code.

Collect function and class definitions under packages/*/src and scripts. Count
whole words across checkout Python files and the runtime inputs below. A specific
name needs exactly one occurrence and no reference evidence to be likely dead.
References include calls, passed objects, imports, and literal dispatch targets
in Python, project entry points, Make recipes, shell scripts, and payload config.
These signals form a review worklist. Computed names and external callers can
fall outside the scan.

Inside a Git work tree the scan skips Git-ignored paths. The check-all cache
stamp fingerprints tracked and untracked-but-not-ignored files only, so a
machine-local ignored file (say config/lane-orchestration/<lane>.json) must not
count as caller evidence: deleting it would change the verdict without
invalidating the stamp.

The optional module check inventories package source files with no production
import or literal dispatch reference. Operator exceptions live in
docs/specs/dead-code-allowlist.json in this script's checkout. Test imports are
reported as evidence.
Exit 0 for a complete report, 1 for module findings with --fail-on-test-only,
and 2 for an incomplete scan or invalid arguments.
"""

from __future__ import annotations

import argparse
import ast
import json
import os
import re
import subprocess
import sys
import tokenize
import tomllib
from collections import Counter, defaultdict, deque
from collections.abc import Iterator
from dataclasses import dataclass
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]

GENERIC_NAMES = frozenset(
    {
        "run",
        "status",
        "main",
        "to_dict",
        "save",
        "load",
        "render",
        "close",
        "open",
        "parse",
        "validate",
        "check",
        "get",
        "set",
    }
)

SKIP_DIRECTORIES = {
    ".git",
    ".mypy_cache",
    ".pytest_cache",
    ".ruff_cache",
    ".task-state",
    ".tox",
    ".workbay",
    ".workbay-cache",
    "__pycache__",
    "build",
    "dist",
    "node_modules",
    "venv",
}
WORD = re.compile(r"\b\w+\b")
IDENTIFIER = r"[^\W\d]\w*"
DOTTED_NAME = rf"{IDENTIFIER}(?:\.{IDENTIFIER})*"
TARGET = re.compile(rf"{DOTTED_NAME}(?::{DOTTED_NAME})?")
RUNTIME_TARGET = re.compile(rf"(?<![\w./:-])(?:[\w./-]+\.py|{IDENTIFIER}(?:[.:]{IDENTIFIER})+)(?![\w./:-])")
MODULE_SWITCH = re.compile(
    rf"(?:\bpython(?:\d+(?:\.\d+)*)?\b|\$(?:\(|\{{)?(?:\w*python\w*|py)\b[)}}]?)"
    rf"['\"]?(?:[ \t]+-\w+)*[ \t]+-m[ \t]+['\"]?({DOTTED_NAME})(?![\w./:-])",
    re.IGNORECASE,
)
REGISTRY_CONTAINERS = (ast.Dict, ast.List, ast.Set, ast.Tuple)
LOOKUP_FUNCTIONS = {"getattr", "setattr", "hasattr", "delattr", "__import__", "import_module", "run_module", "run_path"}
LOCAL_IMPORT_PATH = re.compile(r"\bsys\.path\.(?:insert|append)\s*\(")


class ScanError(Exception):
    """The checkout could not be scanned completely."""

    def __init__(self, path: Path, message: str) -> None:
        super().__init__(f"{path}: {message}")


def load_module_allowlist(root: Path) -> dict[str, str]:
    """Read the versioned mapping of exact module names to operator rationales."""
    path = root / "docs/specs/dead-code-allowlist.json"

    def unique_object(pairs: list[tuple[str, object]]) -> dict[str, object]:
        obj = dict(pairs)
        if len(obj) != len(pairs):
            raise ScanError(path, "allowlist JSON contains duplicate keys")
        return obj

    try:
        config = json.loads(path.read_text(encoding="utf-8"), object_pairs_hook=unique_object)
    except OSError as error:
        raise ScanError(path, f"cannot read allowlist: {error}") from error
    except (ValueError, RecursionError) as error:
        raise ScanError(path, f"invalid allowlist JSON: {error}") from error

    if not isinstance(config, dict) or config.keys() != {"schema_version", "modules"}:
        raise ScanError(path, "expected an allowlist object with schema_version and modules")
    version = config["schema_version"]
    if type(version) is not int or version != 1:
        raise ScanError(path, "allowlist schema_version must be 1")
    modules = config["modules"]
    if not isinstance(modules, dict):
        raise ScanError(path, "allowlist modules must be an object")
    for module, reason in modules.items():
        if not re.fullmatch(DOTTED_NAME, module):
            raise ScanError(path, f"invalid allowlist module name: {module!r}")
        if not isinstance(reason, str) or not reason.strip():
            raise ScanError(path, f"allowlist reason for {module!r} must be a non-empty string")
    return modules


# The CLI loads this inside main's error handler so config errors use exit 2.
MODULE_ALLOWLIST = load_module_allowlist(REPO_ROOT) if __name__ != "__main__" else None


@dataclass(frozen=True)
class Definition:
    path: Path
    name: str
    line: int
    decorated: bool


@dataclass(frozen=True)
class Reference:
    path: Path
    line: int | None
    kind: str

    def row(self) -> dict:
        return {"path": self.path.as_posix(), "line": self.line, "kind": self.kind}


def source_module(path: Path) -> str | None:
    parts = path.with_suffix("").parts
    if len(parts) >= 4 and parts[0] == "packages" and parts[2] == "src":
        return ".".join(parts[3:])
    return None


def package_at_level(path: Path, level: int) -> str:
    package = (source_module(path) or "").split(".")[:-1]
    return ".".join(package[: len(package) - level + 1]) if level <= len(package) else ""


def in_tests(path: Path) -> bool:
    return (
        not {"test", "tests", "fixtures", "testdata"}.isdisjoint(path.parts[:-1])
        or path.stem.startswith("test_")
        or path.stem.endswith("_test")
        or path.stem in {"conftest", "tests"}
    )


def in_docs(path: Path) -> bool:
    return "docs" in path.parts[:-1] and source_module(path) is None


class Evidence:
    """Index references by symbol name and package module identity."""

    def __init__(self, modules: dict[Path, str]) -> None:
        self.modules = modules
        self.by_module: dict[str, list[Path]] = defaultdict(list)
        self.by_file: dict[str, list[Path]] = defaultdict(list)
        for path, module in modules.items():
            self.by_module[module].append(path)
            self.by_file[path.as_posix()].append(path)
            self.by_file[Path(*path.parts[3:]).as_posix()].append(path)
        self.words: Counter[str] = Counter()
        self.symbols: dict[str, dict[str, Reference]] = defaultdict(dict)
        self.module_uses: dict[Path, dict[str, Reference]] = defaultdict(dict)

    def symbol(self, name: str, path: Path, line: int | None, kind: str) -> None:
        references = self.symbols[name]
        if kind not in references:
            references[kind] = Reference(path, line, kind)

    def module(self, name: str, reference: Reference, *, sibling: bool = False) -> None:
        for path in self.by_module.get(name, ()):
            self._use(path, reference)
        if sibling and name and "." not in name:
            path = reference.path.with_name(f"{name}.py")
            if path in self.modules:
                self._use(path, reference)

    def _use(self, path: Path, reference: Reference) -> None:
        if path == reference.path or in_docs(reference.path):
            return
        if in_tests(reference.path):
            role = "package_test" if path.parts[:2] == reference.path.parts[:2] else "test"
        elif reference.kind in {"entry_point", "module_invocation"}:
            role = "entry_point"
        else:
            role = "production"
        self.module_uses[path].setdefault(role, reference)

    def invocation(self, name: str, reference: Reference) -> None:
        self.module(name, reference)
        self.module(f"{name}.__main__", reference)

    def target(self, target: str, reference: Reference, *, bare: bool = False, sibling: bool = False) -> None:
        if target.endswith(".py"):
            for path in self.by_file.get(target.removeprefix("./").lstrip("/"), ()):
                self._use(path, reference)
            if Path(target).name == target:
                sibling = reference.path.with_name(target)
                if sibling in self.modules:
                    self._use(sibling, reference)
            return
        if target.startswith("."):
            tail = target.lstrip(".")
            base = package_at_level(reference.path, len(target) - len(tail))
            if not base:
                return
            target = f"{base}.{tail}"
        if not TARGET.fullmatch(target):
            return

        module, separator, member = target.partition(":")
        if not (bare or separator or "." in module):
            return
        names = member.split(".") if member else [module.rsplit(".", 1)[-1]]
        if separator or "." not in module:
            self.module(module, reference, sibling=sibling)
        else:
            # A dotted Python target can name a module or one of its members.
            prefix = module
            while prefix and prefix not in self.by_module:
                prefix = prefix.rpartition(".")[0]
            self.module(prefix, reference)
            if prefix and prefix != module:
                names = module[len(prefix) + 1 :].split(".")
        for name in names:
            self.symbol(name, reference.path, reference.line, reference.kind)


def _git(root: Path, *args: str) -> subprocess.CompletedProcess[bytes] | None:
    """Run git in *root*; ``None`` when git itself is not installed."""
    try:
        return subprocess.run(  # noqa: S603 — fixed git argv, no shell
            ["git", "-C", str(root), *args],  # noqa: S607 — git from PATH, as the check-all stamp engine runs it
            capture_output=True,
            check=False,
            timeout=120,
            env={**os.environ, "GIT_OPTIONAL_LOCKS": "0"},
        )
    except FileNotFoundError:
        return None


def git_ignored_paths(root: Path) -> tuple[frozenset[str], frozenset[str]] | None:
    """``(files, directories)`` Git ignores under *root*, relative to *root*.

    ``None`` when *root* is not inside a Git work tree (or git is absent): no
    stamp can key on such a tree, so there is nothing to stay consistent with.
    Inside a work tree a failing listing is a scan error, never an empty set.
    """
    probe = _git(root, "rev-parse", "--is-inside-work-tree")
    if probe is None or probe.returncode != 0 or probe.stdout.strip() != b"true":
        return None
    listing = _git(root, "ls-files", "-z", "--others", "--ignored", "--exclude-standard", "--directory", "--", ".")
    if listing is None or listing.returncode != 0:
        detail = listing.stderr.decode(errors="replace").strip() if listing is not None else "git vanished"
        raise ScanError(root, f"cannot list Git-ignored paths: {detail}")
    entries = [os.fsdecode(entry) for entry in listing.stdout.split(b"\0") if entry]
    files = frozenset(entry for entry in entries if not entry.endswith("/"))
    directories = frozenset(entry.rstrip("/") for entry in entries if entry.endswith("/"))
    return files, directories


def scan_inputs(root: Path) -> Iterator[Path]:
    def walk_error(error: OSError) -> None:
        raise error

    ignored_files, ignored_directories = git_ignored_paths(root) or (frozenset(), frozenset())
    for directory, subdirectories, filenames in root.walk(on_error=walk_error):
        relative = directory.relative_to(root)
        subdirectories[:] = sorted(
            name
            for name in subdirectories
            if name not in SKIP_DIRECTORIES
            and not name.startswith(".venv")
            and (relative / name).as_posix() not in ignored_directories
        )
        for name in sorted(filenames):
            absolute = directory / name
            path = absolute.relative_to(root)
            if path.as_posix() in ignored_files:
                continue
            if input_kind(path) and not absolute.is_symlink() and absolute.is_file():
                yield path


def input_kind(path: Path) -> str | None:
    if path.suffix in {".py", ".pyi"}:
        return "python"
    if path.name == "pyproject.toml":
        return "project"
    if path.name.startswith("Makefile") or path.suffix in {".mk", ".sh"}:
        return "runtime"
    if path.suffix in {".json", ".toml", ".yaml", ".yml"} and {"payload", "config"}.intersection(path.parts[:-1]):
        return "runtime"
    return None


def imports(node: ast.Import | ast.ImportFrom, path: Path) -> Iterator[str]:
    if isinstance(node, ast.Import):
        yield from (alias.name for alias in node.names)
        return

    base = node.module or ""
    if node.level:
        package = package_at_level(path, node.level)
        if not package:
            return
        base = f"{package}.{base}" if base else package
    yield base
    for alias in node.names:
        yield f"{base}.{alias.name}"


def loaded_name(node: ast.AST) -> str:
    if isinstance(node, ast.Name) and isinstance(node.ctx, ast.Load):
        return node.id
    if isinstance(node, ast.Attribute) and isinstance(node.ctx, ast.Load):
        return node.attr
    return ""


def ast_with_parents(tree: ast.Module) -> Iterator[tuple[ast.AST, ast.AST | None]]:
    pending = deque([(tree, None)])
    while pending:
        node, parent = pending.popleft()
        yield node, parent
        pending.extend((child, node) for child in ast.iter_child_nodes(node))


def scan_literal(node: ast.Constant, parent: ast.AST | None, path: Path, evidence: Evidence) -> None:
    value = node.value
    if not isinstance(value, str) or isinstance(parent, ast.Expr):
        return
    if isinstance(parent, ast.Dict) and value.isidentifier() and node in parent.keys:
        # Export keys can name symbols. An ordinary payload key is no module edge.
        evidence.symbol(value, path, node.lineno, "registry")
        return
    registry = isinstance(parent, REGISTRY_CONTAINERS) or (
        isinstance(parent, ast.keyword) and parent.arg in {"module", "module_name"}
    )
    lookup = isinstance(parent, ast.Subscript) or (
        isinstance(parent, ast.Call) and loaded_name(parent.func) in LOOKUP_FUNCTIONS
    )
    if isinstance(parent, ast.JoinedStr):
        # Legacy direct-script entry points qualify siblings with __package__.
        parts = parent.values
        if (
            len(parts) != 2
            or not isinstance(parts[0], ast.FormattedValue)
            or loaded_name(parts[0].value) != "__package__"
            or not value.startswith(".")
        ):
            return
    if registry or lookup or "." in value or ":" in value:
        kind = "registry" if registry else "dynamic"
        evidence.target(value, Reference(path, node.lineno, kind), bare=registry or lookup, sibling=registry)


def scan_python(path: Path, text: str, evidence: Evidence) -> Iterator[Definition]:
    tree = ast.parse(text, filename=path.as_posix())
    candidate_source = (
        path.suffix == ".py"
        and (source_module(path) is not None or path.parts[0] == "scripts")
        and not in_tests(path)
        and not in_docs(path)
    )
    local_imports = LOCAL_IMPORT_PATH.search(text) is not None
    for node, parent in ast_with_parents(tree):
        if name := loaded_name(node):
            kind = "call" if isinstance(parent, ast.Call) and node is parent.func else "reference_passing"
            evidence.symbol(name, path, node.lineno, kind)
        elif isinstance(node, ast.Constant):
            scan_literal(node, parent, path, evidence)
        elif isinstance(node, (ast.Import, ast.ImportFrom)):
            reference = Reference(path, node.lineno, "import")
            for module in imports(node, path):
                evidence.module(module, reference, sibling=local_imports)
            for alias in node.names:
                evidence.symbol(alias.name.rsplit(".", 1)[-1], path, node.lineno, "import")
        elif candidate_source and isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
            yield Definition(path, node.name, node.lineno, bool(node.decorator_list))


def project_entries(path: Path, text: str) -> Iterator[str]:
    project = tomllib.loads(text).get("project", {})
    if not isinstance(project, dict):
        raise ScanError(path, "[project] must be a table")
    groups = project.get("entry-points", {})
    if not isinstance(groups, dict):
        raise ScanError(path, "[project.entry-points] must be a table")
    for entries in (project.get("scripts", {}), project.get("gui-scripts", {}), *groups.values()):
        if not isinstance(entries, dict):
            raise ScanError(path, "project entry points must be tables")
        for entry in entries.values():
            target = entry.partition("[")[0].strip() if isinstance(entry, str) else ""
            if not TARGET.fullmatch(target):
                raise ScanError(path, "invalid project entry point target")
            yield target


def runtime_lines(text: str) -> Iterator[tuple[int, str]]:
    pending = ""
    start = 1
    for number, raw in enumerate(text.splitlines(), 1):
        line = re.split(r"(?:^|\s)#", raw, maxsplit=1)[0].strip()
        if not pending:
            start = number
        if line.endswith("\\"):
            pending += line[:-1] + " "
        else:
            yield start, pending + line
            pending = ""
    if pending:
        yield start, pending


def scan_runtime(path: Path, text: str, evidence: Evidence) -> None:
    shell_or_make = path.suffix in {".sh", ".mk"} or path.name.startswith("Makefile")
    for number, line in runtime_lines(text):
        if shell_or_make:
            for match in MODULE_SWITCH.finditer(line):
                evidence.invocation(match[1], Reference(path, number, "module_invocation"))
        for match in RUNTIME_TARGET.finditer(line):
            evidence.target(match[0], Reference(path, number, "runtime_literal"))


def symbol_row(definition: Definition, evidence: Evidence) -> dict:
    name = definition.name
    count = evidence.words[name]
    references = evidence.symbols.get(name, {})
    classification = "ambiguous"
    if len(name) < 5 or name.strip("_") in GENERIC_NAMES or (name.startswith("__") and name.endswith("__")):
        reason = "name_specificity"
    elif references:
        classification, reason = "referenced", "reference_evidence"
    elif definition.decorated:
        reason = "decorated_definition"
    elif count == 1:
        classification, reason = "likely_dead", "definition_only"
    else:
        reason = "word_count"
    return {
        "path": definition.path.as_posix(),
        "name": name,
        "line": definition.line,
        "classification": classification,
        "reason": reason,
        "occurrence_count": count,
        "references": [reference.row() for _, reference in sorted(references.items())],
    }


def module_rows(evidence: Evidence, allowlist: dict[str, str]) -> tuple[list[dict], list[dict]]:
    findings, allowed = [], []
    for path, module in evidence.modules.items():
        uses = evidence.module_uses.get(path, {})
        row = {"path": path.as_posix(), "module": module}
        if module in allowlist:
            allowed.append({**row, "reason": allowlist[module]})
        elif entry_point := uses.get("entry_point"):
            allowed.append({**row, "reason": entry_point.kind, "reference": entry_point.row()})
        elif "production" not in uses:
            test = uses.get("package_test") or uses.get("test")
            findings.append({**row, "test_reference": test.row() if test else None})
    return findings, allowed


def scan(root: Path, *, check_test_only_modules: bool = False) -> dict:
    if not root.is_dir():
        raise ScanError(root, "checkout directory does not exist")
    allowlist = MODULE_ALLOWLIST if MODULE_ALLOWLIST is not None else load_module_allowlist(REPO_ROOT)
    paths = sorted(scan_inputs(root))
    modules = {
        path: module
        for path in paths
        if path.suffix == ".py" and path.stem != "__init__" and not in_tests(path) and (module := source_module(path))
    }
    if check_test_only_modules and not modules:
        raise ScanError(root, "no package source modules under packages/*/src")

    evidence = Evidence(modules)
    definitions = []
    for path in paths:
        kind = input_kind(path)
        try:
            if kind == "python":
                with tokenize.open(root / path) as stream:
                    text = stream.read()
                definitions.extend(scan_python(path, text, evidence))
            else:
                text = (root / path).read_text(encoding="utf-8")
                if kind == "project":
                    for target in project_entries(path, text):
                        evidence.target(target, Reference(path, None, "entry_point"), bare=True)
                else:
                    scan_runtime(path, text, evidence)
        except (OSError, SyntaxError, ValueError) as error:
            raise ScanError(path, str(error)) from error
        evidence.words.update(WORD.findall(text))

    findings, allowed = module_rows(evidence, allowlist) if check_test_only_modules else ([], [])
    symbols = [symbol_row(item, evidence) for item in sorted(definitions, key=lambda item: (item.path, item.line))]
    return {
        "symbols": symbols,
        "test_only_modules": findings,
        "allowed_modules": allowed,
        "summary": {
            "files_scanned": len(paths),
            "modules_checked": len(modules) if check_test_only_modules else 0,
            "symbol_counts": dict(sorted(Counter(row["classification"] for row in symbols).items())),
            "test_only_modules": len(findings),
        },
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n", 1)[0])
    parser.add_argument(
        "--repo-root", type=Path, default=REPO_ROOT, help="Checkout to scan (default: this repository)."
    )
    parser.add_argument("--json", action="store_true", help="Emit a structured report to stdout.")
    parser.add_argument(
        "--check-test-only-modules", action="store_true", help="Report modules with no production caller."
    )
    parser.add_argument("--fail-on-test-only", action="store_true", help="Run the module check and exit 1 on findings.")
    args = parser.parse_args(argv)
    try:
        report = scan(args.repo_root, check_test_only_modules=args.check_test_only_modules or args.fail_on_test_only)
    except (OSError, ScanError) as error:
        if args.json:
            print(json.dumps({"error": str(error)}))
        print(f"dead-code scan failed: {error}", file=sys.stderr)
        return 2

    if args.json:
        print(json.dumps(report, indent=2))
    else:
        summaries = ", ".join(f"{name}={count}" for name, count in report["summary"]["symbol_counts"].items())
        print(f"Scanned {report['summary']['files_scanned']} files. Symbols {summaries or 'none'}.")
        if args.check_test_only_modules or args.fail_on_test_only:
            print(f"{len(report['test_only_modules'])} modules without production callers.")
            for row in report["test_only_modules"]:
                print(f"  {row['path']}")
    return int(args.fail_on_test_only and bool(report["test_only_modules"]))


if __name__ == "__main__":
    sys.exit(main())
