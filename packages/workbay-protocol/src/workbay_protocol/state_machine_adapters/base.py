"""The shared discovery contract and default language adapters."""

from __future__ import annotations

from collections.abc import Iterator, Sequence
from dataclasses import dataclass
from pathlib import Path, PurePosixPath
from typing import TYPE_CHECKING, Literal, Protocol

from .python_adapter import PythonAstAdapter
from .swift_adapter import SwiftSyntaxAdapter

if TYPE_CHECKING:
    from ..state_machine_audit import StateMachineSmell


@dataclass(frozen=True, slots=True)
class AdapterPathFailure:
    path: str
    adapter_id: str
    reason: str
    detail: str


@dataclass(frozen=True, slots=True)
class AdapterScanResult:
    smells_by_path: dict[str, tuple[StateMachineSmell, ...]]
    analyzed_paths: tuple[str, ...]
    failed_paths: tuple[AdapterPathFailure, ...]


class LanguageAdapter(Protocol):
    adapter_id: str
    extensions: frozenset[str]

    def scan_paths(self, root: Path, rel_paths: Sequence[str]) -> AdapterScanResult: ...


DEFAULT_ADAPTERS: tuple[LanguageAdapter, ...] = (PythonAstAdapter(), SwiftSyntaxAdapter())
KNOWN_SOURCE_EXTENSIONS = frozenset(
    {
        ".py",
        ".swift",
        ".rs",
        ".go",
        ".ts",
        ".tsx",
        ".js",
        ".jsx",
        ".mjs",
        ".cjs",
        ".kt",
        ".kts",
        ".java",
        ".c",
        ".cc",
        ".cpp",
        ".cxx",
        ".h",
        ".hh",
        ".hpp",
        ".m",
        ".mm",
        ".rb",
        ".php",
        ".cs",
        ".scala",
        ".zig",
        ".dart",
        ".ex",
        ".exs",
        ".erl",
        ".lean",
        ".v",
        ".agda",
        ".hs",
        ".ml",
        ".mli",
        ".fs",
        ".fsx",
        ".fsi",
        ".lua",
        ".pl",
        ".pm",
        ".r",
        ".jl",
        ".clj",
        ".cljs",
        ".elm",
        ".nim",
        ".sol",
        ".move",
        ".cairo",
        ".groovy",
        ".gradle",
        ".sql",
        ".graphql",
        ".proto",
        ".thrift",
        ".capnp",
    }
)
KNOWN_NON_SOURCE_EXTENSIONS: frozenset[str] = frozenset(
    {
        ".md",
        ".markdown",
        ".rst",
        ".txt",
        ".adoc",
        ".org",
        ".json",
        ".jsonl",
        ".yaml",
        ".yml",
        ".toml",
        ".ini",
        ".cfg",
        ".conf",
        ".env",
        ".lock",
        ".csv",
        ".tsv",
        ".xml",
        ".plist",
        ".xcconfig",
        ".entitlements",
        ".pbxproj",
        ".xcworkspacedata",
        ".resolved",
        ".properties",
        ".tla",
        ".mmd",
        ".dot",
        ".puml",
        ".png",
        ".jpg",
        ".jpeg",
        ".gif",
        ".webp",
        ".svg",
        ".ico",
        ".icns",
        ".pdf",
        ".woff",
        ".woff2",
        ".ttf",
        ".otf",
        ".css",
        ".scss",
        ".less",
        ".html",
        ".htm",
        ".service",
        ".timer",
        ".path",
        ".typed",
        ".sh",
        ".bash",
        ".zsh",
        ".in",
        ".mk",
        ".template",
        ".j2",
        ".example",
        ".sample",
        ".patch",
        ".diff",
    }
)
KNOWN_NON_SOURCE_FILENAMES: frozenset[str] = frozenset(
    {
        "makefile",
        "dockerfile",
        "license",
        "licence",
        "notice",
        "authors",
        "codeowners",
        "readme",
        "changelog",
        "copying",
        "version",
        ".gitignore",
        ".gitattributes",
        ".editorconfig",
        ".dockerignore",
        ".prettierignore",
        ".eslintignore",
        ".python-version",
        ".nvmrc",
        "py.typed",
        "cmakelists.txt",
    }
)
_SHELL_NAMES = frozenset({b"sh", b"bash", b"dash", b"ash", b"ksh", b"mksh", b"zsh"})
_SHELL_BIN_DIRS = frozenset({b"/bin", b"/usr/bin", b"/usr/local/bin"})


def adapter_for_extension(ext: str, adapters: Sequence[LanguageAdapter] | None = None) -> LanguageAdapter | None:
    candidates = DEFAULT_ADAPTERS if adapters is None else adapters
    return next((adapter for adapter in candidates if ext.lower() in adapter.extensions), None)


def _has_shell_shebang(source: Path) -> bool:
    limit = 256
    try:
        with source.open("rb", buffering=0) as file:
            line = file.readline(limit)
    except OSError:
        return False
    if not line.startswith(b"#!") or (len(line) == limit and not line.endswith(b"\n")):
        return False

    words = line[2:].split()
    if not words:
        return False
    directory, _, interpreter = words[0].rpartition(b"/")
    if directory not in _SHELL_BIN_DIRS:
        return False
    if interpreter == b"env":
        args = words[1:]
        if args and args[0] in {b"-S", b"--"}:
            args = args[1:]
        return bool(args and args[0] in _SHELL_NAMES)
    return interpreter in _SHELL_NAMES


def classify_unadapted_path(source: Path, rel_path: str) -> tuple[Literal["exempt", "unsupported"], str, str | None]:
    """Classify a file after checking declarations, exemptions, and language adapters."""
    path = PurePosixPath(rel_path)
    ext = path.suffix.lower()
    name = path.name.lower()
    if ext in KNOWN_SOURCE_EXTENSIONS:
        return "unsupported", "unsupported_language", f"no language adapter registered for extension {ext}"
    if ext in KNOWN_NON_SOURCE_EXTENSIONS or name in KNOWN_NON_SOURCE_FILENAMES:
        return "exempt", "non_source_asset", None
    if not ext:
        if _has_shell_shebang(source):
            return "exempt", "shell_wrapper_asset", None
        return (
            "unsupported",
            "unrecognized_source_type",
            "extensionless file is neither an exempt asset nor covered by a registered adapter",
        )
    return (
        "unsupported",
        "unrecognized_source_type",
        f"unrecognized file extension {ext} requires a language adapter or explicit exemption",
    )


def resolve_source_path(root: Path, path: str) -> Path:
    source = (root / path).resolve()
    if not source.is_relative_to(root):
        msg = f"Path resolves outside the audit repository: {path}"
        raise ValueError(msg)
    return source


def iter_directory_sources(root: Path, path: str, source: Path) -> Iterator[tuple[str, Path]]:
    """Yield contained leaf paths with their resolved targets for file type checks."""
    pending = [(path, source, frozenset({source}))]
    while pending:
        prefix, directory, ancestors = pending.pop()
        for entry in directory.iterdir():
            rel_path = f"{prefix}/{entry.name}"
            target = resolve_source_path(root, rel_path)
            if entry.name == ".git":
                continue
            if not target.is_dir():
                yield rel_path, target
                continue
            if target in ancestors:
                msg = f"Directory symlink cycle in audit path: {rel_path}"
                raise ValueError(msg)
            pending.append((rel_path, target, ancestors | {target}))
