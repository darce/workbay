"""Read-only SwiftPM routing and a bounded capability probe for the Linux VM."""

from __future__ import annotations

import math
import os
import re
import subprocess
from collections import Counter
from collections.abc import Callable, Iterator, Sequence
from dataclasses import dataclass
from itertools import pairwise
from pathlib import Path
from typing import Literal

_LINUX_LABEL = "remote-linux-aarch64"
_REMOTE_HOST_ENV = "WORKBAY_REMOTE_GATE_HOST"
_MIN_FREE_BYTES = 15 * 1024**3
_PROVISION_SCRIPT = "scripts/vm/provision_vm_swift_linux.sh"
_APPLE_TOOLS = frozenset({"xcodebuild", "xcrun", "codesign", "simctl"})
_APPLE_FRAMEWORKS = frozenset({
    "AppKit", "AVFoundation", "Cocoa", "Combine", "CoreData", "CoreGraphics",
    "CoreImage", "CoreLocation", "CoreMedia", "CoreML", "CoreText", "Darwin",
    "HealthKit", "IOKit", "MapKit", "Metal", "MetalKit", "Network", "ObjectiveC",
    "OSLog", "Photos", "QuartzCore", "SceneKit", "Security", "SpriteKit",
    "StoreKit", "SwiftData", "SwiftUI", "UIKit", "UserNotifications",
    "Virtualization", "Vision", "WebKit", "WidgetKit", "XCUIAutomation",
})
_APPLE_PLATFORMS = frozenset({"macOS", "macCatalyst", "iOS", "tvOS", "watchOS", "visionOS", "driverKit"})
_TARGET_KINDS = frozenset({"target", "executableTarget", "testTarget", "binaryTarget", "systemLibrary", "plugin", "macro"})
_IMPORT_KINDS = frozenset({"typealias", "struct", "class", "enum", "protocol", "let", "var", "func"})
_XCUI_TYPES = frozenset({"XCUIApplication", "XCUIElement", "XCUIElementQuery", "XCUICoordinate", "XCUIScreenshot"})
_SOURCE_DIRS = ("Sources", "Source", "src", "srcs")
_OBJC_SUFFIXES = frozenset({".m", ".mm"})
_CLANG_SOURCE_SUFFIXES = _OBJC_SUFFIXES | {".c", ".cc", ".cpp", ".cxx", ".c++", ".s"}
_CLANG_HEADER_SUFFIXES = frozenset({".h", ".hh", ".hpp", ".hxx"})
_CLANG_MODULE_MAPS = frozenset({"module.modulemap", "module.map"})


@dataclass(frozen=True)
class SwiftTargetRoute:
    route: Literal["linux_offload_eligible", "macos_required"]
    host: str
    reason: str
    target: str | None = None
    apple_frameworks: tuple[str, ...] = ()


@dataclass(frozen=True)
class SwiftToolchainProbe:
    status: Literal["available", "not_installed", "unreachable", "insufficient_disk"]
    host: str
    arch: str | None = None
    swift_version: str | None = None
    free_disk_bytes: int | None = None
    remediation: str | None = None


class _UnsupportedManifest(ValueError):
    """Swift expressions outside the literal manifest syntax used for routing."""


# Keep strings whole so their contents cannot be mistaken for code. Block comments can nest.
_SWIFT_TOKEN = re.compile(
    r'//[^\n]*|/\*|'
    r'(?P<raw>#+)(?P<quote>"""|").*?(?P=quote)(?P=raw)|'
    r'"""(?:\\.|[^"\\]|"(?!""))*"""|"(?:\\.|[^"\\\n])*"|'
    r'`[^\n`]+`|\w+|[^\s]',
    re.DOTALL,
)
_BLOCK_COMMENT = re.compile(r"/\*|\*/")


def _swift_tokens(source: str) -> Iterator[str]:
    pos = 0
    while match := _SWIFT_TOKEN.search(source, pos):
        pos = match.end()
        lexeme = match[0]
        if lexeme == "/*":
            depth = 1
            for boundary in _BLOCK_COMMENT.finditer(source, pos):
                depth += 1 if boundary[0] == "/*" else -1
                if depth == 0:
                    pos = boundary.end()
                    break
            else:
                raise _UnsupportedManifest
        elif not lexeme.startswith("//"):
            yield lexeme


def _elements(tokens: list[str]) -> Iterator[list[str]]:
    """Split literal arguments or array elements at their outer commas."""
    closers = {"(": ")", "[": "]", "{": "}"}
    stack: list[str] = []
    start = 0
    for index, lexeme in enumerate(tokens):
        if lexeme in closers:
            stack.append(closers[lexeme])
        elif lexeme in closers.values():
            if not stack or stack.pop() != lexeme:
                raise _UnsupportedManifest
        elif lexeme == "," and not stack:
            yield tokens[start:index]
            start = index + 1
    if stack:
        raise _UnsupportedManifest
    if start < len(tokens):
        yield tokens[start:]


def _array(tokens: list[str] | None) -> Iterator[list[str]]:
    if tokens is None or tokens == ["nil"]:
        return
    if tokens[:1] != ["["] or tokens[-1:] != ["]"]:
        raise _UnsupportedManifest
    yield from _elements(tokens[1:-1])


def _fields(tokens: list[str]) -> dict[str, list[str]]:
    fields: dict[str, list[str]] = {}
    for argument in _elements(tokens):
        if len(argument) < 3 or argument[1] != ":" or argument[0] in fields:
            raise _UnsupportedManifest
        fields[argument[0]] = argument[2:]
    return fields


def _literal(tokens: list[str]) -> str:
    if len(tokens) != 1 or not re.fullmatch(r'"[^"\\\n]+"', tokens[0]):
        raise _UnsupportedManifest
    return tokens[0][1:-1]


def _member_call(tokens: list[str]) -> tuple[str, list[str]]:
    if tokens[:1] == ["Target"]:
        tokens = tokens[1:]
    if len(tokens) < 4 or tokens[0] != "." or tokens[2] != "(" or tokens[-1] != ")":
        raise _UnsupportedManifest
    return tokens[1], tokens[3:-1]


def _package_fields(package_dir: Path) -> dict[str, list[str]]:
    # The compiler may choose a different manifest depending on its Swift version.
    if any(package_dir.glob("Package@swift-*.swift")):
        raise _UnsupportedManifest
    manifest = _within(package_dir, package_dir / "Package.swift")
    if not manifest.is_file():
        raise FileNotFoundError(manifest)
    tokens = list(_swift_tokens(manifest.read_text(encoding="utf-8")))
    if tokens[-1:] == [";"]:
        tokens.pop()
    for index in range(len(tokens) - 1):
        if tokens[index:index + 2] == ["Package", "("] and tokens[-1] == ")":
            return _fields(tokens[index + 2:-1])
    raise _UnsupportedManifest


def _source_dirs(kind: str) -> tuple[str, ...]:
    if kind == "testTarget":
        return ("Tests", *_SOURCE_DIRS)
    if kind == "plugin":
        return ("Plugins",)
    return _SOURCE_DIRS


def _target_files(
    package_dir: Path, name: str, kind: str, fields: dict[str, list[str]], *, single_target: bool,
) -> Iterator[Path]:
    if "path" in fields and fields["path"] != ["nil"]:
        target_dir = package_dir / _literal(fields["path"])
    else:
        source_dirs = _source_dirs(kind)
        source_dir = next(
            (package_dir / directory for directory in source_dirs if (package_dir / directory).is_dir()),
            package_dir / source_dirs[0],
        )
        target_dir = source_dir / name
        # SwiftPM 5.9+ permits a single target of this kind directly in its source root.
        if single_target and not target_dir.is_dir():
            target_dir = source_dir
    target_dir = _within(package_dir, target_dir)
    excluded = {_within(target_dir, target_dir / _literal(entry)) for entry in _array(fields.get("exclude"))}
    sources = fields.get("sources")
    explicit_sources = sources is not None and sources != ["nil"]
    roots = [target_dir]
    if explicit_sources:
        roots = [_within(target_dir, target_dir / _literal(entry)) for entry in _array(sources)]

    seen: set[Path] = set()
    has_clang_source = False
    for root in roots:
        for path in _walk_target_files(root, excluded):
            clang_source = path.suffix.lower() in _CLANG_SOURCE_SUFFIXES
            if path not in seen and (path.suffix == ".swift" or clang_source or _is_clang_header_input(path)):
                _within(package_dir, path)
                seen.add(path)
                has_clang_source |= clang_source
                yield path

    if explicit_sources:
        # The sources list limits compilation units. Clang can also load public
        # headers and private headers elsewhere under the same target directory.
        header_root = target_dir
        if not has_clang_source:
            public_headers = fields.get("publicHeadersPath")
            relative = _literal(public_headers) if public_headers and public_headers != ["nil"] else "include"
            header_root = _within(target_dir, target_dir / relative)
        for path in _walk_target_files(header_root, excluded):
            if path not in seen and _is_clang_header_input(path):
                _within(package_dir, path)
                yield path


def _is_clang_header_input(path: Path) -> bool:
    return path.suffix.lower() in _CLANG_HEADER_SUFFIXES or path.name in _CLANG_MODULE_MAPS


def _walk_target_files(root: Path, excluded: set[Path]) -> Iterator[Path]:
    if any(root.is_relative_to(path) for path in excluded):
        return
    if root.is_file():
        yield root
        return
    if not root.is_dir():
        return
    for directory, directories, files in os.walk(root, onerror=_raise_walk_error):
        parent = Path(directory)
        directories[:] = [
            child for child in directories if not child.startswith(".") and parent / child not in excluded
        ]
        if any((parent / child).is_symlink() for child in directories):
            raise _UnsupportedManifest
        for file in files:
            path = parent / file
            if not file.startswith(".") and path not in excluded:
                yield path


def _within(parent: Path, path: Path) -> Path:
    resolved = path.resolve()
    if not resolved.is_relative_to(parent):
        raise _UnsupportedManifest
    return resolved


def _raise_walk_error(error: OSError) -> None:
    raise error


_CLANG_TOKEN = re.compile(
    r'//[^\n]*|/\*.*?\*/|'
    r'(?:u8|u|U|L)?R"(?P<delimiter>[^ ()\\\t\r\n]{0,16})\(.*?\)(?P=delimiter)"|'
    r'"(?:\\.|[^"\\\n])*"|\'(?:\\.|[^\'\\\n])*\'|\w+|[^\s]',
    re.DOTALL,
)


def _clang_apple_imports(source: str, *, module_map: bool) -> set[str]:
    tokens = [
        match[0] for match in _CLANG_TOKEN.finditer(source.replace("\\\n", ""))
        if not match[0].startswith(("//", "/*"))
    ]
    modules = set()
    frameworks = set()
    for index, (lexeme, argument) in enumerate(pairwise(tokens)):
        previous = tokens[index - 1] if index else ""
        if previous == "@" and lexeme == "import":
            modules.add(argument)
        elif previous == "#" and lexeme in {"import", "include", "include_next"}:
            if argument == "<" and index + 2 < len(tokens):
                modules.add(tokens[index + 2])
            elif argument.startswith('"'):
                modules.add(argument[1:-1].partition("/")[0])
        elif module_map and lexeme in {"use", "export", "module"}:
            modules.add(argument)
        elif module_map and lexeme == "framework":
            if argument.startswith('"'):
                frameworks.add(argument[1:-1])
            elif argument == "module" and index + 2 < len(tokens):
                frameworks.add(tokens[index + 2])
    return frameworks | (modules & (_APPLE_FRAMEWORKS | {"Foundation"}))


def _apple_imports(path: Path) -> set[str]:
    if not path.is_file():
        raise _UnsupportedManifest
    source = path.read_text(encoding="utf-8")
    if path.suffix != ".swift":
        return _clang_apple_imports(source, module_map=path.name in _CLANG_MODULE_MAPS)
    tokens = list(_swift_tokens(source))
    modules = set()
    for index, lexeme in enumerate(tokens):
        if lexeme != "import":
            continue
        module_index = index + 1
        if module_index < len(tokens) and tokens[module_index] in _IMPORT_KINDS:
            module_index += 1
        if module_index < len(tokens):
            modules.add(tokens[module_index].strip("`"))
    frameworks = modules & _APPLE_FRAMEWORKS
    if "XCTest" in modules and _XCUI_TYPES.intersection(tokens):
        frameworks.add("XCTest")
    return frameworks


def _dependencies(fields: dict[str, list[str]]) -> Iterator[tuple[str, bool]]:
    """Yield names and whether each dependency can refer to a local target."""
    for key in ("dependencies", "plugins"):
        for entry in _array(fields.get(key)):
            if len(entry) == 1:
                yield _literal(entry), True
                continue
            kind, arguments = _member_call(entry)
            if kind not in {"target", "byName", "product", "plugin"}:
                raise _UnsupportedManifest
            arguments_by_name = _fields(arguments)
            yield _literal(arguments_by_name.get("name", [])), kind != "product" and "package" not in arguments_by_name


def _macos(reason: str, target: str | None = None, frameworks: set[str] | None = None) -> SwiftTargetRoute:
    return SwiftTargetRoute("macos_required", "local", reason, target, tuple(sorted(frameworks or ())))


def _configured_remote_host(remote_host: str | None) -> str:
    return (os.environ.get(_REMOTE_HOST_ENV, "") if remote_host is None else remote_host).strip()


def classify_swift_package(
    package_dir: Path, *, target: str | None = None, remote_host: str | None = None,
) -> SwiftTargetRoute:
    """Read a literal SwiftPM manifest and the selected local target graph."""
    return _classify_package(package_dir, target=target, remote_host=remote_host)


def _classify_package(
    package_dir: Path,
    *,
    target: str | None = None,
    product: str | None = None,
    test_filter: str | None = None,
    include_tests: bool = True,
    remote_host: str | None = None,
) -> SwiftTargetRoute:
    try:
        package_dir = package_dir.resolve()
        package = _package_fields(package_dir)
        targets: dict[str, tuple[str, dict[str, list[str]]]] = {}
        for entry in _array(package.get("targets")):
            kind, arguments = _member_call(entry)
            fields = _fields(arguments)
            name = _literal(fields.get("name", []))
            if kind not in _TARGET_KINDS or name in targets:
                return _macos("manifest_unsupported", target)
            targets[name] = kind, fields

        if target is not None and target not in targets:
            return _macos("unknown_target", target)
        pending = [target] if target is not None else [
            name for name, (kind, _) in targets.items() if include_tests or kind != "testTarget"
        ]
        if product is not None:
            for entry in _array(package.get("products")):
                _, arguments = _member_call(entry)
                fields = _fields(arguments)
                if _literal(fields.get("name", [])) == product:
                    pending = [_literal(entry) for entry in _array(fields.get("targets"))]
                    if not pending or any(name not in targets for name in pending):
                        return _macos("manifest_unsupported", product)
                    break
            else:
                return _macos("unknown_product", product)
        if test_filter is not None:
            # SwiftPM filters execution after building the package's test product.
            # Record a recognizable module prefix while retaining the full build scope.
            candidate = re.split(r"[./]", test_filter.lstrip("^"), maxsplit=1)[0]
            if candidate in targets:
                target = candidate

        platforms = set()
        for entry in _array(package.get("platforms")):
            if len(entry) < 2 or entry[0] != ".":
                return _macos("manifest_unsupported", target)
            platforms.add(entry[1])
        apple_only = bool(platforms and platforms <= _APPLE_PLATFORMS)
        source_dir_counts = Counter(_source_dirs(kind) for kind, _ in targets.values() if kind != "binaryTarget")
        frameworks = set()
        visited = set()
        has_objc_source = False
        has_native_dependency = False
        while pending:
            name = pending.pop()
            if name in visited:
                continue
            visited.add(name)
            kind, fields = targets[name]
            if kind == "binaryTarget":
                apple_only = True
                continue
            has_native_dependency |= kind == "systemLibrary"
            for dependency, local in _dependencies(fields):
                if local and dependency in targets:
                    pending.append(dependency)
                elif dependency in _APPLE_FRAMEWORKS:
                    frameworks.add(dependency)
            # Clang and Swift targets can both declare an explicit framework link.
            for setting in _array(fields.get("linkerSettings")):
                setting_kind, arguments = _member_call(setting)
                if setting_kind == "linkedFramework":
                    frameworks.add(_literal(next(_elements(arguments), [])))
            for source in _target_files(
                package_dir, name, kind, fields, single_target=source_dir_counts[_source_dirs(kind)] == 1,
            ):
                frameworks.update(_apple_imports(source))
                has_objc_source |= source.suffix.lower() in _OBJC_SUFFIXES
                has_native_dependency |= source.suffix != ".swift"
    except (OSError, UnicodeError, RuntimeError):
        return _macos("package_unreadable", target)
    except _UnsupportedManifest:
        return _macos("manifest_unsupported", target)

    target = target or product
    if frameworks or apple_only:
        return _macos("apple_frameworks_detected", target, frameworks)
    if has_objc_source:
        return _macos("objective_c_source_detected", target)
    if has_native_dependency:
        return _macos("native_clang_dependency_unverified", target)
    host = _configured_remote_host(remote_host) or _LINUX_LABEL
    return SwiftTargetRoute("linux_offload_eligible", host, "linux_compatible", target)


_DESTINATION_OPTIONS = frozenset({
    "--sdk", "--triple", "--swift-sdk", "--experimental-swift-sdk", "--destination", "--toolchain", "--arch",
    "--swift-sdks-path", "--experimental-swift-sdks-path", "--toolset",
})
_SWIFT_FORWARDING_OPTIONS = frozenset({"-Xswiftc", "-Xbuild-tools-swiftc", "-Xmanifest"})
_FORWARDING_OPTIONS = _SWIFT_FORWARDING_OPTIONS | {"-Xcc", "-Xcxx", "-Xlinker"}
_TRIPLE_OPTIONS = frozenset({"--triple", "-target", "--target"})
_COMPILER_DESTINATION_OPTIONS = _DESTINATION_OPTIONS | _TRIPLE_OPTIONS | {
    "-sdk", "-arch", "-target-variant", "-isysroot", "--sysroot", "-syslibroot",
}
_SWIFTPM_VALUE_OPTIONS = _DESTINATION_OPTIONS | _FORWARDING_OPTIONS | {"--target", "--product", "--filter", "--package-path"}
_APPLE_DESTINATION = re.compile(
    r"(?<![a-z0-9])(?:apple|darwin|macosx?|osx|(?:ios|tvos|watchos|visionos)(?:simulator)?|"
    r"(?:iphone|appletv|xr)(?:os|simulator)|watchsimulator|maccatalyst|macabi|driverkit|xcode)"
    r"(?:\d[\d.]*)?(?![a-z0-9])",
    re.IGNORECASE,
)
_APPLE_DEPLOYMENT_OPTION = re.compile(r"-m(?:macosx?|(?:ios|tvos|watchos|xros)(?:-simulator)?|iphoneos)-version-min")
_NATIVE_LINUX_TRIPLE = re.compile(r"(?:aarch64|arm64)(?:-(?:unknown|none|pc))?-linux-gnu")


def _explicit_destination_reason(options: dict[str, list[str]]) -> str | None:
    destinations = [(key, value) for key in _DESTINATION_OPTIONS for value in options.get(key, ())]
    # Each forwarding option supplies its own argument stream. A split compiler
    # option and its value are passed by repeating the same forwarding option.
    for forwarding in _FORWARDING_OPTIONS:
        arguments = options.get(forwarding, [])
        if forwarding in _SWIFT_FORWARDING_OPTIONS:
            arguments = [argument for argument in arguments if argument not in {"-Xfrontend", "-Xcc"}]
        for index, argument in enumerate(arguments):
            key, equals, value = argument.partition("=")
            if _APPLE_DEPLOYMENT_OPTION.fullmatch(key):
                return "explicit_apple_destination"
            if key.startswith("-isysroot") and key != "-isysroot":
                destinations.append(("-isysroot", argument.removeprefix("-isysroot")))
            elif key in _COMPILER_DESTINATION_OPTIONS:
                if not equals and index + 1 < len(arguments):
                    value = arguments[index + 1]
                destinations.append((key, value))

    if any(_APPLE_DESTINATION.search(value) for _, value in destinations):
        return "explicit_apple_destination"
    if any(key not in _TRIPLE_OPTIONS or not _NATIVE_LINUX_TRIPLE.fullmatch(value) for key, value in destinations):
        return "explicit_destination_unverified"
    return None


def classify_swift_command(
    argv: Sequence[str], *, package_dir: Path | None = None, remote_host: str | None = None,
) -> SwiftTargetRoute:
    """Classify SwiftPM commands and Apple developer tools from their argv."""
    if not argv:
        return _macos("unsupported_command")
    tool = Path(argv[0]).name
    if tool in _APPLE_TOOLS:
        return _macos("apple_tool_detected")
    if tool != "swift" or len(argv) < 2 or argv[1] not in {"build", "test", "package"}:
        return _macos("unsupported_command")

    options: dict[str, list[str]] = {}
    build_tests = False
    arguments = iter(argv[2:])
    for argument in arguments:
        if argument == "--":
            break
        if argument == "--build-tests":
            build_tests = True
        key, equals, value = argument.partition("=")
        if key in _SWIFTPM_VALUE_OPTIONS:
            if not equals:
                value = next(arguments, "")
            if not value or (key not in _FORWARDING_OPTIONS and value.startswith("--")):
                return _macos("invalid_swift_options")
            options.setdefault(key, []).append(value)

    if reason := _explicit_destination_reason(options):
        return _macos(reason)

    root = package_dir if package_dir is not None else Path.cwd()
    root /= options.get("--package-path", [""])[-1]
    targets = options.get("--target", [])
    products = options.get("--product", [])
    if len(targets) + len(products) > 1:
        return _macos("invalid_swift_options")
    if targets:
        return classify_swift_package(root, target=targets[0], remote_host=remote_host)
    filters = options.get("--filter", [])
    return _classify_package(
        root,
        product=products[0] if products else None,
        test_filter=filters[0] if argv[1] == "test" and len(filters) == 1 else None,
        include_tests=argv[1] != "build" or build_tests,
        remote_host=remote_host,
    )


_REMOTE_PROBE = r"""set -eu
export LC_ALL=C
case "$HOME" in /*) ;; *) exit 1 ;; esac
[ -d "$HOME" ] || exit 1
install_dir="$HOME/.local/share/swiftly/workbay"
disk_path="$install_dir"
while [ ! -e "$disk_path" ] && [ ! -L "$disk_path" ]; do
    disk_path=$(dirname -- "$disk_path")
done
[ -d "$disk_path" ] || exit 1
kernel=$(uname -s)
arch=$(uname -m)
disk=$(df -B1 --output=avail -- "$disk_path")
free_bytes=$(printf '%s\n' "$disk" | tail -n 1)
export PATH="$install_dir/current/usr/bin:$PATH"
version=''
if command -v swift >/dev/null 2>&1; then
    version=$(swift --version) || version=''
fi
printf '%s\n' "$kernel" "$arch" "$free_bytes" "$version"
"""
_SSH_HOST = re.compile(r"(?:[A-Za-z0-9_][A-Za-z0-9_.-]*@)?[A-Za-z0-9_][A-Za-z0-9_.:-]*")


def probe_remote_swift_toolchain(
    host: str | None = None, *,
    runner: Callable[..., subprocess.CompletedProcess[str]] = subprocess.run, timeout_s: float = 10.0,
) -> SwiftToolchainProbe:
    """Probe Linux/aarch64, bytes available to the installer, and Swift over one SSH connection."""
    host = _configured_remote_host(host)
    if not host:
        return SwiftToolchainProbe(
            "unreachable", host,
            remediation=f"Set {_REMOTE_HOST_ENV} or supply an SSH host. For VM setup, see {_PROVISION_SCRIPT}.",
        )
    if not _SSH_HOST.fullmatch(host) or not math.isfinite(timeout_s) or timeout_s <= 0:
        return SwiftToolchainProbe(
            "unreachable", host,
            remediation=f"Supply an SSH host and a positive finite timeout. For VM setup, see {_PROVISION_SCRIPT}.",
        )
    retry = f"Check SSH access to {host} and retry the probe. On the VM, run {_PROVISION_SCRIPT} --check."
    try:
        result = runner(
            ["ssh", "-T", "-o", "BatchMode=yes", "-o", f"ConnectTimeout={math.ceil(timeout_s)}", "--", host, _REMOTE_PROBE],
            capture_output=True,
            text=True,
            timeout=timeout_s,
            check=False,
        )
    except (OSError, subprocess.TimeoutExpired, UnicodeError):
        return SwiftToolchainProbe("unreachable", host, remediation=retry)

    lines = (result.stdout or "").splitlines()
    if result.returncode or len(lines) < 3 or not re.fullmatch(r"[0-9]{1,18}", lines[2].strip()):
        return SwiftToolchainProbe("unreachable", host, remediation=retry)
    kernel, arch, free = lines[:3]
    free_bytes = int(free)
    version = lines[3].strip() if len(lines) > 3 else None
    version = version or None
    if kernel != "Linux" or arch != "aarch64":
        return SwiftToolchainProbe(
            "unreachable", host, arch, version, free_bytes,
            f"Use an Ubuntu 24.04 aarch64 VM. Run {_PROVISION_SCRIPT} --dry-run there.",
        )
    if free_bytes < _MIN_FREE_BYTES:
        return SwiftToolchainProbe(
            "insufficient_disk", host, arch, version, free_bytes,
            f"Reclaim disk space on {host} to reach 15 GiB free, then run {_PROVISION_SCRIPT} --dry-run.",
        )
    if not version:
        return SwiftToolchainProbe(
            "not_installed", host, arch, free_disk_bytes=free_bytes,
            remediation=f"Run {_PROVISION_SCRIPT} --dry-run on {host}, then run it to install Swift.",
        )
    if not re.match(r"Swift version \d", version):
        return SwiftToolchainProbe("unreachable", host, arch, version, free_bytes, retry)
    return SwiftToolchainProbe("available", host, arch, version, free_bytes)
