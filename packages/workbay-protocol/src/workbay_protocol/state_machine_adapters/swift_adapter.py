"""Batch Swift discovery through the toolchain's host SwiftSyntax libraries."""

from __future__ import annotations

import json
import os
import shutil
import stat
import subprocess
import sys
import tempfile
import time
from collections.abc import Callable, Sequence
from hashlib import sha256
from pathlib import Path
from typing import TYPE_CHECKING, Literal

from pydantic import BaseModel, ConfigDict, Field, TypeAdapter, ValidationError

if TYPE_CHECKING:
    from ..state_machine_audit import StateMachineSmell
    from .base import AdapterScanResult

_SCANNER_SOURCE = Path(__file__).with_name("swift_syntax_scanner.swift")
_SCANNER_OVERRIDE = "WORKBAY_SWIFT_SYNTAX_SCANNER_BIN"
_MUTABLE_SIGNALS = frozenset({"bool", "identity", "phase"})
_CONCURRENCY_SIGNALS = frozenset({"taskHandle", "task", "callback"})
_Runner = Callable[..., subprocess.CompletedProcess[str]]


class _SwiftSignal(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)

    line: int = Field(ge=1)
    kind: Literal["enum_decl", "switch_expr", "owner_signal"]
    owner: str | None = None
    owner_offset: int | None = Field(default=None, alias="ownerOffset", ge=0)
    symbol: str = Field(min_length=1)
    evidence: list[str]
    has_associated_values: bool | None = Field(default=None, alias="hasAssociatedValues")
    raw_types: list[str] | None = Field(default=None, alias="rawTypes")


class _SwiftFile(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)

    path: str
    syntax_error: bool = Field(alias="syntaxError")
    signals: list[_SwiftSignal]
    error: str | None = None


_SCANNER_OUTPUT = TypeAdapter(list[_SwiftFile])


class _ScannerFailure(RuntimeError):
    def __init__(self, reason: str, detail: str) -> None:
        super().__init__(detail)
        self.reason = reason


def _swift_smells(path: str, signals: Sequence[_SwiftSignal]) -> tuple[StateMachineSmell, ...]:
    from ..state_machine_audit import _VOCABULARY_NAME, StateMachineSmell

    smells = []
    owners: dict[tuple[str, int | None], list[_SwiftSignal]] = {}
    for signal in signals:
        evidence = tuple(sorted(set(signal.evidence)))
        if signal.kind == "enum_decl" and len(evidence) >= 2 and _VOCABULARY_NAME.search(signal.symbol):
            smells.append(
                StateMachineSmell(
                    path=path, line=signal.line, smell_kind="state_vocabulary", symbol=signal.symbol, evidence=evidence
                )
            )
        elif signal.kind == "switch_expr":
            smells.append(
                StateMachineSmell(
                    path=path,
                    line=signal.line,
                    smell_kind="branching_state_logic",
                    symbol=signal.symbol,
                    evidence=evidence,
                )
            )
        elif signal.kind == "owner_signal":
            owners.setdefault((signal.owner or signal.symbol, signal.owner_offset), []).append(signal)

    for (owner, _), owner_signals in owners.items():
        owner_evidence = {item for signal in owner_signals for item in signal.evidence}
        flags = set()
        concurrency = set()
        for item in owner_evidence:
            category, _, name = item.partition(":")
            if name and category in _MUTABLE_SIGNALS:
                flags.add(name)
            elif name and category in _CONCURRENCY_SIGNALS:
                concurrency.add(item)
        if flags and concurrency and len(flags) + len(concurrency) >= 3:
            smells.append(
                StateMachineSmell(
                    path=path,
                    line=min(signal.line for signal in owner_signals),
                    smell_kind="crash_boundary_candidate",
                    symbol=owner,
                    evidence=tuple(sorted(owner_evidence)),
                )
            )
    return tuple(sorted(smells, key=lambda smell: (smell.line, smell.smell_kind, smell.symbol, smell.evidence)))


class SwiftSyntaxAdapter:
    adapter_id = "swift_syntax"
    extensions = frozenset({".swift"})

    def __init__(self, runner: _Runner | None = None, *, timeout: float = 60, compile_timeout: float = 180) -> None:
        self._runner = runner if runner is not None else subprocess.run
        self._timeout = timeout
        self._compile_timeout = compile_timeout

    def _run(
        self,
        command: Sequence[str],
        stage: str,
        *,
        root: Path | None = None,
        paths_json: str | None = None,
        timeout: float | None = None,
    ) -> str:
        deadline = self._timeout if timeout is None else timeout
        try:
            result = self._runner(
                command, cwd=root, input=paths_json, capture_output=True, encoding="utf-8", timeout=deadline
            )
        except subprocess.TimeoutExpired as exc:
            raise _ScannerFailure(f"{stage}_timeout", f"{command[0]} timed out after {deadline:g}s") from exc
        except (OSError, UnicodeError, subprocess.SubprocessError) as exc:
            raise _ScannerFailure(f"{stage}_failed", str(exc)) from exc
        if result.returncode:
            detail = (result.stderr or "").strip()
            raise _ScannerFailure(f"{stage}_failed", f"{command[0]} exited {result.returncode}: {detail[:2000]}")
        return result.stdout

    def _find_toolchain(self) -> tuple[Path, Path, Path | None]:
        candidates = []
        probe_detail = ""
        xcrun = None
        if sys.platform == "darwin":
            xcrun = shutil.which("xcrun")
            if xcrun is None:
                raise _ScannerFailure("toolchain_unavailable", "xcrun is required to locate the macOS SDK")
            try:
                candidates.append(self._run([xcrun, "--find", "swiftc"], "toolchain_probe").strip())
            except _ScannerFailure as exc:
                probe_detail = f" {exc}"
        # An explicit DEVELOPER_DIR makes xcrun authoritative on macOS.
        if (xcrun is None or "DEVELOPER_DIR" not in os.environ) and (swiftc := shutil.which("swiftc")):
            candidates.append(swiftc)

        for candidate in filter(None, candidates):
            compiler = Path(candidate).absolute()
            for executable in (compiler.resolve(), compiler):
                host = executable.parent.parent / "lib" / "swift" / "host"
                if (
                    any(host.glob("libSwiftSyntax.*"))
                    and any(host.glob("libSwiftParser.*"))
                    and (any(host.glob("SwiftSyntax.swiftmodule*")) or any(host.glob("SwiftSyntax.swiftinterface")))
                    and (any(host.glob("SwiftParser.swiftmodule*")) or any(host.glob("SwiftParser.swiftinterface")))
                ):
                    sdk = self._find_macos_sdk(xcrun) if xcrun is not None else None
                    return compiler, host, sdk
        raise _ScannerFailure(
            "toolchain_unavailable",
            f"Could not find swiftc with host libraries and modules for SwiftSyntax and SwiftParser.{probe_detail}",
        )

    def _find_macos_sdk(self, xcrun: str) -> Path:
        try:
            sdk_path = self._run([xcrun, "--show-sdk-path"], "toolchain_probe").strip()
        except _ScannerFailure as exc:
            raise _ScannerFailure("toolchain_unavailable", f"Could not locate the macOS SDK: {exc}") from exc
        if not sdk_path or not (sdk := Path(sdk_path)).is_dir():
            raise _ScannerFailure("toolchain_unavailable", f"xcrun returned an invalid macOS SDK path: {sdk_path!r}")
        return sdk

    def _cached_binary(self, compiler: Path, flags: list[str], cache_name: str, source: bytes) -> Path:
        if os.name != "posix":
            msg = "The Swift scanner compile cache requires POSIX locking"
            raise OSError(msg)
        import fcntl

        cache = Path(tempfile.gettempdir()) / f"workbay-swift-syntax-{os.getuid()}"
        cache.mkdir(mode=0o700, exist_ok=True)
        info = cache.lstat()
        if not stat.S_ISDIR(info.st_mode) or info.st_uid != os.getuid() or info.st_mode & 0o077:
            msg = f"Swift scanner cache is not private to the current user: {cache}"
            raise OSError(msg)

        binary = cache / cache_name
        if binary.is_file():
            return binary

        with binary.with_suffix(".lock").open("a") as lock:
            deadline = time.monotonic() + self._compile_timeout
            while True:
                try:
                    fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
                    break
                except BlockingIOError:
                    if time.monotonic() >= deadline:
                        msg = f"Timed out waiting for Swift scanner cache: {binary}"
                        raise TimeoutError(msg) from None
                    time.sleep(0.05)
            if not binary.is_file():
                with tempfile.TemporaryDirectory(prefix="build-", dir=cache) as staging:
                    build = Path(staging)
                    snapshot = build / _SCANNER_SOURCE.name
                    snapshot.write_bytes(source)
                    output = build / "scanner"
                    # A cold toolchain can spend most of the first build compiling host module interfaces.
                    self._run(
                        [
                            str(compiler),
                            *flags,
                            "-module-cache-path",
                            str(build / "modules"),
                            str(snapshot),
                            "-o",
                            str(output),
                        ],
                        "compilation",
                        timeout=self._compile_timeout,
                    )
                    os.replace(output, binary)
        return binary

    def _scanner_command(self) -> list[str]:
        if override := os.environ.get(_SCANNER_OVERRIDE):
            return [os.path.expanduser(override)]
        compiler, host, sdk = self._find_toolchain()
        try:
            source = _SCANNER_SOURCE.read_bytes()
        except OSError as exc:
            raise _ScannerFailure("scanner_source_unavailable", str(exc)) from exc
        version = self._run([str(compiler), "--version"], "toolchain_probe")
        flags = ["-I", str(host), "-L", str(host), "-Xlinker", "-rpath", "-Xlinker", str(host)]
        # The executable embeds the host rpath and is built against the selected SDK.
        key = sha256(source + version.encode("utf-8"))
        if sdk is not None:
            flags.extend(["-sdk", str(sdk)])
            key.update(b"\0" + os.fsencode(sdk))
            # An SDK symlink can point to a new SDK without changing the probed path.
            key.update(b"\0" + os.fsencode(sdk.resolve()))
        host_key = sha256(os.fsencode(host)).hexdigest()[:16]
        try:
            return [str(self._cached_binary(compiler, flags, f"{key.hexdigest()}-{host_key}", source))]
        except OSError as exc:
            interpreter = host.parents[2] / "bin" / "swift"
            if interpreter.is_file():
                return [str(interpreter), *flags, str(_SCANNER_SOURCE)]
            raise _ScannerFailure(
                "scanner_cache_unavailable", f"{exc}. Swift interpreter unavailable at {interpreter}"
            ) from exc

    def scan_paths(self, root: Path, rel_paths: Sequence[str]) -> AdapterScanResult:
        from .base import AdapterPathFailure, AdapterScanResult, resolve_source_path

        root = root.resolve()
        paths = []
        failures: list[AdapterPathFailure] = []
        for path in rel_paths:
            try:
                resolve_source_path(root, path)
            except OSError as exc:
                failures.append(AdapterPathFailure(path, self.adapter_id, "source_read_error", str(exc)))
            else:
                paths.append(path)
        if not paths:
            return AdapterScanResult({}, (), tuple(failures))

        try:
            output = self._run(
                [*self._scanner_command(), "--paths-json"], "scanner", root=root, paths_json=json.dumps(paths)
            )
            results = _SCANNER_OUTPUT.validate_json(output)
        except _ScannerFailure as exc:
            failures.extend(AdapterPathFailure(path, self.adapter_id, exc.reason, str(exc)) for path in paths)
            return AdapterScanResult({}, (), tuple(failures))
        except ValidationError as exc:
            detail = str(exc.errors(include_input=False, include_url=False)[0])
            failures.extend(
                AdapterPathFailure(path, self.adapter_id, "invalid_scanner_output", detail) for path in paths
            )
            return AdapterScanResult({}, (), tuple(failures))

        by_path = {item.path: item for item in results}
        if by_path.keys() - set(paths) or len(by_path) != len(results):
            detail = "Swift scanner returned duplicate or unrequested paths"
            failures.extend(
                AdapterPathFailure(path, self.adapter_id, "invalid_scanner_output", detail) for path in paths
            )
            return AdapterScanResult({}, (), tuple(failures))

        smells = {}
        for path in paths:
            item = by_path.get(path)
            if item is None:
                failures.append(
                    AdapterPathFailure(path, self.adapter_id, "adapter_omitted_path", "Swift scanner omitted path")
                )
            elif item.error is not None:
                failures.append(AdapterPathFailure(path, self.adapter_id, "source_read_error", item.error))
            elif item.syntax_error:
                failures.append(
                    AdapterPathFailure(path, self.adapter_id, "syntax_error", "SwiftParser reported syntax errors")
                )
            else:
                smells[path] = _swift_smells(path, item.signals)
        return AdapterScanResult(smells, tuple(smells), tuple(failures))


def swift_syntax_available() -> bool:
    """Whether the local toolchain provides the Swift scanner dependencies."""
    try:
        SwiftSyntaxAdapter()._find_toolchain()
    except _ScannerFailure:
        return False
    return True
