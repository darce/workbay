"""Launcher-side policy for Phase 0's disposable Linux execution plane.

The launcher owns runtime staging, mount sources, and the per-attempt cgroup.
The lane owns its code and output. A launch runner must enter the lease's
non-delegated cgroup before exec, use the assigned host UID and private GID,
clear supplementary groups, and pass only private stdio. Bubblewrap UID flags
alone would set identity inside the user namespace.
"""

from __future__ import annotations

import ctypes
import fcntl
import grp
import hashlib
import json
import os
import platform
import pwd
import re
import secrets
import sqlite3
import stat
import subprocess
import sys
from collections.abc import Callable, Collection, Iterator, Mapping, Sequence
from contextlib import ExitStack, closing, contextmanager
from dataclasses import InitVar, asdict, dataclass, field, replace
from pathlib import Path, PurePosixPath
from threading import Lock, RLock, Thread
from typing import TypeVar
from urllib.parse import urlsplit

from .adapters.git_control_paths import patch_touches_git_control_paths

LAUNCHER_UID = 62000
GATEWAY_UID = 62001
SLOT_COUNT = 32
SANDBOX_GATEWAY_SOCKET = "/run/workbay/gateway.sock"
LAUNCHER_SERVICE = "workbay-a2a-launcher.service"
LAUNCHER_ACCOUNT = f"workbay-a2a-{LAUNCHER_UID}"
WORKBAY_SLICE = "workbay.slice"
# Typed Row 3 diagnostics, in reporting order.
SLOT_UID_DIAGNOSTICS = ("launcher_uid_mismatch", "launcher_outside_workbay_slice", "slot_uid_not_isolated")

EXECUTION_MODE_GATEWAY = "a2a_egress_gateway"
EXECUTION_MODE_OFFICIAL_BINARY = "official_binary"
_EXECUTION_MODES = frozenset({EXECUTION_MODE_GATEWAY, EXECUTION_MODE_OFFICIAL_BINARY})
_BASE_REQUIRED_TOOLS = frozenset({"bwrap", "git"})
_REQUIRED_TOOLS = frozenset({"bwrap", "git", "codex", "claude", "agy"})
_OPTIONAL_TOOLS = frozenset({"docker", "docker-agent"})
_TOOL_NAME = re.compile(r"[a-z0-9][a-z0-9._-]{0,63}")
_VERSION_TUPLE_SCHEMA = 2
_VERSION_TUPLE_SCHEMA_BYOS = 3
_SHA256 = re.compile(r"[0-9a-f]{64}")
_OID = re.compile(r"(?:[0-9a-f]{40}|[0-9a-f]{64})")
_MOUNTINFO = Path("/proc/self/mountinfo")
_PROC_CGROUP = Path("/proc/self/cgroup")
_THREAD_STATUS = Path("/proc/thread-self/status")
_SETPRIV = "/usr/bin/setpriv"
# After these setpriv flags, exec leaves a child no capability, and no later exec can grant one.
# The one capability-drop set (w1-a2a Gate R2 NB6). Every setpriv prefix comes from
# setpriv_drop_argv, and the adversarial matrix imports this constant rather than
# copying it. Canon v0.31.1 [DATA-14] No dual writes.
CAPABILITY_DROP_FLAGS = ("--no-new-privs", "--bounding-set=-all", "--inh-caps=-all", "--ambient-caps=-all")
# CAP_SETGID, CAP_SETUID and CAP_SETPCAP, the only capabilities the launcher unit grants.
_TRANSITION_CAPABILITIES = (6, 7, 8)
_LAUNCHER_CAPABILITIES = "CAP_SETGID CAP_SETPCAP CAP_SETUID"
_PRIVATE_TMP = (Path("/tmp"), Path("/var/tmp"))
_LINUX_CAPABILITY_VERSION_3 = 0x20080522
_PR_CAP_AMBIENT = 47
_PR_CAP_AMBIENT_RAISE = 2
_PR_CAP_AMBIENT_CLEAR_ALL = 4
_UNIT_PATH = re.compile(r"/(?:[A-Za-z0-9._+-]+/)*[A-Za-z0-9._+-]+|/")
_UNIT_TEXT = re.compile(r"[^\x00-\x1f\x7f]+")
_UNIT_TYPES = frozenset({"exec", "oneshot"})
_STATE_CREATE_LOCK = Lock()
_PROBE_ENV = {"PATH": "/usr/bin:/bin", "LC_ALL": "C", "HOME": "/nonexistent"}
_GIT_ENV = {
    **_PROBE_ENV,
    "GIT_CONFIG_NOSYSTEM": "1",
    "GIT_CONFIG_GLOBAL": "/dev/null",
    "GIT_NO_REPLACE_OBJECTS": "1",
    "GIT_NO_LAZY_FETCH": "1",
    "GIT_GRAFT_FILE": "/dev/null",
    "GIT_OPTIONAL_LOCKS": "0",
    "GIT_TERMINAL_PROMPT": "0",
}
_SANDBOX_BASE_ENV = {
    "HOME": "/home/workbay",
    "LC_ALL": "C.UTF-8",
    "PATH": "/usr/bin:/bin",
    "TMPDIR": "/tmp",
}
_SANDBOX_ENV = {
    **_SANDBOX_BASE_ENV,
    "WORKBAY_GATEWAY_SOCKET": SANDBOX_GATEWAY_SOCKET,
}
_SANDBOX_CA_CERTS = "/etc/ssl/certs/ca-certificates.crt"
_SANDBOX_TLS_ENV = dict.fromkeys(("SSL_CERT_FILE", "REQUESTS_CA_BUNDLE", "NODE_EXTRA_CA_CERTS"), _SANDBOX_CA_CERTS)
OFFICIAL_BINARY_ALLOWED_ENV_VARS = frozenset(
    {
        "CI",
        "CLICOLOR",
        "COLORTERM",
        "DO_NOT_TRACK",
        "FORCE_COLOR",
        "LANG",
        "NO_COLOR",
        "TERM",
        "TZ",
        "XDG_CACHE_HOME",
        "XDG_CONFIG_HOME",
        "XDG_DATA_HOME",
        "XDG_STATE_HOME",
    }
)
_OFFICIAL_BINARY_XDG_ROOTS = (PurePosixPath(_SANDBOX_BASE_ENV["HOME"]), PurePosixPath(_SANDBOX_BASE_ENV["TMPDIR"]))
_ENV_NAME = re.compile(r"[A-Z][A-Z0-9_]{0,63}")
_RESERVED_OFFICIAL_BINARY_ENV = frozenset(
    {
        *_SANDBOX_ENV,
        *_SANDBOX_TLS_ENV,
        "BASH_ENV",
        "ENV",
        "CDPATH",
        "IFS",
        "GLOBIGNORE",
        "SHELLOPTS",
        "PS4",
        "NODE_OPTIONS",
        "GCONV_PATH",
        "LOCPATH",
        "TMP",
        "TEMP",
    }
)


class Phase0Refusal(ValueError):
    """A required launcher assertion could not be established."""


class VersionTupleMismatch(Phase0Refusal):
    """The frozen tuple disagrees with trusted launcher inputs."""

    def __init__(self, kind: str) -> None:
        super().__init__(kind)
        self.kind = kind


def _absolute_realpath(path: str | Path, *, allow_alias: bool = False) -> Path:
    try:
        source = Path(path)
        if source.is_absolute() and source != Path("/"):
            resolved = source.resolve(strict=True)
            if resolved != Path("/") and (allow_alias or resolved == source):
                return resolved
    except (OSError, RuntimeError, ValueError) as exc:
        raise Phase0Refusal("source missing or inaccessible") from exc
    raise Phase0Refusal("source must have an absolute, canonical path")


def _require_protected(mode: os.stat_result) -> None:
    if mode.st_uid not in {0, os.geteuid()} or mode.st_mode & 0o022:
        raise Phase0Refusal("source is outside launcher custody")


def _require_directory(path: Path) -> None:
    if not path.is_dir():
        raise Phase0Refusal("source must be a directory")


def _file_digest(path: Path) -> str:
    try:
        with path.open("rb") as file:
            return hashlib.file_digest(file, "sha256").hexdigest()
    except OSError as exc:
        raise Phase0Refusal("pin could not be read") from exc


def _host_data_name(name: str) -> bool:
    folded = name.casefold()
    return folded == "handoff.db" or folded.startswith("handoff.db-")


def _mount_source(path: str | Path) -> Path:
    source = _absolute_realpath(path)
    if any(part.casefold() == ".git" or _host_data_name(part) for part in source.parts):
        raise Phase0Refusal("mount source is inside protected data")
    return source


def _reject_nested_mounts(root: Path) -> None:
    # Bubblewrap binds recursively. A same-device bind mount also crosses custody.
    try:
        lines = _MOUNTINFO.read_text(encoding="utf-8", errors="surrogateescape").splitlines()
        if not lines:
            raise Phase0Refusal("mount inventory is empty")
        for line in lines:
            encoded = line.split(" ")[4]
            mount = Path(re.sub(r"\\([0-7]{3})", lambda match: chr(int(match[1], 8)), encoded))
            if mount != root and mount.is_relative_to(root):
                raise Phase0Refusal("nested mount crosses source custody")
    except (IndexError, OSError) as exc:
        raise Phase0Refusal("mount inventory unavailable") from exc


def _tree_entries(
    root: Path, *, protected: bool, skip_root_git: bool = False, allow_symlinks: bool = True
) -> dict[Path, os.stat_result]:
    """Inspect a quiescent tree while the launcher holds its source custody."""
    _require_directory(root)
    _reject_nested_mounts(root)
    entries: dict[Path, os.stat_result] = {}
    pending = [root]
    try:
        while pending:
            path = pending.pop()
            info = path.lstat()
            kind = stat.S_IFMT(info.st_mode)
            if _host_data_name(path.name):
                raise Phase0Refusal("handoff data in mount source")
            if protected and kind != stat.S_IFLNK:
                _require_protected(info)
            if kind == stat.S_IFDIR:
                for child in path.iterdir():
                    if child.name.casefold() == ".git":
                        if skip_root_git and path == root and child.name == ".git":
                            continue
                        raise Phase0Refusal("unexpected .git in mount source")
                    pending.append(child)
            elif kind == stat.S_IFLNK and allow_symlinks:
                target = path.resolve()
                if os.path.isabs(os.readlink(path)) or not target.is_relative_to(root):
                    raise Phase0Refusal("symlink escapes mount source")
                if any(part.casefold() == ".git" or _host_data_name(part) for part in target.relative_to(root).parts):
                    raise Phase0Refusal("symlink targets protected data")
            elif kind != stat.S_IFREG or info.st_nlink != 1:
                raise Phase0Refusal("shared inode or special file in mount source")
            entries[path] = info
    except (OSError, RuntimeError) as exc:
        raise Phase0Refusal("mount source inspection failed") from exc
    return entries


def _json_bytes(payload: object) -> bytes:
    return json.dumps(payload, ensure_ascii=True, sort_keys=True, separators=(",", ":")).encode("ascii")


def _prepare_state_file(path: Path) -> None:
    """Provision a private file without opening an existing SQLite inode."""
    try:
        path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        if path.parent.resolve(strict=True) != path.parent:
            raise Phase0Refusal("state directory must be canonical")
        _require_protected(path.parent.stat())
        with _STATE_CREATE_LOCK:
            try:
                info = path.lstat()
            except FileNotFoundError:
                try:
                    os.close(os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600))
                except FileExistsError:
                    pass  # Another process initialized the same state file.
                info = path.lstat()
        if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1 or info.st_uid != os.geteuid() or info.st_mode & 0o077:
            raise Phase0Refusal("state file is outside launcher custody")
    except OSError as exc:
        raise Phase0Refusal("Phase 0 state file is unavailable") from exc


@contextmanager
def _state_database(path: Path) -> Iterator[sqlite3.Connection]:
    _prepare_state_file(path)
    try:
        with closing(sqlite3.connect(path)) as db, db:
            db.execute("PRAGMA synchronous = EXTRA")
            yield db
    except sqlite3.Error as exc:
        raise Phase0Refusal("Phase 0 state transaction failed") from exc


def _runtime_digest(root: Path) -> str:
    inventory = []
    for path, info in sorted(_tree_entries(root, protected=True).items()):
        value = None
        if stat.S_ISREG(info.st_mode):
            value = _file_digest(path)
        elif stat.S_ISLNK(info.st_mode):
            value = os.readlink(path)
        inventory.append((str(path.relative_to(root)), info.st_mode, value))
    return hashlib.sha256(_json_bytes(inventory)).hexdigest()


def _check_fields(value: object, *keys: str) -> dict:
    if not isinstance(value, dict) or value.keys() != set(keys):
        raise Phase0Refusal("invalid version tuple fields")
    return value


@dataclass(frozen=True, slots=True)
class ArtifactPin:
    realpath: str
    sha256: str

    def __post_init__(self) -> None:
        if not isinstance(self.realpath, str) or not Path(self.realpath).is_absolute() or "\x00" in self.realpath:
            raise Phase0Refusal("invalid pinned realpath")
        if not isinstance(self.sha256, str) or not _SHA256.fullmatch(self.sha256):
            raise Phase0Refusal("invalid SHA-256 pin")


@dataclass(frozen=True, slots=True)
class NamedArtifactPin(ArtifactPin):
    name: str

    def __post_init__(self) -> None:
        ArtifactPin.__post_init__(self)
        if not isinstance(self.name, str) or not self.name.strip() or "\x00" in self.name:
            raise Phase0Refusal("invalid artifact pin name")


@dataclass(frozen=True, slots=True)
class ExecutablePin(ArtifactPin):
    name: str
    version: str
    expected_sha256: str | None = None

    def __post_init__(self) -> None:
        ArtifactPin.__post_init__(self)
        if not isinstance(self.name, str) or not _TOOL_NAME.fullmatch(self.name):
            raise Phase0Refusal("unsupported executable pin")
        if not isinstance(self.version, str) or not self.version.strip() or "\x00" in self.version:
            raise Phase0Refusal("missing observed version")
        if (self.name == "docker-agent" or self.expected_sha256 is not None) and self.expected_sha256 != self.sha256:
            raise Phase0Refusal("missing or mismatched expected executable checksum")


def _require_execution_mode(execution_mode: str) -> None:
    if not isinstance(execution_mode, str) or execution_mode not in _EXECUTION_MODES:
        raise Phase0Refusal("unsupported execution mode")


def _require_official_binary_tools(variant: str, names: Collection[str]) -> None:
    if variant != "variant_b":
        raise Phase0Refusal("official_binary requires variant_b")
    if not _BASE_REQUIRED_TOOLS.issubset(names) or not all(
        isinstance(name, str) and _TOOL_NAME.fullmatch(name) for name in names
    ):
        raise Phase0Refusal("missing or unknown executable pin")
    pinned_names = set(names)
    if _OPTIONAL_TOOLS & pinned_names:
        raise Phase0Refusal("official_binary forbids optional Variant A tools")
    if not pinned_names - _BASE_REQUIRED_TOOLS:
        raise Phase0Refusal("official_binary requires at least one pinned agent executable")


def _require_variant_pins(
    variant: str,
    a2a_protocol_version: str,
    a2a_sdk_version: str | None,
    executables: Collection[str],
    artifacts: Collection[str],
    *,
    execution_mode: str,
) -> None:
    if variant not in ("variant_a", "variant_b"):
        raise Phase0Refusal("unsupported A2A variant")
    if "canon" not in artifacts:
        raise Phase0Refusal("missing Canon manifest pin")
    if not isinstance(a2a_protocol_version, str) or not a2a_protocol_version.strip() or "\x00" in a2a_protocol_version:
        raise Phase0Refusal("missing or invalid A2A protocol version pin")
    if variant == "variant_a" and "docker-agent" not in executables:
        raise Phase0Refusal("variant_a requires a docker-agent executable pin")
    if execution_mode == EXECUTION_MODE_GATEWAY and variant == "variant_b" and "a2a_sdk" not in artifacts:
        raise Phase0Refusal("variant_b requires an A2A SDK package pin")
    if "a2a_sdk" in artifacts:
        if not isinstance(a2a_sdk_version, str) or not a2a_sdk_version.strip() or "\x00" in a2a_sdk_version:
            raise Phase0Refusal("missing or invalid A2A SDK version pin")
    elif a2a_sdk_version is not None:
        raise Phase0Refusal("A2A SDK version requires a package pin")


@dataclass(frozen=True, slots=True)
class VersionTupleManifest:
    workbay_commit: str
    workbay_version: str
    variant: str
    a2a_protocol_version: str
    architecture: str
    kernel: str
    runtime: ArtifactPin
    executables: tuple[ExecutablePin, ...]
    artifacts: tuple[NamedArtifactPin, ...]
    a2a_sdk_version: str | None = None
    execution_mode: str = EXECUTION_MODE_GATEWAY

    def __post_init__(self) -> None:
        if not isinstance(self.workbay_commit, str) or not _OID.fullmatch(self.workbay_commit):
            raise Phase0Refusal("full WorkBay commit required")
        if any(
            not isinstance(field, str) or not field.strip()
            for field in (self.workbay_version, self.architecture, self.kernel)
        ):
            raise Phase0Refusal("missing version tuple identity")
        if (
            type(self.runtime) is not ArtifactPin
            or type(self.executables) is not tuple
            or not all(isinstance(pin, ExecutablePin) for pin in self.executables)
            or type(self.artifacts) is not tuple
            or not all(type(pin) is NamedArtifactPin for pin in self.artifacts)
        ):
            raise Phase0Refusal("invalid version tuple pins")
        _require_execution_mode(self.execution_mode)
        names = [pin.name for pin in self.executables]
        if self.execution_mode == EXECUTION_MODE_OFFICIAL_BINARY:
            _require_official_binary_tools(self.variant, names)
        elif not _REQUIRED_TOOLS <= set(names) <= _REQUIRED_TOOLS | _OPTIONAL_TOOLS:
            raise Phase0Refusal("missing or duplicate executable pin")
        if names != sorted(set(names)):
            raise Phase0Refusal("missing or duplicate executable pin")
        artifact_names = [pin.name for pin in self.artifacts]
        if artifact_names != sorted(set(artifact_names)) or len({pin.realpath for pin in self.artifacts}) != len(
            artifact_names
        ):
            raise Phase0Refusal("duplicate or unordered artifact pin")
        _require_variant_pins(
            self.variant,
            self.a2a_protocol_version,
            self.a2a_sdk_version,
            names,
            artifact_names,
            execution_mode=self.execution_mode,
        )

    def to_json(self) -> bytes:
        payload = asdict(self)
        if self.execution_mode == EXECUTION_MODE_GATEWAY:
            del payload["execution_mode"]
            return _json_bytes({"schema_version": _VERSION_TUPLE_SCHEMA, **payload})
        return _json_bytes({"schema_version": _VERSION_TUPLE_SCHEMA_BYOS, **payload})

    @property
    def sha256(self) -> str:
        return hashlib.sha256(self.to_json()).hexdigest()

    @classmethod
    def from_json(
        cls,
        serialized: bytes,
        *,
        allowed_execution_modes: Collection[str] = (EXECUTION_MODE_GATEWAY,),
    ) -> VersionTupleManifest:
        """Decode a canonical version tuple for a caller-approved execution mode."""
        if isinstance(allowed_execution_modes, (str, bytes)) or not isinstance(allowed_execution_modes, Collection):
            raise Phase0Refusal("unsupported execution mode")
        allowed = set()
        for mode in allowed_execution_modes:
            _require_execution_mode(mode)
            allowed.add(mode)
        if not allowed:
            raise Phase0Refusal("unsupported execution mode")

        try:
            payload = json.loads(serialized)
            fields = (
                "schema_version",
                "workbay_commit",
                "workbay_version",
                "variant",
                "a2a_protocol_version",
                "a2a_sdk_version",
                "architecture",
                "kernel",
                "runtime",
                "executables",
                "artifacts",
            )
            version = payload.get("schema_version") if isinstance(payload, dict) else None
            if type(version) is int and version == _VERSION_TUPLE_SCHEMA_BYOS:
                _check_fields(payload, *fields, "execution_mode")
                if payload["execution_mode"] != EXECUTION_MODE_OFFICIAL_BINARY:
                    raise Phase0Refusal("unsupported execution mode for version tuple schema")
            else:
                _check_fields(payload, *fields)
                if type(version) is not int or version != _VERSION_TUPLE_SCHEMA:
                    raise Phase0Refusal("invalid version tuple schema")
                payload["execution_mode"] = EXECUTION_MODE_GATEWAY
            if payload["execution_mode"] not in allowed:
                raise Phase0Refusal("execution mode not permitted by caller")
            del payload["schema_version"]
            payload["runtime"] = ArtifactPin(**_check_fields(payload["runtime"], "realpath", "sha256"))
            payload["executables"] = tuple(
                ExecutablePin(**_check_fields(pin, "name", "version", "realpath", "sha256", "expected_sha256"))
                for pin in payload["executables"]
            )
            payload["artifacts"] = tuple(
                NamedArtifactPin(**_check_fields(pin, "name", "realpath", "sha256")) for pin in payload["artifacts"]
            )
            manifest = cls(**payload)
        except (TypeError, UnicodeError, json.JSONDecodeError, RecursionError) as exc:
            raise Phase0Refusal("invalid version tuple") from exc
        if manifest.to_json() != serialized:
            raise Phase0Refusal("version tuple is outside the canonical schema")
        return manifest


def _readable_file(path: str | Path, *, executable: bool = False, allow_alias: bool = False) -> Path:
    realpath = _absolute_realpath(path, allow_alias=allow_alias)
    info = realpath.stat()
    _require_protected(info)
    if not stat.S_ISREG(info.st_mode) or (executable and not os.access(realpath, os.X_OK)):
        raise Phase0Refusal("required pinned executable or artifact is unavailable")
    return realpath


def _run_probe(argv: Sequence[str], env: Mapping[str, str]) -> bytes:
    try:
        result = subprocess.run(
            (*capability_drop_argv(), *argv),
            cwd="/",
            env=env,
            stdin=subprocess.DEVNULL,
            capture_output=True,
            close_fds=True,
            timeout=10,
            check=True,
        )
    except (OSError, subprocess.SubprocessError) as exc:
        raise Phase0Refusal("trusted probe failed") from exc
    if result.stderr:
        raise Phase0Refusal("trusted probe produced diagnostics")
    return result.stdout


def _probe_version(path: Path) -> str:
    try:
        return _run_probe((str(path), "--version"), _PROBE_ENV).decode("utf-8").removesuffix("\n")
    except UnicodeError as exc:
        raise Phase0Refusal("invalid observed version") from exc


def build_version_tuple(
    executables: Mapping[str, str | Path],
    *,
    workbay_commit: str,
    workbay_version: str,
    variant: str,
    a2a_protocol_version: str,
    runtime_usr: Path,
    artifacts: Mapping[str, str | Path],
    a2a_sdk_version: str | None = None,
    docker_agent_expected_sha256: str | None = None,
    execution_mode: str = EXECUTION_MODE_GATEWAY,
) -> VersionTupleManifest:
    """Measure a provisioned runtime and its tools before freezing the tuple.

    Supply the verified Canon release manifest as ``canon``. Variant B gateway
    tuples also require the SDK package as ``a2a_sdk``. Pin any launcher builds,
    CLI profiles, and other dependencies outside the staged /usr. Variant A
    requires the Docker Agent release checksum.
    """
    names = set(executables)
    _require_execution_mode(execution_mode)
    if execution_mode == EXECUTION_MODE_OFFICIAL_BINARY:
        _require_official_binary_tools(variant, names)
        if docker_agent_expected_sha256 is not None:
            raise Phase0Refusal("official_binary forbids a docker-agent checksum")
    elif not _REQUIRED_TOOLS <= names <= _REQUIRED_TOOLS | _OPTIONAL_TOOLS:
        raise Phase0Refusal("missing or unknown executable pin")
    if not isinstance(artifacts, Mapping):
        raise Phase0Refusal("named artifact pins are required")
    _require_variant_pins(
        variant, a2a_protocol_version, a2a_sdk_version, names, artifacts, execution_mode=execution_mode
    )
    if ("docker-agent" in names) != (docker_agent_expected_sha256 is not None):
        raise Phase0Refusal("docker-agent requires an independently sourced checksum")
    runtime = _mount_source(runtime_usr)
    runtime_pin = ArtifactPin(str(runtime), _runtime_digest(runtime))
    measured = {}
    for name in sorted(names):
        path = _readable_file(executables[name], executable=True, allow_alias=True)
        measured[name] = (path, _file_digest(path))
    if docker_agent_expected_sha256 is not None and measured["docker-agent"][1] != docker_agent_expected_sha256:
        raise Phase0Refusal("docker-agent release checksum mismatch")
    artifact_pins = []
    for name, source in sorted(artifacts.items()):
        path = _readable_file(source, allow_alias=True)
        artifact_pins.append(NamedArtifactPin(str(path), _file_digest(path), name))
    return VersionTupleManifest(
        workbay_commit=workbay_commit,
        workbay_version=workbay_version,
        variant=variant,
        a2a_protocol_version=a2a_protocol_version,
        a2a_sdk_version=a2a_sdk_version,
        architecture=platform.machine(),
        kernel=platform.release(),
        runtime=runtime_pin,
        executables=tuple(
            ExecutablePin(
                str(path),
                digest,
                name,
                _probe_version(path),
                expected_sha256=docker_agent_expected_sha256 if name == "docker-agent" else None,
            )
            for name, (path, digest) in measured.items()
        ),
        artifacts=tuple(artifact_pins),
        execution_mode=execution_mode,
    )


def verify_version_tuple(
    manifest: VersionTupleManifest,
    *,
    expected_workbay_commit: str,
    expected_workbay_version: str,
    negotiated_a2a_protocol_version: str,
    expected_execution_mode: str | None = None,
) -> str:
    """Check launcher-owned provenance and all pinned bytes before version probes.

    The expected WorkBay identity comes from trusted release provenance. The
    protocol version comes from the selected peers' negotiation.
    """
    if expected_execution_mode is not None:
        _require_execution_mode(expected_execution_mode)
        if manifest.execution_mode != expected_execution_mode:
            raise VersionTupleMismatch("execution_mode_mismatch")
    if manifest.workbay_commit != expected_workbay_commit:
        raise VersionTupleMismatch("workbay_commit_mismatch")
    if manifest.workbay_version != expected_workbay_version:
        raise VersionTupleMismatch("workbay_version_mismatch")
    if manifest.a2a_protocol_version != negotiated_a2a_protocol_version:
        raise VersionTupleMismatch("a2a_protocol_version_mismatch")
    if (manifest.architecture, manifest.kernel) != (platform.machine(), platform.release()):
        raise Phase0Refusal("version tuple host mismatch")
    runtime = _mount_source(manifest.runtime.realpath)
    if str(runtime) != manifest.runtime.realpath or _runtime_digest(runtime) != manifest.runtime.sha256:
        raise Phase0Refusal("runtime realpath or digest mismatch")
    paths = {}
    for pin in (*manifest.executables, *manifest.artifacts):
        path = _readable_file(pin.realpath, executable=isinstance(pin, ExecutablePin))
        if str(path) != pin.realpath or _file_digest(path) != pin.sha256:
            raise Phase0Refusal("pinned artifact realpath or digest mismatch")
        paths[pin.realpath] = path
    for pin in manifest.executables:
        if _probe_version(paths[pin.realpath]) != pin.version:
            raise Phase0Refusal(f"{pin.name} version mismatch")
    return manifest.sha256


def _safe_git_config(git: Path, config: Path, hooks: Path) -> None:
    raw = _run_probe((str(git), "config", "--file", str(config), "--no-includes", "--null", "--list"), _GIT_ENV)
    values: dict[bytes, list[bytes]] = {}
    for record in raw.rstrip(b"\0").split(b"\0"):
        key, _, value = record.partition(b"\n")
        values.setdefault(key, []).append(value)
        if (
            key.startswith((b"include.", b"includeif.", b"filter.", b"diff.", b"credential.", b"http.", b"url."))
            or key in {b"extensions.worktreeconfig", b"extensions.partialclone", b"core.worktree", b"core.sshcommand"}
            or (key.startswith(b"remote.") and key.endswith(b".promisor"))
        ):
            raise Phase0Refusal("unsafe local Git configuration")
        if key.startswith(b"remote.") and key.endswith((b".url", b".pushurl")):
            try:
                url = urlsplit(value.decode("utf-8"))
            except (UnicodeError, ValueError) as exc:
                raise Phase0Refusal("invalid Git remote URL") from exc
            if url.username is not None or url.query or url.fragment:
                raise Phase0Refusal("Git remote URL may expose credentials")
    if values.get(b"core.bare", [b"false"]) != [b"false"]:
        raise Phase0Refusal("writer requires a non-bare Git configuration")
    if values.get(b"core.hookspath") != [os.fsencode(hooks)] or values.get(b"core.fsmonitor") != [b"false"]:
        raise Phase0Refusal("Git hooks and fsmonitor must be disabled")


def validate_standalone_clone(checkout: Path, *, git: str | Path, disabled_hooks: Path, patch_text: str = "") -> Path:
    """Verify launcher-owned Git metadata and classify a trusted export diff.

    The remote-exec classifier's static rules apply here. Dynamic hook reach
    requires probing an interpreter from the checkout, while this clone's hooks
    are disabled. Call under launcher custody on a quiescent checkout.
    """
    root = _mount_source(checkout)
    metadata = _absolute_realpath(root / ".git")
    hooks = _absolute_realpath(disabled_hooks)
    _require_directory(hooks)
    _require_protected(hooks.stat())
    if hooks.is_relative_to(root) or any(hooks.iterdir()):
        raise Phase0Refusal("hooks path must be protected, external, and empty")
    _tree_entries(metadata, protected=True, allow_symlinks=False)
    for marker in (
        "commondir",
        "gitdir",
        "worktrees",
        "config.worktree",
        "objects/info/alternates",
        "objects/info/http-alternates",
        "info/grafts",
    ):
        if (metadata / marker).exists():
            raise Phase0Refusal("shared Git metadata or object store")
    _require_directory(metadata / "objects")
    replacement_dir = metadata / "refs" / "replace"
    if replacement_dir.exists() and (not replacement_dir.is_dir() or any(replacement_dir.iterdir())):
        raise Phase0Refusal("replacement Git refs are forbidden")
    git_path = _readable_file(git, executable=True)
    _safe_git_config(git_path, metadata / "config", hooks)
    if _run_probe(
        (str(git_path), f"--git-dir={metadata}", "for-each-ref", "--format=%(refname)", "refs/replace"), _GIT_ENV
    ):
        raise Phase0Refusal("replacement Git refs are forbidden")
    if not isinstance(patch_text, str) or patch_touches_git_control_paths(patch_text):
        raise Phase0Refusal("Git control path mutation")
    return metadata


def verify_snapshot_tree(snapshot: Path, tree_oid: str) -> None:
    """Recompute the Git tree from the exact files mounted for a reviewer."""
    if not isinstance(tree_oid, str) or not _OID.fullmatch(tree_oid):
        raise Phase0Refusal("review snapshot requires a full tree OID")
    root = _mount_source(snapshot)
    entries = _tree_entries(root, protected=True)
    algorithm = "sha1" if len(tree_oid) == 40 else "sha256"
    trees: dict[Path, list[tuple[bytes, bytes]]] = {root: []}

    def object_hash(kind: str, size: int):
        digest = hashlib.new(algorithm, usedforsecurity=False)
        digest.update(f"{kind} {size}\0".encode("ascii"))
        return digest

    def hash_bytes(kind: str, value: bytes) -> bytes:
        digest = object_hash(kind, len(value))
        digest.update(value)
        return digest.digest()

    for path, info in sorted(entries.items(), key=lambda entry: len(entry[0].parts), reverse=True):
        name = os.fsencode(path.name)
        if stat.S_ISDIR(info.st_mode):
            contents = b"".join(record for _, record in sorted(trees.pop(path, [])))
            oid = hash_bytes("tree", contents)
            mode, sort_name = b"40000", name + b"/"
        elif stat.S_ISLNK(info.st_mode):
            oid = hash_bytes("blob", os.fsencode(os.readlink(path)))
            mode, sort_name = b"120000", name
        else:
            with path.open("rb") as file:
                digest = hashlib.file_digest(file, lambda: object_hash("blob", info.st_size))
            oid = digest.digest()
            mode, sort_name = (b"100755" if info.st_mode & stat.S_IXUSR else b"100644"), name
        if path != root:
            trees.setdefault(path.parent, []).append((sort_name, mode + b" " + name + b"\0" + oid))
    if oid.hex() != tree_oid:
        raise Phase0Refusal("review snapshot tree mismatch")


def _workspace_mount_args(
    work: Path, *, role: str, git: str, disabled_hooks: Path | None, tree_oid: str | None
) -> tuple[str, ...]:
    if role == "writer":
        if disabled_hooks is None:
            raise Phase0Refusal("writer requires disabled Git hooks")
        metadata = validate_standalone_clone(work, git=git, disabled_hooks=disabled_hooks)
        _tree_entries(work, protected=False, skip_root_git=True)
        return ("--bind", str(work), "/workspace", "--ro-bind", str(metadata), "/workspace/.git")
    if tree_oid is None:
        raise Phase0Refusal("reviewer requires the admitted tree OID")
    verify_snapshot_tree(work, tree_oid)
    return ("--ro-bind", str(work), "/workspace")


def build_bwrap_argv(
    manifest: VersionTupleManifest,
    *,
    expected_workbay_commit: str,
    expected_workbay_version: str,
    negotiated_a2a_protocol_version: str,
    role: str,
    workspace: Path,
    gateway_socket: Path,
    executable: str,
    args: Sequence[str] = (),
    disabled_hooks: Path | None = None,
    tree_oid: str | None = None,
    mcp_allowlist: Sequence[str] = (),
) -> tuple[str, ...]:
    """Build a sandbox command from a trusted profile under the slot's custody.

    The runtime is a staged /usr tree. CLI arguments come from the launcher
    profile, which disables auto-updates and configures any local egress shim.
    The process runner supplies the host identity and cgroup described above.
    """
    if manifest.execution_mode != EXECUTION_MODE_GATEWAY:
        raise Phase0Refusal("gateway sandbox requires an a2a_egress_gateway version tuple")
    if role not in {"writer", "reviewer", "astra-reviewer", "lint"} or mcp_allowlist:
        raise Phase0Refusal("unsupported sandbox role or nonempty MCP allowlist")
    if executable not in {"codex", "claude", "agy", "docker-agent"} or (
        executable == "docker-agent" and (manifest.variant != "variant_a" or role in {"astra-reviewer", "lint"})
    ):
        raise Phase0Refusal("executable is outside the child role's allowlist")
    verify_version_tuple(
        manifest,
        expected_workbay_commit=expected_workbay_commit,
        expected_workbay_version=expected_workbay_version,
        negotiated_a2a_protocol_version=negotiated_a2a_protocol_version,
        expected_execution_mode=EXECUTION_MODE_GATEWAY,
    )
    binaries = {pin.name: pin.realpath for pin in manifest.executables}
    if executable not in binaries:
        raise Phase0Refusal("child lacks a version tuple pin")
    runtime = Path(manifest.runtime.realpath)
    child = Path(binaries[executable])
    if not child.is_relative_to(runtime):
        raise Phase0Refusal("child executable is outside the pinned runtime")
    work = _mount_source(workspace)
    gateway = _mount_source(gateway_socket)
    if (
        work.is_relative_to(runtime)
        or runtime.is_relative_to(work)
        or any(gateway.is_relative_to(root) for root in (work, runtime))
    ):
        raise Phase0Refusal("sandbox mount sources overlap")
    if not stat.S_ISSOCK(gateway.lstat().st_mode):
        raise Phase0Refusal("gateway source is not a Unix socket")
    work_mounts = _workspace_mount_args(
        work, role=role, git=binaries["git"], disabled_hooks=disabled_hooks, tree_oid=tree_oid
    )

    environment = tuple(word for key, value in _SANDBOX_ENV.items() for word in ("--setenv", key, value))
    return (
        binaries["bwrap"],
        "--unshare-all",
        "--unshare-user",
        "--unshare-cgroup",
        "--disable-userns",
        "--die-with-parent",
        "--new-session",
        "--cap-drop",
        "ALL",
        "--clearenv",
        *environment,
        "--ro-bind",
        str(runtime),
        "/usr",
        "--symlink",
        "usr/bin",
        "/bin",
        "--symlink",
        "usr/lib",
        "/lib",
        "--symlink",
        "usr/lib64",
        "/lib64",
        "--proc",
        "/proc",
        "--dev",
        "/dev",
        "--perms",
        "0700",
        "--tmpfs",
        "/home/workbay",
        "--perms",
        "0700",
        "--tmpfs",
        "/tmp",
        *work_mounts,
        "--ro-bind",
        str(gateway),
        SANDBOX_GATEWAY_SOCKET,
        "--remount-ro",
        "/",
        "--chdir",
        "/workspace",
        "--",
        f"/usr/{child.relative_to(runtime).as_posix()}",
        *args,
    )


@dataclass(frozen=True, slots=True)
class OfficialBinaryMount:
    source: Path
    target: str
    read_only: bool = True

    def __post_init__(self) -> None:
        if not isinstance(self.source, Path) or not self.source.is_absolute() or "\x00" in str(self.source):
            raise Phase0Refusal("auth mount source must be an absolute Path")
        if not isinstance(self.target, str) or "\x00" in self.target:
            raise Phase0Refusal("invalid auth mount target")
        target = PurePosixPath(self.target)
        home = PurePosixPath("/home/workbay")
        if (
            target.as_posix() != self.target
            or not target.is_relative_to(home)
            or target == home
            or "." in target.parts
            or ".." in target.parts
        ):
            raise Phase0Refusal("auth mount target must be canonical and strictly under /home/workbay")
        if type(self.read_only) is not bool:
            raise Phase0Refusal("auth mount read_only must be a bool")


def _require_disjoint_sources(source: Path, others: Sequence[Path]) -> None:
    if any(source.is_relative_to(other) or other.is_relative_to(source) for other in others):
        raise Phase0Refusal("sandbox mount sources overlap")


def _reject_official_binary_host_data(path: Path) -> None:
    if any(part.casefold() in {".git", ".ssh"} or _host_data_name(part) for part in path.parts):
        raise Phase0Refusal("mount source is inside protected data")


def _verify_official_binary_mount(
    source: Path, others: Sequence[Path], *, read_only: bool, allow_directory: bool
) -> None:
    _reject_official_binary_host_data(source)
    _require_disjoint_sources(source, others)
    try:
        info = source.lstat()
    except OSError as exc:
        raise Phase0Refusal("mount source inspection failed") from exc
    if allow_directory and stat.S_ISDIR(info.st_mode):
        entries = _tree_entries(source, protected=read_only, allow_symlinks=False)
        if any(entry.name.casefold() == ".ssh" for entry in entries):
            raise Phase0Refusal("SSH data in auth mount source")
    elif not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
        raise Phase0Refusal("shared inode or special file in mount source")
    elif read_only:
        _require_protected(info)


def _official_binary_auth_args(auth_mounts: Sequence[OfficialBinaryMount], sources: Sequence[Path]) -> tuple[str, ...]:
    if not isinstance(auth_mounts, Sequence) or isinstance(auth_mounts, (str, bytes)):
        raise Phase0Refusal("auth mounts must be a sequence of OfficialBinaryMount")
    mounts = tuple(auth_mounts)
    if not all(isinstance(mount, OfficialBinaryMount) for mount in mounts):
        raise Phase0Refusal("auth mounts must be a sequence of OfficialBinaryMount")
    seen_sources = list(sources)
    targets: list[PurePosixPath] = []
    argv: list[str] = []
    for mount in sorted(mounts, key=lambda mount: mount.target):
        target = PurePosixPath(mount.target)
        if any(target.is_relative_to(other) or other.is_relative_to(target) for other in targets):
            raise Phase0Refusal("auth mount targets overlap")
        source = _mount_source(mount.source)
        _verify_official_binary_mount(source, seen_sources, read_only=mount.read_only, allow_directory=True)
        seen_sources.append(source)
        targets.append(target)
        argv.extend(("--ro-bind" if mount.read_only else "--bind", str(source), mount.target))
    return tuple(argv)


def _official_binary_environment(env_vars: Mapping[str, str] | None, *, has_ca_certs: bool) -> tuple[str, ...]:
    environment = dict(_SANDBOX_BASE_ENV)
    if has_ca_certs:
        environment.update(_SANDBOX_TLS_ENV)
    if env_vars is not None:
        if not isinstance(env_vars, Mapping):
            raise Phase0Refusal("official_binary environment must be a mapping")
        for key, value in env_vars.items():
            if (
                not isinstance(key, str)
                or not _ENV_NAME.fullmatch(key)
                or key in _RESERVED_OFFICIAL_BINARY_ENV
                or key.startswith(("LD_", "PYTHON", "GIT_", "PERL5", "RUBY"))
                or key.endswith("_API_KEY")
                or key not in OFFICIAL_BINARY_ALLOWED_ENV_VARS
            ):
                raise Phase0Refusal("unsupported official_binary environment variable")
            if not isinstance(value, str) or any(char in value for char in "\x00\r\n"):
                raise Phase0Refusal("invalid official_binary environment value")
            if key.startswith("XDG_"):
                path = PurePosixPath(value)
                if (
                    path.as_posix() != value
                    or ".." in path.parts
                    or not any(root in path.parents for root in _OFFICIAL_BINARY_XDG_ROOTS)
                ):
                    raise Phase0Refusal(
                        "official_binary XDG path must be canonical and strictly under /home/workbay or /tmp"
                    )
            environment[key] = value
    return tuple(word for key, value in sorted(environment.items()) for word in ("--setenv", key, value))


def build_official_binary_bwrap_argv(
    manifest: VersionTupleManifest,
    *,
    expected_workbay_commit: str,
    expected_workbay_version: str,
    negotiated_a2a_protocol_version: str,
    role: str,
    workspace: Path,
    executable: str,
    args: Sequence[str] = (),
    disabled_hooks: Path | None = None,
    tree_oid: str | None = None,
    auth_mounts: Sequence[OfficialBinaryMount] = (),
    env_vars: Mapping[str, str] | None = None,
    ca_certs_path: Path | None = None,
    resolv_conf_path: Path | None = None,
    mcp_allowlist: Sequence[str] = (),
) -> tuple[str, ...]:
    """Build a Variant B sandbox for an operator-pinned CLI under slot custody.

    Native auth uses explicit mounts under a private home. The CLI shares the
    launcher's network namespace for direct vendor HTTPS. The process runner
    still supplies the host identity and cgroup described above.
    """
    if manifest.variant != "variant_b":
        raise Phase0Refusal("official_binary requires variant_b")
    if role not in ("writer", "reviewer", "astra-reviewer", "lint") or mcp_allowlist:
        raise Phase0Refusal("unsupported sandbox role or nonempty MCP allowlist")
    binaries = {pin.name: pin.realpath for pin in manifest.executables}
    if (
        not isinstance(executable, str)
        or not _TOOL_NAME.fullmatch(executable)
        or executable in _BASE_REQUIRED_TOOLS | _OPTIONAL_TOOLS
        or executable not in binaries
    ):
        raise Phase0Refusal("official_binary requires a pinned agent executable")
    if not isinstance(args, Sequence) or isinstance(args, (str, bytes)):
        raise Phase0Refusal("official_binary arguments must be a sequence of strings")
    child_args = tuple(args)
    if any(not isinstance(arg, str) or "\x00" in arg for arg in child_args):
        raise Phase0Refusal("invalid official_binary argument")
    runtime = Path(manifest.runtime.realpath)
    child = Path(binaries[executable])
    if not child.is_relative_to(runtime):
        raise Phase0Refusal("child executable is outside the pinned runtime")
    verify_version_tuple(
        manifest,
        expected_workbay_commit=expected_workbay_commit,
        expected_workbay_version=expected_workbay_version,
        negotiated_a2a_protocol_version=negotiated_a2a_protocol_version,
    )
    work = _mount_source(workspace)
    _require_disjoint_sources(work, (runtime,))
    work_mounts = _workspace_mount_args(
        work, role=role, git=binaries["git"], disabled_hooks=disabled_hooks, tree_oid=tree_oid
    )

    sources = [work, runtime]
    etc_mounts: list[str] = []
    for path, target in ((ca_certs_path, _SANDBOX_CA_CERTS), (resolv_conf_path, "/etc/resolv.conf")):
        if path is None:
            continue
        try:
            source = _readable_file(path, allow_alias=True)
        except (OSError, TypeError) as exc:
            raise Phase0Refusal("sandbox configuration file is unavailable") from exc
        _reject_official_binary_host_data(Path(path))
        _verify_official_binary_mount(source, sources, read_only=True, allow_directory=False)
        sources.append(source)
        etc_mounts.extend(("--ro-bind", str(source), target))

    auth_mount_args = _official_binary_auth_args(auth_mounts, sources)
    environment = _official_binary_environment(env_vars, has_ca_certs=ca_certs_path is not None)
    argv = (
        binaries["bwrap"],
        "--unshare-user",
        "--unshare-ipc",
        "--unshare-pid",
        "--unshare-uts",
        "--unshare-cgroup",
        "--disable-userns",
        "--die-with-parent",
        "--new-session",
        "--cap-drop",
        "ALL",
        "--clearenv",
        *environment,
        "--ro-bind",
        str(runtime),
        "/usr",
        "--symlink",
        "usr/bin",
        "/bin",
        "--symlink",
        "usr/lib",
        "/lib",
        "--symlink",
        "usr/lib64",
        "/lib64",
        "--proc",
        "/proc",
        "--dev",
        "/dev",
        "--perms",
        "0700",
        "--tmpfs",
        "/home/workbay",
        "--perms",
        "0700",
        "--tmpfs",
        "/tmp",
        *etc_mounts,
        *work_mounts,
        *auth_mount_args,
        "--remount-ro",
        "/",
        "--chdir",
        "/workspace",
        "--",
        f"/usr/{child.relative_to(runtime).as_posix()}",
        *child_args,
    )
    if not {"--unshare-all", "--unshare-net", SANDBOX_GATEWAY_SOCKET, "WORKBAY_GATEWAY_SOCKET"}.isdisjoint(argv):
        raise Phase0Refusal("official_binary argv contains a reserved sandbox token")
    return argv


@dataclass(frozen=True, slots=True)
class SlotUIDs:
    slot: int
    writer_uid: int
    reviewer_uid: int
    a2a_uid: int
    launcher_uid: int = LAUNCHER_UID
    gateway_uid: int = GATEWAY_UID


def slot_uids(slot: int) -> SlotUIDs:
    if type(slot) is not int or not 0 <= slot < SLOT_COUNT:
        raise Phase0Refusal("slot outside Phase 0 UID range")
    writer = 62100 + 3 * slot
    return SlotUIDs(slot, writer, writer + 1, writer + 2)


@dataclass(frozen=True, slots=True)
class LauncherIdentity:
    """Host credentials and cgroup v2 path of the process acting as the launcher."""

    euid: int
    egid: int
    cgroup: str

    @classmethod
    def current(cls) -> LauncherIdentity:
        try:
            lines = _PROC_CGROUP.read_text(encoding="utf-8").splitlines()
        except OSError:
            lines = []
        unified = [line[3:] for line in lines if line.startswith("0::")]
        return cls(os.geteuid(), os.getegid(), unified[0] if len(unified) == 1 else "")


@dataclass(frozen=True, slots=True)
class SlotHostIdentity:
    """Host credentials observed for one live sandbox process in a leased slot."""

    slot: int
    euid: int | None
    egid: int | None
    role: str = "writer"


class SlotUIDProofRefusal(Phase0Refusal):
    """Row 3 could not prove launcher and slot identity separation."""

    def __init__(self, diagnostics: tuple[str, ...]) -> None:
        super().__init__(", ".join(diagnostics))
        self.diagnostics = diagnostics
        self.kind = diagnostics[0]


@dataclass(frozen=True, slots=True)
class SlotUIDProof:
    launcher: LauncherIdentity
    lanes: tuple[SlotHostIdentity, ...]
    diagnostics: tuple[str, ...]

    @property
    def passed(self) -> bool:
        return not self.diagnostics

    def require(self) -> SlotUIDProof:
        if self.diagnostics:
            raise SlotUIDProofRefusal(self.diagnostics)
        return self


def _slot_host_uid(slot: object, role: object) -> int | None:
    if type(slot) is not int or not 0 <= slot < SLOT_COUNT:
        return None
    uids = slot_uids(slot)
    return {"writer": uids.writer_uid, "reviewer": uids.reviewer_uid, "a2a": uids.a2a_uid}.get(
        role if isinstance(role, str) else ""
    )


def _in_workbay_slice(cgroup: object) -> bool:
    if not isinstance(cgroup, str):
        return False
    parts = cgroup.split("/")
    units = parts[2:]
    # A service or scope below the slice, never the slice itself or a relative path.
    return parts[:2] == ["", WORKBAY_SLICE] and bool(units) and not {"", ".", ".."} & set(units)


def verify_slot_uid_proof(launcher: LauncherIdentity, lanes: Sequence[SlotHostIdentity]) -> SlotUIDProof:
    """Check Row 3's observed host credentials against the provisioned identities.

    The launcher must run as UID and GID 62000 in a unit under workbay.slice,
    and each lane as its slot lease's UID and private GID (62100+3*s for a
    writer). An operator shell such as UID 1002 yields typed diagnostics, never
    a pass. Canon v0.31.1 [SECD-05] Fail-safe defaults (Security Engineering);
    [AGT-10] Degrade loudly (The Art of UNIX Programming, ch. 1).
    """
    lanes = tuple(lanes)
    diagnostics = []
    if not (type(launcher.euid) is type(launcher.egid) is int and launcher.euid == launcher.egid == LAUNCHER_UID):
        diagnostics.append("launcher_uid_mismatch")
    if not _in_workbay_slice(launcher.cgroup):
        diagnostics.append("launcher_outside_workbay_slice")
    expected = [_slot_host_uid(lane.slot, lane.role) for lane in lanes]
    observed = [(lane.euid, lane.egid) for lane in lanes]
    if (
        len(lanes) < 2
        or None in expected
        or len(set(expected)) != len(expected)
        or any(type(euid) is not int or type(egid) is not int for euid, egid in observed)
        or observed != [(uid, uid) for uid in expected]
    ):
        diagnostics.append("slot_uid_not_isolated")
    return SlotUIDProof(launcher, lanes, tuple(diagnostics))


def slot_identity_drop_argv(slot: int, role: str = "writer") -> tuple[str, ...]:
    """Prefix a launcher-started command so it executes as the slot's host UID.

    Start the prefixed command through spawn_slot_transition, the only child
    that receives the launcher's CAP_SETUID, CAP_SETGID and CAP_SETPCAP.
    setpriv uses the private GID, clears supplementary groups and drops every
    inheritable, ambient and bounding capability before exec, as the
    production runner does.
    """
    uid = _slot_host_uid(slot, role)
    if uid is None:
        raise Phase0Refusal("slot or role outside Phase 0 UID range")
    return setpriv_drop_argv(uid)


def setpriv_drop_argv(uid: int | None = None) -> tuple[str, ...]:
    """Build the setpriv prefix that drops CAPABILITY_DROP_FLAGS before exec.

    With uid, the child also enters that host UID as its private primary GID
    and clears supplementary groups, as the production runner does. This is
    the only builder of a capability-drop prefix.
    """
    if uid is None:
        return (_SETPRIV, *CAPABILITY_DROP_FLAGS, "--")
    if type(uid) is not int or uid < 0:
        raise Phase0Refusal("setpriv identity must be a host UID")
    return (_SETPRIV, "--reuid", str(uid), "--regid", str(uid), "--clear-groups", *CAPABILITY_DROP_FLAGS, "--")


def drops_every_capability(argv: Sequence[str]) -> bool:
    """Report whether argv is a setpriv prefix that ends in the canonical capability drop."""
    prefix = tuple(argv)
    tail = (*CAPABILITY_DROP_FLAGS, "--")
    return len(prefix) > len(tail) and prefix[0] == _SETPRIV and prefix[-len(tail) :] == tail


class _CapabilityHeader(ctypes.Structure):
    _fields_ = (("version", ctypes.c_uint32), ("pid", ctypes.c_int))


class _CapabilityData(ctypes.Structure):
    _fields_ = (("effective", ctypes.c_uint32), ("permitted", ctypes.c_uint32), ("inheritable", ctypes.c_uint32))


def _inherited_capabilities() -> tuple[int, int]:
    """Return the calling thread's inheritable and ambient sets, which exec can pass to a child."""
    try:
        status = _THREAD_STATUS.read_text(encoding="ascii")
    except OSError as exc:
        if sys.platform != "linux":
            return 0, 0
        raise Phase0Refusal("thread capability state is unavailable") from exc
    fields = dict(line.split(":", 1) for line in status.splitlines() if ":" in line)
    try:
        return int(fields["CapInh"], 16), int(fields["CapAmb"], 16)
    except (KeyError, ValueError) as exc:
        raise Phase0Refusal("thread capability state is unavailable") from exc


def _set_thread_capabilities(*, carry: bool) -> None:
    """Make the calling thread's inheritable and ambient sets the held transition capabilities, or empty."""
    if sys.platform != "linux":
        return
    libc = ctypes.CDLL(None, use_errno=True)
    libc.prctl.argtypes = (ctypes.c_int, ctypes.c_ulong, ctypes.c_ulong, ctypes.c_ulong, ctypes.c_ulong)
    header = _CapabilityHeader(_LINUX_CAPABILITY_VERSION_3, 0)
    data = (_CapabilityData * 2)()
    if libc.capget(ctypes.byref(header), data) != 0:
        raise Phase0Refusal(f"thread capabilities are unavailable: {os.strerror(ctypes.get_errno())}")
    held = [cap for cap in _TRANSITION_CAPABILITIES if carry and data[0].permitted >> cap & 1]
    data[0].inheritable = sum(1 << cap for cap in held)
    data[1].inheritable = 0
    if (
        libc.prctl(_PR_CAP_AMBIENT, _PR_CAP_AMBIENT_CLEAR_ALL, 0, 0, 0) != 0
        or libc.capset(ctypes.byref(header), data) != 0
        or any(libc.prctl(_PR_CAP_AMBIENT, _PR_CAP_AMBIENT_RAISE, cap, 0, 0) != 0 for cap in held)
    ):
        raise Phase0Refusal(f"thread capabilities could not be set: {os.strerror(ctypes.get_errno())}")


def drop_inherited_capabilities() -> None:
    """Stop exec from passing the launcher's capabilities to any child.

    workbay-a2a-launcher.service raises CAP_SETUID, CAP_SETGID and CAP_SETPCAP
    into the ambient set, which exec hands to every child. This clears the
    calling thread's inheritable and ambient sets and keeps its permitted set
    for spawn_slot_transition. Capability sets belong to each thread, and a new
    thread copies its creator's, so call this before starting any thread or child.
    """
    _set_thread_capabilities(carry=False)
    if any(_inherited_capabilities()):
        raise Phase0Refusal("launcher capabilities remain inheritable")


def spawn_slot_transition(spawn: Callable[[], _T]) -> _T:
    """Call spawn on a short-lived thread whose children inherit the transition capabilities.

    spawn must start one program: slot_identity_drop_argv's setpriv, or a
    supervisor that runs no other program before exec'ing it. The calling
    thread keeps its cleared sets. A capability the launcher does not hold is
    not raised, so outside the launcher service setpriv fails closed.
    """
    started: list[_T] = []
    failed: list[BaseException] = []

    def carry() -> None:
        try:
            _set_thread_capabilities(carry=True)
            started.append(spawn())
        except BaseException as exc:
            failed.append(exc)

    thread = Thread(target=carry, name="workbay-slot-transition")
    thread.start()
    thread.join()
    if failed:
        raise failed[0]
    return started[0]


def capability_drop_argv() -> tuple[str, ...]:
    """Prefix a command so it starts without the calling thread's inheritable capabilities.

    Empty outside the launcher service or after drop_inherited_capabilities,
    when exec has nothing to pass on. Otherwise setpriv drops them using the
    launcher unit's CAP_SETPCAP.
    """
    return setpriv_drop_argv() if any(_inherited_capabilities()) else ()


def _unit_path(value: object) -> str:
    text = os.fspath(value) if isinstance(value, (str, Path)) else None
    if text is None or not _UNIT_PATH.fullmatch(text) or os.path.normpath(text) != text:
        raise Phase0Refusal("systemd unit paths must be absolute, canonical and unquoted-safe")
    return text


def _unit_argument(value: object) -> str:
    if not isinstance(value, str) or not _UNIT_TEXT.fullmatch(value) or value == ";":
        raise Phase0Refusal("systemd unit arguments must be printable text")
    escaped = value.replace("\\", "\\\\").replace('"', '\\"').replace("%", "%%").replace("$", "$$")
    return f'"{escaped}"'


def render_launcher_systemd_unit(
    exec_start: Sequence[str],
    *,
    service_type: str = "exec",
    read_write_paths: Sequence[str | Path] = (),
) -> str:
    """Render workbay-a2a-launcher.service deterministically for the given command.

    Install the result as /etc/systemd/system/workbay-a2a-launcher.service,
    owned by root with mode 0644. The service runs as the reserved launcher
    account in workbay.slice, the 8 GiB bulkhead from
    scripts/provision_a2a_phase0_host.sh. Delegate=yes gives it the attempt
    cgroup subtree. ProtectSystem=strict leaves host files read-only except
    read_write_paths, which must already exist outside the private /tmp and
    /var/tmp.

    CapabilityBoundingSet= limits the unit to CAP_SETUID, CAP_SETGID and
    CAP_SETPCAP, which slot_identity_drop_argv needs to enter slot UIDs
    62100+3*s. A non-root service holds capabilities only through
    AmbientCapabilities=, and exec passes the ambient set to every child. The
    launcher process must therefore confine them. drop_inherited_capabilities
    clears them before the launcher starts any child, and spawn_slot_transition
    carries them only into the setpriv transition. _run_probe prefixes
    capability_drop_argv while they remain inheritable. NoNewPrivileges=yes
    stops every descendant from gaining privilege through setuid or file
    capability binaries. SecureBits=noroot noroot-locked stops UID 0 from
    regaining capabilities on exec. The transition needs neither. setpriv
    calls setresuid with the capabilities it inherits.

    The unit omits ProtectKernelTunables=yes. Its read-only and inaccessible
    mounts over /proc are locked inside each sandbox's user namespace, and the
    kernel then refuses the fresh procfs that build_bwrap_argv mounts. If the
    launcher process itself calls setuid(0), it can write root-owned tunables.
    """
    if service_type not in _UNIT_TYPES:
        raise Phase0Refusal("launcher unit type must be exec or oneshot")
    if isinstance(exec_start, str) or not exec_start:
        raise Phase0Refusal("launcher unit requires an argv")
    executable, *arguments = exec_start
    command = " ".join((_unit_path(executable), *map(_unit_argument, arguments)))
    writable = sorted({_unit_path(path) for path in read_write_paths})
    if any(Path(path).is_relative_to(private) for path in writable for private in _PRIVATE_TMP):
        raise Phase0Refusal("PrivateTmp=yes hides writable paths under /tmp and /var/tmp")
    lines = [
        "# Rendered by a2a_phase0_launcher.render_launcher_systemd_unit. Do not edit.",
        f"# Install as /etc/systemd/system/{LAUNCHER_SERVICE} (root:root, mode 0644).",
        "[Unit]",
        "Description=WorkBay A2A Phase 0 launcher",
        "",
        "[Service]",
        f"Type={service_type}",
        f"Slice={WORKBAY_SLICE}",
        f"User={LAUNCHER_ACCOUNT}",
        f"Group={LAUNCHER_ACCOUNT}",
        "Delegate=yes",
        "UMask=0022",
        f"AmbientCapabilities={_LAUNCHER_CAPABILITIES}",
        f"CapabilityBoundingSet={_LAUNCHER_CAPABILITIES}",
        "NoNewPrivileges=yes",
        "SecureBits=noroot noroot-locked",
        "ProtectSystem=strict",
        "ProtectHome=read-only",
        "ProtectKernelModules=yes",
        "PrivateDevices=yes",
        "PrivateTmp=yes",
        "RestrictSUIDSGID=yes",
        *(f"ReadWritePaths={path}" for path in writable),
        "WorkingDirectory=/",
        'Environment="LC_ALL=C" "PATH=/usr/bin:/bin"',
        f"ExecStart={command}",
    ]
    if service_type == "exec":
        lines += ["", "[Install]", "WantedBy=multi-user.target"]
    return "\n".join(lines) + "\n"


def _occupied_on_host(identity: int) -> bool:
    for lookup in (pwd.getpwuid, grp.getgrgid):
        try:
            lookup(identity)
        except KeyError:
            continue
        return True
    return any(account.pw_gid == identity for account in pwd.getpwall())


@dataclass(frozen=True, slots=True)
class SlotLease:
    uids: SlotUIDs
    attempt_id: str
    cgroup_identity: tuple[int, int]
    workspace_mount_id: int
    version_tuple_sha256: str
    # Session metadata also uses this dataclass as a resource description.
    # Custody operations must compare the allocation's generation and token.
    generation: int = field(default=1, compare=False)
    lease_token: str = field(default="", compare=False, repr=False)

    def same_custody(self, other: SlotLease) -> bool:
        return (
            self == other
            and type(other.generation) is int
            and self.generation == other.generation
            and self.lease_token == other.lease_token
        )


@dataclass(frozen=True, slots=True)
class CgroupObservation:
    identity: tuple[int, int]
    events: str

    def require_empty(self) -> None:
        if not isinstance(self.events, str):
            raise Phase0Refusal("cgroup.events is unavailable")
        populated = [fields for line in self.events.splitlines() if (fields := line.split())[:1] == ["populated"]]
        if populated != [["populated", "0"]]:
            raise Phase0Refusal("cgroup.events does not prove populated 0")


@dataclass(frozen=True, slots=True)
class MountObservation:
    mount_id: int
    read_only: bool
    writable_views_removed: bool


@dataclass(frozen=True, slots=True)
class CgroupFenceReceipt:
    lease: SlotLease
    cgroup: CgroupObservation
    workspace: MountObservation
    issued_nonce: InitVar[str | None] = None
    nonce: str = field(init=False, repr=False)

    def __post_init__(self, issued_nonce: str | None) -> None:
        # Constructing a receipt from observations issues a fresh identity.
        # A restart restores the issued nonce along with the observations.
        nonce = secrets.token_hex(32) if issued_nonce is None else issued_nonce
        if not isinstance(nonce, str) or not _SHA256.fullmatch(nonce):
            raise Phase0Refusal("invalid fence receipt nonce")
        object.__setattr__(self, "nonce", nonce)

    @property
    def receipt_sha256(self) -> str:
        return hashlib.sha256(_json_bytes(asdict(self))).hexdigest()


@dataclass(frozen=True, slots=True)
class _SlotState:
    lease: SlotLease
    admission_closed: bool = False
    receipt: CgroupFenceReceipt | None = None
    reaping: bool = False

    @classmethod
    def from_json(cls, payload: bytes) -> _SlotState:
        try:
            fields = json.loads(payload)
            raw = fields["lease"]
            raw["uids"] = SlotUIDs(**raw["uids"])
            raw["cgroup_identity"] = tuple(raw["cgroup_identity"])
            lease = SlotLease(**raw)
            if (
                lease.uids != slot_uids(lease.uids.slot)
                or type(lease.generation) is not int
                or lease.generation <= 0
                or not _SHA256.fullmatch(lease.lease_token)
                or not _SHA256.fullmatch(lease.version_tuple_sha256)
                or type(fields["admission_closed"]) is not bool
                or type(fields["reaping"]) is not bool
            ):
                raise ValueError("invalid slot binding")
            receipt = None
            if (proof := fields["receipt"]) is not None:
                group = CgroupObservation(tuple(proof["cgroup"]["identity"]), proof["cgroup"]["events"])
                mount = MountObservation(**proof["workspace"])
                _require_fenced_resources(lease, group, mount)
                nonce = proof["nonce"]
                if nonce is None:
                    raise ValueError("fence receipt identity is missing")
                receipt = CgroupFenceReceipt(lease, group, mount, issued_nonce=nonce)
            if (receipt is not None and not fields["admission_closed"]) or (fields["reaping"] and receipt is None):
                raise ValueError("inconsistent slot custody")
            return cls(lease, fields["admission_closed"], receipt, fields["reaping"])
        except (KeyError, TypeError, ValueError) as exc:
            raise Phase0Refusal("invalid persisted slot custody") from exc

    def to_json(self) -> bytes:
        proof = (
            None
            if self.receipt is None
            else {
                "cgroup": asdict(self.receipt.cgroup),
                "workspace": asdict(self.receipt.workspace),
                "nonce": self.receipt.nonce,
            }
        )
        return _json_bytes(
            {
                "lease": asdict(self.lease),
                "admission_closed": self.admission_closed,
                "receipt": proof,
                "reaping": self.reaping,
            }
        )


def _require_fenced_resources(lease: SlotLease, cgroup: CgroupObservation, mount: MountObservation) -> None:
    if cgroup.identity != lease.cgroup_identity:
        raise Phase0Refusal("fence cgroup identity mismatch")
    cgroup.require_empty()
    if (
        mount.mount_id != lease.workspace_mount_id
        or mount.read_only is not True
        or mount.writable_views_removed is not True
    ):
        raise Phase0Refusal("workspace fence or mount identity is unverified")


_T = TypeVar("_T")


class SlotAllocator:
    """Serialize starts, fencing and reclamation for each slot.

    Slot locks span kernel and capture operations. Registry updates are short,
    and the persistent registry also serializes custody across launcher processes.
    """

    def __init__(self, *, occupied: Callable[[int], bool] = _occupied_on_host, state_path: Path | None = None) -> None:
        self._occupied = occupied
        self._state_path = state_path.absolute() if state_path is not None else None
        self._slots: dict[int, _SlotState] = {}
        self._registry_lock = Lock()
        self._slot_locks = tuple(RLock() for _ in range(SLOT_COUNT))
        self._held = [False] * SLOT_COUNT
        self._starting = [False] * SLOT_COUNT
        self._require_free_uids(LAUNCHER_UID, GATEWAY_UID)
        if self._state_path is not None:
            with _state_database(self._state_path) as db:
                db.execute("""CREATE TABLE IF NOT EXISTS a2a_slots (
                    slot INTEGER PRIMARY KEY,
                    attempt_id TEXT NOT NULL UNIQUE,
                    cgroup_identity TEXT NOT NULL UNIQUE,
                    workspace_mount_id TEXT NOT NULL UNIQUE,
                    custody BLOB NOT NULL
                )""")

    @contextmanager
    def _slot_custody(self, slot: int) -> Iterator[None]:
        slot_uids(slot)
        with self._slot_locks[slot]:
            if self._state_path is None or self._held[slot]:
                yield
                return
            lock = self._state_path.with_name(f".{self._state_path.name}.slot-{slot}.lock")
            _prepare_state_file(lock)
            with lock.open("rb") as stream:
                fcntl.flock(stream, fcntl.LOCK_EX)
                self._held[slot] = True
                try:
                    yield
                finally:
                    self._held[slot] = False

    @contextmanager
    def custody(self, lease: SlotLease | None = None) -> Iterator[None]:
        """Hold a slot across a compound operation, or all slots for legacy callers."""
        slots = range(SLOT_COUNT) if lease is None else (lease.uids.slot,)
        with ExitStack() as stack:
            for slot in slots:
                stack.enter_context(self._slot_custody(slot))
            yield

    def _require_free_uids(self, *uids: int) -> None:
        for uid in uids:
            if self._occupied(uid):
                raise Phase0Refusal(f"UID or GID collision at {uid}")

    def allocate(
        self,
        slot: int,
        *,
        attempt_id: str,
        cgroup_identity: tuple[int, int],
        workspace_mount_id: int,
        version_tuple_sha256: str,
        generation: int = 1,
    ) -> SlotLease:
        uids = slot_uids(slot)
        if not isinstance(version_tuple_sha256, str) or not _SHA256.fullmatch(version_tuple_sha256):
            raise Phase0Refusal("slot lease requires the verified version tuple digest")
        if (
            not isinstance(attempt_id, str)
            or not attempt_id
            or type(cgroup_identity) is not tuple
            or len(cgroup_identity) != 2
            or any(type(value) is not int or value <= 0 for value in cgroup_identity)
            or type(workspace_mount_id) is not int
            or workspace_mount_id <= 0
            or type(generation) is not int
            or generation <= 0
        ):
            raise Phase0Refusal("attempt requires a generation, cgroup and workspace mount identity")
        with self._slot_custody(slot):
            self._require_free_uids(uids.writer_uid, uids.reviewer_uid, uids.a2a_uid)
            lease = SlotLease(
                uids,
                attempt_id,
                cgroup_identity,
                workspace_mount_id,
                version_tuple_sha256,
                generation,
                secrets.token_hex(32),
            )
            state = _SlotState(lease)
            if self._state_path is None:
                with self._registry_lock:
                    if slot in self._slots or any(
                        attempt_id == entry.lease.attempt_id
                        or cgroup_identity == entry.lease.cgroup_identity
                        or workspace_mount_id == entry.lease.workspace_mount_id
                        for entry in self._slots.values()
                    ):
                        raise Phase0Refusal("slot or attempt resources already in custody")
                    self._slots[slot] = state
            else:
                with _state_database(self._state_path) as db:
                    added = db.execute(
                        "INSERT INTO a2a_slots VALUES (?, ?, ?, ?, ?) ON CONFLICT DO NOTHING",
                        (slot, attempt_id, _json_bytes(cgroup_identity), str(workspace_mount_id), state.to_json()),
                    ).rowcount
                    if added != 1:
                        raise Phase0Refusal("slot or attempt resources already in custody")
            return lease

    def _get(self, slot: int) -> _SlotState | None:
        if self._state_path is None:
            # The caller already holds custody of this slot.
            return self._slots.get(slot)
        with _state_database(self._state_path) as db:
            row = db.execute("SELECT custody FROM a2a_slots WHERE slot = ?", (slot,)).fetchone()
        if row is None:
            return None
        state = _SlotState.from_json(row[0])
        if state.lease.uids.slot != slot:
            raise Phase0Refusal("persisted slot identity mismatch")
        return state

    def active_lease(self, slot: int) -> SlotLease | None:
        """Read the current lease, including one held across a launcher restart."""
        with self._slot_custody(slot):
            state = self._get(slot)
            return state.lease if state is not None else None

    def _save(self, state: _SlotState) -> None:
        slot = state.lease.uids.slot
        if self._state_path is None:
            with self._registry_lock:
                self._slots[slot] = state
        else:
            with _state_database(self._state_path) as db:
                if db.execute("UPDATE a2a_slots SET custody = ? WHERE slot = ?", (state.to_json(), slot)).rowcount != 1:
                    raise Phase0Refusal("persisted slot custody is missing")

    def _current(self, lease: SlotLease) -> _SlotState:
        state = self._get(lease.uids.slot)
        if state is None or not state.lease.same_custody(lease):
            raise Phase0Refusal("stale or unknown slot lease")
        return state

    def start(self, lease: SlotLease, start_child: Callable[[], _T]) -> _T:
        """Run the trusted start adapter while this slot's admission is open."""
        slot = lease.uids.slot
        with self._slot_custody(slot):
            state = self._current(lease)
            if state.admission_closed:
                raise Phase0Refusal("slot admission is closed")
            already_starting = self._starting[slot]
            self._starting[slot] = True
            try:
                return start_child()
            finally:
                self._starting[slot] = already_starting

    def fence(
        self,
        lease: SlotLease,
        *,
        revoke: Callable[[], None],
        kill_and_wait: Callable[[], CgroupObservation],
        remove_writable_views: Callable[[], MountObservation],
    ) -> CgroupFenceReceipt:
        """Close starts, revoke credentials, kill and observe, then seal the workspace."""
        slot = lease.uids.slot
        with self._slot_custody(slot):
            state = self._current(lease)
            if self._starting[slot]:
                raise Phase0Refusal("slot start is in progress")
            if state.reaping:
                raise Phase0Refusal("slot reaping is in progress")
            if state.receipt is not None:
                return state.receipt
            if not state.admission_closed:
                state = replace(state, admission_closed=True)
                self._save(state)
            revoke()
            cgroup = kill_and_wait()
            if cgroup.identity != lease.cgroup_identity:
                raise Phase0Refusal("fence cgroup identity mismatch")
            cgroup.require_empty()
            mount = remove_writable_views()
            _require_fenced_resources(lease, cgroup, mount)
            receipt = CgroupFenceReceipt(lease, cgroup, mount)
            self._save(replace(state, receipt=receipt))
            return receipt

    def _require_fence(self, lease: SlotLease, receipt: CgroupFenceReceipt | None) -> _SlotState:
        state = self._current(lease)
        if receipt is None or state.receipt is None or state.receipt.receipt_sha256 != receipt.receipt_sha256:
            raise Phase0Refusal("operation requires the current slot fence receipt")
        return state

    def export(self, lease: SlotLease, receipt: CgroupFenceReceipt | None, capture: Callable[[], _T]) -> _T:
        with self.custody(lease):
            if self._require_fence(lease, receipt).reaping:
                raise Phase0Refusal("slot reaping is in progress")
            return capture()

    def reap(self, lease: SlotLease, receipt: CgroupFenceReceipt | None, reclaim: Callable[[], None]) -> None:
        slot = lease.uids.slot
        with self._slot_custody(slot):
            state = self._require_fence(lease, receipt)
            if not state.reaping:
                self._save(replace(state, reaping=True))
            reclaim()
            if self._state_path is None:
                with self._registry_lock:
                    del self._slots[slot]
            else:
                with _state_database(self._state_path) as db:
                    db.execute("DELETE FROM a2a_slots WHERE slot = ?", (slot,))
