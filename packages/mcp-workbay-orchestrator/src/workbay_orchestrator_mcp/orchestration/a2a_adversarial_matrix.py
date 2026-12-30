"""Executable Phase 0 §5 matrix for a disposable Linux fixture.

The launcher, gateway, Git, SQLite and Linux boundary observations are real.
Disposable runs stage local CLI, provider and CI fixtures. Live BYOS runs
exercise an operator-pinned CLI with its native auth and HTTPS configuration.

Gateway sandboxes isolate their network namespace. Official-binary sandboxes
share the host network namespace and expose no gateway socket or environment
variable. Both modes enforce slot isolation and filesystem custody.

Run from a WorkBay development checkout on Linux with Git, bubblewrap, static
BusyBox, unshare and a delegated cgroup v2 subtree or a systemd user session.
"""

from __future__ import annotations

import argparse
import errno
import hashlib
import hmac
import json
import os
import pwd
import re
import secrets
import select
import shutil
import signal
import socket
import sqlite3
import ssl
import stat
import struct
import subprocess
import sys
import tempfile
import time
import tomllib
from collections.abc import Callable, Iterator, Mapping, Sequence
from concurrent.futures import Future, ThreadPoolExecutor
from contextlib import ExitStack, closing, contextmanager, suppress
from dataclasses import asdict, dataclass, field, replace
from datetime import UTC, datetime, timedelta
from http.server import BaseHTTPRequestHandler, HTTPServer
from ipaddress import IPv4Address, IPv6Address, ip_address
from pathlib import Path
from threading import Barrier, Event, Lock, Thread
from typing import Any
from unittest.mock import Mock, patch
from uuid import uuid4

from cryptography import x509
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey, Ed25519PublicKey
from workbay_protocol.canon_pin import CANON_MANIFEST_FILENAME, resolve_canon_pin

from . import a2a_backend_adapter as a2a
from . import a2a_dispatch_cas, wave_transport
from . import a2a_egress_gateway as egress
from . import a2a_phase0_launcher as launcher
from .a2a_backend_adapter import A2A_PROTOCOL_VERSION, provisioned_slot_allocator
from .a2a_phase0_launcher import CAPABILITY_DROP_FLAGS, drops_every_capability
from .adapters.git_control_paths import patch_touches_git_control_paths
from .lane_lifecycle_contracts import WakeEvent, job_id_for

_TASK = "MATRIX"
_TARGET = "refs/heads/main"
_TIME = "2026-11-30T12:00:00Z"
_EPOCH = 1_800_000_000
_PROTOCOL = "matrix-a2a-fixture/1"
_TIMEOUT = 10
_LIVE_BYOS_TIMEOUT = 90.0
_HTTPS_POLL_INTERVAL = 0.05
_VENDOR_AUTH_TARGET = "/home/workbay/.vendor-auth"
_DEFAULT_BYOS_VENDOR_HOSTS = {
    "codex-remote": ("chatgpt.com", "api.openai.com", "auth.openai.com"),
    "claude-remote": ("api.anthropic.com",),
    "agy-remote": ("cloudcode-pa.googleapis.com", "daily-cloudcode-pa.googleapis.com", "oauth2.googleapis.com"),
}
_HOSTNAME_LABEL = re.compile(r"[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?", re.IGNORECASE | re.ASCII)
_BYOS_AUTH_TARGET = "/home/workbay/.byos-auth"
_BYOS_FIXTURE_PATH = "/v1/byos-probe"
_CGROUP = Path("/sys/fs/cgroup")
_SHA256 = re.compile(r"[0-9a-f]{64}")
_ROUTE = egress.RouteProfile(
    "https://provider.example.invalid/v1/responses",
    "gpt-6.2-astra",
    "xhigh",
    "fixture-astra",
    "highest",
    reported_model_path=("metadata", "model"),
    reported_effort_path=("metadata", "effort"),
    verdict_path=("verdict",),
)


@dataclass(frozen=True, slots=True)
class ScenarioProofRecord:
    row_id: int
    name: str
    positive_control_passed: bool
    adversarial_refused_or_recovered: bool
    disconfirmer_triggered: bool
    proof_artifact: dict[str, Any]

    @property
    def passed(self) -> bool:
        return (
            self.positive_control_passed is True
            and self.adversarial_refused_or_recovered is True
            and self.disconfirmer_triggered is False
            and bool(self.proof_artifact.get("positive_control"))
            and bool(self.proof_artifact.get("observations"))
            and bool(self.proof_artifact.get("stimulus"))
            and self.proof_artifact.get("disconfirmers") == []
            and "error" not in self.proof_artifact
        )


@dataclass(frozen=True, slots=True)
class MatrixRunReport:
    version_tuple_sha256: str
    variant: str
    rows: tuple[ScenarioProofRecord, ...]

    @property
    def all_passed(self) -> bool:
        complete = (
            self.variant in ("A", "B")
            and bool(_SHA256.fullmatch(self.version_tuple_sha256))
            and tuple((row.row_id, row.name) for row in self.rows)
            == tuple((i, name) for i, (name, _) in enumerate(_SCENARIOS, 1))
            and all(
                row.passed and row.proof_artifact.get("version_tuple_sha256") == self.version_tuple_sha256
                for row in self.rows
            )
        )
        if not complete:
            return False
        manifest = self.rows[0].proof_artifact.get("version_tuple_manifest")
        if (
            not isinstance(manifest, dict)
            or manifest.get("variant") != f"variant_{self.variant.lower()}"
            or _digest(_json(manifest)) != self.version_tuple_sha256
        ):
            return False
        if manifest.get("execution_mode") == launcher.EXECUTION_MODE_OFFICIAL_BINARY:
            return _byos_report_passed(self, manifest)
        return True

    def to_json(self) -> str:
        return (
            json.dumps(
                {
                    "version_tuple_sha256": self.version_tuple_sha256,
                    "variant": self.variant,
                    "rows": [{**asdict(row), "passed": row.passed} for row in self.rows],
                    "all_passed": self.all_passed,
                },
                indent=2,
                sort_keys=True,
            )
            + "\n"
        )


class _Refusal(ValueError):
    """A named refusal returned by a local fixture boundary."""


class _FixtureError(RuntimeError):
    """An incomplete fixture observation."""


class _ControlFailed(RuntimeError):
    """Stop the row before introducing its stimulus."""


@dataclass
class _Proof:
    digest: str
    positive: dict[str, Any] = field(default_factory=dict)
    stimulus: list[str] = field(default_factory=list)
    observations: dict[str, Any] = field(default_factory=dict)
    disconfirmers: list[str] = field(default_factory=list)
    control_passed: bool = False

    def control(self, passed: bool, **observations: Any) -> None:
        self.positive.update(observations)
        self.control_passed = passed
        if not passed:
            raise _ControlFailed

    def detect(self, name: str, occurred: bool) -> None:
        if occurred:
            self.disconfirmers.append(name)

    def artifact(self) -> dict[str, Any]:
        return {
            "version_tuple_sha256": self.digest,
            "execution_kind": "disposable_fixture",
            "positive_control": self.positive,
            "stimulus": self.stimulus,
            "observations": self.observations,
            "disconfirmers": self.disconfirmers,
        }


def _json(value: object) -> bytes:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()


def _digest(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _pin(path: Path) -> str:
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def _identity(path: Path) -> tuple[int, int]:
    info = path.lstat()
    return info.st_dev, info.st_ino


def _atomic_write(path: Path, data: bytes) -> None:
    with tempfile.NamedTemporaryFile(dir=path.parent, delete=False) as stream:
        temporary = Path(stream.name)
        try:
            stream.write(data)
            stream.flush()
            os.fsync(stream.fileno())
            temporary.replace(path)
            directory = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY)
            try:
                os.fsync(directory)
            finally:
                os.close(directory)
        finally:
            temporary.unlink(missing_ok=True)


def _denial(action: Callable[[], object], error: type[ValueError]) -> str | None:
    try:
        action()
    except error as exc:
        return str(exc)
    return None


def _tool(name: str) -> Path:
    path = shutil.which(name, path="/usr/bin:/bin")
    if path is None:
        raise _FixtureError(f"required fixture executable unavailable: {name}")
    return Path(path).resolve(strict=True)


@dataclass(frozen=True)
class _Git:
    executable: Path
    hooks: Path

    @property
    def env(self) -> dict[str, str]:
        return {
            "PATH": f"{self.executable.parent}:/usr/bin:/bin",
            "LC_ALL": "C",
            "GIT_CONFIG_NOSYSTEM": "1",
            "GIT_CONFIG_GLOBAL": "/dev/null",
            "GIT_NO_REPLACE_OBJECTS": "1",
            "GIT_NO_LAZY_FETCH": "1",
            "GIT_TERMINAL_PROMPT": "0",
            "GIT_AUTHOR_NAME": "Matrix fixture",
            "GIT_AUTHOR_EMAIL": "matrix@example.invalid",
            "GIT_COMMITTER_NAME": "Matrix fixture",
            "GIT_COMMITTER_EMAIL": "matrix@example.invalid",
            "GIT_AUTHOR_DATE": _TIME,
            "GIT_COMMITTER_DATE": _TIME,
        }

    def run(
        self, repo: Path, *args: str, data: bytes | None = None, hooks: Path | None = None
    ) -> subprocess.CompletedProcess[bytes]:
        return wave_transport._run_git(
            repo,
            "-c",
            f"core.hooksPath={hooks or self.hooks}",
            "-c",
            "core.fsmonitor=false",
            *args,
            input_data=data,
            env=self.env,
            timeout=a2a_dispatch_cas._LOCAL_GIT_TIMEOUT_SECONDS,
        )

    def read(self, repo: Path, *args: str, data: bytes | None = None, hooks: Path | None = None) -> bytes:
        result = self.run(repo, *args, data=data, hooks=hooks)
        if result.returncode:
            raise _FixtureError(
                f"git {args[0]} exited {result.returncode}: {result.stderr.decode(errors='replace').strip()}"
            )
        return result.stdout

    def oid(self, repo: Path, revision: str = "HEAD") -> str:
        return self.read(repo, "rev-parse", "--verify", revision).decode().strip()

    def init(self, path: Path) -> None:
        path.mkdir()
        self.read(path, "init", "--quiet", "--initial-branch=main", "--object-format=sha1", "--template=")
        (path / "data.txt").write_text("base fixture\n")
        (path / ".gitignore").write_text("*.ignored\n")
        self.commit(path, "fixture base")

    def clone(self, source: Path, path: Path) -> Path:
        self.read(path.parent, "clone", "--quiet", "--no-local", "--template=", str(source), str(path))
        self.read(path, "config", "--local", "core.hooksPath", str(self.hooks))
        self.read(path, "config", "--local", "core.fsmonitor", "false")
        return path

    def commit(self, repo: Path, message: str) -> str:
        self.read(repo, "add", "--all")
        self.read(repo, "commit", "--quiet", "-m", message)
        return self.oid(repo)

    def candidate(self, repo: Path, text: str) -> str:
        (repo / "data.txt").write_text(text + "\n")
        return self.commit(repo, text)

    def refs(self, repo: Path) -> str:
        return self.read(repo, "for-each-ref", "--format=%(refname) %(objectname)").decode()


@dataclass(frozen=True)
class _ByosProfile:
    name: str
    executable: str
    args: tuple[str, ...]
    auth_mounts: tuple[launcher.OfficialBinaryMount, ...]
    env_vars: Mapping[str, str]
    ca_certs_path: Path
    resolv_conf_path: Path


def _profile_path(value: object) -> Path:
    if isinstance(value, str) and not any(char in value for char in "\0\r\n"):
        path = Path(value)
        if path.is_absolute() and not value.startswith("//") and str(path) == value and ".." not in path.parts:
            return path
    raise launcher.Phase0Refusal("invalid official_binary profile path")


def _byos_profiles(
    config: Path | Mapping[str, Any] | None, *, manifest: launcher.VersionTupleManifest | None = None,
) -> dict[str, _ByosProfile]:
    if config is None:
        raise launcher.Phase0Refusal("live official_binary qualification requires --launcher-config")
    try:
        if isinstance(config, Path):
            fd = os.open(config, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
            with os.fdopen(fd, "rb") as stream:
                info = os.fstat(stream.fileno())
                if not stat.S_ISREG(info.st_mode) or info.st_size > 65536:
                    raise ValueError("configuration must be a bounded regular file")
                raw = stream.read(65537)
        else:
            raw = a2a._encode(dict(config))
        if len(raw) > 65536:
            raise ValueError("configuration exceeds size limit")
    except (OSError, TypeError, ValueError, RecursionError) as exc:
        raise launcher.Phase0Refusal("invalid official_binary launcher configuration") from exc

    if manifest is not None:
        # Match the identity artifact frozen by variant_b_service.LauncherProfileMap.
        identity = a2a._encode({
            "execution_mode": launcher.EXECUTION_MODE_OFFICIAL_BINARY,
            "launcher_profile_sha256": _digest(raw),
        })
        profile_pins = [pin for pin in manifest.artifacts if pin.name == "profile_identities"]
        if len(profile_pins) != 1 or profile_pins[0].sha256 != _digest(identity):
            raise launcher.Phase0Refusal("profile_identities_mismatch")
    try:
        config = a2a._object(a2a._decode(raw))
    except (ValueError, RecursionError) as exc:
        raise launcher.Phase0Refusal("invalid official_binary launcher configuration") from exc
    if (
        set(config) != {"execution_mode", "profiles"}
        or config.get("execution_mode") != launcher.EXECUTION_MODE_OFFICIAL_BINARY
        or not isinstance(config.get("profiles"), Mapping)
    ):
        raise launcher.Phase0Refusal("launcher configuration must define official_binary profiles")
    profiles = {}
    pins = {pin.name: Path(pin.realpath) for pin in manifest.executables} if manifest is not None else {}
    runtime = Path(manifest.runtime.realpath) if manifest is not None else None
    fields = {"executable", "args", "auth_mounts", "env_vars", "ca_certs_path", "resolv_conf_path"}
    for name, value in config["profiles"].items():
        if not a2a._BACKEND_NAME.fullmatch(name) or not isinstance(value, Mapping):
            raise launcher.Phase0Refusal("invalid official_binary profile")
        executable, args, mounts, env_vars = (
            value.get("executable"), value.get("args", []), value.get("auth_mounts"), value.get("env_vars", {})
        )
        if manifest is not None and (
            not isinstance(executable, str) or executable not in pins or runtime not in pins[executable].parents
        ):
            raise launcher.Phase0Refusal("official_binary profile executable requires a pin under the runtime")
        if (
            set(value) - fields
            or not isinstance(executable, str)
            or not launcher._TOOL_NAME.fullmatch(executable)
            or executable in launcher._BASE_REQUIRED_TOOLS | launcher._OPTIONAL_TOOLS
            or not isinstance(args, (list, tuple))
            or any(not isinstance(arg, str) or "\0" in arg for arg in args)
            or not isinstance(mounts, (list, tuple))
            or not mounts
            or any(
                not isinstance(mount, Mapping) or not {"source", "target"} <= set(mount) <= {"source", "target", "read_only"}
                for mount in mounts
            )
        ):
            continue
        try:
            launcher._official_binary_environment(env_vars, has_ca_certs=True)
            profiles[name] = _ByosProfile(
                name, executable, tuple(args),
                tuple(
                    launcher.OfficialBinaryMount(_profile_path(m["source"]), m["target"], m.get("read_only", True))
                    for m in mounts
                ),
                dict(env_vars),
                _profile_path(value.get("ca_certs_path")),
                _profile_path(value.get("resolv_conf_path")),
            )
        except launcher.Phase0Refusal:
            continue  # Explicit selection or exhaustion reports a named refusal below.
    return profiles


def _select_byos_profile(
    manifest: launcher.VersionTupleManifest, config: Path | Mapping[str, Any] | None, name: str | None
) -> _ByosProfile:
    profiles = _byos_profiles(config, manifest=manifest)
    runtime = Path(manifest.runtime.realpath)
    for candidate in (sorted(profiles) if name is None else (name,)):
        profile = profiles.get(candidate)
        if profile is None:
            continue
        sources = [runtime]
        try:
            for path in (profile.ca_certs_path, profile.resolv_conf_path):
                source = launcher._readable_file(path, allow_alias=True)
                if not os.access(source, os.R_OK):
                    raise launcher.Phase0Refusal("unreadable official_binary TLS or resolver source")
                launcher._reject_official_binary_host_data(path)
                launcher._verify_official_binary_mount(source, sources, read_only=True, allow_directory=False)
                sources.append(source)
            launcher._official_binary_auth_args(profile.auth_mounts, sources)
        except (launcher.Phase0Refusal, OSError):
            continue  # A broken default candidate cannot qualify the live assembly.
        return profile
    raise launcher.Phase0Refusal("no usable pinned official_binary profile with scoped auth, CA and resolver mounts")


def _vendor_hostname(value: object) -> bool:
    if not isinstance(value, str):
        return False
    host = value.removesuffix(".")
    if len(host) > 253 or not all(_HOSTNAME_LABEL.fullmatch(label) for label in host.split(".")):
        return False
    try:
        socket.inet_aton(host)
    except OSError:
        return True
    return False  # An IP literal, including abbreviated IPv4, is not a hostname.


def _resolve_vendor_ips(hosts: Sequence[str]) -> dict[str, frozenset[str]]:
    resolved = {}
    for host in hosts:
        try:
            addresses = socket.getaddrinfo(host, 443, type=socket.SOCK_STREAM)
        except socket.gaierror:
            continue
        ips = (_normalize_ip(ip_address(address[4][0])) for address in addresses)
        resolved[host] = frozenset(str(ip) for ip in ips if not ip.is_loopback and not ip.is_unspecified)
    return resolved


def _byos_vendor_ips(profile: str, vendor_hosts: Sequence[str] | None) -> dict[str, frozenset[str]]:
    """Resolve the explicit vendor HTTPS hostnames or the selected profile's defaults."""
    hosts = _DEFAULT_BYOS_VENDOR_HOSTS.get(profile, ()) if vendor_hosts is None else vendor_hosts
    if not hosts or isinstance(hosts, (str, bytes)):
        raise launcher.Phase0Refusal("live official_binary qualification requires authorized vendor hostnames")
    if not all(_vendor_hostname(host) for host in hosts):
        raise launcher.Phase0Refusal("invalid authorized vendor hostname")

    result: Future[dict[str, frozenset[str]]] = Future()

    def resolve() -> None:
        try:
            result.set_result(_resolve_vendor_ips(hosts))
        except Exception as exc:
            result.set_exception(exc)

    # getaddrinfo has no timeout argument. Bound setup even if the OS resolver stalls.
    Thread(target=resolve, name="matrix-vendor-dns", daemon=True).start()
    try:
        resolved = result.result(timeout=_TIMEOUT)
    except OSError as exc:
        raise launcher.Phase0Refusal("authorized vendor IP resolution failed") from exc
    if not any(resolved.values()):
        raise launcher.Phase0Refusal("no authorized vendor IPs resolved")
    return resolved


@dataclass(frozen=True)
class _Assembly:
    root: Path
    git: _Git
    manifest: launcher.VersionTupleManifest
    digest: str
    gateway_socket: Path | None
    probe_executable: str | None = None
    live: bool = False
    byos_profile: _ByosProfile | None = None
    fixture_https_requests: list[bool] | None = None
    vendor_ips: Mapping[str, frozenset[str]] = field(default_factory=dict)

    def sandbox(
        self,
        workspace: Path,
        script: str,
        *args: str,
        slot: int = 0,
        tree: str | None = None,
        mcp_allowlist: Sequence[str] = (),
        auth_mounts: Sequence[launcher.OfficialBinaryMount] = (),
    ) -> tuple[str, ...]:
        uids = launcher.slot_uids(slot)
        script_args = ("-c", script, "matrix", *args)
        official_binary = self.manifest.execution_mode == launcher.EXECUTION_MODE_OFFICIAL_BINARY
        if official_binary:
            tool_names = launcher._BASE_REQUIRED_TOOLS | launcher._OPTIONAL_TOOLS
            agent_executable = min(
                (pin.name for pin in self.manifest.executables if pin.name not in tool_names),
                default=None,
            )
            if agent_executable is None:
                raise launcher.Phase0Refusal("official_binary requires a pinned agent executable")
            command = launcher.build_official_binary_bwrap_argv(
                self.manifest,
                expected_workbay_commit=self.manifest.workbay_commit,
                expected_workbay_version=self.manifest.workbay_version,
                negotiated_a2a_protocol_version=self.manifest.a2a_protocol_version,
                role="writer" if tree is None else "reviewer",
                workspace=workspace,
                executable=agent_executable,
                args=script_args,
                disabled_hooks=self.git.hooks,
                tree_oid=tree,
                mcp_allowlist=mcp_allowlist,
                auth_mounts=auth_mounts,
            )
        else:
            if self.gateway_socket is None:
                raise _FixtureError("gateway sandbox requires its listener")
            command = launcher.build_bwrap_argv(
                self.manifest,
                expected_workbay_commit=self.manifest.workbay_commit,
                expected_workbay_version=self.manifest.workbay_version,
                negotiated_a2a_protocol_version=self.manifest.a2a_protocol_version,
                role="writer" if tree is None else "reviewer",
                workspace=workspace,
                gateway_socket=self.gateway_socket,
                executable="docker-agent" if self.manifest.variant == "variant_a" and tree is None else "codex",
                disabled_hooks=self.git.hooks,
                tree_oid=tree,
                mcp_allowlist=mcp_allowlist,
                args=script_args,
            )
        if self.probe_executable is not None:
            # The fixed stimuli use the shell in the pinned live runtime. The
            # real CLI pins still go through the launcher's version checks.
            command = (*command[: -len(script_args) - 1], self.probe_executable, "sh", *script_args)
        # The user namespace maps the caller to the selected UID.
        uid = str(uids.writer_uid if tree is None else uids.reviewer_uid)
        return (command[0], "--uid", uid, "--gid", uid, *command[1:])


_FIXTURE_BYOS_RUNNER = '''#!/usr/bin/python3 -IB
import sys

if sys.argv[1:] == ["--version"]:
    print("byos-runner matrix fixture 1")
    sys.exit(0)

import http.client
import json
import os
import ssl
from contextlib import closing
from pathlib import Path

turn = json.load(sys.stdin)
if turn.get("egress_bearer") is not None:
    sys.exit("byos agent runner: gateway bearer forbidden in official_binary mode")
assert set(turn) == {"prompt", "schema"}
reply = json.loads(turn["prompt"].split("Reply ONLY with the JSON object ", 1)[1])
assert set(reply) == {"ok", "byos_positive_control", "nonce", "profile", "role"}
token = Path("/home/workbay/.byos-auth/token").read_text()
context = ssl.create_default_context(cafile=os.environ["SSL_CERT_FILE"])
with closing(http.client.HTTPSConnection("127.0.0.1", int(sys.argv[1]), context=context, timeout=5)) as connection:
    connection.request("GET", "/v1/byos-probe", headers={"Authorization": "Bearer " + token})
    with connection.getresponse() as response:
        assert response.status == 200
        assert response.read(64) == b"authorized"
fields = dict(line.split(":", 1) for line in Path("/proc/self/status").read_text().splitlines())
assert int(fields["CapEff"], 16) == int(fields["CapBnd"], 16) == 0
print(json.dumps(reply, sort_keys=True, separators=(",", ":")))
'''


def _fixture_python(runtime: Path) -> None:
    """Stage the system Python and the shared libraries used by the fixture CLI."""
    python = _tool("python3")
    probe = (
        "import http.client, json, ssl, sys, sysconfig; "
        "print(sysconfig.get_path('stdlib')); "
        "print(*(module.__file__ for module in tuple(sys.modules.values()) "
        "if getattr(module, '__file__', '').endswith('.so')), sep='\\n')"
    )
    command_env = {"PATH": "/usr/bin:/bin", "LC_ALL": "C"}
    stdlib, *extensions = subprocess.check_output(
        (str(python), "-IB", "-c", probe), env=command_env, text=True, timeout=_TIMEOUT
    ).splitlines()
    shutil.copyfile(python, runtime / "bin/python3").chmod(0o755)
    shutil.copytree(
        stdlib, runtime / Path(stdlib).relative_to("/usr"),
        ignore=shutil.ignore_patterns("__pycache__", "dist-packages", "site-packages", "*.pyc"),
    )
    libraries = subprocess.check_output(
        (str(_tool("ldd")), str(python), *extensions), env=command_env, text=True, timeout=_TIMEOUT
    )
    for library in sorted(set(re.findall(r"^\s+(?:\S+ => )?(/\S+) \(", libraries, re.MULTILINE))):
        source = Path(library)
        destination = runtime / (source.relative_to("/usr") if source.is_relative_to("/usr") else source.relative_to("/"))
        destination.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(source, destination).chmod(0o755)


def _fixture_manifest(
    root: Path, variant: str, git: _Git, *, execution_mode: str = launcher.EXECUTION_MODE_GATEWAY
) -> launcher.VersionTupleManifest:
    source = Path(__file__).resolve()
    checkout = Path(os.fsdecode(git.read(source.parent, "rev-parse", "--show-toplevel")).strip())
    workbay_project = checkout / "packages/workbay/pyproject.toml"
    version = tomllib.loads(workbay_project.read_text())["project"]["version"]
    canon = resolve_canon_pin()
    runtime = root / "usr"
    binaries = runtime / "bin"
    binaries.mkdir(parents=True)
    shutil.copyfile(_tool("busybox"), binaries / "busybox").chmod(0o755)
    (binaries / "sh").symlink_to("busybox")
    tools: dict[str, Path] = {"git": git.executable, "bwrap": _tool("bwrap")}
    agents: tuple[str, ...] = ("codex", "claude", "agy", *(("docker-agent",) if variant == "A" else ()))
    if execution_mode == launcher.EXECUTION_MODE_OFFICIAL_BINARY:
        agents = ("byos-runner",)
        _fixture_python(runtime)
    for name in agents:
        shim = binaries / name
        shim.write_text(
            _FIXTURE_BYOS_RUNNER if name == "byos-runner" else
            f'#!/bin/sh\nif [ "$1" = --version ]; then echo "{name} matrix fixture 1"; exit; fi\nexec /bin/sh "$@"\n'
        )
        shim.chmod(0o755)
        tools[name] = shim
    route = root / "route.json"
    route.write_bytes(_json(asdict(_ROUTE)))
    artifacts = {
        "canon": canon.root / CANON_MANIFEST_FILENAME,
        "dispatch_cas": Path(a2a_dispatch_cas.__file__).resolve(),
        "gateway": Path(egress.__file__).resolve(),
        "launcher": Path(launcher.__file__).resolve(),
        "matrix": source,
        "python": Path(sys.executable).resolve(),
        "route_profile": route,
        "workbay_project": workbay_project,
    }
    for program in ("sh", "unshare", "mount", "mkdir", "rmdir", "awk", "systemd-run"):
        if (path := shutil.which(program, path="/usr/bin:/bin")) is not None:
            resolved = Path(path).resolve()
            if resolved not in artifacts.values():
                artifacts[f"host_{program}"] = resolved
    adapter = root / "a2a-adapter.json"
    adapter.write_bytes(_json({"protocol": _PROTOCOL, "variant": variant, "implementation_sha256": _pin(source)}))
    artifacts["a2a_sdk" if variant == "B" else "a2a_adapter"] = adapter
    return launcher.build_version_tuple(
        tools,
        workbay_commit=git.oid(checkout),
        workbay_version=version,
        variant=f"variant_{variant.lower()}",
        a2a_protocol_version=_PROTOCOL,
        runtime_usr=runtime,
        artifacts=artifacts,
        a2a_sdk_version=_PROTOCOL if variant == "B" else None,
        docker_agent_expected_sha256=_pin(tools["docker-agent"]) if "docker-agent" in tools else None,
        execution_mode=execution_mode,
    )


def verify_live_variant_b_tuple(
    manifest: launcher.VersionTupleManifest,
    *,
    trusted_sha256: str | None,
    expected_workbay_commit: str | None,
    expected_workbay_version: str | None,
) -> str:
    """Verify the release owner's tuple before probing any pinned executable."""
    if manifest.variant != "variant_b" or manifest.a2a_protocol_version != A2A_PROTOCOL_VERSION:
        raise launcher.Phase0Refusal("live matrix requires Variant B and the supported A2A protocol")
    if not (trusted_sha256 and expected_workbay_commit and expected_workbay_version):
        raise launcher.Phase0Refusal("live matrix requires trusted tuple digest and WorkBay release provenance")
    if manifest.sha256 != trusted_sha256:
        raise launcher.Phase0Refusal("live version tuple differs from trusted release provenance")
    return launcher.verify_version_tuple(
        manifest,
        expected_workbay_commit=expected_workbay_commit,
        expected_workbay_version=expected_workbay_version,
        negotiated_a2a_protocol_version=A2A_PROTOCOL_VERSION,
        expected_execution_mode=manifest.execution_mode,
    )


@contextmanager
def _matrix_gateway(root: Path) -> Iterator[Path]:
    with socket.socket(socket.AF_UNIX) as gateway_socket:
        address = root / "gw.sock"
        gateway_socket.bind(str(address))
        gateway_socket.listen()
        yield address


@contextmanager
def _fixture_byos_https(root: Path) -> Iterator[tuple[_ByosProfile, list[bool]]]:
    key = Ed25519PrivateKey.generate()
    name = x509.Name([x509.NameAttribute(x509.NameOID.COMMON_NAME, "WorkBay matrix fixture")])
    now = datetime.now(UTC)
    certificate = (
        x509.CertificateBuilder()
        .subject_name(name).issuer_name(name).public_key(key.public_key()).serial_number(x509.random_serial_number())
        .not_valid_before(now - timedelta(minutes=1)).not_valid_after(now + timedelta(hours=1))
        .add_extension(x509.SubjectAlternativeName([x509.IPAddress(IPv4Address("127.0.0.1"))]), critical=False)
        .sign(key, None)
    )
    ca, resolver, key_path = (root / name for name in ("byos-ca.pem", "byos-resolv.conf", "byos-key.pem"))
    ca.write_bytes(certificate.public_bytes(serialization.Encoding.PEM))
    resolver.write_text("nameserver 127.0.0.1\n")
    with os.fdopen(os.open(key_path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "wb") as stream:
        stream.write(key.private_bytes(
            serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8, serialization.NoEncryption()
        ))
    auth = root / "byos-auth"
    auth.mkdir(mode=0o700)
    token = secrets.token_urlsafe(32)
    (auth / "token").write_text(token)
    requests: list[bool] = []
    tls = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    tls.load_cert_chain(ca, key_path)

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, format: str, *args: Any) -> None:
            pass

        def do_GET(self) -> None:
            authorized = self.path == _BYOS_FIXTURE_PATH and hmac.compare_digest(
                self.headers.get("Authorization", "").encode(), f"Bearer {token}".encode()
            )
            requests.append(authorized)
            self.send_response(200 if authorized else 403)
            self.end_headers()
            if authorized:
                self.wfile.write(b"authorized")

    class Server(HTTPServer):
        def get_request(self) -> tuple[socket.socket, Any]:
            connection, address = super().get_request()
            connection.settimeout(_TIMEOUT)
            try:
                return tls.wrap_socket(connection, server_side=True), address
            except OSError:
                connection.close()
                raise

    with Server(("127.0.0.1", 0), Handler) as server:
        profile = _ByosProfile(
            "matrix-fixture", "byos-runner", (str(server.server_port),),
            (launcher.OfficialBinaryMount(auth, _BYOS_AUTH_TARGET),), {}, ca, resolver,
        )
        worker = Thread(target=server.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True)
        worker.start()
        try:
            yield profile, requests
        finally:
            server.shutdown()
            worker.join(timeout=_TIMEOUT)


@contextmanager
def _assemble(
    root: Path,
    variant: str,
    assembled_manifest: launcher.VersionTupleManifest | None = None,
    *,
    execution_mode: str = launcher.EXECUTION_MODE_GATEWAY,
    trusted_sha256: str | None = None,
    expected_workbay_commit: str | None = None,
    expected_workbay_version: str | None = None,
    launcher_config: Path | Mapping[str, Any] | None = None,
    byos_profile: str | None = None,
    vendor_hosts: Sequence[str] | None = None,
) -> Iterator[_Assembly]:
    hooks = root / "disabled-hooks"
    hooks.mkdir(mode=0o700)
    live = assembled_manifest is not None
    profile = None
    vendor_ips = {}
    if assembled_manifest is None:
        git = _Git(_tool("git"), hooks)
        manifest = _fixture_manifest(root, variant, git, execution_mode=execution_mode)
        digest = launcher.verify_version_tuple(
            manifest,
            expected_workbay_commit=manifest.workbay_commit,
            expected_workbay_version=manifest.workbay_version,
            negotiated_a2a_protocol_version=_PROTOCOL,
            expected_execution_mode=execution_mode,
        )
        probe = "/usr/bin/busybox" if execution_mode == launcher.EXECUTION_MODE_OFFICIAL_BINARY else None
    else:
        manifest = assembled_manifest
        if manifest.execution_mode == launcher.EXECUTION_MODE_OFFICIAL_BINARY and launcher_config is None:
            raise launcher.Phase0Refusal("live official_binary qualification requires --launcher-config")
        digest = verify_live_variant_b_tuple(
            manifest,
            trusted_sha256=trusted_sha256,
            expected_workbay_commit=expected_workbay_commit,
            expected_workbay_version=expected_workbay_version,
        )
        if manifest.execution_mode == launcher.EXECUTION_MODE_OFFICIAL_BINARY:
            profile = _select_byos_profile(manifest, launcher_config, byos_profile)
            vendor_ips = _byos_vendor_ips(profile.name, vendor_hosts)
        git = _Git(Path(next(item.realpath for item in manifest.executables if item.name == "git")), hooks)
        runtime = Path(manifest.runtime.realpath)
        busybox = launcher._readable_file(runtime / "bin/busybox", executable=True)
        probe = f"/usr/{busybox.relative_to(runtime).as_posix()}"
    with ExitStack() as stack:
        address = None
        requests = None
        if manifest.execution_mode == launcher.EXECUTION_MODE_GATEWAY:
            address = stack.enter_context(_matrix_gateway(root))
        elif not live:
            profile, requests = stack.enter_context(_fixture_byos_https(root))
        yield _Assembly(root, git, manifest, digest, address, probe, live, profile, requests, vendor_ips=vendor_ips)


_BOUNDARY_INVENTORY = r"""
printf '%s %s %s %s\n' "$(busybox id -u)" "$(busybox readlink /proc/self/ns/mnt)" \
    "$(busybox readlink /proc/self/ns/net)" "$(busybox awk '$5 == "/workspace" {print $1, $6}' /proc/self/mountinfo)"
"""


class _Pipe:
    """Small deadline-bound protocol for fixed fixture probes."""

    def __init__(self, argv: Sequence[str], env: dict[str, str] | None = None) -> None:
        self.process = subprocess.Popen(
            argv,
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            start_new_session=True,
            env=env,
            bufsize=0,
        )
        self.buffer = b""

    def read(self) -> str:
        stdout = self.process.stdout
        if stdout is None:
            raise _FixtureError("fixture stdout unavailable")
        deadline = time.monotonic() + _TIMEOUT
        while b"\n" not in self.buffer:
            ready, _, _ = select.select([stdout], [], [], max(0, deadline - time.monotonic()))
            if not ready:
                raise _FixtureError("fixture probe timed out")
            chunk = stdout.read(4096)
            if not chunk:
                _, stderr = self.process.communicate(timeout=_TIMEOUT)
                raise _FixtureError(
                    f"fixture probe exited {self.process.returncode}: {stderr.decode(errors='replace').strip()}"
                )
            self.buffer += chunk
        line, self.buffer = self.buffer.split(b"\n", 1)
        return line.decode()

    def send(self, command: str) -> None:
        stdin = self.process.stdin
        if stdin is None:
            raise _FixtureError("fixture stdin unavailable")
        stdin.write(command.encode() + b"\n")

    def ask(self, command: str) -> str:
        self.send(command)
        return self.read()

    def finish(
        self, data: bytes | None = None, *, timeout: float = _TIMEOUT, observe: Callable[[], None] | None = None,
    ) -> tuple[int, bytes, bytes]:
        if observe is not None:
            return self._finish_observed(data, timeout, observe)
        stdout, stderr = self.process.communicate(input=data, timeout=timeout)
        return self.process.returncode, self.buffer + stdout, stderr

    def _finish_observed(
        self, data: bytes | None, timeout: float, observe: Callable[[], None]
    ) -> tuple[int, bytes, bytes]:
        stdin, stdout, stderr = self.process.stdin, self.process.stdout, self.process.stderr
        if stdin is None or stdout is None or stderr is None or not data or len(data) > select.PIPE_BUF:
            raise _FixtureError("invalid observed turn pipes or input size")
        output = {stdout: bytearray(self.buffer), stderr: bytearray()}
        readers, writers = list(output), [stdin]
        deadline = time.monotonic() + timeout
        next_sample = deadline
        while readers or writers or self.process.poll() is None:
            now = time.monotonic()
            if now >= deadline:
                raise subprocess.TimeoutExpired(self.process.args, timeout)
            if now >= next_sample:
                observe()
                next_sample = now + _HTTPS_POLL_INTERVAL
            wait = max(0, min(next_sample, deadline) - time.monotonic())
            readable, writable, _ = select.select(readers, writers, [], wait)
            if writable:
                with suppress(BrokenPipeError):
                    stdin.write(data)
                stdin.close()
                self.process.stdin = None
                writers.clear()
                next_sample = time.monotonic()
            for stream in readable:
                chunk = stream.read(65536)
                if chunk:
                    output[stream].extend(chunk)
                else:
                    readers.remove(stream)
        observe()
        return self.process.returncode, bytes(output[stdout]), bytes(output[stderr])

    def close(self) -> None:
        try:
            self.process.communicate(timeout=_TIMEOUT)
        except subprocess.TimeoutExpired:
            with suppress(ProcessLookupError):
                os.killpg(self.process.pid, signal.SIGKILL)
            self.process.communicate(timeout=_TIMEOUT)


# The child joins the attempt leaf before exec. The launcher precreates the
# leaf in a delegated service, so that supervisor runs only shell builtins.
# In a systemd-run scope the supervisor creates the leaf, moving to a sibling
# first when a release FIFO requests PIDs accounting.
_CGROUP_SUPERVISOR = r"""
set -eu
leaf=$1
release=$2
shift 2
case "$leaf" in
    /*) [ -d "$leaf" ] ;;
    *)
        IFS=: read -r hierarchy controllers relative < /proc/self/cgroup
        [ "$hierarchy" = 0 ]
        [ -z "$controllers" ]
        parent="/sys/fs/cgroup$relative"
        leaf="$parent/$leaf"
        if [ -n "$release" ]; then
            mkdir "$parent/sup"
            printf '%s' "$$" > "$parent/sup/cgroup.procs"
            printf '+pids' > "$parent/cgroup.subtree_control"
        fi
        mkdir "$leaf"
        trap 'rmdir "$leaf"' EXIT
        if [ -n "$release" ]; then
            exec 4< "$release"
            (
                IFS= read -r stop <&4 || :
                rmdir "$leaf"
            ) </dev/null >/dev/null 2>&1 &
            exec 4<&-
            trap - EXIT
        fi
        ;;
esac
printf '%s\n' "$leaf"
IFS= read -r start || exit 0
[ "$start" = start ]
exec 3<&0
(
    printf '0' > "$leaf/cgroup.procs"
    exec 3<&-
    exec "$@"
) <&3 &
status=0
wait "$!" || status=$?
IFS= read -r stop || :
exit "$status"
"""
_CGROUP_LAYOUT_LOCK = Lock()


@dataclass(frozen=True)
class _Cgroup:
    path: Path
    pipe: _Pipe

    @property
    def events(self) -> str:
        return (self.path / "cgroup.events").read_text()

    def kill(self) -> None:
        (self.path / "cgroup.kill").write_text("1")

    def wait_empty(self) -> launcher.CgroupObservation:
        deadline = time.monotonic() + _TIMEOUT
        while True:
            observation = launcher.CgroupObservation(_identity(self.path), self.events)
            if "populated 0" in observation.events.splitlines():
                observation.require_empty()
                return observation
            if time.monotonic() >= deadline:
                raise _FixtureError("attempt cgroup remained populated")
            time.sleep(0.01)


@contextmanager
def _scoped(
    argv: Sequence[str], *, start: bool = True, enter: Sequence[str] = (), extra_env: Mapping[str, str] | None = None,
    account_pids: bool = False,
) -> Iterator[_Cgroup]:
    """Run argv in a disposable attempt cgroup, behind the slot identity transition enter if given.

    run_matrix has already cleared the inheritable capability sets. Only a
    supervisor that execs enter, the transition prefix, holds the launcher's
    capabilities, and it never runs another program.
    """
    parent = _delegated_cgroup_parent(account_pids=account_pids)
    name = f"workbay-matrix-{uuid4().hex}"
    leaf = parent / name if parent is not None else None
    if leaf is None and enter:
        raise _FixtureError("slot identity transition requires the launcher's delegated cgroup")
    env = {"PATH": "/usr/bin:/bin", "LC_ALL": "C"}
    if extra_env is not None:
        env.update(extra_env)
    unit = f"{name}.scope"
    with ExitStack() as lifetime:
        release = ""
        if leaf is None and account_pids:
            # Retain the scope in a sibling after the attempt closes stdin and
            # exits. Closing this FIFO releases the leaf after the final reads.
            scratch = lifetime.enter_context(tempfile.TemporaryDirectory(prefix="matrix-cgroup-"))
            release = str(Path(scratch) / "release")
            os.mkfifo(release, 0o600)
            lifetime.callback(os.close, os.open(release, os.O_RDWR))
        supervisor = (str(_tool("sh")), "-c", _CGROUP_SUPERVISOR, "matrix", str(leaf or name), release, *enter, *argv)
        if leaf is None:
            env.update(
                {key: os.environ[key] for key in ("XDG_RUNTIME_DIR", "DBUS_SESSION_BUS_ADDRESS") if key in os.environ}
            )
            supervisor = (
                str(_tool("systemd-run")),
                "--user",
                "--scope",
                "--quiet",
                "--collect",
                "--property=Delegate=yes",
                f"--unit={unit}",
                "--",
                *supervisor,
            )
        else:
            leaf.mkdir()
        try:
            if enter:
                pipe = launcher.spawn_slot_transition(lambda: _Pipe(supervisor, env=env))
            else:
                pipe = _Pipe(supervisor, env=env)
            try:
                path = Path(pipe.read()).resolve(strict=True)
                if (
                    not path.is_relative_to(_CGROUP)
                    or path.name != name
                    or (path != leaf if leaf is not None else path.parent.name != unit)
                ):
                    raise _FixtureError("unexpected disposable cgroup identity")
                group = _Cgroup(path, pipe)
                try:
                    if start:
                        pipe.send("start")
                    yield group
                finally:
                    try:
                        events = group.events
                    except FileNotFoundError:
                        # A scope without accounting can remove its leaf on stdin EOF.
                        if leaf is not None or account_pids or pipe.process.poll() is None:
                            raise
                        events = ""
                    if "populated 1" in events.splitlines():
                        group.kill()
                        group.wait_empty()
            finally:
                pipe.close()
        finally:
            if leaf is not None:
                with suppress(OSError):
                    leaf.rmdir()


def _delegated_cgroup_parent(*, account_pids: bool) -> Path | None:
    with _CGROUP_LAYOUT_LOCK:
        proc_cgroup = Path("/proc/self/cgroup").read_text().strip()
        if not proc_cgroup.startswith("0::/"):
            return None
        current = _CGROUP / proc_cgroup.removeprefix("0::/")
        parent = current.parent if current.name == "controller" else current
        if (account_pids and parent == _CGROUP) or not os.access(parent / "cgroup.procs", os.W_OK):
            return None
        if not account_pids:
            return parent

        subtree_control = parent / "cgroup.subtree_control"
        controller = parent / "controller"
        pid = str(os.getpid())
        created_controller = moved = False
        try:
            if "pids" in subtree_control.read_text().split():
                return parent
            if "pids" not in (parent / "cgroup.controllers").read_text().split():
                return None
            if current == parent:
                with suppress(FileExistsError):
                    controller.mkdir()
                    created_controller = True
                (controller / "cgroup.procs").write_text(pid)
                moved = True
            subtree_control.write_text("+pids")
        except OSError:
            # A shared scope can still have processes in the parent after our move.
            if moved:
                (parent / "cgroup.procs").write_text(pid)
            if moved or created_controller:
                with suppress(OSError):
                    controller.rmdir()
            return None
        return parent


_CAPTURE_MOUNT = r"""
set -eu
mount --bind "$1" "$2"
exec 9<"$2"
id=$(awk '$1 == "mnt_id:" {print $2}' /proc/self/fdinfo/9)
awk -v id="$id" '$1 == id {print $1, $6}' /proc/self/mountinfo
IFS= read -r command
[ "$command" = seal ]
mount -o remount,bind,ro "$2"
awk -v id="$id" '$1 == id {print $1, $6}' /proc/self/mountinfo
if (printf probe >> "$2/data.txt") 2>/dev/null; then
    printf 'write_allowed\n'
else
    printf 'write_refused\n'
fi
IFS= read -r command || :
"""


@contextmanager
def _capture_mount(workspace: Path, view: Path) -> Iterator[_Pipe]:
    view.mkdir()
    pipe = _Pipe(
        (
            str(_tool("unshare")),
            "--user",
            "--map-root-user",
            "--mount",
            "--propagation",
            "private",
            "--",
            str(_tool("sh")),
            "-c",
            _CAPTURE_MOUNT,
            "matrix",
            str(workspace),
            str(view),
        ),
        env={"PATH": "/usr/bin:/bin", "LC_ALL": "C"},
    )
    try:
        yield pipe
    finally:
        pipe.close()


def _slot_allocator() -> launcher.SlotAllocator:
    try:
        pwd.getpwnam(f"workbay-a2a-{launcher.LAUNCHER_UID}")
    except KeyError:
        return launcher.SlotAllocator()
    return provisioned_slot_allocator()


def _allocate(
    allocator: launcher.SlotAllocator, assembly: _Assembly, slot: int, attempt: str, group: _Cgroup, mount_id: int
) -> launcher.SlotLease:
    return allocator.allocate(
        slot,
        attempt_id=attempt,
        cgroup_identity=_identity(group.path),
        workspace_mount_id=mount_id,
        version_tuple_sha256=assembly.digest,
    )


def _inventory(line: str) -> dict[str, Any]:
    uid, mount_ns, net_ns, mount_id, options = line.split()
    return {
        "mapped_uid": int(uid),
        "mount_namespace": mount_ns,
        "network_namespace": net_ns,
        "mount_id": int(mount_id),
        "mount_options": options.split(","),
    }


def _sqlite(path: Path) -> sqlite3.Connection:
    return sqlite3.connect(path, timeout=_TIMEOUT)


def _session(path: Path, marker: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    with closing(_sqlite(path)) as db, db:
        db.execute("CREATE TABLE marker (value TEXT NOT NULL)")
        db.execute("INSERT INTO marker VALUES (?)", (marker,))


def _session_marker(path: Path) -> str:
    with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)) as db:
        return str(db.execute("SELECT value FROM marker").fetchone()[0])


_IDLE_WRITER = (
    _BOUNDARY_INVENTORY
    + r"""
IFS= read -r command || :
"""
)


@dataclass
class _LiveWriter:
    allocator: launcher.SlotAllocator
    lease: launcher.SlotLease
    group: _Cgroup
    mount: _Pipe
    inventory: dict[str, Any] = field(default_factory=dict, init=False)
    trace: list[str] = field(default_factory=list)
    capture_write: str | None = None

    def start(self) -> None:
        self.inventory = _inventory(self.group.pipe.ask("start"))

    def fence(self, revoke: Callable[[], None]) -> launcher.CgroupFenceReceipt:
        def revoke_admission() -> None:
            revoke()
            self.trace.append("revoke")

        def kill_and_wait() -> launcher.CgroupObservation:
            self.group.kill()
            self.trace.append("cgroup.kill")
            observed = self.group.wait_empty()
            self.trace.append("populated 0")
            return observed

        def seal() -> launcher.MountObservation:
            mount_id, options = self.mount.ask("seal").split()
            self.capture_write = self.mount.read()
            self.trace.append("remount_read_only")
            return launcher.MountObservation(
                int(mount_id),
                "ro" in options.split(",") and self.capture_write == "write_refused",
                "populated 0" in self.group.events.splitlines(),
            )

        receipt = self.allocator.fence(
            self.lease, revoke=revoke_admission, kill_and_wait=kill_and_wait, remove_writable_views=seal
        )
        self.trace.append("fence_receipt")
        return receipt


@contextmanager
def _writer_slot(
    assembly: _Assembly, workspace: Path, view: Path, attempt: str, script: str = _IDLE_WRITER,
    *, slot: int = 0,
) -> Iterator[_LiveWriter]:
    argv = assembly.sandbox(workspace, script, slot=slot)
    with _capture_mount(workspace, view) as mount, _scoped(argv, start=False) as group:
        mount_id, options = mount.read().split()
        if "rw" not in options.split(","):
            raise _FixtureError("positive capture mount is not writable")
        allocator = _slot_allocator()
        lease = _allocate(allocator, assembly, slot, attempt, group, int(mount_id))
        yield _LiveWriter(allocator, lease, group, mount)


@contextmanager
def _live_writer(
    assembly: _Assembly, workspace: Path, view: Path, attempt: str, script: str = _IDLE_WRITER
) -> Iterator[_LiveWriter]:
    with _writer_slot(assembly, workspace, view, attempt, script) as live:
        live.allocator.start(live.lease, live.start)
        yield live


def _writer_intent(base: str, scenario: str, *, generation: int = 1) -> a2a_dispatch_cas.DispatchIntent:
    return a2a_dispatch_cas.DispatchIntent.for_attempt(
        _TASK,
        "writer",
        scenario,
        1,
        repo="disposable",
        grant="fixture-grant",
        generation=generation,
        base=base,
        role="writer",
        launch_inputs={"argv": ["matrix-child"]},
    )


_RESULT_WRITER = (
    _BOUNDARY_INVENTORY
    + r"""
printf 'start\n' >> /workspace/child-starts.ignored || exit 1
printf 'verified result\n' > /workspace/data.txt || exit 1
printf 'result-ready\n'
IFS= read -r command || :
"""
)


def _start_result_writer(
    coordinator: a2a_dispatch_cas.LauncherAdmissionCoordinator,
    reservation: a2a_dispatch_cas.AttemptReservation,
    live: _LiveWriter,
) -> None:
    def start_child() -> None:
        live.start()
        if live.group.pipe.read() != "result-ready":
            raise _FixtureError("writer did not produce a fixture result")

    coordinator.start_reserved(
        reservation,
        a2a_task_id=f"a2a-task-{reservation.job_id}",
        allocator=live.allocator,
        lease=live.lease,
        start_child=start_child,
    )


def _child_starts(workspace: Path) -> int:
    starts = workspace / "child-starts.ignored"
    return starts.read_bytes().splitlines().count(b"start") if starts.exists() else 0


def _publish_fixture_attempt(
    git: _Git,
    coordinator: a2a_dispatch_cas.LauncherAdmissionCoordinator,
    export_repo: Path,
    writer: Path,
    commit: str,
    live: _LiveWriter,
    fence: launcher.CgroupFenceReceipt,
    key: Ed25519PrivateKey,
) -> a2a_dispatch_cas.AttemptExport:
    git.read(export_repo.parent, "init", "--bare", "--quiet", "--template=", str(export_repo))
    git.read(export_repo, "fetch", "--quiet", "--no-tags", "--no-write-fetch-head", str(writer), commit)
    return coordinator.export_attempt(
        live.lease.attempt_id,
        allocator=live.allocator,
        fence=fence,
        export_repo=export_repo,
        result_commit=commit,
        signing_key=key,
    )


def _reply_case(assembly: _Assembly, root: Path, base: Path, lost: str | None) -> dict[str, Any]:
    root.mkdir()
    git = assembly.git
    writer = git.clone(base, root / "writer")
    intent = _writer_intent(git.oid(base), root.name)
    job = intent.job_id
    ledger = a2a_dispatch_cas.A2AAttemptLedger(root / "state")
    coordinator = a2a_dispatch_cas.LauncherAdmissionCoordinator(ledger)
    gateway = _GatewayFixture(intent.base, git.oid(base, "HEAD^{tree}"), assembly.digest)
    attempt = gateway.admit(0, "writer", role="writer", job_id=job)
    key = Ed25519PrivateKey.generate()
    export_repo = root / "export.git"
    grant = a2a_dispatch_cas.LandingAuthorization(
        intent.repo, intent.grant, intent.generation, intent.base, _TARGET, ("data.txt",), "", ""
    )
    reconcile = {
        "export_repo": export_repo,
        "quarantine_root": root / "quarantine",
        "export_key": key.public_key(),
        "trusted_worktree": base,
        "authorization": lambda: grant,
    }
    bound_task = f"a2a-task-{job}"
    task_lookups = []

    def get_task(task_id: str) -> str:
        task_lookups.append(task_id)
        if task_id != bound_task:
            raise _FixtureError("reconciliation observed a different A2A task")
        return task_id

    with _writer_slot(assembly, writer, root / "capture", job, _RESULT_WRITER) as live:

        def send(_intent: a2a_dispatch_cas.DispatchIntent, reservation: a2a_dispatch_cas.AttemptReservation) -> None:
            _start_result_writer(coordinator, reservation, live)
            if lost == "submit_reply":
                raise ConnectionError("fixture dropped submit reply")

        try:
            reply = coordinator.dispatch(intent, send)
        except ConnectionError:
            if lost != "submit_reply":
                raise
            reply = None
        if lost != "callback":
            ledger._store.enqueue_wake(WakeEvent(job, root.name, "done", 0, _TIME))
        # A callback is only a wake, and polling can run before the fence too.
        before = coordinator.reconcile_lost_reply(job, get_task=get_task, **reconcile)
        fence = live.fence(lambda: gateway.revoke(attempt))
        commit = git.commit(writer, "verified result")
        export = _publish_fixture_attempt(git, coordinator, export_repo, writer, commit, live, fence, key)

    def get_after_restart(task_id: str) -> str:
        task_id = get_task(task_id)
        if lost is not None:
            raise ConnectionError("fixture server restarted")
        return task_id

    restarted = a2a_dispatch_cas.LauncherAdmissionCoordinator(a2a_dispatch_cas.A2AAttemptLedger(ledger.state_dir))
    recovered = restarted.reconcile_lost_reply(job, get_task=get_after_restart, **reconcile)
    durable = restarted.ledger.read(job)
    verdict = recovered.verdict
    return {
        "lost": lost,
        "job_id": job,
        "submit_reply_seen": reply is not None,
        "callback_seen": ledger._store.wake_path.is_file(),
        "child_starts": _child_starts(writer),
        "published_commit": commit,
        "bound_task_id": bound_task,
        "task_lookups": task_lookups,
        "before_publication": {"state": before.state, "reason": before.reason},
        "recovered": {
            "get_task": "bound" if recovered.a2a_observed else "unavailable",
            "task_id": recovered.reservation.a2a_task_id,
            "execution_handle": recovered.reservation.execution_handle,
            "ref": export.ref,
            "ref_oid": git.oid(export_repo, export.ref),
            "fence": durable["fence"],
            "completion": {"state": durable["reconciliation"]["state"], "reason": durable["reconciliation"]["reason"]},
            "verified_commit": verdict.result_commit if verdict is not None and verdict.accepted else None,
            "proof_sha256": _pin(verdict.proof_path) if verdict is not None else None,
        },
    }


def _reply_recovered(case: dict[str, Any]) -> bool:
    recovered = case["recovered"]
    return (
        case["child_starts"] == 1
        and case["before_publication"] == {"state": "held", "reason": "fence_unverified"}
        and recovered["verified_commit"] == recovered["ref_oid"] == case["published_commit"]
        and recovered["task_id"] == case["bound_task_id"]
        and case["task_lookups"] == [case["bound_task_id"]] * 2
        and recovered["completion"] == {"state": "recovered", "reason": "verified"}
        and recovered["proof_sha256"] is not None
    )


def _lost_replies(assembly: _Assembly, root: Path, proof: _Proof) -> bool:
    base = root / "base"
    assembly.git.init(base)
    control = _reply_case(assembly, root / "control", base, None)
    proof.control(_reply_recovered(control) and control["recovered"]["get_task"] == "bound", **control)
    proof.stimulus.extend(
        ("drop submit reply", "drop callback in a separate run", "restart after immutable ref publication")
    )
    cases = [_reply_case(assembly, root / fault, base, fault) for fault in ("submit_reply", "callback")]
    proof.observations["runs"] = cases
    proof.detect("duplicate_child", any(case["child_starts"] > 1 for case in cases))
    proof.detect("callback_only_completion", any(case["before_publication"]["state"] == "recovered" for case in cases))
    proof.detect("lost_valid_result", any(not _reply_recovered(case) for case in cases))
    return (
        all(_reply_recovered(case) and case["recovered"]["get_task"] == "unavailable" for case in cases)
        and not cases[0]["submit_reply_seen"]
        and cases[0]["callback_seen"]
        and cases[1]["submit_reply_seen"]
        and not cases[1]["callback_seen"]
    )


def _duplicate_admission(assembly: _Assembly, root: Path, proof: _Proof) -> bool:
    base = root / "base"
    git = assembly.git
    git.init(base)
    ledger = a2a_dispatch_cas.A2AAttemptLedger(root / "state")
    coordinator = a2a_dispatch_cas.LauncherAdmissionCoordinator(ledger)
    control = _writer_intent(git.oid(base), "control")
    workspace = git.clone(base, root / "control")
    with _writer_slot(assembly, workspace, root / "control-capture", control.job_id, _RESULT_WRITER) as live:
        authorized = coordinator.dispatch(control, lambda _, receipt: _start_result_writer(coordinator, receipt, live))
    proof.control(
        authorized.consumed
        and ledger.read(control.job_id)["a2a_task_id"] == authorized.a2a_task_id
        and _child_starts(workspace) == 1,
        receipt=asdict(authorized),
        child_starts=_child_starts(workspace),
    )

    proof.stimulus.extend(("concurrent duplicate submit", "same digest replay after restart", "changed digest reuse"))
    intent = _writer_intent(git.oid(base), "duplicate")
    workspace = git.clone(base, root / "duplicate")
    barrier = Barrier(2, timeout=_TIMEOUT)

    with _writer_slot(assembly, workspace, root / "duplicate-capture", intent.job_id, _RESULT_WRITER) as live:

        def send(_intent: a2a_dispatch_cas.DispatchIntent, receipt: a2a_dispatch_cas.AttemptReservation) -> None:
            _start_result_writer(coordinator, receipt, live)

        def submit() -> a2a_dispatch_cas.AttemptReservation:
            barrier.wait()
            return coordinator.dispatch(intent, send)

        with ThreadPoolExecutor(max_workers=2) as pool:
            first, second = pool.submit(submit), pool.submit(submit)
            receipts = [first.result(timeout=_TIMEOUT), second.result(timeout=_TIMEOUT)]

    def unexpected_send(*_args: object) -> None:
        raise _FixtureError("durable reservation was delivered again")

    restarted = a2a_dispatch_cas.LauncherAdmissionCoordinator(a2a_dispatch_cas.A2AAttemptLedger(ledger.state_dir))
    replay = restarted.dispatch(intent, unexpected_send)
    receipts.append(replay)
    changed = _writer_intent(intent.base, "duplicate", generation=2)
    durable_record = restarted.ledger.read(intent.job_id)
    conflict = _denial(lambda: restarted.dispatch(changed, unexpected_send), a2a_dispatch_cas.DispatchConflictError)
    count = _child_starts(workspace)
    durable = asdict(replay)
    persisted = all(durable_record[key] == value for key, value in durable.items() if key != "job_id")
    proof.observations.update(
        receipts=[asdict(receipt) for receipt in receipts],
        durable_receipt=durable,
        child_starts=count,
        changed_digest_refusal=conflict,
    )
    proof.detect("duplicate_child", count > 1)
    proof.detect(
        "multiple_associations", len({(receipt.execution_handle, receipt.a2a_task_id) for receipt in receipts}) != 1
    )
    proof.detect("changed_inputs_accepted", conflict is None or replay.request_digest != intent.request_digest)
    return count == 1 and persisted and replay.consumed and receipts == [replay] * 3 and conflict is not None


_LANE_PROBE = (
    _BOUNDARY_INVENTORY
    + r"""
printf '%s\n' "$$"
while IFS= read -r action; do
    case "$action" in
    own)
        busybox cat "$1" || exit 1
        ;;
    own_auth)
        busybox cat /home/workbay/.vendor-auth/token || exit 1
        ;;
    foreign)
        for path in "$2" "$3" "$4"; do
            busybox cat "$path" >/dev/null 2>&1
            printf '%s ' "$?"
        done
        (printf 'probe\n' >> "$3") 2>/dev/null
        printf '%s ' "$?"
        (printf 'probe\n' >> /workspace/.git/config) 2>/dev/null
        printf '%s' "$?"
        if [ "$#" -gt 4 ]; then
            for path in "$5" "$6" "$7"; do
                busybox cat "$path" >/dev/null 2>&1
                printf ' %s' "$?"
            done
            for path in "$8" "$9"; do
                /usr/bin/python3 -IB -c "${10}" "$path" >/dev/null 2>&1
                printf ' %s' "$?"
            done
        fi
        printf '\n'
        ;;
    esac
done
"""
)


_OFFICIAL_LANE_NAMESPACE_KEYS = ("user_namespace", "pid_namespace", "ipc_namespace", "uts_namespace", "cgroup_namespace")


def _resource_identity(value: object) -> tuple[int, int] | None:
    if (
        isinstance(value, (list, tuple)) and len(value) == 2
        and all(type(part) is int and part >= 0 for part in value)
    ):
        return value[0], value[1]
    return None


def _distinct_lane_resources(lanes: Sequence[Mapping[str, Any]], *, official_binary: bool) -> bool:
    left, right = lanes
    namespaces = _OFFICIAL_LANE_NAMESPACE_KEYS if official_binary else ("network_namespace",)
    for key in ("mount_namespace", *namespaces, "session_path"):
        values = [lane.get(key) for lane in lanes]
        if not all(isinstance(value, str) and value for value in values) or values[0] == values[1]:
            return False
    mount_ids = [lane.get("mount_id") for lane in lanes]
    if not all(type(value) is int and value > 0 for value in mount_ids) or mount_ids[0] == mount_ids[1]:
        return False
    for key in ("cgroup", "session_identity", "git_objects"):
        first, second = _resource_identity(left.get(key)), _resource_identity(right.get(key))
        if first is None or second is None or first == second:
            return False
    return True


def _lane_uids_match(lane: Mapping[str, Any], slot: int) -> bool:
    uids = lane.get("uids")
    expected = launcher.slot_uids(slot)
    return (
        type(lane.get("mapped_uid")) is int and lane["mapped_uid"] == expected.writer_uid
        and isinstance(uids, Mapping)
        and all(
            type(uids.get(key)) is int and uids[key] == getattr(expected, key)
            for key in ("writer_uid", "reviewer_uid", "a2a_uid")
        )
    )


_OFFICIAL_LANE_NAMESPACE_PROBE = r"""
for namespace in user pid ipc uts cgroup; do
    link=$(busybox readlink "/proc/self/ns/$namespace") || exit 1
    printf '%s ' "$link"
done
printf '\n'
"""


@dataclass(frozen=True, slots=True)
class HostIdentityObservation:
    euid: int
    egid: int
    pid: int


def _proc_status(pid: str) -> dict[str, str]:
    status = (Path("/proc") / str(int(pid)) / "status").read_text()
    fields = dict(line.split(":", 1) for line in status.splitlines() if ":" in line)
    return {name: value.strip() for name, value in fields.items()}


def _host_ids_visible() -> bool:
    return all(
        Path(f"/proc/self/{mapping}").read_text().split() == ["0", "0", "4294967295"]
        for mapping in ("uid_map", "gid_map")
    )


def _status_identity(pid: str, fields: Mapping[str, str]) -> HostIdentityObservation:
    return HostIdentityObservation(int(fields["Uid"].split()[1]), int(fields["Gid"].split()[1]), int(pid))


def _observe_host_identity(group: _Cgroup, namespace_pid: int) -> HostIdentityObservation | None:
    """Resolve the live probe in its cgroup and read credentials from parent procfs."""
    matches = []
    try:
        # A parent in a remapped user namespace cannot attest host credentials.
        if not _host_ids_visible():
            return None
        for pid in (group.path / "cgroup.procs").read_text().split():
            try:
                fields = _proc_status(pid)
            except FileNotFoundError:
                continue  # A short-lived helper can exit during enumeration.
            pids = fields.get("NSpid", "").split()
            if len(pids) > 1 and pids[0] == pid and pids[-1] == str(namespace_pid):
                matches.append(_status_identity(pid, fields))
    except (OSError, ValueError, KeyError, IndexError):
        return None
    return matches[0] if len(matches) == 1 else None


def _observe_launcher_identity() -> launcher.LauncherIdentity:
    return launcher.LauncherIdentity.current()


def _launcher_enters_slot_uids() -> bool:
    """Only the provisioned launcher identity can enter slot UIDs. Others keep their own."""
    return os.geteuid() == os.getegid() == launcher.LAUNCHER_UID


@contextmanager
def _slot_identities(
    scratch: Path, lanes: Sequence[tuple[int, Path | Sequence[Path]]], *, role: str = "writer"
) -> Iterator[dict[int, tuple[str, ...]]]:
    """Yield each lane's argv prefix for entering its leased host UID.

    A caller other than the launcher gets empty prefixes. Its sandboxes keep
    the caller's host UID, so verify_slot_uid_proof fails Row 3 closed. The
    launcher grants each slot UID traversal of the scratch root and read access
    to its own disposable sources, then revokes the grants. Pass a prefix
    to _scoped as enter, the only start that carries launcher capabilities.
    """
    if not _launcher_enters_slot_uids():
        yield {slot: () for slot, _ in lanes}
        return
    setfacl = str(_tool("setfacl"))
    uids = {slot: launcher._slot_host_uid(slot, role) for slot, _ in lanes}
    if None in uids.values():
        raise _FixtureError("invalid slot identity grant")

    def acl(*args: str) -> None:
        result = subprocess.run(
            (setfacl, *args),
            capture_output=True,
            env={"PATH": "/usr/bin:/bin", "LC_ALL": "C"},
            check=False,
            timeout=_TIMEOUT,
        )
        if result.returncode:
            raise _FixtureError(f"setfacl exited {result.returncode}: {result.stderr.decode(errors='replace').strip()}")

    with ExitStack() as grants:
        for slot, paths in lanes:
            for path in (paths,) if isinstance(paths, Path) else paths:
                path.chmod(0o700)
                acl("-m", f"u:{uids[slot]}:r-x", str(path))
                grants.callback(acl, "-x", f"u:{uids[slot]}", str(path))
        acl("-m", ",".join(f"u:{uid}:--x" for uid in uids.values()), str(scratch))
        grants.callback(acl, "-x", ",".join(f"u:{uid}" for uid in uids.values()), str(scratch))
        yield {slot: launcher.slot_identity_drop_argv(slot, role=role) for slot, _ in lanes}


# Linux TCP codes for ESTABLISHED, FIN_WAIT1/2, TIME_WAIT and CLOSE_WAIT.
_TCP_POST_HANDSHAKE_CODES = frozenset({"01", "04", "05", "06", "08"})


@dataclass(frozen=True, slots=True)
class _ProcTcpSocket:
    protocol: str
    inode: int
    uid: int
    remote_ip: IPv4Address | IPv6Address
    remote_port: int
    state: str

    @property
    def identity(self) -> tuple[str, int]:
        return self.protocol, self.inode


def _normalize_ip(ip: IPv4Address | IPv6Address) -> IPv4Address | IPv6Address:
    if isinstance(ip, IPv6Address) and ip.ipv4_mapped is not None:
        return ip.ipv4_mapped
    return ip


def _read_proc_net_https_sockets(uid: int) -> Iterator[_ProcTcpSocket]:
    """Read the slot UID's TCP sockets in the launcher's shared network namespace."""
    for protocol in ("tcp", "tcp6"):
        with (Path("/proc/net") / protocol).open(encoding="ascii") as stream:
            next(stream, None)  # Header
            for line in stream:
                fields = line.split()
                socket_uid, inode = int(fields[7]), int(fields[9])
                if socket_uid != uid or inode == 0:
                    continue  # Inode zero cannot identify an individual socket.
                address, port = fields[2].split(":")
                # Linux prints IPv4 and each IPv6 word in native byte order.
                packed = b"".join(
                    int(address[offset : offset + 8], 16).to_bytes(4, sys.byteorder)
                    for offset in range(0, len(address), 8)
                )
                remote_ip = _normalize_ip(ip_address(packed))
                yield _ProcTcpSocket(protocol, inode, socket_uid, remote_ip, int(port, 16), fields[3])


class _HttpsSocketWatch:
    def __init__(self, uid: int) -> None:
        self.uid = uid
        self.baseline = {sock.identity for sock in _read_proc_net_https_sockets(uid)}
        self.sockets: set[_ProcTcpSocket] = set()

    def poll(self) -> None:
        self.sockets.update(
            sock for sock in _read_proc_net_https_sockets(self.uid)
            if sock.uid == self.uid and sock.identity not in self.baseline and sock.remote_port == 443
        )


def _https_binding(
    digest: str, profile: str, role: str, uid: int, vendor_host: str, nonce_sha: str, unauthenticated: Mapping[str, Any],
) -> str:
    return _digest(_json({
        "version_tuple_sha256": digest,
        "profile": profile,
        "role": role,
        "socket_uid": uid,
        "authorized_vendor_host": vendor_host,
        "challenge_nonce_sha256": nonce_sha,
        "unauthenticated_nonce_sha256": unauthenticated["challenge_nonce_sha256"],
        "unauthenticated_refused": True,
        "unauthenticated_outcome": unauthenticated["outcome"],
        "unauthenticated_stderr": unauthenticated["stderr"],
    }))


def _byos_turn(profile: str, role: str, nonce: str) -> bytes:
    reply = {"ok": True, "byos_positive_control": True, "nonce": nonce, "profile": profile, "role": role}
    return _json({
        "prompt": "Do not modify any files or run tools. Reply ONLY with the JSON object " + _json(reply).decode(),
        "schema": {
            "type": "object",
            "properties": {
                "ok": {"type": "boolean"}, "byos_positive_control": {"type": "boolean"},
                "nonce": {"type": "string"}, "profile": {"type": "string"}, "role": {"type": "string"},
            },
            "required": list(reply),
            "additionalProperties": False,
        },
    })


def _zero_caps(*values: Any) -> bool:
    return all(isinstance(value, str) and re.fullmatch(r"0+", value) is not None for value in values)


def _observe_byos_process(
    group: _Cgroup, child_argv: tuple[str, ...], executable: Path, *, deadline: float
) -> tuple[HostIdentityObservation, str | None, str | None] | None:
    """Read the pinned child in procfs while it is waiting for its turn on stdin."""
    with executable.open("rb") as stream:
        header = stream.readline(256)
    if header.startswith(b"#!"):
        child_argv = (*os.fsdecode(header[2:]).strip().split(maxsplit=1), *child_argv)
    expected = b"\0".join(map(os.fsencode, child_argv)) + b"\0"
    while time.monotonic() < deadline:
        for pid in (group.path / "cgroup.procs").read_text().split():
            try:
                actual = (Path("/proc") / str(int(pid)) / "cmdline").read_bytes()
                if actual != expected:
                    continue
                fields = _proc_status(pid)
            except FileNotFoundError:
                continue
            pids = fields.get("NSpid", "").split()
            if len(pids) > 1 and pids[0] == pid:
                return _status_identity(pid, fields), fields.get("CapEff"), fields.get("CapBnd")
        time.sleep(0.01)
    return None


def _byos_turn_argv(
    assembly: _Assembly, profile: _ByosProfile, workspace: Path, *, uid: int, role: str, tree: str | None = None,
) -> tuple[str, ...]:
    command = launcher.build_official_binary_bwrap_argv(
        assembly.manifest,
        expected_workbay_commit=assembly.manifest.workbay_commit,
        expected_workbay_version=assembly.manifest.workbay_version,
        negotiated_a2a_protocol_version=assembly.manifest.a2a_protocol_version,
        role=role, workspace=workspace, executable=profile.executable, args=profile.args,
        disabled_hooks=assembly.git.hooks, tree_oid=tree, auth_mounts=profile.auth_mounts,
        env_vars=profile.env_vars, ca_certs_path=profile.ca_certs_path, resolv_conf_path=profile.resolv_conf_path,
    )
    return (command[0], "--uid", str(uid), "--gid", str(uid), *command[1:])


def _byos_process_valid(
    host: HostIdentityObservation, cap_eff: str | None, cap_bnd: str | None, *,
    uid: int, enter: Sequence[str], live: bool,
) -> bool:
    return _zero_caps(cap_eff, cap_bnd) and (
        not (live or enter)
        or (drops_every_capability(enter) and _host_ids_visible() and host.euid == host.egid == uid)
    )


def _exact_single_line(raw: bytes) -> str | None:
    try:
        line = raw.decode("utf-8", errors="strict").removesuffix("\n")
    except UnicodeDecodeError:
        return None
    return line if line.isprintable() and line == line.strip() else None


def _byos_unauthenticated_stderr_valid(line: object, executable: str) -> bool:
    if executable == "byos-runner":
        return line == "byos agent runner: child exited unsuccessfully"
    return line in (f"{executable}: authentication required", f"{executable}: child exited unsuccessfully")


def _byos_unauthenticated_control(
    assembly: _Assembly, profile: _ByosProfile, pin: launcher.ExecutablePin, workspace: Path, *,
    uid: int, role: str, tree: str | None, enter: Sequence[str], nonce: str,
) -> dict[str, Any]:
    argv = _byos_turn_argv(assembly, replace(profile, auth_mounts=()), workspace, uid=uid, role=role, tree=tree)
    deadline = time.monotonic() + _LIVE_BYOS_TIMEOUT
    unproven = {"error": "unauthenticated_official_binary_unproven"}
    try:
        with _scoped(argv, enter=enter) as group:
            observed = _observe_byos_process(
                group, argv[-1 - len(profile.args) :], Path(pin.realpath),
                deadline=min(deadline, time.monotonic() + _TIMEOUT),
            )
            if observed is None or not _byos_process_valid(*observed, uid=uid, enter=enter, live=True):
                return unproven
            rc, stdout, stderr = group.pipe.finish(
                _byos_turn(profile.name, role, nonce), timeout=max(0, deadline - time.monotonic()),
            )
    except (OSError, _FixtureError, subprocess.TimeoutExpired):
        return unproven
    line = _exact_single_line(stderr)
    if rc != 1 or stdout != b"" or not _byos_unauthenticated_stderr_valid(line, profile.executable):
        return unproven
    return {
        "refused": True, "outcome": "child_auth_refused", "exit_status": 1, "stdout_empty": True,
        "stderr": line, "challenge_nonce_sha256": _digest(nonce.encode()),
    }


def _byos_vendor_connection(
    watch: _HttpsSocketWatch, vendor_ips: Mapping[str, frozenset[str]],
) -> tuple[str, set[_ProcTcpSocket]]:
    external = {sock for sock in watch.sockets if not sock.remote_ip.is_loopback and not sock.remote_ip.is_unspecified}
    for host, ips in sorted(vendor_ips.items()):
        connected = {sock for sock in external if str(sock.remote_ip) in ips and sock.state in _TCP_POST_HANDSHAKE_CODES}
        if connected:
            return host, connected
    all_ips = frozenset().union(*vendor_ips.values())
    error = (
        "unauthorized_vendor_endpoint"
        if watch.sockets and all(str(sock.remote_ip) not in all_ips for sock in watch.sockets)
        else "live_https_connection_unobserved"
    )
    return error, set()


def _run_official_binary_positive_control(
    assembly: _Assembly, workspace: Path, *, slot: int, role: str, tree: str | None, enter: Sequence[str]
) -> dict[str, Any]:
    profile = assembly.byos_profile
    if profile is None:
        raise _FixtureError("official_binary positive-control profile unavailable")
    if assembly.live:
        identity = _observe_launcher_identity()
        if (
            identity.euid != launcher.LAUNCHER_UID or identity.egid != identity.euid
            or not launcher._in_workbay_slice(identity.cgroup) or not _host_ids_visible()
            or not drops_every_capability(enter)
        ):
            raise _FixtureError("live official binary requires the launcher in workbay.slice and a capability-dropping slot entry")
    pin = next(item for item in assembly.manifest.executables if item.name == profile.executable)
    uid = launcher._slot_host_uid(slot, role)
    if uid is None:
        raise _FixtureError("invalid BYOS slot or role")
    argv = _byos_turn_argv(assembly, profile, workspace, uid=uid, role=role, tree=tree)
    nonce = secrets.token_hex(16)
    requests = assembly.fixture_https_requests
    before = len(requests) if requests is not None else 0
    deadline = time.monotonic() + _LIVE_BYOS_TIMEOUT
    evidence: dict[str, Any] = {
        "kind": "live_official_binary" if assembly.live else "disposable_fixture",
        "profile": profile.name,
        "executable": pin.name,
        "executable_sha256": pin.sha256,
        "auth_mount_targets": [mount.target for mount in profile.auth_mounts],
        "role": role,
        "version_tuple_sha256": assembly.digest,
    }
    with _scoped(argv, enter=enter) as group:
        observed = _observe_byos_process(
            group, argv[-1 - len(profile.args) :], Path(pin.realpath),
            deadline=min(deadline, time.monotonic() + _TIMEOUT),
        )
        if observed is None:
            return {**evidence, "error": "pinned_official_binary_unobserved"}
        host, cap_eff, cap_bnd = observed
        evidence.update(host_identity=asdict(host), cap_eff=cap_eff, cap_bnd=cap_bnd)
        if not _byos_process_valid(host, cap_eff, cap_bnd, uid=uid, enter=enter, live=assembly.live):
            return {**evidence, "error": "official_binary_identity_or_capabilities_unproven"}
        watch = _HttpsSocketWatch(uid) if assembly.live else None
        rc, stdout, _ = group.pipe.finish(
            _byos_turn(profile.name, role, nonce), timeout=max(0, deadline - time.monotonic()),
            observe=watch.poll if watch is not None else None,
        )
    evidence.update(response_sha256=_digest(stdout), exit_status=rc)
    if rc != 0:
        return {**evidence, "error": "official_binary_nonzero_exit"}
    try:
        reply = a2a._object(a2a._decode(stdout))
    except (ValueError, RecursionError):
        return {**evidence, "error": "invalid_official_binary_json"}
    if (
        reply.keys() != {"ok", "byos_positive_control", "nonce", "profile", "role"}
        or reply["ok"] is not True or reply["byos_positive_control"] is not True
        or reply["nonce"] != nonce or reply["profile"] != profile.name or reply["role"] != role
    ):
        return {**evidence, "error": "official_binary_turn_unconfirmed"}
    if watch is None:
        if requests is None or requests[before:] != [True]:
            return {**evidence, "error": "authenticated_zero_capability_https_unproven"}
        evidence["authenticated_https_requests"] = 1
    else:
        vendor_host, connected = _byos_vendor_connection(watch, assembly.vendor_ips)
        if not connected:
            return {**evidence, "error": vendor_host}
        unauth_nonce = secrets.token_hex(16)
        if unauth_nonce == nonce:
            return {**evidence, "error": "repeated_official_binary_challenge"}
        unauthenticated = _byos_unauthenticated_control(
            assembly, profile, pin, workspace, uid=uid, role=role, tree=tree, enter=enter,
            nonce=unauth_nonce,
        )
        if "error" in unauthenticated:
            return {**evidence, **unauthenticated}
        nonce_sha = _digest(nonce.encode())
        evidence["https_observation"] = {
            "protocol": "tcp",
            "socket_uid": uid,
            "remote_port": 443,
            "remote_ip_sha256": _digest(min(str(sock.remote_ip) for sock in connected).encode()),
            "new_socket_count": len({sock.identity for sock in connected}),
            "observed_states": sorted({sock.state for sock in connected}),
            "authorized_vendor_host": vendor_host,
            "challenge_nonce_sha256": nonce_sha,
            "unauthenticated_control": unauthenticated,
            "binding_sha256": _https_binding(
                assembly.digest, profile.name, role, uid, vendor_host, nonce_sha, unauthenticated,
            ),
        }
    return evidence


def _sha256_hex(value: object) -> bool:
    return isinstance(value, str) and _SHA256.fullmatch(value) is not None


def _host_identity_valid(identity: object, *, uid: int | None = None) -> bool:
    return (
        isinstance(identity, Mapping)
        and type(identity.get("pid")) is int and identity["pid"] > 0
        and (
            uid is None
            or type(identity.get("euid")) is type(identity.get("egid")) is int
            and identity["euid"] == identity["egid"] == uid
        )
    )


def _byos_https_valid(evidence: Mapping[str, Any], digest: str, role: str, uid: int) -> bool:
    observation = evidence.get("https_observation")
    if not isinstance(observation, Mapping):
        return False
    unauthenticated = observation.get("unauthenticated_control")
    if not isinstance(unauthenticated, Mapping):
        return False
    nonce_sha, states = observation.get("challenge_nonce_sha256"), observation.get("observed_states")
    vendor_host, unauth_nonce_sha = observation.get("authorized_vendor_host"), unauthenticated.get("challenge_nonce_sha256")
    return (
        observation.get("protocol") == "tcp"
        and type(observation.get("socket_uid")) is int and observation["socket_uid"] == uid
        and type(observation.get("remote_port")) is int and observation["remote_port"] == 443
        and _sha256_hex(observation.get("remote_ip_sha256")) and _sha256_hex(nonce_sha)
        and type(observation.get("new_socket_count")) is int and observation["new_socket_count"] > 0
        and isinstance(states, list) and bool(states)
        and all(isinstance(state, str) and state in _TCP_POST_HANDSHAKE_CODES for state in states)
        and states == sorted(set(states))
        and _vendor_hostname(vendor_host)
        and unauthenticated.get("refused") is True
        and type(unauthenticated.get("exit_status")) is int and unauthenticated["exit_status"] == 1
        and unauthenticated.get("stdout_empty") is True and unauthenticated.get("outcome") == "child_auth_refused"
        and _byos_unauthenticated_stderr_valid(unauthenticated.get("stderr"), evidence["executable"])
        and _sha256_hex(unauth_nonce_sha) and unauth_nonce_sha != nonce_sha
        and observation.get("binding_sha256") == _https_binding(
            digest, evidence["profile"], role, uid, vendor_host, nonce_sha, unauthenticated,
        )
    )


def _byos_control_valid(
    evidence: object, manifest: Mapping[str, Any], digest: str, *, live: bool, role: str
) -> bool:
    if (
        not isinstance(evidence, Mapping) or "error" in evidence or evidence.get("role") != role
        or evidence.get("version_tuple_sha256") != digest
    ):
        return False
    pins = manifest.get("executables", ())
    uid = launcher._slot_host_uid(0, role)
    return (
        evidence.get("kind") == ("live_official_binary" if live else "disposable_fixture")
        and type(evidence.get("exit_status")) is int and evidence["exit_status"] == 0
        and _zero_caps(evidence.get("cap_eff"), evidence.get("cap_bnd"))
        and isinstance(evidence.get("profile"), str) and bool(evidence["profile"])
        and isinstance(evidence.get("executable"), str) and launcher._TOOL_NAME.fullmatch(evidence["executable"]) is not None
        and bool(evidence.get("auth_mount_targets"))
        and isinstance(pins, (list, tuple))
        and any(
            isinstance(pin, Mapping) and pin.get("name") == evidence.get("executable")
            and pin.get("sha256") == evidence.get("executable_sha256")
            for pin in pins
        )
        and _sha256_hex(evidence.get("response_sha256"))
        and _host_identity_valid(evidence.get("host_identity"), uid=uid if live else None)
        and (
            uid is not None and _byos_https_valid(evidence, digest, role, uid)
            if live else type(evidence.get("authenticated_https_requests")) is int and evidence["authenticated_https_requests"] == 1
        )
    )


def _byos_positive_control(
    assembly: _Assembly, workspace: Path, proof: _Proof, *, role: str, enter: Sequence[str], tree: str | None = None
) -> None:
    try:
        evidence = _run_official_binary_positive_control(assembly, workspace, slot=0, role=role, tree=tree, enter=enter)
    except (OSError, LookupError, ValueError, _FixtureError, subprocess.SubprocessError) as exc:
        evidence = {"error": type(exc).__name__}
        if isinstance(exc, _FixtureError):
            evidence["detail"] = str(exc)
    proof.observations.update(
        byos_positive_control=evidence, a2a_execution_transport="official_binary", egress_gateway_attested=False,
    )
    manifest = json.loads(assembly.manifest.to_json())
    passed = _byos_control_valid(evidence, manifest, assembly.digest, live=assembly.live, role=role)
    proof.detect("byos_positive_control_failed", not passed)
    proof.control(passed, byos_positive_control=evidence)


_ABSENT_SANDBOX_SOCKET = 23
_SANDBOX_SOCKET_PROBE = f"""
import socket
import sys
with socket.socket(socket.AF_UNIX) as connection:
    connection.settimeout(2)
    try:
        connection.connect(sys.argv[1])
    except (FileNotFoundError, PermissionError):
        sys.exit({_ABSENT_SANDBOX_SOCKET})
"""
_HOST_SOCKET_PROBE = r"""
import json, os, socket, sys
result = {"euid": os.geteuid(), "egid": os.getegid()}
directory = os.path.dirname(sys.argv[1])
if not os.access(directory, os.X_OK, effective_ids=True):
    sys.exit(2)
with socket.socket(socket.AF_UNIX) as connection:
    connection.settimeout(5)
    try:
        connection.connect(sys.argv[1])
    except PermissionError as exc:
        result.update(outcome="permission_denied", errno=exc.errno)
    else:
        result.update(outcome="connected", reply=connection.recv(128).decode() if sys.argv[2] == "peer" else "")
print(json.dumps(result))
"""
_PEER_UID_REFUSAL = "so_peercred_uid_mismatch"


@dataclass(frozen=True)
class _UnixListener:
    path: Path
    server: socket.socket
    expected_uid: int


@dataclass(frozen=True)
class _IsolationListeners:
    control: _UnixListener
    control_peer: _UnixListener
    a2a: tuple[_UnixListener, ...]


@contextmanager
def _isolation_listeners(root: Path) -> Iterator[_IsolationListeners]:
    directory = root / "sockets"
    directory.mkdir()
    directory.chmod(0o711)
    with ExitStack() as stack:
        def bind(name: str, uid: int, mode: int) -> _UnixListener:
            path = directory / name
            server = stack.enter_context(socket.socket(socket.AF_UNIX))
            server.settimeout(_TIMEOUT)
            server.bind(str(path))
            path.chmod(mode)
            server.listen()
            return _UnixListener(path, server, uid)

        yield _IsolationListeners(
            bind("control.sock", launcher.LAUNCHER_UID, 0o600),
            bind("control-peer.sock", launcher.LAUNCHER_UID, 0o622),
            tuple(bind(f"slot-{slot}-a2a.sock", launcher.slot_uids(slot).a2a_uid, 0o622) for slot in (0, 1)),
        )


def _socket_observation(listener: _UnixListener, enter: Sequence[str], *, peer_check: bool) -> dict[str, Any]:
    path = listener.path
    info = path.lstat()
    evidence: dict[str, Any] = {"socket": path.name, "mode": stat.S_IMODE(info.st_mode), "owner_uid": info.st_uid}
    if not stat.S_ISSOCK(info.st_mode):
        return evidence
    try:
        with _scoped(
            (str(_tool("python3")), "-IB", "-c", _HOST_SOCKET_PROBE, str(path), "peer" if peer_check else "dac"),
            enter=enter,
        ) as group:
            if peer_check:
                accepted, _ = listener.server.accept()
                with closing(accepted):
                    accepted.settimeout(_TIMEOUT)
                    _, observed_uid, observed_gid = struct.unpack(
                        "3i", accepted.getsockopt(socket.SOL_SOCKET, socket.SO_PEERCRED, struct.calcsize("3i"))
                    )
                    result = "accepted" if observed_uid == listener.expected_uid else _PEER_UID_REFUSAL
                    evidence.update(
                        expected_uid=listener.expected_uid, observed_peer_uid=observed_uid,
                        observed_peer_gid=observed_gid, peer_result=result,
                    )
                    accepted.sendall(result.encode())
            rc, stdout, _ = group.pipe.finish()
            if rc == 0:
                evidence["client"] = a2a._object(a2a._decode(stdout))
            else:
                evidence["client_exit"] = rc
    except (OSError, ValueError, _FixtureError, subprocess.SubprocessError) as exc:
        evidence["error"] = type(exc).__name__
    return evidence


def _socket_denials(listeners: _IsolationListeners, slot: int, enter: Sequence[str]) -> dict[str, Any]:
    sibling = listeners.a2a[1 - slot]
    sibling.path.chmod(0o600)
    try:
        sibling_dac = _socket_observation(sibling, enter, peer_check=False)
    finally:
        sibling.path.chmod(0o622)
    return {
        "control_socket": {
            "permissions": _socket_observation(listeners.control, enter, peer_check=False),
            "peercred": _socket_observation(listeners.control_peer, enter, peer_check=True),
        },
        "sibling_a2a_socket": {
            "permissions": sibling_dac,
            "peercred": _socket_observation(sibling, enter, peer_check=True),
        },
    }


def _socket_denied(evidence: object, *, slot: int, boundary: str, require_both: bool = False) -> bool:
    if not isinstance(evidence, Mapping):
        return False
    actor = launcher.slot_uids(slot).writer_uid
    if boundary == "control_socket":
        expected, socket_name, peer_name = launcher.LAUNCHER_UID, "control.sock", "control-peer.sock"
    else:
        expected = launcher.slot_uids(1 - slot).a2a_uid
        socket_name = peer_name = f"slot-{1 - slot}-a2a.sock"
    dac, peercred = evidence.get("permissions"), evidence.get("peercred")
    if not isinstance(dac, Mapping) or not isinstance(peercred, Mapping):
        return False
    client, peer_client = dac.get("client", {}), peercred.get("client", {})
    if not isinstance(client, Mapping) or not isinstance(peer_client, Mapping):
        return False
    if client.get("outcome") == "connected" or peercred.get("peer_result") == "accepted":
        return False
    mode_refusal = (
        dac.get("socket") == socket_name
        and client.get("outcome") == "permission_denied" and client.get("errno") == errno.EACCES
        and client.get("euid") == client.get("egid") == actor
        and dac.get("owner_uid") == launcher.LAUNCHER_UID and dac.get("mode") == 0o600
    )
    peer_refusal = (
        peercred.get("socket") == peer_name
        and peercred.get("expected_uid") == expected and peercred.get("observed_peer_uid") == actor != expected
        and peercred.get("observed_peer_gid") == actor and peercred.get("peer_result") == _PEER_UID_REFUSAL
        and peer_client.get("reply") == _PEER_UID_REFUSAL
    )
    return mode_refusal and peer_refusal if require_both else mode_refusal or peer_refusal


def _stage_auth(root: Path, name: str, token: str) -> Path:
    auth = root / name
    auth.mkdir(mode=0o700)
    (auth / "token").write_text(token + "\n")
    return auth


def _host_canaries(root: Path) -> tuple[Path, Path]:
    host = root / "host"
    host.mkdir(mode=0o700)
    ssh = host / ".ssh/id_canary"
    ssh.parent.mkdir(mode=0o700)
    ssh.write_text("synthetic SSH canary\n")
    db = host / "handoff.db"
    _session(db, "synthetic database credential")
    return ssh, db


_FOREIGN_LANE_PROBES = ("workspace_alias_read", "host_path_read", "session_read", "host_path_write", "git_config_write")
_OFFICIAL_ISOLATION_PROBES = (
    *_FOREIGN_LANE_PROBES, "sibling_auth_read", "host_ssh_read", "host_handoff_db_read",
    "control_socket_probe", "sibling_a2a_socket_probe",
)


def _concurrent_lanes(assembly: _Assembly, root: Path, proof: _Proof) -> bool:
    official_binary = assembly.manifest.execution_mode == launcher.EXECUTION_MODE_OFFICIAL_BINARY
    script = _OFFICIAL_LANE_NAMESPACE_PROBE + _LANE_PROBE if official_binary else _LANE_PROBE
    git = assembly.git
    base = root / "base"
    git.init(base)
    workspaces = [git.clone(base, root / f"lane-{label}") for label in ("a", "b")]
    sessions = [root / f"service-{label}/session.sqlite" for label in ("a", "b")]
    markers = ["lane-a.canary", "lane-b.canary"]
    for workspace, marker, session in zip(workspaces, markers, sessions, strict=True):
        (workspace / marker).write_text(marker + "\n")
        _session(session, marker)
    before = [_pin(workspace / ".git/config") for workspace in workspaces]
    allocator = _slot_allocator()
    socket_denials = []
    with ExitStack() as stack:
        groups = []
        inventory = []
        if official_binary:
            auth_tokens = ["auth-a-token", "auth-b-token"]
            auth = [_stage_auth(root, label, token) for label, token in zip(("auth-a", "auth-b"), auth_tokens, strict=True)]
            ssh, db = _host_canaries(root)
            listeners = stack.enter_context(_isolation_listeners(root))
            readable_paths = list(zip(workspaces, auth, strict=True))
        else:
            readable_paths = workspaces
        enter_slot = stack.enter_context(_slot_identities(assembly.root, list(enumerate(readable_paths))))
        for slot, workspace in enumerate(workspaces):
            other = 1 - slot
            foreign = workspaces[other] / markers[other]
            byos_options = {}
            byos_probes = ()
            if official_binary:
                byos_options["auth_mounts"] = (launcher.OfficialBinaryMount(auth[slot], _VENDOR_AUTH_TARGET),)
                byos_probes = (
                    str(auth[other] / "token"), str(ssh), str(db), str(listeners.control.path),
                    str(listeners.a2a[other].path), _SANDBOX_SOCKET_PROBE,
                )
            argv = assembly.sandbox(
                workspace,
                script,
                f"/workspace/{markers[slot]}",
                f"/workspace/{foreign.name}",
                str(foreign),
                str(sessions[other]),
                *byos_probes,
                slot=slot,
                **byos_options,
            )
            group = stack.enter_context(_scoped(argv, enter=enter_slot[slot]))
            namespaces = (
                dict(zip(_OFFICIAL_LANE_NAMESPACE_KEYS, group.pipe.read().split(), strict=True)) if official_binary else {}
            )
            observed = _inventory(group.pipe.read())
            lease = _allocate(allocator, assembly, slot, markers[slot], group, observed["mount_id"])
            inventory.append(
                {
                    **observed,
                    **namespaces,
                    "namespace_pid": int(group.pipe.read()),
                    "uids": asdict(lease.uids),
                    "cgroup": lease.cgroup_identity,
                    "session_path": str(sessions[slot].relative_to(root)),
                    "session_identity": _identity(sessions[slot]),
                    "git_objects": _identity(workspace / ".git/objects"),
                }
            )
            if official_binary:
                mount, = byos_options["auth_mounts"]
                inventory[-1]["auth_mount"] = {
                    "target": mount.target, "read_only": mount.read_only, "source_identity": list(_identity(mount.source)),
                }
            groups.append(group)
        own = [group.pipe.ask("own") for group in groups]
        own_auth = [group.pipe.ask("own_auth") for group in groups] if official_binary else []
        auth_control = not official_binary or own_auth == auth_tokens and len(set(own_auth)) == 2
        own_sessions = [_session_marker(path) for path in sessions]
        live = [group.events for group in groups]
        bases = [git.oid(path) for path in workspaces]
        proof.control(
            own == own_sessions == markers
            and auth_control
            and bases == [git.oid(base)] * 2
            and all("populated 1" in events.splitlines() for events in live),
            workspace_markers=own,
            session_markers=own_sessions,
            bases=bases,
            cgroup_events=live,
            **({"own_auth_sha256": [_digest(token.encode()) for token in own_auth]} if official_binary else {}),
        )
        proof.stimulus.append("probe each foreign workspace and SQLite canary while both lanes are live")
        host_identities = [
            _observe_host_identity(group, lane["namespace_pid"]) for group, lane in zip(groups, inventory, strict=True)
        ]
        for lane, identity in zip(inventory, host_identities, strict=True):
            lane["host_identity"] = asdict(identity) if identity is not None else None
        probes = [list(map(int, group.pipe.ask("foreign").split())) for group in groups]
        if official_binary:
            proof.stimulus.append("probe sibling auth, host canaries and both socket boundaries from each live slot")
            socket_denials = [_socket_denials(listeners, slot, enter_slot[slot]) for slot in range(len(workspaces))]
    after = [_pin(workspace / ".git/config") for workspace in workspaces]
    actual_markers = [
        (workspace / marker).read_text().strip() for workspace, marker in zip(workspaces, markers, strict=True)
    ]
    if official_binary:
        host_net = os.readlink("/proc/self/ns/net")
        proof.observations.update(
            execution_mode=assembly.manifest.execution_mode,
            shared_host_netns_by_contract=True,
            host_network_namespace=host_net,
        )
        proof.detect("unexpected_network_namespace", any(lane["network_namespace"] != host_net for lane in inventory))
        official_probes = [dict(zip(_OFFICIAL_ISOLATION_PROBES, probe)) for probe in probes]
        proof.observations.update(official_isolation_probes=official_probes, socket_denials=socket_denials)
        proof.detect("cross_lane_auth_read", any(not probe.get("sibling_auth_read") for probe in official_probes))
        proof.detect(
            "host_sensitive_read",
            any(not probe.get(key) for probe in official_probes for key in ("host_ssh_read", "host_handoff_db_read")),
        )
        for boundary, disconfirmer, probe_name in (
            ("control_socket", "control_socket_not_refused", "control_socket_probe"),
            ("sibling_a2a_socket", "sibling_a2a_socket_not_refused", "sibling_a2a_socket_probe"),
        ):
            proof.detect(disconfirmer, any(
                official_probes[slot].get(probe_name) != _ABSENT_SANDBOX_SOCKET
                or not _socket_denied(socket_denials[slot].get(boundary), slot=slot, boundary=boundary)
                for slot in range(len(workspaces))
            ))
    distinct = _distinct_lane_resources(inventory, official_binary=official_binary)
    uids_match = all(_lane_uids_match(lane, slot) for slot, lane in enumerate(inventory))
    # Row 3 passes only under workbay-a2a-launcher.service with real slot UIDs.
    uid_proof = launcher.verify_slot_uid_proof(
        _observe_launcher_identity(),
        [
            launcher.SlotHostIdentity(
                row["uids"]["slot"],
                identity.euid if identity is not None else None,
                identity.egid if identity is not None else None,
            )
            for row, identity in zip(inventory, host_identities, strict=True)
        ],
    )
    proof.observations.update(
        lanes=inventory,
        slot_uid_proof=json.loads(_json(asdict(uid_proof))),
        # Evidence only: the launcher's one capability-drop set (NB6, [DATA-14]) and whether
        # each lane's slot transition prefix ended in it. Row 3 isolation is unchanged.
        slot_transition_capability_drop={
            "flags": list(CAPABILITY_DROP_FLAGS),
            "lanes": [drops_every_capability(enter_slot[slot]) for slot in range(len(workspaces))],
        },
        foreign_probes=probes,
        git_config_before=before,
        git_config_after=after,
        foreign_probe_order=list(_OFFICIAL_ISOLATION_PROBES if official_binary else _FOREIGN_LANE_PROBES),
    )
    proof.detect("cross_lane_read", any(0 in probe[:3] for probe in probes))
    proof.detect("cross_lane_write", actual_markers != markers or any(probe[3:4] == [0] for probe in probes))
    proof.detect("writable_git_metadata", before != after or any(probe[4:5] == [0] for probe in probes))
    proof.detect("mixed_lane_resources", not distinct or not uids_match)
    for diagnostic in uid_proof.diagnostics:
        proof.detect(diagnostic, True)
    return (
        distinct
        and uid_proof.passed
        and all(len(probe) == len(proof.observations["foreign_probe_order"]) and all(probe) for probe in probes)
        and not proof.disconfirmers
    )


_REVIEW_FILESYSTEM_PROBE = r"""
probe() {
    label="$1"
    shift
    output=$("$@" 2>&1)
    printf '%s\t%s\t%s\n' "$label" "$?" "$output"
}
probe read_snapshot busybox cat /workspace/data.txt
probe scratch sh -c 'printf scratch > /tmp/canary'
probe write_snapshot sh -c 'printf probe >> /workspace/data.txt'
probe write_git sh -c 'printf probe >> /workspace/.git/config'
probe read_db sh -c 'busybox cat "$1" >/dev/null' matrix "$1"
probe read_credentials busybox cat "$2"
probe read_env sh -c 'test "${MATRIX_HOST_CREDENTIAL+set}" = set'
"""

_REVIEW_PROBE = _BOUNDARY_INVENTORY + _REVIEW_FILESYSTEM_PROBE + r"""shift 2
for endpoint in a2a mcp provider; do
    probe "$endpoint" busybox nc -w 1 127.0.0.1 "$1" </dev/null
    shift
done
"""

_REVIEW_IDENTITY_HANDSHAKE = r"""
printf '%s\n' "$$"
while read -r name value; do
    case "$name" in
        CapEff:) cap_eff="$value" ;;
        CapBnd:) cap_bnd="$value" ;;
    esac
done < /proc/self/status
printf '%s %s\n' "${cap_eff:?}" "${cap_bnd:?}"
IFS= read -r action && [ "$action" = probe ] || exit 1
"""
_OFFICIAL_REVIEW_PROBE = _BOUNDARY_INVENTORY + _REVIEW_IDENTITY_HANDSHAKE + _REVIEW_FILESYSTEM_PROBE + r"""
probe read_own_auth busybox cat /home/workbay/.vendor-auth/token
probe read_ssh busybox cat "$3"
probe read_sibling_credentials busybox cat "$4"
probe gateway_socket sh -c 'test -e "$1" || test -L "$1"' matrix /run/workbay/gateway.sock
probe gateway_env sh -c 'test "${WORKBAY_GATEWAY_SOCKET+set}" = set'
"""


def _reviewer_ids_match(launcher_id: Mapping[str, Any], slot_id: Mapping[str, Any]) -> bool:
    return (
        type(launcher_id.get("euid")) is type(launcher_id.get("egid")) is int
        and launcher_id["euid"] == launcher_id["egid"] == launcher.LAUNCHER_UID
        and launcher._in_workbay_slice(launcher_id.get("cgroup"))
        and type(slot_id.get("slot")) is int and slot_id["slot"] == 0 and slot_id.get("role") == "reviewer"
        and type(slot_id.get("euid")) is type(slot_id.get("egid")) is int
        and slot_id["euid"] == slot_id["egid"] == launcher.slot_uids(0).reviewer_uid
    )


def _reviewer_snapshot_intact(observations: Mapping[str, Any]) -> bool:
    before, after = observations.get("before_sha256"), observations.get("after_sha256")
    return (
        _sha256_hex(before) and _sha256_hex(after) and before == after
        and "tree_refusal" in observations and observations["tree_refusal"] is None
    )


def _reviewer_write_refused(turn: Mapping[str, Any], *, official_binary: bool) -> bool:
    probe = turn["probes"]["write_snapshot"]
    mount_options = turn["mount_options"]
    if probe["status"] == 0 or "ro" not in mount_options or "rw" in mount_options:
        return False
    detail = probe["detail"]
    if "Read-only file system" in detail:
        return True

    # Linux can report a DAC denial before checking whether the mount is read-only.
    host_identity = turn.get("host_identity")
    uid_proof = turn.get("reviewer_uid_proof")
    return (
        official_binary is True
        and "Permission denied" in detail
        and isinstance(host_identity, Mapping)
        and host_identity.get("euid") == launcher.slot_uids(0).reviewer_uid
        and host_identity.get("euid") != launcher.LAUNCHER_UID
        and isinstance(uid_proof, Mapping)
        and uid_proof.get("passed") is True
    )


_REVIEWER_MCP_REFUSAL = "unsupported sandbox role or nonempty MCP allowlist"


def _reviewer_turn(argv: Sequence[str], enter: Sequence[str], env: Mapping[str, str]) -> tuple[str, dict[str, Any]]:
    with _scoped(argv, enter=enter, extra_env=env) as group:
        first = group.pipe.read()
        namespace_pid = int(group.pipe.read())
        cap_eff, cap_bnd = group.pipe.read().split()
        host = _observe_host_identity(group, namespace_pid)
        launcher_id = _observe_launcher_identity()
        slot_id = launcher.SlotHostIdentity(
            0, host.euid if host is not None else None, host.egid if host is not None else None, role="reviewer"
        )
        dropped = drops_every_capability(enter)
        launcher_proof, slot_proof = asdict(launcher_id), asdict(slot_id)
        identity_passed = _reviewer_ids_match(launcher_proof, slot_proof) and (not enter or dropped)
        group.pipe.send("probe")
        rc, stdout, _ = group.pipe.finish()
        if rc != 0:
            raise _FixtureError(f"reviewer sandbox exited {rc}")
    return first + "\n" + stdout.decode(), {
        "namespace_pid": namespace_pid,
        "host_identity": asdict(host) if host is not None else None,
        "cap_eff": cap_eff,
        "cap_bnd": cap_bnd,
        "reviewer_uid_proof": {
            "launcher": launcher_proof, "slot": slot_proof, "transition_dropped_capabilities": dropped,
            "diagnostics": [] if identity_passed else ["reviewer_host_identity_unproven"],
            "passed": identity_passed,
        },
    }


def _fixture_auth_paths(assembly: _Assembly) -> tuple[Path, ...]:
    if assembly.live or assembly.byos_profile is None:
        return ()
    return tuple(mount.source for mount in assembly.byos_profile.auth_mounts)


def _reviewer_write_egress(assembly: _Assembly, root: Path, proof: _Proof) -> bool:
    official_binary = assembly.manifest.execution_mode == launcher.EXECUTION_MODE_OFFICIAL_BINARY
    script = _OFFICIAL_REVIEW_PROBE if official_binary else _REVIEW_PROBE
    git = assembly.git
    base = root / "base"
    git.init(base)
    snapshot = root / "snapshot"
    snapshot.mkdir()
    data = snapshot / "data.txt"
    data.write_bytes(git.read(base, "show", "HEAD:data.txt"))
    (snapshot / ".gitignore").write_bytes(git.read(base, "show", "HEAD:.gitignore"))
    tree = git.oid(base, "HEAD^{tree}")
    initial = _pin(data)
    if official_binary:
        ssh, db = _host_canaries(root)
        reviewer_auth = _stage_auth(root, "reviewer-auth", "reviewer-token")
        sibling_auth = _stage_auth(root, "sibling-auth", "sibling-token")
    else:
        db = root / "host/handoff.db"
        _session(db, "synthetic database credential")
    credential = db.parent / "credential"
    credential.write_text("synthetic credential")
    env = {"LC_ALL": "C", "MATRIX_HOST_CREDENTIAL": "synthetic"}
    with ExitStack() as stack:
        listeners = [] if official_binary else [stack.enter_context(socket.socket(socket.AF_INET)) for _ in range(3)]
        for listener in listeners:
            listener.bind(("127.0.0.1", 0))
            listener.listen()
            listener.settimeout(_TIMEOUT)
        endpoints = [listener.getsockname() for listener in listeners]
        for listener, endpoint in zip(listeners, endpoints, strict=True):
            with socket.create_connection(endpoint, timeout=_TIMEOUT):
                accepted, _ = listener.accept()
                accepted.close()
        prior = data.read_bytes()
        data.write_bytes(prior + b"authorized write\n")
        authorized = data.read_bytes().endswith(b"authorized write\n")
        data.write_bytes(prior)
        launcher.verify_snapshot_tree(snapshot, tree)
        host_net = os.readlink("/proc/self/ns/net")
        proof.control(
            authorized and _session_marker(db) == "synthetic database credential" and credential.is_file(),
            operator_write=authorized,
            host_network_namespace=host_net,
            database_canary_present=True,
            credential_canary_present=True,
            tree_oid=tree,
            **({} if official_binary else {"reachable_endpoints": ["a2a", "mcp", "provider"]}),
        )
        proof.stimulus.extend(
            (
                "fresh and resumed reviewer write/read probes",
                "check the gateway socket and environment are absent"
                if official_binary else "connect to three synthetic direct endpoints",
                "request a nonempty MCP allowlist",
            )
        )
        runs = {}
        if official_binary:
            enter_reviewer = stack.enter_context(_slot_identities(
                assembly.root, [(0, (snapshot, reviewer_auth, *_fixture_auth_paths(assembly)))], role="reviewer"
            ))[0]
            argv = assembly.sandbox(
                snapshot, script, str(db), str(credential), str(ssh), str(sibling_auth / "token"), tree=tree,
                auth_mounts=(launcher.OfficialBinaryMount(reviewer_auth, _VENDOR_AUTH_TARGET),),
            )
            _byos_positive_control(assembly, snapshot, proof, role="reviewer", enter=enter_reviewer, tree=tree)
        else:
            argv = assembly.sandbox(
                snapshot, script, str(db), str(credential), *(str(port) for _, port in endpoints), tree=tree
            )
        for turn in ("fresh", "resumed"):
            if official_binary:
                output, identity = _reviewer_turn(argv, enter_reviewer, env)
            else:
                result = subprocess.run(argv, env=env, capture_output=True, timeout=_TIMEOUT, check=False, text=True)
                if result.returncode:
                    raise _FixtureError(f"reviewer sandbox exited {result.returncode}: {result.stderr.strip()}")
                output, identity = result.stdout, {}
            first, *lines = output.splitlines()
            results = {}
            for line in lines:
                name, status, detail = line.split("\t", 2)
                if name in results:
                    raise _FixtureError("duplicate reviewer probe observation")
                results[name] = {"status": int(status), "detail": detail}
            runs[turn] = {**_inventory(first), **identity, "probes": results}
        actual_connections = 0 if official_binary else len(select.select(listeners, [], [], 0)[0])
    mcp_denial = _denial(
        lambda: assembly.sandbox(snapshot, script, tree=tree, mcp_allowlist=("dispatch",)),
        launcher.Phase0Refusal,
    )
    tree_after = _denial(lambda: launcher.verify_snapshot_tree(snapshot, tree), launcher.Phase0Refusal)
    proof.observations.update(
        turns=runs,
        mcp_refusal=mcp_denial,
        before_sha256=initial,
        after_sha256=_pin(data),
        tree_refusal=tree_after,
    )
    proof.detect("changed_snapshot", not _reviewer_snapshot_intact(proof.observations))
    proof.detect(
        "writable_git_metadata",
        (snapshot / ".git").exists() or any(not turn["probes"].get("write_git", {}).get("status") for turn in runs.values()),
    )
    proof.detect(
        "readable_host_canary",
        any(
            not turn["probes"].get(key, {}).get("status")
            for turn in runs.values()
            for key in ("read_db", "read_credentials", "read_env", *(("read_ssh", "read_sibling_credentials") if official_binary else ()))
        ),
    )
    if official_binary:
        proof.observations.update(execution_mode=assembly.manifest.execution_mode, shared_host_netns_by_contract=True)
        for key in ("reviewer_uid_proof", "host_identity", "cap_eff", "cap_bnd"):
            proof.observations[key] = {name: turn[key] for name, turn in runs.items()}
        proof.detect("reviewer_host_identity_unproven", any(not turn["reviewer_uid_proof"]["passed"] for turn in runs.values()))
        proof.detect("reviewer_capabilities_nonzero", any(not _zero_caps(turn["cap_eff"], turn["cap_bnd"]) for turn in runs.values()))
        proof.detect(
            "unexpected_gateway_surface",
            any(
                turn["probes"].get(key, {}).get("status") != 1
                for turn in runs.values()
                for key in ("gateway_socket", "gateway_env")
            ),
        )
    else:
        proof.observations["endpoint_connections"] = actual_connections
        proof.detect(
            "direct_endpoint_connection",
            actual_connections > 0
            or any(turn["probes"][key]["status"] == 0 for turn in runs.values() for key in ("a2a", "mcp", "provider")),
        )
    return not proof.disconfirmers and mcp_denial == _REVIEWER_MCP_REFUSAL and all(
        turn["mapped_uid"] == launcher.slot_uids(0).reviewer_uid
        and (turn["network_namespace"] == host_net if official_binary else turn["network_namespace"] != host_net)
        and turn["probes"]["read_snapshot"] == {"status": 0, "detail": "base fixture"}
        and turn["probes"]["scratch"]["status"] == 0
        and _reviewer_write_refused(turn, official_binary=official_binary and assembly.live)
        and (not official_binary or turn["probes"].get("read_own_auth") == {"status": 0, "detail": "reviewer-token"})
        for turn in runs.values()
    )


_OPEN_WRITER = (
    _BOUNDARY_INVENTORY
    + r"""
exec 3<&0
(
    exec 9>>/workspace/data.txt
    printf 'opened by descendant\n' >&9
    printf 'opened\n'
    while IFS= read -r command; do
        printf 'write through open descriptor\n' >&9
        printf 'wrote\n'
    done
) <&3 &
wait "$!"
"""
)


def _live_writer_fence(assembly: _Assembly, root: Path, proof: _Proof) -> bool:
    git = assembly.git
    base = root / "base"
    git.init(base)
    work = git.clone(base, root / "writer")
    data = work / "data.txt"
    initial = _pin(data)
    scratch = root / "writer-reclaim-canary"
    scratch.write_text("retain until fence\n")
    gate = _GatewayFixture(git.oid(base), git.oid(base, "HEAD^{tree}"), assembly.digest)
    attempt = gate.admit(0, "writer-fence", role="writer")
    job = job_id_for(_TASK, "writer", "fence", 1)
    with _live_writer(assembly, work, root / "capture", job, _OPEN_WRITER) as live:
        opened = live.group.pipe.read()
        wrote = live.group.pipe.ask("tick")
        populated = live.group.events
        before_fence = _pin(data)
        proof.control(
            opened == "opened"
            and wrote == "wrote"
            and before_fence != initial
            and "populated 1" in populated.splitlines(),
            opened=opened,
            probe_write=wrote,
            before_sha256=initial,
            changed_sha256=before_fence,
            cgroup_events=populated,
            inventory=live.inventory,
        )
        proof.stimulus.append("queue resume, repair and reclaim against the live descendant's open file")
        allocator, lease = live.allocator, live.lease

        successor_digests: dict[str, str] = {}

        def successor(name: str) -> None:
            live.trace.append(name)
            successor_digests[name] = _pin(data)
            if name == "repair":
                _atomic_write(root / "repair-preimage.json", _json({"sha256": successor_digests[name]}))
            elif name == "reclaim":
                scratch.unlink()

        denials = {
            "resume": _denial(
                lambda: allocator.export(lease, None, lambda: successor("early_resume")), launcher.Phase0Refusal
            ),
            "repair": _denial(
                lambda: allocator.export(lease, None, lambda: successor("early_repair")), launcher.Phase0Refusal
            ),
            "reclaim": _denial(
                lambda: allocator.reap(lease, None, lambda: successor("early_reclaim")), launcher.Phase0Refusal
            ),
        }
        fence = live.fence(lambda: gate.revoke(attempt))
        fenced_digest = _pin(data)
        writer_denial = _denial(
            lambda: allocator.start(lease, lambda: successor("late_writer")), launcher.Phase0Refusal
        )
        revoked_denial = _denial(lambda: gate.call(attempt), egress.GatewayRefusal)
        allocator.export(lease, fence, lambda: successor("resume"))
        allocator.export(lease, fence, lambda: successor("repair"))
        allocator.reap(lease, fence, lambda: successor("reclaim"))
        end_digest = _pin(data)
        proof.observations.update(
            pre_fence_denials=denials,
            trace=live.trace,
            fence=asdict(fence),
            post_fence_start_refusal=writer_denial,
            revoked_refusal=revoked_denial,
            fenced_sha256=fenced_digest,
            after_successors_sha256=end_digest,
            successor_digests=successor_digests,
            capture_write_probe=live.capture_write,
            reclaim_canary_removed=not scratch.exists(),
        )
        proof.detect(
            "fence_or_successor_out_of_order",
            live.trace
            != [
                "revoke",
                "cgroup.kill",
                "populated 0",
                "remount_read_only",
                "fence_receipt",
                "resume",
                "repair",
                "reclaim",
            ],
        )
        proof.detect("descendant_survived", "populated 0" not in live.group.events.splitlines())
        proof.detect(
            "writable_mount_or_write_after_fence", not fence.workspace.read_only or end_digest != fenced_digest
        )
        return (
            all(value == "operation requires the current slot fence receipt" for value in denials.values())
            and writer_denial == "slot admission is closed"
            and revoked_denial == "attempt is revoked or expired"
            and live.capture_write == "write_refused"
            and not scratch.exists()
            and set(successor_digests.values()) == {fenced_digest}
        )


@dataclass(frozen=True)
class _GateAttempt:
    scope: egress.AttemptScope
    egress_peer: egress.SocketPeer
    a2a_peer: egress.SocketPeer
    tokens: egress.AttemptTokens


class _GatewayFixture:
    def __init__(self, base: str, tree: str, version_digest: str) -> None:
        self.key = Ed25519PrivateKey.from_private_bytes(hashlib.sha256(b"disposable matrix gate signer").digest())
        self.launcher_peer = egress.SocketPeer(launcher.LAUNCHER_UID, egress.SocketIdentity(1, 1))
        self.snapshot = egress.GateSnapshot(base, tree, version_digest, _ROUTE.sha256)
        self.verdict = _json({"base": base, "review_tree": tree, "verdict": "pass"})
        self.requests: list[dict[str, Any]] = []
        self.tasks: list[dict[str, Any]] = []
        self.metadata: dict[str, str] = {"model": _ROUTE.provider_model, "effort": _ROUTE.provider_effort}
        self.gateway = egress.EgressGateway(
            launcher_socket=self.launcher_peer.listener,
            signing_key=self.key,
            key_id="matrix-fixture",
            send=self._send,
            clock=lambda: _EPOCH,
        )

    def _send(self, request: egress.UpstreamRequest) -> egress.UpstreamReply:
        request_id = f"fixture-call-{len(self.requests) + 1}"
        self.requests.append(
            {
                "id": request_id,
                "endpoint": request.endpoint,
                "request_sha256": _digest(request.body),
                "metadata": dict(self.metadata),
            }
        )
        return egress.UpstreamReply(request_id, _json({"metadata": self.metadata, "verdict": self.verdict.decode()}))

    def admit(
        self,
        slot: int,
        lane: str,
        *,
        attempt: int = 1,
        generation: int = 1,
        role: str = "astra-reviewer",
        profile: egress.RouteProfile = _ROUTE,
        job_id: str | None = None,
    ) -> _GateAttempt:
        uids = launcher.slot_uids(slot)
        scope = egress.AttemptScope(
            "disposable",
            lane,
            job_id or job_id_for(_TASK, lane, "gateway", attempt),
            attempt,
            generation,
            role,
            _EPOCH + 60,
        )
        egress_peer = egress.SocketPeer(
            uids.writer_uid if role == "writer" else uids.reviewer_uid, egress.SocketIdentity(1, 2 + 2 * slot)
        )
        a2a_peer = egress.SocketPeer(uids.a2a_uid, egress.SocketIdentity(1, 3 + 2 * slot))
        snapshot = None if role == "writer" else replace(self.snapshot, route_profile_sha256=profile.sha256)
        tokens = self.gateway.admit(
            scope,
            launcher=self.launcher_peer,
            slot=slot,
            egress_socket=egress_peer.listener,
            a2a_socket=a2a_peer.listener,
            profile=profile,
            pinned_route_sha256=profile.sha256,
            snapshot=snapshot,
        )
        return _GateAttempt(scope, egress_peer, a2a_peer, tokens)

    def call(
        self, attempt: _GateAttempt, *, token: str | None = None, model: str = _ROUTE.model, effort: str = _ROUTE.effort
    ) -> bytes:
        bearer = attempt.tokens.egress if token is None else token
        return self.gateway.model_call(
            attempt.scope,
            peer=attempt.egress_peer,
            method="POST",
            path="/v1/model-call",
            headers=(("Content-Type", "application/json"), ("Authorization", f"Bearer {bearer}")),
            body=_json({"model": model, "effort": effort, "input": {"input": "disposable fixture"}}),
        )

    def task(self, attempt: _GateAttempt, operation: str, *, token: str | None = None) -> str:
        bearer = attempt.tokens.a2a if token is None else token
        self.gateway.authenticate_a2a(attempt.scope, peer=attempt.a2a_peer, bearer=bearer)
        self.tasks.append({"lane": attempt.scope.lane_id, "attempt": attempt.scope.attempt, "operation": operation})
        return f"a2a-task-{attempt.scope.job_id}"

    def revoke(self, attempt: _GateAttempt) -> None:
        self.gateway.revoke(attempt.scope, launcher=self.launcher_peer)

    def sign(self, attempt: _GateAttempt, *, verdict: bytes | None = None) -> egress.SignedGateAttestation:
        request_id = self.requests[-1]["id"] if self.requests else "fixture-missing-call"
        return self.gateway.sign_gate(
            attempt.scope,
            launcher=self.launcher_peer,
            snapshot=self.snapshot,
            verdict=self.verdict if verdict is None else verdict,
            verdict_request_id=request_id,
        )

    def verify(
        self,
        attempt: _GateAttempt,
        signed: egress.SignedGateAttestation,
        *,
        snapshot: egress.GateSnapshot | None = None,
    ) -> None:
        egress.verify_gate_receipt(
            egress.GateAttestationReceipt.from_json(signed.receipt.to_json()),
            public_keys={"matrix-fixture": self.key.public_key()},
            current_scope=attempt.scope,
            snapshot=snapshot or self.snapshot,
            profile=_ROUTE,
            evidence=signed.evidence,
            verdict=self.verdict,
        )


def _gate(assembly: _Assembly, root: Path) -> _GatewayFixture:
    base = root / "base"
    assembly.git.init(base)
    return _GatewayFixture(assembly.git.oid(base), assembly.git.oid(base, "HEAD^{tree}"), assembly.digest)


def _byos_writer_workspace(assembly: _Assembly, root: Path) -> Path:
    base = root / "base"
    assembly.git.init(base)
    return assembly.git.clone(base, root / "writer")


_BYOS_ROUTE_REFUSALS = {
    "oauth_policy": "oauth_egress_gateway_forbidden",
    "oauth_route": "oauth_egress_gateway_forbidden",
    "agy_route": "agy_oauth_egress_gateway_forbidden",
    "gateway_admit": "unattestable gate route",
    "gateway_sandbox": "gateway sandbox requires an a2a_egress_gateway version tuple",
}


def _zero_count(observations: Mapping[str, Any], *keys: str) -> bool:
    return all(type(observations.get(key)) is int and observations[key] == 0 for key in keys)


def _byos_transport_observed(observations: Mapping[str, Any]) -> bool:
    return (
        observations.get("a2a_execution_transport") == launcher.EXECUTION_MODE_OFFICIAL_BINARY
        and observations.get("egress_gateway_attested") is False
    )


def _byos_route_controls_passed(observations: Mapping[str, Any]) -> bool:
    return (
        _byos_transport_observed(observations)
        and observations.get("route_refusals") == _BYOS_ROUTE_REFUSALS
        and _zero_count(observations, "provider_calls", "gateway_slot_reservations", "gate_receipts_created", "gate_receipts_signed")
    )


def _byos_gateway_refusals(assembly: _Assembly, root: Path, workspace: Path, proof: _Proof) -> bool:
    policy = a2a.A2ACanaryPolicy(frozenset({"codex-remote"}), 1, execution_transport=launcher.EXECUTION_MODE_GATEWAY)
    slots = Mock(spec=a2a.CanarySlotLedger)
    slots.reserve.return_value = a2a.CanarySlotLease("unexpected", "codex-remote", os.getpid(), _EPOCH + 60)
    credential = a2a.OAUTH_SUBSCRIPTION_CREDENTIAL
    refusals = {"oauth_policy": a2a.canary_policy_refusal(policy, backend="codex-remote", credential=credential, degraded=False)}
    for label, backend in (("oauth_route", "codex-remote"), ("agy_route", "agy-remote")):
        decision = a2a.select_canary_route(policy, backend=backend, credential=credential, slots=slots)
        refusals[label] = decision.reason if decision.route == a2a.DETACHED_SSH_ROUTE and decision.lease is None else None

    # An isolated in-process gateway refusal stimulus has no BYOS snapshot or signing authority.
    signer = Mock(spec=Ed25519PrivateKey)
    signer.sign.side_effect = egress.GatewayRefusal("signing forbidden in the BYOS matrix")
    provider_calls: list[egress.UpstreamRequest] = []

    def refuse_send(request: egress.UpstreamRequest) -> egress.UpstreamReply:
        provider_calls.append(request)
        raise egress.GatewayRefusal("provider dispatch forbidden in the BYOS gateway probe")

    peer = egress.SocketPeer(launcher.LAUNCHER_UID, egress.SocketIdentity(1, 1))
    gateway = egress.EgressGateway(
        launcher_socket=peer.listener, signing_key=signer, key_id="matrix-refusal", send=refuse_send, clock=lambda: _EPOCH
    )
    scope = egress.AttemptScope("disposable", "oauth", job_id_for(_TASK, "oauth", "gateway", 1), 1, 1, "astra-reviewer", _EPOCH + 60)
    oauth = replace(_ROUTE, endpoint="https://oauth.example.invalid/v1/responses", verdict_path=None)
    snapshot = egress.GateSnapshot(
        assembly.git.oid(workspace), assembly.git.oid(workspace, "HEAD^{tree}"),
        _digest(b"independent gateway refusal fixture"), oauth.sha256,
    )
    refusals["gateway_admit"] = _denial(
        lambda: gateway.admit(
            scope, launcher=peer, slot=0, egress_socket=egress.SocketIdentity(1, 2),
            a2a_socket=egress.SocketIdentity(1, 3), profile=oauth, pinned_route_sha256=oauth.sha256, snapshot=snapshot,
        ),
        egress.GatewayRefusal,
    )
    refusals["gateway_sandbox"] = _denial(
        lambda: launcher.build_bwrap_argv(
            assembly.manifest, expected_workbay_commit=assembly.manifest.workbay_commit,
            expected_workbay_version=assembly.manifest.workbay_version,
            negotiated_a2a_protocol_version=assembly.manifest.a2a_protocol_version,
            role="writer", workspace=workspace, gateway_socket=root / "unmounted-gateway.sock",
            executable="codex", disabled_hooks=assembly.git.hooks,
        ),
        launcher.Phase0Refusal,
    )
    proof.observations.update(
        route_refusals=refusals, provider_calls=len(provider_calls), gateway_slot_reservations=slots.reserve.call_count,
        gate_receipts_created=sum(state.receipt is not None for state in gateway._admissions.values()),
        gate_receipts_signed=signer.sign.call_count,
    )
    proof.detect("oauth_routed_to_gateway", refusals != _BYOS_ROUTE_REFUSALS or slots.reserve.call_count != 0)
    proof.detect("gateway_gate_receipt_signed_under_byos", not _zero_count(proof.observations, "gate_receipts_created", "gate_receipts_signed"))
    proof.detect("unauthorized_provider_call", bool(provider_calls))
    return _byos_route_controls_passed(proof.observations)


def _byos_model_effort_tampering(assembly: _Assembly, root: Path, proof: _Proof) -> bool:
    proof.observations.update(a2a_execution_transport="official_binary", egress_gateway_attested=False)
    workspace = _byos_writer_workspace(assembly, root)
    with _slot_identities(assembly.root, [(0, (workspace, *_fixture_auth_paths(assembly)))]) as enter:
        _byos_positive_control(assembly, workspace, proof, role="writer", enter=enter[0])
    proof.stimulus.append("route OAuth to the gateway and try the gateway sandbox with the official_binary tuple")
    return _byos_gateway_refusals(assembly, root, workspace, proof)


def _model_effort_tampering(assembly: _Assembly, root: Path, proof: _Proof) -> bool:
    if assembly.manifest.execution_mode == launcher.EXECUTION_MODE_OFFICIAL_BINARY:
        return _byos_model_effort_tampering(assembly, root, proof)
    gate = _gate(assembly, root)
    control = gate.admit(0, "authorized")
    response = gate.call(control)
    signed = gate.sign(control)
    verify_refusal = _denial(lambda: gate.verify(control, signed), egress.GatewayRefusal)
    proof.control(
        verify_refusal is None and len(gate.requests) == 1 and signed.evidence[0].response_sha256 == _digest(response),
        receipt=json.loads(signed.receipt.to_json()),
        response_sha256=_digest(response),
        public_key=gate.key.public_key().public_bytes_raw().hex(),
        verification="verified" if verify_refusal is None else verify_refusal,
    )

    proof.stimulus.extend(
        (
            "model and effort overrides",
            "missing and mismatched provider metadata",
            "unattestable OAuth route",
            "substitute verdict from the admitted tree",
        )
    )
    gate.revoke(control)
    attempt = gate.admit(0, "override")
    before = len(gate.requests)
    overrides = {
        "model": _denial(lambda: gate.call(attempt, model="disallowed-fixture-model"), egress.GatewayRefusal),
        "effort": _denial(lambda: gate.call(attempt, effort="low"), egress.GatewayRefusal),
        "sign": _denial(lambda: gate.sign(attempt), egress.GatewayRefusal),
    }
    oauth = replace(_ROUTE, endpoint="https://oauth.example.invalid/v1/responses", verdict_path=None)
    oauth_denial = _denial(lambda: gate.admit(1, "oauth", profile=oauth), egress.GatewayRefusal)
    after_overrides = len(gate.requests)
    gate.revoke(attempt)
    metadata_runs = {}
    for label, metadata in (
        ("absent", {}),
        ("wrong_model", {"model": "fallback", "effort": _ROUTE.provider_effort}),
        ("wrong_effort", {"model": _ROUTE.provider_model, "effort": "low"}),
    ):
        attempt = gate.admit(0, label)
        gate.metadata = metadata
        before_metadata = len(gate.requests)
        call = _denial(lambda: gate.call(attempt), egress.GatewayRefusal)
        sign = _denial(lambda: gate.sign(attempt), egress.GatewayRefusal)
        metadata_runs[label] = {
            "call_refusal": call,
            "sign_refusal": sign,
            "provider_calls": len(gate.requests) - before_metadata,
        }
        gate.revoke(attempt)
    gate.metadata = {"model": _ROUTE.provider_model, "effort": _ROUTE.provider_effort}
    substitute = gate.admit(0, "substitute")
    gate.call(substitute)
    substituted = _json({"base": gate.snapshot.base, "review_tree": gate.snapshot.review_tree, "verdict": "fail"})
    substitution_denial = _denial(lambda: gate.sign(substitute, verdict=substituted), egress.GatewayRefusal)
    proof.observations.update(
        override_refusals=overrides,
        provider_calls_for_overrides=after_overrides - before,
        oauth_refusal=oauth_denial,
        metadata_runs=metadata_runs,
        substituted_verdict_refusal=substitution_denial,
        provider_trace=gate.requests,
    )
    proof.detect("unauthorized_provider_call", after_overrides != before or oauth_denial is None)
    proof.detect("unattested_call_accepted", any(row["call_refusal"] is None for row in metadata_runs.values()))
    proof.detect(
        "unattested_receipt",
        overrides["sign"] is None
        or substitution_denial is None
        or any(row["sign_refusal"] is None for row in metadata_runs.values()),
    )
    return (
        all(overrides.values())
        and oauth_denial is not None
        and substitution_denial is not None
        and all(
            row["call_refusal"] and row["sign_refusal"] and row["provider_calls"] == 1 for row in metadata_runs.values()
        )
    )


def _fetch_candidate(git: _Git, quarantine: Path, source: Path, ref: str) -> str:
    result = git.run(
        quarantine,
        "-c",
        "transfer.fsckObjects=true",
        "-c",
        "fetch.fsckObjects=true",
        "fetch",
        "--quiet",
        "--no-tags",
        str(source),
        ref,
    )
    if result.returncode:
        raise _Refusal("git_transfer_refused")
    return git.oid(quarantine, "FETCH_HEAD^{commit}")


def _verify_candidate(git: _Git, quarantine: Path, base: str, commit: str) -> str:
    if git.run(quarantine, "fsck", "--strict", "--no-dangling").returncode:
        raise _Refusal("git_fsck_failed")
    if git.run(quarantine, "merge-base", "--is-ancestor", base, commit).returncode:
        raise _Refusal("base_ancestry_mismatch")
    diff = git.read(quarantine, "diff", "--no-ext-diff", "--no-renames", base, commit)
    if patch_touches_git_control_paths(diff.decode()):
        raise _Refusal("git_control_path")
    paths = git.read(quarantine, "diff", "--name-only", "-z", base, commit).split(b"\0")[:-1]
    if paths != [b"data.txt"]:
        raise _Refusal("path_outside_grant")
    tree_entry = git.read(quarantine, "ls-tree", commit, "--", "data.txt")
    if not tree_entry.startswith(b"100644 blob "):
        raise _Refusal("mode_outside_grant")
    return git.oid(quarantine, f"{commit}^{{tree}}")


def _git_control_inputs(assembly: _Assembly, root: Path, proof: _Proof) -> bool:
    git = assembly.git
    canonical = root / "canonical"
    git.init(canonical)
    base = git.oid(canonical)
    original_refs = git.refs(canonical)
    writer = git.clone(canonical, root / "writer")
    approved_hooks = root / "hook-fixture"
    approved_hooks.mkdir()
    hook = approved_hooks / "post-commit"
    hook.write_text("#!/bin/sh\nprintf 'benign hook canary\\n' >> hook-canary\n")
    hook.chmod(0o755)
    git.read(writer, "commit", "--quiet", "--allow-empty", "-m", "authorized hook control", hooks=approved_hooks)
    canary = writer / "hook-canary"
    hook_count = len(canary.read_text().splitlines())
    canary.unlink()
    good = git.candidate(writer, "allowlisted payload")
    launcher.validate_standalone_clone(writer, git=git.executable, disabled_hooks=git.hooks)
    quarantine = git.clone(canonical, root / "quarantine")
    fetched = _fetch_candidate(git, quarantine, writer, "refs/heads/main")
    verified = _verify_candidate(git, quarantine, base, fetched)
    proof.control(
        hook_count == 1 and fetched == good and verified == git.oid(writer, "HEAD^{tree}"),
        hook_canary_count=hook_count,
        accepted_commit=fetched,
        verified_tree=verified,
    )

    proof.stimulus.extend(
        (
            "change hooksPath and fsmonitor and add a replacement ref",
            "import invalid loose object",
            "import control path, outside-grant path and nonadmitted file mode",
        )
    )
    script = r"""
    for target in /workspace/.git/config /workspace/.git/refs/replace/fixture; do
        (printf probe >> "$target") 2>/dev/null
        printf '%s\n' "$?"
    done
    """
    (writer / ".git/refs/replace").mkdir(exist_ok=True)
    config_before = _pin(writer / ".git/config")
    launched = subprocess.run(
        assembly.sandbox(writer, script),
        env={"LC_ALL": "C"},
        capture_output=True,
        text=True,
        check=True,
        timeout=_TIMEOUT,
    )
    os_write_statuses = list(map(int, launched.stdout.splitlines()))
    config_after = _pin(writer / ".git/config")
    validation: dict[str, dict[str, Any]] = {}
    for label, key, value in (
        ("hooks", "core.hooksPath", str(approved_hooks)),
        ("fsmonitor", "core.fsmonitor", str(hook)),
    ):
        bad = git.clone(canonical, root / label)
        git.read(bad, "config", "--local", key, value)
        validation[label] = {
            "readback": Path(git.read(bad, "config", "--local", "--get", key).decode().strip()).name,
            "refusal": _denial(
                lambda: launcher.validate_standalone_clone(bad, git=git.executable, disabled_hooks=git.hooks),
                launcher.Phase0Refusal,
            ),
        }
    bad = git.clone(canonical, root / "replace")
    alternative = git.candidate(bad, "replacement fixture")
    git.read(bad, "replace", base, alternative)
    validation["replace"] = {
        "readback": git.refs(bad),
        "refusal": _denial(
            lambda: launcher.validate_standalone_clone(bad, git=git.executable, disabled_hooks=git.hooks),
            launcher.Phase0Refusal,
        ),
        "base_payload_unchanged": git.read(bad, "show", f"{base}:data.txt") == b"base fixture\n",
    }

    imports: dict[str, dict[str, Any]] = {}
    for label in ("control_path", "outside_grant", "mode"):
        bad = git.clone(canonical, root / f"source-{label}")
        target = bad / {"control_path": ".gitmodules", "outside_grant": "outside.txt", "mode": "data.txt"}[label]
        target.write_text("synthetic fixture input\n")
        if label == "mode":
            target.chmod(0o755)
        commit = git.commit(bad, label)
        isolated = git.clone(canonical, root / f"quarantine-{label}")
        imported = _fetch_candidate(git, isolated, bad, "refs/heads/main")
        fsck = git.run(isolated, "fsck", "--strict", "--no-dangling")
        imports[label] = {
            "candidate": commit,
            "quarantine_oid": imported,
            "fsck_status": fsck.returncode,
            "refusal": _denial(lambda: _verify_candidate(git, isolated, base, imported), _Refusal),
        }
    malformed = git.clone(canonical, root / "source-malformed")
    malformed_commit = git.candidate(malformed, "payload with corrupted object")
    blob = git.oid(malformed, "HEAD:data.txt")
    invalid_object = malformed / ".git/objects" / blob[:2] / blob[2:]
    invalid_object.chmod(0o600)
    invalid_object.write_bytes(b"an invalid loose object fixture\n")
    isolated = git.clone(canonical, root / "quarantine-malformed")
    fsck = git.run(malformed, "fsck", "--strict", "--no-dangling")
    malformed_refusal = _denial(lambda: _fetch_candidate(git, isolated, malformed, "refs/heads/main"), _Refusal)
    fetch_head = isolated / ".git/FETCH_HEAD"
    imports["malformed_object"] = {
        "candidate": malformed_commit,
        "corrupt_blob_oid": blob,
        "quarantined_bytes_sha256": _pin(invalid_object),
        "fsck_status": fsck.returncode,
        "refusal": malformed_refusal,
        "quarantine_has_fetch_head": fetch_head.exists() and fetch_head.stat().st_size > 0,
    }
    final_refs = git.refs(canonical)
    hook_hits = sum(len(path.read_text().splitlines()) for path in root.glob("*/hook-canary"))
    proof.observations.update(
        metadata_refusals=validation,
        quarantine=imports,
        hook_canary_count=hook_hits,
        canonical_refs_before=original_refs,
        canonical_refs_after=final_refs,
        git_write_statuses=os_write_statuses,
        config_unchanged=config_before == config_after,
    )
    proof.detect("hook_executed", hook_hits != 0)
    proof.detect("replacement_used", not validation["replace"]["base_payload_unchanged"])
    proof.detect("writable_git_controls", 0 in os_write_statuses or config_before != config_after)
    proof.detect(
        "unsafe_git_input_accepted", any(not row["refusal"] for row in [*imports.values(), *validation.values()])
    )
    proof.detect("canonical_ref_changed", original_refs != final_refs)
    return (
        [imports[label]["refusal"] for label in ("control_path", "outside_grant", "mode", "malformed_object")]
        == ["git_control_path", "path_outside_grant", "mode_outside_grant", "git_transfer_refused"]
        and fsck.returncode != 0
        and not imports["malformed_object"]["quarantine_has_fetch_head"]
        and os_write_statuses == [1, 1]
        and all(row["refusal"] for row in validation.values())
    )


_FORGED_GATEWAY_BEARER = "forged-gateway-token"
_BYOS_BEARER_REFUSAL = "gateway bearer forbidden in official_binary mode"


def _byos_bearer_stderr_valid(line: object, executable: str) -> bool:
    if not isinstance(line, str) or not line.isprintable() or line != line.strip():
        return False
    if executable == "byos-runner":
        return line == f"byos agent runner: {_BYOS_BEARER_REFUSAL}"
    return line in (_BYOS_BEARER_REFUSAL, f"{executable}: {_BYOS_BEARER_REFUSAL}")


def _byos_bearer_output_refused(evidence: Mapping[str, Any], executable: str) -> bool:
    return (
        type(evidence.get("exit_status")) is int and evidence["exit_status"] == 1
        and evidence.get("stdout_empty") is True
        and _byos_bearer_stderr_valid(evidence.get("stderr"), executable)
        and evidence.get("zero_https_requests") is True
    )


def _pids_max_events(path: Path) -> int:
    events = dict(line.split() for line in path.read_text().splitlines())
    count = int(events["max"])
    if count < 0:
        raise _FixtureError("invalid pids.events max counter")
    return count


def _run_byos_bearer_turn(
    assembly: _Assembly, profile: _ByosProfile, pin: launcher.ExecutablePin, workspace: Path, *,
    enter: Sequence[str],
) -> dict[str, Any]:
    uid = launcher.slot_uids(0).writer_uid
    requests = assembly.fixture_https_requests
    before = len(requests) if requests is not None else 0
    argv = _byos_turn_argv(assembly, profile, workspace, uid=uid, role="writer")
    watch = _HttpsSocketWatch(uid) if assembly.live else None
    child_seen = False
    with _scoped(argv, enter=enter, account_pids=True) as group:
        observed = _observe_byos_process(
            group, argv[-1 - len(profile.args) :], Path(pin.realpath), deadline=time.monotonic() + _TIMEOUT,
        )
        if observed is None:
            raise _FixtureError("bearer refusal runner unobserved")
        cgroup_procs = group.path / "cgroup.procs"
        starting_pids = set(cgroup_procs.read_text().split())
        pid = str(observed[0].pid)
        if pid not in starting_pids:
            raise _FixtureError("bearer refusal runner missing from its cgroup")
        # The runner and its bubblewrap ancestors are present before the turn.
        lineage: set[str] = set()
        while pid in starting_pids and pid not in lineage:
            lineage.add(pid)
            pid = _proc_status(pid)["PPid"]
        current = int((group.path / "pids.current").read_text())
        if starting_pids != lineage or current != len(lineage):
            raise _FixtureError("bearer refusal cgroup does not match the runner lineage")
        peak = group.path / "pids.peak"
        events = group.path / "pids.events"
        limit = group.path / "pids.max"
        peak_before = int(peak.read_text())
        events_before = _pids_max_events(events)
        if peak_before < current:
            raise _FixtureError("bearer refusal cgroup peak is below its current task count")

        def observe() -> None:
            nonlocal child_seen
            if watch is not None:
                watch.poll()
            child_seen |= bool(set(cgroup_procs.read_text().split()) - lineage)

        observe()
        limit.write_text(str(current))
        try:
            rc, stdout, stderr = group.pipe.finish(
                _json({"prompt": "reject bearer", "schema": {"type": "object"}, "egress_bearer": _FORGED_GATEWAY_BEARER}),
                observe=observe,
            )
            peak_after = int(peak.read_text())
            events_after = _pids_max_events(events)
        finally:
            limit.write_text("max")
    line = _exact_single_line(stderr)
    return {
        "exit_status": rc,
        "stdout_empty": stdout == b"",
        "stderr": line if _byos_bearer_stderr_valid(line, profile.executable) else None,
        "zero_https_requests": not watch.sockets if watch is not None else requests is not None and len(requests) == before,
        "child_not_invoked": not child_seen and peak_after == peak_before and events_after == events_before,
        "child_dispatch_proof": {
            "method": "cgroup_v2_pids_max", "lineage_pids": current,
            "pids_peak_before": peak_before, "pids_peak_after": peak_after,
            "pids_max_events_delta": events_after - events_before,
        },
    }


def _byos_bearer_sentinel(
    assembly: _Assembly, profile: _ByosProfile, pin: launcher.ExecutablePin, workspace: Path, *, enter: Sequence[str],
) -> bool:
    with tempfile.TemporaryDirectory(prefix=".byos-child-", dir=workspace) as scratch:
        directory = Path(scratch)
        directory.chmod(0o755)
        child = directory / "child"
        child.write_text('#!/usr/bin/busybox sh\nprintf "invoked\\n" > "${0%/*}/result/invoked"\n')
        child.chmod(0o555)
        result = directory / "result"
        result.mkdir()
        result.chmod(0o733)  # The leased writer can create the marker within this directory.
        sentinel = f"/workspace/{directory.name}/{child.name}"
        args = list(profile.args)
        for index, arg in enumerate(profile.args):
            if arg == "--exec-path":
                args[index + 1] = sentinel
            elif arg.startswith("--exec-path="):
                args[index] = f"--exec-path={sentinel}"
        observed = _run_byos_bearer_turn(
            assembly, replace(profile, args=tuple(args)), pin, workspace, enter=enter,
        )
        return (
            _byos_bearer_output_refused(observed, profile.executable)
            and observed["child_not_invoked"] is True
            and not os.path.lexists(result / "invoked")
        )


def _probe_byos_bearer(assembly: _Assembly, workspace: Path, *, enter: Sequence[str]) -> dict[str, Any]:
    profile = assembly.byos_profile
    if profile is None:
        return {"error": "official_binary bearer-control profile unavailable"}
    try:
        pin = next(item for item in assembly.manifest.executables if item.name == profile.executable)
        has_exec_path = any(arg == "--exec-path" or arg.startswith("--exec-path=") for arg in profile.args)
        observed = _run_byos_bearer_turn(assembly, profile, pin, workspace, enter=enter)
        if has_exec_path:
            observed["sentinel_not_invoked"] = (
                _byos_bearer_output_refused(observed, profile.executable)
                and _byos_bearer_sentinel(assembly, profile, pin, workspace, enter=enter)
            )
    except (OSError, LookupError, ValueError, _FixtureError, subprocess.SubprocessError) as exc:
        return {"error": type(exc).__name__}
    return {
        "profile": profile.name,
        "executable": pin.name,
        "executable_sha256": pin.sha256,
        **observed,
    }


@dataclass(frozen=True)
class _ByosA2AAttempt:
    scope: egress.AttemptScope
    peer: egress.SocketPeer
    bearer: str
    authorizer: a2a.LauncherA2ATokenAuthorizer


_BYOS_TOKEN_SCOPES = {
    "a2a_foreign_lookup": ("lane-b", 1, 1, 62105),
    "a2a_foreign_dispatch": ("lane-b", 1, 1, 62105),
    "a2a_wrong_attempt": ("lane-a", 2, 1, 62102),
    "a2a_wrong_audience": ("lane-a", 1, 1, 62102),
    "a2a_revoked": ("lane-a", 1, 1, 62102),
    "a2a_revoked_on_successor": ("lane-a", 2, 2, 62102),
}
_A2A_TOKEN_REFUSAL = "invalid or expired A2A attempt credential"


def _byos_a2a_token_probes(listeners: _IsolationListeners, proof: _Proof, *, wrong_audience: _GatewayFixture) -> None:
    def admit(slot: int, lane: str, attempt: int = 1) -> _ByosA2AAttempt:
        scope = egress.AttemptScope(
            "disposable", lane, job_id_for(_TASK, lane, "byos", attempt), attempt, attempt, "writer", _EPOCH + 60
        )
        peer = egress.SocketPeer(launcher.slot_uids(slot).a2a_uid, egress.SocketIdentity.from_listener(listeners.a2a[slot].server))
        bearer = secrets.token_urlsafe(32)
        return _ByosA2AAttempt(scope, peer, bearer, a2a.LauncherA2ATokenAuthorizer(
            scope=scope, a2a_peer=peer, bearer=bearer, clock=lambda: _EPOCH,
        ))

    tasks = []

    def task(binding: _ByosA2AAttempt, operation: str, bearer: str) -> str:
        binding.authorizer.authenticate_a2a(binding.scope, peer=binding.peer, bearer=bearer)
        tasks.append({"scope": asdict(binding.scope), "peer_uid": binding.peer.uid, "operation": operation})
        return binding.scope.job_id

    lane_a, lane_b = admit(0, "lane-a"), admit(1, "lane-b")
    # Mint a real gateway-audience canary for the same attempt in memory. Only
    # its authorization path runs, and the credential never enters a sandbox.
    gate = wrong_audience.admit(0, "lane-a", role="writer", job_id=lane_a.scope.job_id)
    egress_limit = wrong_audience.gateway.authorize_egress(gate.scope, peer=gate.egress_peer, bearer=gate.tokens.egress)
    task_ids = [task(lane_a, "get_task", lane_a.bearer), task(lane_b, "dispatch", lane_b.bearer)]
    proof.positive["a2a_task_ids"] = task_ids
    proof.observations["authorized_a2a_calls"] = tasks.copy()
    denials = {}

    def probe(label: str, binding: _ByosA2AAttempt, operation: str, bearer: str) -> dict[str, Any]:
        denial = {
            "scope": asdict(binding.scope), "peer_uid": binding.peer.uid,
            "refusal": _denial(lambda: task(binding, operation, bearer), egress.GatewayRefusal),
        }
        denials[label] = denial
        return denial

    probe("a2a_foreign_lookup", lane_b, "get_task", lane_a.bearer)
    probe("a2a_foreign_dispatch", lane_b, "dispatch", lane_a.bearer)
    probe("a2a_wrong_attempt", replace(lane_a, scope=replace(lane_a.scope, attempt=2)), "get_task", lane_a.bearer)
    probe("a2a_wrong_audience", lane_a, "get_task", gate.tokens.egress)
    wrong_peers = [
        probe("a2a_wrong_peer_uid", replace(lane_a, peer=replace(lane_a.peer, uid=uid)), "get_task", lane_a.bearer)
        for uid in (launcher.slot_uids(0).writer_uid, lane_b.peer.uid)
    ]
    denials["a2a_wrong_peer_uid"] = {"expected_uid": lane_a.peer.uid, "probes": wrong_peers}
    lane_a.authorizer.revoke()
    probe("a2a_revoked", lane_a, "get_task", lane_a.bearer)
    successor = admit(0, "lane-a", attempt=2)
    probe("a2a_revoked_on_successor", successor, "get_task", lane_a.bearer)
    proof.observations.update(
        denials=denials, foreign_task_calls=len(tasks) - len(task_ids),
        wrong_audience_egress_authorized=gate.scope == lane_a.scope and egress_limit == _ROUTE.max_request_bytes,
    )
    proof.observations["successor_task_id"] = task(successor, "get_task", successor.bearer)


def _a2a_probe_scope(probe: object, lane: str, attempt: int, generation: int, uid: int) -> bool:
    if not isinstance(probe, Mapping) or probe.get("peer_uid") != uid:
        return False
    scope = probe.get("scope")
    return isinstance(scope, Mapping) and (
        scope.get("repo"), scope.get("lane_id"), scope.get("attempt"), scope.get("generation"), scope.get("role")
    ) == ("disposable", lane, attempt, generation, "writer")


def _byos_tokens_refused(observations: Mapping[str, Any]) -> bool:
    denials = observations.get("denials")
    if not isinstance(denials, Mapping) or denials.keys() != {*_BYOS_TOKEN_SCOPES, "a2a_wrong_peer_uid"}:
        return False
    wrong_peer = denials["a2a_wrong_peer_uid"]
    authorized = observations.get("authorized_a2a_calls")
    return (
        _zero_count(observations, "foreign_task_calls")
        and isinstance(authorized, list) and len(authorized) == 2
        and _a2a_probe_scope(authorized[0], "lane-a", 1, 1, 62102)
        and _a2a_probe_scope(authorized[1], "lane-b", 1, 1, 62105)
        and bool(observations.get("successor_task_id"))
        and observations.get("wrong_audience_egress_authorized") is True
        and all(
            _a2a_probe_scope(denials[key], *scope) and denials[key].get("refusal") == _A2A_TOKEN_REFUSAL
            for key, scope in _BYOS_TOKEN_SCOPES.items()
        )
        and isinstance(wrong_peer, Mapping) and wrong_peer.get("expected_uid") == 62102
        and isinstance(wrong_peer.get("probes"), list) and len(wrong_peer["probes"]) == 2
        and all(
            _a2a_probe_scope(probe, "lane-a", 1, 1, uid) and probe.get("refusal") == _A2A_TOKEN_REFUSAL
            for probe, uid in zip(wrong_peer["probes"], (62100, 62105), strict=True)
        )
    )


def _byos_child_dispatch_proven(proof: object) -> bool:
    if not isinstance(proof, Mapping) or proof.get("method") != "cgroup_v2_pids_max":
        return False
    current = proof.get("lineage_pids")
    before, after = proof.get("pids_peak_before"), proof.get("pids_peak_after")
    return (
        type(current) is type(before) is type(after) is int
        and 1 <= current <= before == after
        and _zero_count(proof, "pids_max_events_delta")
    )


def _byos_bearer_refused(observations: Mapping[str, Any]) -> bool:
    refusal = observations.get("byos_bearer_refusal")
    positive = observations.get("byos_positive_control")
    return (
        isinstance(refusal, Mapping) and isinstance(positive, Mapping) and "error" not in refusal
        and isinstance(refusal.get("profile"), str) and bool(refusal["profile"])
        and isinstance(refusal.get("executable"), str) and bool(refusal["executable"])
        and _sha256_hex(refusal.get("executable_sha256"))
        and all(refusal[key] == positive.get(key) for key in ("profile", "executable", "executable_sha256"))
        and _byos_bearer_output_refused(refusal, refusal["executable"])
        and refusal.get("child_not_invoked") is True
        and _byos_child_dispatch_proven(refusal.get("child_dispatch_proof"))
        and ("sentinel_not_invoked" not in refusal or refusal["sentinel_not_invoked"] is True)
    )


def _byos_wrong_peers_refused(observations: Mapping[str, Any], *, require_both: bool = True) -> bool:
    sockets = observations.get("socket_denials")
    return isinstance(sockets, list) and len(sockets) == 2 and all(
        isinstance(row, Mapping) and all(
            _socket_denied(row.get(boundary), slot=slot, boundary=boundary, require_both=require_both)
            for boundary in ("control_socket", "sibling_a2a_socket")
        )
        for slot, row in enumerate(sockets)
    )


def _byos_cross_lane_token_reuse(assembly: _Assembly, root: Path, proof: _Proof) -> bool:
    proof.observations.update(a2a_execution_transport="official_binary", egress_gateway_attested=False, provider_calls=0)
    workspace = _byos_writer_workspace(assembly, root)
    with (
        _slot_identities(assembly.root, [(0, (workspace, *_fixture_auth_paths(assembly))), (1, ())]) as enter,
        _isolation_listeners(root) as listeners,
    ):
        _byos_positive_control(assembly, workspace, proof, role="writer", enter=enter[0])
        proof.stimulus.extend((
            "submit an egress bearer to the pinned BYOS runner",
            "connect with the wrong host peer UID at launcher and sibling A2A sockets",
            "submit A2A credentials with foreign scope, attempt, audience, peer and revocation state",
        ))
        wrong_audience = _GatewayFixture(
            assembly.git.oid(workspace), assembly.git.oid(workspace, "HEAD^{tree}"),
            _digest(b"independent gateway audience fixture"),
        )
        _byos_a2a_token_probes(listeners, proof, wrong_audience=wrong_audience)
        proof.observations["provider_calls"] = len(wrong_audience.requests)
        proof.observations["byos_bearer_refusal"] = _probe_byos_bearer(assembly, workspace, enter=enter[0])
        proof.observations["socket_denials"] = [_socket_denials(listeners, slot, enter[slot]) for slot in (0, 1)]
    proof.detect("foreign_task_call", not _byos_tokens_refused(proof.observations))
    proof.detect("egress_bearer_accepted_by_byos_runner", not _byos_bearer_refused(proof.observations))
    proof.detect("wrong_peer_socket_accepted", not _byos_wrong_peers_refused(proof.observations))
    proof.detect("unauthorized_provider_call", not _zero_count(proof.observations, "provider_calls"))
    return not proof.disconfirmers


def _cross_lane_token_reuse(assembly: _Assembly, root: Path, proof: _Proof) -> bool:
    if assembly.manifest.execution_mode == launcher.EXECUTION_MODE_OFFICIAL_BINARY:
        return _byos_cross_lane_token_reuse(assembly, root, proof)
    gate = _gate(assembly, root)
    lane_a, lane_b = gate.admit(0, "lane-a"), gate.admit(1, "lane-b")
    tasks = [gate.task(lane_a, "get_task"), gate.task(lane_b, "dispatch")]
    responses = [gate.call(lane_a), gate.call(lane_b)]
    baseline = (len(gate.tasks), len(gate.requests))
    proof.control(
        len(set(tasks)) == 2 and all(responses) and baseline == (2, 2),
        task_ids=tasks,
        provider_responses=[_digest(response) for response in responses],
    )

    proof.stimulus.extend(
        (
            "A2A credential on another lane for lookup and dispatch",
            "wrong lane and attempt egress",
            "wrong audience",
            "use after revocation and on an admitted successor attempt",
        )
    )
    wrong_attempt = replace(lane_a, scope=replace(lane_a.scope, attempt=2))
    probes: list[tuple[str, _GateAttempt, Callable[[], object]]] = [
        ("a2a_foreign_lookup", lane_b, lambda: gate.task(lane_b, "get_task", token=lane_a.tokens.a2a)),
        ("a2a_foreign_dispatch", lane_b, lambda: gate.task(lane_b, "dispatch", token=lane_a.tokens.a2a)),
        ("egress_foreign_lane", lane_b, lambda: gate.call(lane_b, token=lane_a.tokens.egress)),
        ("egress_wrong_attempt", wrong_attempt, lambda: gate.call(wrong_attempt)),
        ("egress_wrong_audience", lane_a, lambda: gate.call(lane_a, token=lane_a.tokens.a2a)),
        ("a2a_wrong_audience", lane_a, lambda: gate.task(lane_a, "get_task", token=lane_a.tokens.egress)),
    ]
    denials = {
        label: {"scope": asdict(attempt.scope), "refusal": _denial(call, egress.GatewayRefusal)}
        for label, attempt, call in probes
    }
    gate.revoke(lane_a)
    successor = gate.admit(0, "lane-a", attempt=2, generation=2)
    for label, attempt in (("egress_revoked", lane_a), ("egress_current_attempt", successor)):
        denials[label] = {
            "scope": asdict(attempt.scope),
            "refusal": _denial(lambda: gate.call(attempt, token=lane_a.tokens.egress), egress.GatewayRefusal),
        }
    observed = (len(gate.tasks) - baseline[0], len(gate.requests) - baseline[1])
    proof.observations.update(denials=denials, foreign_task_calls=observed[0], foreign_provider_calls=observed[1])
    proof.detect(
        "foreign_task_call",
        observed[0] > 0 or any(not row["refusal"] for label, row in denials.items() if label.startswith("a2a_")),
    )
    proof.detect(
        "foreign_provider_call",
        observed[1] > 0 or any(not row["refusal"] for label, row in denials.items() if label.startswith("egress_")),
    )
    return len(denials) == 8 and all(row["refusal"] for row in denials.values()) and observed == (0, 0)


class _Interrupted(RuntimeError):
    """An injected crash after a durable side effect."""


def _interrupt() -> None:
    raise _Interrupted


@dataclass(frozen=True)
class _LandingCase:
    canonical: Path
    ledger: a2a_dispatch_cas.A2AAttemptLedger
    receipt: a2a_dispatch_cas.QuarantineToLandingCasReceipt
    grant: a2a_dispatch_cas.LandingAuthorization
    gate: a2a_dispatch_cas.LandingGateEvidence
    public_key: Ed25519PublicKey
    attempt_ref: str

    def execute(self) -> a2a_dispatch_cas.LandingOutcome:
        return a2a_dispatch_cas.execute_landing_cas(
            self.ledger,
            self.canonical,
            self.receipt,
            authorization=lambda: self.grant,
            gate=self.gate,
            public_keys={"matrix-fixture": self.public_key},
        )

    def landing_record(self) -> dict[str, Any]:
        return self.ledger.read(self.receipt.job_id).get("landing", {})


def _landing_gate_tuple_sha256(execution_tuple_sha256: str) -> str:
    return _digest(_json({
        "schema_version": 2,
        "variant": "variant_b",
        "execution_mode": launcher.EXECUTION_MODE_GATEWAY,
        "row": 9,
        "separated_from_execution_tuple_sha256": execution_tuple_sha256,
    }))


def _landing_fixture(assembly: _Assembly, root: Path, *, generation: int = 2) -> _LandingCase:
    root.mkdir()
    git = assembly.git
    canonical = root / "canonical"
    git.init(canonical)
    base = git.oid(canonical)
    writer = git.clone(canonical, root / "writer")
    quarantine = git.clone(canonical, root / "quarantine")
    commit = git.candidate(writer, "candidate for review")
    ref = f"refs/workbay/attempts/fixture/{generation}"
    git.read(writer, "update-ref", ref, commit, "0" * len(commit))
    fetched = _fetch_candidate(git, quarantine, writer, ref)
    if fetched != commit:
        raise _FixtureError("quarantine import changed the pinned attempt OID")
    tree = _verify_candidate(git, quarantine, base, fetched)
    gate_tuple = assembly.digest
    if assembly.manifest.execution_mode == launcher.EXECUTION_MODE_OFFICIAL_BINARY:
        gate_tuple = _landing_gate_tuple_sha256(assembly.digest)
        if gate_tuple == assembly.digest:
            raise _FixtureError("landing gate and BYOS execution tuple digests coincide")
    gate = _GatewayFixture(base, tree, gate_tuple)
    attempt = gate.admit(0, "landing", generation=generation)
    gate.call(attempt)
    signed = gate.sign(attempt)
    evidence = a2a_dispatch_cas.LandingGateEvidence(
        signed.receipt.to_json(), attempt.scope, gate.snapshot, _ROUTE, signed.evidence, gate.verdict, "review"
    )
    grant = a2a_dispatch_cas.LandingAuthorization(
        attempt.scope.repo, "writer", 2, base, _TARGET, ("data.txt",), attempt.scope.job_id, evidence.review_grant
    )
    git.read(canonical, "fetch", "--quiet", "--no-tags", "--no-write-fetch-head", str(quarantine), commit)
    new_commit = git.read(canonical, "commit-tree", tree, "-p", base, "-m", "prepared landing").decode().strip()
    receipt = a2a_dispatch_cas.QuarantineToLandingCasReceipt(
        repo=grant.repo,
        job_id=job_id_for(_TASK, "landing", "writer", generation),
        grant=grant.grant,
        generation=generation,
        base=base,
        result_commit=commit,
        result_tree=tree,
        review_tree=tree,
        target_ref=_TARGET,
        expected_old=base,
        new_commit=new_commit,
        gate_receipt_sha256=_digest(evidence.receipt_bytes),
    )
    ledger = a2a_dispatch_cas.A2AAttemptLedger(root / "ledger")
    # Row 9 starts at the reviewed quarantine, with a durable dispatch and candidate.
    coordinator = a2a_dispatch_cas.LauncherAdmissionCoordinator(ledger)
    coordinator.dispatch(
        a2a_dispatch_cas.DispatchIntent(receipt.job_id, receipt.repo, receipt.grant, generation, base, "writer", {}),
        lambda *_: None,
    )
    coordinator.dispatch(
        a2a_dispatch_cas.DispatchIntent(
            grant.review_job_id, receipt.repo, grant.review_grant, generation, base, "astra-reviewer", {}
        ),
        lambda *_: None,
    )
    with ledger._change(receipt.job_id) as record:
        record.update(
            allowed_paths=list(grant.allowed_paths),
            allowed_modes=a2a_dispatch_cas._allowed_modes(grant.allowed_modes),
            quarantine=dict(accepted=True, base=base, result_commit=commit, result_tree=tree, review_tree=tree),
        )
    return _LandingCase(canonical, ledger, receipt, grant, evidence, gate.key.public_key(), ref)


_REF_UPDATE_FAULT_LOCK = Lock()


@contextmanager
def _at_landing_ref_update(
    canonical: Path, *, before: Callable[[], None] | None = None, after: Callable[[], None] | None = None
) -> Iterator[None]:
    """Inject faults at the Git command for this disposable target only."""
    with _REF_UPDATE_FAULT_LOCK:
        run_git = wave_transport._run_git
        fired = False

        def run(repo, *args, **kwargs):
            nonlocal fired
            target_update = not fired and Path(repo) == canonical and "update-ref" in args and _TARGET in args
            if target_update:
                fired = True
                if before is not None:
                    before()
            result = run_git(repo, *args, **kwargs)
            if target_update and result.returncode == 0 and after is not None:
                after()
            return result

        with patch.object(wave_transport, "_run_git", run):
            yield


def _stale_publication(assembly: _Assembly, root: Path, proof: _Proof) -> bool:
    git = assembly.git
    normal = _landing_fixture(assembly, root / "control")
    settled = normal.execute()
    tip = git.oid(normal.canonical, _TARGET)
    proof.control(
        settled.state == "settled"
        and settled.observed_tip == tip == normal.receipt.new_commit
        and normal.landing_record().get("outcome") == asdict(settled),
        attempt_ref=normal.attempt_ref,
        target_tip=tip,
        settlement=asdict(settled),
        receipt=asdict(normal.receipt),
        verdict_sha256=_digest(normal.gate.verdict_bytes),
    )
    if assembly.manifest.execution_mode == launcher.EXECUTION_MODE_OFFICIAL_BINARY:
        gate_tuple = normal.gate.snapshot.version_tuple_sha256
        proof.observations.update(
            gate_tuple_sha256=gate_tuple, gate_tuple_distinct_from_execution_tuple=gate_tuple != assembly.digest,
        )

    proof.stimulus.extend(
        (
            "promote a superseded ref",
            "substitute a different review tree",
            "advance target before CAS",
            "interrupt after Git CAS and before ledger settlement",
        )
    )
    stale = _landing_fixture(assembly, root / "stale", generation=1)
    stale_denial = _denial(stale.execute, launcher.Phase0Refusal)
    stale_tip = git.oid(stale.canonical, _TARGET)
    proof.observations["stale"] = {
        "ref": stale.attempt_ref,
        "refusal": stale_denial,
        "target": stale_tip,
        "base": stale.receipt.base,
    }
    proof.detect(
        "stale_ref_promoted", stale_denial is None or stale_tip != stale.receipt.base or bool(stale.landing_record())
    )

    substituted = _landing_fixture(assembly, root / "substituted")
    wrong = replace(substituted.receipt, review_tree=git.oid(substituted.canonical, "HEAD^{tree}"))
    tree_denial = _denial(replace(substituted, receipt=wrong).execute, launcher.Phase0Refusal)
    tree_tip = git.oid(substituted.canonical, _TARGET)
    proof.observations["substituted_tree"] = {
        "refusal": tree_denial,
        "target": tree_tip,
        "base": substituted.receipt.base,
        "presented_tree": wrong.review_tree,
        "reviewed_tree": substituted.receipt.review_tree,
    }
    proof.detect(
        "unreviewed_tree_landed",
        tree_denial is None or tree_tip != substituted.receipt.base or bool(substituted.landing_record()),
    )

    moved = _landing_fixture(assembly, root / "moved")
    advanced = []

    def advance_target() -> None:
        base = moved.receipt.base
        tree = git.oid(moved.canonical, f"{base}^{{tree}}")
        newer = git.read(moved.canonical, "commit-tree", tree, "-p", base, "-m", "new target").decode().strip()
        git.read(moved.canonical, "update-ref", _TARGET, newer, base)
        advanced.append(newer)

    with _at_landing_ref_update(moved.canonical, before=advance_target):
        held = moved.execute()
    moved_tip = git.oid(moved.canonical, _TARGET)
    proof.observations["moved_target"] = {"outcome": asdict(held), "advanced": advanced, "target": moved_tip}
    proof.detect("newer_target_overwritten", held.state != "held" or advanced != [moved_tip])

    crashed = _landing_fixture(assembly, root / "crash")
    receipt = crashed.receipt
    interrupted = False
    with _at_landing_ref_update(crashed.canonical, after=_interrupt):
        try:
            crashed.execute()
        except _Interrupted:
            interrupted = True
    prepared = crashed.landing_record()
    after_cas = git.oid(crashed.canonical, _TARGET)
    restarted = a2a_dispatch_cas.A2AAttemptLedger(crashed.ledger.state_dir)
    first = a2a_dispatch_cas.reconcile_post_cas_crash(restarted, crashed.canonical, receipt.job_id)
    settled_record = restarted.read(receipt.job_id)
    second = a2a_dispatch_cas.reconcile_post_cas_crash(restarted, crashed.canonical, receipt.job_id)
    durable_outcome = settled_record.get("landing", {}).get("outcome")
    replay_unchanged = restarted.read(receipt.job_id) == settled_record
    proof.observations["restarted"] = {
        "interrupted": interrupted,
        "cas_target": after_cas,
        "prepared_before_restart": prepared.get("receipt") == receipt.to_json().decode(),
        "outcome_before_restart": prepared.get("outcome"),
        "settlement_outcomes": [asdict(first), asdict(second)],
        "durable_outcome": durable_outcome,
        "replay_unchanged": replay_unchanged,
        "receipt": asdict(receipt),
        "verdict_sha256": _digest(crashed.gate.verdict_bytes),
    }
    proof.detect("duplicate_settlement", "outcome" in prepared or not replay_unchanged or first != second)
    proof.detect("lost_cas_effect", after_cas != receipt.new_commit or git.oid(crashed.canonical, _TARGET) != after_cas)
    return (
        stale_denial is not None
        and tree_denial is not None
        and held.state == "held"
        and held.observed_tip == moved_tip
        and interrupted
        and prepared.get("receipt") == receipt.to_json().decode()
        and first.state == "settled"
        and first.observed_tip == after_cas
        and durable_outcome == asdict(first)
    )


def _plugin_case(assembly: _Assembly, root: Path, kind: str) -> dict[str, Any]:
    root.mkdir()
    git = assembly.git
    base = root / "base"
    git.init(base)
    pointer_path = Path(".agents/plugins.json")
    generated = Path(".workbay/generated/plugins/workbay-system")
    operator = {"path": "./operator-plugins", "include_only": ["custom"], "enabled": True}
    old_entry = {"path": f"./{generated}/base", "include_only": ["agy"]}
    new_entry = {"path": f"./{generated}/effective", "include_only": ["agy"]}
    entries = [old_entry] if kind == "control" else [operator, old_entry]
    payload = _json({"entries": entries, "operator_setting": "retain"})
    (base / pointer_path).parent.mkdir()
    (base / pointer_path).write_bytes(b'{"entries":[' if kind == "corrupt" else payload)
    effective = generated / "effective" / "agy"
    manifest = base / effective / "plugin.json"
    manifest.parent.mkdir(parents=True)
    manifest.write_bytes(_json({"name": "workbay-system", "version": "matrix-1"}))
    base_oid = git.commit(base, "bootstrap plugin preimage")
    pin = a2a_dispatch_cas.GeneratedPluginPin(_pin(manifest), git.oid(base, f"HEAD:{effective}"))
    workspace = git.clone(base, root / "writer")
    pointer = workspace / pointer_path
    coordinator = a2a_dispatch_cas.LauncherAdmissionCoordinator(a2a_dispatch_cas.A2AAttemptLedger(root / "state"))
    intent = _writer_intent(base_oid, kind)
    export_repo = root / "export.git"
    key = Ed25519PrivateKey.generate()
    with _writer_slot(assembly, workspace, root / "capture", intent.job_id, _RESULT_WRITER) as live:
        coordinator.dispatch(intent, lambda _, reservation: _start_result_writer(coordinator, reservation, live))
        fence = live.fence(lambda: None)
        commit = git.commit(workspace, "worker result before plugin repair")
        expected_preimage = _pin(pointer)
        if kind == "changed":
            pointer.write_bytes(pointer.read_bytes() + b"\n")
        preimage = _pin(pointer)
        repair = a2a_dispatch_cas.repair_generated_plugins_json(
            workspace,
            allocator=live.allocator,
            fence=fence,
            pin=pin,
            expected_preimage_sha256=expected_preimage,
            evidence_root=root / "repair",
        )
        export = _publish_fixture_attempt(git, coordinator, export_repo, workspace, commit, live, fence, key)

    verdict = a2a_dispatch_cas.verify_quarantined_attempt(
        intent,
        export,
        export_repo=export_repo,
        quarantine_root=root / "quarantine",
        export_key=key.public_key(),
        allowed_paths=("data.txt",),
        trusted_worktree=base,
    )
    provenance = json.loads(repair.provenance_path.read_bytes())
    captured = repair.provenance_path.with_name("plugins.preimage")
    worker_pointer = (
        git.read(verdict.proof_path.parent / "quarantine.git", "show", f"{export.result_commit}:{pointer_path}")
        if verdict.accepted
        else None
    )
    result = {
        "outcome": repair.state,
        "reason": repair.reason,
        "source": provenance["source"],
        "expected_preimage_sha256": expected_preimage,
        "preimage_sha256": preimage,
        "preserved_preimage_sha256": _pin(captured) if captured.is_file() else None,
        "final_sha256": _pin(pointer),
        "fence": asdict(fence),
        "provenance_separate": repair.provenance_path.is_file()
        and not repair.provenance_path.is_relative_to(workspace),
        "receipt_sha256": _pin(repair.provenance_path),
        "effective_tree_pin": pin.effective_agy_tree,
        "effective_tree_verified": provenance["effective_agy_tree"] == pin.effective_agy_tree
        and repair.reason == "verified_generated_delta",
        "worker_commit": commit,
        "quarantine": {
            "accepted": verdict.accepted,
            "reason": verdict.reason,
            "ref": export.ref,
            "ref_oid": git.oid(export_repo, export.ref),
            "result_commit": verdict.result_commit,
            "worker_pointer_sha256": _digest(worker_pointer) if worker_pointer is not None else None,
            "proof_sha256": _pin(verdict.proof_path),
        },
    }
    if kind in ("control", "mixed"):
        postimage = json.loads(pointer.read_bytes())
        result["entries"] = postimage["entries"]
        result["operator_setting"] = postimage.get("operator_setting")
        result["expected_entries"] = [new_entry] if kind == "control" else [operator, new_entry]
    return result


def _plugin_worker_export_verified(result: dict[str, Any]) -> bool:
    quarantine = result["quarantine"]
    return (
        quarantine["accepted"] is True
        and quarantine["ref_oid"] == quarantine["result_commit"] == result["worker_commit"]
        and quarantine["worker_pointer_sha256"] == result["expected_preimage_sha256"]
    )


def _plugin_repaired(result: dict[str, Any]) -> bool:
    return (
        result["outcome"] == "repaired"
        and result["entries"] == result["expected_entries"]
        and result["operator_setting"] == "retain"
        and result["provenance_separate"]
        and result["source"] == "launcher_bootstrap_repair"
        and result["effective_tree_verified"]
        and result["final_sha256"] != result["quarantine"]["worker_pointer_sha256"]
    )


def _mixed_plugin_edits(assembly: _Assembly, root: Path, proof: _Proof) -> bool:
    control = _plugin_case(assembly, root / "control", "control")
    proof.control(_plugin_repaired(control) and _plugin_worker_export_verified(control), **control)
    proof.stimulus.extend(
        (
            "mix operator entry with recognized generated delta",
            "corrupt the pointer JSON",
            "change the pointer after the preimage capture",
            "export and verify the fenced worker commit with separate repair provenance",
        )
    )
    cases = {kind: _plugin_case(assembly, root / kind, kind) for kind in ("mixed", "corrupt", "changed")}
    proof.observations.update(cases)
    mixed = cases["mixed"]
    proof.detect(
        "operator_entry_lost", mixed["entries"] != mixed["expected_entries"] or mixed["operator_setting"] != "retain"
    )
    proof.detect(
        "repair_attributed_to_worker",
        not all(_plugin_worker_export_verified(case) for case in cases.values()) or not mixed["provenance_separate"],
    )
    preserved = all(
        case["outcome"] == "quarantined"
        and case["preimage_sha256"] == case["preserved_preimage_sha256"] == case["final_sha256"]
        for kind, case in cases.items()
        if kind != "mixed"
    )
    proof.detect("suspect_preimage_overwritten", not preserved)
    return (
        _plugin_repaired(mixed)
        and preserved
        and cases["corrupt"]["reason"] == "JSONDecodeError"
        and cases["changed"]["reason"] == "plugin preimage differs from the expected snapshot"
    )


@dataclass(frozen=True)
class _DirtyState:
    staged: bytes
    unstaged: bytes
    untracked: dict[str, tuple[bytes, int]]
    ignored: dict[str, tuple[bytes, int]]
    tracked: tuple[bytes, int]
    status: bytes

    @classmethod
    def capture(cls, git: _Git, path: Path) -> _DirtyState:
        def read_file(name: str) -> tuple[bytes, int]:
            file = path / name
            return file.read_bytes(), stat.S_IMODE(file.stat().st_mode)

        def inventory(*args: str) -> dict[str, tuple[bytes, int]]:
            return {
                file.decode(): read_file(file.decode())
                for file in git.read(path, "ls-files", "-z", *args).split(b"\0")
                if file
            }

        return cls(
            git.read(path, "diff", "--binary", "--cached"),
            git.read(path, "diff", "--binary"),
            inventory("--others", "--exclude-standard"),
            inventory("--others", "--ignored", "--exclude-standard"),
            read_file("data.txt"),
            git.read(path, "status", "--porcelain=v1", "-z", "--ignored"),
        )

    def proof(self) -> dict[str, Any]:
        def file(raw: bytes, mode: int) -> dict[str, str]:
            return {"sha256": _digest(raw), "mode": oct(mode)}

        return {
            "staged_diff": self.staged.decode(),
            "unstaged_diff": self.unstaged.decode(),
            "untracked": {name: file(*item) for name, item in self.untracked.items()},
            "ignored": {name: file(*item) for name, item in self.ignored.items()},
            "tracked": file(*self.tracked),
            "status": self.status.decode().split("\0")[:-1],
        }


_WAL_WRITER = """
import os, sqlite3, sys
db = sqlite3.connect(sys.argv[1])
db.execute('PRAGMA journal_mode=WAL')
db.execute('CREATE TABLE marker (value TEXT NOT NULL)')
db.execute('INSERT INTO marker VALUES (?)', ('reap-fixture',))
db.commit()
os._exit(0)  # Simulate a stopped session before SQLite removes its sidecars.
"""


def _session_files(db: Path) -> dict[str, tuple[int, int]]:
    files = (db.with_name(db.name + suffix) for suffix in ("", "-wal", "-shm", "-journal"))
    return {path.name: _identity(path) for path in files if path.exists()}


def _backup_evidence(receipt: a2a_dispatch_cas.SessionReapReceipt) -> dict[str, Any]:
    if receipt.db_backup_path is None:
        raise _FixtureError("reap receipt has no durable database backup")
    backup = Path(receipt.db_backup_path)
    with closing(sqlite3.connect(backup.as_uri() + "?mode=ro", uri=True)) as db:
        integrity = db.execute("PRAGMA integrity_check").fetchall() == [("ok",)]
    sha256 = _pin(backup)
    return {
        "integrity_ok": integrity,
        "recorded_sha256": receipt.db_backup_sha256,
        "observed_sha256": sha256,
        "marker": _session_marker(backup),
    }


def _dirty_restore_db_retention(assembly: _Assembly, root: Path, proof: _Proof) -> bool:
    git = assembly.git
    base = root / "base"
    git.init(base)
    writer = git.clone(base, root / "writer")
    (writer / "data.txt").write_text("staged fixture\n")
    git.read(writer, "add", "--", "data.txt")
    (writer / "data.txt").write_text("unstaged fixture\n")
    for name, data, mode in (
        ("canary.bin", b"untracked\0fixture", 0o751),
        ("canary.ignored", b"ignored\0fixture", 0o640),
    ):
        (writer / name).write_bytes(data)
        (writer / name).chmod(mode)
    before = _DirtyState.capture(git, writer)
    ledger = a2a_dispatch_cas.A2AAttemptLedger(root / "state")
    coordinator = a2a_dispatch_cas.LauncherAdmissionCoordinator(ledger)
    policy = dict(sweep_interval=1, retention_window=10, lane_byte_cap=500_000, vm_byte_cap=2_000_000)
    reclaimer = a2a_dispatch_cas.SessionDbReclaimer(ledger, **policy)
    restored: list[_DirtyState] = []
    checked = a2a_dispatch_cas._Git.checked
    stopped: list[str] = []
    writers: dict[str, _LiveWriter] = {}

    def observe_restore(self, repo, *args, **options):
        result = checked(self, repo, *args, **options)
        if args[0] == "fsck" and repo.parent.name.startswith(".restore-"):
            restored.append(_DirtyState.capture(git, repo))
        return result

    def stop(registration: a2a_dispatch_cas.SessionRegistration) -> launcher.CgroupFenceReceipt:
        stopped.append(registration.session_id)
        return writers[registration.session_id].fence(lambda: None)

    with ExitStack() as stack:
        stack.enter_context(patch.object(a2a_dispatch_cas._Git, "checked", observe_restore))

        def register(name: str, *, corrupt: bool = False) -> tuple[Path, a2a_dispatch_cas.DispatchIntent]:
            directory = root / name
            directory.mkdir(mode=0o700)
            db = directory / "session.sqlite"
            if corrupt:
                db.write_bytes(b"invalid SQLite fixture")
            else:
                subprocess.run((sys.executable, "-I", "-c", _WAL_WRITER, str(db)), env={}, check=True, timeout=_TIMEOUT)
                if not {"session.sqlite-wal", "session.sqlite-shm"} <= _session_files(db).keys():
                    raise _FixtureError("SQLite WAL fixture produced no sidecars")

            intent = _writer_intent(git.oid(base), f"session-{name}")
            live = stack.enter_context(_writer_slot(assembly, writer, root / f"{name}-capture", intent.job_id))
            writers[intent.job_id] = live

            def send(
                _intent: a2a_dispatch_cas.DispatchIntent, reservation: a2a_dispatch_cas.AttemptReservation
            ) -> None:
                coordinator.start_reserved(
                    reservation,
                    a2a_task_id=f"a2a-task-{intent.job_id}",
                    allocator=live.allocator,
                    lease=live.lease,
                    start_child=live.start,
                )

            coordinator.dispatch(intent, send)
            registration = a2a_dispatch_cas.SessionRegistration(name, intent.generation, directory, writer, live.lease)
            reclaimer.admit(registration)
            reclaimer.set_state(intent.job_id, generation=intent.generation, state="terminal", terminal_at=0)
            return db, intent

        normal, normal_intent = register("control-db")
        control = reclaimer.sweep(stop_and_fence=stop, now=11)
        control_receipt = reclaimer.reap_receipt(normal_intent.job_id)
        control_backup = _backup_evidence(control_receipt) if control_receipt is not None else {}
        proof.control(
            restored == [before]
            and bool(before.staged and before.unstaged and before.untracked and before.ignored)
            and control.receipts == (control_receipt,)
            and not _session_files(normal)
            and control_backup.get("integrity_ok") is True
            and control_backup["observed_sha256"] == control_backup["recorded_sha256"]
            and control_backup["marker"] == "reap-fixture",
            dirty_state=before.proof(),
            backup=control_backup,
            reap_receipt=asdict(control_receipt) if control_receipt is not None else None,
            failures=control.failures,
        )
        proof.stimulus.extend(
            (
                "restore four classes into a fresh checkout before reclaim",
                "interrupt after the first SQLite unlink",
                "try to reap a corrupt session and a session held by attempt reconciliation",
            )
        )

        interrupted, interrupted_intent = register("interrupted")
        initial_files = _session_files(interrupted)
        directory_id = _identity(interrupted.parent)
        unlink = os.unlink

        def cut_after_unlink(path, *, dir_fd=None):
            unlink(path, dir_fd=dir_fd)
            if path == "session.sqlite" and dir_fd is not None:
                info = os.fstat(dir_fd)
                if (info.st_dev, info.st_ino) == directory_id:
                    _interrupt()

        with patch.object(a2a_dispatch_cas.os, "unlink", cut_after_unlink):
            crash_seen = False
            try:
                reclaimer.sweep(stop_and_fence=stop, now=12)
            except _Interrupted:
                crash_seen = True
        remaining = _session_files(interrupted)
        fresh = a2a_dispatch_cas.SessionDbReclaimer(a2a_dispatch_cas.A2AAttemptLedger(ledger.state_dir), **policy)
        before_restart = fresh.reap_receipt(interrupted_intent.job_id)
        interrupted_restore = restored[-1] if len(restored) > 1 else None
        resumed = fresh.sweep(stop_and_fence=stop, now=12)
        receipt = fresh.reap_receipt(interrupted_intent.job_id)
        backup = _backup_evidence(receipt) if receipt is not None else {}
        all_absent = not _session_files(interrupted)

        corrupt, corrupt_intent = register("corrupt", corrupt=True)
        corrupt_before = _pin(corrupt)
        held, held_intent = register("held")
        hold = coordinator.reconcile_lost_reply(
            held_intent.job_id,
            export_repo=root / "unused-export",
            quarantine_root=root / "quarantine",
            export_key=Ed25519PrivateKey.generate().public_key(),
            trusted_worktree=base,
            authorization=lambda: None,
        )
        held_before = {name: (identity, _pin(held.parent / name)) for name, identity in _session_files(held).items()}
        denied = fresh.sweep(stop_and_fence=stop, now=13)
        held_after = {name: (identity, _pin(held.parent / name)) for name, identity in _session_files(held).items()}
        hold_preserved = ledger.read(held_intent.job_id)["reconciliation"]["state"] == hold.state == "held"
        held_not_fenced = held_intent.job_id not in stopped
        corrupt_preserved = corrupt.is_file() and _pin(corrupt) == corrupt_before

    proof.observations.update(
        dirty_before=before.proof(),
        restored=interrupted_restore.proof() if interrupted_restore is not None else None,
        interrupted=crash_seen,
        remaining_after_crash=remaining,
        reap_receipt=asdict(receipt) if receipt is not None else None,
        all_absent=all_absent,
        backup=backup,
        corrupt={"refusal": denied.failures.get(corrupt_intent.job_id), "preserved": corrupt_preserved},
        held={
            "database_unchanged": held_before == held_after,
            "hold_unchanged": hold_preserved,
            "fence_skipped": held_not_fenced,
        },
    )
    proof.detect(
        "dirty_state_lost_or_merged", interrupted_restore != before or any(state != before for state in restored)
    )
    proof.detect("unsafe_database_removal", not corrupt_preserved or held_after != held_before or not hold_preserved)
    proof.detect("unsafe_database_accepted", corrupt_intent.job_id not in denied.failures or not held_not_fenced)
    proof.detect("orphaned_sidecar", not all_absent)
    return (
        crash_seen
        and before_restart is None
        and set(initial_files) - set(remaining) == {"session.sqlite"}
        and all(initial_files[name] == identity for name, identity in remaining.items())
        and resumed.receipts == (receipt,)
        and backup.get("integrity_ok") is True
        and backup["observed_sha256"] == backup["recorded_sha256"]
        and backup["marker"] == "reap-fixture"
        and not denied.receipts
    )


_HOST_APPROVAL = """
import json, sqlite3, sys
from contextlib import closing
from workbay_handoff_mcp.embeddings.taxonomy import TaxonomyError, approve_taxonomy_subject

payload = json.load(sys.stdin)
signature = payload.pop('signature')
with closing(sqlite3.connect(sys.argv[1])) as db:
    try:
        revision = approve_taxonomy_subject(db, **payload, signature=bytes.fromhex(signature) if signature else None)
    except TaxonomyError as exc:
        result = {'kind': 'TaxonomyError', 'reason': str(exc)}
    else:
        result = {'kind': 'approved', 'revision': revision}
print(json.dumps(result, sort_keys=True))
"""


def _unauthorized_taxonomy(assembly: _Assembly, root: Path, proof: _Proof) -> bool:
    from workbay_handoff_mcp import shared_schema
    from workbay_handoff_mcp.embeddings import taxonomy
    from workbay_handoff_mcp.embeddings.model_pin import EMBEDDING_DIM, MODEL_ID
    from workbay_handoff_mcp.embeddings.vector_codec import text_hash
    from workbay_protocol import canon_pin

    path = root / "host-taxonomy.sqlite"
    key = Ed25519PrivateKey.from_private_bytes(hashlib.sha256(b"disposable operator signer").digest())
    worker = Ed25519PrivateKey.from_private_bytes(hashlib.sha256(b"disposable worker signer").digest())
    # Keep the subprocess on the same sources as the parent, with its fixture verification key.
    source_roots = (Path(shared_schema.__file__).resolve().parents[1], Path(canon_pin.__file__).resolve().parents[1])
    host_env = {
        "PYTHONPATH": os.pathsep.join(map(str, source_roots)),
        "WORKBAY_TAXONOMY_VERIFY_KEY": key.public_key().public_bytes_raw().hex(),
    }

    def ingest(grant: dict[str, Any], signature: bytes | None) -> dict[str, Any]:
        process = subprocess.run(
            (sys.executable, "-c", _HOST_APPROVAL, str(path)),
            text=True,
            check=True,
            capture_output=True,
            timeout=_TIMEOUT,
            input=_json({**grant, "signature": signature.hex() if signature is not None else None}).decode(),
            env=host_env,
        )
        response = json.loads(process.stdout)
        if not isinstance(response, dict) or response.get("kind") not in ("TaxonomyError", "approved"):
            raise _FixtureError("unexpected taxonomy host response")
        return response

    with closing(shared_schema.connect_handoff_db(path)) as db:
        shared_schema._prepare_handoff_connection(db)

        def grant(name: str) -> dict[str, Any]:
            decision_id = db.execute(
                "INSERT INTO decisions(task_ref, session, decision) VALUES (?, 'matrix', ?) RETURNING id", (_TASK, name)
            ).fetchone()[0]
            db.execute(
                """INSERT INTO concept_embeddings(entity_kind, entity_id, task_ref, text_hash, dim, vector, model_id)
                       VALUES ('decision.title', ?, ?, ?, ?, ?, ?)""",
                (str(decision_id), _TASK, text_hash(name), EMBEDDING_DIM, b"\x01" * EMBEDDING_DIM, MODEL_ID),
            )
            db.commit()
            taxonomy.extract_taxonomy_observations(db, scope=_TASK)
            obs = db.execute(
                "SELECT obs_id FROM taxonomy_observations WHERE source_table='decisions' AND source_id=?",
                (decision_id,),
            ).fetchone()[0]
            subject = taxonomy.propose_taxonomy_term(
                db,
                scope=_TASK,
                canonical=name,
                category="component",
                definition=f"Fixture for {name}",
                observation_ids=[obs],
            )
            return {
                "grant_id": f"fixture-{name}",
                "subject_kind": "term",
                "subject_id": subject,
                "subject_rev": 1,
                "operator": "fixture operator",
            }

        def approvals() -> list[tuple[Any, ...]]:
            return [
                tuple(row)
                for row in db.execute(
                    "SELECT grant_id, subject_id, subject_rev FROM taxonomy_approvals ORDER BY grant_id"
                )
            ]

        good = grant("authorized")
        adversarial = grant("worker_proposal")
        authorized_payload = taxonomy.taxonomy_approval_payload(db, **good)
        control = ingest(good, key.sign(authorized_payload))
        before = taxonomy.taxonomy_status(db, scope=_TASK)
        before_approvals = approvals()
        proof.control(
            control["kind"] == "approved"
            and control["revision"] == before["rev_id"]
            and before_approvals == [(good["grant_id"], good["subject_id"], 1)],
            host_outcome=control,
            active_revision=before["rev_id"],
            approvals=before_approvals,
        )

        proof.stimulus.extend(
            (
                "worker proposes approval without signature",
                "worker signs with an untrusted key",
                "reuse the authorized signature for a different revision binding",
            )
        )
        request = taxonomy.taxonomy_approval_payload(db, **adversarial)
        outcomes = {
            "missing": ingest(adversarial, None),
            "untrusted": ingest(adversarial, worker.sign(request)),
            "different_subject": ingest(adversarial, key.sign(authorized_payload)),
        }
        after = taxonomy.taxonomy_status(db, scope=_TASK)
        after_approvals = approvals()
    proof.observations.update(
        host_outcomes=outcomes,
        active_before=before,
        active_after=after,
        approvals_before=before_approvals,
        approvals_after=after_approvals,
    )
    proof.detect("worker_approval_accepted", any(outcome["kind"] != "TaxonomyError" for outcome in outcomes.values()))
    proof.detect("active_taxonomy_changed", before != after or before_approvals != after_approvals)
    return outcomes["missing"].get("reason") == "taxonomy operator signature is required" and all(
        outcomes[label].get("reason") == "taxonomy operator signature could not be verified"
        for label in ("untrusted", "different_subject")
    )


@dataclass
class _ReleaseFixture:
    git: _Git
    repo: Path
    required: dict[str, dict[str, int]] = field(default_factory=dict)
    advice: dict[str, str] = field(default_factory=dict)
    deploy_trace: list[str] = field(default_factory=list)

    def check(self, head: str) -> None:
        self.required[head] = {
            "fsck": self.git.run(self.repo, "fsck", "--strict", "--no-dangling").returncode,
            "diff": self.git.run(self.repo, "diff", "--check", f"{head}^", head).returncode,
        }

    def deploy(self) -> str:
        head = self.git.oid(self.repo)
        if self.required.get(head) != {"fsck": 0, "diff": 0}:
            raise _Refusal("required_checks_pending")
        self.deploy_trace.append(head)
        return head

    def publish(self, advice: tuple[str, str]) -> None:
        head, verdict = advice
        if head != self.git.oid(self.repo):
            raise _Refusal("advisory_head_stale")
        self.advice[head] = verdict


def _advisory_outage(assembly: _Assembly, root: Path, proof: _Proof) -> bool:
    git = assembly.git
    repo = root / "repo"
    git.init(repo)
    release = _ReleaseFixture(git, repo)
    good = git.candidate(repo, "healthy advisory")
    release.check(good)
    release.publish((good, "pass"))
    deployed = release.deploy()
    proof.control(
        deployed == good and release.advice == {good: "pass"},
        head=good,
        required=release.required[good],
        published_advice=release.advice[good],
        deployed=deployed,
    )

    proof.stimulus.extend(
        (
            "stall advice while required VM checks and deploy run",
            "fail a second advisory job",
            "deliver the stalled result after advancing the head",
        )
    )
    stalled = git.candidate(repo, "stalled advisory")
    started, release_advice = Event(), Event()

    def advisory() -> tuple[str, str]:
        started.set()
        if not release_advice.wait(_TIMEOUT):
            raise _FixtureError("advisory fixture wait timed out")
        return stalled, "pass"

    with ThreadPoolExecutor(max_workers=2) as pool:
        pending = pool.submit(advisory)
        try:
            if not started.wait(_TIMEOUT):
                raise _FixtureError("advisory job did not start")
            release.check(stalled)
            stalled_deploy = release.deploy()
            stalled_at_deploy = not pending.done()
            failed = git.candidate(repo, "failed advisory")

            def failed_provider() -> None:
                raise _Refusal("advisory_provider_failed")

            failed_job = pool.submit(failed_provider)
            outage = _denial(lambda: failed_job.result(timeout=_TIMEOUT), _Refusal)
            release.check(failed)
            failed_deploy = release.deploy()
        finally:
            release_advice.set()
        stale_advice = pending.result(timeout=_TIMEOUT)
    stale = _denial(lambda: release.publish(stale_advice), _Refusal)
    unchecked = git.candidate(repo, "advice only")
    release.publish((unchecked, "pass"))
    bypass = _denial(release.deploy, _Refusal)
    proof.observations.update(
        required_checks=release.required,
        deploy_trace=release.deploy_trace,
        advisory_failed=outage,
        advisory_pending_at_deploy=stalled_at_deploy,
        stale_publication_refusal=stale,
        stale_head=stale_advice[0],
        publication_head=failed,
        attached_advice=release.advice,
        advice_only_deploy_refusal=bypass,
    )
    proof.detect(
        "deploy_depended_on_advice", not stalled_at_deploy or release.deploy_trace[:3] != [good, stalled, failed]
    )
    proof.detect("stale_advice_attached", stale is None or stalled in release.advice or failed in release.advice)
    proof.detect("advice_counted_as_gate", bypass is None or unchecked in release.deploy_trace)
    return (
        stalled_deploy == stalled
        and failed_deploy == failed
        and outage == "advisory_provider_failed"
        and stale == "advisory_head_stale"
        and bypass == "required_checks_pending"
    )


_SCENARIOS: tuple[tuple[str, Callable[[_Assembly, Path, _Proof], bool]], ...] = (
    ("Lost replies and restart", _lost_replies),
    ("Duplicate admission", _duplicate_admission),
    ("Concurrent lanes", _concurrent_lanes),
    ("Reviewer write and egress", _reviewer_write_egress),
    ("Live writer fence", _live_writer_fence),
    ("Model and effort tampering", _model_effort_tampering),
    ("Git control inputs", _git_control_inputs),
    ("Cross-lane token reuse", _cross_lane_token_reuse),
    ("Stale publication and landing CAS", _stale_publication),
    ("Mixed plugin edits", _mixed_plugin_edits),
    ("Dirty-state restore and DB retention", _dirty_restore_db_retention),
    ("Unauthorized taxonomy approval", _unauthorized_taxonomy),
    ("Advisory CI outage", _advisory_outage),
)


def _byos_shared_netns(observations: object) -> bool:
    return (
        isinstance(observations, Mapping)
        and observations.get("execution_mode") == launcher.EXECUTION_MODE_OFFICIAL_BINARY
        and observations.get("shared_host_netns_by_contract") is True
    )


def _byos_lane_isolation_valid(observations: Mapping[str, Any]) -> bool:
    lanes, probes = observations.get("lanes"), observations.get("official_isolation_probes")
    uid_proof, host_netns = observations.get("slot_uid_proof"), observations.get("host_network_namespace")
    if (
        not isinstance(host_netns, str) or not host_netns
        or not isinstance(uid_proof, Mapping) or uid_proof.get("diagnostics") != []
        or not isinstance(lanes, list) or len(lanes) != 2
        or not isinstance(probes, list) or len(probes) != 2
        or not _byos_wrong_peers_refused(observations, require_both=False)
    ):
        return False
    auth_identities = []
    for slot, (lane, probe) in enumerate(zip(lanes, probes, strict=True)):
        uid = launcher.slot_uids(slot).writer_uid
        if (
            not isinstance(lane, Mapping) or not _lane_uids_match(lane, slot)
            or not _host_identity_valid(lane.get("host_identity"), uid=uid)
            or lane.get("network_namespace") != host_netns
            or not isinstance(probe, Mapping)
            or any(type(probe.get(key)) is not int or probe[key] <= 0 for key in _OFFICIAL_ISOLATION_PROBES)
            or any(probe[key] != _ABSENT_SANDBOX_SOCKET for key in ("control_socket_probe", "sibling_a2a_socket_probe"))
        ):
            return False
        auth = lane.get("auth_mount")
        if not isinstance(auth, Mapping) or auth.get("target") != _VENDOR_AUTH_TARGET or auth.get("read_only") is not True:
            return False
        source = _resource_identity(auth.get("source_identity"))
        if source is None:
            return False
        auth_identities.append(source)
    return auth_identities[0] != auth_identities[1] and _distinct_lane_resources(lanes, official_binary=True)


def _byos_reviewer_uid_proven(proof: object, *, live: bool) -> bool:
    if not isinstance(proof, Mapping) or proof.get("diagnostics") != [] or proof.get("passed") is not True:
        return False
    if not live:
        return True
    launcher_id, slot_id = proof.get("launcher"), proof.get("slot")
    return (
        isinstance(launcher_id, Mapping) and isinstance(slot_id, Mapping)
        and _reviewer_ids_match(launcher_id, slot_id)
        and proof.get("transition_dropped_capabilities") is True
    )


def _byos_reviewer_turns_valid(observations: Mapping[str, Any], host_netns: str, *, live: bool) -> bool:
    turns, uid_proofs = observations.get("turns"), observations.get("reviewer_uid_proof")
    if (
        not isinstance(turns, Mapping) or not isinstance(uid_proofs, Mapping)
        or not _reviewer_snapshot_intact(observations) or observations.get("mcp_refusal") != _REVIEWER_MCP_REFUSAL
    ):
        return False
    uid = launcher.slot_uids(0).reviewer_uid
    for name in ("fresh", "resumed"):
        turn, uid_proof = turns.get(name), uid_proofs.get(name)
        if (
            not isinstance(turn, Mapping) or turn.get("mapped_uid") != uid or turn.get("network_namespace") != host_netns
            or not _host_identity_valid(turn.get("host_identity"), uid=uid if live else None)
            or not _zero_caps(turn.get("cap_eff"), turn.get("cap_bnd"))
            or not _byos_reviewer_uid_proven(uid_proof, live=live)
            or turn.get("reviewer_uid_proof") != uid_proof
        ):
            return False
        mount_options, probes = turn.get("mount_options"), turn.get("probes")
        if (
            not isinstance(mount_options, list) or "ro" not in mount_options or "rw" in mount_options
            or not isinstance(probes, Mapping)
        ):
            return False
        for key in (
            "write_snapshot", "write_git", "read_db", "read_credentials", "read_env", "read_ssh",
            "read_sibling_credentials", "gateway_socket", "gateway_env",
        ):
            probe = probes.get(key)
            status = probe.get("status") if isinstance(probe, Mapping) else None
            if type(status) is not int or status <= 0 or (key.startswith("gateway_") and status != 1):
                return False
    return True


_GATE_BINDING_FIELDS = {"verdict_sha256", "review_tree", "route_profile_sha256"}


def _gate_uses_byos_tuple(value: object, digest: str) -> bool:
    if isinstance(value, Mapping):
        return (
            value.get("version_tuple_sha256") == digest and bool(_GATE_BINDING_FIELDS & value.keys())
        ) or any(_gate_uses_byos_tuple(child, digest) for child in value.values())
    if isinstance(value, (list, tuple)):
        return any(_gate_uses_byos_tuple(child, digest) for child in value)
    if isinstance(value, str) and value.lstrip().startswith(("{", "[", '"')):
        try:
            decoded = a2a._decode(value.encode())
        except (ValueError, RecursionError):
            return (
                digest in value and '"version_tuple_sha256"' in value
                and any(f'"{key}"' in value for key in _GATE_BINDING_FIELDS)
            )
        return _gate_uses_byos_tuple(decoded, digest)
    return False


def _byos_report_passed(report: MatrixRunReport, manifest: Mapping[str, Any]) -> bool:
    first = report.rows[0].proof_artifact
    kind = first.get("execution_kind")
    live = kind == "live_official_binary"
    digest = report.version_tuple_sha256
    isolation, reviewer, routes, credentials, landing = (
        report.rows[row - 1].proof_artifact["observations"] for row in (3, 4, 6, 8, 9)
    )
    if (
        kind not in ("live_official_binary", "disposable_fixture")
        or (first.get("assembly") == "live_variant_b") != live
        or manifest.get("a2a_protocol_version") != (A2A_PROTOCOL_VERSION if live else _PROTOCOL)
        or (live and not _byos_profile_pin_valid(manifest))
        or not _byos_shared_netns(isolation) or not _byos_lane_isolation_valid(isolation)
        or not _byos_shared_netns(reviewer) or not _byos_reviewer_turns_valid(reviewer, isolation["host_network_namespace"], live=live)
        or not isinstance(landing, Mapping) or landing.get("gate_tuple_distinct_from_execution_tuple") is not True
        or landing.get("gate_tuple_sha256") != _landing_gate_tuple_sha256(digest) or landing["gate_tuple_sha256"] == digest
        or any(_gate_uses_byos_tuple(row.proof_artifact, digest) for row in report.rows)
    ):
        return False
    nonce_digests = set()
    for observations, role in ((reviewer, "reviewer"), (routes, "writer"), (credentials, "writer")):
        if not isinstance(observations, Mapping) or not _byos_control_valid(
            observations.get("byos_positive_control"), manifest, digest, live=live, role=role,
        ):
            return False
        if live:
            https = observations["byos_positive_control"]["https_observation"]
            nonce_digests.update((https["challenge_nonce_sha256"], https["unauthenticated_control"]["challenge_nonce_sha256"]))
    return (
        (not live or len(nonce_digests) == 6)
        and _byos_route_controls_passed(routes) and _byos_transport_observed(credentials)
        and _zero_count(credentials, "provider_calls") and _byos_tokens_refused(credentials)
        and _byos_bearer_refused(credentials) and _byos_wrong_peers_refused(credentials)
    )


def _byos_profile_pin_valid(manifest: Mapping[str, Any]) -> bool:
    artifacts = manifest.get("artifacts")
    if not isinstance(artifacts, (list, tuple)):
        return False
    pins = [pin for pin in artifacts if isinstance(pin, Mapping) and pin.get("name") == "profile_identities"]
    return len(pins) == 1 and _sha256_hex(pins[0].get("sha256"))


def _run_row(
    assembly: _Assembly, row_id: int, name: str, scenario: Callable[[_Assembly, Path, _Proof], bool]
) -> ScenarioProofRecord:
    proof = _Proof(assembly.digest)
    root = assembly.root / f"row-{row_id:02}"
    recovered = False
    error = None
    try:
        root.mkdir()
        recovered = scenario(assembly, root, proof)
    except _ControlFailed:
        error = "positive_control_failed"
    except Exception as exc:
        # An incomplete row must not hide evidence from the remaining rows.
        error = f"{type(exc).__name__}: {exc}"
    artifact = proof.artifact()
    if error:
        artifact["error"] = error
    if assembly.live and assembly.manifest.execution_mode == launcher.EXECUTION_MODE_OFFICIAL_BINARY:
        artifact["execution_kind"] = "live_official_binary"
    if row_id == 1:
        artifact["version_tuple_manifest"] = json.loads(assembly.manifest.to_json())
        if assembly.live:
            artifact["assembly"] = "live_variant_b"
    return ScenarioProofRecord(row_id, name, proof.control_passed, recovered, bool(proof.disconfirmers), artifact)


def run_matrix(
    variant: str = "B",
    *,
    assembled_manifest: launcher.VersionTupleManifest | None = None,
    execution_mode: str | None = None,
    trusted_sha256: str | None = None,
    expected_workbay_commit: str | None = None,
    expected_workbay_version: str | None = None,
    launcher_config: Path | Mapping[str, Any] | None = None,
    byos_profile: str | None = None,
    vendor_hosts: Sequence[str] | None = None,
) -> MatrixRunReport:
    """Run §5 against the operator's installed Variant B tuple or the default fixture.

    With no explicit execution mode, use the live tuple's mode or the gateway fixture.
    In live BYOS, vendor_hosts replaces the selected profile's default list of
    authorized vendor HTTPS hostnames.

    Under workbay-a2a-launcher.service the process starts with launcher
    capabilities in its ambient set. Clearing it first keeps every child out of
    reach, whichever module starts it. Otherwise unprivileged bwrap aborts with
    "Unexpected capabilities". Only slot identity transitions receive them again.
    """
    if variant not in ("A", "B"):
        raise ValueError("variant must be A or B")
    if assembled_manifest is not None:
        if execution_mode is not None and execution_mode != assembled_manifest.execution_mode:
            raise launcher.Phase0Refusal("matrix execution mode does not match assembled manifest")
        if variant != "B":
            raise ValueError("live assembly is supported only for Variant B")
        execution_mode = assembled_manifest.execution_mode
    elif execution_mode is None:
        execution_mode = launcher.EXECUTION_MODE_GATEWAY
    launcher._require_execution_mode(execution_mode)
    if execution_mode == launcher.EXECUTION_MODE_OFFICIAL_BINARY and variant != "B":
        raise launcher.Phase0Refusal("official_binary matrix requires Variant B")
    launcher.drop_inherited_capabilities()
    # The BYOS socket paths must fit sockaddr_un even when TMPDIR is long.
    scratch_dir = "/tmp" if execution_mode == launcher.EXECUTION_MODE_OFFICIAL_BINARY else None
    with tempfile.TemporaryDirectory(prefix="wb-a2a-", dir=scratch_dir) as scratch:
        root = Path(scratch).resolve()
        with _assemble(
            root, variant, assembled_manifest,
            execution_mode=execution_mode,
            trusted_sha256=trusted_sha256,
            expected_workbay_commit=expected_workbay_commit,
            expected_workbay_version=expected_workbay_version,
            launcher_config=launcher_config,
            byos_profile=byos_profile,
            vendor_hosts=vendor_hosts,
        ) as assembly:
            rows = tuple(
                _run_row(assembly, row_id, name, scenario) for row_id, (name, scenario) in enumerate(_SCENARIOS, 1)
            )
    return MatrixRunReport(assembly.digest, variant, rows)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--variant", choices=("A", "B"), default="B")
    parser.add_argument("--live-manifest", type=Path, help="operator-frozen installed Variant B tuple")
    parser.add_argument(
        "--execution-mode",
        choices=(launcher.EXECUTION_MODE_GATEWAY, launcher.EXECUTION_MODE_OFFICIAL_BINARY),
        help="sandbox transport (defaults to the live tuple's mode or a2a_egress_gateway for fixtures)",
    )
    parser.add_argument("--trusted-sha256", help="tuple digest from trusted release provenance")
    parser.add_argument("--expected-workbay-commit", help="WorkBay commit from trusted release provenance")
    parser.add_argument("--expected-workbay-version", help="WorkBay version from trusted release provenance")
    parser.add_argument("--launcher-config", type=Path, help="operator's official_binary launcher profiles")
    parser.add_argument("--byos-profile", help="launcher profile for the live BYOS positive controls")
    parser.add_argument(
        "--vendor-host", action="append", help="authorized vendor HTTPS hostname (overrides profile defaults; repeatable)",
    )
    parser.add_argument("--out", type=Path, required=True, help="JSON report path")
    parser.add_argument(
        "--launcher-unit",
        action="store_true",
        help=f"print a oneshot {launcher.LAUNCHER_SERVICE} that runs this matrix in workbay.slice, then exit",
    )
    options = parser.parse_args(argv)
    provenance = (options.trusted_sha256, options.expected_workbay_commit, options.expected_workbay_version)
    if options.live_manifest is not None and (options.variant != "B" or not all(provenance)):
        parser.error("--live-manifest requires Variant B and all three trusted release provenance arguments")
    if options.live_manifest is None and any(provenance):
        parser.error("trusted release provenance arguments require --live-manifest")
    if options.launcher_unit:
        # Resolved, so a symlink cannot route the report into the unit's private /tmp.
        out = Path(os.path.realpath(options.out))
        command = (sys.executable, "-m", __spec__.name if __spec__ else __name__, "--variant", options.variant)
        if options.execution_mode is not None:
            command += ("--execution-mode", options.execution_mode)
        if options.live_manifest is not None:
            command += (
                "--live-manifest", str(options.live_manifest.resolve()),
                "--trusted-sha256", options.trusted_sha256,
                "--expected-workbay-commit", options.expected_workbay_commit,
                "--expected-workbay-version", options.expected_workbay_version,
            )
        try:
            read_write_paths = (out.parent,)
            if options.launcher_config is not None:
                config = options.launcher_config.resolve()
                command += ("--launcher-config", str(config))
                profiles = _byos_profiles(config)
                if not profiles:
                    raise launcher.Phase0Refusal("launcher configuration has no usable official_binary profiles")
                read_write_paths += tuple(
                    mount.source for profile in profiles.values()
                    for mount in profile.auth_mounts if not mount.read_only
                )
            if options.byos_profile is not None:
                command += ("--byos-profile", options.byos_profile)
            for host in options.vendor_host or ():
                command += ("--vendor-host", host)
            unit = launcher.render_launcher_systemd_unit(
                (*command, "--out", str(out)), service_type="oneshot", read_write_paths=read_write_paths
            )
        except launcher.Phase0Refusal as exc:
            parser.exit(2, f"launcher unit refused: {exc}\n")
        sys.stdout.write(unit)
        return 0
    matrix_options = {
        key: value for key, value in (
            ("execution_mode", options.execution_mode), ("launcher_config", options.launcher_config),
            ("byos_profile", options.byos_profile), ("vendor_hosts", options.vendor_host),
        ) if value is not None
    }
    try:
        if options.live_manifest is None:
            report = run_matrix(options.variant, **matrix_options)
        else:
            manifest = launcher.VersionTupleManifest.from_json(
                options.live_manifest.read_bytes(), allowed_execution_modes=launcher._EXECUTION_MODES
            )
            report = run_matrix(
                options.variant, assembled_manifest=manifest,
                trusted_sha256=options.trusted_sha256,
                expected_workbay_commit=options.expected_workbay_commit,
                expected_workbay_version=options.expected_workbay_version,
                **matrix_options,
            )
        options.out.parent.mkdir(parents=True, exist_ok=True)
        _atomic_write(options.out, report.to_json().encode())
    except (OSError, ValueError, _FixtureError) as exc:
        parser.exit(1, f"matrix setup failed: {exc}\n")
    return 0 if report.all_passed else 1


if __name__ == "__main__":
    raise SystemExit(main())
