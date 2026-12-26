#!/usr/bin/env python3
"""Run the Variant B launcher (UID 62000) or model gateway (UID 62001).

The gateway owns the provider profile, credentials, signing key, and egress
listeners. Its admin socket admits requests from the launcher UID. A model
socket accepts the admitted writer or reviewer UID and model-call bearer.
The launcher independently configures the pinned executable and its arguments.
In official_binary mode the launcher owns the A2A bearer and signing key.
It mounts the selected profile's native auth into the pinned agent sandbox.
The agent uses the host network for vendor access. Gate roles require the
gateway transport.

The coordinator reserves a slot, then POSTs a PreparedAttempt to /prepare on
the launcher's private control.sock. The grant is for the slot's A2A service
UID. The separate recovery bearer authorizes tasks/get for the recorded task,
including across expiry and restart. Repeating /prepare for a recovered,
uncollected plan returns a fresh read-only grant and the recorded task ID.
For a completed writer with export bindings, POST the same plan to /export
before /release. The launcher fences the slot and publishes the committed
result with an authority-signed export. An uncollected export can be retried while
its original fenced slot is in custody. POST to /release after collection to
acknowledge collection and leave the slot available for reaping. For a task
consumed by a pre-split daemon, replay its original plan against the preserved
slot lease and gateway admission to register a read-only recovery grant.
Unix execution discovery advertises the bounded JSON-RPC response size in the
deployed capability's maxResponseBytes parameter for clients collecting proofs.
"""

from __future__ import annotations

import argparse
import base64
import ctypes
import fcntl
import functools
import hashlib
import hmac
import json
import math
import os
import re
import secrets
import signal
import socket
import sqlite3
import stat
import struct
import subprocess
import tarfile
import tempfile
import threading
import time
from collections.abc import Callable, Iterator, Mapping
from contextlib import ExitStack, closing, contextmanager, suppress
from dataclasses import InitVar, asdict, dataclass, field, replace
from http import HTTPStatus
from http.client import HTTPException
from http.server import BaseHTTPRequestHandler
from pathlib import Path
from queue import Empty, Queue
from types import MappingProxyType
from typing import Any, cast

from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey, Ed25519PublicKey
from cryptography.hazmat.primitives.serialization import load_pem_private_key
from workbay_orchestrator_mcp.orchestration import a2a_backend_adapter as a2a
from workbay_orchestrator_mcp.orchestration import a2a_egress_gateway as egress
from workbay_orchestrator_mcp.orchestration import a2a_phase0_launcher as launcher
from workbay_orchestrator_mcp.orchestration import a2a_phase0_runtime as runtime
from workbay_orchestrator_mcp.orchestration.adapters.git_control_paths import _is_git_control_path

DEPLOYED_CAPABILITY = "urn:workbay:a2a:variant-b-service"
DISCOVERY_CAPABILITY = "urn:workbay:a2a:variant-b-discovery-only"
EXECUTION_ATTESTATION = "a2a_execution_attestation"
EXECUTION_DOMAIN = b"workbay.a2a.execution.v1\n"
_CANARY_EXECUTION_PROOF = "workbay.canary_execution"
_CANARY_LEASE_ID = re.compile(r"[0-9a-f]{32}")
_EXPORT_SIGNATURE_LENGTH = 128
_EXPORT_SIGNATURE = re.compile(rf"[0-9a-f]{{{_EXPORT_SIGNATURE_LENGTH}}}")
_ATTEMPT_BINDING_FIELDS = (
    "canary_lease_id", "canary_promotion", "export_repo", "export_base", "export_request_digest", "export_grant",
)
_ATTEMPT_TRANSPORT_FIELDS = ("execution_transport", "backend")
_OFFICIAL_BINARY_BACKEND_NAME = re.compile(r"[a-z0-9][a-z0-9._-]{0,63}")
_MAX_OFFICIAL_PROFILE = 65536
_STATUS_FIELDS = {"endpoint", "server_id", "version_tuple_sha256", "pid", "state", "started_at", "active_attempts"}
_PROVIDERS = {
    "codex-remote": {"https://api.openai.com/v1/responses", "https://api.openai.com/v1/chat/completions"},
    "claude-api-remote": {"https://api.anthropic.com/v1/messages"},
    "gemini-api-remote": {"https://generativelanguage.googleapis.com/v1beta/openai/chat/completions"},
}
_SHA256 = re.compile(r"[0-9a-f]{64}")
_TOKEN = re.compile(rb"[A-Za-z0-9_.-]{1,4096}")
_POLL = 0.05
_MAX_ATTEMPT_PACKET = 16384
# Keep the raw sandbox verdict cap for replaying existing intents. New
# intents must also fit the production client's complete response budget.
_MAX_VERDICT = a2a._MAX_BODY
_MAX_IPC_BODY = 8 * 1024 * 1024
_MAX_PUBLIC_RESPONSE = a2a._MAX_BODY
# a2a._ID caps each key ID at 128 ASCII bytes. Budget for both signatures'
# key IDs to grow on rotation, with room for minor receipt metadata changes.
_ROTATION_RESPONSE_HEADROOM = 2 * 128 + 512
_ED25519_SIGNATURE_PLACEHOLDER = bytes(64)
_RETENTION_INTERVAL = 30
_RETENTION_BATCH = 32


class ServiceRefusal(launcher.Phase0Refusal):
    """A service refusal with a fixed, non-sensitive reason."""


class PeerRefusal(egress.GatewayRefusal):
    """The request is outside the admitted peer and audience."""


def _time_limit(seconds: float) -> float:
    if not math.isfinite(seconds) or not 0 < seconds <= 300:
        raise ServiceRefusal("invalid_timeout")
    return seconds


def _directory(path: Path, *modes: int) -> None:
    info = path.lstat()
    if (
        path.resolve(strict=True) != path
        or not stat.S_ISDIR(info.st_mode)
        or info.st_uid != os.geteuid()
        or stat.S_IMODE(info.st_mode) not in modes
    ):
        raise ServiceRefusal("unsafe_service_directory")


def _private_directory(path: Path) -> None:
    if not path.exists():
        # systemd supplies the launcher-owned traversal directory.
        _directory(path.parent, 0o700, 0o711)
        path.mkdir(mode=0o700, exist_ok=True)
    _directory(path, 0o700)


def _private_bytes(path: Path, limit: int, *, owner: tuple[int, int] | None = None) -> bytes:
    if path.parent.resolve(strict=True) != path.parent:
        raise ServiceRefusal("unsafe_private_file")
    try:
        fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    except OSError:
        raise ServiceRefusal("unsafe_private_file") from None
    with os.fdopen(fd, "rb") as stream:
        info = os.fstat(stream.fileno())
        if (
            not stat.S_ISREG(info.st_mode)
            or stat.S_IMODE(info.st_mode) != 0o600
            or (info.st_uid, info.st_gid) != (owner or (os.geteuid(), os.getegid()))
            or info.st_nlink != 1
            or info.st_size > limit
        ):
            raise ServiceRefusal("unsafe_private_file")
        content = stream.read(limit + 1)
        if len(content) > limit:
            raise ServiceRefusal("private_file_too_large")
        return content


def _atomic_status(path: Path, data: dict[str, Any]) -> None:
    with tempfile.NamedTemporaryFile(dir=path.parent, prefix=".status-", delete=False) as stream:
        temporary = Path(stream.name)
        try:
            os.fchmod(stream.fileno(), 0o600)
            stream.write(a2a._encode(data) + b"\n")
            stream.flush()
            os.fsync(stream.fileno())
            temporary.replace(path)
        finally:
            temporary.unlink(missing_ok=True)


def _encode_utf8(value: object) -> bytes:
    return json.dumps(value, separators=(",", ":"), ensure_ascii=False, allow_nan=False).encode(
        "utf-8", errors="backslashreplace",
    )


def _execution_claims(
    scope: egress.AttemptScope, digest: str, tuple_digest: str, key_id: str,
) -> dict[str, Any]:
    return {
        "job_id": scope.job_id,
        "generation": scope.generation,
        "version_tuple_sha256": tuple_digest,
        "result_sha256": digest,
        "key_id": key_id,
    }


def _execution_receipt(
    key: Ed25519PrivateKey, key_id: str, scope: egress.AttemptScope, digest: str, tuple_digest: str,
) -> dict[str, Any]:
    receipt = _execution_claims(scope, digest, tuple_digest, key_id)
    signature = key.sign(EXECUTION_DOMAIN + a2a._encode(receipt))
    return {**receipt, "signature": base64.urlsafe_b64encode(signature).decode("ascii")}


def _completed_response_fits(
    task: a2a.A2ATask, tuple_digest: str, key_id: str, *, canary_bound: bool = False, additional_bytes: int = 0,
) -> bool:
    receipt = _execution_claims(task.scope, "0" * 64, tuple_digest, key_id)
    receipt["signature"] = base64.urlsafe_b64encode(_ED25519_SIGNATURE_PLACEHOLDER).decode("ascii")
    result = {**(task.result or {}), EXECUTION_ATTESTATION: receipt}
    result.pop(_CANARY_EXECUTION_PROOF, None)
    if canary_bound:
        result[_CANARY_EXECUTION_PROOF] = {
            "key_id": key_id, "signature": egress._base64url(_ED25519_SIGNATURE_PLACEHOLDER),
        }
    # A2AClient always supplies a 32-character UUID hex ID. The HTTP handler
    # uses this same encoder and checks the actual reply, including the ID.
    try:
        response = {"jsonrpc": "2.0", "id": "0" * 32, "result": replace(task, result=result).to_wire()}
        return len(_encode_utf8(response)) + additional_bytes <= _MAX_PUBLIC_RESPONSE
    except (ValueError, TypeError, RecursionError):
        return False


@dataclass(frozen=True, slots=True)
class ServiceConfig:
    version_tuple_manifest: Path
    trusted_version_tuple_sha256: str
    expected_workbay_commit: str
    expected_workbay_version: str
    gateway_socket: Path | None
    egress_dir: Path | None
    state_dir: Path
    status_file: Path
    launcher_config_file: Path | None = None
    server_id: str = "workbay-a2a-launcher"
    a2a_protocol_version: str = a2a.A2A_PROTOCOL_VERSION
    socket_path: Path | None = None
    port: int | None = None
    host: str = "127.0.0.1"
    timeout: float = 5.0
    drain_timeout_seconds: float = 30.0
    execution_mode: str = launcher.EXECUTION_MODE_GATEWAY
    signing_key_file: Path | None = None
    verify_public_keys_file: Path | None = None
    key_id: str | None = None


@dataclass(frozen=True, slots=True)
class ProviderRoute:
    backend: str
    profile: egress.RouteProfile

    @classmethod
    def from_wire(cls, value: object) -> ProviderRoute:
        config = a2a._object(value)
        backend, credential = config["backend"], config["credential_type"]
        # ADR-010 D3 and Canon v0.31.1 SECD-01 / SECD-05. Check before reading keys or binding any route.
        if backend == a2a.AGY_REMOTE_BACKEND or credential == a2a.OAUTH_SUBSCRIPTION_CREDENTIAL:
            raise ServiceRefusal("agy_oauth_egress_gateway_forbidden")
        if not isinstance(backend, str) or backend not in _PROVIDERS or credential != a2a.API_KEY_CREDENTIAL:
            raise ServiceRefusal("provider_credential_forbidden")
        profile = dict(a2a._object(config["profile"]))
        if not isinstance(profile.get("endpoint"), str) or profile["endpoint"] not in _PROVIDERS[backend]:
            raise ServiceRefusal("provider_endpoint_forbidden")
        for name in ("input_fields", "effort_path", "reported_model_path", "reported_effort_path", "verdict_path"):
            if name in profile and profile[name] is not None:
                if not isinstance(profile[name], list):
                    raise ServiceRefusal("invalid_provider_profile")
                profile[name] = tuple(profile[name])
        if config.get("executable") == "agy":
            raise ServiceRefusal("agy_oauth_egress_gateway_forbidden")
        route = egress.RouteProfile(**profile)
        if max(route.max_request_bytes, route.max_response_bytes) > a2a._MAX_BODY:
            raise ServiceRefusal("provider_body_limit_exceeded")
        return cls(backend, route)


@dataclass(frozen=True, slots=True)
class LaunchProfile:
    executable: str = "codex"
    args: tuple[str, ...] = ()

    @classmethod
    def load(cls, path: Path | None) -> LaunchProfile:
        if path is None:
            return cls()
        config = a2a._object(a2a._decode(_private_bytes(path, 16384)))
        if not config.keys() <= {"executable", "args"}:
            raise ServiceRefusal("invalid_launcher_profile")
        executable, args = config.get("executable", "codex"), config.get("args", [])
        if executable == "agy":
            raise ServiceRefusal("agy_oauth_egress_gateway_forbidden")
        if (
            executable not in ("codex", "claude")
            or not isinstance(args, list)
            or any(not isinstance(arg, str) or "\0" in arg for arg in args)
        ):
            raise ServiceRefusal("invalid_launcher_profile")
        return cls(executable, tuple(args))


def _profile_path(value: object) -> Path:
    if not isinstance(value, str) or any(char in value for char in "\0\r\n"):
        raise ServiceRefusal("invalid_launcher_profile")
    path = Path(value)
    if not path.is_absolute() or str(path) != value or value.startswith("//") or ".." in path.parts:
        raise ServiceRefusal("invalid_launcher_profile")
    return path


def _profile_mount(value: object) -> launcher.OfficialBinaryMount:
    if not isinstance(value, dict) or not {"source", "target"} <= value.keys() <= {"source", "target", "read_only"}:
        raise ServiceRefusal("invalid_launcher_profile")
    source = _profile_path(value["source"])
    try:
        return launcher.OfficialBinaryMount(source, value["target"], read_only=value.get("read_only", True))
    except ValueError:
        raise ServiceRefusal("invalid_launcher_profile") from None


@dataclass(frozen=True, slots=True)
class OfficialBinaryProfile:
    executable: str
    args: tuple[str, ...]
    auth_mounts: tuple[launcher.OfficialBinaryMount, ...]
    env_vars: Mapping[str, str]
    ca_certs_path: Path | None
    resolv_conf_path: Path | None

    @classmethod
    def from_wire(cls, value: object) -> OfficialBinaryProfile:
        fields = {"executable", "args", "auth_mounts", "env_vars", "ca_certs_path", "resolv_conf_path"}
        if not isinstance(value, dict) or not value.keys() <= fields:
            raise ServiceRefusal("invalid_launcher_profile")
        executable = value.get("executable")
        args = value.get("args", [])
        mounts = value.get("auth_mounts", [])
        env_vars = value.get("env_vars", {})
        if (
            not egress._matches(executable, launcher._TOOL_NAME)
            or executable in launcher._BASE_REQUIRED_TOOLS | launcher._OPTIONAL_TOOLS
            or not isinstance(args, list)
            or any(not isinstance(arg, str) or "\0" in arg for arg in args)
            or not isinstance(mounts, list)
        ):
            raise ServiceRefusal("invalid_launcher_profile")
        try:
            # Also apply the sandbox's XDG path restrictions at provision time.
            launcher._official_binary_environment(a2a._object(env_vars), has_ca_certs="ca_certs_path" in value)
        except ValueError:
            raise ServiceRefusal("invalid_launcher_profile") from None
        auth_mounts = tuple(_profile_mount(mount) for mount in mounts)
        ca_certs = _profile_path(value["ca_certs_path"]) if "ca_certs_path" in value else None
        resolv_conf = _profile_path(value["resolv_conf_path"]) if "resolv_conf_path" in value else None
        return cls(executable, tuple(args), auth_mounts, MappingProxyType(env_vars), ca_certs, resolv_conf)

    def mount_sources(self) -> tuple[Path, ...]:
        return tuple(mount.source for mount in self.auth_mounts) + tuple(
            path for path in (self.ca_certs_path, self.resolv_conf_path) if path is not None
        )


@dataclass(frozen=True, slots=True)
class LauncherProfileMap:
    profiles: Mapping[str, OfficialBinaryProfile]

    @classmethod
    def from_json(cls, raw: bytes) -> LauncherProfileMap:
        if len(raw) > _MAX_OFFICIAL_PROFILE:
            raise ServiceRefusal("invalid_launcher_profile")
        try:
            config = a2a._object(a2a._decode(raw))
        except (ValueError, RecursionError):
            raise ServiceRefusal("invalid_launcher_profile") from None
        if config.keys() != {"execution_mode", "profiles"} or (
            config["execution_mode"] != launcher.EXECUTION_MODE_OFFICIAL_BINARY
        ):
            raise ServiceRefusal("invalid_launcher_profile")
        profiles = config["profiles"]
        if not isinstance(profiles, dict) or not profiles or not all(
            _OFFICIAL_BINARY_BACKEND_NAME.fullmatch(name) for name in profiles
        ):
            raise ServiceRefusal("invalid_launcher_profile")
        return cls(MappingProxyType({name: OfficialBinaryProfile.from_wire(value) for name, value in profiles.items()}))

    @staticmethod
    def identity_bytes(raw: bytes) -> bytes:
        return a2a._encode({
            "execution_mode": launcher.EXECUTION_MODE_OFFICIAL_BINARY,
            "launcher_profile_sha256": hashlib.sha256(raw).hexdigest(),
        })

    def require_pinned(self, executables: Mapping[str, Path], runtime_path: Path) -> None:
        for profile in self.profiles.values():
            path = executables.get(profile.executable)
            if path is None or runtime_path not in path.parents:
                raise ServiceRefusal("invalid_launcher_profile")


@dataclass(frozen=True, slots=True)
class VerifiedConfig:
    manifest: launcher.VersionTupleManifest
    pin: a2a.A2APeerPin
    launch: LaunchProfile | LauncherProfileMap


@dataclass(frozen=True, slots=True)
class GatewayConfig:
    gateway_socket: Path
    egress_dir: Path
    state_dir: Path
    config_file: Path
    signing_key_file: Path
    api_key_file: Path
    key_id: str
    trusted_version_tuple_sha256: str
    timeout: float = 5
    verify_public_keys_file: Path | None = None


def _require_principal(owner: tuple[int, int]) -> None:
    if (os.geteuid(), os.getegid()) != owner:
        raise ServiceRefusal("service_principal_mismatch")


def _verify(config: ServiceConfig) -> VerifiedConfig:
    official_binary = config.execution_mode == launcher.EXECUTION_MODE_OFFICIAL_BINARY
    if official_binary:
        if config.gateway_socket is not None or config.egress_dir is not None:
            raise ServiceRefusal("gateway_options_forbidden_in_official_binary_mode")
        if config.launcher_config_file is None or config.signing_key_file is None or config.key_id is None:
            raise ServiceRefusal("missing_launcher_configuration")
        if not egress._matches(config.key_id, a2a._ID):
            raise ServiceRefusal("invalid_key_id")
    elif config.execution_mode == launcher.EXECUTION_MODE_GATEWAY:
        if any(value is not None for value in (config.signing_key_file, config.verify_public_keys_file, config.key_id)):
            raise ServiceRefusal("gateway_options_forbidden_for_launcher")
        if config.gateway_socket is None or config.egress_dir is None:
            raise ServiceRefusal("missing_launcher_configuration")
    else:
        raise ServiceRefusal("invalid_execution_mode")
    if config.host != "127.0.0.1":
        raise ServiceRefusal("non_loopback_bind_forbidden")
    if (config.socket_path is None) == (config.port is None) or (
        config.port is not None and (type(config.port) is not int or not 0 <= config.port <= 65535)
    ):
        raise ServiceRefusal("invalid_listener_configuration")
    _time_limit(config.timeout)
    _time_limit(config.drain_timeout_seconds)
    if not _SHA256.fullmatch(config.trusted_version_tuple_sha256):
        raise ServiceRefusal("invalid_trusted_version_tuple_sha256")
    if config.a2a_protocol_version != a2a.A2A_PROTOCOL_VERSION:
        raise ServiceRefusal("a2a_protocol_version_mismatch")

    # TEST-22. Check the independent digest before version probes execute anything.
    fd = os.open(config.version_tuple_manifest, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    with os.fdopen(fd, "rb") as stream:
        if not stat.S_ISREG(os.fstat(fd).st_mode):
            raise ServiceRefusal("invalid_version_tuple_file")
        raw = stream.read(65537)
    if len(raw) > 65536 or hashlib.sha256(raw).hexdigest() != config.trusted_version_tuple_sha256:
        raise ServiceRefusal("version_tuple_digest_mismatch")
    manifest = (
        launcher.VersionTupleManifest.from_json(raw, allowed_execution_modes=(launcher.EXECUTION_MODE_OFFICIAL_BINARY,))
        if official_binary else launcher.VersionTupleManifest.from_json(raw)
    )
    if manifest.variant != "variant_b":
        raise ServiceRefusal("variant_b_version_tuple_required")
    digest = launcher.verify_version_tuple(
        manifest,
        expected_workbay_commit=config.expected_workbay_commit,
        expected_workbay_version=config.expected_workbay_version,
        negotiated_a2a_protocol_version=config.a2a_protocol_version,
        expected_execution_mode=launcher.EXECUTION_MODE_OFFICIAL_BINARY if official_binary else None,
    )
    if digest != config.trusted_version_tuple_sha256:
        raise ServiceRefusal("version_tuple_digest_mismatch")
    pin = a2a.A2APeerPin(config.server_id, digest, config.a2a_protocol_version)
    if official_binary:
        profile_bytes = _private_bytes(cast(Path, config.launcher_config_file), _MAX_OFFICIAL_PROFILE)
        profiles = LauncherProfileMap.from_json(profile_bytes)
        runtime_path = Path(manifest.runtime.realpath)
        profiles.require_pinned({program.name: Path(program.realpath) for program in manifest.executables}, runtime_path)
        identity_sha256 = hashlib.sha256(profiles.identity_bytes(profile_bytes)).hexdigest()
        profile_pins = [pin for pin in manifest.artifacts if pin.name == "profile_identities"]
        if len(profile_pins) != 1 or profile_pins[0].sha256 != identity_sha256:
            raise ServiceRefusal("profile_identities_mismatch")
        _require_private_signer(cast(Path, config.signing_key_file), profiles, runtime_path)
        return VerifiedConfig(manifest, pin, profiles)
    profile = LaunchProfile.load(config.launcher_config_file)
    if profile.executable not in {program.name for program in manifest.executables}:
        raise ServiceRefusal("launcher_executable_requires_pin")
    return VerifiedConfig(manifest, pin, profile)


def _require_private_signer(key_path: Path, profiles: LauncherProfileMap, runtime_path: Path) -> None:
    key_path = key_path.resolve()
    # The pinned runtime and every profile mount are visible to the child.
    sources = (path.resolve() for profile in profiles.profiles.values() for path in profile.mount_sources())
    for source in (runtime_path, *sources):
        if key_path.is_relative_to(source) or source.is_relative_to(key_path):
            raise ServiceRefusal("signing_key_overlaps_sandbox_mount")


def _verification_keys(
    key_id: str, path: Path | None, key: Ed25519PrivateKey, owner: tuple[int, int],
) -> dict[str, Ed25519PublicKey]:
    active = key.public_key()
    if path is None:
        return {key_id: active}
    raw = _private_bytes(path, 65536, owner=owner)
    try:
        keys = {
            key_id: Ed25519PublicKey.from_public_bytes(base64.b64decode(encoded, validate=True))
            for key_id, encoded in a2a._object(a2a._decode(raw)).items()
        }
    except (TypeError, ValueError, RecursionError):
        raise ServiceRefusal("invalid_gateway_verification_keys") from None
    if any(not a2a._ID.fullmatch(key_id) for key_id in keys):
        raise ServiceRefusal("invalid_gateway_verification_keys")
    prior = keys.get(key_id)
    if prior is not None and prior.public_bytes_raw() != active.public_bytes_raw():
        raise ServiceRefusal("gateway_verification_key_id_conflict")
    return keys | {key_id: active}


def _signing_key(path: Path, owner: tuple[int, int]) -> Ed25519PrivateKey:
    key_bytes = _private_bytes(path, 16384, owner=owner)
    key = (
        Ed25519PrivateKey.from_private_bytes(key_bytes)
        if len(key_bytes) == 32
        else load_pem_private_key(key_bytes, None)
    )
    if not isinstance(key, Ed25519PrivateKey):
        raise ServiceRefusal("ed25519_signing_key_required")
    return key


def _verify_gateway(
    config: GatewayConfig, owner: tuple[int, int],
) -> tuple[ProviderRoute, Ed25519PrivateKey, bytes, dict[str, Ed25519PublicKey]]:
    _require_principal(owner)
    _time_limit(config.timeout)
    if not _SHA256.fullmatch(config.trusted_version_tuple_sha256) or not a2a._ID.fullmatch(config.key_id):
        raise ServiceRefusal("invalid_gateway_pins")
    route = ProviderRoute.from_wire(a2a._decode(_private_bytes(config.config_file, 65536, owner=owner)))
    key = _signing_key(config.signing_key_file, owner)
    api_key = _private_bytes(config.api_key_file, 4097, owner=owner).removesuffix(b"\n")
    if not _TOKEN.fullmatch(api_key):
        raise ServiceRefusal("invalid_api_key_file")
    return route, key, api_key, _verification_keys(config.key_id, config.verify_public_keys_file, key, owner)


def _verify_stored_receipt(
    raw: dict[str, Any], keys: Mapping[str, Ed25519PublicKey],
) -> egress.GateAttestationReceipt:
    if raw["sealed"] is not True:
        raise egress.GatewayRefusal("invalid_gateway_seal_flags")
    receipt = egress.GateAttestationReceipt.from_json(egress._json_bytes(raw["receipt"]))
    egress._verify_signature(receipt, keys)
    return receipt


def _check_key_rotation(config: GatewayConfig, keys: Mapping[str, Ed25519PublicKey]) -> None:
    path = config.state_dir / "gateway.db"
    deadline = time.monotonic() + config.timeout
    try:
        info = path.lstat()
    except FileNotFoundError:
        return
    _directory(path.parent, 0o700)
    if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1 or info.st_uid != os.geteuid() or info.st_mode & 0o077:
        raise ServiceRefusal("gateway_key_rotation_incompatible")
    try:
        # Read a consistent snapshot of the live journal. Seals survive expiry
        # and can still be needed for uncollected results or custody evidence.
        with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True, timeout=_remaining(deadline))) as db:
            db.set_progress_handler(lambda: int(time.monotonic() >= deadline), 1000)
            if db.execute("SELECT 1 FROM sqlite_schema WHERE name = 'a2a_gateway_admissions'").fetchone() is not None:
                for (payload,) in db.execute("SELECT payload FROM a2a_gateway_admissions"):
                    _remaining(deadline)
                    raw = egress._json_object(payload)
                    if raw["sealed"] is not False or raw["receipt"] is not None:
                        _verify_stored_receipt(raw, keys)
        _remaining(deadline)
    except (OSError, sqlite3.Error, TypeError, ValueError, KeyError, RecursionError):
        raise ServiceRefusal("gateway_key_rotation_incompatible") from None


class ProviderTransport:
    """Send exact gateway bytes over verified TLS with a total call deadline."""

    def __init__(self, route: ProviderRoute, api_key: bytes) -> None:
        if route.profile.endpoint not in _PROVIDERS.get(route.backend, ()) or not _TOKEN.fullmatch(api_key):
            raise ServiceRefusal("invalid_provider_transport_configuration")
        self._route, self._api_key = route, api_key

    def __call__(self, request: egress.UpstreamRequest) -> egress.UpstreamReply:
        if request.endpoint != self._route.profile.endpoint:
            raise ServiceRefusal("provider_endpoint_pin_mismatch")
        timeout = _time_limit(min(request.timeout_seconds, 60.0))
        headers = (
            [b"x-api-key: " + self._api_key, b"anthropic-version: 2023-06-01"]
            if self._route.backend == "claude-api-remote"
            else [b"Authorization: Bearer " + self._api_key]
        )
        curl_config = b"".join(b'header = "' + header + b'"\n' for header in headers)
        # RES-02. curl bounds DNS, TLS, and the response together. The provider
        # credential enters through stdin, and no response diagnostics are logged.
        with tempfile.TemporaryFile() as body:
            body.write(request.body)
            body.seek(0)
            completed = subprocess.run(  # noqa: S603 - fixed executable and exact prevalidated endpoint
                (
                    "/usr/bin/curl",
                    "--disable",
                    "--silent",
                    "--fail",
                    "--proto",
                    "=https",
                    "--noproxy",
                    "*",
                    "--max-redirs",
                    "0",
                    "--max-time",
                    str(timeout),
                    "--max-filesize",
                    str(request.max_response_bytes),
                    "--config",
                    "-",
                    "--header",
                    "Content-Type: application/json",
                    "--data-binary",
                    f"@/proc/self/fd/{body.fileno()}",
                    "--write-out",
                    "\n%{response_code}\n%header{x-request-id}\n%header{request-id}\n%header{x-goog-request-id}",
                    "--",
                    request.endpoint,
                ),
                input=curl_config,
                pass_fds=(body.fileno(),),
                stdout=subprocess.PIPE,
                stderr=subprocess.DEVNULL,
                env={"LC_ALL": "C"},
                check=True,
                timeout=timeout,
            )
        data, code, *ids = completed.stdout.rsplit(b"\n", 4)
        request_id = next((value for value in ids if value), b"")
        if (
            not re.fullmatch(rb"2[0-9]{2}", code)
            or not request_id
            or len(data) > request.max_response_bytes
            or self._api_key in data
            or self._api_key in request_id
        ):
            raise ServiceRefusal("invalid_provider_response")
        return egress.UpstreamReply(request_id.decode("ascii"), data)


@dataclass(frozen=True, slots=True)
class _CanaryPromotion:
    """The promotion identity carried in a prepared canary attempt."""

    promotion_id: str
    version_tuple_sha256: str
    cohort_sha256: str
    promotion_generation: int = 0
    publication_nonce: str | None = None

    def __post_init__(self) -> None:
        if (
            not egress._matches(self.promotion_id, _CANARY_LEASE_ID)
            or not egress._matches(self.version_tuple_sha256, _SHA256)
            or not egress._matches(self.cohort_sha256, _SHA256)
            or not egress._safe_int(self.promotion_generation, minimum=0)
            or (self.publication_nonce is not None and not egress._matches(self.publication_nonce, _CANARY_LEASE_ID))
        ):
            raise ValueError("invalid_canary_binding")


def _canary_binding(lease_id: object, promotion: object) -> tuple[str, _CanaryPromotion] | None:
    if lease_id is None and promotion is None:
        return None
    if not isinstance(lease_id, str) or not _CANARY_LEASE_ID.fullmatch(lease_id) or not isinstance(promotion, dict):
        raise ServiceRefusal("invalid_canary_binding")
    try:
        return lease_id, _CanaryPromotion(**promotion)
    except (TypeError, ValueError):
        raise ServiceRefusal("invalid_canary_binding") from None


def _canary_execution_proof(
    key: Ed25519PrivateKey, key_id: str, task: a2a.A2ATask, promotion: _CanaryPromotion, lease_id: str,
) -> dict[str, str]:
    if task.result is None or _CANARY_EXECUTION_PROOF in task.result or not a2a._ID.fullmatch(key_id):
        raise ServiceRefusal("invalid_canary_execution_result")
    # The promotion nonce identifies the plan. The verifier binds the full terminal task.
    payload = a2a._encode({
        "key_id": key_id,
        "promotion_id": promotion.promotion_id,
        "version_tuple_sha256": promotion.version_tuple_sha256,
        "cohort_sha256": promotion.cohort_sha256,
        "promotion_generation": promotion.promotion_generation,
        "lease_id": lease_id,
        "terminal_sha256": hashlib.sha256(a2a._encode(task.to_wire())).hexdigest(),
    })
    signature = key.sign(b"workbay.a2a.p1.canary.execution.v1\n" + payload)
    return {"key_id": key_id, "signature": egress._base64url(signature)}


@dataclass(frozen=True, slots=True)
class PreparedAttempt:
    scope: egress.AttemptScope
    slot: int
    launch_input_sha256: str
    route_profile_sha256: str
    workspace: Path
    cgroup: Path
    disabled_hooks: Path | None = None
    tree_oid: str | None = None
    gate_base: str | None = None
    canary_lease_id: str | None = None
    canary_promotion: dict[str, Any] | None = None
    export_repo: Path | None = None
    export_base: str | None = None
    export_request_digest: str | None = None
    export_grant: str | None = None
    execution_transport: str | None = None
    backend: str | None = None
    _require_export_reply: InitVar[bool] = field(default=True, kw_only=True)

    def __post_init__(self, _require_export_reply: bool) -> None:
        if self.execution_transport == a2a.OFFICIAL_BINARY_TRANSPORT:
            if (
                not egress._matches(self.backend, _OFFICIAL_BINARY_BACKEND_NAME)
                or self.gate_base is not None
                or self.scope.role in a2a._GATE_ROLES
            ):
                raise ServiceRefusal("invalid_prepared_attempt")
        elif self.execution_transport not in (None, a2a.A2A_EGRESS_GATEWAY_TRANSPORT) or self.backend is not None:
            raise ServiceRefusal("invalid_prepared_attempt")
        grant = self.export_grant
        if grant is not None and (not isinstance(grant, str) or not grant.strip() or not grant.isprintable()):
            raise ServiceRefusal("invalid_export_grant")
        if (
            _require_export_reply
            and any(value is not None for value in (
                self.export_repo, self.export_base, self.export_request_digest, self.export_grant,
            ))
            and not _export_reply_within_limit(self)
        ):
            raise ServiceRefusal("export_reply_exceeds_limit")

    @property
    def effective_export_grant(self) -> str:
        return self.export_grant or self.canary_lease_id or self.scope.job_id

    def to_legacy_wire(self) -> dict[str, Any]:
        return {
            "scope": asdict(self.scope),
            "slot": self.slot,
            "launch_input_sha256": self.launch_input_sha256,
            "route_profile_sha256": self.route_profile_sha256,
            "workspace": os.fspath(self.workspace),
            "cgroup": os.fspath(self.cgroup),
            "disabled_hooks": None if self.disabled_hooks is None else os.fspath(self.disabled_hooks),
            "tree_oid": self.tree_oid,
            "gate_base": self.gate_base,
        }

    def _binding_wire(self) -> dict[str, Any]:
        binding = {name: value for name in _ATTEMPT_BINDING_FIELDS if (value := getattr(self, name)) is not None}
        if self.canary_promotion is not None:
            binding["canary_promotion"] = dict(self.canary_promotion)
        if self.export_repo is not None:
            binding["export_repo"] = os.fspath(self.export_repo)
        return binding

    def _transport_wire(self) -> dict[str, str]:
        return {name: value for name in _ATTEMPT_TRANSPORT_FIELDS if (value := getattr(self, name)) is not None}

    def to_wire(self) -> dict[str, Any]:
        return self.to_legacy_wire() | self._binding_wire() | self._transport_wire()

    @classmethod
    def from_wire(cls, value: object, *, require_export_reply: bool = True) -> PreparedAttempt:
        data = cls._decode_wire(value)
        for key in ("workspace", "cgroup", "disabled_hooks", "export_repo"):
            path = data[key]
            if key in ("disabled_hooks", "export_repo") and path is None:
                continue
            if not isinstance(path, Path):
                raise ServiceRefusal("invalid_prepared_native_path")
            if not path.is_absolute():
                raise ServiceRefusal("prepared_paths_must_be_absolute")
        return cls(_require_export_reply=require_export_reply, **data)

    @classmethod
    def _from_persisted_wire(cls, value: object, *, for_quarantine: bool) -> PreparedAttempt:
        # Reconciliation and retention also need to read plans admitted before
        # the export reply limit was enforced.
        if not for_quarantine:
            return cls.from_wire(value, require_export_reply=False)
        # Reconciliation needs the scope and slot even when a legacy plan's
        # paths are invalid, so it can quarantine the row under slot custody.
        return cls(_require_export_reply=False, **cls._decode_wire(value))

    @staticmethod
    def _decode_wire(value: object) -> dict[str, Any]:
        data = dict(a2a._object(value))
        data["scope"] = egress.AttemptScope(**a2a._object(data["scope"]))
        _canary_binding(data.get("canary_lease_id"), data.get("canary_promotion"))
        for key in ("workspace", "cgroup", "disabled_hooks", "export_repo"):
            path = data.get(key)
            data[key] = Path(path) if isinstance(path, str) else path
        return data

    def validate_native_paths(self) -> None:
        # Recovery can read an old plan after its resources have been reaped.
        # New admission and unconsumed reconciliation validate live paths.
        root = runtime._CGROUP_ROOT
        if not isinstance(self.cgroup, Path) or self.cgroup == root or not self.cgroup.is_relative_to(root):
            raise ServiceRefusal("invalid_prepared_cgroup_path")
        if not isinstance(self.workspace, Path):
            raise ServiceRefusal("invalid_prepared_native_path")
        for path in (self.cgroup, self.workspace, self.disabled_hooks, self.export_repo):
            if path is None:
                continue
            try:
                canonical = isinstance(path, Path) and path.resolve(strict=True) == path and path.is_dir()
            except (OSError, RuntimeError, ValueError):
                canonical = False
            if not canonical:
                raise ServiceRefusal("invalid_prepared_native_path")
        if self.export_repo is not None and (
            self.export_repo.is_relative_to(self.workspace) or self.workspace.is_relative_to(self.export_repo)
        ):
            raise ServiceRefusal("export_repository_overlaps_workspace")


def _remount_capture(path: Path) -> None:
    # The native systemd launcher keeps mount authority in this trusted process.
    # Child execs inherit neither it nor the launcher's other ambient capabilities.
    mount = ctypes.CDLL(None, use_errno=True).mount
    mount.argtypes = (ctypes.c_char_p, ctypes.c_char_p, ctypes.c_char_p, ctypes.c_ulong, ctypes.c_char_p)
    ms_rdonly, ms_nosuid, ms_nodev, ms_noexec, ms_remount, ms_bind = 1, 2, 4, 8, 32, 4096
    if mount(None, os.fsencode(path), None, ms_rdonly | ms_nosuid | ms_nodev | ms_noexec | ms_remount | ms_bind, None):
        raise ServiceRefusal("capture_mount_seal_failed")


def _native_runner(attempt: PreparedAttempt, bearer: str | None, fence_timeout: float) -> runtime.SubprocessRunner:
    def spawn(*args: Any, **kwargs: Any) -> subprocess.Popen[bytes]:
        return launcher.spawn_slot_transition(functools.partial(subprocess.Popen, *args, **kwargs))

    return runtime.SubprocessRunner(
        attempt.cgroup,
        attempt.workspace,
        cgroup_root=runtime._CGROUP_ROOT,
        egress_bearer=bearer,
        fence_timeout=fence_timeout,
        popen=spawn,
        remount=_remount_capture,
    )


@dataclass(frozen=True, slots=True)
class _BoundedSandbox:
    child: runtime.RunningSandbox

    def read_result(self, timeout: float) -> bytes:
        packet = self.child.read_result(timeout)
        # The journal adds base64 around the verdict. Check normalized JSON
        # too, since re-encoding the handoff or request ID can expand it.
        if len(packet) > a2a._MAX_BODY or len(_encode_utf8(a2a._decode(packet))) > a2a._MAX_BODY:
            raise ServiceRefusal("sandbox_output_exceeds_limit")
        return packet


@dataclass(frozen=True, slots=True)
class _BoundedRunner:
    runner: runtime.SandboxRunner

    def start(self, launch: runtime.SandboxTurn) -> runtime.RunningSandbox:
        return _BoundedSandbox(self.runner.start(launch))

    def kill_and_wait(self, lease: launcher.SlotLease) -> launcher.CgroupObservation:
        return self.runner.kill_and_wait(lease)

    def remove_writable_views(self, lease: launcher.SlotLease) -> launcher.MountObservation:
        return self.runner.remove_writable_views(lease)


class _BoundedHTTP:
    """Limit simultaneous HTTP requests and slow header/body traffic."""

    def __init__(self, *args: Any, request_timeout: float, **kwargs: Any) -> None:
        self.request_timeout = request_timeout
        self.capacity = threading.BoundedSemaphore(32)
        super().__init__(*args, **kwargs)

    def process_request(self, request: socket.socket, address: Any) -> None:
        if not self.capacity.acquire(blocking=False):
            self.shutdown_request(request)
            return
        try:
            super().process_request(request, address)
        except BaseException:
            self.capacity.release()
            raise

    def process_request_thread(self, request: socket.socket, address: Any) -> None:
        def expire() -> None:
            with suppress(OSError):
                request.shutdown(socket.SHUT_RDWR)

        timer = threading.Timer(self.request_timeout, expire)
        timer.daemon = True
        timer.start()
        try:
            super().process_request_thread(request, address)
        finally:
            timer.cancel()
            self.capacity.release()


class _PublicRequestHandler(a2a._A2ARequestHandler):
    def _reply(self, status: HTTPStatus, payload: dict[str, Any]) -> None:
        try:
            # UTF-8 keeps an echoed JSON-RPC ID within the request's budget.
            body = _encode_utf8(payload)
        except (ValueError, TypeError, RecursionError):
            self.send_error(HTTPStatus.INTERNAL_SERVER_ERROR, "Invalid A2A response")
            return
        if len(body) > _MAX_PUBLIC_RESPONSE:
            self.send_error(HTTPStatus.INTERNAL_SERVER_ERROR, "A2A response exceeds limit")
            return
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.send_header("Connection", "close")
        self.send_header(a2a._VERSION_HEADER, self.server.service.pin.a2a_protocol_version)
        if status == HTTPStatus.UNAUTHORIZED:
            self.send_header("WWW-Authenticate", "Bearer")
        self.end_headers()
        self.wfile.write(body)


class _PublicServer(_BoundedHTTP, a2a.A2AHTTPServer):
    def __init__(self, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        self.RequestHandlerClass = _PublicRequestHandler


class _GatewayServer(_BoundedHTTP, runtime.EgressGatewayUnixServer):
    pass


def _remaining(deadline: float) -> float:
    remaining = deadline - time.monotonic()
    if remaining <= 0:
        raise TimeoutError
    return remaining


def _export_git(
    repo: Path, *arguments: str, deadline: float, paths: bytes | None = None, commit_date: str | None = None,
) -> bytes:
    env = {
        "PATH": "/usr/bin:/bin",
        "LC_ALL": "C",
        "GIT_CONFIG_NOSYSTEM": "1",
        "GIT_CONFIG_GLOBAL": os.devnull,
        "GIT_TERMINAL_PROMPT": "0",
        "GIT_OPTIONAL_LOCKS": "0",
        "GIT_ALLOW_PROTOCOL": "file",
        "GIT_NO_LAZY_FETCH": "1",
        "GIT_GRAFT_FILE": os.devnull,
    }
    if commit_date is not None:
        env.update(GIT_AUTHOR_DATE=commit_date, GIT_COMMITTER_DATE=commit_date)
    try:
        return subprocess.run(  # noqa: S603 - fixed binary and launcher-bound repository paths
            (
                "/usr/bin/setpriv", "--no-new-privs", "--inh-caps=-all", "--ambient-caps=-all",
                "/usr/bin/git", "--no-replace-objects", "-c", f"core.hooksPath={os.devnull}",
                "-c", "core.fsmonitor=false", "-c", "commit.gpgsign=false", "-c", "fetch.fsckObjects=true",
                "-c", "core.fsync=all", "-c", "gc.auto=0",
                "-C", os.fspath(repo), *arguments,
            ),
            env=env, timeout=_remaining(deadline), check=True,
            stdin=subprocess.DEVNULL if paths is None else None, input=paths,
            stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
        ).stdout
    except subprocess.TimeoutExpired:
        raise TimeoutError from None
    except (OSError, subprocess.CalledProcessError):
        raise ServiceRefusal("attempt_export_git_refused") from None


def _extract_capture_member(archive: tarfile.TarFile, member: tarfile.TarInfo, view: Path) -> None:
    if (
        member.islnk() or not (member.isreg() or member.isdir() or member.issym())
        or any(part.casefold() == ".git" for part in Path(member.name).parts)
    ):
        raise ServiceRefusal("attempt_export_unverified_capture_path")
    filtered = tarfile.data_filter(member, os.fspath(view))
    if not member.issym():
        archive.extract(member, view, filter="data")
        return

    # Git hashes the original target bytes, which the data filter can normalize.
    target = member.linkname
    relative = Path(filtered.name)
    destination = view / relative
    if (
        not target or target.startswith("/") or "\x00" in target
        or relative.is_absolute() or ".." in relative.parts
        or any((view / parent).is_symlink() for parent in reversed(relative.parents))
        or destination.is_symlink() or destination.exists()
    ):
        raise ServiceRefusal("attempt_export_unverified_capture_path")
    destination.parent.mkdir(parents=True, exist_ok=True)
    os.symlink(target, destination)


def _export_workspace_view(plan: PreparedAttempt, state_dir: Path, cleanup: ExitStack, deadline: float) -> Path:
    workspace = plan.workspace
    _remaining(deadline)
    launcher._require_protected(workspace.parent.stat())
    try:
        entries = launcher._tree_entries(workspace, protected=False, skip_root_git=True)
    except launcher.Phase0Refusal as error:
        if not isinstance(error.__cause__, PermissionError):
            raise
    else:
        if all(not stat.S_ISREG(info.st_mode) or os.access(path, os.R_OK) for path, info in entries.items()):
            return workspace

    # Native children create files with umask 077 under their slot UID. If
    # needed, read that UID's sealed view through a capability-free archiver.
    # It receives no writable workspace view or launcher state path.
    view = Path(cleanup.enter_context(tempfile.TemporaryDirectory(dir=state_dir, prefix="view-")))
    with tempfile.TemporaryFile(dir=state_dir) as packet:
        def read_view() -> None:
            subprocess.run(  # noqa: S603 - fixed binary and slot transition over the sealed workspace
                (*launcher.slot_identity_drop_argv(plan.slot), "/usr/bin/tar", "-cf", "-", "--exclude=./.git", "--", "."),
                cwd=workspace, env={"PATH": "/usr/bin:/bin", "LC_ALL": "C"},
                stdin=subprocess.DEVNULL, stdout=packet, stderr=subprocess.DEVNULL,
                timeout=_remaining(deadline), check=True,
            )

        try:
            launcher.spawn_slot_transition(read_view)
        except subprocess.TimeoutExpired:
            raise TimeoutError from None
        except (OSError, subprocess.CalledProcessError):
            raise ServiceRefusal("attempt_export_cannot_read_fenced_workspace") from None
        packet.seek(0)
        try:
            with tarfile.open(fileobj=packet, mode="r:", errorlevel=2) as archive:
                for member in archive:
                    _remaining(deadline)
                    _extract_capture_member(archive, member, view)
        except (ServiceRefusal, TimeoutError):
            raise
        except (tarfile.TarError, OSError, ValueError):
            raise ServiceRefusal("attempt_export_unverified_capture_path") from None
    launcher._tree_entries(view, protected=False)
    return view


def _export_workspace_changes(workspace: Path, view: Path, deadline: float) -> bytes:
    git_dir = workspace / ".git"
    _remaining(deadline)
    if git_dir.resolve() != git_dir or not git_dir.is_dir():
        raise ServiceRefusal("attempt_export_requires_workspace_repository")
    launcher._tree_entries(git_dir, protected=True, allow_symlinks=False)
    if any((git_dir / path).exists() for path in (
        "commondir", "gitdir", "worktrees", "config.worktree", "objects/info/alternates",
        "objects/info/http-alternates", "info/grafts", "shallow",
    )):
        raise ServiceRefusal("attempt_export_unverified_git_metadata")
    # Read the protected config with includes disabled before running any
    # command against it. Export never uses local helper or alternate stores.
    keys = _export_git(
        git_dir, "config", "--file", os.fspath(git_dir / "config"), "--no-includes", "--null", "--name-only", "--list",
        deadline=deadline,
    )
    if any(
        key.startswith((b"include.", b"includeif.", b"filter.", b"diff.", b"uploadpack.", b"url."))
        or key in {b"core.worktree", b"extensions.worktreeconfig", b"extensions.partialclone"}
        or (key.startswith(b"remote.") and key.endswith(b".promisor"))
        for key in keys.split(b"\0")
    ):
        raise ServiceRefusal("attempt_export_unverified_git_config")
    if _export_git(git_dir, "for-each-ref", "--format=%(refname)", "refs/replace", deadline=deadline):
        raise ServiceRefusal("attempt_export_unverified_git_metadata")
    # Git status can run helpers from a populated submodule's local config.
    # Inspect gitlinks directly and keep status in the protected checkout.
    worktree = (f"--git-dir={git_dir}", f"--work-tree={view}", "-c", f"safe.directory={view}")
    entries = _export_git(view, *worktree, "ls-files", "--stage", "-z", deadline=deadline)
    for entry in entries.split(b"\0"):
        if entry.startswith(b"160000 "):
            path = view / os.fsdecode(entry.split(b"\t", 1)[1])
            if path.is_symlink() or (path.exists() and (not path.is_dir() or any(path.iterdir()))):
                raise ServiceRefusal("attempt_export_submodule_unverified")
    status = _export_git(
        view, *worktree, "status", "--porcelain=v1", "-z", "--untracked-files=all", "--no-renames",
        "--ignore-submodules=all", deadline=deadline,
    )
    _export_git(
        view, *worktree, "diff-index", "--cached", "--quiet", "--ignore-submodules=none", "HEAD", "--", deadline=deadline,
    )
    paths = [record[3:] for record in status.split(b"\0") if record]
    if any(_is_git_control_path(os.fsdecode(path)) for path in paths):
        raise ServiceRefusal("attempt_export_git_control_path")
    return b"\0".join(paths) + b"\0" if paths else b""


def _export_head(repo: Path, base: str, deadline: float) -> str:
    head = os.fsdecode(_export_git(repo, "rev-parse", "--verify", "HEAD^{commit}", deadline=deadline)).strip()
    if not egress._matches(head, egress._OID) or len(head) != len(base):
        raise ServiceRefusal("attempt_export_invalid_commit")
    _export_git(repo, "merge-base", "--is-ancestor", base, head, deadline=deadline)
    return head


def _fetch_export_commit(repo: Path, source: Path, head: str, deadline: float) -> None:
    _export_git(
        repo, "fetch", "--no-tags", "--no-write-fetch-head", "--no-auto-maintenance", "--no-recurse-submodules",
        "--", os.fspath(source), head, deadline=deadline,
    )


def _capture_export_commit(
    workspace: Path, view: Path, scratch: Path, base: str, head: str, paths: bytes, deadline: float,
) -> str:
    # The fence seals the whole workspace, including .git. Stage exactly the
    # reported paths from that read-only view using a private index and refs.
    object_format = "sha1" if len(base) == 40 else "sha256"
    _export_git(scratch, "init", "--bare", "--quiet", "--template=", f"--object-format={object_format}", deadline=deadline)
    _fetch_export_commit(scratch, workspace / ".git", head, deadline)
    _export_git(scratch, "update-ref", "HEAD", head, deadline=deadline)
    worktree = (f"--git-dir={scratch}", f"--work-tree={view}", "-c", f"safe.directory={view}")
    _export_git(view, *worktree, "read-tree", head, deadline=deadline)
    _export_git(
        view, *worktree, "--literal-pathspecs", "-c", f"core.excludesFile={workspace / '.git/info/exclude'}",
        "add", "-A", "--pathspec-from-file=-", "--pathspec-file-nul", paths=paths, deadline=deadline,
    )
    # A retry from the same sealed tree derives the same commit identity.
    parent_timestamp = _export_git(scratch, "show", "-s", "--format=%ct", head, deadline=deadline).strip().decode("ascii")
    _export_git(
        view, *worktree, "-c", "user.name=WorkBay Launcher", "-c", "user.email=launcher@workbay.invalid",
        "commit", "-q", "--no-verify", "-m", "workbay a2a writer capture",
        commit_date=f"@{parent_timestamp} +0000", deadline=deadline,
    )
    return _export_head(scratch, base, deadline)


@contextmanager
def _lock_until(lock: Any, deadline: float) -> Iterator[None]:
    if not lock.acquire(timeout=_remaining(deadline)):
        raise TimeoutError
    try:
        _remaining(deadline)
        yield
    finally:
        lock.release()


@contextmanager
def _slot_until(allocator: launcher.SlotAllocator, slot: int, deadline: float) -> Iterator[None]:
    # Take the allocator's own process and persistent locks with a deadline.
    # Its reentrant custody() then observes the very same held locks.
    launcher.slot_uids(slot)
    with _lock_until(allocator._slot_locks[slot], deadline):
        if allocator._state_path is None or allocator._held[slot]:
            yield
            return
        state = allocator._state_path
        path = state.with_name(f".{state.name}.slot-{slot}.lock")
        launcher._prepare_state_file(path)
        with path.open("rb") as stream:
            while True:
                _remaining(deadline)
                try:
                    fcntl.flock(stream, fcntl.LOCK_EX | fcntl.LOCK_NB)
                except BlockingIOError:
                    time.sleep(min(_POLL, _remaining(deadline)))
                else:
                    break
            allocator._held[slot] = True
            try:
                _remaining(deadline)
                yield
            finally:
                allocator._held[slot] = False


class _JsonHandler(BaseHTTPRequestHandler):
    timeout = 5
    reply_limit = _MAX_ATTEMPT_PACKET

    def setup(self) -> None:
        super().setup()
        self.deadline = time.monotonic() + self.server.request_timeout

    def log_message(self, format: str, *args: Any) -> None:
        pass

    def _read(self, limit: int) -> bytes:
        lengths = self.headers.get_all("Content-Length", [])
        if (
            len(lengths) != 1
            or not re.fullmatch(r"[0-9]{1,8}", lengths[0])
            or not 0 < int(lengths[0]) <= limit
            or "Transfer-Encoding" in self.headers
            or self.headers.get_all("Content-Type") != ["application/json"]
        ):
            raise ServiceRefusal("invalid_control_request_framing")
        body = self.rfile.read(int(lengths[0]))
        if len(body) != int(lengths[0]):
            raise ServiceRefusal("incomplete_control_request")
        _remaining(self.deadline)
        return body

    def _reply(self, status: HTTPStatus, data: dict[str, Any]) -> None:
        packet = a2a._encode(data)
        if len(packet) > self.reply_limit:
            status, packet = HTTPStatus.CONFLICT, b'{"ok":false}'
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Cache-Control", "no-store")
        self.send_header("Content-Length", str(len(packet)))
        self.end_headers()
        self.wfile.write(packet)


class _ControlServer(_BoundedHTTP, a2a._Phase0HTTPServer):
    def __init__(self, service: VariantBService, *, socket_path: Path, request_timeout: float) -> None:
        self.service = service
        super().__init__(_ControlHandler, socket_path=socket_path, request_timeout=request_timeout)


class _ControlHandler(_JsonHandler):
    server: _ControlServer

    def do_POST(self) -> None:
        try:
            peer = self.server.connection_peer(self.connection)
            if peer is None or peer.uid != self.server.service.principal_uid:
                self._reply(HTTPStatus.FORBIDDEN, {"ok": False})
                return
            service = self.server.service
            operations = {"/prepare": service.prepare, "/release": service.release, "/export": service.export}
            operation = operations.get(self.path)
            if operation is None:
                self._reply(HTTPStatus.NOT_FOUND, {"ok": False})
                return
            # Release can collect a plan admitted before the export budget check.
            attempt = PreparedAttempt.from_wire(
                a2a._decode(self._read(_MAX_ATTEMPT_PACKET)), require_export_reply=self.path != "/release",
            )
            data = operation(attempt, deadline=self.deadline)
        except Exception:  # noqa: BLE001 - trust boundary, including provider and caller data
            self._reply(HTTPStatus.CONFLICT, {"ok": False, "error": "attempt_control_refused"})
        else:
            self._reply(HTTPStatus.OK, {"ok": True, **data})


@dataclass(slots=True)
class _Listener:
    server: a2a._Phase0HTTPServer

    @classmethod
    def start(cls, server: a2a._Phase0HTTPServer) -> _Listener:
        thread = threading.Thread(target=server.serve_forever, kwargs={"poll_interval": _POLL}, daemon=True)
        try:
            thread.start()
        except BaseException:
            server.server_close()
            raise
        return cls(server)

    def close(self) -> None:
        try:
            self.server.shutdown()
        finally:
            self.server.server_close()


class _GatewayAdminServer(_BoundedHTTP, a2a._Phase0HTTPServer):
    def __init__(self, daemon: GatewayDaemon) -> None:
        self.daemon = daemon
        super().__init__(
            _GatewayAdminHandler, socket_path=daemon.config.gateway_socket, request_timeout=daemon.config.timeout
        )


class _GatewayAdminHandler(_JsonHandler):
    server: _GatewayAdminServer
    reply_limit = _MAX_IPC_BODY

    def do_POST(self) -> None:
        daemon = self.server.daemon
        try:
            peer = self.server.connection_peer(self.connection)
            daemon.require_launcher(peer)
            if self.path != "/gateway":
                self._reply(HTTPStatus.NOT_FOUND, {"ok": False})
                return
            data = daemon.exchange(self._read(_MAX_IPC_BODY), peer, self.deadline)
        except PeerRefusal:
            self._reply(HTTPStatus.FORBIDDEN, {"ok": False})
        except (OSError, launcher.Phase0Refusal):
            self._reply(HTTPStatus.SERVICE_UNAVAILABLE, {"ok": False})
        except (egress.GatewayRefusal, KeyError, TypeError, ValueError, RecursionError):
            self._reply(HTTPStatus.CONFLICT, {"ok": False})
        else:
            self._reply(HTTPStatus.OK, data)


class _ServiceGateway(egress.EgressGateway):
    def __init__(
        self, *, launcher_uid: int, control: egress.SocketIdentity,
        public_keys: Mapping[str, Ed25519PublicKey], **kwargs: Any,
    ) -> None:
        self.control_identity = control
        self.launcher_uid = launcher_uid
        self._public_keys = dict(public_keys)
        super().__init__(launcher_socket=control, **kwargs)

    def _require_launcher(self, peer: egress.SocketPeer | None) -> None:
        if peer is None or peer.uid != self.launcher_uid or peer.listener != self.control_identity:
            raise PeerRefusal("gateway_launcher_peer_refused")

    @contextmanager
    def _state_until(self, deadline: float, *, write: bool = False) -> Iterator[sqlite3.Connection]:
        with _lock_until(self._lock, deadline):
            if self._state_path is None:
                raise egress.GatewayRefusal("gateway_state_unavailable")
            try:
                with _database(self._state_path, deadline) as db:
                    if write:
                        db.execute("BEGIN IMMEDIATE")
                    yield db
            except sqlite3.Error as exc:
                raise egress.GatewayRefusal("gateway_state_unavailable") from exc

    def signing_admission(self, scope: egress.AttemptScope, deadline: float) -> egress._Admission:
        with self._state_until(deadline) as db:
            return self._lookup(scope, db)

    def _restore_admission(self, raw: dict[str, Any]) -> egress._Admission:
        if raw.get("sealed") is not True:
            return super()._restore_admission(raw)
        # Reuse the shared decoder for route, peer, and evidence bindings. Its
        # sealed branch only trusts the active key, so verify the seal here.
        state = super()._restore_admission(raw | {"sealed": False, "receipt": None})
        if state.snapshot is None or state.started_calls != len(state.evidence):
            raise egress.GatewayRefusal("incomplete_gateway_seal_evidence")
        try:
            receipt = _verify_stored_receipt(raw, self._public_keys)
            egress._verify_receipt_binding(
                receipt, state.scope, state.snapshot, state.profile, state.ordered_evidence(), receipt.verdict_sha256,
            )
        except (TypeError, KeyError, ValueError, AttributeError, RecursionError):
            raise egress.GatewayRefusal("invalid_persisted_gateway_admission") from None
        return replace(state, sealed=True, receipt=receipt)

    def recover_gate(
        self, scope: egress.AttemptScope, *, launcher: egress.SocketPeer, snapshot: egress.GateSnapshot,
        verdict: bytes, verdict_request_id: str,
    ) -> egress.SignedGateAttestation | None:
        self._require_launcher(launcher)
        with self._state() as db:
            state = self._lookup(scope, db)
            receipt = state.receipt
            if receipt is None:
                return None
            if state.snapshot != snapshot or receipt.verdict_request_id != verdict_request_id:
                raise egress.GatewayRefusal("sealed_gate_intent_mismatch")
            evidence = state.ordered_evidence()
            egress.verify_gate_receipt(
                receipt, public_keys=self._public_keys, current_scope=scope, snapshot=snapshot,
                profile=state.profile, evidence=evidence, verdict=verdict,
            )
            return egress.SignedGateAttestation(receipt, evidence)

    def preview_gate(
        self, scope: egress.AttemptScope, *, peer: egress.SocketPeer, snapshot: egress.GateSnapshot,
        verdict_sha256: str, verdict_request_id: str,
    ) -> a2a.GateProof:
        self._require_launcher(peer)
        with self._state() as db:
            state = self._lookup(scope, db)
            if state.snapshot != snapshot or state.started_calls != len(state.evidence):
                raise egress.GatewayRefusal("incomplete_gateway_seal_evidence")
            evidence = state.ordered_evidence()
            receipt = egress._receipt_for(
                scope, snapshot, state.profile, evidence, verdict_sha256, verdict_request_id, self._key_id,
                schema_version=1, nonce=None,
            )
        # The preview carries the exact wire metadata and signature length.
        # Signing still occurs after the launcher commits its intent.
        sized = replace(receipt, signature=egress._base64url(_ED25519_SIGNATURE_PLACEHOLDER))
        return a2a.GateProof(b"", egress.SignedGateAttestation(sized, evidence))

    def _save(self, state: egress._Admission, db: sqlite3.Connection) -> None:
        if state.receipt is not None:
            proof = a2a.GateProof(b"", egress.SignedGateAttestation(state.receipt, state.ordered_evidence()))
            if len(a2a._encode(proof.to_wire())) > _MAX_PUBLIC_RESPONSE:
                # Refuse an oversized new seal before committing it. Revoking
                # an admission with a pre-existing receipt must still work.
                recorded = self._get(state.scope, db)
                if recorded is None or recorded.receipt != state.receipt:
                    raise egress.GatewayRefusal("gateway_proof_metadata_exceeds_limit")
        super()._save(state, db)
        # The gateway cannot infer collection or custody from its own rows.
        # Keep the native expiry index closed until the launcher proves both.
        db.execute(
            "UPDATE a2a_gateway_admissions SET eligible_for_purge = 0 WHERE identity = ?",
            (egress._json_bytes(state.scope.identity),),
        )

    def retain(self, scopes: list[egress.AttemptScope]) -> int:
        with self._state(write=True) as db:
            for scope in scopes:
                state = self._get(scope, db)
                if state is None:
                    continue
                if state.scope != scope or not state.revoked or self._clock() < scope.expires_at:
                    raise egress.GatewayRefusal("gateway_retention_binding_refused")
                if not state.evidence and not state.sealed:
                    db.execute(
                        "UPDATE a2a_gateway_admissions SET eligible_for_purge = 1 WHERE identity = ?",
                        (egress._json_bytes(scope.identity),),
                    )
        return self.purge_expired(limit=_RETENTION_BATCH)


def _gateway_path(root: Path, slot: int) -> Path:
    launcher.slot_uids(slot)
    return root / f"egress-{slot}.sock"


@dataclass(frozen=True, slots=True)
class _AttemptExport:
    """The signed attempt export wire fields."""

    repo: str
    job_id: str
    grant: str
    generation: int
    base: str
    result_commit: str
    request_digest: str
    signature: str = field(repr=False)

    @classmethod
    def unsigned(cls, scope: egress.AttemptScope, grant: str, base: str, commit: str, digest: str) -> _AttemptExport:
        if (
            scope.role != "writer"
            or not all(isinstance(value, str) and value for value in (scope.repo, grant))
            or not egress._matches(scope.job_id, egress.JOB_ID_RE)
            or not egress._safe_int(scope.generation)
            or not egress._matches(base, egress._OID)
            or not egress._matches(commit, egress._OID)
            or len(base) != len(commit)
            or not egress._matches(digest, _SHA256)
        ):
            raise egress.GatewayRefusal("invalid_attempt_export_binding")
        return cls(scope.repo, scope.job_id, grant, scope.generation, base, commit, digest, "")

    def sign(self, key: Ed25519PrivateKey) -> _AttemptExport:
        return replace(self, signature=key.sign(self.signed_bytes()).hex())

    @property
    def ref(self) -> str:
        return f"refs/workbay/attempts/{self.job_id}"

    def control_reply(self, export_repo: str) -> dict[str, Any]:
        return {
            "export": asdict(self), "ref": self.ref, "result_commit": self.result_commit, "export_repo": export_repo,
            "grant": self.grant, "fence_verified": True,
        }

    def signed_bytes(self) -> bytes:
        fields = asdict(self)
        del fields["signature"]
        fields["ref"] = self.ref
        # Fixed ASCII field names, strings, and a safe integer match the
        # coordinator's RFC 8785 encoding, including Unicode string values.
        return b"workbay.a2a.attempt-export.v1\n" + json.dumps(
            fields, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False,
        ).encode("utf-8")

    def require_binding(self, scope: egress.AttemptScope, grant: str, base: str, digest: str) -> None:
        if (
            (self.repo, self.job_id, self.grant, self.generation, self.base, self.request_digest)
            != (scope.repo, scope.job_id, grant, scope.generation, base, digest)
            or not egress._safe_int(self.generation)
            or not egress._matches(self.result_commit, egress._OID)
            or len(self.result_commit) != len(base)
            or not egress._matches(self.signature, _EXPORT_SIGNATURE)
        ):
            raise ServiceRefusal("attempt_export_receipt_binding_mismatch")


def _export_reply_within_limit(plan: PreparedAttempt) -> bool:
    base = plan.export_base or "f" * 64
    sample = _AttemptExport(
        repo=plan.scope.repo,
        job_id=plan.scope.job_id,
        grant=plan.effective_export_grant,
        generation=plan.scope.generation,
        base=base,
        result_commit="f" * max(len(base), 64),
        request_digest=plan.export_request_digest or "f" * 64,
        signature="A" * _EXPORT_SIGNATURE_LENGTH,
    )
    export_repo = "" if plan.export_repo is None else os.fspath(plan.export_repo)
    return len(a2a._encode({"ok": True, **sample.control_reply(export_repo)})) <= _MAX_ATTEMPT_PACKET


class GatewayDaemon:
    """Own credentials, Unix listeners, provider calls and signatures."""

    def __init__(
        self,
        config: GatewayConfig,
        *,
        owner: tuple[int, int] = (launcher.GATEWAY_UID, launcher.GATEWAY_UID),
        launcher_uid: int = launcher.LAUNCHER_UID,
        transport_factory: Callable[
            [ProviderRoute, bytes], Callable[[egress.UpstreamRequest], egress.UpstreamReply]
        ] = ProviderTransport,
        clock: Callable[[], float] = time.time,
    ) -> None:
        self.config, self._owner = config, owner
        self._launcher_uid = launcher_uid
        self._transport_factory, self._clock = transport_factory, clock
        self._operation = threading.Lock()
        self._stop = threading.Event()
        self._workers: dict[egress.AttemptScope, _Listener] = {}
        self._admin: _Listener | None = None

    def start(self) -> None:
        cfg = self.config
        self.route, self._key, api_key, public_keys = _verify_gateway(cfg, self._owner)
        _check_key_rotation(cfg, public_keys)
        _directory(cfg.egress_dir, 0o700, 0o711)
        _private_directory(cfg.state_dir)
        _directory(cfg.gateway_socket.parent, 0o700, 0o711)
        server = _GatewayAdminServer(self)
        try:
            self.gateway = _ServiceGateway(
                launcher_uid=self._launcher_uid,
                control=server.listener_identity,
                signing_key=self._key,
                key_id=cfg.key_id,
                public_keys=public_keys,
                send=self._transport_factory(self.route, api_key),
                clock=self._clock,
                state_path=cfg.state_dir / "gateway.db",
            )
            with self.gateway._state(write=True) as db:
                db.execute("UPDATE a2a_gateway_admissions SET eligible_for_purge = 0 WHERE eligible_for_purge = 1")
            if self._launcher_uid != self._owner[0]:
                subprocess.run(  # noqa: S603 - fixed binary and verified socket path
                    ("/usr/bin/setfacl", "-m", f"u:{self._launcher_uid}:rw", "--", str(cfg.gateway_socket)),
                    check=True,
                    timeout=cfg.timeout,
                    stdout=subprocess.DEVNULL,
                    stderr=subprocess.DEVNULL,
                )
            self._admin = _Listener.start(server)
        except BaseException:
            server.server_close()
            raise

    def require_launcher(self, peer: egress.SocketPeer | None) -> None:
        self.gateway._require_launcher(peer)

    def exchange(self, body: bytes, peer: egress.SocketPeer, deadline: float) -> dict[str, Any]:
        self.require_launcher(peer)
        request = a2a._object(a2a._decode(body))
        sent_deadline = request["deadline"]
        if type(sent_deadline) not in (int, float) or not math.isfinite(sent_deadline):
            raise egress.GatewayRefusal("invalid_gateway_deadline")
        deadline = min(deadline, sent_deadline)
        with _lock_until(self._operation, deadline):
            if self._stop.is_set():
                raise ServiceRefusal("gateway_stopping")
            data = self._dispatch(request["operation"], a2a._object(request["arguments"]), peer, deadline)
        return {"ok": True, "result": data}

    def _dispatch(
        self, operation: str, args: dict[str, Any], peer: egress.SocketPeer, deadline: float
    ) -> dict[str, Any]:
        if operation == "describe":
            return {
                "version_tuple_sha256": self.config.trusted_version_tuple_sha256,
                "route_profile_sha256": self.route.profile.sha256,
                "key_id": self.config.key_id,
                "egress_dir": str(self.config.egress_dir),
                "launcher_peer": asdict(peer),
            }
        if operation == "retain":
            scopes = args["scopes"]
            if not isinstance(scopes, list) or len(scopes) > _RETENTION_BATCH:
                raise egress.GatewayRefusal("invalid_retention_batch")
            return {"purged": self.gateway.retain([egress.AttemptScope(**a2a._object(item)) for item in scopes])}
        if operation == "attest_canary_execution":
            return self._attest_canary_execution(args, deadline)

        scope = egress.AttemptScope(**a2a._object(args["scope"]))
        if operation == "admit":
            return self._admit(scope, args, peer, deadline)
        if operation == "revoke":
            self._revoke(scope, args.get("recorded_slot"), args.get("route_sha256"), deadline)
            return {}
        if operation == "authenticate_a2a":
            self.gateway.authenticate_a2a(scope, peer=_decode_peer(args["peer"]), bearer=args["bearer"])
            return {}
        if operation == "preview_gate":
            proof = self.gateway.preview_gate(
                scope, peer=peer, snapshot=egress.GateSnapshot(**a2a._object(args["snapshot"])),
                verdict_sha256=args["verdict_sha256"], verdict_request_id=args["request_id"],
            )
            return {"proof": proof.to_wire()}
        if operation in ("recover_gate", "sign_gate"):
            return self._attest_gate(operation, scope, args, peer)
        if operation == "attest_execution":
            return self._attest_execution(scope, args, deadline)
        if operation == "sign_attempt_export":
            return self._sign_attempt_export(scope, args, deadline)
        raise egress.GatewayRefusal("unknown_gateway_operation")

    def _admit(
        self, scope: egress.AttemptScope, args: dict[str, Any], peer: egress.SocketPeer, deadline: float
    ) -> dict[str, Any]:
        snapshot = egress.GateSnapshot(**a2a._object(args["snapshot"])) if args["snapshot"] is not None else None
        if snapshot is not None and snapshot.version_tuple_sha256 != self.config.trusted_version_tuple_sha256:
            raise egress.GatewayRefusal("gateway_snapshot_pin_mismatch")
        slot = args["slot"]
        public = egress.SocketIdentity(**a2a._object(args["a2a_socket"]))
        profile = self.route.profile
        server = _GatewayServer(
            self.gateway,
            scope,
            _gateway_path(self.config.egress_dir, slot),
            request_timeout=min(profile.timeout_ms / 1000, 60) + self.config.timeout,
        )
        admitted = False
        try:
            _remaining(deadline)
            tokens = self.gateway.admit(
                scope,
                launcher=peer,
                slot=slot,
                egress_socket=server.listener_identity,
                a2a_socket=public,
                profile=profile,
                pinned_route_sha256=args["route_sha256"],
                snapshot=snapshot,
            )
            admitted = True
            _remaining(deadline)
            self._workers[scope] = _Listener.start(server)
        except BaseException:
            try:
                if admitted:
                    self.gateway.revoke(scope, launcher=peer)
            finally:
                server.server_close()
            raise
        return asdict(tokens)

    def _revoke(
        self, scope: egress.AttemptScope, recorded_slot: int | None, route_sha256: str | None, deadline: float,
    ) -> None:
        with self.gateway._state_until(deadline, write=True) as db:
            known = self.gateway._get(scope, db)
            if recorded_slot is not None and (
                known is None or known.scope != scope or known.profile_sha256 != route_sha256
                or known.credentials[egress.Audience.A2A].peer.uid != launcher.slot_uids(recorded_slot).a2a_uid
            ):
                raise egress.GatewayRefusal("recorded_gateway_admission_mismatch")
            if known is not None:
                if known.scope != scope:
                    raise egress.GatewayRefusal("attempt_binding_mismatch")
                if not known.revoked:
                    self.gateway._save(replace(known, revoked=True), db)
        worker = self._workers.pop(scope, None)
        if worker is not None:
            worker.close()

    def _attest_gate(
        self, operation: str, scope: egress.AttemptScope, args: dict[str, Any], peer: egress.SocketPeer
    ) -> dict[str, Any]:
        snapshot = egress.GateSnapshot(**a2a._object(args["snapshot"]))
        verdict = base64.b64decode(args["verdict"], validate=True)
        if len(verdict) > _MAX_VERDICT:
            raise egress.GatewayRefusal("gateway_verdict_exceeds_limit")
        attest = self.gateway.recover_gate if operation == "recover_gate" else self.gateway.sign_gate
        proof = attest(scope, launcher=peer, snapshot=snapshot, verdict=verdict, verdict_request_id=args["request_id"])
        return {"proof": None if proof is None else a2a.GateProof(verdict, proof).to_wire()}

    def _attest_execution(self, scope: egress.AttemptScope, args: dict[str, Any], deadline: float) -> dict[str, Any]:
        digest = args["result_sha256"]
        tuple_digest = args["version_tuple_sha256"]
        if any(not isinstance(value, str) or not _SHA256.fullmatch(value) for value in (digest, tuple_digest)):
            raise egress.GatewayRefusal("invalid_execution_digest")
        admission = self.gateway.signing_admission(scope, deadline)
        if admission.snapshot is not None and admission.snapshot.version_tuple_sha256 != tuple_digest:
            raise egress.GatewayRefusal("execution_tuple_binding_mismatch")
        return _execution_receipt(self._key, self.config.key_id, scope, digest, tuple_digest)

    def _attest_canary_execution(self, args: dict[str, Any], deadline: float) -> dict[str, Any]:
        raw = a2a._object(args["task"])
        scope = egress.AttemptScope(**a2a._object(a2a._object(raw["metadata"])[a2a._EXTENSION_URI]))
        task = a2a.A2ATask.from_wire(raw, scope, None)
        binding = _canary_binding(args["lease_id"], args["promotion"])
        if task.state != "completed" or scope.role != "writer" or binding is None:
            raise egress.GatewayRefusal("invalid_canary_execution")
        lease_id, promotion = binding
        tuple_digest = args.get("admission_tuple_digest")
        if tuple_digest is None:
            tuple_digest = self.config.trusted_version_tuple_sha256
        if promotion.version_tuple_sha256 != tuple_digest:
            raise egress.GatewayRefusal("canary_promotion_tuple_mismatch")
        self.gateway.signing_admission(scope, deadline)
        return {"proof": _canary_execution_proof(self._key, self.config.key_id, task, promotion, lease_id)}

    def _sign_attempt_export(self, scope: egress.AttemptScope, args: dict[str, Any], deadline: float) -> dict[str, Any]:
        export = _AttemptExport.unsigned(scope, args["grant"], args["base"], args["result_commit"], args["request_digest"])
        if not self.gateway.signing_admission(scope, deadline).revoked:
            raise egress.GatewayRefusal("attempt_export_requires_revocation")
        return {"export": asdict(export.sign(self._key))}

    def request_stop(self) -> None:
        self._stop.set()

    def close(self) -> None:
        self.request_stop()
        if self._admin is not None:
            self._admin.close()
            self._admin = None
        with _lock_until(self._operation, time.monotonic() + self.config.timeout), ExitStack() as cleanup:
            for worker in self._workers.values():
                cleanup.callback(worker.close)
            self._workers.clear()

    def serve(self) -> dict[str, Any]:
        self.start()
        try:
            _notify_ready()
            self._stop.wait()
        finally:
            self.close()
        return {"ok": True, "event": "gateway_shutdown"}


def _decode_peer(value: object) -> egress.SocketPeer:
    fields = a2a._object(value)
    return egress.SocketPeer(fields["uid"], egress.SocketIdentity(**a2a._object(fields["listener"])))


class GatewayControlPort:
    """Launcher-facing gateway protocol shared by Unix IPC and offline tests."""

    def __init__(
        self, path: Path, timeout: float, *, exchange: Callable[[bytes, float], dict[str, Any]] | None = None
    ) -> None:
        self._path, self._timeout = path, timeout
        self._exchange = exchange if exchange is not None else self._unix_exchange

    def _unix_exchange(self, body: bytes, deadline: float) -> dict[str, Any]:
        with closing(a2a._UnixHTTPConnection(self._path, timeout=_remaining(deadline))) as client:
            try:
                client.connect()
                connection = client.sock
                size = struct.calcsize("3i")
                _, uid, _ = struct.unpack("3i", connection.getsockopt(socket.SOL_SOCKET, socket.SO_PEERCRED, size))
                if uid != launcher.GATEWAY_UID:
                    raise PeerRefusal("unexpected_gateway_uid")

                def expire() -> None:
                    with suppress(OSError):
                        connection.shutdown(socket.SHUT_RDWR)

                timer = threading.Timer(_remaining(deadline), expire)
                timer.daemon = True
                timer.start()
                try:
                    client.request("POST", "/gateway", body=body, headers={"Content-Type": "application/json"})
                    response = client.getresponse()
                    data = response.read(_MAX_IPC_BODY + 1)
                finally:
                    timer.cancel()
            except (AttributeError, OSError, HTTPException, struct.error):
                raise ServiceRefusal("gateway_control_unavailable") from None
        if response.status == HTTPStatus.SERVICE_UNAVAILABLE:
            raise ServiceRefusal("gateway_control_unavailable")
        if response.status != HTTPStatus.OK or len(data) > _MAX_IPC_BODY:
            raise egress.GatewayRefusal("gateway_control_refused")
        return a2a._object(a2a._decode(data))

    def _call(self, operation: str, *, deadline: float | None = None, **arguments: Any) -> dict[str, Any]:
        deadline = min(deadline if deadline is not None else math.inf, time.monotonic() + self._timeout)
        body = _encode_utf8({"operation": operation, "deadline": deadline, "arguments": arguments})
        if len(body) > _MAX_IPC_BODY:
            raise egress.GatewayRefusal("gateway_request_exceeds_limit")
        response = self._exchange(body, deadline)
        _remaining(deadline)
        if response.get("ok") is not True:
            raise egress.GatewayRefusal("gateway_control_refused")
        return a2a._object(response["result"])

    def describe(self, *, deadline: float | None = None) -> dict[str, Any]:
        return self._call("describe", deadline=deadline)

    def admit(
        self,
        scope: egress.AttemptScope,
        *,
        slot: int,
        a2a_socket: egress.SocketIdentity,
        route_sha256: str,
        snapshot: egress.GateSnapshot | None,
        deadline: float,
    ) -> egress.AttemptTokens:
        data = self._call(
            "admit",
            deadline=deadline,
            scope=asdict(scope),
            slot=slot,
            a2a_socket=asdict(a2a_socket),
            route_sha256=route_sha256,
            snapshot=asdict(snapshot) if snapshot is not None else None,
        )
        if data.keys() != {"a2a", "egress"} or any(not a2a._BEARER.fullmatch(token) for token in data.values()):
            raise egress.GatewayRefusal("invalid_gateway_grant")
        return egress.AttemptTokens(**data)

    def authenticate_a2a(self, scope: egress.AttemptScope, *, peer: egress.SocketPeer, bearer: str) -> None:
        self._call("authenticate_a2a", scope=asdict(scope), peer=asdict(peer), bearer=bearer)

    def revoke(
        self, scope: egress.AttemptScope, *, launcher: egress.SocketPeer | None = None, deadline: float | None = None,
        recorded_slot: int | None = None, route_sha256: str | None = None,
    ) -> None:
        # The runtime's launcher parameter is legacy. The Unix transport reads
        # the credential of this process directly from the accepted connection.
        self._call(
            "revoke", scope=asdict(scope), deadline=deadline, recorded_slot=recorded_slot, route_sha256=route_sha256,
        )

    def recover_gate(self, scope: egress.AttemptScope, **parameters: Any) -> egress.SignedGateAttestation | None:
        return self._gate("recover_gate", scope, **parameters)

    def sign_gate(self, scope: egress.AttemptScope, **parameters: Any) -> egress.SignedGateAttestation | None:
        return self._gate("sign_gate", scope, **parameters)

    def preview_gate(
        self, scope: egress.AttemptScope, snapshot: egress.GateSnapshot, verdict_sha256: str, request_id: str,
    ) -> a2a.GateProof:
        data = self._call(
            "preview_gate", scope=asdict(scope), snapshot=asdict(snapshot),
            verdict_sha256=verdict_sha256, request_id=request_id,
        )
        return a2a.GateProof.from_wire(a2a._object(data["proof"]))

    def _gate(
        self,
        operation: str,
        scope: egress.AttemptScope,
        *,
        snapshot: egress.GateSnapshot,
        verdict: bytes,
        verdict_request_id: str,
        launcher: egress.SocketPeer,
    ) -> egress.SignedGateAttestation | None:
        if len(verdict) > _MAX_VERDICT:
            raise egress.GatewayRefusal("gateway_verdict_exceeds_limit")
        data = self._call(
            operation,
            scope=asdict(scope),
            snapshot=asdict(snapshot),
            request_id=verdict_request_id,
            verdict=base64.b64encode(verdict).decode("ascii"),
        )["proof"]
        if data is None:
            return None
        proof = a2a.GateProof.from_wire(a2a._object(data))
        if proof.verdict != verdict:
            raise egress.GatewayRefusal("gateway_verdict_binding_mismatch")
        return proof.attestation

    def attest_execution(
        self, scope: egress.AttemptScope, digest: str, tuple_digest: str, *, deadline: float | None = None,
    ) -> dict[str, Any]:
        return self._call(
            "attest_execution", scope=asdict(scope), result_sha256=digest, version_tuple_sha256=tuple_digest,
            deadline=deadline,
        )

    def attest_canary_execution(
        self, task: a2a.A2ATask, *, promotion: _CanaryPromotion, lease_id: str, deadline: float,
        admission_tuple_digest: str | None = None,
    ) -> dict[str, Any]:
        data = self._call(
            "attest_canary_execution", task=task.to_wire(), promotion=asdict(promotion), lease_id=lease_id,
            admission_tuple_digest=admission_tuple_digest, deadline=deadline,
        )
        return a2a._object(data["proof"])

    def sign_attempt_export(
        self, scope: egress.AttemptScope, *, grant: str, base: str, result_commit: str, request_digest: str,
        deadline: float,
    ) -> _AttemptExport:
        data = self._call(
            "sign_attempt_export", scope=asdict(scope), grant=grant, base=base, result_commit=result_commit,
            request_digest=request_digest, deadline=deadline,
        )
        return _AttemptExport(**a2a._object(data["export"]))

    def retain(self, scopes: list[egress.AttemptScope], deadline: float) -> int:
        return self._call("retain", deadline=deadline, scopes=[asdict(scope) for scope in scopes])["purged"]


class LocalOfficialBinaryAuthority:
    """Issue live A2A grants and sign results under UID 62000.

    The launcher verifies task, tuple, and export custody in its attempt journal
    before requesting signatures through this in-process port.
    """

    def __init__(self, config: ServiceConfig, owner: tuple[int, int], *, clock: Callable[[], float]) -> None:
        _require_principal(owner)
        if config.signing_key_file is None or config.key_id is None:
            raise ServiceRefusal("missing_launcher_configuration")
        self._key = _signing_key(config.signing_key_file, owner)
        self.key_id = config.key_id
        self.public_keys = MappingProxyType(_verification_keys(self.key_id, config.verify_public_keys_file, self._key, owner))
        self._clock = clock
        self._authorizers: dict[egress.AttemptScope, a2a.LauncherA2ATokenAuthorizer] = {}
        self._lock = threading.Lock()

    def issue(
        self, scope: egress.AttemptScope, peer: egress.SocketPeer, *, deadline: float,
    ) -> tuple[str, a2a.LauncherA2ATokenAuthorizer]:
        _remaining(deadline)
        if scope.role in a2a._GATE_ROLES:
            raise ServiceRefusal("official_binary_gate_attestation_unsupported")
        bearer = secrets.token_urlsafe(32)
        authorizer = a2a.LauncherA2ATokenAuthorizer(scope=scope, a2a_peer=peer, bearer=bearer, clock=self._clock)
        with self._lock:
            if scope in self._authorizers or self._clock() >= scope.expires_at:
                raise ServiceRefusal("invalid_official_binary_admission")
            self._authorizers[scope] = authorizer
        return bearer, authorizer

    def revoke(self, scope: egress.AttemptScope, *, deadline: float | None = None) -> None:
        # Live grants exist only in this process. The attempt journal prevents
        # reissuance on restart, and slot reconciliation completes the fence.
        if deadline is not None:
            _remaining(deadline)
        with self._lock:
            authorizer = self._authorizers.pop(scope, None)
            if authorizer is not None:
                authorizer.revoke()

    def attest_execution(
        self, scope: egress.AttemptScope, digest: str, tuple_digest: str, *, deadline: float,
    ) -> dict[str, Any]:
        _remaining(deadline)
        if scope.role in a2a._GATE_ROLES:
            raise ServiceRefusal("official_binary_gate_attestation_unsupported")
        if not all(egress._matches(value, _SHA256) for value in (digest, tuple_digest)):
            raise ServiceRefusal("invalid_execution_digest")
        return _execution_receipt(self._key, self.key_id, scope, digest, tuple_digest)

    def attest_canary_execution(
        self, task: a2a.A2ATask, *, promotion: _CanaryPromotion, lease_id: str, deadline: float,
        admission_tuple_digest: str,
    ) -> dict[str, str]:
        _remaining(deadline)
        if task.state != "completed" or task.scope.role != "writer":
            raise ServiceRefusal("invalid_canary_execution")
        if promotion.version_tuple_sha256 != admission_tuple_digest:
            raise ServiceRefusal("canary_promotion_tuple_mismatch")
        return _canary_execution_proof(self._key, self.key_id, task, promotion, lease_id)

    def sign_attempt_export(
        self, scope: egress.AttemptScope, *, grant: str, base: str, result_commit: str, request_digest: str,
        deadline: float,
    ) -> _AttemptExport:
        _remaining(deadline)
        export = _AttemptExport.unsigned(scope, grant, base, result_commit, request_digest)
        with self._lock:
            if scope in self._authorizers:
                raise ServiceRefusal("attempt_export_requires_revocation")
        return export.sign(self._key)

    def sign_gate(self, *_args: Any, **_kwargs: Any) -> None:
        raise ServiceRefusal("official_binary_gate_attestation_unsupported")

    recover_gate = preview_gate = sign_gate


class _ResponseBoundRuntime(runtime.VariantBLauncherRuntime):
    """Apply the deployed response budget under the runtime's slot custody."""

    def __init__(
        self, *, scope: egress.AttemptScope, snapshot: egress.GateSnapshot | None, gateway: GatewayControlPort | None,
        peer: egress.SocketPeer | None, execution_key_id: str, runtime_state_path: Path,
        allocator: launcher.SlotAllocator, runner: runtime.SandboxRunner, lease: launcher.SlotLease, canary_bound: bool,
    ) -> None:
        if lease.generation != scope.generation or not lease.lease_token:
            raise ServiceRefusal("runtime_requires_current_attempt_lease")
        self._scope = scope
        self._snapshot = snapshot
        self._gateway = gateway
        self._peer = peer
        self._execution_key_id = execution_key_id
        self._canary_bound = canary_bound
        super().__init__(
            runtime_state_path=runtime_state_path, allocator=allocator, runner=runner, lease=lease,
            attest=self._attest_gate if snapshot is not None else None,
        )

    def _attest_gate(self, verdict: bytes, request_id: str) -> a2a.GateProof | None:
        if self._gateway is None:
            raise ServiceRefusal("official_binary_gate_attestation_unsupported")
        parameters = {
            "launcher": self._peer, "snapshot": self._snapshot, "verdict": verdict, "verdict_request_id": request_id,
        }
        attestation = self._gateway.recover_gate(self._scope, **parameters)
        if attestation is None:
            try:
                attestation = self._gateway.sign_gate(self._scope, **parameters)
            except egress.GatewayRefusal:
                # A lost sign reply may still have committed its seal.
                attestation = self._gateway.recover_gate(self._scope, **parameters)
        return a2a.GateProof(verdict, attestation) if attestation is not None else None

    def _journal_intent(self, task: a2a.A2ATask, lease: launcher.SlotLease, intent: bytes) -> None:
        if intent != runtime._CANCEL_INTENT:
            if self._snapshot is None or self._gateway is None:
                raise ServiceRefusal("gate_snapshot_required")
            packet = a2a._object(a2a._decode(intent))
            verdict_b64 = packet["verdict"]
            verdict_sha256 = hashlib.sha256(base64.b64decode(verdict_b64, validate=True)).hexdigest()
            try:
                proof = self._gateway.preview_gate(task.scope, self._snapshot, verdict_sha256, packet["request_id"])
            except (ValueError, OSError) as error:
                self._settle(replace(task, state="failed"), lease)
                raise ServiceRefusal("gate_response_preflight_failed") from error
            candidate = replace(task, state="completed", result=packet["handoff"], gate=proof)
            # The preview's empty verdict field expands by exactly this many
            # bytes when filled with base64.
            if not _completed_response_fits(
                candidate, lease.version_tuple_sha256, self._execution_key_id,
                additional_bytes=len(verdict_b64) + _ROTATION_RESPONSE_HEADROOM,
            ):
                self._settle(replace(task, state="failed"), lease)
                raise ServiceRefusal("gate_response_exceeds_limit")
        super()._journal_intent(task, lease, intent)

    def _settle(
        self, task: a2a.A2ATask, lease: launcher.SlotLease, fence_sha256: str | None = None, *, intent: bytes | None = None,
    ) -> a2a.A2ATask:
        # Check the actual proof as well. Replay can use a rotated key, and
        # late call evidence can change the receipt after a successful preview.
        if task.state == "completed" and not _completed_response_fits(
            task, lease.version_tuple_sha256, self._execution_key_id,
            canary_bound=self._canary_bound,
            additional_bytes=_ROTATION_RESPONSE_HEADROOM if task.gate is None else 0,
        ):
            if task.gate is not None:
                # The gateway already committed this seal. Keep the matching
                # intent in the journal so recovery can retry settlement.
                raise ServiceRefusal("sealed_gate_response_exceeds_limit")
            task = replace(task, state="failed", result=None)
        return super()._settle(task, lease, fence_sha256, intent=intent)


@dataclass(frozen=True, slots=True)
class _AdmissionGate:
    launcher: a2a.Phase0TaskLauncher
    require_accepting: Callable[[], None]

    @property
    def version_tuple_sha256(self) -> str:
        return self.launcher.version_tuple_sha256

    def submit(self, scope: egress.AttemptScope, turn: a2a.TurnInput, *, authorize: Callable[[], None]) -> a2a.A2ATask:
        def check() -> None:
            authorize()
            self.require_accepting()

        return self.launcher.submit(scope, turn, authorize=check)

    def recorded_task(self, scope: egress.AttemptScope) -> a2a.A2ATask | None:
        return self.launcher.recorded_task(scope)

    def cancel(self, scope: egress.AttemptScope, task_id: str, *, authorize: Callable[[], None]) -> a2a.A2ATask:
        return self.launcher.cancel(scope, task_id, authorize=authorize)


@dataclass(frozen=True, slots=True)
class _AdmittedAttempt:
    plan: PreparedAttempt
    lease: launcher.SlotLease
    launcher: a2a.Phase0TaskLauncher
    runner: runtime.SandboxRunner
    bearer: str | None = field(repr=False)
    recovery_bearer: str | None = field(repr=False)
    authorizer: a2a.LauncherA2ATokenAuthorizer | None = field(default=None, repr=False)

    def recorded_task(self) -> a2a.A2ATask | None:
        return self.launcher.recorded_task(self.plan.scope)


def _lease_digest(lease: launcher.SlotLease) -> str:
    return hashlib.sha256(a2a._encode(asdict(lease))).hexdigest()


def _bearer_digest(bearer: str) -> str:
    return hashlib.sha256(bearer.encode("ascii")).hexdigest()


def _journal_object(packet: str | bytes) -> dict[str, Any]:
    return a2a._object(a2a._decode(packet.encode("utf-8") if isinstance(packet, str) else packet))


@contextmanager
def _database(path: Path, deadline: float) -> Iterator[sqlite3.Connection]:
    launcher._prepare_state_file(path)
    with closing(sqlite3.connect(path, timeout=_remaining(deadline))) as db, db:
        db.execute("PRAGMA synchronous = EXTRA")
        yield db
        _remaining(deadline)


def _slot_state(allocator: launcher.SlotAllocator, slot: int, deadline: float) -> launcher._SlotState | None:
    if allocator._state_path is None:
        return allocator._get(slot)
    with _database(allocator._state_path, deadline) as db:
        row = db.execute("SELECT custody FROM a2a_slots WHERE slot = ?", (slot,)).fetchone()
    if row is None:
        return None
    state = launcher._SlotState.from_json(row[0])
    if state.lease.uids.slot != slot:
        raise ServiceRefusal("persisted_slot_binding_mismatch")
    return state


@dataclass(frozen=True, slots=True)
class _StoredAttempt:
    plan: PreparedAttempt
    lease_sha256: str
    version_tuple_sha256: str
    recovery_sha256: str = field(repr=False)
    released: bool
    collected: bool
    canary_proof_json: str | None
    execution_attestation_json: str | None
    export_receipt_json: str | None

    @classmethod
    def from_row(cls, row: tuple[Any, ...], *, for_quarantine: bool = False) -> _StoredAttempt:
        plan, lease, version_tuple, recovery, released, collected, binding, canary, execution, export, transport = row[:11]
        wire = _journal_object(plan)
        if binding is not None:
            fields = _journal_object(binding)
            if fields.keys() - set(_ATTEMPT_BINDING_FIELDS):
                raise ServiceRefusal("invalid_persisted_attempt_binding")
            wire = wire | fields
        if transport is not None:
            try:
                fields = _journal_object(transport)
            except (TypeError, ValueError, RecursionError):
                raise ServiceRefusal("invalid_persisted_attempt_transport") from None
            if fields.keys() - set(_ATTEMPT_TRANSPORT_FIELDS):
                raise ServiceRefusal("invalid_persisted_attempt_transport")
            wire = wire | fields
        return cls(
            PreparedAttempt._from_persisted_wire(wire, for_quarantine=for_quarantine),
            lease, version_tuple, recovery, bool(released), bool(collected), canary, execution, export,
        )


class _AttemptIndex:
    """Index recovery credentials alongside the runtime's single task journal."""

    _SELECT = """SELECT plan, lease_sha256, version_tuple_sha256, recovery_sha256, released, collected,
        binding_json, canary_proof_json, execution_attestation_json, export_receipt_json, transport_json, p.repo, p.job_id
        FROM a2a_prepared_plans p LEFT JOIN a2a_attempt_bindings b USING (repo, job_id)
        LEFT JOIN a2a_attempt_transports t USING (repo, job_id)"""

    def __init__(self, path: Path, timeout: float) -> None:
        self.path = path
        deadline = time.monotonic() + timeout
        with _database(path, deadline) as db:
            db.execute("BEGIN IMMEDIATE")
            db.execute("""CREATE TABLE IF NOT EXISTS a2a_prepared_plans (
                repo TEXT NOT NULL,
                job_id TEXT NOT NULL,
                plan BLOB,
                lease_sha256 TEXT NOT NULL,
                version_tuple_sha256 TEXT NOT NULL,
                recovery_sha256 TEXT NOT NULL,
                expires_at INTEGER NOT NULL,
                released INTEGER NOT NULL DEFAULT 0,
                collected INTEGER NOT NULL DEFAULT 0,
                scan_at REAL NOT NULL DEFAULT 0,
                PRIMARY KEY (repo, job_id)
            )""")
            db.execute(
                "CREATE UNIQUE INDEX IF NOT EXISTS a2a_one_open_plan ON a2a_prepared_plans (released) WHERE released = 0"
            )
            db.execute("""CREATE INDEX IF NOT EXISTS a2a_plan_retention
                ON a2a_prepared_plans (scan_at, expires_at) WHERE collected = 1 AND plan IS NOT NULL""")
            db.execute("""CREATE TABLE IF NOT EXISTS a2a_attempt_bindings (
                repo TEXT NOT NULL,
                job_id TEXT NOT NULL,
                binding_json TEXT NOT NULL,
                canary_proof_json TEXT,
                execution_attestation_json TEXT,
                export_receipt_json TEXT,
                PRIMARY KEY (repo, job_id)
            )""")
            db.execute("""CREATE TABLE IF NOT EXISTS a2a_attempt_transports (
                repo TEXT NOT NULL,
                job_id TEXT NOT NULL,
                transport_json TEXT NOT NULL,
                PRIMARY KEY (repo, job_id)
            )""")
            self._migrate_bindings(db, deadline)

    @staticmethod
    def _migrate_bindings(db: sqlite3.Connection, deadline: float) -> None:
        # A rolled-back daemon can retire a plan without seeing its companion rows.
        db.execute("""DELETE FROM a2a_attempt_bindings
            WHERE NOT EXISTS (
                SELECT 1 FROM a2a_prepared_plans p
                WHERE p.repo = a2a_attempt_bindings.repo
                  AND p.job_id = a2a_attempt_bindings.job_id
                  AND p.plan IS NOT NULL
            )""")
        db.execute("""DELETE FROM a2a_attempt_transports
            WHERE NOT EXISTS (
                SELECT 1 FROM a2a_prepared_plans p
                WHERE p.repo = a2a_attempt_transports.repo
                  AND p.job_id = a2a_attempt_transports.job_id
                  AND p.plan IS NOT NULL
            )""")
        # The pre-cutover service wrote extension fields inline. Move them as
        # raw wire data so reconciliation can still quarantine invalid paths.
        # Check on every start to include rows written during a rollback.
        rows = db.execute(
            "SELECT repo, job_id, plan FROM a2a_prepared_plans WHERE instr(plan, ?) OR instr(plan, ?)",
            (b'"canary_', b'"export_'),
        )
        for repo, job_id, packet in rows:
            _remaining(deadline)
            plan = _journal_object(packet)
            binding = {name: plan.pop(name) for name in _ATTEMPT_BINDING_FIELDS if name in plan}
            if binding:
                db.execute(
                    "INSERT INTO a2a_attempt_bindings (repo, job_id, binding_json) VALUES (?, ?, ?)",
                    (repo, job_id, a2a._encode(binding).decode("ascii")),
                )
                db.execute(
                    "UPDATE a2a_prepared_plans SET plan = ? WHERE repo = ? AND job_id = ?",
                    (a2a._encode(plan), repo, job_id),
                )
        # Earlier BYOS candidates wrote these fields to the legacy binding.
        rows = db.execute(
            "SELECT repo, job_id, binding_json FROM a2a_attempt_bindings WHERE instr(binding_json, ?) OR instr(binding_json, ?)",
            ('"execution_transport"', '"backend"'),
        )
        for repo, job_id, packet in rows:
            _remaining(deadline)
            binding = _journal_object(packet)
            transport = {name: binding.pop(name) for name in _ATTEMPT_TRANSPORT_FIELDS if name in binding}
            if transport:
                db.execute(
                    "INSERT INTO a2a_attempt_transports (repo, job_id, transport_json) VALUES (?, ?, ?)",
                    (repo, job_id, a2a._encode(transport).decode("ascii")),
                )
                db.execute(
                    "UPDATE a2a_attempt_bindings SET binding_json = ? WHERE repo = ? AND job_id = ?",
                    (a2a._encode(binding).decode("ascii"), repo, job_id),
                )

    @staticmethod
    def _binding(scope: egress.AttemptScope) -> tuple[str, str]:
        return scope.repo, scope.job_id

    @staticmethod
    def _runtime_exists(db: sqlite3.Connection) -> bool:
        return db.execute("SELECT 1 FROM sqlite_schema WHERE name = 'a2a_runtime_tasks'").fetchone() is not None

    def find(self, scope: egress.AttemptScope, deadline: float) -> _StoredAttempt | None:
        with _database(self.path, deadline) as db:
            row = db.execute(
                self._SELECT + " WHERE p.repo = ? AND p.job_id = ?", self._binding(scope),
            ).fetchone()
        if row is None:
            return None
        if row[0] is None:
            raise PeerRefusal("retired_attempt")
        entry = _StoredAttempt.from_row(row)
        if entry.plan.scope != scope:
            raise PeerRefusal("attempt_scope_mismatch")
        return entry

    def open_attempt(self, deadline: float) -> _StoredAttempt | None:
        with _database(self.path, deadline) as db:
            row = db.execute(self._SELECT + " WHERE released = 0").fetchone()
        if row is None:
            return None
        entry = _StoredAttempt.from_row(row, for_quarantine=True)
        if self._binding(entry.plan.scope) != row[-2:]:
            raise ServiceRefusal("open_plan_scope_mismatch")
        return entry

    def reserve(
        self, plan: PreparedAttempt, lease: launcher.SlotLease, bearer: str, deadline: float, *, adopt: bool = False
    ) -> None:
        with _database(self.path, deadline) as db:
            db.execute("BEGIN IMMEDIATE")
            binding = self._binding(plan.scope)
            digest = _lease_digest(lease)
            recorded = self._read_task(db, plan.scope, digest)
            if adopt != (recorded is not None):
                raise ServiceRefusal("runtime_reservation_binding_mismatch")
            db.execute(
                """INSERT INTO a2a_prepared_plans
                (repo, job_id, plan, lease_sha256, version_tuple_sha256, recovery_sha256, expires_at)
                VALUES (?, ?, ?, ?, ?, ?, ?)""",
                (
                    *binding,
                    a2a._encode(plan.to_legacy_wire()),
                    digest,
                    lease.version_tuple_sha256,
                    _bearer_digest(bearer),
                    plan.scope.expires_at,
                ),
            )
            if optional := plan._binding_wire():
                db.execute(
                    "INSERT INTO a2a_attempt_bindings (repo, job_id, binding_json) VALUES (?, ?, ?)",
                    (*binding, a2a._encode(optional).decode("ascii")),
                )
            if transport := plan._transport_wire():
                db.execute(
                    "INSERT INTO a2a_attempt_transports (repo, job_id, transport_json) VALUES (?, ?, ?)",
                    (*binding, a2a._encode(transport).decode("ascii")),
                )

    def record_canary_proof(
        self, entry: _StoredAttempt, canary: dict[str, Any], execution: dict[str, Any], deadline: float,
    ) -> tuple[str, str]:
        # The canary signature covers the execution attestation. Keep the
        # pair from the first terminal reply so key rotation cannot split it.
        with _database(self.path, deadline) as db:
            row = db.execute(
                """UPDATE a2a_attempt_bindings
                SET execution_attestation_json = CASE WHEN canary_proof_json IS NULL THEN ?
                        ELSE execution_attestation_json END,
                    canary_proof_json = coalesce(canary_proof_json, ?)
                WHERE repo = ? AND job_id = ? AND EXISTS (
                    SELECT 1 FROM a2a_prepared_plans p WHERE p.repo = a2a_attempt_bindings.repo
                    AND p.job_id = a2a_attempt_bindings.job_id AND p.lease_sha256 = ? AND p.collected = 0
                ) RETURNING canary_proof_json, execution_attestation_json""",
                (a2a._encode(execution).decode("ascii"), a2a._encode(canary).decode("ascii"),
                 *self._binding(entry.plan.scope), entry.lease_sha256),
            ).fetchone()
            if row is None:
                raise ServiceRefusal("attempt_canary_proof_binding_mismatch")
        return row

    def record_export(self, entry: _StoredAttempt, export: _AttemptExport, deadline: float) -> None:
        with _database(self.path, deadline) as db:
            update = db.execute(
                """UPDATE a2a_attempt_bindings SET export_receipt_json = ?
                WHERE repo = ? AND job_id = ? AND export_receipt_json IS NULL""",
                (a2a._encode(asdict(export)).decode("ascii"), *self._binding(entry.plan.scope)),
            )
            if update.rowcount != 1:
                raise ServiceRefusal("attempt_export_journal_binding_mismatch")

    def release(self, scope: egress.AttemptScope, *, collected: bool, deadline: float) -> None:
        with _database(self.path, deadline) as db:
            db.execute(
                """UPDATE a2a_prepared_plans SET released = 1, collected = max(collected, ?)
                WHERE repo = ? AND job_id = ?""",
                (collected, *self._binding(scope)),
            )

    def rotate_recovery(self, entry: _StoredAttempt, bearer: str, deadline: float) -> None:
        with _database(self.path, deadline) as db:
            if (
                db.execute(
                    """UPDATE a2a_prepared_plans SET recovery_sha256 = ?
                WHERE repo = ? AND job_id = ? AND collected = 0 AND recovery_sha256 = ?""",
                    (_bearer_digest(bearer), *self._binding(entry.plan.scope), entry.recovery_sha256),
                ).rowcount
                != 1
            ):
                raise ServiceRefusal("attempt_recovery_binding_mismatch")

    def quarantine_unconsumed(self, entry: _StoredAttempt, deadline: float) -> None:
        scope = entry.plan.scope
        with _database(self.path, deadline) as db:
            db.execute("BEGIN IMMEDIATE")
            if self._read_task(db, scope, entry.lease_sha256) is not None:
                raise ServiceRefusal("attempt_already_consumed")
            update = db.execute(
                """UPDATE a2a_prepared_plans SET released = 1, plan = NULL, recovery_sha256 = ''
                WHERE repo = ? AND job_id = ? AND released = 0 AND lease_sha256 = ?""",
                (*self._binding(scope), entry.lease_sha256),
            )
            if update.rowcount != 1:
                raise ServiceRefusal("invalid_plan_quarantine_binding_mismatch")
            db.execute("DELETE FROM a2a_attempt_bindings WHERE repo = ? AND job_id = ?", self._binding(scope))
            db.execute("DELETE FROM a2a_attempt_transports WHERE repo = ? AND job_id = ?", self._binding(scope))

    def task(self, entry: _StoredAttempt, deadline: float) -> a2a.A2ATask | None:
        with _database(self.path, deadline) as db:
            return self._read_task(db, entry.plan.scope, entry.lease_sha256)

    def previously_consumed(
        self, plan: PreparedAttempt, lease: launcher.SlotLease, deadline: float
    ) -> a2a.A2ATask | None:
        with _database(self.path, deadline) as db:
            return self._read_task(db, plan.scope, _lease_digest(lease))

    def _read_task(
        self, db: sqlite3.Connection, scope: egress.AttemptScope, lease_sha256: str
    ) -> a2a.A2ATask | None:
        if not self._runtime_exists(db):
            return None
        row = db.execute(
            "SELECT task, lease_sha256 FROM a2a_runtime_tasks WHERE repo = ? AND job_id = ?",
            self._binding(scope),
        ).fetchone()
        if row is None:
            return None
        if row[1] != lease_sha256:
            raise ServiceRefusal("recorded_task_lease_mismatch")
        return a2a.A2ATask.from_wire(a2a._decode(row[0]), scope, None)

    def retention_batch(self, now: float, deadline: float, *, official_binary: bool) -> list[_StoredAttempt]:
        with _database(self.path, deadline) as db:
            rows = db.execute(
                self._SELECT + """ WHERE collected = 1 AND plan IS NOT NULL AND expires_at <= ?
                AND coalesce(json_extract(transport_json, '$.execution_transport') = ?, 0) = ?
                ORDER BY scan_at, expires_at LIMIT ?""",
                (now, a2a.OFFICIAL_BINARY_TRANSPORT, official_binary, _RETENTION_BATCH),
            ).fetchall()
        return [_StoredAttempt.from_row(row) for row in rows]

    def prune(self, entry: _StoredAttempt, now: float, deadline: float) -> bool:
        binding = self._binding(entry.plan.scope)
        with _database(self.path, deadline) as db:
            db.execute("BEGIN IMMEDIATE")
            db.execute("UPDATE a2a_prepared_plans SET scan_at = ? WHERE repo = ? AND job_id = ?", (now, *binding))
            if not self._runtime_exists(db):
                return True
            row = db.execute(
                """SELECT task, cancellation_fence_sha256, pending_intent, lease_sha256
                FROM a2a_runtime_tasks WHERE repo = ? AND job_id = ?""",
                binding,
            ).fetchone()
            if row is not None:
                packet, fence, pending, lease_sha256 = row
                task = a2a.A2ATask.from_wire(a2a._decode(packet), entry.plan.scope, None)
                if (
                    lease_sha256 != entry.lease_sha256
                    or task.state not in a2a._TERMINAL
                    or task.gate
                    or fence
                    or pending
                ):
                    return False
                db.execute("DELETE FROM a2a_runtime_tasks WHERE repo = ? AND job_id = ?", binding)
        return True

    def tombstone(self, scopes: list[egress.AttemptScope], deadline: float) -> None:
        # Keep consumed job identities after removing packets and credentials.
        bindings = [self._binding(scope) for scope in scopes]
        with _database(self.path, deadline) as db:
            db.executemany(
                """UPDATE a2a_prepared_plans SET plan = NULL, recovery_sha256 = ''
                WHERE repo = ? AND job_id = ? AND collected = 1""",
                bindings,
            )
            db.executemany("DELETE FROM a2a_attempt_bindings WHERE repo = ? AND job_id = ?", bindings)
            db.executemany("DELETE FROM a2a_attempt_transports WHERE repo = ? AND job_id = ?", bindings)


@dataclass(frozen=True, slots=True)
class _RecoveryTask:
    task: a2a.A2ATask
    version_tuple_sha256: str
    peer: egress.SocketPeer
    bearer_sha256: str

    def recorded_task(self, scope: egress.AttemptScope) -> a2a.A2ATask | None:
        return self.task if scope == self.task.scope else None

    def authorize(self, scope: egress.AttemptScope, task_id: str, bearer: str) -> bool:
        return (
            scope == self.task.scope
            and task_id == self.task.id
            and a2a._BEARER.fullmatch(bearer) is not None
            and hmac.compare_digest(_bearer_digest(bearer), self.bearer_sha256)
        )

    def authenticate_a2a(self, scope: egress.AttemptScope, peer: egress.SocketPeer, bearer: str) -> None:
        if peer != self.peer or not self.authorize(scope, self.task.id, bearer):
            raise PeerRefusal("recovery_credential_refused")

    def submit(self, *_args: Any, **_kwargs: Any) -> a2a.A2ATask:
        raise PeerRefusal("attempt_recovery_is_read_only")

    cancel = submit


class VariantBService:
    """Serve coordinator control and authenticated A2A over separate listeners."""

    def __init__(
        self,
        config: ServiceConfig,
        *,
        runner_factory: Callable[[PreparedAttempt, str | None, float], runtime.SandboxRunner] = _native_runner,
        gateway: GatewayControlPort | None = None,
        allocator_factory: Callable[..., launcher.SlotAllocator] = a2a.provisioned_slot_allocator,
        owner: tuple[int, int] = (launcher.LAUNCHER_UID, launcher.LAUNCHER_UID),
        clock: Callable[[], float] = time.time,
    ) -> None:
        self.config, self._owner = config, owner
        self._runner_factory, self._allocator_factory, self._clock = runner_factory, allocator_factory, clock
        self._gateway = gateway
        self._stop_at: float | None = None
        self._internal_failure_reason: str | None = None
        self._done = threading.Event()
        self._operation = threading.Lock()
        self._status_lock = threading.Lock()
        self._attempt: _AdmittedAttempt | None = None
        self._public: _Listener | None = None
        self._control: _Listener | None = None
        self._lock_fd: int | None = None
        self._status: dict[str, Any] = {}

    @property
    def principal_uid(self) -> int:
        return self._owner[0]

    @property
    def pin(self) -> a2a.A2APeerPin:
        return self._verified.pin

    @property
    def endpoint(self) -> str:
        return self._status["endpoint"]

    def _prepare_directories(self) -> None:
        cfg = self.config
        root = cfg.status_file.parent
        _private_directory(root)
        _private_directory(cfg.state_dir)
        if cfg.socket_path is not None:
            _directory(cfg.socket_path.parent, 0o700, 0o711)
        reserved = {
            cfg.version_tuple_manifest,
            cfg.launcher_config_file,
            cfg.signing_key_file,
            cfg.verify_public_keys_file,
            cfg.gateway_socket,
            root / "control.sock",
            cfg.socket_path,
        }
        if cfg.status_file in reserved or cfg.state_dir in cfg.status_file.parents:
            raise ServiceRefusal("unsafe_status_path")
        if cfg.status_file.exists() or cfg.status_file.is_symlink():
            _private_bytes(cfg.status_file, 16384)

    def _describe_gateway(self) -> tuple[str, egress.SocketPeer, str]:
        if self._gateway is None:
            raise ServiceRefusal("gateway_control_unavailable")
        description = self._gateway.describe()
        if description["version_tuple_sha256"] != self.pin.version_tuple_sha256:
            raise ServiceRefusal("gateway_version_tuple_mismatch")
        peer = _decode_peer(description["launcher_peer"])
        route_sha256 = description["route_profile_sha256"]
        key_id = description["key_id"]
        if (
            peer.uid != self.principal_uid
            or Path(description["egress_dir"]) != self.config.egress_dir
            or not _SHA256.fullmatch(route_sha256)
            or not isinstance(key_id, str)
            or not a2a._ID.fullmatch(key_id)
        ):
            raise ServiceRefusal("gateway_control_binding_mismatch")
        return route_sha256, peer, key_id

    def _check_gateway(self) -> None:
        if self._describe_gateway() != (self._route_sha256, self._launcher_peer, self._execution_key_id):
            raise ServiceRefusal("gateway_restarted")

    def start(self) -> None:
        if self._lock_fd is not None or self._done.is_set():
            raise ServiceRefusal("service_instance_already_used")
        _require_principal(self._owner)
        cfg = self.config
        official_binary = cfg.execution_mode == launcher.EXECUTION_MODE_OFFICIAL_BINARY
        if official_binary and self._gateway is not None:
            raise ServiceRefusal("gateway_options_forbidden_in_official_binary_mode")
        self._verified = _verify(cfg)
        if self._stop_at is not None:
            raise ServiceRefusal("startup_interrupted")
        self._prepare_directories()
        lock_path = cfg.state_dir / "daemon.lock"
        launcher._prepare_state_file(lock_path)
        self._lock_fd = os.open(lock_path, os.O_RDONLY | os.O_NOFOLLOW)
        try:
            fcntl.flock(self._lock_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            self._authority: GatewayControlPort | LocalOfficialBinaryAuthority
            self._launcher_peer: egress.SocketPeer | None
            if official_binary:
                self._authority = LocalOfficialBinaryAuthority(cfg, self._owner, clock=self._clock)
                self._execution_key_id = self._authority.key_id
                self._launcher_peer = None
            else:
                if self._gateway is None:
                    self._gateway = GatewayControlPort(cast(Path, cfg.gateway_socket), cfg.timeout)
                self._authority = self._gateway
                self._route_sha256, self._launcher_peer, self._execution_key_id = self._describe_gateway()
            self._allocator = self._allocator_factory(state_path=cfg.state_dir / "slots.db")
            self._attempts = _AttemptIndex(cfg.state_dir / "runtime.db", cfg.timeout)
            self._reconcile(time.monotonic() + cfg.drain_timeout_seconds)
            server = _PublicServer(
                cast(a2a.A2ATaskService, self),
                port=cfg.port or 0,
                socket_path=cfg.socket_path,
                socket_mode=0o666,
                request_timeout=cfg.timeout,
            )
            try:
                self._public_identity = server.listener_identity if cfg.socket_path is not None else None
                self._public = _Listener.start(server)
            except BaseException:
                server.server_close()
                raise
            self._control = _Listener.start(
                _ControlServer(
                    self,
                    socket_path=cfg.status_file.with_name("control.sock"),
                    request_timeout=cfg.timeout,
                )
            )
            self._status = {
                "endpoint": server.endpoint,
                "server_id": self.pin.server_id,
                "version_tuple_sha256": self.pin.version_tuple_sha256,
                "pid": os.getpid(),
                "state": "ready",
                "started_at": self._clock(),
                "active_attempts": 0,
            }
            _atomic_status(cfg.status_file, self._status)
            threading.Thread(target=self._observe, daemon=True, name="workbay-a2a-status").start()
        except BaseException:
            self._close()
            raise

    def card(self, endpoint: str) -> dict[str, Any]:
        card = a2a.A2ATaskService.card(cast(a2a.A2ATaskService, self), endpoint)
        if self.config.socket_path is None:
            card.update(description="WorkBay Variant B discovery endpoint. Execution requires a Unix socket.",
                        skills=[], defaultInputModes=[], security=[], securitySchemes={})
            card["capabilities"]["extensions"] = [{"uri": DISCOVERY_CAPABILITY, "required": False}]
        else:
            card["description"] = "WorkBay deployed Variant B execution service"
            card["capabilities"]["extensions"].append({
                "uri": DEPLOYED_CAPABILITY,
                "required": False,
                "params": {"maxResponseBytes": _MAX_PUBLIC_RESPONSE},
            })
        return card

    def _request_peer(self, peer: egress.SocketPeer | None) -> egress.SocketPeer | None:
        if peer is None and self.config.socket_path is None:
            return None  # Loopback agent-card discovery.
        if peer is None or peer.listener != self._public_identity:
            raise PeerRefusal("unix_a2a_peer_required")
        return peer

    def _require_accepting(self) -> None:
        if self._stop_at is not None or self._done.is_set() or not self._status:
            raise ServiceRefusal("service_not_accepting_attempts")

    @staticmethod
    def _scope(params: object) -> egress.AttemptScope:
        try:
            metadata = a2a._object(a2a._object(params)["metadata"])
            return egress.AttemptScope(**a2a._object(metadata[a2a._EXTENSION_URI]))
        except (KeyError, TypeError, ValueError):
            raise a2a.A2ARPCError(-32602) from None

    def invoke(self, method: str, params: object, bearer: str, *, peer: egress.SocketPeer | None = None) -> a2a.A2ATask:
        peer = self._request_peer(peer)
        if peer is None:
            raise PeerRefusal("unix_a2a_peer_required")
        if method == "message/send":
            self._require_accepting()
        scope = self._scope(params)
        deadline = self._deadline(None)
        entry = self._attempts.find(scope, deadline)
        if entry is None or peer.uid != launcher.slot_uids(entry.plan.slot).a2a_uid:
            raise PeerRefusal("a2a_slot_peer_refused")
        self._require_execution_transport(entry.plan)
        attempt = self._attempt
        recovery = a2a._BEARER.fullmatch(bearer) is not None and hmac.compare_digest(
            _bearer_digest(bearer), entry.recovery_sha256
        )
        if recovery:
            if method != "tasks/get":
                raise PeerRefusal("attempt_recovery_is_read_only")
            if entry.collected:
                raise PeerRefusal("attempt_recovery_unavailable")
            task = self._attempts.task(entry, deadline)
            if task is None:
                raise PeerRefusal("no_recorded_task")
            if not entry.released and self._clock() < scope.expires_at and task.state not in a2a._TERMINAL:
                state = _slot_state(self._allocator, entry.plan.slot, deadline)
                if state is None or state.receipt is None or _lease_digest(state.lease) != entry.lease_sha256:
                    raise PeerRefusal("attempt_recovery_unavailable")
            read_only = _RecoveryTask(task, self.pin.version_tuple_sha256, peer, entry.recovery_sha256)
            task_service = self._task_service(
                scope, peer, read_only, None, read_only.authorize, authorize_a2a=read_only.authenticate_a2a,
            )
        else:
            if entry.released or attempt is None or attempt.plan != entry.plan:
                raise PeerRefusal("no_live_attempt")
            task_service = self._task_service(
                scope,
                peer,
                _AdmissionGate(attempt.launcher, self._require_accepting),
                self._gateway,
                lambda *_: False,
                authorize_a2a=attempt.authorizer,
            )
        task = task_service.invoke(method, params, bearer, peer=peer)
        if task.state != "completed":
            return task
        result = dict(task.result or {})
        result.pop(EXECUTION_ATTESTATION, None)
        result.pop(_CANARY_EXECUTION_PROOF, None)
        if entry.canary_proof_json is not None:
            if entry.execution_attestation_json is None:
                raise ServiceRefusal("incomplete_persisted_canary_proof")
            result[EXECUTION_ATTESTATION] = _journal_object(entry.execution_attestation_json)
            result[_CANARY_EXECUTION_PROOF] = _journal_object(entry.canary_proof_json)
            return replace(task, result=result)
        digest = hashlib.sha256(a2a._encode(result)).hexdigest()
        result[EXECUTION_ATTESTATION] = self._authority.attest_execution(
            task.scope, digest, entry.version_tuple_sha256, deadline=deadline,
        )
        if task.scope.role == "writer" and (
            binding := _canary_binding(entry.plan.canary_lease_id, entry.plan.canary_promotion)
        ) is not None:
            lease_id, promotion = binding
            proof = self._authority.attest_canary_execution(
                replace(task, result=result), promotion=promotion, lease_id=lease_id,
                admission_tuple_digest=entry.version_tuple_sha256, deadline=deadline,
            )
            canary, execution = self._attempts.record_canary_proof(
                entry, proof, result[EXECUTION_ATTESTATION], deadline,
            )
            result[EXECUTION_ATTESTATION] = _journal_object(execution)
            result[_CANARY_EXECUTION_PROOF] = _journal_object(canary)
        return replace(task, result=result)

    def _task_service(
        self,
        scope: egress.AttemptScope,
        peer: egress.SocketPeer,
        task_launcher: a2a.TaskLauncher,
        gateway: GatewayControlPort | None,
        authorize_recovery: Callable[[egress.AttemptScope, str, str], bool],
        *,
        authorize_a2a: Callable[[egress.AttemptScope, egress.SocketPeer, str], None] | None = None,
    ) -> a2a.A2ATaskService:
        return a2a.A2ATaskService(
            pin=self.pin,
            scope=scope,
            launcher=task_launcher,
            gateway=cast(egress.EgressGateway | None, gateway),
            authorize_a2a=authorize_a2a,
            a2a_peer=peer,
            authorize_recovery=authorize_recovery,
            clock=self._clock,
        )

    def _deadline(self, deadline: float | None) -> float:
        return min(deadline if deadline is not None else math.inf, time.monotonic() + self.config.timeout)

    @contextmanager
    def _admission(self, deadline: float) -> Iterator[None]:
        self._require_accepting()
        with _lock_until(self._operation, deadline):
            self._require_accepting()
            yield

    @staticmethod
    def _snapshot(plan: PreparedAttempt, tuple_digest: str) -> egress.GateSnapshot | None:
        if plan.scope.role not in a2a._GATE_ROLES:
            return None
        if plan.gate_base is None or plan.tree_oid is None:
            raise ServiceRefusal("gate_snapshot_required")
        return egress.GateSnapshot(plan.gate_base, plan.tree_oid, tuple_digest, plan.route_profile_sha256)

    def _require_unexpired(self, scope: egress.AttemptScope) -> None:
        if scope.expires_at <= self._clock():
            raise ServiceRefusal("attempt_expired")

    def _require_execution_transport(self, plan: PreparedAttempt) -> None:
        if (plan.execution_transport == a2a.OFFICIAL_BINARY_TRANSPORT) != (
            self.config.execution_mode == launcher.EXECUTION_MODE_OFFICIAL_BINARY
        ):
            raise ServiceRefusal("attempt_execution_transport_mismatch")

    def prepare(self, plan: PreparedAttempt, *, deadline: float | None = None) -> dict[str, str]:
        self._require_accepting()
        self._require_execution_transport(plan)
        deadline = self._deadline(deadline)
        with self._admission(deadline):
            entry = self._attempts.find(plan.scope, deadline)
            binding = _canary_binding(plan.canary_lease_id, plan.canary_promotion)
            tuple_digest = self.pin.version_tuple_sha256 if entry is None else entry.version_tuple_sha256
            if binding is not None and binding[1].version_tuple_sha256 != tuple_digest:
                raise ServiceRefusal("invalid_canary_binding")
            task = None
            if entry is not None:
                if entry.plan != plan:
                    raise ServiceRefusal("another_scope_owns_the_listener")
                task = self._attempts.task(entry, deadline)
                if entry.released or (
                    task is not None and (task.state in a2a._TERMINAL or self._clock() >= plan.scope.expires_at)
                ):
                    return self._recovery_grant(entry, task, deadline)

            profile_map = self._verified.launch
            backend_missing = isinstance(profile_map, LauncherProfileMap) and plan.backend not in profile_map.profiles
            if entry is None and backend_missing:
                raise ServiceRefusal("unknown_launcher_backend")
            if self._attempt is not None and self._attempt.plan != plan:
                raise ServiceRefusal("another_scope_owns_the_listener")
            with _slot_until(self._allocator, plan.slot, deadline):
                state = _slot_state(self._allocator, plan.slot, deadline)
                if state is None or (state.lease.attempt_id, state.lease.generation) != (
                    plan.scope.job_id,
                    plan.scope.generation,
                ):
                    raise ServiceRefusal("attempt_requires_current_slot_lease")
                lease = state.lease
                with self._allocator.custody(lease):
                    if entry is None:
                        previous = self._attempts.previously_consumed(plan, lease, deadline)
                        if previous is not None:
                            return self._adopt_recorded(plan, state, previous, deadline)
                    elif entry.lease_sha256 != _lease_digest(lease):
                        raise ServiceRefusal("stale_prepared_lease")
                    elif task is not None and state.receipt is not None:
                        return self._recovery_grant(entry, task, deadline)
                    if backend_missing:
                        raise ServiceRefusal("unknown_launcher_backend")
                    if state.admission_closed or state.receipt is not None or state.reaping:
                        raise ServiceRefusal("slot_admission_closed")
                    if lease.version_tuple_sha256 != self.pin.version_tuple_sha256:
                        raise ServiceRefusal("slot_version_tuple_mismatch")
                    if not _SHA256.fullmatch(plan.launch_input_sha256):
                        raise ServiceRefusal("invalid_prepared_attempt")
                    self._require_unexpired(plan.scope)
                    attempt = self._attempt
                    if attempt is None:
                        if entry is not None:
                            raise ServiceRefusal("attempt_reconciliation_required")
                        attempt = self._prepare(plan, lease, deadline)
                    elif not attempt.lease.same_custody(lease):
                        raise ServiceRefusal("stale_prepared_lease")
                    return {"endpoint": self.endpoint, "bearer": attempt.bearer, "recovery_bearer": attempt.recovery_bearer}

    def _recovery_grant(self, entry: _StoredAttempt, task: a2a.A2ATask | None, deadline: float) -> dict[str, str]:
        if entry.collected or task is None:
            raise ServiceRefusal("attempt_has_no_uncollected_task")
        bearer = secrets.token_urlsafe(32)
        self._attempts.rotate_recovery(entry, bearer, deadline)
        return {"endpoint": self.endpoint, "recovery_bearer": bearer, "task_id": task.id}

    def _adopt_recorded(
        self, plan: PreparedAttempt, state: launcher._SlotState, task: a2a.A2ATask, deadline: float
    ) -> dict[str, str]:
        if self._gateway is None or plan._binding_wire() or plan._transport_wire():
            raise ServiceRefusal("legacy_attempt_has_no_prepared_binding")
        lease = state.lease
        fenced_task = state.receipt is not None and task.state in a2a._TERMINAL
        if not fenced_task:
            if lease.version_tuple_sha256 != self.pin.version_tuple_sha256:
                raise ServiceRefusal("reconciliation_requires_original_tuple")
            plan.validate_native_paths()
        bearer = secrets.token_urlsafe(32)
        self._gateway.revoke(
            plan.scope, deadline=deadline, recorded_slot=plan.slot, route_sha256=plan.route_profile_sha256,
        )
        self._attempts.reserve(plan, lease, bearer, deadline, adopt=True)
        if fenced_task:
            self._attempts.release(plan.scope, collected=False, deadline=deadline)
        else:
            attempt = self._build_attempt(plan, lease)
            self._finish_attempt(attempt, collected=False, deadline=deadline)
        return {"endpoint": self.endpoint, "recovery_bearer": bearer, "task_id": task.id}

    def _prepare(self, plan: PreparedAttempt, lease: launcher.SlotLease, deadline: float) -> _AdmittedAttempt:
        if self._public_identity is None:
            raise ServiceRefusal("unix_a2a_listener_required")
        if self._gateway is not None and plan.route_profile_sha256 != self._route_sha256:
            raise ServiceRefusal("route_profile_pin_mismatch")
        plan.validate_native_paths()
        key_path = self.config.signing_key_file
        if key_path is not None and key_path.is_relative_to(plan.workspace):
            raise ServiceRefusal("signing_key_overlaps_sandbox_mount")
        snapshot = self._snapshot(plan, lease.version_tuple_sha256)
        recovery_bearer = secrets.token_urlsafe(32)
        self._attempts.reserve(plan, lease, recovery_bearer, deadline)
        try:
            self._require_accepting()
            if isinstance(self._authority, LocalOfficialBinaryAuthority):
                peer = egress.SocketPeer(lease.uids.a2a_uid, self._public_identity)
                bearer, authorizer = self._authority.issue(plan.scope, peer, deadline=deadline)
                attempt = self._build_attempt(plan, lease, None, bearer, recovery_bearer, authorizer=authorizer)
            else:
                tokens = self._authority.admit(
                    plan.scope,
                    slot=plan.slot,
                    a2a_socket=self._public_identity,
                    route_sha256=plan.route_profile_sha256,
                    snapshot=snapshot,
                    deadline=deadline,
                )
                attempt = self._build_attempt(plan, lease, tokens.egress, tokens.a2a, recovery_bearer)
            self._require_accepting()
            _remaining(deadline)
            self._require_unexpired(plan.scope)
            self._attempt = attempt
        except BaseException:
            # Admission may have committed even if the reply was lost. The
            # durable intent survives and shutdown reconciles under the same lease.
            self._fail("attempt_publication_failed")
            self._authority.revoke(plan.scope, deadline=time.monotonic() + min(1, self.config.timeout))
            raise
        return attempt

    def _build_attempt(
        self,
        plan: PreparedAttempt,
        lease: launcher.SlotLease,
        egress_bearer: str | None = None,
        a2a_bearer: str | None = None,
        recovery_bearer: str | None = None,
        *,
        authorizer: a2a.LauncherA2ATokenAuthorizer | None = None,
    ) -> _AdmittedAttempt:
        cfg = self.config
        launch_profile = self._verified.launch
        sandbox_inputs = (
            self._verified.manifest, cfg.expected_workbay_commit, cfg.expected_workbay_version, plan.workspace,
        )
        revoke_hook = None
        if isinstance(launch_profile, LauncherProfileMap):
            official_profile = launch_profile.profiles.get(plan.backend or "")
            if official_profile is None:
                raise ServiceRefusal("unknown_launcher_backend")
            sandbox = a2a.SandboxPlan(
                *sandbox_inputs, None, official_profile.executable, official_profile.args, plan.disabled_hooks,
                plan.tree_oid, transport=a2a.OFFICIAL_BINARY_TRANSPORT, auth_mounts=official_profile.auth_mounts,
                env_vars=official_profile.env_vars, ca_certs_path=official_profile.ca_certs_path,
                resolv_conf_path=official_profile.resolv_conf_path,
            )

            def revoke_official_binary() -> None:
                try:
                    self._authority.revoke(plan.scope)
                finally:
                    if authorizer is not None:
                        authorizer.revoke()

            revoke_hook = revoke_official_binary
        else:
            sandbox = a2a.SandboxPlan(
                *sandbox_inputs, _gateway_path(cast(Path, cfg.egress_dir), plan.slot), launch_profile.executable,
                launch_profile.args, plan.disabled_hooks, plan.tree_oid,
            )
        runner = self._attempt_runner(plan, egress_bearer)
        task_launcher = a2a.Phase0TaskLauncher(
            scope=plan.scope,
            launch_input_sha256=plan.launch_input_sha256,
            plan=sandbox,
            allocator=self._allocator,
            lease=lease,
            gateway=cast(egress.EgressGateway | None, self._gateway),
            launcher_peer=self._launcher_peer,
            runtime=self._attempt_runtime(plan, lease, runner),
            revoke_hook=revoke_hook,
        )
        task_launcher.recover_pending()
        return _AdmittedAttempt(plan, lease, task_launcher, runner, a2a_bearer, recovery_bearer, authorizer)

    def _attempt_runner(self, plan: PreparedAttempt, bearer: str | None = None) -> runtime.SandboxRunner:
        return self._runner_factory(plan, bearer, min(4.0, self.config.drain_timeout_seconds / 4))

    def _attempt_runtime(
        self, plan: PreparedAttempt, lease: launcher.SlotLease, runner: runtime.SandboxRunner,
    ) -> _ResponseBoundRuntime:
        return _ResponseBoundRuntime(
            scope=plan.scope,
            snapshot=self._snapshot(plan, lease.version_tuple_sha256),
            gateway=self._gateway,
            peer=self._launcher_peer,
            execution_key_id=self._execution_key_id,
            runtime_state_path=self._attempts.path,
            allocator=self._allocator,
            runner=_BoundedRunner(runner),
            lease=lease,
            canary_bound=plan.canary_lease_id is not None and plan.scope.role == "writer",
        )

    def _reconcile(self, deadline: float) -> dict[str, Any]:
        entry = self._attempts.open_attempt(deadline)
        if entry is None:
            return {"fenced": 0, "canceled": 0}
        plan = entry.plan
        self._require_execution_transport(plan)
        with _slot_until(self._allocator, plan.slot, deadline):
            task = self._attempts.task(entry, deadline)
            if task is None:
                try:
                    plan.validate_native_paths()
                except ServiceRefusal:
                    # Retire the invalid reservation and revoke its tokens.
                    # Only the allocator's normal fencing path can clear custody.
                    self._authority.revoke(plan.scope, deadline=deadline)
                    self._attempts.quarantine_unconsumed(entry, deadline)
                    return {"fenced": 0, "canceled": 0}
            state = _slot_state(self._allocator, plan.slot, deadline)
            if state is None or _lease_digest(state.lease) != entry.lease_sha256:
                raise ServiceRefusal("reconciliation_lease_unconfirmed")
            with self._allocator.custody(state.lease):
                # Clear live credentials before resuming a persisted seal
                # or cancellation. Reconciliation never calls admit or submit.
                self._authority.revoke(plan.scope, deadline=deadline)
                if task is not None and task.state in a2a._TERMINAL:
                    # A terminal task needs the old lease for fencing. It
                    # requires no launch adapter bound to the current tuple.
                    fence = state.receipt or self._fence_slot(plan.scope, state.lease, self._attempt_runner(plan), deadline)
                    return self._finish_recorded(plan.scope, task, fence, collected=False, deadline=deadline)
                if self._gateway is None:
                    return self._reconcile_official_attempt(plan, state.lease, deadline)
                attempt = self._build_attempt(plan, state.lease)
                return self._finish_attempt(attempt, collected=False, deadline=deadline)

    def _reconcile_official_attempt(
        self, plan: PreparedAttempt, lease: launcher.SlotLease, deadline: float,
    ) -> dict[str, Any]:
        # Startup holds slot custody. The journal and fence use the admitting lease
        # even if the current profile map and version tuple have since changed.
        scope = plan.scope
        try:
            runner = self._attempt_runner(plan)
            task_runtime = self._attempt_runtime(plan, lease, runner)

            def finish_cancellation() -> a2a.A2ATask:
                receipt = self._fence_slot(scope, lease, runner, deadline)
                self._authority.revoke(scope, deadline=deadline)
                return task_runtime.record_cancellation(scope, receipt)

            task_runtime.recover_pending(scope, lease, cancel=finish_cancellation)
            recorded = task_runtime.recorded_task(scope)
            if recorded is not None and recorded.state in a2a._ACTIVE:
                task_runtime.journal_cancellation(recorded, lease)
                recorded = finish_cancellation()

            state = _slot_state(self._allocator, plan.slot, deadline)
            if state is None or not state.lease.same_custody(lease):
                raise ServiceRefusal("attempt_fence_lease_mismatch")
            fence = state.receipt or self._fence_slot(scope, lease, runner, deadline)
        except (launcher.Phase0Refusal, egress.GatewayRefusal, sqlite3.Error, OSError) as error:
            raise ServiceRefusal("attempt_reconciliation_unconfirmed") from error
        return self._finish_recorded(scope, recorded, fence, collected=False, deadline=deadline)

    def _fence_slot(
        self, scope: egress.AttemptScope, lease: launcher.SlotLease, runner: runtime.SandboxRunner, deadline: float,
    ) -> launcher.CgroupFenceReceipt:
        return self._allocator.fence(
            lease,
            revoke=lambda: self._authority.revoke(scope, deadline=deadline),
            kill_and_wait=lambda: runner.kill_and_wait(lease),
            remove_writable_views=lambda: runner.remove_writable_views(lease),
        )

    def _fence(self, attempt: _AdmittedAttempt, deadline: float) -> launcher.CgroupFenceReceipt:
        scope, lease = attempt.plan.scope, attempt.lease
        with _slot_until(self._allocator, lease.uids.slot, deadline), self._allocator.custody(lease):
            state = _slot_state(self._allocator, lease.uids.slot, deadline)
            if state is None or not state.lease.same_custody(lease):
                raise ServiceRefusal("attempt_fence_lease_mismatch")
            receipt = state.receipt
            if receipt is not None:
                # A kernel fence is lease-bound, while credential revocation
                # is scope-bound. Confirm it even when the kernel receipt exists.
                self._authority.revoke(scope, deadline=deadline)
            task_failure = None
            try:
                task = attempt.recorded_task()
                if task is not None and task.state in a2a._ACTIVE:
                    attempt.launcher.cancel(scope, task.id, authorize=lambda: None)
                    # Cancellation may have already fenced this lease.
                    state = _slot_state(self._allocator, lease.uids.slot, deadline)
                    if state is None or not state.lease.same_custody(lease):
                        raise ServiceRefusal("attempt_fence_lease_mismatch")
                    receipt = state.receipt
            except (launcher.Phase0Refusal, egress.GatewayRefusal, sqlite3.Error, OSError) as error:
                task_failure = error
            receipt = receipt or self._fence_slot(scope, lease, attempt.runner, deadline)
            if task_failure is not None:
                raise ServiceRefusal("attempt_reconciliation_unconfirmed") from task_failure
            return receipt

    def _finish_attempt(self, attempt: _AdmittedAttempt, *, collected: bool, deadline: float) -> dict[str, Any]:
        fence = self._fence(attempt, deadline)
        task = attempt.recorded_task()
        return self._finish_recorded(attempt.plan.scope, task, fence, collected=collected, deadline=deadline)

    def _finish_recorded(
        self, scope: egress.AttemptScope, task: a2a.A2ATask | None, fence: launcher.CgroupFenceReceipt,
        *, collected: bool, deadline: float,
    ) -> dict[str, Any]:
        self._attempts.release(scope, collected=collected, deadline=deadline)
        return {
            "fenced": 1,
            "canceled": int(task is not None and task.state == "canceled"),
            "fence_sha256": fence.receipt_sha256,
        }

    def export(self, plan: PreparedAttempt, *, deadline: float | None = None) -> dict[str, Any]:
        self._require_execution_transport(plan)
        deadline = self._deadline(deadline)
        repo, base, digest = plan.export_repo, plan.export_base, plan.export_request_digest
        with self._admission(deadline), _slot_until(self._allocator, plan.slot, deadline):
            entry = self._attempts.find(plan.scope, deadline)
            if (
                entry is None or entry.plan != plan or entry.collected or plan.scope.role != "writer"
                or repo is None or base is None or digest is None
                or not egress._matches(base, egress._OID) or not egress._matches(digest, _SHA256)
            ):
                raise ServiceRefusal("attempt_export_binding_mismatch")
            task = self._attempts.task(entry, deadline)
            if task is None or task.state != "completed":
                raise ServiceRefusal("attempt_export_requires_completed_task")

            state = _slot_state(self._allocator, plan.slot, deadline)
            if state is None or state.reaping or _lease_digest(state.lease) != entry.lease_sha256:
                raise ServiceRefusal("attempt_export_lease_mismatch")
            fence = state.receipt
            if fence is None:
                attempt = self._attempt
                if entry.released or attempt is None or attempt.plan != plan or not attempt.lease.same_custody(state.lease):
                    raise ServiceRefusal("attempt_export_requires_current_fence")
                fence = self._fence(attempt, deadline)
            elif entry.export_receipt_json is None:
                self._authority.revoke(plan.scope, deadline=deadline)
            return self._allocator.export(
                state.lease, fence, lambda: self._publish_export(entry, repo, base, digest, deadline),
            )

    def _publish_export(
        self, entry: _StoredAttempt, repo: Path, base: str, digest: str, deadline: float,
    ) -> dict[str, Any]:
        _remaining(deadline)
        launcher._absolute_realpath(repo)
        launcher._require_protected(repo.stat())
        if _export_git(repo, f"--git-dir={repo}", "rev-parse", "--is-bare-repository", deadline=deadline) != b"true\n":
            raise ServiceRefusal("attempt_export_requires_bare_repository")

        plan = entry.plan
        grant = plan.effective_export_grant
        ref = f"refs/workbay/attempts/{plan.scope.job_id}"
        with ExitStack() as capture:
            source = None
            if entry.export_receipt_json is None:
                plan.validate_native_paths()
                workspace = plan.workspace
                view = _export_workspace_view(plan, self.config.state_dir, capture, deadline)
                paths = _export_workspace_changes(workspace, view, deadline)
                source = workspace / ".git"
                head = _export_head(source, base, deadline)
                if paths:
                    scratch = tempfile.TemporaryDirectory(dir=self.config.state_dir, prefix="capture-")
                    source = Path(capture.enter_context(scratch))
                    head = _capture_export_commit(workspace, view, source, base, head, paths, deadline)
                export = None
            else:
                export = _AttemptExport(**_journal_object(entry.export_receipt_json))
                export.require_binding(plan.scope, grant, base, digest)
                head = export.result_commit

            current = _export_git(
                repo, "for-each-ref", "--format=%(refname) %(objectname) %(symref)", ref, deadline=deadline,
            )
            if current and current != f"{ref} {head} \n".encode("ascii"):
                raise ServiceRefusal("attempt_export_ref_conflict")
            if source is not None and not current:
                _fetch_export_commit(repo, source, head, deadline)

        # Verify the exported graph independently from workspace-local metadata.
        for oid in (base, head):
            if _export_git(repo, "rev-parse", "--verify", f"{oid}^{{commit}}", deadline=deadline) != oid.encode() + b"\n":
                raise ServiceRefusal("attempt_export_invalid_commit")
        _export_git(repo, "merge-base", "--is-ancestor", base, head, deadline=deadline)
        if export is None:
            export = self._authority.sign_attempt_export(
                plan.scope, grant=grant, base=base, result_commit=head, request_digest=digest, deadline=deadline,
            )
            export.require_binding(plan.scope, grant, base, digest)
            if export.result_commit != head:
                raise ServiceRefusal("attempt_export_receipt_binding_mismatch")
            # Objects are already durable. Journal the signature before the
            # create-only ref update so either lost reply can replay it exactly.
            self._attempts.record_export(entry, export, deadline)
        if not current:
            _export_git(repo, "update-ref", "--no-deref", ref, head, "0" * len(head), deadline=deadline)
        _remaining(deadline)
        return export.control_reply(os.fspath(repo))

    def release(self, plan: PreparedAttempt, *, deadline: float | None = None) -> dict[str, str]:
        self._require_execution_transport(plan)
        deadline = self._deadline(deadline)
        with self._admission(deadline), _slot_until(self._allocator, plan.slot, deadline):
            entry = self._attempts.find(plan.scope, deadline)
            state = _slot_state(self._allocator, plan.slot, deadline)
            if entry is None or entry.plan != plan or state is None or _lease_digest(state.lease) != entry.lease_sha256:
                raise ServiceRefusal("attempt_release_binding_mismatch")
            attempt = self._attempt
            if attempt is not None and attempt.plan == plan:
                result = self._finish_attempt(attempt, collected=True, deadline=deadline)
                self._attempt = None
                return {"fence_sha256": result["fence_sha256"]}
            if not entry.released or state.receipt is None:
                raise ServiceRefusal("attempt_release_requires_fence")
            self._authority.revoke(plan.scope, deadline=deadline)
            self._attempts.release(plan.scope, collected=True, deadline=deadline)
            return {"fence_sha256": state.receipt.receipt_sha256}

    def _retain(self, deadline: float) -> None:
        now = self._clock()
        candidates = []
        for entry in self._attempts.retention_batch(now, deadline, official_binary=self._gateway is None):
            plan = entry.plan
            try:
                with _slot_until(self._allocator, plan.slot, min(deadline, time.monotonic() + _POLL)):
                    state = _slot_state(self._allocator, plan.slot, deadline)
                    if (state is None or _lease_digest(state.lease) != entry.lease_sha256) and self._attempts.prune(
                        entry, now, deadline
                    ):
                        candidates.append(plan.scope)
            except TimeoutError:
                continue
        if self._gateway is not None:
            self._gateway.retain(candidates, deadline)
        self._attempts.tombstone(candidates, deadline)

    def _publish(self, **updates: Any) -> None:
        with self._status_lock:
            if not self._done.is_set() and any(self._status[key] != value for key, value in updates.items()):
                updated = {**self._status, **updates}
                _atomic_status(self.config.status_file, updated)
                self._status = updated

    def _observe(self) -> None:
        next_probe = time.monotonic() + min(self.config.timeout, 2)
        next_retention = time.monotonic() + _RETENTION_INTERVAL
        while not self._done.wait(_POLL) and self._stop_at is None:
            try:
                attempt = self._attempt
                task = attempt.recorded_task() if attempt is not None else None
                active = int(task is not None and task.state in a2a._ACTIVE)
                self._publish(active_attempts=active)
                now = time.monotonic()
                if self._gateway is not None and now >= next_probe:
                    self._check_gateway()
                    next_probe = now + min(self.config.timeout, 2)
                if now >= next_retention:
                    self._retain(now + self.config.timeout)
                    next_retention = now + _RETENTION_INTERVAL
            except Exception:  # noqa: BLE001 - preserve an internal cause without leaking state or request data
                self._fail("state_observation_failed")
                return

    def _fail(self, reason: str) -> None:
        if self._internal_failure_reason is None:
            self._internal_failure_reason = reason
        self.request_stop()

    def request_stop(self) -> float:
        # Python signal handlers can interrupt a lock owner on the main thread.
        if self._stop_at is None:
            self._stop_at = time.monotonic()
        return self._stop_at

    def _drain(self, grace_until: float, deadline: float) -> dict[str, Any]:
        with _lock_until(self._operation, deadline):
            attempt = self._attempt
            if attempt is None:
                return self._reconcile(deadline)
            while time.monotonic() < grace_until:
                try:
                    task = attempt.recorded_task()
                except (launcher.Phase0Refusal, OSError):
                    break
                if task is None or task.state not in a2a._ACTIVE:
                    break
                time.sleep(min(_POLL, max(0, grace_until - time.monotonic())))
            return self._finish_attempt(attempt, collected=False, deadline=deadline)

    def _close(self) -> None:
        self._done.set()
        with ExitStack() as cleanup:
            if self._lock_fd is not None:
                cleanup.callback(os.close, self._lock_fd)
                self._lock_fd = None
            for listener in (self._control, self._public):
                if listener is not None:
                    cleanup.callback(listener.close)

    def _shutdown_status(self, state: str, errors: list[str], **updates: Any) -> None:
        try:
            self._publish(state=state, **updates)
        except OSError:
            errors.append(state)

    def stop(self) -> dict[str, Any]:
        stop_at = self.request_stop()
        timeout = self.config.drain_timeout_seconds
        deadline = stop_at + timeout
        grace_until = deadline - min(10, timeout / 2)
        status_errors: list[str] = []
        receipt: dict[str, Any] = {"ok": True, "event": "shutdown"}
        try:
            self._shutdown_status("draining", status_errors)
            try:
                receipt.update(_within(lambda: self._drain(grace_until, deadline), deadline - time.monotonic()))
            except Exception:  # noqa: BLE001 - any inconclusive shutdown preserves the custody hold
                receipt.update(ok=False, error="attempt_custody_unconfirmed")
            else:
                try:
                    _within(lambda: self._retain(deadline), deadline - time.monotonic())
                except Exception:  # noqa: BLE001 - final retention is best effort after successful fencing
                    receipt["retention_error"] = "retention_incomplete"
            self._shutdown_status("stopped", status_errors, **({"active_attempts": 0} if receipt["ok"] else {}))
        finally:
            try:
                self._close()
            except OSError:
                receipt.update(ok=False)
                receipt.setdefault("error", "listener_cleanup_failed")
        if self._internal_failure_reason is not None:
            receipt.update(ok=False)
            receipt.setdefault("error", self._internal_failure_reason)
            receipt["internal_stop"] = self._internal_failure_reason
        if status_errors:
            receipt["status_errors"] = status_errors
        return receipt

    def serve(self) -> dict[str, Any]:
        self.start()
        try:
            _notify_ready()
        except OSError:
            self._fail("readiness_notification_failed")
        while self._stop_at is None:
            time.sleep(_POLL)
        return self.stop()


def _within[T](operation: Callable[[], T], timeout: float) -> T:
    if timeout <= 0:
        raise TimeoutError
    reply: Queue[tuple[bool, Any]] = Queue(maxsize=1)

    def run() -> None:
        try:
            reply.put_nowait((True, operation()))
        except Exception as exc:  # noqa: BLE001 - report worker errors at the trust boundary
            reply.put_nowait((False, exc))

    threading.Thread(target=run, daemon=True).start()
    try:
        ok, value = reply.get(timeout=timeout)
    except Empty:
        raise TimeoutError from None
    if not ok:
        raise value
    return cast(T, value)


def _notify_ready() -> None:
    address = os.environ.get("NOTIFY_SOCKET")
    if address:
        if address.startswith("@"):
            address = "\0" + address[1:]
        with socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM) as notifier:
            notifier.settimeout(1)
            notifier.sendto(b"READY=1", address)


def health_check(
    status_file: Path, trusted_sha256: str, timeout: float, *, gateway_socket: Path | None = None,
    require_execution: bool = False,
) -> dict[str, Any]:
    _time_limit(timeout)

    def discover() -> dict[str, Any]:
        data = a2a._object(a2a._decode(_private_bytes(status_file, 16384)))
        if data.keys() != _STATUS_FIELDS or data["state"] != "ready" or data["version_tuple_sha256"] != trusted_sha256:
            raise ServiceRefusal("readiness_pin_mismatch")
        pin = a2a.A2APeerPin(data["server_id"], trusted_sha256)
        card = a2a.A2AClient(data["endpoint"], pin=pin, timeout=timeout).discover()
        extensions = {extension["uri"] for extension in card.get("capabilities", {}).get("extensions", ())}
        if not extensions & {DEPLOYED_CAPABILITY, DISCOVERY_CAPABILITY}:
            raise ServiceRefusal("deployment_capability_missing")
        execution = DEPLOYED_CAPABILITY in extensions and data["endpoint"].startswith("http+unix://")
        if require_execution and not execution:
            raise ServiceRefusal("unix_execution_readiness_required")
        if gateway_socket is not None:
            gateway = GatewayControlPort(gateway_socket, timeout).describe()
            if gateway["version_tuple_sha256"] != trusted_sha256:
                raise ServiceRefusal("gateway_version_tuple_mismatch")
        return {
            "ok": True,
            "endpoint": data["endpoint"],
            "server_id": pin.server_id,
            "version_tuple_sha256": trusted_sha256,
            "execution": execution,
        }

    return _within(discover, timeout)


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--role", choices=("gateway", "launcher"), default="launcher")
    parser.add_argument(
        "--execution-mode",
        choices=(launcher.EXECUTION_MODE_GATEWAY, launcher.EXECUTION_MODE_OFFICIAL_BINARY),
        default=launcher.EXECUTION_MODE_GATEWAY,
    )
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--health-check", action="store_true")
    mode.add_argument("--check-config", action="store_true")
    mode.add_argument("--check-key-rotation", action="store_true", help="verify retained gateway seals without binding")
    parser.add_argument("--require-execution", action="store_true", help="require a Unix execution endpoint in health checks")
    listen = parser.add_mutually_exclusive_group()
    listen.add_argument("--socket", type=Path, dest="socket_path")
    listen.add_argument("--port", type=int)
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--status-file", type=Path)
    parser.add_argument("--trusted-version-tuple-sha256", required=True)
    parser.add_argument("--version-tuple-manifest", type=Path)
    parser.add_argument("--expected-workbay-commit")
    parser.add_argument("--expected-workbay-version")
    parser.add_argument("--a2a-protocol-version", default=a2a.A2A_PROTOCOL_VERSION)
    parser.add_argument("--server-id", default="workbay-a2a-launcher")
    parser.add_argument("--config", type=Path, dest="config_file")
    parser.add_argument("--launcher-config", type=Path, dest="launcher_config_file")
    parser.add_argument("--signing-key-file", type=Path)
    parser.add_argument("--verify-public-keys-file", type=Path, help="private JSON map of key IDs to base64 Ed25519 public keys")
    parser.add_argument("--key-id")
    parser.add_argument("--api-key-file", type=Path)
    parser.add_argument("--state-dir", type=Path)
    parser.add_argument("--gateway-socket", type=Path)
    parser.add_argument("--egress-dir", type=Path)
    parser.add_argument("--timeout", type=float, default=5.0)
    parser.add_argument("--drain-timeout-seconds", type=float, default=30.0)
    return parser


def _check_launcher_options(options: dict[str, Any]) -> None:
    if options["execution_mode"] == launcher.EXECUTION_MODE_OFFICIAL_BINARY:
        gateway_options = ("gateway_socket", "egress_dir", "config_file", "api_key_file")
        if any(options[name] is not None for name in gateway_options):
            raise ServiceRefusal("gateway_options_forbidden_in_official_binary_mode")
    else:
        private = ("config_file", "signing_key_file", "verify_public_keys_file", "key_id", "api_key_file")
        if any(options[name] is not None for name in private):
            raise ServiceRefusal("gateway_options_forbidden_for_launcher")


def _service_config(options: dict[str, Any]) -> ServiceConfig:
    _check_launcher_options(options)
    required = (
        "version_tuple_manifest",
        "expected_workbay_commit",
        "expected_workbay_version",
        "status_file",
        "state_dir",
    )
    if options["execution_mode"] == launcher.EXECUTION_MODE_OFFICIAL_BINARY:
        required += ("launcher_config_file", "signing_key_file", "key_id")
    else:
        required += ("gateway_socket", "egress_dir")
    if any(options[name] is None for name in required):
        raise ServiceRefusal("missing_launcher_configuration")
    return ServiceConfig(**{key: value for key, value in options.items() if key not in {"config_file", "api_key_file"}})


def _gateway_config(options: dict[str, Any]) -> GatewayConfig:
    if options["execution_mode"] != launcher.EXECUTION_MODE_GATEWAY:
        raise ServiceRefusal("gateway_requires_gateway_execution_mode")
    required = (
        "gateway_socket",
        "egress_dir",
        "state_dir",
        "config_file",
        "signing_key_file",
        "key_id",
        "api_key_file",
    )
    launcher_only = (
        "status_file",
        "launcher_config_file",
        "socket_path",
        "port",
        "version_tuple_manifest",
        "expected_workbay_commit",
        "expected_workbay_version",
    )
    if any(options[name] is not None for name in launcher_only):
        raise ServiceRefusal("launcher_options_forbidden_for_gateway")
    if any(options[name] is None for name in required):
        raise ServiceRefusal("missing_gateway_configuration")
    allowed = (*required, "trusted_version_tuple_sha256", "timeout", "verify_public_keys_file")
    return GatewayConfig(**{key: options[key] for key in allowed})


def _serve(daemon: GatewayDaemon | VariantBService) -> dict[str, Any]:
    def stop(_signum: int, _frame: object) -> None:
        daemon.request_stop()

    previous = {sig: signal.signal(sig, stop) for sig in (signal.SIGTERM, signal.SIGINT)}
    try:
        return daemon.serve()
    finally:
        for sig, handler in previous.items():
            signal.signal(sig, handler)


def _check_health(role: str, options: dict[str, Any], *, require_execution: bool) -> dict[str, Any]:
    if role != "launcher" or options["status_file"] is None:
        raise ServiceRefusal("launcher_status_required")
    _check_launcher_options(options)
    return health_check(
        options["status_file"],
        options["trusted_version_tuple_sha256"],
        options["timeout"],
        gateway_socket=options["gateway_socket"],
        require_execution=require_execution,
    )


def main(argv: list[str] | None = None) -> int:
    parser = _parser()
    options = {
        key: value.absolute() if isinstance(value, Path) else value
        for key, value in vars(parser.parse_args(argv)).items()
    }
    role = options.pop("role")
    health, verify_only = options.pop("health_check"), options.pop("check_config")
    rotation, require_execution = options.pop("check_key_rotation"), options.pop("require_execution")
    if require_execution and not health:
        parser.error("--require-execution requires --health-check")
    if rotation and role != "gateway":
        parser.error("--check-key-rotation requires --role gateway")
    try:
        if health:
            receipt = _check_health(role, options, require_execution=require_execution)
        elif role == "gateway":
            gateway_cfg = _gateway_config(options)
            if verify_only or rotation:
                route, _, _, public_keys = _verify_gateway(gateway_cfg, (launcher.GATEWAY_UID, launcher.GATEWAY_UID))
                if rotation:
                    _check_key_rotation(gateway_cfg, public_keys)
                receipt = {"ok": True, "route_profile_sha256": route.profile.sha256}
            else:
                receipt = _serve(GatewayDaemon(gateway_cfg))
        else:
            config = _service_config(options)
            launcher.drop_inherited_capabilities()
            if verify_only:
                owner = (launcher.LAUNCHER_UID, launcher.LAUNCHER_UID)
                _require_principal(owner)
                verified = _verify(config)
                if config.execution_mode == launcher.EXECUTION_MODE_OFFICIAL_BINARY:
                    LocalOfficialBinaryAuthority(config, owner, clock=time.time)
                receipt = {"ok": True, "version_tuple_sha256": verified.pin.version_tuple_sha256}
            else:
                receipt = _serve(VariantBService(config))
    except (ServiceRefusal, launcher.VersionTupleMismatch) as exc:
        receipt = {"ok": False, "error": str(exc)}
    except Exception:  # noqa: BLE001 - avoid emitting credentials and provider or request exception text
        receipt = {"ok": False, "error": "health_check_failed" if health else "service_operation_failed"}
    print(a2a._encode(receipt).decode("utf-8"), flush=True)
    return 0 if receipt["ok"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
