#!/usr/bin/env python3
"""Prepare a Variant B bundle on the provisioned Linux host.

Keep the SHA-256 from plan in trusted operator records and pass it to
verify-stage. The plan lists where to place each file and its required owner
and mode, including the profile identities pinned at their live path in the
version tuple. The installer checks prerequisites during --install. Its
--check compares the files and units already deployed on the host.
"""

from __future__ import annotations

import argparse
import base64
import hashlib
import json
import os
import re
import shlex
import stat
import subprocess
import sys
import tempfile
from contextlib import suppress
from dataclasses import asdict, replace
from pathlib import Path

# A direct dry run must also leave the source checkout untouched.
if __name__ == "__main__":
    sys.dont_write_bytecode = True

from cryptography.exceptions import UnsupportedAlgorithm
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from cryptography.hazmat.primitives.serialization import Encoding, NoEncryption, PrivateFormat, load_pem_private_key
from workbay_orchestrator_mcp.orchestration import a2a_backend_adapter as a2a
from workbay_orchestrator_mcp.orchestration import a2a_egress_gateway as egress
from workbay_orchestrator_mcp.orchestration import a2a_phase0_launcher as launcher

if __package__:
    from .variant_b_service import (
        _MAX_OFFICIAL_PROFILE,
        _PROVIDERS,
        LauncherProfileMap,
        LaunchProfile,
        ProviderRoute,
        ServiceRefusal,
        _private_bytes,
    )
else:
    from variant_b_service import (
        _MAX_OFFICIAL_PROFILE,
        _PROVIDERS,
        LauncherProfileMap,
        LaunchProfile,
        ProviderRoute,
        ServiceRefusal,
        _private_bytes,
    )

INSTALLER = Path(__file__).with_name("install_a2a_systemd_units.sh")
LIVE = Path("/etc/workbay")
SERVICE = "a2a-service.json"
LAUNCHER = "a2a-launcher.json"
MANIFEST = "a2a-version-tuple.json"
PROFILE_IDENTITIES = "a2a-profile-identities.json"
SIGNING = "a2a-signing-key.pem"
PUBLIC = "a2a-public-keys.json"
COMMANDS = "install-commands.json"
LAUNCHABLE = ("codex", "claude")
TOOLS = (*LAUNCHABLE, "bwrap", "git")
UNITS = {"workbay-a2a-gateway.service": launcher.GATEWAY_UID, launcher.LAUNCHER_SERVICE: launcher.LAUNCHER_UID}
AGY = a2a.AGY_REMOTE_BACKEND.split("-", 1)[0]
_INVALID_VERDICT_PATH = "invalid route field mapping"
_VERDICT_PATHS = {
    "https://api.openai.com/v1/responses": ("output", 0, "content", 0, "text"),
    "https://api.openai.com/v1/chat/completions": ("choices", 0, "message", "content"),
    "https://api.anthropic.com/v1/messages": ("content", 0, "text"),
    "https://generativelanguage.googleapis.com/v1beta/openai/chat/completions": ("choices", 0, "message", "content"),
}


class Parser(argparse.ArgumentParser):
    def error(self, message: str) -> None:
        # argparse diagnostics can contain the values of unrecognized arguments.
        raise ServiceRefusal("invalid_arguments")


def _arguments(argv: list[str] | None) -> argparse.Namespace:
    parser = Parser(description=__doc__, allow_abbrev=False)
    parser.add_argument("--json", action="store_true", help="Emit structured JSON (the default)")
    modes = (launcher.EXECUTION_MODE_GATEWAY, launcher.EXECUTION_MODE_OFFICIAL_BINARY)
    parser.add_argument("--execution-mode", choices=modes, default=launcher.EXECUTION_MODE_GATEWAY)
    commands = parser.add_subparsers(dest="command", required=True)
    descriptions = {
        "plan": "Measure a version tuple and show the live install commands",
        "stage": "Create a new private bundle for the operator",
        "verify-stage": "Check a bundle against the trusted pin and render its units",
    }
    for command, description in descriptions.items():
        sub = commands.add_parser(command, help=description, allow_abbrev=False)
        sub.add_argument("--json", action="store_true", help="Emit structured JSON (the default)")
        sub.add_argument("--execution-mode", choices=modes, default=argparse.SUPPRESS)
        sub.add_argument("--stage-dir", required=command != "plan", help="Absolute path to the private bundle")
        sub.add_argument("--expected-workbay-commit", required=True)
        sub.add_argument("--expected-workbay-version", required=True)
        sub.add_argument("--python", default="/opt/workbay/.venv/bin/python", help="Canonical, non-symlink interpreter")
        sub.add_argument("--service-script", default="/opt/workbay/scripts/a2a/variant_b_service.py")
        sub.add_argument("--api-key-file", help="Gateway-owned key file path")
        sub.add_argument("--signing-key-file", default=str(LIVE / SIGNING), help="Live Ed25519 signing key path")
        sub.add_argument("--verify-public-keys-file", help="Live Ed25519 verification map path")
        sub.add_argument("--key-id", default="workbay-a2a-launcher")
        if command == "verify-stage":
            sub.add_argument("--trusted-version-tuple-sha256", required=True, help="Pin from trusted operator records")
        else:
            for name in ("bwrap", "git", "runtime-usr", "canon-manifest"):
                sub.add_argument(f"--{name}", required=True)
            for name in (*LAUNCHABLE, "a2a-sdk-artifact", "a2a-sdk-version"):
                sub.add_argument(f"--{name}")
            sub.add_argument("--agent-tool", metavar="NAME=PATH", action="append", help="Repeat for each official agent")
            sub.add_argument("--profiles-file", help="Declarative official_binary launcher profiles JSON")
            sub.add_argument("--agy", help="Absolute AGY path for the required tuple provenance pin")
            sub.add_argument("--backend", help=f"Choose from {', '.join(sorted(_PROVIDERS))}")
            for name in ("endpoint", "model", "effort"):
                sub.add_argument(f"--{name}")
            sub.add_argument("--max-request-bytes", type=int)
            sub.add_argument("--max-response-bytes", type=int)
            sub.add_argument(
                "--verdict-path",
                help=(
                    "Path to the provider's verdict text. Use a JSON array of quoted keys and integer indexes, "
                    """such as '["output",0,"content",0,"text"]', or shorthand such as 'output[0].content[0].text' """
                    "or output.0.content.0.text. Use a JSON array for numeric keys or keys containing dots or brackets. "
                    f"Indexes are unsigned decimal integers from 0 to {egress._MAX_SAFE_INT} with no leading zeros."
                ),
            )
            sub.add_argument("--executable", help="Pinned launcher program, codex or claude")
            sub.add_argument("--launch-arg", action="append", help="Repeat as --launch-arg=VALUE")
            sub.add_argument("--generate-signing-key", action="store_true", help="Include a fresh Ed25519 key pair")
    options = parser.parse_args(argv)
    _validate_mode_options(options, parser)
    return options


def _validate_mode_options(options: argparse.Namespace, parser: Parser) -> None:
    gateway_only = (
        *LAUNCHABLE, "agy", "backend", "endpoint", "model", "effort", "executable", "launch_arg", "verdict_path",
        "max_request_bytes", "max_response_bytes",
    )
    measuring = options.command != "verify-stage"
    if options.execution_mode == launcher.EXECUTION_MODE_OFFICIAL_BINARY:
        if options.api_key_file is not None or any(getattr(options, name, None) is not None for name in gateway_only):
            raise ServiceRefusal("gateway_options_forbidden_in_official_binary_mode")
        if measuring and (not options.agent_tool or options.profiles_file is None):
            parser.error("official_binary requires agent tools and profiles")
        return

    if options.api_key_file is None:
        options.api_key_file = str(LIVE / "a2a-provider-key")
    if measuring:
        required = (*LAUNCHABLE, "a2a_sdk_artifact", "a2a_sdk_version", "backend", "endpoint", "model", "effort")
        if any(getattr(options, name) is None for name in required):
            parser.error("missing gateway options")
        if options.agent_tool is not None or options.profiles_file is not None:
            parser.error("official_binary options require official_binary mode")
        if options.executable is None:
            options.executable = "codex"
        if options.launch_arg is None:
            options.launch_arg = []


def _forbid_agy(*values: object) -> None:
    if any(isinstance(value, str) and AGY in value.casefold() for value in values):
        raise ServiceRefusal("agy_oauth_egress_gateway_forbidden")


def _path(value: str | Path) -> Path:
    raw = os.fspath(value)
    path = Path(raw)
    if not re.fullmatch(r"(?:/[A-Za-z0-9_.+-]+)+", raw) or str(path) != raw or ".." in path.parts:
        raise ServiceRefusal("noncanonical_path")
    if any(component.is_symlink() for component in (*reversed(path.parents), path)):
        raise ServiceRefusal("noncanonical_path")
    return path


def _deployment(options: argparse.Namespace, generated_keys: bool) -> tuple[dict, dict]:
    launcher_uid, gateway_uid = launcher.LAUNCHER_UID, launcher.GATEWAY_UID
    official_binary = options.execution_mode == launcher.EXECUTION_MODE_OFFICIAL_BINARY
    signer_uid = launcher_uid if official_binary else gateway_uid
    layout = {} if official_binary else {"config": (LIVE / SERVICE, SERVICE, gateway_uid)}
    layout.update({
        "launcher-config": (LIVE / LAUNCHER, LAUNCHER, launcher_uid),
        "version-tuple-manifest": (LIVE / MANIFEST, MANIFEST, launcher_uid),
        "signing-key-file": (options.signing_key_file, SIGNING if generated_keys else None, signer_uid),
    })
    if not official_binary:
        layout["api-key-file"] = (options.api_key_file, None, gateway_uid)
    public_keys = options.verify_public_keys_file
    if public_keys is not None or generated_keys:
        layout["verify-public-keys-file"] = (
            LIVE / PUBLIC if public_keys is None else public_keys,
            PUBLIC if generated_keys else None,
            signer_uid,
        )
    files = {
        str(_path(path)): {"staged_file": name, "uid": uid, "gid": uid, "mode": "0600"}
        for path, name, uid in layout.values()
    }
    files[str(_path(LIVE / PROFILE_IDENTITIES))] = {
        "staged_file": PROFILE_IDENTITIES,
        "uid": 0,
        "gid": 0,
        "mode": "0644",
    }
    if len(files) != len(layout) + 1:
        raise ServiceRefusal("duplicate_live_file_path")
    flags = {
        "python": _path(options.python),
        "service-script": _path(options.service_script),
        **{flag: entry[0] for flag, entry in layout.items()},
        "key-id": options.key_id,
        "expected-workbay-commit": options.expected_workbay_commit,
        "expected-workbay-version": options.expected_workbay_version,
    }
    if official_binary:
        flags["execution-mode"] = "official-binary"
    return flags, files


def _commands(flags: dict, digest: str) -> dict[str, list[str]]:
    flags = {**flags, "trusted-version-tuple-sha256": digest}
    argv = [part for flag, value in flags.items() for part in (f"--{flag}", str(value))]
    installer = str(_path(INSTALLER))
    return {mode.replace("-", "_"): [installer, f"--{mode}", *argv] for mode in ("check", "install", "health-check")}


def _verdict_index(value: str) -> int:
    if re.fullmatch(r"0|[1-9][0-9]*", value) is None:
        raise ServiceRefusal(_INVALID_VERDICT_PATH)
    return int(value)


def _parse_verdict_path(value: str) -> list[object]:
    # ProviderRoute validates the decoded keys and index bounds as a RouteProfile.
    path: list[object]
    try:
        if value.lstrip().startswith("["):
            path = json.loads(value, parse_int=_verdict_index)
        else:
            path = []
            for segment in value.split("."):
                match = re.fullmatch(r"([^\[\]]+)((?:\[[0-9]+\])*)", segment)
                if match is None:
                    raise ServiceRefusal(_INVALID_VERDICT_PATH)
                key, indexes = match.groups()
                path.append(_verdict_index(key) if re.fullmatch(r"[+-]?[0-9]+", key) else key)
                path.extend(_verdict_index(index) for index in re.findall(r"[0-9]+", indexes))
    except (ValueError, RecursionError):
        raise ServiceRefusal(_INVALID_VERDICT_PATH) from None
    return path


def _profiles(options: argparse.Namespace) -> tuple[ProviderRoute, LaunchProfile]:
    profile = {field: getattr(options, field) for field in ("endpoint", "model", "effort")}
    profile.update(provider_model=options.model, provider_effort=options.effort)
    for field in ("max_request_bytes", "max_response_bytes"):
        if (limit := getattr(options, field)) is not None:
            profile[field] = limit
    gate_capable = (options.model, options.effort) in egress._GATE_ROUTES.values()
    if options.verdict_path is not None:
        profile["verdict_path"] = _parse_verdict_path(options.verdict_path)
    elif gate_capable and (path := _VERDICT_PATHS.get(options.endpoint)) is not None:
        profile["verdict_path"] = list(path)
    provider = ProviderRoute.from_wire(
        {"backend": options.backend, "credential_type": a2a.API_KEY_CREDENTIAL, "profile": profile}
    )
    if gate_capable and provider.profile.verdict_path is None:
        raise ServiceRefusal("gate_verdict_path_required")
    if options.executable not in LAUNCHABLE or any("\0" in arg for arg in options.launch_arg):
        raise ServiceRefusal("invalid_launcher_profile")
    return provider, LaunchProfile(options.executable, tuple(options.launch_arg))


def _profile_identity_pin(
    service: bytes, route: egress.RouteProfile, launch: bytes
) -> tuple[launcher.NamedArtifactPin, bytes]:
    content = a2a._encode(
        {
            "service_profile_sha256": hashlib.sha256(service).hexdigest(),
            "route_profile_sha256": route.sha256,
            "launcher_profile_sha256": hashlib.sha256(launch).hexdigest(),
        }
    )
    return _identity_pin(content), content


def _identity_pin(content: bytes) -> launcher.NamedArtifactPin:
    return launcher.NamedArtifactPin(
        str(_path(LIVE / PROFILE_IDENTITIES)), hashlib.sha256(content).hexdigest(), "profile_identities",
    )


def _require_inside_runtime(child: Path, runtime: Path) -> None:
    if child == runtime or not child.is_relative_to(runtime):
        raise ServiceRefusal("launcher_executable_outside_runtime")


def _build_tuple(
    options: argparse.Namespace, tools: dict[str, str], runtime: Path, executable: str
) -> launcher.VersionTupleManifest:
    if options.agy is None:
        raise ServiceRefusal("agy_version_tuple_pin_required")
    executables = {name: _path(path) for name, path in (tools | {AGY: options.agy}).items()}
    _require_inside_runtime(executables[executable], runtime)
    return launcher.build_version_tuple(
        executables,
        workbay_commit=options.expected_workbay_commit,
        workbay_version=options.expected_workbay_version,
        variant="variant_b",
        a2a_protocol_version=a2a.A2A_PROTOCOL_VERSION,
        runtime_usr=runtime,
        artifacts={"canon": _path(options.canon_manifest), "a2a_sdk": _path(options.a2a_sdk_artifact)},
        a2a_sdk_version=options.a2a_sdk_version,
    )


def _build_official_tuple(
    options: argparse.Namespace, runtime: Path, profiles: LauncherProfileMap,
) -> launcher.VersionTupleManifest:
    executables = {"bwrap": _path(options.bwrap), "git": _path(options.git)}
    for entry in options.agent_tool:
        name, separator, path = entry.partition("=")
        if (
            not separator or not launcher._TOOL_NAME.fullmatch(name)
            or name in executables or name in launcher._OPTIONAL_TOOLS
        ):
            raise ServiceRefusal("invalid_agent_tool")
        executables[name] = _path(path)
    profiles.require_pinned(executables, runtime)
    artifacts = {"canon": _path(options.canon_manifest)}
    if options.a2a_sdk_artifact is not None:
        artifacts["a2a_sdk"] = _path(options.a2a_sdk_artifact)
    return launcher.build_version_tuple(
        executables,
        workbay_commit=options.expected_workbay_commit,
        workbay_version=options.expected_workbay_version,
        variant="variant_b",
        a2a_protocol_version=a2a.A2A_PROTOCOL_VERSION,
        runtime_usr=runtime,
        artifacts=artifacts,
        a2a_sdk_version=options.a2a_sdk_version,
        execution_mode=launcher.EXECUTION_MODE_OFFICIAL_BINARY,
    )


def _verify_tuple(
    manifest: launcher.VersionTupleManifest, options: argparse.Namespace, profile: LaunchProfile | LauncherProfileMap,
) -> None:
    if manifest.variant != "variant_b":
        raise ServiceRefusal("variant_b_version_tuple_required")
    if isinstance(profile, LaunchProfile):
        _forbid_agy(*(pin.realpath for pin in manifest.executables if pin.name != AGY))
    runtime = _path(manifest.runtime.realpath)
    executables = {pin.name: _path(pin.realpath) for pin in manifest.executables}
    if isinstance(profile, LauncherProfileMap):
        profile.require_pinned(executables, runtime)
    else:
        if profile.executable not in executables:
            raise ServiceRefusal("launcher_executable_requires_pin")
        _require_inside_runtime(executables[profile.executable], runtime)
    for pin in manifest.artifacts:
        _path(pin.realpath)
    measured = launcher.verify_version_tuple(
        manifest,
        expected_workbay_commit=options.expected_workbay_commit,
        expected_workbay_version=options.expected_workbay_version,
        negotiated_a2a_protocol_version=a2a.A2A_PROTOCOL_VERSION,
        expected_execution_mode=options.execution_mode,
    )
    if measured != manifest.sha256:
        raise ServiceRefusal("version_tuple_digest_mismatch")


def _write_bytes(fd: int, content: bytes, mode: int = 0o600) -> None:
    with os.fdopen(fd, "wb") as stream:
        os.fchmod(stream.fileno(), mode)
        stream.write(content)
        stream.flush()
        os.fsync(stream.fileno())


def _write_atomic(path: Path, content: bytes, *, mode: int = 0o600) -> None:
    fd, name = tempfile.mkstemp(dir=path.parent, prefix=f".{path.name}-")
    try:
        _write_bytes(fd, content, mode)
        os.replace(name, path)
    finally:
        Path(name).unlink(missing_ok=True)


def _write_signing_key(path: Path, key: Ed25519PrivateKey) -> None:
    pem = key.private_bytes(Encoding.PEM, PrivateFormat.PKCS8, NoEncryption())
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600)
    try:
        _write_bytes(fd, pem)
    except OSError:
        path.unlink()
        raise


def _public_map(key_id: str, key: Ed25519PrivateKey) -> dict[str, str]:
    return {key_id: base64.b64encode(key.public_key().public_bytes_raw()).decode("ascii")}


def _stage(directory: Path, payloads: dict[str, bytes], commands: dict, options: argparse.Namespace) -> None:
    # The owner of / can appear under a different UID inside a user namespace.
    trusted_owners = {0, os.geteuid(), Path("/").stat().st_uid}
    for parent in directory.parents:
        info = parent.lstat()
        if (
            not stat.S_ISDIR(info.st_mode)
            or info.st_uid not in trusted_owners
            or (info.st_mode & 0o022 and not info.st_mode & stat.S_ISVTX)
        ):
            raise ServiceRefusal("unsafe_stage_parent")
    try:
        directory.mkdir(mode=0o700)
    except FileExistsError:
        raise ServiceRefusal("stage_directory_exists") from None
    written = []
    try:
        directory.chmod(0o700)
        for name, content in payloads.items():
            _write_atomic(directory / name, content, mode=0o644 if name == PROFILE_IDENTITIES else 0o600)
            written.append(name)
        official_binary = options.execution_mode == launcher.EXECUTION_MODE_OFFICIAL_BINARY
        if official_binary:
            LauncherProfileMap.from_json(_private_bytes(directory / LAUNCHER, _MAX_OFFICIAL_PROFILE))
        else:
            LaunchProfile.load(directory / LAUNCHER)
        if options.generate_signing_key:
            key = Ed25519PrivateKey.generate()
            _write_signing_key(directory / SIGNING, key)
            written.append(SIGNING)
            _write_atomic(directory / PUBLIC, a2a._encode(_public_map(options.key_id, key)))
            written.append(PUBLIC)
            # An unprivileged operator stages private files under their own UID.
            # The live file layout always requires the launcher UID for BYOS.
            if official_binary and os.geteuid() == 0:
                for name in (SIGNING, PUBLIC):
                    os.chown(directory / name, launcher.LAUNCHER_UID, launcher.LAUNCHER_UID, follow_symlinks=False)
        # Publish the commands last so a partial write cannot pass verify-stage.
        _write_atomic(directory / COMMANDS, a2a._encode(commands))
        written.append(COMMANDS)
        for path in (directory, directory.parent):
            fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
            try:
                os.fsync(fd)
            finally:
                os.close(fd)
    except (OSError, ValueError):
        for name in reversed(written):
            (directory / name).unlink()
        with suppress(OSError):
            directory.rmdir()
        raise


def _read_json(path: Path, *, owner: tuple[int, int] | None = None) -> dict:
    return a2a._object(a2a._decode(_private_bytes(path, 65536, owner=owner)))


def _verify_stage(options: argparse.Namespace, directory: Path) -> dict:
    info = directory.lstat()
    if not stat.S_ISDIR(info.st_mode) or stat.S_IMODE(info.st_mode) != 0o700 or info.st_uid != os.geteuid():
        raise ServiceRefusal("unsafe_stage_directory")
    launch_path = directory / LAUNCHER
    official_binary = options.execution_mode == launcher.EXECUTION_MODE_OFFICIAL_BINARY
    profile: LaunchProfile | LauncherProfileMap
    if official_binary:
        if os.path.lexists(directory / SERVICE):
            raise ServiceRefusal("gateway_options_forbidden_in_official_binary_mode")
        launch_bytes = _private_bytes(launch_path, _MAX_OFFICIAL_PROFILE)
        profile = LauncherProfileMap.from_json(launch_bytes)
        identity_pin = _identity_pin(profile.identity_bytes(launch_bytes))
    else:
        service_bytes = _private_bytes(directory / SERVICE, 65536)
        provider = a2a._object(a2a._decode(service_bytes))
        _forbid_agy(provider.get("backend"), provider.get("executable"))
        route = ProviderRoute.from_wire(provider).profile
        launch_bytes = _private_bytes(launch_path, 16384)
        _forbid_agy(a2a._object(a2a._decode(launch_bytes)).get("executable"))
        profile = LaunchProfile.load(launch_path)
        if a2a._encode(asdict(profile)) != launch_bytes:
            raise ServiceRefusal("profile_identities_mismatch")
        identity_pin, _ = _profile_identity_pin(service_bytes, route, launch_bytes)
    generated_keys = os.path.lexists(directory / SIGNING) or os.path.lexists(directory / PUBLIC)
    if generated_keys:
        owner = (launcher.LAUNCHER_UID, launcher.LAUNCHER_UID) if official_binary and os.geteuid() == 0 else None
        key = load_pem_private_key(_private_bytes(directory / SIGNING, 16384, owner=owner), None)
        if not isinstance(key, Ed25519PrivateKey) or _read_json(directory / PUBLIC, owner=owner) != _public_map(
            options.key_id, key,
        ):
            raise ServiceRefusal("invalid_staged_key_pair")
    flags, _ = _deployment(options, generated_keys)
    digest = options.trusted_version_tuple_sha256
    raw = _private_bytes(directory / MANIFEST, 65536)
    if hashlib.sha256(raw).hexdigest() != digest:
        raise ServiceRefusal("version_tuple_digest_mismatch")
    manifest = launcher.VersionTupleManifest.from_json(raw, allowed_execution_modes=(options.execution_mode,))
    if identity_pin not in manifest.artifacts:
        raise ServiceRefusal("profile_identities_mismatch")
    identity_path = directory / PROFILE_IDENTITIES
    mode = identity_path.lstat().st_mode
    if not stat.S_ISREG(mode) or stat.S_IMODE(mode) != 0o644:
        raise ServiceRefusal("unsafe_profile_identities_file")
    # The trusted digest above covers the live path. Measure the same pin's
    # bytes in the bundle so verification can run before deployment.
    local_manifest = replace(
        manifest,
        artifacts=tuple(
            replace(pin, realpath=str(identity_path)) if pin == identity_pin else pin for pin in manifest.artifacts
        ),
    )
    _verify_tuple(local_manifest, options, profile)
    commands = _commands(flags, digest)
    if _read_json(directory / COMMANDS) != commands:
        raise ServiceRefusal("install_commands_mismatch")
    with tempfile.TemporaryDirectory(prefix="workbay-a2a-render-") as target:
        installer, _, *argv = commands["install"]
        subprocess.run(  # noqa: S603 - fixed repo installer and validated literal paths
            [installer, "--render-only", *argv, "--target-dir", target],
            check=True,
            capture_output=True,
            stdin=subprocess.DEVNULL,
            timeout=10,
            env={"PATH": "/usr/bin:/bin", "LC_ALL": "C"},
        )
        units = {launcher.LAUNCHER_SERVICE} if official_binary else UNITS.keys()
        if {path.name for path in Path(target).iterdir()} != units:
            raise ServiceRefusal("unexpected_rendered_units")
        rendered = {unit: (Path(target) / unit).read_text(encoding="utf-8") for unit in units}
    return {"trusted_version_tuple_sha256": digest, "rendered_units": rendered}


def _read_official_profile(path: Path) -> tuple[bytes, LauncherProfileMap]:
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    with os.fdopen(fd, "rb") as stream:
        if not stat.S_ISREG(os.fstat(fd).st_mode):
            raise ServiceRefusal("invalid_launcher_profile")
        raw = stream.read(_MAX_OFFICIAL_PROFILE + 1)
    return raw, LauncherProfileMap.from_json(raw)


def _run(options: argparse.Namespace) -> dict:
    verifying = options.command == "verify-stage"
    official_binary = options.execution_mode == launcher.EXECUTION_MODE_OFFICIAL_BINARY
    tools = {} if verifying or official_binary else {name: getattr(options, name) for name in TOOLS}
    if not official_binary:
        _forbid_agy(
            options.python,
            options.service_script,
            getattr(options, "backend", None),
            getattr(options, "executable", None),
            *tools.values(),
        )
    if not a2a._ID.fullmatch(options.key_id) or not options.key_id[0].isalnum():
        raise ServiceRefusal("invalid_key_id")
    if not launcher._OID.fullmatch(options.expected_workbay_commit):
        raise ServiceRefusal("invalid_workbay_commit")
    if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.+-]*", options.expected_workbay_version):
        raise ServiceRefusal("invalid_workbay_version")
    directory = _path(options.stage_dir) if options.stage_dir is not None else None
    if verifying:
        if not a2a._SHA256.fullmatch(options.trusted_version_tuple_sha256):
            raise ServiceRefusal("invalid_trusted_version_tuple_sha256")
        return _verify_stage(options, directory)
    runtime = _path(options.runtime_usr)
    if directory is not None and (directory.is_relative_to(runtime) or runtime.is_relative_to(directory)):
        raise ServiceRefusal("stage_dir_overlaps_runtime")
    service = {}
    payloads = {}
    provider = None
    profile: LaunchProfile | LauncherProfileMap
    if official_binary:
        launch_bytes, profile = _read_official_profile(_path(options.profiles_file))
    else:
        provider, profile = _profiles(options)
        service = {
            "backend": provider.backend,
            "credential_type": a2a.API_KEY_CREDENTIAL,
            "profile": asdict(provider.profile),
        }
        service_bytes, launch_bytes = a2a._encode(service), a2a._encode(asdict(profile))
        if len(launch_bytes) > 16384 or len(service_bytes) > 65536:
            raise ServiceRefusal("profile_too_large")
        payloads[SERVICE] = service_bytes
    flags, files = _deployment(options, options.generate_signing_key)
    manifest = (
        _build_official_tuple(options, runtime, profile) if isinstance(profile, LauncherProfileMap)
        else _build_tuple(options, tools, runtime, profile.executable)
    )
    _verify_tuple(manifest, options, profile)
    if provider is None:
        identities = LauncherProfileMap.identity_bytes(launch_bytes)
        identity_pin = _identity_pin(identities)
    else:
        identity_pin, identities = _profile_identity_pin(service_bytes, provider.profile, launch_bytes)
    artifacts = tuple(sorted((*manifest.artifacts, identity_pin), key=lambda pin: pin.name))
    raw = replace(manifest, artifacts=artifacts).to_json()
    if len(raw) > 65536:
        raise ServiceRefusal("version_tuple_digest_mismatch")
    digest = hashlib.sha256(raw).hexdigest()
    commands = _commands(flags, digest)
    if options.command == "stage":
        payloads.update({MANIFEST: raw, LAUNCHER: launch_bytes, PROFILE_IDENTITIES: identities})
        _stage(directory, payloads, commands, options)
    return {
        "stage_dir": options.stage_dir,
        **({"provider_route": service} if service else {}),
        "launcher_profile": a2a._decode(launch_bytes),
        "version_tuple": json.loads(raw),
        "trusted_version_tuple_sha256": digest,
        "slice": launcher.WORKBAY_SLICE,
        "service_uids": {launcher.LAUNCHER_SERVICE: launcher.LAUNCHER_UID} if official_binary else UNITS,
        "slot_count": launcher.SLOT_COUNT,
        "live_files": files,
        "install_commands": commands,
        "shell_commands": {mode: shlex.join(argv) for mode, argv in commands.items()},
    }


def main(argv: list[str] | None = None) -> int:
    try:
        options = _arguments(argv)
    except ServiceRefusal as exc:
        print(json.dumps({"ok": False, "error": str(exc)}))
        return 2
    try:
        result = _run(options)
    except (launcher.Phase0Refusal, egress.GatewayRefusal) as exc:
        error = str(exc)
    except FileExistsError:
        error = "staged_file_exists"
    except subprocess.SubprocessError:
        error = "installer_render_failed"
    except OSError:
        error = "provisioning_io_error"
    except (KeyError, TypeError, ValueError, RecursionError, UnsupportedAlgorithm):
        error = "invalid_provisioning_data"
    else:
        print(json.dumps({"ok": True, **result}, sort_keys=True))
        return 0
    print(json.dumps({"ok": False, "error": error}))
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
