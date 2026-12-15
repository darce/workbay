#!/usr/bin/env python3
"""Qualify Variant B in workbay.slice under ADR-010 Decision D3.

The gate config supplies astra-reviewer and lint entries with backend,
credential, profile, snapshot, inputs and api_key_file. Each profile pins
an HTTPS endpoint and the response fields that prove model, effort and
verdict. Each snapshot binds the base, review tree, route profile and frozen
matrix tuple. Optional usage_path and request_id_header identify the provider
token count and request ID. The key files must belong to the operator.

The private operations config names an isolated systemd launcher service,
its installed and upgrade manifests, the pinned upgrade digest and WorkBay
identity, and an independent SSH host memory probe. Its prepare_helper consumes JSON with the frozen tuple, fresh
checkouts, writer scopes and fixed turn. It returns one authenticated
endpoint, bearer and attempt cgroup per checkout, in slot order. The service
must run that turn in the supplied checkout and leave it live long enough
to observe sandbox readiness. The detached_argv supplies the previous
remote_agent.sh build transport for a disposable repo. For a graduation soak,
the private bearer provider echoes the promotion, tuple, cohort, and lease
binding and returns a scoped turn. The deployed launcher builds its service
with deployed_canary_service and the operator supplies its trusted public keys.
"""

from __future__ import annotations

import argparse
import http.client
import json
import os
import re
import shlex
import socket
import subprocess
import time
from collections.abc import Callable, Sequence
from concurrent.futures import ThreadPoolExecutor
from dataclasses import asdict, replace
from pathlib import Path
from tempfile import NamedTemporaryFile, TemporaryDirectory
from threading import Barrier, BrokenBarrierError, Timer
from typing import Any
from urllib.parse import urlsplit
from uuid import uuid4

from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from workbay_orchestrator_mcp.orchestration import a2a_adversarial_matrix as matrix
from workbay_orchestrator_mcp.orchestration import a2a_backend_adapter as a2a
from workbay_orchestrator_mcp.orchestration import a2a_egress_gateway as egress
from workbay_orchestrator_mcp.orchestration import a2a_p1_canary_deploy as canary
from workbay_orchestrator_mcp.orchestration import a2a_p1_live_driver as live
from workbay_orchestrator_mcp.orchestration import a2a_phase0_benchmark as bench
from workbay_orchestrator_mcp.orchestration import a2a_phase0_launcher as launcher
from workbay_orchestrator_mcp.orchestration.adapters import remote_job_runner
from workbay_orchestrator_mcp.orchestration.lane_lifecycle_contracts import RemoteJobIdentity

_PATH_FIELDS = ("input_fields", "effort_path", "reported_model_path", "reported_effort_path", "verdict_path")


class QualificationInputError(ValueError):
    """The operator's inputs cannot qualify a deployment."""


def _emit(value: dict[str, Any]) -> None:
    print(canary._canonical(value).decode("utf-8"), flush=True)


class _Parser(argparse.ArgumentParser):
    def error(self, message: str) -> None:
        _emit({"ok": False, "error": "invalid_arguments", "reason": message})
        self.exit(2)


def _private_bytes(path: Path) -> bytes | None:
    opened = canary._read_private(path, "secret_file_not_private")
    return opened[0] if opened is not None else None


def _required_private(path: Path) -> bytes:
    data = _private_bytes(path)
    if data is None:
        raise QualificationInputError("required_private_input_unavailable", path.name)
    return data


def _remaining(deadline: float) -> float:
    left = deadline - time.monotonic()
    if left <= 0:
        raise live.QualificationRefusal("qualification_operation_deadline_exceeded")
    return left


def _command(argv: Sequence[str], deadline: float, *, data: bytes | None = None) -> bytes:
    try:
        return subprocess.run(  # noqa: S603 - fixed system binaries or a verified operator helper
            argv, input=data if data is not None else b"", capture_output=True, timeout=_remaining(deadline),
            env={"PATH": "/usr/bin:/bin", "LC_ALL": "C"}, cwd="/", check=True,
        ).stdout
    except (subprocess.SubprocessError, OSError) as exc:
        # Helper diagnostics may carry scoped bearer material.
        raise live.QualificationRefusal("operational_command_unavailable", Path(argv[0]).name) from exc


def _helper(path: Path, request: dict[str, Any], deadline: float) -> dict[str, Any]:
    data = _command((str(path),), deadline, data=canary._canonical(request))
    if len(data) > canary._MAX_FILE_BYTES:
        raise live.QualificationRefusal("launcher_helper_response_exceeds_its_limit")
    value = json.loads(data)
    if not isinstance(value, dict):
        raise live.QualificationRefusal("launcher_helper_must_return_an_object")
    return value


def _memory_reading(machine: str, meminfo: dict[str, str], peak: int, source: str, oom: int) -> live.MemoryReading:
    return live.MemoryReading(
        machine, live._kib(meminfo, "MemAvailable:"), peak, source,
        live._kib(meminfo, "SwapTotal:") - live._kib(meminfo, "SwapFree:"), oom,
    )


class SystemdOperations:
    """Measure the installed launcher on the VM and the coordinator host over SSH."""

    def __init__(self, config: dict[str, Any], *, expected_workbay_commit: str, expected_workbay_version: str) -> None:
        self.service = config["launcher_service"]
        host_service = config["host_service"]
        if not re.fullmatch(r"workbay-a2a-[a-z0-9-]+\.service", self.service):
            raise QualificationInputError("expected_an_isolated_workbay_a2a_launcher_service")
        if not re.fullmatch(r"[A-Za-z0-9_.@-]+\.(?:service|slice)", host_service) or host_service.startswith("-"):
            raise QualificationInputError("invalid_host_memory_service")
        host = config["host_ssh"]
        if not re.fullmatch(r"(?:[A-Za-z0-9_.-]+@)?[A-Za-z0-9][A-Za-z0-9.-]*", host):
            raise QualificationInputError("invalid_independent_memory_host_ssh_destination")
        known_hosts = launcher._readable_file(config["host_known_hosts"])
        self.host = (
            "/usr/bin/ssh", "-F", "/dev/null", "-oBatchMode=yes", "-oStrictHostKeyChecking=yes",
            "-oGlobalKnownHostsFile=/dev/null",
            f"-oUserKnownHostsFile={known_hosts}", "--", host,
            "/bin/cat /etc/machine-id /proc/meminfo /proc/vmstat && "
            + shlex.join(("/usr/bin/systemctl", "show", "--property=MemoryPeak", "--", host_service)),
        )
        self.installed_manifest = Path(config["installed_manifest"])
        self.expected_workbay_commit = expected_workbay_commit
        self.expected_workbay_version = expected_workbay_version
        self.upgrade_manifest = Path(config["upgrade_manifest"])
        self.upgrade_sha256 = config["upgrade_sha256"]
        self.upgrade_workbay_commit = config["upgrade_workbay_commit"]
        self.upgrade_workbay_version = config["upgrade_workbay_version"]
        self.pin_endpoint = config["pin_endpoint"]
        self.prepare = launcher._readable_file(config["prepare_helper"], executable=True)
        argv = config["detached_argv"]
        if not isinstance(argv, list) or len(argv) < 2 or argv[1] != "build" or any(not isinstance(v, str) for v in argv):
            raise QualificationInputError("detached_argv_must_name_the_previous_transport_and_its_build_arguments")
        transport = launcher._readable_file(argv[0], executable=True)
        self.detached_argv = [str(transport), *argv[1:]]
        self.workload_root = launcher._mount_source(config["workload_root"])
        launcher._require_protected(self.workload_root.stat())
        if not self.workload_root.is_dir() or any(self.workload_root.is_relative_to(path) for path in launcher._PRIVATE_TMP):
            raise QualificationInputError("launcher_workloads_require_a_shared_protected_directory_outside_private_tmp")

    def memory(self, deadline: float) -> tuple[live.MemoryReading, live.MemoryReading]:
        machine, *lines = _command(self.host, deadline).decode("ascii").splitlines()
        source = dict(line.split(maxsplit=1) for line in lines if " " in line)
        peak_lines = [line.removeprefix("MemoryPeak=") for line in lines if line.startswith("MemoryPeak=")]
        if len(peak_lines) != 1 or not peak_lines[0].isdigit():
            raise live.QualificationRefusal("independent_host_memorypeak_is_unavailable")
        host = _memory_reading(machine, source, int(peak_lines[0]), "MemoryPeak", int(source["oom_kill"]))
        swap, oom = live.read_swap_and_oom()
        vm = live.MemoryReading(
            Path("/etc/machine-id").read_text(encoding="ascii").strip(), live.read_mem_available_bytes(),
            live.read_cgroup_memory_peak_bytes(), "memory.peak", swap, oom,
        )
        return host, vm

    def _systemctl(self, deadline: float, *args: str) -> dict[str, str]:
        output = _command(("/usr/bin/systemctl", "--no-ask-password", *args, "--", self.service), deadline)
        return dict(line.split("=", 1) for line in output.decode("ascii").splitlines() if "=" in line)

    def _unit(self, deadline: float) -> dict[str, str]:
        return self._systemctl(deadline, "show", "-p", "ActiveState,MainPID,InvocationID,ControlGroup")

    def _stop(self, deadline: float) -> None:
        self._systemctl(deadline, "stop")
        unit = self._unit(deadline)
        if unit.get("ActiveState") != "inactive" or unit.get("MainPID") != "0":
            raise live.QualificationRefusal("launcher_service_could_not_be_verified_stopped")

    def _start(self, deadline: float) -> tuple[str, Path]:
        self._systemctl(deadline, "start")
        unit = self._unit(deadline)
        cgroup = Path(unit.get("ControlGroup", ""))
        invocation = unit.get("InvocationID", "")
        if (
            unit.get("ActiveState") != "active" or int(unit.get("MainPID", "0")) <= 0
            or cgroup != Path("/") / launcher.WORKBAY_SLICE / self.service
            or not canary._LEASE_ID.fullmatch(invocation) or invocation == "0" * 32
        ):
            raise live.QualificationRefusal("launcher_service_invocation_and_slice_are_unverifiable")
        return invocation, Path("/sys/fs/cgroup") / cgroup.relative_to("/")

    @staticmethod
    def _installed(path: Path) -> launcher.VersionTupleManifest:
        launcher._absolute_realpath(path)
        return launcher.VersionTupleManifest.from_json(_required_private(path).removesuffix(b"\n"))

    @staticmethod
    def _sandbox_ready(cgroup: Path, checkout: Path, slot: int, deadline: float) -> None:
        expected_uid = str(launcher.slot_uids(slot).writer_uid)
        coordinator_namespaces = tuple(os.readlink(f"/proc/self/ns/{name}") for name in ("mnt", "net"))
        checkout_stat = checkout.stat()
        while _remaining(deadline):
            for pid in (cgroup / "cgroup.procs").read_text(encoding="ascii").split():
                proc = Path("/proc") / str(int(pid))
                try:
                    info = dict(line.split(maxsplit=1) for line in (proc / "status").read_text().splitlines()
                                if line.startswith(("Uid:", "Gid:")))
                    namespaces = tuple(os.readlink(proc / "ns" / name) for name in ("mnt", "net"))
                    if (
                        info["Uid:"].split()[1] == info["Gid:"].split()[1] == expected_uid
                        and all(child != parent for child, parent in zip(namespaces, coordinator_namespaces, strict=True))
                        and os.path.samestat(checkout_stat, (proc / "root/workspace").stat())
                    ):
                        return
                except (FileNotFoundError, ProcessLookupError, PermissionError):
                    continue
            time.sleep(min(0.02, _remaining(deadline)))

    def run_workload(
        self, pin: a2a.A2APeerPin, width: int, deadline: float, on_ready: Callable[[], None],
    ) -> live.WorkloadObservation:
        manifest = self._installed(self.installed_manifest)
        if manifest.sha256 != pin.version_tuple_sha256:
            raise live.QualificationRefusal("installed_launcher_pin_differs_from_the_benchmark_tuple")
        self._stop(deadline)
        with TemporaryDirectory(prefix="qualification-", dir=self.workload_root) as directory:
            root = Path(directory)
            hooks = root / "disabled-hooks"
            hooks.mkdir()
            git = matrix._Git(Path(next(item.realpath for item in manifest.executables if item.name == "git")), hooks)
            base = root / "base"
            git.init(base)
            checkouts = [root / f"lane-{slot}" for slot in range(width)]
            scopes = [live.new_writer_scope(uuid4().hex, timeout_seconds=_remaining(deadline)) for _ in checkouts]
            intent = {
                "operation": "prepare_benchmark", "version_tuple_sha256": manifest.sha256, "turn": asdict(live._TURN),
                "lanes": [{"checkout": str(path), "scope": asdict(scope)} for path, scope in zip(checkouts, scopes, strict=True)],
                "disabled_hooks": str(hooks),
            }
            start = time.monotonic_ns()
            canary._replace_private_json(root / "intent.json", intent)
            try:
                invocation, service_cgroup = self._start(deadline)
                for path in checkouts:
                    git.clone(base, path)
                    launcher.validate_standalone_clone(path, git=git.executable, disabled_hooks=hooks)
                admitted = _helper(self.prepare, intent, deadline)["lanes"]
                if len(admitted) != width or len({lane["cgroup"] for lane in admitted}) != width:
                    raise live.QualificationRefusal("launcher_did_not_prepare_independent_lane_cgroups")
                ready = Barrier(width, action=on_ready, timeout=_remaining(deadline))

                def run_lane(slot: int) -> live.SandboxObservation:
                    lane, scope, checkout = admitted[slot], scopes[slot], checkouts[slot]
                    leaf = launcher._absolute_realpath(lane["cgroup"])
                    if leaf == service_cgroup or not leaf.is_relative_to(service_cgroup):
                        raise live.QualificationRefusal("sandbox_cgroup_is_outside_the_measured_launcher_service")
                    checkout_id = canary._sha256((str(checkout), matrix._identity(checkout), git.oid(checkout)))
                    client = a2a.A2AClient(lane["endpoint"], pin=pin, timeout=_remaining(deadline))
                    live._discover_execution_peer(client, deadline)
                    milestone = 0

                    def observe(task: a2a.A2ATask) -> None:
                        nonlocal milestone
                        if task.state not in a2a._ACTIVE:
                            raise live.QualificationRefusal("sandbox_exited_before_its_readiness_could_be_observed")
                        self._sandbox_ready(leaf, checkout, slot, deadline)
                        milestone = live._elapsed_ms(start)
                        ready.wait(timeout=_remaining(deadline))
                        if "populated 1" not in (leaf / "cgroup.events").read_text(encoding="ascii").splitlines():
                            raise live.QualificationRefusal("sandbox_was_not_live_at_the_measured_width")

                    try:
                        completion = live._verified_turn(client, scope, lane["bearer"], live._TURN, deadline, on_submit=observe)
                    except BaseException:
                        ready.abort()
                        raise
                    return live.SandboxObservation(
                        scope.job_id, checkout_id, milestone, live._elapsed_ms(start),
                        canary._sha256(completion.terminal.to_wire()),
                    )

                with ThreadPoolExecutor(max_workers=width) as pool:
                    lanes = tuple(pool.map(run_lane, range(width)))
                return live.WorkloadObservation(invocation, pin.version_tuple_sha256, lanes)
            except BrokenBarrierError as exc:
                raise live.QualificationRefusal("sandbox_readiness_was_unavailable_at_the_requested_width") from exc
            finally:
                self._stop(time.monotonic() + 10)

    def drill_pin(self, pin: a2a.A2APeerPin, timeout: float) -> live.InstalledPinDrill:
        before = self._installed(self.installed_manifest)
        upgraded = self._installed(self.upgrade_manifest)
        matrix.verify_live_variant_b_tuple(
            before, trusted_sha256=pin.version_tuple_sha256,
            expected_workbay_commit=self.expected_workbay_commit, expected_workbay_version=self.expected_workbay_version,
        )
        matrix.verify_live_variant_b_tuple(
            upgraded, trusted_sha256=self.upgrade_sha256,
            expected_workbay_commit=self.upgrade_workbay_commit, expected_workbay_version=self.upgrade_workbay_version,
        )
        before_bytes = {item.name: item.sha256 for item in (*before.executables, *before.artifacts)}
        upgrade_bytes = {item.name: item.sha256 for item in (*upgraded.executables, *upgraded.artifacts)}
        if (before.runtime.sha256, before_bytes) == (upgraded.runtime.sha256, upgrade_bytes):
            raise live.QualificationRefusal("installed_pin_upgrade_must_change_a_measured_runtime_or_artifact")

        def apply(manifest: launcher.VersionTupleManifest) -> bench.PinChange:
            start = time.monotonic()
            deadline = start + timeout
            self._stop(deadline)
            canary._replace_private_json(self.installed_manifest, json.loads(manifest.to_json()))
            self._start(deadline)
            observed = self._installed(self.installed_manifest).sha256
            if observed != manifest.sha256:
                raise live.QualificationRefusal("installed_pin_readback_differs_from_the_selected_release")
            client = a2a.A2AClient(
                self.pin_endpoint, pin=replace(pin, version_tuple_sha256=observed), timeout=_remaining(deadline),
            )
            live._discover_execution_peer(client, deadline)
            return bench.PinChange(
                int((time.monotonic() - start + 59) // 60),
                ("stop launcher", "install pinned manifest", "start launcher", "verify deployed tuple"), observed,
            )

        before_deadline = time.monotonic() + timeout
        self._start(before_deadline)
        live._discover_execution_peer(a2a.A2AClient(self.pin_endpoint, pin=pin), before_deadline)
        try:
            upgrade = apply(upgraded)
        finally:
            revert = apply(before)
        return live.InstalledPinDrill(before.sha256, bench.MaintenanceEvidence(
            (self.service, launcher.WORKBAY_SLICE), (a2a.A2A_REMOTE_ROUTE,),
            (self.installed_manifest.name, canary.CANARY_TOGGLE_FILE), ("bubblewrap", "Git", "A2A SDK"),
            upgrade, revert, (),
        ))

    def detached_ssh(self, root: Path, deadline: float) -> str:
        identity = RemoteJobIdentity("a2a-qualification", "detached-rollback", uuid4().hex, 1)
        result_path = root / "detached-result.json"
        collected = remote_job_runner.run_detached(
            [*self.detached_argv, "--result-out", str(result_path)], cwd=str(root / "repo"),
            env={**os.environ, **identity.to_env()}, timeout=_remaining(deadline),
        )
        if collected.returncode or not result_path.is_file():
            raise live.QualificationRefusal("detached_ssh_did_not_return_a_collected_result")
        result = canary._load_json_file(result_path)
        if not isinstance(result, dict) or not result:
            raise live.QualificationRefusal("detached_ssh_returned_an_empty_or_invalid_result")
        return canary._sha256({"job_id": identity.job_id, "result": result})


def _key(path: Path, generate: bool) -> Ed25519PrivateKey:
    existing = _private_bytes(path)
    if generate or existing is None:
        key = Ed25519PrivateKey.generate()
        with NamedTemporaryFile(dir=path.parent, delete=False) as stream:
            temporary = Path(stream.name)
            try:
                stream.write(key.private_bytes_raw())
                stream.flush()
                os.fsync(stream.fileno())
                os.link(temporary, path)
            finally:
                temporary.unlink()
        canary._fsync_directory(path.parent)
        return key
    if len(existing) == 32:
        return Ed25519PrivateKey.from_private_bytes(existing)
    if existing.startswith(b"-----BEGIN"):
        try:
            private = serialization.load_pem_private_key(existing, password=None)
        except (ValueError, TypeError):
            raise QualificationInputError("invalid_ed25519_pem") from None
        if isinstance(private, Ed25519PrivateKey):
            return private
        raise QualificationInputError("expected_ed25519_private_key")
    try:
        return Ed25519PrivateKey.from_private_bytes(bytes.fromhex(existing.decode("ascii")))
    except (ValueError, UnicodeError):
        raise QualificationInputError("invalid_ed25519_raw_or_hex") from None


def _require_slice() -> None:
    if not launcher._in_workbay_slice(launcher.LauncherIdentity.current().cgroup):
        raise QualificationInputError("outside_workbay_slice")
    limit = int((live.WORKBAY_SLICE / "memory.max").read_text(encoding="ascii"))
    if not 0 < limit <= bench.WORKBAY_SLICE_MEMORY_MAX_BYTES:
        raise QualificationInputError("invalid_workbay_slice_memory_max")


def _https_transport(
    key_file: Path, request_id_header: str
) -> Callable[[egress.UpstreamRequest], egress.UpstreamReply]:
    def send(request: egress.UpstreamRequest) -> egress.UpstreamReply:
        deadline = time.monotonic() + request.timeout_seconds
        key = _private_bytes(key_file)
        token = key.strip().decode("ascii") if key is not None else ""
        if not token or any(not 33 <= ord(char) <= 126 for char in token):
            raise QualificationInputError("provider_api_key_unavailable")
        endpoint = urlsplit(request.endpoint)
        connection = http.client.HTTPSConnection(endpoint.hostname, endpoint.port, timeout=_remaining(deadline))
        try:
            connection.request(
                "POST",
                endpoint.path or "/",
                body=request.body,
                headers={"Authorization": f"Bearer {token}", "Content-Type": "application/json"},
            )
            connected = connection.sock
            if connected is None:
                raise QualificationInputError("provider_gate_socket_unavailable")

            def expire() -> None:
                try:
                    connected.shutdown(socket.SHUT_RDWR)
                except OSError:
                    return  # The response or its connection has already closed.

            connected.settimeout(_remaining(deadline))
            watchdog = Timer(_remaining(deadline), expire)
            watchdog.daemon = True
            watchdog.start()
            try:
                with connection.getresponse() as response:
                    ids = response.headers.get_all(request_id_header, ())
                    if response.status != 200 or len(ids) != 1:
                        raise QualificationInputError("provider_gate_response_refused")
                    payload = bytearray()
                    while len(payload) <= request.max_response_bytes:
                        connected.settimeout(_remaining(deadline))
                        chunk = response.read1(min(65536, request.max_response_bytes + 1 - len(payload)))
                        if not chunk:
                            break
                        payload.extend(chunk)
                    _remaining(deadline)
                    return egress.UpstreamReply(ids[0], bytes(payload))
            finally:
                watchdog.cancel()
        finally:
            connection.close()

    return send


def _read_gates(path: Path) -> dict[str, live.LiveGateRequest]:
    gates = canary._load_json_file(path)
    if not isinstance(gates, dict) or set(gates) != {"astra-reviewer", "lint"}:
        raise QualificationInputError("gate_config_requires_astra_and_lint")
    requests = {}
    for role, config in gates.items():
        backend, credential = config["backend"], config["credential"]
        a2a.check_egress_credential_route(
            a2a.EgressCredentialRoute(backend, credential, a2a.A2A_EGRESS_GATEWAY_TRANSPORT)
        )
        fields = dict(config["profile"])
        for field in _PATH_FIELDS:
            if fields.get(field) is not None:
                if type(fields[field]) is not list:
                    raise QualificationInputError("gate_profile_path_must_be_an_array")
                fields[field] = tuple(fields[field])
        requests[role] = live.LiveGateRequest(
            backend,
            credential,
            egress.GateSnapshot(**config["snapshot"]),
            egress.RouteProfile(**fields),
            config["inputs"],
            _https_transport(Path(config["api_key_file"]), config.get("request_id_header", "x-request-id")),
            tuple(config.get("usage_path", ("usage", "total_tokens"))),
        )
    return requests


def _budgets(path: Path | None, drain: int) -> bench.BenchmarkBudgets:
    if path is not None:
        return bench.BenchmarkBudgets(**canary._load_json_file(path))
    return bench.BenchmarkBudgets(
        local_headroom_bytes=512 * 1024**2,
        vm_headroom_bytes=1024**3,
        vm_cgroup_limit_bytes=bench.WORKBAY_SLICE_MEMORY_MAX_BYTES,
        p95_launch_ms=5_000,
        run_timeout_ms=15_000,
        drain_fence_ms=drain * 1000,
        safe_admission_ms=drain * 1000,
        memory_tolerance_bytes=0,
        timing_tolerance_ms=0,
    )


def _policy(path: Path | None) -> canary.CanaryCohortPolicy:
    if path is not None:
        return canary._load_policy(path)
    dispatch = live.DEFAULT_DISPATCH
    return canary.CanaryCohortPolicy(
        enabled=True,
        backends=frozenset({dispatch.backend}),
        models=frozenset({dispatch.model}),
        lane_kinds=frozenset({dispatch.lane_kind}),
    )


def _arguments(argv: Sequence[str] | None) -> argparse.Namespace:
    parser = _Parser(description=__doc__)
    parser.add_argument("--matrix-report", type=Path, required=True)
    parser.add_argument("--version-tuple-sha256", required=True, help="frozen digest from trusted release provenance")
    parser.add_argument("--expected-workbay-commit", required=True, help="WorkBay commit from trusted release provenance")
    parser.add_argument("--expected-workbay-version", required=True, help="WorkBay version from trusted release provenance")
    parser.add_argument("--ledger-dir", type=Path, required=True, help="private mode-0700 canary directory")
    parser.add_argument("--out-dir", type=Path, required=True)
    parser.add_argument("--key-file", type=Path, help="mode-0600 key, defaults to OUT_DIR/release-owner.ed25519")
    parser.add_argument("--generate-key", action="store_true", help="create a new key at an unused path")
    parser.add_argument("--key-id", default="release-owner")
    parser.add_argument("--runs", type=int, default=30)
    parser.add_argument("--release-owner", required=True)
    parser.add_argument("--canary-owner", required=True)
    parser.add_argument("--drain-deadline-seconds", type=int, default=900)
    parser.add_argument("--rollback-trigger", required=True)
    parser.add_argument("--soak-runs", type=int, default=0)
    parser.add_argument("--server-id", default="workbay-a2a-launcher")
    parser.add_argument("--endpoint", help="deployed tuple-bound A2A endpoint for soak")
    parser.add_argument("--bearer-provider", type=Path, help="trusted per-lease admission executable for soak")
    parser.add_argument("--launcher-trusted-keys", type=Path, help="trusted deployed launcher Ed25519 public keys for soak")
    parser.add_argument("--operations-config", type=Path, required=True, help="private installed launcher and host config")
    parser.add_argument("--gate-config", type=Path, required=True, help="pinned API-key provider inputs for both gates")
    parser.add_argument("--budgets-file", type=Path, help="JSON release-owner benchmark budgets")
    parser.add_argument(
        "--cohort-policy", type=Path, help="JSON cohort policy, defaults to one codex-remote grunt slot"
    )
    options = parser.parse_args(argv)
    if options.runs < 30 or options.soak_runs < 0 or 0 < options.soak_runs < 5:
        parser.error("use at least 30 benchmark runs and either zero or at least five soak runs")
    if not 0 < options.drain_deadline_seconds <= canary.MAX_DRAIN_DEADLINE_SECONDS:
        parser.error("drain deadline must be positive and at most 24 hours")
    return options


def _qualification_inputs(
    options: argparse.Namespace,
) -> tuple[dict[str, Any], Path, canary.CanaryCohortPolicy, bench.BenchmarkBudgets]:
    matrix_report = canary._load_json_file(options.matrix_report)
    if not isinstance(matrix_report, dict):
        raise QualificationInputError("matrix_report_must_be_an_object")
    _require_slice()
    budgets = _budgets(options.budgets_file, options.drain_deadline_seconds)
    if budgets.drain_fence_ms > options.drain_deadline_seconds * 1000:
        raise QualificationInputError("drain_budget_exceeds_sign_off")
    out = options.out_dir.absolute()
    if out != out.resolve():
        raise QualificationInputError("output_path_must_be_canonical")
    if out.is_relative_to(options.ledger_dir.resolve()):
        raise QualificationInputError("output_inside_canary_ledger")
    return matrix_report, out, _policy(options.cohort_policy), budgets


def _soak_bearer_factory(path: Path, endpoint: str, pin: a2a.A2APeerPin, dispatch: canary.CanaryDispatch) -> live.BearerFactory:
    executable = launcher._readable_file(path, executable=True)

    def admit(lease: a2a.CanarySlotLease, promotion: canary.PromotionIdentity, deadline: float) -> live.LiveAdmission:
        binding = {"lease_id": lease.lease_id, "endpoint": endpoint, **promotion.execution_binding()}
        admission = _helper(
            executable, {"operation": "prepare_soak", "dispatch": asdict(dispatch), "pin": asdict(pin), **binding},
            deadline,
        )
        if type(admission.get("promotion_generation")) is not int or any(
            admission.get(key) != value for key, value in binding.items()
        ):
            raise QualificationInputError("soak_bearer_provider_returned_a_mismatched_lease_or_tuple")
        try:
            return live.LiveAdmission(
                egress.AttemptScope(**admission["scope"]), admission["bearer"], a2a.TurnInput(**admission["turn"]),
            )
        except (KeyError, TypeError, ValueError) as exc:
            raise QualificationInputError("soak_bearer_provider_returned_an_invalid_scoped_turn") from exc

    return admit


def main(argv: Sequence[str] | None = None) -> int:
    options = _arguments(argv)
    if options.soak_runs:
        if not options.endpoint or options.bearer_provider is None:
            _emit({"ok": False, "eligible": False, "error": "deployed_soak_endpoint_and_bearer_required"})
            return 1
        if options.launcher_trusted_keys is None:
            _emit({"ok": False, "eligible": False, "error": "deployed_launcher_trusted_keys_required"})
            return 1
    controller = None
    promotion = None
    promotion_id = uuid4().hex
    try:
        matrix_report, out, policy, budgets = _qualification_inputs(options)
        pin = a2a.A2APeerPin(options.server_id, options.version_tuple_sha256)
        if options.endpoint is not None:
            # The soak discovers the listener after its provider prepares the scoped peer.
            a2a.A2AClient(options.endpoint, pin=pin)
        live._private_ledger(out)
        key = _key(options.key_file or out / "release-owner.ed25519", options.generate_key)
        live._private_ledger(options.ledger_dir)
        launcher_keys = canary.load_trusted_keys(options.launcher_trusted_keys) if options.soak_runs else None
        controller = canary.CanaryController(options.ledger_dir, policy, launcher_public_keys=launcher_keys)
        provider = None
        if options.soak_runs:
            dispatch = canary.CanaryDispatch(
                min(policy.backends), a2a.API_KEY_CREDENTIAL, min(policy.models), min(policy.lane_kinds),
            )
            provider = _soak_bearer_factory(options.bearer_provider, options.endpoint, pin, dispatch)
        with TemporaryDirectory(prefix="workbay-phase0-") as scratch:
            config = json.loads(_required_private(options.operations_config))
            driver = live.VariantBLiveDriver(
                matrix_report=matrix_report,
                scratch_root=Path(scratch).resolve(),
                signer_key=key,
                key_id=options.key_id,
                server_id=options.server_id,
                trusted_tuple_sha256=options.version_tuple_sha256,
                expected_workbay_commit=options.expected_workbay_commit,
                expected_workbay_version=options.expected_workbay_version,
                operations=SystemdOperations(
                    config, expected_workbay_commit=options.expected_workbay_commit,
                    expected_workbay_version=options.expected_workbay_version,
                ),
                gate_requests=_read_gates(options.gate_config),
            )
            report = live.run_phase0_to_p1_cutover(
                driver,
                ledger_dir=options.ledger_dir,
                policy=policy,
                budgets=budgets,
                runs=options.runs,
                release_owner=options.release_owner,
                canary_owner=options.canary_owner,
                drain_deadline_seconds=options.drain_deadline_seconds,
                rollback_trigger=options.rollback_trigger,
                evidence_root=out,
                promotion_id=promotion_id,
            )
            if report["ok"]:
                promotion = canary.PromotionIdentity(**report["promotion_identity"])
        if not report["ok"]:
            _emit({"ok": False, "error": "qualification_refused", "failures": report["promotion_check"]["failures"]})
            return 1
        if options.soak_runs:
            if promotion is None:
                raise QualificationInputError("qualification_promotion_identity_missing")
            soak = live.run_bounded_canary_soak(
                controller,
                endpoint=options.endpoint,
                pin=pin,
                bearer_factory=provider,
                runs=options.soak_runs,
                dispatch=dispatch,
                expected_promotion=promotion,
            )
            verdict = soak["graduation_verdict"]
            canary._replace_private_json(out / f"{promotion_id}.graduation.json", verdict)
            if not verdict["eligible"]:
                live.rollback_qualification_promotion(controller.ledger, promotion, "qualification soak refused")
                _emit({"ok": False, "eligible": False, "error": "graduation_refused", "failures": verdict["reasons"]})
                return 1
    except (OSError, ValueError, TypeError, LookupError, RuntimeError, KeyboardInterrupt, http.client.HTTPException) as exc:
        failure = {"ok": False, "error": type(exc).__name__, "reason": str(exc)}
        if controller is not None and promotion is not None:
            try:
                live.rollback_qualification_promotion(controller.ledger, promotion, "qualification output or soak failed")
            except (OSError, ValueError) as rollback:
                failure["rollback_error"] = type(rollback).__name__
        _emit(failure)
        return 1
    _emit({"ok": True, "version_tuple_sha256": pin.version_tuple_sha256, "evidence_bundle": report["evidence_bundle"]})
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
