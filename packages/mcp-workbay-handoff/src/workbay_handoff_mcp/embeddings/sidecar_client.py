"""Deadline-bounded client for the resident embedding sidecar."""

from __future__ import annotations

import base64
import json
import math
import os
import re
import secrets
import socket
import subprocess
import sys
import threading
import time
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path

import numpy as np

from workbay_handoff_mcp.embeddings.model_pin import EMBEDDING_DIM, MODEL_ID
from workbay_handoff_mcp.embeddings.provider import resolve_max_attention_bytes
from workbay_handoff_mcp.embeddings.sidecar import (
    _MAX_FRAME_BYTES,
    ENV_SIDECAR_SCOPE,
    MAX_LOAD_TIMEOUT_SECONDS,
    PROTOCOL_VERSION,
    SidecarStartupError,
    _artifact_pins,
    _configured_provider,
    _control_directory,
    _model_revision,
    _onnx_revision,
    _PeerUntrusted,
    _read_frame,
    _unversioned_model_revision,
    _verify_peer_uid,
    _write_frame,
    resolve_load_timeout_seconds,
    resolve_sidecar_scope,
    resolve_socket_path,
    resolve_state_dir,
)
from workbay_handoff_mcp.embeddings.worker_supervisor import (
    BOOT_MARKER_ENV,
    HEALTH_FILENAME,
    LOCK_BUSY_EXIT_STATUS,
    LOCK_FILENAME,
    TERMINATION_GRACE_SECONDS,
    LockBusy,
    boot_id,
    lock_available,
    open_control_file,
    read_handoff,
    read_health,
    reserve_handoff,
    valid_nonce,
    valid_revision,
)

_REASON_RE = re.compile(r"^[a-z][a-z0-9_]{0,127}$")
_TRANSPORT_ABSENCE = ("socket_missing", "connection_refused", "unavailable")
_REPLACEABLE_MISMATCH = ("protocol_mismatch", "revision_mismatch")
_STARTUP_REFUSALS = ("peer_untrusted", "model_mismatch", "dimension_mismatch", "invalid_response")
_STARTUP_POLL_SECONDS = 0.05


@dataclass(frozen=True)
class SidecarUnavailable:
    """Typed, machine-readable result for a sidecar refusal or transport failure."""

    reason: str


def _startup_failure(reason: str) -> SidecarUnavailable:
    return SidecarUnavailable("load_deadline" if reason == "load_timeout" else reason)


class EmbeddingClient:
    """Transport requests to one resident sidecar without abandoned worker threads.

    When supplied, ``env`` is the resolved environment for validating and
    launching the sidecar.
    """

    def __init__(
        self,
        state_dir: str | Path | None = None,
        *,
        model_id: str = MODEL_ID,
        dim: int = EMBEDDING_DIM,
        load_timeout_seconds: float | None = None,
        model_revision: str | None = None,
        scope: str | None = None,
        max_attention_bytes: int | None = None,
        env: Mapping[str, str] | None = None,
    ) -> None:
        if not isinstance(model_id, str) or not model_id:
            raise ValueError("model_id must be a non-empty string")
        if isinstance(dim, bool) or not isinstance(dim, int) or dim <= 0:
            raise ValueError("dim must be a positive integer")
        if load_timeout_seconds is not None and (not math.isfinite(load_timeout_seconds) or load_timeout_seconds <= 0):
            raise ValueError("load_timeout_seconds must be finite and positive")
        self.state_dir = resolve_state_dir(state_dir)
        self.embedding_dir = self.state_dir / "embeddings"
        self._startup_env = None if env is None else dict(env)
        self._scope = resolve_sidecar_scope(scope, env=self._startup_env)
        self._max_attention_bytes = (
            resolve_max_attention_bytes(self._startup_env) if max_attention_bytes is None else max_attention_bytes
        )
        self._replaceable_mismatches = ("protocol_mismatch",) if self._scope == "host" else _REPLACEABLE_MISMATCH
        self._wire_model_id = model_id
        self.dim = dim
        if model_revision is not None and (not isinstance(model_revision, str) or not model_revision):
            raise ValueError("model_revision must be a non-empty string")
        self.model_revision: str | None
        try:
            if self._startup_env is not None and model_id == MODEL_ID:
                configured_revision = _onnx_revision(dim, *_artifact_pins(self._startup_env))
            else:
                configured_revision = _model_revision(model_id, dim)
        except SidecarStartupError:
            self.model_revision = None
        else:
            self.model_revision = configured_revision if model_revision is None else model_revision
        if self._scope == "host" and not valid_revision(self.model_revision):
            self.model_revision = None
        self.socket_path = resolve_socket_path(
            self.embedding_dir, model_id=model_id, model_revision=self.model_revision, dim=dim, scope=self._scope
        )
        self.control_dir = self.socket_path.parent
        self.log_path = self.control_dir / "sidecar.log"
        self.health_path = self.control_dir / HEALTH_FILENAME
        self.lock_path = self.control_dir / LOCK_FILENAME
        # The wire name authenticates the provider. Callers use model_id to
        # key persisted vectors, so only the pinned contract keeps the bare ID.
        self.model_id = model_id
        if self.model_revision is not None and self.model_revision != _unversioned_model_revision(model_id, dim):
            self.model_id = f"{model_id}@{self.model_revision}"
        self.load_timeout_seconds = (
            resolve_load_timeout_seconds(self._startup_env)
            if load_timeout_seconds is None
            else min(float(load_timeout_seconds), MAX_LOAD_TIMEOUT_SECONDS)
        )
        self._startup_lock = threading.Lock()
        self._process: subprocess.Popen[bytes] | None = None
        self._startup_nonce: str | None = None

    def _remaining(self, deadline: float) -> float:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise TimeoutError("deadline")
        return remaining

    def _exchange(self, request: dict[str, object], timeout_seconds: float) -> dict[str, object]:
        if not math.isfinite(timeout_seconds) or timeout_seconds <= 0:
            raise TimeoutError("deadline")
        deadline = time.monotonic() + timeout_seconds
        payload = json.dumps(
            {"protocol_version": PROTOCOL_VERSION, "model_revision": self.model_revision, **request},
            separators=(",", ":"),
        ).encode("utf-8")
        if len(payload) <= 0 or len(payload) > _MAX_FRAME_BYTES:
            raise ValueError("request_too_large")
        with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as connection:
            connection.settimeout(self._remaining(deadline))
            connection.connect(str(self.socket_path))
            _verify_peer_uid(connection)
            connection.settimeout(self._remaining(deadline))
            _write_frame(connection, payload)
            response_payload = _read_frame(connection, deadline=deadline)
        response = json.loads(response_payload)
        if not isinstance(response, dict):
            raise ValueError("invalid_response")
        return response

    def _metadata_error(self, response: dict[str, object]) -> SidecarUnavailable | None:
        model_id = response.get("model_id")
        if not isinstance(model_id, str):
            return SidecarUnavailable("invalid_response")
        if model_id != self._wire_model_id:
            return SidecarUnavailable("model_mismatch")
        dim = response.get("dim")
        if isinstance(dim, bool) or not isinstance(dim, int):
            return SidecarUnavailable("invalid_response")
        if dim != self.dim:
            return SidecarUnavailable("dimension_mismatch")
        revision_matches = response.get("model_revision") == self.model_revision
        if self._scope == "host" and not revision_matches:
            return SidecarUnavailable("revision_mismatch")
        version = response.get("protocol_version")
        if type(version) is not int or version != PROTOCOL_VERSION:
            return SidecarUnavailable("protocol_mismatch")
        if not revision_matches:
            return SidecarUnavailable("revision_mismatch")
        return None

    def _attempt(
        self, request: dict[str, object], timeout_seconds: float
    ) -> tuple[dict[str, object] | None, SidecarUnavailable | None]:
        if self.model_revision is None:
            return None, SidecarUnavailable("invalid_artifact_pin")
        try:
            response = self._exchange(request, timeout_seconds)
        except _PeerUntrusted:
            return None, SidecarUnavailable("peer_untrusted")
        except (socket.timeout, TimeoutError):
            return None, SidecarUnavailable("deadline")
        except FileNotFoundError:
            return None, SidecarUnavailable("socket_missing")
        except ConnectionRefusedError:
            return None, SidecarUnavailable("connection_refused")
        except OSError:
            return None, SidecarUnavailable("unavailable")
        except (ValueError, json.JSONDecodeError):
            return None, SidecarUnavailable("invalid_response")
        metadata_error = self._metadata_error(response)
        if metadata_error is not None:
            return None, metadata_error
        if response.get("ok") is not True:
            reason = response.get("reason")
            if isinstance(reason, str) and _REASON_RE.fullmatch(reason) is not None:
                return None, SidecarUnavailable(reason)
            return None, SidecarUnavailable("request_refused")
        return response, None

    def _launch(self, dir_fd: int, env: dict[str, str], revision: str, nonce: str) -> SidecarUnavailable | None:
        command = [
            sys.executable,
            "-m",
            "workbay_handoff_mcp.embeddings.sidecar",
            "--load-timeout-seconds",
            str(self.load_timeout_seconds),
            "--startup-nonce",
            nonce,
            "--startup-revision",
            revision,
            "--state-dir",
            str(self.state_dir),
        ]
        try:
            fd = open_control_file(self.log_path.name, os.O_WRONLY | os.O_CREAT | os.O_APPEND, dir_fd=dir_fd)
            with os.fdopen(fd, "ab") as log_file:
                process = subprocess.Popen(
                    command,
                    stdin=subprocess.DEVNULL,
                    stdout=log_file,
                    stderr=log_file,
                    start_new_session=True,
                    close_fds=True,
                    env={**env, ENV_SIDECAR_SCOPE: self._scope, BOOT_MARKER_ENV: boot_id()},
                )
        except OSError:
            return SidecarUnavailable("spawn_failed")
        self._process = process
        self._startup_nonce = nonce
        # Wait off the caller's deadline, even when this client is discarded
        # and no future request is available to poll the detached supervisor.
        threading.Thread(target=process.wait, name="embedding-sidecar-reaper", daemon=True).start()
        return None

    def _ping_attempt(self, timeout_seconds: float) -> SidecarUnavailable | None:
        _response, error = self._attempt({"op": "ping"}, timeout_seconds)
        return error

    def ensure_started(self) -> SidecarUnavailable | None:
        """Wait for readiness or the watchdog's bounded startup and reaping."""
        budget = min(self.load_timeout_seconds, MAX_LOAD_TIMEOUT_SECONDS)
        return self._ensure_started(budget + 2 * TERMINATION_GRACE_SECONDS + 0.25, "load_deadline")

    def ensure_started_detached(self, *, timeout_seconds: float) -> SidecarUnavailable | None:
        """Wait only the caller's budget while the independent watchdog runs."""
        return self._ensure_started(timeout_seconds, "deadline")

    def _launch_config_error(self, env: dict[str, str], revision: str) -> SidecarUnavailable | None:
        try:
            provider = _configured_provider(env)
            if provider.model_id != self._wire_model_id or provider.dim != self.dim:
                return SidecarUnavailable("revision_mismatch")
            if _model_revision(provider.model_id, provider.dim, provider) != revision:
                return SidecarUnavailable("revision_mismatch")
            provider.verify_artifacts()
        except SidecarStartupError as exc:
            return SidecarUnavailable(exc.reason)
        except (OSError, RuntimeError, ValueError):
            return SidecarUnavailable("invalid_artifact_pin")
        return None

    def _retire(
        self, dir_fd: int, deadline: float, env: dict[str, str], revision: str, requester_nonce: str
    ) -> SidecarUnavailable | None:
        """Reserve the successor's permit before asking a verified owner to stop."""
        try:
            hello = self._exchange({"op": "ping"}, min(0.25, self._remaining(deadline)))
            mismatch = self._metadata_error(hello)
            if mismatch is None or mismatch.reason not in self._replaceable_mismatches:
                return mismatch
            nonce = hello.get("startup_nonce")
            receipt = read_health(dir_fd)
            if (
                not isinstance(nonce, str)
                or not valid_nonce(nonce)
                or receipt is None
                or receipt.get("state") != "ready"
                or receipt.get("startup_nonce") != nonce
            ):
                return mismatch
            config_error = self._launch_config_error(env, revision)
            if config_error is not None:
                return config_error
            self._remaining(deadline)
            reserve_handoff(dir_fd, revision, requester_nonce)
            self._startup_nonce = requester_nonce
            ack = self._exchange(
                {
                    "op": "retire",
                    "startup_nonce": nonce,
                    "target_revision": revision,
                    "requester_nonce": requester_nonce,
                },
                min(0.25, self._remaining(deadline)),
            )
            if ack.get("startup_nonce") != nonce:
                return mismatch
            if ack.get("ok") is False and ack.get("reason") == "handoff_busy":
                return SidecarUnavailable("handoff_busy")
            if ack.get("ok") is not True or ack.get("op") != "retire":
                return mismatch
        except _PeerUntrusted:
            return SidecarUnavailable("peer_untrusted")
        except (LockBusy, TimeoutError, FileNotFoundError, ConnectionRefusedError):
            return None
        except (OSError, ValueError):
            return SidecarUnavailable("handoff_failed")
        return None

    def _ensure_started(self, timeout_seconds: float, timeout_reason: str) -> SidecarUnavailable | None:
        if not math.isfinite(timeout_seconds) or timeout_seconds <= 0:
            return SidecarUnavailable(timeout_reason)
        revision = self.model_revision
        if revision is None:
            return SidecarUnavailable("invalid_artifact_pin")
        deadline = time.monotonic() + timeout_seconds
        if not self._startup_lock.acquire(timeout=min(timeout_seconds, threading.TIMEOUT_MAX)):
            return SidecarUnavailable(timeout_reason)
        try:
            if self._process is not None and self._process.poll() is not None:
                self._process = None
                self._startup_nonce = None
            with _control_directory(self.control_dir) as dir_fd:
                return self._wait_for_startup(dir_fd, deadline, timeout_reason, revision)
        except SidecarStartupError as exc:
            return SidecarUnavailable(exc.reason)
        finally:
            self._startup_lock.release()

    def _wait_for_startup(
        self, dir_fd: int, deadline: float, timeout_reason: str, revision: str
    ) -> SidecarUnavailable | None:
        env = os.environ.copy() if self._startup_env is None else self._startup_env
        nonce = self._startup_nonce or secrets.token_hex(16)
        yielded = False
        while (remaining := deadline - time.monotonic()) > 0:
            error = self._ping_attempt(min(0.25, remaining))
            if (
                error is None
                or error.reason in _STARTUP_REFUSALS
                or (self._scope == "host" and error.reason == "revision_mismatch")
            ):
                return error
            exitcode = self._process.poll() if self._process is not None else None
            receipt = read_health(dir_fd) or {}
            if (
                receipt.get("boot_id") == boot_id()
                and receipt.get("startup_nonce") == nonce
                and receipt.get("state") == "failed"
                and isinstance(reason := receipt.get("reason"), str)
            ):
                return _startup_failure(reason)
            if exitcode is not None:
                if exitcode not in (0, LOCK_BUSY_EXIT_STATUS):
                    return SidecarUnavailable("startup_failed")
                self._process = None  # A losing admission attempt may retry.

            pending = read_handoff(dir_fd)
            if pending is not None and pending != (revision, nonce):
                yielded = True
            elif error.reason in self._replaceable_mismatches:
                if self._process is not None or yielded:
                    return error
                refusal = self._retire(dir_fd, deadline, env, revision, nonce)
                if refusal is not None:
                    return refusal
            elif error.reason in _TRANSPORT_ABSENCE and self._process is None:
                if lock_available(LOCK_FILENAME, dir_fd=dir_fd):
                    if time.monotonic() < deadline:
                        launch_error = self._launch(dir_fd, env, revision, nonce)
                        if launch_error is not None:
                            return launch_error
                elif pending is None:
                    yielded = True
            time.sleep(min(_STARTUP_POLL_SECONDS, max(0.0, deadline - time.monotonic())))
        return SidecarUnavailable(timeout_reason)

    def classify_startup_timeout(self) -> SidecarUnavailable | None:
        """Classify a warm-up that ran out of budget from the permit and receipt alone.

        Never contacts or signals the owner. A failed receipt for this client's
        own launch returns that typed failure. Only a ready receipt ends a
        startup: a live owner that reported ready yet did not answer within the
        caller's budget is ``unresponsive`` (its supervisor bounds each request
        and a successor can start once it exits). A held permit with any other
        receipt, including a predecessor's not yet overwritten, is a cold start
        inside its watchdog-bounded startup: ``loading``. ``None`` means no live
        owner was observed.
        """
        try:
            with _control_directory(self.control_dir) as dir_fd:
                receipt = read_health(dir_fd) or {}
                live = not lock_available(LOCK_FILENAME, dir_fd=dir_fd)
        except SidecarStartupError as exc:
            # No control directory yet means no owner ever held the permit.
            return None if isinstance(exc.__cause__, FileNotFoundError) else SidecarUnavailable(exc.reason)
        except OSError:
            return None
        if receipt.get("boot_id") != boot_id():
            receipt = {}  # Another boot's receipt says nothing about the current owner.
        state, reason = receipt.get("state"), receipt.get("reason")
        if state == "failed" and receipt.get("startup_nonce") == self._startup_nonce and isinstance(reason, str):
            return _startup_failure(reason)
        if not live:
            return None
        return SidecarUnavailable("unresponsive" if state == "ready" else "loading")

    def _observed_error(self, error: SidecarUnavailable | None) -> SidecarUnavailable | None:
        if error is not None and error.reason in _TRANSPORT_ABSENCE:
            try:
                with _control_directory(self.control_dir) as dir_fd:
                    receipt = read_health(dir_fd) or {}
                    if receipt.get("boot_id") == boot_id():
                        state, reason = receipt.get("state"), receipt.get("reason")
                        if state == "failed" and receipt.get("startup_nonce") == self._startup_nonce:
                            if isinstance(reason, str):
                                return _startup_failure(reason)
                        if state == "starting" and not lock_available(LOCK_FILENAME, dir_fd=dir_fd):
                            return SidecarUnavailable("loading")
            except SidecarStartupError as exc:
                return SidecarUnavailable(exc.reason)
        return error

    def _request(
        self, request: dict[str, object], deadline_seconds: float
    ) -> tuple[dict[str, object] | None, SidecarUnavailable | None]:
        response, error = self._attempt(request, deadline_seconds)
        if error is None or error.reason not in (*_TRANSPORT_ABSENCE, *self._replaceable_mismatches):
            return response, error
        startup_error = self.ensure_started()
        if startup_error is not None:
            return None, startup_error
        # Inference time begins only after the service has answered its ready ping.
        return self._attempt(request, deadline_seconds)

    def embed(
        self,
        texts: list[str],
        *,
        deadline_seconds: float,
        start_if_missing: bool = True,
    ) -> list[np.ndarray] | SidecarUnavailable:
        if not isinstance(texts, list) or any(not isinstance(text, str) for text in texts):
            return SidecarUnavailable("invalid_texts")
        if not math.isfinite(deadline_seconds) or deadline_seconds <= 0:
            return SidecarUnavailable("invalid_deadline")
        request = self._request if start_if_missing else self._attempt
        response, error = request(
            {"op": "embed", "texts": texts, "max_attention_bytes": self._max_attention_bytes}, deadline_seconds
        )
        if error is not None or response is None:
            return self._observed_error(error) or SidecarUnavailable("unavailable")
        vectors_b64 = response.get("vectors_b64")
        if not isinstance(vectors_b64, list) or len(vectors_b64) != len(texts):
            return SidecarUnavailable("invalid_response")
        vectors: list[np.ndarray] = []
        try:
            expected_bytes = self.dim * np.dtype("<f4").itemsize
            for value in vectors_b64:
                if not isinstance(value, str):
                    return SidecarUnavailable("invalid_response")
                raw = base64.b64decode(value, validate=True)
                if len(raw) != expected_bytes:
                    return SidecarUnavailable("invalid_response")
                vector = np.frombuffer(raw, dtype=np.dtype("<f4"))
                if vector.shape != (self.dim,):
                    return SidecarUnavailable("invalid_response")
                vectors.append(vector.copy())
        except (ValueError, TypeError):
            return SidecarUnavailable("invalid_response")
        return vectors

    def ping(self, *, timeout_seconds: float = 1.0) -> bool | SidecarUnavailable:
        response, error = self._attempt({"op": "ping"}, timeout_seconds)
        if error is not None:
            return self._observed_error(error) or error
        if response is None:
            return SidecarUnavailable("unavailable")
        return True

    def stats(self, *, timeout_seconds: float = 1.0) -> dict[str, object] | SidecarUnavailable:
        response, error = self._attempt({"op": "stats"}, timeout_seconds)
        if error is not None:
            return self._observed_error(error) or error
        if response is None:
            return SidecarUnavailable("unavailable")
        return response


def _serve_detached(state_dir: str, load_timeout_seconds: float) -> None:
    """Compatibility entry point for the prior detached launch command.

    Clients started before the ``-m workbay_handoff_mcp.embeddings.sidecar``
    launch still spawn ``python -c "from ...sidecar_client import
    _serve_detached; _serve_detached(sys.argv[1], float(sys.argv[2]))"``
    against the upgraded install. Forward that argv to the current sidecar
    entry point so an in-place upgrade keeps them starting.
    """
    from .sidecar import main

    result = main(["--state-dir", state_dir, "--load-timeout-seconds", str(load_timeout_seconds)])
    if result:
        raise SystemExit(result)
