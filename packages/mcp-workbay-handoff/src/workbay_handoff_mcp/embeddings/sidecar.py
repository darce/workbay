"""Single-owner, Unix-socket service for the resident embedding provider."""

from __future__ import annotations

import argparse
import base64
import hashlib
import json
import math
import os
import signal
import socket
import stat
import struct
import sys
import threading
import time
from collections.abc import Callable, Iterator, Mapping
from contextlib import ExitStack, contextmanager
from pathlib import Path
from typing import TYPE_CHECKING, Any

from .model_pin import MODEL_PIN, SUPPORTED_RECIPE_VERSION, canonical_revision
from .worker_supervisor import (
    ADMISSION_LOCK_FILENAME,
    HANDOFF_FILENAME,
    LOCK_BUSY_EXIT_STATUS,
    LOCK_FILENAME,
    LockBusy,
    exclusive_lock,
    read_handoff,
    valid_nonce,
    valid_revision,
)

if TYPE_CHECKING:
    import numpy as np

    from .provider import EmbeddingProvider

ENV_LOAD_TIMEOUT_SECONDS = "WORKBAY_EMBED_SIDECAR_LOAD_TIMEOUT_SECONDS"
ENV_IDLE_SECONDS = "WORKBAY_EMBED_SIDECAR_IDLE_SECONDS"
DEFAULT_LOAD_TIMEOUT_SECONDS = 60.0
MAX_LOAD_TIMEOUT_SECONDS = 300.0
DEFAULT_IDLE_SECONDS = 900.0
PROTOCOL_VERSION = 1
# The bare model ID already keys stored rows for this exact artifact and
# recipe. Updating MODEL_PIN must not move that existing index key.
_LEGACY_ONNX_REVISION = "c1096ebf0077cd1e7e3bb836413dc1d567db2a4b86f4065911cb5bb0cd7b6616"
_HEADER = struct.Struct("!I")
_MAX_FRAME_BYTES = 16 * 1024 * 1024
_ACCEPT_TIMEOUT_SECONDS = 0.2
_CONNECTION_TIMEOUT_SECONDS = 60.0
_HANDOFF_FIRST_BATCH_GRACE_SECONDS = 5.0


_SUN_PATH_MAX = 100  # AF_UNIX sun_path usable bytes (macOS 104 incl. NUL)


def _check_socket_dir(info: os.stat_result, *, private: bool) -> None:
    """One trust predicate for every socket path and its ancestors."""
    if not stat.S_ISDIR(info.st_mode):
        raise RuntimeError("socket path component is not a directory")
    if private:
        if info.st_uid != os.geteuid() or info.st_mode & 0o077:
            raise RuntimeError("socket directory is not owner-private")
    elif info.st_uid not in (0, os.geteuid()) or (info.st_mode & 0o022 and not info.st_mode & stat.S_ISVTX):
        raise RuntimeError("untrusted socket directory ancestor")


def _open_socket_dir(path: Path, *, create: bool = False, private: bool = True) -> int:
    """Walk openat-style without following symlinks; return the verified fd.

    Existing permissions are never repaired. The caller owns the final fd;
    each preceding component stays open until the next has been checked.
    """
    path = path.absolute()
    if ".." in path.parts:
        raise RuntimeError("socket directory must not contain parent traversal")
    flags = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
    fd = os.open(path.anchor, flags)
    try:
        _check_socket_dir(os.fstat(fd), private=private and len(path.parts) == 1)
        for index, part in enumerate(path.parts[1:], start=1):
            if create:
                try:
                    os.mkdir(part, mode=0o700, dir_fd=fd)
                except FileExistsError:
                    pass
            next_fd = os.open(part, flags, dir_fd=fd)
            try:
                _check_socket_dir(os.fstat(next_fd), private=private and index == len(path.parts) - 1)
            except BaseException:
                os.close(next_fd)
                raise
            os.close(fd)
            fd = next_fd
        return fd
    except BaseException:
        os.close(fd)
        raise


def _ensure_private_socket_dir(path: Path, *, strict: bool = True) -> None:
    fd = _open_socket_dir(path, create=True, private=strict)
    os.close(fd)


def _private_socket_base() -> Path:
    """Use the same private cache for clients and detached supervisors."""
    base = Path.home() / ".cache" / "workbay" / "run"
    try:
        _ensure_private_socket_dir(base)
    except (OSError, RuntimeError) as exc:
        raise RuntimeError("no owner-private socket base available") from exc
    return base


def resolve_socket_path(embedding_dir: Path) -> Path:
    """Socket path for ``embedding_dir``, shortened when AF_UNIX would refuse it.

    Deep checkouts / pytest tmp roots push ``state_dir/embeddings/embed.sock``
    past the sun_path limit and bind() fails with 'AF_UNIX path too long'.
    Relocate deterministically (client and server derive the same path) to
    a hashed, owner-private directory. The final encoded length is always
    validated: a deep TMPDIR must not reintroduce the same failure.
    """
    candidate = embedding_dir / "embed.sock"
    if len(str(candidate).encode()) <= _SUN_PATH_MAX:
        try:
            _ensure_private_socket_dir(embedding_dir)
            return candidate
        except (OSError, RuntimeError):
            pass  # untrusted/short-parent: fall through to relocated base
    digest = hashlib.sha256(str(embedding_dir).encode()).hexdigest()[:16]
    try:
        private_dir = _private_socket_base() / f"wb-{digest}"
        sock = private_dir / "embed.sock"
        if len(str(sock).encode()) <= _SUN_PATH_MAX:
            _ensure_private_socket_dir(private_dir)
            return sock
        # Deep HOME: a 0700 owner dir directly under the trusted sticky /tmp.
        tmp_dir = Path("/tmp").resolve(strict=True) / f"wb-{os.geteuid()}-{digest}"
        sock = tmp_dir / "embed.sock"
        if len(str(sock).encode()) <= _SUN_PATH_MAX:
            _ensure_private_socket_dir(tmp_dir)
            return sock
    except (OSError, RuntimeError) as exc:
        raise SidecarStartupError("unsafe_control_dir") from exc
    raise SidecarStartupError("unsafe_control_dir")


class SidecarStartupError(RuntimeError):
    """A machine-readable reason the resident process could not start."""

    def __init__(self, reason: str) -> None:
        self.reason = reason
        super().__init__(reason)


@contextmanager
def _control_directory(path: Path) -> Iterator[int]:
    try:
        fd = _open_socket_dir(path)
    except (OSError, RuntimeError) as exc:
        raise SidecarStartupError("unsafe_control_dir") from exc
    try:
        yield fd
    finally:
        os.close(fd)


class _PeerUntrusted(RuntimeError):
    """No supported credential API authenticated the connected peer as euid."""


def _peer_uid(connection: socket.socket) -> int:
    """Read kernel peer credentials, never infer identity from a pathname."""
    platform = sys.platform
    try:
        if platform.startswith("linux"):
            creds = connection.getsockopt(socket.SOL_SOCKET, socket.SO_PEERCRED, struct.calcsize("3i"))
            _pid, uid, _gid = struct.unpack("3i", creds)
            return int(uid)
        if platform.startswith(("darwin", "freebsd", "openbsd", "netbsd", "dragonfly")):
            import ctypes

            getpeereid = ctypes.CDLL(None, use_errno=True).getpeereid
            getpeereid.argtypes = [ctypes.c_int, ctypes.POINTER(ctypes.c_uint), ctypes.POINTER(ctypes.c_uint)]
            getpeereid.restype = ctypes.c_int
            peer_uid = ctypes.c_uint()
            peer_gid = ctypes.c_uint()
            if getpeereid(connection.fileno(), ctypes.byref(peer_uid), ctypes.byref(peer_gid)) != 0:
                raise OSError(ctypes.get_errno(), "getpeereid failed")
            return peer_uid.value
    except (AttributeError, ImportError, OSError, struct.error) as exc:
        raise _PeerUntrusted("peer_untrusted") from exc
    raise _PeerUntrusted("peer_untrusted")


def _verify_peer_uid(connection: socket.socket) -> None:
    if _peer_uid(connection) != os.geteuid():
        raise _PeerUntrusted("peer_untrusted")


def resolve_state_dir(state_dir: str | Path | None = None) -> Path:
    """Resolve the shared state path used by clients and the sidecar process."""
    if state_dir is None:
        state_dir = os.environ.get("WORKBAY_HANDOFF_STATE_DIR") or (Path.cwd() / ".task-state")
    return Path(state_dir).expanduser().resolve()


def _positive_seconds(raw: str | float | None, default: float) -> float:
    if raw is None:
        return default
    try:
        seconds = float(raw)
    except (TypeError, ValueError):
        return default
    if not math.isfinite(seconds) or seconds <= 0:
        return default
    return seconds


def resolve_load_timeout_seconds(env: Mapping[str, str] | None = None) -> float:
    source = os.environ if env is None else env
    return min(
        _positive_seconds(source.get(ENV_LOAD_TIMEOUT_SECONDS), DEFAULT_LOAD_TIMEOUT_SECONDS), MAX_LOAD_TIMEOUT_SECONDS
    )


def resolve_idle_seconds(env: Mapping[str, str] | None = None) -> float:
    source = os.environ if env is None else env
    return _positive_seconds(source.get(ENV_IDLE_SECONDS), DEFAULT_IDLE_SECONDS)


def _recv_exact(connection: socket.socket, size: int, deadline: float | None) -> bytes:
    chunks: list[bytes] = []
    received = 0
    while received < size:
        if deadline is not None:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise TimeoutError("deadline")
            connection.settimeout(remaining)
        chunk = connection.recv(size - received)
        if not chunk:
            raise ConnectionError("incomplete frame")
        chunks.append(chunk)
        received += len(chunk)
    return b"".join(chunks)


def _read_frame(connection: socket.socket, *, deadline: float | None = None) -> bytes:
    header = _recv_exact(connection, _HEADER.size, deadline)
    (size,) = _HEADER.unpack(header)
    if size <= 0 or size > _MAX_FRAME_BYTES:
        raise ValueError("invalid frame size")
    return _recv_exact(connection, size, deadline)


def _write_frame(connection: socket.socket, payload: bytes) -> None:
    if not payload or len(payload) > _MAX_FRAME_BYTES:
        raise ValueError("invalid frame size")
    connection.sendall(_HEADER.pack(len(payload)) + payload)


def _artifact_pins(env: Mapping[str, str]) -> tuple[str, str]:
    from .provider import ENV_MODEL, ENV_MODEL_SHA256, ENV_TOKENIZER, ENV_TOKENIZER_SHA256

    hashes = (
        env.get(ENV_MODEL_SHA256, MODEL_PIN.model_sha256),
        env.get(ENV_TOKENIZER_SHA256, MODEL_PIN.tokenizer_sha256),
    )
    if not all(valid_revision(value) for value in hashes):
        raise SidecarStartupError("invalid_artifact_pin")
    for key in (ENV_MODEL, ENV_TOKENIZER):
        if key not in env:
            continue
        value = env[key]
        try:
            if value.strip() and Path(value).is_file() and os.access(value, os.R_OK):
                continue
        except (OSError, ValueError) as exc:
            raise SidecarStartupError("invalid_artifact_pin") from exc
        raise SidecarStartupError("invalid_artifact_pin")
    return hashes


def _configured_provider(env: Mapping[str, str]) -> EmbeddingProvider:
    from .provider import ENV_API_URL, ENV_MODEL_SHA256, ENV_TOKENIZER_SHA256, EmbeddingProvider, _embeddings_disabled

    source = dict(env)
    if not _embeddings_disabled(source) and not source.get(ENV_API_URL, "").strip():
        source[ENV_MODEL_SHA256], source[ENV_TOKENIZER_SHA256] = _artifact_pins(source)

    provider = EmbeddingProvider.from_env(source)
    if provider is None:
        raise SidecarStartupError("provider_unconfigured")
    return provider


def _load_provider() -> EmbeddingProvider:
    return _configured_provider(os.environ)


def _onnx_revision(dim: int, model_sha256: str, tokenizer_sha256: str) -> str:
    from .provider import MAX_EMBED_CHARS, MAX_SEQUENCE_TOKENS

    try:
        return canonical_revision(
            schema_version=1,
            model_sha256=model_sha256,
            tokenizer_sha256=tokenizer_sha256,
            source_repo=MODEL_PIN.source_repo,
            source_revision=MODEL_PIN.source_revision,
            dim=dim,
            recipe_version=SUPPORTED_RECIPE_VERSION,
            max_sequence_tokens=MAX_SEQUENCE_TOKENS,
            max_embed_chars=MAX_EMBED_CHARS,
        )
    except ValueError as exc:
        raise SidecarStartupError("invalid_artifact_pin") from exc


def _unversioned_model_revision(model_id: str, dim: int) -> str:
    if model_id == MODEL_PIN.model_id:
        return _LEGACY_ONNX_REVISION
    # Endpoint IDs already bind URL, width, and remote model name.
    return hashlib.sha256(f"workbay.embedding.endpoint.v1\0{model_id}\0{dim}".encode()).hexdigest()


def _model_revision(model_id: str, dim: int, provider: Any | None = None) -> str:
    """Identify the actual artifact contract, including configured ONNX pins."""
    reported_revision = getattr(provider, "model_revision", None)
    if isinstance(reported_revision, str) and reported_revision:
        return reported_revision
    if model_id != MODEL_PIN.model_id:
        return _unversioned_model_revision(model_id, dim)

    from .provider import ArtifactSpec

    spec = getattr(provider, "_spec", None)
    if isinstance(spec, ArtifactSpec):
        return _onnx_revision(dim, spec.model_sha256, spec.tokenizer_sha256)
    return _onnx_revision(dim, *_artifact_pins(os.environ))


class EmbeddingSidecar:
    """Serve embed, ping, and stats requests serially from one provider."""

    def __init__(
        self,
        state_dir: str | Path,
        *,
        provider: Any | None = None,
        idle_seconds: float | None = None,
    ) -> None:
        self.state_dir = resolve_state_dir(state_dir)
        self.embedding_dir = self.state_dir / "embeddings"
        self.socket_path = resolve_socket_path(self.embedding_dir)
        self._socket_dir_fd: int | None = None
        self.lock_path = self.socket_path.parent / LOCK_FILENAME
        self._provided_provider = provider
        self._provider: Any | None = None
        self.idle_seconds = _positive_seconds(idle_seconds, resolve_idle_seconds())
        self._stop_event = threading.Event()
        self._ready_event = threading.Event()
        self._listener: socket.socket | None = None
        self._request_count = 0
        self._started_at: float | None = None
        self._startup_nonce: str | None = None
        self._revision: str | None = None
        self._handoff_successor = False
        self._exit_reason = "stopped"

    @property
    def ready(self) -> bool:
        return self._ready_event.is_set()

    def stop(self) -> None:
        self._stop_event.set()

    def _prepare_provider(self) -> None:
        try:
            from .provider import EmbeddingArtifactError
        except ImportError as exc:
            raise SidecarStartupError("provider_runtime_missing") from exc
        try:
            provider = self._provided_provider if self._provided_provider is not None else _load_provider()
            load = getattr(provider, "_ensure_loaded", None)
            if callable(load):
                load()
        except SidecarStartupError:
            raise
        except EmbeddingArtifactError as exc:
            if exc.kind in ("missing", "sha_mismatch"):
                raise SidecarStartupError("invalid_artifact_pin") from exc
            reason = "provider_runtime_missing" if isinstance(exc.__cause__, ImportError) else "model_unreadable"
            raise SidecarStartupError(reason) from exc
        except OSError as exc:
            raise SidecarStartupError("model_unreadable") from exc
        except Exception as exc:
            raise SidecarStartupError("provider_load_failed") from exc
        self._provider = provider
        model_id, dim = self._identity()
        self._revision = _model_revision(model_id, dim, provider)

    def _identity(self) -> tuple[str, int]:
        provider = self._provider
        if provider is None:
            raise SidecarStartupError("provider_unavailable")
        model_id = getattr(provider, "model_id", None)
        dim = getattr(provider, "dim", None)
        if not isinstance(model_id, str) or not model_id:
            raise SidecarStartupError("provider_invalid_model_id")
        if isinstance(dim, bool) or not isinstance(dim, int) or dim <= 0:
            raise SidecarStartupError("provider_invalid_dimension")
        return model_id, dim

    @staticmethod
    def _directory_matches(path: Path, held_fd: int, *, private: bool = True) -> bool:
        try:
            fd = _open_socket_dir(path, private=private)
            try:
                current, held = os.fstat(fd), os.fstat(held_fd)
                return (current.st_dev, current.st_ino) == (held.st_dev, held.st_ino)
            finally:
                os.close(fd)
        except (OSError, RuntimeError):
            return False

    def _unlink_socket(self) -> None:
        fd = self._socket_dir_fd
        if fd is None or not self._directory_matches(self.socket_path.parent, fd):
            return
        try:
            info = os.lstat(self.socket_path.name, dir_fd=fd)
        except FileNotFoundError:
            return
        if stat.S_ISSOCK(info.st_mode) and info.st_uid == os.geteuid():
            try:
                os.unlink(self.socket_path.name, dir_fd=fd)
            except FileNotFoundError:
                pass

    def _handle_request(self, payload: bytes) -> dict[str, object]:
        try:
            request = json.loads(payload)
            if not isinstance(request, dict):
                raise ValueError("request must be an object")
            op = request.get("op")
            if op == "retire":
                if self._startup_nonce is None or request.get("startup_nonce") != self._startup_nonce:
                    return self._failure("ownership_mismatch")
                dir_fd = self._socket_dir_fd
                requested = (request.get("target_revision"), request.get("requester_nonce"))
                if dir_fd is None or read_handoff(dir_fd) != requested:
                    return self._failure("handoff_unreserved")
                if (
                    self._handoff_successor
                    and self._request_count == 0
                    and self._started_at is not None
                    and time.monotonic() - self._started_at < _HANDOFF_FIRST_BATCH_GRACE_SECONDS
                ):
                    return self._failure("handoff_busy")
                self._exit_reason = "revision_handoff"
                self.stop()
                return self._success(op="retire")
            version = request.get("protocol_version", PROTOCOL_VERSION)
            if type(version) is not int or version != PROTOCOL_VERSION:
                return self._failure("protocol_mismatch")
            if "model_revision" not in request:
                if self._revision != _unversioned_model_revision(*self._identity()):
                    return self._failure("revision_rebuild_required")
            elif request["model_revision"] != self._revision:
                return self._failure("revision_mismatch")
            if op == "ping":
                return self._success(op="ping")
            if op == "stats":
                return self._success(
                    op="stats",
                    requests=self._request_count,
                    uptime_seconds=max(0.0, time.monotonic() - (self._started_at or time.monotonic())),
                )
            if op != "embed":
                return self._failure("unknown_operation")
            texts = request.get("texts")
            if not isinstance(texts, list) or any(not isinstance(text, str) for text in texts):
                return self._failure("invalid_texts")
            vectors = self._embed(texts)
            vectors_b64 = [base64.b64encode(row.tobytes()).decode("ascii") for row in vectors]
            self._request_count += 1
            return self._success(op="embed", vectors_b64=vectors_b64)
        except (ValueError, TypeError, json.JSONDecodeError):
            return self._failure("invalid_request")
        except Exception:
            return self._failure("inference_failed")

    def _metadata(self) -> dict[str, object]:
        model_id, dim = self._identity()
        return {
            "model_id": model_id,
            "dim": dim,
            "protocol_version": PROTOCOL_VERSION,
            "model_revision": self._revision,
            "startup_nonce": self._startup_nonce,
        }

    def _success(self, *, op: str, **extra: object) -> dict[str, object]:
        return {"ok": True, "op": op, **self._metadata(), **extra}

    def _failure(self, reason: str) -> dict[str, object]:
        return {"ok": False, **self._metadata(), "reason": reason}

    def _embed(self, texts: list[str]) -> list[np.ndarray]:
        import numpy as np

        from .provider import EMBED_SUB_BATCH_SIZE

        provider = self._provider
        if provider is None:
            raise SidecarStartupError("provider_unavailable")
        _, dim = self._identity()
        vectors: list[np.ndarray] = []
        for start in range(0, len(texts), EMBED_SUB_BATCH_SIZE):
            batch = texts[start : start + EMBED_SUB_BATCH_SIZE]
            output = np.asarray(provider.embed(batch), dtype=np.dtype("<f4"))
            if output.shape != (len(batch), dim):
                raise ValueError("provider returned invalid vector geometry")
            output = np.ascontiguousarray(output, dtype=np.dtype("<f4"))
            vectors.extend(output)
        return vectors

    def _serve_connection(
        self, connection: socket.socket, on_request: Callable[[float | None], None] | None = None
    ) -> None:
        try:
            _verify_peer_uid(connection)
        except _PeerUntrusted:
            return
        deadline = time.monotonic() + _CONNECTION_TIMEOUT_SECONDS
        if on_request is not None:
            on_request(deadline)
        try:
            try:
                request_payload = _read_frame(connection, deadline=deadline)
                response = self._handle_request(request_payload)
            except (OSError, ValueError):
                response = self._failure("invalid_request")
            response_payload = json.dumps(response, separators=(",", ":")).encode("utf-8")
            remaining = deadline - time.monotonic()
            if remaining > 0:
                connection.settimeout(remaining)
                _write_frame(connection, response_payload)
        except OSError:
            # The caller may have reached its socket deadline and closed the fd.
            return
        finally:
            if on_request is not None:
                on_request(None)

    @contextmanager
    def _socket_directories(self) -> Iterator[int]:
        with _control_directory(self.socket_path.parent) as dir_fd:
            self._socket_dir_fd = dir_fd
            try:
                yield dir_fd
            finally:
                self._socket_dir_fd = None

    @contextmanager
    def _lifetime_lock(self, revision: str | None = None, nonce: str | None = None) -> Iterator[int]:
        dir_fd = self._socket_dir_fd
        if dir_fd is None or not self._directory_matches(self.socket_path.parent, dir_fd):
            raise SidecarStartupError("unsafe_control_dir")
        with ExitStack() as permit:
            # Claim and consume the reservation under the same admission lock
            # used by clients to publish it. Keep the lifetime lock through exit.
            with exclusive_lock(ADMISSION_LOCK_FILENAME, dir_fd):
                pending = read_handoff(dir_fd)
                if pending is not None and pending != (revision, nonce):
                    raise LockBusy
                lock_fd = permit.enter_context(exclusive_lock(LOCK_FILENAME, dir_fd))
                self._handoff_successor = pending is not None
                try:
                    os.unlink(HANDOFF_FILENAME, dir_fd=dir_fd)
                except FileNotFoundError:
                    pass
            yield lock_fd

    def serve_forever(self) -> bool:
        """Serve an in-process provider until idle, stopped, or the lock is held."""
        try:
            with self._socket_directories(), self._lifetime_lock():
                self._serve_owned()
        except LockBusy:
            return False
        return True

    def _bind_listener(self) -> socket.socket:
        try:
            listener = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
            self._listener = listener
            listener.settimeout(_ACCEPT_TIMEOUT_SECONDS)
            if self._socket_dir_fd is None or not self._directory_matches(self.socket_path.parent, self._socket_dir_fd):
                raise SidecarStartupError("unsafe_control_dir")
            listener.bind(str(self.socket_path))
            listener.listen(8)
        except OSError as exc:
            raise SidecarStartupError("bind_failed") from exc
        return listener

    def _serve_owned(
        self,
        *,
        on_ready: Callable[[], None] | None = None,
        on_request: Callable[[float | None], None] | None = None,
    ) -> None:
        try:
            self._unlink_socket()
            self._prepare_provider()
            listener = self._bind_listener()
            if on_ready is not None:
                on_ready()
            self._started_at = time.monotonic()
            last_activity = self._started_at
            self._ready_event.set()
            while not self._stop_event.is_set():
                if time.monotonic() - last_activity >= self.idle_seconds:
                    self._exit_reason = "idle_exit"
                    break
                try:
                    connection, _ = listener.accept()
                except socket.timeout:
                    continue
                with connection:
                    last_activity = time.monotonic()
                    self._serve_connection(connection, on_request)
                    last_activity = time.monotonic()
        finally:
            self._ready_event.clear()
            owned_listener = self._listener
            self._listener = None
            if owned_listener is not None:
                owned_listener.close()
            self._cleanup_socket()

    def _cleanup_socket(self) -> None:
        # Retain the control directory and permit inode across owners.
        self._unlink_socket()


def _install_signal_handlers(server: EmbeddingSidecar) -> tuple[bool, dict[int, Any]]:
    if threading.current_thread() is not threading.main_thread():
        return False, {}
    previous: dict[int, Any] = {}

    def request_stop(_signum: int, _frame: object) -> None:
        server.stop()

    for signum in (signal.SIGTERM, signal.SIGINT):
        previous[signum] = signal.signal(signum, request_stop)
    return True, previous


def _restore_signal_handlers(installed: bool, previous: Mapping[int, Any]) -> None:
    if installed:
        for signum, handler in previous.items():
            signal.signal(signum, handler)


def main(argv: list[str] | None = None) -> int:
    from .worker_supervisor import run_worker, supervise

    parser = argparse.ArgumentParser(description="Resident embedding model sidecar")
    parser.add_argument("--state-dir", required=True, help="shared Workbay state directory")
    parser.add_argument("--load-timeout-seconds", type=float, default=None, help=argparse.SUPPRESS)
    parser.add_argument("--startup-nonce", help=argparse.SUPPRESS)
    parser.add_argument("--startup-revision", help=argparse.SUPPRESS)
    parser.add_argument("--worker-fds", type=int, nargs=4, help=argparse.SUPPRESS)
    args = parser.parse_args(argv)
    timeout = min(
        _positive_seconds(args.load_timeout_seconds, resolve_load_timeout_seconds()), MAX_LOAD_TIMEOUT_SECONDS
    )
    if args.worker_fds is not None:
        return run_worker(args.state_dir, timeout, *args.worker_fds)
    try:
        if args.startup_nonce is not None and not valid_nonce(args.startup_nonce):
            raise SidecarStartupError("invalid_startup_nonce")
        if args.startup_revision is not None and not valid_revision(args.startup_revision):
            raise SidecarStartupError("invalid_artifact_pin")
        server = EmbeddingSidecar(args.state_dir)
        return supervise(server, timeout, nonce=args.startup_nonce, revision=args.startup_revision)
    except LockBusy:
        return LOCK_BUSY_EXIT_STATUS
    except SidecarStartupError as exc:
        print(f"embedding sidecar refused startup: {exc.reason}", file=sys.stderr)
        return 1
    except (OSError, RuntimeError):
        print("embedding sidecar refused startup: bind_failed", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
