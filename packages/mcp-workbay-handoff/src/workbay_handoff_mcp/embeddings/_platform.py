"""Platform primitives for the embedding sidecar and its supervisor."""

from __future__ import annotations

import logging
import os
import secrets
import shutil
import signal
import socket
import struct
import subprocess
import sys
import threading
from contextlib import suppress
from dataclasses import dataclass
from functools import lru_cache
from pathlib import Path
from typing import Literal

BOOT_MARKER_ENV = "_WORKBAY_EMBED_SIDECAR_BOOT_MARKER"
_BSD_PLATFORMS = ("darwin", "freebsd", "openbsd", "netbsd", "dragonfly")
_SOCKET_CACHE_SUBPATH = Path(".cache", "workbay", "run")
_boot_id_lock = threading.Lock()
_log = logging.getLogger(__name__)


@dataclass(frozen=True)
class BootIdProbe:
    """A system boot marker or a degraded marker shared within one launch."""

    value: str
    degraded: bool
    source: Literal["linux_proc", "sysctl", "inherited_env", "ephemeral_process"]


@lru_cache(maxsize=1)
def _read_boot_id_probe() -> BootIdProbe:
    platform = sys.platform
    with suppress(OSError, ValueError, subprocess.SubprocessError):
        if platform.startswith("linux"):
            if value := Path("/proc/sys/kernel/random/boot_id").read_text().strip():
                return BootIdProbe(value, False, "linux_proc")
        elif platform.startswith(_BSD_PLATFORMS):
            sysctl = shutil.which("/usr/sbin/sysctl") or shutil.which("/sbin/sysctl") or shutil.which("sysctl")
            if sysctl and (
                value := subprocess.run(
                    [sysctl, "-n", "kern.boottime"], capture_output=True, text=True, check=True, timeout=0.25
                ).stdout.strip()
            ):
                return BootIdProbe(value, False, "sysctl")

    # A launch shares its process marker with the detached supervisor.
    inherited = os.environ.get(BOOT_MARKER_ENV, "")
    if inherited.startswith("process:"):
        probe = BootIdProbe(inherited, True, "inherited_env")
    else:
        probe = BootIdProbe(f"process:{secrets.token_hex(16)}", True, "ephemeral_process")
    _log.warning(
        "embedding_boot_id_degraded source=%s platform=%s",
        probe.source,
        platform,
        extra={
            "event": "embedding_boot_id_degraded",
            "boot_id_degraded": probe.degraded,
            "boot_id_source": probe.source,
            "platform": platform,
        },
    )
    return probe


def probe_boot_id() -> BootIdProbe:
    """Resolve the boot marker once for use by receipts and launchers."""
    # Serialize the first lookup so concurrent callers share one fallback ID.
    with _boot_id_lock:
        return _read_boot_id_probe()


def boot_id() -> str:
    return probe_boot_id().value


def _uncached_boot_id() -> str:
    return _read_boot_id_probe.__wrapped__().value


# Preserve the original cache API on the string-returning entry point.
setattr(boot_id, "__wrapped__", _uncached_boot_id)
setattr(boot_id, "cache_clear", _read_boot_id_probe.cache_clear)
setattr(boot_id, "cache_info", _read_boot_id_probe.cache_info)
setattr(boot_id, "cache_parameters", _read_boot_id_probe.cache_parameters)


def peer_uid(connection: socket.socket) -> int | None:
    """Return the kernel's peer UID when its credential API is available."""
    platform = sys.platform
    try:
        if platform.startswith("linux"):
            creds = connection.getsockopt(socket.SOL_SOCKET, socket.SO_PEERCRED, struct.calcsize("3i"))
            _pid, uid, _gid = struct.unpack("3i", creds)
            return int(uid)
        if platform.startswith(_BSD_PLATFORMS):
            import ctypes

            # Let libc handle the platform's native credential structure.
            getpeereid = ctypes.CDLL(None, use_errno=True).getpeereid
            getpeereid.argtypes = [ctypes.c_int, ctypes.POINTER(ctypes.c_uint), ctypes.POINTER(ctypes.c_uint)]
            getpeereid.restype = ctypes.c_int
            uid_out = ctypes.c_uint()
            gid_out = ctypes.c_uint()
            if getpeereid(connection.fileno(), ctypes.byref(uid_out), ctypes.byref(gid_out)) == 0:
                return uid_out.value
    except (AttributeError, ImportError, OSError, struct.error):
        return None
    return None


def terminate_process_group(pgid: int, sig: int) -> bool:
    """Return whether a group signal was sent. The caller verifies exit."""
    try:
        os.killpg(pgid, sig)
    except (ProcessLookupError, PermissionError):
        # XNU can return EPERM when only zombie members are left.
        return False
    return True


def arm_parent_death_signal(expected_ppid: int) -> bool:
    """Arm Linux parent-death notification or defer to the pipe watchdog."""
    armed = False
    if sys.platform.startswith("linux"):
        with suppress(AttributeError, ImportError, OSError):
            import ctypes

            armed = ctypes.CDLL(None, use_errno=True).prctl(1, signal.SIGKILL, 0, 0, 0) == 0  # PR_SET_PDEATHSIG
    if os.getppid() != expected_ppid:
        raise ProcessLookupError("supervisor_exited")
    return armed


def resolve_runtime_cache_root(*, home_dir: Path | None = None) -> Path:
    """Return the cache path used for relocated and host-shared sockets."""
    home = Path.home() if home_dir is None else home_dir
    return home / _SOCKET_CACHE_SUBPATH
