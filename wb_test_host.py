"""Share CPU wait time per checkout and prepare package bytecode for test children."""

from __future__ import annotations

import _imp
import importlib.util
import math
import os
import py_compile
import random
import re
import struct
import sys
import tempfile
import time
import warnings
from contextlib import suppress
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent
DEFAULT_CPU_PSI_MAX = 60.0
CPU_PSI_MAX_ENV = "WORKBAY_REMOTE_GATE_CPU_PSI_MAX"


def _pytest_command(argv: list[str]) -> bool:
    if Path(argv[0]).name in {"pytest", "py.test"}:
        return True
    if not re.fullmatch(r"python[\d.]*", Path(argv[0]).name):
        return False
    args = iter(argv[1:])
    for arg in args:
        if arg == "-mpytest":
            return True
        if arg == "-m":
            return next(args, "") == "pytest"
        if arg in {"-W", "-X", "--check-hash-based-pycs"}:
            next(args, None)
        elif arg.startswith(("-c", "-m")) or arg == "-":
            return False
        elif not arg.startswith("-"):
            return Path(arg).name in {"pytest", "py.test"}
    return False


def _nested() -> bool:
    pid = os.getppid()
    with suppress(OSError, ValueError, IndexError):
        while pid:
            proc = Path("/proc") / str(pid)
            if _pytest_command(os.fsdecode((proc / "cmdline").read_bytes()).split("\0")):
                return True
            pid = int((proc / "stat").read_bytes().rsplit(b")", 1)[1].split()[1])
    return False


def _busy(ceiling: float) -> bool:
    gauge = Path(os.getenv("WORKBAY_TEST_CPU_PRESSURE_FILE", "/proc/pressure/cpu"))
    with suppress(OSError, ValueError, KeyError):
        if gauge.is_file():
            for line in gauge.read_text(encoding="ascii").splitlines():
                if line.startswith("some "):
                    fields = dict(pair.split("=") for pair in line.split()[1:])
                    values = [float(fields[key]) for key in ("avg10", "avg60")]
                    return all(0 <= v <= 100 for v in values) and max(values) >= ceiling
    return False


def _reserve(limit: float, interval: float) -> float:
    """Charge each sleep before it starts, even if the caller kills pytest."""
    import fcntl

    folder = ROOT / ".task-state"
    record = folder / "test-cpu-wait.stamp"
    if folder.is_symlink() or record.is_symlink():
        return 0
    folder.mkdir(exist_ok=True)
    lock = os.open(__file__, os.O_RDONLY)
    try:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        now = time.time()
        start, used = now, 0.0
        if record.is_file():
            start, used = map(float, record.read_text(encoding="ascii").split())
            if not 0 <= now - start < 3600:
                start, used = now, 0.0
        if not 0 <= used < limit:
            return 0
        delay = min(interval, limit - used)
        if delay <= 0:
            return 0
        with tempfile.NamedTemporaryFile(dir=folder, suffix=".stamp", delete=False) as tmp:
            tmp.write(f"{start} {used + delay}".encode())
        os.replace(tmp.name, record)
        return delay
    finally:
        os.close(lock)


def _wait() -> None:
    if "GITHUB_ACTIONS" in os.environ:
        return
    started = time.monotonic()
    waited = 0.0
    state = "budget"
    with suppress(ImportError, OSError, ValueError):
        limit = float(os.getenv("WORKBAY_TEST_CPU_WAIT_S", "300"))
        poll = float(os.getenv("WORKBAY_TEST_CPU_POLL_S", "5"))
        ceiling = float(os.getenv(CPU_PSI_MAX_ENV, str(DEFAULT_CPU_PSI_MAX)))
        if not (0 < limit <= 3600 and 0 < poll < math.inf and 0 <= ceiling <= 100):
            return
        while _busy(ceiling):
            interval = max(0.05, poll * random.SystemRandom().uniform(0.8, 1.2))
            delay = _reserve(limit, min(interval, limit - waited))
            if not delay:
                break
            time.sleep(delay)
            waited = time.monotonic() - started
        else:
            state = "calm"
    if waited:
        with suppress(OSError, ValueError):
            print(f"wb_test_host: cpu wait state={state} waited_s={waited:.1f}", file=sys.__stderr__, flush=True)


def _current(source: Path, cache: Path) -> bool:
    """Check the interpreter's PEP 552 header without importing the module."""
    if not cache.is_file():
        return False
    with cache.open("rb") as stream:
        header = stream.read(17)
    if len(header) < 17 or header[:4] != importlib.util.MAGIC_NUMBER:
        return False
    flags = int.from_bytes(header[4:8], "little")
    if flags > 3:
        return False
    if flags & 1:
        policy = _imp.check_hash_based_pycs
        if policy == "never" or (policy == "default" and flags == 1):
            return True
        return header[8:16] == importlib.util.source_hash(source.read_bytes())
    stat = source.stat()
    return header[8:16] == struct.pack("<II", int(stat.st_mtime) & 0xFFFFFFFF, stat.st_size & 0xFFFFFFFF)


def _prepare() -> None:
    packages = ROOT / "packages"
    if packages.is_symlink():
        return
    for package in packages.glob("*"):
        src = package / "src"
        if package.is_symlink() or src.is_symlink():
            continue
        for directory, dirs, files in os.walk(src):
            dirs[:] = [name for name in dirs if name != "__pycache__"]
            for name in files:
                if not name.endswith(".py"):
                    continue
                source = Path(directory) / name
                with suppress(OSError, ValueError, py_compile.PyCompileError):
                    cache = Path(importlib.util.cache_from_source(str(source)))
                    if source.is_symlink() or cache.parent.is_symlink() or cache.is_symlink():
                        continue
                    if source.is_file() and not _current(source, cache):
                        py_compile.compile(
                            str(source), doraise=True, invalidation_mode=py_compile.PycInvalidationMode.CHECKED_HASH
                        )


@pytest.hookimpl(tryfirst=True)
def pytest_configure(config: pytest.Config) -> None:
    if (
        os.getenv("WORKBAY_TEST_HOST") == "0"
        or config.option.collectonly
        or hasattr(config, "workerinput")
        or _nested()
    ):
        return
    _wait()
    if sys.dont_write_bytecode and sys.pycache_prefix is None and os.getenv("WORKBAY_TEST_BYTECODE_CACHE") != "0":
        with warnings.catch_warnings(), suppress(OSError):
            warnings.simplefilter("ignore")
            _prepare()
