"""Global versioned release store and canonical repo config SSOT.

Keeps WorkBay's harness- and agent-agnostic architecture intact while minimizing
per-repo footprint:

* Immutable shared payloads/hooks/scripts can live in a content-addressed global
  release store (``~/.workbay/releases/<version>-<sha256>/`` or
  ``WORKBAY_GLOBAL_STORE_ROOT``), hydrated atomically and verified on reuse
  (``[ARCH-13]``, ``[TEST-22]``, ``[SECD-05]``).
* Each repository pins its exact WorkBay release, content digest, layout mode,
  and opted-in harnesses in a minimal ``.workbay/config.toml`` file
  (local under ``/.workbay`` in Phase 1; trackable once the Phase 2
  ``/.workbay/*`` + ``!/.workbay/config.toml`` cutover lands, ``[DOM-01]``,
  ``[AGT-20]``).
* Harness keys are normalized through one canonical vocabulary
  (:data:`CANONICAL_HARNESS_KEYS`, ``[DOM-03]``) so aliases such as ``claude``
  or ``agy`` cannot drift across surfaces.
"""

from __future__ import annotations

import errno
import hashlib
import os
import re
import secrets
import shutil
import stat
import tempfile
import tomllib
from collections.abc import Mapping, Sequence
from contextlib import suppress
from dataclasses import dataclass
from pathlib import Path
from typing import Literal

from .paths import RUNTIME_ROOT_DIRNAME

GLOBAL_STORE_ENV = "WORKBAY_GLOBAL_STORE_ROOT"
REPO_CONFIG_RELPATH = Path(RUNTIME_ROOT_DIRNAME) / "config.toml"
REPO_CONFIG_SCHEMA_VERSION = 1

CANONICAL_HARNESS_KEYS: tuple[str, ...] = (
    "agy-cli",
    "claude-code",
    "codex",
    "cursor",
    "grok",
    "vscode",
)
HARNESS_KEY_ALIASES: Mapping[str, str] = {
    "agy": "agy-cli",
    "antigravity": "agy-cli",
    "claude": "claude-code",
    "copilot": "vscode",
}
VALID_LAYOUT_MODES: frozenset[str] = frozenset({"legacy", "consolidated"})
VALID_STORE_MODES: frozenset[str] = frozenset({"repo_local", "global_versioned"})

_SHA256_RE = re.compile(r"^[0-9a-f]{64}$")
_SAFE_VERSION_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._+-]{0,63}$")
_IGNORED_TREE_NAMES: frozenset[str] = frozenset({"__pycache__", ".DS_Store"})
_REPO_CONFIG_KEYS = frozenset(
    {"schema_version", "workbay_version", "payload_sha256", "harnesses", "layout_mode", "store_mode"}
)


class InvalidHarnessError(ValueError):
    """Raised when an unknown or empty harness selector is supplied."""

    def __init__(self, token: str) -> None:
        self.token = token
        valid = ", ".join(CANONICAL_HARNESS_KEYS)
        super().__init__(f"unknown harness {token!r}; valid harnesses: {valid}")


class RepoConfigError(ValueError):
    """Raised when ``.workbay/config.toml`` or its destination is invalid."""

    def __init__(self, reason: str) -> None:
        self.reason = reason
        super().__init__(f"invalid .workbay/config.toml: {reason}")

    @classmethod
    def invalid_field(cls, field: str, value: object) -> RepoConfigError:
        return cls(f"invalid {field}={value!r}")

    @classmethod
    def wrong_type(cls, field: str, expected: str) -> RepoConfigError:
        return cls(f"{field} must be {expected}")

    @classmethod
    def malformed_toml(cls, exc: Exception) -> RepoConfigError:
        return cls(f"malformed TOML: {exc}")

    @classmethod
    def unknown_keys(cls, keys: set[str]) -> RepoConfigError:
        return cls(f"unknown top-level keys: {', '.join(map(repr, sorted(keys)))}")

    @classmethod
    def missing_field(cls, field: str) -> RepoConfigError:
        return cls(f"{field} is required")

    @classmethod
    def invalid_harnesses(cls, exc: InvalidHarnessError) -> RepoConfigError:
        return cls(f"harnesses: {exc}")

    @classmethod
    def unsafe_path(cls, path: Path, reason: str) -> RepoConfigError:
        return cls(f"{path}: {reason}")


class ReleaseStoreIntegrityError(ValueError):
    """Raised when a global release fails digest verification or containment."""

    def __init__(self, reason: str) -> None:
        self.reason = reason
        super().__init__(f"global release store integrity error: {reason}")

    @classmethod
    def unsafe_version(cls, version: str) -> ReleaseStoreIntegrityError:
        return cls(f"unsafe version token {version!r}")

    @classmethod
    def invalid_digest(cls, digest: str) -> ReleaseStoreIntegrityError:
        return cls(f"invalid sha256 digest {digest!r}")

    @classmethod
    def missing_directory(cls, root: Path) -> ReleaseStoreIntegrityError:
        return cls(f"release source is not a directory: {root}")

    @classmethod
    def escaping_symlink(cls, rel: str) -> ReleaseStoreIntegrityError:
        return cls(f"symlink escapes release root: {rel}")

    @classmethod
    def digest_mismatch(cls, label: object, expected: str, actual: str) -> ReleaseStoreIntegrityError:
        return cls(f"digest mismatch at {label}: expected {expected}, got {actual}")


@dataclass(frozen=True)
class RepoWorkbayConfig:
    """Pinned per-repo WorkBay configuration stored in ``.workbay/config.toml``."""

    workbay_version: str
    payload_sha256: str = ""
    harnesses: tuple[str, ...] = CANONICAL_HARNESS_KEYS
    layout_mode: str = "consolidated"
    store_mode: str = "global_versioned"
    schema_version: int = REPO_CONFIG_SCHEMA_VERSION

    def __post_init__(self) -> None:
        if self.schema_version != REPO_CONFIG_SCHEMA_VERSION:
            raise RepoConfigError.invalid_field("schema_version", self.schema_version)
        if not self.workbay_version or not _SAFE_VERSION_RE.match(self.workbay_version):
            raise RepoConfigError.invalid_field("workbay_version", self.workbay_version)
        if self.payload_sha256 and not _SHA256_RE.match(self.payload_sha256):
            raise RepoConfigError.invalid_field("payload_sha256", self.payload_sha256)
        if self.layout_mode not in VALID_LAYOUT_MODES:
            raise RepoConfigError.invalid_field("layout_mode", self.layout_mode)
        if self.store_mode not in VALID_STORE_MODES:
            raise RepoConfigError.invalid_field("store_mode", self.store_mode)
        normalized = parse_harnesses_spec(self.harnesses) if self.harnesses else ()
        object.__setattr__(self, "harnesses", normalized)


@dataclass(frozen=True)
class GlobalReleaseReceipt:
    """Result of hydrating or reusing a pinned immutable global release."""

    version: str
    sha256: str
    path: Path
    status: Literal["hydrated", "reused"]


def normalize_harness_key(raw: str) -> str:
    """Normalize a harness name or alias to its canonical key; fail closed."""
    token = raw.strip().lower()
    if not token:
        raise InvalidHarnessError(raw)
    canonical = HARNESS_KEY_ALIASES.get(token, token)
    if canonical not in CANONICAL_HARNESS_KEYS:
        raise InvalidHarnessError(raw)
    return canonical


def parse_harnesses_spec(spec: str | Sequence[str] | None) -> tuple[str, ...]:
    """Parse ``--harnesses`` / config harness lists into sorted canonical keys.

    * ``None`` or ``"all"`` returns all :data:`CANONICAL_HARNESS_KEYS`.
    * ``"none"`` returns ``()`` (pure CLI / agent-agnostic minimal repo).
    * A comma-separated string or sequence returns deduplicated canonical keys
      in :data:`CANONICAL_HARNESS_KEYS` order; any unknown token fails closed.
    """
    if spec is None:
        return CANONICAL_HARNESS_KEYS
    if isinstance(spec, str):
        stripped = spec.strip()
        lowered = stripped.lower()
        if lowered == "all":
            return CANONICAL_HARNESS_KEYS
        if lowered == "none":
            return ()
        if not stripped:
            raise InvalidHarnessError(spec)
        raw_items = [part.strip() for part in stripped.split(",")]
    else:
        raw_items = [str(part).strip() for part in spec]
        if not raw_items:
            return ()
        if len(raw_items) == 1 and raw_items[0].lower() == "all":
            return CANONICAL_HARNESS_KEYS
        if len(raw_items) == 1 and raw_items[0].lower() == "none":
            return ()

    selected: set[str] = set()
    for item in raw_items:
        selected.add(normalize_harness_key(item))
    return tuple(key for key in CANONICAL_HARNESS_KEYS if key in selected)


def global_store_root(environ: Mapping[str, str] | None = None) -> Path:
    """Resolve the global versioned release store root lexically (no FS probes)."""
    env = os.environ if environ is None else environ
    override = env.get(GLOBAL_STORE_ENV, "").strip()
    if override:
        return Path(override).expanduser()
    return Path.home() / RUNTIME_ROOT_DIRNAME / "releases"


def release_dir(version: str, sha256: str, *, store_root: Path | None = None) -> Path:
    """Compute ``<store_root>/<version>-<sha256>`` with strict token validation."""
    if not _SAFE_VERSION_RE.match(version):
        raise ReleaseStoreIntegrityError.unsafe_version(version)
    if not _SHA256_RE.match(sha256):
        raise ReleaseStoreIntegrityError.invalid_digest(sha256)
    root = global_store_root() if store_root is None else Path(store_root).expanduser()
    return root / f"{version}-{sha256}"


def _tree_entry_ignored(name: str) -> bool:
    return name in _IGNORED_TREE_NAMES or name.endswith(".pyc")


def compute_tree_sha256(root: Path) -> str:
    """Compute a deterministic SHA-256 digest over all files under ``root``.

    Ignores transient bytecode/macOS metadata (``__pycache__``, ``*.pyc``,
    ``.DS_Store``) and refuses symlinks that escape ``root``.
    """
    resolved_root = root.resolve()
    if not resolved_root.is_dir():
        raise ReleaseStoreIntegrityError.missing_directory(root)

    hasher = hashlib.sha256()
    hasher.update(b"workbay-release-tree-v1\0")

    entries: list[tuple[str, Path]] = []
    for current, dirnames, filenames in os.walk(resolved_root, followlinks=False):
        dirnames[:] = sorted(d for d in dirnames if not _tree_entry_ignored(d))
        cur_path = Path(current)
        for name in sorted(filenames):
            if _tree_entry_ignored(name):
                continue
            full = cur_path / name
            rel = full.relative_to(resolved_root).as_posix()
            entries.append((rel, full))
        for dname in dirnames:
            dpath = cur_path / dname
            if dpath.is_symlink():
                rel = dpath.relative_to(resolved_root).as_posix()
                entries.append((rel, dpath))

    entries.sort(key=lambda item: item[0])
    for rel, full in entries:
        if full.is_symlink():
            target_text = os.readlink(full)
            resolved_target = (full.parent / target_text).resolve()
            try:
                resolved_target.relative_to(resolved_root)
            except ValueError as exc:
                raise ReleaseStoreIntegrityError.escaping_symlink(rel) from exc
            hasher.update(f"L\0{rel}\0{target_text}\0".encode())
            continue
        data = full.read_bytes()
        hasher.update(f"F\0{rel}\0{len(data)}\0".encode())
        hasher.update(data)
        hasher.update(b"\0")

    return hasher.hexdigest()


def verify_global_release(release_path: Path, expected_sha256: str) -> str:
    """Verify an existing global release directory matches ``expected_sha256``."""
    if not _SHA256_RE.match(expected_sha256):
        raise ReleaseStoreIntegrityError.invalid_digest(expected_sha256)
    actual = compute_tree_sha256(release_path)
    if actual != expected_sha256:
        raise ReleaseStoreIntegrityError.digest_mismatch(release_path, expected_sha256, actual)
    return actual


def _chmod_readonly_tree(root: Path) -> None:
    """Mark files and directories under ``root`` read-only while preserving exec bits."""
    dirs: list[Path] = []
    for current, dirnames, filenames in os.walk(root, followlinks=False):
        cur_path = Path(current)
        dirs.append(cur_path)
        for name in filenames:
            fpath = cur_path / name
            if fpath.is_symlink():
                continue
            mode = stat.S_IMODE(fpath.stat().st_mode)
            ro_mode = (mode & ~0o222) | 0o444
            fpath.chmod(ro_mode)
        for dname in dirnames:
            dpath = cur_path / dname
            if not dpath.is_symlink():
                dirs.append(dpath)
    for dpath in reversed(dirs):
        dpath.chmod(0o555)


def _rmtree_force(path: Path) -> None:
    """Remove a directory tree that may contain read-only files/dirs."""
    if not path.exists():
        return
    for current, dirnames, filenames in os.walk(path, followlinks=False):
        cur_path = Path(current)
        cur_path.chmod(0o755)
        for dname in dirnames:
            dpath = cur_path / dname
            if not dpath.is_symlink():
                dpath.chmod(0o755)
        for fname in filenames:
            fpath = cur_path / fname
            if not fpath.is_symlink():
                fpath.chmod(0o644)
    shutil.rmtree(path)


def ensure_global_release(
    version: str,
    source_dir: Path,
    *,
    store_root: Path | None = None,
    expected_sha256: str | None = None,
) -> GlobalReleaseReceipt:
    """Hydrate or reuse an immutable global release directory with SHA-256 verification."""
    actual_sha256 = compute_tree_sha256(source_dir)
    if expected_sha256 is not None and actual_sha256 != expected_sha256:
        raise ReleaseStoreIntegrityError.digest_mismatch(version, expected_sha256, actual_sha256)

    dest = release_dir(version, actual_sha256, store_root=store_root)
    if dest.exists():
        verify_global_release(dest, actual_sha256)
        return GlobalReleaseReceipt(
            version=version,
            sha256=actual_sha256,
            path=dest,
            status="reused",
        )

    dest.parent.mkdir(parents=True, exist_ok=True)
    stage_dir = Path(tempfile.mkdtemp(prefix=f".stage-{version}-", dir=dest.parent))
    try:
        shutil.copytree(
            source_dir,
            stage_dir,
            symlinks=True,
            dirs_exist_ok=True,
            ignore=shutil.ignore_patterns("__pycache__", "*.pyc", ".DS_Store"),
        )
        verify_global_release(stage_dir, actual_sha256)
        _chmod_readonly_tree(stage_dir)
        # Keep the top-level stage dir writable across os.rename on macOS/POSIX,
        # then lock it read-only immediately after publication.
        stage_dir.chmod(0o755)
        try:
            os.rename(stage_dir, dest)
        except OSError:
            # Concurrent hydrator won the race: verify winner and discard stage.
            if dest.exists():
                verify_global_release(dest, actual_sha256)
                return GlobalReleaseReceipt(
                    version=version,
                    sha256=actual_sha256,
                    path=dest,
                    status="reused",
                )
            raise
        dest.chmod(0o555)
    finally:
        _rmtree_force(stage_dir)

    return GlobalReleaseReceipt(
        version=version,
        sha256=actual_sha256,
        path=dest,
        status="hydrated",
    )


def parse_repo_config(text: str) -> RepoWorkbayConfig:
    """Parse and validate a ``.workbay/config.toml`` document."""
    try:
        raw = tomllib.loads(text)
    except tomllib.TOMLDecodeError as exc:
        raise RepoConfigError.malformed_toml(exc) from exc

    if not isinstance(raw, dict):
        raise RepoConfigError.wrong_type("document", "a TOML table")

    schema_version = raw.get("schema_version")
    if not isinstance(schema_version, int) or isinstance(schema_version, bool):
        raise RepoConfigError.wrong_type("schema_version", "an integer")
    if schema_version != REPO_CONFIG_SCHEMA_VERSION:
        raise RepoConfigError.invalid_field("schema_version", schema_version)
    unknown_keys = raw.keys() - _REPO_CONFIG_KEYS
    if unknown_keys:
        raise RepoConfigError.unknown_keys(unknown_keys)

    workbay_version = raw.get("workbay_version")
    if not isinstance(workbay_version, str):
        raise RepoConfigError.wrong_type("workbay_version", "a string")

    payload_sha256 = raw.get("payload_sha256", "")
    if not isinstance(payload_sha256, str):
        raise RepoConfigError.wrong_type("payload_sha256", "a string")

    if "harnesses" not in raw:
        raise RepoConfigError.missing_field("harnesses")
    harnesses_raw = raw["harnesses"]
    if not (
        isinstance(harnesses_raw, str)
        or (isinstance(harnesses_raw, list) and all(isinstance(item, str) for item in harnesses_raw))
    ):
        raise RepoConfigError.wrong_type("harnesses", "a list of harness keys or string")
    try:
        harnesses = parse_harnesses_spec(harnesses_raw)
    except InvalidHarnessError as exc:
        raise RepoConfigError.invalid_harnesses(exc) from exc

    layout_mode = raw.get("layout_mode", "consolidated")
    if not isinstance(layout_mode, str):
        raise RepoConfigError.wrong_type("layout_mode", "a string")

    store_mode = raw.get("store_mode", "global_versioned")
    if not isinstance(store_mode, str):
        raise RepoConfigError.wrong_type("store_mode", "a string")

    return RepoWorkbayConfig(
        schema_version=schema_version,
        workbay_version=workbay_version,
        payload_sha256=payload_sha256,
        harnesses=harnesses,
        layout_mode=layout_mode,
        store_mode=store_mode,
    )


def render_repo_config(config: RepoWorkbayConfig) -> str:
    """Render a deterministic canonical ``.workbay/config.toml`` string."""
    harness_items = ", ".join(f'"{key}"' for key in config.harnesses)
    lines = [
        "# WorkBay repository configuration (managed by workbay install).",
        f"schema_version = {config.schema_version}",
        f'workbay_version = "{config.workbay_version}"',
        f'payload_sha256 = "{config.payload_sha256}"',
        f'layout_mode = "{config.layout_mode}"',
        f'store_mode = "{config.store_mode}"',
        f"harnesses = [{harness_items}]",
        "",
    ]
    return "\n".join(lines)


def read_repo_config(target: Path) -> RepoWorkbayConfig | None:
    """Read and validate ``<target>/.workbay/config.toml`` if present."""
    path = Path(target) / REPO_CONFIG_RELPATH
    if not path.is_file():
        return None
    return parse_repo_config(path.read_text(encoding="utf-8"))


def _check_repo_config_component(path: Path, *, directory: bool = False, dir_fd: int | None = None) -> None:
    if dir_fd is not None and not os.path.samestat(path.parent.lstat(), os.fstat(dir_fd)):
        raise RepoConfigError.unsafe_path(path.parent, "config directory changed during write")
    try:
        mode = os.lstat(path if dir_fd is None else path.name, dir_fd=dir_fd).st_mode
    except FileNotFoundError:
        return
    if stat.S_ISLNK(mode):
        raise RepoConfigError.unsafe_path(path, "symlinks are refused")
    if stat.S_IFMT(mode) != (stat.S_IFDIR if directory else stat.S_IFREG):
        expected = "directory" if directory else "regular file"
        raise RepoConfigError.unsafe_path(path, f"must be a {expected}")


def validate_repo_config_path(target: Path) -> Path:
    """Return the config destination after checking both managed path components."""
    path = Path(target) / REPO_CONFIG_RELPATH
    _check_repo_config_component(path.parent, directory=True)
    _check_repo_config_component(path)
    return path


def write_repo_config(target: Path, config: RepoWorkbayConfig) -> Path:
    """Atomically replace repo config, syncing its contents and directory."""
    path = validate_repo_config_path(target)
    content = render_repo_config(config)
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        # Keep the staging write and rename anchored to this directory.
        dir_fd = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    except OSError as exc:
        if exc.errno in (errno.EEXIST, errno.ELOOP, errno.ENOTDIR):
            raise RepoConfigError.unsafe_path(path.parent, "expected a directory without symlinks") from exc
        raise
    try:
        tmp_name = f".{path.name}.{secrets.token_hex(16)}"
        fd = os.open(tmp_name, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600, dir_fd=dir_fd)
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as handle:
                handle.write(content)
                handle.flush()
                os.fsync(handle.fileno())
            _check_repo_config_component(path, dir_fd=dir_fd)
            os.replace(tmp_name, path.name, src_dir_fd=dir_fd, dst_dir_fd=dir_fd)
        except BaseException:
            with suppress(FileNotFoundError):
                os.unlink(tmp_name, dir_fd=dir_fd)
            raise
        os.fsync(dir_fd)
    finally:
        os.close(dir_fd)
    return path
