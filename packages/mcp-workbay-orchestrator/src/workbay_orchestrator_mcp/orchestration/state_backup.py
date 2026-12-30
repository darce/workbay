"""Rotate verified WorkBay snapshots in a private, repository-owned directory."""

import argparse
import fcntl
import json
import os
import re
import shutil
import stat
from contextlib import suppress
from datetime import UTC, datetime
from pathlib import Path

from .state_transfer import StateTransferError, create_snapshot, verify_snapshot

_SNAPSHOT = re.compile(r"snapshot-([0-9]{6,})-[0-9]{8}T[0-9]{6}Z")
_DIRECTORY = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW


def _leftover(name: str) -> bool:
    return name in {".partial", ".removing"} or name.startswith("..partial.tmp-")


def _check_location(directory: Path, repo: Path | None) -> None:
    if not directory.is_absolute() or ".." in directory.parts:
        raise StateTransferError("dir_invalid", "expected an absolute backup directory")
    real = directory.resolve()
    if any(_SNAPSHOT.fullmatch(part) or _leftover(part) for part in real.parts):
        raise StateTransferError("dir_invalid", f"inside a managed directory: {real}")
    if repo is not None and (real.is_relative_to(repo) or repo.is_relative_to(real)):
        raise StateTransferError("dir_invalid", f"backup and repository overlap: {real}")


def _mkdir(directory: Path) -> None:
    try:
        directory.mkdir(mode=0o700)
    except FileNotFoundError:
        _mkdir(directory.parent)
        _mkdir(directory)
    except FileExistsError:
        if not stat.S_ISDIR(directory.stat().st_mode):
            raise StateTransferError("dir_invalid", str(directory)) from None
    else:
        # Restore owner bits stripped by a restrictive umask, only for new directories.
        directory.chmod(0o700, follow_symlinks=False)


def _open_directory(directory: Path, prepare: bool) -> int:
    try:
        if prepare:
            _mkdir(directory)
        info = directory.lstat()
        if not stat.S_ISDIR(info.st_mode) or stat.S_IMODE(info.st_mode) != 0o700:
            raise StateTransferError("dir_invalid", str(directory))
        return os.open(directory, _DIRECTORY)
    except FileNotFoundError as exc:
        if prepare:
            raise
        raise StateTransferError("not_prepared", str(directory)) from exc
    except NotADirectoryError as exc:
        raise StateTransferError("dir_invalid", str(directory)) from exc


def _check_identity(fd: int, directory: Path) -> None:
    try:
        if os.path.samestat(os.fstat(fd), directory.lstat()):
            return
    except FileNotFoundError:
        pass
    raise StateTransferError("dir_changed", str(directory))


def _read_owner(fd: int) -> Path | None:
    try:
        info = os.stat("owner", dir_fd=fd, follow_symlinks=False)
    except FileNotFoundError:
        return None
    if not stat.S_ISREG(info.st_mode) or not info.st_mode & stat.S_IRUSR:
        raise StateTransferError("owner_invalid", "expected a readable regular owner file")
    flags = os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK
    with os.fdopen(os.open("owner", flags, dir_fd=fd), "rb") as stream:
        data = stream.read(65537)
    if len(data) > 65536 or not re.fullmatch(rb"/[^\r\n\x00]*\n", data):
        raise StateTransferError("owner_invalid", "expected one absolute path and newline")
    return Path(os.fsdecode(data[:-1]))


def _sync_parents(directory: Path) -> None:
    # A previous prepare may have created any part of the path without syncing it.
    for parent in directory.resolve(strict=True).parents:
        if not os.access(parent, os.W_OK):
            break
        fd = os.open(parent, _DIRECTORY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)


def _write_owner(fd: int, repo: Path) -> None:
    with suppress(FileNotFoundError):
        os.unlink(".owner.tmp", dir_fd=fd)
    flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW
    with os.fdopen(os.open(".owner.tmp", flags, 0o600, dir_fd=fd), "wb") as stream:
        os.fchmod(stream.fileno(), 0o600)
        stream.write(os.fsencode(repo) + b"\n")
        stream.flush()
        os.fsync(stream.fileno())
    os.replace(".owner.tmp", "owner", src_dir_fd=fd, dst_dir_fd=fd)
    os.fsync(fd)


def _snapshots(fd: int, names: list[str]) -> list[tuple[int, str]]:
    result = []
    for name in names:
        if match := _SNAPSHOT.fullmatch(name):
            if not stat.S_ISDIR(os.stat(name, dir_fd=fd, follow_symlinks=False).st_mode):
                raise StateTransferError("dir_invalid", f"invalid snapshot: {name}")
            result.append((int(match[1]), name))
    return sorted(result)


def _remove(fd: int, name: str) -> None:
    if stat.S_ISDIR(os.stat(name, dir_fd=fd, follow_symlinks=False).st_mode):
        shutil.rmtree(name, dir_fd=fd)
    else:
        os.unlink(name, dir_fd=fd)


def _rotate(fd: int, directory: Path, repo: Path, names: list[str], keep: int) -> dict:
    snapshots = _snapshots(fd, names)
    for name in names:
        if _leftover(name):
            if name == ".removing":
                os.fsync(fd)
            _remove(fd, name)

    number = snapshots[-1][0] + 1 if snapshots else 1
    final = f"snapshot-{number:06d}-{datetime.now(UTC):%Y%m%dT%H%M%SZ}"
    partial = directory / ".partial"
    try:
        create_snapshot(repo=repo, out=partial)
        _check_identity(fd, directory)
        problems = verify_snapshot(partial)
        if problems:
            raise StateTransferError("verify_failed", json.dumps(problems[:3]))
        _check_identity(fd, directory)
        # state_transfer syncs the contents. Sync the verified directory before publication.
        partial_fd = os.open(".partial", _DIRECTORY, dir_fd=fd)
        try:
            os.fsync(partial_fd)
        finally:
            os.close(partial_fd)
        os.rename(".partial", final, src_dir_fd=fd, dst_dir_fd=fd)
    except BaseException:
        with suppress(OSError):
            _remove(fd, ".partial")
        raise

    os.fsync(fd)
    removed = []
    try:
        for _, name in snapshots[: max(0, len(snapshots) + 1 - keep)]:
            os.rename(name, ".removing", src_dir_fd=fd, dst_dir_fd=fd)
            os.fsync(fd)
            _remove(fd, ".removing")
            removed.append(name)
        if removed:
            os.fsync(fd)
    except OSError as exc:
        raise StateTransferError("prune_failed", f"created {final}; removal failed: {exc}") from exc
    return {"snapshot": final, "removed": removed}


def _execute(args: argparse.Namespace) -> dict:
    if args.command != "status" and not args.repo:
        raise StateTransferError("repo_invalid", "empty repository path")
    directory = Path(args.dir)
    repo = Path(args.repo).resolve(strict=True) if args.command != "status" else None
    if repo is not None and (not repo.is_dir() or "\n" in str(repo) or "\r" in str(repo)):
        raise StateTransferError("repo_invalid", str(repo))
    _check_location(directory, repo)
    prepare = args.command == "prepare"
    fd = _open_directory(directory, prepare)
    try:
        if args.command != "status":
            try:
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError as exc:
                raise StateTransferError("busy", str(directory)) from exc

        info = os.fstat(fd)
        if info.st_uid != os.geteuid() or stat.S_IMODE(info.st_mode) != 0o700:
            raise StateTransferError("dir_invalid", "expected own directory with mode 0700")
        _check_identity(fd, directory)
        names = os.listdir(fd)
        owner = _read_owner(fd)
        if owner is None:
            if "owner" in names:
                raise StateTransferError("io_failed", "owner disappeared during inspection")
            if not prepare:
                raise StateTransferError("not_prepared", str(directory))
            if set(names) - {".owner.tmp"}:
                raise StateTransferError("owner_missing", str(directory))
            _sync_parents(directory)
            _write_owner(fd, repo)
            return {}
        if repo is not None and owner != repo:
            raise StateTransferError("other_repository", str(owner))
        if prepare:
            os.fsync(fd)
            return {}
        if args.command == "run":
            return _rotate(fd, directory, repo, names, args.keep)
        _check_location(directory, owner.resolve())
        # Unlocked status can race with a snapshot being renamed for pruning.
        for attempt in range(3):
            try:
                snapshots = _snapshots(fd, names)
                break
            except FileNotFoundError:
                if attempt == 2:
                    raise
                names = os.listdir(fd)
        return {"repo": str(owner), "snapshots": len(snapshots), "newest": snapshots[-1][1] if snapshots else None}
    finally:
        os.close(fd)


class _Parser(argparse.ArgumentParser):
    def error(self, message: str) -> None:
        raise StateTransferError("usage", message)


def _parse(argv: list[str] | None) -> argparse.Namespace:
    parser = _Parser(add_help=False, allow_abbrev=False)
    commands = parser.add_subparsers(dest="command", required=True)
    for name in ("prepare", "run", "status"):
        command = commands.add_parser(name, add_help=False, allow_abbrev=False)
        command.add_argument("--dir", required=True)
        if name != "status":
            command.add_argument("--repo", required=True)
        if name == "run":
            command.add_argument("--keep", required=True, type=int)
    args = parser.parse_args(argv)
    if args.command == "run" and not 1 <= args.keep <= 1000:
        parser.error("--keep must be between 1 and 1000")
    return args


def main(argv: list[str] | None = None) -> int:
    try:
        result = {"ok": True, **_execute(_parse(argv))}
    except StateTransferError as exc:
        result = {"ok": False, "code": exc.code, "detail": exc.detail}
    except (OSError, ValueError, RuntimeError) as exc:
        result = {"ok": False, "code": "io_failed", "detail": str(exc)}
    print(json.dumps(result))
    return 0 if result["ok"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
