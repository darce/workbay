"""Install an observe-only orchestrator and a timer that backs up repository state.

After a failure, fix the cause and run the same command again.
Starting with the host requires account lingering (loginctl enable-linger).
"""

import argparse
import fcntl
import hashlib
import os
import re
import subprocess
import sys
from pathlib import Path

MODULE = "workbay_orchestrator_mcp.orchestration"
HEADER = "# WorkBay writes this file. Put your own settings in a drop-in.\n"


def _systemctl(*args: str) -> None:
    env = os.environ.copy()
    env["XDG_RUNTIME_DIR"] = env.get("XDG_RUNTIME_DIR") or f"/run/user/{os.getuid()}"
    subprocess.run(["systemctl", "--user", *args], check=True, timeout=60, env=env)


def _write(path: Path, content: str) -> None:
    temp = path.with_name("." + path.name)
    temp.unlink(missing_ok=True)
    with temp.open("x") as stream:
        stream.write(HEADER + content)
        stream.flush()
        os.fsync(stream.fileno())
    temp.replace(path)


def _install(args: argparse.Namespace, repo: Path, service: Path, backup: Path, timer: Path) -> None:
    if not repo.is_dir():
        raise ValueError(f"Not a repository directory: {repo}")
    for path in (args.repo, str(repo), args.backup_dir, sys.executable):
        if not re.fullmatch(r"/[A-Za-z0-9._@+=:,/-]*", path):
            raise ValueError(f"Expected an absolute systemd-safe path: {path!r}")
    if args.task is not None and not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._-]*", args.task):
        raise ValueError("Invalid task reference")

    python = [sys.executable, "-I", "-m"]
    module = f"{MODULE}.state_backup"
    paths = ["--dir", args.backup_dir, "--repo", str(repo)]
    subprocess.run([*python, module, "prepare", *paths], check=True, timeout=60)

    task = f" --task-ref {args.task}" if args.task else ""
    _write(
        service,
        f"""[Unit]
Description=WorkBay orchestrator for {repo}

[Service]
Type=exec
WorkingDirectory={repo}
ExecStart={" ".join(python)} {MODULE}.orchestrator_daemon run --orchestrator-root {repo}{task} --dry-run
Restart=always
RestartSec=60
KillSignal=SIGINT
TimeoutStopSec=15
MemoryMax=1G
TasksMax=256
UMask=0077

[Install]
WantedBy=default.target
""",
    )
    _write(
        backup,
        f"""[Unit]
Description=WorkBay state backup for {repo}

[Service]
Type=oneshot
ExecStart={" ".join(python)} {module} run {" ".join(paths)} --keep {args.keep}
TimeoutStartSec=1800
MemoryMax=1G
Nice=10
IOSchedulingClass=idle
UMask=0077
""",
    )
    _write(
        timer,
        f"""[Unit]
Description=Schedule WorkBay state backups for {repo}

[Timer]
OnActiveSec=10min
OnUnitInactiveSec={args.hours}h

[Install]
WantedBy=timers.target
""",
    )
    _systemctl("daemon-reload")
    _systemctl("enable", service.name, timer.name)
    _systemctl("restart", service.name, timer.name)


def _apply(args: argparse.Namespace, folder: Path) -> None:
    if not Path(args.repo).is_absolute():
        raise ValueError(f"Expected an absolute repository path: {args.repo!r}")
    repo = Path(args.repo).resolve()
    label = re.sub(r"[^A-Za-z0-9._-]", "_", repo.name)[:60]
    digest = hashlib.sha256(str(repo).encode()).hexdigest()[:12]
    name = f"workbay-orchestrator-{label}-{digest}"
    service = folder / f"{name}.service"
    backup = folder / f"{name}-backup.service"
    timer = folder / f"{name}-backup.timer"
    if args.command == "install":
        _install(args, repo, service, backup, timer)
    else:
        existing = [unit.name for unit in (service, timer) if unit.exists()]
        if existing:
            _systemctl("disable", "--now", *existing)
        for unit in (service, backup, timer):
            unit.unlink(missing_ok=True)
        _systemctl("daemon-reload")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    commands = parser.add_subparsers(dest="command", required=True)
    install = commands.add_parser("install", allow_abbrev=False)
    install.add_argument("--repo", required=True)
    install.add_argument("--backup-dir", required=True)
    install.add_argument("--keep", type=int, choices=range(1, 31), default=3)
    install.add_argument("--hours", type=int, choices=range(1, 25), default=6)
    install.add_argument("--task", metavar="REF", help="Required when the repository has several task manifests.")
    remove = commands.add_parser("remove", allow_abbrev=False)
    remove.add_argument("--repo", required=True)
    try:
        args = parser.parse_args()
        folder = Path(os.environ.get("XDG_CONFIG_HOME") or Path.home() / ".config") / "systemd/user"
        folder.mkdir(parents=True, exist_ok=True)
        fd = os.open(folder, os.O_DIRECTORY)
        try:
            try:
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError as exc:
                raise RuntimeError(f"Unit directory busy: {folder}") from exc
            _apply(args, folder)
        finally:
            os.close(fd)
    except (OSError, ValueError, RuntimeError, subprocess.SubprocessError) as exc:
        print(f"{exc}. Remove the cause and run the same command again.", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
