"""Single-request VM endpoint for the WorkBay remote CBM bridge."""

from __future__ import annotations

import base64
import fcntl
import json
import os
import pwd
import re
import shutil
import subprocess
import sys
import time
import uuid
from contextlib import contextmanager
from pathlib import Path

from .remote_cbm import ERRORS, MAX_BYTES, REFRESH_INTERVAL, checked, config, project, refuse

INDEX_TIMEOUT = 600
COMMAND_TIMEOUT = 30
LOCK_TIMEOUT = 30


class MissingProject(ValueError):
    """CBM explicitly reported the requested project absent."""


def invoke(base, tool, args):
    env = dict(
        PATH=os.defpath,
        HOME=pwd.getpwuid(os.getuid()).pw_dir,
        CBM_ALLOWED_ROOT=str(base / "repos"),
        CBM_WORKERS="2",
    )
    binary = base / "binaries/codebase-memory-mcp"

    def run(*argv):
        return subprocess.run(  # noqa: S603 - pinned binary and validated tool
            [binary, *argv],
            cwd=base,
            env=env,
            capture_output=True,
            timeout=INDEX_TIMEOUT if tool == "index_repository" else COMMAND_TIMEOUT,
            check=False,
            text=True,
        )

    version = run("--version")
    if version.returncode or version.stdout.strip() != "codebase-memory-mcp 0.13.0":
        refuse("unexpected CBM version")
    reply = run("cli", "--json", tool, json.dumps(args))
    result = json.loads(reply.stdout)
    if not isinstance(result, dict) or result.get("error") or reply.returncode not in (0, 1):
        refuse("CBM command failed")
    content = result.get("content")
    if not isinstance(content, list) or len(content) != 1 or content[0]["type"] != "text":
        refuse("invalid CBM response")
    data = json.loads(content[0]["text"])
    if "structuredContent" not in result or json.dumps(data, sort_keys=True) != json.dumps(
        result["structuredContent"], sort_keys=True
    ):
        refuse("inconsistent CBM response")
    if (
        result.get("isError") is True
        and isinstance(data, dict)
        and (
            (
                tool == "index_status"
                and data.get("error") == "project not found or not indexed"
                and data.get("project", args["project"]) == args["project"]
                and "root_path" not in data
                and "status" not in data
            )
            or (tool == "delete_project" and data == {"project": args["project"], "status": "not_found"})
        )
    ):
        raise MissingProject(args["project"])
    if reply.returncode or result.get("isError", False) is not False:
        refuse("CBM command failed")
    return data


def identity(repo):
    return str(repo)[1:].replace("/", "-")


def verify(base, repo):
    pinned = identity(repo)
    status = invoke(base, "index_status", {"project": pinned, "format": "json"})
    if (
        not isinstance(status, dict)
        or status.get("status") != "ready"
        or status.get("project") != pinned
        or status.get("root_path") != str(repo)
    ):
        refuse("index not ready")
    metadata = status.get("git") or {}
    if not isinstance(metadata, dict) or metadata.get("head_sha") not in (None, "", repo.name.split("-")[0]):
        refuse("index revision mismatch")
    return status


def populate(root, files):
    if not isinstance(files, dict) or not files or len(files) > 100000:
        refuse("invalid snapshot")
    total = 0
    for name, data in files.items():
        if any(part in ("", ".", "..", ".git") for part in name.split("/")):
            refuse("invalid snapshot path")
        payload = base64.b64decode(data, validate=True)
        total += len(payload)
        if total > MAX_BYTES:
            refuse("snapshot too large")
        path = root / name
        path.parent.mkdir(parents=True, exist_ok=True)
        with path.open("xb") as stream:
            stream.write(payload)


def generation(root, name, *, allow_missing=False):
    if not isinstance(name, str) or not re.fullmatch(r"(?:[0-9a-f]{40}|[0-9a-f]{64})-[0-9a-f]{32}", name):
        refuse("invalid generation")
    repo = root / name
    if repo.resolve() != repo or (not repo.is_dir() and (not allow_missing or repo.exists())):
        refuse("invalid generation root")
    return repo


def history(root, ready):
    if ready.is_symlink():
        refuse("invalid pointer")
    if not ready.exists():
        if not (ready.parent / "building").exists() and root.exists() and any(root.iterdir()):
            refuse("unmanaged snapshot")
        return []
    names = json.loads(ready.read_text())
    if not isinstance(names, list) or not 1 <= len(names) <= 3 or len(set(names)) != len(names):
        refuse("invalid pointer")
    return [generation(root, name) for name in names]


def sync_state(state):
    fd = os.open(state, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def write_record(path, value, *, pruning=False):
    # All writers hold index.lock, so each record can reuse one temporary name.
    temporary = path.with_suffix(".tmp")
    with temporary.open("x") as stream:
        stream.write(value)
        stream.flush()
        if pruning:
            stamp = path.stat().st_mtime_ns
            os.utime(stream.fileno(), ns=(stamp, stamp))
        os.fsync(stream.fileno())
    temporary.replace(path)
    sync_state(path.parent)


def remove_record(path):
    path.unlink()
    sync_state(path.parent)


def point(ready, repos, *, pruning=False):
    write_record(ready, json.dumps([repo.name for repo in repos]), pruning=pruning)


def retire(base, repo):
    pinned = identity(repo)
    try:
        args = {"project": pinned, "format": "json"}
        status = invoke(base, "index_status", args)
        if not isinstance(status, dict) or status.get("project") != pinned or status.get("root_path") != str(repo):
            refuse("unconfirmed ownership")
        deleted = invoke(base, "delete_project", args)
    except MissingProject:
        pass
    else:
        if (
            not isinstance(deleted, dict)
            or deleted.get("status") != "deleted"
            or deleted.get("project") != pinned
            or deleted.get("root_path", str(repo)) != str(repo)
        ):
            refuse("unconfirmed retirement")
    if repo.exists():
        shutil.rmtree(repo)
    # Persist retirement before clearing the building record, even on retry.
    os.sync()


def record(pending, repo):
    write_record(pending, repo.name)


@contextmanager
def updating(ready):
    with (ready.parent / "lock").open("a") as lock:
        acquire(lock, fcntl.LOCK_EX, LOCK_TIMEOUT)
        yield


def recover(base, root, ready, repos):
    pending = ready.parent / "building"
    for path in (ready, pending):
        temporary = path.with_suffix(".tmp")
        if temporary.exists():
            remove_record(temporary)
    if pending.is_symlink():
        refuse("invalid build record")
    if pending.exists():
        candidate = generation(root, pending.read_text(), allow_missing=True)
        # A stop before pruning or after publication leaves a live pointer.
        if candidate not in repos:
            with updating(ready):
                retire(base, candidate)
        remove_record(pending)


def publish(base, root, ready, repos, sha, files, *, missing):
    pending = ready.parent / "building"
    root.mkdir(mode=0o700, parents=True, exist_ok=True)
    repo = root / f"{sha}-{uuid.uuid4().hex}"
    if os.path.lexists(repo):
        raise FileExistsError(repo)
    while len(repos) >= 2:
        victim = -1
        if missing:
            try:
                verify(base, repos[1])
            except MissingProject:
                victim = 1
            else:
                victim = 0
                missing = False
        retired = repos.pop(victim)
        record(pending, retired)
        with updating(ready):
            point(ready, repos, pruning=True)
            retire(base, retired)
        remove_record(pending)
    record(pending, repo)
    try:
        repo.mkdir(mode=0o700)
    except FileExistsError:
        # A collision after the initial check still grants no ownership.
        remove_record(pending)
        raise
    populate(repo, files)
    invoke(base, "index_repository", {"repo_path": str(repo), "mode": "fast"})
    verify(base, repo)
    # Persist the snapshot and index before publishing the ready pointer.
    os.sync()
    with updating(ready):
        point(ready, [repo, *repos])
    remove_record(pending)


def public_result(value, repo, pinned):
    """Reject mixed scopes even when a nested result carries the other ID."""
    internal = identity(repo)
    if isinstance(value, list):
        return [public_result(item, repo, pinned) for item in value]
    if isinstance(value, dict):
        result = {}
        for key, item in value.items():
            if identity(repo.parent.parent) + "-" in key or str(repo.parent.parent) + "/" in key:
                refuse("unscoped result key")
            if key.lower() in ("project", "project_id", "project_name", "projectid") or key.endswith("_project"):
                if item != internal:
                    refuse("foreign project")
                result[key] = pinned
            elif key in ("root_path", "repo_path"):
                if item != str(repo):
                    refuse("foreign root")
                result[key] = str(repo.parent)
            elif (
                key in ("file", "file_path", "path")
                and isinstance(item, str)
                and (".." in Path(item).parts or (item.startswith("/") and not item.startswith(str(repo) + "/")))
            ):
                refuse("foreign path")
            elif key in ("projects", "available_projects", "error", "errors", "isError") and item:
                refuse("unscoped response")
            else:
                result[key] = public_result(item, repo, pinned)
        return result
    if isinstance(value, str):
        if value == internal:
            return pinned
        if value.startswith(internal + "."):
            return pinned + value[len(internal) :]
        if value.startswith(str(repo) + "/"):
            return str(repo.parent) + value[len(str(repo)) :]
        if identity(repo.parent.parent) + "-" in value or str(repo.parent.parent) + "/" in value:
            refuse("foreign reference")
    return value


def acquire(lock, mode, timeout):
    deadline = time.monotonic() + timeout
    while True:
        try:
            fcntl.flock(lock, mode | fcntl.LOCK_NB)
        except BlockingIOError:
            if time.monotonic() >= deadline:
                refuse("busy")
            time.sleep(0.05)
        else:
            return


def pressure(base):
    try:
        usage = shutil.disk_usage(base)
    except OSError:
        return "disk"
    if usage.used * 100 >= 84 * (usage.used + usage.free):
        return "disk"
    try:
        data = Path("/proc/meminfo").read_text()
        match = re.search(r"^MemAvailable:[ \t]+([0-9]+)[ \t]+kB$", data, re.MULTILINE)
        if match and int(match[1]) >= 4 * 1024 * 1024:
            return None
    except (OSError, ValueError):
        return "memory"
    return "memory"


def build(base, root, ready, request):
    global_lock = ready.parent.parent / "index.lock"
    if global_lock.is_symlink():
        refuse("invalid index lock")
    refresh = request.get("refresh", False)
    sha = request["sha"]
    # Writers take index.lock then one repo lock. Readers take only the repo lock, preventing circular wait.
    with global_lock.open("a") as index_lock:
        if refresh:
            try:
                fcntl.flock(index_lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                return {"status": "deferred", "reason": "busy"}
        else:
            acquire(index_lock, fcntl.LOCK_EX, LOCK_TIMEOUT)
        # Both preflight and upload decide here. Only builders mutate ready.
        repos = history(root, ready)
        missing = False
        if repos:
            try:
                verify(base, repos[0])
            except MissingProject:
                missing = True
        recover(base, root, ready, repos)
        if repos and not missing and repos[0].name.startswith(sha + "-"):
            return {"status": "current"} if refresh else {"ready": sha}
        if refresh:
            reason = pressure(base)
            if reason:
                return {"status": "deferred", "reason": reason}
            if repos and not missing and time.time() - ready.stat().st_mtime < REFRESH_INTERVAL:
                return {"status": "deferred", "reason": "too_soon"}
            if "files" not in request:
                return {"status": "upload"}
        publish(base, root, ready, repos, sha, request["files"], missing=missing)
        return {"status": "published"} if refresh else {"ready": sha}


def handle(request):
    settings = config("remote-cbm-server.json")
    base = Path(settings["base"])
    slug, sha = request["slug"], request["sha"]
    pinned = project(settings["base"], slug)
    if (
        request["base"] != str(base)
        or slug not in settings["slugs"]
        or not isinstance(settings["slugs"], list)
        or base.resolve() != base
        or not re.fullmatch(r"[a-f0-9]{40}|[a-f0-9]{64}", sha)
    ):
        refuse("unapproved target")
    sync = "files" in request or "refresh" in request
    keys = {"files"} if "files" in request else set()
    if "refresh" in request:
        if request["refresh"] is not True:
            refuse("invalid request")
        keys.add("refresh")
    if not sync:
        keys = {"tool", "args"}
    if set(request) != keys | {"base", "slug", "sha"}:
        refuse("invalid request")
    if not sync:
        args = checked(request["tool"], request["args"], pinned)
    root = base / "repos" / slug
    state = base / "state" / slug
    if state.resolve() != state or root.resolve() != root:
        refuse("invalid VM root")
    if sync:
        state.mkdir(mode=0o700, parents=True, exist_ok=True)
    # The daemon is shared across slugs. Readers only need their slug lock.
    lock_path = state / "lock"
    if lock_path.is_symlink():
        refuse("invalid lock")
    ready = state / "ready"
    if sync:
        result = build(base, root, ready, request)
    else:
        with lock_path.open("r") as lock:
            acquire(lock, fcntl.LOCK_SH, LOCK_TIMEOUT)
            repos = history(root, ready)
            if not repos:
                refuse("stale snapshot")
            repo = repos[0]
            sha = repo.name.split("-")[0]
            status = verify(base, repo)
            if request["tool"] == "index_status":
                result = {"status": status["status"], "project": pinned}
            else:
                args["project"] = identity(repo)
                for key in ("qualified_name", "function_name"):
                    value = args.get(key, "")
                    if value.startswith(pinned + "."):
                        args[key] = identity(repo) + value[len(pinned) :]
                    elif value.startswith(identity(root.parent) + "-"):
                        refuse("foreign symbol")
                raw = invoke(base, request["tool"], {**args, "format": "json"})
                if not isinstance(raw, (dict, list)):
                    refuse("unstructured result")
                result = public_result(raw, repo, pinned)
    return {"project": pinned, "sha": sha, "result": result}


if __name__ == "__main__":
    try:
        os.umask(0o077)
        raw = sys.stdin.buffer.read(2 * MAX_BYTES + 1)
        if len(raw) > 2 * MAX_BYTES:
            refuse("oversized request")
        print(json.dumps(handle(json.loads(raw))))
    except ERRORS:
        sys.exit("Remote CBM request refused or unavailable")
