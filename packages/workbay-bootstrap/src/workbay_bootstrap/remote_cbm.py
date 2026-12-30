"""Opt-in remote CBM client. Sync and refresh export committed Git blobs."""

from __future__ import annotations

import base64
import json
import os
import re
import stat
import subprocess
import sys
import threading
import time
from contextlib import suppress
from dataclasses import dataclass
from pathlib import Path
from typing import Never

NAME = "workbay-remote-cbm"
LAUNCH = {"command": os.path.abspath(sys.executable), "args": ["-I", "-m", "workbay_bootstrap.remote_cbm", "mcp"]}
LEGACY_LAUNCH = {**LAUNCH, "command": "python3"}
GUIDANCE = (
    "For code search start with search_graph, then trace_path or get_code_snippet. "
    "The graph covers committed files only. Check local status and read dirty, "
    "untracked and excluded source directly. Use source search for gaps, stale "
    "or unavailable results and verify absence in source. When stale is true, read the changed files in source. "
    "Never conclude from the graph that something does not exist."
)
FIELDS = {
    "search_graph": {
        "name_pattern": str,
        "query": str,
        "label": str,
        "qn_pattern": str,
        "file_pattern": str,
        "limit": int,
        "offset": int,
    },
    "trace_path": {"function_name": str, "direction": str, "depth": int, "limit": int},
    "get_code_snippet": {"qualified_name": str, "start_line": int, "max_lines": int},
    "index_status": {},
}
REQUIRED = {"trace_path": ["function_name"], "get_code_snippet": ["qualified_name"]}
READ_TIMEOUT = 90
UPLOAD_TIMEOUT = 720
REFRESH_INTERVAL = 600
MAX_BYTES = 256 * 1024 * 1024
ERRORS = (ValueError, OSError, subprocess.SubprocessError, KeyError, TypeError, RecursionError)


def refuse(reason: str) -> Never:
    """Keep local diagnostic details out of the remote and MCP error channels."""
    raise ValueError(reason)


def config(filename):
    path = Path.home() / ".config/workbay" / filename
    with os.fdopen(os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)) as stream:
        info = os.fstat(stream.fileno())
        if not stat.S_ISREG(info.st_mode) or info.st_uid != os.getuid() or info.st_mode & 0o077:
            refuse("expected private user-owned config")
        data = json.load(stream)
    if not isinstance(data, dict):
        refuse("invalid config")
    return data


def project(base, slug):
    if (
        not re.fullmatch(r"/[A-Za-z0-9_.-]+(?:/[A-Za-z0-9_.-]+)*", base)
        or any(part in (".", "..") for part in base.split("/"))
        or not re.fullmatch(r"[a-z0-9][a-z0-9_-]{0,62}", slug)
    ):
        refuse("invalid project")
    return f"{base}/repos/{slug}"[1:].replace("/", "-")


def git(root, *args, data=None):
    env = {k: v for k, v in os.environ.items() if not k.startswith("GIT_")}
    env.update(GIT_ALLOW_PROTOCOL="", GIT_NO_LAZY_FETCH="1", GIT_NO_REPLACE_OBJECTS="1", GIT_TERMINAL_PROMPT="0")
    return subprocess.run(  # noqa: S603 - fixed Git operations
        ["git", *args],  # noqa: S607 - use operator Git on PATH
        cwd=root,
        env=env,
        input=data or b"",
        capture_output=True,
        check=True,
        timeout=90,
    ).stdout


@dataclass(frozen=True)
class Target:
    host: str
    base: str
    slug: str
    common: Path
    vm_python: str


def interpreter(path):
    # OpenSSH passes the remote command through the login shell.
    if not isinstance(path, str) or not re.fullmatch(r"/[A-Za-z0-9_.+-]+(?:/[A-Za-z0-9_.+-]+)*", path):
        refuse("expected safe absolute VM interpreter")
    if any(part in (".", "..") for part in path.split("/")):
        refuse("invalid interpreter path")
    return path


def resolve(root):
    try:
        settings = config("remote-cbm.json")
    except FileNotFoundError:
        return None
    host, base = settings["host"], settings["base"]
    if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]*", host):
        refuse("expected SSH host alias")
    vm_python = interpreter(settings["vm_python"])
    approved = {}
    for entry in settings["repositories"]:
        common, slug = Path(entry["common"]), entry["slug"]
        project(base, slug)
        if not common.is_absolute() or common.resolve() != common or common in approved or slug in approved.values():
            refuse("ambiguous repository")
        approved[common] = slug
    try:
        paths = (
            git(
                root, "rev-parse", "--path-format=absolute", "--show-toplevel", "--git-common-dir", "--absolute-git-dir"
            )
            .decode()
            .splitlines()
        )
    except subprocess.CalledProcessError:
        return None
    top, common, gitdir = map(Path, paths)
    common = common.resolve()
    if common not in approved:
        return None
    # A copied .git pointer must not authorize an unrelated directory.
    if gitdir == common:
        if (top / ".git").is_symlink() or top / ".git" != common:
            return None
    elif gitdir.parent != common / "worktrees" or Path((gitdir / "gitdir").read_text().rstrip("\n")) != top / ".git":
        return None
    return Target(host, base, approved[common], common, vm_python)


def revision(root):
    return git(root, "rev-parse", "--verify", "HEAD^{commit}").decode().strip()


def main_revision(root):
    return git(root, "rev-parse", "--verify", "refs/heads/main^{commit}").decode().strip()


def changes(root, indexed, local):
    if indexed == local:
        return 0, []
    try:
        paths = git(root, "diff", "--no-relative", "--no-renames", "--name-only", "-z", indexed, local, "--")
    except subprocess.CalledProcessError:
        return None, None
    names = sorted(os.fsdecode(path) for path in paths.split(b"\0") if path)
    return len(names), names[:200]


_refresh_lock = threading.Lock()


def start_refresh(root):
    with suppress(OSError, subprocess.SubprocessError):
        subprocess.Popen(
            [sys.executable, "-I", "-m", "workbay_bootstrap.remote_cbm", "refresh"],
            cwd=root,
            start_new_session=True,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )


def maybe_refresh(root, indexed):
    try:
        if config("remote-cbm.json").get("auto_refresh") is not True or main_revision(root) == indexed:
            return
        with _refresh_lock:
            now = time.monotonic()
            if now < Bridge._next_refresh:
                return
            Bridge._next_refresh = now + REFRESH_INTERVAL
        start_refresh(root)
    except ERRORS:
        # A missing main or failed launch cannot invalidate a completed read.
        return


def snapshot(root, sha):
    files = []
    size = 0
    for row in git(root, "ls-tree", "--full-tree", "-rlz", sha).split(b"\0"):
        if not row:
            continue
        meta, name = row.split(b"\t", 1)
        mode, _, oid, length = meta.split()
        if mode not in (b"100644", b"100755"):
            continue
        size += int(length)
        if size > MAX_BYTES or len(files) >= 100000:
            refuse("snapshot too large")
        files.append((name.decode(), oid, int(length)))
    blobs = git(root, "cat-file", "--batch", data=b"".join(oid + b"\n" for _, oid, _ in files))
    result = {}
    pos = 0
    for name, oid, length in files:
        end = blobs.index(b"\n", pos)
        if blobs[pos:end].split() != [oid, b"blob", str(length).encode()]:
            refuse("missing Git object")
        pos = end + 1 + length
        result[name] = base64.b64encode(blobs[end + 1 : pos]).decode()
        pos += 1
    return result


def checked(tool, args, pinned):
    if tool not in FIELDS or not isinstance(args, dict) or args.get("project", pinned) != pinned:
        refuse("read refused")
    for key, value in args.items():
        if key != "project" and type(value) is not FIELDS[tool].get(key):
            refuse("unexpected tool parameter")
    if any(not args.get(key) for key in REQUIRED.get(tool, ())):
        refuse("missing parameter")
    return {**args, "project": pinned}


class UnreachableError(ConnectionError):
    """SSH failed before the endpoint could answer."""

    def __init__(self):
        super().__init__("Remote CBM unreachable")


def transport(host, request, vm_python):
    command = [
        "ssh",
        "-T",
        "-oBatchMode=yes",
        "-oStrictHostKeyChecking=yes",
        "-oClearAllForwardings=yes",
        "-oForwardAgent=no",
        "-oConnectTimeout=10",
        "--",
        host,
        f"{interpreter(vm_python)} -I -m workbay_bootstrap.remote_cbm_server",
    ]
    try:
        response = subprocess.run(  # noqa: S603 - fixed SSH command, JSON over stdin
            command,
            input=json.dumps(request).encode(),
            capture_output=True,
            timeout=UPLOAD_TIMEOUT if "files" in request else READ_TIMEOUT,
            check=True,
        )
    except (OSError, subprocess.SubprocessError) as exc:
        if (
            isinstance(exc, subprocess.CalledProcessError)
            and exc.stderr == b"Remote CBM request refused or unavailable\n"
        ):
            refuse("Remote CBM refused or unavailable")
        raise UnreachableError from None
    return json.loads(response.stdout)


class Bridge:
    _next_refresh = 0.0

    def __init__(self, root):
        self.root = root
        self.target = resolve(root)
        if not self.target:
            refuse("unapproved repository")

    def verify(self):
        if resolve(self.root) != self.target:
            refuse("repository changed")

    def sync(self):
        self.verify()
        sha = revision(self.root)
        return self._exchange(sha, files=snapshot(self.root, sha))["result"]

    def refresh(self):
        self.verify()
        sha = main_revision(self.root)
        decision = self._exchange(sha, refresh=True)["result"]
        if decision["status"] != "upload":
            return decision
        return self._exchange(sha, refresh=True, files=snapshot(self.root, sha))["result"]

    def request(self, tool, args):
        pinned = project(self.target.base, self.target.slug)
        self.verify()
        response = self._exchange(revision(self.root), tool=tool, args=checked(tool, args, pinned))
        indexed = response["sha"]
        local = revision(self.root)
        count, paths = changes(self.root, indexed, local)
        maybe_refresh(self.root, indexed)
        return dict(
            indexed_commit=indexed,
            local_commit=local,
            stale=indexed != local,
            changed_count=count,
            changed_files=paths,
            result=response["result"],
        )

    def _exchange(self, sha, **payload):
        self.verify()
        target = self.target
        pinned = project(target.base, target.slug)
        request = dict(base=target.base, slug=target.slug, sha=sha, **payload)
        response = transport(target.host, request, target.vm_python)
        self.verify()
        indexed = response["sha"]
        if (
            response["project"] != pinned
            or not isinstance(indexed, str)
            or not re.fullmatch(r"[a-f0-9]{40}|[a-f0-9]{64}", indexed)
            or ("tool" not in payload and indexed != sha)
        ):
            refuse("wrong revision or project")
        return response


def rpc(bridge, method, params):
    if method == "initialize":
        return {
            "protocolVersion": "2025-06-18",
            "capabilities": {"tools": {}},
            "serverInfo": {"name": NAME, "version": "1"},
            "instructions": GUIDANCE,
        }
    if method == "ping":
        return {}
    if method == "tools/list":
        return {
            "tools": [
                {
                    "name": name,
                    "description": GUIDANCE,
                    "inputSchema": {
                        "type": "object",
                        "additionalProperties": False,
                        "properties": {k: {"type": "string" if v is str else "integer"} for k, v in fields.items()},
                        "required": REQUIRED.get(name, []),
                    },
                }
                for name, fields in FIELDS.items()
            ]
        }
    if method != "tools/call" or not isinstance(params["name"], str):
        refuse("unsupported method")
    result = bridge.request(params["name"], params.get("arguments", {}))
    return {"content": [{"type": "text", "text": json.dumps(result)}]}


def serve(bridge):
    for line in sys.stdin:
        reply = {"jsonrpc": "2.0", "id": None}
        try:
            message = json.loads(line)
            if not isinstance(message, dict) or message.get("jsonrpc") != "2.0":
                refuse("invalid request")
            if "id" not in message:
                continue
            reply["id"] = message["id"]
            reply["result"] = rpc(bridge, message["method"], message.get("params", {}))
        except UnreachableError:
            reply["error"] = {"code": -32000, "message": "Remote CBM unreachable. " + GUIDANCE}
        except ERRORS:
            reply["error"] = {"code": -32000, "message": "Remote CBM refused or unavailable. " + GUIDANCE}
        print(json.dumps(reply), flush=True)


def main(argv):
    if argv == ["hook"]:
        event = json.load(sys.stdin)
        if (
            isinstance(event, dict)
            and resolve(Path(event.get("cwd", ".")))
            and re.search(
                r"\b(search|find|locate|trace|callers?|references?|implementations?|defined|symbols?)\b",
                event.get("prompt", ""),
                re.I,
            )
        ):
            print(
                json.dumps({"hookSpecificOutput": {"hookEventName": "UserPromptSubmit", "additionalContext": GUIDANCE}})
            )
        return
    bridge = Bridge(Path.cwd())
    if argv == ["mcp"]:
        serve(bridge)
    elif argv == ["refresh"]:
        print(json.dumps(bridge.refresh()))
    elif argv == ["sync"]:
        print(json.dumps(bridge.sync()))
    elif len(argv) in (2, 3) and argv[0] == "cli":
        print(json.dumps(bridge.request(argv[1], json.loads(argv[2]) if len(argv) == 3 else {})))
    else:
        refuse("expected mcp, hook, sync, refresh or cli TOOL [JSON]")


if __name__ == "__main__":
    try:
        main(sys.argv[1:])
    except UnreachableError:
        sys.exit("Remote CBM unreachable. " + GUIDANCE)
    except ERRORS:
        sys.exit("Remote CBM refused or unavailable. " + GUIDANCE)
