"""Retained git publication subjects and host-private, operator-only approvals.

This mediates callers of effect(), not arbitrary Git/API credentials. Authority
uses the native Git-common-dir/private-owner pattern, with a distinct scope.
Readers never provision a receiver key. See remote-main-publication-v1.md.
"""

from __future__ import annotations

import argparse
import fcntl
import hashlib
import hmac
import http.client
import json
import os
import pwd
import re
import selectors
import shutil
import signal
import ssl
import stat
import subprocess
import sys
import tempfile
import time
import weakref
from contextlib import ExitStack, contextmanager
from datetime import datetime, timezone
from pathlib import Path
from select import PIPE_BUF
from urllib.parse import quote

MAIN = "refs/heads/main"
HELD = 3
SCOPE = "workbay/remote-main-publication@1"
COMPLETION_SCOPE = "workbay/remote-main-publication-completion@2"
GITHUB_POLICY = "github-public-exact-tag-absence@1"
GITHUB_API_VERSION = "2022-11-28"
GITHUB_MATCHING_REFS_LIMIT = 2000
GITHUB_BODY_LIMIT = 1024 * 1024
_GITHUB_AUTH_FILE_ENV = "RELEASE_PUBLIC_GITHUB_READONLY_TOKEN_FILE"
GITHUB_READONLY_TOKEN_LIMIT = 4096
GITHUB_RATE_LIMIT = "remote_namespace_unknown:github_rate_limit"
_GITHUB_RATE_LIMIT_DIAGNOSTIC = re.compile(rf"(?:^|[ \t])({GITHUB_RATE_LIMIT}(?::reset=[0-9]+)?)[ \t]*$", re.MULTILINE)
_PROBE_FAILED = "remote_namespace_unknown:probe_failed:"


class PublicationHeld(ValueError):
    """Preparation is retained; publication needs operator action or a new plan."""


def require(condition, reason):
    if not condition:
        raise PublicationHeld(reason)


def encoded(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()


def digest(value):
    return hashlib.sha256(encoded(value)).hexdigest()


def _git_pass_fds(repo):
    # Git can survive the calling worker. Keep its shared lease until exit.
    return (repo._lease.fd,) if isinstance(repo, _BorrowedObjects) else ()


def git(repo, *args, input=None, transport=False, packet_trace=False):
    # Do not inherit worker-selected Git directories, config injection, or replace
    # objects. Transport uses the frozen URL, without a second global URL rewrite.
    env = {k: v for k, v in os.environ.items() if not k.startswith("GIT_") and k != _GITHUB_AUTH_FILE_ENV}
    env["GIT_NO_REPLACE_OBJECTS"] = "1"
    env["GIT_TERMINAL_PROMPT"] = "0"
    if transport is not False:
        return transport_git(repo, args, env, transport if isinstance(transport, dict) else {},
                             input=input, packet_trace=packet_trace)
    return subprocess.run(
        ["git", "-C", str(repo), *args],
        input=input,
        env=env,
        pass_fds=_git_pass_fds(repo),
        check=True,
        capture_output=True,
        text=True,
        timeout=120,
    ).stdout.strip()


def bounded_probe(argv, env, *, input=None, timeout=30, pass_fds=()):
    """Bound both packet diagnostics and stdout, including a stalled peer."""
    chunks = {"stdout": bytearray(), "stderr": bytearray()}
    deadline = time.monotonic() + timeout
    with subprocess.Popen(argv, env=env, stdin=subprocess.PIPE if input is not None else None,
                          stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                          start_new_session=True, pass_fds=pass_fds) as process:
        try:
            with selectors.DefaultSelector() as selector:
                selector.register(process.stdout, selectors.EVENT_READ, "stdout")
                selector.register(process.stderr, selectors.EVENT_READ, "stderr")
                if process.stdin is not None:
                    selector.register(process.stdin, selectors.EVENT_WRITE, "stdin")
                while selector.get_map():
                    require(time.monotonic() < deadline, "remote_namespace_unknown:probe_timeout")
                    for key, _ in selector.select(min(0.2, max(0, deadline - time.monotonic()))):
                        if key.data == "stdin":
                            written = os.write(key.fd, input[:PIPE_BUF])
                            input = input[written:]
                            if not input:
                                selector.unregister(key.fileobj)
                                key.fileobj.close()
                            continue
                        data = os.read(key.fileobj.fileno(), 65536)
                        if not data:
                            selector.unregister(key.fileobj)
                        else:
                            chunks[key.data].extend(data)
                            require(sum(map(len, chunks.values())) <= 4 * 1024 * 1024,
                                    "remote_namespace_unknown:probe_limit")
                process.wait(timeout=max(0.01, deadline - time.monotonic()))
            out, err = (chunks[k].decode("utf-8", errors="strict") for k in ("stdout", "stderr"))
            if process.returncode:
                raise PublicationHeld(_PROBE_FAILED + err[-2000:])
            return out.strip(), err
        except (UnicodeError, subprocess.TimeoutExpired) as exc:
            raise PublicationHeld("remote_namespace_unknown:incomplete_probe") from exc
        finally:
            # Also reap transport helper descendants on overflow/timeout.
            try:
                os.killpg(process.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            process.wait()


def transport_git(repo, args, env, settings, *, input=None, packet_trace=False):
    """Use the frozen endpoint/trust, never the export's executable Git config.

    A temporary bare shell shares only the object directory. It has no mutable
    remotes, URL rewrites, includes, helpers, hooks or implicit ref updates.
    CA bytes live in the content-addressed subject, not a mutable CA pathname.
    """
    for key in list(env):
        if key.lower() in {"http_proxy", "https_proxy", "all_proxy", "no_proxy"} or key in {
            "CURL_CA_BUNDLE", "SSL_CERT_FILE", "SSL_CERT_DIR"}:
            env.pop(key)
    env.update(GIT_CONFIG_NOSYSTEM="1", GIT_CONFIG_GLOBAL="/dev/null",
               GIT_SSH_COMMAND="ssh -F /dev/null -oBatchMode=yes -oStrictHostKeyChecking=yes")
    objects = common(repo) / "objects"
    with tempfile.TemporaryDirectory(prefix="publication-transport-") as directory:
        shell = Path(directory)
        (shell / "objects").mkdir()
        (shell / "refs").mkdir()
        (shell / "HEAD").write_text("ref: refs/heads/unused\n")
        (shell / "config").write_text("[core]\n\tbare = true\n")
        env.update(GIT_DIR=str(shell), GIT_OBJECT_DIRECTORY=str(objects))
        options = ["-c", "protocol.version=2", "-c", "http.sslVerify=true",
                   "-c", "http.followRedirects=false", "-c", "core.hooksPath=/dev/null"]
        if settings.get("ca_pem"):
            ca = shell / "ca.pem"
            ca.write_text(settings["ca_pem"])
            options += ["-c", "http.sslCAInfo=" + str(ca)]
        argv = ["git", *options, *args]
        if packet_trace:
            env["GIT_TRACE_PACKET"] = "1"
            # ls-remote needs only the empty transport shell. An orphaned
            # namespace probe must not retain a dependency on prepared objects.
            if args[0] == "ls-remote":
                del env["GIT_OBJECT_DIRECTORY"]
                return bounded_probe(argv, env)
            return bounded_probe(argv, env, pass_fds=_git_pass_fds(repo))
        return subprocess.run(argv, input=input, env=env, check=True, capture_output=True,
                              text=True, timeout=120, pass_fds=_git_pass_fds(repo)).stdout.strip()


def transport_settings(repo, url):
    """Allow CA trust only; arbitrary export transport configuration is ignored."""
    if not url.startswith("https://"):
        return {}

    def setting(key, *options):
        try:
            return git(repo, "config", *options, "--get-urlmatch", "http." + key, url)
        except subprocess.CalledProcessError as exc:
            require(exc.returncode == 1, "tls_configuration_unknown")
            return ""

    require(setting("sslVerify", "--type=bool") != "false", "insecure_tls_unsupported")
    require(not setting("sslCAPath"), "tls_ca_directory_unknown:use_CA_bundle")
    path = setting("sslCAInfo", "--path")
    if not path:
        return {}
    path = Path(path)
    if not path.is_absolute():
        path = Path(repo) / path
    try:
        with path.open("rb") as stream:
            raw = stream.read(1024 * 1024 + 1)
        require(len(raw) <= 1024 * 1024, "tls_ca_bundle_too_large")
        pem = raw.decode("ascii")
        ssl.create_default_context(cadata=pem)
    except (OSError, UnicodeError, ssl.SSLError) as exc:
        raise PublicationHeld("tls_ca_trust_unknown") from exc
    return {"ca_pem": pem}


def github_repository(url):
    """Conservative recognition of the *resolved push URL*, never remote name.

    No userinfo other than the fixed SSH user, ports, escapes, queries, URL
    helpers, alternate hosts or path aliases enter this service profile.
    """
    match = re.fullmatch(
        r"(?:https://github\.com/|git@github\.com:|ssh://git@github\.com/)"
        r"([A-Za-z0-9][A-Za-z0-9-]{0,38})/([A-Za-z0-9_.-]{1,104})", url)
    if not match:
        return None
    owner, name = match.groups()
    name = name.removesuffix(".git")
    if not name or len(name) > 100 or name in (".", ".."):
        return None
    return owner + "/" + name


def github_json(raw):
    def unique(pairs):
        result = dict(pairs)
        require(len(result) == len(pairs), "remote_namespace_unknown:github_duplicate_field")
        return result

    return json.loads(raw, object_pairs_hook=unique, parse_constant=lambda _: require(
        False, "remote_namespace_unknown:github_non_json_constant"))


def _github_readonly_token():
    path = os.environ.get(_GITHUB_AUTH_FILE_ENV)
    if path is None:
        return b""
    invalid = "remote_namespace_unknown:github_readonly_token_invalid"
    try:
        fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
        try:
            info = os.fstat(fd)
            require(stat.S_ISREG(info.st_mode) and stat.S_IMODE(info.st_mode) == 0o600
                    and info.st_uid == os.getuid() and 0 < info.st_size <= GITHUB_READONLY_TOKEN_LIMIT, invalid)
            token = os.read(fd, GITHUB_READONLY_TOKEN_LIMIT + 1)
        finally:
            os.close(fd)
    except OSError:
        raise PublicationHeld(invalid) from None
    require(len(token) == info.st_size and re.fullmatch(rb"[!-~]+", token), invalid)
    return token


def _github_rate_limit_reason(response):
    reset = response.getheader("X-RateLimit-Reset", "")
    return f"{GITHUB_RATE_LIMIT}:reset={reset}" if reset.isascii() and reset.isdecimal() else GITHUB_RATE_LIMIT


def _github_https_get(path, token=None):
    """Isolated read-only request with platform trust and optional bearer auth.

    The parent supervises wall time and output even during DNS, TLS or headers.
    It starts Python with -I and a minimal environment, so platform CA trust
    cannot be replaced by SSL_CERT_FILE/SSL_CERT_DIR or caller Python modules.
    """
    connection = http.client.HTTPSConnection("api.github.com", timeout=10,
                                             context=ssl.create_default_context())
    try:
        headers = {
            "Accept": "application/vnd.github+json", "User-Agent": "workbay-publication",
            "X-GitHub-Api-Version": GITHUB_API_VERSION, "Cache-Control": "no-cache"}
        if token is not None:
            headers["Authorization"] = "Bearer " + token
        connection.request("GET", path, headers=headers)
        response = connection.getresponse()
        remaining = response.getheader("X-RateLimit-Remaining", "")
        if remaining == "0" or (response.status in (403, 429) and (
            response.getheader("Retry-After") is not None
            or re.search(rb"\brate[ -]limit", response.read(GITHUB_BODY_LIMIT + 1), re.IGNORECASE)
        )):
            raise PublicationHeld(_github_rate_limit_reason(response))
        require(response.status in (200, 404), "remote_namespace_unknown:github_status")
        require(not any(response.getheader(k) for k in
                        ("Location", "WWW-Authenticate", "Retry-After", "Content-Encoding", "Link")),
                "remote_namespace_unknown:github_response")
        if not remaining.isdecimal() or int(remaining) <= 0:
            raise PublicationHeld(_github_rate_limit_reason(response))
        require(response.getheader("Content-Type", "").split(";", 1)[0] == "application/json",
                "remote_namespace_unknown:github_content_type")
        require(response.getheader("X-GitHub-Api-Version-Selected") == GITHUB_API_VERSION,
                "remote_namespace_unknown:github_api_version")
        raw = response.read(GITHUB_BODY_LIMIT + 1)
        require(len(raw) <= GITHUB_BODY_LIMIT, "remote_namespace_unknown:github_body_limit")
        length = response.getheader("Content-Length")
        require(length is None or (length.isdecimal() and int(length) == len(raw)),
                "remote_namespace_unknown:github_incomplete_body")
        return response.status, github_json(raw.decode("utf-8"))
    finally:
        connection.close()


def _github_worker(path):
    try:
        token = sys.stdin.buffer.read(GITHUB_READONLY_TOKEN_LIMIT + 1).decode("ascii") or None
        print(json.dumps(_github_https_get(path, token=token)))
    except Exception as exc:  # noqa: BLE001 - HTTP/JSON tracebacks can include response data.
        if isinstance(exc, PublicationHeld) and _GITHUB_RATE_LIMIT_DIAGNOSTIC.fullmatch(str(exc)):
            print(str(exc), file=sys.stderr)
        return 1
    return 0


def github_get(path, deadline):
    require(path.startswith("/repos/") and not any(c in path for c in "\r\n?#"),
            "remote_namespace_unknown:github_path")
    token = _github_readonly_token()
    remaining = deadline - time.monotonic()
    require(remaining > 0, "remote_namespace_unknown:github_timeout")
    # A subprocess bounds slow-drip headers/DNS as well as body reads. This
    # worker only returns observations; it cannot grant publication authority.
    code = ("import runpy,sys; m=runpy.run_path(sys.argv[1]); "
            "sys.exit(m['_github_worker'](sys.argv[2]))")
    try:
        out, _ = bounded_probe(
            [sys.executable, "-I", "-B", "-c", code, str(Path(__file__).resolve()), path],
            {"PATH": os.defpath, "LANG": "C.UTF-8"}, input=token, timeout=min(10, remaining))
        status, data = github_json(out)
        is_matching = "/git/matching-refs/" in path
        require(
            type(status) is int
            and status in (200, 404)
            and (isinstance(data, list) if (is_matching and status == 200) else isinstance(data, dict)),
            "remote_namespace_unknown:github_schema",
        )
        return status, data
    except (ValueError, OSError, RecursionError) as exc:
        if isinstance(exc, PublicationHeld) and (failure := str(exc)).startswith(_PROBE_FAILED):
            match = _GITHUB_RATE_LIMIT_DIAGNOSTIC.search(failure.removeprefix(_PROBE_FAILED))
            if match:
                raise PublicationHeld(match[1]) from None
        raise PublicationHeld("remote_namespace_unknown:github_observation_failed") from None


def github_profile(url, deadline):
    repository = github_repository(url)
    require(repository is not None, "remote_namespace_unknown:github_endpoint")
    status, data = github_get("/repos/" + repository, deadline)
    full_name = data.get("full_name")
    require(status == 200 and type(data.get("id")) is int and data["id"] > 0
            and data.get("private") is False and data.get("visibility") == "public"
            and isinstance(full_name, str) and full_name.casefold() == repository.casefold()
            and github_repository("https://github.com/" + full_name) == full_name
            and data.get("clone_url") == "https://github.com/" + full_name + ".git"
            and data.get("ssh_url") == "git@github.com:" + full_name + ".git"
            and data.get("url") == "https://api.github.com/repos/" + full_name,
            "remote_namespace_unknown:github_repository_identity")
    return dict(policy=GITHUB_POLICY, api_version=GITHUB_API_VERSION,
                api_origin="https://api.github.com", trust="isolated-platform-ca@1",
                push_url=url, repository=full_name, repository_id=data["id"])


def reference_settings(repo, url):
    settings = transport_settings(repo, url)
    if github_repository(url) is not None:
        settings["reference_provider"] = github_profile(url, time.monotonic() + 30)
    return settings


def _github_exact_tag_absent(provider, dest, deadline):
    path = "/repos/" + provider["repository"] + "/git/ref/" + quote(dest[5:], safe="/")
    status, data = github_get(path, deadline)
    require(
        isinstance(data, dict)
        and status == 404
        and data.get("message") == "Not Found"
        and data.get("status") == "404"
        and data.get("documentation_url") == "https://docs.github.com/rest/git/refs#get-a-reference"
        and set(data) <= {"message", "status", "documentation_url"},
        "remote_namespace_unknown:github_exact_absence_unproved:" + dest,
    )


def _github_batch_tags_absent(provider, missing, deadline):
    """Prove absence for multiple tags in one bounded matching-refs call.

    Fail closed on unexpected status/schema or present tags. If the returned
    list reaches GITHUB_MATCHING_REFS_LIMIT (potential truncation), never
    conclude absence from it; fall back to exact per-tag 404 proofs.
    """
    path = "/repos/" + provider["repository"] + "/git/matching-refs/tags/"
    status, data = github_get(path, deadline)
    require(
        status == 200 and isinstance(data, list),
        "remote_namespace_unknown:github_exact_absence_unproved:" + missing[0],
    )
    present = set()
    for item in data:
        require(isinstance(item, dict), "remote_namespace_unknown:github_schema")
        ref = item.get("ref")
        require(
            isinstance(ref, str) and ref.startswith("refs/tags/") and ref not in present,
            "remote_namespace_unknown:github_schema",
        )
        present.add(ref)
    for dest in missing:
        require(dest not in present, "remote_namespace_unknown:github_exact_absence_unproved:" + dest)
    if len(data) >= GITHUB_MATCHING_REFS_LIMIT:
        for dest in missing:
            _github_exact_tag_absent(provider, dest, deadline)


def github_absent_tags(url, settings, missing, *, _provider_verified=False):
    """Service contract proof, not inference from ref-object JSON shape.

    Exact public repository accessibility and identity bracket exact absence
    proofs. A 200 for an unadvertised ref is UNKNOWN, even with a plausible
    object. Multiple missing tags use a single bounded matching-refs query
    with fail-closed schema/truncation checks and exact-ref fallback.
    """
    provider = settings.get("reference_provider")
    if not provider:
        if missing:
            raise PublicationHeld("remote_namespace_unknown:destination_unadvertised:" + missing[0])
        return
    deadline = time.monotonic() + 30
    if not _provider_verified:
        require(provider == github_profile(url, deadline), "remote_namespace_unknown:github_identity_changed")
    require(len(missing) <= 32, "remote_namespace_unknown:github_ref_limit")
    for dest in missing:
        require(dest.startswith("refs/tags/"), "remote_namespace_unknown:destination_unadvertised:" + dest)
    if len(missing) == 1:
        _github_exact_tag_absent(provider, missing[0], deadline)
    elif len(missing) > 1:
        _github_batch_tags_absent(provider, missing, deadline)
    if missing:
        require(provider == github_profile(url, deadline), "remote_namespace_unknown:github_identity_changed")


def common(repo):
    return Path(git(repo, "rev-parse", "--path-format=absolute", "--git-common-dir")).resolve()


def path_identity(path):
    info = Path(path).stat()
    return [info.st_dev, info.st_ino]


def authority(repo):
    return common(repo) / "workbay" / "remote-main-publication"


def store(repo):
    # Custody relocation does not select an issuer/key or grant authority.
    return Path(os.environ.get("RELEASE_PUBLIC_PREPARED_ROOT", str(authority(repo) / "prepared"))).absolute()


def private_dir(path):
    path.mkdir(mode=0o700, parents=True, exist_ok=True)
    private_stat(path, directory=True)


def private_stat(path, *, directory=False):
    info = path.lstat()
    require(not stat.S_ISLNK(info.st_mode), "symlink_custody")
    require(info.st_uid == os.getuid() and not info.st_mode & 0o077, "insecure_custody")
    require(stat.S_ISDIR(info.st_mode) if directory else stat.S_ISREG(info.st_mode), "invalid_custody_type")


def private_bytes(path):
    private_stat(path.parent, directory=True)
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW)
    with os.fdopen(fd, "rb") as stream:
        info = os.fstat(stream.fileno())
        require(
            stat.S_ISREG(info.st_mode) and info.st_uid == os.getuid() and not info.st_mode & 0o077, "insecure_custody"
        )
        return stream.read()


def sync_dir(path):
    fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def _sync_custody_entries(custody, *entry_dirs):
    # append() syncs the bytes before linking. Finish syncing their names
    # and the directories that make them reachable from the Git vault.
    for directory in (*entry_dirs, custody, custody.parent, custody.parent.parent):
        sync_dir(directory)


def append(path, raw):
    """Durable immutable identity: publish complete bytes, never replace."""
    private_dir(path.parent)
    with tempfile.NamedTemporaryFile(dir=path.parent, delete=False) as stream:
        temporary = Path(stream.name)
        try:
            stream.write(raw)
            stream.flush()
            os.fsync(stream.fileno())
            stream.close()
            temporary.chmod(0o400)
            try:
                os.link(temporary, path)
            except FileExistsError:
                require(private_bytes(path) == raw, "immutable_identity_conflict")
            sync_dir(path.parent)
        finally:
            temporary.unlink(missing_ok=True)


def source_identity(repo):
    repo = Path(git(repo, "rev-parse", "--show-toplevel")).resolve()
    # Export reads tracked working files, so HEAD alone is insufficient. Bind
    # tracked modifications too, including index/worktree differences and modes.
    storage = common(repo)
    return dict(
        repository=str(repo),
        common_dir=str(storage),
        storage_identity=path_identity(storage),
        head=git(repo, "rev-parse", "HEAD"),
        tree=git(repo, "rev-parse", "HEAD^{tree}"),
        working_diff=digest(git(repo, "diff", "--binary", "HEAD", "--")),
    )


def config(repo, key):
    try:
        return git(repo, "config", "--get-all", key).splitlines()
    except subprocess.CalledProcessError as exc:
        if exc.returncode != 1:
            raise
        return []


def remote_identity(repo, remote=None):
    branch = git(repo, "symbolic-ref", "--quiet", "--short", "HEAD") if remote is None else ""
    if remote is None:
        choices = (
            config(repo, f"branch.{branch}.pushRemote")
            or config(repo, "remote.pushDefault")
            or config(repo, f"branch.{branch}.remote")
            or ["origin"]
        )
        require(len(choices) == 1, "ambiguous_remote")
        remote = choices[0]
    require(isinstance(remote, str) and remote and not remote.startswith("-"), "invalid_remote")
    named = remote in git(repo, "remote").splitlines()
    if named:
        require(config(repo, f"remote.{remote}.mirror") not in (["true"], ["yes"], ["1"]), "mirror_push_unsupported")
        urls = git(repo, "remote", "get-url", "--push", "--all", remote).splitlines()
    else:
        # Git does not enumerate a remote defined only via -c. For a literal,
        # apply its longest pushInsteadOf match, else Git's read URL resolver.
        try:
            rules = git(repo, "config", "--null", "--get-regexp", r"^url\..*\.pushinsteadof$")
        except subprocess.CalledProcessError as exc:
            if exc.returncode != 1:
                raise
            rules = ""
        matches = []
        for rule in rules.split("\0"):
            if "\n" in rule:
                key, prefix = rule.split("\n", 1)
                if remote.startswith(prefix):
                    matches.append((len(prefix), key[4:-14], prefix))
        if matches:
            _, base, prefix = max(matches, key=lambda item: item[0])
            urls = [base + remote[len(prefix) :]]
        else:
            urls = [git(repo, "ls-remote", "--get-url", remote)]
    require(len(urls) == 1, "multiple_push_urls_unsupported")
    url = urls[0]
    require(url and not url.startswith("-") and "::" not in url, "unsafe_transport")
    if ":" not in url:
        url = str((Path(repo) / url).resolve())
    elif url.startswith("file://"):
        url = "file://" + str(Path(url[7:]).resolve())
    local_identity = None
    if url.startswith("/") or url.startswith("file://"):
        local_identity = path_identity(url.removeprefix("file://"))
    return dict(
        requested=remote,
        push_url=url,
        named=named,
        local_identity=local_identity,
        configured_push=config(repo, f"remote.{remote}.push") if named else [],
    )


def v2_refs(trace):
    """Read only the client's actual packet exchange, not agent/version hints.

    Git's v2 ls-refs contract attaches symref-target to each symbolic entry
    when symrefs was requested. Missing entries prove nothing about dangling
    or hidden refs. A truncated/older/opaque exchange is UNKNOWN.
    """
    packets = re.findall(r"packet:\s+ls-remote([<>]) (.*)", trace)
    state, capable, symrefs = "version", False, False
    refs, symbolic, entries = {}, {}, set()
    for direction, value in packets:
        if state == "version":
            require((direction, value) == ("<", "version 2"), "remote_namespace_unknown:protocol")
            state = "capabilities"
        elif state == "capabilities":
            require(direction == "<", "remote_namespace_unknown:capabilities")
            if value == "ls-refs" or value.startswith("ls-refs="):
                capable = True
            if value == "0000":
                require(capable, "remote_namespace_unknown:ls_refs_unavailable")
                state = "command"
        elif state == "command":
            require((direction, value) == (">", "command=ls-refs"), "remote_namespace_unknown:command")
            state = "request"
        elif state == "request":
            require(direction == ">", "remote_namespace_unknown:request")
            if value == "0001":
                state = "arguments"
        elif state == "arguments":
            require(direction == ">", "remote_namespace_unknown:arguments")
            symrefs |= value == "symrefs"
            if value == "0000":
                require(symrefs, "remote_namespace_unknown:symrefs_unrequested")
                state = "refs"
        elif state == "refs":
            require(direction == "<", "remote_namespace_unknown:response")
            if value == "0000":
                state = "done"
                continue
            fields = value.split(" ")
            require(len(fields) >= 2, "remote_namespace_unknown:ref_entry")
            oid, name, *attributes = fields
            require((oid == "unborn" or re.fullmatch(r"[0-9a-f]{40}|[0-9a-f]{64}", oid))
                    and name not in entries and (name == "HEAD" or name.startswith("refs/")),
                    "remote_namespace_unknown:ref_entry")
            entries.add(name)
            for attr in attributes:
                if attr.startswith("symref-target:"):
                    target = attr[len("symref-target:"):]
                    require(name not in symbolic and target.startswith("refs/"),
                            "remote_namespace_unknown:symref_entry")
                    symbolic[name] = target
                else:
                    require(re.fullmatch(r"peeled:([0-9a-f]{40}|[0-9a-f]{64})", attr),
                            "remote_namespace_unknown:ref_attribute")
            require(oid != "unborn" or name in symbolic, "remote_namespace_unknown:unborn")
            if oid != "unborn" and name.startswith("refs/"):
                refs[name] = oid
        else:
            require((direction, value) in (("<", "0002"), (">", "0000")),
                    "remote_namespace_unknown:extra_exchange")
    require(state == "done", "remote_namespace_unknown:incomplete_exchange")
    return refs, symbolic


def remote_refs(repo, identity, *, destinations=(), transport=None, _provider_verified=False):
    """Observe OIDs without discarding the receiver's symbolic mappings.

    Only direct destinations are supported. An OID lease does not bind a
    symbolic name, even when its referent currently has the same OID. Network
    advertisements can omit mappings. Local inspection includes unborn refs;
    network proof requires a v2 per-ref entry or the public GitHub exact-tag
    absence service profile. Receiver admins must
    keep that namespace stable through receive-pack (see the contract).
    """
    fresh_settings = transport is None
    settings = reference_settings(repo, identity["push_url"]) if fresh_settings else transport
    network = identity["local_identity"] is None
    result = git(repo, "ls-remote", "--symref", identity["push_url"], transport=settings, packet_trace=network)
    if network:
        out, trace = result
        proven_refs, proven_symbolic = v2_refs(trace)
    else:
        out = result
    refs, symbolic = {}, {}
    for line in out.splitlines():
        fields = line.split("\t")
        require(len(fields) == 2, "remote_namespace_unknown")
        value, name = fields
        if value.startswith("ref: "):
            require(name not in symbolic, "remote_namespace_unknown")
            symbolic[name] = value[5:]
        else:
            require(re.fullmatch(r"[0-9a-f]{40}|[0-9a-f]{64}", value), "remote_namespace_unknown")
            require(name not in refs, "remote_namespace_unknown")
            if name.startswith("refs/") and not name.endswith("^{}"):
                refs[name] = value
    if network:
        require(refs == proven_refs and all(proven_symbolic.get(k) == v for k, v in symbolic.items()),
                "remote_namespace_unknown:advertisement_mismatch")
    missing = []
    for dest in destinations:
        require(dest not in symbolic, "symbolic_destination_unsupported:" + dest)
        # --symref alone cannot prove absence: older protocols/receivers may
        # advertise only HEAD's mapping, and dangling aliases may be omitted.
        if network:
            require(dest not in proven_symbolic, "symbolic_destination_unsupported:" + dest)
            if dest not in proven_refs:
                missing.append(dest)
            continue
        receiver = identity["push_url"].removeprefix("file://")
        try:
            target = git(receiver, "symbolic-ref", "--quiet", "--no-recurse", dest)
        except subprocess.CalledProcessError as exc:
            require(exc.returncode == 1, "remote_namespace_unknown")
        else:
            require(not target, "symbolic_destination_unsupported:" + dest)
    if network:
        github_absent_tags(
            identity["push_url"],
            settings,
            missing,
            _provider_verified=_provider_verified or fresh_settings,
        )
    return refs


def origin_tag_ref_sha(repo, identity, ref, *, transport=None):
    """Observe one exact tag ref on private source ``origin`` without public GitHub API checks.

    Scoped strictly to ``refs/tags/*`` observation for source-monorepo tag sync
    (never public-mirror ``main`` publication). Honors ``identity["push_url"]``
    and frozen ``transport_settings()``, bounds network probes via ``bounded_probe``,
    validates Git v2 packet exchange, rejects symbolic destinations, and fails
    closed on transport/probe errors or malformed output.
    """
    require(
        isinstance(ref, str)
        and ref.startswith("refs/tags/")
        and len(ref) > len("refs/tags/")
        and not ref.endswith("^{}")
        and not any(c in ref for c in "*?[]\\ \n\t\r"),
        "unsupported_origin_tag_ref",
    )
    settings = transport if transport is not None else transport_settings(repo, identity["push_url"])
    network = identity["local_identity"] is None
    result = git(repo, "ls-remote", "--symref", identity["push_url"], ref, transport=settings, packet_trace=network)
    if network:
        out, trace = result
        proven_refs, proven_symbolic = v2_refs(trace)
    else:
        out = result
    refs, symbolic = {}, {}
    for line in out.splitlines():
        fields = line.split("\t")
        require(len(fields) == 2, "remote_namespace_unknown")
        value, name = fields
        if value.startswith("ref: "):
            require(name not in symbolic, "remote_namespace_unknown")
            symbolic[name] = value[5:]
        else:
            require(re.fullmatch(r"[0-9a-f]{40}|[0-9a-f]{64}", value), "remote_namespace_unknown")
            require(name not in refs, "remote_namespace_unknown")
            if name.startswith("refs/") and not name.endswith("^{}"):
                refs[name] = value
    if network:
        require(
            all(proven_refs.get(k) == v for k, v in refs.items())
            and refs.get(ref) == proven_refs.get(ref)
            and all(proven_symbolic.get(k) == v for k, v in symbolic.items()),
            "remote_namespace_unknown:advertisement_mismatch",
        )
        require(ref not in symbolic and ref not in proven_symbolic, "symbolic_destination_unsupported:" + ref)
        return refs.get(ref)
    require(ref not in symbolic, "symbolic_destination_unsupported:" + ref)
    receiver = identity["push_url"].removeprefix("file://")
    try:
        target = git(receiver, "symbolic-ref", "--quiet", "--no-recurse", ref)
    except subprocess.CalledProcessError as exc:
        require(exc.returncode == 1, "remote_namespace_unknown")
    else:
        require(not target, "symbolic_destination_unsupported:" + ref)
    return refs.get(ref)


def resolve_updates(repo, objects, remote=None, refspecs=None, *, transport=None, _provider_verified=False,
                    retired=None):
    """Resolve supported Git routes before deciding authority; fail closed on
    wildcard/matching/deletion/force/duplicate/ambiguous routes. No push here.
    All supported sources must identify the checked export HEAD.
    """
    identity = remote_identity(repo, remote)
    fresh_settings = transport is None
    settings = reference_settings(objects, identity["push_url"]) if fresh_settings else transport
    provider_verified = _provider_verified or fresh_settings
    refs = remote_refs(objects, identity, transport=settings, _provider_verified=provider_verified)
    if refspecs is None:
        refspecs = identity["configured_push"]
        if not refspecs:
            branch = git(repo, "symbolic-ref", "--quiet", "--short", "HEAD")
            mode = (config(repo, "push.default") or ["simple"])[-1]
            require(mode in ("simple", "current", "upstream"), "default_push_unsupported")
            dest = "refs/heads/" + branch
            if mode in ("simple", "upstream"):
                upstream = config(repo, f"branch.{branch}.merge")
                require(len(upstream) == 1, "default_destination_unknown")
                dest = upstream[0]
                require(mode != "simple" or dest == "refs/heads/" + branch, "simple_destination_mismatch")
            refspecs = ["HEAD:" + dest]
    require(bool(refspecs), "empty_update_set")
    result = []
    head = retired["head"] if retired else git(objects, "rev-parse", "HEAD^{commit}")
    for spec in refspecs:
        require(isinstance(spec, str) and spec and not any(c in spec for c in "+*^~?[]\\ \n\t"), "unsupported_refspec")
        require(spec.count(":") <= 1, "invalid_refspec")
        src, dest = spec.split(":") if ":" in spec else (spec, spec)
        require(src and dest, "deletion_unsupported")
        if ":" not in spec and spec == "HEAD":
            # Git uses the attached source branch here; it does not create a
            # branch literally named HEAD. Detached shorthand is ambiguous.
            dest = "refs/workbay/prepared" if retired else git(objects, "symbolic-ref", "--quiet", "HEAD")
        if not dest.startswith("refs/"):
            require("refs/tags/" + dest not in refs, "ambiguous_destination")
            dest = "refs/heads/" + dest
        require(dest.startswith(("refs/heads/", "refs/tags/")), "unsupported_destination")
        git(objects, "check-ref-format", dest)
        require(dest not in [u["destination"] for u in result], "duplicate_destination")
        if retired:
            require(src in retired["sources"], "only_checked_export_supported")
            sha = head
        else:
            sha = git(objects, "rev-parse", "--verify", src + "^{commit}")
        require(sha == head, "only_checked_export_supported")
        result.append(dict(destination=dest, destination_kind="direct", new=sha, old=None))
    refs = remote_refs(
        objects,
        identity,
        destinations=[u["destination"] for u in result],
        transport=settings,
        _provider_verified=True,
    )
    for update in result:
        update["old"] = refs.get(update["destination"])
    return identity, result


def prepare(repo, export, *, remote, refspecs, gate, release):
    """Freeze after consumer-install and construction on the existing public tip."""
    require(gate.get("verdict") == "pass", "install_receipt_required")
    export = Path(export)
    require(not git(export, "status", "--porcelain", "--untracked-files=no"), "checked_export_worktree_changed")
    source = source_identity(repo)
    identity = remote_identity(repo, remote)
    settings = reference_settings(export, identity["push_url"])
    observed_identity, updates = resolve_updates(
        repo, export, remote, refspecs, transport=settings, _provider_verified=True
    )
    require(identity == observed_identity, "remote_configuration_changed")
    export_head = git(export, "rev-parse", "HEAD^{commit}")
    tree = git(export, "rev-parse", export_head + "^{tree}")
    candidate = export_head
    main = next((u for u in updates if u["destination"] == MAIN), None)
    if main and main["old"]:
        git(export, "fetch", "--no-tags", identity["push_url"], main["old"], transport=settings)
        # Use the already scrubbed export commit's author/committer/message.
        # Hash the exact tree onto the verified existing public tip, then freeze.
        raw = git(export, "cat-file", "commit", export_head)
        headers, message = raw.split("\n\n", 1)
        kept = [line for line in headers.splitlines() if line.startswith(("author ", "committer "))]
        content = f"tree {tree}\nparent {main['old']}\n" + "\n".join(kept) + "\n\n" + message + "\n"
        candidate = git(export, "hash-object", "-t", "commit", "-w", "--stdin", input=content)
    for update in updates:
        update["new"] = candidate
        if update["destination"].startswith("refs/tags/"):
            require(update["old"] in (None, candidate), "existing_version_tag_requires_bump")
    git(export, "update-ref", "refs/workbay/prepared", candidate)
    git(export, "update-ref", "refs/workbay/checked-export", export_head)
    require(source_identity(repo) == source, "source_changed_during_preparation")
    require(remote_identity(repo, remote) == identity, "remote_configuration_changed")
    subject = dict(
        schema=SCOPE,
        source=source,
        remote=identity,
        transport=settings,
        export_commit=export_head,
        prepared_commit=candidate,
        prepared_tree=tree,
        updates=updates,
        gate=gate,
        release=json.loads(encoded(release)),
    )
    plan_id = digest(subject)
    root = store(repo)
    if root == authority(repo) / "prepared":
        private_dir(authority(repo))
    private_dir(root)
    target = root / plan_id
    # The object database is retained independently of mutable HEAD/worktree.
    # Publishing uses only subject['prepared_commit'].
    if target.exists():
        require(private_bytes(target / "plan.json") == encoded(subject), "plan_conflict")
    else:
        stage = Path(tempfile.mkdtemp(prefix=".prepare-", dir=root))
        try:
            shutil.copytree(export / ".git", stage / "objects.git")
            # The retained repository has no hooks, remotes, implicit ref updates,
            # object alternates, or worker-selected transport config.
            (stage / "objects.git" / "config").write_text("[core]\n\tbare = true\n")
            (stage / "objects.git" / "HEAD").write_text("ref: refs/workbay/prepared\n")
            shutil.rmtree(stage / "objects.git" / "hooks", ignore_errors=True)
            require(
                not (stage / "objects.git" / "objects" / "info" / "alternates").exists(),
                "alternate_objects_unsupported",
            )
            append(stage / "plan.json", encoded(subject))
            try:
                os.rename(stage, target)
            except FileExistsError:
                require(private_bytes(target / "plan.json") == encoded(subject), "plan_conflict")
            fd = os.open(root, os.O_RDONLY | os.O_DIRECTORY)
            try:
                os.fsync(fd)
            finally:
                os.close(fd)
        finally:
            shutil.rmtree(stage, ignore_errors=True)
    return plan_id, subject


def require_plan_id(plan_id):
    require(isinstance(plan_id, str) and re.fullmatch(r"[0-9a-f]{64}", plan_id), "invalid_plan_id")


def read_prepared_subject(repo, plan_id):
    require_plan_id(plan_id)
    root = store(repo) / plan_id
    return json.loads(private_bytes(root / "plan.json")), root


def validate_subject(subject, plan_id):
    require(digest(subject) == plan_id and subject["schema"] == SCOPE, "plan_digest_mismatch")
    require(
        subject["updates"] and all(u.get("destination_kind") == "direct" for u in subject["updates"]),
        "destination_binding_required_prepare_again",
    )


class _BorrowedObjects(type(Path())):
    """Hold a shared flock for as long as a caller holds the returned path."""

    def with_segments(self, *segments):
        path = super().with_segments(*segments)
        path._lease = self._lease
        return path


class _PlanLease:
    def __init__(self, root):
        self.fd = os.open(root, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
        self.close = weakref.finalize(self, os.close, self.fd)
        fcntl.flock(self.fd, fcntl.LOCK_SH)


def _retirement_record(repo, root, plan_id):
    try:
        private_stat(root / ".retired", directory=True)
    except FileNotFoundError:
        return None
    require(not os.path.lexists(root / "objects.git"), "prepared_store_replaced")
    raw = private_bytes(root / ".retired" / "retirement.json")
    record = validate_signature(json.loads(raw), receiver_key(repo), "retirement_authentication_failed")
    require(record.get("schema") == "workbay/prepared-store-retirement@1" and record.get("plan_id") == plan_id,
            "retirement_binding_mismatch")
    return record


def _require_completion(vault, plan_id, subject):
    approval = validate_approval(vault, plan_id)
    require(_approved_main_subject(vault, plan_id, approval) == subject, "retirement_subject_mismatch")
    require(_read_completion(vault, plan_id, approval), "publication_completion_required")


def load(repo, plan_id):
    """Return the live subject and its leased path, or None for a retired store."""
    require_plan_id(plan_id)
    lease = _PlanLease(store(repo) / plan_id)
    subject, root = read_prepared_subject(repo, plan_id)
    validate_subject(subject, plan_id)
    if "reference_provider" in subject.get("transport", {}):
        github_absent_tags(subject["remote"]["push_url"], subject["transport"], [])
    # Local identities are checked after the provider's network wait too.
    require(subject["source"] == source_identity(repo), "source_changed_prepare_again")
    require(remote_identity(repo, subject["remote"]["requested"]) == subject["remote"], "remote_configuration_changed")
    require(subject["gate"]["verdict"] == "pass", "install_receipt_required")
    if _retirement_record(repo, root, plan_id) is not None:
        _require_completion(common(repo), plan_id, subject)
        return subject, None
    objects = _BorrowedObjects(root / "objects.git")
    objects._lease = lease
    _validate_objects(objects, subject)
    return subject, objects


def _validate_objects(objects, subject):
    require(
        (objects / "config").read_text() == "[core]\n\tbare = true\n"
        and not (objects / "hooks").exists()
        and not (objects / "objects" / "info" / "alternates").exists(),
        "retained_transport_tampered",
    )
    require(
        git(objects, "rev-parse", subject["prepared_commit"] + "^{tree}") == subject["prepared_tree"],
        "prepared_tree_mismatch",
    )


def receiver_key(repo):
    # Critical prior art 23752: only read existing preprovisioned identity.
    root = authority(repo)
    try:
        private_stat(root, directory=True)
        key = private_bytes(root / "receiver.key")
    except FileNotFoundError as exc:
        raise PublicationHeld("preprovisioned_receiver_identity_required") from exc
    require(len(key) == 32, "receiver_key_length")
    return key


def sign(receipt, key):
    return dict(receipt, hmac_sha256=hmac.new(key, encoded(receipt), hashlib.sha256).hexdigest())


def validate_signature(receipt, key, reason):
    require(isinstance(receipt, dict), reason)
    signature = receipt.pop("hmac_sha256", None)
    require(isinstance(signature, str) and re.fullmatch(r"[0-9a-f]{64}", signature)
            and hmac.compare_digest(signature, sign(receipt, key)["hmac_sha256"]), reason)
    return receipt


def validate_approval(repo, plan_id):
    require_plan_id(plan_id)
    key = receiver_key(repo)
    receipt = validate_signature(json.loads(private_bytes(authority(repo) / "approvals" / (plan_id + ".json"))),
                                 key, "approval_authentication_failed")
    require(
        receipt.get("schema") == SCOPE
        and receipt.get("plan_id") == plan_id
        and receipt.get("issuer") == hashlib.sha256(key).hexdigest()
        and receipt.get("operator_uid") == os.getuid()
        and isinstance(receipt.get("operator"), str)
        and bool(receipt["operator"]),
        "approval_identity_mismatch",
    )
    return receipt


def require_vault(vault, subject):
    source = subject["source"]
    require(source["common_dir"] == str(vault) and source["storage_identity"] == path_identity(vault),
            "publication_vault_mismatch")


def _publishes_main(subject):
    return any(u["destination"] == MAIN for u in subject["updates"])


def _approved_main_subject(vault, plan_id, approval):
    if "subject" in approval:
        subject = approval["subject"]
    else:
        # Approvals issued before the subject was embedded use retained plan.json.
        subject, _ = read_prepared_subject(vault, plan_id)
    validate_subject(subject, plan_id)
    require(subject["gate"]["verdict"] == "pass", "install_receipt_required")
    require_vault(vault, subject)
    require(_publishes_main(subject), "publication_main_required")
    return subject


def observe_updates(repo, subject):
    remote = subject["remote"]
    receiver = remote["push_url"].removeprefix("file://")
    expected_receiver = remote["local_identity"]
    if expected_receiver is not None:
        require(path_identity(receiver) == expected_receiver, "remote_configuration_changed")
    updates = subject["updates"]
    try:
        observed = remote_refs(repo, remote, destinations=[u["destination"] for u in updates],
                               transport=subject.get("transport", {}))
    except UnicodeDecodeError as exc:
        raise PublicationHeld("remote_namespace_unknown:incomplete_probe") from exc
    if expected_receiver is not None:
        require(path_identity(receiver) == expected_receiver, "remote_configuration_changed")
    return observed


def matches_updates(subject, observed):
    return all(observed.get(u["destination"]) == u["new"] for u in subject["updates"])


def _completion_path(vault, plan_id):
    return authority(vault) / "completions" / (plan_id + ".json")


def _completion_body(vault, plan_id, approval):
    return dict(schema=COMPLETION_SCOPE, plan_id=plan_id, approval_sha256=digest(approval),
                common_dir=str(vault), storage_identity=path_identity(vault))


def _read_completion(vault, plan_id, approval):
    path = _completion_path(vault, plan_id)
    try:
        raw = private_bytes(path)
    except FileNotFoundError:
        return False
    signed = json.loads(raw)
    require(raw == encoded(signed), "completion_encoding_mismatch")
    receipt = validate_signature(signed, receiver_key(vault), "completion_authentication_failed")
    require(receipt == _completion_body(vault, plan_id, approval), "completion_binding_mismatch")
    custody = path.parent.parent
    _sync_custody_entries(custody, custody / "approvals", path.parent)
    return True


def _pending_main_subject(vault, plan_id, approval):
    """Return the approved subject, or None once completion is durable."""
    if _read_completion(vault, plan_id, approval):
        return None
    try:
        return _approved_main_subject(vault, plan_id, approval)
    except FileNotFoundError:
        # A predecessor's retained plan can retire once a sibling completes it.
        if _read_completion(vault, plan_id, approval):
            return None
        raise


@contextmanager
def _execution_lock(vault, plan_id, *, existing_only=False):
    directory = authority(vault) / "executions"
    if existing_only:
        private_stat(directory, directory=True)
    else:
        private_dir(directory)
    # Keep the lock inode so all linked checkouts and retries share the fence.
    flags = os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK
    fd = os.open(directory / (plan_id + ".lock"), flags if existing_only else flags | os.O_CREAT, 0o600)
    try:
        info = os.fstat(fd)
        require(stat.S_ISREG(info.st_mode) and info.st_uid == os.getuid() and not info.st_mode & 0o077,
                "insecure_custody")
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | (fcntl.LOCK_NB if existing_only else 0))
        except BlockingIOError as exc:
            raise PublicationHeld("prepared_store_in_use") from exc
        yield
    finally:
        os.close(fd)


@contextmanager
def _coordinate_completion(vault, plan_id, approval):
    if _read_completion(vault, plan_id, approval):
        yield True
        return
    with _execution_lock(vault, plan_id):
        require(approval == validate_approval(vault, plan_id), "approval_changed_during_publication")
        yield _read_completion(vault, plan_id, approval)


def _observe_and_complete(vault, plan_id, *, effect_source=None):
    """Record exact main readback. Only the live effect path may push."""
    approval = validate_approval(vault, plan_id)
    reconciling = effect_source is None
    result = dict(status="completed", plan_id=plan_id)
    if reconciling:
        subject = _pending_main_subject(vault, plan_id, approval)
        if subject is None:
            return result
    else:
        subject = _approved_main_subject(vault, plan_id, approval)

    failure = None
    if reconciling:
        # Reconciliation can observe in parallel. Check for a committed receipt
        # under the fence before using that observation or reporting a hold.
        try:
            require(matches_updates(subject, observe_updates(vault, subject)), "publication_readback_unknown")
        except (OSError, PublicationHeld, subprocess.SubprocessError) as exc:
            failure = exc

    with _coordinate_completion(vault, plan_id, approval) as complete:
        if reconciling:
            if complete:
                return result
            if failure is not None:
                raise failure
        else:
            repo, objects = effect_source
            status = _effect_updates(repo, plan_id, subject, objects, approval=approval, complete=complete)
            result = dict(status=status, plan_id=plan_id, updates=subject["updates"])
        if not complete:
            require_vault(vault, subject)
            require(approval == validate_approval(vault, plan_id), "approval_changed_during_publication")
            receipt = sign(_completion_body(vault, plan_id, approval), receiver_key(vault))
            append(_completion_path(vault, plan_id), encoded(receipt))
            require(_read_completion(vault, plan_id, approval), "publication_completion_missing")
        return result


def verify(repo, plan_id):
    """Read back the exact approved mirror updates from the issuing Git vault."""
    vault = common(repo)
    subject = _approved_main_subject(vault, plan_id, validate_approval(vault, plan_id))
    observed = observe_updates(vault, subject)
    require_vault(vault, subject)
    require(matches_updates(subject, observed), "publication_readback_unknown")
    return dict(status="verified", plan_id=plan_id, updates=subject["updates"])


def publication_status(repo, plan_id):
    """Inspect historical completion using only the local Git vault."""
    vault = common(repo)
    approval = validate_approval(vault, plan_id)
    subject = _pending_main_subject(vault, plan_id, approval)
    # Completion can become durable while the approved subject is being validated.
    complete = subject is None or _read_completion(vault, plan_id, approval)
    return dict(status="completed" if complete else "pending", plan_id=plan_id)


def reconcile(repo, plan_id):
    """Record completion after exact mirror readback, with no public writes."""
    return _observe_and_complete(common(repo), plan_id)


def _retry_sources(objects, head):
    # Freeze named sources while Git can still disambiguate them (including
    # peeled tags and short ref names). This only serves read-only retries.
    names = {"@", "HEAD"}
    for length in range(4, len(head) + 1):
        names.add(head[:length])
    for ref in git(objects, "for-each-ref", "--format=%(refname)").splitlines():
        names.update((ref, ref.removeprefix("refs/"), ref.split("/", 2)[-1]))
        if ref.startswith("refs/remotes/") and ref.endswith("/HEAD"):
            names.add(ref[len("refs/remotes/"):-len("/HEAD")])
    names.update(name for name in ("FETCH_HEAD", "ORIG_HEAD") if (objects / name).exists())
    ordered = sorted(names)
    revisions = "".join(name + "^{commit}\n" for name in ordered)
    resolved = git(objects, "cat-file", "--batch-check=%(objectname)", input=revisions).splitlines()
    return [name for name, sha in zip(ordered, resolved, strict=True) if sha == head]


def _check_disposable_tree(child_fd, vault, root):
    # fwalk and rmtree both anchor their descent to the opened plan directory.
    # A mounted subtree (including a Linux bind mount) can contain live data.
    mountinfo = Path("/proc/self/mountinfo")
    if sys.platform.startswith("linux"):
        for line in mountinfo.read_text().splitlines():
            mount = re.sub(r"\\([0-7]{3})", lambda match: chr(int(match[1], 8)), line.split()[4])
            mount = Path(mount)
            require(not (mount.is_relative_to(root) or
                         (mount != vault and mount.is_relative_to(vault) and root.is_relative_to(mount))),
                    "mounted_prepared_store")

    def fail(error):
        raise error

    device = os.fstat(child_fd).st_dev
    for path, directories, files, fd in os.fwalk(".", dir_fd=child_fd, onerror=fail):
        if path == ".":
            require(set(directories) <= {"branches", "info", "logs", "objects", "refs"}
                    and set(files) <= {"HEAD", "config", "index", "description", "packed-refs", "shallow",
                                       "COMMIT_EDITMSG", "FETCH_HEAD", "ORIG_HEAD", "retirement.json"},
                    "unexpected_prepared_store_entry")
        else:
            require(not {"HEAD", "config"} <= set(files), "nested_git_repository")
        for name in directories + files:
            info = os.stat(name, dir_fd=fd, follow_symlinks=False)
            require(info.st_dev == device and info.st_uid == os.getuid()
                    and (stat.S_ISREG(info.st_mode) or stat.S_ISDIR(info.st_mode)),
                    "unsafe_prepared_store_entry")
            require(name not in {".git", "commondir", "gitdir", "worktrees", "modules"}
                    and not name.endswith(".lock"), "prepared_store_in_use")


@contextmanager
def _retirement_fence(vault, root):
    flags = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
    with ExitStack() as stack:
        fd = os.open(vault, flags)
        stack.callback(os.close, fd)
        vault_info = os.fstat(fd)
        require(vault_info.st_uid == os.getuid() and not vault_info.st_mode & 0o022, "insecure_custody")
        for name in root.relative_to(vault).parts:
            fd = os.open(name, flags, dir_fd=fd)
            stack.callback(os.close, fd)
            info = os.fstat(fd)
            require(info.st_dev == vault_info.st_dev, "mounted_prepared_store")
            require(info.st_uid == os.getuid() and not info.st_mode & (0o022 if name == "workbay" else 0o077),
                    "insecure_custody")
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            raise PublicationHeld("prepared_store_in_use") from exc
        yield fd


def _claim_store(vault, plan_fd, child_fd, objects, subject, plan_id, identity):
    head = subject["prepared_commit"]
    _validate_objects(objects, subject)
    require((objects / "HEAD").read_text() == "ref: refs/workbay/prepared\n"
            and common(objects) == objects
            and git(objects, "rev-parse", "HEAD") == head
            and git(objects, "rev-parse", "refs/workbay/checked-export") == subject["export_commit"],
            "unexpected_prepared_store")
    record = dict(schema="workbay/prepared-store-retirement@1", plan_id=plan_id, identity=identity,
                  head=head, sources=_retry_sources(objects, head))
    # Commit the metadata inside the store first. Rename exposes the retry
    # record and withdraws the object path in a single directory operation.
    os.fchmod(child_fd, 0o700)
    append(objects / "retirement.json", encoded(sign(record, receiver_key(vault))))
    require(os.path.samestat(os.fstat(child_fd), objects.lstat()), "prepared_store_replaced")
    os.rename("objects.git", ".retired", src_dir_fd=plan_fd, dst_dir_fd=plan_fd)


def retire_completed(repo, plan_id):
    """Explicit per-plan reclamation. Only the issuing vault's default store is disposable."""
    require_plan_id(plan_id)
    vault = common(repo)
    root = authority(vault) / "prepared" / plan_id
    require(store(repo) == root.parent, "retirement_requires_default_store")
    require(shutil.rmtree.avoids_symlink_attacks, "safe_directory_removal_unavailable")
    with _retirement_fence(vault, root) as fd, ExitStack() as stack:
        raw = private_bytes(root / "plan.json")
        subject = json.loads(raw)
        require(encoded(subject) == raw, "plan_encoding_mismatch")
        _require_completion(vault, plan_id, subject)
        stack.enter_context(_execution_lock(vault, plan_id, existing_only=True))
        record = _retirement_record(vault, root, plan_id)
        objects = root / (".retired" if record else "objects.git")
        receiver = subject["remote"]
        if receiver["local_identity"] is not None:
            destination = Path(receiver["push_url"].removeprefix("file://"))
            require(not destination.resolve().is_relative_to(objects), "prepared_store_is_receiver")
        child = os.open(objects.name, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=fd)
        stack.callback(os.close, child)
        info = os.fstat(child)
        require(info.st_dev == os.fstat(fd).st_dev and info.st_uid == os.getuid()
                and not objects.is_mount(), "unsafe_prepared_store")
        _check_disposable_tree(child, vault, objects)
        identity = [info.st_dev, info.st_ino]
        if record is None:
            _claim_store(vault, fd, child, objects, subject, plan_id, identity)
        else:
            require(record["identity"] == identity and record["head"] == subject["prepared_commit"],
                    "prepared_store_replaced")
        # Also finish a predecessor's interrupted rename sync before unlinking.
        os.fsync(fd)
        names = set(os.listdir(child)) - {"retirement.json"}
        for name in names:
            if stat.S_ISDIR(os.stat(name, dir_fd=child, follow_symlinks=False).st_mode):
                shutil.rmtree(name, dir_fd=child)
            else:
                os.unlink(name, dir_fd=child)
        os.fsync(child)
        return dict(status="retired" if names else "already_retired", plan_id=plan_id)


def effect(repo, plan_id, *, remote=None, refspecs=None):
    """Shared effect API. No boolean, caller receipt, executor, or extra update
    can authorize a main push. Resolved plans always consume this boundary.
    """
    subject, objects = load(repo, plan_id)
    if remote is not None:
        require(remote_identity(repo, remote) == subject["remote"], "requested_tuple_changed")
    if refspecs is not None:
        options = {}
        if objects is None:
            record = _retirement_record(repo, store(repo) / plan_id, plan_id)
            require(record and record["head"] == subject["prepared_commit"], "retirement_binding_mismatch")
            options["retired"] = record
        identity, updates = resolve_updates(repo, objects or repo, remote or subject["remote"]["requested"], refspecs,
                                            transport=subject.get("transport", {}), **options)
        # The observed old values can now equal the approved new values on an
        # identical retry. They never replace the plan's bound preimage below.
        requested = [(u["destination"], u["new"]) for u in updates]
        frozen = [(u["destination"], u["new"]) for u in subject["updates"]]
        require(identity == subject["remote"] and requested == frozen, "requested_tuple_changed")
    if _publishes_main(subject):
        vault = Path(subject["source"]["common_dir"])
        return _observe_and_complete(vault, plan_id, effect_source=(repo, objects))
    status = _effect_updates(repo, plan_id, subject, objects)
    return dict(status=status, plan_id=plan_id, updates=subject["updates"])


def _effect_updates(repo, plan_id, subject, objects, *, approval=None, complete=False):
    main = _publishes_main(subject)
    require(objects is not None or complete, "publication_completion_required")
    current = observe_updates(objects or common(repo), subject)
    # CON-11: repeat source/endpoint/custody validation after the network wait.
    live_subject, _ = load(repo, plan_id)
    require(live_subject == subject, "plan_digest_mismatch")
    if matches_updates(subject, current):
        if main:
            require(approval == validate_approval(repo, plan_id), "approval_changed_during_publication")
        return "already_applied"
    require(not complete, "publication_already_completed")
    for u in subject["updates"]:
        require(current.get(u["destination"]) == u["old"], "remote_tip_changed_prepare_again")
        if u["destination"].startswith("refs/heads/") and u["old"]:
            git(objects, "merge-base", "--is-ancestor", u["old"], u["new"])
        elif u["destination"].startswith("refs/tags/"):
            require(u["old"] in (None, u["new"]), "existing_version_tag_requires_bump")
    leases = [f"--force-with-lease={u['destination']}:{u['old'] or ''}" for u in subject["updates"]]
    specs = [f"{u['new']}:{u['destination']}" for u in subject["updates"]]
    load(repo, plan_id)
    if main:
        require(approval == validate_approval(repo, plan_id), "approval_changed_during_publication")
    # FF proof above + exact expected-old leases + atomic update set. Never raw
    # --force, HEAD, or a second export after approval. A racing writer loses CAS.
    git(
        objects,
        "-c",
        "push.followTags=false",
        "push",
        "--atomic",
        *leases,
        subject["remote"]["push_url"],
        *specs,
        transport=subject.get("transport", {}),
    )
    observed = observe_updates(objects, subject)
    require(matches_updates(subject, observed), "publication_readback_unknown")
    return "published"


def operator(repo, operation, plan_id=None):
    """Only explicit operator setup/approval can create key/approval material.
    Like native recovery, a real operator terminal is the trust assumption, not
    an unforgeable human detector when an unrestricted same-UID agent has a PTY.
    """
    require(sys.stdin.isatty() and os.isatty(sys.stdin.fileno()), "operator_tty_required")
    if operation == "setup":
        print("Set up a dedicated remote-main publication issuer. Type setup remote-main:", file=sys.stderr, flush=True)
        require(sys.stdin.readline().strip() == "setup remote-main", "operator_confirmation_mismatch")
        root = authority(repo)
        private_dir(root)
        if not (root / "receiver.key").exists():
            append(root / "receiver.key", os.urandom(32))
        receiver_key(repo)
        return dict(status="issuer_ready")
    require(operation == "approve", "unknown_operator_operation")
    subject, objects = load(repo, plan_id)
    require(objects is not None, "publication_already_completed")
    key = receiver_key(repo)
    current = remote_refs(objects, subject["remote"], destinations=[u["destination"] for u in subject["updates"]],
                          transport=subject.get("transport", {}))
    require(
        all(current.get(u["destination"]) == u["old"] for u in subject["updates"]), "remote_tip_changed_prepare_again"
    )
    print(json.dumps(dict(plan_id=plan_id, subject=subject), indent=2), file=sys.stderr)
    print(
        "Approve this exact repository/remote/ref/commit/update set. Enter plan SHA-256:", file=sys.stderr, flush=True
    )
    require(sys.stdin.readline().strip() == plan_id, "operator_confirmation_mismatch")
    # Revalidate after the human wait; CAS still protects the later effect.
    load(repo, plan_id)
    receipt = dict(
        schema=SCOPE,
        plan_id=plan_id,
        issuer=hashlib.sha256(key).hexdigest(),
        operator_uid=os.getuid(),
        operator=pwd.getpwuid(os.getuid()).pw_name,
        approved_at=datetime.now(timezone.utc).isoformat(),
        # Commit the plan and its approval together in the common Git vault.
        subject=subject,
    )
    custody = authority(repo)
    path = custody / "approvals" / (plan_id + ".json")
    if path.exists():
        validate_approval(repo, plan_id)
    else:
        append(path, encoded(sign(receipt, key)))
    _sync_custody_entries(custody, path.parent)
    return dict(status="approved", plan_id=plan_id)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(
        description="Retire a completed plan's private Git object store in the current repository.",
        epilog="Drain workers running older publication code before using cooperative store retirement.",
    )
    parser.add_argument("operation", choices=["retire-completed"])
    parser.add_argument("--prepared", required=True, metavar="PLAN_ID")
    args = parser.parse_args()
    try:
        print(json.dumps(retire_completed(Path.cwd(), args.prepared)))
    except (OSError, ValueError, KeyError, TypeError, subprocess.SubprocessError) as error:
        print(json.dumps(dict(status="retirement_held", plan_id=args.prepared, reason=str(error))))
        sys.exit(HELD)
