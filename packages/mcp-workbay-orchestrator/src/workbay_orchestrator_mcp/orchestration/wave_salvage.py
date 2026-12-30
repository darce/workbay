"""Save private wave clones and retire only verified, inactive checkouts."""

from __future__ import annotations

import argparse
import codecs
import hashlib
import json
import math
import os
import re
import shutil
import stat
import subprocess
import tempfile
from contextlib import ExitStack, contextmanager
from pathlib import Path

from . import wave_executor as executor

_PROC = Path("/proc")
_GIT_DIRS = {
    "branches",
    "hooks",
    "info",
    "logs",
    "objects",
    "rebase-apply",
    "rebase-merge",
    "refs",
    "rr-cache",
    "sequencer",
    "worktrees",
}


class SalvageRefused(Exception):
    job_id: str | None = None

    def __init__(self, reason: str):
        self.reason = reason
        super().__init__(reason)


def _require(condition, reason="invalid_layout"):
    if not condition:
        raise SalvageRefused(reason)


def _git(repo, *args, work=None, data=b"", output=subprocess.PIPE):
    # Never discover a repository in the checkout or inherit the caller's Git
    # settings. Only the private metadata copy sees the working directory.
    env = {
        "PATH": os.defpath,
        "LC_ALL": "C",
        "HOME": "/nonexistent",
        "GIT_CONFIG_NOSYSTEM": "1",
        "GIT_CONFIG_GLOBAL": os.devnull,
        "GIT_TERMINAL_PROMPT": "0",
        "GIT_OPTIONAL_LOCKS": "0",
        "GIT_NO_REPLACE_OBJECTS": "1",
        "GIT_NO_LAZY_FETCH": "1",
        "GIT_AUTHOR_NAME": "WorkBay",
        "GIT_COMMITTER_NAME": "WorkBay",
        "GIT_AUTHOR_EMAIL": "salvage@localhost",
        "GIT_COMMITTER_EMAIL": "salvage@localhost",
        "GIT_AUTHOR_DATE": "@1000000000 +0000",
        "GIT_COMMITTER_DATE": "@1000000000 +0000",
    }
    if work:
        env.update(GIT_DIR=str(repo), GIT_WORK_TREE=str(work), GIT_INDEX_FILE=str(repo / "index"))
    cmd = [
        "git",
        "-c", "core.hooksPath=/dev/null",
        "-c", "core.fsmonitor=false",
        "-c", "core.fsync=committed,pack-metadata,reference",
        *args,
    ]
    try:
        result = subprocess.run(
            cmd,
            cwd=repo,
            env=env,
            timeout=120,
            check=True,
            input=data if isinstance(data, bytes) else None,
            stdin=None if isinstance(data, bytes) else data,
            stdout=output,
            stderr=subprocess.PIPE,
        )
    except (subprocess.SubprocessError, OSError) as exc:
        raise SalvageRefused("git_failed") from exc
    # Git can skip broken refs and unreadable paths with only a warning.
    _require(not result.stderr, "git_warning")
    return result.stdout or b""


def _oid(repo, *args, **kwargs):
    oid = _git(repo, *args, **kwargs).strip().decode("ascii")
    _require(len(oid) in (40, 64) and executor._full_oid(oid, len(oid)), "invalid_oid")
    return oid


def _wave(repo, wave):
    executor._safe_identifier(wave, "wave")
    repo = Path(repo).absolute()
    _require(repo.resolve(strict=True) == repo and repo.is_dir())
    _require(_git(repo, "rev-parse", "--absolute-git-dir") == os.fsencode(repo) + b"\n", "invalid_repo")
    _require(_git(repo, "rev-parse", "--is-bare-repository") == b"true\n", "invalid_repo")
    if (repo / "objects/info/alternates").exists():
        # Git resolves relative paths and walks nested alternate stores.
        for line in _git(repo, "count-objects", "-v").split(b"\n"):
            if line.startswith(b"alternate: "):
                raw = line.removeprefix(b"alternate: ")
                if raw.startswith(b'"'):
                    raw = codecs.escape_decode(raw[1:-1])[0]
                objects = Path(os.fsdecode(raw)).resolve()
                _require(not objects.is_relative_to(repo / "workbay-waveexecutor"), "unsafe_alternate")
    root = repo
    for part in ("workbay-waveexecutor", "waves", wave):
        root /= part
        _require(not root.is_symlink() and (not root.exists() or root.is_dir()))
    return repo, root


def _state(d):
    _require(executor._full_oid(d.name, 40) and not d.is_symlink() and d.is_dir())
    for entry in d.iterdir():
        _require(not entry.is_symlink())
        if entry.name == ".checkout.releasing" and entry.is_dir():
            raise SalvageRefused("release_incomplete")
        if entry.name in {"checkout", "checkout.retiring"}:
            _require(entry.is_dir())
        else:
            _require(
                entry.is_file()
                and (
                    entry.name in {"state.json", "worker.lock", "state.lock", "wave-brief.txt", "retired.json"}
                    or entry.name == "retiring.inventory"
                    or re.fullmatch(r"\.retiring\.inventory\.[a-z0-9_]{8}", entry.name)
                    or re.fullmatch(r"result-(implement|review|fix|test)\.json(?:\.schema\.json)?", entry.name)
                    or re.fullmatch(r"result-(implement|review|fix)\.json\.(?:error|telemetry)\.json", entry.name)
                    or re.fullmatch(r"\.retired\.json\.\d+\.\d+\.tmp", entry.name)
                    or re.fullmatch(r"\.state\.json\.[0-9]+\.[0-9]+\.tmp", entry.name)
                    or re.fullmatch(r"tmp[a-z0-9_]{8}", entry.name)
                )
            )
    s = executor._read_json(d / "state.json")
    lane = executor._safe_identifier(s.get("lane_id"), "lane_id")
    _require(
        type(s.get("schema_version")) is int
        and s["schema_version"] == executor._SCHEMA_VERSION
        and s.get("job_id") == d.name
        and s.get("wave") == d.parent.parent.name
        and s.get("branch") == f"lane/{lane}"
        and s.get("checkout") == str(d / "checkout")
        and type(s.get("attempt")) is int
        and s["attempt"] > 0
        and executor._full_oid(s.get("plan_digest"), 64)
        and any(executor._full_oid(s.get("base_sha"), n) for n in (40, 64))
        and isinstance(s.get("plan"), dict)
        and isinstance(s.get("stages"), dict)
        and s.get("status") in ("queued", "starting", "running", "done", "lost", "unknown")
        and all(
            type(s.get(k)) in (int, float) and math.isfinite(s[k]) and s[k] > 0
            for k in ("deadline_monotonic", "created_at")
        )
        and isinstance(s.get("boot_id"), str)
        and s["boot_id"]
        and "terminal_reason" in s
        and isinstance(s["terminal_reason"], (str, type(None)))
        and (
            "job_unit" not in s
            or (isinstance(s["job_unit"], str) and re.fullmatch(r"workbay-job-[0-9a-f]{64}\.service", s["job_unit"]))
        ),
        "invalid_job_state",
    )
    if s["plan"]:
        _require(executor._sha256(executor._canonical(s["plan"])) == s["plan_digest"], "invalid_job_state")
        identity = {key: s[key] for key in ("wave", "lane_id", "attempt", "plan_digest")}
        _require(executor._sha256(executor._canonical(identity))[:40] == d.name, "invalid_job_state")
    else:
        _require(s["plan_digest"] == "0" * 64, "invalid_job_state")
    return s


def _check_git_dir(parts):
    """Reject metadata directories that could hold unsaved object stores."""
    match parts:
        case ("modules",) | ("worktrees", _, "modules"):
            raise SalvageRefused("nested_repository")
        case (name,):
            _require(name in _GIT_DIRS)
        case ("objects" | "refs" | "logs", *_):
            return
        case ("worktrees" | "rr-cache", _):
            return
        case ("worktrees", _, "logs" | "refs", *_):
            return
        case ("worktrees", _, "info" | "rebase-apply" | "rebase-merge" | "sequencer"):
            return
        case _:
            raise SalvageRefused("invalid_layout")


def _inventory(c, entries=None):
    """Fingerprint even ignored files and Git metadata without following links."""
    _require(not c.is_symlink() and c.is_dir(), "checkout_changed")
    fingerprint = hashlib.sha256()
    size = 0
    stack = [c]
    while stack:
        path = stack.pop()
        info = path.lstat()
        rel = path.relative_to(c)
        # Renaming the checkout changes only the root directory's ctime.
        signature = (
            info.st_dev,
            info.st_ino,
            info.st_mode,
            info.st_size,
            info.st_mtime_ns,
            info.st_ctime_ns if path != c else None,
        )
        key = os.fsencode(rel) + b"\0"
        fingerprint.update(key + repr(signature).encode())
        if entries is not None:
            stable = signature
            if stat.S_ISDIR(info.st_mode):
                # Release opens directories to their owner, then removes children.
                stable = (info.st_dev, info.st_ino, info.st_mode | stat.S_IRWXU)
            elif stat.S_ISREG(info.st_mode):
                # Unlinking a sibling hard link changes ctime on the survivor.
                with path.open("rb") as stream:
                    stable = (*signature[:-1], hashlib.file_digest(stream, "sha256").digest())
            entries.add(hashlib.sha256(key + repr(stable).encode()).digest())
        if stat.S_ISDIR(info.st_mode):
            if len(rel.parts) > 1 and rel.parts[0] == ".git":
                _check_git_dir(rel.parts[1:])
            stack.extend(sorted(path.iterdir()))
        elif stat.S_ISREG(info.st_mode):
            size += info.st_size
        else:
            _require(stat.S_ISLNK(info.st_mode) and rel.parts[0] != ".git")
        if path.name == ".git" and path != c / ".git":
            raise SalvageRefused("nested_repository")
    return fingerprint.hexdigest(), size


def _save_digest(result):
    fields = {key: result[key] for key in ("outcome", "ref", "tip", "head", "fingerprint")}
    return hashlib.sha256(executor._canonical(fields).encode()).digest()


def _record_inventory(pending, result):
    entries = set()
    _require(_inventory(pending, entries)[0] == result["fingerprint"], "checkout_changed")
    # Keep the bounded JSON receipt small even for large clones. Publish
    # the inventory durably before the receipt authorizes partial removal.
    result["outcome"] = result["state"]
    data = _save_digest(result) + b"".join(sorted(entries))
    target = pending.parent / "retiring.inventory"
    with tempfile.NamedTemporaryFile(dir=pending.parent, prefix=".retiring.inventory.", delete=False) as f:
        f.write(data)
        f.flush()
        os.fsync(f.fileno())
    os.replace(f.name, target)
    executor._fsync_dir(pending.parent)
    result["inventory_sha256"] = hashlib.sha256(data).hexdigest()


def _check_remaining(pending, result):
    path = pending.parent / "retiring.inventory"
    _require(not path.is_symlink() and path.is_file(), "invalid_receipt")
    data = path.read_bytes()
    _require(hashlib.sha256(data).hexdigest() == result.get("inventory_sha256"), "invalid_receipt")
    _require(data[:32] == _save_digest(result), "invalid_receipt")
    if result["state"] == "prepared" or not pending.exists():
        return
    saved = {data[i : i + 32] for i in range(32, len(data), 32)}
    remaining = set()
    _inventory(pending, remaining)
    _require(remaining <= saved, "checkout_changed")


def _prepare(tmp, repo, c, base):
    source = c / ".git"
    _require(source.is_dir() and (source / "objects").is_dir())
    _require((source / "HEAD").is_file())
    _require(not (source / "index").exists() or (source / "index").is_file())
    for name in ("commondir", "shallow", "info/grafts"):
        _require(not (source / name).exists())
    objects = os.fsencode(repo / "objects")
    _require(b"\n" not in objects)
    alternate = source / "objects/info/alternates"
    _require(not alternate.is_symlink())
    if alternate.exists():
        _require(alternate.is_file())
        with alternate.open("rb") as stream:
            _require(stream.read(len(objects) + 2) in (objects, objects + b"\n"))
    fmt = "sha1" if len(base) == 40 else "sha256"
    _git(tmp, "init", "--bare", "-q", "--template=", "--initial-branch=main", f"--object-format={fmt}")
    for name in ("HEAD", "index", "packed-refs", "info/exclude"):
        if (source / name).is_file():
            (tmp / name).parent.mkdir(exist_ok=True)
            shutil.copyfile(source / name, tmp / name)
    shutil.copytree(source / "refs", tmp / "refs", dirs_exist_ok=True)
    for path in source.glob("sharedindex.*"):
        shutil.copyfile(path, tmp / path.name)
    shutil.copytree(
        source / "objects", tmp / "objects", dirs_exist_ok=True, ignore=shutil.ignore_patterns("alternates")
    )
    # Enumerate only the checkout's objects before exposing the wave store.
    listing = _git(tmp, "cat-file", "--batch-all-objects", "--batch-check=%(objectname) %(objecttype)")
    commits = {row.split()[0].decode("ascii") for row in listing.splitlines() if row.endswith(b" commit")}
    info = tmp / "objects/info"
    info.mkdir(exist_ok=True)
    (info / "alternates").write_bytes(objects + b"\n")
    (tmp / "info").mkdir(exist_ok=True)
    (tmp / "info/attributes").write_text("* -text -crlf -ident -filter -working-tree-encoding\n")
    return commits


def _trees(tmp, c, result):
    if not (tmp / "index").exists():
        if all(entry.name == ".git" for entry in c.iterdir()):
            tree = _oid(tmp, "rev-parse", "HEAD^{tree}")
            return tree, tree
        _git(tmp, "read-tree", "HEAD", work=c)

    def git(*args):
        return _git(tmp, *args, work=c)

    _require(not git("ls-files", "-u", "-z"), "index_unmerged")
    _require(
        not any(row.startswith(b"160000 ") for row in git("ls-files", "-s", "-z").split(b"\0")), "nested_repository"
    )
    ignored = git("ls-files", "-o", "-i", "--exclude-standard", "-z").split(b"\0")[:-1]
    result.update(
        ignored_count=len(ignored), ignored_names=[p.decode("utf-8", "backslashreplace") for p in ignored[:20]]
    )
    new = git("ls-files", "-o", "--exclude-standard", "-z").split(b"\0")[:-1]
    _require(sum((c / os.fsdecode(p)).lstat().st_size for p in new) <= 512 * 1024**2, "untracked_too_large")
    staged = _oid(tmp, "write-tree", work=c)
    # Discard cached stat data, assume-unchanged and skip-worktree bits.
    (tmp / "index").unlink()
    git("read-tree", staged)
    git("add", "--all", "--", ":/")
    return staged, _oid(tmp, "write-tree", work=c)


def _commit(tmp, tree, parents, message):
    args = [arg for parent in parents for arg in ("-p", parent)]
    return _oid(tmp, "commit-tree", tree, *args, "-m", message)


def _ref_parent(tmp, oid):
    """Make non-commit refs recoverable under a commit, including tag messages."""
    kind = _git(tmp, "cat-file", "-t", oid).strip()
    if kind == b"commit":
        return oid
    parents = []
    tree = oid
    if kind != b"tree":
        blob = oid
        if kind == b"tag":
            # A tree cannot directly point to a tag. Preserve the exact tag
            # payload as a blob and link its target through a parent.
            payload = _git(tmp, "cat-file", "tag", oid)
            blob = _oid(tmp, "hash-object", "-w", "--stdin", data=payload)
            target = payload.splitlines()[0].removeprefix(b"object ").decode("ascii")
            _require(executor._full_oid(target, len(oid)), "invalid_tag")
            parents.append(_ref_parent(tmp, target))
        tree = _oid(tmp, "mktree", data=f"100644 blob {blob}\t{oid}\n".encode())
    return _commit(tmp, tree, parents, f"WorkBay ref {oid}")


def _snapshot(tmp, repo, c, result, base, tips):
    head = result["head"]
    staged, work = _trees(tmp, c, result)
    tips.update(_git(tmp, "for-each-ref", "--format=%(objectname)").decode().splitlines())
    log = c / ".git/logs/refs/stash"
    if log.exists():
        for line in log.read_bytes().splitlines():
            tips.add(line.split()[1].decode("ascii"))
    # Exclude ordinary bare history, but keep our previous saves out of the
    # comparison so publishing one cannot change the next snapshot's parents.
    roots = _git(repo, "for-each-ref", "--format=%(objectname) %(refname)")
    exclusions = [
        b"^" + row.split()[0] for row in roots.splitlines() if not row.split()[1].startswith(b"refs/workbay/salvage/")
    ]
    _require(all(executor._full_oid(tip, len(head)) for tip in tips), "invalid_ref")
    tips.add(head)
    revisions = [oid.encode() for oid in sorted(tips)] + exclusions
    objects = _git(
        tmp, "rev-list", "--parents", "--objects", "--no-object-names", "--stdin", data=b"\n".join(revisions) + b"\n"
    )
    missing, ancestors = set(), set()
    for line in objects.decode().splitlines():
        oid, *direct_parents = line.split()
        if oid in tips:
            missing.add(oid)
        ancestors.update(direct_parents)
    parents = [] if head in missing and head in ancestors else [head]
    parents.extend(sorted({_ref_parent(tmp, oid) for oid in missing - ancestors - {head}}))
    if staged != _oid(tmp, "rev-parse", "HEAD^{tree}"):
        parents.append(_commit(tmp, staged, [head], "WorkBay index"))
    if head == base and not objects and len(parents) == 1 and staged == work:
        return None
    return _commit(tmp, work, parents, "WorkBay salvage")


def _prefix(s):
    return f"refs/workbay/salvage/{s['wave']}/{s['lane_id']}/{s['job_id']}/"


def _complete(repo, tip):
    _require(_git(repo, "cat-file", "-t", tip) == b"commit\n", "invalid_tip")
    objects = _git(repo, "rev-list", "--objects", "--no-object-names", "--missing=print", tip)
    _require(objects and b"?" not in objects, "missing_object")


def _verify(repo, s, result):
    _require("ref" in result and "tip" in result, "invalid_receipt")
    ref, tip = result["ref"], result["tip"]
    outcome = result["state"] if result["state"] in ("saved", "nothing_to_save") else result.get("outcome")
    _require(outcome == ("nothing_to_save" if ref is None else "saved"), "invalid_receipt")
    if ref is None:
        _require(tip is None and result["head"] == s["base_sha"], "invalid_receipt")
        tip = s["base_sha"]
        _require(_git(repo, "for-each-ref", "--contains", tip, "--count=1"), "missing_base")
    else:
        _require(
            isinstance(ref, str)
            and re.fullmatch(re.escape(_prefix(s)) + r"\d+", ref)
            and executor._full_oid(tip, len(s["base_sha"])),
            "invalid_receipt",
        )
        _require(_oid(repo, "rev-parse", "--verify", ref) == tip, "ref_mismatch")
    _complete(repo, tip)


def _publish(tmp, repo, s, tip):
    prefix = _prefix(s)
    rows = _git(repo, "for-each-ref", "--format=%(refname) %(objectname)", prefix)
    number = 1
    for row in rows.decode().splitlines():
        ref, existing = row.split()
        if existing == tip:
            return ref
        number = max(number, int(ref.removeprefix(prefix)) + 1)
    # Move a completed pack, never fetch from a clone with untrusted config.
    with tempfile.TemporaryFile() as pack:
        _git(
            tmp,
            "pack-objects",
            "--stdout",
            "--revs",
            "--quiet",
            data=f"{tip}\n^{s['base_sha']}\n".encode(),
            output=pack,
        )
        pack.seek(0)
        _git(repo, "index-pack", "--stdin", data=pack)
    ref = prefix + str(number)
    _complete(repo, tip)
    _git(repo, "update-ref", "--no-deref", ref, tip, "0" * len(tip))
    return ref


def _save(repo, d, s):
    c = d / "checkout"
    result = dict(
        job_id=d.name,
        lane_id=s["lane_id"],
        ref=None,
        tip=None,
        state="no_checkout",
        bytes=0,
        ignored_count=0,
        ignored_names=[],
    )
    _require(not (d / "checkout.retiring").exists(), "delete_incomplete")
    if not c.exists():
        return result
    fingerprint, size = _inventory(c)
    result.update(fingerprint=fingerprint, bytes=size, checkout_inode=c.lstat().st_ino)
    with tempfile.TemporaryDirectory(prefix="wave-salvage-") as scratch:
        tmp = Path(scratch)
        tips = _prepare(tmp, repo, c, s["base_sha"])
        if not (tmp / "index").exists():
            # A host with only a wave-base ref can leave the clone's HEAD unborn.
            if not _git(tmp, "rev-parse", "--revs-only", "HEAD"):
                branch = os.fsdecode(_git(tmp, "symbolic-ref", "--no-recurse", "HEAD").rstrip(b"\n"))
                _git(tmp, "check-ref-format", branch)
                _require(branch.startswith("refs/heads/") and not (tmp / branch).exists())
                (tmp / "HEAD").write_text(s["base_sha"] + "\n")
        result["head"] = _oid(tmp, "rev-parse", "--verify", "HEAD^{commit}")
        tip = _snapshot(tmp, repo, c, result, s["base_sha"], tips)
        _require(_inventory(c)[0] == fingerprint, "checkout_changed")
        if tip:
            result.update(ref=_publish(tmp, repo, s, tip), tip=tip, state="saved")
        else:
            result.update(state="nothing_to_save")
    _verify(repo, s, result)
    return result


def salvage_job(repo, wave, job_id):
    try:
        repo, root = _wave(repo, wave)
        _require(executor._full_oid(job_id, 40) and not (root / "jobs").is_symlink())
        d = root / "jobs" / job_id
        return _save(repo, d, _state(d))
    except (ValueError, KeyError, IndexError, OverflowError, RecursionError, OSError) as exc:
        raise SalvageRefused("invalid_job_state") from exc


def _unit_active(unit):
    try:
        answer = subprocess.run(
            ["systemctl", "--user", "show", unit, "--property=ActiveState", "--value"],
            capture_output=True,
            timeout=5,
            check=True,
        ).stdout.strip()
    except (OSError, subprocess.SubprocessError):
        return None
    if answer in (b"inactive", b"failed"):
        return False
    if answer in (b"active", b"activating", b"deactivating", b"reloading"):
        return True
    return None


def _inactive(probe, unit):
    try:
        answer = probe(unit)
    except Exception as exc:
        raise SalvageRefused("activity_unknown") from exc
    _require(answer is False, "wave_active" if answer is True else "activity_unknown")


def _idle(root):
    _require((_PROC / "self/cwd").exists(), "activity_unknown")
    for path in _PROC.glob("[0-9]*/cwd"):
        try:
            cwd = path.readlink()
        except (FileNotFoundError, ProcessLookupError):
            continue
        except OSError:
            # Protected user services can hide cwd. Lane children inherit the job cgroup.
            try:
                if path.parent.stat().st_uid != os.getuid():
                    continue
                cgroup = (path.parent / "cgroup").read_text(errors="surrogateescape")
            except (FileNotFoundError, ProcessLookupError):
                continue
            except OSError as exc:
                raise SalvageRefused("activity_unknown") from exc
            _require(cgroup.strip() and "/workbay-job-" not in cgroup, "activity_unknown")
            continue
        _require(not cwd.is_relative_to(root), "wave_active")


def _lock(stack, path):
    _require(not path.is_symlink() and (not path.exists() or path.is_file()))
    try:
        stack.enter_context(executor._FileLock(path, wait=False))
    except executor.ExecutorError as exc:
        raise SalvageRefused("wave_active") from exc


def _jobs(root):
    for entry in root.iterdir():
        _require(not entry.is_symlink())
        if entry.name == "coordinator.lock":
            _require(entry.is_file())
        else:
            _require(entry.name in {"identities", "locks", "jobs"} and entry.is_dir())
            if entry.name != "jobs":
                if entry.name == "identities":
                    pattern = r"[0-9a-f]{40}\.json|\.[0-9a-f]{40}\.json\.[0-9]+\.[0-9]+\.tmp"
                else:
                    pattern = r"identity-[0-9a-f]{40}\.lock"
                for item in entry.iterdir():
                    _require(not item.is_symlink() and item.is_file() and re.fullmatch(pattern, item.name))
    jobs = root / "jobs"
    return sorted(jobs.iterdir()) if jobs.exists() else []


def _plan(repo, d, s, apply):
    receipt = d / "retired.json"
    c = d / "checkout"
    pending = d / "checkout.retiring"
    if receipt.exists():
        result = executor._read_json(receipt)
        # Older completed receipts predate outcome. Never infer it for a pending deletion.
        if result.get("state") == "retired" and "outcome" not in result:
            result["outcome"] = "nothing_to_save" if result.get("ref") is None else "saved"
        _require(
            result.get("job_id") == d.name
            and result.get("lane_id") == s["lane_id"]
            and type(result.get("bytes")) is int
            and result["bytes"] >= 0
            and executor._full_oid(result.get("fingerprint"), 64)
            and executor._full_oid(result.get("head"), len(s["base_sha"]))
            and type(result.get("checkout_inode")) is int
            and (not pending.exists() or result["checkout_inode"] == pending.lstat().st_ino)
            and result.get("state") in ("prepared", "deleting", "retired")
            and result.get("outcome") in ("saved", "nothing_to_save")
            and "ref" in result and "tip" in result
            and not (pending.exists() and c.exists())
            and (result["state"] == "prepared" or not c.exists())
            and (result["state"] != "retired" or not pending.exists()),
            "invalid_receipt",
        )
        if result["state"] != "retired":
            _check_remaining(pending, result)
        _verify(repo, s, result)
        if result["state"] == "prepared":
            _require(_inventory(c if c.exists() else pending)[0] == result["fingerprint"], "checkout_changed")
        return result
    # A crash before the prepared receipt can leave an inventory beside the intact checkout.
    _require(not pending.exists() and (c.exists() or not (d / "retiring.inventory").exists()), "invalid_receipt")
    if apply:
        return _save(repo, d, s)
    return dict(
        job_id=d.name,
        lane_id=s["lane_id"],
        state="would_save" if c.exists() else "no_checkout",
        bytes=_inventory(c)[1] if c.exists() else 0,
    )


def _delete(repo, d, s, result):
    if result["state"] in ("no_checkout", "retired"):
        return
    receipt = d / "retired.json"
    c = d / "checkout"
    pending = d / "checkout.retiring"
    _verify(repo, s, result)
    _require(_state(d) == s, "checkout_changed")
    if result["state"] != "deleting" and result["state"] != "prepared":
        _require(c.is_dir() and not pending.exists(), "checkout_changed")
        _record_inventory(c, result)
        result["state"] = "prepared"
        executor._atomic_json(receipt, result)
    resuming = result["state"] == "deleting"
    if result["state"] == "prepared":
        if c.exists():
            _require(not pending.exists() and _inventory(c)[0] == result["fingerprint"], "checkout_changed")
            c.rename(pending)
            executor._fsync_dir(d)
        # Only a durable deleting receipt permits a partial tree on retry.
        result["state"] = "deleting"
        executor._atomic_json(receipt, result)
    _require(not c.is_symlink() and not c.exists() and not pending.is_symlink(), "checkout_changed")
    _verify(repo, s, result)
    try:
        if not resuming or pending.exists():
            if resuming:
                _check_remaining(pending, result)
            else:
                _require(_inventory(pending)[0] == result["fingerprint"], "checkout_changed")
            executor._remove_releasing(pending)
            executor._fsync_dir(d)
        result["state"] = "retired"
        executor._atomic_json(receipt, result)
        (d / "retiring.inventory").unlink(missing_ok=True)
    except OSError as exc:
        raise SalvageRefused("delete_incomplete") from exc


@contextmanager
def _job_scope(d):
    try:
        yield
    except SalvageRefused as exc:
        exc.job_id = d.name
        raise
    except (ValueError, KeyError, IndexError, OverflowError, RecursionError, OSError, TypeError) as exc:
        refusal = SalvageRefused("invalid_job_state")
        refusal.job_id = d.name
        raise refusal from exc


def _run(repo, wave, apply, probe, save_only=False):
    repo, root = _wave(repo, wave)
    if not root.exists():
        return dict(ok=True, state="absent", jobs=[], bytes=0)
    with ExitStack() as stack:
        if apply:
            _lock(stack, root / "coordinator.lock")
            _inactive(probe, f"workbay-wave-{wave}.service")
            _inactive(probe, f"workbay-wave-supervisor@{wave}.service")
        jobs = _jobs(root)
        states = []
        for d in jobs:
            with _job_scope(d):
                _require(executor._full_oid(d.name, 40) and not d.is_symlink() and d.is_dir())
                if apply:
                    for name in ("state.lock", "worker.lock"):
                        _lock(stack, d / name)
                s = _state(d)
                if apply:
                    default = "workbay-job-" + executor._sha256(f"{repo}:{d.name}") + ".service"
                    _inactive(probe, s.get("job_unit", default))
                states.append(s)
        if apply:
            _idle(root)
        results = []
        for d, s in zip(jobs, states):
            with _job_scope(d):
                results.append(_plan(repo, d, s, apply or save_only))
        if apply:
            _require(jobs == _jobs(root), "checkout_changed")
            _idle(root)
            for d, s, result in zip(jobs, states, results):
                with _job_scope(d):
                    _delete(repo, d, s, result)
        return dict(
            ok=True,
            state="saved" if save_only else "retired" if apply else "would_retire",
            jobs=results,
            bytes=sum(r["bytes"] for r in results),
        )


def retire_wave(repo, wave, *, apply=False, unit_active=_unit_active):
    try:
        return _run(repo, wave, apply, unit_active)
    except SalvageRefused as exc:
        return dict(ok=False, state="refused", reason=exc.reason, job_id=exc.job_id)
    except (ValueError, KeyError, IndexError, OverflowError, RecursionError, OSError, TypeError):
        return dict(ok=False, state="refused", reason="invalid_job_state", job_id=None)


def main():
    parser = argparse.ArgumentParser(add_help=False, allow_abbrev=False)
    parser.add_argument("action", choices=("save", "retire"))
    parser.add_argument("--repo", required=True)
    parser.add_argument("--wave", required=True)
    parser.add_argument("--apply", action="store_true")
    try:
        args = parser.parse_args()
        if args.action == "save":
            _require(not args.apply, "invalid_arguments")
            result = _run(args.repo, args.wave, False, None, save_only=True)
        else:
            result = retire_wave(args.repo, args.wave, apply=args.apply)
    except SalvageRefused as exc:
        result = dict(ok=False, state="refused", reason=exc.reason, job_id=exc.job_id)
    except SystemExit:
        result = dict(ok=False, state="refused", reason="invalid_arguments", job_id=None)
    except Exception:
        result = dict(ok=False, state="refused", reason="invalid_job_state", job_id=None)
    print(json.dumps(result))
    return 0 if result["ok"] else 3


if __name__ == "__main__":
    raise SystemExit(main())
