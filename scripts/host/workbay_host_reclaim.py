#!/usr/bin/env python3
"""Scheduled, user-owned macOS pressure observation and released-directory reclaim.

Standard library only, including under /usr/bin/python3 -I (Python 3.9).
Pressure is a signal; it never participates in admission.
"""
import argparse
import errno
import fcntl
import json
import os
import plistlib
import re
import secrets
import shutil
import socket
import sqlite3
import stat
import subprocess
import sys
import tempfile
import time
from contextlib import ExitStack, closing, contextmanager
from datetime import datetime, timezone
from pathlib import Path
from xml.parsers.expat import ExpatError

GIB = 1024 ** 3
TOMBSTONE = '.workbay-host-reclaim-'
CLASSES = ('scratch', 'lane', 'gate', 'evidence')
PRIVACY_EXCLUDES = ('Desktop', 'Documents', 'Downloads', 'Library/Safari', 'Library/Calendars',
                    'Library/Reminders', 'Library/Application Support/AddressBook',
                    'Library/Application Support/CallHistoryDB', 'Library/Application Support/MobileSync',
                    'Library/Cookies', 'Library/HomeKit', 'Library/Suggestions')
EXCLUDES = ('Library/Mail', 'Library/Messages', 'Library/Mobile Documents',
            'Library/Containers', 'Library/Group Containers', 'Pictures/Photos Library.photoslibrary') + PRIVACY_EXCLUDES
TASK_STATE_BATCH = 64
TASK_STATE_SCAN = 4096
TASK_STATE_SECONDS = 30
TASK_STATE_TTL = 86400
_REMOTE_RETENTION = 7 * TASK_STATE_TTL
_TASK_DIR = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
_TASK_FILE = os.O_RDONLY | os.O_NONBLOCK | os.O_NOFOLLOW
_TASK_RESERVED = {'operator-custody', 'tla', 'adjudication', 'remote-job-rescues'}
_TASK_HOLD_MARKERS = ('custody-hold.json', '.custody-hold', 'RETENTION.json')
_TERMINAL_LANES = ('merged', 'closed', 'closed_stale')
_REMOTE_MARKERS = ('result.json', 'spec.json', 'completion.json')
_REMOTE_TOMBSTONE_PREFIX = '.reap-tombstone-remote-exec-'
_REMOTE_TOMBSTONE = re.compile(re.escape(_REMOTE_TOMBSTONE_PREFIX) + r'([0-9a-f]+)-([0-9a-f]+)-[0-9a-f]{32}')
_PROBE_LOCK = re.compile(r'probe-launch-[0-9a-f]{32}-[0-9a-f]{32}\.lock')
_OID = re.compile(r'[0-9a-f]{40}|[0-9a-f]{64}')


class Refusal(Exception):
    def __init__(self, kind, message=''):
        super().__init__(message or kind)
        self.kind = kind


def timestamp(value):
    return datetime.fromtimestamp(value, timezone.utc).isoformat().replace('+00:00', 'Z')


def epoch(value):
    if not isinstance(value, str):
        raise ValueError('timestamp must be a string')
    parsed = datetime.fromisoformat(value.replace('Z', '+00:00'))
    if parsed.tzinfo is None:
        raise ValueError('timestamp must include a timezone')
    return parsed.timestamp()


def command(argv, timeout):
    return subprocess.run(argv, capture_output=True, timeout=timeout, check=False)


def atomic_json(path, value):
    path = Path(path)
    fd, temporary = tempfile.mkstemp(prefix='.' + path.name + '-', dir=str(path.parent))
    try:
        with os.fdopen(fd, 'w', encoding='utf-8') as stream:
            json.dump(value, stream, sort_keys=True, allow_nan=False)
            stream.write('\n')
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temporary, path)
        directory_fd = os.open(str(path.parent), os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(directory_fd)
        finally:
            os.close(directory_fd)
    finally:
        if os.path.lexists(temporary):
            os.unlink(temporary)


def regular_json(path, secure_uid=None):
    """Bounded read; neither marker nor registration final symlinks are followed."""
    fd = os.open(str(path), os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    with os.fdopen(fd, 'rb') as stream:
        info = os.fstat(stream.fileno())
        if secure_uid is not None and (info.st_uid != secure_uid or info.st_mode & 0o022):
            raise Refusal('registration_insecure')
        if not stat.S_ISREG(info.st_mode) or info.st_size > 2 * 1024 ** 2:
            raise ValueError('requires a regular JSON file of at most 2 MiB')
        value = json.loads(stream.read(2 * 1024 ** 2 + 1))
        if not isinstance(value, dict):
            raise ValueError('requires a JSON object')
        return value


def saved_json(path, default):
    try:
        return regular_json(path)
    except (OSError, ValueError):
        return default


def within(path, prefix):
    return path == prefix or prefix in path.parents


def _path_forms(path, follow=False):
    """Lexical and canonical spellings of path for overlap checks.

    realpath reads link metadata only; nothing is opened or listed. The final
    component is resolved only with follow=True (a held root's link target).
    """
    lexical = Path(os.path.normpath(os.path.abspath(os.fspath(path))))
    forms = {lexical, Path(os.path.realpath(str(lexical.parent))) / lexical.name}
    if follow:
        forms.add(Path(os.path.realpath(str(lexical))))
    return forms


def root_overlap(paths, config):
    """SECD-03: why deleting any of paths would reach another registered root.

    A held root may sit at or below a candidate (nested, symlinked or a
    symlink target), or above it; either way the recursive delete would cross
    into the held subtree. root_too_broad roots hold scope, not contents, so
    only nesting below the candidate counts for them. An eligible registered
    root at or below a candidate is never deleted as payload either.
    """
    forms = set().union(*(_path_forms(p) for p in paths))
    for row in config.get('held_roots', []):
        above = row.get('reason') != 'root_too_broad'
        for held in _path_forms(row['path'], follow=True):
            if any(within(held, form) or above and within(form, held) for form in forms):
                return 'hold_held_root_overlap'
    for item in config.get('roots', []):
        if any(within(root, form) for root in _path_forms(item, follow=True) for form in forms):
            return 'hold_registered_root_overlap'
    return None


def real_directory(path):
    """Reject symlinks in every component, including ancestors of a root."""
    return path.is_absolute() and str(path) == os.path.realpath(str(path)) and stat.S_ISDIR(path.lstat().st_mode)


def _task_stat(directory, name):
    return os.stat(name, dir_fd=directory, follow_symlinks=False)


def _task_exists(directory, name):
    try:
        _task_stat(directory, name)
    except FileNotFoundError:
        return False
    return True


def _task_identity(info):
    return info.st_dev, info.st_ino


def _task_version(info):
    return _task_identity(info), info.st_mode, info.st_nlink, info.st_size, info.st_mtime_ns, info.st_ctime_ns


@contextmanager
def _task_fd(name, flags, directory=None):
    fd = os.open(name, flags, 0o600, dir_fd=directory)
    try:
        yield fd
    finally:
        os.close(fd)


def _task_take_lock(fd):
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError as exc:
        raise Refusal('lock') from exc


@contextmanager
def task_state_lock(directory, name, *, create=False):
    """Use a producer's persistent sidecar without following links."""
    flags = _TASK_FILE
    if create:
        flags |= os.O_CREAT | os.O_RDWR
    with ExitStack() as stack:
        try:
            fd = stack.enter_context(_task_fd(name, flags, directory))
        except FileNotFoundError:
            if create:
                raise
            yield None
            return
        info = os.fstat(fd)
        if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
            raise Refusal('unsafe_entry')
        _task_take_lock(fd)
        if _task_identity(info) != _task_identity(_task_stat(directory, name)):
            raise Refusal('changed')
        yield fd


def _task_record(fd, limit=16 * 1024 ** 2):
    info = os.fstat(fd)
    if not stat.S_ISREG(info.st_mode) or info.st_size > limit:
        raise Refusal('unverified_record')
    with os.fdopen(os.dup(fd), 'rb') as stream:
        data = stream.read(limit + 1)
    if len(data) > limit:
        raise Refusal('unverified_record')
    record = json.loads(data, object_pairs_hook=_task_json_object, parse_constant=_invalid_task_constant)
    if not isinstance(record, dict):
        raise Refusal('unverified_record')
    return record


def _task_json_object(pairs):
    record = dict(pairs)
    if len(record) != len(pairs):
        raise ValueError('duplicate record key')
    return record


def _invalid_task_constant(_value):
    raise ValueError('invalid JSON constant')


def _task_read(directory, name):
    with _task_fd(name, _TASK_FILE, directory) as fd:
        return _task_record(fd)


def _check_task_deadline(deadline, monotonic):
    remaining = deadline - monotonic()
    if remaining <= 0:
        raise Refusal('time_limit')
    return remaining


def _linux_task_activity(path, own_fds, timeout):
    deadline = time.monotonic() + timeout
    uid = os.getuid()
    with os.scandir('/proc') as processes:
        for process in processes:
            if not process.name.isdecimal():
                continue
            _check_task_deadline(deadline, time.monotonic)
            pid_path = Path(process.path)
            try:
                process_uid = os.stat(pid_path).st_uid
            except (FileNotFoundError, ProcessLookupError):
                continue
            try:
                _check_task_anchor(pid_path / 'cwd', path)
                with os.scandir(pid_path / 'fd') as descriptors:
                    for descriptor in descriptors:
                        _check_task_deadline(deadline, time.monotonic)
                        if int(process.name) != os.getpid() or int(descriptor.name) not in own_fds:
                            _check_task_anchor(descriptor.path, path)
            except (FileNotFoundError, ProcessLookupError):
                continue  # The process exited during the snapshot.
            except PermissionError:
                # /proc exposes foreign PIDs even when it restricts their anchors.
                if process_uid == uid:
                    raise


def _check_task_anchor(link, target):
    try:
        anchor = os.readlink(link)
    except (FileNotFoundError, ProcessLookupError):
        return  # The descriptor closed or this process has no cwd.
    if anchor.startswith('/') and within(Path(anchor.removesuffix(' (deleted)')), target):
        raise Refusal('live_process')


def _task_activity(path, *, is_dir, own_fds, lsof, timeout):
    """Check cwd and FD holders, excluding only descriptors opened for this sweep."""
    executable = '/usr/sbin/lsof' if sys.platform == 'darwin' else 'lsof'
    selector = ['+D'] if is_dir else ['--']
    try:
        if sys.platform == 'linux' and lsof is command:
            _linux_task_activity(path, own_fds, timeout)
            return
        response = lsof([executable, '-nP', '-F', 'pf', *selector, str(path)], timeout=timeout)
        pid = None
        for line in os.fsencode(response.stdout).splitlines():
            if line.startswith(b'p') and line[1:].isdigit():
                pid = int(line[1:])
                if pid != os.getpid():
                    raise Refusal('live_process')
            elif line.startswith(b'f') and pid == os.getpid():
                descriptor = line[1:]
                if not descriptor.isdigit() or int(descriptor) not in own_fds:
                    raise Refusal('live_process')
            else:
                raise Refusal('activity_unknown')
        if response.stderr or response.returncode not in (0, 1) or (response.returncode == 0 and pid is None):
            raise Refusal('activity_unknown')
    except (OSError, subprocess.SubprocessError) as exc:
        raise Refusal('activity_unknown') from exc


def _task_protected_name(name):
    return name.startswith('handoff.db') or name in _TASK_RESERVED


def _task_tree(fd, device, deadline, monotonic, snapshot, *, remove=False, prefix=(), keep=()):
    """Walk one filesystem using directory descriptors. Symlinks are leaves."""
    if len(prefix) > 128:
        raise Refusal('tree_limit')
    size = 0
    with os.scandir(fd) as entries:
        for entry in entries:
            _check_task_deadline(deadline, monotonic)
            name = entry.name
            if name in keep:
                continue
            key = (*prefix, name)
            info = entry.stat(follow_symlinks=False)
            if info.st_dev != device:
                raise Refusal('other_device')
            # Keep state databases even if an abandoned tree contains a nested
            # runtime. The other reserved names are state-root scopes, and may
            # occur as tracked repository content in a review checkout.
            if name.startswith('handoff.db'):
                raise Refusal('protected')
            if remove:
                if snapshot.get(key) != _task_version(info):
                    raise Refusal('changed')
            else:
                if len(snapshot) >= 100_000:
                    raise Refusal('tree_limit')
                snapshot[key] = _task_version(info)
            if stat.S_ISDIR(info.st_mode):
                size += info.st_blocks * 512
                with _task_fd(name, _TASK_DIR, fd) as child:
                    identity = _task_identity(info)
                    if _task_version(os.fstat(child)) != _task_version(info):
                        raise Refusal('changed')
                    size += _task_tree(child, device, deadline, monotonic, snapshot, remove=remove, prefix=key)
                    if remove:
                        if _task_identity(_task_stat(fd, name)) != identity:
                            raise Refusal('changed')
                        os.rmdir(name, dir_fd=fd)
            else:
                if info.st_nlink == 1:
                    size += info.st_blocks * 512
                if remove:
                    if _task_version(_task_stat(fd, name)) != _task_version(info):
                        raise Refusal('changed')
                    os.unlink(name, dir_fd=fd)
    return size


def _task_scope_held(root, relative, supplied):
    path = root / relative
    for hold in supplied:
        if len(hold.parts) == 1 and hold.name in relative.parts:
            return True
        absolute = root / hold
        if within(path, absolute) or within(absolute, path):
            return True
    return False


def _task_custody(directory, name, target=None):
    if any(_task_exists(directory, f'{name}{suffix}') for suffix in ('.hold', '.custody-hold.json')):
        raise Refusal('custody')
    if target is not None and any(_task_exists(target, marker) for marker in _TASK_HOLD_MARKERS):
        raise Refusal('custody')


def _task_record_custody(record):
    hold = record.get('custody_hold')
    return (hold is not None and (not isinstance(hold, dict) or hold.get('active') is not False)
            or any(record.get(key) for key in ('custody_holds', 'source_holds', 'administration')))


def _task_lane_rows(root, directory, deadline, monotonic):
    try:
        info = _task_stat(directory, 'handoff.db')
    except FileNotFoundError as exc:
        raise Refusal('lane_state_unknown') from exc
    if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
        raise Refusal('lane_state_unknown')
    sidecars = ('handoff.db-wal', 'handoff.db-shm')
    present = [name for name in sidecars if _task_exists(directory, name)]
    if present and (len(present) != 2 or any(not stat.S_ISREG(_task_stat(directory, name).st_mode) for name in present)):
        raise Refusal('lane_state_unknown')
    if _task_exists(directory, 'handoff.db-journal'):
        raise Refusal('lane_state_unknown')
    # SQLite otherwise creates WAL sidecars even in mode=ro. Only read an
    # immutable snapshot when there is no journal and the checkpoint stays put.
    uri = (root / 'handoff.db').as_uri() + ('?mode=ro' if present else '?mode=ro&immutable=1')
    try:
        with closing(sqlite3.connect(uri, uri=True, timeout=0.25)) as db:
            db.set_progress_handler(lambda: monotonic() >= deadline, 1000)
            rows = db.execute(
                'SELECT lane_id, branch FROM worktree_lanes WHERE status NOT IN (?, ?, ?)',
                _TERMINAL_LANES,
            ).fetchall()
    except sqlite3.Error as exc:
        raise Refusal('lane_state_unknown') from exc
    if any(not isinstance(lane, str) or not isinstance(branch, str) for lane, branch in rows):
        raise Refusal('lane_state_unknown')
    if not present and (
            _task_version(info) != _task_version(_task_stat(directory, 'handoff.db'))
            or any(_task_exists(directory, name) for name in (*sidecars, 'handoff.db-journal'))):
        raise Refusal('lane_state_unknown')
    return rows


def _task_lane_holds(root, directory, names, deadline, monotonic):
    rows = _task_lane_rows(root, directory, deadline, monotonic)
    lanes = {lane for lane, _ in rows}
    branches = {branch.removeprefix('refs/heads/') for _, branch in rows}
    paths = set()
    for name in names:
        if not (name.startswith('offload-pass-') and name.endswith('.json')):
            continue
        _check_task_deadline(deadline, monotonic)
        try:
            record = _task_read(directory, name)
        except FileNotFoundError:
            continue
        except (OSError, ValueError, Refusal) as exc:
            raise Refusal('custody_unknown') from exc
        result = record.get('result')
        sources = (record, result) if isinstance(result, dict) else (record,)
        if not any(_task_record_custody(source) for source in sources):
            continue
        for source in sources:
            lane, branch = source.get('lane_id'), source.get('branch')
            if isinstance(lane, str):
                lanes.add(lane)
            if isinstance(branch, str):
                branches.add(branch.removeprefix('refs/heads/'))
            for key in ('result_path', 'spool_path'):
                if isinstance(source.get(key), str) and source[key]:
                    paths.add(Path(source[key]))
            hold = source.get('custody_hold')
            if isinstance(hold, dict) and isinstance(hold.get('receive_directories'), list):
                paths.update(Path(p) for p in hold['receive_directories'] if isinstance(p, str) and p)
    return lanes, branches, paths


def _task_remote_terminal(root, fd, branches, lanes, deadline, monotonic):
    result, spec, completion = (_task_read(fd, name) for name in _REMOTE_MARKERS)
    if any(_task_record_custody(record) for record in (result, spec, completion)):
        raise Refusal('custody')
    if result.get('terminal') is False:
        raise Refusal('incomplete')
    if _task_exists(fd, 'owner.pid'):
        with _task_fd('owner.pid', _TASK_FILE, fd) as owner_fd:
            if not stat.S_ISREG(os.fstat(owner_fd).st_mode):
                raise Refusal('owner_unknown')
            pid = os.read(owner_fd, 64).strip()
        if pid:
            if not pid.isdigit() or not 0 < int(pid) < 2 ** 31:
                raise Refusal('owner_unknown')
            try:
                os.kill(int(pid), 0)
            except ProcessLookupError:
                pass
            except PermissionError as exc:
                raise Refusal('live_owner') from exc
            else:
                raise Refusal('live_owner')
    branch, tip = completion.get('branch'), completion.get('branch_tip_sha')
    lane, task = completion.get('lane_id'), completion.get('task_ref')
    if (not isinstance(branch, str) or not branch or branch != spec.get('branch')
            or not isinstance(spec.get('head_sha'), str) or not _OID.fullmatch(spec['head_sha'])
            or not isinstance(tip, str) or not _OID.fullmatch(tip)
            or not isinstance(task, str) or not task or not isinstance(lane, str) or not lane):
        raise Refusal('unverified_completion')
    ref = 'refs/heads/' + branch.removeprefix('refs/heads/')
    if branch in branches or ref.removeprefix('refs/heads/') in branches or lane in lanes:
        raise Refusal('active_lane')
    # This standalone route admits the live-ref subset of staging retention.
    # The dedicated reaper owns proofs for deleted refs.
    env = dict(os.environ, GIT_NO_LAZY_FETCH='1', GIT_NO_REPLACE_OBJECTS='1', GIT_GRAFT_FILE=os.devnull)
    for key in ('GIT_DIR', 'GIT_COMMON_DIR', 'GIT_WORK_TREE', 'GIT_SHALLOW_FILE'):
        env.pop(key, None)
    git = shutil.which('git')
    if git is None:
        raise Refusal('integration_unverified')
    for older, newer in ((tip, ref), (ref, 'refs/heads/main')):
        result = subprocess.run(
            [git, '-C', str(root.parent), 'merge-base', '--is-ancestor', older, newer],
            capture_output=True, check=False, env=env, timeout=min(2, _check_task_deadline(deadline, monotonic)),
        )
        if result.returncode != 0:
            raise Refusal('integration_unverified')


def _task_family(name):
    if name.startswith('remote-exec-') or _REMOTE_TOMBSTONE.fullmatch(name):
        return 'remote_exec'
    if name.startswith('lane-exec-') and name.endswith('.json'):
        return 'lane_exec'
    if name.startswith('probe-launch-') and name.endswith(('.json', '.lock')):
        return 'probe_launch'
    return None


def task_state_family(name):
    """Namespaces handled by the shared sweep, including the two container directories."""
    return {'plan-review-delivery': 'plan_review_source', 'tmp': 'tmp'}.get(name) or _task_family(name)


def _task_state_candidates(directory, names, receipt):
    for container, family in (('plan-review-delivery', 'plan_review_source'), ('tmp', 'tmp')):
        try:
            with _task_fd(container, _TASK_DIR, directory) as parent:
                for name in sorted(os.listdir(parent)):
                    if not _task_protected_name(name):
                        parts = (container, name, 'source') if family == 'plan_review_source' else (container, name)
                        yield family, Path(*parts)
        except FileNotFoundError:
            continue
        except OSError:
            _record_task_skip(receipt, 'unsafe_entry')
    for name in names:
        family = _task_family(name)
        if family:
            yield family, Path(name)


def _task_state_summary():
    return dict(scanned=0, eligible=0, eligible_bytes=0, deleted=0, bytes_reclaimed=0,
                admitted=0, admitted_bytes=0, protected=0, skipped_held={})


def _record_task_skip(row, reason):
    row['protected'] += 1
    reasons = row['skipped_held']
    reasons[reason] = reasons.get(reason, 0) + 1


def _add_task_state_summary(target, source):
    for key in _task_state_summary():
        if key == 'skipped_held':
            for reason, count in source[key].items():
                target[key][reason] = target[key].get(reason, 0) + count
        else:
            target[key] += source[key]


def _review_operation_receipt(directory, *, sync):
    for name in ('result.json', 'provenance.json'):
        with _task_fd(name, _TASK_FILE, directory) as fd:
            _task_record(fd)
            if sync:
                os.fsync(fd)
    if sync:
        os.fsync(directory)


def sync_plan_review_receipt(round_dir):
    """Persist receipt payloads and the directory entries leading to them."""
    with _task_fd(round_dir, _TASK_DIR) as directory:
        _review_operation_receipt(directory, sync=True)
    for parent in (round_dir.parent, round_dir.parent.parent):
        with _task_fd(parent, _TASK_DIR) as directory:
            os.fsync(directory)


def _delete_task_file(parent, name, info):
    # Inspect the object that actually moved before unlinking it. Link a racing
    # publication back without overwriting a newer value at the original name.
    moved = '.task-state-gc-quarantine-' + secrets.token_hex(16)
    os.rename(name, moved, src_dir_fd=parent, dst_dir_fd=parent)
    after = _task_stat(parent, moved)
    if (_task_identity(info), info.st_size, info.st_mtime_ns) != (
            _task_identity(after), after.st_size, after.st_mtime_ns):
        os.link(moved, name, src_dir_fd=parent, dst_dir_fd=parent, follow_symlinks=False)
        os.unlink(moved, dir_fd=parent)
        raise Refusal('changed')
    os.unlink(moved, dir_fd=parent)


def _tombstone_remote_markers(parent, name, fd, identity, snapshot, deadline, monotonic):
    # Keep the spool terminal through payload deletion. Commit the namespace
    # change before removing any markers so a retry can finish their cleanup.
    os.fsync(fd)
    _check_task_deadline(deadline, monotonic)
    _task_custody(parent, name, fd)
    if set(os.listdir(fd)) != set(_REMOTE_MARKERS):
        raise Refusal('changed')
    if any(_task_version(_task_stat(fd, marker)) != snapshot.get((marker,)) for marker in _REMOTE_MARKERS):
        raise Refusal('changed')
    if _task_identity(_task_stat(parent, name)) != identity:
        raise Refusal('changed')
    device, inode = identity
    moved = f'{_REMOTE_TOMBSTONE_PREFIX}{device:x}-{inode:x}-{secrets.token_hex(16)}'
    os.rename(name, moved, src_dir_fd=parent, dst_dir_fd=parent)
    if _task_identity(_task_stat(parent, moved)) != identity:
        raise Refusal('changed')
    os.fsync(parent)
    return moved


def _task_state_effect(parent, name, fd, path, *, dry_run, lsof, deadline, monotonic, admit,
                       own_fds=(), operation_fd=None, remote_exec=False, overlap=None):
    info = os.fstat(fd)
    identity = _task_identity(info)
    is_dir = stat.S_ISDIR(info.st_mode)
    size = info.st_blocks * 512
    snapshot = {}
    tombstone = remote_exec and name.startswith(_REMOTE_TOMBSTONE_PREFIX)
    if is_dir:
        size += _task_tree(fd, info.st_dev, deadline, monotonic, snapshot)
    if tombstone:
        for key in snapshot:
            if len(key) != 1 or key[0] not in _REMOTE_MARKERS:
                raise Refusal('unsafe_entry')
            if _task_record_custody(_task_read(fd, key[0])):
                raise Refusal('custody')
    if not real_directory(path.parent) or _task_identity(path.lstat()) != identity:
        raise Refusal('changed')
    _task_activity(path, is_dir=is_dir, own_fds={fd, *own_fds}, lsof=lsof,
                   timeout=min(10, _check_task_deadline(deadline, monotonic)))
    if _task_version(_task_stat(parent, name)) != _task_version(info):
        raise Refusal('changed')
    _task_custody(parent, name, fd if is_dir else None)
    if operation_fd is not None:
        if _task_identity(os.fstat(operation_fd)) != _task_identity(_task_stat(parent, 'operation.lock')):
            raise Refusal('changed')
        for receipt in ('result.json', 'provenance.json'):
            if not stat.S_ISREG(_task_stat(parent, receipt).st_mode):
                raise Refusal('unverified_record')
    if overlap is not None:
        # SECD-03 reference monitor at the delete itself: the caller rechecks
        # held and registered roots against its snapshot and a fresh read.
        reason = overlap(path, True)
        if reason:
            raise Refusal(reason)
    admit(size)
    if not dry_run:
        if is_dir:
            keep = _REMOTE_MARKERS if remote_exec and not tombstone else ()
            if tombstone:
                os.fsync(parent)  # A previous run may have stopped immediately after rename.
            _task_tree(fd, info.st_dev, deadline, monotonic, snapshot, remove=True, keep=keep)
            if keep:
                marker_snapshot = {(marker,): snapshot.get((marker,)) for marker in keep}
                name = _tombstone_remote_markers(parent, name, fd, identity, marker_snapshot, deadline, monotonic)
                _task_tree(fd, info.st_dev, deadline, monotonic, marker_snapshot, remove=True)
            if _task_identity(_task_stat(parent, name)) != identity:
                raise Refusal('changed')
            os.rmdir(name, dir_fd=parent)
        else:
            _delete_task_file(parent, name, info)
    return size


def reclaim_plan_review_source(round_dir, operation_fd, *, lsof=command):
    """Producer-only cleanup after verified receipt commit under operation.lock."""
    with _task_fd(round_dir, _TASK_DIR) as parent, _task_fd('source', _TASK_DIR, parent) as fd:
        if _task_identity(os.fstat(operation_fd)) != _task_identity(_task_stat(parent, 'operation.lock')):
            raise Refusal('changed')
        _task_take_lock(operation_fd)
        _task_take_lock(fd)
        _review_operation_receipt(parent, sync=True)
        _task_custody(parent, 'source', fd)
        _task_custody(parent, 'operation.lock', parent)
        return _task_state_effect(parent, 'source', fd, round_dir / 'source', dry_run=False, lsof=lsof,
                                  deadline=time.monotonic() + TASK_STATE_SECONDS, monotonic=time.monotonic,
                                  admit=lambda _size: None, operation_fd=operation_fd)


def _sweep_task_candidate(root, directory, family, relative, *, cutoff, dry_run, lsof, monotonic,
                          deadline, active, holds, lane_holds, admit, overlap=None):
    path = root / relative
    name = relative.name
    is_dir = family in ('plan_review_source', 'tmp', 'remote_exec')
    tombstone = _REMOTE_TOMBSTONE.fullmatch(name) if family == 'remote_exec' else None
    with ExitStack() as stack:
        parent = directory
        for component in relative.parts[:-1]:
            parent = stack.enter_context(_task_fd(component, _TASK_DIR, parent))
        initial = _task_stat(parent, name)
        if tombstone is None and initial.st_mtime_ns >= cutoff:
            return None
        if overlap is not None:
            reason = overlap(path, False)
            if reason:
                raise Refusal(reason)
        if not (stat.S_ISDIR(initial.st_mode) if is_dir else stat.S_ISREG(initial.st_mode) and initial.st_nlink == 1):
            raise Refusal('unsafe_entry')
        if initial.st_dev != os.fstat(directory).st_dev:
            raise Refusal('other_device')
        if _task_scope_held(root, relative, holds):
            raise Refusal('custody')
        if _task_scope_held(root, relative, active):
            raise Refusal('lock')

        fd = stack.enter_context(_task_fd(name, _TASK_DIR if is_dir else _TASK_FILE, parent))
        if _task_version(os.fstat(fd)) != _task_version(initial):
            raise Refusal('changed')
        _task_take_lock(fd)
        _task_custody(parent, name, fd if is_dir else None)
        if family == 'plan_review_source':
            lock_names = ('operation.lock',)
            _task_custody(parent, 'operation.lock', parent)
        elif family == 'probe_launch':
            # Real probe launch JSON is durable ownership. Its producer has
            # no authenticated release transition. Orphan sidecars can expire.
            if not _PROBE_LOCK.fullmatch(name) or _task_exists(parent, name.removesuffix('.lock') + '.json'):
                raise Refusal('probe_custody')
            lock_names = ()
        else:
            lock_names = (name + '.lock', name.removesuffix('.json') + '.lock')
        operation_fd = None
        for lock_name in dict.fromkeys(lock_names):
            if _task_scope_held(root, relative.parent / lock_name, active):
                raise Refusal('lock')
            sidecar = stack.enter_context(task_state_lock(parent, lock_name,
                                                          create=family == 'plan_review_source' and not dry_run))
            if family == 'plan_review_source':
                operation_fd = sidecar
        if is_dir:
            # These sidecars stay in place except when contained in the
            # disposable tree itself, and their descriptors stay locked.
            inner_locks = [stack.enter_context(task_state_lock(fd, entry)) for entry in ('operation.lock', '.lock')]
        else:
            inner_locks = []
        if family == 'plan_review_source':
            try:
                _review_operation_receipt(parent, sync=not dry_run)
            except FileNotFoundError as exc:
                raise Refusal('receipt_missing') from exc
        elif family != 'probe_launch':
            lanes, branches, custody_paths = lane_holds()
            if _task_scope_held(root, relative, custody_paths):
                raise Refusal('custody')
            if family == 'tmp' and name in {lane.split('/')[0] for lane in lanes}:
                raise Refusal('active_lane')
            if family == 'lane_exec':
                if any(name.startswith('lane-exec-' + ''.join(
                    c if c.isalnum() or c in '-_.' else '-' for c in lane
                ) + '-') for lane in lanes):
                    raise Refusal('active_lane')
                if _task_record_custody(_task_record(fd)):
                    raise Refusal('custody')
            if family == 'remote_exec':
                if tombstone:
                    if _task_identity(initial) != tuple(int(part, 16) for part in tombstone.groups()):
                        raise Refusal('changed')
                else:
                    try:
                        _task_remote_terminal(root, fd, branches, lanes, deadline, monotonic)
                    except FileNotFoundError as exc:
                        raise Refusal('incomplete') from exc
        return _task_state_effect(parent, name, fd, path, dry_run=dry_run, lsof=lsof,
                                  deadline=deadline, monotonic=monotonic, admit=admit,
                                  own_fds=inner_locks, operation_fd=operation_fd, remote_exec=family == 'remote_exec',
                                  overlap=overlap)


def _task_cursor_key(path):
    order = {'plan-review-delivery': 0, 'tmp': 1}
    return order.get(path.parts[0], 2), str(path)


def sweep_task_state(root, *, max_items=TASK_STATE_BATCH, ttl_seconds=TASK_STATE_TTL, dry_run=True,
                     active_locks=(), open_custody_holds=(), lsof=command, now=None, monotonic=time.monotonic,
                     deadline=None, byte_cap=50 * GIB, after=None, overlap=None):
    """Sweep only allowlisted namespaces with a per-tick inspection and deletion budget.

    overlap(path, final) names why path must not be deleted (SECD-03 root
    overlap) or returns None. It is asked once while planning each expired
    candidate (final=False) and again immediately before its effect (final=True).
    """
    root = Path(root).absolute()
    receipt = dict(**_task_state_summary(), families={}, next_cursor=after)
    active = {Path(path) for path in active_locks}
    holds = {Path(path) for path in open_custody_holds}
    cutoff = (time.time_ns() if now is None else int(now * 10 ** 9)) - ttl_seconds * 10 ** 9
    remote_cutoff = cutoff - max(0, _REMOTE_RETENTION - ttl_seconds) * 10 ** 9
    if deadline is None:
        deadline = monotonic() + TASK_STATE_SECONDS
    try:
        if not real_directory(root):
            raise Refusal('unsafe_entry')
        with _task_fd(root, _TASK_DIR) as directory:
            names = sorted(os.listdir(directory))
            candidates = list(_task_state_candidates(directory, names, receipt))
            cursor_key = _task_cursor_key(Path(after)) if after and Path(after).parts else None
            start = next((i for i, (_, p) in enumerate(candidates)
                          if cursor_key is None or _task_cursor_key(p) > cursor_key), 0)
            lane_index = None
            admitted_items = admitted_bytes = 0

            def lane_holds():
                nonlocal lane_index
                if lane_index is None:
                    lane_index = _task_lane_holds(root, directory, names, deadline, monotonic)
                return lane_index

            for scanned, (family, relative) in enumerate(candidates[start:] + candidates[:start]):
                if scanned >= TASK_STATE_SCAN or admitted_items >= max_items or monotonic() >= deadline:
                    break
                receipt['next_cursor'] = str(relative)
                family_row = receipt['families'].setdefault(family, _task_state_summary())
                family_row['scanned'] += 1

                def admit(size, row=family_row):
                    nonlocal admitted_items, admitted_bytes
                    if admitted_bytes + size > byte_cap:
                        raise Refusal('byte_limit')
                    admitted_items += 1
                    admitted_bytes += size
                    row['admitted'] += 1
                    row['admitted_bytes'] += size

                try:
                    size = _sweep_task_candidate(
                        root, directory, family, relative,
                        cutoff=remote_cutoff if family == 'remote_exec' else cutoff, dry_run=dry_run, lsof=lsof,
                        monotonic=monotonic, deadline=deadline, active=active, holds=holds,
                        lane_holds=lane_holds, admit=admit, overlap=overlap,
                    )
                except Refusal as exc:
                    _record_task_skip(family_row, exc.kind)
                except FileNotFoundError:
                    family_row['protected'] += 1
                except (OSError, ValueError, TypeError, subprocess.SubprocessError):
                    _record_task_skip(family_row, 'unverified')
                else:
                    if size is None:
                        family_row['protected'] += 1
                    else:
                        family_row['eligible'] += 1
                        family_row['eligible_bytes'] += size
                        if not dry_run:
                            family_row['deleted'] += 1
                            family_row['bytes_reclaimed'] += size
            else:
                receipt['next_cursor'] = None
    except FileNotFoundError:
        receipt['next_cursor'] = None
    except (OSError, Refusal):
        _record_task_skip(receipt, 'unsafe_entry')
    for row in receipt['families'].values():
        _add_task_state_summary(receipt, row)
    return receipt


def marker(path, release=False):
    value = regular_json(path)
    if value.get('schema') != 1 or type(value.get('schema')) is not int:
        raise ValueError('marker schema must be 1')
    if not isinstance(value.get('owner'), str) or not value['owner'].strip():
        raise ValueError('owner must be nonempty')
    if release:
        if not isinstance(value.get('reason'), str) or not value['reason'].strip():
            raise ValueError('release reason must be nonempty')
        epoch(value.get('released_at'))
    else:
        if value.get('retention_class') not in CLASSES:
            raise ValueError('invalid retention_class')
        if 'no_reap' in value and type(value['no_reap']) is not bool:
            raise ValueError('no_reap must be boolean')
    return value


def reclaim_status(hold, held_roots):
    """'blocked' when the pass holds, 'partial' when some roots are held."""
    return 'blocked' if hold else 'partial' if held_roots else 'ok'


def applescript_string(value):
    return value.replace('\\', '\\\\').replace('"', '\\"').replace('\r', '\\r').replace('\n', '\\n')


class HostReclaimer:
    def __init__(self, home=None, diskutil=command, lsof=command, osascript=command,
                 clock=time.time, monotonic=time.monotonic, statvfs=os.statvfs,
                 scandir=os.scandir, lstat=os.lstat, rename=os.rename, delete=shutil.rmtree):
        self.home = Path(home) if home is not None else Path.home()
        self.home = self.home.absolute()
        self.state = self.home / '.local/state/workbay/host-reclaim'
        self.registration = self.home / '.config/workbay/host-reclaim.json'
        self.uid = os.getuid()
        self.diskutil, self.lsof, self.osascript = diskutil, lsof, osascript
        self.clock, self.monotonic, self.statvfs = clock, monotonic, statvfs
        self.scandir, self.lstat, self.rename, self.delete = scandir, lstat, rename, delete

    def defaults(self):
        return dict(schema=1, roots=[], inventory_roots=[str(self.home)],
                    inventory_exclude=[str(self.home / p) for p in EXCLUDES],
                    warn_free_bytes=15 * GIB, critical_free_bytes=5 * GIB,
                    per_run_byte_cap=50 * GIB, release_grace_seconds=600, notify=True)

    @staticmethod
    def _canonical_root(path):
        """Syntactic root check only; it never touches the filesystem."""
        try:
            path = os.fspath(path)
        except TypeError:
            raise ValueError('root must be a directory path') from None
        if (not isinstance(path, str) or not path or any(ord(c) < 32 or ord(c) == 127 for c in path)
                or not Path(path).is_absolute() or path != str(Path(path)) or '..' in Path(path).parts):
            raise ValueError('root must be a canonical absolute directory path')
        return Path(path)

    def validate_root(self, path):
        """Validate an explicit, narrow, existing user-owned root without writing."""
        root = self._canonical_root(path)
        if (within(self.home.resolve(), root) or len(root.parts) <= 2 or
                root.parent == Path('/Volumes') or os.path.ismount(root)):
            raise Refusal('root_too_broad')
        if not real_directory(root):
            raise ValueError('root must be an existing non-symlink directory')
        info = root.lstat()
        if info.st_uid != self.uid or info.st_mode & 0o022:
            raise Refusal('root_insecure')
        return str(root)

    def _root_hold(self, path):
        """Typed reason a registered root is ineligible this pass, or None.

        Classification uses lstat/realpath metadata only: a symlinked root or
        ancestor is never opened, listed or traversed.
        """
        try:
            self.validate_root(path)
            return None
        except Refusal as exc:
            return exc.kind  # root_too_broad, root_insecure
        except (OSError, ValueError):
            pass
        root = Path(path)
        try:
            info = os.lstat(str(root))
        except FileNotFoundError:
            return 'root_missing'
        except OSError:
            return 'root_unreadable'
        if stat.S_ISLNK(info.st_mode):
            return 'symlink_root'
        if os.path.realpath(str(root.parent)) != str(root.parent):
            return 'symlink_ancestor'
        if not stat.S_ISDIR(info.st_mode):
            return 'root_not_directory'
        return 'root_invalid'

    def _registration_parents(self, create=False):
        # Do not follow aliases or write through another user's configuration directory.
        for parent in (self.home, self.home / '.config', self.registration.parent):
            try:
                info = parent.lstat()
            except FileNotFoundError:
                if not create:
                    continue
                try:
                    parent.mkdir(mode=0o700)
                except FileExistsError:
                    pass  # Concurrent registration created it; validate below.
                info = parent.lstat()
            if (not real_directory(parent) or info.st_uid != self.uid or info.st_mode & 0o022):
                raise Refusal('registration_insecure')

    def _registration_plan(self, paths):
        self._registration_parents()
        try:
            data = regular_json(self.registration, secure_uid=self.uid)
            exists = True
        except FileNotFoundError:
            data, exists = dict(schema=1, roots=[]), False
        self._validated_config(data)
        added = list(dict.fromkeys(p for p in paths if p not in data['roots']))
        return dict(data, roots=data['roots'] + added), added, exists

    def _register_roots(self, paths, dry_run=False):
        """Installer batch: validate everything, then merge once under a stable lock.

        Dry-run returns a read-only snapshot. The real transaction re-reads and
        validates under the lock; no pre-lock snapshot can overwrite another writer.
        """
        paths = [self.validate_root(p) for p in paths]
        data, added, exists = self._registration_plan(paths)
        if dry_run:
            return dict(outcome='would_register' if added or not exists else 'unchanged',
                        roots=data['roots'], added_roots=added)
        self._registration_parents(create=True)
        lock = self.registration.with_name('.' + self.registration.name + '.lock')
        fd = os.open(str(lock), os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW | os.O_NONBLOCK, 0o600)
        try:
            info = os.fstat(fd)
            if (not stat.S_ISREG(info.st_mode) or info.st_uid != self.uid or info.st_mode & 0o022
                    or info.st_nlink != 1):
                raise Refusal('registration_insecure')
            deadline = time.monotonic() + 10
            while True:
                try:
                    fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                    break
                except OSError as exc:
                    if exc.errno not in (errno.EAGAIN, errno.EACCES):
                        raise
                    if time.monotonic() >= deadline:
                        raise Refusal('registration_busy')
                    time.sleep(0.05)
            paths = [self.validate_root(p) for p in paths]
            data, added, exists = self._registration_plan(paths)
            if added or not exists:
                atomic_json(self.registration, data)
            return dict(outcome='registered' if added or not exists else 'unchanged',
                        roots=data['roots'], added_roots=added)
        finally:
            os.close(fd)

    def register_root(self, path):
        """Enroll one existing root; never creates roots or retention/release markers.

        Frozen producer API: register_root(path: str | Path) -> JSON object with
        outcome ('registered' or 'unchanged'), root, roots, and added_roots. Raises
        Refusal/OSError/ValueError on unsafe paths, invalid config or contention.
        Registration is mode 0600 and atomically replaced; other fields survive.
        """
        output = self._register_roots([path])
        return dict(output, root=os.fspath(path))

    def config(self):
        """Return (config, hold). config['roots'] lists only roots eligible now.

        Registration-level faults (file, schema, field types, malformed root
        entries, thresholds) still hold globally. A root that is stale on disk
        (symlink, symlinked ancestor, missing, too broad, insecure) is isolated
        in config['held_roots'] with a typed reason; sibling roots stay eligible.
        With no eligible root left, the whole pass holds (status 'blocked').
        """
        defaults = dict(self.defaults(), held_roots=[])
        try:
            data = regular_json(self.registration, secure_uid=self.uid)
        except FileNotFoundError:
            return defaults, 'registration_missing'
        except Refusal as exc:
            return defaults, exc.kind
        except (OSError, ValueError):
            return defaults, 'registration_invalid'
        try:
            config = self._validated_config(data, isolate_roots=True)
        except Refusal as exc:
            return defaults, exc.kind
        except (OSError, ValueError, TypeError):
            return defaults, 'registration_invalid'
        held = config['held_roots']
        if held and not config['roots']:
            # Keep the pre-isolation hold codes for existing consumers.
            reason = held[0]['reason']
            return config, reason if reason in ('root_too_broad', 'root_insecure') else 'registration_invalid'
        return config, None

    def _validated_config(self, data, isolate_roots=False):
        defaults = self.defaults()
        if type(data.get('schema')) is not int or data['schema'] != 1:
            raise ValueError('schema must be 1')
        config = dict(defaults, **data)
        if 'roots' not in data:
            raise ValueError('roots required')
        for key in ('roots', 'inventory_roots', 'inventory_exclude'):
            if not isinstance(config[key], list) or not all(isinstance(p, str) and p and Path(p).is_absolute()
                                                           for p in config[key]):
                raise ValueError('absolute path lists required')
        for item in config['roots']:
            self._canonical_root(item)  # A malformed entry is a registration fault.
        if isolate_roots:
            roots, held = [], {}
            for item in config['roots']:
                reason = held[item]['reason'] if item in held else self._root_hold(item)
                if reason is None:
                    roots.append(item)
                else:
                    held.setdefault(item, dict(path=item, reason=reason))
            config['roots'], config['held_roots'] = roots, list(held.values())
        else:
            # Registration writes stay strict: never enroll beside a stale root.
            for item in config['roots']:
                self.validate_root(item)
        for key in ('warn_free_bytes', 'critical_free_bytes', 'per_run_byte_cap', 'release_grace_seconds'):
            if type(config[key]) is not int or config[key] < 0:
                raise ValueError('nonnegative integer required')
        if config['warn_free_bytes'] <= config['critical_free_bytes'] or config['per_run_byte_cap'] == 0:
            raise ValueError('invalid thresholds or cap')
        if type(config['notify']) is not bool:
            raise ValueError('notify must be boolean')
        return config

    def _volume_facts(self, path, config, primary=False):
        """One capacity observation, scoped to an APFS container or filesystem.

        A diskutil failure falls back only to statvfs at this same path. Missing
        identity/capacity remains explicit; a root name never implies a device.
        """
        row = dict(path=str(path), primary_data=primary, registered_roots=[],
                   container_reference=None, device_identifier=None, mount_point=None,
                   filesystem_device=None, accounting_scope=None, free_bytes=None,
                   size_bytes=None, source=None, level='unknown', errors=[])
        try:
            row['filesystem_device'] = self.lstat(path).st_dev
        except OSError as exc:
            row['errors'].append('device: ' + str(exc))
        try:
            response = self.diskutil(['diskutil', 'info', '-plist', str(path)], timeout=10)
            if response.returncode != 0:
                raise ValueError('diskutil info failed')
            data = plistlib.loads(response.stdout)
            if not isinstance(data, dict):
                raise ValueError('diskutil info must be a dictionary')
            for key, field in (('APFSContainerReference', 'container_reference'),
                               ('DeviceIdentifier', 'device_identifier'), ('MountPoint', 'mount_point')):
                value = data.get(key)
                if isinstance(value, str) and value:
                    row[field] = value
            if row['container_reference'] is not None:
                free, size = data['APFSContainerFree'], data['APFSContainerSize']
                scope = 'apfs_container'
            elif not primary:
                free = data['VolumeFreeSpace']
                size = data.get('VolumeTotalSpace', data.get('TotalSize'))
                scope = 'filesystem'
            else:
                raise ValueError('missing container facts')
            if type(free) is not int or type(size) is not int or not 0 <= free <= size:
                raise ValueError('invalid capacity facts')
            row.update(free_bytes=free, size_bytes=size, source='diskutil', accounting_scope=scope)
        except (OSError, ValueError, TypeError, KeyError, plistlib.InvalidFileException,
                ExpatError, subprocess.SubprocessError) as exc:
            row['errors'].append('diskutil: ' + str(exc))
            try:
                info = self.statvfs(str(path))
                free, size = info.f_bavail * info.f_frsize, info.f_blocks * info.f_frsize
                if type(free) is not int or type(size) is not int or not 0 <= free <= size:
                    raise ValueError('invalid statvfs facts')
                row.update(free_bytes=free, size_bytes=size, source='statvfs', accounting_scope='filesystem')
            except (OSError, ValueError) as fallback:
                row['errors'].append('statvfs: ' + str(fallback))
        free = row['free_bytes']
        row['level'] = ('unknown' if free is None else 'critical' if free < config['critical_free_bytes'] else
                        'warn' if free < config['warn_free_bytes'] else 'ok')
        return row

    def _physical_volumes(self, config, primary):
        """Group shared APFS containers/devices; never sum aliases or unknowns."""
        groups = [[primary]]

        def same_volume(left, right):
            for key in ('container_reference', 'device_identifier', 'filesystem_device'):
                if left[key] is not None and right[key] is not None:
                    return left[key] == right[key]
            return False

        for root in dict.fromkeys(config['roots']):
            facts = self._volume_facts(root, config)
            facts['registered_roots'] = [root]
            # Keep all aliases: a later observation can connect a fallback
            # filesystem device to an already observed shared APFS container.
            matches = [group for group in groups if any(same_volume(row, facts) for row in group)]
            if not matches:
                groups.append([facts])
                continue
            target = matches[0]
            target.append(facts)
            for group in matches[1:]:
                target.extend(group)
                groups.remove(group)
        rows = []
        for group in groups:
            best = max(group, key=lambda row: (row['source'] is not None,
                       row['accounting_scope'] == 'apfs_container', row['source'] == 'diskutil'))
            row = dict(best, primary_data=any(item['primary_data'] for item in group),
                       registered_roots=[root for item in group for root in item['registered_roots']],
                       device_identifiers=sorted({item['device_identifier'] for item in group
                                                  if item['device_identifier'] is not None}),
                       filesystem_devices=sorted({item['filesystem_device'] for item in group
                                                   if item['filesystem_device'] is not None}),
                       errors=[item['path'] + ': ' + error for item in group for error in item['errors']])
            rows.append(row)
        return rows

    def pressure(self, config=None):
        config = config or self.config()[0]
        primary = self._volume_facts('/System/Volumes/Data', config, primary=True)
        free, size, source = primary['free_bytes'], primary['size_bytes'], primary['source']
        reference = primary['container_reference']
        errors, volumes, advisories = list(primary['errors']), [], []
        if reference is not None:
            try:
                response = self.diskutil(['diskutil', 'apfs', 'list', '-plist'], timeout=10)
                if response.returncode != 0:
                    raise ValueError('diskutil apfs list failed')
                listing = plistlib.loads(response.stdout)
                for container in listing['Containers']:
                    if container.get('ContainerReference') != reference:
                        continue
                    for volume in container.get('Volumes', []):
                        roles = volume.get('Roles', [])
                        if isinstance(roles, str):
                            roles = [roles]
                        used = volume.get('CapacityInUse')
                        if type(used) is not int or used < 0:
                            raise ValueError('unreadable volume use')
                        name = volume.get('Name', '')
                        volumes.append(dict(role=roles, name=name, capacity_in_use_bytes=used))
                        if (('Preboot' in roles or name == 'Preboot') and used > 8 * GIB or
                                ('Update' in roles or name == 'Update') and used > GIB):
                            if 'staged_os_update' not in advisories:
                                advisories.append('staged_os_update')
            except (OSError, ValueError, TypeError, KeyError, plistlib.InvalidFileException, ExpatError, subprocess.SubprocessError) as exc:
                errors.append('volumes: ' + str(exc))
        level = ('unknown' if free is None else 'critical' if free < config['critical_free_bytes'] else
                 'warn' if free < config['warn_free_bytes'] else 'ok')
        return dict(schema='workbay/host-disk-pressure@1', observed_at=timestamp(self.clock()), level=level,
                    container_free_bytes=free, container_size_bytes=size, source=source, volumes=volumes,
                    physical_volumes=self._physical_volumes(config, primary),
                    held_roots=list(config.get('held_roots', [])),
                    advisories=advisories, last_inventory=None, last_reclaim=None, errors=errors)

    def inventory(self, config=None, deadline_seconds=120, entry_cap=2000000):
        config = config or self.config()[0]
        started, now = self.monotonic(), self.clock()
        excluded = [Path(os.path.abspath(p)) for p in config['inventory_exclude']]
        files, growth, totals, reasons = [], [], {}, []
        unreadable = dict(count=0, samples=[])
        entries = 0

        def unread(path):
            unreadable['count'] += 1
            if len(unreadable['samples']) < 20:
                unreadable['samples'].append(str(path))

        not_inventoried = []
        for name in PRIVACY_EXCLUDES:
            path = self.home / name
            if not any(within(path, p) for p in excluded):
                continue
            try:
                self.lstat(path)
            except FileNotFoundError:
                continue
            except OSError:
                unread(path)
                continue
            not_inventoried.append(dict(path=str(path), reason='privacy_protected'))

        def bounded():
            if self.monotonic() - started >= deadline_seconds:
                if 'deadline' not in reasons:
                    reasons.append('deadline')
                return True
            if entries >= entry_cap:
                if 'entry_cap' not in reasons:
                    reasons.append('entry_cap')
                return True
            return False

        for registered in config['inventory_roots']:
            root = Path(registered)
            if any(within(root, p) for p in excluded):
                continue
            try:
                root_info = self.lstat(root)
                if not stat.S_ISDIR(root_info.st_mode) or not real_directory(root):
                    unread(root)
                    continue
            except OSError:
                unread(root)
                continue
            stack = [root]
            while stack and not bounded():
                directory = stack.pop()
                try:
                    with self.scandir(directory) as iterator:
                        for entry in iterator:
                            if bounded():
                                break
                            entries += 1
                            path = Path(entry.path)
                            if any(within(path, p) for p in excluded):
                                continue
                            try:
                                info = entry.stat(follow_symlinks=False)
                            except OSError:
                                unread(path)
                                continue
                            if stat.S_ISLNK(info.st_mode) or info.st_dev != root_info.st_dev:
                                continue
                            parts = path.relative_to(root).parts
                            allocated = info.st_blocks * 512
                            for depth in (1, 2):
                                if len(parts) > depth or len(parts) == depth and stat.S_ISDIR(info.st_mode):
                                    key = (str(root), str(root.joinpath(*parts[:depth])))
                                    totals[key] = totals.get(key, 0) + allocated
                            if stat.S_ISDIR(info.st_mode):
                                stack.append(path)
                            elif stat.S_ISREG(info.st_mode) and info.st_size >= 256 * 1024 ** 2:
                                row = dict(path=str(path), size_bytes=info.st_size, allocated_bytes=allocated,
                                           modified_at=timestamp(info.st_mtime))
                                files.append(row)
                                files.sort(key=lambda r: (-r['size_bytes'], r['path']))
                                del files[25:]
                                if now - 72 * 3600 <= info.st_mtime <= now:
                                    growth.append(row)
                                    growth.sort(key=lambda r: (-r['size_bytes'], r['path']))
                                    del growth[25:]
                except OSError:
                    unread(directory)
            if reasons:
                break
        directories = []
        for root in config['inventory_roots']:
            rows = [dict(root=r, path=p, allocated_bytes=b) for (r, p), b in totals.items() if r == root]
            directories.extend(sorted(rows, key=lambda r: (-r['allocated_bytes'], r['path']))[:15])
        return dict(schema='workbay/host-consumer-inventory@1', observed_at=timestamp(now),
                    files=files, growth=growth, directories=directories, unreadable=unreadable,
                    partial=bool(reasons), reasons=reasons, entries=entries, advisories=[],
                    not_inventoried=not_inventoried)

    def target(self, directory, config):
        directory = Path(os.path.abspath(os.path.expanduser(str(directory))))
        if directory.parent not in [Path(p) for p in config['roots']] or directory.name.startswith(TOMBSTONE):
            raise Refusal('not_under_registered_root')
        if not real_directory(directory.parent):
            raise Refusal('not_under_registered_root')
        return directory

    def allocate(self, directory, owner, retention_class, task_ref=None, note=None, adopt=False):
        config, hold = self.config()
        if hold:
            raise Refusal(hold)
        directory = self.target(directory, config)
        if not isinstance(owner, str) or not owner.strip():
            raise Refusal('owner_missing')
        if retention_class not in CLASSES:
            raise Refusal('retention_invalid')
        parent_fd = os.open(str(directory.parent), os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
        try:
            fcntl.flock(parent_fd, fcntl.LOCK_EX)
            if adopt:
                try:
                    info = self.lstat(directory)
                    if not stat.S_ISDIR(info.st_mode) or info.st_dev != self.lstat(directory.parent).st_dev:
                        raise Refusal('not_a_dir')
                except OSError as exc:
                    raise Refusal('not_a_dir') from exc
                if os.path.lexists(str(directory / 'RETENTION.json')):
                    raise Refusal('already_marked')
            else:
                try:
                    directory.mkdir(mode=0o755)
                except FileExistsError as exc:
                    raise Refusal('exists') from exc
            data = dict(schema=1, owner=owner, retention_class=retention_class, task_ref=task_ref,
                        note=note, created_at=timestamp(self.clock()), host=socket.gethostname(), adopted=adopt)
            atomic_json(directory / 'RETENTION.json', data)
        finally:
            os.close(parent_fd)
        return dict(outcome='adopted' if adopt else 'allocated', basename=directory.name, path=str(directory), **data)

    def release(self, directory, owner, reason, evidence_copied_to=None):
        config, hold = self.config()
        if hold:
            raise Refusal(hold)
        directory = self.target(directory, config)
        if not stat.S_ISDIR(self.lstat(directory).st_mode):
            raise Refusal('not_a_dir')
        try:
            retention = marker(directory / 'RETENTION.json')
        except FileNotFoundError as exc:
            raise Refusal('retention_missing') from exc
        except (OSError, ValueError) as exc:
            raise Refusal('retention_invalid') from exc
        if retention.get('no_reap') is True:
            raise Refusal('retention_pinned')
        if retention['owner'] != owner:
            raise Refusal('owner_mismatch')
        if not isinstance(reason, str) or not reason.strip():
            raise Refusal('reason_missing')
        data = dict(schema=1, owner=owner, reason=reason, released_at=timestamp(self.clock()),
                    evidence_copied_to=evidence_copied_to, host=socket.gethostname())
        atomic_json(directory / 'RELEASE.json', data)
        return dict(outcome='released', basename=directory.name, **data)

    def activity(self, path):
        try:
            response = self.lsof(['lsof', '-nP', '-F', 'pn', '+D', str(path)], timeout=60)
            output = response.stdout
            if isinstance(output, bytes):
                output = output.decode('utf-8', errors='replace')
            if any(line.startswith('p') and line[1:].isdigit() for line in output.splitlines()):
                return 'busy'
            if response.returncode == 1 and not output.strip() and not response.stderr:
                return None
            return 'activity_unknown'
        except (OSError, subprocess.SubprocessError):
            return 'activity_unknown'

    def verdict(self, path, root, config):
        try:
            overlap = root_overlap([path], config)
            if overlap:
                return overlap
            if path.name == '.task-state':
                return 'hold_task_state'
            info = self.lstat(path)
            if not stat.S_ISDIR(info.st_mode):
                return 'hold_not_directory'
            if info.st_dev != self.lstat(root).st_dev:
                return 'hold_other_device'
            try:
                retention = marker(path / 'RETENTION.json')
            except FileNotFoundError:
                return 'hold_unmarked'
            except (OSError, ValueError):
                return 'retention_invalid'
            if retention.get('no_reap') is True:
                return 'retention_pinned'
            try:
                release = marker(path / 'RELEASE.json', release=True)
            except FileNotFoundError:
                return 'hold_not_released'
            except (OSError, ValueError):
                return 'release_invalid'
            if release['owner'] != retention['owner']:
                return 'hold_owner_mismatch'
            if self.clock() - epoch(release['released_at']) < config['release_grace_seconds']:
                return 'hold_grace'
            return self.activity(path) or 'reclaimable'
        except OSError:
            return 'activity_unknown'

    def candidates(self, config):
        entries = []
        for item in config['roots']:
            root = Path(item)
            try:
                if not real_directory(root):
                    entries.append(dict(path=str(root), verdict='registration_invalid'))
                    continue
                with self.scandir(root) as iterator:
                    paths = sorted((Path(e.path) for e in iterator), key=lambda p: p.name)
                for path in paths:
                    entries.append(dict(path=str(path), verdict=self.verdict(path, root, config)))
            except OSError:
                entries.append(dict(path=str(root), verdict='activity_unknown'))
        return entries

    def scan(self):
        config, hold = self.config()
        held = config.get('held_roots', [])
        return dict(hold=hold, entries=[] if hold else self.candidates(config), held_roots=held,
                    partial_hold=bool(held) and not hold, status=reclaim_status(hold, held))

    def status(self):
        return dict(pressure=self.pressure(), reclaim=self.scan(),
                    last_run=saved_json(self.state / 'pressure.json', {}))

    def measure(self, path):
        """Allocated bytes, on one device, bounded independently of tree depth."""
        root_info = self.lstat(path)
        stack, total, count = [path], 0, 0
        deadline = self.monotonic() + 120
        while stack:
            current = stack.pop()
            if self.monotonic() >= deadline or count >= 2000000:
                raise Refusal('measurement_unknown')
            info = self.lstat(current)
            count += 1
            if info.st_dev != root_info.st_dev:
                raise Refusal('hold_other_device')
            total += info.st_blocks * 512
            if stat.S_ISDIR(info.st_mode):
                with self.scandir(current) as iterator:
                    for entry in iterator:
                        if count + len(stack) >= 2000000 or self.monotonic() >= deadline:
                            raise Refusal('measurement_unknown')
                        stack.append(Path(entry.path))
        return total

    def free_bytes(self, path):
        try:
            info = self.statvfs(str(path))
            return info.f_bavail * info.f_frsize
        except OSError:
            return None

    def reclaim(self, config, apply):
        held_roots = list(config.get('held_roots', []))
        held_paths = {Path(row['path']) for row in held_roots}
        report = dict(entries=[], reclaimed_bytes=0, admitted_bytes=0, free_before_bytes=None, free_after_bytes=None,
                      held_roots=held_roots, partial_hold=bool(held_roots))
        if not apply:
            report['entries'] = self.candidates(config)
            return report
        journal_path = self.state / 'pending.json'
        try:
            journal = regular_json(journal_path)
            if journal.get('schema') != 1 or not isinstance(journal.get('pending'), list):
                raise ValueError('invalid recovery journal')
        except FileNotFoundError:
            journal = dict(schema=1, pending=[])
        except (OSError, ValueError):
            report.update(hold='recovery_invalid', recover_failed=True)
            return report
        report['free_before_bytes'] = self.free_bytes(config['roots'][0]) if config['roots'] else None
        pending = journal['pending']
        # A journal intent precedes rename; both rename failures and interrupted
        # deletions are retried before fresh candidates, with authority rechecked.
        queued = [(record, True) for record in list(pending)]
        old_paths = {r.get('original') for r in pending} | {r.get('tombstone') for r in pending}
        queued.extend((dict(original=row['path']), False) for row in self.candidates(config)
                      if row['path'] not in old_paths)
        for record, recovery in queued:
            original = Path(record.get('original', ''))
            root = original.parent
            if root not in [Path(p) for p in config['roots']] or not real_directory(root):
                if recovery:
                    report['entries'].append(dict(path=str(original), verdict='recover_failed',
                                                  reason='root_held' if root in held_paths else 'root_unregistered'))
                continue
            tomb = Path(record.get('tombstone', str(root / (TOMBSTONE + original.name + '-' + secrets.token_hex(8)))))
            if tomb.parent != root or not tomb.name.startswith(TOMBSTONE):
                report['entries'].append(dict(path=str(original), verdict='recover_failed', reason='recovery_invalid'))
                continue
            path = tomb if recovery and os.path.lexists(str(tomb)) else original
            if recovery and not os.path.lexists(str(path)):
                pending.remove(record)
                atomic_json(journal_path, journal)
                continue
            # SECD-03: a journaled original or tombstone must not hold a held root.
            overlap = root_overlap([original, tomb], config)
            if overlap:
                report['entries'].append(dict(path=str(path), verdict='recover_failed', reason=overlap)
                                         if recovery else dict(path=str(path), verdict=overlap))
                continue
            row = dict(path=str(path), verdict=self.verdict(path, root, config))
            report['entries'].append(row)
            if row['verdict'] != 'reclaimable':
                if recovery:
                    row.update(reason=row['verdict'], verdict='recover_failed')
                continue
            if path.name.startswith(TOMBSTONE) and not recovery:
                row['verdict'] = 'hold_unjournaled_tombstone'
                continue
            try:
                info = self.lstat(path)
                identity = [info.st_dev, info.st_ino]
                if recovery and identity != record.get('identity'):
                    raise Refusal('identity_changed')
                measured = self.measure(path)
                if report['admitted_bytes'] + measured > config['per_run_byte_cap']:
                    row['verdict'] = 'recover_failed' if recovery else 'hold_byte_cap'
                    if recovery:
                        row['reason'] = 'hold_byte_cap'
                    continue
                # Recheck markers and activity after walking a potentially large
                # tree; no stale scan result authorizes the rename.
                check = self.verdict(path, root, config)
                if check != 'reclaimable':
                    raise Refusal(check)
                if not recovery:
                    record.update(tombstone=str(tomb), identity=identity, measured_bytes=measured)
                    pending.append(record)
                    atomic_json(journal_path, journal)
                row['measured_bytes'] = measured
                if path != tomb:
                    self.rename(path, tomb)
                if [self.lstat(tomb).st_dev, self.lstat(tomb).st_ino] != identity:
                    raise Refusal('identity_changed')
                # shutil.rmtree uses fd-based, symlink-resistant traversal on
                # macOS/POSIX. The final directory is checked again after rename.
                check = self.verdict(tomb, root, config)
                if check != 'reclaimable':
                    raise Refusal(check)
                retention_copy = marker(tomb / 'RETENTION.json')
                release_copy = marker(tomb / 'RELEASE.json', release=True)
                # Reference monitor at the delete itself: recheck overlap against
                # the run snapshot and a fresh registration read.
                fresh, fresh_hold = self.config()
                if str(root) not in fresh['roots']:
                    raise Refusal(fresh_hold or 'root_held')
                overlap = root_overlap([original, tomb], config) or root_overlap([original, tomb], fresh)
                if overlap:
                    raise Refusal(overlap)
                report['admitted_bytes'] += measured
                row['free_before_bytes'] = self.free_bytes(root)
                try:
                    self.delete(tomb)
                except OSError:
                    # A partial rmtree can remove a marker before encountering a
                    # locked file. Restore only our missing markers on the same
                    # directory inode, so the next pass can revalidate authority.
                    try:
                        remaining = self.lstat(tomb)
                        if stat.S_ISDIR(remaining.st_mode) and [remaining.st_dev, remaining.st_ino] == identity:
                            for name, value in (('RETENTION.json', retention_copy), ('RELEASE.json', release_copy)):
                                if not os.path.lexists(str(tomb / name)):
                                    atomic_json(tomb / name, value)
                    except OSError:
                        pass  # Journal stays pending and missing authority holds.
                    raise
                row['free_after_bytes'] = self.free_bytes(root)
                report['reclaimed_bytes'] += measured
                pending.remove(record)
                atomic_json(journal_path, journal)
                row.update(verdict='reclaimed', tombstone=str(tomb))
            except (OSError, Refusal) as exc:
                row.update(verdict='recover_failed' if record in pending else getattr(exc, 'kind', 'measurement_unknown'),
                           reason=str(exc), tombstone=str(tomb))
        report['free_after_bytes'] = self.free_bytes(config['roots'][0]) if config['roots'] else None
        report['recover_failed'] = bool(pending)
        return report

    def reclaim_task_state(self, config, apply, previous, byte_cap):
        summary = dict(**_task_state_summary(), families={}, cursors={})
        roots = sorted(set(config['roots']))
        last_root = previous.get('last_root')
        start = roots.index(last_root) + 1 if last_root in roots else 0
        cursors = previous.get('cursors', {})
        summary['cursors'] = {root: cursors[root] for root in roots if root in cursors}
        deadline = self.monotonic() + TASK_STATE_SECONDS

        def overlap(path, final, root):
            # SECD-03: a held or registered root nested in (or around) a
            # task-state candidate holds it, in dry-run and apply alike. The
            # final check also rereads registration to catch mid-pass roots.
            reason = root_overlap([path], config)
            if reason or not final:
                return reason
            fresh, fresh_hold = self.config()
            if root not in fresh['roots']:
                return fresh_hold or 'root_held'
            return root_overlap([path], fresh)

        for root in roots[start:] + roots[:start]:
            remaining = TASK_STATE_BATCH - summary['admitted']
            if not remaining or self.monotonic() >= deadline:
                break
            result = sweep_task_state(
                Path(root) / '.task-state', max_items=remaining, dry_run=not apply,
                now=self.clock(), monotonic=self.monotonic, deadline=deadline, lsof=self.lsof,
                byte_cap=byte_cap - summary['admitted_bytes'], after=cursors.get(root),
                overlap=lambda path, final, root=root: overlap(path, final, root),
            )
            _add_task_state_summary(summary, result)
            for family, row in result['families'].items():
                _add_task_state_summary(summary['families'].setdefault(family, _task_state_summary()), row)
            if result['next_cursor'] is None:
                summary['cursors'].pop(root, None)
            else:
                summary['cursors'][root] = result['next_cursor']
            summary['last_root'] = root
        return summary

    def notification(self, receipt, config):
        path = self.state / 'notify-state.json'
        previous = saved_json(path, {})
        now, level = self.clock(), receipt['level']
        last = previous.get('notified_at', 0)
        due = (level in ('warn', 'critical') and
               (previous.get('level') != level or level == 'critical' and now - last >= 3600))
        outcome = dict(status='silent')
        if due and config['notify']:
            consumers = []
            pointer = receipt['last_inventory']
            if pointer:
                inventory = saved_json(self.state / Path(pointer['path']).name, {})
                consumers = [r['path'] for r in inventory.get('files', [])[:3]]
            text = '{:.1f} GiB free, {}. Top consumers: {}'.format(
                receipt['container_free_bytes'] / GIB, level, ', '.join(consumers) or 'inventory unavailable')
            script = 'display notification "{}" with title "WorkBay disk"'.format(applescript_string(text))
            try:
                response = self.osascript(['osascript', '-e', script], timeout=10)
                outcome = dict(status='sent' if response.returncode == 0 else 'failed', returncode=response.returncode)
            except (OSError, subprocess.SubprocessError) as exc:
                outcome = dict(status='failed', error=str(exc))
            previous['notified_at'] = now
        previous['level'] = level
        atomic_json(path, previous)
        return outcome

    def run(self, apply=False, trigger='manual'):
        self.state.mkdir(parents=True, exist_ok=True, mode=0o700)
        config, hold = self.config()
        receipt = self.pressure(config)
        previous = saved_json(self.state / 'pressure.json', {})
        receipt['last_inventory'] = previous.get('last_inventory')
        receipt['last_reclaim'] = previous.get('last_reclaim')
        report = dict(observed_at=receipt['observed_at'], trigger=trigger, apply=apply,
                      status='ok', exit_code=0, level=receipt['level'],
                      held_roots=list(config.get('held_roots', [])))
        lock_fd = None
        try:
            if apply:
                lock_fd = os.open(str(self.state / 'lock'), os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o600)
                try:
                    fcntl.flock(lock_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                except OSError as exc:
                    if exc.errno not in (errno.EAGAIN, errno.EACCES):
                        raise
                    report['status'] = 'busy'
            if report['status'] != 'busy':
                interval = {'warn': 21600, 'critical': 3600}.get(receipt['level'])
                last = receipt['last_inventory']
                if interval is not None and (not last or self.clock() - epoch(last['observed_at']) >= interval):
                    inventory = self.inventory(config)
                    inventory['advisories'] = receipt['advisories']
                    compact = datetime.fromtimestamp(self.clock(), timezone.utc).strftime('%Y%m%dT%H%M%S%fZ')
                    name = 'inventory-' + compact + '.json'
                    atomic_json(self.state / name, inventory)
                    receipt['last_inventory'] = dict(path=name, observed_at=inventory['observed_at'])
                    for old in sorted(self.state.glob('inventory-*.json'), reverse=True)[10:]:
                        old.unlink()
                report['reclaim'] = (dict(hold=hold, entries=[], reclaimed_bytes=0) if hold else
                                     self.reclaim(config, apply))
                if not hold:
                    reclaimed = report['reclaim']
                    last_task_state = (receipt['last_reclaim'] or {}).get('task_state', {})
                    reclaimed['task_state'] = self.reclaim_task_state(
                        config, apply, last_task_state, config['per_run_byte_cap'] - reclaimed['admitted_bytes'],
                    )
                    reclaimed['reclaimed_bytes'] += reclaimed['task_state']['bytes_reclaimed']
                    reclaimed['admitted_bytes'] += reclaimed['task_state']['admitted_bytes']
                if apply:
                    receipt['last_reclaim'] = dict(observed_at=receipt['observed_at'], **report['reclaim'])
                if report['reclaim'].get('recover_failed'):
                    report['exit_code'] = 3
                # Never report a clean 'ok' for a held or partially held pass.
                report['status'] = reclaim_status(report['reclaim'].get('hold'), report['held_roots'])
                report['reclaim']['held_roots'] = report['held_roots']
                report['reclaim']['partial_hold'] = report['status'] == 'partial'
                receipt['reclaim_status'] = report['status']
                report['notification'] = self.notification(receipt, config)
        except (OSError, ValueError, Refusal) as exc:
            report.update(status='error', exit_code=2, error=str(exc))
        finally:
            try:
                atomic_json(self.state / 'pressure.json', receipt)
                log = self.state / 'runs.jsonl'
                if log.exists() and log.stat().st_size > 5 * 1024 ** 2:
                    os.replace(log, self.state / 'runs.jsonl.1')
                with log.open('a', encoding='utf-8') as stream:
                    stream.write(json.dumps(report, sort_keys=True) + '\n')
                    stream.flush()
                    os.fsync(stream.fileno())
            finally:
                if lock_fd is not None:
                    os.close(lock_fd)
        return report


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest='command', required=True)
    run_parser = commands.add_parser('run', help='observe pressure; reclaim only with --apply')
    run_parser.add_argument('--apply', action='store_true')
    run_parser.add_argument('--trigger', choices=('timer', 'headroom', 'manual'), default='manual')
    commands.add_parser('scan', help='read-only candidate scan')
    commands.add_parser('status', help='read-only pressure and candidate status')
    register_parser = commands.add_parser('register-root', help='enroll an existing narrow user-owned root')
    register_parser.add_argument('path')
    allocate_parser = commands.add_parser('allocate')
    allocate_parser.add_argument('directory')
    allocate_parser.add_argument('--owner', required=True)
    allocate_parser.add_argument('--retention-class', required=True, choices=CLASSES)
    allocate_parser.add_argument('--task-ref')
    allocate_parser.add_argument('--note')
    allocate_parser.add_argument('--adopt', action='store_true')
    release_parser = commands.add_parser('release')
    release_parser.add_argument('directory')
    release_parser.add_argument('--owner', required=True)
    release_parser.add_argument('--reason', required=True)
    release_parser.add_argument('--evidence-copied-to')
    args = parser.parse_args(argv)
    engine = HostReclaimer()
    try:
        if args.command == 'run':
            output = engine.run(apply=args.apply, trigger=args.trigger)
        elif args.command == 'scan':
            output = engine.scan()
        elif args.command == 'status':
            output = engine.status()
        elif args.command == 'register-root':
            output = engine.register_root(args.path)
        elif args.command == 'allocate':
            output = engine.allocate(args.directory, args.owner, args.retention_class,
                                     args.task_ref, args.note, args.adopt)
        else:
            output = engine.release(args.directory, args.owner, args.reason, args.evidence_copied_to)
    except (Refusal, OSError, ValueError) as exc:
        output = dict(exit_code=2, error=dict(type=getattr(exc, 'kind', 'error'), message=str(exc)))
    print(json.dumps(output, sort_keys=True))
    return output.get('exit_code', 0)


if __name__ == '__main__':
    sys.exit(main())
