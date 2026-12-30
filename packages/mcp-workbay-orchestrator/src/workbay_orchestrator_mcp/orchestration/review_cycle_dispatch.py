"""Live D3B dispatch boundary over the D3A ledger and canonical D2 classifier.

Canon 0.26.2 FM-08 (AI Engineering): reserve before transport; partial/unknown
model outcomes charge. No task-lifetime counters or caller budget overrides.

``trusted_policy()`` arms the bounded convergence breaker (Decision #54217)
with ``DEFAULT_CONVERGENCE_POLICY``. Shrinking blocker sets can admit a fix
and its verification gate up to round 6. An explicit spend cap requires
complete host-receipt telemetry, which some providers still lack.
"""
from __future__ import annotations

import fcntl
import hashlib
import json
import math
import os
import re
import secrets
import sqlite3
import stat
import subprocess
import sys
import time
from collections.abc import Callable, Iterable, Iterator, Mapping, Sequence
from contextlib import closing, contextmanager
from contextvars import ContextVar
from dataclasses import asdict, dataclass, replace
from functools import partial
from pathlib import Path
from typing import Any, Literal, NotRequired, TypedDict, TypeVar

from workbay_protocol import reasoning_effort as model_routing
from workbay_protocol.canon_pin import CANON_MANIFEST_FILENAME, CanonPin, CanonPinError, resolve_canon_pin

from .review_cycle_holder_diagnostics import format_holder_diagnostics
from .review_cycle_holds import HOLD_WALK_TIMEOUT, HoldWalkTimedOut, hold_walk_budget
from .review_cycle_ledger import (
    KINDS,
    ROUTE_EFFORT_UNPROVABLE,
    ROUTE_MODEL_QUARANTINED,
    SLUG_EFFORT_BACKENDS,
    ConvergencePolicy,
    LedgerDecision,
    ReviewCycleLedger,
    ReviewCycleRoutesError,
    SettlementDecision,
    TrustedPolicy,
    _charged,
    _Hold,
    _valid_spend,
    canonical_route,
    model_quarantined,
    published_slug_effort,
)
from .review_loop_fsm import ExecutableCounterexample, ReviewLoopPhase
from .review_ratchet import _short_branch, at_review_source, review_source_ref
from .transport_ref import is_transport_ref
from .validation_gate_bridge import (
    BridgeStepResult,
    ReviewDispatchPayload,
    ValidationGateError,
    ValidationReviewController,
    load_repo_validation_controller,
)

ACTIVE_DISPATCH: ContextVar[dict | None] = ContextVar("review_cycle_dispatch", default=None)
# Gate-authored collection artifacts that exist before the model boundary. Any
# other collected artifact (result, stream, debug, self-verify, remainder) is
# model output and keeps the attempt charged.
_PRE_MODEL_ARTIFACTS = frozenset({"phases-out", "provenance-out"})
# Execution facts a pre-model refusal record never carries. Present at all,
# even as null or zero ("unknown"), they are not proof that no model ran.
_EXECUTION_FACTS = frozenset({"process_ran", "served_model", "observed_model", "observed_backend", "resolved_model",
                              "routing_effective", "turns", "rounds", "observed_tokens", "tokens", "job_id"})
# Host-native phases that exit before any model boundary, with their typed
# refusal reason. Only these positive proofs may classify an infra stop.
NATIVE_PRE_MODEL_SCHEMA = "workbay/native-pre-model-refusal@1"
_NATIVE_PRE_MODEL_REASONS = {
    "execution_preflight": "native_execution_preflight_refused",
    "history": "native_history_incomplete",  # persisted pass history incomplete: no turn starts
    "attestation": "native_attestation_refused",  # capability mint refused before worker setup
    # The shell bridge refused the engine's one-use transfer before any
    # transport; the typed bridge reason is bound as ``detail``.
    "shell_reserve": "native_shell_reserve_refused",
    "shell_transfer_unconsumed": "native_shell_transfer_unconsumed",
    "constructor_route": "native_constructor_route_refused",
}
_DETAIL_PHASES = frozenset({"shell_reserve", "constructor_route"})
_DETAIL_LIMIT = 256
SUBJECT_PROBE_TIMEOUT = "review_cycle_subject_probe_timeout"
TRANSFER_CONTENDED = "dispatch_transfer_contended"


def _git(repo: Path, *args: str) -> str:
    return _subject_probe(repo, *args, check=True).stdout.strip()


def _subject_probe(repo: Path, *args: str, input: str | None = None, check: bool = False, text_mode: bool = True):
    """Every subject probe shares the no-fetch, bounded, typed fault boundary."""
    env = {key: value for key, value in os.environ.items()
           if key not in {"GIT_DIR", "GIT_COMMON_DIR", "GIT_WORK_TREE", "GIT_INDEX_FILE"}}
    env["GIT_NO_LAZY_FETCH"] = "1"
    try:
        return subprocess.run(["git", "-C", str(repo), *args], input=input, text=text_mode,
                              capture_output=True, check=check, timeout=5, env=env)
    except (OSError, subprocess.TimeoutExpired) as exc:
        raise ValueError(SUBJECT_PROBE_TIMEOUT) from exc


def _ancestry(repo: Path, head: str, target: str) -> Literal["ancestor", "not_ancestor", "absent"]:
    """Classify reachability; only a missing commit in a complete repo is absent.

    Canon v0.26.2: SECD-03, Check every access at the reference monitor;
    SECD-05, Fail-safe defaults (Security Engineering). Never fetch or turn
    corruption, an invalid target, or an incomplete repository into absence.
    """
    return _ancestries(repo, [head], target)[0]


def _ancestries(repo: Path, heads: list[str], target: str) -> list[Literal["ancestor", "not_ancestor", "absent"]]:
    """Resolve ancestry per head, then prove all unresolved objects absent in one batch.

    Facts and target validity belong to this check, never to each receipt.
    GRPH-03 (The Algorithm Design Manual, ch. 18), Canon v0.26.2.
    """
    if not isinstance(target, str) or any(not isinstance(head, str) for head in heads):
        raise ValueError("review_cycle_subject_unresolvable")
    def probe(*args: str, input: str | None = None):
        return _subject_probe(repo, *args, input=input)

    try:
        answers: list[Literal["ancestor", "not_ancestor", "absent"]] = []
        unresolved = []
        for head in heads:
            result = probe("merge-base", "--is-ancestor", "--", head, target)
            if result.returncode in {0, 1}:
                answers.append("ancestor" if result.returncode == 0 else "not_ancestor")
            else:
                if re.fullmatch(r"[0-9a-f]{40}", head) is None:
                    raise ValueError("review_cycle_subject_unresolvable")
                unresolved.append(head)
                answers.append("absent")  # returned only after the batch proves absence
        if not unresolved:
            return answers
        _require_complete_storage(probe)
        # Raw storage distinguishes missing names from blobs and corruption.
        # One stdin line per unresolved head; no per-head cat-file subprocess.
        raw = probe("cat-file", "--batch-check=%(objecttype)", input="\n".join(unresolved) + "\n")
        valid_target = probe("cat-file", "-e", f"{target}^{{commit}}")
        if (raw.returncode != 0 or raw.stderr
                or raw.stdout.splitlines() != [f"{head} missing" for head in unresolved]
                or valid_target.returncode != 0 or valid_target.stderr):
            raise ValueError("review_cycle_subject_unresolvable")
        return answers
    except (OSError, subprocess.TimeoutExpired) as exc:
        # DIAG-07 (Release It!, ch. 3): a probe fault is not a negative answer.
        raise ValueError(SUBJECT_PROBE_TIMEOUT) from exc
    except subprocess.SubprocessError as exc:
        raise ValueError("review_cycle_subject_unresolvable") from exc


def _require_complete_storage(probe) -> None:
    """Absence is provable only in a complete, non-promisor repository."""
    shallow = probe("rev-parse", "--is-shallow-repository")
    partial = probe("config", "--get", "extensions.partialClone")
    promisors = probe("config", "--type=bool", "--get-regexp", r"^remote\..*\.promisor$")
    if (shallow.returncode != 0 or shallow.stdout.strip() != "false"
            or partial.returncode != 1 or promisors.returncode not in {0, 1}
            or shallow.stderr or partial.stderr or promisors.stderr
            or any(line.rsplit(" ", 1)[-1] == "true" for line in promisors.stdout.splitlines())):
        raise ValueError("review_cycle_subject_unresolvable")


ABSENT_SOURCE_CACHE_SCHEMA = "workbay/review-cycle-absent-sources@1"
# A write this close to a directory's recorded mtime may leave that mtime
# unchanged on coarse-timestamp filesystems, so such a stat proves nothing.
_RACY_MTIME_NS = 2_000_000_000
_HEX_OID = re.compile(r"[0-9a-f]{40}")


def _dir_stat(path: Path) -> list[int] | None:
    try:
        stat = path.stat()
    except FileNotFoundError:
        return None
    return [stat.st_dev, stat.st_ino, stat.st_mtime_ns]


def _file_digest(path: Path) -> str | None:
    try:
        return hashlib.sha256(path.read_bytes()).hexdigest()
    except FileNotFoundError:
        return None


def _object_stores(objects: Path, depth: int = 0) -> list[Path] | None:
    """The object directory and its alternates closure; None when not statically known."""
    stores = [objects]
    try:
        lines = (objects / "info" / "alternates").read_text().splitlines()
    except FileNotFoundError:
        return stores
    for line in lines:
        if not line or line.startswith("#"):
            continue
        nested = None if line.startswith('"') or depth >= 5 else _object_stores(objects / line, depth + 1)
        if nested is None:
            return None
        stores.extend(nested)
    return stores


class _AbsentSourceCache:
    """Proven receipt-head absence, reused across dispatches only while its store is unchanged.

    Lanes dispatch from separate processes, so the cache is a file in the
    primary task-state directory, replaced atomically. An entry is keyed by
    receipt digest and ``source_head``; the file by object-store identity
    (each store's inode, pack directory and alternates) and the shallow file;
    each entry also by the head's loose fan-out directory in every store, so
    an unrelated commit does not reclassify every receipt. Only probed
    absence is stored, never a present answer. Canon v0.26.2: CAL-02, Unknown
    is a valid result (Designing Machine Learning Systems): an unreadable
    fact, a missing state directory or a racy stat disables reuse and the
    check probes instead.
    """

    def __init__(self, path: Path, stores: list[Path], identity: list, started: int, entries: dict) -> None:
        self.path, self.stores, self.identity, self.started, self.entries = path, stores, identity, started, entries

    @classmethod
    def open(cls, probe) -> _AbsentSourceCache | None:
        if os.environ.get("GIT_ALTERNATE_OBJECT_DIRECTORIES"):
            return None
        try:
            paths = probe("rev-parse", "--path-format=absolute", "--git-common-dir",
                          "--git-path", "objects", "--git-path", "shallow")
        except ValueError:
            return None  # the check's own probes report the fault
        lines = paths.stdout.splitlines()
        if paths.returncode != 0 or paths.stderr or len(lines) != 3:
            return None
        common, objects, shallow = (Path(line) for line in lines)
        configured = os.environ.get("WORKBAY_HANDOFF_STATE_DIR", "").strip()
        state_dir = Path(configured).expanduser() if configured else common.parent / ".task-state"
        started = time.time_ns()
        try:
            stores = _object_stores(objects)
            if stores is None or not state_dir.is_dir():
                return None
            packs = [_dir_stat(store / "pack") for store in stores]
            if any(stat is not None and stat[2] > started - _RACY_MTIME_NS for stat in packs):
                return None
            identity = [str(objects), _file_digest(shallow),
                        [[str(store), (_dir_stat(store) or [None, None])[:2], pack,
                          _file_digest(store / "info" / "alternates")] for store, pack in zip(stores, packs)]]
            store_key = hashlib.sha256(str(objects).encode()).hexdigest()[:16]
            path = state_dir / f"review-cycle-absent-sources-{store_key}.json"
            try:
                data = json.loads(path.read_bytes())
            except (FileNotFoundError, ValueError):
                data = None
        except OSError:
            return None
        valid = (isinstance(data, dict) and data.get("schema") == ABSENT_SOURCE_CACHE_SCHEMA
                 and data.get("store") == identity and isinstance(data.get("absent"), dict))
        return cls(path, stores, identity, started, data["absent"] if valid else {})

    def fanout(self, head: str) -> list | None:
        try:
            stats = [_dir_stat(store / head[:2]) for store in self.stores]
        except OSError:
            return None
        return None if any(stat is not None and stat[2] > self.started - _RACY_MTIME_NS for stat in stats) else stats

    def hit(self, digest: str, head: str, fanout: list | None) -> bool:
        return fanout is not None and self.entries.get(digest) == dict(source_head=head, fanout=fanout)

    def store(self, proven: list[tuple[str, str, list | None]]) -> None:
        fresh = {digest: dict(source_head=head, fanout=fanout) for digest, head, fanout in proven
                 if fanout is not None and self.entries.get(digest) != dict(source_head=head, fanout=fanout)}
        if not fresh:
            return
        from .pass_rescue import _atomic_write
        try:
            _atomic_write(self.path, json.dumps(dict(schema=ABSENT_SOURCE_CACHE_SCHEMA, store=self.identity,
                                                     absent={**self.entries, **fresh}), sort_keys=True))
        except OSError:
            pass  # an unwritable cache only costs the next check its probes


def _receipt_ancestries(repo: Path, receipts: list[tuple[str, str]], target: str,
                        ) -> tuple[list[Literal["ancestor", "not_ancestor", "absent"]], int]:
    """Classify receipt heads with per-check batched probes, reusing proven absence.

    ``receipts`` pairs each receipt file digest with its ``source_head``. One
    ``cat-file --batch-check`` types every uncached head and one ``rev-list``
    of the target answers every present commit; only non-hex names and tag
    objects keep the per-head ``_ancestries`` probe. A replace ref can make
    an absent name resolve, so any replace ref bypasses the cache. Cached
    and fresh absence both still need this check's complete-storage and
    target proof. Returns the answers and how many the absent cache
    supplied. Canon v0.26.2: PERF-10, Join independent waits (Latency:
    Reduce Delay in Software Systems, ch. 9).
    """
    heads = [head for _, head in receipts]
    if not isinstance(target, str) or any(not isinstance(head, str) for head in heads):
        raise ValueError("review_cycle_subject_unresolvable")
    if not heads:
        return [], 0

    def probe(*args: str, input: str | None = None):
        return _subject_probe(repo, *args, input=input)

    try:
        replaced = probe("for-each-ref", "--count=1", "--format=%(refname)", "refs/replace/")
        unreplaced = not (replaced.returncode or replaced.stderr or replaced.stdout
                          or os.environ.get("GIT_REPLACE_REF_BASE"))
        cache = _AbsentSourceCache.open(probe) if unreplaced else None
        hexed = [index for index, head in enumerate(heads) if _HEX_OID.fullmatch(head)]
        fanouts = {index: cache.fanout(heads[index]) for index in hexed} if cache else {}
        answers: dict[int, Literal["ancestor", "not_ancestor", "absent"]] = {
            index: "absent" for index, fanout in fanouts.items() if cache.hit(receipts[index][0], heads[index], fanout)}
        cached = len(answers)
        named = [index for index in range(len(heads)) if index not in answers and index not in hexed]
        missing, commits = [], []
        if unanswered := [index for index in hexed if index not in answers]:
            raw = probe("cat-file", "--batch-check=%(objectname) %(objecttype)",
                        input="".join(f"{heads[index]}\n" for index in unanswered))
            lines = raw.stdout.splitlines()
            if raw.returncode != 0 or raw.stderr or len(lines) != len(unanswered):
                raise ValueError("review_cycle_subject_unresolvable")
            kinds = {"missing": missing, "commit": commits, "tag": named}  # merge-base peels tags
            for index, line in zip(unanswered, lines):
                name, _, kind = line.partition(" ")
                if name != heads[index] or kind not in kinds:
                    raise ValueError("review_cycle_subject_unresolvable")  # blob, tree or unreadable storage
                kinds[kind].append(index)
        if commits:
            walk = probe("rev-list", "--end-of-options", target, "--")
            if walk.returncode != 0 or walk.stderr:
                raise ValueError("review_cycle_subject_unresolvable")
            reachable = set(walk.stdout.split())
            answers.update((index, "ancestor" if heads[index] in reachable else "not_ancestor") for index in commits)
        if named:
            answers.update(zip(named, _ancestries(repo, [heads[index] for index in named], target)))
        if missing or cached:
            _require_complete_storage(probe)
            valid_target = probe("cat-file", "-e", f"{target}^{{commit}}")
            if valid_target.returncode != 0 or valid_target.stderr:
                raise ValueError("review_cycle_subject_unresolvable")
            answers.update(dict.fromkeys(missing, "absent"))
            if cache:
                cache.store([(receipts[index][0], heads[index], fanouts[index]) for index in missing])
        return [answers[index] for index in range(len(heads))], cached
    except (OSError, subprocess.TimeoutExpired) as exc:
        raise ValueError(SUBJECT_PROBE_TIMEOUT) from exc
    except subprocess.SubprocessError as exc:
        raise ValueError("review_cycle_subject_unresolvable") from exc


_AUTHORITY_MEMO: ContextVar[dict | None] = ContextVar("review_cycle_authority_memo", default=None)


@contextmanager
def authority_memo():
    """Resolve each repository's authority directory once inside one read-only scan.

    A history scan (``review_ratchet.load_context``) authenticates every prior
    pass; each check re-derived the same git common dir with a subprocess, so N
    sequential prepares over N passes spawned O(N^2) git processes. The common
    dir of a checkout cannot change during one scan; outside a scan nothing is
    cached. PERF-06 (A Philosophy of Software Design, ch. 20).
    """
    token = _AUTHORITY_MEMO.set({}) if _AUTHORITY_MEMO.get() is None else None
    try:
        yield
    finally:
        if token is not None:
            _AUTHORITY_MEMO.reset(token)


def authority(repo: Path) -> Path:
    memo = _AUTHORITY_MEMO.get()
    key = str(repo)
    if memo is not None and key in memo:
        return memo[key]
    value = Path(_git(repo, "rev-parse", "--path-format=absolute", "--git-common-dir")) / "workbay"
    if memo is not None:
        memo[key] = value
    return value


def absent_source_report(repo: Path) -> dict:
    """Read-only inventory of receipt heads provably absent from complete Git storage."""
    candidates, receipts = [], []
    for path in (authority(repo) / "review_cycle_dispatch").glob("*.json"):
        raw = path.read_bytes()
        receipt = json.loads(raw)
        head = receipt.get("source_head")
        if receipt.get("source_branch") and head:
            candidates.append((path, receipt, hashlib.sha256(raw).hexdigest()))
    answers, _ = _receipt_ancestries(repo, [(digest, receipt["source_head"]) for _, receipt, digest in candidates],
                                     "HEAD")
    for (path, receipt, _), ancestry in zip(candidates, answers):
        if ancestry == "absent":
            receipts.append(dict(receipt=path.name, subject=receipt["identity"]["subject_branch"],
                                 source_branch=receipt["source_branch"], source_head=receipt["source_head"]))
    return dict(count=len(receipts), receipts=receipts)


def _trusted_canon_pin() -> CanonPin:
    """Use process deployment authority and retain the review-cycle error codes."""
    try:
        return resolve_canon_pin()
    except CanonPinError as exc:
        if exc.reason == "version":
            code = "trusted_canon_version_mismatch"
        elif exc.code == "canon_root_permission_denied" or exc.reason == "unreadable":
            code = "trusted_canon_root_unavailable"
        else:
            code = f"trusted_{exc.code}"
        raise ValueError(code) from exc


def _matches_canon_index(ids: list[str], entry: dict) -> bool:
    declared_ids = entry.get("rule_ids")
    count = entry.get("rules")
    return (isinstance(declared_ids, list) and all(isinstance(item, str) for item in declared_ids)
            and type(count) is int and len(ids) == count and sorted(ids) == sorted(declared_ids))


#: Trusted default bounds for the convergence breaker (Decision #54217). Built
#: here in trusted code, never from a dispatch request, route file or env value
#: (SECD-05). The ceiling bounds automatic fixes and paired verification gates.
#: A configured spend cap requires complete vendor cost telemetry on host receipts.
DEFAULT_CONVERGENCE_POLICY = ConvergencePolicy(round_ceiling=6, spend_cap_usd=None)


def trusted_policy() -> TrustedPolicy:
    """Verified Canon pin and rule index, with the trusted convergence default.

    ``TrustedPolicy`` itself still defaults ``convergence`` to ``None`` (API-09).
    The breaker never enters ``binding()``, so stored pins stay byte-equal.
    """
    pin = _trusted_canon_pin()
    root = pin.root
    expected_digest = os.environ.get("WORKBAY_HEURISTICS_CANON_DIGEST")
    if expected_digest and pin.manifest_sha256 != expected_digest:
        raise ValueError("trusted_canon_manifest_mismatch")
    try:
        raw = (root / CANON_MANIFEST_FILENAME).read_bytes()
    except OSError as exc:
        raise ValueError("trusted_canon_root_unavailable") from exc
    if hashlib.sha256(raw).hexdigest() != pin.manifest_sha256:
        raise ValueError("trusted_canon_manifest_mismatch")
    manifest = json.loads(raw)
    lexicons = manifest.get("lexicons")
    if not isinstance(lexicons, dict):
        raise ValueError("trusted_canon_manifest_invalid")
    rules = []
    for relative, entry in lexicons.items():
        if not isinstance(entry, dict):
            raise ValueError("trusted_canon_manifest_invalid")
        path = (root / relative).resolve(strict=True)
        if not path.is_relative_to(root) or not relative.startswith("lexicons/"):
            raise ValueError("trusted_canon_path_invalid")
        content = path.read_bytes()
        if hashlib.sha256(content).hexdigest() != entry.get("sha256"):
            raise ValueError("trusted_canon_lexicon_mismatch")
        actual = re.findall(rb"^\| ([A-Z][A-Z0-9]*-[0-9]+)(?:<|\s)", content, re.M)
        ids = [item.decode() for item in actual]
        if not _matches_canon_index(ids, entry):
            raise ValueError("trusted_canon_rule_index_mismatch")
        rules.extend(ids)
    if not rules or len(set(rules)) != len(rules) or not _matches_canon_index(rules, manifest):
        raise ValueError("trusted_canon_rule_index_mismatch")
    return TrustedPolicy(pin.version, pin.manifest_sha256, frozenset(rules), convergence=DEFAULT_CONVERGENCE_POLICY)


def _read_optional_review_cycle_routes(path: Path, *, dir_fd: int | None = None) -> bytes | None:
    try:
        descriptor = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=dir_fd)
    except FileNotFoundError:
        return None
    try:
        if not stat.S_ISREG(os.fstat(descriptor).st_mode):
            raise OSError(f"review cycle route file must be regular: {path}")
        with os.fdopen(descriptor, "rb", closefd=False) as stream:
            return stream.read()
    finally:
        os.close(descriptor)


def _read_checkout_review_cycle_routes(path: Path) -> bytes | None:
    try:
        directory = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    except FileNotFoundError:
        return None
    try:
        return _read_optional_review_cycle_routes(Path(path.name), dir_fd=directory)
    finally:
        os.close(directory)


#: Route files in reader preference order (Canon v0.31.1 DATA-03 expand-contract).
#: The v2 file carries elastic/floor policies; the v1 file stays strictly v1 so
#: older readers keep reading and settling. Within one authority source the v2
#: file wins when present; a lower-authority source never overrides a higher one.
REVIEW_CYCLE_ROUTE_FILES = ("config/review-cycle-routes.v2.json", "config/review-cycle-routes.json")


def _repository_review_cycle_routes(repo: Path) -> bytes | None:
    main_ref = "refs/heads/main"
    main = _subject_probe(repo, "show-ref", "--verify", "--quiet", main_ref)
    if main.returncode != 1:
        main.check_returncode()
        # Pin the commit and read its blob regardless of checkout or Git storage layout.
        commit = _git(repo, "show-ref", "--verify", "--hash", main_ref)
        for relative in REVIEW_CYCLE_ROUTE_FILES:
            entry = _git(repo, "ls-tree", "--full-tree", commit, "--", relative)
            if entry:
                mode, _, blob = entry.split("\t", 1)[0].split()
                if mode not in {"100644", "100755"}:
                    raise OSError(f"committed review cycle route file must be regular: {relative}")
                return _subject_probe(repo, "cat-file", "blob", blob, check=True, text_mode=False).stdout

    root = Path(_git(repo, "rev-parse", "--show-toplevel"))
    common_dir = authority(repo).parent
    if Path(_git(repo, "rev-parse", "--absolute-git-dir")) != common_dir:
        # Git derives the first worktree-list entry from the common directory
        # even for separate Git storage. Require an explicit primary checkout.
        worktree = _subject_probe(repo, f"--git-dir={common_dir}", "config", "--local", "--get", "core.worktree")
        if worktree.returncode != 1:
            worktree.check_returncode()
            candidate = common_dir / worktree.stdout.removesuffix("\n")
            checkout = _subject_probe(candidate, "rev-parse", "--show-toplevel", "--absolute-git-dir")
            suffix = f"\n{common_dir}\n"
            if checkout.returncode == 0 and checkout.stdout.endswith(suffix):
                primary = Path(checkout.stdout.removesuffix(suffix))
                for relative in REVIEW_CYCLE_ROUTE_FILES:
                    routes = _read_checkout_review_cycle_routes(primary / relative)
                    if routes is not None:
                        return routes
    for relative in REVIEW_CYCLE_ROUTE_FILES:
        routes = _read_checkout_review_cycle_routes(root / relative)
        if routes is not None:
            return routes
    return None


def _configured_review_cycle(repo: Path) -> dict:
    """Load the deployment env file, repository control-plane config, or defaults.

    An explicit env value is final, including an empty or unreadable path.
    Dispatch requests, AgentSpec.env and routing receipts have no authority here.
    The selected file replaces the route configuration; files are never merged.
    """
    configured = os.environ.get("WORKBAY_REVIEW_CYCLE_ROUTES")
    if configured is not None and not configured.strip():
        raise ReviewCycleRoutesError("review_cycle_routes_unavailable")
    try:
        if configured is None:
            raw = _repository_review_cycle_routes(repo)
        else:
            raw = _read_optional_review_cycle_routes(Path(configured))
            if raw is None:
                raise FileNotFoundError(configured)
        if raw is None:
            return {}
        value = json.loads(raw)
    except (OSError, ValueError, subprocess.CalledProcessError) as exc:
        raise ReviewCycleRoutesError("review_cycle_routes_unreadable_or_malformed") from exc
    if (not isinstance(value, dict) or "routes" not in value
            or set(value) - {"routes", "approval_thresholds"}):
        raise ReviewCycleRoutesError("review_cycle_routes_invalid_config")
    return value


#: Manifest read bound; equal to ``capability_mode.MANIFEST_READ_LIMIT_BYTES``.
EXECUTION_MODE_READ_LIMIT = 64 * 1024
EXECUTION_MODE_UNREADABLE = "review_cycle_execution_mode_unreadable"
EXECUTION_MODE_NON_REGULAR = "review_cycle_execution_mode_non_regular"
EXECUTION_MODE_OVERSIZED = "review_cycle_execution_mode_oversized"
EXECUTION_MODE_MALFORMED = "review_cycle_execution_mode_malformed"
EXECUTION_MODE_ROOT_UNAVAILABLE = "review_cycle_execution_mode_root_unavailable"


def _execution_mode_root(repo: Path) -> tuple[Path | None, str | None]:
    """The Git worktree root whose bootstrap manifest decides the execution mode.

    Canon v0.31.1 SECD-03: dispatch from a nested subdirectory must read the
    same ``remote_only`` manifest as the repository root. A root that cannot
    be established is a typed fail-closed hold, never a silent ``local_ok``.
    """
    try:
        probe = _subject_probe(repo, "rev-parse", "--show-toplevel")
    except ValueError:
        return None, EXECUTION_MODE_ROOT_UNAVAILABLE
    root = probe.stdout.strip() if probe.returncode == 0 and isinstance(probe.stdout, str) else ""
    if not root or not Path(root).is_absolute():
        return None, EXECUTION_MODE_ROOT_UNAVAILABLE
    return Path(root), None


def _read_execution_mode(repo: Path) -> tuple[Literal["local_ok", "remote_only"] | None, str | None]:
    """Bounded, nonblocking read of the bootstrap ``execution_mode``.

    Returns ``(mode, None)`` or ``(None, hold_reason)``. Canon v0.31.1 RES-02:
    the open never follows a symlink and never blocks on a FIFO, only a
    regular file is read, and at most ``EXECUTION_MODE_READ_LIMIT`` bytes.
    A missing manifest keeps the sanctioned ``local_ok`` default; a manifest
    that exists but cannot be proven is a typed fail-closed hold.
    """
    from workbay_protocol import paths  # noqa: PLC0415

    flags = os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK | getattr(os, "O_CLOEXEC", 0)
    for name in paths.MANIFEST_NAME_PRECEDENCE:
        try:
            descriptor = os.open(Path(repo) / name, flags)
        except FileNotFoundError:
            continue
        except OSError:
            return None, EXECUTION_MODE_UNREADABLE
        try:
            info = os.fstat(descriptor)
            if not stat.S_ISREG(info.st_mode):
                return None, EXECUTION_MODE_NON_REGULAR
            if info.st_size > EXECUTION_MODE_READ_LIMIT:
                return None, EXECUTION_MODE_OVERSIZED
            chunks, size = [], 0
            while size <= EXECUTION_MODE_READ_LIMIT:
                chunk = os.read(descriptor, EXECUTION_MODE_READ_LIMIT + 1 - size)
                if not chunk:
                    break
                chunks.append(chunk)
                size += len(chunk)
        except OSError:
            return None, EXECUTION_MODE_UNREADABLE
        finally:
            os.close(descriptor)
        if size > EXECUTION_MODE_READ_LIMIT:
            return None, EXECUTION_MODE_OVERSIZED
        try:
            data = json.loads(b"".join(chunks).decode("utf-8"))
        except (UnicodeDecodeError, ValueError, RecursionError):
            # ARCH-13: a deeply nested (still bounded) manifest is malformed,
            # never an uncaught crash that also blocks replay and settlement.
            return None, EXECUTION_MODE_MALFORMED
        if not isinstance(data, dict):
            return None, EXECUTION_MODE_MALFORMED
        return ("remote_only" if data.get("execution_mode") == "remote_only" else "local_ok"), None
    return "local_ok", None


def _remote_only_backends(repo: Path) -> tuple[frozenset[str] | None, str | None]:
    """Admitted off-box backends under ``remote_only`` (else ``None``), and any hold.

    Elastic/floor reservations narrow their pool by this set (fail closed: a
    local backend never binds a remote_only turn). The set is registry-derived.
    An unprovable manifest yields a hold that refuses new elastic/floor binds
    only, so existing reservations still replay, recover and settle. The
    manifest is read at the Git worktree root, never the caller's subdirectory.
    """
    root, hold = _execution_mode_root(repo)
    if root is None:
        return None, hold
    mode, hold = _read_execution_mode(root)
    if mode != "remote_only":
        return None, hold
    from .provider_catalogue_ssot import off_box_backends  # noqa: PLC0415

    return off_box_backends(), None


def trusted_context_hold(repo: Path) -> str | None:
    """Read-only trusted-context check, ``None`` when reservation may proceed.

    The adapter runs it BEFORE any live catalogue access so a turn whose
    canon pin or route configuration is untrusted never reaches discovery;
    ``prepare`` then re-checks the same authorities and returns the typed hold.
    No ledger or lock file is created here.
    """
    try:
        trusted_policy()
        _configured_review_cycle(repo)
    except (ReviewCycleRoutesError, OSError, ValueError, KeyError, TypeError, subprocess.SubprocessError) as exc:
        return str(exc) or type(exc).__name__
    return None


class _LedgerBusy(ValueError):
    """The activation transaction failed to acquire the ledger flock."""


def runtime_ledger(repo: Path) -> ReviewCycleLedger:
    # Validate both authorities before creating any ledger or lock files.
    config = _configured_review_cycle(repo)
    remote_backends, execution_mode_hold = _remote_only_backends(repo)
    policy = replace(trusted_policy(), routes=config.get("routes", {}),
                     approval_thresholds=config.get("approval_thresholds", {}),
                     remote_backends=remote_backends, execution_mode_hold=execution_mode_hold)
    root = authority(repo)
    root.mkdir(parents=True, exist_ok=True)
    ledger = ReviewCycleLedger(root / "review_cycle_ledger.json", policy, repo=repo)
    activated = ledger.activate()  # idempotent, no import of historical counts
    if activated.status == "ledger_hold" and activated.reason == "ledger_busy":
        raise _LedgerBusy(activated.reason)
    if activated.status != "activated":
        raise ValueError(activated.reason)
    return ledger


def dispatch(
    request: dict, *, repo: Path | None = None, _verify_close=None, _trusted_gate_evidence: dict | None = None,
) -> LedgerDecision | dict:
    """Frozen stdin protocol; root/policy/threshold are never request fields."""
    try:
        operation = request["operation"]
        if operation in {"inspect_unjudged", "settle_unjudged"}:
            return unjudged_gate(request, repo=repo or Path.cwd())
        allowed = {"operation", "dispatch_id", "subject_branch", "kind"}
        allowed |= ({"canon_proposal_path", "requested_route"} if operation == "reserve" else
                    {"outcome", "refusal_reason", "blocking_ids", "blocking_fingerprints", "legacy_blocking_fingerprints"})
        if operation not in {"reserve", "settle"} or set(request) - allowed:
            return LedgerDecision("ledger_hold", "invalid_protocol")
        repo = repo or Path.cwd()
        ledger = runtime_ledger(repo)
        identity = {key: request[key] for key in ("dispatch_id", "subject_branch", "kind")}
        if (not all(isinstance(value, str) and value for value in identity.values())
                or identity["kind"] not in KINDS):
            return LedgerDecision("ledger_hold", "invalid_identity")
        if operation == "reserve":
            # Analysis charges only its own row; source fix/gate history cannot
            # affect it, and must not make a read-only reservation unavailable.
            trusted_spend = None
            if identity["kind"] in {"implement", "gate"}:
                held = _import_legacy_sources(repo, ledger, identity["subject_branch"])
                if held is not None:
                    return held
                if ledger.policy.convergence is not None:
                    trusted_spend = partial(
                        _trusted_subject_spend_usd,
                        repo, subject_branch=identity["subject_branch"],
                        require_complete=ledger.policy.convergence.spend_cap_usd is not None,
                    )
            proposal = request.get("canon_proposal_path")
            return ledger.reserve(**identity, canon_proposal_path=Path(proposal) if proposal else None,
                                  requested_route=request.get("requested_route"), spend_usd=trusted_spend,
                                  **({"_verify_close": _verify_close} if _verify_close is not None else {}))
        return ledger.settle(**identity, **{key: value for key, value in request.items()
                                          if key not in {"operation", *identity}}, **(_trusted_gate_evidence or {}))
    except (_Hold, OSError, ValueError, KeyError, TypeError, subprocess.SubprocessError) as exc:
        return LedgerDecision("ledger_hold", str(exc))


def _import_legacy_sources(repo: Path, ledger: ReviewCycleLedger, subject: str) -> LedgerDecision | None:
    """Join B18's canonical migration before reserving a source or gate call.

    An unjoined checkout may run new-work component tests, but cannot start a
    known legacy work unit without its migration adapter and producer evidence.
    Existing native subjects retain their rows and pending gates unchanged.
    """
    from . import review_cycle_ledger

    adapter = getattr(review_cycle_ledger, "import_legacy_source_history", None)
    if adapter is not None:
        result = adapter(repo, ledger, subject)
        if isinstance(result, LedgerDecision) and result.status == "ledger_hold":
            return result
        if isinstance(result, dict) and (result.get("ok") is False or result.get("status") in {"ledger_hold", "unavailable", "held"}):
            raise ValueError(result.get("reason") or "review_cycle_legacy_import_unavailable")
        return
    # As in the adapter, an analysis row is not native source/gate history.
    if any(row["subject_branch"] == subject and row["kind"] != "analysis" for row in ledger._read()["rows"].values()):
        return
    from .review_ratchet import verified_legacy_source_history

    if verified_legacy_source_history(repo, subject):
        raise ValueError("review_cycle_legacy_import_unavailable")


def _receipt_path(repo: Path, dispatch_id: str) -> Path:
    root = authority(repo) / "review_cycle_dispatch"
    root.mkdir(parents=True, exist_ok=True)
    return root / (hashlib.sha256(dispatch_id.encode()).hexdigest() + ".json")


def _save(path: Path, value: dict) -> None:
    # The caller holds the sibling lock. Protect the new inode before atomic
    # replacement publishes authority, regardless of the process umask.
    import tempfile

    fd, temporary = tempfile.mkstemp(prefix="." + path.name + ".", dir=path.parent)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as stream:
            os.fchmod(stream.fileno(), 0o600)
            stream.write(json.dumps(value, sort_keys=True))
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temporary, path)
        directory_fd = os.open(path.parent, os.O_RDONLY)
        try:
            os.fsync(directory_fd)
        finally:
            os.close(directory_fd)
    finally:
        Path(temporary).unlink(missing_ok=True)


def _issuer_binding(registered) -> dict | None:
    if registered is None:
        return None
    lane = registered[1]
    return dict(row_id=lane["id"], task_ref=lane["task_ref"], lane_id=lane["lane_id"])


def _matches_issuer_binding(issuer: object, task_ref: str, lane_id: str) -> bool:
    """Validate the optional issuance metadata without attributing a historical charge."""
    return (isinstance(issuer, dict) and type(issuer.get("row_id")) is int and issuer["row_id"] > 0
            and issuer == dict(row_id=issuer["row_id"], task_ref=task_ref, lane_id=lane_id))


def _dispatch_subject(repo: Path, branch: str, *, registered, dispatch_id: str,
                      managed_identity: dict | None = None, state_dir: Path | None = None,
                      orchestrator_root: Path | None = None, close_releases: list | None = None) -> tuple[str, dict | None]:
    """Return the resolved account and the producer proof used at admission."""
    root = orchestrator_root or authority(repo).parent.parent
    if registered is not None:
        config, lane = registered
        if managed_identity is not None and (
                managed_identity.get("task_ref") != lane.get("task_ref")
                or managed_identity.get("lane_id") != lane.get("lane_id")):
            raise ValueError("review_cycle_managed_lane_mismatch")
        task_ref = lane["task_ref"]
        state_dir = config.state_dir
        root = config.workspace_root
    elif state_dir is not None and managed_identity is not None:
        task_ref = managed_identity["task_ref"]
    else:
        return _require_resolved_subject(retained_subject_resolution(
            repo, branch, orchestrator_root=root, close_releases=close_releases,
        )), None
    resolution, proof = _canonical_source(repo, state_dir, task_ref=task_ref, branch=branch,
                                          pass_id=(managed_identity or {}).get("pass_id") or dispatch_id,
                                          orchestrator_root=root, close_releases=close_releases)
    return _require_resolved_subject(resolution), proof


DISPATCH_RETRY = "dispatch_retry"
_Decision = TypeVar("_Decision", bound=LedgerDecision | None)


def _retry_busy(operation: Callable[[], _Decision]) -> _Decision:
    """Retry only a failed lock acquisition, never transport or model work.

    Each attempt takes a fresh snapshot. Keep the kernel lock nonblocking and
    cap cumulative sleep below five seconds, even on a stalled host.
    """
    result = operation()
    for delay_ms in (50, 100, 200, 400, 800, 1200, 1800):
        if result is None or result.status != "ledger_hold" or result.reason not in {
            "ledger_busy", "provider_refusal_receipt_busy",
        }:
            break
        time.sleep((delay_ms + secrets.randbelow(50)) / 1000)
        result = operation()
    return result


def _record_settlement(receipt: dict, decision: dict) -> bool:
    """Under the receipt lock, a late observer cannot demote a completed round."""
    previous = receipt.get("settlement")
    if isinstance(previous, dict) and previous.get("status") in {"settled", "cycle_budget_stop"}:
        return previous == decision and "producer_artifacts" not in receipt
    receipt["settlement"] = decision
    return True


def _retry_decision(cause: str) -> LedgerDecision:
    """The typed retryable dispatch outcome: contention is never a hold (S1, N4)."""
    return LedgerDecision(DISPATCH_RETRY, TRANSFER_CONTENDED, dict(retryable=True, cause=cause))


def _dispatch_refusal(repo: Path, error: Exception, kind: str) -> dict:
    if isinstance(error, HoldWalkTimedOut):
        retry = dict(retryable=True, next_action="Retry dispatch to rerun the subject-hold walk.")
        return {"decision": asdict(LedgerDecision(DISPATCH_RETRY, HOLD_WALK_TIMEOUT, retry))}
    if isinstance(error, SubjectSnapshotContended) or str(error) == TRANSFER_CONTENDED:
        cause = error.cause if isinstance(error, SubjectSnapshotContended) else "ledger_busy"
        return {"decision": asdict(_retry_decision(cause))}
    detail = None
    if isinstance(error, (SubjectResolutionHeld, SubjectScopeUnauthenticated, SubjectAmbiguous)):
        detail = subject_resolution_details(repo, error, kind=kind)
    result = {"decision": asdict(LedgerDecision("ledger_hold", str(error), detail))}
    if detail is not None:
        result["subject_resolution"] = detail
    return result


class ValidationGateResult(TypedDict):
    status: Literal["validation_gate_passed", "validation_gate_refused", "verifier_blocked"]
    reason: str | None
    operation_id: str | None
    validation_gate_passed: bool
    validation_receipt: dict[str, object] | None
    review_dispatch_payload: NotRequired[ReviewDispatchPayload]


def _validation_gate_refusal(
    reason: str,
    operation_id: str | None,
    *,
    phase: ReviewLoopPhase | None = None,
    receipt: dict[str, object] | None = None,
) -> ValidationGateResult:
    return {
        "status": "verifier_blocked" if phase == "verifier_blocked" else "validation_gate_refused",
        "reason": reason,
        "operation_id": operation_id,
        "validation_gate_passed": False,
        "validation_receipt": receipt,
    }


def dispatch_with_validation_gate(
    *,
    controller: ValidationReviewController,
    commit_sha: str,
    operation_id: str,
    changed_paths: Sequence[str] | None = None,
    cycle_start_sha: str | None = None,
    dispatch_id: str | None = None,
    deadline_monotonic: float | None = None,
) -> ValidationGateResult:
    """Forward a fresh authorization or resume the same pending ledger dispatch."""
    if changed_paths is None:
        return _validation_gate_refusal("changed_paths_required", operation_id)
    if (
        not isinstance(changed_paths, Sequence)
        or isinstance(changed_paths, (str, bytes))
        or not all(isinstance(path, str) for path in changed_paths)
    ):
        return _validation_gate_refusal("invalid_changed_paths", operation_id)
    try:
        step = controller.submit_candidate(
            commit_sha=commit_sha,
            operation_id=operation_id,
            changed_paths=changed_paths,
            cycle_start_sha=cycle_start_sha,
            dispatch_id=dispatch_id,
            deadline_monotonic=deadline_monotonic,
        )
    except ValidationGateError as exc:
        return _validation_gate_refusal(exc.code, operation_id)
    except (OSError, ValueError, RuntimeError):
        if deadline_monotonic is not None and time.monotonic() >= deadline_monotonic:
            return _validation_gate_refusal("deadline_exceeded", operation_id)
        return _validation_gate_refusal("validation_submission_unavailable", operation_id)

    # Canon v0.27.1 [OBS-03], Correlation ID on every line (Release It!, ch. 17).
    # The authorization supplies the operation ID and receipt for transport.
    if (payload := step.review_dispatch_payload) is not None:
        return {
            "status": "validation_gate_passed",
            "reason": None,
            "operation_id": payload["operation_id"],
            "validation_gate_passed": True,
            "validation_receipt": payload["validation_receipt"],
            "review_dispatch_payload": payload,
        }
    if "ignored_stale_event" in step.effects:
        return _validation_gate_refusal("ignored_stale_event", operation_id)
    receipt = step.receipt if step.effects else None
    reason = step.state.escalation_reason or (receipt.overall_status if receipt else step.state.phase)
    if deadline_monotonic is not None and time.monotonic() >= deadline_monotonic:
        reason = "deadline_exceeded"
    return _validation_gate_refusal(
        reason,
        operation_id,
        phase=step.state.phase,
        receipt=receipt.model_dump(mode="json", by_alias=True) if receipt else None,
    )


def settle_review_with_validation_gate(
    *,
    controller: ValidationReviewController,
    verdict: Literal["pass", "block"],
    operation_id: str,
    commit_sha: str | None = None,
    finding_ids: Sequence[str] = (),
    counterexample: ExecutableCounterexample | None = None,
) -> BridgeStepResult:
    """Apply the verdict under the controller's operation and operator fences."""
    return controller.record_review_outcome(
        verdict=verdict,
        operation_id=operation_id,
        commit_sha=commit_sha,
        finding_ids=finding_ids,
        counterexample=counterexample,
    )


def resolve_validation_controller_for_dispatch(
    repo: Path,
    *,
    explicit_controller: ValidationReviewController | None = None,
    state_dir: Path | None = None,
) -> ValidationReviewController | None:
    """Resolve the controller before execution, using state_dir for one review loop."""
    if explicit_controller is not None:
        return explicit_controller
    state_path = None if state_dir is None else state_dir / "validation-review.json"
    return load_repo_validation_controller(repo, state_path=state_path)


def _validation_dispatch_hold(
    validation: ValidationGateResult, *, dispatch_id: str, subject_branch: str | None, kind: str
) -> dict:
    return {
        **validation,
        "decision": asdict(LedgerDecision("ledger_hold", validation["status"])),
        "identity": dict(dispatch_id=dispatch_id, subject_branch=subject_branch, kind=kind),
    }


#: Pass-state read bound for the engine's route projection (RES-02).
PASS_STATE_ROUTE_READ_LIMIT = 4 * 1024 * 1024
_PASS_ID = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]{0,255}")


def _bounded_regular_bytes(path: Path, limit: int) -> bytes | None:
    """Nonblocking, symlink-refusing read of one regular file of at most ``limit`` bytes."""
    flags = os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK | getattr(os, "O_CLOEXEC", 0)
    try:
        descriptor = os.open(path, flags)
    except OSError:
        return None
    try:
        info = os.fstat(descriptor)
        if not stat.S_ISREG(info.st_mode) or info.st_size > limit:
            return None
        chunks, size = [], 0
        while size <= limit:
            chunk = os.read(descriptor, limit + 1 - size)
            if not chunk:
                break
            chunks.append(chunk)
            size += len(chunk)
    except OSError:
        return None
    finally:
        os.close(descriptor)
    return None if size > limit else b"".join(chunks)


def _read_host_receipt(repo: Path, dispatch_id: str, subject_branch: str) -> dict | None:
    """Read the host receipt bound to this dispatch and subject."""
    try:
        raw = _bounded_regular_bytes(_receipt_path(repo, dispatch_id), 4 * 1024 * 1024)
        receipt = json.loads(raw) if raw is not None else None
    except (OSError, ValueError, RecursionError, subprocess.SubprocessError):
        return None
    identity = receipt.get("identity") if isinstance(receipt, dict) else None
    if (isinstance(identity, dict) and identity.get("dispatch_id") == dispatch_id
            and identity.get("subject_branch") == subject_branch):
        return receipt
    return None


def _trusted_subject_spend_usd(
    repo: Path, data: dict, subject_branch: str, *, require_complete: bool,
) -> float | None:
    """Sum complete receipts for all settled charged fix, gate and analysis rows on the subject."""
    try:
        charged = [row for row in data["rows"].values() if row["subject_branch"] == subject_branch and _charged(data, row)]
        observations = []
        for row in charged:
            if row["completion"] is None:
                continue
            receipt = _read_host_receipt(repo, row["dispatch_id"], subject_branch)
            spend = receipt.get("observed_spend_usd") if receipt is not None else None
            if not _valid_spend(spend):
                return None
            observations.append(spend)
        if observations or (require_complete and not charged):
            return math.fsum(observations)
    except (_Hold, OSError, ValueError, KeyError, TypeError, AttributeError, OverflowError, RecursionError):
        return None
    return None


def _concrete_route(value: object) -> dict | None:
    if not isinstance(value, dict):
        return None
    route = {key: value.get(key) for key in ("backend", "model", "effort")}
    if not all(isinstance(item, str) and item.strip() for item in route.values()):
        return None
    return route if route["effort"] in model_routing.CONCRETE_EFFORTS else None


def _kind_route_configured(repo: Path, kind: str) -> bool:
    """Whether deployment routing constrains ``kind``; unreadable policy counts as yes."""
    try:
        return _configured_review_cycle(repo).get("routes", {}).get(kind) is not None
    except (ValueError, AttributeError):
        return True


def pass_state_route(state_dir: Path | None, pass_id: object) -> dict | None:
    """The engine pass's concrete route, read from its published pass state.

    ``run_offload_pass`` publishes ``routing_resolved`` (and the caller's
    ``routing_requested``) before it prepares the review-cycle reservation.
    ``routing_resolved`` is authoritative; ``routing_requested`` is read only
    when no resolution was published. Anything unprovable is ``None``, which
    binds the policy default and leaves ``enforce_route`` fail-closed.
    """
    if state_dir is None or not isinstance(pass_id, str) or not _PASS_ID.fullmatch(pass_id):
        return None
    raw = _bounded_regular_bytes(Path(state_dir) / f"offload-pass-{pass_id}.json", PASS_STATE_ROUTE_READ_LIMIT)
    if raw is None:
        return None
    try:
        data = json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, ValueError):
        return None
    if not isinstance(data, dict):
        return None
    resolved = data.get("routing_resolved")
    return _concrete_route(resolved if isinstance(resolved, dict) else data.get("routing_requested"))


# --- Threat-model base pin ---------------------------------------------------------
# Canon v0.31.1 [ARCH-13] Architecture hoisting (Just Enough Software Architecture, ch. 2):
# the one integration-tip resolver shared by dispatch, lane prompts and review.
# Canon v0.31.1 [OBS-09] Independent watcher the optimizer cannot tune (Thinking in
# Systems, ch. 6): the registry is read only from ``refs/heads/<integration>``, never
# from the candidate branch's working tree or commits.
THREAT_MODEL_REGISTRY_INVALID = "threat_model_registry_invalid"
THREAT_MODEL_TIP_UNRESOLVED = "threat_model_integration_tip_unresolved"
_REGULAR_BLOB_MODES = frozenset({"100644", "100755"})
_GLOB_CHARS = frozenset("*?[")
_COMMIT_SHA_RE = re.compile(r"[0-9a-f]{40}(?:[0-9a-f]{24})?")


def _threat_model_integration_branch(integration_branch: str | None, task_ref: str | None, lane_id: str | None,
                                     orchestrator_root: Path | None, repo: Path) -> str:
    """The integration branch whose tip carries the registry: the shared resolver ([ARCH-13], [REF-19])."""
    from .review_ratchet import _manifest_integration, resolve_manifest_integration

    if integration_branch:
        # An explicit branch passes the same ref-name validation as a manifest's.
        return _manifest_integration({"integration_branch": integration_branch})
    # No task lane identity resolves to the shared default as well.
    return resolve_manifest_integration(orchestrator_root or repo, task_ref, lane_id)


def _integration_tip(repo: Path, branch: str, *, exact_sha: str | None = None) -> str:
    """Resolve the integration tip; a pinned SHA must name itself exactly."""
    if exact_sha is not None:
        refs = [f"{exact_sha}^{{commit}}"] if _COMMIT_SHA_RE.fullmatch(exact_sha) else []
    else:
        refs = [f"refs/heads/{branch}^{{commit}}", f"{branch}^{{commit}}"]
    for ref in refs:
        probe = _subject_probe(repo, "rev-parse", "--verify", "--quiet", "--end-of-options", ref)
        sha = probe.stdout.strip() if probe.returncode == 0 else ""
        if _COMMIT_SHA_RE.fullmatch(sha) and (exact_sha is None or sha == exact_sha):
            return sha
    raise ValueError(THREAT_MODEL_TIP_UNRESOLVED)


def _tree_entries(repo: Path, tip: str, paths: Sequence[str]) -> dict[str, tuple[str, str, str]]:
    """``git ls-tree`` rows (mode, type, oid) for ``paths`` and the trees leading to them at ``tip``."""
    probe = _subject_probe(repo, "ls-tree", "-t", "-z", "--full-tree", tip, "--", *paths, text_mode=False)
    if probe.returncode:
        raise ValueError("threat_model_base_tree_unreadable")
    entries: dict[str, tuple[str, str, str]] = {}
    for record in probe.stdout.split(b"\0"):
        if not record:
            continue
        meta, _, name = record.partition(b"\t")
        fields = meta.decode("ascii", "replace").split(" ")
        if len(fields) != 3:
            raise ValueError("threat_model_base_tree_unreadable")
        entries[name.decode("utf-8", "surrogateescape")] = (fields[0], fields[1], fields[2])
    return entries


def _registry_entry_present(entries: dict[str, tuple[str, str, str]], rel_path: str) -> bool:
    """Mirror the working-tree loader: a symlinked ancestor counts as present (and unsafe)."""
    parts = rel_path.split("/")
    for index in range(1, len(parts) + 1):
        entry = entries.get("/".join(parts[:index]))
        if entry is None:
            return False
        if index == len(parts) or entry[0] == "120000":
            return True
        if entry[1] != "tree":
            return False
    return False


def resolve_threat_model_base(
    repo: Path,
    *,
    integration_branch: str | None = None,
    task_ref: str | None = None,
    lane_id: str | None = None,
    orchestrator_root: Path | None = None,
    integration_tip_sha: str | None = None,
) -> dict | None:
    """Load the threat-model registry committed at the integration tip.

    Returns ``None`` only when neither registry location exists at the tip.
    Dual, non-regular, oversized or invalid registries raise ``ValueError``
    (Canon v0.31.1 [SECD-05] Fail-safe defaults, Security Engineering).
    ``integration_tip_sha`` re-reads an already pinned tip instead of the branch.
    """
    from workbay_protocol.threat_model import (
        _FALLBACK_REGISTRY_PATH,
        _MAX_REGISTRY_BYTES,
        DEFAULT_THREAT_MODEL_REGISTRY_PATH,
        parse_threat_model_registry_bytes,
    )

    branch = _threat_model_integration_branch(integration_branch, task_ref, lane_id, orchestrator_root, repo)
    tip = _integration_tip(repo, branch, exact_sha=integration_tip_sha)
    candidates = (DEFAULT_THREAT_MODEL_REGISTRY_PATH, _FALLBACK_REGISTRY_PATH)
    probe_paths = sorted({"/".join(path.split("/")[:index])
                          for path in candidates for index in range(1, path.count("/") + 2)})
    entries = _tree_entries(repo, tip, probe_paths)
    present = [path for path in candidates if _registry_entry_present(entries, path)]
    if len(present) > 1:
        raise ValueError("threat_model_dual_registry_at_base")
    if not present:
        return None
    rel_path = present[0]
    entry = entries.get(rel_path)
    if entry is None or entry[0] not in _REGULAR_BLOB_MODES or entry[1] != "blob":
        raise ValueError("threat_model_base_registry_unsafe")
    oid = entry[2]
    # Canon v0.31.1 [RES-05] Unbounded result set (Release It!, ch. 4): size before bytes.
    size = _subject_probe(repo, "cat-file", "-s", oid)
    if size.returncode or not size.stdout.strip().isdigit():
        raise ValueError("threat_model_base_registry_unreadable")
    if int(size.stdout.strip()) > _MAX_REGISTRY_BYTES:
        raise ValueError("threat_model_base_registry_oversized")
    blob = _subject_probe(repo, "cat-file", "blob", oid, text_mode=False)
    if blob.returncode or len(blob.stdout) > _MAX_REGISTRY_BYTES:
        raise ValueError("threat_model_base_registry_unreadable")
    try:
        registry, registry_sha256 = parse_threat_model_registry_bytes(blob.stdout)
    except ValueError as exc:  # pydantic ValidationError and JSON/UTF-8 errors are ValueErrors
        raise ValueError("threat_model_base_registry_invalid") from exc
    return {"registry_path": rel_path, "integration_tip_sha": tip, "registry_sha256": registry_sha256,
            "registry": registry}


def _tracked_paths_at(repo: Path, tip: str) -> tuple[str, ...]:
    probe = _subject_probe(repo, "ls-tree", "-r", "-z", "--full-tree", "--name-only", tip, text_mode=False)
    if probe.returncode:
        raise ValueError("threat_model_base_tree_unreadable")
    return tuple(name.decode("utf-8", "surrogateescape") for name in probe.stdout.split(b"\0") if name)


def expand_paths_at_base(repo: Path, integration_tip_sha: str, paths: Iterable[str]) -> tuple[str, ...]:
    """Expand declared globs and owned directories against the tip's tracked files.

    Concrete repo-relative paths are kept verbatim (a new file need not exist at
    the tip); invalid entries are dropped. The result is sorted and unique.
    """
    from workbay_protocol.validation_contract import _matches, _repo_relative_posix

    declared = [path.strip() for path in paths if isinstance(path, str) and path.strip()]
    if not declared:
        return ()
    tracked = _tracked_paths_at(repo, integration_tip_sha)
    expanded: set[str] = set()
    for item in declared:
        if _GLOB_CHARS & set(item):
            pattern = item.strip("/")
            expanded.update(path for path in tracked if _matches(tuple(path.split("/")), pattern))
            continue
        try:
            literal = _repo_relative_posix(item.rstrip("/"))
        except ValueError:
            continue
        expanded.add(literal)
        prefix = literal + "/"
        expanded.update(path for path in tracked if path.startswith(prefix))
    return _valid_repo_paths(expanded)


def _valid_repo_paths(paths: Iterable[str]) -> tuple[str, ...]:
    from workbay_protocol.validation_contract import _repo_relative_posix

    valid: set[str] = set()
    for path in paths:
        try:
            valid.add(_repo_relative_posix(path))
        except ValueError:
            continue
    return tuple(sorted(valid))


def diff_paths_from_base(repo: Path, integration_tip_sha: str, head_sha: str | None) -> tuple[str, ...]:
    """Paths changed between the integration tip and ``head_sha`` (none when equal)."""
    if not head_sha or head_sha == integration_tip_sha:
        return ()
    probe = _subject_probe(repo, "diff", "--name-only", "--no-renames", "-z",
                           f"{integration_tip_sha}..{head_sha}", "--", text_mode=False)
    if probe.returncode:
        raise ValueError("threat_model_candidate_diff_unavailable")
    return tuple(name.decode("utf-8", "surrogateescape") for name in probe.stdout.split(b"\0") if name)


def build_base_threat_model_pin(
    repo: Path,
    *,
    paths: Iterable[str],
    integration_branch: str | None = None,
    task_ref: str | None = None,
    lane_id: str | None = None,
    orchestrator_root: Path | None = None,
    head_sha: str | None = None,
) -> dict | None:
    """The JSON-serializable ``threat_model_pin`` for ``paths`` (plus the tip..head diff)."""
    from workbay_protocol.threat_model import resolve_surfaces_for_paths

    base = resolve_threat_model_base(repo, integration_branch=integration_branch, task_ref=task_ref,
                                     lane_id=lane_id, orchestrator_root=orchestrator_root)
    if base is None:
        return None
    tip = base["integration_tip_sha"]
    candidate = {*expand_paths_at_base(repo, tip, paths),
                 *_valid_repo_paths(diff_paths_from_base(repo, tip, head_sha))}
    scope = resolve_surfaces_for_paths(base["registry"], candidate, registry_path=base["registry_path"],
                                       registry_sha256=base["registry_sha256"])
    return {"registry_path": base["registry_path"], "integration_tip_sha": tip,
            "registry_sha256": base["registry_sha256"], "matched_surface_ids": list(scope.surface_ids)}


def _declared_lane_paths(lane: object) -> list[str]:
    if not isinstance(lane, dict):
        return []
    return [path for key in ("owned_paths", "target_paths") if isinstance(lane.get(key), list)
            for path in lane[key] if isinstance(path, str)]


def _dispatch_threat_model_pin(repo: Path, *, kind: str, head_sha: str | None, registered,
                               managed_identity: dict | None, orchestrator_root: Path | None,
                               changed_paths: Sequence[str] | None) -> dict | None:
    """Bind the base pin before any reservation; invalid base registries refuse.

    Canon v0.31.1 [SECD-05] Fail-safe defaults (Security Engineering): a corrupt,
    dual, non-regular or oversized registry at the integration tip raises
    ``threat_model_registry_invalid`` so no ledger row is ever reserved. A missing
    integration branch has no base registry to honour and binds no pin.
    """
    from .review_ratchet import _manifest_lane

    task_ref = lane_id = None
    root = orchestrator_root
    if registered is not None:
        config, lane = registered
        task_ref, lane_id, root = lane.get("task_ref"), lane.get("lane_id"), config.workspace_root
    elif isinstance(managed_identity, dict):
        task_ref, lane_id = managed_identity.get("task_ref"), managed_identity.get("lane_id")
    paths = [path for path in (changed_paths or ()) if isinstance(path, str)]
    if kind != "gate" and isinstance(task_ref, str) and isinstance(lane_id, str):
        located = _manifest_lane(root or repo, task_ref, lane_id)
        paths.extend(_declared_lane_paths(located[1] if located else None))
        if registered is not None:
            paths.extend(_declared_lane_paths(registered[1]))
    try:
        return build_base_threat_model_pin(
            repo, paths=paths, task_ref=task_ref if isinstance(task_ref, str) else None,
            lane_id=lane_id if isinstance(lane_id, str) else None, orchestrator_root=root, head_sha=head_sha)
    except ValueError as exc:
        if str(exc) == THREAT_MODEL_TIP_UNRESOLVED:
            return None
        if str(exc) == SUBJECT_PROBE_TIMEOUT:
            raise
        raise ValueError(THREAT_MODEL_REGISTRY_INVALID) from exc


def _threat_model_refusal(exc: ValueError, identity: dict) -> dict:
    cause = exc.__cause__
    detail = {"cause": str(cause)[:_DETAIL_LIMIT]} if cause is not None else None
    return {"decision": asdict(LedgerDecision("ledger_hold", str(exc), detail)), "identity": identity}


def prepare(
    repo: Path,
    *,
    dispatch_id: str,
    subject_branch: str | None,
    kind: str,
    canon_proposal_path: str | None = None,
    settlement_owner: str = "shell",
    managed_identity: dict | None = None,
    state_dir: Path | None = None,
    orchestrator_root: Path | None = None,
    validation_controller: ValidationReviewController | None = None,
    auto_discover_validation: bool = False,
    validation_operation_id: str | None = None,
    changed_paths: Sequence[str] | None = None,
    cycle_start_sha: str | None = None,
    requested_route: dict | None = None,
) -> dict:
    """Resolve the worktree identity before issuing a round.

    Discovery for a review uses the operation issued before candidate execution.
    ``requested_route`` is this turn's concrete (backend, model, effort); an
    elastic or floor kind binds it immutably on the new row (v1 ignores it).
    An engine caller that names none has it read from its own pass state.
    Slug-effort backends (Cursor) bind the published slug and its encoded
    effort; an unprovable slug refuses before any receipt is created.
    """
    if requested_route is None and managed_identity is not None:
        requested_route = pass_state_route(state_dir, managed_identity.get("pass_id"))
    if _concrete_route(requested_route) is not None and set(requested_route) == {"backend", "model", "effort"}:
        try:
            requested_route = canonical_route(requested_route)
        except ValueError as exc:
            if not _kind_route_configured(repo, kind):
                # Unconfigured kinds bind no route; the request is not consumed.
                requested_route = None
            else:
                return {
                    "decision": asdict(LedgerDecision("ledger_hold", str(exc), {"requested_route": requested_route})),
                    "identity": dict(dispatch_id=dispatch_id, subject_branch=subject_branch, kind=kind),
                }
    if auto_discover_validation and validation_controller is None:
        refusal = None
        try:
            validation_controller = resolve_validation_controller_for_dispatch(repo, state_dir=state_dir)
        except (OSError, ValueError, RuntimeError, subprocess.SubprocessError):
            # Canon v0.27.1 [SECD-05], Fail-safe defaults (Security Engineering).
            refusal = "validation_configuration_unavailable"
        else:
            if kind == "gate" and validation_controller is None and validation_operation_id is not None:
                # An issued operation keeps validation mandatory if the manifest is removed.
                refusal = "validation_manifest_missing"
        if refusal is not None:
            return _validation_dispatch_hold(
                _validation_gate_refusal(refusal, validation_operation_id),
                dispatch_id=dispatch_id,
                subject_branch=subject_branch,
                kind=kind,
            )

    source = scope = registered = None
    close_releases = []
    try:
        if managed_identity is not None or kind in {"implement", "gate"}:
            branch_ref = _subject_probe(repo, "symbolic-ref", "--quiet", "--short", "HEAD")
            if branch_ref.returncode:
                raise ValueError("review_cycle_source_branch_unproven")
            branch = branch_ref.stdout.strip()
            source = dict(branch=branch, head_sha=_git(repo, "rev-parse", "HEAD"))
        if kind in {"implement", "gate"}:
            registered = _issuing_lane(repo, branch)
            with at_review_source(repo, source["head_sha"]):
                expected, _ = _dispatch_subject(repo, branch, registered=registered,
                                                dispatch_id=dispatch_id, managed_identity=managed_identity,
                                                state_dir=state_dir, orchestrator_root=orchestrator_root,
                                                close_releases=close_releases)
            if subject_branch != expected and not (subject_branch is None and state_dir and managed_identity):
                raise ValueError("review_cycle_canonical_subject_mismatch")
            subject_branch = expected
        if kind == "gate":
            scope = source_review_scope(repo, source, subject_branch, registered=registered)
        if managed_identity is not None:
            source["head_tree"] = _git(repo, "rev-parse", source["head_sha"] + "^{tree}")
    except (OSError, ValueError, KeyError, TypeError, sqlite3.Error, subprocess.SubprocessError) as exc:
        return {
            **_dispatch_refusal(repo, exc, kind),
            "identity": dict(dispatch_id=dispatch_id, subject_branch=subject_branch, kind=kind),
        }
    # Pin the integration-tip threat model before validation or reservation can
    # leave any durable effect; a refused base registry strands no ledger row.
    try:
        head_sha = source["head_sha"] if source is not None else None
        if head_sha is None:
            # Bare analysis has no managed source; its candidate is the checkout HEAD.
            head = _subject_probe(repo, "rev-parse", "--verify", "--quiet", "HEAD^{commit}")
            head_sha = head.stdout.strip() if head.returncode == 0 else None
        threat_model_pin = _dispatch_threat_model_pin(
            repo, kind=kind, head_sha=head_sha, registered=registered, managed_identity=managed_identity,
            orchestrator_root=orchestrator_root, changed_paths=changed_paths)
    except (OSError, ValueError, KeyError, TypeError, subprocess.SubprocessError) as exc:
        identity = dict(dispatch_id=dispatch_id, subject_branch=subject_branch, kind=kind)
        if isinstance(exc, ValueError) and str(exc) == THREAT_MODEL_REGISTRY_INVALID:
            return _threat_model_refusal(exc, identity)
        return {**_dispatch_refusal(repo, exc, kind), "identity": identity}
    validation = None
    if kind == "gate" and validation_controller is not None:
        assert source is not None
        validation = (
            dispatch_with_validation_gate(
                controller=validation_controller,
                commit_sha=source["head_sha"],
                operation_id=validation_operation_id,
                changed_paths=changed_paths,
                cycle_start_sha=cycle_start_sha,
                dispatch_id=dispatch_id,
            )
            if validation_operation_id
            else _validation_gate_refusal("validation_operation_id_required", None)
        )
        if not validation["validation_gate_passed"]:
            return _validation_dispatch_hold(
                validation, dispatch_id=dispatch_id, subject_branch=subject_branch, kind=kind
            )
    receipt = _reserve_resolved(
        repo,
        dispatch_id=dispatch_id,
        subject_branch=subject_branch,
        kind=kind,
        canon_proposal_path=canon_proposal_path,
        settlement_owner=settlement_owner,
        managed_identity=managed_identity,
        managed_source=source,
        scope=scope,
        registered=registered,
        close_releases=close_releases,
        requested_route=requested_route,
        threat_model_pin=threat_model_pin,
    )
    if validation is not None and receipt["decision"]["status"] == "reserved":
        receipt.update(validation)
    return receipt


def _reserve_resolved(repo: Path, *, dispatch_id: str, subject_branch: str, kind: str,
                      canon_proposal_path: str | None, settlement_owner: str, scope: dict | None,
                      managed_identity: dict | None = None, managed_source: dict | None = None, registered=None,
                      close_releases: list | None = None, requested_route: dict | None = None,
                      threat_model_pin: dict | None = None) -> dict:
    identity = dict(dispatch_id=dispatch_id, subject_branch=subject_branch, kind=kind)
    request = dict(operation="reserve", **identity, canon_proposal_path=canon_proposal_path)
    if requested_route is not None:
        request["requested_route"] = requested_route
    path = _receipt_path(repo, dispatch_id)
    # Lock order: dispatch.lock -> close locks -> ledger.
    with path.with_suffix(".lock").open("a+b") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        # A retained receipt already owns this id, even if its ledger row is
        # missing. Refuse before reserve can create a row we cannot publish.
        if os.path.lexists(path):
            return {
                "decision": asdict(LedgerDecision("ledger_hold", "dispatch_already_reserved")),
                "identity": identity,
            }
        def reserve_once() -> LedgerDecision:
            if not close_releases:
                return dispatch(request, repo=repo)
            from .lane_close_release import close_admission_verifier

            try:
                with close_admission_verifier(repo, close_releases) as verify:
                    return dispatch(request, repo=repo, _verify_close=verify)
            except _Hold as exc:
                return LedgerDecision("ledger_hold", str(exc))

        from .review_ratchet import reservation_history

        with reservation_history(subject_branch):
            decision = _retry_busy(reserve_once)
        if decision.status == "ledger_hold" and decision.reason == "ledger_busy":
            decision = _retry_decision("ledger_busy")
        receipt = {"decision": asdict(decision), "identity": identity}
        if decision.status != "reserved":
            return receipt
        if decision.reason == "replay":
            row = decision.row
            recoverable = (
                isinstance(row, dict)
                and row.get("decision") == "reserved"
                and row.get("outcome_class") == "pending"
                and row.get("completion") is None
                and row.get("dispatch_id") == dispatch_id
                and row.get("subject_branch") == subject_branch
                and row.get("kind") == kind
            )
            if not recoverable:
                receipt["decision"] = asdict(
                    LedgerDecision("ledger_hold", "dispatch_already_reserved", decision.row)
                )
                return receipt
            receipt["recovered_missing_receipt"] = True
        receipt.update(token=secrets.token_hex(24), state="prepared", settlement_owner=settlement_owner)
        if registered is not None:
            # The row used to admit this dispatch is the issuer, even if it
            # could not supply scope proof. Transfer never replaces this stamp.
            receipt["source_issuer"] = _issuer_binding(registered)
        if managed_identity is not None:
            # Host-owned identity frozen before the adapter is entered. Neither
            # worker output nor a later HEAD may supply this binding.
            receipt["managed_identity"] = dict(managed_identity)
            # Keep this request snapshot separate from shell-produced source_*
            # lineage: merely preparing a pre-model refusal is not a source call.
            receipt["managed_source"] = managed_source
        if scope is not None:
            receipt["source_review_scope"] = scope
        if threat_model_pin is not None:
            # Bound before reservation from the integration tip; a token transfer
            # carries this exact pin forward and never recomputes it (DATA-14).
            receipt["threat_model_pin"] = dict(threat_model_pin)
        _save(path, receipt)
    return receipt


def _model_or_unknown_evidence(record: object) -> str | None:
    """Name the model-start or execution fact in a pre-model record, else None.

    The one negative-evidence predicate shared by the receiver, settlement's
    reader and host reconciliation. ``model_process_started``/``model_started``
    must be absent or exactly ``False``; a ``dispatch_receipt`` carrying any
    execution or unknown fact dominates every refusal marker (SECD-05).
    """
    if not isinstance(record, dict):
        return "record"
    for key in ("model_process_started", "model_started"):
        if key in record and record[key] is not False:
            return key
    if "dispatch_receipt" in record:
        executed = record["dispatch_receipt"]
        if not isinstance(executed, dict) or _EXECUTION_FACTS & set(executed):
            return "dispatch_receipt"
    return None


def _adapter_refusal_reason(receipt: dict, raw: dict) -> str | None:
    """Validate constructor evidence, never prose, a timeout or a false marker.

    The receiver strips adapter_refusal from model output (including nested
    raw_payload). Only the trusted adapter's failed capability constructor can
    supply this conjunction. The protected host request supplies identity.
    Any model-start or execution fact refuses the proof outright.
    Canon 0.26.2 SECD-03 (Security Engineering): check on every consumption.
    """
    try:
        if _model_or_unknown_evidence(raw) is not None:
            return None
        refusal = raw["pre_dispatch_refusal"]
        reason = refusal["reason"]
        source = raw["selected_source"]
        if (receipt["state"] != "prepared" or receipt["settlement_owner"] != "engine"
                or not isinstance(reason, str) or not reason or refusal["outcome"] != "dispatch_refused"
                or raw.get("typed_outcome") is not True or raw.get("adapter_refusal") is not True
                or raw.get("retryable") is not False
                or raw.get("refusal_cause") != "policy_or_classifier_refusal"
                or raw.get("failure_reason") != reason
                or raw.get("attestation") != {"status": "failed", "reason": reason}
                or raw.get("review_cycle") != receipt["decision"]
                or raw.get("consumed_source") is not None
                or raw.get("uncommitted_remainder_present") is not False
                or any(key in raw for key in ("handoff_action", "findings", "source_provenance", "job_id"))
                or (source["branch"], source["head_sha"], source["head_tree"]) != (
                    receipt["managed_source"]["branch"], receipt["managed_source"]["head_sha"],
                    receipt["managed_source"]["head_tree"])
                or source["transport_source"] != "worktree"
                or Path(source["transport_path"]).resolve() != (
                    Path(receipt["managed_identity"]["worktree_path"]) / "scripts/remote_agent.sh").resolve()
                or re.fullmatch(r"[0-9a-f]{64}", source["transport_digest"]) is None):
            return None
        return reason
    except (KeyError, TypeError, AttributeError):
        return None


def _record_adapter_refusal(repo: Path, result_path: Path, managed_identity: dict) -> None:
    """Trusted receiver write-ahead observation, before handoff normalization.

    Not a public protocol operation. An ACTIVE_DISPATCH token, frozen task/lane/
    pass/source binding and actual constructor evidence are all required. Keep
    the evidence in Git-common-dir authority, outside the remote worker tree.
    No existing completion or observation may be replaced.
    """
    active = ACTIVE_DISPATCH.get()
    if active is None or active.get("managed_identity") != managed_identity:
        return
    encoded = result_path.read_bytes()
    result = json.loads(encoded)
    raw = result.get("raw_payload")
    if not isinstance(raw, dict) or _adapter_refusal_reason(active, raw) is None:
        return
    if _git(repo, "rev-parse", "HEAD") != active["managed_source"]["head_sha"]:
        return
    # Actual judgment artifacts dominate the constructor marker. Unreadable
    # evidence raises, rather than being reinterpreted as an empty result.
    model_result = Path(raw["result_path"])
    if model_result.is_file() and model_result.stat().st_size:
        return
    if result.get("merge_ready") or result.get("changed_files") or result.get("findings"):
        return
    path = _receipt_path(repo, active["identity"]["dispatch_id"])
    with path.with_suffix(".lock").open("a+b") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        receipt = json.loads(path.read_bytes())
        prior = receipt.get("adapter_pre_dispatch_refusal")
        base = {key: value for key, value in receipt.items() if key != "adapter_pre_dispatch_refusal"}
        expected = {key: value for key, value in active.items() if key != "adapter_pre_dispatch_refusal"}
        if base != expected:
            raise ValueError("adapter_refusal_dispatch_changed")
        evidence = dict(schema="workbay/adapter-pre-dispatch-refusal@1",
                        managed_identity=managed_identity, envelope_path=str(result_path),
                        envelope_sha256=hashlib.sha256(encoded).hexdigest(), envelope_json=encoded.decode())
        if prior is not None:
            if prior != evidence:
                raise ValueError("adapter_refusal_observation_changed")
            return
        receipt["adapter_pre_dispatch_refusal"] = evidence
        _save(path, receipt)


def _pre_model_source_journal(receipt: dict, provenance: dict) -> bool:
    """A production journal may accompany refusal, never grant N coverage.

    Require the host's retained admission context and the exact unchanged
    prepare/exit7 interval. Any publication, new ref/commit, unknown artifact,
    coverage claim or context mismatch keeps the original source charge.
    """
    def digest(value):
        return hashlib.sha256(json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()).hexdigest()
    try:
        journal = provenance["source_journal"]
        context = receipt["native_production_context"]
        keys = {"schema_version", "producer_version", "recorder", "coverage", "reason", "state",
                "binding", "admission_id", "mapping", "start", "end", "entries"}
        if (set(journal) != keys or type(journal["schema_version"]) is not int or journal["schema_version"] != 1
                or journal["producer_version"] != "1" or journal["recorder"] != "worker_writable"
                or journal["coverage"] != "unavailable" or journal["reason"] != "route_not_n_capable"
                or journal["state"] != "settled" or journal["binding"] != context["binding"]
                or journal["admission_id"] != context["admission_id"]):
            return False
        mapping = {k: provenance[k] for k in ("remote_source_commit", "remote_source_tree", "sandbox_base_commit", "sandbox_base_tree")}
        mapping.update({k:context[k] for k in ("host_admission_base", "host_admission_tree")})
        store_id = "remote-source:" + provenance["dispatch_nonce"] + ":" + provenance["sandbox_base_commit"]
        previous = dict(store_id=store_id, sequence=0, digest=digest(mapping))
        if (journal["mapping"] != mapping or journal["start"] != previous
                or not isinstance(journal["entries"], list) or len(journal["entries"]) != 2):
            return False
        initial = None
        for index, row in enumerate(journal["entries"]):
            fields = {"sequence", "previous_digest", "kind", "refs", "digest"}
            if index:
                fields |= {"commits", "exit_code", "ref_updates", "artifacts"}
            if (set(row) != fields or type(row["sequence"]) is not int or row["sequence"] != index + 1
                    or row["previous_digest"] != previous["digest"]
                    or row["digest"] != digest({k:v for k,v in row.items() if k != "digest"})
                    or row["kind"] != ("source_prepare" if index == 0 else "source_settle")
                    or not isinstance(row["refs"], dict) or not row["refs"]
                    or row["refs"].get("HEAD") != provenance["sandbox_base_commit"]
                    or any(value != provenance["sandbox_base_commit"] for value in row["refs"].values())):
                return False
            if index == 0:
                initial = row["refs"]
            elif (row["refs"] != initial or type(row["exit_code"]) is not int or row["exit_code"] != 7
                    or row["ref_updates"] != [dict(ref=ref, old_oid=initial[ref], new_oid=initial[ref]) for ref in sorted(initial)]
                    or not isinstance(row["commits"], list) or len(row["commits"]) != 1
                    or set(row["commits"][0]) != {"oid", "sha256"}
                    or row["commits"][0]["oid"] != provenance["sandbox_base_commit"]
                    or re.fullmatch(r"[0-9a-f]{64}", row["commits"][0]["sha256"]) is None):
                return False
            if index:
                if (not isinstance(row["artifacts"], list)
                        or len({item["path"] for item in row["artifacts"]}) != len(row["artifacts"])):
                    return False
                for artifact in row["artifacts"]:
                    name = artifact["path"]
                    if (set(artifact) != {"path", "sha256", "size_bytes"}
                            or type(artifact["size_bytes"]) is not int or artifact["size_bytes"] < 0
                            or re.fullmatch(r"[0-9a-f]{64}", artifact["sha256"]) is None
                            or not (re.fullmatch(r"native-preflight-[A-Za-z0-9_-]+\.(stdout|stderr)", name)
                                    or name == ".workbay-model-process-boundary.py"
                                    or (name == ".agent-stream.jsonl" and artifact["size_bytes"] == 0))):
                        return False
            previous = dict(store_id=store_id, sequence=row["sequence"], digest=row["digest"])
        return journal["end"] == previous
    except (KeyError, ValueError, TypeError, AttributeError, IndexError):
        return False


def read_execution_effect(path: Path) -> dict | None:
    import stat
    try:
        fd = os.open(path, os.O_RDONLY|os.O_NOFOLLOW|os.O_NONBLOCK)
        with os.fdopen(fd,"rb") as stream:
            st = os.fstat(stream.fileno())
            if not stat.S_ISREG(st.st_mode) or st.st_size > 65536:
                return None
            result = json.load(stream)
        return result if isinstance(result,dict) else None
    except (OSError,ValueError):
        return None


def execution_refusal_reason(receipt: dict, provenance: object, rc: object, *, effect: object = None) -> str | None:
    """Consume only native producer bytes joined to the protected host request.

    Digests are integrity, not authentication against same-UID writers. This
    internal consumer is never called on a model result or public JSON claim.
    Artifact/usage absence is checked by the transport caller, not inferred
    from exit 7. Unknown or contradictory effects keep the original charge.
    """
    from .execution_preflight import SCHEMA, _digest, refusal_effect, refusal_marker
    try:
        if (str(rc) != "7" or receipt["state"] != "transport_started" or not isinstance(provenance, dict)
                or (receipt.get("executed_route") or {}).get("backend") != "codex-remote"):
            return None
        fields = {"schema_version", "dispatch_nonce", "requested_branch", "requested_ref", "agent_spec_head_sha",
                  "dispatch_ref", "remote_source_commit", "remote_source_tree", "sandbox_base_commit",
                  "sandbox_base_tree", "history_stripped", "execution_preflight", "execution_preflight_refusal"}
        if "source_journal" in provenance:
            if not _pre_model_source_journal(receipt, provenance):
                return None
            fields.add("source_journal")
        elif receipt.get("native_production_context") is not None:
            return None
        if set(provenance) != fields or type(provenance["schema_version"]) is not int or provenance["schema_version"] != 1:
            return None
        if (provenance["history_stripped"] is not True
                or provenance["requested_branch"] != receipt["source_branch"]
                or provenance["requested_ref"] != "refs/heads/" + receipt["source_branch"]
                or any(provenance[k] != receipt["source_head"] for k in ("agent_spec_head_sha", "remote_source_commit"))
                or any(provenance[k] != receipt["source_tree"] for k in ("remote_source_tree", "sandbox_base_tree"))
                or any(provenance[k] != receipt["native_dispatch"][k] for k in ("dispatch_nonce", "dispatch_ref"))
                or re.fullmatch(r"[0-9]+-[0-9a-f]{16}", provenance["dispatch_nonce"]) is None
                or not provenance["dispatch_ref"].endswith("-" + provenance["dispatch_nonce"])
                or re.fullmatch(r"[0-9a-f]{40}|[0-9a-f]{64}", provenance["sandbox_base_commit"]) is None):
            return None
        proof = provenance["execution_preflight"]
        if effect != refusal_effect(proof):
            return None
        marker = provenance["execution_preflight_refusal"]
        if (not isinstance(marker, dict) or type(marker.get("exit_code")) is not int
                or marker.get("model_boundary_reached") is not False):
            return None
        reasons = {"tmpdir_missing", "tmpdir_not_absolute", "cwd_mismatch", "git_root_unavailable",
                   "runtime_schema_unsupported", "companion_missing", "runtime_origin_mismatch",
                   "source_identity_unavailable", "source_identity_changed", "executable_missing",
                   "executable_version_mismatch", "capacity_disk_low", "host_write_denied",
                   "sandbox_policy_unavailable", "sandbox_policy_ambiguous", "sandbox_config_unmirrored",
                   "sandbox_backend_unsupported", "sandbox_probe_failed", "sandbox_probe_malformed",
                   "sandbox_outside_control_unavailable", "sandbox_outside_write_allowed", "sandbox_roots_overbroad",
                   "execution_context_changed", "execution_owner_unavailable", "stale_capability_receipt",
                   "receipt_integrity_mismatch", "capability_incomplete", "probe_exception", "deadline_expired", "probe_output_overflow",
                   "descendant_cleanup_unknown", "descendant_supervision_unavailable", "runtime_handshake_failed"}
        if (proof["schema"] != SCHEMA or proof["status"] not in {"UNKNOWN", "FAIL"}
                or proof["reason"] not in reasons or type(proof["retryable"]) is not bool
                or proof["cache_reused"] is not False
                or proof.get("evidence_digest") != _digest({k:v for k,v in proof.items() if k != "evidence_digest"})
                or provenance["execution_preflight_refusal"] != refusal_marker(proof)):
            return None
        stamps = [proof[k] for k in ("started_at", "finished_at", "expires_at", "deadline_seconds")]
        if (not all(type(v) in (int, float) and math.isfinite(v) for v in stamps)
                or not 0 < proof["deadline_seconds"] <= 60
                or not proof["started_at"] <= proof["finished_at"]
                or not proof["started_at"] < proof["expires_at"] <= proof["started_at"] + 60):
            return None
        binding = proof["binding"]
        if binding["source"] != {k:provenance[k] for k in (
                "dispatch_nonce", "requested_branch", "agent_spec_head_sha", "remote_source_commit",
                "remote_source_tree", "sandbox_base_commit", "sandbox_base_tree")}:
            return None
        if proof.get("source") and proof["source"] != {"commit": provenance["sandbox_base_commit"], "tree": provenance["sandbox_base_tree"]}:
            return None
        route = binding.get("routing_effective")
        expected = receipt.get("executed_route")
        if expected and (not isinstance(route, dict) or any(route.get(k) != v for k,v in expected.items())):
            return None
        return proof["reason"]
    except (KeyError, TypeError, ValueError, AttributeError):
        return None


def _native_pre_model_proof(
    receipt: dict, phase: str, detail: str | None = None, constructor: dict | None = None,
    execution: dict | None = None,
) -> dict:
    """The exact proof a host-native pre-model exit binds to its reservation.

    Shell and route constructors carry their own typed refusal detail. The
    route constructor also binds its requested and rejected routes and source.
    """
    proof = dict(schema=NATIVE_PRE_MODEL_SCHEMA, phase=phase, reason=_NATIVE_PRE_MODEL_REASONS[phase],
                 model_boundary_reached=False, identity=receipt["identity"], reservation=receipt["decision"],
                 managed_identity=(receipt.get("managed_identity") if (phase in {"shell_transfer_unconsumed", "execution_preflight"}
                                   and receipt["settlement_owner"] in {"adapter", "shell"})
                                   else receipt["managed_identity"]),
                 token_sha256=hashlib.sha256(receipt["token"].encode()).hexdigest())
    if phase == "execution_preflight":
        if (not isinstance(execution, dict) or set(execution) != {"provenance", "rc", "effect"}
                or execution_refusal_reason(receipt, execution["provenance"], execution["rc"], effect=execution["effect"]) is None):
            raise ValueError("native_execution_refusal_invalid")
        proof["execution"] = execution
    elif execution is not None:
        raise ValueError("native_execution_refusal_invalid")
    if phase in _DETAIL_PHASES:
        if not isinstance(detail, str) or not detail or len(detail) > _DETAIL_LIMIT:
            raise ValueError("native_pre_model_refusal_detail_invalid")
        proof["detail"] = detail
    elif detail is not None:
        raise ValueError("native_pre_model_refusal_detail_invalid")
    if phase == "constructor_route":
        # This phase is emitted only at the adapter's two route constructors,
        # before any runner call. Reproduce the exact rejected route check;
        # generic needs_guidance, a false marker or zero usage is no proof.
        if not isinstance(constructor, dict) or set(constructor) != {"requested_route", "rejected_route"}:
            raise ValueError("native_constructor_route_invalid")
        for route in constructor.values():
            if (
                not isinstance(route, dict)
                or set(route) != {"backend", "model", "effort"}
                or not all(isinstance(value, str) and value for value in route.values())
            ):
                raise ValueError("native_constructor_route_invalid")
        rejected = constructor["rejected_route"]
        try:
            enforce_route(
                dict(
                    backend_id=rejected["backend"], argv=["--model", rejected["model"], "--effort", rejected["effort"]]
                ),
                receipt["decision"]["row"],
            )
        except ValueError as exc:
            if str(exc) != detail or detail not in {
                "review_cycle_required_route_mismatch",
                "review_cycle_required_backend_mismatch",
            }:
                raise ValueError("native_constructor_route_invalid") from exc
        else:
            raise ValueError("native_constructor_route_not_refused")
        proof.update(constructor=constructor, managed_source=receipt["managed_source"])
    elif constructor is not None:
        raise ValueError("native_constructor_route_invalid")
    return proof


def shell_transfer_unconsumed(receipt: dict, active: dict) -> bool:
    """Positive host evidence after shell exit, checked under the receipt lock.

    Only shell_reserve consumes this transfer, before any transport probe.
    Neither an exit code nor a missing/unreadable/contended receipt qualifies.
    An existing proof is handled by the shared reader, never replaced here.
    """
    return (
        receipt == active
        and receipt.get("state") == "prepared"
        and receipt.get("settlement_owner") in {"engine", "adapter"}
        and isinstance(receipt.get("token"), str)
        and bool(receipt["token"])
        and receipt.get("token") == active.get("token")
        and receipt.get("decision", {}).get("status") == "reserved"
        and not any(key.startswith("source_") for key in receipt)
        and not set(receipt) & {
            "executed_route", "native_pre_model_refusal", "adapter_pre_dispatch_refusal",
            "native_dispatch", "native_completion", "completion",
        }
        and not _EXECUTION_FACTS & set(receipt)
        and _model_or_unknown_evidence(receipt) is None
    )


def _native_pre_model_reason(receipt: dict, proof: object) -> str | None:
    """Validate a positive native pre-model proof against its own receipt.

    Existing pre-transfer phases require a still-prepared reservation without
    transport/completion facts. The execution-preflight phase instead requires
    the native request/source-bound effect after transport and before model
    execution. Every proof binds its own original reservation and token.
    """
    try:
        phase = proof["phase"]
        if phase == "execution_preflight":
            if (proof != _native_pre_model_proof(receipt, phase, execution=proof.get("execution"))
                    or receipt["settlement_owner"] not in {"engine", "adapter", "shell"}
                    or receipt["decision"]["status"] != "reserved"
                    or _model_or_unknown_evidence(receipt) is not None
                    or "adapter_pre_dispatch_refusal" in receipt):
                return None
            completion = receipt.get("native_completion")
            if completion is not None and completion != {"rc": "7", "outcome": "dispatch_refused"}:
                return None
            return proof["reason"]
        if (
            phase not in _NATIVE_PRE_MODEL_REASONS
            or proof != _native_pre_model_proof(receipt, phase, proof.get("detail"), proof.get("constructor"))
            or receipt["state"] != "prepared"
            or (receipt["settlement_owner"] != "engine" and not (
                phase == "shell_transfer_unconsumed" and receipt["settlement_owner"] == "adapter"))
            or (phase == "shell_transfer_unconsumed" and not shell_transfer_unconsumed(
                {key: value for key, value in receipt.items() if key != "native_pre_model_refusal"},
                {key: value for key, value in receipt.items() if key != "native_pre_model_refusal"},
            ))
            or receipt["decision"]["status"] != "reserved"
            or any(
                key in receipt
                for key in (
                    "adapter_pre_dispatch_refusal",
                    "source_branch",
                    "source_head",
                    "source_tree",
                    "executed_route",
                    "native_dispatch",
                    "native_completion",
                )
            )
            or _EXECUTION_FACTS & set(receipt)
            or _model_or_unknown_evidence(receipt) is not None
        ):
            return None
        return proof["reason"]
    except (KeyError, TypeError, AttributeError, ValueError):
        return None


REVIEW_HISTORY = "review"
NONREVIEW_HISTORY = "nonreview"


class ReviewHistoryReader:
    """One read operation's authenticated legacy lineage, never durable authority.

    Authenticate the whole subject once so duplicate/contradictory producers
    still hold. Recheck the selected producer's bytes on each use. This avoids
    a lifetime-state rescan for every pass in load_context, without a global
    cache that could outlive the original evidence (Canon v0.26.2 SECD-03,
    Check every access at the reference monitor, Security Engineering;
    DATA-14, No dual writes, Designing Data-Intensive Applications, ch. 11).
    """

    def __init__(self, repo: Path, state_dir: Path):
        self.repo = repo
        self.state_dir = state_dir
        self._legacy_sources: dict[str, list[dict]] = {}
        self._legacy_refusals: dict[str, ValueError] = {}

    def classify(self, record: dict, *, source: str) -> str:
        return _review_history_type(self.repo, self.state_dir, record, source=source, reader=self)

    def _legacy_implementation(self, record: dict) -> bool:
        from .review_ratchet import RatchetRefused, review_pass_view, verified_legacy_source_history

        # These are candidate filters, not proof. Native reservations and
        # detached jobs retain their existing authority paths.
        if (
            record.get("status") != "done"
            or record.get("job_id")
            or record.get("review_cycle_dispatch_id") is not None
            or record.get("review_cycle") is not None
            or not isinstance(record.get("completion_config"), dict)
            or not isinstance(record.get("lane_spec"), dict)
            or record["lane_spec"].get("lane_kind") != "implement"
        ):
            return False
        record = review_pass_view(record)
        result = record.get("result")
        if not isinstance(result, dict):
            return False
        if any(
            key in record and key in result and record[key] != result[key]
            for key in (
                "task_ref",
                "lane_id",
                "pass_id",
                "branch",
                "base_sha",
                "tip_sha",
                "worktree_path",
                "harvest_verdict",
                "lane_spec",
                "completion_config",
            )
        ):
            raise RatchetRefused("review_ratchet_history_type_contradiction")
        # Unknown harvest fields are review evidence until understood. A paid
        # implementation can carry not_attempted, but that flag grants nothing.
        for value in (record, result):
            if (
                value.get("harvest_verdict") not in (None, "not_attempted")
                or value.get("findings") not in (None, [])
                or any(value.get(key) is not None for key in ("verdict", "harvest", "review", "raw_payload"))
                or any(
                    key.startswith("review_") and key not in {"review_cycle", "review_cycle_dispatch_id"}
                    for key in value
                )
                or value.get("job_id")
                or value.get("review_cycle_dispatch_id") is not None
                or value.get("review_cycle") is not None
                or (
                    "lane_spec" in value
                    and (not isinstance(value["lane_spec"], dict) or value["lane_spec"].get("lane_kind") != "implement")
                )
            ):
                return False
            if "findings_harvest" in value:
                harvest = value["findings_harvest"]
                if (
                    not isinstance(harvest, dict)
                    or harvest.get("status") != "skipped"
                    or set(harvest) - {"status", "reason", "verdict", "review_run_id", "review_receipt_path"}
                    or harvest.get("reason") not in (None, "no_findings_block")
                    or any(harvest.get(key) is not None for key in ("verdict", "review_run_id", "review_receipt_path"))
                ):
                    return False
        pass_id = record.get("pass_id")
        branch = record.get("branch")
        if (
            not isinstance(pass_id, str)
            or not pass_id
            or Path(pass_id).name != pass_id
            or not isinstance(branch, str)
            or not branch
        ):
            return False
        receipt = self.state_dir / f"review-receipt-{pass_id}.json"
        if receipt.exists() or receipt.is_symlink():
            raise RatchetRefused("review_ratchet_history_type_contradiction")
        path = self.state_dir / f"offload-pass-{pass_id}.json"
        try:
            content = path.read_bytes()
            if review_pass_view(json.loads(content)) != record:
                raise RatchetRefused("review_ratchet_legacy_source_identity_mismatch")
            if branch in self._legacy_refusals:
                raise self._legacy_refusals[branch]
            if branch not in self._legacy_sources:
                try:
                    self._legacy_sources[branch] = verified_legacy_source_history(self.repo, branch)
                except RatchetRefused as exc:
                    self._legacy_refusals[branch] = exc
                    raise
            matches = [row for row in self._legacy_sources[branch] if row["pass_id"] == pass_id]
            if not matches:
                return False
            if len(matches) != 1:
                raise RatchetRefused("review_ratchet_legacy_source_identity_mismatch")
            row = matches[0]
            if (
                any(
                    record.get(key) != row[row_key]
                    for key, row_key in (
                        ("task_ref", "task_ref"),
                        ("lane_id", "lane_id"),
                        ("branch", "subject_branch"),
                        ("dispatch_id", "dispatch_id"),
                        ("base_sha", "source_head"),
                        ("tip_sha", "checkpoint_tip"),
                    )
                )
                or not row["checkpoint_tip"]
            ):
                raise RatchetRefused("review_ratchet_legacy_source_identity_mismatch")
            producer = row["producer"]
            if (
                Path(producer["pass_state"]).resolve() != path.resolve()
                or hashlib.sha256(content).hexdigest() != producer["pass_state_sha256"]
            ):
                raise RatchetRefused("review_ratchet_legacy_source_identity_mismatch")
            for key in ("provenance", "agent_spec", "agent_argv"):
                if hashlib.sha256(Path(producer[key]).read_bytes()).hexdigest() != producer[key + "_sha256"]:
                    raise RatchetRefused("review_ratchet_legacy_source_proof_unavailable")
        except RatchetRefused:
            raise
        except (OSError, ValueError, KeyError, TypeError) as exc:
            raise RatchetRefused("review_ratchet_legacy_source_proof_unavailable") from exc
        return True


def review_history_type(repo: Path, state_dir: Path, record: dict, *, source: str) -> str:
    """Read engine history without changing receipts, locks, or accounting.

    Typed native implementations, authenticated original legacy implementations,
    and refusals joined to their protected producers are nonreview. Unknown
    review history retains the ratchet holds.
    Canon 0.26.2 SECD-05 (lexicons/security.md:268, Security Engineering),
    GRPH-14 (lexicons/graph-theory.md:117, Building Knowledge Graphs ch. 8).
    """
    return ReviewHistoryReader(repo, state_dir).classify(record, source=source)


def _review_history_type(
    repo: Path, state_dir: Path, record: dict, *, source: str, reader: ReviewHistoryReader
) -> str:
    from .offload_pass import read_pass_state
    from .review_ratchet import RatchetRefused, review_pass_view

    contradiction = "review_ratchet_history_type_contradiction"
    unavailable = "review_ratchet_nonreview_proof_unavailable"

    def no_turn(harvest: object) -> bool:
        return (isinstance(harvest, dict) and harvest.get("status") == "skipped"
                and harvest.get("reason") == "no_review_turn"
                and harvest.get("salvage_suppressed") == "dispatch_refusal")

    if source == "receipt":
        if not no_turn(record.get("harvest")):
            return REVIEW_HISTORY
        identity = record.get("identity") or {}
        try:
            prior = review_pass_view(read_pass_state(state_dir, identity["pass_id"]))
            if any(not identity.get(key) or prior.get(key) != identity[key] for key in
                   ("task_ref", "lane_id", "pass_id", "branch", "base_sha", "tip_sha", "worktree_path")):
                raise ValueError("receipt_identity")
            if prior.get("findings_harvest") != record["harvest"]:
                raise ValueError("receipt_harvest")
            if reader.classify(prior, source="pass") != NONREVIEW_HISTORY:
                raise ValueError("receipt_pass")
        except (OSError, ValueError, KeyError, TypeError) as exc:
            if isinstance(exc, RatchetRefused):
                raise
            raise RatchetRefused(unavailable) from exc
        return NONREVIEW_HISTORY
    if source != "pass":
        raise RatchetRefused(unavailable)

    if reader._legacy_implementation(record):
        return NONREVIEW_HISTORY

    inner = record.get("result")
    result = inner if isinstance(inner, dict) else {}
    verdict = result.get("harvest_verdict", record.get("harvest_verdict"))
    refusal = no_turn(record.get("findings_harvest"))
    if verdict != "not_attempted" and not refusal:
        return REVIEW_HISTORY
    if ("harvest_verdict" in record and "harvest_verdict" in result
            and record["harvest_verdict"] != result["harvest_verdict"]):
        raise RatchetRefused(contradiction)
    if any(key in record and key in result and record[key] != result[key] for key in
           ("task_ref", "lane_id", "pass_id", "branch", "base_sha", "tip_sha", "worktree_path")):
        raise RatchetRefused(contradiction)
    outer = record.get("review_cycle")
    final = result.get("review_cycle")
    if final is not None and not isinstance(final, dict):
        raise RatchetRefused(contradiction)
    reservation = final.get("reservation") if isinstance(final, dict) else None
    decisions = [value for value in (outer, reservation) if value is not None]
    if (any(not isinstance(value, dict) or value.get("status") != "reserved"
            or not isinstance(value.get("row"), dict) for value in decisions)
            or (len(decisions) == 2 and decisions[0] != decisions[1])):
        raise RatchetRefused(contradiction)
    decision = decisions[0] if decisions else None
    if decision is not None and any(key in record and record[key] != decision["row"].get(row_key)
                                   for key, row_key in (("review_cycle_dispatch_id", "dispatch_id"),
                                                        ("review_cycle_subject_branch", "subject_branch"))):
        raise RatchetRefused(contradiction)
    if verdict == "not_attempted":
        specs = [value["lane_spec"] for value in (record, result) if "lane_spec" in value]
        if (any(not isinstance(spec, dict) for spec in specs)
                or refusal or any(spec.get("lane_kind") == "review" for spec in specs)
                or (decision is not None and decision["row"].get("kind") != "implement")
                or (state_dir / f"review-receipt-{record.get('pass_id')}.json").exists()):
            raise RatchetRefused(contradiction)
        if (record.get("status") == "done" and result.get("harvest_verdict") == "not_attempted"
                and decision is not None):
            return NONREVIEW_HISTORY
        return REVIEW_HISTORY

    if result.get("provider_error_code") == "turn_failed" and refusal:
        from .offload_pass_recovery import EvidenceHold
        try:
            dispatch_id = record["review_cycle_dispatch_id"]
            ledger = ReviewCycleLedger(authority(repo) / "review_cycle_ledger.json", trusted_policy())
            row = ledger._read()["rows"][dispatch_id]
            proof = _attached_unjudged(repo, state_dir, dispatch_id, row)
            completion = row.get("completion") or {}
            if (completion.get("outcome") != "review_incomplete" or completion.get("judgment") != "incomplete"
                    or completion.get("evidence") != proof or completion.get("usage") != "UNKNOWN"):
                raise ValueError("unjudged_settlement_required")
            return NONREVIEW_HISTORY
        except (EvidenceHold, OSError, ValueError, KeyError, TypeError, AttributeError, _Hold,
                subprocess.SubprocessError) as exc:
            raise RatchetRefused(unavailable) from exc

    try:
        dispatch_id = record["review_cycle_dispatch_id"]
        if (record.get("status") != "done" or not isinstance(inner, dict)
                or not isinstance(dispatch_id, str) or not dispatch_id or decision is None
                or any(result.get(key) for key in ("model_started", "model_process_started", "commit_landed",
                                                   "merge_ready", "changed_files", "findings"))):
            raise ValueError("dispatch_identity")
        # Do not use _receipt_path: a history reader must never mkdir or mint a lock.
        path = authority(repo) / "review_cycle_dispatch" / (hashlib.sha256(dispatch_id.encode()).hexdigest() + ".json")
        protected = json.loads(path.read_bytes())
        managed = {key: record[key] for key in ("task_ref", "lane_id", "pass_id", "worktree_path")}
        expected = dict(dispatch_id=dispatch_id, subject_branch=record["review_cycle_subject_branch"],
                        kind=decision["row"]["kind"])
        if (protected["managed_identity"] != managed or protected["identity"] != expected
                or protected["decision"] != decision
                or protected["managed_source"]["branch"] != record["branch"]
                or protected["managed_source"]["head_sha"] != record["tip_sha"]
                or decision["row"].get("dispatch_id") != dispatch_id
                or decision["row"].get("subject_branch") != expected["subject_branch"]
                or _model_or_unknown_evidence(protected) is not None):
            raise ValueError("producer_join")
        native = protected.get("native_pre_model_refusal")
        if native is not None:
            if _native_pre_model_reason(protected, native) is None:
                raise ValueError("native_proof")
            digest_key = "proof_sha256"
            digest = hashlib.sha256(json.dumps(native, sort_keys=True).encode()).hexdigest()
        else:
            evidence = protected["adapter_pre_dispatch_refusal"]
            encoded = evidence["envelope_json"].encode()
            if (evidence["schema"] != "workbay/adapter-pre-dispatch-refusal@1"
                    or evidence["managed_identity"] != managed
                    or hashlib.sha256(encoded).hexdigest() != evidence["envelope_sha256"]):
                raise ValueError("adapter_envelope")
            envelope = json.loads(encoded)
            if (_model_or_unknown_evidence(envelope) is not None
                    or _adapter_refusal_reason(protected, envelope.get("raw_payload", {})) is None):
                raise ValueError("adapter_proof")
            digest_key, digest = "envelope_sha256", evidence["envelope_sha256"]
        if "pre_dispatch_refusal" in result:
            observed = result["pre_dispatch_refusal"]
            if not isinstance(observed, dict) or observed.get(digest_key) != digest:
                raise ValueError("refusal_digest")
    except (OSError, ValueError, KeyError, TypeError, AttributeError, subprocess.SubprocessError) as exc:
        raise RatchetRefused(unavailable) from exc
    return NONREVIEW_HISTORY


def _record_shell_reserve_refusal(repo: Path, *, dispatch_id: str, subject_branch: str, kind: str,
                                  token: str, detail: str) -> dict | None:
    """Bind the bridge's typed refusal of an engine transfer to that reservation.

    Positive native producer evidence, written under the dispatch lock only for
    the engine-owned managed receipt whose one-use token this bridge was handed
    and which is still exactly ``prepared`` (no transport, source, native
    dispatch or completion). The token is not consumed and the row is not
    settled here; the engine's shared reader judges the proof (SECD-05). An
    existing proof is never replaced (DATA-14). Anything else records nothing:
    exit 76 alone never proves that no model ran.
    """
    path = _receipt_path(repo, dispatch_id)
    with path.with_suffix(".lock").open("a+b") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        try:
            receipt = json.loads(path.read_text())
        except (OSError, ValueError):
            return None
        if (not isinstance(receipt, dict) or receipt.get("token") != token
                or receipt.get("identity") != dict(dispatch_id=dispatch_id, subject_branch=subject_branch, kind=kind)
                or "native_pre_model_refusal" in receipt):
            return None
        try:
            proof = _native_pre_model_proof(receipt, "shell_reserve", detail[:_DETAIL_LIMIT] or "refused")
        except (KeyError, TypeError, AttributeError, ValueError):
            return None
        candidate = {**receipt, "native_pre_model_refusal": proof}
        if _native_pre_model_reason(candidate, proof) is None:
            return None
        _save(path, candidate)
        return proof


def record_native_pre_model_refusal(
    repo: Path, *, phase: str, detail: str | None = None, constructor: dict | None = None,
    active: dict | None = None, execution: dict | None = None,
) -> dict:
    """Write-ahead positive proof that a host-native phase exits before the model.

    Recorded BEFORE settlement under the dispatch receipt lock (CON-11), and
    only for the ACTIVE_DISPATCH managed reservation (or the adapter owner's
    explicit unconsumed transfer). Pre-transfer receipts must remain prepared;
    late preflight requires the completed, bound native effect and an unfinalized
    original ledger row (or an identical already-refused replay).
    An existing different proof is never
    replaced (DATA-14). Any failure raises; the caller must not settle as a
    refusal without this proof (SECD-05).
    """
    active = ACTIVE_DISPATCH.get() if active is None else active
    if (phase not in _NATIVE_PRE_MODEL_REASONS or not isinstance(active, dict)
            or (not isinstance(active.get("managed_identity"), dict) and not (
                phase in {"shell_transfer_unconsumed", "execution_preflight"} and active.get("settlement_owner") in {"adapter", "shell"}))
            or not isinstance(active.get("token"), str)):
        raise ValueError("native_pre_model_refusal_unbound")
    path = _receipt_path(repo, active["identity"]["dispatch_id"])
    with path.with_suffix(".lock").open("a+b") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        receipt = json.loads(path.read_bytes())
        prior = receipt.get("native_pre_model_refusal")
        base = {key: value for key, value in receipt.items() if key != "native_pre_model_refusal"}
        if phase == "execution_preflight":
            row = reserved_row(repo, receipt["identity"])
            if row.get("completion") is not None and (prior is None or row["completion"].get("outcome") != "dispatch_refused"):
                raise ValueError("native_pre_model_refusal_already_finalized")
            if (any(base.get(k) != active.get(k) for k in ("identity", "token", "decision", "managed_identity", "managed_source", "settlement_owner"))
                    or base.get("state") != "transport_started"
                    or base.get("native_completion") not in (None, {"rc": "7", "outcome": "dispatch_refused"})):
                raise ValueError("native_pre_model_refusal_dispatch_changed")
        elif base != active:
            raise ValueError("native_pre_model_refusal_dispatch_changed")
        if phase == "shell_transfer_unconsumed" and not shell_transfer_unconsumed(receipt, active):
            raise ValueError("native_pre_model_refusal_transfer_consumed")
        if phase == "constructor_route" and receipt.get("managed_source") != dict(
            branch=_git(repo, "symbolic-ref", "--short", "HEAD"),
            head_sha=_git(repo, "rev-parse", "HEAD"),
            head_tree=_git(repo, "rev-parse", "HEAD^{tree}"),
        ):
            raise ValueError("native_constructor_source_changed")
        proof = _native_pre_model_proof(receipt, phase, detail, constructor, execution)
        if prior is not None:
            if prior != proof:
                raise ValueError("native_pre_model_refusal_changed")
            return prior
        receipt["native_pre_model_refusal"] = proof
        if _native_pre_model_reason(receipt, proof) is None:
            raise ValueError("native_pre_model_refusal_unbound")
        _save(path, receipt)
        return proof


def managed_refusal_evidence(repo: Path, active: dict) -> dict | None:
    """Read the protected pre-model observation; missing proof never forgives.

    One reader for both positive proofs: the trusted adapter constructor's
    retained envelope, or a host-native pre-model exit (for example the
    history guard). Retained bytes support settlement recovery even if the
    temporary envelope has gone away. This does not amend an already settled
    ledger completion. Model-start or execution facts refuse either proof.
    """
    if not isinstance(active.get("identity"), dict):
        raise ValueError("adapter_refusal_evidence_mismatch")
    path = _receipt_path(repo, active["identity"]["dispatch_id"])
    with path.with_suffix(".lock").open("a+b") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        receipt = json.loads(path.read_bytes())
        evidence = receipt.get("adapter_pre_dispatch_refusal")
        native = receipt.get("native_pre_model_refusal")
        if evidence is None and native is None:
            return None
        if any(
            receipt.get(key) != active.get(key)
            for key in (
                "identity",
                "token",
                "managed_identity",
                "managed_source",
                "decision",
                *(() if isinstance(native, dict) and native.get("phase") == "execution_preflight" else ("state",)),
                "settlement_owner",
            )
        ):
            raise ValueError("adapter_refusal_evidence_mismatch")
        if native is not None:
            reason = _native_pre_model_reason(receipt, native)
            if reason is None:
                raise ValueError("adapter_refusal_evidence_invalid")
            return dict(outcome="dispatch_refused", reason=reason, phase=native["phase"], receipt_path=str(path),
                        proof_sha256=hashlib.sha256(json.dumps(native, sort_keys=True).encode()).hexdigest())
        if (not isinstance(evidence, dict)
                or evidence.get("schema") != "workbay/adapter-pre-dispatch-refusal@1"
                or evidence.get("managed_identity") != receipt["managed_identity"]
                or re.fullmatch(r"[0-9a-f]{64}", evidence.get("envelope_sha256", "")) is None):
            raise ValueError("adapter_refusal_evidence_mismatch")
        if not isinstance(evidence.get("envelope_json"), str):
            raise ValueError("adapter_refusal_evidence_invalid")
        encoded = evidence["envelope_json"].encode()
        if hashlib.sha256(encoded).hexdigest() != evidence["envelope_sha256"]:
            raise ValueError("adapter_refusal_evidence_digest_mismatch")
        envelope = json.loads(encoded)
        if not isinstance(envelope, dict) or _model_or_unknown_evidence(envelope) is not None:
            raise ValueError("adapter_refusal_evidence_invalid")
        reason = _adapter_refusal_reason(receipt, envelope.get("raw_payload", {}))
        if reason is None:
            raise ValueError("adapter_refusal_evidence_invalid")
        return dict(outcome="dispatch_refused", reason=reason, receipt_path=str(path),
                    envelope_sha256=evidence["envelope_sha256"])


def normalized_model(value: object) -> object:
    """Registry spellings of the same reserved model (claude-opus-5-5 / opus-5.5)."""
    return {model_routing.ModelId.CLAUDE_OPUS: model_routing.ModelId.CLAUDE_OPUS_SHORT, model_routing.ModelId.CLAUDE_OPUS_DOTTED: model_routing.ModelId.CLAUDE_OPUS_SHORT}.get(value, value)


def _slug_encoded_effort(slug: str) -> str | None:
    """The concrete effort a published Cursor slug encodes, else ``None``.

    Exact membership in the published variant table (``-fast`` included):
    an unpublished twin never decodes from its published stem.
    """
    return published_slug_effort(slug)


def _argv_route_parts(argv: list[str]) -> tuple[list[str], list[str]]:
    """Every model and effort value the argv names (flag or ``-c`` config form)."""
    models = [argv[i + 1] for i, item in enumerate(argv[:-1]) if item in {"-m", "--model"}]
    efforts = [argv[i + 1] for i, item in enumerate(argv[:-1]) if item in {"--effort", "--reasoning-effort"}]
    efforts += [item.split("=", 1)[1].strip('"\'') for item in argv
                if item.startswith("model_reasoning_effort=")]
    return models, efforts


def refuse_quarantined_argv(spec: dict) -> None:
    """SECD-03: no executed argv may name a quarantined (grok-build) model."""
    argv = spec.get("argv") if isinstance(spec, dict) else None
    if isinstance(argv, list) and all(isinstance(item, str) for item in argv):
        if any(model_quarantined(model) for model in _argv_route_parts(argv)[0]):
            raise ValueError(ROUTE_MODEL_QUARANTINED)


def decode_argv_route(spec: dict) -> dict:
    """ONE backend-aware decoder of the concrete route executed argv names.

    Shared by reservation (``_requested_route``) and ``enforce_route`` so the
    route that binds a turn is read exactly as it is later enforced. Flag
    backends name ``--model``/``-m`` and one effort flag; a slug-effort
    backend (Cursor) names only ``--model`` and its effort is decoded from the
    published slug table. An unknown slug, or an effort flag that disagrees
    with the slug, is ``review_cycle_route_effort_unprovable``.
    """
    argv = spec.get("argv")
    if not isinstance(argv, list) or not all(isinstance(item, str) for item in argv):
        raise ValueError("review_cycle_route_invalid")
    backend = spec.get("backend_id")
    models, efforts = _argv_route_parts(argv)
    if len(models) != 1 or not models[0]:
        raise ValueError("review_cycle_route_unavailable")
    if backend in SLUG_EFFORT_BACKENDS:
        encoded = _slug_encoded_effort(models[0])
        named = [effort.casefold() for effort in efforts if effort]
        if encoded is None or len(named) > 1 or (named and named[0] != encoded):
            raise ValueError(ROUTE_EFFORT_UNPROVABLE)
        return dict(backend=backend, model=models[0], effort=encoded)
    if len(efforts) != 1 or not efforts[0]:
        raise ValueError("review_cycle_route_unavailable")
    return dict(backend=backend, model=models[0], effort=efforts[0].casefold())


def executed_route(spec: dict) -> dict:
    """Read the requested route from executed argv, without imposing a default."""
    return decode_argv_route(spec)


def _requested_route(spec: dict) -> dict | None:
    """The executed argv's concrete route, or ``None`` when argv names no route.

    Only elastic/floor kinds consume it; ``enforce_route`` re-checks the same
    argv with the same decoder against the bound row, so this read never
    widens admission. A slug-effort backend whose slug is unprovable raises
    ``review_cycle_route_effort_unprovable`` instead (callers refuse before
    any receipt exists).

    Canon v0.31.1 AGT-10: an ABSENT route (argv names no model) is ``None``,
    but an EXPLICIT route whose effort cannot be proven (exactly one model and
    no effort, e.g. a provider-default effort the builder omits) is also
    ``review_cycle_route_effort_unprovable``. The route policy grammar has no
    provider-default effort, so such a turn never silently binds the policy
    default; a kind with no configured route still binds nothing.
    """
    try:
        route = decode_argv_route(spec)
    except ValueError as exc:
        if str(exc) == ROUTE_EFFORT_UNPROVABLE:
            raise
        if str(exc) == "review_cycle_route_unavailable":
            models, efforts = _argv_route_parts(spec["argv"])
            if len(models) == 1 and models[0] and not efforts:
                raise ValueError(ROUTE_EFFORT_UNPROVABLE) from None
        return None
    except (AttributeError, TypeError):
        return None
    return route if all(isinstance(value, str) and value for value in route.values()) else None


def enforce_route(spec: dict, row: dict) -> None:
    """Check executed argv, not the spec's descriptive routing receipt.

    Elastic and floor rows carry the turn's bound ``required_route``; argv must
    equal it exactly (model aliases aside), so a turn cannot be downgraded or
    switched after reservation. Such a row without a bound route fails closed.
    The argv is read by ``decode_argv_route`` (Cursor effort from its slug).
    """
    required = row["required_route"]
    if required is None:
        if row.get("route_mode") is not None:
            raise ValueError("review_cycle_required_route_mismatch")
        return  # The operator's own dispatch route has no deployment constraint.
    try:
        executed = decode_argv_route(spec)
    except ValueError as exc:
        if str(exc) == "review_cycle_route_invalid":
            raise
        raise ValueError("review_cycle_required_route_mismatch") from exc
    expected = required["model"]
    # Registry uses claude-opus-5-5 / opus-5.5 spellings for the same model.
    normalized = normalized_model
    if normalized(executed["model"]) != normalized(expected) or executed["effort"] != required["effort"]:
        raise ValueError("review_cycle_required_route_mismatch")
    backend = spec.get("backend_id")
    if "backend" in required:
        if backend != required["backend"]:
            raise ValueError("review_cycle_required_backend_mismatch")
        return
    canonical = normalized(expected)
    if (expected.startswith("gpt-") and backend != "codex-remote") or (
            canonical.startswith("opus") and backend not in {"claude-code", "claude-remote"}) or (
            expected == model_routing.ModelId.CLAUDE_HAIKU and backend != "claude-remote"):
        raise ValueError("review_cycle_required_backend_mismatch")


def shell_reserve(repo: Path, spec_path: Path, *, dispatch_id: str, subject_branch: str,
                  kind: str, canon_proposal_path: str | None = None, token: str | None = None) -> dict:
    """One-use engine→shell transfer; raw shell entries reserve here themselves.

    A fresh dispatch id is required after dispatch_transfer_contended: the bridge's
    durable pre-model refusal proof may already have been consumed by the engine.
    """
    try:
        spec = json.loads(spec_path.read_text())
        # SECD-03: the shared grok-build quarantine refuses a raw-shell
        # reservation and an engine transfer alike, before any receipt.
        refuse_quarantined_argv(spec)
        registered = source_proof = issuer_scope = None
        close_releases = []
        if kind != "analysis":
            registered, source_proof = _shell_subject_registration(
                repo, spec, subject_branch, dispatch_id, close_releases=close_releases,
            )
            if source_proof is not None and registered is not None:
                issuer_scope = _source_issuer_scope(repo, spec, subject_branch, registered)
        if not token:
            # Decode before reserving: an unprovable slug-effort route refuses
            # here, before any receipt or ledger row can exist.
            try:
                requested = _requested_route(spec)
            except ValueError:
                if _kind_route_configured(repo, kind):
                    raise
                requested = None  # an unconfigured kind binds no route
            scope = source_review_scope(repo, spec, subject_branch, registered=registered) if kind == "gate" else None
            head_sha = spec.get("head_sha")
            if not isinstance(head_sha, str) or _COMMIT_SHA_RE.fullmatch(head_sha) is None:
                head = _subject_probe(repo, "rev-parse", "--verify", "--quiet", "HEAD^{commit}")
                head_sha = head.stdout.strip() if head.returncode == 0 else None
            # Same pre-reservation fail-closed pin as prepare: no row on refusal.
            threat_model_pin = _dispatch_threat_model_pin(
                repo, kind=kind, head_sha=head_sha, registered=registered, managed_identity=None,
                orchestrator_root=None, changed_paths=None)
            receipt = _reserve_resolved(repo, dispatch_id=dispatch_id, subject_branch=subject_branch, kind=kind,
                                        canon_proposal_path=canon_proposal_path, settlement_owner="shell",
                                        scope=scope, registered=registered, close_releases=close_releases,
                                        requested_route=requested, threat_model_pin=threat_model_pin)
            if receipt["decision"]["status"] != "reserved":
                return receipt
            enforce_route(spec, receipt["decision"]["row"])
            token = receipt["token"]
        path = _receipt_path(repo, dispatch_id)
        with path.with_suffix(".lock").open("a+b") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            receipt = json.loads(path.read_text())
            if (receipt.get("token") != token or receipt.get("state") != "prepared"
                    or receipt["identity"] != dict(dispatch_id=dispatch_id, subject_branch=subject_branch, kind=kind)):
                raise ValueError("dispatch_transfer_invalid_or_consumed")
            managed = receipt.get("managed_source")
            if kind != "analysis" and managed is not None and (
                    managed.get("branch"), managed.get("head_sha")) != (spec.get("branch"), spec.get("head_sha")):
                raise ValueError("review_cycle_managed_source_mismatch")
            current_issuer = _issuer_binding(registered)
            if receipt.get("source_issuer") != current_issuer:
                # Older managed reservations already carry a protected
                # task/lane/worktree stamp. A bare reservation carries none.
                from .review_ratchet import _same_worktree

                legacy = receipt.get("managed_identity")
                if ("source_issuer" in receipt or not isinstance(legacy, dict) or current_issuer is None
                        or any(legacy.get(key) != current_issuer[key] for key in ("task_ref", "lane_id"))
                        or not _same_worktree(legacy.get("worktree_path"), registered[1]["worktree_path"])):
                    raise ValueError("review_cycle_source_issuer_changed")
            if "native_pre_model_refusal" in receipt:
                # A transfer already proven refused before transport stays refused.
                raise ValueError("dispatch_transfer_refused_pre_model")
            pin = receipt.get("threat_model_pin")
            if pin is not None and not isinstance(pin, dict):
                # The prepared pin is reused verbatim, never recomputed (DATA-14).
                raise ValueError("dispatch_threat_model_pin_invalid")
            if kind == "gate":
                scope = receipt.get("source_review_scope")
                if not isinstance(scope, dict):
                    raise ValueError("review_cycle_review_scope_unavailable")
                if (scope.get("source_branch"), scope.get("tip_sha"), scope.get("source_tree")) != (
                        spec.get("branch"), spec.get("head_sha"),
                        _git(repo, "rev-parse", spec["head_sha"] + "^{tree}")):
                    raise ValueError("review_cycle_review_scope_mismatch")
            # Re-read canonical ledger and trusted context on the consumer.
            decision = dispatch(dict(operation="reserve", **receipt["identity"]), repo=repo)
            if decision.status == "ledger_hold" and decision.reason == SUBJECT_PROBE_TIMEOUT:
                raise ValueError(SUBJECT_PROBE_TIMEOUT)
            if decision.status == "ledger_hold" and decision.reason in {
                    "ledger_busy", "ledger_unreadable", "ledger_unreadable_or_corrupt",
                    "OSError", "BlockingIOError", "TimeoutError", "PermissionError", "FileNotFoundError"}:
                # _transaction reports kernel flock contention as ledger_busy;
                # unavailable storage also cannot prove a settled reservation.
                raise ValueError(TRANSFER_CONTENDED)
            if decision.status != "reserved" or decision.row.get("completion") is not None:
                raise ValueError("dispatch_transfer_not_pending")
            enforce_route(spec, decision.row)
            receipt["state"] = "transport_started"
            # Retain execution separately from the immutable operator requirement.
            # Routes with adapter defaults may be accepted but cannot certify a
            # concrete model/effort for evidence consumers.
            try:
                receipt["executed_route"] = executed_route(spec)
            except ValueError:
                pass
            receipt.update(source_branch=spec.get("branch"), source_head=spec.get("head_sha"),
                           source_tree=_git(repo, "rev-parse", spec["head_sha"] + "^{tree}"))
            if source_proof is not None:
                receipt["source_task_subject"] = source_proof
            elif kind != "analysis" and registered is not None:
                integration = _registered_integration(*registered)
                receipt["source_integration_branch"] = integration
                receipt["source_task_subject_unproven"] = _source_task_subject_unproven(
                    repo, spec, subject_branch, registered=registered, integration=integration)
            if issuer_scope is not None:
                receipt["source_issuer_scope"] = {**issuer_scope, "head": receipt["source_head"],
                                                  "tree": receipt["source_tree"]}
            _save(path, receipt)
            return receipt
    except (OSError, ValueError, KeyError, TypeError, sqlite3.Error, subprocess.SubprocessError) as exc:
        if ("receipt" in locals() and receipt.get("decision", {}).get("status") == "reserved"
                and str(exc) not in {SUBJECT_PROBE_TIMEOUT, HOLD_WALK_TIMEOUT, TRANSFER_CONTENDED}
                and str(exc).startswith("review_cycle_")):
            settle_actual(repo, receipt["identity"], outcome="dispatch_refused")
        return _dispatch_refusal(repo, exc, kind)


def provider_refusal_proof(stream_path, spec_path, *, result, patch, refusal_code=None) -> dict | None:
    """Read-only, fail-closed proof of contract section 4 from producer bytes.

    Canon v0.26.2 [SECD-05] **Fail-safe defaults** (Security Engineering).
    The typed exit/result is necessary, never sufficient. Private locators are
    retained so settle_actual can repeat this proof inside the receipt lock.
    Nothing supplied in a proof dictionary bypasses that second read.
    """
    try:
        from .offload_pass_recovery import stream_turn_facts
        if refusal_code not in ("18", "provider_model_refused") or not stream_path or not spec_path:
            return None

        def regular_bytes(value):
            path = Path(value).absolute()
            info = path.lstat()
            if not stat.S_ISREG(info.st_mode) or info.st_size > 1024 * 1024:
                raise ValueError("provider_refusal_file_invalid")
            def identity(info):
                return (info.st_dev, info.st_ino, info.st_mode, info.st_size, info.st_mtime_ns, info.st_ctime_ns)
            fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
            with os.fdopen(fd, "rb") as handle:
                opened = os.fstat(handle.fileno())
                if identity(opened) != identity(info):
                    raise ValueError("provider_refusal_file_changed")
                raw = handle.read(info.st_size)  # at most 1 MiB, including racing writers
                after = os.fstat(handle.fileno())
            if (len(raw) != info.st_size or identity(after) != identity(opened)
                    or identity(path.lstat()) != identity(info)):
                raise ValueError("provider_refusal_file_changed")
            return raw

        def absent_result():
            if result and os.path.lexists(result):
                return False  # even an empty/unreadable result is not absence
            if patch and os.path.lexists(patch):
                if regular_bytes(patch):
                    return False
            return True

        if not absent_result():
            return None
        raw, spec_raw = regular_bytes(stream_path), regular_bytes(spec_path)
        spec = json.loads(spec_raw)
        patterns = spec["provider_refusal_match"]["patterns"]
        if (not isinstance(patterns, list) or not patterns
                or not all(isinstance(pattern, str) and pattern.strip() for pattern in patterns)):
            return None
        facts = stream_turn_facts(raw)
        events = [json.loads(line) for line in raw.splitlines()]
        if (facts != dict(turn_started=1, turn_completed=0, turn_failed=1, malformed_lines=0)
                or not events or not all(isinstance(event, dict) and isinstance(event.get("type"), str)
                                         for event in events)
                or events[-1]["type"] != "turn.failed"):
            return None
        if any(event["type"] in {"item.started", "item.completed"}
               and (not isinstance(event.get("item"), dict) or event["item"].get("type") != "error")
               for event in events):
            return None
        error = events[-1].get("error")
        message = error.get("message") if isinstance(error, dict) else None
        if not isinstance(message, str) or not any(pattern in message for pattern in patterns):
            return None
        # Only provider error records may contribute diagnostic metadata.
        metadata = dict(http_status=None, error_code=None, request_id=None)
        def fields(value):
            if not isinstance(value, dict):
                return
            for target, names in (("http_status", ("http_status_code",)),
                                  ("error_code", ("codex_error_info",)),
                                  ("request_id", ("request_id", "x-request-id", "cf-ray"))):
                for name in names:
                    if value.get(name) is not None:
                        metadata[target] = value[name]
                        break
            for name in ("error", "headers"):
                fields(value.get(name))
        for event in events:
            if event["type"] in {"error", "turn.failed"}:
                fields(event)
            elif event["type"] in {"item.started", "item.completed"}:
                fields(event["item"])
        if (regular_bytes(stream_path) != raw or regular_bytes(spec_path) != spec_raw or not absent_result()):
            return None
        return dict(message=message, stream_sha256=hashlib.sha256(raw).hexdigest(), **metadata,
                    _stream_path=str(Path(stream_path).absolute()), _spec_path=str(Path(spec_path).absolute()),
                    _result=str(Path(result).absolute()) if result else None,
                    _patch=str(Path(patch).absolute()) if patch else None, _refusal_code=refusal_code,
                    _head_sha=spec.get("head_sha"), _spec_sha256=hashlib.sha256(spec_raw).hexdigest())
    except Exception:  # any doubt must charge, never raise into settlement
        return None


def _record_provider_settlement(receipt: dict, decision: dict, artifacts: dict | None, *, native_changed: bool) -> bool:
    """Publish verified shell artifacts with their settlement under the proof lock."""
    # Only the shell can bind (or replace provisional) producer locators.
    if artifacts is None and "producer_artifacts" in receipt:
        return False
    previous = receipt.get("settlement")
    if "settlement" not in receipt or (
        isinstance(previous, dict) and previous.get("status") in ("pending", "ledger_hold")
        and "provider_refusal" not in previous
    ):
        receipt["settlement"] = decision
    else:
        # A terminal receipt can be completed only by the same proven ledger
        # replay. Compare JSON types too: e.g. 0 is not a saved false charge.
        if (artifacts is None or decision["reason"] != "replay"
                or not isinstance(previous, dict) or previous.get("reason") not in ("", "replay")):
            return False
        expected = dict(decision, reason=previous["reason"])
        if json.dumps(previous, sort_keys=True, allow_nan=False) != json.dumps(
            expected, sort_keys=True, allow_nan=False
        ):
            return False
        if "producer_artifacts" in receipt:
            # A premodel shell can already have bound these exact files.
            return native_changed and receipt["producer_artifacts"] == artifacts
    if artifacts is not None:
        receipt["producer_artifacts"] = artifacts
    return True


def _settle_provider_refusal(repo: Path, identity: dict, provider_refusal: dict, *, outcome: str,
                             refusal_reason: str | None, judgment: bool, commit_landed: bool,
                             producer_artifacts: dict | None, native_rc: str | None = None) -> LedgerDecision | None:
    """Try once under the proof lock. Missing proof falls through to ordinary accounting."""
    try:
        path = _receipt_path(repo, identity["dispatch_id"])
        with path.with_suffix(".lock").open("a+b") as lock:
            try:
                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                return LedgerDecision("ledger_hold", "provider_refusal_receipt_busy")
            receipt = json.loads(path.read_bytes())
            locators = producer_artifacts if producer_artifacts is not None else dict(
                stream=provider_refusal.get("_stream_path"), result=provider_refusal.get("_result"),
                patch=provider_refusal.get("_patch"))
            verified = provider_refusal_proof(
                locators["stream"], provider_refusal.get("_spec_path"), result=locators["result"],
                patch=locators["patch"], refusal_code=provider_refusal.get("_refusal_code"))
            if (verified is None or verified != provider_refusal or receipt["identity"] != identity
                    or refusal_reason != "provider_model_refused" or judgment or commit_landed
                    or outcome not in {"dispatch_refused", "transport_failure"}
                    or verified["_head_sha"] != _git(repo, "rev-parse", "HEAD")):
                return None
            # Stage the observation locally. A conflict must fail before accounting,
            # and a hold or mismatched ledger replay must never publish the staged rc.
            native_changed = False
            if native_rc is not None or "native_completion" in receipt:
                native_changed = _record_native_completion(
                    receipt, native_rc if native_rc is not None else "18", "dispatch_refused")
            try:
                ledger = runtime_ledger(repo)
            except ValueError as exc:
                # Activation propagates its typed ledger hold as a ValueError.
                return LedgerDecision("ledger_hold", str(exc))
            settled = ledger.settle(**identity, outcome="dispatch_refused", refusal_reason="provider_model_refused",
                                    provider_refusal=verified)
            if not isinstance(settled, SettlementDecision):
                return settled
            row = settled.row
            if (settled.status not in {"settled", "cycle_budget_stop"}
                    or not row or not isinstance(row.get("provider_refusal"), dict)
                    or row.get("settlement_status") != settled.status
                    or any(row.get(key) != value for key, value in identity.items())
                    or row.get("round_charged") is not settled.round_charged
                    or row["provider_refusal"].get("bound_exhausted") is not settled.round_charged):
                return LedgerDecision("ledger_hold", "dispatch_outcome_mismatch")
            if _record_provider_settlement(receipt, asdict(settled), producer_artifacts, native_changed=native_changed):
                _save(path, receipt)
                if settled.reason != "replay":
                    p = row["provider_refusal"]
                    print("remote_agent: review_cycle provider_model_refused "
                          f"attempt={p['attempt']}/3 round_charged={str(row['round_charged']).lower()} "
                          f"retry_after_seconds={p['retry_after_seconds']}", file=sys.stderr)
            return settled
    except _NativeCompletionChanged:
        raise
    except (OSError, ValueError, KeyError, TypeError, AttributeError, subprocess.SubprocessError):
        return LedgerDecision("ledger_hold", "provider_refusal_receipt_unavailable")


def settle_actual(repo: Path, identity: dict, *, outcome: str, model_started: bool = False,
                  judgment: bool = False, commit_landed: bool = False, refusal_reason: str | None = None,
                  harvest: dict | None = None, provider_refusal: dict | None = None) -> LedgerDecision:
    """Producer evidence dominates model claims of pending/infra forgiveness."""
    from .pass_outcome_class import PassOutcomeClass, classify_pass_outcome
    if provider_refusal is not None:
        try:
            settled = _retry_busy(lambda: _settle_provider_refusal(
                repo, identity, provider_refusal, outcome=outcome, refusal_reason=refusal_reason,
                judgment=judgment, commit_landed=commit_landed, producer_artifacts=None))
        except _NativeCompletionChanged as exc:
            return LedgerDecision("ledger_hold", str(exc))
        if settled is not None:
            return settled
    # A claim without verified producer bytes cannot use the classifier's
    # provider exception, even when the caller omits model_started.
    if refusal_reason == "provider_model_refused":
        outcome, refusal_reason = "error", None
    if model_started or judgment or commit_landed:
        if classify_pass_outcome(outcome, refusal_reason=refusal_reason) != PassOutcomeClass.VERDICT:
            outcome, refusal_reason = "error", None
    request = dict(operation="settle", **identity, outcome=outcome, refusal_reason=refusal_reason)
    if identity["kind"] == "gate" and classify_pass_outcome(outcome, refusal_reason=refusal_reason) == PassOutcomeClass.VERDICT:
        from .offload_pass import HARVEST_VERDICT_REVIEWED_CLEAN, _harvest_verdict
        if isinstance(harvest, dict) and "review_run_receipt" in harvest and not harvest.get("review_run_id"):
            from .native_review_evidence import clean_judgment_with_projection_fault

            if not clean_judgment_with_projection_fault(identity["dispatch_id"], harvest):
                return LedgerDecision("ledger_hold", "blocking_review_unrecorded")

        if (isinstance(harvest, dict) and _harvest_verdict(harvest) == HARVEST_VERDICT_REVIEWED_CLEAN
                and not harvest.get("unrecorded_ids")):
            harvest = {**harvest, "blocking_findings": []}
        if not isinstance(harvest, dict) or "blocking_findings" not in harvest:
            return LedgerDecision("ledger_hold", "gate_harvest_required")
        try:
            prepared, evidence = _gate_settlement_request(repo, request, harvest)
        except ValueError as exc:
            return LedgerDecision("ledger_hold", str(exc))

        def settle_gate():
            return dispatch(prepared, repo=repo, _trusted_gate_evidence=evidence)

        return _retry_busy(settle_gate)
    return _retry_busy(lambda: dispatch(request, repo=repo))


def _canonical_finding_identity(row: Mapping[str, Any]) -> tuple[str, str]:
    """Unwrap writer rekeys when the description confirms the original ID."""
    from .review_runner import _rekeyed_description

    finding_id = str(row["finding_id"])
    description = str(row["description"])
    while True:
        original, separator, attempt = finding_id.rpartition("-R")
        if not (separator and original and attempt.isdecimal()):
            break
        prefix = _rekeyed_description(original, "")
        if not description.startswith(prefix):
            break
        finding_id = original
        description = description.removeprefix(prefix)
    return finding_id, description


def _gate_settlement_request(repo: Path, request: dict, harvest: dict) -> tuple[dict, dict]:
    from workbay_handoff_mcp.review_findings_recording import _finding_content_fingerprint

    reservation = reserved_row(repo, request)
    try:
        named = listed_scope(reservation, harvest)
    except (KeyError, TypeError) as exc:
        raise ValueError("review_cycle_reservation_unreadable") from exc

    # Harvest has already applied workbay_protocol.review_impact.is_blocking.
    rows = harvest["blocking_findings"]
    hunk_scope = harvest.get("hunk_scope_summary")
    has_hunk_scope = isinstance(hunk_scope, dict)
    try:
        if has_hunk_scope:
            rows = [row for row in rows if row.get("scope_downgraded") is not True]
        if named is not None:
            if has_hunk_scope:
                rows = [row for row in rows if str(row["finding_id"]) in named
                        or any(row.get(flag) is True for flag in
                               ("carried_over", "in_remediation_hunk", "escape_hatch", "unanchored"))]
            else:
                rows = [row for row in rows if str(row["finding_id"]) in named]
        blocking_ids = [str(row["finding_id"]) for row in rows]
        legacy = []
        fingerprints = []
        for row in rows:
            canonical_id, canonical_desc = _canonical_finding_identity(row)
            legacy.append(_finding_content_fingerprint(row["file_path"], canonical_desc))
            fingerprint_id = row["finding_id"]
            fingerprint = row.get("fingerprint")
            if canonical_id != str(fingerprint_id):
                fingerprint_id = canonical_id
                fingerprint = None
            # Match the database fingerprint for the original finding, including
            # older harvests that provide only the identity fields.
            fingerprints.append(fingerprint or json.dumps(
                [row["task_ref"], row["branch"], row["file_path"], fingerprint_id],
                ensure_ascii=False, separators=(",", ":"),
            ))
    except (AttributeError, KeyError, TypeError, ValueError) as exc:
        raise ValueError("gate_fingerprint_subject_unavailable") from exc

    evidence = {}
    if has_hunk_scope:
        if not all(isinstance(fp, str) and fp for fp in fingerprints):
            raise ValueError("gate_fingerprint_subject_unavailable")
        flagged = list(zip(rows, fingerprints, strict=True))
        evidence["escape_hatch_fingerprints"] = sorted({fp for row, fp in flagged if row.get("escape_hatch") is True})
        evidence["unanchored_fingerprints"] = sorted({fp for row, fp in flagged if row.get("unanchored") is True})
        if hunk_scope.get("applied") is True:
            evidence["in_remediation_hunk_fingerprints"] = sorted({
                fp for row, fp in flagged if row.get("in_remediation_hunk") is True
                and row.get("escape_hatch") is not True and row.get("unanchored") is not True
            })

    receipt = _read_host_receipt(repo, request["dispatch_id"], request["subject_branch"]) or {}
    source_scope = receipt.get("source_review_scope")
    for head in (source_scope.get("tip_sha") if isinstance(source_scope, dict) else None,
                 receipt.get("source_head"), hunk_scope.get("tip_sha") if has_hunk_scope else None):
        if isinstance(head, str) and _COMMIT_SHA_RE.fullmatch(head):
            evidence["reviewed_head"] = head
            break

    return dict(request, blocking_ids=blocking_ids, blocking_fingerprints=fingerprints,
                legacy_blocking_fingerprints=legacy), evidence


class _ReservationUnavailable(ValueError):
    """The committed ledger cannot establish ownership of the reservation."""


def reserved_row(repo: Path, identity: dict) -> dict:
    """Read the committed ledger inode without activating a writer transaction."""
    try:
        ledger = ReviewCycleLedger(authority(repo) / "review_cycle_ledger.json", trusted_policy())
        row = ledger._read()["rows"].get(identity["dispatch_id"])
        matches = (isinstance(row, dict) and row["decision"] == "reserved"
                   and row.get("dispatch_id") == identity["dispatch_id"]
                   and (row["subject_branch"], row["kind"]) == (identity["subject_branch"], identity["kind"]))
    except (_Hold, OSError, ValueError, KeyError, TypeError, subprocess.SubprocessError) as exc:
        raise _ReservationUnavailable("review_cycle_reservation_unreadable") from exc
    if not matches:
        raise _ReservationUnavailable("review_cycle_reservation_unavailable")
    return row


def listed_scope(row: dict, harvest: dict) -> set[str] | None:
    """Named IDs a listed-only final gate may judge; None for an unscoped gate.

    Named blockers the canonical harvest still carries as unverified stay in
    scope, so a remaining named blocker always stops.
    """
    if not row.get("listed_open_only"):
        return None
    carried = harvest.get("unverified_listed_finding_ids") or []
    return {str(fid) for fid in (*row["listed_blocking_ids"], *carried)}


def scope_harvest(repo: Path, identity: dict, harvest: dict) -> dict:
    """Bind a canonical gate harvest to its reserved listed-only scope.

    Severity, impact and finding status are untouched. Recorded out-of-scope
    candidates stay visible as follow-ups rather than terminal blockers.
    """
    cycle = identity.get("review_cycle") or {}
    row = cycle.get("row") or {}
    if cycle.get("status") != "reserved" or row.get("kind") != "gate" or "blocking_findings" not in harvest:
        return harvest
    try:
        named = listed_scope(reserved_row(repo, row), harvest)
    except ValueError as exc:
        # Unscoped is the stricter result; settlement re-reads the ledger itself.
        return {**harvest, "review_cycle_scope": {"status": "unavailable", "reason": str(exc)}}
    native_result = identity.get("native_result_sha256")
    if named is None or (isinstance(native_result, str) and native_result):
        # Native harvest classifies the full set against the remediation diff next.
        return harvest
    rows = harvest["blocking_findings"]
    return {**harvest, "blocking_findings": [item for item in rows if str(item["finding_id"]) in named],
            "review_cycle_scope": {"status": "listed_open_only", "listed_finding_ids": sorted(named),
                                   "followup_finding_ids": sorted(str(item["finding_id"]) for item in rows
                                                                  if str(item["finding_id"]) not in named)}}


_ORIGIN_FIELDS = {"origin_ok", "origin_guard"}
_REPAIR_REASONS = {
    "nonce_unavailable",
    "custom_loader",
    "unknown_layout",
    "scrubbed_sources",
    "path_guard_error",
    "probe_failed_or_timed_out",
    "invalid_attestation",
}


def _unique_fields(pairs):
    fields = dict(pairs)
    if len(fields) != len(pairs):
        raise ValueError("duplicate_field")
    return fields


def _strip_origin_fields(phases: dict) -> bool:
    """Remove only complete, validated producer metadata from the private decode."""
    sync = phases.get("sync")
    proven_sync = isinstance(sync, dict) and _ORIGIN_FIELDS <= sync.keys()
    if proven_sync:
        ok, guard = sync.pop("origin_ok"), sync.pop("origin_guard")
        if not (
            (type(ok) is int and ok == 1 and guard == "verified_roots")
            or (ok is None and guard == "skipped_no_guarded_roots")
        ):
            return False

    # The first refusal survives a rebuild. Only a successful sync proves repair.
    if "origin_guard" in phases:
        refusal = phases.pop("origin_guard")
        if (
            not proven_sync
            or not isinstance(refusal, dict)
            or set(refusal) != {"origin_guard", "reason"}
            or refusal["origin_guard"] != "refused"
            or not isinstance(refusal["reason"], str)
            or refusal["reason"] not in _REPAIR_REASONS
        ):
            return False

    uv_sync = phases.get("uv_sync")
    if isinstance(uv_sync, dict) and _ORIGIN_FIELDS <= uv_sync.keys():
        if (
            uv_sync.get("status") != "skipped_no_pyproject"
            or uv_sync.pop("origin_ok") is not None
            or uv_sync.pop("origin_guard") != "skipped_no_pyproject"
        ):
            return False
    # Half pairs and misplaced fields remain unknown to the strict phase schema.
    return True


def _pre_model_phases(path: Path, *, execution: bool = False) -> bool:
    """Validate the native VM phase schema; later or unknown phases charge."""
    phases = json.loads(path.read_bytes(), object_pairs_hook=_unique_fields)
    if (not isinstance(phases, dict) or type(phases.get("schema_version")) is not int
            or phases["schema_version"] != 1
            or set(phases) != {"schema_version", "partial", "warm_skip", "vm_span", "vm_setup", "phases"}
            or type(phases["partial"]) is not bool or type(phases["warm_skip"]) is not bool
            or type(phases["vm_span"]) is not int or phases["vm_span"] < 0
            or type(phases["vm_setup"]) is not int or phases["vm_setup"] != phases["vm_span"]
            or not isinstance(phases["phases"], dict)
            or not _strip_origin_fields(phases["phases"])):
        return False
    before_model = {"remote_preamble", "archive_extract", "git_init", "sync", "uv_sync", "uv_cache"}
    if execution:
        if "execution_preflight" not in phases["phases"] or phases["partial"] is not True:
            return False
        before_model.update(("agent_launch", "execution_preflight"))
    for name, phase in phases["phases"].items():
        if (name not in before_model or not isinstance(phase, dict)
                or not {"side", "start_ts", "end_ts", "duration_s"} <= set(phase)
                or set(phase) - {"side", "start_ts", "end_ts", "duration_s", "status"}
                or phase["side"] != "vm"
                or any(type(phase[key]) is not int or phase[key] < 0
                       for key in ("start_ts", "end_ts", "duration_s"))
                or phase["end_ts"] - phase["start_ts"] != phase["duration_s"]
                or ("status" in phase and not isinstance(phase["status"], str))):
            return False
    return True


def _shell_defer_before_model(phases: str, provenance: str, *output_paths: str | None) -> bool:
    """Consume the synchronous transport's nonce-scoped evidence for exit 75."""
    def artifact_size(path: str | None) -> int | None:
        if not path:
            return None
        try:
            info = Path(path).lstat()
        except FileNotFoundError:
            return None
        if not stat.S_ISREG(info.st_mode):
            raise ValueError("nonregular transport artifact")
        return info.st_size

    try:
        if any(artifact_size(path) for path in output_paths):
            return False
        provenance_size = artifact_size(provenance)
        if provenance_size is not None and (
            provenance_size > 65536 or _model_or_unknown_evidence(json.loads(Path(provenance).read_bytes())) is not None
        ):
            return False
        phase_size = artifact_size(phases)
        return phase_size is None or (phase_size <= 65536 and _pre_model_phases(Path(phases)))
    except (OSError, ValueError):
        return False


def native_collect_outcome(bundle: Path, dispatch_id: str, recorded_rc: str | None, *,
                           receipt: dict | None = None) -> str:
    """Refund only native pre-model proof bound to the retained host request.

    Wrapper digests authenticate bytes, not their meaning. Reuse the native
    source-to-sandbox schema validator, then bind the nonce/ref to the host's
    submit receipt. Missing authority, false markers and contradictory phase
    evidence charge; the synthetic sandbox commit is never the original head.
    """
    from .adapters.remote_exec import _RC_ADMISSION_DEFERRED, _source_provenance_from_json
    from .offload_pass import OffloadOutcome
    error = OffloadOutcome.ERROR.value
    try:
        done = json.loads((bundle / "done.json").read_bytes())
        stdout = (bundle / "stdout").read_bytes()
        manifest = json.loads((bundle / "artifacts.json").read_bytes())
        files = manifest["files"]
        present = {path.name for path in (bundle / "artifacts").iterdir()}
        authentic = (type(done["schema_version"]) is int and done["schema_version"] == 1
                     and done["job_id"] == dispatch_id and type(done["rc"]) is int and str(done["rc"]) == recorded_rc
                     and done["reason"] is None and type(done["stdout_bytes"]) is int
                     and done["stdout_bytes"] == len(stdout)
                     and done["stdout_sha256"] == hashlib.sha256(stdout).hexdigest()
                     and set(manifest) == {"job_id", "files"} and manifest["job_id"] == dispatch_id
                     and isinstance(files, dict) and present == set(files)
                     and all(hashlib.sha256((bundle / "artifacts" / key).read_bytes()).hexdigest() == digest
                             for key, digest in files.items()))
        allowed = _PRE_MODEL_ARTIFACTS | ({"stream-out", "preflight-effect-out"} if done["rc"] == 7 else set())
        if (not authentic or done["rc"] not in {_RC_ADMISSION_DEFERRED, 7} or stdout
                or not present <= allowed or "provenance-out" not in present
                or ("stream-out" in present and (bundle / "artifacts/stream-out").read_bytes())):
            return error
        if receipt["identity"]["dispatch_id"] != dispatch_id or receipt["state"] != "transport_started":
            return error
        native = receipt["native_dispatch"]
        proof, reason = _source_provenance_from_json(bundle / "artifacts/provenance-out",
            branch=receipt["source_branch"], head_sha=receipt["source_head"], head_tree=receipt["source_tree"])
        fields = {"schema_version", "dispatch_nonce", "requested_branch", "requested_ref", "agent_spec_head_sha",
                  "dispatch_ref", "remote_source_commit", "remote_source_tree", "sandbox_base_commit",
                  "sandbox_base_tree", "history_stripped"}
        if done["rc"] == 7:
            if (reason or execution_refusal_reason(receipt, proof, done["rc"], effect=json.loads((bundle / "artifacts/preflight-effect-out").read_bytes())) is None
                    or "phases-out" not in present or not _pre_model_phases(bundle / "artifacts/phases-out", execution=True)):
                return error
            return OffloadOutcome.DISPATCH_REFUSED.value
        if (reason or proof is None or set(proof) != fields or type(proof["schema_version"]) is not int
                or re.fullmatch(r"[0-9]+-[0-9a-f]{16}", native["dispatch_nonce"]) is None
                or proof["dispatch_nonce"] != native["dispatch_nonce"]
                or proof["dispatch_ref"] != native["dispatch_ref"]):
            return error
        if "phases-out" in present and not _pre_model_phases(bundle / "artifacts/phases-out"):
            return error
    except (OSError, ValueError, KeyError, TypeError, AttributeError):
        return error
    return OffloadOutcome.ADMISSION_DEFERRED.value


def _attached_unjudged(repo: Path, state_dir: Path, dispatch_id: str, row: dict) -> dict:
    """Read the attached carrier's actual producers, never a submitted result.

    No detached native_dispatch/native_completion is inferred. The publisher's
    invocation, the protected transfer token and managed identity are bound by
    the evidence digest, together with the exact immutable producer bytes.
    """
    from .adapters.remote_exec import _provider_error_from_stream
    from .offload_pass import _pass_state_path
    from .offload_pass_recovery import read_dispatch_receipt, regular_file_bytes, stream_turn_facts
    from .review_ratchet import review_pass_view

    _, protected, protected_raw = read_dispatch_receipt(repo, dispatch_id)
    managed = protected["managed_identity"]
    pass_id = managed["pass_id"]
    if not re.fullmatch(r"[A-Za-z0-9_.-]+", pass_id):
        raise ValueError("unjudged_pass_identity")
    pass_path = _pass_state_path(state_dir, pass_id)
    pass_raw = regular_file_bytes(pass_path, root=state_dir)
    record = review_pass_view(json.loads(pass_raw))
    result = record.get("result") or {}
    harvest = result.get("findings_harvest") or {}
    expected = dict(dispatch_id=dispatch_id, subject_branch=row["subject_branch"], kind="gate")
    reservation = protected["decision"]
    stable = ("dispatch_id", "subject_branch", "kind", "decision", "round", "required_route", "activated_at")
    if (protected["identity"] != expected or row["kind"] != "gate"
            or protected.get("state") != "transport_started" or protected.get("settlement_owner") != "engine"
            or not isinstance(protected.get("token"), str) or not protected["token"]
            or reservation.get("status") != "reserved"
            or any(reservation["row"].get(key) != row.get(key) for key in stable)
            or record.get("review_cycle") != reservation
            or (result.get("review_cycle") or {}).get("reservation") != reservation
            or record.get("status") != "done" or record.get("superseded_invocations")
            or result.get("outcome") != "error"
            or result.get("failed_stage") != "execute" or result.get("history_complete") is not True
            or result.get("commit_landed") is not False
            or harvest.get("status") != "skipped" or harvest.get("reason") != "no_review_turn"
            or harvest.get("salvage_suppressed") != "dispatch_refusal"
            or result.get("review_verdict") is not None or result.get("provider_error_code") != "turn_failed"
            or any(record.get(key) != value or result.get(key) != value for key, value in managed.items())
            or any(record.get(key) != result.get(key) for key in
                   ("branch", "base_sha", "tip_sha", "agent_stream_path", "review_cycle_dispatch_id",
                    "review_cycle_subject_branch", "dispatch_id"))
            or record.get("dispatch_id") != pass_id + "-prepared"
            or record.get("review_cycle_dispatch_id") != dispatch_id
            or record.get("review_cycle_subject_branch") != row["subject_branch"]
            or protected["managed_source"]["branch"] != record.get("branch")
            or protected["managed_source"]["head_sha"] != record.get("tip_sha")
            or re.fullmatch(r"[0-9a-f]{32}", record.get("invocation_token", "")) is None):
        raise ValueError("unjudged_attached_identity")
    scope = protected["source_review_scope"]
    if any(scope.get(key) != value for key, value in {
        "task_ref": managed["task_ref"], "lane_id": managed["lane_id"],
        "tip_sha": record["tip_sha"], "source_branch": record["branch"],
        "source_tree": protected["managed_source"]["head_tree"],
        "review_cycle_subject_branch": row["subject_branch"],
    }.items()):
        raise ValueError("unjudged_source_scope")
    stream_path = Path(record["agent_stream_path"])
    stream_raw = regular_file_bytes(stream_path, root=state_dir)
    # The adapter's native spool spec names the branch, source and enforced route.
    spec_raw = regular_file_bytes(stream_path.parent / "spec.json", root=state_dir)
    spec = json.loads(spec_raw)
    route = spec["routing_effective"]
    facts = stream_turn_facts(stream_raw)
    events = [json.loads(line) for line in stream_raw.splitlines() if line.strip()]
    if (spec.get("spec_version") != 2 or spec.get("backend_id") != "codex-remote"
            or spec.get("branch") != record["branch"] or spec.get("head_sha") != record["tip_sha"]
            or (row["required_route"] is not None and (
                route.get("model") != row["required_route"]["model"]
                or route.get("effort") != row["required_route"]["effort"]))
            or facts != dict(turn_started=1, turn_completed=0, turn_failed=1, malformed_lines=0)
            or not events or events[-1].get("type") != "turn.failed"
            or _provider_error_from_stream(stream_path) is None):
        raise ValueError("unjudged_terminal_provider_required")
    # Re-read after the adapter parser, so its path read cannot introduce an
    # observation from different bytes. All producer reads are regular/no-link.
    if regular_file_bytes(stream_path, root=state_dir) != stream_raw:
        raise ValueError("unjudged_evidence_changed")
    proof = dict(schema="workbay/attached-unjudged-gate@1", dispatch_id=dispatch_id,
                 invocation_token=record["invocation_token"], managed_identity=managed,
                 transfer_token_sha256=hashlib.sha256(protected["token"].encode()).hexdigest(),
                 pass_sha256=hashlib.sha256(pass_raw).hexdigest(),
                 receipt_sha256=hashlib.sha256(protected_raw).hexdigest(),
                 stream_sha256=hashlib.sha256(stream_raw).hexdigest(),
                 spec_sha256=hashlib.sha256(spec_raw).hexdigest())
    return proof


def unjudged_gate(request: dict, *, repo: Path, state_dir: Path | None = None) -> dict:
    """Public attached SAME-JOB inspect/settle; stdin accepts no result or paths.

    inspect_unjudged returns CAS values; settle_unjudged requires exactly those
    values. Only the ledger is written. The old pass and all receipts stay bytes.
    """
    from .offload_pass import _pass_state_path
    from .offload_pass_recovery import EvidenceHold, read_dispatch_receipt
    from .terminal_history_repair import _dispatch_lock, _pass_publication
    state_dir = state_dir or repo / ".task-state"
    try:
        operation, dispatch_id = request["operation"], request["dispatch_id"]
        fields = {"operation", "dispatch_id"}
        if operation == "settle_unjudged":
            fields |= {"expected_pass_sha256", "expected_receipt_sha256", "expected_evidence_sha256"}
        if operation not in {"inspect_unjudged", "settle_unjudged"} or set(request) != fields:
            raise ValueError("invalid_protocol")
        ledger = ReviewCycleLedger(authority(repo) / "review_cycle_ledger.json", trusted_policy())
        receipt_path, protected, _ = read_dispatch_receipt(repo, dispatch_id)
        def authenticate(row):
            try:
                proof = _attached_unjudged(repo, state_dir, dispatch_id, row)
            except (EvidenceHold, OSError, ValueError, KeyError, TypeError, AttributeError) as exc:
                raise _Hold(str(exc)) from exc
            digest = hashlib.sha256(json.dumps(proof, sort_keys=True).encode()).hexdigest()
            if operation == "settle_unjudged" and any(request["expected_" + key] != value for key, value in {
                "pass_sha256": proof["pass_sha256"], "receipt_sha256": proof["receipt_sha256"],
                "evidence_sha256": digest,
            }.items()):
                raise _Hold("unjudged_evidence_changed")
            return proof
        if operation == "inspect_unjudged":
            proof = authenticate(ledger._read()["rows"][dispatch_id])
            return dict(status="ready", dispatch_id=dispatch_id, usage="UNKNOWN", judgment="incomplete",
                        expected_pass_sha256=proof["pass_sha256"], expected_receipt_sha256=proof["receipt_sha256"],
                        expected_evidence_sha256=hashlib.sha256(json.dumps(proof, sort_keys=True).encode()).hexdigest())
        # Same producer fences as native publication, then the atomic ledger
        # transaction re-authenticates evidence before any mutation (CON-11).
        with _dispatch_lock(receipt_path), _pass_publication(
                _pass_state_path(state_dir, protected["managed_identity"]["pass_id"])):
            return asdict(ledger.settle_unjudged(dispatch_id, authenticate=authenticate))
    except (EvidenceHold, _Hold, OSError, ValueError, KeyError, TypeError, AttributeError,
            subprocess.SubprocessError) as exc:
        return dict(status="ledger_hold", reason=str(exc))


def main() -> None:
    try:
        if sys.argv[1:] == ["absent-source-report"]:
            result = absent_source_report(Path.cwd())
        else:
            request = json.load(sys.stdin)
            result = dispatch(request)
    except (ValueError, TypeError) as exc:
        result = LedgerDecision("ledger_hold", str(exc))
    print(json.dumps(asdict(result) if isinstance(result, LedgerDecision) else result))


if __name__ == "__main__":
    main()


@contextmanager
def _ordinary_shell_receipt(repo: Path, path: Path, settled: LedgerDecision | None = None) -> Iterator[dict | None]:
    """Exclude provider-owned rows under the same receipt lock used to settle them."""
    with path.with_suffix(".lock").open("a+b") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        receipt = json.loads(path.read_bytes())
        identity = receipt["identity"]
        if isinstance(settled, SettlementDecision):
            row = settled.row  # immutable terminal decision, including an exhausted refusal
        else:
            # Holds and pending observations cannot establish ownership. The committed
            # ledger inode is readable even while its next transaction is contended.
            try:
                row = reserved_row(repo, identity)
            except _ReservationUnavailable:
                row = None
        if not row or "provider_refusal" in row or any(row.get(key) != value for key, value in identity.items()):
            yield None
        else:
            yield receipt


class _NativeCompletionChanged(ValueError):
    """An observed rc or outcome conflicts with the protected receipt."""


def _record_native_completion(receipt: dict, rc: str, outcome: str) -> bool:
    completion = dict(rc=rc, outcome=outcome)
    if "native_completion" in receipt:
        if receipt["native_completion"] != completion:
            raise _NativeCompletionChanged("native_completion_changed")
        return False
    receipt["native_completion"] = completion
    return True


def _extract_observed_spend_usd(result: dict, provenance: dict) -> float | None:
    """Read the first finite, non-negative vendor cost from host collection artifacts."""
    for artifact in (result, provenance):
        if not isinstance(artifact, dict):
            continue
        usage = artifact.get("token_usage")
        for cost in (artifact.get("total_cost_usd"), usage.get("total_cost_usd") if isinstance(usage, dict) else None):
            if _valid_spend(cost):
                return float(cost)
    return None


def _publish_native_completion(
    repo: Path, path: Path, rc: str, outcome: str, *, observed_spend_usd: float | None = None,
) -> dict | None:
    """Persist an ordinary host observation before harvest reads the receipt."""
    with _ordinary_shell_receipt(repo, path) as receipt:
        if receipt is None:
            return None
        changed = _record_native_completion(receipt, rc, outcome)
        if observed_spend_usd is not None and "observed_spend_usd" not in receipt:
            receipt["observed_spend_usd"] = observed_spend_usd
            changed = True
        if changed:
            _save(path, receipt)
        return receipt


def _record_execution_refusal(repo: Path, receipt: dict, provenance: dict, rc: str, effect_path: Path) -> str:
    """Only a proof bound to a committed reservation can authorize the refund."""
    try:
        record_native_pre_model_refusal(repo, phase="execution_preflight", active=receipt,
                                       execution=dict(provenance=provenance, rc=rc, effect=read_execution_effect(effect_path)))
    except _ReservationUnavailable:
        return "error"
    return "dispatch_refused"


def shell_entry() -> None:
    """Private shell bridge; the public module stdin protocol stays reserve/settle."""
    mode, dispatch_id, subject, kind, spec, proposal = sys.argv[1:7]
    repo = Path.cwd()
    if mode == "bind":
        path = _receipt_path(repo, dispatch_id)
        nonce, ref = sys.argv[7:9]
        if re.fullmatch(r"[0-9]+-[0-9a-f]{16}", nonce) is None or not ref.endswith("-" + nonce):
            raise ValueError("native_dispatch_identity_invalid")
        with path.with_suffix(".lock").open("a+b") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            receipt = json.loads(path.read_bytes())
            native = dict(dispatch_nonce=nonce, dispatch_ref=ref)
            if receipt["state"] != "transport_started" or receipt.get("native_dispatch", native) != native:
                raise ValueError("native_dispatch_identity_changed")
            receipt["native_dispatch"] = native
            if len(sys.argv) == 10 and sys.argv[9]:
                import base64
                context = json.loads(base64.b64decode(sys.argv[9], validate=True))
                if (not isinstance(context, dict) or set(context) != {"binding", "admission_id", "host_admission_base", "host_admission_tree"}
                        or receipt.get("native_production_context", context) != context):
                    raise ValueError("native_production_context_invalid")
                receipt["native_production_context"] = context
            _save(path, receipt)
        return
    if mode == "reserve":
        token = os.environ.get("WORKBAY_REVIEW_CYCLE_TOKEN")
        receipt = shell_reserve(repo, Path(spec), dispatch_id=dispatch_id, subject_branch=subject, kind=kind,
                                canon_proposal_path=proposal or None, token=token)
        decision = receipt["decision"]
        if token and decision["status"] != "reserved":
            try:
                _record_shell_reserve_refusal(repo, dispatch_id=dispatch_id, subject_branch=subject, kind=kind,
                                              token=token, detail=str(decision.get("reason") or ""))
            except (OSError, ValueError, KeyError, TypeError, subprocess.SubprocessError):
                pass  # no proof: the attempt stays charged (SECD-05)
    else:
        receipt = json.loads(_receipt_path(repo, dispatch_id).read_text())
        rc, result_path, provenance_path, patch_path = sys.argv[7:11]
        def read(path):
            try:
                return json.loads(Path(path).read_text()) if path else {}
            except (OSError, ValueError):
                return {}
        result, provenance = read(result_path), read(provenance_path)
        stream_path = sys.argv[11] if mode in {"settle", "premodel"} and len(sys.argv) >= 12 else None
        phases_path = sys.argv[12] if mode == "settle" and len(sys.argv) == 13 else ""
        provider_refusal = provider_refusal_proof(stream_path, spec, result=result_path, patch=patch_path,
                                                 refusal_code=rc) if rc == "18" else None
        started = _model_or_unknown_evidence(provenance) is not None
        patch = bool(patch_path and Path(patch_path).is_file() and Path(patch_path).stat().st_size)
        # Only the synchronous build passes a phases locator after checking
        # its VM outbox. Pending submits and interrupted transports lack it.
        outcome = "remote_job_pending" if mode == "pending" else (
            "transport_failure" if mode == "premodel" and not started and not result and not patch else "error")
        if rc == "75" and (phases_path or mode == "premodel"):
            if not _shell_defer_before_model(
                phases_path, provenance_path, result_path, stream_path, patch_path,
            ):
                outcome = "error"
            elif phases_path:
                outcome = "admission_deferred"
        identity = receipt["identity"]
        artifacts = dict(result=result_path, provenance=provenance_path, patch=patch_path)
        if stream_path is not None:
            artifacts["stream"] = stream_path
        if provider_refusal is not None:
            if identity != dict(dispatch_id=dispatch_id, subject_branch=subject, kind=kind):
                raise ValueError("dispatch_identity_mismatch")
            settlement = _retry_busy(lambda: _settle_provider_refusal(
                repo, identity, provider_refusal, outcome="dispatch_refused", refusal_reason="provider_model_refused",
                judgment=bool(result), commit_landed=patch, producer_artifacts=artifacts,
                native_rc=rc if mode == "settle" else None))
            if settlement is not None:
                print("remote_agent: review_cycle " + json.dumps(asdict(settlement), sort_keys=True), file=sys.stderr)
                return
            outcome = "error"  # producer evidence changed during proof or backoff
        path = _receipt_path(repo, dispatch_id)
        if mode == "settle":  # only a completed synchronous run has a native rc
            # This call owns the transport exit and retained producer files.
            # Never infer no-work from generic exit7 or from result JSON.
            if not started and not result and not patch:
                effect_path = Path(provenance_path + ".effect")
                if execution_refusal_reason(receipt, provenance, rc, effect=read_execution_effect(effect_path)) is not None:
                    outcome = _record_execution_refusal(repo, receipt, provenance, rc, effect_path)
            receipt = _publish_native_completion(
                repo, path, rc, outcome, observed_spend_usd=_extract_observed_spend_usd(result, provenance),
            )
        harvest = harvest_shell_gate(repo, receipt, result) if receipt is not None and kind == "gate" and result else None
        settlement = settle_actual(repo, identity, outcome=outcome, model_started=started,
                                   judgment=bool(result), commit_landed=patch, harvest=harvest)
        decision = asdict(settlement)
        with _ordinary_shell_receipt(repo, path, settlement) as receipt:
            if receipt is not None:
                receipt_changed = False
                # These extra pending arguments come from the host submit call, never
                # from collected artifacts or the worker's result payload.
                if mode == "pending" and len(sys.argv) == 13:
                    nonce, ref = sys.argv[11:13]
                    if re.fullmatch(r"[0-9]+-[0-9a-f]{16}", nonce) is None or not is_transport_ref(ref, nonce):
                        raise ValueError("native_dispatch_identity_invalid")
                    native = dict(dispatch_nonce=nonce, dispatch_ref=ref)
                    if receipt.get("native_dispatch", native) != native:
                        raise ValueError("native_dispatch_identity_changed")
                    receipt_changed = "native_dispatch" not in receipt
                    receipt["native_dispatch"] = native
                if _record_settlement(receipt, decision):
                    receipt["producer_artifacts"] = artifacts
                    receipt_changed = True
                if receipt_changed:
                    _save(path, receipt)
    print("remote_agent: review_cycle " + json.dumps(decision, sort_keys=True), file=sys.stderr)
    if mode == "reserve" and decision["status"] != "reserved":
        raise SystemExit(76)


def canonical_subject_resolution(repo: Path, state_dir: Path, *, task_ref: str, branch: str,
                                 pass_id: str, orchestrator_root: Path) -> SubjectResolution:
    """Resolve prior continuity and every current holder before reservation."""
    return _canonical_source(repo, state_dir, task_ref=task_ref, branch=branch, pass_id=pass_id,
                             orchestrator_root=orchestrator_root)[0]


def _canonical_source(repo: Path, state_dir: Path, *, task_ref: str, branch: str, pass_id: str,
                      orchestrator_root: Path, close_releases: list | None = None) -> tuple[SubjectResolution, dict | None]:
    from workbay_handoff_mcp.config import RuntimeConfig
    from workbay_handoff_mcp.runtime import configure_runtime

    from .review_ratchet import load_context, proven_task_subject

    context = load_context(repo, state_dir, task_ref=task_ref, branch=branch, current_pass_id=pass_id,
                           orchestrator_root=orchestrator_root, initial_context=False)
    configure_runtime(RuntimeConfig.for_repo(orchestrator_root))
    proof = proven_task_subject(repo, orchestrator_root, task_ref, branch=branch)
    if proof is None:
        proof = _historical_admission_subject(repo, orchestrator_root, task_ref, branch)
    retained = retained_subject_resolution(
        repo, branch, proof, orchestrator_root=orchestrator_root, close_releases=close_releases,
    )
    if context is None or not context.preceding_pass_id:
        return retained, proof
    resolved = _preceding_subject(repo, state_dir, context.preceding_pass_id, branch, orchestrator_root, retained, proof)
    return resolved, proof


def _preceding_subject(repo: Path, state_dir: Path, prior_pass: str, branch: str, orchestrator_root: Path,
                       retained: SubjectResolution, proof: dict | None) -> SubjectResolution:
    receipt = json.loads((state_dir / f"review-receipt-{prior_pass}.json").read_text())
    identity = receipt["identity"]
    subject = identity.get("review_cycle_subject_branch") or identity["branch"]
    dispatch_id = identity.get("review_cycle_dispatch_id") or prior_pass
    if not isinstance(dispatch_id, str) or not dispatch_id:
        raise ValueError("review_cycle_subject_unresolvable")
    # A validated prior review proves its own binding, but cannot hide another
    # unresolved holder or turn a historical foreign mischarge into authority.
    previous_proven = subject in {branch, identity["branch"]} or (
        proof is not None and proof.get("subject_branch") == subject)
    if retained.status == "held_missing_proof":
        previous_name = hashlib.sha256(dispatch_id.encode()).hexdigest() + ".json"
        previous_only = (previous_proven and proof is not None and retained.error is None
                         and len(retained.holding) == 1
                         and retained.holding[0].get("receipt") == previous_name
                         and retained.holding[0].get("source_branch") == identity["branch"]
                         and retained.holding[0].get("source_head") == identity.get("tip_sha")
                         and retained.holding[0].get("subject") == subject
                         and not retained.holding[0].get("missing_proof")
                         and "holder_release_revalidation" not in retained.holding[0].get("predicates_tried", [])
                         # A git-derived hold (holder_blocks) is never discharged by a prior review.
                         and retained.holding[0].get("blocks") not in (True, "unknown"))
        return SubjectResolution("continuation_proven", subject, retained.holding) if previous_only else retained
    if retained.status == "continuation_proven" and retained.same_task_terminal_continuation:
        continued = _same_task_preceding_review(identity, branch, retained)
        if continued is not None:
            return continued
    if retained.holding and any(row.get("subject") != subject for row in retained.holding):
        named = _named_subject_holders(repo, orchestrator_root, list(retained.holding))
        return SubjectResolution("held_missing_proof", subject, retained.holding,
                                 "preceding review and retained holder subject agreement", holders=tuple(named))
    if previous_proven:
        return SubjectResolution("continuation_proven", subject, retained.holding)
    holder = dict(receipt=hashlib.sha256(dispatch_id.encode()).hexdigest() + ".json",
                  dispatch_id=dispatch_id, subject=subject, source_branch=identity["branch"],
                  source_head=identity.get("tip_sha"), has_source_task_subject=False,
                  predicates_tried=["preceding_review_subject_binding"])
    named = _named_subject_holders(repo, orchestrator_root, [holder])
    return SubjectResolution("held_missing_proof", subject, (holder,),
                             "authenticated preceding review subject continuation proof", holders=tuple(named))


def _same_task_preceding_review(identity: dict, branch: str, retained: SubjectResolution) -> SubjectResolution | None:
    """The replacement's own published review continues its typed same-task account.

    ``retained`` was authorized by ``_terminal_same_task_continuation`` (the
    typed marker), so the incoming branch is charged to the terminal, settled
    account ``retained.subject_branch``. A review pass published from the
    incoming branch itself does not name a new subject:

    * a gate/external review receipt names the charged account explicitly
      (``review_cycle_subject_branch``) and must name exactly that account;
    * an internal-review receipt names only its branch; it is charged to the
      retained account, never reset to the incoming branch.

    Every retained row must charge that same account. Anything else (another
    branch's receipt, a foreign or different subject, a missing account)
    returns ``None`` so the unchanged fail-closed paths decide.
    """
    account = retained.subject_branch
    if not isinstance(account, str) or not account or identity.get("branch") != branch:
        return None
    if any(row.get("subject") != account for row in retained.holding):
        return None
    named = identity.get("review_cycle_subject_branch")
    if named and named != account:
        return None
    return SubjectResolution("continuation_proven", account, retained.holding, same_task_terminal_continuation=True)


def canonical_subject(repo: Path, state_dir: Path, *, task_ref: str, branch: str,
                      pass_id: str, orchestrator_root: Path) -> str:
    """Compatibility value boundary: a held resolution raises before a reserve."""
    return _require_resolved_subject(canonical_subject_resolution(
        repo, state_dir, task_ref=task_ref, branch=branch, pass_id=pass_id, orchestrator_root=orchestrator_root))


class RegistryAmbiguous(ValueError):
    """Keep the refusal string stable while naming every conflicting lane."""

    def __init__(self, lane_ids: list[str]) -> None:
        super().__init__("review_cycle_registry_ambiguous")
        self.lane_ids = sorted(lane_ids)


def registered_lane(repo: Path, branch: str) -> tuple[object, dict] | None:
    """Read the existing primary-worktree runtime registry when deployed.

    Retained rows of every status still count; only a validated registry
    correction sets a misregistered row aside.
    """
    config, lanes = _registry_rows(repo, branch)
    if len(lanes) > 1:
        raise RegistryAmbiguous([row["lane_id"] for row in lanes])
    return (config, lanes[0]) if lanes else None


def _issuing_lane(repo: Path, branch: str) -> tuple[object, dict] | None:
    """Authenticate the registration at this checkout before charging or transferring."""
    from workbay_handoff_mcp.enums import LIVE_LANE_STATUSES

    from .review_ratchet import _same_worktree

    registered = registered_lane(authority(repo).parent.parent, branch)
    if registered is not None:
        lane = registered[1]
        if (lane["status"] not in LIVE_LANE_STATUSES
                or not _same_worktree(lane["worktree_path"], _git(repo, "rev-parse", "--show-toplevel"))
                or _subject_probe(repo, "symbolic-ref", "--quiet", "HEAD").stdout.strip()
                != "refs/heads/" + branch.removeprefix("refs/heads/")):
            raise ValueError("review_cycle_issuing_worktree_unproven")
    return registered


def _registry_rows(repo: Path, branch: str) -> tuple[object, list[dict]]:
    from workbay_handoff_mcp.config import RuntimeConfig
    from workbay_handoff_mcp.runtime import configure_runtime
    config = RuntimeConfig.for_repo(repo)
    if not config.db_path.exists():
        return config, []
    configure_runtime(config)
    return config, _current_lane_rows(branch)


def _current_lane_rows(branch: str) -> list[dict]:
    from workbay_handoff_mcp.lanes_api import resolve_lane_by_branch

    response = resolve_lane_by_branch(branch)
    if not response.get("ok"):
        raise ValueError("review_cycle_registry_unavailable")
    lanes = (response.get("data") or {}).get("current")
    if not isinstance(lanes, list) or any(not isinstance(row, dict) for row in lanes):
        raise ValueError("review_cycle_registry_unavailable")
    return lanes


ISSUANCE_OWNER_UNPROVEN = "source-time issuer binding or terminal status of every possible issuer"


@dataclass(frozen=True)
class _ReceiptHolder:
    task_ref: str | None
    lane_id: str | None
    lane: dict | None
    competing: tuple[dict, ...]
    mismatch: bool
    #: Competing rows in this state are possible issuers, never an attribution.
    owner_unproven: bool = False

    @property
    def unresolved(self) -> tuple[dict, ...]:
        return tuple(row for row in self.competing if row.get("status") != "closed")


def _registration_history(conn, task_ref: str | None = None) -> list[dict]:
    from workbay_handoff_mcp.import_export import registration_history

    return registration_history(conn, task_ref)


def _possible_issuers(config, source: str) -> list[dict]:
    """Exclude only registrations proved never to have used the source name.

    A database-owned coordination epoch bounds which rows were *inserted*
    under the identity-change trigger. For the nth surviving insert after its
    high-water, the insertion cursor was at least n. Equality at read time
    proves that row has never moved. Deleted rows and intervening changes can
    only increase the cursor. Pre-epoch rows (including migrated NULLs) and
    rows without this exclusion stay in the set regardless of current branch.
    This bound says nothing about which registration issued a dispatch.
    """
    from workbay_handoff_mcp.coordination_declaration import (
        CoordinationUnknown,
        _epoch_bound,
        _stale_triggers,
        observation_triggers,
    )
    from workbay_handoff_mcp.lanes_recording import _normalize_branch_lookup_name
    from workbay_handoff_mcp.shared_schema import _open_bounded_roster_read_connection

    if not config.db_path.exists():
        return []
    with closing(_open_bounded_roster_read_connection(config.db_path, busy_timeout_ms=5000)) as conn:
        conn.execute("BEGIN")
        try:
            epoch = None if _stale_triggers(conn, observation_triggers()) else _epoch_bound(conn)
        except CoordinationUnknown:
            epoch = None
        rows = _registration_history(conn)
    candidates = []
    inserts = 0
    source_name = _normalize_branch_lookup_name(source)
    for row in rows:
        if epoch is not None and row["id"] > epoch[0]:
            inserts += 1
            current_name = _normalize_branch_lookup_name(row["branch"])
            if current_name and source_name and current_name != source_name and row.get("identity_seq") == inserts:
                continue
        candidates.append(dict(row))
    return candidates


def _receipt_holder(repo: Path, receipt: dict, branch: str) -> _ReceiptHolder:
    """Only protected issuance stamps can identify a registration."""
    from .review_ratchet import _short_branch

    config, rows = _registry_rows(repo, branch)
    snapshot = receipt.get("source_task_subject")
    stamps = []
    if isinstance(snapshot, dict) and _short_branch(snapshot.get("subject_branch")) == _short_branch(branch):
        stamps.append(snapshot)
    source = branch == receipt.get("source_branch")
    issuer = receipt.get("source_issuer") if source else None
    if source:
        for key in ("managed_identity", "source_issuer"):
            if key in receipt:
                stamps.append(receipt[key])
    if not stamps:
        try:
            candidates = _possible_issuers(config, branch) if source else rows
        except (ValueError, KeyError, TypeError, sqlite3.Error):
            # A partial inventory can name known contenders but cannot certify
            # universal terminality. Carry the missing evidence to admission.
            return _ReceiptHolder(None, None, None, tuple(rows), True, owner_unproven=True)
        return _ReceiptHolder(None, None, None, tuple(candidates), False, owner_unproven=True)

    keys = [(stamp.get("task_ref"), stamp.get("lane_id")) if isinstance(stamp, dict) else (None, None)
            for stamp in stamps]
    task, lane_id = keys[0]
    if (not all(isinstance(value, str) and value for value in (task, lane_id))
            or not all(key == keys[0] for key in keys)
            or (source and "source_issuer" in receipt and not _matches_issuer_binding(issuer, task, lane_id))):
        return _ReceiptHolder(None, None, None, tuple(rows), True)
    def matches_stamp(row):
        return ((row["task_ref"], row["lane_id"]) == (task, lane_id)
                and (issuer is None or row["id"] == issuer["row_id"]))

    matches = [row for row in rows if matches_stamp(row)]
    if config.db_path.exists() and (not matches or issuer is None):
        from workbay_handoff_mcp.shared_schema import _open_bounded_roster_read_connection

        try:
            with closing(_open_bounded_roster_read_connection(config.db_path, busy_timeout_ms=5000)) as conn:
                conn.execute("BEGIN")
                historical = [row for row in _registration_history(conn, task) if matches_stamp(row)]
        except (ValueError, KeyError, TypeError, sqlite3.Error):
            return _ReceiptHolder(None, None, None, tuple(rows), True)
        # Textual stamps may now match several incarnations. A live row set
        # aside by a validated registry correction is still ineligible.
        if len(historical) != 1:
            matches = []
        else:
            (candidate,) = historical
            eligible = (candidate.get("_archived") or _short_branch(candidate["branch"]) != _short_branch(branch)
                        or any(row["id"] == candidate["id"] for row in matches))
            matches = [candidate] if eligible else []
    lane = matches[0] if len(matches) == 1 else None
    if lane is None:
        return _ReceiptHolder(None, None, None, tuple(rows), True)
    return _ReceiptHolder(task, lane_id, lane, tuple(r for r in rows if r["id"] != lane["id"]), False)


def _original_admission_matches(path: Path, receipt: dict, proof: dict, ledger) -> bool:
    """Match a lane's source-time start to the reservation for its own account."""
    identity = receipt.get("identity")
    dispatch_id = identity.get("dispatch_id") if isinstance(identity, dict) else None
    return (
        isinstance(dispatch_id, str) and bool(dispatch_id)
        and path.name == hashlib.sha256(dispatch_id.encode()).hexdigest() + ".json"
        and receipt.get("state") == "transport_started"
        and receipt.get("source_branch") == proof.get("subject_branch") == identity.get("subject_branch")
        and receipt.get("source_head") == proof.get("tip_sha")
        and receipt.get("source_task_subject") == proof
        and ledger.has_reservation(identity)
    )


def _historical_admission_subject(repo: Path, root: Path, task_ref: str, branch: str) -> dict | None:
    """Revalidate the unchanged original lane before using its historical subject."""
    from workbay_handoff_mcp.enums import LIVE_LANE_STATUSES

    from .review_cycle_reconciliation import EvidenceHold, HolderReleaseWalk, _read
    from .review_ratchet import _commit, _proven_task_subject, _same_worktree, _short_branch

    _, lanes = _registry_rows(root, branch)
    if len(lanes) != 1:
        return None
    (lane,) = lanes
    if (lane["task_ref"] != task_ref or lane["status"] not in LIVE_LANE_STATUSES
            or not _same_worktree(lane["worktree_path"], str(repo))):
        return None
    proof = _proven_task_subject(repo, root, task_ref, branch=branch, historical_baseline=True)
    if (proof is None or proof["lane_id"] != lane["lane_id"] or proof["subject_branch"] != branch
            or proof["base_sha"] != proof["tip_sha"]
            or proof["tip_sha"] != _commit(repo, review_source_ref(repo))
            or proof["tip_sha"] != _commit(repo, f"refs/heads/{branch}")):
        return None
    try:
        ledger = HolderReleaseWalk(repo)
    except HolderLedgerUnavailable:
        return None  # The holder walk reports the ledger hold.
    private = authority(repo)
    for path in (private / "review_cycle_dispatch").glob("*.json"):
        try:
            receipt, _ = _read(path, private)
        except EvidenceHold:
            continue
        if _original_admission_matches(path, receipt, proof, ledger):
            owner = _receipt_holder(root, receipt, branch)
            if (owner.lane is not None and owner.lane["id"] == lane["id"]
                    and _short_branch(owner.lane["branch"]) == branch
                    and owner.lane["status"] in LIVE_LANE_STATUSES
                    and _same_worktree(owner.lane["worktree_path"], str(repo)) and not owner.competing):
                return proof
    return None


def _feature_members_landed(repo: Path, orchestrator_root: Path, task: dict, row: dict, *,
                            subject: str, source: str, head: str, integration: str, landed: str) -> bool:
    """Check all of a live feature task's lanes, including its unfinished siblings."""
    from workbay_handoff_mcp.lanes_api import list_lanes

    from .review_ratchet import (
        _commit,
        _declared_integration,
        _manifest_lane,
        _owned_roots,
        _same_worktree,
        _scope_path,
        _scope_record,
        _short_branch,
        _subject_is_ancestor,
        task_subject_binding,
    )

    result = list_lanes(task_ref=row["task_ref"], limit=1000)
    data = result.get("data") or {}
    members = data.get("lanes")
    if not result.get("ok") or data.get("has_more") or not isinstance(members, list) or not members:
        return False
    names = set()
    for member in members:
        located = _manifest_lane(orchestrator_root, row["task_ref"], member["lane_id"])
        if located is None:
            return False
        manifest, owned = located
        roots = _owned_roots(owned.get("owned_paths"))
        branch = _short_branch(member.get("branch"))
        base, tip, landing = owned.get("base_sha"), member.get("branch_tip_sha"), member.get("landing_commit_sha")
        if (member.get("task_ref") != row["task_ref"] or member.get("status") != "merged"
                or member.get("branch_tip_source") not in {"branch", "backfill"}
                or branch is None or branch in names or _short_branch(owned.get("branch")) != branch or roots is None
                # Explicit, valid declaration only: an absent or invalid one never matches.
                or _declared_integration(manifest) != integration
                or set(manifest.get("lanes") or {}) != {m["lane_id"] for m in members}
                or not _same_worktree(owned.get("worktree_path"), member.get("worktree_path"))
                or (branch == subject and not _same_worktree(member.get("worktree_path"), task.get("target_worktree_path")))
                or any(not isinstance(sha, str) or not re.fullmatch("[0-9a-f]{40}", sha)
                       or _commit(repo, sha) != sha for sha in (base, tip, landing))):
            return False
        if not all(_subject_is_ancestor(repo, older, newer) for older, newer in (
                (base, tip), (tip, landing), (landing, landed))):
            return False
        if branch == source and not _subject_is_ancestor(repo, head, tip):
            return False
        changed = _git(repo, "diff", "--name-only", "--no-renames", base, tip, "--").splitlines()
        if any(not any(path == root or path.startswith(root + "/") for root in roots) for path in changed):
            return False
        member_binding = task_subject_binding(member)
        if member_binding is not None and member_binding.get("lane_id") == member["lane_id"]:
            record = _scope_record(repo, member_binding)
            if ((_scope_path(repo, member_binding).exists() and record is None)
                    or set((record or {}).get("authorized_scopes", [member_binding.get("owned_paths", [])])[-1]) != set(roots)):
                return False
        names.add(branch)
    return subject in names and source in names and _terminal_refs_landed(repo, names, landed)


def _authorized_roots(repo: Path, orchestrator_root: Path, binding: dict) -> set[str] | None:
    """A subject's original roots plus its current producer authorization.

    The pinned binding keeps source-time scope immutable while the registry
    producer records later expansions beside it, so neither alone is the work
    unit's resource claim. Authenticated on each use; ``None`` holds.
    SECD-03, SECD-05 (Security Engineering); REF-09 (Refactoring, ch. 9).
    """
    from .review_ratchet import _owned_roots, source_task_subject_scope

    original = _owned_roots(binding.get("owned_paths"))
    current = None if original is None else source_task_subject_scope(repo, orchestrator_root, binding)
    return None if current is None else set(original) | set(current)


def _disjoint_roots(older: set[str], incoming: set[str]) -> bool:
    """A shared baseline is independent only across disjoint owned resources.

    Equal roots or a path-prefix in either direction is an edge.
    GRPH-09 (Graph Theory with Applications, ch. 8); GRPH-32 (practice label).
    """
    return not any(left == right or left.startswith(right + "/") or right.startswith(left + "/")
                   for left in older for right in incoming)


#: landing_cleanup's landed rule: a merged or closed terminal row is landed work
#: only with typed landing evidence that Git ancestry confirms. GRPH-14 (Building
#: Knowledge Graphs, ch. 8); SECD-05 (Security Engineering): without it, the row holds.
_LANDED_LANE_STATUSES = frozenset({"merged", "closed"})


def _landed_continuation_tip(repo: Path, head: str, rows: list[dict], landed: str, *,
                             statuses: frozenset[str] = frozenset({"merged"})) -> str | None:
    """A typed landed row must prove source head, tip, landing and main in order.

    Continuations count merged rows only. The landed self-source predicate also
    admits its done issuer's own closed row (``_LANDED_LANE_STATUSES``).
    """
    from .review_ratchet import _commit, _subject_is_ancestor

    for row in rows:
        if row.get("status") not in statuses or row.get("branch_tip_source") not in {"branch", "backfill"}:
            continue
        tip, landing = row.get("branch_tip_sha"), row.get("landing_commit_sha")
        if any(not isinstance(sha, str) or not re.fullmatch("[0-9a-f]{40}", sha) for sha in (tip, landing)):
            continue
        if _commit(repo, tip) != tip or _commit(repo, landing) != landing:
            continue
        if all(_subject_is_ancestor(repo, older, newer) for older, newer in (
                (head, tip), (tip, landing), (landing, landed))):
            return tip
    return None


def _local_branch_ref(branch: str) -> str:
    """Qualify a branch for an exact local Git lookup."""
    branch = branch.strip()
    return branch if branch.startswith("refs/heads/") else f"refs/heads/{branch}"


def _ref_exists(repo: Path, ref: str) -> bool:
    """Read the exact ref through Git, including packed refs and dangling symrefs."""
    for args in (("show-ref", "--verify", "--quiet"), ("symbolic-ref", "--quiet", "--no-recurse")):
        result = _subject_probe(repo, *args, ref)
        if result.stderr or result.returncode not in (0, 1):
            raise ValueError("review_cycle_subject_unresolvable")
        if result.returncode == 0:
            return True

    # Both probes also answer 1 for a directory/file name conflict. Veto
    # those lookup errors before accepting Git's negative answer.
    location = _subject_probe(repo, "rev-parse", "--path-format=absolute", "--git-path", ref)
    loose_path = Path(location.stdout.rstrip("\n"))
    if location.returncode != 0 or location.stderr or not loose_path.is_absolute():
        raise ValueError("review_cycle_subject_unresolvable")
    try:
        loose_path.lstat()
    except FileNotFoundError:
        return False
    except OSError as exc:
        raise ValueError("review_cycle_subject_unresolvable") from exc
    raise ValueError("review_cycle_subject_unresolvable")


def _terminal_refs_landed(repo: Path, names: set[str], landed: str) -> bool:
    """Every surviving source ref must be on main; only a genuinely gone ref is absent."""
    from .review_ratchet import _commit, _subject_is_ancestor

    for ref in {_local_branch_ref(name) for name in names}:
        tip = _commit(repo, ref)
        if tip is None:
            if _ref_exists(repo, ref):
                return False
        elif not _subject_is_ancestor(repo, tip, landed):
            return False
    return True


@dataclass(frozen=True)
class SubjectResolution:
    """The only terminal states of the subject-resolution machine.

    (start, prior validated pass) -> walking with a continuation candidate
    (walking, authenticated release or disjoint roots) -> walking
    (aggregate, no holder and no prior) -> independence_proven
    (aggregate, authenticated prior, or every holder on the incoming subject) -> continuation_proven
    (aggregate, conflicting or unproved foreign holder) -> held_missing_proof
    All unhandled/ambiguous evidence holds; it never supplies a foreign subject.
    """
    status: Literal["continuation_proven", "independence_proven", "held_missing_proof"]
    subject_branch: str | None
    holding: tuple[dict, ...] = ()
    missing_proof: str | None = None
    error: ValueError | None = None
    holders: tuple[dict, ...] = ()
    #: Typed refusal cause when held (HG01-F2): holder_blocks, subject_lineage_mismatch,
    #: subject_lineage_ambiguous or subject_lineage_unreadable.
    reason: str | None = None
    #: True only when ``_terminal_same_task_continuation`` authorized this
    #: ``continuation_proven`` (a pinned same-task replacement charged to a
    #: terminal, settled account it is not named after). Only this marker lets
    #: ``_preceding_subject`` accept the replacement's own published review
    #: receipt; it never widens any other continuation.
    same_task_terminal_continuation: bool = False
    #: True only for a held lineage refusal (``subject_lineage_mismatch``) of a
    #: registered incoming lane without a pinned ``task_subject`` and without
    #: active git holds (``ad93fb153`` parity). Diagnostic only: the result stays
    #: ``held_missing_proof`` and is never charged ([SECD-05]).
    unpinned_task_subject: bool = False
    #: Remediation carried onto :class:`SubjectResolutionHeld` when set.
    next_action: str | None = None


class HolderLedgerUnavailable(ValueError):
    """The canonical ledger could not be authenticated for this walk."""


class SubjectAmbiguous(ValueError):
    """Multiple retained subjects are an explicit hold with all their receipts."""

    def __init__(self, holding: list[dict]) -> None:
        super().__init__("review_cycle_subject_ambiguous")
        self.holding = holding
        self.holders: list[dict] = []
        self.missing_proof = "authenticated source-time task, scope and continuation proof"
        self.next_action = "Run review_cycle_reconciliation preview for a named holder dispatch."


class SubjectScopeUnauthenticated(ValueError):
    """An authenticated caller must not be charged to an unverified foreign scope."""

    reason = "review_cycle_subject_scope_unauthenticated"

    def __init__(self, row: dict) -> None:
        super().__init__(self.reason)
        self.receipt = row["receipt"]
        self.subject = row["subject"]
        self.source_branch = row["source_branch"]
        self.task_ref = row.get("holder_task") or "unknown"
        self.lane_id = "unknown"
        self.dispatch_id = "unknown"
        self.holding = [row]
        self.holders: list[dict] = []
        self.missing_proof = "authenticated holder source-time scope authorization"
        self.next_action = "Run review_cycle_reconciliation preview for a named holder dispatch."


class SubjectResolutionHeld(ValueError):
    """A possible holder is not evidence that the incoming work continues it."""

    def __init__(self, result: SubjectResolution) -> None:
        super().__init__("review_cycle_subject_resolution_unproven")
        self.holding = list(result.holding)
        self.holders = list(result.holders)
        self.subject = result.subject_branch
        self.cause = result.reason
        self.missing_proof = result.missing_proof
        self.unpinned_task_subject = result.unpinned_task_subject
        self.next_action = result.next_action or next(
            (row["next_action"] for row in self.holding if row.get("next_action")),
            f"Run review_cycle_reconciliation preview for dispatch_id {self.holders[0]['dispatch_id']}."
            if self.holders else "Run review_cycle_reconciliation preview for a named holder dispatch.",
        )


class SubjectSnapshotContended(ValueError):
    """Registry, receipt or ledger contention while taking the hold snapshot.

    Typed retry: it is never a hold and never a clear (CAL-02, CON-21).
    """

    retryable = True

    def __init__(self, cause: str = "snapshot_contended") -> None:
        super().__init__(cause)
        self.cause = cause


def _borrowed_proof(repo: Path, branch: str, proof: dict, orchestrator_root: Path | None) -> bool:
    """The proof names another registered lane's subject, not this incoming branch (#57).

    A leaf task shares one original binding across its lanes, so a second lane
    row on the task (a replacement on the predecessor's worktree) is handed the
    predecessor's binding. That binding is the predecessor's identity: holds
    must never treat the predecessor as ``self``. Only an incoming branch the
    registry binds to a different lane is affected; an unreadable registry
    drops the identity (fail-safe: more holders are evaluated, never fewer).
    """
    from workbay_handoff_mcp.config import RuntimeConfig

    from .review_cycle_holds import SnapshotContended, _registry
    from .review_ratchet import _short_branch

    name = _short_branch(branch)
    if not name or name == _short_branch(proof.get("subject_branch")):
        return False
    try:
        lanes, _ = _registry(RuntimeConfig.for_repo(orchestrator_root or authority(repo).parent.parent).db_path)
    except (SnapshotContended, OSError, sqlite3.Error):
        return True
    rows = [row for row in lanes if _short_branch(row.get("branch")) == name and row.get("lane_kind") != "review"]
    return bool(rows) and all((row.get("task_ref"), row.get("lane_id")) != (proof.get("task_ref"), proof.get("lane_id"))
                              for row in rows)


def _incoming_integration_branch(repo: Path, branch: str, hold_proof: dict | None,
                                 orchestrator_root: Path | None) -> str:
    """The integration branch the incoming source lands on (#1462).

    The incoming source's own authenticated proof wins. Without one (absent,
    or borrowed from a predecessor lane, #57) the incoming branch's own
    registered manifest lanes decide ([REF-09]). Registered lanes that are not
    terminal decide over terminal history. ``main`` remains the answer only
    when nothing declares otherwise, or when the registry is unreadable or its
    rows disagree: integrating against ``main`` evaluates every unlanded
    feature-parent commit too, so holds are never weakened ([SECD-05]).

    A branch never integrates into itself: a proof or manifest naming the
    incoming branch as its own integration branch, or a manifest lane whose
    declared ``branch`` is not the registered branch (as ``_task_source``
    requires), fails closed to ``main`` ([SECD-05], [ARCH-13]). A declared
    integration branch that is not a valid Git branch name (``<branch>~0``,
    ``a..b``) also fails closed to ``main`` (A3): it would otherwise name the
    incoming branch's own tip while passing the self-integration guard.
    """
    from workbay_handoff_mcp.config import RuntimeConfig
    from workbay_handoff_mcp.enums import TERMINAL_LANE_STATUSES

    from .review_cycle_holds import SnapshotContended, _registry
    from .review_ratchet import _manifest_integration, _short_branch, resolve_manifest_integration

    # The incoming identity is resolved exactly as ``hold_incoming`` does: an
    # empty ``branch`` (``bootstrap_holder_report``) falls back to the proof's
    # subject, so an authenticated proof still decides (R2-B1, [REF-19]).
    subject = hold_proof.get("subject_branch") if isinstance(hold_proof, dict) else None
    name = _short_branch(branch) or _short_branch(subject)
    if isinstance(hold_proof, dict) and _short_branch(hold_proof.get("integration_branch")):
        declared = _manifest_integration(hold_proof)
        return "main" if declared == name else declared
    if not name:
        return "main"
    root = orchestrator_root or authority(repo).parent.parent
    try:
        lanes, _ = _registry(RuntimeConfig.for_repo(root).db_path, integration_candidate=name)
    except (SnapshotContended, OSError, sqlite3.Error):
        return "main"
    rows = [row for row in lanes if _short_branch(row.get("branch")) == name and row.get("lane_kind") != "review"]
    live = [row for row in rows if row.get("status") not in TERMINAL_LANE_STATUSES]
    # A malformed row (non-string identity, no manifest lane, another branch)
    # contributes ``main``; it is never silently ignored.
    declared_by = {resolve_manifest_integration(root, row.get("task_ref"), row.get("lane_id"), incoming_branch=name)
                   for row in live or rows}
    return declared_by.pop() if len(declared_by) == 1 else "main"


def hold_incoming(repo: Path, branch: str, proof: dict | None, *, orchestrator_root: Path | None = None):
    """The incoming side of ``holder_blocks``: identity, integration ref, tip and declared roots.

    The incoming scope is the pinned binding's roots plus its current
    authorized scope growth (``_authorized_roots``): growth onto a holder's
    unlanded work holds (SECD-05). A proof that names another registered
    lane's subject is not this incoming source's identity (#57): the incoming
    is then evaluated as its own registered lane (declared roots) and its own
    integration branch (``_incoming_integration_branch``, #1462).
    """
    from .review_cycle_holds import Incoming
    from .review_ratchet import _short_branch

    borrowed = isinstance(proof, dict) and _borrowed_proof(repo, branch, proof, orchestrator_root)
    hold_proof = None if borrowed else proof
    subject = hold_proof.get("subject_branch") if isinstance(hold_proof, dict) else None
    name = _short_branch(branch) or _short_branch(subject) or ""
    integration = _incoming_integration_branch(repo, name, hold_proof, orchestrator_root)
    roots = None
    if isinstance(hold_proof, dict) and isinstance(hold_proof.get("owned_paths"), list) and hold_proof["owned_paths"]:
        roots = tuple(sorted({str(item).strip("/") for item in hold_proof["owned_paths"] if isinstance(item, str)}))
    authorized = None
    if isinstance(proof, dict):
        try:
            authorized = _authorized_roots(repo, orchestrator_root or repo, proof)
        except (OSError, ValueError, TypeError, KeyError, sqlite3.Error, subprocess.SubprocessError):
            authorized = None
    if not borrowed and roots is not None and authorized is not None:
        roots = tuple(sorted(set(roots) | {str(item).strip("/") for item in authorized}))
    # Accounting only (decision 48657): the authenticated base, authorized
    # roots and subject let a distinct task shed settled upstream history, never a hold.
    proof_base = proof.get("base_sha") if isinstance(proof, dict) and isinstance(proof.get("base_sha"), str) else None
    proof_subject = _short_branch(proof.get("subject_branch")) if isinstance(proof, dict) else None
    proof_roots = None
    if proof_base is not None and authorized is not None:
        proof_owned = ({str(item).strip("/") for item in proof.get("owned_paths") or () if isinstance(item, str)}
                       if isinstance(proof, dict) else set())
        proof_roots = tuple(sorted(authorized | proof_owned | {
            str(item).strip("/") for item in proof.get("changed_files") or () if isinstance(item, str)}))
    return Incoming(branch=name, task_ref=hold_proof.get("task_ref") if isinstance(hold_proof, dict) else None,
                    lane_id=hold_proof.get("lane_id") if isinstance(hold_proof, dict) else None,
                    subject_branch=_short_branch(subject), integration_branch=integration,
                    tip_ref=review_source_ref(repo), owned_roots=roots, proof_base=proof_base,
                    proof_roots=proof_roots, proof_subject=proof_subject)


def subject_hold_evaluation(repo: Path, branch: str, proof: dict | None = None, *,
                            orchestrator_root: Path | None = None) -> dict:
    """``subject_hold_diagnostics`` plus every decision (``evaluated``) and the own receipts (``own``)."""
    sink: dict = {}
    report = subject_hold_diagnostics(repo, branch, proof, orchestrator_root=orchestrator_root, evaluation=sink)
    return {**report, **sink}


def subject_hold_diagnostics(repo: Path, branch: str, proof: dict | None = None, *,
                             orchestrator_root: Path | None = None, metrics: bool = False,
                             close_releases: list | None = None, evaluation: dict | None = None) -> dict:
    """Every holder's git-derived decision for this incoming source.

    ``holding`` lists the holders whose unlanded commits overlap the incoming
    paths, or whose tip cannot be read (``blocks == "unknown"``, reason named).
    ``evaluation`` (or :func:`subject_hold_evaluation`) receives every decision
    as ``evaluated``, sorted by (task, lane, branch), and the own receipts. Stored
    release, stranded and close-release records are never read here. An
    exhausted walk raises HoldWalkTimedOut without publishing partial rows.
    Canon v0.26.2: PERF-06, Measure, don't guess (A Philosophy of Software Design, ch. 20).
    """
    from .review_cycle_holds import evaluate_holds

    started = time.perf_counter()
    own: list = []
    lineage: list = []
    with hold_walk_budget():
        incoming = hold_incoming(repo, branch, proof, orchestrator_root=orchestrator_root)
        decisions = evaluate_holds(repo, incoming, orchestrator_root=orchestrator_root, own=own, lineage=lineage)
        if any(item.blocks == "retry" for item in decisions):
            raise SubjectSnapshotContended()
        rows = [item.as_row() for item in decisions]
        holding = [row for row, item in zip(rows, decisions, strict=True) if item.holds]
        report = dict(holding=holding, source_head_absent=[
            {key: row[key] for key in ("receipt", "subject", "source_branch", "source_head")}
            for row in rows if row["reason"] == "holder_tip_absent" and row.get("receipt")])
    if evaluation is not None:
        evaluation.update(evaluated=rows, own=own, lineage=lineage[0] if lineage else None)
    if metrics:
        report.update(subject_hold_ms=round((time.perf_counter() - started) * 1000, 3),
                      receipts_scanned=sum(1 for row in rows if row.get("receipt")), receipts_skipped_cached=0)
    return report


def subject_hold_report(repo: Path, branch: str, proof: dict | None = None, *,
                        orchestrator_root: Path | None = None, close_releases: list | None = None,
                        evaluation: dict | None = None) -> list[dict]:
    """Holding rows only (``evaluation`` receives every decision and the own receipts)."""
    return subject_hold_diagnostics(repo, branch, proof, orchestrator_root=orchestrator_root,
                                    evaluation=evaluation)["holding"]


def _named_subject_holders(repo: Path, root: Path, rows: list[dict], error: ValueError | None = None) -> list[dict]:
    """One named holder per hold row: dispatch, lane, tip and overlapping paths (S7).

    ``task_ref``/``lane_id`` name only registry-verified holder ownership
    (``unknown`` on lineage rows). The receipt's own issuer stamp, when the row
    carries it as non-empty strings, is copied additively as
    ``source_task_ref``/``source_lane_id`` and never substitutes for them
    ([API-09], [SECD-05]).
    """
    holders = []
    for row in rows:
        if not isinstance(row, dict):
            continue
        holder = dict(task_ref=row.get("holder_task") or getattr(error, "task_ref", None) or "unknown",
                      lane_id=row.get("holder_lane") or getattr(error, "lane_id", None) or "unknown",
                      dispatch_id=row.get("dispatch_id") or getattr(error, "dispatch_id", None) or "unknown",
                      receipt=row.get("receipt"), source_branch=row.get("source_branch"),
                      subject_branch=row.get("subject"))
        for key in ("holder_tip", "overlap_paths", "blocks"):
            if key in row:
                holder[key] = row[key]
        for key in ("source_task_ref", "source_lane_id"):
            value = row.get(key)
            if isinstance(value, str) and value:
                holder[key] = value
        holders.append(holder)
    return holders


def _unpinned_subject_remediation(named: list[dict], persists: str) -> str:
    """Upsert remediation for a registered incoming lane without a pinned task_subject.

    Shared by ``subject_lineage_ambiguous`` and ``subject_lineage_mismatch`` so
    both refusals stay consistent; reconciliation is only a post-pinning fallback.
    """
    fallback = (
        f" If {persists} persists after pinning, run review_cycle_reconciliation preview for dispatch_id "
        f"{named[0]['dispatch_id']}." if named else ""
    )
    return (
        "No active git holds; incoming registered lane has no pinned task_subject. "
        "Re-run manage_worktree_lane(operation='upsert') after ensuring the worktree/branch "
        f"exists and manifest base_sha is on the integration branch.{fallback}"
    )


def retained_subject_resolution(repo: Path, branch: str, proof: dict | None = None, *,
                                orchestrator_root: Path | None = None,
                                close_releases: list | None = None) -> SubjectResolution:
    """Holds from ``holder_blocks``; the charged account from git lineage.

    1. Any holder whose unlanded commits overlap the incoming paths (or whose
       answer is ``unknown``) holds: ``held_missing_proof``, reason holder_blocks.
    2. Otherwise the round account follows ``review_cycle_holds.retained_subject_for``
       (decision 48657, accounting only, computed in the same lock-free
       snapshot): no lineage receipt charges the incoming subject
       (``independence_proven``); the retained subject equal to the incoming
       one, or any retained subject when the incoming has no task proof, is
       charged (``continuation_proven``), so a new registry row cannot restart
       at round one. An authenticated incoming subject that differs from its
       lineage, ambiguous lineage and unreadable lineage are typed refusals.
       Without a task proof, a registered lane of a distinct task is never
       charged to a foreign subject (finding 31645): ``subject_lineage_mismatch``.
    Contention raises :class:`SubjectSnapshotContended` (typed retry).
    """
    sink: dict = {}
    holding = subject_hold_report(repo, branch, proof, orchestrator_root=orchestrator_root, evaluation=sink)
    expected = proof["subject_branch"] if proof else branch
    root = orchestrator_root or repo
    lineage = sink.get("lineage")
    # A pending transport can also be the unreadable own receipt. Preserve its
    # source diagnostic when there are no independent holds to report.
    unreadable_own = {
        row["receipt"] for row in lineage.receipts if row.get("predicates_tried") == ["direct_match"]
    } if lineage is not None and lineage.status == "unknown" else set()
    if any(row.get("receipt") not in unreadable_own for row in holding):
        named = _named_subject_holders(repo, root, holding)
        unknown = any(row.get("blocks") == "unknown" for row in holding)
        missing = ("readable holder tip, integration ref and incoming scope" if unknown else
                   "holder commits landed on integration, or disjoint from the incoming paths")
        # A held result is never charged; it names the holders' common account
        # (None when they charge several) for diagnostics and next actions.
        held = {row.get("subject") for row in holding}
        return SubjectResolution("held_missing_proof", held.pop() if len(held) == 1 else None, tuple(holding),
                                 missing, holders=tuple(named), reason="holder_blocks")
    if lineage is None or lineage.status == "unknown":
        rows = tuple(lineage.receipts) if lineage is not None else ()
        if holding:
            held_receipts = {row.get("receipt") for row in holding}
            rows = tuple(dict(row, blocks="unknown") if row.get("receipt") in held_receipts else row for row in rows)
        return SubjectResolution("held_missing_proof", None, rows, "readable incoming tip and receipt ancestry",
                                 holders=tuple(_named_subject_holders(repo, root, list(rows))),
                                 reason="subject_lineage_unreadable")
    rows = tuple(lineage.receipts)
    if lineage.status == "incoming":
        return SubjectResolution("independence_proven", expected)
    if lineage.status == "ambiguous":
        error = SubjectAmbiguous(list(rows))
        named = _named_subject_holders(repo, root, list(rows), error)
        if proof is None and bool(lineage.incoming_tasks):
            error.unpinned_task_subject = True
            error.next_action = _unpinned_subject_remediation(named, "ambiguity")
        return SubjectResolution("held_missing_proof", None, rows, error.missing_proof, error, tuple(named),
                                 reason="subject_lineage_ambiguous")
    # Finding 31645: a registered incoming lane whose task differs from (or
    # cannot be matched to) the retained receipts' task is not their continuation.
    foreign_task = bool(lineage.incoming_tasks) and any(
        task not in lineage.incoming_tasks for task in lineage.charged_tasks or (None,))
    if lineage.subject == expected or (proof is None and not foreign_task):
        # Charge the lineage account: a re-registered lane of the same task or
        # an unregistered branch continues the subject its tip descends from.
        return SubjectResolution("continuation_proven", lineage.subject, rows)
    if proof is not None and _terminal_same_task_continuation(lineage, proof, branch, holding):
        # A pinned same-task replacement of a terminal, settled source: typed so
        # its own later review receipts keep charging this account.
        return SubjectResolution("continuation_proven", lineage.subject, rows, same_task_terminal_continuation=True)
    named = _named_subject_holders(repo, root, list(rows))
    # ad93fb153 parity: no active git holds reach here, so an unpinned registered
    # incoming lane is told to pin its task_subject. Still held, never charged.
    unpinned = proof is None and bool(lineage.incoming_tasks)
    return SubjectResolution("held_missing_proof", None if (proof is None and foreign_task) else lineage.subject, rows,
                             "authenticated source-time task, scope and continuation proof",
                             holders=tuple(named), reason="subject_lineage_mismatch",
                             unpinned_task_subject=unpinned,
                             next_action=_unpinned_subject_remediation(named, "mismatch") if unpinned else None)


def _terminal_same_task_continuation(lineage, proof: dict | None, branch: str, holding: list) -> bool:
    """A pinned replacement lane continues its own task's terminal, settled account.

    Without this a task whose previous branch was closed and settled (its
    receipt reconciled, its unlanded tips discarded) could never dispatch
    again from a freshly pinned branch at the same base: the retained receipt
    charges the old subject and the authenticated proof names the new one.
    Every condition is required (SECD-05, finding 31645):

    * no holder holds (``holding`` is empty);
    * the proof names a task, every charged receipt was issued for exactly that
      task, and the registry binds the incoming branch to exactly that task
      (positive evidence: an unregistered incoming branch never qualifies);
    * the charged subject itself is not the incoming branch and, in the same
      snapshot, its holder is readable, no transport sourced from that branch
      is unsettled, and it is registered only by terminal rows of that task
      (``Lineage.terminal_settled_sources``), so a multi-hop
      ``old -> r2 -> r3`` lineage validates ``old`` as well as ``r2``;
    * every other charged receipt's source branch is likewise terminal and
      settled for that task;
    * a charged receipt from the incoming branch itself (the replacement's own
      earlier pass, stamped by ``shell_reserve``) counts only when its issuer
      is a registry row of that task on the incoming branch: the incoming
      lane's own row, or a terminal predecessor row of a re-registered lane
      (``_own_continuation_issuer``); an unstamped, foreign or live sibling
      issuer refuses.

    The round account of ``lineage.subject`` is charged, never reset.
    """
    if proof is None or holding or lineage.status != "retained" or not lineage.receipts:
        return False
    task = proof.get("task_ref")
    if not isinstance(task, str) or not task:
        return False
    if lineage.incoming_tasks != (task,):
        return False
    charged = lineage.charged_tasks
    if len(charged) != len(lineage.receipts) or any(item != task for item in charged):
        return False
    incoming = _short_branch(branch)
    subject = _short_branch(lineage.subject)
    settled = lineage.terminal_settled_sources
    if not incoming or not subject or subject == incoming or (task, subject) not in settled:
        return False
    for row in lineage.receipts:
        source = _short_branch(row.get("source_branch"))
        if not source or _short_branch(row.get("subject")) != subject:
            return False
        if source == incoming:
            if not _own_continuation_issuer(row, task, proof.get("lane_id"), lineage.incoming_lane_identities):
                return False
        elif (task, source) not in settled:
            return False
    return True


def _own_continuation_issuer(row: dict, task: str, proof_lane: object,
                             identities: tuple[tuple[str, str, int | None, bool], ...]) -> bool:
    """The incoming branch's own receipt was issued by a registry row of ``task`` on the incoming branch.

    The issuer comes from the receipt's issuer stamp (``source_issuer`` or
    ``managed_identity``), never from its subject proof. It must name
    ``task`` and a ``(task_ref, lane_id, id, is_terminal)`` registry row on the
    incoming branch in the same snapshot (an unstamped row id matches that
    lane's rows). The issuer lane equals the proof's lane when the proof names
    one, except for a terminal predecessor of a re-registered replacement
    branch (``new-r1`` closed, ``new-r2`` active): then every matching row must
    be terminal, so a live sibling lane can never impersonate it. Fails closed.
    """
    issuer_task, issuer_lane = row.get("source_task_ref"), row.get("source_lane_id")
    issuer_row = row.get("source_lane_row_id")
    if issuer_task != task or not isinstance(issuer_lane, str) or not issuer_lane:
        return False
    if issuer_row is not None and type(issuer_row) is not int:
        return False
    matches = [terminal for row_task, row_lane, row_id, terminal in identities
               if (row_task, row_lane) == (task, issuer_lane) and (issuer_row is None or issuer_row == row_id)]
    if not matches:
        return False
    if proof_lane is None or issuer_lane == proof_lane:
        return True
    return all(terminal is True for terminal in matches)


def _require_resolved_subject(result: SubjectResolution) -> str:
    if result.status == "held_missing_proof":
        if result.error is not None:
            if isinstance(result.error, (SubjectAmbiguous, SubjectScopeUnauthenticated)):
                result.error.holders = list(result.holders)
            if (
                isinstance(result.error, SubjectAmbiguous)
                and result.holders
                and not getattr(result.error, "unpinned_task_subject", False)
            ):
                result.error.next_action = f"Run review_cycle_reconciliation preview for dispatch_id {result.holders[0]['dispatch_id']}."
            raise result.error
        raise SubjectResolutionHeld(result)
    if result.subject_branch is None:
        raise ValueError("review_cycle_subject_unresolvable")
    return result.subject_branch


def retained_subject(repo: Path, branch: str, proof: dict | None = None, *,
                     orchestrator_root: Path | None = None) -> str:
    """Value boundary for callers that cannot yet consume the typed result."""
    return _require_resolved_subject(retained_subject_resolution(repo, branch, proof, orchestrator_root=orchestrator_root))


def subject_resolution_details(repo: Path, error: ValueError, *, kind: str, orchestrator_root: Path | None = None,
                               limit: int = 10, cursor: str | None = None) -> dict:
    """Report a hold, its prospective rounds, and one page of evaluated holder evidence."""
    from .review_cycle_ledger import subject_accounting

    root = orchestrator_root or repo
    rows = getattr(error, "holding", [])
    holders = getattr(error, "holders", None) or _named_subject_holders(repo, root, rows, error)
    diagnostic_rows = []
    # The named view keeps the walk's row order, including separate holds for one receipt.
    for holder, row in zip(holders, (row for row in rows if isinstance(row, dict)), strict=True):
        evidence = {key: row[key] for key in ("holder_code", "reason", "missing_proof") if key in row}
        if isinstance(error, SubjectScopeUnauthenticated) and row is error.holding[0]:
            evidence.setdefault("reason", str(error))
            evidence.setdefault("missing_proof", error.missing_proof)
        diagnostic_rows.append(dict(holder, **evidence))
    diagnostics = format_holder_diagnostics(diagnostic_rows, limit=limit, cursor=cursor)
    subjects = {row.get("subject") for row in rows if isinstance(row, dict)
                and isinstance(row.get("subject"), str) and row["subject"]}
    accounts = []
    try:
        config = _configured_review_cycle(repo)
        policy = replace(trusted_policy(), routes=config.get("routes", {}),
                         approval_thresholds=config.get("approval_thresholds", {}))
        ledger = ReviewCycleLedger(authority(repo) / "review_cycle_ledger.json", policy, repo=repo)
        data = ledger._read() if subjects and ledger.path.exists() else {"rows": {}, "subjects": {}}
        for subject in sorted(subjects):
            account = subject_accounting(data, subject, policy)
            accounts.append(dict(subject_branch=subject, round=account["charged_rows"][kind] + 1))
    except (_Hold, OSError, ValueError, KeyError, TypeError, subprocess.SubprocessError):
        accounts = [dict(subject_branch=subject, round=None) for subject in sorted(subjects)]
    action = getattr(error, "next_action", "")
    if (
        isinstance(error, SubjectAmbiguous)
        and holders
        and not getattr(error, "unpinned_task_subject", False)
    ):
        action = f"Run review_cycle_reconciliation preview for dispatch_id {holders[0]['dispatch_id']}."
    detail = dict(status="held_missing_proof", reason=str(error), holders=holders, subjects=accounts,
                  missing_proof=getattr(error, "missing_proof", None) or "authenticated source lineage",
                  next_action=action, holder_diagnostics=diagnostics)
    if getattr(error, "unpinned_task_subject", False):
        detail["incoming_unpinned_task_subject"] = True
    if len(accounts) == 1:
        detail.update(accounts[0])
    return detail


_REGISTRY_NOT_READ = object()


def _registered_integration(config, lane: dict) -> str:
    """The registered lane's integration branch through the shared fail-closed resolver.

    The manifest lane must declare the registered row's own branch and never
    integrate into it; a row without a branch cannot pass that guard ([SECD-05]).
    """
    from .review_ratchet import resolve_manifest_integration

    return resolve_manifest_integration(config.workspace_root, lane["task_ref"], lane["lane_id"],
                                        incoming_branch=lane.get("branch") or "")


def _source_task_subject_unproven(repo: Path, spec: dict, subject: str, *, registered=_REGISTRY_NOT_READ,
                                  integration: str | None = None) -> dict | None:
    """Source-time evidence only; this record alone never releases a retained receipt.

    Audit only: holds are computed from git by ``review_cycle_holds.holder_blocks``.

    Use the same registry manifest/default integration as the proof producer.
    A missing integration ref stays unproven without preventing an otherwise
    valid mint; operational Git failures still raise through the usual boundary.
    """
    from .review_ratchet import _commit, _subject_is_ancestor, proven_task_subject

    branch = spec.get("branch") or _git(repo, "symbolic-ref", "--short", "HEAD")
    if registered is _REGISTRY_NOT_READ:
        registered = _issuing_lane(repo, branch)
    if registered is None:
        return None
    config, lane = registered
    with at_review_source(repo, spec["head_sha"]):
        candidate = proven_task_subject(repo, config.workspace_root, lane["task_ref"], branch=subject)
    reason = "proof_subject_mismatch" if candidate is not None and candidate["subject_branch"] != subject else "no_producer_proof"
    integration = integration or _registered_integration(config, lane)
    landed = _commit(repo, f"refs/heads/{integration}")
    record = dict(reason=reason, head_on_integration=landed is not None and _subject_is_ancestor(repo, spec["head_sha"], landed),
                  integration_sha=landed)
    if reason == "no_producer_proof":
        record.update(_reanchor_diagnosis(repo, config.workspace_root, lane, integration, landed))
    return record


def _reanchor_diagnosis(repo: Path, orchestrator_root: Path, lane: dict, integration: str, landed: str | None) -> dict:
    """Name why a pinned subject left behind by its integration branch did not re-anchor.

    Only a pinned binding whose base the integration has moved past is
    diagnosed; otherwise the record is unchanged. Diagnosis never refuses the
    mint: an unverifiable condition is reported under its refusal reason.
    A ``dispatch_receipt_exists`` refusal also names its receipt verdict in
    ``receipt_blocker``: ``dispatch_receipt_model_started`` (a model ran on the
    old binding: re-provision) or ``dispatch_receipt_unverified`` (no
    orchestrator proof the dispatch stopped before the model: reconcile it).
    """
    from .review_ratchet import (
        RatchetRefused,
        _binding_dispatch_reanchor_blocker,
        _short_branch,
        derive_task_subject,
        task_subject_binding,
        task_subject_reanchor_blocker,
    )

    pinned = task_subject_binding(lane)
    if pinned is None or landed is None or not isinstance(pinned.get("base_sha"), str) or pinned["base_sha"] == landed:
        return {}
    try:
        fresh = derive_task_subject(repo, orchestrator_root, task_ref=lane["task_ref"], lane_id=lane["lane_id"],
                                    branch=_short_branch(lane.get("branch")) or "", worktree_path=lane["worktree_path"])
        blocker = task_subject_reanchor_blocker(repo, orchestrator_root, pinned=pinned, fresh=fresh,
                                                worktree_path=lane["worktree_path"])
    except RatchetRefused as exc:
        blocker = str(exc)
    except (OSError, ValueError, KeyError, TypeError, subprocess.SubprocessError) as exc:
        blocker = f"reanchor_condition_unverified:{type(exc).__name__}"
    moved = f"task subject pinned at {pinned['base_sha']}; {integration} moved to {landed}"
    if blocker is None:
        return dict(reanchor_blocker=None, detail=f"{moved}; every re-anchor condition holds: re-upsert the lane")
    if blocker == "dispatch_receipt_exists":
        try:
            receipt_blocker = _binding_dispatch_reanchor_blocker(repo, pinned)[0]
        except (OSError, ValueError, KeyError, TypeError, subprocess.SubprocessError):
            receipt_blocker = None
        # The receipts changed between the two reads; nothing is proven either way.
        receipt_blocker = receipt_blocker or "dispatch_receipt_unverified"
        action = (f"re-provision the lane at {landed}" if receipt_blocker == "dispatch_receipt_model_started"
                  else f"reconcile the old binding's dispatch receipt or re-provision the lane at {landed}")
        return dict(reanchor_blocker=blocker, receipt_blocker=receipt_blocker,
                    detail=f"{moved}; re-anchor refused: {blocker} ({receipt_blocker}); {action}")
    return dict(reanchor_blocker=blocker,
                detail=f"{moved}; re-anchor refused: {blocker}; re-provision the lane at {landed}")


def validate_shell_subject(repo: Path, spec: dict, subject: str, dispatch_id: str) -> dict | None:
    _, proof = _shell_subject_registration(repo, spec, subject, dispatch_id)
    return proof


def _shell_subject_registration(repo: Path, spec: dict, subject: str, dispatch_id: str, *,
                                close_releases: list | None = None):
    branch, head = spec.get("branch"), spec.get("head_sha")
    if (not isinstance(branch, str) or not re.fullmatch(r"[A-Za-z0-9/_.-]+", branch)
            or not isinstance(head, str) or not re.fullmatch(r"[0-9a-f]{40}(?:[0-9a-f]{24})?", head)):
        raise ValueError("review_cycle_source_identity_unproven")
    # remote_agent.sh pins this commit before the first attempt. The named
    # branch may have advanced or disappeared before the adapter retries.
    commit = _subject_probe(repo, "rev-parse", "--verify", "--quiet", head + "^{commit}")
    if commit.returncode or commit.stdout.strip() != head:
        raise ValueError("review_cycle_source_identity_unproven")
    registered = _issuing_lane(repo, branch)
    with at_review_source(repo, head):
        return registered, _validated_source_proof(repo, branch, subject, dispatch_id, registered, close_releases)


def _validated_source_proof(repo: Path, branch: str, subject: str, dispatch_id: str, registered,
                            close_releases: list | None = None) -> dict | None:
    from .review_ratchet import proven_task_subject, source_task_subject_holds

    expected, proof = _dispatch_subject(
        repo, branch, registered=registered, dispatch_id=dispatch_id, close_releases=close_releases,
    )
    if subject != expected:
        raise ValueError("review_cycle_canonical_subject_mismatch")
    # Stamp only a producer proof consumed by this boundary, never a value
    # supplied in spec/notes or inferred later from branch/task labels.
    if registered:
        config, lane = registered
        if subject != branch and (proof is None or proof["subject_branch"] != subject):
            proof = proven_task_subject(repo, config.workspace_root, lane["task_ref"], branch=subject)
        if proof is not None and proof["subject_branch"] == subject:
            return proof
        # Also retain the source-time stamp when the source has since advanced.
        # This lookup cannot authorize admission or borrow another issuer's stamp.
        from .review_cycle_reconciliation import EvidenceHold, HolderReleaseWalk, _read

        private = authority(repo)
        ledger = None
        for path in (private / "review_cycle_dispatch").glob("*.json"):
            try:
                prior, _ = _read(path, private)
            except EvidenceHold:
                continue
            snapshot, identity = prior.get("source_task_subject"), prior.get("identity")
            if not isinstance(identity, dict):
                continue
            prior_dispatch = identity.get("dispatch_id")
            if (prior.get("state") != "transport_started" or not isinstance(prior_dispatch, str)
                    or path.name != hashlib.sha256(prior_dispatch.encode()).hexdigest() + ".json"
                    or prior.get("source_branch") != branch or identity.get("subject_branch") != subject
                    or not isinstance(snapshot, dict) or snapshot.get("subject_branch") != subject
                    or snapshot.get("task_ref") != lane["task_ref"]):
                continue
            if ledger is None:
                ledger = HolderReleaseWalk(repo)
            if (ledger.has_reservation(identity) and isinstance(prior.get("source_head"), str)
                    and _ancestry(repo, prior["source_head"], review_source_ref(repo)) == "ancestor"
                    and source_task_subject_holds(repo, config.workspace_root, snapshot)):
                owner = _receipt_holder(config.workspace_root, prior, branch)
                if owner.lane is not None and owner.lane["id"] == lane["id"] and not owner.competing:
                    return snapshot
    return None


def _source_issuer_scope(repo: Path, spec: dict, subject: str, registered) -> dict | None:
    """Freeze protected issuer ownership at the immutable transport source."""
    from .review_ratchet import _same_worktree, _scope_record, _short_branch, task_subject_binding

    branch = _short_branch(spec["branch"])
    if branch == _short_branch(subject):
        return None
    config, lane = registered
    binding = task_subject_binding(lane)
    if (binding is None or any(binding.get(key) != lane[key] for key in ("task_ref", "lane_id"))
            or _short_branch(binding.get("subject_branch")) != branch):
        return None
    record = _scope_record(repo, binding)
    if record is None or not _same_worktree(record.get("worktree_path"), lane.get("worktree_path")):
        return None
    with at_review_source(repo, spec["head_sha"]):
        roots = _authorized_roots(repo, config.workspace_root, binding)
    if roots is None or roots != set(record["authorized_scopes"][-1]):
        return None
    return dict(binding=binding, owned_paths=record["authorized_scopes"][-1])


def source_review_scope(repo: Path, spec: dict, subject: str, *, registered=_REGISTRY_NOT_READ) -> dict:
    """Freeze the current integration-to-candidate range, never the identity base.

    native-review-scope-v1: only host registry/manifest and Git supply authority.
    Spec/model scope declarations are ignored. Both shell paths call this before
    transport; collection consumes the frozen receipt even after main advances.
    """
    from .review_ratchet import _commit, _manifest_lane, _subject_is_ancestor

    branch, tip = spec.get("branch"), spec.get("head_sha")
    if registered is _REGISTRY_NOT_READ:
        registered = _issuing_lane(repo, branch) if isinstance(branch, str) else None
    if registered is None:
        raise ValueError("review_cycle_review_scope_unavailable")
    config, lane = registered
    if _manifest_lane(config.workspace_root, lane["task_ref"], lane["lane_id"]) is None:
        raise ValueError("review_cycle_review_scope_unavailable")
    # The same fail-closed authority as the receipt's source integration ([ARCH-13]).
    integration = _registered_integration(config, lane)
    base = _commit(repo, f"refs/heads/{integration}")
    if (not isinstance(tip, str) or not re.fullmatch("[0-9a-f]{40}", tip)
            or base is None or _commit(repo, tip) != tip
            or _commit(repo, f"refs/heads/{branch}") != tip or _commit(repo, "HEAD") != tip
            or not _subject_is_ancestor(repo, base, tip)
            or not _git(repo, "diff", "--name-only", "--no-renames", base, tip, "--")):
        raise ValueError("review_cycle_review_scope_mismatch")
    return dict(schema_version=1, task_ref=lane["task_ref"], lane_id=lane["lane_id"], source_branch=branch,
                review_cycle_subject_branch=subject, integration_branch=integration, base_sha=base,
                tip_sha=tip, source_tree=_git(repo, "rev-parse", tip + "^{tree}"))


def harvest_shell_gate(repo: Path, receipt: dict, result: dict) -> dict | None:
    """Late join to C19's independently owned native evidence consumer."""
    from .native_review_evidence import harvest_native_review

    return harvest_native_review(repo, receipt, result)


def shell_collect() -> None:
    """Observe and settle an existing raw job; never reserve during collection."""
    repo, dispatch_id, bundle, recorded_rc = Path.cwd(), sys.argv[1], Path(sys.argv[2]), sys.argv[3]
    path = _receipt_path(repo, dispatch_id)
    if not path.exists():
        return  # observation of a legacy job
    receipt = json.loads(path.read_text())
    engine_preflight = receipt.get("settlement_owner") == "engine" and recorded_rc == "7"
    if receipt.get("settlement_owner") != "shell" and not engine_preflight:
        return  # engine completion must harvest before settling its gate
    def read(name):
        try:
            value = json.loads((bundle / "artifacts" / name).read_text())
            return value if isinstance(value, dict) else {}
        except (OSError, ValueError):
            return {}
    result, provenance = read("result-out"), read("provenance-out")
    patch = (bundle / "stdout").stat().st_size > 0
    outcome = native_collect_outcome(bundle, dispatch_id, recorded_rc, receipt=receipt)
    if outcome == "dispatch_refused":
        outcome = _record_execution_refusal(repo, receipt, provenance, recorded_rc, bundle / "artifacts/preflight-effect-out")
    if engine_preflight:
        # The collector owns authenticated wrapper/artifact bytes, including the
        # ROOT-only effect. Retain its positive proof before deleting the bundle;
        # the late engine consumer owns settlement of this original reservation.
        # Unknown/contradictory bytes create no refund authority or completion.
        if outcome == "dispatch_refused":
            _publish_native_completion(repo, path, recorded_rc, outcome)
        return
    identity = receipt["identity"]
    receipt = _publish_native_completion(
        repo, path, recorded_rc, outcome, observed_spend_usd=_extract_observed_spend_usd(result, provenance),
    )
    # Like shell_entry, only a collected result is a review product to harvest.
    harvest = (harvest_shell_gate(repo, receipt, result)
               if receipt is not None and identity["kind"] == "gate" and result else None)
    settled = settle_actual(repo, identity, outcome=outcome, judgment=bool(result), commit_landed=patch,
                            model_started=provenance.get("model_process_started") is True, harvest=harvest)
    with _ordinary_shell_receipt(repo, path, settled) as receipt:
        if receipt is not None and _record_settlement(receipt, asdict(settled)):
            _save(path, receipt)
    print("remote_agent: review_cycle " + json.dumps(asdict(settled)), file=sys.stderr)
