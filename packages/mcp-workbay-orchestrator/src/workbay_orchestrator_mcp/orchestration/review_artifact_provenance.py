"""Prove generated review delivery from pinned Git objects for ownership checks."""

from __future__ import annotations

import os
import re
import subprocess
import time
from collections.abc import Iterable, Iterator, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Literal

from workbay_protocol.review_paths import LEGACY_REVIEW_SCRATCH_ROOT, REVIEW_SCRATCH_ROOTS

from .secure_sandbox import (
    _REVIEW_DIFF_OPTIONS,
    _REVIEW_GIT_OPTIONS,
    _REVIEW_LOG_OPTIONS,
    _REVIEW_SUBJECT_PATHSPEC,
    REVIEW_CONTEXT_ARTIFACTS,
    REVIEW_CONTEXT_COMMIT_SUBJECT,
    REVIEW_CONTEXT_MAX_BYTES,
    ReviewContextPayloadRefusal,
    _non_eol_review_paths,
    _review_git_attribute_options,
    _review_git_environment,
)

GENERATED_REVIEW_ROOTS = REVIEW_SCRATCH_ROOTS
GENERATED_REVIEW_FILENAMES = frozenset(REVIEW_CONTEXT_ARTIFACTS)
GENERATED_REVIEW_COMMIT_SUBJECT = REVIEW_CONTEXT_COMMIT_SUBJECT
GENERATED_REVIEW_AUTHOR_NAME = "workbay-orchestrator"
GENERATED_REVIEW_AUTHOR_EMAIL = "orchestrator@workbay.invalid"
REVIEW_PROOF_PREFIX = "Generated review provenance for "
REVIEW_SCOPE_RECOVERY_ACTION = "Restore the missing Git scope evidence and rerun subject resolution."
REVIEW_PROOF_RECOVERY_ACTION = (
    "Verify the governed review packet or resolve the repository write overlap and rerun subject resolution."
)
LIVE_WRITER_RECOVERY_ACTION = "Wait for the holder's write scope to settle and rerun subject resolution."

# The frozen packet contract emitted by secure_sandbox._build_review_context_payload.
_TRUST_TIERS = frozenset({"trusted_remote"})
_REDACTION_POLICY = "sha-subject-only+strip-index-blob-oids-v1"
_OID = r"(?:[0-9a-f]{40}|[0-9a-f]{64})"
_REF = r"(?!-)[^\s`]+"
_OBJECT_ID_REF = re.compile(r"[0-9a-fA-F]{4,64}(?=$|[~^:])")
_CONTEXT_REFS = re.compile(
    rf"(?m)^- Base ref: `({_REF})` \(`({_OID})`\)\n"
    rf"- Tip ref: `({_REF})` \(`({_OID})`\)\n"
    rf"- Merge base: `({_OID})`\n"
)
_CONTEXT_TIER = re.compile(r"(?m)^- Resolved backend trust tier: `([^`\r\n]+)`$")
_DIFF_INDEX = re.compile(r"(?m)^index [0-9a-f]+\.\.[0-9a-f]+(?: [0-7]{6})?\n")
_PACKET_IDENTITY = (
    GENERATED_REVIEW_COMMIT_SUBJECT,
    GENERATED_REVIEW_AUTHOR_NAME,
    GENERATED_REVIEW_AUTHOR_EMAIL,
    GENERATED_REVIEW_AUTHOR_NAME,
    GENERATED_REVIEW_AUTHOR_EMAIL,
)
_ProofStatus = Literal[
    "unproven_user_authored",
    "unproven_mixed_commit",
    "unproven_non_regular_mode",
    "unproven_tampered_payload",
    "unproven_lineage_mismatch",
    "unproven_git_error",
]


@dataclass(frozen=True)
class ReviewArtifactProvenance:
    path: str
    root: str
    status: Literal["proven_generated"] | _ProofStatus
    detail: str
    commit_sha: str | None = None


@dataclass(frozen=True)
class TipOwnershipPartition:
    tip_sha: str
    integration_sha: str
    repository_write_paths: tuple[str, ...]
    proven_generated_delivery_paths: tuple[str, ...]
    unproven_review_artifacts: tuple[ReviewArtifactProvenance, ...]
    payload_commits: tuple[str, ...] = ()
    scope_error: str | None = None


@dataclass(frozen=True)
class OwnershipOverlapClassification:
    blocks: Literal[True, False, "unknown"]
    reason: str
    repository_overlap_paths: tuple[str, ...]
    generated_only_overlap_paths: tuple[str, ...]
    unproven_review_overlap_paths: tuple[str, ...]
    missing_proof: str | None = None
    next_action: str | None = None


class _ProofFailure(Exception):
    def __init__(self, status: _ProofStatus, detail: str, commit: str | None = None) -> None:
        super().__init__(detail)
        self.status = status
        self.commit = commit


class _Git:
    def __init__(self, repo: Path, timeout_s: float) -> None:
        self.repo = repo
        self._gitdir: Path | None = None
        self.deadline = time.monotonic() + timeout_s
        self.env = _review_git_environment()

    def read(
        self, *args: str, attr_source: str | None = None, allow_no_match: bool = False, stdin: bytes | None = None,
    ) -> bytes:
        argv = ["git", *_REVIEW_GIT_OPTIONS]
        cwd: Path | None = None
        if attr_source is None:
            argv += ["-C", str(self.repo)]
        else:
            if self._gitdir is None:
                raw_gitdir = self.read("rev-parse", "--absolute-git-dir")
                gitdir = Path(os.fsdecode(raw_gitdir.removesuffix(b"\n")))
                if not gitdir.is_absolute():
                    raise _ProofFailure("unproven_git_error", "the repository's absolute Git directory")
                self._gitdir = gitdir
            cwd = self._gitdir
            try:
                argv += _review_git_attribute_options(cwd, attr_source)
            except ReviewContextPayloadRefusal as exc:
                raise _ProofFailure("unproven_git_error", str(exc)) from exc
        return self._run(argv, args, cwd=cwd, allow_no_match=allow_no_match, stdin=stdin)

    def _run(
        self, argv: list[str], args: tuple[str, ...], *, cwd: Path | None = None,
        allow_no_match: bool = False, stdin: bytes | None = None,
    ) -> bytes:
        remaining = self.deadline - time.monotonic()
        evidence = f"readable Git evidence from {' '.join(args)}"
        if remaining <= 0:
            raise _ProofFailure("unproven_git_error", f"{evidence} (verification deadline expired)")
        try:
            result = subprocess.run(  # noqa: S603 - fixed Git argv, without a shell
                [*argv, *args],
                cwd=cwd,
                env=self.env,
                input=stdin,
                capture_output=True,
                timeout=remaining,
                check=False,
            )
        except (OSError, subprocess.TimeoutExpired) as exc:
            raise _ProofFailure("unproven_git_error", f"{evidence} ({type(exc).__name__})") from exc
        if result.returncode == 0 or (allow_no_match and result.returncode == 1):
            return result.stdout
        raise _ProofFailure("unproven_git_error", f"{evidence} (Git exited {result.returncode})")


def review_delivery_root_and_name(path: str) -> tuple[str, str] | None:
    """Find an exact governed root for a path strictly inside it."""
    for root in GENERATED_REVIEW_ROOTS:
        name = path.removeprefix(f"{root}/")
        if name and name != path:
            return root, name
    return None


def _verify_commit(git: _Git, sha: str, role: str) -> None:
    if re.fullmatch(_OID, sha) is not None:
        resolved = git.read("rev-parse", "--verify", "--end-of-options", f"{sha}^{{commit}}")
        if resolved == f"{sha}\n".encode("ascii"):
            return
    raise _ProofFailure("unproven_git_error", f"a readable, full {role} commit OID for {sha!r}")


def _merge_bases(git: _Git, base: str, tip: str) -> list[str]:
    return git.read("merge-base", "--all", base, tip, allow_no_match=True).decode("ascii").split()


def _diff_names(git: _Git, base: str, tip: str) -> tuple[str, ...]:
    raw = git.read("diff", *_REVIEW_DIFF_OPTIONS, "--name-only", "-z", f"{base}..{tip}", "--")
    return tuple(name.decode("utf-8", errors="surrogateescape") for name in raw.split(b"\0") if name)


@dataclass(frozen=True)
class _DeltaEntry:
    path: str
    old_mode: bytes
    new_mode: bytes
    status: bytes

    def has_regular_modes(self) -> bool:
        return {self.old_mode, self.new_mode} <= {b"000000", b"100644"}


def _raw_delta(git: _Git, parent: str, commit: str) -> list[_DeltaEntry]:
    raw = git.read(
        "diff-tree", "--root", "--no-commit-id", "--raw", "-r", "-z", *_REVIEW_DIFF_OPTIONS, parent, commit, "--"
    )
    fields = raw.split(b"\0")
    entries = []
    try:
        if fields.pop():
            raise ValueError("unterminated raw delta")
        for header, path in zip(fields[::2], fields[1::2], strict=True):
            old_mode, new_mode, _, _, status = header.removeprefix(b":").split()
            entries.append(_DeltaEntry(os.fsdecode(path), old_mode, new_mode, status))
    except ValueError as exc:
        raise _ProofFailure("unproven_git_error", f"readable raw Git deltas at {commit}", commit) from exc
    return entries


def _governed_delta_root(delta: list[_DeltaEntry]) -> str | None:
    if not delta:
        return None
    paths = {entry.path for entry in delta}
    for root in GENERATED_REVIEW_ROOTS:
        if paths <= {f"{root}/{name}" for name in GENERATED_REVIEW_FILENAMES}:
            return root
    return None


def _commit_metadata(git: _Git, commit: str) -> tuple[list[str], tuple[str, ...]]:
    raw = git.read(
        "show", "--no-patch", *_REVIEW_LOG_OPTIONS, "--format=%P%x00%s%x00%an%x00%ae%x00%cn%x00%ce", commit, "--"
    )
    parents, *identity = raw.decode("utf-8", errors="replace").removesuffix("\n").split("\0")
    return parents.split(), tuple(identity)


def _root_entry(git: _Git, commit: str, root: str) -> bytes:
    return git.read("ls-tree", "--full-tree", "-z", commit, "--", root)


def _root_tree(git: _Git, commit: str, root: str) -> str:
    raw = _root_entry(git, commit, root)
    entries = raw.rstrip(b"\0").split(b"\0") if raw else []
    if len(entries) != 1:
        raise _ProofFailure("unproven_tampered_payload", f"one governed packet tree at {commit}:{root}", commit)
    metadata, name = entries[0].split(b"\t", 1)
    mode, kind, oid = metadata.split()
    if (mode, kind, name) != (b"040000", b"tree", root.encode("ascii")):
        raise _ProofFailure("unproven_non_regular_mode", f"a Git tree at {commit}:{root}", commit)
    return oid.decode("ascii")


def _packet_blobs(git: _Git, tree: str, commit: str, root: str) -> dict[str, str]:
    entries = git.read("ls-tree", "-l", "-z", tree).split(b"\0")
    blobs = {}
    packet_bytes = 0
    for entry in filter(None, entries):
        metadata, raw_name = entry.split(b"\t", 1)
        mode, kind, oid, size = metadata.split()
        name = raw_name.decode("utf-8", errors="surrogateescape")
        if (mode, kind) != (b"100644", b"blob"):
            raise _ProofFailure("unproven_non_regular_mode", f"a 100644 regular blob at {commit}:{root}/{name}", commit)
        if name not in GENERATED_REVIEW_FILENAMES or name in blobs:
            raise _ProofFailure("unproven_tampered_payload", f"only the four governed files at {commit}:{root}", commit)
        if not size.isdigit():
            raise _ProofFailure("unproven_git_error", f"a readable blob at {commit}:{root}/{name}", commit)
        blobs[name] = oid.decode("ascii")
        packet_bytes += int(size)
    if blobs.keys() != GENERATED_REVIEW_FILENAMES:
        missing = ", ".join(f"{root}/{name}" for name in sorted(GENERATED_REVIEW_FILENAMES - blobs.keys()))
        raise _ProofFailure("unproven_tampered_payload", f"governed packet files {missing} at {commit}", commit)
    if packet_bytes > REVIEW_CONTEXT_MAX_BYTES:
        raise _ProofFailure(
            "unproven_tampered_payload", f"a governed packet no larger than {REVIEW_CONTEXT_MAX_BYTES} bytes", commit
        )
    return blobs


def _context_ref_matches(git: _Git, ref: str, sha: str, *, unwound_commits: Iterable[str] = ()) -> bool:
    if not ref.isprintable():
        return False
    immutable = _OBJECT_ID_REF.match(ref) is not None
    resolve = ("rev-parse", "--verify", "--quiet", "--end-of-options")
    oid = git.read(*resolve, f"{ref}^{{object}}", allow_no_match=True).decode("ascii").strip()
    if not oid:
        if immutable:
            return False
        # A historical branch name can have disappeared since publication.
        normalized = git.read("check-ref-format", "--allow-onelevel", "--normalize", ref, allow_no_match=True)
        return normalized == f"{ref}\n".encode("utf-8")
    # Peel the resolved object so both checks use the same ref snapshot.
    peeled = git.read(*resolve, f"{oid}^{{commit}}", allow_no_match=True).decode("ascii").strip()
    return bool(peeled) and (not immutable or peeled == sha or peeled in unwound_commits)


def _context_range(git: _Git, content: bytes, root: str, commit: str) -> tuple[str, str, str, bytes]:
    text = content.decode("utf-8", errors="replace")
    refs = _CONTEXT_REFS.search(text)
    tier = _CONTEXT_TIER.search(text)
    if refs is None or tier is None:
        raise _ProofFailure("unproven_tampered_payload", f"the exact governed template for {root}/CONTEXT.md", commit)
    if tier[1] not in _TRUST_TIERS:
        raise _ProofFailure(
            "unproven_tampered_payload",
            f"the line '- Resolved backend trust tier: `trusted_remote`' in {root}/CONTEXT.md",
            commit,
        )
    base, base_sha, tip, source_tip, merge_base = refs.groups()
    expected_context = (
        "# Orchestrator review context\n\n"
        f"- Base ref: `{base}` (`{base_sha}`)\n"
        f"- Tip ref: `{tip}` (`{source_tip}`)\n"
        f"- Merge base: `{merge_base}`\n"
        f"- Scope: complete `{merge_base}..{source_tip}` diff; paths are derived, never requested by a brief\n"
        f"- Redaction policy: `{_REDACTION_POLICY}`\n"
        f"- Resolved backend trust tier: `{tier[1]}`\n"
    ).encode("utf-8")
    if content != expected_context:
        raise _ProofFailure(
            "unproven_tampered_payload",
            f"exact Git-derived bytes for {root}/CONTEXT.md matching {merge_base}..{source_tip}",
            commit,
        )
    if not _context_ref_matches(git, base, base_sha):
        raise _ProofFailure(
            "unproven_tampered_payload", f"a valid base ref {base!r} for {base_sha} in {root}/CONTEXT.md", commit
        )
    _verify_commit(git, base_sha, "review base")
    _verify_commit(git, source_tip, "review tip")
    _verify_commit(git, merge_base, "review merge base")
    if _merge_bases(git, base_sha, source_tip) != [merge_base]:
        raise _ProofFailure(
            "unproven_lineage_mismatch",
            f"{merge_base} as the unique merge base of {base_sha} and {source_tip}",
            commit,
        )
    return merge_base, source_tip, tip, expected_context


@dataclass(frozen=True)
class _Packet:
    root: str
    parent: str
    tree: str
    source_tip: str
    tip_ref: str


def _matches_packet_blob(git: _Git, source_tip: str, path: str, expected: bytes, actual: bytes, oid: str) -> bool:
    if b"\r\n" not in expected:
        return actual == expected
    # Only exact rendered bytes or their repository-authorized LF conversion can match.
    if actual != expected and actual != expected.replace(b"\r\n", b"\n"):
        return False
    clean_oid = git.read(
        "hash-object", "--stdin", f"--path={path}", attr_source=source_tip, stdin=expected,
    )
    return clean_oid == f"{oid}\n".encode("ascii")


def _render_diff_payloads(
    git: _Git,
    revision_range: str,
    source_tip: str,
    change_paths: tuple[str, ...],
    stat_paths: tuple[str, ...],
) -> dict[str, bytes]:
    diff = git.read("diff", "--binary", *_REVIEW_DIFF_OPTIONS, revision_range, *change_paths, attr_source=source_tip)
    stat = git.read("diff", "--stat", *_REVIEW_DIFF_OPTIONS, revision_range, *stat_paths, attr_source=source_tip)
    return {
        "CHANGE.diff": _DIFF_INDEX.sub("", diff.decode("utf-8", errors="replace")).encode("utf-8"),
        "DIFFSTAT.txt": stat.decode("utf-8", errors="replace").encode("utf-8"),
    }


def _packet_mismatches(
    git: _Git, source_tip: str, root: str, blobs: dict[str, str], actual: dict[str, bytes], expected: dict[str, bytes],
) -> tuple[str, ...]:
    paths = {name: f"{root}/{name}" for name in expected}
    attributes = git.read("check-attr", "-z", "--all", "--", *paths.values(), attr_source=source_tip)
    unsupported = _non_eol_review_paths(attributes)
    return tuple(
        name for name, content in expected.items()
        if paths[name] in unsupported
        or not _matches_packet_blob(git, source_tip, paths[name], content, actual[name], blobs[name])
    )


def _verify_packet(git: _Git, commit: str, root: str | None = None) -> _Packet:
    parents, identity = _commit_metadata(git, commit)
    if len(parents) != 1:
        raise _ProofFailure("unproven_mixed_commit", f"a single-parent governed review commit at {commit}", commit)
    if identity != _PACKET_IDENTITY:
        raise _ProofFailure(
            "unproven_user_authored", f"the governed review commit subject, author and committer at {commit}", commit
        )

    parent = parents[0]
    delta = _raw_delta(git, parent, commit)
    delta_root = _governed_delta_root(delta)
    if delta_root is None or (root is not None and delta_root != root):
        raise _ProofFailure(
            "unproven_mixed_commit",
            f"changes confined to the four files of one governed review root at {commit}",
            commit,
        )
    for entry in delta:
        if not entry.has_regular_modes() or entry.new_mode != b"100644" or entry.status not in {b"A", b"M"}:
            raise _ProofFailure(
                "unproven_non_regular_mode",
                f"a regular add or modification at {commit}:{entry.path} "
                f"(Git modes {entry.old_mode.decode('ascii')} to {entry.new_mode.decode('ascii')})",
                commit,
            )

    root = delta_root
    tree = _root_tree(git, commit, root)
    blobs = _packet_blobs(git, tree, commit, root)
    actual = {name: git.read("cat-file", "blob", oid) for name, oid in blobs.items()}
    merge_base, source_tip, tip_ref, expected_context = _context_range(git, actual["CONTEXT.md"], root, commit)
    revision_range = f"{merge_base}..{source_tip}"
    log = git.read("log", *_REVIEW_LOG_OPTIONS, "--abbrev=12", "--format=%h %s", revision_range, "--")
    expected_artifacts = {
        "COMMITS.txt": log.decode("utf-8", errors="replace").encode("utf-8"),
        **_render_diff_payloads(git, revision_range, source_tip, _REVIEW_SUBJECT_PATHSPEC, _REVIEW_SUBJECT_PATHSPEC),
        "CONTEXT.md": expected_context,
    }
    mismatches = _packet_mismatches(git, source_tip, root, blobs, actual, expected_artifacts)
    if mismatches and root == LEGACY_REVIEW_SCRATCH_ROOT:
        # Historical packets used one exclusion for the patch and none for the stat.
        legacy_artifacts = {
            **expected_artifacts,
            **_render_diff_payloads(git, revision_range, source_tip, ("--", ".", ":(exclude).review"), ("--",)),
        }
        legacy_mismatches = _packet_mismatches(git, source_tip, root, blobs, actual, legacy_artifacts)
        if len(legacy_mismatches) < len(mismatches):
            expected_artifacts, mismatches = legacy_artifacts, legacy_mismatches
    if mismatches:
        raise _ProofFailure(
            "unproven_tampered_payload",
            f"exact Git-derived bytes for {root}/{mismatches[0]} matching {revision_range}",
            commit,
        )
    rendered_total = sum(len(payload) for payload in expected_artifacts.values())
    if rendered_total > REVIEW_CONTEXT_MAX_BYTES:
        raise _ProofFailure(
            "unproven_tampered_payload",
            f"a rendered governed packet no larger than {REVIEW_CONTEXT_MAX_BYTES} bytes",
            commit,
        )
    return _Packet(root, parent, tree, source_tip, tip_ref)


def _is_payload_source(git: _Git, commit: str) -> bool:
    """Match the producer's unwind check, which also allows regular deletions."""
    parents, identity = _commit_metadata(git, commit)
    if len(parents) != 1 or identity[0].strip() != GENERATED_REVIEW_COMMIT_SUBJECT:
        return False
    delta = _raw_delta(git, parents[0], commit)
    return _governed_delta_root(delta) is not None and all(entry.has_regular_modes() for entry in delta)


def _verify_packet_chain(git: _Git, commit: str, root: str, verified: dict[str, _Packet]) -> _Packet:
    if commit in verified:
        return verified[commit]
    packet = _verify_packet(git, commit, root)
    pending = {commit: packet}
    parent = packet.parent
    while parent != packet.source_tip:
        previous = verified.get(parent)
        if previous is None:
            try:
                previous = _verify_packet(git, parent)
            except _ProofFailure as exc:
                if exc.status not in {"unproven_user_authored", "unproven_mixed_commit"}:
                    raise
                raise _ProofFailure(
                    "unproven_lineage_mismatch",
                    f"{packet.source_tip} as the source tip below only governed packet commits (found {parent})",
                    commit,
                ) from exc
            pending[parent] = previous
        if previous.source_tip != packet.source_tip:
            raise _ProofFailure(
                "unproven_lineage_mismatch", f"the same unwound source tip {packet.source_tip} at {parent}", commit
            )
        if parent in verified:
            break  # The rest of this exact parent chain was already verified.
        parent = previous.parent
    else:
        if _is_payload_source(git, packet.source_tip):
            raise _ProofFailure(
                "unproven_lineage_mismatch", f"a fully unwound source tip below {packet.source_tip}", commit
            )

    def unwound_commits(candidate: _Packet) -> Iterator[str]:
        ancestor = candidate.parent
        while ancestor != candidate.source_tip:
            yield ancestor
            ancestor = (pending.get(ancestor) or verified[ancestor]).parent

    # An immutable tip_ref can point to a packet the producer unwound. Accept
    # only this original commit's proven parent chain, never an unrelated packet.
    for candidate_sha, candidate in reversed(pending.items()):
        if not _context_ref_matches(
            git, candidate.tip_ref, candidate.source_tip, unwound_commits=unwound_commits(candidate)
        ):
            raise _ProofFailure(
                "unproven_tampered_payload",
                f"a valid tip ref {candidate.tip_ref!r} for {candidate.source_tip} in {candidate.root}/CONTEXT.md",
                candidate_sha,
            )
    verified.update(pending)
    return packet


def _verify_root(git: _Git, root: str, revision_range: str, tip: str, verified: dict[str, _Packet]) -> list[str]:
    # Full history walks every side. %P without --parents gives exact parents
    # instead of rewritten parents from the path-limited history.
    history = git.read(
        "rev-list",
        "--full-history",
        "--topo-order",
        "--no-commit-header",
        "--format=%H %P",
        revision_range,
        "--",
        root,
    )
    commits = []
    for entry in history.decode("ascii").splitlines():
        commit, *parents = entry.split()
        if len(parents) > 1:
            if _root_entry(git, commit, root) != _root_entry(git, parents[0], root):
                raise _ProofFailure("unproven_mixed_commit", f"an unchanged {root} tree across merge {commit}", commit)
            continue
        commits.append(commit)
    if not commits:
        raise _ProofFailure("unproven_user_authored", f"a governed commit touching {root} in {revision_range}")
    # Oldest first lets successive packets reuse the proof for their parents.
    for commit in reversed(commits):
        _verify_packet_chain(git, commit, root, verified)
    if _root_tree(git, tip, root) != verified[commits[0]].tree:
        raise _ProofFailure("unproven_tampered_payload", f"the verified tree from {commits[0]} at {tip}:{root}", tip)
    return commits


def partition_tip_ownership(
    repo: Path,
    integration_sha: str,
    tip_sha: str,
    *,
    changed_paths: Sequence[str] | None = None,
    timeout_s: float = 30.0,
) -> TipOwnershipPartition:
    """Partition a pinned tip's writes, retaining paths whenever proof is incomplete.

    Supplied paths can extend the Git scope. The immutable Git range is always
    checked before exempting any path or declaring the writes disjoint.
    """
    git = _Git(repo, timeout_s)
    paths = set(changed_paths or ())
    try:
        if git.read("rev-parse", "--is-shallow-repository") != b"false\n":
            raise _ProofFailure("unproven_git_error", "complete Git history (the repository is shallow)")
        _verify_commit(git, integration_sha, "integration")
        _verify_commit(git, tip_sha, "tip")
        bases = _merge_bases(git, integration_sha, tip_sha)
        if len(bases) != 1:
            raise _ProofFailure(
                "unproven_git_error", f"one merge base for integration {integration_sha} and tip {tip_sha}"
            )
        revision_range = f"{bases[0]}..{tip_sha}"
        git_paths = set(_diff_names(git, bases[0], tip_sha))
    except _ProofFailure as exc:
        unproven = tuple(
            ReviewArtifactProvenance(path, delivery[0], exc.status, str(exc), exc.commit)
            for path in sorted(paths)
            if (delivery := review_delivery_root_and_name(path)) is not None
        )
        return TipOwnershipPartition(tip_sha, integration_sha, tuple(sorted(paths)), (), unproven, scope_error=str(exc))

    paths.update(git_paths)
    root_outcomes: dict[str, _ProofFailure | None] = {}
    verified: dict[str, _Packet] = {}
    commits: set[str] = set()
    proven = []
    unproven_artifacts = []
    failure: _ProofFailure | None
    for path in sorted(paths):
        delivery = review_delivery_root_and_name(path)
        if delivery is None:
            continue
        root, name = delivery
        if name not in GENERATED_REVIEW_FILENAMES:
            failure = _ProofFailure("unproven_user_authored", "one of the four flat governed artifact paths")
        elif path not in git_paths:
            failure = _ProofFailure("unproven_lineage_mismatch", f"a Git change to {path} in {revision_range}")
        else:
            if root not in root_outcomes:
                try:
                    commits.update(_verify_root(git, root, revision_range, tip_sha, verified))
                except _ProofFailure as exc:
                    root_outcomes[root] = exc
                else:
                    root_outcomes[root] = None
            failure = root_outcomes[root]
        if failure is None:
            proven.append(path)
        else:
            detail = f"{REVIEW_PROOF_PREFIX}{path} ({failure})"
            unproven_artifacts.append(ReviewArtifactProvenance(path, root, failure.status, detail, failure.commit))
    return TipOwnershipPartition(
        tip_sha,
        integration_sha,
        tuple(sorted(paths.difference(proven))),
        tuple(proven),
        tuple(unproven_artifacts),
        tuple(sorted(commits)),
    )


def _paths_overlap(left: str, right: str) -> bool:
    return left == right or left.startswith(f"{right}/") or right.startswith(f"{left}/")


def _overlap(left: set[str], right: set[str]) -> set[str]:
    return {max(path, other, key=len) for path in left for other in right if _paths_overlap(path, other)}


def classify_ownership_overlap(
    holder_partition: TipOwnershipPartition,
    incoming_partition: TipOwnershipPartition,
    *,
    holder_live_writer: bool = False,
    holder_owned_roots: Sequence[str] = (),
    incoming_owned_roots: Sequence[str] | None = None,
) -> OwnershipOverlapClassification:
    """Exempt a shared delivery path only with proof on both tips and an inactive holder."""
    if incoming_owned_roots is None:
        return OwnershipOverlapClassification(
            "unknown",
            "incoming_scope_unknown",
            (),
            (),
            (),
            "the incoming task's authorized scope",
            "Provide the incoming task's authorized scope and rerun subject resolution.",
        )
    if scope_error := holder_partition.scope_error or incoming_partition.scope_error:
        return OwnershipOverlapClassification(
            "unknown",
            "review_scope_evidence_unavailable",
            (),
            (),
            (),
            scope_error,
            REVIEW_SCOPE_RECOVERY_ACTION,
        )

    holder_generated = set(holder_partition.proven_generated_delivery_paths)
    incoming_generated = set(incoming_partition.proven_generated_delivery_paths)
    holder_writes = set(holder_partition.repository_write_paths)
    incoming_writes = set(incoming_partition.repository_write_paths) | (set(incoming_owned_roots) - incoming_generated)
    if holder_live_writer:
        holder_writes.update(holder_owned_roots)
        holder_writes.update(holder_generated)

    overlap = _overlap(holder_writes, incoming_writes | incoming_generated) | _overlap(
        holder_generated, incoming_writes
    )
    generated_only = tuple(sorted((holder_generated & incoming_generated) - overlap))
    if not overlap:
        reason = "generated_delivery_isolated" if generated_only else "paths_disjoint"
        return OwnershipOverlapClassification(False, reason, (), generated_only, ())

    review_overlap = tuple(
        sorted(path for path in overlap if review_delivery_root_and_name(path) or path in GENERATED_REVIEW_ROOTS)
    )
    artifacts = (*holder_partition.unproven_review_artifacts, *incoming_partition.unproven_review_artifacts)
    missing = next(
        (item for item in artifacts if any(_paths_overlap(item.path, path) for path in review_overlap)), None
    )
    missing_proof = missing.detail if missing is not None else None
    next_action = None
    reason = "paths_overlap"
    if review_overlap:
        if holder_live_writer:
            review_reason = "live_writer_review_overlap"
            missing_proof = (
                f"{REVIEW_PROOF_PREFIX}{review_overlap[0]} (an isolated scope after the holder stops writing)"
            )
            next_action = LIVE_WRITER_RECOVERY_ACTION
        else:
            review_reason = (
                "review_artifact_tampered"
                if missing and missing.status == "unproven_tampered_payload"
                else "unproven_review_artifact_provenance"
            )
            missing_proof = (
                missing_proof
                or f"{REVIEW_PROOF_PREFIX}{review_overlap[0]} (proof on both tips and isolated ownership scope)"
            )
        if len(review_overlap) == len(overlap):
            reason = review_reason
            if next_action is None:
                next_action = REVIEW_PROOF_RECOVERY_ACTION
    return OwnershipOverlapClassification(
        True,
        reason,
        tuple(sorted(overlap)),
        generated_only,
        review_overlap,
        missing_proof,
        next_action,
    )
