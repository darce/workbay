"""Exercise linked-worktree refs and prove when the hook reads the receipt."""

# ruff: noqa: S101

from __future__ import annotations

import importlib.util
import json
import os
import subprocess
import sys
from pathlib import Path

import pytest

HOOK = Path(__file__).with_name("guard-codemap-first.py")
HEAD = "1" * 40
OLD = "2" * 40
SOURCE = "rg -n foo packages/"


@pytest.fixture
def hook(monkeypatch):
    spec = importlib.util.spec_from_file_location("test_codemap_freshness_hook", HOOK)
    assert spec is not None
    assert spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    monkeypatch.setitem(sys.modules, spec.name, module)
    spec.loader.exec_module(module)
    return module


def _run(hook, root, command, *, mode):
    payload = {"tool_name": "Bash", "tool_input": {"command": command}}
    policy = hook.ModeRead(status="ok", value=mode, origin="explicit", intent="known")
    return hook.emit_decision(hook.decide_from_payload(payload, policy, repo_root=root))


def _receipt(root: Path, sha: str, **overrides: object) -> Path:
    path = root / ".task-state" / "codemap-freshness.json"
    path.parent.mkdir(exist_ok=True)
    path.write_text(
        json.dumps({
            "schema_version": 1, "status": "ok", "indexed_sha": sha, "target_sha": sha,
            "recorded_at": "2026-11-28T00:00:00Z",
            "last_ok_indexed_sha": sha, "generation": 1,
            "repo_root": str(root.resolve()), "verified_head": True,
            **overrides,
        }),
        encoding="utf-8",
    )
    return path


@pytest.mark.parametrize("ref_storage", ["loose", "packed"])
def test_linked_worktree_resolves_shared_ref_and_resumes_enforcement(hook, tmp_path, monkeypatch, capsys, ref_storage):
    root = tmp_path / "linked"
    root.mkdir()
    common = tmp_path / "parent" / ".git"
    gitdir = common / "worktrees" / "linked"
    gitdir.mkdir(parents=True)
    (root / ".git").write_text("gitdir: ../parent/.git/worktrees/linked\n", encoding="utf-8")
    (gitdir / "commondir").write_text("../..\n", encoding="utf-8")
    (gitdir / "HEAD").write_text("ref: refs/heads/feature\n", encoding="utf-8")
    if ref_storage == "loose":
        branch = common / "refs" / "heads" / "feature"
        branch.parent.mkdir(parents=True)
        branch.write_text(HEAD + "\n", encoding="utf-8")
    else:
        (common / "packed-refs").write_text(f"# pack-refs with: peeled\n{HEAD} refs/heads/feature\n", encoding="utf-8")
    _receipt(root, OLD)

    def no_subprocess(*args, **kwargs):
        pytest.fail("the codemap hook must resolve HEAD without spawning a subprocess")

    monkeypatch.setattr(subprocess, "Popen", no_subprocess)
    assert _run(hook, root, SOURCE, mode="enforced") == 0
    context = json.loads(capsys.readouterr().out)["hookSpecificOutput"]["additionalContext"]
    assert "codemap_enforcement_suspended" in context
    assert "codemap_index_stale" in context
    assert OLD[:7] in context
    assert HEAD[:7] in context

    _receipt(root, HEAD)
    assert _run(hook, root, SOURCE, mode="enforced") == 2
    assert "refuse_source_query" in capsys.readouterr().err


@pytest.mark.parametrize(("mode", "command"), [("off", SOURCE), ("enforced", "git status")], ids=["off", "unrelated"])
def test_receipt_is_read_only_for_an_active_source_query(hook, tmp_path, monkeypatch, capsys, mode, command):
    (tmp_path / ".git").mkdir()
    (tmp_path / ".git" / "HEAD").write_text(HEAD + "\n", encoding="utf-8")
    path = _receipt(tmp_path, HEAD)
    reads = []
    open_file = os.open

    def track(candidate, flags, *args, **kwargs):
        if Path(candidate) == path:
            reads.append(flags)
        return open_file(candidate, flags, *args, **kwargs)

    monkeypatch.setattr(os, "open", track)
    assert _run(hook, tmp_path, command, mode=mode) == 0
    assert not reads
    assert capsys.readouterr().out == ""

    assert _run(hook, tmp_path, SOURCE, mode="available") == 0
    assert len(reads) == 1, "the positive control must go through the receipt read spy"
    assert reads[0] & os.O_NONBLOCK
    assert reads[0] & os.O_NOFOLLOW


def test_standalone_hook_and_runner_use_the_same_metadata_readers(hook):
    receipt = pytest.importorskip("workbay_handoff_mcp.codemap_freshness_receipt")

    def reader_block(module):
        source = Path(module.__file__).read_text(encoding="utf-8")
        return source.split("# BEGIN portable codemap readers\n")[1].split("# END portable codemap readers")[0]

    assert reader_block(hook) == reader_block(receipt)


def test_loose_ref_cannot_follow_a_directory_symlink_outside_refs(hook, tmp_path, capsys):
    root = tmp_path / "repo"
    (root / ".git" / "refs").mkdir(parents=True)
    (root / ".git" / "HEAD").write_text("ref: refs/heads/main\n", encoding="utf-8")
    outside = tmp_path / "outside"
    outside.mkdir()
    (outside / "main").write_text(f"{HEAD}\n", encoding="utf-8")
    (root / ".git" / "refs" / "heads").symlink_to(outside, target_is_directory=True)
    _receipt(root, HEAD)

    assert _run(hook, root, SOURCE, mode="enforced") == 0
    assert "codemap_index_unreceipted" in capsys.readouterr().out


@pytest.mark.parametrize(
    "overrides",
    [
        {"generation": 0},
        {"generation": -1},
        {"generation": True},
        {"recorded_at": "2026-02-30T00:00:00Z"},
        {"recorded_at": "2026-02-20"},
        {"recorded_at": "2026-02-20T00:00:00+00:90"},
        {"last_ok_indexed_sha": None},
        {"last_ok_indexed_sha": OLD},
    ],
)
def test_malformed_success_fields_suspend_enforcement(hook, tmp_path, capsys, overrides):
    (tmp_path / ".git").mkdir()
    (tmp_path / ".git" / "HEAD").write_text(HEAD + "\n", encoding="utf-8")
    _receipt(tmp_path, HEAD, **overrides)

    assert _run(hook, tmp_path, SOURCE, mode="enforced") == 0
    assert "codemap_enforcement_suspended" in capsys.readouterr().out


def test_legacy_success_needs_verified_head_proof(hook, tmp_path, capsys):
    (tmp_path / ".git").mkdir()
    (tmp_path / ".git" / "HEAD").write_text(HEAD + "\n", encoding="utf-8")
    path = _receipt(tmp_path, HEAD)
    receipt = json.loads(path.read_text(encoding="utf-8"))
    del receipt["verified_head"]
    path.write_text(json.dumps(receipt), encoding="utf-8")

    assert _run(hook, tmp_path, SOURCE, mode="enforced") == 0
    assert "codemap_enforcement_suspended" in capsys.readouterr().out


def test_shared_receipt_enforces_only_in_the_indexed_root(hook, tmp_path, capsys):
    indexed, sibling = (tmp_path / name for name in ("indexed", "sibling"))
    for root in (indexed, sibling):
        (root / ".git").mkdir(parents=True)
        (root / ".git" / "HEAD").write_text(HEAD + "\n", encoding="utf-8")
    receipt = _receipt(indexed, HEAD)
    (sibling / ".task-state").symlink_to(receipt.parent, target_is_directory=True)
    alias = tmp_path / "alias"
    alias.symlink_to(indexed, target_is_directory=True)

    assert _run(hook, sibling, SOURCE, mode="enforced") == 0
    assert "codemap_enforcement_suspended" in capsys.readouterr().out
    assert _run(hook, alias, SOURCE, mode="enforced") == 2


@pytest.mark.parametrize(("hops", "expected"), [(4, HEAD), (5, None)])
def test_symbolic_ref_depth_counts_initial_head_edge(hook, tmp_path, capsys, hops, expected):
    receipt = pytest.importorskip("workbay_handoff_mcp.codemap_freshness_receipt")
    git_dir = tmp_path / ".git"
    refs = git_dir / "refs" / "heads"
    refs.mkdir(parents=True)
    (git_dir / "HEAD").write_text("ref: refs/heads/hop-1\n", encoding="utf-8")
    for index in range(1, hops):
        (refs / f"hop-{index}").write_text(f"ref: refs/heads/hop-{index + 1}\n", encoding="utf-8")
    (refs / f"hop-{hops}").write_text(HEAD + "\n", encoding="utf-8")
    _receipt(tmp_path, HEAD)

    assert hook.resolve_head(tmp_path) == receipt.resolve_head(tmp_path) == expected
    assert _run(hook, tmp_path, SOURCE, mode="enforced") == (2 if expected else 0)
