"""Frozen acceptance, internal: the codemap-first hook tells the truth about index freshness.

Written by the coordinator before author dispatch. Do not edit, weaken, skip or delete.
Contract: for a source query the hook reads ``<root>/.task-state/codemap-freshness.json`` and
HEAD by file reads only. It recommends codemap only for a fresh receipted index; otherwise it
names the condition, and enforced mode is suspended (advice, exit 0) instead of refusing.
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
from pathlib import Path

import pytest

HOOK = Path(__file__).resolve().parent / "guard-codemap-first.py"
HEAD = "1" * 40
OLD = "2" * 40
PAYLOAD = json.dumps({"tool_name": "Bash", "tool_input": {"command": "grep -rn foo packages/"}})


def _repo(tmp_path: Path, *, packed: bool = False, detached: bool = False) -> Path:
    git = tmp_path / ".git"
    (git / "refs" / "heads").mkdir(parents=True)
    (tmp_path / ".task-state").mkdir()
    if detached:
        (git / "HEAD").write_text(HEAD + "\n", encoding="utf-8")
    else:
        (git / "HEAD").write_text("ref: refs/heads/main\n", encoding="utf-8")
        if packed:
            (git / "packed-refs").write_text(
                "# pack-refs with: peeled fully-peeled sorted\n" + HEAD + " refs/heads/main\n", encoding="utf-8"
            )
        else:
            (git / "refs" / "heads" / "main").write_text(HEAD + "\n", encoding="utf-8")
    return tmp_path


def _receipt(root: Path, body: object) -> None:
    text = body if isinstance(body, str) else json.dumps(body)
    (root / ".task-state" / "codemap-freshness.json").write_text(text, encoding="utf-8")


def _ok(sha: str, root: Path) -> dict[str, object]:
    return {
        "schema_version": 1,
        "status": "ok",
        "indexed_sha": sha,
        "target_sha": sha,
        "verified_head": True,
        "repo_root": str(root.resolve()),
        "generation": 1,
        "recorded_at": "2026-11-28T00:00:00Z",
    }


def _hook(root: Path, mode: str) -> tuple[int, str, str]:
    env = {k: v for k, v in os.environ.items() if k not in {"GROK_WORKSPACE_ROOT"}}
    env["CLAUDE_PROJECT_DIR"] = str(root)
    env["WORKBAY_CODEMAP_MODE_READ"] = json.dumps(
        {"status": "ok", "value": mode, "origin": "ledger", "intent": "explicit"}
    )
    done = subprocess.run([sys.executable, str(HOOK)], input=PAYLOAD, capture_output=True, text=True,
                          env=env, cwd=str(root), timeout=30)
    context = ""
    if done.stdout.strip():
        context = json.loads(done.stdout)["hookSpecificOutput"]["additionalContext"]
    return done.returncode, context, done.stderr


@pytest.mark.parametrize("shape", ["loose", "packed", "detached"])
def test_fresh_receipted_index_recommends_codemap(tmp_path: Path, shape: str) -> None:
    root = _repo(tmp_path, packed=shape == "packed", detached=shape == "detached")
    _receipt(root, _ok(HEAD, root))
    rc, context, _ = _hook(root, "available")
    assert rc == 0
    assert "codemap-first" in context
    for token in ("codemap_index_stale", "codemap_index_unreceipted", "codemap_reindex_failed"):
        assert token not in context


def test_index_behind_head_is_named_stale(tmp_path: Path) -> None:
    root = _repo(tmp_path)
    _receipt(root, _ok(OLD, root))
    rc, context, _ = _hook(root, "available")
    assert rc == 0
    assert "codemap_index_stale" in context
    assert OLD[:7] in context and HEAD[:7] in context


def test_failed_reindex_names_the_reason(tmp_path: Path) -> None:
    root = _repo(tmp_path)
    _receipt(root, {"schema_version": 1, "status": "failed", "reason": "over_memory_budget", "target_sha": HEAD,
                    "last_ok_indexed_sha": OLD, "recorded_at": "2026-11-28T00:00:00Z"})
    rc, context, _ = _hook(root, "available")
    assert rc == 0
    assert "codemap_reindex_failed" in context and "over_memory_budget" in context


@pytest.mark.parametrize("body", [None, "{not json", "[]", json.dumps({"schema_version": 1, "status": "ok"})])
def test_missing_or_malformed_receipt_is_unreceipted(tmp_path: Path, body: str | None) -> None:
    root = _repo(tmp_path)
    if body is not None:
        _receipt(root, body)
    rc, context, _ = _hook(root, "available")
    assert rc == 0
    assert "codemap_index_unreceipted" in context


def test_enforced_mode_refuses_only_with_a_fresh_receipt(tmp_path: Path) -> None:
    root = _repo(tmp_path)
    _receipt(root, _ok(HEAD, root))
    rc, _, stderr = _hook(root, "enforced")
    assert rc == 2
    assert "refuse_source_query" in stderr


@pytest.mark.parametrize("state", ["stale", "failed", "missing"])
def test_enforced_mode_is_suspended_loudly_without_a_fresh_receipt(tmp_path: Path, state: str) -> None:
    root = _repo(tmp_path)
    if state == "stale":
        _receipt(root, _ok(OLD, root))
    elif state == "failed":
        _receipt(root, {"schema_version": 1, "status": "failed", "reason": "over_memory_budget", "target_sha": HEAD})
    rc, context, _ = _hook(root, "enforced")
    assert rc == 0, "enforcement must not refuse a source query against a stale or unreceipted index"
    assert "codemap_enforcement_suspended" in context


def test_unreadable_head_is_unreceipted_not_a_crash(tmp_path: Path) -> None:
    (tmp_path / ".task-state").mkdir()
    _receipt(tmp_path, _ok(HEAD, tmp_path))
    rc, context, stderr = _hook(tmp_path, "available")
    assert rc == 0, stderr
    assert "codemap_index_unreceipted" in context
