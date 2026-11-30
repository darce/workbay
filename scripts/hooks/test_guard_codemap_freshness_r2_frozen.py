"""Frozen acceptance R2, internal: Astra gate-1 hook findings (CODEMAP-G1-06..08).

Written by the coordinator before Round 2 author dispatch. Do not edit, weaken, skip or delete.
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


def _repo(tmp_path: Path) -> Path:
    git = tmp_path / ".git"
    (git / "refs" / "heads").mkdir(parents=True)
    (tmp_path / ".task-state").mkdir()
    (git / "HEAD").write_text("ref: refs/heads/main\n", encoding="utf-8")
    (git / "refs" / "heads" / "main").write_text(HEAD + "\n", encoding="utf-8")
    return tmp_path


def _hook(root: Path, mode: str) -> tuple[int, str, str]:
    env = {k: v for k, v in os.environ.items() if k not in {"GROK_WORKSPACE_ROOT"}}
    env["CLAUDE_PROJECT_DIR"] = str(root)
    env["WORKBAY_CODEMAP_MODE_READ"] = json.dumps(
        {"status": "ok", "value": mode, "origin": "ledger", "intent": "explicit"}
    )
    done = subprocess.run(
        [sys.executable, str(HOOK)],
        input=PAYLOAD,
        capture_output=True,
        text=True,
        env=env,
        cwd=str(root),
        timeout=30,
    )
    context = ""
    if done.stdout.strip():
        context = json.loads(done.stdout)["hookSpecificOutput"]["additionalContext"]
    return done.returncode, context, done.stderr


@pytest.mark.parametrize(
    "receipt",
    [
        {"schema_version": 1, "status": "ok", "indexed_sha": HEAD, "target_sha": HEAD, "generation": [], "recorded_at": {}},
        {
            "schema_version": 1,
            "status": "ok",
            "indexed_sha": HEAD,
            "target_sha": HEAD,
            "reason": "over_memory_budget",
            "last_ok_indexed_sha": OLD,
            "recorded_at": "2026-11-28T00:00:00Z",
            "generation": 1,
        },
    ],
)
def test_g1_06_malformed_or_inconsistent_ok_receipt_suspends_enforcement(
    tmp_path: Path, receipt: dict[str, object]
) -> None:
    """CODEMAP-G1-06: Wrong field types or conflicting ok+error fields must never enable enforcement."""
    root = _repo(tmp_path)
    (root / ".task-state" / "codemap-freshness.json").write_text(json.dumps(receipt), encoding="utf-8")
    rc, context, _ = _hook(root, "enforced")
    assert rc == 0, f"malformed ok receipt enabled enforcement: rc={rc}, receipt={receipt}"
    assert "codemap_index_unreceipted" in context
    assert "codemap_enforcement_suspended" in context


def test_g1_07_two_hop_symref_resolves_and_lock_ref_rejected(tmp_path: Path) -> None:
    """CODEMAP-G1-07: Valid two-hop symref resolves fresh; invalid .lock ref is rejected."""
    root = _repo(tmp_path)
    ok_rec = {
        "schema_version": 1,
        "status": "ok",
        "indexed_sha": HEAD,
        "target_sha": HEAD,
        "last_ok_indexed_sha": HEAD,
        "verified_head": True,
        "repo_root": str(root.resolve()),
        "reason": None,
        "recorded_at": "2026-11-28T00:00:00Z",
        "generation": 1,
    }
    (root / ".task-state" / "codemap-freshness.json").write_text(json.dumps(ok_rec), encoding="utf-8")

    # Valid two-hop symbolic ref: HEAD -> refs/heads/alias -> refs/heads/main -> HEAD
    (root / ".git" / "HEAD").write_text("ref: refs/heads/alias\n", encoding="utf-8")
    (root / ".git" / "refs" / "heads" / "alias").write_text("ref: refs/heads/main\n", encoding="utf-8")
    rc, _, stderr = _hook(root, "enforced")
    assert rc == 2, f"valid two-hop symref failed to resolve fresh: rc={rc}, stderr={stderr}"

    # Invalid ref name ending with .lock must be rejected as unreceipted
    (root / ".git" / "HEAD").write_text("ref: refs/heads/main.lock\n", encoding="utf-8")
    (root / ".git" / "refs" / "heads" / "main.lock").write_text(HEAD + "\n", encoding="utf-8")
    rc2, context2, _ = _hook(root, "enforced")
    assert rc2 == 0, f"invalid .lock ref enabled enforcement: rc={rc2}"
    assert "codemap_index_unreceipted" in context2


def test_g1_08_symlink_receipt_never_enables_enforcement(tmp_path: Path) -> None:
    """CODEMAP-G1-08: A symlink at codemap-freshness.json must not acquire enforcement authority (O_NOFOLLOW)."""
    root = _repo(tmp_path / "repo")
    outside = tmp_path / "outside-receipt.json"
    outside.write_text(
        json.dumps(
            {
                "schema_version": 1,
                "status": "ok",
                "indexed_sha": HEAD,
                "target_sha": HEAD,
                "last_ok_indexed_sha": HEAD,
                "reason": None,
                "recorded_at": "2026-11-28T00:00:00Z",
                "generation": 1,
            }
        ),
        encoding="utf-8",
    )
    (root / ".task-state" / "codemap-freshness.json").symlink_to(outside)
    rc, context, _ = _hook(root, "enforced")
    assert rc == 0, f"symlink receipt enabled enforcement: rc={rc}"
    assert "codemap_index_unreceipted" in context
    assert "codemap_enforcement_suspended" in context
