"""Coordinator-frozen acceptance for SSHG-HD-19 (internal). DO NOT EDIT.

scripts/remote_gate.sh pushes HEAD:refs/workbay/gate on every make check-remote
run; that ref is a pure object anchor the VM never reads by name. Since
012b40df77 the pre-push branch-naming gate emits every refs/workbay/* destination
other than a well-formed remote-agent/<slug> for refusal, so check-remote is
refused from every checkout. The gate anchor must be admitted exactly, while
forged refs/workbay/* names stay refused and a nonconforming local source
branch is still checked. Both hook twins must agree.
"""

from __future__ import annotations

import importlib.util
from pathlib import Path
from types import ModuleType

import pytest

_HERE = Path(__file__).resolve().parent
_REPO = _HERE.parents[1]
_TWINS = [
    _REPO / "scripts" / "hooks" / "check_branch_naming.py",
    _REPO / "packages" / "workbay-system" / "workbay_system" / "payload" / "scripts" / "hooks" / "check_branch_naming.py",
]
_SHA = "a" * 40
_ZERO = "0" * 40


def _load(path: Path) -> ModuleType:
    spec = importlib.util.spec_from_file_location(f"cbn_frozen_{abs(hash(path))}", path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@pytest.fixture(params=_TWINS, ids=["root", "payload"])
def mod(request) -> ModuleType:
    return _load(request.param)


@pytest.mark.parametrize("local_ref", ["HEAD", "refs/heads/feature/wb-review-rc4-01", "refs/heads/main"])
def test_gate_transport_anchor_is_admitted(mod, local_ref):
    branches = mod.collect_pre_push_branch_updates(f"{local_ref} {_SHA} refs/workbay/gate {_ZERO}\n")
    assert "refs/workbay/gate" not in branches
    assert mod.run_pre_push_refspecs(branches, env={}, stream=__import__("io").StringIO()) == 0


@pytest.mark.parametrize(
    "remote_ref",
    ["refs/workbay/gate2", "refs/workbay/gate/x", "refs/workbay/Gate", "refs/workbay/", "refs/workbay/other"],
)
def test_forged_workbay_refs_stay_refused(mod, remote_ref):
    branches = mod.collect_pre_push_branch_updates(f"HEAD {_SHA} {remote_ref} {_ZERO}\n")
    assert remote_ref in branches
    stream = __import__("io").StringIO()
    assert mod.run_pre_push_refspecs(branches, env={}, stream=stream) == 1


def test_nonconforming_source_branch_is_still_checked(mod):
    branches = mod.collect_pre_push_branch_updates(f"refs/heads/feature/bad-name {_SHA} refs/workbay/gate {_ZERO}\n")
    assert branches == ["feature/bad-name"]
    stream = __import__("io").StringIO()
    assert mod.run_pre_push_refspecs(branches, env={}, stream=stream) == 1
