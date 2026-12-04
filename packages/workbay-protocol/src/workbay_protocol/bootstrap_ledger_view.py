"""Read-only shared declarations and host observations for bootstrap ledgers.

Legacy ledgers remain readable after contraction. The host receipt
supplies observations only; shared policy and ownership come from the ledger.
"""

from __future__ import annotations

import hashlib
import json
import re
from collections.abc import Mapping
from pathlib import Path, PureWindowsPath
from typing import Any

from workbay_protocol import BOOTSTRAP_MANIFEST_NAME

HOST_RECEIPT_REL = Path(".workbay/host-receipt.json")
HOST_FACT_KEYS = frozenset(
    {
        "install_steps",
        "presync_projects",
        "prewarm_refs",
        "offline_latch",
        "git_writes",
        "embeddings_inference_receipt",
    }
)
_CONFIG_DECLARATION_KEYS = frozenset({"path", "kind", "ownership"})
_SOURCE_URL_KEYS = frozenset({"remote_url", "gitonly_closure_url"})
_PATH_DECLARATION_KEYS = frozenset({"mcp_server_specs", "mcp_ownership"}) | _SOURCE_URL_KEYS
_SHARED_DECLARATION_KEYS = frozenset(
    {
        "schema_version",
        "source_kind",
        "remote_ref",
        "remote_sha",
        "package_version",
        "gitonly_closure_ref",
        "stack_distribution",
        "stack_version",
        "stack_members",
        "profile",
        "mcp_servers",
        "execution_mode",
        "remote_exec_mode",
        "embeddings_mode",
        "codemap_mode",
        "embeddings_operator_policy",
    }
) | _PATH_DECLARATION_KEYS


class InvalidLedgerShape(ValueError):
    """The tracked ledger is not a JSON object."""


class InvalidHostReceipt(ValueError):
    """The host receipt has malformed JSON or an unsupported wire shape."""


def _has_absolute_path(value: object) -> bool:
    if isinstance(value, str):
        if value.startswith(("link:", "git+")):
            value = value.split(":", 1)[1] if value.startswith("link:") else value[4:]
        return value.startswith(("/", "file://")) or PureWindowsPath(value).is_absolute()
    if isinstance(value, Mapping):
        return any(_has_absolute_path(item) for item in value.values())
    if isinstance(value, list):
        return any(_has_absolute_path(item) for item in value)
    return False


def split_ledger(doc: Mapping[str, Any]) -> tuple[dict[str, Any], dict[str, Any]]:
    """Project shared declarations and host facts without modifying ``doc``.

    Config identities declare ``action=managed``; actual execution rows belong
    to the host. Absolute registrations, local-copy measurements and recursive
    path-bearing extensions are host facts, while git/network pins stay shared.
    """
    tracked: dict[str, Any] = {}
    host: dict[str, Any] = {}
    for key, value in doc.items():
        if key == "configs" and isinstance(value, list):
            tracked[key] = [
                {
                    **{k: v for k, v in entry.items() if k in _CONFIG_DECLARATION_KEYS and not _has_absolute_path(v)},
                    "action": "managed",
                }
                if isinstance(entry, dict)
                else entry
                for entry in value
                if not isinstance(entry, dict) or not _has_absolute_path(entry.get("path"))
            ]
            if tracked[key] != value:
                host[key] = value
        elif key == "surfaces" and isinstance(value, list):
            tracked[key] = [
                {
                    k: v
                    for k, v in entry.items()
                    if not _has_absolute_path(v) and not (k == "provenance_key" and entry.get("source") == "local")
                }
                if isinstance(entry, dict)
                else entry
                for entry in value
                if not isinstance(entry, dict) or not _has_absolute_path(entry.get("path"))
            ]
            if tracked[key] != value:
                host[key] = value
        elif key == "remote_sha":
            # The worktree's own HEAD describes the install, not its inputs.
            (host if doc.get("source_kind") == "worktree" else tracked)[key] = value
        elif key in _PATH_DECLARATION_KEYS:
            # Explicit source pins and MCP policy can contain local paths.
            tracked[key] = value
        elif key in HOST_FACT_KEYS or _has_absolute_path(value):
            host[key] = value
        else:
            tracked[key] = value
    return tracked, host


def baseline_digest(doc: Mapping[str, Any]) -> str:
    """Bind the shared declarations using the published consumer format."""
    tracked, _host = split_ledger(doc)
    return _baseline_digest(tracked)


def _declaration_digest(tracked: Mapping[str, Any]) -> str:
    return hashlib.sha256(json.dumps(tracked, sort_keys=True).encode("utf-8")).hexdigest()


def _baseline_digest(tracked: Mapping[str, Any]) -> str:
    if tracked.get("source_kind") == "worktree":
        return _declaration_digest(tracked)
    # Released readers omit path-bearing source pins and MCP policy from their
    # digest. Keep that binding readable alongside the full declaration digest.
    return _declaration_digest({
        key: value for key, value in tracked.items()
        if key not in _PATH_DECLARATION_KEYS or not _has_absolute_path(value)
    })


def build_host_receipt(tracked: Mapping[str, Any], facts: Mapping[str, Any]) -> dict[str, Any]:
    """Bind host facts to tracked declarations, including explicit local paths."""
    digest = _baseline_digest(tracked)
    declarations = _declaration_digest(tracked)
    receipt = {"schema_version": 1, "baseline_digest": digest, "facts": facts}
    if digest != declarations:
        receipt["declaration_digest"] = declarations
    return receipt


def host_receipt_matches(doc: Mapping[str, Any], receipt: Mapping[str, Any]) -> bool:
    """Check the receipt binding, including bindings from the expand phase."""
    tracked, host = split_ledger(doc)
    digest = receipt["baseline_digest"]
    if digest == _baseline_digest(tracked):
        declarations = _declaration_digest(tracked)
        if "declaration_digest" in receipt:
            return receipt["declaration_digest"] == declarations
        # Inline facts or source URLs repeated in the receipt identify an
        # expand-phase ledger that predates the full digest.
        return digest == declarations or bool(host) or any(
            _has_absolute_path(tracked.get(key)) and _has_absolute_path(receipt["facts"].get(key))
            for key in _SOURCE_URL_KEYS
        )
    if doc.get("source_kind") != "worktree" or "remote_sha" not in host or "declaration_digest" in receipt:
        return False
    # The expand-phase reader also projected path-bearing MCP policy out.
    legacy = {key: value for key, value in tracked.items() if not _has_absolute_path(value)}
    return digest == _declaration_digest({**legacy, "remote_sha": host["remote_sha"]})


def _validate_host_receipt(receipt: object, source: object) -> Mapping[str, Any]:
    if not isinstance(receipt, Mapping):
        raise InvalidHostReceipt(f"{source}: host receipt is not a JSON object")
    if type(receipt.get("schema_version")) is not int or receipt.get("schema_version") != 1:
        raise InvalidHostReceipt(f"{source}: expected host receipt schema_version 1")
    digest = receipt.get("baseline_digest")
    if not isinstance(digest, str) or re.fullmatch(r"[0-9a-f]{64}", digest) is None:
        raise InvalidHostReceipt(f"{source}: baseline_digest must be a SHA-256 hex digest")
    if "declaration_digest" in receipt:
        digest = receipt["declaration_digest"]
        if not isinstance(digest, str) or re.fullmatch(r"[0-9a-f]{64}", digest) is None:
            raise InvalidHostReceipt(f"{source}: declaration_digest must be a SHA-256 hex digest")
    if not isinstance(receipt.get("facts"), Mapping):
        raise InvalidHostReceipt(f"{source}: facts is not a JSON object")
    return receipt


def parse_host_receipt(data: bytes, *, source: object = HOST_RECEIPT_REL) -> dict[str, Any]:
    """Parse already-read UTF-8 receipt bytes with the shared typed errors.

    The caller retains responsibility for containment, identity and read bounds.
    """
    try:
        receipt = json.loads(data.decode("utf-8"))
    except (json.JSONDecodeError, UnicodeDecodeError) as exc:
        raise InvalidHostReceipt(f"{source}: invalid JSON host receipt") from exc
    return dict(_validate_host_receipt(receipt, source))


def overlay_ledger_view(doc: Mapping[str, Any], receipt: Mapping[str, Any] | None) -> dict[str, Any]:
    """Overlay host observations without I/O or modifying either input.

    Missing or stale receipts leave declarations unchanged. Shared policy and
    ownership always come from ``doc``; explicit legacy observations win.
    """
    if not isinstance(doc, Mapping):
        raise InvalidLedgerShape("ledger is not a JSON object")
    if receipt is None:
        return dict(doc)
    receipt = _validate_host_receipt(receipt, HOST_RECEIPT_REL)
    if not host_receipt_matches(doc, receipt):
        return dict(doc)
    tracked, embedded_host = split_ledger(doc)
    declarations, candidates = split_ledger(receipt["facts"])
    # Earlier writers could put a local source URL only in the receipt.
    accepted = {
        key: value for key, value in declarations.items()
        if key in _SOURCE_URL_KEYS and key not in tracked and isinstance(value, str) and _has_absolute_path(value)
    }
    for key, value in candidates.items():
        if key in HOST_FACT_KEYS:
            accepted[key] = value
        elif key in {"configs", "surfaces"}:
            if declarations.get(key) == tracked.get(key):
                accepted[key] = value
        elif key not in tracked and key not in _SHARED_DECLARATION_KEYS:
            accepted[key] = value
    if doc.get("source_kind") == "worktree" and "remote_sha" not in doc and "remote_sha" in receipt["facts"]:
        accepted["remote_sha"] = receipt["facts"]["remote_sha"]
    # A legacy writer's explicit observations supersede an older host receipt.
    return {**doc, **accepted, **embedded_host}


def load_ledger_view(root: Path, *, manifest_name: str = BOOTSTRAP_MANIFEST_NAME) -> dict[str, Any]:
    """Load a legacy or split ledger, overlaying matching host observations.

    Missing or stale receipts leave the ledger unchanged. Malformed receipts
    raise ``InvalidHostReceipt``. No files or directories are created.
    """
    root = Path(root)
    path = root / manifest_name
    doc = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(doc, dict):
        raise InvalidLedgerShape(f"{path}: ledger is not a JSON object")
    receipt_path = root / HOST_RECEIPT_REL
    try:
        receipt = parse_host_receipt(receipt_path.read_bytes(), source=receipt_path)
    except FileNotFoundError:
        receipt = None
    return overlay_ledger_view(doc, receipt)
