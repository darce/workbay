"""Write repo declarations and their bound host receipt."""

from __future__ import annotations

import json
import os
import stat
import uuid
from collections.abc import Mapping
from pathlib import Path
from typing import Any

from workbay_protocol import BOOTSTRAP_MANIFEST_NAME
from workbay_protocol.bootstrap_ledger_view import (
    HOST_RECEIPT_REL,
    InvalidHostReceipt,
    InvalidLedgerShape,
    build_host_receipt,
    overlay_ledger_view,
    parse_host_receipt,
    split_ledger,
)


def host_receipt_gitignore(existing: str) -> str:
    """Keep the receipt ignored even before the repo's root ignore exists."""
    patterns = ("/host-receipt.json", "/.gitignore", "/.host-receipt.json.*.tmp")
    additions = [entry for entry in patterns if entry not in existing.splitlines()]
    if not additions:
        return existing
    separator = "\n" if existing and not existing.endswith("\n") else ""
    return existing + separator + "\n".join(additions) + "\n"


def _replace_if_changed(path: Path, data: bytes) -> None:
    try:
        if path.read_bytes() == data:
            return
        mode = stat.S_IMODE(path.stat().st_mode)
    except FileNotFoundError:
        mode = None

    tmp_path = path.with_name(f".{path.name}.{uuid.uuid4().hex}.tmp")
    fd = os.open(tmp_path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o666 if mode is None else 0o600)
    try:
        with os.fdopen(fd, "wb") as stream:
            stream.write(data)
            stream.flush()
            if mode is not None:
                os.fchmod(stream.fileno(), mode)
            os.fsync(stream.fileno())
        os.replace(tmp_path, path)
        parent_fd = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(parent_fd)
        finally:
            os.close(parent_fd)
    finally:
        tmp_path.unlink(missing_ok=True)


def _write_host_receipt(target: Path, tracked: Mapping[str, Any], facts: Mapping[str, Any]) -> None:
    sidecar = target / HOST_RECEIPT_REL
    sidecar.parent.mkdir(parents=True, exist_ok=True)
    ignore = sidecar.with_name(".gitignore")
    try:
        existing = ignore.read_text(encoding="utf-8")
    except FileNotFoundError:
        existing = ""
    updated = host_receipt_gitignore(existing)
    if updated != existing:
        _replace_if_changed(ignore, updated.encode("utf-8"))
    receipt = build_host_receipt(tracked, facts)
    _replace_if_changed(sidecar, (json.dumps(receipt, indent=2) + "\n").encode("utf-8"))


def write_install_manifest(
    target: Path, manifest: Mapping[str, Any], *, manifest_name: str = BOOTSTRAP_MANIFEST_NAME
) -> None:
    """Publish declarations, then their receipt, under the caller's writer lock."""
    target = Path(target)
    tracked, host = split_ledger(manifest)
    _replace_if_changed(target / manifest_name, (json.dumps(tracked, indent=2) + "\n").encode("utf-8"))
    _write_host_receipt(target, tracked, host)


def load_manifest_for_partial_write(
    target: Path, *, manifest_name: str = BOOTSTRAP_MANIFEST_NAME
) -> dict[str, Any]:
    """Recover host facts under the caller's writer lock, even after a Git edit.

    Rebind in memory so a failed or abandoned edit leaves the receipt untouched.
    The usual overlay rules still give tracked declarations and inline facts priority.
    """
    path = target / manifest_name
    manifest = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(manifest, dict):
        message = f"{path}: ledger is not a JSON object"
        raise InvalidLedgerShape(message)
    sidecar = target / HOST_RECEIPT_REL
    try:
        receipt = parse_host_receipt(sidecar.read_bytes(), source=sidecar)
    except FileNotFoundError:
        return manifest
    tracked, _ = split_ledger(manifest)
    return overlay_ledger_view(manifest, build_host_receipt(tracked, receipt["facts"]))


def refresh_host_receipt(target: Path) -> None:
    """Rebind local facts after an external edit to the declarations."""
    from workbay_bootstrap.embedding_provision import _bootstrap_writer_lock

    target = Path(target)
    path = target / BOOTSTRAP_MANIFEST_NAME
    if not path.is_file():
        return
    with _bootstrap_writer_lock(target):
        try:
            manifest = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            return  # No readable snapshot exists to attest to.
        if not isinstance(manifest, dict):
            return

        sidecar = target / HOST_RECEIPT_REL
        try:
            facts = parse_host_receipt(sidecar.read_bytes(), source=sidecar)["facts"]
        except (OSError, InvalidHostReceipt):
            facts = {}
        tracked, embedded = split_ledger(manifest)
        _write_host_receipt(target, tracked, {**facts, **embedded})
