"""Permission policy fragment contributed by ``workbay-canvas-mcp``.

Installed WorkBay tooling discovers this provider through the
``workbay.permission_policies`` entry-point group and merges the returned
``schema: 2`` payload onto the core policy. The Canvas rules live in this
package rather than in the ``workbay-system`` policy payload, so no Canvas
rule ships in that payload. Prose in the payload may still name a Canvas
tool; only the rules are guaranteed absent.
"""

from __future__ import annotations

import json
import os
import stat
from pathlib import Path
from typing import Any

PERMISSIONS_POLICY_FILENAME = "permissions_policy.json"
PERMISSION_POLICY_SCHEMA = 2


def permission_policy_path() -> Path:
    """Return the absolute path of the packaged ``schema: 2`` fragment JSON."""
    return Path(__file__).resolve().with_name(PERMISSIONS_POLICY_FILENAME)


def _read_regular_file(path: Path) -> bytes:
    """Return the bytes of ``path``, refusing a symlink or any other non-regular file.

    ``lstat`` rejects links and special files before anything is opened. ``O_NOFOLLOW``
    plus the ``fstat`` of the open descriptor close the window where the path is swapped
    for a link between those two calls.
    """
    refusal = f"{path} must be a regular file, not a symlink or other special file"
    try:
        if not stat.S_ISREG(os.lstat(path).st_mode):
            raise ValueError(refusal)
        descriptor = os.open(path, os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0))
    except OSError as exc:
        raise ValueError(f"{path} cannot be opened as a regular file: {exc}") from exc
    with os.fdopen(descriptor, "rb") as handle:
        if not stat.S_ISREG(os.fstat(handle.fileno()).st_mode):
            raise ValueError(refusal)
        return handle.read()


def _reject_duplicate_keys(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    payload: dict[str, Any] = {}
    for key, value in pairs:
        if key in payload:
            raise ValueError(f"duplicate JSON key {key!r}")
        payload[key] = value
    return payload


def _reject_json_constant(constant: str) -> Any:
    raise ValueError(f"non-standard JSON constant {constant!r}")


def load_permission_policy_fragment() -> dict[str, Any]:
    """Return the packaged ``schema: 2`` fragment as a JSON object.

    This is the ``workbay.permission_policies`` entry-point provider. It refuses a symlink
    or non-regular file, and any document that is not strict JSON (duplicate keys, ``NaN``,
    ``Infinity``, ``-Infinity``), always with ``ValueError``. It then checks the envelope
    shape only. The consumer, ``workbay_bootstrap.permission_policy``, validates every rule
    and fails closed on any problem.
    """
    path = permission_policy_path()
    raw = _read_regular_file(path)
    try:
        payload: Any = json.loads(
            raw.decode("utf-8"),
            object_pairs_hook=_reject_duplicate_keys,
            parse_constant=_reject_json_constant,
        )
    except (ValueError, RecursionError) as exc:
        raise ValueError(f"{path} must be strict JSON: {exc}") from exc
    if not isinstance(payload, dict):
        raise ValueError(f"{path} must contain a JSON object")
    if type(payload.get("schema")) is not int or payload["schema"] != PERMISSION_POLICY_SCHEMA:
        raise ValueError(f"{path} must declare schema {PERMISSION_POLICY_SCHEMA}")
    if not isinstance(payload.get("rules"), list):
        raise ValueError(f"{path} must declare a rules list")
    return payload
