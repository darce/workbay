#!/usr/bin/env python3
"""Submit, inspect or settle a managed Dispatch using a JSON request.

Submit takes an ``identity`` object and the native routing and budget fields.
Use the registered lane's canonical worktree for ``identity.workspace_root``
and Git origin owner (``repo:<host>/<path>``) for ``identity.repository_id``.
``identity.settings_hash`` is the SHA-256 of the normalized routing and budget
fields as sorted compact JSON, with timeouts as floats and absent options null.
Status and settle take ``dispatch_id`` and ``expected_identity`` (optional on
status). Pass the repository root or the registered lane worktree as
``--workspace-root``. With a workspace root, the binding directory defaults to
``orca-dispatch-bindings`` under the native state directory. Use the same
binding directory for every operation on a Dispatch.
Running snapshots can echo an ``auto`` or ``inherit`` request. The verified
concrete effort stays in ``native_receipt.routing_effort_policy`` across sparse
polls.
When native slice closure is degraded, status exits with the degraded code.
Settle reports product_accepted=false and exits with the refusal code.
"""

from __future__ import annotations

import sys
from argparse import Namespace
from contextlib import redirect_stdout
from pathlib import Path
from typing import Any

from workbay_orchestrator_mcp.orchestration.orca_managed import (
    DispatchBindingStore,
    DispatchIdentity,
    OrcaBindingRefusal,
    decode_json_object,
    read_managed_dispatch,
    require_native_workspace,
    settle_managed_dispatch,
    submit_managed_dispatch,
)

_SUBMIT_REQUIRED = frozenset({"backend", "model", "reasoning_effort", "token_budget", "timeout_seconds"})
_SUBMIT_OPTIONAL = frozenset({"turn_timeout_seconds", "speed", "canon_proposal_path"})


def _identity(payload: object) -> DispatchIdentity:
    if not isinstance(payload, dict):
        raise OrcaBindingRefusal("invalid_dispatch_identity", "expected an identity object")
    try:
        return DispatchIdentity(**payload)
    except TypeError as exc:
        raise OrcaBindingRefusal("invalid_dispatch_identity", "identity fields do not match the contract") from exc


def _require_fields(request: dict[str, Any], required: set[str] | frozenset[str], optional: frozenset[str]) -> None:
    if not required <= request.keys() <= required | optional:
        raise OrcaBindingRefusal("invalid_request", "request fields do not match the command")


def _dispatch(args: Namespace, request: dict[str, Any]) -> dict[str, Any]:
    if "admission_override" in request:
        raise OrcaBindingRefusal("admission_override_forbidden", "managed dispatch does not accept admission_override")

    directory = args.binding_dir
    config = None
    if args.workspace_root is not None:
        from workbay_orchestrator_mcp import api

        config = api.RuntimeConfig.for_repo(args.workspace_root)
        api.configure_runtime(config)
        directory = directory or config.state_dir / "orca-dispatch-bindings"
    if directory is None:
        raise OrcaBindingRefusal("binding_directory_required", "specify --workspace-root or --binding-dir")
    store = DispatchBindingStore(directory)

    if args.command == "submit":
        if config is None:
            raise OrcaBindingRefusal("workspace_root_required", "submit requires --workspace-root")
        identity = _identity(request.pop("identity", None))
        _require_fields(request, _SUBMIT_REQUIRED, _SUBMIT_OPTIONAL)
        require_native_workspace(config, identity.workspace_root)
        return {"ok": True, **submit_managed_dispatch(store, identity, **request).as_dict()}

    if args.command == "status":
        _require_fields(request, {"dispatch_id"}, frozenset({"expected_identity"}))
        expected = _identity(request["expected_identity"]) if "expected_identity" in request else None
        result = read_managed_dispatch(store, request["dispatch_id"], expected_identity=expected)
        return {"ok": True, **result.as_dict()}

    _require_fields(
        request, {"dispatch_id", "expected_identity"}, frozenset({"require_review_receipt", "review_receipt"})
    )
    expected = _identity(request["expected_identity"])
    if config is not None:
        require_native_workspace(config, expected.workspace_root)
    request["expected_identity"] = expected
    return settle_managed_dispatch(store, **request).settlement_payload


def main(argv: list[str] | None = None) -> int:
    from workbay_protocol.cli_contract import ExitCode, JsonArgumentParser, emit_json

    parser = JsonArgumentParser(description=__doc__)
    parser.add_argument("command", choices=("submit", "status", "settle"))
    parser.add_argument("--input", type=Path, help="JSON request file (default stdin)")
    parser.add_argument("--workspace-root", type=Path, help="WorkBay project root or linked worktree")
    parser.add_argument("--binding-dir", type=Path, help="Override the adapter-owned binding directory")
    args = parser.parse_args(argv)
    try:
        document = args.input.read_bytes() if args.input is not None else sys.stdin.read()
        request = decode_json_object(document)
    except (OSError, ValueError, RecursionError):
        emit_json(
            {"ok": False, "reason": "invalid_request", "detail": "expected a JSON request object with unique keys"}
        )
        return int(ExitCode.USAGE)

    try:
        with redirect_stdout(sys.stderr):
            payload = _dispatch(args, request)
    except OrcaBindingRefusal as exc:
        emit_json({"ok": False, "reason": exc.reason, "detail": exc.detail})
        return int(ExitCode.REFUSED)
    except Exception as exc:  # noqa: BLE001 - Keep the CLI response machine-readable on runtime failures.
        emit_json({"ok": False, "reason": "internal", "detail": type(exc).__name__})
        return int(ExitCode.INTERNAL)
    emit_json(payload)
    if args.command == "status" and payload.get("degraded") is True:
        return int(ExitCode.DEGRADED)
    if args.command == "settle" and payload["product_accepted"] is False:
        return int(ExitCode.REFUSED)
    return int(ExitCode.OK)


if __name__ == "__main__":
    raise SystemExit(main())
