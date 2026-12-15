#!/usr/bin/env python3
"""Serve a single-attempt Variant B transport probe on loopback or a private Unix socket."""

from __future__ import annotations

import argparse
import json
import os
import signal
import time
from collections.abc import Sequence
from dataclasses import asdict
from pathlib import Path

from workbay_orchestrator_mcp.orchestration import a2a_backend_adapter as a2a
from workbay_orchestrator_mcp.orchestration import a2a_p1_canary_deploy as canary
from workbay_orchestrator_mcp.orchestration import a2a_p1_live_driver as live


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description=__doc__,
        epilog="Use the issued bearer on both listeners. Unix requests also authenticate the daemon owner's UID.",
    )
    address = parser.add_mutually_exclusive_group()
    address.add_argument("--port", type=int, default=0, help="127.0.0.1 port, with 0 allocating a free port")
    address.add_argument("--socket", type=Path, help="Unix socket under a protected directory")
    parser.add_argument("--server-id", default="workbay-a2a-launcher")
    parser.add_argument("--version-tuple-sha256", required=True)
    parser.add_argument("--a2a-protocol-version", default=a2a.A2A_PROTOCOL_VERSION)
    parser.add_argument("--backend", default=live.DEFAULT_DISPATCH.backend)
    parser.add_argument("--credential", default=a2a.API_KEY_CREDENTIAL)
    parser.add_argument("--ttl-seconds", type=int, default=300, choices=range(1, 3601), metavar="SECONDS")
    parser.add_argument("--admission-file", required=True, type=Path, help="new private JSON file for scope and bearer")
    options = parser.parse_args(argv)
    stopping = False

    def stop(_signum: int, _frame: object) -> None:
        nonlocal stopping
        stopping = True

    if not 0 <= options.port <= 65535:
        parser.error("port must be between 0 and 65535")

    signals = (signal.SIGINT, signal.SIGTERM)
    previous_handlers = {signum: signal.signal(signum, stop) for signum in signals}
    try:
        pin = a2a.A2APeerPin(options.server_id, options.version_tuple_sha256, options.a2a_protocol_version)
        scope = live.new_writer_scope("daemon", timeout_seconds=options.ttl_seconds)
        with live.fixed_responder_listener(
            pin,
            scope,
            port=options.port,
            socket_path=options.socket,
            backend=options.backend,
            credential=options.credential,
        ) as (server, bearer):
            endpoint = server.endpoint
            banner = {"endpoint": endpoint, **asdict(pin), "pid": os.getpid()}
            # Exclusive publication keeps an existing credential file intact.
            path = options.admission_file
            temporary = canary._write_temporary(path, {"scope": asdict(scope), "bearer": bearer, **banner})
            try:
                os.link(temporary, path)
            finally:
                temporary.unlink()
            canary._fsync_directory(path.parent)
            print(json.dumps(banner, sort_keys=True), flush=True)
            server.timeout = 0.1
            while not stopping and time.time() < scope.expires_at:
                server.handle_request()
    except (OSError, ValueError, a2a.A2ATransportError) as exc:
        print(json.dumps({"ok": False, "error": type(exc).__name__, "reason": str(exc)}, sort_keys=True), flush=True)
        return 1
    finally:
        for signum, handler in previous_handlers.items():
            signal.signal(signum, handler)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
