"""Read-only Fleet routes. LocalRequestGuard supplies the loopback boundary.

GET never refreshes snapshots or writes a database. The orchestrator is imported
inside handlers so importing the local-server module adds no collector activity.
"""

from __future__ import annotations

import errno
import hashlib
import json
import os
import stat
from contextlib import ExitStack, contextmanager
from pathlib import Path
from urllib.parse import quote

from starlette.requests import Request
from starlette.responses import JSONResponse, Response
from workbay_handoff_mcp.config import RuntimeConfig
from workbay_protocol.state_layout import resolve_state_layout

from workbay_canvas_mcp.layout import LayoutAlgorithm, LayoutError, layout_canvas_pure
from workbay_canvas_mcp.models import Canvas, Edge, EdgeKind, Node, NodeKind

FLEET_ROOT_HEADER = "X-WorkBay-Fleet-Root"
FLEET_STATE_DIR_HEADER = "X-WorkBay-Fleet-State-Dir"
FLEET_ROLE_HEADER = "X-WorkBay-Fleet-Role"
FLEET_IDENTITY_CAPABILITIES = {
    "scoped_brief_header": True, "scoped_ledger_header": True, "scoped_role_header": True,
}
_HEADERS = {"Cache-Control": "no-store"}
# These cache limits are shared with independently released Fleet producers.
_MAX_RECORD_BYTES = 128 * 1024**2
_MAX_BRIEF_BYTES = 64 * 1024
_MAX_SUMMARY_BYTES = 8192
_MAX_SUMMARY_CHARS = 600


def _error(code, status, *, headers=_HEADERS, **fields):
    return JSONResponse({"error": code, **fields}, status_code=status, headers=headers)


def _verified_directory(raw: str | Path) -> tuple[Path, os.stat_result]:
    # A lexical resolve can collapse file/.. even when the kernel rejects it.
    raw = os.fspath(raw)
    original = os.stat(raw)
    if not stat.S_ISDIR(original.st_mode):
        raise NotADirectoryError(raw)
    resolved = Path(raw).resolve(strict=True)
    if not os.path.samefile(raw, resolved) or not os.path.samestat(original, resolved.stat()):
        raise PermissionError("directory identity changed during resolution")
    return resolved, original


def _verified_ledger(configured_path: Path, state_dir: Path) -> os.stat_result:
    resolved, identity = _verified_directory(configured_path)
    if resolved != state_dir:
        raise PermissionError("configured Fleet ledger changed")
    return identity


@contextmanager
def _open_verified_ledger(state_dir: Path, ledger_identity: os.stat_result):
    state_fd = os.open(state_dir, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        if not os.path.samestat(ledger_identity, os.fstat(state_fd)):
            raise PermissionError("Fleet ledger changed before opening")
        yield state_fd
    finally:
        os.close(state_fd)


def _read_ledger_file(state_fd: int, path: Path, *, limit: int | None = None) -> bytes:
    if not path.parts or path.is_absolute() or ".." in path.parts:
        raise PermissionError("Fleet file path escapes the ledger")
    with ExitStack() as descriptors:
        directory_fd = state_fd
        for part in path.parts[:-1]:
            try:
                directory_fd = os.open(part, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=directory_fd)
            except OSError as exc:
                if exc.errno in (errno.ELOOP, errno.ENOTDIR):
                    raise PermissionError("Fleet directory component refused") from exc
                raise
            descriptors.callback(os.close, directory_fd)
        try:
            file_fd = os.open(path.name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=directory_fd)
        except OSError as exc:
            if exc.errno == errno.ELOOP:
                raise PermissionError("Fleet file symlink refused") from exc
            raise
        descriptors.callback(os.close, file_fd)
        if not stat.S_ISREG(os.fstat(file_fd).st_mode):
            raise PermissionError("Fleet files must be regular files")
        with os.fdopen(file_fd, "rb", closefd=False) as stream:
            if limit is None:
                return stream.read()
            data = stream.read(limit + 1)
            if len(data) > limit:
                raise ValueError("Fleet file too large")
            return data


def _read_snapshot_bytes(state_fd: int) -> bytes:
    return _read_ledger_file(state_fd, Path("fleet/snapshot.json"))


def _snapshot_matches_root(document, selected_identity: os.stat_result) -> bool:
    value = document.get("root")
    if not isinstance(value, str) or not os.path.isabs(value):
        return False
    try:
        _, identity = _verified_directory(value)
        return os.path.samestat(identity, selected_identity)
    except (OSError, RuntimeError, ValueError):
        return False


def _encode_path(path: Path) -> str:
    return quote(str(path), safe="/:-_.~", errors="surrogateescape")


def _brief_links(document, *, limit=None):
    links = {}
    for index, row in enumerate(document.get("passes", [])):
        if not isinstance(row, dict) or not isinstance(pass_id := row.get("pass_id"), str):
            continue
        if pass_id in links:
            links[pass_id] = None  # An ambiguous pass cannot authorize a brief read.
        elif limit is None or index < limit:
            links[pass_id] = row.get("remote_exec_dir")
    return links


def _read_cached_brief(state_fd, workspace, state_dir, link, *, limit=_MAX_RECORD_BYTES):
    if not link:
        raise KeyError("unknown pass or link")
    candidate = workspace / link / "brief.md"
    if not candidate.is_relative_to(state_dir):
        raise PermissionError("brief path escape")
    return _read_ledger_file(state_fd, candidate.relative_to(state_dir), limit=limit)


def _prompt_summaries(state_fd, workspace, state_dir, document):
    summaries = {}
    for pass_id, link in _brief_links(document, limit=10_000).items():
        try:
            brief = _read_cached_brief(state_fd, workspace, state_dir, link, limit=_MAX_BRIEF_BYTES)
            digest = hashlib.sha256(brief).hexdigest()
            cache = Path("fleet/summaries") / f"{digest}.json"
            row = json.loads(_read_ledger_file(state_fd, cache, limit=_MAX_SUMMARY_BYTES))
        except (OSError, KeyError, ValueError, TypeError, RecursionError):
            continue
        if (
            isinstance(row, dict)
            and row.get("brief_sha256") == digest
            and row.get("source") == "ai"
            and isinstance(row.get("summary"), str)
            and len(row["summary"]) <= _MAX_SUMMARY_CHARS
            and isinstance(row.get("model"), str)
            and isinstance(row.get("generated_at"), str)
        ):
            summaries[pass_id] = row
    return summaries


def register_fleet_api(server, *, workspace_root, fleet_mode: bool = False):
    raw_root = os.fspath(workspace_root)
    if not os.path.isabs(raw_root):
        raw_root = os.path.join(os.getcwd(), raw_root)
    root = Path(raw_root)
    runtime = RuntimeConfig.for_repo(root)
    state_dir = runtime.state_dir
    # Keep the layout's original path so strict resolution sees every component.
    configured_state_dir = resolve_state_layout(runtime.workspace_root).state_dir
    workspace = Path(os.path.abspath(raw_root))
    server_role = "fleet" if fleet_mode else "studio"
    role_headers = {**_HEADERS, FLEET_ROLE_HEADER: server_role}
    ledger_headers = {**role_headers, FLEET_STATE_DIR_HEADER: _encode_path(state_dir)}

    def verify_ledger():
        return _verified_ledger(configured_state_dir, state_dir)

    def read_document(state_fd):
        value = json.loads(_read_snapshot_bytes(state_fd))
        if not isinstance(value, dict):
            raise ValueError("invalid snapshot")
        return value

    @server.custom_route("/api/fleet/identity", methods=["GET"])
    async def identity(_request: Request):
        try:
            selected_root, _ = _verified_directory(raw_root)
            verify_ledger()
        except (OSError, RuntimeError, ValueError):
            return _error("fleet_identity_unavailable", 503)
        document = {"schema_version": 1, "kind": server_role, "root": str(selected_root)}
        if fleet_mode:
            document.update(FLEET_IDENTITY_CAPABILITIES, state_dir=str(state_dir))
        return JSONResponse(document, headers=_HEADERS)

    @server.custom_route("/api/fleet/snapshot", methods=["GET"])
    async def snapshot(_request: Request):
        try:
            _verified_directory(raw_root)
        except (OSError, RuntimeError, ValueError):
            return _error("snapshot_unavailable", 503, headers=role_headers)
        headers = role_headers
        try:
            with _open_verified_ledger(state_dir, verify_ledger()) as state_fd:
                headers = ledger_headers
                return Response(_read_snapshot_bytes(state_fd), media_type="application/json", headers=headers)
        except FileNotFoundError:
            return _error("no_snapshot", 404, headers=headers, hint="run workbay fleet")
        except (OSError, RuntimeError, ValueError):
            return _error("snapshot_unavailable", 503, headers=role_headers)

    @server.custom_route("/api/fleet/tree", methods=["GET"])
    async def tree(request: Request):
        from workbay_orchestrator_mcp.orchestration.fleet_snapshot import build_lineage_tree

        try:
            if set(request.query_params) - {"root", "limit"}:
                raise ValueError("unsupported query")
            limit = int(request.query_params.get("limit", "200"))
            if not 1 <= limit <= 1000:
                raise ValueError("limit must be 1..1000")
        except ValueError as exc:
            return _error("invalid_query", 400, message=str(exc))
        try:
            selected_root, selected_identity = _verified_directory(raw_root)
        except (OSError, RuntimeError, ValueError):
            return _error("snapshot_unavailable", 503)
        try:
            with _open_verified_ledger(state_dir, verify_ledger()) as state_fd:
                observed = read_document(state_fd)
                if not _snapshot_matches_root(observed, selected_identity):
                    return _error("snapshot_unavailable", 503)
                graph = build_lineage_tree(observed, root_id=request.query_params.get("root"), limit=limit)
                summaries = _prompt_summaries(state_fd, workspace, state_dir, observed) if workspace == selected_root else {}
            nodes = [
                Node(
                    id=n["id"],
                    kind={"task": NodeKind.TASK, "lane": NodeKind.LANE}.get(n["kind"], NodeKind.FREEFORM),
                    label=n.get("lane_id") or n.get("pass_id") or n["id"],
                    task_ref=n.get("task_ref"),
                    lane_id=n.get("lane_id"),
                )
                for n in graph["nodes"]
            ]
            edges = []
            for index, e in enumerate(graph["edges"]):
                # Builder containment is parent->child; lineage already consumer->input.
                child, parent = (
                    (e["target"], e["source"]) if e["relation"] == "contains" else (e["source"], e["target"])
                )
                edges.append(
                    Edge(
                        id=f"fleet:{index}",
                        kind=EdgeKind.DERIVES_FROM,
                        source=child,
                        target=parent,
                        label=e["relation"] + (" (inferred)" if e["inferred"] else ""),
                    )
                )
            canvas = Canvas(
                canvas_ref="fleet",
                nodes=nodes,
                edges=edges,
                metadata={"fleet": {**graph, "summaries": summaries}},
            )
            laid_out = layout_canvas_pure(canvas, LayoutAlgorithm.HIERARCHICAL)
            # The shared layout returns its own metadata; retain Fleet evidence too.
            laid_out.metadata["fleet"] = canvas.metadata["fleet"]
            return JSONResponse(laid_out.model_dump(mode="json"), headers=_HEADERS)
        except FileNotFoundError:
            return _error("no_snapshot", 404, hint="run workbay fleet")
        except LayoutError as exc:
            return _error("layout_" + exc.reason, 422, message=exc.message)
        except (ValueError, TypeError, KeyError, RecursionError):
            return _error("invalid_snapshot", 422)
        except (OSError, RuntimeError):
            return _error("snapshot_unavailable", 503)

    @server.custom_route("/api/fleet/brief", methods=["GET"])
    async def brief(request: Request):
        with ExitStack() as descriptors:
            try:
                selected_root, selected_identity = _verified_directory(raw_root)
                state_fd = descriptors.enter_context(_open_verified_ledger(state_dir, verify_ledger()))
            except (OSError, RuntimeError, ValueError):
                return Response("brief_workspace_mismatch", status_code=409, media_type="text/plain", headers=_HEADERS)
            brief_headers = {**ledger_headers, FLEET_ROOT_HEADER: _encode_path(selected_root)}
            if set(request.query_params) != {"pass_id"} or not request.query_params.get("pass_id"):
                return _error("invalid_query", 400, headers=brief_headers)
            try:
                observed = read_document(state_fd)
                if not _snapshot_matches_root(observed, selected_identity):
                    return Response("brief_workspace_mismatch", status_code=409, media_type="text/plain", headers=_HEADERS)
                if workspace != selected_root:
                    raise PermissionError("symlink workspace refused")
                link = _brief_links(observed)[request.query_params["pass_id"]]
                data = _read_cached_brief(state_fd, workspace, state_dir, link)
                return Response(data, media_type="text/plain", headers=brief_headers)
            except PermissionError:
                return Response("brief_forbidden", status_code=403, media_type="text/plain", headers=brief_headers)
            except (KeyError, FileNotFoundError):
                return Response("brief_unknown", status_code=404, media_type="text/plain", headers=brief_headers)
            except (OSError, ValueError, TypeError, RecursionError):
                return Response("brief_unavailable", status_code=422, media_type="text/plain", headers=brief_headers)
