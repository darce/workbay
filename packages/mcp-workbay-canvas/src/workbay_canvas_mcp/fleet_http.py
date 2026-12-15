"""Read-only Fleet routes. LocalRequestGuard supplies the loopback boundary.

GET never refreshes snapshots or writes a database. The orchestrator is imported
inside handlers so importing the local-server module adds no collector activity.
"""

from __future__ import annotations

import asyncio
import errno
import hashlib
import json
import os
import re
import stat
from collections import defaultdict
from contextlib import ExitStack, contextmanager
from itertools import chain
from pathlib import Path
from threading import Lock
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
_SNAPSHOT_PATH = Path("fleet/snapshot.json")
_DESKTOP_FIELDS = (
    "schema_version", "observed_at", "state", "partial", "root", "refresh", "acx_bulkhead",
    "reclaim_custody", "repos", "sibling_repos", "nodes", "orca_sessions",
)
_DESKTOP_NODE_FALLBACK = 200
_MAX_IF_NONE_MATCH_BYTES = 8 * 1024
# RFC 9110 entity-tags allow commas inside the quoted opaque value.
_ETAG_LIST_MEMBER = re.compile(r'[ \t]*(?:(?:W/)?("[\x21\x23-\x7e\x80-\xff]*")[ \t]*)?(?:,|\Z)')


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


@contextmanager
def _open_ledger_file(state_fd: int, path: Path):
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
        info = os.fstat(file_fd)
        if not stat.S_ISREG(info.st_mode):
            raise PermissionError("Fleet files must be regular files")
        yield file_fd, info


def _read_open_file(file_fd: int, *, limit: int | None) -> bytes:
    with os.fdopen(file_fd, "rb", closefd=False) as stream:
        if limit is None:
            return stream.read()
        data = stream.read(limit + 1)
        if len(data) > limit:
            raise ValueError("Fleet file too large")
        return data


def _read_ledger_file(state_fd: int, path: Path, *, limit: int | None = None) -> bytes:
    with _open_ledger_file(state_fd, path) as (file_fd, _):
        return _read_open_file(file_fd, limit=limit)


def _read_snapshot_bytes(state_fd: int) -> bytes:
    return _read_ledger_file(state_fd, _SNAPSHOT_PATH)


def _matches_if_none_match(values: list[str], etag: str) -> bool:
    if not values or sum(map(len, values)) + len(values) - 1 > _MAX_IF_NONE_MATCH_BYTES:
        return False
    value = ",".join(values).strip(" \t")
    if value == "*":
        return True

    opaque_tag = etag.removeprefix("W/")
    matched = False
    offset = 0
    while offset < len(value):
        member = _ETAG_LIST_MEMBER.match(value, offset)
        if member is None:
            return False
        matched = matched or member[1] == opaque_tag
        offset = member.end()
    return matched


def _snapshot_rows(value):
    if value is None:
        return []
    if not isinstance(value, list) or any(not isinstance(row, dict) for row in value):
        raise ValueError("invalid snapshot rows")
    return value


def _group_lanes(group):
    raw_lanes = group.get("lanes")
    if raw_lanes is None:
        raw_lanes = group.get("nodes")
    return _snapshot_rows(raw_lanes)


def _desktop_lane_bindings(document):
    repos = document.get("repos")
    flat_lanes = _snapshot_rows(document.get("lanes"))
    live_task_refs = {
        task_ref for lane in flat_lanes if isinstance(task_ref := lane.get("task_ref"), str) and task_ref
    }
    exact_lanes = {}

    def add_exact_lane(lane, project_id):
        lane_id = lane.get("lane_id")
        if not isinstance(lane_id, str):
            return
        task_ref = lane.get("task_ref")
        raw_id = lane.get("id")
        if isinstance(raw_id, str):
            resolved_id = raw_id
        elif type(raw_id) is int:
            resolved_id = f"ledger:{raw_id}"
        elif isinstance(task_ref, str):
            resolved_id = f"lane:{len(task_ref.encode('utf-8'))}:{task_ref}:{lane_id}"
        else:
            resolved_id = lane_id
        exact_lanes[resolved_id] = (project_id, lane_id, task_ref)

    for group in chain(_snapshot_rows(repos), _snapshot_rows(document.get("sibling_repos"))):
        lanes = _group_lanes(group)
        project_id = group.get("project_id")
        if project_id is None:
            project_id = group.get("id")
        if project_id is None:
            lane_projects = {project for lane in lanes if isinstance(project := lane.get("project_id"), str)}
            if len(lane_projects) == 1:
                project_id = next(iter(lane_projects))
        for lane in lanes:
            if isinstance(task_ref := lane.get("task_ref"), str) and task_ref:
                live_task_refs.add(task_ref)
            add_exact_lane(lane, project_id)

    if repos is not None:
        return live_task_refs, exact_lanes

    projects_by_task: dict[str, set[str]] = defaultdict(set)
    for task in _snapshot_rows(document.get("tasks")):
        task_ref = task.get("task_ref")
        task_project = task.get("project_id")
        if isinstance(task_ref, str) and isinstance(task_project, str):
            projects_by_task[task_ref].add(task_project)
        lanes = (task,) if task.get("lane_id") is not None else _snapshot_rows(task.get("lanes"))
        for lane in lanes:
            retention_ref = lane.get("task_ref") or task_ref
            if isinstance(retention_ref, str) and retention_ref:
                live_task_refs.add(retention_ref)
            # Swift uses task lanes for binding only when the flat lane list is empty or missing.
            if not flat_lanes:
                project_id = lane.get("project_id")
                add_exact_lane(lane, task_project if project_id is None else project_id)

    for lane in flat_lanes:
        project_id = lane.get("project_id")
        if project_id is None and isinstance(task_ref := lane.get("task_ref"), str):
            task_projects = projects_by_task.get(task_ref)
            if task_projects and len(task_projects) == 1:
                project_id = next(iter(task_projects))
        add_exact_lane(lane, project_id)
    return live_task_refs, exact_lanes


def _desktop_nodes(document, nodes):
    if len(nodes) <= _DESKTOP_NODE_FALLBACK:
        return nodes

    live_task_refs, exact_lanes = _desktop_lane_bindings(document)
    kept = set()
    for index, node in enumerate(nodes):
        kind = node.get("node_kind")
        task_ref = node.get("task_ref")
        if kind in (None, "lane"):
            node_id = node.get("id")
            binding = exact_lanes.get(node_id) if isinstance(node_id, str) else None
            if binding is None:
                continue
            project_id, lane_id, lane_task_ref = binding
            node_project = node.get("project_id")
            node_lane_id = node.get("lane_id")
            if (
                (node_project is not None and node_project != project_id)
                or not isinstance(node_lane_id, str)
                or node_lane_id != lane_id
                or (lane_task_ref is not None and lane_task_ref != task_ref)
            ):
                continue
            kept.add(index)
        elif not isinstance(kind, str) or not kind:
            continue
        if isinstance(task_ref, str) and task_ref:
            live_task_refs.add(task_ref)

    if not live_task_refs and not kept:
        return nodes[:_DESKTOP_NODE_FALLBACK]

    indexes_by_id: dict[str, list[int]] = defaultdict(list)
    for index, node in enumerate(nodes):
        if isinstance(node_id := node.get("id"), str):
            indexes_by_id[node_id].append(index)
        if isinstance(task_ref := node.get("task_ref"), str) and task_ref in live_task_refs:
            kept.add(index)

    pending = list(kept)
    while pending:
        node = nodes[pending.pop()]
        dependencies = node.get("depends_on")
        if dependencies is None:
            dependencies = []
        if not isinstance(dependencies, list):
            raise ValueError("invalid snapshot dependencies")
        for ref in chain((node.get("parent_id"),), dependencies):
            if not isinstance(ref, str):
                continue
            for index in indexes_by_id.pop(ref, ()):
                if index not in kept:
                    kept.add(index)
                    pending.append(index)
    return [node for index, node in enumerate(nodes) if index in kept]


def _reject_json_constant(value: str):
    raise ValueError(f"invalid JSON constant: {value}")


def _project_desktop_snapshot(data: bytes) -> bytes:
    document = json.loads(data, parse_constant=_reject_json_constant)
    version = document.get("schema_version") if isinstance(document, dict) else None
    if type(version) is not int or version != 1:
        raise ValueError("invalid snapshot version")

    keys = (*_DESKTOP_FIELDS, "lanes", "tasks") if document.get("repos") is None else _DESKTOP_FIELDS
    projected = {key: document[key] for key in keys if key in document}
    if (nodes := projected.get("nodes")) is not None:
        projected["nodes"] = _desktop_nodes(document, _snapshot_rows(nodes))
    return json.dumps(projected, ensure_ascii=False, separators=(",", ":"), allow_nan=False).encode()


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
    desktop_cache: tuple[tuple[int, int, int, int], bytes] | None = None
    desktop_cache_lock = Lock()

    def verify_ledger():
        return _verified_ledger(configured_state_dir, state_dir)

    def read_document(state_fd):
        value = json.loads(_read_snapshot_bytes(state_fd))
        if not isinstance(value, dict):
            raise ValueError("invalid snapshot")
        return value

    def read_desktop(file_fd, file_identity, *, size):
        nonlocal desktop_cache
        with desktop_cache_lock:
            if desktop_cache is None or desktop_cache[0] != file_identity:
                desktop_cache = (file_identity, _project_desktop_snapshot(_read_open_file(file_fd, limit=size)))
            return desktop_cache[1]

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

    def read_snapshot_response(view: str, invalid_query: bool, if_none_match: list[str]) -> Response:
        headers = role_headers
        root_verified = False
        try:
            _verified_directory(raw_root)
            root_verified = True
            with _open_verified_ledger(state_dir, verify_ledger()) as state_fd:
                headers = ledger_headers
                if invalid_query:
                    return _error("invalid_query", 400, headers=headers)
                with _open_ledger_file(state_fd, _SNAPSHOT_PATH) as (file_fd, info):
                    if info.st_size > _MAX_RECORD_BYTES:
                        raise ValueError("Fleet file too large")
                    file_identity = (info.st_dev, info.st_ino, info.st_mtime_ns, info.st_size)
                    revision = "-".join(f"{value:x}" for value in file_identity)
                    etag = f'W/"v1-{view}-{revision}"'
                    response_headers = {**headers, "ETag": etag}

                    body = None
                    if view == "desktop":
                        # A generation must decode before it can be revalidated.
                        try:
                            body = read_desktop(file_fd, file_identity, size=info.st_size)
                        except (ValueError, RecursionError):
                            return _error("snapshot_unavailable", 503, headers=headers)
                    if _matches_if_none_match(if_none_match, etag):
                        return Response(status_code=304, headers=response_headers)
                    if body is None:
                        body = _read_open_file(file_fd, limit=info.st_size)
                    return Response(body, media_type="application/json", headers=response_headers)
        except (OSError, RuntimeError, ValueError) as exc:
            if invalid_query:
                return _error("invalid_query", 400, headers=headers)
            if root_verified and isinstance(exc, FileNotFoundError):
                return _error("no_snapshot", 404, headers=headers, hint="run workbay fleet")
            return _error("snapshot_unavailable", 503, headers=role_headers)

    @server.custom_route("/api/fleet/snapshot", methods=["GET"])
    async def snapshot(request: Request):
        query = request.query_params
        view = query.get("view", "full")
        invalid_query = (
            view not in ("full", "desktop")
            or any(key != "view" for key in query)
            or len(query.getlist("view")) > 1
        )
        return await asyncio.to_thread(
            read_snapshot_response, view, invalid_query, request.headers.getlist("if-none-match"),
        )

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
