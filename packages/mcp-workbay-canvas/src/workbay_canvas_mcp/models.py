"""Typed Canvas / Node / Edge models for canvas-mcp.

Slice-2 surface. Nodes and edges are typed via :class:`NodeKind` and
:class:`EdgeKind`. ``task_ref``, ``decision_id``, and ``finding_id`` on a
node are not foreign-key-enforced against ``mcp-workbay-handoff``;
dangling references are tolerated by design (the canvas survives a
handoff archive or rename).
"""

from __future__ import annotations

import math
from collections import Counter
from collections.abc import Iterable, Sequence
from enum import Enum
from typing import Any, Self

from pydantic import BaseModel, Field, field_validator, model_validator


class NodeKind(str, Enum):
    TASK = "task"
    SLICE = "slice"
    DECISION = "decision"
    FINDING = "finding"
    LANE = "lane"
    WORKER = "worker"
    FREEFORM = "freeform"


class EdgeKind(str, Enum):
    DEPENDS_ON = "depends_on"
    BLOCKS = "blocks"
    DERIVES_FROM = "derives_from"
    ASSIGNED_TO = "assigned_to"
    PRODUCED = "produced"
    FREEFORM = "freeform"


class Node(BaseModel):
    """A typed canvas node.

    ``id`` is unique within a Canvas. ``task_ref`` / ``decision_id`` /
    ``finding_id`` reference handoff identifiers without foreign-key
    enforcement. ``x`` / ``y`` are optional layout coordinates; absent
    coordinates mean "no fixed position yet". Present coordinates must be
    finite: ``NaN`` / ``Infinity`` are rejected at the model boundary
    because they cannot be persisted faithfully (SQLite stores ``NaN`` as
    ``NULL``) and cannot be serialized as strict JSON. Booleans are rejected
    too rather than coerced to ``1.0`` / ``0.0``.
    """

    id: str
    kind: NodeKind
    label: str
    task_ref: str | None = None
    decision_id: str | None = None
    finding_id: str | None = None
    lane_id: str | None = None
    x: float | None = None
    y: float | None = None

    @field_validator("x", "y", mode="before")
    @classmethod
    def _coordinates_must_not_be_bool(cls, value: object) -> object:
        # ``bool`` subclasses ``int``, so lax float coercion would silently turn
        # ``True`` / ``False`` into ``1.0`` / ``0.0``; reject it before that runs.
        if isinstance(value, bool):
            raise ValueError(_coordinate_violation(value))
        return value

    @field_validator("x", "y")
    @classmethod
    def _coordinates_must_be_finite(cls, value: float | None) -> float | None:
        problem = _coordinate_violation(value)
        if problem is not None:
            raise ValueError(problem)
        return value


def _coordinate_violation(value: object) -> str | None:
    """Return why ``value`` is not an acceptable node coordinate, or ``None``.

    ``None`` (no fixed position) and finite ``int`` / ``float`` values pass.
    ``bool`` is refused even though it subclasses ``int``.
    """

    if value is None:
        return None
    if isinstance(value, bool):
        return f"node coordinates must be numbers, not booleans, got {value!r}"
    if isinstance(value, int | float):
        try:
            if math.isfinite(value):
                return None
        except OverflowError:  # an int beyond the float range
            pass
    return f"node coordinates must be finite numbers, got {value!r}"


def _duplicate_ids(ids: Iterable[str]) -> list[str]:
    """Return every id that occurs more than once, in first-seen order."""

    return [value for value, count in Counter(ids).items() if count > 1]


def _duplicate_id_violation(nodes: Sequence[Node], edges: Sequence[Edge]) -> str | None:
    problems: list[str] = []
    duplicate_nodes = _duplicate_ids(n.id for n in nodes)
    if duplicate_nodes:
        problems.append("duplicate node ids: " + ", ".join(repr(i) for i in duplicate_nodes))
    duplicate_edges = _duplicate_ids(e.id for e in edges)
    if duplicate_edges:
        problems.append("duplicate edge ids: " + ", ".join(repr(i) for i in duplicate_edges))
    return "Canvas ids must be unique: " + "; ".join(problems) if problems else None


def _dangling_edge_violation(nodes: Sequence[Node], edges: Sequence[Edge]) -> str | None:
    node_ids = {n.id for n in nodes}
    dangling: list[str] = []
    for edge in edges:
        if edge.source not in node_ids:
            dangling.append(f"edge {edge.id!r} source={edge.source!r}")
        if edge.target not in node_ids:
            dangling.append(f"edge {edge.id!r} target={edge.target!r}")
    return "Canvas edges reference unknown node ids: " + "; ".join(dangling) if dangling else None


class Edge(BaseModel):
    """A typed edge between two node ids within the same Canvas."""

    id: str
    kind: EdgeKind
    source: str
    target: str
    label: str | None = None


class Canvas(BaseModel):
    """A canvas document keyed by ``canvas_ref``.

    ``canvas_ref`` is the stable string identifier callers use to
    address this canvas (for example ``"task:internal"`` for the
    canonical task-derived canvas).

    Coherence invariants: every ``Node.id`` is unique within ``nodes``,
    every ``Edge.id`` is unique within ``edges``, and every edge's
    ``source`` and ``target`` appear in the node id set. ``upsert_canvas``
    re-checks these (plus finite coordinates) via
    :func:`ensure_canvas_invariants` before writing, so the store never
    persists dangling edges or unreadable rows even for a Canvas built with
    ``model_copy`` / ``model_construct``, and id-keyed consumers
    (reconciliation, layout) never silently collapse duplicates.
    """

    canvas_ref: str
    nodes: list[Node] = Field(default_factory=list)
    edges: list[Edge] = Field(default_factory=list)
    updated_at: str | None = None
    """Last persisted update timestamp, populated by :class:`CanvasStore`.

    Browser clients use this as a lightweight stale-draft guard before
    submitting full-replace edits through ``upsert_canvas``.
    """
    metadata: dict[str, Any] = Field(default_factory=dict)
    """Transient, call-scoped annotations (e.g. layout warnings).

    Not persisted: :class:`CanvasStore` ignores this field on write and
    always reconstructs it empty on read. Tools such as ``layout_canvas``
    populate ``metadata["layout"]`` on the returned (in-memory) Canvas so
    callers can inspect what the call did without a schema change to the
    persisted ``canvases``/``nodes``/``edges`` tables.
    """

    @model_validator(mode="after")
    def _ids_must_be_unique(self) -> Self:
        problem = _duplicate_id_violation(self.nodes, self.edges)
        if problem is not None:
            raise ValueError(problem)
        return self

    @model_validator(mode="after")
    def _edges_must_reference_existing_nodes(self) -> Self:
        problem = _dangling_edge_violation(self.nodes, self.edges)
        if problem is not None:
            raise ValueError(problem)
        return self


def ensure_canvas_invariants(canvas: Canvas) -> None:
    """Re-check C-INV-1 against ``canvas``'s current field values.

    Pydantic validates only at construction. ``model_copy(update=...)`` and
    ``model_construct(...)`` skip every validator, so a Canvas or one of its
    nodes can hold values the model would refuse: a ``NaN`` / infinite /
    ``bool`` coordinate, a duplicate id, a dangling edge, or a bare string where
    an enum kind belongs. Persisting such a Canvas writes rows that
    ``CanvasStore.get_canvas`` can no longer load, so write paths call this
    first. Raises ``ValueError`` listing every violation.
    """

    problems: list[str] = []
    nodes: list[Node] = []
    edges: list[Edge] = []
    for index, node in enumerate(canvas.nodes):
        if not isinstance(node, Node):
            problems.append(f"nodes[{index}] is not a Node: {type(node).__name__}")
            continue
        nodes.append(node)
        if not isinstance(node.kind, NodeKind):
            problems.append(f"node {node.id!r} kind is not a NodeKind: {node.kind!r}")
        for axis, value in (("x", node.x), ("y", node.y)):
            coordinate_problem = _coordinate_violation(value)
            if coordinate_problem is not None:
                problems.append(f"node {node.id!r} {axis}: {coordinate_problem}")
    for index, edge in enumerate(canvas.edges):
        if not isinstance(edge, Edge):
            problems.append(f"edges[{index}] is not an Edge: {type(edge).__name__}")
            continue
        edges.append(edge)
        if not isinstance(edge.kind, EdgeKind):
            problems.append(f"edge {edge.id!r} kind is not an EdgeKind: {edge.kind!r}")
    for graph_problem in (_duplicate_id_violation(nodes, edges), _dangling_edge_violation(nodes, edges)):
        if graph_problem is not None:
            problems.append(graph_problem)
    if problems:
        raise ValueError(f"Canvas {canvas.canvas_ref!r} violates its graph invariants: " + "; ".join(problems))


class CanvasSpec(BaseModel):
    """Lightweight per-canvas summary for the canvas-index / list view.

    Returned by ``list_canvases`` so a UI can render the set of stored
    canvases without fetching every full :class:`Canvas`. The ``Canvas``
    model has no title, so consumers use ``canvas_ref`` as the display
    label. ``created_at`` / ``updated_at`` are the verbatim TEXT
    timestamps stored on the ``canvases`` row.
    """

    canvas_ref: str
    node_count: int
    edge_count: int
    created_at: str
    updated_at: str
