"""Find state-machine declarations, transitions, and verification gaps at diff boundaries."""

from __future__ import annotations

import ast
import re
from collections import defaultdict
from collections.abc import Iterable, Iterator, Mapping
from pathlib import Path, PurePosixPath
from typing import Annotated, Literal, NamedTuple, Self

from pydantic import AfterValidator, BaseModel, ConfigDict, Field, TypeAdapter, model_validator

from .validation_contract import _matches, _Nonblank, _repo_relative_posix, _RepoRelative

DEFAULT_REGISTRY_PATH = Path("config/state-machines/state_machine_registry.yaml")
_FALLBACK_REGISTRY_PATH = Path(".workbay/state_machine_registry.yaml")
_DEFAULT_THRESHOLD = 2
_REGISTER_REMEDIATION = "Register in state_machine_registry.yaml or add explicit exemption with rationale"
_VOCABULARY_NAME = re.compile(r"state|status|phase|stage|mode|lifecycle|verdict|disposition", re.IGNORECASE)
_BRANCH_FIELD_NAMES = frozenset({"status", "phase", "state", "stage", "lifecycle_state"})

MachineKind = Literal["explicit_table", "crash_boundary", "exempt"]
VerificationTier = Literal["statechart_check", "tla_check", "property", "unit_only", "exempt"]
SmellKind = Literal["state_vocabulary", "branching_state_logic", "sql_state_update", "crash_boundary_candidate"]
# Attribute references that read as enum members (``HandoffStatus.DONE``) when the
# owner is not an enum declared in the scanned module.
_ENUM_OWNER = re.compile(r"_*[A-Z][A-Za-z0-9]*[a-z][A-Za-z0-9]*")
_ENUM_MEMBER = re.compile(r"[A-Z][A-Z0-9_]*")
# Return-tuple bucket labels are identifier-like tokens, not prose messages.
_BUCKET_LABEL = re.compile(r"[A-Za-z_][A-Za-z0-9_-]{0,63}")
_BUCKET_THRESHOLD = 3


def _json_text(value: str) -> str:
    # Git paths and Python literals can contain lone surrogate code points.
    return value.encode("utf-8", "backslashreplace").decode("utf-8")


_ReportText = Annotated[str, AfterValidator(_json_text)]


class _StrictModel(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True, frozen=True)


class StateMachine(_StrictModel):
    id: _Nonblank
    kind: MachineKind
    authority_paths: tuple[_RepoRelative, ...] = Field(min_length=1)
    states: tuple[_Nonblank, ...] | None = None
    tla_spec: _RepoRelative | None = None
    verification_tier: VerificationTier
    exempt_reason: _Nonblank | None = None
    defect_cluster_threshold: int = Field(default=_DEFAULT_THRESHOLD, ge=1)
    # None keeps whole-file coverage; a tuple covers only smells naming these symbols.
    symbols: tuple[_Nonblank, ...] | None = Field(default=None, min_length=1)

    def covers_symbol(self, symbol: str) -> bool:
        """Return whether this machine covers a smell reported for ``symbol``."""
        if self.symbols is None:
            return True
        return any(symbol == declared or symbol.startswith(f"{declared}.") for declared in self.symbols)

    @model_validator(mode="after")
    def _check_exemption(self) -> Self:
        if (self.exempt_reason is not None) != (self.kind == "exempt" or self.verification_tier == "exempt"):
            msg = "exempt_reason must be present exactly when kind or verification_tier is exempt"
            raise ValueError(msg)
        return self


class StateMachineRegistry(_StrictModel):
    schema_id: Literal["workbay/state-machine-registry@1"] = Field(alias="schema")
    machines: tuple[StateMachine, ...]
    exempt_paths: tuple[_RepoRelative, ...] = ()

    @model_validator(mode="after")
    def _check_unique_ids(self) -> Self:
        if len({machine.id for machine in self.machines}) != len(self.machines):
            msg = "state-machine registry IDs must be unique"
            raise ValueError(msg)
        return self


class StateMachineSmell(_StrictModel):
    path: _ReportText
    line: int = Field(ge=1)
    smell_kind: SmellKind
    symbol: _ReportText
    evidence: tuple[_ReportText, ...]


class UndeclaredStateMachine(StateMachineSmell):
    kind: Literal["undeclared_state_machine"] = "undeclared_state_machine"
    remediation: str = _REGISTER_REMEDIATION


class MissingTlaSpec(_StrictModel):
    kind: Literal["missing_tla_spec"] = "missing_tla_spec"
    machine_id: str
    path: str
    remediation: str = "Restore the TLA+ specification or correct its registry path"


class TlaEscalationRequired(_StrictModel):
    kind: Literal["tla_escalation_required"] = "tla_escalation_required"
    machine_id: str | None = None
    path: _ReportText | None = None
    defect_count: int = Field(ge=0)
    defect_cluster_threshold: int = Field(ge=1)
    remediation: str = "Add a TLA+ specification and declare its tla_spec in state_machine_registry.yaml"


AuditFinding = Annotated[UndeclaredStateMachine | MissingTlaSpec | TlaEscalationRequired, Field(discriminator="kind")]


class StateMachineCoverage(_StrictModel):
    machine_id: str
    paths: tuple[_ReportText, ...]
    verification_tier: VerificationTier
    tla_spec: str | None
    exempt_reason: str | None = None


class StateMachineAuditReport(_StrictModel):
    status: Literal["pass", "fail"]
    findings: tuple[AuditFinding, ...]
    triggered_verifications: tuple[StateMachineCoverage, ...]
    covered_machines: tuple[StateMachineCoverage, ...]
    undeclared_findings: tuple[UndeclaredStateMachine, ...]
    escalation_findings: tuple[TlaEscalationRequired, ...]
    scanned_files: tuple[_ReportText, ...]


def _string_members(node: ast.AST | None) -> set[str]:
    nodes = node.elts if isinstance(node, (ast.List, ast.Set, ast.Tuple)) else (node,)
    return {item.value for item in nodes if isinstance(item, ast.Constant) and isinstance(item.value, str)}


def _reference_name(node: ast.AST) -> str:
    if isinstance(node, ast.Name):
        return node.id
    return node.attr if isinstance(node, ast.Attribute) else ""


def _state_target(node: ast.AST) -> str | None:
    if isinstance(node, ast.Subscript):
        field = node.slice.value if isinstance(node.slice, ast.Constant) else None
    else:
        field = _reference_name(node)
    if isinstance(field, str) and field.lower() in _BRANCH_FIELD_NAMES:
        return ast.unparse(node)
    return None


def _enum_member(node: ast.AST, enums: Mapping[str, Mapping[str, str]]) -> str | None:
    """Resolve ``Owner.MEMBER`` or ``Owner.MEMBER.value`` to a module value or qualified member name."""
    if isinstance(node, ast.Attribute) and node.attr == "value" and isinstance(node.value, ast.Attribute):
        node = node.value
    if not isinstance(node, ast.Attribute):
        return None
    owner = _reference_name(node.value)
    members = enums.get(owner) if isinstance(node.value, ast.Name) else None
    if members is not None and node.attr in members:
        return members[node.attr]
    if _ENUM_OWNER.fullmatch(owner) and _ENUM_MEMBER.fullmatch(node.attr):
        return f"{owner}.{node.attr}"
    return None


class _BranchVisitor(ast.NodeVisitor):
    """Collect literal and enum-member values for each state target in one function's branches."""

    def __init__(self, enums: Mapping[str, Mapping[str, str]] | None = None) -> None:
        self.depth = 0
        self.enums: Mapping[str, Mapping[str, str]] = enums or {}
        self.values: dict[str, set[str]] = defaultdict(set)
        self.lines: dict[str, int] = {}

    def _values(self, node: ast.AST | None) -> set[str]:
        if isinstance(node, (ast.List, ast.Set, ast.Tuple)):
            return set().union(*(self._values(item) for item in node.elts))
        if isinstance(node, ast.Constant):
            return _string_members(node)
        member = _enum_member(node, self.enums) if node is not None else None
        return {member} if member is not None else set()

    def _match_values(self, pattern: ast.pattern) -> set[str]:
        if isinstance(pattern, ast.MatchValue):
            return self._values(pattern.value)
        if isinstance(pattern, ast.MatchOr):
            return set().union(*(self._match_values(item) for item in pattern.patterns))
        if isinstance(pattern, ast.MatchAs) and pattern.pattern is not None:
            return self._match_values(pattern.pattern)
        return set()

    def _record(self, target: ast.AST, values: set[str], line: int) -> None:
        if self.depth and values and (name := _state_target(target)) is not None:
            self.values[name].update(values)
            self.lines[name] = min(self.lines.get(name, line), line)

    def _visit_branch(self, node: ast.AST) -> None:
        self.depth += 1
        self.generic_visit(node)
        self.depth -= 1

    visit_If = _visit_branch
    visit_IfExp = _visit_branch

    def visit_Match(self, node: ast.Match) -> None:
        self.depth += 1
        for case in node.cases:
            self._record(node.subject, self._match_values(case.pattern), case.pattern.lineno)
        self.generic_visit(node)
        self.depth -= 1

    def visit_Compare(self, node: ast.Compare) -> None:
        if self.depth:
            operands = (node.left, *node.comparators)
            for left, op, right in zip(operands[:-1], node.ops, operands[1:], strict=True):
                if isinstance(op, (ast.In, ast.NotIn)):
                    if isinstance(right, (ast.List, ast.Set, ast.Tuple)):
                        self._record(left, self._values(right), node.lineno)
                else:
                    for target, value in ((left, right), (right, left)):
                        if not isinstance(value, (ast.List, ast.Set, ast.Tuple)):
                            self._record(target, self._values(value), node.lineno)
        self.generic_visit(node)

    def visit_Assign(self, node: ast.Assign) -> None:
        if self.depth and not isinstance(node.value, (ast.List, ast.Set, ast.Tuple)):
            for target in node.targets:
                self._record(target, self._values(node.value), node.lineno)
        self.generic_visit(node)

    def visit_AnnAssign(self, node: ast.AnnAssign) -> None:
        if self.depth and not isinstance(node.value, (ast.List, ast.Set, ast.Tuple)):
            self._record(node.target, self._values(node.value), node.lineno)
        self.generic_visit(node)

    def _skip_nested_scope(self, node: ast.AST) -> None:
        pass

    visit_FunctionDef = _skip_nested_scope
    visit_AsyncFunctionDef = _skip_nested_scope
    visit_ClassDef = _skip_nested_scope
    visit_Lambda = _skip_nested_scope


# Recognize an UPDATE (including CTEs), or a standalone SET fragment. Strip
# comments and values so SQL text in those positions can't look like an assignment.
_SQL_START = re.compile(r"\bUPDATE\b|^\s*SET\b", re.IGNORECASE)
_SQL_IGNORED = re.compile(r"--[^\r\n]*|/\*.*?\*/|'(?:''|[^'])*'", re.DOTALL)
_SQL_SET = re.compile(r"\bSET\b", re.IGNORECASE)
_SQL_BOUNDARY = re.compile(
    r'"(?:""|[^"])*"|`(?:``|[^`])*`|\[[^\]]*\]|[(),]|\b(?:WHERE|FROM|RETURNING|ORDER|LIMIT)\b', re.IGNORECASE
)
_SQL_STATE_ASSIGNMENT = re.compile(r'\s*(["`\[]?(?:status|phase)["`\]]?)\s*=', re.IGNORECASE)


def _sql_state_columns(text: str) -> set[str]:
    if not _SQL_START.search(text):
        return set()
    columns = set()
    for statement in _SQL_IGNORED.sub(" ", text).split(";"):
        start = _SQL_START.search(statement)
        if start is None or (set_clause := _SQL_SET.search(statement, start.start())) is None:
            continue
        offset = set_clause.end()
        depth = 0
        for token in _SQL_BOUNDARY.finditer(statement, offset):
            value = token.group()
            if value == "(":
                depth += 1
            elif value == ")":
                depth -= 1
            elif depth == 0 and value == ",":
                if column := _SQL_STATE_ASSIGNMENT.match(statement, offset):
                    columns.add(column[1].strip('"`[]').lower())
                offset = token.end()
            elif depth == 0 and value[0].isalpha():
                break
        if column := _SQL_STATE_ASSIGNMENT.match(statement, offset):
            columns.add(column[1].strip('"`[]').lower())
    return columns


_NESTED_SCOPES = (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef, ast.Lambda)
_FUNCTION_DEFS = (ast.FunctionDef, ast.AsyncFunctionDef)
# Durable DB/audit writes: decision recorders (and the ``*_fn`` injection seams
# that stand in for them), ``conn.commit()``, and mutating ``execute`` SQL.
_RECORDER = re.compile(r"_*(?:\w+_)?record_(?:repo_governance_)?decision(?:_fn)?")
_SQL_WRITE = re.compile(
    r"\s*(?:INSERT|UPDATE|DELETE|REPLACE)\b|\s*WITH\b.*\b(?:INSERT|UPDATE|DELETE)\b", re.IGNORECASE | re.DOTALL
)
_EXECUTE_NAMES = frozenset({"execute", "executemany", "executescript"})
# Atomic/durable filesystem writes: ``os.replace|rename|link|fsync`` (also imported or aliased),
# one-target ``Path.replace``/``Path.rename``, and writers such as ``_write_atomic_private``,
# ``_atomic_write``, or ``_write_json_atomic`` (matched after leading underscores are stripped).
_ATOMIC_WRITER = re.compile(r"(?:\w+_)?(?:atomic_\w*write|write\w*_atomic)\w*")
_PREDICATE_PREFIXES = ("is_", "check_", "assert_", "has_", "can_", "should_", "validate_", "verify_")
_OS_FS_WRITERS = frozenset({"replace", "rename", "link", "fsync"})
_PATH_MOVES = frozenset({"replace", "rename"})
_NON_PATH_REPLACE_OWNERS = frozenset({"copy", "dataclasses"})
_SELF_NAMES = frozenset({"self", "cls"})


def _own_nodes(nodes: Iterable[ast.AST], *, include_nested_functions: bool = False) -> Iterator[ast.AST]:
    """Yield nodes in one scope without descending into nested scopes (optionally keeping methods)."""
    stack = list(reversed(list(nodes)))
    while stack:
        node = stack.pop()
        yield node
        nested = isinstance(node, _NESTED_SCOPES) and not (
            include_nested_functions and isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef))
        )
        if not nested:
            stack.extend(reversed(list(ast.iter_child_nodes(node))))


def _sql_text(node: ast.AST) -> str | None:
    if isinstance(node, ast.Constant) and isinstance(node.value, str):
        return node.value
    if isinstance(node, ast.JoinedStr):
        return "".join(
            item.value if isinstance(item, ast.Constant) and isinstance(item.value, str) else "?"
            for item in node.values
        )
    return None


def _refers_to_recorder(node: ast.AST) -> bool:
    if not isinstance(node, (ast.Name, ast.Attribute, ast.BoolOp, ast.IfExp)):
        return False
    return any(
        isinstance(item, (ast.Name, ast.Attribute)) and _RECORDER.fullmatch(_reference_name(item))
        for item in ast.walk(node)
    )


def _atomic_writer_name(name: str) -> bool:
    """Match atomic writer helpers but not predicates such as ``_is_atomic`` or ``__check_atomic_write``."""
    bare = name.lstrip("_")
    return not bare.startswith(_PREDICATE_PREFIXES) and _ATOMIC_WRITER.fullmatch(bare) is not None


def _path_move_signature(call: ast.Call) -> bool:
    """``Path.replace``/``Path.rename`` take one target, positionally or as ``target=``."""
    if call.args:
        return len(call.args) == 1 and not call.keywords
    return [keyword.arg for keyword in call.keywords] == ["target"]


class _Scope:
    """Names one module or function body binds; class bodies never join a lookup chain."""

    def __init__(self, body: Iterable[ast.AST], arguments: ast.arguments | None = None) -> None:
        self.values: dict[str, list[ast.AST | None]] = {}
        self.functions: dict[str, list[ast.FunctionDef | ast.AsyncFunctionDef]] = {}
        self.os_modules: set[str] = set()
        self.os_functions: dict[str, str] = {}
        self.global_names: set[str] = set()
        self.nonlocal_names: set[str] = set()
        if arguments is not None:
            for arg in (*arguments.posonlyargs, *arguments.args, *arguments.kwonlyargs):
                self._bind(arg.arg, None)
            for arg in (arguments.vararg, arguments.kwarg):
                if arg is not None:
                    self._bind(arg.arg, None)
        for node in _own_nodes(body):
            self._collect(node)

    def _bind(self, name: str, value: ast.AST | None) -> None:
        self.values.setdefault(name, []).append(value)

    def _target(self, target: ast.AST, value: ast.AST | None) -> None:
        if isinstance(target, ast.Name):
            self._bind(target.id, value)
        elif isinstance(target, (ast.Tuple, ast.List)):
            for item in target.elts:
                self._target(item, None)
        elif isinstance(target, ast.Starred):
            self._target(target.value, None)

    def _collect(self, node: ast.AST) -> None:
        if isinstance(node, ast.Global):
            self.global_names.update(node.names)
        elif isinstance(node, ast.Nonlocal):
            self.nonlocal_names.update(node.names)
        elif isinstance(node, _FUNCTION_DEFS):
            self.functions.setdefault(node.name, []).append(node)
            self._bind(node.name, None)
        elif isinstance(node, ast.ClassDef):
            self._bind(node.name, None)
        elif isinstance(node, ast.Assign):
            for target in node.targets:
                self._target(target, node.value)
        elif isinstance(node, (ast.AnnAssign, ast.NamedExpr)):
            self._target(node.target, node.value)
        elif isinstance(node, (ast.AugAssign, ast.For, ast.AsyncFor)):
            self._target(node.target, None)
        elif isinstance(node, ast.withitem) and node.optional_vars is not None:
            self._target(node.optional_vars, None)
        elif isinstance(node, (ast.ExceptHandler, ast.MatchAs, ast.MatchStar)) and node.name:
            self._bind(node.name, None)
        elif isinstance(node, ast.MatchMapping) and node.rest:
            self._bind(node.rest, None)
        elif isinstance(node, ast.Import):
            for alias in node.names:
                local = alias.asname or alias.name.partition(".")[0]
                self._bind(local, None)
                if alias.name == "os" or (alias.asname is None and alias.name.startswith("os.")):
                    self.os_modules.add(local)
        elif isinstance(node, ast.ImportFrom):
            for alias in node.names:
                local = alias.asname or alias.name
                self._bind(local, None)
                if node.module == "os" and not node.level and alias.name in _OS_FS_WRITERS:
                    self.os_functions[local] = alias.name


def _lookup(name: str, chain: tuple[_Scope, ...]) -> _Scope | None:
    """Return the innermost scope in ``chain`` (ending at the module) that binds ``name``."""
    for scope in chain:
        if name in scope.global_names:
            return chain[-1] if name in chain[-1].values else None
        if name in scope.values and name not in scope.nonlocal_names:
            return scope
    return None


def _os_function(func: ast.AST, chain: tuple[_Scope, ...]) -> str | None:
    """Resolve ``os.X``, ``<os alias>.X``, or a name imported ``from os`` to ``X``."""
    if isinstance(func, ast.Name):
        scope = _lookup(func.id, chain)
        if scope is None:  # An unresolved bare ``fsync`` is still the durable-write primitive.
            return func.id if func.id == "fsync" else None
        return scope.os_functions.get(func.id)
    if isinstance(func, ast.Attribute) and isinstance(func.value, ast.Name):
        owner = func.value.id
        scope = _lookup(owner, chain)
        is_os = owner == "os" if scope is None else owner in scope.os_modules
        return func.attr if is_os else None
    return None


def _sql_texts(node: ast.AST, chain: tuple[_Scope, ...]) -> list[str]:
    """Return SQL literal text, resolving a name only through the innermost scope that binds it."""
    text = _sql_text(node)
    if text is not None:
        return [text]
    if isinstance(node, ast.Name) and (scope := _lookup(node.id, chain)) is not None:
        resolved = (_sql_text(value) for value in scope.values[node.id] if value is not None)
        return [item for item in resolved if item is not None]
    return []


class _Function(NamedTuple):
    node: ast.FunctionDef | ast.AsyncFunctionDef
    chain: tuple[_Scope, ...]
    owner: ast.ClassDef | None  # Nearest enclosing class: the only target for ``self.``/``cls.`` helpers.


class _Writes(NamedTuple):
    by_kind: dict[str, set[str]]
    helpers: frozenset[ast.AST]


class _WriteIndex:
    """Classify durable writes per function, following one level of lexically resolved local helpers."""

    def __init__(self, tree: ast.Module) -> None:
        self.module = _Scope(tree.body)
        self.functions: dict[ast.AST, _Function] = {}
        self.methods: dict[ast.AST, dict[str, list[ast.FunctionDef | ast.AsyncFunctionDef]]] = {}
        self.class_chains: dict[ast.AST, tuple[_Scope, ...]] = {}
        self._helper_writes: dict[ast.AST, bool] = {}
        self._index(tree.body, (self.module,), None)

    def _index(self, body: Iterable[ast.AST], chain: tuple[_Scope, ...], owner: ast.ClassDef | None) -> None:
        for node in _own_nodes(body):
            if isinstance(node, _FUNCTION_DEFS):
                inner = (_Scope(node.body, node.args), *chain)
                self.functions[node] = _Function(node, inner, owner)
                self._index(node.body, inner, owner)
            elif isinstance(node, ast.ClassDef):
                methods: dict[str, list[ast.FunctionDef | ast.AsyncFunctionDef]] = {}
                for item in _own_nodes(node.body):
                    if isinstance(item, _FUNCTION_DEFS):
                        methods.setdefault(item.name, []).append(item)
                self.methods[node] = methods
                self.class_chains[node] = chain
                self._index(node.body, chain, node)

    def function_writes(self, node: ast.AST) -> _Writes:
        function = self.functions[node]
        return self._writes(_own_nodes(function.node.body), function.chain, function.owner)

    def class_body_writes(self, node: ast.ClassDef) -> _Writes:
        nodes = [item for item in _own_nodes(node.body) if not isinstance(item, _FUNCTION_DEFS)]
        return self._writes(nodes, (_Scope(node.body), *self.class_chains[node]), None)

    def _writes(self, nodes: Iterable[ast.AST], chain: tuple[_Scope, ...], owner: ast.ClassDef | None) -> _Writes:
        nodes = list(nodes)
        recorders = {
            target.id
            for node in nodes
            if isinstance(node, ast.Assign) and _refers_to_recorder(node.value)
            for target in node.targets
            if isinstance(target, ast.Name)
        }
        by_kind: dict[str, set[str]] = defaultdict(set)
        helpers: set[ast.AST] = set()
        for node in nodes:
            if not isinstance(node, ast.Call):
                continue
            kind = self._direct(node, chain, recorders)
            if kind is None:
                writers = [helper for helper in self._helpers(node.func, chain, owner) if self._writes_files(helper)]
                if writers:
                    kind = "fs"
                    helpers.update(writers)
            if kind is not None:
                by_kind[kind].add(f"{kind}_write:{ast.unparse(node.func)}")
        return _Writes(by_kind, frozenset(helpers))

    def _helpers(
        self, func: ast.AST, chain: tuple[_Scope, ...], owner: ast.ClassDef | None
    ) -> list[ast.FunctionDef | ast.AsyncFunctionDef]:
        """Resolve a bare call lexically and ``self.``/``cls.`` calls only against the owning class."""
        if isinstance(func, ast.Name):
            scope = _lookup(func.id, chain)
            return scope.functions.get(func.id, []) if scope is not None else []
        if (
            owner is not None
            and isinstance(func, ast.Attribute)
            and isinstance(func.value, ast.Name)
            and func.value.id in _SELF_NAMES
        ):
            return self.methods[owner].get(func.attr, [])
        return []

    def _writes_files(self, node: ast.AST) -> bool:
        """Whether a helper's own body directly performs an atomic filesystem write (one level only)."""
        if node not in self._helper_writes:
            helper = self.functions[node]
            self._helper_writes[node] = any(
                isinstance(item, ast.Call) and self._direct(item, helper.chain, set()) == "fs"
                for item in _own_nodes(helper.node.body)
            )
        return self._helper_writes[node]

    def _direct(self, call: ast.Call, chain: tuple[_Scope, ...], recorders: set[str]) -> str | None:
        """Classify one call as a durable DB/audit write (``db``) or atomic filesystem write (``fs``)."""
        func = call.func
        name = _reference_name(func)
        if (isinstance(func, ast.Name) and func.id in recorders) or _RECORDER.fullmatch(name):
            return "db"
        if isinstance(func, ast.Attribute):
            if name == "commit" and not call.args and not call.keywords:
                return "db"
            if (
                name in _EXECUTE_NAMES
                and call.args
                and any(_SQL_WRITE.match(_SQL_IGNORED.sub(" ", text)) for text in _sql_texts(call.args[0], chain))
            ):
                return "db"
        if _atomic_writer_name(name) or _os_function(func, chain) in _OS_FS_WRITERS:
            return "fs"
        if (
            isinstance(func, ast.Attribute)
            and name in _PATH_MOVES
            and _path_move_signature(call)
            and _reference_name(func.value) not in _NON_PATH_REPLACE_OWNERS
        ):
            return "fs"
        return None


def _bucket_label(node: ast.AST, enums: Mapping[str, Mapping[str, str]]) -> str | None:
    """Literal labels use the identifier grammar as-is; only ``Enum.MEMBER`` attributes are dot-qualified."""
    if isinstance(node, ast.Constant):
        return node.value if isinstance(node.value, str) and _BUCKET_LABEL.fullmatch(node.value) else None
    return _enum_member(node, enums) if isinstance(node, ast.Attribute) else None


def _tuple_buckets(
    node: ast.FunctionDef | ast.AsyncFunctionDef, enums: Mapping[str, Mapping[str, str]] | None = None
) -> set[str]:
    buckets = set()
    for item in _own_nodes(node.body):
        if isinstance(item, ast.Return) and isinstance(item.value, ast.Tuple) and len(item.value.elts) >= 2:
            label = _bucket_label(item.value.elts[0], enums or {})
            if label is not None:
                buckets.add(label)
    return buckets


class _SmellVisitor(ast.NodeVisitor):
    def __init__(self, path: str, tree: ast.Module) -> None:
        self.path = path
        self.smells: list[StateMachineSmell] = []
        self.scope: list[str] = []
        self.writes = _WriteIndex(tree)
        self.function_writes: dict[ast.AST, _Writes] = {}
        # Functions reported as self-contained crash boundaries, plus the helpers their writes pulled in.
        self.explained: set[ast.AST] = set()
        self.enum_names = {"Enum", "StrEnum"}
        self.literal_names = {"Literal"}
        for statement in tree.body:
            if isinstance(statement, ast.ImportFrom) and not statement.level:
                if statement.module == "enum":
                    self.enum_names.update(
                        alias.asname or alias.name for alias in statement.names if alias.name in {"Enum", "StrEnum"}
                    )
                elif statement.module in {"typing", "typing_extensions"}:
                    self.literal_names.update(
                        alias.asname or alias.name for alias in statement.names if alias.name == "Literal"
                    )
        # Enums declared anywhere in this module resolve ``Owner.MEMBER`` to its string value.
        self.enum_members: dict[str, dict[str, str]] = {}
        for node in ast.walk(tree):
            if isinstance(node, ast.ClassDef) and any(_reference_name(base) in self.enum_names for base in node.bases):
                self.enum_members[node.name] = {
                    target.id: statement.value.value
                    for statement in node.body
                    if isinstance(statement, (ast.Assign, ast.AnnAssign))
                    and isinstance(statement.value, ast.Constant)
                    and isinstance(statement.value.value, str)
                    for target in (statement.targets if isinstance(statement, ast.Assign) else (statement.target,))
                    if isinstance(target, ast.Name)
                }

    def _add(self, kind: SmellKind, symbol: str, line: int, values: Iterable[str]) -> None:
        self.smells.append(
            StateMachineSmell(
                path=self.path,
                line=line,
                smell_kind=kind,
                symbol=symbol,
                evidence=tuple(sorted(values)),
            )
        )

    def _vocabulary(self, symbol: str, line: int, values: set[str]) -> None:
        if len(values) >= 3:
            self._add("state_vocabulary", symbol, line, values)

    def _declaration(self, target: ast.AST, line: int, *nodes: ast.AST | None) -> None:
        if not isinstance(target, ast.Name) or not _VOCABULARY_NAME.search(target.id):
            return
        values = set().union(*(self._declared_values(node) for node in nodes))
        self._vocabulary(target.id, line, values)

    def _declared_values(self, node: ast.AST | None) -> set[str]:
        if isinstance(node, (ast.Tuple, ast.List, ast.Set)):
            return _string_members(node)
        if isinstance(node, ast.Subscript) and _reference_name(node.value) in self.literal_names:
            return _string_members(node.slice)
        if isinstance(node, ast.BinOp) and isinstance(node.op, ast.BitOr):
            return self._declared_values(node.left) | self._declared_values(node.right)
        if isinstance(node, ast.Call):
            name = _reference_name(node.func)
            if name in self.enum_names and len(node.args) >= 2:
                members = node.args[1]
                if isinstance(members, ast.Dict):
                    return set().union(*(_string_members(value) for value in members.values))
                if isinstance(members, (ast.Tuple, ast.List)):
                    return set().union(
                        *(
                            _string_members(member.elts[1])
                            if isinstance(member, (ast.Tuple, ast.List)) and len(member.elts) == 2
                            else _string_members(member)
                            for member in members.elts
                        )
                    )
            if name in {"frozenset", "set", "tuple", "list"} and len(node.args) == 1:
                return _string_members(node.args[0])
        return set()

    def visit_ClassDef(self, node: ast.ClassDef) -> None:
        if _VOCABULARY_NAME.search(node.name) and any(_reference_name(base) in self.enum_names for base in node.bases):
            values = set()
            for statement in node.body:
                if isinstance(statement, (ast.Assign, ast.AnnAssign)) and isinstance(statement.value, ast.Constant):
                    targets = statement.targets if isinstance(statement, ast.Assign) else (statement.target,)
                    if any(isinstance(target, ast.Name) and not target.id.startswith("_") for target in targets):
                        values.update(_string_members(statement.value))
            self._vocabulary(node.name, node.lineno, values)
        self.scope.append(node.name)
        self.generic_visit(node)
        symbol = ".".join(self.scope)
        self.scope.pop()
        self._class_crash_boundary(symbol, node)

    def _class_crash_boundary(self, symbol: str, node: ast.ClassDef) -> None:
        """Flag DB and filesystem writes split across members unless reported functions explain them all.

        Each member (function or the class body) keeps ownership of its writes: a member already
        reported as a self-contained boundary (or a helper it pulled in) is explained, but any other
        member whose writes pair with an opposite-kind write elsewhere in the class still crosses
        a method boundary, so a symbol-scoped registry entry for one method cannot hide it.
        """
        members = [
            (member in self.explained, self.function_writes[member].by_kind)
            for member in _own_nodes(node.body, include_nested_functions=True)
            if isinstance(member, _FUNCTION_DEFS)
        ]
        members.append((False, self.writes.class_body_writes(node).by_kind))
        crosses = any(
            not explained and writes.get(kind) and other.get(opposite)
            for index, (explained, writes) in enumerate(members)
            for kind, opposite in (("db", "fs"), ("fs", "db"))
            for other_index, (_, other) in enumerate(members)
            if other_index != index
        )
        if crosses:
            evidence = set().union(*(writes.get(kind, set()) for _, writes in members for kind in ("db", "fs")))
            self._add("crash_boundary_candidate", symbol, node.lineno, evidence)

    def visit_Assign(self, node: ast.Assign) -> None:
        for target in node.targets:
            self._declaration(target, node.lineno, node.value)
        self.generic_visit(node)

    def visit_AnnAssign(self, node: ast.AnnAssign) -> None:
        self._declaration(node.target, node.lineno, node.value, node.annotation)
        self.generic_visit(node)

    def visit_TypeAlias(self, node: ast.TypeAlias) -> None:
        self._declaration(node.name, node.lineno, node.value)
        self.generic_visit(node)

    def visit_FunctionDef(self, node: ast.FunctionDef | ast.AsyncFunctionDef) -> None:
        branches = _BranchVisitor(self.enum_members)
        for item in node.body:
            branches.visit(item)
        for target, values in branches.values.items():
            if len(values) >= 3:
                self._add("branching_state_logic", f"{node.name}.{target}", branches.lines[target], values)
        buckets = _tuple_buckets(node, self.enum_members)
        if len(buckets) >= _BUCKET_THRESHOLD:
            self._add("branching_state_logic", f"{node.name}.return[0]", node.lineno, buckets)
        self.scope.append(node.name)
        writes = self.function_writes[node] = self.writes.function_writes(node)
        if writes.by_kind.get("db") and writes.by_kind.get("fs"):
            self.explained.add(node)
            self.explained.update(writes.helpers)
            self._add(
                "crash_boundary_candidate",
                ".".join(self.scope),
                node.lineno,
                writes.by_kind["db"] | writes.by_kind["fs"],
            )
        self.generic_visit(node)
        self.scope.pop()

    visit_AsyncFunctionDef = visit_FunctionDef

    def _sql(self, text: str, line: int) -> None:
        columns = _sql_state_columns(text)
        if columns:
            self._add("sql_state_update", ", ".join(sorted(columns)), line, columns)

    def visit_Constant(self, node: ast.Constant) -> None:
        if isinstance(node.value, str):
            self._sql(node.value, node.lineno)

    def visit_JoinedStr(self, node: ast.JoinedStr) -> None:
        self._sql(
            "".join(
                item.value if isinstance(item, ast.Constant) and isinstance(item.value, str) else "?"
                for item in node.values
            ),
            node.lineno,
        )
        for item in node.values:
            if isinstance(item, ast.FormattedValue):
                self.visit(item)


def scan_python_source(source: str | bytes, path: str | Path) -> tuple[StateMachineSmell, ...]:
    """Return deterministic AST evidence without importing or executing the source."""
    path = str(path)
    tree = ast.parse(source, filename=path)
    visitor = _SmellVisitor(path, tree)
    visitor.visit(tree)
    return tuple(sorted(visitor.smells, key=lambda smell: (smell.line, smell.smell_kind, smell.symbol, smell.evidence)))


def _load_registry(root: Path, path: str | Path | None) -> tuple[Path, StateMachineRegistry]:
    if path is None:
        primary = root / DEFAULT_REGISTRY_PATH
        fallback = root / _FALLBACK_REGISTRY_PATH
        path = fallback if not primary.exists() and not primary.is_symlink() and fallback.exists() else primary
    registry_file = root / path
    # JSON is a YAML subset and keeps this contract usable with the protocol's
    # existing runtime dependencies.
    return registry_file, StateMachineRegistry.model_validate_json(registry_file.read_bytes())


def _relative_path(root: Path, path: str | Path) -> str:
    candidate = Path(path)
    relative = candidate.relative_to(root) if candidate.is_absolute() else candidate
    return _repo_relative_posix(relative.as_posix())


def _registry_paths_match(path: str, patterns: Iterable[str]) -> bool:
    parts = tuple(path.split("/"))
    return any(_matches(parts, pattern) for pattern in patterns)


def _matching_machines(path: str, machines: tuple[StateMachine, ...]) -> tuple[StateMachine, ...]:
    return tuple(machine for machine in machines if _registry_paths_match(path, machine.authority_paths))


_DEFECT_COUNTS = TypeAdapter(dict[_Nonblank, Annotated[int, Field(ge=0)]])


def _escalations(
    root: Path,
    machines: tuple[StateMachine, ...],
    registry: StateMachineRegistry,
    defect_counts: Mapping[str, int] | None,
) -> tuple[TlaEscalationRequired, ...]:
    if defect_counts is None:
        return ()
    if not isinstance(defect_counts, Mapping):
        msg = "defect counts must map machine IDs or paths to nonnegative integers"
        raise TypeError(msg)
    counts = _DEFECT_COUNTS.validate_python(dict(defect_counts), strict=True)
    machines_by_id = {machine.id: machine for machine in machines}
    findings = []
    for key, count in sorted(counts.items()):
        machine = machines_by_id.get(key)
        path = None if machine is not None else _relative_path(root, key)
        matched = (machine,) if machine is not None else _matching_machines(path or key, machines)
        for machine in matched:
            if machine.exempt_reason is None and machine.tla_spec is None and count >= machine.defect_cluster_threshold:
                findings.append(
                    TlaEscalationRequired(
                        machine_id=machine.id,
                        path=path,
                        defect_count=count,
                        defect_cluster_threshold=machine.defect_cluster_threshold,
                    )
                )
        # A path-keyed count is a file-level defect cluster. Symbol-scoped exemptions
        # only justify one vocabulary, so they cannot vouch for the rest of the file.
        file_covered = any(machine.symbols is None or machine.exempt_reason is None for machine in matched)
        if (
            path is not None
            and not file_covered
            and count >= _DEFAULT_THRESHOLD
            and not _registry_paths_match(path, registry.exempt_paths)
        ):
            findings.append(
                TlaEscalationRequired(
                    path=path,
                    defect_count=count,
                    defect_cluster_threshold=_DEFAULT_THRESHOLD,
                )
            )
    return tuple(findings)


def _audit_paths(
    root: Path,
    paths: set[str],
    registry: StateMachineRegistry,
    defect_counts: Mapping[str, int] | None,
) -> StateMachineAuditReport:
    machines = tuple(sorted(registry.machines, key=lambda machine: machine.id))
    affected: dict[str, set[str]] = defaultdict(set)
    by_spec: dict[str, list[StateMachine]] = defaultdict(list)
    for machine in machines:
        if machine.tla_spec is not None:
            by_spec[machine.tla_spec].append(machine)

    undeclared: list[UndeclaredStateMachine] = []
    scanned = []
    for path in sorted(paths):
        declared = _matching_machines(path, machines)
        for machine in (*declared, *by_spec.get(path, ())):
            affected[machine.id].add(path)
        whole_file = any(machine.symbols is None for machine in declared)
        if whole_file or not path.endswith(".py") or _registry_paths_match(path, registry.exempt_paths):
            continue
        source = root / path
        if not source.is_file():  # Deleted paths still participate in coverage above.
            continue
        source = source.resolve()
        if not source.is_relative_to(root):
            msg = f"Python path resolves outside the audit repository: {path}"
            raise ValueError(msg)
        try:
            smells = scan_python_source(source.read_bytes(), path)
        except SyntaxError as exc:
            msg = f"Cannot parse Python source at {path}:{exc.lineno}: {exc.msg}"
            raise ValueError(msg) from exc
        scanned.append(path)
        undeclared.extend(
            UndeclaredStateMachine(**smell.model_dump())
            for smell in smells
            if not any(machine.covers_symbol(smell.symbol) for machine in declared)
        )

    covered = []
    missing = []
    for machine in machines:
        if machine.id not in affected:
            continue
        covered.append(
            StateMachineCoverage(
                machine_id=machine.id,
                paths=tuple(sorted(affected[machine.id])),
                verification_tier=machine.verification_tier,
                tla_spec=machine.tla_spec,
                exempt_reason=machine.exempt_reason,
            )
        )
        if machine.tla_spec is not None:
            spec = root / machine.tla_spec
            if not spec.is_file() or not spec.resolve().is_relative_to(root):
                missing.append(MissingTlaSpec(machine_id=machine.id, path=machine.tla_spec))

    escalations = _escalations(root, machines, registry, defect_counts)
    findings: tuple[AuditFinding, ...] = (*undeclared, *missing, *escalations)
    return StateMachineAuditReport(
        status="fail" if findings else "pass",
        findings=findings,
        triggered_verifications=tuple(item for item in covered if item.exempt_reason is None),
        covered_machines=tuple(covered),
        undeclared_findings=tuple(undeclared),
        escalation_findings=escalations,
        scanned_files=tuple(scanned),
    )


def audit_changed_paths(
    repo_root: str | Path,
    changed_paths: Iterable[str | Path],
    registry_path: str | Path | None = None,
    defect_counts: Mapping[str, int] | None = None,
) -> StateMachineAuditReport:
    """Audit changed repository paths, including deleted authorities and TLA+ specs."""
    root = Path(repo_root).resolve()
    registry_file, registry = _load_registry(root, registry_path)
    paths = {_relative_path(root, path) for path in changed_paths}
    if registry_file.is_relative_to(root) and registry_file.relative_to(root).as_posix() in paths:
        paths.update(machine.tla_spec for machine in registry.machines if machine.tla_spec is not None)
    return _audit_paths(root, paths, registry, defect_counts)


def _authority_root(pattern: str) -> PurePosixPath:
    parts: list[str] = []
    for part in pattern.split("/"):
        if any(char in part for char in "*?["):
            return PurePosixPath(*parts)
        parts.append(part)
    return PurePosixPath(*parts[:-1])


def audit_release_paths(
    repo_root: str | Path,
    tracked_paths: Iterable[str | Path],
    *,
    roots: Iterable[str | Path] = (),
    registry_path: str | Path | None = None,
    defect_counts: Mapping[str, int] | None = None,
) -> StateMachineAuditReport:
    """Sweep tracked source under explicit roots or the registry's authority directories."""
    root = Path(repo_root).resolve()
    _, registry = _load_registry(root, registry_path)
    requested = tuple(roots)
    scope = {
        PurePosixPath(".") if Path(path) in (Path("."), root) else PurePosixPath(_relative_path(root, path))
        for path in requested
    } or {_authority_root(pattern) for machine in registry.machines for pattern in machine.authority_paths}

    def in_scope(path: str) -> bool:
        candidate = PurePosixPath(path)
        return not scope or any(candidate.is_relative_to(base) for base in scope)

    paths = {_relative_path(root, path) for path in tracked_paths}
    selected = {path for path in paths if in_scope(path)}
    selected.update(
        machine.tla_spec
        for machine in registry.machines
        if machine.tla_spec is not None and (not requested or in_scope(machine.tla_spec))
    )
    return _audit_paths(root, selected, registry, defect_counts)
