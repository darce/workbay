"""Find state-machine declarations, transitions, and verification gaps at diff boundaries."""

from __future__ import annotations

import ast
import re
from collections import defaultdict
from collections.abc import Iterable, Mapping
from pathlib import Path, PurePosixPath
from typing import Annotated, Literal, Self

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
SmellKind = Literal["state_vocabulary", "branching_state_logic", "sql_state_update"]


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


def _match_strings(pattern: ast.pattern) -> set[str]:
    if isinstance(pattern, ast.MatchValue):
        return _string_members(pattern.value)
    if isinstance(pattern, ast.MatchOr):
        return set().union(*(_match_strings(item) for item in pattern.patterns))
    if isinstance(pattern, ast.MatchAs) and pattern.pattern is not None:
        return _match_strings(pattern.pattern)
    return set()


class _BranchVisitor(ast.NodeVisitor):
    """Collect literal values for each state target in one function's branches."""

    def __init__(self) -> None:
        self.depth = 0
        self.values: dict[str, set[str]] = defaultdict(set)
        self.lines: dict[str, int] = {}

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
            self._record(node.subject, _match_strings(case.pattern), case.pattern.lineno)
        self.generic_visit(node)
        self.depth -= 1

    def visit_Compare(self, node: ast.Compare) -> None:
        if self.depth:
            operands = (node.left, *node.comparators)
            for left, op, right in zip(operands[:-1], node.ops, operands[1:], strict=True):
                if isinstance(op, (ast.In, ast.NotIn)):
                    if isinstance(right, (ast.List, ast.Set, ast.Tuple)):
                        self._record(left, _string_members(right), node.lineno)
                else:
                    for target, value in ((left, right), (right, left)):
                        if isinstance(value, ast.Constant):
                            self._record(target, _string_members(value), node.lineno)
        self.generic_visit(node)

    def visit_Assign(self, node: ast.Assign) -> None:
        if self.depth and isinstance(node.value, ast.Constant):
            for target in node.targets:
                self._record(target, _string_members(node.value), node.lineno)
        self.generic_visit(node)

    def visit_AnnAssign(self, node: ast.AnnAssign) -> None:
        if self.depth and isinstance(node.value, ast.Constant):
            self._record(node.target, _string_members(node.value), node.lineno)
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


class _SmellVisitor(ast.NodeVisitor):
    def __init__(self, path: str, tree: ast.Module) -> None:
        self.path = path
        self.smells: list[StateMachineSmell] = []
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
        self.generic_visit(node)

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
        branches = _BranchVisitor()
        for item in node.body:
            branches.visit(item)
        for target, values in branches.values.items():
            if len(values) >= 3:
                self._add("branching_state_logic", f"{node.name}.{target}", branches.lines[target], values)
        self.generic_visit(node)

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
        if (
            path is not None
            and not matched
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
        if declared or not path.endswith(".py") or _registry_paths_match(path, registry.exempt_paths):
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
        undeclared.extend(UndeclaredStateMachine(**smell.model_dump()) for smell in smells)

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
