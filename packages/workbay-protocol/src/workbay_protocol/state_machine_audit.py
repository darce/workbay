"""Find state-machine declarations, transitions, and verification gaps at diff boundaries."""

from __future__ import annotations

import ast
import re
from collections import defaultdict
from collections.abc import Iterable, Iterator, Mapping, Sequence
from hashlib import sha256
from pathlib import Path, PurePosixPath
from stat import S_ISREG
from string import Formatter
from typing import Annotated, Any, Literal, NamedTuple, Self, TypeGuard

from pydantic import AfterValidator, BaseModel, ConfigDict, Field, TypeAdapter, model_validator

from .state_machine_adapters.base import (
    LanguageAdapter,
    adapter_for_extension,
    classify_unadapted_path,
    iter_directory_sources,
    resolve_source_path,
)
from .validation_contract import _matches, _Nonblank, _repo_relative_posix, _RepoRelative

DEFAULT_REGISTRY_PATH = Path("config/state-machines/state_machine_registry.yaml")
_FALLBACK_REGISTRY_PATH = Path(".workbay/state_machine_registry.yaml")
_DEFAULT_THRESHOLD = 2
_REGISTER_REMEDIATION = "Register in state_machine_registry.yaml or add explicit exemption with rationale"
_VOCABULARY_NAME = re.compile(
    r"(?:^|_|(?<=[a-z0-9])(?=[A-Z])|(?<=[A-Z])(?=[A-Z][a-z]))"
    r"(?i:states?|statuses|status|phases?|stages?|modes?|lifecycle|verdicts?|dispositions?)"
    r"(?=$|_|[A-Z][a-z]|(?<=[a-z])(?=[A-Z]))"
)
_NON_STATE_SUFFIXES = frozenset(
    {"cmd", "keys", "fields", "separators", "flags", "patterns", "categories", "argv", "opts", "slug", "words", "files", "kinds"}
)
_BRANCH_FIELD_NAMES = frozenset({"status", "phase", "state", "stage", "lifecycle_state"})

MachineKind = Literal["explicit_table", "crash_boundary", "exempt"]
VerificationTier = Literal["statechart_check", "tla_check", "property", "unit_only", "exempt"]
SmellKind = Literal["state_vocabulary", "branching_state_logic", "sql_state_update", "crash_boundary_candidate"]
AuditOutcome = Literal["pass", "fail", "incomplete_coverage"]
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


class PathDisposition(_StrictModel):
    path: _ReportText
    reason: _ReportText
    adapter_id: str | None = None
    detail: _ReportText | None = None


class AdapterCoverage(_StrictModel):
    adapter_id: str
    extensions: tuple[str, ...]
    analyzed_count: int = Field(ge=0)
    failed_count: int = Field(ge=0)


class LegacyStateMachineAuditReportV1(_StrictModel):
    """The original wire format accepted by strict v1 readers."""

    status: Literal["pass", "fail"]
    findings: tuple[AuditFinding, ...]
    triggered_verifications: tuple[StateMachineCoverage, ...]
    covered_machines: tuple[StateMachineCoverage, ...]
    undeclared_findings: tuple[UndeclaredStateMachine, ...]
    escalation_findings: tuple[TlaEscalationRequired, ...]
    scanned_files: tuple[_ReportText, ...]


_REPORT_SCHEMA_V2 = "workbay/state-machine-audit-report@2"
_COVERAGE_PATH_FIELDS = ("eligible_paths", "analyzed_paths", "scanned_files")
_V2_CORE_COVERAGE_FIELDS = frozenset(
    {
        *_COVERAGE_PATH_FIELDS,
        "coverage_complete",
        "unsupported_paths",
        "failed_paths",
        "exempt_paths",
        "declaration_only_paths",
        "deleted_paths",
        "adapter_coverage",
    }
)
_V2_KEYS = (_V2_CORE_COVERAGE_FIELDS - {"scanned_files"}) | {"registry_path", "registry_digest_sha256"}


class StateMachineAuditReport(_StrictModel):
    """The v2 audit report, with coverage hydration for legacy payloads."""

    report_schema: Literal["workbay/state-machine-audit-report@2"] = _REPORT_SCHEMA_V2
    status: AuditOutcome
    findings: tuple[AuditFinding, ...]
    triggered_verifications: tuple[StateMachineCoverage, ...]
    covered_machines: tuple[StateMachineCoverage, ...]
    undeclared_findings: tuple[UndeclaredStateMachine, ...]
    escalation_findings: tuple[TlaEscalationRequired, ...]
    scanned_files: tuple[_ReportText, ...]
    coverage_complete: bool = True
    eligible_paths: tuple[_ReportText, ...] = ()
    analyzed_paths: tuple[_ReportText, ...] = ()
    unsupported_paths: tuple[PathDisposition, ...] = ()
    exempt_paths: tuple[PathDisposition, ...] = ()
    declaration_only_paths: tuple[PathDisposition, ...] = ()
    deleted_paths: tuple[_ReportText, ...] = ()
    failed_paths: tuple[PathDisposition, ...] = ()
    adapter_coverage: tuple[AdapterCoverage, ...] = ()
    registry_path: _ReportText | None = None
    registry_digest_sha256: _ReportText | None = None

    @model_validator(mode="after")
    def _hydrate_legacy_coverage(self) -> Self:
        supplied = self.model_fields_set
        if not self.scanned_files or "report_schema" in supplied or not _V2_KEYS.isdisjoint(supplied):
            return self
        # V1 recorded the scanned paths but did not identify the adapter.
        coverage = AdapterCoverage(
            adapter_id="legacy_v1", extensions=(), analyzed_count=len(self.scanned_files), failed_count=0
        )
        object.__setattr__(self, "eligible_paths", self.scanned_files)
        object.__setattr__(self, "analyzed_paths", self.scanned_files)
        object.__setattr__(self, "coverage_complete", True)
        object.__setattr__(self, "adapter_coverage", (coverage,))
        return self

    def to_legacy_v1(self) -> LegacyStateMachineAuditReportV1:
        """Project a complete audit onto the original seven-field report."""
        if self.status not in {"pass", "fail"} or state_machine_audit_coverage_is_complete(self) is not True:
            msg = "Cannot project incomplete or inconsistent state-machine audit report into legacy v1 schema"
            raise ValueError(msg)
        return LegacyStateMachineAuditReportV1(
            status=self.status,
            findings=self.findings,
            triggered_verifications=self.triggered_verifications,
            covered_machines=self.covered_machines,
            undeclared_findings=self.undeclared_findings,
            escalation_findings=self.escalation_findings,
            scanned_files=self.scanned_files,
        )

    def to_legacy_v1_dict(self) -> dict[str, Any]:
        """Return a JSON-compatible dictionary for strict v1 readers."""
        return self.to_legacy_v1().model_dump(mode="json")

    def to_legacy_v1_json(self) -> str:
        """Serialize a complete audit as v1 JSON."""
        return self.to_legacy_v1().model_dump_json()


def _is_path_list(paths: object) -> TypeGuard[list[str]]:
    return isinstance(paths, list) and all(isinstance(path, str) for path in paths)


def state_machine_audit_coverage_is_complete(
    report: Mapping[str, Any] | StateMachineAuditReport,
    *,
    changed_paths: Sequence[str] | None = None,
) -> bool | None:
    """Check coverage evidence independently of findings and verdict.

    Return False for incomplete or contradictory evidence and None for malformed reports.
    """
    if isinstance(report, StateMachineAuditReport):
        report = report.model_dump(mode="json")
    if not isinstance(report, Mapping):
        return None
    if "report_schema" in report:
        if report["report_schema"] != _REPORT_SCHEMA_V2 or not _V2_CORE_COVERAGE_FIELDS.issubset(report):
            return None
    elif _V2_KEYS.isdisjoint(report):
        return True if _is_path_list(report.get("scanned_files", [])) else None

    complete = report.get("coverage_complete", True)
    if not isinstance(complete, bool):
        return None
    if not complete:
        return False
    for field in ("unsupported_paths", "failed_paths"):
        paths = report.get(field, [])
        if not isinstance(paths, list):
            return None
        if paths:
            return False

    path_sets: dict[str, set[str]] = {}
    for field in _COVERAGE_PATH_FIELDS:
        if field not in report:
            continue
        paths = report[field]
        if not _is_path_list(paths):
            return None
        unique = set(paths)
        if len(unique) != len(paths):
            return False
        path_sets[field] = unique

    # Unversioned reports can supply scanned_files as their analysis evidence.
    analyzed = path_sets.get("analyzed_paths", path_sets.get("scanned_files", set()))
    if any(paths != analyzed for paths in path_sets.values()):
        return False

    adapters = report.get("adapter_coverage", [])
    if not isinstance(adapters, list):
        return None
    analyzed_total = 0
    for adapter in adapters:
        if not isinstance(adapter, Mapping):
            return None
        analyzed_count = adapter.get("analyzed_count")
        failed_count = adapter.get("failed_count")
        if any(
            isinstance(count, bool) or not isinstance(count, int) or count < 0
            for count in (analyzed_count, failed_count)
        ):
            return None
        if failed_count:
            return False
        analyzed_total += analyzed_count
    if analyzed_total and len(path_sets) != len(_COVERAGE_PATH_FIELDS):
        return False
    if "adapter_coverage" in report and analyzed_total != len(analyzed):
        return False

    deleted_paths = report.get("deleted_paths", [])
    if not _is_path_list(deleted_paths):
        return None
    clean_paths = set(deleted_paths)
    clean_paths.update(path_sets.get("analyzed_paths", ()))
    for field in ("declaration_only_paths", "exempt_paths"):
        dispositions = report.get(field, [])
        if not isinstance(dispositions, list):
            return None
        for item in dispositions:
            if not isinstance(item, Mapping) or not isinstance(item.get("path"), str):
                return None
            clean_paths.add(item["path"])

    if changed_paths is None:
        return True
    if not isinstance(changed_paths, Sequence) or isinstance(changed_paths, (str, bytes, bytearray)) or any(
        not isinstance(path, str) for path in changed_paths
    ):
        return None
    return all(_json_text(PurePosixPath(path.replace("\\", "/")).as_posix()) in clean_paths for path in changed_paths)


def state_machine_audit_is_clean_report(
    report: Mapping[str, Any] | StateMachineAuditReport,
    *,
    changed_paths: Sequence[str] | None = None,
) -> bool | None:
    """Read a clean verdict only from a passing report with complete coverage."""
    if isinstance(report, StateMachineAuditReport):
        report = report.model_dump(mode="json")
    if not isinstance(report, Mapping):
        return None
    status = report.get("status")
    if not isinstance(status, str):
        return None
    verdict = {"pass": True, "fail": False, "incomplete_coverage": False}.get(status)
    if verdict is not True:
        return verdict
    findings = report.get("findings")
    if not isinstance(findings, list):
        return None
    if findings:
        return False
    return state_machine_audit_coverage_is_complete(report, changed_paths=changed_paths)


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


_DYNAMIC_PLACEHOLDER = "\x00"  # SQLite SQL cannot contain NUL.
_ASCII_DIGITS = "0123456789"
_SQL_WHITESPACE = " \t\n\f\r"
_SQL_HEX_DIGITS = _ASCII_DIGITS + "abcdefABCDEF"
_SQL_IDENTIFIER_KINDS = frozenset({"word", "quoted_ident", "string"})
_SQL_CONFLICT_ACTIONS = frozenset({"ABORT", "FAIL", "IGNORE", "REPLACE", "ROLLBACK"})
_SQL_SET_BOUNDARIES = frozenset({";", "WHERE", "RETURNING", "ORDER", "LIMIT", "ON"})
_SQL_TRIGGER_COMMANDS = frozenset({"UPDATE", "INSERT", "REPLACE", "DELETE", "SELECT", "WITH"})
_SqlTokenKind = Literal["word", "quoted_ident", "string", "blob", "param", "dynamic", "number", "punct"]


class _SqlToken(NamedTuple):
    kind: _SqlTokenKind
    value: str


def _sql_id_start(ch: str) -> bool:
    return ch == "_" or "a" <= ch <= "z" or "A" <= ch <= "Z" or ord(ch) >= 0x80


def _sql_id_char(ch: str) -> bool:
    return ch in _ASCII_DIGITS or ch == "$" or _sql_id_start(ch)


def _consume_chars(text: str, index: int, chars: str) -> int:
    while index < len(text) and text[index] in chars:
        index += 1
    return index


def _sql_number_end(text: str, index: int) -> int:
    if text.startswith(("0x", "0X"), index) and index + 2 < len(text) and text[index + 2] in _SQL_HEX_DIGITS:
        index = _consume_chars(text, index + 2, _SQL_HEX_DIGITS + "_")
    else:
        digits = _ASCII_DIGITS + "_"
        index = _consume_chars(text, index, digits)
        if text.startswith(".", index):
            index = _consume_chars(text, index + 1, digits)
        if text.startswith(("e", "E"), index):
            exponent = index + 1
            if text.startswith(("+", "-"), exponent):
                exponent += 1
            if exponent < len(text) and text[exponent] in _ASCII_DIGITS:
                index = _consume_chars(text, exponent, digits)
    # SQLite rejects identifier characters directly after a number as part of that token.
    while index < len(text) and _sql_id_char(text[index]):
        index += 1
    return index


def _sql_parameter_end(text: str, index: int) -> int:
    has_name = False
    while index < len(text):
        if _sql_id_char(text[index]):
            has_name = True
            index += 1
        elif text.startswith("::", index):
            index += 2
        else:
            break
    if has_name and text.startswith("(", index):
        # SQLite accepts a Tcl-style suffix up to the first closing parenthesis.
        index += 1
        while index < len(text) and text[index] not in _SQL_WHITESPACE + "\v)":
            index += 1
        if text.startswith(")", index):
            index += 1
    return index


def _sql_quote_end(text: str, index: int, quote: str) -> int:
    delimiter = "]" if quote == "[" else quote
    while (closing := text.find(delimiter, index)) != -1:
        index = closing + 1
        if quote == "[" or not text.startswith(delimiter, index):
            return index
        index += 1
    return len(text)


def _tokenize_sql(text: str) -> Iterator[_SqlToken]:
    """Split SQLite text into tokens, with NUL marking Python substitutions."""
    index = 0
    length = len(text)
    while index < length:
        start = index
        ch = text[index]
        index += 1
        kind: _SqlTokenKind
        if ch in _SQL_WHITESPACE:
            continue
        if text.startswith("--", start):
            end = text.find("\n", index + 1)
            index = length if end == -1 else end + 1
            continue
        if text.startswith("/*", start):
            end = text.find("*/", index + 1)
            index = length if end == -1 else end + 2
            continue
        if ch in "xX" and text.startswith("'", index):
            end = text.find("'", index + 1)
            index = length if end == -1 else end + 1
            kind = "blob"
        elif ch in "\"'`[":
            index = _sql_quote_end(text, index, ch)
            kind = "string" if ch == "'" else "quoted_ident"
        elif ch == "?":
            index = _consume_chars(text, index, _ASCII_DIGITS)
            kind = "param"
        elif ch in ":@$":
            end = _sql_parameter_end(text, index)
            kind = "param" if end > index else "punct"
            index = end
        elif ch in _ASCII_DIGITS or (ch == "." and index < length and text[index] in _ASCII_DIGITS):
            index = _sql_number_end(text, start)
            kind = "number"
        elif _sql_id_start(ch) or ch == _DYNAMIC_PLACEHOLDER:
            while index < length and (_sql_id_char(text[index]) or text[index] == _DYNAMIC_PLACEHOLDER):
                index += 1
            kind = "dynamic" if _DYNAMIC_PLACEHOLDER in text[start:index] else "word"
        else:
            kind = "punct"
        yield _SqlToken(kind, text[start:index])


def _sql_syntax(tokens: list[_SqlToken], index: int) -> str:
    """Return punctuation or a potential SQLite keyword for parser lookahead."""
    if 0 <= index < len(tokens):
        token = tokens[index]
        if token.kind == "punct":
            return token.value
        if token.kind == "word" and token.value.isascii():
            return token.value.upper()
    return ""


def _sql_is_identifier(tokens: list[_SqlToken], index: int, *, allow_dynamic: bool = False) -> bool:
    if index >= len(tokens):
        return False
    kind = tokens[index].kind
    return kind in _SQL_IDENTIFIER_KINDS or (allow_dynamic and kind == "dynamic")


def _sql_identifier(token: _SqlToken) -> str:
    value = token.value
    if token.kind in {"quoted_ident", "string"}:
        quote = value[0]
        value = value[1:-1] if quote == "[" else value[1:-1].replace(quote * 2, quote)
    return value.lower()


def _parse_table_target(tokens: list[_SqlToken], index: int) -> tuple[str | None, int]:
    if not _sql_is_identifier(tokens, index, allow_dynamic=True):
        return None, index
    table = tokens[index]
    index += 1
    dynamic = _DYNAMIC_PLACEHOLDER in table.value
    if _sql_syntax(tokens, index) == ".":
        index += 1
        if not _sql_is_identifier(tokens, index, allow_dynamic=True):
            return None, index
        table = tokens[index]
        index += 1
        if _sql_syntax(tokens, index) == ".":
            return None, index
    if dynamic or _DYNAMIC_PLACEHOLDER in table.value:
        return None, index
    return _sql_identifier(table), index


def _skip_conflict_action(tokens: list[_SqlToken], index: int) -> int:
    if _sql_syntax(tokens, index) == "OR" and _sql_syntax(tokens, index + 1) in _SQL_CONFLICT_ACTIONS:
        return index + 2
    return index


def _parse_update_target(tokens: list[_SqlToken], index: int) -> tuple[str | None, int]:
    owner, index = _parse_table_target(tokens, _skip_conflict_action(tokens, index))
    syntax = _sql_syntax(tokens, index)
    if syntax == "AS":
        if not _sql_is_identifier(tokens, index + 1, allow_dynamic=True):
            return owner, index
        index += 2
    elif syntax not in {"SET", "INDEXED", "NOT"} and _sql_is_identifier(tokens, index, allow_dynamic=True):
        index += 1

    syntax = _sql_syntax(tokens, index)
    if (
        syntax == "INDEXED"
        and _sql_syntax(tokens, index + 1) == "BY"
        and _sql_is_identifier(tokens, index + 2, allow_dynamic=True)
    ):
        index += 3
    elif syntax == "NOT" and _sql_syntax(tokens, index + 1) == "INDEXED":
        index += 2
    return owner, index


def _parse_set_assignment(tokens: list[_SqlToken], start: int) -> tuple[list[_SqlToken], int]:
    """Read the scalar or tuple LHS and advance past its equals sign."""
    is_tuple = _sql_syntax(tokens, start) == "("
    index = start + 1 if is_tuple else start
    names = []
    while _sql_is_identifier(tokens, index):
        names.append(tokens[index])
        index += 1
        if not is_tuple or _sql_syntax(tokens, index) != ",":
            break
        index += 1
    else:
        return [], start
    if is_tuple:
        if _sql_syntax(tokens, index) != ")":
            return [], start
        index += 1
    return (names, index + 1) if _sql_syntax(tokens, index) == "=" else ([], start)


def _sql_distinct_from(tokens: list[_SqlToken], index: int) -> bool:
    return _sql_syntax(tokens, index - 1) == "DISTINCT" and (
        _sql_syntax(tokens, index - 2) == "IS"
        or (_sql_syntax(tokens, index - 2) == "NOT" and _sql_syntax(tokens, index - 3) == "IS")
    )


def _parse_set_columns(tokens: list[_SqlToken], index: int) -> tuple[set[str], int]:
    columns: set[str] = set()
    depth = case_depth = 0
    assignment_start = True
    while index < len(tokens):
        if assignment_start:
            names, index = _parse_set_assignment(tokens, index)
            columns.update(name for token in names if (name := _sql_identifier(token)) in {"status", "phase"})
            assignment_start = False

        syntax = _sql_syntax(tokens, index)
        if syntax == "(":
            depth += 1
        elif syntax == ")":
            depth = max(0, depth - 1)
        elif syntax == "CASE":
            case_depth += 1
        elif syntax == "END" and case_depth:
            case_depth -= 1
        elif depth == case_depth == 0:
            if syntax == ",":
                assignment_start = True
            elif (
                syntax in _SQL_SET_BOUNDARIES
                or (syntax == "FROM" and not _sql_distinct_from(tokens, index))
                # END can also be an unquoted column in an expression.
                or (syntax == "END" and (index + 1 == len(tokens) or _sql_syntax(tokens, index + 1) == ";"))
            ):
                break
        index += 1
    return columns, index


def _sql_state_updates(text: str, scope: str) -> Iterator[tuple[str, set[str]]]:
    if "set" not in text.lower():
        return

    tokens = list(_tokenize_sql(text))
    index = statement_start = depth = case_depth = 0
    insert_owner = None
    trigger_header = in_trigger = False
    while index < len(tokens):
        start = index
        syntax = _sql_syntax(tokens, index)
        index += 1
        if syntax == "(":
            depth += 1
        elif syntax == ")":
            depth = max(0, depth - 1)
        elif syntax == "CASE":
            case_depth += 1
        elif syntax == "END" and case_depth:
            case_depth -= 1
        elif depth or case_depth:
            continue
        elif syntax == ";" or (in_trigger and syntax == "END" and start == statement_start):
            if syntax == "END":
                in_trigger = False
            trigger_header = False
            statement_start = index
            insert_owner = None
        elif trigger_header:
            if syntax == "BEGIN" and _sql_syntax(tokens, index) in _SQL_TRIGGER_COMMANDS:
                trigger_header = False
                in_trigger = True
                statement_start = index
                insert_owner = None
        elif syntax == "CREATE":
            kind = index + 1 if _sql_syntax(tokens, index) in {"TEMP", "TEMPORARY"} else index
            trigger_header = _sql_syntax(tokens, kind) == "TRIGGER"
        elif syntax in {"INSERT", "REPLACE"}:
            into = _skip_conflict_action(tokens, index) if syntax == "INSERT" else index
            if _sql_syntax(tokens, into) == "INTO":
                insert_owner, index = _parse_table_target(tokens, into + 1)
        else:
            if syntax == "UPDATE" and _sql_syntax(tokens, start - 1) != "DO":
                owner, set_index = _parse_update_target(tokens, index)
                if _sql_syntax(tokens, set_index) != "SET":
                    continue
                index = set_index + 1
            elif syntax == "DO" and _sql_syntax(tokens, index) == "UPDATE" and _sql_syntax(tokens, index + 1) == "SET":
                owner = insert_owner
                index += 2
            elif syntax == "SET" and start == statement_start:
                owner = ""
            else:
                continue

            columns, index = _parse_set_columns(tokens, index)
            if columns:
                yield scope if owner is None else owner, columns


_NESTED_SCOPES = (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef, ast.Lambda)
_FUNCTION_DEFS = (ast.FunctionDef, ast.AsyncFunctionDef)
# Durable DB/audit writes: decision recorders (and the ``*_fn`` injection seams
# that stand in for them), ``conn.commit()``, and mutating ``execute`` SQL.
_RECORDER = re.compile(r"_*(?:\w+_)?record_(?:repo_governance_)?decision(?:_fn)?")
# Keep the crash-boundary write classifier's SQL preprocessing independent of the SET walker.
_SQL_WRITE_IGNORED = re.compile(r"--[^\r\n]*|/\*.*?\*/|'(?:''|[^'])*'", re.DOTALL)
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
            item.value if isinstance(item, ast.Constant) and isinstance(item.value, str) else _DYNAMIC_PLACEHOLDER
            for item in node.values
        )
    return None


def _format_template(raw: str) -> str:
    try:
        return "".join(
            literal + (_DYNAMIC_PLACEHOLDER if field is not None else "")
            for literal, field, _, _ in Formatter().parse(raw)
        )
    except ValueError:
        # Preserve any literal SQL evidence if Python cannot parse the format.
        return raw


def _percent_field_end(raw: str, index: int) -> int | None:
    """Read a Python % conversion's mapping key, flags, width, precision and type."""
    if raw.startswith("(", index):
        depth = 1
        index += 1
        while index < len(raw) and depth:
            if raw[index] == "(":
                depth += 1
            elif raw[index] == ")":
                depth -= 1
            index += 1
        if depth:
            return None

    index = _consume_chars(raw, index, "#0- +")
    index = index + 1 if raw.startswith("*", index) else _consume_chars(raw, index, _ASCII_DIGITS)
    if raw.startswith(".", index):
        index += 1
        index = index + 1 if raw.startswith("*", index) else _consume_chars(raw, index, _ASCII_DIGITS)
    if index < len(raw) and raw[index] in "hlL":
        index += 1
    if index < len(raw) and raw[index] in "diouxXeEfFgGcrsa":
        return index + 1
    return None


def _percent_template(raw: str) -> str:
    parts = []
    index = 0
    while (start := raw.find("%", index)) != -1:
        parts.append(raw[index:start])
        if raw.startswith("%%", start):
            parts.append("%")
            index = start + 2
        elif (end := _percent_field_end(raw, start + 1)) is not None:
            parts.append(_DYNAMIC_PLACEHOLDER)
            index = end
        else:
            return raw
    parts.append(raw[index:])
    return "".join(parts)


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
                and any(_SQL_WRITE.match(_SQL_WRITE_IGNORED.sub(" ", text)) for text in _sql_texts(call.args[0], chain))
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
        value = nodes[0] if nodes else None
        plain_collection = isinstance(value, (ast.Tuple, ast.List, ast.Set)) or (
            isinstance(value, ast.Call) and _reference_name(value.func) in {"frozenset", "set", "tuple", "list"}
        )
        if (
            plain_collection
            and (
                target.id.lower().rsplit("_", 1)[-1] in _NON_STATE_SUFFIXES
                or target.id.lower().endswith("_target_names")
            )
            # The registry's symbol-scoped exemption validates this legacy vocabulary.
            and target.id != "_LEGACY_STAGE_FIELDS"
            and not any(self._declared_values(node) for node in nodes[1:])
        ):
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
        for owner, columns in _sql_state_updates(text, ".".join(self.scope)):
            column_spec = ", ".join(sorted(columns))
            symbol = f"{owner}.{column_spec}" if owner else column_spec
            self._add("sql_state_update", symbol, line, columns)

    def visit_Constant(self, node: ast.Constant) -> None:
        if isinstance(node.value, str):
            self._sql(node.value, node.lineno)

    def visit_JoinedStr(self, node: ast.JoinedStr) -> None:
        if text := _sql_text(node):
            self._sql(text, node.lineno)
        for item in node.values:
            if isinstance(item, ast.FormattedValue):
                self.visit(item)

    def visit_Call(self, node: ast.Call) -> None:
        func = node.func
        if (
            isinstance(func, ast.Attribute)
            and func.attr in {"format", "format_map"}
            and isinstance(func.value, ast.Constant)
            and isinstance(func.value.value, str)
        ):
            self._sql(_format_template(func.value.value), node.lineno)
            for item in (*node.args, *node.keywords):
                self.visit(item)
        else:
            self.generic_visit(node)

    def visit_BinOp(self, node: ast.BinOp) -> None:
        if isinstance(node.op, ast.Mod) and isinstance(node.left, ast.Constant) and isinstance(node.left.value, str):
            self._sql(_percent_template(node.left.value), node.lineno)
            self.visit(node.right)
        else:
            self.generic_visit(node)


def scan_python_source(source: str | bytes, path: str | Path) -> tuple[StateMachineSmell, ...]:
    """Return deterministic AST evidence without importing or executing the source."""
    path = str(path)
    tree = ast.parse(source, filename=path)
    visitor = _SmellVisitor(path, tree)
    visitor.visit(tree)
    return tuple(sorted(visitor.smells, key=lambda smell: (smell.line, smell.smell_kind, smell.symbol, smell.evidence)))


def _load_registry(root: Path, path: str | Path | None) -> tuple[Path, StateMachineRegistry, str]:
    if path is None:
        primary = root / DEFAULT_REGISTRY_PATH
        fallback = root / _FALLBACK_REGISTRY_PATH
        if primary.exists() and fallback.exists():
            msg = f"Both default state-machine registries exist: {DEFAULT_REGISTRY_PATH} and {_FALLBACK_REGISTRY_PATH}"
            raise ValueError(msg)
        path = fallback if not primary.exists() and not primary.is_symlink() and fallback.exists() else primary
    registry_file = root / path
    if ".." in registry_file.parts:
        registry_file = registry_file.resolve()
    # JSON is a YAML subset and keeps this contract usable with the protocol's
    # existing runtime dependencies.
    contents = registry_file.read_bytes()
    return registry_file, StateMachineRegistry.model_validate_json(contents), sha256(contents).hexdigest()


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
    *,
    adapters: Sequence[LanguageAdapter] | None,
    registry_file: Path,
    registry_digest: str,
) -> StateMachineAuditReport:
    machines = tuple(sorted(registry.machines, key=lambda machine: machine.id))
    affected: dict[str, set[str]] = defaultdict(set)
    by_spec: dict[str, list[StateMachine]] = defaultdict(list)
    for machine in machines:
        if machine.tla_spec is not None:
            by_spec[machine.tla_spec].append(machine)

    sources: dict[str, Path] = {}
    exempt: list[PathDisposition] = []
    for path in sorted(paths):
        source = resolve_source_path(root, path)
        if source.is_dir():
            entries = dict(iter_directory_sources(root, path, source))
            if not entries:
                exempt.append(PathDisposition(path=path, reason="empty_directory"))
            sources.update(entries)
        else:
            sources[path] = source

    batches: dict[str, tuple[LanguageAdapter, list[str]]] = {}
    symbol_declarations: dict[str, tuple[StateMachine, ...]] = {}
    eligible: list[str] = []
    deleted: list[str] = []
    unsupported: list[PathDisposition] = []
    failed: dict[str, PathDisposition] = {}
    declaration_only: list[PathDisposition] = []
    for path in sorted(paths | sources.keys()):
        declared = _matching_machines(path, machines)
        for machine in (*declared, *by_spec.get(path, ())):
            affected[machine.id].add(path)

        source = sources.get(path)
        if source is None:
            continue
        try:
            mode = source.stat().st_mode
        except (FileNotFoundError, NotADirectoryError):
            deleted.append(path)
            continue
        if not S_ISREG(mode):
            failed[path] = PathDisposition(
                path=path, reason="unsupported_file_type", detail="Path does not resolve to a regular file"
            )
            continue
        if any(machine.symbols is None for machine in declared):
            declaration_only.append(PathDisposition(path=path, reason="whole_file_declared"))
            continue
        if _registry_paths_match(path, registry.exempt_paths):
            exempt.append(PathDisposition(path=path, reason="registry_exempt"))
            continue

        candidate = PurePosixPath(path)
        extension = candidate.suffix.lower()
        hook_test = extension == ".py" and candidate.parent.as_posix() in {
            "scripts/hooks",
            "packages/workbay-system/workbay_system/payload/scripts/hooks",
        } and candidate.name.startswith("test_")
        if hook_test:
            exempt.append(PathDisposition(path=path, reason="hook_test_exempt"))
            continue

        adapter = adapter_for_extension(extension, adapters)
        if adapter is not None:
            eligible.append(path)
            symbol_declarations[path] = declared
            batches.setdefault(adapter.adapter_id, (adapter, []))[1].append(path)
            continue

        classification, reason, detail = classify_unadapted_path(source, path)
        disposition = PathDisposition(path=path, reason=reason, detail=detail)
        if classification == "exempt":
            exempt.append(disposition)
        else:
            eligible.append(path)
            unsupported.append(disposition)

    smells_by_path: dict[str, tuple[StateMachineSmell, ...]] = {}
    adapter_coverage = []
    for adapter_id, (adapter, batch) in sorted(batches.items()):
        scan = adapter.scan_paths(root, batch)
        analyzed = set(scan.analyzed_paths)
        failures = {item.path: item for item in scan.failed_paths}
        analyzed_count = 0
        for path in batch:
            if (failure := failures.get(path)) is not None:
                failed[path] = PathDisposition(path=path, reason=failure.reason, adapter_id=adapter_id, detail=failure.detail)
            elif path in analyzed:
                analyzed_count += 1
                smells_by_path[path] = scan.smells_by_path.get(path, ())
            else:
                failed[path] = PathDisposition(
                    path=path, reason="adapter_omitted_path", adapter_id=adapter_id, detail="Adapter returned no result for path"
                )
        adapter_coverage.append(
            AdapterCoverage(
                adapter_id=adapter_id,
                extensions=tuple(sorted(adapter.extensions)),
                analyzed_count=analyzed_count,
                failed_count=len(batch) - analyzed_count,
            )
        )

    scanned = tuple(sorted(smells_by_path))
    undeclared = tuple(
        UndeclaredStateMachine(**smell.model_dump())
        for path in scanned
        for smell in smells_by_path[path]
        if not any(machine.covers_symbol(smell.symbol) for machine in symbol_declarations[path])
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
    coverage_complete = not unsupported and not failed
    registry_path = registry_file.relative_to(root).as_posix() if registry_file.is_relative_to(root) else str(registry_file)
    return StateMachineAuditReport(
        status="fail" if findings else "pass" if coverage_complete else "incomplete_coverage",
        findings=findings,
        triggered_verifications=tuple(item for item in covered if item.exempt_reason is None),
        covered_machines=tuple(covered),
        undeclared_findings=undeclared,
        escalation_findings=escalations,
        scanned_files=scanned,
        coverage_complete=coverage_complete,
        eligible_paths=tuple(eligible),
        analyzed_paths=scanned,
        unsupported_paths=tuple(unsupported),
        exempt_paths=tuple(sorted(exempt, key=lambda item: item.path)),
        declaration_only_paths=tuple(declaration_only),
        deleted_paths=tuple(deleted),
        failed_paths=tuple(failed[path] for path in sorted(failed)),
        adapter_coverage=tuple(adapter_coverage),
        registry_path=registry_path,
        registry_digest_sha256=registry_digest,
    )


def audit_changed_paths(
    repo_root: str | Path,
    changed_paths: Iterable[str | Path],
    registry_path: str | Path | None = None,
    defect_counts: Mapping[str, int] | None = None,
    *,
    adapters: Sequence[LanguageAdapter] | None = None,
) -> StateMachineAuditReport:
    """Audit changed repository paths, including deleted authorities and TLA+ specs."""
    root = Path(repo_root).resolve()
    registry_file, registry, digest = _load_registry(root, registry_path)
    paths = {_relative_path(root, path) for path in changed_paths}
    if registry_file.is_relative_to(root) and registry_file.relative_to(root).as_posix() in paths:
        paths.update(machine.tla_spec for machine in registry.machines if machine.tla_spec is not None)
    return _audit_paths(
        root, paths, registry, defect_counts, adapters=adapters, registry_file=registry_file, registry_digest=digest
    )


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
    adapters: Sequence[LanguageAdapter] | None = None,
) -> StateMachineAuditReport:
    """Sweep tracked source under explicit roots or the registry's authority directories."""
    root = Path(repo_root).resolve()
    registry_file, registry, digest = _load_registry(root, registry_path)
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
    return _audit_paths(
        root, selected, registry, defect_counts, adapters=adapters, registry_file=registry_file, registry_digest=digest
    )
