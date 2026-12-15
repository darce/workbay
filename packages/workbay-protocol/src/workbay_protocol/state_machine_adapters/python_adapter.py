"""Run the existing Python AST discovery for each eligible Python path."""

from __future__ import annotations

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from collections.abc import Sequence
    from pathlib import Path

    from ..state_machine_audit import StateMachineSmell
    from .base import AdapterScanResult


class PythonAstAdapter:
    adapter_id = "python_ast"
    extensions = frozenset({".py"})

    def scan_paths(self, root: Path, rel_paths: Sequence[str]) -> AdapterScanResult:
        from ..state_machine_audit import scan_python_source
        from .base import AdapterPathFailure, AdapterScanResult, resolve_source_path

        root = root.resolve()
        smells: dict[str, tuple[StateMachineSmell, ...]] = {}
        failures: list[AdapterPathFailure] = []
        for path in rel_paths:
            try:
                source = resolve_source_path(root, path)
                smells[path] = scan_python_source(source.read_bytes(), path)
            except SyntaxError as exc:
                failures.append(
                    AdapterPathFailure(path, self.adapter_id, "syntax_error", f"line {exc.lineno}: {exc.msg}")
                )
            except OSError as exc:
                failures.append(AdapterPathFailure(path, self.adapter_id, "source_read_error", str(exc)))
        return AdapterScanResult(smells, tuple(smells), tuple(failures))
