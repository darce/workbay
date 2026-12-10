"""Forwarding alias of :mod:`workbay_protocol.declared_fastmcp` (the SSOT).

This file is byte-identical in ``workbay_bootstrap`` and
``workbay_handoff_mcp`` (``test_declared_fastmcp_aliases_are_byte_equal_and_hold_no_pin_logic``).
Attribute reads, writes and deletes forward to
the single implementation, so ``monkeypatch.setattr("<pkg>._declared_fastmcp.X", ...)``
patches the function the resolvers actually call [REF-09].

Two things stay local to this alias:

- Module metadata (``__name__``, ``__file__``, ``__spec__``, ``__class__`` ...)
  and the alias's own helpers. ``importlib.reload`` rewrites that metadata, and
  forwarding it would rename or re-class the SSOT module.
- The checkout-walk origin. Before the SSOT existed, ``start=None`` walked up
  from *this* file. A source checkout can pair with a ``workbay_protocol``
  installed elsewhere, so the four ``start``-taking entry points are wrapped
  to keep defaulting ``start`` to this directory. The wrapper's
  ``__wrapped__`` is the SSOT function, and writing a wrapper back (e.g.
  ``monkeypatch`` undo) stores that SSOT function, never the wrapper.

Every consumer requires ``workbay-protocol>=0.3.41``, the release that ships
``workbay_protocol.declared_fastmcp``, so this alias keeps no local copy of the
reader: without the SSOT module the import below fails closed [REF-45].
``test_ssot_dedup_contracts`` fails if a fallback copy or any pin logic returns.
"""

from __future__ import annotations

import sys as _sys
import types as _types
from typing import TYPE_CHECKING

__all__ = [
    "DECLARED_FASTMCP_REQUIREMENT_UNREADABLE",
    "DECLARED_PIN_UNAVAILABLE",
    "FASTMCP_DIST_NAME",
    "HANDOFF_PROJECT_NAME",
    "DeclaredFastmcpRequirementError",
    "declared_fastmcp_requirement",
    "declared_fastmcp_requirement_from_git_ref",
    "declared_fastmcp_requirement_from_metadata",
    "declared_fastmcp_requirement_from_pyproject",
    "fastmcp_requirement_from_deps",
    "handoff_pyproject_from_member_specs",
    "owning_handoff_pyproject",
    "require_declared_fastmcp_requirement",
    "resolve_declared_fastmcp_requirement",
]

import workbay_protocol.declared_fastmcp as _ssot

if TYPE_CHECKING:  # static view of the forwarded API; runtime forwards below
    from workbay_protocol.declared_fastmcp import (
        DECLARED_FASTMCP_REQUIREMENT_UNREADABLE as DECLARED_FASTMCP_REQUIREMENT_UNREADABLE,
    )
    from workbay_protocol.declared_fastmcp import DECLARED_PIN_UNAVAILABLE as DECLARED_PIN_UNAVAILABLE
    from workbay_protocol.declared_fastmcp import FASTMCP_DIST_NAME as FASTMCP_DIST_NAME
    from workbay_protocol.declared_fastmcp import HANDOFF_PROJECT_NAME as HANDOFF_PROJECT_NAME
    from workbay_protocol.declared_fastmcp import DeclaredFastmcpRequirementError as DeclaredFastmcpRequirementError
    from workbay_protocol.declared_fastmcp import declared_fastmcp_requirement as declared_fastmcp_requirement
    from workbay_protocol.declared_fastmcp import (
        declared_fastmcp_requirement_from_git_ref as declared_fastmcp_requirement_from_git_ref,
    )
    from workbay_protocol.declared_fastmcp import (
        declared_fastmcp_requirement_from_metadata as declared_fastmcp_requirement_from_metadata,
    )
    from workbay_protocol.declared_fastmcp import (
        declared_fastmcp_requirement_from_pyproject as declared_fastmcp_requirement_from_pyproject,
    )
    from workbay_protocol.declared_fastmcp import fastmcp_requirement_from_deps as fastmcp_requirement_from_deps
    from workbay_protocol.declared_fastmcp import (
        handoff_pyproject_from_member_specs as handoff_pyproject_from_member_specs,
    )
    from workbay_protocol.declared_fastmcp import owning_handoff_pyproject as owning_handoff_pyproject
    from workbay_protocol.declared_fastmcp import (
        require_declared_fastmcp_requirement as require_declared_fastmcp_requirement,
    )
    from workbay_protocol.declared_fastmcp import (
        resolve_declared_fastmcp_requirement as resolve_declared_fastmcp_requirement,
    )
else:
    import functools as _functools
    from collections.abc import Callable as _Callable
    from pathlib import Path as _Path

    _CHECKOUT_ORIGIN = _Path(__file__).resolve().parent
    _START_DEFAULTED = frozenset(
        {
            "owning_handoff_pyproject",
            "declared_fastmcp_requirement",
            "resolve_declared_fastmcp_requirement",
            "require_declared_fastmcp_requirement",
        }
    )
    _ORIGIN_MARK = "_wb_checkout_origin"
    _origin_wrappers: dict[str, _Callable[..., object]] = {}

    def _is_origin_wrapper(value: object) -> bool:
        """True for a start-defaulting wrapper made by either alias (never for mocks)."""
        return isinstance(value, _types.FunctionType) and _ORIGIN_MARK in value.__dict__

    def _is_ssot_function(name: str, value: object) -> bool:
        return (
            isinstance(value, _types.FunctionType) and value.__module__ == _ssot.__name__ and value.__qualname__ == name
        )

    def _origin_defaulted(name: str, target: _Callable[..., object]) -> _Callable[..., object]:
        """``target`` with ``start=None`` resolved to this alias's directory (cached per target)."""
        cached = _origin_wrappers.get(name)
        if cached is not None and getattr(cached, "__wrapped__", None) is target:
            return cached

        def call(*args: object, start: object = None, **kwargs: object) -> object:
            return target(*args, start=_CHECKOUT_ORIGIN if start is None else start, **kwargs)

        _functools.update_wrapper(call, target)
        call.__module__ = __name__
        call.__dict__[_ORIGIN_MARK] = _CHECKOUT_ORIGIN
        _origin_wrappers[name] = call
        return call

    def _is_local(module: _types.ModuleType, name: str) -> bool:
        """Module metadata and this alias's own helpers never forward to the SSOT."""
        return (name.startswith("__") and name.endswith("__")) or name in vars(module)

    class _ForwardingModule(_types.ModuleType):
        """Module type whose missing attributes, writes and deletes hit the SSOT."""

        def __getattr__(self, name: str) -> object:
            value = getattr(_ssot, name)
            if name in _START_DEFAULTED and _is_ssot_function(name, value):
                return _origin_defaulted(name, value)
            return value

        def __setattr__(self, name: str, value: object) -> None:
            if _is_local(self, name):
                super().__setattr__(name, value)
                return
            while _is_origin_wrapper(value):
                value = value.__wrapped__  # type: ignore[attr-defined]
            setattr(_ssot, name, value)

        def __delattr__(self, name: str) -> None:
            if _is_local(self, name):
                super().__delattr__(name)
                return
            delattr(_ssot, name)

        def __dir__(self) -> list[str]:
            return sorted({*super().__dir__(), *dir(_ssot)})

    _sys.modules[__name__].__class__ = _ForwardingModule
