"""Shared helper for validating hook payloads against workbay-protocol.

Choose the entry point by whether the hook consumes the parsed model:

- ``check_event(payload, expected="PreToolUse")``: for hooks that want
  drift warnings or strict-mode refusal and do **not** use the parsed
  Pydantic model. When strict mode is off and the payload is plainly
  valid, it returns ``None`` immediately using only the standard library
  and ``_interp`` (avoiding the ``workbay_protocol`` / ``pydantic``
  import cost on every tool call). In every other case it delegates to
  ``validate_event`` with the same arguments.
- ``validate_event(payload, expected="PreToolUse")``: for hooks that
  consume the parsed Pydantic event model (such as ``compact-session.py``
  and ``reinject-context.py``). Returns the validated model when
  ``workbay-protocol`` is installed and the payload validates, or
  ``None`` when validation failed or the package is not installed.

Both entry points share the same warning format (``[hook-protocol]`` on
stderr), strict-mode escalation (``WORKBAY_HOOK_PROTOCOL_STRICT=1`` ->
``SystemExit(2)``), and quiet fallback when ``workbay-protocol`` is
absent.

The optional ``log_warning`` callback lets callers route warnings
elsewhere (e.g. a file, syslog) without rewriting the helper.
"""

from __future__ import annotations

import sys
from typing import Any, Callable


_FieldSpec = tuple["type[Any] | tuple[type[Any], ...]", bool]

# Data tables mirrored from ``workbay_protocol.hooks`` models [REF-19].
# Each entry is ``(expected_type, required)``. ``None`` is accepted only when
# ``type(None)`` (or ``object``) is in ``expected_type``. Verified against the
# live Pydantic models by ``test_hook_light_start.py``.
_COMMON_FIELDS: dict[str, _FieldSpec] = {
    "session_id": (str, True),
    "transcript_path": ((str, type(None)), False),
    "cwd": ((str, type(None)), False),
}

_EVENT_FIELDS: dict[str, dict[str, _FieldSpec]] = {
    "SessionStart": {
        "source": ((str, type(None)), False),
    },
    "UserPromptSubmit": {
        "prompt": (str, True),
    },
    "PreToolUse": {
        "tool_name": (str, True),
        "tool_input": (dict, False),
    },
    "PostToolUse": {
        "tool_name": (str, True),
        "tool_input": (dict, False),
        "tool_response": (object, False),
    },
    "Stop": {
        "stop_hook_active": ((bool, type(None)), False),
    },
}


def _default_warn(message: str) -> None:
    # Stderr keeps drift visible without breaking the calling tool's
    # stdout contract. Hooks that strictly cannot speak to stderr can
    # pass log_warning=lambda _: None.
    print(f"[hook-protocol] {message}", file=sys.stderr)


def _matches_field_type(
    value: Any, expected_type: type[Any] | tuple[type[Any], ...]
) -> bool:
    types = expected_type if isinstance(expected_type, tuple) else (expected_type,)
    if object in types:
        return True
    if value is None:
        return type(None) in types
    value_type = type(value)
    if value_type not in types:
        return False
    if value_type is dict:
        return all(type(key) is str for key in value)
    return True


def _is_plainly_valid(payload: Any, expected: str | None) -> bool:
    if not isinstance(payload, dict):
        return False
    name = payload.get("hook_event_name")
    if type(name) is not str or name not in _EVENT_FIELDS:
        return False
    if expected is not None and name != expected:
        return False
    for table in (_COMMON_FIELDS, _EVENT_FIELDS[name]):
        for field, (expected_type, required) in table.items():
            if field not in payload:
                if required:
                    return False
                continue
            value = payload[field]
            if required and value is None:
                return False
            if not _matches_field_type(value, expected_type):
                return False
    return True


def check_event(
    payload: dict[str, Any],
    *,
    expected: str | None = None,
    log_warning: Callable[[str], None] = _default_warn,
) -> None:
    """Validate ``payload`` without importing ``workbay_protocol`` when plainly valid.

    For hooks that want the drift warning or strict-mode refusal and do not
    consume the parsed Pydantic model. When strict mode is off and ``payload``
    is plainly valid against the static event tables, returns ``None`` at once
    using only the standard library and ``_interp``. In every other case
    delegates to :func:`validate_event` with the same arguments.
    """
    if not is_protocol_validation_strict() and _is_plainly_valid(payload, expected):
        return None
    validate_event(payload, expected=expected, log_warning=log_warning)
    return None


def validate_event(
    payload: dict[str, Any],
    *,
    expected: str | None = None,
    log_warning: Callable[[str], None] = _default_warn,
) -> Any:
    """Validate ``payload`` against the matching workbay_protocol event model.

    Args:
        payload: The dict read from hook stdin.
        expected: Optional event name (``"PreToolUse"`` etc.). When
            given, mismatch is reported. When ``None``, the helper
            picks the model from ``payload['hook_event_name']``.
        log_warning: Function called with a one-line message when
            validation fails. Defaults to stderr.

    Returns:
        The validated event model on success, or ``None`` when
        validation failed or the protocol package is not installed.

    Strict mode: when ``WORKBAY_HOOK_PROTOCOL_STRICT=1`` is set in the
    environment, validation failures raise ``SystemExit(2)`` instead
    of returning ``None``. This lets CI/strict developer setups treat
    payload drift as a hard failure without each hook re-implementing
    the gate. The protocol-package-missing case never escalates — a
    hook running without the contract package installed is a build
    issue, not a payload issue.
    """
    strict = is_protocol_validation_strict()

    try:
        from workbay_protocol.hooks import parse_hook_event  # type: ignore[import-not-found]
    except ImportError:
        return None

    name = payload.get("hook_event_name") or expected
    if expected is not None and name != expected:
        log_warning(
            f"hook payload reported hook_event_name={name!r}, expected {expected!r}"
        )
        if strict:
            raise SystemExit(2)
        if name is None:
            payload = {**payload, "hook_event_name": expected}
        else:
            payload = {**payload}

    try:
        return parse_hook_event(payload)
    except Exception as exc:  # noqa: BLE001
        # Compact, single-line — hooks run on every tool call; verbose
        # tracebacks here would flood stderr.
        log_warning(f"event validation failed for {name!r}: {exc!s}")
        if strict:
            raise SystemExit(2)
        return None


def is_protocol_validation_strict() -> bool:
    """Return True when WORKBAY_HOOK_PROTOCOL_STRICT=1 is set.

    Hook scripts can branch on this to escalate from logging-only
    validation to a hard refusal. Off by default so a contract drift
    cannot brick a developer's session.

    Resolves via the shared ``_interp`` alias. The lazy import keeps this
    stdlib-only helper loadable for hooks that import it before any stack
    interpreter is available.
    """
    from _interp import resolve_env_alias

    value = resolve_env_alias("WORKBAY_HOOK_PROTOCOL_STRICT", default="") or ""
    return value.lower() in {"1", "true", "yes"}
