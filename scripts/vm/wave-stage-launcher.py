#!/usr/bin/env python3
# ruff: noqa: TRY003
"""Run one VM wave stage and publish a validated verdict for the executor.

Settings come from flags, executor environment, or built-in defaults in that
order. The explicit script-test and mock backends run WORKBAY_WAVE_TEST_HELPER
with the stage as its only argument and expect a verdict object on stdout.
"""

from __future__ import annotations

import argparse
import base64
import contextlib
import hashlib
import json
import os
import re
import subprocess
import sys
import tempfile
from pathlib import Path
from typing import Any, Never

LAUNCHER_VERSION = "1.0.0"
MAX_BRIEF_BYTES = 65536
_MAX_VERDICT_BYTES = 16 * 1024
_MAX_BACKEND_OUTPUT_BYTES = 1024 * 1024
_MAX_BACKEND_ERROR_BYTES = 4096
_MAX_FINDINGS = 32
_CODEX = {"codex", "codex-remote"}
_CLAUDE = {"claude", "claude-remote"}
_TEST = {"script-test", "mock"}
_STAGE_INSTRUCTIONS = {
    "implement": "Implement the lane brief in the current checkout, within the scope of the brief.",
    "review": "Review the current checkout against the lane brief. Keep the checkout read-only.",
    "fix": "Find and fix blocking issues in the current checkout within the scope of the lane brief.",
}
_SCHEMA_TYPES = {"object": dict, "array": list, "string": str, "integer": int, "boolean": bool}


def _object_schema(required: dict[str, Any], **optional: Any) -> dict[str, Any]:
    return {
        "type": "object",
        "properties": {**required, **optional},
        "required": list(required),
        "additionalProperties": False,
    }


def _verdict_schema(job_id: str, plan_digest: str, stage: str) -> dict[str, Any]:
    string = {"type": "string"}
    boolean = {"type": "boolean"}
    finding = _object_schema(
        {key: string for key in ("finding_id", "severity", "file_path", "description")},
        fix=string,
    )
    return _object_schema(
        {
            "schema_version": {"type": "integer", "const": 1},
            "job_id": {**string, "const": job_id},
            "plan_digest": {**string, "const": plan_digest},
            "stage": {**string, "const": stage},
            "ok": boolean,
        },
        findings={"type": "array", "items": finding, "maxItems": _MAX_FINDINGS},
        test_summary=_object_schema(
            {"command": string, "passed": boolean, "exit_code": {"type": "integer"}}, summary=string
        ),
    )


def _codex_schema(schema: dict[str, Any]) -> dict[str, Any]:
    """Map optional fields to nullable fields for Codex's strict JSON mode."""
    if schema["type"] == "array":
        return {**schema, "items": _codex_schema(schema["items"])}
    if schema["type"] != "object":
        return schema
    properties = {key: _codex_schema(value) for key, value in schema["properties"].items()}
    for key, value in properties.items():
        if key not in schema["required"]:
            properties[key] = {**value, "type": [value["type"], "null"]}
    return {**schema, "properties": properties, "required": list(properties)}


def _checked_value(value: Any, schema: dict[str, Any], *, nullable_optional: bool) -> Any:
    if type(value) is not _SCHEMA_TYPES[schema["type"]] or ("const" in schema and value != schema["const"]):
        raise ValueError("verdict has an invalid value or identity")
    if isinstance(value, dict):
        required = set(schema["required"])
        properties = schema["properties"]
        if not required <= value.keys() <= properties.keys():
            raise ValueError("verdict has missing or unknown fields")
        return {
            key: _checked_value(item, properties[key], nullable_optional=nullable_optional)
            for key, item in value.items()
            if not (nullable_optional and item is None and key not in required)
        }
    if isinstance(value, list):
        if len(value) > schema["maxItems"]:
            raise ValueError("verdict has too many findings")
        return [_checked_value(item, schema["items"], nullable_optional=nullable_optional) for item in value]
    return value


def _unique_object(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    result = dict(pairs)
    if len(result) != len(pairs):
        raise ValueError("duplicate JSON property")
    return result


def _invalid_constant(token: str) -> Never:
    raise ValueError(f"invalid JSON constant {token}")


def _decode_json(raw: bytes) -> Any:
    return json.loads(raw.decode("utf-8"), object_pairs_hook=_unique_object, parse_constant=_invalid_constant)


def _json(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, allow_nan=False, separators=(",", ":"))


def _read_file(path: Path, limit: int) -> bytes:
    if not path.is_file():
        raise ValueError(f"expected a regular file at {path}")
    with path.open("rb") as stream:
        return stream.read(limit + 1)


def _read_brief(args: argparse.Namespace, result: Path) -> tuple[bytes, Path]:
    path = args.brief_file
    digest = args.job_brief_sha256
    if digest is not None:
        if not re.fullmatch(r"[0-9a-f]{64}", digest) or str(path) != path.name or path.name == "..":
            raise ValueError("invalid job brief reference")
        path = result.parent / path
    if args.brief_chunk is not None:
        if digest is None or args.stage != "implement":
            raise ValueError("brief chunks require an implement stage with a job brief reference")
        raw = base64.b64decode("".join(args.brief_chunk), validate=True)
    else:
        raw = _read_file(path, MAX_BRIEF_BYTES)
    if len(raw) > MAX_BRIEF_BYTES:
        raise ValueError(f"brief exceeds {MAX_BRIEF_BYTES} bytes")
    if b"\0" in raw:
        raise ValueError("brief contains a NUL byte")
    if digest is not None and hashlib.sha256(raw).hexdigest() != digest:
        raise ValueError("job brief digest mismatch")
    return raw, path


def _atomic_write(path: Path, data: bytes) -> None:
    with tempfile.NamedTemporaryFile(dir=path.parent, delete=False) as stream:
        temporary = Path(stream.name)
        try:
            stream.write(data)
            stream.close()
            temporary.replace(path)
        finally:
            temporary.unlink(missing_ok=True)


def _publish_verdict(result: Path, verdict: Any, schema: dict[str, Any], *, nullable_optional: bool) -> None:
    checked = _checked_value(verdict, schema, nullable_optional=nullable_optional)
    encoded = _json(checked).encode("utf-8")
    if len(encoded) > _MAX_VERDICT_BYTES:
        raise ValueError("verdict exceeds the size limit")
    _atomic_write(result, encoded)


def _required_env(key: str) -> str:
    value = os.environ.get(key, "")
    if not value.strip():
        raise ValueError(f"{key} is required")
    return value


def _setting(name: str, explicit: str | None, default: str) -> str:
    key = f"WORKBAY_WAVE_{name.upper()}"
    value = (explicit if explicit is not None else os.environ.get(key, default)).strip()
    if not value or "\0" in value:
        raise ValueError(f"{name} must be non-empty")
    return value


def _argv(
    settings: dict[str, str], stage: str, prompt: str, schema: dict[str, Any], schema_path: Path, result_path: Path
) -> list[str]:
    backend, model, effort, speed = (settings[key] for key in ("backend", "model", "effort", "speed"))
    if backend in _CODEX:
        return [
            "codex",
            "exec",
            "--model",
            model,
            "--config",
            f"model_reasoning_effort={json.dumps(effort)}",
            "--config",
            f"models.new_thread.service_tier={json.dumps(speed)}",
            "--sandbox",
            "read-only" if stage == "review" else "workspace-write",
            "--output-schema",
            str(schema_path),
            "--output-last-message",
            str(result_path),
            prompt,
        ]
    if backend in _CLAUDE:
        return [
            "claude",
            "-p",
            "--model",
            model,
            "--effort",
            effort,
            "--output-format",
            "json",
            "--json-schema",
            _json(schema),
            prompt,
        ]
    helper = os.environ.get("WORKBAY_WAVE_TEST_HELPER")
    return [helper, stage] if helper and helper.strip() else []


def _run(argv: list[str], result: Path, backend: str) -> tuple[int, Any]:
    codex = backend in _CODEX
    with tempfile.TemporaryFile() as output, tempfile.TemporaryFile() as errors:
        process = subprocess.run(  # noqa: S603 - argv is trusted launcher configuration.
            argv, stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL if codex else output, stderr=errors, check=False
        )
        if process.returncode:
            errors.seek(0)
            detail = errors.read(_MAX_BACKEND_ERROR_BYTES).decode("utf-8", errors="replace").strip()
            if detail:
                print(detail, file=sys.stderr)
            code = process.returncode if process.returncode > 0 else 128 - process.returncode
            return code, None
        output.seek(0)
        limit = _MAX_BACKEND_OUTPUT_BYTES if backend in _CLAUDE else _MAX_VERDICT_BYTES
        raw = _read_file(result, limit) if codex else output.read(limit + 1)
    if len(raw) > limit:
        raise ValueError("backend output exceeds the size limit")
    value = _decode_json(raw)
    if backend in _CLAUDE:
        if (
            not isinstance(value, dict)
            or value.get("is_error", False) is not False
            or value.get("subtype", "success") != "success"
            or "structured_output" not in value
        ):
            raise ValueError("Claude did not return successful structured_output")
        value = value["structured_output"]
    return 0, value


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument("stage", choices=_STAGE_INSTRUCTIONS)
    parser.add_argument("--brief-file", required=True, type=Path)
    for name in ("backend", "model", "effort", "speed"):
        parser.add_argument(f"--{name}")
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--job-brief-sha256", help=argparse.SUPPRESS)
    parser.add_argument("--brief-chunk", action="append", help=argparse.SUPPRESS)
    args = parser.parse_args(argv)

    try:
        result = Path(_required_env("WORKBAY_WAVE_RESULT_PATH"))
        schema = _verdict_schema(
            _required_env("WORKBAY_WAVE_JOB_ID"), _required_env("WORKBAY_WAVE_PLAN_DIGEST"), args.stage
        )
        backend = _setting("backend", args.backend, "codex-remote")
        if backend not in _CODEX | _CLAUDE | _TEST:
            parser.error("unsupported wave backend")
        settings = {
            "backend": backend,
            "model": _setting("model", args.model, "sonnet" if backend in _CLAUDE else "gpt-6.2-sol"),
            "effort": _setting("effort", args.effort, "high" if backend in _CLAUDE else "max"),
            "speed": _setting("speed", args.speed, "standard"),
        }
        raw_brief, brief_path = _read_brief(args, result)
        schema_path = result.with_name(f"{result.name}.schema.json")
        if brief_path.resolve() in (result.resolve(), schema_path.resolve()):
            parser.error("brief path overlaps the verdict or schema path")
        prompt = (
            f"{_STAGE_INSTRUCTIONS[args.stage]}\n"
            "Leave handoff recording to the host. Return one verdict matching the supplied schema. "
            "Use ok=false if the stage could not complete or a blocking issue remains. "
            f"Report at most {_MAX_FINDINGS} findings.\n\nLane brief\n{raw_brief.decode('utf-8')}"
        )
        command = _argv(settings, args.stage, prompt, schema, schema_path, result)
        if not command and not args.dry_run:
            parser.error("WORKBAY_WAVE_TEST_HELPER is required for the test backend")
    except (OSError, ValueError) as exc:
        parser.error(str(exc))

    if args.dry_run:
        print(
            _json(
                {
                    "launcher_version": LAUNCHER_VERSION,
                    "stage": args.stage,
                    **settings,
                    "argv": command,
                    "schema": schema,
                }
            )
        )
        return 0

    try:
        if args.brief_chunk is not None:
            _atomic_write(brief_path, raw_brief)
        result.unlink(missing_ok=True)
        if backend in _CODEX:
            _atomic_write(schema_path, _json(_codex_schema(schema)).encode("utf-8"))
        returncode, verdict = _run(command, result, backend)
        if returncode:
            result.unlink(missing_ok=True)
            print(f"wave stage backend exited with status {returncode}", file=sys.stderr)
            return returncode

        _publish_verdict(result, verdict, schema, nullable_optional=backend in _CODEX)
    except (OSError, ValueError, RecursionError) as exc:
        with contextlib.suppress(OSError):
            result.unlink(missing_ok=True)
        print(f"wave stage failed: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
