"""Read the repository's Canon lint routes and exemptions."""

from __future__ import annotations

import tomllib
from pathlib import Path

from pydantic import ValidationError
from workbay_protocol.canon_lint import CanonAdapterConfig

from .engine import CanonRunError

CONFIG_PATH = Path(".workbay/canon-lint.toml")


def _parse_config(source: str) -> CanonAdapterConfig:
    try:
        return CanonAdapterConfig.model_validate(tomllib.loads(source))
    except ValidationError as exc:
        issues = exc.errors(include_url=False, include_context=False, include_input=False)
        detail = ", ".join(".".join(map(str, issue["loc"])) + " " + issue["msg"] for issue in issues)
        raise CanonRunError("config_invalid", f"Invalid {CONFIG_PATH}: {detail}") from exc
    except tomllib.TOMLDecodeError as exc:
        raise CanonRunError("config_invalid", f"Cannot load {CONFIG_PATH}: {type(exc).__name__}") from exc


def _read_config(path: Path, *, missing_ok: bool) -> str:
    try:
        return path.read_bytes().decode("utf-8")
    except FileNotFoundError as exc:
        if missing_ok:
            return ""
        raise CanonRunError("config_missing", f"Expected repository config at {CONFIG_PATH}") from exc
    except (OSError, UnicodeError) as exc:
        raise CanonRunError("config_invalid", f"Cannot load {CONFIG_PATH}: {type(exc).__name__}") from exc


def load_config(root: Path, *, missing_ok: bool = False) -> CanonAdapterConfig:
    return _parse_config(_read_config(root / CONFIG_PATH, missing_ok=missing_ok))
