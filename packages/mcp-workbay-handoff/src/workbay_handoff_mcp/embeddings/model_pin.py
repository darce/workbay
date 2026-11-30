"""Digest-pin SSOT for the gte-base-en-v1.5 int8 embedding artifacts (C1 / S1).

Both the embedding provider and the bootstrap provisioner read these constants.
Digest values were computed offline at pin time from HuggingFace revision
``a829fd0e060bb84554da0dfd354d0de0f7712b7f``; no network I/O at import.

This module also owns the canonical ONNX embedding-revision digest (implementation note)
and the model descriptor for endpoint-managed embeddings.
"""

from __future__ import annotations

import hashlib
import json
import re
from dataclasses import dataclass
from typing import Protocol

from workbay_protocol import reasoning_effort as model_routing

MODEL_ID = model_routing.ModelId.EMBEDDING
EMBEDDING_DIM = 768

# The measured corpus peaks at about 1.4k tokens per item. Bound raw text as
# well, before tokenization or submission to an endpoint.
MAX_SEQUENCE_TOKENS = 2048
MAX_EMBED_CHARS = 8192


class _AnchorModelIdentity(Protocol):
    @property
    def model_id(self) -> str: ...

    @property
    def dim(self) -> int: ...


def canonical_anchor_model_id(provider: _AnchorModelIdentity) -> str:
    """Stamp a verified model revision once, whether given a wire name or an index key."""
    model_id = _require_nonempty_str("model_id", provider.model_id)
    revision = _require_hex64("model_revision", getattr(provider, "model_revision", None))
    name, separator, suffix = model_id.rpartition("@")
    if not separator or _is_endpoint_identity(model_id, provider.dim, revision):
        return f"{model_id}@{revision}"
    if not name or suffix != revision or ("@" in name and not _is_endpoint_identity(name, provider.dim, revision)):
        raise ValueError("model_id suffix must match model_revision")
    return model_id


def is_production_anchor(stamp: str, dim: int) -> bool:
    """Identify the embedding space supported by legacy compaction readers."""
    return stamp == PRODUCTION_ANCHOR_MODEL_ID and dim == EMBEDDING_DIM


SOURCE_REPO = f"Alibaba-NLP/{MODEL_ID}"
SOURCE_REVISION = "a829fd0e060bb84554da0dfd354d0de0f7712b7f"

MODEL_FILENAME = "onnx/model_int8.onnx"
TOKENIZER_FILENAME = "tokenizer.json"

MODEL_SHA256 = "e7f6af7a9457d4fdd3af220c68e9a37325aad7c2d306bbc855fe0d019c326509"
TOKENIZER_SHA256 = "cb374d6bc042c22455946f4e09a89d29882a199fdaf8fb25be00dc8b8857a448"


@dataclass(frozen=True)
class ModelPin:
    """Pinned model identity, artifact paths, digests, and HF source revision."""

    model_id: str
    dim: int
    model_filename: str
    tokenizer_filename: str
    model_sha256: str
    tokenizer_sha256: str
    source_repo: str
    source_revision: str


MODEL_PIN = ModelPin(
    model_id=MODEL_ID,
    dim=EMBEDDING_DIM,
    model_filename=MODEL_FILENAME,
    tokenizer_filename=TOKENIZER_FILENAME,
    model_sha256=MODEL_SHA256,
    tokenizer_sha256=TOKENIZER_SHA256,
    source_repo=SOURCE_REPO,
    source_revision=SOURCE_REVISION,
)

# The v1 sidecar endpoint identity commits to this character cap via its domain.
_ENDPOINT_V1_MAX_EMBED_CHARS = 8192


@dataclass(frozen=True)
class OpenAIEmbeddingDescriptor:
    """Identity and vector geometry for an endpoint-managed embedding model."""

    url: str
    model: str
    dim: int = EMBEDDING_DIM
    max_embed_chars: int = MAX_EMBED_CHARS

    def __post_init__(self) -> None:
        _require_positive_int("max_embed_chars", self.max_embed_chars)
        if self.max_embed_chars > MAX_EMBED_CHARS:
            raise ValueError(f"max_embed_chars must be at most {MAX_EMBED_CHARS}")

    @property
    def model_id(self) -> str:
        """Keep persisted vectors scoped to the endpoint, model, width and input limit."""
        endpoint = hashlib.sha256(self.url.encode("utf-8")).hexdigest()
        if self.max_embed_chars == _ENDPOINT_V1_MAX_EMBED_CHARS:
            return f"openai-compatible:{endpoint}:{self.dim}:{self.model}"
        # Put the cap before the endpoint hash so it cannot collide with a model name.
        return f"openai-compatible:chars={self.max_embed_chars}:{endpoint}:{self.dim}:{self.model}"

    @property
    def revision(self) -> str:
        """Identify the endpoint, model, vector width, and input limit."""
        return _endpoint_config_revision(self.model_id, self.dim)

    @property
    def model_revision(self) -> str:
        return self.revision


def _endpoint_config_revision(model_id: str, dim: int) -> str:
    cap, _, _ = model_id.removeprefix("openai-compatible:").partition(":")
    if cap.startswith("chars="):
        preimage = f"workbay.embedding.endpoint.v2\0{cap.removeprefix('chars=')}\0{model_id}\0{dim}"
    else:
        preimage = f"workbay.embedding.endpoint.v1\0{model_id}\0{dim}"
    return hashlib.sha256(preimage.encode("utf-8")).hexdigest()


def _is_endpoint_identity(model_id: str, dim: int, revision: str) -> bool:
    # An endpoint's wire model can itself contain '@'. Its config digest
    # distinguishes those names from an already-stamped index key.
    return model_id.startswith("openai-compatible:") and _endpoint_config_revision(model_id, dim) == revision


REVISION_DOMAIN = "workbay.embedding.revision.v1"
SUPPORTED_RECIPE_VERSION = "workbay-cls-l2-f32-v1"
_HEX64 = re.compile(r"^[0-9a-f]{64}$")
_ENDPOINT_MODEL_KEY = re.compile(r"openai-compatible:(?:chars=[1-9][0-9]*:)?[0-9a-f]{64}:([1-9][0-9]*):.+", re.DOTALL)
_CANONICAL_FIELDS = (
    "schema_version",
    "model_sha256",
    "tokenizer_sha256",
    "source_repo",
    "source_revision",
    "dim",
    "recipe_version",
    "max_sequence_tokens",
    "max_embed_chars",
)


def is_anchor_model_stamp(stamp: object) -> bool:
    """Recognize canonical revision stamps, including endpoint model names with '@'."""
    if not isinstance(stamp, str):
        return False
    name, _, revision = stamp.rpartition("@")
    if not name.strip() or _HEX64.fullmatch(revision) is None:
        return False
    if not name.startswith("openai-compatible:"):
        return "@" not in name
    endpoint = _ENDPOINT_MODEL_KEY.fullmatch(name)
    if endpoint is None:
        return False
    try:
        return _is_endpoint_identity(name, int(endpoint[1]), revision)
    except ValueError:
        return False


def _require_hex64(name: str, value: object) -> str:
    if not isinstance(value, str) or _HEX64.fullmatch(value) is None:
        raise ValueError(f"{name} must be 64 lowercase hex characters")
    return value


def _require_nonempty_str(name: str, value: object) -> str:
    if not isinstance(value, str) or value == "":
        raise ValueError(f"{name} must be a nonempty string")
    return value


def _require_int(name: str, value: object) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise TypeError(f"{name} must be an integer")
    return value


def _require_positive_int(name: str, value: object) -> int:
    number = _require_int(name, value)
    if number <= 0:
        raise ValueError(f"{name} must be a positive integer")
    return number


def canonical_revision(**kwargs: object) -> str:
    """SHA-256 of domain prefix + NUL + sorted compact ASCII JSON.

    Display names and local paths are ignored. Malformed hashes, empty source
    identity, non-integer limits, or an unsupported recipe raise.
    """
    missing = [name for name in _CANONICAL_FIELDS if name not in kwargs]
    if missing:
        raise TypeError(f"canonical_revision missing fields: {', '.join(missing)}")
    payload = {
        "schema_version": _require_int("schema_version", kwargs["schema_version"]),
        "model_sha256": _require_hex64("model_sha256", kwargs["model_sha256"]),
        "tokenizer_sha256": _require_hex64("tokenizer_sha256", kwargs["tokenizer_sha256"]),
        "source_repo": _require_nonempty_str("source_repo", kwargs["source_repo"]),
        "source_revision": _require_nonempty_str("source_revision", kwargs["source_revision"]),
        "dim": _require_positive_int("dim", kwargs["dim"]),
        "recipe_version": _require_nonempty_str("recipe_version", kwargs["recipe_version"]),
        "max_sequence_tokens": _require_positive_int("max_sequence_tokens", kwargs["max_sequence_tokens"]),
        "max_embed_chars": _require_positive_int("max_embed_chars", kwargs["max_embed_chars"]),
    }
    if payload["recipe_version"] != SUPPORTED_RECIPE_VERSION:
        raise ValueError(f"unsupported recipe_version: {payload['recipe_version']!r}")
    canonical_json = json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=True)
    preimage = REVISION_DOMAIN.encode("ascii") + b"\x00" + canonical_json.encode("utf-8")
    return hashlib.sha256(preimage).hexdigest()


MODEL_REVISION = canonical_revision(
    schema_version=1,
    model_sha256=MODEL_SHA256,
    tokenizer_sha256=TOKENIZER_SHA256,
    source_repo=SOURCE_REPO,
    source_revision=SOURCE_REVISION,
    dim=EMBEDDING_DIM,
    recipe_version=SUPPORTED_RECIPE_VERSION,
    max_sequence_tokens=MAX_SEQUENCE_TOKENS,
    max_embed_chars=MAX_EMBED_CHARS,
)
PRODUCTION_ANCHOR_MODEL_ID = f"{MODEL_ID}@{MODEL_REVISION}"
