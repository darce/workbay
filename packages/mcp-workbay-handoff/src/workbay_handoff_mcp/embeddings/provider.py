"""Pinned ONNX embeddings and an opt-in OpenAI-compatible HTTP provider.

Design constraints (from the plan / scope):

- **Offline & deterministic by default.** The ONNX provider never reaches the
  network. The ~147MB int8 ONNX model is resolved from an
  explicit, hash-pinned artifact location (e.g. env-configured local path). An
  absent artifact or missing optional libs is a clean degrade, not a fetch.
- **No prefixes.** gte-base-en-v1.5 requires no query/passage instruction prefix;
  text is embedded symmetrically.
- **CLS pooling + L2 norm.** gte-* pools the first ([CLS]) token, then we
  L2-normalize so cosine == inner product.
- **Memory-bounded inference.** Inputs are character-capped and token-capped
  before inference; ``embed`` runs fixed-size sub-batches; a pre-flight
  attention-cost estimate refuses requests that would blow a configurable
  ceiling. The ONNX ``InferenceSession`` is cached on the provider instance
  and uses the CPU arena with per-run shrinkage by default.

Artifact configuration and verification use the standard library. Numerical
work imports numpy on demand, and `_ensure_loaded` imports onnxruntime and
tokenizers only when it loads the model.
"""

from __future__ import annotations

import hashlib
import http.client
import inspect
import json
import logging
import os
import tempfile
import threading
import time
from collections.abc import Mapping
from contextlib import closing
from dataclasses import dataclass
from functools import partial
from pathlib import Path
from typing import TYPE_CHECKING, Literal, cast
from urllib.parse import urlsplit

from workbay_handoff_mcp.bounded_call import run_with_daemon_timeout, validate_timeout_seconds
from workbay_handoff_mcp.embedding_env import (
    ENV_API_DIM,
    ENV_API_KEY,
    ENV_API_MODEL,
    ENV_API_TIMEOUT,
    ENV_API_URL,
    embedding_env_path,
    merge_embedding_env,
)
from workbay_handoff_mcp.embeddings.model_pin import (
    EMBEDDING_DIM,
    MAX_EMBED_CHARS,
    MAX_SEQUENCE_TOKENS,
    MODEL_ID,
    MODEL_PIN,
    SUPPORTED_RECIPE_VERSION,
    OpenAIEmbeddingDescriptor,
    canonical_revision,
)

if TYPE_CHECKING:
    import numpy as np

    from workbay_handoff_mcp.config import RuntimeConfig

# Sub-batch size for embed(): keeps tensors off the "one huge list" path.
EMBED_SUB_BATCH_SIZE = 16
# gte-base-en-v1.5 attention head count (base BERT-family geometry).
ATTENTION_HEADS = 12
# Env override for the pre-flight ceiling (integer bytes).
ENV_MAX_ATTENTION_BYTES = "WORKBAY_HANDOFF_EMBEDDING_MAX_ATTENTION_BYTES"

_HASH_CHUNK = 1 << 20

# Opt-in artifact configuration (offline; operator points these at a locally
# installed model — never fetched by the provider).
ENV_MODEL_DIR = "WORKBAY_EMBEDDING_MODEL_DIR"
ENV_MODEL = "WORKBAY_HANDOFF_EMBEDDING_MODEL"
ENV_TOKENIZER = "WORKBAY_HANDOFF_EMBEDDING_TOKENIZER"
ENV_MODEL_SHA256 = "WORKBAY_HANDOFF_EMBEDDING_MODEL_SHA256"
ENV_TOKENIZER_SHA256 = "WORKBAY_HANDOFF_EMBEDDING_TOKENIZER_SHA256"
ENV_EMBEDDINGS_DISABLED = "WORKBAY_HANDOFF_EMBEDDINGS_DISABLED"
ENV_EMBEDDING_THREADS = "WORKBAY_HANDOFF_EMBEDDING_THREADS"
ENV_ARENA_SHRINK = "WORKBAY_HANDOFF_EMBEDDING_ARENA_SHRINK"
DEFAULT_API_TIMEOUT_SECONDS = 5.0
MAX_API_TIMEOUT_SECONDS = 60.0
_MAX_API_RESPONSE_BYTES = 8 * 1024 * 1024
_API_REQUIRED_KEYS = (ENV_API_URL, ENV_API_MODEL)
_ONNX_REQUIRED_KEYS = (ENV_MODEL, ENV_TOKENIZER, ENV_MODEL_SHA256, ENV_TOKENIZER_SHA256)

_TRUE_VALUES = frozenset({"1", "true", "yes"})
_VERIFY_CACHE_NAME = "verify-cache.json"
_VERIFY_CACHE_LOCK = threading.Lock()
_EXTERNAL_VOLUME_WARNING_LOCK = threading.Lock()
_WARNED_EXTERNAL_MODEL_PATHS: set[str] = set()
_log = logging.getLogger("workbay_handoff_mcp")


def resolve_embedding_env(
    env: Mapping[str, str] | None = None, *, config: RuntimeConfig | None = None
) -> dict[str, str]:
    """Snapshot provider settings for the caller's worktree without changing the process env.

    The last file assignment wins for each key, with nonempty process values
    taking precedence.
    Explicit mappings are already resolved by their caller. Standalone users
    without a runtime keep their process-only configuration.
    """
    if env is not None:
        return dict(env)

    from workbay_handoff_mcp.runtime import RuntimeNotConfiguredError, get_runtime_config

    environment = os.environ.copy()
    if config is None:
        try:
            config = get_runtime_config()
        except RuntimeNotConfiguredError:
            return environment
    caller = config.git_workspace_root or config.workspace_root
    try:
        # Only probe Git when the caller or an ancestor could supply a pin.
        # Git decides which worktree owns the pin when there is a candidate.
        if any(embedding_env_path(path).is_file() for path in (caller, *caller.parents)):
            try:
                root = config.embedding_config_root
            except OSError:
                # Preserve the one-call fallback and retry discovery next time.
                root = caller
            environment.update(merge_embedding_env(root, environment))
    except (OSError, UnicodeError) as exc:
        _log.warning("could not load .workbay/embedding.env: %s", exc)
    return environment


def resolve_embedding_threads(env: Mapping[str, str] | None = None) -> int:
    """Resolve the ORT thread cap (operator override or half the CPU count, capped at four)."""
    source = os.environ if env is None else env
    raw = source.get(ENV_EMBEDDING_THREADS)
    if raw is None or not str(raw).strip():
        cpu_count = os.cpu_count() or 1
        return min(4, max(1, cpu_count // 2))
    try:
        value = int(str(raw).strip())
    except ValueError as exc:
        raise ValueError(f"{ENV_EMBEDDING_THREADS} must be a positive integer, got {raw!r}") from exc
    if value < 1:
        raise ValueError(f"{ENV_EMBEDDING_THREADS} must be a positive integer, got {raw!r}")
    return value


def _state_directory() -> Path:
    """Resolve the configured state directory, with a local fallback for pure helper use."""
    from workbay_handoff_mcp.runtime import RuntimeNotConfiguredError, get_runtime_config

    try:
        return get_runtime_config().state_dir
    except RuntimeNotConfiguredError:
        pass
    raw_state_dir = os.environ.get("WORKBAY_HANDOFF_STATE_DIR")
    if raw_state_dir:
        return Path(raw_state_dir).expanduser().resolve()
    return (Path.cwd() / ".task-state").resolve()


def _verify_cache_path() -> Path:
    return _state_directory() / "embeddings" / _VERIFY_CACHE_NAME


def _cache_entry(path: Path, expected_sha256: str, *, stat_result: os.stat_result) -> dict[str, object]:
    return {
        "realpath": str(path.resolve()),
        "st_dev": stat_result.st_dev,
        "st_ino": stat_result.st_ino,
        "size": stat_result.st_size,
        "mtime_ns": stat_result.st_mtime_ns,
        "ctime_ns": stat_result.st_ctime_ns,
        "expected_sha256": expected_sha256,
    }


def _read_verify_cache(cache_path: Path) -> list[dict[str, object]]:
    try:
        with cache_path.open("r", encoding="utf-8") as handle:
            document = json.load(handle)
    except (OSError, UnicodeError, json.JSONDecodeError):
        return []
    if not isinstance(document, dict):
        return []
    entries = document.get("entries")
    if not isinstance(entries, list):
        return []
    return [entry for entry in entries if isinstance(entry, dict)]


def _write_verify_cache(cache_path: Path, entries: list[dict[str, object]]) -> None:
    temporary_path: str | None = None
    try:
        cache_path.parent.mkdir(parents=True, exist_ok=True)
        with tempfile.NamedTemporaryFile(
            "w",
            encoding="utf-8",
            dir=cache_path.parent,
            prefix=f"{cache_path.name}.",
            suffix=".tmp",
            delete=False,
        ) as handle:
            temporary_path = handle.name
            json.dump({"entries": entries}, handle, sort_keys=True)
            handle.write("\n")
        os.replace(temporary_path, cache_path)
    except OSError:
        # Verification remains authoritative; an unwritable cache only costs a re-hash.
        return
    finally:
        if temporary_path is not None:
            try:
                os.unlink(temporary_path)
            except OSError:
                pass


def _warn_if_model_is_on_external_volume(model_path: Path) -> None:
    resolved_model = model_path.resolve()
    try:
        model_device = resolved_model.stat().st_dev
        state_dir = _state_directory()
        state_device_path = state_dir
        while not state_device_path.exists() and state_device_path.parent != state_device_path:
            state_device_path = state_device_path.parent
        state_device = state_device_path.stat().st_dev
    except OSError:
        return
    if model_device == state_device:
        return
    model_key = str(resolved_model)
    with _EXTERNAL_VOLUME_WARNING_LOCK:
        if model_key in _WARNED_EXTERNAL_MODEL_PATHS:
            return
        _WARNED_EXTERNAL_MODEL_PATHS.add(model_key)
    _log.warning("embedding_model_on_external_volume path=%s", model_key)


def _embeddings_disabled(env: Mapping[str, str]) -> bool:
    raw = env.get(ENV_EMBEDDINGS_DISABLED)
    if raw is None:
        return False
    return raw.strip().lower() in _TRUE_VALUES


def _artifact_env(env: Mapping[str, str]) -> Mapping[str, str]:
    """A model directory supplies the packaged filenames and pins as defaults."""
    raw_dir = env.get(ENV_MODEL_DIR)
    if not raw_dir or all(key in env for key in _ONNX_REQUIRED_KEYS):
        return env
    directory = Path(raw_dir).expanduser()
    return {
        ENV_MODEL: str(directory / MODEL_PIN.model_filename),
        ENV_TOKENIZER: str(directory / MODEL_PIN.tokenizer_filename),
        ENV_MODEL_SHA256: MODEL_PIN.model_sha256,
        ENV_TOKENIZER_SHA256: MODEL_PIN.tokenizer_sha256,
        **env,
    }


def _missing_provider_keys(env: Mapping[str, str]) -> tuple[str, ...]:
    if any(env.get(key, "").strip() for key in _API_REQUIRED_KEYS):
        return tuple(key for key in _API_REQUIRED_KEYS if not env.get(key, "").strip())
    artifacts = _artifact_env(env)
    return tuple(key for key in _ONNX_REQUIRED_KEYS if not (artifacts.get(key) or "").strip())


class EmbeddingArtifactError(RuntimeError):
    """Raised when an embedding artifact is missing, unreadable, corrupt, hash-mismatched, or its runtime libs are absent."""

    def __init__(
        self,
        message: str,
        *,
        path: Path | None = None,
        kind: str | None = None,
    ) -> None:
        super().__init__(message)
        self.path = path
        self.kind = kind


class EmbeddingAPIError(EmbeddingArtifactError):
    """Endpoint failure reported through the existing embedding degradation path."""


def _load_failure(path: Path, exc: Exception) -> EmbeddingArtifactError:
    try:
        with path.open("rb") as handle:
            handle.read(1)
    except OSError:
        kind = "unreadable"
    else:
        kind = "load_failed"
    return EmbeddingArtifactError(
        f"embedding artifact load failed: {path}: {exc}",
        path=path,
        kind=kind,
    )


def embedding_unavailable_reason(
    env: Mapping[str, str] | None = None,
    *,
    exc: BaseException | None = None,
) -> str | None:
    """Classify *why* embeddings are unavailable.

    Env-only (no ``exc``): ``"disabled"`` when embeddings are explicitly turned
    off, ``"unconfigured"`` when required provider settings are missing,
    or ``None`` when a provider is constructible. Mirrors ``from_env``'s two
    ``None`` branches so callers can report a typed skip reason instead of the
    generic ``"provider_unavailable"``. Never loads the artifact or imports the
    runtime.

    With ``exc``: names a genuine provider fault rather than collapsing it into
    the same absence. ``EmbeddingArtifactError`` / ``ImportError`` are
    ``"deps_or_model_missing"`` (artifact or optional runtime absent).
    API deadline failures are ``"timeout"``. Other faults are ``"error"``.
    """
    if exc is not None:
        if isinstance(exc, EmbeddingAPIError):
            return "timeout" if exc.kind == "api_timeout" else "error"
        if isinstance(exc, (EmbeddingArtifactError, ImportError)):
            return "deps_or_model_missing"
        return "error"
    source = resolve_embedding_env(env)
    if _embeddings_disabled(source):
        return "disabled"
    if _missing_provider_keys(source):
        return "unconfigured"
    return None


class EmbeddingBudgetExceeded(RuntimeError):
    """Raised when estimated attention cost exceeds the configured ceiling.

    Caller-handleable: a refused embed is recoverable; an OOM-killed host is not.
    """

    def __init__(
        self,
        *,
        estimated_bytes: int,
        ceiling_bytes: int,
        batch: int,
        seq: int,
    ) -> None:
        self.estimated_bytes = estimated_bytes
        self.ceiling_bytes = ceiling_bytes
        self.batch = batch
        self.seq = seq
        super().__init__(
            f"embedding attention budget exceeded: estimated {estimated_bytes} bytes "
            f"(batch={batch}, seq={seq}, heads={ATTENTION_HEADS}) > ceiling {ceiling_bytes} bytes"
        )


@dataclass(frozen=True)
class EmbeddingBatchOutcome:
    """Vectors and budget-refused input positions from an isolated batch."""

    vectors: np.ndarray
    completed_indexes: tuple[int, ...]
    over_ceiling_indexes: tuple[int, ...]


def truncate_embed_text(text: str, max_chars: int = MAX_EMBED_CHARS) -> str:
    """Cap raw text length before it reaches tokenization / ``embed``.

    Character-level pre-tokenizer bound. ``MAX_EMBED_CHARS`` (~4 chars/token ×
    ``MAX_SEQUENCE_TOKENS``) is lossless for the measured concept/compaction
    corpus. Empty input is returned unchanged.
    """
    if max_chars < 0:
        raise ValueError("max_chars must be non-negative")
    if len(text) <= max_chars:
        return text
    return text[:max_chars]


def estimate_attention_bytes(batch: int, seq: int, *, heads: int = ATTENTION_HEADS) -> int:
    """Estimate attention-matrix bytes: ``batch × seq² × heads × 4``.

    Matches the measured hazard model (float32 attention scores). Used only as
    a pre-flight admission control — not a precise ORT allocator forecast.
    """
    if batch < 0 or seq < 0 or heads < 0:
        raise ValueError("batch, seq, and heads must be non-negative")
    return int(batch) * int(seq) * int(seq) * int(heads) * 4


# Default ceiling, sized against the MEASURED corpus rather than the theoretical
# worst case. Deriving it from EMBED_SUB_BATCH_SIZE × MAX_SEQUENCE_TOKENS admits
# ~3.0 GiB — over half the 6 GiB remote-VM cap and most of an 8 GiB laptop — so a
# guard at that value permits the very spike it exists to prevent.
#
# Real inputs are far smaller: the concept corpus (16,837 rows) averages ~500
# chars (~125 tokens) and peaks at 3,548 chars (~890 tokens); the largest
# compaction anchor observed is 5,800 chars (~1,450 tokens). A 512 MiB ceiling
# admits a full 16-item sub-batch at ~815 tokens, comfortably above every row
# ever embedded, while keeping one pass an order of magnitude below the host.
#
# Over-ceiling requests are REFUSED (typed EmbeddingBudgetExceeded), not silently
# downscaled: a refused embed is recoverable and observable, an OOM-killed host is
# neither. Operators may override via WORKBAY_HANDOFF_EMBEDDING_MAX_ATTENTION_BYTES.
DEFAULT_MAX_ATTENTION_BYTES = 512 * 1024 * 1024


def resolve_max_attention_bytes(env: Mapping[str, str] | None = None) -> int:
    """Return the pre-flight attention-byte ceiling (env override or default)."""
    source = os.environ if env is None else env
    raw = source.get(ENV_MAX_ATTENTION_BYTES)
    if raw is None or not str(raw).strip():
        return DEFAULT_MAX_ATTENTION_BYTES
    try:
        value = int(str(raw).strip())
    except ValueError as exc:
        raise ValueError(f"{ENV_MAX_ATTENTION_BYTES} must be an integer byte count, got {raw!r}") from exc
    if value < 0:
        raise ValueError(f"{ENV_MAX_ATTENTION_BYTES} must be non-negative, got {value}")
    return value


def configure_tokenizer_bounds(tokenizer: object, *, max_length: int = MAX_SEQUENCE_TOKENS) -> None:
    """Apply truncation so batches can never pad past ``max_length``.

    Truncation is what bounds the batch: BatchLongest pads to the widest item and
    the widest item is capped, so the padded width is ``min(longest, max_length)``.

    Deliberately NOT ``enable_padding(length=max_length)``. Fixed-length padding
    inflates every short text to the full cap — a 20-token finding priced like a
    2048-token document — making the common case ~100x more expensive while still
    appearing bounded. The original defect was the cap being 8192, not the padding
    strategy; lowering the cap fixes it without that cost.
    """
    tokenizer.enable_truncation(max_length=max_length)  # type: ignore[attr-defined]
    tokenizer.enable_padding()  # type: ignore[attr-defined]  # BatchLongest, bounded by truncation


def l2_normalize(matrix: np.ndarray) -> np.ndarray:
    """Row-wise L2 normalization. Zero rows stay zero (no divide-by-zero)."""
    import numpy as np

    arr = np.asarray(matrix, dtype=np.float32)
    if arr.ndim != 2:
        raise ValueError(f"expected a 2D (batch, dim) matrix, got shape {arr.shape}")
    norms = np.linalg.norm(arr, axis=1, keepdims=True)
    norms = np.where(norms == 0.0, 1.0, norms)
    return cast(np.ndarray, (arr / norms).astype(np.float32))


def cls_pool(last_hidden_state: np.ndarray) -> np.ndarray:
    """gte-* pooling: the [CLS] (first) token of each sequence.

    ``(batch, seq, hidden) -> (batch, hidden)``.
    """
    import numpy as np

    arr = np.asarray(last_hidden_state, dtype=np.float32)
    if arr.ndim != 3:
        raise ValueError(f"expected (batch, seq, hidden), got shape {arr.shape}")
    return arr[:, 0, :].astype(np.float32)


def sha256_file(path: Path) -> str:
    """Streaming SHA-256 of a file (handles large binary artifacts)."""
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(_HASH_CHUNK), b""):
            digest.update(chunk)
    return digest.hexdigest()


def verify_artifact(path: Path, expected_sha256: str) -> None:
    """Fail closed on missing or mismatched bytes, reusing only a stat-and-pin cache hit."""
    if not path.is_file():
        raise EmbeddingArtifactError(
            f"embedding artifact not found: {path}",
            path=path,
            kind="missing",
        )
    try:
        stat_result = path.stat()
    except OSError as exc:
        raise EmbeddingArtifactError(
            f"embedding artifact not found: {path}",
            path=path,
            kind="missing",
        ) from exc
    key = _cache_entry(path, expected_sha256, stat_result=stat_result)
    cache_path = _verify_cache_path()
    with _VERIFY_CACHE_LOCK:
        entries = _read_verify_cache(cache_path)
        if key in entries:
            return
        try:
            actual = sha256_file(path)
        except OSError as exc:
            raise EmbeddingArtifactError(
                f"embedding artifact unreadable: {path}: {exc}",
                path=path,
                kind="unreadable",
            ) from exc
        if actual != expected_sha256:
            raise EmbeddingArtifactError(
                f"embedding artifact hash mismatch for {path}: expected {expected_sha256}, got {actual}",
                path=path,
                kind="sha_mismatch",
            )
        updated = [entry for entry in entries if entry.get("realpath") != key["realpath"]]
        updated.append(key)
        _write_verify_cache(cache_path, updated)


@dataclass(frozen=True)
class ArtifactSpec:
    """Pinned location + checksums of the model and tokenizer artifacts."""

    model_path: Path
    tokenizer_path: Path
    model_sha256: str
    tokenizer_sha256: str
    dim: int = EMBEDDING_DIM

    @property
    def revision(self) -> str:
        return canonical_revision(
            schema_version=1,
            model_sha256=self.model_sha256,
            tokenizer_sha256=self.tokenizer_sha256,
            source_repo=MODEL_PIN.source_repo,
            source_revision=MODEL_PIN.source_revision,
            dim=self.dim,
            recipe_version=SUPPORTED_RECIPE_VERSION,
            max_sequence_tokens=MAX_SEQUENCE_TOKENS,
            max_embed_chars=MAX_EMBED_CHARS,
        )

    @property
    def model_id(self) -> str:
        """Persist the original pin under its historical ID and repins under their revision."""
        from workbay_handoff_mcp.embeddings.sidecar import _unversioned_model_revision

        revision = self.revision
        if revision == _unversioned_model_revision(MODEL_ID, self.dim):
            return MODEL_ID
        return f"{MODEL_ID}@{revision}"


_EmbeddingSpec = ArtifactSpec | OpenAIEmbeddingDescriptor


def _provider_spec(env: Mapping[str, str]) -> _EmbeddingSpec | None:
    """Read provider identity and artifact locations without loading a runtime."""
    if _embeddings_disabled(env) or _missing_provider_keys(env):
        return None
    if env.get(ENV_API_URL, "").strip():
        return _api_descriptor_from_env(env)
    artifacts = _artifact_env(env)
    return ArtifactSpec(
        Path(artifacts[ENV_MODEL]).absolute(),
        Path(artifacts[ENV_TOKENIZER]).absolute(),
        artifacts[ENV_MODEL_SHA256],
        artifacts[ENV_TOKENIZER_SHA256],
    )


class EmbeddingProvider:
    """CLS-pooled, L2-normalized gte-base-en-v1.5 embeddings via onnxruntime (CPU).

    Lifetime notes (instrumentation deliverable for the 6.9 GB investigation):

    - ``InferenceSession`` is created **once** in ``_ensure_loaded`` and cached
      with its tokenizer as one loaded state. Subsequent ``embed`` calls reuse
      it; it is **not** recreated per call.
    - ``embeddings.store`` keeps one active provider per MCP server process
      and reuses it for repeated calls with the same configuration.
    - The CPU arena and memory patterns stay enabled. ``RunOptions`` requests
      release of unused CPU arena regions after each inference run. Input
      bounds and pre-flight refusal constrain peak usage.
    """

    def __init__(
        self,
        spec: _EmbeddingSpec,
        *,
        max_attention_bytes: int | None = None,
        embedding_threads: int | None = None,
        arena_shrink: bool | None = None,
    ) -> None:
        self._spec = spec
        self._model_id: str = MODEL_ID
        self._load_lock = threading.Lock()
        self._load_attempt_lock = threading.Lock()
        self._load_attempt: tuple[threading.Event, list[BaseException]] | None = None
        self._loaded_state: tuple[object, object] | None = None
        # Kept as aliases for callers and tests that seed fake loaded providers.
        self._session: object | None = None
        self._tokenizer: object | None = None
        self._run_options: object | None = None
        self._arena_shrink = os.environ.get(ENV_ARENA_SHRINK, "1") != "0" if arena_shrink is None else arena_shrink
        self._max_attention_bytes = DEFAULT_MAX_ATTENTION_BYTES if max_attention_bytes is None else max_attention_bytes
        self._embedding_threads = resolve_embedding_threads() if embedding_threads is None else embedding_threads
        if self._embedding_threads < 1:
            raise ValueError("embedding_threads must be positive")

    @property
    def dim(self) -> int:
        return self._spec.dim

    @property
    def model_id(self) -> str:
        """Model identity used by the sidecar handshake or bound to the store index."""
        return self._model_id

    @property
    def revision(self) -> str:
        """Canonical identity of the configured embedding space, without loading it."""
        return self._spec.revision

    @property
    def model_revision(self) -> str:
        """Expose the same revision through the sidecar's provider interface."""
        return self.revision

    @property
    def index_model_id(self) -> str:
        """Return the persisted vector key for this provider's configuration."""
        return self._spec.model_id

    def _use_index_model_id(self) -> None:
        """Bind this provider to the persisted vector key for its configuration."""
        self._model_id = self.index_model_id

    @property
    def max_attention_bytes(self) -> int:
        return self._max_attention_bytes

    @property
    def embedding_threads(self) -> int:
        """Effective ORT thread cap, exposed for the doctor/runtime probe."""
        return self._embedding_threads

    @property
    def is_loaded(self) -> bool:
        """Whether both the ONNX session and tokenizer are ready for inference."""
        return self._loaded_state is not None

    @classmethod
    def from_env(cls, env: dict[str, str] | None = None) -> EmbeddingProvider | None:
        """Build from the opt-in env configuration, or ``None`` (clean degrade) if unset.

        A URL and model select the API provider. Otherwise the offline provider
        uses explicitly pinned artifact paths or a packaged model directory.
        Provider resolution does not open artifacts or contact the endpoint.
        """
        source = resolve_embedding_env(env)
        spec = _provider_spec(source)
        return None if spec is None else cls._from_spec(spec, source)

    @classmethod
    def _from_spec(cls, spec: _EmbeddingSpec, env: Mapping[str, str]) -> EmbeddingProvider:
        if isinstance(spec, OpenAIEmbeddingDescriptor):
            return OpenAIEmbeddingProvider(
                spec,
                api_key=env.get(ENV_API_KEY, "").strip(),
                timeout_seconds=env.get(ENV_API_TIMEOUT, "").strip() or DEFAULT_API_TIMEOUT_SECONDS,
            )
        return cls(
            spec,
            max_attention_bytes=resolve_max_attention_bytes(env),
            embedding_threads=resolve_embedding_threads(env),
            arena_shrink=env.get(ENV_ARENA_SHRINK, "1") != "0",
        )

    def verify_artifacts(self) -> None:
        """Fail closed if either pinned artifact is absent or hash-mismatched.

        SHA-256 only: never imports onnxruntime/tokenizers and never loads the
        ONNX session, so callers like ``doctor`` can validate the pinned model +
        tokenizer cheaply without paying the inference-runtime import cost.
        Raises :class:`EmbeddingArtifactError` on the first failure.
        """
        spec = self._spec
        assert isinstance(spec, ArtifactSpec)
        verify_artifact(spec.model_path, spec.model_sha256)
        verify_artifact(spec.tokenizer_path, spec.tokenizer_sha256)
        _warn_if_model_is_on_external_volume(spec.model_path)

    def _ensure_loaded_with_timeout(self, *, timeout_seconds: float, timeout_message: str) -> None:
        """Wait for one shared daemon load attempt, bounding each caller's wait."""
        if self._loaded_state is not None:
            return

        with self._load_attempt_lock:
            if self._loaded_state is not None:
                return
            attempt = self._load_attempt
            if attempt is None or attempt[0].is_set():
                completed = threading.Event()
                errors: list[BaseException] = []
                attempt = (completed, errors)
                self._load_attempt = attempt

                def load() -> None:
                    try:
                        self._ensure_loaded()
                    except BaseException as exc:
                        errors.append(exc)
                    finally:
                        completed.set()

                try:
                    threading.Thread(target=load, name="workbay-embedding-load", daemon=True).start()
                except BaseException:
                    self._load_attempt = None
                    raise

        completed, errors = attempt
        if not completed.wait(timeout_seconds):
            raise TimeoutError(timeout_message)
        if errors:
            with self._load_attempt_lock:
                if self._load_attempt is attempt:
                    self._load_attempt = None
            raise errors[0]

    def _ensure_loaded(self) -> None:
        # A timed-out caller leaves its daemon loader running. Keep the lock for
        # the full load so a retry waits for that loader instead of allocating a
        # second ONNX session. The state tuple is published only after both
        # resources are ready, so inference cannot observe a partial load.
        with self._load_lock:
            if self._loaded_state is not None:
                return
            # Retain support for tests and callers that seed the private aliases.
            if self._session is not None and self._tokenizer is not None:
                self._loaded_state = (self._session, self._tokenizer)
                return
            # Fail closed on missing/corrupt artifacts before importing heavy libs.
            self.verify_artifacts()
            spec = self._spec
            assert isinstance(spec, ArtifactSpec)
            try:
                from workbay_handoff_mcp.embeddings.ort_runtime import import_onnxruntime

                ort = import_onnxruntime()
                from tokenizers import Tokenizer
            except ImportError as exc:  # pragma: no cover - only without the embeddings extra
                raise EmbeddingArtifactError(
                    "embeddings runtime missing; install the optional 'embeddings' extra of mcp-workbay-handoff: "
                    "at the workspace root of a WorkBay git checkout, run "
                    "`uv sync --locked --all-packages --extra embeddings`, then run handoff with that "
                    "checkout's .venv (WorkBay members stay workspace-sourced)"
                ) from exc
            session_options = ort.SessionOptions()
            # bench: Decision #50535 (633->208MB RSS, q1 16.8ms)
            session_options.enable_cpu_mem_arena = True
            session_options.enable_mem_pattern = True
            session_options.intra_op_num_threads = self._embedding_threads
            session_options.inter_op_num_threads = 1
            # CPU only; self-contained ONNX graph => no network, no trust_remote_code.
            try:
                # onnxruntime's Fail derives from Exception, not OSError.
                session = ort.InferenceSession(
                    str(spec.model_path),
                    sess_options=session_options,
                    providers=["CPUExecutionProvider"],
                )
            except Exception as exc:
                raise _load_failure(spec.model_path, exc) from exc
            try:
                tokenizer = Tokenizer.from_file(str(spec.tokenizer_path))
            except Exception as exc:
                raise _load_failure(spec.tokenizer_path, exc) from exc
            configure_tokenizer_bounds(tokenizer, max_length=MAX_SEQUENCE_TOKENS)
            run_options = None
            if self._arena_shrink and hasattr(ort, "RunOptions"):
                # Check once per session. Lightweight session doubles may expose only the two-argument signature.
                try:
                    inspect.signature(session.run).bind(None, {}, run_options=None)
                except (AttributeError, TypeError, ValueError):
                    pass
                else:
                    run_options = ort.RunOptions()
                    run_options.add_run_config_entry("memory.enable_memory_arena_shrinkage", "cpu:0")
            # Keep the private aliases in sync for compatibility, then publish
            # the fully initialized runtime with one assignment.
            self._session = session
            self._tokenizer = tokenizer
            self._run_options = run_options
            self._loaded_state = (session, tokenizer)

    def _preflight_or_raise(self, batch: int, seq: int, *, max_attention_bytes: int | None = None) -> None:
        ceiling = self._max_attention_bytes
        if max_attention_bytes is not None:
            ceiling = min(ceiling, max_attention_bytes)
        estimated = estimate_attention_bytes(batch, seq)
        if seq > MAX_SEQUENCE_TOKENS or estimated > ceiling:
            raise EmbeddingBudgetExceeded(
                estimated_bytes=estimated,
                ceiling_bytes=ceiling,
                batch=batch,
                seq=seq,
            )

    def _embed_sub_batch(self, texts: list[str], *, max_attention_bytes: int | None = None) -> np.ndarray:
        """Run inference for one sub-batch (already character-capped)."""
        import numpy as np

        self._ensure_loaded()
        loaded_state = self._loaded_state
        assert loaded_state is not None  # _ensure_loaded set the complete state
        session, tokenizer = loaded_state

        encodings = tokenizer.encode_batch(texts)  # type: ignore[attr-defined]
        input_ids = np.array([enc.ids for enc in encodings], dtype=np.int64)
        attention_mask = np.array([enc.attention_mask for enc in encodings], dtype=np.int64)
        # Check the token cap and attention budget on the actual padded shape
        # before inference. Worst-case token pricing would refuse ordinary work.
        batch, seq = input_ids.shape
        self._preflight_or_raise(batch, seq, max_attention_bytes=max_attention_bytes)
        # Supply only the inputs the exported graph actually declares (gte v1.5
        # may or may not take token_type_ids depending on the export).
        candidates = {
            "input_ids": input_ids,
            "attention_mask": attention_mask,
            "token_type_ids": np.zeros_like(input_ids),
        }
        declared = {spec.name for spec in session.get_inputs()}  # type: ignore[attr-defined]
        feed = {name: value for name, value in candidates.items() if name in declared}
        run = session.run  # type: ignore[attr-defined]
        if self._run_options is None:
            outputs = run(None, feed)
        else:
            outputs = run(None, feed, run_options=self._run_options)
        pooled = cls_pool(np.asarray(outputs[0], dtype=np.float32))
        # The hash pin guarantees bytes, not hidden size — fail loud on a model
        # whose width != the contracted dim rather than emitting mis-width vectors.
        if pooled.shape[1] != self._spec.dim:
            raise EmbeddingArtifactError(f"model hidden size {pooled.shape[1]} != expected dim {self._spec.dim}")
        return l2_normalize(pooled)

    def embed(self, texts: list[str], *, max_attention_bytes: int | None = None) -> np.ndarray:
        """Return ``(len(texts), dim)`` float32, L2-normalized embeddings.

        Texts are character-capped, then processed in fixed-size sub-batches.
        A caller ceiling can tighten the configured attention ceiling. When a
        sub-batch exceeds the effective ceiling, retry its halves down to one
        item. A single over-ceiling item still raises.
        Raises ``EmbeddingArtifactError`` if the artifact/runtime is unavailable,
        or ``EmbeddingBudgetExceeded`` if a sub-batch would exceed the attention
        ceiling.
        """
        import numpy as np

        if not texts:
            return np.zeros((0, self._spec.dim), dtype=np.float32)
        capped = [truncate_embed_text(t) for t in texts]
        parts: list[np.ndarray] = []
        embed_sub_batch = self._embed_sub_batch
        if max_attention_bytes is not None:
            embed_sub_batch = partial(embed_sub_batch, max_attention_bytes=max_attention_bytes)

        def embed_adaptively(chunk: list[str]) -> np.ndarray:
            try:
                return embed_sub_batch(chunk)
            except EmbeddingBudgetExceeded:
                if len(chunk) == 1:
                    raise
                midpoint = len(chunk) // 2
                return np.vstack((embed_adaptively(chunk[:midpoint]), embed_adaptively(chunk[midpoint:])))

        for start in range(0, len(capped), EMBED_SUB_BATCH_SIZE):
            chunk = capped[start : start + EMBED_SUB_BATCH_SIZE]
            parts.append(embed_adaptively(chunk))
        return np.vstack(parts)

    def embed_with_budget_isolation(self, texts: list[str]) -> EmbeddingBatchOutcome:
        """Embed every row that fits and report over-ceiling singleton positions.

        Backfill uses this partial-result surface so successful adaptive halves
        survive a later singleton refusal. Each input is either completed once
        or reported over ceiling once; non-budget failures still propagate.
        """
        import numpy as np

        if not texts:
            return EmbeddingBatchOutcome(
                vectors=np.zeros((0, self._spec.dim), dtype=np.float32),
                completed_indexes=(),
                over_ceiling_indexes=(),
            )

        capped = [truncate_embed_text(text) for text in texts]
        completed_indexes: list[int] = []
        over_ceiling_indexes: list[int] = []
        completed_vectors: list[np.ndarray] = []

        def embed_adaptively(chunk: list[str], start: int) -> None:
            try:
                vectors = self._embed_sub_batch(chunk)
            except EmbeddingBudgetExceeded:
                if len(chunk) == 1:
                    over_ceiling_indexes.append(start)
                    return
                midpoint = len(chunk) // 2
                embed_adaptively(chunk[:midpoint], start)
                embed_adaptively(chunk[midpoint:], start + midpoint)
                return

            if vectors.shape[0] != len(chunk):
                raise RuntimeError(
                    f"provider returned unexpected batch size {vectors.shape[0]} for adaptive chunk of {len(chunk)}"
                )
            completed_indexes.extend(range(start, start + len(chunk)))
            completed_vectors.extend(vectors)

        for start in range(0, len(capped), EMBED_SUB_BATCH_SIZE):
            embed_adaptively(capped[start : start + EMBED_SUB_BATCH_SIZE], start)

        vectors = np.vstack(completed_vectors) if completed_vectors else np.zeros((0, self._spec.dim), dtype=np.float32)
        return EmbeddingBatchOutcome(
            vectors=vectors,
            completed_indexes=tuple(completed_indexes),
            over_ceiling_indexes=tuple(over_ceiling_indexes),
        )


def _api_descriptor_from_env(env: Mapping[str, str]) -> OpenAIEmbeddingDescriptor:
    try:
        url = urlsplit(env[ENV_API_URL].strip())
        port = url.port
    except ValueError:
        raise ValueError(f"{ENV_API_URL} must be a valid HTTP(S) embeddings URL") from None
    if (
        url.scheme not in ("http", "https")
        or not url.hostname
        or url.username is not None
        or port == 0
        or url.query
        or url.fragment
    ):
        raise ValueError(f"{ENV_API_URL} must be a valid HTTP(S) embeddings URL")
    path = url.path.rstrip("/")
    if path.endswith("/v1"):
        path += "/embeddings"
    elif not path:
        path = "/v1/embeddings"
    elif not path.endswith("/v1/embeddings"):
        raise ValueError(f"{ENV_API_URL} must point to /v1/embeddings or its base URL")

    try:
        dim = int(env.get(ENV_API_DIM, "").strip() or EMBEDDING_DIM)
    except ValueError:
        raise ValueError(f"{ENV_API_DIM} must be a positive integer") from None
    if dim <= 0:
        raise ValueError(f"{ENV_API_DIM} must be a positive integer")
    return OpenAIEmbeddingDescriptor(url._replace(path=path).geturl(), env[ENV_API_MODEL].strip(), dim)


class OpenAIEmbeddingProvider(EmbeddingProvider):
    """POST to an already-running endpoint with one deadline for the full batch.

    Set WORKBAY_HANDOFF_EMBEDDING_API_DIM for models whose native width differs
    from 768. The width is declared up front for the sidecar and checked on every
    response. The API key is optional and is sent only as a bearer header. The
    request deadline defaults to 5 seconds and is capped at 60 seconds.
    """

    def __init__(
        self,
        descriptor: OpenAIEmbeddingDescriptor,
        *,
        api_key: str = "",
        timeout_seconds: float | str = DEFAULT_API_TIMEOUT_SECONDS,
    ) -> None:
        super().__init__(descriptor, embedding_threads=1)
        self._model_id = descriptor.model_id
        self._model = descriptor.model
        self._max_embed_chars = descriptor.max_embed_chars
        self._endpoint = urlsplit(descriptor.url)
        self._api_key = api_key
        self._timeout_seconds = min(
            validate_timeout_seconds(timeout_seconds, name=ENV_API_TIMEOUT), MAX_API_TIMEOUT_SECONDS
        )
        self._request_lock = threading.Lock()
        self._observation_lock = threading.Lock()
        self._last_request: tuple[float, bool] | None = None

    @property
    def is_loaded(self) -> bool:
        """The API backend requires no local runtime initialization."""
        return True

    def runtime_observation_state(self, *, freshness_window_s: float) -> Literal["ready", "unavailable", "unknown"]:
        """Report the last completed request without contacting the endpoint."""
        observation = self._last_request
        if observation is None:
            return "unknown"
        observed_at, succeeded = observation
        if not succeeded:
            return "unavailable"
        return "ready" if time.monotonic() - observed_at <= freshness_window_s else "unknown"

    def _record_request_result(self, completed_at: float, succeeded: bool) -> None:
        with self._observation_lock:
            if self._last_request is None or completed_at >= self._last_request[0]:
                self._last_request = (completed_at, succeeded)

    def verify_artifacts(self) -> None:
        """Endpoint configuration was validated at construction."""

    def _ensure_loaded(self) -> None:
        """The endpoint owns model loading."""

    def _request(self, texts: list[str], deadline: float) -> np.ndarray:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise TimeoutError
        endpoint = self._endpoint
        connection_type = http.client.HTTPSConnection if endpoint.scheme == "https" else http.client.HTTPConnection
        headers = {"Content-Type": "application/json", "Accept": "application/json"}
        if self._api_key:
            headers["Authorization"] = f"Bearer {self._api_key}"
        body = json.dumps({"model": self._model, "input": texts}).encode("utf-8")
        try:
            with closing(connection_type(endpoint.hostname or "", endpoint.port, timeout=remaining)) as connection:
                connection.request("POST", endpoint.path, body=body, headers=headers)
                with connection.getresponse() as response:
                    if response.status != 200:
                        raise EmbeddingAPIError(f"embedding API returned HTTP {response.status}", kind="api_http_error")
                    payload = response.read(_MAX_API_RESPONSE_BYTES + 1)
        except TimeoutError:
            raise
        except (OSError, http.client.HTTPException, ValueError):
            raise EmbeddingAPIError("embedding API request failed", kind="api_transport_error") from None
        return self._decode_vectors(payload, len(texts))

    def _decode_vectors(self, payload: bytes, batch_size: int) -> np.ndarray:
        import numpy as np

        try:
            if len(payload) > _MAX_API_RESPONSE_BYTES:
                raise ValueError
            rows = json.loads(payload)["data"]
            if not isinstance(rows, list) or len(rows) != batch_size:
                raise ValueError
            vectors: dict[int, list[float]] = {}
            for row in rows:
                index, vector = row["index"], row["embedding"]
                if type(index) is not int or not 0 <= index < batch_size or index in vectors:
                    raise ValueError
                if not isinstance(vector, list) or len(vector) != self.dim:
                    raise ValueError
                if any(type(value) not in (int, float) for value in vector):
                    raise ValueError
                vectors[index] = vector
            matrix = np.asarray([vectors[index] for index in range(batch_size)], dtype=np.float64)
            if not np.isfinite(matrix).all():
                raise ValueError
        except (ValueError, TypeError, KeyError, OverflowError, RecursionError):
            raise EmbeddingAPIError(
                f"embedding API returned invalid vectors (expected {batch_size} x {self.dim})",
                kind="api_invalid_response",
            ) from None
        # Scale before float32 normalization so extreme finite values cannot overflow its norm.
        scale = np.max(np.abs(matrix), axis=1, keepdims=True)
        return l2_normalize(matrix / np.where(scale == 0, 1.0, scale))

    def embed(self, texts: list[str], *, max_attention_bytes: int | None = None) -> np.ndarray:
        """Request vectors from an endpoint that manages its own attention budget."""
        import numpy as np

        if not texts:
            return np.empty((0, self.dim), dtype=np.float32)
        deadline = time.monotonic() + self._timeout_seconds
        completed_at = deadline

        def request_batch() -> np.ndarray:
            nonlocal completed_at
            # Bound the number of workers that can remain in DNS or a socket
            # operation after their caller's deadline has expired.
            if not self._request_lock.acquire(blocking=False):
                raise EmbeddingAPIError("embedding API request already in flight", kind="api_busy")
            try:
                return np.vstack(
                    [
                        self._request(
                            [
                                truncate_embed_text(text, self._max_embed_chars)
                                for text in texts[start : start + EMBED_SUB_BATCH_SIZE]
                            ],
                            deadline,
                        )
                        for start in range(0, len(texts), EMBED_SUB_BATCH_SIZE)
                    ]
                )
            finally:
                completed_at = time.monotonic()
                self._request_lock.release()

        try:
            vectors = run_with_daemon_timeout(request_batch, timeout_seconds=self._timeout_seconds)
        except TimeoutError:
            self._record_request_result(min(completed_at, deadline), False)
            raise EmbeddingAPIError("embedding API request timed out", kind="api_timeout") from None
        except EmbeddingAPIError as exc:
            if exc.kind != "api_busy":
                self._record_request_result(completed_at, False)
            raise
        self._record_request_result(completed_at, True)
        return vectors

    def embed_with_budget_isolation(self, texts: list[str]) -> EmbeddingBatchOutcome:
        return EmbeddingBatchOutcome(self.embed(texts), tuple(range(len(texts))), ())


@dataclass(frozen=True)
class EmbeddingProviderProbe:
    """Local artifact verification or API configuration, without loading a model."""

    provider: EmbeddingProvider | None
    reason: str | None
    path: Path | None = None
    missing_keys: tuple[str, ...] = ()
    error: str | None = None


def probe_embedding_provider(
    env: Mapping[str, str] | None = None,
) -> EmbeddingProviderProbe:
    """Shared CLI/doctor probe: from_env → verify_artifacts → typed reason.

    Reasons: ``disabled``, ``unconfigured``, ``artifact_missing``,
    ``artifact_sha_mismatch``, ``artifact_unreadable``. ``reason is None``
    means the provider is ready for index selection by ``model_id``.
    API reachability is checked on embed.
    """
    env_dict = resolve_embedding_env(env)
    unavailable = embedding_unavailable_reason(env_dict)
    if unavailable == "disabled":
        return EmbeddingProviderProbe(None, "disabled")
    if unavailable == "unconfigured":
        return EmbeddingProviderProbe(None, "unconfigured", missing_keys=_missing_provider_keys(env_dict))
    provider = EmbeddingProvider.from_env(env_dict)
    if provider is None:
        return EmbeddingProviderProbe(None, "unconfigured")
    try:
        provider.verify_artifacts()
    except EmbeddingArtifactError as exc:
        error = f"{type(exc).__name__}: {exc}"
        kind = getattr(exc, "kind", None)
        path = getattr(exc, "path", None)
        if kind == "missing" or (kind is None and "not found" in str(exc)):
            return EmbeddingProviderProbe(None, "artifact_missing", path=path, error=error)
        if kind == "sha_mismatch" or (kind is None and "hash mismatch" in str(exc)):
            return EmbeddingProviderProbe(None, "artifact_sha_mismatch", path=path, error=error)
        return EmbeddingProviderProbe(None, "artifact_unreadable", path=path, error=error)
    except Exception as exc:  # noqa: BLE001 — fail closed on any artifact probe
        return EmbeddingProviderProbe(None, "artifact_unreadable", error=f"{type(exc).__name__}: {exc}")
    provider._use_index_model_id()
    return EmbeddingProviderProbe(provider, None)
