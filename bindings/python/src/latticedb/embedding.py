"""
Embedding utilities for Lattice Python bindings.

Provides hash-based embeddings (built-in, no external service), offline local
embedding adapters (FastEmbed, sentence-transformers, or custom callables),
and an HTTP embedding client for services like Ollama and OpenAI.
"""

from __future__ import annotations

import ctypes
import os
from ctypes import POINTER, byref, c_bool, c_char_p, c_size_t, c_uint16, c_uint32, c_void_p
from dataclasses import dataclass
from enum import IntEnum
from typing import TYPE_CHECKING, Any, Callable, List, Optional, Sequence, Union, cast

if TYPE_CHECKING:
    import numpy as np
    from numpy.typing import NDArray

from latticedb._bindings import (
    LATTICE_ERROR_UNSUPPORTED,
    EmbeddingConfig,
    LatticeUnsupportedError,
    check_error,
    get_lib,
)

_PRESET_384_ALIASES = frozenset(
    {
        "",
        "default",
        "bge-small",
        "bge-small-en-v1.5",
        "baai/bge-small-en-v1.5",
        "bge-small-q8_0",
        "bge-small-f16",
        "bge-small-en-v1.5-f16",
        "minilm",
        "all-minilm-l6-v2",
        "sentence-transformers/all-minilm-l6-v2",
        "minilm-l6-v2",
        "ms-marco-minilm",
        "ms-marco-minilm-l-6-v2",
        "reranker",
    }
)


@dataclass(frozen=True)
class NativeEmbedModelInfo:
    """Resolved metadata for a native GGUF embedding model."""

    dimensions: int
    backend: str
    path: str

SingleEmbedFn = Callable[[str], Union["NDArray[np.float32]", Sequence[float]]]
BatchEmbedFn = Callable[
    [Sequence[str]],
    Sequence[Union["NDArray[np.float32]", Sequence[float]]],
]


class EmbeddingApiFormat(IntEnum):
    """API format for HTTP embedding services."""

    OLLAMA = 0
    OPENAI = 1


def hash_embed(text: str, dimensions: int = 128) -> np.ndarray:
    """Generate a hash embedding for text (built-in, no external service).

    Args:
        text: The text to embed.
        dimensions: Number of embedding dimensions (default 128).

    Returns:
        A float32 numpy array of the specified dimensions.
    """
    lib = get_lib()
    import numpy as np

    encoded = text.encode("utf-8")

    vector_out = POINTER(ctypes.c_float)()
    dims_out = c_uint32()

    rc = lib._lib.lattice_hash_embed(
        encoded,
        c_size_t(len(encoded)),
        c_uint16(dimensions),
        byref(vector_out),
        byref(dims_out),
    )
    check_error(rc)

    try:
        result = np.ctypeslib.as_array(vector_out, shape=(dims_out.value,)).copy()
    finally:
        lib._lib.lattice_hash_embed_free(vector_out, dims_out)

    return cast(np.ndarray, result)


def native_embed_info(
    model: Optional[str] = None,
    *,
    pull: bool = True,
) -> NativeEmbedModelInfo:
    """Inspect or pre-pull a local GGUF embedding model via ``liblattice``."""
    lib = get_lib()
    if not lib._has_local_embed:
        raise LatticeUnsupportedError(
            "lattice_local_embed_info is not available in the loaded liblattice",
            LATTICE_ERROR_UNSUPPORTED,
        )

    model_bytes = model.encode("utf-8") if model else None
    dims_out = c_uint32()
    backend_ptr = c_void_p()
    path_ptr = c_void_p()

    rc = lib._lib.lattice_local_embed_info(
        model_bytes,
        c_bool(pull),
        byref(dims_out),
        byref(backend_ptr),
        byref(path_ptr),
    )
    check_error(rc)

    backend_str = ""
    path_str = ""
    try:
        if backend_ptr.value:
            backend_str = ctypes.string_at(backend_ptr.value).decode("utf-8")
        if path_ptr.value:
            path_str = ctypes.string_at(path_ptr.value).decode("utf-8")
    finally:
        if backend_ptr.value:
            lib._lib.lattice_free_string(ctypes.cast(backend_ptr, c_char_p))
        if path_ptr.value:
            lib._lib.lattice_free_string(ctypes.cast(path_ptr, c_char_p))

    return NativeEmbedModelInfo(
        dimensions=int(dims_out.value),
        backend=backend_str,
        path=path_str,
    )


def native_embed(text: str, model: Optional[str] = None) -> np.ndarray:
    """Generate an embedding locally via LatticeDB's native GGUF BERT engine.

    Runs directly inside ``liblattice`` using Apple Accelerate AMX, Apple Metal GPU,
    or cross-platform SIMD with automatic SHA-256 verified model caching
    (``"bge-small"`` by default).
    """
    lib = get_lib()
    if not lib._has_local_embed:
        raise LatticeUnsupportedError(
            "lattice_local_embed is not available in the loaded liblattice",
            LATTICE_ERROR_UNSUPPORTED,
        )
    import numpy as np

    encoded = text.encode("utf-8")
    model_bytes = model.encode("utf-8") if model else None
    vector_out = POINTER(ctypes.c_float)()
    dims_out = c_uint32()

    rc = lib._lib.lattice_local_embed(
        encoded,
        c_size_t(len(encoded)),
        model_bytes,
        byref(vector_out),
        byref(dims_out),
    )
    check_error(rc)

    try:
        result = np.ctypeslib.as_array(vector_out, shape=(dims_out.value,)).copy()
    finally:
        lib._lib.lattice_hash_embed_free(vector_out, dims_out)

    return cast(np.ndarray, result)


def native_embed_batch(
    texts: Sequence[str],
    model: Optional[str] = None,
) -> List[np.ndarray]:
    """Embed a batch of strings in one native GGUF forward pass."""
    if not texts:
        return []
    lib = get_lib()
    if not lib._has_local_embed:
        raise LatticeUnsupportedError(
            "lattice_local_embed_batch is not available in the loaded liblattice",
            LATTICE_ERROR_UNSUPPORTED,
        )
    import numpy as np

    count = len(texts)
    encoded_list = [t.encode("utf-8") for t in texts]
    c_ptrs = (c_char_p * count)(*encoded_list)
    c_lens = (c_size_t * count)(*(len(b) for b in encoded_list))
    model_bytes = model.encode("utf-8") if model else None

    vectors_out = POINTER(ctypes.c_float)()
    dims_out = c_uint32()

    rc = lib._lib.lattice_local_embed_batch(
        c_ptrs,
        c_lens,
        c_size_t(count),
        model_bytes,
        byref(vectors_out),
        byref(dims_out),
    )
    check_error(rc)

    dims = int(dims_out.value)
    total = count * dims
    try:
        mat = np.ctypeslib.as_array(vectors_out, shape=(count, dims)).copy()
    finally:
        lib._lib.lattice_hash_embed_free(vectors_out, c_uint32(total))

    return [cast(np.ndarray, np.ascontiguousarray(mat[i], dtype=np.float32)) for i in range(count)]


def native_rerank(
    query: str,
    docs: Sequence[str],
    model: Optional[str] = None,
) -> List[float]:
    """Score candidate documents against ``query`` in ``[0.0, 1.0]`` locally.

    Uses LatticeDB's native GGUF cross-encoder sequence-classification engine
    (Apple Accelerate AMX / Metal GPU / SIMD), falling back cleanly to bi-encoder
    cosine similarity when ``model`` points to a bi-encoder GGUF.
    """
    if not docs:
        return []
    lib = get_lib()
    if not getattr(lib, "_has_local_rerank", False):
        raise LatticeUnsupportedError(
            "lattice_local_rerank is not available in the loaded liblattice",
            LATTICE_ERROR_UNSUPPORTED,
        )

    count = len(docs)
    query_bytes = query.encode("utf-8")
    encoded_docs = [d.encode("utf-8") for d in docs]
    c_ptrs = (c_char_p * count)(*encoded_docs)
    c_lens = (c_size_t * count)(*(len(b) for b in encoded_docs))
    model_bytes = model.encode("utf-8") if model else None
    scores_out = (ctypes.c_float * count)()

    rc = lib._lib.lattice_local_rerank(
        query_bytes,
        c_size_t(len(query_bytes)),
        c_ptrs,
        c_lens,
        c_size_t(count),
        model_bytes,
        scores_out,
    )
    check_error(rc)
    return [float(scores_out[i]) for i in range(count)]


class EmbeddingClient:
    """HTTP embedding client for services like Ollama and OpenAI.

    ``endpoint`` is the full URL each request is POSTed to; nothing is
    appended to it. For Ollama that is ``http://localhost:11434/api/embeddings``,
    for OpenAI ``https://api.openai.com/v1/embeddings``.

    Example:
        with EmbeddingClient("http://localhost:11434/api/embeddings") as client:
            vec = client.embed("hello world")
    """

    def __init__(
        self,
        endpoint: str,
        model: str = "nomic-embed-text",
        *,
        api_format: EmbeddingApiFormat = EmbeddingApiFormat.OLLAMA,
        api_key: Optional[str] = None,
        timeout_ms: int = 0,
    ):
        self._handle = c_void_p()
        self._lib: Any = None
        self._lib = get_lib()

        config = EmbeddingConfig()
        # Keep references alive for the duration of the C call
        self._endpoint_bytes = endpoint.encode("utf-8")
        self._model_bytes = model.encode("utf-8")
        self._api_key_bytes = api_key.encode("utf-8") if api_key else None

        config.endpoint = self._endpoint_bytes
        config.model = self._model_bytes
        config.api_format = int(api_format)
        config.api_key = self._api_key_bytes
        config.timeout_ms = timeout_ms

        rc = self._lib._lib.lattice_embedding_client_create(
            byref(config),
            byref(self._handle),
        )
        check_error(rc)

    def embed(self, text: str) -> np.ndarray:
        """Generate an embedding for text via the HTTP service.

        Args:
            text: The text to embed.

        Returns:
            A float32 numpy array.
        """
        import numpy as np

        encoded = text.encode("utf-8")

        vector_out = POINTER(ctypes.c_float)()
        dims_out = c_uint32()

        rc = self._lib._lib.lattice_embedding_client_embed(
            self._handle,
            encoded,
            c_size_t(len(encoded)),
            byref(vector_out),
            byref(dims_out),
        )
        check_error(rc)

        try:
            result = np.ctypeslib.as_array(vector_out, shape=(dims_out.value,)).copy()
        finally:
            self._lib._lib.lattice_hash_embed_free(vector_out, dims_out)

        return cast(np.ndarray, result)

    def close(self) -> None:
        """Free the underlying C client."""
        if self._handle and self._lib is not None:
            self._lib._lib.lattice_embedding_client_free(self._handle)
            self._handle = c_void_p()

    def __enter__(self) -> "EmbeddingClient":
        return self

    def __exit__(self, *args: Any) -> None:
        self.close()

    def __del__(self) -> None:
        self.close()


class LocalEmbedder:
    """Zero-dependency local embedding engine & adapter for offline vector pipelines.

    Defaults to ``backend="native"`` (LatticeDB's built-in GGUF BERT engine powered by
    Apple Accelerate AMX, Apple Metal GPU, or cross-platform SIMD with automatic
    ``bge-small`` downloading and SHA-256 caching — zero external Python ML packages required).

    Also supports:
    - ``backend="fastembed"`` (lazy import of ``fastembed.TextEmbedding``)
    - ``backend="sentence-transformers"`` (lazy import of ``sentence_transformers``)
    - ``backend="hash"`` (built-in deterministic ``hash_embed``)
    - Custom ``embed_fn`` (``str -> vector``) or ``batch_fn`` (``Sequence[str] -> vectors``)
    """

    def __init__(
        self,
        *,
        backend: Optional[str] = None,
        model: Optional[str] = None,
        dimensions: Optional[int] = None,
        embed_fn: Optional[SingleEmbedFn] = None,
        batch_fn: Optional[BatchEmbedFn] = None,
        normalize: bool = False,
    ) -> None:
        if dimensions is not None and dimensions <= 0:
            raise ValueError("dimensions must be positive")

        if embed_fn is not None or batch_fn is not None:
            if backend is not None:
                raise ValueError("backend cannot be combined with embed_fn or batch_fn")
            self._backend = "custom"
        else:
            self._backend = (backend or "native").lower()

        if self._backend not in (
            "custom",
            "native",
            "fastembed",
            "sentence-transformers",
            "hash",
        ):
            raise ValueError(
                f"Unsupported LocalEmbedder backend {self._backend!r}; expected "
                "'native', 'fastembed', 'sentence-transformers', 'hash', "
                "or custom embed_fn/batch_fn"
            )

        self._model_name = model
        resolved_dims = dimensions
        if resolved_dims is None:
            if self._backend == "hash":
                resolved_dims = 128
            elif self._backend == "native":
                try:
                    info = native_embed_info(self._model_name, pull=False)
                    resolved_dims = info.dimensions
                except Exception:
                    effective = (
                        self._model_name
                        or os.environ.get("LATTICE_EMBED_MODEL", "")
                        or "bge-small"
                    ).strip().lower()
                    if effective in _PRESET_384_ALIASES:
                        resolved_dims = 384

        self._dimensions = resolved_dims
        self._embed_fn = embed_fn
        self._batch_fn = batch_fn
        self._normalize = normalize
        self._model: Any = None

    @property
    def dimensions(self) -> Optional[int]:
        """Known vector dimensionality, or ``None`` until the first embedding runs."""
        return self._dimensions

    def _postprocess(self, raw: Any) -> np.ndarray:
        import numpy as np

        arr = np.ascontiguousarray(raw, dtype=np.float32).reshape(-1)
        if self._dimensions is None:
            self._dimensions = int(arr.shape[0])
        elif int(arr.shape[0]) != self._dimensions:
            raise ValueError(
                f"Embedder produced {arr.shape[0]} dimensions, expected {self._dimensions}"
            )
        if self._normalize:
            norm = float(np.linalg.norm(arr))
            if norm > 0.0:
                arr = np.ascontiguousarray(arr / norm, dtype=np.float32)
        return cast(np.ndarray, arr)

    def _ensure_model(self) -> Any:
        if self._model is not None:
            return self._model
        if self._backend == "fastembed":
            try:
                from fastembed import TextEmbedding  # type: ignore[import-not-found]
            except ImportError as exc:
                raise ImportError(
                    "fastembed is not installed; install it with `pip install fastembed` "
                    "or pass backend='hash' / a custom embed_fn"
                ) from exc
            model_name = self._model_name or "BAAI/bge-small-en-v1.5"
            self._model = TextEmbedding(model_name=model_name)
            return self._model
        if self._backend == "sentence-transformers":
            try:
                from sentence_transformers import (  # type: ignore[import-not-found]
                    SentenceTransformer,
                )
            except ImportError as exc:
                raise ImportError(
                    "sentence-transformers is not installed; install it with "
                    "`pip install sentence-transformers` or pass backend='hash' / a custom embed_fn"
                ) from exc
            model_name = self._model_name or "all-MiniLM-L6-v2"
            self._model = SentenceTransformer(model_name)
            return self._model
        return None

    def embed(self, text: str) -> np.ndarray:
        """Embed a single string into a contiguous ``float32`` numpy vector."""
        return self.embed_batch([text])[0]

    def embed_batch(self, texts: Sequence[str]) -> List[np.ndarray]:
        """Embed a batch of strings into contiguous ``float32`` numpy vectors."""
        if not texts:
            return []

        if self._backend == "hash":
            dims = self._dimensions or 128
            return [self._postprocess(hash_embed(t, dimensions=dims)) for t in texts]

        if self._backend == "native":
            raw_vecs = native_embed_batch(texts, model=self._model_name)
            return [self._postprocess(v) for v in raw_vecs]

        if self._backend == "custom":
            if self._batch_fn is not None:
                raw_batch = self._batch_fn(texts)
                return [self._postprocess(item) for item in raw_batch]
            assert self._embed_fn is not None
            return [self._postprocess(self._embed_fn(t)) for t in texts]

        model = self._ensure_model()
        if self._backend == "fastembed":
            vectors = list(model.embed(list(texts)))
            return [self._postprocess(v) for v in vectors]

        # sentence-transformers
        encoded = model.encode(list(texts), convert_to_numpy=True)
        return [self._postprocess(encoded[i]) for i in range(len(texts))]

    def __call__(self, text: str) -> np.ndarray:
        return self.embed(text)
