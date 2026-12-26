"""
Embedding utilities for Lattice Python bindings.

Provides hash-based embeddings (built-in, no external service), offline local
embedding adapters (FastEmbed, sentence-transformers, or custom callables),
and an HTTP embedding client for services like Ollama and OpenAI.
"""

from __future__ import annotations

import ctypes
from ctypes import POINTER, byref, c_size_t, c_uint16, c_uint32, c_void_p
from enum import IntEnum
from typing import TYPE_CHECKING, Any, Callable, List, Optional, Sequence, Union, cast

if TYPE_CHECKING:
    import numpy as np
    from numpy.typing import NDArray

from latticedb._bindings import (
    EmbeddingConfig,
    check_error,
    get_lib,
)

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
    """Zero-hard-dependency local embedding adapter for offline vector pipelines.

    Supports:
    - ``backend="fastembed"`` (lazy import of ``fastembed.TextEmbedding``)
    - ``backend="sentence-transformers"`` (lazy import of ``sentence_transformers``)
    - ``backend="hash"`` (built-in native deterministic ``hash_embed``)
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
            self._backend = (backend or "fastembed").lower()

        if self._backend not in ("custom", "fastembed", "sentence-transformers", "hash"):
            raise ValueError(
                f"Unsupported LocalEmbedder backend {self._backend!r}; expected "
                "'fastembed', 'sentence-transformers', 'hash', or custom embed_fn/batch_fn"
            )

        self._model_name = model
        self._dimensions = dimensions if dimensions is not None else (128 if self._backend == "hash" else None)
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
