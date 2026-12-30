"""Declarative property-to-vector auto-embedding pipeline built on ChangefeedWorker."""

from __future__ import annotations

from typing import TYPE_CHECKING, Callable, Iterable, List, Optional, Sequence, Set, Union

from latticedb._bindings import LatticeNotFoundError, LatticeUnsupportedError
from latticedb.embedding import EmbeddingClient, LocalEmbedder, hash_embed
from latticedb.transaction import Transaction
from latticedb.types import Span, StreamRecord
from latticedb.worker import ChangefeedWorker

if TYPE_CHECKING:
    import numpy as np
    from numpy.typing import NDArray

    from latticedb.database import Database

EmbedCallable = Callable[[str], Union["NDArray[np.float32]", Sequence[float]]]


class AutoEmbedder:
    """Reactive and backfill pipeline keeping a node vector property synced with text properties.

    Builds on :class:`ChangefeedWorker` with ``ignore_properties=[vector_property]`` so
    vector writes committed by the pipeline never re-trigger embedding feedback loops.
    """

    def __init__(
        self,
        db: "Database",
        label: str,
        source_property: Union[str, Sequence[str]],
        *,
        vector_property: str = "embedding",
        dimensions: Optional[int] = None,
        embedder: Optional[Union[EmbedCallable, EmbeddingClient, LocalEmbedder]] = None,
        metric: str = "cosine",
        m: Optional[int] = None,
        ef_construction: Optional[int] = None,
        ensure_index: bool = True,
        separator: str = "\n\n",
        consumer: Optional[str] = None,
        batch_size: int = 100,
        poll_timeout_ms: int = 250,
        on_trimmed: str = "error",
        on_error: Optional[Callable[[Exception], None]] = None,
    ) -> None:
        if not label:
            raise ValueError("label must be a non-empty string")
        if isinstance(source_property, str):
            if not source_property:
                raise ValueError("source_property must be a non-empty string")
            sources = [source_property]
        else:
            sources = [p for p in source_property if p]
            if not sources:
                raise ValueError("source_property sequence must contain at least one property")
        if not vector_property:
            raise ValueError("vector_property must be a non-empty string")
        resolved_dims = dimensions
        if resolved_dims is None and isinstance(embedder, LocalEmbedder):
            resolved_dims = embedder.dimensions
        if resolved_dims is None:
            resolved_dims = 128
        if resolved_dims <= 0:
            raise ValueError("dimensions must be positive")

        self._db = db
        self._label = label
        self._source_properties: List[str] = sources
        self._source_set: Set[str] = set(sources)
        self._vector_property = vector_property
        self._dimensions = resolved_dims
        self._separator = separator
        self._embed_count = 0
        self._batch_embedder: Optional[LocalEmbedder] = None

        if embedder is None:
            dims = resolved_dims
            self._embed_fn: EmbedCallable = lambda text: hash_embed(text, dimensions=dims)
        elif isinstance(embedder, EmbeddingClient):
            client = embedder
            self._embed_fn = lambda text: client.embed(text)
        elif isinstance(embedder, LocalEmbedder):
            self._batch_embedder = embedder
            self._embed_fn = embedder.embed
        else:
            self._embed_fn = embedder

        if ensure_index and not db.has_node_vector_index(label, vector_property):
            db.create_node_vector_index(
                label,
                vector_property,
                dimensions=resolved_dims,
                metric=metric,
                m=m or 0,
                ef_construction=ef_construction or 0,
            )

        consumer_name = consumer or f"__auto_embed:{label}:{vector_property}"
        self._worker = ChangefeedWorker(
            db,
            consumer_name,
            self._handle_events,
            batch_size=batch_size,
            poll_timeout_ms=poll_timeout_ms,
            kinds=["node.property_set", "node.property_remove", "node.label_add", "node.label_remove"],
            labels=[label],
            ignore_properties=[vector_property],
            on_trimmed=on_trimmed,
            on_error=on_error,
        )

    @property
    def consumer(self) -> str:
        """Durable changefeed consumer identifier."""
        return self._worker.consumer

    @property
    def is_running(self) -> bool:
        """True while the background sync worker is active."""
        return self._worker.is_running

    @property
    def last_error(self) -> Optional[Exception]:
        """Most recent background worker exception, if any."""
        return self._worker.last_error

    @property
    def embedded_count(self) -> int:
        """Total number of vector embeddings computed by this instance."""
        return self._embed_count

    def backfill(self, *, force: bool = False) -> int:
        """Embed existing nodes carrying ``label`` that have source text.

        Skips nodes that already store ``vector_property`` unless ``force=True``.
        Returns the number of nodes embedded.
        """
        updated = 0
        with self._db.write() as txn:
            node_ids = txn.get_nodes_by_label(self._label)
            pending_ids: List[int] = []
            pending_texts: List[str] = []
            for node_id in node_ids:
                if not force:
                    existing = txn.get_vector(node_id, self._vector_property)
                    if existing is not None:
                        continue
                text = self._extract_text(txn, node_id)
                if text:
                    pending_ids.append(node_id)
                    pending_texts.append(text)
            if pending_texts:
                vectors = self._compute_vectors(pending_texts)
                for node_id, vec in zip(pending_ids, vectors):
                    txn.set_vector(node_id, self._vector_property, vec)
                    updated += 1
            txn.commit()
        return updated

    def step(self, *, timeout_ms: int = 0) -> int:
        """Process at most one changefeed batch."""
        return self._worker.step(timeout_ms=timeout_ms)

    def drain(self, *, max_batches: Optional[int] = None) -> int:
        """Process all currently pending changefeed batches without waiting."""
        return self._worker.drain(max_batches=max_batches)

    def start(self) -> None:
        """Start reactive auto-embedding on a background daemon thread."""
        self._worker.start()

    def stop(self, *, timeout: Optional[float] = 5.0) -> None:
        """Stop the background auto-embedding thread."""
        self._worker.stop(timeout=timeout)

    def __enter__(self) -> "AutoEmbedder":
        self.start()
        return self

    def __exit__(self, exc_type: object, exc_val: object, exc_tb: object) -> None:
        self.stop()

    def _compute_vector(self, text: str) -> "NDArray[np.float32]":
        import numpy as np

        raw = self._embed_fn(text)
        arr = np.ascontiguousarray(raw, dtype=np.float32)
        self._embed_count += 1
        return arr

    def _compute_vectors(self, texts: Sequence[str]) -> List["NDArray[np.float32]"]:
        if self._batch_embedder is not None:
            import numpy as np

            raw_vecs = self._batch_embedder.embed_batch(texts)
            out = [np.ascontiguousarray(v, dtype=np.float32) for v in raw_vecs]
            self._embed_count += len(out)
            return out
        return [self._compute_vector(t) for t in texts]

    def _extract_text(self, txn: Transaction, node_id: int) -> str:
        parts: List[str] = []
        for prop in self._source_properties:
            val = txn.get_property(node_id, prop)
            if isinstance(val, Span):
                val = txn.read_span_text(val)
            if isinstance(val, str):
                stripped = val.strip()
                if stripped:
                    parts.append(stripped)
        return self._separator.join(parts)

    def _handle_events(self, events: Iterable[StreamRecord], txn: Transaction) -> None:
        candidate_ids: List[int] = []
        seen: Set[int] = set()

        for ev in events:
            payload = ev.payload if isinstance(ev.payload, dict) else {}
            if ev.kind in ("node.property_set", "node.property_remove"):
                prop_key = payload.get("key")
                if not isinstance(prop_key, str) or prop_key not in self._source_set:
                    continue
            node_id = payload.get("node_id")
            if isinstance(node_id, int) and node_id not in seen:
                seen.add(node_id)
                candidate_ids.append(node_id)

        pending_ids: List[int] = []
        pending_texts: List[str] = []
        for node_id in candidate_ids:
            node = txn.get_node(node_id)
            if node is None:
                continue
            if self._label not in node.labels:
                try:
                    txn.remove_vector(node_id, self._vector_property)
                except (LatticeNotFoundError, LatticeUnsupportedError):
                    pass
                continue

            text = self._extract_text(txn, node_id)
            if text:
                pending_ids.append(node_id)
                pending_texts.append(text)
            else:
                try:
                    txn.remove_vector(node_id, self._vector_property)
                except (LatticeNotFoundError, LatticeUnsupportedError):
                    pass

        if pending_texts:
            vectors = self._compute_vectors(pending_texts)
            for node_id, vec in zip(pending_ids, vectors):
                txn.set_vector(node_id, self._vector_property, vec)
