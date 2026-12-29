"""Drop-in LangChain & LangGraph adapters for LatticeDB with zero mandatory bloat.

Dynamically subclasses ``langchain_core`` base classes (``VectorStore``, ``BaseRetriever``,
``BaseChatMessageHistory``) when ``langchain-core`` is installed, and falls back to lightweight
protocol-compatible classes (``SimpleDocument``, ``SimpleChatMessage``) otherwise.
"""

from __future__ import annotations

import asyncio
import importlib
import json
import time
from dataclasses import dataclass, field
from typing import (
    TYPE_CHECKING,
    Any,
    Callable,
    Dict,
    Iterable,
    List,
    Mapping,
    Optional,
    Sequence,
    Tuple,
    Type,
    TypeVar,
    Union,
    cast,
)

from latticedb._bindings import LatticeAlreadyExistsError
from latticedb.database import Database
from latticedb.embedding import EmbeddingClient, LocalEmbedder, hash_embed
from latticedb.types import ContextResult, MergeStats, Node, PropertyValue

if TYPE_CHECKING:
    import numpy as np
    from numpy.typing import NDArray

    from latticedb.integrations import EmbedSource, LatticeChatMemory

VST = TypeVar("VST", bound="LatticeVectorStore")


# ============================================================================
# Lightweight Protocol-Compatible Fallbacks & Dynamic LangChain Discovery
# ============================================================================


@dataclass
class SimpleDocument:
    """Lightweight LangChain ``Document``-compatible container."""

    page_content: str
    metadata: Dict[str, Any] = field(default_factory=dict)
    id: Optional[str] = None


# Backward-compatible alias used across latticedb.integrations
LatticeDocument = SimpleDocument


@dataclass
class SimpleChatMessage:
    """Lightweight LangChain ``BaseMessage``-compatible container."""

    role: str
    content: str
    additional_kwargs: Dict[str, Any] = field(default_factory=dict)

    @property
    def type(self) -> str:
        """LangChain message type identifier (``'human'``, ``'ai'``, ``'system'``, etc.)."""
        lowered = self.role.lower()
        if lowered in ("user", "human"):
            return "human"
        if lowered in ("assistant", "ai"):
            return "ai"
        return lowered


class _FallbackVectorStore:
    """Protocol-compatible fallback base class when ``langchain_core`` is not installed."""

    @property
    def embeddings(self) -> Optional[Any]:
        return None

    def add_texts(
        self,
        texts: Iterable[str],
        metadatas: Optional[List[Dict[str, Any]]] = None,
        ids: Optional[List[str]] = None,
        **kwargs: Any,
    ) -> List[str]:
        raise NotImplementedError

    def similarity_search(
        self,
        query: str,
        k: int = 4,
        **kwargs: Any,
    ) -> List[Any]:
        raise NotImplementedError

    def delete(self, ids: Optional[List[str]] = None, **kwargs: Any) -> Optional[bool]:
        raise NotImplementedError


class _FallbackBaseRetriever:
    """Protocol-compatible fallback retriever base when ``langchain_core`` is not installed."""

    model_config: Dict[str, Any] = {"arbitrary_types_allowed": True, "extra": "allow"}

    def _get_relevant_documents(
        self,
        query: str,
        *,
        run_manager: Any = None,
    ) -> List[Any]:
        raise NotImplementedError

    async def _aget_relevant_documents(
        self,
        query: str,
        *,
        run_manager: Any = None,
    ) -> List[Any]:
        return await asyncio.to_thread(
            self._get_relevant_documents,
            query,
            run_manager=run_manager,
        )

    def get_relevant_documents(self, query: str) -> List[Any]:
        return self._get_relevant_documents(query)

    async def aget_relevant_documents(self, query: str) -> List[Any]:
        return await self._aget_relevant_documents(query)

    def invoke(
        self,
        input: Union[str, Mapping[str, Any]],
        config: Optional[Mapping[str, Any]] = None,
        **kwargs: Any,
    ) -> List[Any]:
        _ = (config, kwargs)
        query = input if isinstance(input, str) else str(input.get("query", ""))
        return self._get_relevant_documents(query)

    async def ainvoke(
        self,
        input: Union[str, Mapping[str, Any]],
        config: Optional[Mapping[str, Any]] = None,
        **kwargs: Any,
    ) -> List[Any]:
        _ = (config, kwargs)
        query = input if isinstance(input, str) else str(input.get("query", ""))
        return await self._aget_relevant_documents(query)


class _FallbackBaseChatMessageHistory:
    """Protocol-compatible fallback chat history base when ``langchain_core`` is not installed."""

    @property
    def messages(self) -> List[Any]:
        raise NotImplementedError

    def add_message(self, message: Any) -> None:
        raise NotImplementedError

    def add_messages(self, messages: Sequence[Any]) -> None:
        for msg in messages:
            self.add_message(msg)

    def clear(self) -> None:
        raise NotImplementedError


if TYPE_CHECKING:
    _VectorStoreBase = _FallbackVectorStore
    _RetrieverBase = _FallbackBaseRetriever
    _ChatHistoryBase = _FallbackBaseChatMessageHistory
else:
    try:
        _lc_vs_mod = importlib.import_module("langchain_core.vectorstores")
        _VectorStoreBase = getattr(_lc_vs_mod, "VectorStore", _FallbackVectorStore)
    except ImportError:
        _VectorStoreBase = _FallbackVectorStore

    try:
        _lc_ret_mod = importlib.import_module("langchain_core.retrievers")
        _RetrieverBase = getattr(_lc_ret_mod, "BaseRetriever", _FallbackBaseRetriever)
    except ImportError:
        _RetrieverBase = _FallbackBaseRetriever

    try:
        _lc_ch_mod = importlib.import_module("langchain_core.chat_history")
        _ChatHistoryBase = getattr(
            _lc_ch_mod,
            "BaseChatMessageHistory",
            _FallbackBaseChatMessageHistory,
        )
    except ImportError:
        _ChatHistoryBase = _FallbackBaseChatMessageHistory


def _make_document(
    page_content: str,
    metadata: Dict[str, Any],
    doc_id: Optional[str] = None,
) -> Any:
    """Instantiate native ``langchain_core.documents.Document`` if available, else fallback."""
    try:
        lc_docs = importlib.import_module("langchain_core.documents")
        doc_cls = getattr(lc_docs, "Document", None)
    except ImportError:
        doc_cls = None

    if doc_cls is not None:
        try:
            return doc_cls(page_content=page_content, metadata=metadata, id=doc_id)
        except TypeError:
            return doc_cls(page_content=page_content, metadata=metadata)
    return SimpleDocument(page_content=page_content, metadata=metadata, id=doc_id)


def _make_chat_message(
    role: str,
    content: str,
    additional_kwargs: Optional[Dict[str, Any]] = None,
) -> Any:
    """Instantiate native ``langchain_core.messages`` object if available, else fallback."""
    extra = dict(additional_kwargs) if additional_kwargs else {}
    try:
        lc_msgs = importlib.import_module("langchain_core.messages")
    except ImportError:
        lc_msgs = None

    if lc_msgs is not None:
        lowered = role.lower()
        cls_name: Optional[str] = None
        if lowered in ("user", "human"):
            cls_name = "HumanMessage"
        elif lowered in ("assistant", "ai"):
            cls_name = "AIMessage"
        elif lowered == "system":
            cls_name = "SystemMessage"
        if cls_name is not None:
            msg_cls = getattr(lc_msgs, cls_name, None)
            if msg_cls is not None:
                return msg_cls(content=content, additional_kwargs=extra)
        generic_cls = getattr(lc_msgs, "ChatMessage", None)
        if generic_cls is not None:
            return generic_cls(role=role, content=content, additional_kwargs=extra)

    return SimpleChatMessage(role=role, content=content, additional_kwargs=extra)


def _normalize_role(role_or_type: str) -> str:
    lowered = role_or_type.strip().lower()
    if lowered in ("human", "user"):
        return "user"
    if lowered in ("ai", "assistant"):
        return "assistant"
    return lowered or "user"


def _coerce_property_value(val: Any) -> PropertyValue:
    """Convert arbitrary metadata value into a LatticeDB-storable ``PropertyValue``."""
    if val is None or isinstance(val, (bool, int, float, str, bytes)):
        return val
    if isinstance(val, (list, tuple)):
        return [_coerce_property_value(item) for item in val]
    if isinstance(val, Mapping):
        return {str(k): _coerce_property_value(v) for k, v in val.items()}
    return str(val)


def _embed_single(
    source: Optional[Any],
    text: str,
    default_dimensions: int = 128,
) -> "NDArray[np.float32]":
    import numpy as np

    raw: Any
    if source is None:
        raw = hash_embed(text, dimensions=default_dimensions)
    elif isinstance(source, (EmbeddingClient, LocalEmbedder)):
        raw = source.embed(text)
    elif hasattr(source, "embed_query") and callable(source.embed_query):
        raw = source.embed_query(text)
    elif callable(source):
        raw = source(text)
    else:
        raise TypeError(f"Unsupported embedding source: {type(source).__name__}")
    return np.ascontiguousarray(raw, dtype=np.float32).reshape(-1)


def _embed_batch(
    source: Optional[Any],
    texts: Sequence[str],
    default_dimensions: int = 128,
) -> List["NDArray[np.float32]"]:
    import numpy as np

    if not texts:
        return []
    if source is None:
        return [
            np.ascontiguousarray(
                hash_embed(t, dimensions=default_dimensions),
                dtype=np.float32,
            ).reshape(-1)
            for t in texts
        ]
    if isinstance(source, LocalEmbedder):
        return [
            np.ascontiguousarray(v, dtype=np.float32).reshape(-1)
            for v in source.embed_batch(texts)
        ]
    if isinstance(source, EmbeddingClient):
        return [
            np.ascontiguousarray(source.embed(t), dtype=np.float32).reshape(-1)
            for t in texts
        ]
    if hasattr(source, "embed_documents") and callable(source.embed_documents):
        docs_vecs = source.embed_documents(list(texts))
        return [np.ascontiguousarray(v, dtype=np.float32).reshape(-1) for v in docs_vecs]
    if callable(source):
        return [np.ascontiguousarray(source(t), dtype=np.float32).reshape(-1) for t in texts]
    raise TypeError(f"Unsupported embedding source: {type(source).__name__}")


def _distance_to_similarity(distance: float, metric: str) -> float:
    m = metric.lower()
    if m == "cosine":
        return float(1.0 - distance)
    if m in ("l2", "euclidean"):
        return float(1.0 / (1.0 + max(0.0, distance)))
    return float(-distance)


def _extract_node_page_content(
    props: Mapping[str, Any],
    preferred_property: Optional[str],
) -> str:
    if preferred_property and isinstance(props.get(preferred_property), str):
        val = str(props[preferred_property]).strip()
        if val:
            return val
    for candidate in ("text", "content", "body", "summary", "signature", "title", "name"):
        raw = props.get(candidate)
        if isinstance(raw, str) and raw.strip():
            return raw.strip()
    return json.dumps(dict(props), ensure_ascii=False, default=str)


def _build_node_metadata(
    ctx: ContextResult,
    node_idx: int,
) -> Dict[str, Any]:
    cnode = ctx.nodes[node_idx]
    incident_edges: List[Dict[str, Any]] = []
    for edge in ctx.edges:
        if edge.source_id == cnode.id or edge.target_id == cnode.id:
            incident_edges.append(
                {
                    "id": edge.id,
                    "source_id": edge.source_id,
                    "target_id": edge.target_id,
                    "type": edge.edge_type,
                }
            )
    meta: Dict[str, Any] = {}
    for k, v in cnode.properties.items():
        if type(v).__name__ == "ndarray":
            continue
        meta[k] = v
    meta["node_id"] = cnode.id
    meta["labels"] = list(cnode.labels)
    meta["score"] = float(cnode.score)
    meta["hop"] = int(cnode.hop)
    meta["is_seed"] = bool(cnode.is_seed)
    if incident_edges:
        meta["relationships"] = incident_edges
    return meta


# ============================================================================
# 1. LatticeVectorStore & LatticeVectorStoreRetriever
# ============================================================================


@dataclass
class _VectorRetrieverState:
    store: "LatticeVectorStore"
    search_type: str
    search_kwargs: Dict[str, Any]


class LatticeVectorStoreRetriever(_RetrieverBase):
    """LangChain ``BaseRetriever`` wrapper returned by :meth:`LatticeVectorStore.as_retriever`."""

    model_config: Dict[str, Any] = {"arbitrary_types_allowed": True, "extra": "allow"}

    if TYPE_CHECKING:
        _state: _VectorRetrieverState

    def __init__(
        self,
        vectorstore: "LatticeVectorStore",
        *,
        search_type: str = "similarity",
        search_kwargs: Optional[Mapping[str, Any]] = None,
    ) -> None:
        try:
            super().__init__()
        except TypeError:
            pass
        state = _VectorRetrieverState(
            store=vectorstore,
            search_type=search_type,
            search_kwargs=dict(search_kwargs) if search_kwargs else {},
        )
        object.__setattr__(self, "_state", state)

    @property
    def vectorstore(self) -> "LatticeVectorStore":
        return self._state.store

    def _get_relevant_documents(
        self,
        query: str,
        *,
        run_manager: Any = None,
    ) -> List[Any]:
        _ = run_manager
        kw = dict(self._state.search_kwargs)
        k = int(kw.pop("k", 4))
        flt = kw.pop("filter", None)
        if self._state.search_type == "similarity_score_threshold":
            threshold = float(kw.pop("score_threshold", 0.0))
            scored = self._state.store.similarity_search_with_score(
                query,
                k=k,
                filter=flt,
                **kw,
            )
            return [doc for doc, score in scored if score >= threshold]
        return self._state.store.similarity_search(query, k=k, filter=flt, **kw)

    async def _aget_relevant_documents(
        self,
        query: str,
        *,
        run_manager: Any = None,
    ) -> List[Any]:
        return await asyncio.to_thread(
            self._get_relevant_documents,
            query,
            run_manager=run_manager,
        )

    def get_relevant_documents(self, query: str) -> List[Any]:
        return self._get_relevant_documents(query)

    async def aget_relevant_documents(self, query: str) -> List[Any]:
        return await self._aget_relevant_documents(query)

    def invoke(
        self,
        input: Union[str, Mapping[str, Any]],
        config: Optional[Mapping[str, Any]] = None,
        **kwargs: Any,
    ) -> List[Any]:
        _ = (config, kwargs)
        query = input if isinstance(input, str) else str(input.get("query", ""))
        return self._get_relevant_documents(query)

    async def ainvoke(
        self,
        input: Union[str, Mapping[str, Any]],
        config: Optional[Mapping[str, Any]] = None,
        **kwargs: Any,
    ) -> List[Any]:
        _ = (config, kwargs)
        query = input if isinstance(input, str) else str(input.get("query", ""))
        return await self._aget_relevant_documents(query)


class LatticeVectorStore(_VectorStoreBase):
    """Drop-in LangChain ``VectorStore`` backed by LatticeDB scoped HNSW indexes.

    Supports LangChain ``Embeddings`` objects (``.embed_documents`` / ``.embed_query``),
    LatticeDB :class:`LocalEmbedder` / :class:`EmbeddingClient`, custom ``embed_fn``
    callables, or LatticeDB's built-in ``hash_embed`` out-of-the-box. Single-key
    equality filters (e.g. ``filter={"tenant": "acme"}``) are pushed directly into
    :meth:`Database.vector_search_filtered`.
    """

    _INTERNAL_ID_PROP = "_lattice_doc_id"

    def __init__(
        self,
        db: Database,
        embedding: Optional[Any] = None,
        *,
        embed_fn: Optional[
            Callable[[str], Union["NDArray[np.float32]", Sequence[float]]]
        ] = None,
        label: str = "Document",
        text_property: str = "text",
        vector_property: str = "embedding",
        metadata_properties: Optional[Sequence[str]] = None,
        dimensions: Optional[int] = None,
        metric: str = "cosine",
        ef_search: int = 64,
        create_fts_index: bool = True,
    ) -> None:
        self._db = db
        self._embed_source: Optional[Any] = embedding if embedding is not None else embed_fn
        self._label = label
        self._text_property = text_property
        self._vector_property = vector_property
        self._metadata_properties: Optional[List[str]] = (
            list(metadata_properties) if metadata_properties is not None else None
        )
        self._dimensions: Optional[int] = dimensions
        if self._dimensions is None and isinstance(self._embed_source, LocalEmbedder):
            self._dimensions = self._embed_source.dimensions
        self._default_hash_dims = dimensions if dimensions is not None else 128
        self._metric = metric
        self._ef_search = ef_search
        self._create_fts_index = create_fts_index
        self._ensure_base_indexes()

    @property
    def db(self) -> Database:
        """Underlying :class:`Database` instance."""
        return self._db

    @property
    def embeddings(self) -> Optional[Any]:
        """Configured embedding model or callable."""
        return self._embed_source

    def _ensure_base_indexes(self) -> None:
        try:
            self._db.create_node_property_index(self._label, self._INTERNAL_ID_PROP)
        except LatticeAlreadyExistsError:
            pass

        if self._metadata_properties:
            for prop in self._metadata_properties:
                try:
                    self._db.create_node_property_index(self._label, prop)
                except LatticeAlreadyExistsError:
                    pass

        if self._create_fts_index:
            if not self._db.has_node_fts_index(self._label, self._text_property):
                try:
                    self._db.create_node_fts_index(self._label, self._text_property)
                except LatticeAlreadyExistsError:
                    pass

        if self._dimensions is not None:
            self._ensure_vector_index(self._dimensions)

    def _ensure_vector_index(self, dims: int) -> None:
        if not self._db.has_node_vector_index(self._label, self._vector_property):
            try:
                self._db.create_node_vector_index(
                    self._label,
                    self._vector_property,
                    dimensions=dims,
                    metric=self._metric,
                )
            except LatticeAlreadyExistsError:
                pass
        self._dimensions = dims

    def _embed_documents(self, texts: Sequence[str]) -> List["NDArray[np.float32]"]:
        vecs = _embed_batch(
            self._embed_source,
            texts,
            default_dimensions=self._default_hash_dims,
        )
        if vecs and self._dimensions is None:
            self._ensure_vector_index(int(vecs[0].shape[0]))
        elif vecs and not self._db.has_node_vector_index(self._label, self._vector_property):
            self._ensure_vector_index(int(vecs[0].shape[0]))
        return vecs

    def _embed_query(self, query: str) -> "NDArray[np.float32]":
        return _embed_single(
            self._embed_source,
            query,
            default_dimensions=self._dimensions or self._default_hash_dims,
        )

    def _node_to_document(self, node: Node) -> Any:
        raw_text = node.properties.get(self._text_property, "")
        page_content = raw_text if isinstance(raw_text, str) else str(raw_text)
        ext_id_val = node.properties.get(self._INTERNAL_ID_PROP)
        doc_id = str(ext_id_val) if ext_id_val is not None else str(node.id)

        meta: Dict[str, Any] = {}
        if self._metadata_properties is not None:
            for key in self._metadata_properties:
                if key in node.properties:
                    meta[key] = node.properties[key]
        else:
            for key, val in node.properties.items():
                if key in (
                    self._text_property,
                    self._vector_property,
                    self._INTERNAL_ID_PROP,
                ):
                    continue
                if type(val).__name__ == "ndarray":
                    continue
                meta[key] = val

        return _make_document(page_content=page_content, metadata=meta, doc_id=doc_id)

    def add_texts(
        self,
        texts: Iterable[str],
        metadatas: Optional[List[Dict[str, Any]]] = None,
        ids: Optional[List[str]] = None,
        **kwargs: Any,
    ) -> List[str]:
        """Embed and persist ``texts`` with optional ``metadatas`` and ``ids``."""
        _ = kwargs
        text_list = list(texts)
        if not text_list:
            return []
        if metadatas is not None and len(metadatas) != len(text_list):
            raise ValueError("metadatas length must match texts length")
        if ids is not None and len(ids) != len(text_list):
            raise ValueError("ids length must match texts length")

        vectors = self._embed_documents(text_list)
        assigned_ids: List[str] = []

        with self._db.write() as txn:
            for idx, text in enumerate(text_list):
                props: Dict[str, PropertyValue] = {}
                if metadatas is not None and metadatas[idx]:
                    for mk, mv in metadatas[idx].items():
                        if mk not in (self._text_property, self._INTERNAL_ID_PROP):
                            props[str(mk)] = _coerce_property_value(mv)
                props[self._text_property] = text

                if ids is not None and ids[idx] is not None:
                    ext_id = str(ids[idx])
                    upserted = txn.upsert_node_by_key(
                        self._label,
                        self._INTERNAL_ID_PROP,
                        ext_id,
                        props,
                    )
                    node_id = upserted.node_id
                else:
                    created_ids = txn.batch_insert_nodes(
                        [{"labels": [self._label], "properties": props}]
                    )
                    node_id = created_ids[0]
                    ext_id = str(node_id)
                    txn.set_property(node_id, self._INTERNAL_ID_PROP, ext_id)

                txn.set_vector(node_id, self._vector_property, vectors[idx])
                assigned_ids.append(ext_id)
            txn.commit()

        return assigned_ids

    async def aadd_texts(
        self,
        texts: Iterable[str],
        metadatas: Optional[List[Dict[str, Any]]] = None,
        ids: Optional[List[str]] = None,
        **kwargs: Any,
    ) -> List[str]:
        return await asyncio.to_thread(
            self.add_texts,
            list(texts),
            metadatas=metadatas,
            ids=ids,
            **kwargs,
        )

    def add_documents(
        self,
        documents: Sequence[Any],
        ids: Optional[List[str]] = None,
        **kwargs: Any,
    ) -> List[str]:
        """Add ``Document`` objects to the vector store."""
        texts = [str(getattr(d, "page_content", "")) for d in documents]
        metadatas = [dict(getattr(d, "metadata", {}) or {}) for d in documents]
        resolved_ids: Optional[List[str]] = ids
        if resolved_ids is None and any(getattr(d, "id", None) is not None for d in documents):
            if all(getattr(d, "id", None) is not None for d in documents):
                resolved_ids = [str(getattr(d, "id")) for d in documents]
        return self.add_texts(texts, metadatas=metadatas, ids=resolved_ids, **kwargs)

    def similarity_search_by_vector_with_score(
        self,
        embedding: Union["NDArray[np.float32]", Sequence[float]],
        k: int = 4,
        filter: Optional[Mapping[str, Any]] = None,
        **kwargs: Any,
    ) -> List[Tuple[Any, float]]:
        """Search by precomputed vector, pushing equality ``filter`` into HNSW."""
        import numpy as np

        if k <= 0:
            return []
        if not self._db.has_node_vector_index(self._label, self._vector_property):
            return []

        ef_search = int(kwargs.get("ef_search", max(self._ef_search, k)))
        qvec = np.ascontiguousarray(embedding, dtype=np.float32).reshape(-1)
        filter_items = list(filter.items()) if filter else []

        if len(filter_items) == 0:
            hits = self._db.vector_search(
                qvec,
                k=k,
                ef_search=ef_search,
                label=self._label,
                prop=self._vector_property,
            )
            extra_filters: List[Tuple[str, Any]] = []
        elif len(filter_items) == 1:
            fkey, fval = filter_items[0]
            hits = self._db.vector_search_filtered(
                qvec,
                str(fkey),
                _coerce_property_value(fval),
                k=k,
                ef_search=ef_search,
                label=self._label,
                prop=self._vector_property,
            )
            extra_filters = []
        else:
            fkey, fval = filter_items[0]
            overfetch_k = max(k * 4, 32)
            hits = self._db.vector_search_filtered(
                qvec,
                str(fkey),
                _coerce_property_value(fval),
                k=overfetch_k,
                ef_search=max(ef_search, overfetch_k),
                label=self._label,
                prop=self._vector_property,
            )
            extra_filters = [(str(ek), ev) for ek, ev in filter_items[1:]]

        results: List[Tuple[Any, float]] = []
        with self._db.read() as txn:
            for hit in hits:
                node = txn.get_node(hit.node_id)
                if node is None:
                    continue
                if extra_filters and not all(
                    node.properties.get(ek) == _coerce_property_value(ev)
                    for ek, ev in extra_filters
                ):
                    continue
                doc = self._node_to_document(node)
                score = _distance_to_similarity(hit.distance, self._metric)
                results.append((doc, score))
                if len(results) >= k:
                    break
        return results

    def similarity_search_with_score(
        self,
        query: str,
        k: int = 4,
        filter: Optional[Mapping[str, Any]] = None,
        **kwargs: Any,
    ) -> List[Tuple[Any, float]]:
        """Return ``(Document, similarity_score)`` pairs for ``query``."""
        qvec = self._embed_query(query)
        return self.similarity_search_by_vector_with_score(
            qvec,
            k=k,
            filter=filter,
            **kwargs,
        )

    async def asimilarity_search_with_score(
        self,
        query: str,
        k: int = 4,
        filter: Optional[Mapping[str, Any]] = None,
        **kwargs: Any,
    ) -> List[Tuple[Any, float]]:
        return await asyncio.to_thread(
            self.similarity_search_with_score,
            query,
            k=k,
            filter=filter,
            **kwargs,
        )

    def similarity_search(
        self,
        query: str,
        k: int = 4,
        filter: Optional[Mapping[str, Any]] = None,
        **kwargs: Any,
    ) -> List[Any]:
        """Return top-``k`` ``Document`` matches for ``query``."""
        scored = self.similarity_search_with_score(query, k=k, filter=filter, **kwargs)
        return [doc for doc, _ in scored]

    async def asimilarity_search(
        self,
        query: str,
        k: int = 4,
        filter: Optional[Mapping[str, Any]] = None,
        **kwargs: Any,
    ) -> List[Any]:
        return await asyncio.to_thread(
            self.similarity_search,
            query,
            k=k,
            filter=filter,
            **kwargs,
        )

    def similarity_search_by_vector(
        self,
        embedding: Sequence[float],
        k: int = 4,
        filter: Optional[Mapping[str, Any]] = None,
        **kwargs: Any,
    ) -> List[Any]:
        scored = self.similarity_search_by_vector_with_score(
            embedding,
            k=k,
            filter=filter,
            **kwargs,
        )
        return [doc for doc, _ in scored]

    def delete(self, ids: Optional[List[str]] = None, **kwargs: Any) -> Optional[bool]:
        """Delete documents by ``ids`` (or all documents of this label when ``delete_all``)."""
        if ids is None:
            if kwargs.get("delete_all"):
                with self._db.write() as txn:
                    for nid in txn.get_nodes_by_label(self._label):
                        txn.delete_node(nid, detach=True)
                    txn.commit()
                return True
            return False

        if not ids:
            return True

        with self._db.write() as txn:
            for raw_id in ids:
                target_id = str(raw_id)
                matched = txn.find_nodes_by_label_property(
                    self._label,
                    self._INTERNAL_ID_PROP,
                    target_id,
                    limit=100,
                )
                if matched:
                    for nid in matched:
                        txn.delete_node(nid, detach=True)
                elif target_id.isdigit():
                    numeric_id = int(target_id)
                    existing = txn.get_node(numeric_id)
                    if existing is not None and self._label in existing.labels:
                        txn.delete_node(numeric_id, detach=True)
            txn.commit()
        return True

    async def adelete(
        self,
        ids: Optional[List[str]] = None,
        **kwargs: Any,
    ) -> Optional[bool]:
        return await asyncio.to_thread(self.delete, ids=ids, **kwargs)

    @classmethod
    def from_texts(
        cls: Type[VST],
        texts: List[str],
        embedding: Optional[Any] = None,
        metadatas: Optional[List[Dict[str, Any]]] = None,
        *,
        ids: Optional[List[str]] = None,
        db: Optional[Database] = None,
        db_path: str = ":memory:",
        **kwargs: Any,
    ) -> VST:
        """Create and populate a :class:`LatticeVectorStore` from ``texts``."""
        target_db = db
        if target_db is None:
            target_db = Database(db_path, create=True)
            target_db.open()
        store = cls(target_db, embedding=embedding, **kwargs)
        store.add_texts(texts, metadatas=metadatas, ids=ids)
        return store

    @classmethod
    def from_documents(
        cls: Type[VST],
        documents: List[Any],
        embedding: Optional[Any] = None,
        *,
        ids: Optional[List[str]] = None,
        db: Optional[Database] = None,
        db_path: str = ":memory:",
        **kwargs: Any,
    ) -> VST:
        """Create and populate a :class:`LatticeVectorStore` from ``Document`` items."""
        texts = [str(getattr(d, "page_content", "")) for d in documents]
        metadatas = [dict(getattr(d, "metadata", {}) or {}) for d in documents]
        return cls.from_texts(
            texts,
            embedding=embedding,
            metadatas=metadatas,
            ids=ids,
            db=db,
            db_path=db_path,
            **kwargs,
        )

    def as_retriever(self, **kwargs: Any) -> LatticeVectorStoreRetriever:
        """Return a LangChain ``BaseRetriever``-compatible retriever over this store."""
        search_type = str(kwargs.get("search_type", "similarity"))
        raw_skw = kwargs.get("search_kwargs")
        search_kwargs: Dict[str, Any] = dict(raw_skw) if isinstance(raw_skw, Mapping) else {}
        for direct_key in ("k", "filter", "score_threshold", "ef_search"):
            if direct_key in kwargs and direct_key not in search_kwargs:
                search_kwargs[direct_key] = kwargs[direct_key]
        return LatticeVectorStoreRetriever(
            self,
            search_type=search_type,
            search_kwargs=search_kwargs,
        )


# ============================================================================
# 2. LatticeGraphRAGRetriever
# ============================================================================


@dataclass
class _GraphRAGRetrieverState:
    db: Database
    text_property: str
    fts_label: Optional[str]
    fts_property: Optional[str]
    vector_label: Optional[str]
    vector_property: Optional[str]
    embedder: Optional[Any]
    use_hash_embed: bool
    use_local_embed: bool
    embed_model: Optional[str]
    use_local_rerank: bool
    rerank_model: Optional[str]
    rerank_property: str
    max_nodes: int
    max_hops: int
    max_tokens: int
    active_only: bool
    as_of_ms: Optional[int]
    window_start_ms: Optional[int]
    window_end_ms: Optional[int]
    window_strict: bool
    filter_property: Optional[str]
    filter_value: PropertyValue
    recency_half_life_ms: int
    reference_time_ms: Optional[int]
    importance_property: Optional[str]
    importance_weight: float
    include_rendered_context: bool
    mode: str


class LatticeGraphRAGRetriever(_RetrieverBase):
    """LangChain ``BaseRetriever`` GraphRAG adapter over :meth:`Database.retrieve_context`.

    Supports hybrid BM25 + HNSW vector search + Personalized PageRank, temporal queries
    (``active_only``, ``as_of_ms``, ``window_start_ms`` / ``window_end_ms``), tenant
    pushdown filters (``filter_property`` / ``filter_value``), and native GGUF embedding
    and cross-encoder reranking.
    """

    model_config: Dict[str, Any] = {"arbitrary_types_allowed": True, "extra": "allow"}

    if TYPE_CHECKING:
        _state: _GraphRAGRetrieverState

    def __init__(
        self,
        db: Database,
        *,
        text_property: str = "text",
        fts_label: Optional[str] = None,
        fts_property: Optional[str] = None,
        vector_label: Optional[str] = None,
        vector_property: Optional[str] = None,
        embedder: Optional[Any] = None,
        use_hash_embed: bool = False,
        use_local_embed: bool = False,
        embed_model: Optional[str] = None,
        use_local_rerank: bool = False,
        rerank_model: Optional[str] = None,
        rerank_property: Optional[str] = None,
        max_nodes: int = 10,
        max_hops: int = 2,
        max_tokens: int = 2000,
        active_only: bool = False,
        as_of_ms: Optional[int] = None,
        window_start_ms: Optional[int] = None,
        window_end_ms: Optional[int] = None,
        window_strict: bool = False,
        filter_property: Optional[str] = None,
        filter_value: PropertyValue = None,
        recency_half_life_ms: int = 0,
        reference_time_ms: Optional[int] = None,
        importance_property: Optional[str] = None,
        importance_weight: float = 0.0,
        include_rendered_context: bool = False,
        mode: str = "nodes",
    ) -> None:
        if mode not in ("nodes", "subgraph", "both"):
            raise ValueError("mode must be 'nodes', 'subgraph', or 'both'")
        try:
            super().__init__()
        except TypeError:
            pass
        effective_mode = "both" if (include_rendered_context and mode == "nodes") else mode
        state = _GraphRAGRetrieverState(
            db=db,
            text_property=text_property,
            fts_label=fts_label,
            fts_property=fts_property,
            vector_label=vector_label,
            vector_property=vector_property,
            embedder=embedder,
            use_hash_embed=use_hash_embed,
            use_local_embed=use_local_embed,
            embed_model=embed_model,
            use_local_rerank=use_local_rerank,
            rerank_model=rerank_model,
            rerank_property=rerank_property or text_property,
            max_nodes=max_nodes,
            max_hops=max_hops,
            max_tokens=max_tokens,
            active_only=active_only,
            as_of_ms=as_of_ms,
            window_start_ms=window_start_ms,
            window_end_ms=window_end_ms,
            window_strict=window_strict,
            filter_property=filter_property,
            filter_value=filter_value,
            recency_half_life_ms=recency_half_life_ms,
            reference_time_ms=reference_time_ms,
            importance_property=importance_property,
            importance_weight=importance_weight,
            include_rendered_context=include_rendered_context,
            mode=effective_mode,
        )
        object.__setattr__(self, "_state", state)

    @property
    def db(self) -> Database:
        return self._state.db

    def retrieve_context(self, query: str) -> ContextResult:
        """Execute underlying :meth:`Database.retrieve_context` and return ``ContextResult``."""
        st = self._state
        qvec: Any = None
        if st.embedder is not None:
            qvec = _embed_single(st.embedder, query)

        return st.db.retrieve_context(
            query,
            query_vector=qvec,
            fts_label=st.fts_label,
            fts_property=st.fts_property,
            vector_label=st.vector_label,
            vector_property=st.vector_property,
            use_hash_embed=st.use_hash_embed,
            use_local_embed=st.use_local_embed,
            embed_model=st.embed_model,
            use_local_rerank=st.use_local_rerank,
            rerank_model=st.rerank_model,
            rerank_property=st.rerank_property if st.use_local_rerank else None,
            max_nodes=st.max_nodes,
            max_hops=st.max_hops,
            max_tokens=st.max_tokens,
            active_only=st.active_only,
            as_of_ms=st.as_of_ms,
            window_start_ms=st.window_start_ms,
            window_end_ms=st.window_end_ms,
            window_strict=st.window_strict,
            filter_property=st.filter_property,
            filter_value=st.filter_value,
            recency_half_life_ms=st.recency_half_life_ms,
            reference_time_ms=st.reference_time_ms,
            importance_property=st.importance_property,
            importance_weight=st.importance_weight,
        )

    def _get_relevant_documents(
        self,
        query: str,
        *,
        run_manager: Any = None,
    ) -> List[Any]:
        _ = run_manager
        st = self._state
        ctx = self.retrieve_context(query)
        docs: List[Any] = []

        if st.mode in ("subgraph", "both") and (ctx.text.strip() or ctx.nodes):
            subgraph_meta: Dict[str, Any] = {
                "kind": "subgraph_context",
                "estimated_tokens": int(ctx.estimated_tokens),
                "truncated": bool(ctx.truncated),
                "node_count": len(ctx.nodes),
                "edge_count": len(ctx.edges),
                "node_ids": [cnode.id for cnode in ctx.nodes],
            }
            docs.append(
                _make_document(
                    page_content=ctx.text,
                    metadata=subgraph_meta,
                    doc_id="subgraph_context",
                )
            )

        if st.mode in ("nodes", "both"):
            for idx, cnode in enumerate(ctx.nodes):
                content = _extract_node_page_content(cnode.properties, st.text_property)
                meta = _build_node_metadata(ctx, idx)
                docs.append(
                    _make_document(
                        page_content=content,
                        metadata=meta,
                        doc_id=str(cnode.id),
                    )
                )

        return docs

    async def _aget_relevant_documents(
        self,
        query: str,
        *,
        run_manager: Any = None,
    ) -> List[Any]:
        return await asyncio.to_thread(
            self._get_relevant_documents,
            query,
            run_manager=run_manager,
        )

    def get_relevant_documents(self, query: str) -> List[Any]:
        """Retrieve ranked GraphRAG documents for ``query``."""
        return self._get_relevant_documents(query)

    async def aget_relevant_documents(self, query: str) -> List[Any]:
        """Asynchronously retrieve ranked GraphRAG documents for ``query``."""
        return await self._aget_relevant_documents(query)

    def invoke(
        self,
        input: Union[str, Mapping[str, Any]],
        config: Optional[Mapping[str, Any]] = None,
        **kwargs: Any,
    ) -> List[Any]:
        """LangChain LCEL ``Runnable.invoke`` entrypoint."""
        _ = (config, kwargs)
        query = input if isinstance(input, str) else str(input.get("query", ""))
        return self._get_relevant_documents(query)

    async def ainvoke(
        self,
        input: Union[str, Mapping[str, Any]],
        config: Optional[Mapping[str, Any]] = None,
        **kwargs: Any,
    ) -> List[Any]:
        """LangChain LCEL ``Runnable.ainvoke`` entrypoint."""
        _ = (config, kwargs)
        query = input if isinstance(input, str) else str(input.get("query", ""))
        return await self._aget_relevant_documents(query)


# ============================================================================
# 3. LatticeChatMessageHistory
# ============================================================================


class LatticeChatMessageHistory(_ChatHistoryBase):
    """LangChain ``BaseChatMessageHistory`` wrapper over :class:`LatticeChatMemory`.

    Persists multi-turn chat sessions as temporal graph turns with automatic
    entity deduplication, hybrid GraphRAG ``recall(query)``, and point-in-time
    ``messages_as_of(as_of_ms)`` inspection.
    """

    def __init__(
        self,
        db: Database,
        session_id: str = "default",
        *,
        entity_label: str = "Entity",
        embedder: Optional["EmbedSource"] = None,
        vector_dimensions: Optional[int] = None,
        memory: Optional["LatticeChatMemory"] = None,
    ) -> None:
        if memory is not None:
            self._memory = memory
        else:
            from latticedb.integrations import LatticeChatMemory as _ChatMemory

            self._memory = _ChatMemory(
                db,
                session_id=session_id,
                entity_label=entity_label,
                embedder=embedder,
                vector_dimensions=vector_dimensions,
            )

    @property
    def memory(self) -> "LatticeChatMemory":
        """Underlying :class:`LatticeChatMemory` instance."""
        return self._memory

    @property
    def session_id(self) -> str:
        return self._memory.session_id

    def _convert_turns(self, turns: Sequence[Any]) -> List[Any]:
        out: List[Any] = []
        for turn in turns:
            extra = {
                "node_id": turn.node_id,
                "session_id": turn.session_id,
                "turn_index": turn.turn_index,
                "timestamp_ms": turn.timestamp_ms,
            }
            out.append(_make_chat_message(turn.role, turn.content, extra))
        return out

    @property
    def messages(self) -> List[Any]:
        """Chronological messages for this session."""
        return self._convert_turns(self._memory.get_messages())

    def messages_as_of(
        self,
        as_of_ms: int,
        *,
        limit: Optional[int] = None,
    ) -> List[Any]:
        """Return point-in-time session messages valid ``AS OF`` ``as_of_ms``."""
        return self._convert_turns(
            self._memory.get_messages(limit=limit, as_of_ms=as_of_ms)
        )

    def add_message(
        self,
        message: Any,
        *,
        entities: Sequence[str] = (),
        timestamp_ms: Optional[int] = None,
    ) -> None:
        """Append a LangChain ``BaseMessage``, :class:`SimpleChatMessage`, or dict."""
        if isinstance(message, Mapping):
            raw_role = str(message.get("role") or message.get("type") or "user")
            content = str(message.get("content", ""))
            extra = dict(message.get("additional_kwargs") or {})
        else:
            raw_role = str(
                getattr(message, "role", None)
                or getattr(message, "type", None)
                or "user"
            )
            content = str(getattr(message, "content", ""))
            raw_extra = getattr(message, "additional_kwargs", None)
            extra = dict(raw_extra) if isinstance(raw_extra, Mapping) else {}

        resolved_entities = list(entities)
        if not resolved_entities and isinstance(extra.get("entities"), Sequence):
            ent_val = extra["entities"]
            if not isinstance(ent_val, (str, bytes)):
                resolved_entities = [str(e) for e in ent_val]

        resolved_ts = timestamp_ms
        if resolved_ts is None and isinstance(extra.get("timestamp_ms"), int):
            resolved_ts = int(extra["timestamp_ms"])

        self._memory.add_message(
            _normalize_role(raw_role),
            content,
            entities=resolved_entities,
            timestamp_ms=resolved_ts,
        )

    def add_messages(self, messages: Sequence[Any]) -> None:
        """Append multiple messages in order."""
        for msg in messages:
            self.add_message(msg)

    def add_user_message(
        self,
        message: Union[str, Any],
        *,
        entities: Sequence[str] = (),
        timestamp_ms: Optional[int] = None,
    ) -> None:
        """Append a user/human message turn."""
        if isinstance(message, str):
            self._memory.add_message(
                "user",
                message,
                entities=entities,
                timestamp_ms=timestamp_ms,
            )
        else:
            self.add_message(message, entities=entities, timestamp_ms=timestamp_ms)

    def add_ai_message(
        self,
        message: Union[str, Any],
        *,
        entities: Sequence[str] = (),
        timestamp_ms: Optional[int] = None,
    ) -> None:
        """Append an assistant/AI message turn."""
        if isinstance(message, str):
            self._memory.add_message(
                "assistant",
                message,
                entities=entities,
                timestamp_ms=timestamp_ms,
            )
        else:
            self.add_message(message, entities=entities, timestamp_ms=timestamp_ms)

    def recall(
        self,
        query: str,
        *,
        max_tokens: int = 2000,
        max_nodes: int = 15,
        max_hops: int = 2,
        use_local_rerank: bool = False,
        rerank_model: Optional[str] = None,
    ) -> ContextResult:
        """Retrieve relevant historical turns & linked entities via GraphRAG PPR."""
        return self._memory.recall(
            query,
            max_tokens=max_tokens,
            max_nodes=max_nodes,
            max_hops=max_hops,
            use_local_rerank=use_local_rerank,
            rerank_model=rerank_model,
        )

    def clear(self) -> None:
        """Delete all turns in this session."""
        self._memory.clear()


# ============================================================================
# 4. LatticeSandboxManager & create_lattice_agent_tools
# ============================================================================


class LatticeSandboxManager:
    """Manages named Copy-on-Write speculative branches over a base :class:`Database`."""

    def __init__(self, db: Database) -> None:
        self._base_db = db
        self._branches: Dict[str, Database] = {}
        self._counter = 0

    @property
    def base_db(self) -> Database:
        """Primary ``main`` database handle."""
        return self._base_db

    def list_branches(self) -> List[str]:
        """Return active speculative branch names."""
        return sorted(self._branches.keys())

    def get_db(self, branch: Optional[str] = None) -> Database:
        """Resolve ``None`` / ``'main'`` to ``base_db`` or look up an active branch."""
        if branch is None or branch == "" or branch == "main":
            return self._base_db
        if branch not in self._branches:
            raise KeyError(f"Unknown LatticeDB sandbox branch: {branch!r}")
        return self._branches[branch]

    def fork_branch(
        self,
        name: Optional[str] = None,
        *,
        from_branch: Optional[str] = None,
    ) -> str:
        """Create an instant Copy-on-Write fork and register it under ``name``."""
        if name is None or not name.strip():
            self._counter += 1
            branch_name = f"branch-{self._counter}"
            while branch_name in self._branches:
                self._counter += 1
                branch_name = f"branch-{self._counter}"
        else:
            branch_name = name.strip()
            if branch_name == "main":
                raise ValueError("Branch name 'main' is reserved for the base database")
            if branch_name in self._branches:
                raise ValueError(f"Branch {branch_name!r} already exists")

        source_db = self.get_db(from_branch)
        self._branches[branch_name] = source_db.fork()
        return branch_name

    def diff_branch(
        self,
        name: str,
        *,
        against: Optional[str] = None,
    ) -> Dict[str, Any]:
        """Compute structured graph delta of ``name`` relative to ``against`` (default ``main``)."""
        branch_db = self.get_db(name)
        target_db = self.get_db(against)
        return branch_db.diff(target_db)

    def merge_branch(
        self,
        name: str,
        *,
        into: Optional[str] = None,
        close_branch: bool = True,
    ) -> MergeStats:
        """Atomically merge committed mutations from ``name`` into ``into`` (default ``main``)."""
        if name == "main" or name not in self._branches:
            raise KeyError(f"Unknown LatticeDB sandbox branch: {name!r}")
        branch_db = self._branches[name]
        target_db = self.get_db(into)
        stats = target_db.merge_fork(branch_db)
        if close_branch:
            del self._branches[name]
            if branch_db.is_open:
                branch_db.close()
        return stats

    def discard_branch(self, name: str) -> bool:
        """Close and remove a speculative branch without merging."""
        branch_db = self._branches.pop(name, None)
        if branch_db is None:
            return False
        if branch_db.is_open:
            branch_db.close()
        return True

    def close_all(self) -> None:
        """Close all open speculative branches (leaves ``base_db`` open)."""
        for branch_db in list(self._branches.values()):
            if branch_db.is_open:
                branch_db.close()
        self._branches.clear()

    def __enter__(self) -> "LatticeSandboxManager":
        return self

    def __exit__(self, exc_type: object, exc_val: object, exc_tb: object) -> None:
        self.close_all()


class LatticeAgentTool:
    """Framework-agnostic callable agent tool with JSON Schema & LangChain ``invoke`` support."""

    def __init__(
        self,
        name: str,
        description: str,
        parameters: Dict[str, Any],
        func: Callable[..., Dict[str, Any]],
    ) -> None:
        self.name = name
        self.__name__ = name
        self.description = description
        self.__doc__ = description
        self.parameters = parameters
        self._func = func
        self.__annotations__ = getattr(func, "__annotations__", {})

    def __call__(self, *args: Any, **kwargs: Any) -> Dict[str, Any]:
        return self._func(*args, **kwargs)

    def invoke(
        self,
        input: Union[str, Mapping[str, Any]],
        config: Optional[Mapping[str, Any]] = None,
        **kwargs: Any,
    ) -> Dict[str, Any]:
        """LangChain ``BaseTool.invoke`` compatible entrypoint."""
        _ = (config, kwargs)
        if isinstance(input, str):
            parsed = json.loads(input) if input.strip() else {}
            if not isinstance(parsed, dict):
                raise ValueError("Tool JSON input must decode to an object")
            return self._func(**parsed)
        return self._func(**dict(input))

    @property
    def openai_schema(self) -> Dict[str, Any]:
        """OpenAI / LiteLLM function-calling tool specification."""
        return {
            "type": "function",
            "function": {
                "name": self.name,
                "description": self.description,
                "parameters": self.parameters,
            },
        }

    def to_langchain_tool(self) -> Any:
        """Convert to a native ``langchain_core.tools.StructuredTool`` when available."""
        try:
            lc_tools = importlib.import_module("langchain_core.tools")
            structured_cls = getattr(lc_tools, "StructuredTool", None)
        except ImportError:
            structured_cls = None
        if structured_cls is not None:
            return structured_cls.from_function(
                func=self._func,
                name=self.name,
                description=self.description,
            )
        return self


class LatticeAgentToolset(List[LatticeAgentTool]):
    """List of :class:`LatticeAgentTool` items supporting index, name, and attribute lookup."""

    def __init__(
        self,
        tools: Sequence[LatticeAgentTool],
        sandbox: LatticeSandboxManager,
    ) -> None:
        super().__init__(tools)
        self._by_name: Dict[str, LatticeAgentTool] = {t.name: t for t in tools}
        self._sandbox = sandbox

    @property
    def sandbox(self) -> LatticeSandboxManager:
        """Underlying :class:`LatticeSandboxManager` managing CoW branches."""
        return self._sandbox

    def __getitem__(self, key: Any) -> Any:
        if isinstance(key, str):
            return self._by_name[key]
        return super().__getitem__(key)

    def __contains__(self, item: object) -> bool:
        if isinstance(item, str):
            return item in self._by_name
        return super().__contains__(item)

    def __getattr__(self, name: str) -> LatticeAgentTool:
        by_name = object.__getattribute__(self, "_by_name")
        if name in by_name:
            return cast(LatticeAgentTool, by_name[name])
        raise AttributeError(f"{type(self).__name__!r} has no tool {name!r}")

    def names(self) -> List[str]:
        return [t.name for t in self]

    def openai_tools(self) -> List[Dict[str, Any]]:
        """Return OpenAI / LiteLLM function-calling tool definitions."""
        return [t.openai_schema for t in self]

    def to_langchain_tools(self) -> List[Any]:
        """Return ``StructuredTool`` wrappers when ``langchain_core`` is installed."""
        return [t.to_langchain_tool() for t in self]

    def execute(
        self,
        name: str,
        arguments: Union[str, Mapping[str, Any]],
    ) -> Dict[str, Any]:
        """Execute a named tool from JSON string or dict arguments."""
        if name not in self._by_name:
            raise KeyError(f"Unknown LatticeDB agent tool: {name!r}")
        return self._by_name[name].invoke(arguments)


def _ensure_entity_indexes(target_db: Database, label: str) -> None:
    try:
        target_db.create_node_property_index(label, "name")
    except LatticeAlreadyExistsError:
        pass
    if not target_db.has_node_fts_index(label, "name"):
        try:
            target_db.create_node_fts_index(label, "name")
        except LatticeAlreadyExistsError:
            pass


def _json_safe(val: Any) -> Any:
    if isinstance(val, bytes):
        return list(val)
    if type(val).__name__ == "ndarray":
        return cast(Any, val).tolist()
    if isinstance(val, list):
        return [_json_safe(v) for v in val]
    if isinstance(val, dict):
        return {str(k): _json_safe(v) for k, v in val.items()}
    return val


def create_lattice_agent_tools(
    db: Database,
    *,
    sandbox: Optional[LatticeSandboxManager] = None,
    default_entity_label: str = "Entity",
    embedder: Optional[Any] = None,
) -> LatticeAgentToolset:
    """Build ready-to-bind LatticeDB tools for LangGraph, PydanticAI, and OpenAI agents.

    Provides ``remember_entity``, ``assert_temporal_fact``, ``recall_graph_context``,
    ``forget_provenance``, ``fork_branch``, ``merge_branch``, and ``cypher_query``.
    """
    mgr = sandbox if sandbox is not None else LatticeSandboxManager(db)

    def remember_entity(
        name: str,
        label: str = default_entity_label,
        properties: Optional[Dict[str, Any]] = None,
        aliases: Optional[List[str]] = None,
        branch: Optional[str] = None,
    ) -> Dict[str, Any]:
        """Resolve or create an entity node in LatticeDB and attach properties."""
        target_db = mgr.get_db(branch)
        _ensure_entity_indexes(target_db, label)
        with target_db.write() as txn:
            res = txn.resolve_entity(label, name, create_if_missing=True)
            if properties:
                for pk, pv in properties.items():
                    if pk != "name":
                        txn.set_property(res.node_id, str(pk), _coerce_property_value(pv))
            if aliases:
                existing_aliases = txn.get_property(res.node_id, "aliases")
                merged: List[PropertyValue] = []
                if isinstance(existing_aliases, list):
                    merged.extend(existing_aliases)
                for al in aliases:
                    if al not in merged:
                        merged.append(str(al))
                txn.set_property(res.node_id, "aliases", merged)
            txn.commit()
        return {
            "node_id": res.node_id,
            "created": res.created,
            "found": res.found,
            "match_kind": res.match_kind,
            "confidence": res.confidence,
            "branch": branch or "main",
        }

    def assert_temporal_fact(
        source: str,
        relation: str,
        target: str,
        valid_from_ms: Optional[int] = None,
        source_label: str = default_entity_label,
        target_label: str = default_entity_label,
        properties: Optional[Dict[str, Any]] = None,
        supersede_active: bool = True,
        max_edit_distance: int = 0,
        branch: Optional[str] = None,
    ) -> Dict[str, Any]:
        """Assert a temporal relationship with SQL:2011 functional supersession."""
        target_db = mgr.get_db(branch)
        _ensure_entity_indexes(target_db, source_label)
        if target_label != source_label:
            _ensure_entity_indexes(target_db, target_label)
        ts_ms = int(time.time() * 1000) if valid_from_ms is None else int(valid_from_ms)
        coerced_props: Optional[Dict[str, PropertyValue]] = (
            {str(k): _coerce_property_value(v) for k, v in properties.items()}
            if properties
            else None
        )
        with target_db.write() as txn:
            src = txn.resolve_entity(
                source_label,
                source,
                max_edit_distance=max_edit_distance,
                create_if_missing=True,
            )
            dst = txn.resolve_entity(
                target_label,
                target,
                max_edit_distance=max_edit_distance,
                create_if_missing=True,
            )
            edge_res = txn.assert_temporal_edge(
                src.node_id,
                dst.node_id,
                relation,
                ts_ms,
                properties=coerced_props,
                supersede_active=supersede_active,
            )
            txn.commit()
        return {
            "edge_id": edge_res.edge_id,
            "superseded_count": edge_res.superseded_count,
            "source_id": src.node_id,
            "target_id": dst.node_id,
            "valid_from_ms": ts_ms,
            "branch": branch or "main",
        }

    def recall_graph_context(
        query: str,
        max_hops: int = 2,
        max_tokens: int = 2000,
        active_only: bool = True,
        as_of_ms: Optional[int] = None,
        filter_property: Optional[str] = None,
        filter_value: Optional[Any] = None,
        branch: Optional[str] = None,
    ) -> Dict[str, Any]:
        """Retrieve token-budgeted GraphRAG context fusing BM25, vectors, and PPR."""
        target_db = mgr.get_db(branch)
        qvec = _embed_single(embedder, query) if embedder is not None else None
        ctx = target_db.retrieve_context(
            query,
            query_vector=qvec,
            max_hops=max_hops,
            max_tokens=max_tokens,
            active_only=active_only,
            as_of_ms=as_of_ms,
            filter_property=filter_property,
            filter_value=_coerce_property_value(filter_value)
            if filter_property is not None
            else None,
        )
        return {
            "text": ctx.text,
            "estimated_tokens": ctx.estimated_tokens,
            "truncated": ctx.truncated,
            "node_count": len(ctx.nodes),
            "edge_count": len(ctx.edges),
            "nodes": [
                {
                    "id": n.id,
                    "labels": list(n.labels),
                    "score": float(n.score),
                    "hop": int(n.hop),
                    "properties": _json_safe(dict(n.properties)),
                }
                for n in ctx.nodes
            ],
            "branch": branch or "main",
        }

    def forget_provenance(
        root_node_ids: List[int],
        mode: str = "tombstone",
        preserve_property: Optional[str] = None,
        branch: Optional[str] = None,
    ) -> Dict[str, Any]:
        """Cascade-invalidate root nodes and their transitive provenance closure."""
        target_db = mgr.get_db(branch)
        with target_db.write() as txn:
            stats = txn.forget_closure(
                [int(nid) for nid in root_node_ids],
                mode=mode,
                preserve_property=preserve_property,
            )
            txn.commit()
        return {
            "roots_processed": stats.roots_processed,
            "derived_affected": stats.derived_affected,
            "mode": mode,
            "branch": branch or "main",
        }

    def fork_branch(
        name: Optional[str] = None,
        from_branch: Optional[str] = None,
    ) -> Dict[str, Any]:
        """Create an instant Copy-on-Write speculative graph branch."""
        created = mgr.fork_branch(name=name, from_branch=from_branch)
        return {
            "branch": created,
            "active_branches": mgr.list_branches(),
        }

    def merge_branch(
        name: str,
        into: Optional[str] = None,
        close_branch: bool = True,
    ) -> Dict[str, Any]:
        """Atomically 3-way merge a speculative CoW branch into target branch."""
        stats = mgr.merge_branch(name, into=into, close_branch=close_branch)
        return {
            "merged_branch": name,
            "into": into or "main",
            "nodes_added": stats.nodes_added,
            "nodes_modified": stats.nodes_modified,
            "nodes_deleted": stats.nodes_deleted,
            "edges_added": stats.edges_added,
            "edges_modified": stats.edges_modified,
            "edges_deleted": stats.edges_deleted,
        }

    def cypher_query(
        cypher: str,
        parameters: Optional[Dict[str, Any]] = None,
        branch: Optional[str] = None,
    ) -> Dict[str, Any]:
        """Execute a parameterized Cypher query against LatticeDB."""
        target_db = mgr.get_db(branch)
        coerced_params: Optional[Dict[str, PropertyValue]] = (
            {str(k): _coerce_property_value(v) for k, v in parameters.items()}
            if parameters
            else None
        )
        res = target_db.query(cypher, parameters=coerced_params)
        rows = [_json_safe(dict(r)) for r in res]
        return {
            "columns": list(res.columns),
            "rows": rows,
            "count": len(rows),
            "branch": branch or "main",
        }

    tool_specs: List[LatticeAgentTool] = [
        LatticeAgentTool(
            name="remember_entity",
            description="Resolve or create a deduplicated entity node in LatticeDB.",
            parameters={
                "type": "object",
                "properties": {
                    "name": {"type": "string", "description": "Entity name or surface form."},
                    "label": {"type": "string", "description": "Entity label."},
                    "properties": {"type": "object", "description": "Optional node properties."},
                    "aliases": {
                        "type": "array",
                        "items": {"type": "string"},
                        "description": "Optional surface aliases.",
                    },
                    "branch": {"type": "string", "description": "Optional CoW sandbox branch."},
                },
                "required": ["name"],
            },
            func=remember_entity,
        ),
        LatticeAgentTool(
            name="assert_temporal_fact",
            description=(
                "Assert a temporal relationship between two entities, superseding "
                "prior active edges of the same type."
            ),
            parameters={
                "type": "object",
                "properties": {
                    "source": {"type": "string"},
                    "relation": {"type": "string"},
                    "target": {"type": "string"},
                    "valid_from_ms": {"type": "integer"},
                    "source_label": {"type": "string"},
                    "target_label": {"type": "string"},
                    "properties": {"type": "object"},
                    "supersede_active": {"type": "boolean"},
                    "branch": {"type": "string"},
                },
                "required": ["source", "relation", "target"],
            },
            func=assert_temporal_fact,
        ),
        LatticeAgentTool(
            name="recall_graph_context",
            description=(
                "Retrieve token-budgeted GraphRAG context fusing BM25, vectors, and "
                "Personalized PageRank with optional point-in-time AS OF filtering."
            ),
            parameters={
                "type": "object",
                "properties": {
                    "query": {"type": "string"},
                    "max_hops": {"type": "integer"},
                    "max_tokens": {"type": "integer"},
                    "active_only": {"type": "boolean"},
                    "as_of_ms": {"type": "integer"},
                    "filter_property": {"type": "string"},
                    "filter_value": {},
                    "branch": {"type": "string"},
                },
                "required": ["query"],
            },
            func=recall_graph_context,
        ),
        LatticeAgentTool(
            name="forget_provenance",
            description=(
                "Cascade-invalidate root nodes and their transitive provenance closure "
                "('tombstone' or 'hard_delete')."
            ),
            parameters={
                "type": "object",
                "properties": {
                    "root_node_ids": {"type": "array", "items": {"type": "integer"}},
                    "mode": {"type": "string", "enum": ["tombstone", "hard_delete"]},
                    "preserve_property": {"type": "string"},
                    "branch": {"type": "string"},
                },
                "required": ["root_node_ids"],
            },
            func=forget_provenance,
        ),
        LatticeAgentTool(
            name="fork_branch",
            description="Create an instant Copy-on-Write speculative sandbox branch.",
            parameters={
                "type": "object",
                "properties": {
                    "name": {"type": "string"},
                    "from_branch": {"type": "string"},
                },
            },
            func=fork_branch,
        ),
        LatticeAgentTool(
            name="merge_branch",
            description="Atomically 3-way merge a Copy-on-Write branch into a target branch.",
            parameters={
                "type": "object",
                "properties": {
                    "name": {"type": "string"},
                    "into": {"type": "string"},
                    "close_branch": {"type": "boolean"},
                },
                "required": ["name"],
            },
            func=merge_branch,
        ),
        LatticeAgentTool(
            name="cypher_query",
            description="Execute a read or write Cypher query against LatticeDB.",
            parameters={
                "type": "object",
                "properties": {
                    "cypher": {"type": "string"},
                    "parameters": {"type": "object"},
                    "branch": {"type": "string"},
                },
                "required": ["cypher"],
            },
            func=cypher_query,
        ),
    ]

    return LatticeAgentToolset(tool_specs, mgr)


__all__ = [
    "LatticeAgentTool",
    "LatticeAgentToolset",
    "LatticeChatMessageHistory",
    "LatticeDocument",
    "LatticeGraphRAGRetriever",
    "LatticeSandboxManager",
    "LatticeVectorStore",
    "LatticeVectorStoreRetriever",
    "SimpleChatMessage",
    "SimpleDocument",
    "create_lattice_agent_tools",
]
