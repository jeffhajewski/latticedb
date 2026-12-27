"""Agent memory toolkits, speculative CoW branching, and 3-way snapshot sync helpers."""

from __future__ import annotations

import asyncio
import importlib
import json
import time
from contextlib import contextmanager
from dataclasses import dataclass, field
from typing import (
    TYPE_CHECKING,
    Any,
    Callable,
    Dict,
    Iterator,
    List,
    Mapping,
    Optional,
    Sequence,
    Tuple,
    TypeVar,
    Union,
    cast,
)

from latticedb._bindings import LatticeAlreadyExistsError
from latticedb.database import Database, deserialize
from latticedb.embedding import EmbeddingClient, LocalEmbedder
from latticedb.types import ContextResult, EntityResolutionResult, MergeStats, PropertyValue

if TYPE_CHECKING:
    import numpy as np
    from numpy.typing import NDArray

EmbedSource = Union[
    Callable[[str], Union["NDArray[np.float32]", Sequence[float]]],
    EmbeddingClient,
    LocalEmbedder,
]

T = TypeVar("T")


class AgentMemoryToolkit:
    """Zero-dependency agent memory & knowledge-graph toolkit over a LatticeDB instance.

    Provides schema setup, entity-deduplicated memory ingestion, hybrid GraphRAG recall
    with Ebbinghaus recency decay and importance weighting, Copy-on-Write speculative
    branches, and OpenAI / LiteLLM / LangChain compatible JSON-Schema tool definitions.
    """

    def __init__(
        self,
        db: Database,
        *,
        memory_label: str = "Memory",
        entity_label: str = "Entity",
        text_property: str = "text",
        vector_property: str = "embedding",
        embedder: Optional[EmbedSource] = None,
        vector_dimensions: Optional[int] = None,
        ensure_schema: bool = True,
    ) -> None:
        self._db = db
        self._memory_label = memory_label
        self._entity_label = entity_label
        self._text_property = text_property
        self._vector_property = vector_property
        self._embedder = embedder
        self._vector_dimensions = vector_dimensions
        if self._vector_dimensions is None and isinstance(embedder, LocalEmbedder):
            self._vector_dimensions = embedder.dimensions

        if ensure_schema:
            self.ensure_schema()

    @property
    def db(self) -> Database:
        """Underlying LatticeDB database handle."""
        return self._db

    def ensure_schema(self) -> None:
        """Idempotently declare FTS, property, and optional vector indexes."""
        for fn, args in (
            (self._db.create_node_property_index, (self._entity_label, "name")),
            (self._db.create_node_fts_index, (self._entity_label, "name")),
            (self._db.create_node_fts_index, (self._memory_label, self._text_property)),
        ):
            try:
                fn(*args)
            except LatticeAlreadyExistsError:
                pass

        if self._embedder is not None and self._vector_dimensions is not None:
            if not self._db.has_node_vector_index(self._memory_label, self._vector_property):
                self._db.create_node_vector_index(
                    self._memory_label,
                    self._vector_property,
                    dimensions=self._vector_dimensions,
                )

    def _embed_text(self, text: str) -> Optional["NDArray[np.float32]"]:
        if self._embedder is None:
            return None
        import numpy as np

        if isinstance(self._embedder, (EmbeddingClient, LocalEmbedder)):
            raw: Any = self._embedder.embed(text)
        else:
            raw = self._embedder(text)
        vec = np.ascontiguousarray(raw, dtype=np.float32).reshape(-1)
        if self._vector_dimensions is None:
            self._vector_dimensions = int(vec.shape[0])
            if not self._db.has_node_vector_index(self._memory_label, self._vector_property):
                self._db.create_node_vector_index(
                    self._memory_label,
                    self._vector_property,
                    dimensions=self._vector_dimensions,
                )
        return vec

    def remember(
        self,
        text: str,
        *,
        entities: Sequence[str] = (),
        kind: str = "fact",
        importance: float = 1.0,
        properties: Optional[Mapping[str, PropertyValue]] = None,
        timestamp_ms: Optional[int] = None,
    ) -> int:
        """Store a memory, embed it if configured, and link deduplicated entity mentions."""
        vec = self._embed_text(text)
        now_ms = int(time.time() * 1000) if timestamp_ms is None else int(timestamp_ms)

        node_props: Dict[str, PropertyValue] = {
            self._text_property: text,
            "kind": kind,
            "importance": float(importance),
            "valid_from": now_ms,
        }
        if properties:
            for k, v in properties.items():
                node_props[k] = v

        with self._db.write() as txn:
            mem_ids = txn.batch_insert_nodes(
                [{"labels": [self._memory_label], "properties": node_props}]
            )
            mem_id = mem_ids[0]
            if vec is not None:
                txn.set_vector(mem_id, self._vector_property, vec)

            edge_specs: List[Dict[str, Any]] = []
            seen_entities = set()
            for raw_name in entities:
                clean = raw_name.strip()
                if not clean:
                    continue
                resolved = txn.resolve_entity(self._entity_label, clean)
                if resolved.node_id not in seen_entities:
                    seen_entities.add(resolved.node_id)
                    edge_specs.append(
                        {
                            "source_id": mem_id,
                            "target_id": resolved.node_id,
                            "edge_type": "MENTIONS",
                        }
                    )
            if edge_specs:
                txn.batch_insert_edges(edge_specs)
            txn.commit()
        return mem_id

    def link_entities(
        self,
        source: str,
        relation: str,
        target: str,
        *,
        label: Optional[str] = None,
        properties: Optional[Mapping[str, PropertyValue]] = None,
    ) -> int:
        """Resolve ``source`` and ``target`` entities and create a typed relationship."""
        ent_label = label or self._entity_label
        with self._db.write() as txn:
            src_res = txn.resolve_entity(ent_label, source)
            dst_res = txn.resolve_entity(ent_label, target)
            edge_ids = txn.batch_insert_edges(
                [
                    {
                        "source_id": src_res.node_id,
                        "target_id": dst_res.node_id,
                        "edge_type": relation,
                        "properties": dict(properties) if properties else None,
                    }
                ]
            )
            txn.commit()
        return edge_ids[0]

    def resolve_entity(
        self,
        name: str,
        *,
        label: Optional[str] = None,
        create_if_missing: bool = True,
    ) -> EntityResolutionResult:
        """Resolve or create an entity node in the knowledge graph."""
        ent_label = label or self._entity_label
        if create_if_missing:
            with self._db.write() as txn:
                res = txn.resolve_entity(ent_label, name, create_if_missing=True)
                txn.commit()
                return res
        with self._db.read() as txn:
            return txn.resolve_entity(
                ent_label,
                name,
                create_if_missing=False,
                record_alias=False,
            )

    def recall(
        self,
        query: str,
        *,
        max_tokens: int = 2000,
        max_nodes: int = 25,
        max_hops: int = 2,
        recency_half_life_ms: int = 0,
        reference_time_ms: Optional[int] = None,
        importance_weight: float = 0.25,
        active_only: bool = True,
    ) -> ContextResult:
        """Retrieve hybrid GraphRAG context ranked by BM25, vectors, PPR, recency, and importance."""
        vec = self._embed_text(query)
        has_vec = vec is not None and self._db.has_node_vector_index(
            self._memory_label, self._vector_property
        )
        return self._db.retrieve_context(
            query,
            query_vector=vec if has_vec else None,
            vector_label=self._memory_label if has_vec else None,
            vector_property=self._vector_property if has_vec else None,
            max_tokens=max_tokens,
            max_nodes=max_nodes,
            max_hops=max_hops,
            recency_half_life_ms=recency_half_life_ms,
            reference_time_ms=reference_time_ms,
            importance_property="importance" if importance_weight > 0.0 else None,
            importance_weight=importance_weight,
            active_only=active_only,
        )

    def fork(self) -> "AgentMemoryToolkit":
        """Create an instant Copy-on-Write speculative branch of this memory toolkit."""
        return AgentMemoryToolkit(
            self._db.fork(),
            memory_label=self._memory_label,
            entity_label=self._entity_label,
            text_property=self._text_property,
            vector_property=self._vector_property,
            embedder=self._embedder,
            vector_dimensions=self._vector_dimensions,
            ensure_schema=False,
        )

    def diff(self, base: "AgentMemoryToolkit") -> Dict[str, Any]:
        """Compute the structured graph delta of this toolkit relative to ``base``."""
        return self._db.diff(base.db)

    def merge(self, branch: "AgentMemoryToolkit") -> MergeStats:
        """Atomically merge committed mutations from ``branch`` into this toolkit."""
        return self._db.merge_fork(branch.db)

    @contextmanager
    def branch(self, *, commit_on_exit: bool = False) -> Iterator["AgentMemoryToolkit"]:
        """Context manager yielding a Copy-on-Write branch toolkit (closed on exit)."""
        child = self.fork()
        try:
            yield child
            if commit_on_exit:
                self.merge(child)
        finally:
            child.db.close()

    def openai_tools(self) -> List[Dict[str, Any]]:
        """Return OpenAI / LiteLLM / LangChain compatible JSON-Schema tool definitions."""
        return [
            {
                "type": "function",
                "function": {
                    "name": "lattice_remember",
                    "description": (
                        "Store a fact, observation, or preference in LatticeDB and "
                        "automatically link deduplicated entities."
                    ),
                    "parameters": {
                        "type": "object",
                        "properties": {
                            "text": {"type": "string", "description": "Memory text to persist."},
                            "entities": {
                                "type": "array",
                                "items": {"type": "string"},
                                "description": "Entity names mentioned in this memory.",
                            },
                            "kind": {
                                "type": "string",
                                "description": "Memory category (e.g. 'fact', 'preference').",
                            },
                            "importance": {
                                "type": "number",
                                "description": "Numeric importance score (default 1.0).",
                            },
                        },
                        "required": ["text"],
                    },
                },
            },
            {
                "type": "function",
                "function": {
                    "name": "lattice_recall",
                    "description": (
                        "Retrieve token-budgeted GraphRAG context fusing BM25, vectors, "
                        "Personalized PageRank, recency decay, and importance."
                    ),
                    "parameters": {
                        "type": "object",
                        "properties": {
                            "query": {"type": "string", "description": "Search query."},
                            "max_tokens": {"type": "integer", "description": "Token budget."},
                            "recency_half_life_ms": {
                                "type": "integer",
                                "description": "Optional Ebbinghaus half-life in milliseconds.",
                            },
                        },
                        "required": ["query"],
                    },
                },
            },
            {
                "type": "function",
                "function": {
                    "name": "lattice_link_entities",
                    "description": "Resolve two entities and connect them with a typed edge.",
                    "parameters": {
                        "type": "object",
                        "properties": {
                            "source": {"type": "string"},
                            "relation": {"type": "string"},
                            "target": {"type": "string"},
                        },
                        "required": ["source", "relation", "target"],
                    },
                },
            },
            {
                "type": "function",
                "function": {
                    "name": "lattice_resolve_entity",
                    "description": "Resolve an entity surface form against canonical nodes.",
                    "parameters": {
                        "type": "object",
                        "properties": {
                            "name": {"type": "string"},
                            "label": {"type": "string"},
                            "create_if_missing": {"type": "boolean"},
                        },
                        "required": ["name"],
                    },
                },
            },
            {
                "type": "function",
                "function": {
                    "name": "lattice_query",
                    "description": "Execute a read or write Cypher query against LatticeDB.",
                    "parameters": {
                        "type": "object",
                        "properties": {
                            "cypher": {"type": "string"},
                        },
                        "required": ["cypher"],
                    },
                },
            },
        ]

    def execute_tool(
        self,
        name: str,
        arguments: Union[str, Mapping[str, Any]],
    ) -> Dict[str, Any]:
        """Execute one of :meth:`openai_tools` and return a JSON-serializable dict."""
        parsed: Mapping[str, Any]
        if isinstance(arguments, str):
            loaded = json.loads(arguments) if arguments.strip() else {}
            if not isinstance(loaded, dict):
                raise ValueError("Tool arguments JSON must decode to an object")
            parsed = loaded
        else:
            parsed = arguments

        if name == "lattice_remember":
            entities_raw = parsed.get("entities") or []
            entities = [str(e) for e in entities_raw] if isinstance(entities_raw, list) else []
            node_id = self.remember(
                str(parsed["text"]),
                entities=entities,
                kind=str(parsed.get("kind", "fact")),
                importance=float(parsed.get("importance", 1.0)),
            )
            return {"memory_id": node_id}

        if name == "lattice_recall":
            ctx = self.recall(
                str(parsed["query"]),
                max_tokens=int(parsed.get("max_tokens", 2000)),
                recency_half_life_ms=int(parsed.get("recency_half_life_ms", 0)),
            )
            return {
                "text": ctx.text,
                "estimated_tokens": ctx.estimated_tokens,
                "truncated": ctx.truncated,
                "node_count": len(ctx.nodes),
                "edge_count": len(ctx.edges),
            }

        if name == "lattice_link_entities":
            edge_id = self.link_entities(
                str(parsed["source"]),
                str(parsed["relation"]),
                str(parsed["target"]),
            )
            return {"edge_id": edge_id}

        if name == "lattice_resolve_entity":
            res = self.resolve_entity(
                str(parsed["name"]),
                label=str(parsed["label"]) if parsed.get("label") else None,
                create_if_missing=bool(parsed.get("create_if_missing", True)),
            )
            return {
                "found": res.found,
                "created": res.created,
                "node_id": res.node_id,
                "match_kind": res.match_kind,
                "confidence": res.confidence,
            }

        if name == "lattice_query":
            rows = list(self._db.query(str(parsed["cypher"])))
            return {"rows": rows}

        raise ValueError(f"Unknown LatticeDB agent tool: {name!r}")


class SnapshotSession:
    """Zero-copy 3-way Copy-on-Write snapshot session for S3/R2/GCS/file object stores.

    Opens ``initial_bytes`` without copying via ``deserialize(..., copy=False)``, creates a
    Copy-on-Write working fork carrying the ancestor ``fork_horizon``, and supports
    conflict-free 3-way graph rebasing (:meth:`rebase`) when a concurrent writer updates
    the remote snapshot before ``If-Match`` upload completes.
    """

    def __init__(self, base: Database, working: Database) -> None:
        self._base = base
        self._db = working

    @classmethod
    def from_bytes(cls, initial_bytes: Optional[bytes] = None) -> "SnapshotSession":
        """Create a session from serialized ``.ltdb`` bytes (or an empty database if ``None``)."""
        if initial_bytes is None or len(initial_bytes) == 0:
            base = Database(":memory:")
            base.open()
        else:
            base = deserialize(initial_bytes, copy=False)
        working = base.fork()
        return cls(base, working)

    @property
    def base(self) -> Database:
        """Read-side ancestor snapshot database."""
        return self._base

    @property
    def db(self) -> Database:
        """Writable Copy-on-Write working fork."""
        return self._db

    def diff(self) -> Dict[str, Any]:
        """Structured graph delta of local working changes relative to ``base``."""
        return self._db.diff(self._base)

    def rebase(self, latest_remote_bytes: bytes) -> MergeStats:
        """Rebase local working mutations onto ``latest_remote_bytes`` via 3-way ``merge_fork``."""
        remote_db = deserialize(latest_remote_bytes, copy=False)
        try:
            stats = remote_db.merge_fork(self._db)
            new_working = remote_db.fork()
        except Exception:
            remote_db.close()
            raise

        old_working = self._db
        old_base = self._base
        self._base = remote_db
        self._db = new_working
        old_working.close()
        old_base.close()
        return stats

    def export_bytes(self) -> bytes:
        """Serialize the working database to a complete ``.ltdb`` byte image."""
        return self._db.serialize()

    def close(self) -> None:
        """Close both working and base database handles."""
        if self._db.is_open:
            self._db.close()
        if self._base.is_open:
            self._base.close()

    def __enter__(self) -> "SnapshotSession":
        return self

    def __exit__(self, exc_type: object, exc_val: object, exc_tb: object) -> None:
        self.close()


def sync_snapshot(
    *,
    pull: Callable[[], Tuple[Optional[bytes], str]],
    push: Callable[[bytes, str], bool],
    mutate: Callable[[Database], T],
    max_retries: int = 5,
) -> Tuple[T, int]:
    """Run ``mutate(db)`` against a pulled snapshot and push with automatic 3-way CAS rebase.

    Args:
        pull: Returns ``(snapshot_bytes_or_none, version_token_or_etag)``.
        push: Attempts conditional upload of ``(new_bytes, expected_token)``; returns
            ``True`` on success or ``False`` on CAS / ``If-Match`` conflict.
        mutate: Applies mutations to the writable CoW ``Database`` fork (called once).
        max_retries: Maximum CAS rebase retries after the initial push attempt.

    Returns:
        ``(mutate_return_value, rebase_count)``.
    """
    if max_retries < 0:
        raise ValueError("max_retries must be non-negative")

    initial_bytes, token = pull()
    with SnapshotSession.from_bytes(initial_bytes) as session:
        result = mutate(session.db)
        rebases = 0
        while True:
            payload = session.export_bytes()
            if push(payload, token):
                return result, rebases
            if rebases >= max_retries:
                raise RuntimeError(
                    f"sync_snapshot exceeded max_retries={max_retries} due to concurrent updates"
                )
            latest_bytes, latest_token = pull()
            if latest_bytes is not None and len(latest_bytes) > 0:
                session.rebase(latest_bytes)
            token = latest_token
            rebases += 1


# ============================================================================
# Drop-in Framework Adapters (LangChain, LlamaIndex, Persistent Chat Memory)
# ============================================================================


@dataclass
class LatticeDocument:
    """LangChain ``Document``-compatible container returned when ``langchain_core`` is absent."""

    page_content: str
    metadata: Dict[str, Any] = field(default_factory=dict)
    id: Optional[str] = None


@dataclass
class LatticeTextNode:
    """LlamaIndex ``TextNode``-compatible container returned when ``llama_index`` is absent."""

    text: str
    id_: str
    metadata: Dict[str, Any] = field(default_factory=dict)

    @property
    def node_id(self) -> str:
        return self.id_

    def get_content(self) -> str:
        return self.text


@dataclass
class LatticeScoredNode:
    """LlamaIndex ``NodeWithScore``-compatible container returned when ``llama_index`` is absent."""

    node: LatticeTextNode
    score: float

    @property
    def text(self) -> str:
        return self.node.text

    @property
    def node_id(self) -> str:
        return self.node.node_id

    @property
    def metadata(self) -> Dict[str, Any]:
        return self.node.metadata

    def get_content(self) -> str:
        return self.node.get_content()


@dataclass(frozen=True)
class ChatMessage:
    """A single persisted conversational turn from :class:`LatticeChatMemory`."""

    node_id: int
    session_id: str
    role: str
    content: str
    turn_index: int
    timestamp_ms: int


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


class LatticeLangChainRetriever:
    """Drop-in LangChain retriever backed by LatticeDB hybrid BM25 + HNSW + PPR + Reranker.

    Works with zero third-party dependencies installed (implementing ``invoke``, ``ainvoke``,
    ``get_relevant_documents``, and ``aget_relevant_documents``). When ``langchain-core`` is
    installed, returns native ``langchain_core.documents.Document`` instances and provides
    :meth:`as_langchain_retriever` for strict Pydantic ``BaseRetriever`` pipelines.
    """

    def __init__(
        self,
        db: Database,
        *,
        text_property: str = "text",
        fts_label: Optional[str] = None,
        fts_property: Optional[str] = None,
        vector_label: Optional[str] = None,
        vector_property: Optional[str] = None,
        embedder: Optional[EmbedSource] = None,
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
        recency_half_life_ms: int = 0,
        importance_property: Optional[str] = None,
        importance_weight: float = 0.0,
    ) -> None:
        self._db = db
        self._text_property = text_property
        self._fts_label = fts_label
        self._fts_property = fts_property
        self._vector_label = vector_label
        self._vector_property = vector_property
        self._embedder = embedder
        self._use_hash_embed = use_hash_embed
        self._use_local_embed = use_local_embed
        self._embed_model = embed_model
        self._use_local_rerank = use_local_rerank
        self._rerank_model = rerank_model
        self._rerank_property = rerank_property or text_property
        self._max_nodes = max_nodes
        self._max_hops = max_hops
        self._max_tokens = max_tokens
        self._active_only = active_only
        self._recency_half_life_ms = recency_half_life_ms
        self._importance_property = importance_property
        self._importance_weight = importance_weight

    def _retrieve_ctx(self, query: str) -> ContextResult:
        qvec: Any = None
        if self._embedder is not None:
            if isinstance(self._embedder, (EmbeddingClient, LocalEmbedder)):
                qvec = self._embedder.embed(query)
            else:
                qvec = self._embedder(query)

        return self._db.retrieve_context(
            query,
            query_vector=qvec,
            fts_label=self._fts_label,
            fts_property=self._fts_property,
            vector_label=self._vector_label,
            vector_property=self._vector_property,
            use_hash_embed=self._use_hash_embed,
            use_local_embed=self._use_local_embed,
            embed_model=self._embed_model,
            use_local_rerank=self._use_local_rerank,
            rerank_model=self._rerank_model,
            rerank_property=self._rerank_property if self._use_local_rerank else None,
            max_nodes=self._max_nodes,
            max_hops=self._max_hops,
            max_tokens=self._max_tokens,
            active_only=self._active_only,
            recency_half_life_ms=self._recency_half_life_ms,
            importance_property=self._importance_property,
            importance_weight=self._importance_weight,
        )

    def get_relevant_documents(self, query: str) -> List[Any]:
        """Retrieve ranked graph documents for ``query``."""
        ctx = self._retrieve_ctx(query)
        lc_doc_cls: Any = None
        try:
            lc_docs = importlib.import_module("langchain_core.documents")
            lc_doc_cls = getattr(lc_docs, "Document", None)
        except ImportError:
            lc_doc_cls = None

        docs: List[Any] = []
        for idx, cnode in enumerate(ctx.nodes):
            content = _extract_node_page_content(cnode.properties, self._text_property)
            meta = _build_node_metadata(ctx, idx)
            doc_id = str(cnode.id)
            if lc_doc_cls is not None:
                docs.append(lc_doc_cls(page_content=content, metadata=meta, id=doc_id))
            else:
                docs.append(LatticeDocument(page_content=content, metadata=meta, id=doc_id))
        return docs

    async def aget_relevant_documents(self, query: str) -> List[Any]:
        """Asynchronously retrieve ranked graph documents for ``query``."""
        return await asyncio.to_thread(self.get_relevant_documents, query)

    def invoke(
        self,
        input: Union[str, Mapping[str, Any]],
        config: Optional[Mapping[str, Any]] = None,
        **kwargs: Any,
    ) -> List[Any]:
        """LangChain LCEL ``Runnable.invoke`` entrypoint."""
        _ = (config, kwargs)
        query = input if isinstance(input, str) else str(input.get("query", ""))
        return self.get_relevant_documents(query)

    async def ainvoke(
        self,
        input: Union[str, Mapping[str, Any]],
        config: Optional[Mapping[str, Any]] = None,
        **kwargs: Any,
    ) -> List[Any]:
        """LangChain LCEL ``Runnable.ainvoke`` entrypoint."""
        _ = (config, kwargs)
        query = input if isinstance(input, str) else str(input.get("query", ""))
        return await self.aget_relevant_documents(query)


class LatticeLlamaIndexRetriever:
    """Drop-in LlamaIndex retriever backed by LatticeDB hybrid BM25 + HNSW + PPR + Reranker.

    Accepts either a plain query string or a LlamaIndex ``QueryBundle`` (``.query_str``).
    Returns native ``llama_index.core.schema.NodeWithScore`` objects when ``llama-index-core``
    is installed, or :class:`LatticeScoredNode` objects with an identical surface otherwise.
    """

    def __init__(
        self,
        db: Database,
        *,
        text_property: str = "text",
        fts_label: Optional[str] = None,
        fts_property: Optional[str] = None,
        vector_label: Optional[str] = None,
        vector_property: Optional[str] = None,
        embedder: Optional[EmbedSource] = None,
        use_hash_embed: bool = False,
        use_local_embed: bool = False,
        embed_model: Optional[str] = None,
        use_local_rerank: bool = False,
        rerank_model: Optional[str] = None,
        rerank_property: Optional[str] = None,
        similarity_top_k: int = 10,
        max_hops: int = 2,
        max_tokens: int = 2000,
    ) -> None:
        self._inner = LatticeLangChainRetriever(
            db,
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
            rerank_property=rerank_property,
            max_nodes=similarity_top_k,
            max_hops=max_hops,
            max_tokens=max_tokens,
        )
        self._text_property = text_property

    def retrieve(self, str_or_query_bundle: Any) -> List[Any]:
        """Retrieve ranked ``NodeWithScore`` items for a string or ``QueryBundle``."""
        if isinstance(str_or_query_bundle, str):
            query = str_or_query_bundle
        else:
            query = str(getattr(str_or_query_bundle, "query_str", str_or_query_bundle))

        ctx = self._inner._retrieve_ctx(query)
        li_text_node: Any = None
        li_node_with_score: Any = None
        try:
            li_schema = importlib.import_module("llama_index.core.schema")
            li_text_node = getattr(li_schema, "TextNode", None)
            li_node_with_score = getattr(li_schema, "NodeWithScore", None)
        except ImportError:
            pass

        results: List[Any] = []
        for idx, cnode in enumerate(ctx.nodes):
            text = _extract_node_page_content(cnode.properties, self._text_property)
            meta = _build_node_metadata(ctx, idx)
            nid = str(cnode.id)
            score = float(cnode.score)
            if li_text_node is not None and li_node_with_score is not None:
                tnode = li_text_node(text=text, id_=nid, metadata=meta)
                results.append(li_node_with_score(node=tnode, score=score))
            else:
                results.append(
                    LatticeScoredNode(
                        node=LatticeTextNode(text=text, id_=nid, metadata=meta),
                        score=score,
                    )
                )
        return results

    async def aretrieve(self, str_or_query_bundle: Any) -> List[Any]:
        """Asynchronously retrieve ranked ``NodeWithScore`` items."""
        return await asyncio.to_thread(self.retrieve, str_or_query_bundle)


class LatticeChatMemory:
    """Graph-native persistent conversational memory with entity linking & temporal recall.

    Models multi-turn conversations as:
      ``(:ChatSession {session_id})-[:HAS_TURN]->(:ChatTurn {role, text, turn_index, valid_from})``
      ``(:ChatTurn)-[:NEXT_TURN]->(:ChatTurn)``
      ``(:ChatTurn)-[:MENTIONS]->(:Entity {name})``
    """

    def __init__(
        self,
        db: Database,
        *,
        session_id: str = "default",
        entity_label: str = "Entity",
        embedder: Optional[EmbedSource] = None,
        vector_dimensions: Optional[int] = None,
    ) -> None:
        self._db = db
        self._session_id = session_id
        self._entity_label = entity_label
        self._embedder = embedder
        self._vector_dimensions = vector_dimensions
        if self._vector_dimensions is None and isinstance(embedder, LocalEmbedder):
            self._vector_dimensions = embedder.dimensions
        self._ensure_schema()

    @property
    def session_id(self) -> str:
        return self._session_id

    def _ensure_schema(self) -> None:
        for fn, args in (
            (self._db.create_node_property_index, ("ChatSession", "session_id")),
            (self._db.create_node_property_index, ("ChatTurn", "session_id")),
            (self._db.create_node_property_index, (self._entity_label, "name")),
            (self._db.create_node_fts_index, ("ChatTurn", "text")),
            (self._db.create_node_fts_index, (self._entity_label, "name")),
        ):
            try:
                fn(*args)
            except LatticeAlreadyExistsError:
                pass

        if self._embedder is not None and self._vector_dimensions is not None:
            if not self._db.has_node_vector_index("ChatTurn", "embedding"):
                self._db.create_node_vector_index(
                    "ChatTurn",
                    "embedding",
                    dimensions=self._vector_dimensions,
                )

    def _embed_text(self, text: str) -> Optional["NDArray[np.float32]"]:
        if self._embedder is None:
            return None
        import numpy as np

        if isinstance(self._embedder, (EmbeddingClient, LocalEmbedder)):
            raw: Any = self._embedder.embed(text)
        else:
            raw = self._embedder(text)
        vec = np.ascontiguousarray(raw, dtype=np.float32).reshape(-1)
        if self._vector_dimensions is None:
            self._vector_dimensions = int(vec.shape[0])
            if not self._db.has_node_vector_index("ChatTurn", "embedding"):
                self._db.create_node_vector_index(
                    "ChatTurn",
                    "embedding",
                    dimensions=self._vector_dimensions,
                )
        return vec

    def add_message(
        self,
        role: str,
        content: str,
        *,
        entities: Sequence[str] = (),
        importance: float = 1.0,
        metadata: Optional[Mapping[str, PropertyValue]] = None,
        timestamp_ms: Optional[int] = None,
    ) -> int:
        """Append a conversational turn, link to the previous turn, and resolve entities."""
        now_ms = int(time.time() * 1000) if timestamp_ms is None else int(timestamp_ms)
        rendered = f"{role}: {content}"
        vec = self._embed_text(rendered)

        existing = list(
            self._db.query(
                "MATCH (s:ChatSession {session_id: $sid}) "
                "OPTIONAL MATCH (s)-[:HAS_TURN]->(t:ChatTurn) "
                "RETURN id(s) AS sid_node, id(t) AS tid, t.turn_index AS idx "
                "ORDER BY idx DESC LIMIT 1",
                parameters={"sid": self._session_id},
            )
        )

        session_node_id: Optional[int] = None
        prev_turn_id: Optional[int] = None
        next_idx = 0
        if existing and existing[0]["sid_node"] is not None:
            session_node_id = int(cast(Any, existing[0]["sid_node"]))
            if existing[0]["tid"] is not None:
                prev_turn_id = int(cast(Any, existing[0]["tid"]))
                next_idx = int(cast(Any, existing[0]["idx"] or 0)) + 1

        props: Dict[str, PropertyValue] = {
            "session_id": self._session_id,
            "role": role,
            "content": content,
            "text": rendered,
            "turn_index": next_idx,
            "importance": float(importance),
            "valid_from": now_ms,
        }
        if metadata:
            for k, v in metadata.items():
                if k not in props:
                    props[k] = v

        with self._db.write() as txn:
            if session_node_id is None:
                s_ids = txn.batch_insert_nodes(
                    [
                        {
                            "labels": ["ChatSession"],
                            "properties": {
                                "session_id": self._session_id,
                                "created_at": now_ms,
                            },
                        }
                    ]
                )
                session_node_id = s_ids[0]

            t_ids = txn.batch_insert_nodes([{"labels": ["ChatTurn"], "properties": props}])
            turn_id = t_ids[0]
            if vec is not None:
                txn.set_vector(turn_id, "embedding", vec)

            edges: List[Dict[str, Any]] = [
                {
                    "source_id": session_node_id,
                    "target_id": turn_id,
                    "edge_type": "HAS_TURN",
                    "properties": {"turn_index": next_idx, "valid_from": now_ms},
                }
            ]
            if prev_turn_id is not None:
                edges.append(
                    {
                        "source_id": prev_turn_id,
                        "target_id": turn_id,
                        "edge_type": "NEXT_TURN",
                    }
                )

            seen_ent = set()
            for raw_ent in entities:
                clean = raw_ent.strip()
                if not clean:
                    continue
                res = txn.resolve_entity(self._entity_label, clean)
                if res.node_id not in seen_ent:
                    seen_ent.add(res.node_id)
                    edges.append(
                        {
                            "source_id": turn_id,
                            "target_id": res.node_id,
                            "edge_type": "MENTIONS",
                        }
                    )

            txn.batch_insert_edges(edges)
            txn.commit()
        return turn_id

    def add_user_message(self, content: str, *, entities: Sequence[str] = ()) -> int:
        """Append a ``user`` message turn."""
        return self.add_message("user", content, entities=entities)

    def add_ai_message(self, content: str, *, entities: Sequence[str] = ()) -> int:
        """Append an ``assistant`` message turn."""
        return self.add_message("assistant", content, entities=entities)

    def get_messages(
        self,
        *,
        limit: Optional[int] = None,
        as_of_ms: Optional[int] = None,
    ) -> List[ChatMessage]:
        """Return chronological messages for this session (optionally point-in-time ``as_of_ms``)."""
        if as_of_ms is not None:
            cypher = (
                "MATCH (:ChatSession {session_id: $sid})-[:HAS_TURN]->(t:ChatTurn) AS OF $ts "
                "RETURN id(t) AS id, t.role AS role, t.content AS content, "
                "t.turn_index AS idx, t.valid_from AS ts ORDER BY idx ASC"
            )
            params: Dict[str, PropertyValue] = {"sid": self._session_id, "ts": int(as_of_ms)}
        else:
            cypher = (
                "MATCH (:ChatSession {session_id: $sid})-[:HAS_TURN]->(t:ChatTurn) "
                "RETURN id(t) AS id, t.role AS role, t.content AS content, "
                "t.turn_index AS idx, t.valid_from AS ts ORDER BY idx ASC"
            )
            params = {"sid": self._session_id}

        rows = list(self._db.query(cypher, parameters=params))
        if limit is not None and limit >= 0 and len(rows) > limit:
            rows = rows[-limit:]

        return [
            ChatMessage(
                node_id=int(cast(Any, r["id"])),
                session_id=self._session_id,
                role=str(r["role"]),
                content=str(r["content"]),
                turn_index=int(cast(Any, r["idx"])),
                timestamp_ms=int(cast(Any, r["ts"] or 0)),
            )
            for r in rows
        ]

    def to_openai_messages(self, *, limit: Optional[int] = None) -> List[Dict[str, str]]:
        """Format conversation history as OpenAI / Anthropic ``[{"role", "content"}]`` dicts."""
        return [
            {"role": m.role, "content": m.content} for m in self.get_messages(limit=limit)
        ]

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
        """Retrieve relevant historical turns and linked entities via hybrid PPR."""
        vec = self._embed_text(query)
        has_vec = vec is not None and self._db.has_node_vector_index("ChatTurn", "embedding")
        return self._db.retrieve_context(
            query,
            fts_label="ChatTurn",
            fts_property="text",
            query_vector=vec if has_vec else None,
            vector_label="ChatTurn" if has_vec else None,
            vector_property="embedding" if has_vec else None,
            max_tokens=max_tokens,
            max_nodes=max_nodes,
            max_hops=max_hops,
            use_local_rerank=use_local_rerank,
            rerank_model=rerank_model,
            rerank_property="text" if use_local_rerank else None,
        )

    def clear(self) -> int:
        """Delete all turns in this session and return the number of deleted turn nodes."""
        rows = list(
            self._db.query(
                "MATCH (t:ChatTurn {session_id: $sid}) DETACH DELETE t RETURN count(t) AS c",
                parameters={"sid": self._session_id},
            )
        )
        return int(cast(Any, rows[0]["c"])) if rows else 0
