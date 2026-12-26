"""Agent memory toolkits, speculative CoW branching, and 3-way snapshot sync helpers."""

from __future__ import annotations

import json
import time
from contextlib import contextmanager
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
