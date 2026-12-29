"""Drop-in LlamaIndex PropertyGraphStore & Retriever adapters for LatticeDB.

Dynamically subclasses ``llama_index.core`` base classes (``PropertyGraphStore``,
``BaseRetriever``) when ``llama-index-core`` is installed, and falls back to clean
protocol-compatible containers (``SimpleGraphNode``, ``SimpleRelation``,
``LatticeTextNode``, ``LatticeScoredNode``) otherwise.
"""

from __future__ import annotations

import asyncio
import importlib
from collections import deque
from dataclasses import dataclass, field
from typing import (
    TYPE_CHECKING,
    Any,
    Deque,
    Dict,
    List,
    Mapping,
    Optional,
    Sequence,
    Set,
    Tuple,
    Union,
    cast,
)

from latticedb._bindings import LatticeAlreadyExistsError
from latticedb.database import Database
from latticedb.integrations.langchain import (
    _build_node_metadata,
    _coerce_property_value,
    _distance_to_similarity,
    _embed_batch,
    _embed_single,
    _extract_node_page_content,
)
from latticedb.transaction import Transaction
from latticedb.types import ContextResult, Edge, Node, PropertyValue

if TYPE_CHECKING:
    import numpy as np
    from numpy.typing import NDArray


# ============================================================================
# Lightweight Protocol-Compatible Fallbacks & Dynamic LlamaIndex Discovery
# ============================================================================


@dataclass
class LatticeTextNode:
    """LlamaIndex ``TextNode``-compatible container when ``llama_index`` is absent."""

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
    """LlamaIndex ``NodeWithScore``-compatible container when ``llama_index`` is absent."""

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


@dataclass
class SimpleGraphNode:
    """LlamaIndex ``EntityNode`` / ``ChunkNode``-compatible graph node container."""

    name: str = ""
    label: str = "Entity"
    properties: Dict[str, Any] = field(default_factory=dict)
    embedding: Optional[List[float]] = None
    text: Optional[str] = None
    id_: Optional[str] = None

    @property
    def id(self) -> str:
        if self.id_ is not None and self.id_ != "":
            return self.id_
        return self.name


@dataclass
class SimpleRelation:
    """LlamaIndex ``Relation``-compatible edge container with temporal ``valid_from_ms``."""

    label: str
    source_id: str
    target_id: str
    properties: Dict[str, Any] = field(default_factory=dict)
    valid_from_ms: Optional[int] = None


class _FallbackPropertyGraphStore:
    """Fallback base class when ``llama_index.core.graph_stores`` is not installed."""

    supports_structured_queries: bool = True
    supports_vector_queries: bool = True

    @property
    def client(self) -> Any:
        raise NotImplementedError


class _FallbackLlamaRetriever:
    """Fallback base class when ``llama_index.core.retrievers`` is not installed."""

    def _retrieve(self, query_bundle: Any) -> List[Any]:
        raise NotImplementedError

    def retrieve(self, str_or_query_bundle: Any) -> List[Any]:
        return self._retrieve(str_or_query_bundle)

    async def aretrieve(self, str_or_query_bundle: Any) -> List[Any]:
        return await asyncio.to_thread(self.retrieve, str_or_query_bundle)


if TYPE_CHECKING:
    _PropertyGraphStoreBase = _FallbackPropertyGraphStore
    _LlamaRetrieverBase = _FallbackLlamaRetriever
else:
    try:
        _li_gs_mod = importlib.import_module("llama_index.core.graph_stores.types")
        _PropertyGraphStoreBase = getattr(
            _li_gs_mod,
            "PropertyGraphStore",
            _FallbackPropertyGraphStore,
        )
    except ImportError:
        _PropertyGraphStoreBase = _FallbackPropertyGraphStore

    try:
        _li_ret_mod = importlib.import_module("llama_index.core.retrievers")
        _LlamaRetrieverBase = getattr(
            _li_ret_mod,
            "BaseRetriever",
            _FallbackLlamaRetriever,
        )
    except ImportError:
        _LlamaRetrieverBase = _FallbackLlamaRetriever


def _make_graph_node(
    *,
    key: str,
    label: str,
    name: str,
    text: Optional[str],
    properties: Dict[str, Any],
    embedding: Optional[List[float]] = None,
) -> Any:
    """Instantiate native LlamaIndex ``EntityNode`` / ``ChunkNode`` if installed."""
    try:
        li_gs = importlib.import_module("llama_index.core.graph_stores.types")
    except ImportError:
        li_gs = None

    if li_gs is not None:
        if text is not None and label in ("text_chunk", "Chunk", "Section"):
            chunk_cls = getattr(li_gs, "ChunkNode", None)
            if chunk_cls is not None:
                return chunk_cls(
                    text=text,
                    id_=key,
                    label=label,
                    properties=properties,
                    embedding=embedding,
                )
        entity_cls = getattr(li_gs, "EntityNode", None)
        if entity_cls is not None:
            return entity_cls(
                name=name or key,
                label=label,
                properties=properties,
                embedding=embedding,
            )

    return SimpleGraphNode(
        name=name or key,
        label=label,
        properties=properties,
        embedding=embedding,
        text=text,
        id_=key,
    )


def _make_relation(
    *,
    label: str,
    source_id: str,
    target_id: str,
    properties: Dict[str, Any],
) -> Any:
    try:
        li_gs = importlib.import_module("llama_index.core.graph_stores.types")
        rel_cls = getattr(li_gs, "Relation", None)
    except ImportError:
        rel_cls = None

    if rel_cls is not None:
        return rel_cls(
            label=label,
            source_id=source_id,
            target_id=target_id,
            properties=properties,
        )
    v_from = properties.get("valid_from")
    return SimpleRelation(
        label=label,
        source_id=source_id,
        target_id=target_id,
        properties=properties,
        valid_from_ms=int(v_from) if isinstance(v_from, int) else None,
    )


def _make_scored_node(
    *,
    text: str,
    node_id: str,
    metadata: Dict[str, Any],
    score: float,
) -> Any:
    try:
        li_schema = importlib.import_module("llama_index.core.schema")
        li_text_node = getattr(li_schema, "TextNode", None)
        li_node_with_score = getattr(li_schema, "NodeWithScore", None)
    except ImportError:
        li_text_node = None
        li_node_with_score = None

    if li_text_node is not None and li_node_with_score is not None:
        tnode = li_text_node(text=text, id_=node_id, metadata=metadata)
        return li_node_with_score(node=tnode, score=score)
    return LatticeScoredNode(
        node=LatticeTextNode(text=text, id_=node_id, metadata=metadata),
        score=score,
    )


# ============================================================================
# 1. LatticePropertyGraphStore
# ============================================================================


class LatticePropertyGraphStore(_PropertyGraphStoreBase):
    """Drop-in LlamaIndex ``PropertyGraphStore`` backed by LatticeDB.

    Uses :meth:`Transaction.upsert_node_by_key` for O(1) idempotent node upserts
    and :meth:`Transaction.assert_temporal_edge` when relations carry temporal
    ``valid_from_ms`` validity timestamps.
    """

    supports_structured_queries: bool = True
    supports_vector_queries: bool = True

    def __init__(
        self,
        db: Database,
        *,
        default_label: str = "Entity",
        key_property: str = "id",
        text_property: str = "text",
        vector_property: str = "embedding",
        embedder: Optional[Any] = None,
        dimensions: Optional[int] = None,
        metric: str = "cosine",
        ef_search: int = 64,
    ) -> None:
        try:
            super().__init__()
        except TypeError:
            pass
        self._db = db
        self._default_label = default_label
        self._key_property = key_property
        self._text_property = text_property
        self._vector_property = vector_property
        self._embedder = embedder
        self._dimensions = dimensions
        self._default_hash_dims = dimensions if dimensions is not None else 128
        self._metric = metric
        self._ef_search = ef_search
        self._indexed_labels: Set[str] = set()
        self._vector_labels: Set[str] = set()
        self._ensure_label_indexes(default_label)

    @property
    def client(self) -> Database:
        """Underlying LatticeDB :class:`Database` handle."""
        return self._db

    @property
    def db(self) -> Database:
        """Underlying LatticeDB :class:`Database` handle."""
        return self._db

    def _ensure_label_indexes(self, label: str) -> None:
        if label in self._indexed_labels:
            return
        for prop in (self._key_property, "name"):
            try:
                self._db.create_node_property_index(label, prop)
            except LatticeAlreadyExistsError:
                pass
        for fts_prop in ("name", self._text_property):
            if not self._db.has_node_fts_index(label, fts_prop):
                try:
                    self._db.create_node_fts_index(label, fts_prop)
                except LatticeAlreadyExistsError:
                    pass
        self._indexed_labels.add(label)

    def _ensure_vector_index(self, label: str, dims: int) -> None:
        if not self._db.has_node_vector_index(label, self._vector_property):
            try:
                self._db.create_node_vector_index(
                    label,
                    self._vector_property,
                    dimensions=dims,
                    metric=self._metric,
                )
            except LatticeAlreadyExistsError:
                pass
        self._vector_labels.add(label)
        if self._dimensions is None:
            self._dimensions = dims

    def _extract_node_spec(
        self,
        raw: Any,
    ) -> Tuple[str, str, Dict[str, PropertyValue], Optional[List[float]], Optional[str]]:
        """Parse ``(label, key, properties, explicit_embedding, embed_source_text)``."""
        if isinstance(raw, Mapping):
            label = str(raw.get("label") or self._default_label)
            raw_props = dict(raw.get("properties") or raw.get("metadata") or {})
            name_val = raw.get("name") or raw_props.get("name")
            text_val = raw.get("text") or raw_props.get(self._text_property)
            key_val = (
                raw.get("id")
                or raw.get("id_")
                or raw.get(self._key_property)
                or name_val
            )
            if key_val is None:
                raise ValueError("Graph node dict must include 'id', 'id_', or 'name'")
            emb_raw = raw.get("embedding")
        else:
            label = str(getattr(raw, "label", None) or self._default_label)
            raw_obj_props = getattr(raw, "properties", None)
            if raw_obj_props is None:
                raw_obj_props = getattr(raw, "metadata", None)
            raw_props = dict(raw_obj_props) if isinstance(raw_obj_props, Mapping) else {}
            name_val = getattr(raw, "name", None) or raw_props.get("name")
            text_val = getattr(raw, "text", None) or raw_props.get(self._text_property)
            key_val = (
                getattr(raw, "id_", None)
                or getattr(raw, "id", None)
                or getattr(raw, "node_id", None)
                or name_val
            )
            if key_val is None or key_val == "":
                raise ValueError("Graph node object must provide 'id', 'id_', or 'name'")
            emb_raw = getattr(raw, "embedding", None)

        key_str = str(key_val)
        props: Dict[str, PropertyValue] = {}
        for pk, pv in raw_props.items():
            if pk != self._vector_property:
                props[str(pk)] = _coerce_property_value(pv)
        if name_val is not None and str(name_val) != "":
            props["name"] = str(name_val)
        elif "name" not in props:
            props["name"] = key_str
        if text_val is not None and str(text_val) != "":
            props[self._text_property] = str(text_val)

        explicit_emb: Optional[List[float]] = None
        if emb_raw is not None:
            explicit_emb = [float(x) for x in emb_raw]

        source_text: Optional[str] = None
        if explicit_emb is None and self._embedder is not None:
            if isinstance(props.get(self._text_property), str):
                source_text = str(props[self._text_property])
            elif isinstance(props.get("name"), str):
                source_text = str(props["name"])

        return label, key_str, props, explicit_emb, source_text

    def upsert_nodes(self, nodes: Sequence[Any]) -> None:
        """Idempotently create or update property-graph nodes via ``upsert_node_by_key``."""
        if not nodes:
            return

        import numpy as np

        parsed: List[
            Tuple[str, str, Dict[str, PropertyValue], Optional[List[float]], Optional[str]]
        ] = []
        texts_to_embed: List[str] = []
        embed_indices: List[int] = []

        for idx, item in enumerate(nodes):
            spec = self._extract_node_spec(item)
            self._ensure_label_indexes(spec[0])
            parsed.append(spec)
            if spec[3] is None and spec[4] is not None:
                texts_to_embed.append(spec[4])
                embed_indices.append(idx)

        computed_vecs: Dict[int, "NDArray[np.float32]"] = {}
        if texts_to_embed:
            batch_vecs = _embed_batch(
                self._embedder,
                texts_to_embed,
                default_dimensions=self._default_hash_dims,
            )
            for pos, target_idx in enumerate(embed_indices):
                computed_vecs[target_idx] = batch_vecs[pos]

        resolved_vecs: Dict[int, "NDArray[np.float32]"] = {}
        for idx, (label, _, _, explicit_emb, _) in enumerate(parsed):
            if explicit_emb is not None:
                vec = np.ascontiguousarray(explicit_emb, dtype=np.float32).reshape(-1)
                self._ensure_vector_index(label, int(vec.shape[0]))
                resolved_vecs[idx] = vec
            elif idx in computed_vecs:
                vec = computed_vecs[idx]
                self._ensure_vector_index(label, int(vec.shape[0]))
                resolved_vecs[idx] = vec

        with self._db.write() as txn:
            for idx, (label, key_str, props, _, _) in enumerate(parsed):
                upserted = txn.upsert_node_by_key(
                    label,
                    self._key_property,
                    key_str,
                    props,
                )
                if idx in resolved_vecs:
                    txn.set_vector(upserted.node_id, self._vector_property, resolved_vecs[idx])
            txn.commit()

    def _find_node_id_by_key(self, txn: Transaction, key_str: str) -> Optional[int]:
        for lbl in list(self._indexed_labels):
            found = txn.find_nodes_by_label_property(
                lbl,
                self._key_property,
                key_str,
                limit=1,
            )
            if found:
                return found[0]

        q_res = txn.query(
            f"MATCH (n) WHERE n.`{self._key_property}` = $k RETURN id(n) AS id LIMIT 1",
            parameters={"k": key_str},
        )
        rows = list(q_res)
        if rows and rows[0].get("id") is not None:
            return int(cast(Any, rows[0]["id"]))
        return None

    def _resolve_or_upsert_endpoint(
        self,
        txn: Transaction,
        key_str: str,
        label: Optional[str],
    ) -> int:
        existing_id = self._find_node_id_by_key(txn, key_str)
        if existing_id is not None:
            return existing_id
        target_label = label or self._default_label
        res = txn.upsert_node_by_key(
            target_label,
            self._key_property,
            key_str,
            {"name": key_str},
        )
        return res.node_id

    def upsert_relations(self, relations: Sequence[Any]) -> None:
        """Upsert relations, using ``assert_temporal_edge`` when ``valid_from_ms`` is present."""
        if not relations:
            return

        prepared: List[
            Tuple[
                str,
                str,
                str,
                Optional[str],
                Optional[str],
                Dict[str, PropertyValue],
                Optional[int],
                bool,
                bool,
            ]
        ] = []

        for rel in relations:
            if isinstance(rel, Mapping):
                rel_type = str(rel.get("label") or rel.get("type") or "RELATED_TO")
                src_key = str(rel["source_id"])
                dst_key = str(rel["target_id"])
                src_lbl = str(rel["source_label"]) if rel.get("source_label") else None
                dst_lbl = str(rel["target_label"]) if rel.get("target_label") else None
                raw_props = dict(rel.get("properties") or {})
                v_from = rel.get("valid_from_ms")
                supersede = bool(rel.get("supersede_active", True))
                coalesce = bool(rel.get("coalesce_same_target", True))
            else:
                rel_type = str(
                    getattr(rel, "label", None)
                    or getattr(rel, "type", None)
                    or "RELATED_TO"
                )
                src_key = str(getattr(rel, "source_id"))
                dst_key = str(getattr(rel, "target_id"))
                src_lbl_raw = getattr(rel, "source_label", None)
                dst_lbl_raw = getattr(rel, "target_label", None)
                src_lbl = str(src_lbl_raw) if src_lbl_raw else None
                dst_lbl = str(dst_lbl_raw) if dst_lbl_raw else None
                raw_obj_props = getattr(rel, "properties", None)
                raw_props = dict(raw_obj_props) if isinstance(raw_obj_props, Mapping) else {}
                v_from = getattr(rel, "valid_from_ms", None)
                supersede = bool(getattr(rel, "supersede_active", True))
                coalesce = bool(getattr(rel, "coalesce_same_target", True))

            if src_lbl:
                self._ensure_label_indexes(src_lbl)
            if dst_lbl:
                self._ensure_label_indexes(dst_lbl)

            if v_from is None and "valid_from_ms" in raw_props:
                v_from = raw_props.pop("valid_from_ms")
            elif v_from is None and "valid_from" in raw_props and "valid_to" not in raw_props:
                v_from = raw_props.get("valid_from")

            valid_from_ms = int(v_from) if v_from is not None else None
            clean_props: Dict[str, PropertyValue] = {
                str(k): _coerce_property_value(v) for k, v in raw_props.items()
            }
            prepared.append(
                (
                    rel_type,
                    src_key,
                    dst_key,
                    src_lbl,
                    dst_lbl,
                    clean_props,
                    valid_from_ms,
                    supersede,
                    coalesce,
                )
            )

        with self._db.write() as txn:
            for (
                rel_type,
                src_key,
                dst_key,
                src_lbl,
                dst_lbl,
                clean_props,
                valid_from_ms,
                supersede,
                coalesce,
            ) in prepared:
                src_id = self._resolve_or_upsert_endpoint(txn, src_key, src_lbl)
                dst_id = self._resolve_or_upsert_endpoint(txn, dst_key, dst_lbl)
                if valid_from_ms is not None:
                    temporal_props = {
                        k: v for k, v in clean_props.items() if k != "valid_from"
                    }
                    txn.assert_temporal_edge(
                        src_id,
                        dst_id,
                        rel_type,
                        valid_from_ms,
                        properties=temporal_props if temporal_props else None,
                        supersede_active=supersede,
                        coalesce_same_target=coalesce,
                    )
                else:
                    existing_edges = txn.get_outgoing_edges(src_id)
                    matched_edge: Optional[Edge] = None
                    for edge in existing_edges:
                        if edge.target_id == dst_id and edge.edge_type == rel_type:
                            matched_edge = edge
                            break
                    if matched_edge is not None:
                        for pk, pv in clean_props.items():
                            txn.set_edge_property(matched_edge.id, pk, pv)
                    else:
                        txn.create_edge(
                            src_id,
                            dst_id,
                            rel_type,
                            properties=clean_props if clean_props else None,
                        )
            txn.commit()

    def _hydrate_graph_node(self, node: Node) -> Any:
        label = node.labels[0] if node.labels else self._default_label
        raw_key = node.properties.get(self._key_property)
        key_str = str(raw_key) if raw_key is not None else str(node.id)
        raw_name = node.properties.get("name")
        name_str = str(raw_name) if raw_name is not None else key_str
        raw_text = node.properties.get(self._text_property)
        text_str = str(raw_text) if isinstance(raw_text, str) else None

        clean_props: Dict[str, Any] = {}
        for k, v in node.properties.items():
            if k in (self._key_property, self._vector_property):
                continue
            if type(v).__name__ == "ndarray":
                continue
            clean_props[k] = v

        return _make_graph_node(
            key=key_str,
            label=label,
            name=name_str,
            text=text_str,
            properties=clean_props,
        )

    def _node_key_str(self, node: Node) -> str:
        raw_key = node.properties.get(self._key_property)
        return str(raw_key) if raw_key is not None else str(node.id)

    def get(
        self,
        properties: Optional[Mapping[str, Any]] = None,
        ids: Optional[Sequence[str]] = None,
    ) -> List[Any]:
        """Fetch property-graph nodes matching ``ids`` and/or ``properties``."""
        candidate_nids: List[int] = []
        seen: Set[int] = set()

        with self._db.read() as txn:
            if ids is not None:
                for raw_id in ids:
                    key_str = str(raw_id)
                    found_id = self._find_node_id_by_key(txn, key_str)
                    if found_id is None and key_str.isdigit():
                        maybe_node = txn.get_node(int(key_str))
                        if maybe_node is not None:
                            found_id = maybe_node.id
                    if found_id is not None and found_id not in seen:
                        seen.add(found_id)
                        candidate_nids.append(found_id)
            else:
                rows = list(txn.query("MATCH (n) RETURN id(n) AS id ORDER BY id"))
                for r in rows:
                    nid = int(cast(Any, r["id"]))
                    if nid not in seen:
                        seen.add(nid)
                        candidate_nids.append(nid)

            results: List[Any] = []
            for nid in candidate_nids:
                node = txn.get_node(nid)
                if node is None:
                    continue
                if properties:
                    if not all(
                        node.properties.get(str(pk)) == _coerce_property_value(pv)
                        for pk, pv in properties.items()
                    ):
                        continue
                results.append(self._hydrate_graph_node(node))
        return results

    def get_triplets(
        self,
        entity_names: Optional[Sequence[str]] = None,
        relation_names: Optional[Sequence[str]] = None,
        properties: Optional[Mapping[str, Any]] = None,
        ids: Optional[Sequence[str]] = None,
    ) -> List[Tuple[Any, Any, Any]]:
        """Return ``(source_node, relation, target_node)`` triplets matching filters."""
        name_filter = {str(n) for n in entity_names} if entity_names else None
        rel_filter = {str(r) for r in relation_names} if relation_names else None
        id_filter = {str(i) for i in ids} if ids else None

        triplets: List[Tuple[Any, Any, Any]] = []
        with self._db.read() as txn:
            all_rows = list(txn.query("MATCH (n) RETURN id(n) AS id ORDER BY id"))
            for row in all_rows:
                src_node = txn.get_node(int(cast(Any, row["id"])))
                if src_node is None:
                    continue
                for edge in txn.get_outgoing_edges(src_node.id):
                    if rel_filter is not None and edge.edge_type not in rel_filter:
                        continue
                    dst_node = txn.get_node(edge.target_id)
                    if dst_node is None:
                        continue

                    src_key = self._node_key_str(src_node)
                    dst_key = self._node_key_str(dst_node)
                    src_name = str(src_node.properties.get("name", src_key))
                    dst_name = str(dst_node.properties.get("name", dst_key))

                    if name_filter is not None:
                        if src_name not in name_filter and dst_name not in name_filter:
                            continue
                    if id_filter is not None:
                        if src_key not in id_filter and dst_key not in id_filter:
                            continue
                    if properties:
                        src_ok = all(
                            src_node.properties.get(str(k)) == _coerce_property_value(v)
                            for k, v in properties.items()
                        )
                        dst_ok = all(
                            dst_node.properties.get(str(k)) == _coerce_property_value(v)
                            for k, v in properties.items()
                        )
                        edge_ok = all(
                            edge.properties.get(str(k)) == _coerce_property_value(v)
                            for k, v in properties.items()
                        )
                        if not (src_ok or dst_ok or edge_ok):
                            continue

                    rel_obj = _make_relation(
                        label=edge.edge_type,
                        source_id=src_key,
                        target_id=dst_key,
                        properties=dict(edge.properties),
                    )
                    triplets.append(
                        (
                            self._hydrate_graph_node(src_node),
                            rel_obj,
                            self._hydrate_graph_node(dst_node),
                        )
                    )
        return triplets

    def get_rel_map(
        self,
        graph_nodes: Optional[Sequence[Any]] = None,
        depth: int = 2,
        limit: int = 30,
        ignore_rels: Optional[Sequence[str]] = None,
        *,
        as_of_ms: Optional[int] = None,
        active_only: bool = False,
    ) -> List[Tuple[Any, Any, Any]]:
        """Traverse up to ``depth`` hops from ``graph_nodes`` and return triplets."""
        if depth <= 0 or limit <= 0:
            return []
        ignored = {str(r) for r in ignore_rels} if ignore_rels else set()

        triplets: List[Tuple[Any, Any, Any]] = []
        seen_edges: Set[int] = set()

        with self._db.read() as txn:
            seed_nids: List[int] = []
            if graph_nodes is None:
                rows = list(txn.query("MATCH (n) RETURN id(n) AS id ORDER BY id"))
                seed_nids = [int(cast(Any, r["id"])) for r in rows]
            else:
                for item in graph_nodes:
                    if isinstance(item, int):
                        seed_nids.append(item)
                    elif isinstance(item, str):
                        found_id = self._find_node_id_by_key(txn, item)
                        if found_id is not None:
                            seed_nids.append(found_id)
                    else:
                        key_candidate = (
                            getattr(item, "id_", None)
                            or getattr(item, "id", None)
                            or getattr(item, "name", None)
                        )
                        if key_candidate is not None:
                            found_id = self._find_node_id_by_key(txn, str(key_candidate))
                            if found_id is not None:
                                seed_nids.append(found_id)

            queue: Deque[Tuple[int, int]] = deque((nid, 0) for nid in seed_nids)
            visited_depth: Dict[int, int] = {nid: 0 for nid in seed_nids}

            while queue and len(triplets) < limit:
                curr_id, curr_d = queue.popleft()
                if curr_d >= depth:
                    continue

                incident = list(txn.get_outgoing_edges(curr_id)) + list(
                    txn.get_incoming_edges(curr_id)
                )
                for edge in incident:
                    if edge.id in seen_edges or edge.edge_type in ignored:
                        continue
                    if active_only and edge.properties.get("valid_to") is not None:
                        continue
                    if as_of_ms is not None:
                        vf = edge.properties.get("valid_from")
                        vt = edge.properties.get("valid_to")
                        if isinstance(vf, int) and vf > as_of_ms:
                            continue
                        if isinstance(vt, int) and vt <= as_of_ms:
                            continue

                    src_node = txn.get_node(edge.source_id)
                    dst_node = txn.get_node(edge.target_id)
                    if src_node is None or dst_node is None:
                        continue

                    seen_edges.add(edge.id)
                    src_key = self._node_key_str(src_node)
                    dst_key = self._node_key_str(dst_node)
                    triplets.append(
                        (
                            self._hydrate_graph_node(src_node),
                            _make_relation(
                                label=edge.edge_type,
                                source_id=src_key,
                                target_id=dst_key,
                                properties=dict(edge.properties),
                            ),
                            self._hydrate_graph_node(dst_node),
                        )
                    )
                    if len(triplets) >= limit:
                        break

                    neighbor_id = (
                        edge.target_id if edge.source_id == curr_id else edge.source_id
                    )
                    next_d = curr_d + 1
                    if neighbor_id not in visited_depth or next_d < visited_depth[neighbor_id]:
                        visited_depth[neighbor_id] = next_d
                        queue.append((neighbor_id, next_d))

        return triplets

    def structured_query(
        self,
        query: str,
        param_map: Optional[Mapping[str, Any]] = None,
    ) -> List[Dict[str, Any]]:
        """Execute a parameterized Cypher query and return row dictionaries."""
        params: Optional[Dict[str, PropertyValue]] = (
            {str(k): _coerce_property_value(v) for k, v in param_map.items()}
            if param_map
            else None
        )
        return [dict(r) for r in self._db.query(query, parameters=params)]

    def vector_query(
        self,
        query: Any,
        *,
        label: Optional[str] = None,
        similarity_top_k: Optional[int] = None,
        filter: Optional[Mapping[str, Any]] = None,
        **kwargs: Any,
    ) -> Tuple[List[Any], List[float]]:
        """Run HNSW vector similarity search over property-graph nodes.

        Accepts a LlamaIndex ``VectorStoreQuery`` object, a query string, or a raw
        embedding vector, returning ``(nodes, similarity_scores)``.
        """
        import numpy as np

        _ = kwargs
        top_k = similarity_top_k
        qvec: Optional["NDArray[np.float32]"] = None
        effective_filter: Optional[Mapping[str, Any]] = filter

        if isinstance(query, str):
            qvec = _embed_single(
                self._embedder,
                query,
                default_dimensions=self._dimensions or self._default_hash_dims,
            )
        elif hasattr(query, "query_embedding") or hasattr(query, "query_str"):
            raw_emb = getattr(query, "query_embedding", None)
            if raw_emb is not None:
                qvec = np.ascontiguousarray(raw_emb, dtype=np.float32).reshape(-1)
            else:
                q_str = str(getattr(query, "query_str", "") or "")
                qvec = _embed_single(
                    self._embedder,
                    q_str,
                    default_dimensions=self._dimensions or self._default_hash_dims,
                )
            if top_k is None:
                top_k = int(getattr(query, "similarity_top_k", 4) or 4)
            q_filters = getattr(query, "filters", None)
            if effective_filter is None and q_filters is not None:
                inner_filters = getattr(q_filters, "filters", None)
                if isinstance(inner_filters, Sequence):
                    extracted: Dict[str, Any] = {}
                    for mf in inner_filters:
                        fk = getattr(mf, "key", None)
                        fv = getattr(mf, "value", None)
                        if fk is not None:
                            extracted[str(fk)] = fv
                    if extracted:
                        effective_filter = extracted
        else:
            qvec = np.ascontiguousarray(query, dtype=np.float32).reshape(-1)

        k = int(top_k if top_k is not None else 4)
        if k <= 0:
            return ([], [])

        candidate_labels: List[str]
        if label is not None:
            candidate_labels = [label]
        elif self._vector_labels:
            candidate_labels = sorted(self._vector_labels)
        else:
            candidate_labels = [self._default_label]

        filter_items = list(effective_filter.items()) if effective_filter else []
        scored_hits: List[Tuple[int, float]] = []

        for lbl in candidate_labels:
            if not self._db.has_node_vector_index(lbl, self._vector_property):
                continue
            if len(filter_items) == 0:
                hits = self._db.vector_search(
                    qvec,
                    k=k,
                    ef_search=max(self._ef_search, k),
                    label=lbl,
                    prop=self._vector_property,
                )
            else:
                fkey, fval = filter_items[0]
                hits = self._db.vector_search_filtered(
                    qvec,
                    str(fkey),
                    _coerce_property_value(fval),
                    k=max(k * 4, 32) if len(filter_items) > 1 else k,
                    ef_search=max(self._ef_search, k * 4),
                    label=lbl,
                    prop=self._vector_property,
                )
            for h in hits:
                scored_hits.append((h.node_id, _distance_to_similarity(h.distance, self._metric)))

        scored_hits.sort(key=lambda pair: pair[1], reverse=True)
        extra_filters = filter_items[1:] if len(filter_items) > 1 else []

        out_nodes: List[Any] = []
        out_scores: List[float] = []
        seen_nids: Set[int] = set()

        with self._db.read() as txn:
            for nid, sim in scored_hits:
                if nid in seen_nids:
                    continue
                node = txn.get_node(nid)
                if node is None:
                    continue
                if extra_filters and not all(
                    node.properties.get(str(ek)) == _coerce_property_value(ev)
                    for ek, ev in extra_filters
                ):
                    continue
                seen_nids.add(nid)
                out_nodes.append(self._hydrate_graph_node(node))
                out_scores.append(sim)
                if len(out_nodes) >= k:
                    break

        return (out_nodes, out_scores)

    def delete(
        self,
        entity_names: Optional[Sequence[str]] = None,
        relation_names: Optional[Sequence[str]] = None,
        properties: Optional[Mapping[str, Any]] = None,
        ids: Optional[Sequence[str]] = None,
    ) -> None:
        """Delete matching nodes (detach delete) and/or relationships."""
        name_filter = {str(n) for n in entity_names} if entity_names else None
        rel_filter = {str(r) for r in relation_names} if relation_names else None
        id_filter = {str(i) for i in ids} if ids else None

        if (
            name_filter is None
            and rel_filter is None
            and not properties
            and id_filter is None
        ):
            return

        with self._db.write() as txn:
            rel_only = (
                rel_filter is not None
                and name_filter is None
                and id_filter is None
                and not properties
            )
            if rel_only and rel_filter is not None:
                all_rows = list(txn.query("MATCH (n) RETURN id(n) AS id"))
                for row in all_rows:
                    for edge in txn.get_outgoing_edges(int(cast(Any, row["id"]))):
                        if edge.edge_type in rel_filter:
                            txn.delete_edge(
                                edge.source_id,
                                edge.target_id,
                                edge.edge_type,
                            )
                txn.commit()
                return

            all_rows = list(txn.query("MATCH (n) RETURN id(n) AS id"))
            to_delete: List[int] = []
            for row in all_rows:
                node = txn.get_node(int(cast(Any, row["id"])))
                if node is None:
                    continue
                node_key = self._node_key_str(node)
                node_name = str(node.properties.get("name", node_key))

                matches = True
                if (
                    id_filter is not None
                    and node_key not in id_filter
                    and str(node.id) not in id_filter
                ):
                    matches = False
                if name_filter is not None and node_name not in name_filter:
                    matches = False
                if properties and not all(
                    node.properties.get(str(pk)) == _coerce_property_value(pv)
                    for pk, pv in properties.items()
                ):
                    matches = False
                if matches:
                    to_delete.append(node.id)

            for nid in to_delete:
                txn.delete_node(nid, detach=True)
            txn.commit()


# ============================================================================
# 2. LatticeLlamaRetriever
# ============================================================================


class LatticeLlamaRetriever(_LlamaRetrieverBase):
    """Drop-in LlamaIndex ``BaseRetriever`` backed by LatticeDB hybrid GraphRAG.

    Accepts either a plain query string or a LlamaIndex ``QueryBundle`` (``.query_str``).
    Returns native ``llama_index.core.schema.NodeWithScore`` objects when
    ``llama-index-core`` is installed, or :class:`LatticeScoredNode` instances otherwise.
    """

    def __init__(
        self,
        db_or_store: Union[Database, LatticePropertyGraphStore],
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
        similarity_top_k: int = 10,
        max_hops: int = 2,
        max_tokens: int = 2000,
        active_only: bool = False,
        as_of_ms: Optional[int] = None,
        window_start_ms: Optional[int] = None,
        window_end_ms: Optional[int] = None,
        window_strict: bool = False,
        filter_property: Optional[str] = None,
        filter_value: PropertyValue = None,
    ) -> None:
        try:
            super().__init__()
        except TypeError:
            pass
        self._db = (
            db_or_store.db
            if isinstance(db_or_store, LatticePropertyGraphStore)
            else db_or_store
        )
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
        self._similarity_top_k = similarity_top_k
        self._max_hops = max_hops
        self._max_tokens = max_tokens
        self._active_only = active_only
        self._as_of_ms = as_of_ms
        self._window_start_ms = window_start_ms
        self._window_end_ms = window_end_ms
        self._window_strict = window_strict
        self._filter_property = filter_property
        self._filter_value = filter_value

    def _retrieve_ctx(self, query: str) -> ContextResult:
        qvec: Any = None
        if self._embedder is not None:
            qvec = _embed_single(self._embedder, query)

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
            max_nodes=self._similarity_top_k,
            max_hops=self._max_hops,
            max_tokens=self._max_tokens,
            active_only=self._active_only,
            as_of_ms=self._as_of_ms,
            window_start_ms=self._window_start_ms,
            window_end_ms=self._window_end_ms,
            window_strict=self._window_strict,
            filter_property=self._filter_property,
            filter_value=self._filter_value,
        )

    def _retrieve(self, query_bundle: Any) -> List[Any]:
        if isinstance(query_bundle, str):
            query = query_bundle
        else:
            query = str(getattr(query_bundle, "query_str", query_bundle))

        ctx = self._retrieve_ctx(query)
        results: List[Any] = []
        for idx, cnode in enumerate(ctx.nodes):
            text = _extract_node_page_content(cnode.properties, self._text_property)
            meta = _build_node_metadata(ctx, idx)
            results.append(
                _make_scored_node(
                    text=text,
                    node_id=str(cnode.id),
                    metadata=meta,
                    score=float(cnode.score),
                )
            )
        return results

    def retrieve(self, str_or_query_bundle: Any) -> List[Any]:
        """Retrieve ranked ``NodeWithScore`` items for a string or ``QueryBundle``."""
        return self._retrieve(str_or_query_bundle)

    async def aretrieve(self, str_or_query_bundle: Any) -> List[Any]:
        """Asynchronously retrieve ranked ``NodeWithScore`` items."""
        return await asyncio.to_thread(self._retrieve, str_or_query_bundle)


# Backward-compatible alias used by latticedb root exports
LatticeLlamaIndexRetriever = LatticeLlamaRetriever


__all__ = [
    "LatticeLlamaIndexRetriever",
    "LatticeLlamaRetriever",
    "LatticePropertyGraphStore",
    "LatticeScoredNode",
    "LatticeTextNode",
    "SimpleGraphNode",
    "SimpleRelation",
]
