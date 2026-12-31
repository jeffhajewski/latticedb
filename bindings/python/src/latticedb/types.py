"""
Type definitions for Lattice Python bindings.
"""

from __future__ import annotations

import warnings
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any, Dict, Iterator, List, Optional, Union

if TYPE_CHECKING:
    import numpy as np
    from numpy.typing import NDArray


# Type alias for property values
PropertyValue = Union[
    None,
    bool,
    int,
    float,
    str,
    bytes,
    "Span",
    "NDArray[np.float32]",
    List["PropertyValue"],
    Dict[str, "PropertyValue"],
]


@dataclass(frozen=True)
class Span:
    """16-byte zero-copy slice handle into a content-addressed immutable blob."""

    blob_id: int
    offset: int
    length: int

    def slice(self, sub_offset: int, sub_length: int) -> "Span":
        """Derive a narrower zero-copy sub-span within this span's byte bounds."""
        if sub_offset < 0 or sub_length < 0 or sub_offset + sub_length > self.length:
            raise ValueError("slice exceeds Span bounds")
        return Span(
            blob_id=self.blob_id,
            offset=self.offset + sub_offset,
            length=sub_length,
        )


@dataclass(frozen=True)
class BlobsGcStats:
    """Summary statistics returned by :meth:`Database.blobs_gc`."""

    chunks_compacted: int
    bytes_reclaimed: int


@dataclass
class Node:
    """Represents a node in the graph."""

    id: int
    labels: List[str] = field(default_factory=list)
    properties: Dict[str, PropertyValue] = field(default_factory=dict)
    _vectors: Dict[str, NDArray[np.float32]] = field(default_factory=dict)

    def set_property(self, key: str, value: PropertyValue) -> None:
        """Set a property on this node."""
        self.properties[key] = value

    def get_property(self, key: str, default: PropertyValue = None) -> PropertyValue:
        """Get a property held on this object.

        This reads the local ``properties`` dictionary; it does not go to
        storage. A node returned by :meth:`Transaction.get_node` holds the
        properties it had when it was read. Use
        :meth:`Transaction.get_property` to read a stored property by key.
        """
        return self.properties.get(key, default)

    def set_vector(self, key: str, vector: NDArray[np.float32]) -> None:
        """Deprecated: keep a vector on this object only.

        Nothing is stored. Use :meth:`Transaction.set_vector` to store a
        node's vector.
        """
        warnings.warn(
            "Node.set_vector(...) stores nothing and is deprecated; "
            "use Transaction.set_vector(node_id, key, vector).",
            DeprecationWarning,
            stacklevel=2,
        )
        import numpy as np

        self._vectors[key] = vector.astype(np.float32)

    def get_vector(self, key: str) -> Optional[NDArray[np.float32]]:
        """Deprecated: read a vector kept on this object by :meth:`set_vector`.

        This does not go to storage, so it returns None for a node that has a
        stored vector. Use :meth:`Transaction.get_vector` to read it.
        """
        warnings.warn(
            "Node.get_vector(...) does not read the stored vector and is deprecated; "
            "use Transaction.get_vector(node_id).",
            DeprecationWarning,
            stacklevel=2,
        )
        return self._vectors.get(key)


@dataclass
class Edge:
    """Represents an edge in the graph."""

    id: int
    source_id: int
    target_id: int
    edge_type: str
    properties: Dict[str, PropertyValue] = field(default_factory=dict)

    def set_property(self, key: str, value: PropertyValue) -> None:
        """Set a property on this edge."""
        self.properties[key] = value

    def get_property(self, key: str, default: PropertyValue = None) -> PropertyValue:
        """Get a property held on this object.

        As with :meth:`Node.get_property`, this reads the local ``properties``
        dictionary rather than going to storage.
        """
        return self.properties.get(key, default)


@dataclass
class Value:
    """Wrapper for Lattice property values."""

    value: PropertyValue

    @classmethod
    def null(cls) -> "Value":
        """Create a null value."""
        return cls(None)

    @classmethod
    def bool_(cls, v: bool) -> "Value":
        """Create a boolean value."""
        return cls(v)

    @classmethod
    def int_(cls, v: int) -> "Value":
        """Create an integer value."""
        return cls(v)

    @classmethod
    def float_(cls, v: float) -> "Value":
        """Create a float value."""
        return cls(v)

    @classmethod
    def string(cls, v: str) -> "Value":
        """Create a string value."""
        return cls(v)

    @classmethod
    def bytes_(cls, v: bytes) -> "Value":
        """Create a bytes value."""
        return cls(v)

    @classmethod
    def span(cls, v: Span) -> "Value":
        """Create a span value."""
        return cls(v)


@dataclass
class QueryResult:
    """Result of a Cypher query."""

    columns: List[str]
    _rows: List[Dict[str, PropertyValue]] = field(default_factory=list)

    def __iter__(self) -> Iterator[Dict[str, PropertyValue]]:
        """Iterate over result rows."""
        return iter(self._rows)

    def __len__(self) -> int:
        """Return the number of rows."""
        return len(self._rows)

    def fetchone(self) -> Optional[Dict[str, PropertyValue]]:
        """Fetch the next row."""
        if self._rows:
            return self._rows.pop(0)
        return None

    def fetchall(self) -> List[Dict[str, PropertyValue]]:
        """Fetch all remaining rows."""
        rows = self._rows
        self._rows = []
        return rows


@dataclass
class VectorSearchResult:
    """Result of a vector similarity search."""

    node_id: int
    distance: float
    node: Optional[Node] = None


@dataclass
class FtsSearchResult:
    """Result of a full-text search."""

    node_id: int
    score: float
    node: Optional[Node] = None


@dataclass
class StreamRecord:
    """A durable stream record."""

    sequence: int
    kind: str
    payload: PropertyValue


@dataclass
class ChangefeedStatus:
    """The changefeed's retention policy and the events it holds."""

    #: The policy in force: ``"all"``, ``"off"``, ``"last:<events>"`` or
    #: ``"age:<duration>"`` such as ``"age:7d"``.
    retention: str
    #: The oldest event held, or None when the changefeed holds none.
    oldest_sequence: Optional[int]
    #: The last sequence handed to an event, 0 if none ever was.
    last_sequence: int


@dataclass(frozen=True)
class CheckpointStats:
    """What a checkpoint did (see :meth:`Database.checkpoint`)."""

    pages_flushed: int
    """Pages written into the database file."""
    duration_ns: int
    """How long the checkpoint took, in nanoseconds."""
    checkpoint_lsn: int
    """The log position the database file now holds."""
    wal_truncated: bool
    """Whether the log (the ``-wal`` file) was emptied."""


@dataclass(frozen=True)
class BackupStats:
    """What an online backup did (see :meth:`Database.backup`)."""

    bytes_copied: int
    """Total bytes written to the destination backup file."""
    pages_copied: int
    """Number of database pages copied."""
    pages_flushed: int
    """Dirty/WAL pages flushed before copying."""
    duration_ns: int
    """How long the backup took, in nanoseconds."""


@dataclass(frozen=True)
class MergeStats:
    """Summary of entity mutations applied by :meth:`Database.merge_fork`."""

    nodes_added: int
    nodes_modified: int
    nodes_deleted: int
    edges_added: int
    edges_modified: int
    edges_deleted: int


@dataclass(frozen=True)
class PprNode:
    """A node ranked by Forward-Push Local Personalized PageRank."""

    node_id: int
    """Node ID."""
    score: float
    """Personalized PageRank score."""
    hop: int
    """Minimum hop distance from the seed set (0 for seed nodes)."""
    is_seed: bool
    """Whether this node was part of the personalization seed set."""


@dataclass(frozen=True)
class ContextNode:
    """A hydrated entity selected during GraphRAG context retrieval."""

    id: int
    score: float
    hop: int
    is_seed: bool
    labels: List[str]
    properties: Dict[str, Any]


@dataclass(frozen=True)
class ContextEdge:
    """An induced relationship connecting entities in a retrieved context subgraph."""

    id: int
    source_id: int
    target_id: int
    edge_type: str
    properties: Dict[str, Any]


@dataclass(frozen=True)
class ContextResult:
    """Budgeted GraphRAG context combining hybrid seeds, Local PPR, and induced edges."""

    nodes: List[ContextNode]
    edges: List[ContextEdge]
    text: str
    estimated_tokens: int
    truncated: bool


@dataclass(frozen=True)
class EntityResolutionResult:
    """Outcome of semantic/lexical entity resolution (:meth:`Transaction.resolve_entity`)."""

    found: bool
    created: bool
    node_id: int
    match_kind: str
    confidence: float


@dataclass(frozen=True)
class UpsertNodeResult:
    """Result of O(1) keyed node upsert (:meth:`Transaction.upsert_node_by_key`)."""

    node_id: int
    created: bool


@dataclass(frozen=True)
class TemporalEdgeResult:
    """Result of temporal edge assertion (:meth:`Transaction.assert_temporal_edge`)."""

    edge_id: int
    superseded_count: int


@dataclass(frozen=True)
class ForgetClosureStats:
    """Summary statistics returned by :meth:`Transaction.forget_closure`."""

    roots_processed: int
    derived_affected: int


@dataclass(frozen=True)
class IndexStats:
    """Summary statistics returned by :meth:`Database.index_directory`."""

    files_scanned: int
    files_added: int
    files_updated: int
    files_unchanged: int
    files_deleted: int
    files_skipped: int
    sections_created: int
    symbols_created: int
    links_created: int
    embeddings_computed: int
    duration_ns: int


@dataclass(frozen=True)
class HierarchyStats:
    """Summary statistics returned by :meth:`Database.refresh_hierarchy`."""

    levels_built: int
    communities_created: int
    communities_updated: int
    communities_unchanged: int
    communities_removed: int
    modularity: float


@dataclass(frozen=True)
class SnapshotDeltaInfo:
    """Header and block metadata decoded from an ``LSD1`` snapshot delta."""

    is_encrypted: bool
    is_bootstrap: bool
    header_size: int
    block_size: int
    base_blocks: int
    target_blocks: int
    changed_blocks: int
    unchanged_blocks: int
    db_id: str
    delta_bytes: int
    target_file_bytes: int
    expected_target_crc32c: int
    delta_crc32c: int
    savings_ratio: float


@dataclass(frozen=True)
class SearchHit:
    """Ranked result returned by :meth:`Database.search`."""

    rank: int
    node_id: int
    score: float
    lexical_score: float
    vector_distance: Optional[float] = None
    snippet: Optional[str] = None
