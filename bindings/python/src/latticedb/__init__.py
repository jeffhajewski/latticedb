"""
Lattice: Embedded Property-Graph Database

A single-file local database for connected, semantic, and textual data.
Combines property graph storage, HNSW vector search, and BM25 full-text search.
"""

from __future__ import annotations

import warnings
from typing import TYPE_CHECKING, Any, cast

if TYPE_CHECKING:
    import numpy as np

from latticedb.auto_embed import AutoEmbedder
from latticedb._cli import run_cli
from latticedb.database import Database, deserialize
from latticedb.integrations import (
    AgentMemoryToolkit,
    ChatMessage,
    LatticeChatMemory,
    LatticeChatMessageHistory,
    LatticeDocument,
    LatticeGraphRAGRetriever,
    LatticeLangChainRetriever,
    LatticeLlamaIndexRetriever,
    LatticeLlamaRetriever,
    LatticePropertyGraphStore,
    LatticeSandboxManager,
    LatticeScoredNode,
    LatticeVectorStore,
    SnapshotSession,
    create_lattice_agent_tools,
    sync_snapshot,
)
from latticedb.transaction import Transaction
from latticedb.worker import ChangefeedWorker
from latticedb.types import (
    Node,
    Edge,
    Span,
    BlobsGcStats,
    QueryResult,
    Value,
    VectorSearchResult,
    FtsSearchResult,
    StreamRecord,
    ChangefeedStatus,
    CheckpointStats,
    BackupStats,
    MergeStats,
    PprNode,
    ContextNode,
    ContextEdge,
    ContextResult,
    EntityResolutionResult,
    UpsertNodeResult,
    TemporalEdgeResult,
    ForgetClosureStats,
    IndexStats,
    HierarchyStats,
    SnapshotDeltaInfo,
    SearchHit,
)
from latticedb.embedding import (
    hash_embed as _hash_embed,
    EmbeddingClient as _EmbeddingClient,
    EmbeddingApiFormat as _EmbeddingApiFormat,
)
from latticedb._bindings import (
    LatticeError,
    LatticeIOError,
    LatticeCorruptionError,
    LatticeNotFoundError,
    LatticeChangesTrimmedError,
    LatticeAlreadyExistsError,
    LatticeInvalidArgError,
    LatticeTxnAbortedError,
    LatticeDatabaseLockedError,
    LatticeHasRelationshipsError,
    LatticeConfigMismatchError,
    LatticeNeedsNewerWriterError,
    LatticeLockTimeoutError,
    LatticeReadOnlyError,
    LatticeFullError,
    LatticeVersionMismatchError,
    LatticeChecksumError,
    LatticeOutOfMemoryError,
    LatticeUnsupportedError,
    LatticeValueTooLargeError,
    LatticeQueryError,
    library_available,
    get_lib,
)


def version() -> str:
    """Get the native library version string.

    Returns:
        Version string (e.g., "0.1.0").
    """
    lib = get_lib()
    result = lib._lib.lattice_version()
    if result:
        return cast(str, result.decode("utf-8"))
    return __version__

__version__ = "0.25.0"

# Deprecated compatibility alias for latticedb.embedding.EmbeddingApiFormat.
EmbeddingApiFormat = _EmbeddingApiFormat


def hash_embed(text: str, dimensions: int = 128) -> np.ndarray:
    """Deprecated compatibility wrapper for :func:`latticedb.embedding.hash_embed`."""
    warnings.warn(
        "latticedb.hash_embed is deprecated; use latticedb.embedding.hash_embed.",
        DeprecationWarning,
        stacklevel=2,
    )
    return _hash_embed(text, dimensions=dimensions)


class EmbeddingClient(_EmbeddingClient):
    """Deprecated compatibility wrapper for :class:`latticedb.embedding.EmbeddingClient`."""

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        warnings.warn(
            "latticedb.EmbeddingClient is deprecated; use latticedb.embedding.EmbeddingClient.",
            DeprecationWarning,
            stacklevel=2,
        )
        super().__init__(*args, **kwargs)


__all__ = [
    # Core classes
    "Database",
    "Transaction",
    "ChangefeedWorker",
    "AutoEmbedder",
    "AgentMemoryToolkit",
    "ChatMessage",
    "LatticeChatMemory",
    "LatticeChatMessageHistory",
    "LatticeDocument",
    "LatticeGraphRAGRetriever",
    "LatticeLangChainRetriever",
    "LatticeLlamaIndexRetriever",
    "LatticeLlamaRetriever",
    "LatticePropertyGraphStore",
    "LatticeSandboxManager",
    "LatticeScoredNode",
    "LatticeVectorStore",
    "SnapshotSession",
    "create_lattice_agent_tools",
    "sync_snapshot",
    "Node",
    "Edge",
    "Span",
    "BlobsGcStats",
    "QueryResult",
    "Value",
    "VectorSearchResult",
    "FtsSearchResult",
    "StreamRecord",
    "ChangefeedStatus",
    "CheckpointStats",
    "BackupStats",
    "MergeStats",
    "PprNode",
    "ContextNode",
    "ContextEdge",
    "ContextResult",
    "EntityResolutionResult",
    "UpsertNodeResult",
    "TemporalEdgeResult",
    "ForgetClosureStats",
    "IndexStats",
    "HierarchyStats",
    "SnapshotDeltaInfo",
    "SearchHit",
    # Exceptions
    "LatticeError",
    "LatticeIOError",
    "LatticeCorruptionError",
    "LatticeNotFoundError",
    "LatticeChangesTrimmedError",
    "LatticeAlreadyExistsError",
    "LatticeInvalidArgError",
    "LatticeTxnAbortedError",
    "deserialize",
    "LatticeDatabaseLockedError",
    "LatticeHasRelationshipsError",
    "LatticeConfigMismatchError",
    "LatticeNeedsNewerWriterError",
    "LatticeLockTimeoutError",
    "LatticeReadOnlyError",
    "LatticeFullError",
    "LatticeVersionMismatchError",
    "LatticeChecksumError",
    "LatticeOutOfMemoryError",
    "LatticeUnsupportedError",
    "LatticeValueTooLargeError",
    "LatticeQueryError",
    # Deprecated embedding compatibility re-exports
    "hash_embed",
    "EmbeddingClient",
    "EmbeddingApiFormat",
    # Utilities
    "library_available",
    "run_cli",
    "version",
]
