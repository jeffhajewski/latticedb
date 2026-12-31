"""
Low-level ctypes bindings to liblattice.

This module provides the raw FFI interface to the Lattice C API.
Users should use the high-level Python API instead.
"""

import ctypes
import os
import struct
import subprocess
import sys
from ctypes import (
    POINTER,
    Structure,
    Union,
    c_bool,
    c_char,
    c_char_p,
    c_double,
    c_int,
    c_int64,
    c_size_t,
    c_ubyte,
    c_uint16,
    c_uint32,
    c_uint64,
    c_void_p,
)
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

from latticedb.types import Span


def _get_lib_name() -> str:
    """Get the library filename for the current platform."""
    return {
        "darwin": "liblattice.dylib",
        "linux": "liblattice.so",
        "win32": "lattice.dll",
    }.get(sys.platform, "liblattice.so")


def _find_library() -> Optional[Path]:
    """Find the lattice shared library.

    Search order:
    1. LATTICE_LIB_PATH environment variable (explicit path)
    2. Package lib directory (bundled in wheel)
    3. LATTICE_PREFIX environment variable (installed prefix)
    4. Development build directory (zig-out/lib, plus zig-out/bin on Windows)
    5. pkg-config lattice libdir
    6. Homebrew/system library paths
    """
    lib_name = _get_lib_name()

    # 1. Check environment variable for explicit path
    env_path = os.environ.get("LATTICE_LIB_PATH")
    if env_path:
        path = Path(env_path)
        if path.is_file():
            return path
        # If env var is a directory, look for lib inside
        if path.is_dir():
            lib_path = path / lib_name
            if lib_path.exists():
                return lib_path

    # 2. Package lib directory (for bundled wheels)
    package_lib = Path(__file__).parent / "lib" / lib_name
    if package_lib.exists():
        return package_lib

    # 3. Installed prefix override. An installed Windows DLL sits in bin/,
    # with only the import library under lib/.
    prefix = os.environ.get("LATTICE_PREFIX")
    if prefix:
        prefix_dirs = ["bin", "lib"] if sys.platform == "win32" else ["lib"]
        for prefix_dir in prefix_dirs:
            prefix_lib = Path(prefix) / prefix_dir / lib_name
            if prefix_lib.exists():
                return prefix_lib

    # 4. Development: relative to bindings (zig-out/lib). Windows keeps the DLL
    # beside the executables and leaves only the import library under lib/.
    zig_out = Path(__file__).parent.parent.parent.parent.parent / "zig-out"
    dev_dirs = [zig_out / "bin", zig_out / "lib"] if sys.platform == "win32" else [zig_out / "lib"]
    for dev_dir in dev_dirs:
        dev_path = dev_dir / lib_name
        if dev_path.exists():
            return dev_path

    # 5. pkg-config metadata
    try:
        libdir = subprocess.run(
            ["pkg-config", "--variable=libdir", "lattice"],
            check=True,
            capture_output=True,
            text=True,
        ).stdout.strip()
        if libdir:
            pkg_config_path = Path(libdir) / lib_name
            if pkg_config_path.exists():
                return pkg_config_path
    except (FileNotFoundError, subprocess.CalledProcessError):
        pass

    # 6. System paths
    system_paths = [
        Path("/usr/local/lib"),
        Path("/usr/lib"),
        Path.home() / ".local" / "lib",
    ]

    # Add Homebrew paths on macOS
    if sys.platform == "darwin":
        system_paths.insert(0, Path("/opt/homebrew/lib"))
        system_paths.insert(1, Path("/usr/local/opt/latticedb/lib"))

    for path in system_paths:
        lib_path = path / lib_name
        if lib_path.exists():
            return lib_path

    return None


# Error codes
LATTICE_OK = 0
LATTICE_ERROR = -1
LATTICE_ERROR_IO = -2
LATTICE_ERROR_CORRUPTION = -3
LATTICE_ERROR_NOT_FOUND = -4
LATTICE_ERROR_ALREADY_EXISTS = -5
LATTICE_ERROR_INVALID_ARG = -6
LATTICE_ERROR_TXN_ABORTED = -7
LATTICE_ERROR_LOCK_TIMEOUT = -8
LATTICE_ERROR_READ_ONLY = -9
LATTICE_ERROR_FULL = -10
LATTICE_ERROR_VERSION_MISMATCH = -11
LATTICE_ERROR_CHECKSUM = -12
LATTICE_ERROR_OUT_OF_MEMORY = -13
LATTICE_ERROR_UNSUPPORTED = -14
LATTICE_ERROR_VALUE_TOO_LARGE = -15
LATTICE_ERROR_DATABASE_LOCKED = -16
LATTICE_ERROR_HAS_RELATIONSHIPS = -17
LATTICE_ERROR_CONFIG_MISMATCH = -18
LATTICE_ERROR_NEEDS_NEWER_WRITER = -19


# Exception classes
class LatticeError(Exception):
    """Base exception for all Lattice errors."""

    def __init__(self, message: str, code: int = LATTICE_ERROR):
        super().__init__(message)
        self.code = code


class LatticeIOError(LatticeError):
    """I/O error during database operations."""

    pass


class LatticeCorruptionError(LatticeError):
    """Database corruption detected."""

    pass


class LatticeNotFoundError(LatticeError):
    """Requested item not found."""

    pass


class LatticeAlreadyExistsError(LatticeError):
    """Item already exists."""

    pass


class LatticeInvalidArgError(LatticeError):
    """Invalid argument provided."""

    pass


class LatticeTxnAbortedError(LatticeError):
    """Transaction was aborted."""

    pass


class LatticeLockTimeoutError(LatticeError):
    """Lock acquisition timed out."""

    pass


class LatticeDatabaseLockedError(LatticeError):
    """The database is open in another process.

    Distinct from :class:`LatticeLockTimeoutError`, which means something inside
    this process is already writing.
    """

    pass


class LatticeHasRelationshipsError(LatticeError):
    """A plain delete was refused because the node still has relationships.

    Deleting the node alone would leave edges pointing at nothing. Use
    ``delete_node(node_id, detach=True)`` to delete the node with its
    relationships.
    """

    pass


class LatticeConfigMismatchError(LatticeError):
    """The open options contradict the vector index the database file records.

    Raised when ``vector_dimensions`` (with vectors enabled), ``vector_metric``,
    ``vector_m`` or ``vector_ef_construction`` differ from the file's index.
    Nothing was read with the wrong configuration.
    """

    pass


class LatticeNeedsNewerWriterError(LatticeError):
    """The database file was written by a newer release that does not let this
    one write it.

    The file opens with ``read_only=True``. A writable open fails with this
    error and writes nothing.
    """

    pass


class LatticeReadOnlyError(LatticeError):
    """Cannot write to read-only database/transaction."""

    pass


class LatticeFullError(LatticeError):
    """Database is full."""

    pass


class LatticeVersionMismatchError(LatticeError):
    """Database version mismatch."""

    pass


class LatticeChecksumError(LatticeError):
    """Checksum verification failed."""

    pass


class LatticeOutOfMemoryError(LatticeError):
    """Out of memory."""

    pass


class LatticeUnsupportedError(LatticeError):
    """Requested operation or value type is not supported by the public C API."""

    pass


class LatticeValueTooLargeError(LatticeError):
    """Value is too large for the engine's storage limits."""

    pass


class LatticeChangesTrimmedError(LatticeNotFoundError):
    """The changefeed no longer holds the events after the position read from.

    Its retention policy, or a trim, dropped them: the reader has missed
    changes. Reading from ``after_sequence=0`` starts at the oldest event held.
    """

    pass


class LatticeQueryError(LatticeError):
    """Rich query execution error with stage-aware diagnostics."""

    def __init__(
        self,
        message: str,
        code: int = LATTICE_ERROR,
        *,
        stage: str = "none",
        diagnostic_code: Optional[str] = None,
        location: Optional[Dict[str, int]] = None,
    ):
        super().__init__(message, code)
        self.stage = stage
        self.diagnostic_code = diagnostic_code
        self.location = location


# Map error codes to exception classes
_ERROR_MAP = {
    LATTICE_ERROR: LatticeError,
    LATTICE_ERROR_IO: LatticeIOError,
    LATTICE_ERROR_CORRUPTION: LatticeCorruptionError,
    LATTICE_ERROR_NOT_FOUND: LatticeNotFoundError,
    LATTICE_ERROR_ALREADY_EXISTS: LatticeAlreadyExistsError,
    LATTICE_ERROR_INVALID_ARG: LatticeInvalidArgError,
    LATTICE_ERROR_TXN_ABORTED: LatticeTxnAbortedError,
    LATTICE_ERROR_LOCK_TIMEOUT: LatticeLockTimeoutError,
    LATTICE_ERROR_READ_ONLY: LatticeReadOnlyError,
    LATTICE_ERROR_FULL: LatticeFullError,
    LATTICE_ERROR_VERSION_MISMATCH: LatticeVersionMismatchError,
    LATTICE_ERROR_CHECKSUM: LatticeChecksumError,
    LATTICE_ERROR_OUT_OF_MEMORY: LatticeOutOfMemoryError,
    LATTICE_ERROR_UNSUPPORTED: LatticeUnsupportedError,
    LATTICE_ERROR_VALUE_TOO_LARGE: LatticeValueTooLargeError,
    LATTICE_ERROR_DATABASE_LOCKED: LatticeDatabaseLockedError,
    LATTICE_ERROR_HAS_RELATIONSHIPS: LatticeHasRelationshipsError,
    LATTICE_ERROR_CONFIG_MISMATCH: LatticeConfigMismatchError,
    LATTICE_ERROR_NEEDS_NEWER_WRITER: LatticeNeedsNewerWriterError,
}


# Transaction modes
LATTICE_TXN_READ_ONLY = 0
LATTICE_TXN_READ_WRITE = 1

# Query diagnostic stages
LATTICE_QUERY_STAGE_NONE = 0
LATTICE_QUERY_STAGE_PARSE = 1
LATTICE_QUERY_STAGE_SEMANTIC = 2
LATTICE_QUERY_STAGE_PLAN = 3
LATTICE_QUERY_STAGE_EXECUTION = 4

_QUERY_STAGE_NAMES = {
    LATTICE_QUERY_STAGE_NONE: "none",
    LATTICE_QUERY_STAGE_PARSE: "parse",
    LATTICE_QUERY_STAGE_SEMANTIC: "semantic",
    LATTICE_QUERY_STAGE_PLAN: "plan",
    LATTICE_QUERY_STAGE_EXECUTION: "execution",
}

# Value types
LATTICE_VALUE_NULL = 0
LATTICE_VALUE_BOOL = 1
LATTICE_VALUE_INT = 2
LATTICE_VALUE_FLOAT = 3
LATTICE_VALUE_STRING = 4
LATTICE_VALUE_BYTES = 5
LATTICE_VALUE_VECTOR = 6
LATTICE_VALUE_LIST = 7
LATTICE_VALUE_MAP = 8
LATTICE_VALUE_SPAN = 9


class StringValue(Structure):
    _fields_ = [
        ("ptr", POINTER(c_char)),
        ("len", c_size_t),
    ]


class BytesValue(Structure):
    _fields_ = [
        ("ptr", POINTER(ctypes.c_uint8)),
        ("len", c_size_t),
    ]


class VectorValue(Structure):
    _fields_ = [
        ("ptr", POINTER(ctypes.c_float)),
        ("dimensions", c_uint32),
    ]


class LatticeSpan(Structure):
    _fields_ = [
        ("blob_id", c_uint64),
        ("offset", c_uint32),
        ("length", c_uint32),
    ]


class LatticeList(Structure):
    pass


class LatticeMapEntry(Structure):
    pass


class LatticeMap(Structure):
    pass


class ValueData(Union):
    pass


class LatticeValue(Structure):
    pass


LatticeList._fields_ = [
    ("items", POINTER(LatticeValue)),
    ("len", c_size_t),
]

ValueData._fields_ = [
    ("bool_val", c_bool),
    ("int_val", c_int64),
    ("float_val", c_double),
    ("string_val", StringValue),
    ("bytes_val", BytesValue),
    ("vector_val", VectorValue),
    ("list_val", POINTER(LatticeList)),
    ("map_val", POINTER(LatticeMap)),
    ("span_val", LatticeSpan),
]

LatticeValue._fields_ = [
    ("type", c_int),
    ("data", ValueData),
]

LatticeMapEntry._fields_ = [
    ("key", POINTER(c_char)),
    ("key_len", c_size_t),
    ("value", LatticeValue),
]

LatticeMap._fields_ = [
    ("entries", POINTER(LatticeMapEntry)),
    ("len", c_size_t),
]


class NodeWithVector(Structure):
    """Corresponds to lattice_node_with_vector in lattice.h."""

    _fields_ = [
        ("label", c_char_p),
        ("vector", POINTER(ctypes.c_float)),
        ("dimensions", c_uint32),
    ]


class LatticePropertyEntry(Structure):
    """Corresponds to lattice_property_entry in lattice.h."""

    _fields_ = [
        ("key", c_char_p),
        ("value", LatticeValue),
    ]


class LatticeNodeSpec(Structure):
    """Corresponds to lattice_node_spec in lattice.h."""

    _fields_ = [
        ("labels", POINTER(c_char_p)),
        ("label_count", c_uint32),
        ("properties", POINTER(LatticePropertyEntry)),
        ("property_count", c_uint32),
    ]


class LatticeEdgeSpec(Structure):
    """Corresponds to lattice_edge_spec in lattice.h."""

    _fields_ = [
        ("source", c_uint64),
        ("target", c_uint64),
        ("edge_type", c_char_p),
        ("properties", POINTER(LatticePropertyEntry)),
        ("property_count", c_uint32),
    ]


class LatticeFtsIndexOptions(Structure):
    """Corresponds to lattice_fts_index_options in lattice.h."""

    _fields_ = [
        ("use_stemming", c_bool),
        ("split_identifiers", c_bool),
        ("trigrams", c_bool),
        ("remove_stop_words", c_bool),
        ("remove_accents", c_bool),
    ]


class OpenOptions(Structure):
    _fields_ = [
        ("create", c_bool),
        ("read_only", c_bool),
        ("cache_size_mb", c_uint32),
        ("page_size", c_uint32),
        ("enable_vector", c_bool),
        ("vector_dimensions", c_uint16),
    ]


class OpenOptionsV2(Structure):
    _fields_ = [
        ("struct_size", c_size_t),
        ("create", c_bool),
        ("read_only", c_bool),
        ("cache_size_mb", c_uint32),
        ("page_size", c_uint32),
        ("enable_vector", c_bool),
        ("vector_dimensions", c_uint16),
        ("enable_wal", c_bool),
    ]


class OpenOptionsV3(Structure):
    _fields_ = [
        ("struct_size", c_size_t),
        ("create", c_bool),
        ("read_only", c_bool),
        ("cache_size_mb", c_uint32),
        ("page_size", c_uint32),
        ("enable_vector", c_bool),
        ("vector_dimensions", c_uint16),
        ("enable_wal", c_bool),
        ("enable_adjacency_cache", c_bool),
    ]


class OpenOptionsV4(Structure):
    _fields_ = [
        ("struct_size", c_size_t),
        ("create", c_bool),
        ("read_only", c_bool),
        ("cache_size_mb", c_uint32),
        ("page_size", c_uint32),
        ("enable_vector", c_bool),
        ("vector_dimensions", c_uint16),
        ("enable_wal", c_bool),
        ("enable_adjacency_cache", c_bool),
        ("lock", c_bool),
    ]


# lattice_open_options_v5 enum values. 0 means "not set" for each.
LATTICE_SYNC_MODE_FULL = 1
LATTICE_SYNC_MODE_NORMAL = 2
LATTICE_FULL_FSYNC_OFF = 1
LATTICE_FULL_FSYNC_ON = 2
LATTICE_VECTOR_METRIC_COSINE = 1
LATTICE_VECTOR_METRIC_EUCLIDEAN = 2
LATTICE_VECTOR_METRIC_DOT_PRODUCT = 3
LATTICE_VECTOR_QUANTIZATION_SQ8 = 1
LATTICE_VECTOR_QUANTIZATION_SQ4 = 2
LATTICE_VECTOR_QUANTIZATION_BQ1 = 3
LATTICE_VECTOR_QUANTIZATION_F32 = 4
LATTICE_CHANGEFEED_RETENTION_ALL = 1
LATTICE_CHANGEFEED_RETENTION_LAST = 2
LATTICE_CHANGEFEED_RETENTION_AGE = 3
LATTICE_CHANGEFEED_RETENTION_OFF = 4


class OpenOptionsV5(Structure):
    _fields_ = [
        ("struct_size", c_size_t),
        ("create", c_bool),
        ("read_only", c_bool),
        ("cache_size_mb", c_uint32),
        ("page_size", c_uint32),
        ("enable_vector", c_bool),
        ("vector_dimensions", c_uint16),
        ("enable_wal", c_bool),
        ("enable_adjacency_cache", c_bool),
        ("lock", c_bool),
        ("sync_mode", ctypes.c_uint8),
        ("full_fsync", ctypes.c_uint8),
        ("vector_metric", ctypes.c_uint8),
        ("vector_m", c_uint16),
        ("vector_ef_construction", c_uint16),
        ("changefeed_retention", ctypes.c_uint8),
        ("changefeed_retention_value", c_uint64),
    ]


class OpenOptionsV6(Structure):
    _fields_ = [
        ("struct_size", c_size_t),
        ("create", c_bool),
        ("read_only", c_bool),
        ("cache_size_mb", c_uint32),
        ("page_size", c_uint32),
        ("enable_vector", c_bool),
        ("vector_dimensions", c_uint16),
        ("enable_wal", c_bool),
        ("enable_adjacency_cache", c_bool),
        ("lock", c_bool),
        ("sync_mode", ctypes.c_uint8),
        ("full_fsync", ctypes.c_uint8),
        ("vector_metric", ctypes.c_uint8),
        ("vector_m", c_uint16),
        ("vector_ef_construction", c_uint16),
        ("changefeed_retention", ctypes.c_uint8),
        ("changefeed_retention_value", c_uint64),
        ("vector_quantization", ctypes.c_uint8),
    ]


class LatticeNodeVectorIndexOptions(Structure):
    _fields_ = [
        ("dimensions", c_uint16),
        ("metric", ctypes.c_uint8),
        ("quantization", ctypes.c_uint8),
        ("m", c_uint16),
        ("ef_construction", c_uint16),
    ]


# lattice_checkpoint_mode values.
LATTICE_CHECKPOINT_PASSIVE = 0
LATTICE_CHECKPOINT_FULL = 1
LATTICE_CHECKPOINT_TRUNCATE = 2


class LatticeCheckpointStats(Structure):
    _fields_ = [
        ("pages_flushed", c_uint32),
        ("duration_ns", c_uint64),
        ("checkpoint_lsn", c_uint64),
        ("wal_truncated", c_bool),
    ]


class LatticeBackupStats(Structure):
    _fields_ = [
        ("bytes_copied", c_uint64),
        ("pages_copied", c_uint32),
        ("pages_flushed", c_uint32),
        ("duration_ns", c_uint64),
    ]


class LatticeMergeStats(Structure):
    _fields_ = [
        ("nodes_added", c_uint64),
        ("nodes_modified", c_uint64),
        ("nodes_deleted", c_uint64),
        ("edges_added", c_uint64),
        ("edges_modified", c_uint64),
        ("edges_deleted", c_uint64),
    ]


# Type aliases
LatticeDatabase = c_void_p
LatticeTxn = c_void_p
LatticeQuery = c_void_p
LatticeResult = c_void_p
LatticeVectorResult = c_void_p
LatticeFtsResult = c_void_p
LatticeEdgeResult = c_void_p
LatticeStreamBatch = c_void_p
LatticeEmbeddingClient = c_void_p
LatticePackedResult = c_void_p
LatticePprResult = c_void_p
LatticeContextResult = c_void_p
LatticeNodeId = c_uint64
LatticeEdgeId = c_uint64


class LatticeContextOptions(Structure):
    _fields_ = [
        ("query_text", c_char_p),
        ("query_text_len", c_size_t),
        ("fts_label", c_char_p),
        ("fts_property", c_char_p),
        ("query_vector", POINTER(ctypes.c_float)),
        ("query_vector_dims", c_uint32),
        ("vector_label", c_char_p),
        ("vector_property", c_char_p),
        ("seed_node_ids", POINTER(LatticeNodeId)),
        ("seed_count", c_size_t),
        ("damping", c_double),
        ("epsilon", c_double),
        ("max_hops", c_uint16),
        ("max_nodes", c_uint32),
        ("max_tokens", c_uint32),
        ("penalize_hubs", c_bool),
        ("use_hash_embed", c_bool),
        ("active_only", c_bool),
        ("has_as_of_ms", c_bool),
        ("as_of_ms", c_int64),
    ]


class LatticeContextOptionsV2(Structure):
    _fields_ = [
        ("struct_size", c_size_t),
        ("query_text", c_char_p),
        ("query_text_len", c_size_t),
        ("fts_label", c_char_p),
        ("fts_property", c_char_p),
        ("query_vector", POINTER(ctypes.c_float)),
        ("query_vector_dims", c_uint32),
        ("vector_label", c_char_p),
        ("vector_property", c_char_p),
        ("seed_node_ids", POINTER(LatticeNodeId)),
        ("seed_count", c_size_t),
        ("damping", c_double),
        ("epsilon", c_double),
        ("max_hops", c_uint16),
        ("max_nodes", c_uint32),
        ("max_tokens", c_uint32),
        ("penalize_hubs", c_bool),
        ("use_hash_embed", c_bool),
        ("active_only", c_bool),
        ("has_as_of_ms", c_bool),
        ("as_of_ms", c_int64),
        ("recency_half_life_ms", c_uint64),
        ("has_reference_time_ms", c_bool),
        ("reference_time_ms", c_int64),
        ("recency_property", c_char_p),
        ("importance_property", c_char_p),
        ("importance_weight", c_double),
    ]


class LatticeContextOptionsV3(Structure):
    _fields_ = [
        ("struct_size", c_size_t),
        ("query_text", c_char_p),
        ("query_text_len", c_size_t),
        ("fts_label", c_char_p),
        ("fts_property", c_char_p),
        ("query_vector", POINTER(ctypes.c_float)),
        ("query_vector_dims", c_uint32),
        ("vector_label", c_char_p),
        ("vector_property", c_char_p),
        ("seed_node_ids", POINTER(LatticeNodeId)),
        ("seed_count", c_size_t),
        ("damping", c_double),
        ("epsilon", c_double),
        ("max_hops", c_uint16),
        ("max_nodes", c_uint32),
        ("max_tokens", c_uint32),
        ("penalize_hubs", c_bool),
        ("use_hash_embed", c_bool),
        ("active_only", c_bool),
        ("has_as_of_ms", c_bool),
        ("as_of_ms", c_int64),
        ("recency_half_life_ms", c_uint64),
        ("has_reference_time_ms", c_bool),
        ("reference_time_ms", c_int64),
        ("recency_property", c_char_p),
        ("importance_property", c_char_p),
        ("importance_weight", c_double),
        ("use_local_embed", c_bool),
        ("embed_model", c_char_p),
        ("use_local_rerank", c_bool),
        ("rerank_model", c_char_p),
        ("rerank_property", c_char_p),
    ]


LATTICE_FORGET_HARD_DELETE = 0
LATTICE_FORGET_TOMBSTONE = 1


class LatticeContextOptionsV4(Structure):
    _fields_ = [
        ("struct_size", c_size_t),
        ("query_text", c_char_p),
        ("query_text_len", c_size_t),
        ("fts_label", c_char_p),
        ("fts_property", c_char_p),
        ("query_vector", POINTER(ctypes.c_float)),
        ("query_vector_dims", c_uint32),
        ("vector_label", c_char_p),
        ("vector_property", c_char_p),
        ("seed_node_ids", POINTER(LatticeNodeId)),
        ("seed_count", c_size_t),
        ("damping", c_double),
        ("epsilon", c_double),
        ("max_hops", c_uint16),
        ("max_nodes", c_uint32),
        ("max_tokens", c_uint32),
        ("penalize_hubs", c_bool),
        ("use_hash_embed", c_bool),
        ("active_only", c_bool),
        ("has_as_of_ms", c_bool),
        ("as_of_ms", c_int64),
        ("recency_half_life_ms", c_uint64),
        ("has_reference_time_ms", c_bool),
        ("reference_time_ms", c_int64),
        ("recency_property", c_char_p),
        ("importance_property", c_char_p),
        ("importance_weight", c_double),
        ("use_local_embed", c_bool),
        ("embed_model", c_char_p),
        ("use_local_rerank", c_bool),
        ("rerank_model", c_char_p),
        ("rerank_property", c_char_p),
        ("has_window_start", c_bool),
        ("window_start_ms", c_int64),
        ("has_window_end", c_bool),
        ("window_end_ms", c_int64),
        ("window_strict", c_bool),
        ("filter_property", c_char_p),
        ("filter_value", LatticeValue),
    ]


class LatticeTemporalEdgeOptions(Structure):
    _fields_ = [
        ("struct_size", c_size_t),
        ("source_id", LatticeNodeId),
        ("target_id", LatticeNodeId),
        ("edge_type", c_char_p),
        ("valid_from_ms", c_int64),
        ("properties", POINTER(LatticePropertyEntry)),
        ("property_count", c_uint32),
        ("disable_supersede_active", c_bool),
        ("disable_coalesce_same_target", c_bool),
        ("valid_from_key", c_char_p),
        ("valid_to_key", c_char_p),
    ]


class LatticeForgetClosureOptions(Structure):
    _fields_ = [
        ("struct_size", c_size_t),
        ("mode", c_int),
        ("child_edge_types", POINTER(c_char_p)),
        ("child_edge_type_count", c_size_t),
        ("use_custom_child_edge_types", c_bool),
        ("provenance_edge_types", POINTER(c_char_p)),
        ("provenance_edge_type_count", c_size_t),
        ("use_custom_provenance_edge_types", c_bool),
        ("preserve_property", c_char_p),
        ("remove_labels", POINTER(c_char_p)),
        ("remove_label_count", c_size_t),
        ("has_timestamp_ms", c_bool),
        ("timestamp_ms", c_int64),
    ]


class LatticeResolveEntityOptions(Structure):
    _fields_ = [
        ("struct_size", c_size_t),
        ("label", c_char_p),
        ("name", c_char_p),
        ("name_len", c_size_t),
        ("name_property", c_char_p),
        ("aliases_property", c_char_p),
        ("vector_property", c_char_p),
        ("query_vector", POINTER(ctypes.c_float)),
        ("query_vector_dims", c_uint32),
        ("max_edit_distance", c_uint32),
        ("max_vector_distance", ctypes.c_float),
        ("disable_fuzzy", c_bool),
        ("use_hash_embed", c_bool),
        ("create_if_missing", c_bool),
        ("record_alias", c_bool),
    ]


class LatticeResolveEntityResult(Structure):
    _fields_ = [
        ("found", c_bool),
        ("created", c_bool),
        ("node_id", LatticeNodeId),
        ("match_kind", c_int),
        ("confidence", c_double),
    ]


class LatticeIndexOptions(Structure):
    _fields_ = [
        ("struct_size", c_size_t),
        ("max_file_bytes", c_size_t),
        ("chunk_max_chars", c_size_t),
        ("embed_model", c_char_p),
        ("hash_embed_dims", c_uint16),
        ("disable_prune_deleted", c_bool),
        ("disable_gitignore", c_bool),
        ("use_hash_embed", c_bool),
        ("use_local_embed", c_bool),
    ]


class LatticeIndexStats(Structure):
    _fields_ = [
        ("files_scanned", c_uint64),
        ("files_added", c_uint64),
        ("files_updated", c_uint64),
        ("files_unchanged", c_uint64),
        ("files_deleted", c_uint64),
        ("files_skipped", c_uint64),
        ("sections_created", c_uint64),
        ("symbols_created", c_uint64),
        ("links_created", c_uint64),
        ("embeddings_computed", c_uint64),
        ("duration_ns", c_uint64),
    ]


class LatticeHierarchyOptions(Structure):
    _fields_ = [
        ("struct_size", c_size_t),
        ("levels", ctypes.c_uint8),
        ("base_resolution", c_double),
        ("resolution_scale", c_double),
        ("label", c_char_p),
        ("relationship_type", c_char_p),
        ("summary_max_entities", c_uint32),
        ("disable_incremental", c_bool),
    ]


class LatticeHierarchyStats(Structure):
    _fields_ = [
        ("levels_built", c_uint32),
        ("communities_created", c_uint32),
        ("communities_updated", c_uint32),
        ("communities_unchanged", c_uint32),
        ("communities_removed", c_uint32),
        ("modularity", c_double),
    ]


class LatticeSnapshotDeltaInfo(Structure):
    _fields_ = [
        ("is_encrypted", c_bool),
        ("is_bootstrap", c_bool),
        ("header_size", c_uint32),
        ("block_size", c_uint32),
        ("base_blocks", c_uint32),
        ("target_blocks", c_uint32),
        ("changed_blocks", c_uint32),
        ("unchanged_blocks", c_uint32),
        ("db_id", ctypes.c_uint8 * 16),
        ("delta_bytes", c_uint64),
        ("target_file_bytes", c_uint64),
        ("expected_target_crc32c", c_uint32),
        ("delta_crc32c", c_uint32),
        ("savings_ratio", c_double),
    ]

LATTICE_PACKED_RESULT_MAGIC = 0x4C505231
LATTICE_PACKED_RESULT_VERSION = 1


class LatticeQueryParam(Structure):
    _fields_ = [
        ("name", c_char_p),
        ("value", LatticeValue),
    ]


class EmbeddingConfig(Structure):
    _fields_ = [
        ("endpoint", c_char_p),
        ("model", c_char_p),
        ("api_format", c_int),
        ("api_key", c_char_p),
        ("timeout_ms", c_uint32),
    ]


class LatticeLib:
    """Wrapper for the Lattice C library."""

    def __init__(self) -> None:
        lib_path = _find_library()
        if lib_path is None:
            raise RuntimeError(
                "Could not find liblattice. "
                "Set LATTICE_LIB_PATH or LATTICE_PREFIX, "
                "configure PKG_CONFIG_PATH for an installed build, "
                "or build from source with 'zig build shared'."
            )

        self._lib = ctypes.CDLL(str(lib_path))
        self._has_lattice_open_v2 = hasattr(self._lib, "lattice_open_v2")
        self._has_lattice_open_v3 = hasattr(self._lib, "lattice_open_v3")
        self._has_lattice_open_v4 = hasattr(self._lib, "lattice_open_v4")
        self._has_lattice_open_v5 = hasattr(self._lib, "lattice_open_v5")
        self._has_lattice_open_v6 = hasattr(self._lib, "lattice_open_v6")
        self._has_lattice_open_encrypted = hasattr(self._lib, "lattice_open_encrypted")
        self._has_node_detach_delete = hasattr(self._lib, "lattice_node_detach_delete")
        self._has_get_properties = hasattr(self._lib, "lattice_node_get_properties")
        self._has_serialize = hasattr(self._lib, "lattice_serialize")
        self._has_changefeed_status = hasattr(self._lib, "lattice_changefeed_status")
        self._has_deserialize_borrowed = hasattr(self._lib, "lattice_deserialize_borrowed")
        self._has_deserialize_v5 = hasattr(self._lib, "lattice_deserialize_v5")
        self._has_deserialize_borrowed_v5 = hasattr(self._lib, "lattice_deserialize_borrowed_v5")
        self._has_checkpoint = hasattr(self._lib, "lattice_checkpoint")
        self._has_set_auto_checkpoint = hasattr(self._lib, "lattice_set_auto_checkpoint")
        self._has_packed_query = hasattr(self._lib, "lattice_query_execute_packed")
        self._has_scoped_vector_index = hasattr(self._lib, "lattice_node_vector_index_create")
        self._has_scoped_vector_index_options = hasattr(
            self._lib, "lattice_node_vector_index_create_with_options"
        )
        self._has_backup = hasattr(self._lib, "lattice_database_backup")
        self._has_fork = hasattr(self._lib, "lattice_database_fork")
        self._has_fork_diff_merge = hasattr(self._lib, "lattice_database_merge_fork")
        self._has_metrics = hasattr(self._lib, "lattice_database_metrics_json")
        self._has_context_retrieval = hasattr(self._lib, "lattice_retrieve_context")
        self._has_context_retrieval_v2 = hasattr(self._lib, "lattice_retrieve_context_v2")
        self._has_context_retrieval_v3 = hasattr(self._lib, "lattice_retrieve_context_v3")
        self._has_context_retrieval_v4 = hasattr(self._lib, "lattice_retrieve_context_v4")
        self._has_node_has_vector = hasattr(self._lib, "lattice_node_has_vector")
        self._has_node_upsert_by_key = hasattr(self._lib, "lattice_node_upsert_by_key")
        self._has_edge_assert_temporal = hasattr(self._lib, "lattice_edge_assert_temporal")
        self._has_forget_closure = hasattr(self._lib, "lattice_forget_closure")
        self._has_vector_search_filtered = hasattr(self._lib, "lattice_vector_search_filtered")
        self._has_fts_search_filtered = hasattr(self._lib, "lattice_fts_search_filtered")
        self._has_resolve_entity = hasattr(self._lib, "lattice_resolve_entity")
        self._has_batch_insert_nodes = hasattr(self._lib, "lattice_batch_insert_nodes")
        self._has_batch_insert_edges = hasattr(self._lib, "lattice_batch_insert_edges")
        self._has_cli_run = hasattr(self._lib, "lattice_cli_run")
        self._has_local_embed = hasattr(self._lib, "lattice_local_embed")
        self._has_local_rerank = hasattr(self._lib, "lattice_local_rerank")
        self._has_index_directory = hasattr(self._lib, "lattice_index_directory")
        self._has_hierarchy = hasattr(self._lib, "lattice_refresh_hierarchy")
        self._has_snapshot_delta = hasattr(self._lib, "lattice_database_snapshot_manifest")
        self._setup_functions()

    def _setup_functions(self) -> None:
        """Set up function signatures."""
        # lattice_open
        self._lib.lattice_open.argtypes = [
            c_char_p,
            POINTER(OpenOptions),
            POINTER(LatticeDatabase),
        ]
        self._lib.lattice_open.restype = c_int

        if self._has_lattice_open_v2:
            self._lib.lattice_open_v2.argtypes = [
                c_char_p,
                POINTER(OpenOptionsV2),
                POINTER(LatticeDatabase),
            ]
            self._lib.lattice_open_v2.restype = c_int

        if self._has_lattice_open_v3:
            self._lib.lattice_open_v3.argtypes = [
                c_char_p,
                POINTER(OpenOptionsV3),
                POINTER(LatticeDatabase),
            ]
            self._lib.lattice_open_v3.restype = c_int

        if self._has_lattice_open_v4:
            self._lib.lattice_open_v4.argtypes = [
                c_char_p,
                POINTER(OpenOptionsV4),
                POINTER(LatticeDatabase),
            ]
            self._lib.lattice_open_v4.restype = c_int

        if self._has_lattice_open_v5:
            self._lib.lattice_open_v5.argtypes = [
                c_char_p,
                POINTER(OpenOptionsV5),
                POINTER(LatticeDatabase),
            ]
            self._lib.lattice_open_v5.restype = c_int

        if self._has_lattice_open_encrypted:
            self._lib.lattice_open_encrypted.argtypes = [
                c_char_p,
                POINTER(c_ubyte),
                c_size_t,
                POINTER(OpenOptionsV5),
                POINTER(LatticeDatabase),
            ]
            self._lib.lattice_open_encrypted.restype = c_int

        if self._has_changefeed_status:
            self._lib.lattice_changefeed_status.argtypes = [
                LatticeDatabase,
                POINTER(ctypes.c_uint8),
                POINTER(c_uint64),
                POINTER(c_uint64),
                POINTER(c_uint64),
            ]
            self._lib.lattice_changefeed_status.restype = c_int
            self._lib.lattice_changefeed_trim.argtypes = [LatticeDatabase, POINTER(c_uint64)]
            self._lib.lattice_changefeed_trim.restype = c_int

        if self._has_serialize:
            self._lib.lattice_serialize.argtypes = [
                LatticeDatabase,
                POINTER(POINTER(c_ubyte)),
                POINTER(c_size_t),
            ]
            self._lib.lattice_serialize.restype = c_int
            self._lib.lattice_deserialize.argtypes = [
                POINTER(c_ubyte),
                c_size_t,
                POINTER(OpenOptionsV4),
                POINTER(LatticeDatabase),
            ]
            self._lib.lattice_deserialize.restype = c_int
            self._lib.lattice_free_bytes.argtypes = [POINTER(c_ubyte), c_size_t]
            self._lib.lattice_free_bytes.restype = None

        if self._has_deserialize_borrowed:
            self._lib.lattice_deserialize_borrowed.argtypes = [
                POINTER(c_ubyte),
                c_size_t,
                POINTER(OpenOptionsV4),
                POINTER(LatticeDatabase),
            ]
            self._lib.lattice_deserialize_borrowed.restype = c_int

        if self._has_deserialize_v5:
            self._lib.lattice_deserialize_v5.argtypes = [
                POINTER(c_ubyte),
                c_size_t,
                POINTER(OpenOptionsV5),
                POINTER(LatticeDatabase),
            ]
            self._lib.lattice_deserialize_v5.restype = c_int

        if self._has_deserialize_borrowed_v5:
            self._lib.lattice_deserialize_borrowed_v5.argtypes = [
                POINTER(c_ubyte),
                c_size_t,
                POINTER(OpenOptionsV5),
                POINTER(LatticeDatabase),
            ]
            self._lib.lattice_deserialize_borrowed_v5.restype = c_int

        # lattice_close
        self._lib.lattice_close.argtypes = [LatticeDatabase]
        self._lib.lattice_close.restype = c_int

        if self._has_checkpoint:
            self._lib.lattice_checkpoint.argtypes = [
                LatticeDatabase,
                c_int,
                POINTER(LatticeCheckpointStats),
            ]
            self._lib.lattice_checkpoint.restype = c_int

        if self._has_set_auto_checkpoint:
            self._lib.lattice_set_auto_checkpoint.argtypes = [
                LatticeDatabase,
                c_uint64,
                c_uint64,
            ]
            self._lib.lattice_set_auto_checkpoint.restype = c_int

        if self._has_backup:
            self._lib.lattice_database_backup.argtypes = [
                LatticeDatabase,
                c_char_p,
                POINTER(LatticeBackupStats),
            ]
            self._lib.lattice_database_backup.restype = c_int

        if self._has_fork:
            self._lib.lattice_database_fork.argtypes = [
                LatticeDatabase,
                POINTER(LatticeDatabase),
            ]
            self._lib.lattice_database_fork.restype = c_int

        if self._has_fork_diff_merge:
            self._lib.lattice_database_diff_json.argtypes = [
                LatticeDatabase,
                LatticeDatabase,
                POINTER(c_char_p),
                POINTER(c_size_t),
            ]
            self._lib.lattice_database_diff_json.restype = c_int

            self._lib.lattice_database_merge_fork.argtypes = [
                LatticeDatabase,
                LatticeDatabase,
                POINTER(LatticeMergeStats),
            ]
            self._lib.lattice_database_merge_fork.restype = c_int

        if self._has_metrics:
            self._lib.lattice_database_metrics_json.argtypes = [
                LatticeDatabase,
                POINTER(c_char_p),
                POINTER(c_size_t),
            ]
            self._lib.lattice_database_metrics_json.restype = c_int

            self._lib.lattice_database_metrics_prometheus.argtypes = [
                LatticeDatabase,
                POINTER(c_char_p),
                POINTER(c_size_t),
            ]
            self._lib.lattice_database_metrics_prometheus.restype = c_int

            self._lib.lattice_database_metrics_reset.argtypes = [LatticeDatabase]
            self._lib.lattice_database_metrics_reset.restype = c_int

            self._lib.lattice_database_set_slow_query_threshold_us.argtypes = [
                LatticeDatabase,
                c_uint64,
            ]
            self._lib.lattice_database_set_slow_query_threshold_us.restype = c_int

            self._lib.lattice_database_clear_slow_queries.argtypes = [LatticeDatabase]
            self._lib.lattice_database_clear_slow_queries.restype = c_int

        # lattice_begin
        self._lib.lattice_begin.argtypes = [
            LatticeDatabase,
            c_int,
            POINTER(LatticeTxn),
        ]
        self._lib.lattice_begin.restype = c_int

        # lattice_commit
        self._lib.lattice_commit.argtypes = [LatticeTxn]
        self._lib.lattice_commit.restype = c_int

        # lattice_rollback
        self._lib.lattice_rollback.argtypes = [LatticeTxn]
        self._lib.lattice_rollback.restype = c_int

        # lattice_node_create
        self._lib.lattice_node_create.argtypes = [
            LatticeTxn,
            c_char_p,
            POINTER(LatticeNodeId),
        ]
        self._lib.lattice_node_create.restype = c_int

        # lattice_node_add_label
        self._lib.lattice_node_add_label.argtypes = [
            LatticeTxn,
            LatticeNodeId,
            c_char_p,
        ]
        self._lib.lattice_node_add_label.restype = c_int

        # lattice_node_remove_label
        self._lib.lattice_node_remove_label.argtypes = [
            LatticeTxn,
            LatticeNodeId,
            c_char_p,
        ]
        self._lib.lattice_node_remove_label.restype = c_int

        # lattice_node_delete
        self._lib.lattice_node_delete.argtypes = [LatticeTxn, LatticeNodeId]
        self._lib.lattice_node_delete.restype = c_int

        if self._has_node_detach_delete:
            self._lib.lattice_node_detach_delete.argtypes = [LatticeTxn, LatticeNodeId]
            self._lib.lattice_node_detach_delete.restype = c_int

        # lattice_node_set_property
        self._lib.lattice_node_set_property.argtypes = [
            LatticeTxn,
            LatticeNodeId,
            c_char_p,
            POINTER(LatticeValue),
        ]
        self._lib.lattice_node_set_property.restype = c_int

        # lattice_node_get_property
        self._lib.lattice_node_get_property.argtypes = [
            LatticeTxn,
            LatticeNodeId,
            c_char_p,
            POINTER(LatticeValue),
        ]
        self._lib.lattice_node_get_property.restype = c_int

        # lattice_node_get_properties
        if self._has_get_properties:
            self._lib.lattice_node_get_properties.argtypes = [
                LatticeTxn,
                LatticeNodeId,
                POINTER(LatticeValue),
            ]
            self._lib.lattice_node_get_properties.restype = c_int

        # lattice_node_exists
        self._lib.lattice_node_exists.argtypes = [
            LatticeTxn,
            LatticeNodeId,
            POINTER(c_bool),
        ]
        self._lib.lattice_node_exists.restype = c_int

        # lattice_node_get_labels
        self._lib.lattice_node_get_labels.argtypes = [
            LatticeTxn,
            LatticeNodeId,
            POINTER(c_char_p),
        ]
        self._lib.lattice_node_get_labels.restype = c_int

        # lattice_get_nodes_by_label
        self._lib.lattice_get_nodes_by_label.argtypes = [
            LatticeDatabase,
            c_char_p,
            c_size_t,
            POINTER(POINTER(LatticeNodeId)),
            POINTER(c_size_t),
        ]
        self._lib.lattice_get_nodes_by_label.restype = c_int

        # lattice_get_nodes_by_label_txn
        self._lib.lattice_get_nodes_by_label_txn.argtypes = [
            LatticeTxn,
            c_char_p,
            c_size_t,
            POINTER(POINTER(LatticeNodeId)),
            POINTER(c_size_t),
        ]
        self._lib.lattice_get_nodes_by_label_txn.restype = c_int

        self._lib.lattice_node_property_index_create.argtypes = [
            LatticeDatabase,
            c_char_p,
            c_char_p,
        ]
        self._lib.lattice_node_property_index_create.restype = c_int

        self._lib.lattice_node_property_index_drop.argtypes = [
            LatticeDatabase,
            c_char_p,
            c_char_p,
        ]
        self._lib.lattice_node_property_index_drop.restype = c_int

        self._lib.lattice_nodes_find_by_label_property.argtypes = [
            LatticeTxn,
            c_char_p,
            c_char_p,
            POINTER(LatticeValue),
            c_size_t,
            POINTER(POINTER(LatticeNodeId)),
            POINTER(c_size_t),
        ]
        self._lib.lattice_nodes_find_by_label_property.restype = c_int

        self._lib.lattice_edge_property_index_create.argtypes = [
            LatticeDatabase,
            c_char_p,
            c_char_p,
        ]
        self._lib.lattice_edge_property_index_create.restype = c_int

        self._lib.lattice_edge_property_index_drop.argtypes = [
            LatticeDatabase,
            c_char_p,
            c_char_p,
        ]
        self._lib.lattice_edge_property_index_drop.restype = c_int

        self._lib.lattice_edges_find_by_type_property.argtypes = [
            LatticeTxn,
            c_char_p,
            c_char_p,
            POINTER(LatticeValue),
            c_size_t,
            POINTER(POINTER(LatticeEdgeId)),
            POINTER(c_size_t),
        ]
        self._lib.lattice_edges_find_by_type_property.restype = c_int

        self._lib.lattice_free_edge_ids.argtypes = [
            POINTER(LatticeEdgeId),
            c_size_t,
        ]
        self._lib.lattice_free_edge_ids.restype = None

        # lattice_free_node_ids
        self._lib.lattice_free_node_ids.argtypes = [
            POINTER(LatticeNodeId),
            c_size_t,
        ]
        self._lib.lattice_free_node_ids.restype = None

        # lattice_free_string
        self._lib.lattice_free_string.argtypes = [c_char_p]
        self._lib.lattice_free_string.restype = None

        # lattice_value_free
        self._lib.lattice_value_free.argtypes = [POINTER(LatticeValue)]
        self._lib.lattice_value_free.restype = None

        # stream operations
        self._lib.lattice_stream_publish.argtypes = [
            LatticeTxn,
            c_char_p,
            c_size_t,
            c_char_p,
            c_size_t,
            POINTER(LatticeValue),
        ]
        self._lib.lattice_stream_publish.restype = c_int

        self._lib.lattice_stream_publish_get_sequence.argtypes = [
            LatticeTxn,
            c_char_p,
            c_size_t,
            c_char_p,
            c_size_t,
            POINTER(LatticeValue),
            POINTER(c_uint64),
        ]
        self._lib.lattice_stream_publish_get_sequence.restype = c_int

        self._lib.lattice_stream_read.argtypes = [
            LatticeDatabase,
            c_char_p,
            c_size_t,
            c_uint64,
            c_size_t,
            c_uint32,
            POINTER(LatticeStreamBatch),
        ]
        self._lib.lattice_stream_read.restype = c_int

        self._lib.lattice_stream_batch_count.argtypes = [LatticeStreamBatch]
        self._lib.lattice_stream_batch_count.restype = c_size_t

        self._lib.lattice_stream_batch_get.argtypes = [
            LatticeStreamBatch,
            c_size_t,
            POINTER(c_uint64),
            POINTER(POINTER(c_char)),
            POINTER(c_size_t),
            POINTER(POINTER(LatticeValue)),
        ]
        self._lib.lattice_stream_batch_get.restype = c_int

        self._lib.lattice_stream_batch_free.argtypes = [LatticeStreamBatch]
        self._lib.lattice_stream_batch_free.restype = None

        self._lib.lattice_stream_get_offset.argtypes = [
            LatticeDatabase,
            c_char_p,
            c_size_t,
            c_char_p,
            c_size_t,
            POINTER(c_bool),
            POINTER(c_uint64),
        ]
        self._lib.lattice_stream_get_offset.restype = c_int

        self._lib.lattice_stream_set_offset.argtypes = [
            LatticeTxn,
            c_char_p,
            c_size_t,
            c_char_p,
            c_size_t,
            c_uint64,
        ]
        self._lib.lattice_stream_set_offset.restype = c_int

        self._lib.lattice_stream_trim.argtypes = [
            LatticeTxn,
            c_char_p,
            c_size_t,
            c_uint64,
        ]
        self._lib.lattice_stream_trim.restype = c_int

        # lattice_node_set_vector
        self._lib.lattice_node_set_vector.argtypes = [
            LatticeTxn,
            LatticeNodeId,
            c_char_p,
            POINTER(ctypes.c_float),
            c_uint32,
        ]
        self._lib.lattice_node_set_vector.restype = c_int

        # lattice_node_get_vector
        self._lib.lattice_node_get_vector.argtypes = [
            LatticeTxn,
            LatticeNodeId,
            c_char_p,
            POINTER(POINTER(ctypes.c_float)),
            POINTER(c_uint32),
        ]
        self._lib.lattice_node_get_vector.restype = c_int

        # lattice_free_vector
        self._lib.lattice_free_vector.argtypes = [
            POINTER(ctypes.c_float),
            c_uint32,
        ]
        self._lib.lattice_free_vector.restype = None

        # lattice_node_remove_vector
        self._lib.lattice_node_remove_vector.argtypes = [
            LatticeTxn,
            LatticeNodeId,
            c_char_p,
        ]
        self._lib.lattice_node_remove_vector.restype = c_int

        if self._has_node_has_vector:
            self._lib.lattice_node_has_vector.argtypes = [
                LatticeTxn,
                LatticeNodeId,
                c_char_p,
                POINTER(c_bool),
            ]
            self._lib.lattice_node_has_vector.restype = c_int

        if self._has_node_upsert_by_key:
            self._lib.lattice_node_upsert_by_key.argtypes = [
                LatticeTxn,
                c_char_p,
                c_char_p,
                POINTER(LatticeValue),
                POINTER(LatticePropertyEntry),
                c_uint32,
                POINTER(LatticeNodeId),
                POINTER(c_bool),
            ]
            self._lib.lattice_node_upsert_by_key.restype = c_int

        if self._has_edge_assert_temporal:
            self._lib.lattice_edge_assert_temporal.argtypes = [
                LatticeTxn,
                POINTER(LatticeTemporalEdgeOptions),
                POINTER(LatticeEdgeId),
                POINTER(c_uint32),
            ]
            self._lib.lattice_edge_assert_temporal.restype = c_int

        if self._has_forget_closure:
            self._lib.lattice_forget_closure.argtypes = [
                LatticeTxn,
                POINTER(LatticeNodeId),
                c_size_t,
                POINTER(LatticeForgetClosureOptions),
                POINTER(c_uint32),
                POINTER(c_uint32),
            ]
            self._lib.lattice_forget_closure.restype = c_int

        # lattice_batch_insert
        self._lib.lattice_batch_insert.argtypes = [
            LatticeTxn,
            POINTER(NodeWithVector),
            c_uint32,
            POINTER(LatticeNodeId),
            POINTER(c_uint32),
        ]
        self._lib.lattice_batch_insert.restype = c_int

        if self._has_batch_insert_nodes:
            self._lib.lattice_batch_insert_nodes.argtypes = [
                LatticeTxn,
                POINTER(LatticeNodeSpec),
                c_uint32,
                POINTER(LatticeNodeId),
                POINTER(c_uint32),
            ]
            self._lib.lattice_batch_insert_nodes.restype = c_int

        if self._has_batch_insert_edges:
            self._lib.lattice_batch_insert_edges.argtypes = [
                LatticeTxn,
                POINTER(LatticeEdgeSpec),
                c_uint32,
                POINTER(LatticeEdgeId),
                POINTER(c_uint32),
            ]
            self._lib.lattice_batch_insert_edges.restype = c_int

        # lattice_vector_search
        self._lib.lattice_vector_search.argtypes = [
            LatticeDatabase,
            POINTER(ctypes.c_float),
            c_uint32,
            c_uint32,
            c_uint16,
            POINTER(LatticeVectorResult),
        ]
        self._lib.lattice_vector_search.restype = c_int

        # lattice_vector_search_txn
        self._lib.lattice_vector_search_txn.argtypes = [
            LatticeTxn,
            POINTER(ctypes.c_float),
            c_uint32,
            c_uint32,
            c_uint16,
            POINTER(LatticeVectorResult),
        ]
        self._lib.lattice_vector_search_txn.restype = c_int

        if self._has_scoped_vector_index:
            self._lib.lattice_node_vector_index_create.argtypes = [
                LatticeDatabase,
                c_char_p,
                c_char_p,
                c_uint16,
                ctypes.c_uint8,
                c_uint16,
                c_uint16,
            ]
            self._lib.lattice_node_vector_index_create.restype = c_int

            if self._has_scoped_vector_index_options:
                self._lib.lattice_node_vector_index_create_with_options.argtypes = [
                    LatticeDatabase,
                    c_char_p,
                    c_char_p,
                    POINTER(LatticeNodeVectorIndexOptions),
                ]
                self._lib.lattice_node_vector_index_create_with_options.restype = c_int

            self._lib.lattice_node_vector_index_drop.argtypes = [
                LatticeDatabase,
                c_char_p,
                c_char_p,
            ]
            self._lib.lattice_node_vector_index_drop.restype = c_int

            self._lib.lattice_node_vector_index_exists.argtypes = [
                LatticeDatabase,
                c_char_p,
                c_char_p,
                POINTER(ctypes.c_bool),
            ]
            self._lib.lattice_node_vector_index_exists.restype = c_int

            self._lib.lattice_vector_search_index.argtypes = [
                LatticeDatabase,
                c_char_p,
                c_char_p,
                POINTER(ctypes.c_float),
                c_uint32,
                c_uint32,
                c_uint16,
                POINTER(LatticeVectorResult),
            ]
            self._lib.lattice_vector_search_index.restype = c_int

            self._lib.lattice_vector_search_index_txn.argtypes = [
                LatticeTxn,
                c_char_p,
                c_char_p,
                POINTER(ctypes.c_float),
                c_uint32,
                c_uint32,
                c_uint16,
                POINTER(LatticeVectorResult),
            ]
            self._lib.lattice_vector_search_index_txn.restype = c_int

        if self._has_vector_search_filtered:
            self._lib.lattice_vector_search_filtered.argtypes = [
                LatticeDatabase,
                c_char_p,
                c_char_p,
                POINTER(ctypes.c_float),
                c_uint32,
                c_uint32,
                c_uint16,
                c_char_p,
                POINTER(LatticeValue),
                POINTER(LatticeVectorResult),
            ]
            self._lib.lattice_vector_search_filtered.restype = c_int

            self._lib.lattice_vector_search_filtered_txn.argtypes = [
                LatticeTxn,
                c_char_p,
                c_char_p,
                POINTER(ctypes.c_float),
                c_uint32,
                c_uint32,
                c_uint16,
                c_char_p,
                POINTER(LatticeValue),
                POINTER(LatticeVectorResult),
            ]
            self._lib.lattice_vector_search_filtered_txn.restype = c_int

        # lattice_vector_result_count
        self._lib.lattice_vector_result_count.argtypes = [LatticeVectorResult]
        self._lib.lattice_vector_result_count.restype = c_uint32

        # lattice_vector_result_get
        self._lib.lattice_vector_result_get.argtypes = [
            LatticeVectorResult,
            c_uint32,
            POINTER(LatticeNodeId),
            POINTER(ctypes.c_float),
        ]
        self._lib.lattice_vector_result_get.restype = c_int

        # lattice_vector_result_free
        self._lib.lattice_vector_result_free.argtypes = [LatticeVectorResult]
        self._lib.lattice_vector_result_free.restype = None

        # lattice_fts_search
        self._lib.lattice_fts_search.argtypes = [
            LatticeDatabase,
            c_char_p,
            c_char_p,
            c_char_p,
            c_size_t,
            c_uint32,
            POINTER(LatticeFtsResult),
        ]
        self._lib.lattice_fts_search.restype = c_int

        # lattice_fts_search_txn
        self._lib.lattice_fts_search_txn.argtypes = [
            LatticeTxn,
            c_char_p,
            c_char_p,
            c_char_p,
            c_size_t,
            c_uint32,
            POINTER(LatticeFtsResult),
        ]
        self._lib.lattice_fts_search_txn.restype = c_int

        # lattice_fts_search_fuzzy
        self._lib.lattice_fts_search_fuzzy.argtypes = [
            LatticeDatabase,
            c_char_p,
            c_char_p,
            c_char_p,
            c_size_t,
            c_uint32,
            c_uint32,
            c_uint32,
            POINTER(LatticeFtsResult),
        ]
        self._lib.lattice_fts_search_fuzzy.restype = c_int

        # lattice_fts_search_fuzzy_txn
        self._lib.lattice_fts_search_fuzzy_txn.argtypes = [
            LatticeTxn,
            c_char_p,
            c_char_p,
            c_char_p,
            c_size_t,
            c_uint32,
            c_uint32,
            c_uint32,
            POINTER(LatticeFtsResult),
        ]
        self._lib.lattice_fts_search_fuzzy_txn.restype = c_int

        if self._has_fts_search_filtered:
            self._lib.lattice_fts_search_filtered.argtypes = [
                LatticeDatabase,
                c_char_p,
                c_char_p,
                c_char_p,
                c_uint32,
                c_char_p,
                POINTER(LatticeValue),
                POINTER(LatticeFtsResult),
            ]
            self._lib.lattice_fts_search_filtered.restype = c_int

            self._lib.lattice_fts_search_filtered_txn.argtypes = [
                LatticeTxn,
                c_char_p,
                c_char_p,
                c_char_p,
                c_uint32,
                c_char_p,
                POINTER(LatticeValue),
                POINTER(LatticeFtsResult),
            ]
            self._lib.lattice_fts_search_filtered_txn.restype = c_int

        # lattice_node_fts_index_create
        self._lib.lattice_node_fts_index_create.argtypes = [
            LatticeDatabase,
            c_char_p,
            c_char_p,
        ]
        self._lib.lattice_node_fts_index_create.restype = c_int

        if hasattr(self._lib, "lattice_node_fts_index_create_with_options"):
            self._lib.lattice_node_fts_index_create_with_options.argtypes = [
                LatticeDatabase,
                c_char_p,
                c_char_p,
                POINTER(LatticeFtsIndexOptions),
            ]
            self._lib.lattice_node_fts_index_create_with_options.restype = c_int

        # lattice_node_fts_index_drop
        self._lib.lattice_node_fts_index_drop.argtypes = [
            LatticeDatabase,
            c_char_p,
            c_char_p,
        ]
        self._lib.lattice_node_fts_index_drop.restype = c_int

        # lattice_node_fts_index_exists
        self._lib.lattice_node_fts_index_exists.argtypes = [
            LatticeDatabase,
            c_char_p,
            c_char_p,
            POINTER(ctypes.c_bool),
        ]
        self._lib.lattice_node_fts_index_exists.restype = c_int

        # lattice_edge_fts_index_create
        self._lib.lattice_edge_fts_index_create.argtypes = [
            LatticeDatabase,
            c_char_p,
            c_char_p,
        ]
        self._lib.lattice_edge_fts_index_create.restype = c_int

        if hasattr(self._lib, "lattice_edge_fts_index_create_with_options"):
            self._lib.lattice_edge_fts_index_create_with_options.argtypes = [
                LatticeDatabase,
                c_char_p,
                c_char_p,
                POINTER(LatticeFtsIndexOptions),
            ]
            self._lib.lattice_edge_fts_index_create_with_options.restype = c_int

        # lattice_edge_fts_index_drop
        self._lib.lattice_edge_fts_index_drop.argtypes = [
            LatticeDatabase,
            c_char_p,
            c_char_p,
        ]
        self._lib.lattice_edge_fts_index_drop.restype = c_int

        # lattice_edge_fts_index_exists
        self._lib.lattice_edge_fts_index_exists.argtypes = [
            LatticeDatabase,
            c_char_p,
            c_char_p,
            POINTER(ctypes.c_bool),
        ]
        self._lib.lattice_edge_fts_index_exists.restype = c_int

        # lattice_fts_result_count
        self._lib.lattice_fts_result_count.argtypes = [LatticeFtsResult]
        self._lib.lattice_fts_result_count.restype = c_uint32

        # lattice_fts_result_get
        self._lib.lattice_fts_result_get.argtypes = [
            LatticeFtsResult,
            c_uint32,
            POINTER(LatticeNodeId),
            POINTER(ctypes.c_float),
        ]
        self._lib.lattice_fts_result_get.restype = c_int

        # lattice_fts_result_free
        self._lib.lattice_fts_result_free.argtypes = [LatticeFtsResult]
        self._lib.lattice_fts_result_free.restype = None

        # lattice_edge_create
        self._lib.lattice_edge_create.argtypes = [
            LatticeTxn,
            LatticeNodeId,
            LatticeNodeId,
            c_char_p,
            POINTER(LatticeEdgeId),
        ]
        self._lib.lattice_edge_create.restype = c_int

        # lattice_edge_delete
        self._lib.lattice_edge_delete.argtypes = [
            LatticeTxn,
            LatticeNodeId,
            LatticeNodeId,
            c_char_p,
        ]
        self._lib.lattice_edge_delete.restype = c_int

        # lattice_edge_set_property
        self._lib.lattice_edge_set_property.argtypes = [
            LatticeTxn,
            LatticeEdgeId,
            c_char_p,
            POINTER(LatticeValue),
        ]
        self._lib.lattice_edge_set_property.restype = c_int

        # lattice_edge_get_property
        self._lib.lattice_edge_get_property.argtypes = [
            LatticeTxn,
            LatticeEdgeId,
            c_char_p,
            POINTER(LatticeValue),
        ]
        self._lib.lattice_edge_get_property.restype = c_int

        # lattice_edge_get_properties
        if self._has_get_properties:
            self._lib.lattice_edge_get_properties.argtypes = [
                LatticeTxn,
                LatticeEdgeId,
                POINTER(LatticeValue),
            ]
            self._lib.lattice_edge_get_properties.restype = c_int

        # lattice_edge_remove_property
        self._lib.lattice_edge_remove_property.argtypes = [
            LatticeTxn,
            LatticeEdgeId,
            c_char_p,
        ]
        self._lib.lattice_edge_remove_property.restype = c_int

        # lattice_edge_get_outgoing
        self._lib.lattice_edge_get_outgoing.argtypes = [
            LatticeTxn,
            LatticeNodeId,
            POINTER(LatticeEdgeResult),
        ]
        self._lib.lattice_edge_get_outgoing.restype = c_int

        # lattice_edge_get_incoming
        self._lib.lattice_edge_get_incoming.argtypes = [
            LatticeTxn,
            LatticeNodeId,
            POINTER(LatticeEdgeResult),
        ]
        self._lib.lattice_edge_get_incoming.restype = c_int

        # lattice_edge_get_outgoing_by_type
        self._lib.lattice_edge_get_outgoing_by_type.argtypes = [
            LatticeTxn,
            LatticeNodeId,
            c_char_p,
            c_size_t,
            POINTER(LatticeEdgeResult),
        ]
        self._lib.lattice_edge_get_outgoing_by_type.restype = c_int

        # lattice_edge_get_incoming_by_type
        self._lib.lattice_edge_get_incoming_by_type.argtypes = [
            LatticeTxn,
            LatticeNodeId,
            c_char_p,
            c_size_t,
            POINTER(LatticeEdgeResult),
        ]
        self._lib.lattice_edge_get_incoming_by_type.restype = c_int

        # lattice_edge_result_count
        self._lib.lattice_edge_result_count.argtypes = [LatticeEdgeResult]
        self._lib.lattice_edge_result_count.restype = c_uint32

        # lattice_edge_result_get_id
        self._lib.lattice_edge_result_get_id.argtypes = [
            LatticeEdgeResult,
            c_uint32,
            POINTER(LatticeEdgeId),
        ]
        self._lib.lattice_edge_result_get_id.restype = c_int

        # lattice_edge_result_get
        self._lib.lattice_edge_result_get.argtypes = [
            LatticeEdgeResult,
            c_uint32,
            POINTER(LatticeNodeId),
            POINTER(LatticeNodeId),
            # A (pointer, length) pair, read by length: not a C string.
            POINTER(c_void_p),
            POINTER(c_uint32),
        ]
        self._lib.lattice_edge_result_get.restype = c_int

        # lattice_edge_result_free
        self._lib.lattice_edge_result_free.argtypes = [LatticeEdgeResult]
        self._lib.lattice_edge_result_free.restype = None

        # lattice_query_prepare
        self._lib.lattice_query_prepare.argtypes = [
            LatticeDatabase,
            c_char_p,
            POINTER(LatticeQuery),
        ]
        self._lib.lattice_query_prepare.restype = c_int

        # lattice_query_bind
        self._lib.lattice_query_bind.argtypes = [
            LatticeQuery,
            c_char_p,
            POINTER(LatticeValue),
        ]
        self._lib.lattice_query_bind.restype = c_int

        # lattice_query_bind_vector
        self._lib.lattice_query_bind_vector.argtypes = [
            LatticeQuery,
            c_char_p,
            POINTER(ctypes.c_float),
            c_uint32,
        ]
        self._lib.lattice_query_bind_vector.restype = c_int

        # lattice_query_execute
        self._lib.lattice_query_execute.argtypes = [
            LatticeQuery,
            LatticeTxn,
            POINTER(LatticeResult),
        ]
        self._lib.lattice_query_execute.restype = c_int

        # lattice_query_last_error_*
        self._lib.lattice_query_last_error_stage.argtypes = [LatticeQuery]
        self._lib.lattice_query_last_error_stage.restype = c_int

        self._lib.lattice_query_last_error_message.argtypes = [LatticeQuery]
        self._lib.lattice_query_last_error_message.restype = c_char_p

        self._lib.lattice_query_last_error_code.argtypes = [LatticeQuery]
        self._lib.lattice_query_last_error_code.restype = c_char_p

        self._lib.lattice_query_writes.argtypes = [LatticeQuery]
        self._lib.lattice_query_writes.restype = c_bool

        self._lib.lattice_query_last_error_has_location.argtypes = [LatticeQuery]
        self._lib.lattice_query_last_error_has_location.restype = c_bool

        self._lib.lattice_query_last_error_line.argtypes = [LatticeQuery]
        self._lib.lattice_query_last_error_line.restype = c_uint32

        self._lib.lattice_query_last_error_column.argtypes = [LatticeQuery]
        self._lib.lattice_query_last_error_column.restype = c_uint32

        self._lib.lattice_query_last_error_length.argtypes = [LatticeQuery]
        self._lib.lattice_query_last_error_length.restype = c_uint32

        # lattice_query_free
        self._lib.lattice_query_free.argtypes = [LatticeQuery]
        self._lib.lattice_query_free.restype = None

        # lattice_query_cache_clear
        self._lib.lattice_query_cache_clear.argtypes = [LatticeDatabase]
        self._lib.lattice_query_cache_clear.restype = c_int

        # lattice_query_cache_stats
        self._lib.lattice_query_cache_stats.argtypes = [
            LatticeDatabase,
            POINTER(c_uint32),
            POINTER(c_uint64),
            POINTER(c_uint64),
        ]
        self._lib.lattice_query_cache_stats.restype = c_int

        # lattice_result_next
        self._lib.lattice_result_next.argtypes = [LatticeResult]
        self._lib.lattice_result_next.restype = c_bool

        # lattice_result_column_count
        self._lib.lattice_result_column_count.argtypes = [LatticeResult]
        self._lib.lattice_result_column_count.restype = c_uint32

        # lattice_result_column_name
        self._lib.lattice_result_column_name.argtypes = [LatticeResult, c_uint32]
        self._lib.lattice_result_column_name.restype = c_char_p

        # lattice_result_get
        self._lib.lattice_result_get.argtypes = [
            LatticeResult,
            c_uint32,
            POINTER(LatticeValue),
        ]
        self._lib.lattice_result_get.restype = c_int

        # lattice_result_free
        self._lib.lattice_result_free.argtypes = [LatticeResult]
        self._lib.lattice_result_free.restype = None

        if self._has_packed_query:
            self._lib.lattice_query_execute_packed.argtypes = [
                LatticeQuery,
                LatticeTxn,
                POINTER(LatticePackedResult),
            ]
            self._lib.lattice_query_execute_packed.restype = c_int

            self._lib.lattice_database_query_packed.argtypes = [
                LatticeDatabase,
                c_char_p,
                c_size_t,
                POINTER(LatticeQueryParam),
                c_size_t,
                POINTER(LatticePackedResult),
            ]
            self._lib.lattice_database_query_packed.restype = c_int

            self._lib.lattice_packed_result_data.argtypes = [
                LatticePackedResult,
                POINTER(c_void_p),
                POINTER(c_size_t),
            ]
            self._lib.lattice_packed_result_data.restype = c_int

            self._lib.lattice_packed_result_error_stage.argtypes = [LatticePackedResult]
            self._lib.lattice_packed_result_error_stage.restype = c_int

            self._lib.lattice_packed_result_error_message.argtypes = [LatticePackedResult]
            self._lib.lattice_packed_result_error_message.restype = c_char_p

            self._lib.lattice_packed_result_error_code.argtypes = [LatticePackedResult]
            self._lib.lattice_packed_result_error_code.restype = c_char_p

            self._lib.lattice_packed_result_error_has_location.argtypes = [
                LatticePackedResult,
                POINTER(c_uint32),
                POINTER(c_uint32),
                POINTER(c_uint32),
            ]
            self._lib.lattice_packed_result_error_has_location.restype = c_bool

            self._lib.lattice_packed_result_free.argtypes = [LatticePackedResult]
            self._lib.lattice_packed_result_free.restype = None

        # lattice_version
        self._lib.lattice_version.argtypes = []
        self._lib.lattice_version.restype = c_char_p

        # lattice_error_message
        self._lib.lattice_error_message.argtypes = [c_int]
        self._lib.lattice_error_message.restype = c_char_p

        # lattice_hash_embed
        self._lib.lattice_hash_embed.argtypes = [
            c_char_p,
            c_size_t,
            c_uint16,
            POINTER(POINTER(ctypes.c_float)),
            POINTER(c_uint32),
        ]
        self._lib.lattice_hash_embed.restype = c_int

        # lattice_hash_embed_free
        self._lib.lattice_hash_embed_free.argtypes = [
            POINTER(ctypes.c_float),
            c_uint32,
        ]
        self._lib.lattice_hash_embed_free.restype = None

        # lattice_embedding_client_create
        self._lib.lattice_embedding_client_create.argtypes = [
            POINTER(EmbeddingConfig),
            POINTER(LatticeEmbeddingClient),
        ]
        self._lib.lattice_embedding_client_create.restype = c_int

        # lattice_embedding_client_embed
        self._lib.lattice_embedding_client_embed.argtypes = [
            LatticeEmbeddingClient,
            c_char_p,
            c_size_t,
            POINTER(POINTER(ctypes.c_float)),
            POINTER(c_uint32),
        ]
        self._lib.lattice_embedding_client_embed.restype = c_int

        # lattice_embedding_client_free
        self._lib.lattice_embedding_client_free.argtypes = [LatticeEmbeddingClient]
        self._lib.lattice_embedding_client_free.restype = None

        if self._has_context_retrieval:
            self._lib.lattice_graph_ppr.argtypes = [
                LatticeDatabase,
                POINTER(LatticeNodeId),
                POINTER(c_double),
                c_size_t,
                c_double,
                c_double,
                c_uint16,
                c_uint32,
                c_bool,
                POINTER(LatticePprResult),
            ]
            self._lib.lattice_graph_ppr.restype = c_int

            self._lib.lattice_graph_ppr_txn.argtypes = [
                LatticeTxn,
                POINTER(LatticeNodeId),
                POINTER(c_double),
                c_size_t,
                c_double,
                c_double,
                c_uint16,
                c_uint32,
                c_bool,
                POINTER(LatticePprResult),
            ]
            self._lib.lattice_graph_ppr_txn.restype = c_int

            self._lib.lattice_ppr_result_count.argtypes = [LatticePprResult]
            self._lib.lattice_ppr_result_count.restype = c_uint32

            self._lib.lattice_ppr_result_get.argtypes = [
                LatticePprResult,
                c_uint32,
                POINTER(LatticeNodeId),
                POINTER(c_double),
                POINTER(c_uint16),
                POINTER(c_bool),
            ]
            self._lib.lattice_ppr_result_get.restype = c_int

            self._lib.lattice_ppr_result_free.argtypes = [LatticePprResult]
            self._lib.lattice_ppr_result_free.restype = None

            self._lib.lattice_retrieve_context.argtypes = [
                LatticeDatabase,
                POINTER(LatticeContextOptions),
                POINTER(LatticeContextResult),
            ]
            self._lib.lattice_retrieve_context.restype = c_int

            self._lib.lattice_retrieve_context_txn.argtypes = [
                LatticeTxn,
                POINTER(LatticeContextOptions),
                POINTER(LatticeContextResult),
            ]
            self._lib.lattice_retrieve_context_txn.restype = c_int

            self._lib.lattice_context_result_json.argtypes = [
                LatticeContextResult,
                POINTER(c_void_p),
                POINTER(c_size_t),
            ]
            self._lib.lattice_context_result_json.restype = c_int

            self._lib.lattice_context_result_free.argtypes = [LatticeContextResult]
            self._lib.lattice_context_result_free.restype = None

        if self._has_context_retrieval_v2:
            self._lib.lattice_retrieve_context_v2.argtypes = [
                LatticeDatabase,
                POINTER(LatticeContextOptionsV2),
                POINTER(LatticeContextResult),
            ]
            self._lib.lattice_retrieve_context_v2.restype = c_int

            self._lib.lattice_retrieve_context_txn_v2.argtypes = [
                LatticeTxn,
                POINTER(LatticeContextOptionsV2),
                POINTER(LatticeContextResult),
            ]
            self._lib.lattice_retrieve_context_txn_v2.restype = c_int

        if self._has_context_retrieval_v3:
            self._lib.lattice_retrieve_context_v3.argtypes = [
                LatticeDatabase,
                POINTER(LatticeContextOptionsV3),
                POINTER(LatticeContextResult),
            ]
            self._lib.lattice_retrieve_context_v3.restype = c_int

            self._lib.lattice_retrieve_context_txn_v3.argtypes = [
                LatticeTxn,
                POINTER(LatticeContextOptionsV3),
                POINTER(LatticeContextResult),
            ]
            self._lib.lattice_retrieve_context_txn_v3.restype = c_int

        if self._has_context_retrieval_v4:
            self._lib.lattice_retrieve_context_v4.argtypes = [
                LatticeDatabase,
                POINTER(LatticeContextOptionsV4),
                POINTER(LatticeContextResult),
            ]
            self._lib.lattice_retrieve_context_v4.restype = c_int

            self._lib.lattice_retrieve_context_txn_v4.argtypes = [
                LatticeTxn,
                POINTER(LatticeContextOptionsV4),
                POINTER(LatticeContextResult),
            ]
            self._lib.lattice_retrieve_context_txn_v4.restype = c_int

        if self._has_resolve_entity:
            self._lib.lattice_resolve_entity.argtypes = [
                LatticeTxn,
                POINTER(LatticeResolveEntityOptions),
                POINTER(LatticeResolveEntityResult),
            ]
            self._lib.lattice_resolve_entity.restype = c_int

        if self._has_cli_run:
            self._lib.lattice_cli_run.argtypes = [c_int, POINTER(c_char_p)]
            self._lib.lattice_cli_run.restype = c_int

        if self._has_local_embed:
            self._lib.lattice_local_embed.argtypes = [
                c_char_p,
                c_size_t,
                c_char_p,
                POINTER(POINTER(ctypes.c_float)),
                POINTER(c_uint32),
            ]
            self._lib.lattice_local_embed.restype = c_int

            self._lib.lattice_local_embed_batch.argtypes = [
                POINTER(c_char_p),
                POINTER(c_size_t),
                c_size_t,
                c_char_p,
                POINTER(POINTER(ctypes.c_float)),
                POINTER(c_uint32),
            ]
            self._lib.lattice_local_embed_batch.restype = c_int

            self._lib.lattice_local_embed_info.argtypes = [
                c_char_p,
                c_bool,
                POINTER(c_uint32),
                POINTER(c_void_p),
                POINTER(c_void_p),
            ]
            self._lib.lattice_local_embed_info.restype = c_int

        if self._has_local_rerank:
            self._lib.lattice_local_rerank.argtypes = [
                c_char_p,
                c_size_t,
                POINTER(c_char_p),
                POINTER(c_size_t),
                c_size_t,
                c_char_p,
                POINTER(ctypes.c_float),
            ]
            self._lib.lattice_local_rerank.restype = c_int

        if self._has_index_directory:
            self._lib.lattice_index_directory.argtypes = [
                LatticeDatabase,
                c_char_p,
                POINTER(LatticeIndexOptions),
                POINTER(LatticeIndexStats),
            ]
            self._lib.lattice_index_directory.restype = c_int

        if self._has_hierarchy:
            self._lib.lattice_refresh_hierarchy.argtypes = [
                LatticeDatabase,
                POINTER(LatticeHierarchyOptions),
                POINTER(LatticeHierarchyStats),
            ]
            self._lib.lattice_refresh_hierarchy.restype = c_int

            self._lib.lattice_set_community_summary.argtypes = [
                LatticeDatabase,
                LatticeNodeId,
                c_char_p,
                c_size_t,
            ]
            self._lib.lattice_set_community_summary.restype = c_int

            self._lib.lattice_set_community_summary_txn.argtypes = [
                LatticeTxn,
                LatticeNodeId,
                c_char_p,
                c_size_t,
            ]
            self._lib.lattice_set_community_summary_txn.restype = c_int

        if self._has_snapshot_delta:
            self._lib.lattice_free_bytes.argtypes = [POINTER(c_ubyte), c_size_t]
            self._lib.lattice_free_bytes.restype = None

            self._lib.lattice_database_snapshot_manifest.argtypes = [
                LatticeDatabase,
                POINTER(POINTER(c_ubyte)),
                POINTER(c_size_t),
            ]
            self._lib.lattice_database_snapshot_manifest.restype = c_int

            self._lib.lattice_database_snapshot_diff.argtypes = [
                LatticeDatabase,
                POINTER(c_ubyte),
                c_size_t,
                POINTER(POINTER(c_ubyte)),
                POINTER(c_size_t),
            ]
            self._lib.lattice_database_snapshot_diff.restype = c_int

            self._lib.lattice_snapshot_manifest_bytes.argtypes = [
                POINTER(c_ubyte),
                c_size_t,
                POINTER(POINTER(c_ubyte)),
                POINTER(c_size_t),
            ]
            self._lib.lattice_snapshot_manifest_bytes.restype = c_int

            self._lib.lattice_snapshot_diff_bytes.argtypes = [
                POINTER(c_ubyte),
                c_size_t,
                POINTER(c_ubyte),
                c_size_t,
                POINTER(POINTER(c_ubyte)),
                POINTER(c_size_t),
            ]
            self._lib.lattice_snapshot_diff_bytes.restype = c_int

            self._lib.lattice_snapshot_apply_bytes.argtypes = [
                POINTER(c_ubyte),
                c_size_t,
                POINTER(c_ubyte),
                c_size_t,
                POINTER(POINTER(c_ubyte)),
                POINTER(c_size_t),
            ]
            self._lib.lattice_snapshot_apply_bytes.restype = c_int

            self._lib.lattice_snapshot_inspect_delta.argtypes = [
                POINTER(c_ubyte),
                c_size_t,
                POINTER(LatticeSnapshotDeltaInfo),
            ]
            self._lib.lattice_snapshot_inspect_delta.restype = c_int

        self._has_blobs = hasattr(self._lib, "lattice_blob_put")
        if self._has_blobs:
            self._lib.lattice_blob_put.argtypes = [
                c_void_p,
                POINTER(c_ubyte),
                c_size_t,
                c_bool,
                POINTER(LatticeSpan),
            ]
            self._lib.lattice_blob_put.restype = c_int

            self._lib.lattice_span_read.argtypes = [
                c_void_p,
                c_void_p,
                LatticeSpan,
                c_uint32,
                c_uint32,
                POINTER(c_ubyte),
                POINTER(c_size_t),
                POINTER(c_bool),
            ]
            self._lib.lattice_span_read.restype = c_int

            self._lib.lattice_blobs_gc.argtypes = [
                c_void_p,
                POINTER(c_uint64),
                POINTER(c_uint64),
            ]
            self._lib.lattice_blobs_gc.restype = c_int


# Global library instance (lazy loaded)
_lib: Optional[LatticeLib] = None


def get_lib() -> LatticeLib:
    """Get the global library instance."""
    global _lib
    if _lib is None:
        _lib = LatticeLib()
    return _lib


def library_available() -> bool:
    """Check if the native library is available."""
    return _find_library() is not None


def check_error(code: int) -> None:
    """Check error code and raise appropriate exception if not OK.

    Args:
        code: The error code returned by a C API function.

    Raises:
        LatticeError: If the code indicates an error.
    """
    if code == LATTICE_OK:
        return

    # Try to get error message from library
    try:
        lib = get_lib()
        msg_ptr = lib._lib.lattice_error_message(code)
        if msg_ptr:
            message = msg_ptr.decode("utf-8")
        else:
            message = f"Unknown error (code {code})"
    except Exception:
        message = f"Error code {code}"

    # Get the appropriate exception class
    exc_class = _ERROR_MAP.get(code, LatticeError)
    raise exc_class(message, code)


NO_VECTOR_INDEX_MESSAGE = (
    "the database was created without a vector index; open it with "
    "enable_vectors=True and vector_dimensions=<n> to add one"
)


def check_vector_error(code: int, action: str) -> None:
    """Check the code of a call that needs the vector index.

    Such a call returns LATTICE_ERROR_UNSUPPORTED on a database created
    without one (LATTICE_ERROR_IO before 0.18.1), and the library's text for
    that code does not say so.

    Args:
        code: The error code returned by the C API function.
        action: What the call does, for the message ("set a vector").

    Raises:
        LatticeUnsupportedError: If the database has no vector index.
        LatticeError: For any other error.
    """
    if code == LATTICE_ERROR_UNSUPPORTED:
        raise LatticeUnsupportedError(f"cannot {action}: {NO_VECTOR_INDEX_MESSAGE}", code)
    check_error(code)


def check_query_error(code: int, query_ptr: Any) -> None:
    """Check query error code and raise query diagnostics when available.

    Args:
        code: Error code returned by lattice_query_execute.
        query_ptr: Opaque lattice_query* handle used to fetch diagnostics.

    Raises:
        LatticeQueryError: If query diagnostics are available.
        LatticeError: Fallback for generic errors.
    """
    if code == LATTICE_OK:
        return

    stage = "none"
    diagnostic_code: Optional[str] = None
    location: Optional[Dict[str, int]] = None
    message: Optional[str] = None

    try:
        lib = get_lib()

        stage_value = lib._lib.lattice_query_last_error_stage(query_ptr)
        stage = _QUERY_STAGE_NAMES.get(stage_value, "none")

        msg_ptr = lib._lib.lattice_query_last_error_message(query_ptr)
        if msg_ptr:
            message = msg_ptr.decode("utf-8")

        diag_code_ptr = lib._lib.lattice_query_last_error_code(query_ptr)
        if diag_code_ptr:
            diagnostic_code = diag_code_ptr.decode("utf-8")

        if bool(lib._lib.lattice_query_last_error_has_location(query_ptr)):
            location = {
                "line": int(lib._lib.lattice_query_last_error_line(query_ptr)),
                "column": int(lib._lib.lattice_query_last_error_column(query_ptr)),
                "length": int(lib._lib.lattice_query_last_error_length(query_ptr)),
            }
    except Exception:
        # If diagnostics lookup fails, we still surface a normal lattice error below.
        pass

    if message is None:
        try:
            lib = get_lib()
            msg_ptr = lib._lib.lattice_error_message(code)
            if msg_ptr:
                message = msg_ptr.decode("utf-8")
        except Exception:
            message = None

    if message is None:
        message = f"Error code {code}"

    if stage != "none" or diagnostic_code is not None or location is not None:
        raise LatticeQueryError(
            message,
            code,
            stage=stage,
            diagnostic_code=diagnostic_code,
            location=location,
        )

    check_error(code)


_PACKED_HEADER = struct.Struct("<IIII").unpack_from
_PACKED_U32 = struct.Struct("<I").unpack_from
_PACKED_I64 = struct.Struct("<q").unpack_from
_PACKED_F64 = struct.Struct("<d").unpack_from
_PACKED_SPAN = struct.Struct("<QII").unpack_from


def check_packed_result_error(code: int, packed_ptr: Any) -> None:
    """Check error code from lattice_database_query_packed and surface diagnostics."""
    if code == LATTICE_OK:
        return

    stage = "none"
    diagnostic_code: Optional[str] = None
    location: Optional[Dict[str, int]] = None
    message: Optional[str] = None

    if packed_ptr and getattr(packed_ptr, "value", packed_ptr):
        try:
            lib = get_lib()
            stage_value = lib._lib.lattice_packed_result_error_stage(packed_ptr)
            stage = _QUERY_STAGE_NAMES.get(stage_value, "none")

            msg_ptr = lib._lib.lattice_packed_result_error_message(packed_ptr)
            if msg_ptr:
                message = msg_ptr.decode("utf-8")

            diag_ptr = lib._lib.lattice_packed_result_error_code(packed_ptr)
            if diag_ptr:
                diagnostic_code = diag_ptr.decode("utf-8")

            line = c_uint32()
            col = c_uint32()
            span = c_uint32()
            if bool(
                lib._lib.lattice_packed_result_error_has_location(
                    packed_ptr, ctypes.byref(line), ctypes.byref(col), ctypes.byref(span)
                )
            ):
                location = {
                    "line": int(line.value),
                    "column": int(col.value),
                    "length": int(span.value),
                }
        except Exception:
            pass

    if message is None:
        try:
            msg_ptr = get_lib()._lib.lattice_error_message(code)
            if msg_ptr:
                message = msg_ptr.decode("utf-8")
        except Exception:
            message = None
    if message is None:
        message = f"Error code {code}"

    if stage != "none" or diagnostic_code is not None or location is not None:
        raise LatticeQueryError(
            message,
            code,
            stage=stage,
            diagnostic_code=diagnostic_code,
            location=location,
        )
    check_error(code)


def _decode_packed_cell(raw: bytes, offset: int) -> Tuple[Any, int]:
    tag = raw[offset]
    offset += 1
    if tag == LATTICE_VALUE_NULL:
        return None, offset
    if tag == LATTICE_VALUE_BOOL:
        return raw[offset] != 0, offset + 1
    if tag == LATTICE_VALUE_INT:
        (ival,) = _PACKED_I64(raw, offset)
        return ival, offset + 8
    if tag == LATTICE_VALUE_FLOAT:
        (fval,) = _PACKED_F64(raw, offset)
        return fval, offset + 8
    if tag == LATTICE_VALUE_STRING:
        (slen,) = _PACKED_U32(raw, offset)
        offset += 4
        return raw[offset : offset + slen].decode("utf-8"), offset + slen
    if tag == LATTICE_VALUE_BYTES:
        (blen,) = _PACKED_U32(raw, offset)
        offset += 4
        return raw[offset : offset + blen], offset + blen
    if tag == LATTICE_VALUE_VECTOR:
        import numpy as np

        (dims,) = _PACKED_U32(raw, offset)
        offset += 4
        byte_len = dims * 4
        arr = np.frombuffer(raw, dtype="<f4", count=dims, offset=offset).copy()
        return arr, offset + byte_len
    if tag == LATTICE_VALUE_LIST:
        (count,) = _PACKED_U32(raw, offset)
        offset += 4
        items: List[Any] = []
        for _ in range(count):
            item, offset = _decode_packed_cell(raw, offset)
            items.append(item)
        return items, offset
    if tag == LATTICE_VALUE_MAP:
        (count,) = _PACKED_U32(raw, offset)
        offset += 4
        mapping: Dict[str, Any] = {}
        for _ in range(count):
            (klen,) = _PACKED_U32(raw, offset)
            offset += 4
            key = raw[offset : offset + klen].decode("utf-8")
            offset += klen
            val, offset = _decode_packed_cell(raw, offset)
            mapping[key] = val
        return mapping, offset
    if tag == LATTICE_VALUE_SPAN:
        bid, off, length = _PACKED_SPAN(raw, offset)
        return Span(int(bid), int(off), int(length)), offset + 16
    raise LatticeUnsupportedError(
        f"Unsupported packed value type: {tag}",
        LATTICE_ERROR_UNSUPPORTED,
    )


def decode_packed_bytes(raw: bytes) -> Tuple[List[str], List[Dict[str, Any]]]:
    """Decode an LPR1 binary buffer into (columns, rows)."""
    if len(raw) < 16:
        raise LatticeError("Truncated packed query result", LATTICE_ERROR_CORRUPTION)
    magic, version, col_count, row_count = _PACKED_HEADER(raw, 0)
    if magic != LATTICE_PACKED_RESULT_MAGIC or version != LATTICE_PACKED_RESULT_VERSION:
        raise LatticeError("Invalid packed query result header", LATTICE_ERROR_CORRUPTION)

    offset = 16
    columns: List[str] = []
    for _ in range(col_count):
        (name_len,) = _PACKED_U32(raw, offset)
        offset += 4
        columns.append(raw[offset : offset + name_len].decode("utf-8"))
        offset += name_len

    rows: List[Dict[str, Any]] = []
    for _ in range(row_count):
        row: Dict[str, Any] = {}
        for col_name in columns:
            val, offset = _decode_packed_cell(raw, offset)
            row[col_name] = val
        rows.append(row)
    return columns, rows


def decode_packed_result(packed_ptr: Any, lib: LatticeLib) -> Tuple[List[str], List[Dict[str, Any]]]:
    """Borrow and decode an LPR1 buffer from a lattice_packed_result* handle."""
    data_ptr = c_void_p()
    data_len = c_size_t()
    code = lib._lib.lattice_packed_result_data(
        packed_ptr, ctypes.byref(data_ptr), ctypes.byref(data_len)
    )
    check_error(code)
    if not data_ptr.value or data_len.value == 0:
        raise LatticeError("Empty packed query result buffer", LATTICE_ERROR_CORRUPTION)
    raw = ctypes.string_at(data_ptr.value, data_len.value)
    return decode_packed_bytes(raw)


def value_to_python(c_value: LatticeValue) -> Any:
    """Convert a LatticeValue to a Python value.

    Args:
        c_value: The C value structure.

    Returns:
        The corresponding Python value.
    """
    value_type = c_value.type

    if value_type == LATTICE_VALUE_NULL:
        return None
    elif value_type == LATTICE_VALUE_BOOL:
        return c_value.data.bool_val
    elif value_type == LATTICE_VALUE_INT:
        return c_value.data.int_val
    elif value_type == LATTICE_VALUE_FLOAT:
        return c_value.data.float_val
    elif value_type == LATTICE_VALUE_STRING:
        string_val = c_value.data.string_val
        if string_val.ptr and string_val.len > 0:
            return ctypes.string_at(string_val.ptr, string_val.len).decode("utf-8")
        return ""
    elif value_type == LATTICE_VALUE_BYTES:
        bytes_val = c_value.data.bytes_val
        if bytes_val.ptr and bytes_val.len > 0:
            return ctypes.string_at(bytes_val.ptr, bytes_val.len)
        return b""
    elif value_type == LATTICE_VALUE_VECTOR:
        import numpy as np
        vector_val = c_value.data.vector_val
        if vector_val.ptr and vector_val.dimensions > 0:
            # Create numpy array from C float pointer
            return np.ctypeslib.as_array(vector_val.ptr, shape=(vector_val.dimensions,)).copy()
        return np.array([], dtype=np.float32)
    elif value_type == LATTICE_VALUE_LIST:
        list_ptr = c_value.data.list_val
        if not list_ptr:
            raise LatticeInvalidArgError("Invalid native LIST value", LATTICE_ERROR_INVALID_ARG)
        list_val = list_ptr.contents
        return [value_to_python(list_val.items[i]) for i in range(list_val.len)]
    elif value_type == LATTICE_VALUE_MAP:
        map_ptr = c_value.data.map_val
        if not map_ptr:
            raise LatticeInvalidArgError("Invalid native MAP value", LATTICE_ERROR_INVALID_ARG)
        map_val = map_ptr.contents
        result: Dict[str, Any] = {}
        for i in range(map_val.len):
            entry = map_val.entries[i]
            key = ctypes.string_at(entry.key, entry.key_len).decode("utf-8") if entry.key_len > 0 else ""
            result[key] = value_to_python(entry.value)
        return result
    elif value_type == LATTICE_VALUE_SPAN:
        sp = c_value.data.span_val
        return Span(int(sp.blob_id), int(sp.offset), int(sp.length))
    else:
        raise LatticeUnsupportedError(
            f"Unsupported native value type: {value_type}",
            LATTICE_ERROR_UNSUPPORTED,
        )


def _is_numpy_array(value: Any) -> bool:
    """Check if a value is a numpy array without importing numpy."""
    return type(value).__module__ == "numpy" and type(value).__name__ == "ndarray"


def python_to_value(py_val: Any, c_value: LatticeValue) -> list[Any]:
    """Fill a LatticeValue from a Python value.

    Args:
        py_val: The Python value to convert.
        c_value: The C value structure to fill.

    Returns:
        References that need to be kept alive during the C call.
    """
    refs: list[Any] = []
    _python_to_value(py_val, c_value, refs)
    return refs


def _python_to_value(py_val: Any, c_value: LatticeValue, refs: list[Any]) -> None:
    if py_val is None:
        c_value.type = LATTICE_VALUE_NULL
    elif isinstance(py_val, bool):
        c_value.type = LATTICE_VALUE_BOOL
        c_value.data.bool_val = py_val
    elif isinstance(py_val, int):
        # ctypes stores an out-of-range int modulo 2**64 without complaint.
        if not -(2**63) <= py_val < 2**63:
            raise OverflowError(f"integer {py_val} does not fit in a signed 64-bit value")
        c_value.type = LATTICE_VALUE_INT
        c_value.data.int_val = py_val
    elif isinstance(py_val, float):
        c_value.type = LATTICE_VALUE_FLOAT
        c_value.data.float_val = py_val
    elif isinstance(py_val, str):
        c_value.type = LATTICE_VALUE_STRING
        encoded = py_val.encode("utf-8")
        if encoded:
            string_buf = (c_char * len(encoded)).from_buffer_copy(encoded)
            refs.append(string_buf)
            c_value.data.string_val.ptr = ctypes.cast(string_buf, POINTER(c_char))
            c_value.data.string_val.len = len(encoded)
        else:
            c_value.data.string_val.ptr = POINTER(c_char)()
            c_value.data.string_val.len = 0
    elif isinstance(py_val, bytes):
        c_value.type = LATTICE_VALUE_BYTES
        if py_val:
            bytes_buf = (ctypes.c_uint8 * len(py_val)).from_buffer_copy(py_val)
            refs.append(bytes_buf)
            c_value.data.bytes_val.ptr = ctypes.cast(bytes_buf, POINTER(ctypes.c_uint8))
            c_value.data.bytes_val.len = len(py_val)
        else:
            c_value.data.bytes_val.ptr = POINTER(ctypes.c_uint8)()
            c_value.data.bytes_val.len = 0
    elif _is_numpy_array(py_val):
        import numpy as np
        vec = np.ascontiguousarray(py_val, dtype=np.float32)
        refs.append(vec)
        c_value.type = LATTICE_VALUE_VECTOR
        c_value.data.vector_val.ptr = vec.ctypes.data_as(POINTER(ctypes.c_float))
        c_value.data.vector_val.dimensions = len(vec)
    elif isinstance(py_val, list):
        c_value.type = LATTICE_VALUE_LIST
        list_struct = LatticeList()
        refs.append(list_struct)
        if py_val:
            items = (LatticeValue * len(py_val))()
            refs.append(items)
            for i, item in enumerate(py_val):
                _python_to_value(item, items[i], refs)
            list_struct.items = ctypes.cast(items, POINTER(LatticeValue))
            list_struct.len = len(py_val)
        else:
            list_struct.items = POINTER(LatticeValue)()
            list_struct.len = 0
        c_value.data.list_val = ctypes.pointer(list_struct)
    elif isinstance(py_val, dict):
        c_value.type = LATTICE_VALUE_MAP
        map_struct = LatticeMap()
        refs.append(map_struct)
        if py_val:
            entries = (LatticeMapEntry * len(py_val))()
            refs.append(entries)
            for i, (key, value) in enumerate(py_val.items()):
                if not isinstance(key, str):
                    raise TypeError("MAP keys must be strings")
                encoded_key = key.encode("utf-8")
                if encoded_key:
                    key_buf = (c_char * len(encoded_key)).from_buffer_copy(encoded_key)
                    refs.append(key_buf)
                    entries[i].key = ctypes.cast(key_buf, POINTER(c_char))
                    entries[i].key_len = len(encoded_key)
                else:
                    entries[i].key = POINTER(c_char)()
                    entries[i].key_len = 0
                _python_to_value(value, entries[i].value, refs)
            map_struct.entries = ctypes.cast(entries, POINTER(LatticeMapEntry))
            map_struct.len = len(py_val)
        else:
            map_struct.entries = POINTER(LatticeMapEntry)()
            map_struct.len = 0
        c_value.data.map_val = ctypes.pointer(map_struct)
    elif isinstance(py_val, Span):
        c_value.type = LATTICE_VALUE_SPAN
        c_value.data.span_val = LatticeSpan(
            blob_id=int(py_val.blob_id),
            offset=int(py_val.offset),
            length=int(py_val.length),
        )
    else:
        raise TypeError(f"Unsupported value type: {type(py_val).__name__}")
