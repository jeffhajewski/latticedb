"""
Database class for Lattice Python bindings.
"""

import ctypes
import json
import math
import warnings
from ctypes import POINTER, byref, c_bool, c_char_p, c_size_t, c_ubyte, c_uint64, c_void_p
from pathlib import Path
from typing import TYPE_CHECKING, Any, Callable, Dict, List, Mapping, Optional, Sequence, Tuple, Union

if TYPE_CHECKING:
    import numpy as np
    from numpy.typing import NDArray

    from latticedb.auto_embed import AutoEmbedder, EmbedCallable
    from latticedb.embedding import EmbeddingClient, LocalEmbedder

from latticedb._bindings import (
    LATTICE_TXN_READ_ONLY,
    LATTICE_TXN_READ_WRITE,
    LATTICE_VALUE_NULL,
    LatticeNodeId,
    LatticeValue,
    OpenOptions,
    OpenOptionsV2,
    OpenOptionsV3,
    OpenOptionsV4,
    OpenOptionsV5,
    OpenOptionsV6,
    LATTICE_CHANGEFEED_RETENTION_AGE,
    LATTICE_CHANGEFEED_RETENTION_ALL,
    LATTICE_CHANGEFEED_RETENTION_LAST,
    LATTICE_CHANGEFEED_RETENTION_OFF,
    LATTICE_FULL_FSYNC_OFF,
    LATTICE_FULL_FSYNC_ON,
    LATTICE_SYNC_MODE_FULL,
    LATTICE_SYNC_MODE_NORMAL,
    LATTICE_VECTOR_METRIC_COSINE,
    LATTICE_VECTOR_METRIC_DOT_PRODUCT,
    LATTICE_VECTOR_METRIC_EUCLIDEAN,
    LATTICE_VECTOR_QUANTIZATION_BQ1,
    LATTICE_VECTOR_QUANTIZATION_F32,
    LATTICE_VECTOR_QUANTIZATION_SQ4,
    LATTICE_VECTOR_QUANTIZATION_SQ8,
    LATTICE_CHECKPOINT_FULL,
    LATTICE_CHECKPOINT_PASSIVE,
    LATTICE_CHECKPOINT_TRUNCATE,
    LatticeBackupStats,
    LatticeCheckpointStats,
    LatticeHierarchyOptions,
    LatticeHierarchyStats,
    LatticeIndexOptions,
    LatticeIndexStats,
    LatticeMergeStats,
    LatticeNodeVectorIndexOptions,
    LatticeSnapshotDeltaInfo,
    LatticeSpan,
    LATTICE_OK,
    LATTICE_ERROR_INVALID_ARG,
    LATTICE_ERROR_IO,
    LATTICE_ERROR_UNSUPPORTED,
    LatticeChangesTrimmedError,
    LatticeInvalidArgError,
    LatticeNotFoundError,
    LatticeUnsupportedError,
    check_error,
    check_query_error,
    check_vector_error,
    decode_packed_result,
    get_lib,
    python_to_value,
    value_to_python,
)
from latticedb._context import exec_personalized_pagerank, exec_retrieve_context
from latticedb.transaction import Transaction
from latticedb.types import (
    BackupStats,
    BlobsGcStats,
    ChangefeedStatus,
    SearchHit,
    CheckpointStats,
    ContextResult,
    FtsSearchResult,
    HierarchyStats,
    IndexStats,
    MergeStats,
    PprNode,
    PropertyValue,
    QueryResult,
    SnapshotDeltaInfo,
    Span,
    StreamRecord,
    VectorSearchResult,
)


_SYNC_MODES = {"full": LATTICE_SYNC_MODE_FULL, "normal": LATTICE_SYNC_MODE_NORMAL}
_VECTOR_METRICS = {
    "cosine": LATTICE_VECTOR_METRIC_COSINE,
    "euclidean": LATTICE_VECTOR_METRIC_EUCLIDEAN,
    "dot_product": LATTICE_VECTOR_METRIC_DOT_PRODUCT,
}
_VECTOR_QUANTIZATIONS = {
    "sq8": LATTICE_VECTOR_QUANTIZATION_SQ8,
    "sq4": LATTICE_VECTOR_QUANTIZATION_SQ4,
    "bq1": LATTICE_VECTOR_QUANTIZATION_BQ1,
    "f32": LATTICE_VECTOR_QUANTIZATION_F32,
}
_CHECKPOINT_MODES = {
    "passive": LATTICE_CHECKPOINT_PASSIVE,
    "full": LATTICE_CHECKPOINT_FULL,
    "truncate": LATTICE_CHECKPOINT_TRUNCATE,
}
_MAX_U64 = 2**64 - 1


def _sync_mode_code(sync_mode: Optional[str]) -> int:
    if sync_mode is None:
        return 0
    try:
        return _SYNC_MODES[sync_mode]
    except KeyError:
        raise ValueError(
            f"sync_mode must be 'full' or 'normal', not {sync_mode!r}"
        ) from None


# Duration suffixes of an "age:" policy, longest-named first so "ms" is not
# read as "s".
_DURATION_UNITS = (("ms", 1), ("s", 1000), ("m", 60_000), ("h", 3_600_000), ("d", 86_400_000))
_U64_MAX = (1 << 64) - 1


def _changefeed_retention_code(policy: Optional[str]) -> Tuple[int, int]:
    """Turn a policy such as ``"last:1000"`` into the C API's mode and value."""
    if policy is None:
        return (0, 0)
    if not isinstance(policy, str):
        raise TypeError(f"changefeed_retention must be a string, not {type(policy).__name__}")
    lowered = policy.lower()
    if lowered == "all":
        return (LATTICE_CHANGEFEED_RETENTION_ALL, 0)
    if lowered == "off":
        return (LATTICE_CHANGEFEED_RETENTION_OFF, 0)
    if policy.startswith("last:"):
        digits = policy[5:]
        if digits.isdigit() and 0 < int(digits) <= _U64_MAX:
            return (LATTICE_CHANGEFEED_RETENTION_LAST, int(digits))
    elif policy.startswith("age:"):
        text = policy[4:]
        for suffix, ms in _DURATION_UNITS:
            number = text[: -len(suffix)]
            if text.endswith(suffix) and number.isdigit():
                value = int(number) * ms
                if 0 < value <= _U64_MAX:
                    return (LATTICE_CHANGEFEED_RETENTION_AGE, value)
                break
    raise ValueError(
        "changefeed_retention must be 'all', 'off', 'last:<events>' or "
        f"'age:<duration>' (such as 'age:7d', 'age:12h', 'age:500ms'), not {policy!r}"
    )


def _changefeed_retention_text(mode: int, value: int) -> str:
    if mode == LATTICE_CHANGEFEED_RETENTION_OFF:
        return "off"
    if mode == LATTICE_CHANGEFEED_RETENTION_LAST:
        return f"last:{value}"
    if mode == LATTICE_CHANGEFEED_RETENTION_AGE:
        for suffix, ms in reversed(_DURATION_UNITS[1:]):
            if value % ms == 0:
                return f"age:{value // ms}{suffix}"
        return f"age:{value}ms"
    return "all"


def _vector_metric_code(vector_metric: Optional[str]) -> int:
    if vector_metric is None:
        return 0
    try:
        return _VECTOR_METRICS[vector_metric]
    except KeyError:
        raise ValueError(
            "vector_metric must be 'cosine', 'euclidean' or 'dot_product', "
            f"not {vector_metric!r}"
        ) from None


def _vector_quantization_code(vector_quantization: Optional[str]) -> int:
    if vector_quantization is None:
        return 0
    if not isinstance(vector_quantization, str):
        raise TypeError(
            f"vector_quantization must be a string, not {type(vector_quantization).__name__}"
        )
    try:
        return _VECTOR_QUANTIZATIONS[vector_quantization.lower()]
    except KeyError:
        raise ValueError(
            "vector_quantization must be 'sq8', 'sq4', 'bq1' or 'f32', "
            f"not {vector_quantization!r}"
        ) from None


def _is_numpy_array(value: Any) -> bool:
    """Check if a value is a numpy array without importing numpy."""
    return type(value).__module__ == "numpy" and type(value).__name__ == "ndarray"


def _as_ubyte_ptr(data: Optional[bytes], name: str) -> Tuple[Any, int, Any]:
    """Borrow a bytes-like buffer as ``POINTER(c_ubyte)`` with a keepalive reference."""
    if data is None:
        return POINTER(c_ubyte)(), 0, None
    if isinstance(data, (bytearray, memoryview)):
        raw = bytes(data)
    elif isinstance(data, bytes):
        raw = data
    else:
        raise TypeError(f"{name} must be bytes, not {type(data).__name__}")
    if len(raw) == 0:
        return POINTER(c_ubyte)(), 0, None
    holder = ctypes.c_char_p(raw)
    return ctypes.cast(holder, POINTER(c_ubyte)), len(raw), (raw, holder)


def _copy_and_free_bytes(lib: Any, out: Any, length: c_size_t) -> bytes:
    """Copy a native ``uint8_t*`` output buffer and release it with ``lattice_free_bytes``."""
    try:
        if not out or length.value == 0:
            return b""
        return ctypes.string_at(out, length.value)
    finally:
        if out:
            lib._lib.lattice_free_bytes(out, length)


class Database:
    """
    Lattice database connection.

    Example:
        with Database("knowledge.lattice", create=True) as db:
            with db.write() as txn:
                node = txn.create_node(labels=["Person"], properties={"name": "Alice"})
                txn.commit()
    """

    def __init__(
        self,
        path: Union[str, Path],
        *,
        create: bool = False,
        read_only: bool = False,
        cache_size_mb: Optional[int] = None,
        enable_wal: bool = True,
        enable_adjacency_cache: bool = False,
        enable_vectors: Optional[bool] = None,
        enable_vector: Optional[bool] = None,
        vector_dimensions: int = 128,
        lock: bool = True,
        sync_mode: Optional[str] = None,
        full_fsync: Optional[bool] = None,
        vector_metric: Optional[str] = None,
        vector_quantization: Optional[str] = None,
        vector_m: Optional[int] = None,
        vector_ef_construction: Optional[int] = None,
        changefeed_retention: Optional[str] = None,
        encryption_key: Optional[str] = None,
    ) -> None:
        """
        Open a Lattice database.

        Args:
            path: Path to the database file.
            create: Create the database if it doesn't exist.
            read_only: Open in read-only mode.
            cache_size_mb: Size of the page cache in megabytes. Unset, the
                ``LATTICE_BUFFER_POOL_MB`` environment variable decides if it is
                set, else 100; a size given here wins over the variable.
            enable_wal: Log every commit, so it survives a crash. Without the
                log, transactions work the same and changes reach the file
                when it is next flushed (at close, for one).
            enable_adjacency_cache: Accepted for compatibility. Queries and the
                other methods here read edges from storage either way, so it
                does not change their speed or results.
            enable_vectors: Create a vector index if the database has none. A
                database that already has one opens with it whatever this says.
            enable_vector: Compatibility alias for ``enable_vectors``.
            vector_dimensions: Dimension of vectors when ``enable_vectors`` is set.
                It must match the index the file records, if it has one, or
                opening raises :class:`LatticeConfigMismatchError`; pass ``0``
                to take the file's dimensions.
            lock: Take a lock on the file so two processes cannot tread on each
                other. A read-write handle takes it exclusively and a read-only
                handle shares it, so opening raises
                :class:`LatticeDatabaseLockedError` rather than waiting. Turn this
                off only where locking does not work, such as some network
                filesystems; it does not make concurrent access safe.
            sync_mode: When a commit waits for the disk. ``"full"`` syncs the
                log on every commit, so a commit that has returned survives a
                power cut. ``"normal"`` hands the commit to the operating
                system and returns: it survives the process being killed, but a
                power cut or OS crash can lose the most recent commits. Unset
                uses the ``LATTICE_SYNC_MODE`` environment variable, else full.
            full_fsync: On macOS, whether syncs ask the drive to flush its cache
                (``F_FULLFSYNC``). No effect elsewhere. Unset uses the
                ``LATTICE_FULL_FSYNC`` environment variable, else off.
            vector_metric: How a new vector index measures distance:
                ``"cosine"`` (``1 - cos``, vectors stored at unit length),
                ``"euclidean"`` (L2 distance) or ``"dot_product"`` (negative
                dot product). Unset means the file's metric, or cosine for a new
                index.
            vector_m: HNSW connections per node for a new index, 2..32. Unset
                means the file's, or 16.
            vector_ef_construction: HNSW candidate list size while building a
                new index, 1..4096. Unset means the file's, or 200.
            changefeed_retention: How much of the changefeed (see
                :meth:`changes`) to keep: ``"all"``, ``"off"``,
                ``"last:<events>"`` or ``"age:<duration>"`` with a duration
                such as ``"500ms"``, ``"90s"``, ``"30m"``, ``"12h"`` or
                ``"7d"``. The file records its policy. Unset keeps the
                file's, which is ``"all"`` unless something set another (for
                a new database, the ``LATTICE_CHANGEFEED_RETENTION``
                environment variable). A value set here replaces the file's
                policy when the database is opened for writing; a read-only
                open never changes it. Retention drops the oldest events at
                checkpoints; :meth:`trim_changefeed` applies it at once.
            encryption_key: Secret or passphrase for XChaCha20-Poly1305
                encrypted-at-rest database vaults. Unset falls back to the
                ``LATTICE_ENCRYPTION_KEY`` environment variable when set, else
                opens unencrypted.

        The vector settings are fixed once the index exists: any that is set
        must match the file, or opening raises
        :class:`LatticeConfigMismatchError`. ``sync_mode``, ``full_fsync``,
        ``vector_metric``, ``vector_m`` and ``vector_ef_construction`` need a
        native library with ``lattice_open_v5``, and ``changefeed_retention``
        one with ``lattice_changefeed_status``; setting one against an older
        library raises :class:`LatticeUnsupportedError`.
        """
        self._path = Path(path)
        self._create = create
        self._read_only = read_only
        self._cache_size_mb = 0 if cache_size_mb is None else cache_size_mb
        self._enable_wal = enable_wal
        self._enable_adjacency_cache = enable_adjacency_cache
        if enable_vector is not None:
            warnings.warn(
                "Database(..., enable_vector=...) is deprecated; use enable_vectors=....",
                DeprecationWarning,
                stacklevel=2,
            )
        self._enable_vectors = (
            enable_vectors if enable_vectors is not None else bool(enable_vector)
        )
        self._vector_dimensions = vector_dimensions
        self._lock = lock
        self._sync_mode = _sync_mode_code(sync_mode)
        if full_fsync is None:
            self._full_fsync = 0
        else:
            self._full_fsync = LATTICE_FULL_FSYNC_ON if full_fsync else LATTICE_FULL_FSYNC_OFF
        self._vector_metric = _vector_metric_code(vector_metric)
        self._vector_quantization = _vector_quantization_code(vector_quantization)
        self._vector_m = vector_m or 0
        self._vector_ef_construction = vector_ef_construction or 0
        self._changefeed_retention = _changefeed_retention_code(changefeed_retention)
        if encryption_key is not None and not isinstance(encryption_key, str):
            raise TypeError(
                f"encryption_key must be a string, not {type(encryption_key).__name__}"
            )
        self._encryption_key: Optional[bytes] = (
            encryption_key.encode("utf-8") if encryption_key is not None else None
        )
        self._handle: Optional[Any] = None
        self._closed = False
        # Set by deserialize when it points the database at a caller's buffer
        # rather than copying it. Holding the reference here is what keeps those
        # bytes alive for as long as the database can read them.
        self._borrowed: Optional[bytes] = None

    def serialize(self) -> bytes:
        """Return the whole database as bytes.

        The result is a database file. Write it anywhere and it opens, or hand it
        to :func:`deserialize`. This is what makes it practical to keep many
        small databases in object storage: upload the bytes with whatever client
        you already use.

        Pending writes are folded in first, so the bytes need no write-ahead log
        beside them. Raises if a transaction is open, because bytes captured
        while writes land underneath them are torn.
        """
        if self._handle is None:
            raise RuntimeError("Database is not open")

        lib = get_lib()
        if not getattr(lib, "_has_serialize", False):
            raise LatticeUnsupportedError(
                "the native library is too old to support serialize"
            )

        out = POINTER(c_ubyte)()
        length = c_size_t(0)
        code = lib._lib.lattice_serialize(self._handle, byref(out), byref(length))
        check_error(code)
        try:
            # One copy; slicing the POINTER would build a list of ints first.
            return ctypes.string_at(out, length.value)
        finally:
            lib._lib.lattice_free_bytes(out, length)

    def __enter__(self) -> "Database":
        """Context manager entry."""
        self.open()
        return self

    def __exit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
        """Context manager exit."""
        self.close()

    def open(self) -> None:
        """Open the database connection."""
        if self._handle is not None:
            return

        lib = get_lib()
        db_ptr = c_void_p()
        if self._changefeed_retention[0] and not getattr(lib, "_has_changefeed_status", False):
            raise LatticeUnsupportedError(
                "the native library is too old to support changefeed_retention",
                LATTICE_ERROR_UNSUPPORTED,
            )
        if self._vector_quantization and not getattr(lib, "_has_lattice_open_v6", False):
            raise LatticeUnsupportedError(
                "the native library is too old to support vector_quantization",
                LATTICE_ERROR_UNSUPPORTED,
            )
        if self._encryption_key is not None:
            if not getattr(lib, "_has_lattice_open_encrypted", False):
                raise LatticeUnsupportedError(
                    "the native library is too old to support encryption_key",
                    LATTICE_ERROR_UNSUPPORTED,
                )
            opts_enc: Any
            if self._vector_quantization:
                opts_enc = OpenOptionsV6(
                    struct_size=ctypes.sizeof(OpenOptionsV6),
                    create=self._create,
                    read_only=self._read_only,
                    cache_size_mb=self._cache_size_mb,
                    page_size=4096,
                    enable_vector=self._enable_vectors,
                    vector_dimensions=self._vector_dimensions,
                    enable_wal=self._enable_wal,
                    enable_adjacency_cache=self._enable_adjacency_cache,
                    lock=self._lock,
                    sync_mode=self._sync_mode,
                    full_fsync=self._full_fsync,
                    vector_metric=self._vector_metric,
                    vector_m=self._vector_m,
                    vector_ef_construction=self._vector_ef_construction,
                    changefeed_retention=self._changefeed_retention[0],
                    changefeed_retention_value=self._changefeed_retention[1],
                    vector_quantization=self._vector_quantization,
                )
            else:
                opts_enc = OpenOptionsV5(
                    struct_size=ctypes.sizeof(OpenOptionsV5),
                    create=self._create,
                    read_only=self._read_only,
                    cache_size_mb=self._cache_size_mb,
                    page_size=4096,
                    enable_vector=self._enable_vectors,
                    vector_dimensions=self._vector_dimensions,
                    enable_wal=self._enable_wal,
                    enable_adjacency_cache=self._enable_adjacency_cache,
                    lock=self._lock,
                    sync_mode=self._sync_mode,
                    full_fsync=self._full_fsync,
                    vector_metric=self._vector_metric,
                    vector_m=self._vector_m,
                    vector_ef_construction=self._vector_ef_construction,
                    changefeed_retention=self._changefeed_retention[0],
                    changefeed_retention_value=self._changefeed_retention[1],
                )
            key_len = len(self._encryption_key)
            key_buf = (c_ubyte * max(1, key_len))()
            if key_len > 0:
                ctypes.memmove(key_buf, self._encryption_key, key_len)
            code = lib._lib.lattice_open_encrypted(
                str(self._path).encode("utf-8"),
                key_buf,
                key_len,
                ctypes.cast(byref(opts_enc), POINTER(OpenOptionsV5)),
                byref(db_ptr),
            )
            check_error(code)
            self._handle = db_ptr
            return
        if getattr(lib, "_has_lattice_open_v5", False):
            opts_open: Any
            if self._vector_quantization:
                opts_open = OpenOptionsV6(
                    struct_size=ctypes.sizeof(OpenOptionsV6),
                    create=self._create,
                    read_only=self._read_only,
                    cache_size_mb=self._cache_size_mb,
                    page_size=4096,
                    enable_vector=self._enable_vectors,
                    vector_dimensions=self._vector_dimensions,
                    enable_wal=self._enable_wal,
                    enable_adjacency_cache=self._enable_adjacency_cache,
                    lock=self._lock,
                    sync_mode=self._sync_mode,
                    full_fsync=self._full_fsync,
                    vector_metric=self._vector_metric,
                    vector_m=self._vector_m,
                    vector_ef_construction=self._vector_ef_construction,
                    changefeed_retention=self._changefeed_retention[0],
                    changefeed_retention_value=self._changefeed_retention[1],
                    vector_quantization=self._vector_quantization,
                )
            else:
                opts_open = OpenOptionsV5(
                    struct_size=ctypes.sizeof(OpenOptionsV5),
                    create=self._create,
                    read_only=self._read_only,
                    cache_size_mb=self._cache_size_mb,
                    page_size=4096,
                    enable_vector=self._enable_vectors,
                    vector_dimensions=self._vector_dimensions,
                    enable_wal=self._enable_wal,
                    enable_adjacency_cache=self._enable_adjacency_cache,
                    lock=self._lock,
                    sync_mode=self._sync_mode,
                    full_fsync=self._full_fsync,
                    vector_metric=self._vector_metric,
                    vector_m=self._vector_m,
                    vector_ef_construction=self._vector_ef_construction,
                    changefeed_retention=self._changefeed_retention[0],
                    changefeed_retention_value=self._changefeed_retention[1],
                )
            code = lib._lib.lattice_open_v5(
                str(self._path).encode("utf-8"),
                ctypes.cast(byref(opts_open), POINTER(OpenOptionsV5)),
                byref(db_ptr),
            )
            check_error(code)
            self._handle = db_ptr
            return

        if (
            self._sync_mode
            or self._full_fsync
            or self._vector_metric
            or self._vector_m
            or self._vector_ef_construction
        ):
            raise LatticeUnsupportedError(
                "lattice_open_v5 is required for sync_mode, full_fsync, vector_metric, "
                "vector_m and vector_ef_construction",
                LATTICE_ERROR_UNSUPPORTED,
            )
        if getattr(lib, "_has_lattice_open_v4", False):
            opts_v4 = OpenOptionsV4(
                struct_size=ctypes.sizeof(OpenOptionsV4),
                create=self._create,
                read_only=self._read_only,
                cache_size_mb=self._cache_size_mb,
                page_size=4096,
                enable_vector=self._enable_vectors,
                vector_dimensions=self._vector_dimensions,
                enable_wal=self._enable_wal,
                enable_adjacency_cache=self._enable_adjacency_cache,
                lock=self._lock,
            )
            code = lib._lib.lattice_open_v4(
                str(self._path).encode("utf-8"),
                byref(opts_v4),
                byref(db_ptr),
            )
        elif getattr(lib, "_has_lattice_open_v3", False):
            opts_v3 = OpenOptionsV3(
                struct_size=ctypes.sizeof(OpenOptionsV3),
                create=self._create,
                read_only=self._read_only,
                cache_size_mb=self._cache_size_mb,
                page_size=4096,
                enable_vector=self._enable_vectors,
                vector_dimensions=self._vector_dimensions,
                enable_wal=self._enable_wal,
                enable_adjacency_cache=self._enable_adjacency_cache,
            )
            code = lib._lib.lattice_open_v3(
                str(self._path).encode("utf-8"),
                byref(opts_v3),
                byref(db_ptr),
            )
        elif getattr(lib, "_has_lattice_open_v2", False):
            if self._enable_adjacency_cache:
                raise LatticeUnsupportedError(
                    "lattice_open_v3 is required to enable the adjacency cache",
                    LATTICE_ERROR_UNSUPPORTED,
                )
            opts_v2 = OpenOptionsV2(
                struct_size=ctypes.sizeof(OpenOptionsV2),
                create=self._create,
                read_only=self._read_only,
                cache_size_mb=self._cache_size_mb,
                page_size=4096,
                enable_vector=self._enable_vectors,
                vector_dimensions=self._vector_dimensions,
                enable_wal=self._enable_wal,
            )
            code = lib._lib.lattice_open_v2(
                str(self._path).encode("utf-8"),
                byref(opts_v2),
                byref(db_ptr),
            )
        else:
            if self._enable_adjacency_cache:
                raise LatticeUnsupportedError(
                    "lattice_open_v3 is required to enable the adjacency cache",
                    LATTICE_ERROR_UNSUPPORTED,
                )
            if not self._enable_wal:
                raise LatticeUnsupportedError(
                    "lattice_open_v2 is required to disable WAL",
                    LATTICE_ERROR_UNSUPPORTED,
                )
            opts_v1 = OpenOptions(
                create=self._create,
                read_only=self._read_only,
                cache_size_mb=self._cache_size_mb,
                page_size=4096,
                enable_vector=self._enable_vectors,
                vector_dimensions=self._vector_dimensions,
            )
            code = lib._lib.lattice_open(
                str(self._path).encode("utf-8"),
                byref(opts_v1),
                byref(db_ptr),
            )
        check_error(code)
        self._handle = db_ptr

    def close(self) -> None:
        """Close the database connection."""
        if self._closed or self._handle is None:
            return

        lib = get_lib()
        code = lib._lib.lattice_close(self._handle)
        if code in (LATTICE_OK, LATTICE_ERROR_IO):
            self._handle = None
            self._closed = True
        check_error(code)

    def read(self) -> Transaction:
        """
        Begin a read-only transaction.

        Returns:
            A read-only transaction context manager.
        """
        return Transaction(self, read_only=True)

    def write(self) -> Transaction:
        """
        Begin a read-write transaction.

        Returns:
            A read-write transaction context manager.
        """
        if self._read_only:
            raise RuntimeError("Cannot write to a read-only database")
        return Transaction(self, read_only=False)

    def query(
        self,
        cypher: str,
        parameters: Optional[Dict[str, Any]] = None,
    ) -> QueryResult:
        """
        Execute a Cypher query.

        Args:
            cypher: The Cypher query string.
            parameters: Query parameters. Supports scalar types, bytes, numpy
                vectors, nested lists, and string-keyed dicts.

        Returns:
            Query results.

        Example:
            # Scalar parameters
            result = db.query(
                "MATCH (n:Person) WHERE n.name = $name RETURN n",
                parameters={"name": "Alice"}
            )

            # Vector parameters (requires numpy)
            import numpy as np
            query_vec = np.random.rand(128).astype(np.float32)
            result = db.query(
                "MATCH (n:Document) WHERE n.embedding <=> $vec < 0.5 RETURN n",
                parameters={"vec": query_vec}
            )
        """
        if self._handle is None:
            raise RuntimeError("Database is not open")

        lib = get_lib()
        query_ptr = c_void_p()
        txn_ptr = c_void_p()
        result_ptr = c_void_p()
        packed_ptr = c_void_p()

        try:
            # Prepare the query
            code = lib._lib.lattice_query_prepare(
                self._handle,
                cypher.encode("utf-8"),
                byref(query_ptr),
            )
            check_error(code)

            # Bind parameters if provided
            if parameters:
                for name, value in parameters.items():
                    # Check if value is a numpy array (vector parameter)
                    if _is_numpy_array(value):
                        import numpy as np
                        # Ensure vector is float32 and contiguous
                        vec = np.ascontiguousarray(value, dtype=np.float32)
                        vec_ptr = vec.ctypes.data_as(ctypes.POINTER(ctypes.c_float))
                        code = lib._lib.lattice_query_bind_vector(
                            query_ptr,
                            name.encode("utf-8"),
                            vec_ptr,
                            len(vec),
                        )
                        check_error(code)
                    else:
                        c_value = LatticeValue()
                        # Keep reference to any allocated data until C call completes
                        _ref = python_to_value(value, c_value)
                        code = lib._lib.lattice_query_bind(
                            query_ptr,
                            name.encode("utf-8"),
                            byref(c_value),
                        )
                        del _ref  # Now safe to release
                        check_error(code)

            # Begin a read-only transaction for the query
            # A read-only transaction cannot run CREATE, SET, DELETE, MERGE, or
            # REMOVE, and a read-write one takes the single writer slot, which
            # would stop concurrent reads. Ask the query which it needs.
            writes = bool(lib._lib.lattice_query_writes(query_ptr))
            code = lib._lib.lattice_begin(
                self._handle,
                LATTICE_TXN_READ_WRITE if writes else LATTICE_TXN_READ_ONLY,
                byref(txn_ptr),
            )
            check_error(code)

            if getattr(lib, "_has_packed_query", False):
                code = lib._lib.lattice_query_execute_packed(
                    query_ptr,
                    txn_ptr,
                    byref(packed_ptr),
                )
                check_query_error(code, query_ptr)
                columns, rows = decode_packed_result(packed_ptr, lib)
                lib._lib.lattice_packed_result_free(packed_ptr)
                packed_ptr = c_void_p()
            else:
                # Execute the query
                code = lib._lib.lattice_query_execute(
                    query_ptr,
                    txn_ptr,
                    byref(result_ptr),
                )
                check_query_error(code, query_ptr)

                # Collect column names
                column_count = lib._lib.lattice_result_column_count(result_ptr)
                columns = []
                for i in range(column_count):
                    name_ptr = lib._lib.lattice_result_column_name(result_ptr, i)
                    if name_ptr:
                        columns.append(name_ptr.decode("utf-8"))
                    else:
                        columns.append(f"column_{i}")

                # Collect all rows
                rows = []
                while lib._lib.lattice_result_next(result_ptr):
                    row: Dict[str, Any] = {}
                    for i, col_name in enumerate(columns):
                        c_value = LatticeValue()
                        c_value.type = LATTICE_VALUE_NULL
                        code = lib._lib.lattice_result_get(result_ptr, i, byref(c_value))
                        check_error(code)
                        row[col_name] = value_to_python(c_value)
                    rows.append(row)

                # Every value has been copied into Python objects by this point, so
                # the result can be released before the transaction is resolved.
                lib._lib.lattice_result_free(result_ptr)
                result_ptr = c_void_p()

            if writes:
                # The rollback in `finally` would otherwise discard the write.
                # Only a successful commit ends the transaction: after a failed
                # one it is still open and holds the writer slot, so leave it
                # for `finally` to roll back.
                code = lib._lib.lattice_commit(txn_ptr)
                if code == LATTICE_OK:
                    txn_ptr = c_void_p()
                check_error(code)

            return QueryResult(columns=columns, _rows=rows)

        finally:
            # Clean up in reverse order. A transaction still open here either
            # was read-only or belongs to a query that failed, so rolling back
            # is right in both cases.
            if packed_ptr.value:
                lib._lib.lattice_packed_result_free(packed_ptr)
            if result_ptr.value:
                lib._lib.lattice_result_free(result_ptr)
            if txn_ptr.value:
                lib._lib.lattice_rollback(txn_ptr)
            if query_ptr.value:
                lib._lib.lattice_query_free(query_ptr)

    def get_nodes_by_label(self, label: str) -> List[int]:
        """
        Return every node id that currently carries ``label``.

        An unknown label is not an error and returns an empty list.
        """
        if self._handle is None:
            raise RuntimeError("Database is not open")

        lib = get_lib()
        label_bytes = label.encode("utf-8")
        ids_ptr = ctypes.POINTER(LatticeNodeId)()
        count = ctypes.c_size_t(0)

        code = lib._lib.lattice_get_nodes_by_label(
            self._handle,
            label_bytes,
            len(label_bytes),
            byref(ids_ptr),
            byref(count),
        )
        check_error(code)

        try:
            if count.value == 0 or not ids_ptr:
                return []
            return [ids_ptr[i] for i in range(count.value)]
        finally:
            if ids_ptr:
                lib._lib.lattice_free_node_ids(ids_ptr, count.value)

    def create_node_property_index(self, label: str, property_key: str) -> None:
        """Create an explicit equality index for a node label/property pair."""
        if self._handle is None:
            raise RuntimeError("Database is not open")
        code = get_lib()._lib.lattice_node_property_index_create(
            self._handle,
            label.encode("utf-8"),
            property_key.encode("utf-8"),
        )
        check_error(code)

    def drop_node_property_index(self, label: str, property_key: str) -> None:
        """Drop an explicit node property index."""
        if self._handle is None:
            raise RuntimeError("Database is not open")
        code = get_lib()._lib.lattice_node_property_index_drop(
            self._handle,
            label.encode("utf-8"),
            property_key.encode("utf-8"),
        )
        check_error(code)

    def create_edge_property_index(self, edge_type: str, property_key: str) -> None:
        """Create an explicit equality index for an edge type/property pair."""
        if self._handle is None:
            raise RuntimeError("Database is not open")
        code = get_lib()._lib.lattice_edge_property_index_create(
            self._handle,
            edge_type.encode("utf-8"),
            property_key.encode("utf-8"),
        )
        check_error(code)

    def drop_edge_property_index(self, edge_type: str, property_key: str) -> None:
        """Drop an explicit edge property index."""
        if self._handle is None:
            raise RuntimeError("Database is not open")
        code = get_lib()._lib.lattice_edge_property_index_drop(
            self._handle,
            edge_type.encode("utf-8"),
            property_key.encode("utf-8"),
        )
        check_error(code)

    def read_stream(
        self,
        stream: str,
        *,
        after_sequence: int = 0,
        limit: int = 100,
        timeout_ms: int = 0,
    ) -> List[StreamRecord]:
        """Read durable stream records after ``after_sequence``."""
        if self._handle is None:
            raise RuntimeError("Database is not open")

        lib = get_lib()
        stream_bytes = stream.encode("utf-8")
        batch_ptr = c_void_p()
        code = lib._lib.lattice_stream_read(
            self._handle,
            stream_bytes,
            len(stream_bytes),
            after_sequence,
            limit,
            timeout_ms,
            byref(batch_ptr),
        )
        check_error(code)

        try:
            count = lib._lib.lattice_stream_batch_count(batch_ptr)
            records: List[StreamRecord] = []
            for i in range(count):
                sequence = ctypes.c_uint64()
                kind_ptr = ctypes.POINTER(ctypes.c_char)()
                kind_len = ctypes.c_size_t()
                payload_ptr = ctypes.POINTER(LatticeValue)()
                code = lib._lib.lattice_stream_batch_get(
                    batch_ptr,
                    i,
                    byref(sequence),
                    byref(kind_ptr),
                    byref(kind_len),
                    byref(payload_ptr),
                )
                check_error(code)
                kind = ctypes.string_at(kind_ptr, kind_len.value).decode("utf-8")
                payload = value_to_python(payload_ptr.contents)
                records.append(StreamRecord(sequence=sequence.value, kind=kind, payload=payload))
            return records
        finally:
            if batch_ptr.value:
                lib._lib.lattice_stream_batch_free(batch_ptr)

    def get_stream_offset(self, stream: str, consumer: str) -> Optional[int]:
        """Return a durable consumer offset, or None if it has not been set."""
        if self._handle is None:
            raise RuntimeError("Database is not open")

        lib = get_lib()
        stream_bytes = stream.encode("utf-8")
        consumer_bytes = consumer.encode("utf-8")
        exists = ctypes.c_bool()
        sequence = ctypes.c_uint64()
        code = lib._lib.lattice_stream_get_offset(
            self._handle,
            stream_bytes,
            len(stream_bytes),
            consumer_bytes,
            len(consumer_bytes),
            byref(exists),
            byref(sequence),
        )
        check_error(code)
        return sequence.value if exists.value else None

    def changes(
        self,
        *,
        after_sequence: int = 0,
        limit: int = 100,
        timeout_ms: int = 0,
    ) -> List[StreamRecord]:
        """Read graph changefeed records from ``__lattice_changes``.

        Returns up to ``limit`` records with a sequence greater than
        ``after_sequence``, oldest first; ``after_sequence=0`` reads from the
        oldest event held. With ``timeout_ms`` it waits that long for a
        record when there is none yet.

        Raises :class:`LatticeChangesTrimmedError` (a
        :class:`LatticeNotFoundError`) when retention or a trim has dropped
        the events after ``after_sequence``: the reader has missed changes.
        Raises :class:`LatticeUnsupportedError` when the retention policy is
        ``"off"``.
        """
        try:
            return self.read_stream(
                "__lattice_changes",
                after_sequence=after_sequence,
                limit=limit,
                timeout_ms=timeout_ms,
            )
        except LatticeNotFoundError as exc:
            raise LatticeChangesTrimmedError(
                f"the changefeed no longer holds the events after sequence {after_sequence}: "
                "its retention policy or a trim dropped them",
                exc.code,
            ) from None
        except LatticeUnsupportedError as exc:
            raise LatticeUnsupportedError(
                "the changefeed is off (changefeed_retention='off')", exc.code
            ) from None

    def changefeed_status(self) -> ChangefeedStatus:
        """Return the changefeed's retention policy and the events it holds."""
        if self._handle is None:
            raise RuntimeError("Database is not open")
        lib = get_lib()
        if not getattr(lib, "_has_changefeed_status", False):
            raise LatticeUnsupportedError(
                "the native library is too old to report the changefeed's status",
                LATTICE_ERROR_UNSUPPORTED,
            )
        mode = ctypes.c_uint8()
        value = ctypes.c_uint64()
        oldest = ctypes.c_uint64()
        last = ctypes.c_uint64()
        code = lib._lib.lattice_changefeed_status(
            self._handle, byref(mode), byref(value), byref(oldest), byref(last)
        )
        check_error(code)
        return ChangefeedStatus(
            retention=_changefeed_retention_text(mode.value, value.value),
            oldest_sequence=oldest.value or None,
            last_sequence=last.value,
        )

    def trim_changefeed(self) -> int:
        """Apply the changefeed's retention policy in full now.

        Checkpoints apply it a bounded number of events at a time; this
        drops everything the policy no longer keeps and makes that durable.
        Returns the number of events dropped. Raises
        :class:`LatticeLockTimeoutError` while a write transaction is open.
        """
        if self._handle is None:
            raise RuntimeError("Database is not open")
        lib = get_lib()
        if not getattr(lib, "_has_changefeed_status", False):
            raise LatticeUnsupportedError(
                "the native library is too old to trim the changefeed",
                LATTICE_ERROR_UNSUPPORTED,
            )
        removed = ctypes.c_uint64()
        check_error(lib._lib.lattice_changefeed_trim(self._handle, byref(removed)))
        return removed.value

    def vector_search(
        self,
        vector: "NDArray[np.float32]",
        *,
        k: int = 10,
        ef_search: int = 64,
        label: Optional[str] = None,
        prop: Optional[str] = None,
        filter_property: Optional[str] = None,
        filter_value: PropertyValue = None,
    ) -> List[VectorSearchResult]:
        """
        Search for similar vectors using HNSW index.

        When ``label`` and ``prop`` are provided, searches that declared scoped
        ``(label, prop)`` vector index. When omitted, searches the legacy global
        ``embedding`` vector index. When ``filter_property`` is provided, pushes
        ``filter_property == filter_value`` directly into the index search.
        """
        if self._handle is None:
            raise RuntimeError("Database is not open")
        if filter_property is None and filter_value is not None:
            raise ValueError("filter_property is required when filter_value is provided")
        if filter_property is not None:
            if label is None and prop is not None:
                raise ValueError("label is required when prop is provided")
        elif (label is None) != (prop is None):
            raise ValueError("label and prop must be provided together or both omitted")

        import numpy as np

        # Ensure vector is float32 contiguous array
        if not isinstance(vector, np.ndarray):
            vector = np.array(vector, dtype=np.float32)
        elif vector.dtype != np.float32:
            vector = vector.astype(np.float32)
        if not vector.flags["C_CONTIGUOUS"]:
            vector = np.ascontiguousarray(vector)

        lib = get_lib()
        result_ptr = c_void_p()

        if filter_property is not None:
            if not getattr(lib, "_has_vector_search_filtered", False):
                raise LatticeUnsupportedError(
                    "the native library does not support filtered vector search",
                    LATTICE_ERROR_UNSUPPORTED,
                )
            c_fval = LatticeValue()
            _fref = python_to_value(filter_value, c_fval)
            code = lib._lib.lattice_vector_search_filtered(
                self._handle,
                label.encode("utf-8") if label is not None else None,
                prop.encode("utf-8") if prop is not None else None,
                vector.ctypes.data_as(ctypes.POINTER(ctypes.c_float)),
                len(vector),
                k,
                ef_search,
                filter_property.encode("utf-8"),
                byref(c_fval),
                byref(result_ptr),
            )
            del _fref
            if prop is None:
                check_vector_error(code, "search vectors")
            else:
                check_error(code)
        elif label is not None and prop is not None:
            if not getattr(lib, "_has_scoped_vector_index", False):
                raise LatticeUnsupportedError(
                    "the native library does not support scoped vector indexes",
                    LATTICE_ERROR_UNSUPPORTED,
                )
            code = lib._lib.lattice_vector_search_index(
                self._handle,
                label.encode("utf-8"),
                prop.encode("utf-8"),
                vector.ctypes.data_as(ctypes.POINTER(ctypes.c_float)),
                len(vector),
                k,
                ef_search,
                byref(result_ptr),
            )
            check_error(code)
        else:
            code = lib._lib.lattice_vector_search(
                self._handle,
                vector.ctypes.data_as(ctypes.POINTER(ctypes.c_float)),
                len(vector),
                k,
                ef_search,
                byref(result_ptr),
            )
            check_vector_error(code, "search vectors")

        try:
            # Get result count
            count = lib._lib.lattice_vector_result_count(result_ptr)

            # Collect results
            results: List[VectorSearchResult] = []
            for i in range(count):
                node_id = LatticeNodeId()
                distance = ctypes.c_float()
                code = lib._lib.lattice_vector_result_get(
                    result_ptr, i, byref(node_id), byref(distance)
                )
                check_error(code)
                results.append(
                    VectorSearchResult(node_id=node_id.value, distance=distance.value)
                )

            return results
        finally:
            # Free the result handle
            if result_ptr.value:
                lib._lib.lattice_vector_result_free(result_ptr)

    def vector_search_filtered(
        self,
        vector: "NDArray[np.float32]",
        filter_property: str,
        filter_value: PropertyValue,
        *,
        k: int = 10,
        ef_search: int = 64,
        label: Optional[str] = None,
        prop: Optional[str] = None,
    ) -> List[VectorSearchResult]:
        """Pre-filtered HNSW vector similarity search."""
        return self.vector_search(
            vector,
            k=k,
            ef_search=ef_search,
            label=label,
            prop=prop,
            filter_property=filter_property,
            filter_value=filter_value,
        )

    def create_node_vector_index(
        self,
        label: str,
        prop: str,
        dimensions: int,
        *,
        metric: str = "cosine",
        m: int = 16,
        ef_construction: int = 200,
        quantization: str = "sq8",
    ) -> None:
        """
        Declare a scoped HNSW vector index over one ``(label, prop)`` pair.

        ``quantization`` selects the hot traversal tier paired with cold ``f32``:
        ``"sq8"`` (default), ``"sq4"`` (4-bit nibbles, 2x smaller hot RAM),
        ``"bq1"`` (1-bit Hadamard binary quantization; requires ``dimensions >= 1024``),
        or ``"f32"`` (exact single-tier float storage).
        """
        if self._handle is None:
            raise RuntimeError("Database is not open")
        if not (1 <= dimensions <= 4096):
            raise ValueError("dimensions must be between 1 and 4096")
        if not (0 <= m <= 65535) or not (0 <= ef_construction <= 65535):
            raise ValueError("m and ef_construction must fit in uint16")
        metric_code = _vector_metric_code(metric)
        quant_code = _vector_quantization_code(quantization)
        lib = get_lib()
        if not getattr(lib, "_has_scoped_vector_index", False):
            raise LatticeUnsupportedError(
                "the native library does not support scoped vector indexes",
                LATTICE_ERROR_UNSUPPORTED,
            )
        if getattr(lib, "_has_scoped_vector_index_options", False):
            opts = LatticeNodeVectorIndexOptions(
                dimensions=dimensions,
                metric=metric_code,
                quantization=quant_code,
                m=m,
                ef_construction=ef_construction,
            )
            code = lib._lib.lattice_node_vector_index_create_with_options(
                self._handle,
                label.encode("utf-8"),
                prop.encode("utf-8"),
                byref(opts),
            )
            check_error(code)
            return
        if quant_code not in (0, LATTICE_VECTOR_QUANTIZATION_SQ8):
            raise LatticeUnsupportedError(
                "the native library is too old to support non-SQ8 vector quantization",
                LATTICE_ERROR_UNSUPPORTED,
            )
        code = lib._lib.lattice_node_vector_index_create(
            self._handle,
            label.encode("utf-8"),
            prop.encode("utf-8"),
            dimensions,
            metric_code,
            m,
            ef_construction,
        )
        check_error(code)

    def drop_node_vector_index(self, label: str, prop: str) -> None:
        """Remove a declared scoped vector index and reclaim its pages."""
        if self._handle is None:
            raise RuntimeError("Database is not open")
        lib = get_lib()
        if not getattr(lib, "_has_scoped_vector_index", False):
            raise LatticeUnsupportedError(
                "the native library does not support scoped vector indexes",
                LATTICE_ERROR_UNSUPPORTED,
            )
        code = lib._lib.lattice_node_vector_index_drop(
            self._handle, label.encode("utf-8"), prop.encode("utf-8")
        )
        check_error(code)

    def has_node_vector_index(self, label: str, prop: str) -> bool:
        """Whether a scoped vector index is declared for ``label`` and ``prop``."""
        if self._handle is None:
            raise RuntimeError("Database is not open")
        lib = get_lib()
        if not getattr(lib, "_has_scoped_vector_index", False):
            raise LatticeUnsupportedError(
                "the native library does not support scoped vector indexes",
                LATTICE_ERROR_UNSUPPORTED,
            )
        exists = ctypes.c_bool(False)
        code = lib._lib.lattice_node_vector_index_exists(
            self._handle, label.encode("utf-8"), prop.encode("utf-8"), byref(exists)
        )
        check_error(code)
        return bool(exists.value)

    def create_node_fts_index(
        self,
        label: str,
        prop: str,
        *,
        stemming: bool = True,
        split_identifiers: bool = True,
        trigrams: bool = False,
        stop_words: bool = True,
        remove_accents: bool = True,
        preset: Optional[str] = None,
    ) -> None:
        """
        Declare a full-text index over one label/property pair.

        By default, Porter stemming and compound identifier sub-tokenization
        (``snake_case``, ``camelCase``, acronym, and multi-letter/digit runs)
        are enabled. Passing ``trigrams=True`` (or ``preset="code"``) also
        indexes positionless 3-byte trigrams so arbitrary infix substrings
        (``*order*`` or plain ``order`` against ``api_purchaseorder_2``) match.
        """
        if self._handle is None:
            raise RuntimeError("Database is not open")
        if preset is not None:
            if preset == "code":
                trigrams = True
            elif preset != "default":
                raise ValueError(f"Unsupported FTS preset {preset!r}; expected 'default' or 'code'")
        lib = get_lib()
        is_default = (
            stemming
            and split_identifiers
            and not trigrams
            and stop_words
            and remove_accents
        )
        if is_default or not hasattr(lib._lib, "lattice_node_fts_index_create_with_options"):
            code = lib._lib.lattice_node_fts_index_create(
                self._handle, label.encode("utf-8"), prop.encode("utf-8")
            )
        else:
            from latticedb._bindings import LatticeFtsIndexOptions

            opts = LatticeFtsIndexOptions(
                use_stemming=stemming,
                split_identifiers=split_identifiers,
                trigrams=trigrams,
                remove_stop_words=stop_words,
                remove_accents=remove_accents,
            )
            code = lib._lib.lattice_node_fts_index_create_with_options(
                self._handle, label.encode("utf-8"), prop.encode("utf-8"), byref(opts)
            )
        check_error(code)

    def drop_node_fts_index(self, label: str, prop: str) -> None:
        """Remove a declared full-text index and everything it stored."""
        if self._handle is None:
            raise RuntimeError("Database is not open")
        lib = get_lib()
        code = lib._lib.lattice_node_fts_index_drop(
            self._handle, label.encode("utf-8"), prop.encode("utf-8")
        )
        check_error(code)

    def has_node_fts_index(self, label: str, prop: str) -> bool:
        """Whether a full-text index is declared for this label and property."""
        if self._handle is None:
            raise RuntimeError("Database is not open")
        lib = get_lib()
        exists = ctypes.c_bool(False)
        code = lib._lib.lattice_node_fts_index_exists(
            self._handle, label.encode("utf-8"), prop.encode("utf-8"), byref(exists)
        )
        check_error(code)
        return bool(exists.value)

    def create_edge_fts_index(
        self,
        edge_type: str,
        prop: str,
        *,
        stemming: bool = True,
        split_identifiers: bool = True,
        trigrams: bool = False,
        stop_words: bool = True,
        remove_accents: bool = True,
        preset: Optional[str] = None,
    ) -> None:
        """
        Declare a full-text index over one relationship type/property pair.

        A Cypher ``-[x:TYPE]->`` pattern with ``x.property @@ "query"`` searches it.
        """
        if self._handle is None:
            raise RuntimeError("Database is not open")
        if preset is not None:
            if preset == "code":
                trigrams = True
            elif preset != "default":
                raise ValueError(f"Unsupported FTS preset {preset!r}; expected 'default' or 'code'")
        lib = get_lib()
        is_default = (
            stemming
            and split_identifiers
            and not trigrams
            and stop_words
            and remove_accents
        )
        if is_default or not hasattr(lib._lib, "lattice_edge_fts_index_create_with_options"):
            code = lib._lib.lattice_edge_fts_index_create(
                self._handle, edge_type.encode("utf-8"), prop.encode("utf-8")
            )
        else:
            from latticedb._bindings import LatticeFtsIndexOptions

            opts = LatticeFtsIndexOptions(
                use_stemming=stemming,
                split_identifiers=split_identifiers,
                trigrams=trigrams,
                remove_stop_words=stop_words,
                remove_accents=remove_accents,
            )
            code = lib._lib.lattice_edge_fts_index_create_with_options(
                self._handle, edge_type.encode("utf-8"), prop.encode("utf-8"), byref(opts)
            )
        check_error(code)

    def drop_edge_fts_index(self, edge_type: str, prop: str) -> None:
        """Remove a declared relationship full-text index."""
        if self._handle is None:
            raise RuntimeError("Database is not open")
        lib = get_lib()
        code = lib._lib.lattice_edge_fts_index_drop(
            self._handle, edge_type.encode("utf-8"), prop.encode("utf-8")
        )
        check_error(code)

    def has_edge_fts_index(self, edge_type: str, prop: str) -> bool:
        """Whether an index is declared for this relationship type and property."""
        if self._handle is None:
            raise RuntimeError("Database is not open")
        lib = get_lib()
        exists = ctypes.c_bool(False)
        code = lib._lib.lattice_edge_fts_index_exists(
            self._handle, edge_type.encode("utf-8"), prop.encode("utf-8"), byref(exists)
        )
        check_error(code)
        return bool(exists.value)

    def fts_search(
        self,
        label: str,
        prop: str,
        query: str,
        *,
        limit: int = 10,
        filter_property: Optional[str] = None,
        filter_value: PropertyValue = None,
    ) -> List[FtsSearchResult]:
        """
        Full-text search of one declared index, using BM25 scoring.

        Args:
            label: Node label whose index to search.
            prop: Property whose index to search.
            query: Search query text.
            limit: Maximum number of results to return.
            filter_property: Optional property name for pre-filtered TopK search.
            filter_value: Value ``filter_property`` must equal when ``filter_property`` is set.

        Returns:
            List of search results with node IDs and BM25 scores, sorted by relevance.

        Raises:
            LatticeError: If no index is declared for this label and property. That
                is deliberately not an empty result: a mistyped property name and a
                query that found nothing are different situations.
        """
        if self._handle is None:
            raise RuntimeError("Database is not open")
        if filter_property is None and filter_value is not None:
            raise ValueError("filter_property is required when filter_value is provided")

        lib = get_lib()
        result_ptr = c_void_p()

        # Encode query to bytes
        query_bytes = query.encode("utf-8")

        # Call the C API
        if filter_property is not None:
            if not getattr(lib, "_has_fts_search_filtered", False):
                raise LatticeUnsupportedError(
                    "the native library does not support filtered FTS search",
                    LATTICE_ERROR_UNSUPPORTED,
                )
            c_fval = LatticeValue()
            _fref = python_to_value(filter_value, c_fval)
            code = lib._lib.lattice_fts_search_filtered(
                self._handle,
                label.encode("utf-8"),
                prop.encode("utf-8"),
                query_bytes,
                limit,
                filter_property.encode("utf-8"),
                byref(c_fval),
                byref(result_ptr),
            )
            del _fref
        else:
            code = lib._lib.lattice_fts_search(
                self._handle,
                label.encode("utf-8"),
                prop.encode("utf-8"),
                query_bytes,
                len(query_bytes),
                limit,
                byref(result_ptr),
            )
        check_error(code)

        try:
            # Get result count
            count = lib._lib.lattice_fts_result_count(result_ptr)

            # Collect results
            results: List[FtsSearchResult] = []
            for i in range(count):
                node_id = LatticeNodeId()
                score = ctypes.c_float()
                code = lib._lib.lattice_fts_result_get(
                    result_ptr, i, byref(node_id), byref(score)
                )
                check_error(code)
                results.append(
                    FtsSearchResult(node_id=node_id.value, score=score.value)
                )

            return results
        finally:
            # Free the result handle
            if result_ptr.value:
                lib._lib.lattice_fts_result_free(result_ptr)

    def fts_search_filtered(
        self,
        label: str,
        prop: str,
        query: str,
        filter_property: str,
        filter_value: PropertyValue,
        *,
        limit: int = 10,
    ) -> List[FtsSearchResult]:
        """Pre-filtered BM25 full-text search."""
        return self.fts_search(
            label,
            prop,
            query,
            limit=limit,
            filter_property=filter_property,
            filter_value=filter_value,
        )

    def fts_search_fuzzy(
        self,
        label: str,
        prop: str,
        query: str,
        *,
        limit: int = 10,
        max_distance: int = 0,
        min_term_length: int = 0,
    ) -> List[FtsSearchResult]:
        """
        Fuzzy full-text search of one declared index, with typo tolerance.

        Args:
            label: Node label whose index to search.
            prop: Property whose index to search.
            query: Search query text.
            limit: Maximum number of results to return.
            max_distance: Maximum edit distance for fuzzy matching (0 = default 2).
            min_term_length: Minimum term length to apply fuzzy matching (0 = default 4).

        Returns:
            List of search results with node IDs and BM25 scores, sorted by relevance.
        """
        if self._handle is None:
            raise RuntimeError("Database is not open")

        lib = get_lib()
        result_ptr = c_void_p()

        # Encode query to bytes
        query_bytes = query.encode("utf-8")

        # Call the C API
        code = lib._lib.lattice_fts_search_fuzzy(
            self._handle,
            label.encode("utf-8"),
            prop.encode("utf-8"),
            query_bytes,
            len(query_bytes),
            limit,
            max_distance,
            min_term_length,
            byref(result_ptr),
        )
        check_error(code)

        try:
            # Get result count
            count = lib._lib.lattice_fts_result_count(result_ptr)

            # Collect results
            results: List[FtsSearchResult] = []
            for i in range(count):
                node_id = LatticeNodeId()
                score = ctypes.c_float()
                code = lib._lib.lattice_fts_result_get(
                    result_ptr, i, byref(node_id), byref(score)
                )
                check_error(code)
                results.append(
                    FtsSearchResult(node_id=node_id.value, score=score.value)
                )

            return results
        finally:
            # Free the result handle
            if result_ptr.value:
                lib._lib.lattice_fts_result_free(result_ptr)

    def checkpoint(self, mode: str = "truncate") -> CheckpointStats:
        """Fold the log (the ``-wal`` file) into the database file now.

        A commit is durable once it is in the log; a checkpoint writes the
        pages the log's commits changed into the database file and can then
        empty the log.

        Args:
            mode: ``"passive"`` writes the changed pages unless one is in use,
                in which case it writes nothing and reports 0 pages; the log is
                left in place. ``"full"`` writes every changed page and leaves
                the log in place. ``"truncate"`` (the default, and what automatic
                checkpoints do) is ``"full"`` and then empties the log; it is the
                only mode that bounds the log's size.

        Returns:
            A :class:`CheckpointStats` saying what the checkpoint did.

        Raises:
            ValueError: ``mode`` is not one of the three above.
            LatticeReadOnlyError: The database was opened read-only.
            LatticeLockTimeoutError: A transaction already has records in the
                log, so a checkpoint would cut its commit off from them.
            LatticeIOError: Writing failed; the log still holds every commit.
            LatticeUnsupportedError: The native library has no
                ``lattice_checkpoint``.
        """
        try:
            mode_code = _CHECKPOINT_MODES[mode]
        except (KeyError, TypeError):
            raise ValueError(
                f"mode must be 'passive', 'full' or 'truncate', not {mode!r}"
            ) from None
        if self._handle is None:
            raise RuntimeError("Database is not open")

        lib = get_lib()
        if not getattr(lib, "_has_checkpoint", False):
            raise LatticeUnsupportedError(
                "the native library is too old to support checkpoint"
            )

        stats = LatticeCheckpointStats()
        code = lib._lib.lattice_checkpoint(self._handle, mode_code, byref(stats))
        check_error(code)
        return CheckpointStats(
            pages_flushed=int(stats.pages_flushed),
            duration_ns=int(stats.duration_ns),
            checkpoint_lsn=int(stats.checkpoint_lsn),
            wal_truncated=bool(stats.wal_truncated),
        )

    def backup(self, dest_path: Union[str, Path]) -> BackupStats:
        """Create an online hot backup of this database at ``dest_path``.

        Committed WAL frames and HNSW vector indexes are quiesced into the main
        file, then streamed to ``<dest_path>.partial``, synced, and atomically
        renamed into ``dest_path`` while concurrent read-only transactions and
        multi-threaded readers continue running without blocking.

        Raises:
            LatticeLockTimeoutError: While a write transaction is active.
            LatticeInvalidArgError: If ``dest_path`` is empty or equals the
                source database path.
        """
        if self._handle is None:
            raise RuntimeError("Database is not open")
        dest_str = str(dest_path)

        lib = get_lib()
        if not getattr(lib, "_has_backup", False):
            raise LatticeUnsupportedError(
                "the native library is too old to support online backup",
                LATTICE_ERROR_UNSUPPORTED,
            )

        stats = LatticeBackupStats()
        code = lib._lib.lattice_database_backup(
            self._handle,
            dest_str.encode("utf-8"),
            byref(stats),
        )
        check_error(code)
        return BackupStats(
            bytes_copied=int(stats.bytes_copied),
            pages_copied=int(stats.pages_copied),
            pages_flushed=int(stats.pages_flushed),
            duration_ns=int(stats.duration_ns),
        )

    def set_auto_checkpoint(self, max_wal_frames: int, min_interval_ms: int = 0) -> None:
        """Set when commits checkpoint from now on.

        A commit runs a ``"truncate"`` checkpoint once the log holds
        ``max_wal_frames`` frames (one frame is one page, usually 4096 bytes),
        and no sooner than ``min_interval_ms`` after the last automatic one.
        ``max_wal_frames=0`` switches automatic checkpoints off: the log grows
        until :meth:`checkpoint` runs, though closing still folds it into the
        file. Without this call the
        ``LATTICE_AUTO_CHECKPOINT_FRAMES`` environment variable sets the frame
        count (0 for none), and without that the log may grow to an eighth of
        the page cache, from 1000 frames up to 64 MB. This call wins over the
        variable, and its count is used as given, not scaled to the cache. It has no effect on a read-only
        database.

        A larger interval means fewer checkpoints, each a longer pause for the
        commit that runs it, a longer log on disk and more to replay after a
        crash. A smaller one means shorter pauses, more often.

        Raises:
            TypeError: An argument is not an ``int``.
            ValueError: An argument is negative or does not fit in 64 bits.
            LatticeUnsupportedError: The native library has no
                ``lattice_set_auto_checkpoint``.
        """
        args = (("max_wal_frames", max_wal_frames), ("min_interval_ms", min_interval_ms))
        for name, value in args:
            if isinstance(value, bool) or not isinstance(value, int):
                raise TypeError(f"{name} must be an int, not {type(value).__name__}")
            if value < 0 or value > _MAX_U64:
                raise ValueError(f"{name} must be between 0 and 2**64 - 1, not {value}")
        if self._handle is None:
            raise RuntimeError("Database is not open")

        lib = get_lib()
        if not getattr(lib, "_has_set_auto_checkpoint", False):
            raise LatticeUnsupportedError(
                "the native library is too old to support set_auto_checkpoint"
            )

        code = lib._lib.lattice_set_auto_checkpoint(self._handle, max_wal_frames, min_interval_ms)
        check_error(code)

    def cache_clear(self) -> None:
        """
        Clear the query cache.

        Removes all cached parsed queries, forcing re-parsing on next execution.
        """
        if self._handle is None:
            raise RuntimeError("Database is not open")

        lib = get_lib()
        code = lib._lib.lattice_query_cache_clear(self._handle)
        check_error(code)

    def cache_stats(self) -> Dict[str, Any]:
        """
        Get query cache statistics.

        Returns:
            Dictionary with 'entries' (int), 'hits' (int), and 'misses' (int).
        """
        if self._handle is None:
            raise RuntimeError("Database is not open")

        lib = get_lib()
        entries = ctypes.c_uint32()
        hits = ctypes.c_uint64()
        misses = ctypes.c_uint64()
        code = lib._lib.lattice_query_cache_stats(
            self._handle,
            byref(entries),
            byref(hits),
            byref(misses),
        )
        check_error(code)
        return {
            "entries": entries.value,
            "hits": hits.value,
            "misses": misses.value,
        }

    @property
    def path(self) -> Path:
        """Return the database file path."""
        return self._path

    @property
    def is_open(self) -> bool:
        """Return True if the database is open."""
        return self._handle is not None and not self._closed

    def fork(self) -> "Database":
        """Create an instant Copy-on-Write writable in-memory fork of this database.

        Works across ``:memory:``, deserialized, read-only, and file-backed databases
        (as well as forks of forks). Unmodified 4 KB pages are shared via atomic
        reference counting or faulted lazily from disk; mutations on either side copy
        only the modified pages and never affect the other handle or disk.
        """
        if self._handle is None or self._closed:
            raise RuntimeError("Database is not open")
        lib = get_lib()
        if not getattr(lib, "_has_fork", False):
            raise LatticeUnsupportedError(
                "the native library does not support fork",
                LATTICE_ERROR_UNSUPPORTED,
            )

        fork_ptr = c_void_p()
        code = lib._lib.lattice_database_fork(self._handle, byref(fork_ptr))
        check_error(code)

        forked = Database.__new__(Database)
        forked._path = Path(":memory:")
        forked._create = False
        forked._read_only = False
        forked._cache_size_mb = self._cache_size_mb
        forked._enable_wal = self._enable_wal
        forked._enable_adjacency_cache = self._enable_adjacency_cache
        forked._enable_vectors = self._enable_vectors
        forked._vector_dimensions = self._vector_dimensions
        forked._lock = False
        forked._sync_mode = self._sync_mode
        forked._full_fsync = self._full_fsync
        forked._vector_metric = self._vector_metric
        forked._vector_quantization = self._vector_quantization
        forked._vector_m = self._vector_m
        forked._vector_ef_construction = self._vector_ef_construction
        forked._changefeed_retention = self._changefeed_retention
        forked._encryption_key = None
        forked._handle = fork_ptr
        forked._closed = False
        forked._borrowed = getattr(self, "_borrowed", None)
        return forked

    def diff(self, base: "Database") -> Dict[str, Any]:
        """Compute a structured delta of ``self`` relative to ``base``.

        Returns a dictionary containing ``is_empty``, ``summary``, ``nodes_added``,
        ``nodes_modified``, ``nodes_deleted``, ``edges_added``, ``edges_modified``,
        and ``edges_deleted``.
        """
        if self._handle is None or self._closed:
            raise RuntimeError("Database is not open")
        if not isinstance(base, Database):
            raise TypeError(f"base must be a Database, not {type(base).__name__}")
        if base._handle is None or base._closed:
            raise RuntimeError("Base database is not open")
        lib = get_lib()
        if not getattr(lib, "_has_fork_diff_merge", False):
            raise LatticeUnsupportedError(
                "the native library does not support fork diff",
                LATTICE_ERROR_UNSUPPORTED,
            )

        json_ptr = c_char_p()
        json_len = c_size_t(0)
        code = lib._lib.lattice_database_diff_json(
            self._handle,
            base._handle,
            byref(json_ptr),
            byref(json_len),
        )
        check_error(code)
        raw_addr = ctypes.cast(json_ptr, c_void_p).value
        try:
            if not raw_addr or json_len.value == 0:
                return {}
            payload = ctypes.string_at(raw_addr, json_len.value).decode("utf-8")
            result: Dict[str, Any] = json.loads(payload)
            return result
        finally:
            if raw_addr:
                lib._lib.lattice_free_string(json_ptr)

    def merge_fork(self, fork: "Database") -> MergeStats:
        """Atomically merge committed mutations from ``fork`` into ``self``."""
        if self._handle is None or self._closed:
            raise RuntimeError("Database is not open")
        if not isinstance(fork, Database):
            raise TypeError(f"fork must be a Database, not {type(fork).__name__}")
        if fork._handle is None or fork._closed:
            raise RuntimeError("Fork database is not open")
        lib = get_lib()
        if not getattr(lib, "_has_fork_diff_merge", False):
            raise LatticeUnsupportedError(
                "the native library does not support merge_fork",
                LATTICE_ERROR_UNSUPPORTED,
            )

        stats = LatticeMergeStats()
        code = lib._lib.lattice_database_merge_fork(
            self._handle,
            fork._handle,
            byref(stats),
        )
        check_error(code)
        return MergeStats(
            nodes_added=int(stats.nodes_added),
            nodes_modified=int(stats.nodes_modified),
            nodes_deleted=int(stats.nodes_deleted),
            edges_added=int(stats.edges_added),
            edges_modified=int(stats.edges_modified),
            edges_deleted=int(stats.edges_deleted),
        )

    def metrics(self) -> Dict[str, Any]:
        """Return a structured observability snapshot for this database.

        Includes storage, buffer pool, WAL, transaction counters, query cache,
        microsecond latency histograms, stream/AutoEmbedder consumer lag, and
        the slow-query flight recorder.
        """
        if self._handle is None or self._closed:
            raise RuntimeError("Database is not open")
        lib = get_lib()
        if not getattr(lib, "_has_metrics", False):
            raise LatticeUnsupportedError(
                "the native library does not support metrics",
                LATTICE_ERROR_UNSUPPORTED,
            )

        json_ptr = c_char_p()
        json_len = c_size_t(0)
        code = lib._lib.lattice_database_metrics_json(
            self._handle,
            byref(json_ptr),
            byref(json_len),
        )
        check_error(code)
        raw_addr = ctypes.cast(json_ptr, c_void_p).value
        try:
            if not raw_addr or json_len.value == 0:
                return {}
            payload = ctypes.string_at(raw_addr, json_len.value).decode("utf-8")
            result: Dict[str, Any] = json.loads(payload)
            return result
        finally:
            if raw_addr:
                lib._lib.lattice_free_string(json_ptr)

    def metrics_prometheus(self) -> str:
        """Export engine telemetry in Prometheus / OpenMetrics text format."""
        if self._handle is None or self._closed:
            raise RuntimeError("Database is not open")
        lib = get_lib()
        if not getattr(lib, "_has_metrics", False):
            raise LatticeUnsupportedError(
                "the native library does not support metrics_prometheus",
                LATTICE_ERROR_UNSUPPORTED,
            )

        text_ptr = c_char_p()
        text_len = c_size_t(0)
        code = lib._lib.lattice_database_metrics_prometheus(
            self._handle,
            byref(text_ptr),
            byref(text_len),
        )
        check_error(code)
        raw_addr = ctypes.cast(text_ptr, c_void_p).value
        try:
            if not raw_addr or text_len.value == 0:
                return ""
            return ctypes.string_at(raw_addr, text_len.value).decode("utf-8")
        finally:
            if raw_addr:
                lib._lib.lattice_free_string(text_ptr)

    def reset_metrics(self) -> None:
        """Reset cumulative counters, latency histograms, and recorded slow queries."""
        if self._handle is None or self._closed:
            raise RuntimeError("Database is not open")
        lib = get_lib()
        if not getattr(lib, "_has_metrics", False):
            raise LatticeUnsupportedError(
                "the native library does not support reset_metrics",
                LATTICE_ERROR_UNSUPPORTED,
            )

        code = lib._lib.lattice_database_metrics_reset(self._handle)
        check_error(code)

    def set_slow_query_threshold_us(self, threshold_us: int) -> None:
        """Configure the slow-query flight recorder threshold in microseconds (0 captures all)."""
        if isinstance(threshold_us, bool) or not isinstance(threshold_us, int):
            raise TypeError(
                f"threshold_us must be an int, not {type(threshold_us).__name__}"
            )
        if threshold_us < 0 or threshold_us > _MAX_U64:
            raise ValueError(
                f"threshold_us must be between 0 and 2**64 - 1, not {threshold_us}"
            )
        if self._handle is None or self._closed:
            raise RuntimeError("Database is not open")
        lib = get_lib()
        if not getattr(lib, "_has_metrics", False):
            raise LatticeUnsupportedError(
                "the native library does not support set_slow_query_threshold_us",
                LATTICE_ERROR_UNSUPPORTED,
            )

        code = lib._lib.lattice_database_set_slow_query_threshold_us(
            self._handle,
            threshold_us,
        )
        check_error(code)

    def clear_slow_queries(self) -> None:
        """Clear all entries currently held in the slow-query flight recorder."""
        if self._handle is None or self._closed:
            raise RuntimeError("Database is not open")
        lib = get_lib()
        if not getattr(lib, "_has_metrics", False):
            raise LatticeUnsupportedError(
                "the native library does not support clear_slow_queries",
                LATTICE_ERROR_UNSUPPORTED,
            )

        code = lib._lib.lattice_database_clear_slow_queries(self._handle)
        check_error(code)

    def auto_embed(
        self,
        label: str,
        source_property: Union[str, Sequence[str]],
        *,
        vector_property: str = "embedding",
        dimensions: Optional[int] = None,
        embedder: Optional[Union["EmbedCallable", "EmbeddingClient", "LocalEmbedder"]] = None,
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
    ) -> "AutoEmbedder":
        """Create a declarative :class:`AutoEmbedder` pipeline over this database."""
        from latticedb.auto_embed import AutoEmbedder as _AutoEmbedder

        return _AutoEmbedder(
            self,
            label,
            source_property,
            vector_property=vector_property,
            dimensions=dimensions,
            embedder=embedder,
            metric=metric,
            m=m,
            ef_construction=ef_construction,
            ensure_index=ensure_index,
            separator=separator,
            consumer=consumer,
            batch_size=batch_size,
            poll_timeout_ms=poll_timeout_ms,
            on_trimmed=on_trimmed,
            on_error=on_error,
        )

    def personalized_pagerank(
        self,
        seeds: Union[Sequence[int], Mapping[int, float]],
        *,
        damping: float = 0.85,
        epsilon: float = 1e-4,
        max_hops: int = 3,
        max_results: int = 50,
        penalize_hubs: bool = False,
    ) -> List[PprNode]:
        """Run Forward-Push Local Personalized PageRank over the live graph."""
        if self._handle is None:
            raise RuntimeError("Database is not open")
        return exec_personalized_pagerank(
            self._handle,
            is_txn=False,
            seeds=seeds,
            damping=damping,
            epsilon=epsilon,
            max_hops=max_hops,
            max_results=max_results,
            penalize_hubs=penalize_hubs,
        )

    def retrieve_context(
        self,
        query: Optional[str] = None,
        *,
        query_vector: Optional[Union["NDArray[np.float32]", Sequence[float]]] = None,
        seeds: Optional[Sequence[int]] = None,
        fts_label: Optional[str] = None,
        fts_property: Optional[str] = None,
        vector_label: Optional[str] = None,
        vector_property: Optional[str] = None,
        use_hash_embed: bool = False,
        damping: float = 0.85,
        epsilon: float = 1e-4,
        max_hops: int = 2,
        max_nodes: int = 25,
        max_tokens: int = 2000,
        penalize_hubs: bool = True,
        active_only: bool = False,
        as_of_ms: Optional[int] = None,
        recency_half_life_ms: int = 0,
        reference_time_ms: Optional[int] = None,
        recency_property: Optional[str] = None,
        importance_property: Optional[str] = None,
        importance_weight: float = 0.0,
        use_local_embed: bool = False,
        embed_model: Optional[str] = None,
        use_local_rerank: bool = False,
        rerank_model: Optional[str] = None,
        rerank_property: Optional[str] = None,
        window_start_ms: Optional[int] = None,
        window_end_ms: Optional[int] = None,
        window_strict: bool = False,
        filter_property: Optional[str] = None,
        filter_value: PropertyValue = None,
    ) -> ContextResult:
        """Retrieve token-budgeted GraphRAG context fusing BM25, HNSW vector search, and PPR."""
        if self._handle is None:
            raise RuntimeError("Database is not open")
        return exec_retrieve_context(
            self._handle,
            is_txn=False,
            query=query,
            query_vector=query_vector,
            seeds=seeds,
            fts_label=fts_label,
            fts_property=fts_property,
            vector_label=vector_label,
            vector_property=vector_property,
            use_hash_embed=use_hash_embed,
            damping=damping,
            epsilon=epsilon,
            max_hops=max_hops,
            max_nodes=max_nodes,
            max_tokens=max_tokens,
            penalize_hubs=penalize_hubs,
            active_only=active_only,
            as_of_ms=as_of_ms,
            recency_half_life_ms=recency_half_life_ms,
            reference_time_ms=reference_time_ms,
            recency_property=recency_property,
            importance_property=importance_property,
            importance_weight=importance_weight,
            use_local_embed=use_local_embed,
            embed_model=embed_model,
            use_local_rerank=use_local_rerank,
            rerank_model=rerank_model,
            rerank_property=rerank_property,
            window_start_ms=window_start_ms,
            window_end_ms=window_end_ms,
            window_strict=window_strict,
            filter_property=filter_property,
            filter_value=filter_value,
        )

    def index_directory(
        self,
        directory: Union[str, Path],
        *,
        max_file_bytes: int = 0,
        chunk_max_chars: int = 0,
        prune_deleted: bool = True,
        respect_gitignore: bool = True,
        use_hash_embed: bool = False,
        use_local_embed: bool = False,
        embed_model: Optional[str] = None,
        hash_embed_dims: int = 0,
    ) -> IndexStats:
        """Incrementally index a directory, codebase, or Markdown vault into the graph."""
        if self._handle is None:
            raise RuntimeError("Database is not open")
        lib = get_lib()
        if not getattr(lib, "_has_index_directory", False):
            raise LatticeUnsupportedError(
                "lattice_index_directory is not available in the native library",
                LATTICE_ERROR_UNSUPPORTED,
            )

        dir_bytes = str(directory).encode("utf-8")
        model_bytes = embed_model.encode("utf-8") if embed_model else None

        opts = LatticeIndexOptions(
            struct_size=ctypes.sizeof(LatticeIndexOptions),
            max_file_bytes=max(0, int(max_file_bytes)),
            chunk_max_chars=max(0, int(chunk_max_chars)),
            embed_model=model_bytes,
            hash_embed_dims=max(0, int(hash_embed_dims)),
            disable_prune_deleted=not prune_deleted,
            disable_gitignore=not respect_gitignore,
            use_hash_embed=bool(use_hash_embed),
            use_local_embed=bool(use_local_embed or bool(embed_model)),
        )
        raw_stats = LatticeIndexStats()
        code = lib._lib.lattice_index_directory(
            self._handle,
            dir_bytes,
            byref(opts),
            byref(raw_stats),
        )
        check_error(code)
        return IndexStats(
            files_scanned=int(raw_stats.files_scanned),
            files_added=int(raw_stats.files_added),
            files_updated=int(raw_stats.files_updated),
            files_unchanged=int(raw_stats.files_unchanged),
            files_deleted=int(raw_stats.files_deleted),
            files_skipped=int(raw_stats.files_skipped),
            sections_created=int(raw_stats.sections_created),
            symbols_created=int(raw_stats.symbols_created),
            links_created=int(raw_stats.links_created),
            embeddings_computed=int(raw_stats.embeddings_computed),
            duration_ns=int(raw_stats.duration_ns),
        )

    def refresh_hierarchy(
        self,
        *,
        levels: int = 2,
        base_resolution: float = 1.0,
        resolution_scale: float = 0.35,
        label: Optional[str] = None,
        relationship_type: Optional[str] = None,
        summary_max_entities: int = 8,
        incremental: bool = True,
    ) -> HierarchyStats:
        """Materialize or incrementally refresh the multi-level Leiden ``:Community`` hierarchy."""
        if self._handle is None:
            raise RuntimeError("Database is not open")
        lib = get_lib()
        if not getattr(lib, "_has_hierarchy", False):
            raise LatticeUnsupportedError(
                "lattice_refresh_hierarchy is not available in the native library",
                LATTICE_ERROR_UNSUPPORTED,
            )

        if isinstance(levels, bool) or not isinstance(levels, int):
            raise TypeError(f"levels must be an int, not {type(levels).__name__}")
        if levels < 1 or levels > 4:
            raise LatticeInvalidArgError(
                f"levels must be between 1 and 4, not {levels}",
                LATTICE_ERROR_INVALID_ARG,
            )

        base_res = float(base_resolution)
        if not math.isfinite(base_res) or base_res <= 0.0:
            raise LatticeInvalidArgError(
                "base_resolution must be finite and positive",
                LATTICE_ERROR_INVALID_ARG,
            )

        res_scale = float(resolution_scale)
        if not math.isfinite(res_scale) or res_scale <= 0.0:
            raise LatticeInvalidArgError(
                "resolution_scale must be finite and positive",
                LATTICE_ERROR_INVALID_ARG,
            )

        if isinstance(summary_max_entities, bool) or not isinstance(summary_max_entities, int):
            raise TypeError(
                f"summary_max_entities must be an int, not {type(summary_max_entities).__name__}"
            )
        if summary_max_entities < 0:
            raise LatticeInvalidArgError(
                "summary_max_entities must be non-negative",
                LATTICE_ERROR_INVALID_ARG,
            )

        label_bytes = label.encode("utf-8") if label else None
        rel_bytes = relationship_type.encode("utf-8") if relationship_type else None

        opts = LatticeHierarchyOptions(
            struct_size=ctypes.sizeof(LatticeHierarchyOptions),
            levels=levels,
            base_resolution=base_res,
            resolution_scale=res_scale,
            label=label_bytes,
            relationship_type=rel_bytes,
            summary_max_entities=summary_max_entities,
            disable_incremental=not bool(incremental),
        )
        raw_stats = LatticeHierarchyStats()
        code = lib._lib.lattice_refresh_hierarchy(
            self._handle,
            byref(opts),
            byref(raw_stats),
        )
        check_error(code)
        return HierarchyStats(
            levels_built=int(raw_stats.levels_built),
            communities_created=int(raw_stats.communities_created),
            communities_updated=int(raw_stats.communities_updated),
            communities_unchanged=int(raw_stats.communities_unchanged),
            communities_removed=int(raw_stats.communities_removed),
            modularity=float(raw_stats.modularity),
        )

    def set_community_summary(self, community_node_id: int, summary: str) -> None:
        """Attach a custom thematic summary to a ``:Community`` node."""
        if self._handle is None:
            raise RuntimeError("Database is not open")
        if not isinstance(summary, str):
            raise TypeError(f"summary must be a str, not {type(summary).__name__}")
        lib = get_lib()
        if not getattr(lib, "_has_hierarchy", False):
            raise LatticeUnsupportedError(
                "lattice_set_community_summary is not available in the native library",
                LATTICE_ERROR_UNSUPPORTED,
            )

        summary_bytes = summary.encode("utf-8")
        code = lib._lib.lattice_set_community_summary(
            self._handle,
            int(community_node_id),
            summary_bytes,
            len(summary_bytes),
        )
        check_error(code)

    def snapshot_manifest(self) -> bytes:
        """Export a compact ``LSM1`` block-hash manifest for this database."""
        if self._handle is None:
            raise RuntimeError("Database is not open")
        lib = get_lib()
        if not getattr(lib, "_has_snapshot_delta", False):
            raise LatticeUnsupportedError(
                "lattice_database_snapshot_manifest is not available in the native library",
                LATTICE_ERROR_UNSUPPORTED,
            )

        out = POINTER(c_ubyte)()
        length = c_size_t(0)
        code = lib._lib.lattice_database_snapshot_manifest(
            self._handle,
            byref(out),
            byref(length),
        )
        check_error(code)
        return _copy_and_free_bytes(lib, out, length)

    def snapshot_diff(self, base_manifest: Optional[bytes] = None) -> bytes:
        """Export a binary ``LSD1`` page delta relative to ``base_manifest`` (or bootstrap)."""
        if self._handle is None:
            raise RuntimeError("Database is not open")
        lib = get_lib()
        if not getattr(lib, "_has_snapshot_delta", False):
            raise LatticeUnsupportedError(
                "lattice_database_snapshot_diff is not available in the native library",
                LATTICE_ERROR_UNSUPPORTED,
            )

        base_ptr, base_len, _keep = _as_ubyte_ptr(base_manifest, "base_manifest")
        out = POINTER(c_ubyte)()
        length = c_size_t(0)
        code = lib._lib.lattice_database_snapshot_diff(
            self._handle,
            base_ptr,
            base_len,
            byref(out),
            byref(length),
        )
        del _keep
        check_error(code)
        return _copy_and_free_bytes(lib, out, length)

    def read_span(
        self,
        span: Span,
        *,
        offset: int = 0,
        max_length: Optional[int] = None,
    ) -> bytes:
        """Stream a byte sub-range of ``span`` without loading untouched chunks."""
        if self._handle is None:
            raise RuntimeError("Database is not open")
        if offset < 0:
            raise ValueError("offset must be >= 0")

        lib = get_lib()
        if not getattr(lib, "_has_blobs", False):
            raise LatticeUnsupportedError(
                "lattice_span_read is not available in the native library",
                LATTICE_ERROR_UNSUPPORTED,
            )

        remaining = max(0, int(span.length) - int(offset))
        req_len = remaining if max_length is None else min(remaining, max(0, int(max_length)))
        out_buf = (c_ubyte * max(1, req_len))()
        bytes_read = c_size_t(0)
        is_text = c_bool(False)
        c_span = LatticeSpan(
            blob_id=int(span.blob_id),
            offset=int(span.offset),
            length=int(span.length),
        )
        code = lib._lib.lattice_span_read(
            self._handle,
            c_void_p(),
            c_span,
            ctypes.c_uint32(offset),
            ctypes.c_uint32(req_len),
            ctypes.cast(out_buf, POINTER(c_ubyte)),
            byref(bytes_read),
            byref(is_text),
        )
        check_error(code)
        return ctypes.string_at(out_buf, bytes_read.value)

    def read_span_text(
        self,
        span: Span,
        *,
        offset: int = 0,
        max_length: Optional[int] = None,
    ) -> str:
        """Stream a UTF-8 sub-range of ``span`` without loading untouched chunks."""
        return self.read_span(span, offset=offset, max_length=max_length).decode("utf-8")

    def blobs_gc(self) -> BlobsGcStats:
        """Repack fragmented (<50% live) packed small-blob chunks without rewriting nodes."""
        if self._handle is None:
            raise RuntimeError("Database is not open")
        lib = get_lib()
        if not getattr(lib, "_has_blobs", False):
            raise LatticeUnsupportedError(
                "lattice_blobs_gc is not available in the native library",
                LATTICE_ERROR_UNSUPPORTED,
            )
        compacted = c_uint64(0)
        reclaimed = c_uint64(0)
        code = lib._lib.lattice_blobs_gc(
            self._handle,
            byref(compacted),
            byref(reclaimed),
        )
        check_error(code)
        return BlobsGcStats(
            chunks_compacted=int(compacted.value),
            bytes_reclaimed=int(reclaimed.value),
        )

    @staticmethod
    def snapshot_manifest_bytes(db_bytes: bytes) -> bytes:
        """Build an ``LSM1`` manifest directly from raw ``.ltdb`` or ``LENC`` database bytes."""
        lib = get_lib()
        if not getattr(lib, "_has_snapshot_delta", False):
            raise LatticeUnsupportedError(
                "lattice_snapshot_manifest_bytes is not available in the native library",
                LATTICE_ERROR_UNSUPPORTED,
            )
        if db_bytes is None:
            raise TypeError("db_bytes must be bytes, not NoneType")

        db_ptr, db_len, _keep = _as_ubyte_ptr(db_bytes, "db_bytes")
        out = POINTER(c_ubyte)()
        length = c_size_t(0)
        code = lib._lib.lattice_snapshot_manifest_bytes(
            db_ptr,
            db_len,
            byref(out),
            byref(length),
        )
        del _keep
        check_error(code)
        return _copy_and_free_bytes(lib, out, length)

    @staticmethod
    def snapshot_diff_bytes(
        target_bytes: bytes,
        base_manifest: Optional[bytes] = None,
    ) -> bytes:
        """Compute an ``LSD1`` delta for ``target_bytes`` relative to ``base_manifest``."""
        lib = get_lib()
        if not getattr(lib, "_has_snapshot_delta", False):
            raise LatticeUnsupportedError(
                "lattice_snapshot_diff_bytes is not available in the native library",
                LATTICE_ERROR_UNSUPPORTED,
            )
        if target_bytes is None:
            raise TypeError("target_bytes must be bytes, not NoneType")

        base_ptr, base_len, _keep_base = _as_ubyte_ptr(base_manifest, "base_manifest")
        target_ptr, target_len, _keep_target = _as_ubyte_ptr(target_bytes, "target_bytes")
        out = POINTER(c_ubyte)()
        length = c_size_t(0)
        code = lib._lib.lattice_snapshot_diff_bytes(
            base_ptr,
            base_len,
            target_ptr,
            target_len,
            byref(out),
            byref(length),
        )
        del _keep_base, _keep_target
        check_error(code)
        return _copy_and_free_bytes(lib, out, length)

    @staticmethod
    def snapshot_apply_bytes(
        delta_bytes: bytes,
        base_bytes: Optional[bytes] = None,
    ) -> bytes:
        """Apply an ``LSD1`` delta onto ``base_bytes`` (or ``None`` for a bootstrap delta)."""
        lib = get_lib()
        if not getattr(lib, "_has_snapshot_delta", False):
            raise LatticeUnsupportedError(
                "lattice_snapshot_apply_bytes is not available in the native library",
                LATTICE_ERROR_UNSUPPORTED,
            )
        if delta_bytes is None:
            raise TypeError("delta_bytes must be bytes, not NoneType")

        base_ptr, base_len, _keep_base = _as_ubyte_ptr(base_bytes, "base_bytes")
        delta_ptr, delta_len, _keep_delta = _as_ubyte_ptr(delta_bytes, "delta_bytes")
        out = POINTER(c_ubyte)()
        length = c_size_t(0)
        code = lib._lib.lattice_snapshot_apply_bytes(
            base_ptr,
            base_len,
            delta_ptr,
            delta_len,
            byref(out),
            byref(length),
        )
        del _keep_base, _keep_delta
        check_error(code)
        return _copy_and_free_bytes(lib, out, length)

    @staticmethod
    def snapshot_inspect_delta(delta_bytes: bytes) -> SnapshotDeltaInfo:
        """Inspect header and block statistics of an ``LSD1`` snapshot delta."""
        lib = get_lib()
        if not getattr(lib, "_has_snapshot_delta", False):
            raise LatticeUnsupportedError(
                "lattice_snapshot_inspect_delta is not available in the native library",
                LATTICE_ERROR_UNSUPPORTED,
            )
        if delta_bytes is None:
            raise TypeError("delta_bytes must be bytes, not NoneType")

        delta_ptr, delta_len, _keep = _as_ubyte_ptr(delta_bytes, "delta_bytes")
        raw_info = LatticeSnapshotDeltaInfo()
        code = lib._lib.lattice_snapshot_inspect_delta(
            delta_ptr,
            delta_len,
            byref(raw_info),
        )
        del _keep
        check_error(code)
        return SnapshotDeltaInfo(
            is_encrypted=bool(raw_info.is_encrypted),
            is_bootstrap=bool(raw_info.is_bootstrap),
            header_size=int(raw_info.header_size),
            block_size=int(raw_info.block_size),
            base_blocks=int(raw_info.base_blocks),
            target_blocks=int(raw_info.target_blocks),
            changed_blocks=int(raw_info.changed_blocks),
            unchanged_blocks=int(raw_info.unchanged_blocks),
            db_id=bytes(raw_info.db_id).hex(),
            delta_bytes=int(raw_info.delta_bytes),
            target_file_bytes=int(raw_info.target_file_bytes),
            expected_target_crc32c=int(raw_info.expected_target_crc32c),
            delta_crc32c=int(raw_info.delta_crc32c),
            savings_ratio=float(raw_info.savings_ratio),
        )

    def search(
        self,
        query_text: str,
        *,
        label: Optional[str] = None,
        limit: int = 10,
        fields: Optional[Union[Mapping[str, float], Sequence[str]]] = None,
        auto_field_weights: Optional[bool] = None,
        enable_lexical: Optional[bool] = None,
        enable_bm25f: Optional[bool] = None,
        proximity_boost: Optional[float] = None,
        proximity_window: Optional[int] = None,
        min_should_match: Optional[float] = None,
        quorum_min_terms: Optional[int] = None,
        fuzzy_fallback: Optional[bool] = None,
        prefix_last_token: Optional[bool] = None,
        enable_vector: Optional[bool] = None,
        vector_property: Optional[str] = None,
        query_vector: Optional[Union[Sequence[float], "NDArray[np.float32]"]] = None,
        use_local_embed: Optional[bool] = None,
        embed_model: Optional[str] = None,
        use_hash_embed: Optional[bool] = None,
        rrf_k: Optional[float] = None,
        lexical_weight: Optional[float] = None,
        vector_weight: Optional[float] = None,
        score_calibration_weight: Optional[float] = None,
        use_local_rerank: Optional[bool] = None,
        rerank_model: Optional[str] = None,
        rerank_property: Optional[str] = None,
        authority_weight: Optional[float] = None,
        authority_edge: Optional[str] = None,
        parent_edge: Optional[str] = None,
        parent_incoming: Optional[bool] = None,
        max_per_parent: Optional[int] = None,
        mmr_lambda: Optional[float] = None,
        filter_property: Optional[str] = None,
        filter_value: Optional[Any] = None,
        filter_min: Optional[Any] = None,
        filter_max: Optional[Any] = None,
        filter_min_inclusive: Optional[bool] = None,
        filter_max_inclusive: Optional[bool] = None,
        filter_in: Optional[Sequence[Any]] = None,
        highlight_property: Optional[str] = None,
    ) -> List[SearchHit]:
        """Run unified multi-field ``BM25F``, hybrid RRF, and graph-aware search.

        Executes ``CALL db.search($q, $opts)`` combining positional phrase
        proximity, multi-field Robertson ``BM25F``, quorum WAND matching,
        optional HNSW vector fusion + local GGUF cross-encoder reranking,
        incoming-edge structural authority, parent-container deduplication,
        and lazy snippet highlighting over string or ``Span`` properties.
        """
        if self._handle is None:
            raise RuntimeError("Database is not open")

        opts: Dict[str, Any] = {"limit": int(limit)}
        if label is not None:
            opts["label"] = label
        if fields is not None:
            if isinstance(fields, Mapping):
                opts["fields"] = {str(k): float(v) for k, v in fields.items()}
            else:
                opts["fields"] = [str(f) for f in fields]
        if auto_field_weights is not None:
            opts["auto_field_weights"] = bool(auto_field_weights)
        if enable_lexical is not None:
            opts["enable_lexical"] = bool(enable_lexical)
        if enable_bm25f is not None:
            opts["enable_bm25f"] = bool(enable_bm25f)
        if proximity_boost is not None:
            opts["proximity_boost"] = float(proximity_boost)
        if proximity_window is not None:
            opts["proximity_window"] = int(proximity_window)
        if min_should_match is not None:
            opts["min_should_match"] = float(min_should_match)
        if quorum_min_terms is not None:
            opts["quorum_min_terms"] = int(quorum_min_terms)
        if fuzzy_fallback is not None:
            opts["fuzzy_fallback"] = bool(fuzzy_fallback)
        if prefix_last_token is not None:
            opts["prefix_last_token"] = bool(prefix_last_token)
        if enable_vector is not None:
            opts["enable_vector"] = bool(enable_vector)
        if vector_property is not None:
            opts["vector_property"] = vector_property
        if query_vector is not None:
            if _is_numpy_array(query_vector):
                opts["query_vector"] = [float(x) for x in query_vector.tolist()]  # type: ignore[union-attr]
            else:
                opts["query_vector"] = [float(x) for x in query_vector]
        if use_local_embed is not None:
            opts["use_local_embed"] = bool(use_local_embed)
        if embed_model is not None:
            opts["embed_model"] = embed_model
        if use_hash_embed is not None:
            opts["use_hash_embed"] = bool(use_hash_embed)
        if rrf_k is not None:
            opts["rrf_k"] = float(rrf_k)
        if lexical_weight is not None:
            opts["lexical_weight"] = float(lexical_weight)
        if vector_weight is not None:
            opts["vector_weight"] = float(vector_weight)
        if score_calibration_weight is not None:
            opts["score_calibration_weight"] = float(score_calibration_weight)
        if use_local_rerank is not None:
            opts["use_local_rerank"] = bool(use_local_rerank)
        if rerank_model is not None:
            opts["rerank_model"] = rerank_model
        if rerank_property is not None:
            opts["rerank_property"] = rerank_property
        if authority_weight is not None:
            opts["authority_weight"] = float(authority_weight)
        if authority_edge is not None:
            opts["authority_edge"] = authority_edge
        if parent_edge is not None:
            opts["parent_edge"] = parent_edge
        if parent_incoming is not None:
            opts["parent_incoming"] = bool(parent_incoming)
        if max_per_parent is not None:
            opts["max_per_parent"] = int(max_per_parent)
        if mmr_lambda is not None:
            opts["mmr_lambda"] = float(mmr_lambda)
        if filter_property is not None:
            opts["filter_property"] = filter_property
            if filter_value is not None:
                opts["filter_value"] = filter_value
            if filter_min is not None:
                opts["filter_min"] = filter_min
            if filter_max is not None:
                opts["filter_max"] = filter_max
            if filter_min_inclusive is not None:
                opts["filter_min_inclusive"] = bool(filter_min_inclusive)
            if filter_max_inclusive is not None:
                opts["filter_max_inclusive"] = bool(filter_max_inclusive)
            if filter_in is not None:
                opts["filter_in"] = list(filter_in)
        if highlight_property is not None:
            opts["highlight_property"] = highlight_property

        cypher = (
            "CALL db.search($q, $opts) "
            "YIELD rank, nodeId, score, lexicalScore, vectorDistance, snippet "
            "RETURN rank, nodeId, score, lexicalScore, vectorDistance, snippet"
        )
        res = self.query(cypher, parameters={"q": query_text, "opts": opts})
        hits: List[SearchHit] = []
        for row in res:
            vdist_raw = row.get("vectorDistance")
            snip_raw = row.get("snippet")
            hits.append(
                SearchHit(
                    rank=int(row["rank"]),  # type: ignore[arg-type]
                    node_id=int(row["nodeId"]),  # type: ignore[arg-type]
                    score=float(row["score"]),  # type: ignore[arg-type]
                    lexical_score=float(row["lexicalScore"]),  # type: ignore[arg-type]
                    vector_distance=float(vdist_raw) if isinstance(vdist_raw, (int, float)) else None,
                    snippet=str(snip_raw) if isinstance(snip_raw, str) else None,
                )
            )
        return hits


def deserialize(
    data: bytes,
    *,
    cache_size_mb: Optional[int] = None,
    enable_wal: bool = True,
    enable_adjacency_cache: bool = False,
    enable_vectors: bool = False,
    vector_dimensions: int = 128,
    lock: bool = True,
    sync_mode: Optional[str] = None,
    full_fsync: Optional[bool] = None,
    vector_metric: Optional[str] = None,
    vector_m: Optional[int] = None,
    vector_ef_construction: Optional[int] = None,
    changefeed_retention: Optional[str] = None,
    copy: bool = True,
) -> Database:
    """Open a database from bytes produced by :meth:`Database.serialize`.

    Pair this with your own object storage client to keep many small databases
    in a bucket:

    .. code-block:: python

        blob = s3.get_object(Bucket=b, Key=k)["Body"].read()
        db = latticedb.deserialize(blob)
        db.query("CREATE (n:Note {text: 'hello'})")
        s3.put_object(Bucket=b, Key=k, Body=db.serialize(), IfMatch=etag)

    The options mean what they mean to :class:`Database`. The vector settings
    are fixed once the index exists, so bytes with an index open with the one
    they record: any vector option that is set must match it, or this raises
    :class:`LatticeConfigMismatchError`. ``enable_vectors`` creates an index in
    bytes that have none, configured by the vector options.
    ``changefeed_retention`` sets the changefeed's policy, as it does for
    :class:`Database`. ``sync_mode``, ``full_fsync``, ``vector_metric``,
    ``vector_m``, ``vector_ef_construction`` and ``changefeed_retention`` need a
    native library with ``lattice_deserialize_v5``; setting one against an older
    library raises :class:`LatticeUnsupportedError`.

    The bytes are copied, so you may discard ``data`` as soon as this returns.
    Changes made afterwards do not travel back to it; call
    :meth:`Database.serialize` again to get the new bytes.

    Pass ``copy=False`` to point at ``data`` instead of duplicating it, which
    halves what a freshly loaded database costs in memory. Each page becomes a
    copy of its own the first time it is written, so reading a database and
    changing a little of it keeps one copy of nearly all of it, and ``data``
    itself is never modified. The returned database keeps a reference to ``data``
    for as long as it is open, so there is nothing for you to keep alive by hand.

    Passing ``IfMatch`` above is worth the trouble. Two workers that read the
    same object, change it, and write it back will otherwise silently overwrite
    each other, and nothing reports an error when they do.
    """
    lib = get_lib()
    if not getattr(lib, "_has_serialize", False):
        raise LatticeUnsupportedError(
            "the native library is too old to support deserialize"
        )
    if not copy and not getattr(lib, "_has_deserialize_borrowed", False):
        raise LatticeUnsupportedError(
            "the native library is too old to deserialize without copying"
        )

    sync_mode_code = _sync_mode_code(sync_mode)
    if full_fsync is None:
        full_fsync_code = 0
    else:
        full_fsync_code = LATTICE_FULL_FSYNC_ON if full_fsync else LATTICE_FULL_FSYNC_OFF
    vector_metric_code = _vector_metric_code(vector_metric)
    vector_m_value = vector_m or 0
    vector_ef_construction_value = vector_ef_construction or 0
    retention_mode, retention_value = _changefeed_retention_code(changefeed_retention)
    cache_size = 0 if cache_size_mb is None else cache_size_mb

    if copy:
        # One copy, owned here for the length of the call.
        buffer: Any = (c_ubyte * len(data)).from_buffer_copy(data)
    else:
        # Going through c_char_p points at the caller's buffer rather than
        # duplicating it, which is the whole point of this branch. from_buffer
        # refuses immutable bytes, and from_buffer_copy would copy.
        buffer = ctypes.cast(ctypes.c_char_p(data), POINTER(c_ubyte))

    db_ptr = c_void_p()
    has_v5 = getattr(
        lib, "_has_deserialize_v5" if copy else "_has_deserialize_borrowed_v5", False
    )
    if has_v5:
        opts_v5 = OpenOptionsV5(
            struct_size=ctypes.sizeof(OpenOptionsV5),
            create=False,
            read_only=False,
            cache_size_mb=cache_size,
            page_size=4096,
            enable_vector=enable_vectors,
            vector_dimensions=vector_dimensions,
            enable_wal=enable_wal,
            enable_adjacency_cache=enable_adjacency_cache,
            lock=lock,
            sync_mode=sync_mode_code,
            full_fsync=full_fsync_code,
            vector_metric=vector_metric_code,
            vector_m=vector_m_value,
            vector_ef_construction=vector_ef_construction_value,
            changefeed_retention=retention_mode,
            changefeed_retention_value=retention_value,
        )
        fn = lib._lib.lattice_deserialize_v5 if copy else lib._lib.lattice_deserialize_borrowed_v5
        code = fn(buffer, len(data), byref(opts_v5), byref(db_ptr))
    else:
        if (
            sync_mode_code
            or full_fsync_code
            or vector_metric_code
            or vector_m_value
            or vector_ef_construction_value
            or retention_mode
        ):
            raise LatticeUnsupportedError(
                "lattice_deserialize_v5 is required for sync_mode, full_fsync, "
                "vector_metric, vector_m, vector_ef_construction and "
                "changefeed_retention",
                LATTICE_ERROR_UNSUPPORTED,
            )
        opts = OpenOptionsV4(
            struct_size=ctypes.sizeof(OpenOptionsV4),
            create=False,
            read_only=False,
            cache_size_mb=cache_size,
            page_size=4096,
            enable_vector=enable_vectors,
            vector_dimensions=vector_dimensions,
            enable_wal=enable_wal,
            enable_adjacency_cache=enable_adjacency_cache,
            lock=lock,
        )
        fn = lib._lib.lattice_deserialize if copy else lib._lib.lattice_deserialize_borrowed
        code = fn(buffer, len(data), byref(opts), byref(db_ptr))
    check_error(code)

    # The handle is already open, so the wrapper is built around it rather than
    # being asked to open a path of its own.
    db = Database.__new__(Database)
    db._path = Path("<deserialized>")
    db._create = False
    db._read_only = False
    db._cache_size_mb = cache_size
    db._enable_wal = enable_wal
    db._enable_adjacency_cache = enable_adjacency_cache
    db._enable_vectors = enable_vectors
    db._vector_dimensions = vector_dimensions
    db._lock = lock
    db._sync_mode = sync_mode_code
    db._full_fsync = full_fsync_code
    db._vector_metric = vector_metric_code
    db._vector_quantization = 0
    db._vector_m = vector_m_value
    db._vector_ef_construction = vector_ef_construction_value
    db._changefeed_retention = (retention_mode, retention_value)
    db._encryption_key = None
    db._handle = db_ptr
    db._closed = False
    # Borrowed bytes have to outlive the database. Holding the reference here is
    # what makes that true without asking the caller to think about it.
    db._borrowed = None if copy else data
    return db
