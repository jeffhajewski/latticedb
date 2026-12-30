"""
Transaction class for Lattice Python bindings.
"""

import ctypes
import warnings
from ctypes import byref, c_bool, c_size_t, c_ubyte, c_uint32, c_uint64, c_void_p
from typing import TYPE_CHECKING, Any, Dict, List, Mapping, Optional, Sequence, Union, cast

from latticedb._bindings import (
    LATTICE_ERROR_NOT_FOUND,
    LATTICE_ERROR_TXN_ABORTED,
    LATTICE_ERROR_UNSUPPORTED,
    LATTICE_FORGET_HARD_DELETE,
    LATTICE_FORGET_TOMBSTONE,
    LATTICE_TXN_READ_ONLY,
    LATTICE_TXN_READ_WRITE,
    LATTICE_VALUE_NULL,
    LatticeEdgeId,
    LatticeEdgeSpec,
    LatticeForgetClosureOptions,
    LatticeNodeId,
    LatticeNodeSpec,
    LatticePropertyEntry,
    LatticeResolveEntityOptions,
    LatticeResolveEntityResult,
    LatticeSpan,
    LatticeTemporalEdgeOptions,
    LatticeUnsupportedError,
    LatticeValue,
    NodeWithVector,
    _python_to_value,
    check_error,
    check_query_error,
    check_vector_error,
    decode_packed_result,
    get_lib,
    python_to_value,
    value_to_python,
)
from latticedb._context import exec_personalized_pagerank, exec_retrieve_context
from latticedb.types import (
    ContextResult,
    Edge,
    EntityResolutionResult,
    ForgetClosureStats,
    FtsSearchResult,
    Node,
    PprNode,
    PropertyValue,
    QueryResult,
    Span,
    TemporalEdgeResult,
    UpsertNodeResult,
    VectorSearchResult,
)

if TYPE_CHECKING:
    import numpy as np
    from numpy.typing import NDArray

    from latticedb.database import Database


def _is_numpy_array(value: Any) -> bool:
    """Check if a value is a numpy array without importing numpy."""
    return type(value).__module__ == "numpy" and type(value).__name__ == "ndarray"


class Transaction:
    """
    A database transaction.

    Transactions provide atomic, isolated access to the database.
    Use as a context manager to ensure proper cleanup.

    Example:
        with db.write() as txn:
            node = txn.create_node(labels=["Person"])
            txn.commit()
    """

    def __init__(self, db: "Database", *, read_only: bool = False) -> None:
        """
        Create a new transaction.

        Args:
            db: The database connection.
            read_only: Whether this is a read-only transaction.
        """
        self._db = db
        self._read_only = read_only
        self._handle: Optional[Any] = None
        self._committed = False
        self._rolled_back = False

    def __enter__(self) -> "Transaction":
        """Context manager entry - begins the transaction."""
        self._begin()
        return self

    def __exit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
        """Context manager exit - rolls back if not committed."""
        if not self._committed and not self._rolled_back:
            self.rollback()

    def _begin(self) -> None:
        """Begin the transaction."""
        if self._db._handle is None:
            raise RuntimeError("Database is not open")

        lib = get_lib()
        txn_ptr = c_void_p()
        mode = LATTICE_TXN_READ_ONLY if self._read_only else LATTICE_TXN_READ_WRITE
        code = lib._lib.lattice_begin(self._db._handle, mode, byref(txn_ptr))
        check_error(code)
        self._handle = txn_ptr

    def commit(self) -> None:
        """Commit the transaction.

        If the commit fails with :class:`LatticeTxnAbortedError`, the native
        transaction is already gone and this one is over: rolling it back
        afterwards does nothing. After any other failure it stays open, and
        leaving the ``with`` block (or calling :meth:`rollback`) rolls it back.
        """
        if self._committed:
            raise RuntimeError("Transaction already committed")
        if self._rolled_back:
            raise RuntimeError("Transaction already rolled back")
        if self._handle is None:
            raise RuntimeError("Transaction not started")

        lib = get_lib()
        code = lib._lib.lattice_commit(self._handle)
        if code == LATTICE_ERROR_TXN_ABORTED:
            # The native side has retired the handle; it cannot be committed
            # or rolled back again, so the transaction ended without committing.
            self._handle = None
            self._rolled_back = True
        check_error(code)
        self._handle = None
        self._committed = True

    def rollback(self) -> None:
        """Rollback the transaction."""
        if self._committed:
            raise RuntimeError("Transaction already committed")
        if self._rolled_back:
            return
        if self._handle is None:
            self._rolled_back = True
            return

        lib = get_lib()
        code = lib._lib.lattice_rollback(self._handle)
        self._handle = None
        self._rolled_back = True
        check_error(code)

    def publish_stream(
        self,
        stream: str,
        payload: PropertyValue,
        *,
        kind: str = "message",
    ) -> None:
        """Publish a durable stream record in this write transaction."""
        if self._read_only:
            raise RuntimeError("Cannot publish stream records in read-only transaction")
        if self._handle is None:
            raise RuntimeError("Transaction not started")

        lib = get_lib()
        stream_bytes = stream.encode("utf-8")
        kind_bytes = kind.encode("utf-8") if kind else b""
        c_value = LatticeValue()
        _ref = python_to_value(payload, c_value)
        code = lib._lib.lattice_stream_publish(
            self._handle,
            stream_bytes,
            len(stream_bytes),
            kind_bytes if kind_bytes else None,
            len(kind_bytes),
            byref(c_value),
        )
        del _ref
        check_error(code)

    def publish_stream_get_sequence(
        self,
        stream: str,
        payload: PropertyValue,
        *,
        kind: str = "message",
    ) -> int:
        """Publish a durable stream record and return its transaction-local sequence."""
        if self._read_only:
            raise RuntimeError("Cannot publish stream records in read-only transaction")
        if self._handle is None:
            raise RuntimeError("Transaction not started")

        lib = get_lib()
        stream_bytes = stream.encode("utf-8")
        kind_bytes = kind.encode("utf-8") if kind else b""
        c_value = LatticeValue()
        sequence = c_uint64()
        _ref = python_to_value(payload, c_value)
        code = lib._lib.lattice_stream_publish_get_sequence(
            self._handle,
            stream_bytes,
            len(stream_bytes),
            kind_bytes if kind_bytes else None,
            len(kind_bytes),
            byref(c_value),
            byref(sequence),
        )
        del _ref
        check_error(code)
        return int(sequence.value)

    def set_stream_offset(self, stream: str, consumer: str, sequence: int) -> None:
        """Commit a durable consumer offset in this write transaction."""
        if self._read_only:
            raise RuntimeError("Cannot set stream offsets in read-only transaction")
        if self._handle is None:
            raise RuntimeError("Transaction not started")

        lib = get_lib()
        stream_bytes = stream.encode("utf-8")
        consumer_bytes = consumer.encode("utf-8")
        code = lib._lib.lattice_stream_set_offset(
            self._handle,
            stream_bytes,
            len(stream_bytes),
            consumer_bytes,
            len(consumer_bytes),
            sequence,
        )
        check_error(code)

    def trim_stream(self, stream: str, through_sequence: int) -> None:
        """Delete stream records through ``through_sequence`` in this transaction."""
        if self._read_only:
            raise RuntimeError("Cannot trim streams in read-only transaction")
        if self._handle is None:
            raise RuntimeError("Transaction not started")

        lib = get_lib()
        stream_bytes = stream.encode("utf-8")
        code = lib._lib.lattice_stream_trim(
            self._handle,
            stream_bytes,
            len(stream_bytes),
            through_sequence,
        )
        check_error(code)

    def create_node(
        self,
        *,
        labels: Optional[List[str]] = None,
        properties: Optional[Dict[str, PropertyValue]] = None,
    ) -> Node:
        """
        Create a new node.

        Args:
            labels: Node labels.
            properties: Node properties. A key whose value is None is left
                out, as in Cypher's ``CREATE``.
        """
        if self._read_only:
            raise RuntimeError("Cannot create node in read-only transaction")
        if self._handle is None:
            raise RuntimeError("Transaction not started")

        lib = get_lib()
        node_id = c_uint64()

        label_bytes = labels[0].encode("utf-8") if labels and len(labels) == 1 else None
        code = lib._lib.lattice_node_create(
            self._handle,
            label_bytes,
            byref(node_id),
        )
        check_error(code)

        if labels and len(labels) > 1:
            for label in labels:
                code = lib._lib.lattice_node_add_label(
                    self._handle,
                    node_id.value,
                    label.encode("utf-8"),
                )
                check_error(code)

        node = Node(
            id=node_id.value,
            labels=labels or [],
            properties={},
        )

        # Set properties if provided. A None value stores nothing, as in
        # Cypher, so the returned node leaves it out too.
        if properties:
            for key, value in properties.items():
                self.set_property(node.id, key, value)
                if value is not None:
                    node.properties[key] = value

        return node

    def add_label(self, node_id: int, label: str) -> None:
        """Add ``label`` to ``node_id`` in this write transaction."""
        if self._read_only:
            raise RuntimeError("Cannot add label in read-only transaction")
        if self._handle is None:
            raise RuntimeError("Transaction not started")

        lib = get_lib()
        code = lib._lib.lattice_node_add_label(
            self._handle,
            node_id,
            label.encode("utf-8"),
        )
        check_error(code)

    def remove_label(self, node_id: int, label: str) -> None:
        """Remove ``label`` from ``node_id`` in this write transaction."""
        if self._read_only:
            raise RuntimeError("Cannot remove label in read-only transaction")
        if self._handle is None:
            raise RuntimeError("Transaction not started")

        lib = get_lib()
        code = lib._lib.lattice_node_remove_label(
            self._handle,
            node_id,
            label.encode("utf-8"),
        )
        check_error(code)

    def delete_node(self, node_id: int, *, detach: bool = False) -> None:
        """
        Delete a node.

        A node that still has relationships is not deleted unless ``detach`` is
        set, since deleting it alone would leave edges pointing at nothing; this
        matches Cypher's ``DELETE`` and ``DETACH DELETE``. Deleting a node that
        does not exist does nothing.

        Args:
            node_id: ID of the node to delete.
            detach: Also delete every relationship the node has, as part of
                this transaction.

        Raises:
            LatticeHasRelationshipsError: ``detach`` is false and the node has
                relationships this transaction can see. Nothing was deleted.
            LatticeUnsupportedError: ``detach`` is set and the native library
                has no ``lattice_node_detach_delete``.
        """
        if self._read_only:
            raise RuntimeError("Cannot delete node in read-only transaction")
        if self._handle is None:
            raise RuntimeError("Transaction not started")

        lib = get_lib()
        if detach:
            if not getattr(lib, "_has_node_detach_delete", False):
                raise LatticeUnsupportedError(
                    "lattice_node_detach_delete is required to delete a node with "
                    "its relationships",
                    LATTICE_ERROR_UNSUPPORTED,
                )
            code = lib._lib.lattice_node_detach_delete(self._handle, node_id)
        else:
            code = lib._lib.lattice_node_delete(self._handle, node_id)
        check_error(code)

    def get_node(self, node_id: int) -> Optional[Node]:
        """
        Get a node by ID.

        The node comes back with its labels and all of its properties. To read
        one property of a node, :meth:`get_property` is cheaper.

        Args:
            node_id: The node ID.

        Returns:
            The node, or None if not found.
        """
        if self._handle is None:
            raise RuntimeError("Transaction not started")

        lib = get_lib()

        # Check if node exists
        exists = ctypes.c_bool()
        code = lib._lib.lattice_node_exists(self._handle, node_id, ctypes.byref(exists))
        check_error(code)

        if not exists.value:
            return None

        # Get labels
        labels_ptr = ctypes.c_char_p()
        code = lib._lib.lattice_node_get_labels(
            self._handle, node_id, ctypes.byref(labels_ptr)
        )
        if code == LATTICE_ERROR_NOT_FOUND:
            return None
        check_error(code)

        # Parse comma-separated labels. A node without labels comes back as an
        # allocated empty string, which still has to be freed.
        labels: List[str] = []
        raw = labels_ptr.value
        if raw is not None:
            try:
                labels_str = raw.decode("utf-8")
                if labels_str:
                    labels = labels_str.split(",")
            finally:
                lib._lib.lattice_free_string(labels_ptr)

        return Node(
            id=node_id,
            labels=labels,
            properties=self._get_properties("node", node_id, lib),
        )

    def set_property(
        self,
        node_id: int,
        key: str,
        value: PropertyValue,
    ) -> None:
        """
        Set a property on a node.

        A value of None removes the property, as Cypher's ``SET n.x = null``
        does; removing one the node does not have does nothing. (Up to
        0.18.0 it stored the None.)

        Args:
            node_id: The node ID.
            key: Property key.
            value: Property value.
        """
        if self._read_only:
            raise RuntimeError("Cannot set property in read-only transaction")
        if self._handle is None:
            raise RuntimeError("Transaction not started")

        lib = get_lib()
        c_value = LatticeValue()
        # Keep reference to any allocated data until C call completes
        _ref = python_to_value(value, c_value)
        code = lib._lib.lattice_node_set_property(
            self._handle,
            node_id,
            key.encode("utf-8"),
            byref(c_value),
        )
        del _ref  # Now safe to release
        check_error(code)

    def get_property(
        self,
        node_id: int,
        key: str,
    ) -> Optional[PropertyValue]:
        """
        Get a property from a node.

        Args:
            node_id: The node ID.
            key: Property key.

        Returns:
            The property value, or None if not found.
        """
        if self._handle is None:
            raise RuntimeError("Transaction not started")

        lib = get_lib()
        c_value = LatticeValue()
        code = lib._lib.lattice_node_get_property(
            self._handle,
            node_id,
            key.encode("utf-8"),
            byref(c_value),
        )

        if code == LATTICE_ERROR_NOT_FOUND:
            return None
        check_error(code)
        try:
            return cast(PropertyValue, value_to_python(c_value))
        finally:
            lib._lib.lattice_value_free(byref(c_value))

    def query(
        self,
        cypher: str,
        parameters: Optional[Dict[str, PropertyValue]] = None,
    ) -> QueryResult:
        """
        Execute a Cypher query inside this transaction.

        Args:
            cypher: The Cypher query string.
            parameters: Optional query parameters.

        Returns:
            Query results scoped to this transaction's snapshot.
        """
        if self._handle is None:
            raise RuntimeError("Transaction not started")
        if self._db._handle is None:
            raise RuntimeError("Database is not open")

        lib = get_lib()
        query_ptr = c_void_p()
        result_ptr = c_void_p()
        packed_ptr = c_void_p()

        try:
            code = lib._lib.lattice_query_prepare(
                self._db._handle,
                cypher.encode("utf-8"),
                byref(query_ptr),
            )
            check_error(code)

            if parameters:
                for name, value in parameters.items():
                    if _is_numpy_array(value):
                        import numpy as np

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
                        _ref = python_to_value(value, c_value)
                        code = lib._lib.lattice_query_bind(
                            query_ptr,
                            name.encode("utf-8"),
                            byref(c_value),
                        )
                        del _ref
                        check_error(code)

            if getattr(lib, "_has_packed_query", False):
                code = lib._lib.lattice_query_execute_packed(
                    query_ptr,
                    self._handle,
                    byref(packed_ptr),
                )
                check_query_error(code, query_ptr)
                columns, rows = decode_packed_result(packed_ptr, lib)
                return QueryResult(columns=columns, _rows=rows)

            code = lib._lib.lattice_query_execute(
                query_ptr,
                self._handle,
                byref(result_ptr),
            )
            check_query_error(code, query_ptr)

            column_count = lib._lib.lattice_result_column_count(result_ptr)
            columns = []
            for i in range(column_count):
                name_ptr = lib._lib.lattice_result_column_name(result_ptr, i)
                if name_ptr:
                    columns.append(name_ptr.decode("utf-8"))
                else:
                    columns.append(f"column_{i}")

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

            return QueryResult(columns=columns, _rows=rows)
        finally:
            if packed_ptr.value:
                lib._lib.lattice_packed_result_free(packed_ptr)
            if result_ptr.value:
                lib._lib.lattice_result_free(result_ptr)
            if query_ptr.value:
                lib._lib.lattice_query_free(query_ptr)

    def get_nodes_by_label(self, label: str) -> List[int]:
        """
        Return every node id that currently carries ``label`` in this transaction.
        """
        if self._handle is None:
            raise RuntimeError("Transaction not started")

        lib = get_lib()
        label_bytes = label.encode("utf-8")
        ids_ptr = ctypes.POINTER(LatticeNodeId)()
        count = ctypes.c_size_t(0)

        code = lib._lib.lattice_get_nodes_by_label_txn(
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

    def find_nodes_by_label_property(
        self,
        label: str,
        property_key: str,
        value: PropertyValue,
        *,
        limit: int = 100,
    ) -> List[int]:
        """Find nodes using a required explicit label/property equality index."""
        if self._handle is None:
            raise RuntimeError("Transaction not started")
        if limit <= 0:
            raise ValueError("limit must be positive")

        lib = get_lib()
        c_value = LatticeValue()
        value_ref = python_to_value(value, c_value)
        ids_ptr = ctypes.POINTER(LatticeNodeId)()
        count = ctypes.c_size_t(0)
        try:
            code = lib._lib.lattice_nodes_find_by_label_property(
                self._handle,
                label.encode("utf-8"),
                property_key.encode("utf-8"),
                byref(c_value),
                limit,
                byref(ids_ptr),
                byref(count),
            )
            check_error(code)
            return [ids_ptr[i] for i in range(count.value)] if ids_ptr else []
        finally:
            del value_ref
            if ids_ptr:
                lib._lib.lattice_free_node_ids(ids_ptr, count.value)

    def find_edges_by_type_property(
        self,
        edge_type: str,
        property_key: str,
        value: PropertyValue,
        *,
        limit: int = 100,
    ) -> List[int]:
        """Find edge IDs using a required explicit type/property equality index."""
        if self._handle is None:
            raise RuntimeError("Transaction not started")
        if limit <= 0:
            raise ValueError("limit must be positive")

        lib = get_lib()
        c_value = LatticeValue()
        value_ref = python_to_value(value, c_value)
        ids_ptr = ctypes.POINTER(c_uint64)()
        count = ctypes.c_size_t(0)
        try:
            code = lib._lib.lattice_edges_find_by_type_property(
                self._handle,
                edge_type.encode("utf-8"),
                property_key.encode("utf-8"),
                byref(c_value),
                limit,
                byref(ids_ptr),
                byref(count),
            )
            check_error(code)
            return [ids_ptr[i] for i in range(count.value)] if ids_ptr else []
        finally:
            del value_ref
            if ids_ptr:
                lib._lib.lattice_free_edge_ids(ids_ptr, count.value)

    def set_vector(
        self,
        node_id: int,
        key: str,
        vector: "NDArray[np.float32]",
    ) -> None:
        """
        Set a vector embedding on a node.

        Args:
            node_id: The node ID.
            key: Vector key; must be ``"embedding"`` or ``""``.
            vector: Vector data as float32 array.

        Raises:
            LatticeUnsupportedError: If the database was created without a
                vector index, or the key is another name.
            LatticeInvalidArgError: If the vector does not have the
                index's dimensions, or has a NaN or infinite element.
        """
        if self._read_only:
            raise RuntimeError("Cannot set vector in read-only transaction")
        if self._handle is None:
            raise RuntimeError("Transaction not started")

        import numpy as np

        lib = get_lib()
        # Ensure vector is float32 and contiguous
        vec = np.ascontiguousarray(vector, dtype=np.float32)
        vec_ptr = vec.ctypes.data_as(ctypes.POINTER(ctypes.c_float))
        code = lib._lib.lattice_node_set_vector(
            self._handle,
            node_id,
            key.encode("utf-8"),
            vec_ptr,
            len(vec),
        )
        # Another key is refused as unsupported before the index is looked at.
        if key in ("embedding", ""):
            check_vector_error(code, "set a vector")
        else:
            check_error(code)

    def get_vector(
        self,
        node_id: int,
        key: str = "embedding",
    ) -> Optional["NDArray[np.float32]"]:
        """
        Get a node's vector as this transaction sees it.

        Under the cosine metric, the default, a committed vector reads back
        scaled to unit length: ``[3, 4]`` reads back as ``[0.6, 0.8]``. The
        direction, and so every cosine distance, is unchanged. Under the
        euclidean and dot-product metrics it reads back as stored. A vector
        set earlier in this transaction reads back as written.

        Args:
            node_id: The node ID.
            key: Vector key; must be ``"embedding"`` or ``""``.

        Returns:
            The vector as a float32 array, or None if the node has no vector.

        Raises:
            LatticeNotFoundError: If the node does not exist.
        """
        if self._handle is None:
            raise RuntimeError("Transaction not started")

        import numpy as np

        lib = get_lib()
        vector_ptr = ctypes.POINTER(ctypes.c_float)()
        dims = ctypes.c_uint32()
        code = lib._lib.lattice_node_get_vector(
            self._handle,
            node_id,
            key.encode("utf-8"),
            byref(vector_ptr),
            byref(dims),
        )
        check_error(code)
        if not vector_ptr:
            return None
        try:
            result = np.ctypeslib.as_array(vector_ptr, shape=(dims.value,)).copy()
            return cast("NDArray[np.float32]", result)
        finally:
            lib._lib.lattice_free_vector(vector_ptr, dims)

    def remove_vector(
        self,
        node_id: int,
        key: str = "embedding",
    ) -> None:
        """
        Remove a node's vector.

        The node keeps its labels and properties; vector search no longer
        returns it. Removing a vector the node does not have does nothing.

        Args:
            node_id: The node ID.
            key: Vector key; must be ``"embedding"`` or ``""``.

        Raises:
            LatticeNotFoundError: If the node does not exist.
        """
        if self._read_only:
            raise RuntimeError("Cannot remove vector in read-only transaction")
        if self._handle is None:
            raise RuntimeError("Transaction not started")

        lib = get_lib()
        code = lib._lib.lattice_node_remove_vector(
            self._handle,
            node_id,
            key.encode("utf-8"),
        )
        check_error(code)

    def has_vector(
        self,
        node_id: int,
        key: str = "embedding",
    ) -> bool:
        """O(1) zero-float-copy existence probe checking whether ``node_id`` holds a vector."""
        if self._handle is None:
            raise RuntimeError("Transaction not started")

        lib = get_lib()
        if not getattr(lib, "_has_node_has_vector", False):
            raise LatticeUnsupportedError(
                "the native library does not support has_vector",
                LATTICE_ERROR_UNSUPPORTED,
            )
        has_vec = ctypes.c_bool(False)
        code = lib._lib.lattice_node_has_vector(
            self._handle,
            node_id,
            key.encode("utf-8"),
            byref(has_vec),
        )
        check_error(code)
        return bool(has_vec.value)

    def upsert_node_by_key(
        self,
        label: str,
        key_property: str,
        key_value: PropertyValue,
        properties: Optional[Mapping[str, PropertyValue]] = None,
    ) -> UpsertNodeResult:
        """O(1) idempotent node create-or-update using a required ``(label, key_property)`` index.

        When an existing node matches ``key_property == key_value``, updates ``properties``
        in place (a ``None`` value removes that property) and returns ``created=False``.
        When no node matches, creates a node carrying ``label``, ``key_property=key_value``,
        and ``properties``, returning ``created=True``.
        Raises :class:`LatticeUnsupportedError` if no ``(label, key_property)`` property
        index is declared.
        """
        if self._read_only:
            raise RuntimeError("Cannot upsert node in read-only transaction")
        if self._handle is None:
            raise RuntimeError("Transaction not started")

        lib = get_lib()
        if not getattr(lib, "_has_node_upsert_by_key", False):
            raise LatticeUnsupportedError(
                "the native library does not support upsert_node_by_key",
                LATTICE_ERROR_UNSUPPORTED,
            )

        refs: List[Any] = []
        label_bytes = label.encode("utf-8")
        key_prop_bytes = key_property.encode("utf-8")
        refs.extend([label_bytes, key_prop_bytes])

        c_key_val = LatticeValue()
        _python_to_value(key_value, c_key_val, refs)

        prop_entry_ptr = ctypes.POINTER(LatticePropertyEntry)
        if properties:
            prop_items = list(properties.items())
            m = len(prop_items)
            prop_arr = (LatticePropertyEntry * m)()
            for pi, (pkey, pval) in enumerate(prop_items):
                if not isinstance(pkey, str):
                    raise TypeError("Property keys must be strings")
                encoded_key = pkey.encode("utf-8")
                refs.append(encoded_key)
                prop_arr[pi].key = encoded_key
                _python_to_value(pval, prop_arr[pi].value, refs)
            refs.append(prop_arr)
            props_ptr = ctypes.cast(prop_arr, prop_entry_ptr)
            prop_count = m
        else:
            props_ptr = prop_entry_ptr()
            prop_count = 0

        node_id_out = LatticeNodeId(0)
        created_out = ctypes.c_bool(False)
        code = lib._lib.lattice_node_upsert_by_key(
            self._handle,
            label_bytes,
            key_prop_bytes,
            byref(c_key_val),
            props_ptr,
            prop_count,
            byref(node_id_out),
            byref(created_out),
        )
        del refs
        check_error(code)
        return UpsertNodeResult(
            node_id=int(node_id_out.value),
            created=bool(created_out.value),
        )

    def assert_temporal_edge(
        self,
        source_id: int,
        target_id: int,
        edge_type: str,
        valid_from_ms: int,
        *,
        properties: Optional[Mapping[str, PropertyValue]] = None,
        supersede_active: bool = True,
        coalesce_same_target: bool = True,
        valid_from_key: str = "valid_from",
        valid_to_key: str = "valid_to",
    ) -> TemporalEdgeResult:
        """Assert a temporal relationship with SQL:2011 functional supersession."""
        if self._read_only:
            raise RuntimeError("Cannot assert temporal edge in read-only transaction")
        if self._handle is None:
            raise RuntimeError("Transaction not started")

        lib = get_lib()
        if not getattr(lib, "_has_edge_assert_temporal", False):
            raise LatticeUnsupportedError(
                "the native library does not support assert_temporal_edge",
                LATTICE_ERROR_UNSUPPORTED,
            )

        refs: List[Any] = []
        opts = LatticeTemporalEdgeOptions()
        opts.struct_size = ctypes.sizeof(LatticeTemporalEdgeOptions)
        opts.source_id = int(source_id)
        opts.target_id = int(target_id)

        et_bytes = edge_type.encode("utf-8")
        vf_bytes = valid_from_key.encode("utf-8")
        vt_bytes = valid_to_key.encode("utf-8")
        refs.extend([et_bytes, vf_bytes, vt_bytes])

        opts.edge_type = et_bytes
        opts.valid_from_ms = int(valid_from_ms)
        opts.disable_supersede_active = not bool(supersede_active)
        opts.disable_coalesce_same_target = not bool(coalesce_same_target)
        opts.valid_from_key = vf_bytes
        opts.valid_to_key = vt_bytes

        prop_entry_ptr = ctypes.POINTER(LatticePropertyEntry)
        if properties:
            prop_items = list(properties.items())
            m = len(prop_items)
            prop_arr = (LatticePropertyEntry * m)()
            for pi, (pkey, pval) in enumerate(prop_items):
                if not isinstance(pkey, str):
                    raise TypeError("Property keys must be strings")
                encoded_key = pkey.encode("utf-8")
                refs.append(encoded_key)
                prop_arr[pi].key = encoded_key
                _python_to_value(pval, prop_arr[pi].value, refs)
            refs.append(prop_arr)
            opts.properties = ctypes.cast(prop_arr, prop_entry_ptr)
            opts.property_count = m
        else:
            opts.properties = prop_entry_ptr()
            opts.property_count = 0

        edge_id_out = LatticeEdgeId(0)
        superseded_out = ctypes.c_uint32(0)
        code = lib._lib.lattice_edge_assert_temporal(
            self._handle,
            byref(opts),
            byref(edge_id_out),
            byref(superseded_out),
        )
        del refs
        check_error(code)
        return TemporalEdgeResult(
            edge_id=int(edge_id_out.value),
            superseded_count=int(superseded_out.value),
        )

    def forget_closure(
        self,
        root_node_ids: Sequence[int],
        *,
        mode: str = "tombstone",
        child_edge_types: Optional[Sequence[str]] = None,
        provenance_edge_types: Optional[Sequence[str]] = None,
        preserve_property: Optional[str] = None,
        remove_labels: Optional[Sequence[str]] = None,
        timestamp_ms: Optional[int] = None,
    ) -> ForgetClosureStats:
        """Invalidate ``root_node_ids`` and their transitive provenance closure."""
        if self._read_only:
            raise RuntimeError("Cannot forget closure in read-only transaction")
        if self._handle is None:
            raise RuntimeError("Transaction not started")

        if mode == "hard_delete":
            mode_code = LATTICE_FORGET_HARD_DELETE
        elif mode == "tombstone":
            mode_code = LATTICE_FORGET_TOMBSTONE
        else:
            raise ValueError(f"mode must be 'tombstone' or 'hard_delete', not {mode!r}")

        lib = get_lib()
        if not getattr(lib, "_has_forget_closure", False):
            raise LatticeUnsupportedError(
                "the native library does not support forget_closure",
                LATTICE_ERROR_UNSUPPORTED,
            )

        refs: List[Any] = []
        c_char_p_ptr = ctypes.POINTER(ctypes.c_char_p)
        opts = LatticeForgetClosureOptions()
        opts.struct_size = ctypes.sizeof(LatticeForgetClosureOptions)
        opts.mode = mode_code

        if child_edge_types is not None:
            opts.use_custom_child_edge_types = True
            child_list = list(child_edge_types)
            opts.child_edge_type_count = len(child_list)
            if child_list:
                c_arr = (ctypes.c_char_p * len(child_list))()
                for idx, et in enumerate(child_list):
                    eb = et.encode("utf-8")
                    refs.append(eb)
                    c_arr[idx] = eb
                refs.append(c_arr)
                opts.child_edge_types = ctypes.cast(c_arr, c_char_p_ptr)
            else:
                opts.child_edge_types = c_char_p_ptr()
        else:
            opts.use_custom_child_edge_types = False
            opts.child_edge_types = c_char_p_ptr()
            opts.child_edge_type_count = 0

        if provenance_edge_types is not None:
            opts.use_custom_provenance_edge_types = True
            prov_list = list(provenance_edge_types)
            opts.provenance_edge_type_count = len(prov_list)
            if prov_list:
                p_arr = (ctypes.c_char_p * len(prov_list))()
                for idx, et in enumerate(prov_list):
                    eb = et.encode("utf-8")
                    refs.append(eb)
                    p_arr[idx] = eb
                refs.append(p_arr)
                opts.provenance_edge_types = ctypes.cast(p_arr, c_char_p_ptr)
            else:
                opts.provenance_edge_types = c_char_p_ptr()
        else:
            opts.use_custom_provenance_edge_types = False
            opts.provenance_edge_types = c_char_p_ptr()
            opts.provenance_edge_type_count = 0

        if preserve_property is not None:
            pp_bytes = preserve_property.encode("utf-8")
            refs.append(pp_bytes)
            opts.preserve_property = pp_bytes

        if remove_labels:
            lbl_list = list(remove_labels)
            l_arr = (ctypes.c_char_p * len(lbl_list))()
            for idx, lbl in enumerate(lbl_list):
                lb = lbl.encode("utf-8")
                refs.append(lb)
                l_arr[idx] = lb
            refs.append(l_arr)
            opts.remove_labels = ctypes.cast(l_arr, c_char_p_ptr)
            opts.remove_label_count = len(lbl_list)
        else:
            opts.remove_labels = c_char_p_ptr()
            opts.remove_label_count = 0

        opts.has_timestamp_ms = timestamp_ms is not None
        opts.timestamp_ms = int(timestamp_ms) if timestamp_ms is not None else 0

        roots_list = [int(nid) for nid in root_node_ids]
        root_count = len(roots_list)
        if root_count > 0:
            root_arr = (LatticeNodeId * root_count)(*roots_list)
            refs.append(root_arr)
            roots_ptr = ctypes.cast(root_arr, ctypes.POINTER(LatticeNodeId))
        else:
            roots_ptr = ctypes.POINTER(LatticeNodeId)()

        roots_out = ctypes.c_uint32(0)
        derived_out = ctypes.c_uint32(0)
        code = lib._lib.lattice_forget_closure(
            self._handle,
            roots_ptr,
            root_count,
            byref(opts),
            byref(roots_out),
            byref(derived_out),
        )
        del refs
        check_error(code)
        return ForgetClosureStats(
            roots_processed=int(roots_out.value),
            derived_affected=int(derived_out.value),
        )

    def batch_insert_vectors(
        self,
        label: str,
        vectors: "NDArray[np.float32]",
    ) -> List[int]:
        """Insert N vector-bearing nodes in a single FFI call.

        Args:
            label: Label for all nodes.
            vectors: 2D array shape (N, dimensions), dtype float32.

        Returns:
            List of N node IDs.

        Raises:
            LatticeUnsupportedError: If the database was created without a
                vector index. No node is created.
        """
        if self._read_only:
            raise RuntimeError("Cannot insert in read-only transaction")
        if self._handle is None:
            raise RuntimeError("Transaction not started")

        import numpy as np

        # Validate input
        if vectors.ndim != 2:
            raise ValueError(f"Expected 2D array, got {vectors.ndim}D")

        vec = np.ascontiguousarray(vectors, dtype=np.float32)
        n, dims = vec.shape
        if n == 0:
            return []
        label_bytes = label.encode("utf-8")

        # Build C array of NodeWithVector specs
        specs = (NodeWithVector * n)()
        for i in range(n):
            specs[i].label = label_bytes
            specs[i].vector = vec[i].ctypes.data_as(ctypes.POINTER(ctypes.c_float))
            specs[i].dimensions = dims

        # Allocate output arrays
        node_ids = (LatticeNodeId * n)()
        count_out = ctypes.c_uint32(0)

        lib = get_lib()
        code = lib._lib.lattice_batch_insert(
            self._handle,
            specs,
            n,
            node_ids,
            ctypes.byref(count_out),
        )
        check_vector_error(code, "insert nodes with vectors")

        created = count_out.value
        if created < n:
            raise RuntimeError(
                f"Batch insert partially failed: {created}/{n} nodes created. "
                "Transaction should be rolled back."
            )

        return [node_ids[i] for i in range(created)]

    def batch_insert_nodes(
        self,
        nodes: Sequence[Mapping[str, Any]],
    ) -> List[int]:
        """Insert N labeled, property-bearing nodes in a single FFI round-trip.

        Each mapping in ``nodes`` accepts optional ``"labels"`` (sequence of
        label strings) and ``"properties"`` (mapping of property key to
        :data:`PropertyValue`; keys with ``None`` values are skipped, matching
        :meth:`create_node` and Cypher ``CREATE``).

        Args:
            nodes: Sequence of node specification dicts.

        Returns:
            List of N assigned node IDs.
        """
        if self._read_only:
            raise RuntimeError("Cannot insert in read-only transaction")
        if self._handle is None:
            raise RuntimeError("Transaction not started")

        n = len(nodes)
        if n == 0:
            return []

        lib = get_lib()
        if not getattr(lib, "_has_batch_insert_nodes", False):
            out_ids: List[int] = []
            for spec in nodes:
                raw_labels = spec.get("labels")
                raw_props = spec.get("properties")
                created_node = self.create_node(
                    labels=list(raw_labels) if raw_labels is not None else None,
                    properties=dict(raw_props) if raw_props is not None else None,
                )
                out_ids.append(created_node.id)
            return out_ids

        specs = (LatticeNodeSpec * n)()
        label_cache: Dict[str, bytes] = {}
        key_cache: Dict[str, bytes] = {}
        refs: List[Any] = [label_cache, key_cache]
        c_char_p_ptr = ctypes.POINTER(ctypes.c_char_p)
        prop_entry_ptr = ctypes.POINTER(LatticePropertyEntry)

        for i, node_spec in enumerate(nodes):
            raw_labels = node_spec.get("labels")
            if raw_labels:
                label_list = list(raw_labels)
                k = len(label_list)
                label_arr = (ctypes.c_char_p * k)()
                for li, lbl in enumerate(label_list):
                    if not isinstance(lbl, str):
                        raise TypeError("Node labels must be strings")
                    encoded_lbl = label_cache.get(lbl)
                    if encoded_lbl is None:
                        encoded_lbl = lbl.encode("utf-8")
                        label_cache[lbl] = encoded_lbl
                    label_arr[li] = encoded_lbl
                refs.append(label_arr)
                specs[i].labels = ctypes.cast(label_arr, c_char_p_ptr)
                specs[i].label_count = k
            else:
                specs[i].labels = c_char_p_ptr()
                specs[i].label_count = 0

            raw_props = node_spec.get("properties")
            if raw_props:
                prop_items = list(raw_props.items())
                m = len(prop_items)
                prop_arr = (LatticePropertyEntry * m)()
                for pi, (pkey, pval) in enumerate(prop_items):
                    if not isinstance(pkey, str):
                        raise TypeError("Property keys must be strings")
                    encoded_key = key_cache.get(pkey)
                    if encoded_key is None:
                        encoded_key = pkey.encode("utf-8")
                        key_cache[pkey] = encoded_key
                    prop_arr[pi].key = encoded_key
                    _python_to_value(pval, prop_arr[pi].value, refs)
                refs.append(prop_arr)
                specs[i].properties = ctypes.cast(prop_arr, prop_entry_ptr)
                specs[i].property_count = m
            else:
                specs[i].properties = prop_entry_ptr()
                specs[i].property_count = 0

        node_ids = (LatticeNodeId * n)()
        count_out = ctypes.c_uint32(0)
        code = lib._lib.lattice_batch_insert_nodes(
            self._handle,
            specs,
            n,
            node_ids,
            ctypes.byref(count_out),
        )
        del refs
        check_error(code)

        created = count_out.value
        if created < n:
            raise RuntimeError(
                f"Batch node insert partially failed: {created}/{n} nodes created. "
                "Transaction should be rolled back."
            )

        return [int(node_ids[i]) for i in range(created)]

    def batch_insert_edges(
        self,
        edges: Sequence[Mapping[str, Any]],
    ) -> List[int]:
        """Insert N typed, property-bearing relationships in a single FFI round-trip.

        Each mapping in ``edges`` accepts:
          - ``"source"`` or ``"source_id"``: integer source node ID
          - ``"target"`` or ``"target_id"``: integer target node ID
          - ``"edge_type"`` or ``"type"``: non-empty relationship type string
          - optional ``"properties"``: mapping of property key to :data:`PropertyValue`
            (keys with ``None`` values are skipped, matching :meth:`create_edge`).

        Returns:
            List of N assigned edge IDs.
        """
        if self._read_only:
            raise RuntimeError("Cannot insert edges in read-only transaction")
        if self._handle is None:
            raise RuntimeError("Transaction not started")

        n = len(edges)
        if n == 0:
            return []

        lib = get_lib()
        if not getattr(lib, "_has_batch_insert_edges", False):
            fallback_ids: List[int] = []
            for spec in edges:
                src = int(spec["source_id"] if "source_id" in spec else spec["source"])
                tgt = int(spec["target_id"] if "target_id" in spec else spec["target"])
                etype = str(spec["edge_type"] if "edge_type" in spec else spec["type"])
                raw_props = spec.get("properties")
                created_edge = self.create_edge(
                    src,
                    tgt,
                    etype,
                    properties=dict(raw_props) if raw_props is not None else None,
                )
                fallback_ids.append(created_edge.id)
            return fallback_ids

        specs = (LatticeEdgeSpec * n)()
        type_cache: Dict[str, bytes] = {}
        key_cache: Dict[str, bytes] = {}
        refs: List[Any] = [type_cache, key_cache]
        prop_entry_ptr = ctypes.POINTER(LatticePropertyEntry)

        for i, edge_spec in enumerate(edges):
            src_raw = edge_spec.get("source_id", edge_spec.get("source"))
            tgt_raw = edge_spec.get("target_id", edge_spec.get("target"))
            etype_raw = edge_spec.get("edge_type", edge_spec.get("type"))
            if src_raw is None or tgt_raw is None or not isinstance(etype_raw, str) or not etype_raw:
                raise ValueError(
                    "Each edge spec requires integer source/source_id, target/target_id, "
                    "and non-empty string edge_type/type"
                )
            specs[i].source = int(src_raw)
            specs[i].target = int(tgt_raw)

            encoded_type = type_cache.get(etype_raw)
            if encoded_type is None:
                encoded_type = etype_raw.encode("utf-8")
                type_cache[etype_raw] = encoded_type
            specs[i].edge_type = encoded_type

            raw_props = edge_spec.get("properties")
            if raw_props:
                prop_items = list(raw_props.items())
                m = len(prop_items)
                prop_arr = (LatticePropertyEntry * m)()
                for pi, (pkey, pval) in enumerate(prop_items):
                    if not isinstance(pkey, str):
                        raise TypeError("Property keys must be strings")
                    encoded_key = key_cache.get(pkey)
                    if encoded_key is None:
                        encoded_key = pkey.encode("utf-8")
                        key_cache[pkey] = encoded_key
                    prop_arr[pi].key = encoded_key
                    _python_to_value(pval, prop_arr[pi].value, refs)
                refs.append(prop_arr)
                specs[i].properties = ctypes.cast(prop_arr, prop_entry_ptr)
                specs[i].property_count = m
            else:
                specs[i].properties = prop_entry_ptr()
                specs[i].property_count = 0

        edge_ids = (LatticeEdgeId * n)()
        count_out = ctypes.c_uint32(0)
        code = lib._lib.lattice_batch_insert_edges(
            self._handle,
            specs,
            n,
            edge_ids,
            ctypes.byref(count_out),
        )
        del refs
        check_error(code)

        created = count_out.value
        if created < n:
            raise RuntimeError(
                f"Batch edge insert partially failed: {created}/{n} edges created. "
                "Transaction should be rolled back."
            )

        return [int(edge_ids[i]) for i in range(created)]

    def resolve_entity(
        self,
        label: str,
        name: str,
        *,
        name_property: str = "name",
        aliases_property: Optional[str] = "aliases",
        vector_property: Optional[str] = None,
        query_vector: Optional[Union["NDArray[np.float32]", Sequence[float]]] = None,
        max_edit_distance: int = 2,
        max_vector_distance: float = 0.15,
        use_hash_embed: bool = False,
        create_if_missing: Optional[bool] = None,
        record_alias: Optional[bool] = None,
    ) -> EntityResolutionResult:
        """Resolve an entity surface form against existing nodes or create it atomically."""
        if self._handle is None:
            raise RuntimeError("Transaction not started")

        lib = get_lib()
        if not getattr(lib, "_has_resolve_entity", False):
            raise LatticeUnsupportedError(
                "the native library does not support resolve_entity",
                LATTICE_ERROR_UNSUPPORTED,
            )

        eff_create = (not self._read_only) if create_if_missing is None else bool(create_if_missing)
        eff_record = (not self._read_only) if record_alias is None else bool(record_alias)
        if self._read_only and eff_create:
            raise RuntimeError("Cannot create_if_missing=True in read-only transaction")

        keepalive: List[Any] = []
        opts = LatticeResolveEntityOptions()
        opts.struct_size = ctypes.sizeof(LatticeResolveEntityOptions)

        lbl_bytes = label.encode("utf-8")
        name_bytes = name.encode("utf-8")
        np_bytes = name_property.encode("utf-8")
        keepalive.extend([lbl_bytes, name_bytes, np_bytes])
        opts.label = lbl_bytes
        opts.name = name_bytes
        opts.name_len = len(name_bytes)
        opts.name_property = np_bytes

        if aliases_property is None:
            ap_bytes = b""
        else:
            ap_bytes = aliases_property.encode("utf-8")
        keepalive.append(ap_bytes)
        opts.aliases_property = ap_bytes

        if vector_property is not None:
            vp_bytes = vector_property.encode("utf-8")
            keepalive.append(vp_bytes)
            opts.vector_property = vp_bytes

        if query_vector is not None:
            import numpy as np

            vec_np = np.ascontiguousarray(query_vector, dtype=np.float32)
            keepalive.append(vec_np)
            opts.query_vector = vec_np.ctypes.data_as(ctypes.POINTER(ctypes.c_float))
            opts.query_vector_dims = int(len(vec_np))

        if max_edit_distance <= 0:
            opts.disable_fuzzy = True
            opts.max_edit_distance = 0
        else:
            opts.disable_fuzzy = False
            opts.max_edit_distance = int(max_edit_distance)

        opts.max_vector_distance = float(max_vector_distance)
        opts.use_hash_embed = bool(use_hash_embed)
        opts.create_if_missing = eff_create
        opts.record_alias = eff_record

        out = LatticeResolveEntityResult()
        code = lib._lib.lattice_resolve_entity(self._handle, byref(opts), byref(out))
        del keepalive
        check_error(code)

        kind_names = {
            0: "none",
            1: "exact",
            2: "alias",
            3: "fuzzy",
            4: "semantic",
            5: "created",
        }
        return EntityResolutionResult(
            found=bool(out.found),
            created=bool(out.created),
            node_id=int(out.node_id),
            match_kind=kind_names.get(int(out.match_kind), "none"),
            confidence=float(out.confidence),
        )

    def batch_insert(
        self,
        label: str,
        vectors: "NDArray[np.float32]",
    ) -> List[int]:
        """Deprecated compatibility alias for :meth:`batch_insert_vectors`."""
        warnings.warn(
            "Transaction.batch_insert(...) is deprecated; use batch_insert_vectors(...).",
            DeprecationWarning,
            stacklevel=2,
        )
        return self.batch_insert_vectors(label, vectors)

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
        Search for similar vectors within this transaction.

        When ``label`` and ``prop`` are provided, searches that declared scoped
        ``(label, prop)`` vector index within this transaction's snapshot.
        When ``filter_property`` is provided, pushes ``filter_property == filter_value``
        directly into the index search to eliminate top-K post-filter starvation.
        """
        if self._handle is None:
            raise RuntimeError("Transaction not started")
        if filter_property is None and filter_value is not None:
            raise ValueError("filter_property is required when filter_value is provided")
        if filter_property is not None:
            if label is None and prop is not None:
                raise ValueError("label is required when prop is provided")
        elif (label is None) != (prop is None):
            raise ValueError("label and prop must be provided together or both omitted")

        import numpy as np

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
            code = lib._lib.lattice_vector_search_filtered_txn(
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
            code = lib._lib.lattice_vector_search_index_txn(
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
            code = lib._lib.lattice_vector_search_txn(
                self._handle,
                vector.ctypes.data_as(ctypes.POINTER(ctypes.c_float)),
                len(vector),
                k,
                ef_search,
                byref(result_ptr),
            )
            check_vector_error(code, "search vectors")

        try:
            count = lib._lib.lattice_vector_result_count(result_ptr)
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
        """Pre-filtered HNSW vector similarity search within this transaction."""
        return self.vector_search(
            vector,
            k=k,
            ef_search=ef_search,
            label=label,
            prop=prop,
            filter_property=filter_property,
            filter_value=filter_value,
        )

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
        Full-text search within this transaction.
        """
        if self._handle is None:
            raise RuntimeError("Transaction not started")
        if filter_property is None and filter_value is not None:
            raise ValueError("filter_property is required when filter_value is provided")

        lib = get_lib()
        result_ptr = c_void_p()
        query_bytes = query.encode("utf-8")

        if filter_property is not None:
            if not getattr(lib, "_has_fts_search_filtered", False):
                raise LatticeUnsupportedError(
                    "the native library does not support filtered FTS search",
                    LATTICE_ERROR_UNSUPPORTED,
                )
            c_fval = LatticeValue()
            _fref = python_to_value(filter_value, c_fval)
            code = lib._lib.lattice_fts_search_filtered_txn(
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
            code = lib._lib.lattice_fts_search_txn(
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
            count = lib._lib.lattice_fts_result_count(result_ptr)
            results: List[FtsSearchResult] = []
            for i in range(count):
                node_id = LatticeNodeId()
                score = ctypes.c_float()
                code = lib._lib.lattice_fts_result_get(
                    result_ptr, i, byref(node_id), byref(score)
                )
                check_error(code)
                results.append(FtsSearchResult(node_id=node_id.value, score=score.value))
            return results
        finally:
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
        """Pre-filtered BM25 full-text search within this transaction."""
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
        Fuzzy full-text search within this transaction.
        """
        if self._handle is None:
            raise RuntimeError("Transaction not started")

        lib = get_lib()
        result_ptr = c_void_p()
        query_bytes = query.encode("utf-8")

        code = lib._lib.lattice_fts_search_fuzzy_txn(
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
            count = lib._lib.lattice_fts_result_count(result_ptr)
            results: List[FtsSearchResult] = []
            for i in range(count):
                node_id = LatticeNodeId()
                score = ctypes.c_float()
                code = lib._lib.lattice_fts_result_get(
                    result_ptr, i, byref(node_id), byref(score)
                )
                check_error(code)
                results.append(FtsSearchResult(node_id=node_id.value, score=score.value))
            return results
        finally:
            if result_ptr.value:
                lib._lib.lattice_fts_result_free(result_ptr)

    def create_edge(
        self,
        source_id: int,
        target_id: int,
        edge_type: str,
        *,
        properties: Optional[Dict[str, PropertyValue]] = None,
    ) -> Edge:
        """
        Create an edge between two nodes.

        Args:
            source_id: Source node ID.
            target_id: Target node ID.
            edge_type: Edge type/label.
            properties: Edge properties. A key whose value is None is left out.

        Returns:
            The created edge.

        Raises:
            LatticeNotFoundError: Either node does not exist as this transaction
                sees it.
        """
        if self._read_only:
            raise RuntimeError("Cannot create edge in read-only transaction")
        if self._handle is None:
            raise RuntimeError("Transaction not started")

        lib = get_lib()
        edge_id = c_uint64()
        code = lib._lib.lattice_edge_create(
            self._handle,
            source_id,
            target_id,
            edge_type.encode("utf-8"),
            byref(edge_id),
        )
        check_error(code)

        edge = Edge(
            id=edge_id.value,
            source_id=source_id,
            target_id=target_id,
            edge_type=edge_type,
            properties={},
        )

        # A None value stores nothing, as in Cypher, so the returned edge
        # leaves it out too.
        if properties:
            for key, value in properties.items():
                self.set_edge_property(edge.id, key, value)
                if value is not None:
                    edge.properties[key] = value

        return edge

    def delete_edge(self, source_id: int, target_id: int, edge_type: str) -> None:
        """
        Delete an edge between two nodes.

        Args:
            source_id: ID of the source node.
            target_id: ID of the target node.
            edge_type: Type of the edge to delete.
        """
        if self._read_only:
            raise RuntimeError("Cannot delete edge in read-only transaction")
        if self._handle is None:
            raise RuntimeError("Transaction not started")

        lib = get_lib()
        code = lib._lib.lattice_edge_delete(
            self._handle, source_id, target_id, edge_type.encode("utf-8")
        )
        check_error(code)

    def set_edge_property(
        self,
        edge_id: int,
        key: str,
        value: PropertyValue,
    ) -> None:
        """
        Set a property on an edge.

        A value of None removes the property, as :meth:`set_property` does.

        Args:
            edge_id: The stable edge ID.
            key: Property key.
            value: Property value.
        """
        if self._read_only:
            raise RuntimeError("Cannot set edge property in read-only transaction")
        if self._handle is None:
            raise RuntimeError("Transaction not started")

        lib = get_lib()
        c_value = LatticeValue()
        _ref = python_to_value(value, c_value)
        code = lib._lib.lattice_edge_set_property(
            self._handle,
            edge_id,
            key.encode("utf-8"),
            byref(c_value),
        )
        del _ref
        check_error(code)

    def get_edge_property(
        self,
        edge_id: int,
        key: str,
    ) -> Optional[PropertyValue]:
        """
        Get a property from an edge.

        Args:
            edge_id: The stable edge ID.
            key: Property key.

        Returns:
            The property value, or None if not found.
        """
        if self._handle is None:
            raise RuntimeError("Transaction not started")

        lib = get_lib()
        c_value = LatticeValue()
        code = lib._lib.lattice_edge_get_property(
            self._handle,
            edge_id,
            key.encode("utf-8"),
            byref(c_value),
        )

        if code == LATTICE_ERROR_NOT_FOUND:
            return None
        check_error(code)
        try:
            return cast(PropertyValue, value_to_python(c_value))
        finally:
            lib._lib.lattice_value_free(byref(c_value))

    def remove_edge_property(self, edge_id: int, key: str) -> None:
        """
        Remove a property from an edge.

        Args:
            edge_id: The stable edge ID.
            key: Property key.
        """
        if self._read_only:
            raise RuntimeError("Cannot remove edge property in read-only transaction")
        if self._handle is None:
            raise RuntimeError("Transaction not started")

        lib = get_lib()
        code = lib._lib.lattice_edge_remove_property(
            self._handle,
            edge_id,
            key.encode("utf-8"),
        )
        check_error(code)

    def get_outgoing_edges(self, node_id: int) -> List[Edge]:
        """
        Get all outgoing edges from a node.

        Args:
            node_id: The source node ID.

        Returns:
            List of edges originating from the node.
        """
        if self._handle is None:
            raise RuntimeError("Transaction not started")

        lib = get_lib()
        result_ptr = c_void_p()
        code = lib._lib.lattice_edge_get_outgoing(
            self._handle, node_id, byref(result_ptr)
        )
        if code == LATTICE_ERROR_NOT_FOUND:
            return []
        check_error(code)

        return self._collect_edge_results(result_ptr, lib)

    def get_incoming_edges(self, node_id: int) -> List[Edge]:
        """
        Get all incoming edges to a node.

        Args:
            node_id: The target node ID.

        Returns:
            List of edges pointing to the node.
        """
        if self._handle is None:
            raise RuntimeError("Transaction not started")

        lib = get_lib()
        result_ptr = c_void_p()
        code = lib._lib.lattice_edge_get_incoming(
            self._handle, node_id, byref(result_ptr)
        )
        if code == LATTICE_ERROR_NOT_FOUND:
            return []
        check_error(code)

        return self._collect_edge_results(result_ptr, lib)

    def get_outgoing_edges_by_type(
        self, node_id: int, edge_type: str, *, limit: int = 0
    ) -> List[Edge]:
        """
        Get outgoing edges from a node filtered by edge type.

        A limit of 0 means unlimited.
        """
        if self._handle is None:
            raise RuntimeError("Transaction not started")
        if limit < 0:
            raise ValueError("limit must be non-negative")

        lib = get_lib()
        result_ptr = c_void_p()
        code = lib._lib.lattice_edge_get_outgoing_by_type(
            self._handle,
            node_id,
            edge_type.encode("utf-8"),
            limit,
            byref(result_ptr),
        )
        if code == LATTICE_ERROR_NOT_FOUND:
            return []
        check_error(code)

        return self._collect_edge_results(result_ptr, lib)

    def get_incoming_edges_by_type(
        self, node_id: int, edge_type: str, *, limit: int = 0
    ) -> List[Edge]:
        """
        Get incoming edges to a node filtered by edge type.

        A limit of 0 means unlimited.
        """
        if self._handle is None:
            raise RuntimeError("Transaction not started")
        if limit < 0:
            raise ValueError("limit must be non-negative")

        lib = get_lib()
        result_ptr = c_void_p()
        code = lib._lib.lattice_edge_get_incoming_by_type(
            self._handle,
            node_id,
            edge_type.encode("utf-8"),
            limit,
            byref(result_ptr),
        )
        if code == LATTICE_ERROR_NOT_FOUND:
            return []
        check_error(code)

        return self._collect_edge_results(result_ptr, lib)

    def _get_properties(self, kind: str, entity_id: int, lib: Any) -> Dict[str, PropertyValue]:
        """Every property of a node or an edge (``kind``), keyed by name."""
        if not getattr(lib, "_has_get_properties", False):
            raise LatticeUnsupportedError(
                f"lattice_{kind}_get_properties is required to read all properties "
                f"of a {kind}",
                LATTICE_ERROR_UNSUPPORTED,
            )
        c_value = LatticeValue()
        get = getattr(lib._lib, f"lattice_{kind}_get_properties")
        check_error(get(self._handle, entity_id, byref(c_value)))
        try:
            return cast(Dict[str, PropertyValue], value_to_python(c_value))
        finally:
            lib._lib.lattice_value_free(byref(c_value))

    def _collect_edge_results(self, result_ptr: c_void_p, lib: Any) -> List[Edge]:
        """
        Helper to collect edges from a result handle.

        Args:
            result_ptr: The edge result handle.
            lib: The library instance.

        Returns:
            List of Edge objects.
        """
        edges: List[Edge] = []
        try:
            count = lib._lib.lattice_edge_result_count(result_ptr)
            for i in range(count):
                edge_id = c_uint64()
                code = lib._lib.lattice_edge_result_get_id(
                    result_ptr,
                    i,
                    byref(edge_id),
                )
                check_error(code)

                source = c_uint64()
                target = c_uint64()
                edge_type_ptr = c_void_p()
                edge_type_len = ctypes.c_uint32()
                code = lib._lib.lattice_edge_result_get(
                    result_ptr,
                    i,
                    byref(source),
                    byref(target),
                    byref(edge_type_ptr),
                    byref(edge_type_len),
                )
                check_error(code)
                # Read exactly the reported length. Libraries before 0.17.0
                # did not NUL-terminate the type, so reading it as a C string
                # ran past the end of the allocation.
                edge_type = (
                    ctypes.string_at(edge_type_ptr.value, edge_type_len.value).decode("utf-8")
                    if edge_type_ptr.value and edge_type_len.value
                    else ""
                )
                edges.append(Edge(
                    id=edge_id.value,
                    source_id=source.value,
                    target_id=target.value,
                    edge_type=edge_type,
                    properties=self._get_properties("edge", edge_id.value, lib),
                ))
        finally:
            lib._lib.lattice_edge_result_free(result_ptr)
        return edges

    def node_exists(self, node_id: int) -> bool:
        """
        Check if a node exists.

        Args:
            node_id: The node ID to check.

        Returns:
            True if the node exists, False otherwise.
        """
        if self._handle is None:
            raise RuntimeError("Transaction not started")

        lib = get_lib()
        exists = ctypes.c_bool()
        code = lib._lib.lattice_node_exists(self._handle, node_id, ctypes.byref(exists))
        check_error(code)
        return exists.value

    def set_community_summary(self, community_node_id: int, summary: str) -> None:
        """Attach a custom thematic summary to a ``:Community`` node in this transaction."""
        if self._read_only:
            raise RuntimeError("Cannot set community summary in read-only transaction")
        if self._handle is None:
            raise RuntimeError("Transaction not started")
        if not isinstance(summary, str):
            raise TypeError(f"summary must be a str, not {type(summary).__name__}")

        lib = get_lib()
        if not getattr(lib, "_has_hierarchy", False):
            raise LatticeUnsupportedError(
                "the native library does not support set_community_summary",
                LATTICE_ERROR_UNSUPPORTED,
            )

        summary_bytes = summary.encode("utf-8")
        code = lib._lib.lattice_set_community_summary_txn(
            self._handle,
            int(community_node_id),
            summary_bytes,
            len(summary_bytes),
        )
        check_error(code)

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
        """Run Forward-Push Local Personalized PageRank inside this transaction snapshot."""
        if self._handle is None:
            raise RuntimeError("Transaction not started")
        return exec_personalized_pagerank(
            self._handle,
            is_txn=True,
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
        """Retrieve token-budgeted GraphRAG context inside this transaction snapshot."""
        if self._handle is None:
            raise RuntimeError("Transaction not started")
        return exec_retrieve_context(
            self._handle,
            is_txn=True,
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

    def put_blob(
        self,
        data: Union[str, bytes],
        *,
        is_text: Optional[bool] = None,
    ) -> Span:
        """Store UTF-8 text or raw bytes as a BLAKE3-deduplicated immutable blob."""
        if self._read_only:
            raise RuntimeError("Cannot store blob in read-only transaction")
        if self._handle is None:
            raise RuntimeError("Transaction not started")

        lib = get_lib()
        if not getattr(lib, "_has_blobs", False):
            raise LatticeUnsupportedError(
                "lattice_blob_put is not available in the native library",
                LATTICE_ERROR_UNSUPPORTED,
            )

        if isinstance(data, str):
            raw = data.encode("utf-8")
            text_flag = True if is_text is None else bool(is_text)
        elif isinstance(data, (bytes, bytearray)):
            raw = bytes(data)
            text_flag = False if is_text is None else bool(is_text)
        else:
            raise TypeError(f"data must be str or bytes, not {type(data).__name__}")

        if raw:
            buf = (c_ubyte * len(raw)).from_buffer_copy(raw)
            ptr = ctypes.cast(buf, ctypes.POINTER(c_ubyte))
        else:
            buf = None
            ptr = ctypes.POINTER(c_ubyte)()

        c_span = LatticeSpan()
        code = lib._lib.lattice_blob_put(
            self._handle,
            ptr,
            len(raw),
            text_flag,
            byref(c_span),
        )
        del buf
        check_error(code)
        return Span(int(c_span.blob_id), int(c_span.offset), int(c_span.length))

    def read_span(
        self,
        span: Span,
        *,
        offset: int = 0,
        max_length: Optional[int] = None,
    ) -> bytes:
        """Stream a byte sub-range of ``span`` inside this transaction snapshot."""
        if self._handle is None or self._db._handle is None:
            raise RuntimeError("Transaction not started")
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
            self._db._handle,
            self._handle,
            c_span,
            c_uint32(offset),
            c_uint32(req_len),
            ctypes.cast(out_buf, ctypes.POINTER(c_ubyte)),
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
        """Stream a UTF-8 sub-range of ``span`` inside this transaction snapshot."""
        return self.read_span(span, offset=offset, max_length=max_length).decode("utf-8")

    @property
    def is_read_only(self) -> bool:
        """Return True if this is a read-only transaction."""
        return self._read_only

    @property
    def is_active(self) -> bool:
        """Return True if the transaction is still active."""
        return not self._committed and not self._rolled_back
