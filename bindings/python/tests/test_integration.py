"""
Integration tests for Lattice Python bindings.

These tests require the native library to be built and available.
They are skipped if the library is not found.
"""

import pytest

from latticedb import (
    Database,
    LatticeError,
    LatticeLockTimeoutError,
    LatticeNotFoundError,
    LatticeQueryError,
    LatticeUnsupportedError,
    library_available,
)

# Skip all tests in this module if the native library is not available
pytestmark = pytest.mark.skipif(
    not library_available(),
    reason="Native library not found - build with 'zig build' first",
)


class TestDatabaseLifecycle:
    """Tests for database open/close operations."""

    def test_open_close(self, tmp_path):
        """Test basic database open and close."""
        db_path = tmp_path / "test.db"
        db = Database(db_path, create=True)

        assert not db.is_open
        db.open()
        assert db.is_open
        assert db_path.exists()

        db.close()
        assert not db.is_open

    def test_context_manager(self, tmp_path):
        """Test database as context manager."""
        db_path = tmp_path / "test.db"

        with Database(db_path, create=True) as db:
            assert db.is_open

        assert not db.is_open

    def test_open_nonexistent_without_create(self, tmp_path):
        """Test opening nonexistent database without create flag raises error."""
        db_path = tmp_path / "nonexistent.db"

        with pytest.raises(LatticeError):
            with Database(db_path, create=False) as db:
                pass

    def test_reopen_existing(self, tmp_path):
        """Test reopening an existing database."""
        db_path = tmp_path / "test.db"

        # Create database
        with Database(db_path, create=True) as db:
            assert db.is_open

        # Reopen without create flag
        with Database(db_path, create=False) as db:
            assert db.is_open

    def test_read_only_mode(self, tmp_path):
        """Test opening database in read-only mode."""
        db_path = tmp_path / "test.db"

        # Create database first
        with Database(db_path, create=True) as db:
            pass

        # Open in read-only mode
        with Database(db_path, read_only=True) as db:
            assert db.is_open
            # Should not be able to get a write transaction
            with pytest.raises(RuntimeError, match="read-only"):
                db.write()

    def test_enable_adjacency_cache_option(self, tmp_path):
        """Opening with the adjacency cache enabled keeps graph traversal correct."""
        db_path = tmp_path / "adjacency.db"

        with Database(db_path, create=True, enable_adjacency_cache=True) as db:
            with db.write() as txn:
                alice = txn.create_node(labels=["Person"])
                bob = txn.create_node(labels=["Person"])
                txn.create_edge(alice.id, bob.id, "KNOWS")
                alice_id = alice.id
                bob_id = bob.id
                txn.commit()

            with db.read() as txn:
                edges = txn.get_outgoing_edges(alice_id)
                assert len(edges) == 1
                assert edges[0].target_id == bob_id

    def test_path_property(self, tmp_path):
        """Database.path should preserve the provided database file path."""
        db_path = tmp_path / "test.db"
        db = Database(db_path, create=True)
        assert db.path == db_path

        db.open()
        try:
            assert db.path == db_path
            assert db.is_open
        finally:
            db.close()


class TestTransactions:
    """Tests for transaction operations."""

    def test_read_transaction(self, tmp_path):
        """Test read-only transaction."""
        db_path = tmp_path / "test.db"

        with Database(db_path, create=True) as db:
            with db.read() as txn:
                assert txn.is_read_only
                assert txn.is_active

            # Transaction should be rolled back after exit
            assert not txn.is_active

    def test_write_transaction_commit(self, tmp_path):
        """Test write transaction with explicit commit."""
        db_path = tmp_path / "test.db"

        with Database(db_path, create=True) as db:
            with db.write() as txn:
                assert not txn.is_read_only
                assert txn.is_active
                txn.commit()
                assert not txn.is_active

    def test_write_transaction_rollback(self, tmp_path):
        """Test write transaction with explicit rollback."""
        db_path = tmp_path / "test.db"

        with Database(db_path, create=True) as db:
            with db.write() as txn:
                assert txn.is_active
                txn.rollback()
                assert not txn.is_active

    def test_second_writer_is_rejected_until_first_writer_ends(self, tmp_path):
        db_path = tmp_path / "single-writer.db"

        with Database(db_path, create=True) as db:
            with db.write() as writer:
                with pytest.raises(LatticeLockTimeoutError):
                    with db.write():
                        pass

                with db.read() as reader:
                    assert reader.is_active

                writer.rollback()

            with db.write() as next_writer:
                assert next_writer.is_active
                next_writer.rollback()

    def test_transaction_auto_rollback(self, tmp_path):
        """Test that uncommitted transactions are rolled back on exit."""
        db_path = tmp_path / "test.db"

        with Database(db_path, create=True) as db:
            with db.write() as txn:
                # Don't commit - should auto-rollback
                pass

            assert not txn.is_active

    def test_rollback_discards_uncommitted_writes(self, tmp_path):
        """Explicit rollback should discard writes when checked from a new transaction."""
        db_path = tmp_path / "test.db"

        with Database(db_path, create=True) as db:
            with db.write() as txn:
                node = txn.create_node(labels=["Temp"])
                node_id = node.id
                txn.rollback()

            with db.read() as txn:
                assert txn.node_exists(node_id) is False


class TestNodeOperations:
    """Tests for node CRUD operations."""

    def test_create_node(self, tmp_path):
        """Test creating a node."""
        db_path = tmp_path / "test.db"

        with Database(db_path, create=True) as db:
            with db.write() as txn:
                node = txn.create_node(labels=["Person"])
                assert node.id > 0
                assert "Person" in node.labels
                txn.commit()

    def test_create_node_with_multiple_labels(self, tmp_path):
        """Test creating a node with multiple labels."""
        db_path = tmp_path / "test.db"

        with Database(db_path, create=True) as db:
            with db.write() as txn:
                node = txn.create_node(labels=["Person", "Employee"])
                node_id = node.id
                assert node.labels == ["Person", "Employee"]
                txn.commit()

            with db.read() as txn:
                stored = txn.get_node(node_id)
                assert stored is not None
                assert stored.labels == ["Person", "Employee"]

    def test_create_unlabeled_node(self, tmp_path):
        """Test creating a node without labels."""
        db_path = tmp_path / "test.db"

        with Database(db_path, create=True) as db:
            with db.write() as txn:
                node = txn.create_node()
                node_id = node.id
                assert node.labels == []
                txn.commit()

            with db.read() as txn:
                stored = txn.get_node(node_id)
                assert stored is not None
                assert stored.labels == []

    def test_create_node_with_properties(self, tmp_path):
        """Test creating a node with properties."""
        db_path = tmp_path / "test.db"

        with Database(db_path, create=True) as db:
            with db.write() as txn:
                node = txn.create_node(
                    labels=["Person"],
                    properties={"name": "Alice", "age": 30},
                )
                assert node.id > 0
                assert node.properties["name"] == "Alice"
                assert node.properties["age"] == 30
                txn.commit()

    def test_delete_node(self, tmp_path):
        """Test deleting a node."""
        db_path = tmp_path / "test.db"

        with Database(db_path, create=True) as db:
            with db.write() as txn:
                node = txn.create_node(labels=["Person"])
                node_id = node.id
                txn.delete_node(node_id)
                txn.commit()

    def test_set_property(self, tmp_path):
        """Test setting a property on a node."""
        db_path = tmp_path / "test.db"

        with Database(db_path, create=True) as db:
            with db.write() as txn:
                node = txn.create_node(labels=["Person"])
                txn.set_property(node.id, "name", "Bob")
                txn.set_property(node.id, "active", True)
                txn.set_property(node.id, "score", 3.14)
                txn.commit()

    def test_none_stores_no_property(self, tmp_path):
        """None removes a property and creates none, as null does in Cypher."""
        db_path = tmp_path / "test.db"

        with Database(db_path, create=True) as db:
            with db.write() as txn:
                a = txn.create_node(labels=["P"], properties={"name": "a", "x": None, "y": 1})
                b = txn.create_node(labels=["P"], properties={"name": "b"})
                edge = txn.create_edge(a.id, b.id, "R", properties={"w": None, "v": 1})
                txn.commit()
            # Up to 0.18.0 these held, and stored, x and w as None.
            assert a.properties == {"name": "a", "y": 1}
            assert edge.properties == {"v": 1}
            after = db.changes(limit=1000)[-1].sequence

            with db.write() as txn:
                txn.set_property(a.id, "y", None)
                txn.set_property(a.id, "absent", None)
                txn.set_edge_property(edge.id, "v", None)
                txn.set_edge_property(edge.id, "absent", None)
                txn.commit()

            rows = db.query(
                "MATCH (n:P {name: 'a'})-[r:R]->() RETURN properties(n) AS n, properties(r) AS r"
            )
            assert [dict(row) for row in rows] == [{"n": {"name": "a"}, "r": {}}]
            events = [
                (record.kind, record.payload["key"])
                for record in db.changes(after_sequence=after)
                if "property" in record.kind
            ]
            assert events == [("node.property_remove", "y"), ("edge.property_remove", "v")]

            with db.write() as txn:
                with pytest.raises(LatticeNotFoundError):
                    txn.set_property(999_999, "x", None)

    def test_cannot_write_in_read_transaction(self, tmp_path):
        """Test that write operations fail in read-only transaction."""
        db_path = tmp_path / "test.db"

        with Database(db_path, create=True) as db:
            with db.read() as txn:
                with pytest.raises(RuntimeError, match="read-only"):
                    txn.create_node(labels=["Person"])

    def test_get_node(self, tmp_path):
        """Test retrieving a node by ID."""
        db_path = tmp_path / "test.db"

        with Database(db_path, create=True) as db:
            with db.write() as txn:
                created = txn.create_node(labels=["Person"])
                node_id = created.id
                txn.commit()

            # Retrieve in a new transaction
            with db.read() as txn:
                node = txn.get_node(node_id)
                assert node is not None
                assert node.id == node_id
                assert "Person" in node.labels

    def test_get_node_not_found(self, tmp_path):
        """Test that get_node returns None for nonexistent node."""
        db_path = tmp_path / "test.db"

        with Database(db_path, create=True) as db:
            with db.read() as txn:
                node = txn.get_node(99999)
                assert node is None

    def test_get_property(self, tmp_path):
        """Test retrieving a property from a node."""
        db_path = tmp_path / "test.db"

        with Database(db_path, create=True) as db:
            with db.write() as txn:
                node = txn.create_node(labels=["Person"])
                txn.set_property(node.id, "name", "Alice")
                txn.set_property(node.id, "age", 30)
                txn.set_property(node.id, "active", True)
                node_id = node.id
                txn.commit()

            # Retrieve in a new transaction
            with db.read() as txn:
                assert txn.get_property(node_id, "name") == "Alice"
                assert txn.get_property(node_id, "age") == 30
                assert txn.get_property(node_id, "active") is True

    def test_get_property_bytes_and_vector(self, tmp_path):
        """Test retrieving bytes and vector properties from a node."""
        import numpy as np

        db_path = tmp_path / "test.db"

        with Database(db_path, create=True) as db:
            with db.write() as txn:
                node = txn.create_node(labels=["Person"])
                txn.set_property(node.id, "blob", b"\x01\x02\x03")
                txn.set_property(node.id, "embedding", np.array([0.1, 0.2, 0.3], dtype=np.float32))
                node_id = node.id
                txn.commit()

            with db.read() as txn:
                assert txn.get_property(node_id, "blob") == b"\x01\x02\x03"
                vector = txn.get_property(node_id, "embedding")
                assert isinstance(vector, np.ndarray)
                np.testing.assert_allclose(vector, np.array([0.1, 0.2, 0.3], dtype=np.float32))

    def test_get_property_nested_list_and_map(self, tmp_path):
        """Test retrieving nested list/map properties from a node."""
        db_path = tmp_path / "test.db"

        profile = {
            "name": "Alice",
            "tags": ["graph", "go"],
            "flags": {"active": True, "score": 3.5},
        }
        history = [1, {"city": "Portland"}, [True, False]]

        with Database(db_path, create=True) as db:
            with db.write() as txn:
                node = txn.create_node(labels=["Person"])
                txn.set_property(node.id, "profile", profile)
                txn.set_property(node.id, "history", history)
                node_id = node.id
                txn.commit()

            with db.read() as txn:
                assert txn.get_property(node_id, "profile") == profile
                assert txn.get_property(node_id, "history") == history

    def test_get_property_not_found(self, tmp_path):
        """Test that get_property returns None for nonexistent property."""
        db_path = tmp_path / "test.db"

        with Database(db_path, create=True) as db:
            with db.write() as txn:
                node = txn.create_node(labels=["Person"])
                node_id = node.id
                txn.commit()

            with db.read() as txn:
                assert txn.get_property(node_id, "nonexistent") is None


class TestEdgeOperations:
    """Tests for edge CRUD operations."""

    def test_create_edge(self, tmp_path):
        """Test creating an edge between nodes."""
        db_path = tmp_path / "test.db"

        with Database(db_path, create=True) as db:
            with db.write() as txn:
                alice = txn.create_node(labels=["Person"])
                bob = txn.create_node(labels=["Person"])

                edge = txn.create_edge(alice.id, bob.id, "KNOWS")
                assert edge.id > 0
                assert edge.source_id == alice.id
                assert edge.target_id == bob.id
                assert edge.edge_type == "KNOWS"
                txn.commit()

    def test_edge_types_are_read_by_length(self, tmp_path):
        """Edge types come back exactly, including ones that fill their
        allocation and multibyte ones whose length is counted in bytes."""
        db_path = tmp_path / "test.db"
        types = ["KNOWS_AB", "LIKES_CD", "FOLLOWS_EFGHIJKL", "MÖGEN"]

        with Database(db_path, create=True) as db:
            with db.write() as txn:
                alice = txn.create_node(labels=["Person"])
                bob = txn.create_node(labels=["Person"])
                for edge_type in types:
                    for _ in range(4):
                        txn.create_edge(alice.id, bob.id, edge_type)
                txn.commit()

            with db.read() as txn:
                edges = txn.get_outgoing_edges(alice.id)
                assert len(edges) == len(types) * 4
                assert sorted({edge.edge_type for edge in edges}) == sorted(types)

    def test_nodes_and_edges_carry_their_properties(self, tmp_path):
        """get_node and the edge listings return every property."""
        db_path = tmp_path / "test.db"
        node_props = {"name": "a", "n": 1, "tags": ["x", {"deep": True}]}

        def check(txn, a, b):
            assert txn.get_node(a).properties == node_props
            assert txn.get_node(b).properties == {}
            for edges in (
                txn.get_outgoing_edges(a),
                txn.get_incoming_edges(b),
                txn.get_outgoing_edges_by_type(a, "LINKS"),
                txn.get_incoming_edges_by_type(b, "LINKS"),
            ):
                assert [edge.properties for edge in edges] == [{"url": "https://x"}]

        with Database(db_path, create=True) as db:
            with db.write() as txn:
                a = txn.create_node(labels=["Doc"], properties=node_props).id
                b = txn.create_node(labels=["Doc"]).id
                txn.create_edge(a, b, "LINKS", properties={"url": "https://x"})
                check(txn, a, b)
                txn.commit()
            with db.read() as txn:
                check(txn, a, b)
        with Database(db_path, read_only=True) as db, db.read() as txn:
            check(txn, a, b)

    def test_edge_properties(self, tmp_path):
        """Test edge property CRUD by stable edge ID."""
        db_path = tmp_path / "test.db"

        with Database(db_path, create=True) as db:
            with db.write() as txn:
                alice = txn.create_node(labels=["Person"])
                bob = txn.create_node(labels=["Person"])

                edge = txn.create_edge(
                    alice.id,
                    bob.id,
                    "KNOWS",
                    properties={"since": 2020, "strength": 0.9},
                )
                assert edge.properties["since"] == 2020
                assert edge.properties["strength"] == 0.9

                assert txn.get_edge_property(edge.id, "since") == 2020
                assert txn.get_edge_property(edge.id, "strength") == 0.9

                txn.set_edge_property(edge.id, "status", "active")
                assert txn.get_edge_property(edge.id, "status") == "active"

                txn.remove_edge_property(edge.id, "status")
                assert txn.get_edge_property(edge.id, "status") is None
                txn.commit()

    def test_delete_edge(self, tmp_path):
        """Test deleting an edge."""
        db_path = tmp_path / "test.db"

        with Database(db_path, create=True) as db:
            with db.write() as txn:
                alice = txn.create_node(labels=["Person"])
                bob = txn.create_node(labels=["Person"])
                edge = txn.create_edge(alice.id, bob.id, "KNOWS")

                txn.delete_edge(alice.id, bob.id, "KNOWS")
                txn.commit()

    def test_get_outgoing_edges(self, tmp_path):
        """Test getting outgoing edges from a node."""
        db_path = tmp_path / "test.db"

        with Database(db_path, create=True) as db:
            with db.write() as txn:
                alice = txn.create_node(labels=["Person"])
                bob = txn.create_node(labels=["Person"])
                charlie = txn.create_node(labels=["Person"])

                txn.create_edge(alice.id, bob.id, "KNOWS")
                txn.create_edge(alice.id, charlie.id, "LIKES")
                alice_id = alice.id
                bob_id = bob.id
                charlie_id = charlie.id
                txn.commit()

            with db.read() as txn:
                edges = txn.get_outgoing_edges(alice_id)
                assert len(edges) == 2

                # Check edge details
                targets = {e.target_id for e in edges}
                assert bob_id in targets
                assert charlie_id in targets

                edge_types = {e.edge_type for e in edges}
                assert "KNOWS" in edge_types
                assert "LIKES" in edge_types

                # All edges should have alice as source
                for edge in edges:
                    assert edge.id > 0
                    assert edge.source_id == alice_id

    def test_get_incoming_edges(self, tmp_path):
        """Test getting incoming edges to a node."""
        db_path = tmp_path / "test.db"

        with Database(db_path, create=True) as db:
            with db.write() as txn:
                alice = txn.create_node(labels=["Person"])
                bob = txn.create_node(labels=["Person"])
                charlie = txn.create_node(labels=["Person"])

                txn.create_edge(alice.id, charlie.id, "KNOWS")
                txn.create_edge(bob.id, charlie.id, "LIKES")
                alice_id = alice.id
                bob_id = bob.id
                charlie_id = charlie.id
                txn.commit()

            with db.read() as txn:
                edges = txn.get_incoming_edges(charlie_id)
                assert len(edges) == 2

                # Check edge details
                sources = {e.source_id for e in edges}
                assert alice_id in sources
                assert bob_id in sources

                edge_types = {e.edge_type for e in edges}
                assert "KNOWS" in edge_types
                assert "LIKES" in edge_types

                # All edges should have charlie as target
                for edge in edges:
                    assert edge.id > 0
                    assert edge.target_id == charlie_id

    def test_get_edges_by_type_with_limit(self, tmp_path):
        """Test typed edge traversal with limits."""
        db_path = tmp_path / "test.db"

        with Database(db_path, create=True) as db:
            with db.write() as txn:
                alice = txn.create_node(labels=["Person"])
                bob = txn.create_node(labels=["Person"])
                charlie = txn.create_node(labels=["Person"])
                dana = txn.create_node(labels=["Person"])

                txn.create_edge(alice.id, bob.id, "KNOWS")
                txn.create_edge(alice.id, charlie.id, "KNOWS")
                txn.create_edge(alice.id, dana.id, "LIKES")
                txn.create_edge(bob.id, alice.id, "KNOWS")
                alice_id = alice.id
                bob_id = bob.id
                charlie_id = charlie.id
                txn.commit()

            with db.read() as txn:
                outgoing = txn.get_outgoing_edges_by_type(alice_id, "KNOWS")
                assert len(outgoing) == 2
                assert {edge.target_id for edge in outgoing} == {bob_id, charlie_id}
                assert all(edge.edge_type == "KNOWS" for edge in outgoing)

                limited = txn.get_outgoing_edges_by_type(alice_id, "KNOWS", limit=1)
                assert len(limited) == 1

                incoming = txn.get_incoming_edges_by_type(alice_id, "KNOWS")
                assert len(incoming) == 1
                assert incoming[0].source_id == bob_id

                assert txn.get_outgoing_edges_by_type(alice_id, "MISSING") == []

    def test_get_edges_empty(self, tmp_path):
        """Test getting edges when none exist."""
        db_path = tmp_path / "test.db"

        with Database(db_path, create=True) as db:
            with db.write() as txn:
                node = txn.create_node(labels=["Person"])
                node_id = node.id
                txn.commit()

            with db.read() as txn:
                outgoing = txn.get_outgoing_edges(node_id)
                incoming = txn.get_incoming_edges(node_id)
                assert len(outgoing) == 0
                assert len(incoming) == 0

    def test_parallel_edges_same_type_are_distinct_and_delete_one_at_a_time(self, tmp_path):
        """Parallel edges with identical triplets should both exist and delete incrementally."""
        db_path = tmp_path / "test.db"

        with Database(db_path, create=True) as db:
            with db.write() as txn:
                alice = txn.create_node(labels=["Person"])
                bob = txn.create_node(labels=["Person"])
                e1 = txn.create_edge(alice.id, bob.id, "KNOWS")
                e2 = txn.create_edge(alice.id, bob.id, "KNOWS")
                alice_id = alice.id
                bob_id = bob.id
                assert e1.id != e2.id
                txn.commit()

            with db.read() as txn:
                edges = txn.get_outgoing_edges(alice_id)
                parallel = [e for e in edges if e.target_id == bob_id and e.edge_type == "KNOWS"]
                assert len(parallel) == 2

            with db.write() as txn:
                txn.delete_edge(alice_id, bob_id, "KNOWS")
                txn.commit()

            with db.read() as txn:
                edges = txn.get_outgoing_edges(alice_id)
                parallel = [e for e in edges if e.target_id == bob_id and e.edge_type == "KNOWS"]
                assert len(parallel) == 1

            with db.write() as txn:
                txn.delete_edge(alice_id, bob_id, "KNOWS")
                txn.commit()

            with db.read() as txn:
                edges = txn.get_outgoing_edges(alice_id)
                parallel = [e for e in edges if e.target_id == bob_id and e.edge_type == "KNOWS"]
                assert len(parallel) == 0


class TestQueries:
    """Tests for Cypher query execution."""

    def test_simple_match_query(self, tmp_path):
        """Test a simple MATCH query."""
        db_path = tmp_path / "test.db"

        with Database(db_path, create=True) as db:
            # Create some data
            with db.write() as txn:
                txn.create_node(labels=["Person"])
                txn.create_node(labels=["Person"])
                txn.commit()

            # Query the data
            result = db.query("MATCH (n:Person) RETURN n")
            assert len(result) >= 2

    def test_query_with_properties(self, tmp_path):
        """Test query returning properties."""
        db_path = tmp_path / "test.db"

        with Database(db_path, create=True) as db:
            with db.write() as txn:
                txn.create_node(
                    labels=["Person"],
                    properties={"name": "Alice"},
                )
                txn.commit()

            result = db.query("MATCH (n:Person) RETURN n.name")
            rows = list(result)
            assert len(rows) >= 1

    def test_empty_result(self, tmp_path):
        """Test query with no results."""
        db_path = tmp_path / "test.db"

        with Database(db_path, create=True) as db:
            result = db.query("MATCH (n:NonexistentLabel) RETURN n")
            assert len(result) == 0

    def test_query_with_parameters(self, tmp_path):
        """Test query with bound parameters."""
        db_path = tmp_path / "test.db"

        with Database(db_path, create=True) as db:
            with db.write() as txn:
                txn.create_node(
                    labels=["Person"],
                    properties={"name": "Alice", "age": 30},
                )
                txn.create_node(
                    labels=["Person"],
                    properties={"name": "Bob", "age": 25},
                )
                txn.commit()

            # Query with string parameter
            result = db.query(
                "MATCH (n:Person) WHERE n.name = $name RETURN n.name",
                parameters={"name": "Alice"},
            )
            rows = list(result)
            assert len(rows) == 1
            # An unaliased RETURN item is named after the expression it projects.
            assert rows[0]["n.name"] == "Alice"

            # Query with integer parameter
            result = db.query(
                "MATCH (n:Person) WHERE n.age = $age RETURN n.name",
                parameters={"age": 25},
            )
            rows = list(result)
            assert len(rows) == 1
            assert rows[0]["n.name"] == "Bob"

    def test_query_with_nested_list_and_map_parameters(self, tmp_path):
        """Nested query parameters and result values should round-trip."""
        db_path = tmp_path / "test.db"

        with Database(db_path, create=True) as db:
            result = db.query(
                "UNWIND $items AS item RETURN item",
                parameters={"items": [1, {"city": "Portland", "tags": ["graph", "go"]}]},
            )

            rows = list(result)
            assert rows == [
                {"item": 1},
                {"item": {"city": "Portland", "tags": ["graph", "go"]}},
            ]

    def test_query_returns_nested_property_values(self, tmp_path):
        """Nested properties returned through query results should decode correctly."""
        db_path = tmp_path / "test.db"

        metadata = {"city": "Portland", "tags": ["graph", "zig"]}

        with Database(db_path, create=True) as db:
            with db.write() as txn:
                txn.create_node(labels=["Person"], properties={"metadata": metadata})
                txn.commit()

            result = db.query("MATCH (n:Person) RETURN n.metadata AS metadata")
            rows = list(result)
            assert len(rows) == 1
            assert rows[0]["metadata"] == metadata

    def test_query_result_iteration(self, tmp_path):
        """Test iterating over query results."""
        db_path = tmp_path / "test.db"

        with Database(db_path, create=True) as db:
            with db.write() as txn:
                for i in range(3):
                    txn.create_node(labels=["Item"])
                txn.commit()

            result = db.query("MATCH (n:Item) RETURN n")
            count = 0
            for row in result:
                count += 1
            assert count >= 3

    def test_query_parse_error_includes_diagnostics(self, tmp_path):
        """Parse failures surface query stage and source location."""
        db_path = tmp_path / "test.db"

        with Database(db_path, create=True) as db:
            with pytest.raises(LatticeQueryError) as exc_info:
                db.query("MATCH (n RETURN n")

            err = exc_info.value
            assert err.stage == "parse"
            assert err.location is not None
            assert err.location["line"] >= 1
            assert err.location["column"] >= 1
            assert err.location["length"] >= 1
            assert err.diagnostic_code is None

    def test_query_semantic_error_includes_diagnostic_code(self, tmp_path):
        """Semantic failures surface stage, code, and source location."""
        db_path = tmp_path / "test.db"

        with Database(db_path, create=True) as db:
            with pytest.raises(LatticeQueryError) as exc_info:
                db.query("MATCH (a)-[:REL*3..1]->(b) RETURN b")

            err = exc_info.value
            assert err.stage == "semantic"
            assert err.diagnostic_code is not None
            assert err.location is not None
            assert err.location["line"] >= 1
            assert err.location["column"] >= 1


class TestBatchInsert:
    """Tests for batch insert operations."""

    def test_batch_insert_vectors_basic(self, tmp_path):
        """Test bulk inserting vector-bearing nodes."""
        pytest.importorskip("numpy")
        import numpy as np

        db_path = tmp_path / "test.db"

        with Database(db_path, create=True, enable_vectors=True, vector_dimensions=4) as db:
            with db.write() as txn:
                vectors = np.array(
                    [[float(i + j) for j in range(4)] for i in range(10)],
                    dtype=np.float32,
                )
                node_ids = txn.batch_insert_vectors("Document", vectors)

                assert len(node_ids) == 10
                # All IDs should be unique and positive
                assert len(set(node_ids)) == 10
                for nid in node_ids:
                    assert nid > 0

                # Verify each node exists
                for nid in node_ids:
                    assert txn.node_exists(nid)

                txn.commit()

    def test_batch_insert_vectors_searchable(self, tmp_path):
        """Test that batch-inserted vectors are searchable."""
        pytest.importorskip("numpy")
        import numpy as np

        db_path = tmp_path / "test.db"

        with Database(db_path, create=True, enable_vectors=True, vector_dimensions=4) as db:
            with db.write() as txn:
                vectors = np.array(
                    [
                        [1.0, 0.0, 0.0, 0.0],
                        [0.0, 1.0, 0.0, 0.0],
                        [0.0, 0.0, 1.0, 0.0],
                        [0.0, 0.0, 0.0, 1.0],
                        [0.9, 0.1, 0.0, 0.0],
                    ],
                    dtype=np.float32,
                )
                node_ids = txn.batch_insert_vectors("Document", vectors)
                assert len(node_ids) == 5
                txn.commit()

            # Search for vectors similar to [1.0, 0.0, 0.0, 0.0]
            query = np.array([1.0, 0.0, 0.0, 0.0], dtype=np.float32)
            results = db.vector_search(query, k=2)

            assert len(results) >= 2
            # First result should be node_ids[0] (exact match)
            assert results[0].node_id == node_ids[0]

    def test_batch_insert_empty(self, tmp_path):
        """Test batch inserting zero nodes."""
        pytest.importorskip("numpy")
        import numpy as np

        db_path = tmp_path / "test.db"

        with Database(db_path, create=True, enable_vectors=True, vector_dimensions=4) as db:
            with db.write() as txn:
                vectors = np.empty((0, 4), dtype=np.float32)
                node_ids = txn.batch_insert_vectors("Document", vectors)
                assert len(node_ids) == 0
                txn.commit()

    def test_batch_insert_alias_still_works(self, tmp_path):
        """Test compatibility alias for batch_insert_vectors."""
        pytest.importorskip("numpy")
        import numpy as np

        db_path = tmp_path / "test.db"

        with Database(db_path, create=True, enable_vectors=True, vector_dimensions=2) as db:
            with db.write() as txn:
                vectors = np.array(
                    [
                        [1.0, 0.0],
                        [0.0, 1.0],
                    ],
                    dtype=np.float32,
                )
                with pytest.deprecated_call(
                    match=r"Transaction\.batch_insert\(\.\.\.\) is deprecated; use batch_insert_vectors\(\.\.\.\)\."
                ):
                    node_ids = txn.batch_insert("Document", vectors)
                assert len(node_ids) == 2
                txn.commit()


class TestVectorOperations:
    """Tests for vector operations."""

    def test_enable_vector_alias_still_works(self, tmp_path):
        """Test compatibility alias for enable_vectors."""
        pytest.importorskip("numpy")
        import numpy as np

        db_path = tmp_path / "test.db"

        with pytest.deprecated_call(
            match=r"Database\(\.\.\., enable_vector=\.\.\.\) is deprecated; use enable_vectors=\.\.\.\."
        ):
            db = Database(db_path, create=True, enable_vector=True, vector_dimensions=2)

        with db:
            with db.write() as txn:
                node = txn.create_node(labels=["Doc"])
                txn.set_vector(node.id, "embedding", np.array([1.0, 0.0], dtype=np.float32))
                txn.commit()

    def test_set_vector(self, tmp_path):
        """Test setting a vector on a node."""
        pytest.importorskip("numpy")
        import numpy as np

        db_path = tmp_path / "test.db"

        # Must enable vector storage with correct dimensions
        with Database(db_path, create=True, enable_vectors=True, vector_dimensions=4) as db:
            with db.write() as txn:
                node = txn.create_node(labels=["Document"])
                vector = np.array([0.1, 0.2, 0.3, 0.4], dtype=np.float32)
                txn.set_vector(node.id, "embedding", vector)
                txn.commit()

    def test_get_and_remove_vector(self, tmp_path):
        """A node's vector reads back, and removing it takes it out of search."""
        pytest.importorskip("numpy")
        import numpy as np

        db_path = tmp_path / "test.db"
        with Database(db_path, create=True, enable_vectors=True, vector_dimensions=2) as db:
            with db.write() as txn:
                node = txn.create_node(labels=["Doc"])
                other = txn.create_node(labels=["Doc"])
                assert txn.get_vector(node.id) is None
                txn.set_vector(node.id, "embedding", np.array([3.0, 4.0], dtype=np.float32))
                txn.set_vector(other.id, "embedding", np.array([0.0, 1.0], dtype=np.float32))
                # Uncommitted: as written.
                np.testing.assert_allclose(txn.get_vector(node.id), [3.0, 4.0])
                txn.commit()

            with db.read() as txn:
                # Committed, under the default cosine metric: normalised.
                vector = txn.get_vector(node.id, "embedding")
                assert vector is not None
                assert vector.dtype == np.float32
                np.testing.assert_allclose(vector, [0.6, 0.8], rtol=1e-6)
                with pytest.raises(LatticeNotFoundError):
                    txn.get_vector(node.id + 1000)
                with pytest.raises(LatticeUnsupportedError):
                    txn.get_vector(node.id, "title_vec")
                with pytest.raises(RuntimeError):
                    txn.remove_vector(node.id)

            with db.write() as txn:
                txn.remove_vector(node.id)
                assert txn.get_vector(node.id) is None
                # Removing a vector the node does not have does nothing.
                txn.remove_vector(node.id, "embedding")
                with pytest.raises(LatticeNotFoundError):
                    txn.remove_vector(node.id + 1000)
                txn.commit()

            query = np.array([3.0, 4.0], dtype=np.float32)
            assert [r.node_id for r in db.vector_search(query, k=10)] == [other.id]
            with db.read() as txn:
                assert txn.node_exists(node.id)
                assert txn.get_vector(node.id) is None

        # After reopening, the removal holds and the node can take a vector again.
        with Database(db_path) as db:
            with db.read() as txn:
                assert txn.get_vector(node.id) is None
            with db.write() as txn:
                txn.set_vector(node.id, "embedding", np.array([1.0, 0.0], dtype=np.float32))
                txn.commit()
            with db.read() as txn:
                np.testing.assert_allclose(txn.get_vector(node.id), [1.0, 0.0])

    def test_vector_calls_without_a_vector_index(self, tmp_path):
        """Without a vector index, writing or searching a vector is unsupported, not an I/O error."""
        pytest.importorskip("numpy")
        import numpy as np

        vector = np.array([1.0, 0.0], dtype=np.float32)
        db_path = tmp_path / "test.db"
        with Database(db_path, create=True) as db:
            with db.write() as txn:
                node = txn.create_node(labels=["Doc"])
                with pytest.raises(LatticeUnsupportedError, match="created without a vector index"):
                    txn.set_vector(node.id, "embedding", vector)
                with pytest.raises(LatticeUnsupportedError, match="created without a vector index"):
                    txn.batch_insert_vectors("Doc", np.array([[1.0, 0.0]], dtype=np.float32))
                # Another key is still refused for being another key.
                with pytest.raises(LatticeUnsupportedError) as other_key:
                    txn.set_vector(node.id, "title_vec", vector)
                assert "vector index" not in str(other_key.value)
                # Reading finds no vector and removing has nothing to remove.
                assert txn.get_vector(node.id) is None
                txn.remove_vector(node.id)
                with pytest.raises(LatticeUnsupportedError, match="created without a vector index"):
                    txn.vector_search(vector, k=1)
                txn.commit()
            with pytest.raises(LatticeUnsupportedError, match="created without a vector index") as err:
                db.vector_search(vector, k=1)
            assert err.value.code == -14
            with db.read() as txn:
                # The refused batch insert created nothing.
                assert not txn.node_exists(node.id + 1)

        # Opening it with vectors on adds the index.
        with Database(db_path, enable_vectors=True, vector_dimensions=2) as db:
            with db.write() as txn:
                txn.set_vector(node.id, "embedding", vector)
                txn.commit()
            assert [r.node_id for r in db.vector_search(vector, k=1)] == [node.id]

    def test_vector_search(self, tmp_path):
        """Test vector similarity search."""
        pytest.importorskip("numpy")
        import numpy as np

        db_path = tmp_path / "test.db"

        with Database(db_path, create=True, enable_vectors=True, vector_dimensions=4) as db:
            # Create nodes with vectors
            with db.write() as txn:
                node1 = txn.create_node(labels=["Document"])
                txn.set_property(node1.id, "name", "doc1")
                txn.set_vector(node1.id, "embedding", np.array([1.0, 0.0, 0.0, 0.0], dtype=np.float32))

                node2 = txn.create_node(labels=["Document"])
                txn.set_property(node2.id, "name", "doc2")
                txn.set_vector(node2.id, "embedding", np.array([0.9, 0.1, 0.0, 0.0], dtype=np.float32))

                node3 = txn.create_node(labels=["Document"])
                txn.set_property(node3.id, "name", "doc3")
                txn.set_vector(node3.id, "embedding", np.array([0.0, 0.0, 1.0, 0.0], dtype=np.float32))

                txn.commit()

            # Search for vectors similar to [1.0, 0.0, 0.0, 0.0]
            query = np.array([1.0, 0.0, 0.0, 0.0], dtype=np.float32)
            results = db.vector_search(query, k=2)

            # Should return at least 2 results
            assert len(results) >= 2

            # First result should be node1 (exact match)
            assert results[0].node_id == node1.id
            assert results[0].distance < 0.01  # Very close to 0

            # Second result should be node2 (close to query)
            assert results[1].node_id == node2.id

    def test_vector_search_empty(self, tmp_path):
        """Test vector search on empty database returns empty results."""
        pytest.importorskip("numpy")
        import numpy as np

        db_path = tmp_path / "test.db"

        with Database(db_path, create=True, enable_vectors=True, vector_dimensions=4) as db:
            query = np.array([1.0, 0.0, 0.0, 0.0], dtype=np.float32)
            results = db.vector_search(query, k=10)

            # Should return empty list
            assert len(results) == 0

    def test_query_with_vector_parameter(self, tmp_path):
        """Test Cypher query with vector parameter binding."""
        pytest.importorskip("numpy")
        import numpy as np

        db_path = tmp_path / "test.db"

        with Database(db_path, create=True, enable_vectors=True, vector_dimensions=4) as db:
            # Create nodes with vectors
            with db.write() as txn:
                node1 = txn.create_node(labels=["Document"])
                txn.set_property(node1.id, "name", "doc1")
                txn.set_vector(node1.id, "embedding", np.array([1.0, 0.0, 0.0, 0.0], dtype=np.float32))

                node2 = txn.create_node(labels=["Document"])
                txn.set_property(node2.id, "name", "doc2")
                txn.set_vector(node2.id, "embedding", np.array([0.0, 1.0, 0.0, 0.0], dtype=np.float32))

                txn.commit()

            # Query with vector parameter - this tests lattice_query_bind_vector
            query_vec = np.array([1.0, 0.0, 0.0, 0.0], dtype=np.float32)
            result = db.query(
                "MATCH (n:Document) RETURN n.name",
                parameters={"vec": query_vec}
            )

            # Should return results (the query doesn't use the vector yet,
            # but binding should succeed without error)
            rows = list(result)
            assert len(rows) == 2


class TestFtsOperations:
    """Tests for full-text search operations."""

    def test_fts_index_and_search(self, tmp_path):
        """Test indexing and searching text."""
        db_path = tmp_path / "test.db"

        with Database(db_path, create=True) as db:
            db.create_node_fts_index("Document", "text")
            # Create nodes; writing the property maintains the index
            with db.write() as txn:
                node1 = txn.create_node(labels=["Document"])
                txn.set_property(node1.id, "title", "Introduction to Machine Learning")
                txn.set_property(node1.id, "text", "Machine learning is a subset of artificial intelligence")

                node2 = txn.create_node(labels=["Document"])
                txn.set_property(node2.id, "title", "Deep Learning Guide")
                txn.set_property(node2.id, "text", "Deep learning uses neural networks for complex tasks")

                node3 = txn.create_node(labels=["Document"])
                txn.set_property(node3.id, "title", "Python Programming")
                txn.set_property(node3.id, "text", "Python is a popular programming language")

                txn.commit()

            # Search for "machine learning"
            results = db.fts_search("Document", "text", "machine learning", limit=10)

            # Should find at least one result
            assert len(results) >= 1

            # First result should be the machine learning document
            assert results[0].node_id == node1.id
            assert results[0].score > 0

    def test_fts_search_no_results(self, tmp_path):
        """Test FTS search with no matching documents."""
        db_path = tmp_path / "test.db"

        with Database(db_path, create=True) as db:
            db.create_node_fts_index("Document", "text")
            with db.write() as txn:
                node = txn.create_node(labels=["Document"])
                txn.set_property(node.id, "text", "The quick brown fox")
                txn.commit()

            # Search for something not in the index
            results = db.fts_search("Document", "text", "elephant zebra", limit=10)

            # Should return empty list
            assert len(results) == 0

    def test_fts_search_empty_database(self, tmp_path):
        """Test FTS search on empty database."""
        db_path = tmp_path / "test.db"

        with Database(db_path, create=True) as db:
            db.create_node_fts_index("Document", "text")
            results = db.fts_search("Document", "text", "anything", limit=10)

            # Should return empty list
            assert len(results) == 0


class TestFtsFuzzyOperations:
    """Tests for fuzzy full-text search operations."""

    def test_fts_search_fuzzy_finds_typos(self, tmp_path):
        """Test that fuzzy search finds documents despite typos in query."""
        db_path = tmp_path / "test.db"

        with Database(db_path, create=True) as db:
            db.create_node_fts_index("Document", "text")
            with db.write() as txn:
                node1 = txn.create_node(labels=["Document"])
                txn.set_property(node1.id, "text", "Machine learning is a subset of artificial intelligence")

                node2 = txn.create_node(labels=["Document"])
                txn.set_property(node2.id, "text", "Python is a popular programming language")
                txn.commit()

            # Search with typos: "machne lerning" instead of "machine learning"
            results = db.fts_search_fuzzy("Document", "text", "machne lerning", limit=10)

            # Should find the machine learning document
            assert len(results) >= 1
            assert results[0].node_id == node1.id
            assert results[0].score > 0

    def test_fts_search_fuzzy_respects_distance(self, tmp_path):
        """Test that fuzzy search respects max_distance parameter."""
        db_path = tmp_path / "test.db"

        with Database(db_path, create=True) as db:
            db.create_node_fts_index("Document", "text")
            with db.write() as txn:
                node1 = txn.create_node(labels=["Document"])
                txn.set_property(node1.id, "text", "Machine learning is a powerful technology")
                txn.commit()

            # With max_distance=1, a 2-edit typo should not match
            results_tight = db.fts_search_fuzzy(
                "Document", "text", "machne", limit=10, max_distance=1
            )

            # With default distance (2), it should match
            results_loose = db.fts_search_fuzzy(
                "Document", "text", "machne", limit=10, max_distance=2
            )

            # Loose should find at least as many results as tight
            assert len(results_loose) >= len(results_tight)


class TestTransactionScopedVisibility:
    """Regression tests for transaction-scoped read/query/search visibility."""

    def test_uncommitted_graph_changes_are_hidden_from_other_transactions(self, tmp_path):
        """A reader should not observe another transaction's staged graph/query changes."""
        db_path = tmp_path / "test.db"

        with Database(db_path, create=True) as db:
            with db.write() as seed:
                company = seed.create_node(labels=["Company"])
                seed.commit()

            with db.write() as writer:
                with db.read() as reader:
                    alice = writer.create_node(
                        labels=["Person"],
                        properties={"name": "Alice"},
                    )
                    writer.create_edge(alice.id, company.id, "WORKS_AT")

                    assert writer.node_exists(alice.id) is True
                    assert writer.get_property(alice.id, "name") == "Alice"
                    assert writer.get_nodes_by_label("Person") == [alice.id]
                    assert len(writer.get_incoming_edges(company.id)) == 1

                    writer_rows = list(writer.query("MATCH (n:Person) RETURN count(n)"))
                    assert len(writer_rows) == 1
                    assert next(iter(writer_rows[0].values())) == 1

                    assert reader.node_exists(alice.id) is False
                    assert reader.get_nodes_by_label("Person") == []
                    assert reader.get_incoming_edges(company.id) == []

                    reader_rows = list(reader.query("MATCH (n:Person) RETURN count(n)"))
                    assert len(reader_rows) == 1
                    assert next(iter(reader_rows[0].values())) == 0

                    assert db.get_nodes_by_label("Person") == []
                    public_rows = list(db.query("MATCH (n:Person) RETURN count(n)"))
                    assert len(public_rows) == 1
                    assert next(iter(public_rows[0].values())) == 0

                    writer.commit()

                    assert reader.node_exists(alice.id) is False
                    stale_rows = list(reader.query("MATCH (n:Person) RETURN count(n)"))
                    assert len(stale_rows) == 1
                    assert next(iter(stale_rows[0].values())) == 0

            with db.read() as after_commit:
                assert after_commit.node_exists(alice.id) is True
                assert after_commit.get_nodes_by_label("Person") == [alice.id]
                after_rows = list(after_commit.query("MATCH (n:Person) RETURN count(n)"))
                assert len(after_rows) == 1
                assert next(iter(after_rows[0].values())) == 1

    def test_uncommitted_vector_and_fts_changes_are_hidden_from_other_transactions(self, tmp_path):
        """A reader should not observe another transaction's staged vector/FTS changes."""
        db_path = tmp_path / "test.db"

        import numpy as np

        query_vec = np.array([1.0, 0.0, 0.0, 0.0], dtype=np.float32)

        with Database(db_path, create=True, enable_vectors=True, vector_dimensions=4) as db:
            db.create_node_fts_index("Document", "text")
            with db.write() as writer:
                with db.read() as reader:
                    doc = writer.create_node(labels=["Document"])
                    writer.set_vector(doc.id, "embedding", query_vec)
                    writer.set_property(doc.id, "text", "machine learning systems")

                    writer_vector = writer.vector_search(query_vec, k=5)
                    assert len(writer_vector) == 1
                    assert writer_vector[0].node_id == doc.id

                    writer_fts = writer.fts_search("Document", "text", "machine learning", limit=5)
                    assert len(writer_fts) == 1
                    assert writer_fts[0].node_id == doc.id

                    assert reader.vector_search(query_vec, k=5) == []
                    assert reader.fts_search("Document", "text", "machine learning", limit=5) == []
                    assert db.vector_search(query_vec, k=5) == []
                    assert db.fts_search("Document", "text", "machine learning", limit=5) == []

                    writer.commit()

                    assert reader.vector_search(query_vec, k=5) == []
                    assert reader.fts_search("Document", "text", "machine learning", limit=5) == []

            with db.read() as after_commit:
                after_vector = after_commit.vector_search(query_vec, k=5)
                assert len(after_vector) == 1
                assert after_vector[0].node_id == doc.id

                after_fts = after_commit.fts_search("Document", "text", "machine learning", limit=5)
                assert len(after_fts) == 1
                assert after_fts[0].node_id == doc.id


class TestUtilities:
    """Tests for utility functions."""

    def test_version(self):
        """Test version() returns a version string."""
        from latticedb import version

        ver = version()
        assert isinstance(ver, str)
        assert len(ver) > 0
        # Should be in semver format (e.g., "0.1.0")
        parts = ver.split(".")
        assert len(parts) >= 2

    def test_node_exists(self, tmp_path):
        """Test node_exists() method."""
        db_path = tmp_path / "test.db"

        with Database(db_path, create=True) as db:
            with db.write() as txn:
                # Create a node
                node = txn.create_node(labels=["Person"])

                # Node should exist
                assert txn.node_exists(node.id) is True

                # Non-existent node should not exist
                assert txn.node_exists(999999) is False

                txn.commit()

            # Check in read transaction too
            with db.read() as txn:
                assert txn.node_exists(node.id) is True
                assert txn.node_exists(999999) is False

    def test_node_exists_after_delete(self, tmp_path):
        """Test node_exists() returns False after node deletion."""
        db_path = tmp_path / "test.db"

        with Database(db_path, create=True) as db:
            with db.write() as txn:
                node = txn.create_node(labels=["Person"])
                node_id = node.id
                txn.commit()

            with db.write() as txn:
                # Node should exist before deletion
                assert txn.node_exists(node_id) is True

                # Delete the node
                txn.delete_node(node_id)

                # Node should not exist after deletion
                assert txn.node_exists(node_id) is False

                txn.commit()


class TestQueryCache:
    """Tests for query cache management APIs."""

    def test_cache_clear_succeeds_on_empty_cache(self, tmp_path):
        """cache_clear() should be safe even before any query execution."""
        db_path = tmp_path / "test.db"

        with Database(db_path, create=True) as db:
            db.cache_clear()

    def test_cache_stats_starts_empty(self, tmp_path):
        """cache_stats() should return valid zero-initialized counters."""
        db_path = tmp_path / "test.db"

        with Database(db_path, create=True) as db:
            stats = db.cache_stats()
            assert set(stats.keys()) == {"entries", "hits", "misses"}
            assert stats["entries"] == 0
            assert stats["hits"] == 0
            assert stats["misses"] == 0

    def test_cache_stats_reflects_query_usage_and_clear(self, tmp_path):
        """Running identical queries should increase hits after the first miss."""
        db_path = tmp_path / "test.db"

        with Database(db_path, create=True) as db:
            with db.write() as txn:
                txn.create_node(labels=["Person"], properties={"name": "Alice"})
                txn.commit()

            db.query("MATCH (n:Person) RETURN n")
            stats_after_first = db.cache_stats()
            assert stats_after_first["misses"] >= 1

            db.query("MATCH (n:Person) RETURN n")
            stats_after_second = db.cache_stats()
            assert stats_after_second["hits"] > stats_after_first["hits"]

            db.cache_clear()
            stats_after_clear = db.cache_stats()
            assert stats_after_clear["entries"] == 0


class TestStreams:
    def test_publish_read_offsets_trim_and_changes(self, tmp_path):
        db_path = tmp_path / "streams.lattice"

        with Database(db_path, create=True) as db:
            with db.write() as txn:
                assert txn.publish_stream_get_sequence("events", {"id": 1}, kind="created") == 1
                assert txn.publish_stream_get_sequence("events", "second") == 2
                node = txn.create_node(labels=["Person"], properties={"name": "Ada"})
                txn.commit()

            records = db.read_stream("events")
            assert [record.sequence for record in records] == [1, 2]
            assert records[0].kind == "created"
            assert records[0].payload == {"id": 1}
            assert records[1].kind == "message"
            assert records[1].payload == "second"

            with db.write() as txn:
                txn.set_stream_offset("events", "consumer-a", 2)
                txn.trim_stream("events", 1)
                txn.commit()

            assert db.get_stream_offset("events", "consumer-a") == 2
            assert [record.sequence for record in db.read_stream("events")] == [2]

            changes = db.changes()
            assert any(record.kind == "node.insert" for record in changes)
            assert any(
                record.kind == "node.property_set"
                and record.payload["node_id"] == node.id
                and record.payload["key"] == "name"
                for record in changes
            )

    def test_rollback_keeps_stream_records_hidden(self, tmp_path):
        db_path = tmp_path / "stream_rollback.lattice"

        with Database(db_path, create=True) as db:
            with db.write() as txn:
                assert txn.publish_stream_get_sequence("events", "hidden") == 1
                txn.rollback()

            assert db.read_stream("events") == []

            with db.write() as txn:
                assert txn.publish_stream_get_sequence("events", "visible") == 1
                txn.commit()

            assert [record.sequence for record in db.read_stream("events")] == [1]

    def test_enable_wal_false_still_publishes_streams(self, tmp_path):
        db_path = tmp_path / "stream_no_wal.lattice"

        with Database(db_path, create=True, enable_wal=False) as db:
            with db.write() as txn:
                txn.publish_stream("events", "visible")
                txn.commit()

            assert [record.payload for record in db.read_stream("events")] == ["visible"]


class TestPropertyIndexes:
    def test_explicit_node_and_edge_property_indexes(self, tmp_path):
        db_path = tmp_path / "property-indexes.db"
        with Database(db_path, create=True) as db:
            with db.write() as txn:
                alice = txn.create_node(
                    labels=["Person"], properties={"email": "alice@example.com"}
                )
                bob = txn.create_node(
                    labels=["Person"], properties={"email": "bob@example.com"}
                )
                edge = txn.create_edge(
                    alice.id, bob.id, "KNOWS", properties={"since": 2024}
                )
                txn.commit()

            with db.read() as txn:
                with pytest.raises(LatticeUnsupportedError):
                    txn.find_nodes_by_label_property(
                        "Person", "email", "alice@example.com"
                    )

            db.create_node_property_index("Person", "email")
            db.create_edge_property_index("KNOWS", "since")

            with db.read() as txn:
                assert txn.find_nodes_by_label_property(
                    "Person", "email", "alice@example.com"
                ) == [alice.id]
                assert txn.find_edges_by_type_property("KNOWS", "since", 2024) == [edge.id]

            with db.write() as txn:
                txn.set_property(bob.id, "email", "alice@example.com")
                assert txn.find_nodes_by_label_property(
                    "Person", "email", "alice@example.com"
                ) == [alice.id, bob.id]
                txn.commit()

            db.drop_node_property_index("Person", "email")
            with db.read() as txn:
                with pytest.raises(LatticeUnsupportedError):
                    txn.find_nodes_by_label_property(
                        "Person", "email", "alice@example.com"
                    )


class TestQueryTransactionMode:
    """db.query() picks its transaction mode from the query itself."""

    def test_query_runs_writes_and_persists_them(self, tmp_path):
        db_path = tmp_path / "test.db"

        with Database(db_path, create=True) as db:
            db.query('CREATE (n:A {v: 1})')
            assert db.query("MATCH (n:A) RETURN n.v")._rows == [{"n.v": 1}]

            db.query("MATCH (n:A) SET n.v = 42")
            assert db.query("MATCH (n:A) RETURN n.v")._rows == [{"n.v": 42}]

            db.query('MERGE (m:B {k: "x"})')
            assert db.query("MATCH (m:B) RETURN m.k")._rows == [{"m.k": "x"}]

        # A write run through query() has to commit, not roll back with the
        # read-only path it used to share.
        with Database(db_path) as db:
            assert db.query("MATCH (n:A) RETURN n.v")._rows == [{"n.v": 42}]

    def test_reads_do_not_take_the_writer_slot(self, tmp_path):
        db_path = tmp_path / "test.db"

        with Database(db_path, create=True) as db:
            db.query('CREATE (n:A {v: 1})')

            with db.write() as txn:
                txn.create_node(labels=["Z"], properties={})

                # A read must not need the writer, so an open write transaction
                # cannot block it.
                assert db.query("MATCH (n:A) RETURN n.v")._rows == [{"n.v": 1}]

                # A write does need it, and there is only one.
                with pytest.raises(LatticeLockTimeoutError):
                    db.query("CREATE (n:B)")

                txn.commit()

    def test_failed_write_leaves_nothing_behind(self, tmp_path):
        db_path = tmp_path / "test.db"

        with Database(db_path, create=True) as db:
            before = db.query("MATCH (n) RETURN count(n)")._rows[0]["count(n)"]

            with pytest.raises(LatticeQueryError):
                db.query("CREATE (n:C) SET n.x = 1/0")

            after = db.query("MATCH (n) RETURN count(n)")._rows[0]["count(n)"]
            assert before == after

    def test_failed_commit_rolls_back_and_frees_the_writer(self, tmp_path, monkeypatch):
        from latticedb._bindings import LATTICE_ERROR_IO, get_lib

        db_path = tmp_path / "test.db"
        lib = get_lib()

        with Database(db_path, create=True) as db:
            # A commit that fails leaves the transaction open on the C side.
            # Stand in for an I/O failure: report it without committing.
            monkeypatch.setattr(lib._lib, "lattice_commit", lambda txn: LATTICE_ERROR_IO)
            with pytest.raises(LatticeError):
                db.query("CREATE (n:Lost)")
            monkeypatch.undo()

            # Had query() dropped that transaction, it would still hold the
            # single writer slot and this would fail with LOCK_TIMEOUT.
            db.query("CREATE (n:Kept)")
            assert db.query("MATCH (n:Lost) RETURN count(n)")._rows[0]["count(n)"] == 0
            assert db.query("MATCH (n:Kept) RETURN count(n)")._rows[0]["count(n)"] == 1


    def test_get_node_frees_an_empty_label_string(self, tmp_path, monkeypatch):
        from latticedb._bindings import get_lib

        lib = get_lib()
        real_free = lib._lib.lattice_free_string
        freed = []

        def counting_free(ptr):
            freed.append(1)
            real_free(ptr)

        with Database(tmp_path / "test.db", create=True) as db:
            with db.write() as txn:
                node = txn.create_node(labels=[])
                monkeypatch.setattr(lib._lib, "lattice_free_string", counting_free)
                fetched = txn.get_node(node.id)
                monkeypatch.undo()
                txn.commit()
            assert fetched is not None
            assert fetched.labels == []
            assert freed == [1]

    def test_integers_outside_64_bits_are_rejected(self, tmp_path):
        with Database(tmp_path / "test.db", create=True) as db:
            for too_big in (2**63, -(2**63) - 1, 2**64):
                with pytest.raises(OverflowError):
                    db.query("CREATE (n:Big {v: $v})", parameters={"v": too_big})
            # The edges of the range still go through unchanged.
            assert db.query("MATCH (n:Big) RETURN count(n)")._rows[0]["count(n)"] == 0
            for edge in (2**63 - 1, -(2**63)):
                rows = db.query(
                    "CREATE (n:Edge {v: $v}) RETURN n.v AS v", parameters={"v": edge}
                )._rows
                assert rows[0]["v"] == edge


class TestEdgeFtsOperations:
    """Full-text search over relationship properties."""

    def test_edge_fts_index_and_cypher_search(self, tmp_path):
        """A relationship property is searchable through its declared index."""
        db_path = tmp_path / "edge_fts.db"

        with Database(db_path, create=True) as db:
            db.create_edge_fts_index("REVIEWED", "note")
            assert db.has_edge_fts_index("REVIEWED", "note")

            with db.write() as txn:
                alice = txn.create_node(labels=["Person"], properties={"name": "Alice"})
                paper = txn.create_node(labels=["Paper"], properties={"title": "Attention"})
                other = txn.create_node(labels=["Paper"], properties={"title": "Sourdough"})
                good = txn.create_edge(alice.id, paper.id, "REVIEWED")
                weak = txn.create_edge(alice.id, other.id, "REVIEWED")
                txn.set_edge_property(good.id, "note", "thorough and well argued")
                txn.set_edge_property(weak.id, "note", "mostly about bread")
                txn.commit()

            result = db.query(
                "MATCH (a:Person)-[x:REVIEWED]->(p:Paper) "
                "WHERE x.note @@ 'thorough' RETURN p.title AS t"
            )
            titles = [row["t"] for row in result]
            assert titles == ["Attention"]


class TestPackedQueryAndParallelReaders:
    """Packed LPR1 batch query FFI and concurrent multi-thread reader execution."""

    def test_packed_query_decodes_all_types_and_diagnostics(self, tmp_path):
        import ctypes
        import numpy as np
        from latticedb._bindings import (
            LatticeQueryParam,
            check_packed_result_error,
            decode_packed_result,
            get_lib,
            python_to_value,
        )

        db_path = tmp_path / "packed_query.db"
        lib = get_lib()
        assert lib._has_packed_query

        with Database(db_path, create=True, enable_vectors=True, vector_dimensions=3) as db:
            vec = np.array([1.0, 0.0, 0.0], dtype=np.float32)
            res = db.query(
                "CREATE (n:Item {name: $name, raw: $raw, score: $score, ok: $ok, embedding: $vec}) "
                "RETURN n, n.name AS name, n.raw AS raw, n.score AS score, n.ok AS ok, "
                "n.embedding AS emb, [1, 'two', null] AS lst, {a: 7, b: true} AS mp, null AS nil",
                parameters={
                    "name": "alpha",
                    "raw": b"\x00\x01\xfe",
                    "score": 2.5,
                    "ok": True,
                    "vec": vec,
                },
            )
            assert len(res) == 1
            row = res._rows[0]
            assert isinstance(row["n"], int)
            assert row["name"] == "alpha"
            assert row["raw"] == b"\x00\x01\xfe"
            assert row["score"] == 2.5
            assert row["ok"] is True
            assert np.allclose(row["emb"], vec, atol=1e-6)
            assert row["lst"] == [1, "two", None]
            assert row["mp"] == {"a": 7, "b": True}
            assert row["nil"] is None

            # Direct one-shot lattice_database_query_packed call + parse diagnostic check
            cypher = b"MATCH (n:Item {name: $target}) RETURN n.score AS s"
            params = (LatticeQueryParam * 1)()
            params[0].name = b"target"
            refs = python_to_value("alpha", params[0].value)
            packed = ctypes.c_void_p()
            try:
                code = lib._lib.lattice_database_query_packed(
                    db._handle, cypher, len(cypher), params, 1, ctypes.byref(packed)
                )
                check_packed_result_error(code, packed)
                cols, rows = decode_packed_result(packed, lib)
                assert cols == ["s"]
                assert rows == [{"s": 2.5}]
            finally:
                del refs
                if packed.value:
                    lib._lib.lattice_packed_result_free(packed)

            bad = b"MATCH (n RETURN n"
            bad_packed = ctypes.c_void_p()
            try:
                bad_code = lib._lib.lattice_database_query_packed(
                    db._handle, bad, len(bad), None, 0, ctypes.byref(bad_packed)
                )
                with pytest.raises(LatticeQueryError) as exc_info:
                    check_packed_result_error(bad_code, bad_packed)
                assert exc_info.value.stage == "parse"
                assert exc_info.value.location is not None
            finally:
                if bad_packed.value:
                    lib._lib.lattice_packed_result_free(bad_packed)

    def test_parallel_reader_threads_execute_concurrent_queries(self, tmp_path):
        import threading

        db_path = tmp_path / "parallel_readers.db"
        with Database(db_path, create=True) as db:
            with db.write() as txn:
                for i in range(50):
                    txn.create_node(labels=["Row"], properties={"idx": i, "tag": f"t{i % 5}"})
                txn.commit()

            errors = []

            def worker(tid: int) -> None:
                try:
                    for step in range(25):
                        tag = f"t{(tid + step) % 5}"
                        res = db.query(
                            "MATCH (r:Row {tag: $tag}) RETURN count(r) AS c",
                            parameters={"tag": tag},
                        )
                        if res._rows[0]["c"] != 10:
                            errors.append(f"unexpected count {res._rows[0]['c']}")
                            return
                except Exception as exc:  # pragma: no cover
                    errors.append(repr(exc))

            threads = [threading.Thread(target=worker, args=(t,)) for t in range(6)]
            for th in threads:
                th.start()
            for th in threads:
                th.join()

            assert errors == []

    def test_batch_insert_nodes_roundtrip_and_rollback(self, tmp_path):
        db_path = tmp_path / "batch_nodes.db"
        with Database(db_path, create=True) as db:
            with db.read() as ro_txn:
                with pytest.raises(RuntimeError, match="read-only"):
                    ro_txn.batch_insert_nodes([{"labels": ["Person"]}])

            with db.write() as txn:
                assert txn.batch_insert_nodes([]) == []

                specs = [
                    {
                        "labels": ["Person", "Admin"],
                        "properties": {
                            "uid": 1,
                            "name": "Alice",
                            "tags": ["core", "ops"],
                            "meta": {"tier": 1},
                            "omitted": None,
                        },
                    },
                    {
                        "labels": ["Person"],
                        "properties": {"uid": 2, "name": "Bob", "active": True},
                    },
                    {},
                ]
                for idx in range(3, 103):
                    specs.append(
                        {
                            "labels": ["Person"],
                            "properties": {"uid": idx, "name": f"user_{idx}"},
                        }
                    )

                ids = txn.batch_insert_nodes(specs)
                assert len(ids) == 103
                assert ids == sorted(ids)
                txn.commit()

            with db.read() as txn:
                alice = txn.get_node(ids[0])
                assert alice is not None
                assert alice.labels == ["Person", "Admin"]
                assert alice.properties == {
                    "uid": 1,
                    "name": "Alice",
                    "tags": ["core", "ops"],
                    "meta": {"tier": 1},
                }

                unlabeled = txn.get_node(ids[2])
                assert unlabeled is not None
                assert unlabeled.labels == []
                assert unlabeled.properties == {}

                persons = txn.get_nodes_by_label("Person")
                assert len(persons) == 102

            with db.write() as abort_txn:
                rolled_ids = abort_txn.batch_insert_nodes(
                    [{"labels": ["Person"], "properties": {"uid": 999}}]
                )
                abort_txn.rollback()

            with db.read() as txn:
                assert txn.get_node(rolled_ids[0]) is None
                assert len(txn.get_nodes_by_label("Person")) == 102
