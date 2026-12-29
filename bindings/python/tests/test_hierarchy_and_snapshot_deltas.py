"""Tests for multi-level Leiden community hierarchy and incremental snapshot deltas."""

from __future__ import annotations

from pathlib import Path

import pytest

from latticedb import (
    Database,
    HierarchyStats,
    LatticeInvalidArgError,
    LatticeNotFoundError,
    SnapshotDeltaInfo,
    deserialize,
    library_available,
)

pytestmark = pytest.mark.skipif(
    not library_available(),
    reason="Native library not found - build with 'zig build' first",
)


def _seed_two_cluster_graph(db: Database) -> None:
    """Populate two densely connected clusters linked by a single weak bridge edge."""
    db.create_node_fts_index("Service", "name")
    db.create_node_fts_index("Service", "description")

    auth_specs = [
        ("AuthService", "Handles OAuth2 login flows and JWT token issuance"),
        ("TokenValidator", "Verifies cryptographic signatures and expiry claims"),
        ("JwtSigner", "Rotates asymmetric Ed25519 signing keys"),
        ("OAuthGateway", "Federates OIDC identity providers and callback endpoints"),
        ("MfaChallenge", "Issues TOTP and WebAuthn second-factor challenges"),
    ]
    storage_specs = [
        ("PageManager", "Allocates 4 KB pages and maintains free-space bitmaps"),
        ("BufferPool", "Caches hot B+Tree and HNSW pages in pinned memory frames"),
        ("WalWriter", "Appends CRC32C-protected redo log frames on commit"),
        ("Checkpointer", "Flushes dirty WAL frames back into the primary database file"),
        ("SnapshotDelta", "Computes incremental LSM1 manifests and LSD1 page deltas"),
    ]

    with db.write() as txn:
        auth_ids = [
            txn.create_node(
                labels=["Service"],
                properties={"name": name, "description": desc},
            ).id
            for name, desc in auth_specs
        ]
        storage_ids = [
            txn.create_node(
                labels=["Service"],
                properties={"name": name, "description": desc},
            ).id
            for name, desc in storage_specs
        ]

        for cluster in (auth_ids, storage_ids):
            for i, src in enumerate(cluster):
                for dst in cluster[i + 1 :]:
                    txn.create_edge(src, dst, "CALLS")
                    txn.create_edge(dst, src, "CALLS")

        # Single cross-cluster link so modularity strictly splits the two clusters
        txn.create_edge(auth_ids[0], storage_ids[0], "CALLS")
        txn.commit()


class TestCommunityHierarchy:
    def test_empty_graph_refresh_hierarchy(self) -> None:
        with Database(":memory:") as db:
            stats = db.refresh_hierarchy()
            assert isinstance(stats, HierarchyStats)
            assert stats.levels_built == 0
            assert stats.communities_created == 0
            assert stats.communities_updated == 0
            assert stats.communities_unchanged == 0
            assert stats.communities_removed == 0
            assert stats.modularity == 0.0

    def test_refresh_hierarchy_summaries_incremental_and_global_graphrag(self) -> None:
        with Database(":memory:") as db:
            _seed_two_cluster_graph(db)

            stats1 = db.refresh_hierarchy(
                levels=2,
                base_resolution=1.0,
                resolution_scale=0.35,
                label="Service",
                relationship_type="CALLS",
                summary_max_entities=5,
                incremental=True,
            )
            assert stats1.levels_built == 2
            assert stats1.communities_created >= 2
            assert stats1.communities_updated == 0
            assert stats1.communities_unchanged == 0
            assert stats1.communities_removed == 0
            assert stats1.modularity > 0.0

            comm_ids = db.get_nodes_by_label("Community")
            assert len(comm_ids) == stats1.communities_created

            # Attach custom summaries via Database.set_community_summary and Transaction
            auth_theme = (
                "Identity & Zero-Trust Authentication subsystem coordinating OAuth2, "
                "OIDC callbacks, Ed25519 JWT signing, and WebAuthn MFA."
            )
            storage_theme = (
                "ACID Storage & Incremental Snapshot engine managing 4 KB pages, "
                "WAL checkpointing, and LSD1 delta replication."
            )
            db.set_community_summary(comm_ids[0], auth_theme)

            if len(comm_ids) > 1:
                with db.write() as txn:
                    txn.set_community_summary(comm_ids[1], storage_theme)
                    txn.commit()

            with db.read() as rtxn:
                c0 = rtxn.get_node(comm_ids[0])
                assert c0 is not None
                assert c0.properties["summary"] == auth_theme
                assert c0.properties["dirty"] is False
                assert isinstance(c0.properties["summarized_at"], int)

                with pytest.raises(RuntimeError):
                    rtxn.set_community_summary(comm_ids[0], "should fail in read-only txn")

            with pytest.raises(LatticeNotFoundError):
                db.set_community_summary(999_999_999, "non-existent community")

            # Incremental refresh with no graph mutations preserves all communities & summaries
            stats2 = db.refresh_hierarchy(
                levels=2,
                base_resolution=1.0,
                resolution_scale=0.35,
                label="Service",
                relationship_type="CALLS",
                incremental=True,
            )
            assert stats2.communities_created == 0
            assert stats2.communities_updated == 0
            assert stats2.communities_unchanged == len(comm_ids)
            assert stats2.communities_removed == 0

            with db.read() as rtxn:
                c0_after = rtxn.get_node(comm_ids[0])
                assert c0_after is not None
                assert c0_after.properties["summary"] == auth_theme
                assert c0_after.properties["dirty"] is False

            # retrieve_context blends Global :Community themes with Local PPR neighborhood
            ctx = db.retrieve_context(
                "AuthService OAuth2 login JWT",
                max_hops=2,
                max_nodes=12,
                max_tokens=1500,
            )
            assert "=== Global Community Themes ===" in ctx.text
            assert (auth_theme in ctx.text) or (storage_theme in ctx.text)

            # Forced non-incremental refresh updates all existing communities
            stats_forced = db.refresh_hierarchy(
                levels=2,
                base_resolution=1.0,
                resolution_scale=0.35,
                label="Service",
                relationship_type="CALLS",
                incremental=False,
            )
            assert stats_forced.communities_updated == len(comm_ids)
            assert stats_forced.communities_unchanged == 0

            # Shrinking levels from 2 -> 1 prunes level-1 communities
            stats_shrunk = db.refresh_hierarchy(
                levels=1,
                base_resolution=1.0,
                label="Service",
                relationship_type="CALLS",
            )
            assert stats_shrunk.levels_built == 1
            assert stats_shrunk.communities_removed >= 1

    def test_refresh_hierarchy_invalid_arguments(self) -> None:
        with Database(":memory:") as db:
            with pytest.raises(LatticeInvalidArgError):
                db.refresh_hierarchy(levels=0)
            with pytest.raises(LatticeInvalidArgError):
                db.refresh_hierarchy(levels=5)
            with pytest.raises(LatticeInvalidArgError):
                db.refresh_hierarchy(base_resolution=0.0)
            with pytest.raises(LatticeInvalidArgError):
                db.refresh_hierarchy(resolution_scale=-0.5)


class TestSnapshotDeltas:
    def test_plaintext_bootstrap_and_incremental_snapshot_deltas(self) -> None:
        with Database(":memory:") as db:
            with db.write() as txn:
                for i in range(120):
                    txn.create_node(
                        labels=["Doc"],
                        properties={
                            "idx": i,
                            "body": f"Document #{i} payload " + ("alpha-beta-gamma-" * 8),
                        },
                    )
                txn.commit()

            v1_bytes = db.serialize()
            manifest_v1 = db.snapshot_manifest()
            assert manifest_v1[:4] == b"LSM1"

            manifest_from_bytes = Database.snapshot_manifest_bytes(v1_bytes)
            assert manifest_from_bytes == manifest_v1

            # Bootstrap delta (no base manifest) reconstructs v1 from scratch
            boot_delta = db.snapshot_diff()
            assert boot_delta[:4] == b"LSD1"
            boot_info = Database.snapshot_inspect_delta(boot_delta)
            assert isinstance(boot_info, SnapshotDeltaInfo)
            assert boot_info.is_bootstrap is True
            assert boot_info.is_encrypted is False
            assert boot_info.header_size == 0
            assert boot_info.block_size == 4096
            assert boot_info.base_blocks == 0
            assert boot_info.target_blocks > 1
            assert boot_info.changed_blocks == boot_info.target_blocks
            assert boot_info.unchanged_blocks == 0
            assert len(boot_info.db_id) == 32
            assert boot_info.db_id == boot_info.db_id.lower()
            int(boot_info.db_id, 16)  # valid lowercase hex
            assert boot_info.delta_bytes == len(boot_delta)
            assert boot_info.target_file_bytes == len(v1_bytes)

            boot_applied = Database.snapshot_apply_bytes(boot_delta)
            assert boot_applied == v1_bytes

            # Mutate a single node and compute an incremental delta against manifest_v1
            with db.write() as txn:
                txn.create_node(
                    labels=["Doc"],
                    properties={"idx": 120, "body": "Incremental tail mutation"},
                )
                txn.commit()

            v2_bytes = db.serialize()
            inc_delta = db.snapshot_diff(manifest_v1)
            inc_info = Database.snapshot_inspect_delta(inc_delta)
            assert inc_info.is_bootstrap is False
            assert inc_info.is_encrypted is False
            assert inc_info.db_id == boot_info.db_id
            assert inc_info.base_blocks == boot_info.target_blocks
            assert inc_info.changed_blocks > 0
            assert inc_info.unchanged_blocks > 0
            assert inc_info.changed_blocks < inc_info.target_blocks
            assert inc_info.savings_ratio > 0.0
            assert inc_info.target_file_bytes == len(v2_bytes)

            # Byte-level diff matches live db.snapshot_diff
            inc_delta_from_bytes = Database.snapshot_diff_bytes(v2_bytes, manifest_from_bytes)
            patched_v2 = Database.snapshot_apply_bytes(inc_delta, v1_bytes)
            patched_v2_from_bytes = Database.snapshot_apply_bytes(inc_delta_from_bytes, v1_bytes)
            assert patched_v2 == v2_bytes
            assert patched_v2_from_bytes == v2_bytes

            with deserialize(patched_v2) as replica:
                rows = replica.query("MATCH (d:Doc) RETURN count(d) AS total").fetchall()
                assert rows[0]["total"] == 121

    def test_encrypted_zero_knowledge_snapshot_deltas(self, tmp_path: Path) -> None:
        vault_path = tmp_path / "encrypted_vault.ltdb"
        replica_path = tmp_path / "encrypted_replica.ltdb"
        key = "snapshot-delta-xchacha20-secret-key"
        secret_v1 = "ZERO_KNOWLEDGE_V1_CLASSIFIED_8812"
        secret_v2 = "ZERO_KNOWLEDGE_V2_INCREMENTAL_9934"

        with Database(vault_path, create=True, encryption_key=key) as db:
            with db.write() as txn:
                for i in range(100):
                    txn.create_node(
                        labels=["VaultRecord"],
                        properties={
                            "idx": i,
                            "secret": f"{secret_v1}_{i}_" + ("cipher-pad-" * 10),
                        },
                    )
                txn.commit()

            enc_manifest_v1 = db.snapshot_manifest()
            enc_boot_delta = db.snapshot_diff()
            raw_v1 = vault_path.read_bytes()

            assert raw_v1[:4] == b"LENC"
            assert secret_v1.encode("utf-8") not in enc_boot_delta

            enc_boot_info = Database.snapshot_inspect_delta(enc_boot_delta)
            assert enc_boot_info.is_encrypted is True
            assert enc_boot_info.is_bootstrap is True
            assert enc_boot_info.header_size == 64
            assert enc_boot_info.block_size == 4136
            assert len(enc_boot_info.db_id) == 32

            # Reconstruct v1 encrypted vault without possessing the encryption key
            reconstructed_v1 = Database.snapshot_apply_bytes(enc_boot_delta)
            assert reconstructed_v1 == raw_v1
            assert Database.snapshot_manifest_bytes(raw_v1) == enc_manifest_v1

            # Perform a small incremental write and compute LSD1 delta on the live handle
            with db.write() as txn:
                txn.create_node(
                    labels=["VaultRecord"],
                    properties={"idx": 100, "secret": secret_v2},
                )
                txn.commit()

            enc_inc_delta = db.snapshot_diff(enc_manifest_v1)
            raw_v2 = vault_path.read_bytes()

        assert secret_v2.encode("utf-8") not in enc_inc_delta

        enc_inc_info = Database.snapshot_inspect_delta(enc_inc_delta)
        assert enc_inc_info.is_encrypted is True
        assert enc_inc_info.is_bootstrap is False
        assert enc_inc_info.header_size == 64
        assert enc_inc_info.block_size == 4136
        assert enc_inc_info.changed_blocks > 0
        assert enc_inc_info.unchanged_blocks > 0
        assert enc_inc_info.changed_blocks < enc_inc_info.target_blocks
        assert enc_inc_info.savings_ratio > 0.0

        # Zero-knowledge server applies delta onto raw_v1 ciphertext -> exact raw_v2 ciphertext
        patched_enc_v2 = Database.snapshot_apply_bytes(enc_inc_delta, raw_v1)
        assert patched_enc_v2 == raw_v2

        # Also verify byte-only diff on raw LENC buffers without opening Database
        byte_diff = Database.snapshot_diff_bytes(raw_v2, enc_manifest_v1)
        assert Database.snapshot_apply_bytes(byte_diff, raw_v1) == raw_v2

        replica_path.write_bytes(patched_enc_v2)
        with Database(replica_path, encryption_key=key) as replica_db:
            rows = replica_db.query(
                "MATCH (r:VaultRecord) WHERE r.idx = 100 RETURN r.secret AS secret"
            ).fetchall()
            assert len(rows) == 1
            assert rows[0]["secret"] == secret_v2
