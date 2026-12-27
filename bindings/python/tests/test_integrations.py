"""Tests for LocalEmbedder, AgentMemoryToolkit, SnapshotSession, and sync_snapshot."""

from __future__ import annotations

import math
import struct
from pathlib import Path
from typing import Any, List, Optional, Sequence, Tuple

import numpy as np

import latticedb
from latticedb.embedding import (
    LocalEmbedder,
    native_embed,
    native_embed_batch,
    native_embed_info,
    native_rerank,
)


def test_local_embedder_batch_and_auto_embedder(tmp_path: Path) -> None:
    batch_calls: List[int] = []

    def fake_batch(texts: Sequence[str]) -> List[List[float]]:
        batch_calls.append(len(texts))
        out: List[List[float]] = []
        for t in texts:
            lower = t.lower()
            out.append(
                [
                    1.0 if "graph" in lower else 0.0,
                    1.0 if "vector" in lower else 0.0,
                    1.0 if "agent" in lower else 0.0,
                    float(len(t)) / 100.0,
                ]
            )
        return out

    embedder = LocalEmbedder(batch_fn=fake_batch, dimensions=4, normalize=True)
    v = embedder.embed("graph agent")
    assert v.shape == (4,)
    assert abs(float(np.linalg.norm(v)) - 1.0) < 1e-5
    assert batch_calls == [1]

    db_path = tmp_path / "local_embed.ltdb"
    with latticedb.Database(db_path, create=True) as db:
        with db.write() as txn:
            txn.batch_insert_nodes(
                [
                    {"labels": ["Note"], "properties": {"text": "Graph memory engine"}},
                    {"labels": ["Note"], "properties": {"text": "Vector quantization SQ8"}},
                    {"labels": ["Note"], "properties": {"text": "Agent hybrid recall"}},
                ]
            )
            txn.commit()

        pipeline = db.auto_embed("Note", "text", embedder=embedder)
        embedded = pipeline.backfill()
        assert embedded == 3
        # All 3 nodes backfilled in a single batch inference call!
        assert batch_calls[-1] == 3

        hits = db.vector_search(embedder.embed("vector"), label="Note", prop="embedding", k=1)
        assert len(hits) == 1


def test_agent_memory_toolkit_branch_and_openai_tools(tmp_path: Path) -> None:
    embedder = LocalEmbedder(backend="hash", dimensions=32)
    db_path = tmp_path / "toolkit.ltdb"
    with latticedb.Database(db_path, create=True) as db:
        toolkit = latticedb.AgentMemoryToolkit(db, embedder=embedder)
        tools = toolkit.openai_tools()
        assert len(tools) == 5

        res_rem = toolkit.execute_tool(
            "lattice_remember",
            '{"text": "LatticeDB fuses BM25, HNSW, and Personalized PageRank", '
            '"entities": ["LatticeDB", "PageRank"], "importance": 2.0}',
        )
        assert isinstance(res_rem["memory_id"], int)

        # Typo surface form resolves to the existing LatticeDB entity!
        res_link = toolkit.execute_tool(
            "lattice_link_entities",
            {"source": "LaticeDB", "relation": "USES", "target": "PageRank"},
        )
        assert isinstance(res_link["edge_id"], int)

        entity_rows = list(db.query("MATCH (e:Entity) RETURN count(e) AS c"))
        assert entity_rows[0]["c"] == 2

        # Speculative CoW branch that gets merged on exit
        with toolkit.branch(commit_on_exit=True) as speculative:
            speculative.remember(
                "CoW forks share unmodified 4 KB pages in memory",
                entities=["LatticeDB"],
            )
            delta = speculative.diff(toolkit)
            assert delta["is_empty"] is False

        recall_out = toolkit.execute_tool(
            "lattice_recall",
            {"query": "Personalized PageRank and CoW forks", "max_tokens": 1000},
        )
        assert recall_out["node_count"] >= 2
        assert "LatticeDB" in recall_out["text"]


def test_sync_snapshot_three_way_cas_rebase() -> None:
    # Simulate an S3/R2 object bucket with optimistic concurrency ETag checks
    remote_blob: Optional[bytes] = None
    remote_etag = "v0"

    # Seed initial shared ancestor snapshot with 1 entity
    with latticedb.Database(":memory:") as seed:
        with seed.write() as txn:
            txn.batch_insert_nodes([{"labels": ["Entity"], "properties": {"name": "SharedRoot"}}])
            txn.commit()
        remote_blob = seed.serialize()
        remote_etag = "v1"

    concurrent_injected = False

    def pull() -> Tuple[Optional[bytes], str]:
        return remote_blob, remote_etag

    def push(new_bytes: bytes, expected_etag: str) -> bool:
        nonlocal remote_blob, remote_etag, concurrent_injected
        if not concurrent_injected:
            # Simulate another serverless agent committing to S3/R2 right before our PutObject!
            concurrent_injected = True
            assert remote_blob is not None
            with latticedb.SnapshotSession.from_bytes(remote_blob) as peer:
                with peer.db.write() as txn:
                    txn.batch_insert_nodes(
                        [{"labels": ["Memory"], "properties": {"text": "Written by Worker B"}}]
                    )
                    txn.commit()
                remote_blob = peer.export_bytes()
                remote_etag = "v2"

        if expected_etag != remote_etag:
            return False
        remote_blob = new_bytes
        remote_etag = f"v{int(remote_etag[1:]) + 1}"
        return True

    def worker_a_mutate(db: latticedb.Database) -> int:
        with db.write() as txn:
            ids = txn.batch_insert_nodes(
                [{"labels": ["Memory"], "properties": {"text": "Written by Worker A"}}]
            )
            txn.commit()
            return ids[0]

    _, rebases = latticedb.sync_snapshot(pull=pull, push=push, mutate=worker_a_mutate)
    assert rebases == 1
    assert remote_etag == "v3"
    assert remote_blob is not None

    with latticedb.deserialize(remote_blob, copy=False) as final_db:
        texts = sorted(
            str(r["t"]) for r in final_db.query("MATCH (m:Memory) RETURN m.text AS t")
        )
        assert texts == ["Written by Worker A", "Written by Worker B"]
        roots = list(final_db.query("MATCH (e:Entity {name: 'SharedRoot'}) RETURN count(e) AS c"))
        assert roots[0]["c"] == 1


def _write_synthetic_bert_gguf(path: Path) -> None:
    """Build a deterministic 1-layer 8-d BERT GGUF v3 file for offline tests."""
    vocab = [
        "[PAD]",
        "[UNK]",
        "[CLS]",
        "[SEP]",
        "\u2581hello",
        "\u2581world",
        "\u2581graph",
        "\u2581vector",
    ]
    specs: List[Tuple[str, Tuple[int, ...]]] = [
        ("token_embd.weight", (8, len(vocab))),
        ("position_embd.weight", (8, 16)),
        ("token_types.weight", (8, 2)),
        ("token_embd_norm.weight", (8,)),
        ("token_embd_norm.bias", (8,)),
        ("blk.0.attn_q.weight", (8, 8)),
        ("blk.0.attn_q.bias", (8,)),
        ("blk.0.attn_k.weight", (8, 8)),
        ("blk.0.attn_k.bias", (8,)),
        ("blk.0.attn_v.weight", (8, 8)),
        ("blk.0.attn_v.bias", (8,)),
        ("blk.0.attn_output.weight", (8, 8)),
        ("blk.0.attn_output.bias", (8,)),
        ("blk.0.attn_output_norm.weight", (8,)),
        ("blk.0.attn_output_norm.bias", (8,)),
        ("blk.0.ffn_up.weight", (8, 16)),
        ("blk.0.ffn_up.bias", (16,)),
        ("blk.0.ffn_down.weight", (16, 8)),
        ("blk.0.ffn_down.bias", (8,)),
        ("blk.0.layer_output_norm.weight", (8,)),
        ("blk.0.layer_output_norm.bias", (8,)),
    ]

    hdr = bytearray()

    def w_str(buf: bytearray, s: str) -> None:
        raw = s.encode("utf-8")
        buf += struct.pack("<Q", len(raw)) + raw

    def kv_str(key: str, val: str) -> None:
        w_str(hdr, key)
        hdr.extend(struct.pack("<I", 8))
        w_str(hdr, val)

    def kv_u32(key: str, val: int) -> None:
        w_str(hdr, key)
        hdr.extend(struct.pack("<II", 4, val))

    def kv_f32(key: str, val: float) -> None:
        w_str(hdr, key)
        hdr.extend(struct.pack("<If", 6, val))

    hdr += b"GGUF" + struct.pack("<IQQ", 3, len(specs), 14)
    kv_str("general.architecture", "bert")
    kv_str("general.name", "py-synthetic-bert")
    kv_u32("bert.block_count", 1)
    kv_u32("bert.context_length", 16)
    kv_u32("bert.embedding_length", 8)
    kv_u32("bert.feed_forward_length", 16)
    kv_u32("bert.attention.head_count", 2)
    kv_f32("bert.attention.layer_norm_epsilon", 1e-12)
    kv_u32("bert.pooling_type", 1)
    kv_u32("tokenizer.ggml.cls_token_id", 2)
    kv_u32("tokenizer.ggml.seperator_token_id", 3)
    kv_u32("tokenizer.ggml.unknown_token_id", 1)
    kv_u32("tokenizer.ggml.padding_token_id", 0)

    w_str(hdr, "tokenizer.ggml.tokens")
    hdr += struct.pack("<IIQ", 9, 8, len(vocab))
    for tok in vocab:
        w_str(hdr, tok)

    data = bytearray()
    for s_idx, (name, dims) in enumerate(specs):
        while len(data) % 32 != 0:
            data.append(0)
        rel_off = len(data)
        w_str(hdr, name)
        hdr += struct.pack("<I", len(dims))
        count = 1
        for d in dims:
            hdr += struct.pack("<Q", d)
            count *= d
        hdr += struct.pack("<IQ", 0, rel_off)  # F32 = 0

        is_norm_w = name.endswith("norm.weight")
        is_bias = name.endswith(".bias")
        for k in range(count):
            val = 1.0 if is_norm_w else (0.0 if is_bias else 0.05 * math.sin(s_idx * 37 + k))
            data += struct.pack("<f", val)

    while len(hdr) % 32 != 0:
        hdr.append(0)
    path.write_bytes(bytes(hdr + data))


def test_native_gguf_embed_and_default_local_embedder(tmp_path: Path, monkeypatch: Any) -> None:
    gguf_path = tmp_path / "synthetic_bert.gguf"
    _write_synthetic_bert_gguf(gguf_path)

    info = native_embed_info(str(gguf_path), pull=False)
    assert info.dimensions == 8
    assert info.backend in ("apple_metal_amx", "apple_accelerate_amx", "simd_cpu")
    assert Path(info.path) == gguf_path

    v_hello = native_embed("hello world", model=str(gguf_path))
    assert v_hello.shape == (8,)
    assert abs(float(np.linalg.norm(v_hello)) - 1.0) < 1e-4

    batch = native_embed_batch(["hello world", "graph vector"], model=str(gguf_path))
    assert len(batch) == 2
    assert np.allclose(v_hello, batch[0], atol=1e-5)
    assert not np.allclose(batch[0], batch[1], atol=1e-3)

    # Default LocalEmbedder() uses native GGUF backend out-of-the-box!
    monkeypatch.setenv("LATTICE_EMBED_MODEL", str(gguf_path))
    default_embedder = LocalEmbedder()
    assert default_embedder.dimensions == 8
    v_default = default_embedder.embed("hello world")
    assert np.allclose(v_hello, v_default, atol=1e-5)

    # Cypher `embed(...)` + HNSW index search works seamlessly from Python too!
    with latticedb.Database(":memory:", enable_vectors=True, vector_dimensions=8) as db:
        db.query("CREATE (d:Doc {title: 'hello'}) SET d.embedding = embed('hello world')")
        db.query("CREATE (d:Doc {title: 'graph'}) SET d.embedding = embed('graph vector')")
        rows = list(
            db.query(
                "MATCH (d:Doc) WHERE d.embedding <=> embed('hello world') < 0.5 "
                "RETURN d.title AS t, d.embedding <=> embed('hello world') AS dist "
                "ORDER BY dist LIMIT 1"
            )
        )
        assert len(rows) == 1
        assert rows[0]["t"] == "hello"
        assert float(rows[0]["dist"]) < 1e-4


def test_native_rerank_and_temporal_cypher_as_of(tmp_path: Path) -> None:
    gguf_path = tmp_path / "synthetic_rerank_bi.gguf"
    _write_synthetic_bert_gguf(gguf_path)

    # Bi-encoder GGUF fallback in native_rerank ranks identical text > unrelated text
    assert native_rerank("hello world", []) == []
    scores = native_rerank(
        "hello world",
        ["hello world", "graph vector"],
        model=str(gguf_path),
    )
    assert len(scores) == 2
    assert 0.0 <= scores[0] <= 1.0
    assert 0.0 <= scores[1] <= 1.0
    assert scores[0] > scores[1]

    with latticedb.Database(":memory:") as db:
        db.create_node_fts_index("Fact", "text")
        db.query(
            "CREATE (a:Person {name: 'Alice', valid_from: 1000}), "
            "(c1:Company {name: 'OldCorp', valid_from: 500}), "
            "(c2:Company {name: 'NewCorp', valid_from: 1500}), "
            "(a)-[:WORKS_AT {valid_from: 1000, valid_to: 2000}]->(c1), "
            "(a)-[:WORKS_AT {valid_from: 2000}]->(c2), "
            "(f1:Fact {text: 'hello world', valid_from: 1000}), "
            "(f2:Fact {text: 'graph vector', valid_from: 1000})"
        )

        # Cypher rerank() scalar function
        ranked = list(
            db.query(
                "MATCH (f:Fact) RETURN f.text AS t, rerank('hello world', f.text, $m) AS s "
                "ORDER BY s DESC",
                parameters={"m": str(gguf_path)},
            )
        )
        assert len(ranked) == 2
        assert ranked[0]["t"] == "hello world"

        f_rows = list(db.query("MATCH (f:Fact) RETURN id(f) AS id ORDER BY id"))
        seed_ids = [int(r["id"]) for r in f_rows]

        # Context retrieval v3 with local reranker enabled
        ctx = db.retrieve_context(
            "hello world",
            seeds=seed_ids,
            use_local_rerank=True,
            rerank_model=str(gguf_path),
            rerank_property="text",
        )
        assert len(ctx.nodes) == 2
        assert ctx.nodes[0].properties["text"] == "hello world"

        # First-class Temporal Cypher `MATCH ... AS OF`
        r_past = list(
            db.query(
                "MATCH (p:Person {name: 'Alice'})-[:WORKS_AT]->(c:Company) AS OF $ts "
                "RETURN c.name AS company",
                parameters={"ts": 1500},
            )
        )
        assert [r["company"] for r in r_past] == ["OldCorp"]

        r_now = list(
            db.query(
                "MATCH (p:Person {name: 'Alice'})-[:WORKS_AT]->(c:Company) AS OF $ts "
                "RETURN c.name AS company",
                parameters={"ts": 2000},
            )
        )
        assert [r["company"] for r in r_now] == ["NewCorp"]


def test_incremental_directory_indexer(tmp_path: Path) -> None:
    repo = tmp_path / "vault"
    (repo / "notes").mkdir(parents=True)
    (repo / "pkg").mkdir(parents=True)

    (repo / "notes" / "guide.md").write_text(
        "---\ntitle: Query Guide\ntags: [cypher, rag]\n---\n"
        "# Guide\nUses `run_pipeline` and links to [[roadmap]].\n",
        encoding="utf-8",
    )
    (repo / "notes" / "roadmap.md").write_text(
        "# Roadmap\nIncremental graph indexing and temporal queries.\n",
        encoding="utf-8",
    )
    (repo / "pkg" / "engine.py").write_text(
        "from .helpers import format_node\n\n"
        "def run_pipeline(query: str) -> str:\n"
        "    return format_node(query)\n",
        encoding="utf-8",
    )
    (repo / "pkg" / "helpers.py").write_text(
        "def format_node(name: str) -> str:\n    return name.strip()\n",
        encoding="utf-8",
    )

    with latticedb.Database(tmp_path / "indexed.ltdb", create=True) as db:
        st1 = db.index_directory(repo, use_hash_embed=True, hash_embed_dims=64)
        assert st1.files_added == 4
        assert st1.files_unchanged == 0
        assert st1.symbols_created == 2
        assert st1.embeddings_computed == st1.sections_created

        # Verify Python relative import edge & Markdown WikiLink + backtick symbol mention
        imp = list(
            db.query(
                "MATCH (:Document {path: 'pkg/engine.py'})-[:IMPORTS]->(d:Document) "
                "RETURN d.path AS p"
            )
        )
        assert [r["p"] for r in imp] == ["pkg/helpers.py"]

        men = list(
            db.query(
                "MATCH (:Document {path: 'notes/guide.md'})-[:HAS_SECTION]->(:Section)"
                "-[:MENTIONS]->(s:Symbol) RETURN s.name AS name"
            )
        )
        assert [r["name"] for r in men] == ["run_pipeline"]

        # Unchanged pass skips all 4 files
        st2 = db.index_directory(repo, use_hash_embed=True, hash_embed_dims=64)
        assert st2.files_unchanged == 4
        assert st2.files_added == 0
        assert st2.files_updated == 0

        # Modify roadmap.md and delete helpers.py
        (repo / "notes" / "roadmap.md").write_text(
            "# Roadmap Updated\nWebAssembly playground shipped.\n",
            encoding="utf-8",
        )
        (repo / "pkg" / "helpers.py").unlink()

        st3 = db.index_directory(repo, use_hash_embed=True, hash_embed_dims=64)
        assert st3.files_updated == 1
        assert st3.files_deleted == 1
        assert st3.files_unchanged == 2

        ctx = db.retrieve_context(
            "WebAssembly playground",
            fts_label="Section",
            fts_property="text",
            use_hash_embed=True,
            vector_label="Section",
            vector_property="embedding",
        )
        assert len(ctx.nodes) >= 1


def test_framework_retrievers_and_chat_memory(tmp_path: Path) -> None:
    with latticedb.Database(tmp_path / "adapters.ltdb", create=True) as db:
        db.create_node_fts_index("Article", "text")
        db.query(
            "CREATE (a:Article {title: 'WAL', text: 'ARIES write-ahead log crash recovery'}), "
            "(b:Article {title: 'HNSW', text: 'Two-tier SQ8 vector search graph'}), "
            "(a)-[:RELATES_TO]->(b)"
        )

        # 1. LangChain drop-in retriever (sync + async + dict LCEL input)
        lc = latticedb.LatticeLangChainRetriever(
            db,
            fts_label="Article",
            fts_property="text",
            max_nodes=5,
        )
        docs = lc.invoke("ARIES crash recovery")
        assert len(docs) >= 1
        assert "ARIES" in docs[0].page_content
        assert docs[0].metadata["labels"] == ["Article"]
        assert "score" in docs[0].metadata

        import asyncio

        async_docs = asyncio.run(lc.ainvoke({"query": "SQ8 vector"}))
        assert len(async_docs) >= 1
        assert "SQ8" in async_docs[0].page_content

        # 2. LlamaIndex drop-in retriever (string + QueryBundle duck-type)
        li = latticedb.LatticeLlamaIndexRetriever(
            db,
            fts_label="Article",
            fts_property="text",
            similarity_top_k=5,
        )

        class FakeQueryBundle:
            query_str = "ARIES crash recovery"

        nodes = li.retrieve(FakeQueryBundle())
        assert len(nodes) >= 1
        assert "ARIES" in nodes[0].get_content()
        assert nodes[0].score > 0.0

        # 3. Persistent graph-native conversational memory + temporal AS OF + entity dedup
        mem = latticedb.LatticeChatMemory(db, session_id="sess-42")
        mem.add_message(
            "user",
            "We are migrating Postgre-SQL to LatticeDB.",
            entities=["Postgre-SQL", "LatticeDB"],
            timestamp_ms=1000,
        )
        mem.add_message(
            "assistant",
            "PostgreSQL migration plan recorded.",
            entities=["PostgreSQL"],
            timestamp_ms=2000,
        )

        all_msgs = mem.get_messages()
        assert [(m.role, m.turn_index) for m in all_msgs] == [
            ("user", 0),
            ("assistant", 1),
        ]
        assert len(mem.to_openai_messages(limit=1)) == 1

        # Point-in-time temporal history via `AS OF`
        past_msgs = mem.get_messages(as_of_ms=1500)
        assert len(past_msgs) == 1
        assert past_msgs[0].role == "user"

        # Verify Postgre-SQL and PostgreSQL deduplicated to a single Entity node
        ent_count = list(db.query("MATCH (e:Entity) RETURN count(e) AS c"))
        assert ent_count[0]["c"] == 2

        recalled = mem.recall("migration")
        assert len(recalled.nodes) >= 1

        removed = mem.clear()
        assert removed == 2
        assert mem.get_messages() == []
