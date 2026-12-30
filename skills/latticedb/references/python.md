# LatticeDB Python SDK Reference (`latticedb`)

- **Install:** `pip install latticedb` (Python 3.9+, bundles `liblattice` + CLI on Linux/macOS/Windows x64+arm64).
- **Core imports:**
  ```python
  from latticedb import (
      Database, Span, AutoEmbedder, ChangefeedWorker, AgentMemoryToolkit,
      LatticeChatMemory, LatticeLangChainRetriever, LatticeLlamaIndexRetriever,
      SnapshotSession, sync_snapshot, LatticeError, LatticeQueryError,
  )
  from latticedb.embedding import (
      LocalEmbedder, hash_embed, native_embed, native_embed_batch, native_embed_info, native_rerank,
  )
  ```
- **Gotchas:**
  1. `LocalEmbedder` is imported from `latticedb.embedding`, not `latticedb`.
  2. `txn.batch_insert_nodes` and `txn.batch_insert_edges` take plain Python dicts (`{"labels": [...], "properties": {...}}` and `{"source": src, "target": dst, "type": "REL"}`), not wrapper classes.
  3. Always call `txn.commit()` at the end of a `with db.write() as txn:` block (exiting without `txn.commit()` rolls back).

## Core API Contract

| Task | Exact Python Call | Notes |
|---|---|---|
| Open file / memory | `with Database("app.ltdb", create=True) as db:` or `Database(":memory:")` | Pass `read_only=True` for concurrent cross-process WAL snapshot readers; `encryption_key="..."` (or `LATTICE_ENCRYPTION_KEY`) for XChaCha20-Poly1305 encrypted vaults |
| Declare indexes | `db.create_node_property_index("Entity", "name")`<br>`db.create_node_fts_index("Chunk", "text")`<br>`db.create_node_vector_index("Chunk", "vec", dimensions=384)` | Idempotent schema setup belongs in app init, never Cypher DDL |
| Write transaction | `with db.write() as txn: ... txn.commit()` | Rolls back automatically on exception or exit if `commit()` is not reached |
| Bulk insert | `ids = txn.batch_insert_nodes([{"labels": ["Chunk"], "properties": {"text": "..."}}])`<br>`eids = txn.batch_insert_edges([{"source": src, "target": dst, "type": "PART_OF"}])` | Single FFI round-trip (~2.09M nodes/s); prefer over loops of `create_node` |
| Keyed upsert & vector probe | `u = txn.upsert_node_by_key("Entity", "slug", "pg", {"title": "Postgres"})`<br>`has = txn.has_vector(u.node_id)` | O(1) create-or-update (requires declared `(Label, key)` property index) & zero-copy vector check |
| Temporal & provenance | `txn.assert_temporal_edge(src, dst, "WORKS_AT", valid_from_ms=t_ms)`<br>`txn.forget_closure([msg_id], mode="tombstone")` | SQL:2011 `[valid_from, valid_to)` supersession & transitive provenance DAG cascade purge |
| Entity resolution | `res = txn.resolve_entity("Entity", "Postgre-SQL")` | 4-tier exact/folded -> `aliases` -> fuzzy -> vector; returns `res.node_id`, `res.created`, `res.match_kind` |
| Cypher query | `rows = db.query("MATCH (n:Chunk) WHERE n.id = $id RETURN n.text AS t", parameters={"id": 1})` | Auto-picks read vs write txn; `for row in rows:` yields `dict[str, Any]` |
| Local GGUF embed | `embedder = LocalEmbedder(model="bge-small")`<br>`auto = db.auto_embed("Chunk", ["title", "text"], embedder=embedder)`<br>`auto.sync_once()` | Uses built-in Apple Accelerate AMX / Metal GPU / SIMD engine (384-d `bge-small`) |
| GraphRAG context & hierarchy | `db.refresh_hierarchy(levels=2)` -> `db.set_community_summary(cid, "...")`<br>`ctx = db.retrieve_context(query="...", use_local_embed=True, embed_model="bge-small", max_hops=2, max_tokens=1500)` | Fuses Global `:Community` themes + BM25 + HNSW + RRF + Local PPR; supports `filter_property`/`filter_value` & `window_start_ms`/`window_end_ms` |
| Framework adapters | `from latticedb.integrations import LatticeLangChainRetriever, LatticeChatMessageHistory, create_langchain_tools, LatticeLlamaIndexRetriever, LatticePropertyGraphReader` | Zero-mandatory-dep LangChain/LangGraph & LlamaIndex adapters |
| Snapshot deltas | `m = db.snapshot_manifest()` -> `d = db.snapshot_diff(m)` -> `Database.snapshot_apply_bytes(d, base_bytes)` | Zero-knowledge `LSM1`/`LSD1` incremental page deltas (plaintext & `LENC` vaults) |
| Zero-copy Spans & BLOBS | `sp = txn.put_blob(src_bytes, is_text=True)` -> `sub = sp.slice(off, ln)` -> `db.read_span_text(sub)` -> `db.blobs_gc()` | 16B `Span` handles over BLAKE3 content-addressed 32 KiB LZ4 `BLOBS`; FTS (`@@`) indexes `Span` properties natively |
| Index directory | `stats = db.index_directory("./docs", embed_model="bge-small", use_local_embed=True)` | Indexes Markdown (`[[WikiLinks]]`, headings) + code (11 languages) incrementally |
| Chat memory | `chat = LatticeChatMemory(db, session_id="s1")`<br>`chat.add_user_message("...", entities=["LatticeDB"])`<br>`chat.recall("...")` | Supports `chat.get_messages(as_of_ms=...)` and `chat.to_openai_messages()` |
| CoW fork & merge | `fork = db.fork()` -> `delta = fork.diff(db)` -> `stats = db.merge_fork(fork)` | Instant zero-copy in-memory sandbox; `fork.close()` when done |

## Canonical End-to-End Recipe

```python
from latticedb import Database, LatticeChatMemory
from latticedb.embedding import LocalEmbedder

with Database("knowledge.ltdb", create=True) as db:
    db.create_node_fts_index("Note", "body")
    db.create_node_property_index("Entity", "name")
    db.create_node_fts_index("Entity", "name")

    embedder = LocalEmbedder(model="bge-small")
    auto = db.auto_embed("Note", ["title", "body"], embedder=embedder)

    with db.write() as txn:
        note_ids = txn.batch_insert_nodes([
            {"labels": ["Note"], "properties": {"title": "WAL Recovery", "body": "Redo pass replays committed frames.", "importance": 2.0}},
            {"labels": ["Note"], "properties": {"title": "Copy-on-Write Fork", "body": "Instant in-memory branching with merge_fork.", "importance": 1.5}},
        ])
        entity = txn.resolve_entity("Entity", "LatticeDB")
        txn.batch_insert_edges([
            {"source": note_ids[0], "target": note_ids[1], "type": "RELATES_TO"},
            {"source": note_ids[0], "target": entity.node_id, "type": "ABOUT"},
        ])
        txn.commit()

    auto.sync_once()

    ctx = db.retrieve_context(
        query="how does crash recovery replay frames?",
        use_local_embed=True,
        embed_model="bge-small",
        use_local_rerank=True,
        max_hops=2,
        max_tokens=1500,
        importance_property="importance",
        importance_weight=0.5,
    )
    print(ctx.text)
```
