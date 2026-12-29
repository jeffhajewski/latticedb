# Rust API (`latticedb`)

Idiomatic, zero-dependency Rust bindings for LatticeDB (`edition 2021`). Designed for local AI agents, CLI tools, servers, and **Tauri v2** desktop applications with zero external crate dependencies (`[dependencies]` is empty).

## Installation & Linking

Add `latticedb` to `Cargo.toml`:

```toml
[dependencies]
latticedb = "0.24.0"
```

`build.rs` locates `liblattice` automatically in priority order:

1. `LATTICE_LIB_DIR` environment variable, when set.
2. Repo-local `zig-out/lib` when building inside a LatticeDB checkout (`zig build shared`).
3. System `pkg-config --libs-only-L lattice` (`zig build install --prefix /usr/local`).

## Thread Safety & Transactions

- `Database` implements `Send + Sync`. Wrap it in `Arc<Database>` (or `tauri::State<Arc<Database>>`) to share across threads: concurrent `db.query(...)` and `db.retrieve_context(...)` readers run in parallel under LatticeDB's shared `RwLock`, while writes serialize cleanly.
- `db.write(|tx| { ... })` commits automatically when the closure returns `Ok(T)` and rolls back automatically on `Err` or panic unwind via RAII `Drop`.

## Quick Start

```rust
use latticedb::{
    embedding, params, ContextOptions, Database, EdgeSpec, NodeSpec, OpenOptions, ResolveOptions,
};

fn main() -> latticedb::Result<()> {
    let db = Database::open(
        "knowledge.ltdb",
        OpenOptions::create().enable_vectors(128),
    )?;
    db.create_node_fts_index("Note", "body")?;
    db.create_node_property_index("Service", "name")?;

    let vec = embedding::hash_embed("Checkout retry storm saturated PG-16 pool", 128)?;

    db.write(|tx| {
        let pg = tx.resolve_entity("Service", "PostgreSQL", ResolveOptions::default())?;
        let alias = tx.resolve_entity("Service", "Postgre-SQL", ResolveOptions::default())?;
        assert_eq!(pg.node_id, alias.node_id);

        let ids = tx.batch_insert_nodes(&[
            NodeSpec::with_label("Note")
                .prop("title", "INC-402 Root Cause")
                .prop("body", "Checkout retry storm saturated PG-16 pool"),
        ])?;
        tx.set_vector(ids[0], "embedding", &vec)?;
        tx.batch_insert_edges(&[EdgeSpec::new(ids[0], pg.node_id, "AFFECTS")])?;
        Ok(())
    })?;

    // Hybrid Cypher combining BM25 (@@), HNSW (<=>), and graph traversal
    let res = db.query(
        "MATCH (n:Note)-[:AFFECTS]->(s:Service)
         WHERE n.body @@ $term
         RETURN n.title AS title, s.name AS service, n.embedding <=> $vec AS dist",
        params! {
            "term" => "retry storm",
            "vec" => vec,
        },
    )?;
    for row in &res.rows {
        println!("{} -> {} (dist={})", row["title"], row["service"], row["dist"]);
    }

    // One-call token-budgeted GraphRAG context retrieval
    let ctx = db.retrieve_context(
        &ContextOptions::new("Which database did the retry storm affect?")
            .fts_index("Note", "body")
            .use_hash_embed(true)
            .max_hops(2)
            .max_tokens(600),
    )?;
    println!("{}", ctx.text);
    Ok(())
}
```

## Core API Summary

| Method | Description |
|--------|-------------|
| `Database::open(path, OpenOptions)` / `Database::in_memory()` | Open a `.ltdb` database (optional `.encryption_key(...)` for `XChaCha20-Poly1305` vaults) or `:memory:` instance |
| `db.create_node_property_index(label, prop)` | Declare an ordered B+Tree property index |
| `db.create_node_fts_index(label, prop)` | Declare a positional BM25 full-text index (`@@`) |
| `db.create_node_vector_index(label, prop, dims, opts)` | Declare a scoped two-tier `VSQ8` + `f32` HNSW index (`<=>`) |
| `db.write(\|tx\| ...)` / `db.read(\|tx\| ...)` | Execute an ACID write or read-only transaction |
| `tx.batch_insert_nodes(&[NodeSpec])` / `tx.batch_insert_edges(&[EdgeSpec])` | Single-FFI bulk node and edge ingestion |
| `tx.upsert_node_by_key(...)` / `tx.has_vector(id, key)` | O(1) indexed keyed node upsert and zero-copy vector existence check |
| `tx.assert_temporal_edge(&TemporalEdgeOptions)` | SQL:2011 functional temporal edge assertion with automatic `valid_to` supersession |
| `tx.forget_closure(&[NodeId], &ForgetClosureOptions)` | Transitive provenance cascade invalidation (`Tombstone` or `HardDelete`) |
| `tx.resolve_entity(label, name, ResolveOptions)` | 4-tier exact/folded, alias, fuzzy, and semantic entity resolution |
| `db.vector_search_filtered(...)` / `db.fts_search_filtered(...)` | Pre-filtered HNSW and BM25 search with multi-tenant predicate pushdown |
| `db.query(cypher, params)` | Parameterized Cypher decoded via packed binary `LPR1` batches |
| `db.retrieve_context(&ContextOptions)` | Hybrid BM25 + HNSW + RRF + Forward-Push Personalized PageRank GraphRAG (`ContextOptions` v4 with `.window_start_ms` / `.filter`) |
| `db.index_directory(path, &IndexOptions)` | Incremental repository and Markdown/Obsidian graph indexer |
| `db.fork()` / `fork.diff_json(&base)` / `db.merge_fork(&fork)` | Instant Copy-on-Write sandbox branching, diff, and 3-way ACID merge |
| `db.serialize()` / `Database::deserialize(bytes)` | Export or hydrate `.ltdb` byte buffers |
| `embedding::hash_embed` / `local_embed` / `local_rerank` | Deterministic hash embeddings and native GGUF embeddings/reranking |
| `latticedb::run_cli(&[...])` | Invoke the embedded `lattice` CLI in-process |
