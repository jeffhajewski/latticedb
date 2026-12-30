# LatticeDB Rust SDK (`latticedb`)

Idiomatic, zero-dependency Rust bindings for [LatticeDB](https://github.com/jeffhajewski/latticedb) — an embedded single-file property graph, two-tier `VSQ8` + `f32` HNSW vector, and BM25 full-text search engine built for local AI, GraphRAG, and desktop applications (including **Tauri v2**).

## Highlights

- **Zero Runtime Crate Dependencies:** Uses `core::ffi` and `std::ffi` directly (`[dependencies]` is empty), so `cargo build` and `cargo test` work 100% offline/air-gapped without fetching external crates.
- **Thread-Safe (`Send + Sync`) for Tauri & Async Servers:** Wrap `Database` in `Arc<Database>` (or `tauri::State<Database>`) and run parallel multi-core `db.query(...)` and `db.retrieve_context(...)` readers concurrently under LatticeDB's native shared `RwLock`.
- **Panic-Safe RAII Transactions:** `db.write(|tx| { ... })` commits automatically on `Ok(T)` and rolls back automatically on `Err` or panic unwind via `Drop`, never wedging the writer lock.
- **Full `0.25.0` Feature Parity:**
  - Encrypted-at-rest `XChaCha20-Poly1305` vaults (`OpenOptions::encryption_key(...)` or `LATTICE_ENCRYPTION_KEY`) including encrypted hot `db.backup(...)`
  - Single-round-trip `tx.batch_insert_nodes` & `tx.batch_insert_edges`, O(1) keyed `tx.upsert_node_by_key`, and zero-copy `tx.has_vector` probes
  - SQL:2011 functional temporal relationship supersession (`tx.assert_temporal_edge`) and transitive provenance cascade invalidation (`tx.forget_closure` in `Tombstone` or `HardDelete` mode)
  - Lexical, alias, fuzzy, and semantic `tx.resolve_entity`
  - Pre-filtered multi-tenant HNSW & BM25 search (`db.vector_search_filtered`, `db.fts_search_filtered`, plus `tx.*` snapshot variants)
  - Parameterized Cypher (`<=>` vector distance, `@@` BM25 FTS, `AS OF` temporal queries, `rrf()`, `rerank()`, and zero-setup CSR analytics `CALL algo.pageRank()`, `CALL algo.leiden()`) packed via binary `LPR1` batches
  - One-call budgeted GraphRAG `db.retrieve_context` v4 (BM25 + HNSW + RRF + Forward-Push Local Personalized PageRank + `AS OF` + `[window_start_ms, window_end_ms]` temporal intervals + multi-tenant `.filter(...)` + Ebbinghaus recency decay)
  - Incremental codebase & Markdown vault indexing (`db.index_directory`)
  - Instant Copy-on-Write branching (`db.fork`, `fork.diff_json(&base)`, `db.merge_fork(&fork)`)
  - Single-buffer snapshots (`db.serialize` / `Database::deserialize`) for S3/R2 or IPC
  - Native embeddings & cross-encoder reranking (`embedding::hash_embed`, `embedding::local_embed`, `embedding::local_rerank`)

## Linking `liblattice`

`build.rs` resolves `liblattice` automatically in the following order:

1. **`LATTICE_LIB_DIR`** environment variable, if set.
2. **Repo-local `../../zig-out/lib`** when building inside a LatticeDB checkout after `zig build shared` (emitting `-Wl,-rpath,...` on macOS and Linux so `cargo test` runs out of the box).
3. **System `pkg-config --libs-only-L lattice`** fallback for installed prefixes (`zig build install --prefix /usr/local`).

```bash
# From the repository root:
zig build shared -Doptimize=ReleaseFast
cd bindings/rust
cargo test
```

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

    let note_vec = embedding::hash_embed("Checkout retry storm saturated PG-16 pool", 128)?;

    db.write(|tx| {
        // Canonical entity resolution across aliases & typos
        let pg = tx.resolve_entity("Service", "PostgreSQL", ResolveOptions::default())?;
        let alias_hit = tx.resolve_entity("Service", "Postgre-SQL", ResolveOptions::default())?;
        assert_eq!(pg.node_id, alias_hit.node_id);

        let ids = tx.batch_insert_nodes(&[
            NodeSpec::with_label("Note")
                .prop("title", "INC-402 Root Cause")
                .prop("body", "Checkout retry storm saturated PG-16 pool"),
        ])?;
        tx.set_vector(ids[0], "embedding", &note_vec)?;
        tx.batch_insert_edges(&[EdgeSpec::new(ids[0], pg.node_id, "AFFECTS")])?;
        Ok(())
    })?;

    // Hybrid Cypher query combining BM25 `@@` and HNSW `<=>`
    let rows = db.query(
        "MATCH (n:Note)-[:AFFECTS]->(s:Service)
         WHERE n.body @@ $term
         RETURN n.title AS title, s.name AS service, n.embedding <=> $vec AS dist",
        params! {
            "term" => "retry storm",
            "vec" => note_vec,
        },
    )?;
    for row in &rows.rows {
        println!("{} -> {} (dist={})", row["title"], row["service"], row["dist"]);
    }

    // One-call budgeted Multi-Hop GraphRAG context retrieval
    let ctx = db.retrieve_context(
        &ContextOptions::new("Which database did the retry storm affect?")
            .fts_index("Note", "body")
            .use_hash_embed(true)
            .max_hops(2)
            .max_tokens(600),
    )?;
    println!("GraphRAG context ({} tokens):\n{}", ctx.estimated_tokens, ctx.text);
    Ok(())
}
```

## Tauri v2 Local-AI Integration

Because `Database` is `Send + Sync` and embeds graph, HNSW vectors, BM25 FTS, and GGUF neural embeddings in a single `.ltdb` file inside the app data directory, zero external sidecars or Python servers are needed:

```rust,ignore
use std::sync::Arc;
use latticedb::{ContextOptions, Database, OpenOptions};

pub struct AppState {
    pub db: Arc<Database>,
}

#[tauri::command]
pub fn ask_vault(state: tauri::State<'_, AppState>, question: String) -> Result<String, String> {
    let ctx = state
        .db
        .retrieve_context(
            &ContextOptions::new(question)
                .fts_index("Section", "body")
                .use_hash_embed(true)
                .max_hops(2)
                .max_tokens(1200),
        )
        .map_err(|e| e.to_string())?;
    Ok(ctx.text)
}

// In tauri::Builder::default().setup(|app| { ... }):
// let db_path = app.path().app_data_dir()?.join("vault.ltdb");
// let db = Database::open(db_path, OpenOptions::create().enable_vectors(128))?;
// app.manage(AppState { db: Arc::new(db) });
```

## Copy-on-Write Agent Branching (`fork` / `diff_json` / `merge_fork`)

Give speculative AI agents an isolated, zero-copy writable fork of your live knowledge graph, inspect the diff, and merge atomically:

```rust
use latticedb::{Database, NodeSpec};

fn speculative_agent() -> latticedb::Result<()> {
    let base = Database::in_memory()?;
    base.write(|tx| {
        tx.batch_insert_nodes(&[NodeSpec::with_label("Fact").prop("claim", "v1")])?;
        Ok(())
    })?;

    let branch = base.fork()?;
    branch.write(|tx| {
        tx.batch_insert_nodes(&[NodeSpec::with_label("Fact").prop("claim", "agent hypothesis")])?;
        Ok(())
    })?;

    let diff = branch.diff_json(&base)?;
    println!("branch delta: {diff}");

    let stats = base.merge_fork(&branch)?;
    assert_eq!(stats.nodes_added, 1);
    Ok(())
}
```

## Encrypted Vaults, Temporal Edges, Provenance & Filtered Retrieval (`0.24.0`)

```rust
use latticedb::{
    ContextOptions, Database, ForgetClosureOptions, ForgetMode, OpenOptions, TemporalEdgeOptions,
    Value,
};

fn memory_lifecycle() -> latticedb::Result<()> {
    // Open an XChaCha20-Poly1305 encrypted-at-rest vault (or set $LATTICE_ENCRYPTION_KEY)
    let db = Database::open(
        "agent_vault.ltdb",
        OpenOptions::create()
            .enable_vectors(128)
            .encryption_key("my-vault-passphrase"),
    )?;
    db.create_node_property_index("Entity", "ext_id")?;
    db.create_node_fts_index("Fact", "body")?;

    db.write(|tx| {
        // O(1) idempotent keyed upsert & vector existence probe
        let alice = tx.upsert_node_by_key(
            "Entity",
            "ext_id",
            "user:alice",
            &[("name", Value::from("Alice")), ("tenant", Value::from("acme"))],
        )?;
        let team = tx.upsert_node_by_key(
            "Entity",
            "ext_id",
            "team:storage",
            &[("name", Value::from("Storage"))],
        )?;
        let _has_vec = tx.has_vector(alice.node_id, None)?;

        // SQL:2011 functional temporal relationship assertion & supersession
        tx.assert_temporal_edge(
            &TemporalEdgeOptions::new(alice.node_id, team.node_id, "ASSIGNED_TO", 1_700_000_000_000)
                .prop("role", "Lead"),
        )?;

        // Transitive provenance cascade invalidation (Tombstone or HardDelete)
        let _forgetting = tx.forget_closure(
            &[],
            &ForgetClosureOptions::default()
                .mode(ForgetMode::Tombstone)
                .preserve_property("ext_id"),
        )?;
        Ok(())
    })?;

    // Pre-filtered multi-tenant search & temporal-windowed GraphRAG retrieval (v4)
    let _fts = db.fts_search_filtered("Fact", "body", "storage", 10, "tenant", "acme")?;
    let _ctx = db.retrieve_context(
        &ContextOptions::new("storage lead")
            .fts_index("Fact", "body")
            .window_start_ms(1_690_000_000_000)
            .window_end_ms(1_710_000_000_000)
            .window_strict(true)
            .filter("tenant", "acme"),
    )?;
    Ok(())
}
```
