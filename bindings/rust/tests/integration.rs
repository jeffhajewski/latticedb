use std::collections::BTreeMap;
use std::fs;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::path::PathBuf;
use std::sync::{Arc, Barrier};
use std::thread;
use std::time::{SystemTime, UNIX_EPOCH};

use latticedb::{
    embedding, params, run_cli, version, ContextOptions, Database, EdgeSpec, EntityMatchKind,
    ErrorCode, IndexOptions, LatticeError, NodeSpec, OpenOptions, QueryStage, ResolveOptions,
    Value, VectorMetric,
};

fn unique_temp_dir(prefix: &str) -> PathBuf {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let dir = std::env::temp_dir().join(format!(
        "latticedb_rust_{prefix}_{}_{nanos}",
        std::process::id()
    ));
    fs::create_dir_all(&dir).unwrap();
    dir
}

#[test]
fn version_and_embedded_cli() {
    let ver = version();
    assert_eq!(ver, env!("CARGO_PKG_VERSION"), "unexpected version: {ver}");
    let exit_code = run_cli(&["--version"]);
    assert_eq!(exit_code, 0);
}

#[test]
fn open_file_and_in_memory_and_raii_rollback() {
    let dir = unique_temp_dir("open_raii");
    let db_path = dir.join("test.ltdb");

    {
        let db = Database::open(&db_path, OpenOptions::create()).unwrap();
        let alice_id = db
            .write(|tx| {
                let id = tx.create_node(Some("Person"))?;
                tx.add_label(id, "Engineer")?;
                tx.set_property(id, "name", "Alice")?;
                tx.set_property(id, "commits", 42i64)?;
                let mut meta = BTreeMap::new();
                meta.insert("team".to_owned(), Value::from("Storage"));
                meta.insert(
                    "tags".to_owned(),
                    Value::from(vec![Value::from("rust"), Value::from("zig")]),
                );
                tx.set_property(id, "meta", meta)?;
                Ok(id)
            })
            .unwrap();

        // Error inside db.write must roll back automatically.
        let failed: latticedb::Result<()> = db.write(|tx| {
            let id = tx.create_node(Some("Person"))?;
            tx.set_property(id, "name", "RolledBackOnErr")?;
            Err(LatticeError::new(ErrorCode::Generic, "intentional abort"))
        });
        assert!(failed.is_err());

        // Panic inside db.write must also roll back via RAII Drop and release writer lock!
        let panicked = catch_unwind(AssertUnwindSafe(|| {
            let _ = db.write::<(), _>(|tx| {
                let id = tx.create_node(Some("Person"))?;
                tx.set_property(id, "name", "RolledBackOnPanic")?;
                panic!("simulated panic in write closure");
            });
        }));
        assert!(panicked.is_err());

        // Writer lock must still be free and only Alice should exist.
        db.read(|tx| {
            assert_eq!(
                tx.get_property(alice_id, "name")?.unwrap().as_str(),
                Some("Alice")
            );
            let labels = tx.get_labels(alice_id)?;
            assert!(labels.contains(&"Person".to_owned()));
            assert!(labels.contains(&"Engineer".to_owned()));
            let res = tx.query("MATCH (p:Person) RETURN p.name AS name", ())?;
            assert_eq!(res.rows.len(), 1);
            assert_eq!(res.rows[0]["name"].as_str(), Some("Alice"));
            Ok(())
        })
        .unwrap();

        db.close().unwrap();
    }

    // Reopen persisted file and verify durability.
    let reopened = Database::open(&db_path, OpenOptions::default()).unwrap();
    let res = reopened
        .query("MATCH (p:Person) RETURN p.name AS name, p.commits AS c", ())
        .unwrap();
    assert_eq!(res.rows.len(), 1);
    assert_eq!(res.rows[0]["name"].as_str(), Some("Alice"));
    assert_eq!(res.rows[0]["c"].as_int(), Some(42));
    drop(reopened);

    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn batch_insert_entity_resolution_cypher_hybrid_and_retrieve_context() {
    let db = Database::in_memory_with(OpenOptions::create().enable_vectors(64)).unwrap();
    db.create_node_fts_index("Note", "body").unwrap();
    db.create_node_property_index("Service", "name").unwrap();
    db.create_node_vector_index("Chunk", "vec", 32, VectorMetric::Cosine, 0, 0)
        .unwrap();
    assert!(db.has_node_fts_index("Note", "body").unwrap());
    assert!(db.has_node_vector_index("Chunk", "vec").unwrap());

    let outage_vec = embedding::hash_embed(
        "Billing outage triggered by retry storm against PostgreSQL pool",
        64,
    )
    .unwrap();
    let runbook_vec =
        embedding::hash_embed("Team Atlas owns payment-retry-worker and on-call", 64).unwrap();
    let distractor_vec = embedding::hash_embed(
        "Frontend CSS typography tokens for marketing landing page",
        64,
    )
    .unwrap();

    let (note_a, note_b, note_c, pg_id) = db
        .write(|tx| {
            // Entity resolution: canonical creation, exact match, fuzzy typo match, and alias recording.
            let pg_created =
                tx.resolve_entity("Service", "PostgreSQL", ResolveOptions::default())?;
            assert!(pg_created.created);
            assert_eq!(pg_created.match_kind, EntityMatchKind::Created);

            let pg_exact =
                tx.resolve_entity("Service", "PostgreSQL", ResolveOptions::default())?;
            assert!(!pg_exact.created);
            assert_eq!(pg_exact.node_id, pg_created.node_id);
            assert_eq!(pg_exact.match_kind, EntityMatchKind::Exact);

            // Punctuation/case normalization ("Postgre-SQL" -> "postgresql") matches Exact,
            // while a character typo ("PosgreSQL", edit distance 1) matches Fuzzy and records alias!
            let pg_norm =
                tx.resolve_entity("Service", "Postgre-SQL", ResolveOptions::default())?;
            assert!(!pg_norm.created);
            assert_eq!(pg_norm.node_id, pg_created.node_id);
            assert_eq!(pg_norm.match_kind, EntityMatchKind::Exact);

            let pg_fuzzy =
                tx.resolve_entity("Service", "PosgreSQL", ResolveOptions::default())?;
            assert!(!pg_fuzzy.created);
            assert_eq!(pg_fuzzy.node_id, pg_created.node_id);
            assert_eq!(pg_fuzzy.match_kind, EntityMatchKind::Fuzzy);

            // Subsequent lookup of recorded alias hits Alias directly!
            let pg_alias =
                tx.resolve_entity("Service", "PosgreSQL", ResolveOptions::lookup_only())?;
            assert_eq!(pg_alias.node_id, pg_created.node_id);
            assert_eq!(pg_alias.match_kind, EntityMatchKind::Alias);

            let ids = tx.batch_insert_nodes(&[
                NodeSpec::with_label("Note")
                    .prop("title", "INC-701 Billing Outage")
                    .prop(
                        "body",
                        "Billing outage triggered by retry storm in payment-retry-worker against Postgre-SQL",
                    ),
                NodeSpec::with_label("Note")
                    .prop("title", "Service Ownership: payment-retry-worker")
                    .prop(
                        "body",
                        "Service payment-retry-worker is maintained by Team Atlas in core platform",
                    ),
                NodeSpec::with_label("Note")
                    .prop("title", "Staff Directory: Team Atlas")
                    .prop("body", "Priya Nair is staff principal lead for Team Atlas"),
                NodeSpec::with_label("Note")
                    .prop("title", "Design Tokens")
                    .prop("body", "Frontend CSS typography tokens for marketing landing page"),
            ])?;
            assert_eq!(ids.len(), 4);

            tx.set_vector(ids[0], "embedding", &outage_vec)?;
            tx.set_vector(ids[1], "embedding", &runbook_vec)?;
            tx.set_vector(ids[3], "embedding", &distractor_vec)?;

            let edge_ids = tx.batch_insert_edges(&[
                EdgeSpec::new(ids[0], pg_created.node_id, "IMPACTS").prop("severity", "sev1"),
                EdgeSpec::new(ids[0], ids[1], "CAUSED_BY"),
                EdgeSpec::new(ids[1], ids[2], "OWNED_BY"),
            ])?;
            assert_eq!(edge_ids.len(), 3);

            Ok((ids[0], ids[1], ids[2], pg_created.node_id))
        })
        .unwrap();

    // Cypher BM25 `@@` + HNSW `<=>` hybrid query
    let qvec = embedding::hash_embed("billing outage retry storm", 64).unwrap();
    let cypher_res = db
        .query(
            "MATCH (n:Note)-[:IMPACTS]->(s:Service)
             WHERE n.body @@ $fts AND n.embedding <=> $vec < 1.5
             RETURN id(n) AS nid, id(s) AS sid, n.title AS title, n.embedding <=> $vec AS dist",
            params! {
                "fts" => "billing retry",
                "vec" => qvec.clone(),
            },
        )
        .unwrap();
    assert_eq!(cypher_res.rows.len(), 1);
    assert_eq!(cypher_res.rows[0]["nid"].as_int(), Some(note_a as i64));
    assert_eq!(cypher_res.rows[0]["sid"].as_int(), Some(pg_id as i64));

    // Also test tx.query with vector parameter binding (`lattice_query_bind_vector` + `lattice_result_*`)
    db.read(|tx| {
        let tx_res = tx.query(
            "MATCH (n:Note) WHERE n.embedding <=> $vec < 1.5 RETURN id(n) AS nid ORDER BY n.embedding <=> $vec LIMIT 2",
            params! { "vec" => qvec.clone() },
        )?;
        assert!(!tx_res.rows.is_empty());
        assert_eq!(tx_res.rows[0]["nid"].as_int(), Some(note_a as i64));
        Ok(())
    })
    .unwrap();

    // Test structured query error diagnostics (`query_stage`, `location`)
    let bad_query = db.query("MATCH (n RETURN n", ());
    assert!(bad_query.is_err());
    let err = bad_query.unwrap_err();
    assert_eq!(err.code, ErrorCode::InvalidArg);
    assert_eq!(err.query_stage, Some(QueryStage::Parse));
    assert!(err.location.is_some());

    // Multi-hop GraphRAG `retrieve_context`: starting from "billing outage retry storm",
    // Personalized PageRank walks `note_a -> note_b -> note_c` (Priya Nair), even though
    // `note_c` shares zero words with the query!
    let ctx = db
        .retrieve_context(
            &ContextOptions::new("billing outage retry storm")
                .fts_index("Note", "body")
                .use_hash_embed(true)
                .max_hops(3)
                .max_nodes(10)
                .max_tokens(1000),
        )
        .unwrap();
    let retrieved_ids: Vec<u64> = ctx.nodes.iter().map(|n| n.node_id).collect();
    assert!(retrieved_ids.contains(&note_a), "missing seed hop note_a");
    assert!(retrieved_ids.contains(&note_b), "missing 1-hop note_b");
    assert!(retrieved_ids.contains(&note_c), "missing 2-hop note_c");
    assert!(ctx.text.contains("Priya Nair"));
    assert!(!ctx.edges.is_empty());
}

#[test]
fn fork_diff_merge_serialize_deserialize_index_directory_and_metrics() {
    let db = Database::in_memory_with(OpenOptions::create().enable_vectors(32)).unwrap();
    let v1 = embedding::hash_embed("initial graph knowledge", 32).unwrap();

    let root_id = db
        .write(|tx| {
            let ids = tx.batch_insert_nodes(&[NodeSpec::with_label("Concept")
                .prop("name", "GraphRAG")
                .prop("version", 1i64)])?;
            tx.set_vector(ids[0], "embedding", &v1)?;
            Ok(ids[0])
        })
        .unwrap();

    // Instant Copy-on-Write fork
    let fork = db.fork().unwrap();
    fork.write(|tx| {
        let ids = tx.batch_insert_nodes(&[NodeSpec::with_label("Concept")
            .prop("name", "PersonalizedPageRank")
            .prop("version", 2i64)])?;
        tx.create_edge(root_id, ids[0], "USES")?;
        Ok(())
    })
    .unwrap();

    // Base db is completely isolated before merge.
    let base_count = db
        .query("MATCH (c:Concept) RETURN count(c) AS cnt", ())
        .unwrap();
    assert_eq!(base_count.rows[0]["cnt"].as_int(), Some(1));

    // Structural diff JSON of fork vs base
    let diff = fork.diff_json(&db).unwrap();
    assert!(diff.contains("PersonalizedPageRank"), "diff was: {diff}");

    // Atomic ACID merge_fork
    let merge_stats = db.merge_fork(&fork).unwrap();
    assert_eq!(merge_stats.nodes_added, 1);
    assert_eq!(merge_stats.edges_added, 1);

    // Serialize & Deserialize round-trip
    let snapshot_bytes = db.serialize().unwrap();
    assert!(snapshot_bytes.len() >= 4096);

    let restored = Database::deserialize(&snapshot_bytes, OpenOptions::default()).unwrap();
    let restored_res = restored
        .query(
            "MATCH (a:Concept)-[:USES]->(b:Concept) RETURN a.name AS a, b.name AS b",
            (),
        )
        .unwrap();
    assert_eq!(restored_res.rows.len(), 1);
    assert_eq!(restored_res.rows[0]["a"].as_str(), Some("GraphRAG"));
    assert_eq!(
        restored_res.rows[0]["b"].as_str(),
        Some("PersonalizedPageRank")
    );

    // Prometheus observability export
    let prom = restored.metrics_prometheus().unwrap();
    assert!(
        prom.contains("lattice_"),
        "unexpected prometheus output: {prom}"
    );

    // Incremental directory indexer
    let vault_dir = unique_temp_dir("vault");
    fs::write(
        vault_dir.join("architecture.md"),
        "# Storage Engine\nLinks to [[Transactions]] and mentions `BufferPool`.\n",
    )
    .unwrap();
    fs::write(
        vault_dir.join("Transactions.md"),
        "# Transactions\nSnapshot isolation via MVCC and WAL.\n",
    )
    .unwrap();
    let vault_db = Database::in_memory_with(OpenOptions::create().enable_vectors(64)).unwrap();
    let idx_stats = vault_db
        .index_directory(&vault_dir, &IndexOptions::with_hash_embed(64))
        .unwrap();
    assert_eq!(idx_stats.files_added, 2);
    assert!(idx_stats.sections_created >= 2);
    let _ = fs::remove_dir_all(&vault_dir);
}

#[test]
fn multithreaded_parallel_query_readers() {
    let db = Arc::new(Database::in_memory_with(OpenOptions::create().enable_vectors(32)).unwrap());
    db.create_node_fts_index("Article", "body").unwrap();
    db.create_node_property_index("Article", "idx").unwrap();

    db.write(|tx| {
        let specs: Vec<NodeSpec> = (0..120)
            .map(|i| {
                NodeSpec::with_label("Article").prop("idx", i as i64).prop(
                    "body",
                    format!("Rust concurrent reader article {i} about distributed graph storage"),
                )
            })
            .collect();
        let ids = tx.batch_insert_nodes(&specs)?;
        for (i, &nid) in ids.iter().enumerate() {
            let v = embedding::hash_embed(&format!("article topic {}", i % 12), 32)?;
            tx.set_vector(nid, "embedding", &v)?;
            if i > 0 {
                tx.create_edge(ids[i - 1], nid, "NEXT")?;
            }
        }
        Ok(())
    })
    .unwrap();

    let num_threads = 8;
    let queries_per_thread = 40;
    let barrier = Arc::new(Barrier::new(num_threads));
    let mut handles = Vec::with_capacity(num_threads);

    for tid in 0..num_threads {
        let db_clone = Arc::clone(&db);
        let barrier_clone = Arc::clone(&barrier);
        handles.push(thread::spawn(move || {
            barrier_clone.wait();
            for step in 0..queries_per_thread {
                let target_idx = ((tid * 13 + step * 7) % 119) as i64;
                let res = db_clone
                    .query(
                        "MATCH (a:Article {idx: $idx})-[:NEXT]->(b:Article)
                         WHERE a.body @@ $term
                         RETURN a.idx AS a_idx, b.idx AS b_idx",
                        params! {
                            "idx" => target_idx,
                            "term" => "graph storage",
                        },
                    )
                    .unwrap();
                assert_eq!(res.rows.len(), 1);
                assert_eq!(res.rows[0]["a_idx"].as_int(), Some(target_idx));
                assert_eq!(res.rows[0]["b_idx"].as_int(), Some(target_idx + 1));
            }
        }));
    }

    for h in handles {
        h.join().expect("reader thread panicked");
    }
}

#[test]
fn direct_search_temporal_as_of_backup_and_local_embed_probe() {
    let dir = unique_temp_dir("temporal_backup");
    let db_path = dir.join("main.ltdb");
    let backup_path = dir.join("backup.ltdb");

    let db = Database::open(&db_path, OpenOptions::create().enable_vectors(32)).unwrap();
    db.create_node_fts_index("Fact", "body").unwrap();
    db.create_node_vector_index("Fact", "custom_vec", 16, VectorMetric::Cosine, 0, 0)
        .unwrap();

    let v_2025 = embedding::hash_embed("oncall lead billing service", 32).unwrap();
    let v_2026 = embedding::hash_embed("oncall lead billing service", 32).unwrap();
    let scoped_v = embedding::hash_embed("scoped vector index check", 16).unwrap();

    let (old_id, new_id) = db
        .write(|tx| {
            let ids = tx.batch_insert_nodes(&[
                NodeSpec::with_label("Fact")
                    .prop("body", "Bob led billing service during 2025")
                    .prop("valid_from", 1_000i64)
                    .prop("valid_to", 2_000i64),
                NodeSpec::with_label("Fact")
                    .prop("body", "Alice leads billing service since 2026")
                    .prop("valid_from", 2_000i64),
            ])?;
            tx.set_vector(ids[0], "embedding", &v_2025)?;
            tx.set_vector(ids[1], "embedding", &v_2026)?;
            tx.set_vector(ids[1], "custom_vec", &scoped_v)?;
            Ok((ids[0], ids[1]))
        })
        .unwrap();

    // Direct FTS, global vector search, and scoped vector search
    let fts_hits = db.fts_search("Fact", "body", "billing service", 5).unwrap();
    assert_eq!(fts_hits.len(), 2);

    let vec_hits = db.vector_search(&v_2026, 5, 64).unwrap();
    assert_eq!(vec_hits.len(), 2);

    let scoped_hits = db
        .vector_search_index("Fact", "custom_vec", &scoped_v, 5, 64)
        .unwrap();
    assert_eq!(scoped_hits.len(), 1);
    assert_eq!(scoped_hits[0].node_id, new_id);

    // Temporal AS OF in GraphRAG retrieve_context
    let ctx_2025 = db
        .retrieve_context(
            &ContextOptions::new("billing service")
                .fts_index("Fact", "body")
                .as_of_ms(1_500)
                .max_tokens(400),
        )
        .unwrap();
    assert_eq!(ctx_2025.nodes.len(), 1);
    assert_eq!(ctx_2025.nodes[0].node_id, old_id);

    let ctx_2026 = db
        .retrieve_context(
            &ContextOptions::new("billing service")
                .fts_index("Fact", "body")
                .as_of_ms(2_500)
                .max_tokens(400),
        )
        .unwrap();
    assert_eq!(ctx_2026.nodes.len(), 1);
    assert_eq!(ctx_2026.nodes[0].node_id, new_id);

    // Online hot backup & checkpoint
    let _cp = db.checkpoint(latticedb::CheckpointMode::Truncate).unwrap();
    let bstats = db.backup(&backup_path).unwrap();
    assert!(bstats.bytes_copied >= 4096);

    let backup_db = Database::open(&backup_path, OpenOptions::default().read_only(true)).unwrap();
    let res = backup_db
        .query(
            "MATCH (f:Fact) AS OF $ts RETURN f.body AS body",
            params! { "ts" => 2_500i64 },
        )
        .unwrap();
    assert_eq!(res.rows.len(), 1);
    assert!(res.rows[0]["body"].as_str().unwrap().contains("Alice"));

    // Offline probe of local GGUF model cache (either cached Ok or NotFound without network I/O)
    match embedding::local_embed_info(Some("bge-small"), false) {
        Ok(info) => assert!(info.dimensions > 0),
        Err(e) => assert_eq!(e.code, ErrorCode::NotFound),
    }

    drop(backup_db);
    drop(db);
    let _ = fs::remove_dir_all(&dir);
}
