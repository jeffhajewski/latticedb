use std::collections::BTreeMap;
use std::fs;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::path::PathBuf;
use std::process::Command;
use std::sync::{Arc, Barrier};
use std::thread;
use std::time::{SystemTime, UNIX_EPOCH};

use latticedb::{
    embedding, params, run_cli, version, ContextOptions, Database, EdgeSpec, EntityMatchKind,
    ErrorCode, ForgetClosureOptions, ForgetMode, FtsHit, HierarchyOptions, IndexOptions,
    LatticeError, NodeSpec, OpenOptions, QueryStage, ResolveOptions, Span, TemporalEdgeOptions,
    Value, VectorHit, VectorMetric,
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

#[test]
fn encrypted_vaults_env_and_backup() {
    // Subprocess entry point verifying transparent `LATTICE_ENCRYPTION_KEY` env fallback
    // without mutating process-wide environment variables in the parallel test runner.
    if let Ok(env_vault_path) = std::env::var("LATTICE_RUST_TEST_ENV_VAULT_PATH") {
        // `:memory:` databases must ignore `LATTICE_ENCRYPTION_KEY` when no explicit key is set.
        let mem = Database::in_memory().unwrap();
        mem.write(|tx| {
            tx.create_node(Some("Transient"))?;
            Ok(())
        })
        .unwrap();

        let db = Database::open(&env_vault_path, OpenOptions::create()).unwrap();
        db.write(|tx| {
            let id = tx.create_node(Some("EnvVaultItem"))?;
            tx.set_property(id, "secret", "ENV_KEY_CONFIDENTIAL_PAYLOAD_9912")?;
            Ok(())
        })
        .unwrap();
        db.close().unwrap();

        let reopened = Database::open(&env_vault_path, OpenOptions::default()).unwrap();
        let rows = reopened
            .query("MATCH (n:EnvVaultItem) RETURN n.secret AS secret", ())
            .unwrap();
        assert_eq!(rows.rows.len(), 1);
        assert_eq!(
            rows.rows[0]["secret"].as_str(),
            Some("ENV_KEY_CONFIDENTIAL_PAYLOAD_9912")
        );
        reopened.close().unwrap();
        return;
    }

    let dir = unique_temp_dir("encrypted_vault");
    let vault_path = dir.join("vault.ltdb");
    let backup_path = dir.join("vault_backup.ltdb");
    let env_vault_path = dir.join("env_vault.ltdb");
    let key = b"xchacha20-poly1305-rust-vault-secret-0.24";
    let secret_payload = "TOP_SECRET_RUST_VAULT_PAYLOAD_7741";

    let vec = embedding::hash_embed("encrypted vector search payload", 32).unwrap();

    {
        let db = Database::open(
            &vault_path,
            OpenOptions::create()
                .enable_vectors(32)
                .encryption_key(key.as_slice()),
        )
        .unwrap();
        db.create_node_fts_index("SecretNote", "body").unwrap();

        db.write(|tx| {
            let id = tx.create_node(Some("SecretNote"))?;
            tx.set_property(id, "body", secret_payload)?;
            tx.set_vector(id, "embedding", &vec)?;
            Ok(())
        })
        .unwrap();

        let bstats = db.backup(&backup_path).unwrap();
        assert!(bstats.bytes_copied >= 4096);
        db.close().unwrap();
    }

    // Both primary vault and online backup must bear the `LENC` header and contain zero plaintext.
    for path in [&vault_path, &backup_path] {
        let raw = fs::read(path).unwrap();
        assert_eq!(&raw[0..4], b"LENC");
        assert!(
            !raw.windows(secret_payload.len())
                .any(|w| w == secret_payload.as_bytes()),
            "plaintext leaked in {:?}",
            path
        );
    }

    // Opening without key, with wrong key, or with empty key must fail cleanly.
    let no_key_err = Database::open(&vault_path, OpenOptions::default())
        .err()
        .unwrap();
    assert_eq!(no_key_err.code, ErrorCode::Corruption);

    let wrong_key_err = Database::open(
        &vault_path,
        OpenOptions::default().encryption_key("wrong-passphrase"),
    )
    .err()
    .unwrap();
    assert_eq!(wrong_key_err.code, ErrorCode::Corruption);

    let empty_key_err = Database::open(
        &vault_path,
        OpenOptions::default().encryption_key(Vec::<u8>::new()),
    )
    .err()
    .unwrap();
    assert_eq!(empty_key_err.code, ErrorCode::InvalidArg);

    let wrong_backup_err = Database::open(
        &backup_path,
        OpenOptions::default()
            .read_only(true)
            .encryption_key("wrong-passphrase"),
    )
    .err()
    .unwrap();
    assert_eq!(wrong_backup_err.code, ErrorCode::Corruption);

    // Reopening both primary vault and encrypted backup with the right key restores graph, FTS & HNSW.
    for path in [&vault_path, &backup_path] {
        let reopened = Database::open(
            path,
            OpenOptions::default()
                .read_only(true)
                .encryption_key(key.as_slice()),
        )
        .unwrap();
        let res = reopened
            .query("MATCH (n:SecretNote) RETURN n.body AS body", ())
            .unwrap();
        assert_eq!(res.rows.len(), 1);
        assert_eq!(res.rows[0]["body"].as_str(), Some(secret_payload));

        let fts_hits = reopened
            .fts_search("SecretNote", "body", secret_payload, 5)
            .unwrap();
        assert_eq!(fts_hits.len(), 1);

        let vec_hits = reopened.vector_search(&vec, 5, 64).unwrap();
        assert_eq!(vec_hits.len(), 1);
        reopened.close().unwrap();
    }

    // Verify `LATTICE_ENCRYPTION_KEY` environment fallback in an isolated child process.
    let child_out = Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "encrypted_vaults_env_and_backup", "--nocapture"])
        .env("LATTICE_RUST_TEST_ENV_VAULT_PATH", &env_vault_path)
        .env("LATTICE_ENCRYPTION_KEY", "env-fallback-passphrase-2026")
        .output()
        .unwrap();
    assert!(
        child_out.status.success(),
        "env fallback child failed: stdout={} stderr={}",
        String::from_utf8_lossy(&child_out.stdout),
        String::from_utf8_lossy(&child_out.stderr)
    );

    let env_raw = fs::read(&env_vault_path).unwrap();
    assert_eq!(&env_raw[0..4], b"LENC");
    assert_eq!(
        Database::open(&env_vault_path, OpenOptions::default())
            .err()
            .unwrap()
            .code,
        ErrorCode::Corruption
    );
    let env_reopened = Database::open(
        &env_vault_path,
        OpenOptions::default().encryption_key("env-fallback-passphrase-2026"),
    )
    .unwrap();
    let env_rows = env_reopened
        .query("MATCH (n:EnvVaultItem) RETURN n.secret AS secret", ())
        .unwrap();
    assert_eq!(
        env_rows.rows[0]["secret"].as_str(),
        Some("ENV_KEY_CONFIDENTIAL_PAYLOAD_9912")
    );
    env_reopened.close().unwrap();

    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn upsert_by_key_has_vector_temporal_edges_and_forget_closure() {
    let db = Database::in_memory_with(OpenOptions::create().enable_vectors(32)).unwrap();
    db.create_node_fts_index("Chunk", "body").unwrap();
    db.create_node_fts_index("Claim", "body").unwrap();
    db.create_node_vector_index("Account", "profile_vec", 16, VectorMetric::Cosine, 0, 0)
        .unwrap();

    // 1. `upsert_node_by_key` refuses to degrade to O(N) scan without a declared PropertyIndex.
    let missing_idx_err = db
        .write(|tx| {
            tx.upsert_node_by_key(
                "Account",
                "ext_id",
                "acct-1",
                &[("name", Value::from("Acme"))],
            )
        })
        .unwrap_err();
    assert_eq!(missing_idx_err.code, ErrorCode::Unsupported);

    db.create_node_property_index("Account", "ext_id").unwrap();

    let v32 = embedding::hash_embed("acme enterprise account embedding", 32).unwrap();
    let v16 = embedding::hash_embed("acme scoped profile vector", 16).unwrap();

    let acct_id = db
        .write(|tx| {
            let first = tx.upsert_node_by_key(
                "Account",
                "ext_id",
                "acct-1",
                &[
                    ("name", Value::from("Acme Corp")),
                    ("tier", Value::from(1i64)),
                ],
            )?;
            assert!(first.created);

            let second = tx.upsert_node_by_key(
                "Account",
                "ext_id",
                "acct-1",
                &[
                    ("name", Value::from("Acme Global")),
                    ("tier", Value::from(2i64)),
                ],
            )?;
            assert!(!second.created);
            assert_eq!(second.node_id, first.node_id);
            assert_eq!(
                tx.get_property(first.node_id, "name")?.unwrap().as_str(),
                Some("Acme Global")
            );
            assert_eq!(
                tx.get_property(first.node_id, "tier")?.unwrap().as_int(),
                Some(2)
            );

            // 2. O(1) `has_vector` existence probes (global default + scoped index).
            assert!(!tx.has_vector(first.node_id, None)?);
            assert!(!tx.has_vector(first.node_id, Some("profile_vec"))?);

            tx.set_vector(first.node_id, "embedding", &v32)?;
            assert!(tx.has_vector(first.node_id, None)?);
            assert!(tx.has_vector(first.node_id, Some("embedding"))?);
            assert!(!tx.has_vector(first.node_id, Some("profile_vec"))?);

            tx.set_vector(first.node_id, "profile_vec", &v16)?;
            assert!(tx.has_vector(first.node_id, Some("profile_vec"))?);
            Ok(first.node_id)
        })
        .unwrap();

    db.read(|tx| {
        assert!(tx.has_vector(acct_id, None)?);
        assert!(tx.has_vector(acct_id, Some("profile_vec"))?);
        assert_eq!(
            tx.has_vector(999_999, None).unwrap_err().code,
            ErrorCode::NotFound
        );
        Ok(())
    })
    .unwrap();

    // 3. `assert_temporal_edge` + Cypher `AS OF` time-travel queries.
    db.write(|tx| {
        let nodes = tx.batch_insert_nodes(&[
            NodeSpec::with_label("Engineer").prop("name", "Maya"),
            NodeSpec::with_label("Team").prop("name", "Storage"),
            NodeSpec::with_label("Team").prop("name", "Query"),
        ])?;
        let (maya, storage, query_team) = (nodes[0], nodes[1], nodes[2]);

        let e1 = tx.assert_temporal_edge(
            &TemporalEdgeOptions::new(maya, storage, "ASSIGNED_TO", 1_000).prop("role", "IC"),
        )?;
        assert_eq!(e1.superseded_count, 0);

        // Coalesce active edge to the same target in place.
        let e1_coalesced = tx.assert_temporal_edge(
            &TemporalEdgeOptions::new(maya, storage, "ASSIGNED_TO", 1_200)
                .prop("role", "Staff Lead"),
        )?;
        assert_eq!(e1_coalesced.edge_id, e1.edge_id);
        assert_eq!(e1_coalesced.superseded_count, 0);

        // Supersede active edge when switching to a new target at t = 2_000.
        let e2 = tx.assert_temporal_edge(
            &TemporalEdgeOptions::new(maya, query_team, "ASSIGNED_TO", 2_000)
                .prop("role", "Principal"),
        )?;
        assert_ne!(e2.edge_id, e1.edge_id);
        assert_eq!(e2.superseded_count, 1);
        assert_eq!(
            tx.get_edge_property(e1.edge_id, "valid_to")?
                .unwrap()
                .as_int(),
            Some(2_000)
        );
        Ok(())
    })
    .unwrap();

    let as_of_1500 = db
        .query(
            "MATCH (:Engineer {name: 'Maya'})-[r:ASSIGNED_TO]->(t:Team) AS OF 1500
             RETURN t.name AS team, r.role AS role",
            (),
        )
        .unwrap();
    assert_eq!(as_of_1500.rows.len(), 1);
    assert_eq!(as_of_1500.rows[0]["team"].as_str(), Some("Storage"));
    assert_eq!(as_of_1500.rows[0]["role"].as_str(), Some("Staff Lead"));

    let as_of_2500 = db
        .query(
            "MATCH (:Engineer {name: 'Maya'})-[r:ASSIGNED_TO]->(t:Team) AS OF 2500
             RETURN t.name AS team, r.role AS role",
            (),
        )
        .unwrap();
    assert_eq!(as_of_2500.rows.len(), 1);
    assert_eq!(as_of_2500.rows[0]["team"].as_str(), Some("Query"));
    assert_eq!(as_of_2500.rows[0]["role"].as_str(), Some("Principal"));

    // 4. `forget_closure`: `ForgetMode::Tombstone` (default) & `ForgetMode::HardDelete`.
    let (doc1, chunk1, claim1, summary1, keeper) = db
        .write(|tx| {
            let ids = tx.batch_insert_nodes(&[
                NodeSpec::with_label("Document")
                    .label("Active")
                    .prop("external_id", "doc-gdpr-1")
                    .prop("title", "Customer Record"),
                NodeSpec::with_label("Chunk")
                    .label("Active")
                    .prop("external_id", "chunk-gdpr-1")
                    .prop("body", "erasable biometric passport phrase"),
                NodeSpec::with_label("Claim")
                    .label("Active")
                    .prop("external_id", "claim-gdpr-1")
                    .prop("body", "derived passport verification claim"),
                NodeSpec::with_label("Summary")
                    .label("Active")
                    .prop("external_id", "sum-gdpr-1")
                    .prop("text", "compiled customer summary"),
                NodeSpec::with_label("Chunk")
                    .label("Active")
                    .prop("external_id", "chunk-keep")
                    .prop("body", "retained public architecture overview"),
            ])?;
            tx.set_vector(ids[1], "embedding", &v32)?;
            tx.set_vector(ids[4], "embedding", &v32)?;
            tx.batch_insert_edges(&[
                EdgeSpec::new(ids[0], ids[1], "HAS_CHUNK"),
                EdgeSpec::new(ids[2], ids[1], "EVIDENCED_BY"),
                EdgeSpec::new(ids[3], ids[2], "DERIVED_FROM"),
            ])?;

            let stats = tx.forget_closure(
                &[ids[0]],
                &ForgetClosureOptions::default()
                    .preserve_property("external_id")
                    .remove_labels(["Active"])
                    .timestamp_ms(9_500),
            )?;
            assert_eq!(stats.roots_processed, 1);
            assert_eq!(stats.derived_affected, 3);
            Ok((ids[0], ids[1], ids[2], ids[3], ids[4]))
        })
        .unwrap();

    // Tombstone preserves topology + `external_id`, sets `deleted` / `deleted_at`, and scrubs vectors & FTS.
    db.read(|tx| {
        for nid in [doc1, chunk1, claim1, summary1] {
            assert!(tx.node_exists(nid)?);
            assert_eq!(
                tx.get_property(nid, "deleted")?.unwrap().as_bool(),
                Some(true)
            );
            assert_eq!(
                tx.get_property(nid, "deleted_at")?.unwrap().as_int(),
                Some(9_500)
            );
            assert!(tx.get_property(nid, "external_id")?.is_some());
            assert!(tx.get_property(nid, "body")?.is_none());
            assert!(!tx.get_labels(nid)?.contains(&"Active".to_owned()));
            assert!(!tx.has_vector(nid, None)?);
        }
        assert!(tx.has_vector(keeper, None)?);
        Ok(())
    })
    .unwrap();
    assert!(db
        .fts_search("Chunk", "body", "passport", 5)
        .unwrap()
        .is_empty());
    assert_eq!(
        db.fts_search("Chunk", "body", "architecture", 5)
            .unwrap()
            .len(),
        1
    );

    // `ForgetMode::HardDelete` detach-deletes the entire transitive provenance closure.
    db.write(|tx| {
        let ids = tx.batch_insert_nodes(&[
            NodeSpec::with_label("Document").prop("title", "Ephemeral Session"),
            NodeSpec::with_label("Chunk").prop("body", "ephemeral transcript chunk"),
            NodeSpec::with_label("Claim").prop("body", "ephemeral extracted claim"),
        ])?;
        tx.batch_insert_edges(&[
            EdgeSpec::new(ids[0], ids[1], "HAS_CHUNK"),
            EdgeSpec::new(ids[2], ids[1], "COMPILED_FROM"),
        ])?;

        let stats = tx.forget_closure(
            &[ids[0]],
            &ForgetClosureOptions::new().mode(ForgetMode::HardDelete),
        )?;
        assert_eq!(stats.roots_processed, 1);
        assert_eq!(stats.derived_affected, 2);
        for nid in ids {
            assert!(!tx.node_exists(nid)?);
        }
        Ok(())
    })
    .unwrap();
}

#[test]
fn prefiltered_search_context_v4_and_csr_graph_analytics() {
    let db = Database::in_memory_with(OpenOptions::create().enable_vectors(32)).unwrap();
    db.create_node_property_index("Doc", "tenant").unwrap();
    db.create_node_fts_index("Doc", "body").unwrap();
    db.create_node_vector_index("Doc", "title_vec", 16, VectorMetric::Cosine, 0, 0)
        .unwrap();

    let target_vec = embedding::hash_embed("consensus raft replication quorum", 32).unwrap();
    let scoped_vec = embedding::hash_embed("scoped title consensus vector", 16).unwrap();

    let (acme_old, acme_window, acme_hop) = db
        .write(|tx| {
            // Flood index with 24 high-scoring distractor documents from `tenant_noisy`
            // that would completely starve an unfiltered top-2 search.
            let noisy_specs: Vec<NodeSpec> = (0..24)
                .map(|i| {
                    NodeSpec::with_label("Doc")
                        .prop("tenant", "tenant_noisy")
                        .prop(
                            "body",
                            format!("consensus raft replication quorum noisy doc {i}"),
                        )
                        .prop("valid_from", 3_000i64)
                        .prop("valid_to", 4_000i64)
                })
                .collect();
            let noisy_ids = tx.batch_insert_nodes(&noisy_specs)?;
            for nid in noisy_ids {
                tx.set_vector(nid, "embedding", &target_vec)?;
                tx.set_vector(nid, "title_vec", &scoped_vec)?;
            }

            // Insert 3 `tenant_acme` nodes across two distinct temporal windows.
            let acme_ids = tx.batch_insert_nodes(&[
                NodeSpec::with_label("Doc")
                    .prop("tenant", "tenant_acme")
                    .prop("title", "Acme Q1 Legacy Consensus")
                    .prop("body", "consensus raft replication quorum legacy window")
                    .prop("valid_from", 1_000i64)
                    .prop("valid_to", 2_000i64),
                NodeSpec::with_label("Doc")
                    .prop("tenant", "tenant_acme")
                    .prop("title", "Acme Q3 Raft Upgrade")
                    .prop("body", "consensus raft replication quorum active window")
                    .prop("valid_from", 3_000i64)
                    .prop("valid_to", 4_000i64),
                NodeSpec::with_label("Doc")
                    .prop("tenant", "tenant_acme")
                    .prop("title", "Acme Quorum Runbook")
                    .prop("body", "quorum failover runbook owned by storage SRE")
                    .prop("valid_from", 3_200i64)
                    .prop("valid_to", 3_900i64),
            ])?;
            tx.set_vector(acme_ids[0], "embedding", &target_vec)?;
            tx.set_vector(acme_ids[1], "embedding", &target_vec)?;
            tx.set_vector(acme_ids[1], "title_vec", &scoped_vec)?;
            tx.create_edge(acme_ids[1], acme_ids[2], "REFERENCES")?;
            Ok((acme_ids[0], acme_ids[1], acme_ids[2]))
        })
        .unwrap();

    // 1. Pre-filtered HNSW vector search (Database & Transaction; global, label-global & scoped).
    let global_hits: Vec<VectorHit> = db
        .vector_search_filtered(None, None, &target_vec, 2, 64, "tenant", "tenant_acme")
        .unwrap();
    assert_eq!(global_hits.len(), 2);
    for hit in &global_hits {
        assert!(hit.node_id == acme_old || hit.node_id == acme_window);
    }

    let label_hits = db
        .vector_search_filtered(
            Some("Doc"),
            None,
            &target_vec,
            2,
            64,
            "tenant",
            "tenant_acme",
        )
        .unwrap();
    assert_eq!(label_hits.len(), 2);

    let scoped_hits = db
        .vector_search_filtered(
            Some("Doc"),
            Some("title_vec"),
            &scoped_vec,
            2,
            64,
            "tenant",
            "tenant_acme",
        )
        .unwrap();
    assert_eq!(scoped_hits.len(), 1);
    assert_eq!(scoped_hits[0].node_id, acme_window);

    // 2. Pre-filtered BM25 FTS search (Database & Transaction).
    let fts_hits: Vec<FtsHit> = db
        .fts_search_filtered("Doc", "body", "consensus raft", 2, "tenant", "tenant_acme")
        .unwrap();
    assert_eq!(fts_hits.len(), 2);
    for hit in &fts_hits {
        assert!(hit.node_id == acme_old || hit.node_id == acme_window);
    }

    // 3. `ContextOptions` v4 with `.window_start_ms`, `.window_end_ms`, `.window_strict(true)`, `.filter(...)`.
    let ctx_opts = ContextOptions::new("consensus raft")
        .fts_index("Doc", "body")
        .query_vector(target_vec.clone())
        .window_start_ms(2_900)
        .window_end_ms(4_100)
        .window_strict(true)
        .filter("tenant", "tenant_acme")
        .max_hops(2)
        .max_tokens(800);

    let ctx = db.retrieve_context(&ctx_opts).unwrap();
    let ctx_ids: Vec<u64> = ctx.nodes.iter().map(|n| n.node_id).collect();
    assert!(ctx_ids.contains(&acme_window));
    assert!(ctx_ids.contains(&acme_hop));
    assert!(
        !ctx_ids.contains(&acme_old),
        "strict window [2900, 4100] must exclude [1000, 2000)"
    );
    assert_eq!(ctx_ids.len(), 2, "must exclude all tenant_noisy nodes");

    db.read(|tx| {
        let tx_vhits = tx.vector_search_filtered(
            Some("Doc"),
            Some("title_vec"),
            &scoped_vec,
            2,
            64,
            "tenant",
            "tenant_acme",
        )?;
        assert_eq!(tx_vhits.len(), 1);
        assert_eq!(tx_vhits[0].node_id, acme_window);

        let tx_fhits =
            tx.fts_search_filtered("Doc", "body", "consensus raft", 2, "tenant", "tenant_acme")?;
        assert_eq!(tx_fhits.len(), 2);

        let tx_ctx = tx.retrieve_context(&ctx_opts)?;
        assert_eq!(tx_ctx.nodes.len(), 2);
        Ok(())
    })
    .unwrap();

    // 4. Native CSR Graph Analytics (`CALL algo.pageRank()` & `CALL algo.leiden()`).
    let algo_db = Database::in_memory().unwrap();
    algo_db
        .write(|tx| {
            // Community A clique {A0, A1, A2, A3} where A0 is also the citation star hub,
            // bridged by a single weak edge to Community B clique {B0, B1, B2, B3}.
            let ids = tx.batch_insert_nodes(&[
                NodeSpec::with_label("Paper").prop("name", "A0"),
                NodeSpec::with_label("Paper").prop("name", "A1"),
                NodeSpec::with_label("Paper").prop("name", "A2"),
                NodeSpec::with_label("Paper").prop("name", "A3"),
                NodeSpec::with_label("Paper").prop("name", "B0"),
                NodeSpec::with_label("Paper").prop("name", "B1"),
                NodeSpec::with_label("Paper").prop("name", "B2"),
                NodeSpec::with_label("Paper").prop("name", "B3"),
            ])?;
            let mut edges = Vec::new();
            for i in 0..4 {
                for j in (i + 1)..4 {
                    edges.push(EdgeSpec::new(ids[j], ids[i], "CITES"));
                    edges.push(EdgeSpec::new(ids[i], ids[j], "CITES"));
                }
            }
            for i in 4..8 {
                for j in (i + 1)..8 {
                    edges.push(EdgeSpec::new(ids[j], ids[i], "CITES"));
                    edges.push(EdgeSpec::new(ids[i], ids[j], "CITES"));
                }
            }
            // Extra cross-clique citation pointing into A0 makes A0 the unique global PageRank leader,
            // while preserving strong barbell modularity between {A0..A3} and {B0..B3}.
            edges.push(EdgeSpec::new(ids[4], ids[0], "CITES"));
            tx.batch_insert_edges(&edges)?;
            Ok(())
        })
        .unwrap();

    let pr = algo_db
        .query(
            "CALL algo.pageRank() YIELD node, score, rank
             RETURN node.name AS name, score, rank ORDER BY rank ASC",
            (),
        )
        .unwrap();
    assert_eq!(pr.rows.len(), 8);
    assert_eq!(pr.rows[0]["name"].as_str(), Some("A0"));
    assert_eq!(pr.rows[0]["rank"].as_int(), Some(1));
    let total_pr: f64 = pr.rows.iter().map(|r| r["score"].as_float().unwrap()).sum();
    assert!((total_pr - 1.0).abs() < 1e-5, "PageRank sum was {total_pr}");

    let leiden = algo_db
        .query(
            "CALL algo.leiden() YIELD node, communityId, communitySize, modularity
             RETURN node.name AS name, communityId, communitySize, modularity",
            (),
        )
        .unwrap();
    assert_eq!(leiden.rows.len(), 8);
    let mut comm_by_name = BTreeMap::new();
    for row in &leiden.rows {
        let name = row["name"].as_str().unwrap().to_owned();
        let cid = row["communityId"].as_int().unwrap();
        let q = row["modularity"].as_float().unwrap();
        assert!(q > 0.3, "expected barbell modularity > 0.3, got {q}");
        comm_by_name.insert(name, cid);
    }
    assert_eq!(comm_by_name["A0"], comm_by_name["A1"]);
    assert_eq!(comm_by_name["A0"], comm_by_name["A2"]);
    assert_eq!(comm_by_name["A0"], comm_by_name["A3"]);
    assert_eq!(comm_by_name["B0"], comm_by_name["B1"]);
    assert_eq!(comm_by_name["B0"], comm_by_name["B2"]);
    assert_eq!(comm_by_name["B0"], comm_by_name["B3"]);
    assert_ne!(comm_by_name["A0"], comm_by_name["B0"]);
}

#[test]
fn community_hierarchy_summaries_and_global_graphrag_context() {
    let db = Database::in_memory().unwrap();
    db.create_node_fts_index("Service", "description").unwrap();

    let auth_anchor = db
        .write(|tx| {
            let ids = tx.batch_insert_nodes(&[
                NodeSpec::with_label("Service")
                    .prop("name", "AuthGateway")
                    .prop("description", "OAuth2 login gateway and JWT token ingress"),
                NodeSpec::with_label("Service")
                    .prop("name", "JwtSigner")
                    .prop("description", "Ed25519 JWT signing and key rotation"),
                NodeSpec::with_label("Service")
                    .prop("name", "PasskeyMfa")
                    .prop("description", "WebAuthn hardware passkey MFA verification"),
                NodeSpec::with_label("Service")
                    .prop("name", "SessionVault")
                    .prop("description", "Revocable session state cache"),
                NodeSpec::with_label("Service")
                    .prop("name", "LedgerCore")
                    .prop("description", "Double-entry ledger journal postings"),
                NodeSpec::with_label("Service")
                    .prop("name", "PaymentCapture")
                    .prop("description", "PCI card authorization and capture"),
                NodeSpec::with_label("Service")
                    .prop("name", "TaxCalculator")
                    .prop(
                        "description",
                        "Jurisdictional VAT and sales tax calculation",
                    ),
                NodeSpec::with_label("Service")
                    .prop("name", "PayoutEngine")
                    .prop("description", "Automated merchant settlement payouts"),
            ])?;
            let mut edges = Vec::new();
            for i in 0..4 {
                for j in (i + 1)..4 {
                    edges.push(EdgeSpec::new(ids[i], ids[j], "CALLS"));
                    edges.push(EdgeSpec::new(ids[j], ids[i], "CALLS"));
                }
            }
            for i in 4..8 {
                for j in (i + 1)..8 {
                    edges.push(EdgeSpec::new(ids[i], ids[j], "CALLS"));
                    edges.push(EdgeSpec::new(ids[j], ids[i], "CALLS"));
                }
            }
            edges.push(EdgeSpec::new(ids[0], ids[4], "CALLS"));
            tx.batch_insert_edges(&edges)?;
            Ok(ids[0])
        })
        .unwrap();

    let hopts = HierarchyOptions::new()
        .levels(2)
        .base_resolution(1.0)
        .resolution_scale(0.35)
        .label("Service")
        .relationship_type("CALLS");
    let stats1 = db.refresh_hierarchy(&hopts).unwrap();
    assert!(stats1.levels_built >= 1);
    assert!(stats1.communities_created >= 2);
    assert_eq!(stats1.communities_updated, 0);
    assert_eq!(stats1.communities_unchanged, 0);
    assert!(stats1.modularity > 0.2);

    let comms = db
        .query(
            "MATCH (c:Community)
             RETURN id(c) AS cid, c.extractive_summary AS extractive, c.dirty AS dirty
             ORDER BY c.level DESC, cid ASC",
            (),
        )
        .unwrap();
    assert_eq!(comms.rows.len(), stats1.communities_created as usize);

    let mut ledger_cid: Option<u64> = None;
    let mut other_cids: Vec<u64> = Vec::new();
    for row in &comms.rows {
        assert_eq!(row["dirty"].as_bool(), Some(true));
        let cid = row["cid"].as_int().unwrap() as u64;
        let ext = row["extractive"].as_str().unwrap();
        if ledger_cid.is_none() && ext.contains("LedgerCore") {
            ledger_cid = Some(cid);
        } else {
            other_cids.push(cid);
        }
    }
    let ledger_cid = ledger_cid.expect("expected a Community covering LedgerCore");

    // Set custom summary on Database directly AND via Transaction::set_community_summary
    db.set_community_summary(
        ledger_cid,
        "Treasury & Settlement Subsystem: double-entry ledger accounting, PCI payment capture, tax compliance, and merchant payout orchestration.",
    )
    .unwrap();

    db.write(|tx| {
        for cid in &other_cids {
            tx.set_community_summary(*cid, &format!("Curated architecture summary for {cid}"))?;
        }
        Ok(())
    })
    .unwrap();

    // Read-only transaction must reject set_community_summary with ErrorCode::ReadOnly
    db.read(|tx| {
        let err = tx
            .set_community_summary(ledger_cid, "illegal write")
            .unwrap_err();
        assert_eq!(err.code, ErrorCode::ReadOnly);
        Ok(())
    })
    .unwrap();

    // Zero-mutation refresh reports all communities unchanged and preserves custom summaries
    let stats2 = db.refresh_hierarchy(&hopts).unwrap();
    assert_eq!(stats2.communities_unchanged, stats1.communities_created);
    assert_eq!(stats2.communities_created, 0);
    assert_eq!(stats2.communities_updated, 0);

    // Mutate only the Auth cluster; incremental refresh keeps unrelated Ledger summary clean
    db.write(|tx| {
        let nid = tx.create_node(Some("Service"))?;
        tx.set_property(nid, "name", "DeviceAttestor")?;
        tx.set_property(nid, "description", "Hardware TPM attestation verifier")?;
        tx.create_edge(nid, auth_anchor, "CALLS")?;
        Ok(())
    })
    .unwrap();

    let stats3 = db.refresh_hierarchy(&hopts).unwrap();
    assert!(stats3.communities_updated >= 1);
    assert!(stats3.communities_unchanged >= 1);

    // Global GraphRAG retrieve_context blends Global :Community themes with Local PPR entities
    let ctx = db
        .retrieve_context(
            &ContextOptions::new("Treasury & Settlement Subsystem merchant payout orchestration")
                .max_nodes(6)
                .max_tokens(1200),
        )
        .unwrap();
    assert!(
        ctx.text.contains("=== Global Community Themes ==="),
        "expected Global Community Themes header in:\n{}",
        ctx.text
    );
    assert!(ctx.text.contains("Treasury & Settlement Subsystem"));
    assert!(!ctx.nodes.is_empty());
}

#[test]
fn snapshot_manifest_diff_inspect_and_apply_plaintext_and_encrypted() {
    // 1. Plaintext database snapshot manifest, bootstrap & incremental delta, inspect, and apply
    let db = Database::in_memory().unwrap();
    db.write(|tx| {
        let specs: Vec<NodeSpec> = (0..64)
            .map(|i| {
                NodeSpec::with_label("Item")
                    .prop("idx", i as i64)
                    .prop("payload", format!("item-{i}-{}", "p".repeat(160)))
            })
            .collect();
        tx.batch_insert_nodes(&specs)?;
        Ok(())
    })
    .unwrap();

    let v1_bytes = db.serialize().unwrap();
    let v1_manifest = db.snapshot_manifest().unwrap();
    assert_eq!(
        Database::snapshot_manifest_bytes(&v1_bytes).unwrap(),
        v1_manifest
    );

    // Bootstrap delta (base_manifest = None) reconstructs v1_bytes from None
    let boot_delta = db.snapshot_diff(None).unwrap();
    let boot_info = Database::snapshot_inspect_delta(&boot_delta).unwrap();
    assert!(!boot_info.is_encrypted);
    assert!(boot_info.is_bootstrap);
    assert_eq!(boot_info.block_size, 4096);
    assert_eq!(boot_info.base_blocks, 0);
    assert!(boot_info.target_blocks >= 4);
    assert_eq!(boot_info.changed_blocks, boot_info.target_blocks);
    assert_eq!(boot_info.delta_bytes, boot_delta.len() as u64);
    assert_eq!(boot_info.target_file_bytes, v1_bytes.len() as u64);
    assert_eq!(
        Database::snapshot_apply_bytes(None, &boot_delta).unwrap(),
        v1_bytes
    );

    // Small v2 mutation modifies only a fraction of 4 KB blocks
    db.query(
        "MATCH (i:Item {idx: 5}) SET i.payload = 'updated-v2-item-5', i.rev = 2",
        (),
    )
    .unwrap();
    db.query(
        "CREATE (:Item {idx: 64, payload: 'appended-v2-item-64', rev: 2})",
        (),
    )
    .unwrap();

    let v2_bytes = db.serialize().unwrap();
    let inc_delta = db.snapshot_diff(Some(&v1_manifest)).unwrap();
    assert_eq!(
        Database::snapshot_diff_bytes(Some(&v1_manifest), &v2_bytes).unwrap(),
        inc_delta
    );

    let info = Database::snapshot_inspect_delta(&inc_delta).unwrap();
    assert!(!info.is_encrypted);
    assert!(!info.is_bootstrap);
    assert_eq!(info.block_size, 4096);
    assert!(info.changed_blocks > 0);
    assert!(info.changed_blocks < info.target_blocks);
    assert!(info.unchanged_blocks > 0);
    assert_eq!(
        info.changed_blocks + info.unchanged_blocks,
        info.target_blocks
    );
    assert_eq!(info.target_file_bytes, v2_bytes.len() as u64);
    assert!(info.savings_ratio > 0.0);

    let patched_v2 = Database::snapshot_apply_bytes(Some(&v1_bytes), &inc_delta).unwrap();
    assert_eq!(patched_v2, v2_bytes);

    let restored = Database::deserialize(&patched_v2, OpenOptions::default()).unwrap();
    let cnt = restored
        .query("MATCH (i:Item) RETURN count(i) AS total", ())
        .unwrap();
    assert_eq!(cnt.rows[0]["total"].as_int(), Some(65));
    let row5 = restored
        .query(
            "MATCH (i:Item {idx: 5}) RETURN i.payload AS p, i.rev AS r",
            (),
        )
        .unwrap();
    assert_eq!(row5.rows[0]["p"].as_str(), Some("updated-v2-item-5"));
    assert_eq!(row5.rows[0]["r"].as_int(), Some(2));

    // 2. Zero-knowledge encrypted (`LENC`) database snapshot manifest, diff, inspect, and apply
    let dir = unique_temp_dir("encrypted_snapshot_delta");
    let enc_path = dir.join("vault.ltdb");
    let replica_path = dir.join("replica.ltdb");
    let secret_key = b"zero-knowledge-vault-secret-key!";

    let enc_db = Database::open(
        &enc_path,
        OpenOptions::create().encryption_key(secret_key.to_vec()),
    )
    .unwrap();

    enc_db
        .write(|tx| {
            let specs: Vec<NodeSpec> = (0..64)
                .map(|i| {
                    NodeSpec::with_label("Secret").prop("slot", i as i64).prop(
                        "ciphertext_note",
                        format!("classified-{i}-{}", "z".repeat(160)),
                    )
                })
                .collect();
            tx.batch_insert_nodes(&specs)?;
            Ok(())
        })
        .unwrap();

    // Quiesce & export LSM1 manifest on the live encrypted database, then read raw LENC ciphertext
    let enc_v1_manifest = enc_db.snapshot_manifest().unwrap();
    let enc_v1_raw = fs::read(&enc_path).unwrap();
    assert_eq!(&enc_v1_raw[0..4], b"LENC");
    // Zero-knowledge manifest computation from raw LENC bytes requires NO encryption key
    assert_eq!(
        Database::snapshot_manifest_bytes(&enc_v1_raw).unwrap(),
        enc_v1_manifest
    );

    // Mutate one node in the encrypted vault and export incremental zero-knowledge LSD1 delta
    enc_db
        .query(
            "MATCH (s:Secret {slot: 11}) SET s.ciphertext_note = 'rotated-secret-v2'",
            (),
        )
        .unwrap();
    enc_db
        .query(
            "CREATE (:Secret {slot: 64, ciphertext_note: 'added-secret-v2'})",
            (),
        )
        .unwrap();

    let enc_delta = enc_db.snapshot_diff(Some(&enc_v1_manifest)).unwrap();
    let enc_info = Database::snapshot_inspect_delta(&enc_delta).unwrap();
    assert!(enc_info.is_encrypted);
    assert!(!enc_info.is_bootstrap);
    assert!(enc_info.changed_blocks > 0);
    assert!(enc_info.changed_blocks < enc_info.target_blocks);
    assert!(enc_info.unchanged_blocks > 0);
    assert!(enc_info.savings_ratio > 0.0);

    // Untrusted sync server applies LSD1 delta onto v1 LENC ciphertext WITHOUT the encryption key
    let enc_v2_patched = Database::snapshot_apply_bytes(Some(&enc_v1_raw), &enc_delta).unwrap();
    assert_eq!(&enc_v2_patched[0..4], b"LENC");
    fs::write(&replica_path, &enc_v2_patched).unwrap();

    enc_db.close().unwrap();

    // Wrong key cannot open the patched replica
    assert!(Database::open(
        &replica_path,
        OpenOptions::default().encryption_key(b"wrong-key-must-fail".to_vec()),
    )
    .is_err());

    // Authorized client opens patched LENC replica with secret_key and verifies v1 + v2 records
    let replica_db = Database::open(
        &replica_path,
        OpenOptions::default().encryption_key(secret_key.to_vec()),
    )
    .unwrap();
    let total_secrets = replica_db
        .query("MATCH (s:Secret) RETURN count(s) AS cnt", ())
        .unwrap();
    assert_eq!(total_secrets.rows[0]["cnt"].as_int(), Some(65));

    let slot11 = replica_db
        .query(
            "MATCH (s:Secret {slot: 11}) RETURN s.ciphertext_note AS note",
            (),
        )
        .unwrap();
    assert_eq!(slot11.rows[0]["note"].as_str(), Some("rotated-secret-v2"));
    replica_db.close().unwrap();

    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn spans_and_content_addressed_blobs_dedup_fts_ranged_reads_and_gc() {
    let db = Database::in_memory().unwrap();
    db.create_node_fts_index("Chunk", "body").unwrap();

    let doc_text = "# Architecture\n\
                    Content-addressed BLAKE3 blobs keep graph nodes compact.\n\
                    ## Streaming\n\
                    Ranged span reads load only touched chunks.\n";
    let sec1 = "Content-addressed BLAKE3 blobs keep graph nodes compact.";
    let sec2 = "Ranged span reads load only touched chunks.";
    let raw_bin: Vec<u8> = vec![0x00, 0xFF, 0x42, 0x80, 0x13];

    let (span1, span2, bin_span, bin_node_id) = db
        .write(|tx| {
            let full = tx.put_text_blob(doc_text)?;
            let dup = tx.put_blob(doc_text.as_bytes(), true)?;
            assert_eq!(full, dup);
            assert_eq!(
                tx.read_span_text(full, 0, 14)?,
                "# Architecture".to_owned()
            );

            let s1 = full
                .slice(doc_text.find(sec1).unwrap() as u32, sec1.len() as u32)
                .unwrap();
            let s2 = full
                .slice(doc_text.find(sec2).unwrap() as u32, sec2.len() as u32)
                .unwrap();

            let doc_id = tx.create_node(Some("Doc"))?;
            tx.set_property(doc_id, "content", full)?;

            let c1 = tx.create_node(Some("Chunk"))?;
            tx.set_property(c1, "idx", 1i64)?;
            tx.set_property(c1, "body", s1)?;

            let c2 = tx.create_node(Some("Chunk"))?;
            tx.set_property(c2, "idx", 2i64)?;
            tx.set_property(c2, "body", s2)?;
            tx.set_property(
                c2,
                "pieces",
                vec![Value::Span(s1), Value::Span(s2)],
            )?;

            tx.create_edge(doc_id, c1, "HAS_CHUNK")?;
            tx.create_edge(doc_id, c2, "HAS_CHUNK")?;

            let bspan = tx.put_blob(&raw_bin, false)?;
            let bnode = tx.create_node(Some("Binary"))?;
            tx.set_property(bnode, "payload", bspan)?;

            Ok((s1, s2, bspan, bnode))
        })
        .unwrap();

    let qr = db
        .query(
            "MATCH (c:Chunk) WHERE c.body @@ 'BLAKE3' \
             RETURN c.idx AS idx, c.body AS sp, byte_size(c.body) AS sz, text(c.body) AS txt",
            (),
        )
        .unwrap();
    assert_eq!(qr.rows.len(), 1);
    assert_eq!(qr.rows[0]["sp"].as_span(), Some(span1));
    assert_eq!(qr.rows[0]["sz"].as_int(), Some(sec1.len() as i64));
    assert_eq!(qr.rows[0]["txt"].as_str(), Some(sec1));

    let param_qr = db
        .query(
            "RETURN $sp AS sp, text(subspan($sp, 0, 6)) AS prefix",
            params! { "sp" => span2 },
        )
        .unwrap();
    assert_eq!(param_qr.rows[0]["sp"].as_span(), Some(span2));
    assert_eq!(param_qr.rows[0]["prefix"].as_str(), Some("Ranged"));

    assert_eq!(
        db.read_span_text(span2, 7, 10).unwrap(),
        "span reads".to_owned()
    );
    assert_eq!(db.read_span(span2, 0, u32::MAX).unwrap(), sec2.as_bytes());
    assert_eq!(db.read_span(bin_span, 0, u32::MAX).unwrap(), raw_bin);

    db.read(|tx| {
        assert_eq!(
            tx.get_property(bin_node_id, "payload")?.unwrap().as_span(),
            Some(bin_span)
        );
        Ok(())
    })
    .unwrap();

    let bad_contains = db.query("MATCH (c:Chunk) WHERE c.body CONTAINS 'BLAKE3' RETURN c", ());
    assert!(bad_contains.is_err());
    assert!(bad_contains.unwrap_err().to_string().contains("text("));

    let _gc: Span = span1;
    let gc_stats = db.blobs_gc().unwrap();
    let _ = (gc_stats.chunks_compacted, gc_stats.bytes_reclaimed);
}

#[test]
fn fts_identifiers_stemming_and_trigrams() {
    let db = Database::in_memory().unwrap();
    db.create_node_fts_index_with_options("Symbol", "qname", &latticedb::FtsIndexOptions::code())
        .unwrap();
    db.create_node_fts_index("Symbol", "doc").unwrap();

    db.write(|tx| {
        tx.batch_insert_nodes(&[
            NodeSpec::with_label("Symbol")
                .prop("qname", "api_purchaseorder_2")
                .prop("doc", "Validate and persist purchase orders"),
            NodeSpec::with_label("Symbol")
                .prop("qname", "cord_murder_helper")
                .prop("doc", "Unrelated trigram collision distractor"),
        ])?;
        Ok(())
    })
    .unwrap();

    let qr = db
        .query(
            "MATCH (s:Symbol) WHERE s.qname @@ 'order' AND s.doc @@ 'purchasing' RETURN s.qname AS q",
            (),
        )
        .unwrap();
    assert_eq!(qr.rows.len(), 1);
    assert_eq!(qr.rows[0]["q"].as_str(), Some("api_purchaseorder_2"));
}
