//! Idiomatic, zero-dependency Rust bindings for [LatticeDB](https://latticedb.org) —
//! an embedded single-file property-graph, HNSW vector, and BM25 full-text search
//! database designed for local AI, GraphRAG, and desktop applications (including Tauri).
//!
//! # Quick Start
//!
//! ```no_run
//! use latticedb::{embedding, params, ContextOptions, Database, NodeSpec, OpenOptions};
//!
//! fn main() -> latticedb::Result<()> {
//!     let db = Database::open("knowledge.ltdb", OpenOptions::create().enable_vectors(128))?;
//!     db.create_node_fts_index("Note", "body")?;
//!
//!     let vec = embedding::hash_embed("Rust local-first GraphRAG with Tauri", 128)?;
//!     db.write(|tx| {
//!         let ids = tx.batch_insert_nodes(&[
//!             NodeSpec::with_label("Note")
//!                 .prop("title", "Tauri Local AI")
//!                 .prop("body", "Rust local-first GraphRAG with Tauri"),
//!         ])?;
//!         tx.set_vector(ids[0], "embedding", &vec)?;
//!         Ok(())
//!     })?;
//!
//!     let res = db.query(
//!         "MATCH (n:Note) WHERE n.body @@ $q RETURN n.title AS title",
//!         params! { "q" => "GraphRAG" },
//!     )?;
//!     println!("rows: {:?}", res.rows);
//!
//!     let ctx = db.retrieve_context(
//!         &ContextOptions::new("GraphRAG Tauri")
//!             .fts_index("Note", "body")
//!             .use_hash_embed(true)
//!             .max_tokens(500),
//!     )?;
//!     println!("context:\n{}", ctx.text);
//!     Ok(())
//! }
//! ```

pub mod db;
pub mod embedding;
pub mod error;
pub mod ffi;
pub mod txn;
pub mod value;

use core::ffi::{c_char, c_int, CStr};
use std::ffi::CString;

pub use db::{
    BackupStats, BlobsGcStats, ChangefeedRetention, CheckpointMode, CheckpointStats, ContextEdge,
    ContextNode, ContextOptions, ContextResult, Database, FtsHit, FtsIndexOptions, FtsMatch,
    FullFsync, HierarchyOptions, HierarchyStats, IndexOptions, IndexStats, IntoParams, MergeStats,
    OpenOptions, QueryResult, SnapshotDeltaInfo, SyncMode, VectorHit, VectorMatch, VectorMetric,
};
pub use error::{ErrorCode, ErrorLocation, LatticeError, QueryStage, Result};
pub use txn::{
    EdgeId, EdgeSpec, EntityMatchKind, EntityResolution, ForgetClosureOptions, ForgetClosureStats,
    ForgetMode, NodeId, NodeSpec, ResolveOptions, TemporalEdgeOptions, TemporalEdgeResult,
    Transaction, UpsertResult,
};
pub use value::{Span, Value};

/// Construct a parameter list for [`Database::query`] or [`Transaction::query`].
///
/// ```no_run
/// # use latticedb::{Database, params};
/// # fn demo(db: &Database) -> latticedb::Result<()> {
/// let res = db.query(
///     "MATCH (n:Person) WHERE n.name = $name AND n.age >= $min_age RETURN n.name",
///     params! { "name" => "Alice", "min_age" => 30 },
/// )?;
/// # Ok(())
/// # }
/// ```
#[macro_export]
macro_rules! params {
    () => {
        ()
    };
    ( $( $key:expr => $val:expr ),+ $(,)? ) => {
        vec![ $( ($key, $crate::Value::from($val)) ),+ ]
    };
}

/// Return the loaded native `liblattice` semantic version string (e.g. `"0.25.0"`).
pub fn version() -> String {
    unsafe {
        let ptr = ffi::lattice_version();
        if ptr.is_null() {
            env!("CARGO_PKG_VERSION").to_owned()
        } else {
            CStr::from_ptr(ptr).to_string_lossy().into_owned()
        }
    }
}

/// Invoke the embedded `lattice` CLI (`args` are arguments after the program name).
///
/// Returns the CLI exit code (`0` on success).
pub fn run_cli(args: &[&str]) -> i32 {
    let mut c_args = Vec::with_capacity(args.len() + 1);
    c_args.push(CString::new("lattice").unwrap());
    for arg in args {
        match CString::new(*arg) {
            Ok(c) => c_args.push(c),
            Err(_) => return 1,
        }
    }
    let ptrs: Vec<*const c_char> = c_args.iter().map(|c| c.as_ptr()).collect();
    unsafe { ffi::lattice_cli_run(ptrs.len() as c_int, ptrs.as_ptr()) }
}
