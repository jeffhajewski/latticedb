use core::ffi::{c_char, CStr};
use std::borrow::Borrow;
use std::collections::BTreeMap;
use std::ffi::CString;
use std::marker::PhantomData;
use std::slice;

use crate::db::{
    build_context_result, collect_fts_results, collect_vector_results, to_cstring,
    with_context_options_v4, ContextOptions, ContextResult, FtsHit, IntoParams, QueryResult,
    VectorHit,
};
use crate::error::{check, ErrorCode, LatticeError, Result};
use crate::ffi;
use crate::value::{Span, Value, ValueArena};

/// 64-bit stable node identifier assigned by LatticeDB.
pub type NodeId = u64;

/// 64-bit stable relationship identifier assigned by LatticeDB.
pub type EdgeId = u64;

/// Specification for batch node insertion via [`Transaction::batch_insert_nodes`].
#[derive(Debug, Clone, Default, PartialEq)]
pub struct NodeSpec {
    pub labels: Vec<String>,
    pub properties: BTreeMap<String, Value>,
}

impl NodeSpec {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_label(label: impl Into<String>) -> Self {
        Self {
            labels: vec![label.into()],
            properties: BTreeMap::new(),
        }
    }

    pub fn label(mut self, label: impl Into<String>) -> Self {
        self.labels.push(label.into());
        self
    }

    pub fn labels<I, S>(mut self, labels: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.labels.extend(labels.into_iter().map(Into::into));
        self
    }

    pub fn prop(mut self, key: impl Into<String>, value: impl Into<Value>) -> Self {
        self.properties.insert(key.into(), value.into());
        self
    }
}

/// Specification for batch relationship insertion via [`Transaction::batch_insert_edges`].
#[derive(Debug, Clone, PartialEq)]
pub struct EdgeSpec {
    pub source: NodeId,
    pub target: NodeId,
    pub edge_type: String,
    pub properties: BTreeMap<String, Value>,
}

impl EdgeSpec {
    pub fn new(source: NodeId, target: NodeId, edge_type: impl Into<String>) -> Self {
        Self {
            source,
            target,
            edge_type: edge_type.into(),
            properties: BTreeMap::new(),
        }
    }

    pub fn prop(mut self, key: impl Into<String>, value: impl Into<Value>) -> Self {
        self.properties.insert(key.into(), value.into());
        self
    }
}

/// How [`Transaction::resolve_entity`] matched or created a canonical entity node.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum EntityMatchKind {
    None,
    Exact,
    Alias,
    Fuzzy,
    Semantic,
    Created,
}

impl EntityMatchKind {
    pub(crate) fn from_raw(raw: ffi::lattice_entity_match_kind) -> Self {
        match raw {
            ffi::LATTICE_ENTITY_MATCH_EXACT => Self::Exact,
            ffi::LATTICE_ENTITY_MATCH_ALIAS => Self::Alias,
            ffi::LATTICE_ENTITY_MATCH_FUZZY => Self::Fuzzy,
            ffi::LATTICE_ENTITY_MATCH_SEMANTIC => Self::Semantic,
            ffi::LATTICE_ENTITY_MATCH_CREATED => Self::Created,
            _ => Self::None,
        }
    }
}

/// Options controlling lexical, alias, fuzzy, and semantic entity resolution.
#[derive(Debug, Clone)]
pub struct ResolveOptions {
    pub name_property: String,
    pub aliases_property: Option<String>,
    pub vector_property: Option<String>,
    pub query_vector: Option<Vec<f32>>,
    /// Maximum Levenshtein edit distance for fuzzy matching (`0` disables fuzzy matching).
    pub max_edit_distance: u32,
    pub max_vector_distance: f32,
    pub use_hash_embed: bool,
    pub create_if_missing: bool,
    pub record_alias: bool,
}

impl Default for ResolveOptions {
    fn default() -> Self {
        Self {
            name_property: "name".to_owned(),
            aliases_property: Some("aliases".to_owned()),
            vector_property: None,
            query_vector: None,
            max_edit_distance: 2,
            max_vector_distance: 0.15,
            use_hash_embed: false,
            create_if_missing: true,
            record_alias: true,
        }
    }
}

impl ResolveOptions {
    /// Default options suitable for read-only lookup without creating missing entities.
    pub fn lookup_only() -> Self {
        Self {
            create_if_missing: false,
            record_alias: false,
            ..Self::default()
        }
    }

    pub fn max_edit_distance(mut self, distance: u32) -> Self {
        self.max_edit_distance = distance;
        self
    }

    pub fn max_vector_distance(mut self, distance: f32) -> Self {
        self.max_vector_distance = distance;
        self
    }

    pub fn use_hash_embed(mut self, enabled: bool) -> Self {
        self.use_hash_embed = enabled;
        self
    }

    pub fn create_if_missing(mut self, create: bool) -> Self {
        self.create_if_missing = create;
        self
    }

    pub fn record_alias(mut self, record: bool) -> Self {
        self.record_alias = record;
        self
    }
}

/// Outcome of [`Transaction::resolve_entity`].
#[derive(Debug, Clone, PartialEq)]
pub struct EntityResolution {
    pub found: bool,
    pub created: bool,
    pub node_id: NodeId,
    pub match_kind: EntityMatchKind,
    pub confidence: f64,
}

/// Outcome of [`Transaction::upsert_node_by_key`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct UpsertResult {
    pub node_id: NodeId,
    pub created: bool,
}

/// Options for SQL:2011-style functional temporal relationship assertion via
/// [`Transaction::assert_temporal_edge`].
#[derive(Debug, Clone, PartialEq)]
pub struct TemporalEdgeOptions {
    pub source_id: NodeId,
    pub target_id: NodeId,
    pub edge_type: String,
    pub valid_from_ms: i64,
    pub properties: BTreeMap<String, Value>,
    pub supersede_active: bool,
    pub coalesce_same_target: bool,
    pub valid_from_key: Option<String>,
    pub valid_to_key: Option<String>,
}

impl TemporalEdgeOptions {
    pub fn new(
        source_id: NodeId,
        target_id: NodeId,
        edge_type: impl Into<String>,
        valid_from_ms: i64,
    ) -> Self {
        Self {
            source_id,
            target_id,
            edge_type: edge_type.into(),
            valid_from_ms,
            properties: BTreeMap::new(),
            supersede_active: true,
            coalesce_same_target: true,
            valid_from_key: None,
            valid_to_key: None,
        }
    }

    pub fn prop(mut self, key: impl Into<String>, value: impl Into<Value>) -> Self {
        self.properties.insert(key.into(), value.into());
        self
    }

    pub fn supersede_active(mut self, enabled: bool) -> Self {
        self.supersede_active = enabled;
        self
    }

    pub fn coalesce_same_target(mut self, enabled: bool) -> Self {
        self.coalesce_same_target = enabled;
        self
    }

    pub fn valid_from_key(mut self, key: impl Into<String>) -> Self {
        self.valid_from_key = Some(key.into());
        self
    }

    pub fn valid_to_key(mut self, key: impl Into<String>) -> Self {
        self.valid_to_key = Some(key.into());
        self
    }
}

/// Outcome of [`Transaction::assert_temporal_edge`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TemporalEdgeResult {
    pub edge_id: EdgeId,
    pub superseded_count: u32,
}

/// Invalidation mode for [`Transaction::forget_closure`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub enum ForgetMode {
    /// Detach-delete every node in the transitive closure.
    HardDelete,
    /// Scrub vectors and properties (preserving graph topology with `deleted = true`).
    #[default]
    Tombstone,
}

impl ForgetMode {
    pub(crate) fn to_raw(self) -> ffi::lattice_forget_mode {
        match self {
            Self::HardDelete => ffi::LATTICE_FORGET_HARD_DELETE,
            Self::Tombstone => ffi::LATTICE_FORGET_TOMBSTONE,
        }
    }
}

/// Options for transitive provenance cascade invalidation via [`Transaction::forget_closure`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ForgetClosureOptions {
    pub mode: ForgetMode,
    pub child_edge_types: Option<Vec<String>>,
    pub provenance_edge_types: Option<Vec<String>>,
    pub preserve_property: Option<String>,
    pub remove_labels: Vec<String>,
    pub timestamp_ms: Option<i64>,
}

impl Default for ForgetClosureOptions {
    fn default() -> Self {
        Self {
            mode: ForgetMode::Tombstone,
            child_edge_types: None,
            provenance_edge_types: None,
            preserve_property: None,
            remove_labels: Vec::new(),
            timestamp_ms: None,
        }
    }
}

impl ForgetClosureOptions {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn mode(mut self, mode: ForgetMode) -> Self {
        self.mode = mode;
        self
    }

    pub fn child_edge_types<I, S>(mut self, edge_types: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: AsRef<str>,
    {
        self.child_edge_types = Some(
            edge_types
                .into_iter()
                .map(|s| s.as_ref().to_owned())
                .collect(),
        );
        self
    }

    pub fn provenance_edge_types<I, S>(mut self, edge_types: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: AsRef<str>,
    {
        self.provenance_edge_types = Some(
            edge_types
                .into_iter()
                .map(|s| s.as_ref().to_owned())
                .collect(),
        );
        self
    }

    pub fn preserve_property(mut self, property: impl Into<String>) -> Self {
        self.preserve_property = Some(property.into());
        self
    }

    pub fn remove_labels<I, S>(mut self, labels: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: AsRef<str>,
    {
        self.remove_labels = labels.into_iter().map(|s| s.as_ref().to_owned()).collect();
        self
    }

    pub fn timestamp_ms(mut self, ts_ms: i64) -> Self {
        self.timestamp_ms = Some(ts_ms);
        self
    }
}

/// Summary counts returned by [`Transaction::forget_closure`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct ForgetClosureStats {
    pub roots_processed: u32,
    pub derived_affected: u32,
}

/// An active ACID transaction guard on a [`crate::Database`].
///
/// If dropped before [`Transaction::commit`] succeeds (for example on early `?`
/// return or panic unwind inside [`crate::Database::write`]), the transaction
/// rolls back automatically via `Drop`.
pub struct Transaction<'db> {
    pub(crate) db_raw: *mut ffi::lattice_database,
    pub(crate) raw: *mut ffi::lattice_txn,
    pub(crate) read_only: bool,
    pub(crate) settled: bool,
    pub(crate) _marker: PhantomData<&'db ()>,
}

impl<'db> Transaction<'db> {
    pub(crate) fn begin(db_raw: *mut ffi::lattice_database, read_only: bool) -> Result<Self> {
        let mut txn_ptr: *mut ffi::lattice_txn = core::ptr::null_mut();
        let mode = if read_only {
            ffi::LATTICE_TXN_READ_ONLY
        } else {
            ffi::LATTICE_TXN_READ_WRITE
        };
        let rc = unsafe { ffi::lattice_begin(db_raw, mode, &mut txn_ptr) };
        check(rc)?;
        Ok(Self {
            db_raw,
            raw: txn_ptr,
            read_only,
            settled: false,
            _marker: PhantomData,
        })
    }

    /// Return `true` if this transaction was opened in read-only mode.
    pub fn is_read_only(&self) -> bool {
        self.read_only
    }

    /// Explicitly commit this transaction.
    pub fn commit(mut self) -> Result<()> {
        self.commit_inner()
    }

    pub(crate) fn commit_inner(&mut self) -> Result<()> {
        if self.settled || self.raw.is_null() {
            return Err(LatticeError::new(
                ErrorCode::TxnAborted,
                "transaction is no longer active",
            ));
        }
        let rc = unsafe { ffi::lattice_commit(self.raw) };
        if rc == ffi::LATTICE_OK {
            self.settled = true;
            self.raw = core::ptr::null_mut();
            Ok(())
        } else if rc == ffi::LATTICE_ERROR_TXN_ABORTED {
            // Native handle is already retired when commit reports TXN_ABORTED.
            self.settled = true;
            self.raw = core::ptr::null_mut();
            Err(LatticeError::from_code(rc))
        } else {
            // Transaction remains open so `Drop` rolls it back and frees the writer slot.
            Err(LatticeError::from_code(rc))
        }
    }

    /// Explicitly roll back this transaction.
    pub fn rollback(mut self) -> Result<()> {
        if self.settled || self.raw.is_null() {
            return Ok(());
        }
        let rc = unsafe { ffi::lattice_rollback(self.raw) };
        self.settled = true;
        self.raw = core::ptr::null_mut();
        check(rc)
    }

    fn ensure_active(&self) -> Result<()> {
        if self.settled || self.raw.is_null() {
            Err(LatticeError::new(
                ErrorCode::TxnAborted,
                "transaction is no longer active",
            ))
        } else {
            Ok(())
        }
    }

    fn ensure_writable(&self) -> Result<()> {
        self.ensure_active()?;
        if self.read_only {
            Err(LatticeError::new(
                ErrorCode::ReadOnly,
                "cannot mutate inside a read-only transaction",
            ))
        } else {
            Ok(())
        }
    }

    /// Create a single node with an optional initial label.
    pub fn create_node(&mut self, label: Option<&str>) -> Result<NodeId> {
        self.ensure_writable()?;
        let label_c = match label {
            Some(l) if !l.is_empty() => Some(
                CString::new(l)
                    .map_err(|_| LatticeError::invalid_arg("label contains interior NUL byte"))?,
            ),
            _ => None,
        };
        let label_ptr = label_c.as_ref().map_or(core::ptr::null(), |c| c.as_ptr());
        let mut node_id: NodeId = 0;
        let rc = unsafe { ffi::lattice_node_create(self.raw, label_ptr, &mut node_id) };
        check(rc)?;
        Ok(node_id)
    }

    /// Add a label to an existing node.
    pub fn add_label(&mut self, node_id: NodeId, label: &str) -> Result<()> {
        self.ensure_writable()?;
        let label_c = CString::new(label)
            .map_err(|_| LatticeError::invalid_arg("label contains interior NUL byte"))?;
        let rc = unsafe { ffi::lattice_node_add_label(self.raw, node_id, label_c.as_ptr()) };
        check(rc)
    }

    /// Remove a label from an existing node.
    pub fn remove_label(&mut self, node_id: NodeId, label: &str) -> Result<()> {
        self.ensure_writable()?;
        let label_c = CString::new(label)
            .map_err(|_| LatticeError::invalid_arg("label contains interior NUL byte"))?;
        let rc = unsafe { ffi::lattice_node_remove_label(self.raw, node_id, label_c.as_ptr()) };
        check(rc)
    }

    /// Delete a node. Set `detach = true` to also delete its incident relationships.
    pub fn delete_node(&mut self, node_id: NodeId, detach: bool) -> Result<()> {
        self.ensure_writable()?;
        let rc = unsafe {
            if detach {
                ffi::lattice_node_detach_delete(self.raw, node_id)
            } else {
                ffi::lattice_node_delete(self.raw, node_id)
            }
        };
        check(rc)
    }

    /// Check whether `node_id` exists in this transaction snapshot.
    pub fn node_exists(&self, node_id: NodeId) -> Result<bool> {
        self.ensure_active()?;
        let mut exists = false;
        let rc = unsafe { ffi::lattice_node_exists(self.raw, node_id, &mut exists) };
        check(rc)?;
        Ok(exists)
    }

    /// Return the labels attached to `node_id`.
    pub fn get_labels(&self, node_id: NodeId) -> Result<Vec<String>> {
        self.ensure_active()?;
        let mut ptr: *mut c_char = core::ptr::null_mut();
        let rc = unsafe { ffi::lattice_node_get_labels(self.raw, node_id, &mut ptr) };
        check(rc)?;
        if ptr.is_null() {
            return Ok(Vec::new());
        }
        let s = unsafe { CStr::from_ptr(ptr).to_string_lossy().into_owned() };
        unsafe {
            ffi::lattice_free_string(ptr);
        }
        if s.is_empty() {
            Ok(Vec::new())
        } else {
            Ok(s.split(',').map(|part| part.to_owned()).collect())
        }
    }

    /// Set a property on `node_id` (`Value::Null` removes the property, matching Cypher `SET`).
    pub fn set_property(
        &mut self,
        node_id: NodeId,
        key: &str,
        value: impl Into<Value>,
    ) -> Result<()> {
        self.ensure_writable()?;
        let key_c = CString::new(key)
            .map_err(|_| LatticeError::invalid_arg("property key contains interior NUL byte"))?;
        let owned_val = value.into();
        let mut arena = ValueArena::new();
        let c_val = arena.encode(&owned_val);
        let rc =
            unsafe { ffi::lattice_node_set_property(self.raw, node_id, key_c.as_ptr(), &c_val) };
        drop(arena);
        check(rc)
    }

    /// Read a single property from `node_id`, returning `Ok(None)` if the property is absent.
    pub fn get_property(&self, node_id: NodeId, key: &str) -> Result<Option<Value>> {
        self.ensure_active()?;
        let key_c = CString::new(key)
            .map_err(|_| LatticeError::invalid_arg("property key contains interior NUL byte"))?;
        let mut c_val = ffi::lattice_value {
            r#type: ffi::LATTICE_VALUE_NULL,
            data: ffi::lattice_value_data { int_val: 0 },
        };
        let rc = unsafe {
            ffi::lattice_node_get_property(self.raw, node_id, key_c.as_ptr(), &mut c_val)
        };
        if rc == ffi::LATTICE_ERROR_NOT_FOUND {
            return Ok(None);
        }
        check(rc)?;
        let val = unsafe { Value::from_ffi(&c_val) };
        unsafe {
            ffi::lattice_value_free(&mut c_val);
        }
        Ok(Some(val))
    }

    /// Read every property on `node_id` as a `BTreeMap<String, Value>`.
    pub fn get_properties(&self, node_id: NodeId) -> Result<BTreeMap<String, Value>> {
        self.ensure_active()?;
        let mut c_val = ffi::lattice_value {
            r#type: ffi::LATTICE_VALUE_NULL,
            data: ffi::lattice_value_data { int_val: 0 },
        };
        let rc = unsafe { ffi::lattice_node_get_properties(self.raw, node_id, &mut c_val) };
        check(rc)?;
        let val = unsafe { Value::from_ffi(&c_val) };
        unsafe {
            ffi::lattice_value_free(&mut c_val);
        }
        match val {
            Value::Map(m) => Ok(m),
            _ => Ok(BTreeMap::new()),
        }
    }

    /// Set a global (`"embedding"`) or scoped vector property on `node_id`.
    pub fn set_vector(&mut self, node_id: NodeId, key: &str, vector: &[f32]) -> Result<()> {
        self.ensure_writable()?;
        let key_c = CString::new(key)
            .map_err(|_| LatticeError::invalid_arg("vector key contains interior NUL byte"))?;
        let ptr = if vector.is_empty() {
            core::ptr::null()
        } else {
            vector.as_ptr()
        };
        let rc = unsafe {
            ffi::lattice_node_set_vector(
                self.raw,
                node_id,
                key_c.as_ptr(),
                ptr,
                vector.len() as u32,
            )
        };
        check(rc)
    }

    /// Read a node's vector (`"embedding"`), returning `Ok(None)` if none is stored.
    pub fn get_vector(&self, node_id: NodeId, key: &str) -> Result<Option<Vec<f32>>> {
        self.ensure_active()?;
        let key_c = CString::new(key)
            .map_err(|_| LatticeError::invalid_arg("vector key contains interior NUL byte"))?;
        let mut vec_ptr: *mut f32 = core::ptr::null_mut();
        let mut dims: u32 = 0;
        let rc = unsafe {
            ffi::lattice_node_get_vector(self.raw, node_id, key_c.as_ptr(), &mut vec_ptr, &mut dims)
        };
        check(rc)?;
        if vec_ptr.is_null() || dims == 0 {
            return Ok(None);
        }
        let out = unsafe { slice::from_raw_parts(vec_ptr, dims as usize).to_vec() };
        unsafe {
            ffi::lattice_free_vector(vec_ptr, dims);
        }
        Ok(Some(out))
    }

    /// O(1) zero-float-copy existence check probing whether `node_id` holds a vector
    /// under `key` (defaults to `"embedding"` when `None`).
    pub fn has_vector(&self, node_id: NodeId, key: Option<&str>) -> Result<bool> {
        self.ensure_active()?;
        let key_c = to_cstring(key.unwrap_or("embedding"), "vector key")?;
        let mut has_vec = false;
        let rc = unsafe {
            ffi::lattice_node_has_vector(self.raw, node_id, key_c.as_ptr(), &mut has_vec)
        };
        check(rc)?;
        Ok(has_vec)
    }

    /// Create a directed relationship `source -[:edge_type]-> target`.
    pub fn create_edge(
        &mut self,
        source: NodeId,
        target: NodeId,
        edge_type: &str,
    ) -> Result<EdgeId> {
        self.ensure_writable()?;
        let type_c = CString::new(edge_type)
            .map_err(|_| LatticeError::invalid_arg("edge_type contains interior NUL byte"))?;
        let mut edge_id: EdgeId = 0;
        let rc = unsafe {
            ffi::lattice_edge_create(self.raw, source, target, type_c.as_ptr(), &mut edge_id)
        };
        check(rc)?;
        Ok(edge_id)
    }

    /// Set a property on an edge by its stable [`EdgeId`].
    pub fn set_edge_property(
        &mut self,
        edge_id: EdgeId,
        key: &str,
        value: impl Into<Value>,
    ) -> Result<()> {
        self.ensure_writable()?;
        let key_c = CString::new(key)
            .map_err(|_| LatticeError::invalid_arg("property key contains interior NUL byte"))?;
        let owned_val = value.into();
        let mut arena = ValueArena::new();
        let c_val = arena.encode(&owned_val);
        let rc =
            unsafe { ffi::lattice_edge_set_property(self.raw, edge_id, key_c.as_ptr(), &c_val) };
        drop(arena);
        check(rc)
    }

    /// Read a single property from an edge by its stable [`EdgeId`].
    pub fn get_edge_property(&self, edge_id: EdgeId, key: &str) -> Result<Option<Value>> {
        self.ensure_active()?;
        let key_c = CString::new(key)
            .map_err(|_| LatticeError::invalid_arg("property key contains interior NUL byte"))?;
        let mut c_val = ffi::lattice_value {
            r#type: ffi::LATTICE_VALUE_NULL,
            data: ffi::lattice_value_data { int_val: 0 },
        };
        let rc = unsafe {
            ffi::lattice_edge_get_property(self.raw, edge_id, key_c.as_ptr(), &mut c_val)
        };
        if rc == ffi::LATTICE_ERROR_NOT_FOUND {
            return Ok(None);
        }
        check(rc)?;
        let val = unsafe { Value::from_ffi(&c_val) };
        unsafe {
            ffi::lattice_value_free(&mut c_val);
        }
        Ok(Some(val))
    }

    /// Insert `nodes.len()` labeled, property-bearing nodes in a single FFI round-trip.
    pub fn batch_insert_nodes(&mut self, nodes: &[NodeSpec]) -> Result<Vec<NodeId>> {
        self.ensure_writable()?;
        if nodes.is_empty() {
            return Ok(Vec::new());
        }
        if nodes.len() > u32::MAX as usize {
            return Err(LatticeError::invalid_arg("batch size exceeds u32::MAX"));
        }

        let mut arena = ValueArena::new();
        let mut c_strings: Vec<CString> = Vec::new();
        let mut label_ptr_arrays: Vec<Box<[*const c_char]>> = Vec::with_capacity(nodes.len());
        let mut prop_arrays: Vec<Box<[ffi::lattice_property_entry]>> =
            Vec::with_capacity(nodes.len());
        let mut specs: Vec<ffi::lattice_node_spec> = Vec::with_capacity(nodes.len());

        for node in nodes {
            let mut l_ptrs = Vec::with_capacity(node.labels.len());
            for lbl in &node.labels {
                if lbl.is_empty() {
                    return Err(LatticeError::invalid_arg("node label must not be empty"));
                }
                let c = CString::new(lbl.as_str())
                    .map_err(|_| LatticeError::invalid_arg("label contains interior NUL byte"))?;
                l_ptrs.push(c.as_ptr());
                c_strings.push(c);
            }
            let l_box: Box<[*const c_char]> = l_ptrs.into_boxed_slice();
            let labels_ptr = if l_box.is_empty() {
                core::ptr::null()
            } else {
                l_box.as_ptr()
            };
            let label_count = l_box.len() as u32;
            label_ptr_arrays.push(l_box);

            let mut entries = Vec::with_capacity(node.properties.len());
            for (k, v) in &node.properties {
                let kc = CString::new(k.as_str()).map_err(|_| {
                    LatticeError::invalid_arg("property key contains interior NUL byte")
                })?;
                let key_ptr = kc.as_ptr();
                c_strings.push(kc);
                entries.push(ffi::lattice_property_entry {
                    key: key_ptr,
                    value: arena.encode(v),
                });
            }
            let p_box: Box<[ffi::lattice_property_entry]> = entries.into_boxed_slice();
            let props_ptr = if p_box.is_empty() {
                core::ptr::null()
            } else {
                p_box.as_ptr()
            };
            let prop_count = p_box.len() as u32;
            prop_arrays.push(p_box);

            specs.push(ffi::lattice_node_spec {
                labels: labels_ptr,
                label_count,
                properties: props_ptr,
                property_count: prop_count,
            });
        }

        let mut ids_out = vec![0u64; nodes.len()];
        let mut count_out: u32 = 0;
        let rc = unsafe {
            ffi::lattice_batch_insert_nodes(
                self.raw,
                specs.as_ptr(),
                specs.len() as u32,
                ids_out.as_mut_ptr(),
                &mut count_out,
            )
        };
        drop(specs);
        drop(prop_arrays);
        drop(label_ptr_arrays);
        drop(c_strings);
        drop(arena);
        check(rc)?;

        ids_out.truncate(count_out as usize);
        Ok(ids_out)
    }

    /// Insert `edges.len()` typed, property-bearing relationships in a single FFI round-trip.
    pub fn batch_insert_edges(&mut self, edges: &[EdgeSpec]) -> Result<Vec<EdgeId>> {
        self.ensure_writable()?;
        if edges.is_empty() {
            return Ok(Vec::new());
        }
        if edges.len() > u32::MAX as usize {
            return Err(LatticeError::invalid_arg("batch size exceeds u32::MAX"));
        }

        let mut arena = ValueArena::new();
        let mut c_strings: Vec<CString> = Vec::new();
        let mut prop_arrays: Vec<Box<[ffi::lattice_property_entry]>> =
            Vec::with_capacity(edges.len());
        let mut specs: Vec<ffi::lattice_edge_spec> = Vec::with_capacity(edges.len());

        for edge in edges {
            if edge.edge_type.is_empty() {
                return Err(LatticeError::invalid_arg("edge_type must not be empty"));
            }
            let tc = CString::new(edge.edge_type.as_str())
                .map_err(|_| LatticeError::invalid_arg("edge_type contains interior NUL byte"))?;
            let type_ptr = tc.as_ptr();
            c_strings.push(tc);

            let mut entries = Vec::with_capacity(edge.properties.len());
            for (k, v) in &edge.properties {
                let kc = CString::new(k.as_str()).map_err(|_| {
                    LatticeError::invalid_arg("property key contains interior NUL byte")
                })?;
                let key_ptr = kc.as_ptr();
                c_strings.push(kc);
                entries.push(ffi::lattice_property_entry {
                    key: key_ptr,
                    value: arena.encode(v),
                });
            }
            let p_box: Box<[ffi::lattice_property_entry]> = entries.into_boxed_slice();
            let props_ptr = if p_box.is_empty() {
                core::ptr::null()
            } else {
                p_box.as_ptr()
            };
            let prop_count = p_box.len() as u32;
            prop_arrays.push(p_box);

            specs.push(ffi::lattice_edge_spec {
                source: edge.source,
                target: edge.target,
                edge_type: type_ptr,
                properties: props_ptr,
                property_count: prop_count,
            });
        }

        let mut ids_out = vec![0u64; edges.len()];
        let mut count_out: u32 = 0;
        let rc = unsafe {
            ffi::lattice_batch_insert_edges(
                self.raw,
                specs.as_ptr(),
                specs.len() as u32,
                ids_out.as_mut_ptr(),
                &mut count_out,
            )
        };
        drop(specs);
        drop(prop_arrays);
        drop(c_strings);
        drop(arena);
        check(rc)?;

        ids_out.truncate(count_out as usize);
        Ok(ids_out)
    }

    /// O(1) idempotent node create-or-update backed by a required declared `(label, key_property)`
    /// property index (`ErrorCode::Unsupported` if no index is declared).
    pub fn upsert_node_by_key(
        &self,
        label: &str,
        key_property: &str,
        key_value: impl Into<Value>,
        properties: &[(&str, Value)],
    ) -> Result<UpsertResult> {
        self.ensure_writable()?;
        if properties.len() > u32::MAX as usize {
            return Err(LatticeError::invalid_arg("property count exceeds u32::MAX"));
        }

        let label_c = to_cstring(label, "label")?;
        let key_prop_c = to_cstring(key_property, "key_property")?;
        let owned_key_val = key_value.into();

        let mut arena = ValueArena::new();
        let c_key_val = arena.encode(&owned_key_val);

        let mut prop_keys_c: Vec<CString> = Vec::with_capacity(properties.len());
        for (k, _) in properties {
            prop_keys_c.push(to_cstring(k, "property key")?);
        }

        let mut entries: Vec<ffi::lattice_property_entry> = Vec::with_capacity(properties.len());
        for (kc, (_, v)) in prop_keys_c.iter().zip(properties.iter()) {
            entries.push(ffi::lattice_property_entry {
                key: kc.as_ptr(),
                value: arena.encode(v),
            });
        }
        let props_ptr = if entries.is_empty() {
            core::ptr::null()
        } else {
            entries.as_ptr()
        };

        let mut node_id: NodeId = 0;
        let mut created = false;
        let rc = unsafe {
            ffi::lattice_node_upsert_by_key(
                self.raw,
                label_c.as_ptr(),
                key_prop_c.as_ptr(),
                &c_key_val,
                props_ptr,
                entries.len() as u32,
                &mut node_id,
                &mut created,
            )
        };
        drop(entries);
        drop(prop_keys_c);
        drop(arena);
        drop(owned_key_val);
        check(rc)?;

        Ok(UpsertResult { node_id, created })
    }

    /// Assert a SQL:2011-style functional temporal relationship, optionally coalescing
    /// an active edge to the same target and superseding prior active edges of `edge_type`.
    pub fn assert_temporal_edge(&self, opts: &TemporalEdgeOptions) -> Result<TemporalEdgeResult> {
        self.ensure_writable()?;
        if opts.properties.len() > u32::MAX as usize {
            return Err(LatticeError::invalid_arg("property count exceeds u32::MAX"));
        }

        let edge_type_c = to_cstring(&opts.edge_type, "edge_type")?;
        let vf_key_c = match &opts.valid_from_key {
            Some(s) => Some(to_cstring(s, "valid_from_key")?),
            None => None,
        };
        let vt_key_c = match &opts.valid_to_key {
            Some(s) => Some(to_cstring(s, "valid_to_key")?),
            None => None,
        };

        let mut arena = ValueArena::new();
        let mut prop_keys_c: Vec<CString> = Vec::with_capacity(opts.properties.len());
        for k in opts.properties.keys() {
            prop_keys_c.push(to_cstring(k, "property key")?);
        }
        let mut entries: Vec<ffi::lattice_property_entry> =
            Vec::with_capacity(opts.properties.len());
        for (kc, (_, v)) in prop_keys_c.iter().zip(opts.properties.iter()) {
            entries.push(ffi::lattice_property_entry {
                key: kc.as_ptr(),
                value: arena.encode(v),
            });
        }
        let props_ptr = if entries.is_empty() {
            core::ptr::null()
        } else {
            entries.as_ptr()
        };

        let c_opts = ffi::lattice_temporal_edge_options {
            struct_size: core::mem::size_of::<ffi::lattice_temporal_edge_options>(),
            source_id: opts.source_id,
            target_id: opts.target_id,
            edge_type: edge_type_c.as_ptr(),
            valid_from_ms: opts.valid_from_ms,
            properties: props_ptr,
            property_count: entries.len() as u32,
            disable_supersede_active: !opts.supersede_active,
            disable_coalesce_same_target: !opts.coalesce_same_target,
            valid_from_key: vf_key_c.as_ref().map_or(core::ptr::null(), |c| c.as_ptr()),
            valid_to_key: vt_key_c.as_ref().map_or(core::ptr::null(), |c| c.as_ptr()),
        };

        let mut edge_id: EdgeId = 0;
        let mut superseded_count: u32 = 0;
        let rc = unsafe {
            ffi::lattice_edge_assert_temporal(
                self.raw,
                &c_opts,
                &mut edge_id,
                &mut superseded_count,
            )
        };
        drop(entries);
        drop(prop_keys_c);
        drop(arena);
        check(rc)?;

        Ok(TemporalEdgeResult {
            edge_id,
            superseded_count,
        })
    }

    /// Cascade-invalidate `root_node_ids`, their owned child chunks, and transitive
    /// dependent provenance claims/summaries in [`ForgetMode::Tombstone`] or
    /// [`ForgetMode::HardDelete`] mode.
    pub fn forget_closure(
        &self,
        root_node_ids: &[NodeId],
        opts: &ForgetClosureOptions,
    ) -> Result<ForgetClosureStats> {
        self.ensure_writable()?;

        let mut child_cstrings: Vec<CString> = Vec::new();
        let mut child_ptrs: Vec<*const c_char> = Vec::new();
        let use_custom_child = if let Some(ref list) = opts.child_edge_types {
            child_cstrings.reserve(list.len());
            for s in list {
                child_cstrings.push(to_cstring(s, "child_edge_type")?);
            }
            child_ptrs = child_cstrings.iter().map(|c| c.as_ptr()).collect();
            true
        } else {
            false
        };

        let mut prov_cstrings: Vec<CString> = Vec::new();
        let mut prov_ptrs: Vec<*const c_char> = Vec::new();
        let use_custom_prov = if let Some(ref list) = opts.provenance_edge_types {
            prov_cstrings.reserve(list.len());
            for s in list {
                prov_cstrings.push(to_cstring(s, "provenance_edge_type")?);
            }
            prov_ptrs = prov_cstrings.iter().map(|c| c.as_ptr()).collect();
            true
        } else {
            false
        };

        let preserve_c = match &opts.preserve_property {
            Some(s) => Some(to_cstring(s, "preserve_property")?),
            None => None,
        };

        let mut rm_label_cstrings: Vec<CString> = Vec::with_capacity(opts.remove_labels.len());
        for s in &opts.remove_labels {
            rm_label_cstrings.push(to_cstring(s, "remove_label")?);
        }
        let rm_label_ptrs: Vec<*const c_char> =
            rm_label_cstrings.iter().map(|c| c.as_ptr()).collect();

        let c_opts = ffi::lattice_forget_closure_options {
            struct_size: core::mem::size_of::<ffi::lattice_forget_closure_options>(),
            mode: opts.mode.to_raw(),
            child_edge_types: if child_ptrs.is_empty() {
                core::ptr::null()
            } else {
                child_ptrs.as_ptr()
            },
            child_edge_type_count: child_ptrs.len(),
            use_custom_child_edge_types: use_custom_child,
            provenance_edge_types: if prov_ptrs.is_empty() {
                core::ptr::null()
            } else {
                prov_ptrs.as_ptr()
            },
            provenance_edge_type_count: prov_ptrs.len(),
            use_custom_provenance_edge_types: use_custom_prov,
            preserve_property: preserve_c
                .as_ref()
                .map_or(core::ptr::null(), |c| c.as_ptr()),
            remove_labels: if rm_label_ptrs.is_empty() {
                core::ptr::null()
            } else {
                rm_label_ptrs.as_ptr()
            },
            remove_label_count: rm_label_ptrs.len(),
            has_timestamp_ms: opts.timestamp_ms.is_some(),
            timestamp_ms: opts.timestamp_ms.unwrap_or(0),
        };

        let roots_ptr = if root_node_ids.is_empty() {
            core::ptr::null()
        } else {
            root_node_ids.as_ptr()
        };
        let mut roots_processed: u32 = 0;
        let mut derived_affected: u32 = 0;
        let rc = unsafe {
            ffi::lattice_forget_closure(
                self.raw,
                roots_ptr,
                root_node_ids.len(),
                &c_opts,
                &mut roots_processed,
                &mut derived_affected,
            )
        };
        drop(rm_label_ptrs);
        drop(rm_label_cstrings);
        drop(prov_ptrs);
        drop(prov_cstrings);
        drop(child_ptrs);
        drop(child_cstrings);
        check(rc)?;

        Ok(ForgetClosureStats {
            roots_processed,
            derived_affected,
        })
    }

    /// Resolve a surface entity mention against existing nodes (exact, alias, fuzzy, or semantic),
    /// optionally creating the entity or recording the new alias atomically.
    pub fn resolve_entity(
        &mut self,
        label: &str,
        name: &str,
        options: impl Borrow<ResolveOptions>,
    ) -> Result<EntityResolution> {
        self.ensure_active()?;
        let opts = options.borrow();
        if self.read_only && opts.create_if_missing {
            return Err(LatticeError::new(
                ErrorCode::ReadOnly,
                "cannot resolve_entity with create_if_missing=true in a read-only transaction",
            ));
        }

        let label_c = CString::new(label)
            .map_err(|_| LatticeError::invalid_arg("label contains interior NUL byte"))?;
        let name_c = CString::new(name)
            .map_err(|_| LatticeError::invalid_arg("entity name contains interior NUL byte"))?;
        let name_prop_c = CString::new(opts.name_property.as_str())
            .map_err(|_| LatticeError::invalid_arg("name_property contains interior NUL byte"))?;
        let aliases_c = match &opts.aliases_property {
            Some(ap) => CString::new(ap.as_str()).map_err(|_| {
                LatticeError::invalid_arg("aliases_property contains interior NUL byte")
            })?,
            None => CString::new("").unwrap(),
        };
        let vec_prop_c = match &opts.vector_property {
            Some(vp) => Some(CString::new(vp.as_str()).map_err(|_| {
                LatticeError::invalid_arg("vector_property contains interior NUL byte")
            })?),
            None => None,
        };

        let (qvec_ptr, qvec_dims) = match &opts.query_vector {
            Some(v) if !v.is_empty() => (v.as_ptr(), v.len() as u32),
            _ => (core::ptr::null(), 0),
        };

        let (disable_fuzzy, max_edit_distance) = if opts.max_edit_distance == 0 {
            (true, 0)
        } else {
            (false, opts.max_edit_distance)
        };

        let c_opts = ffi::lattice_resolve_entity_options {
            struct_size: core::mem::size_of::<ffi::lattice_resolve_entity_options>(),
            label: label_c.as_ptr(),
            name: name_c.as_ptr(),
            name_len: name.len(),
            name_property: name_prop_c.as_ptr(),
            aliases_property: aliases_c.as_ptr(),
            vector_property: vec_prop_c
                .as_ref()
                .map_or(core::ptr::null(), |c| c.as_ptr()),
            query_vector: qvec_ptr,
            query_vector_dims: qvec_dims,
            max_edit_distance,
            max_vector_distance: opts.max_vector_distance,
            disable_fuzzy,
            use_hash_embed: opts.use_hash_embed,
            create_if_missing: opts.create_if_missing,
            record_alias: if self.read_only {
                false
            } else {
                opts.record_alias
            },
        };

        let mut raw_out = ffi::lattice_resolve_entity_result {
            found: false,
            created: false,
            node_id: 0,
            match_kind: ffi::LATTICE_ENTITY_MATCH_NONE,
            confidence: 0.0,
        };
        let rc = unsafe { ffi::lattice_resolve_entity(self.raw, &c_opts, &mut raw_out) };
        check(rc)?;

        Ok(EntityResolution {
            found: raw_out.found,
            created: raw_out.created,
            node_id: raw_out.node_id,
            match_kind: EntityMatchKind::from_raw(raw_out.match_kind),
            confidence: raw_out.confidence,
        })
    }

    /// Attach a custom (e.g. LLM-generated) thematic summary to a `:Community` node inside
    /// this read-write transaction, clearing `dirty = false` and stamping `summarized_at`.
    pub fn set_community_summary(&self, community_node_id: NodeId, summary: &str) -> Result<()> {
        self.ensure_writable()?;
        let summary_ptr = if summary.is_empty() {
            c"".as_ptr()
        } else {
            summary.as_ptr() as *const c_char
        };
        let rc = unsafe {
            ffi::lattice_set_community_summary_txn(
                self.raw,
                community_node_id,
                summary_ptr,
                summary.len(),
            )
        };
        check(rc)
    }

    /// Execute a Cypher query inside this transaction's snapshot using the
    /// prepare / bind / execute C API (`lattice_query_prepare`, `lattice_query_bind`,
    /// `lattice_query_bind_vector`, `lattice_query_execute`, `lattice_result_*`).
    pub fn query(&self, cypher: &str, params: impl IntoParams) -> Result<QueryResult> {
        self.ensure_active()?;
        let cypher_c = CString::new(cypher)
            .map_err(|_| LatticeError::invalid_arg("Cypher query contains interior NUL byte"))?;
        let param_pairs = params.into_params();

        let mut query_ptr: *mut ffi::lattice_query = core::ptr::null_mut();
        let rc =
            unsafe { ffi::lattice_query_prepare(self.db_raw, cypher_c.as_ptr(), &mut query_ptr) };
        check(rc)?;

        struct QueryGuard(*mut ffi::lattice_query);
        impl Drop for QueryGuard {
            fn drop(&mut self) {
                if !self.0.is_null() {
                    unsafe { ffi::lattice_query_free(self.0) };
                }
            }
        }
        let guard = QueryGuard(query_ptr);

        for (name, val) in &param_pairs {
            let name_c = CString::new(name.as_str()).map_err(|_| {
                LatticeError::invalid_arg("parameter name contains interior NUL byte")
            })?;
            match val {
                Value::Vector(vec) => {
                    let vptr = if vec.is_empty() {
                        core::ptr::null()
                    } else {
                        vec.as_ptr()
                    };
                    let brc = unsafe {
                        ffi::lattice_query_bind_vector(
                            guard.0,
                            name_c.as_ptr(),
                            vptr,
                            vec.len() as u32,
                        )
                    };
                    check(brc)?;
                }
                other => {
                    let mut arena = ValueArena::new();
                    let c_val = arena.encode(other);
                    let brc = unsafe { ffi::lattice_query_bind(guard.0, name_c.as_ptr(), &c_val) };
                    drop(arena);
                    check(brc)?;
                }
            }
        }

        let mut result_ptr: *mut ffi::lattice_result = core::ptr::null_mut();
        let exec_rc = unsafe { ffi::lattice_query_execute(guard.0, self.raw, &mut result_ptr) };
        if exec_rc != ffi::LATTICE_OK {
            let err = unsafe { LatticeError::from_query(exec_rc, guard.0) };
            return Err(err);
        }

        struct ResultGuard(*mut ffi::lattice_result);
        impl Drop for ResultGuard {
            fn drop(&mut self) {
                if !self.0.is_null() {
                    unsafe { ffi::lattice_result_free(self.0) };
                }
            }
        }
        let res_guard = ResultGuard(result_ptr);

        let col_count = unsafe { ffi::lattice_result_column_count(res_guard.0) };
        let mut columns = Vec::with_capacity(col_count as usize);
        for i in 0..col_count {
            let col_ptr = unsafe { ffi::lattice_result_column_name(res_guard.0, i) };
            if col_ptr.is_null() {
                columns.push(format!("column_{i}"));
            } else {
                let name = unsafe { CStr::from_ptr(col_ptr).to_string_lossy().into_owned() };
                columns.push(name);
            }
        }

        let mut rows = Vec::new();
        while unsafe { ffi::lattice_result_next(res_guard.0) } {
            let mut row = BTreeMap::new();
            for (i, col_name) in columns.iter().enumerate() {
                let mut c_val = ffi::lattice_value {
                    r#type: ffi::LATTICE_VALUE_NULL,
                    data: ffi::lattice_value_data { int_val: 0 },
                };
                let grc = unsafe { ffi::lattice_result_get(res_guard.0, i as u32, &mut c_val) };
                check(grc)?;
                let val = unsafe { Value::from_ffi(&c_val) };
                row.insert(col_name.clone(), val);
            }
            rows.push(row);
        }

        Ok(QueryResult { columns, rows })
    }

    /// Pre-filtered HNSW vector similarity search inside this transaction snapshot.
    #[allow(clippy::too_many_arguments)]
    pub fn vector_search_filtered(
        &self,
        label: Option<&str>,
        vector_property: Option<&str>,
        query_vector: &[f32],
        k: u32,
        ef_search: u16,
        filter_property: &str,
        filter_value: impl Into<Value>,
    ) -> Result<Vec<VectorHit>> {
        self.ensure_active()?;
        if query_vector.is_empty() {
            return Err(LatticeError::invalid_arg("query vector must not be empty"));
        }
        let label_c = match label {
            Some(s) => Some(to_cstring(s, "label")?),
            None => None,
        };
        let vprop_c = match vector_property {
            Some(s) => Some(to_cstring(s, "vector_property")?),
            None => None,
        };
        let fprop_c = to_cstring(filter_property, "filter_property")?;
        let owned_val = filter_value.into();
        let mut arena = ValueArena::new();
        let c_val = arena.encode(&owned_val);

        let mut res_ptr: *mut ffi::lattice_vector_result = core::ptr::null_mut();
        let rc = unsafe {
            ffi::lattice_vector_search_filtered_txn(
                self.raw,
                label_c.as_ref().map_or(core::ptr::null(), |c| c.as_ptr()),
                vprop_c.as_ref().map_or(core::ptr::null(), |c| c.as_ptr()),
                query_vector.as_ptr(),
                query_vector.len() as u32,
                k,
                ef_search,
                fprop_c.as_ptr(),
                &c_val,
                &mut res_ptr,
            )
        };
        drop(arena);
        drop(owned_val);
        check(rc)?;
        collect_vector_results(res_ptr)
    }

    /// Pre-filtered BM25 full-text search inside this transaction snapshot.
    pub fn fts_search_filtered(
        &self,
        label: &str,
        property: &str,
        query: &str,
        limit: u32,
        filter_property: &str,
        filter_value: impl Into<Value>,
    ) -> Result<Vec<FtsHit>> {
        self.ensure_active()?;
        let lc = to_cstring(label, "label")?;
        let pc = to_cstring(property, "property")?;
        let qc = to_cstring(query, "query")?;
        let fprop_c = to_cstring(filter_property, "filter_property")?;
        let owned_val = filter_value.into();
        let mut arena = ValueArena::new();
        let c_val = arena.encode(&owned_val);

        let mut res_ptr: *mut ffi::lattice_fts_result = core::ptr::null_mut();
        let rc = unsafe {
            ffi::lattice_fts_search_filtered_txn(
                self.raw,
                lc.as_ptr(),
                pc.as_ptr(),
                qc.as_ptr(),
                limit,
                fprop_c.as_ptr(),
                &c_val,
                &mut res_ptr,
            )
        };
        drop(arena);
        drop(owned_val);
        check(rc)?;
        collect_fts_results(res_ptr)
    }

    /// Run token-budgeted GraphRAG context retrieval inside this transaction snapshot.
    pub fn retrieve_context(&self, options: &ContextOptions) -> Result<ContextResult> {
        self.ensure_active()?;
        let mut raw_res: *mut ffi::lattice_context_result = core::ptr::null_mut();
        with_context_options_v4(options, |c_opts| {
            let rc =
                unsafe { ffi::lattice_retrieve_context_txn_v4(self.raw, c_opts, &mut raw_res) };
            check(rc)
        })?;
        build_context_result(raw_res)
    }

    /// Store raw bytes (or UTF-8 text when `is_text == true`) as a BLAKE3-deduplicated immutable blob.
    pub fn put_blob(&self, data: &[u8], is_text: bool) -> Result<Span> {
        self.ensure_writable()?;
        let ptr = if data.is_empty() {
            core::ptr::null()
        } else {
            data.as_ptr()
        };
        let mut c_span = ffi::lattice_span::default();
        let rc = unsafe { ffi::lattice_blob_put(self.raw, ptr, data.len(), is_text, &mut c_span) };
        check(rc)?;
        Ok(Span::new(c_span.blob_id, c_span.offset, c_span.length))
    }

    /// Store UTF-8 text as a BLAKE3-deduplicated immutable blob inside this write transaction.
    pub fn put_text_blob(&self, text: &str) -> Result<Span> {
        self.put_blob(text.as_bytes(), true)
    }

    /// Stream `[slice_offset .. slice_offset + max_len)` within `span` inside this transaction snapshot.
    pub fn read_span(&self, span: Span, slice_offset: u32, max_len: u32) -> Result<Vec<u8>> {
        self.ensure_active()?;
        let remaining = span.length.saturating_sub(slice_offset);
        let req_len = remaining.min(max_len);
        let mut buf = vec![0u8; (req_len as usize).max(1)];
        let mut bytes_read: usize = 0;
        let mut is_text = false;
        let c_span = ffi::lattice_span {
            blob_id: span.blob_id,
            offset: span.offset,
            length: span.length,
        };
        let rc = unsafe {
            ffi::lattice_span_read(
                self.db_raw,
                self.raw,
                c_span,
                slice_offset,
                req_len,
                buf.as_mut_ptr(),
                &mut bytes_read,
                &mut is_text,
            )
        };
        check(rc)?;
        buf.truncate(bytes_read);
        Ok(buf)
    }

    /// Stream a UTF-8 sub-range of `span` inside this transaction snapshot.
    pub fn read_span_text(&self, span: Span, slice_offset: u32, max_len: u32) -> Result<String> {
        let bytes = self.read_span(span, slice_offset, max_len)?;
        String::from_utf8(bytes)
            .map_err(|e| LatticeError::new(ErrorCode::InvalidArg, format!("span slice is not valid UTF-8: {e}")))
    }
}

impl Drop for Transaction<'_> {
    fn drop(&mut self) {
        if !self.settled && !self.raw.is_null() {
            unsafe {
                let _ = ffi::lattice_rollback(self.raw);
            }
            self.settled = true;
            self.raw = core::ptr::null_mut();
        }
    }
}
