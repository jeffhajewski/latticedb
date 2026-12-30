package cgobridge

/*
#include "helpers.h"
*/
import "C"

import (
	"encoding/binary"
	"encoding/json"
	"fmt"
	"math"
	"runtime"
	"strings"
	"unsafe"
)

type ErrorCode int

const (
	ErrorOK               ErrorCode = 0
	ErrorGeneric          ErrorCode = -1
	ErrorIO               ErrorCode = -2
	ErrorCorruption       ErrorCode = -3
	ErrorNotFound         ErrorCode = -4
	ErrorAlreadyExists    ErrorCode = -5
	ErrorInvalidArg       ErrorCode = -6
	ErrorTxnAborted       ErrorCode = -7
	ErrorLockTimeout      ErrorCode = -8
	ErrorReadOnly         ErrorCode = -9
	ErrorFull             ErrorCode = -10
	ErrorVersionMismatch  ErrorCode = -11
	ErrorChecksum         ErrorCode = -12
	ErrorOutOfMemory      ErrorCode = -13
	ErrorUnsupported      ErrorCode = -14
	ErrorValueTooLarge    ErrorCode = -15
	ErrorDatabaseLocked   ErrorCode = -16
	ErrorHasRelationships ErrorCode = -17
	ErrorConfigMismatch   ErrorCode = -18
	ErrorNeedsNewerWriter ErrorCode = -19
)

type QueryErrorStage int

const (
	QueryErrorStageNone      QueryErrorStage = 0
	QueryErrorStageParse     QueryErrorStage = 1
	QueryErrorStageSemantic  QueryErrorStage = 2
	QueryErrorStagePlan      QueryErrorStage = 3
	QueryErrorStageExecution QueryErrorStage = 4
)

type Error struct {
	Code    ErrorCode
	Message string
}

func (e *Error) Error() string {
	return e.Message
}

type QueryExecutionError struct {
	Code           ErrorCode
	Stage          QueryErrorStage
	Message        string
	DiagnosticCode string
	HasLocation    bool
	Line           uint32
	Column         uint32
	Length         uint32
}

func (e *QueryExecutionError) Error() string {
	return e.Message
}

type OpenOptions struct {
	Create               bool
	ReadOnly             bool
	CacheSizeMB          uint32
	PageSize             uint32
	EnableWAL            bool
	EnableAdjacencyCache bool
	EnableVector         bool
	VectorDimensions     uint16
	// Lock takes a lock on the file so two processes cannot tread on each other.
	// A read-write handle takes it exclusively and a read-only handle shares it,
	// so Open returns an error rather than waiting. Turning it off is for
	// filesystems where locking does not work; it does not make concurrent
	// access safe.
	Lock bool
	// The lattice_open_options_v5 fields. 0 means "not set" for each.
	SyncMode             uint8
	FullFsync            uint8
	VectorMetric         uint8
	VectorM              uint16
	VectorEfConstruction uint16
	// A lattice_changefeed_retention and its value (events or milliseconds).
	ChangefeedRetention      uint8
	ChangefeedRetentionValue uint64
	EncryptionKey            string
}

type QueryResult struct {
	Columns []string
	Rows    []map[string]any
}

type QueryCacheStats struct {
	Entries uint32
	Hits    uint64
	Misses  uint64
}

type CheckpointStats struct {
	PagesFlushed  uint32
	DurationNS    uint64
	CheckpointLSN uint64
	WALTruncated  bool
}

type BackupStats struct {
	BytesCopied  uint64
	PagesCopied  uint32
	PagesFlushed uint32
	DurationNS   uint64
}

type VectorSearchResult struct {
	NodeID   uint64
	Distance float32
}

type FTSSearchResult struct {
	NodeID uint64
	Score  float32
}

type StreamRecord struct {
	Sequence uint64
	Kind     string
	Payload  any
}

type EdgeRecord struct {
	ID       uint64
	SourceID uint64
	TargetID uint64
	Type     string
}

type DB struct {
	ptr *C.lattice_database
}

type Tx struct {
	ptr *C.lattice_txn
	db  *DB
}

type queryHandle struct {
	ptr *C.lattice_query
}

type resultHandle struct {
	ptr *C.lattice_result
}

type EmbeddingAPIFormat int

const (
	EmbeddingAPIFormatOllama EmbeddingAPIFormat = 0
	EmbeddingAPIFormatOpenAI EmbeddingAPIFormat = 1
)

type EmbeddingConfig struct {
	Endpoint  string
	Model     string
	APIFormat EmbeddingAPIFormat
	APIKey    string
	TimeoutMS uint32
}

type EmbeddingClient struct {
	ptr   *C.lattice_embedding_client
	alloc *cAlloc
}

func Version() string {
	return C.GoString(C.lattice_version())
}

func Open(path string, opts OpenOptions) (*DB, error) {
	cPath := C.CString(path)
	defer C.free(unsafe.Pointer(cPath))

	cOpts := C.lattice_open_options_v5{
		struct_size:                C.size_t(unsafe.Sizeof(C.lattice_open_options_v5{})),
		create:                     C.bool(opts.Create),
		read_only:                  C.bool(opts.ReadOnly),
		cache_size_mb:              C.uint32_t(opts.CacheSizeMB),
		page_size:                  C.uint32_t(opts.PageSize),
		enable_vector:              C.bool(opts.EnableVector),
		vector_dimensions:          C.uint16_t(opts.VectorDimensions),
		enable_wal:                 C.bool(opts.EnableWAL),
		enable_adjacency_cache:     C.bool(opts.EnableAdjacencyCache),
		lock:                       C.bool(opts.Lock),
		sync_mode:                  C.uint8_t(opts.SyncMode),
		full_fsync:                 C.uint8_t(opts.FullFsync),
		vector_metric:              C.uint8_t(opts.VectorMetric),
		vector_m:                   C.uint16_t(opts.VectorM),
		vector_ef_construction:     C.uint16_t(opts.VectorEfConstruction),
		changefeed_retention:       C.uint8_t(opts.ChangefeedRetention),
		changefeed_retention_value: C.uint64_t(opts.ChangefeedRetentionValue),
	}

	var db *C.lattice_database
	if opts.EncryptionKey != "" {
		keyBytes := []byte(opts.EncryptionKey)
		keyPtr := (*C.uint8_t)(C.CBytes(keyBytes))
		defer C.free(unsafe.Pointer(keyPtr))
		if err := errorFromCode(ErrorCode(C.lattice_open_encrypted(
			cPath,
			keyPtr,
			C.size_t(len(keyBytes)),
			&cOpts,
			&db,
		))); err != nil {
			return nil, err
		}
	} else {
		if err := errorFromCode(ErrorCode(C.lattice_open_v5(cPath, &cOpts, &db))); err != nil {
			return nil, err
		}
	}

	return &DB{ptr: db}, nil
}

// Serialize returns the whole database as bytes.
func (db *DB) Serialize() ([]byte, error) {
	if db == nil || db.ptr == nil {
		return nil, errorFromCode(ErrorInvalidArg)
	}

	var cBytes *C.uint8_t
	var cLen C.size_t
	if err := errorFromCode(ErrorCode(C.lattice_serialize(db.ptr, &cBytes, &cLen))); err != nil {
		return nil, err
	}
	if cBytes == nil || cLen == 0 {
		return []byte{}, nil
	}

	// Copied into Go memory before the native buffer is released, so what the
	// caller holds does not depend on memory this function is about to free.
	out := copyCBytes(unsafe.Pointer(cBytes), uint64(cLen))
	C.lattice_free_bytes(cBytes, cLen)
	return out, nil
}

// Deserialize opens a database from bytes produced by Serialize.
func Deserialize(data []byte, opts OpenOptions) (*DB, error) {
	cOpts := C.lattice_open_options_v5{
		struct_size:                C.size_t(unsafe.Sizeof(C.lattice_open_options_v5{})),
		create:                     C.bool(false),
		read_only:                  C.bool(false),
		cache_size_mb:              C.uint32_t(opts.CacheSizeMB),
		page_size:                  C.uint32_t(opts.PageSize),
		enable_vector:              C.bool(opts.EnableVector),
		vector_dimensions:          C.uint16_t(opts.VectorDimensions),
		enable_wal:                 C.bool(opts.EnableWAL),
		enable_adjacency_cache:     C.bool(opts.EnableAdjacencyCache),
		lock:                       C.bool(opts.Lock),
		sync_mode:                  C.uint8_t(opts.SyncMode),
		full_fsync:                 C.uint8_t(opts.FullFsync),
		vector_metric:              C.uint8_t(opts.VectorMetric),
		vector_m:                   C.uint16_t(opts.VectorM),
		vector_ef_construction:     C.uint16_t(opts.VectorEfConstruction),
		changefeed_retention:       C.uint8_t(opts.ChangefeedRetention),
		changefeed_retention_value: C.uint64_t(opts.ChangefeedRetentionValue),
	}

	var ptr *C.uint8_t
	if len(data) > 0 {
		ptr = (*C.uint8_t)(unsafe.Pointer(&data[0]))
	}

	var db *C.lattice_database
	if err := errorFromCode(ErrorCode(C.lattice_deserialize_v5(ptr, C.size_t(len(data)), &cOpts, &db))); err != nil {
		return nil, err
	}

	return &DB{ptr: db}, nil
}

func (db *DB) Close() (bool, error) {
	if db == nil || db.ptr == nil {
		return true, nil
	}
	code := ErrorCode(C.lattice_close(db.ptr))
	consumed := databaseCloseConsumesHandle(code)
	if consumed {
		db.ptr = nil
	}
	return consumed, errorFromCode(code)
}

func databaseCloseConsumesHandle(code ErrorCode) bool {
	return code == ErrorOK || code == ErrorIO
}

func (db *DB) Begin(readOnly bool) (*Tx, error) {
	if db == nil || db.ptr == nil {
		return nil, &Error{Code: ErrorInvalidArg, Message: "database is not open"}
	}

	var mode C.lattice_txn_mode = C.LATTICE_TXN_READ_WRITE
	if readOnly {
		mode = C.LATTICE_TXN_READ_ONLY
	}

	var txn *C.lattice_txn
	if err := errorFromCode(ErrorCode(C.lattice_begin(db.ptr, mode, &txn))); err != nil {
		return nil, err
	}

	return &Tx{ptr: txn, db: db}, nil
}

// Checkpoint runs lattice_checkpoint with mode, which the caller has checked.
func (db *DB) Checkpoint(mode int) (CheckpointStats, error) {
	if db == nil || db.ptr == nil {
		return CheckpointStats{}, &Error{Code: ErrorInvalidArg, Message: "database is not open"}
	}

	var stats C.lattice_checkpoint_stats
	if err := errorFromCode(ErrorCode(C.lattice_checkpoint(
		db.ptr,
		C.lattice_checkpoint_mode(mode),
		&stats,
	))); err != nil {
		return CheckpointStats{}, err
	}

	return CheckpointStats{
		PagesFlushed:  uint32(stats.pages_flushed),
		DurationNS:    uint64(stats.duration_ns),
		CheckpointLSN: uint64(stats.checkpoint_lsn),
		WALTruncated:  bool(stats.wal_truncated),
	}, nil
}

// SetAutoCheckpoint runs lattice_set_auto_checkpoint.
func (db *DB) SetAutoCheckpoint(maxWALFrames, minIntervalMS uint64) error {
	if db == nil || db.ptr == nil {
		return &Error{Code: ErrorInvalidArg, Message: "database is not open"}
	}
	return errorFromCode(ErrorCode(C.lattice_set_auto_checkpoint(
		db.ptr,
		C.uint64_t(maxWALFrames),
		C.uint64_t(minIntervalMS),
	)))
}

// Backup runs lattice_database_backup to write a standalone snapshot to destPath.
func (db *DB) Backup(destPath string) (BackupStats, error) {
	if db == nil || db.ptr == nil {
		return BackupStats{}, &Error{Code: ErrorInvalidArg, Message: "database is not open"}
	}
	if destPath == "" {
		return BackupStats{}, &Error{Code: ErrorInvalidArg, Message: "destination path must not be empty"}
	}

	cDest := C.CString(destPath)
	defer C.free(unsafe.Pointer(cDest))

	var stats C.lattice_backup_stats
	if err := errorFromCode(ErrorCode(C.lattice_database_backup(
		db.ptr,
		cDest,
		&stats,
	))); err != nil {
		return BackupStats{}, err
	}

	return BackupStats{
		BytesCopied:  uint64(stats.bytes_copied),
		PagesCopied:  uint32(stats.pages_copied),
		PagesFlushed: uint32(stats.pages_flushed),
		DurationNS:   uint64(stats.duration_ns),
	}, nil
}

func (db *DB) CacheClear() error {
	if db == nil || db.ptr == nil {
		return &Error{Code: ErrorInvalidArg, Message: "database is not open"}
	}
	return errorFromCode(ErrorCode(C.lattice_query_cache_clear(db.ptr)))
}

func (db *DB) CacheStats() (QueryCacheStats, error) {
	if db == nil || db.ptr == nil {
		return QueryCacheStats{}, &Error{Code: ErrorInvalidArg, Message: "database is not open"}
	}

	var entries C.uint32_t
	var hits C.uint64_t
	var misses C.uint64_t
	if err := errorFromCode(ErrorCode(C.lattice_query_cache_stats(
		db.ptr,
		&entries,
		&hits,
		&misses,
	))); err != nil {
		return QueryCacheStats{}, err
	}

	return QueryCacheStats{
		Entries: uint32(entries),
		Hits:    uint64(hits),
		Misses:  uint64(misses),
	}, nil
}

func (db *DB) CreateNodePropertyIndex(label, property string) error {
	if db == nil || db.ptr == nil {
		return &Error{Code: ErrorInvalidArg, Message: "database is not open"}
	}
	cLabel := C.CString(label)
	defer C.free(unsafe.Pointer(cLabel))
	cProperty := C.CString(property)
	defer C.free(unsafe.Pointer(cProperty))

	return errorFromCode(ErrorCode(C.lattice_node_property_index_create(
		db.ptr,
		cLabel,
		cProperty,
	)))
}

func (db *DB) DropNodePropertyIndex(label, property string) error {
	if db == nil || db.ptr == nil {
		return &Error{Code: ErrorInvalidArg, Message: "database is not open"}
	}
	cLabel := C.CString(label)
	defer C.free(unsafe.Pointer(cLabel))
	cProperty := C.CString(property)
	defer C.free(unsafe.Pointer(cProperty))

	return errorFromCode(ErrorCode(C.lattice_node_property_index_drop(
		db.ptr,
		cLabel,
		cProperty,
	)))
}

func (db *DB) CreateNodeFTSIndex(label, property string) error {
	if db == nil || db.ptr == nil {
		return &Error{Code: ErrorInvalidArg, Message: "database is not open"}
	}
	cLabel := C.CString(label)
	defer C.free(unsafe.Pointer(cLabel))
	cProperty := C.CString(property)
	defer C.free(unsafe.Pointer(cProperty))

	return errorFromCode(ErrorCode(C.lattice_node_fts_index_create(
		db.ptr,
		cLabel,
		cProperty,
	)))
}

func (db *DB) CreateNodeFTSIndexWithOptions(
	label, property string,
	useStemming, splitIdentifiers, trigrams, removeStopWords, removeAccents bool,
) error {
	if db == nil || db.ptr == nil {
		return &Error{Code: ErrorInvalidArg, Message: "database is not open"}
	}
	cLabel := C.CString(label)
	defer C.free(unsafe.Pointer(cLabel))
	cProperty := C.CString(property)
	defer C.free(unsafe.Pointer(cProperty))

	cOpts := C.lattice_fts_index_options{
		use_stemming:      C.bool(useStemming),
		split_identifiers: C.bool(splitIdentifiers),
		trigrams:          C.bool(trigrams),
		remove_stop_words: C.bool(removeStopWords),
		remove_accents:    C.bool(removeAccents),
	}
	return errorFromCode(ErrorCode(C.lattice_node_fts_index_create_with_options(
		db.ptr,
		cLabel,
		cProperty,
		&cOpts,
	)))
}

func (db *DB) DropNodeFTSIndex(label, property string) error {
	if db == nil || db.ptr == nil {
		return &Error{Code: ErrorInvalidArg, Message: "database is not open"}
	}
	cLabel := C.CString(label)
	defer C.free(unsafe.Pointer(cLabel))
	cProperty := C.CString(property)
	defer C.free(unsafe.Pointer(cProperty))

	return errorFromCode(ErrorCode(C.lattice_node_fts_index_drop(
		db.ptr,
		cLabel,
		cProperty,
	)))
}

func (db *DB) HasNodeFTSIndex(label, property string) (bool, error) {
	if db == nil || db.ptr == nil {
		return false, &Error{Code: ErrorInvalidArg, Message: "database is not open"}
	}
	cLabel := C.CString(label)
	defer C.free(unsafe.Pointer(cLabel))
	cProperty := C.CString(property)
	defer C.free(unsafe.Pointer(cProperty))

	var exists C.bool
	if err := errorFromCode(ErrorCode(C.lattice_node_fts_index_exists(
		db.ptr,
		cLabel,
		cProperty,
		&exists,
	))); err != nil {
		return false, err
	}
	return bool(exists), nil
}

func (db *DB) CreateNodeVectorIndex(label, property string, dimensions uint16, metric uint8, m, efConstruction uint16) error {
	if db == nil || db.ptr == nil {
		return &Error{Code: ErrorInvalidArg, Message: "database is not open"}
	}
	cLabel := C.CString(label)
	defer C.free(unsafe.Pointer(cLabel))
	cProperty := C.CString(property)
	defer C.free(unsafe.Pointer(cProperty))

	return errorFromCode(ErrorCode(C.lattice_node_vector_index_create(
		db.ptr,
		cLabel,
		cProperty,
		C.uint16_t(dimensions),
		C.uint8_t(metric),
		C.uint16_t(m),
		C.uint16_t(efConstruction),
	)))
}

func (db *DB) DropNodeVectorIndex(label, property string) error {
	if db == nil || db.ptr == nil {
		return &Error{Code: ErrorInvalidArg, Message: "database is not open"}
	}
	cLabel := C.CString(label)
	defer C.free(unsafe.Pointer(cLabel))
	cProperty := C.CString(property)
	defer C.free(unsafe.Pointer(cProperty))

	return errorFromCode(ErrorCode(C.lattice_node_vector_index_drop(db.ptr, cLabel, cProperty)))
}

func (db *DB) HasNodeVectorIndex(label, property string) (bool, error) {
	if db == nil || db.ptr == nil {
		return false, &Error{Code: ErrorInvalidArg, Message: "database is not open"}
	}
	cLabel := C.CString(label)
	defer C.free(unsafe.Pointer(cLabel))
	cProperty := C.CString(property)
	defer C.free(unsafe.Pointer(cProperty))

	var exists C.bool
	if err := errorFromCode(ErrorCode(C.lattice_node_vector_index_exists(db.ptr, cLabel, cProperty, &exists))); err != nil {
		return false, err
	}
	return bool(exists), nil
}

func (db *DB) CreateEdgeFTSIndex(edgeType, property string) error {
	if db == nil || db.ptr == nil {
		return &Error{Code: ErrorInvalidArg, Message: "database is not open"}
	}
	cType := C.CString(edgeType)
	defer C.free(unsafe.Pointer(cType))
	cProperty := C.CString(property)
	defer C.free(unsafe.Pointer(cProperty))

	return errorFromCode(ErrorCode(C.lattice_edge_fts_index_create(db.ptr, cType, cProperty)))
}

func (db *DB) CreateEdgeFTSIndexWithOptions(
	edgeType, property string,
	useStemming, splitIdentifiers, trigrams, removeStopWords, removeAccents bool,
) error {
	if db == nil || db.ptr == nil {
		return &Error{Code: ErrorInvalidArg, Message: "database is not open"}
	}
	cType := C.CString(edgeType)
	defer C.free(unsafe.Pointer(cType))
	cProperty := C.CString(property)
	defer C.free(unsafe.Pointer(cProperty))

	cOpts := C.lattice_fts_index_options{
		use_stemming:      C.bool(useStemming),
		split_identifiers: C.bool(splitIdentifiers),
		trigrams:          C.bool(trigrams),
		remove_stop_words: C.bool(removeStopWords),
		remove_accents:    C.bool(removeAccents),
	}
	return errorFromCode(ErrorCode(C.lattice_edge_fts_index_create_with_options(
		db.ptr,
		cType,
		cProperty,
		&cOpts,
	)))
}

func (db *DB) DropEdgeFTSIndex(edgeType, property string) error {
	if db == nil || db.ptr == nil {
		return &Error{Code: ErrorInvalidArg, Message: "database is not open"}
	}
	cType := C.CString(edgeType)
	defer C.free(unsafe.Pointer(cType))
	cProperty := C.CString(property)
	defer C.free(unsafe.Pointer(cProperty))

	return errorFromCode(ErrorCode(C.lattice_edge_fts_index_drop(db.ptr, cType, cProperty)))
}

func (db *DB) HasEdgeFTSIndex(edgeType, property string) (bool, error) {
	if db == nil || db.ptr == nil {
		return false, &Error{Code: ErrorInvalidArg, Message: "database is not open"}
	}
	cType := C.CString(edgeType)
	defer C.free(unsafe.Pointer(cType))
	cProperty := C.CString(property)
	defer C.free(unsafe.Pointer(cProperty))

	var exists C.bool
	if err := errorFromCode(ErrorCode(C.lattice_edge_fts_index_exists(db.ptr, cType, cProperty, &exists))); err != nil {
		return false, err
	}
	return bool(exists), nil
}

func (db *DB) CreateEdgePropertyIndex(edgeType, property string) error {
	if db == nil || db.ptr == nil {
		return &Error{Code: ErrorInvalidArg, Message: "database is not open"}
	}
	cType := C.CString(edgeType)
	defer C.free(unsafe.Pointer(cType))
	cProperty := C.CString(property)
	defer C.free(unsafe.Pointer(cProperty))

	return errorFromCode(ErrorCode(C.lattice_edge_property_index_create(
		db.ptr,
		cType,
		cProperty,
	)))
}

func (db *DB) DropEdgePropertyIndex(edgeType, property string) error {
	if db == nil || db.ptr == nil {
		return &Error{Code: ErrorInvalidArg, Message: "database is not open"}
	}
	cType := C.CString(edgeType)
	defer C.free(unsafe.Pointer(cType))
	cProperty := C.CString(property)
	defer C.free(unsafe.Pointer(cProperty))

	return errorFromCode(ErrorCode(C.lattice_edge_property_index_drop(
		db.ptr,
		cType,
		cProperty,
	)))
}

func (tx *Tx) Commit() error {
	if tx == nil || tx.ptr == nil {
		return nil
	}
	code := ErrorCode(C.lattice_commit(tx.ptr))
	// TXN_ABORTED means the C side has retired the handle (or had already): it
	// cannot be committed or rolled back again. Any other failure leaves the
	// transaction open for the caller to roll back.
	if code == ErrorOK || code == ErrorTxnAborted {
		tx.ptr = nil
	}
	return errorFromCode(code)
}

func (tx *Tx) Rollback() error {
	if tx == nil || tx.ptr == nil {
		return nil
	}
	err := errorFromCode(ErrorCode(C.lattice_rollback(tx.ptr)))
	if err == nil {
		tx.ptr = nil
	}
	return err
}

func (tx *Tx) CreateNode(label string) (uint64, error) {
	cLabel := C.CString(label)
	defer C.free(unsafe.Pointer(cLabel))

	var nodeID C.lattice_node_id
	if err := errorFromCode(ErrorCode(C.lattice_node_create(tx.ptr, cLabel, &nodeID))); err != nil {
		return 0, err
	}
	return uint64(nodeID), nil
}

func (tx *Tx) AddNodeLabel(nodeID uint64, label string) error {
	cLabel := C.CString(label)
	defer C.free(unsafe.Pointer(cLabel))

	return errorFromCode(ErrorCode(C.lattice_node_add_label(tx.ptr, C.lattice_node_id(nodeID), cLabel)))
}

func (tx *Tx) DeleteNode(nodeID uint64) error {
	return errorFromCode(ErrorCode(C.lattice_node_delete(tx.ptr, C.lattice_node_id(nodeID))))
}

func (tx *Tx) DetachDeleteNode(nodeID uint64) error {
	return errorFromCode(ErrorCode(C.lattice_node_detach_delete(tx.ptr, C.lattice_node_id(nodeID))))
}

func (tx *Tx) NodeExists(nodeID uint64) (bool, error) {
	var exists C.bool
	if err := errorFromCode(ErrorCode(C.lattice_node_exists(tx.ptr, C.lattice_node_id(nodeID), &exists))); err != nil {
		return false, err
	}
	return bool(exists), nil
}

func (tx *Tx) GetNodeLabels(nodeID uint64) ([]string, error) {
	var labels *C.char
	if err := errorFromCode(ErrorCode(C.lattice_node_get_labels(tx.ptr, C.lattice_node_id(nodeID), &labels))); err != nil {
		return nil, err
	}
	if labels == nil {
		return []string{}, nil
	}
	defer C.lattice_free_string(labels)

	raw := C.GoString(labels)
	if raw == "" {
		return []string{}, nil
	}
	return strings.Split(raw, ","), nil
}

func (tx *Tx) SetNodeVector(nodeID uint64, key string, vector []float32) error {
	cKey := C.CString(key)
	defer C.free(unsafe.Pointer(cKey))

	var vectorPtr *C.float
	if len(vector) > 0 {
		vectorPtr = (*C.float)(unsafe.Pointer(&vector[0]))
	}

	return errorFromCode(ErrorCode(C.lattice_node_set_vector(
		tx.ptr,
		C.lattice_node_id(nodeID),
		cKey,
		vectorPtr,
		C.uint32_t(len(vector)),
	)))
}

// GetNodeVector returns the node's vector, or nil when it has none.
func (tx *Tx) GetNodeVector(nodeID uint64, key string) ([]float32, error) {
	cKey := C.CString(key)
	defer C.free(unsafe.Pointer(cKey))

	var vectorOut *C.float
	var dimsOut C.uint32_t
	if err := errorFromCode(ErrorCode(C.lattice_node_get_vector(
		tx.ptr,
		C.lattice_node_id(nodeID),
		cKey,
		&vectorOut,
		&dimsOut,
	))); err != nil {
		return nil, err
	}
	if vectorOut == nil || dimsOut == 0 {
		return nil, nil
	}
	defer C.lattice_free_vector(vectorOut, dimsOut)

	out := make([]float32, int(dimsOut))
	copy(out, unsafe.Slice((*float32)(unsafe.Pointer(vectorOut)), len(out)))
	return out, nil
}

func (tx *Tx) RemoveNodeVector(nodeID uint64, key string) error {
	cKey := C.CString(key)
	defer C.free(unsafe.Pointer(cKey))

	return errorFromCode(ErrorCode(C.lattice_node_remove_vector(
		tx.ptr,
		C.lattice_node_id(nodeID),
		cKey,
	)))
}

func (tx *Tx) HasNodeVector(nodeID uint64, key string) (bool, error) {
	if tx == nil || tx.ptr == nil {
		return false, &Error{Code: ErrorInvalidArg, Message: "transaction is closed"}
	}
	var cKey *C.char
	if key != "" {
		cKey = C.CString(key)
		defer C.free(unsafe.Pointer(cKey))
	}

	var hasVec C.bool
	if err := errorFromCode(ErrorCode(C.lattice_node_has_vector(
		tx.ptr,
		C.lattice_node_id(nodeID),
		cKey,
		&hasVec,
	))); err != nil {
		return false, err
	}
	return bool(hasVec), nil
}

func (tx *Tx) BatchInsert(label string, vectors [][]float32) ([]uint64, error) {
	if len(vectors) == 0 {
		return []uint64{}, nil
	}

	alloc := &cAlloc{}
	defer alloc.freeAll()

	labelPtr, err := alloc.cString(label)
	if err != nil {
		return nil, err
	}

	specsPtr, err := alloc.malloc(uintptr(len(vectors)) * C.sizeof_lattice_node_with_vector)
	if err != nil {
		return nil, err
	}
	specs := unsafe.Slice((*C.lattice_node_with_vector)(specsPtr), len(vectors))

	for i, vector := range vectors {
		specs[i].label = labelPtr
		specs[i].dimensions = C.uint32_t(len(vector))

		if len(vector) > 0 {
			vectorPtr, allocErr := alloc.malloc(uintptr(len(vector)) * unsafe.Sizeof(float32(0)))
			if allocErr != nil {
				return nil, allocErr
			}
			copy(unsafe.Slice((*float32)(vectorPtr), len(vector)), vector)
			specs[i].vector = (*C.float)(vectorPtr)
		}
	}

	nodeIDs := make([]C.lattice_node_id, len(vectors))
	var created C.uint32_t
	if err := errorFromCode(ErrorCode(C.lattice_batch_insert(
		tx.ptr,
		(*C.lattice_node_with_vector)(specsPtr),
		C.uint32_t(len(vectors)),
		(*C.lattice_node_id)(unsafe.Pointer(&nodeIDs[0])),
		&created,
	))); err != nil {
		return nil, err
	}
	if int(created) < len(vectors) {
		return nil, &Error{
			Code:    ErrorGeneric,
			Message: fmt.Sprintf("batch insert partially failed: %d/%d nodes created; rollback the transaction", int(created), len(vectors)),
		}
	}

	out := make([]uint64, len(vectors))
	for i, nodeID := range nodeIDs {
		out[i] = uint64(nodeID)
	}
	return out, nil
}

type BatchNodeSpec struct {
	Labels     []string
	Properties map[string]any
}

func (tx *Tx) BatchInsertNodes(nodes []BatchNodeSpec) ([]uint64, error) {
	if len(nodes) == 0 {
		return []uint64{}, nil
	}

	alloc := &cAlloc{}
	defer alloc.freeAll()

	specSize := uintptr(C.lattice_go_node_spec_size())
	propEntrySize := uintptr(C.lattice_go_property_entry_size())
	ptrSize := unsafe.Sizeof((*C.char)(nil))

	specsPtr, err := alloc.malloc(uintptr(len(nodes)) * specSize)
	if err != nil {
		return nil, err
	}

	labelCache := make(map[string]*C.char)
	keyCache := make(map[string]*C.char)

	for i, node := range nodes {
		specElem := (*C.lattice_node_spec)(unsafe.Add(specsPtr, uintptr(i)*specSize))

		var cLabelsPtr **C.char
		if len(node.Labels) > 0 {
			rawLabels, allocErr := alloc.malloc(uintptr(len(node.Labels)) * ptrSize)
			if allocErr != nil {
				return nil, allocErr
			}
			labelSlice := unsafe.Slice((**C.char)(rawLabels), len(node.Labels))
			for li, lbl := range node.Labels {
				cStr, ok := labelCache[lbl]
				if !ok {
					cStr, allocErr = alloc.cString(lbl)
					if allocErr != nil {
						return nil, allocErr
					}
					labelCache[lbl] = cStr
				}
				labelSlice[li] = cStr
			}
			cLabelsPtr = (**C.char)(rawLabels)
		}

		var cPropsPtr *C.lattice_property_entry
		if len(node.Properties) > 0 {
			rawProps, allocErr := alloc.malloc(uintptr(len(node.Properties)) * propEntrySize)
			if allocErr != nil {
				return nil, allocErr
			}
			pi := 0
			for key, rawVal := range node.Properties {
				normalized, normErr := normalizeValue(rawVal)
				if normErr != nil {
					return nil, normErr
				}
				cKey, ok := keyCache[key]
				if !ok {
					cKey, allocErr = alloc.cString(key)
					if allocErr != nil {
						return nil, allocErr
					}
					keyCache[key] = cKey
				}
				entryElem := (*C.lattice_property_entry)(unsafe.Add(rawProps, uintptr(pi)*propEntrySize))
				C.lattice_go_property_entry_set_key(entryElem, cKey)
				if fillErr := fillValue(C.lattice_go_property_entry_value(entryElem), normalized, alloc); fillErr != nil {
					return nil, fillErr
				}
				pi++
			}
			cPropsPtr = (*C.lattice_property_entry)(rawProps)
		}

		C.lattice_go_node_spec_set(
			specElem,
			cLabelsPtr,
			C.uint32_t(len(node.Labels)),
			cPropsPtr,
			C.uint32_t(len(node.Properties)),
		)
	}

	nodeIDs := make([]C.lattice_node_id, len(nodes))
	var created C.uint32_t
	if err := errorFromCode(ErrorCode(C.lattice_batch_insert_nodes(
		tx.ptr,
		(*C.lattice_node_spec)(specsPtr),
		C.uint32_t(len(nodes)),
		(*C.lattice_node_id)(unsafe.Pointer(&nodeIDs[0])),
		&created,
	))); err != nil {
		return nil, err
	}
	if int(created) < len(nodes) {
		return nil, &Error{
			Code:    ErrorGeneric,
			Message: fmt.Sprintf("batch node insert partially failed: %d/%d nodes created; rollback the transaction", int(created), len(nodes)),
		}
	}

	out := make([]uint64, len(nodes))
	for i, nodeID := range nodeIDs {
		out[i] = uint64(nodeID)
	}
	return out, nil
}

type BatchEdgeSpec struct {
	Source     uint64
	Target     uint64
	Type       string
	Properties map[string]any
}

func (tx *Tx) BatchInsertEdges(edges []BatchEdgeSpec) ([]uint64, error) {
	if len(edges) == 0 {
		return []uint64{}, nil
	}

	alloc := &cAlloc{}
	defer alloc.freeAll()

	specSize := uintptr(C.lattice_go_edge_spec_size())
	propEntrySize := uintptr(C.lattice_go_property_entry_size())

	specsPtr, err := alloc.malloc(uintptr(len(edges)) * specSize)
	if err != nil {
		return nil, err
	}

	typeCache := make(map[string]*C.char)
	keyCache := make(map[string]*C.char)

	for i, edge := range edges {
		specElem := (*C.lattice_edge_spec)(unsafe.Add(specsPtr, uintptr(i)*specSize))

		cType, ok := typeCache[edge.Type]
		if !ok {
			var allocErr error
			cType, allocErr = alloc.cString(edge.Type)
			if allocErr != nil {
				return nil, allocErr
			}
			typeCache[edge.Type] = cType
		}

		var cPropsPtr *C.lattice_property_entry
		if len(edge.Properties) > 0 {
			rawProps, allocErr := alloc.malloc(uintptr(len(edge.Properties)) * propEntrySize)
			if allocErr != nil {
				return nil, allocErr
			}
			pi := 0
			for key, rawVal := range edge.Properties {
				normalized, normErr := normalizeValue(rawVal)
				if normErr != nil {
					return nil, normErr
				}
				cKey, kOk := keyCache[key]
				if !kOk {
					cKey, allocErr = alloc.cString(key)
					if allocErr != nil {
						return nil, allocErr
					}
					keyCache[key] = cKey
				}
				entryElem := (*C.lattice_property_entry)(unsafe.Add(rawProps, uintptr(pi)*propEntrySize))
				C.lattice_go_property_entry_set_key(entryElem, cKey)
				if fillErr := fillValue(C.lattice_go_property_entry_value(entryElem), normalized, alloc); fillErr != nil {
					return nil, fillErr
				}
				pi++
			}
			cPropsPtr = (*C.lattice_property_entry)(rawProps)
		}

		C.lattice_go_edge_spec_set(
			specElem,
			C.lattice_node_id(edge.Source),
			C.lattice_node_id(edge.Target),
			cType,
			cPropsPtr,
			C.uint32_t(len(edge.Properties)),
		)
	}

	edgeIDs := make([]C.lattice_edge_id, len(edges))
	var created C.uint32_t
	if err := errorFromCode(ErrorCode(C.lattice_batch_insert_edges(
		tx.ptr,
		(*C.lattice_edge_spec)(specsPtr),
		C.uint32_t(len(edges)),
		(*C.lattice_edge_id)(unsafe.Pointer(&edgeIDs[0])),
		&created,
	))); err != nil {
		return nil, err
	}
	if int(created) < len(edges) {
		return nil, &Error{
			Code:    ErrorGeneric,
			Message: fmt.Sprintf("batch edge insert partially failed: %d/%d edges created; rollback the transaction", int(created), len(edges)),
		}
	}

	out := make([]uint64, len(edges))
	for i, edgeID := range edgeIDs {
		out[i] = uint64(edgeID)
	}
	return out, nil
}

func encodePropertyEntries(properties map[string]any, alloc *cAlloc) (*C.lattice_property_entry, C.uint32_t, error) {
	if len(properties) == 0 {
		return nil, 0, nil
	}
	propEntrySize := uintptr(C.lattice_go_property_entry_size())
	rawProps, err := alloc.malloc(uintptr(len(properties)) * propEntrySize)
	if err != nil {
		return nil, 0, err
	}
	C.memset(rawProps, 0, C.size_t(uintptr(len(properties))*propEntrySize))
	pi := 0
	for key, rawVal := range properties {
		normalized, normErr := normalizeValue(rawVal)
		if normErr != nil {
			return nil, 0, normErr
		}
		cKey, allocErr := alloc.cString(key)
		if allocErr != nil {
			return nil, 0, allocErr
		}
		entryElem := (*C.lattice_property_entry)(unsafe.Add(rawProps, uintptr(pi)*propEntrySize))
		C.lattice_go_property_entry_set_key(entryElem, cKey)
		if fillErr := fillValue(C.lattice_go_property_entry_value(entryElem), normalized, alloc); fillErr != nil {
			return nil, 0, fillErr
		}
		pi++
	}
	return (*C.lattice_property_entry)(rawProps), C.uint32_t(len(properties)), nil
}

func encodeCStringArray(items []string, alloc *cAlloc) (**C.char, C.size_t, error) {
	if len(items) == 0 {
		return nil, 0, nil
	}
	ptrSize := unsafe.Sizeof((*C.char)(nil))
	raw, err := alloc.malloc(uintptr(len(items)) * ptrSize)
	if err != nil {
		return nil, 0, err
	}
	slice := unsafe.Slice((**C.char)(raw), len(items))
	for i, s := range items {
		cs, allocErr := alloc.cString(s)
		if allocErr != nil {
			return nil, 0, allocErr
		}
		slice[i] = cs
	}
	return (**C.char)(raw), C.size_t(len(items)), nil
}

func (tx *Tx) UpsertNodeByKey(label, keyProperty string, keyValue any, properties map[string]any) (uint64, bool, error) {
	if tx == nil || tx.ptr == nil {
		return 0, false, &Error{Code: ErrorInvalidArg, Message: "transaction is closed"}
	}
	alloc := &cAlloc{}
	defer alloc.freeAll()

	cLabel, err := alloc.cString(label)
	if err != nil {
		return 0, false, err
	}
	cKeyProp, err := alloc.cString(keyProperty)
	if err != nil {
		return 0, false, err
	}

	normKey, err := normalizeValue(keyValue)
	if err != nil {
		return 0, false, err
	}
	cKeyValPtr, err := alloc.malloc(C.sizeof_struct_lattice_value)
	if err != nil {
		return 0, false, err
	}
	cKeyVal := (*C.lattice_value)(cKeyValPtr)
	if err := fillValue(cKeyVal, normKey, alloc); err != nil {
		return 0, false, err
	}

	cProps, cPropCount, err := encodePropertyEntries(properties, alloc)
	if err != nil {
		return 0, false, err
	}

	var nodeID C.lattice_node_id
	var created C.bool
	rc := C.lattice_node_upsert_by_key(
		tx.ptr,
		cLabel,
		cKeyProp,
		cKeyVal,
		cProps,
		cPropCount,
		&nodeID,
		&created,
	)
	if err := errorFromCode(ErrorCode(rc)); err != nil {
		return 0, false, err
	}
	return uint64(nodeID), bool(created), nil
}

type TemporalEdgeOptions struct {
	SourceID                  uint64
	TargetID                  uint64
	EdgeType                  string
	ValidFromMS               int64
	Properties                map[string]any
	DisableSupersedeActive    bool
	DisableCoalesceSameTarget bool
	ValidFromKey              string
	ValidToKey                string
}

func (tx *Tx) AssertTemporalEdge(opts TemporalEdgeOptions) (uint64, uint32, error) {
	if tx == nil || tx.ptr == nil {
		return 0, 0, &Error{Code: ErrorInvalidArg, Message: "transaction is closed"}
	}
	alloc := &cAlloc{}
	defer alloc.freeAll()

	optSize := unsafe.Sizeof(C.lattice_temporal_edge_options{})
	cOptsPtr, err := alloc.malloc(optSize)
	if err != nil {
		return 0, 0, err
	}
	C.memset(cOptsPtr, 0, C.size_t(optSize))
	cOpts := (*C.lattice_temporal_edge_options)(cOptsPtr)
	cOpts.struct_size = C.size_t(optSize)
	cOpts.source_id = C.lattice_node_id(opts.SourceID)
	cOpts.target_id = C.lattice_node_id(opts.TargetID)

	cEdgeType, err := alloc.cString(opts.EdgeType)
	if err != nil {
		return 0, 0, err
	}
	cOpts.edge_type = cEdgeType
	cOpts.valid_from_ms = C.int64_t(opts.ValidFromMS)

	cProps, cPropCount, err := encodePropertyEntries(opts.Properties, alloc)
	if err != nil {
		return 0, 0, err
	}
	cOpts.properties = cProps
	cOpts.property_count = cPropCount
	cOpts.disable_supersede_active = C.bool(opts.DisableSupersedeActive)
	cOpts.disable_coalesce_same_target = C.bool(opts.DisableCoalesceSameTarget)

	if opts.ValidFromKey != "" {
		cVF, allocErr := alloc.cString(opts.ValidFromKey)
		if allocErr != nil {
			return 0, 0, allocErr
		}
		cOpts.valid_from_key = cVF
	}
	if opts.ValidToKey != "" {
		cVT, allocErr := alloc.cString(opts.ValidToKey)
		if allocErr != nil {
			return 0, 0, allocErr
		}
		cOpts.valid_to_key = cVT
	}

	var edgeID C.lattice_edge_id
	var superseded C.uint32_t
	rc := C.lattice_edge_assert_temporal(tx.ptr, cOpts, &edgeID, &superseded)
	if err := errorFromCode(ErrorCode(rc)); err != nil {
		return 0, 0, err
	}
	return uint64(edgeID), uint32(superseded), nil
}

type ForgetClosureOptions struct {
	HardDelete                   bool
	ChildEdgeTypes               []string
	UseCustomChildEdgeTypes      bool
	ProvenanceEdgeTypes          []string
	UseCustomProvenanceEdgeTypes bool
	PreserveProperty             string
	RemoveLabels                 []string
	HasTimestampMS               bool
	TimestampMS                  int64
}

func (tx *Tx) ForgetClosure(rootIDs []uint64, opts ForgetClosureOptions) (uint32, uint32, error) {
	if tx == nil || tx.ptr == nil {
		return 0, 0, &Error{Code: ErrorInvalidArg, Message: "transaction is closed"}
	}
	alloc := &cAlloc{}
	defer alloc.freeAll()

	optSize := unsafe.Sizeof(C.lattice_forget_closure_options{})
	cOptsPtr, err := alloc.malloc(optSize)
	if err != nil {
		return 0, 0, err
	}
	C.memset(cOptsPtr, 0, C.size_t(optSize))
	cOpts := (*C.lattice_forget_closure_options)(cOptsPtr)
	cOpts.struct_size = C.size_t(optSize)
	if opts.HardDelete {
		cOpts.mode = C.LATTICE_FORGET_HARD_DELETE
	} else {
		cOpts.mode = C.LATTICE_FORGET_TOMBSTONE
	}

	if len(opts.ChildEdgeTypes) > 0 {
		arr, count, allocErr := encodeCStringArray(opts.ChildEdgeTypes, alloc)
		if allocErr != nil {
			return 0, 0, allocErr
		}
		cOpts.child_edge_types = arr
		cOpts.child_edge_type_count = count
	}
	cOpts.use_custom_child_edge_types = C.bool(opts.UseCustomChildEdgeTypes)

	if len(opts.ProvenanceEdgeTypes) > 0 {
		arr, count, allocErr := encodeCStringArray(opts.ProvenanceEdgeTypes, alloc)
		if allocErr != nil {
			return 0, 0, allocErr
		}
		cOpts.provenance_edge_types = arr
		cOpts.provenance_edge_type_count = count
	}
	cOpts.use_custom_provenance_edge_types = C.bool(opts.UseCustomProvenanceEdgeTypes)

	if opts.PreserveProperty != "" {
		cPreserve, allocErr := alloc.cString(opts.PreserveProperty)
		if allocErr != nil {
			return 0, 0, allocErr
		}
		cOpts.preserve_property = cPreserve
	}

	if len(opts.RemoveLabels) > 0 {
		arr, count, allocErr := encodeCStringArray(opts.RemoveLabels, alloc)
		if allocErr != nil {
			return 0, 0, allocErr
		}
		cOpts.remove_labels = arr
		cOpts.remove_label_count = count
	}

	cOpts.has_timestamp_ms = C.bool(opts.HasTimestampMS)
	cOpts.timestamp_ms = C.int64_t(opts.TimestampMS)

	var rootsPtr *C.lattice_node_id
	if len(rootIDs) > 0 {
		rawRoots, allocErr := alloc.malloc(uintptr(len(rootIDs)) * unsafe.Sizeof(C.lattice_node_id(0)))
		if allocErr != nil {
			return 0, 0, allocErr
		}
		dst := unsafe.Slice((*C.lattice_node_id)(rawRoots), len(rootIDs))
		for i, id := range rootIDs {
			dst[i] = C.lattice_node_id(id)
		}
		rootsPtr = (*C.lattice_node_id)(rawRoots)
	}

	var rootsProcessed C.uint32_t
	var derivedAffected C.uint32_t
	rc := C.lattice_forget_closure(
		tx.ptr,
		rootsPtr,
		C.size_t(len(rootIDs)),
		cOpts,
		&rootsProcessed,
		&derivedAffected,
	)
	if err := errorFromCode(ErrorCode(rc)); err != nil {
		return 0, 0, err
	}
	return uint32(rootsProcessed), uint32(derivedAffected), nil
}

func (tx *Tx) PublishStream(stream, kind string, payload any) error {
	_, err := tx.PublishStreamGetSequence(stream, kind, payload)
	return err
}

func (tx *Tx) PublishStreamGetSequence(stream, kind string, payload any) (uint64, error) {
	var streamPtr unsafe.Pointer
	if len(stream) > 0 {
		streamPtr = C.CBytes([]byte(stream))
		defer C.free(streamPtr)
	}

	var kindPtr unsafe.Pointer
	if len(kind) > 0 {
		kindPtr = C.CBytes([]byte(kind))
		defer C.free(kindPtr)
	}

	cValue, cleanup, err := encodeValue(payload)
	if err != nil {
		return 0, err
	}
	defer cleanup()

	var sequence C.uint64_t
	if err := errorFromCode(ErrorCode(C.lattice_stream_publish_get_sequence(
		tx.ptr,
		(*C.char)(streamPtr),
		C.size_t(len(stream)),
		(*C.char)(kindPtr),
		C.size_t(len(kind)),
		cValue,
		&sequence,
	))); err != nil {
		return 0, err
	}

	return uint64(sequence), nil
}

func (tx *Tx) SetStreamOffset(stream, consumer string, sequence uint64) error {
	var streamPtr unsafe.Pointer
	if len(stream) > 0 {
		streamPtr = C.CBytes([]byte(stream))
		defer C.free(streamPtr)
	}

	var consumerPtr unsafe.Pointer
	if len(consumer) > 0 {
		consumerPtr = C.CBytes([]byte(consumer))
		defer C.free(consumerPtr)
	}

	return errorFromCode(ErrorCode(C.lattice_stream_set_offset(
		tx.ptr,
		(*C.char)(streamPtr),
		C.size_t(len(stream)),
		(*C.char)(consumerPtr),
		C.size_t(len(consumer)),
		C.uint64_t(sequence),
	)))
}

func (tx *Tx) TrimStream(stream string, beforeSequence uint64) error {
	var streamPtr unsafe.Pointer
	if len(stream) > 0 {
		streamPtr = C.CBytes([]byte(stream))
		defer C.free(streamPtr)
	}

	return errorFromCode(ErrorCode(C.lattice_stream_trim(
		tx.ptr,
		(*C.char)(streamPtr),
		C.size_t(len(stream)),
		C.uint64_t(beforeSequence),
	)))
}

func (tx *Tx) SetNodeProperty(nodeID uint64, key string, value any) error {
	cKey := C.CString(key)
	defer C.free(unsafe.Pointer(cKey))

	cValue, cleanup, err := encodeValue(value)
	if err != nil {
		return err
	}
	defer cleanup()

	return errorFromCode(ErrorCode(C.lattice_node_set_property(
		tx.ptr,
		C.lattice_node_id(nodeID),
		cKey,
		cValue,
	)))
}

func (tx *Tx) GetNodeProperty(nodeID uint64, key string) (any, bool, error) {
	cKey := C.CString(key)
	defer C.free(unsafe.Pointer(cKey))

	var out C.lattice_value
	code := ErrorCode(C.lattice_node_get_property(tx.ptr, C.lattice_node_id(nodeID), cKey, &out))
	if code == ErrorNotFound {
		return nil, false, nil
	}
	if err := errorFromCode(code); err != nil {
		return nil, false, err
	}
	defer C.lattice_value_free(&out)

	value, err := decodeValue(&out)
	if err != nil {
		return nil, false, err
	}
	return value, true, nil
}

func (tx *Tx) FindNodesByLabelProperty(
	label, property string,
	value any,
	limit uint,
) ([]uint64, error) {
	cLabel := C.CString(label)
	defer C.free(unsafe.Pointer(cLabel))
	cProperty := C.CString(property)
	defer C.free(unsafe.Pointer(cProperty))

	cValue, cleanup, err := encodeValue(value)
	if err != nil {
		return nil, err
	}
	defer cleanup()

	var idsPtr *C.lattice_node_id
	var count C.size_t
	if err := errorFromCode(ErrorCode(C.lattice_nodes_find_by_label_property(
		tx.ptr,
		cLabel,
		cProperty,
		cValue,
		C.size_t(limit),
		&idsPtr,
		&count,
	))); err != nil {
		return nil, err
	}
	if count == 0 || idsPtr == nil {
		return []uint64{}, nil
	}
	defer C.lattice_free_node_ids(idsPtr, count)

	n := int(count)
	src := unsafe.Slice((*uint64)(unsafe.Pointer(idsPtr)), n)
	out := make([]uint64, n)
	copy(out, src)
	return out, nil
}

func (tx *Tx) CreateEdge(sourceID, targetID uint64, edgeType string) (uint64, error) {
	cType := C.CString(edgeType)
	defer C.free(unsafe.Pointer(cType))

	var edgeID C.lattice_edge_id
	if err := errorFromCode(ErrorCode(C.lattice_edge_create(
		tx.ptr,
		C.lattice_node_id(sourceID),
		C.lattice_node_id(targetID),
		cType,
		&edgeID,
	))); err != nil {
		return 0, err
	}

	return uint64(edgeID), nil
}

func (tx *Tx) DeleteEdge(sourceID, targetID uint64, edgeType string) error {
	cType := C.CString(edgeType)
	defer C.free(unsafe.Pointer(cType))

	return errorFromCode(ErrorCode(C.lattice_edge_delete(
		tx.ptr,
		C.lattice_node_id(sourceID),
		C.lattice_node_id(targetID),
		cType,
	)))
}

func (tx *Tx) SetEdgeProperty(edgeID uint64, key string, value any) error {
	cKey := C.CString(key)
	defer C.free(unsafe.Pointer(cKey))

	cValue, cleanup, err := encodeValue(value)
	if err != nil {
		return err
	}
	defer cleanup()

	return errorFromCode(ErrorCode(C.lattice_edge_set_property(
		tx.ptr,
		C.lattice_edge_id(edgeID),
		cKey,
		cValue,
	)))
}

func (tx *Tx) GetEdgeProperty(edgeID uint64, key string) (any, bool, error) {
	cKey := C.CString(key)
	defer C.free(unsafe.Pointer(cKey))

	var out C.lattice_value
	code := ErrorCode(C.lattice_edge_get_property(tx.ptr, C.lattice_edge_id(edgeID), cKey, &out))
	if code == ErrorNotFound {
		return nil, false, nil
	}
	if err := errorFromCode(code); err != nil {
		return nil, false, err
	}
	defer C.lattice_value_free(&out)

	value, err := decodeValue(&out)
	if err != nil {
		return nil, false, err
	}
	return value, true, nil
}

// GetNodeProperties returns every property of a node, keyed by name.
func (tx *Tx) GetNodeProperties(nodeID uint64) (map[string]any, error) {
	var out C.lattice_value
	code := ErrorCode(C.lattice_node_get_properties(tx.ptr, C.lattice_node_id(nodeID), &out))
	if err := errorFromCode(code); err != nil {
		return nil, err
	}
	defer C.lattice_value_free(&out)
	return decodeProperties(&out)
}

// GetEdgeProperties returns every property of an edge, keyed by name.
func (tx *Tx) GetEdgeProperties(edgeID uint64) (map[string]any, error) {
	var out C.lattice_value
	code := ErrorCode(C.lattice_edge_get_properties(tx.ptr, C.lattice_edge_id(edgeID), &out))
	if err := errorFromCode(code); err != nil {
		return nil, err
	}
	defer C.lattice_value_free(&out)
	return decodeProperties(&out)
}

func decodeProperties(value *C.lattice_value) (map[string]any, error) {
	decoded, err := decodeValue(value)
	if err != nil {
		return nil, err
	}
	properties, ok := decoded.(map[string]any)
	if !ok {
		return nil, fmt.Errorf("lattice: properties decoded as %T, not a map", decoded)
	}
	return properties, nil
}

func (tx *Tx) RemoveEdgeProperty(edgeID uint64, key string) error {
	cKey := C.CString(key)
	defer C.free(unsafe.Pointer(cKey))

	return errorFromCode(ErrorCode(C.lattice_edge_remove_property(
		tx.ptr,
		C.lattice_edge_id(edgeID),
		cKey,
	)))
}

func (tx *Tx) FindEdgesByTypeProperty(
	edgeType, property string,
	value any,
	limit uint,
) ([]uint64, error) {
	cType := C.CString(edgeType)
	defer C.free(unsafe.Pointer(cType))
	cProperty := C.CString(property)
	defer C.free(unsafe.Pointer(cProperty))

	cValue, cleanup, err := encodeValue(value)
	if err != nil {
		return nil, err
	}
	defer cleanup()

	var idsPtr *C.lattice_edge_id
	var count C.size_t
	if err := errorFromCode(ErrorCode(C.lattice_edges_find_by_type_property(
		tx.ptr,
		cType,
		cProperty,
		cValue,
		C.size_t(limit),
		&idsPtr,
		&count,
	))); err != nil {
		return nil, err
	}
	if count == 0 || idsPtr == nil {
		return []uint64{}, nil
	}
	defer C.lattice_free_edge_ids(idsPtr, count)

	n := int(count)
	src := unsafe.Slice((*uint64)(unsafe.Pointer(idsPtr)), n)
	out := make([]uint64, n)
	copy(out, src)
	return out, nil
}

func (tx *Tx) GetOutgoingEdges(nodeID uint64) ([]EdgeRecord, error) {
	return tx.readEdgeResults(func(resultOut **C.lattice_edge_result) C.lattice_error {
		return C.lattice_edge_get_outgoing(tx.ptr, C.lattice_node_id(nodeID), resultOut)
	})
}

func (tx *Tx) GetIncomingEdges(nodeID uint64) ([]EdgeRecord, error) {
	return tx.readEdgeResults(func(resultOut **C.lattice_edge_result) C.lattice_error {
		return C.lattice_edge_get_incoming(tx.ptr, C.lattice_node_id(nodeID), resultOut)
	})
}

func (tx *Tx) GetOutgoingEdgesByType(nodeID uint64, edgeType string, limit uint) ([]EdgeRecord, error) {
	cType := C.CString(edgeType)
	defer C.free(unsafe.Pointer(cType))

	return tx.readEdgeResults(func(resultOut **C.lattice_edge_result) C.lattice_error {
		return C.lattice_edge_get_outgoing_by_type(
			tx.ptr,
			C.lattice_node_id(nodeID),
			cType,
			C.size_t(limit),
			resultOut,
		)
	})
}

func (tx *Tx) GetIncomingEdgesByType(nodeID uint64, edgeType string, limit uint) ([]EdgeRecord, error) {
	cType := C.CString(edgeType)
	defer C.free(unsafe.Pointer(cType))

	return tx.readEdgeResults(func(resultOut **C.lattice_edge_result) C.lattice_error {
		return C.lattice_edge_get_incoming_by_type(
			tx.ptr,
			C.lattice_node_id(nodeID),
			cType,
			C.size_t(limit),
			resultOut,
		)
	})
}

func (tx *Tx) Query(cypher string, params map[string]any) (QueryResult, error) {
	query, err := tx.prepareQuery(cypher)
	if err != nil {
		return QueryResult{}, err
	}
	defer query.free()

	for name, value := range params {
		if err := query.bind(name, value); err != nil {
			return QueryResult{}, err
		}
	}

	packed, err := query.executePacked(tx)
	if err != nil {
		return QueryResult{}, err
	}
	defer C.lattice_packed_result_free(packed)

	return decodePackedResult(packed)
}

func (db *DB) QueryPacked(cypher string, params map[string]any) (QueryResult, error) {
	if db == nil || db.ptr == nil {
		return QueryResult{}, &Error{Code: ErrorInvalidArg, Message: "database is not open"}
	}

	alloc := &cAlloc{}
	defer alloc.freeAll()

	cypherPtr, err := alloc.bytes([]byte(cypher))
	if err != nil {
		return QueryResult{}, err
	}

	var paramsPtr *C.lattice_query_param
	if len(params) > 0 {
		paramSize := uintptr(C.lattice_go_query_param_size())
		rawPtr, err := alloc.malloc(uintptr(len(params)) * paramSize)
		if err != nil {
			return QueryResult{}, err
		}
		C.memset(rawPtr, 0, C.size_t(uintptr(len(params))*paramSize))
		cParams := unsafe.Slice((*C.lattice_query_param)(rawPtr), len(params))
		i := 0
		for name, rawVal := range params {
			normalized, err := normalizeValue(rawVal)
			if err != nil {
				return QueryResult{}, err
			}
			cName, err := alloc.cString(name)
			if err != nil {
				return QueryResult{}, err
			}
			C.lattice_go_query_param_set_name(&cParams[i], cName)
			if err := fillValue(C.lattice_go_query_param_value(&cParams[i]), normalized, alloc); err != nil {
				return QueryResult{}, err
			}
			i++
		}
		paramsPtr = (*C.lattice_query_param)(rawPtr)
	}

	var packed *C.lattice_packed_result
	code := ErrorCode(C.lattice_database_query_packed(
		db.ptr,
		(*C.char)(cypherPtr),
		C.size_t(len(cypher)),
		paramsPtr,
		C.size_t(len(params)),
		&packed,
	))
	if packed != nil {
		defer C.lattice_packed_result_free(packed)
	}
	if code != ErrorOK {
		return QueryResult{}, capturePackedError(code, packed)
	}
	return decodePackedResult(packed)
}

func (db *DB) GetNodesByLabel(label string) ([]uint64, error) {
	var labelPtr *C.char
	if len(label) > 0 {
		labelPtr = (*C.char)(C.CBytes([]byte(label)))
		defer C.free(unsafe.Pointer(labelPtr))
	}

	var idsPtr *C.lattice_node_id
	var count C.size_t
	if err := errorFromCode(ErrorCode(C.lattice_get_nodes_by_label(
		db.ptr,
		labelPtr,
		C.size_t(len(label)),
		&idsPtr,
		&count,
	))); err != nil {
		return nil, err
	}
	if count == 0 || idsPtr == nil {
		return []uint64{}, nil
	}
	defer C.lattice_free_node_ids(idsPtr, count)

	n := int(count)
	src := unsafe.Slice((*uint64)(unsafe.Pointer(idsPtr)), n)
	out := make([]uint64, n)
	copy(out, src)
	return out, nil
}

func (db *DB) VectorSearch(vector []float32, k uint32, efSearch uint16) ([]VectorSearchResult, error) {
	var vectorPtr *C.float
	if len(vector) > 0 {
		vectorPtr = (*C.float)(unsafe.Pointer(&vector[0]))
	}

	var result *C.lattice_vector_result
	if err := errorFromCode(ErrorCode(C.lattice_vector_search(
		db.ptr,
		vectorPtr,
		C.uint32_t(len(vector)),
		C.uint32_t(k),
		C.uint16_t(efSearch),
		&result,
	))); err != nil {
		return nil, err
	}
	defer C.lattice_vector_result_free(result)

	count := int(C.lattice_vector_result_count(result))
	out := make([]VectorSearchResult, 0, count)
	for i := 0; i < count; i++ {
		var nodeID C.lattice_node_id
		var distance C.float
		if err := errorFromCode(ErrorCode(C.lattice_vector_result_get(
			result,
			C.uint32_t(i),
			&nodeID,
			&distance,
		))); err != nil {
			return nil, err
		}
		out = append(out, VectorSearchResult{
			NodeID:   uint64(nodeID),
			Distance: float32(distance),
		})
	}

	return out, nil
}

func (db *DB) VectorSearchIndex(label, property string, vector []float32, k uint32, efSearch uint16) ([]VectorSearchResult, error) {
	cLabel := C.CString(label)
	defer C.free(unsafe.Pointer(cLabel))
	cProperty := C.CString(property)
	defer C.free(unsafe.Pointer(cProperty))

	var vectorPtr *C.float
	if len(vector) > 0 {
		vectorPtr = (*C.float)(unsafe.Pointer(&vector[0]))
	}

	var result *C.lattice_vector_result
	if err := errorFromCode(ErrorCode(C.lattice_vector_search_index(
		db.ptr,
		cLabel,
		cProperty,
		vectorPtr,
		C.uint32_t(len(vector)),
		C.uint32_t(k),
		C.uint16_t(efSearch),
		&result,
	))); err != nil {
		return nil, err
	}
	defer C.lattice_vector_result_free(result)

	count := int(C.lattice_vector_result_count(result))
	out := make([]VectorSearchResult, 0, count)
	for i := 0; i < count; i++ {
		var nodeID C.lattice_node_id
		var distance C.float
		if err := errorFromCode(ErrorCode(C.lattice_vector_result_get(
			result,
			C.uint32_t(i),
			&nodeID,
			&distance,
		))); err != nil {
			return nil, err
		}
		out = append(out, VectorSearchResult{
			NodeID:   uint64(nodeID),
			Distance: float32(distance),
		})
	}
	return out, nil
}

func (tx *Tx) VectorSearchIndex(label, property string, vector []float32, k uint32, efSearch uint16) ([]VectorSearchResult, error) {
	cLabel := C.CString(label)
	defer C.free(unsafe.Pointer(cLabel))
	cProperty := C.CString(property)
	defer C.free(unsafe.Pointer(cProperty))

	var vectorPtr *C.float
	if len(vector) > 0 {
		vectorPtr = (*C.float)(unsafe.Pointer(&vector[0]))
	}

	var result *C.lattice_vector_result
	if err := errorFromCode(ErrorCode(C.lattice_vector_search_index_txn(
		tx.ptr,
		cLabel,
		cProperty,
		vectorPtr,
		C.uint32_t(len(vector)),
		C.uint32_t(k),
		C.uint16_t(efSearch),
		&result,
	))); err != nil {
		return nil, err
	}
	defer C.lattice_vector_result_free(result)

	count := int(C.lattice_vector_result_count(result))
	out := make([]VectorSearchResult, 0, count)
	for i := 0; i < count; i++ {
		var nodeID C.lattice_node_id
		var distance C.float
		if err := errorFromCode(ErrorCode(C.lattice_vector_result_get(
			result,
			C.uint32_t(i),
			&nodeID,
			&distance,
		))); err != nil {
			return nil, err
		}
		out = append(out, VectorSearchResult{
			NodeID:   uint64(nodeID),
			Distance: float32(distance),
		})
	}
	return out, nil
}

func decodeVectorResultHandle(result *C.lattice_vector_result) ([]VectorSearchResult, error) {
	count := int(C.lattice_vector_result_count(result))
	out := make([]VectorSearchResult, 0, count)
	for i := 0; i < count; i++ {
		var nodeID C.lattice_node_id
		var distance C.float
		if err := errorFromCode(ErrorCode(C.lattice_vector_result_get(
			result,
			C.uint32_t(i),
			&nodeID,
			&distance,
		))); err != nil {
			return nil, err
		}
		out = append(out, VectorSearchResult{
			NodeID:   uint64(nodeID),
			Distance: float32(distance),
		})
	}
	return out, nil
}

func (db *DB) VectorSearchFiltered(
	label, vectorProperty string,
	vector []float32,
	k uint32,
	efSearch uint16,
	filterProperty string,
	filterValue any,
) ([]VectorSearchResult, error) {
	if db == nil || db.ptr == nil {
		return nil, &Error{Code: ErrorInvalidArg, Message: "database is not open"}
	}
	alloc := &cAlloc{}
	defer alloc.freeAll()

	var cLabel *C.char
	if label != "" {
		var err error
		cLabel, err = alloc.cString(label)
		if err != nil {
			return nil, err
		}
	}
	var cVecProp *C.char
	if vectorProperty != "" {
		var err error
		cVecProp, err = alloc.cString(vectorProperty)
		if err != nil {
			return nil, err
		}
	}
	cFilterProp, err := alloc.cString(filterProperty)
	if err != nil {
		return nil, err
	}

	normVal, err := normalizeValue(filterValue)
	if err != nil {
		return nil, err
	}
	cValPtr, err := alloc.malloc(C.sizeof_struct_lattice_value)
	if err != nil {
		return nil, err
	}
	cVal := (*C.lattice_value)(cValPtr)
	if err := fillValue(cVal, normVal, alloc); err != nil {
		return nil, err
	}

	var vectorPtr *C.float
	if len(vector) > 0 {
		rawVec, allocErr := alloc.malloc(uintptr(len(vector)) * unsafe.Sizeof(float32(0)))
		if allocErr != nil {
			return nil, allocErr
		}
		copy(unsafe.Slice((*float32)(rawVec), len(vector)), vector)
		vectorPtr = (*C.float)(rawVec)
	}

	var result *C.lattice_vector_result
	if err := errorFromCode(ErrorCode(C.lattice_vector_search_filtered(
		db.ptr,
		cLabel,
		cVecProp,
		vectorPtr,
		C.uint32_t(len(vector)),
		C.uint32_t(k),
		C.uint16_t(efSearch),
		cFilterProp,
		cVal,
		&result,
	))); err != nil {
		return nil, err
	}
	defer C.lattice_vector_result_free(result)
	return decodeVectorResultHandle(result)
}

func (tx *Tx) VectorSearchFiltered(
	label, vectorProperty string,
	vector []float32,
	k uint32,
	efSearch uint16,
	filterProperty string,
	filterValue any,
) ([]VectorSearchResult, error) {
	if tx == nil || tx.ptr == nil {
		return nil, &Error{Code: ErrorInvalidArg, Message: "transaction is closed"}
	}
	alloc := &cAlloc{}
	defer alloc.freeAll()

	var cLabel *C.char
	if label != "" {
		var err error
		cLabel, err = alloc.cString(label)
		if err != nil {
			return nil, err
		}
	}
	var cVecProp *C.char
	if vectorProperty != "" {
		var err error
		cVecProp, err = alloc.cString(vectorProperty)
		if err != nil {
			return nil, err
		}
	}
	cFilterProp, err := alloc.cString(filterProperty)
	if err != nil {
		return nil, err
	}

	normVal, err := normalizeValue(filterValue)
	if err != nil {
		return nil, err
	}
	cValPtr, err := alloc.malloc(C.sizeof_struct_lattice_value)
	if err != nil {
		return nil, err
	}
	cVal := (*C.lattice_value)(cValPtr)
	if err := fillValue(cVal, normVal, alloc); err != nil {
		return nil, err
	}

	var vectorPtr *C.float
	if len(vector) > 0 {
		rawVec, allocErr := alloc.malloc(uintptr(len(vector)) * unsafe.Sizeof(float32(0)))
		if allocErr != nil {
			return nil, allocErr
		}
		copy(unsafe.Slice((*float32)(rawVec), len(vector)), vector)
		vectorPtr = (*C.float)(rawVec)
	}

	var result *C.lattice_vector_result
	if err := errorFromCode(ErrorCode(C.lattice_vector_search_filtered_txn(
		tx.ptr,
		cLabel,
		cVecProp,
		vectorPtr,
		C.uint32_t(len(vector)),
		C.uint32_t(k),
		C.uint16_t(efSearch),
		cFilterProp,
		cVal,
		&result,
	))); err != nil {
		return nil, err
	}
	defer C.lattice_vector_result_free(result)
	return decodeVectorResultHandle(result)
}

func (db *DB) FTSSearch(label, property, query string, limit uint32) ([]FTSSearchResult, error) {
	return db.ftsSearch(label, property, query, limit, 0, 0, false)
}

func (db *DB) FTSSearchFuzzy(label, property, query string, limit, maxDistance, minTermLength uint32) ([]FTSSearchResult, error) {
	return db.ftsSearch(label, property, query, limit, maxDistance, minTermLength, true)
}

func (db *DB) ReadStream(stream string, afterSequence uint64, limit uint, timeoutMs uint32) ([]StreamRecord, error) {
	var streamPtr unsafe.Pointer
	if len(stream) > 0 {
		streamPtr = C.CBytes([]byte(stream))
		defer C.free(streamPtr)
	}

	var batch *C.lattice_stream_batch
	if err := errorFromCode(ErrorCode(C.lattice_stream_read(
		db.ptr,
		(*C.char)(streamPtr),
		C.size_t(len(stream)),
		C.uint64_t(afterSequence),
		C.size_t(limit),
		C.uint32_t(timeoutMs),
		&batch,
	))); err != nil {
		return nil, err
	}
	if batch == nil {
		return []StreamRecord{}, nil
	}
	defer C.lattice_stream_batch_free(batch)

	count := int(C.lattice_stream_batch_count(batch))
	records := make([]StreamRecord, 0, count)
	for i := 0; i < count; i++ {
		var sequence C.uint64_t
		var kind *C.char
		var kindLen C.size_t
		var payload *C.lattice_value
		if err := errorFromCode(ErrorCode(C.lattice_stream_batch_get(
			batch,
			C.size_t(i),
			&sequence,
			&kind,
			&kindLen,
			(**C.lattice_value)(unsafe.Pointer(&payload)),
		))); err != nil {
			return nil, err
		}

		decoded, err := decodeValue(payload)
		if err != nil {
			return nil, err
		}
		records = append(records, StreamRecord{
			Sequence: uint64(sequence),
			Kind:     cStringN(kind, int(kindLen)),
			Payload:  decoded,
		})
	}

	return records, nil
}

// ChangefeedStatus returns the changefeed's retention mode and value, the
// oldest event held (0 when none is) and the last sequence handed out.
func (db *DB) ChangefeedStatus() (uint8, uint64, uint64, uint64, error) {
	var mode C.uint8_t
	var value, oldest, last C.uint64_t
	if err := errorFromCode(ErrorCode(C.lattice_changefeed_status(db.ptr, &mode, &value, &oldest, &last))); err != nil {
		return 0, 0, 0, 0, err
	}
	return uint8(mode), uint64(value), uint64(oldest), uint64(last), nil
}

// ChangefeedTrim applies the retention policy in full and returns the number
// of events dropped.
func (db *DB) ChangefeedTrim() (uint64, error) {
	var removed C.uint64_t
	if err := errorFromCode(ErrorCode(C.lattice_changefeed_trim(db.ptr, &removed))); err != nil {
		return 0, err
	}
	return uint64(removed), nil
}

func (db *DB) GetStreamOffset(stream, consumer string) (uint64, bool, error) {
	var streamPtr unsafe.Pointer
	if len(stream) > 0 {
		streamPtr = C.CBytes([]byte(stream))
		defer C.free(streamPtr)
	}

	var consumerPtr unsafe.Pointer
	if len(consumer) > 0 {
		consumerPtr = C.CBytes([]byte(consumer))
		defer C.free(consumerPtr)
	}

	var exists C.bool
	var sequence C.uint64_t
	if err := errorFromCode(ErrorCode(C.lattice_stream_get_offset(
		db.ptr,
		(*C.char)(streamPtr),
		C.size_t(len(stream)),
		(*C.char)(consumerPtr),
		C.size_t(len(consumer)),
		&exists,
		&sequence,
	))); err != nil {
		return 0, false, err
	}

	return uint64(sequence), bool(exists), nil
}

func (db *DB) ftsSearch(label, property, query string, limit, maxDistance, minTermLength uint32, fuzzy bool) ([]FTSSearchResult, error) {
	var queryPtr unsafe.Pointer
	if len(query) > 0 {
		queryPtr = C.CBytes([]byte(query))
		defer C.free(queryPtr)
	}

	cLabel := C.CString(label)
	defer C.free(unsafe.Pointer(cLabel))
	cProperty := C.CString(property)
	defer C.free(unsafe.Pointer(cProperty))

	var result *C.lattice_fts_result
	var rc C.lattice_error
	if fuzzy {
		rc = C.lattice_fts_search_fuzzy(
			db.ptr,
			cLabel,
			cProperty,
			(*C.char)(queryPtr),
			C.size_t(len(query)),
			C.uint32_t(limit),
			C.uint32_t(maxDistance),
			C.uint32_t(minTermLength),
			&result,
		)
	} else {
		rc = C.lattice_fts_search(
			db.ptr,
			cLabel,
			cProperty,
			(*C.char)(queryPtr),
			C.size_t(len(query)),
			C.uint32_t(limit),
			&result,
		)
	}

	if err := errorFromCode(ErrorCode(rc)); err != nil {
		return nil, err
	}
	defer C.lattice_fts_result_free(result)

	count := int(C.lattice_fts_result_count(result))
	out := make([]FTSSearchResult, 0, count)
	for i := 0; i < count; i++ {
		var nodeID C.lattice_node_id
		var score C.float
		if err := errorFromCode(ErrorCode(C.lattice_fts_result_get(
			result,
			C.uint32_t(i),
			&nodeID,
			&score,
		))); err != nil {
			return nil, err
		}
		out = append(out, FTSSearchResult{
			NodeID: uint64(nodeID),
			Score:  float32(score),
		})
	}

	return out, nil
}

func decodeFTSResultHandle(result *C.lattice_fts_result) ([]FTSSearchResult, error) {
	count := int(C.lattice_fts_result_count(result))
	out := make([]FTSSearchResult, 0, count)
	for i := 0; i < count; i++ {
		var nodeID C.lattice_node_id
		var score C.float
		if err := errorFromCode(ErrorCode(C.lattice_fts_result_get(
			result,
			C.uint32_t(i),
			&nodeID,
			&score,
		))); err != nil {
			return nil, err
		}
		out = append(out, FTSSearchResult{
			NodeID: uint64(nodeID),
			Score:  float32(score),
		})
	}
	return out, nil
}

func (db *DB) FTSSearchFiltered(
	label, property, query string,
	limit uint32,
	filterProperty string,
	filterValue any,
) ([]FTSSearchResult, error) {
	if db == nil || db.ptr == nil {
		return nil, &Error{Code: ErrorInvalidArg, Message: "database is not open"}
	}
	alloc := &cAlloc{}
	defer alloc.freeAll()

	cLabel, err := alloc.cString(label)
	if err != nil {
		return nil, err
	}
	cProp, err := alloc.cString(property)
	if err != nil {
		return nil, err
	}
	cQuery, err := alloc.cString(query)
	if err != nil {
		return nil, err
	}
	cFilterProp, err := alloc.cString(filterProperty)
	if err != nil {
		return nil, err
	}

	normVal, err := normalizeValue(filterValue)
	if err != nil {
		return nil, err
	}
	cValPtr, err := alloc.malloc(C.sizeof_struct_lattice_value)
	if err != nil {
		return nil, err
	}
	cVal := (*C.lattice_value)(cValPtr)
	if err := fillValue(cVal, normVal, alloc); err != nil {
		return nil, err
	}

	var result *C.lattice_fts_result
	if err := errorFromCode(ErrorCode(C.lattice_fts_search_filtered(
		db.ptr,
		cLabel,
		cProp,
		cQuery,
		C.uint32_t(limit),
		cFilterProp,
		cVal,
		&result,
	))); err != nil {
		return nil, err
	}
	defer C.lattice_fts_result_free(result)
	return decodeFTSResultHandle(result)
}

func (tx *Tx) FTSSearchFiltered(
	label, property, query string,
	limit uint32,
	filterProperty string,
	filterValue any,
) ([]FTSSearchResult, error) {
	if tx == nil || tx.ptr == nil {
		return nil, &Error{Code: ErrorInvalidArg, Message: "transaction is closed"}
	}
	alloc := &cAlloc{}
	defer alloc.freeAll()

	cLabel, err := alloc.cString(label)
	if err != nil {
		return nil, err
	}
	cProp, err := alloc.cString(property)
	if err != nil {
		return nil, err
	}
	cQuery, err := alloc.cString(query)
	if err != nil {
		return nil, err
	}
	cFilterProp, err := alloc.cString(filterProperty)
	if err != nil {
		return nil, err
	}

	normVal, err := normalizeValue(filterValue)
	if err != nil {
		return nil, err
	}
	cValPtr, err := alloc.malloc(C.sizeof_struct_lattice_value)
	if err != nil {
		return nil, err
	}
	cVal := (*C.lattice_value)(cValPtr)
	if err := fillValue(cVal, normVal, alloc); err != nil {
		return nil, err
	}

	var result *C.lattice_fts_result
	if err := errorFromCode(ErrorCode(C.lattice_fts_search_filtered_txn(
		tx.ptr,
		cLabel,
		cProp,
		cQuery,
		C.uint32_t(limit),
		cFilterProp,
		cVal,
		&result,
	))); err != nil {
		return nil, err
	}
	defer C.lattice_fts_result_free(result)
	return decodeFTSResultHandle(result)
}

func HashEmbed(text string, dimensions uint16) ([]float32, error) {
	if dimensions == 0 {
		dimensions = 128
	}

	var textPtr unsafe.Pointer
	if len(text) > 0 {
		textPtr = C.CBytes([]byte(text))
		defer C.free(textPtr)
	}

	var vectorOut *C.float
	var dimsOut C.uint32_t
	if err := errorFromCode(ErrorCode(C.lattice_hash_embed(
		(*C.char)(textPtr),
		C.size_t(len(text)),
		C.uint16_t(dimensions),
		&vectorOut,
		&dimsOut,
	))); err != nil {
		return nil, err
	}
	defer C.lattice_hash_embed_free(vectorOut, dimsOut)

	out := make([]float32, int(dimsOut))
	if len(out) > 0 {
		copy(out, unsafe.Slice((*float32)(unsafe.Pointer(vectorOut)), len(out)))
	}
	return out, nil
}

type NativeEmbedModelInfo struct {
	Dimensions uint32
	Backend    string
	Path       string
}

func LocalEmbed(text string, model string) ([]float32, error) {
	var textPtr unsafe.Pointer
	if len(text) > 0 {
		textPtr = C.CBytes([]byte(text))
		defer C.free(textPtr)
	}
	var modelPtr *C.char
	if model != "" {
		modelPtr = C.CString(model)
		defer C.free(unsafe.Pointer(modelPtr))
	}

	var vectorOut *C.float
	var dimsOut C.uint32_t
	if err := errorFromCode(ErrorCode(C.lattice_local_embed(
		(*C.char)(textPtr),
		C.size_t(len(text)),
		modelPtr,
		&vectorOut,
		&dimsOut,
	))); err != nil {
		return nil, err
	}
	defer C.lattice_hash_embed_free(vectorOut, dimsOut)

	out := make([]float32, int(dimsOut))
	if len(out) > 0 {
		copy(out, unsafe.Slice((*float32)(unsafe.Pointer(vectorOut)), len(out)))
	}
	return out, nil
}

func LocalEmbedBatch(texts []string, model string) ([][]float32, error) {
	if len(texts) == 0 {
		return [][]float32{}, nil
	}
	alloc := &cAlloc{}
	defer alloc.freeAll()

	count := len(texts)
	ptrArray := C.malloc(C.size_t(count) * C.size_t(unsafe.Sizeof((*C.char)(nil))))
	if ptrArray == nil {
		return nil, &Error{Code: ErrorOutOfMemory, Message: errorMessage(ErrorOutOfMemory)}
	}
	alloc.ptrs = append(alloc.ptrs, ptrArray)
	lenArray := C.malloc(C.size_t(count) * C.size_t(unsafe.Sizeof(C.size_t(0))))
	if lenArray == nil {
		return nil, &Error{Code: ErrorOutOfMemory, Message: errorMessage(ErrorOutOfMemory)}
	}
	alloc.ptrs = append(alloc.ptrs, lenArray)

	cPtrs := unsafe.Slice((**C.char)(ptrArray), count)
	cLens := unsafe.Slice((*C.size_t)(lenArray), count)
	for i, s := range texts {
		cLens[i] = C.size_t(len(s))
		if len(s) > 0 {
			raw := C.CBytes([]byte(s))
			alloc.ptrs = append(alloc.ptrs, raw)
			cPtrs[i] = (*C.char)(raw)
		} else {
			cPtrs[i] = nil
		}
	}

	var modelPtr *C.char
	if model != "" {
		mp, err := alloc.cString(model)
		if err != nil {
			return nil, err
		}
		modelPtr = mp
	}

	var vectorsOut *C.float
	var dimsOut C.uint32_t
	if err := errorFromCode(ErrorCode(C.lattice_local_embed_batch(
		(**C.char)(ptrArray),
		(*C.size_t)(lenArray),
		C.size_t(count),
		modelPtr,
		&vectorsOut,
		&dimsOut,
	))); err != nil {
		return nil, err
	}
	dims := int(dimsOut)
	total := count * dims
	defer C.lattice_hash_embed_free(vectorsOut, C.uint32_t(total))

	flat := unsafe.Slice((*float32)(unsafe.Pointer(vectorsOut)), total)
	out := make([][]float32, count)
	for i := 0; i < count; i++ {
		row := make([]float32, dims)
		copy(row, flat[i*dims:(i+1)*dims])
		out[i] = row
	}
	return out, nil
}

func LocalEmbedInfo(model string, pullIfMissing bool) (NativeEmbedModelInfo, error) {
	var modelPtr *C.char
	if model != "" {
		modelPtr = C.CString(model)
		defer C.free(unsafe.Pointer(modelPtr))
	}
	var dimsOut C.uint32_t
	var backendPtr *C.char
	var pathPtr *C.char
	if err := errorFromCode(ErrorCode(C.lattice_local_embed_info(
		modelPtr,
		C.bool(pullIfMissing),
		&dimsOut,
		&backendPtr,
		&pathPtr,
	))); err != nil {
		return NativeEmbedModelInfo{}, err
	}
	if backendPtr != nil {
		defer C.lattice_free_string(backendPtr)
	}
	if pathPtr != nil {
		defer C.lattice_free_string(pathPtr)
	}

	info := NativeEmbedModelInfo{Dimensions: uint32(dimsOut)}
	if backendPtr != nil {
		info.Backend = C.GoString(backendPtr)
	}
	if pathPtr != nil {
		info.Path = C.GoString(pathPtr)
	}
	return info, nil
}

func LocalRerank(query string, docs []string, model string) ([]float32, error) {
	if len(docs) == 0 {
		return []float32{}, nil
	}
	alloc := &cAlloc{}
	defer alloc.freeAll()

	var queryPtr unsafe.Pointer
	if len(query) > 0 {
		queryPtr = C.CBytes([]byte(query))
		alloc.ptrs = append(alloc.ptrs, queryPtr)
	}

	count := len(docs)
	ptrArray := C.malloc(C.size_t(count) * C.size_t(unsafe.Sizeof((*C.char)(nil))))
	if ptrArray == nil {
		return nil, &Error{Code: ErrorOutOfMemory, Message: errorMessage(ErrorOutOfMemory)}
	}
	alloc.ptrs = append(alloc.ptrs, ptrArray)
	lenArray := C.malloc(C.size_t(count) * C.size_t(unsafe.Sizeof(C.size_t(0))))
	if lenArray == nil {
		return nil, &Error{Code: ErrorOutOfMemory, Message: errorMessage(ErrorOutOfMemory)}
	}
	alloc.ptrs = append(alloc.ptrs, lenArray)

	cPtrs := unsafe.Slice((**C.char)(ptrArray), count)
	cLens := unsafe.Slice((*C.size_t)(lenArray), count)
	for i, d := range docs {
		cLens[i] = C.size_t(len(d))
		if len(d) > 0 {
			raw := C.CBytes([]byte(d))
			alloc.ptrs = append(alloc.ptrs, raw)
			cPtrs[i] = (*C.char)(raw)
		} else {
			cPtrs[i] = nil
		}
	}

	var modelPtr *C.char
	if model != "" {
		mp, err := alloc.cString(model)
		if err != nil {
			return nil, err
		}
		modelPtr = mp
	}

	scores := make([]float32, count)
	if err := errorFromCode(ErrorCode(C.lattice_local_rerank(
		(*C.char)(queryPtr),
		C.size_t(len(query)),
		(**C.char)(ptrArray),
		(*C.size_t)(lenArray),
		C.size_t(count),
		modelPtr,
		(*C.float)(unsafe.Pointer(&scores[0])),
	))); err != nil {
		return nil, err
	}
	return scores, nil
}

func NewEmbeddingClient(config EmbeddingConfig) (*EmbeddingClient, error) {
	if config.Model == "" {
		config.Model = "nomic-embed-text"
	}

	alloc := &cAlloc{}
	endpointPtr, err := alloc.cString(config.Endpoint)
	if err != nil {
		return nil, err
	}
	modelPtr, err := alloc.cString(config.Model)
	if err != nil {
		alloc.freeAll()
		return nil, err
	}

	var apiKeyPtr *C.char
	if config.APIKey != "" {
		apiKeyPtr, err = alloc.cString(config.APIKey)
		if err != nil {
			alloc.freeAll()
			return nil, err
		}
	}

	cConfig := C.lattice_embedding_config{
		endpoint:   endpointPtr,
		model:      modelPtr,
		api_format: C.lattice_embedding_api_format(config.APIFormat),
		api_key:    apiKeyPtr,
		timeout_ms: C.uint32_t(config.TimeoutMS),
	}

	var client *C.lattice_embedding_client
	if err := errorFromCode(ErrorCode(C.lattice_embedding_client_create(&cConfig, &client))); err != nil {
		alloc.freeAll()
		return nil, err
	}

	return &EmbeddingClient{
		ptr:   client,
		alloc: alloc,
	}, nil
}

func (client *EmbeddingClient) Embed(text string) ([]float32, error) {
	if client == nil || client.ptr == nil {
		return nil, &Error{Code: ErrorInvalidArg, Message: "embedding client is closed"}
	}

	var textPtr unsafe.Pointer
	if len(text) > 0 {
		textPtr = C.CBytes([]byte(text))
		defer C.free(textPtr)
	}

	var vectorOut *C.float
	var dimsOut C.uint32_t
	if err := errorFromCode(ErrorCode(C.lattice_embedding_client_embed(
		client.ptr,
		(*C.char)(textPtr),
		C.size_t(len(text)),
		&vectorOut,
		&dimsOut,
	))); err != nil {
		return nil, err
	}
	defer C.lattice_hash_embed_free(vectorOut, dimsOut)

	out := make([]float32, int(dimsOut))
	if len(out) > 0 {
		copy(out, unsafe.Slice((*float32)(unsafe.Pointer(vectorOut)), len(out)))
	}
	return out, nil
}

func (client *EmbeddingClient) Close() error {
	if client == nil || client.ptr == nil {
		return nil
	}
	C.lattice_embedding_client_free(client.ptr)
	client.ptr = nil
	if client.alloc != nil {
		client.alloc.freeAll()
		client.alloc = nil
	}
	return nil
}

func (tx *Tx) readEdgeResults(fetch func(resultOut **C.lattice_edge_result) C.lattice_error) ([]EdgeRecord, error) {
	var result *C.lattice_edge_result
	if err := errorFromCode(ErrorCode(fetch(&result))); err != nil {
		return nil, err
	}
	defer C.lattice_edge_result_free(result)

	count := int(C.lattice_edge_result_count(result))
	edges := make([]EdgeRecord, 0, count)
	for i := 0; i < count; i++ {
		var edgeID C.lattice_edge_id
		if err := errorFromCode(ErrorCode(C.lattice_edge_result_get_id(result, C.uint32_t(i), &edgeID))); err != nil {
			return nil, err
		}

		var source C.lattice_node_id
		var target C.lattice_node_id
		var edgeType *C.char
		var edgeTypeLen C.uint32_t
		if err := errorFromCode(ErrorCode(C.lattice_edge_result_get(
			result,
			C.uint32_t(i),
			&source,
			&target,
			&edgeType,
			&edgeTypeLen,
		))); err != nil {
			return nil, err
		}

		edges = append(edges, EdgeRecord{
			ID:       uint64(edgeID),
			SourceID: uint64(source),
			TargetID: uint64(target),
			Type:     cStringN(edgeType, int(edgeTypeLen)),
		})
	}

	return edges, nil
}

func (tx *Tx) prepareQuery(cypher string) (*queryHandle, error) {
	cCypher := C.CString(cypher)
	defer C.free(unsafe.Pointer(cCypher))

	var query *C.lattice_query
	if err := errorFromCode(ErrorCode(C.lattice_query_prepare(tx.db.ptr, cCypher, &query))); err != nil {
		return nil, err
	}

	return &queryHandle{ptr: query}, nil
}

// QueryWrites reports whether running cypher could change the database.
//
// Callers use this to choose a transaction mode. A query that cannot be
// prepared is reported as read-only; execution will surface the real error, and
// a read transaction is the weaker thing to have opened in the meantime.
func (db *DB) QueryWrites(cypher string) bool {
	cCypher := C.CString(cypher)
	defer C.free(unsafe.Pointer(cCypher))

	var query *C.lattice_query
	if ErrorCode(C.lattice_query_prepare(db.ptr, cCypher, &query)) != ErrorOK {
		return false
	}
	defer C.lattice_query_free(query)

	return bool(C.lattice_query_writes(query))
}

func (q *queryHandle) bind(name string, value any) error {
	cName := C.CString(name)
	defer C.free(unsafe.Pointer(cName))

	cValue, cleanup, err := encodeValue(value)
	if err != nil {
		return err
	}
	defer cleanup()

	return errorFromCode(ErrorCode(C.lattice_query_bind(q.ptr, cName, cValue)))
}

func (q *queryHandle) executePacked(tx *Tx) (*C.lattice_packed_result, error) {
	var packed *C.lattice_packed_result
	code := ErrorCode(C.lattice_query_execute_packed(q.ptr, tx.ptr, &packed))
	if code != ErrorOK {
		if packed != nil {
			C.lattice_packed_result_free(packed)
		}
		return nil, q.captureError(code)
	}
	return packed, nil
}

func capturePackedError(code ErrorCode, packed *C.lattice_packed_result) error {
	if packed != nil {
		stage := QueryErrorStage(C.lattice_packed_result_error_stage(packed))
		msgPtr := C.lattice_packed_result_error_message(packed)
		diagPtr := C.lattice_packed_result_error_code(packed)
		if stage != QueryErrorStageNone || msgPtr != nil || diagPtr != nil {
			message := ""
			if msgPtr != nil {
				message = C.GoString(msgPtr)
			}
			if message == "" {
				message = errorMessage(code)
			}
			diagnosticCode := ""
			if diagPtr != nil {
				diagnosticCode = C.GoString(diagPtr)
			}
			var line, column, length C.uint32_t
			hasLocation := bool(C.lattice_packed_result_error_has_location(
				packed,
				&line,
				&column,
				&length,
			))
			return &QueryExecutionError{
				Code:           code,
				Stage:          stage,
				Message:        message,
				DiagnosticCode: diagnosticCode,
				HasLocation:    hasLocation,
				Line:           uint32(line),
				Column:         uint32(column),
				Length:         uint32(length),
			}
		}
	}
	return errorFromCode(code)
}

func decodePackedResult(packed *C.lattice_packed_result) (QueryResult, error) {
	if packed == nil {
		return QueryResult{}, &Error{Code: ErrorCorruption, Message: "null packed query result"}
	}
	var dataPtr *C.uint8_t
	var dataLen C.size_t
	if err := errorFromCode(ErrorCode(C.lattice_packed_result_data(packed, &dataPtr, &dataLen))); err != nil {
		return QueryResult{}, err
	}
	if dataPtr == nil || dataLen == 0 {
		return QueryResult{}, &Error{Code: ErrorCorruption, Message: "empty packed query result"}
	}
	buf := unsafe.Slice((*byte)(unsafe.Pointer(dataPtr)), int(dataLen))
	return decodePackedResultBytes(buf)
}

func decodePackedResultBytes(buf []byte) (QueryResult, error) {
	if len(buf) < 16 {
		return QueryResult{}, &Error{Code: ErrorCorruption, Message: "truncated packed query result"}
	}
	magic := binary.LittleEndian.Uint32(buf[0:4])
	version := binary.LittleEndian.Uint32(buf[4:8])
	if magic != 0x4C505231 || version != 1 {
		return QueryResult{}, &Error{Code: ErrorCorruption, Message: "invalid packed query result header"}
	}
	colCount := int(binary.LittleEndian.Uint32(buf[8:12]))
	rowCount := int(binary.LittleEndian.Uint32(buf[12:16]))
	off := 16

	columns := make([]string, 0, colCount)
	for c := 0; c < colCount; c++ {
		if off+4 > len(buf) {
			return QueryResult{}, &Error{Code: ErrorCorruption, Message: "truncated packed column header"}
		}
		nameLen := int(binary.LittleEndian.Uint32(buf[off : off+4]))
		off += 4
		if nameLen < 0 || off+nameLen > len(buf) {
			return QueryResult{}, &Error{Code: ErrorCorruption, Message: "truncated packed column name"}
		}
		columns = append(columns, string(buf[off:off+nameLen]))
		off += nameLen
	}

	var readCell func() (any, error)
	readCell = func() (any, error) {
		if off >= len(buf) {
			return nil, &Error{Code: ErrorCorruption, Message: "truncated packed cell tag"}
		}
		tag := buf[off]
		off++
		switch tag {
		case 0: // LATTICE_VALUE_NULL
			return nil, nil
		case 1: // LATTICE_VALUE_BOOL
			if off >= len(buf) {
				return nil, &Error{Code: ErrorCorruption, Message: "truncated packed bool"}
			}
			v := buf[off] != 0
			off++
			return v, nil
		case 2: // LATTICE_VALUE_INT
			if off+8 > len(buf) {
				return nil, &Error{Code: ErrorCorruption, Message: "truncated packed int"}
			}
			v := int64(binary.LittleEndian.Uint64(buf[off : off+8]))
			off += 8
			return v, nil
		case 3: // LATTICE_VALUE_FLOAT
			if off+8 > len(buf) {
				return nil, &Error{Code: ErrorCorruption, Message: "truncated packed float"}
			}
			v := math.Float64frombits(binary.LittleEndian.Uint64(buf[off : off+8]))
			off += 8
			return v, nil
		case 4: // LATTICE_VALUE_STRING
			if off+4 > len(buf) {
				return nil, &Error{Code: ErrorCorruption, Message: "truncated packed string length"}
			}
			n := int(binary.LittleEndian.Uint32(buf[off : off+4]))
			off += 4
			if n < 0 || off+n > len(buf) {
				return nil, &Error{Code: ErrorCorruption, Message: "truncated packed string"}
			}
			s := string(buf[off : off+n])
			off += n
			return s, nil
		case 5: // LATTICE_VALUE_BYTES
			if off+4 > len(buf) {
				return nil, &Error{Code: ErrorCorruption, Message: "truncated packed bytes length"}
			}
			n := int(binary.LittleEndian.Uint32(buf[off : off+4]))
			off += 4
			if n < 0 || off+n > len(buf) {
				return nil, &Error{Code: ErrorCorruption, Message: "truncated packed bytes"}
			}
			if n == 0 {
				return []byte{}, nil
			}
			out := make([]byte, n)
			copy(out, buf[off:off+n])
			off += n
			return out, nil
		case 6: // LATTICE_VALUE_VECTOR
			if off+4 > len(buf) {
				return nil, &Error{Code: ErrorCorruption, Message: "truncated packed vector length"}
			}
			dims := int(binary.LittleEndian.Uint32(buf[off : off+4]))
			off += 4
			if dims < 0 || dims > (len(buf)-off)/4 {
				return nil, &Error{Code: ErrorCorruption, Message: "truncated packed vector"}
			}
			if dims == 0 {
				return []float32{}, nil
			}
			out := make([]float32, dims)
			for i := 0; i < dims; i++ {
				out[i] = math.Float32frombits(binary.LittleEndian.Uint32(buf[off+i*4 : off+i*4+4]))
			}
			off += dims * 4
			return out, nil
		case 7: // LATTICE_VALUE_LIST
			if off+4 > len(buf) {
				return nil, &Error{Code: ErrorCorruption, Message: "truncated packed list length"}
			}
			count := int(binary.LittleEndian.Uint32(buf[off : off+4]))
			off += 4
			if count < 0 || count > len(buf)-off {
				return nil, &Error{Code: ErrorCorruption, Message: "truncated packed list"}
			}
			out := make([]any, count)
			for i := 0; i < count; i++ {
				item, err := readCell()
				if err != nil {
					return nil, err
				}
				out[i] = item
			}
			return out, nil
		case 8: // LATTICE_VALUE_MAP
			if off+4 > len(buf) {
				return nil, &Error{Code: ErrorCorruption, Message: "truncated packed map length"}
			}
			count := int(binary.LittleEndian.Uint32(buf[off : off+4]))
			off += 4
			if count < 0 || count > (len(buf)-off)/5 {
				return nil, &Error{Code: ErrorCorruption, Message: "truncated packed map"}
			}
			out := make(map[string]any, count)
			for i := 0; i < count; i++ {
				if off+4 > len(buf) {
					return nil, &Error{Code: ErrorCorruption, Message: "truncated packed map key length"}
				}
				keyLen := int(binary.LittleEndian.Uint32(buf[off : off+4]))
				off += 4
				if keyLen < 0 || off+keyLen > len(buf) {
					return nil, &Error{Code: ErrorCorruption, Message: "truncated packed map key"}
				}
				key := string(buf[off : off+keyLen])
				off += keyLen
				val, err := readCell()
				if err != nil {
					return nil, err
				}
				out[key] = val
			}
			return out, nil
		case 9: // LATTICE_VALUE_SPAN
			if off+16 > len(buf) {
				return nil, &Error{Code: ErrorCorruption, Message: "truncated packed span"}
			}
			bid := binary.LittleEndian.Uint64(buf[off : off+8])
			spOff := binary.LittleEndian.Uint32(buf[off+8 : off+12])
			spLen := binary.LittleEndian.Uint32(buf[off+12 : off+16])
			off += 16
			return Span{BlobID: bid, Offset: spOff, Length: spLen}, nil
		default:
			return nil, &Error{
				Code:    ErrorCorruption,
				Message: fmt.Sprintf("invalid packed result value tag %d", tag),
			}
		}
	}

	rows := make([]map[string]any, 0, rowCount)
	for r := 0; r < rowCount; r++ {
		row := make(map[string]any, colCount)
		for _, name := range columns {
			val, err := readCell()
			if err != nil {
				return QueryResult{}, err
			}
			row[name] = val
		}
		rows = append(rows, row)
	}

	return QueryResult{
		Columns: columns,
		Rows:    rows,
	}, nil
}

func (q *queryHandle) execute(tx *Tx) (*resultHandle, error) {
	var result *C.lattice_result
	code := ErrorCode(C.lattice_query_execute(q.ptr, tx.ptr, &result))
	if code != ErrorOK {
		return nil, q.captureError(code)
	}
	return &resultHandle{ptr: result}, nil
}

func (q *queryHandle) captureError(code ErrorCode) error {
	messagePtr := C.lattice_query_last_error_message(q.ptr)
	message := ""
	if messagePtr != nil {
		message = C.GoString(messagePtr)
	}
	if message == "" {
		message = errorMessage(code)
	}

	diagnosticCode := ""
	if codePtr := C.lattice_query_last_error_code(q.ptr); codePtr != nil {
		diagnosticCode = C.GoString(codePtr)
	}

	hasLocation := bool(C.lattice_query_last_error_has_location(q.ptr))

	return &QueryExecutionError{
		Code:           code,
		Stage:          QueryErrorStage(C.lattice_query_last_error_stage(q.ptr)),
		Message:        message,
		DiagnosticCode: diagnosticCode,
		HasLocation:    hasLocation,
		Line:           uint32(C.lattice_query_last_error_line(q.ptr)),
		Column:         uint32(C.lattice_query_last_error_column(q.ptr)),
		Length:         uint32(C.lattice_query_last_error_length(q.ptr)),
	}
}

func (q *queryHandle) free() {
	if q == nil || q.ptr == nil {
		return
	}
	C.lattice_query_free(q.ptr)
	q.ptr = nil
}

func (r *resultHandle) free() {
	if r == nil || r.ptr == nil {
		return
	}
	C.lattice_result_free(r.ptr)
	r.ptr = nil
}

func (r *resultHandle) materialize() (QueryResult, error) {
	columnCount := int(C.lattice_result_column_count(r.ptr))
	columns := make([]string, 0, columnCount)
	for i := 0; i < columnCount; i++ {
		columns = append(columns, C.GoString(C.lattice_result_column_name(r.ptr, C.uint32_t(i))))
	}

	rows := make([]map[string]any, 0)
	for bool(C.lattice_result_next(r.ptr)) {
		row := make(map[string]any, len(columns))
		for i, name := range columns {
			var out C.lattice_value
			if err := errorFromCode(ErrorCode(C.lattice_result_get(r.ptr, C.uint32_t(i), &out))); err != nil {
				return QueryResult{}, err
			}
			value, err := decodeValue(&out)
			if err != nil {
				return QueryResult{}, err
			}
			row[name] = value
		}
		rows = append(rows, row)
	}

	return QueryResult{
		Columns: columns,
		Rows:    rows,
	}, nil
}

func errorFromCode(code ErrorCode) error {
	if code == ErrorOK {
		return nil
	}
	return &Error{
		Code:    code,
		Message: errorMessage(code),
	}
}

func errorMessage(code ErrorCode) string {
	return C.GoString(C.lattice_error_message(C.lattice_error(code)))
}

func cStringN(ptr *C.char, length int) string {
	if ptr == nil || length <= 0 {
		return ""
	}
	return string(unsafe.Slice((*byte)(unsafe.Pointer(ptr)), length))
}

// copyCBytes copies length bytes of C memory into a new Go slice.
//
// C.GoBytes takes its length as a C int, so a buffer of 2 GiB or more wrapped:
// to a negative length, which panics, or past 4 GiB to a short one, which
// silently truncated a serialized database. The length here is a full size_t.
func copyCBytes(ptr unsafe.Pointer, length uint64) []byte {
	if ptr == nil || length == 0 {
		return []byte{}
	}
	out := make([]byte, length)
	copy(out, unsafe.Slice((*byte)(ptr), length))
	return out
}

type PPRNode struct {
	NodeID uint64
	Score  float64
	Hop    uint16
	IsSeed bool
}

type ContextOptions struct {
	Query              string
	QueryVector        []float32
	Seeds              []uint64
	FTSLabel           string
	FTSProperty        string
	VectorLabel        string
	VectorProperty     string
	UseHashEmbed       bool
	Damping            float64
	Epsilon            float64
	MaxHops            uint16
	MaxNodes           uint32
	MaxTokens          uint32
	PenalizeHubs       bool
	ActiveOnly         bool
	HasAsOfMS          bool
	AsOfMS             int64
	RecencyHalfLifeMS  uint64
	HasReferenceTimeMS bool
	ReferenceTimeMS    int64
	RecencyProperty    string
	ImportanceProperty string
	ImportanceWeight   float64
	UseLocalEmbed      bool
	EmbedModel         string
	UseLocalRerank     bool
	RerankModel        string
	RerankProperty     string
	HasWindowStart     bool
	WindowStartMS      int64
	HasWindowEnd       bool
	WindowEndMS        int64
	WindowStrict       bool
	FilterProperty     string
	FilterValue        any
}

type ContextNode struct {
	ID         uint64
	Score      float64
	Hop        uint16
	IsSeed     bool
	Labels     []string
	Properties map[string]any
}

type ContextEdge struct {
	ID         uint64
	SourceID   uint64
	TargetID   uint64
	Type       string
	Properties map[string]any
}

type ContextResult struct {
	Nodes           []ContextNode
	Edges           []ContextEdge
	Text            string
	EstimatedTokens uint32
	Truncated       bool
}

func decodePPRResult(res *C.lattice_ppr_result) ([]PPRNode, error) {
	count := int(C.lattice_ppr_result_count(res))
	out := make([]PPRNode, 0, count)
	for i := 0; i < count; i++ {
		var nid C.lattice_node_id
		var score C.double
		var hop C.uint16_t
		var isSeed C.bool
		if err := errorFromCode(ErrorCode(C.lattice_ppr_result_get(
			res,
			C.uint32_t(i),
			&nid,
			&score,
			&hop,
			&isSeed,
		))); err != nil {
			return nil, err
		}
		out = append(out, PPRNode{
			NodeID: uint64(nid),
			Score:  float64(score),
			Hop:    uint16(hop),
			IsSeed: bool(isSeed),
		})
	}
	return out, nil
}

func (db *DB) PersonalizedPageRank(
	seedIDs []uint64,
	seedWeights []float64,
	damping float64,
	epsilon float64,
	maxHops uint16,
	maxResults uint32,
	penalizeHubs bool,
) ([]PPRNode, error) {
	if db == nil || db.ptr == nil {
		return nil, &Error{Code: ErrorInvalidArg, Message: "database is closed"}
	}
	var idsPtr *C.lattice_node_id
	if len(seedIDs) > 0 {
		idsPtr = (*C.lattice_node_id)(unsafe.Pointer(&seedIDs[0]))
	}
	var weightsPtr *C.double
	if len(seedWeights) > 0 {
		weightsPtr = (*C.double)(unsafe.Pointer(&seedWeights[0]))
	}
	var res *C.lattice_ppr_result
	rc := C.lattice_graph_ppr(
		db.ptr,
		idsPtr,
		weightsPtr,
		C.size_t(len(seedIDs)),
		C.double(damping),
		C.double(epsilon),
		C.uint16_t(maxHops),
		C.uint32_t(maxResults),
		C.bool(penalizeHubs),
		&res,
	)
	if err := errorFromCode(ErrorCode(rc)); err != nil {
		return nil, err
	}
	defer C.lattice_ppr_result_free(res)
	return decodePPRResult(res)
}

func (tx *Tx) PersonalizedPageRank(
	seedIDs []uint64,
	seedWeights []float64,
	damping float64,
	epsilon float64,
	maxHops uint16,
	maxResults uint32,
	penalizeHubs bool,
) ([]PPRNode, error) {
	if tx == nil || tx.ptr == nil {
		return nil, &Error{Code: ErrorInvalidArg, Message: "transaction is closed"}
	}
	var idsPtr *C.lattice_node_id
	if len(seedIDs) > 0 {
		idsPtr = (*C.lattice_node_id)(unsafe.Pointer(&seedIDs[0]))
	}
	var weightsPtr *C.double
	if len(seedWeights) > 0 {
		weightsPtr = (*C.double)(unsafe.Pointer(&seedWeights[0]))
	}
	var res *C.lattice_ppr_result
	rc := C.lattice_graph_ppr_txn(
		tx.ptr,
		idsPtr,
		weightsPtr,
		C.size_t(len(seedIDs)),
		C.double(damping),
		C.double(epsilon),
		C.uint16_t(maxHops),
		C.uint32_t(maxResults),
		C.bool(penalizeHubs),
		&res,
	)
	if err := errorFromCode(ErrorCode(rc)); err != nil {
		return nil, err
	}
	defer C.lattice_ppr_result_free(res)
	return decodePPRResult(res)
}

type rawContextJSON struct {
	Nodes []struct {
		ID         uint64         `json:"id"`
		Score      float64        `json:"score"`
		Hop        uint16         `json:"hop"`
		IsSeed     bool           `json:"is_seed"`
		Labels     []string       `json:"labels"`
		Properties map[string]any `json:"properties"`
	} `json:"nodes"`
	Edges []struct {
		ID         uint64         `json:"id"`
		Source     uint64         `json:"source"`
		Target     uint64         `json:"target"`
		Type       string         `json:"type"`
		Properties map[string]any `json:"properties"`
	} `json:"edges"`
	Text            string `json:"text"`
	EstimatedTokens uint32 `json:"estimated_tokens"`
	Truncated       bool   `json:"truncated"`
}

func decodeContextResult(res *C.lattice_context_result) (ContextResult, error) {
	var jsonPtr *C.char
	var jsonLen C.size_t
	if err := errorFromCode(ErrorCode(C.lattice_context_result_json(res, &jsonPtr, &jsonLen))); err != nil {
		return ContextResult{}, err
	}
	raw := copyCBytes(unsafe.Pointer(jsonPtr), uint64(jsonLen))
	var parsed rawContextJSON
	if len(raw) > 0 {
		if err := json.Unmarshal(raw, &parsed); err != nil {
			return ContextResult{}, &Error{Code: ErrorGeneric, Message: err.Error()}
		}
	}
	nodes := make([]ContextNode, 0, len(parsed.Nodes))
	for _, n := range parsed.Nodes {
		props := n.Properties
		if props == nil {
			props = map[string]any{}
		}
		nodes = append(nodes, ContextNode{
			ID:         n.ID,
			Score:      n.Score,
			Hop:        n.Hop,
			IsSeed:     n.IsSeed,
			Labels:     n.Labels,
			Properties: props,
		})
	}
	edges := make([]ContextEdge, 0, len(parsed.Edges))
	for _, e := range parsed.Edges {
		props := e.Properties
		if props == nil {
			props = map[string]any{}
		}
		edges = append(edges, ContextEdge{
			ID:         e.ID,
			SourceID:   e.Source,
			TargetID:   e.Target,
			Type:       e.Type,
			Properties: props,
		})
	}
	return ContextResult{
		Nodes:           nodes,
		Edges:           edges,
		Text:            parsed.Text,
		EstimatedTokens: parsed.EstimatedTokens,
		Truncated:       parsed.Truncated,
	}, nil
}

func buildCContextOptionsV4(opts ContextOptions, alloc *cAlloc) (*C.lattice_context_options_v4, error) {
	optSize := unsafe.Sizeof(C.lattice_context_options_v4{})
	rawPtr, err := alloc.malloc(optSize)
	if err != nil {
		return nil, err
	}
	C.memset(rawPtr, 0, C.size_t(optSize))
	cOpts := (*C.lattice_context_options_v4)(rawPtr)
	cOpts.struct_size = C.size_t(optSize)
	if len(opts.Query) > 0 {
		ptr := C.CBytes([]byte(opts.Query))
		alloc.ptrs = append(alloc.ptrs, ptr)
		cOpts.query_text = (*C.char)(ptr)
		cOpts.query_text_len = C.size_t(len(opts.Query))
	}
	if opts.FTSLabel != "" {
		ptr, allocErr := alloc.cString(opts.FTSLabel)
		if allocErr != nil {
			return nil, allocErr
		}
		cOpts.fts_label = ptr
	}
	if opts.FTSProperty != "" {
		ptr, allocErr := alloc.cString(opts.FTSProperty)
		if allocErr != nil {
			return nil, allocErr
		}
		cOpts.fts_property = ptr
	}
	if opts.VectorLabel != "" {
		ptr, allocErr := alloc.cString(opts.VectorLabel)
		if allocErr != nil {
			return nil, allocErr
		}
		cOpts.vector_label = ptr
	}
	if opts.VectorProperty != "" {
		ptr, allocErr := alloc.cString(opts.VectorProperty)
		if allocErr != nil {
			return nil, allocErr
		}
		cOpts.vector_property = ptr
	}
	if len(opts.QueryVector) > 0 {
		byteLen := len(opts.QueryVector) * 4
		ptr := C.malloc(C.size_t(byteLen))
		if ptr == nil {
			return nil, &Error{Code: ErrorOutOfMemory, Message: errorMessage(ErrorOutOfMemory)}
		}
		alloc.ptrs = append(alloc.ptrs, ptr)
		copy(unsafe.Slice((*float32)(ptr), len(opts.QueryVector)), opts.QueryVector)
		cOpts.query_vector = (*C.float)(ptr)
		cOpts.query_vector_dims = C.uint32_t(len(opts.QueryVector))
	}
	if len(opts.Seeds) > 0 {
		byteLen := len(opts.Seeds) * 8
		ptr := C.malloc(C.size_t(byteLen))
		if ptr == nil {
			return nil, &Error{Code: ErrorOutOfMemory, Message: errorMessage(ErrorOutOfMemory)}
		}
		alloc.ptrs = append(alloc.ptrs, ptr)
		dst := unsafe.Slice((*C.lattice_node_id)(ptr), len(opts.Seeds))
		for i, id := range opts.Seeds {
			dst[i] = C.lattice_node_id(id)
		}
		cOpts.seed_node_ids = (*C.lattice_node_id)(ptr)
		cOpts.seed_count = C.size_t(len(opts.Seeds))
	}
	cOpts.damping = C.double(opts.Damping)
	cOpts.epsilon = C.double(opts.Epsilon)
	cOpts.max_hops = C.uint16_t(opts.MaxHops)
	cOpts.max_nodes = C.uint32_t(opts.MaxNodes)
	cOpts.max_tokens = C.uint32_t(opts.MaxTokens)
	cOpts.penalize_hubs = C.bool(opts.PenalizeHubs)
	cOpts.use_hash_embed = C.bool(opts.UseHashEmbed)
	cOpts.active_only = C.bool(opts.ActiveOnly)
	cOpts.has_as_of_ms = C.bool(opts.HasAsOfMS)
	cOpts.as_of_ms = C.int64_t(opts.AsOfMS)
	cOpts.recency_half_life_ms = C.uint64_t(opts.RecencyHalfLifeMS)
	cOpts.has_reference_time_ms = C.bool(opts.HasReferenceTimeMS)
	cOpts.reference_time_ms = C.int64_t(opts.ReferenceTimeMS)
	if opts.RecencyProperty != "" {
		ptr, allocErr := alloc.cString(opts.RecencyProperty)
		if allocErr != nil {
			return nil, allocErr
		}
		cOpts.recency_property = ptr
	}
	if opts.ImportanceProperty != "" {
		ptr, allocErr := alloc.cString(opts.ImportanceProperty)
		if allocErr != nil {
			return nil, allocErr
		}
		cOpts.importance_property = ptr
	}
	cOpts.importance_weight = C.double(opts.ImportanceWeight)
	cOpts.use_local_embed = C.bool(opts.UseLocalEmbed)
	if opts.EmbedModel != "" {
		ptr, allocErr := alloc.cString(opts.EmbedModel)
		if allocErr != nil {
			return nil, allocErr
		}
		cOpts.embed_model = ptr
	}
	cOpts.use_local_rerank = C.bool(opts.UseLocalRerank)
	if opts.RerankModel != "" {
		ptr, allocErr := alloc.cString(opts.RerankModel)
		if allocErr != nil {
			return nil, allocErr
		}
		cOpts.rerank_model = ptr
	}
	if opts.RerankProperty != "" {
		ptr, allocErr := alloc.cString(opts.RerankProperty)
		if allocErr != nil {
			return nil, allocErr
		}
		cOpts.rerank_property = ptr
	}
	cOpts.has_window_start = C.bool(opts.HasWindowStart)
	cOpts.window_start_ms = C.int64_t(opts.WindowStartMS)
	cOpts.has_window_end = C.bool(opts.HasWindowEnd)
	cOpts.window_end_ms = C.int64_t(opts.WindowEndMS)
	cOpts.window_strict = C.bool(opts.WindowStrict)
	if opts.FilterProperty != "" {
		ptr, allocErr := alloc.cString(opts.FilterProperty)
		if allocErr != nil {
			return nil, allocErr
		}
		cOpts.filter_property = ptr
		normVal, normErr := normalizeValue(opts.FilterValue)
		if normErr != nil {
			return nil, normErr
		}
		if fillErr := fillValue(&cOpts.filter_value, normVal, alloc); fillErr != nil {
			return nil, fillErr
		}
	} else {
		C.lattice_go_value_set_null(&cOpts.filter_value)
	}
	return cOpts, nil
}

func (db *DB) RetrieveContext(opts ContextOptions) (ContextResult, error) {
	if db == nil || db.ptr == nil {
		return ContextResult{}, &Error{Code: ErrorInvalidArg, Message: "database is closed"}
	}
	alloc := &cAlloc{}
	defer alloc.freeAll()

	cOpts, err := buildCContextOptionsV4(opts, alloc)
	if err != nil {
		return ContextResult{}, err
	}

	var res *C.lattice_context_result
	rc := C.lattice_retrieve_context_v4(db.ptr, cOpts, &res)
	if err := errorFromCode(ErrorCode(rc)); err != nil {
		return ContextResult{}, err
	}
	defer C.lattice_context_result_free(res)
	return decodeContextResult(res)
}

func (tx *Tx) RetrieveContext(opts ContextOptions) (ContextResult, error) {
	if tx == nil || tx.ptr == nil {
		return ContextResult{}, &Error{Code: ErrorInvalidArg, Message: "transaction is closed"}
	}
	alloc := &cAlloc{}
	defer alloc.freeAll()

	cOpts, err := buildCContextOptionsV4(opts, alloc)
	if err != nil {
		return ContextResult{}, err
	}

	var res *C.lattice_context_result
	rc := C.lattice_retrieve_context_txn_v4(tx.ptr, cOpts, &res)
	if err := errorFromCode(ErrorCode(rc)); err != nil {
		return ContextResult{}, err
	}
	defer C.lattice_context_result_free(res)
	return decodeContextResult(res)
}

type ResolveEntityOptions struct {
	Label             string
	Name              string
	NameProperty      string
	AliasesProperty   string
	DisableAliases    bool
	VectorProperty    string
	QueryVector       []float32
	MaxEditDistance   uint32
	DisableFuzzy      bool
	MaxVectorDistance float32
	UseHashEmbed      bool
	CreateIfMissing   bool
	RecordAlias       bool
}

type ResolveEntityResult struct {
	Found      bool
	Created    bool
	NodeID     uint64
	MatchKind  int
	Confidence float64
}

func (tx *Tx) ResolveEntity(opts ResolveEntityOptions) (ResolveEntityResult, error) {
	if tx == nil || tx.ptr == nil {
		return ResolveEntityResult{}, &Error{Code: ErrorInvalidArg, Message: "transaction is closed"}
	}
	alloc := &cAlloc{}
	defer alloc.freeAll()

	var cOpts C.lattice_resolve_entity_options
	cOpts.struct_size = C.size_t(unsafe.Sizeof(cOpts))

	cLabel, err := alloc.cString(opts.Label)
	if err != nil {
		return ResolveEntityResult{}, err
	}
	cOpts.label = cLabel

	cName, err := alloc.cString(opts.Name)
	if err != nil {
		return ResolveEntityResult{}, err
	}
	cOpts.name = cName
	cOpts.name_len = C.size_t(len(opts.Name))

	if opts.NameProperty != "" {
		cNameProp, allocErr := alloc.cString(opts.NameProperty)
		if allocErr != nil {
			return ResolveEntityResult{}, allocErr
		}
		cOpts.name_property = cNameProp
	}
	if opts.DisableAliases {
		emptyStr, allocErr := alloc.cString("")
		if allocErr != nil {
			return ResolveEntityResult{}, allocErr
		}
		cOpts.aliases_property = emptyStr
	} else if opts.AliasesProperty != "" {
		cAliasesProp, allocErr := alloc.cString(opts.AliasesProperty)
		if allocErr != nil {
			return ResolveEntityResult{}, allocErr
		}
		cOpts.aliases_property = cAliasesProp
	}
	if opts.VectorProperty != "" {
		cVecProp, allocErr := alloc.cString(opts.VectorProperty)
		if allocErr != nil {
			return ResolveEntityResult{}, allocErr
		}
		cOpts.vector_property = cVecProp
	}
	if len(opts.QueryVector) > 0 {
		byteLen := len(opts.QueryVector) * 4
		ptr := C.malloc(C.size_t(byteLen))
		if ptr == nil {
			return ResolveEntityResult{}, &Error{Code: ErrorOutOfMemory, Message: errorMessage(ErrorOutOfMemory)}
		}
		alloc.ptrs = append(alloc.ptrs, ptr)
		copy(unsafe.Slice((*float32)(ptr), len(opts.QueryVector)), opts.QueryVector)
		cOpts.query_vector = (*C.float)(ptr)
		cOpts.query_vector_dims = C.uint32_t(len(opts.QueryVector))
	}

	cOpts.max_edit_distance = C.uint32_t(opts.MaxEditDistance)
	cOpts.disable_fuzzy = C.bool(opts.DisableFuzzy)
	cOpts.max_vector_distance = C.float(opts.MaxVectorDistance)
	cOpts.use_hash_embed = C.bool(opts.UseHashEmbed)
	cOpts.create_if_missing = C.bool(opts.CreateIfMissing)
	cOpts.record_alias = C.bool(opts.RecordAlias)

	var cOut C.lattice_resolve_entity_result
	rc := C.lattice_resolve_entity(tx.ptr, &cOpts, &cOut)
	if err := errorFromCode(ErrorCode(rc)); err != nil {
		return ResolveEntityResult{}, err
	}
	return ResolveEntityResult{
		Found:      bool(cOut.found),
		Created:    bool(cOut.created),
		NodeID:     uint64(cOut.node_id),
		MatchKind:  int(cOut.match_kind),
		Confidence: float64(cOut.confidence),
	}, nil
}

func (db *DB) Fork() (*DB, error) {
	if db == nil || db.ptr == nil {
		return nil, &Error{Code: ErrorInvalidArg, Message: "database is closed"}
	}
	var forkPtr *C.lattice_database
	if err := errorFromCode(ErrorCode(C.lattice_database_fork(db.ptr, &forkPtr))); err != nil {
		return nil, err
	}
	return &DB{ptr: forkPtr}, nil
}

type MergeStats struct {
	NodesAdded    uint64
	NodesModified uint64
	NodesDeleted  uint64
	EdgesAdded    uint64
	EdgesModified uint64
	EdgesDeleted  uint64
}

func (db *DB) DiffJSON(base *DB) ([]byte, error) {
	if db == nil || db.ptr == nil || base == nil || base.ptr == nil {
		return nil, &Error{Code: ErrorInvalidArg, Message: "database is closed"}
	}
	var jsonPtr *C.char
	var jsonLen C.size_t
	rc := C.lattice_database_diff_json(db.ptr, base.ptr, &jsonPtr, &jsonLen)
	if err := errorFromCode(ErrorCode(rc)); err != nil {
		return nil, err
	}
	if jsonPtr != nil {
		defer C.lattice_free_string(jsonPtr)
	}
	return copyCBytes(unsafe.Pointer(jsonPtr), uint64(jsonLen)), nil
}

func (db *DB) MergeFork(fork *DB) (MergeStats, error) {
	if db == nil || db.ptr == nil || fork == nil || fork.ptr == nil {
		return MergeStats{}, &Error{Code: ErrorInvalidArg, Message: "database is closed"}
	}
	var cStats C.lattice_merge_stats
	rc := C.lattice_database_merge_fork(db.ptr, fork.ptr, &cStats)
	if err := errorFromCode(ErrorCode(rc)); err != nil {
		return MergeStats{}, err
	}
	return MergeStats{
		NodesAdded:    uint64(cStats.nodes_added),
		NodesModified: uint64(cStats.nodes_modified),
		NodesDeleted:  uint64(cStats.nodes_deleted),
		EdgesAdded:    uint64(cStats.edges_added),
		EdgesModified: uint64(cStats.edges_modified),
		EdgesDeleted:  uint64(cStats.edges_deleted),
	}, nil
}

func (db *DB) MetricsJSON() ([]byte, error) {
	if db == nil || db.ptr == nil {
		return nil, &Error{Code: ErrorInvalidArg, Message: "database is closed"}
	}
	var jsonPtr *C.char
	var jsonLen C.size_t
	rc := C.lattice_database_metrics_json(db.ptr, &jsonPtr, &jsonLen)
	if err := errorFromCode(ErrorCode(rc)); err != nil {
		return nil, err
	}
	if jsonPtr != nil {
		defer C.lattice_free_string(jsonPtr)
	}
	return copyCBytes(unsafe.Pointer(jsonPtr), uint64(jsonLen)), nil
}

func (db *DB) MetricsPrometheus() (string, error) {
	if db == nil || db.ptr == nil {
		return "", &Error{Code: ErrorInvalidArg, Message: "database is closed"}
	}
	var textPtr *C.char
	var textLen C.size_t
	rc := C.lattice_database_metrics_prometheus(db.ptr, &textPtr, &textLen)
	if err := errorFromCode(ErrorCode(rc)); err != nil {
		return "", err
	}
	if textPtr != nil {
		defer C.lattice_free_string(textPtr)
	}
	return string(copyCBytes(unsafe.Pointer(textPtr), uint64(textLen))), nil
}

func (db *DB) ResetMetrics() error {
	if db == nil || db.ptr == nil {
		return &Error{Code: ErrorInvalidArg, Message: "database is closed"}
	}
	return errorFromCode(ErrorCode(C.lattice_database_metrics_reset(db.ptr)))
}

func (db *DB) SetSlowQueryThresholdMicros(thresholdUS uint64) error {
	if db == nil || db.ptr == nil {
		return &Error{Code: ErrorInvalidArg, Message: "database is closed"}
	}
	return errorFromCode(ErrorCode(C.lattice_database_set_slow_query_threshold_us(db.ptr, C.uint64_t(thresholdUS))))
}

func (db *DB) ClearSlowQueries() error {
	if db == nil || db.ptr == nil {
		return &Error{Code: ErrorInvalidArg, Message: "database is closed"}
	}
	return errorFromCode(ErrorCode(C.lattice_database_clear_slow_queries(db.ptr)))
}

type IndexOptions struct {
	MaxFileBytes        uint64
	ChunkMaxChars       uint64
	EmbedModel          string
	HashEmbedDims       uint16
	DisablePruneDeleted bool
	DisableGitignore    bool
	UseHashEmbed        bool
	UseLocalEmbed       bool
}

type IndexStats struct {
	FilesScanned       uint64
	FilesAdded         uint64
	FilesUpdated       uint64
	FilesUnchanged     uint64
	FilesDeleted       uint64
	FilesSkipped       uint64
	SectionsCreated    uint64
	SymbolsCreated     uint64
	LinksCreated       uint64
	EmbeddingsComputed uint64
	DurationNS         uint64
}

func (db *DB) IndexDirectory(dirPath string, opts IndexOptions) (IndexStats, error) {
	if db == nil || db.ptr == nil {
		return IndexStats{}, &Error{Code: ErrorInvalidArg, Message: "database is closed"}
	}
	cDir := C.CString(dirPath)
	defer C.free(unsafe.Pointer(cDir))

	var cOpts C.lattice_index_options
	cOpts.struct_size = C.size_t(unsafe.Sizeof(cOpts))
	cOpts.max_file_bytes = C.size_t(opts.MaxFileBytes)
	cOpts.chunk_max_chars = C.size_t(opts.ChunkMaxChars)
	cOpts.hash_embed_dims = C.uint16_t(opts.HashEmbedDims)
	cOpts.disable_prune_deleted = C.bool(opts.DisablePruneDeleted)
	cOpts.disable_gitignore = C.bool(opts.DisableGitignore)
	cOpts.use_hash_embed = C.bool(opts.UseHashEmbed)
	cOpts.use_local_embed = C.bool(opts.UseLocalEmbed || opts.EmbedModel != "")
	if opts.EmbedModel != "" {
		cModel := C.CString(opts.EmbedModel)
		defer C.free(unsafe.Pointer(cModel))
		cOpts.embed_model = cModel
	}

	var cStats C.lattice_index_stats
	rc := C.lattice_index_directory(db.ptr, cDir, &cOpts, &cStats)
	if err := errorFromCode(ErrorCode(rc)); err != nil {
		return IndexStats{}, err
	}
	return IndexStats{
		FilesScanned:       uint64(cStats.files_scanned),
		FilesAdded:         uint64(cStats.files_added),
		FilesUpdated:       uint64(cStats.files_updated),
		FilesUnchanged:     uint64(cStats.files_unchanged),
		FilesDeleted:       uint64(cStats.files_deleted),
		FilesSkipped:       uint64(cStats.files_skipped),
		SectionsCreated:    uint64(cStats.sections_created),
		SymbolsCreated:     uint64(cStats.symbols_created),
		LinksCreated:       uint64(cStats.links_created),
		EmbeddingsComputed: uint64(cStats.embeddings_computed),
		DurationNS:         uint64(cStats.duration_ns),
	}, nil
}

type HierarchyOptions struct {
	Levels             uint8
	BaseResolution     float64
	ResolutionScale    float64
	Label              string
	RelationshipType   string
	SummaryMaxEntities uint32
	DisableIncremental bool
}

type HierarchyStats struct {
	LevelsBuilt          uint32
	CommunitiesCreated   uint32
	CommunitiesUpdated   uint32
	CommunitiesUnchanged uint32
	CommunitiesRemoved   uint32
	Modularity           float64
}

type SnapshotDeltaInfo struct {
	IsEncrypted          bool
	IsBootstrap          bool
	HeaderSize           uint32
	BlockSize            uint32
	BaseBlocks           uint32
	TargetBlocks         uint32
	ChangedBlocks        uint32
	UnchangedBlocks      uint32
	DBID                 [16]byte
	DeltaBytes           uint64
	TargetFileBytes      uint64
	ExpectedTargetCRC32C uint32
	DeltaCRC32C          uint32
	SavingsRatio         float64
}

func takeOwnedCBytes(cBytes *C.uint8_t, cLen C.size_t) []byte {
	if cBytes == nil {
		return []byte{}
	}
	defer C.lattice_free_bytes(cBytes, cLen)
	if cLen == 0 {
		return []byte{}
	}
	return copyCBytes(unsafe.Pointer(cBytes), uint64(cLen))
}

func (db *DB) RefreshHierarchy(opts *HierarchyOptions) (HierarchyStats, error) {
	if db == nil || db.ptr == nil {
		return HierarchyStats{}, &Error{Code: ErrorInvalidArg, Message: "database is closed"}
	}

	var cOptsPtr *C.lattice_hierarchy_options
	var cOpts C.lattice_hierarchy_options
	if opts != nil {
		cOpts.struct_size = C.size_t(unsafe.Sizeof(cOpts))
		cOpts.levels = C.uint8_t(opts.Levels)
		cOpts.base_resolution = C.double(opts.BaseResolution)
		cOpts.resolution_scale = C.double(opts.ResolutionScale)
		if opts.Label != "" {
			cLabel := C.CString(opts.Label)
			defer C.free(unsafe.Pointer(cLabel))
			cOpts.label = cLabel
		}
		if opts.RelationshipType != "" {
			cRel := C.CString(opts.RelationshipType)
			defer C.free(unsafe.Pointer(cRel))
			cOpts.relationship_type = cRel
		}
		cOpts.summary_max_entities = C.uint32_t(opts.SummaryMaxEntities)
		cOpts.disable_incremental = C.bool(opts.DisableIncremental)
		cOptsPtr = &cOpts
	}

	var cStats C.lattice_hierarchy_stats
	rc := C.lattice_refresh_hierarchy(db.ptr, cOptsPtr, &cStats)
	if err := errorFromCode(ErrorCode(rc)); err != nil {
		return HierarchyStats{}, err
	}
	return HierarchyStats{
		LevelsBuilt:          uint32(cStats.levels_built),
		CommunitiesCreated:   uint32(cStats.communities_created),
		CommunitiesUpdated:   uint32(cStats.communities_updated),
		CommunitiesUnchanged: uint32(cStats.communities_unchanged),
		CommunitiesRemoved:   uint32(cStats.communities_removed),
		Modularity:           float64(cStats.modularity),
	}, nil
}

func (db *DB) SetCommunitySummary(communityNodeID uint64, summary string) error {
	if db == nil || db.ptr == nil {
		return &Error{Code: ErrorInvalidArg, Message: "database is closed"}
	}
	var cSummary *C.char
	if len(summary) > 0 {
		raw := C.CBytes([]byte(summary))
		defer C.free(raw)
		cSummary = (*C.char)(raw)
	}
	rc := C.lattice_set_community_summary(
		db.ptr,
		C.lattice_node_id(communityNodeID),
		cSummary,
		C.size_t(len(summary)),
	)
	return errorFromCode(ErrorCode(rc))
}

func (tx *Tx) SetCommunitySummary(communityNodeID uint64, summary string) error {
	if tx == nil || tx.ptr == nil {
		return &Error{Code: ErrorInvalidArg, Message: "transaction is closed"}
	}
	var cSummary *C.char
	if len(summary) > 0 {
		raw := C.CBytes([]byte(summary))
		defer C.free(raw)
		cSummary = (*C.char)(raw)
	}
	rc := C.lattice_set_community_summary_txn(
		tx.ptr,
		C.lattice_node_id(communityNodeID),
		cSummary,
		C.size_t(len(summary)),
	)
	return errorFromCode(ErrorCode(rc))
}

func (db *DB) SnapshotManifest() ([]byte, error) {
	if db == nil || db.ptr == nil {
		return nil, &Error{Code: ErrorInvalidArg, Message: "database is closed"}
	}
	var cOut *C.uint8_t
	var cLen C.size_t
	rc := C.lattice_database_snapshot_manifest(db.ptr, &cOut, &cLen)
	if err := errorFromCode(ErrorCode(rc)); err != nil {
		return nil, err
	}
	return takeOwnedCBytes(cOut, cLen), nil
}

func (db *DB) SnapshotDiff(baseManifest []byte) ([]byte, error) {
	if db == nil || db.ptr == nil {
		return nil, &Error{Code: ErrorInvalidArg, Message: "database is closed"}
	}
	var basePtr *C.uint8_t
	if len(baseManifest) > 0 {
		basePtr = (*C.uint8_t)(unsafe.Pointer(&baseManifest[0]))
	}
	var cOut *C.uint8_t
	var cLen C.size_t
	rc := C.lattice_database_snapshot_diff(
		db.ptr,
		basePtr,
		C.size_t(len(baseManifest)),
		&cOut,
		&cLen,
	)
	if err := errorFromCode(ErrorCode(rc)); err != nil {
		return nil, err
	}
	return takeOwnedCBytes(cOut, cLen), nil
}

func SnapshotManifestBytes(dbBytes []byte) ([]byte, error) {
	var ptr *C.uint8_t
	if len(dbBytes) > 0 {
		ptr = (*C.uint8_t)(unsafe.Pointer(&dbBytes[0]))
	}
	var cOut *C.uint8_t
	var cLen C.size_t
	rc := C.lattice_snapshot_manifest_bytes(ptr, C.size_t(len(dbBytes)), &cOut, &cLen)
	if err := errorFromCode(ErrorCode(rc)); err != nil {
		return nil, err
	}
	return takeOwnedCBytes(cOut, cLen), nil
}

func SnapshotDiffBytes(targetBytes, baseManifest []byte) ([]byte, error) {
	var basePtr *C.uint8_t
	if len(baseManifest) > 0 {
		basePtr = (*C.uint8_t)(unsafe.Pointer(&baseManifest[0]))
	}
	var targetPtr *C.uint8_t
	if len(targetBytes) > 0 {
		targetPtr = (*C.uint8_t)(unsafe.Pointer(&targetBytes[0]))
	}
	var cOut *C.uint8_t
	var cLen C.size_t
	rc := C.lattice_snapshot_diff_bytes(
		basePtr,
		C.size_t(len(baseManifest)),
		targetPtr,
		C.size_t(len(targetBytes)),
		&cOut,
		&cLen,
	)
	if err := errorFromCode(ErrorCode(rc)); err != nil {
		return nil, err
	}
	return takeOwnedCBytes(cOut, cLen), nil
}

func SnapshotApplyBytes(baseBytes, deltaBytes []byte) ([]byte, error) {
	var basePtr *C.uint8_t
	if len(baseBytes) > 0 {
		basePtr = (*C.uint8_t)(unsafe.Pointer(&baseBytes[0]))
	}
	var deltaPtr *C.uint8_t
	if len(deltaBytes) > 0 {
		deltaPtr = (*C.uint8_t)(unsafe.Pointer(&deltaBytes[0]))
	}
	var cOut *C.uint8_t
	var cLen C.size_t
	rc := C.lattice_snapshot_apply_bytes(
		basePtr,
		C.size_t(len(baseBytes)),
		deltaPtr,
		C.size_t(len(deltaBytes)),
		&cOut,
		&cLen,
	)
	if err := errorFromCode(ErrorCode(rc)); err != nil {
		return nil, err
	}
	return takeOwnedCBytes(cOut, cLen), nil
}

func SnapshotInspectDelta(deltaBytes []byte) (SnapshotDeltaInfo, error) {
	var deltaPtr *C.uint8_t
	if len(deltaBytes) > 0 {
		deltaPtr = (*C.uint8_t)(unsafe.Pointer(&deltaBytes[0]))
	}
	var cInfo C.lattice_snapshot_delta_info
	rc := C.lattice_snapshot_inspect_delta(deltaPtr, C.size_t(len(deltaBytes)), &cInfo)
	if err := errorFromCode(ErrorCode(rc)); err != nil {
		return SnapshotDeltaInfo{}, err
	}
	var dbID [16]byte
	for i := 0; i < 16; i++ {
		dbID[i] = byte(cInfo.db_id[i])
	}
	return SnapshotDeltaInfo{
		IsEncrypted:          bool(cInfo.is_encrypted),
		IsBootstrap:          bool(cInfo.is_bootstrap),
		HeaderSize:           uint32(cInfo.header_size),
		BlockSize:            uint32(cInfo.block_size),
		BaseBlocks:           uint32(cInfo.base_blocks),
		TargetBlocks:         uint32(cInfo.target_blocks),
		ChangedBlocks:        uint32(cInfo.changed_blocks),
		UnchangedBlocks:      uint32(cInfo.unchanged_blocks),
		DBID:                 dbID,
		DeltaBytes:           uint64(cInfo.delta_bytes),
		TargetFileBytes:      uint64(cInfo.target_file_bytes),
		ExpectedTargetCRC32C: uint32(cInfo.expected_target_crc32c),
		DeltaCRC32C:          uint32(cInfo.delta_crc32c),
		SavingsRatio:         float64(cInfo.savings_ratio),
	}, nil
}

type Span struct {
	BlobID uint64
	Offset uint32
	Length uint32
}

func (s Span) Slice(subOffset, subLength uint32) (Span, error) {
	if uint64(subOffset)+uint64(subLength) > uint64(s.Length) {
		return Span{}, &Error{Code: ErrorInvalidArg, Message: "slice exceeds Span bounds"}
	}
	return Span{
		BlobID: s.BlobID,
		Offset: s.Offset + subOffset,
		Length: subLength,
	}, nil
}

type BlobsGCStats struct {
	ChunksCompacted uint64
	BytesReclaimed  uint64
}

func (tx *Tx) PutBlob(data []byte, isText bool) (Span, error) {
	if tx == nil || tx.ptr == nil {
		return Span{}, &Error{Code: ErrorInvalidArg, Message: "transaction is closed"}
	}
	var dataPtr *C.uint8_t
	if len(data) > 0 {
		dataPtr = (*C.uint8_t)(unsafe.Pointer(&data[0]))
	}
	var cSpan C.lattice_span
	rc := C.lattice_blob_put(tx.ptr, dataPtr, C.size_t(len(data)), C.bool(isText), &cSpan)
	runtime.KeepAlive(data)
	if err := errorFromCode(ErrorCode(rc)); err != nil {
		return Span{}, err
	}
	return Span{
		BlobID: uint64(cSpan.blob_id),
		Offset: uint32(cSpan.offset),
		Length: uint32(cSpan.length),
	}, nil
}

func readSpanCommon(dbPtr *C.lattice_database, txnPtr *C.lattice_txn, span Span, sliceOffset, maxLen uint32) ([]byte, bool, error) {
	if dbPtr == nil {
		return nil, false, &Error{Code: ErrorInvalidArg, Message: "database is closed"}
	}
	var remaining uint32
	if sliceOffset < span.Length {
		remaining = span.Length - sliceOffset
	}
	reqLen := remaining
	if maxLen < reqLen {
		reqLen = maxLen
	}
	out := make([]byte, max(1, int(reqLen)))
	cSpan := C.lattice_span{
		blob_id: C.uint64_t(span.BlobID),
		offset:  C.uint32_t(span.Offset),
		length:  C.uint32_t(span.Length),
	}
	var bytesRead C.size_t
	var isText C.bool
	rc := C.lattice_span_read(
		dbPtr,
		txnPtr,
		cSpan,
		C.uint32_t(sliceOffset),
		C.uint32_t(reqLen),
		(*C.uint8_t)(unsafe.Pointer(&out[0])),
		&bytesRead,
		&isText,
	)
	if err := errorFromCode(ErrorCode(rc)); err != nil {
		return nil, false, err
	}
	return out[:int(bytesRead)], bool(isText), nil
}

func (db *DB) ReadSpan(span Span, sliceOffset, maxLen uint32) ([]byte, bool, error) {
	if db == nil || db.ptr == nil {
		return nil, false, &Error{Code: ErrorInvalidArg, Message: "database is closed"}
	}
	return readSpanCommon(db.ptr, nil, span, sliceOffset, maxLen)
}

func (tx *Tx) ReadSpan(db *DB, span Span, sliceOffset, maxLen uint32) ([]byte, bool, error) {
	if tx == nil || tx.ptr == nil {
		return nil, false, &Error{Code: ErrorInvalidArg, Message: "transaction is closed"}
	}
	if db == nil || db.ptr == nil {
		return nil, false, &Error{Code: ErrorInvalidArg, Message: "database is closed"}
	}
	return readSpanCommon(db.ptr, tx.ptr, span, sliceOffset, maxLen)
}

func (db *DB) BlobsGC() (BlobsGCStats, error) {
	if db == nil || db.ptr == nil {
		return BlobsGCStats{}, &Error{Code: ErrorInvalidArg, Message: "database is closed"}
	}
	var compacted C.uint64_t
	var reclaimed C.uint64_t
	rc := C.lattice_blobs_gc(db.ptr, &compacted, &reclaimed)
	if err := errorFromCode(ErrorCode(rc)); err != nil {
		return BlobsGCStats{}, err
	}
	return BlobsGCStats{
		ChunksCompacted: uint64(compacted),
		BytesReclaimed:  uint64(reclaimed),
	}, nil
}

func RunCLI(argv []string) int {
	if len(argv) == 0 {
		argv = []string{"lattice"}
	}
	ptrSize := unsafe.Sizeof((*C.char)(nil))
	rawBuf := C.malloc(C.size_t(len(argv)) * C.size_t(ptrSize))
	if rawBuf == nil {
		return 1
	}
	defer C.free(rawBuf)

	cSlice := unsafe.Slice((**C.char)(rawBuf), len(argv))
	for i, arg := range argv {
		cs := C.CString(arg)
		cSlice[i] = cs
		defer C.free(unsafe.Pointer(cs))
	}
	return int(C.lattice_cli_run(C.int(len(argv)), (**C.char)(rawBuf)))
}
