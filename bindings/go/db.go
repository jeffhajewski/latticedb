package latticedb

import (
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"time"

	cgobridge "github.com/jeffhajewski/latticedb/bindings/go/internal/cgo"
)

type DB struct {
	path    string
	options OpenOptions
	raw     *cgobridge.DB
}

func Version() string {
	return cgobridge.Version()
}

func Open(path string, opts OpenOptions) (*DB, error) {
	opts = opts.withDefaults()
	retention, retentionValue, err := changefeedRetentionCode(opts.ChangefeedRetention)
	if err != nil {
		return nil, err
	}

	encryptionKey := opts.EncryptionKey
	if encryptionKey == "" && path != ":memory:" {
		encryptionKey = os.Getenv("LATTICE_ENCRYPTION_KEY")
	}

	raw, err := cgobridge.Open(path, cgobridge.OpenOptions{
		Create:                   opts.Create,
		ReadOnly:                 opts.ReadOnly,
		CacheSizeMB:              opts.CacheSizeMB,
		PageSize:                 opts.PageSize,
		EnableWAL:                opts.EnableWAL,
		EnableAdjacencyCache:     opts.EnableAdjacencyCache,
		EnableVector:             opts.vectorsEnabled(),
		VectorDimensions:         opts.VectorDimensions,
		Lock:                     !opts.DisableLock,
		SyncMode:                 uint8(opts.SyncMode),
		FullFsync:                uint8(opts.FullFsync),
		VectorMetric:             uint8(opts.VectorMetric),
		VectorM:                  opts.VectorM,
		VectorEfConstruction:     opts.VectorEfConstruction,
		ChangefeedRetention:      retention,
		ChangefeedRetentionValue: retentionValue,
		EncryptionKey:            encryptionKey,
	})
	if err != nil {
		return nil, wrapError(err)
	}

	return &DB{
		path:    path,
		options: opts,
		raw:     raw,
	}, nil
}

// Serialize returns the whole database as bytes.
//
// The result is a database file. Write it anywhere and it opens, or hand it to
// Deserialize. This is what makes it practical to keep many small databases in
// object storage: upload the bytes with whatever client you already use.
//
// Pending writes are folded in first, so the bytes need no write-ahead log
// beside them. Returns an error if a transaction is open, because bytes captured
// while writes land underneath them are torn.
func (db *DB) Serialize() ([]byte, error) {
	if db == nil || db.raw == nil {
		return nil, errors.New("latticedb: database is closed")
	}
	out, err := db.raw.Serialize()
	if err != nil {
		return nil, wrapError(err)
	}
	return out, nil
}

// Deserialize opens a database from bytes produced by Serialize.
//
// Pair this with your own object storage client to keep many small databases in
// a bucket:
//
//	obj, _ := s3c.GetObject(ctx, &s3.GetObjectInput{Bucket: b, Key: k})
//	blob, _ := io.ReadAll(obj.Body)
//	db, _ := latticedb.Deserialize(blob, latticedb.OpenOptions{})
//	defer db.Close()
//	// ... change it ...
//	next, _ := db.Serialize()
//	s3c.PutObject(ctx, &s3.PutObjectInput{Bucket: b, Key: k, Body: bytes.NewReader(next), IfMatch: obj.ETag})
//
// The options mean what they mean to Open, apart from Create and ReadOnly,
// which are ignored. Bytes that hold a vector index open with the configuration
// they record, and any vector option that is set must match it, or Deserialize
// returns ErrorConfigMismatch; EnableVectors creates an index, configured by the
// vector options, in bytes that have none.
//
// The bytes are copied, so the caller may reuse the slice as soon as this
// returns. Changes made afterwards do not travel back to it.
//
// Passing IfMatch above is worth the trouble. Two workers that read the same
// object, change it, and write it back will otherwise silently overwrite each
// other, and nothing reports an error when they do.
func Deserialize(data []byte, opts OpenOptions) (*DB, error) {
	opts = opts.withDefaults()
	retention, retentionValue, err := changefeedRetentionCode(opts.ChangefeedRetention)
	if err != nil {
		return nil, err
	}

	raw, err := cgobridge.Deserialize(data, cgobridge.OpenOptions{
		CacheSizeMB:              opts.CacheSizeMB,
		PageSize:                 opts.PageSize,
		EnableWAL:                opts.EnableWAL,
		EnableAdjacencyCache:     opts.EnableAdjacencyCache,
		EnableVector:             opts.vectorsEnabled(),
		VectorDimensions:         opts.VectorDimensions,
		Lock:                     !opts.DisableLock,
		SyncMode:                 uint8(opts.SyncMode),
		FullFsync:                uint8(opts.FullFsync),
		VectorMetric:             uint8(opts.VectorMetric),
		VectorM:                  opts.VectorM,
		VectorEfConstruction:     opts.VectorEfConstruction,
		ChangefeedRetention:      retention,
		ChangefeedRetentionValue: retentionValue,
	})
	if err != nil {
		return nil, wrapError(err)
	}

	return &DB{
		path:    "<deserialized>",
		options: opts,
		raw:     raw,
	}, nil
}

func (db *DB) Close() error {
	if db == nil || db.raw == nil {
		return nil
	}
	consumed, closeErr := db.raw.Close()
	if consumed {
		db.raw = nil
	}
	return wrapError(closeErr)
}

func (db *DB) IsOpen() bool {
	return db != nil && db.raw != nil
}

func (db *DB) Path() string {
	if db == nil {
		return ""
	}
	return db.path
}

func (db *DB) begin(readOnly bool) (*Tx, error) {
	if db == nil || db.raw == nil {
		return nil, ErrDatabaseClosed
	}
	if !readOnly && db.options.ReadOnly {
		return nil, ErrReadOnlyDatabase
	}

	raw, err := db.raw.Begin(readOnly)
	if err != nil {
		return nil, wrapError(err)
	}

	return &Tx{
		db:       db,
		raw:      raw,
		readOnly: readOnly,
		active:   true,
	}, nil
}

func (db *DB) BeginRead() (*Tx, error) {
	return db.begin(true)
}

func (db *DB) BeginWrite() (*Tx, error) {
	return db.begin(false)
}

// Deprecated: use BeginRead or BeginWrite.
func (db *DB) Begin(readOnly bool) (*Tx, error) {
	if readOnly {
		return db.BeginRead()
	}
	return db.BeginWrite()
}

func (db *DB) View(fn func(*Tx) error) error {
	tx, err := db.BeginRead()
	if err != nil {
		return err
	}
	rolledBack := false
	defer func() {
		if !rolledBack && tx.IsActive() {
			_ = tx.Rollback()
		}
	}()

	runErr := fn(tx)
	rolledBack = true
	rollbackErr := tx.Rollback()
	if runErr != nil {
		if rollbackErr != nil {
			return errors.Join(runErr, rollbackErr)
		}
		return runErr
	}
	return rollbackErr
}

// commitTx commits the transaction Update opened. It is a variable so tests
// can make a commit fail.
var commitTx = (*Tx).Commit

func (db *DB) Update(fn func(*Tx) error) error {
	tx, err := db.BeginWrite()
	if err != nil {
		return err
	}
	finished := false
	defer func() {
		if !finished && tx.IsActive() {
			_ = tx.Rollback()
		}
	}()

	runErr := fn(tx)
	if runErr != nil {
		finished = true
		rollbackErr := tx.Rollback()
		if rollbackErr != nil {
			return errors.Join(runErr, rollbackErr)
		}
		return runErr
	}

	commitErr := commitTx(tx)
	finished = true
	if commitErr != nil && tx.IsActive() {
		// A failed commit leaves the transaction open, and an open writer
		// blocks every later write. Nobody else holds tx, so end it here.
		if rollbackErr := tx.Rollback(); rollbackErr != nil {
			return errors.Join(commitErr, rollbackErr)
		}
	}
	return commitErr
}

func (db *DB) Query(cypher string, params map[string]Value) (QueryResult, error) {
	// Only one write transaction may be open at a time, so running every query
	// through Update would serialise reads that could have run together. Ask
	// the query which mode it actually needs.
	if db == nil || db.raw == nil {
		return QueryResult{}, ErrDatabaseClosed
	}
	if !db.raw.QueryWrites(cypher) {
		rawResult, err := db.raw.QueryPacked(cypher, params)
		if err != nil {
			return QueryResult{}, wrapError(err)
		}
		return QueryResult{
			Columns: rawResult.Columns,
			Rows:    rawResult.Rows,
		}, nil
	}

	var result QueryResult
	run := func(tx *Tx) error {
		queryResult, err := tx.Query(cypher, params)
		if err != nil {
			return err
		}
		result = queryResult
		return nil
	}
	if db.options.ReadOnly {
		return result, db.View(run)
	}
	return result, db.Update(run)
}

// Checkpoint folds the log (the -wal file) into the database file now.
//
// A commit is durable once it is in the log; a checkpoint writes the pages the
// log's commits changed into the database file and, with CheckpointTruncate,
// empties the log. See CheckpointMode for what each mode does.
//
// It returns ErrorInvalidArg for a mode other than the three constants, without
// calling the library; ErrorReadOnly on a read-only database; ErrorLockTimeout
// if a transaction already has records in the log, because a checkpoint would
// cut its commit off from them; and ErrorIO if writing failed, in which case the
// log still holds every commit.
func (db *DB) Checkpoint(mode CheckpointMode) (CheckpointStats, error) {
	switch mode {
	case CheckpointPassive, CheckpointFull, CheckpointTruncate:
	default:
		return CheckpointStats{}, &Error{
			Code:    ErrorInvalidArg,
			Message: fmt.Sprintf("latticedb: unknown checkpoint mode %d", int(mode)),
		}
	}
	if db == nil || db.raw == nil {
		return CheckpointStats{}, ErrDatabaseClosed
	}

	stats, err := db.raw.Checkpoint(int(mode))
	if err != nil {
		return CheckpointStats{}, wrapError(err)
	}
	duration := time.Duration(math.MaxInt64)
	if stats.DurationNS <= math.MaxInt64 {
		duration = time.Duration(stats.DurationNS)
	}
	return CheckpointStats{
		PagesFlushed:  stats.PagesFlushed,
		Duration:      duration,
		CheckpointLSN: stats.CheckpointLSN,
		WALTruncated:  stats.WALTruncated,
	}, nil
}

// SetAutoCheckpoint sets when commits checkpoint from now on.
//
// A commit runs a CheckpointTruncate checkpoint once the log holds
// maxWALFrames frames (one frame is one page, usually 4096 bytes), and no
// sooner than minInterval after the last automatic one. minInterval is passed
// in whole milliseconds, rounded up so it is never shorter than asked (a
// nonzero interval under a millisecond becomes 1ms); 0 means no minimum. maxWALFrames 0 switches automatic checkpoints off: the log
// grows until Checkpoint runs, though Close still folds it into the file.
//
// Without this call the LATTICE_AUTO_CHECKPOINT_FRAMES environment variable
// sets the frame count (0 for none), and without that the log may grow to an
// eighth of the page cache, from 1000 frames up to 64 MB. This call wins over
// the variable, and its count is used as given, not scaled to the cache. It has no effect on a read-only database.
//
// A larger interval means fewer checkpoints, each a longer pause for the
// commit that runs it, a longer log on disk and more to replay after a crash. A
// smaller one means shorter pauses, more often.
//
// A negative minInterval returns ErrorInvalidArg without calling the library.
func (db *DB) SetAutoCheckpoint(maxWALFrames uint64, minInterval time.Duration) error {
	if minInterval < 0 {
		return &Error{
			Code:    ErrorInvalidArg,
			Message: fmt.Sprintf("latticedb: negative checkpoint interval %v", minInterval),
		}
	}
	if db == nil || db.raw == nil {
		return ErrDatabaseClosed
	}

	return wrapError(db.raw.SetAutoCheckpoint(maxWALFrames, checkpointIntervalMS(minInterval)))
}

// Backup writes a consistent, standalone copy of the database (with no -wal
// sidecar) to destPath while concurrent read queries and read-only
// transactions continue running without blocking.
//
// It returns an error with code ErrorLockTimeout if an active read-write
// transaction is open, ErrorInvalidArg if destPath is empty or resolves to the
// open database file, and ErrorIO if writing the backup failed.
func (db *DB) Backup(destPath string) (BackupStats, error) {
	if db == nil || db.raw == nil {
		return BackupStats{}, ErrDatabaseClosed
	}
	if destPath == "" {
		return BackupStats{}, &Error{
			Code:    ErrorInvalidArg,
			Message: "latticedb: backup destination path must not be empty",
		}
	}

	stats, err := db.raw.Backup(destPath)
	if err != nil {
		return BackupStats{}, wrapError(err)
	}
	duration := time.Duration(math.MaxInt64)
	if stats.DurationNS <= math.MaxInt64 {
		duration = time.Duration(stats.DurationNS)
	}
	return BackupStats{
		BytesCopied:  stats.BytesCopied,
		PagesCopied:  stats.PagesCopied,
		PagesFlushed: stats.PagesFlushed,
		Duration:     duration,
	}, nil
}

// checkpointIntervalMS converts a non-negative interval to whole milliseconds,
// rounding up so the interval is never shorter than asked.
func checkpointIntervalMS(d time.Duration) uint64 {
	ms := uint64(d / time.Millisecond)
	if d%time.Millisecond != 0 {
		ms++
	}
	return ms
}

func (db *DB) CacheClear() error {
	if db == nil || db.raw == nil {
		return ErrDatabaseClosed
	}
	return wrapError(db.raw.CacheClear())
}

func (db *DB) CacheStats() (QueryCacheStats, error) {
	if db == nil || db.raw == nil {
		return QueryCacheStats{}, ErrDatabaseClosed
	}
	stats, err := db.raw.CacheStats()
	if err != nil {
		return QueryCacheStats{}, wrapError(err)
	}
	return QueryCacheStats{
		Entries: stats.Entries,
		Hits:    stats.Hits,
		Misses:  stats.Misses,
	}, nil
}

// CreateNodePropertyIndex creates an explicit equality index for a node
// label/property pair and indexes existing matching nodes.
func (db *DB) CreateNodePropertyIndex(label, property string) error {
	if db == nil || db.raw == nil {
		return ErrDatabaseClosed
	}
	return wrapError(db.raw.CreateNodePropertyIndex(label, property))
}

// DropNodePropertyIndex removes an explicit node property index.
func (db *DB) DropNodePropertyIndex(label, property string) error {
	if db == nil || db.raw == nil {
		return ErrDatabaseClosed
	}
	return wrapError(db.raw.DropNodePropertyIndex(label, property))
}

// CreateNodeFTSIndex declares a full-text index over one node label/property
// pair and indexes the text already stored in that property.
//
// The property holds the text, and only string properties are indexed. Writes
// maintain the index from then on.
//
// A Cypher `d.property @@ "query"` searches the index declared for that label
// and property, and fails when none is declared rather than returning no rows.
func (db *DB) CreateNodeFTSIndex(label, property string, opts ...FTSIndexOptions) error {
	if db == nil || db.raw == nil {
		return ErrDatabaseClosed
	}
	if len(opts) == 0 {
		return wrapError(db.raw.CreateNodeFTSIndex(label, property))
	}
	stemming, splitIDs, trigrams, stopWords, removeAccents, err := opts[0].resolve()
	if err != nil {
		return err
	}
	return wrapError(db.raw.CreateNodeFTSIndexWithOptions(
		label, property, stemming, splitIDs, trigrams, stopWords, removeAccents,
	))
}

// DropNodeFTSIndex removes a declared full-text index and everything it stored.
func (db *DB) DropNodeFTSIndex(label, property string) error {
	if db == nil || db.raw == nil {
		return ErrDatabaseClosed
	}
	return wrapError(db.raw.DropNodeFTSIndex(label, property))
}

// HasNodeFTSIndex reports whether a full-text index is declared for a label and
// property.
func (db *DB) HasNodeFTSIndex(label, property string) (bool, error) {
	if db == nil || db.raw == nil {
		return false, ErrDatabaseClosed
	}
	ok, err := db.raw.HasNodeFTSIndex(label, property)
	return ok, wrapError(err)
}

// CreateNodeVectorIndex declares a scoped HNSW + SQ8/f32 vector index over one
// (label, property) pair.
func (db *DB) CreateNodeVectorIndex(label, property string, dimensions uint16, opts ...VectorIndexOptions) error {
	if db == nil || db.raw == nil {
		return ErrDatabaseClosed
	}
	var opt VectorIndexOptions
	if len(opts) > 0 {
		opt = opts[0]
	}
	return wrapError(db.raw.CreateNodeVectorIndex(label, property, dimensions, uint8(opt.Metric), opt.M, opt.EfConstruction))
}

// DropNodeVectorIndex removes a declared scoped vector index and reclaims its pages.
func (db *DB) DropNodeVectorIndex(label, property string) error {
	if db == nil || db.raw == nil {
		return ErrDatabaseClosed
	}
	return wrapError(db.raw.DropNodeVectorIndex(label, property))
}

// HasNodeVectorIndex reports whether a scoped vector index is declared for label and property.
func (db *DB) HasNodeVectorIndex(label, property string) (bool, error) {
	if db == nil || db.raw == nil {
		return false, ErrDatabaseClosed
	}
	ok, err := db.raw.HasNodeVectorIndex(label, property)
	return ok, wrapError(err)
}

// CreateEdgeFTSIndex declares a full-text index over one relationship
// type/property pair.
//
// A Cypher `-[x:TYPE]->` pattern with `x.property @@ "query"` searches it.
func (db *DB) CreateEdgeFTSIndex(edgeType, property string, opts ...FTSIndexOptions) error {
	if db == nil || db.raw == nil {
		return ErrDatabaseClosed
	}
	if len(opts) == 0 {
		return wrapError(db.raw.CreateEdgeFTSIndex(edgeType, property))
	}
	stemming, splitIDs, trigrams, stopWords, removeAccents, err := opts[0].resolve()
	if err != nil {
		return err
	}
	return wrapError(db.raw.CreateEdgeFTSIndexWithOptions(
		edgeType, property, stemming, splitIDs, trigrams, stopWords, removeAccents,
	))
}

// DropEdgeFTSIndex removes a declared relationship full-text index.
func (db *DB) DropEdgeFTSIndex(edgeType, property string) error {
	if db == nil || db.raw == nil {
		return ErrDatabaseClosed
	}
	return wrapError(db.raw.DropEdgeFTSIndex(edgeType, property))
}

// HasEdgeFTSIndex reports whether an index is declared for this relationship
// type and property.
func (db *DB) HasEdgeFTSIndex(edgeType, property string) (bool, error) {
	if db == nil || db.raw == nil {
		return false, ErrDatabaseClosed
	}
	ok, err := db.raw.HasEdgeFTSIndex(edgeType, property)
	return ok, wrapError(err)
}

// CreateEdgePropertyIndex creates an explicit equality index for an edge
// type/property pair and indexes existing matching edges.
func (db *DB) CreateEdgePropertyIndex(edgeType, property string) error {
	if db == nil || db.raw == nil {
		return ErrDatabaseClosed
	}
	return wrapError(db.raw.CreateEdgePropertyIndex(edgeType, property))
}

// DropEdgePropertyIndex removes an explicit edge property index.
func (db *DB) DropEdgePropertyIndex(edgeType, property string) error {
	if db == nil || db.raw == nil {
		return ErrDatabaseClosed
	}
	return wrapError(db.raw.DropEdgePropertyIndex(edgeType, property))
}

// GetNodesByLabel returns every node id that currently carries label.
// An unknown label is not an error and yields an empty slice.
func (db *DB) GetNodesByLabel(label string) ([]NodeID, error) {
	if db == nil || db.raw == nil {
		return nil, ErrDatabaseClosed
	}

	ids, err := db.raw.GetNodesByLabel(label)
	if err != nil {
		return nil, wrapError(err)
	}

	out := make([]NodeID, len(ids))
	for i, id := range ids {
		out[i] = NodeID(id)
	}
	return out, nil
}

// VectorSearch returns the nearest nodes to vector. It returns
// ErrorUnsupported when the database was created without a vector index.
func (db *DB) VectorSearch(vector []float32, opts VectorSearchOptions) ([]VectorSearchResult, error) {
	if db == nil || db.raw == nil {
		return nil, ErrDatabaseClosed
	}
	if (opts.Label == "") != (opts.Property == "") {
		return nil, &Error{Code: ErrorInvalidArg, Message: "Label and Property must be provided together or both omitted"}
	}
	if opts.Label != "" {
		return db.VectorSearchIndex(opts.Label, opts.Property, vector, opts)
	}
	opts = opts.withDefaults()

	results, err := db.raw.VectorSearch(vector, opts.K, opts.EfSearch)
	if err != nil {
		return nil, wrapVectorError(err, "search vectors")
	}

	out := make([]VectorSearchResult, 0, len(results))
	for _, result := range results {
		out = append(out, VectorSearchResult{
			NodeID:   NodeID(result.NodeID),
			Distance: result.Distance,
		})
	}
	return out, nil
}

// VectorSearchIndex searches one declared scoped (label, property) vector index.
func (db *DB) VectorSearchIndex(label, property string, vector []float32, opts VectorSearchOptions) ([]VectorSearchResult, error) {
	if db == nil || db.raw == nil {
		return nil, ErrDatabaseClosed
	}
	opts = opts.withDefaults()

	results, err := db.raw.VectorSearchIndex(label, property, vector, opts.K, opts.EfSearch)
	if err != nil {
		return nil, wrapError(err)
	}

	out := make([]VectorSearchResult, 0, len(results))
	for _, result := range results {
		out = append(out, VectorSearchResult{
			NodeID:   NodeID(result.NodeID),
			Distance: result.Distance,
		})
	}
	return out, nil
}

// FTSSearch searches one declared full-text index.
//
// It returns an error rather than an empty result when no index is declared for
// this label and property, because a mistyped property name and a query that
// found nothing are different situations.
func (db *DB) FTSSearch(label, property, query string, opts FTSSearchOptions) ([]FTSSearchResult, error) {
	if db == nil || db.raw == nil {
		return nil, ErrDatabaseClosed
	}
	opts = opts.withDefaults()

	results, err := db.raw.FTSSearch(label, property, query, opts.Limit)
	if err != nil {
		return nil, wrapError(err)
	}
	return convertFTSResults(results), nil
}

// FTSSearchFuzzy searches one declared index, tolerating typos in the query.
func (db *DB) FTSSearchFuzzy(label, property, query string, opts FTSSearchOptions) ([]FTSSearchResult, error) {
	if db == nil || db.raw == nil {
		return nil, ErrDatabaseClosed
	}
	opts = opts.withDefaults()

	results, err := db.raw.FTSSearchFuzzy(label, property, query, opts.Limit, opts.MaxDistance, opts.MinTermLength)
	if err != nil {
		return nil, wrapError(err)
	}
	return convertFTSResults(results), nil
}

// VectorSearchFiltered runs a pre-filtered HNSW vector similarity search pushing
// filterProperty == filterValue directly into the index search. Pass "" for
// label and vectorProperty to search the global vector index.
func (db *DB) VectorSearchFiltered(
	label, vectorProperty string,
	vector []float32,
	k uint32,
	efSearch uint16,
	filterProperty string,
	filterValue Value,
) ([]VectorSearchResult, error) {
	if db == nil || db.raw == nil {
		return nil, ErrDatabaseClosed
	}
	results, err := db.raw.VectorSearchFiltered(label, vectorProperty, vector, k, efSearch, filterProperty, filterValue)
	if err != nil {
		if label == "" && vectorProperty == "" {
			return nil, wrapVectorError(err, "search vectors")
		}
		return nil, wrapError(err)
	}
	out := make([]VectorSearchResult, 0, len(results))
	for _, result := range results {
		out = append(out, VectorSearchResult{
			NodeID:   NodeID(result.NodeID),
			Distance: result.Distance,
		})
	}
	return out, nil
}

// FTSSearchFiltered runs a pre-filtered BM25 full-text search pushing
// filterProperty == filterValue directly into posting-list top-K evaluation.
func (db *DB) FTSSearchFiltered(
	label, property, query string,
	limit uint32,
	filterProperty string,
	filterValue Value,
) ([]FTSSearchResult, error) {
	if db == nil || db.raw == nil {
		return nil, ErrDatabaseClosed
	}
	results, err := db.raw.FTSSearchFiltered(label, property, query, limit, filterProperty, filterValue)
	if err != nil {
		return nil, wrapError(err)
	}
	return convertFTSResults(results), nil
}

func (db *DB) ReadStream(stream string, afterSequence uint64, limit uint, timeoutMs uint32) ([]StreamRecord, error) {
	if db == nil || db.raw == nil {
		return nil, ErrDatabaseClosed
	}

	records, err := db.raw.ReadStream(stream, afterSequence, limit, timeoutMs)
	if err != nil {
		return nil, wrapError(err)
	}
	return convertStreamRecords(records), nil
}

func (db *DB) GetStreamOffset(stream, consumer string) (uint64, bool, error) {
	if db == nil || db.raw == nil {
		return 0, false, ErrDatabaseClosed
	}

	offset, ok, err := db.raw.GetStreamOffset(stream, consumer)
	if err != nil {
		return 0, false, wrapError(err)
	}
	return offset, ok, nil
}

// Changes reads graph changefeed records from __lattice_changes: up to limit
// records with a sequence greater than afterSequence, oldest first.
// afterSequence 0 reads from the oldest event held.
//
// When retention or a trim has dropped the events after afterSequence, the
// reader has missed changes and the error matches ErrChangesTrimmed (code
// ErrorNotFound). When the policy is "off" the error has code
// ErrorUnsupported.
func (db *DB) Changes(afterSequence uint64, limit uint, timeoutMs uint32) ([]StreamRecord, error) {
	records, err := db.ReadStream("__lattice_changes", afterSequence, limit, timeoutMs)
	var latticeErr *Error
	if errors.As(err, &latticeErr) {
		switch latticeErr.Code {
		case ErrorNotFound:
			return nil, &Error{Code: ErrorNotFound, Message: fmt.Sprintf(
				"the changefeed no longer holds the events after sequence %d: "+
					"its retention policy or a trim dropped them", afterSequence)}
		case ErrorUnsupported:
			return nil, &Error{Code: ErrorUnsupported, Message: `the changefeed is off (ChangefeedRetention "off")`}
		}
	}
	return records, err
}

// ChangefeedStatus returns the changefeed's retention policy and the events
// it holds.
func (db *DB) ChangefeedStatus() (ChangefeedStatus, error) {
	if db == nil || db.raw == nil {
		return ChangefeedStatus{}, ErrDatabaseClosed
	}
	mode, value, oldest, last, err := db.raw.ChangefeedStatus()
	if err != nil {
		return ChangefeedStatus{}, wrapError(err)
	}
	return ChangefeedStatus{
		Retention:      changefeedRetentionText(mode, value),
		OldestSequence: oldest,
		LastSequence:   last,
	}, nil
}

// TrimChangefeed applies the changefeed's retention policy in full now
// (checkpoints apply it a bounded number of events at a time) and makes that
// durable. It returns the number of events dropped, and an error with code
// ErrorLockTimeout while a write transaction is open.
func (db *DB) TrimChangefeed() (uint64, error) {
	if db == nil || db.raw == nil {
		return 0, ErrDatabaseClosed
	}
	removed, err := db.raw.ChangefeedTrim()
	if err != nil {
		return 0, wrapError(err)
	}
	return removed, nil
}

func (db *DB) PersonalizedPageRank(seeds []NodeID, opts PPROptions) ([]PPRNode, error) {
	weighted := make([]PPRSeed, len(seeds))
	for i, id := range seeds {
		weighted[i] = PPRSeed{NodeID: id, Weight: 1.0}
	}
	return db.PersonalizedPageRankWeighted(weighted, opts)
}

func (db *DB) PersonalizedPageRankWeighted(seeds []PPRSeed, opts PPROptions) ([]PPRNode, error) {
	if db == nil || db.raw == nil {
		return nil, ErrDatabaseClosed
	}
	ids := make([]uint64, len(seeds))
	weights := make([]float64, len(seeds))
	for i, s := range seeds {
		ids[i] = uint64(s.NodeID)
		if s.Weight == 0 {
			weights[i] = 1.0
		} else {
			weights[i] = s.Weight
		}
	}
	rawNodes, err := db.raw.PersonalizedPageRank(
		ids,
		weights,
		opts.Damping,
		opts.Epsilon,
		opts.MaxHops,
		opts.MaxResults,
		opts.PenalizeHubs,
	)
	if err != nil {
		return nil, wrapError(err)
	}
	return convertPPRNodes(rawNodes), nil
}

func (db *DB) RetrieveContext(opts ContextOptions) (ContextResult, error) {
	if db == nil || db.raw == nil {
		return ContextResult{}, ErrDatabaseClosed
	}
	rawRes, err := db.raw.RetrieveContext(toCGOContextOptions(opts))
	if err != nil {
		return ContextResult{}, wrapError(err)
	}
	return convertContextResult(rawRes), nil
}

// Fork creates an instant Copy-on-Write writable in-memory fork of db.
func (db *DB) Fork() (*DB, error) {
	if db == nil || db.raw == nil {
		return nil, ErrDatabaseClosed
	}
	rawFork, err := db.raw.Fork()
	if err != nil {
		return nil, wrapError(err)
	}
	forkOpts := db.options
	forkOpts.Create = false
	forkOpts.ReadOnly = false
	return &DB{
		path:    ":memory:",
		options: forkOpts,
		raw:     rawFork,
	}, nil
}

// DiffJSON returns the raw JSON delta of db relative to base.
func (db *DB) DiffJSON(base *DB) ([]byte, error) {
	if db == nil || db.raw == nil || base == nil || base.raw == nil {
		return nil, ErrDatabaseClosed
	}
	raw, err := db.raw.DiffJSON(base.raw)
	if err != nil {
		return nil, wrapError(err)
	}
	return raw, nil
}

// Diff computes a structured delta of db relative to base.
func (db *DB) Diff(base *DB) (GraphDiff, error) {
	raw, err := db.DiffJSON(base)
	if err != nil {
		return GraphDiff{}, err
	}
	var out GraphDiff
	if len(raw) > 0 {
		if err := json.Unmarshal(raw, &out); err != nil {
			return GraphDiff{}, err
		}
	}
	return out, nil
}

// MergeFork atomically merges committed mutations from fork into db.
func (db *DB) MergeFork(fork *DB) (MergeStats, error) {
	if db == nil || db.raw == nil || fork == nil || fork.raw == nil {
		return MergeStats{}, ErrDatabaseClosed
	}
	stats, err := db.raw.MergeFork(fork.raw)
	if err != nil {
		return MergeStats{}, wrapError(err)
	}
	return MergeStats{
		NodesAdded:    stats.NodesAdded,
		NodesModified: stats.NodesModified,
		NodesDeleted:  stats.NodesDeleted,
		EdgesAdded:    stats.EdgesAdded,
		EdgesModified: stats.EdgesModified,
		EdgesDeleted:  stats.EdgesDeleted,
	}, nil
}

// MetricsJSON returns the raw JSON observability snapshot for db.
func (db *DB) MetricsJSON() ([]byte, error) {
	if db == nil || db.raw == nil {
		return nil, ErrDatabaseClosed
	}
	raw, err := db.raw.MetricsJSON()
	if err != nil {
		return nil, wrapError(err)
	}
	return raw, nil
}

// Metrics returns a parsed JSON observability snapshot for db.
func (db *DB) Metrics() (map[string]any, error) {
	raw, err := db.MetricsJSON()
	if err != nil {
		return nil, err
	}
	var out map[string]any
	if len(raw) > 0 {
		if err := json.Unmarshal(raw, &out); err != nil {
			return nil, err
		}
	}
	return out, nil
}

// MetricsPrometheus exports engine telemetry in Prometheus / OpenMetrics text format.
func (db *DB) MetricsPrometheus() (string, error) {
	if db == nil || db.raw == nil {
		return "", ErrDatabaseClosed
	}
	text, err := db.raw.MetricsPrometheus()
	if err != nil {
		return "", wrapError(err)
	}
	return text, nil
}

// ResetMetrics resets cumulative counters, histograms, and recorded slow queries.
func (db *DB) ResetMetrics() error {
	if db == nil || db.raw == nil {
		return ErrDatabaseClosed
	}
	return wrapError(db.raw.ResetMetrics())
}

// SetSlowQueryThresholdMicros configures the slow-query flight recorder threshold in microseconds (0 captures all).
func (db *DB) SetSlowQueryThresholdMicros(thresholdUS uint64) error {
	if db == nil || db.raw == nil {
		return ErrDatabaseClosed
	}
	return wrapError(db.raw.SetSlowQueryThresholdMicros(thresholdUS))
}

// ClearSlowQueries clears all entries held in the slow-query flight recorder.
func (db *DB) ClearSlowQueries() error {
	if db == nil || db.raw == nil {
		return ErrDatabaseClosed
	}
	return wrapError(db.raw.ClearSlowQueries())
}

// IndexDirectory incrementally indexes a local directory, codebase, or Markdown
// vault into the database knowledge graph (:Document, :Section, :Symbol).
func (db *DB) IndexDirectory(dirPath string, opts ...IndexOptions) (IndexStats, error) {
	if db == nil || db.raw == nil {
		return IndexStats{}, ErrDatabaseClosed
	}
	var opt IndexOptions
	if len(opts) > 0 {
		opt = opts[0]
	}
	raw, err := db.raw.IndexDirectory(dirPath, cgobridge.IndexOptions{
		MaxFileBytes:        opt.MaxFileBytes,
		ChunkMaxChars:       opt.ChunkMaxChars,
		EmbedModel:          opt.EmbedModel,
		HashEmbedDims:       opt.HashEmbedDims,
		DisablePruneDeleted: opt.DisablePruneDeleted,
		DisableGitignore:    opt.DisableGitignore,
		UseHashEmbed:        opt.UseHashEmbed,
		UseLocalEmbed:       opt.UseLocalEmbed,
	})
	if err != nil {
		return IndexStats{}, wrapError(err)
	}
	return IndexStats{
		FilesScanned:       raw.FilesScanned,
		FilesAdded:         raw.FilesAdded,
		FilesUpdated:       raw.FilesUpdated,
		FilesUnchanged:     raw.FilesUnchanged,
		FilesDeleted:       raw.FilesDeleted,
		FilesSkipped:       raw.FilesSkipped,
		SectionsCreated:    raw.SectionsCreated,
		SymbolsCreated:     raw.SymbolsCreated,
		LinksCreated:       raw.LinksCreated,
		EmbeddingsComputed: raw.EmbeddingsComputed,
		DurationNS:         raw.DurationNS,
	}, nil
}

// RefreshHierarchy materializes or incrementally refreshes the multi-level
// Leiden :Community hierarchy used by Global GraphRAG context retrieval.
func (db *DB) RefreshHierarchy(opts *HierarchyOptions) (HierarchyStats, error) {
	if db == nil || db.raw == nil {
		return HierarchyStats{}, ErrDatabaseClosed
	}
	var rawOpts *cgobridge.HierarchyOptions
	if opts != nil {
		rawOpts = &cgobridge.HierarchyOptions{
			Levels:             opts.Levels,
			BaseResolution:     opts.BaseResolution,
			ResolutionScale:    opts.ResolutionScale,
			Label:              opts.Label,
			RelationshipType:   opts.RelationshipType,
			SummaryMaxEntities: opts.SummaryMaxEntities,
			DisableIncremental: opts.DisableIncremental,
		}
	}
	raw, err := db.raw.RefreshHierarchy(rawOpts)
	if err != nil {
		return HierarchyStats{}, wrapError(err)
	}
	return HierarchyStats{
		LevelsBuilt:          raw.LevelsBuilt,
		CommunitiesCreated:   raw.CommunitiesCreated,
		CommunitiesUpdated:   raw.CommunitiesUpdated,
		CommunitiesUnchanged: raw.CommunitiesUnchanged,
		CommunitiesRemoved:   raw.CommunitiesRemoved,
		Modularity:           raw.Modularity,
	}, nil
}

// SetCommunitySummary attaches a custom thematic summary to a :Community node,
// clearing dirty=false and stamping summarized_at.
func (db *DB) SetCommunitySummary(communityNodeID NodeID, summary string) error {
	if db == nil || db.raw == nil {
		return ErrDatabaseClosed
	}
	return wrapError(db.raw.SetCommunitySummary(uint64(communityNodeID), summary))
}

// SnapshotManifest quiesces committed WAL state and exports the database's
// compact LSM1 block-digest manifest (works for both plaintext .ltdb and
// encrypted LENC vaults).
func (db *DB) SnapshotManifest() ([]byte, error) {
	if db == nil || db.raw == nil {
		return nil, ErrDatabaseClosed
	}
	out, err := db.raw.SnapshotManifest()
	if err != nil {
		return nil, wrapError(err)
	}
	return out, nil
}

// SnapshotDiff quiesces committed WAL state and exports an LSD1 page delta
// relative to baseManifest. Pass nil or an empty slice for baseManifest to
// export a self-contained bootstrap LSD1 delta.
func (db *DB) SnapshotDiff(baseManifest []byte) ([]byte, error) {
	if db == nil || db.raw == nil {
		return nil, ErrDatabaseClosed
	}
	out, err := db.raw.SnapshotDiff(baseManifest)
	if err != nil {
		return nil, wrapError(err)
	}
	return out, nil
}

// SnapshotManifestBytes computes an LSM1 block-digest manifest from raw
// database snapshot bytes (plaintext .ltdb or zero-knowledge LENC ciphertext).
func SnapshotManifestBytes(dbBytes []byte) ([]byte, error) {
	out, err := cgobridge.SnapshotManifestBytes(dbBytes)
	if err != nil {
		return nil, wrapError(err)
	}
	return out, nil
}

// SnapshotDiffBytes computes an LSD1 binary page delta for targetBytes relative
// to baseManifest (or a self-contained bootstrap LSD1 delta when baseManifest
// is nil or empty).
func SnapshotDiffBytes(targetBytes, baseManifest []byte) ([]byte, error) {
	out, err := cgobridge.SnapshotDiffBytes(targetBytes, baseManifest)
	if err != nil {
		return nil, wrapError(err)
	}
	return out, nil
}

// SnapshotApplyBytes applies an LSD1 binary page delta onto baseBytes (which
// may be nil or empty for bootstrap deltas) and verifies the resulting target
// image's full-file CRC32C checksum byte-for-byte.
func SnapshotApplyBytes(baseBytes, deltaBytes []byte) ([]byte, error) {
	out, err := cgobridge.SnapshotApplyBytes(baseBytes, deltaBytes)
	if err != nil {
		return nil, wrapError(err)
	}
	return out, nil
}

// SnapshotInspectDelta validates an LSD1 delta's CRC32C trailer and returns its
// structural metadata without requiring the base snapshot or encryption key.
func SnapshotInspectDelta(deltaBytes []byte) (SnapshotDeltaInfo, error) {
	raw, err := cgobridge.SnapshotInspectDelta(deltaBytes)
	if err != nil {
		return SnapshotDeltaInfo{}, wrapError(err)
	}
	return SnapshotDeltaInfo{
		IsEncrypted:          raw.IsEncrypted,
		IsBootstrap:          raw.IsBootstrap,
		HeaderSize:           raw.HeaderSize,
		BlockSize:            raw.BlockSize,
		BaseBlocks:           raw.BaseBlocks,
		TargetBlocks:         raw.TargetBlocks,
		ChangedBlocks:        raw.ChangedBlocks,
		UnchangedBlocks:      raw.UnchangedBlocks,
		DBID:                 raw.DBID,
		DeltaBytes:           raw.DeltaBytes,
		TargetFileBytes:      raw.TargetFileBytes,
		ExpectedTargetCRC32C: raw.ExpectedTargetCRC32C,
		DeltaCRC32C:          raw.DeltaCRC32C,
		SavingsRatio:         raw.SavingsRatio,
	}, nil
}

func toCGOContextOptions(opts ContextOptions) cgobridge.ContextOptions {
	seeds := make([]uint64, len(opts.Seeds))
	for i, id := range opts.Seeds {
		seeds[i] = uint64(id)
	}
	penalize := true
	if opts.DisableHubPenalty {
		penalize = false
	}
	hasAsOf := opts.AsOfMS != nil
	var asOf int64
	if hasAsOf {
		asOf = *opts.AsOfMS
	}
	hasRef := opts.ReferenceTimeMS != nil
	var refTime int64
	if hasRef {
		refTime = *opts.ReferenceTimeMS
	}
	hasWinStart := opts.WindowStartMS != nil
	var winStart int64
	if hasWinStart {
		winStart = *opts.WindowStartMS
	}
	hasWinEnd := opts.WindowEndMS != nil
	var winEnd int64
	if hasWinEnd {
		winEnd = *opts.WindowEndMS
	}
	return cgobridge.ContextOptions{
		Query:              opts.Query,
		QueryVector:        opts.QueryVector,
		Seeds:              seeds,
		FTSLabel:           opts.FTSLabel,
		FTSProperty:        opts.FTSProperty,
		VectorLabel:        opts.VectorLabel,
		VectorProperty:     opts.VectorProperty,
		UseHashEmbed:       opts.UseHashEmbed,
		Damping:            opts.Damping,
		Epsilon:            opts.Epsilon,
		MaxHops:            opts.MaxHops,
		MaxNodes:           opts.MaxNodes,
		MaxTokens:          opts.MaxTokens,
		PenalizeHubs:       penalize,
		ActiveOnly:         opts.ActiveOnly,
		HasAsOfMS:          hasAsOf,
		AsOfMS:             asOf,
		RecencyHalfLifeMS:  opts.RecencyHalfLifeMS,
		HasReferenceTimeMS: hasRef,
		ReferenceTimeMS:    refTime,
		RecencyProperty:    opts.RecencyProperty,
		ImportanceProperty: opts.ImportanceProperty,
		ImportanceWeight:   opts.ImportanceWeight,
		UseLocalEmbed:      opts.UseLocalEmbed,
		EmbedModel:         opts.EmbedModel,
		UseLocalRerank:     opts.UseLocalRerank,
		RerankModel:        opts.RerankModel,
		RerankProperty:     opts.RerankProperty,
		HasWindowStart:     hasWinStart,
		WindowStartMS:      winStart,
		HasWindowEnd:       hasWinEnd,
		WindowEndMS:        winEnd,
		WindowStrict:       opts.WindowStrict,
		FilterProperty:     opts.FilterProperty,
		FilterValue:        opts.FilterValue,
	}
}

func convertPPRNodes(raw []cgobridge.PPRNode) []PPRNode {
	out := make([]PPRNode, 0, len(raw))
	for _, r := range raw {
		out = append(out, PPRNode{
			NodeID: NodeID(r.NodeID),
			Score:  r.Score,
			Hop:    r.Hop,
			IsSeed: r.IsSeed,
		})
	}
	return out
}

func convertContextResult(raw cgobridge.ContextResult) ContextResult {
	nodes := make([]ContextNode, 0, len(raw.Nodes))
	for _, n := range raw.Nodes {
		nodes = append(nodes, ContextNode{
			ID:         NodeID(n.ID),
			Score:      n.Score,
			Hop:        n.Hop,
			IsSeed:     n.IsSeed,
			Labels:     n.Labels,
			Properties: n.Properties,
		})
	}
	edges := make([]ContextEdge, 0, len(raw.Edges))
	for _, e := range raw.Edges {
		edges = append(edges, ContextEdge{
			ID:         EdgeID(e.ID),
			SourceID:   NodeID(e.SourceID),
			TargetID:   NodeID(e.TargetID),
			Type:       e.Type,
			Properties: e.Properties,
		})
	}
	return ContextResult{
		Nodes:           nodes,
		Edges:           edges,
		Text:            raw.Text,
		EstimatedTokens: raw.EstimatedTokens,
		Truncated:       raw.Truncated,
	}
}

func convertFTSResults(results []cgobridge.FTSSearchResult) []FTSSearchResult {
	out := make([]FTSSearchResult, 0, len(results))
	for _, result := range results {
		out = append(out, FTSSearchResult{
			NodeID: NodeID(result.NodeID),
			Score:  result.Score,
		})
	}
	return out
}

func convertStreamRecords(records []cgobridge.StreamRecord) []StreamRecord {
	out := make([]StreamRecord, 0, len(records))
	for _, record := range records {
		out = append(out, StreamRecord{
			Sequence: record.Sequence,
			Kind:     record.Kind,
			Payload:  record.Payload,
		})
	}
	return out
}

// ReadSpan streams [sliceOffset .. sliceOffset + maxLen) within span without loading untouched chunks.
// Pass math.MaxUint32 for maxLen to read the remainder of the span from sliceOffset.
func (db *DB) ReadSpan(span Span, sliceOffset, maxLen uint32) ([]byte, error) {
	if db == nil || db.raw == nil {
		return nil, ErrDatabaseClosed
	}
	data, _, err := db.raw.ReadSpan(span, sliceOffset, maxLen)
	if err != nil {
		return nil, wrapError(err)
	}
	return data, nil
}

// ReadSpanText streams a UTF-8 slice of span without loading untouched chunks.
func (db *DB) ReadSpanText(span Span, sliceOffset, maxLen uint32) (string, error) {
	data, err := db.ReadSpan(span, sliceOffset, maxLen)
	if err != nil {
		return "", err
	}
	return string(data), nil
}

// BlobsGC repacks fragmented (<50% live) packed small-blob chunks without rewriting graph records.
func (db *DB) BlobsGC() (BlobsGCStats, error) {
	if db == nil || db.raw == nil {
		return BlobsGCStats{}, ErrDatabaseClosed
	}
	raw, err := db.raw.BlobsGC()
	if err != nil {
		return BlobsGCStats{}, wrapError(err)
	}
	return BlobsGCStats{
		ChunksCompacted: raw.ChunksCompacted,
		BytesReclaimed:  raw.BytesReclaimed,
	}, nil
}
