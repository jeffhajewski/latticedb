package latticedb

import (
	"encoding/hex"
	"fmt"
	"time"

	cgobridge "github.com/jeffhajewski/latticedb/bindings/go/internal/cgo"
)

type Value = any

type NodeID uint64
type EdgeID uint64

type OpenOptions struct {
	Create   bool
	ReadOnly bool
	// CacheSizeMB is the page cache size. Zero leaves it to the
	// LATTICE_BUFFER_POOL_MB environment variable if it is set, else 100; a
	// size set here wins over the variable.
	CacheSizeMB uint32
	PageSize    uint32
	// EnableWAL logs every commit so it survives a crash. The normalized default
	// is true. Transactions work either way.
	EnableWAL bool
	// DisableWAL explicitly opens without the log. It exists because Go bool
	// fields cannot distinguish an omitted EnableWAL from EnableWAL=false.
	DisableWAL bool
	// EnableAdjacencyCache is accepted for compatibility. Queries and the other
	// methods here read edges from storage either way, so it does not change
	// their speed or results.
	EnableAdjacencyCache bool
	// EnableVectors creates a vector index if the database has none. A database
	// that already has one opens with it whatever this says.
	EnableVectors bool
	// Deprecated: use EnableVectors.
	EnableVector bool
	// VectorDimensions applies when EnableVectors is set. It must match the
	// index the file records, if it has one, or Open returns
	// ErrorConfigMismatch. 0 means the file's: it opens a database that has an
	// index, whatever its size, and returns ErrorInvalidArg where an index
	// would have to be created, so creating one needs VectorDimensions set.
	VectorDimensions uint16
	// DisableLock opens without taking a lock on the file. A locked database
	// normally refuses a second process, which is what stops two of them
	// corrupting it; this exists for filesystems where locking does not work, and
	// it does not make concurrent access safe.
	//
	// It is phrased as a negative for the same reason as DisableWAL: a Go bool
	// cannot tell an omitted field from a deliberate false, and locking has to
	// stay on when the caller says nothing.
	DisableLock bool
	// SyncMode sets when a commit waits for the disk. The zero value uses the
	// LATTICE_SYNC_MODE environment variable, else SyncModeFull.
	SyncMode SyncMode
	// FullFsync sets, on macOS, whether syncs ask the drive to flush its cache
	// (F_FULLFSYNC). No effect elsewhere. The zero value uses the
	// LATTICE_FULL_FSYNC environment variable, else off.
	FullFsync FullFsync
	// VectorMetric is how a new vector index measures distance. The zero value
	// means the file's metric, or cosine for a new index.
	VectorMetric VectorMetric
	// VectorM is HNSW connections per node for a new index, 2..32. 0 means the
	// file's, or 16.
	VectorM uint16
	// VectorEfConstruction is the HNSW candidate list size while building a new
	// index, 1..4096. 0 means the file's, or 200.
	VectorEfConstruction uint16
	// ChangefeedRetention is how much of the changefeed (see DB.Changes) to
	// keep: "all", "off", "last:<events>" or "age:<duration>" with a duration
	// such as "500ms", "90s", "30m", "12h" or "7d". The file records its
	// policy. The empty string keeps the file's, which is "all" unless
	// something set another (for a new database, the
	// LATTICE_CHANGEFEED_RETENTION environment variable). A value set here
	// replaces the file's policy when the database is opened for writing; a
	// read-only open never changes it. Retention drops the oldest events at
	// checkpoints; DB.TrimChangefeed applies it at once.
	ChangefeedRetention string
	// EncryptionKey is an arbitrary secret or passphrase enabling
	// XChaCha20-Poly1305 AEAD encrypted-at-rest database vaults (covering the
	// main database file, -wal, -journal, and online backups). When empty and
	// path is not ":memory:", Open falls back to LATTICE_ENCRYPTION_KEY if set.
	EncryptionKey string
}

// SyncMode sets when a commit waits for the disk.
type SyncMode uint8

const (
	// SyncModeDefault uses LATTICE_SYNC_MODE from the environment, else full.
	SyncModeDefault SyncMode = 0
	// SyncModeFull syncs the log on every commit: a commit that has returned
	// survives a power cut.
	SyncModeFull SyncMode = 1
	// SyncModeNormal hands the commit to the operating system and returns. It
	// survives the process being killed; a power cut or OS crash can lose the
	// most recent commits, and the database stays consistent.
	SyncModeNormal SyncMode = 2
)

// FullFsync sets whether syncs use F_FULLFSYNC on macOS.
type FullFsync uint8

const (
	// FullFsyncDefault uses LATTICE_FULL_FSYNC from the environment, else off.
	FullFsyncDefault FullFsync = 0
	FullFsyncOff     FullFsync = 1
	FullFsyncOn      FullFsync = 2
)

// VectorMetric is how a vector index measures distance. Search results are
// ordered by it, smallest first. The database file records it; once an index
// exists, a different metric is ErrorConfigMismatch.
type VectorMetric uint8

const (
	// VectorMetricDefault means the file's metric, or cosine for a new index.
	VectorMetricDefault VectorMetric = 0
	// VectorMetricCosine is 1 - cos(a, b). Vectors are stored scaled to unit length.
	VectorMetricCosine VectorMetric = 1
	// VectorMetricEuclidean is the L2 distance. Vectors are stored as given.
	VectorMetricEuclidean VectorMetric = 2
	// VectorMetricDotProduct is the negative dot product. Vectors are stored as given.
	VectorMetricDotProduct VectorMetric = 3
)

// CheckpointMode is how DB.Checkpoint folds the log (the -wal file) into the
// database file.
type CheckpointMode int

const (
	// CheckpointPassive writes the changed pages unless one is in use, in which
	// case it writes nothing and reports 0 pages. It leaves the log in place.
	CheckpointPassive CheckpointMode = 0
	// CheckpointFull writes every changed page and leaves the log in place, so
	// anything reading it keeps its position.
	CheckpointFull CheckpointMode = 1
	// CheckpointTruncate does what CheckpointFull does and then empties the log.
	// It is the only mode that bounds the log's size, and what automatic
	// checkpoints use.
	CheckpointTruncate CheckpointMode = 2
)

func (m CheckpointMode) String() string {
	switch m {
	case CheckpointPassive:
		return "passive"
	case CheckpointFull:
		return "full"
	case CheckpointTruncate:
		return "truncate"
	default:
		return fmt.Sprintf("CheckpointMode(%d)", int(m))
	}
}

// CheckpointStats reports what a checkpoint did.
type CheckpointStats struct {
	// PagesFlushed is the number of pages written into the database file.
	PagesFlushed uint32
	// Duration is how long the checkpoint took.
	Duration time.Duration
	// CheckpointLSN is the log position the database file now holds.
	CheckpointLSN uint64
	// WALTruncated reports whether the log was emptied.
	WALTruncated bool
}

// BackupStats reports what an online hot backup did.
type BackupStats struct {
	// BytesCopied is the total size in bytes of the standalone destination file.
	BytesCopied uint64
	// PagesCopied is the number of pages written to the destination file.
	PagesCopied uint32
	// PagesFlushed is the number of pages flushed while quiescing the source database.
	PagesFlushed uint32
	// Duration is how long the backup took.
	Duration time.Duration
}

type CreateNodeOptions struct {
	Labels     []string
	Properties map[string]Value
}

type CreateEdgeOptions struct {
	Properties map[string]Value
}

type Node struct {
	ID         NodeID
	Labels     []string
	Properties map[string]Value
}

type Edge struct {
	ID         EdgeID
	SourceID   NodeID
	TargetID   NodeID
	Type       string
	Properties map[string]Value
}

type QueryResult struct {
	Columns []string
	Rows    []map[string]Value
}

type QueryCacheStats struct {
	Entries uint32
	Hits    uint64
	Misses  uint64
}

type VectorIndexOptions struct {
	Metric         VectorMetric
	M              uint16
	EfConstruction uint16
}

type VectorSearchOptions struct {
	K        uint32
	EfSearch uint16
	Label    string
	Property string
}

type FTSSearchOptions struct {
	Limit         uint32
	MaxDistance   uint32
	MinTermLength uint32
}

type VectorSearchResult struct {
	NodeID   NodeID
	Distance float32
}

type FTSSearchResult struct {
	NodeID NodeID
	Score  float32
}

type StreamRecord struct {
	Sequence uint64
	Kind     string
	Payload  Value
}

// Deprecated: use package github.com/jeffhajewski/latticedb/bindings/go/embedding.
type EmbeddingAPIFormat int

const (
	EmbeddingAPIFormatOllama EmbeddingAPIFormat = EmbeddingAPIFormat(cgobridge.EmbeddingAPIFormatOllama)
	EmbeddingAPIFormatOpenAI EmbeddingAPIFormat = EmbeddingAPIFormat(cgobridge.EmbeddingAPIFormatOpenAI)
)

// Deprecated: use package github.com/jeffhajewski/latticedb/bindings/go/embedding.
type EmbeddingConfig struct {
	// Endpoint is the full URL each request is POSTed to; nothing is
	// appended to it. For Ollama, "http://localhost:11434/api/embeddings";
	// for OpenAI, "https://api.openai.com/v1/embeddings".
	Endpoint  string
	Model     string
	APIFormat EmbeddingAPIFormat
	APIKey    string
	TimeoutMS uint32
}

func (o OpenOptions) withDefaults() OpenOptions {
	if o.PageSize == 0 {
		o.PageSize = 4096
	}
	if o.DisableWAL {
		o.EnableWAL = false
	} else {
		o.EnableWAL = true
	}
	return o
}

func (o OpenOptions) vectorsEnabled() bool {
	return o.EnableVectors || o.EnableVector
}

func (o VectorSearchOptions) withDefaults() VectorSearchOptions {
	if o.K == 0 {
		o.K = 10
	}
	return o
}

func (o FTSSearchOptions) withDefaults() FTSSearchOptions {
	if o.Limit == 0 {
		o.Limit = 10
	}
	return o
}

type PPRSeed struct {
	NodeID NodeID
	Weight float64
}

type PPROptions struct {
	Damping      float64
	Epsilon      float64
	MaxHops      uint16
	MaxResults   uint32
	PenalizeHubs bool
}

type PPRNode struct {
	NodeID NodeID
	Score  float64
	Hop    uint16
	IsSeed bool
}

type ContextOptions struct {
	Query              string
	QueryVector        []float32
	Seeds              []NodeID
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
	DisableHubPenalty  bool
	ActiveOnly         bool
	AsOfMS             *int64
	RecencyHalfLifeMS  uint64
	ReferenceTimeMS    *int64
	RecencyProperty    string
	ImportanceProperty string
	ImportanceWeight   float64
	UseLocalEmbed      bool
	EmbedModel         string
	UseLocalRerank     bool
	RerankModel        string
	RerankProperty     string
	WindowStartMS      *int64
	WindowEndMS        *int64
	WindowStrict       bool
	FilterProperty     string
	FilterValue        Value
}

type UpsertNodeResult struct {
	NodeID  NodeID
	Created bool
}

type TemporalEdgeOptions struct {
	SourceID                  NodeID
	TargetID                  NodeID
	EdgeType                  string
	ValidFromMS               int64
	Properties                map[string]Value
	DisableSupersedeActive    bool
	DisableCoalesceSameTarget bool
	ValidFromKey              string
	ValidToKey                string
}

type TemporalEdgeResult struct {
	EdgeID          EdgeID
	SupersededCount uint32
}

// ForgetMode selects how Tx.ForgetClosure invalidates nodes in a provenance closure.
type ForgetMode uint8

const (
	// ForgetTombstone (the default zero value) scrubs vectors and properties
	// (except PreserveProperty), removes RemoveLabels, and marks nodes with
	// deleted=true while preserving graph topology for auditability.
	ForgetTombstone ForgetMode = 0
	// ForgetHardDelete detaches and deletes every node in the provenance closure.
	ForgetHardDelete ForgetMode = 1

	ForgetModeTombstone  ForgetMode = ForgetTombstone
	ForgetModeHardDelete ForgetMode = ForgetHardDelete
)

type ForgetClosureOptions struct {
	Mode                         ForgetMode
	ChildEdgeTypes               []string
	UseCustomChildEdgeTypes      bool
	ProvenanceEdgeTypes          []string
	UseCustomProvenanceEdgeTypes bool
	PreserveProperty             string
	RemoveLabels                 []string
	TimestampMS                  *int64
}

type ForgetClosureStats struct {
	RootsProcessed  uint32
	DerivedAffected uint32
}

type BatchEdgeSpec struct {
	SourceID   NodeID
	TargetID   NodeID
	Type       string
	Properties map[string]Value
}

type EntityMatchKind string

const (
	EntityMatchNone     EntityMatchKind = "none"
	EntityMatchExact    EntityMatchKind = "exact"
	EntityMatchAlias    EntityMatchKind = "alias"
	EntityMatchFuzzy    EntityMatchKind = "fuzzy"
	EntityMatchSemantic EntityMatchKind = "semantic"
	EntityMatchCreated  EntityMatchKind = "created"
)

type ResolveEntityOptions struct {
	Label             string
	Name              string
	NameProperty      string
	AliasesProperty   string
	DisableAliases    bool
	VectorProperty    string
	QueryVector       []float32
	UseLocalEmbed     bool
	EmbedModel        string
	MaxEditDistance   uint32
	DisableFuzzy      bool
	MaxVectorDistance float32
	UseHashEmbed      bool
	CreateIfMissing   *bool
	RecordAlias       *bool
}

type ResolveEntityResult struct {
	Found      bool
	Created    bool
	NodeID     NodeID
	MatchKind  EntityMatchKind
	Confidence float64
}

type ContextNode struct {
	ID         NodeID
	Score      float64
	Hop        uint16
	IsSeed     bool
	Labels     []string
	Properties map[string]Value
}

type ContextEdge struct {
	ID         EdgeID
	SourceID   NodeID
	TargetID   NodeID
	Type       string
	Properties map[string]Value
}

type ContextResult struct {
	Nodes           []ContextNode
	Edges           []ContextEdge
	Text            string
	EstimatedTokens uint32
	Truncated       bool
}

type MergeStats struct {
	NodesAdded    uint64 `json:"nodes_added"`
	NodesModified uint64 `json:"nodes_modified"`
	NodesDeleted  uint64 `json:"nodes_deleted"`
	EdgesAdded    uint64 `json:"edges_added"`
	EdgesModified uint64 `json:"edges_modified"`
	EdgesDeleted  uint64 `json:"edges_deleted"`
}

type GraphDiff struct {
	IsEmpty       bool             `json:"is_empty"`
	Summary       MergeStats       `json:"summary"`
	NodesAdded    []map[string]any `json:"nodes_added"`
	NodesModified []map[string]any `json:"nodes_modified"`
	NodesDeleted  []map[string]any `json:"nodes_deleted"`
	EdgesAdded    []map[string]any `json:"edges_added"`
	EdgesModified []map[string]any `json:"edges_modified"`
	EdgesDeleted  []map[string]any `json:"edges_deleted"`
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

func (i SnapshotDeltaInfo) DBIDHex() string {
	return hex.EncodeToString(i.DBID[:])
}

// Span is a 16-byte zero-copy slice handle into a content-addressed immutable blob.
type Span = cgobridge.Span

// BlobsGCStats summarizes fragmented chunk compaction performed by DB.BlobsGC.
type BlobsGCStats struct {
	ChunksCompacted uint64
	BytesReclaimed  uint64
}

// FTSIndexOptions configures tokenization, Porter stemming, compound identifier
// splitting, and 3-byte trigram substring postings when declaring an FTS index.
type FTSIndexOptions struct {
	// Preset applies a named analyzer profile ("code" enables Trigrams;
	// "prose", "default", or "" leaves Trigrams false).
	Preset string
	// Stemming enables Porter stemming (nil defaults to true).
	Stemming *bool
	// SplitIdentifiers splits snake_case, camelCase, and multi-letter/digit tokens (nil defaults to true).
	SplitIdentifiers *bool
	// Trigrams indexes 3-byte positionless substring postings + plain-term fallback.
	Trigrams *bool
	// StopWords filters common English stop words (nil defaults to true).
	StopWords *bool
	// RemoveAccents folds Latin accents, e.g. café -> cafe (nil defaults to true).
	RemoveAccents *bool
}

// CodeFTSIndexOptions returns an FTSIndexOptions preset with Porter stemming,
// identifier sub-tokenization, and 3-byte trigram substring postings enabled.
func CodeFTSIndexOptions() FTSIndexOptions {
	return FTSIndexOptions{Preset: "code"}
}

func (o FTSIndexOptions) resolve() (stemming, splitIdentifiers, trigrams, stopWords, removeAccents bool, err error) {
	defaultTrigrams := false
	switch o.Preset {
	case "", "default", "prose":
		defaultTrigrams = false
	case "code":
		defaultTrigrams = true
	default:
		return false, false, false, false, false, &Error{
			Code:    ErrorInvalidArg,
			Message: "unknown FTS preset: expected \"default\", \"prose\", or \"code\"",
		}
	}
	stemming = true
	if o.Stemming != nil {
		stemming = *o.Stemming
	}
	splitIdentifiers = true
	if o.SplitIdentifiers != nil {
		splitIdentifiers = *o.SplitIdentifiers
	}
	trigrams = defaultTrigrams
	if o.Trigrams != nil {
		trigrams = *o.Trigrams
	}
	stopWords = true
	if o.StopWords != nil {
		stopWords = *o.StopWords
	}
	removeAccents = true
	if o.RemoveAccents != nil {
		removeAccents = *o.RemoveAccents
	}
	return stemming, splitIdentifiers, trigrams, stopWords, removeAccents, nil
}
