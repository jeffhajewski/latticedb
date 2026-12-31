/**
 * Lattice: Embedded Knowledge Graph Database
 *
 * A single-file knowledge graph database for AI/RAG applications.
 * Combines property graph storage, HNSW vector search, and BM25 full-text search.
 *
 * This is the stable C API. All language bindings wrap this interface.
 */

#ifndef LATTICE_H
#define LATTICE_H

#include <stddef.h>
#include <stdint.h>
#include <stdbool.h>

#ifdef __cplusplus
extern "C" {
#endif

/* Version information */
#define LATTICE_VERSION "0.25.0"
#define LATTICE_VERSION_MAJOR 0
#define LATTICE_VERSION_MINOR 25
#define LATTICE_VERSION_PATCH 0

/* Opaque handle types */
typedef struct lattice_database lattice_database;
typedef struct lattice_txn lattice_txn;
typedef struct lattice_query lattice_query;
typedef struct lattice_result lattice_result;
typedef struct lattice_packed_result lattice_packed_result;
typedef struct lattice_vector_result lattice_vector_result;
typedef struct lattice_fts_result lattice_fts_result;
typedef struct lattice_edge_result lattice_edge_result;
typedef struct lattice_stream_batch lattice_stream_batch;
typedef struct lattice_ppr_result lattice_ppr_result;
typedef struct lattice_context_result lattice_context_result;

/* ID types */
typedef uint64_t lattice_node_id;
typedef uint64_t lattice_edge_id;

/* Error codes */
typedef enum {
    LATTICE_OK = 0,
    /* A failure that none of the codes below describes. Every function
     * returns the specific code when there is one. */
    LATTICE_ERROR = -1,
    LATTICE_ERROR_IO = -2,
    LATTICE_ERROR_CORRUPTION = -3,
    LATTICE_ERROR_NOT_FOUND = -4,
    LATTICE_ERROR_ALREADY_EXISTS = -5,
    LATTICE_ERROR_INVALID_ARG = -6,
    LATTICE_ERROR_TXN_ABORTED = -7,
    LATTICE_ERROR_LOCK_TIMEOUT = -8,
    LATTICE_ERROR_READ_ONLY = -9,
    LATTICE_ERROR_FULL = -10,
    /* The database file, or its write-ahead log, was written by a newer
     * release in a format this one cannot read (the header's
     * min_reader_version, or the log's version, is above what this release
     * knows). Read-only opens are refused too. Nothing was written. */
    LATTICE_ERROR_VERSION_MISMATCH = -11,
    LATTICE_ERROR_CHECKSUM = -12,
    LATTICE_ERROR_OUT_OF_MEMORY = -13,
    LATTICE_ERROR_UNSUPPORTED = -14,
    LATTICE_ERROR_VALUE_TOO_LARGE = -15,
    /* Another process holds the database. Distinct from LATTICE_ERROR_LOCK_TIMEOUT,
     * which reports a second writer inside this process. */
    LATTICE_ERROR_DATABASE_LOCKED = -16,
    /* lattice_node_delete was asked to delete a node that still has
     * relationships. lattice_node_detach_delete removes them with it. */
    LATTICE_ERROR_HAS_RELATIONSHIPS = -17,
    /* The open options contradict the vector index configuration the database
     * file records: a different vector_dimensions, vector_metric, vector_m or
     * vector_ef_construction. Nothing was read with the wrong configuration. */
    LATTICE_ERROR_CONFIG_MISMATCH = -18,
    /* The database file was written by a newer release that does not allow
     * this one to write it (its header's min_writer_version is above this
     * release's format version). It opens read-only. Nothing was written. */
    LATTICE_ERROR_NEEDS_NEWER_WRITER = -19
} lattice_error;

/* Transaction modes */
typedef enum {
    LATTICE_TXN_READ_ONLY = 0,
    LATTICE_TXN_READ_WRITE = 1
} lattice_txn_mode;

/* Value types. */
typedef enum {
    LATTICE_VALUE_NULL = 0,
    LATTICE_VALUE_BOOL = 1,
    LATTICE_VALUE_INT = 2,
    LATTICE_VALUE_FLOAT = 3,
    LATTICE_VALUE_STRING = 4,
    LATTICE_VALUE_BYTES = 5,
    LATTICE_VALUE_VECTOR = 6,
    LATTICE_VALUE_LIST = 7,
    LATTICE_VALUE_MAP = 8,
    LATTICE_VALUE_SPAN = 9
} lattice_value_type;

/* 16-byte slice handle into a content-addressed immutable blob (`BLOBS` B+Tree).
 * Preserves sizeof(lattice_value) == 24 on 64-bit platforms. */
typedef struct {
    uint64_t blob_id;
    uint32_t offset;
    uint32_t length;
} lattice_span;

typedef struct lattice_value lattice_value;
typedef struct lattice_list lattice_list;
typedef struct lattice_map_entry lattice_map_entry;
typedef struct lattice_map lattice_map;

/* Recursive list container for nested values. */
struct lattice_list {
    lattice_value* items; /* nullable when len == 0 */
    size_t len;
};

/* Recursive map container for nested values. */
struct lattice_map {
    lattice_map_entry* entries; /* nullable when len == 0 */
    size_t len;
};

/* Property value. LIST and MAP use pointer-indirected containers so values can
 * nest recursively. */
struct lattice_value {
    lattice_value_type type;
    union {
        bool bool_val;
        int64_t int_val;
        double float_val;
        struct {
            const char* ptr;
            size_t len;
        } string_val;
        struct {
            const uint8_t* ptr;
            size_t len;
        } bytes_val;
        struct {
            const float* ptr;
            uint32_t dimensions;
        } vector_val;
        lattice_list* list_val;
        lattice_map* map_val;
        lattice_span span_val;
    } data;
};

/* A single map entry (key/value pair) for nested values. */
struct lattice_map_entry {
    const char* key; /* nullable when key_len == 0 */
    size_t key_len;
    lattice_value value;
};

/* Open options
 *
 * cache_size_mb, in every version: a size set here wins over the
 * LATTICE_BUFFER_POOL_MB environment variable. 0 means not set: the variable's
 * size if it is set to a positive number of megabytes, else 100 MB. A null
 * options pointer leaves the size to the variable, else to the engine's own
 * sizing (16 MB, plus 12 MB each for full-text search and vectors). */
typedef struct {
    bool create;            /* Create if not exists */
    bool read_only;         /* Open in read-only mode */
    uint32_t cache_size_mb; /* Cache size in MB (default: 100; 0: see below) */
    uint32_t page_size;     /* Page size in bytes (default: 4096) */
    bool enable_vector;     /* Create a vector index if none (see v5) */
    uint16_t vector_dimensions; /* Vector dimensions, 1..4096 (default: 128) */
} lattice_open_options;

/* Default open options */
#define LATTICE_OPEN_OPTIONS_DEFAULT { false, false, 100, 4096, false, 128 }

/* Open options v2 */
typedef struct {
    size_t struct_size;     /* Must be sizeof(lattice_open_options_v2) */
    bool create;            /* Create if not exists */
    bool read_only;         /* Open in read-only mode */
    uint32_t cache_size_mb; /* Cache size in MB (default: 100; 0: see below) */
    uint32_t page_size;     /* Page size in bytes (default: 4096) */
    bool enable_vector;     /* Create a vector index if none (see v5) */
    uint16_t vector_dimensions; /* Vector dimensions, 1..4096 (default: 128) */
    bool enable_wal;        /* Enable WAL-backed transactions (default: true) */
} lattice_open_options_v2;

/* Default open options v2 */
#define LATTICE_OPEN_OPTIONS_V2_DEFAULT { sizeof(lattice_open_options_v2), false, false, 100, 4096, false, 128, true }

/* Open options v3 */
typedef struct {
    size_t struct_size;     /* Must be sizeof(lattice_open_options_v3) */
    bool create;            /* Create if not exists */
    bool read_only;         /* Open in read-only mode */
    uint32_t cache_size_mb; /* Cache size in MB (default: 100; 0: see below) */
    uint32_t page_size;     /* Page size in bytes (default: 4096) */
    bool enable_vector;     /* Create a vector index if none (see v5) */
    uint16_t vector_dimensions; /* Vector dimensions, 1..4096 (default: 128) */
    bool enable_wal;        /* Enable WAL-backed transactions (default: true) */
    /* Keep an in-memory adjacency cache. Nothing in this API reads it:
     * queries and the edge functions go to the B+Tree either way, so it
     * speeds up nothing here and costs a little on each edge write. */
    bool enable_adjacency_cache;
} lattice_open_options_v3;

/* Default open options v3 */
#define LATTICE_OPEN_OPTIONS_V3_DEFAULT { sizeof(lattice_open_options_v3), false, false, 100, 4096, false, 128, true, false }

/* Open options v4 */
typedef struct {
    size_t struct_size;     /* Must be sizeof(lattice_open_options_v4) */
    bool create;            /* Create if not exists */
    bool read_only;         /* Open in read-only mode */
    uint32_t cache_size_mb; /* Cache size in MB (default: 100; 0: see below) */
    uint32_t page_size;     /* Page size in bytes (default: 4096) */
    bool enable_vector;     /* Create a vector index if none (see v5) */
    uint16_t vector_dimensions; /* Vector dimensions, 1..4096 (default: 128) */
    bool enable_wal;        /* Enable WAL-backed transactions (default: true) */
    /* Keep an in-memory adjacency cache. Nothing in this API reads it:
     * queries and the edge functions go to the B+Tree either way, so it
     * speeds up nothing here and costs a little on each edge write. */
    bool enable_adjacency_cache;
    /* Take a lock on the file so two processes cannot tread on each other
     * (default: true). A read-write handle takes the file exclusively and a
     * read-only handle shares it, so opening returns LATTICE_ERROR_DATABASE_LOCKED
     * rather than waiting. Turn this off only where locking does not work, such
     * as some network filesystems; it does not make concurrent access safe. */
    bool lock;
} lattice_open_options_v4;

/* Default open options v4 */
#define LATTICE_OPEN_OPTIONS_V4_DEFAULT { sizeof(lattice_open_options_v4), false, false, 100, 4096, false, 128, true, false, true }

/* When a commit waits for the disk (lattice_open_options_v5.sync_mode). */
typedef enum {
    /* LATTICE_SYNC_MODE from the environment ("full" or "normal") if it is set,
     * else FULL. */
    LATTICE_SYNC_MODE_DEFAULT = 0,
    /* Sync the log on every commit: a commit that has returned survives a
     * power cut. */
    LATTICE_SYNC_MODE_FULL = 1,
    /* Hand the commit to the operating system and return. It survives the
     * process being killed; a power cut or OS crash can lose the most recent
     * commits, from the end only, and the database stays consistent. */
    LATTICE_SYNC_MODE_NORMAL = 2
} lattice_sync_mode;

/* Whether syncs ask the drive to flush its cache, on macOS
 * (lattice_open_options_v5.full_fsync). No effect elsewhere. */
typedef enum {
    /* LATTICE_FULL_FSYNC from the environment ("1"/"true" or "0"/"false") if
     * it is set, else OFF. */
    LATTICE_FULL_FSYNC_DEFAULT = 0,
    LATTICE_FULL_FSYNC_OFF = 1,
    LATTICE_FULL_FSYNC_ON = 2
} lattice_full_fsync;

/* How the vector index measures distance (lattice_open_options_v5.vector_metric).
 * Search results are ordered by this distance, smallest first, and the Cypher
 * <=> operator returns it. */
typedef enum {
    /* The metric the database file records, or COSINE for a new index. */
    LATTICE_VECTOR_METRIC_DEFAULT = 0,
    /* 1 - cos(a, b), in [0, 2]. Vectors are stored scaled to unit length. */
    LATTICE_VECTOR_METRIC_COSINE = 1,
    /* Euclidean (L2) distance, sqrt(sum((a - b)^2)). Vectors are stored as given. */
    LATTICE_VECTOR_METRIC_EUCLIDEAN = 2,
    /* Negative dot product, -(a . b): the largest dot product comes first.
     * Vectors are stored as given. */
    LATTICE_VECTOR_METRIC_DOT_PRODUCT = 3
} lattice_vector_metric;

/* Hot-tier vector quantization paired with cold exact f32 storage. */
typedef enum {
    /* The quantization the database file records, or SQ8 for a new index. */
    LATTICE_VECTOR_QUANTIZATION_DEFAULT = 0,
    /* 8-bit scalar quantization (1 byte/dim) + cold exact f32 finalist rescoring. */
    LATTICE_VECTOR_QUANTIZATION_SQ8 = 1,
    /* 4-bit nibble quantization (0.5 bytes/dim) + cold exact f32 finalist rescoring. */
    LATTICE_VECTOR_QUANTIZATION_SQ4 = 2,
    /* 1-bit Hadamard binary quantization (0.125 bytes/dim) + cold exact f32 rescoring.
     * Restricted strictly to vector_dimensions >= 1024 (else LATTICE_ERROR_INVALID_ARG). */
    LATTICE_VECTOR_QUANTIZATION_BQ1 = 3,
    /* Single-tier exact 32-bit float storage with no quantized hot tier. */
    LATTICE_VECTOR_QUANTIZATION_F32 = 4
} lattice_vector_quantization;

/* How much of the changefeed (__lattice_changes) to keep
 * (lattice_open_options_v5.changefeed_retention). The database file records
 * its policy; retention drops the oldest events at checkpoints and on
 * lattice_changefeed_trim(). */
typedef enum {
    /* The policy the file records, or ALL if it records none. A new database
     * takes LATTICE_CHANGEFEED_RETENTION from the environment if it is set
     * ("all", "off", "last:<events>", "age:<duration>" such as "7d"); a value
     * that is none of these is ignored. */
    LATTICE_CHANGEFEED_RETENTION_DEFAULT = 0,
    /* Keep every event. */
    LATTICE_CHANGEFEED_RETENTION_ALL = 1,
    /* Keep the newest changefeed_retention_value events. */
    LATTICE_CHANGEFEED_RETENTION_LAST = 2,
    /* Keep events committed within the last changefeed_retention_value
     * milliseconds. */
    LATTICE_CHANGEFEED_RETENTION_AGE = 3,
    /* Write no events and drop the ones there are. Reading the changefeed
     * then returns LATTICE_ERROR_UNSUPPORTED. Switching back on leaves one
     * sequence number unused, so a reader that read before the feed went off
     * gets LATTICE_ERROR_NOT_FOUND instead of silently missing changes. */
    LATTICE_CHANGEFEED_RETENTION_OFF = 4
} lattice_changefeed_retention;

/* Open options v5.
 *
 * Every v4 field keeps its meaning. The new fields use 0 for "not set":
 *
 * sync_mode and full_fsync take a lattice_sync_mode and lattice_full_fsync. A
 * value set here wins over the LATTICE_SYNC_MODE and LATTICE_FULL_FSYNC
 * environment variables; those apply only to a handle that leaves the field at
 * 0, which is also what every older open function does.
 *
 * vector_metric, vector_m and vector_ef_construction configure a vector index
 * when this open creates one (enable_vector on a database that has none). The
 * database file records the index's configuration, and a database that has one
 * opens with it whether or not enable_vector is set. Any of these fields that is
 * set, and vector_dimensions when enable_vector is set, must then match the file,
 * or the open fails with LATTICE_ERROR_CONFIG_MISMATCH. A database written by
 * 0.16.0 records no configuration; its index is cosine, m 16, ef_construction
 * 200, with the dimensions its vector pages carry, and that configuration is
 * recorded the first time this release opens it for writing.
 *
 * changefeed_retention takes a lattice_changefeed_retention, with
 * changefeed_retention_value the number of events (LAST) or milliseconds (AGE),
 * which must then be at least 1. A value other than DEFAULT replaces the
 * policy the file records when the database is opened for writing; a read-only
 * open never changes it.
 */
typedef struct {
    size_t struct_size;     /* Must be sizeof(lattice_open_options_v5) */
    bool create;            /* Create if not exists */
    bool read_only;         /* Open in read-only mode */
    uint32_t cache_size_mb; /* Cache size in MB (default: 100; 0: see below) */
    uint32_t page_size;     /* Page size in bytes (default: 4096) */
    bool enable_vector;     /* Create a vector index if the database has none */
    uint16_t vector_dimensions; /* Vector dimensions, 1..4096 (default: 128) */
    bool enable_wal;        /* Enable WAL-backed transactions (default: true) */
    bool enable_adjacency_cache; /* As in v3: nothing in this API reads it */
    bool lock;              /* As in v4 (default: true) */
    uint8_t sync_mode;      /* A lattice_sync_mode (default: 0, DEFAULT) */
    uint8_t full_fsync;     /* A lattice_full_fsync (default: 0, DEFAULT) */
    uint8_t vector_metric;  /* A lattice_vector_metric (default: 0, DEFAULT) */
    /* HNSW connections per node, 2..32 (layer 0 keeps twice as many). 0 means
     * the file's, or 16 for a new index. Fixed once the index exists. */
    uint16_t vector_m;
    /* HNSW candidate list size while building, 1..4096. 0 means the file's, or
     * 200 for a new index. Fixed once the index exists. */
    uint16_t vector_ef_construction;
    uint8_t changefeed_retention; /* A lattice_changefeed_retention (default: 0) */
    uint64_t changefeed_retention_value; /* Events (LAST) or milliseconds (AGE) */
} lattice_open_options_v5;

/* Default open options v5 */
#define LATTICE_OPEN_OPTIONS_V5_DEFAULT { sizeof(lattice_open_options_v5), false, false, 100, 4096, false, 128, true, false, true, 0, 0, 0, 0, 0, 0, 0 }

/* Open options v6: extends v5 with vector_quantization (a lattice_vector_quantization;
 * 0 = DEFAULT -> SQ8 for a new index, or the file's recorded mode). Passing a v6
 * struct pointer cast to const lattice_open_options_v5* is also accepted by
 * lattice_open_v5, lattice_open_encrypted, and lattice_deserialize_v5. */
typedef struct {
    size_t struct_size;     /* Must be sizeof(lattice_open_options_v6) */
    bool create;
    bool read_only;
    uint32_t cache_size_mb;
    uint32_t page_size;
    bool enable_vector;
    uint16_t vector_dimensions;
    bool enable_wal;
    bool enable_adjacency_cache;
    bool lock;
    uint8_t sync_mode;
    uint8_t full_fsync;
    uint8_t vector_metric;
    uint16_t vector_m;
    uint16_t vector_ef_construction;
    uint8_t changefeed_retention;
    uint64_t changefeed_retention_value;
    uint8_t vector_quantization; /* A lattice_vector_quantization (default: 0) */
} lattice_open_options_v6;

#define LATTICE_OPEN_OPTIONS_V6_DEFAULT { sizeof(lattice_open_options_v6), false, false, 100, 4096, false, 128, true, false, true, 0, 0, 0, 0, 0, 0, 0, 0 }

/*
 * Database operations
 */

/* Open a database file */
lattice_error lattice_open(
    const char* path,
    const lattice_open_options* options,
    lattice_database** db_out
);

/* Open a database file with versioned options */
lattice_error lattice_open_v2(
    const char* path,
    const lattice_open_options_v2* options,
    lattice_database** db_out
);

/* Open a database file with v3 options */
lattice_error lattice_open_v3(
    const char* path,
    const lattice_open_options_v3* options,
    lattice_database** db_out
);

/* Open a database file with v4 options.
 * Returns LATTICE_ERROR_DATABASE_LOCKED if another process holds the database in
 * a conflicting way: a read-write handle takes the file exclusively, so a reader
 * is refused while a writer has it open. */
lattice_error lattice_open_v4(
    const char* path,
    const lattice_open_options_v4* options,
    lattice_database** db_out
);

/* Open a database file with v5 options; see lattice_open_options_v5.
 * Returns LATTICE_ERROR_CONFIG_MISMATCH if the options contradict the vector
 * index configuration the file records, and LATTICE_ERROR_INVALID_ARG for a
 * value out of range. A file a newer release has marked as not writable by
 * this one opens only read-only; otherwise LATTICE_ERROR_NEEDS_NEWER_WRITER.
 * The older open functions behave as this one with the v5 fields at 0. */
lattice_error lattice_open_v5(
    const char* path,
    const lattice_open_options_v5* options,
    lattice_database** db_out
);

lattice_error lattice_open_v6(
    const char* path,
    const lattice_open_options_v6* options,
    lattice_database** db_out
);

/* Open or create an encrypted-at-rest database vault (XChaCha20-Poly1305 AEAD).
 *
 * `encryption_key` is an arbitrary secret or passphrase of `key_len` bytes
 * (must be non-NULL with key_len > 0). The main database file, write-ahead log
 * (-wal), flush journal (-journal), and online backups created via
 * lattice_database_backup() are all encrypted with per-file 16-byte random
 * salts and 24-byte random block nonces.
 *
 * `options` may be NULL for default v5 open options.
 * Returns LATTICE_ERROR_INVALID_ARG if encryption_key is NULL or key_len is 0,
 * and LATTICE_ERROR_CORRUPTION if an existing file is unencrypted, was
 * encrypted with a different key, or fails AEAD authentication. */
lattice_error lattice_open_encrypted(
    const char* path,
    const uint8_t* encryption_key,
    size_t key_len,
    const lattice_open_options_v5* options,
    lattice_database** db_out
);

lattice_error lattice_open_encrypted_v6(
    const char* path,
    const uint8_t* encryption_key,
    size_t key_len,
    const lattice_open_options_v6* options,
    lattice_database** db_out
);

/* Close a database.
 * Returns LATTICE_ERROR_INVALID_ARG if transaction or result handles that
 * depend on this database are still active. Close those handles first; the
 * database remains open in that case. A lattice_stream_read waiting on this
 * database in another thread does not hold the close up: it is woken and
 * returns LATTICE_ERROR_INVALID_ARG before the database is freed.
 * Once finalization begins, this function always consumes the database handle.
 * In particular, LATTICE_ERROR_IO reports a sync/checkpoint failure but the
 * handle is still closed and must not be reused or passed to lattice_close. */
lattice_error lattice_close(lattice_database* db);

/*
 * Checkpoints
 *
 * A commit is durable once it is in the log (the -wal file). A checkpoint
 * writes the pages the log's commits changed into the database file, through
 * the flush journal, and can then empty the log. By default a commit runs one
 * once the log reaches an eighth of the page cache (cache_size_mb), never
 * less than 1000 frames of 4096 bytes and never more than 64 MB: 3200
 * frames for the default 100 MB cache, 16384 for 512 MB or more.
 * LATTICE_AUTO_CHECKPOINT_FRAMES in the environment sets a fixed frame count
 * instead (0 for none). Opening and closing a database fold whatever the log
 * holds into the file.
 *
 * The interval is a trade-off. A larger one means fewer checkpoints, each a
 * longer pause for the commit that runs it (it writes every page changed
 * since the last one), a longer log on disk and more to replay after a crash.
 * A smaller one means shorter pauses, more often.
 */

typedef enum {
    /* Write the changed pages and record the checkpoint in the log, but give
     * way if any changed page is in use: then nothing is written and the
     * stats report 0 pages. Leaves the log in place. */
    LATTICE_CHECKPOINT_PASSIVE = 0,
    /* Write every changed page. Leaves the log in place, so anything reading
     * it (replication) keeps its position. */
    LATTICE_CHECKPOINT_FULL = 1,
    /* FULL, then empty the log. The only mode that bounds the log's size; what
     * automatic checkpoints use. */
    LATTICE_CHECKPOINT_TRUNCATE = 2
} lattice_checkpoint_mode;

typedef struct {
    uint32_t pages_flushed;  /* Pages written into the database file */
    uint64_t duration_ns;    /* How long the checkpoint took */
    uint64_t checkpoint_lsn; /* The log position the file now holds */
    bool wal_truncated;      /* Whether the log was emptied */
} lattice_checkpoint_stats;

/* Checkpoint now. stats_out may be NULL.
 * An open transaction does not hold a checkpoint back while its changes are
 * held in memory, which is how they are kept until commit. Should one already
 * have records in the log, every mode is refused with
 * LATTICE_ERROR_LOCK_TIMEOUT, because a checkpoint would cut its commit off
 * from them. Returns LATTICE_ERROR_READ_ONLY for a read-only handle,
 * LATTICE_ERROR_INVALID_ARG for an unknown mode, and LATTICE_ERROR_IO if
 * writing failed (the log still holds every commit). */
lattice_error lattice_checkpoint(
    lattice_database* db,
    lattice_checkpoint_mode mode,
    lattice_checkpoint_stats* stats_out
);

/* Set when commits checkpoint (TRUNCATE) from now on: once the log holds
 * max_wal_frames frames, and no sooner than min_interval_ms after the last
 * automatic checkpoint (0 for no minimum). max_wal_frames 0 switches automatic
 * checkpoints off, leaving them to lattice_checkpoint; the log then grows until
 * one runs. Either way, close still folds the log into the file. The frame
 * count is used as given, not scaled to the cache; pass 1000 for the
 * interval of releases before the default followed the cache. Overrides
 * LATTICE_AUTO_CHECKPOINT_FRAMES. Has no effect on a read-only handle. */
lattice_error lattice_set_auto_checkpoint(
    lattice_database* db,
    uint64_t max_wal_frames,
    uint64_t min_interval_ms
);

typedef struct {
    uint64_t bytes_copied;  /* Total bytes written to the destination file */
    uint32_t pages_copied;  /* Number of database pages copied */
    uint32_t pages_flushed; /* Dirty/WAL pages flushed before copying */
    uint64_t duration_ns;   /* Total backup duration in nanoseconds */
} lattice_backup_stats;

/* Create an online hot backup of `db` at `dest_path` without closing `db`.
 *
 * Committed WAL frames and in-memory HNSW trees are quiesced into the main file
 * under a brief exclusive lock, after which the file copy streams to
 * `<dest_path>.partial`, fsyncs, and atomically renames into `dest_path` under
 * a shared read lock while concurrent read-only queries, vector/FTS searches,
 * and stream reads continue running without blocking.
 *
 * Active read-only transactions do not block or fail `lattice_database_backup`.
 * An active write transaction returns LATTICE_ERROR_LOCK_TIMEOUT. `stats_out`
 * may be NULL. */
lattice_error lattice_database_backup(
    lattice_database* db,
    const char* dest_path,
    lattice_backup_stats* stats_out
);

/* Create an instant Copy-on-Write writable in-memory fork of `db`.
 *
 * Works across `:memory:`, deserialized, read-only, and file-backed databases
 * (as well as forks of forks). Unmodified 4 KB pages are shared via atomic
 * reference counting or faulted lazily from the parent's file; mutations on
 * either side copy only the modified 4 KB pages and never write back to the
 * parent or its disk file. Both handles have independent lifetimes and may be
 * closed in any order.
 *
 * Active read-only transactions on `db` do not conflict; an open read-write
 * transaction returns LATTICE_ERROR_LOCK_TIMEOUT. */
lattice_error lattice_database_fork(
    lattice_database* db,
    lattice_database** fork_out
);

typedef struct {
    uint64_t nodes_added;
    uint64_t nodes_modified;
    uint64_t nodes_deleted;
    uint64_t edges_added;
    uint64_t edges_modified;
    uint64_t edges_deleted;
} lattice_merge_stats;

/* Compute a structured JSON delta of `branch_db` relative to `base_db`.
 * Ownership of `*json_out` transfers to the caller; release it with
 * lattice_free_string(). `len_out` may be NULL. */
lattice_error lattice_database_diff_json(
    lattice_database* branch_db,
    lattice_database* base_db,
    char** json_out,
    size_t* len_out
);

/* Atomically merge committed mutations from `fork_db` into `target_db` inside
 * a single ACID read-write transaction, remapping newly created fork node IDs
 * if `target_db` also allocated nodes after the fork point. `stats_out` may be
 * NULL. */
lattice_error lattice_database_merge_fork(
    lattice_database* target_db,
    lattice_database* fork_db,
    lattice_merge_stats* stats_out
);

/*
 * Transaction operations
 */

/* Begin a transaction.
 * The lattice_txn* is an opaque token, not necessarily an address: pass it
 * back to the API, but never dereference or reinterpret it.
 * At most one read-write transaction may be active per database handle.
 * Beginning a second writer returns LATTICE_ERROR_LOCK_TIMEOUT; read-only
 * transactions may remain active alongside the writer. */
lattice_error lattice_begin(
    lattice_database* db,
    lattice_txn_mode mode,
    lattice_txn** txn_out
);

/* Commit a transaction.
 * On success, the transaction handle is closed and must not be used for new
 * operations. Reusing it returns LATTICE_ERROR_TXN_ABORTED, also after the
 * database is closed; it never reaches a later transaction. The handle's
 * memory is released here, not at database close. */
lattice_error lattice_commit(lattice_txn* txn);

/* Rollback a transaction.
 * On success, the transaction handle is closed and must not be used for new
 * operations. Reusing it returns LATTICE_ERROR_TXN_ABORTED, also after the
 * database is closed; it never reaches a later transaction. The handle's
 * memory is released here, not at database close. */
lattice_error lattice_rollback(lattice_txn* txn);

/*
 * Node operations
 */

/* Create a node with an optional single label.
 * Pass NULL or "" to create an unlabeled node.
 *
 * The id is the node's once lattice_commit has returned LATTICE_OK. Ids are
 * never handed out twice by one open database, and a committed node's id is
 * never reused, even after it is deleted or the process crashes. After a
 * crash, ids handed out to transactions that never committed (after the last
 * committed creation) can be handed out again: they never existed in the
 * database. A program that stores an id elsewhere before the commit returns
 * must treat it as unassigned if the commit fails or the process dies first;
 * if it died inside lattice_commit, read the node back to find out. */
lattice_error lattice_node_create(
    lattice_txn* txn,
    const char* label,
    lattice_node_id* node_out
);

/* Add a label to an existing node */
lattice_error lattice_node_add_label(
    lattice_txn* txn,
    lattice_node_id node_id,
    const char* label
);

/* Remove a label from an existing node */
lattice_error lattice_node_remove_label(
    lattice_txn* txn,
    lattice_node_id node_id,
    const char* label
);

/* Delete a node.
 * Returns LATTICE_ERROR_HAS_RELATIONSHIPS, and deletes nothing, while the node
 * has relationships the transaction can see, as Cypher's DELETE does: deleting
 * the node alone would leave edges pointing at nothing. Deleting a node that
 * does not exist succeeds and does nothing. */
lattice_error lattice_node_delete(
    lattice_txn* txn,
    lattice_node_id node_id
);

/* Delete a node and every relationship it has, as Cypher's DETACH DELETE does.
 * All of it is part of the transaction. */
lattice_error lattice_node_detach_delete(
    lattice_txn* txn,
    lattice_node_id node_id
);

/* Set a property on a node.
 * The value tree is borrowed for the duration of the call only.
 * STRING/BYTES/VECTOR pointers may be NULL only when their lengths are zero.
 * LIST/MAP container pointers must be non-NULL; empty containers use len=0.
 * A LATTICE_VALUE_NULL value removes the property, as Cypher's
 * SET n.x = null does, and returns LATTICE_OK when the node has no such
 * property; no property is ever stored as null. (Up to 0.18.0 it stored the
 * null.) A null inside a LIST or MAP is stored as given. */
lattice_error lattice_node_set_property(
    lattice_txn* txn,
    lattice_node_id node_id,
    const char* key,
    const lattice_value* value
);

/* Get a property from a node.
 * Ownership of the full returned value tree transfers to the caller.
 * Release any owned storage with lattice_value_free() after consuming it. */
lattice_error lattice_node_get_property(
    lattice_txn* txn,
    lattice_node_id node_id,
    const char* key,
    lattice_value* value_out
);

/* Get every property of a node as one LATTICE_VALUE_MAP, keyed by
 * property name. A node without properties yields an empty map. The order of
 * the entries is unspecified. Returns LATTICE_ERROR_NOT_FOUND if the node
 * does not exist as the transaction sees it.
 * Ownership of the full returned value tree transfers to the caller.
 * Release it with lattice_value_free() after consuming it. */
lattice_error lattice_node_get_properties(
    lattice_txn* txn,
    lattice_node_id node_id,
    lattice_value* value_out
);

/* Check if a node exists */
lattice_error lattice_node_exists(
    lattice_txn* txn,
    lattice_node_id node_id,
    bool* exists_out
);

/* Get labels for a node (comma-separated string, caller must free) */
lattice_error lattice_node_get_labels(
    lattice_txn* txn,
    lattice_node_id node_id,
    char** labels_out
);

/* Return every node id that currently carries `label`. On success the
 * caller owns `*node_ids_out` and must release it with
 * lattice_free_node_ids(ids, count). An unknown label is not an error
 * and yields count=0 with node_ids_out=NULL. */
lattice_error lattice_get_nodes_by_label(
    lattice_database* db,
    const char* label,
    size_t label_len,
    lattice_node_id** node_ids_out,
    size_t* count_out
);

lattice_error lattice_get_nodes_by_label_txn(
    lattice_txn* txn,
    const char* label,
    size_t label_len,
    lattice_node_id** node_ids_out,
    size_t* count_out
);

/* Return every visible node id for a transaction snapshot. */
lattice_error lattice_get_all_nodes_txn(
    lattice_txn* txn,
    lattice_node_id** node_ids_out,
    size_t* count_out
);

/* Create or drop an explicit equality index for a node label/property pair.
 * Creation scans existing matching nodes. These schema operations fail with
 * LATTICE_ERROR_LOCK_TIMEOUT while a write transaction is active. */
lattice_error lattice_node_property_index_create(
    lattice_database* db,
    const char* label,
    const char* property
);

lattice_error lattice_node_property_index_drop(
    lattice_database* db,
    const char* label,
    const char* property
);

/* Create or drop a full-text index over one node label/property pair.
 *
 * The property holds the text. Creation reads it from every node already
 * carrying the label, and writes maintain it from then on. Only string
 * properties are indexed.
 *
 * `d.property @@ "query"` searches the index declared for that label and
 * property, and fails when none is declared rather than returning no rows,
 * because no rows is indistinguishable from a search that found nothing.
 *
 * These schema operations fail with LATTICE_ERROR_LOCK_TIMEOUT while a write
 * transaction is active. */
typedef struct {
    bool use_stemming;       /* Porter stemming (default: true) */
    bool split_identifiers;  /* snake_case / camelCase / digit sub-tokens (default: true) */
    bool trigrams;           /* 3-gram infix substring postings + plain-term fallback (default: false) */
    bool remove_stop_words;  /* Filter stop words (default: true) */
    bool remove_accents;     /* Accent folding, e.g. café -> cafe (default: true) */
} lattice_fts_index_options;

lattice_error lattice_node_fts_index_create(
    lattice_database* db,
    const char* label,
    const char* property
);

lattice_error lattice_node_fts_index_create_with_options(
    lattice_database* db,
    const char* label,
    const char* property,
    const lattice_fts_index_options* options
);

lattice_error lattice_node_fts_index_drop(
    lattice_database* db,
    const char* label,
    const char* property
);

lattice_error lattice_node_fts_index_exists(
    lattice_database* db,
    const char* label,
    const char* property,
    bool* exists_out
);

/* Create or drop a scoped HNSW + SQ8/f32 vector index over one node
 * label/property pair.
 *
 * Each declared index carries its own dimensions (1..4096), distance metric
 * (a lattice_vector_metric; 0 defaults to COSINE), m (2..32; 0 defaults to 16),
 * and ef_construction (1..4096; 0 defaults to 200). Multiple vector indexes can
 * coexist on the same database and on the same label under different property
 * names. Existing nodes carrying the label and a finite numeric list or vector
 * of matching dimensions on `property` are indexed immediately. */
typedef struct {
    uint16_t dimensions;      /* Vector dimensions, 1..4096 (BQ1 requires >= 1024) */
    uint8_t metric;           /* A lattice_vector_metric (0 defaults to COSINE) */
    uint8_t quantization;     /* A lattice_vector_quantization (0 defaults to SQ8) */
    uint16_t m;               /* HNSW connections per node, 2..32 (0 defaults to 16) */
    uint16_t ef_construction; /* HNSW build candidate list size, 1..4096 (0 defaults to 200) */
} lattice_node_vector_index_options;

lattice_error lattice_node_vector_index_create(
    lattice_database* db,
    const char* label,
    const char* property,
    uint16_t dimensions,
    uint8_t metric,
    uint16_t m,
    uint16_t ef_construction
);

lattice_error lattice_node_vector_index_create_with_options(
    lattice_database* db,
    const char* label,
    const char* property,
    const lattice_node_vector_index_options* options
);

lattice_error lattice_node_vector_index_drop(
    lattice_database* db,
    const char* label,
    const char* property
);

lattice_error lattice_node_vector_index_exists(
    lattice_database* db,
    const char* label,
    const char* property,
    bool* exists_out
);

/* The same over a relationship type and property. A Cypher
 * `-[x:TYPE]->` pattern with `x.property @@ "query"` searches this index. */
lattice_error lattice_edge_fts_index_create(
    lattice_database* db,
    const char* edge_type,
    const char* property
);

lattice_error lattice_edge_fts_index_create_with_options(
    lattice_database* db,
    const char* edge_type,
    const char* property,
    const lattice_fts_index_options* options
);

lattice_error lattice_edge_fts_index_drop(
    lattice_database* db,
    const char* edge_type,
    const char* property
);

lattice_error lattice_edge_fts_index_exists(
    lattice_database* db,
    const char* edge_type,
    const char* property,
    bool* exists_out
);

/* Find visible node IDs through an explicit label/property equality index.
 * Returns LATTICE_ERROR_UNSUPPORTED if the requested index does not exist.
 * The caller owns *node_ids_out and must use lattice_free_node_ids(). */
lattice_error lattice_nodes_find_by_label_property(
    lattice_txn* txn,
    const char* label,
    const char* property,
    const lattice_value* value,
    size_t limit,
    lattice_node_id** node_ids_out,
    size_t* count_out
);

/* Free an array returned by lattice_get_nodes_by_label. */
void lattice_free_node_ids(lattice_node_id* node_ids, size_t count);

/* Free a string allocated by lattice (e.g., from lattice_node_get_labels) */
void lattice_free_string(char* str);

/*
 * Serialization
 *
 * A database is a single file, so serializing one is handing back that file's
 * bytes. Write them anywhere and they open; pass them to lattice_deserialize and
 * they open without becoming a file you have to name.
 *
 * This is the piece that makes a database easy to keep in object storage. Your
 * application does its own uploading and downloading, with the client,
 * credentials, and retry policy it already has.
 */

/* Hand back the whole database as bytes.
 * Pending writes are folded in first, so the result needs no write-ahead log
 * beside it. Returns LATTICE_ERROR_LOCK_TIMEOUT if a transaction is open, because
 * bytes captured while writes land underneath them are torn.
 * The caller owns *bytes_out and must release it with lattice_free_bytes(). */
lattice_error lattice_serialize(
    lattice_database* db,
    uint8_t** bytes_out,
    size_t* len_out
);

/* Open a database from bytes produced by lattice_serialize.
 * The bytes are copied, so the caller may free them as soon as this returns.
 * Changes made afterwards do not travel back to them; call lattice_serialize
 * again to get the new bytes.
 * Returns LATTICE_ERROR_CORRUPTION if the bytes are not a database. */
lattice_error lattice_deserialize(
    const uint8_t* bytes,
    size_t len,
    const lattice_open_options_v4* options,
    lattice_database** db_out
);

/* Open a database from bytes without copying them.
 *
 * Saves holding the database twice while it loads. Each page becomes a copy of
 * its own the first time it is written, so reading a database and changing a
 * little of it keeps one copy of nearly all of it.
 *
 * THE BYTES MUST OUTLIVE THE DATABASE. Nothing is copied, so releasing them
 * while the database is open leaves it reading freed memory. This is a separate
 * function rather than a flag because that obligation deserves to be visible at
 * the call site.
 *
 * Not every language can promise this. Go may not let C retain a pointer into
 * its heap at all, and pinning a Java array for the life of a database would
 * hold up the collector for just as long; those callers want
 * lattice_deserialize instead. */
lattice_error lattice_deserialize_borrowed(
    const uint8_t* bytes,
    size_t len,
    const lattice_open_options_v4* options,
    lattice_database** db_out
);

/* lattice_deserialize and lattice_deserialize_borrowed with v5 options, so a
 * deserialized database opens with the same options as a file: the sync
 * settings, and the vector index options, which must match the index the
 * bytes record (LATTICE_ERROR_CONFIG_MISMATCH otherwise) or configure the one
 * an enable_vector creates. create and read_only are ignored, as in the v4
 * functions. The borrowed variant's bytes must outlive the database. */
lattice_error lattice_deserialize_v5(
    const uint8_t* bytes,
    size_t len,
    const lattice_open_options_v5* options,
    lattice_database** db_out
);

lattice_error lattice_deserialize_borrowed_v5(
    const uint8_t* bytes,
    size_t len,
    const lattice_open_options_v5* options,
    lattice_database** db_out
);

/* Release a buffer returned by lattice_serialize. */
void lattice_free_bytes(uint8_t* bytes, size_t len);

/* Free heap-backed storage inside a lattice_value returned by an owning API.
 * LIST/MAP values are released recursively.
 * Safe to call on null/bool/int/float values.
 *
 * Ownership currently transfers from lattice_node_get_property(),
 * lattice_node_get_properties(), lattice_edge_get_property() and
 * lattice_edge_get_properties().
 * Values returned by lattice_result_get() are borrowed from the result handle
 * and must not be passed to lattice_value_free().
 */
void lattice_value_free(lattice_value* value);

/*
 * Durable stream operations
 */

/* Publish a record in a write transaction. Named streams auto-create on first
 * publish. User stream names beginning with "__lattice_" are reserved. Pass
 * NULL/0 for kind to use "message". */
lattice_error lattice_stream_publish(
    lattice_txn* txn,
    const char* stream,
    size_t stream_len,
    const char* kind,
    size_t kind_len,
    const lattice_value* payload
);

/* Publish a record and return the sequence assigned inside this transaction.
 * The sequence is durable only after the transaction commits. */
lattice_error lattice_stream_publish_get_sequence(
    lattice_txn* txn,
    const char* stream,
    size_t stream_len,
    const char* kind,
    size_t kind_len,
    const lattice_value* payload,
    uint64_t* sequence_out
);

/* Read records after a sequence cursor. Reads do not commit offsets. If no
 * records are available, timeout_ms waits for a same-process commit wakeup.
 * The wait does not block other calls on the database. If another thread
 * closes the database during the wait, the read returns
 * LATTICE_ERROR_INVALID_ARG promptly and the close goes ahead. */
lattice_error lattice_stream_read(
    lattice_database* db,
    const char* stream,
    size_t stream_len,
    uint64_t after_sequence,
    size_t limit,
    uint32_t timeout_ms,
    lattice_stream_batch** batch_out
);

size_t lattice_stream_batch_count(lattice_stream_batch* batch);

/* Returned kind and payload are borrowed from the batch and remain valid until
 * lattice_stream_batch_free(). */
lattice_error lattice_stream_batch_get(
    lattice_stream_batch* batch,
    size_t index,
    uint64_t* sequence_out,
    const char** kind_out,
    size_t* kind_len_out,
    const lattice_value** payload_out
);

void lattice_stream_batch_free(lattice_stream_batch* batch);

lattice_error lattice_stream_get_offset(
    lattice_database* db,
    const char* stream,
    size_t stream_len,
    const char* consumer,
    size_t consumer_len,
    bool* exists_out,
    uint64_t* sequence_out
);

/* Return the latest sequence published to a stream, or 0 when the stream has
 * no records. */
lattice_error lattice_stream_get_last_sequence(
    lattice_database* db,
    const char* stream,
    size_t stream_len,
    uint64_t* sequence_out
);

/* The changefeed's retention policy (a lattice_changefeed_retention and its
 * value), the oldest event it holds (0 when it holds none), and the last
 * sequence it handed out. Any output pointer may be NULL.
 *
 * Reading the changefeed after a sequence whose next event retention or a trim
 * has dropped returns LATTICE_ERROR_NOT_FOUND: the reader missed changes. An
 * after_sequence of 0 always reads from the oldest event held. */
lattice_error lattice_changefeed_status(
    lattice_database* db,
    uint8_t* retention_out,
    uint64_t* retention_value_out,
    uint64_t* oldest_sequence_out,
    uint64_t* last_sequence_out
);

/* Apply the retention policy in full now, rather than a bounded part of it at
 * each checkpoint, and make the result durable. removed_out (may be NULL)
 * receives the number of events dropped. Returns LATTICE_ERROR_LOCK_TIMEOUT
 * while a write transaction is open. */
lattice_error lattice_changefeed_trim(lattice_database* db, uint64_t* removed_out);

lattice_error lattice_stream_set_offset(
    lattice_txn* txn,
    const char* stream,
    size_t stream_len,
    const char* consumer,
    size_t consumer_len,
    uint64_t sequence
);

lattice_error lattice_stream_trim(
    lattice_txn* txn,
    const char* stream,
    size_t stream_len,
    uint64_t through_sequence
);

/* Set a vector on a node. When `key` is "embedding", "" or NULL and a global
 * vector index exists, updates the global node vector (`n.embedding`). When a
 * scoped vector index is declared on one of the node's labels for `key`,
 * validates and updates that indexed vector property. Returns
 * LATTICE_ERROR_UNSUPPORTED if no vector index covers `key` for this node, and
 * LATTICE_ERROR_INVALID_ARG if the dimensions do not match or a component is
 * NaN or infinite. */
lattice_error lattice_node_set_vector(
    lattice_txn* txn,
    lattice_node_id node_id,
    const char* key,
    const float* vector,
    uint32_t dimensions
);

/* Get a node's vector as the transaction sees it, including a vector set or
 * removed earlier in the same transaction. `key` must be "embedding", "" or
 * NULL, as in lattice_node_set_vector; any other key returns
 * LATTICE_ERROR_UNSUPPORTED. A node without a vector, or a database without a
 * vector index, is not an error: *vector_out is NULL and *dimensions_out is 0.
 * Returns LATTICE_ERROR_NOT_FOUND if the node does not exist.
 *
 * Under the cosine metric, the default, the index keeps each vector scaled to
 * unit length and the file holds no other copy, so a committed vector reads
 * back normalised: (3, 4) reads back as (0.6, 0.8). The direction, and so every
 * cosine distance, is unchanged. Under the euclidean and dot-product metrics a
 * vector reads back as it was stored. A vector set earlier in the same
 * transaction and not yet committed reads back as written.
 *
 * The caller owns *vector_out and must release it with lattice_free_vector(). */
lattice_error lattice_node_get_vector(
    lattice_txn* txn,
    lattice_node_id node_id,
    const char* key,
    float** vector_out,
    uint32_t* dimensions_out
);

/* Free a vector returned by lattice_node_get_vector. NULL is ignored. */
void lattice_free_vector(float* vector, uint32_t dimensions);

/* Remove a node's vector. The node keeps its labels and properties; it no
 * longer reads back a vector, and vector search no longer returns it. Removing
 * a vector the node does not have succeeds and changes nothing. `key` is
 * checked as in lattice_node_set_vector. Returns LATTICE_ERROR_NOT_FOUND if the
 * node does not exist and LATTICE_ERROR_READ_ONLY in a read-only transaction. */
lattice_error lattice_node_remove_vector(
    lattice_txn* txn,
    lattice_node_id node_id,
    const char* key
);

/* O(1) zero-float-copy existence probe checking whether `node_id` currently
 * holds a vector under `key` ("embedding", "" or NULL for the global vector
 * index, or a declared scoped vector property name on `node_id`'s labels).
 * Returns LATTICE_ERROR_NOT_FOUND if `node_id` does not exist in `txn`. */
lattice_error lattice_node_has_vector(
    lattice_txn* txn,
    lattice_node_id node_id,
    const char* key,
    bool* has_vector_out
);

/*
 * Batch insert operations
 */

/* Node spec for batch insert: label + vector. An empty label ("") creates
 * an unlabeled node, as lattice_node_create does; NULL is rejected. */
typedef struct {
    const char* label;
    const float* vector;
    uint32_t dimensions;
} lattice_node_with_vector;

/* Create multiple nodes with vectors in a single call.
 * On success, node_ids_out[0..count_out] contains created node IDs.
 * On partial failure, count_out indicates how many succeeded;
 * caller should rollback the transaction.
 * A database created without a vector index returns LATTICE_ERROR_UNSUPPORTED
 * before creating any node.
 */
lattice_error lattice_batch_insert(
    lattice_txn* txn,
    const lattice_node_with_vector* nodes,
    uint32_t count,
    lattice_node_id* node_ids_out,  /* caller-allocated, size count */
    uint32_t* count_out             /* nodes successfully created */
);

/* Key-value property entry for lattice_batch_insert_nodes. */
typedef struct {
    const char* key;
    lattice_value value;
} lattice_property_entry;

/* General node specification for batch creation with zero or more labels and
 * zero or more properties. If label_count > 0, each entry in `labels` must be a
 * non-empty NUL-terminated UTF-8 string. A NULL `value` (`LATTICE_VALUE_NULL`)
 * is skipped, matching Cypher `CREATE` semantics. */
typedef struct {
    const char* const* labels;
    uint32_t label_count;
    const lattice_property_entry* properties;
    uint32_t property_count;
} lattice_node_spec;

/* Create multiple labeled, property-bearing nodes in a single FFI round-trip.
 * On success, node_ids_out[0..*count_out] holds the assigned node IDs. */
lattice_error lattice_batch_insert_nodes(
    lattice_txn* txn,
    const lattice_node_spec* nodes,
    uint32_t count,
    lattice_node_id* node_ids_out,  /* caller-allocated, size count */
    uint32_t* count_out             /* nodes successfully created */
);

/* General relationship specification for batch creation with zero or more
 * properties. `edge_type` must be a non-empty NUL-terminated UTF-8 string,
 * and both `source` and `target` must exist in `txn`. A NULL property value
 * (`LATTICE_VALUE_NULL`) is skipped, matching Cypher `CREATE` semantics. */
typedef struct {
    lattice_node_id source;
    lattice_node_id target;
    const char* edge_type;
    const lattice_property_entry* properties;
    uint32_t property_count;
} lattice_edge_spec;

/* Create multiple typed, property-bearing edges in a single FFI round-trip.
 * On success, edge_ids_out[0..*count_out] holds the assigned edge IDs. */
lattice_error lattice_batch_insert_edges(
    lattice_txn* txn,
    const lattice_edge_spec* edges,
    uint32_t count,
    lattice_edge_id* edge_ids_out,  /* caller-allocated, size count */
    uint32_t* count_out             /* edges successfully created */
);

/*
 * O(1) keyed node upsert, SQL:2011 temporal relationship assertion, and
 * transitive provenance closure invalidation
 */

/* O(1) idempotent node create-or-update using a required declared
 * `(label, key_property)` equality index.
 *   - If found: updates `properties` on the existing node (LATTICE_VALUE_NULL
 *     removes a property) and sets `*created_out = false`.
 *   - If not found: creates a node with `label`, sets `key_property = key_value`
 *     and `properties`, and sets `*created_out = true`.
 *   - If no `(label, key_property)` property index is declared, returns
 *     LATTICE_ERROR_UNSUPPORTED rather than silently degrading to O(N) scans. */
lattice_error lattice_node_upsert_by_key(
    lattice_txn* txn,
    const char* label,
    const char* key_property,
    const lattice_value* key_value,
    const lattice_property_entry* properties,
    uint32_t property_count,
    lattice_node_id* node_id_out,
    bool* created_out
);

/* Options for SQL:2011-style functional temporal relationship supersession.
 * Set `struct_size = sizeof(lattice_temporal_edge_options)`.
 * By default (`disable_supersede_active == false`), active outgoing edges of
 * `edge_type` from `source_id` (`valid_to` absent/null or `> valid_from_ms`)
 * have `valid_to` atomically closed to `valid_from_ms`. When
 * `disable_coalesce_same_target == false` and an active edge to `target_id`
 * already exists, updates its properties in place and returns its `edge_id`. */
typedef struct {
    size_t struct_size;
    lattice_node_id source_id;
    lattice_node_id target_id;
    const char* edge_type;
    int64_t valid_from_ms;
    const lattice_property_entry* properties;
    uint32_t property_count;
    bool disable_supersede_active;
    bool disable_coalesce_same_target;
    const char* valid_from_key; /* NULL or "" = "valid_from" */
    const char* valid_to_key;   /* NULL or "" = "valid_to" */
} lattice_temporal_edge_options;

lattice_error lattice_edge_assert_temporal(
    lattice_txn* txn,
    const lattice_temporal_edge_options* options,
    lattice_edge_id* edge_id_out,
    uint32_t* superseded_count_out
);

typedef enum {
    LATTICE_FORGET_HARD_DELETE = 0,
    LATTICE_FORGET_TOMBSTONE = 1
} lattice_forget_mode;

/* Options for transitive provenance cascade invalidation (`lattice_forget_closure`).
 * Set `struct_size = sizeof(lattice_forget_closure_options)`.
 * When `child_edge_types == NULL` and `!use_custom_child_edge_types`, follows
 * outgoing `HAS_CHUNK` edges. When `provenance_edge_types == NULL` and
 * `!use_custom_provenance_edge_types`, follows incoming `EVIDENCED_BY`,
 * `DERIVED_FROM`, and `COMPILED_FROM` edges transitively. */
typedef struct {
    size_t struct_size;
    lattice_forget_mode mode;
    const char* const* child_edge_types;
    size_t child_edge_type_count;
    bool use_custom_child_edge_types;
    const char* const* provenance_edge_types;
    size_t provenance_edge_type_count;
    bool use_custom_provenance_edge_types;
    const char* preserve_property;
    const char* const* remove_labels;
    size_t remove_label_count;
    bool has_timestamp_ms;
    int64_t timestamp_ms;
} lattice_forget_closure_options;

lattice_error lattice_forget_closure(
    lattice_txn* txn,
    const lattice_node_id* root_ids,
    size_t root_count,
    const lattice_forget_closure_options* options,
    uint32_t* roots_processed_out,
    uint32_t* derived_affected_out
);

/*
 * Vector search operations
 *
 * Search for similar vectors using HNSW index:
 *   1. Call lattice_vector_search() with query vector
 *   2. Get result count with lattice_vector_result_count()
 *   3. Iterate results with lattice_vector_result_get()
 *   4. Free with lattice_vector_result_free()
 *
 * Example:
 *   float query[128] = { ... };
 *   lattice_vector_result* results;
 *   lattice_vector_search(db, query, 128, 10, 64, &results);
 *   uint32_t count = lattice_vector_result_count(results);
 *   for (uint32_t i = 0; i < count; i++) {
 *       lattice_node_id node_id;
 *       float distance;
 *       lattice_vector_result_get(results, i, &node_id, &distance);
 *   }
 *   lattice_vector_result_free(results);
 */

/* Search for similar vectors. A database created without a vector index
 * returns LATTICE_ERROR_UNSUPPORTED (before 0.18.1, LATTICE_ERROR_IO). */
lattice_error lattice_vector_search(
    lattice_database* db,
    const float* vector,
    uint32_t dimensions,
    uint32_t k,                 /* Number of results to return */
    uint16_t ef_search,         /* HNSW ef parameter (0 for default) */
    lattice_vector_result** result_out
);

lattice_error lattice_vector_search_txn(
    lattice_txn* txn,
    const float* vector,
    uint32_t dimensions,
    uint32_t k,
    uint16_t ef_search,
    lattice_vector_result** result_out
);

/* Search one declared scoped (label, property) vector index. Returns
 * LATTICE_ERROR_UNSUPPORTED if no vector index is declared for that label and
 * property. */
lattice_error lattice_vector_search_index(
    lattice_database* db,
    const char* label,
    const char* property,
    const float* vector,
    uint32_t dimensions,
    uint32_t k,
    uint16_t ef_search,
    lattice_vector_result** result_out
);

lattice_error lattice_vector_search_index_txn(
    lattice_txn* txn,
    const char* label,
    const char* property,
    const float* vector,
    uint32_t dimensions,
    uint32_t k,
    uint16_t ef_search,
    lattice_vector_result** result_out
);

/* Pre-filtered HNSW vector similarity search pushing `filter_property == filter_value`
 * directly into the index search (using a declared `(label, filter_property)`
 * equality index when available, or an inline HNSW beam predicate otherwise) so
 * multi-tenant / scoped queries never suffer top-K post-filter starvation.
 * Pass NULL for `label` and `vector_property` to search the global vector index. */
lattice_error lattice_vector_search_filtered(
    lattice_database* db,
    const char* label,
    const char* vector_property,
    const float* vector,
    uint32_t dimensions,
    uint32_t k,
    uint16_t ef_search,
    const char* filter_property,
    const lattice_value* filter_value,
    lattice_vector_result** result_out
);

lattice_error lattice_vector_search_filtered_txn(
    lattice_txn* txn,
    const char* label,
    const char* vector_property,
    const float* vector,
    uint32_t dimensions,
    uint32_t k,
    uint16_t ef_search,
    const char* filter_property,
    const lattice_value* filter_value,
    lattice_vector_result** result_out
);

/* Get the number of results */
uint32_t lattice_vector_result_count(lattice_vector_result* result);

/* Get a result by index */
lattice_error lattice_vector_result_get(
    lattice_vector_result* result,
    uint32_t index,
    lattice_node_id* node_id_out,
    float* distance_out
);

/* Free vector search results */
void lattice_vector_result_free(lattice_vector_result* result);

/*
 * Full-text search operations
 *
 * BM25-scored full-text search over a declared index:
 *   1. Declare an index over the property holding the text, with
 *      lattice_node_fts_index_create()
 *   2. Write that property; the index is maintained from then on
 *   3. Search with lattice_fts_search()
 *   4. Get result count with lattice_fts_result_count()
 *   5. Iterate results with lattice_fts_result_get()
 *   6. Free with lattice_fts_result_free()
 *
 * Example:
 *   lattice_node_fts_index_create(db, "Article", "text");
 *   // ... write Article.text on some nodes ...
 *
 *   lattice_fts_result* results;
 *   lattice_fts_search(db, "Article", "text", "quick fox", 9, 10, &results);
 *   uint32_t count = lattice_fts_result_count(results);
 *   for (uint32_t i = 0; i < count; i++) {
 *       lattice_node_id node_id;
 *       float score;
 *       lattice_fts_result_get(results, i, &node_id, &score);
 *   }
 *   lattice_fts_result_free(results);
 *
 * lattice_fts_index() is gone. It put text into a single index shared by every
 * node, which meant the text a search matched was not stored anywhere the
 * database could show you, and every property name searched the same text.
 * Text that was indexed that way and never written to a property cannot be
 * migrated automatically: store it in a property and declare an index over it.
 *
 * Searching a label and property with no declared index returns
 * LATTICE_ERROR_UNSUPPORTED rather than an empty result, so a mistyped property
 * name does not look like a query that found nothing.
 */

/* Search one declared index for documents matching a text query.
 *
 * Query syntax (the same for Cypher's @@):
 *   quick fox          every word is required
 *   quick OR fox       either side; AND binds tighter, so "a b OR c" is (a b) OR c
 *   fox -dog           excludes documents with "dog"; -"a phrase" excludes a phrase
 *   "quick brown"      the words next to each other, in order
 *   data*              any word starting with "data"
 *   *order*            any word containing substring "order" (uses trigram postings when trigrams=true)
 *   databse~ / ~1      words within two / one edit(s)
 *   \- \* \~ \" \OR   a backslash makes an operator character literal
 * Compound identifiers (`api_purchaseorder_2`, `getPurchaseOrders`) are split at
 * snake_case, camelCase, acronym, and multi-letter/digit boundaries and Porter-stemmed
 * by default; enabling `trigrams` also matches unseparated substrings on plain terms.
 * A query of only exclusions returns LATTICE_ERROR_INVALID_ARG, as does a phrase
 * on an index created before 0.17.0, which stores no word positions (drop and
 * re-create the index to get them). */
lattice_error lattice_fts_search(
    lattice_database* db,
    const char* label,
    const char* property,
    const char* query,
    size_t query_len,
    uint32_t limit,
    lattice_fts_result** result_out
);

lattice_error lattice_fts_search_txn(
    lattice_txn* txn,
    const char* label,
    const char* property,
    const char* query,
    size_t query_len,
    uint32_t limit,
    lattice_fts_result** result_out
);

/* Search with fuzzy matching (typo tolerance).
 * max_distance: max Levenshtein edit distance (0 = default 2)
 * min_term_length: min term length for fuzzy expansion (0 = default 4)
 *
 * A document matching any one word is returned, as before; the query syntax
 * of lattice_fts_search applies otherwise. Text written in the current
 * transaction and not yet committed is matched with the same edit distances. */
lattice_error lattice_fts_search_fuzzy(
    lattice_database* db,
    const char* label,
    const char* property,
    const char* query,
    size_t query_len,
    uint32_t limit,
    uint32_t max_distance,
    uint32_t min_term_length,
    lattice_fts_result** result_out
);

lattice_error lattice_fts_search_fuzzy_txn(
    lattice_txn* txn,
    const char* label,
    const char* property,
    const char* query,
    size_t query_len,
    uint32_t limit,
    uint32_t max_distance,
    uint32_t min_term_length,
    lattice_fts_result** result_out
);

/* Pre-filtered BM25 full-text search pushing `filter_property == filter_value`
 * directly into posting-list TopK evaluation (backed by `(label, filter_property)`
 * PropertyIndex when declared) so multi-tenant queries never starve top-K. */
lattice_error lattice_fts_search_filtered(
    lattice_database* db,
    const char* label,
    const char* property,
    const char* query,
    uint32_t limit,
    const char* filter_property,
    const lattice_value* filter_value,
    lattice_fts_result** result_out
);

lattice_error lattice_fts_search_filtered_txn(
    lattice_txn* txn,
    const char* label,
    const char* property,
    const char* query,
    uint32_t limit,
    const char* filter_property,
    const lattice_value* filter_value,
    lattice_fts_result** result_out
);

/* Get the number of FTS results */
uint32_t lattice_fts_result_count(lattice_fts_result* result);

/* Get a result by index (returns node_id and BM25 score) */
lattice_error lattice_fts_result_get(
    lattice_fts_result* result,
    uint32_t index,
    lattice_node_id* node_id_out,
    float* score_out
);

/* Free FTS search results */
void lattice_fts_result_free(lattice_fts_result* result);

/*
 * Embedding operations
 */

typedef struct lattice_embedding_client lattice_embedding_client;

typedef enum {
    LATTICE_EMBEDDING_OLLAMA = 0,
    LATTICE_EMBEDDING_OPENAI = 1
} lattice_embedding_api_format;

typedef struct {
    const char* endpoint;       /* full URL to POST to; nothing is appended */
    const char* model;
    lattice_embedding_api_format api_format;
    const char* api_key;        /* NULL for no auth */
    /* How long to wait for the response to begin, in ms; 0 = 30s. Connecting
     * and reading the rest of a response that has begun are not bounded by it,
     * and it is not applied on Windows. */
    uint32_t timeout_ms;
} lattice_embedding_config;

/* Generate a hash embedding (built-in, no external service).
 * Caller must free with lattice_hash_embed_free(). */
lattice_error lattice_hash_embed(
    const char* text, size_t text_len,
    uint16_t dimensions,
    float** vector_out, uint32_t* dims_out
);

/* Free a hash embedding vector */
void lattice_hash_embed_free(float* vector, uint32_t dimensions);

/* Generate a neural embedding locally using LatticeDB's built-in GGUF BERT-family
 * execution engine (Apple Accelerate AMX / Apple Metal GPU / cross-platform SIMD).
 *
 * `model` may be NULL / "" / "default" (uses $LATTICE_EMBED_MODEL or "bge-small"),
 * a built-in preset alias ("bge-small", "minilm", "bge-small-f16"), a local
 * `.gguf` file path, an "hf://org/repo/file.gguf" spec, or an HTTPS URL.
 * Missing remote/preset models are downloaded once into `~/.cache/latticedb/models/`
 * (or $LATTICE_MODEL_CACHE_DIR) with SHA-256 verification and cached in-process.
 * Caller must free `*vector_out` with lattice_hash_embed_free(*vector_out, *dims_out). */
lattice_error lattice_local_embed(
    const char* text,
    size_t text_len,
    const char* model,
    float** vector_out,
    uint32_t* dims_out
);

/* Embed `count` UTF-8 strings in one batched forward pass (activating Apple Metal
 * GPU or multi-core SIMD dispatch on larger batches) and return a row-major flat
 * float buffer of length `count * (*dims_out)`.
 * Caller must free `*vectors_flat_out` with
 * lattice_hash_embed_free(*vectors_flat_out, (uint32_t)(count * (*dims_out))). */
lattice_error lattice_local_embed_batch(
    const char* const* texts,
    const size_t* text_lens,
    size_t count,
    const char* model,
    float** vectors_flat_out,
    uint32_t* dims_out
);

/* Inspect or pre-pull a local GGUF embedding model. When `pull_if_missing` is
 * true, downloads (if needed) and loads the model into the process-wide engine
 * cache and reports its dimensions, hardware backend ("apple_metal_amx",
 * "apple_accelerate_amx", or "simd_cpu"), and resolved `.gguf` file path.
 * When `pull_if_missing` is false, checks local files/cache without network I/O
 * and returns LATTICE_ERROR_NOT_FOUND if not yet cached.
 * Any output pointer may be NULL; non-NULL `*backend_out` and `*path_out` must
 * be freed with lattice_free_string(). */
lattice_error lattice_local_embed_info(
    const char* model,
    bool pull_if_missing,
    uint32_t* dims_out,
    char** backend_out,
    char** path_out
);

/* Score `count` UTF-8 candidate documents against `query` in [0.0, 1.0] using
 * LatticeDB's native GGUF cross-encoder sequence-classification engine (Apple
 * Accelerate AMX / Metal GPU / SIMD), falling back to bi-encoder cosine similarity
 * when `model` is a bi-encoder GGUF. Writes `count` relevance scores directly into
 * caller-allocated `scores_out[0..count]`. `doc_lens` may be NULL if `docs[i]` are
 * NUL-terminated. */
lattice_error lattice_local_rerank(
    const char* query,
    size_t query_len,
    const char* const* docs,
    const size_t* doc_lens,
    size_t count,
    const char* model,
    float* scores_out
);

/* Create an HTTP embedding client. The strings in `config` are copied; the
 * caller's buffers need not outlive this call. */
lattice_error lattice_embedding_client_create(
    const lattice_embedding_config* config,
    lattice_embedding_client** client_out
);

/* Generate an embedding via HTTP.
 * Caller must free with lattice_hash_embed_free(). */
lattice_error lattice_embedding_client_embed(
    lattice_embedding_client* client,
    const char* text, size_t text_len,
    float** vector_out, uint32_t* dims_out
);

/* Free an HTTP embedding client */
void lattice_embedding_client_free(lattice_embedding_client* client);

/*
 * Edge operations
 */

/* Create an edge between two nodes.
 * Returns LATTICE_ERROR_NOT_FOUND if either node does not exist as the
 * transaction sees it. */
lattice_error lattice_edge_create(
    lattice_txn* txn,
    lattice_node_id source,
    lattice_node_id target,
    const char* edge_type,
    lattice_edge_id* edge_out
);

/* Delete an edge between two nodes */
lattice_error lattice_edge_delete(
    lattice_txn* txn,
    lattice_node_id source,
    lattice_node_id target,
    const char* edge_type
);

/* Set a property on an edge by stable edge ID.
 * The value tree is borrowed for the duration of the call only.
 * A LATTICE_VALUE_NULL value removes the property, as for
 * lattice_node_set_property. */
lattice_error lattice_edge_set_property(
    lattice_txn* txn,
    lattice_edge_id edge_id,
    const char* key,
    const lattice_value* value
);

/* Get a property from an edge by stable edge ID.
 * Ownership of the full returned value tree transfers to the caller.
 * Release any owned storage with lattice_value_free() after consuming it. */
lattice_error lattice_edge_get_property(
    lattice_txn* txn,
    lattice_edge_id edge_id,
    const char* key,
    lattice_value* value_out
);

/* Get every property of an edge by stable edge ID as one LATTICE_VALUE_MAP, keyed by
 * property name. An edge without properties yields an empty map. The order of
 * the entries is unspecified. Returns LATTICE_ERROR_NOT_FOUND if the edge
 * does not exist as the transaction sees it.
 * Ownership of the full returned value tree transfers to the caller.
 * Release it with lattice_value_free() after consuming it. */
lattice_error lattice_edge_get_properties(
    lattice_txn* txn,
    lattice_edge_id edge_id,
    lattice_value* value_out
);

/* Remove a property from an edge by stable edge ID */
lattice_error lattice_edge_remove_property(
    lattice_txn* txn,
    lattice_edge_id edge_id,
    const char* key
);

/* Create or drop an explicit equality index for an edge type/property pair. */
lattice_error lattice_edge_property_index_create(
    lattice_database* db,
    const char* edge_type,
    const char* property
);

lattice_error lattice_edge_property_index_drop(
    lattice_database* db,
    const char* edge_type,
    const char* property
);

/* Find visible edge IDs through an explicit type/property equality index.
 * Returns LATTICE_ERROR_UNSUPPORTED if the requested index does not exist.
 * The caller owns *edge_ids_out and must use lattice_free_edge_ids(). */
lattice_error lattice_edges_find_by_type_property(
    lattice_txn* txn,
    const char* edge_type,
    const char* property,
    const lattice_value* value,
    size_t limit,
    lattice_edge_id** edge_ids_out,
    size_t* count_out
);

void lattice_free_edge_ids(lattice_edge_id* edge_ids, size_t count);

/*
 * Edge traversal operations
 *
 * Get edges connected to a node:
 *   1. Call lattice_edge_get_outgoing() or lattice_edge_get_incoming()
 *   2. Get result count with lattice_edge_result_count()
 *   3. Iterate results with lattice_edge_result_get()
 *   4. Free with lattice_edge_result_free()
 *
 * Example:
 *   lattice_edge_result* edges;
 *   lattice_edge_get_outgoing(txn, node_id, &edges);
 *   uint32_t count = lattice_edge_result_count(edges);
 *   for (uint32_t i = 0; i < count; i++) {
 *       lattice_node_id source, target;
 *       const char* type;
 *       uint32_t type_len;
 *       lattice_edge_result_get(edges, i, &source, &target, &type, &type_len);
 *   }
 *   lattice_edge_result_free(edges);
 */

/* Get all outgoing edges from a node */
lattice_error lattice_edge_get_outgoing(
    lattice_txn* txn,
    lattice_node_id node_id,
    lattice_edge_result** result_out
);

/* Get all incoming edges to a node */
lattice_error lattice_edge_get_incoming(
    lattice_txn* txn,
    lattice_node_id node_id,
    lattice_edge_result** result_out
);

/* Get outgoing edges from a node filtered by edge type.
 * limit == 0 means unlimited. */
lattice_error lattice_edge_get_outgoing_by_type(
    lattice_txn* txn,
    lattice_node_id node_id,
    const char* edge_type,
    size_t limit,
    lattice_edge_result** result_out
);

/* Get incoming edges to a node filtered by edge type.
 * limit == 0 means unlimited. */
lattice_error lattice_edge_get_incoming_by_type(
    lattice_txn* txn,
    lattice_node_id node_id,
    const char* edge_type,
    size_t limit,
    lattice_edge_result** result_out
);

/* Scan native edges for admin/index rebuild use. This is not intended for
 * hot-path graph expansion. Pass NULL edge_type to return all visible edges.
 * limit == 0 means unlimited. */
lattice_error lattice_edge_scan(
    lattice_txn* txn,
    const char* edge_type,
    size_t limit,
    lattice_edge_result** result_out
);

/* Get the number of edges in a result set */
uint32_t lattice_edge_result_count(lattice_edge_result* result);

/* Get the stable edge ID for a result by index */
lattice_error lattice_edge_result_get_id(
    lattice_edge_result* result,
    uint32_t index,
    lattice_edge_id* edge_id_out
);

/* Get an edge from a result set by index.
 * *edge_type_out is NUL-terminated and *edge_type_len_out excludes the NUL.
 * Both stay valid until lattice_edge_result_free(). */
lattice_error lattice_edge_result_get(
    lattice_edge_result* result,
    uint32_t index,
    lattice_node_id* source_out,
    lattice_node_id* target_out,
    const char** edge_type_out,
    uint32_t* edge_type_len_out
);

/* Free an edge result set */
void lattice_edge_result_free(lattice_edge_result* result);

/*
 * Query operations
 *
 * Queries use a prepare/bind/execute pattern:
 *   1. Prepare the query with lattice_query_prepare()
 *   2. Bind parameters with lattice_query_bind() (optional)
 *   3. Execute with lattice_query_execute()
 *   4. Iterate results with lattice_result_next() / lattice_result_get()
 *   5. Free resources with lattice_query_free() and lattice_result_free()
 *
 * Example:
 *   lattice_query* query;
 *   lattice_query_prepare(db, "MATCH (n) WHERE n.name = $name RETURN n", &query);
 *   lattice_value val = { .type = LATTICE_VALUE_STRING, .data.string_val = {"Alice", 5} };
 *   lattice_query_bind(query, "name", &val);
 *   lattice_query_execute(query, txn, &result);
 */

/* Query diagnostic stage returned by lattice_query_last_error_stage() */
typedef enum {
    LATTICE_QUERY_STAGE_NONE = 0,
    LATTICE_QUERY_STAGE_PARSE = 1,
    LATTICE_QUERY_STAGE_SEMANTIC = 2,
    LATTICE_QUERY_STAGE_PLAN = 3,
    LATTICE_QUERY_STAGE_EXECUTION = 4
} lattice_query_error_stage;

/* Prepare a Cypher query for execution */
lattice_error lattice_query_prepare(
    lattice_database* db,
    const char* cypher,
    lattice_query** query_out
);

/* Bind a parameter to a prepared query (use $name in Cypher).
 * The value tree is borrowed for the duration of the call only. */
lattice_error lattice_query_bind(
    lattice_query* query,
    const char* name,       /* Parameter name without $ prefix */
    const lattice_value* value
);

/* Bind a vector parameter to a prepared query */
lattice_error lattice_query_bind_vector(
    lattice_query* query,
    const char* name,
    const float* vector,
    uint32_t dimensions
);

/* Execute a prepared query and get results */
lattice_error lattice_query_execute(
    lattice_query* query,
    lattice_txn* txn,
    lattice_result** result_out
);

/* Last query diagnostics for a prepared query handle.
 * Populated when lattice_query_execute() fails.
 * Cleared automatically before each execute call.
 */
lattice_query_error_stage lattice_query_last_error_stage(lattice_query* query);
const char* lattice_query_last_error_message(lattice_query* query); /* nullable */
const char* lattice_query_last_error_code(lattice_query* query); /* nullable */
/* Whether executing this query could change the database.
 * Bindings use this to choose between a read-only and a read-write
 * transaction. Returns false for a query that does not parse; execution
 * reports the parse error, and a read transaction is the weaker thing to
 * have opened in the meantime. */
bool lattice_query_writes(lattice_query* query);

bool lattice_query_last_error_has_location(lattice_query* query);
uint32_t lattice_query_last_error_line(lattice_query* query);     /* 1-based, 0 if unavailable */
uint32_t lattice_query_last_error_column(lattice_query* query);   /* 1-based, 0 if unavailable */
uint32_t lattice_query_last_error_length(lattice_query* query);   /* token span length, 0 if unavailable */

/* Free a prepared query (call after done with results) */
void lattice_query_free(lattice_query* query);

/*
 * Result operations
 */

/* Get next row from result set */
bool lattice_result_next(lattice_result* result);

/* Get column count */
uint32_t lattice_result_column_count(lattice_result* result);

/* Get column name */
const char* lattice_result_column_name(lattice_result* result, uint32_t index);

/* Get column value.
 * The full returned value tree is borrowed from the result handle and stays
 * valid until lattice_result_free(). Do not pass it to lattice_value_free().
 */
lattice_error lattice_result_get(
    lattice_result* result,
    uint32_t index,
    lattice_value* value_out
);

/* Free a result set */
void lattice_result_free(lattice_result* result);

/*
 * Packed batch result operations (LPR1 binary wire format)
 *
 * Eliminates O(rows * cols) FFI round-trips by serializing an entire query
 * result set into a single little-endian byte buffer:
 *
 *   Header (16 bytes):
 *     [magic: u32 = 0x4C505231][version: u32 = 1][col_count: u32][row_count: u32]
 *   Columns (col_count entries):
 *     [name_len: u32][utf8_bytes: name_len]
 *   Cells (row_count * col_count values, row-major):
 *     [tag: u8] followed by payload matching lattice_value_type:
 *       0 (NULL):   empty
 *       1 (BOOL):   u8 (0 or 1)
 *       2 (INT):    i64 LE (also used for returned node/edge IDs)
 *       3 (FLOAT):  f64 LE
 *       4 (STRING): [len: u32][utf8: len]
 *       5 (BYTES):  [len: u32][bytes: len]
 *       6 (VECTOR): [dims: u32][f32 LE * dims]
 *       7 (LIST):   [count: u32][encoded_value * count]
 *       8 (MAP):    [count: u32]([key_len: u32][key_utf8: key_len][encoded_value]) * count
 *       9 (SPAN):   [blob_id: u64 LE][offset: u32 LE][length: u32 LE]
 */
#define LATTICE_PACKED_RESULT_MAGIC 0x4C505231u
#define LATTICE_PACKED_RESULT_VERSION 1u

typedef struct {
    const char* name;       /* Parameter name without $ prefix */
    lattice_value value;    /* Borrowed for the duration of the call */
} lattice_query_param;

/* Execute a prepared query into a single packed LPR1 buffer.
 * On failure, diagnostics are recorded on `query` (same as lattice_query_execute)
 * and *result_out is NULL. */
lattice_error lattice_query_execute_packed(
    lattice_query* query,
    lattice_txn* txn,
    lattice_packed_result** result_out
);

/* Prepare (via query cache), bind parameters, manage transaction lifecycle
 * (parallel shared RwLock for read-only queries, atomic read-write transaction
 * for mutating queries), and pack results in a single FFI call.
 *
 * When a query fails with structured parse/semantic/plan/execution diagnostics,
 * *result_out receives a lattice_packed_result carrying those diagnostics; the
 * caller must still free *result_out with lattice_packed_result_free(). */
lattice_error lattice_database_query_packed(
    lattice_database* db,
    const char* cypher,
    size_t cypher_len,
    const lattice_query_param* params,
    size_t param_count,
    lattice_packed_result** result_out
);

/* Borrow the packed LPR1 byte buffer owned by `result` (valid until free). */
lattice_error lattice_packed_result_data(
    lattice_packed_result* result,
    const uint8_t** data_out,
    size_t* len_out
);

/* Structured error diagnostics carried by a failed lattice_database_query_packed result. */
lattice_query_error_stage lattice_packed_result_error_stage(lattice_packed_result* result);
const char* lattice_packed_result_error_message(lattice_packed_result* result);
const char* lattice_packed_result_error_code(lattice_packed_result* result);
bool lattice_packed_result_error_has_location(
    lattice_packed_result* result,
    uint32_t* line_out,
    uint32_t* column_out,
    uint32_t* length_out
);

/* Free a packed query result handle. */
void lattice_packed_result_free(lattice_packed_result* result);

/*
 * GraphRAG context retrieval and Personalized PageRank operations
 */

typedef struct {
    const char* query_text;
    size_t query_text_len;
    const char* fts_label;
    const char* fts_property;
    const float* query_vector;
    uint32_t query_vector_dims;
    const char* vector_label;
    const char* vector_property;
    const lattice_node_id* seed_node_ids;
    size_t seed_count;
    double damping;
    double epsilon;
    uint16_t max_hops;
    uint32_t max_nodes;
    uint32_t max_tokens;
    bool penalize_hubs;
    bool use_hash_embed;
    bool active_only;
    bool has_as_of_ms;
    int64_t as_of_ms;
} lattice_context_options;

/* Extended GraphRAG context retrieval options adding continuous Ebbinghaus
 * recency time-decay and numeric importance property weighting. Set
 * `struct_size = sizeof(lattice_context_options_v2)`. */
typedef struct {
    size_t struct_size;
    const char* query_text;
    size_t query_text_len;
    const char* fts_label;
    const char* fts_property;
    const float* query_vector;
    uint32_t query_vector_dims;
    const char* vector_label;
    const char* vector_property;
    const lattice_node_id* seed_node_ids;
    size_t seed_count;
    double damping;
    double epsilon;
    uint16_t max_hops;
    uint32_t max_nodes;
    uint32_t max_tokens;
    bool penalize_hubs;
    bool use_hash_embed;
    bool active_only;
    bool has_as_of_ms;
    int64_t as_of_ms;
    uint64_t recency_half_life_ms;
    bool has_reference_time_ms;
    int64_t reference_time_ms;
    const char* recency_property;
    const char* importance_property;
    double importance_weight;
} lattice_context_options_v2;

/* Extended GraphRAG context retrieval options v3 adding native local GGUF
 * embeddings and second-stage GGUF cross-encoder reranking. Set
 * `struct_size = sizeof(lattice_context_options_v3)`. */
typedef struct {
    size_t struct_size;
    const char* query_text;
    size_t query_text_len;
    const char* fts_label;
    const char* fts_property;
    const float* query_vector;
    uint32_t query_vector_dims;
    const char* vector_label;
    const char* vector_property;
    const lattice_node_id* seed_node_ids;
    size_t seed_count;
    double damping;
    double epsilon;
    uint16_t max_hops;
    uint32_t max_nodes;
    uint32_t max_tokens;
    bool penalize_hubs;
    bool use_hash_embed;
    bool active_only;
    bool has_as_of_ms;
    int64_t as_of_ms;
    uint64_t recency_half_life_ms;
    bool has_reference_time_ms;
    int64_t reference_time_ms;
    const char* recency_property;
    const char* importance_property;
    double importance_weight;
    bool use_local_embed;
    const char* embed_model;
    bool use_local_rerank;
    const char* rerank_model;
    const char* rerank_property;
} lattice_context_options_v3;

/* Extended GraphRAG context retrieval options v4 adding numeric temporal
 * interval overlap (`[window_start_ms, window_end_ms]`) and pre-filtered
 * multi-tenant property pushdown (`filter_property`, `filter_value`). Set
 * `struct_size = sizeof(lattice_context_options_v4)`. */
typedef struct {
    size_t struct_size;
    const char* query_text;
    size_t query_text_len;
    const char* fts_label;
    const char* fts_property;
    const float* query_vector;
    uint32_t query_vector_dims;
    const char* vector_label;
    const char* vector_property;
    const lattice_node_id* seed_node_ids;
    size_t seed_count;
    double damping;
    double epsilon;
    uint16_t max_hops;
    uint32_t max_nodes;
    uint32_t max_tokens;
    bool penalize_hubs;
    bool use_hash_embed;
    bool active_only;
    bool has_as_of_ms;
    int64_t as_of_ms;
    uint64_t recency_half_life_ms;
    bool has_reference_time_ms;
    int64_t reference_time_ms;
    const char* recency_property;
    const char* importance_property;
    double importance_weight;
    bool use_local_embed;
    const char* embed_model;
    bool use_local_rerank;
    const char* rerank_model;
    const char* rerank_property;
    bool has_window_start;
    int64_t window_start_ms;
    bool has_window_end;
    int64_t window_end_ms;
    bool window_strict;
    const char* filter_property;
    lattice_value filter_value;
} lattice_context_options_v4;

/* Forward-Push Local Personalized PageRank (Andersen-Chung-Lang) */
lattice_error lattice_graph_ppr(
    lattice_database* db,
    const lattice_node_id* seed_ids,
    const double* seed_weights,
    size_t seed_count,
    double damping,
    double epsilon,
    uint16_t max_hops,
    uint32_t max_results,
    bool penalize_hubs,
    lattice_ppr_result** result_out
);

lattice_error lattice_graph_ppr_txn(
    lattice_txn* txn,
    const lattice_node_id* seed_ids,
    const double* seed_weights,
    size_t seed_count,
    double damping,
    double epsilon,
    uint16_t max_hops,
    uint32_t max_results,
    bool penalize_hubs,
    lattice_ppr_result** result_out
);

uint32_t lattice_ppr_result_count(lattice_ppr_result* result);

lattice_error lattice_ppr_result_get(
    lattice_ppr_result* result,
    uint32_t index,
    lattice_node_id* node_id_out,
    double* score_out,
    uint16_t* hop_out,
    bool* is_seed_out
);

void lattice_ppr_result_free(lattice_ppr_result* result);

/* One-call hybrid BM25 + HNSW Vector + RRF + Local PPR budgeted GraphRAG context retrieval */
lattice_error lattice_retrieve_context(
    lattice_database* db,
    const lattice_context_options* options,
    lattice_context_result** result_out
);

lattice_error lattice_retrieve_context_txn(
    lattice_txn* txn,
    const lattice_context_options* options,
    lattice_context_result** result_out
);

lattice_error lattice_retrieve_context_v2(
    lattice_database* db,
    const lattice_context_options_v2* options,
    lattice_context_result** result_out
);

lattice_error lattice_retrieve_context_txn_v2(
    lattice_txn* txn,
    const lattice_context_options_v2* options,
    lattice_context_result** result_out
);

lattice_error lattice_retrieve_context_v3(
    lattice_database* db,
    const lattice_context_options_v3* options,
    lattice_context_result** result_out
);

lattice_error lattice_retrieve_context_txn_v3(
    lattice_txn* txn,
    const lattice_context_options_v3* options,
    lattice_context_result** result_out
);

lattice_error lattice_retrieve_context_v4(
    lattice_database* db,
    const lattice_context_options_v4* options,
    lattice_context_result** result_out
);

lattice_error lattice_retrieve_context_txn_v4(
    lattice_txn* txn,
    const lattice_context_options_v4* options,
    lattice_context_result** result_out
);

uint32_t lattice_context_result_node_count(lattice_context_result* result);

lattice_error lattice_context_result_get_node(
    lattice_context_result* result,
    uint32_t index,
    lattice_node_id* node_id_out,
    double* score_out,
    uint16_t* hop_out,
    bool* is_seed_out
);

uint32_t lattice_context_result_edge_count(lattice_context_result* result);

lattice_error lattice_context_result_get_edge(
    lattice_context_result* result,
    uint32_t index,
    lattice_edge_id* edge_id_out,
    lattice_node_id* source_out,
    lattice_node_id* target_out,
    const char** edge_type_out,
    uint32_t* edge_type_len_out
);

lattice_error lattice_context_result_text(
    lattice_context_result* result,
    const char** text_out,
    size_t* len_out
);

lattice_error lattice_context_result_json(
    lattice_context_result* result,
    const char** json_out,
    size_t* len_out
);

lattice_error lattice_context_result_stats(
    lattice_context_result* result,
    uint32_t* estimated_tokens_out,
    bool* truncated_out
);

void lattice_context_result_free(lattice_context_result* result);

/*
 * Semantic & lexical entity resolution (`lattice_resolve_entity`)
 */

typedef enum {
    LATTICE_ENTITY_MATCH_NONE = 0,
    LATTICE_ENTITY_MATCH_EXACT = 1,
    LATTICE_ENTITY_MATCH_ALIAS = 2,
    LATTICE_ENTITY_MATCH_FUZZY = 3,
    LATTICE_ENTITY_MATCH_SEMANTIC = 4,
    LATTICE_ENTITY_MATCH_CREATED = 5
} lattice_entity_match_kind;

typedef struct {
    size_t struct_size;
    const char* label;
    const char* name;
    size_t name_len;
    const char* name_property;      /* NULL = "name" */
    const char* aliases_property;   /* NULL = "aliases", "" = disabled */
    const char* vector_property;    /* NULL = global index (if any) */
    const float* query_vector;
    uint32_t query_vector_dims;
    uint32_t max_edit_distance;     /* 0 = default 2 (unless disable_fuzzy is true) */
    float max_vector_distance;      /* 0.0f = default 0.15f */
    bool disable_fuzzy;
    bool use_hash_embed;
    bool create_if_missing;
    bool record_alias;
} lattice_resolve_entity_options;

typedef struct {
    bool found;
    bool created;
    lattice_node_id node_id;
    lattice_entity_match_kind match_kind;
    double confidence;
} lattice_resolve_entity_result;

lattice_error lattice_resolve_entity(
    lattice_txn* txn,
    const lattice_resolve_entity_options* options,
    lattice_resolve_entity_result* result_out
);

/*
 * Incremental directory, codebase, and Markdown knowledge-graph indexer
 */

typedef struct {
    size_t struct_size;
    size_t max_file_bytes;      /* 0 = default 2 MiB */
    size_t chunk_max_chars;     /* 0 = default 1600 */
    const char* embed_model;    /* NULL = default when use_local_embed is true */
    uint16_t hash_embed_dims;   /* 0 = default 128 */
    bool disable_prune_deleted; /* false = prune deleted files */
    bool disable_gitignore;     /* false = respect root .gitignore */
    bool use_hash_embed;
    bool use_local_embed;
} lattice_index_options;

typedef struct {
    uint64_t files_scanned;
    uint64_t files_added;
    uint64_t files_updated;
    uint64_t files_unchanged;
    uint64_t files_deleted;
    uint64_t files_skipped;
    uint64_t sections_created;
    uint64_t symbols_created;
    uint64_t links_created;
    uint64_t embeddings_computed;
    uint64_t duration_ns;
} lattice_index_stats;

lattice_error lattice_index_directory(
    lattice_database* db,
    const char* dir_path,
    const lattice_index_options* options,
    lattice_index_stats* stats_out
);

/*
 * Incremental multi-level Leiden community hierarchy materialization (Global GraphRAG)
 */

typedef struct {
    size_t struct_size;             /* 0 or sizeof(lattice_hierarchy_options) */
    uint8_t levels;                 /* 0 = default 2 (valid range: 1..4) */
    double base_resolution;         /* 0.0 = default 1.0 */
    double resolution_scale;        /* 0.0 = default 0.35 */
    const char* label;              /* NULL = all non-Community labels */
    const char* relationship_type;  /* NULL = all relationship types */
    uint32_t summary_max_entities;  /* 0 = default 8 */
    bool disable_incremental;       /* false = skip unchanged communities via __lattice_changes */
} lattice_hierarchy_options;

typedef struct {
    uint32_t levels_built;
    uint32_t communities_created;
    uint32_t communities_updated;
    uint32_t communities_unchanged;
    uint32_t communities_removed;
    double modularity;
} lattice_hierarchy_stats;

/* Materialize or incrementally refresh the multi-level `:Community` hierarchy.
 * Unchanged communities keep custom summaries and `dirty = false`; retrieveContext
 * automatically blends Global `:Community` themes with Local PPR neighborhoods. */
lattice_error lattice_refresh_hierarchy(
    lattice_database* db,
    const lattice_hierarchy_options* options,
    lattice_hierarchy_stats* stats_out
);

/* Attach a custom (e.g. LLM-generated) thematic summary to a `:Community` node,
 * clearing `dirty = false` and stamping `summarized_at`. */
lattice_error lattice_set_community_summary(
    lattice_database* db,
    lattice_node_id community_node_id,
    const char* summary,
    size_t summary_len
);

lattice_error lattice_set_community_summary_txn(
    lattice_txn* txn,
    lattice_node_id community_node_id,
    const char* summary,
    size_t summary_len
);

/*
 * Incremental encrypted (`LENC` zero-knowledge) & plaintext (`.ltdb`) snapshot deltas
 *
 * All `uint8_t**` output buffers are owned by the caller and must be released
 * with `lattice_free_bytes(ptr, len)`.
 */

typedef struct {
    bool is_encrypted;
    bool is_bootstrap;
    uint32_t header_size;
    uint32_t block_size;
    uint32_t base_blocks;
    uint32_t target_blocks;
    uint32_t changed_blocks;
    uint32_t unchanged_blocks;
    uint8_t db_id[16];
    uint64_t delta_bytes;
    uint64_t target_file_bytes;
    uint32_t expected_target_crc32c;
    uint32_t delta_crc32c;
    double savings_ratio;
} lattice_snapshot_delta_info;

lattice_error lattice_database_snapshot_manifest(
    lattice_database* db,
    uint8_t** manifest_out,
    size_t* manifest_len_out
);

lattice_error lattice_database_snapshot_diff(
    lattice_database* db,
    const uint8_t* base_manifest,
    size_t base_manifest_len,
    uint8_t** delta_out,
    size_t* delta_len_out
);

lattice_error lattice_snapshot_manifest_bytes(
    const uint8_t* db_bytes,
    size_t db_len,
    uint8_t** manifest_out,
    size_t* manifest_len_out
);

lattice_error lattice_snapshot_diff_bytes(
    const uint8_t* base_manifest,
    size_t base_manifest_len,
    const uint8_t* target_bytes,
    size_t target_len,
    uint8_t** delta_out,
    size_t* delta_len_out
);

lattice_error lattice_snapshot_apply_bytes(
    const uint8_t* base_bytes,
    size_t base_len,
    const uint8_t* delta_bytes,
    size_t delta_len,
    uint8_t** target_out,
    size_t* target_len_out
);

lattice_error lattice_snapshot_inspect_delta(
    const uint8_t* delta_bytes,
    size_t delta_len,
    lattice_snapshot_delta_info* info_out
);

/*
 * Query cache operations
 */

/* Clear the query cache */
lattice_error lattice_query_cache_clear(lattice_database* db);

/* Get query cache statistics */
lattice_error lattice_query_cache_stats(
    lattice_database* db,
    uint32_t* entries_out,
    uint64_t* hits_out,
    uint64_t* misses_out
);

/*
 * Engine observability, Prometheus/OpenMetrics export & slow-query flight recorder
 */

/* Export a structured JSON observability snapshot (storage, buffer pool, WAL,
 * transactions, query cache, microsecond latency histograms, stream consumer
 * lag, and slow-query flight recorder). Free `*json_out` with
 * lattice_free_string(). `len_out` may be NULL. */
lattice_error lattice_database_metrics_json(
    lattice_database* db,
    char** json_out,
    size_t* len_out
);

/* Export engine telemetry in Prometheus / OpenMetrics text exposition format
 * (version 0.0.4). Free `*text_out` with lattice_free_string(). `len_out` may
 * be NULL. */
lattice_error lattice_database_metrics_prometheus(
    lattice_database* db,
    char** text_out,
    size_t* len_out
);

/* Reset cumulative observability counters, latency histograms, and recorded
 * slow queries while preserving live gauges. */
lattice_error lattice_database_metrics_reset(lattice_database* db);

/* Configure the slow-query flight recorder threshold in microseconds.
 * Set to 0 to capture every executed query (bounded ring buffer of 32 queries). */
lattice_error lattice_database_set_slow_query_threshold_us(
    lattice_database* db,
    uint64_t threshold_us
);

/* Clear all entries currently held in the slow-query flight recorder. */
lattice_error lattice_database_clear_slow_queries(lattice_database* db);

/*
 * Content-addressed immutable blobs and zero-copy spans
 */

/* Store bytes or UTF-8 text as a BLAKE3-deduplicated immutable blob inside an
 * active read-write transaction and write its full span (`offset = 0`,
 * `length = len`) to `*span_out`. When `is_text` is true, `data[0..len]` must
 * be valid UTF-8. Unreferenced staged blobs are discarded if not attached to a
 * committed node or relationship. */
lattice_error lattice_blob_put(
    lattice_txn* txn,
    const uint8_t* data,
    size_t len,
    bool is_text,
    lattice_span* span_out
);

/* Read `[slice_offset .. slice_offset + max_len)` within `span` into `buf_out`
 * without loading untouched chunks. Pass `txn = NULL` for a committed snapshot
 * read, or an active transaction handle to read staged uncommitted blobs too.
 * `bytes_read_out` receives the clamped byte count copied; `is_text_out` may be
 * NULL. */
lattice_error lattice_span_read(
    lattice_database* db,
    lattice_txn* txn,
    lattice_span span,
    uint32_t slice_offset,
    uint32_t max_len,
    uint8_t* buf_out,
    size_t* bytes_read_out,
    bool* is_text_out
);

/* Repack fragmented (<50% live) packed small-blob chunks without rewriting any
 * graph node or relationship records. `chunks_compacted_out` and
 * `bytes_reclaimed_out` may each be NULL. */
lattice_error lattice_blobs_gc(
    lattice_database* db,
    uint64_t* chunks_compacted_out,
    uint64_t* bytes_reclaimed_out
);

/*
 * Utility functions
 */

/* Get version string */
const char* lattice_version(void);

/* Get last error message */
const char* lattice_error_message(lattice_error code);

/* Execute the embedded `lattice` CLI with `argv[0..argc]` (NUL-terminated UTF-8
 * strings, with `argv[0]` as the program name). Returns the CLI exit code
 * (0 on success, non-zero on error). Enables zero-install CLI / MCP / Studio
 * entrypoints in Python (`uvx latticedb ...`) and Node (`npx @hajewski/latticedb ...`). */
int lattice_cli_run(int argc, const char* const* argv);

#ifdef __cplusplus
}
#endif

#endif /* LATTICE_H */
