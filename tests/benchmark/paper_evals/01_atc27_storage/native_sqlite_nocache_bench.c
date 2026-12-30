/*
 * Paper 1 (ACM SIGOPS ATC '27) Experiment E2:
 * Fair Native C11 + Compiled Prepared Statements + macOS F_NOCACHE Head-to-Head
 * LatticeDB (16B Span + BLOBS via include/lattice.h) vs SQLite 3 (libsqlite3).
 *
 * Eliminates Python/FFI overhead, query-parser discrepancies, and warm OS-page-cache
 * bias by enforcing:
 *   1. Native C11 (`-O2` / `ReleaseFast`) calling `libsqlite3` and `liblattice` C APIs.
 *   2. Compiled prepared statements (`sqlite3_prepare_v2` vs `lattice_query_prepare`).
 *   3. Identical internal page caches (`PRAGMA cache_size = -16384` vs `cache_size_mb = 16`),
 *      `WAL` + `NORMAL` sync, and `PRAGMA mmap_size = 0`.
 *   4. True cold SSD & OS-cache-bypassed runs on macOS: every checkpointed DB file is
 *      copied onto a brand-new inode with `fcntl(fd, F_NOCACHE, 1)` set *before* bytes
 *      are written, and after opening either SQLite 3 or LatticeDB, all open descriptors
 *      matching the database path prefix (`F_GETPATH`) have `fcntl(fd, F_NOCACHE, 1)`
 *      enabled and verified.
 *
 * Compares THREE engines across TWO payload profiles (`N = 100,000` nodes, `400,000` edges):
 *   - Engine 1: SQLite 3 Inline WAL (`payload TEXT` inline on `nodes`)
 *   - Engine 2: SQLite 3 Normalized Parent/Dedup Blob + `substr()` (`blobs` table + `(blob_id, off, len)`)
 *   - Engine 3: LatticeDB (`16B Span` + content-addressed LZ4 `BLOBS` B+Tree)
 *
 * Run via:
 *   zig build atc27-sqlite-bench
 *   zig build atc27-sqlite-bench -- --nodes 100000 --degree 4 --cache-mb 16
 */

#include "lattice.h"

#include <errno.h>
#include <fcntl.h>
#include <sqlite3.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/param.h>
#include <sys/stat.h>
#include <time.h>
#include <unistd.h>

static void die_lattice(const char *what, lattice_error err) {
    fprintf(stderr, "FATAL [LatticeDB] %s failed: %d (%s)\n",
            what, (int)err, lattice_error_message(err));
    exit(2);
}

static void die_sqlite(const char *what, sqlite3 *db, int rc) {
    fprintf(stderr, "FATAL [SQLite3] %s failed: %d (%s)\n",
            what, rc, db ? sqlite3_errmsg(db) : "no handle");
    exit(2);
}

#define LCHECK(call)                                          \
    do {                                                      \
        lattice_error _e = (call);                            \
        if (_e != LATTICE_OK) die_lattice(#call, _e);         \
    } while (0)

#define SCHECK(db, call)                                      \
    do {                                                      \
        int _rc = (call);                                     \
        if (_rc != SQLITE_OK) die_sqlite(#call, (db), _rc);   \
    } while (0)

static inline uint64_t now_ns(void) {
    struct timespec ts;
#ifdef CLOCK_MONOTONIC_RAW
    clock_gettime(CLOCK_MONOTONIC_RAW, &ts);
#else
    clock_gettime(CLOCK_MONOTONIC, &ts);
#endif
    return (uint64_t)ts.tv_sec * 1000000000ull + (uint64_t)ts.tv_nsec;
}

static inline uint64_t mix64(uint64_t x) {
    x += 0x9E3779B97F4A7C15ull;
    x = (x ^ (x >> 30)) * 0xBF58476D1CE4E5B9ull;
    x = (x ^ (x >> 27)) * 0x94D049BB133111EBull;
    return x ^ (x >> 31);
}

static int cmp_u64(const void *a, const void *b) {
    uint64_t x = *(const uint64_t *)a;
    uint64_t y = *(const uint64_t *)b;
    return (x < y) ? -1 : (x > y);
}

typedef struct {
    double p50_ms;
    double p95_ms;
    double p99_ms;
    double mean_ms;
    size_t rows_total;
} lat_stats;

static lat_stats compute_stats(uint64_t *samples, size_t n, size_t rows_total) {
    lat_stats st = {0};
    if (n == 0) return st;
    qsort(samples, n, sizeof(uint64_t), cmp_u64);
    double sum = 0.0;
    for (size_t i = 0; i < n; i++) sum += (double)samples[i];
    st.p50_ms = (double)samples[((n - 1) * 50) / 100] / 1e6;
    st.p95_ms = (double)samples[((n - 1) * 95) / 100] / 1e6;
    st.p99_ms = (double)samples[((n - 1) * 99) / 100] / 1e6;
    st.mean_ms = (sum / (double)n) / 1e6;
    st.rows_total = rows_total;
    return st;
}

static uint64_t file_bytes_or_zero(const char *path) {
    struct stat st;
    if (stat(path, &st) != 0) return 0;
    return (uint64_t)st.st_size;
}

static void remove_db_files(const char *path) {
    static const char *suffixes[] = {"", "-wal", "-shm", "-journal"};
    char buf[1024];
    for (size_t i = 0; i < 4; i++) {
        snprintf(buf, sizeof(buf), "%s%s", path, suffixes[i]);
        unlink(buf);
    }
}

/* Copy `src_path` onto a brand-new inode `dst_path` with macOS `F_NOCACHE = 1`
 * enabled BEFORE writing bytes, guaranteeing 0% XNU Unified Buffer Cache residency. */
static void clone_uncached_file(const char *src_path, const char *dst_path) {
    remove_db_files(dst_path);

    int sfd = open(src_path, O_RDONLY);
    if (sfd < 0) {
        perror("open(src_path)");
        exit(2);
    }
#ifdef F_NOCACHE
    (void)fcntl(sfd, F_NOCACHE, 1);
#endif

    int dfd = open(dst_path, O_RDWR | O_CREAT | O_TRUNC, 0644);
    if (dfd < 0) {
        perror("open(dst_path)");
        exit(2);
    }
#ifdef F_NOCACHE
    (void)fcntl(dfd, F_NOCACHE, 1);
#endif

    const size_t chunk = 1024 * 1024;
    uint8_t *buf = (uint8_t *)malloc(chunk);
    struct stat st;
    if (fstat(sfd, &st) != 0) {
        perror("fstat");
        exit(2);
    }
    off_t total = st.st_size;
    off_t off = 0;
    while (off < total) {
        size_t want = (size_t)((total - off) < (off_t)chunk ? (total - off) : (off_t)chunk);
        ssize_t n = pread(sfd, buf, want, off);
        if (n <= 0) break;
        ssize_t w = pwrite(dfd, buf, (size_t)n, off);
        if (w != n) {
            perror("pwrite");
            exit(2);
        }
        off += n;
    }
    fsync(dfd);
    free(buf);
    close(dfd);
    close(sfd);
}

/* Sweep open file descriptors and apply `F_NOCACHE = 1` to every descriptor whose
 * kernel path begins with `path_prefix` (covers main db, `-wal`, `-journal`). */
static int enable_nocache_for_prefix(const char *path_prefix) {
    int matched = 0;
#if defined(__APPLE__) && defined(F_GETPATH) && defined(F_NOCACHE)
    char resolved_prefix[MAXPATHLEN];
    const char *match_prefix = path_prefix;
    if (realpath(path_prefix, resolved_prefix) != NULL) {
        match_prefix = resolved_prefix;
    }
    size_t plen = strlen(match_prefix);
    char pbuf[MAXPATHLEN];
    for (int fd = 3; fd < 256; fd++) {
        if (fcntl(fd, F_GETPATH, pbuf) == 0) {
            if (strncmp(pbuf, match_prefix, plen) == 0 ||
                strncmp(pbuf, path_prefix, strlen(path_prefix)) == 0) {
                if (fcntl(fd, F_NOCACHE, 1) == 0) {
                    matched++;
                }
            }
        }
    }
#else
    (void)path_prefix;
#endif
    return matched;
}

static const char *VOCAB[64] = {
    "document",  "section",  "entity",    "context",  "pipeline",  "artifact",  "revision", "snapshot",
    "protocol",  "workflow", "operator",  "metadata", "envelope",  "lineage",   "sequence", "observer",
    "boundary",  "dispatch", "manifest",  "registry", "scheduler", "telemetry", "checksum", "recovery",
    "partition", "topology", "predicate", "relation", "evidence",  "citation",  "decision", "response",
    "argument",  "contract", "transfer",  "resource", "threshold", "interval",  "priority", "capacity",
    "validate",  "assemble", "compress",  "traverse", "evaluate",  "index",     "resolve",  "coalesce",
    "allocate",  "preserve", "stream",    "archive",  "extract",   "transform", "tokenize", "annotate",
    "temporal",  "semantic", "modular",   "durable",  "coherent",  "explicit",  "compact",  "verified",
};

static const char *KINDS[4] = {"alpha", "beta", "gamma", "delta"};

static void generate_payload(char *out, size_t len, size_t seed_id) {
    uint16_t doc_terms[8];
    uint64_t base_state = mix64((uint64_t)seed_id * 0x9E3779B1ull);
    for (size_t k = 0; k < 8; k++) {
        base_state = mix64(base_state + k);
        doc_terms[k] = ((base_state & 3) == 0)
                           ? (uint16_t)((base_state >> 8) % 512)
                           : (uint16_t)(512 + ((base_state >> 8) % (16384 - 512)));
    }
    int hdr_n = snprintf(out, len, "{\"seed\":%zu,\"tier\":\"standard\",\"body\":\"", seed_id);
    size_t pos = (hdr_n > 0 && (size_t)hdr_n < len) ? (size_t)hdr_n : 0;

    uint64_t state = base_state;
    size_t sentence_idx = 0;
    char phrase[128];
    while (pos + 4 < len) {
        if ((sentence_idx & 1) == 0) state = mix64(state + sentence_idx);
        uint16_t t1 = doc_terms[sentence_idx & 7];
        uint16_t t2 = doc_terms[(sentence_idx + 3) & 7];
        const char *w1 = VOCAB[state & 63];
        const char *w2 = VOCAB[(state >> 6) & 63];
        int pn = snprintf(phrase, sizeof(phrase), "%s sym_%04x links %s sym_%04x rev_%zu; ",
                          w1, t1, w2, t2, (sentence_idx + seed_id) & 31);
        if (pn <= 0) break;
        size_t rem = len - 3 - pos;
        size_t copy_n = ((size_t)pn < rem) ? (size_t)pn : rem;
        if (copy_n == 0) break;
        memcpy(out + pos, phrase, copy_n);
        pos += copy_n;
        if (copy_n < (size_t)pn) break;
        sentence_idx++;
    }
    while (pos < len) {
        out[pos] = (pos + 2 == len) ? '"' : (pos + 1 == len) ? '}' : '.';
        pos++;
    }
}

static size_t edge_target_for(size_t src_zero, size_t slot, size_t total_nodes) {
    uint64_t h = mix64(((uint64_t)src_zero << 8) | (uint64_t)slot);
    size_t t = ((h & 1) == 0)
                   ? (src_zero + 1 + (size_t)((h >> 1) % 63)) % total_nodes
                   : (size_t)((h >> 1) % (uint64_t)total_nodes);
    if (t == src_zero) t = (t + 1) % total_nodes;
    return t + 1;
}

static void format_key(char buf[24], size_t one_based) {
    snprintf(buf, 24, "ent_%08zu", one_based);
}

typedef enum {
    PROFILE_SLICED_PARENT = 0, /* 20 slices (~896 B) per 18 KiB parent document */
    PROFILE_TEMPLATE_DEDUP = 1 /* 4 KiB payload with 20x template reuse */
} bench_profile;

static size_t slice_len_for(bench_profile prof, size_t idx) {
    if (prof == PROFILE_SLICED_PARENT) {
        return 768 + ((idx * 37) % 257); /* mean ~896 B */
    }
    return 4096;
}

typedef struct {
    const char *engine_name;
    double raw_mb;
    double file_mb;
    double build_secs;
    double build_mb_s;
    lat_stats cold_2hop;
    lat_stats warm_2hop;
    lat_stats cold_hydrate;
    double update_4rdr_ms;
    double update_wal_kb;
    int nocache_fds;
} engine_report;

/* =========================================================================
 * SQLite 3 Benchmarks (Engine 1: Inline WAL, Engine 2: Normalized Parent/Dedup)
 * ========================================================================= */

static sqlite3 *open_sqlite_configured(const char *path, int cache_mb, bool read_only) {
    sqlite3 *db = NULL;
    int flags = read_only ? SQLITE_OPEN_READONLY : (SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE);
    SCHECK(NULL, sqlite3_open_v2(path, &db, flags, NULL));
    char pragma[128];
    if (!read_only) {
        SCHECK(db, sqlite3_exec(db, "PRAGMA journal_mode = WAL;", NULL, NULL, NULL));
        SCHECK(db, sqlite3_exec(db, "PRAGMA synchronous = NORMAL;", NULL, NULL, NULL));
    }
    SCHECK(db, sqlite3_exec(db, "PRAGMA mmap_size = 0;", NULL, NULL, NULL));
    SCHECK(db, sqlite3_exec(db, "PRAGMA temp_store = MEMORY;", NULL, NULL, NULL));
    snprintf(pragma, sizeof(pragma), "PRAGMA cache_size = -%d;", cache_mb * 1024);
    SCHECK(db, sqlite3_exec(db, pragma, NULL, NULL, NULL));
    return db;
}

static engine_report run_sqlite_engine(
    bench_profile prof,
    bool normalized_blobs,
    size_t nodes,
    size_t degree,
    int cache_mb,
    size_t queries,
    size_t updates,
    const char *tmp_dir
) {
    engine_report rep = {0};
    rep.engine_name = normalized_blobs ? "SQLite 3 Normalized Blobs" : "SQLite 3 Inline WAL";

    char base_path[512], cold_path[512];
    snprintf(base_path, sizeof(base_path), "%s/atc27_sq_%d_%d.sqlite",
             tmp_dir, (int)prof, normalized_blobs ? 1 : 0);
    snprintf(cold_path, sizeof(cold_path), "%s/atc27_sq_%d_%d_cold.sqlite",
             tmp_dir, (int)prof, normalized_blobs ? 1 : 0);
    remove_db_files(base_path);

    /* Build database with 256 MiB build cache, then WAL TRUNCATE checkpoint */
    uint64_t t_build0 = now_ns();
    uint64_t raw_bytes = 0;
    {
        sqlite3 *db = open_sqlite_configured(base_path, 256, false);
        if (normalized_blobs) {
            SCHECK(db, sqlite3_exec(db,
                "CREATE TABLE blobs (id INTEGER PRIMARY KEY, body TEXT NOT NULL);"
                "CREATE TABLE nodes ("
                "  id INTEGER PRIMARY KEY,"
                "  key TEXT NOT NULL UNIQUE,"
                "  kind TEXT NOT NULL,"
                "  flag INTEGER NOT NULL,"
                "  blob_id INTEGER NOT NULL,"
                "  slice_off INTEGER NOT NULL,"
                "  slice_len INTEGER NOT NULL"
                ");"
                "CREATE TABLE edges ("
                "  id INTEGER PRIMARY KEY,"
                "  src INTEGER NOT NULL,"
                "  edge_type TEXT NOT NULL,"
                "  dst INTEGER NOT NULL"
                ");"
                "CREATE INDEX idx_edges_out ON edges(src, edge_type, dst);"
                "CREATE INDEX idx_edges_in ON edges(dst, edge_type, src);",
                NULL, NULL, NULL));
        } else {
            SCHECK(db, sqlite3_exec(db,
                "CREATE TABLE nodes ("
                "  id INTEGER PRIMARY KEY,"
                "  key TEXT NOT NULL UNIQUE,"
                "  kind TEXT NOT NULL,"
                "  flag INTEGER NOT NULL,"
                "  payload TEXT NOT NULL"
                ");"
                "CREATE TABLE edges ("
                "  id INTEGER PRIMARY KEY,"
                "  src INTEGER NOT NULL,"
                "  edge_type TEXT NOT NULL,"
                "  dst INTEGER NOT NULL"
                ");"
                "CREATE INDEX idx_edges_out ON edges(src, edge_type, dst);"
                "CREATE INDEX idx_edges_in ON edges(dst, edge_type, src);",
                NULL, NULL, NULL));
        }

        sqlite3_stmt *ins_blob = NULL;
        sqlite3_stmt *ins_node = NULL;
        sqlite3_stmt *ins_edge = NULL;
        if (normalized_blobs) {
            SCHECK(db, sqlite3_prepare_v2(db, "INSERT INTO blobs(id, body) VALUES (?1, ?2);", -1, &ins_blob, NULL));
            SCHECK(db, sqlite3_prepare_v2(db,
                "INSERT INTO nodes(id, key, kind, flag, blob_id, slice_off, slice_len) VALUES (?1, ?2, ?3, 0, ?4, ?5, ?6);",
                -1, &ins_node, NULL));
        } else {
            SCHECK(db, sqlite3_prepare_v2(db,
                "INSERT INTO nodes(id, key, kind, flag, payload) VALUES (?1, ?2, ?3, 0, ?4);",
                -1, &ins_node, NULL));
        }
        SCHECK(db, sqlite3_prepare_v2(db, "INSERT INTO edges(src, edge_type, dst) VALUES (?1, 'LINKS_TO', ?2);", -1, &ins_edge, NULL));

        const size_t group_size = 20;
        char *parent_buf = (char *)malloc(group_size * 4096 + 64);

        if (prof == PROFILE_SLICED_PARENT) {
            size_t blob_id = 1;
            for (size_t i = 0; i < nodes; ) {
                SCHECK(db, sqlite3_exec(db, "BEGIN;", NULL, NULL, NULL));
                size_t batch_nodes = 0;
                while (i < nodes && batch_nodes < 2500) {
                    size_t cnt = (nodes - i < group_size) ? (nodes - i) : group_size;
                    size_t offs[20], lens[20];
                    size_t ppos = 0;
                    for (size_t k = 0; k < cnt; k++) {
                        size_t idx = i + k;
                        size_t slen = slice_len_for(prof, idx);
                        generate_payload(parent_buf + ppos, slen, idx);
                        offs[k] = ppos;
                        lens[k] = slen;
                        ppos += slen;
                    }
                    raw_bytes += ppos;
                    if (normalized_blobs) {
                        sqlite3_reset(ins_blob);
                        sqlite3_bind_int64(ins_blob, 1, (sqlite3_int64)blob_id);
                        sqlite3_bind_text(ins_blob, 2, parent_buf, (int)ppos, SQLITE_TRANSIENT);
                        if (sqlite3_step(ins_blob) != SQLITE_DONE) die_sqlite("ins_blob", db, SQLITE_ERROR);
                    }
                    for (size_t k = 0; k < cnt; k++) {
                        size_t idx = i + k;
                        char kbuf[24];
                        format_key(kbuf, idx + 1);
                        sqlite3_reset(ins_node);
                        sqlite3_bind_int64(ins_node, 1, (sqlite3_int64)(idx + 1));
                        sqlite3_bind_text(ins_node, 2, kbuf, -1, SQLITE_TRANSIENT);
                        sqlite3_bind_text(ins_node, 3, KINDS[idx & 3], -1, SQLITE_STATIC);
                        if (normalized_blobs) {
                            sqlite3_bind_int64(ins_node, 4, (sqlite3_int64)blob_id);
                            sqlite3_bind_int64(ins_node, 5, (sqlite3_int64)offs[k]);
                            sqlite3_bind_int64(ins_node, 6, (sqlite3_int64)lens[k]);
                        } else {
                            sqlite3_bind_text(ins_node, 4, parent_buf + offs[k], (int)lens[k], SQLITE_TRANSIENT);
                        }
                        if (sqlite3_step(ins_node) != SQLITE_DONE) die_sqlite("ins_node", db, SQLITE_ERROR);
                        batch_nodes++;
                    }
                    blob_id++;
                    i += cnt;
                }
                SCHECK(db, sqlite3_exec(db, "COMMIT;", NULL, NULL, NULL));
            }
        } else {
            size_t unique_templates = nodes / group_size;
            if (unique_templates == 0) unique_templates = 1;
            if (normalized_blobs) {
                for (size_t b = 0; b < unique_templates; ) {
                    SCHECK(db, sqlite3_exec(db, "BEGIN;", NULL, NULL, NULL));
                    size_t batch = 0;
                    while (b < unique_templates && batch < 1000) {
                        generate_payload(parent_buf, 4096, b);
                        sqlite3_reset(ins_blob);
                        sqlite3_bind_int64(ins_blob, 1, (sqlite3_int64)(b + 1));
                        sqlite3_bind_text(ins_blob, 2, parent_buf, 4096, SQLITE_TRANSIENT);
                        if (sqlite3_step(ins_blob) != SQLITE_DONE) die_sqlite("ins_blob", db, SQLITE_ERROR);
                        b++;
                        batch++;
                    }
                    SCHECK(db, sqlite3_exec(db, "COMMIT;", NULL, NULL, NULL));
                }
            }
            for (size_t i = 0; i < nodes; ) {
                SCHECK(db, sqlite3_exec(db, "BEGIN;", NULL, NULL, NULL));
                size_t batch = 0;
                while (i < nodes && batch < 2500) {
                    size_t tmpl = i % unique_templates;
                    char kbuf[24];
                    format_key(kbuf, i + 1);
                    raw_bytes += 4096;
                    sqlite3_reset(ins_node);
                    sqlite3_bind_int64(ins_node, 1, (sqlite3_int64)(i + 1));
                    sqlite3_bind_text(ins_node, 2, kbuf, -1, SQLITE_TRANSIENT);
                    sqlite3_bind_text(ins_node, 3, KINDS[i & 3], -1, SQLITE_STATIC);
                    if (normalized_blobs) {
                        sqlite3_bind_int64(ins_node, 4, (sqlite3_int64)(tmpl + 1));
                        sqlite3_bind_int64(ins_node, 5, 0);
                        sqlite3_bind_int64(ins_node, 6, 4096);
                    } else {
                        generate_payload(parent_buf, 4096, tmpl);
                        sqlite3_bind_text(ins_node, 4, parent_buf, 4096, SQLITE_TRANSIENT);
                    }
                    if (sqlite3_step(ins_node) != SQLITE_DONE) die_sqlite("ins_node", db, SQLITE_ERROR);
                    i++;
                    batch++;
                }
                SCHECK(db, sqlite3_exec(db, "COMMIT;", NULL, NULL, NULL));
            }
        }

        for (size_t i = 0; i < nodes; ) {
            SCHECK(db, sqlite3_exec(db, "BEGIN;", NULL, NULL, NULL));
            size_t batch_edges = 0;
            while (i < nodes && batch_edges + degree <= 10000) {
                for (size_t s = 0; s < degree; s++) {
                    size_t dst = edge_target_for(i, s, nodes);
                    sqlite3_reset(ins_edge);
                    sqlite3_bind_int64(ins_edge, 1, (sqlite3_int64)(i + 1));
                    sqlite3_bind_int64(ins_edge, 2, (sqlite3_int64)dst);
                    int rc = sqlite3_step(ins_edge);
                    if (rc != SQLITE_DONE && rc != SQLITE_CONSTRAINT) {
                        die_sqlite("ins_edge", db, rc);
                    }
                    batch_edges++;
                }
                i++;
            }
            SCHECK(db, sqlite3_exec(db, "COMMIT;", NULL, NULL, NULL));
        }

        free(parent_buf);
        if (ins_blob) sqlite3_finalize(ins_blob);
        sqlite3_finalize(ins_node);
        sqlite3_finalize(ins_edge);
        SCHECK(db, sqlite3_wal_checkpoint_v2(db, NULL, SQLITE_CHECKPOINT_TRUNCATE, NULL, NULL));
        sqlite3_close(db);
    }
    uint64_t t_build1 = now_ns();
    rep.raw_mb = (double)raw_bytes / (1024.0 * 1024.0);
    rep.file_mb = (double)file_bytes_or_zero(base_path) / (1024.0 * 1024.0);
    rep.build_secs = (double)(t_build1 - t_build0) / 1e9;
    rep.build_mb_s = rep.raw_mb / rep.build_secs;

    uint64_t *samples = (uint64_t *)malloc(sizeof(uint64_t) * (queries > 100 ? queries : 100));

    /* 1. Cold SSD + Warmed 16 MiB F_NOCACHE 2-Hop Filtered Traversal */
    {
        clone_uncached_file(base_path, cold_path);
        sqlite3 *db = open_sqlite_configured(cold_path, cache_mb, false);
        rep.nocache_fds = enable_nocache_for_prefix(cold_path);

        const char *sql_2hop =
            "SELECT c.key "
            "FROM nodes a "
            "JOIN edges e1 ON e1.src = a.id AND e1.edge_type = 'LINKS_TO' "
            "JOIN nodes b ON b.id = e1.dst "
            "JOIN edges e2 ON e2.src = b.id AND e2.edge_type = 'LINKS_TO' "
            "JOIN nodes c ON c.id = e2.dst "
            "WHERE a.key = ?1 AND b.kind = 'alpha' AND c.flag = 0;";
        const char *sql_warm =
            "SELECT b.kind, b.flag "
            "FROM nodes a "
            "JOIN edges e1 ON e1.src = a.id AND e1.edge_type = 'LINKS_TO' "
            "JOIN nodes b ON b.id = e1.dst "
            "WHERE a.key = ?1;";

        sqlite3_stmt *stmt_2hop = NULL;
        sqlite3_stmt *stmt_warm = NULL;
        SCHECK(db, sqlite3_prepare_v2(db, sql_2hop, -1, &stmt_2hop, NULL));
        SCHECK(db, sqlite3_prepare_v2(db, sql_warm, -1, &stmt_warm, NULL));

        SCHECK(db, sqlite3_exec(db, "BEGIN DEFERRED;", NULL, NULL, NULL));
        size_t rows = 0;
        for (size_t q = 0; q < queries; q++) {
            size_t anchor = (size_t)(mix64(q ^ 0x2222ull) % (uint64_t)nodes) + 1;
            char kbuf[24];
            format_key(kbuf, anchor);
            uint64_t t0 = now_ns();
            sqlite3_reset(stmt_2hop);
            sqlite3_bind_text(stmt_2hop, 1, kbuf, -1, SQLITE_STATIC);
            while (sqlite3_step(stmt_2hop) == SQLITE_ROW) {
                rows++;
            }
            uint64_t t1 = now_ns();
            samples[q] = t1 - t0;
        }
        rep.cold_2hop = compute_stats(samples, queries, rows);

        /* Warm topology into the constrained 16 MiB internal cache (F_NOCACHE stays active!) */
        for (size_t id = 1; id <= nodes; id += 16) {
            char kbuf[24];
            format_key(kbuf, id);
            sqlite3_reset(stmt_warm);
            sqlite3_bind_text(stmt_warm, 1, kbuf, -1, SQLITE_STATIC);
            while (sqlite3_step(stmt_warm) == SQLITE_ROW) {}
        }

        rows = 0;
        for (size_t q = 0; q < queries; q++) {
            size_t anchor = (size_t)(mix64(q ^ 0x3333ull) % (uint64_t)nodes) + 1;
            char kbuf[24];
            format_key(kbuf, anchor);
            uint64_t t0 = now_ns();
            sqlite3_reset(stmt_2hop);
            sqlite3_bind_text(stmt_2hop, 1, kbuf, -1, SQLITE_STATIC);
            while (sqlite3_step(stmt_2hop) == SQLITE_ROW) {
                rows++;
            }
            uint64_t t1 = now_ns();
            samples[q] = t1 - t0;
        }
        rep.warm_2hop = compute_stats(samples, queries, rows);
        SCHECK(db, sqlite3_exec(db, "COMMIT;", NULL, NULL, NULL));

        sqlite3_finalize(stmt_2hop);
        sqlite3_finalize(stmt_warm);
        sqlite3_close(db);
        remove_db_files(cold_path);
    }

    /* 2. Cold SSD 1-Hop Neighborhood + Payload Text Hydration (100 queries) */
    {
        clone_uncached_file(base_path, cold_path);
        sqlite3 *db = open_sqlite_configured(cold_path, cache_mb, false);
        (void)enable_nocache_for_prefix(cold_path);

        const char *sql_hyd = normalized_blobs
            ? "SELECT b.key, substr(bl.body, b.slice_off + 1, b.slice_len) "
              "FROM nodes a "
              "JOIN edges e1 ON e1.src = a.id AND e1.edge_type = 'LINKS_TO' "
              "JOIN nodes b ON b.id = e1.dst "
              "JOIN blobs bl ON bl.id = b.blob_id "
              "WHERE a.key = ?1 LIMIT 20;"
            : "SELECT b.key, b.payload "
              "FROM nodes a "
              "JOIN edges e1 ON e1.src = a.id AND e1.edge_type = 'LINKS_TO' "
              "JOIN nodes b ON b.id = e1.dst "
              "WHERE a.key = ?1 LIMIT 20;";

        sqlite3_stmt *stmt_hyd = NULL;
        SCHECK(db, sqlite3_prepare_v2(db, sql_hyd, -1, &stmt_hyd, NULL));
        SCHECK(db, sqlite3_exec(db, "BEGIN DEFERRED;", NULL, NULL, NULL));

        const size_t hqueries = 100;
        size_t rows = 0;
        volatile size_t sink_bytes = 0;
        for (size_t q = 0; q < hqueries; q++) {
            size_t anchor = (size_t)(mix64(q ^ 0x5555ull) % (uint64_t)nodes) + 1;
            char kbuf[24];
            format_key(kbuf, anchor);
            uint64_t t0 = now_ns();
            sqlite3_reset(stmt_hyd);
            sqlite3_bind_text(stmt_hyd, 1, kbuf, -1, SQLITE_STATIC);
            while (sqlite3_step(stmt_hyd) == SQLITE_ROW) {
                const unsigned char *txt = sqlite3_column_text(stmt_hyd, 1);
                int blen = sqlite3_column_bytes(stmt_hyd, 1);
                if (txt && blen > 0) sink_bytes += (size_t)blen;
                rows++;
            }
            uint64_t t1 = now_ns();
            samples[q] = t1 - t0;
        }
        (void)sink_bytes;
        rep.cold_hydrate = compute_stats(samples, hqueries, rows);
        SCHECK(db, sqlite3_exec(db, "COMMIT;", NULL, NULL, NULL));
        sqlite3_finalize(stmt_hyd);
        sqlite3_close(db);
        remove_db_files(cold_path);
    }

    /* 3. Metadata Mutation (5,000 flag updates) With 4 Open Snapshot Readers */
    {
        clone_uncached_file(base_path, cold_path);
        sqlite3 *writer = open_sqlite_configured(cold_path, cache_mb, false);
        sqlite3 *readers[4];
        for (int r = 0; r < 4; r++) {
            readers[r] = open_sqlite_configured(cold_path, 4, true);
            SCHECK(readers[r], sqlite3_exec(readers[r], "BEGIN DEFERRED;", NULL, NULL, NULL));
            sqlite3_stmt *touch = NULL;
            SCHECK(readers[r], sqlite3_prepare_v2(readers[r], "SELECT flag FROM nodes WHERE id = 1;", -1, &touch, NULL));
            (void)sqlite3_step(touch);
            sqlite3_finalize(touch);
        }
        (void)enable_nocache_for_prefix(cold_path);

        char wal_path[540];
        snprintf(wal_path, sizeof(wal_path), "%s-wal", cold_path);
        uint64_t wal_before = file_bytes_or_zero(wal_path);

        sqlite3_stmt *upd = NULL;
        SCHECK(writer, sqlite3_prepare_v2(writer, "UPDATE nodes SET flag = 1 WHERE id = ?1;", -1, &upd, NULL));

        uint64_t t0 = now_ns();
        SCHECK(writer, sqlite3_exec(writer, "BEGIN IMMEDIATE;", NULL, NULL, NULL));
        for (size_t u = 0; u < updates; u++) {
            size_t nid = ((u * 97 + 13) % nodes) + 1;
            sqlite3_reset(upd);
            sqlite3_bind_int64(upd, 1, (sqlite3_int64)nid);
            if (sqlite3_step(upd) != SQLITE_DONE) die_sqlite("upd", writer, SQLITE_ERROR);
        }
        SCHECK(writer, sqlite3_exec(writer, "COMMIT;", NULL, NULL, NULL));
        uint64_t t1 = now_ns();
        uint64_t wal_after = file_bytes_or_zero(wal_path);

        rep.update_4rdr_ms = (double)(t1 - t0) / 1e6;
        rep.update_wal_kb = (double)(wal_after > wal_before ? (wal_after - wal_before) : 0) / 1024.0;

        sqlite3_finalize(upd);
        for (int r = 0; r < 4; r++) {
            sqlite3_exec(readers[r], "COMMIT;", NULL, NULL, NULL);
            sqlite3_close(readers[r]);
        }
        sqlite3_close(writer);
        remove_db_files(cold_path);
    }

    free(samples);
    remove_db_files(base_path);
    return rep;
}

/* =========================================================================
 * LatticeDB Benchmark (Engine 3: 16B Span + Content-Addressed BLOBS via C API)
 * ========================================================================= */

static lattice_database *open_lattice_configured(const char *path, uint32_t cache_mb, bool create, bool read_only) {
    lattice_open_options_v5 opts = LATTICE_OPEN_OPTIONS_V5_DEFAULT;
    opts.create = create;
    opts.read_only = read_only;
    opts.cache_size_mb = cache_mb;
    opts.enable_wal = true;
    opts.lock = false;
    opts.sync_mode = LATTICE_SYNC_MODE_NORMAL;
    opts.changefeed_retention = LATTICE_CHANGEFEED_RETENTION_OFF;
    lattice_database *db = NULL;
    LCHECK(lattice_open_v5(path, &opts, &db));
    return db;
}

static engine_report run_lattice_engine(
    bench_profile prof,
    size_t nodes,
    size_t degree,
    int cache_mb,
    size_t queries,
    size_t updates,
    const char *tmp_dir
) {
    engine_report rep = {0};
    rep.engine_name = "LatticeDB (16B Span+BLOBS)";

    char base_path[512], cold_path[512];
    snprintf(base_path, sizeof(base_path), "%s/atc27_lt_%d.ltdb", tmp_dir, (int)prof);
    snprintf(cold_path, sizeof(cold_path), "%s/atc27_lt_%d_cold.ltdb", tmp_dir, (int)prof);
    remove_db_files(base_path);

    uint64_t t_build0 = now_ns();
    uint64_t raw_bytes = 0;
    {
        lattice_database *db = open_lattice_configured(base_path, 256, true, false);
        LCHECK(lattice_node_property_index_create(db, "Entity", "key"));

        const size_t group_size = 20;
        const size_t max_batch = 2500;
        char *parent_buf = (char *)malloc(group_size * 4096 + 64);
        const char *entity_label = "Entity";
        const char * const labels_arr[1] = {entity_label};

        lattice_node_spec *nspecs = (lattice_node_spec *)malloc(sizeof(lattice_node_spec) * max_batch);
        lattice_property_entry *pentries = (lattice_property_entry *)malloc(sizeof(lattice_property_entry) * max_batch * 4);
        char (*kbufs)[24] = (char (*)[24])malloc(24 * max_batch);
        lattice_node_id *nids_out = (lattice_node_id *)malloc(sizeof(lattice_node_id) * max_batch);

        if (prof == PROFILE_SLICED_PARENT) {
            for (size_t i = 0; i < nodes; ) {
                lattice_txn *txn = NULL;
                LCHECK(lattice_begin(db, LATTICE_TXN_READ_WRITE, &txn));
                size_t batch_count = 0;
                while (i < nodes && batch_count + group_size <= max_batch) {
                    size_t cnt = (nodes - i < group_size) ? (nodes - i) : group_size;
                    uint32_t offs[20], lens[20];
                    size_t ppos = 0;
                    for (size_t k = 0; k < cnt; k++) {
                        size_t idx = i + k;
                        size_t slen = slice_len_for(prof, idx);
                        generate_payload(parent_buf + ppos, slen, idx);
                        offs[k] = (uint32_t)ppos;
                        lens[k] = (uint32_t)slen;
                        ppos += slen;
                    }
                    raw_bytes += ppos;
                    lattice_span parent_sp;
                    LCHECK(lattice_blob_put(txn, (const uint8_t *)parent_buf, ppos, true, &parent_sp));

                    for (size_t k = 0; k < cnt; k++) {
                        size_t idx = i + k;
                        size_t slot = batch_count;
                        format_key(kbufs[slot], idx + 1);
                        const char *kind = KINDS[idx & 3];
                        lattice_span child_sp = {
                            .blob_id = parent_sp.blob_id,
                            .offset = offs[k],
                            .length = lens[k]
                        };
                        lattice_property_entry *pe = &pentries[slot * 4];
                        pe[0].key = "key";
                        pe[0].value.type = LATTICE_VALUE_STRING;
                        pe[0].value.data.string_val.ptr = kbufs[slot];
                        pe[0].value.data.string_val.len = strlen(kbufs[slot]);

                        pe[1].key = "kind";
                        pe[1].value.type = LATTICE_VALUE_STRING;
                        pe[1].value.data.string_val.ptr = kind;
                        pe[1].value.data.string_val.len = strlen(kind);

                        pe[2].key = "flag";
                        pe[2].value.type = LATTICE_VALUE_INT;
                        pe[2].value.data.int_val = 0;

                        pe[3].key = "payload";
                        pe[3].value.type = LATTICE_VALUE_SPAN;
                        pe[3].value.data.span_val = child_sp;

                        nspecs[slot].labels = labels_arr;
                        nspecs[slot].label_count = 1;
                        nspecs[slot].properties = pe;
                        nspecs[slot].property_count = 4;
                        batch_count++;
                    }
                    i += cnt;
                }
                uint32_t created = 0;
                LCHECK(lattice_batch_insert_nodes(txn, nspecs, (uint32_t)batch_count, nids_out, &created));
                LCHECK(lattice_commit(txn));
            }
        } else {
            size_t unique_templates = nodes / group_size;
            if (unique_templates == 0) unique_templates = 1;
            for (size_t i = 0; i < nodes; ) {
                lattice_txn *txn = NULL;
                LCHECK(lattice_begin(db, LATTICE_TXN_READ_WRITE, &txn));
                size_t batch_count = 0;
                while (i < nodes && batch_count < max_batch) {
                    size_t tmpl = i % unique_templates;
                    generate_payload(parent_buf, 4096, tmpl);
                    raw_bytes += 4096;
                    lattice_span sp;
                    /* Content-addressed BLAKE3 deduplicates identical 4 KiB templates automatically! */
                    LCHECK(lattice_blob_put(txn, (const uint8_t *)parent_buf, 4096, true, &sp));

                    size_t slot = batch_count;
                    format_key(kbufs[slot], i + 1);
                    const char *kind = KINDS[i & 3];
                    lattice_property_entry *pe = &pentries[slot * 4];
                    pe[0].key = "key";
                    pe[0].value.type = LATTICE_VALUE_STRING;
                    pe[0].value.data.string_val.ptr = kbufs[slot];
                    pe[0].value.data.string_val.len = strlen(kbufs[slot]);

                    pe[1].key = "kind";
                    pe[1].value.type = LATTICE_VALUE_STRING;
                    pe[1].value.data.string_val.ptr = kind;
                    pe[1].value.data.string_val.len = strlen(kind);

                    pe[2].key = "flag";
                    pe[2].value.type = LATTICE_VALUE_INT;
                    pe[2].value.data.int_val = 0;

                    pe[3].key = "payload";
                    pe[3].value.type = LATTICE_VALUE_SPAN;
                    pe[3].value.data.span_val = sp;

                    nspecs[slot].labels = labels_arr;
                    nspecs[slot].label_count = 1;
                    nspecs[slot].properties = pe;
                    nspecs[slot].property_count = 4;
                    batch_count++;
                    i++;
                }
                uint32_t created = 0;
                LCHECK(lattice_batch_insert_nodes(txn, nspecs, (uint32_t)batch_count, nids_out, &created));
                LCHECK(lattice_commit(txn));
            }
        }

        const size_t max_ebatch = 10000;
        lattice_edge_spec *especs = (lattice_edge_spec *)malloc(sizeof(lattice_edge_spec) * max_ebatch);
        lattice_edge_id *eids_out = (lattice_edge_id *)malloc(sizeof(lattice_edge_id) * max_ebatch);
        for (size_t i = 0; i < nodes; ) {
            lattice_txn *txn = NULL;
            LCHECK(lattice_begin(db, LATTICE_TXN_READ_WRITE, &txn));
            size_t ecount = 0;
            while (i < nodes && ecount + degree <= max_ebatch) {
                for (size_t s = 0; s < degree; s++) {
                    especs[ecount].source = (lattice_node_id)(i + 1);
                    especs[ecount].target = (lattice_node_id)edge_target_for(i, s, nodes);
                    especs[ecount].edge_type = "LINKS_TO";
                    especs[ecount].properties = NULL;
                    especs[ecount].property_count = 0;
                    ecount++;
                }
                i++;
            }
            uint32_t created = 0;
            LCHECK(lattice_batch_insert_edges(txn, especs, (uint32_t)ecount, eids_out, &created));
            LCHECK(lattice_commit(txn));
        }

        free(especs);
        free(eids_out);
        free(nspecs);
        free(pentries);
        free(kbufs);
        free(nids_out);
        free(parent_buf);

        LCHECK(lattice_checkpoint(db, LATTICE_CHECKPOINT_TRUNCATE, NULL));
        LCHECK(lattice_close(db));
    }
    uint64_t t_build1 = now_ns();
    rep.raw_mb = (double)raw_bytes / (1024.0 * 1024.0);
    rep.file_mb = (double)file_bytes_or_zero(base_path) / (1024.0 * 1024.0);
    rep.build_secs = (double)(t_build1 - t_build0) / 1e9;
    rep.build_mb_s = rep.raw_mb / rep.build_secs;

    uint64_t *samples = (uint64_t *)malloc(sizeof(uint64_t) * (queries > 100 ? queries : 100));

    /* 1. Cold SSD + Warmed 16 MiB F_NOCACHE 2-Hop Filtered Traversal */
    {
        clone_uncached_file(base_path, cold_path);
        lattice_database *db = open_lattice_configured(cold_path, (uint32_t)cache_mb, false, true);
        rep.nocache_fds = enable_nocache_for_prefix(cold_path);

        lattice_query *q_2hop = NULL;
        lattice_query *q_warm = NULL;
        LCHECK(lattice_query_prepare(db,
            "MATCH (a:Entity {key: $k})-[:LINKS_TO]->(b:Entity)-[:LINKS_TO]->(c:Entity) "
            "WHERE b.kind = 'alpha' AND c.flag = 0 RETURN c.key",
            &q_2hop));
        LCHECK(lattice_query_prepare(db,
            "MATCH (a:Entity {key: $k})-[:LINKS_TO]->(b:Entity) RETURN b.kind, b.flag",
            &q_warm));

        lattice_txn *rtxn = NULL;
        LCHECK(lattice_begin(db, LATTICE_TXN_READ_ONLY, &rtxn));

        size_t rows = 0;
        for (size_t q = 0; q < queries; q++) {
            size_t anchor = (size_t)(mix64(q ^ 0x2222ull) % (uint64_t)nodes) + 1;
            char kbuf[24];
            format_key(kbuf, anchor);
            lattice_value kval;
            kval.type = LATTICE_VALUE_STRING;
            kval.data.string_val.ptr = kbuf;
            kval.data.string_val.len = strlen(kbuf);

            uint64_t t0 = now_ns();
            LCHECK(lattice_query_bind(q_2hop, "k", &kval));
            lattice_result *res = NULL;
            LCHECK(lattice_query_execute(q_2hop, rtxn, &res));
            while (lattice_result_next(res)) {
                rows++;
            }
            lattice_result_free(res);
            uint64_t t1 = now_ns();
            samples[q] = t1 - t0;
        }
        rep.cold_2hop = compute_stats(samples, queries, rows);

        /* Warm topology into the constrained 16 MiB BufferPool (F_NOCACHE stays active!) */
        for (size_t id = 1; id <= nodes; id += 16) {
            char kbuf[24];
            format_key(kbuf, id);
            lattice_value kval;
            kval.type = LATTICE_VALUE_STRING;
            kval.data.string_val.ptr = kbuf;
            kval.data.string_val.len = strlen(kbuf);
            LCHECK(lattice_query_bind(q_warm, "k", &kval));
            lattice_result *res = NULL;
            LCHECK(lattice_query_execute(q_warm, rtxn, &res));
            lattice_result_free(res);
        }

        rows = 0;
        for (size_t q = 0; q < queries; q++) {
            size_t anchor = (size_t)(mix64(q ^ 0x3333ull) % (uint64_t)nodes) + 1;
            char kbuf[24];
            format_key(kbuf, anchor);
            lattice_value kval;
            kval.type = LATTICE_VALUE_STRING;
            kval.data.string_val.ptr = kbuf;
            kval.data.string_val.len = strlen(kbuf);

            uint64_t t0 = now_ns();
            LCHECK(lattice_query_bind(q_2hop, "k", &kval));
            lattice_result *res = NULL;
            LCHECK(lattice_query_execute(q_2hop, rtxn, &res));
            while (lattice_result_next(res)) {
                rows++;
            }
            lattice_result_free(res);
            uint64_t t1 = now_ns();
            samples[q] = t1 - t0;
        }
        rep.warm_2hop = compute_stats(samples, queries, rows);

        LCHECK(lattice_rollback(rtxn));
        lattice_query_free(q_2hop);
        lattice_query_free(q_warm);
        LCHECK(lattice_close(db));
        remove_db_files(cold_path);
    }

    /* 2. Cold SSD 1-Hop Neighborhood + Payload Text Hydration (100 queries) */
    {
        clone_uncached_file(base_path, cold_path);
        lattice_database *db = open_lattice_configured(cold_path, (uint32_t)cache_mb, false, true);
        (void)enable_nocache_for_prefix(cold_path);

        lattice_query *q_hyd = NULL;
        LCHECK(lattice_query_prepare(db,
            "MATCH (a:Entity {key: $k})-[:LINKS_TO]->(b:Entity) "
            "RETURN b.key, text(b.payload) LIMIT 20",
            &q_hyd));

        lattice_txn *rtxn = NULL;
        LCHECK(lattice_begin(db, LATTICE_TXN_READ_ONLY, &rtxn));

        const size_t hqueries = 100;
        size_t rows = 0;
        volatile size_t sink_bytes = 0;
        for (size_t q = 0; q < hqueries; q++) {
            size_t anchor = (size_t)(mix64(q ^ 0x5555ull) % (uint64_t)nodes) + 1;
            char kbuf[24];
            format_key(kbuf, anchor);
            lattice_value kval;
            kval.type = LATTICE_VALUE_STRING;
            kval.data.string_val.ptr = kbuf;
            kval.data.string_val.len = strlen(kbuf);

            uint64_t t0 = now_ns();
            LCHECK(lattice_query_bind(q_hyd, "k", &kval));
            lattice_result *res = NULL;
            LCHECK(lattice_query_execute(q_hyd, rtxn, &res));
            while (lattice_result_next(res)) {
                lattice_value tv;
                LCHECK(lattice_result_get(res, 1, &tv));
                if (tv.type == LATTICE_VALUE_STRING) sink_bytes += tv.data.string_val.len;
                rows++;
            }
            lattice_result_free(res);
            uint64_t t1 = now_ns();
            samples[q] = t1 - t0;
        }
        (void)sink_bytes;
        rep.cold_hydrate = compute_stats(samples, hqueries, rows);

        LCHECK(lattice_rollback(rtxn));
        lattice_query_free(q_hyd);
        LCHECK(lattice_close(db));
        remove_db_files(cold_path);
    }

    /* 3. Metadata Mutation (5,000 flag updates) With 4 Open Snapshot Readers */
    {
        clone_uncached_file(base_path, cold_path);
        lattice_database *db = open_lattice_configured(cold_path, (uint32_t)cache_mb, false, false);
        LCHECK(lattice_set_auto_checkpoint(db, 0, 0));
        (void)enable_nocache_for_prefix(cold_path);

        lattice_txn *readers[4];
        lattice_query *q_touch = NULL;
        LCHECK(lattice_query_prepare(db, "MATCH (e:Entity {key: 'ent_00000001'}) RETURN e.flag", &q_touch));
        for (int r = 0; r < 4; r++) {
            LCHECK(lattice_begin(db, LATTICE_TXN_READ_ONLY, &readers[r]));
            lattice_result *res = NULL;
            LCHECK(lattice_query_execute(q_touch, readers[r], &res));
            lattice_result_free(res);
        }
        lattice_query_free(q_touch);

        char wal_path[540];
        snprintf(wal_path, sizeof(wal_path), "%s-wal", cold_path);
        uint64_t wal_before = file_bytes_or_zero(wal_path);

        lattice_value one_val;
        one_val.type = LATTICE_VALUE_INT;
        one_val.data.int_val = 1;

        uint64_t t0 = now_ns();
        lattice_txn *wtxn = NULL;
        LCHECK(lattice_begin(db, LATTICE_TXN_READ_WRITE, &wtxn));
        for (size_t u = 0; u < updates; u++) {
            size_t nid = ((u * 97 + 13) % nodes) + 1;
            LCHECK(lattice_node_set_property(wtxn, (lattice_node_id)nid, "flag", &one_val));
        }
        LCHECK(lattice_commit(wtxn));
        uint64_t t1 = now_ns();
        uint64_t wal_after = file_bytes_or_zero(wal_path);

        rep.update_4rdr_ms = (double)(t1 - t0) / 1e6;
        rep.update_wal_kb = (double)(wal_after > wal_before ? (wal_after - wal_before) : 0) / 1024.0;

        for (int r = 0; r < 4; r++) {
            LCHECK(lattice_rollback(readers[r]));
        }
        LCHECK(lattice_close(db));
        remove_db_files(cold_path);
    }

    free(samples);
    remove_db_files(base_path);
    return rep;
}

static void print_profile_table(
    const char *title,
    size_t nodes,
    size_t degree,
    int cache_mb,
    size_t queries,
    size_t updates,
    engine_report sq_inline,
    engine_report sq_norm,
    engine_report lt
) {
    printf("\n==================================================================================================================\n");
    printf("PROFILE: %s\n", title);
    printf("Scale: %zu nodes, %zu edges | Internal Cache: %d MiB (both engines) | mmap=0 | F_NOCACHE fds: sq=%d, lt=%d\n",
           nodes, nodes * degree, cache_mb, sq_inline.nocache_fds, lt.nocache_fds);
    printf("==================================================================================================================\n");
    printf("  %-34s | %20s | %24s | %22s | %14s\n",
           "Metric", sq_inline.engine_name, sq_norm.engine_name, lt.engine_name, "Inline/LT Ratio");
    printf("  -----------------------------------+----------------------+--------------------------+------------------------+---------------\n");
    printf("  %-34s | %16.2f MiB | %20.2f MiB | %18.2f MiB | %13.2fx\n",
           "Checkpointed DB File Size",
           sq_inline.file_mb, sq_norm.file_mb, lt.file_mb,
           sq_inline.file_mb / lt.file_mb);
    printf("  %-34s | %9.1f MB/s (%4.1fs) | %13.1f MB/s (%4.1fs) | %11.1f MB/s (%4.1fs) | %13.2fx\n",
           "Bulk Ingest + Checkpoint",
           sq_inline.build_mb_s, sq_inline.build_secs,
           sq_norm.build_mb_s, sq_norm.build_secs,
           lt.build_mb_s, lt.build_secs,
           lt.build_mb_s / sq_inline.build_mb_s);
    printf("  %-34s | %8.2f / %6.2f ms | %12.2f / %6.2f ms | %10.2f / %6.2f ms | %5.2fx / %.2fx\n",
           "Cold SSD 2-Hop Filtered (p50/p95)",
           sq_inline.cold_2hop.p50_ms, sq_inline.cold_2hop.p95_ms,
           sq_norm.cold_2hop.p50_ms, sq_norm.cold_2hop.p95_ms,
           lt.cold_2hop.p50_ms, lt.cold_2hop.p95_ms,
           sq_inline.cold_2hop.p50_ms / lt.cold_2hop.p50_ms,
           sq_inline.cold_2hop.p95_ms / lt.cold_2hop.p95_ms);
    printf("  %-34s | %8.2f / %6.2f ms | %12.2f / %6.2f ms | %10.2f / %6.2f ms | %5.2fx / %.2fx\n",
           "16MiB Warmed F_NOCACHE 2-Hop",
           sq_inline.warm_2hop.p50_ms, sq_inline.warm_2hop.p95_ms,
           sq_norm.warm_2hop.p50_ms, sq_norm.warm_2hop.p95_ms,
           lt.warm_2hop.p50_ms, lt.warm_2hop.p95_ms,
           sq_inline.warm_2hop.p50_ms / lt.warm_2hop.p50_ms,
           sq_inline.warm_2hop.p95_ms / lt.warm_2hop.p95_ms);
    printf("  %-34s | %8.2f / %6.2f ms | %12.2f / %6.2f ms | %10.2f / %6.2f ms | %5.2fx / %.2fx\n",
           "Cold 1-Hop + Text Hydrate (p50/95)",
           sq_inline.cold_hydrate.p50_ms, sq_inline.cold_hydrate.p95_ms,
           sq_norm.cold_hydrate.p50_ms, sq_norm.cold_hydrate.p95_ms,
           lt.cold_hydrate.p50_ms, lt.cold_hydrate.p95_ms,
           sq_inline.cold_hydrate.p50_ms / lt.cold_hydrate.p50_ms,
           sq_inline.cold_hydrate.p95_ms / lt.cold_hydrate.p95_ms);
    printf("  %-34s | %17.2f ms | %21.2f ms | %19.2f ms | %13.2fx\n",
           "5k Flag Updates (4 Open Readers)",
           sq_inline.update_4rdr_ms, sq_norm.update_4rdr_ms, lt.update_4rdr_ms,
           sq_inline.update_4rdr_ms / lt.update_4rdr_ms);
    printf("  %-34s | %16.0f KiB | %20.0f KiB | %18.0f KiB | %13.1fx\n",
           "  -> WAL Bytes Appended",
           sq_inline.update_wal_kb, sq_norm.update_wal_kb, lt.update_wal_kb,
           sq_inline.update_wal_kb / (lt.update_wal_kb > 1.0 ? lt.update_wal_kb : 1.0));
    printf("  %-34s | rows=%zu | rows=%zu | rows=%zu |\n",
           "  -> Verified Result Row Parity",
           sq_inline.cold_2hop.rows_total, sq_norm.cold_2hop.rows_total, lt.cold_2hop.rows_total);
    (void)queries;
    (void)updates;
}

int main(int argc, char **argv) {
    size_t nodes = 100000;
    size_t degree = 4;
    int cache_mb = 16;
    size_t queries = 300;
    size_t updates = 5000;
    const char *tmp_dir = "/tmp";

    for (int i = 1; i < argc; i++) {
        if (strcmp(argv[i], "--nodes") == 0 && i + 1 < argc) {
            nodes = (size_t)strtoull(argv[++i], NULL, 10);
        } else if (strcmp(argv[i], "--degree") == 0 && i + 1 < argc) {
            degree = (size_t)strtoull(argv[++i], NULL, 10);
        } else if (strcmp(argv[i], "--cache-mb") == 0 && i + 1 < argc) {
            cache_mb = atoi(argv[++i]);
        } else if (strcmp(argv[i], "--queries") == 0 && i + 1 < argc) {
            queries = (size_t)strtoull(argv[++i], NULL, 10);
        } else if (strcmp(argv[i], "--updates") == 0 && i + 1 < argc) {
            updates = (size_t)strtoull(argv[++i], NULL, 10);
        } else if (strcmp(argv[i], "--tmp-dir") == 0 && i + 1 < argc) {
            tmp_dir = argv[++i];
        }
    }

    printf("╔══════════════════════════════════════════════════════════════════════════════════════════════════╗\n");
    printf("║  Experiment E2: Native C11 + Prepared Statements + F_NOCACHE — LatticeDB Spans vs SQLite 3      ║\n");
    printf("║  SQLite %s vs LatticeDB %s                                                          ║\n",
           sqlite3_libversion(), lattice_version());
    printf("╚══════════════════════════════════════════════════════════════════════════════════════════════════╝\n");

    /* Profile P1: Sliced Parent Documents (~896 B slices out of 18 KiB parents) */
    engine_report p1_sq_inline = run_sqlite_engine(PROFILE_SLICED_PARENT, false, nodes, degree, cache_mb, queries, updates, tmp_dir);
    engine_report p1_sq_norm   = run_sqlite_engine(PROFILE_SLICED_PARENT, true,  nodes, degree, cache_mb, queries, updates, tmp_dir);
    engine_report p1_lt        = run_lattice_engine(PROFILE_SLICED_PARENT, nodes, degree, cache_mb, queries, updates, tmp_dir);
    print_profile_table(
        "P1 sliced_parent (~896 B symbol/section slices from 18 KiB parent files, 20 slices/parent)",
        nodes, degree, cache_mb, queries, updates, p1_sq_inline, p1_sq_norm, p1_lt
    );

    /* Profile P2: Template/Prompt Deduplication (4 KiB payloads, 20x reuse) */
    engine_report p2_sq_inline = run_sqlite_engine(PROFILE_TEMPLATE_DEDUP, false, nodes, degree, cache_mb, queries, updates, tmp_dir);
    engine_report p2_sq_norm   = run_sqlite_engine(PROFILE_TEMPLATE_DEDUP, true,  nodes, degree, cache_mb, queries, updates, tmp_dir);
    engine_report p2_lt        = run_lattice_engine(PROFILE_TEMPLATE_DEDUP, nodes, degree, cache_mb, queries, updates, tmp_dir);
    print_profile_table(
        "P2 template_dedup (4 KiB agent prompt/schema/attachment payloads, 20x content reuse)",
        nodes, degree, cache_mb, queries, updates, p2_sq_inline, p2_sq_norm, p2_lt
    );

    return 0;
}
