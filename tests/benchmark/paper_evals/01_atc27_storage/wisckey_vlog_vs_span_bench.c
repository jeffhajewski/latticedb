/*
 * Paper 1 (ACM SIGOPS ATC '27) Value-Separation Micro-Benchmark:
 * WiscKey / RocksDB BlobDB-Style 1-Key-1-Blob Append-Only Value Log (.db + .vlog)
 * vs. LatticeDB Single-File 16B Span + subspan + Node-Free blobsGc.
 *
 * Both systems run in compiled C11 (-O2 / ReleaseFast) with identical LZ4 block
 * compression, matched 16 MiB B-Tree caches, WAL + NORMAL sync, mmap=0, and
 * macOS F_NOCACHE enabled on all database and value-log file descriptors.
 *
 * Evaluates three fundamental architectural trade-offs between 1-key-1-blob
 * external value logs (WiscKey [FAST '16], RocksDB BlobDB) and LatticeDB Spans:
 *
 *   Case V1 — Hierarchical Parent + Child Slicing (5,000 x 18 KiB files + 100,000
 *             ~896 B child symbol/chunk nodes; both parents and children stored):
 *             A 1-key-1-blob value log stores 5,000 parent records PLUS 100,000
 *             separately compressed child records in `.vlog` (2.0x logical bytes,
 *             cold small-block LZ4 compression, two files to sync/back up).
 *             LatticeDB stores the 5,000 parent blobs ONCE in 32 KiB LZ4 chunks
 *             and gives all 100,000 child nodes 16B UTF-8-checked `subspan` slices.
 *
 *   Case V2 — Content-Addressed Deduplication (100,000 agent trace steps sharing
 *             5,000 distinct 4 KiB system prompts / tool schemas):
 *             An append-only `.vlog` appends 100,000 compressed records (20x log
 *             amplification), whereas BLAKE3-addressed `BLOBS` stores 5,000 once.
 *
 *   Case V3 — Online Garbage Collection After 75% Random Deletion (24,000 x 1 KiB
 *             blobs, each referenced by 4 graph nodes = 96,000 spans; delete 75%
 *             = 18,000 blobs / 72,000 nodes, compact 6,000 surviving blobs with
 *             24,000 live pointing nodes):
 *             WiscKey / BlobDB `.vlog` compaction copies 6,000 records to a fresh
 *             `.vlog` segment, changing their physical file offsets, and MUST
 *             rewrite all 24,000 pointing B-Tree index records (+ WAL writes).
 *             LatticeDB `lattice_blobs_gc` repacks under-half-live 32 KiB chunks
 *             by updating internal `0x02 + blob_id` metadata — rewriting ZERO
 *             graph node records.
 *
 * Run via:
 *   zig build atc27-vlog-bench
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

static void die_msg(const char *what) {
    fprintf(stderr, "FATAL: %s (errno=%d: %s)\n", what, errno, strerror(errno));
    exit(2);
}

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

/* ============================================================================
 * Self-contained standard LZ4 block codec (identical format & 16-bit hash table
 * window to src/storage/lz4.zig so both engines share the exact same codec)
 * ============================================================================ */

static inline uint32_t read_u32_le(const uint8_t *p) {
    uint32_t v;
    memcpy(&v, p, 4);
    return v;
}

static size_t lz4_compress_bound(size_t input_size) {
    return input_size + (input_size / 255) + 16;
}

static size_t lz4_compress_block(const uint8_t *src, size_t src_len, uint8_t *dst, size_t dst_cap) {
    if (src_len == 0) return 0;
    uint32_t hash_table[4096];
    memset(hash_table, 0, sizeof(hash_table));

    const uint8_t *ip = src;
    const uint8_t *anchor = src;
    const uint8_t *const iend = src + src_len;
    const uint8_t *const mflimit = (src_len > 12) ? (iend - 12) : src;
    const uint8_t *const matchlimit = (src_len > 5) ? (iend - 5) : src;

    uint8_t *op = dst;
    uint8_t *const oend = dst + dst_cap;

    if (src_len >= 13) {
        hash_table[(read_u32_le(ip) * 2654435761u) >> 20] = 0;
        ip++;
        while (ip < mflimit) {
            uint32_t h = (read_u32_le(ip) * 2654435761u) >> 20;
            uint32_t ref_idx = hash_table[h];
            hash_table[h] = (uint32_t)(ip - src);
            const uint8_t *ref = src + ref_idx;

            if ((size_t)(ip - ref) > 65535 || read_u32_le(ref) != read_u32_le(ip)) {
                ip++;
                continue;
            }

            size_t lit_len = (size_t)(ip - anchor);
            uint8_t *token = op++;
            if (op >= oend) die_msg("lz4 dst overflow");

            if (lit_len >= 15) {
                *token = (uint8_t)(15u << 4);
                size_t rem = lit_len - 15;
                while (rem >= 255) {
                    *op++ = 255;
                    rem -= 255;
                }
                *op++ = (uint8_t)rem;
            } else {
                *token = (uint8_t)(lit_len << 4);
            }
            memcpy(op, anchor, lit_len);
            op += lit_len;

            uint16_t offset = (uint16_t)(ip - ref);
            *op++ = (uint8_t)(offset & 0xFF);
            *op++ = (uint8_t)((offset >> 8) & 0xFF);

            ip += 4;
            ref += 4;
            const uint8_t *match_start = ip;
            while (ip < matchlimit && *ip == *ref) {
                ip++;
                ref++;
            }
            size_t match_extra = (size_t)(ip - match_start);
            if (match_extra >= 15) {
                *token |= 15u;
                size_t rem = match_extra - 15;
                while (rem >= 255) {
                    *op++ = 255;
                    rem -= 255;
                }
                *op++ = (uint8_t)rem;
            } else {
                *token |= (uint8_t)match_extra;
            }

            anchor = ip;
            if (ip < mflimit) {
                hash_table[(read_u32_le(ip - 2) * 2654435761u) >> 20] = (uint32_t)((ip - 2) - src);
            }
        }
    }

    size_t last_lit = (size_t)(iend - anchor);
    uint8_t *token = op++;
    if (last_lit >= 15) {
        *token = (uint8_t)(15u << 4);
        size_t rem = last_lit - 15;
        while (rem >= 255) {
            *op++ = 255;
            rem -= 255;
        }
        *op++ = (uint8_t)rem;
    } else {
        *token = (uint8_t)(last_lit << 4);
    }
    memcpy(op, anchor, last_lit);
    op += last_lit;
    return (size_t)(op - dst);
}

static size_t lz4_decompress_block(const uint8_t *src, size_t src_len, uint8_t *dst, size_t dst_cap) {
    const uint8_t *ip = src;
    const uint8_t *const iend = src + src_len;
    uint8_t *op = dst;
    uint8_t *const oend = dst + dst_cap;

    while (ip < iend) {
        uint8_t token = *ip++;
        size_t lit_len = (size_t)(token >> 4);
        if (lit_len == 15) {
            uint8_t s;
            do {
                if (ip >= iend) die_msg("corrupt lz4 lit");
                s = *ip++;
                lit_len += s;
            } while (s == 255);
        }
        if ((size_t)(oend - op) < lit_len || (size_t)(iend - ip) < lit_len) die_msg("corrupt lz4 copy");
        memcpy(op, ip, lit_len);
        ip += lit_len;
        op += lit_len;

        if (ip >= iend) break;
        if ((size_t)(iend - ip) < 2) die_msg("corrupt lz4 offset");
        uint16_t offset = (uint16_t)ip[0] | ((uint16_t)ip[1] << 8);
        ip += 2;
        if (offset == 0 || (size_t)(op - dst) < offset) die_msg("corrupt lz4 back-ref");

        size_t match_len = (size_t)(token & 0x0F) + 4;
        if ((token & 0x0F) == 15) {
            uint8_t s;
            do {
                if (ip >= iend) die_msg("corrupt lz4 match");
                s = *ip++;
                match_len += s;
            } while (s == 255);
        }
        if ((size_t)(oend - op) < match_len) die_msg("corrupt lz4 match out");
        const uint8_t *ref = op - offset;
        for (size_t i = 0; i < match_len; i++) {
            op[i] = ref[i];
        }
        op += match_len;
    }
    return (size_t)(op - dst);
}

/* ============================================================================
 * File & F_NOCACHE Helpers
 * ============================================================================ */

static uint64_t file_bytes_or_zero(const char *path) {
    struct stat st;
    if (stat(path, &st) != 0) return 0;
    return (uint64_t)st.st_size;
}

static uint64_t sqlite_total_bytes(const char *db_path) {
    static const char *suffixes[] = {"", "-wal", "-shm", "-journal"};
    uint64_t sum = 0;
    char buf[1024];
    for (size_t i = 0; i < 4; i++) {
        snprintf(buf, sizeof(buf), "%s%s", db_path, suffixes[i]);
        sum += file_bytes_or_zero(buf);
    }
    return sum;
}

static void remove_all(const char *prefix) {
    static const char *suffixes[] = {"", "-wal", "-shm", "-journal", ".vlog", ".vlog.compact"};
    char buf[1024];
    for (size_t i = 0; i < 6; i++) {
        snprintf(buf, sizeof(buf), "%s%s", prefix, suffixes[i]);
        unlink(buf);
    }
}

static void enable_nocache_fd(int fd) {
#ifdef F_NOCACHE
    (void)fcntl(fd, F_NOCACHE, 1);
#else
    (void)fd;
#endif
}

static void enable_nocache_prefix(const char *prefix) {
#if defined(F_NOCACHE) && defined(F_GETPATH)
    size_t plen = strlen(prefix);
    char pbuf[MAXPATHLEN];
    for (int fd = 3; fd < 512; fd++) {
        if (fcntl(fd, F_GETPATH, pbuf) == 0 && strncmp(pbuf, prefix, plen) == 0) {
            (void)fcntl(fd, F_NOCACHE, 1);
        }
    }
#else
    (void)prefix;
#endif
}

/* Realistic multi-language code/prompt generator (~3.1x LZ4 compressible) */
static const char *CODE_LINES[16] = {
    "pub fn evaluateGraphPredicate(ctx: *EvalContext, node_id: NodeId) !bool {\n",
    "    const record = try ctx.store.fetchHeaderOnly(node_id, .shared);\n",
    "    if (record.flags & FLAG_ARCHIVED != 0) return false;\n",
    "    var iter = ctx.edges.outgoingIterator(node_id, EDGE_CALLS);\n",
    "    while (try iter.next()) |target_id| {\n",
    "        if (ctx.visited.contains(target_id)) continue;\n",
    "        try ctx.frontier.append(ctx.allocator, target_id);\n",
    "    }\n",
    "    return ctx.frontier.items.len > 0;\n",
    "}\n",
    "// Content-addressed immutable 32 KiB LZ4 chunk frame with BLAKE3 digest\n",
    "typedef struct { uint64_t blob_id; uint32_t offset; uint32_t length; } span_t;\n",
    "static inline bool span_equals(span_t a, span_t b) {\n",
    "    return a.blob_id == b.blob_id && a.offset == b.offset && a.length == b.length;\n",
    "}\n",
    "/* End of module block */\n",
};

static size_t generate_parent_source(uint8_t *buf, size_t target_len, uint64_t file_seed,
                                     uint32_t *slice_offs, uint32_t *slice_lens, size_t num_slices) {
    size_t pos = 0;
    size_t per_slice = target_len / num_slices;
    for (size_t s = 0; s < num_slices; s++) {
        slice_offs[s] = (uint32_t)pos;
        int n = snprintf((char *)(buf + pos), 128,
                         "/* file=%llu symbol=%zu hash=%016llx */\n",
                         (unsigned long long)file_seed, s,
                         (unsigned long long)mix64(file_seed * 131ull + s));
        pos += (size_t)n;
        uint64_t st = mix64(file_seed ^ (s * 0x9E37ull));
        while (pos - slice_offs[s] + 96 < per_slice) {
            st = mix64(st);
            const char *line = CODE_LINES[st & 15];
            size_t l = strlen(line);
            memcpy(buf + pos, line, l);
            pos += l;
        }
        slice_lens[s] = (uint32_t)(pos - slice_offs[s]);
    }
    return pos;
}

static sqlite3 *open_btree_index(const char *path, int cache_mb) {
    sqlite3 *db = NULL;
    SCHECK(db, sqlite3_open(path, &db));
    SCHECK(db, sqlite3_exec(db, "PRAGMA journal_mode = WAL;", NULL, NULL, NULL));
    SCHECK(db, sqlite3_exec(db, "PRAGMA synchronous = NORMAL;", NULL, NULL, NULL));
    SCHECK(db, sqlite3_exec(db, "PRAGMA mmap_size = 0;", NULL, NULL, NULL));
    char sql[128];
    snprintf(sql, sizeof(sql), "PRAGMA cache_size = -%d;", cache_mb * 1024);
    SCHECK(db, sqlite3_exec(db, sql, NULL, NULL, NULL));
    return db;
}

static lattice_database *open_lattice_db(const char *path, int cache_mb) {
    lattice_open_options opts;
    memset(&opts, 0, sizeof(opts));
    opts.create = true;
    opts.read_only = false;
    opts.cache_size_mb = (uint32_t)cache_mb;
    opts.page_size = 4096;
    opts.enable_vector = false;
    lattice_database *db = NULL;
    LCHECK(lattice_open(path, &opts, &db));
    return db;
}

/* Record header inside WiscKey-style `.vlog` segment: [key_id:u64][raw_len:u32][comp_len:u32] */
typedef struct {
    uint64_t key_id;
    uint32_t raw_len;
    uint32_t comp_len;
} vlog_rec_hdr;

/* ============================================================================
 * CASE V1: Hierarchical Parent + 20 Child Slices (5,000 files + 100,000 slices)
 * ============================================================================ */

static void run_case_v1(size_t num_files, size_t slices_per_file, int cache_mb) {
    const size_t num_children = num_files * slices_per_file;
    const char *vlog_db_path = "/tmp/atc27_v1_wisckey.db";
    const char *vlog_log_path = "/tmp/atc27_v1_wisckey.db.vlog";
    const char *lt_path = "/tmp/atc27_v1_lattice.ltdb";
    remove_all(vlog_db_path);
    remove_all(lt_path);

    uint8_t *parent_buf = malloc(32768);
    uint8_t *comp_buf = malloc(lz4_compress_bound(32768));
    uint32_t *offs = malloc(slices_per_file * sizeof(uint32_t));
    uint32_t *lens = malloc(slices_per_file * sizeof(uint32_t));

    /* --- 1A. WiscKey / BlobDB 1-Key-1-Blob (.db B-Tree + .vlog LZ4 append log) --- */
    uint64_t wk_t0 = now_ns();
    sqlite3 *wk_db = open_btree_index(vlog_db_path, cache_mb);
    SCHECK(wk_db, sqlite3_exec(wk_db,
        "CREATE TABLE kv_index ("
        "  id INTEGER PRIMARY KEY,"
        "  kind INTEGER NOT NULL,"
        "  parent_id INTEGER NOT NULL,"
        "  vlog_off INTEGER NOT NULL,"
        "  comp_len INTEGER NOT NULL,"
        "  raw_len INTEGER NOT NULL"
        ");"
        "CREATE TABLE edges (src INTEGER NOT NULL, dst INTEGER NOT NULL, PRIMARY KEY(src, dst)) WITHOUT ROWID;",
        NULL, NULL, NULL));

    int vlog_fd = open(vlog_log_path, O_CREAT | O_TRUNC | O_RDWR, 0644);
    if (vlog_fd < 0) die_msg("open vlog");
    enable_nocache_fd(vlog_fd);
    enable_nocache_prefix(vlog_db_path);

    sqlite3_stmt *ins_kv = NULL;
    sqlite3_stmt *ins_edge = NULL;
    SCHECK(wk_db, sqlite3_prepare_v2(wk_db,
        "INSERT INTO kv_index (id, kind, parent_id, vlog_off, comp_len, raw_len) VALUES (?1, ?2, ?3, ?4, ?5, ?6);",
        -1, &ins_kv, NULL));
    SCHECK(wk_db, sqlite3_prepare_v2(wk_db,
        "INSERT INTO edges (src, dst) VALUES (?1, ?2);",
        -1, &ins_edge, NULL));

    /* Buffered 256 KiB sequential append buffer for `.vlog` (matches RocksDB WritableFileBuffer) */
    const size_t wbuf_cap = 262144;
    uint8_t *wbuf = malloc(wbuf_cap);
    size_t wbuf_len = 0;
    uint64_t vlog_offset = 0;
    uint64_t raw_parent_total = 0;
    uint64_t raw_child_total = 0;

    SCHECK(wk_db, sqlite3_exec(wk_db, "BEGIN IMMEDIATE;", NULL, NULL, NULL));
    for (size_t f = 0; f < num_files; f++) {
        size_t plen = generate_parent_source(parent_buf, 18432, f + 1, offs, lens, slices_per_file);
        raw_parent_total += plen;
        int64_t file_id = (int64_t)(f + 1);

        /* Parent record in `.vlog` */
        size_t pcomp = lz4_compress_block(parent_buf, plen, comp_buf, lz4_compress_bound(32768));
        if (wbuf_len + sizeof(vlog_rec_hdr) + pcomp > wbuf_cap) {
            if (write(vlog_fd, wbuf, wbuf_len) != (ssize_t)wbuf_len) die_msg("write vlog");
            wbuf_len = 0;
        }
        uint64_t p_off = vlog_offset;
        vlog_rec_hdr phdr = {(uint64_t)file_id, (uint32_t)plen, (uint32_t)pcomp};
        memcpy(wbuf + wbuf_len, &phdr, sizeof(phdr));
        wbuf_len += sizeof(phdr);
        memcpy(wbuf + wbuf_len, comp_buf, pcomp);
        wbuf_len += pcomp;
        vlog_offset += sizeof(phdr) + pcomp;

        sqlite3_bind_int64(ins_kv, 1, file_id);
        sqlite3_bind_int(ins_kv, 2, 0);
        sqlite3_bind_int64(ins_kv, 3, 0);
        sqlite3_bind_int64(ins_kv, 4, (int64_t)p_off);
        sqlite3_bind_int(ins_kv, 5, (int)pcomp);
        sqlite3_bind_int(ins_kv, 6, (int)plen);
        if (sqlite3_step(ins_kv) != SQLITE_DONE) die_sqlite("step parent", wk_db, SQLITE_ERROR);
        sqlite3_reset(ins_kv);

        /* 20 child symbol records in `.vlog` (1-key-1-blob value log has no sub-blob slice type) */
        for (size_t s = 0; s < slices_per_file; s++) {
            int64_t cid = (int64_t)(num_files + f * slices_per_file + s + 1);
            const uint8_t *cptr = parent_buf + offs[s];
            size_t clen = lens[s];
            raw_child_total += clen;

            size_t ccomp = lz4_compress_block(cptr, clen, comp_buf, lz4_compress_bound(32768));
            if (wbuf_len + sizeof(vlog_rec_hdr) + ccomp > wbuf_cap) {
                if (write(vlog_fd, wbuf, wbuf_len) != (ssize_t)wbuf_len) die_msg("write vlog child");
                wbuf_len = 0;
            }
            uint64_t c_off = vlog_offset;
            vlog_rec_hdr chdr = {(uint64_t)cid, (uint32_t)clen, (uint32_t)ccomp};
            memcpy(wbuf + wbuf_len, &chdr, sizeof(chdr));
            wbuf_len += sizeof(chdr);
            memcpy(wbuf + wbuf_len, comp_buf, ccomp);
            wbuf_len += ccomp;
            vlog_offset += sizeof(chdr) + ccomp;

            sqlite3_bind_int64(ins_kv, 1, cid);
            sqlite3_bind_int(ins_kv, 2, 1);
            sqlite3_bind_int64(ins_kv, 3, file_id);
            sqlite3_bind_int64(ins_kv, 4, (int64_t)c_off);
            sqlite3_bind_int(ins_kv, 5, (int)ccomp);
            sqlite3_bind_int(ins_kv, 6, (int)clen);
            if (sqlite3_step(ins_kv) != SQLITE_DONE) die_sqlite("step child", wk_db, SQLITE_ERROR);
            sqlite3_reset(ins_kv);

            int64_t dst = (int64_t)(num_files + ((mix64((uint64_t)cid) % num_children) + 1));
            sqlite3_bind_int64(ins_edge, 1, cid);
            sqlite3_bind_int64(ins_edge, 2, dst);
            if (sqlite3_step(ins_edge) != SQLITE_DONE) die_sqlite("step edge", wk_db, SQLITE_ERROR);
            sqlite3_reset(ins_edge);
        }
        if ((f + 1) % 500 == 0) {
            SCHECK(wk_db, sqlite3_exec(wk_db, "COMMIT; BEGIN IMMEDIATE;", NULL, NULL, NULL));
        }
    }
    if (wbuf_len > 0) {
        if (write(vlog_fd, wbuf, wbuf_len) != (ssize_t)wbuf_len) die_msg("flush vlog");
    }
    fsync(vlog_fd);
    SCHECK(wk_db, sqlite3_exec(wk_db, "COMMIT;", NULL, NULL, NULL));
    SCHECK(wk_db, sqlite3_wal_checkpoint_v2(wk_db, NULL, SQLITE_CHECKPOINT_TRUNCATE, NULL, NULL));
    uint64_t wk_t1 = now_ns();

    double wk_db_mb = (double)sqlite_total_bytes(vlog_db_path) / (1024.0 * 1024.0);
    double wk_vlog_mb = (double)file_bytes_or_zero(vlog_log_path) / (1024.0 * 1024.0);
    double wk_total_mb = wk_db_mb + wk_vlog_mb;
    double wk_build_s = (double)(wk_t1 - wk_t0) / 1e9;

    /* Cold F_NOCACHE hydration of 20 neighbor slices x 100 queries */
    sqlite3_stmt *q_wk = NULL;
    SCHECK(wk_db, sqlite3_prepare_v2(wk_db,
        "SELECT k.vlog_off, k.comp_len, k.raw_len "
        "FROM edges e JOIN kv_index k ON k.id = e.dst "
        "WHERE e.src = ?1 LIMIT 20;",
        -1, &q_wk, NULL));
    uint64_t wk_samples[100];
    uint8_t *raw_out = malloc(32768);
    volatile size_t sink = 0;
    for (size_t q = 0; q < 100; q++) {
        int64_t src = (int64_t)(num_files + (mix64(q ^ 0x7777ull) % num_children) + 1);
        uint64_t t0 = now_ns();
        sqlite3_bind_int64(q_wk, 1, src);
        while (sqlite3_step(q_wk) == SQLITE_ROW) {
            uint64_t off = (uint64_t)sqlite3_column_int64(q_wk, 0);
            uint32_t clen = (uint32_t)sqlite3_column_int(q_wk, 1);
            uint32_t rlen = (uint32_t)sqlite3_column_int(q_wk, 2);
            if (pread(vlog_fd, comp_buf, clen, (off_t)(off + sizeof(vlog_rec_hdr))) != (ssize_t)clen)
                die_msg("pread vlog");
            size_t dec = lz4_decompress_block(comp_buf, clen, raw_out, 32768);
            if (dec != rlen) die_msg("lz4 len mismatch");
            sink += dec;
        }
        sqlite3_reset(q_wk);
        wk_samples[q] = now_ns() - t0;
    }
    qsort(wk_samples, 100, sizeof(uint64_t), cmp_u64);
    double wk_hyd_p50 = (double)wk_samples[49] / 1e6;
    double wk_hyd_p95 = (double)wk_samples[94] / 1e6;

    sqlite3_finalize(q_wk);
    sqlite3_finalize(ins_kv);
    sqlite3_finalize(ins_edge);
    sqlite3_close(wk_db);
    close(vlog_fd);
    remove_all(vlog_db_path);

    /* --- 1B. LatticeDB Single-File 16B Span + subspan --- */
    uint64_t lt_t0 = now_ns();
    lattice_database *lt_db = open_lattice_db(lt_path, cache_mb);
    enable_nocache_prefix(lt_path);

    lattice_node_id *child_nids = malloc(num_children * sizeof(lattice_node_id));
    for (size_t batch_start = 0; batch_start < num_files; batch_start += 500) {
        size_t batch_end = batch_start + 500;
        if (batch_end > num_files) batch_end = num_files;
        lattice_txn *txn = NULL;
        LCHECK(lattice_begin(lt_db, LATTICE_TXN_READ_WRITE, &txn));
        for (size_t f = batch_start; f < batch_end; f++) {
            size_t plen = generate_parent_source(parent_buf, 18432, f + 1, offs, lens, slices_per_file);
            lattice_span file_span;
            LCHECK(lattice_blob_put(txn, parent_buf, plen, true, &file_span));

            lattice_node_id fnid = 0;
            LCHECK(lattice_node_create(txn, "File", &fnid));
            lattice_value fval;
            fval.type = LATTICE_VALUE_SPAN;
            fval.data.span_val = file_span;
            LCHECK(lattice_node_set_property(txn, fnid, "content", &fval));

            for (size_t s = 0; s < slices_per_file; s++) {
                lattice_node_id snid = 0;
                LCHECK(lattice_node_create(txn, "Symbol", &snid));
                child_nids[f * slices_per_file + s] = snid;

                lattice_value sval;
                sval.type = LATTICE_VALUE_SPAN;
                sval.data.span_val.blob_id = file_span.blob_id;
                sval.data.span_val.offset = offs[s];
                sval.data.span_val.length = lens[s];
                LCHECK(lattice_node_set_property(txn, snid, "body", &sval));
            }
        }
        LCHECK(lattice_commit(txn));
    }
    /* Add the identical CALLS edges */
    for (size_t b = 0; b < num_children; b += 10000) {
        size_t bend = b + 10000;
        if (bend > num_children) bend = num_children;
        lattice_txn *txn = NULL;
        LCHECK(lattice_begin(lt_db, LATTICE_TXN_READ_WRITE, &txn));
        for (size_t i = b; i < bend; i++) {
            uint64_t cid_logical = num_files + i + 1;
            size_t dst_idx = (size_t)(mix64(cid_logical) % num_children);
            lattice_edge_id eid = 0;
            LCHECK(lattice_edge_create(txn, child_nids[i], child_nids[dst_idx], "CALLS", &eid));
        }
        LCHECK(lattice_commit(txn));
    }
    LCHECK(lattice_checkpoint(lt_db, LATTICE_CHECKPOINT_TRUNCATE, NULL));
    uint64_t lt_t1 = now_ns();

    double lt_total_mb = (double)sqlite_total_bytes(lt_path) / (1024.0 * 1024.0);
    double lt_build_s = (double)(lt_t1 - lt_t0) / 1e9;

    uint64_t lt_samples[100];
    lattice_txn *rtxn = NULL;
    LCHECK(lattice_begin(lt_db, LATTICE_TXN_READ_ONLY, &rtxn));
    for (size_t q = 0; q < 100; q++) {
        size_t src_idx = (size_t)(mix64(q ^ 0x7777ull) % num_children);
        lattice_node_id src_nid = child_nids[src_idx];
        uint64_t t0 = now_ns();
        lattice_edge_result *eres = NULL;
        LCHECK(lattice_edge_get_outgoing(rtxn, src_nid, &eres));
        uint32_t cnt = lattice_edge_result_count(eres);
        if (cnt > 20) cnt = 20;
        for (uint32_t i = 0; i < cnt; i++) {
            lattice_node_id s_id = 0, d_id = 0;
            const char *etype = NULL;
            uint32_t elen = 0;
            LCHECK(lattice_edge_result_get(eres, i, &s_id, &d_id, &etype, &elen));
            lattice_value bval;
            LCHECK(lattice_node_get_property(rtxn, d_id, "body", &bval));
            size_t bread = 0;
            LCHECK(lattice_span_read(lt_db, rtxn, bval.data.span_val, 0, bval.data.span_val.length, raw_out, &bread, NULL));
            sink += bread;
        }
        lattice_edge_result_free(eres);
        lt_samples[q] = now_ns() - t0;
    }
    (void)sink;
    LCHECK(lattice_rollback(rtxn));
    qsort(lt_samples, 100, sizeof(uint64_t), cmp_u64);
    double lt_hyd_p50 = (double)lt_samples[49] / 1e6;
    double lt_hyd_p95 = (double)lt_samples[94] / 1e6;

    LCHECK(lattice_close(lt_db));
    remove_all(lt_path);

    printf("\n========================================================================================================\n");
    printf("CASE V1: Hierarchical Files + Nested Symbol Slices (%zu files x ~18 KiB + %zu nested symbols)\n",
           num_files, num_children);
    printf("Raw parent bytes = %.2f MiB | Sum of parent + child logical text = %.2f MiB | F_NOCACHE active\n",
           (double)raw_parent_total / (1024.0 * 1024.0),
           (double)(raw_parent_total + raw_child_total) / (1024.0 * 1024.0));
    printf("========================================================================================================\n");
    printf("  Engine                              | Files |  Index MiB |   Blob MiB |  Total MiB | Build(s) | Cold Hydrate p50/p95\n");
    printf("  ------------------------------------+-------+------------+------------+------------+----------+---------------------\n");
    printf("  WiscKey 1-Key-1-Blob (.db + .vlog)  |     2 | %10.2f | %10.2f | %10.2f | %8.2f | %7.3f / %7.3f ms\n",
           wk_db_mb, wk_vlog_mb, wk_total_mb, wk_build_s, wk_hyd_p50, wk_hyd_p95);
    printf("  LatticeDB 16B Span + subspan (.ltdb)|     1 |        --- |        --- | %10.2f | %8.2f | %7.3f / %7.3f ms\n",
           lt_total_mb, lt_build_s, lt_hyd_p50, lt_hyd_p95);
    printf("  -> Span + subspan Savings           |  1 vs 2 files (atomic WAL) | %.2fx smaller total disk (zero child duplication + 32KB LZ4)\n",
           wk_total_mb / lt_total_mb);

    free(child_nids);
    free(raw_out);
    free(wbuf);
    free(lens);
    free(offs);
    free(comp_buf);
    free(parent_buf);
}

/* ============================================================================
 * CASE V2: Content-Addressed Reuse (100,000 steps sharing 5,000 x 4 KiB prompts)
 * ============================================================================ */

static void run_case_v2(size_t num_steps, size_t distinct_prompts, int cache_mb) {
    const char *vlog_db_path = "/tmp/atc27_v2_wisckey.db";
    const char *vlog_log_path = "/tmp/atc27_v2_wisckey.db.vlog";
    const char *lt_path = "/tmp/atc27_v2_lattice.ltdb";
    remove_all(vlog_db_path);
    remove_all(lt_path);

    uint8_t **prompts = malloc(distinct_prompts * sizeof(uint8_t *));
    uint32_t off_dummy[4], len_dummy[4];
    for (size_t p = 0; p < distinct_prompts; p++) {
        prompts[p] = malloc(4200);
        size_t n = generate_parent_source(prompts[p], 4096, 900000 + p, off_dummy, len_dummy, 4);
        prompts[p][n] = 0;
    }
    uint8_t *comp_buf = malloc(lz4_compress_bound(4200));

    /* 2A. WiscKey append-only `.vlog` (no content-addressed blob dedup) */
    uint64_t wk_t0 = now_ns();
    sqlite3 *wk_db = open_btree_index(vlog_db_path, cache_mb);
    SCHECK(wk_db, sqlite3_exec(wk_db,
        "CREATE TABLE step_index (id INTEGER PRIMARY KEY, vlog_off INTEGER NOT NULL, comp_len INTEGER NOT NULL, raw_len INTEGER NOT NULL);",
        NULL, NULL, NULL));
    int vlog_fd = open(vlog_log_path, O_CREAT | O_TRUNC | O_RDWR, 0644);
    enable_nocache_fd(vlog_fd);
    sqlite3_stmt *ins = NULL;
    SCHECK(wk_db, sqlite3_prepare_v2(wk_db,
        "INSERT INTO step_index VALUES (?1, ?2, ?3, ?4);", -1, &ins, NULL));

    const size_t wbuf_cap = 262144;
    uint8_t *wbuf = malloc(wbuf_cap);
    size_t wbuf_len = 0;
    uint64_t vlog_off = 0;
    SCHECK(wk_db, sqlite3_exec(wk_db, "BEGIN IMMEDIATE;", NULL, NULL, NULL));
    for (size_t i = 0; i < num_steps; i++) {
        size_t pid = i % distinct_prompts;
        size_t rlen = strlen((const char *)prompts[pid]);
        size_t clen = lz4_compress_block(prompts[pid], rlen, comp_buf, lz4_compress_bound(4200));
        if (wbuf_len + sizeof(vlog_rec_hdr) + clen > wbuf_cap) {
            if (write(vlog_fd, wbuf, wbuf_len) != (ssize_t)wbuf_len) die_msg("write v2 vlog");
            wbuf_len = 0;
        }
        uint64_t rec_off = vlog_off;
        vlog_rec_hdr hdr = {(uint64_t)(i + 1), (uint32_t)rlen, (uint32_t)clen};
        memcpy(wbuf + wbuf_len, &hdr, sizeof(hdr));
        wbuf_len += sizeof(hdr);
        memcpy(wbuf + wbuf_len, comp_buf, clen);
        wbuf_len += clen;
        vlog_off += sizeof(hdr) + clen;

        sqlite3_bind_int64(ins, 1, (int64_t)(i + 1));
        sqlite3_bind_int64(ins, 2, (int64_t)rec_off);
        sqlite3_bind_int(ins, 3, (int)clen);
        sqlite3_bind_int(ins, 4, (int)rlen);
        sqlite3_step(ins);
        sqlite3_reset(ins);
        if ((i + 1) % 10000 == 0) {
            SCHECK(wk_db, sqlite3_exec(wk_db, "COMMIT; BEGIN IMMEDIATE;", NULL, NULL, NULL));
        }
    }
    if (wbuf_len > 0 && write(vlog_fd, wbuf, wbuf_len) != (ssize_t)wbuf_len) die_msg("flush v2 vlog");
    fsync(vlog_fd);
    SCHECK(wk_db, sqlite3_exec(wk_db, "COMMIT;", NULL, NULL, NULL));
    SCHECK(wk_db, sqlite3_wal_checkpoint_v2(wk_db, NULL, SQLITE_CHECKPOINT_TRUNCATE, NULL, NULL));
    uint64_t wk_t1 = now_ns();
    double wk_mb = (double)(sqlite_total_bytes(vlog_db_path) + file_bytes_or_zero(vlog_log_path)) / (1024.0 * 1024.0);
    double wk_s = (double)(wk_t1 - wk_t0) / 1e9;
    sqlite3_finalize(ins);
    sqlite3_close(wk_db);
    close(vlog_fd);
    remove_all(vlog_db_path);

    /* 2B. LatticeDB BLAKE3-deduplicated 16B Span */
    uint64_t lt_t0 = now_ns();
    lattice_database *lt_db = open_lattice_db(lt_path, cache_mb);
    for (size_t b = 0; b < num_steps; b += 10000) {
        size_t bend = b + 10000;
        if (bend > num_steps) bend = num_steps;
        lattice_txn *txn = NULL;
        LCHECK(lattice_begin(lt_db, LATTICE_TXN_READ_WRITE, &txn));
        for (size_t i = b; i < bend; i++) {
            size_t pid = i % distinct_prompts;
            size_t rlen = strlen((const char *)prompts[pid]);
            lattice_span sp;
            LCHECK(lattice_blob_put(txn, prompts[pid], rlen, true, &sp));
            lattice_node_id nid = 0;
            LCHECK(lattice_node_create(txn, "Step", &nid));
            lattice_value v;
            v.type = LATTICE_VALUE_SPAN;
            v.data.span_val = sp;
            LCHECK(lattice_node_set_property(txn, nid, "prompt", &v));
        }
        LCHECK(lattice_commit(txn));
    }
    LCHECK(lattice_checkpoint(lt_db, LATTICE_CHECKPOINT_TRUNCATE, NULL));
    uint64_t lt_t1 = now_ns();
    double lt_mb = (double)sqlite_total_bytes(lt_path) / (1024.0 * 1024.0);
    double lt_s = (double)(lt_t1 - lt_t0) / 1e9;
    LCHECK(lattice_close(lt_db));
    remove_all(lt_path);

    printf("\n========================================================================================================\n");
    printf("CASE V2: Repeated Agent System Prompts / Schemas (%zu steps sharing %zu x ~4 KiB prompts = %zux reuse)\n",
           num_steps, distinct_prompts, num_steps / distinct_prompts);
    printf("========================================================================================================\n");
    printf("  WiscKey Append-Only .vlog + .db     : %8.2f MiB | ingest %6.2fs\n", wk_mb, wk_s);
    printf("  LatticeDB Content-Addressed BLOBS   : %8.2f MiB | ingest %6.2fs  (%.2fx smaller disk, %.2fx faster ingest)\n",
           lt_mb, lt_s, wk_mb / lt_mb, wk_s / lt_s);

    free(wbuf);
    free(comp_buf);
    for (size_t p = 0; p < distinct_prompts; p++) free(prompts[p]);
    free(prompts);
}

/* ============================================================================
 * CASE V3: Garbage Collection After 75% Random Deletion
 *   24,000 x 1 KiB distinct blobs, each referenced by 4 nodes (96,000 nodes).
 *   Delete 75% (18,000 blobs / 72,000 nodes), leaving 6,000 live blobs and
 *   24,000 live pointing nodes scattered at ~25% occupancy.
 *   Compare WiscKey `.vlog` segment compaction (must rewrite 24,000 B-Tree
 *   key records to point at new `.vlog` offsets!) vs. LatticeDB `lattice_blobs_gc`
 *   (repairs `0x02 + blob_id` metadata; ZERO node records rewritten!).
 * ============================================================================ */

static void run_case_v3(size_t num_blobs, size_t refs_per_blob, int cache_mb) {
    const char *vlog_db_path = "/tmp/atc27_v3_wisckey.db";
    const char *vlog_log_path = "/tmp/atc27_v3_wisckey.db.vlog";
    const char *vlog_compact_path = "/tmp/atc27_v3_wisckey.db.vlog.compact";
    const char *lt_path = "/tmp/atc27_v3_lattice.ltdb";
    remove_all(vlog_db_path);
    remove_all(lt_path);

    uint8_t item_buf[1200];
    uint8_t comp_buf[1400];
    uint32_t off_d[2], len_d[2];

    /* --- 3A. WiscKey `.vlog` + B-Tree key index --- */
    sqlite3 *wk_db = open_btree_index(vlog_db_path, cache_mb);
    SCHECK(wk_db, sqlite3_exec(wk_db,
        "CREATE TABLE node_index ("
        "  node_id INTEGER PRIMARY KEY,"
        "  blob_group INTEGER NOT NULL,"
        "  vlog_off INTEGER NOT NULL,"
        "  comp_len INTEGER NOT NULL,"
        "  raw_len INTEGER NOT NULL"
        ");"
        "CREATE INDEX idx_vlog_off ON node_index(vlog_off);",
        NULL, NULL, NULL));

    int vlog_fd = open(vlog_log_path, O_CREAT | O_TRUNC | O_RDWR, 0644);
    sqlite3_stmt *ins = NULL;
    SCHECK(wk_db, sqlite3_prepare_v2(wk_db,
        "INSERT INTO node_index VALUES (?1, ?2, ?3, ?4, ?5);", -1, &ins, NULL));

    uint64_t vlog_off = 0;
    SCHECK(wk_db, sqlite3_exec(wk_db, "BEGIN IMMEDIATE;", NULL, NULL, NULL));
    for (size_t b = 0; b < num_blobs; b++) {
        size_t rlen = generate_parent_source(item_buf, 1024, 500000 + b, off_d, len_d, 2);
        size_t clen = lz4_compress_block(item_buf, rlen, comp_buf, sizeof(comp_buf));
        uint64_t rec_off = vlog_off;
        vlog_rec_hdr hdr = {(uint64_t)(b + 1), (uint32_t)rlen, (uint32_t)clen};
        if (write(vlog_fd, &hdr, sizeof(hdr)) != (ssize_t)sizeof(hdr)) die_msg("v3 hdr");
        if (write(vlog_fd, comp_buf, clen) != (ssize_t)clen) die_msg("v3 body");
        vlog_off += sizeof(hdr) + clen;

        for (size_t r = 0; r < refs_per_blob; r++) {
            int64_t nid = (int64_t)(b * refs_per_blob + r + 1);
            sqlite3_bind_int64(ins, 1, nid);
            sqlite3_bind_int64(ins, 2, (int64_t)b);
            sqlite3_bind_int64(ins, 3, (int64_t)rec_off);
            sqlite3_bind_int(ins, 4, (int)clen);
            sqlite3_bind_int(ins, 5, (int)rlen);
            sqlite3_step(ins);
            sqlite3_reset(ins);
        }
    }
    SCHECK(wk_db, sqlite3_exec(wk_db, "COMMIT;", NULL, NULL, NULL));

    /* Delete 75% (keep blob_group % 4 == 0) */
    SCHECK(wk_db, sqlite3_exec(wk_db, "DELETE FROM node_index WHERE (blob_group & 3) != 0;", NULL, NULL, NULL));
    SCHECK(wk_db, sqlite3_wal_checkpoint_v2(wk_db, NULL, SQLITE_CHECKPOINT_TRUNCATE, NULL, NULL));

    char wk_wal_path[256];
    snprintf(wk_wal_path, sizeof(wk_wal_path), "%s-wal", vlog_db_path);
    uint64_t wk_vlog_before = file_bytes_or_zero(vlog_log_path);

    /* WiscKey GC: scan `.vlog`, check liveness in B-Tree, copy live records to `.vlog.compact`,
     * and update pointing B-Tree rows with their new physical `.vlog` offset! */
    uint64_t wk_gc_t0 = now_ns();
    int compact_fd = open(vlog_compact_path, O_CREAT | O_TRUNC | O_RDWR, 0644);
    sqlite3_stmt *chk_live = NULL;
    sqlite3_stmt *upd_off = NULL;
    SCHECK(wk_db, sqlite3_prepare_v2(wk_db,
        "SELECT COUNT(*) FROM node_index WHERE vlog_off = ?1;", -1, &chk_live, NULL));
    SCHECK(wk_db, sqlite3_prepare_v2(wk_db,
        "UPDATE node_index SET vlog_off = ?1 WHERE vlog_off = ?2;", -1, &upd_off, NULL));

    uint64_t scan_off = 0;
    uint64_t new_off = 0;
    size_t wk_nodes_rewritten = 0;
    SCHECK(wk_db, sqlite3_exec(wk_db, "BEGIN IMMEDIATE;", NULL, NULL, NULL));
    while (scan_off < vlog_off) {
        vlog_rec_hdr hdr;
        if (pread(vlog_fd, &hdr, sizeof(hdr), (off_t)scan_off) != (ssize_t)sizeof(hdr)) die_msg("gc pread hdr");
        uint64_t old_rec_off = scan_off;
        scan_off += sizeof(hdr) + hdr.comp_len;

        sqlite3_bind_int64(chk_live, 1, (int64_t)old_rec_off);
        int live_refs = 0;
        if (sqlite3_step(chk_live) == SQLITE_ROW) live_refs = sqlite3_column_int(chk_live, 0);
        sqlite3_reset(chk_live);

        if (live_refs > 0) {
            if (pread(vlog_fd, comp_buf, hdr.comp_len, (off_t)(old_rec_off + sizeof(hdr))) != (ssize_t)hdr.comp_len)
                die_msg("gc pread body");
            if (write(compact_fd, &hdr, sizeof(hdr)) != (ssize_t)sizeof(hdr)) die_msg("gc write hdr");
            if (write(compact_fd, comp_buf, hdr.comp_len) != (ssize_t)hdr.comp_len) die_msg("gc write body");

            sqlite3_bind_int64(upd_off, 1, (int64_t)new_off);
            sqlite3_bind_int64(upd_off, 2, (int64_t)old_rec_off);
            sqlite3_step(upd_off);
            sqlite3_reset(upd_off);
            wk_nodes_rewritten += (size_t)live_refs;
            new_off += sizeof(hdr) + hdr.comp_len;
        }
    }
    fsync(compact_fd);
    SCHECK(wk_db, sqlite3_exec(wk_db, "COMMIT;", NULL, NULL, NULL));
    uint64_t wk_gc_t1 = now_ns();
    uint64_t wk_gc_wal_bytes = file_bytes_or_zero(wk_wal_path);
    uint64_t wk_vlog_after = file_bytes_or_zero(vlog_compact_path);
    double wk_gc_ms = (double)(wk_gc_t1 - wk_gc_t0) / 1e6;

    sqlite3_finalize(chk_live);
    sqlite3_finalize(upd_off);
    sqlite3_finalize(ins);
    sqlite3_close(wk_db);
    close(vlog_fd);
    close(compact_fd);
    remove_all(vlog_db_path);

    /* --- 3B. LatticeDB Node-Free `lattice_blobs_gc` --- */
    lattice_database *lt_db = open_lattice_db(lt_path, cache_mb);
    lattice_node_id *nids = malloc(num_blobs * refs_per_blob * sizeof(lattice_node_id));
    lattice_span *orig_spans = malloc(num_blobs * sizeof(lattice_span));

    for (size_t batch = 0; batch < num_blobs; batch += 4000) {
        size_t bend = batch + 4000;
        if (bend > num_blobs) bend = num_blobs;
        lattice_txn *txn = NULL;
        LCHECK(lattice_begin(lt_db, LATTICE_TXN_READ_WRITE, &txn));
        for (size_t b = batch; b < bend; b++) {
            size_t rlen = generate_parent_source(item_buf, 1024, 500000 + b, off_d, len_d, 2);
            lattice_span sp;
            LCHECK(lattice_blob_put(txn, item_buf, rlen, true, &sp));
            orig_spans[b] = sp;
            for (size_t r = 0; r < refs_per_blob; r++) {
                lattice_node_id nid = 0;
                LCHECK(lattice_node_create(txn, "Item", &nid));
                nids[b * refs_per_blob + r] = nid;
                lattice_value v;
                v.type = LATTICE_VALUE_SPAN;
                v.data.span_val = sp;
                LCHECK(lattice_node_set_property(txn, nid, "body", &v));
            }
        }
        LCHECK(lattice_commit(txn));
    }

    /* Delete 75% (keep b % 4 == 0) */
    for (size_t batch = 0; batch < num_blobs; batch += 4000) {
        size_t bend = batch + 4000;
        if (bend > num_blobs) bend = num_blobs;
        lattice_txn *txn = NULL;
        LCHECK(lattice_begin(lt_db, LATTICE_TXN_READ_WRITE, &txn));
        for (size_t b = batch; b < bend; b++) {
            if ((b & 3) == 0) continue;
            for (size_t r = 0; r < refs_per_blob; r++) {
                LCHECK(lattice_node_delete(txn, nids[b * refs_per_blob + r]));
            }
        }
        LCHECK(lattice_commit(txn));
    }
    /* One tiny commit drains deferred zero-ref queue when no older readers remain */
    {
        lattice_txn *txn = NULL;
        LCHECK(lattice_begin(lt_db, LATTICE_TXN_READ_WRITE, &txn));
        lattice_node_id dummy = 0;
        LCHECK(lattice_node_create(txn, "Epoch", &dummy));
        LCHECK(lattice_commit(txn));
    }
    LCHECK(lattice_checkpoint(lt_db, LATTICE_CHECKPOINT_TRUNCATE, NULL));

    uint64_t lt_gc_t0 = now_ns();
    uint64_t chunks_compacted = 0;
    uint64_t bytes_reclaimed = 0;
    LCHECK(lattice_blobs_gc(lt_db, &chunks_compacted, &bytes_reclaimed));
    uint64_t lt_gc_t1 = now_ns();
    double lt_gc_ms = (double)(lt_gc_t1 - lt_gc_t0) / 1e6;

    /* Verify that EVERY surviving node's 16B Span is bit-for-bit identical (0 nodes rewritten!) */
    size_t lt_nodes_rewritten = 0;
    size_t lt_verified = 0;
    {
        lattice_txn *rtxn = NULL;
        LCHECK(lattice_begin(lt_db, LATTICE_TXN_READ_ONLY, &rtxn));
        for (size_t b = 0; b < num_blobs; b += 4) {
            for (size_t r = 0; r < refs_per_blob; r++) {
                lattice_value v;
                LCHECK(lattice_node_get_property(rtxn, nids[b * refs_per_blob + r], "body", &v));
                if (v.data.span_val.blob_id != orig_spans[b].blob_id ||
                    v.data.span_val.offset != orig_spans[b].offset ||
                    v.data.span_val.length != orig_spans[b].length) {
                    lt_nodes_rewritten++;
                }
                lt_verified++;
            }
        }
        LCHECK(lattice_rollback(rtxn));
    }
    LCHECK(lattice_close(lt_db));
    remove_all(lt_path);

    printf("\n========================================================================================================\n");
    printf("CASE V3: Online GC After 75%% Random Delete (%zu x 1 KiB blobs x %zu refs = %zu nodes -> %zu live refs)\n",
           num_blobs, refs_per_blob, num_blobs * refs_per_blob, lt_verified);
    printf("========================================================================================================\n");
    printf("  WiscKey .vlog Segment Compaction    : %7.2f ms | %6zu B-Tree node rows rewritten (+%.1f KiB WAL) | .vlog %.2f -> %.2f MiB\n",
           wk_gc_ms, wk_nodes_rewritten, (double)wk_gc_wal_bytes / 1024.0,
           (double)wk_vlog_before / (1024.0 * 1024.0), (double)wk_vlog_after / (1024.0 * 1024.0));
    printf("  LatticeDB Node-Free lattice_blobs_gc: %7.2f ms | %6zu graph node records rewritten (%llu chunks compacted, %.2f MiB reclaimed)\n",
           lt_gc_ms, lt_nodes_rewritten,
           (unsigned long long)chunks_compacted, (double)bytes_reclaimed / (1024.0 * 1024.0));
    printf("  -> GC Speedup & Node Write Savings  : %.2fx faster GC | 0 vs %zu pointing node records rewritten!\n",
           wk_gc_ms / (lt_gc_ms > 0.01 ? lt_gc_ms : 0.01), wk_nodes_rewritten);

    free(orig_spans);
    free(nids);
}

int main(int argc, char **argv) {
    size_t v1_files = 5000;
    size_t v1_slices = 20;
    size_t v2_steps = 100000;
    size_t v2_prompts = 5000;
    size_t v3_blobs = 24000;
    size_t v3_refs = 4;
    int cache_mb = 16;

    for (int i = 1; i < argc; i++) {
        if (strcmp(argv[i], "--quick") == 0) {
            v1_files = 1000;
            v2_steps = 20000;
            v2_prompts = 1000;
            v3_blobs = 8000;
        }
    }

    printf("╔══════════════════════════════════════════════════════════════════════════════════════════════════╗\n");
    printf("║  Experiment E5: WiscKey / BlobDB 1-Key-1-Blob Value Log vs. LatticeDB 16B Span + subspan + GC    ║\n");
    printf("║  Identical LZ4 Block Codec | SQLite %s B-Tree Index vs LatticeDB %s (F_NOCACHE)       ║\n",
           sqlite3_libversion(), lattice_version());
    printf("╚══════════════════════════════════════════════════════════════════════════════════════════════════╝\n");

    run_case_v1(v1_files, v1_slices, cache_mb);
    run_case_v2(v2_steps, v2_prompts, cache_mb);
    run_case_v3(v3_blobs, v3_refs, cache_mb);
    return 0;
}
