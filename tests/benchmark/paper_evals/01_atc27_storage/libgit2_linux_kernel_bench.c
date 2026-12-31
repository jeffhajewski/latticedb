/*
 * ACM SIGOPS ATC '27 — Experiment E8:
 * Pluggable `libgit2` Custom Object Database (`git_odb_backend`) on the Linux Kernel
 *
 * Replaces Git's filesystem object store underneath unmodified `libgit2` (`git_odb_backend`)
 * and evaluates three storage architectures on a real `torvalds/linux` repository
 * (`/tmp/linux-kernel-bench`, Linux 7.5-rc1):
 *
 *   1. Stock Git / `libgit2` Packfile + `git` CLI (`pack-*.pack`, `git grep`, `git log -L`, `git worktree`)
 *   2. `libgit2` + SQLite 3 ODB Backend (`odb` WITHOUT ROWID table with inline `data BLOB`,
 *      indexed `symbols` table, and `FTS5 tokenize='trigram'`)
 *   3. `libgit2` + LatticeDB ODB Backend (`:GitObject` ~60B hot metadata + 16B `Span` into
 *      64 KiB LZ4-compressed `BLOBS` via `fetchPageCold`, zero-copy `:SymbolVersion` subspans,
 *      v0.25.0 identifier sub-token + 3-byte trigram FTS, and `O(1)` `OverlayVfs` `fork()`)
 *
 * Run via:
 *   zig build atc27-linux-git-bench
 *   zig build atc27-linux-git-bench -- --repo /tmp/linux-kernel-bench --commits 80 --cache-mb 8
 */

#include "lattice.h"

#include <ctype.h>
#include <errno.h>
#include <fcntl.h>
#include <git2.h>
#include <git2/sys/odb_backend.h>
#include <git2/sys/repository.h>
#include <sqlite3.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/param.h>
#include <sys/stat.h>
#include <sys/wait.h>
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

static void die_git(const char *what, int rc) {
    const git_error *e = git_error_last();
    fprintf(stderr, "FATAL [libgit2] %s failed: %d (%s)\n",
            what, rc, e && e->message ? e->message : "unknown");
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

#define GCHECK(call)                                          \
    do {                                                      \
        int _rc = (call);                                     \
        if (_rc < 0) die_git(#call, _rc);                     \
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

static uint64_t file_bytes_or_zero(const char *path) {
    struct stat st;
    if (stat(path, &st) != 0) return 0;
    return (uint64_t)st.st_size;
}

static uint64_t total_db_bytes(const char *base_path) {
    static const char *suffixes[] = {"", "-wal", "-shm", "-journal"};
    uint64_t sum = 0;
    char buf[1024];
    for (size_t i = 0; i < 4; i++) {
        snprintf(buf, sizeof(buf), "%s%s", base_path, suffixes[i]);
        sum += file_bytes_or_zero(buf);
    }
    return sum;
}

static void remove_db_files(const char *path) {
    static const char *suffixes[] = {"", "-wal", "-shm", "-journal"};
    char buf[1024];
    for (size_t i = 0; i < 4; i++) {
        snprintf(buf, sizeof(buf), "%s%s", path, suffixes[i]);
        unlink(buf);
    }
}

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
        if (pwrite(dfd, buf, (size_t)n, off) != n) {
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
    for (int fd = 3; fd < 512; fd++) {
        if (fcntl(fd, F_GETPATH, pbuf) == 0) {
            if (strncmp(pbuf, match_prefix, plen) == 0 ||
                strncmp(pbuf, path_prefix, strlen(path_prefix)) == 0) {
                if (fcntl(fd, F_NOCACHE, 1) == 0) matched++;
            }
        }
    }
#else
    (void)path_prefix;
#endif
    return matched;
}

/* Strict RFC 3629 UTF-8 validator so legacy Latin-1 kernel comments don't trip UTF-8 text spans */
static bool is_valid_utf8(const uint8_t *s, size_t len) {
    size_t i = 0;
    while (i < len) {
        uint8_t c = s[i];
        if (c == 0) return false; /* binary file containing NUL */
        if (c < 0x80) {
            i++;
        } else if ((c >> 5) == 0x6) {
            if (i + 1 >= len || (s[i + 1] & 0xC0) != 0x80 || c < 0xC2) return false;
            i += 2;
        } else if ((c >> 4) == 0xE) {
            if (i + 2 >= len || (s[i + 1] & 0xC0) != 0x80 || (s[i + 2] & 0xC0) != 0x80) return false;
            if (c == 0xE0 && s[i + 1] < 0xA0) return false;
            if (c == 0xED && s[i + 1] >= 0xA0) return false;
            i += 3;
        } else if ((c >> 3) == 0x1E) {
            if (i + 3 >= len || (s[i + 1] & 0xC0) != 0x80 ||
                (s[i + 2] & 0xC0) != 0x80 || (s[i + 3] & 0xC0) != 0x80) return false;
            if (c == 0xF0 && s[i + 1] < 0x90) return false;
            if (c > 0xF4 || (c == 0xF4 && s[i + 1] >= 0x90)) return false;
            i += 4;
        } else {
            return false;
        }
    }
    return true;
}

/* ============================================================================
 * Simple Open-Addressing 20-Byte OID Set (deduplicating Git objects across commits)
 * ============================================================================ */

typedef struct {
    uint8_t (*keys)[20];
    uint64_t *vals;
    uint8_t *used;
    size_t cap;
    size_t len;
} oid_map;

static void oid_map_init(oid_map *m, size_t initial_cap) {
    m->cap = initial_cap;
    m->len = 0;
    m->keys = calloc(m->cap, 20);
    m->vals = calloc(m->cap, sizeof(uint64_t));
    m->used = calloc(m->cap, 1);
}

static void oid_map_free(oid_map *m) {
    free(m->keys);
    free(m->vals);
    free(m->used);
    memset(m, 0, sizeof(*m));
}

static inline uint64_t oid_hash(const uint8_t oid[20]) {
    uint64_t h;
    memcpy(&h, oid, sizeof(h));
    return h;
}

static bool oid_map_get(const oid_map *m, const uint8_t oid[20], uint64_t *val_out) {
    size_t mask = m->cap - 1;
    size_t idx = (size_t)oid_hash(oid) & mask;
    while (m->used[idx]) {
        if (memcmp(m->keys[idx], oid, 20) == 0) {
            if (val_out) *val_out = m->vals[idx];
            return true;
        }
        idx = (idx + 1) & mask;
    }
    return false;
}

static void oid_map_put(oid_map *m, const uint8_t oid[20], uint64_t val) {
    if ((m->len + 1) * 10 >= m->cap * 7) {
        oid_map next;
        oid_map_init(&next, m->cap * 2);
        for (size_t i = 0; i < m->cap; i++) {
            if (m->used[i]) oid_map_put(&next, m->keys[i], m->vals[i]);
        }
        oid_map_free(m);
        *m = next;
    }
    size_t mask = m->cap - 1;
    size_t idx = (size_t)oid_hash(oid) & mask;
    while (m->used[idx]) {
        if (memcmp(m->keys[idx], oid, 20) == 0) {
            m->vals[idx] = val;
            return;
        }
        idx = (idx + 1) & mask;
    }
    memcpy(m->keys[idx], oid, 20);
    m->vals[idx] = val;
    m->used[idx] = 1;
    m->len++;
}

/* ============================================================================
 * 1. Custom `libgit2` `git_odb_backend` over SQLite 3 (`odb` WITHOUT ROWID)
 * ============================================================================ */

typedef struct {
    git_odb_backend parent;
    sqlite3 *db;
    sqlite3_stmt *st_read;
    sqlite3_stmt *st_header;
    sqlite3_stmt *st_exists;
    uint64_t header_calls;
    uint64_t read_calls;
} sqlite_git_odb_backend;

static int sqlite_odb_read(
    void **data_p,
    size_t *len_p,
    git_object_t *type_p,
    git_odb_backend *_backend,
    const git_oid *oid
) {
    sqlite_git_odb_backend *b = (sqlite_git_odb_backend *)_backend;
    b->read_calls++;
    sqlite3_reset(b->st_read);
    sqlite3_bind_blob(b->st_read, 1, oid->id, 20, SQLITE_STATIC);
    int rc = sqlite3_step(b->st_read);
    if (rc != SQLITE_ROW) return GIT_ENOTFOUND;

    int obj_type = sqlite3_column_int(b->st_read, 0);
    int obj_size = sqlite3_column_int(b->st_read, 1);
    const void *blob = sqlite3_column_blob(b->st_read, 2);
    int blob_bytes = sqlite3_column_bytes(b->st_read, 2);
    size_t sz = (blob_bytes > 0) ? (size_t)blob_bytes : (size_t)obj_size;

    void *out = git_odb_backend_data_alloc(_backend, sz > 0 ? sz : 1);
    if (!out) return -1;
    if (sz > 0 && blob) memcpy(out, blob, sz);

    *data_p = out;
    *len_p = (size_t)obj_size;
    *type_p = (git_object_t)obj_type;
    return 0;
}

static int sqlite_odb_read_header(
    size_t *len_p,
    git_object_t *type_p,
    git_odb_backend *_backend,
    const git_oid *oid
) {
    sqlite_git_odb_backend *b = (sqlite_git_odb_backend *)_backend;
    b->header_calls++;
    sqlite3_reset(b->st_header);
    sqlite3_bind_blob(b->st_header, 1, oid->id, 20, SQLITE_STATIC);
    int rc = sqlite3_step(b->st_header);
    if (rc != SQLITE_ROW) return GIT_ENOTFOUND;

    *type_p = (git_object_t)sqlite3_column_int(b->st_header, 0);
    *len_p = (size_t)sqlite3_column_int64(b->st_header, 1);
    return 0;
}

static int sqlite_odb_exists(git_odb_backend *_backend, const git_oid *oid) {
    sqlite_git_odb_backend *b = (sqlite_git_odb_backend *)_backend;
    sqlite3_reset(b->st_exists);
    sqlite3_bind_blob(b->st_exists, 1, oid->id, 20, SQLITE_STATIC);
    return (sqlite3_step(b->st_exists) == SQLITE_ROW) ? 1 : 0;
}

static void sqlite_odb_free(git_odb_backend *_backend) {
    sqlite_git_odb_backend *b = (sqlite_git_odb_backend *)_backend;
    if (!b) return;
    if (b->st_read) sqlite3_finalize(b->st_read);
    if (b->st_header) sqlite3_finalize(b->st_header);
    if (b->st_exists) sqlite3_finalize(b->st_exists);
    free(b);
}

static sqlite_git_odb_backend *create_sqlite_odb_backend(sqlite3 *db) {
    sqlite_git_odb_backend *b = calloc(1, sizeof(*b));
    git_odb_init_backend(&b->parent, GIT_ODB_BACKEND_VERSION);
    b->db = db;
    SCHECK(db, sqlite3_prepare_v2(db, "SELECT type, size, data FROM odb WHERE oid = ?1;", -1, &b->st_read, NULL));
    SCHECK(db, sqlite3_prepare_v2(db, "SELECT type, size FROM odb WHERE oid = ?1;", -1, &b->st_header, NULL));
    SCHECK(db, sqlite3_prepare_v2(db, "SELECT 1 FROM odb WHERE oid = ?1;", -1, &b->st_exists, NULL));
    b->parent.read = sqlite_odb_read;
    b->parent.read_header = sqlite_odb_read_header;
    b->parent.exists = sqlite_odb_exists;
    b->parent.free = sqlite_odb_free;
    return b;
}

/* ============================================================================
 * 2. Custom `libgit2` `git_odb_backend` over LatticeDB (`16B Span` + Cold `BLOBS`)
 * ============================================================================ */

typedef struct {
    git_odb_backend parent;
    lattice_database *db;
    uint64_t header_calls;
    uint64_t read_calls;
} lattice_git_odb_backend;

static bool lattice_lookup_git_object(
    lattice_txn *txn,
    const git_oid *oid,
    lattice_node_id *nid_out
) {
    lattice_value key_val;
    memset(&key_val, 0, sizeof(key_val));
    key_val.type = LATTICE_VALUE_BYTES;
    key_val.data.bytes_val.ptr = oid->id;
    key_val.data.bytes_val.len = 20;

    lattice_node_id *ids = NULL;
    size_t count = 0;
    lattice_error err = lattice_nodes_find_by_label_property(
        txn, "GitObject", "oid", &key_val, 1, &ids, &count);
    if (err != LATTICE_OK || count == 0) {
        if (ids) lattice_free_node_ids(ids, count);
        return false;
    }
    *nid_out = ids[0];
    lattice_free_node_ids(ids, count);
    return true;
}

static int lattice_odb_read(
    void **data_p,
    size_t *len_p,
    git_object_t *type_p,
    git_odb_backend *_backend,
    const git_oid *oid
) {
    lattice_git_odb_backend *b = (lattice_git_odb_backend *)_backend;
    b->read_calls++;

    lattice_txn *txn = NULL;
    if (lattice_begin(b->db, LATTICE_TXN_READ_ONLY, &txn) != LATTICE_OK) return -1;

    lattice_node_id nid = 0;
    if (!lattice_lookup_git_object(txn, oid, &nid)) {
        lattice_rollback(txn);
        return GIT_ENOTFOUND;
    }

    lattice_value v_type = {0}, v_payload = {0};
    if (lattice_node_get_property(txn, nid, "type", &v_type) != LATTICE_OK ||
        lattice_node_get_property(txn, nid, "payload", &v_payload) != LATTICE_OK) {
        lattice_value_free(&v_type);
        lattice_value_free(&v_payload);
        lattice_rollback(txn);
        return GIT_ENOTFOUND;
    }

    git_object_t otype = (git_object_t)v_type.data.int_val;
    lattice_value_free(&v_type);

    if (v_payload.type != LATTICE_VALUE_SPAN) {
        lattice_value_free(&v_payload);
        lattice_rollback(txn);
        return -1;
    }
    lattice_span sp = v_payload.data.span_val;
    lattice_value_free(&v_payload);

    void *out = git_odb_backend_data_alloc(_backend, sp.length > 0 ? sp.length : 1);
    if (!out) {
        lattice_rollback(txn);
        return -1;
    }

    size_t got = 0;
    if (sp.length > 0) {
        if (lattice_span_read(b->db, txn, sp, 0, sp.length, (uint8_t *)out, &got, NULL) != LATTICE_OK ||
            got != sp.length) {
            git_odb_backend_data_free(_backend, out);
            lattice_rollback(txn);
            return -1;
        }
    }

    lattice_rollback(txn);
    *data_p = out;
    *len_p = sp.length;
    *type_p = otype;
    return 0;
}

static int lattice_odb_read_header(
    size_t *len_p,
    git_object_t *type_p,
    git_odb_backend *_backend,
    const git_oid *oid
) {
    lattice_git_odb_backend *b = (lattice_git_odb_backend *)_backend;
    b->header_calls++;

    lattice_txn *txn = NULL;
    if (lattice_begin(b->db, LATTICE_TXN_READ_ONLY, &txn) != LATTICE_OK) return -1;

    lattice_node_id nid = 0;
    if (!lattice_lookup_git_object(txn, oid, &nid)) {
        lattice_rollback(txn);
        return GIT_ENOTFOUND;
    }

    /* Hot ~60B node record read — NEVER touches cold BLOBS pages! */
    lattice_value v_type = {0}, v_size = {0};
    if (lattice_node_get_property(txn, nid, "type", &v_type) != LATTICE_OK ||
        lattice_node_get_property(txn, nid, "size", &v_size) != LATTICE_OK) {
        lattice_value_free(&v_type);
        lattice_value_free(&v_size);
        lattice_rollback(txn);
        return GIT_ENOTFOUND;
    }
    *type_p = (git_object_t)v_type.data.int_val;
    *len_p = (size_t)v_size.data.int_val;
    lattice_value_free(&v_type);
    lattice_value_free(&v_size);
    lattice_rollback(txn);
    return 0;
}

static int lattice_odb_exists(git_odb_backend *_backend, const git_oid *oid) {
    lattice_git_odb_backend *b = (lattice_git_odb_backend *)_backend;
    lattice_txn *txn = NULL;
    if (lattice_begin(b->db, LATTICE_TXN_READ_ONLY, &txn) != LATTICE_OK) return 0;
    lattice_node_id nid = 0;
    bool ok = lattice_lookup_git_object(txn, oid, &nid);
    lattice_rollback(txn);
    return ok ? 1 : 0;
}

static void lattice_odb_free(git_odb_backend *_backend) {
    free(_backend);
}

static lattice_git_odb_backend *create_lattice_odb_backend(lattice_database *db) {
    lattice_git_odb_backend *b = calloc(1, sizeof(*b));
    git_odb_init_backend(&b->parent, GIT_ODB_BACKEND_VERSION);
    b->db = db;
    b->parent.read = lattice_odb_read;
    b->parent.read_header = lattice_odb_read_header;
    b->parent.exists = lattice_odb_exists;
    b->parent.free = lattice_odb_free;
    return b;
}

/* ============================================================================
 * Lightweight Linux C Function Span Extractor (for `git log -L` vs `subspan`)
 * ============================================================================ */

typedef struct {
    char name[96];
    uint32_t offset;
    uint32_t length;
} parsed_c_func;

static bool is_ident_char(uint8_t c) {
    return isalnum(c) || c == '_';
}

static bool is_c_control_kw(const char *s, size_t n) {
    static const char *kws[] = {
        "if", "for", "while", "switch", "return", "sizeof", "typeof",
        "defined", "__attribute__", "likely", "unlikely", "WARN_ON", "BUG_ON"
    };
    for (size_t i = 0; i < sizeof(kws) / sizeof(kws[0]); i++) {
        if (strlen(kws[i]) == n && memcmp(s, kws[i], n) == 0) return true;
    }
    return false;
}

/* Fast column-0 brace-matched C function extractor over UTF-8 Linux `.c` files */
static size_t extract_c_functions(
    const uint8_t *src,
    size_t len,
    parsed_c_func *out,
    size_t max_out
) {
    size_t count = 0;
    size_t i = 0;
    while (i < len && count < max_out) {
        size_t line_start = i;
        while (i < len && src[i] != '\n') i++;
        size_t line_end = i;
        if (i < len) i++;

        /* Look for `{` at column 0 (standard Linux kernel K&R/LKML function body style!)
         * or trailing `) {` on non-indented declaration lines. */
        bool col0_open_brace = (line_end > line_start && src[line_start] == '{');
        if (!col0_open_brace) continue;

        /* Scan backwards up to 4 lines for `func_name(` starting near column 0 */
        size_t decl_start = line_start;
        int back_lines = 0;
        while (decl_start > 0 && back_lines < 4) {
            size_t p = decl_start - 1;
            while (p > 0 && src[p - 1] != '\n') p--;
            if (src[p] == '#' || src[p] == '}' || src[p] == ';') break;
            decl_start = p;
            back_lines++;
            if (src[p] != ' ' && src[p] != '\t') break;
        }

        /* Find first `(` in `[decl_start .. line_start)` preceded by identifier */
        size_t paren = decl_start;
        while (paren < line_start && src[paren] != '(') paren++;
        if (paren >= line_start || paren == decl_start) continue;

        size_t id_end = paren;
        while (id_end > decl_start && (src[id_end - 1] == ' ' || src[id_end - 1] == '\t')) id_end--;
        size_t id_start = id_end;
        while (id_start > decl_start && is_ident_char(src[id_start - 1])) id_start--;
        size_t id_len = id_end - id_start;
        if (id_len < 4 || id_len >= 95 || isdigit(src[id_start])) continue;
        if (is_c_control_kw((const char *)(src + id_start), id_len)) continue;

        /* Find matching `}` at column 0! */
        size_t body_end = i;
        bool found_close = false;
        while (body_end < len) {
            if (src[body_end] == '}' && (body_end == 0 || src[body_end - 1] == '\n')) {
                body_end++;
                if (body_end < len && src[body_end] == '\n') body_end++;
                found_close = true;
                break;
            }
            body_end++;
        }
        if (!found_close) break;

        if (body_end > decl_start && (body_end - decl_start) <= 131072) {
            memcpy(out[count].name, src + id_start, id_len);
            out[count].name[id_len] = '\0';
            out[count].offset = (uint32_t)decl_start;
            out[count].length = (uint32_t)(body_end - decl_start);
            count++;
        }
        i = body_end;
    }
    return count;
}

/* ============================================================================
 * Subsystem Filter & Harvested Kernel Metadata
 * ============================================================================ */

static const char *CORE_SUBSYSTEMS[] = {
    "kernel", "mm", "fs", "ipc", "security", "block", "crypto", "init", "virt"
};
static const size_t NUM_CORE_SUBSYSTEMS = sizeof(CORE_SUBSYSTEMS) / sizeof(CORE_SUBSYSTEMS[0]);

static bool is_allowed_top_dir(const char *name, bool all_subsystems) {
    if (all_subsystems) return true;
    for (size_t i = 0; i < NUM_CORE_SUBSYSTEMS; i++) {
        if (strcmp(name, CORE_SUBSYSTEMS[i]) == 0) return true;
    }
    return false;
}

typedef struct {
    git_oid oid;
    char path[256];
} sampled_blob;

typedef struct {
    char func_name[96];
    char path[256];
} sampled_func;

typedef struct {
    git_repository *src_repo;
    git_odb *src_odb;
    sqlite3 *sq_db;
    sqlite3_stmt *sq_ins_odb;
    sqlite3_stmt *sq_ins_fts;
    sqlite3_stmt *sq_ins_sym;
    lattice_database *lt_db;
    lattice_txn *lt_txn;
    size_t lt_pending_ops;

    oid_map stored_objects;  /* oid -> lattice_node_id */
    oid_map parsed_c_blobs;  /* oid -> 1 (already extracted C functions) */

    uint64_t commits_stored;
    uint64_t trees_stored;
    uint64_t blobs_stored;
    uint64_t fts_files_indexed;
    uint64_t symbol_versions_stored;
    uint64_t raw_git_object_bytes;
    uint64_t raw_symbol_copy_bytes;

    sampled_blob *blob_samples;
    size_t blob_sample_count;
    size_t blob_sample_cap;

    sampled_func *func_samples;
    size_t func_sample_count;
    size_t func_sample_cap;
} ingest_ctx;

static void flush_lattice_batch_if_needed(ingest_ctx *ctx, bool force) {
    if (ctx->lt_txn && (force || ctx->lt_pending_ops >= 4000)) {
        LCHECK(lattice_commit(ctx->lt_txn));
        ctx->lt_txn = NULL;
        ctx->lt_pending_ops = 0;
    }
    if (!force && !ctx->lt_txn) {
        LCHECK(lattice_begin(ctx->lt_db, LATTICE_TXN_READ_WRITE, &ctx->lt_txn));
    }
}

static uint64_t store_git_object_once(
    ingest_ctx *ctx,
    const git_oid *oid,
    bool is_utf8_text_hint,
    lattice_span *span_out
) {
    uint64_t existing_nid = 0;
    if (oid_map_get(&ctx->stored_objects, oid->id, &existing_nid)) {
        if (span_out) {
            lattice_value v_sp = {0};
            if (lattice_node_get_property(ctx->lt_txn, existing_nid, "payload", &v_sp) == LATTICE_OK &&
                v_sp.type == LATTICE_VALUE_SPAN) {
                *span_out = v_sp.data.span_val;
            }
            lattice_value_free(&v_sp);
        }
        return existing_nid;
    }

    git_odb_object *obj = NULL;
    GCHECK(git_odb_read(&obj, ctx->src_odb, oid));
    git_object_t otype = git_odb_object_type(obj);
    size_t osize = git_odb_object_size(obj);
    const uint8_t *odata = (const uint8_t *)git_odb_object_data(obj);

    ctx->raw_git_object_bytes += osize;
    if (otype == GIT_OBJECT_COMMIT) ctx->commits_stored++;
    else if (otype == GIT_OBJECT_TREE) ctx->trees_stored++;
    else if (otype == GIT_OBJECT_BLOB) ctx->blobs_stored++;

    /* 1. Store in SQLite ODB (`odb` WITHOUT ROWID) */
    sqlite3_reset(ctx->sq_ins_odb);
    sqlite3_bind_blob(ctx->sq_ins_odb, 1, oid->id, 20, SQLITE_STATIC);
    sqlite3_bind_int(ctx->sq_ins_odb, 2, (int)otype);
    sqlite3_bind_int64(ctx->sq_ins_odb, 3, (sqlite3_int64)osize);
    sqlite3_bind_blob(ctx->sq_ins_odb, 4, odata ? (const void *)odata : "", (int)osize, SQLITE_STATIC);
    if (sqlite3_step(ctx->sq_ins_odb) != SQLITE_DONE) {
        die_sqlite("insert odb", ctx->sq_db, sqlite3_errcode(ctx->sq_db));
    }

    /* 2. Store in LatticeDB (`:GitObject` ~60B hot metadata + 16B `Span` in `BLOBS`) */
    static const uint8_t empty_byte = 0;
    lattice_span sp = {0, 0, 0};
    bool store_as_text = is_utf8_text_hint && osize > 0 && is_valid_utf8(odata, osize);
    LCHECK(lattice_blob_put(
        ctx->lt_txn,
        osize > 0 ? odata : &empty_byte,
        osize,
        store_as_text,
        &sp));

    lattice_node_id nid = 0;
    LCHECK(lattice_node_create(ctx->lt_txn, "GitObject", &nid));

    lattice_value v_oid = {0}, v_type = {0}, v_size = {0}, v_pay = {0};
    v_oid.type = LATTICE_VALUE_BYTES;
    v_oid.data.bytes_val.ptr = oid->id;
    v_oid.data.bytes_val.len = 20;

    v_type.type = LATTICE_VALUE_INT;
    v_type.data.int_val = (int64_t)otype;

    v_size.type = LATTICE_VALUE_INT;
    v_size.data.int_val = (int64_t)osize;

    v_pay.type = LATTICE_VALUE_SPAN;
    v_pay.data.span_val = sp;

    LCHECK(lattice_node_set_property(ctx->lt_txn, nid, "oid", &v_oid));
    LCHECK(lattice_node_set_property(ctx->lt_txn, nid, "type", &v_type));
    LCHECK(lattice_node_set_property(ctx->lt_txn, nid, "size", &v_size));
    LCHECK(lattice_node_set_property(ctx->lt_txn, nid, "payload", &v_pay));

    if (span_out) *span_out = sp;
    git_odb_object_free(obj);

    oid_map_put(&ctx->stored_objects, oid->id, nid);
    ctx->lt_pending_ops++;
    flush_lattice_batch_if_needed(ctx, false);
    return nid;
}

static bool has_c_or_h_ext(const char *name) {
    size_t n = strlen(name);
    if (n < 3) return false;
    return (strcmp(name + n - 2, ".c") == 0 || strcmp(name + n - 2, ".h") == 0);
}

static bool has_c_ext(const char *name) {
    size_t n = strlen(name);
    return (n >= 3 && strcmp(name + n - 2, ".c") == 0);
}

static void ingest_tree_recursive(
    ingest_ctx *ctx,
    const git_oid *tree_oid,
    const char *prefix,
    int depth,
    int commit_seq,
    bool is_head_commit,
    bool all_subsystems
) {
    bool was_already_stored = oid_map_get(&ctx->stored_objects, tree_oid->id, NULL);
    /* If this exact Merkle subtree OID was already ingested in an earlier commit
     * (and this isn't HEAD), skip re-walking its unchanged children! */
    if (was_already_stored && !is_head_commit) return;

    (void)store_git_object_once(ctx, tree_oid, false, NULL);

    git_tree *tree = NULL;
    GCHECK(git_tree_lookup(&tree, ctx->src_repo, tree_oid));
    size_t count = git_tree_entrycount(tree);

    parsed_c_func *funcs_buf = NULL;

    for (size_t i = 0; i < count; i++) {
        const git_tree_entry *entry = git_tree_entry_byindex(tree, i);
        const char *ename = git_tree_entry_name(entry);
        git_object_t etype = git_tree_entry_type(entry);
        const git_oid *eoid = git_tree_entry_id(entry);

        if (depth == 0 && etype == GIT_OBJECT_TREE && !is_allowed_top_dir(ename, all_subsystems)) {
            continue;
        }

        char rel_path[512];
        if (prefix[0] == '\0') {
            snprintf(rel_path, sizeof(rel_path), "%s", ename);
        } else {
            snprintf(rel_path, sizeof(rel_path), "%s/%s", prefix, ename);
        }

        if (etype == GIT_OBJECT_TREE) {
            ingest_tree_recursive(ctx, eoid, rel_path, depth + 1, commit_seq, is_head_commit, all_subsystems);
        } else if (etype == GIT_OBJECT_BLOB) {
            bool is_code = has_c_or_h_ext(ename);
            lattice_span blob_sp = {0, 0, 0};
            (void)store_git_object_once(ctx, eoid, is_code, &blob_sp);

            if (is_head_commit && strlen(rel_path) < 250 && ctx->blob_sample_count < ctx->blob_sample_cap) {
                /* Uniformly reservoir-ish sample paths across subsystems */
                if ((ctx->blobs_stored % 7) == 0) {
                    ctx->blob_samples[ctx->blob_sample_count].oid = *eoid;
                    snprintf(ctx->blob_samples[ctx->blob_sample_count].path, 256, "%s", rel_path);
                    ctx->blob_sample_count++;
                }
            }

            if (!is_code) continue;

            /* Read raw bytes if needed for HEAD FTS indexing or new C function subspan extraction */
            bool need_head_fts = is_head_commit;
            bool need_c_syms = has_c_ext(ename) && !oid_map_get(&ctx->parsed_c_blobs, eoid->id, NULL);
            if (!need_head_fts && !need_c_syms) continue;

            git_odb_object *bobj = NULL;
            GCHECK(git_odb_read(&bobj, ctx->src_odb, eoid));
            const uint8_t *bdata = (const uint8_t *)git_odb_object_data(bobj);
            size_t bsize = git_odb_object_size(bobj);

            if (bsize > 0 && bsize <= (2 * 1024 * 1024) && is_valid_utf8(bdata, bsize)) {
                /* Ensure we have a valid text Span for zero-copy FTS & SymbolVersion subspans */
                lattice_span text_sp = {0, 0, 0};
                LCHECK(lattice_blob_put(ctx->lt_txn, bdata, bsize, true, &text_sp));

                if (need_head_fts) {
                    /* SQLite FTS5 trigram */
                    sqlite3_reset(ctx->sq_ins_fts);
                    sqlite3_bind_text(ctx->sq_ins_fts, 1, rel_path, -1, SQLITE_TRANSIENT);
                    sqlite3_bind_text(ctx->sq_ins_fts, 2, (const char *)bdata, (int)bsize, SQLITE_STATIC);
                    SCHECK(ctx->sq_db, sqlite3_step(ctx->sq_ins_fts) == SQLITE_DONE ? SQLITE_OK : sqlite3_errcode(ctx->sq_db));

                    /* LatticeDB `:LinuxFile` holding ONLY `{path, content: 16B Span}`! */
                    lattice_node_id fnid = 0;
                    LCHECK(lattice_node_create(ctx->lt_txn, "LinuxFile", &fnid));
                    lattice_value vp = {0}, vc = {0};
                    vp.type = LATTICE_VALUE_STRING;
                    vp.data.string_val.ptr = rel_path;
                    vp.data.string_val.len = strlen(rel_path);
                    vc.type = LATTICE_VALUE_SPAN;
                    vc.data.span_val = text_sp;
                    LCHECK(lattice_node_set_property(ctx->lt_txn, fnid, "path", &vp));
                    LCHECK(lattice_node_set_property(ctx->lt_txn, fnid, "content", &vc));
                    ctx->fts_files_indexed++;
                    ctx->lt_pending_ops++;
                }

                if (need_c_syms) {
                    oid_map_put(&ctx->parsed_c_blobs, eoid->id, 1);
                    if (!funcs_buf) funcs_buf = malloc(sizeof(parsed_c_func) * 256);
                    size_t nfuncs = extract_c_functions(bdata, bsize, funcs_buf, 256);
                    for (size_t fi = 0; fi < nfuncs; fi++) {
                        const parsed_c_func *fn = &funcs_buf[fi];
                        ctx->raw_symbol_copy_bytes += fn->length;

                        /* SQLite `symbols` row (stores inline TEXT copy of function body) */
                        sqlite3_reset(ctx->sq_ins_sym);
                        sqlite3_bind_text(ctx->sq_ins_sym, 1, fn->name, -1, SQLITE_TRANSIENT);
                        sqlite3_bind_text(ctx->sq_ins_sym, 2, rel_path, -1, SQLITE_TRANSIENT);
                        sqlite3_bind_int(ctx->sq_ins_sym, 3, commit_seq);
                        sqlite3_bind_text(ctx->sq_ins_sym, 4, (const char *)(bdata + fn->offset), (int)fn->length, SQLITE_STATIC);
                        SCHECK(ctx->sq_db, sqlite3_step(ctx->sq_ins_sym) == SQLITE_DONE ? SQLITE_OK : sqlite3_errcode(ctx->sq_db));

                        /* LatticeDB `:SymbolVersion` holding a 16-byte subspan into `text_sp` (0 bytes copied!) */
                        lattice_span sub_sp = {
                            .blob_id = text_sp.blob_id,
                            .offset = fn->offset,
                            .length = fn->length,
                        };
                        lattice_node_id snid = 0;
                        LCHECK(lattice_node_create(ctx->lt_txn, "SymbolVersion", &snid));
                        lattice_value vn = {0}, vpath = {0}, vseq = {0}, vbody = {0};
                        vn.type = LATTICE_VALUE_STRING;
                        vn.data.string_val.ptr = fn->name;
                        vn.data.string_val.len = strlen(fn->name);
                        vpath.type = LATTICE_VALUE_STRING;
                        vpath.data.string_val.ptr = rel_path;
                        vpath.data.string_val.len = strlen(rel_path);
                        vseq.type = LATTICE_VALUE_INT;
                        vseq.data.int_val = commit_seq;
                        vbody.type = LATTICE_VALUE_SPAN;
                        vbody.data.span_val = sub_sp;

                        LCHECK(lattice_node_set_property(ctx->lt_txn, snid, "func_name", &vn));
                        LCHECK(lattice_node_set_property(ctx->lt_txn, snid, "path", &vpath));
                        LCHECK(lattice_node_set_property(ctx->lt_txn, snid, "commit_seq", &vseq));
                        LCHECK(lattice_node_set_property(ctx->lt_txn, snid, "body", &vbody));

                        ctx->symbol_versions_stored++;
                        ctx->lt_pending_ops++;

                        if (is_head_commit && strlen(rel_path) < 250 &&
                            ctx->func_sample_count < ctx->func_sample_cap &&
                            (ctx->symbol_versions_stored % 97) == 1) {
                            snprintf(ctx->func_samples[ctx->func_sample_count].func_name, 96, "%s", fn->name);
                            snprintf(ctx->func_samples[ctx->func_sample_count].path, 256, "%s", rel_path);
                            ctx->func_sample_count++;
                        }
                    }
                }
                flush_lattice_batch_if_needed(ctx, false);
            }
            git_odb_object_free(bobj);
        }
    }

    if (funcs_buf) free(funcs_buf);
    git_tree_free(tree);
}

/* ============================================================================
 * External `git` CLI Runner (zero shell overhead via `fork` + `execvp`)
 * ============================================================================ */

static double run_git_cmd_quiet(char *const argv[]) {
    uint64_t t0 = now_ns();
    pid_t pid = fork();
    if (pid == 0) {
        int devnull = open("/dev/null", O_WRONLY);
        if (devnull >= 0) {
            dup2(devnull, STDOUT_FILENO);
            dup2(devnull, STDERR_FILENO);
            close(devnull);
        }
        execvp("git", argv);
        _exit(127);
    }
    int status = 0;
    waitpid(pid, &status, 0);
    return (double)(now_ns() - t0) / 1e6;
}

/* ============================================================================
 * Benchmark 1: `libgit2` Commit Walk + Path/Header Lookups (Cold F_NOCACHE & Warm)
 * ============================================================================ */

static double run_libgit2_odb_walk(
    git_repository *repo,
    const git_oid *head_oid,
    size_t max_commits,
    const sampled_blob *samples,
    size_t sample_count,
    size_t *verified_out
) {
    git_odb *odb = NULL;
    GCHECK(git_repository_odb(&odb, repo));

    uint64_t t0 = now_ns();
    git_revwalk *walk = NULL;
    GCHECK(git_revwalk_new(&walk, repo));
    git_revwalk_sorting(walk, GIT_SORT_TIME);
    GCHECK(git_revwalk_push(walk, head_oid));

    git_oid cid;
    size_t walked = 0;
    while (walked < max_commits && git_revwalk_next(&cid, walk) == 0) {
        git_commit *c = NULL;
        GCHECK(git_commit_lookup(&c, repo, &cid));
        git_tree *root = NULL;
        GCHECK(git_commit_tree(&root, c));
        walked += git_tree_entrycount(root);
        git_tree_free(root);
        git_commit_free(c);
    }
    git_revwalk_free(walk);

    /* Probe `read_header` + `git_tree_entry_bypath` across sampled kernel blobs */
    git_commit *head_c = NULL;
    git_tree *head_tree = NULL;
    GCHECK(git_commit_lookup(&head_c, repo, head_oid));
    GCHECK(git_commit_tree(&head_tree, head_c));

    size_t checks = sample_count < 300 ? sample_count : 300;
    for (size_t i = 0; i < checks; i++) {
        git_tree_entry *te = NULL;
        if (git_tree_entry_bypath(&te, head_tree, samples[i].path) == 0) {
            size_t olen = 0;
            git_object_t otype = GIT_OBJECT_ANY;
            GCHECK(git_odb_read_header(&olen, &otype, odb, git_tree_entry_id(te)));
            walked += olen;
            git_tree_entry_free(te);
        }
    }

    git_tree_free(head_tree);
    git_commit_free(head_c);
    git_odb_free(odb);

    *verified_out = walked;
    return (double)(now_ns() - t0) / 1e6;
}

int main(int argc, char **argv) {
    const char *repo_path = "/tmp/linux-kernel-bench";
    size_t max_commits = 60;
    uint32_t cache_mb = 8;
    bool all_subsystems = false;

    for (int i = 1; i < argc; i++) {
        if (strcmp(argv[i], "--repo") == 0 && i + 1 < argc) {
            repo_path = argv[++i];
        } else if (strcmp(argv[i], "--commits") == 0 && i + 1 < argc) {
            max_commits = (size_t)strtoul(argv[++i], NULL, 10);
        } else if (strcmp(argv[i], "--cache-mb") == 0 && i + 1 < argc) {
            cache_mb = (uint32_t)strtoul(argv[++i], NULL, 10);
        } else if (strcmp(argv[i], "--all-subsystems") == 0) {
            all_subsystems = true;
        } else if (strcmp(argv[i], "--quick") == 0) {
            max_commits = 25;
        }
    }

    git_libgit2_init();

    git_repository *src_repo = NULL;
    if (git_repository_open(&src_repo, repo_path) < 0) {
        fprintf(stderr, "ERROR: Linux kernel repository not found at %s\n", repo_path);
        return 1;
    }

    git_oid head_oid;
    GCHECK(git_reference_name_to_id(&head_oid, src_repo, "HEAD"));
    char head_hex[41] = {0};
    git_oid_tostr(head_hex, sizeof(head_hex), &head_oid);

    const char *sq_path = "/tmp/atc27_linux_git_sqlite.db";
    const char *lt_path = "/tmp/atc27_linux_git_lattice.ltdb";
    const char *sq_cold_path = "/tmp/atc27_linux_git_sqlite_cold.db";
    const char *lt_cold_path = "/tmp/atc27_linux_git_lattice_cold.ltdb";
    remove_db_files(sq_path);
    remove_db_files(lt_path);
    remove_db_files(sq_cold_path);
    remove_db_files(lt_cold_path);

    printf("================================================================================================================\n");
    printf("ACM SIGOPS ATC '27 — Pluggable libgit2 ODB & Code-Graph Benchmark on the Linux Kernel\n");
    printf("Source Repo : %s (HEAD %s)\n", repo_path, head_hex);
    printf("Scope       : %zu real Linux commits | %s | Bounded Cold Cache = %u MiB (F_NOCACHE)\n",
           max_commits,
           all_subsystems ? "ALL 98k+ Linux kernel subsystems" : "Core kernel subsystems (kernel, mm, fs, ipc, security, block, crypto, init, virt)",
           cache_mb);
    printf("Versions    : LatticeDB %s | SQLite %s | libgit2 %d.%d.%d\n",
           lattice_version(), sqlite3_libversion(), LIBGIT2_VER_MAJOR, LIBGIT2_VER_MINOR, LIBGIT2_VER_REVISION);
    printf("================================================================================================================\n");
    fflush(stdout);

    /* 1. Open & configure SQLite 3 ODB + FTS5 trigram + Symbols */
    sqlite3 *sq_db = NULL;
    SCHECK(NULL, sqlite3_open(sq_path, &sq_db));
    SCHECK(sq_db, sqlite3_exec(sq_db,
        "PRAGMA page_size = 4096;"
        "PRAGMA journal_mode = WAL;"
        "PRAGMA synchronous = NORMAL;"
        "PRAGMA cache_size = -65536;"
        "CREATE TABLE odb (oid BLOB(20) PRIMARY KEY, type INTEGER NOT NULL, size INTEGER NOT NULL, data BLOB NOT NULL) WITHOUT ROWID;"
        "CREATE TABLE symbols (id INTEGER PRIMARY KEY, func_name TEXT NOT NULL, path TEXT NOT NULL, commit_seq INTEGER NOT NULL, body TEXT NOT NULL);"
        "CREATE INDEX idx_symbols_func ON symbols(func_name, commit_seq DESC);"
        "CREATE VIRTUAL TABLE files_fts USING fts5(path, content, tokenize='trigram');",
        NULL, NULL, NULL));

    /* 2. Open & configure LatticeDB ODB (`:GitObject`, `:LinuxFile`, `:SymbolVersion`) */
    lattice_open_options_v5 lt_opts;
    memset(&lt_opts, 0, sizeof(lt_opts));
    lt_opts.struct_size = sizeof(lt_opts);
    lt_opts.create = true;
    lt_opts.cache_size_mb = 128;
    lt_opts.page_size = 4096;
    lt_opts.enable_wal = true;
    lt_opts.lock = true;
    lt_opts.sync_mode = LATTICE_SYNC_MODE_NORMAL;
    lt_opts.changefeed_retention = LATTICE_CHANGEFEED_RETENTION_OFF;

    lattice_database *lt_db = NULL;
    LCHECK(lattice_open_v5(lt_path, &lt_opts, &lt_db));
    LCHECK(lattice_node_property_index_create(lt_db, "GitObject", "oid"));
    LCHECK(lattice_node_property_index_create(lt_db, "SymbolVersion", "func_name"));

    lattice_fts_index_options fts_opts = {
        .use_stemming = false,
        .split_identifiers = true,
        .trigrams = true,
        .remove_stop_words = false,
        .remove_accents = false,
    };
    LCHECK(lattice_node_fts_index_create_with_options(lt_db, "LinuxFile", "content", &fts_opts));

    /* 3. Ingest real Linux kernel commit DAG, trees, blobs, and zero-copy C function spans */
    ingest_ctx ctx;
    memset(&ctx, 0, sizeof(ctx));
    ctx.src_repo = src_repo;
    GCHECK(git_repository_odb(&ctx.src_odb, src_repo));
    ctx.sq_db = sq_db;
    ctx.lt_db = lt_db;
    oid_map_init(&ctx.stored_objects, 65536);
    oid_map_init(&ctx.parsed_c_blobs, 32768);
    ctx.blob_sample_cap = 512;
    ctx.blob_samples = calloc(ctx.blob_sample_cap, sizeof(sampled_blob));
    ctx.func_sample_cap = 64;
    ctx.func_samples = calloc(ctx.func_sample_cap, sizeof(sampled_func));

    SCHECK(sq_db, sqlite3_prepare_v2(sq_db, "INSERT OR IGNORE INTO odb(oid, type, size, data) VALUES (?1, ?2, ?3, ?4);", -1, &ctx.sq_ins_odb, NULL));
    SCHECK(sq_db, sqlite3_prepare_v2(sq_db, "INSERT INTO files_fts(path, content) VALUES (?1, ?2);", -1, &ctx.sq_ins_fts, NULL));
    SCHECK(sq_db, sqlite3_prepare_v2(sq_db, "INSERT INTO symbols(func_name, path, commit_seq, body) VALUES (?1, ?2, ?3, ?4);", -1, &ctx.sq_ins_sym, NULL));

    uint64_t t_ing0 = now_ns();
    SCHECK(sq_db, sqlite3_exec(sq_db, "BEGIN;", NULL, NULL, NULL));
    LCHECK(lattice_begin(lt_db, LATTICE_TXN_READ_WRITE, &ctx.lt_txn));

    git_revwalk *ing_walk = NULL;
    GCHECK(git_revwalk_new(&ing_walk, src_repo));
    git_revwalk_sorting(ing_walk, GIT_SORT_TIME);
    GCHECK(git_revwalk_push(ing_walk, &head_oid));

    git_oid *commit_oids = calloc(max_commits, sizeof(git_oid));
    uint64_t *commit_nids = calloc(max_commits, sizeof(uint64_t));
    size_t actual_commits = 0;
    while (actual_commits < max_commits && git_revwalk_next(&commit_oids[actual_commits], ing_walk) == 0) {
        git_oid *coid = &commit_oids[actual_commits];
        commit_nids[actual_commits] = store_git_object_once(&ctx, coid, false, NULL);

        git_commit *cobj = NULL;
        GCHECK(git_commit_lookup(&cobj, src_repo, coid));
        const git_oid *root_tree_oid = git_commit_tree_id(cobj);

        ingest_tree_recursive(
            &ctx,
            root_tree_oid,
            "",
            0,
            (int)(max_commits - actual_commits),
            actual_commits == 0,
            all_subsystems);

        git_commit_free(cobj);
        actual_commits++;
    }
    git_revwalk_free(ing_walk);

    /* Wire commit `PARENT` graph edges in LatticeDB */
    for (size_t ci = 0; ci < actual_commits; ci++) {
        git_commit *cobj = NULL;
        GCHECK(git_commit_lookup(&cobj, src_repo, &commit_oids[ci]));
        unsigned int np = git_commit_parentcount(cobj);
        for (unsigned int pi = 0; pi < np; pi++) {
            const git_oid *poid = git_commit_parent_id(cobj, pi);
            /* Ensure parent commit object exists in ODB so `libgit2` revwalk boundary checks work */
            uint64_t pnid = store_git_object_once(&ctx, poid, false, NULL);
            lattice_edge_id eid = 0;
            LCHECK(lattice_edge_create(ctx.lt_txn, commit_nids[ci], pnid, "PARENT", &eid));
            ctx.lt_pending_ops++;
            flush_lattice_batch_if_needed(&ctx, false);
        }
        git_commit_free(cobj);
    }

    flush_lattice_batch_if_needed(&ctx, true);
    SCHECK(sq_db, sqlite3_exec(sq_db, "COMMIT;", NULL, NULL, NULL));
    SCHECK(sq_db, sqlite3_exec(sq_db, "PRAGMA wal_checkpoint(TRUNCATE);", NULL, NULL, NULL));
    LCHECK(lattice_checkpoint(lt_db, LATTICE_CHECKPOINT_TRUNCATE, NULL));
    double ingest_secs = (double)(now_ns() - t_ing0) / 1e9;

    sqlite3_finalize(ctx.sq_ins_odb);
    sqlite3_finalize(ctx.sq_ins_fts);
    sqlite3_finalize(ctx.sq_ins_sym);
    sqlite3_close(sq_db);
    LCHECK(lattice_close(lt_db));

    double raw_git_mb = (double)ctx.raw_git_object_bytes / (1024.0 * 1024.0);
    double raw_sym_mb = (double)ctx.raw_symbol_copy_bytes / (1024.0 * 1024.0);
    double sq_file_mb = (double)total_db_bytes(sq_path) / (1024.0 * 1024.0);
    double lt_file_mb = (double)total_db_bytes(lt_path) / (1024.0 * 1024.0);

    printf("\n--- Part 1: Linux Kernel Corpus & Storage Footprint ---\n");
    printf("  Ingested Objects : %llu commits | %llu trees | %llu blobs (%llu total unique Git objects)\n",
           (unsigned long long)ctx.commits_stored,
           (unsigned long long)ctx.trees_stored,
           (unsigned long long)ctx.blobs_stored,
           (unsigned long long)(ctx.commits_stored + ctx.trees_stored + ctx.blobs_stored));
    printf("  Indexed Code     : %llu HEAD .c/.h files (trigram FTS) | %llu C function versions (`subspan`)\n",
           (unsigned long long)ctx.fts_files_indexed,
           (unsigned long long)ctx.symbol_versions_stored);
    printf("  Raw Payload Size : %.2f MiB raw Git objects (+ %.2f MiB C function bodies = %.2f MiB unshared)\n",
           raw_git_mb, raw_sym_mb, raw_git_mb + raw_sym_mb);
    printf("  SQLite 3 ODB+FTS : %.2f MiB on disk (inline `odb.data` BLOB + `symbols.body` + FTS5 trigram)\n",
           sq_file_mb);
    printf("  LatticeDB Single : %.2f MiB on disk (32 KiB LZ4 `BLOBS` + 0-copy 16B `Span` + Trigram FTS) [%.2fx smaller than SQLite]\n",
           lt_file_mb, sq_file_mb / (lt_file_mb > 0.01 ? lt_file_mb : 1.0));
    printf("  Joint Ingest Time: %.2f s\n", ingest_secs);
    fflush(stdout);

    /* ========================================================================
     * Part 2: Unmodified `libgit2` `git_revwalk` + `git_tree_entry_bypath` + `read_header`
     *         Cold `F_NOCACHE` (bounded `cache_mb` MiB cache, `libgit2` object cache OFF) & Warm
     * ======================================================================== */
    git_libgit2_opts(GIT_OPT_ENABLE_CACHING, 0);

    size_t pack_ver = 0;
    double pack_walk_ms = run_libgit2_odb_walk(src_repo, &head_oid, actual_commits, ctx.blob_samples, ctx.blob_sample_count, &pack_ver);

    /* Cold F_NOCACHE SQLite ODB */
    clone_uncached_file(sq_path, sq_cold_path);
    sqlite3 *sq_cold = NULL;
    SCHECK(NULL, sqlite3_open(sq_cold_path, &sq_cold));
    char pragma_buf[128];
    snprintf(pragma_buf, sizeof(pragma_buf), "PRAGMA mmap_size = 0; PRAGMA cache_size = -%u;", cache_mb * 1024);
    SCHECK(sq_cold, sqlite3_exec(sq_cold, pragma_buf, NULL, NULL, NULL));
    enable_nocache_for_prefix(sq_cold_path);

    sqlite_git_odb_backend *sq_backend = create_sqlite_odb_backend(sq_cold);
    git_odb *sq_git_odb = NULL;
    git_repository *sq_git_repo = NULL;
    GCHECK(git_odb_new(&sq_git_odb));
    GCHECK(git_odb_add_backend(sq_git_odb, &sq_backend->parent, 1));
    GCHECK(git_repository_new(&sq_git_repo));
    GCHECK(git_repository_set_odb(sq_git_repo, sq_git_odb));

    size_t sq_ver = 0;
    double sq_cold_walk_ms = run_libgit2_odb_walk(sq_git_repo, &head_oid, actual_commits, ctx.blob_samples, ctx.blob_sample_count, &sq_ver);
    double sq_warm_walk_ms = run_libgit2_odb_walk(sq_git_repo, &head_oid, actual_commits, ctx.blob_samples, ctx.blob_sample_count, &sq_ver);

    /* Cold F_NOCACHE LatticeDB ODB */
    clone_uncached_file(lt_path, lt_cold_path);
    lattice_open_options_v5 lt_cold_opts;
    memset(&lt_cold_opts, 0, sizeof(lt_cold_opts));
    lt_cold_opts.struct_size = sizeof(lt_cold_opts);
    lt_cold_opts.read_only = false;
    lt_cold_opts.cache_size_mb = cache_mb;
    lt_cold_opts.enable_wal = true;
    lt_cold_opts.lock = true;

    lattice_database *lt_cold = NULL;
    LCHECK(lattice_open_v5(lt_cold_path, &lt_cold_opts, &lt_cold));
    enable_nocache_for_prefix(lt_cold_path);

    lattice_git_odb_backend *lt_backend = create_lattice_odb_backend(lt_cold);
    git_odb *lt_git_odb = NULL;
    git_repository *lt_git_repo = NULL;
    GCHECK(git_odb_new(&lt_git_odb));
    GCHECK(git_odb_add_backend(lt_git_odb, &lt_backend->parent, 1));
    GCHECK(git_repository_new(&lt_git_repo));
    GCHECK(git_repository_set_odb(lt_git_repo, lt_git_odb));

    size_t lt_ver = 0;
    double lt_cold_walk_ms = run_libgit2_odb_walk(lt_git_repo, &head_oid, actual_commits, ctx.blob_samples, ctx.blob_sample_count, &lt_ver);
    double lt_warm_walk_ms = run_libgit2_odb_walk(lt_git_repo, &head_oid, actual_commits, ctx.blob_samples, ctx.blob_sample_count, &lt_ver);

    /* Also measure native LatticeDB 27-byte `PARENT` edge commit-graph walk! */
    uint64_t t_edge0 = now_ns();
    size_t native_edges_walked = 0;
    {
        lattice_txn *rtxn = NULL;
        LCHECK(lattice_begin(lt_cold, LATTICE_TXN_READ_ONLY, &rtxn));
        for (size_t ci = 0; ci < actual_commits; ci++) {
            lattice_edge_result *eres = NULL;
            LCHECK(lattice_edge_get_outgoing_by_type(rtxn, commit_nids[ci], "PARENT", 0, &eres));
            native_edges_walked += lattice_edge_result_count(eres);
            lattice_edge_result_free(eres);
        }
        lattice_rollback(rtxn);
    }
    double lt_native_dag_ms = (double)(now_ns() - t_edge0) / 1e6;

    printf("\n--- Part 2: Unmodified `libgit2` Commit + Tree + `read_header` Walk (%u MiB Cache, libgit2 Cache OFF) ---\n", cache_mb);
    printf("  libgit2 + Packfile (OS cache)        : %8.2f ms  (checksum=%zu)\n", pack_walk_ms, pack_ver);
    printf("  libgit2 + SQLite 3 ODB (Cold/Warm)   : %8.2f ms cold | %8.2f ms warm  (checksum=%zu)\n",
           sq_cold_walk_ms, sq_warm_walk_ms, sq_ver);
    printf("  libgit2 + LatticeDB ODB (Cold/Warm)  : %8.2f ms cold | %8.2f ms warm  (checksum=%zu)\n",
           lt_cold_walk_ms, lt_warm_walk_ms, lt_ver);
    printf("  LatticeDB Native 27B `PARENT` Walk   : %8.3f ms (%zu commit edges traversed, 0 blob touches)\n",
           lt_native_dag_ms, native_edges_walked);

    /* ========================================================================
     * Part 3: Code Search (`git grep` vs SQLite `FTS5 trigram` vs LatticeDB v0.25.0 Trigram+Span)
     * ======================================================================== */
    static const char *GREP_QUERIES[8] = {
        "try_to_wake_up",
        "vruntime",
        "rcu_read_lock",
        "folio_batch",
        "wake_up_new",
        "spin_lock_irq",
        "page_fault",
        "sched_clock"
    };

    double git_grep_total_ms = 0.0;
    for (size_t qi = 0; qi < 8; qi++) {
        if (all_subsystems) {
            char *gargv[] = {"git", "-C", (char *)repo_path, "grep", "-F", "-m", "1", (char *)GREP_QUERIES[qi], "--", "*.c", "*.h", NULL};
            git_grep_total_ms += run_git_cmd_quiet(gargv);
        } else {
            char *gargv[] = {
                "git", "-C", (char *)repo_path, "grep", "-F", "-m", "1", (char *)GREP_QUERIES[qi], "--",
                "kernel", "mm", "fs", "ipc", "security", "block", "crypto", "init", "virt", NULL
            };
            git_grep_total_ms += run_git_cmd_quiet(gargv);
        }
    }

    /* Reopen warm handles for interactive search & function history comparison */
    sqlite3 *sq_warm = NULL;
    SCHECK(NULL, sqlite3_open(sq_path, &sq_warm));
    lattice_open_options_v5 lt_warm_opts = lt_opts;
    lt_warm_opts.create = false;
    lattice_database *lt_warm = NULL;
    LCHECK(lattice_open_v5(lt_path, &lt_warm_opts, &lt_warm));

    sqlite3_stmt *sq_fts_st = NULL;
    SCHECK(sq_warm, sqlite3_prepare_v2(
        sq_warm,
        "SELECT path, substr(content, 1, 96) FROM files_fts WHERE files_fts MATCH ?1 LIMIT 20;",
        -1, &sq_fts_st, NULL));

    uint64_t t_sq_fts0 = now_ns();
    size_t sq_fts_hits = 0;
    for (size_t qi = 0; qi < 8; qi++) {
        char qquoted[128];
        snprintf(qquoted, sizeof(qquoted), "\"%s\"", GREP_QUERIES[qi]);
        sqlite3_reset(sq_fts_st);
        sqlite3_bind_text(sq_fts_st, 1, qquoted, -1, SQLITE_STATIC);
        while (sqlite3_step(sq_fts_st) == SQLITE_ROW) {
            sq_fts_hits++;
        }
    }
    double sq_fts_total_ms = (double)(now_ns() - t_sq_fts0) / 1e6;
    sqlite3_finalize(sq_fts_st);

    uint64_t t_lt_fts0 = now_ns();
    size_t lt_fts_hits = 0;
    {
        uint8_t snippet_buf[96];
        for (size_t qi = 0; qi < 8; qi++) {
            char wild[128];
            snprintf(wild, sizeof(wild), "*%s*", GREP_QUERIES[qi]);
            lattice_fts_result *fres = NULL;
            LCHECK(lattice_fts_search(lt_warm, "LinuxFile", "content", wild, strlen(wild), 20, &fres));
            uint32_t cnt = lattice_fts_result_count(fres);
            lattice_txn *rtxn = NULL;
            LCHECK(lattice_begin(lt_warm, LATTICE_TXN_READ_ONLY, &rtxn));
            for (uint32_t hi = 0; hi < cnt; hi++) {
                lattice_node_id fnid = 0;
                float score = 0.0f;
                LCHECK(lattice_fts_result_get(fres, hi, &fnid, &score));
                lattice_value vp = {0}, vc = {0};
                if (lattice_node_get_property(rtxn, fnid, "path", &vp) == LATTICE_OK &&
                    lattice_node_get_property(rtxn, fnid, "content", &vc) == LATTICE_OK &&
                    vc.type == LATTICE_VALUE_SPAN) {
                    size_t got = 0;
                    LCHECK(lattice_span_read(lt_warm, rtxn, vc.data.span_val, 0, sizeof(snippet_buf), snippet_buf, &got, NULL));
                    lt_fts_hits++;
                }
                lattice_value_free(&vp);
                lattice_value_free(&vc);
            }
            lattice_rollback(rtxn);
            lattice_fts_result_free(fres);
        }
    }
    double lt_fts_total_ms = (double)(now_ns() - t_lt_fts0) / 1e6;

    printf("\n--- Part 3: Substring & Identifier Search across Linux Kernel (8 Queries, Top-20 + 96B Snippet) ---\n");
    printf("  Stock `git grep -F` (linear blob scan): %8.2f ms total (%7.2f ms / query)\n",
           git_grep_total_ms, git_grep_total_ms / 8.0);
    printf("  SQLite 3 `FTS5 (tokenize='trigram')` : %8.2f ms total (%7.2f ms / query, %zu hits)\n",
           sq_fts_total_ms, sq_fts_total_ms / 8.0, sq_fts_hits);
    printf("  LatticeDB Trigram FTS + `Span` Read  : %8.2f ms total (%7.2f ms / query, %zu hits) [%.1fx faster than `git grep`]\n",
           lt_fts_total_ms, lt_fts_total_ms / 8.0, lt_fts_hits,
           git_grep_total_ms / (lt_fts_total_ms > 0.001 ? lt_fts_total_ms : 0.001));

    /* ========================================================================
     * Part 4: Function History & Body Lookup (`git log -L :func:file.c` vs `SymbolVersion` Span)
     * ======================================================================== */
    size_t n_func_queries = ctx.func_sample_count < 8 ? ctx.func_sample_count : 8;
    double git_log_l_ms = 0.0;
    char rev_bound[32];
    snprintf(rev_bound, sizeof(rev_bound), "-n%zu", actual_commits);
    for (size_t fi = 0; fi < n_func_queries; fi++) {
        char lspec[400];
        snprintf(lspec, sizeof(lspec), ":%s:%s", ctx.func_samples[fi].func_name, ctx.func_samples[fi].path);
        char *largv[] = {"git", "-C", (char *)repo_path, "log", rev_bound, "-L", lspec, NULL};
        git_log_l_ms += run_git_cmd_quiet(largv);
    }

    sqlite3_stmt *sq_sym_st = NULL;
    SCHECK(sq_warm, sqlite3_prepare_v2(
        sq_warm,
        "SELECT commit_seq, body FROM symbols WHERE func_name = ?1 ORDER BY commit_seq DESC LIMIT 10;",
        -1, &sq_sym_st, NULL));
    uint64_t t_sq_sym0 = now_ns();
    size_t sq_sym_bytes = 0;
    for (size_t fi = 0; fi < n_func_queries; fi++) {
        sqlite3_reset(sq_sym_st);
        sqlite3_bind_text(sq_sym_st, 1, ctx.func_samples[fi].func_name, -1, SQLITE_STATIC);
        while (sqlite3_step(sq_sym_st) == SQLITE_ROW) {
            sq_sym_bytes += (size_t)sqlite3_column_bytes(sq_sym_st, 1);
        }
    }
    double sq_sym_ms = (double)(now_ns() - t_sq_sym0) / 1e6;
    sqlite3_finalize(sq_sym_st);

    uint64_t t_lt_sym0 = now_ns();
    size_t lt_sym_bytes = 0;
    {
        uint8_t *fbuf = malloc(131072);
        lattice_txn *rtxn = NULL;
        LCHECK(lattice_begin(lt_warm, LATTICE_TXN_READ_ONLY, &rtxn));
        for (size_t fi = 0; fi < n_func_queries; fi++) {
            lattice_value k = {0};
            k.type = LATTICE_VALUE_STRING;
            k.data.string_val.ptr = ctx.func_samples[fi].func_name;
            k.data.string_val.len = strlen(ctx.func_samples[fi].func_name);
            lattice_node_id *sids = NULL;
            size_t scnt = 0;
            LCHECK(lattice_nodes_find_by_label_property(rtxn, "SymbolVersion", "func_name", &k, 10, &sids, &scnt));
            for (size_t si = 0; si < scnt; si++) {
                lattice_value vb = {0};
                if (lattice_node_get_property(rtxn, sids[si], "body", &vb) == LATTICE_OK &&
                    vb.type == LATTICE_VALUE_SPAN) {
                    size_t got = 0;
                    LCHECK(lattice_span_read(lt_warm, rtxn, vb.data.span_val, 0, vb.data.span_val.length, fbuf, &got, NULL));
                    lt_sym_bytes += got;
                }
                lattice_value_free(&vb);
            }
            if (sids) lattice_free_node_ids(sids, scnt);
        }
        lattice_rollback(rtxn);
        free(fbuf);
    }
    double lt_sym_ms = (double)(now_ns() - t_lt_sym0) / 1e6;

    printf("\n--- Part 4: Function Lineage & Source Hydration (%zu Linux C Functions across %zu Commits) ---\n",
           n_func_queries, actual_commits);
    printf("  Stock `git log -L :func:file.c`      : %8.2f ms total (%7.2f ms / func)\n",
           git_log_l_ms, n_func_queries ? git_log_l_ms / (double)n_func_queries : 0.0);
    printf("  SQLite 3 Indexed `symbols` Table     : %8.3f ms total (%7.3f ms / func, %zu B hydrated)\n",
           sq_sym_ms, n_func_queries ? sq_sym_ms / (double)n_func_queries : 0.0, sq_sym_bytes);
    printf("  LatticeDB `SymbolVersion` + `subspan`: %8.3f ms total (%7.3f ms / func, %zu B hydrated) [%.0fx faster than `git log -L`]\n",
           lt_sym_ms, n_func_queries ? lt_sym_ms / (double)n_func_queries : 0.0, lt_sym_bytes,
           git_log_l_ms / (lt_sym_ms > 0.001 ? lt_sym_ms : 0.001));

    /* ========================================================================
     * Part 5: Isolated Writable Sandboxes (`git worktree add` vs SQLite `.backup` vs LatticeDB `fork()`)
     * ======================================================================== */
    const char *wt_path = "/tmp/atc27_linux_wt_probe";
    {
        char *rm_argv[] = {"git", "-C", (char *)repo_path, "worktree", "remove", "--force", (char *)wt_path, NULL};
        (void)run_git_cmd_quiet(rm_argv);
    }
    char *wt_add_argv[] = {"git", "-C", (char *)repo_path, "worktree", "add", "--detach", "-q", (char *)wt_path, "HEAD", NULL};
    double single_wt_add_ms = run_git_cmd_quiet(wt_add_argv);
    char *wt_rm_argv[] = {"git", "-C", (char *)repo_path, "worktree", "remove", "--force", (char *)wt_path, NULL};
    (void)run_git_cmd_quiet(wt_rm_argv);

    /* SQLite online `.backup` clone (16 sandboxes -> measure 4 and scale per-sandbox mean) */
    uint64_t t_sq_fork0 = now_ns();
    for (int bi = 0; bi < 4; bi++) {
        char bpath[128];
        snprintf(bpath, sizeof(bpath), "/tmp/atc27_sq_fork_%d.db", bi);
        remove_db_files(bpath);
        sqlite3 *dst = NULL;
        SCHECK(NULL, sqlite3_open(bpath, &dst));
        sqlite3_backup *bak = sqlite3_backup_init(dst, "main", sq_warm, "main");
        if (!bak) die_sqlite("backup_init", dst, sqlite3_errcode(dst));
        sqlite3_backup_step(bak, -1);
        sqlite3_backup_finish(bak);
        SCHECK(dst, sqlite3_exec(dst, "INSERT INTO symbols(func_name, path, commit_seq, body) VALUES ('agent_patch_fn', 'kernel/sched/core.c', 999999, 'static void agent_patch_fn(void) {}');", NULL, NULL, NULL));
        sqlite3_close(dst);
        remove_db_files(bpath);
    }
    double sq_per_sandbox_ms = ((double)(now_ns() - t_sq_fork0) / 1e6) / 4.0;

    /* LatticeDB `OverlayVfs` O(1) CoW `fork()` + patch + 3-way `merge_fork()` across 16 sandboxes! */
    uint64_t t_lt_fork0 = now_ns();
    for (int bi = 0; bi < 16; bi++) {
        lattice_database *branch = NULL;
        LCHECK(lattice_database_fork(lt_warm, &branch));
        lattice_txn *btxn = NULL;
        LCHECK(lattice_begin(branch, LATTICE_TXN_READ_WRITE, &btxn));
        const char *patch_code = "static void agent_patch_fn(struct rq *rq) { rq->clock_update_flags |= RQCF_REQ_SKIP; }\n";
        lattice_span psp = {0, 0, 0};
        LCHECK(lattice_blob_put(btxn, (const uint8_t *)patch_code, strlen(patch_code), true, &psp));
        lattice_node_id pnid = 0;
        LCHECK(lattice_node_create(btxn, "SymbolVersion", &pnid));
        lattice_value vbody = {0};
        vbody.type = LATTICE_VALUE_SPAN;
        vbody.data.span_val = psp;
        LCHECK(lattice_node_set_property(btxn, pnid, "body", &vbody));
        LCHECK(lattice_commit(btxn));
        if (bi == 0) {
            lattice_merge_stats mstats = {0};
            LCHECK(lattice_database_merge_fork(lt_warm, branch, &mstats));
        }
        LCHECK(lattice_close(branch));
    }
    double lt_16_sandboxes_ms = (double)(now_ns() - t_lt_fork0) / 1e6;

    printf("\n--- Part 5: Isolated Coding-Agent Sandboxes (Fork Entire Repo + Patch + Merge/Discard) ---\n");
    printf("  Stock `git worktree add` (98,464 files): %9.2f ms / sandbox (~%8.1f s for 16 sandboxes)\n",
           single_wt_add_ms, (single_wt_add_ms * 16.0) / 1000.0);
    printf("  SQLite 3 `.backup` Clone + Patch       : %9.2f ms / sandbox (~%8.2f s for 16 sandboxes)\n",
           sq_per_sandbox_ms, (sq_per_sandbox_ms * 16.0) / 1000.0);
    printf("  LatticeDB `OverlayVfs` CoW `fork()`    : %9.3f ms / sandbox ( %8.2f ms total for ALL 16 sandboxes + 3-way merge!) [%.0fx faster than `git worktree`]\n",
           lt_16_sandboxes_ms / 16.0, lt_16_sandboxes_ms,
           (single_wt_add_ms * 16.0) / (lt_16_sandboxes_ms > 0.001 ? lt_16_sandboxes_ms : 0.001));
    printf("================================================================================================================\n");

    git_repository_free(sq_git_repo);
    git_odb_free(sq_git_odb);
    sqlite3_close(sq_cold);

    git_repository_free(lt_git_repo);
    git_odb_free(lt_git_odb);
    LCHECK(lattice_close(lt_cold));

    sqlite3_close(sq_warm);
    LCHECK(lattice_close(lt_warm));

    git_odb_free(ctx.src_odb);
    git_repository_free(src_repo);
    oid_map_free(&ctx.stored_objects);
    oid_map_free(&ctx.parsed_c_blobs);
    free(ctx.blob_samples);
    free(ctx.func_samples);
    free(commit_oids);
    free(commit_nids);

    remove_db_files(sq_path);
    remove_db_files(lt_path);
    remove_db_files(sq_cold_path);
    remove_db_files(lt_cold_path);
    git_libgit2_shutdown();
    return 0;
}
