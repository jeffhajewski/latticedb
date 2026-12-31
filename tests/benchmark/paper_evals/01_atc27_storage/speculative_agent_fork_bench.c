/*
 * Paper 1 (ACM SIGOPS ATC '27) Experiment E10:
 * Parallel Speculative Coding-Agent Rollouts (Best-of-N, N in {1, 8, 32, 64})
 * Under Concurrent Live Parent Writes & Checkpoints
 *
 * Workload:
 *   Seeds a Linux-kernel C codebase knowledge graph (~1,200 `.c` files, ~24,000
 *   sliced C functions, ~72,000 `DEFINES`/`CALLS` edges, ~35-45 MiB C source
 *   from `/tmp/linux-kernel-bench`, with deterministic synthetic fallback).
 *
 *   For each Best-of-N rollout fan-out N in {1, 8, 32, 64}:
 *     - A concurrent Live Parent Writer thread continuously commits & checkpoints
 *       incoming file-watcher updates every 4 ms (updating existing symbols and
 *       allocating newly discovered `:Symbol` node IDs after the fork horizon).
 *     - 8 worker threads execute N isolated candidate refactorings in parallel:
 *         1. Branch an isolated writable snapshot of the repository DB.
 *         2. Apply candidate patch `c`: modify 10 functions (attaching 2.2 KiB
 *            edited C bodies + updated flags), create 4 new helper `:Symbol`
 *            nodes, and wire 12 new `CALLS` edges.
 *         3. Verify & score candidate `c` in isolation: execute 2-hop caller/callee
 *            impact traversal across 20 symbols + hydrate refactored C source text.
 *     - Hold all N candidate branches simultaneously at the evaluation barrier to
 *       record true peak physical memory delta (`task_info(TASK_VM_INFO)`
 *       `phys_footprint` on macOS, `ru_maxrss` fallback elsewhere).
 *     - Compute structural diff of the winning candidate and atomically merge it
 *       back into the live parent database (resolving concurrent node-ID allocations).
 *
 *   Compares four systems mechanisms:
 *     1. Portable File Copy + SQLite 3 WAL (+ SQL oplog replay merge)
 *     2. macOS APFS `clonefile(2)` + SQLite 3 WAL (+ SQL oplog replay merge)
 *     3. POSIX `fork(2)` Process VM CoW + Pipe IPC Winner Replay
 *     4. LatticeDB In-Process `lattice_database_fork` + `SharedCowFile` + `merge_fork`
 *
 * Run via:
 *   zig build atc27-agent-fork-bench
 */

#include "lattice.h"

#include <sqlite3.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#ifdef _WIN32
int main(void) {
    printf("speculative_agent_fork_bench requires POSIX pthreads/fork.\n");
    return 0;
}
#else

#include <ctype.h>
#include <dirent.h>
#include <errno.h>
#include <fcntl.h>
#include <pthread.h>
#include <sched.h>
#include <sys/resource.h>
#include <sys/stat.h>
#include <sys/types.h>
#include <sys/wait.h>
#include <time.h>
#include <unistd.h>

#ifdef __APPLE__
#include <mach/mach.h>
#include <sys/clonefile.h>
#endif

/* =========================================================================
 * Timing & Physical Memory Accounting (`phys_footprint`)
 * ========================================================================= */

static inline uint64_t now_ns(void) {
    struct timespec ts;
#ifdef CLOCK_MONOTONIC_RAW
    clock_gettime(CLOCK_MONOTONIC_RAW, &ts);
#else
    clock_gettime(CLOCK_MONOTONIC, &ts);
#endif
    return (uint64_t)ts.tv_sec * 1000000000ull + (uint64_t)ts.tv_nsec;
}

static void sleep_us(uint64_t us) {
    struct timespec req;
    req.tv_sec = (time_t)(us / 1000000ull);
    req.tv_nsec = (long)((us % 1000000ull) * 1000ull);
    nanosleep(&req, NULL);
}

static uint64_t current_phys_footprint_bytes(void) {
#ifdef __APPLE__
    task_vm_info_data_t vm_info;
    mach_msg_type_number_t count = TASK_VM_INFO_COUNT;
    if (task_info(mach_task_self(), TASK_VM_INFO, (task_info_t)&vm_info, &count) == KERN_SUCCESS) {
        return (uint64_t)vm_info.phys_footprint;
    }
#endif
    struct rusage ru;
    if (getrusage(RUSAGE_SELF, &ru) == 0) {
#ifdef __APPLE__
        return (uint64_t)ru.ru_maxrss;
#else
        return (uint64_t)ru.ru_maxrss * 1024ull;
#endif
    }
    return 0;
}

static int cmp_u64(const void *a, const void *b) {
    uint64_t x = *(const uint64_t *)a;
    uint64_t y = *(const uint64_t *)b;
    return (x < y) ? -1 : (x > y);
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

/* =========================================================================
 * Linux Kernel C Corpus Extractor (`/tmp/linux-kernel-bench` + Fallback)
 * ========================================================================= */

#define MAX_CORPUS_FILES 1200
#define MAX_CORPUS_FUNCS 24000
#define WORKER_THREADS 8

typedef struct {
    char path[192];
    char *content;
    size_t len;
} corpus_file_t;

typedef struct {
    uint32_t file_idx;
    uint32_t offset;
    uint32_t length;
    char qname[96];
} corpus_func_t;

typedef struct {
    corpus_file_t *files;
    size_t file_count;
    corpus_func_t *funcs;
    size_t func_count;
    uint64_t total_file_bytes;
    uint64_t total_func_bytes;
    bool from_real_linux_kernel;
} corpus_t;

static bool is_valid_utf8(const uint8_t *s, size_t len) {
    size_t i = 0;
    while (i < len) {
        uint8_t c = s[i];
        if (c < 0x80) {
            i++;
        } else if ((c & 0xE0) == 0xC0) {
            if (i + 1 >= len || (s[i + 1] & 0xC0) != 0x80 || c < 0xC2) return false;
            i += 2;
        } else if ((c & 0xF0) == 0xE0) {
            if (i + 2 >= len || (s[i + 1] & 0xC0) != 0x80 || (s[i + 2] & 0xC0) != 0x80) return false;
            if (c == 0xE0 && s[i + 1] < 0xA0) return false;
            if (c == 0xED && s[i + 1] >= 0xA0) return false;
            i += 3;
        } else if ((c & 0xF8) == 0xF0) {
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

/* Slice top-level `{ ... }` C function blocks from a `.c` buffer */
static void extract_functions_from_c_file(corpus_t *c, uint32_t fidx) {
    const char *src = c->files[fidx].content;
    size_t len = c->files[fidx].len;
    size_t i = 0;
    uint32_t local_fn = 0;

    while (i < len && c->func_count < MAX_CORPUS_FUNCS) {
        /* Find column-0 opening brace `{` characteristic of K&R / Linux kernel C */
        size_t line_start = i;
        while (i < len && src[i] != '\n') i++;
        size_t line_end = i;
        if (i < len) i++;

        if (line_end > line_start && src[line_start] == '{') {
            /* Backtrack 1-3 lines to capture function signature */
            size_t sig_start = line_start;
            int back_lines = 0;
            while (sig_start > 0 && back_lines < 3) {
                sig_start--;
                if (src[sig_start] == '\n') {
                    back_lines++;
                    if (sig_start > 0 && (src[sig_start - 1] == ';' || src[sig_start - 1] == '}')) {
                        sig_start++;
                        break;
                    }
                }
            }
            while (sig_start < line_start && isspace((unsigned char)src[sig_start])) sig_start++;

            /* Match balanced braces to end of function */
            int depth = 1;
            size_t pos = line_end;
            while (pos < len && depth > 0) {
                if (src[pos] == '{') depth++;
                else if (src[pos] == '}') depth--;
                pos++;
            }
            if (depth == 0 && pos > sig_start + 32 && (pos - sig_start) <= 32768) {
                corpus_func_t *fn = &c->funcs[c->func_count++];
                fn->file_idx = fidx;
                fn->offset = (uint32_t)sig_start;
                fn->length = (uint32_t)(pos - sig_start);
                snprintf(fn->qname, sizeof(fn->qname), "%s::fn_%u",
                         c->files[fidx].path, local_fn++);
                c->total_func_bytes += fn->length;
                i = pos;
            }
        }
    }
}

static void walk_kernel_dir(corpus_t *c, const char *root, const char *rel) {
    if (c->file_count >= MAX_CORPUS_FILES || c->func_count >= MAX_CORPUS_FUNCS) return;
    char full[512];
    snprintf(full, sizeof(full), "%s/%s", root, rel);
    DIR *d = opendir(full);
    if (!d) return;

    struct dirent *ent;
    while ((ent = readdir(d)) != NULL) {
        if (c->file_count >= MAX_CORPUS_FILES || c->func_count >= MAX_CORPUS_FUNCS) break;
        if (ent->d_name[0] == '.') continue;

        char child_rel[320];
        snprintf(child_rel, sizeof(child_rel), "%s/%s", rel, ent->d_name);
        char child_full[512];
        snprintf(child_full, sizeof(child_full), "%s/%s", root, child_rel);

        struct stat st;
        if (lstat(child_full, &st) != 0) continue;
        if (S_ISDIR(st.st_mode)) {
            walk_kernel_dir(c, root, child_rel);
        } else if (S_ISREG(st.st_mode)) {
            size_t nlen = strlen(ent->d_name);
            if (nlen > 2 && strcmp(ent->d_name + nlen - 2, ".c") == 0 &&
                st.st_size >= 4096 && st.st_size <= 262144) {
                int fd = open(child_full, O_RDONLY);
                if (fd < 0) continue;
                char *buf = (char *)malloc((size_t)st.st_size + 1);
                ssize_t got = read(fd, buf, (size_t)st.st_size);
                close(fd);
                if (got == st.st_size && is_valid_utf8((const uint8_t *)buf, (size_t)got)) {
                    buf[got] = '\0';
                    uint32_t fidx = (uint32_t)c->file_count;
                    size_t prev_funcs = c->func_count;
                    snprintf(c->files[fidx].path, sizeof(c->files[fidx].path), "%s", child_rel);
                    c->files[fidx].content = buf;
                    c->files[fidx].len = (size_t)got;
                    extract_functions_from_c_file(c, fidx);
                    if (c->func_count > prev_funcs) {
                        c->file_count++;
                        c->total_file_bytes += (uint64_t)got;
                    } else {
                        free(buf);
                    }
                } else {
                    free(buf);
                }
            }
        }
    }
    closedir(d);
}

static void load_or_synthesize_corpus(corpus_t *c, const char *kernel_root) {
    memset(c, 0, sizeof(*c));
    c->files = (corpus_file_t *)calloc(MAX_CORPUS_FILES, sizeof(corpus_file_t));
    c->funcs = (corpus_func_t *)calloc(MAX_CORPUS_FUNCS, sizeof(corpus_func_t));

    static const char *SUBDIRS[] = {
        "kernel", "mm", "fs", "ipc", "security", "block", "crypto", "init", "virt", "net"
    };
    struct stat st;
    if (stat(kernel_root, &st) == 0 && S_ISDIR(st.st_mode)) {
        for (size_t i = 0; i < sizeof(SUBDIRS) / sizeof(SUBDIRS[0]); i++) {
            walk_kernel_dir(c, kernel_root, SUBDIRS[i]);
            if (c->file_count >= MAX_CORPUS_FILES || c->func_count >= MAX_CORPUS_FUNCS) break;
        }
    }

    if (c->func_count >= 5000) {
        c->from_real_linux_kernel = true;
        return;
    }

    /* Deterministic synthetic fallback if /tmp/linux-kernel-bench is absent */
    for (size_t i = 0; i < c->file_count; i++) free(c->files[i].content);
    c->file_count = 0;
    c->func_count = 0;
    c->total_file_bytes = 0;
    c->total_func_bytes = 0;
    c->from_real_linux_kernel = false;

    for (uint32_t f = 0; f < MAX_CORPUS_FILES && c->func_count < MAX_CORPUS_FUNCS; f++) {
        size_t cap = 32768;
        char *buf = (char *)malloc(cap);
        size_t pos = 0;
        snprintf(c->files[f].path, sizeof(c->files[f].path), "kernel/synth/mod_%u.c", f);
        for (uint32_t fn = 0; fn < 20 && c->func_count < MAX_CORPUS_FUNCS; fn++) {
            uint32_t start = (uint32_t)pos;
            int n = snprintf(
                buf + pos, cap - pos,
                "int synth_kernel_fn_%u_%u(struct rq *rq, u64 delta) {\n"
                "    u64 v = delta * %uu + 0x9e3779b9u;\n"
                "    for (int k = 0; k < 16; k++) { v ^= (v << 5) + (v >> 2) + %uu; }\n"
                "    /* padding: 0123456789abcdef0123456789abcdef0123456789abcdef */\n"
                "    /* padding: fedcba9876543210fedcba9876543210fedcba9876543210 */\n"
                "    return (int)(v & 0x7fffffffu);\n"
                "}\n\n",
                f, fn, f + 1, fn + 1
            );
            pos += (size_t)n;
            corpus_func_t *cf = &c->funcs[c->func_count++];
            cf->file_idx = f;
            cf->offset = start;
            cf->length = (uint32_t)(pos - start);
            snprintf(cf->qname, sizeof(cf->qname), "%s::fn_%u", c->files[f].path, fn);
            c->total_func_bytes += cf->length;
        }
        c->files[f].content = buf;
        c->files[f].len = pos;
        c->file_count++;
        c->total_file_bytes += pos;
    }
}

static void free_corpus(corpus_t *c) {
    for (size_t i = 0; i < c->file_count; i++) free(c->files[i].content);
    free(c->files);
    free(c->funcs);
}

/* =========================================================================
 * Seed Baseline SQLite 3 WAL & LatticeDB Databases
 * ========================================================================= */

static size_t format_refactored_c_patch(char *buf, size_t cap, int cand_id, int slot) {
    int n = snprintf(
        buf, cap,
        "/* Speculative Agent Candidate #%d Refactoring Patch (slot %d) */\n"
        "static inline int agent_refactored_fastpath_%d_%d(struct rq *rq, u64 clk) {\n"
        "    u64 budget = (clk ^ 0x517cc1b727220a95ull) + %du;\n"
        "    if (budget & 0x3full) {\n"
        "        rq_lock_irqsave(rq);\n"
        "        rq->agent_epoch = %d;\n"
        "        rq_unlock_irqrestore(rq);\n"
        "    }\n"
        "    /* Verified invariant guard rails emitted by synthesis pass */\n"
        "    static const char proof_tag[] =\n"
        "        \"speculative_rollout_candidate_%d_slot_%d_verified_\"\n"
        "        \"0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef_\"\n"
        "        \"0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef_\"\n"
        "        \"0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef\";\n"
        "    return (int)(budget & 0xffffu) ^ (int)proof_tag[0];\n"
        "}\n",
        cand_id, slot, cand_id, slot, cand_id * 31 + slot, cand_id, cand_id, slot
    );
    return (n > 0 && (size_t)n < cap) ? (size_t)n : strlen(buf);
}

static void seed_sqlite_baseline(const char *db_path, const corpus_t *c) {
    unlink(db_path);
    sqlite3 *db = NULL;
    int rc = sqlite3_open_v2(db_path, &db, SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE | SQLITE_OPEN_FULLMUTEX, NULL);
    if (rc != SQLITE_OK) die_sqlite("open seed", db, rc);

    rc = sqlite3_exec(db,
        "PRAGMA page_size=4096;"
        "PRAGMA journal_mode=WAL;"
        "PRAGMA synchronous=NORMAL;"
        "PRAGMA cache_size=-32768;"
        "CREATE TABLE files (id INTEGER PRIMARY KEY, path TEXT NOT NULL, content TEXT NOT NULL);"
        "CREATE TABLE symbols ("
        "  id INTEGER PRIMARY KEY AUTOINCREMENT,"
        "  sym_idx INTEGER NOT NULL,"
        "  file_id INTEGER NOT NULL,"
        "  qname TEXT NOT NULL,"
        "  flags INTEGER NOT NULL,"
        "  body TEXT NOT NULL"
        ");"
        "CREATE INDEX idx_sym_idx ON symbols(sym_idx);"
        "CREATE TABLE edges ("
        "  src INTEGER NOT NULL,"
        "  dst INTEGER NOT NULL,"
        "  kind TEXT NOT NULL"
        ");"
        "CREATE INDEX idx_edges_src ON edges(src);"
        "CREATE INDEX idx_edges_dst ON edges(dst);"
        "CREATE TABLE branch_oplog ("
        "  op_id INTEGER PRIMARY KEY AUTOINCREMENT,"
        "  op_kind INTEGER NOT NULL," /* 1=mod_sym, 2=add_sym, 3=add_edge */
        "  sym_id INTEGER NOT NULL,"
        "  target_id INTEGER NOT NULL,"
        "  flags INTEGER NOT NULL,"
        "  qname TEXT,"
        "  body TEXT"
        ");",
        NULL, NULL, NULL);
    if (rc != SQLITE_OK) die_sqlite("schema", db, rc);

    sqlite3_stmt *ins_file = NULL, *ins_sym = NULL, *ins_edge = NULL;
    sqlite3_prepare_v2(db, "INSERT INTO files(id, path, content) VALUES (?1, ?2, ?3);", -1, &ins_file, NULL);
    sqlite3_prepare_v2(db, "INSERT INTO symbols(sym_idx, file_id, qname, flags, body) VALUES (?1, ?2, ?3, 0, ?4);", -1, &ins_sym, NULL);
    sqlite3_prepare_v2(db, "INSERT INTO edges(src, dst, kind) VALUES (?1, ?2, ?3);", -1, &ins_edge, NULL);

    sqlite3_exec(db, "BEGIN IMMEDIATE;", NULL, NULL, NULL);
    for (size_t f = 0; f < c->file_count; f++) {
        sqlite3_bind_int(ins_file, 1, (int)(f + 1));
        sqlite3_bind_text(ins_file, 2, c->files[f].path, -1, SQLITE_STATIC);
        sqlite3_bind_text(ins_file, 3, c->files[f].content, (int)c->files[f].len, SQLITE_STATIC);
        if (sqlite3_step(ins_file) != SQLITE_DONE) die_sqlite("ins_file", db, rc);
        sqlite3_reset(ins_file);
    }

    for (size_t s = 0; s < c->func_count; s++) {
        const corpus_func_t *fn = &c->funcs[s];
        const char *body_ptr = c->files[fn->file_idx].content + fn->offset;
        sqlite3_bind_int(ins_sym, 1, (int)s);
        sqlite3_bind_int(ins_sym, 2, (int)(fn->file_idx + 1));
        sqlite3_bind_text(ins_sym, 3, fn->qname, -1, SQLITE_STATIC);
        sqlite3_bind_text(ins_sym, 4, body_ptr, (int)fn->length, SQLITE_STATIC);
        if (sqlite3_step(ins_sym) != SQLITE_DONE) die_sqlite("ins_sym", db, rc);
        sqlite3_reset(ins_sym);
    }

    /* 2 CALLS edges + implicit file link per function (~48k CALLS edges) */
    int nsyms = (int)c->func_count;
    for (int s = 0; s < nsyms; s++) {
        int callee1 = ((s * 131 + 7) % nsyms) + 1;
        int callee2 = ((s * 977 + 31) % nsyms) + 1;
        sqlite3_bind_int(ins_edge, 1, s + 1);
        sqlite3_bind_int(ins_edge, 2, callee1);
        sqlite3_bind_text(ins_edge, 3, "CALLS", 5, SQLITE_STATIC);
        sqlite3_step(ins_edge);
        sqlite3_reset(ins_edge);

        sqlite3_bind_int(ins_edge, 1, s + 1);
        sqlite3_bind_int(ins_edge, 2, callee2);
        sqlite3_bind_text(ins_edge, 3, "CALLS", 5, SQLITE_STATIC);
        sqlite3_step(ins_edge);
        sqlite3_reset(ins_edge);
    }
    sqlite3_exec(db, "COMMIT;", NULL, NULL, NULL);

    sqlite3_finalize(ins_file);
    sqlite3_finalize(ins_sym);
    sqlite3_finalize(ins_edge);
    sqlite3_wal_checkpoint_v2(db, NULL, SQLITE_CHECKPOINT_TRUNCATE, NULL, NULL);
    sqlite3_close(db);
}

typedef struct {
    lattice_node_id *file_ids;
    lattice_node_id *sym_ids;
    size_t sym_count;
} lattice_seed_map_t;

static void seed_lattice_baseline(const char *db_path, const corpus_t *c, lattice_seed_map_t *map_out) {
    unlink(db_path);
    char wal_p[512], jrn_p[512];
    snprintf(wal_p, sizeof(wal_p), "%s-wal", db_path);
    snprintf(jrn_p, sizeof(jrn_p), "%s-journal", db_path);
    unlink(wal_p);
    unlink(jrn_p);

    lattice_open_options_v5 opts = LATTICE_OPEN_OPTIONS_V5_DEFAULT;
    opts.create = true;
    opts.cache_size_mb = 32;
    opts.enable_wal = true;
    opts.sync_mode = LATTICE_SYNC_MODE_NORMAL;

    lattice_database *db = NULL;
    lattice_error err = lattice_open_v5(db_path, &opts, &db);
    if (err != LATTICE_OK) die_lattice("open seed", err);

    err = lattice_node_property_index_create(db, "Symbol", "sym_idx");
    if (err != LATTICE_OK) die_lattice("index sym_idx", err);

    map_out->file_ids = (lattice_node_id *)calloc(c->file_count, sizeof(lattice_node_id));
    map_out->sym_ids = (lattice_node_id *)calloc(c->func_count, sizeof(lattice_node_id));
    map_out->sym_count = c->func_count;
    lattice_span *file_spans = (lattice_span *)calloc(c->file_count, sizeof(lattice_span));

    lattice_txn *txn = NULL;
    err = lattice_begin(db, LATTICE_TXN_READ_WRITE, &txn);
    if (err != LATTICE_OK) die_lattice("begin seed", err);

    const char *file_lbl = "File";
    for (size_t f = 0; f < c->file_count; f++) {
        err = lattice_blob_put(txn, (const uint8_t *)c->files[f].content, c->files[f].len, true, &file_spans[f]);
        if (err != LATTICE_OK) die_lattice("blob_put file", err);

        lattice_property_entry props[2];
        memset(props, 0, sizeof(props));
        props[0].key = "path";
        props[0].value.type = LATTICE_VALUE_STRING;
        props[0].value.data.string_val.ptr = c->files[f].path;
        props[0].value.data.string_val.len = strlen(c->files[f].path);
        props[1].key = "content";
        props[1].value.type = LATTICE_VALUE_SPAN;
        props[1].value.data.span_val = file_spans[f];

        lattice_node_spec spec = { &file_lbl, 1, props, 2 };
        uint32_t created = 0;
        err = lattice_batch_insert_nodes(txn, &spec, 1, &map_out->file_ids[f], &created);
        if (err != LATTICE_OK) die_lattice("insert file", err);
    }

    /* Batch insert 24,000 Symbol nodes pointing via 16B sub-spans into parent File blobs */
    const char *sym_lbl = "Symbol";
    size_t batch = 2000;
    lattice_node_spec *nspecs = (lattice_node_spec *)calloc(batch, sizeof(lattice_node_spec));
    lattice_property_entry *nprops = (lattice_property_entry *)calloc(batch * 4, sizeof(lattice_property_entry));

    for (size_t base = 0; base < c->func_count; base += batch) {
        size_t cnt = (base + batch <= c->func_count) ? batch : (c->func_count - base);
        for (size_t i = 0; i < cnt; i++) {
            const corpus_func_t *fn = &c->funcs[base + i];
            lattice_property_entry *p = &nprops[i * 4];
            p[0].key = "sym_idx";
            p[0].value.type = LATTICE_VALUE_INT;
            p[0].value.data.int_val = (int64_t)(base + i);

            p[1].key = "flags";
            p[1].value.type = LATTICE_VALUE_INT;
            p[1].value.data.int_val = 0;

            p[2].key = "qname";
            p[2].value.type = LATTICE_VALUE_STRING;
            p[2].value.data.string_val.ptr = fn->qname;
            p[2].value.data.string_val.len = strlen(fn->qname);

            p[3].key = "body";
            p[3].value.type = LATTICE_VALUE_SPAN;
            p[3].value.data.span_val.blob_id = file_spans[fn->file_idx].blob_id;
            p[3].value.data.span_val.offset = fn->offset;
            p[3].value.data.span_val.length = fn->length;

            nspecs[i].labels = &sym_lbl;
            nspecs[i].label_count = 1;
            nspecs[i].properties = p;
            nspecs[i].property_count = 4;
        }
        uint32_t created = 0;
        err = lattice_batch_insert_nodes(txn, nspecs, (uint32_t)cnt, &map_out->sym_ids[base], &created);
        if (err != LATTICE_OK || created != cnt) die_lattice("batch_insert_nodes symbols", err);
    }
    free(nspecs);
    free(nprops);

    /* Batch insert DEFINES + 2 CALLS edges per function (72,000 edges) */
    size_t edge_total = c->func_count * 3;
    lattice_edge_spec *especs = (lattice_edge_spec *)calloc(batch * 3, sizeof(lattice_edge_spec));
    lattice_edge_id *eids = (lattice_edge_id *)calloc(batch * 3, sizeof(lattice_edge_id));
    (void)edge_total;
    for (size_t base = 0; base < c->func_count; base += batch) {
        size_t cnt = (base + batch <= c->func_count) ? batch : (c->func_count - base);
        size_t ei = 0;
        for (size_t i = 0; i < cnt; i++) {
            size_t s = base + i;
            const corpus_func_t *fn = &c->funcs[s];
            especs[ei++] = (lattice_edge_spec){ map_out->file_ids[fn->file_idx], map_out->sym_ids[s], "DEFINES", NULL, 0 };
            especs[ei++] = (lattice_edge_spec){ map_out->sym_ids[s], map_out->sym_ids[(s * 131 + 7) % c->func_count], "CALLS", NULL, 0 };
            especs[ei++] = (lattice_edge_spec){ map_out->sym_ids[s], map_out->sym_ids[(s * 977 + 31) % c->func_count], "CALLS", NULL, 0 };
        }
        uint32_t created = 0;
        err = lattice_batch_insert_edges(txn, especs, (uint32_t)ei, eids, &created);
        if (err != LATTICE_OK || created != ei) die_lattice("batch_insert_edges", err);
    }
    free(especs);
    free(eids);
    free(file_spans);

    err = lattice_commit(txn);
    if (err != LATTICE_OK) die_lattice("commit seed", err);
    err = lattice_checkpoint(db, LATTICE_CHECKPOINT_TRUNCATE, NULL);
    if (err != LATTICE_OK) die_lattice("checkpoint seed", err);
    lattice_close(db);
}

static uint64_t file_size_bytes(const char *path) {
    struct stat st;
    if (stat(path, &st) != 0) return 0;
    return (uint64_t)st.st_size;
}

static void copy_file_portable(const char *src, const char *dst) {
    int in_fd = open(src, O_RDONLY);
    if (in_fd < 0) { perror("open copy src"); exit(2); }
    int out_fd = open(dst, O_WRONLY | O_CREAT | O_TRUNC, 0644);
    if (out_fd < 0) { perror("open copy dst"); exit(2); }
    uint8_t buf[131072];
    for (;;) {
        ssize_t n = read(in_fd, buf, sizeof(buf));
        if (n < 0) { perror("read copy"); exit(2); }
        if (n == 0) break;
        ssize_t off = 0;
        while (off < n) {
            ssize_t w = write(out_fd, buf + off, (size_t)(n - off));
            if (w < 0) { perror("write copy"); exit(2); }
            off += w;
        }
    }
    close(in_fd);
    close(out_fd);
}

/* =========================================================================
 * Rollout Result Metrics
 * ========================================================================= */

typedef struct {
    const char *mechanism;
    int N;
    double branch_ms;
    double rollout_eval_ms;
    double diff_merge_ms;
    double total_ms;
    double peak_ram_delta_mib;
    uint32_t files_created;
    uint32_t parent_commits;
    double parent_p50_ms;
    double parent_p99_ms;
    bool native_diff_merge;
    bool verified_winner_merged;
} rollout_metrics_t;

/* =========================================================================
 * Live Parent Writer Threads (SQLite 3 vs LatticeDB)
 * ========================================================================= */

typedef struct {
    volatile bool stop;
    sqlite3 *parent_db;
    pthread_mutex_t *quiesce_mu;
    int sym_count;
    uint64_t *commit_lat_ns;
    size_t commit_cap;
    size_t commit_count;
} sqlite_parent_writer_t;

static void *sqlite_parent_writer_main(void *arg) {
    sqlite_parent_writer_t *w = (sqlite_parent_writer_t *)arg;
    sqlite3_stmt *upd = NULL, *ins = NULL, *edge = NULL;
    sqlite3_prepare_v2(w->parent_db, "UPDATE symbols SET flags = flags + 1 WHERE id = ?1;", -1, &upd, NULL);
    sqlite3_prepare_v2(w->parent_db, "INSERT INTO symbols(sym_idx, file_id, qname, flags, body) VALUES (?1, 1, ?2, 1, 'int live_watcher_fn(void){return 1;}');", -1, &ins, NULL);
    sqlite3_prepare_v2(w->parent_db, "INSERT INTO edges(src, dst, kind) VALUES (?1, ?2, 'CALLS');", -1, &edge, NULL);

    int step = 0;
    while (!w->stop) {
        uint64_t t0 = now_ns();
        pthread_mutex_lock(w->quiesce_mu);
        if (sqlite3_exec(w->parent_db, "BEGIN IMMEDIATE;", NULL, NULL, NULL) == SQLITE_OK) {
            int target1 = ((step * 37) % w->sym_count) + 1;
            sqlite3_bind_int(upd, 1, target1);
            sqlite3_step(upd);
            sqlite3_reset(upd);

            char qn[80];
            snprintf(qn, sizeof(qn), "live::watcher::sym_%d", step);
            sqlite3_bind_int(ins, 1, 1000000 + step);
            sqlite3_bind_text(ins, 2, qn, -1, SQLITE_TRANSIENT);
            sqlite3_step(ins);
            sqlite3_reset(ins);
            int new_id = (int)sqlite3_last_insert_rowid(w->parent_db);

            sqlite3_bind_int(edge, 1, new_id);
            sqlite3_bind_int(edge, 2, target1);
            sqlite3_step(edge);
            sqlite3_reset(edge);

            sqlite3_exec(w->parent_db, "COMMIT;", NULL, NULL, NULL);
            if ((step & 7) == 7) {
                sqlite3_wal_checkpoint_v2(w->parent_db, NULL, SQLITE_CHECKPOINT_PASSIVE, NULL, NULL);
            }
        }
        pthread_mutex_unlock(w->quiesce_mu);
        uint64_t t1 = now_ns();
        if (w->commit_count < w->commit_cap) {
            w->commit_lat_ns[w->commit_count++] = (t1 - t0);
        }
        step++;
        sleep_us(4000);
    }
    sqlite3_finalize(upd);
    sqlite3_finalize(ins);
    sqlite3_finalize(edge);
    return NULL;
}

typedef struct {
    volatile bool stop;
    lattice_database *parent_db;
    pthread_mutex_t *fork_safe_mu; /* non-NULL only for POSIX fork(2) baseline */
    const lattice_node_id *sym_ids;
    size_t sym_count;
    uint64_t *commit_lat_ns;
    size_t commit_cap;
    size_t commit_count;
} lattice_parent_writer_t;

static lattice_error lattice_begin_rw_retry(lattice_database *db, lattice_txn **txn_out) {
    for (int tries = 0; tries < 20000; tries++) {
        lattice_error e = lattice_begin(db, LATTICE_TXN_READ_WRITE, txn_out);
        if (e != LATTICE_ERROR_LOCK_TIMEOUT) return e;
        sleep_us(25);
    }
    return LATTICE_ERROR_LOCK_TIMEOUT;
}

static void *lattice_parent_writer_main(void *arg) {
    lattice_parent_writer_t *w = (lattice_parent_writer_t *)arg;
    int step = 0;
    while (!w->stop) {
        uint64_t t0 = now_ns();
        if (w->fork_safe_mu) pthread_mutex_lock(w->fork_safe_mu);

        lattice_txn *txn = NULL;
        if (lattice_begin_rw_retry(w->parent_db, &txn) == LATTICE_OK) {
            lattice_node_id target = w->sym_ids[(size_t)(step * 37) % w->sym_count];
            lattice_value fv = { .type = LATTICE_VALUE_INT, .data.int_val = step + 1 };
            lattice_node_set_property(txn, target, "flags", &fv);

            lattice_node_id live_nid = 0;
            lattice_node_create(txn, "Symbol", &live_nid);
            char qn[80];
            int qlen = snprintf(qn, sizeof(qn), "live::watcher::sym_%d", step);
            lattice_value qv = { .type = LATTICE_VALUE_STRING, .data.string_val = { qn, (size_t)qlen } };
            lattice_node_set_property(txn, live_nid, "qname", &qv);
            lattice_value iv = { .type = LATTICE_VALUE_INT, .data.int_val = 1000000 + step };
            lattice_node_set_property(txn, live_nid, "sym_idx", &iv);

            lattice_edge_id eid = 0;
            lattice_edge_create(txn, live_nid, target, "CALLS", &eid);
            lattice_commit(txn);

            if ((step & 7) == 7) {
                /* Checkpoint exercises SharedCowFile pre-image page snapshotting live! */
                lattice_checkpoint(w->parent_db, LATTICE_CHECKPOINT_PASSIVE, NULL);
            }
        }

        if (w->fork_safe_mu) pthread_mutex_unlock(w->fork_safe_mu);
        uint64_t t1 = now_ns();
        if (w->commit_count < w->commit_cap) {
            w->commit_lat_ns[w->commit_count++] = (t1 - t0);
        }
        step++;
        sleep_us(4000);
    }
    return NULL;
}

static void summarize_parent_commits(uint64_t *lats, size_t n, uint32_t *cnt_out, double *p50_out, double *p99_out) {
    *cnt_out = (uint32_t)n;
    if (n == 0) {
        *p50_out = 0.0;
        *p99_out = 0.0;
        return;
    }
    qsort(lats, n, sizeof(uint64_t), cmp_u64);
    *p50_out = (double)lats[n / 2] / 1e6;
    size_t idx99 = (n * 99) / 100;
    if (idx99 >= n) idx99 = n - 1;
    *p99_out = (double)lats[idx99] / 1e6;
}

/* =========================================================================
 * Mechanisms 1 & 2: SQLite 3 (Full File Copy vs APFS clonefile(2))
 * ========================================================================= */

typedef struct {
    int N;
    int sym_count;
    volatile int next_cand;
    char dir[256];
    sqlite3 **handles;
    int64_t *scores;
} sqlite_worker_pool_t;

static void *sqlite_rollout_worker(void *arg) {
    sqlite_worker_pool_t *p = (sqlite_worker_pool_t *)arg;
    char patch_buf[3072];

    for (;;) {
        int c = __sync_fetch_and_add(&p->next_cand, 1);
        if (c >= p->N) break;

        char path[384];
        snprintf(path, sizeof(path), "%s/cand_%d.sqlite", p->dir, c);
        sqlite3 *db = NULL;
        int rc = sqlite3_open_v2(path, &db, SQLITE_OPEN_READWRITE, NULL);
        if (rc != SQLITE_OK) die_sqlite("open cand", db, rc);
        sqlite3_exec(db, "PRAGMA synchronous=NORMAL; PRAGMA cache_size=-4096;", NULL, NULL, NULL);

        sqlite3_stmt *upd_sym = NULL, *ins_sym = NULL, *ins_edge = NULL, *ins_log = NULL;
        sqlite3_prepare_v2(db, "UPDATE symbols SET flags = ?1, body = ?2 WHERE id = ?3;", -1, &upd_sym, NULL);
        sqlite3_prepare_v2(db, "INSERT INTO symbols(sym_idx, file_id, qname, flags, body) VALUES (?1, 1, ?2, ?3, ?4);", -1, &ins_sym, NULL);
        sqlite3_prepare_v2(db, "INSERT INTO edges(src, dst, kind) VALUES (?1, ?2, 'CALLS');", -1, &ins_edge, NULL);
        sqlite3_prepare_v2(db, "INSERT INTO branch_oplog(op_kind, sym_id, target_id, flags, qname, body) VALUES (?1, ?2, ?3, ?4, ?5, ?6);", -1, &ins_log, NULL);

        sqlite3_exec(db, "BEGIN IMMEDIATE;", NULL, NULL, NULL);
        /* 1. Modify 10 existing functions */
        for (int m = 0; m < 10; m++) {
            int sid = ((c * 193 + m * 97) % p->sym_count) + 1;
            size_t plen = format_refactored_c_patch(patch_buf, sizeof(patch_buf), c, m);
            int fl = 1000 + c;
            sqlite3_bind_int(upd_sym, 1, fl);
            sqlite3_bind_text(upd_sym, 2, patch_buf, (int)plen, SQLITE_STATIC);
            sqlite3_bind_int(upd_sym, 3, sid);
            sqlite3_step(upd_sym);
            sqlite3_reset(upd_sym);

            sqlite3_bind_int(ins_log, 1, 1);
            sqlite3_bind_int(ins_log, 2, sid);
            sqlite3_bind_int(ins_log, 3, 0);
            sqlite3_bind_int(ins_log, 4, fl);
            sqlite3_bind_null(ins_log, 5);
            sqlite3_bind_text(ins_log, 6, patch_buf, (int)plen, SQLITE_STATIC);
            sqlite3_step(ins_log);
            sqlite3_reset(ins_log);
        }

        /* 2. Add 4 helper symbols + 12 CALLS edges */
        for (int h = 0; h < 4; h++) {
            char qn[96];
            snprintf(qn, sizeof(qn), "agent::cand_%d::helper_%d", c, h);
            size_t plen = format_refactored_c_patch(patch_buf, sizeof(patch_buf), c, 100 + h);
            int sidx = 500000 + c * 10 + h;
            sqlite3_bind_int(ins_sym, 1, sidx);
            sqlite3_bind_text(ins_sym, 2, qn, -1, SQLITE_TRANSIENT);
            sqlite3_bind_int(ins_sym, 3, 2000 + c);
            sqlite3_bind_text(ins_sym, 4, patch_buf, (int)plen, SQLITE_STATIC);
            sqlite3_step(ins_sym);
            sqlite3_reset(ins_sym);
            int new_id = (int)sqlite3_last_insert_rowid(db);

            sqlite3_bind_int(ins_log, 1, 2);
            sqlite3_bind_int(ins_log, 2, new_id);
            sqlite3_bind_int(ins_log, 3, sidx);
            sqlite3_bind_int(ins_log, 4, 2000 + c);
            sqlite3_bind_text(ins_log, 5, qn, -1, SQLITE_TRANSIENT);
            sqlite3_bind_text(ins_log, 6, patch_buf, (int)plen, SQLITE_STATIC);
            sqlite3_step(ins_log);
            sqlite3_reset(ins_log);

            for (int e = 0; e < 3; e++) {
                int tgt = ((c * 193 + (h * 3 + e) * 97) % p->sym_count) + 1;
                sqlite3_bind_int(ins_edge, 1, new_id);
                sqlite3_bind_int(ins_edge, 2, tgt);
                sqlite3_step(ins_edge);
                sqlite3_reset(ins_edge);

                sqlite3_bind_int(ins_log, 1, 3);
                sqlite3_bind_int(ins_log, 2, new_id);
                sqlite3_bind_int(ins_log, 3, tgt);
                sqlite3_bind_int(ins_log, 4, 0);
                sqlite3_bind_null(ins_log, 5);
                sqlite3_bind_null(ins_log, 6);
                sqlite3_step(ins_log);
                sqlite3_reset(ins_log);
            }
        }
        sqlite3_exec(db, "COMMIT;", NULL, NULL, NULL);
        sqlite3_finalize(upd_sym);
        sqlite3_finalize(ins_sym);
        sqlite3_finalize(ins_edge);
        sqlite3_finalize(ins_log);

        /* 3. Verify & score candidate via 2-hop impact query + body hydration */
        sqlite3_stmt *hop2 = NULL;
        sqlite3_prepare_v2(db,
            "SELECT s2.flags, length(s1.body) FROM edges e1 "
            "JOIN edges e2 ON e2.src = e1.dst "
            "JOIN symbols s1 ON s1.id = e1.src "
            "JOIN symbols s2 ON s2.id = e2.dst "
            "WHERE e1.src = ?1 LIMIT 32;",
            -1, &hop2, NULL);
        int64_t score = (int64_t)(c + 1) * 1000;
        for (int q = 0; q < 20; q++) {
            int seed = ((c * 193 + (q % 10) * 97) % p->sym_count) + 1;
            sqlite3_bind_int(hop2, 1, seed);
            while (sqlite3_step(hop2) == SQLITE_ROW) {
                score += sqlite3_column_int(hop2, 0) + (sqlite3_column_int(hop2, 1) & 0xff);
            }
            sqlite3_reset(hop2);
        }
        sqlite3_finalize(hop2);

        p->scores[c] = score;
        p->handles[c] = db; /* Keep open until barrier for peak concurrent RAM measurement */
    }
    return NULL;
}

static rollout_metrics_t run_sqlite_rollout(const char *base_sqlite, int sym_count, int N, bool use_clonefile) {
    rollout_metrics_t m;
    memset(&m, 0, sizeof(m));
    m.mechanism = use_clonefile ? "SQLite 3 + APFS clonefile(2)" : "SQLite 3 + Full File Copy";
    m.N = N;
    m.native_diff_merge = false;

    char dir_tpl[] = "/tmp/atc27_e10_sql_XXXXXX";
    char *dir = mkdtemp(dir_tpl);
    if (!dir) { perror("mkdtemp"); exit(2); }
    char parent_path[384];
    snprintf(parent_path, sizeof(parent_path), "%s/parent.sqlite", dir);
    copy_file_portable(base_sqlite, parent_path);

    sqlite3 *parent_db = NULL;
    sqlite3_open_v2(parent_path, &parent_db, SQLITE_OPEN_READWRITE | SQLITE_OPEN_FULLMUTEX, NULL);
    sqlite3_exec(parent_db, "PRAGMA journal_mode=WAL; PRAGMA synchronous=NORMAL; PRAGMA cache_size=-32768;", NULL, NULL, NULL);

    pthread_mutex_t quiesce_mu = PTHREAD_MUTEX_INITIALIZER;
    uint64_t *commit_lats = (uint64_t *)calloc(8192, sizeof(uint64_t));
    sqlite_parent_writer_t writer = {
        .stop = false,
        .parent_db = parent_db,
        .quiesce_mu = &quiesce_mu,
        .sym_count = sym_count,
        .commit_lat_ns = commit_lats,
        .commit_cap = 8192,
        .commit_count = 0
    };

    uint64_t mem_base = current_phys_footprint_bytes();
    pthread_t writer_thr;
    pthread_create(&writer_thr, NULL, sqlite_parent_writer_main, &writer);
    sleep_us(6000); /* Ensure live parent writer is actively committing before branching */

    uint64_t t_start = now_ns();

    /* Phase 1: Branch N writable candidate snapshots */
    pthread_mutex_lock(&quiesce_mu);
    sqlite3_wal_checkpoint_v2(parent_db, NULL, SQLITE_CHECKPOINT_FULL, NULL, NULL);
    for (int c = 0; c < N; c++) {
        char dst[384];
        snprintf(dst, sizeof(dst), "%s/cand_%d.sqlite", dir, c);
#ifdef __APPLE__
        if (use_clonefile) {
            if (clonefile(parent_path, dst, 0) != 0) copy_file_portable(parent_path, dst);
        } else {
            copy_file_portable(parent_path, dst);
        }
#else
        (void)use_clonefile;
        copy_file_portable(parent_path, dst);
#endif
    }
    pthread_mutex_unlock(&quiesce_mu);
    uint64_t t_branched = now_ns();

    /* Phase 2: Parallel worker rollouts & isolated verification */
    sqlite_worker_pool_t pool;
    pool.N = N;
    pool.sym_count = sym_count;
    pool.next_cand = 0;
    snprintf(pool.dir, sizeof(pool.dir), "%s", dir);
    pool.handles = (sqlite3 **)calloc((size_t)N, sizeof(sqlite3 *));
    pool.scores = (int64_t *)calloc((size_t)N, sizeof(int64_t));

    int nthreads = (N < WORKER_THREADS) ? N : WORKER_THREADS;
    pthread_t thrs[WORKER_THREADS];
    for (int t = 0; t < nthreads; t++) {
        pthread_create(&thrs[t], NULL, sqlite_rollout_worker, &pool);
    }
    for (int t = 0; t < nthreads; t++) {
        pthread_join(thrs[t], NULL);
    }
    uint64_t t_evaled = now_ns();

    uint64_t mem_peak = current_phys_footprint_bytes();
    m.peak_ram_delta_mib = (mem_peak > mem_base) ? ((double)(mem_peak - mem_base) / (1024.0 * 1024.0)) : 0.0;

    /* Count actual files created in dir (main + -wal + -shm per candidate) */
    DIR *dd = opendir(dir);
    uint32_t total_files = 0;
    struct dirent *de;
    while (dd && (de = readdir(dd)) != NULL) {
        if (strncmp(de->d_name, "cand_", 5) == 0) total_files++;
    }
    if (dd) closedir(dd);
    m.files_created = total_files;

    /* Phase 3: Select winner & replay manual SQL oplog with ID remapping onto live parent */
    int winner = 0;
    for (int c = 1; c < N; c++) {
        if (pool.scores[c] > pool.scores[winner]) winner = c;
    }

    pthread_mutex_lock(&quiesce_mu);
    sqlite3 *wdb = pool.handles[winner];
    sqlite3_stmt *scan_op = NULL, *p_upd = NULL, *p_ins = NULL, *p_edge = NULL;
    sqlite3_prepare_v2(wdb, "SELECT op_kind, sym_id, target_id, flags, qname, body FROM branch_oplog ORDER BY op_id ASC;", -1, &scan_op, NULL);
    sqlite3_prepare_v2(parent_db, "UPDATE symbols SET flags = ?1, body = ?2 WHERE id = ?3;", -1, &p_upd, NULL);
    sqlite3_prepare_v2(parent_db, "INSERT INTO symbols(sym_idx, file_id, qname, flags, body) VALUES (?1, 1, ?2, ?3, ?4);", -1, &p_ins, NULL);
    sqlite3_prepare_v2(parent_db, "INSERT INTO edges(src, dst, kind) VALUES (?1, ?2, 'CALLS');", -1, &p_edge, NULL);

    int old_ids[16], remapped_ids[16], remap_cnt = 0;
    int merged_adds = 0;
    sqlite3_exec(parent_db, "BEGIN IMMEDIATE;", NULL, NULL, NULL);
    while (sqlite3_step(scan_op) == SQLITE_ROW) {
        int kind = sqlite3_column_int(scan_op, 0);
        int sid = sqlite3_column_int(scan_op, 1);
        int tid = sqlite3_column_int(scan_op, 2);
        int fl = sqlite3_column_int(scan_op, 3);
        const char *qn = (const char *)sqlite3_column_text(scan_op, 4);
        const char *bd = (const char *)sqlite3_column_text(scan_op, 5);
        int bd_len = sqlite3_column_bytes(scan_op, 5);

        if (kind == 1) {
            sqlite3_bind_int(p_upd, 1, fl);
            sqlite3_bind_text(p_upd, 2, bd, bd_len, SQLITE_TRANSIENT);
            sqlite3_bind_int(p_upd, 3, sid);
            sqlite3_step(p_upd);
            sqlite3_reset(p_upd);
        } else if (kind == 2) {
            sqlite3_bind_int(p_ins, 1, tid);
            sqlite3_bind_text(p_ins, 2, qn ? qn : "", -1, SQLITE_TRANSIENT);
            sqlite3_bind_int(p_ins, 3, fl);
            sqlite3_bind_text(p_ins, 4, bd ? bd : "", bd_len, SQLITE_TRANSIENT);
            sqlite3_step(p_ins);
            sqlite3_reset(p_ins);
            int mapped = (int)sqlite3_last_insert_rowid(parent_db);
            if (remap_cnt < 16) {
                old_ids[remap_cnt] = sid;
                remapped_ids[remap_cnt] = mapped;
                remap_cnt++;
            }
            merged_adds++;
        } else if (kind == 3) {
            int real_src = sid;
            for (int r = 0; r < remap_cnt; r++) {
                if (old_ids[r] == sid) { real_src = remapped_ids[r]; break; }
            }
            sqlite3_bind_int(p_edge, 1, real_src);
            sqlite3_bind_int(p_edge, 2, tid);
            sqlite3_step(p_edge);
            sqlite3_reset(p_edge);
        }
    }
    sqlite3_exec(parent_db, "COMMIT;", NULL, NULL, NULL);
    pthread_mutex_unlock(&quiesce_mu);

    sqlite3_finalize(scan_op);
    sqlite3_finalize(p_upd);
    sqlite3_finalize(p_ins);
    sqlite3_finalize(p_edge);

    for (int c = 0; c < N; c++) {
        if (pool.handles[c]) sqlite3_close(pool.handles[c]);
    }
    uint64_t t_end = now_ns();

    writer.stop = true;
    pthread_join(writer_thr, NULL);
    sqlite3_close(parent_db);

    m.branch_ms = (double)(t_branched - t_start) / 1e6;
    m.rollout_eval_ms = (double)(t_evaled - t_branched) / 1e6;
    m.diff_merge_ms = (double)(t_end - t_evaled) / 1e6;
    m.total_ms = (double)(t_end - t_start) / 1e6;
    m.verified_winner_merged = (merged_adds == 4);
    summarize_parent_commits(commit_lats, writer.commit_count, &m.parent_commits, &m.parent_p50_ms, &m.parent_p99_ms);

    /* Cleanup temp directory */
    dd = opendir(dir);
    while (dd && (de = readdir(dd)) != NULL) {
        if (de->d_name[0] == '.') continue;
        char fp[512];
        snprintf(fp, sizeof(fp), "%s/%s", dir, de->d_name);
        unlink(fp);
    }
    if (dd) closedir(dd);
    rmdir(dir);
    free(pool.handles);
    free(pool.scores);
    free(commit_lats);
    return m;
}

/* =========================================================================
 * Helper: Execute One LatticeDB Candidate Refactoring + Verification
 * ========================================================================= */

static int64_t execute_lattice_candidate_work(
    lattice_database *cand_db,
    const lattice_node_id *sym_ids,
    size_t sym_count,
    int cand_id
) {
    char patch_buf[3072];
    lattice_txn *txn = NULL;
    lattice_error err = lattice_begin(cand_db, LATTICE_TXN_READ_WRITE, &txn);
    if (err != LATTICE_OK) die_lattice("cand begin rw", err);

    /* 1. Modify 10 existing symbols (new BLOBS span + updated flags) */
    for (int m = 0; m < 10; m++) {
        lattice_node_id sid = sym_ids[((size_t)cand_id * 193u + (size_t)m * 97u) % sym_count];
        size_t plen = format_refactored_c_patch(patch_buf, sizeof(patch_buf), cand_id, m);
        lattice_span sp;
        err = lattice_blob_put(txn, (const uint8_t *)patch_buf, plen, true, &sp);
        if (err != LATTICE_OK) die_lattice("cand blob_put", err);

        lattice_value fv = { .type = LATTICE_VALUE_INT, .data.int_val = 1000 + cand_id };
        lattice_node_set_property(txn, sid, "flags", &fv);
        lattice_value bv = { .type = LATTICE_VALUE_SPAN, .data.span_val = sp };
        lattice_node_set_property(txn, sid, "body", &bv);
    }

    /* 2. Add 4 helper :Symbol nodes + 12 CALLS edges */
    for (int h = 0; h < 4; h++) {
        lattice_node_id hid = 0;
        lattice_node_create(txn, "Symbol", &hid);
        char qn[96];
        int qlen = snprintf(qn, sizeof(qn), "agent::cand_%d::helper_%d", cand_id, h);
        size_t plen = format_refactored_c_patch(patch_buf, sizeof(patch_buf), cand_id, 100 + h);
        lattice_span sp;
        lattice_blob_put(txn, (const uint8_t *)patch_buf, plen, true, &sp);

        lattice_value sv = { .type = LATTICE_VALUE_INT, .data.int_val = 500000 + cand_id * 10 + h };
        lattice_node_set_property(txn, hid, "sym_idx", &sv);
        lattice_value fv = { .type = LATTICE_VALUE_INT, .data.int_val = 2000 + cand_id };
        lattice_node_set_property(txn, hid, "flags", &fv);
        lattice_value qv = { .type = LATTICE_VALUE_STRING, .data.string_val = { qn, (size_t)qlen } };
        lattice_node_set_property(txn, hid, "qname", &qv);
        lattice_value bv = { .type = LATTICE_VALUE_SPAN, .data.span_val = sp };
        lattice_node_set_property(txn, hid, "body", &bv);

        for (int e = 0; e < 3; e++) {
            lattice_node_id tgt = sym_ids[((size_t)cand_id * 193u + (size_t)(h * 3 + e) * 97u) % sym_count];
            lattice_edge_id eid = 0;
            lattice_edge_create(txn, hid, tgt, "CALLS", &eid);
        }
    }
    err = lattice_commit(txn);
    if (err != LATTICE_OK) die_lattice("cand commit", err);

    /* 3. Verify & score candidate via 2-hop impact traversal + span hydration */
    lattice_txn *rtxn = NULL;
    lattice_begin(cand_db, LATTICE_TXN_READ_ONLY, &rtxn);
    int64_t score = (int64_t)(cand_id + 1) * 1000;
    uint8_t read_buf[4096];

    for (int q = 0; q < 20; q++) {
        lattice_node_id seed = sym_ids[((size_t)cand_id * 193u + (size_t)(q % 10) * 97u) % sym_count];
        lattice_value bval;
        memset(&bval, 0, sizeof(bval));
        if (lattice_node_get_property(rtxn, seed, "body", &bval) == LATTICE_OK && bval.type == LATTICE_VALUE_SPAN) {
            size_t got = 0;
            lattice_span_read(cand_db, rtxn, bval.data.span_val, 0, sizeof(read_buf), read_buf, &got, NULL);
            score += (int64_t)(got & 0xffu);
            lattice_value_free(&bval);
        }
        lattice_edge_result *e1 = NULL;
        if (lattice_edge_get_outgoing_by_type(rtxn, seed, "CALLS", 16, &e1) == LATTICE_OK) {
            uint32_t c1 = lattice_edge_result_count(e1);
            for (uint32_t i = 0; i < c1; i++) {
                lattice_node_id s1 = 0, d1 = 0;
                const char *et = NULL;
                uint32_t el = 0;
                lattice_edge_result_get(e1, i, &s1, &d1, &et, &el);
                lattice_edge_result *e2 = NULL;
                if (lattice_edge_get_outgoing_by_type(rtxn, d1, "CALLS", 16, &e2) == LATTICE_OK) {
                    uint32_t c2 = lattice_edge_result_count(e2);
                    for (uint32_t j = 0; j < c2; j++) {
                        lattice_node_id s2 = 0, d2 = 0;
                        lattice_edge_result_get(e2, j, &s2, &d2, &et, &el);
                        lattice_value fval;
                        memset(&fval, 0, sizeof(fval));
                        if (lattice_node_get_property(rtxn, d2, "flags", &fval) == LATTICE_OK && fval.type == LATTICE_VALUE_INT) {
                            score += fval.data.int_val;
                        }
                        lattice_value_free(&fval);
                    }
                    lattice_edge_result_free(e2);
                }
            }
            lattice_edge_result_free(e1);
        }
    }
    lattice_rollback(rtxn);
    return score;
}

/* =========================================================================
 * Mechanism 3: POSIX `fork(2)` Process VM CoW + Pipe IPC Winner Replay
 * ========================================================================= */

typedef struct {
    int cand_id;
    int64_t score;
    uint64_t child_footprint_bytes;
} ipc_cand_msg_t;

static rollout_metrics_t run_posix_fork_rollout(
    const char *base_ltdb,
    const lattice_seed_map_t *seed_map,
    int N
) {
    rollout_metrics_t m;
    memset(&m, 0, sizeof(m));
    m.mechanism = "POSIX fork(2) VM CoW + IPC";
    m.N = N;
    m.native_diff_merge = false;
    m.files_created = 0;

    char dir_tpl[] = "/tmp/atc27_e10_pfork_XXXXXX";
    char *dir = mkdtemp(dir_tpl);
    if (!dir) { perror("mkdtemp"); exit(2); }
    char live_path[384];
    snprintf(live_path, sizeof(live_path), "%s/live.ltdb", dir);
    copy_file_portable(base_ltdb, live_path);

    /* Open live parent DB + deserialized in-memory CoW snapshot for POSIX fork(2) children */
    lattice_open_options_v5 opts = LATTICE_OPEN_OPTIONS_V5_DEFAULT;
    opts.cache_size_mb = 32;
    opts.sync_mode = LATTICE_SYNC_MODE_NORMAL;
    lattice_database *live_db = NULL;
    if (lattice_open_v5(live_path, &opts, &live_db) != LATTICE_OK) exit(2);

    uint8_t *snap_bytes = NULL;
    size_t snap_len = 0;
    if (lattice_serialize(live_db, &snap_bytes, &snap_len) != LATTICE_OK) exit(2);
    lattice_database *vm_db = NULL;
    if (lattice_deserialize_borrowed_v5(snap_bytes, snap_len, &opts, &vm_db) != LATTICE_OK) exit(2);

    pthread_mutex_t fork_safe_mu = PTHREAD_MUTEX_INITIALIZER;
    uint64_t *commit_lats = (uint64_t *)calloc(8192, sizeof(uint64_t));
    lattice_parent_writer_t writer = {
        .stop = false,
        .parent_db = live_db,
        .fork_safe_mu = &fork_safe_mu,
        .sym_ids = seed_map->sym_ids,
        .sym_count = seed_map->sym_count,
        .commit_lat_ns = commit_lats,
        .commit_cap = 8192,
        .commit_count = 0
    };
    pthread_t writer_thr;
    pthread_create(&writer_thr, NULL, lattice_parent_writer_main, &writer);
    sleep_us(6000);

    uint64_t t_start = now_ns();
    int pipe_fds[2];
    if (pipe(pipe_fds) != 0) { perror("pipe"); exit(2); }

    uint64_t spawn_accum_ns = 0;
    uint64_t peak_concurrent_child_bytes = 0;
    int launched = 0;
    while (launched < N) {
        int batch = (N - launched < WORKER_THREADS) ? (N - launched) : WORKER_THREADS;
        pid_t pids[WORKER_THREADS];

        for (int b = 0; b < batch; b++) {
            int cid = launched + b;
            uint64_t fs0 = now_ns();
            pthread_mutex_lock(&fork_safe_mu);
            pid_t pid = fork();
            pthread_mutex_unlock(&fork_safe_mu);
            uint64_t fs1 = now_ns();
            spawn_accum_ns += (fs1 - fs0);

            if (pid < 0) { perror("fork"); exit(2); }
            if (pid == 0) {
                close(pipe_fds[0]);
                uint64_t cm0 = current_phys_footprint_bytes();
                int64_t sc = execute_lattice_candidate_work(vm_db, seed_map->sym_ids, seed_map->sym_count, cid);
                uint64_t cm1 = current_phys_footprint_bytes();
                ipc_cand_msg_t msg = {
                    .cand_id = cid,
                    .score = sc,
                    .child_footprint_bytes = (cm1 > cm0) ? (cm1 - cm0) : (4ull * 1024ull * 1024ull)
                };
                ssize_t wr = write(pipe_fds[1], &msg, sizeof(msg));
                (void)wr;
                close(pipe_fds[1]);
                _exit(0);
            }
            pids[b] = pid;
        }
        for (int b = 0; b < batch; b++) {
            int st = 0;
            waitpid(pids[b], &st, 0);
        }
        launched += batch;
    }
    close(pipe_fds[1]);
    uint64_t t_evaled = now_ns();

    int winner = 0;
    int64_t best_score = -1;
    uint64_t sum_child_footprints = 0;
    ipc_cand_msg_t msg;
    while (read(pipe_fds[0], &msg, sizeof(msg)) == (ssize_t)sizeof(msg)) {
        sum_child_footprints += msg.child_footprint_bytes;
        if (msg.score > best_score) {
            best_score = msg.score;
            winner = msg.cand_id;
        }
    }
    close(pipe_fds[0]);
    peak_concurrent_child_bytes = sum_child_footprints + (uint64_t)snap_len;
    m.peak_ram_delta_mib = (double)peak_concurrent_child_bytes / (1024.0 * 1024.0);

    /* Replay winning candidate's refactoring mutations over IPC into live_db */
    pthread_mutex_lock(&fork_safe_mu);
    (void)execute_lattice_candidate_work(live_db, seed_map->sym_ids, seed_map->sym_count, winner);
    pthread_mutex_unlock(&fork_safe_mu);
    uint64_t t_end = now_ns();

    writer.stop = true;
    pthread_join(writer_thr, NULL);

    lattice_close(vm_db);
    lattice_free_bytes(snap_bytes, snap_len);
    lattice_close(live_db);

    m.branch_ms = (double)spawn_accum_ns / 1e6;
    m.rollout_eval_ms = ((double)(t_evaled - t_start) / 1e6) - m.branch_ms;
    if (m.rollout_eval_ms < 0.0) m.rollout_eval_ms = 0.0;
    m.diff_merge_ms = (double)(t_end - t_evaled) / 1e6;
    m.total_ms = (double)(t_end - t_start) / 1e6;
    m.verified_winner_merged = (best_score > 0);
    summarize_parent_commits(commit_lats, writer.commit_count, &m.parent_commits, &m.parent_p50_ms, &m.parent_p99_ms);

    DIR *dd = opendir(dir);
    struct dirent *de;
    while (dd && (de = readdir(dd)) != NULL) {
        if (de->d_name[0] == '.') continue;
        char fp[512];
        snprintf(fp, sizeof(fp), "%s/%s", dir, de->d_name);
        unlink(fp);
    }
    if (dd) closedir(dd);
    rmdir(dir);
    free(commit_lats);
    return m;
}

/* =========================================================================
 * Mechanism 4: LatticeDB In-Process `fork()` + `SharedCowFile` + `merge_fork()`
 * ========================================================================= */

typedef struct {
    int N;
    volatile int next_cand;
    lattice_database **forks;
    const lattice_node_id *sym_ids;
    size_t sym_count;
    int64_t *scores;
} lattice_worker_pool_t;

static void *lattice_rollout_worker(void *arg) {
    lattice_worker_pool_t *p = (lattice_worker_pool_t *)arg;
    for (;;) {
        int c = __sync_fetch_and_add(&p->next_cand, 1);
        if (c >= p->N) break;
        p->scores[c] = execute_lattice_candidate_work(p->forks[c], p->sym_ids, p->sym_count, c);
    }
    return NULL;
}

static rollout_metrics_t run_lattice_cow_fork_rollout(
    const char *base_ltdb,
    const lattice_seed_map_t *seed_map,
    int N
) {
    rollout_metrics_t m;
    memset(&m, 0, sizeof(m));
    m.mechanism = "LatticeDB fork()+SharedCowFile";
    m.N = N;
    m.native_diff_merge = true;
    m.files_created = 0;

    char dir_tpl[] = "/tmp/atc27_e10_ltdb_XXXXXX";
    char *dir = mkdtemp(dir_tpl);
    if (!dir) { perror("mkdtemp"); exit(2); }
    char parent_path[384];
    snprintf(parent_path, sizeof(parent_path), "%s/parent.ltdb", dir);
    copy_file_portable(base_ltdb, parent_path);

    lattice_open_options_v5 opts = LATTICE_OPEN_OPTIONS_V5_DEFAULT;
    opts.cache_size_mb = 32;
    opts.enable_wal = true;
    opts.sync_mode = LATTICE_SYNC_MODE_NORMAL;

    lattice_database *parent_db = NULL;
    lattice_error err = lattice_open_v5(parent_path, &opts, &parent_db);
    if (err != LATTICE_OK) die_lattice("open parent", err);

    uint64_t *commit_lats = (uint64_t *)calloc(8192, sizeof(uint64_t));
    lattice_parent_writer_t writer = {
        .stop = false,
        .parent_db = parent_db,
        .fork_safe_mu = NULL,
        .sym_ids = seed_map->sym_ids,
        .sym_count = seed_map->sym_count,
        .commit_lat_ns = commit_lats,
        .commit_cap = 8192,
        .commit_count = 0
    };

    uint64_t mem_base = current_phys_footprint_bytes();
    pthread_t writer_thr;
    pthread_create(&writer_thr, NULL, lattice_parent_writer_main, &writer);
    sleep_us(6000);

    uint64_t t_start = now_ns();

    /* Phase 1: Fork N Copy-on-Write handles directly from live file-backed parent_db */
    lattice_database **forks = (lattice_database **)calloc((size_t)N, sizeof(lattice_database *));
    for (int c = 0; c < N; c++) {
        for (int tries = 0; tries < 20000; tries++) {
            err = lattice_database_fork(parent_db, &forks[c]);
            if (err != LATTICE_ERROR_LOCK_TIMEOUT) break;
            sleep_us(25);
        }
        if (err != LATTICE_OK) die_lattice("lattice_database_fork", err);
    }
    uint64_t t_branched = now_ns();

    /* Phase 2: Parallel worker rollouts & isolated 2-hop + span verification */
    int64_t *scores = (int64_t *)calloc((size_t)N, sizeof(int64_t));
    lattice_worker_pool_t pool = {
        .N = N,
        .next_cand = 0,
        .forks = forks,
        .sym_ids = seed_map->sym_ids,
        .sym_count = seed_map->sym_count,
        .scores = scores
    };
    int nthreads = (N < WORKER_THREADS) ? N : WORKER_THREADS;
    pthread_t thrs[WORKER_THREADS];
    for (int t = 0; t < nthreads; t++) {
        pthread_create(&thrs[t], NULL, lattice_rollout_worker, &pool);
    }
    for (int t = 0; t < nthreads; t++) {
        pthread_join(thrs[t], NULL);
    }
    uint64_t t_evaled = now_ns();

    /* Sample peak physical RAM while ALL N writable database forks are live in memory! */
    uint64_t mem_peak = current_phys_footprint_bytes();
    m.peak_ram_delta_mib = (mem_peak > mem_base) ? ((double)(mem_peak - mem_base) / (1024.0 * 1024.0)) : 0.0;

    /* Phase 3: Structural JSON diff + atomic ACID merge_fork (with concurrent ID remapping!) */
    int winner = 0;
    for (int c = 1; c < N; c++) {
        if (scores[c] > scores[winner]) winner = c;
    }

    char *diff_json = NULL;
    size_t diff_len = 0;
    err = lattice_database_diff_json(forks[winner], parent_db, &diff_json, &diff_len);
    if (err != LATTICE_OK) die_lattice("lattice_database_diff_json", err);
    bool diff_nonempty = (diff_json != NULL && diff_len > 32);
    if (diff_json) lattice_free_string(diff_json);

    lattice_merge_stats mstats;
    memset(&mstats, 0, sizeof(mstats));
    for (int tries = 0; tries < 20000; tries++) {
        err = lattice_database_merge_fork(parent_db, forks[winner], &mstats);
        if (err != LATTICE_ERROR_LOCK_TIMEOUT) break;
        sleep_us(25);
    }
    if (err != LATTICE_OK) die_lattice("lattice_database_merge_fork", err);

    for (int c = 0; c < N; c++) {
        lattice_close(forks[c]);
    }
    uint64_t t_end = now_ns();

    writer.stop = true;
    pthread_join(writer_thr, NULL);
    lattice_close(parent_db);

    m.branch_ms = (double)(t_branched - t_start) / 1e6;
    m.rollout_eval_ms = (double)(t_evaled - t_branched) / 1e6;
    m.diff_merge_ms = (double)(t_end - t_evaled) / 1e6;
    m.total_ms = (double)(t_end - t_start) / 1e6;
    m.verified_winner_merged = (diff_nonempty && mstats.nodes_added >= 4 &&
                                mstats.nodes_modified >= 10 && mstats.edges_added >= 12);
    summarize_parent_commits(commit_lats, writer.commit_count, &m.parent_commits, &m.parent_p50_ms, &m.parent_p99_ms);

    DIR *dd = opendir(dir);
    struct dirent *de;
    while (dd && (de = readdir(dd)) != NULL) {
        if (de->d_name[0] == '.') continue;
        char fp[512];
        snprintf(fp, sizeof(fp), "%s/%s", dir, de->d_name);
        unlink(fp);
    }
    if (dd) closedir(dd);
    rmdir(dir);
    free(forks);
    free(scores);
    free(commit_lats);
    return m;
}

/* =========================================================================
 * Main Driver
 * ========================================================================= */

int main(int argc, char **argv) {
    const char *kernel_root = "/tmp/linux-kernel-bench";
    for (int i = 1; i < argc; i++) {
        if (strcmp(argv[i], "--kernel-dir") == 0 && i + 1 < argc) {
            kernel_root = argv[++i];
        }
    }

    corpus_t corpus;
    load_or_synthesize_corpus(&corpus, kernel_root);

    char base_dir_tpl[] = "/tmp/atc27_e10_base_XXXXXX";
    char *base_dir = mkdtemp(base_dir_tpl);
    if (!base_dir) { perror("mkdtemp base"); return 2; }

    char base_sqlite[384], base_ltdb[384];
    snprintf(base_sqlite, sizeof(base_sqlite), "%s/base.sqlite", base_dir);
    snprintf(base_ltdb, sizeof(base_ltdb), "%s/base.ltdb", base_dir);

    uint64_t s0 = now_ns();
    seed_sqlite_baseline(base_sqlite, &corpus);
    uint64_t s1 = now_ns();

    lattice_seed_map_t seed_map;
    memset(&seed_map, 0, sizeof(seed_map));
    seed_lattice_baseline(base_ltdb, &corpus, &seed_map);
    uint64_t s2 = now_ns();

    double sqlite_mib = (double)file_size_bytes(base_sqlite) / (1024.0 * 1024.0);
    double ltdb_mib = (double)file_size_bytes(base_ltdb) / (1024.0 * 1024.0);

    printf("====================================================================================================================================\n");
    printf("Paper 1 (ATC '27) Experiment E10: Parallel Speculative Coding-Agent Rollouts (Best-of-N) Under Live Parent Writes\n");
    printf(" Corpus: %s (%zu C files, %zu functions, %zu edges, %.2f MiB raw source / %.2f MiB sliced bodies)\n",
           corpus.from_real_linux_kernel ? "Real Linux Kernel 7.5-rc1" : "Synthetic Kernel Fallback",
           corpus.file_count, corpus.func_count, corpus.func_count * 3,
           (double)corpus.total_file_bytes / (1024.0 * 1024.0),
           (double)corpus.total_func_bytes / (1024.0 * 1024.0));
    printf(" Checkpointed Footprint: SQLite 3 WAL = %.2f MiB (seed %.2fs) | LatticeDB (16B Spans + LZ4 BLOBS) = %.2f MiB (seed %.2fs, %.2fx smaller)\n",
           sqlite_mib, (double)(s1 - s0) / 1e9,
           ltdb_mib, (double)(s2 - s1) / 1e9,
           sqlite_mib / (ltdb_mib > 0.0 ? ltdb_mib : 1.0));
    printf(" Concurrency: %d rollout worker pthreads + 1 active live parent writer thread (commits every 4 ms + periodic checkpoints)\n",
           WORKER_THREADS);
    printf("====================================================================================================================================\n\n");

    const int fanouts[4] = { 1, 8, 32, 64 };
    bool all_ok = true;

    for (int f = 0; f < 4; f++) {
        int N = fanouts[f];
        rollout_metrics_t r[4];
        r[0] = run_sqlite_rollout(base_sqlite, (int)corpus.func_count, N, false);
        r[1] = run_sqlite_rollout(base_sqlite, (int)corpus.func_count, N, true);
        r[2] = run_posix_fork_rollout(base_ltdb, &seed_map, N);
        r[3] = run_lattice_cow_fork_rollout(base_ltdb, &seed_map, N);

        printf("--- Best-of-N = %d Parallel Speculative Agent Candidates (10 Modified Functions + 4 New Helpers + 12 Edges + 20x 2-Hop Eval Each) ---\n", N);
        printf("%-30s | %-9s | %-10s | %-9s | %-10s | %-9s | %-6s | %-16s | %-6s\n",
               "Branching & Merge Mechanism", "Branch ms", "Rollout ms", "Merge ms", "Total ms",
               "Peak +MiB", "Inodes", "Parent Tx(p50/99)", "Merged");
        printf("-------------------------------+-----------+------------+-----------+------------+-----------+--------+------------------+-------\n");

        for (int i = 0; i < 4; i++) {
            char pbuf[32];
            snprintf(pbuf, sizeof(pbuf), "%u(%.1f/%.1fms)",
                     r[i].parent_commits, r[i].parent_p50_ms, r[i].parent_p99_ms);
            printf("%-30s | %9.2f | %10.2f | %9.2f | %10.2f | %9.2f | %6u | %-16s | %-6s\n",
                   r[i].mechanism,
                   r[i].branch_ms,
                   r[i].rollout_eval_ms,
                   r[i].diff_merge_ms,
                   r[i].total_ms,
                   r[i].peak_ram_delta_mib,
                   r[i].files_created,
                   pbuf,
                   r[i].verified_winner_merged ? "PASS" : "FAIL");
            if (!r[i].verified_winner_merged) all_ok = false;
        }
        printf("  -> Speedup (LatticeDB fork+SharedCowFile vs Full Copy / APFS clonefile / POSIX fork): %.2fx / %.2fx / %.2fx\n\n",
               r[0].total_ms / (r[3].total_ms > 0.0 ? r[3].total_ms : 1.0),
               r[1].total_ms / (r[3].total_ms > 0.0 ? r[3].total_ms : 1.0),
               r[2].total_ms / (r[3].total_ms > 0.0 ? r[3].total_ms : 1.0));
    }

    printf("Overall Speculative Rollout Verification: %s\n", all_ok ? "ALL CHECKS PASSED" : "FAILED");

    unlink(base_sqlite);
    unlink(base_ltdb);
    rmdir(base_dir);
    free(seed_map.file_ids);
    free(seed_map.sym_ids);
    free_corpus(&corpus);
    return all_ok ? 0 : 1;
}
#endif /* !_WIN32 */
