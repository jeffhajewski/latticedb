//! ACM SIGOPS ATC '27 — Comparative Power-Cut & Sector-Tearing Durability Harness
//!
//! Wires LatticeDB's deterministic `FaultVfs` (`src/storage/fault_vfs.zig`) directly
//! underneath SQLite 3's C `sqlite3_vfs` interface (`sqlite3_vfs_register`) with zero
//! SQLite source modifications, faithful to SQLite's `os_unix.c` directory-sync and
//! volatile `-shm` semantics, and evaluates identical multi-transaction graph + text +
//! index workloads across:
//!
//!   1. LatticeDB (`WAL + sync=full`, default)
//!   2. LatticeDB (`LENC` XChaCha20-Poly1305 encrypted vault + `WAL + sync=full`)
//!   3. LatticeDB (`WAL + sync=normal`)
//!   4. SQLite 3 (`DELETE + synchronous=FULL`, SQLite out-of-the-box default)
//!   5. SQLite 3 (`DELETE + synchronous=EXTRA`, dirsync on journal unlink)
//!   6. SQLite 3 (`WAL + synchronous=NORMAL`, standard production WAL config)
//!   7. SQLite 3 (`WAL + synchronous=FULL`)
//!   8. 2-File Split Glue Stack (`SQLite WAL+FULL` + sidecar vector/payload file)
//!
//! Every engine runs on the exact same `FaultVfs` disk model:
//!   - 512-byte non-atomic page writes (torn at any 512B sector boundary)
//!   - arbitrary reordering / dropping of unsynced writes (`.in_order`, `.reordered`, `.sectors`)
//!   - zero-extended file growth reaching disk ahead of data
//!   - unsynced directory entries (`create` / `delete` without `sync_dir`)

const std = @import("std");
const lattice = @import("lattice");
const compat = @import("compat");

const c = @cImport({
    @cInclude("sqlite3.h");
});

const Allocator = std.mem.Allocator;
const vfs_mod = lattice.storage.vfs;
const fault = lattice.storage.fault_vfs;
const FaultVfs = fault.FaultVfs;
const DiskModel = fault.DiskModel;
const Database = lattice.storage.database.Database;

// ============================================================================
// SQLite 3 `sqlite3_vfs` Adapter over `FaultVfs` (faithful to `os_unix.c`)
// ============================================================================

const VFS_NAME = "lattice_fault_vfs";

const SqliteFaultEnv = struct {
    allocator: Allocator,
    fs: *FaultVfs,
    prng: std.Random.DefaultPrng,
    temp_counter: u64 = 0,
    /// Volatile RAM `-shm` regions (wiped on every simulated power cut, matching hardware RAM).
    shm_regions: std.ArrayListUnmanaged([]u8) = .empty,

    fn init(allocator: Allocator, fs: *FaultVfs, seed: u64) SqliteFaultEnv {
        return .{
            .allocator = allocator,
            .fs = fs,
            .prng = std.Random.DefaultPrng.init(seed),
        };
    }

    fn clearShm(self: *SqliteFaultEnv) void {
        for (self.shm_regions.items) |region| {
            self.allocator.free(region);
        }
        self.shm_regions.deinit(self.allocator);
        self.shm_regions = .empty;
    }

    fn deinit(self: *SqliteFaultEnv) void {
        self.clearShm();
    }
};

const FileState = struct {
    env: *SqliteFaultEnv,
    inner: vfs_mod.File,
    name: []u8,
    needs_dir_sync: bool,
    delete_on_close: bool,
};

const SqliteFaultFile = extern struct {
    base: c.sqlite3_file,
    state: ?*FileState,
};

fn normalizePath(raw: []const u8) []const u8 {
    var s = raw;
    while (s.len > 0 and s[0] == '/') s = s[1..];
    return if (s.len == 0) "db.sqlite" else s;
}

fn fileState(pFile: [*c]c.sqlite3_file) *FileState {
    const wrapper: *SqliteFaultFile = @ptrCast(@alignCast(pFile));
    return wrapper.state.?;
}

fn xClose(pFile: [*c]c.sqlite3_file) callconv(.c) c_int {
    const wrapper: *SqliteFaultFile = @ptrCast(@alignCast(pFile));
    const st = wrapper.state orelse return c.SQLITE_OK;
    const allocator = st.env.allocator;
    st.inner.close();
    if (st.delete_on_close) {
        st.env.fs.vfs().delete(st.name) catch {};
    }
    allocator.free(st.name);
    allocator.destroy(st);
    wrapper.state = null;
    return c.SQLITE_OK;
}

fn xRead(pFile: [*c]c.sqlite3_file, zBuf: ?*anyopaque, iAmt: c_int, iOfst: c.sqlite3_int64) callconv(.c) c_int {
    if (iAmt <= 0) return c.SQLITE_OK;
    if (iOfst < 0) return c.SQLITE_IOERR_READ;
    const st = fileState(pFile);
    const dst: [*]u8 = @ptrCast(zBuf.?);
    const len: usize = @intCast(iAmt);
    const slice = dst[0..len];
    const n = st.inner.read(@intCast(iOfst), slice) catch return c.SQLITE_IOERR_READ;
    if (n < len) {
        // SQLite VFS contract: short reads MUST zero-fill trailing bytes.
        @memset(slice[n..], 0);
        return c.SQLITE_IOERR_SHORT_READ;
    }
    return c.SQLITE_OK;
}

fn xWrite(pFile: [*c]c.sqlite3_file, zBuf: ?*const anyopaque, iAmt: c_int, iOfst: c.sqlite3_int64) callconv(.c) c_int {
    if (iAmt <= 0) return c.SQLITE_OK;
    if (iOfst < 0) return c.SQLITE_IOERR_WRITE;
    const st = fileState(pFile);
    const src: [*]const u8 = @ptrCast(zBuf.?);
    const len: usize = @intCast(iAmt);
    st.inner.write(@intCast(iOfst), src[0..len]) catch return c.SQLITE_IOERR_WRITE;
    return c.SQLITE_OK;
}

fn xTruncate(pFile: [*c]c.sqlite3_file, size: c.sqlite3_int64) callconv(.c) c_int {
    if (size < 0) return c.SQLITE_IOERR_TRUNCATE;
    const st = fileState(pFile);
    st.inner.truncate(@intCast(size)) catch return c.SQLITE_IOERR_TRUNCATE;
    return c.SQLITE_OK;
}

fn xSync(pFile: [*c]c.sqlite3_file, flags: c_int) callconv(.c) c_int {
    const st = fileState(pFile);
    st.inner.sync() catch return c.SQLITE_IOERR_FSYNC;
    // Match SQLite `os_unix.c` (`unixSync`): newly created journals/WAL files
    // sync their parent directory on the first non-DATAONLY xSync.
    if (st.needs_dir_sync and (flags & c.SQLITE_SYNC_DATAONLY) == 0) {
        st.env.fs.vfs().syncParentDir(st.name);
        st.needs_dir_sync = false;
    }
    return c.SQLITE_OK;
}

fn xFileSize(pFile: [*c]c.sqlite3_file, pSize: [*c]c.sqlite3_int64) callconv(.c) c_int {
    const st = fileState(pFile);
    const sz = st.inner.size() catch return c.SQLITE_IOERR_FSTAT;
    pSize.* = @intCast(sz);
    return c.SQLITE_OK;
}

fn xLock(_: [*c]c.sqlite3_file, _: c_int) callconv(.c) c_int {
    return c.SQLITE_OK;
}

fn xUnlock(_: [*c]c.sqlite3_file, _: c_int) callconv(.c) c_int {
    return c.SQLITE_OK;
}

fn xCheckReservedLock(_: [*c]c.sqlite3_file, pResOut: [*c]c_int) callconv(.c) c_int {
    pResOut.* = 0;
    return c.SQLITE_OK;
}

fn xFileControl(_: [*c]c.sqlite3_file, op: c_int, pArg: ?*anyopaque) callconv(.c) c_int {
    if (op == c.SQLITE_FCNTL_HAS_MOVED) {
        if (pArg) |ptr| {
            const out: *c_int = @ptrCast(@alignCast(ptr));
            out.* = 0;
            return c.SQLITE_OK;
        }
    }
    return c.SQLITE_NOTFOUND;
}

fn xSectorSize(_: [*c]c.sqlite3_file) callconv(.c) c_int {
    return @intCast(fault.SECTOR_SIZE);
}

fn xDeviceCharacteristics(_: [*c]c.sqlite3_file) callconv(.c) c_int {
    // FaultVfs splits writes into atomic 512-byte sectors (`SECTOR_SIZE = 512`).
    return c.SQLITE_IOCAP_ATOMIC512;
}

fn xShmMap(
    pFile: [*c]c.sqlite3_file,
    iPg: c_int,
    pgsz: c_int,
    bExtend: c_int,
    pp: [*c]?*volatile anyopaque,
) callconv(.c) c_int {
    if (iPg < 0 or pgsz <= 0) return c.SQLITE_IOERR_SHMMAP;
    const st = fileState(pFile);
    const env = st.env;
    const page_idx: usize = @intCast(iPg);
    const region_sz: usize = @intCast(pgsz);

    if (page_idx >= env.shm_regions.items.len) {
        if (bExtend == 0) {
            pp.* = null;
            return c.SQLITE_OK;
        }
        while (env.shm_regions.items.len <= page_idx) {
            const mem = env.allocator.alloc(u8, region_sz) catch return c.SQLITE_IOERR_SHMMAP;
            @memset(mem, 0);
            env.shm_regions.append(env.allocator, mem) catch {
                env.allocator.free(mem);
                return c.SQLITE_IOERR_SHMMAP;
            };
        }
    }
    pp.* = @ptrCast(env.shm_regions.items[page_idx].ptr);
    return c.SQLITE_OK;
}

fn xShmLock(_: [*c]c.sqlite3_file, _: c_int, _: c_int, _: c_int) callconv(.c) c_int {
    return c.SQLITE_OK;
}

fn xShmBarrier(_: [*c]c.sqlite3_file) callconv(.c) void {
    // Single-threaded deterministic crash harness; full memory barrier for completeness.
    asm volatile ("" ::: .{ .memory = true });
}

fn xShmUnmap(pFile: [*c]c.sqlite3_file, deleteFlag: c_int) callconv(.c) c_int {
    const st = fileState(pFile);
    if (deleteFlag != 0) {
        st.env.clearShm();
    }
    return c.SQLITE_OK;
}

const g_io_methods = c.sqlite3_io_methods{
    .iVersion = 2,
    .xClose = xClose,
    .xRead = xRead,
    .xWrite = xWrite,
    .xTruncate = xTruncate,
    .xSync = xSync,
    .xFileSize = xFileSize,
    .xLock = xLock,
    .xUnlock = xUnlock,
    .xCheckReservedLock = xCheckReservedLock,
    .xFileControl = xFileControl,
    .xSectorSize = xSectorSize,
    .xDeviceCharacteristics = xDeviceCharacteristics,
    .xShmMap = xShmMap,
    .xShmLock = xShmLock,
    .xShmBarrier = xShmBarrier,
    .xShmUnmap = xShmUnmap,
    .xFetch = null,
    .xUnfetch = null,
};

fn vfsEnv(pVfs: [*c]c.sqlite3_vfs) *SqliteFaultEnv {
    return @ptrCast(@alignCast(pVfs.*.pAppData.?));
}

fn xOpen(
    pVfs: [*c]c.sqlite3_vfs,
    zName: c.sqlite3_filename,
    pFile: [*c]c.sqlite3_file,
    flags: c_int,
    pOutFlags: [*c]c_int,
) callconv(.c) c_int {
    const wrapper: *SqliteFaultFile = @ptrCast(@alignCast(pFile));
    wrapper.base.pMethods = null;
    wrapper.state = null;

    const env = vfsEnv(pVfs);
    const v = env.fs.vfs();

    var temp_buf: [64]u8 = undefined;
    const norm_name: []const u8 = if (zName != null)
        normalizePath(std.mem.span(zName))
    else blk: {
        env.temp_counter += 1;
        break :blk std.fmt.bufPrint(&temp_buf, "sqlite_tmp_{d}", .{env.temp_counter}) catch return c.SQLITE_CANTOPEN;
    };

    const existed_before = v.exists(norm_name);
    const want_write = (flags & c.SQLITE_OPEN_READWRITE) != 0;
    const want_create = (flags & c.SQLITE_OPEN_CREATE) != 0;
    const want_excl = (flags & c.SQLITE_OPEN_EXCLUSIVE) != 0;

    const inner = v.open(norm_name, .{
        .read = true,
        .write = want_write,
        .create = want_create,
        .exclusive = want_excl,
    }) catch |err| switch (err) {
        error.FileNotFound => return c.SQLITE_CANTOPEN,
        error.AlreadyExists => return c.SQLITE_CANTOPEN,
        else => return c.SQLITE_CANTOPEN,
    };

    const owned_name = env.allocator.dupe(u8, norm_name) catch {
        inner.close();
        return c.SQLITE_NOMEM;
    };
    const st = env.allocator.create(FileState) catch {
        env.allocator.free(owned_name);
        inner.close();
        return c.SQLITE_NOMEM;
    };

    const is_journal_or_wal = (flags & (c.SQLITE_OPEN_MAIN_JOURNAL | c.SQLITE_OPEN_SUPER_JOURNAL | c.SQLITE_OPEN_WAL)) != 0;
    st.* = .{
        .env = env,
        .inner = inner,
        .name = owned_name,
        .needs_dir_sync = (!existed_before and want_create and is_journal_or_wal),
        .delete_on_close = (flags & c.SQLITE_OPEN_DELETEONCLOSE) != 0,
    };

    wrapper.state = st;
    wrapper.base.pMethods = &g_io_methods;
    if (pOutFlags != null) {
        pOutFlags.* = if (want_write) c.SQLITE_OPEN_READWRITE else c.SQLITE_OPEN_READONLY;
    }
    return c.SQLITE_OK;
}

fn xDelete(pVfs: [*c]c.sqlite3_vfs, zName: [*c]const u8, syncDir: c_int) callconv(.c) c_int {
    const env = vfsEnv(pVfs);
    const v = env.fs.vfs();
    const norm_name = normalizePath(std.mem.span(zName));
    v.delete(norm_name) catch |err| switch (err) {
        error.FileNotFound => return c.SQLITE_IOERR_DELETE_NOENT,
        else => return c.SQLITE_IOERR_DELETE,
    };
    if (syncDir != 0) {
        v.syncParentDir(norm_name);
    }
    return c.SQLITE_OK;
}

fn xAccess(pVfs: [*c]c.sqlite3_vfs, zName: [*c]const u8, _: c_int, pResOut: [*c]c_int) callconv(.c) c_int {
    const env = vfsEnv(pVfs);
    const norm_name = normalizePath(std.mem.span(zName));
    pResOut.* = if (env.fs.vfs().exists(norm_name)) 1 else 0;
    return c.SQLITE_OK;
}

fn xFullPathname(_: [*c]c.sqlite3_vfs, zName: [*c]const u8, nOut: c_int, zOut: [*c]u8) callconv(.c) c_int {
    const norm = normalizePath(std.mem.span(zName));
    if (nOut <= 0 or norm.len + 1 > @as(usize, @intCast(nOut))) return c.SQLITE_CANTOPEN;
    @memcpy(zOut[0..norm.len], norm);
    zOut[norm.len] = 0;
    return c.SQLITE_OK;
}

fn xRandomness(pVfs: [*c]c.sqlite3_vfs, nByte: c_int, zOut: [*c]u8) callconv(.c) c_int {
    if (nByte <= 0) return 0;
    const env = vfsEnv(pVfs);
    const len: usize = @intCast(nByte);
    env.prng.random().bytes(zOut[0..len]);
    return nByte;
}

fn xSleep(_: [*c]c.sqlite3_vfs, microseconds: c_int) callconv(.c) c_int {
    return microseconds;
}

fn xCurrentTime(_: [*c]c.sqlite3_vfs, pTimeOut: [*c]f64) callconv(.c) c_int {
    pTimeOut.* = 2461405.5;
    return c.SQLITE_OK;
}

fn xCurrentTimeInt64(_: [*c]c.sqlite3_vfs, piNow: [*c]c.sqlite3_int64) callconv(.c) c_int {
    piNow.* = 2461405 * 86400000;
    return c.SQLITE_OK;
}

fn xGetLastError(_: [*c]c.sqlite3_vfs, _: c_int, _: [*c]u8) callconv(.c) c_int {
    return 0;
}

var g_sqlite_vfs = c.sqlite3_vfs{
    .iVersion = 2,
    .szOsFile = @sizeOf(SqliteFaultFile),
    .mxPathname = 255,
    .pNext = null,
    .zName = VFS_NAME,
    .pAppData = null,
    .xOpen = xOpen,
    .xDelete = xDelete,
    .xAccess = xAccess,
    .xFullPathname = xFullPathname,
    .xDlOpen = null,
    .xDlError = null,
    .xDlSym = null,
    .xDlClose = null,
    .xRandomness = xRandomness,
    .xSleep = xSleep,
    .xCurrentTime = xCurrentTime,
    .xGetLastError = xGetLastError,
    .xCurrentTimeInt64 = xCurrentTimeInt64,
    .xSetSystemCall = null,
    .xGetSystemCall = null,
    .xNextSystemCall = null,
};

// ============================================================================
// Trace Accounting & Evaluation Metrics
// ============================================================================

const TraceStats = struct {
    total_ops: usize = 0,
    writes: usize = 0,
    bytes_written: u64 = 0,
    file_syncs: usize = 0,
    dir_syncs: usize = 0,
    creates: usize = 0,
    deletes: usize = 0,
};

fn summarizeTrace(ops: []const fault.Op) TraceStats {
    var s = TraceStats{ .total_ops = ops.len };
    for (ops) |op| switch (op) {
        .write => |w| {
            s.writes += 1;
            s.bytes_written += w.data.len;
        },
        .sync => s.file_syncs += 1,
        .sync_dir => s.dir_syncs += 1,
        .create => s.creates += 1,
        .delete => s.deletes += 1,
        .truncate => {},
    };
    return s;
}

const RecoveryOutcome = struct {
    corrupt: bool = false,
    non_monotonic_tx: bool = false,
    cross_index_skew: bool = false,
    recovered_tx_count: usize = 0,
};

const AuditReport = struct {
    name: []const u8,
    tx_committed: usize,
    elapsed_ms: f64,
    trace: TraceStats,
    post_commit_trials: usize = 0,
    post_commit_corrupt: usize = 0,
    post_commit_lost_ack: usize = 0,
    post_commit_skew: usize = 0,
    mid_flight_trials: usize = 0,
    mid_flight_corrupt: usize = 0,
    mid_flight_non_atomic: usize = 0,
    mid_flight_skew: usize = 0,
};

const CommitPoint = struct {
    tx_index: usize, // 1..N
    trace_cut: usize,
};

fn payloadForTx(buf: []u8, tx_idx: usize) []const u8 {
    return std.fmt.bufPrint(
        buf,
        "kernel_sched_tx_{d:0>4} wake_up_new_task cfs_rq vruntimefairness",
        .{tx_idx},
    ) catch unreachable;
}

// ============================================================================
// LatticeDB Workload & Post-Power-Cut Verifier
// ============================================================================

const LATTICE_VAULT_KEY = "0123456789abcdef0123456789abcdef-atc27-fault-key";

fn verifyLatticeImage(
    allocator: Allocator,
    image: *const fault.Image,
    encrypted: bool,
) !RecoveryOutcome {
    var rec_fs = try FaultVfs.initFromImage(allocator, image);
    defer rec_fs.deinit();

    var enc_vfs: lattice.storage.encrypted_vfs.EncryptedVfs = undefined;
    const target_vfs = if (encrypted) blk: {
        enc_vfs = try lattice.storage.encrypted_vfs.EncryptedVfs.init(allocator, rec_fs.vfs(), LATTICE_VAULT_KEY);
        break :blk enc_vfs.vfs();
    } else rec_fs.vfs();
    defer if (encrypted) enc_vfs.deinit();

    const db = Database.openWithVfs(allocator, "bench.ltdb", .{
        .create = false,
        .config = .{
            .enable_wal = true,
            .enable_fts = true,
        },
    }, target_vfs) catch {
        return .{ .corrupt = true };
    };
    defer db.close();

    const total_nodes = db.nodeCount();
    const total_edges = db.edgeCount();

    var seen = try allocator.alloc(bool, 128);
    defer allocator.free(seen);
    @memset(seen, false);

    var txn = db.beginTransaction(.read_only) catch return .{ .corrupt = true };
    defer db.abortTransaction(&txn) catch {};

    const sym_ids = db.getNodesByLabelInTxn(&txn, "Symbol") catch return .{ .corrupt = true };
    defer allocator.free(sym_ids);

    if (sym_ids.len != total_nodes) {
        return .{ .corrupt = true, .recovered_tx_count = sym_ids.len };
    }
    // Every tx k>1 creates 1 CALLS edge to tx k-1.
    const expected_edges: u64 = if (sym_ids.len > 1) sym_ids.len - 1 else 0;
    if (total_edges != expected_edges) {
        return .{ .cross_index_skew = true, .recovered_tx_count = sym_ids.len };
    }

    var text_buf: [128]u8 = undefined;
    for (sym_ids) |nid| {
        const seq_val = (db.getNodePropertyInTxn(&txn, nid, "tx_seq") catch return .{ .corrupt = true }) orelse
            return .{ .corrupt = true };
        if (seq_val != .int_val or seq_val.int_val < 1 or seq_val.int_val >= 128) {
            return .{ .corrupt = true };
        }
        const tx_idx: usize = @intCast(seq_val.int_val);
        if (seen[tx_idx]) return .{ .corrupt = true };
        seen[tx_idx] = true;

        // Verify zero-copy BLOBS/Span body survived & matches exact payload bytes
        var body_val = (db.getNodePropertyInTxn(&txn, nid, "body") catch return .{ .corrupt = true }) orelse
            return .{ .cross_index_skew = true, .recovered_tx_count = sym_ids.len };
        defer body_val.deinit(allocator);
        if (body_val != .span_val) return .{ .corrupt = true };
        const sp = body_val.span_val;
        const loaded = try allocator.alloc(u8, sp.length);
        defer allocator.free(loaded);
        const rr = db.readSpanRange(&txn, sp, 0, loaded) catch {
            return .{ .cross_index_skew = true, .recovered_tx_count = sym_ids.len };
        };
        const expected = payloadForTx(&text_buf, tx_idx);
        if (rr.bytes_read != expected.len or !std.mem.eql(u8, loaded[0..rr.bytes_read], expected)) {
            return .{ .corrupt = true };
        }
    }

    // Check monotonic prefix 1..K (no transaction holes)
    var max_seen: usize = 0;
    for (1..seen.len) |idx| {
        if (seen[idx]) max_seen = idx;
    }
    for (1..max_seen + 1) |idx| {
        if (!seen[idx]) {
            return .{ .non_monotonic_tx = true, .recovered_tx_count = sym_ids.len };
        }
    }

    // Verify FTS index agrees with recovered graph nodes
    if (max_seen > 0) {
        var tok_buf: [64]u8 = undefined;
        const tok = std.fmt.bufPrint(&tok_buf, "kernel_sched_tx_{d:0>4}", .{max_seen}) catch unreachable;
        const hits = db.ftsSearchIndex(.node, "Symbol", "body", tok, 10) catch return .{ .corrupt = true };
        defer allocator.free(hits);
        if (hits.len != 1) {
            return .{ .cross_index_skew = true, .recovered_tx_count = max_seen };
        }
    }

    return .{ .recovered_tx_count = max_seen };
}

fn runLatticeAudit(
    allocator: Allocator,
    label: []const u8,
    tx_count: usize,
    sync_full: bool,
    encrypted: bool,
    trials_per_bucket: usize,
) !AuditReport {
    var fs = FaultVfs.init(allocator);
    defer fs.deinit();

    var enc_vfs: lattice.storage.encrypted_vfs.EncryptedVfs = undefined;
    const target_vfs = if (encrypted) blk: {
        enc_vfs = try lattice.storage.encrypted_vfs.EncryptedVfs.init(allocator, fs.vfs(), LATTICE_VAULT_KEY);
        break :blk enc_vfs.vfs();
    } else fs.vfs();
    defer if (encrypted) enc_vfs.deinit();

    var commit_points = try allocator.alloc(CommitPoint, tx_count);
    defer allocator.free(commit_points);

    const t0 = compat.nanoTimestamp();
    var init_cut: usize = 0;
    {
        const db = try Database.openWithVfs(allocator, "bench.ltdb", .{
            .create = true,
            .config = .{
                .enable_wal = true,
                .enable_fts = true,
                .sync_mode = if (sync_full) .full else .normal,
            },
        }, target_vfs);
        defer db.close();

        try db.createNodeFtsIndex("Symbol", "body");
        try db.sync();
        init_cut = fs.traceLen();

        var prev_node: u64 = 0;
        var payload_buf: [128]u8 = undefined;
        for (1..tx_count + 1) |tx_idx| {
            const body_text = payloadForTx(&payload_buf, tx_idx);
            var txn = try db.beginTransaction(.read_write);
            const nid = try db.createNode(&txn, &[_][]const u8{"Symbol"});
            try db.setNodeProperty(&txn, nid, "tx_seq", .{ .int_val = @intCast(tx_idx) });
            const sp = try db.putBlob(&txn, body_text, true);
            try db.setNodeProperty(&txn, nid, "body", .{ .span_val = sp });
            if (prev_node != 0) {
                try db.createEdge(&txn, nid, prev_node, "CALLS");
            }
            try db.commitTransaction(&txn);
            prev_node = nid;

            commit_points[tx_idx - 1] = .{
                .tx_index = tx_idx,
                .trace_cut = fs.traceLen(),
            };

            if (tx_idx == tx_count / 2) {
                try db.checkpointWal(.passive);
            }
        }
    }
    const elapsed_ms = @as(f64, @floatFromInt(compat.nanoTimestamp() - t0)) / 1_000_000.0;

    var report = AuditReport{
        .name = label,
        .tx_committed = tx_count,
        .elapsed_ms = elapsed_ms,
        .trace = summarizeTrace(fs.trace.items[init_cut..]),
    };

    var prng = std.Random.DefaultPrng.init(0xA7C27_0001);
    const styles = [_]DiskModel.Style{ .in_order, .reordered, .sectors };

    // 1. Post-acknowledged-commit power cuts
    for (0..trials_per_bucket) |trial| {
        const cp = commit_points[trial % commit_points.len];
        const style = styles[trial % styles.len];
        var img = try fault.crashImage(allocator, null, fs.trace.items[0..cp.trace_cut], prng.random(), style);
        defer img.deinit(allocator);

        const out = try verifyLatticeImage(allocator, &img, encrypted);
        report.post_commit_trials += 1;
        if (out.corrupt or out.non_monotonic_tx) {
            report.post_commit_corrupt += 1;
        } else {
            if (out.recovered_tx_count < cp.tx_index) report.post_commit_lost_ack += 1;
            if (out.cross_index_skew) report.post_commit_skew += 1;
        }
    }

    // 2. Arbitrary mid-transaction & mid-checkpoint sector-torn cuts
    const max_cut = commit_points[commit_points.len - 1].trace_cut;
    const span_ops = if (max_cut > init_cut) max_cut - init_cut else 1;
    for (0..trials_per_bucket) |trial| {
        const cut = init_cut + prng.random().uintLessThan(usize, span_ops) + 1;
        const style = styles[trial % styles.len];
        var img = try fault.crashImage(allocator, null, fs.trace.items[0..cut], prng.random(), style);
        defer img.deinit(allocator);

        const out = try verifyLatticeImage(allocator, &img, encrypted);
        report.mid_flight_trials += 1;
        if (out.corrupt) report.mid_flight_corrupt += 1;
        if (out.non_monotonic_tx) report.mid_flight_non_atomic += 1;
        if (out.cross_index_skew) report.mid_flight_skew += 1;
    }

    return report;
}

// ============================================================================
// SQLite 3 & 2-File Split Glue Stack Workload + Verifier
// ============================================================================

const SqliteMode = enum {
    delete_full,
    delete_extra,
    wal_normal,
    wal_full,
    split_glue_wal_full,
};

fn execSql(db: *c.sqlite3, sql: [*:0]const u8) !void {
    var err_msg: [*c]u8 = null;
    const rc = c.sqlite3_exec(db, sql, null, null, &err_msg);
    if (err_msg != null) c.sqlite3_free(err_msg);
    if (rc != c.SQLITE_OK) return error.SqliteExecFailed;
}

fn verifySqliteImage(
    allocator: Allocator,
    image: *const fault.Image,
    mode: SqliteMode,
) !RecoveryOutcome {
    var rec_fs = try FaultVfs.initFromImage(allocator, image);
    defer rec_fs.deinit();

    var env = SqliteFaultEnv.init(allocator, &rec_fs, 0x9999);
    defer env.deinit();
    g_sqlite_vfs.pAppData = &env;

    var db_ptr: ?*c.sqlite3 = null;
    const open_rc = c.sqlite3_open_v2(
        "bench.sqlite",
        &db_ptr,
        c.SQLITE_OPEN_READWRITE,
        VFS_NAME,
    );
    if (open_rc != c.SQLITE_OK or db_ptr == null) {
        if (db_ptr) |d| _ = c.sqlite3_close(d);
        return .{ .corrupt = true };
    }
    const db = db_ptr.?;
    defer _ = c.sqlite3_close(db);

    // 1. Run `PRAGMA integrity_check`
    {
        var stmt: ?*c.sqlite3_stmt = null;
        if (c.sqlite3_prepare_v2(db, "PRAGMA integrity_check;", -1, &stmt, null) != c.SQLITE_OK) {
            return .{ .corrupt = true };
        }
        defer _ = c.sqlite3_finalize(stmt);
        if (c.sqlite3_step(stmt) != c.SQLITE_ROW) return .{ .corrupt = true };
        const txt_ptr = c.sqlite3_column_text(stmt, 0) orelse return .{ .corrupt = true };
        const msg = std.mem.span(txt_ptr);
        if (!std.mem.eql(u8, msg, "ok")) {
            return .{ .corrupt = true };
        }
    }

    // 2. Verify monotonic transaction prefix & exact payload text + edge count
    var seen = try allocator.alloc(bool, 128);
    defer allocator.free(seen);
    @memset(seen, false);
    var row_count: usize = 0;

    {
        var stmt: ?*c.sqlite3_stmt = null;
        if (c.sqlite3_prepare_v2(db, "SELECT tx_seq, body FROM symbols ORDER BY tx_seq ASC;", -1, &stmt, null) != c.SQLITE_OK) {
            return .{ .corrupt = true };
        }
        defer _ = c.sqlite3_finalize(stmt);

        var text_buf: [128]u8 = undefined;
        while (true) {
            const step_rc = c.sqlite3_step(stmt);
            if (step_rc == c.SQLITE_DONE) break;
            if (step_rc != c.SQLITE_ROW) return .{ .corrupt = true };
            const seq_i64 = c.sqlite3_column_int64(stmt, 0);
            if (seq_i64 < 1 or seq_i64 >= 128) return .{ .corrupt = true };
            const tx_idx: usize = @intCast(seq_i64);
            if (seen[tx_idx]) return .{ .corrupt = true };
            seen[tx_idx] = true;
            row_count += 1;

            const body_ptr = c.sqlite3_column_text(stmt, 1) orelse return .{ .corrupt = true };
            const expected = payloadForTx(&text_buf, tx_idx);
            if (!std.mem.eql(u8, std.mem.span(body_ptr), expected)) {
                return .{ .corrupt = true };
            }
        }
    }

    var max_seen: usize = 0;
    for (1..seen.len) |idx| {
        if (seen[idx]) max_seen = idx;
    }
    for (1..max_seen + 1) |idx| {
        if (!seen[idx]) {
            return .{ .non_monotonic_tx = true, .recovered_tx_count = row_count };
        }
    }

    // Verify edges table matches `max_seen - 1`
    {
        var stmt: ?*c.sqlite3_stmt = null;
        if (c.sqlite3_prepare_v2(db, "SELECT COUNT(*) FROM edges;", -1, &stmt, null) != c.SQLITE_OK) {
            return .{ .corrupt = true };
        }
        defer _ = c.sqlite3_finalize(stmt);
        if (c.sqlite3_step(stmt) != c.SQLITE_ROW) return .{ .corrupt = true };
        const edge_cnt: usize = @intCast(c.sqlite3_column_int64(stmt, 0));
        const expected_edges: usize = if (max_seen > 1) max_seen - 1 else 0;
        if (edge_cnt != expected_edges) {
            return .{ .cross_index_skew = true, .recovered_tx_count = max_seen };
        }
    }

    // Verify FTS5 index agrees with `symbols` table
    if (max_seen > 0) {
        var stmt: ?*c.sqlite3_stmt = null;
        if (c.sqlite3_prepare_v2(db, "SELECT COUNT(*) FROM symbols_fts WHERE symbols_fts MATCH ?1;", -1, &stmt, null) != c.SQLITE_OK) {
            return .{ .corrupt = true };
        }
        defer _ = c.sqlite3_finalize(stmt);
        var tok_buf: [64]u8 = undefined;
        const tok = std.fmt.bufPrintZ(&tok_buf, "kernel_sched_tx_{d:0>4}", .{max_seen}) catch unreachable;
        _ = c.sqlite3_bind_text(stmt, 1, tok.ptr, @intCast(tok.len), null);
        if (c.sqlite3_step(stmt) != c.SQLITE_ROW) return .{ .corrupt = true };
        if (c.sqlite3_column_int64(stmt, 0) != 1) {
            return .{ .cross_index_skew = true, .recovered_tx_count = max_seen };
        }
    }

    // For 2-file split glue stack: verify sidecar vector/blob log matches SQLite row count & CRC
    if (mode == .split_glue_wal_full) {
        const sidecar = rec_fs.contents("sidecar_vectors.bin") orelse &[_]u8{};
        // Each sidecar record is 64 bytes: [magic:4 = "SVEC"][tx_seq:u32][payload_crc:u32][52B vector]
        if (sidecar.len % 64 != 0) {
            return .{ .cross_index_skew = true, .recovered_tx_count = max_seen };
        }
        const sidecar_records = sidecar.len / 64;
        if (sidecar_records != max_seen) {
            return .{ .cross_index_skew = true, .recovered_tx_count = max_seen };
        }
        var text_buf: [128]u8 = undefined;
        for (0..sidecar_records) |i| {
            const rec = sidecar[i * 64 ..][0..64];
            if (!std.mem.eql(u8, rec[0..4], "SVEC")) {
                return .{ .cross_index_skew = true, .recovered_tx_count = max_seen };
            }
            const seq = std.mem.readInt(u32, rec[4..8], .little);
            const stored_crc = std.mem.readInt(u32, rec[8..12], .little);
            const expected_txt = payloadForTx(&text_buf, i + 1);
            const expected_crc = std.hash.Crc32.hash(expected_txt);
            if (seq != i + 1 or stored_crc != expected_crc) {
                return .{ .cross_index_skew = true, .recovered_tx_count = max_seen };
            }
        }
    }

    return .{ .recovered_tx_count = max_seen };
}

fn runSqliteAudit(
    allocator: Allocator,
    label: []const u8,
    tx_count: usize,
    mode: SqliteMode,
    trials_per_bucket: usize,
) !AuditReport {
    var fs = FaultVfs.init(allocator);
    defer fs.deinit();

    var env = SqliteFaultEnv.init(allocator, &fs, 0x5117E);
    defer env.deinit();
    g_sqlite_vfs.pAppData = &env;

    var commit_points = try allocator.alloc(CommitPoint, tx_count);
    defer allocator.free(commit_points);

    const t0 = compat.nanoTimestamp();
    var init_cut: usize = 0;
    {
        var db_ptr: ?*c.sqlite3 = null;
        if (c.sqlite3_open_v2(
            "bench.sqlite",
            &db_ptr,
            c.SQLITE_OPEN_READWRITE | c.SQLITE_OPEN_CREATE,
            VFS_NAME,
        ) != c.SQLITE_OK) return error.SqliteOpenFailed;
        const db = db_ptr.?;
        defer _ = c.sqlite3_close(db);

        switch (mode) {
            .delete_full => {
                try execSql(db, "PRAGMA journal_mode = DELETE; PRAGMA synchronous = FULL;");
            },
            .delete_extra => {
                try execSql(db, "PRAGMA journal_mode = DELETE; PRAGMA synchronous = EXTRA;");
            },
            .wal_normal => {
                try execSql(db, "PRAGMA journal_mode = WAL; PRAGMA synchronous = NORMAL; PRAGMA wal_autocheckpoint = 20;");
            },
            .wal_full, .split_glue_wal_full => {
                try execSql(db, "PRAGMA journal_mode = WAL; PRAGMA synchronous = FULL; PRAGMA wal_autocheckpoint = 20;");
            },
        }

        try execSql(db,
            \\CREATE TABLE symbols (tx_seq INTEGER PRIMARY KEY, body TEXT NOT NULL);
            \\CREATE TABLE edges (src INTEGER NOT NULL, dst INTEGER NOT NULL);
            \\CREATE INDEX idx_edges_src ON edges(src);
            \\CREATE VIRTUAL TABLE symbols_fts USING fts5(body);
        );

        var sidecar_file: ?vfs_mod.File = null;
        defer if (sidecar_file) |f| f.close();
        if (mode == .split_glue_wal_full) {
            const sf = try fs.vfs().open("sidecar_vectors.bin", .{ .read = true, .write = true, .create = true });
            try sf.sync();
            fs.vfs().syncParentDir("sidecar_vectors.bin");
            sidecar_file = sf;
        }

        // Sync initial schema + directory so every engine starts from a clean durable baseline.
        fs.vfs().syncParentDir("bench.sqlite");
        if (mode == .wal_normal) {
            // Checkpoint initial schema so post-commit losses reflect workload commits, not DDL.
            try execSql(db, "PRAGMA wal_checkpoint(FULL);");
        }
        init_cut = fs.traceLen();

        var ins_sym: ?*c.sqlite3_stmt = null;
        var ins_fts: ?*c.sqlite3_stmt = null;
        var ins_edge: ?*c.sqlite3_stmt = null;
        if (c.sqlite3_prepare_v2(db, "INSERT INTO symbols(tx_seq, body) VALUES (?1, ?2);", -1, &ins_sym, null) != c.SQLITE_OK) return error.SqlitePrepFailed;
        defer _ = c.sqlite3_finalize(ins_sym);
        if (c.sqlite3_prepare_v2(db, "INSERT INTO symbols_fts(rowid, body) VALUES (?1, ?2);", -1, &ins_fts, null) != c.SQLITE_OK) return error.SqlitePrepFailed;
        defer _ = c.sqlite3_finalize(ins_fts);
        if (c.sqlite3_prepare_v2(db, "INSERT INTO edges(src, dst) VALUES (?1, ?2);", -1, &ins_edge, null) != c.SQLITE_OK) return error.SqlitePrepFailed;
        defer _ = c.sqlite3_finalize(ins_edge);

        var payload_buf: [128]u8 = undefined;
        for (1..tx_count + 1) |tx_idx| {
            const body_text = payloadForTx(&payload_buf, tx_idx);
            try execSql(db, "BEGIN IMMEDIATE;");

            _ = c.sqlite3_reset(ins_sym);
            _ = c.sqlite3_bind_int64(ins_sym, 1, @intCast(tx_idx));
            _ = c.sqlite3_bind_text(ins_sym, 2, body_text.ptr, @intCast(body_text.len), null);
            if (c.sqlite3_step(ins_sym) != c.SQLITE_DONE) return error.SqliteStepFailed;

            _ = c.sqlite3_reset(ins_fts);
            _ = c.sqlite3_bind_int64(ins_fts, 1, @intCast(tx_idx));
            _ = c.sqlite3_bind_text(ins_fts, 2, body_text.ptr, @intCast(body_text.len), null);
            if (c.sqlite3_step(ins_fts) != c.SQLITE_DONE) return error.SqliteStepFailed;

            if (tx_idx > 1) {
                _ = c.sqlite3_reset(ins_edge);
                _ = c.sqlite3_bind_int64(ins_edge, 1, @intCast(tx_idx));
                _ = c.sqlite3_bind_int64(ins_edge, 2, @intCast(tx_idx - 1));
                if (c.sqlite3_step(ins_edge) != c.SQLITE_DONE) return error.SqliteStepFailed;
            }

            try execSql(db, "COMMIT;");

            if (sidecar_file) |sf| {
                var rec: [64]u8 = [_]u8{0x42} ** 64;
                @memcpy(rec[0..4], "SVEC");
                std.mem.writeInt(u32, rec[4..8], @intCast(tx_idx), .little);
                std.mem.writeInt(u32, rec[8..12], std.hash.Crc32.hash(body_text), .little);
                try sf.write(@intCast((tx_idx - 1) * 64), &rec);
                try sf.sync();
            }

            commit_points[tx_idx - 1] = .{
                .tx_index = tx_idx,
                .trace_cut = fs.traceLen(),
            };
        }
    }
    const elapsed_ms = @as(f64, @floatFromInt(compat.nanoTimestamp() - t0)) / 1_000_000.0;

    var report = AuditReport{
        .name = label,
        .tx_committed = tx_count,
        .elapsed_ms = elapsed_ms,
        .trace = summarizeTrace(fs.trace.items[init_cut..]),
    };

    var prng = std.Random.DefaultPrng.init(0xA7C27_0001);
    const styles = [_]DiskModel.Style{ .in_order, .reordered, .sectors };

    for (0..trials_per_bucket) |trial| {
        const cp = commit_points[trial % commit_points.len];
        const style = styles[trial % styles.len];
        var img = try fault.crashImage(allocator, null, fs.trace.items[0..cp.trace_cut], prng.random(), style);
        defer img.deinit(allocator);

        const out = try verifySqliteImage(allocator, &img, mode);
        report.post_commit_trials += 1;
        if (out.corrupt or out.non_monotonic_tx) {
            report.post_commit_corrupt += 1;
        } else {
            if (out.recovered_tx_count < cp.tx_index) report.post_commit_lost_ack += 1;
            if (out.cross_index_skew) report.post_commit_skew += 1;
        }
    }

    const max_cut = commit_points[commit_points.len - 1].trace_cut;
    const span_ops = if (max_cut > init_cut) max_cut - init_cut else 1;
    for (0..trials_per_bucket) |trial| {
        const cut = init_cut + prng.random().uintLessThan(usize, span_ops) + 1;
        const style = styles[trial % styles.len];
        var img = try fault.crashImage(allocator, null, fs.trace.items[0..cut], prng.random(), style);
        defer img.deinit(allocator);

        const out = try verifySqliteImage(allocator, &img, mode);
        report.mid_flight_trials += 1;
        if (out.corrupt) report.mid_flight_corrupt += 1;
        if (out.non_monotonic_tx) report.mid_flight_non_atomic += 1;
        if (out.cross_index_skew) report.mid_flight_skew += 1;
    }

    return report;
}

pub fn main(init: std.process.Init) !void {
    const allocator = std.heap.smp_allocator;

    var tx_count: usize = 40;
    var trials: usize = 300;
    var args = try init.minimal.args.iterateAllocator(allocator);
    defer args.deinit();
    _ = args.skip();
    while (args.next()) |arg| {
        if (std.mem.eql(u8, arg, "--quick")) {
            tx_count = 20;
            trials = 120;
        } else if (std.mem.eql(u8, arg, "--trials")) {
            if (args.next()) |v| trials = try std.fmt.parseInt(usize, v, 10);
        } else if (std.mem.eql(u8, arg, "--txns")) {
            if (args.next()) |v| tx_count = try std.fmt.parseInt(usize, v, 10);
        }
    }

    if (c.sqlite3_vfs_register(&g_sqlite_vfs, 0) != c.SQLITE_OK) {
        return error.SqliteVfsRegisterFailed;
    }
    defer _ = c.sqlite3_vfs_unregister(&g_sqlite_vfs);

    std.debug.print(
        \\======================================================================================================================
        \\ACM SIGOPS ATC '27 — Comparative Power-Cut & 512B Sector-Tearing Durability Matrix (FaultVfs)
        \\Workload: {d} sequential transactions (each: 1 Symbol node + 1 BLOB/text body + 1 CALLS edge + FTS index entry)
        \\Fault Injection: {d} post-ack-commit cuts + {d} arbitrary mid-flight/checkpoint cuts per engine (in_order, reordered, sectors)
        \\SQLite Version: {s} | LatticeDB Version: {s}
        \\======================================================================================================================
        \\
    , .{
        tx_count,
        trials,
        trials,
        std.mem.span(c.sqlite3_libversion()),
        lattice.VERSION,
    });

    const reports = [_]AuditReport{
        try runLatticeAudit(allocator, "LatticeDB (WAL + sync=full, default)", tx_count, true, false, trials),
        try runLatticeAudit(allocator, "LatticeDB (LENC AEAD + WAL + sync=full)", tx_count, true, true, trials),
        try runLatticeAudit(allocator, "LatticeDB (WAL + sync=normal)", tx_count, false, false, trials),
        try runSqliteAudit(allocator, "SQLite 3 (DELETE + sync=FULL, default)", tx_count, .delete_full, trials),
        try runSqliteAudit(allocator, "SQLite 3 (DELETE + sync=EXTRA)", tx_count, .delete_extra, trials),
        try runSqliteAudit(allocator, "SQLite 3 (WAL + sync=NORMAL)", tx_count, .wal_normal, trials),
        try runSqliteAudit(allocator, "SQLite 3 (WAL + sync=FULL)", tx_count, .wal_full, trials),
        try runSqliteAudit(allocator, "2-File Glue (SQLite WAL+FULL + Sidecar)", tx_count, .split_glue_wal_full, trials),
    };

    std.debug.print(
        \\
        \\--- Part 1: VFS I/O & Sync Amplification (across workload transactions) ---
        \\Configuration                            | Writes |  KB Written | File Syncs | Dir Syncs | Total VFS Ops
        \\-----------------------------------------+--------+-------------+------------+-----------+--------------
        \\
    , .{});
    for (reports) |r| {
        std.debug.print("{s:<40} | {d:>6} | {d:>11.1} | {d:>10} | {d:>9} | {d:>13}\n", .{
            r.name,
            r.trace.writes,
            @as(f64, @floatFromInt(r.trace.bytes_written)) / 1024.0,
            r.trace.file_syncs,
            r.trace.dir_syncs,
            r.trace.total_ops,
        });
    }

    std.debug.print(
        \\
        \\--- Part 2: Power-Cut Durability & Multi-Index Consistency Outcomes ---
        \\Configuration                            | Post-Commit Corrupt | Acked Commit Lost | Mid-Flight Corrupt | Cross-Index Skew
        \\-----------------------------------------+---------------------+-------------------+--------------------+-----------------
        \\
    , .{});
    for (reports) |r| {
        const total_skew = r.post_commit_skew + r.mid_flight_skew;
        const total_trials = r.post_commit_trials + r.mid_flight_trials;
        std.debug.print(
            "{s:<40} | {d:>4}/{d:<4} ({d:>5.1}%) | {d:>4}/{d:<4} ({d:>5.1}%) | {d:>4}/{d:<4} ({d:>5.1}%) | {d:>4}/{d:<4} ({d:>5.1}%)\n",
            .{
                r.name,
                r.post_commit_corrupt,
                r.post_commit_trials,
                100.0 * @as(f64, @floatFromInt(r.post_commit_corrupt)) / @as(f64, @floatFromInt(r.post_commit_trials)),
                r.post_commit_lost_ack,
                r.post_commit_trials,
                100.0 * @as(f64, @floatFromInt(r.post_commit_lost_ack)) / @as(f64, @floatFromInt(r.post_commit_trials)),
                r.mid_flight_corrupt + r.mid_flight_non_atomic,
                r.mid_flight_trials,
                100.0 * @as(f64, @floatFromInt(r.mid_flight_corrupt + r.mid_flight_non_atomic)) / @as(f64, @floatFromInt(r.mid_flight_trials)),
                total_skew,
                total_trials,
                100.0 * @as(f64, @floatFromInt(total_skew)) / @as(f64, @floatFromInt(total_trials)),
            },
        );
    }
    std.debug.print("\n", .{});
}
