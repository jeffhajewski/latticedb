//! Lock-free engine observability metrics, microsecond latency histograms,
//! and zero-allocation slow-query flight recorder for LatticeDB.

const std = @import("std");
const compat = @import("compat");
const Allocator = std.mem.Allocator;

/// Microsecond upper bounds for the 19 finite histogram buckets (bucket 19 is +Inf).
pub const BUCKET_BOUNDS_US = [19]u64{
    5,
    10,
    25,
    50,
    100,
    250,
    500,
    1_000,
    2_500,
    5_000,
    10_000,
    25_000,
    50_000,
    100_000,
    250_000,
    500_000,
    1_000_000,
    2_500_000,
    10_000_000,
};

/// Prometheus `le` label strings in seconds corresponding to `BUCKET_BOUNDS_US` + `+Inf`.
pub const PROMETHEUS_BUCKET_LABELS_SECONDS = [20][]const u8{
    "0.000005",
    "0.00001",
    "0.000025",
    "0.00005",
    "0.0001",
    "0.00025",
    "0.0005",
    "0.001",
    "0.0025",
    "0.005",
    "0.01",
    "0.025",
    "0.05",
    "0.1",
    "0.25",
    "0.5",
    "1.0",
    "2.5",
    "10.0",
    "+Inf",
};

pub const NUM_BUCKETS: usize = 20;

pub const HistogramSnapshot = struct {
    buckets: [NUM_BUCKETS]u64,
    count: u64,
    sum_ns: u64,
    max_ns: u64,
    avg_us: f64,
    p50_us: f64,
    p95_us: f64,
    p99_us: f64,
    max_us: f64,

    pub fn quantileUs(self: *const HistogramSnapshot, q: f64) f64 {
        if (self.count == 0) return 0.0;
        const clamped_q = std.math.clamp(q, 0.0, 1.0);
        const target = clamped_q * @as(f64, @floatFromInt(self.count));

        var cumulative: u64 = 0;
        for (self.buckets, 0..) |b_count, idx| {
            const prev_cum = cumulative;
            cumulative += b_count;
            if (@as(f64, @floatFromInt(cumulative)) >= target and b_count > 0) {
                const lower_us: f64 = if (idx == 0) 0.0 else @floatFromInt(BUCKET_BOUNDS_US[idx - 1]);
                if (idx == NUM_BUCKETS - 1) {
                    return @max(lower_us, self.max_us);
                }
                const upper_us: f64 = @floatFromInt(BUCKET_BOUNDS_US[idx]);
                const within = (target - @as(f64, @floatFromInt(prev_cum))) / @as(f64, @floatFromInt(b_count));
                const interp = lower_us + std.math.clamp(within, 0.0, 1.0) * (upper_us - lower_us);
                return @min(interp, self.max_us);
            }
        }
        return self.max_us;
    }
};

/// Lock-free atomic latency histogram with 20 fixed microsecond buckets.
pub const LatencyHistogram = struct {
    buckets: [NUM_BUCKETS]std.atomic.Value(u64) = [_]std.atomic.Value(u64){std.atomic.Value(u64).init(0)} ** NUM_BUCKETS,
    count: std.atomic.Value(u64) = .init(0),
    sum_ns: std.atomic.Value(u64) = .init(0),
    max_ns: std.atomic.Value(u64) = .init(0),

    pub fn bucketIndexForNs(duration_ns: u64) usize {
        const duration_us = duration_ns / 1000;
        var lo: usize = 0;
        var hi: usize = BUCKET_BOUNDS_US.len;
        while (lo < hi) {
            const mid = lo + (hi - lo) / 2;
            if (duration_us <= BUCKET_BOUNDS_US[mid]) {
                hi = mid;
            } else {
                lo = mid + 1;
            }
        }
        return lo;
    }

    pub fn recordNs(self: *LatencyHistogram, duration_ns: u64) void {
        const idx = bucketIndexForNs(duration_ns);
        _ = self.buckets[idx].fetchAdd(1, .monotonic);
        _ = self.count.fetchAdd(1, .monotonic);
        _ = self.sum_ns.fetchAdd(duration_ns, .monotonic);

        var cur_max = self.max_ns.load(.monotonic);
        while (duration_ns > cur_max) {
            cur_max = self.max_ns.cmpxchgWeak(cur_max, duration_ns, .monotonic, .monotonic) orelse break;
        }
    }

    pub fn recordUs(self: *LatencyHistogram, duration_us: u64) void {
        self.recordNs(duration_us *| 1000);
    }

    pub fn reset(self: *LatencyHistogram) void {
        for (&self.buckets) |*b| {
            b.store(0, .monotonic);
        }
        self.count.store(0, .monotonic);
        self.sum_ns.store(0, .monotonic);
        self.max_ns.store(0, .monotonic);
    }

    pub fn snapshot(self: *const LatencyHistogram) HistogramSnapshot {
        var snap = HistogramSnapshot{
            .buckets = undefined,
            .count = 0,
            .sum_ns = self.sum_ns.load(.monotonic),
            .max_ns = self.max_ns.load(.monotonic),
            .avg_us = 0.0,
            .p50_us = 0.0,
            .p95_us = 0.0,
            .p99_us = 0.0,
            .max_us = 0.0,
        };
        var sum_buckets: u64 = 0;
        for (&self.buckets, 0..) |*b, i| {
            const c = b.load(.monotonic);
            snap.buckets[i] = c;
            sum_buckets += c;
        }
        snap.count = sum_buckets;
        snap.max_us = @as(f64, @floatFromInt(snap.max_ns)) / 1000.0;
        if (sum_buckets > 0) {
            snap.avg_us = (@as(f64, @floatFromInt(snap.sum_ns)) / 1000.0) / @as(f64, @floatFromInt(sum_buckets));
            snap.p50_us = snap.quantileUs(0.50);
            snap.p95_us = snap.quantileUs(0.95);
            snap.p99_us = snap.quantileUs(0.99);
        }
        return snap;
    }
};

pub const MAX_SLOW_QUERIES: usize = 32;
pub const MAX_SLOW_QUERY_TEXT: usize = 512;
pub const MAX_SLOW_QUERY_ERROR: usize = 96;

/// Fixed-size inline entry in the slow-query flight recorder (zero heap allocations).
pub const SlowQueryEntry = struct {
    id: u64 = 0,
    timestamp_ms: i64 = 0,
    duration_ns: u64 = 0,
    rows_returned: u64 = 0,
    cache_hit: bool = false,
    writes: bool = false,
    failed: bool = false,
    cypher_len: u16 = 0,
    cypher_buf: [MAX_SLOW_QUERY_TEXT]u8 = [_]u8{0} ** MAX_SLOW_QUERY_TEXT,
    error_len: u16 = 0,
    error_buf: [MAX_SLOW_QUERY_ERROR]u8 = [_]u8{0} ** MAX_SLOW_QUERY_ERROR,

    pub fn cypher(self: *const SlowQueryEntry) []const u8 {
        return self.cypher_buf[0..self.cypher_len];
    }

    pub fn errorStage(self: *const SlowQueryEntry) []const u8 {
        return self.error_buf[0..self.error_len];
    }

    pub fn durationUs(self: *const SlowQueryEntry) f64 {
        return @as(f64, @floatFromInt(self.duration_ns)) / 1000.0;
    }
};

/// Bounded circular buffer capturing slow (or all, when `threshold_us == 0`) queries.
pub const SlowQueryRecorder = struct {
    /// Default slow-query threshold: 10,000 µs (10 ms). Set to 0 to record every query.
    threshold_us: std.atomic.Value(u64) = .init(10_000),
    total_recorded: std.atomic.Value(u64) = .init(0),
    mutex: compat.Mutex = .{},
    next_id: u64 = 1,
    head: usize = 0,
    len: usize = 0,
    entries: [MAX_SLOW_QUERIES]SlowQueryEntry = [_]SlowQueryEntry{.{}} ** MAX_SLOW_QUERIES,

    pub fn setThresholdUs(self: *SlowQueryRecorder, threshold_us: u64) void {
        self.threshold_us.store(threshold_us, .monotonic);
    }

    pub fn getThresholdUs(self: *const SlowQueryRecorder) u64 {
        return self.threshold_us.load(.monotonic);
    }

    pub fn shouldRecord(self: *const SlowQueryRecorder, duration_ns: u64) bool {
        const thresh_us = self.threshold_us.load(.monotonic);
        return duration_ns >= thresh_us *| 1000;
    }

    pub fn record(
        self: *SlowQueryRecorder,
        cypher_text: []const u8,
        duration_ns: u64,
        rows_returned: u64,
        cache_hit: bool,
        writes: bool,
        failed: bool,
        error_stage: []const u8,
    ) void {
        if (!self.shouldRecord(duration_ns)) return;

        _ = self.total_recorded.fetchAdd(1, .monotonic);
        const now_ms: i64 = @intCast(compat.milliTimestamp());

        self.mutex.lock();
        defer self.mutex.unlock();

        const slot = &self.entries[self.head];
        slot.* = .{
            .id = self.next_id,
            .timestamp_ms = now_ms,
            .duration_ns = duration_ns,
            .rows_returned = rows_returned,
            .cache_hit = cache_hit,
            .writes = writes,
            .failed = failed,
        };
        self.next_id += 1;

        const copy_q = @min(cypher_text.len, MAX_SLOW_QUERY_TEXT);
        if (copy_q > 0) {
            @memcpy(slot.cypher_buf[0..copy_q], cypher_text[0..copy_q]);
        }
        slot.cypher_len = @intCast(copy_q);

        const copy_e = @min(error_stage.len, MAX_SLOW_QUERY_ERROR);
        if (copy_e > 0) {
            @memcpy(slot.error_buf[0..copy_e], error_stage[0..copy_e]);
        }
        slot.error_len = @intCast(copy_e);

        self.head = (self.head + 1) % MAX_SLOW_QUERIES;
        if (self.len < MAX_SLOW_QUERIES) {
            self.len += 1;
        }
    }

    pub fn clear(self: *SlowQueryRecorder) void {
        self.mutex.lock();
        defer self.mutex.unlock();
        self.head = 0;
        self.len = 0;
        self.total_recorded.store(0, .monotonic);
    }

    /// Copy recorded queries into `out` ordered newest-first. Returns number of entries copied.
    pub fn snapshotNewestFirst(self: *SlowQueryRecorder, out: *[MAX_SLOW_QUERIES]SlowQueryEntry) usize {
        self.mutex.lock();
        defer self.mutex.unlock();

        const count = self.len;
        var i: usize = 0;
        while (i < count) : (i += 1) {
            const idx = (self.head + MAX_SLOW_QUERIES - 1 - i) % MAX_SLOW_QUERIES;
            out[i] = self.entries[idx];
        }
        return count;
    }
};

/// Committed stream or changefeed consumer lag entry.
pub const ConsumerLagEntry = struct {
    stream: []u8,
    consumer: []u8,
    offset: u64,
    last_sequence: u64,
    lag: u64,

    pub fn deinit(self: *ConsumerLagEntry, allocator: Allocator) void {
        allocator.free(self.stream);
        allocator.free(self.consumer);
    }
};

/// Per-database telemetry state stored inline on `Database`.
pub const DatabaseMetrics = struct {
    opened_at_ms: i64 = 0,
    opened_at_ns: i128 = 0,

    // Live gauges
    active_readers: std.atomic.Value(u64) = .init(0),
    active_writers: std.atomic.Value(u64) = .init(0),

    // Query & retrieval counters
    queries_total: std.atomic.Value(u64) = .init(0),
    queries_read_total: std.atomic.Value(u64) = .init(0),
    queries_write_total: std.atomic.Value(u64) = .init(0),
    queries_failed_total: std.atomic.Value(u64) = .init(0),
    queries_prepared_total: std.atomic.Value(u64) = .init(0),
    vector_searches_total: std.atomic.Value(u64) = .init(0),
    fts_searches_total: std.atomic.Value(u64) = .init(0),
    ppr_runs_total: std.atomic.Value(u64) = .init(0),
    context_retrievals_total: std.atomic.Value(u64) = .init(0),

    // Transaction & storage lifecycle counters
    txns_begun_read_total: std.atomic.Value(u64) = .init(0),
    txns_begun_write_total: std.atomic.Value(u64) = .init(0),
    txns_committed_total: std.atomic.Value(u64) = .init(0),
    txns_aborted_total: std.atomic.Value(u64) = .init(0),
    txns_conflicted_total: std.atomic.Value(u64) = .init(0),
    checkpoints_total: std.atomic.Value(u64) = .init(0),
    checkpoint_pages_flushed_total: std.atomic.Value(u64) = .init(0),
    checkpoint_wal_truncations_total: std.atomic.Value(u64) = .init(0),
    backups_total: std.atomic.Value(u64) = .init(0),
    forks_total: std.atomic.Value(u64) = .init(0),

    // Operation latency histograms
    query_latency: LatencyHistogram = .{},
    commit_latency: LatencyHistogram = .{},
    checkpoint_latency: LatencyHistogram = .{},
    vector_search_latency: LatencyHistogram = .{},
    fts_search_latency: LatencyHistogram = .{},
    ppr_latency: LatencyHistogram = .{},
    context_latency: LatencyHistogram = .{},

    // Slow-query flight recorder
    slow_queries: SlowQueryRecorder = .{},

    pub fn initNow() DatabaseMetrics {
        return .{
            .opened_at_ms = @intCast(compat.milliTimestamp()),
            .opened_at_ns = compat.nanoTimestamp(),
        };
    }

    pub fn uptimeNs(self: *const DatabaseMetrics) u64 {
        const now = compat.nanoTimestamp();
        if (now <= self.opened_at_ns) return 0;
        return @intCast(now - self.opened_at_ns);
    }

    pub fn recordPpr(self: *DatabaseMetrics, duration_ns: u64) void {
        _ = self.ppr_runs_total.fetchAdd(1, .monotonic);
        self.ppr_latency.recordNs(duration_ns);
    }

    pub fn recordContextRetrieval(self: *DatabaseMetrics, duration_ns: u64) void {
        _ = self.context_retrievals_total.fetchAdd(1, .monotonic);
        self.context_latency.recordNs(duration_ns);
    }

    /// Reset cumulative counters, histograms, and recorded slow queries while preserving live gauges.
    pub fn resetCounters(self: *DatabaseMetrics) void {
        self.queries_total.store(0, .monotonic);
        self.queries_read_total.store(0, .monotonic);
        self.queries_write_total.store(0, .monotonic);
        self.queries_failed_total.store(0, .monotonic);
        self.queries_prepared_total.store(0, .monotonic);
        self.vector_searches_total.store(0, .monotonic);
        self.fts_searches_total.store(0, .monotonic);
        self.ppr_runs_total.store(0, .monotonic);
        self.context_retrievals_total.store(0, .monotonic);

        self.txns_begun_read_total.store(0, .monotonic);
        self.txns_begun_write_total.store(0, .monotonic);
        self.txns_committed_total.store(0, .monotonic);
        self.txns_aborted_total.store(0, .monotonic);
        self.txns_conflicted_total.store(0, .monotonic);
        self.checkpoints_total.store(0, .monotonic);
        self.checkpoint_pages_flushed_total.store(0, .monotonic);
        self.checkpoint_wal_truncations_total.store(0, .monotonic);
        self.backups_total.store(0, .monotonic);
        self.forks_total.store(0, .monotonic);

        self.query_latency.reset();
        self.commit_latency.reset();
        self.checkpoint_latency.reset();
        self.vector_search_latency.reset();
        self.fts_search_latency.reset();
        self.ppr_latency.reset();
        self.context_latency.reset();
        self.slow_queries.clear();
    }
};

/// Escape a label value for Prometheus text exposition (`\`, `"`, `\n`).
pub fn writePrometheusLabelValue(writer: anytype, raw: []const u8) !void {
    for (raw) |c| {
        switch (c) {
            '\\' => try writer.writeAll("\\\\"),
            '"' => try writer.writeAll("\\\""),
            '\n' => try writer.writeAll("\\n"),
            else => try writer.writeByte(c),
        }
    }
}

/// Emit a Prometheus `histogram` metric block (`_bucket`, `_sum`, `_count`) in seconds.
pub fn writePrometheusHistogram(
    writer: anytype,
    name: []const u8,
    help: []const u8,
    snap: *const HistogramSnapshot,
) !void {
    try writer.print("# HELP {s} {s}\n# TYPE {s} histogram\n", .{ name, help, name });
    var cumulative: u64 = 0;
    for (snap.buckets, 0..) |b_count, idx| {
        cumulative += b_count;
        try writer.print("{s}_bucket{{le=\"{s}\"}} {d}\n", .{
            name,
            PROMETHEUS_BUCKET_LABELS_SECONDS[idx],
            cumulative,
        });
    }
    const sum_seconds = @as(f64, @floatFromInt(snap.sum_ns)) / 1_000_000_000.0;
    try writer.print("{s}_sum {d:.9}\n{s}_count {d}\n", .{
        name,
        sum_seconds,
        name,
        snap.count,
    });
}

/// Write a `HistogramSnapshot` as a JSON object.
pub fn writeHistogramJson(writer: anytype, snap: *const HistogramSnapshot) !void {
    try writer.print(
        "{{\"count\":{d},\"sum_us\":{d:.3},\"avg_us\":{d:.3},\"p50_us\":{d:.3},\"p95_us\":{d:.3},\"p99_us\":{d:.3},\"max_us\":{d:.3},\"buckets\":[",
        .{
            snap.count,
            @as(f64, @floatFromInt(snap.sum_ns)) / 1000.0,
            snap.avg_us,
            snap.p50_us,
            snap.p95_us,
            snap.p99_us,
            snap.max_us,
        },
    );
    for (snap.buckets, 0..) |b, i| {
        if (i > 0) try writer.writeByte(',');
        try writer.print("{d}", .{b});
    }
    try writer.writeAll("]}");
}

test "latency histogram records quantiles and prometheus buckets" {
    var hist = LatencyHistogram{};
    hist.recordUs(4);
    hist.recordUs(12);
    hist.recordUs(48);
    hist.recordUs(120);
    hist.recordUs(1500);

    const snap = hist.snapshot();
    try std.testing.expectEqual(@as(u64, 5), snap.count);
    try std.testing.expect(snap.p50_us >= 25.0 and snap.p50_us <= 50.0);
    try std.testing.expect(snap.p95_us >= 500.0 and snap.p95_us <= 1500.0);
    try std.testing.expect(snap.p99_us <= snap.max_us);
    try std.testing.expectApproxEqAbs(@as(f64, 1500.0), snap.max_us, 0.01);

    var out: std.Io.Writer.Allocating = .init(std.testing.allocator);
    defer out.deinit();
    try writePrometheusHistogram(&out.writer, "lattice_query_duration_seconds", "Query execution latency in seconds.", &snap);
    try std.testing.expect(std.mem.indexOf(u8, out.written(), "lattice_query_duration_seconds_bucket{le=\"+Inf\"} 5") != null);
    try std.testing.expect(std.mem.indexOf(u8, out.written(), "lattice_query_duration_seconds_count 5") != null);

    hist.reset();
    try std.testing.expectEqual(@as(u64, 0), hist.snapshot().count);
}

test "slow query recorder ring buffer orders newest first and respects threshold" {
    var rec = SlowQueryRecorder{};
    rec.setThresholdUs(100);

    // Below threshold: ignored
    rec.record("MATCH (n) RETURN n", 50_000, 1, true, false, false, "");
    var buf: [MAX_SLOW_QUERIES]SlowQueryEntry = undefined;
    try std.testing.expectEqual(@as(usize, 0), rec.snapshotNewestFirst(&buf));

    // At/above threshold: recorded
    rec.record("MATCH (a) RETURN a", 150_000, 3, false, false, false, "");
    rec.record("CREATE (b:Test)", 420_000, 0, true, true, false, "");

    const n = rec.snapshotNewestFirst(&buf);
    try std.testing.expectEqual(@as(usize, 2), n);
    try std.testing.expectEqualStrings("CREATE (b:Test)", buf[0].cypher());
    try std.testing.expect(buf[0].writes);
    try std.testing.expectEqualStrings("MATCH (a) RETURN a", buf[1].cypher());
    try std.testing.expectEqual(@as(u64, 3), buf[1].rows_returned);

    rec.clear();
    try std.testing.expectEqual(@as(usize, 0), rec.snapshotNewestFirst(&buf));
}
