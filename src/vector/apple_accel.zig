//! Apple Silicon / Darwin Hardware Acceleration (Accelerate AMX + Metal GPU).
//!
//! Zero-header pure-Zig bindings to Apple's system `Accelerate.framework`
//! (`cblas_sgemm` dispatching to the AMX matrix coprocessor) and `Metal.framework`
//! (unified-memory `MTLBuffer` + runtime-compiled tiled `16x16` shared-memory
//! GPU linear/GELU compute shader). Compiles to clean no-op stubs on non-Darwin
//! targets so cross-platform code needs zero `#ifdef` clutter.

const std = @import("std");
const builtin = @import("builtin");
const Allocator = std.mem.Allocator;

pub const is_darwin = builtin.os.tag == .macos or builtin.os.tag == .ios;
pub const is_apple = is_darwin;

const CblasSgemmFn = *const fn (
    Order: c_int,
    TransA: c_int,
    TransB: c_int,
    M: c_int,
    N: c_int,
    K: c_int,
    alpha: f32,
    A: [*]const f32,
    lda: c_int,
    B: [*]const f32,
    ldb: c_int,
    beta: f32,
    C: [*]f32,
    ldc: c_int,
) callconv(.c) void;

const DynSyms = if (is_darwin) struct {
    const RTLD_LAZY: c_int = 0x1;
    const CblasRowMajor: c_int = 101;
    const CblasNoTrans: c_int = 111;
    const CblasTrans: c_int = 112;

    extern "c" fn dlopen(path: ?[*:0]const u8, mode: c_int) ?*anyopaque;
    extern "c" fn dlsym(handle: ?*anyopaque, symbol: [*:0]const u8) ?*anyopaque;

    var init_state: std.atomic.Value(u8) = .init(0);
    var sgemm: ?CblasSgemmFn = null;
    var mtl_create_device: ?*const fn () callconv(.c) ?*anyopaque = null;
    var fn_objc_getClass: ?*const fn ([*:0]const u8) callconv(.c) ?*anyopaque = null;
    var fn_sel_registerName: ?*const fn ([*:0]const u8) callconv(.c) ?*anyopaque = null;
    var fn_objc_msgSend: ?*const anyopaque = null;
    var fn_autoreleasePush: ?*const fn () callconv(.c) ?*anyopaque = null;
    var fn_autoreleasePop: ?*const fn (?*anyopaque) callconv(.c) void = null;

    fn ensureLoaded() void {
        if (init_state.load(.acquire) == 2) return;
        if (init_state.cmpxchgStrong(0, 1, .acq_rel, .acquire) == null) {
            if (dlopen("/System/Library/Frameworks/Accelerate.framework/Accelerate", RTLD_LAZY)) |acc_h| {
                if (dlsym(acc_h, "cblas_sgemm")) |sym| {
                    sgemm = @ptrCast(@alignCast(sym));
                }
            }
            _ = dlopen("/System/Library/Frameworks/Foundation.framework/Foundation", RTLD_LAZY);
            if (dlopen("/usr/lib/libobjc.A.dylib", RTLD_LAZY)) |objc_h| {
                if (dlsym(objc_h, "objc_getClass")) |s| fn_objc_getClass = @ptrCast(@alignCast(s));
                if (dlsym(objc_h, "sel_registerName")) |s| fn_sel_registerName = @ptrCast(@alignCast(s));
                if (dlsym(objc_h, "objc_msgSend")) |s| fn_objc_msgSend = s;
                if (dlsym(objc_h, "objc_autoreleasePoolPush")) |s| fn_autoreleasePush = @ptrCast(@alignCast(s));
                if (dlsym(objc_h, "objc_autoreleasePoolPop")) |s| fn_autoreleasePop = @ptrCast(@alignCast(s));
            }
            if (dlopen("/System/Library/Frameworks/Metal.framework/Metal", RTLD_LAZY)) |mtl_h| {
                if (dlsym(mtl_h, "MTLCreateSystemDefaultDevice")) |s| mtl_create_device = @ptrCast(@alignCast(s));
            }
            init_state.store(2, .release);
        } else {
            while (init_state.load(.acquire) != 2) {
                std.atomic.spinLoopHint();
            }
        }
    }

    fn metalRuntimeReady() bool {
        ensureLoaded();
        return mtl_create_device != null and
            fn_objc_getClass != null and
            fn_sel_registerName != null and
            fn_objc_msgSend != null and
            fn_autoreleasePush != null and
            fn_autoreleasePop != null;
    }
} else struct {};

pub fn accelerateAvailable() bool {
    if (!is_darwin) return false;
    DynSyms.ensureLoaded();
    return DynSyms.sgemm != null;
}

pub fn metalAvailable() bool {
    if (!is_darwin) return false;
    var ctx = MetalContext.tryInit() orelse return false;
    ctx.deinit();
    return true;
}

/// Compute `Y[M, N] = X[M, K] @ W[N, K]^T + bias[N]` (plus optional exact tanh GELU)
/// using Apple's Accelerate `cblas_sgemm` (AMX coprocessor on Apple Silicon).
pub fn accelerateLinearBias(
    x: []const f32,
    w: []const f32,
    bias: []const f32,
    y: []f32,
    m: usize,
    n: usize,
    k: usize,
    apply_gelu: bool,
) void {
    if (!is_darwin) unreachable;
    if (m == 0 or n == 0) return;
    DynSyms.ensureLoaded();
    const sgemm_fn = DynSyms.sgemm orelse unreachable;

    // Pre-fill each output row of Y with bias[0..n] so beta = 1.0 fuses `+ bias` inside sgemm!
    var row: usize = 0;
    while (row < m) : (row += 1) {
        @memcpy(y[row * n ..][0..n], bias[0..n]);
    }

    sgemm_fn(
        DynSyms.CblasRowMajor,
        DynSyms.CblasNoTrans,
        DynSyms.CblasTrans,
        @intCast(m),
        @intCast(n),
        @intCast(k),
        1.0,
        x.ptr,
        @intCast(k),
        w.ptr,
        @intCast(k),
        1.0,
        y.ptr,
        @intCast(n),
    );

    if (apply_gelu) {
        applyGeluInPlace(y[0 .. m * n]);
    }
}

pub fn applyGeluInPlace(slice: []f32) void {
    for (slice) |*v| {
        const x = v.*;
        const inner = 0.7978845608028654 * (x + 0.044715 * x * x * x);
        v.* = 0.5 * x * (1.0 + std.math.tanh(inner));
    }
}

// ============================================================================
// Metal Unified-Memory Buffer & Compute Pipeline
// ============================================================================

const objc = if (is_darwin) struct {
    const Id = ?*anyopaque;
    const Sel = ?*anyopaque;
    const Class = ?*anyopaque;

    const MTLSize = extern struct {
        width: usize,
        height: usize,
        depth: usize,
    };

    inline fn MTLCreateSystemDefaultDevice() Id {
        return DynSyms.mtl_create_device.?();
    }
    inline fn objc_getClass(name: [*:0]const u8) Class {
        return DynSyms.fn_objc_getClass.?(name);
    }
    inline fn sel_registerName(str: [*:0]const u8) Sel {
        return DynSyms.fn_sel_registerName.?(str);
    }
    inline fn objc_autoreleasePoolPush() ?*anyopaque {
        return DynSyms.fn_autoreleasePush.?();
    }
    inline fn objc_autoreleasePoolPop(pool: ?*anyopaque) void {
        DynSyms.fn_autoreleasePop.?(pool);
    }

    inline fn send0(comptime Ret: type, recv: Id, sel: Sel) Ret {
        const Fn = *const fn (Id, Sel) callconv(.c) Ret;
        const f: Fn = @ptrCast(@alignCast(DynSyms.fn_objc_msgSend.?));
        return f(recv, sel);
    }

    inline fn send1(comptime Ret: type, recv: Id, sel: Sel, a0: anytype) Ret {
        const Fn = *const fn (Id, Sel, @TypeOf(a0)) callconv(.c) Ret;
        const f: Fn = @ptrCast(@alignCast(DynSyms.fn_objc_msgSend.?));
        return f(recv, sel, a0);
    }

    inline fn send2(comptime Ret: type, recv: Id, sel: Sel, a0: anytype, a1: anytype) Ret {
        const Fn = *const fn (Id, Sel, @TypeOf(a0), @TypeOf(a1)) callconv(.c) Ret;
        const f: Fn = @ptrCast(@alignCast(DynSyms.fn_objc_msgSend.?));
        return f(recv, sel, a0, a1);
    }

    inline fn send3(comptime Ret: type, recv: Id, sel: Sel, a0: anytype, a1: anytype, a2: anytype) Ret {
        const Fn = *const fn (Id, Sel, @TypeOf(a0), @TypeOf(a1), @TypeOf(a2)) callconv(.c) Ret;
        const f: Fn = @ptrCast(@alignCast(DynSyms.fn_objc_msgSend.?));
        return f(recv, sel, a0, a1, a2);
    }
} else struct {};

const msl_kernel_source: [:0]const u8 =
    \\#include <metal_stdlib>
    \\using namespace metal;
    \\
    \\struct LinearParams {
    \\    uint M;
    \\    uint N;
    \\    uint K;
    \\    uint apply_gelu;
    \\};
    \\
    \\kernel void lattice_linear_bias(
    \\    device const float* X [[buffer(0)]],
    \\    device const float* W [[buffer(1)]],
    \\    device const float* bias [[buffer(2)]],
    \\    device float* Y [[buffer(3)]],
    \\    constant LinearParams& p [[buffer(4)]],
    \\    uint2 gid [[thread_position_in_grid]],
    \\    uint2 tid [[thread_position_in_threadgroup]]
    \\) {
    \\    threadgroup float tileX[16][16];
    \\    threadgroup float tileW[16][16];
    \\
    \\    const uint row = gid.y;
    \\    const uint col = gid.x;
    \\
    \\    float acc = 0.0f;
    \\    const uint numTiles = (p.K + 15u) >> 4;
    \\    for (uint t = 0u; t < numTiles; ++t) {
    \\        const uint kx = (t << 4) + tid.x;
    \\        const uint kw = (t << 4) + tid.y;
    \\        tileX[tid.y][tid.x] = (row < p.M && kx < p.K) ? X[row * p.K + kx] : 0.0f;
    \\        tileW[tid.y][tid.x] = (col < p.N && kw < p.K) ? W[col * p.K + kw] : 0.0f;
    \\        threadgroup_barrier(mem_flags::mem_threadgroup);
    \\
    \\        for (uint k = 0u; k < 16u; ++k) {
    \\            acc = fma(tileX[tid.y][k], tileW[k][tid.x], acc);
    \\        }
    \\        threadgroup_barrier(mem_flags::mem_threadgroup);
    \\    }
    \\
    \\    if (row < p.M && col < p.N) {
    \\        float v = acc + bias[col];
    \\        if (p.apply_gelu != 0u) {
    \\            const float c = 0.7978845608f * (v + 0.044715f * v * v * v);
    \\            v = 0.5f * v * (1.0f + precise::tanh(c));
    \\        }
    \\        Y[row * p.N + col] = v;
    \\    }
    \\}
;

pub const LinearParams = extern struct {
    M: u32,
    N: u32,
    K: u32,
    apply_gelu: u32,
};

/// Unified-memory `f32` buffer: when backed by Metal (`MTLResourceStorageModeShared`),
/// both CPU (Accelerate AMX / SIMD) and Metal GPU read and write `slice` zero-copy!
pub const SharedF32Buffer = struct {
    slice: []f32,
    mtl_buffer: ?*anyopaque = null,
    owns_heap: bool = false,

    pub fn alloc(allocator: Allocator, ctx: ?*const MetalContext, count: usize) !SharedF32Buffer {
        const elem_count = @max(count, 1);
        if (is_darwin) {
            if (ctx) |mctx| {
                if (mctx.allocSharedBuffer(elem_count * @sizeOf(f32))) |pair| {
                    const typed: [*]f32 = @ptrCast(@alignCast(pair.ptr));
                    return .{
                        .slice = typed[0..count],
                        .mtl_buffer = pair.buf,
                        .owns_heap = false,
                    };
                }
            }
        }
        const heap = try allocator.alloc(f32, count);
        return .{
            .slice = heap,
            .mtl_buffer = null,
            .owns_heap = true,
        };
    }

    pub fn deinit(self: *SharedF32Buffer, allocator: Allocator) void {
        if (is_darwin) {
            if (self.mtl_buffer) |buf| {
                const sel_release = objc.sel_registerName("release");
                objc.send0(void, buf, sel_release);
                self.mtl_buffer = null;
                self.slice = &.{};
                return;
            }
        }
        if (self.owns_heap) {
            allocator.free(self.slice);
            self.owns_heap = false;
            self.slice = &.{};
        }
    }
};

pub const MetalLinearOp = struct {
    x_buf: *const SharedF32Buffer,
    x_offset_floats: usize = 0,
    w_buf: *const SharedF32Buffer,
    bias_buf: *const SharedF32Buffer,
    y_buf: *SharedF32Buffer,
    y_offset_floats: usize = 0,
    m: usize,
    n: usize,
    k: usize,
    apply_gelu: bool = false,
};

pub const MetalContext = struct {
    device: ?*anyopaque = null,
    queue: ?*anyopaque = null,
    pipeline: ?*anyopaque = null,

    // Cached Objective-C selectors for zero-lookup hot path
    sel_new_buffer: ?*anyopaque = null,
    sel_contents: ?*anyopaque = null,
    sel_command_buffer: ?*anyopaque = null,
    sel_compute_encoder: ?*anyopaque = null,
    sel_set_pipeline: ?*anyopaque = null,
    sel_set_buffer: ?*anyopaque = null,
    sel_set_bytes: ?*anyopaque = null,
    sel_dispatch_groups: ?*anyopaque = null,
    sel_end_encoding: ?*anyopaque = null,
    sel_commit: ?*anyopaque = null,
    sel_wait_completed: ?*anyopaque = null,
    sel_status: ?*anyopaque = null,
    sel_release: ?*anyopaque = null,

    pub fn tryInit() ?MetalContext {
        if (!is_darwin) return null;
        if (!DynSyms.metalRuntimeReady()) return null;

        const pool = objc.objc_autoreleasePoolPush();
        defer objc.objc_autoreleasePoolPop(pool);

        const device = objc.MTLCreateSystemDefaultDevice() orelse return null;
        const sel_release = objc.sel_registerName("release");
        errdefer objc.send0(void, device, sel_release);

        const sel_new_queue = objc.sel_registerName("newCommandQueue");
        const queue = objc.send0(objc.Id, device, sel_new_queue) orelse {
            objc.send0(void, device, sel_release);
            return null;
        };

        const ns_string_cls = objc.objc_getClass("NSString") orelse {
            objc.send0(void, queue, sel_release);
            objc.send0(void, device, sel_release);
            return null;
        };
        const sel_utf8 = objc.sel_registerName("stringWithUTF8String:");
        const src_str = objc.send1(objc.Id, ns_string_cls, sel_utf8, msl_kernel_source.ptr) orelse {
            objc.send0(void, queue, sel_release);
            objc.send0(void, device, sel_release);
            return null;
        };

        var err_obj: objc.Id = null;
        const sel_new_lib = objc.sel_registerName("newLibraryWithSource:options:error:");
        const library = objc.send3(objc.Id, device, sel_new_lib, src_str, @as(objc.Id, null), &err_obj) orelse {
            objc.send0(void, queue, sel_release);
            objc.send0(void, device, sel_release);
            return null;
        };
        defer objc.send0(void, library, sel_release);

        const fn_str = objc.send1(objc.Id, ns_string_cls, sel_utf8, @as([*:0]const u8, "lattice_linear_bias")) orelse {
            objc.send0(void, queue, sel_release);
            objc.send0(void, device, sel_release);
            return null;
        };
        const sel_new_fn = objc.sel_registerName("newFunctionWithName:");
        const mtl_fn = objc.send1(objc.Id, library, sel_new_fn, fn_str) orelse {
            objc.send0(void, queue, sel_release);
            objc.send0(void, device, sel_release);
            return null;
        };
        defer objc.send0(void, mtl_fn, sel_release);

        var pipe_err: objc.Id = null;
        const sel_new_pipe = objc.sel_registerName("newComputePipelineStateWithFunction:error:");
        const pipeline = objc.send2(objc.Id, device, sel_new_pipe, mtl_fn, &pipe_err) orelse {
            objc.send0(void, queue, sel_release);
            objc.send0(void, device, sel_release);
            return null;
        };

        return .{
            .device = device,
            .queue = queue,
            .pipeline = pipeline,
            .sel_new_buffer = objc.sel_registerName("newBufferWithLength:options:"),
            .sel_contents = objc.sel_registerName("contents"),
            .sel_command_buffer = objc.sel_registerName("commandBuffer"),
            .sel_compute_encoder = objc.sel_registerName("computeCommandEncoder"),
            .sel_set_pipeline = objc.sel_registerName("setComputePipelineState:"),
            .sel_set_buffer = objc.sel_registerName("setBuffer:offset:atIndex:"),
            .sel_set_bytes = objc.sel_registerName("setBytes:length:atIndex:"),
            .sel_dispatch_groups = objc.sel_registerName("dispatchThreadgroups:threadsPerThreadgroup:"),
            .sel_end_encoding = objc.sel_registerName("endEncoding"),
            .sel_commit = objc.sel_registerName("commit"),
            .sel_wait_completed = objc.sel_registerName("waitUntilCompleted"),
            .sel_status = objc.sel_registerName("status"),
            .sel_release = sel_release,
        };
    }

    pub fn deinit(self: *MetalContext) void {
        if (!is_darwin) return;
        if (self.pipeline) |p| objc.send0(void, p, self.sel_release);
        if (self.queue) |q| objc.send0(void, q, self.sel_release);
        if (self.device) |d| objc.send0(void, d, self.sel_release);
        self.* = .{};
    }

    fn allocSharedBuffer(self: *const MetalContext, byte_len: usize) ?struct { buf: *anyopaque, ptr: *anyopaque } {
        if (!is_darwin) return null;
        const dev = self.device orelse return null;
        // MTLResourceStorageModeShared == 0
        const buf = objc.send2(objc.Id, dev, self.sel_new_buffer, byte_len, @as(usize, 0)) orelse return null;
        const ptr = objc.send0(?*anyopaque, buf, self.sel_contents) orelse {
            objc.send0(void, buf, self.sel_release);
            return null;
        };
        return .{ .buf = buf, .ptr = ptr };
    }

    /// Encode and execute one or more linear (+ bias + optional GELU) operations
    /// in a single Metal GPU command buffer submission. Returns `true` on GPU completion.
    pub fn runLinearOps(self: *const MetalContext, ops: []const MetalLinearOp) bool {
        if (!is_darwin) return false;
        if (ops.len == 0) return true;
        for (ops) |op| {
            if (op.x_buf.mtl_buffer == null or op.w_buf.mtl_buffer == null or
                op.bias_buf.mtl_buffer == null or op.y_buf.mtl_buffer == null)
            {
                return false;
            }
        }

        const pool = objc.objc_autoreleasePoolPush();
        defer objc.objc_autoreleasePoolPop(pool);

        const cmd_buf = objc.send0(objc.Id, self.queue, self.sel_command_buffer) orelse return false;
        const encoder = objc.send0(objc.Id, cmd_buf, self.sel_compute_encoder) orelse return false;

        objc.send1(void, encoder, self.sel_set_pipeline, self.pipeline);

        const threads_per_group = objc.MTLSize{ .width = 16, .height = 16, .depth = 1 };

        for (ops) |op| {
            if (op.m == 0 or op.n == 0) continue;
            const params = LinearParams{
                .M = @intCast(op.m),
                .N = @intCast(op.n),
                .K = @intCast(op.k),
                .apply_gelu = if (op.apply_gelu) 1 else 0,
            };

            objc.send3(void, encoder, self.sel_set_buffer, op.x_buf.mtl_buffer, op.x_offset_floats * @sizeOf(f32), @as(usize, 0));
            objc.send3(void, encoder, self.sel_set_buffer, op.w_buf.mtl_buffer, @as(usize, 0), @as(usize, 1));
            objc.send3(void, encoder, self.sel_set_buffer, op.bias_buf.mtl_buffer, @as(usize, 0), @as(usize, 2));
            objc.send3(void, encoder, self.sel_set_buffer, op.y_buf.mtl_buffer, op.y_offset_floats * @sizeOf(f32), @as(usize, 3));
            objc.send3(void, encoder, self.sel_set_bytes, @as(*const anyopaque, @ptrCast(&params)), @as(usize, @sizeOf(LinearParams)), @as(usize, 4));

            const groups = objc.MTLSize{
                .width = (op.n + 15) / 16,
                .height = (op.m + 15) / 16,
                .depth = 1,
            };
            objc.send2(void, encoder, self.sel_dispatch_groups, groups, threads_per_group);
        }

        objc.send0(void, encoder, self.sel_end_encoding);
        objc.send0(void, cmd_buf, self.sel_commit);
        objc.send0(void, cmd_buf, self.sel_wait_completed);

        // MTLCommandBufferStatusCompleted == 4
        const status = objc.send0(usize, cmd_buf, self.sel_status);
        return status == 4;
    }
};
