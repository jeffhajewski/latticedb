const std = @import("std");
const version = "0.25.0";

fn linkPlatformAccel(mod: *std.Build.Module) void {
    // Darwin Accelerate AMX & Metal GPU symbols are resolved dynamically at
    // runtime via `dlopen`/`dlsym` from the macOS/iOS dyld shared cache, so
    // static, shared, and cross-compiled targets require zero extra framework flags.
    _ = mod;
}

fn pathExists(b: *std.Build, sub_path: []const u8) bool {
    if (@hasField(@TypeOf(b.graph.*), "io")) {
        b.build_root.handle.access(b.graph.io, sub_path, .{}) catch return false;
        return true;
    } else {
        b.build_root.handle.access(sub_path, .{}) catch return false;
        return true;
    }
}

pub fn build(b: *std.Build) void {
    const target = b.standardTargetOptions(.{});
    const optimize = b.standardOptimizeOption(.{});
    const test_filters = b.option([]const []const u8, "test-filter", "Skip tests that do not match any filter") orelse &.{};
    const compat_module = b.createModule(.{
        .root_source_file = b.path("src/compat.zig"),
        .target = target,
        .optimize = optimize,
    });

    // Create the main library module — exposed publicly via b.addModule so
    // sibling Zig packages can consume it as `dep.module("lattice")` without
    // going through the C ABI header.
    const lib_module = b.addModule("lattice", .{
        .root_source_file = b.path("src/main.zig"),
        .target = target,
        .optimize = optimize,
    });

    // Add self-import so internal files can use @import("lattice")
    lib_module.addImport("lattice", lib_module);
    lib_module.addImport("compat", compat_module);
    lib_module.link_libc = true;
    linkPlatformAccel(lib_module);

    // Core static library
    const lib = b.addLibrary(.{
        .name = "lattice",
        .root_module = lib_module,
        .linkage = .static,
    });

    // Shared library module (for Python/FFI bindings)
    // For macOS, set minimum deployment target for compatibility with node-gyp
    var shared_target = target;
    if (target.result.os.tag == .macos) {
        var query = target.query;
        query.os_version_min = .{ .semver = .{ .major = 11, .minor = 0, .patch = 0 } };
        shared_target = b.resolveTargetQuery(query);
    }

    const shared_lib_module = b.createModule(.{
        .root_source_file = b.path("src/main.zig"),
        .target = shared_target,
        .optimize = optimize,
    });
    shared_lib_module.addImport("lattice", shared_lib_module);
    shared_lib_module.addImport("compat", compat_module);
    shared_lib_module.link_libc = true;
    linkPlatformAccel(shared_lib_module);

    // Shared library — link libc for proper TLS and dlopen() compatibility on Linux
    const shared_lib = b.addLibrary(.{
        .name = "lattice",
        .root_module = shared_lib_module,
        .linkage = .dynamic,
    });

    // Self-contained JNI shared library (embeds core Zig engine + lattice_jni.c
    // into a single native binary per OS/arch for zero-config Maven/Gradle JARs).
    // Guarded for `zig fetch` package consumers whose pruned tarball contains
    // only `build.zig.zon` `.paths` (`src`, `include`, `build.zig`, `LICENSE`).
    const jni_lib: ?*std.Build.Step.Compile = if (pathExists(b, "bindings/java/native/lattice_jni.c")) blk: {
        const jni_lib_module = b.createModule(.{
            .root_source_file = b.path("src/main.zig"),
            .target = shared_target,
            .optimize = optimize,
        });
        jni_lib_module.addImport("lattice", jni_lib_module);
        jni_lib_module.addImport("compat", compat_module);
        jni_lib_module.link_libc = true;
        jni_lib_module.addIncludePath(b.path("include"));
        jni_lib_module.addIncludePath(b.path("bindings/java/native/include"));
        jni_lib_module.addCSourceFile(.{
            .file = b.path("bindings/java/native/lattice_jni.c"),
            .flags = &.{ "-std=c11", "-O2", "-Wall" },
        });
        if (optimize != .Debug) {
            jni_lib_module.strip = true;
        }
        if (optimize == .ReleaseSmall) {
            jni_lib_module.unwind_tables = .none;
            jni_lib_module.omit_frame_pointer = true;
        }
        linkPlatformAccel(jni_lib_module);

        break :blk b.addLibrary(.{
            .name = "lattice_jni",
            .root_module = jni_lib_module,
            .linkage = .dynamic,
        });
    } else null;

    // CLI module - thin executable wrapper calling lattice.cli.runWithInit
    const cli_module = b.createModule(.{
        .root_source_file = b.path("src/cli/entry.zig"),
        .target = target,
        .optimize = optimize,
        .imports = &.{
            .{ .name = "lattice", .module = lib_module },
        },
    });
    cli_module.addImport("compat", compat_module);
    linkPlatformAccel(cli_module);

    // CLI executable
    const cli = b.addExecutable(.{
        .name = "lattice",
        .root_module = cli_module,
    });
    cli_module.linkLibrary(lib);

    // Unit test module - imports the library module when `tests/unit` is present
    const run_unit_tests: ?*std.Build.Step.Run = if (pathExists(b, "tests/unit/main.zig")) blk: {
        const unit_test_module = b.createModule(.{
            .root_source_file = b.path("tests/unit/main.zig"),
            .target = target,
            .optimize = optimize,
            .imports = &.{
                .{ .name = "lattice", .module = lib_module },
            },
        });
        unit_test_module.addImport("compat", compat_module);
        unit_test_module.link_libc = true;
        linkPlatformAccel(unit_test_module);

        const unit_tests = b.addTest(.{
            .root_module = unit_test_module,
            .filters = test_filters,
        });
        break :blk b.addRunArtifact(unit_tests);
    } else null;

    // Library test module
    const lib_test_module = b.createModule(.{
        .root_source_file = b.path("src/main.zig"),
        .target = target,
        .optimize = optimize,
    });

    // Add self-import for tests
    lib_test_module.addImport("lattice", lib_test_module);
    lib_test_module.addImport("compat", compat_module);
    lib_test_module.link_libc = true;
    linkPlatformAccel(lib_test_module);

    // Library tests (tests within src/, including src/cli/ imported via src/main.zig)
    const lib_tests = b.addTest(.{
        .root_module = lib_test_module,
        .filters = test_filters,
    });
    const run_lib_tests = b.addRunArtifact(lib_tests);

    // ReleaseSmall: strip symbols, disable unwind tables, omit frame pointers
    if (optimize == .ReleaseSmall) {
        for ([_]*std.Build.Module{ lib_module, shared_lib_module, cli_module }) |mod| {
            mod.strip = true;
            mod.unwind_tables = .none;
            mod.omit_frame_pointer = true;
        }
    }

    // Install artifacts
    b.installArtifact(lib);
    b.installArtifact(shared_lib);
    b.installArtifact(cli);

    const install_header = b.addInstallHeaderFile(b.path("include/lattice.h"), "lattice.h");
    b.getInstallStep().dependOn(&install_header.step);

    const pkg_config_libs = switch (target.result.os.tag) {
        .linux, .macos => "-L${libdir} -llattice -Wl,-rpath,${libdir}",
        else => "-L${libdir} -llattice",
    };
    const pkg_config_contents = b.fmt(
        \\prefix=${{pcfiledir}}/../..
        \\exec_prefix=${{prefix}}
        \\libdir=${{exec_prefix}}/lib
        \\includedir=${{prefix}}/include
        \\
        \\Name: lattice
        \\Description: Embedded knowledge graph database for AI and RAG applications
        \\Version: {s}
        \\Libs: {s}
        \\Cflags: -I${{includedir}}
        \\
    , .{ version, pkg_config_libs });
    const write_files = b.addWriteFiles();
    const lattice_pc = write_files.add("lattice.pc", pkg_config_contents);
    const install_pkg_config = b.addInstallLibFile(lattice_pc, "pkgconfig/lattice.pc");
    b.getInstallStep().dependOn(&install_pkg_config.step);

    // Build steps
    const lib_step = b.step("lib", "Build static library only");
    const install_lib = b.addInstallArtifact(lib, .{});
    lib_step.dependOn(&install_lib.step);
    lib_step.dependOn(&install_header.step);

    const shared_step = b.step("shared", "Build shared library (for Python bindings)");
    const install_shared = b.addInstallArtifact(shared_lib, .{});
    shared_step.dependOn(&install_shared.step);
    shared_step.dependOn(&install_header.step);
    shared_step.dependOn(&install_pkg_config.step);

    if (jni_lib) |jni| {
        const jni_step = b.step("jni", "Build self-contained JNI shared library (for Java bindings)");
        const install_jni = b.addInstallArtifact(jni, .{});
        jni_step.dependOn(&install_jni.step);
    }

    const cli_step = b.step("cli", "Build CLI executable only");
    const install_cli = b.addInstallArtifact(cli, .{});
    cli_step.dependOn(&install_cli.step);

    const test_step = b.step("test", "Run unit tests");
    if (run_unit_tests) |unit_run| {
        test_step.dependOn(&unit_run.step);
    }
    test_step.dependOn(&run_lib_tests.step);

    if (pathExists(b, "tests/integration/main.zig")) {
        // Integration test module - imports the library module
        const integration_test_module = b.createModule(.{
            .root_source_file = b.path("tests/integration/main.zig"),
            .target = target,
            .optimize = optimize,
            .imports = &.{
                .{ .name = "lattice", .module = lib_module },
            },
        });
        integration_test_module.addImport("compat", compat_module);
        integration_test_module.link_libc = true;
        linkPlatformAccel(integration_test_module);

        // The CLI tests run the built binary, so they are handed its path.
        const integration_options = b.addOptions();
        integration_options.addOptionPath("cli_path", cli.getEmittedBin());
        integration_test_module.addOptions("build_options", integration_options);

        // Integration tests
        const integration_tests = b.addTest(.{
            .root_module = integration_test_module,
            .filters = test_filters,
        });
        const run_integration_tests = b.addRunArtifact(integration_tests);

        const integration_test_step = b.step("integration-test", "Run integration tests");
        integration_test_step.dependOn(&run_integration_tests.step);
    }

    if (pathExists(b, "tests/rdf/w3c_runner.zig")) {
        // The W3C Turtle and N-Triples suites, run against a checkout of
        // github.com/w3c/rdf-tests named on the command line. Not part of `test`:
        // the suite is not in this repository.
        const rdf_syntax_module = b.createModule(.{
            .root_source_file = b.path("src/cli/rdf/syntax.zig"),
            .target = target,
            .optimize = optimize,
        });
        const rdf_w3c_module = b.createModule(.{
            .root_source_file = b.path("tests/rdf/w3c_runner.zig"),
            .target = target,
            .optimize = optimize,
            .imports = &.{
                .{ .name = "rdf_syntax", .module = rdf_syntax_module },
                .{ .name = "compat", .module = compat_module },
            },
        });
        rdf_w3c_module.link_libc = true;
        const rdf_w3c = b.addExecutable(.{ .name = "rdf-w3c", .root_module = rdf_w3c_module });
        const run_rdf_w3c = b.addRunArtifact(rdf_w3c);
        if (b.args) |args| run_rdf_w3c.addArgs(args);
        const rdf_w3c_step = b.step("rdf-w3c", "Run the W3C Turtle and N-Triples suites: zig build rdf-w3c -- <rdf-tests checkout>");
        rdf_w3c_step.dependOn(&run_rdf_w3c.step);
    }

    if (pathExists(b, "tests/crash/main.zig")) {
        // Crash test module - imports the library module
        const crash_test_module = b.createModule(.{
            .root_source_file = b.path("tests/crash/main.zig"),
            .target = target,
            .optimize = optimize,
            .imports = &.{
                .{ .name = "lattice", .module = lib_module },
            },
        });
        crash_test_module.addImport("compat", compat_module);
        crash_test_module.link_libc = true;
        linkPlatformAccel(crash_test_module);

        // Crash tests
        const crash_tests = b.addTest(.{
            .root_module = crash_test_module,
            .filters = test_filters,
        });
        const run_crash_tests = b.addRunArtifact(crash_tests);

        const crash_test_step = b.step("crash-test", "Run crash recovery tests");
        crash_test_step.dependOn(&run_crash_tests.step);
    }

    if (pathExists(b, "tests/benchmark/main.zig")) {
        // The library as a benchmark must measure it.
        //
        // The benchmark modules pin themselves to ReleaseFast, but they import the
        // shared `lib_module`, which follows -Doptimize and therefore defaults to
        // Debug. So `zig build benchmark` compiled optimised benchmark code against
        // an unoptimised database and called the result a performance figure. That
        // is what benchmark.yml runs.
        //
        // A separate module pinned to ReleaseFast means a benchmark measures release
        // code whatever the command line says, and cannot silently drift again.
        const bench_lib_module = b.createModule(.{
            .root_source_file = b.path("src/main.zig"),
            .target = target,
            .optimize = .ReleaseFast,
        });
        bench_lib_module.addImport("lattice", bench_lib_module);
        bench_lib_module.addImport("compat", compat_module);
        bench_lib_module.link_libc = true;
        linkPlatformAccel(bench_lib_module);

        // Benchmark module - imports the library module
        const bench_module = b.createModule(.{
            .root_source_file = b.path("tests/benchmark/main.zig"),
            .target = target,
            .optimize = .ReleaseFast, // Always optimize benchmarks
            .imports = &.{
                .{ .name = "lattice", .module = bench_lib_module },
            },
        });
        bench_module.addImport("compat", compat_module);

        // Benchmark executable
        const bench_exe = b.addExecutable(.{
            .name = "lattice-bench",
            .root_module = bench_module,
        });
        bench_module.linkLibrary(lib);

        const run_bench = b.addRunArtifact(bench_exe);
        run_bench.step.dependOn(&bench_exe.step);

        const bench_step = b.step("benchmark", "Run internal-path micro-benchmarks (developer use; published figures come from capi-benchmark)");
        bench_step.dependOn(&run_bench.step);

        // Stress test module
        const stress_module = b.createModule(.{
            .root_source_file = b.path("tests/benchmark/stress_test.zig"),
            .target = target,
            .optimize = .ReleaseFast,
            .imports = &.{
                .{ .name = "lattice", .module = bench_lib_module },
            },
        });
        stress_module.addImport("compat", compat_module);

        // Stress test executable
        const stress_exe = b.addExecutable(.{
            .name = "lattice-stress",
            .root_module = stress_module,
        });
        stress_module.linkLibrary(lib);

        const run_stress = b.addRunArtifact(stress_exe);
        run_stress.step.dependOn(&stress_exe.step);

        const stress_step = b.step("stress", "Run stress tests to find performance limits");
        stress_step.dependOn(&run_stress.step);

        // FTS indexing benchmark module
        const fts_bench_module = b.createModule(.{
            .root_source_file = b.path("tests/benchmark/fts_index_benchmark.zig"),
            .target = target,
            .optimize = .ReleaseFast,
            .imports = &.{
                .{ .name = "lattice", .module = bench_lib_module },
            },
        });
        fts_bench_module.addImport("compat", compat_module);

        const fts_bench_exe = b.addExecutable(.{
            .name = "fts-benchmark",
            .root_module = fts_bench_module,
        });
        fts_bench_module.linkLibrary(lib);

        const run_fts_bench = b.addRunArtifact(fts_bench_exe);
        run_fts_bench.step.dependOn(&fts_bench_exe.step);
        if (b.args) |args| {
            run_fts_bench.addArgs(args);
        }

        const fts_bench_step = b.step("fts-benchmark", "Run repeated-term FTS indexing benchmarks");
        fts_bench_step.dependOn(&run_fts_bench.step);

        // Vector benchmark module
        const vector_bench_module = b.createModule(.{
            .root_source_file = b.path("tests/benchmark/vector_benchmark.zig"),
            .target = target,
            .optimize = .ReleaseFast,
            .imports = &.{
                .{ .name = "lattice", .module = bench_lib_module },
            },
        });
        vector_bench_module.addImport("compat", compat_module);

        const vector_bench_exe = b.addExecutable(.{
            .name = "vector-benchmark",
            .root_module = vector_bench_module,
        });
        vector_bench_module.linkLibrary(lib);

        const run_vector_bench = b.addRunArtifact(vector_bench_exe);
        run_vector_bench.step.dependOn(&vector_bench_exe.step);
        if (b.args) |args| {
            run_vector_bench.addArgs(args);
        }

        const vector_bench_step = b.step("vector-benchmark", "Run HNSW index benchmarks without the database around it (developer use; see capi-benchmark)");
        vector_bench_step.dependOn(&run_vector_bench.step);

        // Storage-core micro-benchmarks (checksums, page allocation, B+Tree)
        const storage_bench_module = b.createModule(.{
            .root_source_file = b.path("tests/benchmark/storage_benchmark.zig"),
            .target = target,
            .optimize = .ReleaseFast,
            .imports = &.{
                .{ .name = "lattice", .module = bench_lib_module },
            },
        });
        storage_bench_module.addImport("compat", compat_module);
        storage_bench_module.link_libc = true;

        const storage_bench_exe = b.addExecutable(.{
            .name = "storage-benchmark",
            .root_module = storage_bench_module,
        });

        const run_storage_bench = b.addRunArtifact(storage_bench_exe);
        const storage_bench_step = b.step("storage-benchmark", "Run storage-core micro-benchmarks");
        storage_bench_step.dependOn(&run_storage_bench.step);

        // Space report: where a database file's bytes go, tree by tree.
        const space_report_module = b.createModule(.{
            .root_source_file = b.path("tests/benchmark/space_report.zig"),
            .target = target,
            .optimize = .ReleaseFast,
            .imports = &.{
                .{ .name = "lattice", .module = bench_lib_module },
            },
        });
        space_report_module.addImport("compat", compat_module);
        space_report_module.link_libc = true;

        const space_report_exe = b.addExecutable(.{
            .name = "space-report",
            .root_module = space_report_module,
        });

        const run_space_report = b.addRunArtifact(space_report_exe);
        if (b.args) |args| {
            run_space_report.addArgs(args);
        }
        const space_report_step = b.step("space-report", "Report each B+Tree's pages and fill: zig build space-report -- <db>");
        space_report_step.dependOn(&run_space_report.step);

        // Generic Spans & Blobs go/no-go benchmark (Variant A inline vs Variant B split)
        const span_bench_module = b.createModule(.{
            .root_source_file = b.path("tests/benchmark/span_blob_benchmark.zig"),
            .target = target,
            .optimize = .ReleaseFast,
            .imports = &.{
                .{ .name = "lattice", .module = bench_lib_module },
            },
        });
        span_bench_module.addImport("compat", compat_module);
        span_bench_module.link_libc = true;

        const span_bench_exe = b.addExecutable(.{
            .name = "span-benchmark",
            .root_module = span_bench_module,
        });

        const run_span_bench = b.addRunArtifact(span_bench_exe);
        if (b.args) |args| {
            run_span_bench.addArgs(args);
        }
        const span_bench_step = b.step("span-benchmark", "Run generic Spans & Blobs Variant A vs B go/no-go benchmarks");
        span_bench_step.dependOn(&run_span_bench.step);

        // SQLite comparison benchmark module
        const sqlite_bench_module = b.createModule(.{
            .root_source_file = b.path("tests/benchmark/sqlite_comparison.zig"),
            .target = target,
            .optimize = .ReleaseFast,
            .imports = &.{
                .{ .name = "lattice", .module = bench_lib_module },
            },
        });
        sqlite_bench_module.addImport("compat", compat_module);

        // SQLite comparison benchmark executable
        const sqlite_bench_exe = b.addExecutable(.{
            .name = "sqlite-benchmark",
            .root_module = sqlite_bench_module,
        });
        sqlite_bench_module.linkLibrary(lib);
        sqlite_bench_module.linkSystemLibrary("sqlite3", .{});

        const run_sqlite_bench = b.addRunArtifact(sqlite_bench_exe);
        run_sqlite_bench.step.dependOn(&sqlite_bench_exe.step);

        const sqlite_bench_step = b.step("sqlite-benchmark", "Run in-process traversal vs SQLite, log off, adjacency cache (developer use; not the published comparison, see capi-benchmark)");
        sqlite_bench_step.dependOn(&run_sqlite_bench.step);

        // Graph DFS benchmark module
        const graph_bench_module = b.createModule(.{
            .root_source_file = b.path("tests/benchmark/graph_dfs_benchmark.zig"),
            .target = target,
            .optimize = .ReleaseFast,
            .imports = &.{
                .{ .name = "lattice", .module = bench_lib_module },
            },
        });
        graph_bench_module.addImport("compat", compat_module);

        const graph_bench_exe = b.addExecutable(.{
            .name = "graph-benchmark",
            .root_module = graph_bench_module,
        });
        graph_bench_module.linkLibrary(lib);
        graph_bench_module.linkSystemLibrary("sqlite3", .{});

        const run_graph_bench = b.addRunArtifact(graph_bench_exe);
        run_graph_bench.step.dependOn(&graph_bench_exe.step);
        if (b.args) |args| {
            run_graph_bench.addArgs(args);
        }

        const graph_bench_step = b.step("graph-benchmark", "Run in-process DFS over the adjacency cache vs SQLite (developer use; queries never use the cache, see capi-benchmark)");
        graph_bench_step.dependOn(&run_graph_bench.step);

        // Public-API benchmark: the program behind the published performance
        // tables. It is C against include/lattice.h and a ReleaseFast liblattice,
        // so it measures what an application or a binding gets, with the default
        // options; the steps above call internal Zig paths. The Python driver runs
        // each workload in fresh processes and reports medians and spreads.
        const capi_bench_lib = b.addLibrary(.{
            .name = "lattice-capi-bench",
            .root_module = bench_lib_module,
            .linkage = .static,
        });
        const capi_bench_module = b.createModule(.{
            .target = target,
            .optimize = .ReleaseFast,
            .link_libc = true,
        });
        capi_bench_module.addCSourceFile(.{
            .file = b.path("tests/benchmark/capi_bench.c"),
            .flags = &.{ "-std=gnu11", "-O2" },
        });
        capi_bench_module.addIncludePath(b.path("include"));
        capi_bench_module.linkLibrary(capi_bench_lib);
        capi_bench_module.linkSystemLibrary("sqlite3", .{});
        const capi_bench_exe = b.addExecutable(.{
            .name = "capi-bench",
            .root_module = capi_bench_module,
        });
        // Installed (zig-out/bin/capi-bench) by this step only, so one workload
        // can be run by hand; the default install does not build it.
        const install_capi_bench = b.addInstallArtifact(capi_bench_exe, .{});
        const run_capi_bench = b.addSystemCommand(&.{"python3"});
        run_capi_bench.step.dependOn(&install_capi_bench.step);
        run_capi_bench.addFileArg(b.path("tests/benchmark/capi_bench.py"));
        run_capi_bench.addArg("--bin");
        run_capi_bench.addArtifactArg(capi_bench_exe);
        run_capi_bench.has_side_effects = true;
        if (b.args) |args| {
            run_capi_bench.addArgs(args);
        }
        const capi_bench_step = b.step("capi-benchmark", "Run the public C API benchmarks behind the published tables (see book/src/performance/benchmarks.md)");
        capi_bench_step.dependOn(&run_capi_bench.step);

        // Native C11 + F_NOCACHE SQLite 3 vs LatticeDB Spans+Blobs head-to-head benchmark (Paper 1 ATC '27)
        const atc27_sqlite_module = b.createModule(.{
            .target = target,
            .optimize = .ReleaseFast,
            .link_libc = true,
        });
        atc27_sqlite_module.addCSourceFile(.{
            .file = b.path("tests/benchmark/paper_evals/01_atc27_storage/native_sqlite_nocache_bench.c"),
            .flags = &.{ "-std=gnu11", "-O2" },
        });
        atc27_sqlite_module.addIncludePath(b.path("include"));
        atc27_sqlite_module.linkLibrary(capi_bench_lib);
        atc27_sqlite_module.linkSystemLibrary("sqlite3", .{});
        const atc27_sqlite_exe = b.addExecutable(.{
            .name = "atc27-sqlite-nocache-bench",
            .root_module = atc27_sqlite_module,
        });
        const run_atc27_sqlite = b.addRunArtifact(atc27_sqlite_exe);
        if (b.args) |args| {
            run_atc27_sqlite.addArgs(args);
        }
        const atc27_sqlite_step = b.step("atc27-sqlite-bench", "Run native C11 F_NOCACHE LatticeDB Spans vs SQLite 3 benchmark");
        atc27_sqlite_step.dependOn(&run_atc27_sqlite.step);

        const atc27_vlog_module = b.createModule(.{
            .target = target,
            .optimize = .ReleaseFast,
            .link_libc = true,
        });
        atc27_vlog_module.addCSourceFile(.{
            .file = b.path("tests/benchmark/paper_evals/01_atc27_storage/wisckey_vlog_vs_span_bench.c"),
            .flags = &.{ "-std=gnu11", "-O2" },
        });
        atc27_vlog_module.addIncludePath(b.path("include"));
        atc27_vlog_module.linkLibrary(capi_bench_lib);
        atc27_vlog_module.linkSystemLibrary("sqlite3", .{});
        const atc27_vlog_exe = b.addExecutable(.{
            .name = "atc27-wisckey-vlog-bench",
            .root_module = atc27_vlog_module,
        });
        const run_atc27_vlog = b.addRunArtifact(atc27_vlog_exe);
        if (b.args) |args| {
            run_atc27_vlog.addArgs(args);
        }
        const atc27_vlog_step = b.step("atc27-vlog-bench", "Run WiscKey/BlobDB 1-Key-1-Blob Value Log vs LatticeDB 16B Span benchmark");
        atc27_vlog_step.dependOn(&run_atc27_vlog.step);

        // Comparative FaultVfs power-cut & 512B sector-tearing durability benchmark (LatticeDB vs SQLite 3 VFS)
        const atc27_fault_module = b.createModule(.{
            .root_source_file = b.path("tests/benchmark/paper_evals/01_atc27_storage/sqlite_fault_vfs_eval.zig"),
            .target = target,
            .optimize = .ReleaseFast,
            .link_libc = true,
            .imports = &.{
                .{ .name = "lattice", .module = bench_lib_module },
            },
        });
        atc27_fault_module.addImport("compat", compat_module);
        atc27_fault_module.linkSystemLibrary("sqlite3", .{});
        const atc27_fault_exe = b.addExecutable(.{
            .name = "atc27-fault-vfs-bench",
            .root_module = atc27_fault_module,
        });
        const run_atc27_fault = b.addRunArtifact(atc27_fault_exe);
        if (b.args) |args| {
            run_atc27_fault.addArgs(args);
        }
        const atc27_fault_step = b.step("atc27-fault-vfs-bench", "Run comparative LatticeDB vs SQLite 3 FaultVfs power-cut durability audit");
        atc27_fault_step.dependOn(&run_atc27_fault.step);

        // Pluggable libgit2 Custom ODB Backend & Linux Kernel Benchmark (Paper 1 ATC '27)
        // Optional step (not in `benchmark-build`) since CI images need not preinstall libgit2.
        const atc27_git_module = b.createModule(.{
            .target = target,
            .optimize = .ReleaseFast,
            .link_libc = true,
        });
        atc27_git_module.addCSourceFile(.{
            .file = b.path("tests/benchmark/paper_evals/01_atc27_storage/libgit2_linux_kernel_bench.c"),
            .flags = &.{ "-std=gnu11", "-O2" },
        });
        atc27_git_module.addIncludePath(b.path("include"));
        if (target.result.os.tag == .macos) {
            atc27_git_module.addIncludePath(.{ .cwd_relative = "/opt/homebrew/include" });
            atc27_git_module.addLibraryPath(.{ .cwd_relative = "/opt/homebrew/lib" });
        }
        atc27_git_module.linkLibrary(capi_bench_lib);
        atc27_git_module.linkSystemLibrary("sqlite3", .{});
        atc27_git_module.linkSystemLibrary("git2", .{});
        const atc27_git_exe = b.addExecutable(.{
            .name = "atc27-linux-git-bench",
            .root_module = atc27_git_module,
        });
        const run_atc27_git = b.addRunArtifact(atc27_git_exe);
        if (b.args) |args| {
            run_atc27_git.addArgs(args);
        }
        const atc27_git_step = b.step("atc27-linux-git-bench", "Run libgit2 custom ODB backend (LatticeDB vs SQLite vs Git) on Linux kernel");
        atc27_git_step.dependOn(&run_atc27_git.step);

        // Crash-dirty read-only forensic & container mount recovery (`OverlayVfs` vs SQLite 3) (Paper 1 ATC '27 E12)
        const atc27_overlay_module = b.createModule(.{
            .target = target,
            .optimize = .ReleaseFast,
            .link_libc = true,
        });
        atc27_overlay_module.addCSourceFile(.{
            .file = b.path("tests/benchmark/paper_evals/01_atc27_storage/readonly_crash_overlay_bench.c"),
            .flags = &.{ "-std=gnu11", "-O2" },
        });
        atc27_overlay_module.addIncludePath(b.path("include"));
        atc27_overlay_module.linkLibrary(capi_bench_lib);
        atc27_overlay_module.linkSystemLibrary("sqlite3", .{});
        const atc27_overlay_exe = b.addExecutable(.{
            .name = "atc27-overlay-recovery-bench",
            .root_module = atc27_overlay_module,
        });
        const run_atc27_overlay = b.addRunArtifact(atc27_overlay_exe);
        if (b.args) |args| {
            run_atc27_overlay.addArgs(args);
        }
        const atc27_overlay_step = b.step("atc27-overlay-recovery-bench", "Run crash-dirty read-only OverlayVfs vs SQLite 3 recovery benchmark");
        atc27_overlay_step.dependOn(&run_atc27_overlay.step);

        // Parallel speculative coding-agent rollouts (`fork()` + `SharedCowFile` vs APFS clonefile / POSIX fork) (Paper 1 ATC '27 E10)
        const atc27_fork_module = b.createModule(.{
            .target = target,
            .optimize = .ReleaseFast,
            .link_libc = true,
        });
        atc27_fork_module.addCSourceFile(.{
            .file = b.path("tests/benchmark/paper_evals/01_atc27_storage/speculative_agent_fork_bench.c"),
            .flags = &.{ "-std=gnu11", "-O2" },
        });
        atc27_fork_module.addIncludePath(b.path("include"));
        atc27_fork_module.linkLibrary(capi_bench_lib);
        atc27_fork_module.linkSystemLibrary("sqlite3", .{});
        const atc27_fork_exe = b.addExecutable(.{
            .name = "atc27-agent-fork-bench",
            .root_module = atc27_fork_module,
        });
        const run_atc27_fork = b.addRunArtifact(atc27_fork_exe);
        if (b.args) |args| {
            run_atc27_fork.addArgs(args);
        }
        const atc27_fork_step = b.step("atc27-agent-fork-bench", "Run parallel speculative agent CoW fork rollout benchmark under live parent writes");
        atc27_fork_step.dependOn(&run_atc27_fork.step);

        // Search Relevance & Latency Independent Ablation Benchmark
        const search_ablation_module = b.createModule(.{
            .root_source_file = b.path("tests/benchmark/search_ablation_benchmark.zig"),
            .target = target,
            .optimize = .ReleaseFast,
            .imports = &.{
                .{ .name = "lattice", .module = bench_lib_module },
            },
        });
        search_ablation_module.addImport("compat", compat_module);
        search_ablation_module.link_libc = true;
        linkPlatformAccel(search_ablation_module);

        const search_ablation_exe = b.addExecutable(.{
            .name = "search-ablation-benchmark",
            .root_module = search_ablation_module,
        });
        const run_search_ablation = b.addRunArtifact(search_ablation_exe);
        if (b.args) |args| {
            run_search_ablation.addArgs(args);
        }
        const search_ablation_step = b.step("search-ablation-benchmark", "Run independent IR relevance & latency ablation across all 5 search improvements");
        search_ablation_step.dependOn(&run_search_ablation.step);

        // Vector Quantization Trade-off & Working-Set Evaluation Suite (`f32` vs `SQ8` vs `SQ4` vs `BQ1`)
        const vector_quant_module = b.createModule(.{
            .root_source_file = b.path("tests/benchmark/vector_quantization_benchmark.zig"),
            .target = target,
            .optimize = .ReleaseFast,
            .imports = &.{
                .{ .name = "lattice", .module = bench_lib_module },
            },
        });
        vector_quant_module.addImport("compat", compat_module);
        vector_quant_module.link_libc = true;
        linkPlatformAccel(vector_quant_module);

        const vector_quant_bench_exe = b.addExecutable(.{
            .name = "vector-quantization-benchmark",
            .root_module = vector_quant_module,
        });
        const run_vector_quant_bench = b.addRunArtifact(vector_quant_bench_exe);
        if (b.args) |args| {
            run_vector_quant_bench.addArgs(args);
        }
        const vector_quant_bench_step = b.step("vector-quantization-benchmark", "Run f32 vs SQ8 vs SQ4 vs Hadamard BQ1 quantization trade-off evaluation");
        vector_quant_bench_step.dependOn(&run_vector_quant_bench.step);

        // Compile every benchmark without running one.
        //
        // The benchmarks are built by no other step, so an API they use can be
        // removed and everything stays green: `zig build` does not reach them and
        // neither does `zig build test`. They are only run by benchmark.yml, which
        // fires on tags, so the first report comes from a release. That is how
        // v0.15.0 was tagged with benchmarks that had not compiled for several
        // commits.
        //
        // This step is compile-only so it can sit in the ordinary test run without
        // paying for a benchmark's runtime.
        const bench_build_step = b.step("benchmark-build", "Compile all benchmarks without running them");
        for ([_]*std.Build.Step.Compile{
            bench_exe,
            fts_bench_exe,
            vector_bench_exe,
            sqlite_bench_exe,
            graph_bench_exe,
            space_report_exe,
            span_bench_exe,
            capi_bench_exe,
            atc27_sqlite_exe,
            atc27_vlog_exe,
            atc27_fault_exe,
            atc27_overlay_exe,
            atc27_fork_exe,
            search_ablation_exe,
            vector_quant_bench_exe,
        }) |exe| {
            bench_build_step.dependOn(&exe.step);
        }
    }

    if (pathExists(b, "tests/fuzz/main.zig")) {
        // Fuzz test module - imports the library module
        const fuzz_module = b.createModule(.{
            .root_source_file = b.path("tests/fuzz/main.zig"),
            .target = target,
            .optimize = optimize,
            .imports = &.{
                .{ .name = "lattice", .module = lib_module },
            },
        });
        fuzz_module.addImport("compat", compat_module);
        fuzz_module.link_libc = true;

        // Fuzz tests (run with: zig build fuzz -- --fuzz)
        const fuzz_tests = b.addTest(.{
            .root_module = fuzz_module,
        });
        const run_fuzz_tests = b.addRunArtifact(fuzz_tests);
        if (b.args) |args| {
            run_fuzz_tests.addArgs(args);
        }

        const fuzz_step = b.step("fuzz", "Run fuzz tests (add -- --fuzz for continuous fuzzing)");
        fuzz_step.dependOn(&run_fuzz_tests.step);
    }

    // Run CLI
    const run_cli = b.addRunArtifact(cli);
    run_cli.step.dependOn(b.getInstallStep());
    if (b.args) |args| {
        run_cli.addArgs(args);
    }

    const run_step = b.step("run", "Run the CLI");
    run_step.dependOn(&run_cli.step);

    // Standalone WebAssembly engine reactor (`wasm32-wasi` + SIMD128) for
    // zero-backend browsers, OPFS/IndexedDB apps, and Cloudflare/Edge workers.
    const wasm_target = b.resolveTargetQuery(.{
        .cpu_arch = .wasm32,
        .os_tag = .wasi,
        .cpu_features_add = std.Target.wasm.featureSet(&.{.simd128}),
    });
    const wasm_compat_module = b.createModule(.{
        .root_source_file = b.path("src/compat.zig"),
        .target = wasm_target,
        .optimize = .ReleaseFast,
        .single_threaded = true,
    });
    const wasm_lib_module = b.createModule(.{
        .root_source_file = b.path("src/main.zig"),
        .target = wasm_target,
        .optimize = .ReleaseFast,
        .single_threaded = true,
        .strip = true,
        .unwind_tables = .none,
        .omit_frame_pointer = true,
    });
    wasm_lib_module.addImport("lattice", wasm_lib_module);
    wasm_lib_module.addImport("compat", wasm_compat_module);
    wasm_lib_module.link_libc = true;

    const wasm_exe = b.addExecutable(.{
        .name = "lattice",
        .root_module = wasm_lib_module,
    });
    wasm_exe.entry = .disabled;
    wasm_exe.rdynamic = true;

    const install_wasm = b.addInstallArtifact(wasm_exe, .{});
    const wasm_step = b.step("wasm", "Build standalone WebAssembly engine module (wasm32-wasi + simd128)");
    wasm_step.dependOn(&install_wasm.step);
    if (pathExists(b, "website")) {
        const install_website_wasm = b.addInstallFileWithDir(
            wasm_exe.getEmittedBin(),
            .{ .custom = "../website/assets" },
            "lattice.wasm",
        );
        wasm_step.dependOn(&install_website_wasm.step);
    }
}
