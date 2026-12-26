const std = @import("std");
const version = "0.20.0";

pub fn build(b: *std.Build) void {
    const target = b.standardTargetOptions(.{});
    const optimize = b.standardOptimizeOption(.{});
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

    // Shared library — link libc for proper TLS and dlopen() compatibility on Linux
    const shared_lib = b.addLibrary(.{
        .name = "lattice",
        .root_module = shared_lib_module,
        .linkage = .dynamic,
    });

    // CLI module - imports the library module
    const cli_module = b.createModule(.{
        .root_source_file = b.path("src/cli/main.zig"),
        .target = target,
        .optimize = optimize,
        .imports = &.{
            .{ .name = "lattice", .module = lib_module },
        },
    });
    cli_module.addImport("compat", compat_module);

    // CLI executable
    const cli = b.addExecutable(.{
        .name = "lattice",
        .root_module = cli_module,
    });
    cli_module.linkLibrary(lib);

    const cli_main_test_module = b.createModule(.{
        .root_source_file = b.path("src/cli/main.zig"),
        .target = target,
        .optimize = optimize,
        .imports = &.{
            .{ .name = "lattice", .module = lib_module },
        },
    });
    cli_main_test_module.addImport("compat", compat_module);
    cli_main_test_module.link_libc = true;

    // Unit test module - imports the library module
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

    // Unit tests
    const unit_tests = b.addTest(.{
        .root_module = unit_test_module,
    });
    const run_unit_tests = b.addRunArtifact(unit_tests);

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

    // Library tests (tests within src/)
    const lib_tests = b.addTest(.{
        .root_module = lib_test_module,
    });
    const run_lib_tests = b.addRunArtifact(lib_tests);

    // Command-line argument tests. These live outside src/ as far as the library
    // tests are concerned, so they need a target of their own or they never run.
    const cli_args_test_module = b.createModule(.{
        .root_source_file = b.path("src/cli/args.zig"),
        .target = target,
        .optimize = optimize,
        .imports = &.{
            .{ .name = "lattice", .module = lib_module },
        },
    });
    cli_args_test_module.addImport("compat", compat_module);
    cli_args_test_module.link_libc = true;

    const cli_args_tests = b.addTest(.{
        .root_module = cli_args_test_module,
    });
    const run_cli_args_tests = b.addRunArtifact(cli_args_tests);

    // The key decoder is pure: bytes in, keys out, no platform and no terminal.
    // That is what lets it be tested from a byte slice, and what lets Windows
    // reuse it unchanged.
    const cli_key_test_module = b.createModule(.{
        .root_source_file = b.path("src/cli/key.zig"),
        .target = target,
        .optimize = optimize,
    });
    const cli_key_tests = b.addTest(.{
        .root_module = cli_key_test_module,
    });
    const run_cli_key_tests = b.addRunArtifact(cli_key_tests);

    // The rest of the CLI: main.zig and the files it pulls in. Importing the CLI
    // into another test module does not run these, because a test binary only
    // collects the tests of its own module.
    const cli_main_tests = b.addTest(.{
        .root_module = cli_main_test_module,
    });
    const run_cli_main_tests = b.addRunArtifact(cli_main_tests);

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

    const cli_step = b.step("cli", "Build CLI executable only");
    const install_cli = b.addInstallArtifact(cli, .{});
    cli_step.dependOn(&install_cli.step);

    const test_step = b.step("test", "Run unit tests");
    test_step.dependOn(&run_unit_tests.step);
    test_step.dependOn(&run_lib_tests.step);
    test_step.dependOn(&run_cli_args_tests.step);
    test_step.dependOn(&run_cli_key_tests.step);
    test_step.dependOn(&run_cli_main_tests.step);

    // Integration test module - imports the library module
    const import_export_module = b.createModule(.{
        .root_source_file = b.path("src/cli/import_export.zig"),
        .target = target,
        .optimize = optimize,
        .imports = &.{
            .{ .name = "lattice", .module = lib_module },
        },
    });
    import_export_module.addImport("compat", compat_module);
    import_export_module.link_libc = true;

    const integration_test_module = b.createModule(.{
        .root_source_file = b.path("tests/integration/main.zig"),
        .target = target,
        .optimize = optimize,
        .imports = &.{
            .{ .name = "lattice", .module = lib_module },
            .{ .name = "import_export", .module = import_export_module },
        },
    });
    integration_test_module.addImport("compat", compat_module);
    integration_test_module.link_libc = true;

    // The CLI tests run the built binary, so they are handed its path.
    const integration_options = b.addOptions();
    integration_options.addOptionPath("cli_path", cli.getEmittedBin());
    integration_test_module.addOptions("build_options", integration_options);

    // Integration tests
    const integration_tests = b.addTest(.{
        .root_module = integration_test_module,
    });
    const run_integration_tests = b.addRunArtifact(integration_tests);

    const integration_test_step = b.step("integration-test", "Run integration tests");
    integration_test_step.dependOn(&run_integration_tests.step);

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

    // Crash tests
    const crash_tests = b.addTest(.{
        .root_module = crash_test_module,
    });
    const run_crash_tests = b.addRunArtifact(crash_tests);

    const crash_test_step = b.step("crash-test", "Run crash recovery tests");
    crash_test_step.dependOn(&run_crash_tests.step);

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
        capi_bench_exe,
    }) |exe| {
        bench_build_step.dependOn(&exe.step);
    }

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

    // Run CLI
    const run_cli = b.addRunArtifact(cli);
    run_cli.step.dependOn(b.getInstallStep());
    if (b.args) |args| {
        run_cli.addArgs(args);
    }

    const run_step = b.step("run", "Run the CLI");
    run_step.dependOn(&run_cli.step);
}
