# LatticeDB 0.22.1 Release Notes

## Summary

- **Windows Multi-Threaded DLL Heap Stability (`c_allocator` on Windows)**: Fixed cross-thread heap corruption and false `OutOfMemory` / `IoError` failures when `lattice.dll` (`ReleaseSafe`) is dynamically loaded via `LoadLibraryW` into pre-existing foreign thread pools (such as Node.js/Koffi libuv worker threads) by routing `c_api` allocations on Windows through the linked UCRT thread-safe `std.heap.c_allocator` instead of Zig's PE `.tls`-coupled `SmpAllocator`.
- **Windows CLI JSON Path Escaping**: Escaped all filesystem path fields in `--format=json` CLI output (`info`, `compact`, `backup`, `replicate`, `restore`, `changefeed`, `checkpoint`, `check`, and `export`) via `std.json.fmt`, resolving invalid JSON backslash escapes (`C:\Users\...`) in Python and TypeScript CLI subprocess tests on Windows.
- **Java Binding Test Suite Alignment**: Updated `AutoEmbedderTest`, `ContextRetrievalTest`, `ForkTest`, and `ObservabilityAndMergeTest` in `bindings/java` to match `OpenOptions.defaults()`, `VectorIndexOptions.defaults()`, `VectorSearchOptions.defaults()`, and scoped `Database.vectorSearch` signatures so the full Release pipeline (`GitHub Release`, `PyPI`, and `npm`) runs cleanly end to end.
- **Monotonic Duration & PRNG Seed Hardening**: Clamped nanosecond duration deltas (`@max(0, end - start)`) across backup, checkpoint, recovery, replication, and restore telemetry, and used bit-preserving truncation for PRNG timestamp seeding under `ReleaseSafe`.

## Upgrade Notes

- **No file format or API breaking changes.** `0.22.1` is a drop-in patch release carrying forward all `0.22.0` features (native GGUF BERT embedding engine with Apple `Accelerate` AMX / `Metal` GPU / SIMD, `2.09M nodes/s` batched writes, co-hosted `lattice mcp --studio`, `uvx` / `npx` CLI packaging, 4-tier `resolve_entity`, Ebbinghaus recency decay, `AgentMemoryToolkit`, and 3-way `SnapshotSession` sync) and completing automated PyPI (`latticedb==0.22.1`), npm (`@hajewski/latticedb@0.22.1`), and GitHub Release binary publication across Linux, macOS, and Windows.
