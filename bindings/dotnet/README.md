# LatticeDB for .NET (`C#` / `F#`)

Embedded single-file knowledge graph, two-tier HNSW vector, and BM25 full-text database for `.NET 8+` across Windows, macOS, and Linux.

## Build & Test Locally

```bash
# 1. From repo root: build liblattice shared library
zig build shared -Doptimize=ReleaseSafe

# 2. Run xUnit test suite
cd bindings/dotnet
dotnet test
```

## Highlights

- **Zero external NuGet runtime dependencies** — pure P/Invoke against `liblattice` (`lattice.dll`, `liblattice.dylib`, `liblattice.so`)
- **XChaCha20-Poly1305 encrypted vaults** (`OpenOptions.EncryptionKey`)
- **Single-call `LPR1` packed Cypher queries** with structured `LatticeQueryException` line/column diagnostics
- **Pre-filtered HNSW vectors, BM25 full-text, temporal `AS OF` & `AssertTemporalEdge`**
- **Copy-on-Write `Fork()` / `DiffJson()` / `MergeFork()`**
- **Hierarchical Leiden Global GraphRAG (`RefreshHierarchy`, `RetrieveContext`) & zero-knowledge `LSM1`/`LSD1` snapshot deltas**
