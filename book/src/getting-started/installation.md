# Installation

## CLI

On Linux and macOS:

```bash
curl -fsSL https://raw.githubusercontent.com/jeffhajewski/latticedb/main/dist/install.sh | bash
```

The script installs the `lattice` binary and the shared library. It does not run on
Windows; Windows users take the `.zip` archive from the
[GitHub releases](https://github.com/jeffhajewski/latticedb/releases) page, which
holds `lattice.exe` and `lattice.dll`.

## Zig (`build.zig.zon`)

With Zig `0.16.0+`:

```bash
zig fetch --save https://github.com/jeffhajewski/latticedb/archive/refs/tags/v0.25.0.tar.gz
```

Import the `"lattice"` module in `build.zig` (`b.dependency("lattice", .{ .target = target, .optimize = optimize }).module("lattice")`) for zero-FFI in-process access via `@import("lattice")`; see [Zig](../api/zig.md).

## Python

```bash
pip install latticedb
```

Requires Python 3.9+ and NumPy. The published wheels bundle the native library
for Linux (x86_64, aarch64), macOS (x86_64, arm64) and Windows (x64, ARM64),
including the embedded CLI (`latticedb` and `python -m latticedb`), so you can run
the MCP server and Studio directly without installing a separate binary:

```bash
uvx latticedb mcp ~/.agent/memory.ltdb --studio
python -m latticedb studio social.ltdb --open
```

## TypeScript / Node.js

```bash
npm install @hajewski/latticedb
```

Requires Node.js 18+. The published package bundles the native library for Linux
(x64, arm64), macOS (x64, arm64) and Windows (x64, arm64), and exposes a
`latticedb` binary entrypoint for zero-install CLI, MCP, and Studio execution:

```bash
npx @hajewski/latticedb mcp ~/.agent/memory.ltdb --studio
npx @hajewski/latticedb studio social.ltdb --open
```

Electron apps must unpack the native library from `app.asar`; see the
[TypeScript README](https://github.com/jeffhajewski/latticedb/blob/main/bindings/typescript/README.md#electron).

## Java (Maven & Gradle)

**Maven (`pom.xml`):**

```xml
<dependency>
  <groupId>org.latticedb</groupId>
  <artifactId>latticedb</artifactId>
  <version>0.25.0</version>
</dependency>
```

**Gradle (`build.gradle.kts`):**

```kotlin
dependencies {
    implementation("org.latticedb:latticedb:0.25.0")
}
```

Requires Java 17+. The published JAR on Maven Central bundles prebuilt native
libraries for Linux (`x86_64`, `aarch64`), macOS (`x86_64`, `aarch64`) and
Windows (`x86_64`, `aarch64`) — plus the embedded CLI (`LatticeCLI.run(...)`) —
and extracts the matching binary automatically on first load; see
[Java](../api/java.md).

## Go

```bash
go get github.com/jeffhajewski/latticedb/bindings/go@v0.25.0
```

The Go binding links via `cgo` against an installed `liblattice` (`pkg-config`)
or a repo checkout (`-tags repolocal`); see [Go](../api/go.md).

## Swift (macOS & iOS)

```swift
.package(url: "https://github.com/jeffhajewski/latticedb-swift.git", from: "0.25.0")
```

Tagged Swift Package Manager releases download a prebuilt universal
`LatticeDBCore.xcframework` for macOS (`arm64`, `x86_64`), iOS (`arm64`) and iOS
Simulator (`arm64`, `x86_64`); see
[`latticedb-swift`](https://github.com/jeffhajewski/latticedb-swift).

## Rust

```toml
[dependencies]
latticedb = "0.25.0"
```

Safe, zero-dependency (`Send + Sync`) Rust bindings linking `liblattice` via
`LATTICE_LIB_DIR`, repo-local `zig-out/lib`, or `pkg-config`; see
[Rust](../api/rust.md).

## Browser & Edge WebAssembly

```bash
npm install @hajewski/latticedb-wasm
```

Runs the full `wasm32-wasi` + `simd128` engine in Browsers (with
`OpfsStorageAdapter` and `IndexedDBStorageAdapter`), WebWorkers, Cloudflare
Workers, Deno, Bun, and Node.js with zero native addons and zero COOP/COEP
header requirements; see [WebAssembly](../api/wasm.md).

## Platforms

CI runs the core test suites and the Python, TypeScript, and Java binding tests
on Linux, macOS and Windows x64, the Go binding tests on Linux and macOS, and
the Swift 6 binding tests on macOS. Windows ARM64 native artifacts are cross-built
and bundled into the Python, TypeScript, and Java packages.

## Building from Source

LatticeDB is written in Zig and needs no other dependencies (it links the C
library).

```bash
git clone https://github.com/jeffhajewski/latticedb.git
cd latticedb
zig build                  # build everything
zig build test             # run tests
zig build -Doptimize=ReleaseFast   # optimized build
```

Build the shared library for language bindings:

```bash
zig build shared
```

This produces `liblattice.dylib` (macOS) or `liblattice.so` (Linux) in
`zig-out/lib`, or `lattice.dll` in `zig-out/bin` (Windows).

See [Building from Source](../development/building.md) for more details.
