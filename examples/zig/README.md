# LatticeDB Zig Package Example (`build.zig.zon`)

Consumes LatticeDB directly as a native Zig module (`@import("lattice")`) with zero C ABI marshaling overhead.

## Add LatticeDB to Any Zig Project

With Zig `0.16.0+`:

```bash
zig fetch --save https://github.com/jeffhajewski/latticedb/archive/refs/tags/v0.25.0.tar.gz
```

Then wire the `"lattice"` module into your `build.zig`:

```zig
const lattice_dep = b.dependency("lattice", .{
    .target = target,
    .optimize = optimize,
});
exe.root_module.addImport("lattice", lattice_dep.module("lattice"));
```

## Run This Example Locally

From this directory (`examples/zig`, which points `.dependencies.lattice` at `../..`):

```bash
zig build run
```
