# LatticeDB 0.19.1 Release Notes

## Summary

0.19.1 is a patch release. Reading a node or listing a node's edges through the
TypeScript, Python, Go or Java binding now returns the stored properties; up to
0.19.0 the property map always came back empty.

## Fixes

- **Nodes and edges carry their properties.** `getNode` and the edge listings
  (`getOutgoingEdges`, `getIncomingEdges`, and their by-type forms) returned an
  empty `properties` map in every binding, whatever was stored, because the C API
  could read a property only by its name. They now return every property, in the
  transaction that wrote it as well as in later ones. Java's `scanEdges` does the
  same. Reported in
  [#27](https://github.com/jeffhajewski/latticedb/issues/27).
- The link to Chroma's performance documentation in `book/src/performance/competitive-analysis.md` works again (#24).

## API Notes

- The C API has two new functions, `lattice_node_get_properties` and
  `lattice_edge_get_properties`. Each returns every property as one
  `LATTICE_VALUE_MAP`, which the caller releases with `lattice_value_free`. A
  node or edge without properties gives an empty map, and one that does not exist
  as the transaction sees it gives `LATTICE_ERROR_NOT_FOUND`. No existing
  function changed.
- To read one property, the calls that take its name (`getProperty`,
  `get_property`, `GetProperty`) are still cheaper than reading the whole node.

## Upgrade Notes

- No file or log format change, and no migration.
- The bindings need the 0.19.1 native library, which the PyPI and npm packages
  include. If you point `LATTICE_LIB_PATH` at an older one, reading a node or
  listing edges in TypeScript or Python fails as unsupported instead of returning
  empty properties. The Go and Java bindings do not build against an older one.
- Listing edges now reads each edge's properties, so it takes longer on a node
  with many edges. In TypeScript, listing 10,000 edges with two properties each
  took about 35 ms, against about 16 ms when the properties were left out
  (Apple M5). Code that compared these objects with an empty property map
  sees the stored properties instead.

## Validation Notes

- A new C API unit test covers both functions inside the writing transaction and
  after its commit, on a node without properties, on a missing node and edge, and
  after a delete in the same transaction. Each binding has a new test for node
  reads and edge listings.
- The Zig unit and integration suites and the Python, TypeScript and Go suites
  ran on macOS (Apple silicon). CI runs them on Linux as well, the Zig, Python
  and TypeScript suites on Windows, and the Java suite on Linux and macOS.
