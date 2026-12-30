# LatticeDB Swift 6 SDK Reference (`latticedb-swift`)

- **Install (SwiftPM, macOS 13+ & iOS 16+, downloads prebuilt universal `LatticeDBCore.xcframework`):**
  ```swift
  .package(url: "https://github.com/jeffhajewski/latticedb-swift.git", from: "0.25.0")
  // Target dependency: .product(name: "LatticeDB", package: "latticedb-swift")
  ```
- **Gotchas:**
  1. `PropertyValue` conforms to string/int/float/bool/array/dictionary literals, **except** `[Float]` vectors in query `parameters` MUST be wrapped as `.vector(floatArray)` (a bare `[1.0, 2.0]` literal becomes `.list`, not `.vector`).
  2. Call `defer { try? db.close() }` (or close explicitly) when opening file-backed databases in short-lived scopes so WAL state flushes deterministically.

## Core API Contract

| Task | Exact Swift Call | Notes |
|---|---|---|
| Open file / memory | `let db = try Database.open(path: "app.ltdb", options: OpenOptions(create: true))` or `try Database.inMemory()` | Pass `encryptionKey: "..."` for `XChaCha20-Poly1305` vaults |
| Declare indexes | `try db.createNodePropertyIndex(label: "Entity", property: "name")`<br>`try db.createNodeFTSIndex(label: "Note", property: "body")`<br>`try db.createNodeVectorIndex(label: "Note", property: "embedding", dimensions: 384)` | Declare via `Database`, never Cypher DDL |
| Write, batch & upsert | `try db.write { txn in let ids = try txn.batchInsertNodes([NodeSpec(labels: ["Note"], properties: ["body": "..."])]); try txn.batchInsertEdges([EdgeSpec(from: ids[0], to: ids[1], type: "RELATES_TO")]); try txn.upsertNodeByKey(label: "Entity", keyProperty: "name", keyValue: "Alice") }` | Auto-commits on return; `try txn.hasVector(nodeID: id)` probes in O(1) |
| Temporal & provenance | `try txn.assertTemporalEdge(from: a, to: b, type: "WORKS_AT", validFromMilliseconds: 1000)`<br>`try txn.forgetClosure(rootNodeIDs: [docID])` | SQL:2011 `valid_to` supersession & provenance invalidation |
| Entity resolution | `let ent = try txn.resolveEntity(label: "Entity", name: "Postgre-SQL")` | `ent.nodeID`, `ent.created`, `ent.matchKind` |
| Cypher & filtered search | `let rows = try db.query("MATCH (n:Note) WHERE n.embedding <=> $q < 0.4 RETURN n.body AS b", parameters: ["q": .vector(qVec)])`<br>`try db.vectorSearchFiltered(queryVector: qVec, filterProperty: "tenant", filterValue: "acme")`<br>`try db.ftsSearchFiltered(label: "Note", property: "body", query: "graph", filterProperty: "tenant", filterValue: "acme")` | `for row in rows { row["b"]?.stringValue }` |
| Local GGUF embed | `let local = try LocalEmbedder(model: "bge-small")`<br>`let auto = try AutoEmbedder(database: db, label: "Note", sourceProperties: ["title", "body"], localEmbedder: local)`<br>`try auto.syncOnce()` | Accelerated via Apple `Accelerate` AMX + `Metal` GPU |
| GraphRAG & hierarchy | `try db.refreshHierarchy(options: HierarchyOptions(levels: 2)); try db.setCommunitySummary(communityNodeID: cid, summary: "...")`<br>`let ctx = try db.retrieveContext(options: ContextOptions(query: "...", useLocalEmbed: true, embedModel: "bge-small", maxHops: 2, maxTokens: 1500))` | Blends Global `:Community` themes + Local PPR; also `try db.snapshotManifest()`, `try db.snapshotDiff(baseManifest: m)` |
| Index & Chat | `let st = try db.indexDirectory("./docs", options: IndexOptions(embedModel: "bge-small", useLocalEmbed: true))`<br>`let chat = try LatticeChatMemory(database: db, sessionID: "s1")` | `chat.addUserMessage`, `chat.messages(asOfMilliseconds:)`, `chat.recall` |
| CoW fork & merge | `let fork = try db.fork(); defer { try? fork.close() }; let diff = try fork.diff(from: db); try db.mergeFork(fork)` | Instant Copy-on-Write sandbox |
| Zero-copy Spans & BLOBS | `let sp = try txn.putTextBlob(source); let sub = sp.slice(offset: off, length: len); let s = try db.readSpanText(sub); try db.blobsGC()` | Store `.span(sub)` on nodes/edges; FTS (`@@`) and `AutoEmbedder` support `Span` natively |

## Canonical End-to-End Recipe

```swift
import LatticeDB

let db = try Database.open(path: "knowledge.ltdb", options: OpenOptions(create: true))
defer { try? db.close() }

try db.createNodeFTSIndex(label: "Note", property: "body")
try db.createNodePropertyIndex(label: "Entity", property: "name")
try db.createNodeFTSIndex(label: "Entity", property: "name")

let localEmbedder = try LocalEmbedder(model: "bge-small")
let autoEmbed = try AutoEmbedder(
    database: db,
    label: "Note",
    sourceProperties: ["title", "body"],
    localEmbedder: localEmbedder
)

try db.write { txn in
    let ids = try txn.batchInsertNodes([
        NodeSpec(labels: ["Note"], properties: ["title": "Personalized PageRank", "body": "Spreading activation over graph neighbors."]),
        NodeSpec(labels: ["Note"], properties: ["title": "CoW Forking", "body": "Instant in-memory sandboxes with mergeFork."]),
    ])
    let canonical = try txn.resolveEntity(label: "Entity", name: "LatticeDB")
    _ = try txn.batchInsertEdges([
        EdgeSpec(from: ids[0], to: ids[1], type: "RELATES_TO"),
        EdgeSpec(from: ids[0], to: canonical.nodeID, type: "ABOUT"),
    ])
}

try autoEmbed.syncOnce()

let ctx = try db.retrieveContext(
    options: ContextOptions(
        query: "how does spreading activation rank neighbors?",
        useLocalEmbed: true,
        embedModel: "bge-small",
        maxHops: 2,
        maxTokens: 1500
    )
)
print(ctx.text)
```
