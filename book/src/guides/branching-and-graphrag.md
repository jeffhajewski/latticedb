# GraphRAG, Branching, and Studio

LatticeDB combines local property-graph storage, scoped two-tier HNSW vector indexes, BM25 full-text search, and Copy-on-Write page sharing in a single embedded file. This guide covers the higher-level primitives built directly into the engine for AI agents, GraphRAG retrieval, speculative branching, and visual debugging.

## One-Call Hybrid GraphRAG (`retrieveContext` & Local PPR)

Pure vector search retrieves disconnected chunks without structural context, while multi-hop Cypher traversals can explode through generic super-hub nodes. LatticeDB solves both inside the native engine:

1. **Hybrid Seed Extraction**: Searches BM25/fuzzy full-text indexes and global or scoped HNSW vector indexes (or generates a deterministic `hashEmbed` vector when no external embedding vector is supplied), then fuses candidate ranks via Reciprocal Rank Fusion (`RRF`).
2. **Forward-Push Local Personalized PageRank (Andersen-Chung-Lang)**: Spreads activation outward from seed nodes in sub-millisecond time while touching only the local neighborhood—optionally dampening high-degree hubs (`penalize_hubs = true`) and filtering temporal validity windows (`valid_from` / `valid_to` via `active_only` or point-in-time `as_of_ms`).
3. **Token-Budgeted Subgraph Assembly**: Packs the highest-scoring entities and their induced connecting relationships into an LLM-ready prompt block bounded by `max_tokens`.

### Python

```python
ctx = db.retrieve_context(
    "spreading activation over local graphs",
    use_hash_embed=True,
    max_hops=2,
    max_nodes=20,
    max_tokens=1500,
    penalize_hubs=True,
)
print(ctx.text)
print(f"{len(ctx.nodes)} nodes, {len(ctx.edges)} edges, ~{ctx.estimated_tokens} tokens")
```

### Cypher Procedures (`CALL db.retrieveContext` & `CALL algo.ppr`)

Both Forward-Push Personalized PageRank and hybrid GraphRAG context retrieval are also callable directly inside Cypher queries and compose with `MATCH`, `WHERE`, and `RETURN`:

```cypher
CALL db.retrieveContext("spreading activation", {
  maxHops: 2,
  maxNodes: 15,
  maxTokens: 1500,
  useHashEmbed: true
})
YIELD rank, node, score, hop, isSeed, estimatedTokens
RETURN rank, node.title AS title, score, hop, isSeed
```

```cypher
MATCH (seed:Paper {slug: "ppr"})
CALL algo.ppr([seed], {damping: 0.85, maxHops: 3, penalizeHubs: true})
YIELD node, score, hop, isSeed
RETURN node.title AS title, score, hop
ORDER BY score DESC
LIMIT 10
```

## Instant Copy-on-Write Branching, Diff, and Atomic Merge

`db.fork()` creates an isolated writable in-memory branch of any `:memory:`, deserialized, read-only, or file-backed database in microseconds without copying 4 KB pages upfront. Unmodified pages are shared via atomic reference counting or faulted lazily from disk; mutations copy only the touched 4 KB pages.

When a speculative agent rollout, migration dry-run, or hypothesis evaluation succeeds, inspect its structural delta with `diff()` and merge committed changes back into the parent inside a single ACID write transaction with `merge_fork()` / `mergeFork()`—even if the parent database allocated new nodes concurrently after the fork point:

### Python

```python
fork = db.fork()
try:
    fork.query("MATCH (t:Topic {name: 'GraphRAG'}) SET t.verified = true")
    fork.query(
        "MATCH (t:Topic {name: 'GraphRAG'}) "
        "CREATE (t)-[:ENABLES]->(:Topic {name: 'Speculative Branching'})"
    )

    delta = fork.diff(db)
    if not delta["is_empty"]:
        print("Summary:", delta["summary"])
        stats = db.merge_fork(fork)
        print(f"Merged +{stats.nodes_added} nodes, ~{stats.nodes_modified} modified")
finally:
    fork.close()
```

### TypeScript

```typescript
const fork = await db.fork();
try {
  await fork.query("CREATE (:Hypothesis {claim: 'Validated in sandbox'})");
  const delta = await fork.diff(db);
  if (!delta.is_empty) {
    const stats = await db.mergeFork(fork);
    console.log(`Merged ${stats.nodesAdded} added nodes`);
  }
} finally {
  await fork.close();
}
```

## Declarative `AutoEmbedder` Pipelines

`AutoEmbedder` watches `__lattice_changes` from a durable consumer offset, backfills existing labeled nodes, and automatically embeds text properties into a scoped `(Label, property)` HNSW vector index whenever source text properties change—while ignoring its own vector writes to prevent feedback loops:

```python
embedder = db.auto_embed(
    "Paper",
    ["title", "abstract"],
    vector_property="abstract_vec",
    dimensions=128,
)
embedder.drain()  # or embedder.start() / embedder.stop() for background sync
```

## Zero-Dependency `lattice mcp` and `lattice studio`

- **`lattice mcp <path> [--read-only]`**: Exposes any `.ltdb` file over stdio as a Model Context Protocol (MCP) JSON-RPC 2.0 server with Cypher query execution, hybrid search, schema inspection, and temporal agent memory tools (`lattice_remember`, `lattice_recall`, `lattice_link`, `lattice_forget`).
- **`lattice studio <path> [--port=7474] [--open]`**: Launches the embedded visual property-graph workbench, Cypher `EXPLAIN`/`PROFILE` pipeline viewer, interactive GraphRAG Context Lab, Schema & Index Search Bench, real-time SSE changefeed tape, and Prometheus `/metrics` observability console.
