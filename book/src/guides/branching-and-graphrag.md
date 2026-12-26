# GraphRAG, Branching, and Studio

LatticeDB combines local property-graph storage, scoped two-tier HNSW vector indexes, BM25 full-text search, and Copy-on-Write page sharing in a single embedded file. This guide covers the higher-level primitives built directly into the engine for AI agents, GraphRAG retrieval, speculative branching, and visual debugging.

## One-Call Hybrid GraphRAG (`retrieveContext` & Local PPR)

Pure vector search retrieves disconnected chunks without structural context, while multi-hop Cypher traversals can explode through generic super-hub nodes. LatticeDB solves both inside the native engine:

1. **Hybrid Seed Extraction**: Searches BM25/fuzzy full-text indexes and global or scoped HNSW vector indexes (or generates a deterministic `hashEmbed` vector when no external embedding vector is supplied), then fuses candidate ranks via Reciprocal Rank Fusion (`RRF`).
2. **Forward-Push Local Personalized PageRank (Andersen-Chung-Lang)**: Spreads activation outward from seed nodes in sub-millisecond time while touching only the local neighborhood—optionally dampening high-degree hubs (`penalize_hubs = true`) and filtering temporal validity windows (`valid_from` / `valid_to` via `active_only` or point-in-time `as_of_ms`).
3. **Ebbinghaus Recency Time-Decay & Importance Boosting**: Optionally multiplies PPR activation scores by exponential recency decay $0.5^{\Delta t / t_{1/2}}$ (`recency_half_life_ms`, `reference_time_ms`, `recency_property`—falling back automatically across `updated_at`, `valid_from`, `created_at`, and `timestamp`) and numeric importance boosting $1 + w \cdot \max(0, \text{prop})$ (`importance_property`, `importance_weight`).
4. **Token-Budgeted Subgraph Assembly**: Packs the highest-scoring entities and their induced connecting relationships into an LLM-ready prompt block bounded by `max_tokens`.

### Python

```python
ctx = db.retrieve_context(
    "spreading activation over local graphs",
    use_hash_embed=True,
    max_hops=2,
    max_nodes=20,
    max_tokens=1500,
    penalize_hubs=True,
    recency_half_life_ms=7 * 86_400_000,  # 7-day half-life
    importance_property="importance",
    importance_weight=0.5,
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
  useHashEmbed: true,
  recencyHalfLifeMs: 604800000,
  importanceProperty: "importance",
  importanceWeight: 0.5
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

## Semantic & Lexical Entity Resolution (`resolve_entity` / `resolveEntity`)

Long-lived agents often extract surface variants (`"Postgres"`, `"Postgre-SQL"`, `"PostgrSQL"`, `"PostgreSQL"`) that fracture a knowledge graph into disconnected duplicate islands. LatticeDB builds 4-tier entity resolution directly into ACID transactions:

1. **Exact & Folded Lookup**: Matches canonical `name` (utilizing ordered property indexes when declared) and alphanumeric case-folded forms (`"Postgre-SQL"` $\rightarrow$ `"PostgreSQL"`).
2. **Alias Array Lookup**: Checks recorded surface forms on `aliases` (`List[str]`).
3. **Length-Guarded Levenshtein Fuzzy Match**: Queries the FTS fuzzy dictionary with short-acronym guards so `"PostgrSQL"` resolves to `"PostgreSQL"` without falsely merging `"Go"` and `"Do"`.
4. **Scoped HNSW Semantic Match**: Compares an optional embedding vector (or `use_hash_embed`) against `max_vector_distance`.

When `record_alias=True` and a fuzzy or semantic match succeeds, the new surface form is appended to `aliases` atomically; when no tier matches and `create_if_missing=True`, the canonical entity node is created in the same call:

```python
with db.write() as txn:
    pg = txn.resolve_entity("Entity", "PostgreSQL")       # created=True
    hit = txn.resolve_entity("Entity", "PostgrSQL")       # match_kind="fuzzy", node_id == pg.node_id
    lt = txn.resolve_entity("Entity", "LatticeDB")
    txn.batch_insert_edges([
        {"source_id": lt.node_id, "target_id": pg.node_id, "edge_type": "BENCHMARKED_AGAINST"}
    ])
    txn.commit()
```

## Agent Memory Toolkit & 3-Way Object-Store Snapshot Sync

Both the Python (`latticedb.AgentMemoryToolkit`, `SnapshotSession`, `sync_snapshot`) and TypeScript (`createAgentMemoryToolkit`, `SnapshotSession`, `syncSnapshot`) SDKs ship zero-dependency helpers for tool-calling agents and serverless snapshot storage:

```python
from latticedb import AgentMemoryToolkit, Database, sync_snapshot
from latticedb.embedding import LocalEmbedder

with Database("agent.ltdb", create=True) as db:
    memory = AgentMemoryToolkit(db, embedder=LocalEmbedder(backend="hash", dimensions=64))
    memory.remember(
        "LatticeDB co-hosts Studio inside the MCP process via --studio",
        entities=["LatticeDB", "Lattice Studio"],
        importance=2.0,
    )
    tools = memory.openai_tools()  # Ready for OpenAI / LiteLLM / LangChain tool calling
    ctx = memory.recall("How do I inspect MCP live?", max_tokens=1000)
```

For serverless workers storing `.ltdb` snapshots in S3, Cloudflare R2, or GCS with `ETag` / `If-Match` preconditions, `SnapshotSession` opens remote bytes zero-copy (`deserialize(..., copy=False)`), forks a Copy-on-Write working branch carrying the ancestor `fork_horizon`, and automatically performs a 3-way `merge_fork` rebase if another worker updates the bucket concurrently (`sync_snapshot` / `syncSnapshot`).

## Zero-Dependency `lattice mcp` and Co-Hosted `lattice studio`

- **`lattice mcp <path> [--read-only] [--studio] [--studio-port=7474]`**: Exposes any `.ltdb` file over stdio as a Model Context Protocol (MCP) JSON-RPC 2.0 server with Cypher query execution, hybrid search, schema inspection, semantic entity resolution (`lattice_resolve_entity`), and temporal/recency-aware agent memory tools (`lattice_remember`, `lattice_recall`, `lattice_link`, `lattice_forget`). Passing `--studio` co-hosts Lattice Studio on a background thread sharing the exact same single-writer database handle (`stderr` logs only, keeping JSON-RPC `stdout` untouched). Runnable with zero separate binary install via `uvx latticedb mcp memory.ltdb --studio` or `npx @hajewski/latticedb mcp memory.ltdb --studio`.
- **`lattice studio <path> [--port=7474] [--open]`**: Launches the embedded visual property-graph workbench, Cypher `EXPLAIN`/`PROFILE` pipeline viewer, interactive GraphRAG Context Lab (with recency decay & importance controls), Schema & Index Search Bench, real-time SSE changefeed tape, and Prometheus `/metrics` observability console.
