# LatticeDB Cypher Reference

## Supported Clauses
- Reading: `MATCH`, `OPTIONAL MATCH`, `MATCH ... AS OF <ms_or_iso8601>`, `WHERE`, `WITH`, `UNWIND`, `RETURN [DISTINCT]`, `ORDER BY ... [ASC|DESC] [NULLS FIRST|LAST]`, `SKIP`, `LIMIT`, `UNION [ALL]`, `CALL { ... }`
- Writing: `CREATE`, `MERGE ... [ON CREATE SET ...] [ON MATCH SET ...]`, `SET n.k = v`, `SET n += $map`, `SET n:Label`, `REMOVE n.k`, `REMOVE n:Label`, `DELETE`, `DETACH DELETE`, `FOREACH (x IN list | ...)`
- Diagnostics: Prefix any query with `EXPLAIN` (physical plan without mutating) or `PROFILE` (executes and returns `operator`, `details`, `rows`, `elapsed_us`).
- Note: A mutation query without `RETURN` returns 0 columns and 0 rows. Add `RETURN` when you need created IDs or properties back.

## LatticeDB Search & Temporal Extensions

```cypher
// 1. Vector similarity (<=> returns distance: smaller = more similar)
MATCH (c:Chunk)-[:PART_OF]->(d:Document)
WHERE c.embedding <=> $query_vec < 0.35
RETURN d.title, c.text, c.embedding <=> $query_vec AS dist
ORDER BY dist ASC LIMIT 10

// 2. Inline native GGUF embedding + cross-encoder reranking (no external ML service)
MATCH (c:Chunk)
WHERE c.embedding <=> embed($question, 'bge-small') < 0.45
WITH c LIMIT 25
RETURN c.text, rerank($question, c.text, 'ms-marco-minilm') AS score
ORDER BY score DESC LIMIT 5

// 3. BM25 full-text search (requires declared FTS index on (Chunk, text))
// Supports: Porter stemming, snake_case/camelCase sub-tokens, "exact phrases", OR, -exclusions, prefix*, *infix*, fuzzy~
MATCH (c:Chunk)
WHERE c.text @@ '"write-ahead log" OR recovery* OR *chaseord* -deprecated'
RETURN id(c) AS id, c.text LIMIT 10

// 4. Temporal point-in-time query over [valid_from, valid_to) intervals
MATCH (p:Person {name: 'Alice'})-[:WORKS_AT]->(c:Company) AS OF $timestamp_ms
RETURN c.name

// 5. Zero-copy 16-byte Spans over BLAKE3-deduplicated LZ4 BLOBS (hydrated only on text()/bytes())
CREATE (f:File {path: $path, content: blob($source)})
WITH f
CREATE (f)-[:DEFINES]->(:Symbol {qname: $qname, body: subspan(f.content, $offset, $length)});

MATCH (c:Symbol)-[:CALLS]->(s:Symbol {qname: $qname})
WHERE c.body @@ 'checkpoint'
RETURN c.qname, byte_size(c.body) AS bytes, text(c.body) AS code
ORDER BY c.qname LIMIT 20
```

## Built-in `CALL` Procedures

| Procedure | Yielded Columns | Notes |
|---|---|---|
| `CALL db.labels()` | `label` | Active node labels |
| `CALL db.relationshipTypes()` | `relationshipType` | Active edge types |
| `CALL db.propertyKeys()` | `propertyKey` | Known property keys |
| `CALL db.indexes()` | `type`, `entityType`, `labelOrType`, `property`, `encoding` | Declared property, fulltext, and HNSW vector indexes |
| `CALL db.metrics()` | `name`, `category`, `value` | Storage, cache, WAL, and latency telemetry |
| `CALL algo.ppr(seeds[, opts])` | `node`, `nodeId`, `score`, `hop`, `isSeed` | Forward-Push Local Personalized PageRank (`{damping, epsilon, maxHops, maxResults, penalizeHubs}`) |
| `CALL algo.shortestPath(src, dst[, opts])` | `step`, `node`, `nodeId`, `edge`, `edgeId`, `relationshipType` | Unweighted BFS shortest path (`{maxHops, direction, relationshipType}`) |
| `CALL algo.pageRank([opts])` | `node`, `nodeId`, `score` | Sub-10ms CSR global PageRank (`{damping, iterations, tolerance, label, relationshipType}`) |
| `CALL algo.leiden([opts])` | `node`, `nodeId`, `communityId`, `modularity` | Leiden community detection with connectivity refinement (`{resolution, maxPasses, label, relationshipType}`) |
| `CALL algo.hierarchy.refresh([opts])` | `levelsBuilt`, `communitiesCreated`, `communitiesUpdated`, `communitiesUnchanged`, `communitiesRemoved`, `modularity` | Materialize/incrementally refresh multi-level `:Community` hierarchy for Global GraphRAG (`{levels, baseResolution, resolutionScale, label, relationshipType, incremental, summaryMaxEntities}`) |
| `CALL algo.hierarchy.dirty([opts])` | `node`, `nodeId`, `communityKey`, `level`, `memberCount`, `summary` | List `:Community` nodes needing custom LLM summarization (`{level}`) |
| `CALL algo.louvain([opts])` | `node`, `nodeId`, `communityId`, `modularity` | Multi-level Louvain modularity community detection (`{resolution, maxPasses, label, relationshipType}`) |
| `CALL algo.wcc([opts])` | `node`, `nodeId`, `componentId` | Weakly Connected Components (`{label, relationshipType}`) |
| `CALL algo.degree([opts])` | `node`, `nodeId`, `inDegree`, `outDegree`, `degree` | In/out/total degree centrality (`{label, relationshipType}`) |
| `CALL db.retrieveContext(query[, opts])` | `rank`, `node`, `nodeId`, `score`, `hop`, `isSeed`, `renderedText`, `estimatedTokens` | One-call BM25 + HNSW + RRF + Local PPR GraphRAG (`{maxHops, maxNodes, maxTokens, useLocalEmbed, embedModel, useLocalRerank, rerankModel, asOfMs, windowStartMs, windowEndMs, windowStrict, filterProperty, filterValue}`) |

`YIELD node` and `YIELD edge` bind real graph entities (`node.title`, `labels(node)`, `id(node)` work downstream).

## Key Built-in Functions
- Entities & paths: `id(n)`, `labels(n)`, `type(r)`, `properties(x)`, `keys(x)`, `startNode(r)`, `endNode(r)`, `nodes(p)`, `relationships(p)`, `length(p)`
- Zero-copy Spans & BLOBS: `blob(str_or_bytes)`, `subspan(span, offset, length)`, `byte_size(span)`, `text(span)`, `bytes(span)` (hydrate lazily; FTS `@@` indexes `Span` properties natively)
- Embedding & fusion: `embed(text[, model])`, `hashEmbed(text[, dims])`, `rerank(query, doc[, model])`, `rrf(rank1, rank2, ...)`
- Strings & lists: `toLower(s)`, `toUpper(s)`, `trim(s)`, `substring(s, start[, len])`, `split(s, delim)`, `replace(s, find, repl)`, `size(x)`, `head(list)`, `last(list)`, `tail(list)`, `range(a, b[, step])`
- Math & types: `coalesce(a, b, ...)`, `toInteger(x)`, `toFloat(x)`, `toString(x)`, `toBoolean(x)`, `abs(x)`, `ceil(x)`, `floor(x)`, `round(x)`, `sqrt(x)`, `sign(x)`
- Aggregations: `count(x)`, `count(*)`, `sum(x)`, `avg(x)`, `min(x)`, `max(x)`, `collect(x)`

## Unsupported in Cypher (Do Not Generate)
- Schema/admin DDL: `CREATE INDEX`, `DROP INDEX`, `CREATE CONSTRAINT`, `SHOW INDEXES`, `USE`, `GRANT` (create/drop indexes via SDK methods; inspect via `CALL db.indexes()`).
- `LOAD CSV` (use `lattice import` or SDK `batch_insert_nodes`), `apoc.*`, `gds.*`, `elementId()` (use `id()`), `datetime()`/`date()`/`point()`, `'a' || 'b'` (use `+`), quantified path patterns `((a)-->(b)){1,3}` (use `-[:R*1..3]->`).
