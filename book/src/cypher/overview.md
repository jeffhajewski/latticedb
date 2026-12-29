# Cypher Overview

LatticeDB uses the Cypher query language for graph operations. Cypher is a declarative language where you describe patterns to match and operations to perform, rather than specifying how to execute them.

## Syntax at a Glance

Nodes are written in parentheses, edges in square brackets:

```cypher
// Match a pattern
MATCH (person:Person)-[:KNOWS]->(friend:Person)
WHERE person.name = "Alice"
RETURN friend.name
```

## Coming from Neo4j or SQL (`DO` vs `DON'T`)

LatticeDB is an embedded graph + HNSW vector + BM25 engine rather than a Neo4j server. If you (or an AI coding agent) know Neo4j or SQL, use these native LatticeDB idioms instead of server DDL or plugin procedures:

| Avoid (Neo4j / SQL Construct) | Use in LatticeDB Instead |
|-------------------------------|--------------------------|
| `CREATE INDEX FOR (n:Person) ON (n.name)` / `DROP INDEX` | Declare indexes through the SDK (`create_node_property_index`, `create_node_fts_index`, `create_node_vector_index`); inspect via `CALL db.indexes()` |
| `CALL db.index.vector.queryNodes(...)` or `cosineSimilarity()` | `<=>` vector distance operator (smaller = closer): `WHERE n.embedding <=> $vec < 0.35 ORDER BY n.embedding <=> $vec LIMIT 10` |
| External embedding call before every vector query | Inline native GGUF embedding & reranking: `WHERE n.embedding <=> embed($q, 'bge-small') < 0.45` and `rerank($q, n.text)` |
| `CALL db.index.fulltext.queryNodes(...)` | Declare an FTS index on `(Label, prop)`, then use `@@`: `WHERE n.text @@ '"exact phrase" OR prefix* -excluded'` |
| `elementId(n)` | `id(n)` (returns the 64-bit integer node or relationship ID) |
| `'a' \|\| 'b'` or `CONCAT(a, b)` | `'a' + 'b'` (works for both strings and lists) |
| `len(s)` / `char_length(s)` | `size(x)` for string character count or list length (`length(p)` is path hop count) |
| `datetime()` / `date()` temporal types | Store Unix epoch millisecond `i64` properties (`valid_from`, `valid_to`) and query point-in-time with `MATCH (a)-[r]->(b) AS OF $ts_ms` |
| `CALL apoc.*` / `CALL gds.*` | Built-in `CALL algo.pageRank(...)`, `CALL algo.leiden(...)`, `CALL algo.louvain(...)`, `CALL algo.wcc(...)`, `CALL algo.degree(...)`, `CALL algo.ppr(...)`, `CALL algo.shortestPath(...)`, and `CALL db.retrieveContext(...)` |
| `LOAD CSV FROM ...` | `lattice import` CLI or SDK `batch_insert_nodes` / `batch_insert_edges` (~2.09M nodes/s) |

## Supported Clauses

| Clause | Purpose |
|--------|---------|
| [MATCH](./match.md) | Find patterns in the graph (including point-in-time `MATCH ... AS OF <ms_or_iso8601>`) |
| [WHERE](./where.md) | Filter results with conditions |
| [RETURN](./return.md) | Specify output columns |
| [CREATE](./mutations.md) | Create nodes and edges |
| [SET](./mutations.md) | Update properties and labels |
| [DELETE](./mutations.md) | Remove nodes and edges |
| [REMOVE](./mutations.md) | Remove properties and labels |
| [MERGE](./merge.md) | Match or create a pattern |
| [WITH](./with.md) | Chain query parts, pipe results |
| [UNWIND](./unwind.md) | Expand lists into rows |
| OPTIONAL MATCH | Match a pattern, or keep the row with nulls when it is absent |
| UNION / UNION ALL | Combine the rows of queries with the same columns |
| FOREACH | Run `CREATE`, `SET`, `MERGE`, `DELETE`, `REMOVE` or a nested `FOREACH` for each element of a list |
| [CALL { }](./with.md#subqueries-call--) | Run a subquery once for each row |
| CALL db.* / algo.* | Built-in catalog, observability, graph algorithm, and GraphRAG procedures (see below) |
| ORDER BY | Sort results, with `NULLS FIRST` or `NULLS LAST` |
| LIMIT | Limit number of results |
| SKIP | Skip first N results |
| EXPLAIN / PROFILE | Inspect the physical execution plan (`EXPLAIN`), or run the query with per-operator row and timing telemetry (`PROFILE`) |

A query may begin with `MATCH`, `OPTIONAL MATCH`, `CREATE`, `MERGE`, `UNWIND`,
`WITH`, `RETURN`, `CALL` or `FOREACH`; `RETURN 1 + 2` on its own returns one row.
Only a `RETURN`, or a catalog `CALL` that is the whole query, gives a query
columns: a query without one, such as a bare `CREATE`, `MERGE`, `SET`, `DELETE`
or `FOREACH`, returns no columns and no rows. Add a `RETURN` to get values back.

```cypher
MATCH (p:Person)
OPTIONAL MATCH (p)-[:MANAGES]->(r:Person)
RETURN p.name AS name, collect(r.name) AS reports
UNION
MATCH (t:Team) RETURN t.name AS name, [] AS reports
```

```cypher
MATCH (a:Person {name: "Alice"})
FOREACH (tag IN ["admin", "owner"] | CREATE (a)-[:HAS]->(:Tag {name: tag}))
```

A `CALL` of a built-in procedure that is the whole query returns its columns;
inside a larger query it names them with `YIELD`:

```cypher
CALL db.labels() YIELD label
RETURN label ORDER BY label
```

### Built-in Procedures (`CALL`)

| Procedure | Yielded Columns | Description |
|-----------|-----------------|-------------|
| `CALL db.labels()` | `label` | Every node label currently present in the graph |
| `CALL db.relationshipTypes()` | `relationshipType` | Every relationship type currently present in the graph |
| `CALL db.propertyKeys()` | `propertyKey` | Every distinct property key present on any node or relationship |
| `CALL db.indexes()` | `type`, `entityType`, `labelOrType`, `property`, `encoding` | Every declared `property`, `fulltext`, and `vector` (`hnsw_sq8_f32` / `hnsw_f32`) index |
| `CALL db.metrics()` | `name`, `category`, `value` | Live storage, buffer pool, WAL, transaction, query cache, stream, and microsecond latency metrics |
| `CALL algo.ppr(seeds[, options])` | `node`, `nodeId`, `score`, `hop`, `isSeed` | Forward-Push Local Personalized PageRank from a seed node, node ID, or list (`{damping, epsilon, maxHops, maxResults, penalizeHubs}`) |
| `CALL algo.shortestPath(source, target[, options])` | `step`, `node`, `nodeId`, `edge`, `edgeId`, `relationshipType` | Unweighted BFS shortest path (`{maxHops, direction: 'outgoing' \| 'incoming' \| 'both', relationshipType}`) |
| `CALL algo.pageRank([options])` | `node`, `nodeId`, `score` | Sub-10ms CSR global PageRank centrality (`{damping, iterations, tolerance, label, relationshipType}`) |
| `CALL algo.leiden([options])` | `node`, `nodeId`, `communityId`, `modularity` | Leiden community detection with connectivity refinement (`{resolution, maxPasses, label, relationshipType}`) |
| `CALL algo.louvain([options])` | `node`, `nodeId`, `communityId`, `modularity` | Multi-level Louvain modularity community detection (`{resolution, maxPasses, label, relationshipType}`) |
| `CALL algo.wcc([options])` | `node`, `nodeId`, `componentId` | Weakly Connected Components (`{label, relationshipType}`) |
| `CALL algo.degree([options])` | `node`, `nodeId`, `inDegree`, `outDegree`, `degree` | Exact incoming, outgoing, and total degree centrality (`{label, relationshipType}`) |
| `CALL db.retrieveContext(queryText[, options])` | `rank`, `node`, `nodeId`, `score`, `hop`, `isSeed`, `renderedText`, `estimatedTokens` | One-call hybrid BM25 + HNSW vector + RRF + Local PPR token-budgeted GraphRAG retrieval (`{maxHops, maxNodes, maxTokens, useHashEmbed, useLocalEmbed, embedModel, useLocalRerank, rerankModel, ftsLabel, ftsProperty, vectorLabel, vectorProperty, seeds, penalizeHubs, activeOnly, asOfMs, windowStartMs, windowEndMs, windowStrict, filterProperty, filterValue}`) |

Yielded `node` and `edge` variables bind as first-class graph entities, so downstream `WHERE` and `RETURN` expressions can project `node.title`, `labels(node)`, `id(node)`, and `type(edge)` directly.

### Plan Inspection (`EXPLAIN` and `PROFILE`)

Prefix any query with `EXPLAIN` to build and return its indented physical
operator plan (`operator`, `details`) without executing mutations:

```cypher
EXPLAIN MATCH (c:Chunk)-[:PART_OF]->(d:Document)
WHERE c.embedding <=> $q < 0.4 AND d.content @@ "graph"
RETURN d.title
```

Prefix any query with `PROFILE` to execute it normally and return per-operator
telemetry (`operator`, `details`, `rows`, `elapsed_us`), including
`[sq8_eval=..., f32_rescored=...]` on two-tier `VectorSearch` operators.

### Expressions beyond the basics

| Construct | Example |
|-----------|---------|
| `CASE` | `CASE WHEN n.age >= 18 THEN 'adult' ELSE 'minor' END`, `CASE n.kind WHEN 'a' THEN 1 END` |
| Indexing and slicing | `list[0]`, `list[-1]`, `list[1..3]`, `map['key']`, `n[$prop]` |
| List comprehension | `[x IN list WHERE x > 0 \| x * 2]` |
| List predicates | `all(x IN list WHERE x > 0)`, `any(...)`, `none(...)`, `single(...)` |
| `reduce` | `reduce(total = 0, x IN list \| total + x)` |
| Pattern predicate | `WHERE (n)-[:KNOWS]->()`, `WHERE NOT (n)-->()` |
| `EXISTS { }`, `COUNT { }`, `COLLECT { }` | `EXISTS { (n)-[:KNOWS]->(m) WHERE m.age > 30 }`, `COUNT { (n)--() }`, `COLLECT { MATCH (n)-->(m) RETURN m.name ORDER BY m.name }`; see [Subqueries in expressions](./with.md#subqueries-in-expressions-exists-count-collect) |
| Pattern comprehension | `[(n)-[:KNOWS]->(m) WHERE m.age > 30 \| m.name]` |
| Named path | `MATCH p = (a)-[:KNOWS*]->(b) RETURN length(p), nodes(p), relationships(p)` |
| Shortest path | `MATCH p = shortestPath((a)-[:KNOWS*]-(b))`; see [Shortest Paths](./variable-length-paths.md#shortest-paths) |
| Label test | `n:Person`, `n:Person:Admin`, `n:Person\|Robot`, `n:!Admin`; `r:KNOWS` tests a relationship's type; see [Label Expressions](./match.md#label-expressions) |
| `exists()` on a property | `exists(n.email)`, the same as `n.email IS NOT NULL` |
| Map projection | `n {.name, .age, friends: size(fs)}`, `n {.*}`; see [RETURN](./return.md) |
| `RETURN *`, `WITH *` | every variable in scope; see [RETURN](./return.md) |
| Literals | `0x1F`, `0o17`, `.5`, `` `a name with spaces` `` |

## Not Supported

These parts of Cypher are not implemented. Each fails before the query runs,
with an error that names it:

- quantified and parenthesised path patterns, such as `((a)-->(b)){1,3}` or
  `(x) ((a)-->(b))+`, and quantified relationships such as `-[:R]->{1,3}` or
  `-[:R]->+`; use a variable-length relationship `-[:R*1..3]->`
- `&`, `!` and `%` in a relationship's types, as in `-[:!KNOWS]->`; use
  `WHERE NOT r:KNOWS`
- `WHERE` inside a pattern, as in `(n WHERE n.age > 30)`
- writing inside `EXISTS { }`, `COUNT { }` or `COLLECT { }`
- `CALL { } IN TRANSACTIONS`, `OPTIONAL CALL`, and user-defined procedures other
  than the built-in `db.*` and `algo.*` procedures above
- `LOAD CSV`; import files with `lattice import` or through the API
- type predicates (`x IS :: INTEGER`) and `||` for concatenation (use `+`)
- schema and administration statements: `CREATE INDEX`, `CREATE CONSTRAINT`,
  `DROP`, `SHOW`, `USE`, `GRANT` and the like. Indexes are created through the
  API (`EXPLAIN` and `PROFILE` *are* supported).
- the GQL clauses `FINISH`, `FILTER`, `LET` and `INSERT`, and the legacy `START`
- temporal and spatial values and the functions on them (`date()`, `point()`)
- an integer with a leading zero, `012`: openCypher 9 read it as octal and other
  dialects as decimal, so it is refused with a message giving both; write `12`,
  or `0o12` for octal. Floats may start with zero (`01.5`).

The limits of `shortestPath` are listed under
[Shortest Paths](./variable-length-paths.md#shortest-paths).

## Errors

A query that fails says where and why: the stage that refused it (parse,
semantic, plan or execution), a diagnostic code, a message, and the line and column
of the part of the query at fault. A plan error has no line and column; its
message names the part instead, as in "ORDER BY item 2 aggregates, but the
RETURN does not return that aggregate". The CLI prints the place with a marker
under that part:

```text
$ lattice exec db.lattice --query="RETURN 1/0"
Error: Execution error (DivisionByZero) at 1:9: Division by zero: 1 / 0
  1 | RETURN 1/0
    |         ^
$ lattice exec db.lattice --query="RETURN 1 LIMIT -1"
Error: Execution error (TypeError) at 1:16: SKIP and LIMIT take a non-negative integer, but this is -1
  1 | RETURN 1 LIMIT -1
    |                ^
$ lattice exec db.lattice --query="RETURN \$nope"
Error: Execution error (ParameterNotFound) at 1:8: Parameter $nope was not given a value
  1 | RETURN $nope
    |        ^^^^^
```

The bindings carry the same fields on their query error (in Python,
`LatticeQueryError` with `stage`, `diagnostic_code` and `location`), and the C API
returns them through `lattice_query_last_error_*`:

```python
from latticedb import LatticeQueryError

try:
    db.query("RETURN 1/0")
except LatticeQueryError as e:
    print(e, e.code, e.stage, e.diagnostic_code, e.location)
# Division by zero: 1 / 0 -1 execution DivisionByZero {'line': 1, 'column': 9, 'length': 1}
```

The error code tells what kind of failure it was:

| Failure | Code |
|---------|------|
| Parse or semantic error (syntax, unknown function, wrong argument count) | `LATTICE_ERROR_INVALID_ARG` (-6) |
| Plan or execution error in the query (division by zero, type error, overflow) | `LATTICE_ERROR` (-1) |
| `DELETE` of a node that still has relationships | `LATTICE_ERROR_HAS_RELATIONSHIPS` (-17), as from `lattice_node_delete` |
| A write to a node or relationship that does not exist, or was deleted earlier in the query | `LATTICE_ERROR_NOT_FOUND` (-4), as from `lattice_edge_create` |
| The storage underneath failed while the query read or wrote | `LATTICE_ERROR_IO` (-2) |
| Memory ran out | `LATTICE_ERROR_OUT_OF_MEMORY` (-13) |

A failure to read stored data fails the query. It is never read as null, so a
`WHERE` cannot quietly drop a row because a read failed. Null stands only for
what is really absent: a missing property, a deleted node or relationship, a
property name the database has never seen, or a parameter passed as null.

## LatticeDB Extensions

LatticeDB extends Cypher with two operators for search:

### Vector Distance (`<=>`)

Find nodes with similar embeddings:

```cypher
MATCH (chunk:Chunk)
WHERE chunk.embedding <=> $query_vector < 0.5
RETURN chunk.text
ORDER BY chunk.embedding <=> $query_vector
```

See [Vector Search](./vector-search.md) for details.

### Full-Text Search (`@@`)

Search indexed text content:

```cypher
MATCH (doc:Document)
WHERE doc.content @@ "neural networks"
RETURN doc.title
```

See [Full-Text Search](./full-text-search.md) for details.

## Expressions

### Operators

| Category | Operators |
|----------|-----------|
| Comparison | `=`, `<>`, `<`, `<=`, `>`, `>=` |
| Logical | `AND`, `OR`, `NOT`, `XOR` |
| Arithmetic | `+`, `-`, `*`, `/`, `%`, `^` |
| String | `CONTAINS`, `STARTS WITH`, `ENDS WITH`, `=~` (regular expression) |
| List | `IN` |
| Null | `IS NULL`, `IS NOT NULL` |
| Search | `<=>` (vector distance), `@@` (full-text) |

### Functions

| Function | Description |
|----------|-------------|
| `id(node)` | Get node ID |
| `coalesce(a, b, ...)` | Return first non-null value |
| `abs(x)` | Absolute value |
| `size(x)` | Length of a list, or characters in a string |
| `toInteger(x)` | Convert to integer |
| `toFloat(x)` | Convert to float |
| `embed(text[, model])` | Generate an L2-normalized vector inline via the built-in GGUF BERT engine (default `'bge-small'`, 384-d) |
| `hashEmbed(text[, dims])` | Generate a deterministic offline feature-hashed vector (default `128`-d) |
| `rerank(query, text[, model])` | Score candidate text against `query` in `[0.0, 1.0]` via the built-in GGUF cross-encoder (`'ms-marco-minilm'`) |
| `rrf(rank1, rank2, ...)` | Reciprocal Rank Fusion score over 1-based positive ranks (`k = 60`, nulls contribute `0.0`) |

Function names are not case-sensitive. See [Functions](./functions.md) for the
full list.

### Aggregations

| Function | Description |
|----------|-------------|
| `count(x)` | Count non-null values |
| `count(*)` | Count rows |
| `sum(x)` | Sum values |
| `avg(x)` | Average values |
| `min(x)` | Minimum value |
| `max(x)` | Maximum value |
| `collect(x)` | Collect into list |

See [Aggregations](./aggregations.md) for details.

## Parameters

Use `$name` syntax to pass values safely:

```cypher
MATCH (n:Person) WHERE n.name = $name RETURN n
```

See [Parameters](./parameters.md) for language-specific binding.
