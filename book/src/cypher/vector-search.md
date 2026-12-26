# Vector Search (`<=>`)

The `<=>` operator computes the distance between a stored vector embedding and a query vector. It integrates HNSW vector search into Cypher queries.

## Basic Usage

```cypher
MATCH (chunk:Chunk)
WHERE chunk.embedding <=> $query < 0.5
RETURN chunk.text
ORDER BY chunk.embedding <=> $query
LIMIT 10
```

This finds chunks whose embedding is within distance 0.5 of the query vector, sorted by proximity. The distance is measured with the metric the database was created with; see [Distance Metric](#distance-metric).

## How It Works

LatticeDB supports two ways to index vectors, and both work identically with `<=>`:

1. **Scoped per-`(Label, property)` vector indexes** — declare any number of
   independent vector indexes on `(Label, property)` pairs (for example,
   `Doc(title_vec)` with 384-dim cosine and `Doc(body_vec)` or `Image(clip_vec)`
   with 768-dim Euclidean or dot-product). A single node can carry multiple
   vector embeddings on different properties, and `CALL db.indexes()` lists
   every declared vector index alongside property and full-text indexes.
2. **Database-wide `embedding` index** — enabled when opening or creating a
   database with `enable_vectors` / `--enable-vector`, storing one vector per
   node under `n.embedding`. Scoped vector indexes and the database-wide
   `embedding` index can coexist in the same database.

Under the cosine metric, once committed, a stored vector reads back normalised
to unit length, because the index stores the normalised copy: a stored `[3, 4]`
returns as `[0.6, 0.8]`. Under the Euclidean and dot-product metrics vectors are
stored, and read back, as given.

On any indexed vector property (scoped `(Label, property)` or global
`embedding`), Cypher writes and maintains the index automatically:
`SET n.title_vec = $v`, and vector properties in a `CREATE`, `MERGE` or `SET +=`
map, store and index the vector, while `REMOVE n.title_vec` and
`SET n.title_vec = null` remove it; the node stays, and vector search no longer
returns it. See [Set a Node's Vector](mutations.md#set-a-nodes-vector).

A query vector must match the target index's dimensions and have finite
components. A vector containing NaN or infinity fails the query, as it fails
`set_vector`.

When `WHERE` contains a `<=>` predicate (`n.embedding <=> q < t`, `<= t`, or
`n.embedding <=> q` on its own, either as the whole `WHERE` or as an `AND`
branch of a conjunctive `WHERE`), with `q` a parameter, a list literal, or an
invariant `embed(...)` / `hashEmbed(...)` call and `t` a number or a parameter,
the cost-based planner can answer it with the two-tier HNSW index (evaluating
`embed(...)` once when the operator opens, traversing hot `VSQ8` quantized codes
with SIMD integer kernels, and exact-rescoring shortlist candidates against cold
`f32` vectors with zero recall loss). The rows the `MATCH` pattern produces are
the candidates, and the search looks only among their nodes:

- **With a threshold**: every candidate within it. `<` excludes a distance of
  exactly `t` and `<=` includes it. A null threshold matches nothing.
- **Under a `RETURN` with a `LIMIT`**, and no `DISTINCT` or aggregation in
  between: the `SKIP` + `LIMIT` nearest candidate nodes. An `ORDER BY` in between
  keeps this bound only when it sorts nearest first by the same distance, written
  as in the `WHERE` (`ORDER BY n.embedding <=> $q`, ascending) or as the alias of a
  `RETURN` item that is that distance, since the search returns its results in that
  order already. Any other `ORDER BY` makes the search find every candidate before
  sorting.
- **With neither**: the 100 nearest candidate nodes.

On a database created without a vector index there is no index to search, so a
`WHERE` of this form fails at planning with a message that says so: "This
database was created without a vector index, so `WHERE ... <=> ...` has no index
to search." (Before 0.18.1 the message was "Plan error: could not create
execution plan".) Opening the database with vectors enabled and its dimensions
set adds an index. The forms below that measure row by row still run there,
over an ordinary `embedding` property.

So the label narrows the search (`MATCH (c:Chunk)` returns Chunk nodes even when
other nodes are nearer), and a threshold query returns every match, however many.
When the candidates are few next to the index (fewer than about
`sqrt(ef_search × 32 × vectors)`: some 14,000 of 100,000), each one is measured,
which is exact. A larger set is searched through the HNSW graph with the set as
a filter; that stays approximate, so a candidate within the threshold can
occasionally be missed. Candidates the graph search could not reach are measured
directly when it runs out. When the pattern is a single labelled node,
`MATCH (n:Label) WHERE n.embedding <=> ...`, the label's index is that filter:
the search reads only as much of the label as it takes to tell that it is
large, so a label holding half of 100,000 nodes answers `LIMIT 10` in about
0.5 ms, and one holding 100 of them in 10 to 20 µs.

Any other form — such as a threshold expression (`< 0.25 * 2`), or a `<=>`
predicate nested under `OR` or `NOT` — is evaluated row by row, exactly, by
computing each candidate's distance. (Conjunctive `AND` predicates *are*
decomposed so HNSW can drive the query while residual `AND` terms filter the
matches, or another more selective index can drive the pattern first.) `<=>` has
the same precedence as the comparison operators and groups left to right, so
write the distance first, or in parentheses: `0.5 > n.embedding <=> $q` compares
`0.5 > n.embedding` first.

The `WHERE` of an `OPTIONAL MATCH`, of the short form of `EXISTS { ... }` or
`COUNT { ... }` (a pattern and a `WHERE`), of a pattern comprehension and of a
`WITH` is always checked row by row, so a `<=>` there needs a bound
(`WHERE n.embedding <=> $q < 0.5`). A bare `n.embedding <=> $q` there is refused
("A WHERE of only `<=>` ranks the rows of a MATCH by distance, which OPTIONAL
MATCH cannot do; give it a bound instead"). Each part of a `UNION` is planned as
a query of its own, so a `<=>` with a `LIMIT` there is the search it would be
alone; so is one under a named path (`MATCH p = (n:Chunk) WHERE n.embedding <=>
$q`), and the `MATCH` of a `CALL { }` subquery or of a whole query inside
`EXISTS`, `COUNT` or `COLLECT`, which searches once for each incoming row (see
[Subqueries](./with.md#subqueries-call--)).

`<=>` is also an ordinary expression. Outside such a search, in a `RETURN`, a
`WITH`, an `ORDER BY` or a combined `WHERE`, it computes the distance between its
two vectors with the database's metric (cosine in a database without a vector
index), and either side can be a property, a parameter or a list literal:

```cypher
RETURN [1.0, 0.0] <=> [0.0, 2.0] AS d   // 1.0 under cosine
```

For the nearest `k` across the whole database, whatever the labels, use the
`vector_search` API (`db.vector_search(vector, k=...)`). A `k` larger
than `ef_search` widens the search to `k`, so asking for 500 neighbours returns 500
when the database holds that many.

## Returning the Distance

Writing the search's own distance in the `RETURN`, the same way as in the `WHERE`
(same variable, property, and parameter, literal, or `embed(...)` / `hashEmbed(...)` call),
returns the distance the search already measured instead of computing it (or re-running the embedding model) again:

```cypher
MATCH (d:Doc)
WHERE d.embedding <=> embed($q) < 0.35
RETURN d.name, d.embedding <=> embed($q) AS dist
ORDER BY dist
LIMIT 10
```

The measured distance stays with its node: `WITH d` carries it on, while under
another name (`WITH d AS e`) it is computed again. It does not survive an
aggregation.

## Distance Metric

Each vector index (either a scoped `(Label, property)` index declared via
`create_node_vector_index` or the database-wide `embedding` index configured via
`lattice create --vector-metric=cosine|euclidean|dot_product` / `vector_metric`)
records its own metric, dimensions, `m`, and `ef_construction` when created.
Search, `<=>`, and transactional overlay scoring for that index all use its
configured metric. Smaller is always nearer.

| Metric | `<=>` returns | Range | `[1, 0] <=> [0, 2]` |
|--------|---------------|-------|---------------------|
| `cosine` (default) | 1 - cosine similarity | 0 (same direction) to 2 (opposite) | 1.0 |
| `euclidean` | the L2 distance, square root included | 0 and up | 2.236 (√5) |
| `dot_product` | the negated dot product | any number | 0.0 |

Under cosine, vectors are normalised when stored, so their length does not matter.
Under Euclidean and dot product they are stored as given, and their length counts.
With the dot-product metric a distance can be negative, so pick thresholds for the
metric in use: `< 0.5` means something different under each.

To change a database's metric, or its `m` and `ef_construction`, export it and
import it into a database created with the new settings.

## Ordering by Distance

Use `ORDER BY` to sort results by similarity:

```cypher
MATCH (n:Document)
WHERE n.embedding <=> $query < 1.0
RETURN n.title
ORDER BY n.embedding <=> $query
LIMIT 10
```

## Combining with Graph Traversal

The real power is combining vector search with graph patterns:

```cypher
MATCH (chunk:Chunk)-[:PART_OF]->(doc:Document)-[:AUTHORED_BY]->(author:Person)
WHERE chunk.embedding <=> $query < 0.5
RETURN doc.title, chunk.text, author.name
ORDER BY chunk.embedding <=> $query
LIMIT 10
```

This finds similar chunks, then traverses to their documents and authors — all in one query.

## Combining with Full-Text Search

```cypher
MATCH (chunk:Chunk)-[:PART_OF]->(doc:Document)
WHERE chunk.embedding <=> $query < 0.5
  AND doc.content @@ "neural networks"
RETURN doc.title, chunk.text
ORDER BY chunk.embedding <=> $query
```

## Parameter Binding

Pass the query vector as a parameter:

**Python:**
```python
results = db.query(
    "MATCH (n) WHERE n.embedding <=> $q < 0.5 RETURN n",
    parameters={"q": query_vector}
)
```

**TypeScript:**
```typescript
const results = await db.query(
  "MATCH (n) WHERE n.embedding <=> $q < 0.5 RETURN n",
  { q: new Float32Array([0.1, 0.2, ...]) }
);
```
