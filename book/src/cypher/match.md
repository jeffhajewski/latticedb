# MATCH and Patterns

`MATCH` finds patterns in the graph. It is the primary way to read data.

## Node Patterns

Match all nodes:

```cypher
MATCH (n) RETURN n
```

Match nodes with a label:

```cypher
MATCH (p:Person) RETURN p.name
```

Match nodes with inline property filtering:

```cypher
MATCH (p:Person {name: "Alice"}) RETURN p
```

When an explicit index exists for the label/property pair, independent inline
equality patterns use it automatically, including parameterized values:

```cypher
MATCH (p:Person {email: $email}) RETURN p
```

Create the index through the C, Python, TypeScript, Go or Java database API before
running the query. Equality predicates in the immediately following `WHERE`
also use an available index:

```cypher
MATCH (p:Person)
WHERE p.email = $email
RETURN p
```

The comparison may be reversed or nested within an `AND` expression. `OR`
predicates remain scan-backed so the planner cannot discard rows from the
other branch.

The same index answers ranges and prefixes on its property (`<`, `<=`, `>`, `>=`
and `STARTS WITH`, several of them joined by `AND`), and an `ORDER BY` on it
with a `LIMIT`, ascending or descending, reads it in order. A relationship
type's index answers equality, ranges and prefixes for a pattern that starts
from the relationship, `MATCH (a)-[r:KNOWS]->(b) WHERE r.since >= 2020`; see
[Property Indexes](../guides/property-indexes.md#ranges-prefixes-and-sorting).

`MATCH (n)` with no label returns nodes in id order. A pattern that starts from
a relationship type with an unlabelled start node, `MATCH (a)-[r:KNOWS]->(b)`,
walks the relationships of that type and returns its rows in the order they are
stored, not grouped by `a`. No order is promised for either; add `ORDER BY`
where order matters.

### Label Expressions

`(n:A:B)` matches nodes with both labels. A label expression says more:

| Expression | Matches nodes |
|------------|---------------|
| `(n:A\|B)` | with `A` or `B` (also written `:A\|:B`) |
| `(n:A&B)` | with both, as `:A:B` |
| `(n:!A)` | without `A` |
| `(n:%)` | with at least one label; `(n:!%)`, with none |
| `(n:(A\|B)&!C)` | parentheses group; `!` binds tighter than `&`, and `&` than `\|` |

The labels joined by `&` at the top are scanned for as `:A:B` is; the rest is
checked on each node, so `(n:A|B)` reads every node. `:A:B` cannot be mixed with
the other operators; write `:A&B|C`. `CREATE` and `MERGE` take only labels to
give, `:A:B` or `:A&B`.

The same expressions test a value in `WHERE` or `RETURN`: `n:A|B` is true when
the node has `A` or `B`. On a relationship they test its type, so `r:KNOWS` is
`type(r) = 'KNOWS'` and `r:A&B` is false. A null gives null. Inside a list
comprehension a `|` ends the condition, so write `[x IN list WHERE x:(A|B) | x]`.

A relationship pattern takes alternative types, `-[:KNOWS|LIKES]->`, but not
`&`, `!` or `%`; test the type in a `WHERE` instead (`WHERE NOT r:KNOWS`).

## Variables

Parentheses bind a matched node to a variable:

```cypher
MATCH (person:Person)
RETURN person.name, person.age
```

Variables are used in `WHERE`, `RETURN`, `SET`, and other clauses to reference matched elements.

## Edge Patterns

Match edges between nodes:

```cypher
// Outgoing edge
MATCH (a:Person)-[:KNOWS]->(b:Person)
RETURN a.name, b.name

// Incoming edge
MATCH (a:Person)<-[:KNOWS]-(b:Person)
RETURN a.name, b.name

// Either direction
MATCH (a:Person)-[:KNOWS]-(b:Person)
RETURN a.name, b.name
```

### Edge Variables

Bind edges to variables to access their properties:

```cypher
MATCH (a)-[r:KNOWS]->(b)
RETURN a.name, r, b.name
```

### Edge Type Filtering

Match specific edge types:

```cypher
MATCH (a)-[:KNOWS]->(b) RETURN b
MATCH (a)-[:AUTHORED_BY]->(b) RETURN b
```

List several types with `|` to match a relationship of any of them:

```cypher
MATCH (a:Person {name: "Alice"})-[r:KNOWS|LIKES]->(b)
RETURN type(r), b.name
```

A relationship has one type, so `-[:KNOWS:LIKES]->` is a parse error. `|` is for
`MATCH` only: `CREATE` and `MERGE` need exactly one type.

## Multi-Hop Patterns

Chain patterns to traverse multiple hops:

```cypher
MATCH (chunk:Chunk)-[:PART_OF]->(doc:Document)-[:AUTHORED_BY]->(author:Person)
RETURN chunk.text, doc.title, author.name
```

## Variable-Length Paths

Match paths of varying length:

```cypher
// 1 to 3 hops
MATCH (a)-[*1..3]->(b) RETURN b

// Exactly 2 hops
MATCH (a)-[*2]->(b) RETURN b

// 2 or more hops
MATCH (a)-[*2..]->(b) RETURN b

// Any number of hops
MATCH (a)-[*]->(b) RETURN b
```

See [Variable-Length Paths](./variable-length-paths.md) for details.

## Multiple MATCH Clauses

Use multiple MATCH clauses to combine patterns:

```cypher
MATCH (a:Person {name: "Alice"})
MATCH (b:Person {name: "Bob"})
RETURN a, b
```

A node variable that is already bound can be named again, in a later `MATCH`, after
`WITH`, or later in the same pattern, and it stands for the same node. Labels and
properties written at the second mention are checked against that node:

```cypher
MATCH (a:Person {name: "Alice"})
MATCH (a)-[:KNOWS]->(b)
RETURN b.name

// A cycle back to the starting node
MATCH (a)-[:KNOWS]->(b)-[:KNOWS]->(c)-[:KNOWS]->(a)
RETURN a.name
```

A relationship variable cannot be matched again: `MATCH (a)-[r]->(b) MATCH
(c)-[r]->(d)` is rejected.

## Relationship Uniqueness

Within one `MATCH`, each relationship is used at most once, as Cypher specifies. A
pattern that walks out over an undirected relationship cannot come straight back
over it, so this does not return Alice as `c`:

```cypher
MATCH (a:Person {name: "Alice"})-[:KNOWS]-(b)-[:KNOWS]-(c)
RETURN c.name
```

The same holds across the comma-separated patterns of one `MATCH`, and for the
relationships a variable-length hop walks: a later relationship of the same `MATCH`
cannot use one of them again. Over the two-relationship cycle `x->y->x`:

```cypher
MATCH (a:C)-[:R*1..2]->(b)-[:R]->(c)
RETURN a.name, b.name, c.name
// x y x
// y x y
```

The last hop never reuses a relationship of the path before it, so this returns
two rows, not four. Separate `MATCH` clauses may reuse a relationship.

## Temporal Point-in-Time Queries (`AS OF`)

Append `AS OF <timestamp>` to any `MATCH` or `OPTIONAL MATCH` clause to evaluate
its entire pattern at a specific point in valid time:

```cypher
// Query who led each project on 2025-06-01 UTC
MATCH (e:Engineer)-[r:LEADS]->(p:Project) AS OF "2025-06-01T00:00:00Z"
RETURN e.name, p.name, r.valid_from, r.valid_to
```

The `AS OF` expression accepts:

- **Integer epoch milliseconds** (`1748736000000`)
- **ISO-8601 UTC date or timestamp strings** (`"2025-06-01"`, `"2025-06-01T00:00:00Z"`, or `"2025-06-01 00:00:00"`)
- **Parameters or scalar expressions** (`AS OF $snapshot_ms`)

### Half-Open Validity Semantics (`[valid_from, valid_to)`)

Every node and relationship bound in an `AS OF t` clause is checked against the
half-open validity interval `[valid_from, valid_to)`:

- `valid_from` (integer milliseconds or ISO-8601 string): inclusive start time. If
  absent or `null`, the entity is treated as valid from the beginning of time ($-\infty$).
- `valid_to` (integer milliseconds or ISO-8601 string): exclusive end time. If
  absent or `null`, the entity is treated as still active ($+\infty$).

An entity is visible at timestamp $t$ if and only if:

$$\text{valid\_from} \le t \quad \text{and} \quad (\text{valid\_to IS NULL} \;\lor\; t < \text{valid\_to})$$

Because the upper bound is exclusive, closing an older fact with `SET r_old.valid_to = $t`
and inserting its replacement with `valid_from: $t` in the same transaction leaves
zero overlap and zero gap at exact boundary $t$.

### Multi-Hop, Variable-Length, and `shortestPath` Pruning

`AS OF` applies uniformly across every physical operator generated for that `MATCH`
clause — including label/property index scans, single-hop expansions, variable-length
traversals (`*1..5`), and `shortestPath(...)`. During variable-length expansion and
BFS shortest-path search, expired intermediate relationships and expired intermediate
nodes are pruned immediately before traversing onward, so paths never bridge through
historical relationships that were inactive at $t$.

Separate `MATCH` clauses in the same query can inspect different moments in time to
compare historical and current graph state side by side:

```cypher
MATCH (p:Project {name: "Storage Engine"})<-[:LEADS]-(then_lead:Engineer) AS OF $t_before
MATCH (p)<-[:LEADS]-(now_lead:Engineer) AS OF $t_after
WHERE then_lead <> now_lead
RETURN p.name, then_lead.name AS previous_lead, now_lead.name AS current_lead
```
