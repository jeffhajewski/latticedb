# Quick Start

This guide walks through creating a small knowledge graph with documents and authors, storing embeddings, indexing text, and querying across all three search modes.

## The fastest thing that works

Before the full example, here is the smallest one. Pass `:memory:` as the path and
you get a real database with nothing to create and nothing to clean up:

```python
from latticedb import Database

with Database(":memory:") as db:
    db.query("CREATE (a:Person {name: 'Alice'})")
    print(db.query("MATCH (p:Person) RETURN p.name"))
```

Everything works the same as a database on disk — transactions, indexes, vector
and text search — it just disappears when you close it. It is the easiest way to
try a query, and it is what tests usually want. See
[In-Memory Databases](../configuration/in-memory.md).

Swap `":memory:"` for a filename when you want to keep the results.

## Python

```python
from latticedb import Database
from latticedb.embedding import hash_embed

with Database("knowledge.db", create=True, enable_vectors=True, vector_dimensions=128) as db:

    # --- Build the graph ---
    db.create_node_fts_index("Chunk", "text")

    with db.write() as txn:
        # Create authors
        alice = txn.create_node(labels=["Person"], properties={"name": "Alice", "field": "ML"})
        bob = txn.create_node(labels=["Person"], properties={"name": "Bob", "field": "Systems"})
        txn.create_edge(alice.id, bob.id, "COLLABORATES_WITH")

        # Create documents with chunks
        for title, text, author in [
            ("Attention Is All You Need", "The transformer architecture uses self-attention...", alice),
            ("Scaling Laws for LLMs", "We find that model performance scales predictably...", alice),
            ("Log-Structured Merge Trees", "LSM trees optimize write-heavy workloads...", bob),
        ]:
            doc = txn.create_node(labels=["Document"], properties={"title": title})
            chunk = txn.create_node(labels=["Chunk"], properties={"text": text})

            # The chunk's text is indexed because Chunk.text was declared above.
            txn.set_vector(chunk.id, "embedding", hash_embed(text, dimensions=128))

            txn.create_edge(chunk.id, doc.id, "PART_OF")
            txn.create_edge(doc.id, author.id, "AUTHORED_BY")

        txn.commit()

    # --- Query: vector search + text match + graph traversal ---
    results = db.query("""
        MATCH (chunk:Chunk)-[:PART_OF]->(doc:Document)-[:AUTHORED_BY]->(author:Person)
        WHERE chunk.embedding <=> $query < 0.5
        RETURN doc.title, chunk.text, author.name
        ORDER BY chunk.embedding <=> $query
        LIMIT 5
    """, parameters={"query": hash_embed("transformer attention mechanism", dimensions=128)})

    for row in results:
        print(f"{row['doc.title']} by {row['author.name']}")

    # --- Full-text search ---
    for r in db.fts_search("Chunk", "text", "self-attention transformer"):
        print(f"Node {r.node_id}: score={r.score:.4f}")

    # --- Aggregations ---
    stats = db.query("""
        MATCH (doc:Document)-[:AUTHORED_BY]->(p:Person)
        RETURN p.name, count(doc) AS papers
        ORDER BY papers DESC
    """)
    for row in stats:
        print(f"{row['p.name']}: {row['papers']} papers")
```

## TypeScript

```typescript
import { Database } from "@hajewski/latticedb";
import { hashEmbed } from "@hajewski/latticedb/embedding";

const db = new Database("knowledge.db", {
  create: true,
  enableVectors: true,
  vectorDimensions: 128,
});
await db.open();

// Build a graph
await db.write(async (txn) => {
  const alice = await txn.createNode({
    labels: ["Person"],
    properties: { name: "Alice", field: "ML" },
  });
  const doc = await txn.createNode({
    labels: ["Document"],
    properties: { title: "Attention Is All You Need" },
  });
  const chunk = await txn.createNode({
    labels: ["Chunk"],
    properties: { text: "The transformer architecture uses self-attention..." },
  });

  await txn.setVector(chunk.id, "embedding", hashEmbed("transformer self-attention", 128));

  await txn.createEdge(chunk.id, doc.id, "PART_OF");
  await txn.createEdge(doc.id, alice.id, "AUTHORED_BY");
});

// Query across vector search + graph traversal
const results = await db.query(
  `MATCH (chunk:Chunk)-[:PART_OF]->(doc:Document)-[:AUTHORED_BY]->(author:Person)
   WHERE chunk.embedding <=> $query < 0.5
   RETURN doc.title, chunk.text, author.name
   ORDER BY chunk.embedding <=> $query
   LIMIT 5`,
  { query: hashEmbed("attention mechanism", 128) }
);

for (const row of results.rows) {
  console.log(`${row["doc.title"]} by ${row["author.name"]}`);
}

await db.close();
```

## Java

```java
import io.latticedb.*;
import java.util.List;
import java.util.Map;

try (Database db = Database.open("knowledge.db",
        OpenOptions.defaults().create(true).enableVectors(true).vectorDimensions(128))) {

    db.createNodeFtsIndex("Chunk", "text");

    db.write(txn -> {
        Node alice = txn.createNode(List.of("Person"), Map.of("name", "Alice", "field", "ML"));
        Node doc = txn.createNode(List.of("Document"), Map.of("title", "Attention Is All You Need"));
        String text = "The transformer architecture uses self-attention...";
        Node chunk = txn.createNode(List.of("Chunk"), Map.of("text", text));

        txn.setVector(chunk.id(), "embedding", Embedding.hashEmbed(text, 128));
        txn.createEdge(chunk.id(), doc.id(), "PART_OF");
        txn.createEdge(doc.id(), alice.id(), "AUTHORED_BY");
        return null;
    });

    QueryResult results = db.query(
            "MATCH (chunk:Chunk)-[:PART_OF]->(doc:Document)-[:AUTHORED_BY]->(author:Person) " +
            "WHERE chunk.embedding <=> $query < 0.5 " +
            "  AND chunk.text @@ \"self-attention\" " +
            "RETURN doc.title AS title, chunk.text AS text, author.name AS author " +
            "ORDER BY chunk.embedding <=> $query LIMIT 5",
            Map.of("query", Embedding.hashEmbed("attention mechanism", 128)));

    for (Map<String, Object> row : results.rows()) {
        System.out.println(row.get("title") + " by " + row.get("author"));
    }
}
```

## Next Steps

- [Core Concepts](./concepts.md) — understand the data model
- [Cypher Overview](../cypher/overview.md) — learn the query language
- [Data Export](../guides/data-export.md) — export to JSON, JSONL, CSV, or DOT
- [Building a RAG System](../guides/rag-system.md) — end-to-end tutorial
