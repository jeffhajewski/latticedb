# Examples

## Start Here

If you want the fastest possible first run:

- use [cli/README.md](cli/README.md) for a copy-paste CLI walkthrough
- use [../docs/getting_started.md](../docs/getting_started.md) for the shortest path by language
- use [sample-graph/README.md](sample-graph/README.md) for a generated 1,072-node citation graph to query against

## Graph, Vector, and Full-Text Retrieval Demo

This example uses a research-paper citation graph to show how graph traversal, vector similarity, and BM25 full-text search complement each other in one local database. The workflow happens to be Graph RAG, but the point of the demo is to illustrate LatticeDB's underlying graph/vector/text primitives rather than define the database as a RAG product.

## What This Shows

1. **Vector Search** finds semantically similar papers — but misses foundational works and the broader research landscape
2. **Graph Traversal** follows citations, co-authorship, and topic links to discover papers that vector similarity alone cannot surface
3. **Full-Text Search** adds keyword precision for exact terminology
4. **Graph RAG** is one way to combine those primitives to build richer context for an LLM

## Running the Retrieval Demos

### Zig (`build.zig.zon`)

```bash
cd examples/zig
zig build run
```

### Python

```bash
cd examples/python
pip install latticedb numpy
python paper_graph_rag.py
```

### TypeScript

```bash
cd examples/ts
npm install
npm run paper-graph-rag
```

### Go

Build the shared library from the repo root first, then run with the `repolocal`
build tag so the binding links against `zig-out/lib` in this checkout:

```bash
zig build shared
cd examples/go
go run -tags repolocal .
```

Without the tag, the binding finds the library through pkg-config. That works
after installing it with `zig build install --prefix <prefix>` and pointing
`PKG_CONFIG_PATH` at `<prefix>/lib/pkgconfig`.

### With LLM Answers (Optional)

Set `ANTHROPIC_API_KEY` to compare LLM answers using vector-only vs graph-expanded context:

```bash
# Python
pip install anthropic
ANTHROPIC_API_KEY=sk-... python paper_graph_rag.py

# TypeScript
ANTHROPIC_API_KEY=sk-... npm run paper-graph-rag
```

### With Real Embeddings (Optional)

By default the examples use hash-based embeddings (no external services needed). These are bag-of-words vectors: texts that share words get nearby vectors, but synonyms and paraphrases do not. For real embeddings via Ollama, in the Python demo:

```bash
ollama serve
ollama pull nomic-embed-text
python paper_graph_rag.py --ollama
```

The demo posts to `http://localhost:11434/api/embeddings`; the embedding client takes the full URL of the endpoint, not the server's base URL.

## The Key Insight

With the default hash embeddings, vector search returns 5 papers for "How can retrieval improve large language model accuracy?" — but by traversing the citation graph, author connections, and full-text keyword matches, the graph-expanded workflow discovers 9 additional papers (14 total) including foundational works like "Attention Is All You Need" and the latest Graph RAG research. These are papers that word-overlap similarity misses because their abstracts use different vocabulary, but the citation graph reveals they are deeply connected to the query topic. With real embeddings the vector results change, and so do the counts.

When both sets of context are sent to an LLM, the graph-expanded answer has more to draw on — it can trace the evolution from transformers through RAG to Graph RAG, cite foundational papers, and identify the current research frontier. The broader point is that LatticeDB lets one local application combine relationship, semantic, and text retrieval over the same data without splitting the workload across separate systems.
