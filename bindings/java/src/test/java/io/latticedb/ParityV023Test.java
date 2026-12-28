package io.latticedb;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.*;

class ParityV023Test {

    @Test
    void batchWritesEntityResolutionAndGraphRagRecencyImportance() {
        try (Database db = Database.open(":memory:", OpenOptions.defaults().create(true))) {
            db.createNodePropertyIndex("Entity", "name");
            db.createNodeFtsIndex("Entity", "name");
            db.createNodeFtsIndex("Memory", "text");

            ResolveEntityResult missing = db.resolveEntity(
                    "Entity",
                    "NonExistentDb",
                    ResolveEntityOptions.defaults().createIfMissing(false).recordAlias(false));
            assertFalse(missing.found());
            assertFalse(missing.created());
            assertEquals(EntityMatchKind.NONE, missing.matchKind());

            db.write(tx -> {
                ResolveEntityResult pg = tx.resolveEntity("Entity", "PostgreSQL");
                assertTrue(pg.created());
                assertEquals(EntityMatchKind.CREATED, pg.matchKind());

                ResolveEntityResult folded = tx.resolveEntity("Entity", "Postgre-SQL");
                assertFalse(folded.created());
                assertEquals(pg.nodeId(), folded.nodeId());
                assertEquals(EntityMatchKind.EXACT, folded.matchKind());

                ResolveEntityResult fuzzy = tx.resolveEntity("Entity", "PostgrSQL");
                assertFalse(fuzzy.created());
                assertEquals(pg.nodeId(), fuzzy.nodeId());
                assertEquals(EntityMatchKind.FUZZY, fuzzy.matchKind());

                ResolveEntityResult aliasHit = tx.resolveEntity("Entity", "PostgrSQL");
                assertEquals(pg.nodeId(), aliasHit.nodeId());
                assertEquals(EntityMatchKind.ALIAS, aliasHit.matchKind());

                ResolveEntityResult lt = tx.resolveEntity("Entity", "LatticeDB");
                assertTrue(lt.created());

                Map<String, Object> edgeProps = new LinkedHashMap<>();
                edgeProps.put("speedup", 3.45);
                edgeProps.put("omitted", null);
                List<Long> edgeIds = tx.batchInsertEdges(List.of(
                        EdgeSpec.of(lt.nodeId(), pg.nodeId(), "BENCHMARKED_AGAINST", edgeProps),
                        EdgeSpec.of(pg.nodeId(), lt.nodeId(), "INSPIRES")));
                assertEquals(2, edgeIds.size());
                return null;
            });

            QueryResult relRows = db.query(
                    "MATCH (a:Entity)-[r:BENCHMARKED_AGAINST]->(b:Entity) RETURN a.name AS a, b.name AS b, r.speedup AS s",
                    Map.of());
            assertEquals(1, relRows.rows().size());
            assertEquals("LatticeDB", relRows.rows().get(0).get("a"));
            assertEquals("PostgreSQL", relRows.rows().get(0).get("b"));
            assertEquals(3.45, ((Number) relRows.rows().get(0).get("s")).doubleValue(), 1e-6);

            long dayMs = 86_400_000L;
            long nowMs = 100L * dayMs;
            List<Long> memIds = db.write(tx -> tx.batchInsertNodes(List.of(
                    NodeSpec.of("Memory", Map.of(
                            "text", "Architecture decision on vector quantization",
                            "valid_from", nowMs - 30L * dayMs,
                            "importance", 0.1)),
                    NodeSpec.of("Memory", Map.of(
                            "text", "Architecture decision on vector quantization two-tier SQ8",
                            "valid_from", nowMs,
                            "importance", 2.5)))));
            assertEquals(2, memIds.size());

            ContextResult ctx = db.retrieveContext(new ContextOptions()
                    .query("Architecture decision vector quantization")
                    .recencyHalfLifeMs(2L * dayMs)
                    .referenceTimeMs(nowMs)
                    .importanceProperty("importance")
                    .importanceWeight(1.0));
            assertEquals(2, ctx.nodes().size());
            assertEquals(memIds.get(1).longValue(), ctx.nodes().get(0).id());
            assertTrue(ctx.nodes().get(0).score() > ctx.nodes().get(1).score() * 10.0);
        }
    }

    @Test
    void nativeGgufEmbeddingsRerankingTemporalIndexerAndChatMemory(@TempDir Path tempDir) throws IOException {
        Path ggufPath = tempDir.resolve("synthetic_bert.gguf");
        writeSyntheticBertGguf(ggufPath);
        String modelPath = ggufPath.toAbsolutePath().toString();

        Embedding.LocalModelInfo info = Embedding.localModelInfo(modelPath, false);
        assertEquals(8, info.dimensions());
        assertTrue(Set.of("apple_metal_amx", "apple_accelerate_amx", "simd_cpu").contains(info.backend()));

        float[] vHello = Embedding.localEmbed("hello world", modelPath);
        assertEquals(8, vHello.length);
        double normSq = 0.0;
        for (float f : vHello) normSq += (double) f * f;
        assertEquals(1.0, Math.sqrt(normSq), 1e-4);

        float[][] batch = Embedding.localEmbedBatch(List.of("hello world", "graph vector"), modelPath);
        assertEquals(2, batch.length);
        for (int i = 0; i < 8; i++) {
            assertEquals(vHello[i], batch[0][i], 1e-4f);
        }

        float[] rerankScores = Embedding.localRerank(
                "hello world",
                List.of("hello world", "graph vector"),
                modelPath);
        assertEquals(2, rerankScores.length);
        assertTrue(rerankScores[0] > rerankScores[1]);

        Embedding.LocalEmbedder localEmbedder = new Embedding.LocalEmbedder(modelPath, false);
        assertEquals(8, localEmbedder.dimensions());

        try (Database db = Database.open(":memory:",
                OpenOptions.defaults().create(true).enableVectors(true).vectorDimensions(8))) {
            db.createNodeFtsIndex("Fact", "text");

            try (AutoEmbedder pipeline = db.autoEmbedLocal("Note", "text", localEmbedder)
                    .vectorProperty("vec")
                    .build()) {
                List<Long> noteIds = db.write(tx -> tx.batchInsertNodes(List.of(
                        NodeSpec.of("Note", Map.of("text", "hello world")),
                        NodeSpec.of("Note", Map.of("text", "graph vector")))));
                assertEquals(2, pipeline.backfill());

                List<VectorSearchResult> hits = db.vectorSearch("Note", "vec", vHello,
                        VectorSearchOptions.defaults().k(2));
                assertEquals(noteIds.get(0).longValue(), hits.get(0).nodeId());
            }

            // Temporal Cypher AS OF + Cypher rerank() + retrieveContext v3 local rerank
            db.query(
                    "CREATE (a:Person {name: 'Alice', valid_from: 1000}), " +
                            "(c1:Company {name: 'OldCorp', valid_from: 500}), " +
                            "(c2:Company {name: 'NewCorp', valid_from: 1500}), " +
                            "(a)-[:WORKS_AT {valid_from: 1000, valid_to: 2000}]->(c1), " +
                            "(a)-[:WORKS_AT {valid_from: 2000}]->(c2), " +
                            "(f1:Fact {text: 'hello world', valid_from: 1000}), " +
                            "(f2:Fact {text: 'graph vector', valid_from: 1000})",
                    Map.of());

            QueryResult ranked = db.query(
                    "MATCH (f:Fact) RETURN f.text AS t, rerank('hello world', f.text, $m) AS s ORDER BY s DESC",
                    Map.of("m", modelPath));
            assertEquals(2, ranked.rows().size());
            assertEquals("hello world", ranked.rows().get(0).get("t"));

            List<Long> factIds = db.getNodesByLabel("Fact");
            long[] seedArr = factIds.stream().mapToLong(Long::longValue).toArray();
            ContextResult rerankedCtx = db.retrieveContext(new ContextOptions()
                    .query("hello world")
                    .seeds(seedArr)
                    .useLocalRerank(true)
                    .rerankModel(modelPath)
                    .rerankProperty("text"));
            assertEquals(2, rerankedCtx.nodes().size());
            assertEquals("hello world", rerankedCtx.nodes().get(0).properties().get("text"));

            QueryResult past = db.query(
                    "MATCH (p:Person {name: 'Alice'})-[:WORKS_AT]->(c:Company) AS OF $ts RETURN c.name AS c",
                    Map.of("ts", 1500L));
            assertEquals(1, past.rows().size());
            assertEquals("OldCorp", past.rows().get(0).get("c"));

            QueryResult current = db.query(
                    "MATCH (p:Person {name: 'Alice'})-[:WORKS_AT]->(c:Company) AS OF $ts RETURN c.name AS c",
                    Map.of("ts", 2000L));
            assertEquals(1, current.rows().size());
            assertEquals("NewCorp", current.rows().get(0).get("c"));

            // LatticeChatMemory with temporal AS OF
            LatticeChatMemory chat = new LatticeChatMemory(db, "java-session-1");
            chat.addUserMessage("Migrating from Postgre-SQL to LatticeDB.",
                    List.of("Postgre-SQL", "LatticeDB"), 1000L);
            chat.addAssistantMessage("PostgreSQL entity merged cleanly.",
                    List.of("PostgreSQL"), 2000L);

            assertEquals(2, chat.messages().size());
            List<ChatMessage> pastMsgs = chat.messages(null, 1500L);
            assertEquals(1, pastMsgs.size());
            assertEquals("user", pastMsgs.get(0).role());
            assertFalse(chat.recall("Migrating").nodes().isEmpty());
            assertEquals(2, chat.clear());
        }

        // Incremental directory / codebase / Markdown vault graph indexer
        Path repoDir = tempDir.resolve("repo");
        Path docsDir = repoDir.resolve("docs");
        Path srcDir = repoDir.resolve("src");
        Files.createDirectories(docsDir);
        Files.createDirectories(srcDir);
        Files.writeString(docsDir.resolve("overview.md"),
                "# Overview\nReferences `GraphEngine` and [[architecture]].\n");
        Files.writeString(docsDir.resolve("architecture.md"),
                "# Architecture\nPersonalized PageRank over local files.\n");
        Files.writeString(srcDir.resolve("GraphEngine.java"),
                "public class GraphEngine {\n    public void run() {}\n}\n");

        try (Database idxDb = Database.open(tempDir.resolve("indexed.ltdb"),
                OpenOptions.defaults().create(true))) {
            IndexOptions idxOpts = IndexOptions.defaults().hashEmbedDimensions(64).useHashEmbed(true);
            IndexStats st1 = idxDb.indexDirectory(repoDir, idxOpts);
            assertEquals(3L, st1.filesAdded());
            assertEquals(0L, st1.filesUnchanged());
            assertTrue(st1.symbolsCreated() >= 1L);
            assertEquals(st1.sectionsCreated(), st1.embeddingsComputed());

            IndexStats st2 = idxDb.indexDirectory(repoDir, idxOpts);
            assertEquals(3L, st2.filesUnchanged());
            assertEquals(0L, st2.filesAdded());
        }

        assertEquals(0, LatticeCLI.run("--version"));
    }

    private static void writeSyntheticBertGguf(Path outPath) throws IOException {
        String[] vocab = new String[]{
                "[PAD]", "[UNK]", "[CLS]", "[SEP]",
                "\u2581hello", "\u2581world", "\u2581graph", "\u2581vector"
        };
        Object[][] specs = new Object[][]{
                {"token_embd.weight", new int[]{8, vocab.length}},
                {"position_embd.weight", new int[]{8, 16}},
                {"token_types.weight", new int[]{8, 2}},
                {"token_embd_norm.weight", new int[]{8}},
                {"token_embd_norm.bias", new int[]{8}},
                {"blk.0.attn_q.weight", new int[]{8, 8}},
                {"blk.0.attn_q.bias", new int[]{8}},
                {"blk.0.attn_k.weight", new int[]{8, 8}},
                {"blk.0.attn_k.bias", new int[]{8}},
                {"blk.0.attn_v.weight", new int[]{8, 8}},
                {"blk.0.attn_v.bias", new int[]{8}},
                {"blk.0.attn_output.weight", new int[]{8, 8}},
                {"blk.0.attn_output.bias", new int[]{8}},
                {"blk.0.attn_output_norm.weight", new int[]{8}},
                {"blk.0.attn_output_norm.bias", new int[]{8}},
                {"blk.0.ffn_up.weight", new int[]{8, 16}},
                {"blk.0.ffn_up.bias", new int[]{16}},
                {"blk.0.ffn_down.weight", new int[]{16, 8}},
                {"blk.0.ffn_down.bias", new int[]{8}},
                {"blk.0.layer_output_norm.weight", new int[]{8}},
                {"blk.0.layer_output_norm.bias", new int[]{8}}
        };

        ByteArrayOutputStream hdr = new ByteArrayOutputStream();
        hdr.write("GGUF".getBytes(StandardCharsets.UTF_8));
        putU32(hdr, 3);
        putU64(hdr, specs.length);
        putU64(hdr, 14);

        kvStr(hdr, "general.architecture", "bert");
        kvStr(hdr, "general.name", "java-synthetic-bert");
        kvU32(hdr, "bert.block_count", 1);
        kvU32(hdr, "bert.context_length", 16);
        kvU32(hdr, "bert.embedding_length", 8);
        kvU32(hdr, "bert.feed_forward_length", 16);
        kvU32(hdr, "bert.attention.head_count", 2);
        kvF32(hdr, "bert.attention.layer_norm_epsilon", 1e-12f);
        kvU32(hdr, "bert.pooling_type", 1);
        kvU32(hdr, "tokenizer.ggml.cls_token_id", 2);
        kvU32(hdr, "tokenizer.ggml.seperator_token_id", 3);
        kvU32(hdr, "tokenizer.ggml.unknown_token_id", 1);
        kvU32(hdr, "tokenizer.ggml.padding_token_id", 0);

        putStr(hdr, "tokenizer.ggml.tokens");
        putU32(hdr, 9);
        putU32(hdr, 8);
        putU64(hdr, vocab.length);
        for (String tok : vocab) {
            putStr(hdr, tok);
        }

        ByteArrayOutputStream tensorData = new ByteArrayOutputStream();
        for (int sIdx = 0; sIdx < specs.length; sIdx++) {
            String name = (String) specs[sIdx][0];
            int[] dims = (int[]) specs[sIdx][1];
            while (tensorData.size() % 32 != 0) {
                tensorData.write(0);
            }
            long relOff = tensorData.size();
            putStr(hdr, name);
            putU32(hdr, dims.length);
            int count = 1;
            for (int d : dims) {
                putU64(hdr, d);
                count *= d;
            }
            putU32(hdr, 0); // F32
            putU64(hdr, relOff);

            boolean isNormW = name.endsWith("norm.weight");
            boolean isBias = name.endsWith(".bias");
            for (int k = 0; k < count; k++) {
                float val = isNormW ? 1.0f : (isBias ? 0.0f : (float) (0.05 * Math.sin(sIdx * 37 + k)));
                putF32(tensorData, val);
            }
        }

        while (hdr.size() % 32 != 0) {
            hdr.write(0);
        }
        ByteArrayOutputStream full = new ByteArrayOutputStream(hdr.size() + tensorData.size());
        hdr.writeTo(full);
        tensorData.writeTo(full);
        Files.write(outPath, full.toByteArray());
    }

    private static void putU32(ByteArrayOutputStream out, int val) {
        byte[] b = ByteBuffer.allocate(4).order(ByteOrder.LITTLE_ENDIAN).putInt(val).array();
        out.writeBytes(b);
    }

    private static void putU64(ByteArrayOutputStream out, long val) {
        byte[] b = ByteBuffer.allocate(8).order(ByteOrder.LITTLE_ENDIAN).putLong(val).array();
        out.writeBytes(b);
    }

    private static void putF32(ByteArrayOutputStream out, float val) {
        putU32(out, Float.floatToRawIntBits(val));
    }

    private static void putStr(ByteArrayOutputStream out, String s) {
        byte[] raw = s.getBytes(StandardCharsets.UTF_8);
        putU64(out, raw.length);
        out.writeBytes(raw);
    }

    private static void kvStr(ByteArrayOutputStream out, String key, String val) {
        putStr(out, key);
        putU32(out, 8);
        putStr(out, val);
    }

    private static void kvU32(ByteArrayOutputStream out, String key, int val) {
        putStr(out, key);
        putU32(out, 4);
        putU32(out, val);
    }

    private static void kvF32(ByteArrayOutputStream out, String key, float val) {
        putStr(out, key);
        putU32(out, 6);
        putF32(out, val);
    }
}
