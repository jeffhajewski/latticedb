package io.latticedb;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

class AutoEmbedderTest {

    @Test
    void backfillLiveSyncClearAndLoopPrevention() {
        try (Database db = Database.open(":memory:", OpenOptions.defaults().create(true))) {
            List<String> calls = new ArrayList<>();
            AutoEmbedder.Embedder embed = text -> {
                calls.add(text);
                String lower = text.toLowerCase();
                if (lower.contains("graph")) return new float[]{1f, 0f, 0f, 0f};
                if (lower.contains("vector")) return new float[]{0f, 1f, 0f, 0f};
                return new float[]{0f, 0f, 1f, 0f};
            };

            long n1 = db.write(tx ->
                    tx.createNode(List.of("Article"), Map.of("title", "Graph Engine", "body", "Local B+Tree")).id());

            try (AutoEmbedder pipeline = AutoEmbedder.builder(db, "Article", List.of("title", "body"), 4)
                    .vectorProperty("body_vec")
                    .embedder(embed)
                    .build()) {

                assertTrue(db.hasNodeVectorIndex("Article", "body_vec"));
                assertEquals(1, pipeline.backfill());
                assertEquals(0, pipeline.backfill());

                pipeline.drain();
                calls.clear();

                long n2 = db.write(tx ->
                        tx.createNode(List.of("Article"), Map.of("title", "Vector Search", "body", "Scoped HNSW")).id());

                pipeline.drain();
                assertEquals(List.of("Vector Search\n\nScoped HNSW"), calls);

                calls.clear();
                pipeline.drain();
                assertTrue(calls.isEmpty());

                List<VectorSearchResult> hits = db.vectorSearch(
                        "Article",
                        "body_vec",
                        new float[]{0f, 1f, 0f, 0f},
                        VectorSearchOptions.defaults().k(2));
                assertEquals(n2, hits.get(0).nodeId());

                db.write(tx -> {
                    tx.setProperty(n2, "title", null);
                    tx.setProperty(n2, "body", null);
                    return null;
                });
                pipeline.drain();

                db.read(rtx -> {
                    assertTrue(rtx.getVector(n2, "body_vec").isEmpty());
                    assertTrue(rtx.getVector(n1, "body_vec").isPresent());
                    return null;
                });
            }
        }
    }
}
