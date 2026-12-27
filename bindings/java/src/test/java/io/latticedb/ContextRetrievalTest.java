package io.latticedb;

import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.*;

class ContextRetrievalTest {

    @Test
    void personalizedPageRankAndHybridRetrieveContext() {
        try (Database db = Database.open(":memory:", OpenOptions.defaults().create(true))) {
            db.createNodeFtsIndex("Memory", "text");
            db.createNodeVectorIndex("Memory", "emb", 4,
                    VectorIndexOptions.defaults().metric(VectorMetric.COSINE));

            long[] ids = new long[7];
            db.write(tx -> {
                Node seedA = tx.createNode(List.of("Concept"), Map.of("name", "A"));
                Node seedB = tx.createNode(List.of("Concept"), Map.of("name", "B"));
                Node bridge = tx.createNode(List.of("Bridge"), Map.of("name", "Bridge"));
                Node hub = tx.createNode(List.of("Hub"), Map.of("name", "Hub"));
                ids[0] = seedA.id();
                ids[1] = seedB.id();
                ids[2] = bridge.id();
                ids[3] = hub.id();

                tx.createEdge(seedA.id(), bridge.id(), "RELATES_TO", Map.of());
                tx.createEdge(seedB.id(), bridge.id(), "RELATES_TO", Map.of());
                tx.createEdge(seedA.id(), hub.id(), "MENTIONS", Map.of());
                tx.createEdge(seedB.id(), hub.id(), "MENTIONS", Map.of());

                for (int i = 0; i < 35; i++) {
                    Node noise = tx.createNode(List.of("Noise"), Map.of("i", i));
                    tx.createEdge(hub.id(), noise.id(), "MENTIONS", Map.of());
                }

                List<PprNode> inTx = tx.personalizedPageRank(
                        new long[]{seedA.id(), seedB.id()},
                        new PprOptions().maxHops(2).maxResults(10).penalizeHubs(true));
                assertTrue(inTx.size() >= 4);

                Node oldMem = tx.createNode(List.of("Memory"), Map.of(
                        "text", "Cluster Vega uses Consul for service discovery",
                        "valid_from", 1000L,
                        "valid_to", 2000L));
                tx.setVector(oldMem.id(), "emb", new float[]{1.0f, 0.1f, 0.0f, 0.0f});
                ids[4] = oldMem.id();

                Node curMem = tx.createNode(List.of("Memory"), Map.of(
                        "text", "Cluster Vega replaced Consul with LatticeDB graph catalog",
                        "valid_from", 2000L));
                tx.setVector(curMem.id(), "emb", new float[]{0.95f, 0.2f, 0.0f, 0.0f});
                ids[5] = curMem.id();

                Node adr = tx.createNode(List.of("Decision"),
                        Map.of("title", "ADR-55 Embedded Service Topology"));
                ids[6] = adr.id();

                tx.createEdge(curMem.id(), adr.id(), "DECIDED_IN", Map.of("weight", 0.91));
                return null;
            });

            List<PprNode> ranked = db.personalizedPageRank(
                    new long[]{ids[0], ids[1]},
                    new PprOptions().damping(0.85).epsilon(1e-5).maxHops(2).maxResults(10).penalizeHubs(true));
            Map<Long, PprNode> byId = new HashMap<>();
            for (PprNode item : ranked) byId.put(item.nodeId(), item);
            assertTrue(byId.get(ids[2]).score() > byId.get(ids[3]).score());

            ContextResult ctx = db.retrieveContext(new ContextOptions()
                    .query("Cluster Vega service discovery")
                    .queryVector(new float[]{1.0f, 0.15f, 0.0f, 0.0f})
                    .maxHops(2)
                    .maxNodes(10)
                    .maxTokens(500)
                    .activeOnly(true));

            Set<Long> nodeIds = ctx.nodes().stream().map(ContextResult.Entity::id).collect(Collectors.toSet());
            assertFalse(nodeIds.contains(ids[4]));
            assertTrue(nodeIds.contains(ids[5]));
            assertTrue(nodeIds.contains(ids[6]));
            assertEquals(1, ctx.edges().size());
            assertEquals("DECIDED_IN", ctx.edges().get(0).type());
            assertTrue(ctx.text().contains("ADR-55 Embedded Service Topology"));
            assertFalse(ctx.truncated());

            ContextResult past = db.retrieveContext(new ContextOptions()
                    .query("Cluster Vega")
                    .asOfMs(1500L)
                    .maxHops(2));
            Set<Long> pastIds = past.nodes().stream().map(ContextResult.Entity::id).collect(Collectors.toSet());
            assertTrue(pastIds.contains(ids[4]));
            assertFalse(pastIds.contains(ids[5]));
        }
    }
}
