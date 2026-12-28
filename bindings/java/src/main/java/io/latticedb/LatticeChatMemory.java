package io.latticedb;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * Graph-backed multi-turn conversation memory ({@code :ChatSession -[:HAS_MESSAGE]-> :ChatMessage -[:NEXT_MESSAGE]-> :ChatMessage})
 * with 4-tier entity resolution ({@code :MENTIONS}), Personalized PageRank GraphRAG {@link #recall(String)},
 * and point-in-time Temporal Cypher {@code MATCH ... AS OF} queries.
 */
public final class LatticeChatMemory {
    private final Database db;
    private final String sessionId;
    private final String entityLabel;

    public LatticeChatMemory(Database db, String sessionId) {
        this(db, sessionId, "Entity", true);
    }

    public LatticeChatMemory(Database db, String sessionId, String entityLabel, boolean ensureIndexes) {
        this.db = Objects.requireNonNull(db, "db");
        this.sessionId = (sessionId == null || sessionId.isEmpty()) ? "default" : sessionId;
        this.entityLabel = (entityLabel == null || entityLabel.isEmpty()) ? "Entity" : entityLabel;

        if (ensureIndexes) {
            createIndexQuietly(() -> db.createNodePropertyIndex("ChatSession", "session_id"));
            createIndexQuietly(() -> db.createNodeFtsIndex("ChatMessage", "content"));
            createIndexQuietly(() -> db.createNodePropertyIndex(this.entityLabel, "name"));
            createIndexQuietly(() -> db.createNodeFtsIndex(this.entityLabel, "name"));
        }
    }

    private static void createIndexQuietly(Runnable action) {
        try {
            action.run();
        } catch (LatticeException ignored) {
        }
    }

    public Database database() { return db; }
    public String sessionId() { return sessionId; }
    public String entityLabel() { return entityLabel; }

    public ChatMessage addMessage(
            String role,
            String content,
            List<String> entities,
            Long timestampMs,
            Map<String, Object> metadata) {
        Objects.requireNonNull(role, "role");
        Objects.requireNonNull(content, "content");
        long nowMs = timestampMs != null ? timestampMs : System.currentTimeMillis();

        QueryResult sessionRes = db.query(
                "MERGE (s:ChatSession {session_id: $sid}) " +
                        "ON CREATE SET s.valid_from = $ts " +
                        "RETURN id(s) AS id",
                Map.of("sid", sessionId, "ts", nowMs));
        long sessionNodeId = ((Number) sessionRes.rows().get(0).get("id")).longValue();

        QueryResult tailRes = db.query(
                "MATCH (s:ChatSession {session_id: $sid})-[:HAS_MESSAGE]->(m:ChatMessage) " +
                        "RETURN id(m) AS id, m.turn_index AS idx ORDER BY m.turn_index DESC LIMIT 1",
                Map.of("sid", sessionId));

        Long prevMsgId = null;
        long nextTurn = 0;
        if (!tailRes.rows().isEmpty()) {
            Map<String, Object> row = tailRes.rows().get(0);
            if (row.get("id") instanceof Number n) {
                prevMsgId = n.longValue();
            }
            if (row.get("idx") instanceof Number idx) {
                nextTurn = idx.longValue() + 1;
            }
        }

        Map<String, Object> props = new LinkedHashMap<>();
        if (metadata != null) {
            props.putAll(metadata);
        }
        props.put("session_id", sessionId);
        props.put("role", role);
        props.put("content", content);
        props.put("turn_index", nextTurn);
        props.put("valid_from", nowMs);
        props.put("created_at", nowMs);

        final Long prevIdFinal = prevMsgId;
        long msgNodeId = db.write(tx -> {
            Node msg = tx.createNode(List.of("ChatMessage"), props);
            tx.createEdge(sessionNodeId, msg.id(), "HAS_MESSAGE", Map.of("valid_from", nowMs));
            if (prevIdFinal != null) {
                tx.createEdge(prevIdFinal, msg.id(), "NEXT_MESSAGE", Map.of("valid_from", nowMs));
            }
            if (entities != null) {
                for (String ent : entities) {
                    if (ent != null && !ent.isBlank()) {
                        ResolveEntityResult resolved = tx.resolveEntity(entityLabel, ent, null);
                        tx.createEdge(msg.id(), resolved.nodeId(), "MENTIONS", Map.of("valid_from", nowMs));
                    }
                }
            }
            return msg.id();
        });

        return new ChatMessage(msgNodeId, sessionId, role, content, nextTurn, nowMs, metadata);
    }

    public ChatMessage addUserMessage(String content) {
        return addMessage("user", content, List.of(), null, Map.of());
    }

    public ChatMessage addUserMessage(String content, List<String> entities, Long timestampMs) {
        return addMessage("user", content, entities, timestampMs, Map.of());
    }

    public ChatMessage addAssistantMessage(String content) {
        return addMessage("assistant", content, List.of(), null, Map.of());
    }

    public ChatMessage addAssistantMessage(String content, List<String> entities, Long timestampMs) {
        return addMessage("assistant", content, entities, timestampMs, Map.of());
    }

    public List<ChatMessage> messages() {
        return messages(null, null);
    }

    public List<ChatMessage> messages(Integer limit, Long asOfMs) {
        String temporal = asOfMs != null ? " AS OF $as_of" : "";
        Map<String, Object> params = new LinkedHashMap<>();
        params.put("sid", sessionId);
        if (asOfMs != null) {
            params.put("as_of", asOfMs);
        }

        QueryResult res = db.query(
                "MATCH (s:ChatSession {session_id: $sid})-[:HAS_MESSAGE]->(m:ChatMessage)" + temporal + " " +
                        "RETURN id(m) AS id, m.role AS role, m.content AS content, " +
                        "m.turn_index AS idx, m.valid_from AS ts " +
                        "ORDER BY m.turn_index ASC",
                params);

        List<ChatMessage> all = new ArrayList<>(res.rows().size());
        for (Map<String, Object> r : res.rows()) {
            long id = r.get("id") instanceof Number n ? n.longValue() : 0L;
            String role = r.get("role") instanceof String s ? s : "user";
            String content = r.get("content") instanceof String s ? s : "";
            long idx = r.get("idx") instanceof Number n ? n.longValue() : 0L;
            long ts = r.get("ts") instanceof Number n ? n.longValue() : 0L;
            all.add(new ChatMessage(id, sessionId, role, content, idx, ts, Map.of()));
        }

        if (limit != null && limit > 0 && all.size() > limit) {
            return List.copyOf(all.subList(all.size() - limit, all.size()));
        }
        return all;
    }

    public ContextResult recall(String query) {
        return recall(query, 15, 1500, null);
    }

    public ContextResult recall(String query, int maxNodes, int maxTokens, Long asOfMs) {
        ContextOptions opts = new ContextOptions()
                .query(query)
                .ftsLabel("ChatMessage")
                .ftsProperty("content")
                .maxHops(2)
                .maxNodes(maxNodes)
                .maxTokens(maxTokens)
                .asOfMs(asOfMs);
        return db.retrieveContext(opts);
    }

    public int clear() {
        QueryResult countRes = db.query(
                "MATCH (:ChatSession {session_id: $sid})-[:HAS_MESSAGE]->(m:ChatMessage) RETURN count(m) AS c",
                Map.of("sid", sessionId));
        int total = (!countRes.rows().isEmpty() && countRes.rows().get(0).get("c") instanceof Number n)
                ? n.intValue()
                : 0;
        if (total > 0) {
            db.query(
                    "MATCH (:ChatSession {session_id: $sid})-[:HAS_MESSAGE]->(m:ChatMessage) DETACH DELETE m",
                    Map.of("sid", sessionId));
        }
        return total;
    }
}
