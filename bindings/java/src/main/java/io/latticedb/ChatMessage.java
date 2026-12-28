package io.latticedb;

import java.util.Map;

/**
 * A single persisted conversation turn inside {@link LatticeChatMemory}.
 */
public record ChatMessage(
        long nodeId,
        String sessionId,
        String role,
        String content,
        long turnIndex,
        long timestampMs,
        Map<String, Object> metadata) {
    public ChatMessage {
        metadata = metadata == null ? Map.of() : Map.copyOf(metadata);
    }
}
