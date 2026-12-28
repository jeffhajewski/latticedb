package io.latticedb;

import java.util.Map;
import java.util.Objects;

/**
 * Specification for creating a typed, property-bearing relationship in {@link Transaction#batchInsertEdges(List)}.
 */
public record EdgeSpec(long sourceId, long targetId, String type, Map<String, Object> properties) {
    public EdgeSpec {
        Objects.requireNonNull(type, "type");
        properties = properties == null ? Map.of() : properties;
    }

    public static EdgeSpec of(long sourceId, long targetId, String type, Map<String, Object> properties) {
        return new EdgeSpec(sourceId, targetId, type, properties);
    }

    public static EdgeSpec of(long sourceId, long targetId, String type) {
        return new EdgeSpec(sourceId, targetId, type, Map.of());
    }
}
