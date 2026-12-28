package io.latticedb;

import java.util.List;
import java.util.Map;

/**
 * Specification for creating a labeled, property-bearing node in {@link Transaction#batchInsertNodes(List)}.
 */
public record NodeSpec(List<String> labels, Map<String, Object> properties) {
    public NodeSpec {
        labels = labels == null ? List.of() : List.copyOf(labels);
        properties = properties == null ? Map.of() : properties;
    }

    public static NodeSpec of(List<String> labels, Map<String, Object> properties) {
        return new NodeSpec(labels, properties);
    }

    public static NodeSpec of(String label, Map<String, Object> properties) {
        return new NodeSpec(label == null ? List.of() : List.of(label), properties);
    }

    public static NodeSpec of(String label) {
        return new NodeSpec(label == null ? List.of() : List.of(label), Map.of());
    }
}
