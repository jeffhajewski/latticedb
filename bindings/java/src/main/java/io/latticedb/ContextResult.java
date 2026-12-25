package io.latticedb;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Budgeted GraphRAG context combining hybrid seeds, Local PPR, and induced connecting edges.
 */
public record ContextResult(
        List<Entity> nodes,
        List<Relationship> edges,
        String text,
        String json,
        int estimatedTokens,
        boolean truncated) {

    public record Entity(
            long id,
            double score,
            int hop,
            boolean isSeed,
            List<String> labels,
            Map<String, Object> properties) {}

    public record Relationship(
            long id,
            long sourceId,
            long targetId,
            String type,
            Map<String, Object> properties) {}

    @SuppressWarnings("unchecked")
    static ContextResult fromNative(Object[] raw) {
        long[] nodeIds = (long[]) raw[0];
        double[] scores = (double[]) raw[1];
        int[] hops = (int[]) raw[2];
        boolean[] isSeeds = (boolean[]) raw[3];
        long[] edgeIds = (long[]) raw[4];
        long[] sources = (long[]) raw[5];
        long[] targets = (long[]) raw[6];
        String[] edgeTypes = (String[]) raw[7];
        String text = (String) raw[8];
        String json = (String) raw[9];
        int estimatedTokens = (Integer) raw[10];
        boolean truncated = (Boolean) raw[11];

        Map<String, Object> parsed = json != null && !json.isEmpty()
                ? (Map<String, Object>) new MiniJson(json).parseValue()
                : Collections.emptyMap();
        List<Object> jsonNodes = (List<Object>) parsed.getOrDefault("nodes", Collections.emptyList());
        List<Object> jsonEdges = (List<Object>) parsed.getOrDefault("edges", Collections.emptyList());

        List<Entity> nodes = new ArrayList<>(nodeIds.length);
        for (int i = 0; i < nodeIds.length; i++) {
            List<String> labels = Collections.emptyList();
            Map<String, Object> props = Collections.emptyMap();
            if (i < jsonNodes.size() && jsonNodes.get(i) instanceof Map<?, ?> jn) {
                Object rawLabels = jn.get("labels");
                if (rawLabels instanceof List<?> l) {
                    List<String> copy = new ArrayList<>(l.size());
                    for (Object item : l) copy.add(String.valueOf(item));
                    labels = Collections.unmodifiableList(copy);
                }
                Object rawProps = jn.get("properties");
                if (rawProps instanceof Map<?, ?> m) {
                    props = Collections.unmodifiableMap((Map<String, Object>) m);
                }
            }
            nodes.add(new Entity(nodeIds[i], scores[i], hops[i], isSeeds[i], labels, props));
        }

        List<Relationship> edges = new ArrayList<>(edgeIds.length);
        for (int i = 0; i < edgeIds.length; i++) {
            Map<String, Object> props = Collections.emptyMap();
            if (i < jsonEdges.size() && jsonEdges.get(i) instanceof Map<?, ?> je) {
                Object rawProps = je.get("properties");
                if (rawProps instanceof Map<?, ?> m) {
                    props = Collections.unmodifiableMap((Map<String, Object>) m);
                }
            }
            edges.add(new Relationship(edgeIds[i], sources[i], targets[i], edgeTypes[i], props));
        }

        return new ContextResult(
                Collections.unmodifiableList(nodes),
                Collections.unmodifiableList(edges),
                text != null ? text : "",
                json != null ? json : "{}",
                estimatedTokens,
                truncated);
    }

    private static final class MiniJson {
        private final String s;
        private int pos = 0;

        MiniJson(String s) { this.s = s; }

        Object parseValue() {
            skipWs();
            if (pos >= s.length()) return null;
            char c = s.charAt(pos);
            return switch (c) {
                case '{' -> parseObject();
                case '[' -> parseArray();
                case '"' -> parseString();
                case 't', 'f' -> parseBool();
                case 'n' -> { pos += 4; yield null; }
                default -> parseNumber();
            };
        }

        private void skipWs() {
            while (pos < s.length() && s.charAt(pos) <= ' ') pos++;
        }

        private Map<String, Object> parseObject() {
            pos++; // '{'
            Map<String, Object> map = new LinkedHashMap<>();
            skipWs();
            if (pos < s.length() && s.charAt(pos) == '}') { pos++; return map; }
            while (pos < s.length()) {
                skipWs();
                String key = parseString();
                skipWs();
                if (pos < s.length() && s.charAt(pos) == ':') pos++;
                Object val = parseValue();
                map.put(key, val);
                skipWs();
                if (pos < s.length() && s.charAt(pos) == ',') { pos++; continue; }
                if (pos < s.length() && s.charAt(pos) == '}') { pos++; break; }
            }
            return map;
        }

        private List<Object> parseArray() {
            pos++; // '['
            List<Object> list = new ArrayList<>();
            skipWs();
            if (pos < s.length() && s.charAt(pos) == ']') { pos++; return list; }
            while (pos < s.length()) {
                list.add(parseValue());
                skipWs();
                if (pos < s.length() && s.charAt(pos) == ',') { pos++; continue; }
                if (pos < s.length() && s.charAt(pos) == ']') { pos++; break; }
            }
            return list;
        }

        private String parseString() {
            pos++; // '"'
            StringBuilder sb = new StringBuilder();
            while (pos < s.length()) {
                char c = s.charAt(pos++);
                if (c == '"') break;
                if (c == '\\' && pos < s.length()) {
                    char esc = s.charAt(pos++);
                    switch (esc) {
                        case '"', '\\', '/' -> sb.append(esc);
                        case 'b' -> sb.append('\b');
                        case 'f' -> sb.append('\f');
                        case 'n' -> sb.append('\n');
                        case 'r' -> sb.append('\r');
                        case 't' -> sb.append('\t');
                        case 'u' -> {
                            if (pos + 4 <= s.length()) {
                                sb.append((char) Integer.parseInt(s.substring(pos, pos + 4), 16));
                                pos += 4;
                            }
                        }
                        default -> sb.append(esc);
                    }
                } else {
                    sb.append(c);
                }
            }
            return sb.toString();
        }

        private Boolean parseBool() {
            if (s.startsWith("true", pos)) { pos += 4; return Boolean.TRUE; }
            pos += 5;
            return Boolean.FALSE;
        }

        private Number parseNumber() {
            int start = pos;
            boolean isFloat = false;
            while (pos < s.length()) {
                char c = s.charAt(pos);
                if ((c >= '0' && c <= '9') || c == '-' || c == '+') {
                    pos++;
                } else if (c == '.' || c == 'e' || c == 'E') {
                    isFloat = true;
                    pos++;
                } else {
                    break;
                }
            }
            String token = s.substring(start, pos);
            return isFloat ? Double.valueOf(token) : Long.valueOf(token);
        }
    }
}
