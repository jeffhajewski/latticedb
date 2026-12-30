package io.latticedb;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Decodes LPR1 packed batch query result buffers returned by
 * {@code lattice_query_execute_packed} and {@code lattice_database_query_packed}.
 */
final class PackedResultDecoder {
    private static final int MAGIC = 0x4C505231;
    private static final int VERSION = 1;

    private static final int TAG_NULL = 0;
    private static final int TAG_BOOL = 1;
    private static final int TAG_INT = 2;
    private static final int TAG_FLOAT = 3;
    private static final int TAG_STRING = 4;
    private static final int TAG_BYTES = 5;
    private static final int TAG_VECTOR = 6;
    private static final int TAG_LIST = 7;
    private static final int TAG_MAP = 8;
    private static final int TAG_SPAN = 9;

    private PackedResultDecoder() {
    }

    static QueryResult decode(byte[] bytes) {
        if (bytes == null || bytes.length < 16) {
            throw new LatticeException(ErrorCode.CORRUPTION, "truncated packed query result");
        }
        ByteBuffer buf = ByteBuffer.wrap(bytes).order(ByteOrder.LITTLE_ENDIAN);
        int magic = buf.getInt();
        int version = buf.getInt();
        if (magic != MAGIC || version != VERSION) {
            throw new LatticeException(ErrorCode.CORRUPTION, "invalid packed query result header");
        }

        int colCount = readCount(buf);
        int rowCount = readCount(buf);

        List<String> columns = new ArrayList<>(colCount);
        for (int c = 0; c < colCount; c++) {
            columns.add(readString(buf, bytes));
        }

        List<Map<String, Object>> rows = new ArrayList<>(rowCount);
        for (int r = 0; r < rowCount; r++) {
            Map<String, Object> row = new LinkedHashMap<>(colCount);
            for (int c = 0; c < colCount; c++) {
                row.put(columns.get(c), readCell(buf, bytes));
            }
            rows.add(row);
        }

        return new QueryResult(columns, rows);
    }

    private static Object readCell(ByteBuffer buf, byte[] raw) {
        requireRemaining(buf, 1);
        int tag = buf.get() & 0xFF;
        return switch (tag) {
            case TAG_NULL -> null;
            case TAG_BOOL -> {
                requireRemaining(buf, 1);
                yield buf.get() != 0;
            }
            case TAG_INT -> {
                requireRemaining(buf, 8);
                yield buf.getLong();
            }
            case TAG_FLOAT -> {
                requireRemaining(buf, 8);
                yield buf.getDouble();
            }
            case TAG_STRING -> readString(buf, raw);
            case TAG_BYTES -> {
                int len = readCount(buf);
                requireRemaining(buf, len);
                byte[] out = new byte[len];
                buf.get(out);
                yield out;
            }
            case TAG_VECTOR -> {
                int dims = readCount(buf);
                if (dims > Integer.MAX_VALUE / 4) {
                    throw new LatticeException(ErrorCode.CORRUPTION, "packed vector too large");
                }
                requireRemaining(buf, dims * 4);
                float[] out = new float[dims];
                for (int i = 0; i < dims; i++) {
                    out[i] = buf.getFloat();
                }
                yield out;
            }
            case TAG_LIST -> {
                int count = readCount(buf);
                requireRemaining(buf, count);
                List<Object> out = new ArrayList<>(count);
                for (int i = 0; i < count; i++) {
                    out.add(readCell(buf, raw));
                }
                yield out;
            }
            case TAG_MAP -> {
                int count = readCount(buf);
                if (count > buf.remaining() / 5) {
                    throw new LatticeException(ErrorCode.CORRUPTION, "truncated packed map");
                }
                Map<String, Object> out = new LinkedHashMap<>();
                for (int i = 0; i < count; i++) {
                    String key = readString(buf, raw);
                    Object value = readCell(buf, raw);
                    out.put(key, value);
                }
                yield out;
            }
            case TAG_SPAN -> {
                requireRemaining(buf, 16);
                long blobId = buf.getLong();
                long off = Integer.toUnsignedLong(buf.getInt());
                long len = Integer.toUnsignedLong(buf.getInt());
                yield new Span(blobId, off, len);
            }
            default -> throw new LatticeException(
                    ErrorCode.CORRUPTION, "invalid packed result value tag: " + tag);
        };
    }

    private static String readString(ByteBuffer buf, byte[] raw) {
        int len = readCount(buf);
        requireRemaining(buf, len);
        int pos = buf.position();
        String s = len == 0 ? "" : new String(raw, pos, len, StandardCharsets.UTF_8);
        buf.position(pos + len);
        return s;
    }

    private static int readCount(ByteBuffer buf) {
        requireRemaining(buf, 4);
        int len = buf.getInt();
        if (len < 0) {
            throw new LatticeException(ErrorCode.CORRUPTION, "invalid packed length");
        }
        return len;
    }

    private static void requireRemaining(ByteBuffer buf, int needed) {
        if (needed < 0 || buf.remaining() < needed) {
            throw new LatticeException(ErrorCode.CORRUPTION, "truncated packed query result");
        }
    }
}
