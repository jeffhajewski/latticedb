package io.latticedb;

/**
 * A 16-byte immutable slice ({@code blobId}, {@code offset}, {@code length})
 * pointing into a BLAKE3-256 content-addressed blob stored in the database's
 * {@code BLOBS} B+Tree.
 *
 * <p>{@code offset} and {@code length} are unsigned 32-bit byte counts
 * represented in Java as {@code long} values in {@code [0, 0xFFFF_FFFFL]}.
 */
public record Span(long blobId, long offset, long length) {
    public static final long MAX_UINT32 = 0xFFFF_FFFFL;

    public Span {
        if (offset < 0 || offset > MAX_UINT32) {
            throw new IllegalArgumentException("offset must be in [0, 4294967295]: " + offset);
        }
        if (length < 0 || length > MAX_UINT32) {
            throw new IllegalArgumentException("length must be in [0, 4294967295]: " + length);
        }
        if (offset + length > MAX_UINT32) {
            throw new IllegalArgumentException("offset + length exceeds 32-bit blob range");
        }
    }

    /**
     * Derives a narrower zero-copy sub-span within this span's byte bounds.
     */
    public Span slice(long subOffset, long subLength) {
        if (subOffset < 0 || subLength < 0 || subOffset + subLength > this.length) {
            throw new IllegalArgumentException("slice exceeds span bounds");
        }
        return new Span(this.blobId, this.offset + subOffset, subLength);
    }
}
