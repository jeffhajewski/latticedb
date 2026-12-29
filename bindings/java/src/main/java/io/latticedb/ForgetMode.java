package io.latticedb;

/**
 * Invalidation mode for transitive provenance cascade ({@link Transaction#forgetClosure}).
 */
public enum ForgetMode {
    /** Physically detach-deletes nodes and purges them from property, FTS, and HNSW indexes. */
    HARD_DELETE(0),
    /** Scrubs content, vectors, and FTS entries while retaining an auditable tombstone record. */
    TOMBSTONE(1);

    private final int code;

    ForgetMode(int code) {
        this.code = code;
    }

    public int code() {
        return code;
    }
}
