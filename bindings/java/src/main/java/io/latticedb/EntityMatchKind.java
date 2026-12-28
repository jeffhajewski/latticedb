package io.latticedb;

/**
 * Resolution tier matched by {@link Database#resolveEntity} / {@link Transaction#resolveEntity}.
 */
public enum EntityMatchKind {
    NONE(0),
    EXACT(1),
    ALIAS(2),
    FUZZY(3),
    SEMANTIC(4),
    CREATED(5);

    private final int code;

    EntityMatchKind(int code) {
        this.code = code;
    }

    public int code() {
        return code;
    }

    static EntityMatchKind fromCode(int code) {
        for (EntityMatchKind k : values()) {
            if (k.code == code) {
                return k;
            }
        }
        return NONE;
    }
}
