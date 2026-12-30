package io.latticedb;

/**
 * Tokenization, Porter stemming, identifier sub-tokenization, and 3-byte trigram
 * configuration for a declared full-text search index.
 */
public final class FtsIndexOptions {
    private boolean stemming = true;
    private boolean splitIdentifiers = true;
    private boolean trigrams = false;
    private boolean stopWords = true;
    private boolean removeAccents = true;

    public FtsIndexOptions() {}

    /** Default analyzer profile (Porter stemming + {@code snake_case}/{@code camelCase} sub-tokens). */
    public static FtsIndexOptions defaults() {
        return new FtsIndexOptions();
    }

    /** Code-search preset enabling 3-byte substring trigrams alongside identifier sub-tokens and stemming. */
    public static FtsIndexOptions code() {
        return new FtsIndexOptions().trigrams(true);
    }

    public FtsIndexOptions stemming(boolean enabled) {
        this.stemming = enabled;
        return this;
    }

    public boolean stemming() {
        return stemming;
    }

    public FtsIndexOptions splitIdentifiers(boolean enabled) {
        this.splitIdentifiers = enabled;
        return this;
    }

    public boolean splitIdentifiers() {
        return splitIdentifiers;
    }

    public FtsIndexOptions trigrams(boolean enabled) {
        this.trigrams = enabled;
        return this;
    }

    public boolean trigrams() {
        return trigrams;
    }

    public FtsIndexOptions stopWords(boolean enabled) {
        this.stopWords = enabled;
        return this;
    }

    public boolean stopWords() {
        return stopWords;
    }

    public FtsIndexOptions removeAccents(boolean enabled) {
        this.removeAccents = enabled;
        return this;
    }

    public boolean removeAccents() {
        return removeAccents;
    }
}
