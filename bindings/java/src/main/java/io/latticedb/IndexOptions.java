package io.latticedb;

/**
 * Options for incremental directory, codebase, and Markdown/Obsidian vault graph indexing
 * via {@link Database#indexDirectory}.
 */
public final class IndexOptions {
    private long maxFileBytes = 0;
    private long chunkMaxChars = 0;
    private String embedModel;
    private int hashEmbedDimensions = 0;
    private boolean pruneDeleted = true;
    private boolean respectGitignore = true;
    private boolean useHashEmbed = false;
    private boolean useLocalEmbed = false;

    public IndexOptions() {
    }

    public static IndexOptions defaults() {
        return new IndexOptions();
    }

    public long maxFileBytes() { return maxFileBytes; }
    public IndexOptions maxFileBytes(long maxFileBytes) {
        this.maxFileBytes = maxFileBytes;
        return this;
    }

    public long chunkMaxChars() { return chunkMaxChars; }
    public IndexOptions chunkMaxChars(long chunkMaxChars) {
        this.chunkMaxChars = chunkMaxChars;
        return this;
    }

    public String embedModel() { return embedModel; }
    public IndexOptions embedModel(String embedModel) {
        this.embedModel = embedModel;
        if (embedModel != null && !embedModel.isEmpty()) {
            this.useLocalEmbed = true;
        }
        return this;
    }

    public int hashEmbedDimensions() { return hashEmbedDimensions; }
    public IndexOptions hashEmbedDimensions(int hashEmbedDimensions) {
        this.hashEmbedDimensions = hashEmbedDimensions;
        return this;
    }

    public boolean pruneDeleted() { return pruneDeleted; }
    public IndexOptions pruneDeleted(boolean pruneDeleted) {
        this.pruneDeleted = pruneDeleted;
        return this;
    }

    public boolean respectGitignore() { return respectGitignore; }
    public IndexOptions respectGitignore(boolean respectGitignore) {
        this.respectGitignore = respectGitignore;
        return this;
    }

    public boolean useHashEmbed() { return useHashEmbed; }
    public IndexOptions useHashEmbed(boolean useHashEmbed) {
        this.useHashEmbed = useHashEmbed;
        return this;
    }

    public boolean useLocalEmbed() { return useLocalEmbed; }
    public IndexOptions useLocalEmbed(boolean useLocalEmbed) {
        this.useLocalEmbed = useLocalEmbed;
        return this;
    }
}
