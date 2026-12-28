package io.latticedb;

import java.util.List;

/**
 * Embedding helpers: deterministic hash embedding, native GGUF local BERT
 * embedding and cross-encoder reranking (Apple Accelerate AMX / Metal GPU / SIMD),
 * and an HTTP embedding client (Ollama/OpenAI wire formats).
 */
public final class Embedding {
    /** API wire format for {@link Client}. */
    public enum APIFormat {
        OLLAMA(0),
        OPENAI(1);

        private final int value;

        APIFormat(int value) {
            this.value = value;
        }

        int value() {
            return value;
        }
    }

    /**
     * Configuration for {@link Client}.
     *
     * <p>{@code endpoint} is the full URL each request is POSTed to; nothing is
     * appended to it. For Ollama, {@code http://localhost:11434/api/embeddings};
     * for OpenAI, {@code https://api.openai.com/v1/embeddings}.
     */
    public record Config(String endpoint, String model, APIFormat apiFormat,
                         String apiKey, int timeoutMs) {
        public Config {
            if (apiFormat == null) {
                apiFormat = APIFormat.OLLAMA;
            }
            if (timeoutMs <= 0) {
                timeoutMs = 0; /* engine default: 30s */
            }
        }
    }

    /** Metadata returned by {@link #localModelInfo(String, boolean)}. */
    public record LocalModelInfo(int dimensions, String backend, String path) {
    }

    private Embedding() {
    }

    /**
     * Generates a deterministic placeholder embedding with no external
     * service. Similar text does NOT produce nearby vectors; use {@link #localEmbed}
     * or {@link Client} for semantic similarity.
     */
    public static float[] hashEmbed(String text, int dimensions) {
        return Native.hashEmbed(text, dimensions);
    }

    /**
     * Generates a neural embedding locally using LatticeDB's built-in GGUF BERT engine
     * with the default model ({@code $LATTICE_EMBED_MODEL} or {@code "bge-small"}).
     */
    public static float[] localEmbed(String text) {
        return localEmbed(text, null);
    }

    /**
     * Generates a neural embedding locally using LatticeDB's built-in GGUF BERT engine.
     *
     * @param text  UTF-8 input text
     * @param model preset alias ({@code "bge-small"}, {@code "minilm"}), local {@code .gguf} path,
     *              {@code "hf://org/repo/file.gguf"}, HTTPS URL, or {@code null} for default
     */
    public static float[] localEmbed(String text, String model) {
        return Native.localEmbed(text == null ? "" : text, (model == null || model.isEmpty()) ? null : model);
    }

    /**
     * Embeds multiple texts in a single batched forward pass using LatticeDB's built-in GGUF engine.
     */
    public static float[][] localEmbedBatch(List<String> texts, String model) {
        if (texts == null || texts.isEmpty()) {
            return new float[0][0];
        }
        String[] arr = texts.toArray(new String[0]);
        Object[] raw = Native.localEmbedBatch(arr, (model == null || model.isEmpty()) ? null : model);
        float[] flat = (float[]) raw[0];
        int dims = (Integer) raw[1];
        float[][] out = new float[arr.length][dims];
        for (int i = 0; i < arr.length; i++) {
            if (dims > 0) {
                System.arraycopy(flat, i * dims, out[i], 0, dims);
            }
        }
        return out;
    }

    public static float[][] localEmbedBatch(List<String> texts) {
        return localEmbedBatch(texts, null);
    }

    /**
     * Inspects or pre-pulls a local GGUF embedding model and reports its dimensions,
     * active hardware backend, and resolved {@code .gguf} file path.
     */
    public static LocalModelInfo localModelInfo(String model, boolean pullIfMissing) {
        Object[] raw = Native.localEmbedInfo(
                (model == null || model.isEmpty()) ? null : model,
                pullIfMissing);
        return new LocalModelInfo((Integer) raw[0], (String) raw[1], (String) raw[2]);
    }

    /**
     * Scores candidate {@code documents} against {@code query} in {@code [0.0, 1.0]} locally using
     * LatticeDB's built-in GGUF cross-encoder sequence-classification engine (falling back to
     * bi-encoder cosine similarity on bi-encoder {@code .gguf} models).
     */
    public static float[] localRerank(String query, List<String> documents, String model) {
        if (documents == null || documents.isEmpty()) {
            return new float[0];
        }
        return Native.localRerank(
                query == null ? "" : query,
                documents.toArray(new String[0]),
                (model == null || model.isEmpty()) ? null : model);
    }

    public static float[] localRerank(String query, List<String> documents) {
        return localRerank(query, documents, null);
    }

    /**
     * Reusable local GGUF embedder wrapper with resolved model metadata.
     */
    public static final class LocalEmbedder implements AutoEmbedder.Embedder {
        private final String model;
        private final int dimensions;
        private final String backend;
        private final String modelPath;

        public LocalEmbedder(String model, boolean pullIfMissing) {
            LocalModelInfo info = localModelInfo(model, pullIfMissing);
            this.model = (model == null || model.isEmpty()) ? null : model;
            this.dimensions = info.dimensions();
            this.backend = info.backend();
            this.modelPath = info.path();
        }

        public LocalEmbedder(String model) {
            this(model, true);
        }

        public String model() { return model; }
        public int dimensions() { return dimensions; }
        public String backend() { return backend; }
        public String modelPath() { return modelPath; }

        @Override
        public float[] embed(String text) {
            return localEmbed(text, model);
        }

        public float[][] embedBatch(List<String> texts) {
            return localEmbedBatch(texts, model);
        }
    }

    /** HTTP embedding client. Close when done. */
    public static final class Client implements AutoCloseable {
        private long handle;

        private Client(long handle) {
            this.handle = handle;
        }

        public static Client open(Config config) {
            return new Client(Native.embeddingClientCreate(config.endpoint(),
                    config.model(), config.apiFormat().value(), config.apiKey(),
                    config.timeoutMs()));
        }

        public synchronized float[] embed(String text) {
            if (handle == 0) {
                throw new LatticeException(ErrorCode.ERROR, "embedding client is closed");
            }
            return Native.embeddingClientEmbed(handle, text);
        }

        @Override
        public synchronized void close() {
            if (handle == 0) {
                return;
            }
            Native.embeddingClientFree(handle);
            handle = 0;
        }
    }
}
