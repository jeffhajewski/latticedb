namespace LatticeDB;

/// <summary>
/// Built-in deterministic hash embeddings and zero-Python on-device GGUF neural embeddings
/// &amp; cross-encoder reranking (Apple Metal GPU / Accelerate AMX / cross-platform SIMD).
/// </summary>
public static unsafe class Embedding
{
    public static float[] HashEmbed(string text, ushort dimensions = 128)
    {
        ArgumentNullException.ThrowIfNull(text);
        using var arena = new Native.NativeArena();
        var (tPtr, tLen) = arena.AllocUtf8Slice(text);
        float* vecOut = null;
        uint dimsOut = 0;
        Native.Check(Native.lattice_hash_embed(tPtr, tLen, dimensions, &vecOut, &dimsOut));
        try
        {
            float[] copy = new float[dimsOut];
            new ReadOnlySpan<float>(vecOut, (int)dimsOut).CopyTo(copy);
            return copy;
        }
        finally
        {
            if (vecOut != null) Native.lattice_hash_embed_free(vecOut, dimsOut);
        }
    }

    public static float[] LocalEmbed(string text, string? model = null)
    {
        ArgumentNullException.ThrowIfNull(text);
        using var arena = new Native.NativeArena();
        var (tPtr, tLen) = arena.AllocUtf8Slice(text);
        byte* mPtr = string.IsNullOrEmpty(model) ? null : arena.AllocUtf8Z(model);
        float* vecOut = null;
        uint dimsOut = 0;
        Native.Check(Native.lattice_local_embed(tPtr, tLen, mPtr, &vecOut, &dimsOut));
        try
        {
            float[] copy = new float[dimsOut];
            new ReadOnlySpan<float>(vecOut, (int)dimsOut).CopyTo(copy);
            return copy;
        }
        finally
        {
            if (vecOut != null) Native.lattice_hash_embed_free(vecOut, dimsOut);
        }
    }

    public static float[] LocalRerank(string query, IReadOnlyList<string> documents, string? model = null)
    {
        ArgumentNullException.ThrowIfNull(query);
        ArgumentNullException.ThrowIfNull(documents);
        if (documents.Count == 0) return [];

        using var arena = new Native.NativeArena();
        var (qPtr, qLen) = arena.AllocUtf8Slice(query);
        byte* mPtr = string.IsNullOrEmpty(model) ? null : arena.AllocUtf8Z(model);

        byte** docPtrs = (byte**)arena.AllocZeroed(documents.Count * sizeof(byte*));
        nuint* docLens = (nuint*)arena.AllocZeroed(documents.Count * sizeof(nuint));
        for (int i = 0; i < documents.Count; i++)
        {
            var (dp, dl) = arena.AllocUtf8Slice(documents[i]);
            docPtrs[i] = dp;
            docLens[i] = dl;
        }

        float[] scores = new float[documents.Count];
        fixed (float* scPtr = scores)
        {
            Native.Check(Native.lattice_local_rerank(qPtr, qLen, docPtrs, docLens, (nuint)documents.Count, mPtr, scPtr));
        }
        return scores;
    }
}
