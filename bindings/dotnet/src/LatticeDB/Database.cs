using System.Text;

namespace LatticeDB;

/// <summary>
/// Thread-safe embedded LatticeDB database handle supporting Cypher property graphs,
/// two-tier HNSW vectors, BM25 full-text search, XChaCha20-Poly1305 encryption,
/// Copy-on-Write branching, hierarchical Leiden Global GraphRAG, and snapshot deltas.
/// </summary>
public sealed unsafe class Database : IDisposable
{
    internal nint Handle { get; private set; }
    private bool _disposed;

    private Database(nint handle)
    {
        Handle = handle;
    }

    public static string Version() => Native.ReadBorrowedCString(Native.lattice_version());

    public static Database Open(string path, OpenOptions? options = null)
    {
        ArgumentNullException.ThrowIfNull(path);
        options ??= new OpenOptions();
        using var arena = new Native.NativeArena();
        byte* pathPtr = arena.AllocUtf8Z(path);
        Native.NativeOpenOptionsV5 nativeOpts = Native.BuildNativeOpenOptions(options);
        nint dbHandle = nint.Zero;

        byte[]? keyBytes = options.EncryptionKeyBytes
            ?? (string.IsNullOrEmpty(options.EncryptionKey) ? null : Encoding.UTF8.GetBytes(options.EncryptionKey));

        int rc;
        if (keyBytes is { Length: > 0 })
        {
            fixed (byte* kPtr = keyBytes)
            {
                rc = Native.lattice_open_encrypted(pathPtr, kPtr, (nuint)keyBytes.Length, &nativeOpts, &dbHandle);
            }
        }
        else
        {
            rc = Native.lattice_open_v5(pathPtr, &nativeOpts, &dbHandle);
        }

        Native.Check(rc);
        return new Database(dbHandle);
    }

    public static Database OpenMemory(OpenOptions? options = null)
    {
        options ??= new OpenOptions();
        options.Create = true;
        return Open(":memory:", options);
    }

    public static Database Deserialize(ReadOnlySpan<byte> bytes, OpenOptions? options = null)
    {
        Native.NativeOpenOptionsV5 nativeOpts = Native.BuildNativeOpenOptions(options);
        nint dbHandle = nint.Zero;
        fixed (byte* ptr = bytes)
        {
            Native.Check(Native.lattice_deserialize_v5(ptr, (nuint)bytes.Length, &nativeOpts, &dbHandle));
        }
        return new Database(dbHandle);
    }

    private void EnsureOpen()
    {
        if (_disposed || Handle == nint.Zero)
        {
            throw new ObjectDisposedException(nameof(Database));
        }
    }

    public void Close()
    {
        if (!_disposed && Handle != nint.Zero)
        {
            int rc = Native.lattice_close(Handle);
            Handle = nint.Zero;
            _disposed = true;
            Native.Check(rc);
        }
    }

    public void Dispose()
    {
        if (!_disposed && Handle != nint.Zero)
        {
            Native.lattice_close(Handle);
            Handle = nint.Zero;
            _disposed = true;
        }
    }

    public Transaction BeginRead()
    {
        EnsureOpen();
        nint txn = nint.Zero;
        Native.Check(Native.lattice_begin(Handle, 0 /* READ_ONLY */, &txn));
        return new Transaction(Handle, txn, isReadOnly: true);
    }

    public Transaction BeginWrite()
    {
        EnsureOpen();
        nint txn = nint.Zero;
        Native.Check(Native.lattice_begin(Handle, 1 /* READ_WRITE */, &txn));
        return new Transaction(Handle, txn, isReadOnly: false);
    }

    public void Write(Action<Transaction> work)
    {
        using var tx = BeginWrite();
        work(tx);
        tx.Commit();
    }

    public T Write<T>(Func<Transaction, T> work)
    {
        using var tx = BeginWrite();
        T res = work(tx);
        tx.Commit();
        return res;
    }

    public T Read<T>(Func<Transaction, T> work)
    {
        using var tx = BeginRead();
        return work(tx);
    }

    public QueryResult Query(string cypher, IReadOnlyDictionary<string, Value>? parameters = null)
    {
        EnsureOpen();
        ArgumentNullException.ThrowIfNull(cypher);
        using var arena = new Native.NativeArena();
        var (cPtr, cLen) = arena.AllocUtf8Slice(cypher);

        Native.NativeQueryParam* paramsPtr = null;
        nuint paramCount = 0;
        if (parameters is { Count: > 0 })
        {
            paramsPtr = (Native.NativeQueryParam*)arena.AllocZeroed(parameters.Count * sizeof(Native.NativeQueryParam));
            int idx = 0;
            foreach (var kv in parameters)
            {
                string cleanName = kv.Key.StartsWith('$') ? kv.Key[1..] : kv.Key;
                paramsPtr[idx].Name = arena.AllocUtf8Z(cleanName);
                paramsPtr[idx].Value = arena.MarshalValue(kv.Value);
                idx++;
            }
            paramCount = (nuint)parameters.Count;
        }

        nint packed = nint.Zero;
        int rc = Native.lattice_database_query_packed(Handle, cPtr, cLen, paramsPtr, paramCount, &packed);
        try
        {
            if (rc != 0)
            {
                if (packed != nint.Zero)
                {
                    var stage = (QueryErrorStage)Native.lattice_packed_result_error_stage(packed);
                    string msg = Native.ReadBorrowedCString(Native.lattice_packed_result_error_message(packed));
                    if (string.IsNullOrEmpty(msg))
                    {
                        msg = Native.ReadBorrowedCString(Native.lattice_error_message(rc));
                    }
                    byte* diagPtr = Native.lattice_packed_result_error_code(packed);
                    string? diag = diagPtr == null ? null : Native.ReadBorrowedCString(diagPtr);
                    uint line = 0, col = 0, len = 0;
                    bool hasLoc = Native.lattice_packed_result_error_has_location(packed, &line, &col, &len) != 0;
                    throw new LatticeQueryException(
                        (LatticeErrorCode)rc,
                        stage,
                        msg,
                        diag,
                        hasLoc ? line : null,
                        hasLoc ? col : null,
                        hasLoc ? len : null);
                }
                Native.Check(rc);
            }

            byte* dataPtr = null;
            nuint dataLen = 0;
            Native.Check(Native.lattice_packed_result_data(packed, &dataPtr, &dataLen));
            return Native.DecodePackedResult(new ReadOnlySpan<byte>(dataPtr, (int)dataLen));
        }
        finally
        {
            if (packed != nint.Zero) Native.lattice_packed_result_free(packed);
        }
    }

    // ── Indexes ──

    public void CreateNodePropertyIndex(string label, string property)
    {
        EnsureOpen();
        using var arena = new Native.NativeArena();
        Native.Check(Native.lattice_node_property_index_create(Handle, arena.AllocUtf8Z(label), arena.AllocUtf8Z(property)));
    }

    public void CreateNodeFtsIndex(string label, string property, FtsIndexOptions? options = null)
    {
        EnsureOpen();
        using var arena = new Native.NativeArena();
        if (options is null)
        {
            Native.Check(Native.lattice_node_fts_index_create(Handle, arena.AllocUtf8Z(label), arena.AllocUtf8Z(property)));
            return;
        }
        var cOpts = BuildNativeFtsOptions(options);
        Native.Check(Native.lattice_node_fts_index_create_with_options(Handle, arena.AllocUtf8Z(label), arena.AllocUtf8Z(property), &cOpts));
    }

    public void CreateEdgeFtsIndex(string edgeType, string property, FtsIndexOptions? options = null)
    {
        EnsureOpen();
        using var arena = new Native.NativeArena();
        if (options is null)
        {
            Native.Check(Native.lattice_edge_fts_index_create(Handle, arena.AllocUtf8Z(edgeType), arena.AllocUtf8Z(property)));
            return;
        }
        var cOpts = BuildNativeFtsOptions(options);
        Native.Check(Native.lattice_edge_fts_index_create_with_options(Handle, arena.AllocUtf8Z(edgeType), arena.AllocUtf8Z(property), &cOpts));
    }

    private static Native.LatticeFtsIndexOptions BuildNativeFtsOptions(FtsIndexOptions options)
    {
        bool defaultTrigrams = options.Preset switch
        {
            null or "" or "default" or "prose" => false,
            "code" => true,
            _ => throw new ArgumentException($"Unknown FTS preset '{options.Preset}': expected 'default', 'prose', or 'code'", nameof(options)),
        };
        bool trigrams = options.Trigrams ?? defaultTrigrams;
        return new Native.LatticeFtsIndexOptions
        {
            UseStemming = options.Stemming ? (byte)1 : (byte)0,
            SplitIdentifiers = options.SplitIdentifiers ? (byte)1 : (byte)0,
            Trigrams = trigrams ? (byte)1 : (byte)0,
            RemoveStopWords = options.StopWords ? (byte)1 : (byte)0,
            RemoveAccents = options.RemoveAccents ? (byte)1 : (byte)0,
        };
    }

    public void CreateNodeVectorIndex(
        string label,
        string property,
        ushort dimensions,
        VectorMetric metric = VectorMetric.Cosine,
        ushort m = 16,
        ushort efConstruction = 200)
    {
        EnsureOpen();
        using var arena = new Native.NativeArena();
        Native.Check(Native.lattice_node_vector_index_create(
            Handle,
            arena.AllocUtf8Z(label),
            arena.AllocUtf8Z(property),
            dimensions,
            (byte)metric,
            m,
            efConstruction));
    }

    // ── Vector & Full-Text Search ──

    public VectorSearchHit[] VectorSearch(float[] queryVector, uint k = 10, ushort efSearch = 64)
    {
        EnsureOpen();
        nint res = nint.Zero;
        fixed (float* vPtr = queryVector)
        {
            Native.Check(Native.lattice_vector_search(Handle, vPtr, (uint)queryVector.Length, k, efSearch, &res));
        }
        return ReadVectorHits(res);
    }

    public VectorSearchHit[] VectorSearchIndex(string label, string property, float[] queryVector, uint k = 10, ushort efSearch = 64)
    {
        EnsureOpen();
        using var arena = new Native.NativeArena();
        nint res = nint.Zero;
        fixed (float* vPtr = queryVector)
        {
            Native.Check(Native.lattice_vector_search_index(
                Handle,
                arena.AllocUtf8Z(label),
                arena.AllocUtf8Z(property),
                vPtr,
                (uint)queryVector.Length,
                k,
                efSearch,
                &res));
        }
        return ReadVectorHits(res);
    }

    public VectorSearchHit[] VectorSearchFiltered(
        string? label,
        string? vectorProperty,
        float[] queryVector,
        string filterProperty,
        Value filterValue,
        uint k = 10,
        ushort efSearch = 64)
    {
        EnsureOpen();
        using var arena = new Native.NativeArena();
        Native.NativeValue nvFilter = arena.MarshalValue(filterValue);
        nint res = nint.Zero;
        fixed (float* vPtr = queryVector)
        {
            Native.Check(Native.lattice_vector_search_filtered(
                Handle,
                label is null ? null : arena.AllocUtf8Z(label),
                vectorProperty is null ? null : arena.AllocUtf8Z(vectorProperty),
                vPtr,
                (uint)queryVector.Length,
                k,
                efSearch,
                arena.AllocUtf8Z(filterProperty),
                &nvFilter,
                &res));
        }
        return ReadVectorHits(res);
    }

    private static VectorSearchHit[] ReadVectorHits(nint res)
    {
        try
        {
            uint count = Native.lattice_vector_result_count(res);
            var hits = new VectorSearchHit[count];
            for (uint i = 0; i < count; i++)
            {
                ulong nid = 0;
                float dist = 0;
                Native.Check(Native.lattice_vector_result_get(res, i, &nid, &dist));
                hits[i] = new VectorSearchHit(nid, dist);
            }
            return hits;
        }
        finally
        {
            if (res != nint.Zero) Native.lattice_vector_result_free(res);
        }
    }

    public FtsSearchHit[] FtsSearch(string label, string property, string query, uint limit = 10)
    {
        EnsureOpen();
        using var arena = new Native.NativeArena();
        var (qPtr, qLen) = arena.AllocUtf8Slice(query);
        nint res = nint.Zero;
        Native.Check(Native.lattice_fts_search(
            Handle,
            arena.AllocUtf8Z(label),
            arena.AllocUtf8Z(property),
            qPtr,
            qLen,
            limit,
            &res));
        try
        {
            uint count = Native.lattice_fts_result_count(res);
            var hits = new FtsSearchHit[count];
            for (uint i = 0; i < count; i++)
            {
                ulong nid = 0;
                float sc = 0;
                Native.Check(Native.lattice_fts_result_get(res, i, &nid, &sc));
                hits[i] = new FtsSearchHit(nid, sc);
            }
            return hits;
        }
        finally
        {
            if (res != nint.Zero) Native.lattice_fts_result_free(res);
        }
    }

    // ── Personalized PageRank & Budgeted GraphRAG (Local + Global Hierarchy) ──

    public PprEntry[] PersonalizedPageRank(
        IReadOnlyList<ulong> seedIds,
        double damping = 0.85,
        double epsilon = 1e-4,
        ushort maxHops = 2,
        uint maxResults = 25,
        bool penalizeHubs = true)
    {
        EnsureOpen();
        ulong[] seeds = seedIds.ToArray();
        nint res = nint.Zero;
        fixed (ulong* sPtr = seeds)
        {
            Native.Check(Native.lattice_graph_ppr(
                Handle,
                sPtr,
                null,
                (nuint)seeds.Length,
                damping,
                epsilon,
                maxHops,
                maxResults,
                penalizeHubs ? (byte)1 : (byte)0,
                &res));
        }
        try
        {
            uint count = Native.lattice_ppr_result_count(res);
            var list = new PprEntry[count];
            for (uint i = 0; i < count; i++)
            {
                ulong nid = 0;
                double sc = 0;
                ushort hop = 0;
                byte isSeed = 0;
                Native.Check(Native.lattice_ppr_result_get(res, i, &nid, &sc, &hop, &isSeed));
                list[i] = new PprEntry(nid, sc, hop, isSeed != 0);
            }
            return list;
        }
        finally
        {
            if (res != nint.Zero) Native.lattice_ppr_result_free(res);
        }
    }

    public ContextResult RetrieveContext(ContextOptions options)
    {
        EnsureOpen();
        ArgumentNullException.ThrowIfNull(options);
        using var arena = new Native.NativeArena();

        var (qPtr, qLen) = arena.AllocUtf8Slice(options.Query);
        float* qVecPtr = null;
        uint qVecDims = 0;
        if (options.QueryVector is { Length: > 0 })
        {
            qVecPtr = (float*)arena.AllocZeroed(options.QueryVector.Length * sizeof(float));
            options.QueryVector.CopyTo(new Span<float>(qVecPtr, options.QueryVector.Length));
            qVecDims = (uint)options.QueryVector.Length;
        }

        ulong* seedsPtr = null;
        nuint seedsLen = 0;
        if (options.SeedNodeIds is { Length: > 0 })
        {
            seedsPtr = (ulong*)arena.AllocZeroed(options.SeedNodeIds.Length * sizeof(ulong));
            options.SeedNodeIds.CopyTo(new Span<ulong>(seedsPtr, options.SeedNodeIds.Length));
            seedsLen = (nuint)options.SeedNodeIds.Length;
        }

        var nativeOpts = new Native.NativeContextOptionsV4
        {
            StructSize = (nuint)sizeof(Native.NativeContextOptionsV4),
            QueryText = qPtr,
            QueryTextLen = qLen,
            FtsLabel = options.FtsLabel is null ? null : arena.AllocUtf8Z(options.FtsLabel),
            FtsProperty = options.FtsProperty is null ? null : arena.AllocUtf8Z(options.FtsProperty),
            QueryVector = qVecPtr,
            QueryVectorDims = qVecDims,
            VectorLabel = options.VectorLabel is null ? null : arena.AllocUtf8Z(options.VectorLabel),
            VectorProperty = options.VectorProperty is null ? null : arena.AllocUtf8Z(options.VectorProperty),
            SeedNodeIds = seedsPtr,
            SeedCount = seedsLen,
            Damping = options.Damping,
            Epsilon = options.Epsilon,
            MaxHops = options.MaxHops,
            MaxNodes = options.MaxNodes,
            MaxTokens = options.MaxTokens,
            PenalizeHubs = options.PenalizeHubs ? (byte)1 : (byte)0,
            UseHashEmbed = options.UseHashEmbed ? (byte)1 : (byte)0,
            ActiveOnly = options.ActiveOnly ? (byte)1 : (byte)0,
            HasAsOfMs = options.AsOfMs.HasValue ? (byte)1 : (byte)0,
            AsOfMs = options.AsOfMs ?? 0,
            RecencyHalfLifeMs = options.RecencyHalfLifeMs,
            HasReferenceTimeMs = options.ReferenceTimeMs.HasValue ? (byte)1 : (byte)0,
            ReferenceTimeMs = options.ReferenceTimeMs ?? 0,
            RecencyProperty = options.RecencyProperty is null ? null : arena.AllocUtf8Z(options.RecencyProperty),
            ImportanceProperty = options.ImportanceProperty is null ? null : arena.AllocUtf8Z(options.ImportanceProperty),
            ImportanceWeight = options.ImportanceWeight,
            UseLocalEmbed = options.UseLocalEmbed ? (byte)1 : (byte)0,
            EmbedModel = options.EmbedModel is null ? null : arena.AllocUtf8Z(options.EmbedModel),
            UseLocalRerank = options.UseLocalRerank ? (byte)1 : (byte)0,
            RerankModel = options.RerankModel is null ? null : arena.AllocUtf8Z(options.RerankModel),
            RerankProperty = options.RerankProperty is null ? null : arena.AllocUtf8Z(options.RerankProperty),
            HasWindowStart = options.WindowStartMs.HasValue ? (byte)1 : (byte)0,
            WindowStartMs = options.WindowStartMs ?? 0,
            HasWindowEnd = options.WindowEndMs.HasValue ? (byte)1 : (byte)0,
            WindowEndMs = options.WindowEndMs ?? 0,
            WindowStrict = options.WindowStrict ? (byte)1 : (byte)0,
            FilterProperty = options.FilterProperty is null ? null : arena.AllocUtf8Z(options.FilterProperty),
            FilterValue = options.FilterValue.HasValue ? arena.MarshalValue(options.FilterValue.Value) : default,
        };

        nint res = nint.Zero;
        Native.Check(Native.lattice_retrieve_context_v4(Handle, &nativeOpts, &res));
        try
        {
            uint nCount = Native.lattice_context_result_node_count(res);
            var nodes = new ContextNode[nCount];
            for (uint i = 0; i < nCount; i++)
            {
                ulong nid = 0;
                double sc = 0;
                ushort hop = 0;
                byte isSeed = 0;
                Native.Check(Native.lattice_context_result_get_node(res, i, &nid, &sc, &hop, &isSeed));
                nodes[i] = new ContextNode(nid, sc, hop, isSeed != 0);
            }

            uint eCount = Native.lattice_context_result_edge_count(res);
            var edges = new ContextEdge[eCount];
            for (uint i = 0; i < eCount; i++)
            {
                ulong eid = 0, src = 0, dst = 0;
                byte* tPtr = null;
                uint tLen = 0;
                Native.Check(Native.lattice_context_result_get_edge(res, i, &eid, &src, &dst, &tPtr, &tLen));
                string et = tPtr == null || tLen == 0 ? string.Empty : Encoding.UTF8.GetString(tPtr, (int)tLen);
                edges[i] = new ContextEdge(eid, src, dst, et);
            }

            byte* txtPtr = null;
            nuint txtLen = 0;
            Native.Check(Native.lattice_context_result_text(res, &txtPtr, &txtLen));
            string text = txtPtr == null || txtLen == 0 ? string.Empty : Encoding.UTF8.GetString(txtPtr, (int)txtLen);

            byte* jsonPtr = null;
            nuint jsonLen = 0;
            Native.Check(Native.lattice_context_result_json(res, &jsonPtr, &jsonLen));
            string json = jsonPtr == null || jsonLen == 0 ? string.Empty : Encoding.UTF8.GetString(jsonPtr, (int)jsonLen);

            uint estTokens = 0;
            byte trunc = 0;
            Native.Check(Native.lattice_context_result_stats(res, &estTokens, &trunc));

            return new ContextResult(text, json, nodes, edges, estTokens, trunc != 0);
        }
        finally
        {
            if (res != nint.Zero) Native.lattice_context_result_free(res);
        }
    }

    public HierarchyStats RefreshHierarchy(HierarchyOptions? options = null)
    {
        EnsureOpen();
        options ??= new HierarchyOptions();
        using var arena = new Native.NativeArena();
        var nativeOpts = new Native.NativeHierarchyOptions
        {
            StructSize = (nuint)sizeof(Native.NativeHierarchyOptions),
            Levels = options.Levels,
            BaseResolution = options.BaseResolution,
            ResolutionScale = options.ResolutionScale,
            Label = options.Label is null ? null : arena.AllocUtf8Z(options.Label),
            RelationshipType = options.RelationshipType is null ? null : arena.AllocUtf8Z(options.RelationshipType),
            SummaryMaxEntities = options.SummaryMaxEntities,
            DisableIncremental = options.DisableIncremental ? (byte)1 : (byte)0,
        };

        Native.NativeHierarchyStats stats = default;
        Native.Check(Native.lattice_refresh_hierarchy(Handle, &nativeOpts, &stats));
        return new HierarchyStats(
            stats.LevelsBuilt,
            stats.CommunitiesCreated,
            stats.CommunitiesUpdated,
            stats.CommunitiesUnchanged,
            stats.CommunitiesRemoved,
            stats.Modularity);
    }

    public void SetCommunitySummary(ulong communityNodeId, string summary)
    {
        EnsureOpen();
        ArgumentNullException.ThrowIfNull(summary);
        using var arena = new Native.NativeArena();
        var (sPtr, sLen) = arena.AllocUtf8Slice(summary);
        Native.Check(Native.lattice_set_community_summary(Handle, communityNodeId, sPtr, sLen));
    }

    // ── Copy-on-Write Branching, Checkpoints, Backups, Serialization & Zero-Knowledge Snapshot Deltas ──

    public Database Fork()
    {
        EnsureOpen();
        nint forkHandle = nint.Zero;
        Native.Check(Native.lattice_database_fork(Handle, &forkHandle));
        return new Database(forkHandle);
    }

    public string DiffJson(Database baseDb)
    {
        EnsureOpen();
        baseDb.EnsureOpen();
        byte* jsonPtr = null;
        nuint jsonLen = 0;
        Native.Check(Native.lattice_database_diff_json(Handle, baseDb.Handle, &jsonPtr, &jsonLen));
        return Native.TakeOwnedString(jsonPtr, jsonLen);
    }

    public MergeStats MergeFork(Database forkDb)
    {
        EnsureOpen();
        forkDb.EnsureOpen();
        Native.NativeMergeStats st = default;
        Native.Check(Native.lattice_database_merge_fork(Handle, forkDb.Handle, &st));
        return new MergeStats(st.NodesAdded, st.NodesModified, st.NodesDeleted, st.EdgesAdded, st.EdgesModified, st.EdgesDeleted);
    }

    public CheckpointStats Checkpoint(CheckpointMode mode = CheckpointMode.Truncate)
    {
        EnsureOpen();
        Native.NativeCheckpointStats st = default;
        Native.Check(Native.lattice_checkpoint(Handle, (int)mode, &st));
        return new CheckpointStats(st.PagesFlushed, st.DurationNs, st.CheckpointLsn, st.WalTruncated != 0);
    }

    public BackupStats Backup(string destPath)
    {
        EnsureOpen();
        using var arena = new Native.NativeArena();
        Native.NativeBackupStats st = default;
        Native.Check(Native.lattice_database_backup(Handle, arena.AllocUtf8Z(destPath), &st));
        return new BackupStats(st.BytesCopied, st.PagesCopied, st.PagesFlushed, st.DurationNs);
    }

    public byte[] Serialize()
    {
        EnsureOpen();
        byte* ptr = null;
        nuint len = 0;
        Native.Check(Native.lattice_serialize(Handle, &ptr, &len));
        return Native.TakeOwnedBytes(ptr, len);
    }

    public byte[] SnapshotManifest()
    {
        EnsureOpen();
        byte* ptr = null;
        nuint len = 0;
        Native.Check(Native.lattice_database_snapshot_manifest(Handle, &ptr, &len));
        return Native.TakeOwnedBytes(ptr, len);
    }

    public byte[] SnapshotDiff(ReadOnlySpan<byte> baseManifest)
    {
        EnsureOpen();
        byte* ptr = null;
        nuint len = 0;
        fixed (byte* mPtr = baseManifest)
        {
            Native.Check(Native.lattice_database_snapshot_diff(Handle, mPtr, (nuint)baseManifest.Length, &ptr, &len));
        }
        return Native.TakeOwnedBytes(ptr, len);
    }

    public static byte[] SnapshotManifestBytes(ReadOnlySpan<byte> dbBytes)
    {
        byte* ptr = null;
        nuint len = 0;
        fixed (byte* bPtr = dbBytes)
        {
            Native.Check(Native.lattice_snapshot_manifest_bytes(bPtr, (nuint)dbBytes.Length, &ptr, &len));
        }
        return Native.TakeOwnedBytes(ptr, len);
    }

    public static byte[] SnapshotDiffBytes(ReadOnlySpan<byte> baseManifest, ReadOnlySpan<byte> targetBytes)
    {
        byte* ptr = null;
        nuint len = 0;
        fixed (byte* mPtr = baseManifest)
        fixed (byte* tPtr = targetBytes)
        {
            Native.Check(Native.lattice_snapshot_diff_bytes(
                mPtr,
                (nuint)baseManifest.Length,
                tPtr,
                (nuint)targetBytes.Length,
                &ptr,
                &len));
        }
        return Native.TakeOwnedBytes(ptr, len);
    }

    public static byte[] SnapshotApplyBytes(ReadOnlySpan<byte> baseBytes, ReadOnlySpan<byte> deltaBytes)
    {
        byte* ptr = null;
        nuint len = 0;
        fixed (byte* bPtr = baseBytes)
        fixed (byte* dPtr = deltaBytes)
        {
            Native.Check(Native.lattice_snapshot_apply_bytes(
                bPtr,
                (nuint)baseBytes.Length,
                dPtr,
                (nuint)deltaBytes.Length,
                &ptr,
                &len));
        }
        return Native.TakeOwnedBytes(ptr, len);
    }

    public static SnapshotDeltaInfo SnapshotInspectDelta(ReadOnlySpan<byte> deltaBytes)
    {
        Native.NativeSnapshotDeltaInfo info = default;
        fixed (byte* dPtr = deltaBytes)
        {
            Native.Check(Native.lattice_snapshot_inspect_delta(dPtr, (nuint)deltaBytes.Length, &info));
        }
        byte[] dbId = new byte[16];
        for (int i = 0; i < 16; i++) dbId[i] = info.DbId[i];

        return new SnapshotDeltaInfo(
            info.IsEncrypted != 0,
            info.IsBootstrap != 0,
            info.HeaderSize,
            info.BlockSize,
            info.BaseBlocks,
            info.TargetBlocks,
            info.ChangedBlocks,
            info.UnchangedBlocks,
            dbId,
            info.DeltaBytes,
            info.TargetFileBytes,
            info.ExpectedTargetCrc32C,
            info.DeltaCrc32C,
            info.SavingsRatio);
    }

    public string MetricsJson()
    {
        EnsureOpen();
        byte* ptr = null;
        nuint len = 0;
        Native.Check(Native.lattice_database_metrics_json(Handle, &ptr, &len));
        return Native.TakeOwnedString(ptr, len);
    }

    public string MetricsPrometheus()
    {
        EnsureOpen();
        byte* ptr = null;
        nuint len = 0;
        Native.Check(Native.lattice_database_metrics_prometheus(Handle, &ptr, &len));
        return Native.TakeOwnedString(ptr, len);
    }

    // ── Content-addressed immutable blobs and zero-copy spans ──

    public byte[] ReadSpan(BlobSpan span, uint sliceOffset = 0, uint? maxLength = null)
    {
        EnsureOpen();
        uint remaining = sliceOffset <= span.Length ? span.Length - sliceOffset : 0u;
        uint reqMax = maxLength ?? remaining;
        int allocLen = (int)Math.Min(reqMax, remaining);
        byte[] buf = allocLen > 0 ? new byte[allocLen] : [];
        byte dummy = 0;
        nuint bytesRead = 0;
        var nativeSpan = new Native.NativeSpan { BlobId = span.BlobId, Offset = span.Offset, Length = span.Length };
        fixed (byte* bPtr = buf)
        {
            byte* effPtr = bPtr != null ? bPtr : &dummy;
            Native.Check(Native.lattice_span_read(Handle, nint.Zero, nativeSpan, sliceOffset, reqMax, effPtr, &bytesRead, null));
        }
        return (int)bytesRead == buf.Length ? buf : buf[..(int)bytesRead];
    }

    public string ReadSpanText(BlobSpan span, uint sliceOffset = 0, uint? maxLength = null)
        => Encoding.UTF8.GetString(ReadSpan(span, sliceOffset, maxLength));

    public BlobsGcStats BlobsGc()
    {
        EnsureOpen();
        ulong compacted = 0;
        ulong reclaimed = 0;
        Native.Check(Native.lattice_blobs_gc(Handle, &compacted, &reclaimed));
        return new BlobsGcStats(compacted, reclaimed);
    }
}
