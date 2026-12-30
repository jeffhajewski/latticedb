using System.Text;

namespace LatticeDB;

/// <summary>
/// ACID read-only or read-write LatticeDB transaction. Automatically rolls back on Dispose if uncommitted.
/// </summary>
public sealed unsafe class Transaction : IDisposable
{
    internal nint Handle { get; private set; }
    internal nint DbHandle { get; }
    public bool IsReadOnly { get; }
    private bool _finished;

    internal Transaction(nint dbHandle, nint handle, bool isReadOnly)
    {
        DbHandle = dbHandle;
        Handle = handle;
        IsReadOnly = isReadOnly;
    }

    private void EnsureActive()
    {
        if (_finished || Handle == nint.Zero)
        {
            throw new ObjectDisposedException(nameof(Transaction), "Transaction has already been committed or rolled back.");
        }
    }

    public void Commit()
    {
        EnsureActive();
        int rc = Native.lattice_commit(Handle);
        _finished = true;
        Handle = nint.Zero;
        Native.Check(rc);
    }

    public void Rollback()
    {
        if (_finished || Handle == nint.Zero) return;
        int rc = Native.lattice_rollback(Handle);
        _finished = true;
        Handle = nint.Zero;
        Native.Check(rc);
    }

    public void Dispose()
    {
        if (!_finished && Handle != nint.Zero)
        {
            Native.lattice_rollback(Handle);
            _finished = true;
            Handle = nint.Zero;
        }
    }

    public ulong CreateNode(string? label = null, IReadOnlyDictionary<string, Value>? properties = null)
    {
        EnsureActive();
        using var arena = new Native.NativeArena();
        byte* lblPtr = arena.AllocUtf8Z(label ?? string.Empty);
        ulong nodeId = 0;
        Native.Check(Native.lattice_node_create(Handle, lblPtr, &nodeId));

        if (properties is not null)
        {
            foreach (var kv in properties)
            {
                SetNodeProperty(nodeId, kv.Key, kv.Value);
            }
        }
        return nodeId;
    }

    public void AddLabel(ulong nodeId, string label)
    {
        EnsureActive();
        using var arena = new Native.NativeArena();
        Native.Check(Native.lattice_node_add_label(Handle, nodeId, arena.AllocUtf8Z(label)));
    }

    public void RemoveLabel(ulong nodeId, string label)
    {
        EnsureActive();
        using var arena = new Native.NativeArena();
        Native.Check(Native.lattice_node_remove_label(Handle, nodeId, arena.AllocUtf8Z(label)));
    }

    public void DeleteNode(ulong nodeId, bool detach = false)
    {
        EnsureActive();
        int rc = detach
            ? Native.lattice_node_detach_delete(Handle, nodeId)
            : Native.lattice_node_delete(Handle, nodeId);
        Native.Check(rc);
    }

    public bool NodeExists(ulong nodeId)
    {
        EnsureActive();
        byte exists = 0;
        Native.Check(Native.lattice_node_exists(Handle, nodeId, &exists));
        return exists != 0;
    }

    public string[] GetLabels(ulong nodeId)
    {
        EnsureActive();
        byte* raw = null;
        Native.Check(Native.lattice_node_get_labels(Handle, nodeId, &raw));
        string csv = Native.TakeOwnedString(raw, 0);
        return string.IsNullOrEmpty(csv) ? [] : csv.Split(',', StringSplitOptions.RemoveEmptyEntries);
    }

    public void SetNodeProperty(ulong nodeId, string key, Value value)
    {
        EnsureActive();
        using var arena = new Native.NativeArena();
        byte* keyPtr = arena.AllocUtf8Z(key);
        Native.NativeValue nv = arena.MarshalValue(value);
        Native.Check(Native.lattice_node_set_property(Handle, nodeId, keyPtr, &nv));
    }

    public Value? GetNodeProperty(ulong nodeId, string key)
    {
        EnsureActive();
        using var arena = new Native.NativeArena();
        Native.NativeValue outVal = default;
        int rc = Native.lattice_node_get_property(Handle, nodeId, arena.AllocUtf8Z(key), &outVal);
        if (rc == (int)LatticeErrorCode.NotFound) return null;
        Native.Check(rc);
        try
        {
            return Native.ReadNativeValue(in outVal);
        }
        finally
        {
            Native.lattice_value_free(&outVal);
        }
    }

    public IReadOnlyDictionary<string, Value> GetNodeProperties(ulong nodeId)
    {
        EnsureActive();
        Native.NativeValue outVal = default;
        Native.Check(Native.lattice_node_get_properties(Handle, nodeId, &outVal));
        try
        {
            return Native.ReadNativeValue(in outVal).AsMap();
        }
        finally
        {
            Native.lattice_value_free(&outVal);
        }
    }

    public void SetVector(ulong nodeId, float[] vector, string? property = null)
    {
        EnsureActive();
        using var arena = new Native.NativeArena();
        byte* keyPtr = property is null ? null : arena.AllocUtf8Z(property);
        fixed (float* vecPtr = vector)
        {
            Native.Check(Native.lattice_node_set_vector(Handle, nodeId, keyPtr, vecPtr, (uint)vector.Length));
        }
    }

    public float[]? GetVector(ulong nodeId, string? property = null)
    {
        EnsureActive();
        using var arena = new Native.NativeArena();
        byte* keyPtr = property is null ? null : arena.AllocUtf8Z(property);
        float* vecOut = null;
        uint dimsOut = 0;
        Native.Check(Native.lattice_node_get_vector(Handle, nodeId, keyPtr, &vecOut, &dimsOut));
        if (vecOut == null || dimsOut == 0) return null;
        try
        {
            float[] copy = new float[dimsOut];
            new ReadOnlySpan<float>(vecOut, (int)dimsOut).CopyTo(copy);
            return copy;
        }
        finally
        {
            Native.lattice_free_vector(vecOut, dimsOut);
        }
    }

    public bool HasVector(ulong nodeId, string? property = null)
    {
        EnsureActive();
        using var arena = new Native.NativeArena();
        byte* keyPtr = property is null ? null : arena.AllocUtf8Z(property);
        byte has = 0;
        Native.Check(Native.lattice_node_has_vector(Handle, nodeId, keyPtr, &has));
        return has != 0;
    }

    public void RemoveVector(ulong nodeId, string? property = null)
    {
        EnsureActive();
        using var arena = new Native.NativeArena();
        byte* keyPtr = property is null ? null : arena.AllocUtf8Z(property);
        Native.Check(Native.lattice_node_remove_vector(Handle, nodeId, keyPtr));
    }

    public ulong[] BatchInsertNodes(IReadOnlyList<NodeSpec> specs)
    {
        EnsureActive();
        if (specs.Count == 0) return [];
        using var arena = new Native.NativeArena();
        var nativeSpecs = (Native.NativeNodeSpec*)arena.AllocZeroed(specs.Count * sizeof(Native.NativeNodeSpec));

        for (int i = 0; i < specs.Count; i++)
        {
            var spec = specs[i];
            if (spec.Labels.Count > 0)
            {
                byte** lbls = (byte**)arena.AllocZeroed(spec.Labels.Count * sizeof(byte*));
                for (int l = 0; l < spec.Labels.Count; l++) lbls[l] = arena.AllocUtf8Z(spec.Labels[l]);
                nativeSpecs[i].Labels = lbls;
                nativeSpecs[i].LabelCount = (uint)spec.Labels.Count;
            }
            if (spec.Properties is { Count: > 0 })
            {
                var props = (Native.NativePropertyEntry*)arena.AllocZeroed(spec.Properties.Count * sizeof(Native.NativePropertyEntry));
                int p = 0;
                foreach (var kv in spec.Properties)
                {
                    props[p].Key = arena.AllocUtf8Z(kv.Key);
                    props[p].Value = arena.MarshalValue(kv.Value);
                    p++;
                }
                nativeSpecs[i].Properties = props;
                nativeSpecs[i].PropertyCount = (uint)spec.Properties.Count;
            }
        }

        ulong[] ids = new ulong[specs.Count];
        uint created = 0;
        fixed (ulong* idsPtr = ids)
        {
            Native.Check(Native.lattice_batch_insert_nodes(Handle, nativeSpecs, (uint)specs.Count, idsPtr, &created));
        }
        return created == ids.Length ? ids : ids[..(int)created];
    }

    public ulong[] BatchInsertEdges(IReadOnlyList<EdgeSpec> specs)
    {
        EnsureActive();
        if (specs.Count == 0) return [];
        using var arena = new Native.NativeArena();
        var nativeSpecs = (Native.NativeEdgeSpec*)arena.AllocZeroed(specs.Count * sizeof(Native.NativeEdgeSpec));

        for (int i = 0; i < specs.Count; i++)
        {
            var spec = specs[i];
            nativeSpecs[i].Source = spec.SourceId;
            nativeSpecs[i].Target = spec.TargetId;
            nativeSpecs[i].EdgeType = arena.AllocUtf8Z(spec.EdgeType);
            if (spec.Properties is { Count: > 0 })
            {
                var props = (Native.NativePropertyEntry*)arena.AllocZeroed(spec.Properties.Count * sizeof(Native.NativePropertyEntry));
                int p = 0;
                foreach (var kv in spec.Properties)
                {
                    props[p].Key = arena.AllocUtf8Z(kv.Key);
                    props[p].Value = arena.MarshalValue(kv.Value);
                    p++;
                }
                nativeSpecs[i].Properties = props;
                nativeSpecs[i].PropertyCount = (uint)spec.Properties.Count;
            }
        }

        ulong[] ids = new ulong[specs.Count];
        uint created = 0;
        fixed (ulong* idsPtr = ids)
        {
            Native.Check(Native.lattice_batch_insert_edges(Handle, nativeSpecs, (uint)specs.Count, idsPtr, &created));
        }
        return created == ids.Length ? ids : ids[..(int)created];
    }

    public UpsertNodeResult UpsertNodeByKey(
        string label,
        string keyProperty,
        Value keyValue,
        IReadOnlyDictionary<string, Value>? properties = null)
    {
        EnsureActive();
        using var arena = new Native.NativeArena();
        Native.NativeValue nvKey = arena.MarshalValue(keyValue);
        Native.NativePropertyEntry* propsPtr = null;
        uint propCount = 0;

        if (properties is { Count: > 0 })
        {
            propsPtr = (Native.NativePropertyEntry*)arena.AllocZeroed(properties.Count * sizeof(Native.NativePropertyEntry));
            int i = 0;
            foreach (var kv in properties)
            {
                propsPtr[i].Key = arena.AllocUtf8Z(kv.Key);
                propsPtr[i].Value = arena.MarshalValue(kv.Value);
                i++;
            }
            propCount = (uint)properties.Count;
        }

        ulong nodeId = 0;
        byte created = 0;
        Native.Check(Native.lattice_node_upsert_by_key(
            Handle,
            arena.AllocUtf8Z(label),
            arena.AllocUtf8Z(keyProperty),
            &nvKey,
            propsPtr,
            propCount,
            &nodeId,
            &created));

        return new UpsertNodeResult(nodeId, created != 0);
    }

    public ulong CreateEdge(ulong sourceId, ulong targetId, string edgeType, IReadOnlyDictionary<string, Value>? properties = null)
    {
        EnsureActive();
        using var arena = new Native.NativeArena();
        ulong edgeId = 0;
        Native.Check(Native.lattice_edge_create(Handle, sourceId, targetId, arena.AllocUtf8Z(edgeType), &edgeId));
        if (properties is not null)
        {
            foreach (var kv in properties)
            {
                SetEdgeProperty(edgeId, kv.Key, kv.Value);
            }
        }
        return edgeId;
    }

    public void DeleteEdge(ulong sourceId, ulong targetId, string edgeType)
    {
        EnsureActive();
        using var arena = new Native.NativeArena();
        Native.Check(Native.lattice_edge_delete(Handle, sourceId, targetId, arena.AllocUtf8Z(edgeType)));
    }

    public void SetEdgeProperty(ulong edgeId, string key, Value value)
    {
        EnsureActive();
        using var arena = new Native.NativeArena();
        Native.NativeValue nv = arena.MarshalValue(value);
        Native.Check(Native.lattice_edge_set_property(Handle, edgeId, arena.AllocUtf8Z(key), &nv));
    }

    public Value? GetEdgeProperty(ulong edgeId, string key)
    {
        EnsureActive();
        using var arena = new Native.NativeArena();
        Native.NativeValue outVal = default;
        int rc = Native.lattice_edge_get_property(Handle, edgeId, arena.AllocUtf8Z(key), &outVal);
        if (rc == (int)LatticeErrorCode.NotFound) return null;
        Native.Check(rc);
        try
        {
            return Native.ReadNativeValue(in outVal);
        }
        finally
        {
            Native.lattice_value_free(&outVal);
        }
    }

    public TemporalAssertResult AssertTemporalEdge(
        ulong sourceId,
        ulong targetId,
        string edgeType,
        long validFromMs,
        IReadOnlyDictionary<string, Value>? properties = null,
        bool supersedeActive = true,
        bool coalesceSameTarget = true)
    {
        EnsureActive();
        using var arena = new Native.NativeArena();
        Native.NativePropertyEntry* propsPtr = null;
        uint propCount = 0;

        if (properties is { Count: > 0 })
        {
            propsPtr = (Native.NativePropertyEntry*)arena.AllocZeroed(properties.Count * sizeof(Native.NativePropertyEntry));
            int i = 0;
            foreach (var kv in properties)
            {
                propsPtr[i].Key = arena.AllocUtf8Z(kv.Key);
                propsPtr[i].Value = arena.MarshalValue(kv.Value);
                i++;
            }
            propCount = (uint)properties.Count;
        }

        var opts = new Native.NativeTemporalEdgeOptions
        {
            StructSize = (nuint)sizeof(Native.NativeTemporalEdgeOptions),
            SourceId = sourceId,
            TargetId = targetId,
            EdgeType = arena.AllocUtf8Z(edgeType),
            ValidFromMs = validFromMs,
            Properties = propsPtr,
            PropertyCount = propCount,
            DisableSupersedeActive = supersedeActive ? (byte)0 : (byte)1,
            DisableCoalesceSameTarget = coalesceSameTarget ? (byte)0 : (byte)1,
        };

        ulong edgeId = 0;
        uint superseded = 0;
        Native.Check(Native.lattice_edge_assert_temporal(Handle, &opts, &edgeId, &superseded));
        return new TemporalAssertResult(edgeId, superseded);
    }

    public ForgetClosureResult ForgetClosure(IReadOnlyList<ulong> rootNodeIds, ForgetClosureOptions? options = null)
    {
        EnsureActive();
        options ??= new ForgetClosureOptions();
        using var arena = new Native.NativeArena();

        byte** removeLbls = null;
        nuint removeCount = 0;
        if (options.RemoveLabels is { Count: > 0 })
        {
            removeLbls = (byte**)arena.AllocZeroed(options.RemoveLabels.Count * sizeof(byte*));
            for (int i = 0; i < options.RemoveLabels.Count; i++)
            {
                removeLbls[i] = arena.AllocUtf8Z(options.RemoveLabels[i]);
            }
            removeCount = (nuint)options.RemoveLabels.Count;
        }

        var nativeOpts = new Native.NativeForgetClosureOptions
        {
            StructSize = (nuint)sizeof(Native.NativeForgetClosureOptions),
            Mode = (int)options.Mode,
            PreserveProperty = options.PreserveProperty is null ? null : arena.AllocUtf8Z(options.PreserveProperty),
            RemoveLabels = removeLbls,
            RemoveLabelCount = removeCount,
            HasTimestampMs = options.TimestampMs.HasValue ? (byte)1 : (byte)0,
            TimestampMs = options.TimestampMs ?? 0,
        };

        ulong[] roots = rootNodeIds.ToArray();
        uint rootsProcessed = 0;
        uint derivedAffected = 0;
        fixed (ulong* rootsPtr = roots)
        {
            Native.Check(Native.lattice_forget_closure(
                Handle,
                rootsPtr,
                (nuint)roots.Length,
                &nativeOpts,
                &rootsProcessed,
                &derivedAffected));
        }
        return new ForgetClosureResult(rootsProcessed, derivedAffected);
    }

    public EdgeRecord[] GetOutgoingEdges(ulong nodeId) => ReadEdgeList(nodeId, outgoing: true);
    public EdgeRecord[] GetIncomingEdges(ulong nodeId) => ReadEdgeList(nodeId, outgoing: false);

    // ── Content-addressed immutable blobs and zero-copy spans ──

    public BlobSpan PutBlob(ReadOnlySpan<byte> data, bool isText = false)
    {
        EnsureActive();
        Native.NativeSpan spanOut = default;
        byte dummy = 0;
        fixed (byte* ptr = data)
        {
            byte* effPtr = ptr != null ? ptr : &dummy;
            Native.Check(Native.lattice_blob_put(Handle, effPtr, (nuint)data.Length, isText ? (byte)1 : (byte)0, &spanOut));
        }
        return new BlobSpan(spanOut.BlobId, spanOut.Offset, spanOut.Length);
    }

    public BlobSpan PutTextBlob(string text)
    {
        ArgumentNullException.ThrowIfNull(text);
        return PutBlob(Encoding.UTF8.GetBytes(text), isText: true);
    }

    public byte[] ReadSpan(BlobSpan span, uint sliceOffset = 0, uint? maxLength = null)
    {
        EnsureActive();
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
            Native.Check(Native.lattice_span_read(DbHandle, Handle, nativeSpan, sliceOffset, reqMax, effPtr, &bytesRead, null));
        }
        return (int)bytesRead == buf.Length ? buf : buf[..(int)bytesRead];
    }

    public string ReadSpanText(BlobSpan span, uint sliceOffset = 0, uint? maxLength = null)
        => Encoding.UTF8.GetString(ReadSpan(span, sliceOffset, maxLength));

    private EdgeRecord[] ReadEdgeList(ulong nodeId, bool outgoing)
    {
        EnsureActive();
        nint res = nint.Zero;
        int rc = outgoing
            ? Native.lattice_edge_get_outgoing(Handle, nodeId, &res)
            : Native.lattice_edge_get_incoming(Handle, nodeId, &res);
        Native.Check(rc);
        try
        {
            uint count = Native.lattice_edge_result_count(res);
            var list = new EdgeRecord[count];
            for (uint i = 0; i < count; i++)
            {
                ulong eid = 0, src = 0, dst = 0;
                byte* tPtr = null;
                uint tLen = 0;
                Native.Check(Native.lattice_edge_result_get_id(res, i, &eid));
                Native.Check(Native.lattice_edge_result_get(res, i, &src, &dst, &tPtr, &tLen));
                string et = tPtr == null || tLen == 0 ? string.Empty : Encoding.UTF8.GetString(tPtr, (int)tLen);
                list[i] = new EdgeRecord(eid, src, dst, et);
            }
            return list;
        }
        finally
        {
            if (res != nint.Zero) Native.lattice_edge_result_free(res);
        }
    }
}
