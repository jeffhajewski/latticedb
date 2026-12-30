using System.Buffers.Binary;
using System.Reflection;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using System.Text;

namespace LatticeDB;

internal static unsafe class Native
{
    public const string LibName = "lattice";
    private const uint PackedResultMagic = 0x4C505231u;

#pragma warning disable CA2255
    [ModuleInitializer]
    internal static void InitResolver()
    {
        NativeLibrary.SetDllImportResolver(typeof(Native).Assembly, ResolveLibrary);
    }
#pragma warning restore CA2255

    private static nint ResolveLibrary(string libraryName, Assembly assembly, DllImportSearchPath? searchPath)
    {
        if (libraryName != LibName)
        {
            return nint.Zero;
        }

        string fileName = GetPlatformLibraryFileName();

        // 1. Explicit environment variable (file path or directory)
        foreach (string envVar in new[] { "LATTICE_LIB_PATH", "LATTICE_LIB_DIR" })
        {
            string? raw = Environment.GetEnvironmentVariable(envVar);
            if (!string.IsNullOrWhiteSpace(raw))
            {
                if (File.Exists(raw) && NativeLibrary.TryLoad(raw, out nint envHandle))
                {
                    return envHandle;
                }
                string candidate = Path.Combine(raw, fileName);
                if (File.Exists(candidate) && NativeLibrary.TryLoad(candidate, out envHandle))
                {
                    return envHandle;
                }
            }
        }

        // 2. Bundled NuGet runtimes/{rid}/native/{fileName} or output directory
        string baseDir = AppContext.BaseDirectory;
        string rid = GetCurrentRid();
        string[] bundledCandidates =
        [
            Path.Combine(baseDir, fileName),
            Path.Combine(baseDir, "runtimes", rid, "native", fileName),
        ];
        foreach (string candidate in bundledCandidates)
        {
            if (File.Exists(candidate) && NativeLibrary.TryLoad(candidate, out nint bHandle))
            {
                return bHandle;
            }
        }

        // 3. Walk upward for repo-local zig-out/lib or zig-out/bin (convenient for local `dotnet test`)
        foreach (string start in new[] { Directory.GetCurrentDirectory(), baseDir })
        {
            DirectoryInfo? dir = new(start);
            while (dir is not null)
            {
                string libCandidate = Path.Combine(dir.FullName, "zig-out", "lib", fileName);
                if (File.Exists(libCandidate) && NativeLibrary.TryLoad(libCandidate, out nint zHandle))
                {
                    return zHandle;
                }
                string binCandidate = Path.Combine(dir.FullName, "zig-out", "bin", fileName);
                if (File.Exists(binCandidate) && NativeLibrary.TryLoad(binCandidate, out zHandle))
                {
                    return zHandle;
                }
                dir = dir.Parent;
            }
        }

        // 4. Default OS loader search
        return NativeLibrary.TryLoad(libraryName, assembly, searchPath, out nint defaultHandle)
            ? defaultHandle
            : nint.Zero;
    }

    private static string GetPlatformLibraryFileName()
    {
        if (RuntimeInformation.IsOSPlatform(OSPlatform.Windows)) return "lattice.dll";
        if (RuntimeInformation.IsOSPlatform(OSPlatform.OSX)) return "liblattice.dylib";
        return "liblattice.so";
    }

    private static string GetCurrentRid()
    {
        string arch = RuntimeInformation.ProcessArchitecture switch
        {
            Architecture.Arm64 => "arm64",
            Architecture.X64 => "x64",
            _ => "x64",
        };
        if (RuntimeInformation.IsOSPlatform(OSPlatform.Windows)) return $"win-{arch}";
        if (RuntimeInformation.IsOSPlatform(OSPlatform.OSX)) return $"osx-{arch}";
        return $"linux-{arch}";
    }

    // ── Struct Layouts Matching include/lattice.h (64-bit) ──

    [StructLayout(LayoutKind.Explicit, Size = 24)]
    internal struct NativeValue
    {
        [FieldOffset(0)] public int Type;
        [FieldOffset(8)] public byte BoolVal;
        [FieldOffset(8)] public long IntVal;
        [FieldOffset(8)] public double FloatVal;
        [FieldOffset(8)] public nint Ptr;
        [FieldOffset(8)] public ulong SpanBlobId;
        [FieldOffset(16)] public nuint Len;
        [FieldOffset(16)] public uint Dimensions;
        [FieldOffset(16)] public uint SpanOffset;
        [FieldOffset(20)] public uint SpanLength;
    }

    [StructLayout(LayoutKind.Sequential)]
    internal struct NativeSpan
    {
        public ulong BlobId;
        public uint Offset;
        public uint Length;
    }

    [StructLayout(LayoutKind.Sequential)]
    internal struct NativeList
    {
        public NativeValue* Items;
        public nuint Len;
    }

    [StructLayout(LayoutKind.Sequential)]
    internal struct NativeMapEntry
    {
        public byte* Key;
        public nuint KeyLen;
        public NativeValue Value;
    }

    [StructLayout(LayoutKind.Sequential)]
    internal struct NativeMap
    {
        public NativeMapEntry* Entries;
        public nuint Len;
    }

    [StructLayout(LayoutKind.Sequential)]
    internal struct NativePropertyEntry
    {
        public byte* Key;
        public NativeValue Value;
    }

    [StructLayout(LayoutKind.Sequential)]
    internal struct NativeNodeSpec
    {
        public byte** Labels;
        public uint LabelCount;
        public NativePropertyEntry* Properties;
        public uint PropertyCount;
    }

    [StructLayout(LayoutKind.Sequential)]
    internal struct NativeEdgeSpec
    {
        public ulong Source;
        public ulong Target;
        public byte* EdgeType;
        public NativePropertyEntry* Properties;
        public uint PropertyCount;
    }

    [StructLayout(LayoutKind.Sequential)]
    internal struct NativeQueryParam
    {
        public byte* Name;
        public NativeValue Value;
    }

    [StructLayout(LayoutKind.Sequential)]
    internal struct NativeOpenOptionsV5
    {
        public nuint StructSize;
        public byte Create;
        public byte ReadOnly;
        public uint CacheSizeMb;
        public uint PageSize;
        public byte EnableVector;
        public ushort VectorDimensions;
        public byte EnableWal;
        public byte EnableAdjacencyCache;
        public byte Lock;
        public byte SyncMode;
        public byte FullFsync;
        public byte VectorMetric;
        public ushort VectorM;
        public ushort VectorEfConstruction;
        public byte ChangefeedRetention;
        public ulong ChangefeedRetentionValue;
    }

    [StructLayout(LayoutKind.Sequential)]
    internal struct NativeCheckpointStats
    {
        public uint PagesFlushed;
        public ulong DurationNs;
        public ulong CheckpointLsn;
        public byte WalTruncated;
    }

    [StructLayout(LayoutKind.Sequential)]
    internal struct NativeBackupStats
    {
        public ulong BytesCopied;
        public uint PagesCopied;
        public uint PagesFlushed;
        public ulong DurationNs;
    }

    [StructLayout(LayoutKind.Sequential)]
    internal struct NativeMergeStats
    {
        public ulong NodesAdded;
        public ulong NodesModified;
        public ulong NodesDeleted;
        public ulong EdgesAdded;
        public ulong EdgesModified;
        public ulong EdgesDeleted;
    }

    [StructLayout(LayoutKind.Sequential)]
    internal struct NativeTemporalEdgeOptions
    {
        public nuint StructSize;
        public ulong SourceId;
        public ulong TargetId;
        public byte* EdgeType;
        public long ValidFromMs;
        public NativePropertyEntry* Properties;
        public uint PropertyCount;
        public byte DisableSupersedeActive;
        public byte DisableCoalesceSameTarget;
        public byte* ValidFromKey;
        public byte* ValidToKey;
    }

    [StructLayout(LayoutKind.Sequential)]
    internal struct NativeForgetClosureOptions
    {
        public nuint StructSize;
        public int Mode;
        public byte** ChildEdgeTypes;
        public nuint ChildEdgeTypeCount;
        public byte UseCustomChildEdgeTypes;
        public byte** ProvenanceEdgeTypes;
        public nuint ProvenanceEdgeTypeCount;
        public byte UseCustomProvenanceEdgeTypes;
        public byte* PreserveProperty;
        public byte** RemoveLabels;
        public nuint RemoveLabelCount;
        public byte HasTimestampMs;
        public long TimestampMs;
    }

    [StructLayout(LayoutKind.Sequential)]
    internal struct NativeContextOptionsV4
    {
        public nuint StructSize;
        public byte* QueryText;
        public nuint QueryTextLen;
        public byte* FtsLabel;
        public byte* FtsProperty;
        public float* QueryVector;
        public uint QueryVectorDims;
        public byte* VectorLabel;
        public byte* VectorProperty;
        public ulong* SeedNodeIds;
        public nuint SeedCount;
        public double Damping;
        public double Epsilon;
        public ushort MaxHops;
        public uint MaxNodes;
        public uint MaxTokens;
        public byte PenalizeHubs;
        public byte UseHashEmbed;
        public byte ActiveOnly;
        public byte HasAsOfMs;
        public long AsOfMs;
        public ulong RecencyHalfLifeMs;
        public byte HasReferenceTimeMs;
        public long ReferenceTimeMs;
        public byte* RecencyProperty;
        public byte* ImportanceProperty;
        public double ImportanceWeight;
        public byte UseLocalEmbed;
        public byte* EmbedModel;
        public byte UseLocalRerank;
        public byte* RerankModel;
        public byte* RerankProperty;
        public byte HasWindowStart;
        public long WindowStartMs;
        public byte HasWindowEnd;
        public long WindowEndMs;
        public byte WindowStrict;
        public byte* FilterProperty;
        public NativeValue FilterValue;
    }

    [StructLayout(LayoutKind.Sequential)]
    internal struct NativeHierarchyOptions
    {
        public nuint StructSize;
        public byte Levels;
        public double BaseResolution;
        public double ResolutionScale;
        public byte* Label;
        public byte* RelationshipType;
        public uint SummaryMaxEntities;
        public byte DisableIncremental;
    }

    [StructLayout(LayoutKind.Sequential)]
    internal struct NativeHierarchyStats
    {
        public uint LevelsBuilt;
        public uint CommunitiesCreated;
        public uint CommunitiesUpdated;
        public uint CommunitiesUnchanged;
        public uint CommunitiesRemoved;
        public double Modularity;
    }

    [StructLayout(LayoutKind.Sequential)]
    internal struct NativeSnapshotDeltaInfo
    {
        public byte IsEncrypted;
        public byte IsBootstrap;
        public uint HeaderSize;
        public uint BlockSize;
        public uint BaseBlocks;
        public uint TargetBlocks;
        public uint ChangedBlocks;
        public uint UnchangedBlocks;
        public fixed byte DbId[16];
        public ulong DeltaBytes;
        public ulong TargetFileBytes;
        public uint ExpectedTargetCrc32C;
        public uint DeltaCrc32C;
        public double SavingsRatio;
    }

    // ── Unmanaged Arena for Temporary C String / Value Marshaling ──

    internal sealed class NativeArena : IDisposable
    {
        private readonly List<nint> _allocs = new(8);

        public void* AllocZeroed(int bytes)
        {
            nint ptr = (nint)NativeMemory.AllocZeroed((nuint)Math.Max(1, bytes));
            _allocs.Add(ptr);
            return (void*)ptr;
        }

        public byte* AllocUtf8Z(string? s)
        {
            if (s is null) return null;
            int byteCount = Encoding.UTF8.GetByteCount(s);
            byte* buf = (byte*)AllocZeroed(byteCount + 1);
            Encoding.UTF8.GetBytes(s.AsSpan(), new Span<byte>(buf, byteCount));
            buf[byteCount] = 0;
            return buf;
        }

        public readonly struct Utf8Slice(byte* ptr, nuint len)
        {
            public readonly byte* Ptr = ptr;
            public readonly nuint Len = len;
            public void Deconstruct(out byte* p, out nuint l) { p = Ptr; l = Len; }
        }

        public Utf8Slice AllocUtf8Slice(string? s)
        {
            if (string.IsNullOrEmpty(s)) return new Utf8Slice(null, 0);
            int byteCount = Encoding.UTF8.GetByteCount(s);
            byte* buf = (byte*)AllocZeroed(byteCount + 1);
            Encoding.UTF8.GetBytes(s.AsSpan(), new Span<byte>(buf, byteCount));
            buf[byteCount] = 0;
            return new Utf8Slice(buf, (nuint)byteCount);
        }

        public NativeValue MarshalValue(Value val)
        {
            NativeValue nv = default;
            nv.Type = (int)val.Kind;
            switch (val.Kind)
            {
                case ValueKind.Null:
                    break;
                case ValueKind.Bool:
                    nv.BoolVal = val.AsBool() ? (byte)1 : (byte)0;
                    break;
                case ValueKind.Int:
                    nv.IntVal = val.AsInt();
                    break;
                case ValueKind.Float:
                    nv.FloatVal = val.AsFloat();
                    break;
                case ValueKind.String:
                {
                    var (p, len) = AllocUtf8Slice(val.AsString());
                    nv.Ptr = (nint)p;
                    nv.Len = len;
                    break;
                }
                case ValueKind.Bytes:
                {
                    byte[] arr = val.AsBytes();
                    if (arr.Length > 0)
                    {
                        byte* buf = (byte*)AllocZeroed(arr.Length);
                        arr.CopyTo(new Span<byte>(buf, arr.Length));
                        nv.Ptr = (nint)buf;
                        nv.Len = (nuint)arr.Length;
                    }
                    break;
                }
                case ValueKind.Vector:
                {
                    float[] vec = val.AsVector();
                    if (vec.Length > 0)
                    {
                        float* buf = (float*)AllocZeroed(vec.Length * sizeof(float));
                        vec.CopyTo(new Span<float>(buf, vec.Length));
                        nv.Ptr = (nint)buf;
                        nv.Dimensions = (uint)vec.Length;
                    }
                    break;
                }
                case ValueKind.List:
                {
                    var items = val.AsList();
                    NativeList* listBox = (NativeList*)AllocZeroed(sizeof(NativeList));
                    if (items.Count > 0)
                    {
                        NativeValue* elems = (NativeValue*)AllocZeroed(items.Count * sizeof(NativeValue));
                        for (int i = 0; i < items.Count; i++) elems[i] = MarshalValue(items[i]);
                        listBox->Items = elems;
                        listBox->Len = (nuint)items.Count;
                    }
                    nv.Ptr = (nint)listBox;
                    break;
                }
                case ValueKind.Map:
                {
                    var dict = val.AsMap();
                    NativeMap* mapBox = (NativeMap*)AllocZeroed(sizeof(NativeMap));
                    if (dict.Count > 0)
                    {
                        NativeMapEntry* entries = (NativeMapEntry*)AllocZeroed(dict.Count * sizeof(NativeMapEntry));
                        int idx = 0;
                        foreach (var kv in dict)
                        {
                            var (kp, klen) = AllocUtf8Slice(kv.Key);
                            entries[idx].Key = kp;
                            entries[idx].KeyLen = klen;
                            entries[idx].Value = MarshalValue(kv.Value);
                            idx++;
                        }
                        mapBox->Entries = entries;
                        mapBox->Len = (nuint)dict.Count;
                    }
                    nv.Ptr = (nint)mapBox;
                    break;
                }
                case ValueKind.Span:
                {
                    BlobSpan sp = val.AsSpan();
                    nv.SpanBlobId = sp.BlobId;
                    nv.SpanOffset = sp.Offset;
                    nv.SpanLength = sp.Length;
                    break;
                }
            }
            return nv;
        }

        public void Dispose()
        {
            for (int i = _allocs.Count - 1; i >= 0; i--)
            {
                NativeMemory.Free((void*)_allocs[i]);
            }
            _allocs.Clear();
        }
    }

    internal static Value ReadNativeValue(in NativeValue nv)
    {
        return (ValueKind)nv.Type switch
        {
            ValueKind.Null => Value.Null,
            ValueKind.Bool => Value.FromBool(nv.BoolVal != 0),
            ValueKind.Int => Value.FromInt(nv.IntVal),
            ValueKind.Float => Value.FromFloat(nv.FloatVal),
            ValueKind.String => nv.Ptr == 0 || nv.Len == 0
                ? Value.FromString(string.Empty)
                : Value.FromString(Encoding.UTF8.GetString((byte*)nv.Ptr, (int)nv.Len)),
            ValueKind.Bytes => ReadBytes(nv.Ptr, (int)nv.Len),
            ValueKind.Vector => ReadVec(nv.Ptr, (int)nv.Dimensions),
            ValueKind.List => ReadList((NativeList*)nv.Ptr),
            ValueKind.Map => ReadMap((NativeMap*)nv.Ptr),
            ValueKind.Span => Value.FromSpan(new BlobSpan(nv.SpanBlobId, nv.SpanOffset, nv.SpanLength)),
            _ => Value.Null,
        };

        static Value ReadBytes(nint ptr, int len)
        {
            if (ptr == 0 || len <= 0) return Value.FromBytes([]);
            byte[] arr = new byte[len];
            new ReadOnlySpan<byte>((void*)ptr, len).CopyTo(arr);
            return Value.FromBytes(arr);
        }

        static Value ReadVec(nint ptr, int dims)
        {
            if (ptr == 0 || dims <= 0) return Value.FromVector([]);
            float[] arr = new float[dims];
            new ReadOnlySpan<float>((void*)ptr, dims).CopyTo(arr);
            return Value.FromVector(arr);
        }

        static Value ReadList(NativeList* list)
        {
            if (list == null || list->Len == 0) return Value.FromList([]);
            int n = (int)list->Len;
            Value[] arr = new Value[n];
            for (int i = 0; i < n; i++) arr[i] = ReadNativeValue(in list->Items[i]);
            return Value.FromList(arr);
        }

        static Value ReadMap(NativeMap* map)
        {
            Dictionary<string, Value> dict = new();
            if (map == null || map->Len == 0) return Value.FromMap(dict);
            int n = (int)map->Len;
            for (int i = 0; i < n; i++)
            {
                string key = map->Entries[i].Key == null || map->Entries[i].KeyLen == 0
                    ? string.Empty
                    : Encoding.UTF8.GetString(map->Entries[i].Key, (int)map->Entries[i].KeyLen);
                dict[key] = ReadNativeValue(in map->Entries[i].Value);
            }
            return Value.FromMap(dict);
        }
    }

    internal static QueryResult DecodePackedResult(ReadOnlySpan<byte> buf)
    {
        if (buf.Length < 16)
        {
            throw new LatticeException(LatticeErrorCode.Corruption, "Packed result buffer truncated");
        }
        uint magic = BinaryPrimitives.ReadUInt32LittleEndian(buf[..4]);
        if (magic != PackedResultMagic)
        {
            throw new LatticeException(LatticeErrorCode.Corruption, $"Unexpected packed magic 0x{magic:X8}");
        }
        uint colCount = BinaryPrimitives.ReadUInt32LittleEndian(buf.Slice(8, 4));
        uint rowCount = BinaryPrimitives.ReadUInt32LittleEndian(buf.Slice(12, 4));
        int offset = 16;

        string[] cols = new string[colCount];
        for (int c = 0; c < colCount; c++)
        {
            int len = (int)BinaryPrimitives.ReadUInt32LittleEndian(buf.Slice(offset, 4));
            offset += 4;
            cols[c] = len == 0 ? string.Empty : Encoding.UTF8.GetString(buf.Slice(offset, len));
            offset += len;
        }

        var rows = new IReadOnlyDictionary<string, Value>[rowCount];
        for (int r = 0; r < rowCount; r++)
        {
            var dict = new Dictionary<string, Value>((int)colCount);
            for (int c = 0; c < colCount; c++)
            {
                dict[cols[c]] = DecodePackedCell(buf, ref offset);
            }
            rows[r] = dict;
        }

        return new QueryResult(cols, rows);
    }

    private static Value DecodePackedCell(ReadOnlySpan<byte> buf, ref int offset)
    {
        byte tag = buf[offset++];
        switch ((ValueKind)tag)
        {
            case ValueKind.Null:
                return Value.Null;
            case ValueKind.Bool:
                return Value.FromBool(buf[offset++] != 0);
            case ValueKind.Int:
            {
                long v = BinaryPrimitives.ReadInt64LittleEndian(buf.Slice(offset, 8));
                offset += 8;
                return Value.FromInt(v);
            }
            case ValueKind.Float:
            {
                double v = BinaryPrimitives.ReadDoubleLittleEndian(buf.Slice(offset, 8));
                offset += 8;
                return Value.FromFloat(v);
            }
            case ValueKind.String:
            {
                int len = (int)BinaryPrimitives.ReadUInt32LittleEndian(buf.Slice(offset, 4));
                offset += 4;
                string s = len == 0 ? string.Empty : Encoding.UTF8.GetString(buf.Slice(offset, len));
                offset += len;
                return Value.FromString(s);
            }
            case ValueKind.Bytes:
            {
                int len = (int)BinaryPrimitives.ReadUInt32LittleEndian(buf.Slice(offset, 4));
                offset += 4;
                byte[] b = buf.Slice(offset, len).ToArray();
                offset += len;
                return Value.FromBytes(b);
            }
            case ValueKind.Vector:
            {
                int dims = (int)BinaryPrimitives.ReadUInt32LittleEndian(buf.Slice(offset, 4));
                offset += 4;
                float[] vec = new float[dims];
                for (int i = 0; i < dims; i++)
                {
                    vec[i] = BinaryPrimitives.ReadSingleLittleEndian(buf.Slice(offset, 4));
                    offset += 4;
                }
                return Value.FromVector(vec);
            }
            case ValueKind.List:
            {
                int count = (int)BinaryPrimitives.ReadUInt32LittleEndian(buf.Slice(offset, 4));
                offset += 4;
                Value[] list = new Value[count];
                for (int i = 0; i < count; i++) list[i] = DecodePackedCell(buf, ref offset);
                return Value.FromList(list);
            }
            case ValueKind.Map:
            {
                int count = (int)BinaryPrimitives.ReadUInt32LittleEndian(buf.Slice(offset, 4));
                offset += 4;
                var map = new Dictionary<string, Value>(count);
                for (int i = 0; i < count; i++)
                {
                    int klen = (int)BinaryPrimitives.ReadUInt32LittleEndian(buf.Slice(offset, 4));
                    offset += 4;
                    string key = klen == 0 ? string.Empty : Encoding.UTF8.GetString(buf.Slice(offset, klen));
                    offset += klen;
                    map[key] = DecodePackedCell(buf, ref offset);
                }
                return Value.FromMap(map);
            }
            case ValueKind.Span:
            {
                ulong blobId = BinaryPrimitives.ReadUInt64LittleEndian(buf.Slice(offset, 8));
                uint spanOff = BinaryPrimitives.ReadUInt32LittleEndian(buf.Slice(offset + 8, 4));
                uint spanLen = BinaryPrimitives.ReadUInt32LittleEndian(buf.Slice(offset + 12, 4));
                offset += 16;
                return Value.FromSpan(new BlobSpan(blobId, spanOff, spanLen));
            }
            default:
                throw new LatticeException(LatticeErrorCode.Corruption, $"Unknown packed cell tag {tag}");
        }
    }

    internal static void Check(int rc)
    {
        if (rc == 0) return;
        byte* msgPtr = lattice_error_message(rc);
        string msg = msgPtr != null ? Marshal.PtrToStringUTF8((nint)msgPtr) ?? $"Lattice error {rc}" : $"Lattice error {rc}";
        throw new LatticeException((LatticeErrorCode)rc, msg);
    }

    internal static string ReadBorrowedCString(byte* ptr)
        => ptr == null ? string.Empty : Marshal.PtrToStringUTF8((nint)ptr) ?? string.Empty;

    internal static string TakeOwnedString(byte* ptr, nuint len)
    {
        if (ptr == null) return string.Empty;
        try
        {
            return len > 0
                ? Encoding.UTF8.GetString(ptr, (int)len)
                : Marshal.PtrToStringUTF8((nint)ptr) ?? string.Empty;
        }
        finally
        {
            lattice_free_string(ptr);
        }
    }

    internal static byte[] TakeOwnedBytes(byte* ptr, nuint len)
    {
        if (ptr == null || len == 0)
        {
            if (ptr != null) lattice_free_bytes(ptr, 0);
            return [];
        }
        try
        {
            byte[] copy = new byte[(int)len];
            new ReadOnlySpan<byte>(ptr, (int)len).CopyTo(copy);
            return copy;
        }
        finally
        {
            lattice_free_bytes(ptr, len);
        }
    }

    internal static NativeOpenOptionsV5 BuildNativeOpenOptions(OpenOptions? opts)
    {
        opts ??= new OpenOptions();
        return new NativeOpenOptionsV5
        {
            StructSize = (nuint)sizeof(NativeOpenOptionsV5),
            Create = opts.Create ? (byte)1 : (byte)0,
            ReadOnly = opts.ReadOnly ? (byte)1 : (byte)0,
            CacheSizeMb = opts.CacheSizeMb,
            PageSize = opts.PageSize,
            EnableVector = opts.EnableVector ? (byte)1 : (byte)0,
            VectorDimensions = opts.VectorDimensions,
            EnableWal = opts.EnableWal ? (byte)1 : (byte)0,
            EnableAdjacencyCache = 0,
            Lock = opts.Lock ? (byte)1 : (byte)0,
            SyncMode = (byte)opts.SyncMode,
            FullFsync = 0,
            VectorMetric = (byte)opts.VectorMetric,
            VectorM = opts.VectorM,
            VectorEfConstruction = opts.VectorEfConstruction,
            ChangefeedRetention = (byte)opts.ChangefeedRetention,
            ChangefeedRetentionValue = opts.ChangefeedRetentionValue,
        };
    }

    // ── P/Invoke Declarations (liblattice C ABI) ──

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl)]
    internal static extern byte* lattice_version();

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl)]
    internal static extern byte* lattice_error_message(int code);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl)]
    internal static extern int lattice_open_v5(byte* path, NativeOpenOptionsV5* options, nint* dbOut);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl)]
    internal static extern int lattice_open_encrypted(byte* path, byte* key, nuint keyLen, NativeOpenOptionsV5* options, nint* dbOut);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl)]
    internal static extern int lattice_close(nint db);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl)]
    internal static extern int lattice_checkpoint(nint db, int mode, NativeCheckpointStats* statsOut);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl)]
    internal static extern int lattice_database_backup(nint db, byte* destPath, NativeBackupStats* statsOut);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl)]
    internal static extern int lattice_database_fork(nint db, nint* forkOut);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl)]
    internal static extern int lattice_database_diff_json(nint branchDb, nint baseDb, byte** jsonOut, nuint* lenOut);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl)]
    internal static extern int lattice_database_merge_fork(nint targetDb, nint forkDb, NativeMergeStats* statsOut);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl)]
    internal static extern int lattice_serialize(nint db, byte** bytesOut, nuint* lenOut);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl)]
    internal static extern int lattice_deserialize_v5(byte* bytes, nuint len, NativeOpenOptionsV5* options, nint* dbOut);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl)]
    internal static extern void lattice_free_bytes(byte* bytes, nuint len);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl)]
    internal static extern void lattice_free_string(byte* str);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl)]
    internal static extern void lattice_free_node_ids(ulong* ids, nuint count);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl)]
    internal static extern void lattice_value_free(NativeValue* value);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl)]
    internal static extern int lattice_begin(nint db, int mode, nint* txnOut);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl)]
    internal static extern int lattice_commit(nint txn);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl)]
    internal static extern int lattice_rollback(nint txn);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl)]
    internal static extern int lattice_node_create(nint txn, byte* label, ulong* nodeOut);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl)]
    internal static extern int lattice_node_add_label(nint txn, ulong nodeId, byte* label);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl)]
    internal static extern int lattice_node_remove_label(nint txn, ulong nodeId, byte* label);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl)]
    internal static extern int lattice_node_delete(nint txn, ulong nodeId);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl)]
    internal static extern int lattice_node_detach_delete(nint txn, ulong nodeId);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl)]
    internal static extern int lattice_node_set_property(nint txn, ulong nodeId, byte* key, NativeValue* value);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl)]
    internal static extern int lattice_node_get_property(nint txn, ulong nodeId, byte* key, NativeValue* valueOut);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl)]
    internal static extern int lattice_node_get_properties(nint txn, ulong nodeId, NativeValue* valueOut);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl)]
    internal static extern int lattice_node_exists(nint txn, ulong nodeId, byte* existsOut);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl)]
    internal static extern int lattice_node_get_labels(nint txn, ulong nodeId, byte** labelsOut);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl)]
    internal static extern int lattice_node_property_index_create(nint db, byte* label, byte* property);

    [StructLayout(LayoutKind.Sequential)]
    internal struct LatticeFtsIndexOptions
    {
        public byte UseStemming;
        public byte SplitIdentifiers;
        public byte Trigrams;
        public byte RemoveStopWords;
        public byte RemoveAccents;
    }

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl)]
    internal static extern int lattice_node_fts_index_create(nint db, byte* label, byte* property);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl)]
    internal static extern int lattice_node_fts_index_create_with_options(nint db, byte* label, byte* property, LatticeFtsIndexOptions* options);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl)]
    internal static extern int lattice_edge_fts_index_create(nint db, byte* edgeType, byte* property);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl)]
    internal static extern int lattice_edge_fts_index_create_with_options(nint db, byte* edgeType, byte* property, LatticeFtsIndexOptions* options);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl)]
    internal static extern int lattice_node_vector_index_create(nint db, byte* label, byte* property, ushort dimensions, byte metric, ushort m, ushort efConstruction);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl)]
    internal static extern int lattice_node_set_vector(nint txn, ulong nodeId, byte* key, float* vector, uint dimensions);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl)]
    internal static extern int lattice_node_get_vector(nint txn, ulong nodeId, byte* key, float** vectorOut, uint* dimsOut);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl)]
    internal static extern int lattice_node_has_vector(nint txn, ulong nodeId, byte* key, byte* hasVectorOut);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl)]
    internal static extern int lattice_node_remove_vector(nint txn, ulong nodeId, byte* key);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl)]
    internal static extern void lattice_free_vector(float* vector, uint dimensions);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl)]
    internal static extern int lattice_batch_insert_nodes(nint txn, NativeNodeSpec* nodes, uint count, ulong* nodeIdsOut, uint* countOut);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl)]
    internal static extern int lattice_batch_insert_edges(nint txn, NativeEdgeSpec* edges, uint count, ulong* edgeIdsOut, uint* countOut);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl)]
    internal static extern int lattice_node_upsert_by_key(nint txn, byte* label, byte* keyProperty, NativeValue* keyValue, NativePropertyEntry* properties, uint propertyCount, ulong* nodeIdOut, byte* createdOut);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl)]
    internal static extern int lattice_edge_create(nint txn, ulong source, ulong target, byte* edgeType, ulong* edgeOut);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl)]
    internal static extern int lattice_edge_delete(nint txn, ulong source, ulong target, byte* edgeType);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl)]
    internal static extern int lattice_edge_set_property(nint txn, ulong edgeId, byte* key, NativeValue* value);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl)]
    internal static extern int lattice_edge_get_property(nint txn, ulong edgeId, byte* key, NativeValue* valueOut);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl)]
    internal static extern int lattice_edge_assert_temporal(nint txn, NativeTemporalEdgeOptions* options, ulong* edgeIdOut, uint* supersededCountOut);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl)]
    internal static extern int lattice_forget_closure(nint txn, ulong* rootIds, nuint rootCount, NativeForgetClosureOptions* options, uint* rootsProcessedOut, uint* derivedAffectedOut);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl)]
    internal static extern int lattice_edge_get_outgoing(nint txn, ulong nodeId, nint* resultOut);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl)]
    internal static extern int lattice_edge_get_incoming(nint txn, ulong nodeId, nint* resultOut);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl)]
    internal static extern uint lattice_edge_result_count(nint result);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl)]
    internal static extern int lattice_edge_result_get_id(nint result, uint index, ulong* edgeIdOut);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl)]
    internal static extern int lattice_edge_result_get(nint result, uint index, ulong* sourceOut, ulong* targetOut, byte** edgeTypeOut, uint* edgeTypeLenOut);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl)]
    internal static extern void lattice_edge_result_free(nint result);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl)]
    internal static extern int lattice_vector_search(nint db, float* vector, uint dimensions, uint k, ushort efSearch, nint* resultOut);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl)]
    internal static extern int lattice_vector_search_index(nint db, byte* label, byte* property, float* vector, uint dimensions, uint k, ushort efSearch, nint* resultOut);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl)]
    internal static extern int lattice_vector_search_filtered(nint db, byte* label, byte* vectorProperty, float* vector, uint dimensions, uint k, ushort efSearch, byte* filterProperty, NativeValue* filterValue, nint* resultOut);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl)]
    internal static extern uint lattice_vector_result_count(nint result);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl)]
    internal static extern int lattice_vector_result_get(nint result, uint index, ulong* nodeIdOut, float* distanceOut);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl)]
    internal static extern void lattice_vector_result_free(nint result);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl)]
    internal static extern int lattice_fts_search(nint db, byte* label, byte* property, byte* query, nuint queryLen, uint limit, nint* resultOut);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl)]
    internal static extern uint lattice_fts_result_count(nint result);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl)]
    internal static extern int lattice_fts_result_get(nint result, uint index, ulong* nodeIdOut, float* scoreOut);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl)]
    internal static extern void lattice_fts_result_free(nint result);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl)]
    internal static extern int lattice_database_query_packed(nint db, byte* cypher, nuint cypherLen, NativeQueryParam* parameters, nuint paramCount, nint* resultOut);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl)]
    internal static extern int lattice_packed_result_data(nint result, byte** dataOut, nuint* lenOut);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl)]
    internal static extern int lattice_packed_result_error_stage(nint result);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl)]
    internal static extern byte* lattice_packed_result_error_message(nint result);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl)]
    internal static extern byte* lattice_packed_result_error_code(nint result);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl)]
    internal static extern byte lattice_packed_result_error_has_location(nint result, uint* lineOut, uint* colOut, uint* lenOut);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl)]
    internal static extern void lattice_packed_result_free(nint result);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl)]
    internal static extern int lattice_graph_ppr(nint db, ulong* seedIds, double* seedWeights, nuint seedCount, double damping, double epsilon, ushort maxHops, uint maxResults, byte penalizeHubs, nint* resultOut);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl)]
    internal static extern uint lattice_ppr_result_count(nint result);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl)]
    internal static extern int lattice_ppr_result_get(nint result, uint index, ulong* nodeIdOut, double* scoreOut, ushort* hopOut, byte* isSeedOut);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl)]
    internal static extern void lattice_ppr_result_free(nint result);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl)]
    internal static extern int lattice_retrieve_context_v4(nint db, NativeContextOptionsV4* options, nint* resultOut);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl)]
    internal static extern uint lattice_context_result_node_count(nint result);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl)]
    internal static extern int lattice_context_result_get_node(nint result, uint index, ulong* nodeIdOut, double* scoreOut, ushort* hopOut, byte* isSeedOut);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl)]
    internal static extern uint lattice_context_result_edge_count(nint result);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl)]
    internal static extern int lattice_context_result_get_edge(nint result, uint index, ulong* edgeIdOut, ulong* sourceOut, ulong* targetOut, byte** edgeTypeOut, uint* edgeTypeLenOut);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl)]
    internal static extern int lattice_context_result_text(nint result, byte** textOut, nuint* lenOut);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl)]
    internal static extern int lattice_context_result_json(nint result, byte** jsonOut, nuint* lenOut);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl)]
    internal static extern int lattice_context_result_stats(nint result, uint* estimatedTokensOut, byte* truncatedOut);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl)]
    internal static extern void lattice_context_result_free(nint result);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl)]
    internal static extern int lattice_refresh_hierarchy(nint db, NativeHierarchyOptions* options, NativeHierarchyStats* statsOut);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl)]
    internal static extern int lattice_set_community_summary(nint db, ulong communityNodeId, byte* summary, nuint summaryLen);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl)]
    internal static extern int lattice_database_snapshot_manifest(nint db, byte** manifestOut, nuint* manifestLenOut);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl)]
    internal static extern int lattice_database_snapshot_diff(nint db, byte* baseManifest, nuint baseManifestLen, byte** deltaOut, nuint* deltaLenOut);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl)]
    internal static extern int lattice_snapshot_manifest_bytes(byte* dbBytes, nuint dbLen, byte** manifestOut, nuint* manifestLenOut);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl)]
    internal static extern int lattice_snapshot_diff_bytes(byte* baseManifest, nuint baseManifestLen, byte* targetBytes, nuint targetLen, byte** deltaOut, nuint* deltaLenOut);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl)]
    internal static extern int lattice_snapshot_apply_bytes(byte* baseBytes, nuint baseLen, byte* deltaBytes, nuint deltaLen, byte** targetOut, nuint* targetLenOut);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl)]
    internal static extern int lattice_snapshot_inspect_delta(byte* deltaBytes, nuint deltaLen, NativeSnapshotDeltaInfo* infoOut);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl)]
    internal static extern int lattice_database_metrics_json(nint db, byte** jsonOut, nuint* lenOut);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl)]
    internal static extern int lattice_database_metrics_prometheus(nint db, byte** textOut, nuint* lenOut);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl)]
    internal static extern int lattice_hash_embed(byte* text, nuint textLen, ushort dimensions, float** vectorOut, uint* dimsOut);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl)]
    internal static extern void lattice_hash_embed_free(float* vector, uint dimensions);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl)]
    internal static extern int lattice_local_embed(byte* text, nuint textLen, byte* model, float** vectorOut, uint* dimsOut);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl)]
    internal static extern int lattice_local_rerank(byte* query, nuint queryLen, byte** docs, nuint* docLens, nuint count, byte* model, float* scoresOut);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl)]
    internal static extern int lattice_blob_put(nint txn, byte* data, nuint len, byte isText, NativeSpan* spanOut);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl)]
    internal static extern int lattice_span_read(nint db, nint txn, NativeSpan span, uint sliceOffset, uint maxLen, byte* bufOut, nuint* bytesReadOut, byte* isTextOut);

    [DllImport(LibName, CallingConvention = CallingConvention.Cdecl)]
    internal static extern int lattice_blobs_gc(nint db, ulong* chunksCompactedOut, ulong* bytesReclaimedOut);
}
