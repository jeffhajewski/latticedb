using System.Buffers.Binary;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using System.Text;

namespace LatticeDB;

public enum LatticeErrorCode : int
{
    Ok = 0,
    Error = -1,
    Io = -2,
    Corruption = -3,
    NotFound = -4,
    AlreadyExists = -5,
    InvalidArg = -6,
    TxnAborted = -7,
    LockTimeout = -8,
    ReadOnly = -9,
    Full = -10,
    VersionMismatch = -11,
    Checksum = -12,
    OutOfMemory = -13,
    Unsupported = -14,
    ValueTooLarge = -15,
    DatabaseLocked = -16,
    HasRelationships = -17,
    ConfigMismatch = -18,
    NeedsNewerWriter = -19,
}

public enum QueryErrorStage : int
{
    None = 0,
    Parse = 1,
    Semantic = 2,
    Plan = 3,
    Execution = 4,
}

public class LatticeException : Exception
{
    public LatticeErrorCode Code { get; }

    public LatticeException(LatticeErrorCode code, string message)
        : base(message)
    {
        Code = code;
    }
}

public sealed class LatticeQueryException : LatticeException
{
    public QueryErrorStage Stage { get; }
    public string? DiagnosticCode { get; }
    public uint? Line { get; }
    public uint? Column { get; }
    public uint? Length { get; }

    public LatticeQueryException(
        LatticeErrorCode code,
        QueryErrorStage stage,
        string message,
        string? diagnosticCode = null,
        uint? line = null,
        uint? column = null,
        uint? length = null)
        : base(code, message)
    {
        Stage = stage;
        DiagnosticCode = diagnosticCode;
        Line = line;
        Column = column;
        Length = length;
    }
}

public enum ValueKind : int
{
    Null = 0,
    Bool = 1,
    Int = 2,
    Float = 3,
    String = 4,
    Bytes = 5,
    Vector = 6,
    List = 7,
    Map = 8,
    Span = 9,
}

/// <summary>
/// 16-byte immutable slice (<paramref name="BlobId"/>, <paramref name="Offset"/>, <paramref name="Length"/>)
/// pointing into a BLAKE3-256 content-addressed blob stored in the database's BLOBS B+Tree.
/// </summary>
public readonly record struct BlobSpan(ulong BlobId, uint Offset, uint Length)
{
    public BlobSpan Slice(uint subOffset, uint subLength)
    {
        if ((ulong)subOffset + subLength > Length)
        {
            throw new ArgumentOutOfRangeException(nameof(subLength), "Slice exceeds BlobSpan bounds.");
        }
        return new BlobSpan(BlobId, Offset + subOffset, subLength);
    }
}

public readonly record struct BlobsGcStats(ulong ChunksCompacted, ulong BytesReclaimed);

/// <summary>
/// Rich property and Cypher value supporting scalars, byte slices, float32 vectors, lists, and maps.
/// </summary>
public readonly struct Value : IEquatable<Value>
{
    public ValueKind Kind { get; }
    private readonly object? _box;
    private readonly long _i64;
    private readonly double _f64;

    private Value(ValueKind kind, long i64 = 0, double f64 = 0, object? box = null)
    {
        Kind = kind;
        _i64 = i64;
        _f64 = f64;
        _box = box;
    }

    public static Value Null => new(ValueKind.Null);
    public static Value FromBool(bool v) => new(ValueKind.Bool, i64: v ? 1 : 0);
    public static Value FromInt(long v) => new(ValueKind.Int, i64: v);
    public static Value FromFloat(double v) => new(ValueKind.Float, f64: v);
    public static Value FromString(string v) => new(ValueKind.String, box: v ?? string.Empty);
    public static Value FromBytes(byte[] v) => new(ValueKind.Bytes, box: (byte[])v.Clone());
    public static Value FromVector(float[] v) => new(ValueKind.Vector, box: (float[])v.Clone());
    public static Value FromList(IReadOnlyList<Value> items) => new(ValueKind.List, box: items.ToArray());
    public static Value FromMap(IReadOnlyDictionary<string, Value> entries)
        => new(ValueKind.Map, box: new Dictionary<string, Value>(entries));
    public static Value FromSpan(BlobSpan span) => new(ValueKind.Span, box: span);

    public bool IsNull => Kind == ValueKind.Null;
    public bool AsBool() => Kind == ValueKind.Bool ? _i64 != 0 : throw new InvalidCastException($"Value is {Kind}, not Bool");
    public long AsInt() => Kind == ValueKind.Int ? _i64 : throw new InvalidCastException($"Value is {Kind}, not Int");
    public double AsFloat() => Kind switch
    {
        ValueKind.Float => _f64,
        ValueKind.Int => _i64,
        _ => throw new InvalidCastException($"Value is {Kind}, not Float"),
    };
    public string AsString() => Kind == ValueKind.String ? (string)_box! : throw new InvalidCastException($"Value is {Kind}, not String");
    public byte[] AsBytes() => Kind == ValueKind.Bytes ? (byte[])_box! : throw new InvalidCastException($"Value is {Kind}, not Bytes");
    public float[] AsVector() => Kind == ValueKind.Vector ? (float[])_box! : throw new InvalidCastException($"Value is {Kind}, not Vector");
    public IReadOnlyList<Value> AsList() => Kind == ValueKind.List ? (Value[])_box! : throw new InvalidCastException($"Value is {Kind}, not List");
    public IReadOnlyDictionary<string, Value> AsMap() => Kind == ValueKind.Map ? (Dictionary<string, Value>)_box! : throw new InvalidCastException($"Value is {Kind}, not Map");
    public BlobSpan AsSpan() => Kind == ValueKind.Span ? (BlobSpan)_box! : throw new InvalidCastException($"Value is {Kind}, not Span");

    public static implicit operator Value(bool v) => FromBool(v);
    public static implicit operator Value(int v) => FromInt(v);
    public static implicit operator Value(long v) => FromInt(v);
    public static implicit operator Value(double v) => FromFloat(v);
    public static implicit operator Value(float v) => FromFloat(v);
    public static implicit operator Value(string? v) => v is null ? Null : FromString(v);
    public static implicit operator Value(byte[] v) => FromBytes(v);
    public static implicit operator Value(float[] v) => FromVector(v);
    public static implicit operator Value(BlobSpan v) => FromSpan(v);

    public bool Equals(Value other)
    {
        if (Kind != other.Kind) return false;
        return Kind switch
        {
            ValueKind.Null => true,
            ValueKind.Bool or ValueKind.Int => _i64 == other._i64,
            ValueKind.Float => _f64.Equals(other._f64),
            ValueKind.String => string.Equals((string?)_box, (string?)other._box, StringComparison.Ordinal),
            ValueKind.Bytes => ((byte[])_box!).AsSpan().SequenceEqual((byte[])other._box!),
            ValueKind.Vector => ((float[])_box!).AsSpan().SequenceEqual((float[])other._box!),
            ValueKind.List => ((Value[])_box!).SequenceEqual((Value[])other._box!),
            ValueKind.Map => MapEquals((Dictionary<string, Value>)_box!, (Dictionary<string, Value>)other._box!),
            ValueKind.Span => ((BlobSpan)_box!).Equals((BlobSpan)other._box!),
            _ => false,
        };
    }

    private static bool MapEquals(Dictionary<string, Value> a, Dictionary<string, Value> b)
    {
        if (a.Count != b.Count) return false;
        foreach (var kv in a)
        {
            if (!b.TryGetValue(kv.Key, out var bv) || !kv.Value.Equals(bv)) return false;
        }
        return true;
    }

    public override bool Equals(object? obj) => obj is Value v && Equals(v);
    public override int GetHashCode() => HashCode.Combine(Kind, _i64, _f64, _box);

    public override string ToString() => Kind switch
    {
        ValueKind.Null => "null",
        ValueKind.Bool => _i64 != 0 ? "true" : "false",
        ValueKind.Int => _i64.ToString(),
        ValueKind.Float => _f64.ToString("G"),
        ValueKind.String => (string)_box!,
        ValueKind.Bytes => $"byte[{((byte[])_box!).Length}]",
        ValueKind.Vector => $"float[{((float[])_box!).Length}]",
        ValueKind.List => $"[{string.Join(", ", (Value[])_box!)}]",
        ValueKind.Map => $"{{{string.Join(", ", ((Dictionary<string, Value>)_box!).Select(kv => $"{kv.Key}: {kv.Value}"))}}}",
        ValueKind.Span => $"span({((BlobSpan)_box!).BlobId}, {((BlobSpan)_box!).Offset}, {((BlobSpan)_box!).Length})",
        _ => "unknown",
    };
}

public enum SyncMode : byte
{
    Default = 0,
    Full = 1,
    Normal = 2,
}

public enum VectorMetric : byte
{
    Default = 0,
    Cosine = 1,
    Euclidean = 2,
    DotProduct = 3,
}

public enum ChangefeedRetention : byte
{
    Default = 0,
    All = 1,
    Last = 2,
    Age = 3,
    Off = 4,
}

public enum CheckpointMode : int
{
    Passive = 0,
    Full = 1,
    Truncate = 2,
}

public sealed class OpenOptions
{
    public bool Create { get; set; }
    public bool ReadOnly { get; set; }
    public uint CacheSizeMb { get; set; } = 100;
    public uint PageSize { get; set; } = 4096;
    public bool EnableVector { get; set; }
    public ushort VectorDimensions { get; set; } = 128;
    public bool EnableWal { get; set; } = true;
    public bool Lock { get; set; } = true;
    public SyncMode SyncMode { get; set; } = SyncMode.Default;
    public VectorMetric VectorMetric { get; set; } = VectorMetric.Default;
    public ushort VectorM { get; set; }
    public ushort VectorEfConstruction { get; set; }
    public ChangefeedRetention ChangefeedRetention { get; set; } = ChangefeedRetention.Default;
    public ulong ChangefeedRetentionValue { get; set; }
    public string? EncryptionKey { get; set; }
    public byte[]? EncryptionKeyBytes { get; set; }
}

public sealed class QueryResult
{
    public IReadOnlyList<string> Columns { get; }
    public IReadOnlyList<IReadOnlyDictionary<string, Value>> Rows { get; }

    public QueryResult(IReadOnlyList<string> columns, IReadOnlyList<IReadOnlyDictionary<string, Value>> rows)
    {
        Columns = columns;
        Rows = rows;
    }
}

public readonly record struct VectorSearchHit(ulong NodeId, float Distance);
public readonly record struct FtsSearchHit(ulong NodeId, float Score);
public readonly record struct EdgeRecord(ulong EdgeId, ulong SourceId, ulong TargetId, string EdgeType);
public readonly record struct PprEntry(ulong NodeId, double Score, ushort Hop, bool IsSeed);
public readonly record struct UpsertNodeResult(ulong NodeId, bool Created);
public readonly record struct TemporalAssertResult(ulong EdgeId, uint SupersededCount);
public readonly record struct ForgetClosureResult(uint RootsProcessed, uint DerivedAffected);
public readonly record struct CheckpointStats(uint PagesFlushed, ulong DurationNs, ulong CheckpointLsn, bool WalTruncated);
public readonly record struct BackupStats(ulong BytesCopied, uint PagesCopied, uint PagesFlushed, ulong DurationNs);
public readonly record struct MergeStats(ulong NodesAdded, ulong NodesModified, ulong NodesDeleted, ulong EdgesAdded, ulong EdgesModified, ulong EdgesDeleted);

public sealed record NodeSpec(IReadOnlyList<string> Labels, IReadOnlyDictionary<string, Value>? Properties = null);
public sealed record EdgeSpec(ulong SourceId, ulong TargetId, string EdgeType, IReadOnlyDictionary<string, Value>? Properties = null);

public enum ForgetMode : int
{
    HardDelete = 0,
    Tombstone = 1,
}

public sealed class ForgetClosureOptions
{
    public ForgetMode Mode { get; set; } = ForgetMode.HardDelete;
    public string? PreserveProperty { get; set; }
    public IReadOnlyList<string>? RemoveLabels { get; set; }
    public long? TimestampMs { get; set; }
}

public sealed class ContextOptions
{
    public string? Query { get; set; }
    public string? FtsLabel { get; set; }
    public string? FtsProperty { get; set; }
    public float[]? QueryVector { get; set; }
    public string? VectorLabel { get; set; }
    public string? VectorProperty { get; set; }
    public ulong[]? SeedNodeIds { get; set; }
    public double Damping { get; set; } = 0.85;
    public double Epsilon { get; set; } = 1e-4;
    public ushort MaxHops { get; set; } = 2;
    public uint MaxNodes { get; set; } = 20;
    public uint MaxTokens { get; set; } = 2000;
    public bool PenalizeHubs { get; set; } = true;
    public bool UseHashEmbed { get; set; }
    public bool ActiveOnly { get; set; }
    public long? AsOfMs { get; set; }
    public ulong RecencyHalfLifeMs { get; set; }
    public long? ReferenceTimeMs { get; set; }
    public string? RecencyProperty { get; set; }
    public string? ImportanceProperty { get; set; }
    public double ImportanceWeight { get; set; }
    public bool UseLocalEmbed { get; set; }
    public string? EmbedModel { get; set; }
    public bool UseLocalRerank { get; set; }
    public string? RerankModel { get; set; }
    public string? RerankProperty { get; set; }
    public long? WindowStartMs { get; set; }
    public long? WindowEndMs { get; set; }
    public bool WindowStrict { get; set; }
    public string? FilterProperty { get; set; }
    public Value? FilterValue { get; set; }

    public ContextOptions(string? query = null)
    {
        Query = query;
    }
}

public readonly record struct ContextNode(ulong NodeId, double Score, ushort Hop, bool IsSeed);
public readonly record struct ContextEdge(ulong EdgeId, ulong SourceId, ulong TargetId, string EdgeType);

public sealed record ContextResult(
    string Text,
    string Json,
    IReadOnlyList<ContextNode> Nodes,
    IReadOnlyList<ContextEdge> Edges,
    uint EstimatedTokens,
    bool Truncated
);

public sealed class HierarchyOptions
{
    public byte Levels { get; set; } = 2;
    public double BaseResolution { get; set; } = 1.0;
    public double ResolutionScale { get; set; } = 0.35;
    public string? Label { get; set; }
    public string? RelationshipType { get; set; }
    public uint SummaryMaxEntities { get; set; } = 8;
    public bool DisableIncremental { get; set; }
}

public readonly record struct HierarchyStats(
    uint LevelsBuilt,
    uint CommunitiesCreated,
    uint CommunitiesUpdated,
    uint CommunitiesUnchanged,
    uint CommunitiesRemoved,
    double Modularity
);

public sealed record SnapshotDeltaInfo(
    bool IsEncrypted,
    bool IsBootstrap,
    uint HeaderSize,
    uint BlockSize,
    uint BaseBlocks,
    uint TargetBlocks,
    uint ChangedBlocks,
    uint UnchangedBlocks,
    byte[] DbId,
    ulong DeltaBytes,
    ulong TargetFileBytes,
    uint ExpectedTargetCrc32C,
    uint DeltaCrc32C,
    double SavingsRatio
);

public sealed class FtsIndexOptions
{
    public string? Preset { get; init; }
    public bool Stemming { get; init; } = true;
    public bool SplitIdentifiers { get; init; } = true;
    public bool? Trigrams { get; init; }
    public bool StopWords { get; init; } = true;
    public bool RemoveAccents { get; init; } = true;

    public static FtsIndexOptions Default => new();
    public static FtsIndexOptions Code => new() { Preset = "code", Trigrams = true };
}
