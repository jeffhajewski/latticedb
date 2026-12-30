using System.Text;
using Xunit;

namespace LatticeDB.Tests;

public sealed class DatabaseTests
{
    [Fact]
    public void Version_MatchesCurrentEngineRelease()
    {
        string ver = Database.Version();
        Assert.Equal("0.25.0", ver);
    }

    [Fact]
    public void Crud_Transactions_Rollback_And_CypherParameters_Work()
    {
        using var db = Database.OpenMemory();
        db.CreateNodePropertyIndex("Person", "handle");

        var (aliceId, bobId) = db.Write(tx =>
        {
            var u1 = tx.UpsertNodeByKey("Person", "handle", "alice", new Dictionary<string, Value>
            {
                ["name"] = "Alice Chen",
                ["rank"] = 1,
                ["active"] = true,
            });
            Assert.True(u1.Created);

            var u1Again = tx.UpsertNodeByKey("Person", "handle", "alice", new Dictionary<string, Value>
            {
                ["rank"] = 2,
            });
            Assert.False(u1Again.Created);
            Assert.Equal(u1.NodeId, u1Again.NodeId);

            ulong bId = tx.CreateNode("Person", new Dictionary<string, Value>
            {
                ["handle"] = "bob",
                ["name"] = "Bob Ortiz",
                ["tags"] = Value.FromList(["systems", "zig"]),
            });
            tx.AddLabel(bId, "Maintainer");
            tx.CreateEdge(u1.NodeId, bId, "COLLABORATES_WITH", new Dictionary<string, Value>
            {
                ["weight"] = 0.95,
            });
            return (u1.NodeId, bId);
        });

        // Verify uncommitted write rolls back cleanly on Dispose
        using (var aborted = db.BeginWrite())
        {
            aborted.SetNodeProperty(aliceId, "name", "ShouldRollback");
        }

        var (props, bobLabels, outgoing) = db.Read(tx => (
            tx.GetNodeProperties(aliceId),
            tx.GetLabels(bobId),
            tx.GetOutgoingEdges(aliceId)));

        Assert.Equal("Alice Chen", props["name"].AsString());
        Assert.Equal(2L, props["rank"].AsInt());
        Assert.Contains("Maintainer", bobLabels);
        Assert.Single(outgoing);
        Assert.Equal(bobId, outgoing[0].TargetId);
        Assert.Equal("COLLABORATES_WITH", outgoing[0].EdgeType);

        var res = db.Query(
            "MATCH (a:Person)-[r:COLLABORATES_WITH]->(b:Person) WHERE a.handle = $h RETURN a.name AS src, b.name AS dst, r.weight AS w",
            new Dictionary<string, Value> { ["h"] = "alice" });

        Assert.Single(res.Rows);
        Assert.Equal("Alice Chen", res.Rows[0]["src"].AsString());
        Assert.Equal("Bob Ortiz", res.Rows[0]["dst"].AsString());
        Assert.True(Math.Abs(res.Rows[0]["w"].AsFloat() - 0.95) < 1e-6);

        // Structured query diagnostic exception on syntax error
        var qErr = Assert.Throws<LatticeQueryException>(() => db.Query("MATCH (n RETURN n"));
        Assert.Equal(QueryErrorStage.Parse, qErr.Stage);
    }

    [Fact]
    public void BatchInsert_HnswVectors_FilteredSearch_And_Bm25Fts_Work()
    {
        using var db = Database.OpenMemory();
        db.CreateNodeFtsIndex("Note", "body");
        db.CreateNodeVectorIndex("Note", "vec", dimensions: 64);
        db.CreateNodePropertyIndex("Note", "tenant");

        float[] vEnc = Embedding.HashEmbed("XChaCha20-Poly1305 page AEAD encryption vault", 64);
        float[] vHnsw = Embedding.HashEmbed("Two-tier SQ8 quantized HNSW vector index", 64);
        float[] vOtherTenant = Embedding.HashEmbed("XChaCha20-Poly1305 page AEAD encryption vault", 64);

        ulong[] ids = db.Write(tx =>
        {
            var created = tx.BatchInsertNodes([
                new NodeSpec(["Note"], new Dictionary<string, Value> { ["tenant"] = "acme", ["body"] = "XChaCha20-Poly1305 seals every 4KB database page and WAL frame" }),
                new NodeSpec(["Note"], new Dictionary<string, Value> { ["tenant"] = "acme", ["body"] = "Two-tier HNSW navigates SQ8 vectors in RAM and rescores exact f32" }),
                new NodeSpec(["Note"], new Dictionary<string, Value> { ["tenant"] = "other", ["body"] = "XChaCha20-Poly1305 vault key rotation for isolated tenant" }),
            ]);
            tx.SetVector(created[0], vEnc, "vec");
            tx.SetVector(created[1], vHnsw, "vec");
            tx.SetVector(created[2], vOtherTenant, "vec");
            Assert.True(tx.HasVector(created[0], "vec"));
            tx.BatchInsertEdges([
                new EdgeSpec(created[0], created[1], "RELATES_TO"),
            ]);
            return created;
        });

        var ftsHits = db.FtsSearch("Note", "body", "XChaCha20 OR HNSW", limit: 10);
        Assert.Equal(3, ftsHits.Length);

        var filteredHits = db.VectorSearchFiltered("Note", "vec", vEnc, "tenant", "acme", k: 5);
        Assert.Equal(2, filteredHits.Length);
        Assert.Equal(ids[0], filteredHits[0].NodeId);
        Assert.DoesNotContain(filteredHits, h => h.NodeId == ids[2]);
    }

    [Fact]
    public void Ppr_ForgetClosure_SerializeDeserialize_Backup_And_Metrics_Work()
    {
        using var db = Database.OpenMemory();

        var (docId, chunkId, summaryId) = db.Write(tx =>
        {
            ulong doc = tx.CreateNode("SourceDoc", new Dictionary<string, Value> { ["title"] = "GDPR User Record" });
            ulong chunk = tx.CreateNode("Chunk", new Dictionary<string, Value> { ["text"] = "Raw user profile fragment" });
            ulong summary = tx.CreateNode("Claim", new Dictionary<string, Value> { ["text"] = "Derived user summary" });
            tx.CreateEdge(doc, chunk, "HAS_CHUNK");
            tx.CreateEdge(summary, chunk, "DERIVED_FROM");
            return (doc, chunk, summary);
        });

        var ppr = db.PersonalizedPageRank([docId], maxHops: 2, maxResults: 10);
        Assert.True(ppr.Length >= 2);
        Assert.Equal(docId, ppr[0].NodeId);
        Assert.True(ppr[0].IsSeed);

        // Provenance DAG cascade invalidation in tombstone mode
        var forgotten = db.Write(tx => tx.ForgetClosure([docId], new ForgetClosureOptions
        {
            Mode = ForgetMode.Tombstone,
            TimestampMs = 1_735_000_000_000L,
        }));
        Assert.Equal(1u, forgotten.RootsProcessed);
        Assert.True(forgotten.DerivedAffected >= 1u);
        _ = chunkId;
        _ = summaryId;

        // Observability exports
        string metricsJson = db.MetricsJson();
        string metricsProm = db.MetricsPrometheus();
        Assert.Contains("buffer_pool", metricsJson);
        Assert.Contains("lattice_", metricsProm);

        // Serialize -> Deserialize roundtrip
        byte[] serialized = db.Serialize();
        Assert.True(serialized.Length >= 4096);
        using var restored = Database.Deserialize(serialized);
        var countRes = restored.Query("MATCH (n) RETURN count(n) AS c");
        Assert.Equal(3L, countRes.Rows[0]["c"].AsInt());

        // Online hot backup
        string backupPath = Path.Combine(Path.GetTempPath(), $"lattice_dotnet_backup_{Guid.NewGuid():N}.ltdb");
        try
        {
            var bStats = restored.Backup(backupPath);
            Assert.True(bStats.BytesCopied >= 4096);
            using var fromBackup = Database.Open(backupPath, new OpenOptions { ReadOnly = true });
            var check = fromBackup.Query("MATCH (d:SourceDoc) RETURN count(d) AS c");
            Assert.Equal(1L, check.Rows[0]["c"].AsInt());
        }
        finally
        {
            if (File.Exists(backupPath)) File.Delete(backupPath);
        }
    }

    [Fact]
    public void EncryptedVault_TemporalAsOf_CopyOnWriteFork_Hierarchy_And_SnapshotDelta_Work()
    {
        string tempDir = Path.Combine(Path.GetTempPath(), $"lattice_dotnet_test_{Guid.NewGuid():N}");
        Directory.CreateDirectory(tempDir);
        string vaultPath = Path.Combine(tempDir, "encrypted.ltdb");
        string replicaPath = Path.Combine(tempDir, "replica.ltdb");

        try
        {
            byte[] baseBytes;
            byte[] baseManifest;

            using (var db = Database.Open(vaultPath, new OpenOptions
            {
                Create = true,
                EncryptionKey = "dotnet-post-quantum-ready-secret-key",
            }))
            {
                db.CreateNodeFtsIndex("Service", "summary");

                db.Write(tx =>
                {
                    var n = tx.BatchInsertNodes([
                        new NodeSpec(["Service"], new Dictionary<string, Value> { ["name"] = "AuthGateway", ["summary"] = "OAuth2 token verification and passkey auth" }),
                        new NodeSpec(["Service"], new Dictionary<string, Value> { ["name"] = "JwtSigner", ["summary"] = "Ed25519 token signing enclave" }),
                        new NodeSpec(["Service"], new Dictionary<string, Value> { ["name"] = "LedgerCore", ["summary"] = "Double-entry ledger journal postings" }),
                        new NodeSpec(["Service"], new Dictionary<string, Value> { ["name"] = "PayoutWorker", ["summary"] = "Automated ACH merchant settlement payouts" }),
                    ]);

                    // Temporal relationship supersession
                    var t1 = tx.AssertTemporalEdge(n[0], n[1], "ROUTES_TO", validFromMs: 1_700_000_000_000L);
                    Assert.Equal(0u, t1.SupersededCount);
                    var t2 = tx.AssertTemporalEdge(n[0], n[2], "ROUTES_TO", validFromMs: 1_720_000_000_000L);
                    Assert.Equal(1u, t2.SupersededCount);

                    tx.CreateEdge(n[0], n[1], "CALLS");
                    tx.CreateEdge(n[1], n[0], "CALLS");
                    tx.CreateEdge(n[2], n[3], "CALLS");
                    tx.CreateEdge(n[3], n[2], "CALLS");
                });

                // Temporal AS OF query
                var past = db.Query("MATCH (a:Service {name: 'AuthGateway'})-[:ROUTES_TO]->(b:Service) AS OF 1710000000000 RETURN b.name AS target");
                Assert.Single(past.Rows);
                Assert.Equal("JwtSigner", past.Rows[0]["target"].AsString());

                // Copy-on-Write speculative fork + merge on an encrypted database
                using (var branch = db.Fork())
                {
                    branch.Query("CREATE (:Service {name: 'TaxEngine', summary: 'Jurisdiction VAT calculation'})");
                    string diff = branch.DiffJson(db);
                    Assert.Contains("TaxEngine", diff);
                    var mergeStats = db.MergeFork(branch);
                    Assert.Equal(1UL, mergeStats.NodesAdded);
                }

                // Hierarchical Leiden Global GraphRAG
                var hStats = db.RefreshHierarchy(new HierarchyOptions { Levels = 2, BaseResolution = 1.0 });
                Assert.True(hStats.CommunitiesCreated >= 1);

                var commRows = db.Query("MATCH (c:Community) RETURN id(c) AS cid LIMIT 1");
                ulong cid = (ulong)commRows.Rows[0]["cid"].AsInt();
                db.SetCommunitySummary(cid, "Core payments and authentication microservice cluster.");

                var ctx = db.RetrieveContext(new ContextOptions("payments ledger settlement")
                {
                    FtsLabel = "Service",
                    FtsProperty = "summary",
                    MaxHops = 2,
                });
                Assert.NotEmpty(ctx.Nodes);
                Assert.NotEmpty(ctx.Text);

                // Live SnapshotManifest after Fork() exercises SharedCowFile -> EncryptedFile unwrap
                byte[] liveManifest = db.SnapshotManifest();
                Assert.True(liveManifest.Length >= 48);
            }

            // Verify raw disk header is LENC encrypted (zero plaintext!)
            baseBytes = File.ReadAllBytes(vaultPath);
            Assert.Equal("LENC", Encoding.ASCII.GetString(baseBytes, 0, 4));
            Assert.DoesNotContain("AuthGateway", Encoding.Latin1.GetString(baseBytes));
            baseManifest = Database.SnapshotManifestBytes(baseBytes);

            // Mutate vault, compute zero-knowledge LSD1 delta without exposing keys, and apply to baseBytes
            byte[] delta;
            byte[] expectedTargetBytes;
            using (var db2 = Database.Open(vaultPath, new OpenOptions
            {
                EncryptionKey = "dotnet-post-quantum-ready-secret-key",
            }))
            {
                db2.Query("CREATE (:Service {name: 'FraudScorer', summary: 'Real-time transaction risk scoring'})");
                byte[] liveDelta = db2.SnapshotDiff(baseManifest);
                Assert.True(Database.SnapshotInspectDelta(liveDelta).IsEncrypted);
            }

            expectedTargetBytes = File.ReadAllBytes(vaultPath);
            delta = Database.SnapshotDiffBytes(baseManifest, expectedTargetBytes);

            var deltaInfo = Database.SnapshotInspectDelta(delta);
            Assert.True(deltaInfo.IsEncrypted);
            Assert.True(deltaInfo.ChangedBlocks >= 1);

            byte[] reconstructed = Database.SnapshotApplyBytes(baseBytes, delta);
            Assert.Equal(expectedTargetBytes, reconstructed);

            File.WriteAllBytes(replicaPath, reconstructed);
            using var replicaDb = Database.Open(replicaPath, new OpenOptions
            {
                ReadOnly = true,
                EncryptionKey = "dotnet-post-quantum-ready-secret-key",
            });
            var check = replicaDb.Query("MATCH (s:Service {name: 'FraudScorer'}) RETURN s.summary AS summary");
            Assert.Single(check.Rows);
            Assert.Equal("Real-time transaction risk scoring", check.Rows[0]["summary"].AsString());
        }
        finally
        {
            if (Directory.Exists(tempDir))
            {
                Directory.Delete(tempDir, recursive: true);
            }
        }
    }

    [Fact]
    public void Spans_And_ContentAddressedBlobs_Dedup_Fts_RangedReads_And_Gc_Work()
    {
        using var db = Database.OpenMemory();
        db.CreateNodeFtsIndex("Chunk", "body");

        const string docText =
            "# Architecture\n" +
            "Content-addressed BLAKE3 blobs keep graph nodes compact.\n" +
            "## Streaming\n" +
            "Ranged span reads load only touched chunks.\n";
        const string sec1 = "Content-addressed BLAKE3 blobs keep graph nodes compact.";
        const string sec2 = "Ranged span reads load only touched chunks.";
        byte[] rawBin = [0x00, 0xFF, 0x42, 0x80, 0x13];

        var (span1, span2, binSpan, binNodeId) = db.Write(tx =>
        {
            BlobSpan full = tx.PutTextBlob(docText);
            BlobSpan dup = tx.PutBlob(Encoding.UTF8.GetBytes(docText), isText: true);
            Assert.Equal(full, dup);
            Assert.Equal("# Architecture", tx.ReadSpanText(full, sliceOffset: 0, maxLength: 14));

            BlobSpan s1 = full.Slice((uint)docText.IndexOf(sec1, StringComparison.Ordinal), (uint)sec1.Length);
            BlobSpan s2 = full.Slice((uint)docText.IndexOf(sec2, StringComparison.Ordinal), (uint)sec2.Length);

            ulong docId = tx.CreateNode("Doc", new Dictionary<string, Value> { ["content"] = full });
            ulong c1 = tx.CreateNode("Chunk", new Dictionary<string, Value> { ["idx"] = 1, ["body"] = s1 });
            ulong c2 = tx.CreateNode("Chunk", new Dictionary<string, Value>
            {
                ["idx"] = 2,
                ["body"] = s2,
                ["pieces"] = Value.FromList([s1, s2]),
            });
            tx.CreateEdge(docId, c1, "HAS_CHUNK");
            tx.CreateEdge(docId, c2, "HAS_CHUNK");

            BlobSpan bSpan = tx.PutBlob(rawBin, isText: false);
            ulong bNode = tx.CreateNode("Binary", new Dictionary<string, Value> { ["payload"] = bSpan });
            return (s1, s2, bSpan, bNode);
        });

        var qr = db.Query(
            "MATCH (c:Chunk) WHERE c.body @@ 'BLAKE3' " +
            "RETURN c.idx AS idx, c.body AS sp, byte_size(c.body) AS sz, text(c.body) AS txt");
        Assert.Single(qr.Rows);
        Assert.Equal(span1, qr.Rows[0]["sp"].AsSpan());
        Assert.Equal(sec1.Length, qr.Rows[0]["sz"].AsInt());
        Assert.Equal(sec1, qr.Rows[0]["txt"].AsString());

        var paramQr = db.Query(
            "RETURN $sp AS sp, text(subspan($sp, 0, 6)) AS prefix",
            new Dictionary<string, Value> { ["sp"] = span2 });
        Assert.Equal(span2, paramQr.Rows[0]["sp"].AsSpan());
        Assert.Equal("Ranged", paramQr.Rows[0]["prefix"].AsString());

        Assert.Equal("span reads", db.ReadSpanText(span2, sliceOffset: 7, maxLength: 10));
        Assert.Equal(rawBin, db.ReadSpan(binSpan));
        Assert.Equal(binSpan, db.Read(tx => tx.GetNodeProperty(binNodeId, "payload")!.Value.AsSpan()));

        var badContains = Assert.Throws<LatticeQueryException>(() =>
            db.Query("MATCH (c:Chunk) WHERE c.body CONTAINS 'BLAKE3' RETURN c"));
        Assert.Contains("text(", badContains.Message);

        BlobsGcStats gc = db.BlobsGc();
        Assert.True(gc.ChunksCompacted >= 0);
    }

    [Fact]
    public void FtsIdentifiersStemmingAndTrigrams()
    {
        using var db = Database.Open(":memory:", new OpenOptions { Create = true });
        db.CreateNodeFtsIndex("Symbol", "qname", FtsIndexOptions.Code);
        db.CreateNodeFtsIndex("Symbol", "doc");

        db.Write(tx =>
        {
            tx.CreateNode("Symbol", new Dictionary<string, Value>
            {
                ["qname"] = "api_purchaseorder_2",
                ["doc"] = "Validate and persist purchase orders",
            });
            tx.CreateNode("Symbol", new Dictionary<string, Value>
            {
                ["qname"] = "cord_murder_helper",
                ["doc"] = "Unrelated trigram collision distractor",
            });
        });

        var qr = db.Query("MATCH (s:Symbol) WHERE s.qname @@ 'order' AND s.doc @@ 'purchasing' RETURN s.qname AS q");
        Assert.Single(qr.Rows);
        Assert.Equal("api_purchaseorder_2", qr.Rows[0]["q"].AsString());
    }
}
