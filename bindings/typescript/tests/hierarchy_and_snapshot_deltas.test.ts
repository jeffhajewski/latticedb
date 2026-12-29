import * as fs from 'fs';
import * as os from 'os';
import * as path from 'path';
import {
  Database,
  LatticeErrorCode,
  deserialize,
  isLibraryAvailable,
  snapshotApplyBytes,
  snapshotDiffBytes,
  snapshotInspectDelta,
  snapshotManifestBytes,
} from '../src';

const describeIfNative = isLibraryAvailable() ? describe : describe.skip;

async function seedTwoClusterGraph(db: Database): Promise<void> {
  await db.createNodeFtsIndex('Service', 'name');
  await db.createNodeFtsIndex('Service', 'description');

  const authSpecs: Array<[string, string]> = [
    ['AuthService', 'Handles OAuth2 login flows and JWT token issuance'],
    ['TokenValidator', 'Verifies cryptographic signatures and expiry claims'],
    ['JwtSigner', 'Rotates asymmetric Ed25519 signing keys'],
    ['OAuthGateway', 'Federates OIDC identity providers and callback endpoints'],
    ['MfaChallenge', 'Issues TOTP and WebAuthn second-factor challenges'],
  ];
  const storageSpecs: Array<[string, string]> = [
    ['PageManager', 'Allocates 4 KB pages and maintains free-space bitmaps'],
    ['BufferPool', 'Caches hot B+Tree and HNSW pages in pinned memory frames'],
    ['WalWriter', 'Appends CRC32C-protected redo log frames on commit'],
    ['Checkpointer', 'Flushes dirty WAL frames back into the primary database file'],
    ['SnapshotDelta', 'Computes incremental LSM1 manifests and LSD1 page deltas'],
  ];

  await db.write(async (txn) => {
    const authIds: bigint[] = [];
    for (const [name, description] of authSpecs) {
      const node = await txn.createNode({
        labels: ['Service'],
        properties: { name, description },
      });
      authIds.push(node.id);
    }

    const storageIds: bigint[] = [];
    for (const [name, description] of storageSpecs) {
      const node = await txn.createNode({
        labels: ['Service'],
        properties: { name, description },
      });
      storageIds.push(node.id);
    }

    for (const cluster of [authIds, storageIds]) {
      for (let i = 0; i < cluster.length; i++) {
        for (let j = i + 1; j < cluster.length; j++) {
          await txn.createEdge(cluster[i]!, cluster[j]!, 'CALLS');
          await txn.createEdge(cluster[j]!, cluster[i]!, 'CALLS');
        }
      }
    }

    await txn.createEdge(authIds[0]!, storageIds[0]!, 'CALLS');
  });
}

describeIfNative('Hierarchical Leiden Communities & Incremental Snapshot Deltas', () => {
  let tmpDir: string;

  beforeEach(() => {
    tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 'lattice_hier_snap_'));
  });

  afterEach(() => {
    fs.rmSync(tmpDir, { recursive: true, force: true });
  });

  test('refreshHierarchy, setCommunitySummary, and retrieveContext Global GraphRAG theme blending', async () => {
    const db = new Database(':memory:', { create: true });
    await db.open();

    try {
      const emptyStats = await db.refreshHierarchy();
      expect(emptyStats.levelsBuilt).toBe(0);
      expect(emptyStats.communitiesCreated).toBe(0);
      expect(emptyStats.modularity).toBe(0);

      await seedTwoClusterGraph(db);

      const stats1 = await db.refreshHierarchy({
        levels: 2,
        baseResolution: 1.0,
        resolutionScale: 0.35,
        label: 'Service',
        relationshipType: 'CALLS',
        summaryMaxEntities: 5,
        incremental: true,
      });
      expect(stats1.levelsBuilt).toBe(2);
      expect(stats1.communitiesCreated).toBeGreaterThanOrEqual(2);
      expect(stats1.communitiesUpdated).toBe(0);
      expect(stats1.communitiesUnchanged).toBe(0);
      expect(stats1.communitiesRemoved).toBe(0);
      expect(stats1.modularity).toBeGreaterThan(0);

      const commIds = await db.getNodesByLabel('Community');
      expect(commIds).toHaveLength(stats1.communitiesCreated);

      const authTheme =
        'Zero-Trust Identity & Authentication subsystem coordinating OAuth2, JWT signing, and MFA.';
      const storageTheme =
        'Transactional Storage & Snapshot Delta engine managing 4 KB pages, WAL, and LSD1 patches.';

      await db.setCommunitySummary(commIds[0]!, authTheme);
      if (commIds.length > 1) {
        await db.write(async (txn) => {
          await txn.setCommunitySummary(commIds[1]!, storageTheme);
        });
      }

      await db.read(async (txn) => {
        const commNode = await txn.getNode(commIds[0]!);
        expect(commNode).not.toBeNull();
        expect(commNode!.properties.summary).toBe(authTheme);
        expect(commNode!.properties.dirty).toBe(false);
        expect(typeof commNode!.properties.summarized_at).toBe('bigint');

        await expect(txn.setCommunitySummary(commIds[0]!, 'read-only')).rejects.toThrow(
          /read-only/i
        );
      });

      await expect(db.setCommunitySummary(999_999_999n, 'missing')).rejects.toMatchObject({
        code: LatticeErrorCode.NotFound,
      });

      // Incremental refresh with zero mutations preserves custom summaries
      const stats2 = await db.refreshHierarchy({
        levels: 2,
        baseResolution: 1.0,
        resolutionScale: 0.35,
        label: 'Service',
        relationshipType: 'CALLS',
        incremental: true,
      });
      expect(stats2.communitiesCreated).toBe(0);
      expect(stats2.communitiesUpdated).toBe(0);
      expect(stats2.communitiesUnchanged).toBe(commIds.length);
      expect(stats2.communitiesRemoved).toBe(0);

      const ctx = await db.retrieveContext({
        query: 'AuthService OAuth2 login JWT',
        maxHops: 2,
        maxNodes: 12,
        maxTokens: 1500,
      });
      expect(ctx.text).toContain('=== Global Community Themes ===');
      expect(ctx.text.includes(authTheme) || ctx.text.includes(storageTheme)).toBe(true);

      // Forced full refresh updates all communities
      const forcedStats = await db.refreshHierarchy({
        levels: 2,
        baseResolution: 1.0,
        resolutionScale: 0.35,
        label: 'Service',
        relationshipType: 'CALLS',
        incremental: false,
      });
      expect(forcedStats.communitiesUpdated).toBe(commIds.length);
      expect(forcedStats.communitiesUnchanged).toBe(0);

      // Shrinking levels from 2 -> 1 removes level-1 communities
      const shrunkStats = await db.refreshHierarchy({
        levels: 1,
        baseResolution: 1.0,
        label: 'Service',
        relationshipType: 'CALLS',
      });
      expect(shrunkStats.levelsBuilt).toBe(1);
      expect(shrunkStats.communitiesRemoved).toBeGreaterThanOrEqual(1);

      await expect(db.refreshHierarchy({ levels: 0 })).rejects.toMatchObject({
        code: LatticeErrorCode.InvalidArg,
      });
      await expect(db.refreshHierarchy({ levels: 5 })).rejects.toMatchObject({
        code: LatticeErrorCode.InvalidArg,
      });
      await expect(db.refreshHierarchy({ baseResolution: 0 })).rejects.toMatchObject({
        code: LatticeErrorCode.InvalidArg,
      });
    } finally {
      await db.close();
    }
  });

  test('plaintext snapshot manifest, bootstrap & incremental diff, inspect, and apply', async () => {
    const db = new Database(':memory:', { create: true });
    await db.open();

    try {
      await db.write(async (txn) => {
        for (let i = 0; i < 120; i++) {
          await txn.createNode({
            labels: ['Doc'],
            properties: {
              idx: i,
              body: `Document #${i} payload ` + 'alpha-beta-gamma-'.repeat(8),
            },
          });
        }
      });

      const v1Bytes = db.serialize();
      const manifestV1 = await db.snapshotManifest();
      expect(Buffer.from(manifestV1.subarray(0, 4)).toString('ascii')).toBe('LSM1');

      const manifestFromBytes = Database.snapshotManifestBytes(v1Bytes);
      expect(Buffer.from(manifestFromBytes).equals(Buffer.from(manifestV1))).toBe(true);
      expect(Buffer.from(snapshotManifestBytes(v1Bytes)).equals(Buffer.from(manifestV1))).toBe(
        true
      );

      // Bootstrap delta reconstructs v1 without baseBytes
      const bootDelta = await db.snapshotDiff();
      expect(Buffer.from(bootDelta.subarray(0, 4)).toString('ascii')).toBe('LSD1');

      const bootInfo = Database.snapshotInspectDelta(bootDelta);
      expect(bootInfo.isBootstrap).toBe(true);
      expect(bootInfo.isEncrypted).toBe(false);
      expect(bootInfo.headerSize).toBe(0);
      expect(bootInfo.blockSize).toBe(4096);
      expect(bootInfo.baseBlocks).toBe(0);
      expect(bootInfo.targetBlocks).toBeGreaterThan(1);
      expect(bootInfo.changedBlocks).toBe(bootInfo.targetBlocks);
      expect(bootInfo.unchangedBlocks).toBe(0);
      expect(bootInfo.dbId).toMatch(/^[0-9a-f]{32}$/);
      expect(bootInfo.deltaBytes).toBe(bootDelta.byteLength);
      expect(bootInfo.targetFileBytes).toBe(v1Bytes.byteLength);

      const bootApplied = Database.snapshotApplyBytes(bootDelta);
      expect(Buffer.from(bootApplied).equals(Buffer.from(v1Bytes))).toBe(true);

      // Mutate a single node and verify incremental delta
      await db.write(async (txn) => {
        await txn.createNode({
          labels: ['Doc'],
          properties: { idx: 120, body: 'Incremental tail write' },
        });
      });

      const v2Bytes = db.serialize();
      const incDelta = await db.snapshotDiff(manifestV1);
      const incInfo = snapshotInspectDelta(incDelta);
      expect(incInfo.isBootstrap).toBe(false);
      expect(incInfo.isEncrypted).toBe(false);
      expect(incInfo.dbId).toBe(bootInfo.dbId);
      expect(incInfo.baseBlocks).toBe(bootInfo.targetBlocks);
      expect(incInfo.changedBlocks).toBeGreaterThan(0);
      expect(incInfo.unchangedBlocks).toBeGreaterThan(0);
      expect(incInfo.changedBlocks).toBeLessThan(incInfo.targetBlocks);
      expect(incInfo.savingsRatio).toBeGreaterThan(0);
      expect(incInfo.targetFileBytes).toBe(v2Bytes.byteLength);

      const patchedV2 = Database.snapshotApplyBytes(incDelta, v1Bytes);
      expect(Buffer.from(patchedV2).equals(Buffer.from(v2Bytes))).toBe(true);

      const incFromBytes = snapshotDiffBytes(v2Bytes, manifestFromBytes);
      const patchedFromBytes = snapshotApplyBytes(incFromBytes, v1Bytes);
      expect(Buffer.from(patchedFromBytes).equals(Buffer.from(v2Bytes))).toBe(true);

      const replica = deserialize(patchedV2);
      try {
        const res = await replica.query('MATCH (d:Doc) RETURN count(d) AS total');
        expect(res.rows[0]?.total).toBe(121n);
      } finally {
        await replica.close();
      }
    } finally {
      await db.close();
    }
  });

  test('encrypted LENC zero-knowledge snapshot manifest, diff, inspect, and apply', async () => {
    const vaultPath = path.join(tmpDir, 'encrypted_vault.ltdb');
    const replicaPath = path.join(tmpDir, 'encrypted_replica.ltdb');
    const key = 'ts-snapshot-delta-xchacha20-secret-key';
    const secretV1 = 'TS_ZERO_KNOWLEDGE_V1_CLASSIFIED_4410';
    const secretV2 = 'TS_ZERO_KNOWLEDGE_V2_INCREMENTAL_8821';

    const db = new Database(vaultPath, { create: true, encryptionKey: key });
    await db.open();

    let rawV1: Uint8Array;
    let rawV2: Uint8Array;
    let encManifestV1: Uint8Array;
    let encBootDelta: Uint8Array;
    let encIncDelta: Uint8Array;

    try {
      await db.write(async (txn) => {
        for (let i = 0; i < 100; i++) {
          await txn.createNode({
            labels: ['VaultRecord'],
            properties: {
              idx: i,
              secret: `${secretV1}_${i}_` + 'cipher-pad-'.repeat(10),
            },
          });
        }
      });

      encManifestV1 = await db.snapshotManifest();
      encBootDelta = await db.snapshotDiff();
      rawV1 = new Uint8Array(fs.readFileSync(vaultPath));

      expect(Buffer.from(rawV1.subarray(0, 4)).toString('ascii')).toBe('LENC');
      expect(Buffer.from(encBootDelta).includes(Buffer.from(secretV1))).toBe(false);

      const bootInfo = Database.snapshotInspectDelta(encBootDelta);
      expect(bootInfo.isEncrypted).toBe(true);
      expect(bootInfo.isBootstrap).toBe(true);
      expect(bootInfo.headerSize).toBe(64);
      expect(bootInfo.blockSize).toBe(4136);
      expect(bootInfo.dbId).toMatch(/^[0-9a-f]{32}$/);

      const reconstructedV1 = Database.snapshotApplyBytes(encBootDelta);
      expect(Buffer.from(reconstructedV1).equals(Buffer.from(rawV1))).toBe(true);
      expect(
        Buffer.from(Database.snapshotManifestBytes(rawV1)).equals(Buffer.from(encManifestV1))
      ).toBe(true);

      await db.write(async (txn) => {
        await txn.createNode({
          labels: ['VaultRecord'],
          properties: { idx: 100, secret: secretV2 },
        });
      });

      encIncDelta = await db.snapshotDiff(encManifestV1);
      rawV2 = new Uint8Array(fs.readFileSync(vaultPath));
    } finally {
      await db.close();
    }

    expect(Buffer.from(encIncDelta).includes(Buffer.from(secretV2))).toBe(false);

    const incInfo = Database.snapshotInspectDelta(encIncDelta);
    expect(incInfo.isEncrypted).toBe(true);
    expect(incInfo.isBootstrap).toBe(false);
    expect(incInfo.headerSize).toBe(64);
    expect(incInfo.blockSize).toBe(4136);
    expect(incInfo.changedBlocks).toBeGreaterThan(0);
    expect(incInfo.unchangedBlocks).toBeGreaterThan(0);
    expect(incInfo.changedBlocks).toBeLessThan(incInfo.targetBlocks);
    expect(incInfo.savingsRatio).toBeGreaterThan(0);

    const patchedEncV2 = Database.snapshotApplyBytes(encIncDelta, rawV1);
    expect(Buffer.from(patchedEncV2).equals(Buffer.from(rawV2))).toBe(true);

    const byteDiff = Database.snapshotDiffBytes(rawV2, encManifestV1);
    expect(
      Buffer.from(Database.snapshotApplyBytes(byteDiff, rawV1)).equals(Buffer.from(rawV2))
    ).toBe(true);

    fs.writeFileSync(replicaPath, patchedEncV2);
    const replicaDb = new Database(replicaPath, { encryptionKey: key });
    await replicaDb.open();
    try {
      const res = await replicaDb.query(
        'MATCH (r:VaultRecord) WHERE r.idx = 100 RETURN r.secret AS secret'
      );
      expect(res.rows).toHaveLength(1);
      expect(res.rows[0]?.secret).toBe(secretV2);
    } finally {
      await replicaDb.close();
    }
  });
});
