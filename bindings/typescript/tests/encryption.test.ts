/**
 * Tests for encrypted-at-rest database vaults (EncryptedVfs / XChaCha20-Poly1305).
 */

import * as fs from 'fs';
import * as os from 'os';
import * as path from 'path';
import { Database } from '../src/database';
import { getFFI, isLibraryAvailable, LatticeError, LatticeErrorCode } from '../src/ffi';

const describeIfNative = isLibraryAvailable() ? describe : describe.skip;

function hasOpenEncrypted(): boolean {
  const bindings = (
    getFFI() as unknown as { bindings: { lattice_open_encrypted?: unknown } }
  ).bindings;
  return Boolean(bindings.lattice_open_encrypted);
}

async function codeOf(promise: Promise<unknown>): Promise<number | undefined> {
  try {
    await promise;
  } catch (err) {
    expect(err).toBeInstanceOf(LatticeError);
    return (err as LatticeError).code;
  }
  return undefined;
}

describeIfNative('encrypted-at-rest vaults', () => {
  let dir: string;

  beforeEach(() => {
    dir = fs.mkdtempSync(path.join(os.tmpdir(), 'lattice_enc_'));
  });

  afterEach(() => {
    delete process.env.LATTICE_ENCRYPTION_KEY;
    fs.rmSync(dir, { recursive: true, force: true });
  });

  test('encrypts database and backup on disk with zero plaintext leakage', async () => {
    if (!hasOpenEncrypted()) return;
    const dbPath = path.join(dir, 'vault.ltdb');
    const backupPath = path.join(dir, 'vault_backup.ltdb');
    const key = 'ts-xchacha20-poly1305-secret-key';
    const secretPayload = 'TS_TOP_SECRET_PAYLOAD_7319';

    const db = new Database(dbPath, {
      create: true,
      encryptionKey: key,
    });
    await db.open();
    await db.write(async (txn) => {
      await txn.createNode({
        labels: ['SecretNote'],
        properties: { body: secretPayload },
      });
    });
    await db.backup(backupPath);
    await db.close();

    const raw = fs.readFileSync(dbPath);
    expect(raw.subarray(0, 4).toString('ascii')).toBe('LENC');
    expect(raw.includes(Buffer.from('LTDB'))).toBe(false);
    expect(raw.includes(Buffer.from(secretPayload))).toBe(false);

    const rawBackup = fs.readFileSync(backupPath);
    expect(rawBackup.subarray(0, 4).toString('ascii')).toBe('LENC');
    expect(rawBackup.subarray(8, 24).equals(raw.subarray(8, 24))).toBe(false);
    expect(rawBackup.includes(Buffer.from('LTDB'))).toBe(false);
    expect(rawBackup.includes(Buffer.from(secretPayload))).toBe(false);

    for (const target of [dbPath, backupPath]) {
      const reopened = new Database(target, { encryptionKey: key });
      await reopened.open();
      try {
        const res = await reopened.query('MATCH (n:SecretNote) RETURN n.body AS body');
        expect(res.rows).toHaveLength(1);
        expect(res.rows[0]!.body).toBe(secretPayload);
      } finally {
        await reopened.close();
      }
    }
  });

  test('rejects missing key or wrong key with Corruption error', async () => {
    if (!hasOpenEncrypted()) return;
    const dbPath = path.join(dir, 'locked.ltdb');

    const db = new Database(dbPath, {
      create: true,
      encryptionKey: 'correct-ts-vault-key',
    });
    await db.open();
    await db.write(async (txn) => {
      await txn.createNode({ labels: ['Item'], properties: { secret: 'classified' } });
    });
    await db.close();

    expect(await codeOf(new Database(dbPath).open())).toBe(LatticeErrorCode.Corruption);
    expect(
      await codeOf(new Database(dbPath, { encryptionKey: 'wrong-ts-vault-key' }).open())
    ).toBe(LatticeErrorCode.Corruption);
  });

  test('supports LATTICE_ENCRYPTION_KEY environment variable transparently', async () => {
    if (!hasOpenEncrypted()) return;
    const dbPath = path.join(dir, 'env_vault.ltdb');
    process.env.LATTICE_ENCRYPTION_KEY = 'env-ts-vault-key';

    const db = new Database(dbPath, { create: true });
    await db.open();
    await db.write(async (txn) => {
      await txn.createNode({ labels: ['EnvNode'], properties: { token: 'TS_ENV_SECRET_6104' } });
    });
    await db.close();

    const raw = fs.readFileSync(dbPath);
    expect(raw.subarray(0, 4).toString('ascii')).toBe('LENC');
    expect(raw.includes(Buffer.from('TS_ENV_SECRET_6104'))).toBe(false);

    delete process.env.LATTICE_ENCRYPTION_KEY;
    expect(await codeOf(new Database(dbPath).open())).toBe(LatticeErrorCode.Corruption);

    const reopened = new Database(dbPath, { encryptionKey: 'env-ts-vault-key' });
    await reopened.open();
    try {
      const res = await reopened.query('MATCH (n:EnvNode) RETURN n.token AS token');
      expect(res.rows[0]!.token).toBe('TS_ENV_SECRET_6104');
    } finally {
      await reopened.close();
    }
  });

  test('falls back gracefully when older native library lacks lattice_open_encrypted', async () => {
    const bindings = (
      getFFI() as unknown as { bindings: { lattice_open_encrypted?: unknown } }
    ).bindings;
    const saved = bindings.lattice_open_encrypted;
    bindings.lattice_open_encrypted = undefined;
    try {
      expect(
        await codeOf(
          new Database(path.join(dir, 'unsupported.ltdb'), {
            create: true,
            encryptionKey: 'secret',
          }).open()
        )
      ).toBe(LatticeErrorCode.Unsupported);

      const plain = new Database(path.join(dir, 'plain.ltdb'), { create: true });
      await plain.open();
      await plain.close();
    } finally {
      bindings.lattice_open_encrypted = saved;
    }
  });
});
