import * as fs from 'fs';
import * as os from 'os';
import * as path from 'path';
import { execFileSync } from 'child_process';
import { Database, isLibraryAvailable, runCli } from '../src';

const describeIfLib = isLibraryAvailable() ? describe : describe.skip;

describeIfLib('Embedded CLI entrypoint (npx @hajewski/latticedb)', () => {
  let tmpDir: string;

  beforeEach(() => {
    tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 'lattice-ts-cli-'));
  });

  afterEach(() => {
    fs.rmSync(tmpDir, { recursive: true, force: true });
  });

  it('executes create, exec, and check via runCli', async () => {
    const dbPath = path.join(tmpDir, 'cli.ltdb');

    expect(runCli(['create', dbPath])).toBe(0);
    expect(
      runCli([
        'exec',
        dbPath,
        "--query=CREATE (m:Memory {name: 'TypeScriptCLI'})",
        '--format=json',
      ])
    ).toBe(0);
    expect(runCli(['check', dbPath, '--format=json'])).toBe(0);
    expect(runCli(['version', '--nonexistent-flag'])).toBe(1);

    const db = new Database(dbPath, { readOnly: true });
    await db.open();
    try {
      const res = await db.query('MATCH (m:Memory) RETURN m.name AS name');
      expect(res.rows).toHaveLength(1);
      expect(res.rows[0]?.name).toBe('TypeScriptCLI');
    } finally {
      await db.close();
    }
  });

  it('runs compiled dist/cli.js binary entrypoint when built', () => {
    const cliJs = path.resolve(__dirname, '..', 'dist', 'cli.js');
    if (!fs.existsSync(cliJs)) {
      return;
    }
    const dbPath = path.join(tmpDir, 'bin_cli.ltdb');
    expect(runCli(['create', dbPath])).toBe(0);

    const stdout = execFileSync(process.execPath, [cliJs, 'info', dbPath, '--format=json'], {
      encoding: 'utf8',
    });
    const parsed = JSON.parse(stdout) as { nodes: number; edges: number };
    expect(parsed.nodes).toBe(0);
    expect(parsed.edges).toBe(0);
  });
});
