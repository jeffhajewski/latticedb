#!/usr/bin/env node
/**
 * Stage the compiled `lattice.wasm` artifact into `bindings/wasm/wasm/lattice.wasm`.
 */

import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

const __filename = fileURLToPath(import.meta.url);
const __dirname = path.dirname(__filename);
const pkgRoot = path.resolve(__dirname, '..');
const repoRoot = path.resolve(pkgRoot, '..', '..');

const candidates = [
  process.env.LATTICE_WASM_PATH ? path.resolve(process.env.LATTICE_WASM_PATH) : null,
  path.join(repoRoot, 'zig-out', 'bin', 'lattice.wasm'),
  path.join(repoRoot, 'website', 'assets', 'lattice.wasm'),
].filter(Boolean);

const sourcePath = candidates.find((candidate) => fs.existsSync(candidate));
const destDir = path.join(pkgRoot, 'wasm');
const destPath = path.join(destDir, 'lattice.wasm');

if (!sourcePath) {
  if (fs.existsSync(destPath)) {
    console.log(`[stage-wasm] Using existing staged binary at ${destPath}`);
    process.exit(0);
  }
  console.error(
    '[stage-wasm] Could not locate lattice.wasm. Run `zig build wasm` from the repository root first.'
  );
  process.exit(1);
}

fs.mkdirSync(destDir, { recursive: true });
fs.copyFileSync(sourcePath, destPath);
const sizeKb = (fs.statSync(destPath).size / 1024).toFixed(1);
console.log(`[stage-wasm] Staged ${sourcePath} -> ${destPath} (${sizeKb} KB)`);
