#!/usr/bin/env node
/**
 * Dual ESM + CommonJS build pipeline for `@hajewski/latticedb-wasm`.
 *
 * Uses `tsc` when available for full strict type-checking + `.d.ts` emission,
 * and falls back to Node's built-in `module.stripTypeScriptTypes` in offline/air-gapped
 * CI environments without `node_modules`.
 */

import { spawnSync } from 'node:child_process';
import fs from 'node:fs';
import module from 'node:module';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

const __filename = fileURLToPath(import.meta.url);
const __dirname = path.dirname(__filename);
const pkgRoot = path.resolve(__dirname, '..');
const repoRoot = path.resolve(pkgRoot, '..', '..');

// Ensure wasm/lattice.wasm is staged if zig-out/bin/lattice.wasm exists
const stagedWasm = path.join(pkgRoot, 'wasm', 'lattice.wasm');
const builtWasm = path.join(repoRoot, 'zig-out', 'bin', 'lattice.wasm');
if (fs.existsSync(builtWasm)) {
  fs.mkdirSync(path.dirname(stagedWasm), { recursive: true });
  fs.copyFileSync(builtWasm, stagedWasm);
}

const distDir = path.join(pkgRoot, 'dist');
const esmDir = path.join(distDir, 'esm');
const cjsDir = path.join(distDir, 'cjs');
fs.rmSync(distDir, { recursive: true, force: true });
fs.mkdirSync(esmDir, { recursive: true });
fs.mkdirSync(cjsDir, { recursive: true });

function findTsc() {
  if (process.env.LATTICE_NO_TSC === '1') return null;
  const candidates = [
    path.join(pkgRoot, 'node_modules', '.bin', 'tsc'),
    path.join(repoRoot, 'bindings', 'typescript', 'node_modules', '.bin', 'tsc'),
    process.env.TSC_BIN || null,
  ].filter(Boolean);

  for (const candidate of candidates) {
    if (fs.existsSync(candidate)) return candidate;
  }

  // Fallback check via PATH or main worktree sibling if running inside a git worktree
  try {
    const gitCommonDir = spawnSync('git', ['rev-parse', '--git-common-dir'], {
      cwd: repoRoot,
      encoding: 'utf8',
    });
    if (gitCommonDir.status === 0 && gitCommonDir.stdout) {
      const mainRepo = path.resolve(repoRoot, gitCommonDir.stdout.trim(), '..');
      const siblingTsc = path.join(mainRepo, 'bindings', 'typescript', 'node_modules', '.bin', 'tsc');
      if (fs.existsSync(siblingTsc)) return siblingTsc;
    }
  } catch {
    // Ignore
  }

  const which = spawnSync(process.platform === 'win32' ? 'where' : 'which', ['tsc'], {
    encoding: 'utf8',
  });
  if (which.status === 0 && which.stdout.trim()) {
    return which.stdout.trim().split(/\r?\n/)[0];
  }
  return null;
}

function runTsc(tscBin, extraArgs) {
  const res = spawnSync(
    tscBin,
    ['-p', path.join(pkgRoot, 'tsconfig.json'), ...extraArgs],
    { cwd: pkgRoot, stdio: 'inherit' }
  );
  if (res.status !== 0) {
    process.exit(res.status ?? 1);
  }
}

function buildFallbackStripTypes() {
  if (typeof module.stripTypeScriptTypes !== 'function') {
    throw new Error(
      'Neither TypeScript (`tsc`) nor Node 22.7+ `module.stripTypeScriptTypes` is available.'
    );
  }
  const srcDir = path.join(pkgRoot, 'src');
  for (const entry of fs.readdirSync(srcDir)) {
    if (!entry.endsWith('.ts') || entry === 'locator.ts') continue;
    const rawTs = fs.readFileSync(path.join(srcDir, entry), 'utf8');
    const esmJs = module.stripTypeScriptTypes(rawTs, { mode: 'strip' });
    const outName = entry.replace(/\.ts$/, '.js');
    fs.writeFileSync(path.join(esmDir, outName), esmJs, 'utf8');

    // Simple ESM -> CJS transform for stripped zero-dep fallback
    const cjsJs = transformSimpleEsmToCjs(esmJs);
    fs.writeFileSync(path.join(cjsDir, outName), cjsJs, 'utf8');
  }
}

function transformSimpleEsmToCjs(code) {
  const exportedNames = [];
  let out = code
    .replace(
      /^import\s+\{\s*([^}]+)\s*\}\s+from\s+['"]([^'"]+)['"];?\s*$/gm,
      (_m, specifiers, modPath) => {
        const mapped = specifiers
          .split(',')
          .map((s) => s.trim())
          .filter(Boolean)
          .map((s) => s.replace(/\s+as\s+/, ': '))
          .join(', ');
        return `const { ${mapped} } = require(${JSON.stringify(modPath)});`;
      }
    )
    .replace(
      /^export\s+\{\s*([^}]+)\s*\}\s+from\s+['"]([^'"]+)['"];?\s*$/gm,
      (_m, specifiers, modPath) => {
        const pairs = specifiers
          .split(',')
          .map((s) => s.trim())
          .filter(Boolean);
        const lines = [`const __reexp = require(${JSON.stringify(modPath)});`];
        for (const p of pairs) {
          const [local, exported] = p.split(/\s+as\s+/).map((x) => x.trim());
          lines.push(`exports.${exported || local} = __reexp.${local};`);
        }
        return lines.join('\n');
      }
    )
    .replace(/^export\s+(async\s+)?function\s+([A-Za-z0-9_$]+)/gm, (_m, asyncKw, name) => {
      exportedNames.push(name);
      return `${asyncKw || ''}function ${name}`;
    })
    .replace(/^export\s+class\s+([A-Za-z0-9_$]+)/gm, (_m, name) => {
      exportedNames.push(name);
      return `class ${name}`;
    })
    .replace(/^export\s+const\s+([A-Za-z0-9_$]+)/gm, (_m, name) => {
      exportedNames.push(name);
      return `const ${name}`;
    })
    .replace(/^export\s+\{\s*([^}]+)\s*\};?\s*$/gm, (_m, specifiers) => {
      return specifiers
        .split(',')
        .map((s) => s.trim())
        .filter(Boolean)
        .map((s) => {
          const [local, exported] = s.split(/\s+as\s+/).map((x) => x.trim());
          return `exports.${exported || local} = ${local};`;
        })
        .join('\n');
    });

  if (exportedNames.length > 0) {
    out += '\n' + exportedNames.map((n) => `exports.${n} = ${n};`).join('\n') + '\n';
  }
  return `'use strict';\nObject.defineProperty(exports, '__esModule', { value: true });\n` + out;
}

const tscBin = findTsc();
if (tscBin) {
  runTsc(tscBin, ['--outDir', esmDir, '--module', 'ES2022', '--moduleResolution', 'bundler']);
  runTsc(tscBin, ['--outDir', cjsDir, '--module', 'CommonJS', '--moduleResolution', 'node10']);
} else {
  buildFallbackStripTypes();
}

// Emit environment-native WASM URL locators for ESM (`import.meta.url`) and CJS (`__dirname`)
fs.writeFileSync(
  path.join(esmDir, 'locator.js'),
  [
    'export function defaultWasmUrls() {',
    "  return [",
    "    new URL('../../wasm/lattice.wasm', import.meta.url),",
    "    new URL('../../../../zig-out/bin/lattice.wasm', import.meta.url),",
    "  ];",
    '}',
    '',
  ].join('\n'),
  'utf8'
);

fs.writeFileSync(
  path.join(cjsDir, 'locator.js'),
  [
    "'use strict';",
    "Object.defineProperty(exports, '__esModule', { value: true });",
    "const path = require('node:path');",
    "const { pathToFileURL } = require('node:url');",
    'function defaultWasmUrls() {',
    '  return [',
    "    pathToFileURL(path.resolve(__dirname, '../../wasm/lattice.wasm')),",
    "    pathToFileURL(path.resolve(__dirname, '../../../../zig-out/bin/lattice.wasm')),",
    '  ];',
    '}',
    'exports.defaultWasmUrls = defaultWasmUrls;',
    '',
  ].join('\n'),
  'utf8'
);

// Explicit module-format markers for Node ESM & CommonJS subtrees
fs.writeFileSync(path.join(esmDir, 'package.json'), JSON.stringify({ type: 'module' }, null, 2) + '\n');
fs.writeFileSync(path.join(cjsDir, 'package.json'), JSON.stringify({ type: 'commonjs' }, null, 2) + '\n');

console.log(`[build] Built @hajewski/latticedb-wasm (ESM + CJS${tscBin ? ' + .d.ts via tsc' : ' via stripTypeScriptTypes'})`);
