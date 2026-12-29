#!/usr/bin/env node
/**
 * Compile LatticeDB's Markdown book (`book/src/**`) and agent skill references
 * (`skills/latticedb/references/**`) into a compact graph bundle
 * (`website/assets/docs-graph.json`, ~55 KB Brotli) that hydrates into an
 * in-browser LatticeDB WASM instance (`docs.ltdb`, persisted to OPFS/IndexedDB)
 * with BM25 full-text search, 64-d HNSW vectors, and cross-page graph links.
 *
 * Also verifies the bundle end-to-end against `website/assets/lattice.wasm`
 * at build time so broken markdown or invalid queries fail in CI immediately.
 */

import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { LatticeWasmEngine } from '../website/assets/lattice-wasm.js';

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const REPO_ROOT = path.resolve(__dirname, '..');
const BOOK_SRC = path.join(REPO_ROOT, 'book', 'src');
const SKILL_REFS = path.join(REPO_ROOT, 'skills', 'latticedb', 'references');
const WASM_BIN = path.join(REPO_ROOT, 'website', 'assets', 'lattice.wasm');
const DEFAULT_OUT = path.join(REPO_ROOT, 'website', 'assets', 'docs-graph.json');

function parseArgs() {
  const args = process.argv.slice(2);
  let outPath = DEFAULT_OUT;
  for (let i = 0; i < args.length; i++) {
    if (args[i] === '--out' && args[i + 1]) outPath = path.resolve(args[++i]);
  }
  return { outPath };
}

function slugifyHeading(heading) {
  return heading
    .toLowerCase()
    .replace(/`([^`]*)`/g, '$1')
    .replace(/[^\w\s-]/g, '')
    .trim()
    .replace(/\s+/g, '-');
}

function stripMarkdown(md) {
  return md
    .replace(/```[\s\S]*?```/g, (block) => ' ' + block.replace(/```[a-zA-Z0-9_+-]*/g, ' ') + ' ')
    .replace(/!\[[^\]]*\]\([^)]*\)/g, ' ')
    .replace(/\[([^\]]+)\]\([^)]*\)/g, '$1')
    .replace(/[`*_>#|]/g, ' ')
    .replace(/\s+/g, ' ')
    .trim();
}

function prosePreview(md, maxLen = 160) {
  const lines = md.split('\n');
  const buf = [];
  let inFence = false;
  for (const raw of lines) {
    const s = raw.trim();
    if (s.startsWith('```') || s.startsWith('~~~')) {
      inFence = !inFence;
      continue;
    }
    if (inFence || !s) {
      if (buf.length > 0 && !inFence && !s) break;
      continue;
    }
    if (/^(#{1,6}\s|\||<!--)/.test(s)) continue;
    buf.push(s.replace(/^[-*+]\s+/, ''));
    if (buf.join(' ').length >= maxLen) break;
  }
  const clean = buf
    .join(' ')
    .replace(/\[([^\]]+)\]\([^)]*\)/g, '$1')
    .replace(/[`*_]/g, '')
    .replace(/\s+/g, ' ')
    .trim();
  if (clean.length <= maxLen) return clean;
  return clean.slice(0, maxLen - 1).trimEnd() + '…';
}

function parseSummary(bookSrc) {
  const summaryPath = path.join(bookSrc, 'SUMMARY.md');
  const text = fs.readFileSync(summaryPath, 'utf8');
  const pages = [];
  let category = 'Overview';

  for (const line of text.split('\n')) {
    const sec = line.match(/^#\s+(.+?)\s*$/);
    if (sec) {
      if (sec[1].trim().toLowerCase() !== 'summary') {
        category = sec[1].trim();
      }
      continue;
    }
    const entry = line.match(/^\s*(?:-\s+)?\[([^\]]+)\]\(([^)]+)\)/);
    if (entry) {
      const title = entry[1].trim();
      const rel = entry[2].trim().replace(/^\.\//, '');
      const full = path.join(bookSrc, rel);
      if (fs.existsSync(full)) {
        pages.push({ title, relPath: rel, fullPath: full, category });
      }
    }
  }
  return pages;
}

function pageUrlPath(relMd) {
  if (relMd === 'index.md') return '/';
  if (relMd.endsWith('/index.md')) return '/' + relMd.slice(0, -'index.md'.length);
  return '/' + relMd.replace(/\.md$/, '');
}

function extractInternalLinks(markdown, relMd) {
  const links = new Set();
  const dir = path.posix.dirname(relMd);
  const re = /\[[^\]]+\]\(([^)\s]+)\)/g;
  let m;
  while ((m = re.exec(markdown)) !== null) {
    const raw = m[1];
    if (/^(?:https?:|mailto:|#)/i.test(raw)) continue;
    const [targetPath] = raw.split('#');
    if (!targetPath || !targetPath.endsWith('.md')) continue;
    const joined = path.posix.normalize(dir === '.' ? targetPath : `${dir}/${targetPath}`);
    links.add(joined.replace(/^\.\//, ''));
  }
  return [...links];
}

function splitSections(markdown, pageTitle, pageUrl) {
  const lines = markdown.split('\n');
  const sections = [];
  let curHeading = pageTitle;
  let curAnchor = '';
  let curLines = [];
  let inFence = false;

  const flush = () => {
    const rawChunk = curLines.join('\n').trim();
    if (!rawChunk) return;
    const searchable = stripMarkdown(`${pageTitle} ${curHeading} ${rawChunk}`).slice(0, 520);
    if (searchable.length < 16) return;
    const snippet = prosePreview(rawChunk, 155) || searchable.slice(0, 150);
    const url = curAnchor ? `${pageUrl}#${curAnchor}` : pageUrl;
    sections.push({
      title: curHeading,
      url,
      snippet,
      text: searchable,
    });
  };

  for (const line of lines) {
    const trimmed = line.trim();
    if (trimmed.startsWith('```') || trimmed.startsWith('~~~')) {
      inFence = !inFence;
      curLines.push(line);
      continue;
    }
    if (!inFence) {
      const h = line.match(/^(#{1,2})\s+(.+?)\s*$/);
      if (h) {
        flush();
        curHeading = h[2].replace(/`/g, '').trim();
        curAnchor = h[1].length === 1 ? '' : slugifyHeading(h[2]);
        curLines = [];
        continue;
      }
    }
    curLines.push(line);
  }
  flush();
  return sections;
}

export function hydrateDocsGraph(db, bundle) {
  const lit = (v) =>
    typeof v === 'number'
      ? String(v)
      : `'${String(v ?? '').replace(/\\/g, '\\\\').replace(/'/g, "\\'")}'`;

  const pageIds = [];
  const PAGE_BATCH = 10;
  for (let i = 0; i < bundle.pages.length; i += PAGE_BATCH) {
    const slice = bundle.pages.slice(i, i + PAGE_BATCH);
    const creates = slice.map(
      (p, j) =>
        `(p${j}:DocPage {path: ${lit(p.path)}, url: ${lit(p.url)}, title: ${lit(p.title)}, category: ${lit(p.category)}, summary: ${lit(p.summary)}, group: ${lit(p.category)}})`
    );
    const ret = slice.map((_, j) => `id(p${j})`).join(', ');
    const r = db.query(`CREATE ${creates.join(', ')} RETURN ${ret}`);
    if (!r.ok) throw new Error(`DocPage seed failed: ${r.message}`);
    r.rows[0].forEach((id) => pageIds.push(Number(id)));
  }

  const secIds = [];
  const SEC_BATCH = 10;
  for (let i = 0; i < bundle.sections.length; i += SEC_BATCH) {
    const slice = bundle.sections.slice(i, i + SEC_BATCH);
    const creates = slice.map((s, j) => {
      const page = bundle.pages[s.pageIdx];
      return `(s${j}:Section {title: ${lit(s.title)}, page_title: ${lit(page.title)}, category: ${lit(page.category)}, url: ${lit(s.url)}, snippet: ${lit(s.snippet)}, text: ${lit(s.text)}, group: ${lit(page.category)}})`;
    });
    const ret = slice.map((_, j) => `id(s${j})`).join(', ');
    const r = db.query(`CREATE ${creates.join(', ')} RETURN ${ret}`);
    if (!r.ok) throw new Error(`Section seed failed: ${r.message}`);
    r.rows[0].forEach((id) => secIds.push(Number(id)));
  }

  // Wire (:DocPage)-[:HAS_SECTION]->(:Section)
  for (let i = 0; i < bundle.sections.length; i += 3) {
    const slice = bundle.sections.slice(i, i + 3);
    const mv = [];
    const wc = [];
    const ce = [];
    slice.forEach((s, j) => {
      const pid = pageIds[s.pageIdx];
      const sid = secIds[i + j];
      mv.push(`(p${j})`, `(s${j})`);
      wc.push(`id(p${j}) = ${pid}`, `id(s${j}) = ${sid}`);
      ce.push(`(p${j})-[:HAS_SECTION {ordinal: ${s.ordinal}}]->(s${j})`);
    });
    const r = db.query(`MATCH ${mv.join(', ')} WHERE ${wc.join(' AND ')} CREATE ${ce.join(', ')}`);
    if (!r.ok) throw new Error(`HAS_SECTION seed failed: ${r.message}`);
  }

  // Wire (:DocPage)-[:LINKS_TO]->(:DocPage)
  for (let i = 0; i < bundle.links.length; i += 3) {
    const slice = bundle.links.slice(i, i + 3);
    const mv = [];
    const wc = [];
    const ce = [];
    slice.forEach(([aIdx, bIdx], j) => {
      mv.push(`(a${j})`, `(b${j})`);
      wc.push(`id(a${j}) = ${pageIds[aIdx]}`, `id(b${j}) = ${pageIds[bIdx]}`);
      ce.push(`(a${j})-[:LINKS_TO]->(b${j})`);
    });
    const r = db.query(`MATCH ${mv.join(', ')} WHERE ${wc.join(' AND ')} CREATE ${ce.join(', ')}`);
    if (!r.ok) throw new Error(`LINKS_TO seed failed: ${r.message}`);
  }

  db.createNodePropertyIndex('DocPage', 'path');
  db.createNodeFtsIndex('Section', 'text');
  db.createNodeFtsIndex('DocPage', 'summary');
  db.createNodeVectorIndex('Section', 'vec', 64);
  const vr = db.query('MATCH (s:Section) SET s.vec = hashEmbed(s.text, 64)');
  if (!vr.ok) throw new Error(`Vector hashEmbed failed: ${vr.message}`);
}

async function main() {
  const { outPath } = parseArgs();
  const rawPages = parseSummary(BOOK_SRC);

  if (fs.existsSync(SKILL_REFS)) {
    for (const fname of fs.readdirSync(SKILL_REFS).sort()) {
      if (!fname.endsWith('.md')) continue;
      const slug = fname.replace(/\.md$/, '');
      rawPages.push({
        title: `Agent Bundle: ${slug.toUpperCase()}`,
        relPath: `agent-skill/${fname}`,
        fullPath: path.join(SKILL_REFS, fname),
        category: 'Agent & LLM Bundles',
        overrideUrl: `/llms-${slug}.txt`,
      });
    }
  }

  const pageIdxByRel = new Map();
  const pages = [];
  const sections = [];
  const rawLinks = [];

  rawPages.forEach((p, pageIdx) => {
    const md = fs.readFileSync(p.fullPath, 'utf8');
    const url = p.overrideUrl || pageUrlPath(p.relPath);
    const summary = prosePreview(md, 165) || p.title;
    pageIdxByRel.set(p.relPath, pageIdx);
    pages.push({
      path: p.relPath,
      url,
      title: p.title,
      category: p.category,
      summary,
    });

    for (const dstRel of extractInternalLinks(md, p.relPath)) {
      rawLinks.push([p.relPath, dstRel]);
    }

    const secs = splitSections(md, p.title, url).slice(0, 7);
    secs.forEach((s, ordinal) => {
      sections.push({
        pageIdx,
        ordinal,
        title: s.title,
        url: s.url,
        snippet: s.snippet,
        text: s.text,
      });
    });
  });

  const seenLinks = new Set();
  const links = [];
  for (const [srcRel, dstRel] of rawLinks) {
    const a = pageIdxByRel.get(srcRel);
    const b = pageIdxByRel.get(dstRel);
    if (a === undefined || b === undefined || a === b) continue;
    const k = `${a}:${b}`;
    if (seenLinks.has(k)) continue;
    seenLinks.add(k);
    links.push([a, b]);
  }

  const bundle = {
    schema: 'latticedb.docs_graph.v1',
    pages,
    sections,
    links,
  };

  const jsonBytes = JSON.stringify(bundle);
  fs.mkdirSync(path.dirname(outPath), { recursive: true });
  fs.writeFileSync(outPath, jsonBytes);

  // Verify live hydration + hybrid BM25 + HNSW search in lattice.wasm
  if (fs.existsSync(WASM_BIN)) {
    const engine = await LatticeWasmEngine.load(fs.readFileSync(WASM_BIN));
    const db = engine.openMemory({ enableVectors: false });
    try {
      const t0 = performance.now();
      hydrateDocsGraph(db, bundle);
      const loadMs = (performance.now() - t0).toFixed(1);
      const qRes = db.query(`
        MATCH (p:DocPage)-[:HAS_SECTION]->(s:Section)
        WHERE s.text @@ 'encryption OR HNSW OR Cypher'
        RETURN s.title, p.title, s.url, s.vec <=> hashEmbed('encrypted vector graph', 64) AS dist
        ORDER BY dist ASC
        LIMIT 5
      `);
      if (!qRes.ok || qRes.row_count === 0) {
        throw new Error(`Verification query failed: ${JSON.stringify(qRes)}`);
      }
      const snap = db.graphSnapshot(10);
      console.log(
        `[build_docs_ltdb] Built ${path.relative(REPO_ROOT, outPath)} (${(Buffer.byteLength(jsonBytes) / 1024).toFixed(1)} KB raw · ${snap.node_count} nodes · ${snap.edge_count} edges · hydrated in ${loadMs} ms)`
      );
    } finally {
      db.close();
    }
  }
}

if (process.argv[1] && path.resolve(process.argv[1]) === fileURLToPath(import.meta.url)) {
  main().catch((err) => {
    console.error(err);
    process.exit(1);
  });
}
