/**
 * Dogfooded LatticeDB WebAssembly Documentation Search (`Cmd/Ctrl + K`)
 *
 * Drop-in module shared across `latticedb.org` (`website/`) and
 * `docs.latticedb.org` (`book/`). Lazy-loads `lattice.wasm` + `docs-graph.json`
 * on first invocation, hydrates a 560+ node `:DocPage` / `:Section` knowledge
 * graph with BM25 FTS + 64-d HNSW vectors, and executes real hybrid Cypher
 * queries client-side in ~1 ms.
 */

const ASSET_BASE = new URL('.', import.meta.url);

let enginePromise = null;
let docsDb = null;
let graphStats = { nodes: 0, edges: 0, hydrateMs: 0 };
let modalEl = null;
let inputEl = null;
let resultsEl = null;
let cypherDrawerEl = null;
let cypherPreEl = null;
let footerStatsEl = null;
let activeIdx = 0;
let currentItems = [];
let showCypher = false;

const SUGGESTED_QUERIES = [
  'XChaCha20-Poly1305 encryption',
  'Temporal AS OF time travel',
  'Vector search <=> HNSW',
  'BM25 full-text @@',
  'Leiden & Personalized PageRank',
  'On-device Metal GGUF embeddings',
  'MCP server & agent skills',
  'Zero-knowledge snapshot deltas',
];

function isOnDocsSite() {
  if (typeof window === 'undefined') return false;
  const host = window.location.hostname;
  if (host.startsWith('docs.')) return true;
  return Boolean(document.getElementById('mdbook-search-wrapper') || document.querySelector('.nav-chapters'));
}

function resolveDocHref(urlPath) {
  if (/^https?:\/\//i.test(urlPath)) return urlPath;
  if (isOnDocsSite()) {
    // Preserve relative depth when browsing static build locally or on docs.latticedb.org
    return urlPath;
  }
  return `https://docs.latticedb.org${urlPath}`;
}

function resolvePlaygroundHref() {
  if (isOnDocsSite()) {
    return 'https://latticedb.org/playground.html?dataset=docs';
  }
  return './playground.html?dataset=docs';
}

function escapeHtml(s) {
  return String(s ?? '')
    .replace(/&/g, '&amp;')
    .replace(/</g, '&lt;')
    .replace(/>/g, '&gt;')
    .replace(/"/g, '&quot;');
}

function cypherLit(v) {
  if (typeof v === 'number') return String(v);
  return `'${String(v ?? '').replace(/\\/g, '\\\\').replace(/'/g, "\\'")}'`;
}

function hydrateDocsBundle(db, bundle) {
  const pageIds = [];
  for (let i = 0; i < bundle.pages.length; i += 10) {
    const slice = bundle.pages.slice(i, i + 10);
    const creates = slice.map(
      (p, j) =>
        `(p${j}:DocPage {path: ${cypherLit(p.path)}, url: ${cypherLit(p.url)}, title: ${cypherLit(p.title)}, category: ${cypherLit(p.category)}, summary: ${cypherLit(p.summary)}, group: ${cypherLit(p.category)}})`
    );
    const ret = slice.map((_, j) => `id(p${j})`).join(', ');
    const r = db.query(`CREATE ${creates.join(', ')} RETURN ${ret}`);
    if (!r.ok) throw new Error(r.message);
    r.rows[0].forEach((id) => pageIds.push(Number(id)));
  }

  const secIds = [];
  for (let i = 0; i < bundle.sections.length; i += 10) {
    const slice = bundle.sections.slice(i, i + 10);
    const creates = slice.map((s, j) => {
      const page = bundle.pages[s.pageIdx];
      return `(s${j}:Section {title: ${cypherLit(s.title)}, page_title: ${cypherLit(page.title)}, category: ${cypherLit(page.category)}, url: ${cypherLit(s.url)}, snippet: ${cypherLit(s.snippet)}, text: ${cypherLit(s.text)}, group: ${cypherLit(page.category)}})`;
    });
    const ret = slice.map((_, j) => `id(s${j})`).join(', ');
    const r = db.query(`CREATE ${creates.join(', ')} RETURN ${ret}`);
    if (!r.ok) throw new Error(r.message);
    r.rows[0].forEach((id) => secIds.push(Number(id)));
  }

  for (let i = 0; i < bundle.sections.length; i += 3) {
    const slice = bundle.sections.slice(i, i + 3);
    const mv = [], wc = [], ce = [];
    slice.forEach((s, j) => {
      mv.push(`(p${j})`, `(s${j})`);
      wc.push(`id(p${j}) = ${pageIds[s.pageIdx]}`, `id(s${j}) = ${secIds[i + j]}`);
      ce.push(`(p${j})-[:HAS_SECTION {ordinal: ${s.ordinal}}]->(s${j})`);
    });
    db.query(`MATCH ${mv.join(', ')} WHERE ${wc.join(' AND ')} CREATE ${ce.join(', ')}`);
  }

  for (let i = 0; i < bundle.links.length; i += 3) {
    const slice = bundle.links.slice(i, i + 3);
    const mv = [], wc = [], ce = [];
    slice.forEach(([aIdx, bIdx], j) => {
      mv.push(`(a${j})`, `(b${j})`);
      wc.push(`id(a${j}) = ${pageIds[aIdx]}`, `id(b${j}) = ${pageIds[bIdx]}`);
      ce.push(`(a${j})-[:LINKS_TO]->(b${j})`);
    });
    db.query(`MATCH ${mv.join(', ')} WHERE ${wc.join(' AND ')} CREATE ${ce.join(', ')}`);
  }

  db.createNodePropertyIndex('DocPage', 'path');
  db.createNodeFtsIndex('Section', 'text');
  db.createNodeFtsIndex('DocPage', 'summary');
  db.createNodeVectorIndex('Section', 'vec', 64);
  db.query('MATCH (s:Section) SET s.vec = hashEmbed(s.text, 64)');
}

async function ensureDocsDb() {
  if (docsDb) return docsDb;
  if (!enginePromise) {
    enginePromise = (async () => {
      const t0 = performance.now();
      const [{ LatticeWasmEngine }, bundleResp] = await Promise.all([
        import(new URL('./lattice-wasm.js', ASSET_BASE).href),
        fetch(new URL('./docs-graph.json', ASSET_BASE).href),
      ]);
      if (!bundleResp.ok) {
        throw new Error(`Failed to fetch docs-graph.json (HTTP ${bundleResp.status})`);
      }
      const [engine, bundle] = await Promise.all([
        LatticeWasmEngine.load(new URL('./lattice.wasm', ASSET_BASE).href),
        bundleResp.json(),
      ]);
      const db = engine.openMemory({ enableVectors: false });
      hydrateDocsBundle(db, bundle);
      const snap = db.graphSnapshot(8);
      graphStats = {
        nodes: snap.node_count,
        edges: snap.edge_count,
        hydrateMs: Math.round(performance.now() - t0),
      };
      docsDb = db;
      return db;
    })().catch((err) => {
      enginePromise = null;
      throw err;
    });
  }
  return enginePromise;
}

function buildFtsQuery(raw) {
  const stop = new Set(['the', 'and', 'for', 'with', 'how', 'what', 'from', 'into', 'does', 'can', 'use']);
  const tokens = raw
    .toLowerCase()
    .replace(/[^a-z0-9_]+/g, ' ')
    .split(/\s+/)
    .filter((t) => t.length >= 2 && !stop.has(t));
  if (tokens.length === 0) return '';
  return tokens.slice(0, 6).join(' OR ');
}

function runHybridDocSearch(db, rawQuery) {
  const q = rawQuery.trim();
  if (!q) return { items: [], cypher: '', elapsedMs: '0.00' };

  // Operator shortcuts for exact syntax queries like "<=>" or "@@"
  let augmented = q;
  if (q.includes('<=>')) augmented += ' vector search distance HNSW cosine';
  if (q.includes('@@')) augmented += ' full text search BM25 fts';

  const ftsTerms = buildFtsQuery(augmented);
  const safeVecText = augmented.replace(/\\/g, '\\\\').replace(/'/g, "\\'");

  let cypher = '';
  const t0 = performance.now();
  let items = [];

  if (ftsTerms) {
    cypher = `MATCH (p:DocPage)-[:HAS_SECTION]->(s:Section)
WHERE s.text @@ '${ftsTerms}'
OPTIONAL MATCH (p)-[:LINKS_TO]->(rel:DocPage)
RETURN s.title AS heading,
       p.title AS page,
       p.category AS category,
       s.url AS url,
       s.snippet AS snippet,
       count(rel) AS out_links,
       s.vec <=> hashEmbed('${safeVecText}', 64) AS vec_dist
ORDER BY vec_dist ASC
LIMIT 12`;

    const res = db.query(cypher);
    if (res.ok && res.rows.length > 0) {
      const seenUrls = new Set();
      for (const [heading, page, category, url, snippet, outLinks, vecDist] of res.rows) {
        if (seenUrls.has(url)) continue;
        seenUrls.add(url);
        items.push({
          heading,
          page,
          category,
          url,
          snippet,
          outLinks: Number(outLinks || 0),
          score: Math.max(0, 1 - Number(vecDist || 0) * 0.5),
        });
      }
    }
  }

  // Fallback pure 64-d HNSW vector k-NN scan if FTS had zero exact lexical stems
  if (items.length === 0) {
    cypher = `MATCH (p:DocPage)-[:HAS_SECTION]->(s:Section)
RETURN s.title AS heading,
       p.title AS page,
       p.category AS category,
       s.url AS url,
       s.snippet AS snippet,
       0 AS out_links,
       s.vec <=> hashEmbed('${safeVecText}', 64) AS vec_dist
ORDER BY vec_dist ASC
LIMIT 10`;
    const res = db.query(cypher);
    if (res.ok) {
      for (const [heading, page, category, url, snippet, outLinks, vecDist] of res.rows) {
        items.push({
          heading,
          page,
          category,
          url,
          snippet,
          outLinks: Number(outLinks || 0),
          score: Math.max(0, 1 - Number(vecDist || 0) * 0.5),
        });
      }
    }
  }

  const elapsedMs = (performance.now() - t0).toFixed(2);
  return { items, cypher, elapsedMs };
}

function injectStyles() {
  if (document.getElementById('ldb-doc-search-styles')) return;
  const style = document.createElement('style');
  style.id = 'ldb-doc-search-styles';
  style.textContent = `
    .ldb-search-backdrop {
      position: fixed;
      inset: 0;
      z-index: 99999;
      background: rgba(8, 13, 25, 0.62);
      backdrop-filter: blur(8px);
      display: none;
      align-items: flex-start;
      justify-content: center;
      padding: 8vh 16px 24px;
      font-family: 'Plus Jakarta Sans', -apple-system, BlinkMacSystemFont, "Segoe UI", sans-serif;
    }
    .ldb-search-backdrop.open {
      display: flex;
    }
    .ldb-search-modal {
      width: 100%;
      max-width: 680px;
      background: #0d1424;
      color: #e6eefc;
      border: 1px solid rgba(148, 163, 184, 0.24);
      border-radius: 16px;
      box-shadow: 0 28px 70px -12px rgba(0, 0, 0, 0.72);
      overflow: hidden;
      display: flex;
      flex-direction: column;
      max-height: 82vh;
    }
    .ldb-search-top {
      display: flex;
      align-items: center;
      gap: 11px;
      padding: 14px 16px;
      border-bottom: 1px solid rgba(148, 163, 184, 0.16);
      background: #111a2e;
    }
    .ldb-search-icon {
      color: #58a6ff;
      flex-shrink: 0;
      display: inline-flex;
    }
    .ldb-search-input {
      flex: 1;
      background: transparent;
      border: none;
      outline: none;
      color: #f8fafc;
      font-size: 15.5px;
      font-weight: 500;
      font-family: inherit;
    }
    .ldb-search-input::placeholder {
      color: #7c91b2;
    }
    .ldb-cypher-toggle {
      font-family: 'JetBrains Mono', ui-monospace, monospace;
      font-size: 10.5px;
      font-weight: 700;
      padding: 4px 8.5px;
      border-radius: 6px;
      border: 1px solid rgba(88, 166, 255, 0.34);
      background: rgba(29, 110, 242, 0.16);
      color: #93c5fd;
      cursor: pointer;
      white-space: nowrap;
    }
    .ldb-cypher-toggle:hover, .ldb-cypher-toggle.active {
      background: #1d6ef2;
      color: #fff;
    }
    .ldb-esc-kbd {
      font-family: 'JetBrains Mono', ui-monospace, monospace;
      font-size: 10px;
      padding: 3px 6px;
      border-radius: 5px;
      background: rgba(148, 163, 184, 0.14);
      color: #94a3b8;
      border: 1px solid rgba(148, 163, 184, 0.2);
      cursor: pointer;
    }
    .ldb-cypher-drawer {
      display: none;
      padding: 10px 16px;
      background: #080d18;
      border-bottom: 1px solid rgba(148, 163, 184, 0.16);
    }
    .ldb-cypher-drawer.open {
      display: block;
    }
    .ldb-cypher-drawer pre {
      margin: 0;
      font-family: 'JetBrains Mono', ui-monospace, monospace;
      font-size: 11px;
      line-height: 1.5;
      color: #93c5fd;
      white-space: pre-wrap;
    }
    .ldb-search-results {
      flex: 1;
      overflow-y: auto;
      padding: 10px;
      display: flex;
      flex-direction: column;
      gap: 4px;
    }
    .ldb-suggest-wrap {
      padding: 8px 8px 12px;
    }
    .ldb-suggest-label {
      font-family: 'JetBrains Mono', ui-monospace, monospace;
      font-size: 10px;
      font-weight: 700;
      text-transform: uppercase;
      letter-spacing: 0.08em;
      color: #7c91b2;
      margin-bottom: 9px;
    }
    .ldb-suggest-chips {
      display: flex;
      flex-wrap: wrap;
      gap: 6px;
    }
    .ldb-suggest-chip {
      font-size: 12px;
      font-weight: 600;
      padding: 6px 10.5px;
      border-radius: 8px;
      border: 1px solid rgba(148, 163, 184, 0.22);
      background: #131e35;
      color: #d6e4fb;
      cursor: pointer;
    }
    .ldb-suggest-chip:hover {
      border-color: #58a6ff;
      background: rgba(29, 110, 242, 0.22);
      color: #fff;
    }
    .ldb-hit {
      display: flex;
      flex-direction: column;
      gap: 3px;
      padding: 10px 12px;
      border-radius: 10px;
      text-decoration: none;
      color: inherit;
      border: 1px solid transparent;
      transition: background 0.1s ease;
    }
    .ldb-hit:hover, .ldb-hit.active {
      background: rgba(29, 110, 242, 0.20);
      border-color: rgba(88, 166, 255, 0.42);
    }
    .ldb-hit-top {
      display: flex;
      align-items: center;
      justify-content: space-between;
      gap: 8px;
    }
    .ldb-hit-title {
      font-size: 13.5px;
      font-weight: 700;
      color: #f8fafc;
    }
    .ldb-hit-cat {
      font-family: 'JetBrains Mono', ui-monospace, monospace;
      font-size: 10px;
      font-weight: 600;
      padding: 2px 7px;
      border-radius: 999px;
      background: rgba(148, 163, 184, 0.14);
      color: #93c5fd;
      white-space: nowrap;
    }
    .ldb-hit-crumb {
      font-family: 'JetBrains Mono', ui-monospace, monospace;
      font-size: 11px;
      color: #7ea6e0;
    }
    .ldb-hit-snippet {
      font-size: 12px;
      color: #9fb2cf;
      line-height: 1.45;
    }
    .ldb-search-footer {
      padding: 9px 14px;
      background: #0a101d;
      border-top: 1px solid rgba(148, 163, 184, 0.16);
      display: flex;
      align-items: center;
      justify-content: space-between;
      gap: 10px;
      flex-wrap: wrap;
      font-family: 'JetBrains Mono', ui-monospace, monospace;
      font-size: 10.5px;
      color: #8ba0c2;
    }
    .ldb-engine-pill {
      display: inline-flex;
      align-items: center;
      gap: 6px;
    }
    .ldb-engine-dot {
      width: 6.5px;
      height: 6.5px;
      border-radius: 50%;
      background: #10b981;
      box-shadow: 0 0 0 3px rgba(16, 185, 129, 0.2);
    }
    .ldb-footer-actions {
      display: inline-flex;
      align-items: center;
      gap: 10px;
    }
    .ldb-footer-link {
      color: #7cc0ff;
      text-decoration: none;
      font-weight: 700;
      background: none;
      border: none;
      font-family: inherit;
      font-size: inherit;
      cursor: pointer;
      padding: 0;
    }
    .ldb-footer-link:hover {
      text-decoration: underline;
    }
    .ldb-mdbook-btn {
      display: inline-flex;
      align-items: center;
      gap: 6px;
      height: 28px;
      padding: 0 10px;
      margin-right: 8px;
      border-radius: 999px;
      border: 1px solid rgba(88, 166, 255, 0.35);
      background: rgba(29, 110, 242, 0.14);
      color: inherit;
      font-family: ui-monospace, SFMono-Regular, Menlo, monospace;
      font-size: 11.5px;
      font-weight: 600;
      cursor: pointer;
      vertical-align: middle;
    }
    .ldb-mdbook-btn:hover {
      background: rgba(29, 110, 242, 0.28);
    }
  `;
  document.head.appendChild(style);
}

function renderSuggestions() {
  currentItems = [];
  cypherPreEl.textContent =
    '-- Type a query above to run hybrid BM25 (@@) + 64-d HNSW (<=>) Cypher over docs.ltdb in WebAssembly';
  resultsEl.innerHTML = `
    <div class="ldb-suggest-wrap">
      <div class="ldb-suggest-label">Dogfooded Hybrid Graph + Vector + BM25 Search — Try a query</div>
      <div class="ldb-suggest-chips">
        ${SUGGESTED_QUERIES.map((q) => `<button type="button" class="ldb-suggest-chip" data-q="${escapeHtml(q)}">${escapeHtml(q)}</button>`).join('')}
      </div>
    </div>
  `;
  resultsEl.querySelectorAll('[data-q]').forEach((btn) => {
    btn.addEventListener('click', () => {
      inputEl.value = btn.dataset.q;
      performSearch();
    });
  });
}

function updateActiveSelection() {
  const nodes = resultsEl.querySelectorAll('.ldb-hit');
  nodes.forEach((el, idx) => {
    el.classList.toggle('active', idx === activeIdx);
    if (idx === activeIdx) {
      el.scrollIntoView({ block: 'nearest' });
    }
  });
}

async function performSearch() {
  const q = inputEl.value.trim();
  if (!q) {
    renderSuggestions();
    if (docsDb) {
      footerStatsEl.textContent = `Powered by LatticeDB WASM · docs.ltdb (${graphStats.nodes} nodes · ${graphStats.edges} edges)`;
    }
    return;
  }

  try {
    const db = await ensureDocsDb();
    const { items, cypher, elapsedMs } = runHybridDocSearch(db, q);
    currentItems = items;
    activeIdx = 0;
    cypherPreEl.textContent = cypher;
    footerStatsEl.textContent = `LatticeDB WASM · ${items.length} hits across ${graphStats.nodes} doc nodes in ${elapsedMs} ms`;

    if (items.length === 0) {
      resultsEl.innerHTML = `<div style="padding:24px 14px;text-align:center;color:#8ba0c2;font-size:13px;">No matching sections found in <code>docs.ltdb</code>.</div>`;
      return;
    }

    resultsEl.innerHTML = items
      .map((item, idx) => {
        const href = resolveDocHref(item.url);
        const linkMeta = item.outLinks > 0 ? ` · ${item.outLinks} linked pages` : '';
        return `<a class="ldb-hit ${idx === 0 ? 'active' : ''}" href="${escapeHtml(href)}" data-idx="${idx}">
          <div class="ldb-hit-top">
            <span class="ldb-hit-title">${escapeHtml(item.heading)}</span>
            <span class="ldb-hit-cat">${escapeHtml(item.category)}</span>
          </div>
          <div class="ldb-hit-crumb">${escapeHtml(item.page)} · ${escapeHtml(item.url)}${linkMeta}</div>
          <div class="ldb-hit-snippet">${escapeHtml(item.snippet)}</div>
        </a>`;
      })
      .join('');

    resultsEl.querySelectorAll('.ldb-hit').forEach((el) => {
      el.addEventListener('mouseenter', () => {
        activeIdx = Number(el.dataset.idx);
        updateActiveSelection();
      });
      el.addEventListener('click', () => {
        closeDocSearch();
      });
    });
  } catch (err) {
    resultsEl.innerHTML = `<div style="padding:18px;color:#fca5a5;font-size:12.5px;">Search engine load error: ${escapeHtml(err.message)}</div>`;
  }
}

function buildModal() {
  if (modalEl) return;
  injectStyles();

  modalEl = document.createElement('div');
  modalEl.className = 'ldb-search-backdrop';
  modalEl.setAttribute('role', 'dialog');
  modalEl.setAttribute('aria-modal', 'true');
  modalEl.setAttribute('aria-label', 'Search LatticeDB documentation with LatticeDB WASM');

  modalEl.innerHTML = `
    <div class="ldb-search-modal">
      <div class="ldb-search-top">
        <span class="ldb-search-icon" aria-hidden="true">
          <svg width="18" height="18" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round">
            <circle cx="11" cy="11" r="8"/><path d="m21 21-4.3-4.3"/>
          </svg>
        </span>
        <input type="text" class="ldb-search-input" placeholder="Search docs, Cypher (<=>, @@, AS OF), SDKs & agent bundles…" spellcheck="false" aria-label="Search documentation">
        <button type="button" class="ldb-cypher-toggle" id="ldb-toggle-cypher" title="Inspect live Cypher query running in lattice.wasm">View Cypher</button>
        <button type="button" class="ldb-esc-kbd" id="ldb-close-btn">ESC</button>
      </div>
      <div class="ldb-cypher-drawer" id="ldb-cypher-drawer">
        <pre id="ldb-cypher-pre"></pre>
      </div>
      <div class="ldb-search-results" id="ldb-search-results"></div>
      <div class="ldb-search-footer">
        <span class="ldb-engine-pill">
          <span class="ldb-engine-dot"></span>
          <span id="ldb-footer-stats">Booting LatticeDB WASM (docs.ltdb)…</span>
        </span>
        <span class="ldb-footer-actions">
          <button type="button" class="ldb-footer-link" id="ldb-download-ltdb" title="Serialize and download the live docs.ltdb file">Download docs.ltdb</button>
          <a class="ldb-footer-link" href="${escapeHtml(resolvePlaygroundHref())}">Open Graph in Playground &rarr;</a>
        </span>
      </div>
    </div>
  `;

  document.body.appendChild(modalEl);
  inputEl = modalEl.querySelector('.ldb-search-input');
  resultsEl = modalEl.querySelector('#ldb-search-results');
  cypherDrawerEl = modalEl.querySelector('#ldb-cypher-drawer');
  cypherPreEl = modalEl.querySelector('#ldb-cypher-pre');
  footerStatsEl = modalEl.querySelector('#ldb-footer-stats');

  modalEl.addEventListener('mousedown', (ev) => {
    if (ev.target === modalEl) closeDocSearch();
  });

  modalEl.querySelector('#ldb-close-btn').addEventListener('click', closeDocSearch);

  const toggleBtn = modalEl.querySelector('#ldb-toggle-cypher');
  toggleBtn.addEventListener('click', () => {
    showCypher = !showCypher;
    toggleBtn.classList.toggle('active', showCypher);
    cypherDrawerEl.classList.toggle('open', showCypher);
  });

  modalEl.querySelector('#ldb-download-ltdb').addEventListener('click', async () => {
    const db = await ensureDocsDb();
    const bytes = db.serialize();
    const blob = new Blob([bytes], { type: 'application/octet-stream' });
    const url = URL.createObjectURL(blob);
    const a = document.createElement('a');
    a.href = url;
    a.download = 'latticedb-docs.ltdb';
    a.click();
    URL.revokeObjectURL(url);
  });

  inputEl.addEventListener('input', () => {
    performSearch();
  });

  inputEl.addEventListener('keydown', (ev) => {
    if (ev.key === 'ArrowDown') {
      ev.preventDefault();
      if (currentItems.length > 0) {
        activeIdx = (activeIdx + 1) % currentItems.length;
        updateActiveSelection();
      }
    } else if (ev.key === 'ArrowUp') {
      ev.preventDefault();
      if (currentItems.length > 0) {
        activeIdx = (activeIdx - 1 + currentItems.length) % currentItems.length;
        updateActiveSelection();
      }
    } else if (ev.key === 'Enter' && currentItems[activeIdx]) {
      ev.preventDefault();
      const targetHref = resolveDocHref(currentItems[activeIdx].url);
      closeDocSearch();
      window.location.href = targetHref;
    } else if (ev.key === 'Escape') {
      ev.preventDefault();
      closeDocSearch();
    }
  });
}

export async function openDocSearch(initialQuery = '') {
  buildModal();
  modalEl.classList.add('open');
  if (initialQuery) {
    inputEl.value = initialQuery;
  }
  if (!inputEl.value.trim()) {
    renderSuggestions();
  }
  requestAnimationFrame(() => inputEl.focus());

  try {
    await ensureDocsDb();
    if (inputEl.value.trim()) {
      await performSearch();
    } else {
      footerStatsEl.textContent = `Powered by LatticeDB WASM · docs.ltdb (${graphStats.nodes} nodes · ${graphStats.edges} edges · ${graphStats.hydrateMs} ms boot)`;
    }
  } catch (err) {
    footerStatsEl.textContent = `WASM load error: ${err.message}`;
  }
}

export function closeDocSearch() {
  if (modalEl) {
    modalEl.classList.remove('open');
  }
}

function wireTriggers() {
  // Global Cmd/Ctrl + K shortcut
  window.addEventListener('keydown', (ev) => {
    if ((ev.metaKey || ev.ctrlKey) && ev.key.toLowerCase() === 'k') {
      ev.preventDefault();
      if (modalEl && modalEl.classList.contains('open')) {
        closeDocSearch();
      } else {
        openDocSearch();
      }
    } else if (ev.key === 'Escape' && modalEl && modalEl.classList.contains('open')) {
      closeDocSearch();
    }
  });

  // Explicit `[data-lattice-doc-search]` buttons on marketing site & playground
  document.querySelectorAll('[data-lattice-doc-search]').forEach((el) => {
    if (el._ldbSearchBound) return;
    el._ldbSearchBound = true;
    el.addEventListener('click', (ev) => {
      ev.preventDefault();
      const q = el.getAttribute('data-search-query') || '';
      openDocSearch(q);
    });
  });

  // On mdBook (`docs.latticedb.org`), inject a "WASM Search ⌘K" pill right in the top right-buttons bar
  const rightButtons = document.querySelector('#menu-bar .right-buttons');
  if (rightButtons && !document.getElementById('ldb-mdbook-wasm-search')) {
    injectStyles();
    const btn = document.createElement('button');
    btn.type = 'button';
    btn.id = 'ldb-mdbook-wasm-search';
    btn.className = 'ldb-mdbook-btn';
    btn.title = 'Search documentation with embedded LatticeDB WASM (Cmd/Ctrl + K)';
    btn.innerHTML = '<span>Search (LatticeDB WASM)</span><span style="opacity:0.7">⌘K</span>';
    btn.addEventListener('click', () => openDocSearch());
    rightButtons.prepend(btn);
  }
}

if (typeof window !== 'undefined') {
  window.openLatticeDocSearch = openDocSearch;
  if (document.readyState === 'loading') {
    document.addEventListener('DOMContentLoaded', wireTriggers);
  } else {
    wireTriggers();
  }
}
