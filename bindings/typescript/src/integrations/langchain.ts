/**
 * Drop-in `@langchain/core`-compatible adapters (`LatticeVectorStore`,
 * `LatticeGraphRAGRetriever`, and `LatticeChatMessageHistory`) with zero mandatory bloat.
 */

import { EmbedFunction } from '../auto_embed';
import { Database } from '../database';
import { EmbeddingClient, LocalEmbedder, hashEmbed } from '../embedding';
import { LatticeError, LatticeErrorCode } from '../ffi';
import { ContextOptions, ContextResult, Node, PropertyValue, VectorIndexOptions } from '../types';
import { coercePropertyValue, serializeLatticeJson } from './vercel-ai';
import type { LatticeChatMemory, LatticeChatMemoryOptions } from './index';

/** `@langchain/core/documents` `DocumentInterface`-compatible document container. */
export interface LangChainDocument<
  TMetadata extends Record<string, unknown> = Record<string, unknown>,
> {
  pageContent: string;
  metadata: TMetadata;
  id?: string;
}

/** `@langchain/core/embeddings` `EmbeddingsInterface`-compatible duck type. */
export interface LangChainEmbeddingsInterface {
  embedDocuments(documents: string[]): Promise<number[][]>;
  embedQuery(document: string): Promise<number[]>;
}

export type LatticeLangChainEmbedder =
  | LangChainEmbeddingsInterface
  | LocalEmbedder
  | EmbeddingClient
  | EmbedFunction;

export interface LatticeVectorStoreOptions {
  /** Embedding provider (`@langchain/core` `Embeddings`, `LocalEmbedder`, `EmbeddingClient`, or callable). */
  embeddings?: LatticeLangChainEmbedder;
  /** Custom single-string embedder function (alias if `embeddings` is omitted). */
  embedFn?: EmbedFunction;
  /** Node label storing documents (default: `'Document'`). */
  label?: string;
  /** Property storing document `pageContent` (default: `'text'`). */
  textProperty?: string;
  /** Scoped vector property name (default: `'embedding'`). */
  vectorProperty?: string;
  /** Optional explicit metadata property allowlist (auto-indexed when provided). */
  metadataProperties?: string[];
  /** Explicit vector dimensions (auto-detected on first embed or default `128` for `hashEmbed`). */
  dimensions?: number;
  /** Distance metric for created vector index (default: `'cosine'`). */
  metric?: 'cosine' | 'euclidean' | 'l2' | 'dot_product' | 'dot';
  /** HNSW search beam width `ef_search` (default: `64`). */
  efSearch?: number;
  /** Automatically create a BM25 FTS index on `(label, textProperty)` (default: `true`). */
  createFtsIndex?: boolean;
}

export interface LatticeVectorStoreFromConfig extends LatticeVectorStoreOptions {
  /** Target `Database` instance (opens an in-memory database if omitted). */
  db?: Database;
  /** Database path used when `db` is omitted (default: `':memory:'`). */
  dbPath?: string;
}

function isLangChainEmbeddings(val: unknown): val is LangChainEmbeddingsInterface {
  return (
    typeof val === 'object' &&
    val !== null &&
    typeof (val as LangChainEmbeddingsInterface).embedDocuments === 'function' &&
    typeof (val as LangChainEmbeddingsInterface).embedQuery === 'function'
  );
}

async function ignoreExists(fn: () => Promise<void>): Promise<void> {
  try {
    await fn();
  } catch (err) {
    if (!(err instanceof LatticeError) || err.code !== LatticeErrorCode.AlreadyExists) {
      throw err;
    }
  }
}

type LatticeMetricOption = NonNullable<LatticeVectorStoreOptions['metric']>;

function resolveVectorMetric(metric: LatticeMetricOption): NonNullable<VectorIndexOptions['metric']> {
  if (metric === 'l2' || metric === 'euclidean') {
    return 'euclidean';
  }
  if (metric === 'dot' || metric === 'dot_product') {
    return 'dot_product';
  }
  return 'cosine';
}

function distanceToSimilarity(distance: number, metric: LatticeMetricOption): number {
  if (metric === 'cosine') {
    return 1.0 - distance;
  }
  if (metric === 'l2' || metric === 'euclidean') {
    return 1.0 / (1.0 + Math.max(0, distance));
  }
  return -distance;
}

async function embedSingleText(
  source: LatticeLangChainEmbedder | undefined,
  text: string,
  defaultDims = 128
): Promise<Float32Array> {
  if (!source) {
    return hashEmbed(text, defaultDims);
  }
  let raw: Float32Array | number[];
  if (source instanceof EmbeddingClient) {
    raw = source.embed(text);
  } else if (source instanceof LocalEmbedder) {
    raw = await source.embed(text);
  } else if (isLangChainEmbeddings(source)) {
    raw = await source.embedQuery(text);
  } else {
    raw = await source(text);
  }
  return raw instanceof Float32Array ? raw : new Float32Array(raw);
}

async function embedBatchTexts(
  source: LatticeLangChainEmbedder | undefined,
  texts: string[],
  defaultDims = 128
): Promise<Float32Array[]> {
  if (texts.length === 0) {
    return [];
  }
  if (!source) {
    return texts.map((t) => hashEmbed(t, defaultDims));
  }
  if (source instanceof LocalEmbedder) {
    return source.embedBatch(texts);
  }
  if (source instanceof EmbeddingClient) {
    return texts.map((t) => source.embed(t));
  }
  if (isLangChainEmbeddings(source)) {
    const vecs = await source.embedDocuments(texts);
    return vecs.map((v) => new Float32Array(v));
  }
  const out: Float32Array[] = [];
  for (const t of texts) {
    const raw = await source(t);
    out.push(raw instanceof Float32Array ? raw : new Float32Array(raw));
  }
  return out;
}

/**
 * `@langchain/core` `BaseRetriever`-compatible wrapper returned by {@link LatticeVectorStore.asRetriever}.
 */
export class LatticeVectorStoreRetriever {
  readonly lc_namespace = ['langchain', 'retrievers', 'latticedb'];
  readonly vectorStore: LatticeVectorStore;
  private readonly k: number;
  private readonly filter: Record<string, PropertyValue> | undefined;

  constructor(
    vectorStore: LatticeVectorStore,
    options: { k?: number; filter?: Record<string, PropertyValue> } = {}
  ) {
    this.vectorStore = vectorStore;
    this.k = options.k ?? 4;
    this.filter = options.filter;
  }

  async _getRelevantDocuments(
    query: string,
    _runManager?: unknown
  ): Promise<LangChainDocument[]> {
    return this.vectorStore.similaritySearch(query, this.k, this.filter);
  }

  async getRelevantDocuments(query: string): Promise<LangChainDocument[]> {
    return this._getRelevantDocuments(query);
  }

  async invoke(
    input: string | { query: string },
    _options?: unknown
  ): Promise<LangChainDocument[]> {
    const query = typeof input === 'string' ? input : String(input.query ?? '');
    return this._getRelevantDocuments(query);
  }
}

/**
 * Drop-in `@langchain/core` `VectorStore`-compatible adapter over LatticeDB scoped HNSW indexes.
 *
 * Pushes metadata equality filters (`{ tenant: 'acme' }`) directly into LatticeDB's native
 * `vectorSearchFiltered` index engine.
 */
export class LatticeVectorStore {
  private static readonly INTERNAL_ID_PROP = '_lattice_doc_id';

  readonly db: Database;
  readonly embeddings: LatticeLangChainEmbedder | undefined;
  private readonly label: string;
  private readonly textProperty: string;
  private readonly vectorProperty: string;
  private readonly metadataProperties: string[] | undefined;
  private dimensions: number | undefined;
  private readonly defaultHashDims: number;
  private readonly metric: LatticeMetricOption;
  private readonly efSearch: number;
  private readonly createFtsIndex: boolean;
  private baseIndexesReady = false;

  constructor(db: Database, options?: LatticeVectorStoreOptions);
  constructor(
    embeddings: LatticeLangChainEmbedder,
    options: LatticeVectorStoreFromConfig & { db: Database }
  );
  constructor(
    first: Database | LatticeLangChainEmbedder,
    second: LatticeVectorStoreOptions | (LatticeVectorStoreFromConfig & { db: Database }) = {}
  ) {
    if (first instanceof Database) {
      this.db = first;
      this.embeddings = second.embeddings ?? second.embedFn;
    } else {
      const cfg = second as LatticeVectorStoreFromConfig & { db?: Database };
      if (!cfg.db) {
        throw new Error('LatticeVectorStore requires a Database instance (`db`)');
      }
      this.db = cfg.db;
      this.embeddings = first;
    }

    this.label = second.label ?? 'Document';
    this.textProperty = second.textProperty ?? 'text';
    this.vectorProperty = second.vectorProperty ?? 'embedding';
    this.metadataProperties = second.metadataProperties
      ? [...second.metadataProperties]
      : undefined;
    this.dimensions =
      second.dimensions ??
      (this.embeddings instanceof LocalEmbedder ? this.embeddings.dimensions : undefined);
    this.defaultHashDims = second.dimensions ?? 128;
    this.metric = second.metric ?? 'cosine';
    this.efSearch = second.efSearch ?? 64;
    this.createFtsIndex = second.createFtsIndex ?? true;
  }

  _vectorstoreType(): string {
    return 'latticedb';
  }

  private async ensureBaseIndexes(): Promise<void> {
    if (!this.baseIndexesReady) {
      await ignoreExists(() =>
        this.db.createNodePropertyIndex(this.label, LatticeVectorStore.INTERNAL_ID_PROP)
      );
      if (this.metadataProperties) {
        for (const prop of this.metadataProperties) {
          await ignoreExists(() => this.db.createNodePropertyIndex(this.label, prop));
        }
      }
      if (this.createFtsIndex) {
        if (!(await this.db.hasNodeFtsIndex(this.label, this.textProperty))) {
          await ignoreExists(() => this.db.createNodeFtsIndex(this.label, this.textProperty));
        }
      }
      this.baseIndexesReady = true;
    }
    if (this.dimensions !== undefined) {
      await this.ensureVectorIndex(this.dimensions);
    }
  }

  private async ensureVectorIndex(dims: number): Promise<void> {
    if (!(await this.db.hasNodeVectorIndex(this.label, this.vectorProperty))) {
      await ignoreExists(() =>
        this.db.createNodeVectorIndex(this.label, this.vectorProperty, dims, {
          metric: resolveVectorMetric(this.metric),
        })
      );
    }
    this.dimensions = dims;
  }

  private nodeToDocument(node: Node): LangChainDocument {
    const rawText = node.properties[this.textProperty];
    const pageContent =
      typeof rawText === 'string'
        ? rawText
        : rawText !== undefined && rawText !== null
          ? String(rawText)
          : '';
    const extId = node.properties[LatticeVectorStore.INTERNAL_ID_PROP];
    const id = extId !== undefined && extId !== null ? String(extId) : node.id.toString();

    const metadata: Record<string, unknown> = {};
    if (this.metadataProperties) {
      for (const key of this.metadataProperties) {
        if (Object.prototype.hasOwnProperty.call(node.properties, key)) {
          metadata[key] = serializeLatticeJson(node.properties[key]);
        }
      }
    } else {
      for (const [key, val] of Object.entries(node.properties)) {
        if (
          key === this.textProperty ||
          key === this.vectorProperty ||
          key === LatticeVectorStore.INTERNAL_ID_PROP
        ) {
          continue;
        }
        if (val instanceof Float32Array) {
          continue;
        }
        metadata[key] = serializeLatticeJson(val);
      }
    }

    return { pageContent, metadata, id };
  }

  /** Insert pre-embedded vectors alongside `documents`. */
  async addVectors(
    vectors: Array<Float32Array | number[]>,
    documents: LangChainDocument[],
    options?: { ids?: string[] }
  ): Promise<string[]> {
    if (documents.length === 0) {
      return [];
    }
    if (vectors.length !== documents.length) {
      throw new Error('vectors length must match documents length');
    }
    if (options?.ids && options.ids.length !== documents.length) {
      throw new Error('ids length must match documents length');
    }

    await this.ensureBaseIndexes();
    const firstVec = vectors[0];
    if (firstVec !== undefined) {
      await this.ensureVectorIndex(firstVec.length);
    }

    const assignedIds: string[] = [];
    await this.db.write(async (txn) => {
      for (let i = 0; i < documents.length; i++) {
        const doc = documents[i]!;
        const rawVec = vectors[i]!;
        const vec = rawVec instanceof Float32Array ? rawVec : new Float32Array(rawVec);

        const props: Record<string, PropertyValue> = {};
        for (const [mk, mv] of Object.entries(doc.metadata ?? {})) {
          if (mk !== this.textProperty && mk !== LatticeVectorStore.INTERNAL_ID_PROP) {
            props[mk] = coercePropertyValue(mv);
          }
        }
        props[this.textProperty] = doc.pageContent;

        const explicitId = options?.ids?.[i] ?? doc.id;
        let nodeId: bigint;
        let extId: string;
        if (explicitId !== undefined) {
          extId = String(explicitId);
          const upserted = await txn.upsertNodeByKey(
            this.label,
            LatticeVectorStore.INTERNAL_ID_PROP,
            extId,
            props
          );
          nodeId = upserted.nodeId;
        } else {
          const inserted = await txn.batchInsertNodes([{ labels: [this.label], properties: props }]);
          nodeId = inserted[0]!;
          extId = nodeId.toString();
          await txn.setProperty(nodeId, LatticeVectorStore.INTERNAL_ID_PROP, extId);
        }

        await txn.setVector(nodeId, this.vectorProperty, vec);
        assignedIds.push(extId);
      }
    });

    return assignedIds;
  }

  /** Embed and persist `documents`. */
  async addDocuments(
    documents: LangChainDocument[],
    options?: { ids?: string[] }
  ): Promise<string[]> {
    if (documents.length === 0) {
      return [];
    }
    const texts = documents.map((d) => d.pageContent);
    const vectors = await embedBatchTexts(this.embeddings, texts, this.defaultHashDims);
    return this.addVectors(vectors, documents, options);
  }

  /** Embed and persist raw `texts` with optional `metadatas` and `ids`. */
  async addTexts(
    texts: string[],
    metadatas?: Record<string, unknown>[] | Record<string, unknown>,
    options?: { ids?: string[] }
  ): Promise<string[]> {
    if (texts.length === 0) {
      return [];
    }
    if (Array.isArray(metadatas) && metadatas.length !== texts.length) {
      throw new Error('metadatas array length must match texts length');
    }
    const docs: LangChainDocument[] = texts.map((pageContent, idx) => {
      const meta = Array.isArray(metadatas)
        ? { ...(metadatas[idx] ?? {}) }
        : metadatas
          ? { ...metadatas }
          : {};
      return {
        pageContent,
        metadata: meta,
        id: options?.ids?.[idx],
      };
    });
    return this.addDocuments(docs, options);
  }

  /** Run HNSW similarity search by precomputed query vector, pushing `filter` into `vectorSearchFiltered`. */
  async similaritySearchVectorWithScore(
    query: Float32Array | number[],
    k = 4,
    filter?: Record<string, PropertyValue>
  ): Promise<Array<[LangChainDocument, number]>> {
    if (k <= 0) {
      return [];
    }
    await this.ensureBaseIndexes();
    if (!(await this.db.hasNodeVectorIndex(this.label, this.vectorProperty))) {
      return [];
    }

    const qvec = query instanceof Float32Array ? query : new Float32Array(query);
    const filterEntries = filter ? Object.entries(filter) : [];
    const efSearch = Math.max(this.efSearch, k);

    let hits: Array<{ nodeId: bigint; distance: number }>;
    let extraFilters: Array<[string, PropertyValue]> = [];

    if (filterEntries.length === 0) {
      hits = await this.db.vectorSearch(qvec, {
        k,
        efSearch,
        label: this.label,
        property: this.vectorProperty,
      });
    } else if (filterEntries.length === 1) {
      const firstEntry = filterEntries[0]!;
      hits = await this.db.vectorSearchFiltered(qvec, firstEntry[0], firstEntry[1], {
        k,
        efSearch,
        label: this.label,
        property: this.vectorProperty,
      });
    } else {
      const firstEntry = filterEntries[0]!;
      const overfetchK = Math.max(k * 4, 32);
      hits = await this.db.vectorSearchFiltered(qvec, firstEntry[0], firstEntry[1], {
        k: overfetchK,
        efSearch: Math.max(efSearch, overfetchK),
        label: this.label,
        property: this.vectorProperty,
      });
      extraFilters = filterEntries.slice(1);
    }

    return this.db.read(async (txn) => {
      const out: Array<[LangChainDocument, number]> = [];
      for (const hit of hits) {
        const node = await txn.getNode(hit.nodeId);
        if (!node) {
          continue;
        }
        if (
          extraFilters.length > 0 &&
          !extraFilters.every(([fk, fv]) => node.properties[fk] === fv)
        ) {
          continue;
        }
        const doc = this.nodeToDocument(node);
        const score = distanceToSimilarity(hit.distance, this.metric);
        out.push([doc, score]);
        if (out.length >= k) {
          break;
        }
      }
      return out;
    });
  }

  /** Return `[Document, similarityScore]` tuples for `query`, using `vectorSearchFiltered` when `filter` is provided. */
  async similaritySearchWithScore(
    query: string,
    k = 4,
    filter?: Record<string, PropertyValue>
  ): Promise<Array<[LangChainDocument, number]>> {
    const qvec = await embedSingleText(
      this.embeddings,
      query,
      this.dimensions ?? this.defaultHashDims
    );
    return this.similaritySearchVectorWithScore(qvec, k, filter);
  }

  /** Return top-`k` `Document` matches for `query`. */
  async similaritySearch(
    query: string,
    k = 4,
    filter?: Record<string, PropertyValue>
  ): Promise<LangChainDocument[]> {
    const scored = await this.similaritySearchWithScore(query, k, filter);
    return scored.map(([doc]) => doc);
  }

  /** Delete documents by `ids` (or all documents under `label` when `deleteAll` is true). */
  async delete(params?: { ids?: string[]; deleteAll?: boolean }): Promise<void> {
    if (!params) {
      return;
    }
    await this.ensureBaseIndexes();
    if (params.deleteAll) {
      await this.db.write(async (txn) => {
        const nids = await txn.getNodesByLabel(this.label);
        for (const nid of nids) {
          await txn.deleteNode(nid, { detach: true });
        }
      });
      return;
    }

    const ids = params.ids ?? [];
    if (ids.length === 0) {
      return;
    }

    await this.db.write(async (txn) => {
      for (const rawId of ids) {
        const targetId = String(rawId);
        const matched = await txn.findNodesByLabelProperty(
          this.label,
          LatticeVectorStore.INTERNAL_ID_PROP,
          targetId,
          100
        );
        if (matched.length > 0) {
          for (const nid of matched) {
            await txn.deleteNode(nid, { detach: true });
          }
        } else if (/^\d+$/.test(targetId)) {
          const numericId = BigInt(targetId);
          const existing = await txn.getNode(numericId);
          if (existing && existing.labels.includes(this.label)) {
            await txn.deleteNode(numericId, { detach: true });
          }
        }
      }
    });
  }

  /** Return a `@langchain/core` `BaseRetriever`-compatible retriever over this store. */
  asRetriever(
    kOrFields?: number | { k?: number; filter?: Record<string, PropertyValue> }
  ): LatticeVectorStoreRetriever {
    if (typeof kOrFields === 'number') {
      return new LatticeVectorStoreRetriever(this, { k: kOrFields });
    }
    return new LatticeVectorStoreRetriever(this, kOrFields ?? {});
  }

  /** Construct and populate a `LatticeVectorStore` from raw texts. */
  static async fromTexts(
    texts: string[],
    metadatas: Record<string, unknown>[] | Record<string, unknown>,
    embeddings?: LatticeLangChainEmbedder,
    dbConfig: LatticeVectorStoreFromConfig = {}
  ): Promise<LatticeVectorStore> {
    let targetDb = dbConfig.db;
    if (!targetDb) {
      targetDb = new Database(dbConfig.dbPath ?? ':memory:', { create: true });
      await targetDb.open();
    }
    const store = new LatticeVectorStore(targetDb, {
      ...dbConfig,
      embeddings: embeddings ?? dbConfig.embeddings,
    });
    await store.addTexts(texts, metadatas);
    return store;
  }

  /** Construct and populate a `LatticeVectorStore` from `Document` objects. */
  static async fromDocuments(
    docs: LangChainDocument[],
    embeddings?: LatticeLangChainEmbedder,
    dbConfig: LatticeVectorStoreFromConfig = {}
  ): Promise<LatticeVectorStore> {
    let targetDb = dbConfig.db;
    if (!targetDb) {
      targetDb = new Database(dbConfig.dbPath ?? ':memory:', { create: true });
      await targetDb.open();
    }
    const store = new LatticeVectorStore(targetDb, {
      ...dbConfig,
      embeddings: embeddings ?? dbConfig.embeddings,
    });
    await store.addDocuments(docs);
    return store;
  }
}

export interface LatticeGraphRAGRetrieverOptions extends Omit<ContextOptions, 'query'> {
  /** Preferred node property used as `pageContent` (default: `'text'`). */
  textProperty?: string;
  /** Optional `@langchain/core` `Embeddings`, `LocalEmbedder`, `EmbeddingClient`, or callable. */
  embedder?: LatticeLangChainEmbedder;
  /** Prepend a rendered subgraph context `Document` alongside individual node documents. */
  includeRenderedContext?: boolean;
  /** Output mode (`'nodes'` | `'subgraph'` | `'both'`, default: `'nodes'`). */
  mode?: 'nodes' | 'subgraph' | 'both';
}

/**
 * `@langchain/core` `BaseRetriever`-compatible GraphRAG retriever fusing BM25, HNSW vector
 * search, Personalized PageRank, temporal `AS OF` / window filters, and optional GGUF reranking.
 */
export class LatticeGraphRAGRetriever {
  readonly lc_namespace = ['langchain', 'retrievers', 'latticedb_graphrag'];
  readonly db: Database;
  private readonly options: LatticeGraphRAGRetrieverOptions;

  constructor(db: Database, options: LatticeGraphRAGRetrieverOptions = {}) {
    this.db = db;
    this.options = options;
  }

  async retrieveContext(query: string): Promise<ContextResult> {
    const textProp = this.options.textProperty ?? 'text';
    const qvec =
      this.options.queryVector !== undefined
        ? this.options.queryVector
        : this.options.embedder
          ? await embedSingleText(this.options.embedder, query)
          : undefined;

    return this.db.retrieveContext({
      ...this.options,
      query,
      queryVector: qvec,
      rerankProperty:
        this.options.rerankProperty ?? (this.options.useLocalRerank ? textProp : undefined),
    });
  }

  async _getRelevantDocuments(
    query: string,
    _runManager?: unknown
  ): Promise<LangChainDocument[]> {
    const textProp = this.options.textProperty ?? 'text';
    const effectiveMode =
      this.options.mode ?? (this.options.includeRenderedContext ? 'both' : 'nodes');
    const ctx = await this.retrieveContext(query);
    const docs: LangChainDocument[] = [];

    if (
      (effectiveMode === 'subgraph' || effectiveMode === 'both') &&
      (ctx.text.trim().length > 0 || ctx.nodes.length > 0)
    ) {
      docs.push({
        id: 'subgraph_context',
        pageContent: ctx.text,
        metadata: {
          kind: 'subgraph_context',
          estimatedTokens: ctx.estimatedTokens,
          truncated: ctx.truncated,
          nodeCount: ctx.nodes.length,
          edgeCount: ctx.edges.length,
          nodeIds: ctx.nodes.map((n) => serializeLatticeJson(n.id)),
        },
      });
    }

    if (effectiveMode === 'nodes' || effectiveMode === 'both') {
      for (const node of ctx.nodes) {
        const props = node.properties;
        let pageContent = '';
        for (const key of [
          textProp,
          'text',
          'content',
          'body',
          'summary',
          'signature',
          'title',
          'name',
        ]) {
          const val = props[key];
          if (typeof val === 'string' && val.trim().length > 0) {
            pageContent = val.trim();
            break;
          }
        }
        if (!pageContent) {
          pageContent = JSON.stringify(serializeLatticeJson(props));
        }

        const relationships = ctx.edges
          .filter((e) => e.sourceId === node.id || e.targetId === node.id)
          .map((e) => ({
            id: serializeLatticeJson(e.id),
            sourceId: serializeLatticeJson(e.sourceId),
            targetId: serializeLatticeJson(e.targetId),
            type: e.type,
          }));

        const cleanProps: Record<string, unknown> = {};
        for (const [k, v] of Object.entries(props)) {
          if (!(v instanceof Float32Array)) {
            cleanProps[k] = serializeLatticeJson(v);
          }
        }

        docs.push({
          id: node.id.toString(),
          pageContent,
          metadata: {
            ...cleanProps,
            nodeId: serializeLatticeJson(node.id),
            labels: node.labels,
            score: node.score,
            hop: node.hop,
            isSeed: node.isSeed,
            ...(relationships.length > 0 ? { relationships } : {}),
          },
        });
      }
    }

    return docs;
  }

  async getRelevantDocuments(query: string): Promise<LangChainDocument[]> {
    return this._getRelevantDocuments(query);
  }

  async invoke(
    input: string | { query: string },
    _options?: unknown
  ): Promise<LangChainDocument[]> {
    const query = typeof input === 'string' ? input : String(input.query ?? '');
    return this._getRelevantDocuments(query);
  }
}

/**
 * Lightweight `@langchain/core/messages` `BaseMessage`-compatible message object.
 */
export class SimpleLangChainMessage {
  readonly role: string;
  readonly content: string;
  readonly additional_kwargs: Record<string, unknown>;
  readonly response_metadata: Record<string, unknown>;
  readonly id?: string;

  constructor(
    role: string,
    content: string,
    additionalKwargs: Record<string, unknown> = {},
    id?: string
  ) {
    this.role = role;
    this.content = content;
    this.additional_kwargs = additionalKwargs;
    this.response_metadata = {};
    this.id = id;
  }

  get type(): string {
    const lowered = this.role.toLowerCase();
    if (lowered === 'user' || lowered === 'human') {
      return 'human';
    }
    if (lowered === 'assistant' || lowered === 'ai') {
      return 'ai';
    }
    return lowered;
  }

  _getType(): string {
    return this.type;
  }
}

export interface LangChainMessageLike {
  content: unknown;
  role?: string;
  type?: string;
  additional_kwargs?: Record<string, unknown>;
  _getType?: () => string;
}

function normalizeMessageRole(rawRole: string): string {
  const lowered = rawRole.trim().toLowerCase();
  if (lowered === 'human' || lowered === 'user') {
    return 'user';
  }
  if (lowered === 'ai' || lowered === 'assistant') {
    return 'assistant';
  }
  return lowered || 'user';
}

/**
 * `@langchain/core` `BaseChatMessageHistory`-compatible persistent chat memory backed by
 * {@link LatticeChatMemory}, supporting temporal `AS OF` history and GraphRAG `recall()`.
 */
export class LatticeChatMessageHistory {
  readonly lc_namespace = ['langchain', 'stores', 'message', 'latticedb'];
  readonly memory: LatticeChatMemory;

  constructor(
    db: Database,
    options: LatticeChatMemoryOptions & { memory?: LatticeChatMemory } = {}
  ) {
    if (options.memory) {
      this.memory = options.memory;
    } else {
      // Lazy local require avoids circular value initialization with ./index
      // eslint-disable-next-line @typescript-eslint/no-var-requires
      const { LatticeChatMemory: ChatMemCls } = require('./index') as {
        LatticeChatMemory: new (db: Database, opts?: LatticeChatMemoryOptions) => LatticeChatMemory;
      };
      this.memory = new ChatMemCls(db, options);
    }
  }

  get sessionId(): string {
    return this.memory.sessionId;
  }

  private toLangChainMessages(
    turns: Array<{
      nodeId: bigint;
      sessionId: string;
      role: string;
      content: string;
      turnIndex: number;
      timestampMs: number;
    }>
  ): SimpleLangChainMessage[] {
    return turns.map(
      (t) =>
        new SimpleLangChainMessage(
          t.role,
          t.content,
          {
            nodeId: serializeLatticeJson(t.nodeId),
            sessionId: t.sessionId,
            turnIndex: t.turnIndex,
            timestampMs: t.timestampMs,
          },
          t.nodeId.toString()
        )
    );
  }

  /** Return all messages in chronological order. */
  async getMessages(): Promise<SimpleLangChainMessage[]> {
    const turns = await this.memory.getMessages();
    return this.toLangChainMessages(turns);
  }

  /** Return point-in-time messages valid `AS OF` `asOfMs`. */
  async getMessagesAsOf(
    asOfMs: number,
    options: { limit?: number } = {}
  ): Promise<SimpleLangChainMessage[]> {
    const turns = await this.memory.getMessages({ asOfMs, limit: options.limit });
    return this.toLangChainMessages(turns);
  }

  /** Append a `BaseMessage` or message-like object to persistent chat history. */
  async addMessage(message: LangChainMessageLike): Promise<void> {
    const rawType =
      typeof message._getType === 'function'
        ? message._getType()
        : (message.role ?? message.type ?? 'user');
    const content =
      typeof message.content === 'string'
        ? message.content
        : JSON.stringify(message.content ?? '');
    const extra = message.additional_kwargs ?? {};
    const entities = Array.isArray(extra.entities)
      ? extra.entities.map((e) => String(e))
      : [];
    const timestampMs =
      typeof extra.timestampMs === 'number'
        ? extra.timestampMs
        : typeof extra.timestamp_ms === 'number'
          ? extra.timestamp_ms
          : undefined;

    await this.memory.addMessage({
      role: normalizeMessageRole(rawType),
      content,
      entities,
      timestampMs,
    });
  }

  /** Append an ordered batch of messages. */
  async addMessages(messages: LangChainMessageLike[]): Promise<void> {
    for (const msg of messages) {
      await this.addMessage(msg);
    }
  }

  /** Append a human/user message turn. */
  async addUserMessage(
    message: string,
    options: { entities?: string[]; timestampMs?: number } = {}
  ): Promise<void> {
    await this.memory.addMessage({
      role: 'user',
      content: message,
      entities: options.entities,
      timestampMs: options.timestampMs,
    });
  }

  /** Append an AI/assistant message turn (`@langchain/core` `BaseChatMessageHistory` signature). */
  async addAIMessage(
    message: string,
    options: { entities?: string[]; timestampMs?: number } = {}
  ): Promise<void> {
    await this.memory.addMessage({
      role: 'assistant',
      content: message,
      entities: options.entities,
      timestampMs: options.timestampMs,
    });
  }

  /** Alias matching `@langchain/core` `addAIChatMessage`. */
  async addAIChatMessage(message: string): Promise<void> {
    await this.addAIMessage(message);
  }

  /** Retrieve relevant historical turns and linked entities via GraphRAG PPR. */
  async recall(
    query: string,
    options: Omit<ContextOptions, 'query'> = {}
  ): Promise<ContextResult> {
    return this.memory.recall(query, options);
  }

  /** Delete all turns in this session. */
  async clear(): Promise<void> {
    await this.memory.clear();
  }
}
