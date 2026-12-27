/**
 * Zero-dependency agent memory toolkits, speculative CoW branching, and 3-way snapshot sync.
 */

import { EmbedFunction } from './auto_embed';
import { Database, deserialize } from './database';
import { EmbeddingClient, LocalEmbedder } from './embedding';
import { LatticeError, LatticeErrorCode } from './ffi';
import {
  BatchEdgeSpec,
  ContextOptions,
  ContextResult,
  EntityMatchKind,
  GraphDiff,
  MergeStats,
  PropertyValue,
} from './types';

export type ToolkitEmbedder = EmbedFunction | EmbeddingClient | LocalEmbedder;

export interface AgentMemoryToolkitOptions {
  /** Label applied to memory nodes (default: `'Memory'`). */
  memoryLabel?: string;
  /** Label applied to canonical entity nodes (default: `'Entity'`). */
  entityLabel?: string;
  /** Property storing memory text (default: `'text'`). */
  textProperty?: string;
  /** Scoped vector property on memory nodes (default: `'embedding'`). */
  vectorProperty?: string;
  /** Optional local or HTTP embedder for semantic vector seeding. */
  embedder?: ToolkitEmbedder;
  /** Vector dimensionality (auto-detected on first embed or inherited from `LocalEmbedder`). */
  vectorDimensions?: number;
}

export interface RememberOptions {
  /** Memory text to store. */
  text: string;
  /** Mentioned entity surface forms resolved & linked via `:MENTIONS` edges. */
  entities?: string[];
  /** Memory category (default: `'fact'`). */
  kind?: string;
  /** Numeric importance score (default: `1.0`). */
  importance?: number;
  /** Additional properties attached to the memory node. */
  properties?: Record<string, PropertyValue | undefined>;
  /** Explicit epoch timestamp in ms (`valid_from`, default: `Date.now()`). */
  timestampMs?: number;
}

export interface LinkEntitiesOptions {
  source: string;
  relation: string;
  target: string;
  label?: string;
  properties?: Record<string, PropertyValue | undefined>;
}

export interface AgentToolDefinition {
  type: 'function';
  function: {
    name: string;
    description: string;
    parameters: Record<string, unknown>;
  };
}

function serializeJsonValue(val: unknown): unknown {
  if (typeof val === 'bigint') {
    const asNum = Number(val);
    return Number.isSafeInteger(asNum) ? asNum : val.toString();
  }
  if (val instanceof Float32Array) {
    return Array.from(val);
  }
  if (val instanceof Uint8Array) {
    return Array.from(val);
  }
  if (Array.isArray(val)) {
    return val.map((item) => serializeJsonValue(item));
  }
  if (typeof val === 'object' && val !== null) {
    const out: Record<string, unknown> = {};
    for (const [k, v] of Object.entries(val)) {
      out[k] = serializeJsonValue(v);
    }
    return out;
  }
  return val;
}

/**
 * Framework-agnostic agent memory & knowledge-graph toolkit compatible with
 * Vercel AI SDK, OpenAI, Anthropic, and custom tool-calling agent loops.
 */
export class AgentMemoryToolkit {
  readonly db: Database;
  private readonly memoryLabel: string;
  private readonly entityLabel: string;
  private readonly textProperty: string;
  private readonly vectorProperty: string;
  private readonly embedder: ToolkitEmbedder | undefined;
  private vectorDimensions: number | undefined;
  private schemaReady = false;

  constructor(db: Database, options: AgentMemoryToolkitOptions = {}) {
    this.db = db;
    this.memoryLabel = options.memoryLabel ?? 'Memory';
    this.entityLabel = options.entityLabel ?? 'Entity';
    this.textProperty = options.textProperty ?? 'text';
    this.vectorProperty = options.vectorProperty ?? 'embedding';
    this.embedder = options.embedder;
    this.vectorDimensions =
      options.vectorDimensions ??
      (options.embedder instanceof LocalEmbedder ? options.embedder.dimensions : undefined);
  }

  /** Idempotently declare FTS, property, and optional vector indexes. */
  async ensureSchema(): Promise<void> {
    if (this.schemaReady) {
      return;
    }

    const ignoreExists = async (fn: () => Promise<void>): Promise<void> => {
      try {
        await fn();
      } catch (err) {
        if (!(err instanceof LatticeError) || err.code !== LatticeErrorCode.AlreadyExists) {
          throw err;
        }
      }
    };

    await ignoreExists(() => this.db.createNodePropertyIndex(this.entityLabel, 'name'));
    if (!(await this.db.hasNodeFtsIndex(this.entityLabel, 'name'))) {
      await ignoreExists(() => this.db.createNodeFtsIndex(this.entityLabel, 'name'));
    }
    if (!(await this.db.hasNodeFtsIndex(this.memoryLabel, this.textProperty))) {
      await ignoreExists(() => this.db.createNodeFtsIndex(this.memoryLabel, this.textProperty));
    }
    if (this.embedder && this.vectorDimensions !== undefined) {
      const hasVec = await this.db.hasNodeVectorIndex(this.memoryLabel, this.vectorProperty);
      if (!hasVec) {
        await ignoreExists(() =>
          this.db.createNodeVectorIndex(
            this.memoryLabel,
            this.vectorProperty,
            this.vectorDimensions!
          )
        );
      }
    }
    this.schemaReady = true;
  }

  private async embedText(text: string): Promise<Float32Array | undefined> {
    if (!this.embedder) {
      return undefined;
    }
    let raw: Float32Array | number[];
    if (this.embedder instanceof EmbeddingClient) {
      raw = this.embedder.embed(text);
    } else if (this.embedder instanceof LocalEmbedder) {
      raw = await this.embedder.embed(text);
    } else {
      raw = await this.embedder(text);
    }
    const vec = raw instanceof Float32Array ? raw : new Float32Array(raw);
    if (this.vectorDimensions === undefined) {
      this.vectorDimensions = vec.length;
      if (!(await this.db.hasNodeVectorIndex(this.memoryLabel, this.vectorProperty))) {
        await this.db.createNodeVectorIndex(this.memoryLabel, this.vectorProperty, vec.length);
      }
    }
    return vec;
  }

  /** Store a memory, embed it if configured, and link deduplicated entity mentions. */
  async remember(options: RememberOptions): Promise<bigint> {
    await this.ensureSchema();
    const vec = await this.embedText(options.text);
    const nowMs = options.timestampMs ?? Date.now();

    const nodeProps: Record<string, PropertyValue | undefined> = {
      ...(options.properties ?? {}),
      [this.textProperty]: options.text,
      kind: options.kind ?? 'fact',
      importance: options.importance ?? 1.0,
      valid_from: nowMs,
    };

    return this.db.write(async (txn) => {
      const ids = await txn.batchInsertNodes([
        { labels: [this.memoryLabel], properties: nodeProps },
      ]);
      const memId = ids[0];
      if (memId === undefined) {
        throw new Error('batchInsertNodes failed to return memory node ID');
      }
      if (vec !== undefined) {
        await txn.setVector(memId, this.vectorProperty, vec);
      }

      const edgeSpecs: BatchEdgeSpec[] = [];
      const seen = new Set<bigint>();
      for (const rawName of options.entities ?? []) {
        const clean = rawName.trim();
        if (!clean) {
          continue;
        }
        const resolved = await txn.resolveEntity({
          label: this.entityLabel,
          name: clean,
          createIfMissing: true,
        });
        if (!seen.has(resolved.nodeId)) {
          seen.add(resolved.nodeId);
          edgeSpecs.push({
            sourceId: memId,
            targetId: resolved.nodeId,
            type: 'MENTIONS',
          });
        }
      }
      if (edgeSpecs.length > 0) {
        await txn.batchInsertEdges(edgeSpecs);
      }
      return memId;
    });
  }

  /** Resolve `source` and `target` entities and connect them with a typed edge. */
  async linkEntities(options: LinkEntitiesOptions): Promise<bigint> {
    await this.ensureSchema();
    const label = options.label ?? this.entityLabel;
    return this.db.write(async (txn) => {
      const src = await txn.resolveEntity({ label, name: options.source, createIfMissing: true });
      const dst = await txn.resolveEntity({ label, name: options.target, createIfMissing: true });
      const eids = await txn.batchInsertEdges([
        {
          sourceId: src.nodeId,
          targetId: dst.nodeId,
          type: options.relation,
          properties: options.properties,
        },
      ]);
      const eid = eids[0];
      if (eid === undefined) {
        throw new Error('batchInsertEdges failed to return edge ID');
      }
      return eid;
    });
  }

  /** Resolve or create an entity node in the knowledge graph. */
  async resolveEntity(
    name: string,
    options: { label?: string; createIfMissing?: boolean } = {}
  ): Promise<{
    found: boolean;
    created: boolean;
    nodeId: bigint;
    matchKind: EntityMatchKind;
    confidence: number;
  }> {
    await this.ensureSchema();
    const label = options.label ?? this.entityLabel;
    const createIfMissing = options.createIfMissing ?? true;
    if (createIfMissing) {
      return this.db.write((txn) => txn.resolveEntity({ label, name, createIfMissing: true }));
    }
    return this.db.read((txn) =>
      txn.resolveEntity({ label, name, createIfMissing: false, recordAlias: false })
    );
  }

  /** Retrieve hybrid GraphRAG context ranked by BM25, vectors, PPR, recency, and importance. */
  async recall(
    query: string,
    options: Omit<ContextOptions, 'query'> = {}
  ): Promise<ContextResult> {
    await this.ensureSchema();
    const vec = options.queryVector
      ? options.queryVector instanceof Float32Array
        ? options.queryVector
        : new Float32Array(options.queryVector)
      : await this.embedText(query);
    const hasVec =
      vec !== undefined && (await this.db.hasNodeVectorIndex(this.memoryLabel, this.vectorProperty));
    const importanceWeight = options.importanceWeight ?? 0.25;

    return this.db.retrieveContext({
      ...options,
      query,
      queryVector: hasVec ? vec : undefined,
      vectorLabel: hasVec ? (options.vectorLabel ?? this.memoryLabel) : options.vectorLabel,
      vectorProperty: hasVec
        ? (options.vectorProperty ?? this.vectorProperty)
        : options.vectorProperty,
      importanceProperty:
        options.importanceProperty ?? (importanceWeight > 0 ? 'importance' : undefined),
      importanceWeight,
      activeOnly: options.activeOnly ?? true,
    });
  }

  /** Create an instant Copy-on-Write speculative branch of this memory toolkit. */
  async fork(): Promise<AgentMemoryToolkit> {
    await this.ensureSchema();
    const forkedDb = await this.db.fork();
    const child = new AgentMemoryToolkit(forkedDb, {
      memoryLabel: this.memoryLabel,
      entityLabel: this.entityLabel,
      textProperty: this.textProperty,
      vectorProperty: this.vectorProperty,
      embedder: this.embedder,
      vectorDimensions: this.vectorDimensions,
    });
    child.schemaReady = true;
    return child;
  }

  /** Compute the structured graph delta of this toolkit relative to `base`. */
  async diff(base: AgentMemoryToolkit): Promise<GraphDiff> {
    return this.db.diff(base.db);
  }

  /** Atomically merge committed mutations from `branch` into this toolkit. */
  async merge(branch: AgentMemoryToolkit): Promise<MergeStats> {
    return this.db.mergeFork(branch.db);
  }

  /** Ready-to-use OpenAI / Vercel AI SDK compatible JSON-Schema tool definitions. */
  get tools(): AgentToolDefinition[] {
    return [
      {
        type: 'function',
        function: {
          name: 'lattice_remember',
          description:
            'Store a fact, observation, or preference in LatticeDB and link deduplicated entities.',
          parameters: {
            type: 'object',
            properties: {
              text: { type: 'string', description: 'Memory text to persist.' },
              entities: {
                type: 'array',
                items: { type: 'string' },
                description: 'Entity names mentioned in this memory.',
              },
              kind: { type: 'string', description: 'Memory category (e.g. fact, preference).' },
              importance: { type: 'number', description: 'Numeric importance score (default 1.0).' },
            },
            required: ['text'],
          },
        },
      },
      {
        type: 'function',
        function: {
          name: 'lattice_recall',
          description:
            'Retrieve token-budgeted GraphRAG context fusing BM25, vectors, Personalized PageRank, recency decay, and importance.',
          parameters: {
            type: 'object',
            properties: {
              query: { type: 'string', description: 'Search query.' },
              maxTokens: { type: 'integer', description: 'Token budget.' },
              recencyHalfLifeMs: {
                type: 'integer',
                description: 'Optional Ebbinghaus half-life in milliseconds.',
              },
            },
            required: ['query'],
          },
        },
      },
      {
        type: 'function',
        function: {
          name: 'lattice_link_entities',
          description: 'Resolve two entities and connect them with a typed edge.',
          parameters: {
            type: 'object',
            properties: {
              source: { type: 'string' },
              relation: { type: 'string' },
              target: { type: 'string' },
            },
            required: ['source', 'relation', 'target'],
          },
        },
      },
      {
        type: 'function',
        function: {
          name: 'lattice_resolve_entity',
          description: 'Resolve an entity surface form against canonical nodes.',
          parameters: {
            type: 'object',
            properties: {
              name: { type: 'string' },
              label: { type: 'string' },
              createIfMissing: { type: 'boolean' },
            },
            required: ['name'],
          },
        },
      },
      {
        type: 'function',
        function: {
          name: 'lattice_query',
          description: 'Execute a read or write Cypher query against LatticeDB.',
          parameters: {
            type: 'object',
            properties: {
              cypher: { type: 'string' },
            },
            required: ['cypher'],
          },
        },
      },
    ];
  }

  /** Execute one of {@link tools} and return a JSON-serializable object. */
  async executeTool(
    name: string,
    rawArgs: string | Record<string, unknown>
  ): Promise<Record<string, unknown>> {
    const parsed: Record<string, unknown> =
      typeof rawArgs === 'string'
        ? rawArgs.trim().length > 0
          ? (JSON.parse(rawArgs) as Record<string, unknown>)
          : {}
        : rawArgs;

    if (name === 'lattice_remember') {
      const entitiesRaw = parsed.entities;
      const entities = Array.isArray(entitiesRaw) ? entitiesRaw.map((e) => String(e)) : [];
      const memId = await this.remember({
        text: String(parsed.text ?? ''),
        entities,
        kind: parsed.kind !== undefined ? String(parsed.kind) : 'fact',
        importance: parsed.importance !== undefined ? Number(parsed.importance) : 1.0,
      });
      return { memoryId: serializeJsonValue(memId) };
    }

    if (name === 'lattice_recall') {
      const ctx = await this.recall(String(parsed.query ?? ''), {
        maxTokens: parsed.maxTokens !== undefined ? Number(parsed.maxTokens) : 2000,
        recencyHalfLifeMs:
          parsed.recencyHalfLifeMs !== undefined ? Number(parsed.recencyHalfLifeMs) : 0,
      });
      return {
        text: ctx.text,
        estimatedTokens: ctx.estimatedTokens,
        truncated: ctx.truncated,
        nodeCount: ctx.nodes.length,
        edgeCount: ctx.edges.length,
      };
    }

    if (name === 'lattice_link_entities') {
      const edgeId = await this.linkEntities({
        source: String(parsed.source ?? ''),
        relation: String(parsed.relation ?? ''),
        target: String(parsed.target ?? ''),
      });
      return { edgeId: serializeJsonValue(edgeId) };
    }

    if (name === 'lattice_resolve_entity') {
      const res = await this.resolveEntity(String(parsed.name ?? ''), {
        label: parsed.label !== undefined ? String(parsed.label) : undefined,
        createIfMissing:
          parsed.createIfMissing !== undefined ? Boolean(parsed.createIfMissing) : true,
      });
      return serializeJsonValue(res) as Record<string, unknown>;
    }

    if (name === 'lattice_query') {
      const result = await this.db.query(String(parsed.cypher ?? ''));
      return { rows: serializeJsonValue(result.rows) };
    }

    throw new Error(`Unknown LatticeDB agent tool: ${name}`);
  }
}

/** Create and schema-initialize an {@link AgentMemoryToolkit} over `db`. */
export async function createAgentMemoryToolkit(
  db: Database,
  options: AgentMemoryToolkitOptions = {}
): Promise<AgentMemoryToolkit> {
  const toolkit = new AgentMemoryToolkit(db, options);
  await toolkit.ensureSchema();
  return toolkit;
}

/**
 * Zero-copy 3-way Copy-on-Write snapshot session for S3/R2/GCS/file object stores.
 */
export class SnapshotSession {
  private baseDb: Database;
  private workingDb: Database;

  private constructor(baseDb: Database, workingDb: Database) {
    this.baseDb = baseDb;
    this.workingDb = workingDb;
  }

  /** Open a CoW snapshot session from serialized `.ltdb` bytes (or empty if omitted). */
  static async fromBytes(initialBytes?: Uint8Array | null): Promise<SnapshotSession> {
    let base: Database;
    if (!initialBytes || initialBytes.byteLength === 0) {
      base = new Database(':memory:');
      await base.open();
    } else {
      base = deserialize(initialBytes, {}, false);
    }
    const working = await base.fork();
    return new SnapshotSession(base, working);
  }

  /** Ancestor snapshot database handle. */
  get base(): Database {
    return this.baseDb;
  }

  /** Writable Copy-on-Write working fork. */
  get db(): Database {
    return this.workingDb;
  }

  /** Compute the structured graph delta of local changes relative to `base`. */
  async diff(): Promise<GraphDiff> {
    return this.workingDb.diff(this.baseDb);
  }

  /** Rebase local working mutations onto `latestRemoteBytes` via 3-way `mergeFork`. */
  async rebase(latestRemoteBytes: Uint8Array): Promise<MergeStats> {
    const remoteDb = deserialize(latestRemoteBytes, {}, false);
    let newWorking: Database;
    let stats: MergeStats;
    try {
      stats = await remoteDb.mergeFork(this.workingDb);
      newWorking = await remoteDb.fork();
    } catch (err) {
      await remoteDb.close();
      throw err;
    }

    const oldWorking = this.workingDb;
    const oldBase = this.baseDb;
    this.baseDb = remoteDb;
    this.workingDb = newWorking;
    await oldWorking.close();
    await oldBase.close();
    return stats;
  }

  /** Serialize the working database to a complete `.ltdb` byte image. */
  exportBytes(): Uint8Array {
    return this.workingDb.serialize();
  }

  /** Close both working and base database handles. */
  async close(): Promise<void> {
    if (this.workingDb.isOpen()) {
      await this.workingDb.close();
    }
    if (this.baseDb.isOpen()) {
      await this.baseDb.close();
    }
  }
}

export interface SyncSnapshotOptions<T> {
  /** Fetch `(bytes | null, versionTokenOrEtag)` from remote storage. */
  pull: () => Promise<{ bytes: Uint8Array | null; version: string }>;
  /** Conditional upload (`If-Match: expectedVersion`); returns `true` on success, `false` on conflict. */
  push: (bytes: Uint8Array, expectedVersion: string) => Promise<boolean>;
  /** Apply mutations to the writable Copy-on-Write `Database` fork. */
  mutate: (db: Database) => Promise<T>;
  /** Maximum CAS conflict rebase retries after the initial upload attempt (default: 5). */
  maxRetries?: number;
}

/**
 * Run `mutate(db)` against a pulled snapshot and push with automatic 3-way CoW rebase on CAS conflict.
 */
export async function syncSnapshot<T>(
  options: SyncSnapshotOptions<T>
): Promise<{ result: T; rebases: number }> {
  const maxRetries = options.maxRetries ?? 5;
  if (maxRetries < 0) {
    throw new Error('maxRetries must be non-negative');
  }

  const initial = await options.pull();
  let token = initial.version;
  const session = await SnapshotSession.fromBytes(initial.bytes);
  try {
    const result = await options.mutate(session.db);
    let rebases = 0;
    for (;;) {
      const payload = session.exportBytes();
      const accepted = await options.push(payload, token);
      if (accepted) {
        return { result, rebases };
      }
      if (rebases >= maxRetries) {
        throw new Error(
          `syncSnapshot exceeded maxRetries=${maxRetries} due to concurrent remote updates`
        );
      }
      const latest = await options.pull();
      if (latest.bytes && latest.bytes.byteLength > 0) {
        await session.rebase(latest.bytes);
      }
      token = latest.version;
      rebases++;
    }
  } finally {
    await session.close();
  }
}

// ============================================================================
// Drop-in Framework Adapters (Vercel AI SDK, LangChain.js, Chat Memory)
// ============================================================================

export interface VercelAiToolEntry {
  description: string;
  /** JSON Schema accepted by Vercel AI SDK `jsonSchema()`, OpenAI, and MCP. */
  parameters: Record<string, unknown>;
  /** Alias matching Vercel AI SDK v4/v5 `inputSchema`. */
  inputSchema: Record<string, unknown>;
  execute: (args: Record<string, unknown>) => Promise<Record<string, unknown>>;
}

/**
 * Build a ready-to-use tool map for Vercel AI SDK (`generateText` / `streamText`),
 * LangGraph.js, or custom agent tool loops without hard third-party dependencies.
 */
export async function createVercelAiTools(
  dbOrToolkit: Database | AgentMemoryToolkit,
  options: AgentMemoryToolkitOptions = {}
): Promise<Record<string, VercelAiToolEntry>> {
  const toolkit =
    dbOrToolkit instanceof AgentMemoryToolkit
      ? dbOrToolkit
      : await createAgentMemoryToolkit(dbOrToolkit, options);
  await toolkit.ensureSchema();

  const out: Record<string, VercelAiToolEntry> = {};
  for (const def of toolkit.tools) {
    const fnName = def.function.name;
    out[fnName] = {
      description: def.function.description,
      parameters: def.function.parameters,
      inputSchema: def.function.parameters,
      execute: async (args: Record<string, unknown>) => toolkit.executeTool(fnName, args),
    };
  }

  const indexSchema: Record<string, unknown> = {
    type: 'object',
    properties: {
      dir: { type: 'string', description: 'Local directory path to index into LatticeDB.' },
      useHashEmbed: {
        type: 'boolean',
        description: 'Populate Section(embedding) with deterministic hash embeddings.',
      },
      useLocalEmbed: {
        type: 'boolean',
        description: 'Populate Section(embedding) with native GGUF embeddings.',
      },
      embedModel: {
        type: 'string',
        description: 'Optional GGUF model alias or path.',
      },
    },
    required: ['dir'],
  };
  out.lattice_index_directory = {
    description:
      'Incrementally index a local codebase or Markdown vault into LatticeDB (:Document, :Section, :Symbol).',
    parameters: indexSchema,
    inputSchema: indexSchema,
    execute: async (args: Record<string, unknown>) => {
      const stats = await toolkit.db.indexDirectory(String(args.dir ?? ''), {
        useHashEmbed: Boolean(args.useHashEmbed),
        useLocalEmbed: Boolean(args.useLocalEmbed),
        embedModel: args.embedModel !== undefined ? String(args.embedModel) : undefined,
      });
      return serializeJsonValue(stats) as Record<string, unknown>;
    },
  };

  return out;
}

export interface RetrievedDocument {
  pageContent: string;
  metadata: Record<string, unknown>;
  id: string;
}

export interface LatticeRetrieverOptions extends Omit<ContextOptions, 'query'> {
  /** Preferred property used as `pageContent` (default: `'text'`). */
  textProperty?: string;
  /** Optional local or HTTP embedder for semantic vector queries. */
  embedder?: ToolkitEmbedder;
}

/**
 * LangChain.js (`Runnable` / `BaseRetriever`) compatible GraphRAG retriever
 * fusing BM25, HNSW vector search, Personalized PageRank, and optional GGUF reranking.
 */
export class LatticeRetriever {
  readonly db: Database;
  private readonly options: LatticeRetrieverOptions;

  constructor(db: Database, options: LatticeRetrieverOptions = {}) {
    this.db = db;
    this.options = options;
  }

  private async embedQuery(query: string): Promise<Float32Array | undefined> {
    const emb = this.options.embedder;
    if (!emb) {
      return undefined;
    }
    const raw =
      emb instanceof EmbeddingClient
        ? emb.embed(query)
        : emb instanceof LocalEmbedder
          ? await emb.embed(query)
          : await emb(query);
    return raw instanceof Float32Array ? raw : new Float32Array(raw);
  }

  async getRelevantDocuments(query: string): Promise<RetrievedDocument[]> {
    const textProp = this.options.textProperty ?? 'text';
    const qvec =
      this.options.queryVector !== undefined
        ? this.options.queryVector
        : await this.embedQuery(query);

    const ctx = await this.db.retrieveContext({
      ...this.options,
      query,
      queryVector: qvec,
      rerankProperty:
        this.options.rerankProperty ?? (this.options.useLocalRerank ? textProp : undefined),
    });

    return ctx.nodes.map((node) => {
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
        const v = props[key];
        if (typeof v === 'string' && v.trim().length > 0) {
          pageContent = v.trim();
          break;
        }
      }
      if (!pageContent) {
        pageContent = JSON.stringify(serializeJsonValue(props));
      }

      const relationships = ctx.edges
        .filter((e) => e.sourceId === node.id || e.targetId === node.id)
        .map((e) => ({
          id: serializeJsonValue(e.id),
          sourceId: serializeJsonValue(e.sourceId),
          targetId: serializeJsonValue(e.targetId),
          type: e.type,
        }));

      const cleanProps: Record<string, unknown> = {};
      for (const [k, v] of Object.entries(props)) {
        if (!(v instanceof Float32Array)) {
          cleanProps[k] = serializeJsonValue(v);
        }
      }

      return {
        id: node.id.toString(),
        pageContent,
        metadata: {
          ...cleanProps,
          nodeId: serializeJsonValue(node.id),
          labels: node.labels,
          score: node.score,
          hop: node.hop,
          isSeed: node.isSeed,
          ...(relationships.length > 0 ? { relationships } : {}),
        },
      };
    });
  }

  /** LangChain.js `Runnable.invoke` entrypoint. */
  async invoke(input: string | { query: string }): Promise<RetrievedDocument[]> {
    const query = typeof input === 'string' ? input : String(input.query ?? '');
    return this.getRelevantDocuments(query);
  }
}

export interface ChatMessage {
  nodeId: bigint;
  sessionId: string;
  role: string;
  content: string;
  turnIndex: number;
  timestampMs: number;
}

export interface LatticeChatMemoryOptions {
  sessionId?: string;
  entityLabel?: string;
  embedder?: ToolkitEmbedder;
  vectorDimensions?: number;
}

export interface AddChatMessageOptions {
  role: string;
  content: string;
  entities?: string[];
  importance?: number;
  properties?: Record<string, PropertyValue | undefined>;
  timestampMs?: number;
}

/**
 * Graph-native persistent conversational memory storing ordered turns,
 * deduplicated entity mentions, and temporal validity (`AS OF` point-in-time history).
 */
export class LatticeChatMemory {
  readonly db: Database;
  readonly sessionId: string;
  private readonly entityLabel: string;
  private readonly embedder: ToolkitEmbedder | undefined;
  private vectorDimensions: number | undefined;
  private schemaReady = false;

  constructor(db: Database, options: LatticeChatMemoryOptions = {}) {
    this.db = db;
    this.sessionId = options.sessionId ?? 'default';
    this.entityLabel = options.entityLabel ?? 'Entity';
    this.embedder = options.embedder;
    this.vectorDimensions =
      options.vectorDimensions ??
      (options.embedder instanceof LocalEmbedder ? options.embedder.dimensions : undefined);
  }

  async ensureSchema(): Promise<void> {
    if (this.schemaReady) {
      return;
    }
    const ignoreExists = async (fn: () => Promise<void>): Promise<void> => {
      try {
        await fn();
      } catch (err) {
        if (!(err instanceof LatticeError) || err.code !== LatticeErrorCode.AlreadyExists) {
          throw err;
        }
      }
    };

    await ignoreExists(() => this.db.createNodePropertyIndex('ChatSession', 'session_id'));
    await ignoreExists(() => this.db.createNodePropertyIndex('ChatTurn', 'session_id'));
    await ignoreExists(() => this.db.createNodePropertyIndex(this.entityLabel, 'name'));
    if (!(await this.db.hasNodeFtsIndex('ChatTurn', 'text'))) {
      await ignoreExists(() => this.db.createNodeFtsIndex('ChatTurn', 'text'));
    }
    if (!(await this.db.hasNodeFtsIndex(this.entityLabel, 'name'))) {
      await ignoreExists(() => this.db.createNodeFtsIndex(this.entityLabel, 'name'));
    }
    if (this.embedder && this.vectorDimensions !== undefined) {
      if (!(await this.db.hasNodeVectorIndex('ChatTurn', 'embedding'))) {
        await ignoreExists(() =>
          this.db.createNodeVectorIndex('ChatTurn', 'embedding', this.vectorDimensions!)
        );
      }
    }
    this.schemaReady = true;
  }

  private async embedText(text: string): Promise<Float32Array | undefined> {
    if (!this.embedder) {
      return undefined;
    }
    const raw =
      this.embedder instanceof EmbeddingClient
        ? this.embedder.embed(text)
        : this.embedder instanceof LocalEmbedder
          ? await this.embedder.embed(text)
          : await this.embedder(text);
    const vec = raw instanceof Float32Array ? raw : new Float32Array(raw);
    if (this.vectorDimensions === undefined) {
      this.vectorDimensions = vec.length;
      if (!(await this.db.hasNodeVectorIndex('ChatTurn', 'embedding'))) {
        await this.db.createNodeVectorIndex('ChatTurn', 'embedding', vec.length);
      }
    }
    return vec;
  }

  async addMessage(options: AddChatMessageOptions): Promise<bigint> {
    await this.ensureSchema();
    const nowMs = options.timestampMs ?? Date.now();
    const rendered = `${options.role}: ${options.content}`;
    const vec = await this.embedText(rendered);

    const existing = await this.db.query(
      'MATCH (s:ChatSession {session_id: $sid}) ' +
        'OPTIONAL MATCH (s)-[:HAS_TURN]->(t:ChatTurn) ' +
        'RETURN id(s) AS sid_node, id(t) AS tid, t.turn_index AS idx ' +
        'ORDER BY idx DESC LIMIT 1',
      { sid: this.sessionId }
    );

    let sessionNodeId: bigint | undefined;
    let prevTurnId: bigint | undefined;
    let nextIdx = 0;
    const head = existing.rows[0];
    if (head && head.sid_node !== null && head.sid_node !== undefined) {
      sessionNodeId = BigInt(head.sid_node as bigint | number);
      if (head.tid !== null && head.tid !== undefined) {
        prevTurnId = BigInt(head.tid as bigint | number);
        nextIdx = Number((head.idx as bigint | number | null) ?? 0) + 1;
      }
    }

    const props: Record<string, PropertyValue | undefined> = {
      ...(options.properties ?? {}),
      session_id: this.sessionId,
      role: options.role,
      content: options.content,
      text: rendered,
      turn_index: nextIdx,
      importance: options.importance ?? 1.0,
      valid_from: nowMs,
    };

    return this.db.write(async (txn) => {
      if (sessionNodeId === undefined) {
        const sIds = await txn.batchInsertNodes([
          {
            labels: ['ChatSession'],
            properties: { session_id: this.sessionId, created_at: nowMs },
          },
        ]);
        sessionNodeId = sIds[0]!;
      }

      const tIds = await txn.batchInsertNodes([{ labels: ['ChatTurn'], properties: props }]);
      const turnId = tIds[0]!;
      if (vec !== undefined) {
        await txn.setVector(turnId, 'embedding', vec);
      }

      const edges: BatchEdgeSpec[] = [
        {
          sourceId: sessionNodeId,
          targetId: turnId,
          type: 'HAS_TURN',
          properties: { turn_index: nextIdx, valid_from: nowMs },
        },
      ];
      if (prevTurnId !== undefined) {
        edges.push({ sourceId: prevTurnId, targetId: turnId, type: 'NEXT_TURN' });
      }

      const seen = new Set<bigint>();
      for (const rawName of options.entities ?? []) {
        const clean = rawName.trim();
        if (!clean) {
          continue;
        }
        const res = await txn.resolveEntity({
          label: this.entityLabel,
          name: clean,
          createIfMissing: true,
        });
        if (!seen.has(res.nodeId)) {
          seen.add(res.nodeId);
          edges.push({ sourceId: turnId, targetId: res.nodeId, type: 'MENTIONS' });
        }
      }

      await txn.batchInsertEdges(edges);
      return turnId;
    });
  }

  async addUserMessage(content: string, entities: string[] = []): Promise<bigint> {
    return this.addMessage({ role: 'user', content, entities });
  }

  async addAssistantMessage(content: string, entities: string[] = []): Promise<bigint> {
    return this.addMessage({ role: 'assistant', content, entities });
  }

  async getMessages(options: { limit?: number; asOfMs?: number } = {}): Promise<ChatMessage[]> {
    await this.ensureSchema();
    const cypher =
      options.asOfMs !== undefined
        ? 'MATCH (:ChatSession {session_id: $sid})-[:HAS_TURN]->(t:ChatTurn) AS OF $ts ' +
          'RETURN id(t) AS id, t.role AS role, t.content AS content, ' +
          't.turn_index AS idx, t.valid_from AS ts ORDER BY idx ASC'
        : 'MATCH (:ChatSession {session_id: $sid})-[:HAS_TURN]->(t:ChatTurn) ' +
          'RETURN id(t) AS id, t.role AS role, t.content AS content, ' +
          't.turn_index AS idx, t.valid_from AS ts ORDER BY idx ASC';

    const params: Record<string, PropertyValue> =
      options.asOfMs !== undefined
        ? { sid: this.sessionId, ts: Math.trunc(options.asOfMs) }
        : { sid: this.sessionId };

    const res = await this.db.query(cypher, params);
    let rows = res.rows;
    if (options.limit !== undefined && options.limit >= 0 && rows.length > options.limit) {
      rows = rows.slice(rows.length - options.limit);
    }

    return rows.map((r) => ({
      nodeId: BigInt(r.id as bigint | number),
      sessionId: this.sessionId,
      role: String(r.role ?? ''),
      content: String(r.content ?? ''),
      turnIndex: Number((r.idx as bigint | number | null) ?? 0),
      timestampMs: Number((r.ts as bigint | number | null) ?? 0),
    }));
  }

  async recall(query: string, options: Omit<ContextOptions, 'query'> = {}): Promise<ContextResult> {
    await this.ensureSchema();
    const vec = await this.embedText(query);
    const hasVec =
      vec !== undefined && (await this.db.hasNodeVectorIndex('ChatTurn', 'embedding'));
    return this.db.retrieveContext({
      ...options,
      query,
      ftsLabel: options.ftsLabel ?? 'ChatTurn',
      ftsProperty: options.ftsProperty ?? 'text',
      queryVector: hasVec ? vec : options.queryVector,
      vectorLabel: hasVec ? 'ChatTurn' : options.vectorLabel,
      vectorProperty: hasVec ? 'embedding' : options.vectorProperty,
    });
  }

  async clear(): Promise<number> {
    await this.ensureSchema();
    const res = await this.db.query(
      'MATCH (t:ChatTurn {session_id: $sid}) DETACH DELETE t RETURN count(t) AS c',
      { sid: this.sessionId }
    );
    return Number((res.rows[0]?.c as bigint | number | undefined) ?? 0);
  }
}
