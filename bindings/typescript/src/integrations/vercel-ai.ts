/**
 * Drop-in Vercel AI SDK, OpenAI, and Anthropic tool-calling adapters for LatticeDB.
 *
 * Zero mandatory runtime dependencies: works directly with raw JSON-Schema tool definitions
 * or wraps each tool spec via Vercel AI SDK's `tool()` helper when passed as
 * `createLatticeTools(db, { toolWrapper: tool })`.
 */

import { EmbedFunction } from '../auto_embed';
import { Database } from '../database';
import { EmbeddingClient, LocalEmbedder, hashEmbed } from '../embedding';
import { LatticeError, LatticeErrorCode } from '../ffi';
import {
  BatchEdgeSpec,
  ContextOptions,
  ForgetMode,
  GraphDiff,
  MergeStats,
  PropertyValue,
} from '../types';

export type LatticeEmbedderSource = EmbedFunction | EmbeddingClient | LocalEmbedder;

export interface LatticeToolSpec<
  TArgs = Record<string, unknown>,
  TResult = Record<string, unknown>,
> {
  /** Human- and LLM-readable description of what the tool does. */
  description: string;
  /** JSON Schema object describing tool arguments (OpenAI / Anthropic / Vercel AI SDK). */
  parameters: Record<string, unknown>;
  /** Alias matching Vercel AI SDK v4/v5 `inputSchema`. */
  inputSchema: Record<string, unknown>;
  /** Async execution handler invoked when the model calls this tool. */
  execute: (args: TArgs) => Promise<TResult>;
}

export interface LatticeToolDictionary<TTool = LatticeToolSpec> {
  rememberFact: TTool;
  assertTemporalFact: TTool;
  recallContext: TTool;
  forgetProvenance: TTool;
  queryCypher: TTool;
  forkSandbox: TTool;
  diffSandbox: TTool;
  mergeSandbox: TTool;
  [key: string]: TTool;
}

export interface CreateLatticeToolsOptions<TTool = LatticeToolSpec> {
  /** Node label for stored memory facts (default: `'Memory'`). */
  memoryLabel?: string;
  /** Node label for canonical resolved entities (default: `'Entity'`). */
  entityLabel?: string;
  /** Property key storing memory text (default: `'text'`). */
  textProperty?: string;
  /** Vector property key on memory nodes (default: `'embedding'`). */
  vectorProperty?: string;
  /** Optional local, HTTP, or custom embedder for vector indexing & hybrid recall. */
  embedder?: LatticeEmbedderSource;
  /** Use built-in deterministic `hashEmbed` when no `embedder` is provided (default: `false`). */
  useHashEmbed?: boolean;
  /** Explicit vector dimensions (auto-detected on first embed or default `128` for `hashEmbed`). */
  vectorDimensions?: number;
  /** Optional shared `LatticeSandboxManager` for CoW speculative branches. */
  sandbox?: LatticeSandboxManager;
  /**
   * Optional wrapper applied to each tool spec (e.g. Vercel AI SDK `tool` helper:
   * `createLatticeTools(db, { toolWrapper: tool })`).
   */
  toolWrapper?: (spec: LatticeToolSpec, name: string) => TTool;
  /** Alias for `toolWrapper`. */
  wrapToolSpec?: (spec: LatticeToolSpec, name: string) => TTool;
}

export function serializeLatticeJson(val: unknown): unknown {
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
    return val.map((item) => serializeLatticeJson(item));
  }
  if (typeof val === 'object' && val !== null) {
    const out: Record<string, unknown> = {};
    for (const [k, v] of Object.entries(val)) {
      out[k] = serializeLatticeJson(v);
    }
    return out;
  }
  return val;
}

export function coercePropertyValue(val: unknown): PropertyValue {
  if (
    val === null ||
    val === undefined ||
    typeof val === 'boolean' ||
    typeof val === 'number' ||
    typeof val === 'bigint' ||
    typeof val === 'string'
  ) {
    return val ?? null;
  }
  if (val instanceof Uint8Array || val instanceof Float32Array) {
    return val;
  }
  if (Array.isArray(val)) {
    return val.map((item) => coercePropertyValue(item));
  }
  if (typeof val === 'object') {
    const out: { [key: string]: PropertyValue } = {};
    for (const [k, v] of Object.entries(val as Record<string, unknown>)) {
      out[k] = coercePropertyValue(v);
    }
    return out;
  }
  return String(val);
}

async function ignoreAlreadyExists(fn: () => Promise<void>): Promise<void> {
  try {
    await fn();
  } catch (err) {
    if (!(err instanceof LatticeError) || err.code !== LatticeErrorCode.AlreadyExists) {
      throw err;
    }
  }
}

/**
 * Manages named Copy-on-Write speculative branches (`fork`) over a primary `Database`.
 */
export class LatticeSandboxManager {
  readonly baseDb: Database;
  private readonly branches = new Map<string, Database>();
  private counter = 0;

  constructor(baseDb: Database) {
    this.baseDb = baseDb;
  }

  /** Active speculative sandbox branch names. */
  listSandboxes(): string[] {
    return Array.from(this.branches.keys()).sort();
  }

  /** Resolve `undefined` / `'main'` to `baseDb`, or look up a named sandbox fork. */
  getDatabase(sandbox?: string): Database {
    if (!sandbox || sandbox === 'main') {
      return this.baseDb;
    }
    const found = this.branches.get(sandbox);
    if (!found) {
      throw new Error(`Unknown LatticeDB sandbox branch: ${sandbox}`);
    }
    return found;
  }

  /** Create an instant Copy-on-Write speculative branch and return its name. */
  async forkSandbox(name?: string, fromSandbox?: string): Promise<string> {
    let branchName: string;
    if (!name || name.trim().length === 0) {
      this.counter += 1;
      branchName = `sandbox-${this.counter}`;
      while (this.branches.has(branchName)) {
        this.counter += 1;
        branchName = `sandbox-${this.counter}`;
      }
    } else {
      branchName = name.trim();
      if (branchName === 'main') {
        throw new Error("Sandbox name 'main' is reserved for the base database");
      }
      if (this.branches.has(branchName)) {
        throw new Error(`Sandbox '${branchName}' already exists`);
      }
    }

    const sourceDb = this.getDatabase(fromSandbox);
    const forked = await sourceDb.fork();
    this.branches.set(branchName, forked);
    return branchName;
  }

  /** Compute structured graph delta of `sandbox` relative to `baseSandbox` (default `'main'`). */
  async diffSandbox(sandbox: string, baseSandbox?: string): Promise<GraphDiff> {
    const branchDb = this.getDatabase(sandbox);
    const targetBase = this.getDatabase(baseSandbox);
    return branchDb.diff(targetBase);
  }

  /** Atomically 3-way merge `sandbox` into `intoSandbox` (default `'main'`). */
  async mergeSandbox(
    sandbox: string,
    options: { intoSandbox?: string; closeAfterMerge?: boolean } = {}
  ): Promise<MergeStats> {
    if (!sandbox || sandbox === 'main' || !this.branches.has(sandbox)) {
      throw new Error(`Unknown LatticeDB sandbox branch: ${sandbox}`);
    }
    const branchDb = this.branches.get(sandbox)!;
    const targetDb = this.getDatabase(options.intoSandbox);
    const stats = await targetDb.mergeFork(branchDb);
    if (options.closeAfterMerge !== false) {
      this.branches.delete(sandbox);
      if (branchDb.isOpen()) {
        await branchDb.close();
      }
    }
    return stats;
  }

  /** Discard and close a speculative sandbox branch without merging. */
  async discardSandbox(sandbox: string): Promise<boolean> {
    const branchDb = this.branches.get(sandbox);
    if (!branchDb) {
      return false;
    }
    this.branches.delete(sandbox);
    if (branchDb.isOpen()) {
      await branchDb.close();
    }
    return true;
  }

  /** Close all open speculative branches (leaves `baseDb` open). */
  async closeAll(): Promise<void> {
    for (const branchDb of this.branches.values()) {
      if (branchDb.isOpen()) {
        await branchDb.close();
      }
    }
    this.branches.clear();
  }
}

/**
 * Create a ready-to-bind tool dictionary (`rememberFact`, `assertTemporalFact`,
 * `recallContext`, `forgetProvenance`, `queryCypher`, `forkSandbox`, `diffSandbox`,
 * `mergeSandbox`) for Vercel AI SDK, OpenAI, Anthropic, and custom agent loops.
 */
export function createLatticeTools<TTool = LatticeToolSpec>(
  db: Database,
  options: CreateLatticeToolsOptions<TTool> = {}
): LatticeToolDictionary<TTool> {
  const memoryLabel = options.memoryLabel ?? 'Memory';
  const entityLabel = options.entityLabel ?? 'Entity';
  const textProperty = options.textProperty ?? 'text';
  const vectorProperty = options.vectorProperty ?? 'embedding';
  const embedder = options.embedder;
  const useHashEmbed = options.useHashEmbed ?? false;
  let vectorDimensions =
    options.vectorDimensions ??
    (embedder instanceof LocalEmbedder ? embedder.dimensions : useHashEmbed ? 128 : undefined);
  const sandboxMgr = options.sandbox ?? new LatticeSandboxManager(db);
  const wrapper = options.toolWrapper ?? options.wrapToolSpec;
  const initializedDbs = new WeakSet<Database>();

  const ensureEntitySchema = async (targetDb: Database, label: string): Promise<void> => {
    await ignoreAlreadyExists(() => targetDb.createNodePropertyIndex(label, 'name'));
    if (!(await targetDb.hasNodeFtsIndex(label, 'name'))) {
      await ignoreAlreadyExists(() => targetDb.createNodeFtsIndex(label, 'name'));
    }
  };

  const ensureMemorySchema = async (targetDb: Database): Promise<void> => {
    if (!initializedDbs.has(targetDb)) {
      await ensureEntitySchema(targetDb, entityLabel);
      if (!(await targetDb.hasNodeFtsIndex(memoryLabel, textProperty))) {
        await ignoreAlreadyExists(() => targetDb.createNodeFtsIndex(memoryLabel, textProperty));
      }
      initializedDbs.add(targetDb);
    }
    if ((embedder || useHashEmbed) && vectorDimensions !== undefined) {
      if (!(await targetDb.hasNodeVectorIndex(memoryLabel, vectorProperty))) {
        await ignoreAlreadyExists(() =>
          targetDb.createNodeVectorIndex(memoryLabel, vectorProperty, vectorDimensions!)
        );
      }
    }
  };

  const embedText = async (
    targetDb: Database,
    text: string
  ): Promise<Float32Array | undefined> => {
    if (!embedder && !useHashEmbed) {
      return undefined;
    }
    let raw: Float32Array | number[];
    if (!embedder) {
      raw = hashEmbed(text, vectorDimensions ?? 128);
    } else if (embedder instanceof EmbeddingClient) {
      raw = embedder.embed(text);
    } else if (embedder instanceof LocalEmbedder) {
      raw = await embedder.embed(text);
    } else {
      raw = await embedder(text);
    }
    const vec = raw instanceof Float32Array ? raw : new Float32Array(raw);
    if (vectorDimensions === undefined) {
      vectorDimensions = vec.length;
    }
    if (!(await targetDb.hasNodeVectorIndex(memoryLabel, vectorProperty))) {
      await ignoreAlreadyExists(() =>
        targetDb.createNodeVectorIndex(memoryLabel, vectorProperty, vec.length)
      );
    }
    return vec;
  };

  const makeSpec = (
    name: string,
    description: string,
    parameters: Record<string, unknown>,
    execute: (args: Record<string, unknown>) => Promise<Record<string, unknown>>
  ): TTool => {
    const spec: LatticeToolSpec = {
      description,
      parameters,
      inputSchema: parameters,
      execute,
    };
    return wrapper ? wrapper(spec, name) : (spec as unknown as TTool);
  };

  const rememberFact = makeSpec(
    'rememberFact',
    'Store a fact, observation, or preference in LatticeDB and link deduplicated entities.',
    {
      type: 'object',
      properties: {
        text: { type: 'string', description: 'Fact or observation text to store.' },
        entities: {
          type: 'array',
          items: { type: 'string' },
          description: 'Entity names mentioned in this fact.',
        },
        kind: { type: 'string', description: 'Fact category (default: "fact").' },
        importance: { type: 'number', description: 'Importance weight (default: 1.0).' },
        properties: { type: 'object', description: 'Additional properties on the memory node.' },
        timestampMs: { type: 'integer', description: 'Optional validity start timestamp in ms.' },
        sandbox: { type: 'string', description: 'Optional CoW sandbox branch name.' },
      },
      required: ['text'],
    },
    async (args) => {
      const sandboxName = args.sandbox !== undefined ? String(args.sandbox) : undefined;
      const targetDb = sandboxMgr.getDatabase(sandboxName);
      await ensureMemorySchema(targetDb);

      const text = String(args.text ?? '');
      const vec = await embedText(targetDb, text);
      const nowMs = args.timestampMs !== undefined ? Math.trunc(Number(args.timestampMs)) : Date.now();
      const extraProps: Record<string, PropertyValue> = {};
      if (typeof args.properties === 'object' && args.properties !== null) {
        for (const [pk, pv] of Object.entries(args.properties as Record<string, unknown>)) {
          extraProps[pk] = coercePropertyValue(pv);
        }
      }

      const entitiesRaw = Array.isArray(args.entities)
        ? args.entities.map((e) => String(e).trim()).filter((e) => e.length > 0)
        : [];

      let linkedCount = 0;
      const memId = await targetDb.write(async (txn) => {
        const ids = await txn.batchInsertNodes([
          {
            labels: [memoryLabel],
            properties: {
              ...extraProps,
              [textProperty]: text,
              kind: args.kind !== undefined ? String(args.kind) : 'fact',
              importance: args.importance !== undefined ? Number(args.importance) : 1.0,
              valid_from: nowMs,
            },
          },
        ]);
        const createdId = ids[0];
        if (createdId === undefined) {
          throw new Error('Failed to create memory node');
        }
        if (vec !== undefined) {
          await txn.setVector(createdId, vectorProperty, vec);
        }

        const edgeSpecs: BatchEdgeSpec[] = [];
        const seen = new Set<bigint>();
        for (const entName of entitiesRaw) {
          const resolved = await txn.resolveEntity({
            label: entityLabel,
            name: entName,
            createIfMissing: true,
          });
          if (!seen.has(resolved.nodeId)) {
            seen.add(resolved.nodeId);
            edgeSpecs.push({
              sourceId: createdId,
              targetId: resolved.nodeId,
              type: 'MENTIONS',
            });
          }
        }
        if (edgeSpecs.length > 0) {
          await txn.batchInsertEdges(edgeSpecs);
        }
        linkedCount = edgeSpecs.length;
        return createdId;
      });

      return {
        memoryId: serializeLatticeJson(memId),
        entitiesLinked: linkedCount,
        sandbox: sandboxName ?? 'main',
      };
    }
  );

  const assertTemporalFact = makeSpec(
    'assertTemporalFact',
    'Assert a temporal relationship between two entities with SQL:2011 functional supersession.',
    {
      type: 'object',
      properties: {
        source: { type: 'string', description: 'Source entity name.' },
        relation: { type: 'string', description: 'Relationship type (e.g. "WORKS_AT").' },
        target: { type: 'string', description: 'Target entity name.' },
        validFromMs: { type: 'integer', description: 'Epoch milliseconds when fact takes effect.' },
        sourceLabel: { type: 'string', description: 'Optional source entity label.' },
        targetLabel: { type: 'string', description: 'Optional target entity label.' },
        properties: { type: 'object', description: 'Optional relationship properties.' },
        supersedeActive: {
          type: 'boolean',
          description: 'Close prior active edges of the same relation from source (default: true).',
        },
        sandbox: { type: 'string', description: 'Optional CoW sandbox branch name.' },
      },
      required: ['source', 'relation', 'target'],
    },
    async (args) => {
      const sandboxName = args.sandbox !== undefined ? String(args.sandbox) : undefined;
      const targetDb = sandboxMgr.getDatabase(sandboxName);
      const srcLabel = args.sourceLabel !== undefined ? String(args.sourceLabel) : entityLabel;
      const dstLabel = args.targetLabel !== undefined ? String(args.targetLabel) : entityLabel;
      await ensureEntitySchema(targetDb, srcLabel);
      if (dstLabel !== srcLabel) {
        await ensureEntitySchema(targetDb, dstLabel);
      }

      const validFromMs =
        args.validFromMs !== undefined ? Math.trunc(Number(args.validFromMs)) : Date.now();
      let edgeProps: Record<string, PropertyValue> | undefined;
      if (typeof args.properties === 'object' && args.properties !== null) {
        edgeProps = {};
        for (const [pk, pv] of Object.entries(args.properties as Record<string, unknown>)) {
          edgeProps[pk] = coercePropertyValue(pv);
        }
      }

      const maxEditDistance =
        args.maxEditDistance !== undefined ? Math.max(0, Math.trunc(Number(args.maxEditDistance))) : 0;

      const outcome = await targetDb.write(async (txn) => {
        const src = await txn.resolveEntity({
          label: srcLabel,
          name: String(args.source ?? ''),
          maxEditDistance,
          createIfMissing: true,
        });
        const dst = await txn.resolveEntity({
          label: dstLabel,
          name: String(args.target ?? ''),
          maxEditDistance,
          createIfMissing: true,
        });
        const res = await txn.assertTemporalEdge({
          sourceId: src.nodeId,
          targetId: dst.nodeId,
          type: String(args.relation ?? 'RELATED_TO'),
          validFromMs,
          properties: edgeProps,
          supersedeActive: args.supersedeActive !== undefined ? Boolean(args.supersedeActive) : true,
        });
        return {
          edgeId: res.edgeId,
          supersededCount: res.supersededCount,
          sourceId: src.nodeId,
          targetId: dst.nodeId,
        };
      });

      return {
        edgeId: serializeLatticeJson(outcome.edgeId),
        supersededCount: outcome.supersededCount,
        sourceId: serializeLatticeJson(outcome.sourceId),
        targetId: serializeLatticeJson(outcome.targetId),
        validFromMs,
        sandbox: sandboxName ?? 'main',
      };
    }
  );

  const recallContext = makeSpec(
    'recallContext',
    'Retrieve token-budgeted GraphRAG context fusing BM25, HNSW vectors, and Personalized PageRank.',
    {
      type: 'object',
      properties: {
        query: { type: 'string', description: 'Natural-language search query.' },
        maxTokens: { type: 'integer', description: 'Token budget (default: 2000).' },
        maxNodes: { type: 'integer', description: 'Maximum nodes to return (default: 25).' },
        maxHops: { type: 'integer', description: 'Maximum graph hops (default: 2).' },
        activeOnly: { type: 'boolean', description: 'Exclude superseded facts (default: true).' },
        asOfMs: { type: 'integer', description: 'Point-in-time AS OF timestamp in ms.' },
        windowStartMs: { type: 'integer', description: 'Temporal window lower bound in ms.' },
        windowEndMs: { type: 'integer', description: 'Temporal window upper bound in ms.' },
        filterProperty: { type: 'string', description: 'Equality filter property key.' },
        filterValue: { description: 'Equality filter property value.' },
        recencyHalfLifeMs: { type: 'integer', description: 'Optional recency decay half-life in ms.' },
        useLocalEmbed: { type: 'boolean', description: 'Use native GGUF query embedding.' },
        useLocalRerank: { type: 'boolean', description: 'Use native GGUF cross-encoder reranking.' },
        sandbox: { type: 'string', description: 'Optional CoW sandbox branch name.' },
      },
      required: ['query'],
    },
    async (args) => {
      const sandboxName = args.sandbox !== undefined ? String(args.sandbox) : undefined;
      const targetDb = sandboxMgr.getDatabase(sandboxName);
      await ensureMemorySchema(targetDb);

      const query = String(args.query ?? '');
      const vec = await embedText(targetDb, query);
      const hasVec =
        vec !== undefined && (await targetDb.hasNodeVectorIndex(memoryLabel, vectorProperty));

      const ctxOpts: ContextOptions = {
        query,
        queryVector: hasVec ? vec : undefined,
        vectorLabel: hasVec ? memoryLabel : undefined,
        vectorProperty: hasVec ? vectorProperty : undefined,
        maxTokens: args.maxTokens !== undefined ? Number(args.maxTokens) : 2000,
        maxNodes: args.maxNodes !== undefined ? Number(args.maxNodes) : 25,
        maxHops: args.maxHops !== undefined ? Number(args.maxHops) : 2,
        activeOnly: args.activeOnly !== undefined ? Boolean(args.activeOnly) : true,
        asOfMs: args.asOfMs !== undefined ? Math.trunc(Number(args.asOfMs)) : undefined,
        windowStartMs:
          args.windowStartMs !== undefined ? Math.trunc(Number(args.windowStartMs)) : undefined,
        windowEndMs:
          args.windowEndMs !== undefined ? Math.trunc(Number(args.windowEndMs)) : undefined,
        filterProperty: args.filterProperty !== undefined ? String(args.filterProperty) : undefined,
        filterValue:
          args.filterProperty !== undefined ? coercePropertyValue(args.filterValue) : undefined,
        recencyHalfLifeMs:
          args.recencyHalfLifeMs !== undefined ? Number(args.recencyHalfLifeMs) : 0,
        useLocalEmbed: args.useLocalEmbed !== undefined ? Boolean(args.useLocalEmbed) : false,
        useLocalRerank: args.useLocalRerank !== undefined ? Boolean(args.useLocalRerank) : false,
        rerankProperty: args.useLocalRerank ? textProperty : undefined,
      };

      const ctx = await targetDb.retrieveContext(ctxOpts);
      return {
        text: ctx.text,
        estimatedTokens: ctx.estimatedTokens,
        truncated: ctx.truncated,
        nodeCount: ctx.nodes.length,
        edgeCount: ctx.edges.length,
        nodes: ctx.nodes.map((n) => ({
          id: serializeLatticeJson(n.id),
          labels: n.labels,
          score: n.score,
          hop: n.hop,
          isSeed: n.isSeed,
          properties: serializeLatticeJson(n.properties),
        })),
        edges: ctx.edges.map((e) => ({
          id: serializeLatticeJson(e.id),
          sourceId: serializeLatticeJson(e.sourceId),
          targetId: serializeLatticeJson(e.targetId),
          type: e.type,
        })),
        sandbox: sandboxName ?? 'main',
      };
    }
  );

  const forgetProvenance = makeSpec(
    'forgetProvenance',
    'Cascade-invalidate root nodes and their transitive provenance closure ("tombstone" or "hard_delete").',
    {
      type: 'object',
      properties: {
        rootNodeIds: {
          type: 'array',
          items: { type: 'integer' },
          description: 'Root node IDs to invalidate.',
        },
        mode: {
          type: 'string',
          enum: ['tombstone', 'hard_delete'],
          description: 'Invalidation mode (default: "tombstone").',
        },
        preserveProperty: {
          type: 'string',
          description: 'Optional identifier property to keep on tombstoned nodes.',
        },
        timestampMs: {
          type: 'integer',
          description: 'Optional deletion timestamp recorded in tombstone mode.',
        },
        sandbox: { type: 'string', description: 'Optional CoW sandbox branch name.' },
      },
      required: ['rootNodeIds'],
    },
    async (args) => {
      const sandboxName = args.sandbox !== undefined ? String(args.sandbox) : undefined;
      const targetDb = sandboxMgr.getDatabase(sandboxName);
      const rawIds = Array.isArray(args.rootNodeIds) ? args.rootNodeIds : [];
      const rootIds = rawIds.map((v) => BigInt(v as string | number | bigint));
      const rawMode = args.mode !== undefined ? String(args.mode) : 'tombstone';
      const mode: ForgetMode = rawMode === 'hard_delete' ? 'hard_delete' : 'tombstone';

      const stats = await targetDb.write((txn) =>
        txn.forgetClosure(rootIds, {
          mode,
          preserveProperty:
            args.preserveProperty !== undefined ? String(args.preserveProperty) : undefined,
          timestampMs:
            args.timestampMs !== undefined ? Math.trunc(Number(args.timestampMs)) : undefined,
        })
      );

      return {
        rootsProcessed: stats.rootsProcessed,
        derivedAffected: stats.derivedAffected,
        mode,
        sandbox: sandboxName ?? 'main',
      };
    }
  );

  const queryCypher = makeSpec(
    'queryCypher',
    'Execute a read or write Cypher query against LatticeDB.',
    {
      type: 'object',
      properties: {
        cypher: { type: 'string', description: 'Cypher query string.' },
        parameters: { type: 'object', description: 'Optional query parameter bindings.' },
        sandbox: { type: 'string', description: 'Optional CoW sandbox branch name.' },
      },
      required: ['cypher'],
    },
    async (args) => {
      const sandboxName = args.sandbox !== undefined ? String(args.sandbox) : undefined;
      const targetDb = sandboxMgr.getDatabase(sandboxName);
      let params: Record<string, PropertyValue> | undefined;
      if (typeof args.parameters === 'object' && args.parameters !== null) {
        params = {};
        for (const [pk, pv] of Object.entries(args.parameters as Record<string, unknown>)) {
          params[pk] = coercePropertyValue(pv);
        }
      }
      const res = await targetDb.query(String(args.cypher ?? ''), params);
      return {
        columns: res.columns,
        rows: serializeLatticeJson(res.rows),
        rowCount: res.rows.length,
        sandbox: sandboxName ?? 'main',
      };
    }
  );

  const forkSandbox = makeSpec(
    'forkSandbox',
    'Create an instant Copy-on-Write speculative sandbox branch of the graph.',
    {
      type: 'object',
      properties: {
        name: { type: 'string', description: 'Optional sandbox branch name.' },
        fromSandbox: {
          type: 'string',
          description: 'Optional source sandbox to fork from (default: "main").',
        },
      },
    },
    async (args) => {
      const name = args.name !== undefined ? String(args.name) : undefined;
      const fromSandbox = args.fromSandbox !== undefined ? String(args.fromSandbox) : undefined;
      const created = await sandboxMgr.forkSandbox(name, fromSandbox);
      return {
        sandbox: created,
        activeSandboxes: sandboxMgr.listSandboxes(),
      };
    }
  );

  const diffSandbox = makeSpec(
    'diffSandbox',
    'Compute the structured graph delta of a speculative sandbox branch relative to base.',
    {
      type: 'object',
      properties: {
        sandbox: { type: 'string', description: 'Sandbox branch name to inspect.' },
        baseSandbox: {
          type: 'string',
          description: 'Comparison base sandbox (default: "main").',
        },
      },
      required: ['sandbox'],
    },
    async (args) => {
      const sandboxName = String(args.sandbox ?? '');
      const baseName = args.baseSandbox !== undefined ? String(args.baseSandbox) : undefined;
      const diff = await sandboxMgr.diffSandbox(sandboxName, baseName);
      return {
        sandbox: sandboxName,
        baseSandbox: baseName ?? 'main',
        isEmpty: diff.is_empty,
        summary: diff.summary,
        diff: serializeLatticeJson(diff),
      };
    }
  );

  const mergeSandbox = makeSpec(
    'mergeSandbox',
    'Atomically 3-way merge committed mutations from a speculative sandbox branch.',
    {
      type: 'object',
      properties: {
        sandbox: { type: 'string', description: 'Sandbox branch name to merge.' },
        intoSandbox: {
          type: 'string',
          description: 'Target branch to merge into (default: "main").',
        },
        closeAfterMerge: {
          type: 'boolean',
          description: 'Close and discard the sandbox branch after merging (default: true).',
        },
      },
      required: ['sandbox'],
    },
    async (args) => {
      const sandboxName = String(args.sandbox ?? '');
      const intoSandbox = args.intoSandbox !== undefined ? String(args.intoSandbox) : undefined;
      const closeAfterMerge =
        args.closeAfterMerge !== undefined ? Boolean(args.closeAfterMerge) : true;
      const stats = await sandboxMgr.mergeSandbox(sandboxName, {
        intoSandbox,
        closeAfterMerge,
      });
      return {
        mergedSandbox: sandboxName,
        intoSandbox: intoSandbox ?? 'main',
        stats: serializeLatticeJson(stats),
        activeSandboxes: sandboxMgr.listSandboxes(),
      };
    }
  );

  return {
    rememberFact,
    assertTemporalFact,
    recallContext,
    forgetProvenance,
    queryCypher,
    forkSandbox,
    diffSandbox,
    mergeSandbox,
  };
}

export interface OpenAiFunctionTool {
  type: 'function';
  function: {
    name: string;
    description: string;
    parameters: Record<string, unknown>;
  };
}

export interface AnthropicToolSpec {
  name: string;
  description: string;
  input_schema: Record<string, unknown>;
}

/** Format a `createLatticeTools` dictionary into OpenAI `tools` array format. */
export function toOpenAiTools(tools: Record<string, LatticeToolSpec>): OpenAiFunctionTool[] {
  return Object.entries(tools).map(([name, spec]) => ({
    type: 'function',
    function: {
      name,
      description: spec.description,
      parameters: spec.parameters,
    },
  }));
}

/** Format a `createLatticeTools` dictionary into Anthropic `tools` array format. */
export function toAnthropicTools(tools: Record<string, LatticeToolSpec>): AnthropicToolSpec[] {
  return Object.entries(tools).map(([name, spec]) => ({
    name,
    description: spec.description,
    input_schema: spec.parameters,
  }));
}
