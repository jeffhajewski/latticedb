/**
 * `@hajewski/latticedb-wasm` — Embedded Property-Graph, HNSW Vector & BM25
 * Full-Text Search Database compiled to WebAssembly (`wasm32-wasi` + SIMD128).
 *
 * Zero native addons. Runs in Browsers, WebWorkers, Node.js 18+, Deno, Bun,
 * and Cloudflare Workers.
 */

import { defaultWasmUrls } from './locator.js';
import {
  LatticeError,
  LatticeErrorCode,
  LatticeQueryError,
  QueryErrorStage,
  Span,
  Value,
} from './types.js';
import type {
  BlobsGcStats,
  ChangefeedRetention,
  CheckpointMode,
  CheckpointStats,
  ContextEdge,
  ContextNode,
  ContextOptions,
  ContextResult,
  DatabaseMetrics,
  FtsIndexOptions,
  FtsSearchOptions,
  FtsSearchResult,
  GraphDiff,
  HierarchyOptions,
  HierarchyStats,
  MergeStats,
  PprNode,
  PprOptions,
  PprSeed,
  PropertyValue,
  QueryErrorLocation,
  QueryResult,
  SnapshotDeltaInfo,
  SyncMode,
  VectorIndexOptions,
  VectorMetric,
  VectorSearchOptions,
  VectorSearchResult,
  WasmInitOptions,
  WasmOpenOptions,
  WasmSource,
} from './types.js';
import {
  IndexedDBStorageAdapter,
  MemoryStorageAdapter,
  OpfsStorageAdapter,
  VirtualFileSystem,
  normalizeVfsPath,
} from './wasi.js';
import type {
  IndexedDBStorageOptions,
  OpfsDirectoryHandleLike,
  OpfsFileHandleLike,
  OpfsStorageOptions,
  StorageAdapter,
  VirtualFileStat,
} from './wasi.js';

export {
  IndexedDBStorageAdapter,
  LatticeError,
  LatticeErrorCode,
  LatticeQueryError,
  MemoryStorageAdapter,
  OpfsStorageAdapter,
  QueryErrorStage,
  Span,
  Value,
  VirtualFileSystem,
  normalizeVfsPath,
};

export type {
  BlobsGcStats,
  ChangefeedRetention,
  CheckpointMode,
  CheckpointStats,
  ContextEdge,
  ContextNode,
  ContextOptions,
  ContextResult,
  DatabaseMetrics,
  FtsIndexOptions,
  FtsSearchOptions,
  FtsSearchResult,
  GraphDiff,
  HierarchyOptions,
  HierarchyStats,
  IndexedDBStorageOptions,
  MergeStats,
  OpfsDirectoryHandleLike,
  OpfsFileHandleLike,
  OpfsStorageOptions,
  PprNode,
  PprOptions,
  PprSeed,
  PropertyValue,
  QueryErrorLocation,
  QueryResult,
  SnapshotDeltaInfo,
  StorageAdapter,
  SyncMode,
  VectorIndexOptions,
  VectorMetric,
  VectorSearchOptions,
  VectorSearchResult,
  VirtualFileStat,
  WasmInitOptions,
  WasmOpenOptions,
  WasmSource,
};

const textEncoder = new TextEncoder();
const textDecoder = new TextDecoder('utf-8');

const LPR1_MAGIC = 0x4c505231;
const LPR1_VERSION = 1;

const VALUE_NULL = 0;
const VALUE_BOOL = 1;
const VALUE_INT = 2;
const VALUE_FLOAT = 3;
const VALUE_STRING = 4;
const VALUE_BYTES = 5;
const VALUE_VECTOR = 6;
const VALUE_LIST = 7;
const VALUE_MAP = 8;
const VALUE_SPAN = 9;

const I64_MIN = -(1n << 63n);
const I64_MAX = (1n << 63n) - 1n;
const U64_MAX = (1n << 64n) - 1n;
const MIN_SAFE_BIGINT = BigInt(Number.MIN_SAFE_INTEGER);
const MAX_SAFE_BIGINT = BigInt(Number.MAX_SAFE_INTEGER);

const DURATION_UNITS: Array<[string, bigint]> = [
  ['ms', 1n],
  ['s', 1000n],
  ['m', 60_000n],
  ['h', 3_600_000n],
  ['d', 86_400_000n],
];

// Struct sizes on 32-bit `wasm32-wasi`
const SIZEOF_OPEN_OPTIONS_V5 = 40;
const SIZEOF_LATTICE_VALUE = 24;
const SIZEOF_LATTICE_LIST = 8;
const SIZEOF_LATTICE_MAP = 8;
const SIZEOF_LATTICE_MAP_ENTRY = 32;
const SIZEOF_QUERY_PARAM = 32;
const SIZEOF_CHECKPOINT_STATS = 32;
const SIZEOF_MERGE_STATS = 48;
const SIZEOF_CONTEXT_OPTIONS_V2 = 128;
const SIZEOF_HIERARCHY_OPTIONS = 40;
const SIZEOF_HIERARCHY_STATS = 32;
const SIZEOF_SNAPSHOT_DELTA_INFO = 80;

interface WasmExports {
  memory: WebAssembly.Memory;
  _initialize?: () => void;
  lattice_wasm_alloc(len: number): number;
  lattice_wasm_free(ptr: number, len: number): void;
  lattice_version(): number;
  lattice_error_message(code: number): number;
  lattice_open_v5(pathPtr: number, optsPtr: number, dbOutPtr: number): number;
  lattice_close(db: number): number;
  lattice_checkpoint(db: number, mode: number, statsOutPtr: number): number;
  lattice_serialize(db: number, bytesOutPtr: number, lenOutPtr: number): number;
  lattice_deserialize_v5(bytesPtr: number, len: number, optsPtr: number, dbOutPtr: number): number;
  lattice_free_bytes(ptr: number, len: number): void;
  lattice_free_string(ptr: number): void;
  lattice_database_fork(db: number, forkOutPtr: number): number;
  lattice_database_diff_json(
    branchDb: number,
    baseDb: number,
    jsonOutPtr: number,
    lenOutPtr: number
  ): number;
  lattice_database_merge_fork(targetDb: number, forkDb: number, statsOutPtr: number): number;
  lattice_database_query_packed(
    db: number,
    cypherPtr: number,
    cypherLen: number,
    paramsPtr: number,
    paramCount: number,
    resultOutPtr: number
  ): number;
  lattice_packed_result_data(result: number, dataOutPtr: number, lenOutPtr: number): number;
  lattice_packed_result_error_stage(result: number): number;
  lattice_packed_result_error_message(result: number): number;
  lattice_packed_result_error_code(result: number): number;
  lattice_packed_result_error_has_location(
    result: number,
    lineOutPtr: number,
    colOutPtr: number,
    lenOutPtr: number
  ): number;
  lattice_packed_result_free(result: number): void;
  lattice_node_property_index_create(db: number, labelPtr: number, propPtr: number): number;
  lattice_node_property_index_drop(db: number, labelPtr: number, propPtr: number): number;
  lattice_edge_property_index_create(db: number, typePtr: number, propPtr: number): number;
  lattice_edge_property_index_drop(db: number, typePtr: number, propPtr: number): number;
  lattice_node_fts_index_create(db: number, labelPtr: number, propPtr: number): number;
  lattice_node_fts_index_create_with_options(
    db: number,
    labelPtr: number,
    propPtr: number,
    optsPtr: number
  ): number;
  lattice_node_fts_index_drop(db: number, labelPtr: number, propPtr: number): number;
  lattice_node_fts_index_exists(
    db: number,
    labelPtr: number,
    propPtr: number,
    existsOutPtr: number
  ): number;
  lattice_edge_fts_index_create(db: number, typePtr: number, propPtr: number): number;
  lattice_edge_fts_index_create_with_options(
    db: number,
    typePtr: number,
    propPtr: number,
    optsPtr: number
  ): number;
  lattice_edge_fts_index_drop(db: number, typePtr: number, propPtr: number): number;
  lattice_edge_fts_index_exists(
    db: number,
    typePtr: number,
    propPtr: number,
    existsOutPtr: number
  ): number;
  lattice_node_vector_index_create(
    db: number,
    labelPtr: number,
    propPtr: number,
    dimensions: number,
    metric: number,
    m: number,
    efConstruction: number
  ): number;
  lattice_node_vector_index_drop(db: number, labelPtr: number, propPtr: number): number;
  lattice_node_vector_index_exists(
    db: number,
    labelPtr: number,
    propPtr: number,
    existsOutPtr: number
  ): number;
  lattice_vector_search(
    db: number,
    vecPtr: number,
    dims: number,
    k: number,
    efSearch: number,
    resultOutPtr: number
  ): number;
  lattice_vector_search_index(
    db: number,
    labelPtr: number,
    propPtr: number,
    vecPtr: number,
    dims: number,
    k: number,
    efSearch: number,
    resultOutPtr: number
  ): number;
  lattice_vector_result_count(result: number): number;
  lattice_vector_result_get(
    result: number,
    index: number,
    nodeIdOutPtr: number,
    distOutPtr: number
  ): number;
  lattice_vector_result_free(result: number): void;
  lattice_fts_search(
    db: number,
    labelPtr: number,
    propPtr: number,
    queryPtr: number,
    queryLen: number,
    limit: number,
    resultOutPtr: number
  ): number;
  lattice_fts_search_fuzzy(
    db: number,
    labelPtr: number,
    propPtr: number,
    queryPtr: number,
    queryLen: number,
    limit: number,
    maxDistance: number,
    minTermLength: number,
    resultOutPtr: number
  ): number;
  lattice_fts_result_count(result: number): number;
  lattice_fts_result_get(
    result: number,
    index: number,
    nodeIdOutPtr: number,
    scoreOutPtr: number
  ): number;
  lattice_fts_result_free(result: number): void;
  lattice_hash_embed(
    textPtr: number,
    textLen: number,
    dimensions: number,
    vecOutPtr: number,
    dimsOutPtr: number
  ): number;
  lattice_hash_embed_free(vecPtr: number, dimensions: number): void;
  lattice_graph_ppr(
    db: number,
    seedIdsPtr: number,
    seedWeightsPtr: number,
    seedCount: number,
    damping: number,
    epsilon: number,
    maxHops: number,
    maxResults: number,
    penalizeHubs: number,
    resultOutPtr: number
  ): number;
  lattice_ppr_result_count(result: number): number;
  lattice_ppr_result_get(
    result: number,
    index: number,
    nodeIdOutPtr: number,
    scoreOutPtr: number,
    hopOutPtr: number,
    isSeedOutPtr: number
  ): number;
  lattice_ppr_result_free(result: number): void;
  lattice_blobs_gc?(db: number, compactedOutPtr: number, reclaimedOutPtr: number): number;
  lattice_retrieve_context_v2(db: number, optsPtr: number, resultOutPtr: number): number;
  lattice_context_result_node_count(result: number): number;
  lattice_context_result_get_node(
    result: number,
    index: number,
    nodeIdOutPtr: number,
    scoreOutPtr: number,
    hopOutPtr: number,
    isSeedOutPtr: number
  ): number;
  lattice_context_result_edge_count(result: number): number;
  lattice_context_result_get_edge(
    result: number,
    index: number,
    edgeIdOutPtr: number,
    sourceOutPtr: number,
    targetOutPtr: number,
    typePtrOutPtr: number,
    typeLenOutPtr: number
  ): number;
  lattice_context_result_json(result: number, jsonOutPtr: number, lenOutPtr: number): number;
  lattice_context_result_free(result: number): void;
  lattice_refresh_hierarchy(db: number, optsPtr: number, statsOutPtr: number): number;
  lattice_set_community_summary(
    db: number,
    communityNodeId: bigint,
    summaryPtr: number,
    summaryLen: number
  ): number;
  lattice_set_community_summary_txn(
    txn: number,
    communityNodeId: bigint,
    summaryPtr: number,
    summaryLen: number
  ): number;
  lattice_database_snapshot_manifest(
    db: number,
    manifestOutPtr: number,
    manifestLenOutPtr: number
  ): number;
  lattice_database_snapshot_diff(
    db: number,
    baseManifestPtr: number,
    baseManifestLen: number,
    deltaOutPtr: number,
    deltaLenOutPtr: number
  ): number;
  lattice_snapshot_manifest_bytes(
    dbBytesPtr: number,
    dbLen: number,
    manifestOutPtr: number,
    manifestLenOutPtr: number
  ): number;
  lattice_snapshot_diff_bytes(
    baseManifestPtr: number,
    baseManifestLen: number,
    targetBytesPtr: number,
    targetLen: number,
    deltaOutPtr: number,
    deltaLenOutPtr: number
  ): number;
  lattice_snapshot_apply_bytes(
    baseBytesPtr: number,
    baseLen: number,
    deltaBytesPtr: number,
    deltaLen: number,
    targetOutPtr: number,
    targetLenOutPtr: number
  ): number;
  lattice_snapshot_inspect_delta(
    deltaBytesPtr: number,
    deltaLen: number,
    infoOutPtr: number
  ): number;
  lattice_database_metrics_json(db: number, jsonOutPtr: number, lenOutPtr: number): number;
  lattice_database_metrics_prometheus(db: number, textOutPtr: number, lenOutPtr: number): number;
}

interface Allocation {
  ptr: number;
  len: number;
}

function vectorMetricCode(metric: VectorMetric | undefined): number {
  switch (metric) {
    case undefined:
      return 0;
    case 'cosine':
      return 1;
    case 'euclidean':
      return 2;
    case 'dot_product':
      return 3;
    default:
      throw new TypeError(`vectorMetric must be 'cosine', 'euclidean', or 'dot_product', got ${String(metric)}`);
  }
}

function syncModeCode(mode: SyncMode | undefined): number {
  switch (mode) {
    case undefined:
      return 0;
    case 'full':
      return 1;
    case 'normal':
      return 2;
    default:
      throw new TypeError(`syncMode must be 'full' or 'normal', got ${String(mode)}`);
  }
}

function checkpointModeCode(mode: CheckpointMode): number {
  switch (mode) {
    case 'passive':
      return 0;
    case 'full':
      return 1;
    case 'truncate':
      return 2;
    default:
      throw new TypeError(`checkpoint mode must be 'passive', 'full', or 'truncate', got ${String(mode)}`);
  }
}

function changefeedRetentionCode(policy: ChangefeedRetention | undefined): [number, bigint] {
  if (policy === undefined) return [0, 0n];
  const lowered = policy.toLowerCase();
  if (lowered === 'all') return [1, 0n];
  if (lowered === 'off') return [4, 0n];
  if (policy.startsWith('last:')) {
    const digits = policy.slice(5);
    if (/^[0-9]+$/.test(digits)) {
      const n = BigInt(digits);
      if (n > 0n && n <= U64_MAX) return [2, n];
    }
  } else if (policy.startsWith('age:')) {
    const body = policy.slice(4);
    for (const [suffix, mult] of DURATION_UNITS) {
      const numPart = body.slice(0, body.length - suffix.length);
      if (body.endsWith(suffix) && /^[0-9]+$/.test(numPart)) {
        const ms = BigInt(numPart) * mult;
        if (ms > 0n && ms <= U64_MAX) return [3, ms];
        break;
      }
    }
  }
  throw new TypeError(
    `changefeedRetention must be 'all', 'off', 'last:<events>', or 'age:<duration>', got ${String(policy)}`
  );
}

function isNodeLikeEnvironment(): boolean {
  const g = globalThis as { process?: { versions?: { node?: string } } };
  return Boolean(g.process && g.process.versions && g.process.versions.node);
}

async function readNodeFileBytes(target: string | URL): Promise<Uint8Array | null> {
  if (!isNodeLikeEnvironment()) return null;
  try {
    const g = globalThis as {
      process?: { getBuiltinModule?: (id: string) => { readFileSync: (p: string | URL) => Uint8Array } };
    };
    if (typeof g.process?.getBuiltinModule === 'function') {
      const fsMod = g.process.getBuiltinModule('node:fs');
      if (fsMod) {
        const buf = fsMod.readFileSync(target);
        return new Uint8Array(buf.buffer, buf.byteOffset, buf.byteLength);
      }
    }
    const dynamicImport = new Function('specifier', 'return import(specifier)') as (
      specifier: string
    ) => Promise<{ readFile: (p: string | URL) => Promise<Uint8Array> }>;
    const fsPromises = await dynamicImport('node:fs/promises');
    const buf = await fsPromises.readFile(target);
    return new Uint8Array(buf.buffer, buf.byteOffset, buf.byteLength);
  } catch {
    return null;
  }
}

function readNodeFileBytesSync(target: string | URL): Uint8Array | null {
  if (!isNodeLikeEnvironment()) return null;
  try {
    const g = globalThis as {
      process?: { getBuiltinModule?: (id: string) => { readFileSync: (p: string | URL) => Uint8Array } };
    };
    if (typeof g.process?.getBuiltinModule === 'function') {
      const fsMod = g.process.getBuiltinModule('node:fs');
      if (fsMod) {
        const buf = fsMod.readFileSync(target);
        return new Uint8Array(buf.buffer, buf.byteOffset, buf.byteLength);
      }
    }
  } catch {
    // Fall through
  }
  return null;
}

let cachedDefaultModule: WebAssembly.Module | null = null;
let cachedDefaultModulePromise: Promise<WebAssembly.Module> | null = null;
let defaultSharedRuntime: LatticeWasmRuntime | null = null;
let defaultSharedRuntimePromise: Promise<LatticeWasmRuntime> | null = null;

function toBufferSource(bytes: Uint8Array): BufferSource {
  return (bytes.buffer instanceof ArrayBuffer ? bytes : bytes.slice()) as BufferSource;
}

function toUint8Array(input: Uint8Array | ArrayBuffer): Uint8Array {
  if (input instanceof Uint8Array) return input;
  if (input instanceof ArrayBuffer) return new Uint8Array(input);
  throw new TypeError('Expected Uint8Array or ArrayBuffer');
}

function readOwnedBytes(runtime: LatticeWasmRuntime, outScratch: number): Uint8Array {
  const v = new DataView(runtime.memory.buffer, outScratch, 8);
  const ptr = v.getUint32(0, true);
  const len = v.getUint32(4, true);
  if (!ptr || len === 0) return new Uint8Array(0);
  try {
    return new Uint8Array(runtime.memory.buffer, ptr, len).slice();
  } finally {
    runtime.exports.lattice_free_bytes(ptr, len);
  }
}

function isResponseOrPromise(source: WasmSource): source is Response | Promise<Response> {
  if (typeof Response !== 'undefined' && source instanceof Response) {
    return true;
  }
  return typeof source === 'object' && source !== null && 'then' in source;
}

async function compileWasmModule(source?: WasmSource): Promise<WebAssembly.Module> {
  if (source instanceof WebAssembly.Module) {
    return source;
  }
  if (source instanceof Uint8Array) {
    return WebAssembly.compile(toBufferSource(source));
  }
  if (source instanceof ArrayBuffer) {
    return WebAssembly.compile(source);
  }

  if (source === undefined) {
    if (cachedDefaultModule) return cachedDefaultModule;
    if (cachedDefaultModulePromise) return cachedDefaultModulePromise;

    cachedDefaultModulePromise = (async () => {
      const urls = defaultWasmUrls();
      for (const candidate of urls) {
        if (candidate.protocol === 'file:') {
          const diskBytes = await readNodeFileBytes(candidate);
          if (diskBytes) {
            const mod = await WebAssembly.compile(toBufferSource(diskBytes));
            cachedDefaultModule = mod;
            return mod;
          }
        } else if (typeof globalThis.fetch === 'function') {
          const resp = await globalThis.fetch(candidate);
          if (resp.ok) {
            const mod =
              typeof WebAssembly.compileStreaming === 'function'
                ? await WebAssembly.compileStreaming(resp.clone()).catch(async () =>
                    WebAssembly.compile(await resp.arrayBuffer())
                  )
                : await WebAssembly.compile(await resp.arrayBuffer());
            cachedDefaultModule = mod;
            return mod;
          }
        }
      }
      throw new Error(
        'Could not auto-load bundled lattice.wasm. Run `zig build wasm && npm run stage:wasm` or pass `{ wasm }` to LatticeDatabase.open().'
      );
    })();

    try {
      return await cachedDefaultModulePromise;
    } catch (err) {
      cachedDefaultModulePromise = null;
      throw err;
    }
  }

  // Response or Promise<Response>
  if (isResponseOrPromise(source)) {
    const resp = await source;
    if (!resp.ok) {
      throw new Error(`Failed to fetch lattice.wasm: HTTP ${resp.status}`);
    }
    if (typeof WebAssembly.compileStreaming === 'function') {
      try {
        return await WebAssembly.compileStreaming(resp.clone());
      } catch {
        return WebAssembly.compile(await resp.arrayBuffer());
      }
    }
    return WebAssembly.compile(await resp.arrayBuffer());
  }

  // string or URL
  const isHttpOrBlob =
    typeof source === 'string'
      ? /^(https?:|blob:|data:)/i.test(source)
      : source.protocol !== 'file:';

  if (!isHttpOrBlob) {
    const diskBytes = await readNodeFileBytes(source);
    if (diskBytes) {
      return WebAssembly.compile(toBufferSource(diskBytes));
    }
  }

  if (typeof globalThis.fetch !== 'function') {
    throw new Error(`Cannot fetch WASM URL ${String(source)}: global fetch is unavailable`);
  }
  const resp = await globalThis.fetch(source);
  if (!resp.ok) {
    throw new Error(`Failed to fetch ${String(source)}: HTTP ${resp.status}`);
  }
  if (typeof WebAssembly.compileStreaming === 'function') {
    try {
      return await WebAssembly.compileStreaming(resp.clone());
    } catch {
      return WebAssembly.compile(await resp.arrayBuffer());
    }
  }
  return WebAssembly.compile(await resp.arrayBuffer());
}

/**
 * Low-level WebAssembly runtime instance pairing a `lattice.wasm` linear memory
 * with a WASI `VirtualFileSystem`.
 */
export class LatticeWasmRuntime {
  readonly instance: WebAssembly.Instance;
  readonly exports: WasmExports;
  readonly vfs: VirtualFileSystem;

  constructor(instance: WebAssembly.Instance, vfs: VirtualFileSystem) {
    this.instance = instance;
    this.exports = instance.exports as unknown as WasmExports;
    this.vfs = vfs;
    if (typeof this.exports._initialize === 'function') {
      this.exports._initialize();
    }
  }

  static async create(options: WasmInitOptions = {}): Promise<LatticeWasmRuntime> {
    const mod = await compileWasmModule(options.wasm);
    const vfs = options.vfs ?? new VirtualFileSystem();
    let memoryRef: WebAssembly.Memory | null = null;
    const wasiImports = vfs.createWasiImports(
      () => {
        if (!memoryRef) throw new Error('WASM memory accessed before instantiation');
        return memoryRef;
      },
      { onStdout: options.onStdout, onStderr: options.onStderr }
    );
    const instance = await WebAssembly.instantiate(mod, {
      wasi_snapshot_preview1: wasiImports,
    });
    memoryRef = (instance.exports as unknown as WasmExports).memory;
    return new LatticeWasmRuntime(instance, vfs);
  }

  static createSyncFromModule(mod: WebAssembly.Module, vfs = new VirtualFileSystem()): LatticeWasmRuntime {
    let memoryRef: WebAssembly.Memory | null = null;
    const wasiImports = vfs.createWasiImports(() => {
      if (!memoryRef) throw new Error('WASM memory accessed before instantiation');
      return memoryRef;
    });
    const instance = new WebAssembly.Instance(mod, {
      wasi_snapshot_preview1: wasiImports,
    });
    memoryRef = (instance.exports as unknown as WasmExports).memory;
    return new LatticeWasmRuntime(instance, vfs);
  }

  get memory(): WebAssembly.Memory {
    return this.exports.memory;
  }

  allocZeroed(byteLength: number, tracker?: Allocation[]): number {
    if (byteLength <= 0) return 0;
    const ptr = this.exports.lattice_wasm_alloc(byteLength) >>> 0;
    if (!ptr) {
      throw new LatticeError('Out of WebAssembly linear memory', LatticeErrorCode.OutOfMemory);
    }
    new Uint8Array(this.memory.buffer, ptr, byteLength).fill(0);
    if (tracker) tracker.push({ ptr, len: byteLength });
    return ptr;
  }

  allocBytes(bytes: Uint8Array, tracker?: Allocation[]): Allocation {
    if (bytes.byteLength === 0) return { ptr: 0, len: 0 };
    const ptr = this.exports.lattice_wasm_alloc(bytes.byteLength) >>> 0;
    if (!ptr) {
      throw new LatticeError('Out of WebAssembly linear memory', LatticeErrorCode.OutOfMemory);
    }
    new Uint8Array(this.memory.buffer, ptr, bytes.byteLength).set(bytes);
    const alloc = { ptr, len: bytes.byteLength };
    if (tracker) tracker.push(alloc);
    return alloc;
  }

  allocCString(str: string, tracker?: Allocation[]): { ptr: number; len: number; strLen: number } {
    const encoded = textEncoder.encode(str + '\0');
    const alloc = this.allocBytes(encoded, tracker);
    return { ptr: alloc.ptr, len: alloc.len, strLen: encoded.byteLength - 1 };
  }

  freeBytes(ptr: number, len: number): void {
    if (ptr && len > 0) {
      this.exports.lattice_wasm_free(ptr >>> 0, len >>> 0);
    }
  }

  freeAll(allocs: Allocation[]): void {
    for (let i = allocs.length - 1; i >= 0; i--) {
      const a = allocs[i]!;
      this.freeBytes(a.ptr, a.len);
    }
    allocs.length = 0;
  }

  readCString(ptr: number): string {
    const p = ptr >>> 0;
    if (!p) return '';
    const u8 = new Uint8Array(this.memory.buffer);
    let end = p;
    while (end < u8.byteLength && u8[end] !== 0) end++;
    return textDecoder.decode(u8.subarray(p, end));
  }

  checkError(code: number): void {
    if (code === LatticeErrorCode.Ok) return;
    const msgPtr = this.exports.lattice_error_message(code);
    const msg = this.readCString(msgPtr) || `LatticeDB error (${code})`;
    throw new LatticeError(msg, code as LatticeErrorCode);
  }

  version(): string {
    return this.readCString(this.exports.lattice_version());
  }

  hashEmbed(text: string, dimensions = 128): Float32Array {
    if (typeof text !== 'string' || text.length === 0) {
      throw new LatticeError('hashEmbed requires non-empty text', LatticeErrorCode.InvalidArg);
    }
    if (!Number.isInteger(dimensions) || dimensions < 1 || dimensions > 4096) {
      throw new RangeError('dimensions must be an integer between 1 and 4096');
    }
    const allocs: Allocation[] = [];
    const textBytes = textEncoder.encode(text);
    const textAlloc = this.allocBytes(textBytes, allocs);
    const outScratch = this.allocZeroed(8, allocs); // [vecPtr: u32, dims: u32]
    try {
      const rc = this.exports.lattice_hash_embed(
        textAlloc.ptr,
        textAlloc.len,
        dimensions,
        outScratch,
        outScratch + 4
      );
      this.checkError(rc);
      const view = new DataView(this.memory.buffer);
      const vecPtr = view.getUint32(outScratch, true);
      const dims = view.getUint32(outScratch + 4, true);
      if (!vecPtr || dims === 0) return new Float32Array(0);
      try {
        const out = new Float32Array(dims);
        const rawView = new DataView(this.memory.buffer, vecPtr, dims * 4);
        for (let i = 0; i < dims; i++) {
          out[i] = rawView.getFloat32(i * 4, true);
        }
        return out;
      } finally {
        this.exports.lattice_hash_embed_free(vecPtr, dims);
      }
    } finally {
      this.freeAll(allocs);
    }
  }

  snapshotManifestBytes(dbBytes: Uint8Array | ArrayBuffer): Uint8Array {
    const u8 = toUint8Array(dbBytes);
    const allocs: Allocation[] = [];
    const dbAlloc = this.allocBytes(u8, allocs);
    const outScratch = this.allocZeroed(8, allocs);
    try {
      const rc = this.exports.lattice_snapshot_manifest_bytes(
        dbAlloc.ptr,
        dbAlloc.len,
        outScratch,
        outScratch + 4
      );
      this.checkError(rc);
      return readOwnedBytes(this, outScratch);
    } finally {
      this.freeAll(allocs);
    }
  }

  snapshotDiffBytes(
    baseManifest: Uint8Array | ArrayBuffer | null | undefined,
    targetBytes: Uint8Array | ArrayBuffer
  ): Uint8Array {
    const targetU8 = toUint8Array(targetBytes);
    const allocs: Allocation[] = [];
    const baseAlloc =
      baseManifest != null ? this.allocBytes(toUint8Array(baseManifest), allocs) : { ptr: 0, len: 0 };
    const targetAlloc = this.allocBytes(targetU8, allocs);
    const outScratch = this.allocZeroed(8, allocs);
    try {
      const rc = this.exports.lattice_snapshot_diff_bytes(
        baseAlloc.ptr,
        baseAlloc.len,
        targetAlloc.ptr,
        targetAlloc.len,
        outScratch,
        outScratch + 4
      );
      this.checkError(rc);
      return readOwnedBytes(this, outScratch);
    } finally {
      this.freeAll(allocs);
    }
  }

  snapshotApplyBytes(
    baseBytes: Uint8Array | ArrayBuffer | null | undefined,
    deltaBytes: Uint8Array | ArrayBuffer
  ): Uint8Array {
    const deltaU8 = toUint8Array(deltaBytes);
    const allocs: Allocation[] = [];
    const baseAlloc =
      baseBytes != null ? this.allocBytes(toUint8Array(baseBytes), allocs) : { ptr: 0, len: 0 };
    const deltaAlloc = this.allocBytes(deltaU8, allocs);
    const outScratch = this.allocZeroed(8, allocs);
    try {
      const rc = this.exports.lattice_snapshot_apply_bytes(
        baseAlloc.ptr,
        baseAlloc.len,
        deltaAlloc.ptr,
        deltaAlloc.len,
        outScratch,
        outScratch + 4
      );
      this.checkError(rc);
      return readOwnedBytes(this, outScratch);
    } finally {
      this.freeAll(allocs);
    }
  }

  snapshotInspectDelta(deltaBytes: Uint8Array | ArrayBuffer): SnapshotDeltaInfo {
    const deltaU8 = toUint8Array(deltaBytes);
    const allocs: Allocation[] = [];
    const deltaAlloc = this.allocBytes(deltaU8, allocs);
    const infoPtr = this.allocZeroed(SIZEOF_SNAPSHOT_DELTA_INFO, allocs);
    try {
      const rc = this.exports.lattice_snapshot_inspect_delta(
        deltaAlloc.ptr,
        deltaAlloc.len,
        infoPtr
      );
      this.checkError(rc);
      const view = new DataView(this.memory.buffer, infoPtr, SIZEOF_SNAPSHOT_DELTA_INFO);
      return {
        isEncrypted: view.getUint8(0) !== 0,
        isBootstrap: view.getUint8(1) !== 0,
        headerSize: view.getUint32(4, true),
        blockSize: view.getUint32(8, true),
        baseBlocks: view.getUint32(12, true),
        targetBlocks: view.getUint32(16, true),
        changedBlocks: view.getUint32(20, true),
        unchangedBlocks: view.getUint32(24, true),
        dbId: new Uint8Array(this.memory.buffer, infoPtr + 28, 16).slice(),
        deltaBytes: view.getBigUint64(48, true),
        targetFileBytes: view.getBigUint64(56, true),
        expectedTargetCrc32c: view.getUint32(64, true),
        deltaCrc32c: view.getUint32(68, true),
        savingsRatio: view.getFloat64(72, true),
      };
    } finally {
      this.freeAll(allocs);
    }
  }
}

async function resolveRuntime(options?: WasmInitOptions): Promise<LatticeWasmRuntime> {
  if (options?.isolated || options?.vfs || options?.wasm || options?.onStdout || options?.onStderr) {
    return LatticeWasmRuntime.create(options);
  }
  if (defaultSharedRuntime) return defaultSharedRuntime;
  if (defaultSharedRuntimePromise) return defaultSharedRuntimePromise;
  defaultSharedRuntimePromise = LatticeWasmRuntime.create().then((rt) => {
    defaultSharedRuntime = rt;
    return rt;
  });
  try {
    return await defaultSharedRuntimePromise;
  } catch (err) {
    defaultSharedRuntimePromise = null;
    throw err;
  }
}

function ensureDefaultRuntimeSync(): LatticeWasmRuntime {
  if (defaultSharedRuntime) return defaultSharedRuntime;
  if (cachedDefaultModule) {
    defaultSharedRuntime = LatticeWasmRuntime.createSyncFromModule(cachedDefaultModule);
    return defaultSharedRuntime;
  }
  for (const candidate of defaultWasmUrls()) {
    if (candidate.protocol === 'file:') {
      const bytes = readNodeFileBytesSync(candidate);
      if (bytes) {
        cachedDefaultModule = new WebAssembly.Module(toBufferSource(bytes));
        defaultSharedRuntime = LatticeWasmRuntime.createSyncFromModule(cachedDefaultModule);
        return defaultSharedRuntime;
      }
    }
  }
  throw new Error(
    'LatticeDB WASM runtime is not initialized yet. Call `await LatticeDatabase.init()` or `await LatticeDatabase.open()` first.'
  );
}

/**
 * Generate a deterministic built-in hash embedding (`Float32Array`) matching Cypher `hashEmbed(text, dims)`.
 */
export function hashEmbed(text: string, dimensions = 128): Float32Array {
  return ensureDefaultRuntimeSync().hashEmbed(text, dimensions);
}

/**
 * Compute an `LSM1` page/block manifest directly from serialized `.ltdb` (or `LENC` encrypted) database bytes.
 */
export function snapshotManifestBytes(dbBytes: Uint8Array | ArrayBuffer): Uint8Array {
  return ensureDefaultRuntimeSync().snapshotManifestBytes(dbBytes);
}

/**
 * Compute a compact `LSD1` binary page delta between `baseManifest` (or `null` for a full bootstrap snapshot)
 * and `targetBytes`.
 */
export function snapshotDiffBytes(
  baseManifest: Uint8Array | ArrayBuffer | null | undefined,
  targetBytes: Uint8Array | ArrayBuffer
): Uint8Array {
  return ensureDefaultRuntimeSync().snapshotDiffBytes(baseManifest, targetBytes);
}

/**
 * Reconstruct the exact target `.ltdb` (or `LENC` encrypted) database bytes by applying an `LSD1`
 * `deltaBytes` patch onto `baseBytes` (or `null` for a bootstrap delta), verifying CRC32C integrity.
 */
export function snapshotApplyBytes(
  baseBytes: Uint8Array | ArrayBuffer | null | undefined,
  deltaBytes: Uint8Array | ArrayBuffer
): Uint8Array {
  return ensureDefaultRuntimeSync().snapshotApplyBytes(baseBytes, deltaBytes);
}

/**
 * Inspect metadata, block counts, compression savings, and CRC32C checksums of an `LSD1` snapshot delta.
 */
export function snapshotInspectDelta(deltaBytes: Uint8Array | ArrayBuffer): SnapshotDeltaInfo {
  return ensureDefaultRuntimeSync().snapshotInspectDelta(deltaBytes);
}

/**
 * Return the LatticeDB engine version string (`"0.23.0"`).
 */
export async function version(options?: WasmInitOptions): Promise<string> {
  const rt = await resolveRuntime(options);
  return rt.version();
}

function writeOpenOptionsV5(
  runtime: LatticeWasmRuntime,
  options: WasmOpenOptions,
  isMemoryOrDeserialize: boolean,
  allocs: Allocation[]
): number {
  const ptr = runtime.allocZeroed(SIZEOF_OPEN_OPTIONS_V5, allocs);
  const view = new DataView(runtime.memory.buffer, ptr, SIZEOF_OPEN_OPTIONS_V5);

  const readOnly = options.readOnly ?? false;
  const create = options.create ?? !readOnly;
  const cacheSizeMb = options.cacheSizeMb ?? 16;
  const pageSize = options.pageSize ?? 4096;
  const enableVector = options.enableVectors ?? false;
  const vectorDimensions = options.vectorDimensions ?? 128;
  const enableWal = isMemoryOrDeserialize ? (options.enableWal ?? false) : (options.enableWal ?? true);
  const syncMode = syncModeCode(options.syncMode);
  const vectorMetric = vectorMetricCode(options.vectorMetric);
  const vectorM = options.vectorM ?? 0;
  const vectorEfConstruction = options.vectorEfConstruction ?? 0;
  const [retentionMode, retentionVal] = changefeedRetentionCode(options.changefeedRetention);

  view.setUint32(0, SIZEOF_OPEN_OPTIONS_V5, true); // struct_size
  view.setUint8(4, create ? 1 : 0); // create
  view.setUint8(5, readOnly ? 1 : 0); // read_only
  view.setUint32(8, cacheSizeMb, true); // cache_size_mb
  view.setUint32(12, pageSize, true); // page_size
  view.setUint8(16, enableVector ? 1 : 0); // enable_vector
  view.setUint16(18, vectorDimensions, true); // vector_dimensions
  view.setUint8(20, enableWal ? 1 : 0); // enable_wal
  view.setUint8(21, 0); // enable_adjacency_cache
  view.setUint8(22, 1); // lock
  view.setUint8(23, syncMode); // sync_mode
  view.setUint8(24, 0); // full_fsync
  view.setUint8(25, vectorMetric); // vector_metric
  view.setUint16(26, vectorM, true); // vector_m
  view.setUint16(28, vectorEfConstruction, true); // vector_ef_construction
  view.setUint8(30, retentionMode); // changefeed_retention
  view.setBigUint64(32, retentionVal, true); // changefeed_retention_value

  return ptr;
}

function isPlainRecord(value: unknown): value is Record<string, unknown> {
  if (value === null || typeof value !== 'object') return false;
  const proto = Object.getPrototypeOf(value);
  return proto === Object.prototype || proto === null;
}

/**
 * Marshal a JS/TS value into a 16-byte `lattice_value` struct at `targetPtr` in WASM linear memory.
 * Note: Any nested allocations occur BEFORE writing into `runtime.memory.buffer` so memory growth
 * never invalidates views!
 */
function writeLatticeValue(
  runtime: LatticeWasmRuntime,
  targetPtr: number,
  rawInput: PropertyValue | Value | undefined,
  allocs: Allocation[]
): void {
  let explicitKind: 'int' | 'float' | undefined;
  let value: unknown = rawInput;
  if (rawInput instanceof Value) {
    explicitKind = rawInput.explicitKind;
    value = rawInput.value;
  }

  if (value === null || value === undefined) {
    const view = new DataView(runtime.memory.buffer, targetPtr, SIZEOF_LATTICE_VALUE);
    view.setInt32(0, VALUE_NULL, true);
    return;
  }

  if (typeof value === 'boolean') {
    const view = new DataView(runtime.memory.buffer, targetPtr, SIZEOF_LATTICE_VALUE);
    view.setInt32(0, VALUE_BOOL, true);
    view.setUint8(8, value ? 1 : 0);
    return;
  }

  if (typeof value === 'bigint') {
    if (value < I64_MIN || value > I64_MAX) {
      throw new RangeError(`BigInt parameter ${value} exceeds signed 64-bit integer range`);
    }
    const view = new DataView(runtime.memory.buffer, targetPtr, SIZEOF_LATTICE_VALUE);
    view.setInt32(0, VALUE_INT, true);
    view.setBigInt64(8, value, true);
    return;
  }

  if (typeof value === 'number') {
    if (
      explicitKind !== 'float' &&
      (explicitKind === 'int' || (Number.isInteger(value) && !Object.is(value, -0))) &&
      Number.isSafeInteger(value)
    ) {
      const view = new DataView(runtime.memory.buffer, targetPtr, SIZEOF_LATTICE_VALUE);
      view.setInt32(0, VALUE_INT, true);
      view.setBigInt64(8, BigInt(value), true);
    } else {
      const view = new DataView(runtime.memory.buffer, targetPtr, SIZEOF_LATTICE_VALUE);
      view.setInt32(0, VALUE_FLOAT, true);
      view.setFloat64(8, value, true);
    }
    return;
  }

  if (typeof value === 'string') {
    const encoded = textEncoder.encode(value);
    const strAlloc = runtime.allocBytes(encoded, allocs);
    const view = new DataView(runtime.memory.buffer, targetPtr, SIZEOF_LATTICE_VALUE);
    view.setInt32(0, VALUE_STRING, true);
    view.setUint32(8, strAlloc.ptr, true);
    view.setUint32(12, strAlloc.len, true);
    return;
  }

  if (value instanceof Float32Array) {
    const byteLen = value.length * 4;
    const vecPtr = runtime.allocZeroed(byteLen, allocs);
    if (byteLen > 0) {
      const vecView = new DataView(runtime.memory.buffer, vecPtr, byteLen);
      for (let i = 0; i < value.length; i++) {
        vecView.setFloat32(i * 4, value[i]!, true);
      }
    }
    const view = new DataView(runtime.memory.buffer, targetPtr, SIZEOF_LATTICE_VALUE);
    view.setInt32(0, VALUE_VECTOR, true);
    view.setUint32(8, vecPtr, true);
    view.setUint32(12, value.length, true);
    return;
  }

  if (value instanceof Uint8Array) {
    const bytesAlloc = runtime.allocBytes(value, allocs);
    const view = new DataView(runtime.memory.buffer, targetPtr, SIZEOF_LATTICE_VALUE);
    view.setInt32(0, VALUE_BYTES, true);
    view.setUint32(8, bytesAlloc.ptr, true);
    view.setUint32(12, bytesAlloc.len, true);
    return;
  }

  if (value instanceof Span) {
    const view = new DataView(runtime.memory.buffer, targetPtr, SIZEOF_LATTICE_VALUE);
    view.setInt32(0, VALUE_SPAN, true);
    view.setBigUint64(8, value.blobId, true);
    view.setUint32(16, value.offset >>> 0, true);
    view.setUint32(20, value.length >>> 0, true);
    return;
  }

  if (Array.isArray(value)) {
    const listStructPtr = runtime.allocZeroed(SIZEOF_LATTICE_LIST, allocs);
    const itemsPtr =
      value.length > 0 ? runtime.allocZeroed(value.length * SIZEOF_LATTICE_VALUE, allocs) : 0;
    for (let i = 0; i < value.length; i++) {
      writeLatticeValue(
        runtime,
        itemsPtr + i * SIZEOF_LATTICE_VALUE,
        value[i] as PropertyValue | Value,
        allocs
      );
    }
    const listView = new DataView(runtime.memory.buffer, listStructPtr, SIZEOF_LATTICE_LIST);
    listView.setUint32(0, itemsPtr, true);
    listView.setUint32(4, value.length, true);

    const view = new DataView(runtime.memory.buffer, targetPtr, SIZEOF_LATTICE_VALUE);
    view.setInt32(0, VALUE_LIST, true);
    view.setUint32(8, listStructPtr, true);
    return;
  }

  if (value instanceof Map || isPlainRecord(value)) {
    const entries =
      value instanceof Map
        ? Array.from(value.entries()).map(([k, v]) => [String(k), v] as const)
        : Object.entries(value);
    const mapStructPtr = runtime.allocZeroed(SIZEOF_LATTICE_MAP, allocs);
    const entriesPtr =
      entries.length > 0
        ? runtime.allocZeroed(entries.length * SIZEOF_LATTICE_MAP_ENTRY, allocs)
        : 0;

    for (let i = 0; i < entries.length; i++) {
      const [key, entryVal] = entries[i]!;
      const keyBytes = textEncoder.encode(key);
      const keyAlloc = runtime.allocBytes(keyBytes, allocs);
      const entryOffset = entriesPtr + i * SIZEOF_LATTICE_MAP_ENTRY;
      writeLatticeValue(runtime, entryOffset + 8, entryVal as PropertyValue | Value, allocs);
      const entryView = new DataView(
        runtime.memory.buffer,
        entryOffset,
        SIZEOF_LATTICE_MAP_ENTRY
      );
      entryView.setUint32(0, keyAlloc.ptr, true);
      entryView.setUint32(4, keyAlloc.len, true);
    }

    const mapView = new DataView(runtime.memory.buffer, mapStructPtr, SIZEOF_LATTICE_MAP);
    mapView.setUint32(0, entriesPtr, true);
    mapView.setUint32(4, entries.length, true);

    const view = new DataView(runtime.memory.buffer, targetPtr, SIZEOF_LATTICE_VALUE);
    view.setInt32(0, VALUE_MAP, true);
    view.setUint32(8, mapStructPtr, true);
    return;
  }

  throw new TypeError(`Unsupported Cypher parameter value type: ${typeof value}`);
}

/**
 * Decode an LPR1 packed binary query result directly from WASM linear memory.
 */
function decodePackedLpr1<TRow>(
  buffer: ArrayBuffer,
  basePtr: number,
  byteLen: number,
  intMode: 'bigint' | 'number'
): QueryResult<TRow> {
  if (byteLen < 16) {
    throw new LatticeError('Truncated LPR1 query result header', LatticeErrorCode.Corruption);
  }
  const bytes = new Uint8Array(buffer, basePtr, byteLen);
  const view = new DataView(buffer, basePtr, byteLen);

  const magic = view.getUint32(0, true);
  const ver = view.getUint32(4, true);
  if (magic !== LPR1_MAGIC || ver !== LPR1_VERSION) {
    throw new LatticeError(
      `Invalid LPR1 result header (magic=0x${magic.toString(16)}, version=${ver})`,
      LatticeErrorCode.Corruption
    );
  }

  const colCount = view.getUint32(8, true);
  const rowCount = view.getUint32(12, true);
  let cursor = 16;

  const columns: string[] = new Array<string>(colCount);
  for (let c = 0; c < colCount; c++) {
    const nameLen = view.getUint32(cursor, true);
    cursor += 4;
    columns[c] =
      nameLen === 0 ? '' : textDecoder.decode(bytes.subarray(cursor, cursor + nameLen));
    cursor += nameLen;
  }

  const readCell = (): PropertyValue => {
    const tag = bytes[cursor++]!;
    switch (tag) {
      case VALUE_NULL:
        return null;
      case VALUE_BOOL:
        return bytes[cursor++] !== 0;
      case VALUE_INT: {
        const big = view.getBigInt64(cursor, true);
        cursor += 8;
        if (intMode === 'number' && big >= MIN_SAFE_BIGINT && big <= MAX_SAFE_BIGINT) {
          return Number(big);
        }
        return big;
      }
      case VALUE_FLOAT: {
        const num = view.getFloat64(cursor, true);
        cursor += 8;
        return num;
      }
      case VALUE_STRING: {
        const len = view.getUint32(cursor, true);
        cursor += 4;
        const s = len === 0 ? '' : textDecoder.decode(bytes.subarray(cursor, cursor + len));
        cursor += len;
        return s;
      }
      case VALUE_BYTES: {
        const len = view.getUint32(cursor, true);
        cursor += 4;
        const copy = len === 0 ? new Uint8Array(0) : bytes.slice(cursor, cursor + len);
        cursor += len;
        return copy;
      }
      case VALUE_VECTOR: {
        const dims = view.getUint32(cursor, true);
        cursor += 4;
        const vec = new Float32Array(dims);
        for (let i = 0; i < dims; i++) {
          vec[i] = view.getFloat32(cursor, true);
          cursor += 4;
        }
        return vec;
      }
      case VALUE_LIST: {
        const count = view.getUint32(cursor, true);
        cursor += 4;
        const items: PropertyValue[] = new Array<PropertyValue>(count);
        for (let i = 0; i < count; i++) {
          items[i] = readCell();
        }
        return items;
      }
      case VALUE_MAP: {
        const count = view.getUint32(cursor, true);
        cursor += 4;
        const obj: Record<string, PropertyValue> = {};
        for (let i = 0; i < count; i++) {
          const kLen = view.getUint32(cursor, true);
          cursor += 4;
          const key = kLen === 0 ? '' : textDecoder.decode(bytes.subarray(cursor, cursor + kLen));
          cursor += kLen;
          obj[key] = readCell();
        }
        return obj;
      }
      case VALUE_SPAN: {
        const blobId = view.getBigUint64(cursor, true);
        cursor += 8;
        const off = view.getUint32(cursor, true);
        cursor += 4;
        const len = view.getUint32(cursor, true);
        cursor += 4;
        return new Span(blobId, off, len);
      }
      default:
        throw new LatticeError(
          `Unknown LPR1 value tag: ${tag}`,
          LatticeErrorCode.Unsupported
        );
    }
  };

  const rows: TRow[] = new Array<TRow>(rowCount);
  for (let r = 0; r < rowCount; r++) {
    const row: Record<string, PropertyValue> = {};
    for (let c = 0; c < colCount; c++) {
      row[columns[c]!] = readCell();
    }
    rows[r] = row as unknown as TRow;
  }

  return { columns, rows };
}

/**
 * Split a Cypher script on top-level semicolons (`;`) while preserving string
 * literals (`'...'`, `"..."`), backtick identifiers (`` `...` ``), and comments.
 */
export function splitCypherStatements(script: string): string[] {
  const statements: string[] = [];
  let start = 0;
  let i = 0;
  const len = script.length;

  while (i < len) {
    const ch = script[i]!;
    if (ch === "'" || ch === '"' || ch === '`') {
      const quote = ch;
      i++;
      while (i < len) {
        if (script[i] === '\\') {
          i += 2;
          continue;
        }
        if (script[i] === quote) {
          i++;
          break;
        }
        i++;
      }
      continue;
    }
    if (ch === '/' && script[i + 1] === '/') {
      i += 2;
      while (i < len && script[i] !== '\n') i++;
      continue;
    }
    if (ch === '-' && script[i + 1] === '-') {
      i += 2;
      while (i < len && script[i] !== '\n') i++;
      continue;
    }
    if (ch === '/' && script[i + 1] === '*') {
      i += 2;
      while (i < len && !(script[i] === '*' && script[i + 1] === '/')) i++;
      i += 2;
      continue;
    }
    if (ch === ';') {
      const chunk = script.slice(start, i).trim();
      if (hasNonCommentCypher(chunk)) {
        statements.push(chunk);
      }
      start = i + 1;
    }
    i++;
  }

  const tail = script.slice(start).trim();
  if (hasNonCommentCypher(tail)) {
    statements.push(tail);
  }
  return statements;
}

function hasNonCommentCypher(text: string): boolean {
  if (!text) return false;
  let i = 0;
  while (i < text.length) {
    const c = text[i]!;
    if (c === ' ' || c === '\t' || c === '\r' || c === '\n') {
      i++;
      continue;
    }
    if ((c === '/' && text[i + 1] === '/') || (c === '-' && text[i + 1] === '-')) {
      i += 2;
      while (i < text.length && text[i] !== '\n') i++;
      continue;
    }
    if (c === '/' && text[i + 1] === '*') {
      i += 2;
      while (i < text.length && !(text[i] === '*' && text[i + 1] === '/')) i++;
      i += 2;
      continue;
    }
    return true;
  }
  return false;
}

/**
 * Embedded LatticeDB WebAssembly database handle.
 *
 * @example
 * ```ts
 * import { LatticeDatabase, OpfsStorageAdapter, hashEmbed } from '@hajewski/latticedb-wasm';
 *
 * const db = await LatticeDatabase.open('notes.ltdb', {
 *   storage: new OpfsStorageAdapter(),
 * });
 * db.createNodeFtsIndex('Note', 'text');
 * db.createNodeVectorIndex('Note', 'vec', 64);
 * db.query('CREATE (n:Note {text: $text, vec: $vec})', {
 *   text: 'Hybrid BM25 and HNSW search inside WebAssembly',
 *   vec: db.hashEmbed('Hybrid BM25 and HNSW search inside WebAssembly', 64),
 * });
 * await db.persist();
 * await db.close();
 * ```
 */
export class LatticeDatabase {
  readonly runtime: LatticeWasmRuntime;
  private handle: number;
  private readonly dbPath: string;
  private readonly vfsPath: string | null;
  private readonly storage: StorageAdapter | undefined;
  private readonly storageKey: string;
  private readonly options: WasmOpenOptions;
  private closed = false;

  private constructor(
    runtime: LatticeWasmRuntime,
    handle: number,
    dbPath: string,
    vfsPath: string | null,
    options: WasmOpenOptions
  ) {
    this.runtime = runtime;
    this.handle = handle >>> 0;
    this.dbPath = dbPath;
    this.vfsPath = vfsPath;
    this.options = options;
    this.storage = options.storage;
    this.storageKey = options.storageKey ?? (vfsPath || 'database.ltdb');
  }

  /**
   * Pre-initialize the WebAssembly module and return the active `LatticeWasmRuntime`.
   */
  static async init(options?: WasmInitOptions): Promise<LatticeWasmRuntime> {
    return resolveRuntime(options);
  }

  /**
   * Open an in-memory (`':memory:'`) or virtual-FS-backed (`'notes.ltdb'`) LatticeDB database.
   *
   * When `options.storage` (`MemoryStorageAdapter`, `IndexedDBStorageAdapter`, or
   * `OpfsStorageAdapter`) is provided alongside a file path, any existing `.ltdb` bytes
   * in `storage` are mounted into the WASI virtual filesystem prior to opening.
   */
  static async open(path = ':memory:', options: WasmOpenOptions = {}): Promise<LatticeDatabase> {
    const runtime = await resolveRuntime(options);
    const trimmed = path.trim() || ':memory:';
    const isMemory = trimmed === ':memory:';
    const vfsPath = isMemory ? null : normalizeVfsPath(trimmed);
    const storageKey = options.storageKey ?? (vfsPath || 'database.ltdb');

    if (!isMemory && vfsPath && options.storage) {
      const persisted = await options.storage.read(storageKey);
      if (persisted !== null) {
        runtime.vfs.writeFile(vfsPath, persisted);
        const persistedWal = await options.storage.read(`${storageKey}-wal`);
        if (persistedWal !== null) {
          runtime.vfs.writeFile(`${vfsPath}-wal`, persistedWal);
        } else {
          runtime.vfs.deleteFile(`${vfsPath}-wal`);
        }
        runtime.vfs.deleteFile(`${vfsPath}-journal`);
      }
    }

    const openTarget = isMemory ? ':memory:' : vfsPath!;
    const allocs: Allocation[] = [];
    const pathC = runtime.allocCString(openTarget, allocs);
    const optsPtr = writeOpenOptionsV5(runtime, options, isMemory, allocs);
    const dbOutPtr = runtime.allocZeroed(4, allocs);

    try {
      const rc = runtime.exports.lattice_open_v5(pathC.ptr, optsPtr, dbOutPtr);
      runtime.checkError(rc);
      const handle = new DataView(runtime.memory.buffer).getUint32(dbOutPtr, true);
      if (!handle) {
        throw new LatticeError('lattice_open_v5 returned null handle', LatticeErrorCode.Error);
      }
      return new LatticeDatabase(runtime, handle, trimmed, vfsPath, options);
    } finally {
      runtime.freeAll(allocs);
    }
  }

  /**
   * Open an in-memory writable database directly from `.ltdb` bytes produced by `serialize()`.
   */
  static async deserialize(
    bytes: Uint8Array | ArrayBuffer,
    options: WasmOpenOptions = {}
  ): Promise<LatticeDatabase> {
    const runtime = await resolveRuntime(options);
    return LatticeDatabase.deserializeWithRuntime(runtime, bytes, options);
  }

  /**
   * Synchronous counterpart to `LatticeDatabase.deserialize()` once the WASM runtime is initialized.
   */
  static deserializeSync(
    bytes: Uint8Array | ArrayBuffer,
    options: WasmOpenOptions = {}
  ): LatticeDatabase {
    const runtime = options.vfs || options.isolated
      ? LatticeWasmRuntime.createSyncFromModule(
          cachedDefaultModule ?? (() => {
            ensureDefaultRuntimeSync();
            return cachedDefaultModule!;
          })(),
          options.vfs
        )
      : ensureDefaultRuntimeSync();
    return LatticeDatabase.deserializeWithRuntime(runtime, bytes, options);
  }

  private static deserializeWithRuntime(
    runtime: LatticeWasmRuntime,
    bytes: Uint8Array | ArrayBuffer,
    options: WasmOpenOptions
  ): LatticeDatabase {
    const u8 = bytes instanceof Uint8Array ? bytes : new Uint8Array(bytes);
    if (u8.byteLength === 0) {
      throw new LatticeError('Cannot deserialize empty byte buffer', LatticeErrorCode.Corruption);
    }
    const allocs: Allocation[] = [];
    const dataAlloc = runtime.allocBytes(u8, allocs);
    const optsPtr = writeOpenOptionsV5(runtime, options, true, allocs);
    const dbOutPtr = runtime.allocZeroed(4, allocs);
    try {
      const rc = runtime.exports.lattice_deserialize_v5(
        dataAlloc.ptr,
        dataAlloc.len,
        optsPtr,
        dbOutPtr
      );
      runtime.checkError(rc);
      const handle = new DataView(runtime.memory.buffer).getUint32(dbOutPtr, true);
      if (!handle) {
        throw new LatticeError('lattice_deserialize_v5 returned null handle', LatticeErrorCode.Error);
      }
      return new LatticeDatabase(runtime, handle, '<deserialized>', null, options);
    } finally {
      runtime.freeAll(allocs);
    }
  }

  /**
   * Return the LatticeDB engine version (`"0.25.0"`).
   */
  static async version(options?: WasmInitOptions): Promise<string> {
    return version(options);
  }

  /**
   * Compute an `LSM1` page/block manifest directly from `.ltdb` (or `LENC` encrypted) database bytes.
   */
  static snapshotManifestBytes(dbBytes: Uint8Array | ArrayBuffer): Uint8Array {
    return snapshotManifestBytes(dbBytes);
  }

  /**
   * Compute an `LSD1` binary page delta between `baseManifest` (or `null` for bootstrap) and `targetBytes`.
   */
  static snapshotDiffBytes(
    baseManifest: Uint8Array | ArrayBuffer | null | undefined,
    targetBytes: Uint8Array | ArrayBuffer
  ): Uint8Array {
    return snapshotDiffBytes(baseManifest, targetBytes);
  }

  /**
   * Apply an `LSD1` `deltaBytes` patch onto `baseBytes` (or `null` for bootstrap) to reconstruct target bytes.
   */
  static snapshotApplyBytes(
    baseBytes: Uint8Array | ArrayBuffer | null | undefined,
    deltaBytes: Uint8Array | ArrayBuffer
  ): Uint8Array {
    return snapshotApplyBytes(baseBytes, deltaBytes);
  }

  /**
   * Inspect metadata, block counts, compression savings, and CRC32C checksums of an `LSD1` snapshot delta.
   */
  static snapshotInspectDelta(deltaBytes: Uint8Array | ArrayBuffer): SnapshotDeltaInfo {
    return snapshotInspectDelta(deltaBytes);
  }

  /**
   * Underlying WASI `VirtualFileSystem` hosting this database instance.
   */
  get vfs(): VirtualFileSystem {
    return this.runtime.vfs;
  }

  /**
   * Database path (`':memory:'`, `'<deserialized>'`, or virtual file path).
   */
  getPath(): string {
    return this.dbPath;
  }

  /**
   * Whether the database handle is currently open.
   */
  isOpen(): boolean {
    return !this.closed && this.handle !== 0;
  }

  /**
   * Engine version string (`"0.23.0"`).
   */
  version(): string {
    return this.runtime.version();
  }

  private ensureOpen(): void {
    if (this.closed || !this.handle) {
      throw new LatticeError('Database is closed', LatticeErrorCode.Error);
    }
  }

  /**
   * Execute a parameterized Cypher query and return `{ columns, rows }`.
   *
   * Supports binding `null`, `boolean`, `number`, `bigint`, `string`, `Uint8Array`,
   * `Float32Array` vectors, nested arrays, nested maps/objects, and `Value` wrappers.
   */
  query<TRow = Record<string, PropertyValue>>(
    cypher: string,
    params?: Record<string, PropertyValue | Value>
  ): QueryResult<TRow> {
    this.ensureOpen();
    if (typeof cypher !== 'string') {
      throw new TypeError('cypher query must be a string');
    }

    const allocs: Allocation[] = [];
    const cypherBytes = textEncoder.encode(cypher);
    const cypherAlloc = this.runtime.allocBytes(cypherBytes, allocs);

    const paramEntries = params ? Object.entries(params) : [];
    const paramCount = paramEntries.length;
    const paramsPtr =
      paramCount > 0 ? this.runtime.allocZeroed(paramCount * SIZEOF_QUERY_PARAM, allocs) : 0;

    for (let i = 0; i < paramCount; i++) {
      const [rawName, val] = paramEntries[i]!;
      const cleanName = rawName.startsWith('$') ? rawName.slice(1) : rawName;
      const nameC = this.runtime.allocCString(cleanName, allocs);
      const slotPtr = paramsPtr + i * SIZEOF_QUERY_PARAM;
      writeLatticeValue(this.runtime, slotPtr + 8, val, allocs);
      new DataView(this.runtime.memory.buffer, slotPtr, 4).setUint32(0, nameC.ptr, true);
    }

    const packedOutPtr = this.runtime.allocZeroed(4, allocs);
    let packedHandle = 0;

    try {
      const rc = this.runtime.exports.lattice_database_query_packed(
        this.handle,
        cypherAlloc.ptr,
        cypherAlloc.len,
        paramsPtr,
        paramCount,
        packedOutPtr
      );
      packedHandle = new DataView(this.runtime.memory.buffer).getUint32(packedOutPtr, true);

      if (rc !== LatticeErrorCode.Ok) {
        if (packedHandle) {
          const stage = this.runtime.exports.lattice_packed_result_error_stage(
            packedHandle
          ) as QueryErrorStage;
          const msgPtr = this.runtime.exports.lattice_packed_result_error_message(packedHandle);
          const codePtr = this.runtime.exports.lattice_packed_result_error_code(packedHandle);
          const locScratch = this.runtime.allocZeroed(12, allocs);
          const hasLoc =
            this.runtime.exports.lattice_packed_result_error_has_location(
              packedHandle,
              locScratch,
              locScratch + 4,
              locScratch + 8
            ) !== 0;

          let location: QueryErrorLocation | undefined;
          if (hasLoc) {
            const locView = new DataView(this.runtime.memory.buffer, locScratch, 12);
            location = {
              line: locView.getUint32(0, true),
              column: locView.getUint32(4, true),
              length: locView.getUint32(8, true),
            };
          }

          const message =
            this.runtime.readCString(msgPtr) ||
            this.runtime.readCString(this.runtime.exports.lattice_error_message(rc)) ||
            `Cypher query failed (${rc})`;
          const diagCode = codePtr ? this.runtime.readCString(codePtr) || undefined : undefined;
          throw new LatticeQueryError(message, rc as LatticeErrorCode, stage, diagCode, location);
        }
        this.runtime.checkError(rc);
      }

      if (!packedHandle) {
        return { columns: [], rows: [] };
      }

      const sliceScratch = this.runtime.allocZeroed(8, allocs);
      const dataRc = this.runtime.exports.lattice_packed_result_data(
        packedHandle,
        sliceScratch,
        sliceScratch + 4
      );
      this.runtime.checkError(dataRc);

      const sliceView = new DataView(this.runtime.memory.buffer, sliceScratch, 8);
      const dataPtr = sliceView.getUint32(0, true);
      const dataLen = sliceView.getUint32(4, true);
      if (!dataPtr || dataLen === 0) {
        return { columns: [], rows: [] };
      }

      return decodePackedLpr1<TRow>(
        this.runtime.memory.buffer,
        dataPtr,
        dataLen,
        this.options.intMode ?? 'bigint'
      );
    } finally {
      if (packedHandle) {
        this.runtime.exports.lattice_packed_result_free(packedHandle);
      }
      this.runtime.freeAll(allocs);
    }
  }

  /**
   * Execute one or more semicolon-separated Cypher statements without materializing result rows.
   */
  exec(cypher: string, params?: Record<string, PropertyValue | Value>): void {
    this.ensureOpen();
    const statements = splitCypherStatements(cypher);
    for (const stmt of statements) {
      this.query(stmt, params);
    }
  }

  /**
   * Declare an equality property index on `(label, property)`.
   */
  createNodePropertyIndex(label: string, property: string): void {
    this.ensureOpen();
    const allocs: Allocation[] = [];
    const lbl = this.runtime.allocCString(label, allocs);
    const prop = this.runtime.allocCString(property, allocs);
    try {
      const rc = this.runtime.exports.lattice_node_property_index_create(
        this.handle,
        lbl.ptr,
        prop.ptr
      );
      this.runtime.checkError(rc);
    } finally {
      this.runtime.freeAll(allocs);
    }
  }

  /**
   * Drop an equality property index on `(label, property)`.
   */
  dropNodePropertyIndex(label: string, property: string): void {
    this.ensureOpen();
    const allocs: Allocation[] = [];
    const lbl = this.runtime.allocCString(label, allocs);
    const prop = this.runtime.allocCString(property, allocs);
    try {
      const rc = this.runtime.exports.lattice_node_property_index_drop(
        this.handle,
        lbl.ptr,
        prop.ptr
      );
      this.runtime.checkError(rc);
    } finally {
      this.runtime.freeAll(allocs);
    }
  }

  /**
   * Declare an equality property index on relationship `(edgeType, property)`.
   */
  createEdgePropertyIndex(edgeType: string, property: string): void {
    this.ensureOpen();
    const allocs: Allocation[] = [];
    const et = this.runtime.allocCString(edgeType, allocs);
    const prop = this.runtime.allocCString(property, allocs);
    try {
      const rc = this.runtime.exports.lattice_edge_property_index_create(
        this.handle,
        et.ptr,
        prop.ptr
      );
      this.runtime.checkError(rc);
    } finally {
      this.runtime.freeAll(allocs);
    }
  }

  /**
   * Drop an equality property index on relationship `(edgeType, property)`.
   */
  dropEdgePropertyIndex(edgeType: string, property: string): void {
    this.ensureOpen();
    const allocs: Allocation[] = [];
    const et = this.runtime.allocCString(edgeType, allocs);
    const prop = this.runtime.allocCString(property, allocs);
    try {
      const rc = this.runtime.exports.lattice_edge_property_index_drop(
        this.handle,
        et.ptr,
        prop.ptr
      );
      this.runtime.checkError(rc);
    } finally {
      this.runtime.freeAll(allocs);
    }
  }

  private allocFtsIndexOptions(options: FtsIndexOptions, allocs: Allocation[]): number {
    let defaultTrigrams = false;
    if (options.preset !== undefined) {
      if (options.preset === 'code') {
        defaultTrigrams = true;
      } else if (options.preset !== 'default' && options.preset !== 'prose') {
        throw new LatticeError(
          `Unknown FTS preset '${String(options.preset)}': expected 'default', 'prose', or 'code'`,
          LatticeErrorCode.InvalidArg
        );
      }
    }
    const ptr = this.runtime.allocZeroed(5, allocs);
    const mem = new Uint8Array(this.runtime.memory.buffer);
    mem[ptr] = (options.stemming ?? true) ? 1 : 0;
    mem[ptr + 1] = (options.splitIdentifiers ?? true) ? 1 : 0;
    mem[ptr + 2] = (options.trigrams ?? defaultTrigrams) ? 1 : 0;
    mem[ptr + 3] = (options.stopWords ?? true) ? 1 : 0;
    mem[ptr + 4] = (options.removeAccents ?? true) ? 1 : 0;
    return ptr;
  }

  /**
   * Declare a positional BM25 full-text search index over node `(label, property)`.
   */
  createNodeFtsIndex(label: string, property: string, options?: FtsIndexOptions): void {
    this.ensureOpen();
    const allocs: Allocation[] = [];
    const lbl = this.runtime.allocCString(label, allocs);
    const prop = this.runtime.allocCString(property, allocs);
    try {
      const rc = options
        ? this.runtime.exports.lattice_node_fts_index_create_with_options(
            this.handle,
            lbl.ptr,
            prop.ptr,
            this.allocFtsIndexOptions(options, allocs)
          )
        : this.runtime.exports.lattice_node_fts_index_create(this.handle, lbl.ptr, prop.ptr);
      this.runtime.checkError(rc);
    } finally {
      this.runtime.freeAll(allocs);
    }
  }

  /**
   * Drop a BM25 full-text search index over node `(label, property)`.
   */
  dropNodeFtsIndex(label: string, property: string): void {
    this.ensureOpen();
    const allocs: Allocation[] = [];
    const lbl = this.runtime.allocCString(label, allocs);
    const prop = this.runtime.allocCString(property, allocs);
    try {
      const rc = this.runtime.exports.lattice_node_fts_index_drop(this.handle, lbl.ptr, prop.ptr);
      this.runtime.checkError(rc);
    } finally {
      this.runtime.freeAll(allocs);
    }
  }

  /**
   * Check whether a BM25 full-text search index exists on node `(label, property)`.
   */
  hasNodeFtsIndex(label: string, property: string): boolean {
    this.ensureOpen();
    const allocs: Allocation[] = [];
    const lbl = this.runtime.allocCString(label, allocs);
    const prop = this.runtime.allocCString(property, allocs);
    const outPtr = this.runtime.allocZeroed(1, allocs);
    try {
      const rc = this.runtime.exports.lattice_node_fts_index_exists(
        this.handle,
        lbl.ptr,
        prop.ptr,
        outPtr
      );
      this.runtime.checkError(rc);
      return new Uint8Array(this.runtime.memory.buffer)[outPtr] !== 0;
    } finally {
      this.runtime.freeAll(allocs);
    }
  }

  /**
   * Declare a BM25 full-text search index over relationship `(edgeType, property)`.
   */
  createEdgeFtsIndex(edgeType: string, property: string, options?: FtsIndexOptions): void {
    this.ensureOpen();
    const allocs: Allocation[] = [];
    const et = this.runtime.allocCString(edgeType, allocs);
    const prop = this.runtime.allocCString(property, allocs);
    try {
      const rc = options
        ? this.runtime.exports.lattice_edge_fts_index_create_with_options(
            this.handle,
            et.ptr,
            prop.ptr,
            this.allocFtsIndexOptions(options, allocs)
          )
        : this.runtime.exports.lattice_edge_fts_index_create(this.handle, et.ptr, prop.ptr);
      this.runtime.checkError(rc);
    } finally {
      this.runtime.freeAll(allocs);
    }
  }

  /**
   * Drop a BM25 full-text search index over relationship `(edgeType, property)`.
   */
  dropEdgeFtsIndex(edgeType: string, property: string): void {
    this.ensureOpen();
    const allocs: Allocation[] = [];
    const et = this.runtime.allocCString(edgeType, allocs);
    const prop = this.runtime.allocCString(property, allocs);
    try {
      const rc = this.runtime.exports.lattice_edge_fts_index_drop(this.handle, et.ptr, prop.ptr);
      this.runtime.checkError(rc);
    } finally {
      this.runtime.freeAll(allocs);
    }
  }

  /**
   * Check whether a BM25 full-text search index exists on relationship `(edgeType, property)`.
   */
  hasEdgeFtsIndex(edgeType: string, property: string): boolean {
    this.ensureOpen();
    const allocs: Allocation[] = [];
    const et = this.runtime.allocCString(edgeType, allocs);
    const prop = this.runtime.allocCString(property, allocs);
    const outPtr = this.runtime.allocZeroed(1, allocs);
    try {
      const rc = this.runtime.exports.lattice_edge_fts_index_exists(
        this.handle,
        et.ptr,
        prop.ptr,
        outPtr
      );
      this.runtime.checkError(rc);
      return new Uint8Array(this.runtime.memory.buffer)[outPtr] !== 0;
    } finally {
      this.runtime.freeAll(allocs);
    }
  }

  /**
   * Declare a two-tier SQ8 + exact f32 HNSW vector index on node `(label, property)`.
   */
  createNodeVectorIndex(
    label: string,
    property: string,
    dimensions: number,
    options: VectorIndexOptions = {}
  ): void {
    this.ensureOpen();
    if (!Number.isInteger(dimensions) || dimensions < 1 || dimensions > 4096) {
      throw new RangeError('dimensions must be an integer between 1 and 4096');
    }
    const allocs: Allocation[] = [];
    const lbl = this.runtime.allocCString(label, allocs);
    const prop = this.runtime.allocCString(property, allocs);
    try {
      const rc = this.runtime.exports.lattice_node_vector_index_create(
        this.handle,
        lbl.ptr,
        prop.ptr,
        dimensions,
        vectorMetricCode(options.metric),
        options.m ?? 0,
        options.efConstruction ?? 0
      );
      this.runtime.checkError(rc);
    } finally {
      this.runtime.freeAll(allocs);
    }
  }

  /**
   * Drop a scoped HNSW vector index on node `(label, property)`.
   */
  dropNodeVectorIndex(label: string, property: string): void {
    this.ensureOpen();
    const allocs: Allocation[] = [];
    const lbl = this.runtime.allocCString(label, allocs);
    const prop = this.runtime.allocCString(property, allocs);
    try {
      const rc = this.runtime.exports.lattice_node_vector_index_drop(this.handle, lbl.ptr, prop.ptr);
      this.runtime.checkError(rc);
    } finally {
      this.runtime.freeAll(allocs);
    }
  }

  /**
   * Check whether a scoped HNSW vector index exists on node `(label, property)`.
   */
  hasNodeVectorIndex(label: string, property: string): boolean {
    this.ensureOpen();
    const allocs: Allocation[] = [];
    const lbl = this.runtime.allocCString(label, allocs);
    const prop = this.runtime.allocCString(property, allocs);
    const outPtr = this.runtime.allocZeroed(1, allocs);
    try {
      const rc = this.runtime.exports.lattice_node_vector_index_exists(
        this.handle,
        lbl.ptr,
        prop.ptr,
        outPtr
      );
      this.runtime.checkError(rc);
      return new Uint8Array(this.runtime.memory.buffer)[outPtr] !== 0;
    } finally {
      this.runtime.freeAll(allocs);
    }
  }

  /**
   * Generate a deterministic built-in hash embedding (`Float32Array`) matching Cypher `hashEmbed()`.
   */
  hashEmbed(text: string, dimensions = 128): Float32Array {
    this.ensureOpen();
    return this.runtime.hashEmbed(text, dimensions);
  }

  /**
   * Search the global or a scoped `(label, property)` HNSW vector index directly.
   */
  vectorSearch(
    vector: Float32Array | number[],
    options: VectorSearchOptions = {}
  ): VectorSearchResult[] {
    this.ensureOpen();
    const f32 = vector instanceof Float32Array ? vector : new Float32Array(vector);
    const hasLabel = options.label !== undefined;
    const hasProp = options.property !== undefined;
    if (hasLabel !== hasProp) {
      throw new TypeError('label and property must be provided together or both omitted');
    }

    const allocs: Allocation[] = [];
    const vecByteLen = f32.length * 4;
    const vecPtr = this.runtime.allocZeroed(vecByteLen, allocs);
    if (vecByteLen > 0) {
      const vecView = new DataView(this.runtime.memory.buffer, vecPtr, vecByteLen);
      for (let i = 0; i < f32.length; i++) {
        vecView.setFloat32(i * 4, f32[i]!, true);
      }
    }
    const resOutPtr = this.runtime.allocZeroed(4, allocs);
    let resHandle = 0;

    try {
      const k = options.k ?? 10;
      const ef = options.efSearch ?? 0;
      let rc: number;
      if (hasLabel) {
        const lbl = this.runtime.allocCString(options.label!, allocs);
        const prop = this.runtime.allocCString(options.property!, allocs);
        rc = this.runtime.exports.lattice_vector_search_index(
          this.handle,
          lbl.ptr,
          prop.ptr,
          vecPtr,
          f32.length,
          k,
          ef,
          resOutPtr
        );
      } else {
        rc = this.runtime.exports.lattice_vector_search(
          this.handle,
          vecPtr,
          f32.length,
          k,
          ef,
          resOutPtr
        );
      }
      this.runtime.checkError(rc);
      resHandle = new DataView(this.runtime.memory.buffer).getUint32(resOutPtr, true);
      if (!resHandle) return [];

      const count = this.runtime.exports.lattice_vector_result_count(resHandle);
      const itemScratch = this.runtime.allocZeroed(16, allocs); // [nodeId: u64 (0), dist: f32 (8)]
      const out: VectorSearchResult[] = new Array<VectorSearchResult>(count);
      for (let i = 0; i < count; i++) {
        this.runtime.checkError(
          this.runtime.exports.lattice_vector_result_get(
            resHandle,
            i,
            itemScratch,
            itemScratch + 8
          )
        );
        const v = new DataView(this.runtime.memory.buffer, itemScratch, 12);
        out[i] = {
          nodeId: v.getBigUint64(0, true),
          distance: v.getFloat32(8, true),
        };
      }
      return out;
    } finally {
      if (resHandle) {
        this.runtime.exports.lattice_vector_result_free(resHandle);
      }
      this.runtime.freeAll(allocs);
    }
  }

  /**
   * Search a declared BM25 full-text index directly.
   */
  ftsSearch(
    label: string,
    property: string,
    query: string,
    options: FtsSearchOptions = {}
  ): FtsSearchResult[] {
    this.ensureOpen();
    const allocs: Allocation[] = [];
    const lbl = this.runtime.allocCString(label, allocs);
    const prop = this.runtime.allocCString(property, allocs);
    const q = this.runtime.allocCString(query, allocs);
    const resOutPtr = this.runtime.allocZeroed(4, allocs);
    let resHandle = 0;

    try {
      const limit = options.limit ?? 10;
      const rc =
        options.fuzzyMaxDistance !== undefined && options.fuzzyMaxDistance > 0
          ? this.runtime.exports.lattice_fts_search_fuzzy(
              this.handle,
              lbl.ptr,
              prop.ptr,
              q.ptr,
              q.strLen,
              limit,
              options.fuzzyMaxDistance,
              options.fuzzyMinTermLength ?? 0,
              resOutPtr
            )
          : this.runtime.exports.lattice_fts_search(
              this.handle,
              lbl.ptr,
              prop.ptr,
              q.ptr,
              q.strLen,
              limit,
              resOutPtr
            );
      this.runtime.checkError(rc);
      resHandle = new DataView(this.runtime.memory.buffer).getUint32(resOutPtr, true);
      if (!resHandle) return [];

      const count = this.runtime.exports.lattice_fts_result_count(resHandle);
      const itemScratch = this.runtime.allocZeroed(16, allocs);
      const out: FtsSearchResult[] = new Array<FtsSearchResult>(count);
      for (let i = 0; i < count; i++) {
        this.runtime.checkError(
          this.runtime.exports.lattice_fts_result_get(resHandle, i, itemScratch, itemScratch + 8)
        );
        const v = new DataView(this.runtime.memory.buffer, itemScratch, 12);
        out[i] = {
          nodeId: v.getBigUint64(0, true),
          score: v.getFloat32(8, true),
        };
      }
      return out;
    } finally {
      if (resHandle) {
        this.runtime.exports.lattice_fts_result_free(resHandle);
      }
      this.runtime.freeAll(allocs);
    }
  }

  /**
   * Run Forward-Push Local Personalized PageRank (Andersen-Chung-Lang) over the live graph.
   */
  personalizedPageRank(
    seeds: Array<bigint | number | PprSeed>,
    options: PprOptions = {}
  ): PprNode[] {
    this.ensureOpen();
    const allocs: Allocation[] = [];
    const seedCount = seeds.length;
    let seedIdsPtr = 0;
    let seedWeightsPtr = 0;
    let hasCustomWeight = false;

    if (seedCount > 0) {
      seedIdsPtr = this.runtime.allocZeroed(seedCount * 8, allocs);
      seedWeightsPtr = this.runtime.allocZeroed(seedCount * 8, allocs);
      const idsView = new DataView(this.runtime.memory.buffer, seedIdsPtr, seedCount * 8);
      const weightsView = new DataView(this.runtime.memory.buffer, seedWeightsPtr, seedCount * 8);

      for (let i = 0; i < seedCount; i++) {
        const entry = seeds[i]!;
        if (typeof entry === 'bigint' || typeof entry === 'number') {
          idsView.setBigUint64(i * 8, BigInt(entry), true);
          weightsView.setFloat64(i * 8, 1.0, true);
        } else {
          idsView.setBigUint64(i * 8, BigInt(entry.nodeId), true);
          const w = entry.weight ?? 1.0;
          weightsView.setFloat64(i * 8, w, true);
          if (entry.weight !== undefined) hasCustomWeight = true;
        }
      }
    }

    const resOutPtr = this.runtime.allocZeroed(4, allocs);
    let resHandle = 0;

    try {
      const rc = this.runtime.exports.lattice_graph_ppr(
        this.handle,
        seedIdsPtr,
        hasCustomWeight ? seedWeightsPtr : 0,
        seedCount,
        options.damping ?? 0.85,
        options.epsilon ?? 1e-4,
        options.maxHops ?? 3,
        options.maxResults ?? 50,
        options.penalizeHubs ? 1 : 0,
        resOutPtr
      );
      this.runtime.checkError(rc);
      resHandle = new DataView(this.runtime.memory.buffer).getUint32(resOutPtr, true);
      if (!resHandle) return [];

      const count = this.runtime.exports.lattice_ppr_result_count(resHandle);
      const scratch = this.runtime.allocZeroed(24, allocs); // id(0..8), score(8..16), hop(16..18), isSeed(18)
      const out: PprNode[] = new Array<PprNode>(count);

      for (let i = 0; i < count; i++) {
        this.runtime.checkError(
          this.runtime.exports.lattice_ppr_result_get(
            resHandle,
            i,
            scratch,
            scratch + 8,
            scratch + 16,
            scratch + 18
          )
        );
        const v = new DataView(this.runtime.memory.buffer, scratch, 20);
        out[i] = {
          nodeId: v.getBigUint64(0, true),
          score: v.getFloat64(8, true),
          hop: v.getUint16(16, true),
          isSeed: v.getUint8(18) !== 0,
        };
      }
      return out;
    } finally {
      if (resHandle) {
        this.runtime.exports.lattice_ppr_result_free(resHandle);
      }
      this.runtime.freeAll(allocs);
    }
  }

  /**
   * One-call hybrid GraphRAG context retrieval fusing BM25 FTS, HNSW vector search,
   * Reciprocal Rank Fusion, and Forward-Push Personalized PageRank under a token budget.
   */
  retrieveContext(optionsOrQuery: ContextOptions | string = {}): ContextResult {
    this.ensureOpen();
    const options: ContextOptions =
      typeof optionsOrQuery === 'string'
        ? { query: optionsOrQuery, useHashEmbed: true }
        : optionsOrQuery;

    const allocs: Allocation[] = [];
    const queryBytes = options.query !== undefined ? textEncoder.encode(options.query) : null;
    const queryAlloc = queryBytes ? this.runtime.allocBytes(queryBytes, allocs) : { ptr: 0, len: 0 };

    const ftsLblPtr = options.ftsLabel ? this.runtime.allocCString(options.ftsLabel, allocs).ptr : 0;
    const ftsPropPtr = options.ftsProperty
      ? this.runtime.allocCString(options.ftsProperty, allocs).ptr
      : 0;
    const vecLblPtr = options.vectorLabel
      ? this.runtime.allocCString(options.vectorLabel, allocs).ptr
      : 0;
    const vecPropPtr = options.vectorProperty
      ? this.runtime.allocCString(options.vectorProperty, allocs).ptr
      : 0;
    const recencyPropPtr = options.recencyProperty
      ? this.runtime.allocCString(options.recencyProperty, allocs).ptr
      : 0;
    const importancePropPtr = options.importanceProperty
      ? this.runtime.allocCString(options.importanceProperty, allocs).ptr
      : 0;

    let queryVecPtr = 0;
    let queryVecDims = 0;
    if (options.queryVector !== undefined) {
      const f32 =
        options.queryVector instanceof Float32Array
          ? options.queryVector
          : new Float32Array(options.queryVector);
      queryVecDims = f32.length;
      if (queryVecDims > 0) {
        queryVecPtr = this.runtime.allocZeroed(queryVecDims * 4, allocs);
        const vv = new DataView(this.runtime.memory.buffer, queryVecPtr, queryVecDims * 4);
        for (let i = 0; i < queryVecDims; i++) {
          vv.setFloat32(i * 4, f32[i]!, true);
        }
      }
    }

    const seedCount = options.seeds?.length ?? 0;
    let seedsPtr = 0;
    if (seedCount > 0 && options.seeds) {
      seedsPtr = this.runtime.allocZeroed(seedCount * 8, allocs);
      const sv = new DataView(this.runtime.memory.buffer, seedsPtr, seedCount * 8);
      for (let i = 0; i < seedCount; i++) {
        sv.setBigUint64(i * 8, BigInt(options.seeds[i]!), true);
      }
    }

    const optsPtr = this.runtime.allocZeroed(SIZEOF_CONTEXT_OPTIONS_V2, allocs);
    const ov = new DataView(this.runtime.memory.buffer, optsPtr, SIZEOF_CONTEXT_OPTIONS_V2);

    const hasAsOf = options.asOfMs !== undefined;
    const hasRefTime = options.referenceTimeMs !== undefined;
    const halfLife =
      options.recencyHalfLifeMs !== undefined ? BigInt(options.recencyHalfLifeMs) : 0n;

    ov.setUint32(0, SIZEOF_CONTEXT_OPTIONS_V2, true);
    ov.setUint32(4, queryAlloc.ptr, true);
    ov.setUint32(8, queryAlloc.len, true);
    ov.setUint32(12, ftsLblPtr, true);
    ov.setUint32(16, ftsPropPtr, true);
    ov.setUint32(20, queryVecPtr, true);
    ov.setUint32(24, queryVecDims, true);
    ov.setUint32(28, vecLblPtr, true);
    ov.setUint32(32, vecPropPtr, true);
    ov.setUint32(36, seedsPtr, true);
    ov.setUint32(40, seedCount, true);
    ov.setFloat64(48, options.damping ?? 0.85, true);
    ov.setFloat64(56, options.epsilon ?? 1e-4, true);
    ov.setUint16(64, options.maxHops ?? 2, true);
    ov.setUint32(68, options.maxNodes ?? 25, true);
    ov.setUint32(72, options.maxTokens ?? 2000, true);
    ov.setUint8(76, (options.penalizeHubs ?? true) ? 1 : 0);
    ov.setUint8(77, (options.useHashEmbed ?? false) ? 1 : 0);
    ov.setUint8(78, (options.activeOnly ?? false) ? 1 : 0);
    ov.setUint8(79, hasAsOf ? 1 : 0);
    ov.setBigInt64(80, hasAsOf ? BigInt(options.asOfMs!) : 0n, true);
    ov.setBigUint64(88, halfLife < 0n ? 0n : halfLife, true);
    ov.setUint8(96, hasRefTime ? 1 : 0);
    ov.setBigInt64(104, hasRefTime ? BigInt(options.referenceTimeMs!) : 0n, true);
    ov.setUint32(112, recencyPropPtr, true);
    ov.setUint32(116, importancePropPtr, true);
    ov.setFloat64(120, options.importanceWeight ?? 0.0, true);

    const resOutPtr = this.runtime.allocZeroed(4, allocs);
    let resHandle = 0;

    try {
      const rc = this.runtime.exports.lattice_retrieve_context_v2(this.handle, optsPtr, resOutPtr);
      this.runtime.checkError(rc);
      resHandle = new DataView(this.runtime.memory.buffer).getUint32(resOutPtr, true);
      if (!resHandle) {
        return { nodes: [], edges: [], text: '', estimatedTokens: 0, truncated: false };
      }

      const jsonScratch = this.runtime.allocZeroed(8, allocs);
      this.runtime.checkError(
        this.runtime.exports.lattice_context_result_json(resHandle, jsonScratch, jsonScratch + 4)
      );
      const jv = new DataView(this.runtime.memory.buffer, jsonScratch, 8);
      const jsonPtr = jv.getUint32(0, true);
      const jsonLen = jv.getUint32(4, true);
      const parsed = (
        jsonPtr && jsonLen > 0
          ? JSON.parse(
              textDecoder.decode(new Uint8Array(this.runtime.memory.buffer, jsonPtr, jsonLen))
            )
          : {}
      ) as {
        nodes?: Array<{ labels?: string[]; properties?: Record<string, unknown> }>;
        edges?: Array<{ type?: string; properties?: Record<string, unknown> }>;
        text?: string;
        rendered_text?: string;
        estimated_tokens?: number;
        truncated?: boolean;
      };

      const nodeCount = this.runtime.exports.lattice_context_result_node_count(resHandle);
      const nodes: ContextNode[] = new Array<ContextNode>(nodeCount);
      const nScratch = this.runtime.allocZeroed(24, allocs);

      for (let i = 0; i < nodeCount; i++) {
        this.runtime.checkError(
          this.runtime.exports.lattice_context_result_get_node(
            resHandle,
            i,
            nScratch,
            nScratch + 8,
            nScratch + 16,
            nScratch + 18
          )
        );
        const nv = new DataView(this.runtime.memory.buffer, nScratch, 20);
        const jn = parsed.nodes?.[i];
        nodes[i] = {
          id: nv.getBigUint64(0, true),
          score: nv.getFloat64(8, true),
          hop: nv.getUint16(16, true),
          isSeed: nv.getUint8(18) !== 0,
          labels: jn?.labels ?? [],
          properties: jn?.properties ?? {},
        };
      }

      const edgeCount = this.runtime.exports.lattice_context_result_edge_count(resHandle);
      const edges: ContextEdge[] = new Array<ContextEdge>(edgeCount);
      const eScratch = this.runtime.allocZeroed(32, allocs);

      for (let i = 0; i < edgeCount; i++) {
        this.runtime.checkError(
          this.runtime.exports.lattice_context_result_get_edge(
            resHandle,
            i,
            eScratch,
            eScratch + 8,
            eScratch + 16,
            eScratch + 24,
            eScratch + 28
          )
        );
        const ev = new DataView(this.runtime.memory.buffer, eScratch, 32);
        const typePtr = ev.getUint32(24, true);
        const typeLen = ev.getUint32(28, true);
        const je = parsed.edges?.[i];
        edges[i] = {
          id: ev.getBigUint64(0, true),
          sourceId: ev.getBigUint64(8, true),
          targetId: ev.getBigUint64(16, true),
          type:
            je?.type ??
            (typePtr && typeLen > 0
              ? textDecoder.decode(new Uint8Array(this.runtime.memory.buffer, typePtr, typeLen))
              : ''),
          properties: je?.properties ?? {},
        };
      }

      return {
        nodes,
        edges,
        text: parsed.text ?? parsed.rendered_text ?? '',
        estimatedTokens: parsed.estimated_tokens ?? 0,
        truncated: parsed.truncated ?? false,
      };
    } finally {
      if (resHandle) {
        this.runtime.exports.lattice_context_result_free(resHandle);
      }
      this.runtime.freeAll(allocs);
    }
  }

  /**
   * Materialize or incrementally refresh the multi-level Leiden `:Community` hierarchy for Global GraphRAG.
   *
   * Unchanged communities preserve custom summaries and `dirty = false`; `db.retrieveContext()`
   * automatically blends Global `:Community` themes with Local Personalized PageRank neighborhoods.
   */
  refreshHierarchy(options: HierarchyOptions = {}): HierarchyStats {
    this.ensureOpen();
    const allocs: Allocation[] = [];
    const labelPtr = options.label ? this.runtime.allocCString(options.label, allocs).ptr : 0;
    const relPtr = options.relationshipType
      ? this.runtime.allocCString(options.relationshipType, allocs).ptr
      : 0;
    const optsPtr = this.runtime.allocZeroed(SIZEOF_HIERARCHY_OPTIONS, allocs);
    const statsPtr = this.runtime.allocZeroed(SIZEOF_HIERARCHY_STATS, allocs);

    const disableIncremental =
      options.disableIncremental ??
      (options.incremental !== undefined ? !options.incremental : false);

    const ov = new DataView(this.runtime.memory.buffer, optsPtr, SIZEOF_HIERARCHY_OPTIONS);
    ov.setUint32(0, SIZEOF_HIERARCHY_OPTIONS, true);
    ov.setUint8(4, options.levels ?? 0);
    ov.setFloat64(8, options.baseResolution ?? 0.0, true);
    ov.setFloat64(16, options.resolutionScale ?? 0.0, true);
    ov.setUint32(24, labelPtr, true);
    ov.setUint32(28, relPtr, true);
    ov.setUint32(32, options.summaryMaxEntities ?? 0, true);
    ov.setUint8(36, disableIncremental ? 1 : 0);

    try {
      const rc = this.runtime.exports.lattice_refresh_hierarchy(this.handle, optsPtr, statsPtr);
      this.runtime.checkError(rc);
      const sv = new DataView(this.runtime.memory.buffer, statsPtr, SIZEOF_HIERARCHY_STATS);
      return {
        levelsBuilt: sv.getUint32(0, true),
        communitiesCreated: sv.getUint32(4, true),
        communitiesUpdated: sv.getUint32(8, true),
        communitiesUnchanged: sv.getUint32(12, true),
        communitiesRemoved: sv.getUint32(16, true),
        modularity: sv.getFloat64(24, true),
      };
    } finally {
      this.runtime.freeAll(allocs);
    }
  }

  /**
   * Attach a custom (e.g. LLM-generated) thematic summary to a `:Community` node,
   * clearing `dirty = false` and stamping `summarized_at`.
   */
  setCommunitySummary(communityNodeId: bigint | number, summary: string): void {
    this.ensureOpen();
    if (typeof summary !== 'string') {
      throw new TypeError('summary must be a string');
    }
    const allocs: Allocation[] = [];
    const summaryBytes = textEncoder.encode(summary);
    const summaryAlloc = this.runtime.allocBytes(summaryBytes, allocs);
    try {
      const rc = this.runtime.exports.lattice_set_community_summary(
        this.handle,
        BigInt(communityNodeId),
        summaryAlloc.ptr,
        summaryAlloc.len
      );
      this.runtime.checkError(rc);
    } finally {
      this.runtime.freeAll(allocs);
    }
  }

  /**
   * Quiesce committed writes and export the database's `LSM1` page/block manifest (`Uint8Array`).
   */
  snapshotManifest(): Uint8Array {
    this.ensureOpen();
    const allocs: Allocation[] = [];
    const outScratch = this.runtime.allocZeroed(8, allocs);
    try {
      const rc = this.runtime.exports.lattice_database_snapshot_manifest(
        this.handle,
        outScratch,
        outScratch + 4
      );
      this.runtime.checkError(rc);
      return readOwnedBytes(this.runtime, outScratch);
    } finally {
      this.runtime.freeAll(allocs);
    }
  }

  /**
   * Quiesce committed writes and export a compact `LSD1` binary page delta relative to
   * `baseManifest` (or a full bootstrap `LSD1` snapshot when `baseManifest` is omitted/`null`).
   */
  snapshotDiff(baseManifest?: Uint8Array | ArrayBuffer | null): Uint8Array {
    this.ensureOpen();
    const allocs: Allocation[] = [];
    const baseAlloc =
      baseManifest != null
        ? this.runtime.allocBytes(toUint8Array(baseManifest), allocs)
        : { ptr: 0, len: 0 };
    const outScratch = this.runtime.allocZeroed(8, allocs);
    try {
      const rc = this.runtime.exports.lattice_database_snapshot_diff(
        this.handle,
        baseAlloc.ptr,
        baseAlloc.len,
        outScratch,
        outScratch + 4
      );
      this.runtime.checkError(rc);
      return readOwnedBytes(this.runtime, outScratch);
    } finally {
      this.runtime.freeAll(allocs);
    }
  }

  /**
   * Create an instant Copy-on-Write writable in-memory fork of this database.
   *
   * Unmodified 4 KB pages are shared via reference counting; mutations on either
   * handle allocate only modified pages and have independent close lifetimes.
   */
  fork(): LatticeDatabase {
    this.ensureOpen();
    const allocs: Allocation[] = [];
    const forkOutPtr = this.runtime.allocZeroed(4, allocs);
    try {
      const rc = this.runtime.exports.lattice_database_fork(this.handle, forkOutPtr);
      this.runtime.checkError(rc);
      const forkHandle = new DataView(this.runtime.memory.buffer).getUint32(forkOutPtr, true);
      if (!forkHandle) {
        throw new LatticeError('lattice_database_fork returned null handle', LatticeErrorCode.Error);
      }
      return new LatticeDatabase(this.runtime, forkHandle, ':memory:', null, {
        ...this.options,
        readOnly: false,
        storage: undefined,
      });
    } finally {
      this.runtime.freeAll(allocs);
    }
  }

  /**
   * Compute a structured graph delta of this database (`branch`) relative to `base`.
   */
  diff(base: LatticeDatabase): GraphDiff {
    this.ensureOpen();
    if (!(base instanceof LatticeDatabase)) {
      throw new TypeError('base must be a LatticeDatabase instance');
    }
    base.ensureOpen();
    if (this.runtime !== base.runtime) {
      throw new LatticeError(
        'diff requires both databases to belong to the same WASM runtime instance',
        LatticeErrorCode.InvalidArg
      );
    }

    const allocs: Allocation[] = [];
    const outScratch = this.runtime.allocZeroed(8, allocs);
    try {
      const rc = this.runtime.exports.lattice_database_diff_json(
        this.handle,
        base.handle,
        outScratch,
        outScratch + 4
      );
      this.runtime.checkError(rc);
      const v = new DataView(this.runtime.memory.buffer, outScratch, 8);
      const jsonPtr = v.getUint32(0, true);
      const jsonLen = v.getUint32(4, true);
      if (!jsonPtr || jsonLen === 0) {
        return {
          is_empty: true,
          summary: {
            nodes_added: 0,
            nodes_modified: 0,
            nodes_deleted: 0,
            edges_added: 0,
            edges_modified: 0,
            edges_deleted: 0,
          },
          nodes_added: [],
          nodes_modified: [],
          nodes_deleted: [],
          edges_added: [],
          edges_modified: [],
          edges_deleted: [],
        };
      }
      try {
        const jsonStr = textDecoder.decode(
          new Uint8Array(this.runtime.memory.buffer, jsonPtr, jsonLen)
        );
        return JSON.parse(jsonStr) as GraphDiff;
      } finally {
        this.runtime.exports.lattice_free_string(jsonPtr);
      }
    } finally {
      this.runtime.freeAll(allocs);
    }
  }

  /**
   * Atomically merge committed mutations from `fork` into this database inside a
   * single ACID read-write transaction, remapping concurrent fork node IDs cleanly.
   */
  mergeFork(fork: LatticeDatabase): MergeStats {
    this.ensureOpen();
    if (!(fork instanceof LatticeDatabase)) {
      throw new TypeError('fork must be a LatticeDatabase instance');
    }
    fork.ensureOpen();
    if (this.runtime !== fork.runtime) {
      throw new LatticeError(
        'mergeFork requires both databases to belong to the same WASM runtime instance',
        LatticeErrorCode.InvalidArg
      );
    }

    const allocs: Allocation[] = [];
    const statsPtr = this.runtime.allocZeroed(SIZEOF_MERGE_STATS, allocs);
    try {
      const rc = this.runtime.exports.lattice_database_merge_fork(
        this.handle,
        fork.handle,
        statsPtr
      );
      this.runtime.checkError(rc);
      const v = new DataView(this.runtime.memory.buffer, statsPtr, SIZEOF_MERGE_STATS);
      return {
        nodesAdded: v.getBigUint64(0, true),
        nodesModified: v.getBigUint64(8, true),
        nodesDeleted: v.getBigUint64(16, true),
        edgesAdded: v.getBigUint64(24, true),
        edgesModified: v.getBigUint64(32, true),
        edgesDeleted: v.getBigUint64(40, true),
      };
    } finally {
      this.runtime.freeAll(allocs);
    }
  }

  /**
   * Run a WAL checkpoint (`'passive'`, `'full'`, or `'truncate'`).
   */
  checkpoint(mode: CheckpointMode = 'truncate'): CheckpointStats {
    this.ensureOpen();
    const modeCode = checkpointModeCode(mode);
    const allocs: Allocation[] = [];
    const statsPtr = this.runtime.allocZeroed(SIZEOF_CHECKPOINT_STATS, allocs);
    try {
      const rc = this.runtime.exports.lattice_checkpoint(this.handle, modeCode, statsPtr);
      this.runtime.checkError(rc);
      const v = new DataView(this.runtime.memory.buffer, statsPtr, SIZEOF_CHECKPOINT_STATS);
      return {
        pagesFlushed: v.getUint32(0, true),
        durationNs: v.getBigUint64(8, true),
        checkpointLsn: v.getBigUint64(16, true),
        walTruncated: v.getUint8(24) !== 0,
      };
    } finally {
      this.runtime.freeAll(allocs);
    }
  }

  /**
   * Repack fragmented (<50% live) packed small-blob chunks without rewriting graph records.
   */
  blobsGc(): BlobsGcStats {
    this.ensureOpen();
    if (!this.runtime.exports.lattice_blobs_gc) {
      throw new LatticeError(
        'lattice_blobs_gc is not exported by the loaded WASM module',
        LatticeErrorCode.Unsupported
      );
    }
    const allocs: Allocation[] = [];
    const scratch = this.runtime.allocZeroed(16, allocs);
    try {
      const rc = this.runtime.exports.lattice_blobs_gc(this.handle, scratch, scratch + 8);
      this.runtime.checkError(rc);
      const v = new DataView(this.runtime.memory.buffer, scratch, 16);
      return {
        chunksCompacted: Number(v.getBigUint64(0, true)),
        bytesReclaimed: Number(v.getBigUint64(8, true)),
      };
    } finally {
      this.runtime.freeAll(allocs);
    }
  }

  /**
   * Export a structured JSON observability metrics snapshot.
   */
  metrics(): DatabaseMetrics {
    this.ensureOpen();
    const allocs: Allocation[] = [];
    const outScratch = this.runtime.allocZeroed(8, allocs);
    try {
      const rc = this.runtime.exports.lattice_database_metrics_json(
        this.handle,
        outScratch,
        outScratch + 4
      );
      this.runtime.checkError(rc);
      const v = new DataView(this.runtime.memory.buffer, outScratch, 8);
      const ptr = v.getUint32(0, true);
      const len = v.getUint32(4, true);
      if (!ptr || len === 0) return {} as DatabaseMetrics;
      try {
        return JSON.parse(
          textDecoder.decode(new Uint8Array(this.runtime.memory.buffer, ptr, len))
        ) as DatabaseMetrics;
      } finally {
        this.runtime.exports.lattice_free_string(ptr);
      }
    } finally {
      this.runtime.freeAll(allocs);
    }
  }

  /**
   * Export Prometheus / OpenMetrics text exposition telemetry.
   */
  metricsPrometheus(): string {
    this.ensureOpen();
    const allocs: Allocation[] = [];
    const outScratch = this.runtime.allocZeroed(8, allocs);
    try {
      const rc = this.runtime.exports.lattice_database_metrics_prometheus(
        this.handle,
        outScratch,
        outScratch + 4
      );
      this.runtime.checkError(rc);
      const v = new DataView(this.runtime.memory.buffer, outScratch, 8);
      const ptr = v.getUint32(0, true);
      const len = v.getUint32(4, true);
      if (!ptr || len === 0) return '';
      try {
        return textDecoder.decode(new Uint8Array(this.runtime.memory.buffer, ptr, len));
      } finally {
        this.runtime.exports.lattice_free_string(ptr);
      }
    } finally {
      this.runtime.freeAll(allocs);
    }
  }

  /**
   * Export the entire database as a self-contained `.ltdb` binary `Uint8Array`
   * (compatible with the native LatticeDB CLI, Studio, Python, TypeScript, Go, Java, and Swift SDKs).
   */
  serialize(): Uint8Array {
    this.ensureOpen();
    const allocs: Allocation[] = [];
    const outScratch = this.runtime.allocZeroed(8, allocs);
    try {
      const rc = this.runtime.exports.lattice_serialize(this.handle, outScratch, outScratch + 4);
      this.runtime.checkError(rc);
      const v = new DataView(this.runtime.memory.buffer, outScratch, 8);
      const ptr = v.getUint32(0, true);
      const len = v.getUint32(4, true);
      if (!ptr || len === 0) return new Uint8Array(0);
      try {
        return new Uint8Array(this.runtime.memory.buffer, ptr, len).slice();
      } finally {
        this.runtime.exports.lattice_free_bytes(ptr, len);
      }
    } finally {
      this.runtime.freeAll(allocs);
    }
  }

  /**
   * Checkpoint pending WAL frames and persist the clean `.ltdb` database image
   * to the configured `StorageAdapter` (e.g., `OpfsStorageAdapter` or `IndexedDBStorageAdapter`).
   */
  async persist(storageOverride?: StorageAdapter, keyOverride?: string): Promise<void> {
    this.ensureOpen();
    const targetStorage = storageOverride ?? this.storage;
    if (!targetStorage) {
      throw new LatticeError(
        'No StorageAdapter configured; pass `{ storage }` to LatticeDatabase.open() or db.persist(storage)',
        LatticeErrorCode.InvalidArg
      );
    }
    const targetKey = keyOverride ?? this.storageKey;

    if (this.vfsPath && !(this.options.readOnly ?? false)) {
      this.checkpoint('truncate');
      const vfsBytes = this.runtime.vfs.readFile(this.vfsPath);
      if (vfsBytes) {
        await targetStorage.write(targetKey, vfsBytes);
        await targetStorage.delete(`${targetKey}-wal`);
        return;
      }
    }

    const bytes = this.serialize();
    await targetStorage.write(targetKey, bytes);
    await targetStorage.delete(`${targetKey}-wal`);
  }

  /**
   * Close the database handle, folding any active WAL into the WASI virtual filesystem
   * synchronously and flushing to `options.storage` if attached.
   */
  close(): Promise<void> {
    if (this.closed || !this.handle) {
      return Promise.resolve();
    }
    const handleToClose = this.handle;
    const rc = this.runtime.exports.lattice_close(handleToClose);
    if (rc !== LatticeErrorCode.Ok) {
      if (rc === LatticeErrorCode.IoError) {
        this.handle = 0;
        this.closed = true;
      }
      this.runtime.checkError(rc);
    }
    this.handle = 0;
    this.closed = true;

    if (this.storage && this.vfsPath && !(this.options.readOnly ?? false)) {
      const finalBytes = this.runtime.vfs.readFile(this.vfsPath);
      if (finalBytes) {
        return this.storage
          .write(this.storageKey, finalBytes)
          .then(() => this.storage!.delete(`${this.storageKey}-wal`));
      }
    }
    return Promise.resolve();
  }
}

/**
 * Convenience alias for `LatticeDatabase`.
 */
export const LatticeWasm = LatticeDatabase;

/**
 * Convenience alias matching `@hajewski/latticedb`'s `Database` export.
 */
export const Database = LatticeDatabase;
