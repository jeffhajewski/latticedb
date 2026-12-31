/**
 * High-level FFI wrapper with error handling and type conversion.
 *
 * This module provides an ergonomic TypeScript interface to the raw C bindings.
 */

import koffi from 'koffi';
import { getBindings, LatticeBindings } from './bindings';
import {
  LatticeErrorCode,
  QueryErrorStage,
  LatticeTxnMode,
  LatticeValueType,
  LatticeSyncMode,
  LatticeFullFsync,
  LatticeVectorMetric,
  LatticeVectorQuantization,
  LatticeChangefeedRetention,
  LatticeCheckpointMode,
} from './types';
import { Span } from '../types';
import type {
  AssertTemporalEdgeOptions,
  BackupStats,
  BatchEdgeSpec,
  BlobsGcStats,
  CheckpointStats,
  ContextEdge,
  ContextNode,
  ContextOptions,
  ContextResult,
  CreateNodeOptions,
  DatabaseMetrics,
  Edge,
  EntityMatchKind,
  ForgetClosureOptions,
  ForgetClosureStats,
  FtsIndexOptions,
  GraphDiff,
  HierarchyOptions,
  HierarchyStats,
  IndexOptions,
  IndexStats,
  MergeStats,
  PprNode,
  PprOptions,
  PprSeed,
  PropertyValue,
  ResolveEntityOptions,
  ResolveEntityResult,
  SnapshotDeltaInfo,
  StreamRecord,
  TemporalEdgeResult,
  UpsertNodeResult,
} from '../types';

export {
  isLibraryAvailable,
  getLibraryPath,
  resolveLibraryPath,
  isElectronRuntime,
  ELECTRON_ASAR_UNPACK_GLOB,
} from './library';
export {
  LatticeErrorCode,
  QueryErrorStage,
  LatticeTxnMode,
  LatticeValueType,
  LatticeSyncMode,
  LatticeFullFsync,
  LatticeVectorMetric,
  LatticeVectorQuantization,
  LatticeChangefeedRetention,
  LatticeCheckpointMode,
} from './types';

/** Why a vector call fails on a database that has no vector index. */
const NO_VECTOR_INDEX_MESSAGE =
  'the database was created without a vector index; open it with enableVectors: true and ' +
  'vectorDimensions to add one';

/**
 * Error class for Lattice operations.
 */
export class LatticeError extends Error {
  constructor(
    message: string,
    public readonly code: LatticeErrorCode
  ) {
    super(message);
    this.name = 'LatticeError';
  }
}

/**
 * The changefeed no longer holds the events after the position read from:
 * its retention policy, or a trim, dropped them, so the reader has missed
 * changes. Reading from `afterSequence: 0n` starts at the oldest event held.
 * Its code is `LatticeErrorCode.NotFound`.
 */
export class LatticeChangesTrimmedError extends LatticeError {
  constructor(message: string) {
    super(message, LatticeErrorCode.NotFound);
    this.name = 'LatticeChangesTrimmedError';
  }
}

/**
 * Query error source location.
 */
export interface QueryErrorLocation {
  line: number;
  column: number;
  length: number;
}

/**
 * Rich query execution error with stage-aware diagnostics.
 */
export class LatticeQueryError extends LatticeError {
  constructor(
    message: string,
    code: LatticeErrorCode,
    public readonly stage: QueryErrorStage,
    public readonly diagnosticCode?: string,
    public readonly location?: QueryErrorLocation
  ) {
    super(message, code);
    this.name = 'LatticeQueryError';
  }
}

/**
 * Opaque handle to a database.
 */
export type DatabaseHandle = unknown;

/**
 * Opaque handle to a transaction.
 */
export type TransactionHandle = unknown;

/**
 * Opaque handle to a query.
 */
export type QueryHandle = unknown;

/**
 * Opaque handle to a result set.
 */
export type ResultHandle = unknown;

/**
 * Opaque handle to vector search results.
 */
export type VectorResultHandle = unknown;

/**
 * Opaque handle to FTS results.
 */
export type FtsResultHandle = unknown;

/**
 * Opaque handle to edge results.
 */
export type EdgeResultHandle = unknown;

/**
 * Opaque handle to a stream batch.
 */
export type StreamBatchHandle = unknown;

/**
 * Opaque handle to an embedding client.
 */
export type EmbeddingClientHandle = unknown;

/**
 * When a commit waits for the disk: `'full'` syncs the log on every commit;
 * `'normal'` hands it to the operating system and returns.
 */
export type SyncMode = 'full' | 'normal';

/**
 * How a vector index measures distance.
 */
export type VectorMetric = 'cosine' | 'euclidean' | 'dot_product';

/**
 * Hot-tier vector quantization paired with cold exact `f32` storage.
 * `'bq1'` requires `dimensions >= 1024`.
 */
export type VectorQuantization = 'sq8' | 'sq4' | 'bq1' | 'f32';

/**
 * How much of the changefeed to keep: `'all'`, `'off'`, `'last:<events>'`, or
 * `'age:<duration>'` with a duration such as `'500ms'`, `'90s'`, `'30m'`,
 * `'12h'` or `'7d'`.
 */
export type ChangefeedRetention = 'all' | 'off' | `last:${number}` | `age:${string}`;

/**
 * The changefeed's retention policy and the events it holds.
 */
export interface ChangefeedStatus {
  /** The policy in force, in the form `ChangefeedRetention` takes. */
  retention: ChangefeedRetention;
  /** The oldest event held, or null when the changefeed holds none. */
  oldestSequence: bigint | null;
  /** The last sequence handed to an event, 0n if none ever was. */
  lastSequence: bigint;
}

const U64_MAX = (BigInt(1) << BigInt(64)) - BigInt(1);
// Longest suffix first, so "ms" is not read as "s".
const DURATION_UNITS: Array<[string, bigint]> = [
  ['ms', BigInt(1)],
  ['s', BigInt(1000)],
  ['m', BigInt(60_000)],
  ['h', BigInt(3_600_000)],
  ['d', BigInt(86_400_000)],
];

/** Turn a policy such as `'last:1000'` into the C API's mode and value. */
export function changefeedRetentionCode(policy: ChangefeedRetention | undefined): [number, bigint] {
  if (policy === undefined) {
    return [LatticeChangefeedRetention.Default, BigInt(0)];
  }
  if (typeof policy === 'string') {
    const lowered = policy.toLowerCase();
    if (lowered === 'all') {
      return [LatticeChangefeedRetention.All, BigInt(0)];
    }
    if (lowered === 'off') {
      return [LatticeChangefeedRetention.Off, BigInt(0)];
    }
    if (policy.startsWith('last:')) {
      const digits = policy.slice(5);
      if (/^[0-9]+$/.test(digits)) {
        const n = BigInt(digits);
        if (n > BigInt(0) && n <= U64_MAX) {
          return [LatticeChangefeedRetention.Last, n];
        }
      }
    } else if (policy.startsWith('age:')) {
      const text = policy.slice(4);
      for (const [suffix, ms] of DURATION_UNITS) {
        const number = text.slice(0, text.length - suffix.length);
        if (text.endsWith(suffix) && /^[0-9]+$/.test(number)) {
          const value = BigInt(number) * ms;
          if (value > BigInt(0) && value <= U64_MAX) {
            return [LatticeChangefeedRetention.Age, value];
          }
          break;
        }
      }
    }
  }
  throw new TypeError(
    "changefeedRetention must be 'all', 'off', 'last:<events>' or 'age:<duration>' " +
      `(such as 'age:7d', 'age:12h', 'age:500ms'), not ${String(policy)}`
  );
}

function changefeedRetentionText(mode: number, value: bigint): ChangefeedRetention {
  switch (mode) {
    case LatticeChangefeedRetention.Off:
      return 'off';
    case LatticeChangefeedRetention.Last:
      return `last:${value}` as ChangefeedRetention;
    case LatticeChangefeedRetention.Age: {
      for (const [suffix, ms] of DURATION_UNITS.slice(1).reverse()) {
        if (value % ms === BigInt(0)) {
          return `age:${value / ms}${suffix}` as ChangefeedRetention;
        }
      }
      return `age:${value}ms` as ChangefeedRetention;
    }
    default:
      return 'all';
  }
}

/**
 * How a checkpoint folds the log into the database file. `'passive'` writes
 * the changed pages unless one is in use, and leaves the log in place;
 * `'full'` writes every changed page and leaves the log in place;
 * `'truncate'` does what `'full'` does and then empties the log.
 */
export type CheckpointMode = 'passive' | 'full' | 'truncate';

function syncModeCode(mode: SyncMode | undefined): number {
  switch (mode) {
    case undefined:
      return LatticeSyncMode.Default;
    case 'full':
      return LatticeSyncMode.Full;
    case 'normal':
      return LatticeSyncMode.Normal;
    default:
      throw new TypeError(`syncMode must be 'full' or 'normal', not ${String(mode)}`);
  }
}

function fullFsyncCode(fullFsync: boolean | undefined): number {
  if (fullFsync === undefined) {
    return LatticeFullFsync.Default;
  }
  return fullFsync ? LatticeFullFsync.On : LatticeFullFsync.Off;
}

function vectorMetricCode(metric: VectorMetric | undefined): number {
  switch (metric) {
    case undefined:
      return LatticeVectorMetric.Default;
    case 'cosine':
      return LatticeVectorMetric.Cosine;
    case 'euclidean':
      return LatticeVectorMetric.Euclidean;
    case 'dot_product':
      return LatticeVectorMetric.DotProduct;
    default:
      throw new TypeError(
        `vectorMetric must be 'cosine', 'euclidean' or 'dot_product', not ${String(metric)}`
      );
  }
}

function vectorQuantizationCode(quantization: VectorQuantization | undefined): number {
  switch (quantization) {
    case undefined:
      return LatticeVectorQuantization.Default;
    case 'sq8':
      return LatticeVectorQuantization.Sq8;
    case 'sq4':
      return LatticeVectorQuantization.Sq4;
    case 'bq1':
      return LatticeVectorQuantization.Bq1;
    case 'f32':
      return LatticeVectorQuantization.F32;
    default:
      throw new TypeError(
        `vectorQuantization must be 'sq8', 'sq4', 'bq1' or 'f32', not ${String(quantization)}`
      );
  }
}

function checkpointModeCode(mode: CheckpointMode): number {
  switch (mode) {
    case 'passive':
      return LatticeCheckpointMode.Passive;
    case 'full':
      return LatticeCheckpointMode.Full;
    case 'truncate':
      return LatticeCheckpointMode.Truncate;
    default:
      throw new TypeError(
        `checkpoint mode must be 'passive', 'full' or 'truncate', not ${String(mode)}`
      );
  }
}

/** A count of frames or milliseconds: a non-negative safe integer. */
function checkpointSetting(name: string, value: number): bigint {
  if (typeof value !== 'number' || !Number.isSafeInteger(value) || value < 0) {
    throw new RangeError(`${name} must be a non-negative integer, not ${String(value)}`);
  }
  return BigInt(value);
}

/**
 * Options for opening a database.
 */
export interface OpenOptions {
  create?: boolean;
  readOnly?: boolean;
  cacheSizeMb?: number;
  pageSize?: number;
  enableWal?: boolean;
  enableAdjacencyCache?: boolean;
  enableVectors?: boolean;
  enableVector?: boolean;
  vectorDimensions?: number;
  lock?: boolean;
  syncMode?: SyncMode;
  fullFsync?: boolean;
  vectorMetric?: VectorMetric;
  vectorQuantization?: VectorQuantization;
  vectorM?: number;
  vectorEfConstruction?: number;
  changefeedRetention?: ChangefeedRetention;
  encryptionKey?: string;
}

/**
 * Copy `len` bytes of native memory into a new Uint8Array.
 *
 * koffi.view (koffi 2.11+) copies in one block; decoding to `number[]` first
 * builds one JS number per byte, which for a serialized database is millions
 * of them.
 */
function copyNativeBytes(ptr: unknown, len: number): Uint8Array {
  const view = (koffi as unknown as { view?: (ref: unknown, len: number) => ArrayBuffer }).view;
  if (typeof view === 'function') {
    return new Uint8Array(view(ptr, len).slice(0));
  }
  return Uint8Array.from(koffi.decode(ptr as never, 'uint8_t', len) as number[]);
}

/**
 * High-level FFI wrapper class.
 */
export class LatticeFFI {
  private bindings: LatticeBindings;
  private static readonly VALUE_DATA_OFFSET = koffi.offsetof('lattice_value', 'data');
  private static readonly VALUE_SIZE = koffi.sizeof('lattice_value');
  private static readonly MAP_ENTRY_SIZE = koffi.sizeof('lattice_map_entry');
  private static readonly MAP_ENTRY_VALUE_OFFSET = koffi.offsetof('lattice_map_entry', 'value');
  private static readonly CHECKPOINT_STATS_SIZE = koffi.sizeof('lattice_checkpoint_stats');
  private static readonly CHECKPOINT_PAGES_OFFSET = koffi.offsetof('lattice_checkpoint_stats', 'pages_flushed');
  private static readonly CHECKPOINT_DURATION_OFFSET = koffi.offsetof('lattice_checkpoint_stats', 'duration_ns');
  private static readonly CHECKPOINT_LSN_OFFSET = koffi.offsetof('lattice_checkpoint_stats', 'checkpoint_lsn');
  private static readonly CHECKPOINT_TRUNCATED_OFFSET = koffi.offsetof('lattice_checkpoint_stats', 'wal_truncated');

  constructor() {
    this.bindings = getBindings();
  }

  /**
   * Check an error code and throw if not OK.
   */
  private checkError(code: number): void {
    if (code !== LatticeErrorCode.Ok) {
      const message = this.bindings.lattice_error_message(code);
      throw new LatticeError(message, code as LatticeErrorCode);
    }
  }

  /**
   * Check the code of a call that needs the vector index. On a database
   * created without one it is `Unsupported` (`IoError` before 0.18.1), and
   * the library's text for that code does not say why.
   */
  private checkVectorError(code: number, action: string): void {
    if (code === LatticeErrorCode.Unsupported) {
      throw new LatticeError(`cannot ${action}: ${NO_VECTOR_INDEX_MESSAGE}`, LatticeErrorCode.Unsupported);
    }
    this.checkError(code);
  }

  private normalizeQueryStage(stage: number): QueryErrorStage {
    switch (stage) {
      case QueryErrorStage.Parse:
        return QueryErrorStage.Parse;
      case QueryErrorStage.Semantic:
        return QueryErrorStage.Semantic;
      case QueryErrorStage.Plan:
        return QueryErrorStage.Plan;
      case QueryErrorStage.Execution:
        return QueryErrorStage.Execution;
      default:
        return QueryErrorStage.None;
    }
  }

  /**
   * Check an error code for query execution and include detailed diagnostics.
   */
  private checkQueryError(code: number, query: QueryHandle): void {
    if (code === LatticeErrorCode.Ok) {
      return;
    }

    const stage = this.normalizeQueryStage(
      this.bindings.lattice_query_last_error_stage(query)
    );
    const detailMessage = this.bindings.lattice_query_last_error_message(query) ?? undefined;
    const detailCode = this.bindings.lattice_query_last_error_code(query) ?? undefined;

    let location: QueryErrorLocation | undefined;
    if (this.bindings.lattice_query_last_error_has_location(query)) {
      location = {
        line: this.bindings.lattice_query_last_error_line(query),
        column: this.bindings.lattice_query_last_error_column(query),
        length: this.bindings.lattice_query_last_error_length(query),
      };
    }

    if (stage !== QueryErrorStage.None || detailMessage !== undefined) {
      const fallbackMessage = this.bindings.lattice_error_message(code);
      throw new LatticeQueryError(
        detailMessage ?? fallbackMessage,
        code as LatticeErrorCode,
        stage,
        detailCode,
        location
      );
    }

    this.checkError(code);
  }

  hasPackedQuery(): boolean {
    return Boolean(
      this.bindings.lattice_database_query_packed &&
      this.bindings.lattice_query_execute_packed &&
      this.bindings.lattice_packed_result_data &&
      this.bindings.lattice_packed_result_free
    );
  }

  private checkPackedResultError(code: number, packedResult: unknown): void {
    if (code === LatticeErrorCode.Ok) {
      return;
    }
    if (
      packedResult &&
      this.bindings.lattice_packed_result_error_stage &&
      this.bindings.lattice_packed_result_error_message &&
      this.bindings.lattice_packed_result_error_code &&
      this.bindings.lattice_packed_result_error_has_location
    ) {
      const stage = this.normalizeQueryStage(
        this.bindings.lattice_packed_result_error_stage(packedResult)
      );
      const detailMessage =
        this.bindings.lattice_packed_result_error_message(packedResult) ?? undefined;
      const detailCode =
        this.bindings.lattice_packed_result_error_code(packedResult) ?? undefined;

      let location: QueryErrorLocation | undefined;
      const lineOut = Buffer.alloc(4);
      const colOut = Buffer.alloc(4);
      const lenOut = Buffer.alloc(4);
      if (
        this.bindings.lattice_packed_result_error_has_location(
          packedResult,
          lineOut,
          colOut,
          lenOut
        )
      ) {
        location = {
          line: lineOut.readUInt32LE(),
          column: colOut.readUInt32LE(),
          length: lenOut.readUInt32LE(),
        };
      }

      if (stage !== QueryErrorStage.None || detailMessage !== undefined) {
        const fallbackMessage = this.bindings.lattice_error_message(code);
        throw new LatticeQueryError(
          detailMessage ?? fallbackMessage,
          code as LatticeErrorCode,
          stage,
          detailCode,
          location
        );
      }
    }
    this.checkError(code);
  }

  private decodePackedResultBytes(bytes: Uint8Array): {
    columns: string[];
    rows: Record<string, PropertyValue>[];
  } {
    if (bytes.byteLength < 16) {
      throw new LatticeError('Truncated packed query result', LatticeErrorCode.Corruption);
    }
    const view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
    const magic = view.getUint32(0, true);
    const version = view.getUint32(4, true);
    if (magic !== 0x4c505231 || version !== 1) {
      throw new LatticeError('Invalid packed query result header', LatticeErrorCode.Corruption);
    }
    const colCount = view.getUint32(8, true);
    const rowCount = view.getUint32(12, true);
    const textDecoder = new TextDecoder('utf-8');
    let offset = 16;

    const columns: string[] = new Array<string>(colCount);
    for (let c = 0; c < colCount; c++) {
      const len = view.getUint32(offset, true);
      offset += 4;
      columns[c] = len === 0 ? '' : textDecoder.decode(bytes.subarray(offset, offset + len));
      offset += len;
    }

    const readCell = (): PropertyValue => {
      const tag = bytes[offset++]!;
      switch (tag) {
        case LatticeValueType.Null:
          return null;
        case LatticeValueType.Bool:
          return bytes[offset++] !== 0;
        case LatticeValueType.Int: {
          const v = view.getBigInt64(offset, true);
          offset += 8;
          return v;
        }
        case LatticeValueType.Float: {
          const v = view.getFloat64(offset, true);
          offset += 8;
          return v;
        }
        case LatticeValueType.String: {
          const len = view.getUint32(offset, true);
          offset += 4;
          const s = len === 0 ? '' : textDecoder.decode(bytes.subarray(offset, offset + len));
          offset += len;
          return s;
        }
        case LatticeValueType.Bytes: {
          const len = view.getUint32(offset, true);
          offset += 4;
          const out = len === 0 ? new Uint8Array(0) : bytes.slice(offset, offset + len);
          offset += len;
          return out;
        }
        case LatticeValueType.Vector: {
          const dims = view.getUint32(offset, true);
          offset += 4;
          const out = new Float32Array(dims);
          for (let i = 0; i < dims; i++) {
            out[i] = view.getFloat32(offset, true);
            offset += 4;
          }
          return out;
        }
        case LatticeValueType.List: {
          const count = view.getUint32(offset, true);
          offset += 4;
          const list: PropertyValue[] = new Array<PropertyValue>(count);
          for (let i = 0; i < count; i++) {
            list[i] = readCell();
          }
          return list;
        }
        case LatticeValueType.Map: {
          const count = view.getUint32(offset, true);
          offset += 4;
          const map: Record<string, PropertyValue> = {};
          for (let i = 0; i < count; i++) {
            const klen = view.getUint32(offset, true);
            offset += 4;
            const key =
              klen === 0 ? '' : textDecoder.decode(bytes.subarray(offset, offset + klen));
            offset += klen;
            map[key] = readCell();
          }
          return map;
        }
        case LatticeValueType.Span: {
          const blobId = view.getBigUint64(offset, true);
          offset += 8;
          const spanOffset = view.getUint32(offset, true);
          offset += 4;
          const spanLength = view.getUint32(offset, true);
          offset += 4;
          return new Span(blobId, spanOffset, spanLength);
        }
        default:
          throw new LatticeError(
            `Unsupported packed value type: ${tag}`,
            LatticeErrorCode.Unsupported
          );
      }
    };

    const rows: Record<string, PropertyValue>[] = new Array<Record<string, PropertyValue>>(rowCount);
    for (let r = 0; r < rowCount; r++) {
      const row: Record<string, PropertyValue> = {};
      for (let c = 0; c < colCount; c++) {
        row[columns[c]!] = readCell();
      }
      rows[r] = row;
    }
    return { columns, rows };
  }

  private takePackedResult(packedHandle: unknown): {
    columns: string[];
    rows: Record<string, PropertyValue>[];
  } {
    const dataOut: unknown[] = [null];
    const lenOut: number[] = [0];
    const err = this.bindings.lattice_packed_result_data!(packedHandle, dataOut, lenOut);
    this.checkError(err);
    const ptr = dataOut[0];
    const len = lenOut[0] ?? 0;
    if (!ptr || len === 0) {
      throw new LatticeError('Empty packed query result buffer', LatticeErrorCode.Corruption);
    }
    const copied = copyNativeBytes(ptr, len);
    return this.decodePackedResultBytes(copied);
  }

  databaseQueryPackedAsync(
    db: DatabaseHandle,
    cypher: string,
    parameters?: Record<string, PropertyValue>
  ): Promise<{ columns: string[]; rows: Record<string, PropertyValue>[] }> {
    const cypherBuf = Buffer.from(cypher, 'utf8');
    const paramEntries = parameters ? Object.entries(parameters) : [];
    const paramSpecs = paramEntries.map(([name, value]) => ({
      name,
      value: this.jsToLatticeValue(value),
    }));
    const resultOut: unknown[] = [null];
    const keepAlive = [cypherBuf, paramSpecs];

    return new Promise((resolve, reject) => {
      this.bindings.lattice_database_query_packed!.async(
        db,
        cypherBuf,
        cypherBuf.length,
        paramSpecs.length > 0 ? paramSpecs : null,
        paramSpecs.length,
        resultOut,
        (callErr: unknown, err: number) => {
          void keepAlive;
          const packedHandle = resultOut[0];
          try {
            if (callErr) {
              reject(callErr);
              return;
            }
            if (err !== LatticeErrorCode.Ok) {
              this.checkPackedResultError(err, packedHandle);
            }
            resolve(this.takePackedResult(packedHandle));
          } catch (decodeErr) {
            reject(decodeErr);
          } finally {
            if (packedHandle) {
              this.bindings.lattice_packed_result_free!(packedHandle);
            }
          }
        }
      );
    });
  }

  queryExecutePackedAsync(
    query: QueryHandle,
    txn: TransactionHandle
  ): Promise<{ columns: string[]; rows: Record<string, PropertyValue>[] }> {
    const resultOut: unknown[] = [null];
    return new Promise((resolve, reject) => {
      this.bindings.lattice_query_execute_packed!.async(
        query,
        txn,
        resultOut,
        (callErr: unknown, err: number) => {
          const packedHandle = resultOut[0];
          try {
            if (callErr) {
              reject(callErr);
              return;
            }
            this.checkQueryError(err, query);
            resolve(this.takePackedResult(packedHandle));
          } catch (decodeErr) {
            reject(decodeErr);
          } finally {
            if (packedHandle) {
              this.bindings.lattice_packed_result_free!(packedHandle);
            }
          }
        }
      );
    });
  }

  /**
   * Get the library version.
   */
  version(): string {
    return this.bindings.lattice_version();
  }

  // ============================================================
  // Database operations
  // ============================================================

  /**
   * Open a database.
   */
  open(path: string, options: OpenOptions = {}): DatabaseHandle {
    const enableWal = options.enableWal ?? true;
    const enableAdjacencyCache = options.enableAdjacencyCache ?? false;
    const lock = options.lock ?? true;
    const syncMode = syncModeCode(options.syncMode);
    const fullFsync = fullFsyncCode(options.fullFsync);
    const vectorMetric = vectorMetricCode(options.vectorMetric);
    const vectorQuantization = vectorQuantizationCode(options.vectorQuantization);
    const vectorM = options.vectorM ?? 0;
    const vectorEfConstruction = options.vectorEfConstruction ?? 0;
    const [changefeedRetention, changefeedRetentionValue] = changefeedRetentionCode(
      options.changefeedRetention
    );
    if (changefeedRetention && !this.bindings.lattice_changefeed_status) {
      throw new LatticeError(
        'the native library is too old to support changefeedRetention',
        LatticeErrorCode.Unsupported
      );
    }
    if (options.encryptionKey !== undefined) {
      if (typeof options.encryptionKey !== 'string') {
        throw new TypeError('encryptionKey must be a string');
      }
      if (!this.bindings.lattice_open_encrypted) {
        throw new LatticeError(
          'the native library is too old to support encryptionKey',
          LatticeErrorCode.Unsupported
        );
      }
    }
    if (
      !this.bindings.lattice_open_v5 &&
      (syncMode || fullFsync || vectorMetric || vectorM || vectorEfConstruction)
    ) {
      throw new LatticeError(
        'lattice_open_v5 is required for syncMode, fullFsync, vectorMetric, vectorM ' +
          'and vectorEfConstruction',
        LatticeErrorCode.Unsupported
      );
    }
    if (!this.bindings.lattice_open_v4 && !lock) {
      throw new LatticeError(
        'lattice_open_v4 is required to disable the file lock',
        LatticeErrorCode.Unsupported
      );
    }
    if (!this.bindings.lattice_open_v2 && !enableWal) {
      throw new LatticeError(
        'lattice_open_v2 is required to disable WAL',
        LatticeErrorCode.Unsupported
      );
    }
    if (!this.bindings.lattice_open_v3 && enableAdjacencyCache) {
      throw new LatticeError(
        'lattice_open_v3 is required to enable the adjacency cache',
        LatticeErrorCode.Unsupported
      );
    }

    const baseOpts = {
      create: options.create ?? false,
      read_only: options.readOnly ?? false,
      cache_size_mb: options.cacheSizeMb ?? 0,
      page_size: options.pageSize ?? 4096,
      enable_vector: options.enableVectors ?? options.enableVector ?? false,
      vector_dimensions: options.vectorDimensions ?? 128,
    };
    const v2Opts = {
      struct_size: koffi.sizeof('lattice_open_options_v2'),
      ...baseOpts,
      enable_wal: enableWal,
    };
    const v3Opts = {
      struct_size: koffi.sizeof('lattice_open_options_v3'),
      ...baseOpts,
      enable_wal: enableWal,
      enable_adjacency_cache: enableAdjacencyCache,
    };

    const v4Opts = {
      struct_size: koffi.sizeof('lattice_open_options_v4'),
      ...baseOpts,
      enable_wal: enableWal,
      enable_adjacency_cache: enableAdjacencyCache,
      lock,
    };

    const v5Opts = {
      ...v4Opts,
      struct_size: koffi.sizeof('lattice_open_options_v5'),
      sync_mode: syncMode,
      full_fsync: fullFsync,
      vector_metric: vectorMetric,
      vector_m: vectorM,
      vector_ef_construction: vectorEfConstruction,
      changefeed_retention: changefeedRetention,
      changefeed_retention_value: changefeedRetentionValue,
    };
    const v6Opts = vectorQuantization
      ? {
          ...v5Opts,
          struct_size: koffi.sizeof('lattice_open_options_v6'),
          vector_quantization: vectorQuantization,
        }
      : null;
    if (v6Opts && !this.bindings.lattice_open_v6) {
      throw new LatticeError(
        'lattice_open_v6 is required for vectorQuantization',
        LatticeErrorCode.Unsupported
      );
    }

    const dbOut: unknown[] = [null];
    if (options.encryptionKey !== undefined) {
      const keyBytes = Buffer.from(options.encryptionKey, 'utf8');
      const encErr = v6Opts
        ? this.bindings.lattice_open_encrypted_v6!(
            path,
            keyBytes,
            keyBytes.length,
            v6Opts,
            dbOut
          )
        : this.bindings.lattice_open_encrypted!(
            path,
            keyBytes,
            keyBytes.length,
            v5Opts,
            dbOut
          );
      this.checkError(encErr);
      return dbOut[0];
    }
    const err = v6Opts
      ? this.bindings.lattice_open_v6!(path, v6Opts, dbOut)
      : this.bindings.lattice_open_v5
      ? this.bindings.lattice_open_v5(path, v5Opts, dbOut)
      : this.bindings.lattice_open_v4
      ? this.bindings.lattice_open_v4(path, v4Opts, dbOut)
      : this.bindings.lattice_open_v3
      ? this.bindings.lattice_open_v3(path, v3Opts, dbOut)
      : this.bindings.lattice_open_v2
        ? this.bindings.lattice_open_v2(path, v2Opts, dbOut)
        : this.bindings.lattice_open(path, baseOpts, dbOut);
    this.checkError(err);
    return dbOut[0];
  }

  /**
   * Return the whole database as bytes.
   */
  serialize(db: DatabaseHandle): Uint8Array {
    if (!this.bindings.lattice_serialize || !this.bindings.lattice_free_bytes) {
      throw new LatticeError(
        'the native library is too old to support serialize',
        LatticeErrorCode.Unsupported
      );
    }

    const bytesOut: unknown[] = [null];
    const lenOut: number[] = [0];
    this.checkError(this.bindings.lattice_serialize(db, bytesOut, lenOut));

    const ptr = bytesOut[0];
    const len = lenOut[0] ?? 0;
    if (!ptr || len === 0) {
      return new Uint8Array(0);
    }

    try {
      // Copied out before the native buffer is released, so what the caller
      // holds does not depend on memory this function is about to free.
      return copyNativeBytes(ptr, len);
    } finally {
      this.bindings.lattice_free_bytes(ptr, len);
    }
  }

  /**
   * Open a database from bytes produced by `serialize`.
   *
   * Uses the v5 entry point when the library has it, so the sync and vector
   * index options reach the database as they do for `open`; otherwise the v4
   * one, which cannot carry them.
   */
  deserialize(bytes: Uint8Array, options: OpenOptions = {}, copy = true): DatabaseHandle {
    const entry = copy
      ? this.bindings.lattice_deserialize
      : this.bindings.lattice_deserialize_borrowed;
    const entryV5 = copy
      ? this.bindings.lattice_deserialize_v5
      : this.bindings.lattice_deserialize_borrowed_v5;
    if (!entry && !entryV5) {
      throw new LatticeError(
        'the native library is too old to support deserialize',
        LatticeErrorCode.Unsupported
      );
    }

    const syncMode = syncModeCode(options.syncMode);
    const fullFsync = fullFsyncCode(options.fullFsync);
    const vectorMetric = vectorMetricCode(options.vectorMetric);
    const vectorM = options.vectorM ?? 0;
    const vectorEfConstruction = options.vectorEfConstruction ?? 0;
    const [changefeedRetention, changefeedRetentionValue] = changefeedRetentionCode(
      options.changefeedRetention
    );

    const v4Opts = {
      struct_size: koffi.sizeof('lattice_open_options_v4'),
      create: false,
      read_only: false,
      cache_size_mb: options.cacheSizeMb ?? 0,
      page_size: options.pageSize ?? 4096,
      enable_vector: options.enableVectors ?? options.enableVector ?? false,
      vector_dimensions: options.vectorDimensions ?? 128,
      enable_wal: options.enableWal ?? true,
      enable_adjacency_cache: options.enableAdjacencyCache ?? false,
      lock: options.lock ?? true,
    };

    const dbOut: unknown[] = [null];
    if (entryV5) {
      const v5Opts = {
        ...v4Opts,
        struct_size: koffi.sizeof('lattice_open_options_v5'),
        sync_mode: syncMode,
        full_fsync: fullFsync,
        vector_metric: vectorMetric,
        vector_m: vectorM,
        vector_ef_construction: vectorEfConstruction,
        changefeed_retention: changefeedRetention,
        changefeed_retention_value: changefeedRetentionValue,
      };
      this.checkError(entryV5(bytes, bytes.length, v5Opts, dbOut));
      return dbOut[0];
    }

    if (
      syncMode ||
      fullFsync ||
      vectorMetric ||
      vectorM ||
      vectorEfConstruction ||
      changefeedRetention
    ) {
      throw new LatticeError(
        'lattice_deserialize_v5 is required for syncMode, fullFsync, vectorMetric, ' +
          'vectorM, vectorEfConstruction and changefeedRetention',
        LatticeErrorCode.Unsupported
      );
    }
    // entryV5 is absent here, so the check above guarantees entry.
    this.checkError(entry!(bytes, bytes.length, v4Opts, dbOut));
    return dbOut[0];
  }

  /**
   * Close a database.
   */
  close(db: DatabaseHandle): void {
    const err = this.bindings.lattice_close(db);
    this.checkError(err);
  }

  /**
   * Checkpoint now. The mode is checked before the library is called.
   */
  checkpoint(db: DatabaseHandle, mode: CheckpointMode): CheckpointStats {
    const modeCode = checkpointModeCode(mode);
    if (!this.bindings.lattice_checkpoint) {
      throw new LatticeError(
        'the native library is too old to support checkpoint',
        LatticeErrorCode.Unsupported
      );
    }

    const statsOut = Buffer.alloc(LatticeFFI.CHECKPOINT_STATS_SIZE);
    this.checkError(this.bindings.lattice_checkpoint(db, modeCode, statsOut));
    return {
      pagesFlushed: statsOut.readUInt32LE(LatticeFFI.CHECKPOINT_PAGES_OFFSET),
      durationNs: statsOut.readBigUInt64LE(LatticeFFI.CHECKPOINT_DURATION_OFFSET),
      checkpointLsn: statsOut.readBigUInt64LE(LatticeFFI.CHECKPOINT_LSN_OFFSET),
      walTruncated: statsOut.readUInt8(LatticeFFI.CHECKPOINT_TRUNCATED_OFFSET) !== 0,
    };
  }

  /**
   * Set when commits checkpoint from now on; 0 frames switches them off.
   */
  setAutoCheckpoint(db: DatabaseHandle, maxWalFrames: number, minIntervalMs: number): void {
    const frames = checkpointSetting('maxWalFrames', maxWalFrames);
    const interval = checkpointSetting('minIntervalMs', minIntervalMs);
    if (!this.bindings.lattice_set_auto_checkpoint) {
      throw new LatticeError(
        'the native library is too old to support setAutoCheckpoint',
        LatticeErrorCode.Unsupported
      );
    }
    this.checkError(this.bindings.lattice_set_auto_checkpoint(db, frames, interval));
  }

  /**
   * Run an online hot backup on a Koffi worker thread so streaming the database
   * file to disk never blocks Node's event loop or concurrent reader queries.
   */
  backupAsync(db: DatabaseHandle, destPath: string): Promise<BackupStats> {
    if (!this.bindings.lattice_database_backup) {
      return Promise.reject(
        new LatticeError(
          'the native library is too old to support online backup',
          LatticeErrorCode.Unsupported
        )
      );
    }
    const fn = this.bindings.lattice_database_backup;
    const statsOut = Buffer.alloc(24);
    return new Promise((resolve, reject) => {
      fn.async(db, destPath, statsOut, (callErr: unknown, err: number) => {
        if (callErr) {
          reject(callErr);
          return;
        }
        try {
          this.checkError(err);
          resolve({
            bytesCopied: statsOut.readBigUInt64LE(0),
            pagesCopied: statsOut.readUInt32LE(8),
            pagesFlushed: statsOut.readUInt32LE(12),
            durationNs: statsOut.readBigUInt64LE(16),
          });
        } catch (decodeErr) {
          reject(decodeErr);
        }
      });
    });
  }

  /**
   * Create an instant Copy-on-Write writable in-memory fork of an open database.
   */
  fork(db: DatabaseHandle): DatabaseHandle {
    if (!this.bindings.lattice_database_fork) {
      throw new LatticeError(
        'the native library does not support fork',
        LatticeErrorCode.Unsupported
      );
    }
    const forkOut: unknown[] = [null];
    this.checkError(this.bindings.lattice_database_fork(db, forkOut));
    return forkOut[0];
  }

  private decodeOwnedCString(ptr: unknown, byteLen: number): string {
    try {
      if (!ptr || byteLen === 0) {
        return '';
      }
      return Buffer.from(
        koffi.decode(ptr, koffi.array('uint8_t', byteLen)) as Uint8Array
      ).toString('utf8');
    } finally {
      if (ptr) {
        this.bindings.lattice_free_string(ptr);
      }
    }
  }

  diff(branchDb: DatabaseHandle, baseDb: DatabaseHandle): GraphDiff {
    if (!this.bindings.lattice_database_diff_json) {
      throw new LatticeError(
        'the native library does not support fork diff',
        LatticeErrorCode.Unsupported
      );
    }
    const jsonOut: unknown[] = [null];
    const lenOut = [0];
    this.checkError(this.bindings.lattice_database_diff_json(branchDb, baseDb, jsonOut, lenOut));
    const text = this.decodeOwnedCString(jsonOut[0], lenOut[0] ?? 0);
    return JSON.parse(text || '{}') as GraphDiff;
  }

  mergeFork(targetDb: DatabaseHandle, forkDb: DatabaseHandle): MergeStats {
    if (!this.bindings.lattice_database_merge_fork) {
      throw new LatticeError(
        'the native library does not support mergeFork',
        LatticeErrorCode.Unsupported
      );
    }
    const statsOut = Buffer.alloc(48);
    this.checkError(this.bindings.lattice_database_merge_fork(targetDb, forkDb, statsOut));
    return {
      nodesAdded: statsOut.readBigUInt64LE(0),
      nodesModified: statsOut.readBigUInt64LE(8),
      nodesDeleted: statsOut.readBigUInt64LE(16),
      edgesAdded: statsOut.readBigUInt64LE(24),
      edgesModified: statsOut.readBigUInt64LE(32),
      edgesDeleted: statsOut.readBigUInt64LE(40),
    };
  }

  metrics(db: DatabaseHandle): DatabaseMetrics {
    if (!this.bindings.lattice_database_metrics_json) {
      throw new LatticeError(
        'the native library does not support metrics',
        LatticeErrorCode.Unsupported
      );
    }
    const jsonOut: unknown[] = [null];
    const lenOut = [0];
    this.checkError(this.bindings.lattice_database_metrics_json(db, jsonOut, lenOut));
    const text = this.decodeOwnedCString(jsonOut[0], lenOut[0] ?? 0);
    return JSON.parse(text || '{}') as DatabaseMetrics;
  }

  metricsPrometheus(db: DatabaseHandle): string {
    if (!this.bindings.lattice_database_metrics_prometheus) {
      throw new LatticeError(
        'the native library does not support metricsPrometheus',
        LatticeErrorCode.Unsupported
      );
    }
    const textOut: unknown[] = [null];
    const lenOut = [0];
    this.checkError(this.bindings.lattice_database_metrics_prometheus(db, textOut, lenOut));
    return this.decodeOwnedCString(textOut[0], lenOut[0] ?? 0);
  }

  resetMetrics(db: DatabaseHandle): void {
    if (!this.bindings.lattice_database_metrics_reset) {
      throw new LatticeError(
        'the native library does not support resetMetrics',
        LatticeErrorCode.Unsupported
      );
    }
    this.checkError(this.bindings.lattice_database_metrics_reset(db));
  }

  setSlowQueryThresholdUs(db: DatabaseHandle, thresholdUs: number | bigint): void {
    if (!this.bindings.lattice_database_set_slow_query_threshold_us) {
      throw new LatticeError(
        'the native library does not support setSlowQueryThresholdUs',
        LatticeErrorCode.Unsupported
      );
    }
    let thresholdBig: bigint;
    if (typeof thresholdUs === 'bigint') {
      if (thresholdUs < 0n || thresholdUs > 0xffff_ffff_ffff_ffffn) {
        throw new RangeError('thresholdUs must fit in an unsigned 64-bit integer');
      }
      thresholdBig = thresholdUs;
    } else if (typeof thresholdUs === 'number' && Number.isInteger(thresholdUs) && thresholdUs >= 0) {
      thresholdBig = BigInt(thresholdUs);
    } else {
      throw new RangeError('thresholdUs must be a non-negative integer');
    }
    this.checkError(
      this.bindings.lattice_database_set_slow_query_threshold_us(db, thresholdBig)
    );
  }

  clearSlowQueries(db: DatabaseHandle): void {
    if (!this.bindings.lattice_database_clear_slow_queries) {
      throw new LatticeError(
        'the native library does not support clearSlowQueries',
        LatticeErrorCode.Unsupported
      );
    }
    this.checkError(this.bindings.lattice_database_clear_slow_queries(db));
  }

  // ============================================================
  // Transaction operations
  // ============================================================

  /**
   * Begin a transaction.
   */
  begin(db: DatabaseHandle, readOnly: boolean): TransactionHandle {
    const mode = readOnly ? LatticeTxnMode.ReadOnly : LatticeTxnMode.ReadWrite;
    const txnOut: unknown[] = [null];
    const err = this.bindings.lattice_begin(db, mode, txnOut);
    this.checkError(err);
    return txnOut[0];
  }

  /**
   * Commit a transaction.
   */
  commit(txn: TransactionHandle): void {
    const err = this.bindings.lattice_commit(txn);
    this.checkError(err);
  }

  /**
   * Rollback a transaction.
   */
  rollback(txn: TransactionHandle): void {
    const err = this.bindings.lattice_rollback(txn);
    this.checkError(err);
  }

  // ============================================================
  // Node operations
  // ============================================================

  /**
   * Create a node with an optional label.
   */
  createNode(txn: TransactionHandle, label?: string): bigint {
    const nodeOut = Buffer.alloc(8);
    const err = this.bindings.lattice_node_create(txn, label ?? null, nodeOut);
    this.checkError(err);
    return nodeOut.readBigUInt64LE();
  }

  /**
   * Add a label to an existing node.
   */
  addNodeLabel(txn: TransactionHandle, nodeId: bigint, label: string): void {
    const err = this.bindings.lattice_node_add_label(txn, nodeId, label);
    this.checkError(err);
  }

  /**
   * Remove a label from an existing node.
   */
  removeNodeLabel(txn: TransactionHandle, nodeId: bigint, label: string): void {
    const err = this.bindings.lattice_node_remove_label(txn, nodeId, label);
    this.checkError(err);
  }

  /**
   * Delete a node. Fails with HasRelationships while the node has any.
   */
  deleteNode(txn: TransactionHandle, nodeId: bigint): void {
    const err = this.bindings.lattice_node_delete(txn, nodeId);
    this.checkError(err);
  }

  /**
   * Delete a node and every relationship it has.
   */
  detachDeleteNode(txn: TransactionHandle, nodeId: bigint): void {
    if (!this.bindings.lattice_node_detach_delete) {
      throw new LatticeError(
        'lattice_node_detach_delete is required to delete a node with its relationships',
        LatticeErrorCode.Unsupported
      );
    }
    const err = this.bindings.lattice_node_detach_delete(txn, nodeId);
    this.checkError(err);
  }

  /**
   * Check if a node exists.
   */
  nodeExists(txn: TransactionHandle, nodeId: bigint): boolean {
    const existsOut = Buffer.alloc(1);
    const err = this.bindings.lattice_node_exists(txn, nodeId, existsOut);
    this.checkError(err);
    return existsOut.readUInt8() !== 0;
  }

  /**
   * Get labels for a node.
   */
  getNodeLabels(txn: TransactionHandle, nodeId: bigint): string[] {
    const labelsOut: unknown[] = [null];
    const err = this.bindings.lattice_node_get_labels(txn, nodeId, labelsOut);
    this.checkError(err);

    const ptr = labelsOut[0];
    if (!ptr) {
      return [];
    }

    try {
      const labelsStr = koffi.decode(ptr, 'char', -1) as string;
      if (!labelsStr || labelsStr.length === 0) {
        return [];
      }
      return labelsStr.split(',');
    } finally {
      this.bindings.lattice_free_string(ptr);
    }
  }

  /**
   * Return every node id that currently carries `label`. An unknown label
   * is not an error and yields an empty array.
   */
  getNodesByLabel(db: DatabaseHandle, label: string): bigint[] {
    const labelBytes = Buffer.byteLength(label, 'utf8');
    const idsOut: unknown[] = [null];
    const countOut = [0];
    const err = this.bindings.lattice_get_nodes_by_label(
      db,
      label,
      labelBytes,
      idsOut,
      countOut
    );
    this.checkError(err);

    const ptr = idsOut[0];
    const count = countOut[0] ?? 0;
    if (!ptr || count === 0) {
      return [];
    }

    try {
      const decoded = koffi.decode(ptr, 'uint64', count) as Array<number | bigint>;
      return decoded.map((id) => typeof id === 'bigint' ? id : BigInt(id));
    } finally {
      this.bindings.lattice_free_node_ids(ptr, count);
    }
  }

  /**
   * Return every node id that currently carries `label` within `txn`.
   */
  getNodesByLabelInTxn(txn: TransactionHandle, label: string): bigint[] {
    const labelBytes = Buffer.byteLength(label, 'utf8');
    const idsOut: unknown[] = [null];
    const countOut = [0];
    const err = this.bindings.lattice_get_nodes_by_label_txn(
      txn,
      label,
      labelBytes,
      idsOut,
      countOut
    );
    this.checkError(err);

    const ptr = idsOut[0];
    const count = countOut[0] ?? 0;
    if (!ptr || count === 0) {
      return [];
    }

    try {
      const decoded = koffi.decode(ptr, 'uint64', count) as Array<number | bigint>;
      return decoded.map((id) => typeof id === 'bigint' ? id : BigInt(id));
    } finally {
      this.bindings.lattice_free_node_ids(ptr, count);
    }
  }

  createNodePropertyIndex(db: DatabaseHandle, label: string, property: string): void {
    this.checkError(this.bindings.lattice_node_property_index_create(db, label, property));
  }

  dropNodePropertyIndex(db: DatabaseHandle, label: string, property: string): void {
    this.checkError(this.bindings.lattice_node_property_index_drop(db, label, property));
  }

  createEdgePropertyIndex(db: DatabaseHandle, edgeType: string, property: string): void {
    this.checkError(this.bindings.lattice_edge_property_index_create(db, edgeType, property));
  }

  dropEdgePropertyIndex(db: DatabaseHandle, edgeType: string, property: string): void {
    this.checkError(this.bindings.lattice_edge_property_index_drop(db, edgeType, property));
  }

  findNodesByLabelProperty(
    txn: TransactionHandle,
    label: string,
    property: string,
    value: PropertyValue,
    limit: number
  ): bigint[] {
    if (!Number.isInteger(limit) || limit <= 0) {
      throw new RangeError('limit must be a positive integer');
    }
    const idsOut: unknown[] = [null];
    const countOut = [0];
    const latticeValue = this.jsToLatticeValue(value);
    this.checkError(this.bindings.lattice_nodes_find_by_label_property(
      txn, label, property, latticeValue, limit, idsOut, countOut
    ));
    return this.decodeOwnedIds(idsOut[0], countOut[0] ?? 0, false);
  }

  findEdgesByTypeProperty(
    txn: TransactionHandle,
    edgeType: string,
    property: string,
    value: PropertyValue,
    limit: number
  ): bigint[] {
    if (!Number.isInteger(limit) || limit <= 0) {
      throw new RangeError('limit must be a positive integer');
    }
    const idsOut: unknown[] = [null];
    const countOut = [0];
    const latticeValue = this.jsToLatticeValue(value);
    this.checkError(this.bindings.lattice_edges_find_by_type_property(
      txn, edgeType, property, latticeValue, limit, idsOut, countOut
    ));
    return this.decodeOwnedIds(idsOut[0], countOut[0] ?? 0, true);
  }

  private decodeOwnedIds(ptr: unknown, count: number, edges: boolean): bigint[] {
    if (!ptr || count === 0) return [];
    try {
      const decoded = koffi.decode(ptr, 'uint64', count) as Array<number | bigint>;
      return decoded.map((id) => typeof id === 'bigint' ? id : BigInt(id));
    } finally {
      if (edges) this.bindings.lattice_free_edge_ids(ptr, count);
      else this.bindings.lattice_free_node_ids(ptr, count);
    }
  }

  /**
   * Set a vector on a node.
   */
  setVector(
    txn: TransactionHandle,
    nodeId: bigint,
    key: string,
    vector: Float32Array
  ): void {
    const err = this.bindings.lattice_node_set_vector(
      txn,
      nodeId,
      key,
      vector,
      vector.length
    );
    // Another key is refused as unsupported before the index is looked at.
    if (key === 'embedding' || key === '') this.checkVectorError(err, 'set a vector');
    else this.checkError(err);
  }

  /**
   * Get a node's vector, or null when it has none.
   */
  getVector(txn: TransactionHandle, nodeId: bigint, key: string): Float32Array | null {
    if (!this.bindings.lattice_node_get_vector || !this.bindings.lattice_free_vector) {
      throw new LatticeError(
        'lattice_node_get_vector is required to read a node\'s vector',
        LatticeErrorCode.Unsupported
      );
    }
    const vectorOut: unknown[] = [null];
    const dimsOut = Buffer.alloc(4);
    const err = this.bindings.lattice_node_get_vector(txn, nodeId, key, vectorOut, dimsOut);
    this.checkError(err);

    const ptr = vectorOut[0];
    const dims = dimsOut.readUInt32LE();
    if (!ptr || dims === 0) return null;
    try {
      const floats = koffi.decode(ptr, 'float', dims) as number[];
      return new Float32Array(floats);
    } finally {
      this.bindings.lattice_free_vector(ptr, dims);
    }
  }

  /**
   * Remove a node's vector. Removing a vector the node does not have does nothing.
   */
  removeVector(txn: TransactionHandle, nodeId: bigint, key: string): void {
    if (!this.bindings.lattice_node_remove_vector) {
      throw new LatticeError(
        'lattice_node_remove_vector is required to remove a node\'s vector',
        LatticeErrorCode.Unsupported
      );
    }
    const err = this.bindings.lattice_node_remove_vector(txn, nodeId, key);
    this.checkError(err);
  }

  /**
   * O(1) zero-float-copy existence probe checking whether `nodeId` holds a vector under `key`.
   */
  hasVector(txn: TransactionHandle, nodeId: bigint, key: string): boolean {
    if (!this.bindings.lattice_node_has_vector) {
      throw new LatticeError(
        'lattice_node_has_vector is not available in the native library',
        LatticeErrorCode.Unsupported
      );
    }
    const hasOut = Buffer.alloc(1);
    const err = this.bindings.lattice_node_has_vector(txn, nodeId, key, hasOut);
    this.checkError(err);
    return hasOut.readUInt8(0) !== 0;
  }

  /**
   * O(1) idempotent node create-or-update using a required `(label, keyProperty)` index.
   */
  upsertNodeByKey(
    txn: TransactionHandle,
    label: string,
    keyProperty: string,
    keyValue: PropertyValue,
    properties?: Record<string, PropertyValue>
  ): UpsertNodeResult {
    if (!this.bindings.lattice_node_upsert_by_key) {
      throw new LatticeError(
        'lattice_node_upsert_by_key is not available in the native library',
        LatticeErrorCode.Unsupported
      );
    }
    const cKeyValue = this.jsToLatticeValue(keyValue);
    const propEntries = properties ? Object.entries(properties) : [];
    const cProps = propEntries.map(([key, value]) => ({
      key,
      value: this.jsToLatticeValue(value),
    }));
    const nodeIdOut = Buffer.alloc(8);
    const createdOut = Buffer.alloc(1);
    const err = this.bindings.lattice_node_upsert_by_key(
      txn,
      label,
      keyProperty,
      cKeyValue,
      cProps.length > 0 ? cProps : null,
      cProps.length,
      nodeIdOut,
      createdOut
    );
    this.checkError(err);
    return {
      nodeId: nodeIdOut.readBigUInt64LE(0),
      created: createdOut.readUInt8(0) !== 0,
    };
  }

  /**
   * SQL:2011 functional temporal relationship assertion and supersession.
   */
  assertTemporalEdge(
    txn: TransactionHandle,
    options: AssertTemporalEdgeOptions
  ): TemporalEdgeResult {
    if (!this.bindings.lattice_edge_assert_temporal) {
      throw new LatticeError(
        'lattice_edge_assert_temporal is not available in the native library',
        LatticeErrorCode.Unsupported
      );
    }
    const propEntries = options.properties ? Object.entries(options.properties) : [];
    const cProps = propEntries.map(([key, value]) => ({
      key,
      value: this.jsToLatticeValue(value),
    }));
    const cOpts = {
      struct_size: koffi.sizeof('lattice_temporal_edge_options'),
      source_id: options.sourceId,
      target_id: options.targetId,
      edge_type: options.type,
      valid_from_ms: BigInt(options.validFromMs),
      properties: cProps.length > 0 ? cProps : null,
      property_count: cProps.length,
      disable_supersede_active: options.supersedeActive === false,
      disable_coalesce_same_target: options.coalesceSameTarget === false,
      valid_from_key: options.validFromKey ?? 'valid_from',
      valid_to_key: options.validToKey ?? 'valid_to',
    };
    const edgeIdOut = Buffer.alloc(8);
    const supersededOut = Buffer.alloc(4);
    const err = this.bindings.lattice_edge_assert_temporal(
      txn,
      cOpts,
      edgeIdOut,
      supersededOut
    );
    this.checkError(err);
    return {
      edgeId: edgeIdOut.readBigUInt64LE(0),
      supersededCount: supersededOut.readUInt32LE(0),
    };
  }

  /**
   * Transitive provenance cascade invalidation (`'tombstone'` or `'hard_delete'`).
   */
  forgetClosure(
    txn: TransactionHandle,
    rootNodeIds: bigint[],
    options: ForgetClosureOptions = {}
  ): ForgetClosureStats {
    if (!this.bindings.lattice_forget_closure) {
      throw new LatticeError(
        'lattice_forget_closure is not available in the native library',
        LatticeErrorCode.Unsupported
      );
    }
    const mode = options.mode ?? 'tombstone';
    if (mode !== 'hard_delete' && mode !== 'tombstone') {
      throw new TypeError(`mode must be 'tombstone' or 'hard_delete', not ${String(mode)}`);
    }
    const modeCode = mode === 'hard_delete' ? 0 : 1;
    const hasCustomChild = options.childEdgeTypes !== undefined;
    const childList = options.childEdgeTypes ?? [];
    const hasCustomProv = options.provenanceEdgeTypes !== undefined;
    const provList = options.provenanceEdgeTypes ?? [];
    const removeLabels = options.removeLabels ?? [];
    const hasTimestamp = options.timestampMs !== undefined;

    const cOpts = {
      struct_size: koffi.sizeof('lattice_forget_closure_options'),
      mode: modeCode,
      child_edge_types: childList.length > 0 ? childList : null,
      child_edge_type_count: childList.length,
      use_custom_child_edge_types: hasCustomChild,
      provenance_edge_types: provList.length > 0 ? provList : null,
      provenance_edge_type_count: provList.length,
      use_custom_provenance_edge_types: hasCustomProv,
      preserve_property: options.preserveProperty ?? null,
      remove_labels: removeLabels.length > 0 ? removeLabels : null,
      remove_label_count: removeLabels.length,
      has_timestamp_ms: hasTimestamp,
      timestamp_ms: hasTimestamp ? BigInt(options.timestampMs!) : 0n,
    };

    let rootsBuf: Buffer | null = null;
    if (rootNodeIds.length > 0) {
      rootsBuf = Buffer.alloc(rootNodeIds.length * 8);
      for (let i = 0; i < rootNodeIds.length; i++) {
        rootsBuf.writeBigUInt64LE(rootNodeIds[i]!, i * 8);
      }
    }

    const rootsOut = Buffer.alloc(4);
    const derivedOut = Buffer.alloc(4);
    const err = this.bindings.lattice_forget_closure(
      txn,
      rootsBuf,
      rootNodeIds.length,
      cOpts,
      rootsOut,
      derivedOut
    );
    this.checkError(err);
    return {
      rootsProcessed: rootsOut.readUInt32LE(0),
      derivedAffected: derivedOut.readUInt32LE(0),
    };
  }

  /**
   * Batch insert multiple nodes with vectors.
   */
  batchInsert(
    txn: TransactionHandle,
    nodes: Array<{ label: string; vector: Float32Array }>
  ): bigint[] {
    const count = nodes.length;
    if (count === 0) {
      return [];
    }

    // Build C array of NodeWithVector structs
    const specs = nodes.map((n) => ({
      label: n.label,
      vector: n.vector,
      dimensions: n.vector.length,
    }));

    // Allocate output buffers
    const nodeIdsOut = Buffer.alloc(count * 8); // uint64 per node
    const countOut = Buffer.alloc(4); // uint32

    const err = this.bindings.lattice_batch_insert(
      txn,
      specs,
      count,
      nodeIdsOut,
      countOut
    );
    this.checkVectorError(err, 'insert nodes with vectors');

    const created = countOut.readUInt32LE();
    if (created < count) {
      throw new LatticeError(
        `Batch insert partially failed: ${created}/${count} nodes created. Transaction should be rolled back.`,
        LatticeErrorCode.Error
      );
    }

    const ids: bigint[] = [];
    for (let i = 0; i < created; i++) {
      ids.push(nodeIdsOut.readBigUInt64LE(i * 8));
    }
    return ids;
  }

  hasBatchInsertNodes(): boolean {
    return Boolean(this.bindings.lattice_batch_insert_nodes);
  }

  /**
   * Batch insert multiple labeled, property-bearing nodes in one FFI call.
   */
  batchInsertNodes(
    txn: TransactionHandle,
    nodes: CreateNodeOptions[]
  ): bigint[] {
    if (!this.bindings.lattice_batch_insert_nodes) {
      throw new LatticeError(
        'lattice_batch_insert_nodes is not available in the native library',
        LatticeErrorCode.Unsupported
      );
    }
    const count = nodes.length;
    if (count === 0) {
      return [];
    }

    const specs = nodes.map((n) => {
      const labels = n.labels ?? [];
      const propEntries = n.properties ? Object.entries(n.properties) : [];
      const properties = propEntries.map(([key, value]) => ({
        key,
        value: this.jsToLatticeValue(value),
      }));
      return {
        labels: labels.length > 0 ? labels : null,
        label_count: labels.length,
        properties: properties.length > 0 ? properties : null,
        property_count: properties.length,
      };
    });

    const nodeIdsOut = Buffer.alloc(count * 8);
    const countOut = Buffer.alloc(4);
    const err = this.bindings.lattice_batch_insert_nodes(
      txn,
      specs,
      count,
      nodeIdsOut,
      countOut
    );
    this.checkError(err);

    const created = countOut.readUInt32LE();
    if (created < count) {
      throw new LatticeError(
        `Batch node insert partially failed: ${created}/${count} nodes created. Transaction should be rolled back.`,
        LatticeErrorCode.Error
      );
    }

    const ids: bigint[] = new Array<bigint>(created);
    for (let i = 0; i < created; i++) {
      ids[i] = nodeIdsOut.readBigUInt64LE(i * 8);
    }
    return ids;
  }

  hasBatchInsertEdges(): boolean {
    return Boolean(this.bindings.lattice_batch_insert_edges);
  }

  /**
   * Batch insert multiple typed, property-bearing relationships in one FFI call.
   */
  batchInsertEdges(
    txn: TransactionHandle,
    edges: BatchEdgeSpec[]
  ): bigint[] {
    if (!this.bindings.lattice_batch_insert_edges) {
      throw new LatticeError(
        'lattice_batch_insert_edges is not available in the native library',
        LatticeErrorCode.Unsupported
      );
    }
    const count = edges.length;
    if (count === 0) {
      return [];
    }

    const specs = edges.map((e) => {
      const propEntries = e.properties ? Object.entries(e.properties) : [];
      const properties = propEntries.map(([key, value]) => ({
        key,
        value: this.jsToLatticeValue(value),
      }));
      return {
        source: e.sourceId,
        target: e.targetId,
        edge_type: e.type,
        properties: properties.length > 0 ? properties : null,
        property_count: properties.length,
      };
    });

    const edgeIdsOut = Buffer.alloc(count * 8);
    const countOut = Buffer.alloc(4);
    const err = this.bindings.lattice_batch_insert_edges(
      txn,
      specs,
      count,
      edgeIdsOut,
      countOut
    );
    this.checkError(err);

    const created = countOut.readUInt32LE();
    if (created < count) {
      throw new LatticeError(
        `Batch edge insert partially failed: ${created}/${count} edges created. Transaction should be rolled back.`,
        LatticeErrorCode.Error
      );
    }

    const ids: bigint[] = new Array<bigint>(created);
    for (let i = 0; i < created; i++) {
      ids[i] = edgeIdsOut.readBigUInt64LE(i * 8);
    }
    return ids;
  }

  // ============================================================
  // Property operations
  // ============================================================

  /**
   * Set a property on a node.
   */
  setProperty(
    txn: TransactionHandle,
    nodeId: bigint,
    key: string,
    value: unknown
  ): void {
    const latticeValue = this.jsToLatticeValue(value);
    const err = this.bindings.lattice_node_set_property(txn, nodeId, key, latticeValue);
    this.checkError(err);
  }

  /**
   * Get a property from a node.
   */
  getProperty(
    txn: TransactionHandle,
    nodeId: bigint,
    key: string
  ): unknown {
    const valueOut = this.makeValueOut();
    let ownsNativeValue = false;
    try {
      const err = this.bindings.lattice_node_get_property(txn, nodeId, key, valueOut);
      if (err === LatticeErrorCode.NotFound) {
        return null;
      }
      this.checkError(err);
      ownsNativeValue = true;
      return this.nativeValueToJs(valueOut);
    } finally {
      if (ownsNativeValue) {
        this.bindings.lattice_value_free(valueOut);
      }
      koffi.free(valueOut);
    }
  }

  /**
   * Get every property of a node, keyed by name.
   */
  getNodeProperties(txn: TransactionHandle, nodeId: bigint): Record<string, PropertyValue> {
    if (!this.bindings.lattice_node_get_properties) {
      throw new LatticeError(
        'lattice_node_get_properties is required to read the properties of a node',
        LatticeErrorCode.Unsupported
      );
    }
    const valueOut = this.makeValueOut();
    let ownsNativeValue = false;
    try {
      const err = this.bindings.lattice_node_get_properties(txn, nodeId, valueOut);
      this.checkError(err);
      ownsNativeValue = true;
      return this.nativeValueToJs(valueOut) as Record<string, PropertyValue>;
    } finally {
      if (ownsNativeValue) {
        this.bindings.lattice_value_free(valueOut);
      }
      koffi.free(valueOut);
    }
  }

  publishStream(
    txn: TransactionHandle,
    stream: string,
    payload: PropertyValue,
    kind = 'message'
  ): void {
    const streamBuf = Buffer.from(stream, 'utf8');
    const kindBuf = kind.length > 0 ? Buffer.from(kind, 'utf8') : null;
    const latticeValue = this.jsToLatticeValue(payload);
    const err = this.bindings.lattice_stream_publish(
      txn,
      streamBuf,
      streamBuf.length,
      kindBuf,
      kindBuf?.length ?? 0,
      latticeValue
    );
    this.checkError(err);
  }

  publishStreamGetSequence(
    txn: TransactionHandle,
    stream: string,
    payload: PropertyValue,
    kind = 'message'
  ): bigint {
    const streamBuf = Buffer.from(stream, 'utf8');
    const kindBuf = kind.length > 0 ? Buffer.from(kind, 'utf8') : null;
    const latticeValue = this.jsToLatticeValue(payload);
    const sequenceOut = Buffer.alloc(8);
    const err = this.bindings.lattice_stream_publish_get_sequence(
      txn,
      streamBuf,
      streamBuf.length,
      kindBuf,
      kindBuf?.length ?? 0,
      latticeValue,
      sequenceOut
    );
    this.checkError(err);
    return sequenceOut.readBigUInt64LE();
  }

  /**
   * The changefeed's retention policy, the oldest event it holds and the
   * last sequence it handed out.
   */
  changefeedStatus(db: DatabaseHandle): ChangefeedStatus {
    if (!this.bindings.lattice_changefeed_status) {
      throw new LatticeError(
        "the native library is too old to report the changefeed's status",
        LatticeErrorCode.Unsupported
      );
    }
    const mode = Buffer.alloc(1);
    const value = Buffer.alloc(8);
    const oldest = Buffer.alloc(8);
    const last = Buffer.alloc(8);
    this.checkError(this.bindings.lattice_changefeed_status(db, mode, value, oldest, last));
    const oldestSequence = oldest.readBigUInt64LE();
    return {
      retention: changefeedRetentionText(mode.readUInt8(0), value.readBigUInt64LE()),
      oldestSequence: oldestSequence === BigInt(0) ? null : oldestSequence,
      lastSequence: last.readBigUInt64LE(),
    };
  }

  /**
   * Apply the changefeed's retention policy in full now. Returns the number
   * of events dropped.
   */
  trimChangefeed(db: DatabaseHandle): bigint {
    if (!this.bindings.lattice_changefeed_trim) {
      throw new LatticeError(
        'the native library is too old to trim the changefeed',
        LatticeErrorCode.Unsupported
      );
    }
    const removed = Buffer.alloc(8);
    this.checkError(this.bindings.lattice_changefeed_trim(db, removed));
    return removed.readBigUInt64LE();
  }

  readStream(
    db: DatabaseHandle,
    stream: string,
    afterSequence = BigInt(0),
    limit = 100,
    timeoutMs = 0
  ): StreamRecord[] {
    const streamBuf = Buffer.from(stream, 'utf8');
    const batchOut: unknown[] = [null];
    const err = this.bindings.lattice_stream_read(
      db,
      streamBuf,
      streamBuf.length,
      afterSequence,
      limit,
      timeoutMs,
      batchOut
    );
    this.checkError(err);
    return this.takeStreamBatch(batchOut[0]);
  }

  /**
   * Read a stream on a koffi worker thread, so a wait of `timeoutMs` does not
   * block the event loop. Blocking it would also block the commit the reader
   * is waiting for whenever that commit comes from this same thread.
   */
  readStreamAsync(
    db: DatabaseHandle,
    stream: string,
    afterSequence = BigInt(0),
    limit = 100,
    timeoutMs = 0
  ): Promise<StreamRecord[]> {
    const streamBuf = Buffer.from(stream, 'utf8');
    const batchOut: unknown[] = [null];
    return new Promise((resolve, reject) => {
      this.bindings.lattice_stream_read.async(
        db,
        streamBuf,
        streamBuf.length,
        afterSequence,
        limit,
        timeoutMs,
        batchOut,
        (callErr: unknown, err: number) => {
          if (callErr) {
            reject(callErr);
            return;
          }
          try {
            this.checkError(err);
            resolve(this.takeStreamBatch(batchOut[0]));
          } catch (decodeErr) {
            reject(decodeErr);
          }
        }
      );
    });
  }

  /** Decode a stream batch into records and free it. */
  private takeStreamBatch(batch: unknown): StreamRecord[] {
    if (!batch) {
      return [];
    }

    try {
      const count = this.bindings.lattice_stream_batch_count(batch);
      const records: StreamRecord[] = [];
      for (let i = 0; i < count; i++) {
        const sequenceOut = Buffer.alloc(8);
        const kindOut: unknown[] = [null];
        const kindLenOut = [0];
        const payloadOut: unknown[] = [null];
        const getErr = this.bindings.lattice_stream_batch_get(
          batch,
          i,
          sequenceOut,
          kindOut,
          kindLenOut,
          payloadOut
        );
        this.checkError(getErr);
        const kindLen = kindLenOut[0] ?? 0;
        const kind = kindOut[0]
          ? koffi.decode(kindOut[0], 'char', kindLen) as string
          : '';
        records.push({
          sequence: sequenceOut.readBigUInt64LE(),
          kind,
          payload: this.nativeValueToJs(payloadOut[0]) as PropertyValue,
        });
      }
      return records;
    } finally {
      this.bindings.lattice_stream_batch_free(batch);
    }
  }

  getStreamOffset(db: DatabaseHandle, stream: string, consumer: string): bigint | null {
    const streamBuf = Buffer.from(stream, 'utf8');
    const consumerBuf = Buffer.from(consumer, 'utf8');
    const existsOut = Buffer.alloc(1);
    const sequenceOut = Buffer.alloc(8);
    const err = this.bindings.lattice_stream_get_offset(
      db,
      streamBuf,
      streamBuf.length,
      consumerBuf,
      consumerBuf.length,
      existsOut,
      sequenceOut
    );
    this.checkError(err);
    return existsOut.readUInt8() !== 0 ? sequenceOut.readBigUInt64LE() : null;
  }

  setStreamOffset(
    txn: TransactionHandle,
    stream: string,
    consumer: string,
    sequence: bigint
  ): void {
    const streamBuf = Buffer.from(stream, 'utf8');
    const consumerBuf = Buffer.from(consumer, 'utf8');
    const err = this.bindings.lattice_stream_set_offset(
      txn,
      streamBuf,
      streamBuf.length,
      consumerBuf,
      consumerBuf.length,
      sequence
    );
    this.checkError(err);
  }

  trimStream(txn: TransactionHandle, stream: string, throughSequence: bigint): void {
    const streamBuf = Buffer.from(stream, 'utf8');
    const err = this.bindings.lattice_stream_trim(
      txn,
      streamBuf,
      streamBuf.length,
      throughSequence
    );
    this.checkError(err);
  }

  /**
   * Get a value from a result set column.
   */
  resultGet(result: ResultHandle, index: number): unknown {
    const valueOut = this.makeValueOut();
    try {
      const err = this.bindings.lattice_result_get(result, index, valueOut);
      this.checkError(err);
      return this.nativeValueToJs(valueOut);
    } finally {
      koffi.free(valueOut);
    }
  }

  /**
   * Bind a parameter to a query.
   */
  queryBind(query: QueryHandle, name: string, value: unknown): void {
    const latticeValue = this.jsToLatticeValue(value);
    const err = this.bindings.lattice_query_bind(query, name, latticeValue);
    this.checkError(err);
  }

  /**
   * Create an empty LatticeValue for use as an out parameter.
   * koffi needs all union fields present to decode output properly.
   */
  private makeEmptyValue(): Record<string, unknown> {
    return {
      type: 0,
      data: {
        bool_val: false,
        int_val: BigInt(0),
        float_val: 0.0,
        string_val: { ptr: null, len: 0 },
        bytes_val: { ptr: null, len: 0 },
        vector_val: { ptr: null, dimensions: 0 },
        list_val: null,
        map_val: null,
      },
    };
  }

  private makeValueOut(): unknown {
    return koffi.alloc('lattice_value', 1);
  }

  private isPlainObject(value: unknown): value is Record<string, unknown> {
    if (value === null || typeof value !== 'object') {
      return false;
    }
    const proto = Object.getPrototypeOf(value);
    return proto === Object.prototype || proto === null;
  }

  private decodeListStruct(value: unknown): { items: unknown; len: number | bigint } {
    if (this.isPlainObject(value) && 'items' in value && 'len' in value) {
      return value as { items: unknown; len: number | bigint };
    }
    return koffi.decode(value as never, 'lattice_list') as { items: unknown; len: number | bigint };
  }

  private decodeMapStruct(value: unknown): { entries: unknown; len: number | bigint } {
    if (this.isPlainObject(value) && 'entries' in value && 'len' in value) {
      return value as { entries: unknown; len: number | bigint };
    }
    return koffi.decode(value as never, 'lattice_map') as { entries: unknown; len: number | bigint };
  }

  private decodeValueArray(value: unknown, len: number): Record<string, unknown>[] {
    if (Array.isArray(value)) {
      return value as Record<string, unknown>[];
    }
    if (!value || len === 0) {
      return [];
    }
    return koffi.decode(value as never, 'lattice_value', len) as Record<string, unknown>[];
  }

  private decodeMapEntryArray(value: unknown, len: number): Record<string, unknown>[] {
    if (Array.isArray(value)) {
      return value as Record<string, unknown>[];
    }
    if (!value || len === 0) {
      return [];
    }
    return koffi.decode(value as never, 'lattice_map_entry', len) as Record<string, unknown>[];
  }

  /**
   * Convert a JS value to a LatticeValue struct for FFI.
   * koffi unions require an object with a single property naming the active variant.
   */
  private jsToLatticeValue(value: unknown): Record<string, unknown> {
    if (value === null || value === undefined) {
      return { type: LatticeValueType.Null, data: { int_val: 0 } };
    }
    if (typeof value === 'boolean') {
      return { type: LatticeValueType.Bool, data: { bool_val: value } };
    }
    if (typeof value === 'number') {
      if (Number.isInteger(value)) {
        return { type: LatticeValueType.Int, data: { int_val: value } };
      }
      return { type: LatticeValueType.Float, data: { float_val: value } };
    }
    if (typeof value === 'bigint') {
      return { type: LatticeValueType.Int, data: { int_val: value } };
    }
    if (typeof value === 'string') {
      const buf = Buffer.from(value, 'utf8');
      return { type: LatticeValueType.String, data: { string_val: { ptr: buf, len: buf.length } } };
    }
    if (value instanceof Float32Array) {
      return { type: LatticeValueType.Vector, data: { vector_val: { ptr: value, dimensions: value.length } } };
    }
    if (value instanceof Uint8Array) {
      return { type: LatticeValueType.Bytes, data: { bytes_val: { ptr: value, len: value.length } } };
    }
    if (value instanceof Span) {
      return {
        type: LatticeValueType.Span,
        data: {
          span_val: {
            blob_id: value.blobId,
            offset: value.offset,
            length: value.length,
          },
        },
      };
    }
    if (Array.isArray(value)) {
      const items = value.map((item) => this.jsToLatticeValue(item));
      return {
        type: LatticeValueType.List,
        data: {
          list_val: {
            items,
            len: items.length,
          },
        },
      };
    }
    if (this.isPlainObject(value)) {
      const entries = Object.entries(value).map(([key, entryValue]) => {
        const keyBuffer = Buffer.from(key, 'utf8');
        return {
          key: keyBuffer,
          key_len: keyBuffer.length,
          value: this.jsToLatticeValue(entryValue),
        };
      });
      return {
        type: LatticeValueType.Map,
        data: {
          map_val: {
            entries,
            len: entries.length,
          },
        },
      };
    }
    throw new TypeError(`Unsupported value type: ${typeof value}`);
  }

  private decodeSize(value: unknown, offset: number): number {
    return Number(koffi.decode(value as never, offset, 'size_t') as number | bigint);
  }

  private decodePointer(value: unknown, offset: number): unknown {
    return koffi.decode(value as never, offset, 'void*');
  }

  private nativeValueToJs(value: unknown, offset = 0): unknown {
    const type = koffi.decode(value as never, offset, 'int') as number;
    const dataOffset = offset + LatticeFFI.VALUE_DATA_OFFSET;

    switch (type) {
      case LatticeValueType.Null:
        return null;
      case LatticeValueType.Bool:
        return koffi.decode(value as never, dataOffset, 'bool') as boolean;
      case LatticeValueType.Int: {
        const iv = koffi.decode(value as never, dataOffset, 'int64') as number | bigint;
        return typeof iv === 'bigint' ? iv : BigInt(iv);
      }
      case LatticeValueType.Float:
        return koffi.decode(value as never, dataOffset, 'double') as number;
      case LatticeValueType.String: {
        const ptr = this.decodePointer(value, dataOffset);
        const len = this.decodeSize(value, dataOffset + 8);
        if (!ptr || len === 0) return '';
        return koffi.decode(ptr as never, 'char', len) as string;
      }
      case LatticeValueType.Bytes: {
        const ptr = this.decodePointer(value, dataOffset);
        const len = this.decodeSize(value, dataOffset + 8);
        if (!ptr || len === 0) return new Uint8Array(0);
        return copyNativeBytes(ptr, len);
      }
      case LatticeValueType.Vector: {
        const ptr = this.decodePointer(value, dataOffset);
        const dims = Number(koffi.decode(value as never, dataOffset + 8, 'uint32') as number | bigint);
        if (!ptr || dims === 0) return new Float32Array(0);
        const floats = koffi.decode(ptr as never, 'float', dims) as number[];
        return new Float32Array(floats);
      }
      case LatticeValueType.List: {
        const listPtr = this.decodePointer(value, dataOffset);
        if (!listPtr) return [];
        const itemsPtr = this.decodePointer(listPtr, 0);
        const len = this.decodeSize(listPtr, 8);
        if (!itemsPtr || len === 0) return [];
        const items: unknown[] = [];
        for (let i = 0; i < len; i++) {
          items.push(this.nativeValueToJs(itemsPtr, i * LatticeFFI.VALUE_SIZE));
        }
        return items;
      }
      case LatticeValueType.Map: {
        const mapPtr = this.decodePointer(value, dataOffset);
        if (!mapPtr) return {};
        const entriesPtr = this.decodePointer(mapPtr, 0);
        const len = this.decodeSize(mapPtr, 8);
        const result: Record<string, unknown> = {};
        if (!entriesPtr || len === 0) return result;
        for (let i = 0; i < len; i++) {
          const entryOffset = i * LatticeFFI.MAP_ENTRY_SIZE;
          const keyPtr = this.decodePointer(entriesPtr, entryOffset);
          const keyLen = this.decodeSize(entriesPtr, entryOffset + 8);
          const key = !keyPtr || keyLen === 0
            ? ''
            : koffi.decode(keyPtr as never, 'char', keyLen) as string;
          result[key] = this.nativeValueToJs(
            entriesPtr,
            entryOffset + LatticeFFI.MAP_ENTRY_VALUE_OFFSET
          );
        }
        return result;
      }
      case LatticeValueType.Span: {
        const rawBid = koffi.decode(value as never, dataOffset, 'uint64') as number | bigint;
        const bid = typeof rawBid === 'bigint' ? rawBid : BigInt(rawBid);
        const spOff = Number(koffi.decode(value as never, dataOffset + 8, 'uint32') as number | bigint);
        const spLen = Number(koffi.decode(value as never, dataOffset + 12, 'uint32') as number | bigint);
        return new Span(bid, spOff, spLen);
      }
      default:
        throw new LatticeError(
          `Unsupported native value type: ${type}`,
          LatticeErrorCode.Unsupported
        );
    }
  }

  /**
   * Convert a LatticeValue struct from FFI to a JS value.
   */
  private latticeValueToJs(val: Record<string, unknown>): unknown {
    const type = val.type as number;
    const data = val.data as Record<string, unknown>;

    switch (type) {
      case LatticeValueType.Null:
        return null;
      case LatticeValueType.Bool:
        return data.bool_val as boolean;
      case LatticeValueType.Int: {
        // koffi returns int64 as BigInt; preserve BigInt for consistency
        const iv = data.int_val;
        return typeof iv === 'bigint' ? iv : BigInt(iv as number);
      }
      case LatticeValueType.Float:
        return data.float_val as number;
      case LatticeValueType.String: {
        const sv = data.string_val as { ptr: unknown; len: number | bigint };
        if (!sv.ptr) return '';
        // koffi may decode const char* directly as a JS string
        if (typeof sv.ptr === 'string') return sv.ptr;
        const len = Number(sv.len);
        if (len === 0) return '';
        return koffi.decode(sv.ptr, 'char', len) as string;
      }
      case LatticeValueType.Bytes: {
        const bv = data.bytes_val as { ptr: unknown; len: number | bigint };
        const len = Number(bv.len);
        if (!bv.ptr || len === 0) return new Uint8Array(0);
        return copyNativeBytes(bv.ptr, len);
      }
      case LatticeValueType.Vector: {
        const vv = data.vector_val as { ptr: unknown; dimensions: number | bigint };
        const dims = Number(vv.dimensions);
        if (!vv.ptr || dims === 0) return new Float32Array(0);
        const floats = koffi.decode(vv.ptr, 'float', dims) as number[];
        return new Float32Array(floats);
      }
      case LatticeValueType.List: {
        const listVal = this.decodeListStruct(data.list_val);
        const len = Number(listVal.len);
        const items = this.decodeValueArray(listVal.items, len);
        return items.map((item) => this.latticeValueToJs(item));
      }
      case LatticeValueType.Map: {
        const mapVal = this.decodeMapStruct(data.map_val);
        const len = Number(mapVal.len);
        const entries = this.decodeMapEntryArray(mapVal.entries, len);
        const result: Record<string, unknown> = {};
        for (const entry of entries) {
          const keyPtr = entry.key;
          const keyLen = Number(entry.key_len as number | bigint);
          const key = !keyPtr || keyLen === 0
            ? ''
            : koffi.decode(keyPtr as never, 'char', keyLen) as string;
          result[key] = this.latticeValueToJs(entry.value as Record<string, unknown>);
        }
        return result;
      }
      case LatticeValueType.Span: {
        const sv = data.span_val as {
          blob_id: number | bigint;
          offset: number | bigint;
          length: number | bigint;
        };
        const bid = typeof sv.blob_id === 'bigint' ? sv.blob_id : BigInt(sv.blob_id);
        return new Span(bid, Number(sv.offset), Number(sv.length));
      }
      default:
        throw new LatticeError(
          `Unsupported native value type: ${type}`,
          LatticeErrorCode.Unsupported
        );
    }
  }

  // ============================================================
  // Vector search operations
  // ============================================================

  /**
   * Search for similar vectors.
   */
  vectorSearch(
    db: DatabaseHandle,
    vector: Float32Array,
    k: number,
    efSearch: number = 0
  ): VectorResultHandle {
    const resultOut: unknown[] = [null];
    const err = this.bindings.lattice_vector_search(
      db,
      vector,
      vector.length,
      k,
      efSearch,
      resultOut
    );
    this.checkVectorError(err, 'search vectors');
    return resultOut[0];
  }

  /**
   * Search for similar vectors within `txn`.
   */
  vectorSearchInTxn(
    txn: TransactionHandle,
    vector: Float32Array,
    k: number,
    efSearch: number = 0
  ): VectorResultHandle {
    const resultOut: unknown[] = [null];
    const err = this.bindings.lattice_vector_search_txn(
      txn,
      vector,
      vector.length,
      k,
      efSearch,
      resultOut
    );
    this.checkVectorError(err, 'search vectors');
    return resultOut[0];
  }

  createNodeVectorIndex(
    db: DatabaseHandle,
    label: string,
    property: string,
    dimensions: number,
    options?: {
      metric?: VectorMetric;
      quantization?: VectorQuantization;
      m?: number;
      efConstruction?: number;
    }
  ): void {
    if (!this.bindings.lattice_node_vector_index_create) {
      throw new LatticeError(
        'the native library does not support scoped vector indexes',
        LatticeErrorCode.Unsupported
      );
    }
    if (!Number.isInteger(dimensions) || dimensions < 1 || dimensions > 4096) {
      throw new RangeError('dimensions must be an integer between 1 and 4096');
    }
    const metric = vectorMetricCode(options?.metric);
    const quantization = vectorQuantizationCode(options?.quantization);
    const m = options?.m ?? 0;
    const efConstruction = options?.efConstruction ?? 0;
    if (this.bindings.lattice_node_vector_index_create_with_options) {
      const err = this.bindings.lattice_node_vector_index_create_with_options(db, label, property, {
        dimensions,
        metric,
        quantization,
        m,
        ef_construction: efConstruction,
      });
      this.checkError(err);
      return;
    }
    if (quantization && quantization !== LatticeVectorQuantization.Sq8) {
      throw new LatticeError(
        'the native library is too old to support non-SQ8 vector quantization',
        LatticeErrorCode.Unsupported
      );
    }
    const err = this.bindings.lattice_node_vector_index_create(
      db,
      label,
      property,
      dimensions,
      metric,
      m,
      efConstruction
    );
    this.checkError(err);
  }

  dropNodeVectorIndex(db: DatabaseHandle, label: string, property: string): void {
    if (!this.bindings.lattice_node_vector_index_drop) {
      throw new LatticeError(
        'the native library does not support scoped vector indexes',
        LatticeErrorCode.Unsupported
      );
    }
    const err = this.bindings.lattice_node_vector_index_drop(db, label, property);
    this.checkError(err);
  }

  hasNodeVectorIndex(db: DatabaseHandle, label: string, property: string): boolean {
    if (!this.bindings.lattice_node_vector_index_exists) {
      throw new LatticeError(
        'the native library does not support scoped vector indexes',
        LatticeErrorCode.Unsupported
      );
    }
    const out = Buffer.alloc(1);
    const err = this.bindings.lattice_node_vector_index_exists(db, label, property, out);
    this.checkError(err);
    return out.readUInt8(0) !== 0;
  }

  vectorSearchIndex(
    db: DatabaseHandle,
    label: string,
    property: string,
    vector: Float32Array,
    k: number,
    efSearch: number = 0
  ): VectorResultHandle {
    if (!this.bindings.lattice_vector_search_index) {
      throw new LatticeError(
        'the native library does not support scoped vector indexes',
        LatticeErrorCode.Unsupported
      );
    }
    const resultOut: unknown[] = [null];
    const err = this.bindings.lattice_vector_search_index(
      db,
      label,
      property,
      vector,
      vector.length,
      k,
      efSearch,
      resultOut
    );
    this.checkError(err);
    return resultOut[0];
  }

  vectorSearchIndexInTxn(
    txn: TransactionHandle,
    label: string,
    property: string,
    vector: Float32Array,
    k: number,
    efSearch: number = 0
  ): VectorResultHandle {
    if (!this.bindings.lattice_vector_search_index_txn) {
      throw new LatticeError(
        'the native library does not support scoped vector indexes',
        LatticeErrorCode.Unsupported
      );
    }
    const resultOut: unknown[] = [null];
    const err = this.bindings.lattice_vector_search_index_txn(
      txn,
      label,
      property,
      vector,
      vector.length,
      k,
      efSearch,
      resultOut
    );
    this.checkError(err);
    return resultOut[0];
  }

  vectorSearchFiltered(
    db: DatabaseHandle,
    label: string | null,
    vectorProperty: string | null,
    vector: Float32Array,
    k: number,
    efSearch: number,
    filterProperty: string,
    filterValue: PropertyValue
  ): VectorResultHandle {
    if (!this.bindings.lattice_vector_search_filtered) {
      throw new LatticeError(
        'the native library does not support filtered vector search',
        LatticeErrorCode.Unsupported
      );
    }
    const resultOut: unknown[] = [null];
    const cVal = this.jsToLatticeValue(filterValue);
    const err = this.bindings.lattice_vector_search_filtered(
      db,
      label,
      vectorProperty,
      vector,
      vector.length,
      k,
      efSearch,
      filterProperty,
      cVal,
      resultOut
    );
    if (vectorProperty === null) {
      this.checkVectorError(err, 'search vectors');
    } else {
      this.checkError(err);
    }
    return resultOut[0];
  }

  vectorSearchFilteredInTxn(
    txn: TransactionHandle,
    label: string | null,
    vectorProperty: string | null,
    vector: Float32Array,
    k: number,
    efSearch: number,
    filterProperty: string,
    filterValue: PropertyValue
  ): VectorResultHandle {
    if (!this.bindings.lattice_vector_search_filtered_txn) {
      throw new LatticeError(
        'the native library does not support filtered vector search',
        LatticeErrorCode.Unsupported
      );
    }
    const resultOut: unknown[] = [null];
    const cVal = this.jsToLatticeValue(filterValue);
    const err = this.bindings.lattice_vector_search_filtered_txn(
      txn,
      label,
      vectorProperty,
      vector,
      vector.length,
      k,
      efSearch,
      filterProperty,
      cVal,
      resultOut
    );
    if (vectorProperty === null) {
      this.checkVectorError(err, 'search vectors');
    } else {
      this.checkError(err);
    }
    return resultOut[0];
  }

  /**
   * Get the count of vector search results.
   */
  vectorResultCount(result: VectorResultHandle): number {
    return this.bindings.lattice_vector_result_count(result);
  }

  /**
   * Get a vector search result by index.
   */
  vectorResultGet(
    result: VectorResultHandle,
    index: number
  ): { nodeId: bigint; distance: number } {
    const nodeIdOut = Buffer.alloc(8);
    const distanceOut = Buffer.alloc(4);
    const err = this.bindings.lattice_vector_result_get(
      result,
      index,
      nodeIdOut,
      distanceOut
    );
    this.checkError(err);
    return {
      nodeId: nodeIdOut.readBigUInt64LE(),
      distance: distanceOut.readFloatLE(),
    };
  }

  /**
   * Free vector search results.
   */
  vectorResultFree(result: VectorResultHandle): void {
    this.bindings.lattice_vector_result_free(result);
  }

  // ============================================================
  // Full-text search operations
  // ============================================================

  /**
   * Declare a full-text index over one label/property pair.
   */
  createNodeFtsIndex(
    db: DatabaseHandle,
    label: string,
    property: string,
    options?: FtsIndexOptions
  ): void {
    const resolved = this.resolveFtsIndexOptions(options);
    if (resolved && this.bindings.lattice_node_fts_index_create_with_options) {
      const err = this.bindings.lattice_node_fts_index_create_with_options(
        db,
        label,
        property,
        resolved
      );
      this.checkError(err);
      return;
    }
    const err = this.bindings.lattice_node_fts_index_create(db, label, property);
    this.checkError(err);
  }

  /**
   * Remove a declared full-text index and everything it stored.
   */
  dropNodeFtsIndex(db: DatabaseHandle, label: string, property: string): void {
    const err = this.bindings.lattice_node_fts_index_drop(db, label, property);
    this.checkError(err);
  }

  /**
   * Whether an index is declared for this label and property.
   */
  hasNodeFtsIndex(db: DatabaseHandle, label: string, property: string): boolean {
    const out = Buffer.alloc(1);
    const err = this.bindings.lattice_node_fts_index_exists(db, label, property, out);
    this.checkError(err);
    return out[0] !== 0;
  }

  /**
   * Declare a full-text index over one relationship type/property pair.
   */
  createEdgeFtsIndex(
    db: DatabaseHandle,
    edgeType: string,
    property: string,
    options?: FtsIndexOptions
  ): void {
    const resolved = this.resolveFtsIndexOptions(options);
    if (resolved && this.bindings.lattice_edge_fts_index_create_with_options) {
      const err = this.bindings.lattice_edge_fts_index_create_with_options(
        db,
        edgeType,
        property,
        resolved
      );
      this.checkError(err);
      return;
    }
    const err = this.bindings.lattice_edge_fts_index_create(db, edgeType, property);
    this.checkError(err);
  }

  private resolveFtsIndexOptions(options?: FtsIndexOptions): {
    use_stemming: boolean;
    split_identifiers: boolean;
    trigrams: boolean;
    remove_stop_words: boolean;
    remove_accents: boolean;
  } | null {
    if (!options) return null;
    if (options.preset !== undefined && options.preset !== 'default' && options.preset !== 'code') {
      throw new Error(`Unsupported FTS preset '${String(options.preset)}'; expected 'default' or 'code'`);
    }
    const use_stemming = options.stemming ?? true;
    const split_identifiers = options.splitIdentifiers ?? true;
    const trigrams = options.trigrams ?? (options.preset === 'code');
    const remove_stop_words = options.removeStopWords ?? true;
    const remove_accents = options.removeAccents ?? true;
    if (use_stemming && split_identifiers && !trigrams && remove_stop_words && remove_accents) {
      return null;
    }
    return {
      use_stemming,
      split_identifiers,
      trigrams,
      remove_stop_words,
      remove_accents,
    };
  }

  /**
   * Remove a declared relationship full-text index.
   */
  dropEdgeFtsIndex(db: DatabaseHandle, edgeType: string, property: string): void {
    const err = this.bindings.lattice_edge_fts_index_drop(db, edgeType, property);
    this.checkError(err);
  }

  /**
   * Whether an index is declared for this relationship type and property.
   */
  hasEdgeFtsIndex(db: DatabaseHandle, edgeType: string, property: string): boolean {
    const out = Buffer.alloc(1);
    const err = this.bindings.lattice_edge_fts_index_exists(db, edgeType, property, out);
    this.checkError(err);
    return out[0] !== 0;
  }

  /**
   * Search one declared index.
   */
  ftsSearch(
    db: DatabaseHandle,
    label: string,
    property: string,
    query: string,
    limit: number
  ): FtsResultHandle {
    const resultOut: unknown[] = [null];
    const err = this.bindings.lattice_fts_search(
      db,
      label,
      property,
      query,
      Buffer.byteLength(query, 'utf8'),
      limit,
      resultOut
    );
    this.checkError(err);
    return resultOut[0];
  }

  /**
   * Search one declared index within `txn`.
   */
  ftsSearchInTxn(
    txn: TransactionHandle,
    label: string,
    property: string,
    query: string,
    limit: number
  ): FtsResultHandle {
    const resultOut: unknown[] = [null];
    const err = this.bindings.lattice_fts_search_txn(
      txn,
      label,
      property,
      query,
      Buffer.byteLength(query, 'utf8'),
      limit,
      resultOut
    );
    this.checkError(err);
    return resultOut[0];
  }

  /**
   * Search one declared index with fuzzy matching.
   */
  ftsSearchFuzzy(
    db: DatabaseHandle,
    label: string,
    property: string,
    query: string,
    limit: number,
    maxDistance: number = 0,
    minTermLength: number = 0
  ): FtsResultHandle {
    const resultOut: unknown[] = [null];
    const err = this.bindings.lattice_fts_search_fuzzy(
      db,
      label,
      property,
      query,
      Buffer.byteLength(query, 'utf8'),
      limit,
      maxDistance,
      minTermLength,
      resultOut
    );
    this.checkError(err);
    return resultOut[0];
  }

  /**
   * Search one declared index with fuzzy matching within `txn`.
   */
  ftsSearchFuzzyInTxn(
    txn: TransactionHandle,
    label: string,
    property: string,
    query: string,
    limit: number,
    maxDistance: number = 0,
    minTermLength: number = 0
  ): FtsResultHandle {
    const resultOut: unknown[] = [null];
    const err = this.bindings.lattice_fts_search_fuzzy_txn(
      txn,
      label,
      property,
      query,
      Buffer.byteLength(query, 'utf8'),
      limit,
      maxDistance,
      minTermLength,
      resultOut
    );
    this.checkError(err);
    return resultOut[0];
  }

  ftsSearchFiltered(
    db: DatabaseHandle,
    label: string,
    property: string,
    query: string,
    limit: number,
    filterProperty: string,
    filterValue: PropertyValue
  ): FtsResultHandle {
    if (!this.bindings.lattice_fts_search_filtered) {
      throw new LatticeError(
        'the native library does not support filtered FTS search',
        LatticeErrorCode.Unsupported
      );
    }
    const resultOut: unknown[] = [null];
    const cVal = this.jsToLatticeValue(filterValue);
    const err = this.bindings.lattice_fts_search_filtered(
      db,
      label,
      property,
      query,
      limit,
      filterProperty,
      cVal,
      resultOut
    );
    this.checkError(err);
    return resultOut[0];
  }

  ftsSearchFilteredInTxn(
    txn: TransactionHandle,
    label: string,
    property: string,
    query: string,
    limit: number,
    filterProperty: string,
    filterValue: PropertyValue
  ): FtsResultHandle {
    if (!this.bindings.lattice_fts_search_filtered_txn) {
      throw new LatticeError(
        'the native library does not support filtered FTS search',
        LatticeErrorCode.Unsupported
      );
    }
    const resultOut: unknown[] = [null];
    const cVal = this.jsToLatticeValue(filterValue);
    const err = this.bindings.lattice_fts_search_filtered_txn(
      txn,
      label,
      property,
      query,
      limit,
      filterProperty,
      cVal,
      resultOut
    );
    this.checkError(err);
    return resultOut[0];
  }

  ftsResultCount(result: FtsResultHandle): number {
    return this.bindings.lattice_fts_result_count(result);
  }

  /**
   * Get an FTS result by index.
   */
  ftsResultGet(
    result: FtsResultHandle,
    index: number
  ): { nodeId: bigint; score: number } {
    const nodeIdOut = Buffer.alloc(8);
    const scoreOut = Buffer.alloc(4);
    const err = this.bindings.lattice_fts_result_get(
      result,
      index,
      nodeIdOut,
      scoreOut
    );
    this.checkError(err);
    return {
      nodeId: nodeIdOut.readBigUInt64LE(),
      score: scoreOut.readFloatLE(),
    };
  }

  /**
   * Free FTS results.
   */
  ftsResultFree(result: FtsResultHandle): void {
    this.bindings.lattice_fts_result_free(result);
  }

  // ============================================================
  // Edge operations
  // ============================================================

  /**
   * Create an edge between two nodes.
   */
  createEdge(
    txn: TransactionHandle,
    source: bigint,
    target: bigint,
    edgeType: string
  ): bigint {
    const edgeOut = Buffer.alloc(8);
    const err = this.bindings.lattice_edge_create(
      txn,
      source,
      target,
      edgeType,
      edgeOut
    );
    this.checkError(err);
    return edgeOut.readBigUInt64LE();
  }

  /**
   * Delete an edge.
   */
  deleteEdge(
    txn: TransactionHandle,
    source: bigint,
    target: bigint,
    edgeType: string
  ): void {
    const err = this.bindings.lattice_edge_delete(txn, source, target, edgeType);
    this.checkError(err);
  }

  /**
   * Set a property on an edge.
   */
  setEdgeProperty(
    txn: TransactionHandle,
    edgeId: bigint,
    key: string,
    value: unknown
  ): void {
    const latticeValue = this.jsToLatticeValue(value);
    const err = this.bindings.lattice_edge_set_property(txn, edgeId, key, latticeValue);
    this.checkError(err);
  }

  /**
   * Get a property from an edge.
   */
  getEdgeProperty(
    txn: TransactionHandle,
    edgeId: bigint,
    key: string
  ): unknown {
    const valueOut = this.makeValueOut();
    let ownsNativeValue = false;
    try {
      const err = this.bindings.lattice_edge_get_property(txn, edgeId, key, valueOut);
      if (err === LatticeErrorCode.NotFound) {
        return null;
      }
      this.checkError(err);
      ownsNativeValue = true;
      return this.nativeValueToJs(valueOut);
    } finally {
      if (ownsNativeValue) {
        this.bindings.lattice_value_free(valueOut);
      }
      koffi.free(valueOut);
    }
  }

  /**
   * Remove a property from an edge.
   */
  removeEdgeProperty(
    txn: TransactionHandle,
    edgeId: bigint,
    key: string
  ): void {
    const err = this.bindings.lattice_edge_remove_property(txn, edgeId, key);
    this.checkError(err);
  }

  /**
   * Get outgoing edges from a node.
   */
  getOutgoingEdges(txn: TransactionHandle, nodeId: bigint): EdgeResultHandle {
    const resultOut: unknown[] = [null];
    const err = this.bindings.lattice_edge_get_outgoing(txn, nodeId, resultOut);
    this.checkError(err);
    return resultOut[0];
  }

  /**
   * Get incoming edges to a node.
   */
  getIncomingEdges(txn: TransactionHandle, nodeId: bigint): EdgeResultHandle {
    const resultOut: unknown[] = [null];
    const err = this.bindings.lattice_edge_get_incoming(txn, nodeId, resultOut);
    this.checkError(err);
    return resultOut[0];
  }

  /**
   * Get outgoing edges from a node filtered by edge type.
   */
  getOutgoingEdgesByType(
    txn: TransactionHandle,
    nodeId: bigint,
    edgeType: string,
    limit = 0
  ): EdgeResultHandle {
    const resultOut: unknown[] = [null];
    const err = this.bindings.lattice_edge_get_outgoing_by_type(
      txn,
      nodeId,
      edgeType,
      limit,
      resultOut
    );
    this.checkError(err);
    return resultOut[0];
  }

  /**
   * Get incoming edges to a node filtered by edge type.
   */
  getIncomingEdgesByType(
    txn: TransactionHandle,
    nodeId: bigint,
    edgeType: string,
    limit = 0
  ): EdgeResultHandle {
    const resultOut: unknown[] = [null];
    const err = this.bindings.lattice_edge_get_incoming_by_type(
      txn,
      nodeId,
      edgeType,
      limit,
      resultOut
    );
    this.checkError(err);
    return resultOut[0];
  }

  /**
   * Get the count of edge results.
   */
  edgeResultCount(result: EdgeResultHandle): number {
    return this.bindings.lattice_edge_result_count(result);
  }

  /**
   * Every edge of a result, with its properties.
   *
   * One set of out buffers serves the whole list: allocating them per edge
   * took about as long as reading the edges.
   */
  readEdges(txn: TransactionHandle, result: EdgeResultHandle): Edge[] {
    const count = this.edgeResultCount(result);
    const edges: Edge[] = [];
    if (count === 0) return edges;
    const getProperties = this.bindings.lattice_edge_get_properties;
    if (!getProperties) {
      throw new LatticeError(
        'lattice_edge_get_properties is required to read the properties of an edge',
        LatticeErrorCode.Unsupported
      );
    }

    const idOut = Buffer.alloc(8);
    const sourceOut = Buffer.alloc(8);
    const targetOut = Buffer.alloc(8);
    const typeOut: unknown[] = [null];
    const typeLenOut = Buffer.alloc(4);
    const valueOut = this.makeValueOut();
    try {
      for (let i = 0; i < count; i++) {
        this.checkError(this.bindings.lattice_edge_result_get_id(result, i, idOut));
        this.checkError(
          this.bindings.lattice_edge_result_get(result, i, sourceOut, targetOut, typeOut, typeLenOut)
        );
        const id = idOut.readBigUInt64LE();
        // Read by its length: libraries before 0.17.0 did not NUL-terminate it.
        const typeLen = typeLenOut.readUInt32LE();
        const type = typeOut[0] && typeLen > 0
          ? koffi.decode(typeOut[0] as never, 'char', typeLen) as string
          : '';

        this.checkError(getProperties(txn, id, valueOut));
        let properties: Record<string, PropertyValue>;
        try {
          properties = this.nativeValueToJs(valueOut) as Record<string, PropertyValue>;
        } finally {
          this.bindings.lattice_value_free(valueOut);
        }
        edges.push({
          id,
          sourceId: sourceOut.readBigUInt64LE(),
          targetId: targetOut.readBigUInt64LE(),
          type,
          properties,
        });
      }
    } finally {
      koffi.free(valueOut);
    }
    return edges;
  }

  /**
   * Free edge results.
   */
  edgeResultFree(result: EdgeResultHandle): void {
    this.bindings.lattice_edge_result_free(result);
  }

  // ============================================================
  // Query operations
  // ============================================================

  /**
   * Prepare a Cypher query.
   */
  queryPrepare(db: DatabaseHandle, cypher: string): QueryHandle {
    const queryOut: unknown[] = [null];
    const err = this.bindings.lattice_query_prepare(db, cypher, queryOut);
    this.checkError(err);
    return queryOut[0];
  }

  /**
   * Bind a vector parameter to a query.
   */
  queryBindVector(
    query: QueryHandle,
    name: string,
    vector: Float32Array
  ): void {
    const err = this.bindings.lattice_query_bind_vector(
      query,
      name,
      vector,
      vector.length
    );
    this.checkError(err);
  }

  /**
   * Execute a prepared query.
   */
  queryExecute(query: QueryHandle, txn: TransactionHandle): ResultHandle {
    const resultOut: unknown[] = [null];
    const err = this.bindings.lattice_query_execute(query, txn, resultOut);
    this.checkQueryError(err, query);
    return resultOut[0];
  }

  /**
   * Free a prepared query.
   */
  queryFree(query: QueryHandle): void {
    this.bindings.lattice_query_free(query);
  }

  /**
   * Whether executing this query could change the database.
   *
   * Used to choose between a read-only and a read-write transaction.
   */
  queryWrites(query: QueryHandle): boolean {
    return this.bindings.lattice_query_writes(query);
  }

  /**
   * Clear the query cache.
   */
  cacheClear(db: DatabaseHandle): void {
    const err = this.bindings.lattice_query_cache_clear(db);
    this.checkError(err);
  }

  /**
   * Get query cache statistics.
   */
  cacheStats(db: DatabaseHandle): { entries: number; hits: number; misses: number } {
    const entriesOut = Buffer.alloc(4);
    const hitsOut = Buffer.alloc(8);
    const missesOut = Buffer.alloc(8);
    const err = this.bindings.lattice_query_cache_stats(db, entriesOut, hitsOut, missesOut);
    this.checkError(err);
    return {
      entries: entriesOut.readUInt32LE(),
      hits: Number(hitsOut.readBigUInt64LE()),
      misses: Number(missesOut.readBigUInt64LE()),
    };
  }

  // ============================================================
  // Result operations
  // ============================================================

  /**
   * Advance to the next row in results.
   */
  resultNext(result: ResultHandle): boolean {
    return this.bindings.lattice_result_next(result);
  }

  /**
   * Get the column count.
   */
  resultColumnCount(result: ResultHandle): number {
    return this.bindings.lattice_result_column_count(result);
  }

  /**
   * Get a column name.
   */
  resultColumnName(result: ResultHandle, index: number): string {
    return this.bindings.lattice_result_column_name(result, index);
  }

  /**
   * Free a result set.
   */
  resultFree(result: ResultHandle): void {
    this.bindings.lattice_result_free(result);
  }

  // ============================================================
  // Embedding operations
  // ============================================================

  /**
   * Generate a hash embedding (built-in, no external service).
   */
  hashEmbed(text: string, dimensions: number): Float32Array {
    const vectorOut: unknown[] = [null];
    const dimsOut = Buffer.alloc(4);
    const err = this.bindings.lattice_hash_embed(
      text,
      Buffer.byteLength(text, 'utf8'),
      dimensions,
      vectorOut,
      dimsOut
    );
    this.checkError(err);

    const dims = dimsOut.readUInt32LE();
    const ptr = vectorOut[0];

    try {
      const floats = koffi.decode(ptr, 'float', dims) as number[];
      return new Float32Array(floats);
    } finally {
      this.bindings.lattice_hash_embed_free(ptr, dims);
    }
  }

  /**
   * Generate a neural embedding locally using LatticeDB's native GGUF BERT engine.
   */
  localEmbed(text: string, model?: string): Float32Array {
    if (!this.bindings.lattice_local_embed) {
      throw new LatticeError(
        'lattice_local_embed is not available in the native library',
        LatticeErrorCode.Unsupported
      );
    }
    const vectorOut: unknown[] = [null];
    const dimsOut = Buffer.alloc(4);
    const err = this.bindings.lattice_local_embed(
      text,
      Buffer.byteLength(text, 'utf8'),
      model ?? null,
      vectorOut,
      dimsOut
    );
    this.checkError(err);

    const dims = dimsOut.readUInt32LE();
    const ptr = vectorOut[0];
    try {
      const floats = koffi.decode(ptr, 'float', dims) as number[];
      return new Float32Array(floats);
    } finally {
      this.bindings.lattice_hash_embed_free(ptr, dims);
    }
  }

  /**
   * Embed a batch of UTF-8 strings in one native GGUF forward pass.
   */
  localEmbedBatch(texts: string[], model?: string): Float32Array[] {
    if (texts.length === 0) {
      return [];
    }
    if (!this.bindings.lattice_local_embed_batch || texts.some((t) => t.includes('\0'))) {
      return texts.map((t) => this.localEmbed(t, model));
    }

    const vectorsOut: unknown[] = [null];
    const dimsOut = Buffer.alloc(4);
    const err = this.bindings.lattice_local_embed_batch(
      texts,
      null,
      texts.length,
      model ?? null,
      vectorsOut,
      dimsOut
    );
    this.checkError(err);

    const dims = dimsOut.readUInt32LE();
    const total = texts.length * dims;
    const ptr = vectorsOut[0];
    try {
      const floats = koffi.decode(ptr, 'float', total) as number[];
      const flat = new Float32Array(floats);
      const out: Float32Array[] = [];
      for (let i = 0; i < texts.length; i++) {
        out.push(flat.slice(i * dims, (i + 1) * dims));
      }
      return out;
    } finally {
      this.bindings.lattice_hash_embed_free(ptr, total);
    }
  }

  /**
   * Inspect or pre-pull a local GGUF embedding model.
   */
  localEmbedInfo(
    model?: string,
    pullIfMissing: boolean = true
  ): { dimensions: number; backend: string; path: string } {
    if (!this.bindings.lattice_local_embed_info) {
      throw new LatticeError(
        'lattice_local_embed_info is not available in the native library',
        LatticeErrorCode.Unsupported
      );
    }
    const dimsOut = Buffer.alloc(4);
    const backendOut: unknown[] = [null];
    const pathOut: unknown[] = [null];
    const err = this.bindings.lattice_local_embed_info(
      model ?? null,
      pullIfMissing,
      dimsOut,
      backendOut,
      pathOut
    );
    this.checkError(err);

    let backendStr = '';
    let pathStr = '';
    try {
      if (backendOut[0]) {
        backendStr = koffi.decode(backendOut[0], 'char', -1) as string;
      }
      if (pathOut[0]) {
        pathStr = koffi.decode(pathOut[0], 'char', -1) as string;
      }
    } finally {
      if (backendOut[0]) {
        this.bindings.lattice_free_string(backendOut[0]);
      }
      if (pathOut[0]) {
        this.bindings.lattice_free_string(pathOut[0]);
      }
    }

    return {
      dimensions: dimsOut.readUInt32LE(),
      backend: backendStr,
      path: pathStr,
    };
  }

  /**
   * Score candidate documents against `query` in `[0.0, 1.0]` using LatticeDB's
   * native GGUF cross-encoder reranker (or bi-encoder cosine fallback).
   */
  localRerank(query: string, docs: string[], model?: string): number[] {
    if (docs.length === 0) {
      return [];
    }
    if (!this.bindings.lattice_local_rerank) {
      throw new LatticeError(
        'lattice_local_rerank is not available in the native library',
        LatticeErrorCode.Unsupported
      );
    }
    const queryBuf = Buffer.from(query, 'utf8');
    const safeDocs = docs.some((d) => d.includes('\0'))
      ? docs.map((d) => d.replace(/\0/g, ' '))
      : docs;
    const scoresBuf = Buffer.alloc(safeDocs.length * 4);
    const err = this.bindings.lattice_local_rerank(
      queryBuf,
      queryBuf.length,
      safeDocs,
      null,
      safeDocs.length,
      model ?? null,
      scoresBuf
    );
    this.checkError(err);

    const out: number[] = new Array<number>(safeDocs.length);
    for (let i = 0; i < safeDocs.length; i++) {
      out[i] = scoresBuf.readFloatLE(i * 4);
    }
    return out;
  }

  /**
   * Create an HTTP embedding client.
   */
  embeddingClientCreate(config: {
    endpoint: string;
    model?: string;
    apiFormat?: number;
    apiKey?: string | null;
    timeoutMs?: number;
  }): EmbeddingClientHandle {
    const cConfig = {
      endpoint: config.endpoint,
      model: config.model ?? 'nomic-embed-text',
      api_format: config.apiFormat ?? 0,
      api_key: config.apiKey ?? null,
      timeout_ms: config.timeoutMs ?? 0,
    };

    const clientOut: unknown[] = [null];
    const err = this.bindings.lattice_embedding_client_create(cConfig, clientOut);
    this.checkError(err);
    return clientOut[0];
  }

  /**
   * Generate an embedding via an HTTP embedding client.
   */
  embeddingClientEmbed(client: EmbeddingClientHandle, text: string): Float32Array {
    const vectorOut: unknown[] = [null];
    const dimsOut = Buffer.alloc(4);
    const err = this.bindings.lattice_embedding_client_embed(
      client,
      text,
      Buffer.byteLength(text, 'utf8'),
      vectorOut,
      dimsOut
    );
    this.checkError(err);

    const dims = dimsOut.readUInt32LE();
    const ptr = vectorOut[0];

    try {
      const floats = koffi.decode(ptr, 'float', dims) as number[];
      return new Float32Array(floats);
    } finally {
      this.bindings.lattice_hash_embed_free(ptr, dims);
    }
  }

  /**
   * Free an HTTP embedding client.
   */
  embeddingClientFree(client: EmbeddingClientHandle): void {
    this.bindings.lattice_embedding_client_free(client);
  }

  // ============================================================
  // Personalized PageRank & GraphRAG Context Retrieval
  // ============================================================

  personalizedPageRank(
    handle: DatabaseHandle | TransactionHandle,
    isTxn: boolean,
    seeds: Array<bigint | PprSeed>,
    options: PprOptions = {}
  ): PprNode[] {
    const fn = isTxn ? this.bindings.lattice_graph_ppr_txn : this.bindings.lattice_graph_ppr;
    if (
      !fn ||
      !this.bindings.lattice_ppr_result_count ||
      !this.bindings.lattice_ppr_result_get ||
      !this.bindings.lattice_ppr_result_free
    ) {
      throw new LatticeError(
        'the native library does not support personalizedPageRank',
        LatticeErrorCode.Unsupported
      );
    }

    const seedCount = seeds.length;
    let seedIdsBuf: Buffer | null = null;
    let seedWeightsArr: Float64Array | null = null;
    let hasCustomWeight = false;

    if (seedCount > 0) {
      seedIdsBuf = Buffer.alloc(seedCount * 8);
      seedWeightsArr = new Float64Array(seedCount);
      for (let i = 0; i < seedCount; i++) {
        const s = seeds[i]!;
        if (typeof s === 'bigint') {
          seedIdsBuf.writeBigUInt64LE(s, i * 8);
          seedWeightsArr[i] = 1.0;
        } else {
          seedIdsBuf.writeBigUInt64LE(s.nodeId, i * 8);
          const w = s.weight ?? 1.0;
          seedWeightsArr[i] = w;
          if (s.weight !== undefined) {
            hasCustomWeight = true;
          }
        }
      }
    }

    const resultOut: unknown[] = [null];
    const err = fn(
      handle,
      seedIdsBuf,
      hasCustomWeight ? seedWeightsArr : null,
      seedCount,
      options.damping ?? 0.85,
      options.epsilon ?? 1e-4,
      options.maxHops ?? 3,
      options.maxResults ?? 50,
      options.penalizeHubs ?? false,
      resultOut
    );
    this.checkError(err);

    const resHandle = resultOut[0];
    try {
      const count = this.bindings.lattice_ppr_result_count(resHandle);
      const out: PprNode[] = [];
      const idBuf = Buffer.alloc(8);
      const scoreBuf = Buffer.alloc(8);
      const hopBuf = Buffer.alloc(2);
      const isSeedBuf = Buffer.alloc(1);

      for (let i = 0; i < count; i++) {
        this.checkError(
          this.bindings.lattice_ppr_result_get(resHandle, i, idBuf, scoreBuf, hopBuf, isSeedBuf)
        );
        out.push({
          nodeId: idBuf.readBigUInt64LE(0),
          score: scoreBuf.readDoubleLE(0),
          hop: hopBuf.readUInt16LE(0),
          isSeed: isSeedBuf.readUInt8(0) !== 0,
        });
      }
      return out;
    } finally {
      if (resHandle) {
        this.bindings.lattice_ppr_result_free(resHandle);
      }
    }
  }

  retrieveContext(
    handle: DatabaseHandle | TransactionHandle,
    isTxn: boolean,
    options: ContextOptions = {}
  ): ContextResult {
    if (options.filterProperty === undefined && options.filterValue !== undefined) {
      throw new TypeError('filterProperty is required when filterValue is provided');
    }

    const fnV4 = isTxn
      ? this.bindings.lattice_retrieve_context_txn_v4
      : this.bindings.lattice_retrieve_context_v4;
    const fnV3 = isTxn
      ? this.bindings.lattice_retrieve_context_txn_v3
      : this.bindings.lattice_retrieve_context_v3;
    const fnV2 = isTxn
      ? this.bindings.lattice_retrieve_context_txn_v2
      : this.bindings.lattice_retrieve_context_v2;
    const fnV1 = isTxn
      ? this.bindings.lattice_retrieve_context_txn
      : this.bindings.lattice_retrieve_context;
    const fn = fnV4 ?? fnV3 ?? fnV2 ?? fnV1;
    if (
      !fn ||
      !this.bindings.lattice_context_result_node_count ||
      !this.bindings.lattice_context_result_get_node ||
      !this.bindings.lattice_context_result_edge_count ||
      !this.bindings.lattice_context_result_get_edge ||
      !this.bindings.lattice_context_result_json ||
      !this.bindings.lattice_context_result_free
    ) {
      throw new LatticeError(
        'the native library does not support retrieveContext',
        LatticeErrorCode.Unsupported
      );
    }
    if (
      !fnV4 &&
      (options.windowStartMs !== undefined ||
        options.windowEndMs !== undefined ||
        Boolean(options.windowStrict) ||
        options.filterProperty !== undefined)
    ) {
      throw new LatticeError(
        'lattice_retrieve_context_v4 is required for windowStartMs, windowEndMs, ' +
          'windowStrict, and filterProperty',
        LatticeErrorCode.Unsupported
      );
    }

    const queryBuf = options.query !== undefined ? Buffer.from(options.query, 'utf8') : null;
    const vecArr =
      options.queryVector !== undefined
        ? options.queryVector instanceof Float32Array
          ? options.queryVector
          : new Float32Array(options.queryVector)
        : null;

    let seedsBuf: Buffer | null = null;
    const seedCount = options.seeds?.length ?? 0;
    if (seedCount > 0 && options.seeds) {
      seedsBuf = Buffer.alloc(seedCount * 8);
      for (let i = 0; i < seedCount; i++) {
        seedsBuf.writeBigUInt64LE(options.seeds[i]!, i * 8);
      }
    }

    const hasAsOf = options.asOfMs !== undefined;
    const asOfVal = hasAsOf ? BigInt(options.asOfMs!) : 0n;
    const hasRefTime = options.referenceTimeMs !== undefined;
    const refTimeVal = hasRefTime ? BigInt(options.referenceTimeMs!) : 0n;
    const halfLifeVal =
      options.recencyHalfLifeMs !== undefined ? BigInt(options.recencyHalfLifeMs) : 0n;

    const baseOpts = {
      query_text: queryBuf,
      query_text_len: queryBuf ? queryBuf.length : 0,
      fts_label: options.ftsLabel ?? null,
      fts_property: options.ftsProperty ?? null,
      query_vector: vecArr,
      query_vector_dims: vecArr ? vecArr.length : 0,
      vector_label: options.vectorLabel ?? null,
      vector_property: options.vectorProperty ?? null,
      seed_node_ids: seedsBuf,
      seed_count: seedCount,
      damping: options.damping ?? 0.85,
      epsilon: options.epsilon ?? 1e-4,
      max_hops: options.maxHops ?? 2,
      max_nodes: options.maxNodes ?? 25,
      max_tokens: options.maxTokens ?? 2000,
      penalize_hubs: options.penalizeHubs ?? true,
      use_hash_embed: options.useHashEmbed ?? false,
      active_only: options.activeOnly ?? false,
      has_as_of_ms: hasAsOf,
      as_of_ms: asOfVal,
    };

    const v2Fields = {
      ...baseOpts,
      recency_half_life_ms: halfLifeVal < 0n ? 0n : halfLifeVal,
      has_reference_time_ms: hasRefTime,
      reference_time_ms: refTimeVal,
      recency_property: options.recencyProperty ?? null,
      importance_property: options.importanceProperty ?? null,
      importance_weight: options.importanceWeight ?? 0.0,
    };

    const v3Fields = {
      ...v2Fields,
      use_local_embed: options.useLocalEmbed ?? false,
      embed_model: options.embedModel ?? null,
      use_local_rerank: options.useLocalRerank ?? false,
      rerank_model: options.rerankModel ?? null,
      rerank_property: options.rerankProperty ?? null,
    };

    const hasWindowStart = options.windowStartMs !== undefined;
    const hasWindowEnd = options.windowEndMs !== undefined;

    const cOpts = fnV4
      ? {
          struct_size: koffi.sizeof('lattice_context_options_v4'),
          ...v3Fields,
          has_window_start: hasWindowStart,
          window_start_ms: hasWindowStart ? BigInt(options.windowStartMs!) : 0n,
          has_window_end: hasWindowEnd,
          window_end_ms: hasWindowEnd ? BigInt(options.windowEndMs!) : 0n,
          window_strict: options.windowStrict ?? false,
          filter_property: options.filterProperty ?? null,
          filter_value:
            options.filterProperty !== undefined
              ? this.jsToLatticeValue(options.filterValue ?? null)
              : this.jsToLatticeValue(null),
        }
      : fnV3
        ? {
            struct_size: koffi.sizeof('lattice_context_options_v3'),
            ...v3Fields,
          }
        : fnV2
          ? {
              struct_size: koffi.sizeof('lattice_context_options_v2'),
              ...v2Fields,
            }
          : baseOpts;

    const resultOut: unknown[] = [null];
    this.checkError(fn(handle, cOpts, resultOut));

    const resHandle = resultOut[0];
    try {
      const jsonOut: unknown[] = [null];
      const lenOut = Buffer.alloc(8);
      this.checkError(this.bindings.lattice_context_result_json(resHandle, jsonOut, lenOut));
      const jsonLen = Number(
        lenOut.byteLength >= 8 ? lenOut.readBigUInt64LE(0) : lenOut.readUInt32LE(0)
      );
      const rawBytes =
        jsonOut[0] && jsonLen > 0
          ? Buffer.from(koffi.decode(jsonOut[0], koffi.array('uint8_t', jsonLen)) as Uint8Array)
          : Buffer.from('{}', 'utf8');
      const parsed = JSON.parse(rawBytes.toString('utf8')) as {
        nodes?: Array<{ labels?: string[]; properties?: Record<string, unknown> }>;
        edges?: Array<{ type?: string; properties?: Record<string, unknown> }>;
        text?: string;
        estimated_tokens?: number;
        truncated?: boolean;
      };

      const nodeCount = this.bindings.lattice_context_result_node_count(resHandle);
      const nodes: ContextNode[] = [];
      const nidBuf = Buffer.alloc(8);
      const scoreBuf = Buffer.alloc(8);
      const hopBuf = Buffer.alloc(2);
      const seedFlagBuf = Buffer.alloc(1);

      for (let i = 0; i < nodeCount; i++) {
        this.checkError(
          this.bindings.lattice_context_result_get_node(
            resHandle,
            i,
            nidBuf,
            scoreBuf,
            hopBuf,
            seedFlagBuf
          )
        );
        const jn = parsed.nodes?.[i];
        nodes.push({
          id: nidBuf.readBigUInt64LE(0),
          score: scoreBuf.readDoubleLE(0),
          hop: hopBuf.readUInt16LE(0),
          isSeed: seedFlagBuf.readUInt8(0) !== 0,
          labels: jn?.labels ?? [],
          properties: jn?.properties ?? {},
        });
      }

      const edgeCount = this.bindings.lattice_context_result_edge_count(resHandle);
      const edges: ContextEdge[] = [];
      const eidBuf = Buffer.alloc(8);
      const srcBuf = Buffer.alloc(8);
      const tgtBuf = Buffer.alloc(8);
      const typePtrOut: unknown[] = [null];
      const typeLenBuf = Buffer.alloc(4);

      for (let i = 0; i < edgeCount; i++) {
        this.checkError(
          this.bindings.lattice_context_result_get_edge(
            resHandle,
            i,
            eidBuf,
            srcBuf,
            tgtBuf,
            typePtrOut,
            typeLenBuf
          )
        );
        const je = parsed.edges?.[i];
        edges.push({
          id: eidBuf.readBigUInt64LE(0),
          sourceId: srcBuf.readBigUInt64LE(0),
          targetId: tgtBuf.readBigUInt64LE(0),
          type: je?.type ?? '',
          properties: je?.properties ?? {},
        });
      }

      return {
        nodes,
        edges,
        text: parsed.text ?? '',
        estimatedTokens: parsed.estimated_tokens ?? 0,
        truncated: parsed.truncated ?? false,
      };
    } finally {
      if (resHandle) {
        this.bindings.lattice_context_result_free(resHandle);
      }
    }
  }

  /**
   * Execute the embedded native LatticeDB CLI with `argv` (including `argv[0]` program name).
   */
  runCli(argv: string[]): number {
    if (!this.bindings.lattice_cli_run) {
      throw new LatticeError(
        'lattice_cli_run is not available in the native library',
        LatticeErrorCode.Unsupported
      );
    }
    const fullArgv = argv.length > 0 ? argv : ['latticedb'];
    return this.bindings.lattice_cli_run(fullArgv.length, fullArgv);
  }

  resolveEntity(
    txn: TransactionHandle,
    isReadOnly: boolean,
    options: ResolveEntityOptions
  ): ResolveEntityResult {
    if (!this.bindings.lattice_resolve_entity) {
      throw new LatticeError(
        'the native library does not support resolveEntity',
        LatticeErrorCode.Unsupported
      );
    }

    const nameBuf = Buffer.from(options.name, 'utf8');
    const vecArr =
      options.queryVector !== undefined
        ? options.queryVector instanceof Float32Array
          ? options.queryVector
          : new Float32Array(options.queryVector)
        : null;

    const maxEdits = options.maxEditDistance ?? 2;
    const disableFuzzy = maxEdits <= 0;
    const createIfMissing = options.createIfMissing ?? !isReadOnly;
    const recordAlias = options.recordAlias ?? !isReadOnly;

    const cOpts = {
      struct_size: koffi.sizeof('lattice_resolve_entity_options'),
      label: options.label,
      name: nameBuf,
      name_len: nameBuf.length,
      name_property: options.nameProperty ?? 'name',
      aliases_property:
        options.aliasesProperty === null ? '' : (options.aliasesProperty ?? 'aliases'),
      vector_property: options.vectorProperty ?? null,
      query_vector: vecArr,
      query_vector_dims: vecArr ? vecArr.length : 0,
      max_edit_distance: disableFuzzy ? 0 : maxEdits,
      max_vector_distance: options.maxVectorDistance ?? 0.15,
      disable_fuzzy: disableFuzzy,
      use_hash_embed: options.useHashEmbed ?? false,
      create_if_missing: createIfMissing,
      record_alias: recordAlias,
    };

    const rawOut: Record<string, unknown> = {};
    this.checkError(this.bindings.lattice_resolve_entity(txn, cOpts, rawOut));

    const matchCode = Number(rawOut.match_kind ?? 0);
    const kindMap: Record<number, EntityMatchKind> = {
      0: 'none',
      1: 'exact',
      2: 'alias',
      3: 'fuzzy',
      4: 'semantic',
      5: 'created',
    };

    return {
      found: Boolean(rawOut.found),
      created: Boolean(rawOut.created),
      nodeId: BigInt((rawOut.node_id as bigint | number | undefined) ?? 0n),
      matchKind: kindMap[matchCode] ?? 'none',
      confidence: Number(rawOut.confidence ?? 0),
    };
  }

  indexDirectory(db: DatabaseHandle, dirPath: string, options: IndexOptions = {}): IndexStats {
    if (!this.bindings.lattice_index_directory) {
      throw new LatticeError(
        'the native library does not support indexDirectory',
        LatticeErrorCode.Unsupported
      );
    }

    const wantLocal = Boolean(
      options.useLocalEmbed || (options.embedModel && options.embedModel.length > 0)
    );
    const cOpts = {
      struct_size: koffi.sizeof('lattice_index_options'),
      max_file_bytes: options.maxFileBytes ?? 0,
      chunk_max_chars: options.chunkMaxChars ?? 0,
      embed_model: options.embedModel ?? null,
      hash_embed_dims: options.hashEmbedDims ?? 0,
      disable_prune_deleted: options.pruneDeleted === false,
      disable_gitignore: options.respectGitignore === false,
      use_hash_embed: Boolean(options.useHashEmbed),
      use_local_embed: wantLocal,
    };

    const rawOut: Record<string, unknown> = {};
    this.checkError(this.bindings.lattice_index_directory(db, dirPath, cOpts, rawOut));

    return {
      filesScanned: Number(rawOut.files_scanned ?? 0),
      filesAdded: Number(rawOut.files_added ?? 0),
      filesUpdated: Number(rawOut.files_updated ?? 0),
      filesUnchanged: Number(rawOut.files_unchanged ?? 0),
      filesDeleted: Number(rawOut.files_deleted ?? 0),
      filesSkipped: Number(rawOut.files_skipped ?? 0),
      sectionsCreated: Number(rawOut.sections_created ?? 0),
      symbolsCreated: Number(rawOut.symbols_created ?? 0),
      linksCreated: Number(rawOut.links_created ?? 0),
      embeddingsComputed: Number(rawOut.embeddings_computed ?? 0),
      durationNs: Number(rawOut.duration_ns ?? 0),
    };
  }

  private takeOwnedBytes(bytesOut: unknown[], lenOut: number[]): Uint8Array {
    const ptr = bytesOut[0];
    const len = lenOut[0] ?? 0;
    if (!ptr || len === 0) {
      return new Uint8Array(0);
    }
    try {
      return copyNativeBytes(ptr, len);
    } finally {
      this.bindings.lattice_free_bytes!(ptr, len);
    }
  }

  refreshHierarchy(db: DatabaseHandle, options: HierarchyOptions = {}): HierarchyStats {
    if (!this.bindings.lattice_refresh_hierarchy) {
      throw new LatticeError(
        'the native library does not support refreshHierarchy',
        LatticeErrorCode.Unsupported
      );
    }

    const levels = options.levels ?? 2;
    if (typeof levels !== 'number' || !Number.isInteger(levels) || levels < 1 || levels > 4) {
      throw new LatticeError(
        `levels must be an integer between 1 and 4, not ${String(levels)}`,
        LatticeErrorCode.InvalidArg
      );
    }

    const baseResolution = options.baseResolution ?? 1.0;
    if (typeof baseResolution !== 'number' || !Number.isFinite(baseResolution) || baseResolution <= 0) {
      throw new LatticeError(
        'baseResolution must be a finite positive number',
        LatticeErrorCode.InvalidArg
      );
    }

    const resolutionScale = options.resolutionScale ?? 0.35;
    if (
      typeof resolutionScale !== 'number' ||
      !Number.isFinite(resolutionScale) ||
      resolutionScale <= 0
    ) {
      throw new LatticeError(
        'resolutionScale must be a finite positive number',
        LatticeErrorCode.InvalidArg
      );
    }

    const summaryMaxEntities = options.summaryMaxEntities ?? 8;
    if (
      typeof summaryMaxEntities !== 'number' ||
      !Number.isInteger(summaryMaxEntities) ||
      summaryMaxEntities < 0
    ) {
      throw new LatticeError(
        'summaryMaxEntities must be a non-negative integer',
        LatticeErrorCode.InvalidArg
      );
    }

    const cOpts = {
      struct_size: koffi.sizeof('lattice_hierarchy_options'),
      levels,
      base_resolution: baseResolution,
      resolution_scale: resolutionScale,
      label: options.label ?? null,
      relationship_type: options.relationshipType ?? null,
      summary_max_entities: summaryMaxEntities,
      disable_incremental: options.incremental === false,
    };

    const rawOut: Record<string, unknown> = {};
    this.checkError(this.bindings.lattice_refresh_hierarchy(db, cOpts, rawOut));

    return {
      levelsBuilt: Number(rawOut.levels_built ?? 0),
      communitiesCreated: Number(rawOut.communities_created ?? 0),
      communitiesUpdated: Number(rawOut.communities_updated ?? 0),
      communitiesUnchanged: Number(rawOut.communities_unchanged ?? 0),
      communitiesRemoved: Number(rawOut.communities_removed ?? 0),
      modularity: Number(rawOut.modularity ?? 0),
    };
  }

  setCommunitySummary(db: DatabaseHandle, communityNodeId: bigint, summary: string): void {
    if (!this.bindings.lattice_set_community_summary) {
      throw new LatticeError(
        'the native library does not support setCommunitySummary',
        LatticeErrorCode.Unsupported
      );
    }
    if (typeof summary !== 'string') {
      throw new TypeError('summary must be a string');
    }
    const summaryBuf = Buffer.from(summary, 'utf8');
    this.checkError(
      this.bindings.lattice_set_community_summary(
        db,
        communityNodeId,
        summaryBuf.length > 0 ? summaryBuf : null,
        summaryBuf.length
      )
    );
  }

  setCommunitySummaryInTxn(txn: TransactionHandle, communityNodeId: bigint, summary: string): void {
    if (!this.bindings.lattice_set_community_summary_txn) {
      throw new LatticeError(
        'the native library does not support setCommunitySummary',
        LatticeErrorCode.Unsupported
      );
    }
    if (typeof summary !== 'string') {
      throw new TypeError('summary must be a string');
    }
    const summaryBuf = Buffer.from(summary, 'utf8');
    this.checkError(
      this.bindings.lattice_set_community_summary_txn(
        txn,
        communityNodeId,
        summaryBuf.length > 0 ? summaryBuf : null,
        summaryBuf.length
      )
    );
  }

  snapshotManifest(db: DatabaseHandle): Uint8Array {
    if (!this.bindings.lattice_database_snapshot_manifest || !this.bindings.lattice_free_bytes) {
      throw new LatticeError(
        'the native library does not support snapshotManifest',
        LatticeErrorCode.Unsupported
      );
    }
    const bytesOut: unknown[] = [null];
    const lenOut: number[] = [0];
    this.checkError(this.bindings.lattice_database_snapshot_manifest(db, bytesOut, lenOut));
    return this.takeOwnedBytes(bytesOut, lenOut);
  }

  snapshotDiff(db: DatabaseHandle, baseManifest?: Uint8Array | null): Uint8Array {
    if (!this.bindings.lattice_database_snapshot_diff || !this.bindings.lattice_free_bytes) {
      throw new LatticeError(
        'the native library does not support snapshotDiff',
        LatticeErrorCode.Unsupported
      );
    }
    if (baseManifest !== undefined && baseManifest !== null && !(baseManifest instanceof Uint8Array)) {
      throw new TypeError('baseManifest must be a Uint8Array');
    }
    const basePtr = baseManifest && baseManifest.byteLength > 0 ? baseManifest : null;
    const baseLen = baseManifest ? baseManifest.byteLength : 0;
    const bytesOut: unknown[] = [null];
    const lenOut: number[] = [0];
    this.checkError(
      this.bindings.lattice_database_snapshot_diff(db, basePtr, baseLen, bytesOut, lenOut)
    );
    return this.takeOwnedBytes(bytesOut, lenOut);
  }

  snapshotManifestBytes(dbBytes: Uint8Array): Uint8Array {
    if (!this.bindings.lattice_snapshot_manifest_bytes || !this.bindings.lattice_free_bytes) {
      throw new LatticeError(
        'the native library does not support snapshotManifestBytes',
        LatticeErrorCode.Unsupported
      );
    }
    if (!(dbBytes instanceof Uint8Array)) {
      throw new TypeError('dbBytes must be a Uint8Array');
    }
    const bytesOut: unknown[] = [null];
    const lenOut: number[] = [0];
    this.checkError(
      this.bindings.lattice_snapshot_manifest_bytes(
        dbBytes.byteLength > 0 ? dbBytes : null,
        dbBytes.byteLength,
        bytesOut,
        lenOut
      )
    );
    return this.takeOwnedBytes(bytesOut, lenOut);
  }

  snapshotDiffBytes(targetBytes: Uint8Array, baseManifest?: Uint8Array | null): Uint8Array {
    if (!this.bindings.lattice_snapshot_diff_bytes || !this.bindings.lattice_free_bytes) {
      throw new LatticeError(
        'the native library does not support snapshotDiffBytes',
        LatticeErrorCode.Unsupported
      );
    }
    if (!(targetBytes instanceof Uint8Array)) {
      throw new TypeError('targetBytes must be a Uint8Array');
    }
    if (baseManifest !== undefined && baseManifest !== null && !(baseManifest instanceof Uint8Array)) {
      throw new TypeError('baseManifest must be a Uint8Array');
    }
    const basePtr = baseManifest && baseManifest.byteLength > 0 ? baseManifest : null;
    const baseLen = baseManifest ? baseManifest.byteLength : 0;
    const bytesOut: unknown[] = [null];
    const lenOut: number[] = [0];
    this.checkError(
      this.bindings.lattice_snapshot_diff_bytes(
        basePtr,
        baseLen,
        targetBytes.byteLength > 0 ? targetBytes : null,
        targetBytes.byteLength,
        bytesOut,
        lenOut
      )
    );
    return this.takeOwnedBytes(bytesOut, lenOut);
  }

  snapshotApplyBytes(deltaBytes: Uint8Array, baseBytes?: Uint8Array | null): Uint8Array {
    if (!this.bindings.lattice_snapshot_apply_bytes || !this.bindings.lattice_free_bytes) {
      throw new LatticeError(
        'the native library does not support snapshotApplyBytes',
        LatticeErrorCode.Unsupported
      );
    }
    if (!(deltaBytes instanceof Uint8Array)) {
      throw new TypeError('deltaBytes must be a Uint8Array');
    }
    if (baseBytes !== undefined && baseBytes !== null && !(baseBytes instanceof Uint8Array)) {
      throw new TypeError('baseBytes must be a Uint8Array');
    }
    const basePtr = baseBytes && baseBytes.byteLength > 0 ? baseBytes : null;
    const baseLen = baseBytes ? baseBytes.byteLength : 0;
    const bytesOut: unknown[] = [null];
    const lenOut: number[] = [0];
    this.checkError(
      this.bindings.lattice_snapshot_apply_bytes(
        basePtr,
        baseLen,
        deltaBytes.byteLength > 0 ? deltaBytes : null,
        deltaBytes.byteLength,
        bytesOut,
        lenOut
      )
    );
    return this.takeOwnedBytes(bytesOut, lenOut);
  }

  snapshotInspectDelta(deltaBytes: Uint8Array): SnapshotDeltaInfo {
    if (!this.bindings.lattice_snapshot_inspect_delta) {
      throw new LatticeError(
        'the native library does not support snapshotInspectDelta',
        LatticeErrorCode.Unsupported
      );
    }
    if (!(deltaBytes instanceof Uint8Array)) {
      throw new TypeError('deltaBytes must be a Uint8Array');
    }
    const rawOut: Record<string, unknown> = {};
    this.checkError(
      this.bindings.lattice_snapshot_inspect_delta(
        deltaBytes.byteLength > 0 ? deltaBytes : null,
        deltaBytes.byteLength,
        rawOut
      )
    );
    const dbIdRaw = rawOut.db_id as Iterable<number> | undefined;
    const dbId = dbIdRaw ? Buffer.from(Array.from(dbIdRaw)).toString('hex') : '0'.repeat(32);

    return {
      isEncrypted: Boolean(rawOut.is_encrypted),
      isBootstrap: Boolean(rawOut.is_bootstrap),
      headerSize: Number(rawOut.header_size ?? 0),
      blockSize: Number(rawOut.block_size ?? 0),
      baseBlocks: Number(rawOut.base_blocks ?? 0),
      targetBlocks: Number(rawOut.target_blocks ?? 0),
      changedBlocks: Number(rawOut.changed_blocks ?? 0),
      unchangedBlocks: Number(rawOut.unchanged_blocks ?? 0),
      dbId,
      deltaBytes: Number(rawOut.delta_bytes ?? 0),
      targetFileBytes: Number(rawOut.target_file_bytes ?? 0),
      expectedTargetCrc32c: Number(rawOut.expected_target_crc32c ?? 0),
      deltaCrc32c: Number(rawOut.delta_crc32c ?? 0),
      savingsRatio: Number(rawOut.savings_ratio ?? 0),
    };
  }

  blobPut(txnHandle: TransactionHandle, data: Uint8Array, isText: boolean): Span {
    if (!this.bindings.lattice_blob_put) {
      throw new LatticeError(
        'the native library does not support lattice_blob_put',
        LatticeErrorCode.Unsupported
      );
    }
    const rawOut: Record<string, unknown> = {};
    this.checkError(
      this.bindings.lattice_blob_put(
        txnHandle,
        data.byteLength > 0 ? data : null,
        data.byteLength,
        isText,
        rawOut
      )
    );
    const rawBid = rawOut.blob_id as number | bigint;
    const bid = typeof rawBid === 'bigint' ? rawBid : BigInt(rawBid ?? 0);
    return new Span(bid, Number(rawOut.offset ?? 0), Number(rawOut.length ?? 0));
  }

  spanRead(
    dbHandle: DatabaseHandle,
    txnHandle: TransactionHandle | null,
    span: Span,
    sliceOffset = 0,
    maxLength?: number
  ): Uint8Array {
    if (!this.bindings.lattice_span_read) {
      throw new LatticeError(
        'the native library does not support lattice_span_read',
        LatticeErrorCode.Unsupported
      );
    }
    if (sliceOffset < 0) {
      throw new RangeError('offset must be >= 0');
    }
    const remaining = Math.max(0, span.length - sliceOffset);
    const reqLen =
      maxLength === undefined ? remaining : Math.min(remaining, Math.max(0, maxLength));
    const buf = Buffer.allocUnsafe(Math.max(1, reqLen));
    const bytesReadOut: number[] = [0];
    const isTextOut: boolean[] = [false];
    this.checkError(
      this.bindings.lattice_span_read(
        dbHandle,
        txnHandle,
        {
          blob_id: span.blobId,
          offset: span.offset,
          length: span.length,
        },
        sliceOffset >>> 0,
        reqLen >>> 0,
        buf,
        bytesReadOut,
        isTextOut
      )
    );
    const n = Number(bytesReadOut[0] ?? 0);
    return n === 0 ? new Uint8Array(0) : new Uint8Array(buf.buffer, buf.byteOffset, n);
  }

  blobsGc(dbHandle: DatabaseHandle): BlobsGcStats {
    if (!this.bindings.lattice_blobs_gc) {
      throw new LatticeError(
        'the native library does not support lattice_blobs_gc',
        LatticeErrorCode.Unsupported
      );
    }
    const compactedOut: Array<number | bigint> = [0];
    const reclaimedOut: Array<number | bigint> = [0];
    this.checkError(
      this.bindings.lattice_blobs_gc(dbHandle, compactedOut, reclaimedOut)
    );
    return {
      chunksCompacted: Number(compactedOut[0] ?? 0),
      bytesReclaimed: Number(reclaimedOut[0] ?? 0),
    };
  }
}

// Singleton instance
let _ffi: LatticeFFI | null = null;

/**
 * Get the FFI instance (lazily initialized).
 */
export function getFFI(): LatticeFFI {
  if (!_ffi) {
    _ffi = new LatticeFFI();
  }
  return _ffi;
}
