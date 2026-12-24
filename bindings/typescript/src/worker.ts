/**
 * Reactive changefeed worker with durable consumer offsets and loop prevention.
 */

import { Database } from './database';
import { LatticeChangesTrimmedError } from './ffi';
import { Transaction } from './transaction';
import { StreamRecord } from './types';

export const CHANGES_STREAM = '__lattice_changes';

export type OnTrimmedPolicy = 'error' | 'reset';

export type ChangefeedHandler = (
  events: StreamRecord[],
  txn: Transaction
) => Promise<void> | void;

export interface ChangefeedWorkerOptions {
  /** Durable consumer identifier persisted on `__lattice_changes`. */
  consumer: string;
  /** Maximum raw changefeed events read per batch (default: 100). */
  batchSize?: number;
  /** Wait timeout in milliseconds per background poll (default: 250). */
  pollTimeoutMs?: number;
  /** Fallback sequence cursor when no durable offset exists yet (default: 0n). */
  startAfterSequence?: bigint;
  /** Allowlist of event kinds (e.g. `'node.insert'`, `'node.property_set'`). */
  kinds?: Iterable<string>;
  /** Allowlist of node labels (matches node events on nodes carrying any listed label). */
  labels?: Iterable<string>;
  /** Allowlist of relationship types (matches edge events of any listed type). */
  edgeTypes?: Iterable<string>;
  /** Allowlist of property keys (matches property events whose `key` is listed). */
  properties?: Iterable<string>;
  /** Blocklist of property keys to skip (prevents enrichment feedback loops). */
  ignoreProperties?: Iterable<string>;
  /** Behavior when retention trims past the consumer's offset (default: `'error'`). */
  onTrimmed?: OnTrimmedPolicy;
  /** Optional callback invoked when the background poll loop encounters an error. */
  onError?: (err: Error) => void;
}

export class ChangefeedWorker {
  private readonly db: Database;
  private readonly consumerName: string;
  private readonly handler: ChangefeedHandler;
  private readonly batchSize: number;
  private readonly pollTimeoutMs: number;
  private readonly startAfterSequence: bigint;
  private readonly kinds: Set<string> | null;
  private readonly labels: Set<string> | null;
  private readonly edgeTypes: Set<string> | null;
  private readonly properties: Set<string> | null;
  private readonly ignoreProperties: Set<string> | null;
  private readonly onTrimmed: OnTrimmedPolicy;
  private readonly onError?: (err: Error) => void;

  private running = false;
  private stopRequested = false;
  private loopPromise: Promise<void> | null = null;
  private lastErr: Error | null = null;

  constructor(
    db: Database,
    options: ChangefeedWorkerOptions,
    handler: ChangefeedHandler
  ) {
    if (!options.consumer) {
      throw new Error('consumer must be a non-empty string');
    }
    const batchSize = options.batchSize ?? 100;
    const pollTimeoutMs = options.pollTimeoutMs ?? 250;
    const startAfterSequence = options.startAfterSequence ?? BigInt(0);
    const onTrimmed = options.onTrimmed ?? 'error';

    if (batchSize <= 0) {
      throw new Error('batchSize must be positive');
    }
    if (pollTimeoutMs < 0) {
      throw new Error('pollTimeoutMs must be non-negative');
    }
    if (startAfterSequence < BigInt(0)) {
      throw new Error('startAfterSequence must be non-negative');
    }
    if (onTrimmed !== 'error' && onTrimmed !== 'reset') {
      throw new Error(`onTrimmed must be 'error' or 'reset'`);
    }

    this.db = db;
    this.consumerName = options.consumer;
    this.handler = handler;
    this.batchSize = batchSize;
    this.pollTimeoutMs = pollTimeoutMs;
    this.startAfterSequence = startAfterSequence;
    this.kinds = options.kinds ? new Set(options.kinds) : null;
    this.labels = options.labels ? new Set(options.labels) : null;
    this.edgeTypes = options.edgeTypes ? new Set(options.edgeTypes) : null;
    this.properties = options.properties ? new Set(options.properties) : null;
    this.ignoreProperties = options.ignoreProperties ? new Set(options.ignoreProperties) : null;
    this.onTrimmed = onTrimmed;
    this.onError = options.onError;
  }

  get consumer(): string {
    return this.consumerName;
  }

  get isRunning(): boolean {
    return this.running;
  }

  get lastError(): Error | null {
    return this.lastErr;
  }

  async currentOffset(): Promise<bigint> {
    const saved = await this.db.getStreamOffset(CHANGES_STREAM, this.consumerName);
    return saved ?? this.startAfterSequence;
  }

  /**
   * Poll and atomically process at most one batch of changefeed events.
   * Returns the number of matching events delivered to `handler`.
   */
  async step(timeoutMs = 0): Promise<number> {
    const [, matchedCount] = await this.stepBatch(timeoutMs);
    return matchedCount;
  }

  /**
   * Process all currently available changefeed batches without waiting.
   * Returns total number of matching events delivered to `handler`.
   */
  async drain(maxBatches?: number): Promise<number> {
    if (maxBatches !== undefined && maxBatches <= 0) {
      throw new Error('maxBatches must be positive when set');
    }
    let totalMatched = 0;
    let batches = 0;
    for (;;) {
      if (maxBatches !== undefined && batches >= maxBatches) {
        break;
      }
      const [rawCount, matchedCount] = await this.stepBatch(0);
      totalMatched += matchedCount;
      batches++;
      if (rawCount === 0) {
        break;
      }
    }
    return totalMatched;
  }

  /**
   * Start continuously polling the changefeed in the background without blocking
   * the Node.js event loop.
   */
  start(): void {
    if (this.running) {
      return;
    }
    this.running = true;
    this.stopRequested = false;
    this.lastErr = null;
    this.loopPromise = this.runLoop();
  }

  /**
   * Stop the background polling loop and await completion of any in-flight batch.
   */
  async stop(): Promise<void> {
    this.stopRequested = true;
    const pending = this.loopPromise;
    if (pending) {
      await pending;
    }
  }

  private async runLoop(): Promise<void> {
    try {
      while (!this.stopRequested) {
        try {
          await this.stepBatch(this.pollTimeoutMs);
        } catch (rawErr) {
          const err = rawErr instanceof Error ? rawErr : new Error(String(rawErr));
          this.lastErr = err;
          if (this.onError) {
            this.onError(err);
          } else {
            this.stopRequested = true;
            break;
          }
        }
      }
    } finally {
      this.running = false;
      this.loopPromise = null;
    }
  }

  private async stepBatch(timeoutMs: number): Promise<[number, number]> {
    const afterSequence = await this.currentOffset();
    let batch: StreamRecord[];
    let resetApplied = false;

    try {
      batch = await this.db.changes({
        afterSequence,
        limit: this.batchSize,
        timeoutMs,
      });
    } catch (err) {
      if (!(err instanceof LatticeChangesTrimmedError) || this.onTrimmed !== 'reset') {
        throw err;
      }
      resetApplied = true;
      batch = await this.db.changes({
        afterSequence: BigInt(0),
        limit: this.batchSize,
        timeoutMs,
      });
    }

    if (batch.length === 0) {
      if (resetApplied) {
        await this.db.write(async (txn) => {
          txn.setStreamOffset(CHANGES_STREAM, this.consumerName, BigInt(0));
        });
      }
      return [0, 0];
    }

    const lastSequence = batch[batch.length - 1]!.sequence;
    let matchedCount = 0;

    await this.db.write(async (txn) => {
      const matched = await this.filterBatch(batch, txn);
      matchedCount = matched.length;
      if (matched.length > 0) {
        await this.handler(matched, txn);
      }
      txn.setStreamOffset(CHANGES_STREAM, this.consumerName, lastSequence);
    });

    return [batch.length, matchedCount];
  }

  private async filterBatch(
    batch: StreamRecord[],
    txn: Transaction
  ): Promise<StreamRecord[]> {
    const nodeLabelsCache = new Map<bigint, Set<string>>();
    const edgeTypeCache = new Map<bigint, string>();

    if (this.labels !== null) {
      for (const rec of batch) {
        const payload = asPayloadMap(rec.payload);
        if (payload && rec.kind === 'node.label_add') {
          const nid = asBigIntId(payload.node_id);
          const lbl = payload.label;
          if (nid !== null && typeof lbl === 'string') {
            let set = nodeLabelsCache.get(nid);
            if (!set) {
              set = new Set<string>();
              nodeLabelsCache.set(nid, set);
            }
            set.add(lbl);
          }
        }
      }
    }

    if (this.edgeTypes !== null) {
      for (const rec of batch) {
        const payload = asPayloadMap(rec.payload);
        if (payload) {
          const eid = asBigIntId(payload.edge_id);
          const etype = payload.type;
          if (eid !== null && typeof etype === 'string') {
            edgeTypeCache.set(eid, etype);
          }
        }
      }
    }

    const matched: StreamRecord[] = [];
    for (const rec of batch) {
      if (await this.matchesRecord(rec, txn, nodeLabelsCache, edgeTypeCache)) {
        matched.push(rec);
      }
    }
    return matched;
  }

  private async matchesRecord(
    rec: StreamRecord,
    txn: Transaction,
    nodeLabelsCache: Map<bigint, Set<string>>,
    edgeTypeCache: Map<bigint, string>
  ): Promise<boolean> {
    if (this.kinds !== null && !this.kinds.has(rec.kind)) {
      return false;
    }

    const payload = asPayloadMap(rec.payload);
    const propKey = payload?.key;

    if (
      this.ignoreProperties !== null &&
      typeof propKey === 'string' &&
      this.ignoreProperties.has(propKey)
    ) {
      return false;
    }

    if (this.properties !== null) {
      if (typeof propKey !== 'string' || !this.properties.has(propKey)) {
        return false;
      }
    }

    const hasLabels = this.labels !== null;
    const hasEdgeTypes = this.edgeTypes !== null;
    if (!hasLabels && !hasEdgeTypes) {
      return true;
    }

    let entity = typeof payload?.entity === 'string' ? payload.entity : undefined;
    if (!entity) {
      if (rec.kind.startsWith('edge.')) {
        entity = 'edge';
      } else if (rec.kind.startsWith('node.')) {
        entity = 'node';
      }
    }

    if (entity === 'node') {
      if (this.labels === null) {
        return false;
      }
      const evLabel = payload?.label;
      if (typeof evLabel === 'string' && this.labels.has(evLabel)) {
        return true;
      }
      const nodeId = asBigIntId(payload?.node_id);
      if (nodeId !== null) {
        const labels = await ChangefeedWorker.resolveNodeLabels(nodeId, txn, nodeLabelsCache);
        for (const lbl of labels) {
          if (this.labels.has(lbl)) {
            return true;
          }
        }
      }
      return false;
    }

    if (entity === 'edge') {
      if (this.edgeTypes === null) {
        return false;
      }
      const evType = payload?.type;
      if (typeof evType === 'string') {
        return this.edgeTypes.has(evType);
      }
      const edgeId = asBigIntId(payload?.edge_id);
      if (edgeId !== null) {
        const cached = edgeTypeCache.get(edgeId);
        if (cached !== undefined) {
          return this.edgeTypes.has(cached);
        }
      }
      return false;
    }

    return false;
  }

  private static async resolveNodeLabels(
    nodeId: bigint,
    txn: Transaction,
    cache: Map<bigint, Set<string>>
  ): Promise<Set<string>> {
    const existing = cache.get(nodeId) ?? new Set<string>();
    const node = await txn.getNode(nodeId);
    if (node) {
      const merged = new Set<string>(existing);
      for (const lbl of node.labels) {
        merged.add(lbl);
      }
      cache.set(nodeId, merged);
      return merged;
    }
    cache.set(nodeId, existing);
    return existing;
  }
}

function asPayloadMap(payload: unknown): Record<string, unknown> | null {
  if (payload !== null && typeof payload === 'object' && !Array.isArray(payload)) {
    return payload as Record<string, unknown>;
  }
  return null;
}

function asBigIntId(value: unknown): bigint | null {
  if (typeof value === 'bigint') {
    return value;
  }
  if (typeof value === 'number' && Number.isInteger(value)) {
    return BigInt(value);
  }
  return null;
}
