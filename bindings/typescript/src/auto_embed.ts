/**
 * Declarative property-to-vector auto-embedding pipeline built on ChangefeedWorker.
 */

import { Database } from './database';
import { EmbeddingClient, LocalEmbedder, hashEmbed } from './embedding';
import { LatticeError, LatticeErrorCode } from './ffi';
import { Transaction } from './transaction';
import { Span, StreamRecord, VectorIndexOptions } from './types';
import { ChangefeedWorker, OnTrimmedPolicy } from './worker';

export type EmbedFunction = (
  text: string
) => Promise<Float32Array | number[]> | Float32Array | number[];

export interface AutoEmbedderOptions {
  /** Node label to monitor and embed. */
  label: string;
  /** Source text property name or list of property names joined by `separator`. */
  sourceProperty: string | string[];
  /** Target vector property name (default: `'embedding'`). */
  vectorProperty?: string;
  /** Embedding dimensionality (default: 128). */
  dimensions?: number;
  /** Custom embedder callback, `LocalEmbedder`, or `EmbeddingClient`; defaults to `hashEmbed`. */
  embedder?: EmbedFunction | EmbeddingClient | LocalEmbedder;
  /** Scoped vector index options when `ensureIndex` creates the index. */
  indexOptions?: VectorIndexOptions;
  /** Auto-create the scoped `(label, vectorProperty)` vector index if missing (default: true). */
  ensureIndex?: boolean;
  /** Separator used when joining multiple source properties (default: `'\n\n'`). */
  separator?: string;
  /** Durable changefeed consumer name (default: `'__auto_embed:<label>:<vectorProperty>'`). */
  consumer?: string;
  /** Changefeed batch size (default: 100). */
  batchSize?: number;
  /** Background poll timeout in milliseconds (default: 250). */
  pollTimeoutMs?: number;
  /** Policy when changefeed retention trims past consumer offset (default: `'error'`). */
  onTrimmed?: OnTrimmedPolicy;
  /** Optional error callback for background loop errors. */
  onError?: (err: Error) => void;
}

export class AutoEmbedder {
  private readonly db: Database;
  private readonly label: string;
  private readonly sourceProperties: string[];
  private readonly sourceSet: Set<string>;
  private readonly vectorProperty: string;
  private readonly dimensions: number;
  private readonly embedFn: EmbedFunction;
  private readonly batchEmbedder: LocalEmbedder | null;
  private readonly indexOptions: VectorIndexOptions | undefined;
  private readonly ensureIndexFlag: boolean;
  private readonly separator: string;
  private readonly worker: ChangefeedWorker;
  private indexEnsured = false;
  private count = 0;

  constructor(db: Database, options: AutoEmbedderOptions) {
    if (!options.label) {
      throw new Error('label must be a non-empty string');
    }
    const sources = Array.isArray(options.sourceProperty)
      ? options.sourceProperty.filter((p) => p.length > 0)
      : options.sourceProperty
        ? [options.sourceProperty]
        : [];
    if (sources.length === 0) {
      throw new Error('sourceProperty must specify at least one non-empty property name');
    }

    const vectorProperty = options.vectorProperty ?? 'embedding';
    if (!vectorProperty) {
      throw new Error('vectorProperty must be a non-empty string');
    }
    const inferredDims =
      options.dimensions ??
      (options.embedder instanceof LocalEmbedder ? options.embedder.dimensions : undefined) ??
      128;
    if (inferredDims <= 0) {
      throw new Error('dimensions must be positive');
    }

    this.db = db;
    this.label = options.label;
    this.sourceProperties = sources;
    this.sourceSet = new Set(sources);
    this.vectorProperty = vectorProperty;
    this.dimensions = inferredDims;
    this.indexOptions = options.indexOptions;
    this.ensureIndexFlag = options.ensureIndex ?? true;
    this.separator = options.separator ?? '\n\n';
    this.batchEmbedder = options.embedder instanceof LocalEmbedder ? options.embedder : null;

    if (!options.embedder) {
      this.embedFn = (text: string) => hashEmbed(text, inferredDims);
    } else if (options.embedder instanceof EmbeddingClient) {
      const client = options.embedder;
      this.embedFn = (text: string) => client.embed(text);
    } else if (options.embedder instanceof LocalEmbedder) {
      const local = options.embedder;
      this.embedFn = (text: string) => local.embed(text);
    } else {
      this.embedFn = options.embedder;
    }

    const consumer = options.consumer ?? `__auto_embed:${this.label}:${this.vectorProperty}`;
    this.worker = new ChangefeedWorker(
      db,
      {
        consumer,
        batchSize: options.batchSize,
        pollTimeoutMs: options.pollTimeoutMs,
        kinds: ['node.property_set', 'node.property_remove', 'node.label_add', 'node.label_remove'],
        labels: [this.label],
        ignoreProperties: [this.vectorProperty],
        onTrimmed: options.onTrimmed,
        onError: options.onError,
      },
      async (events, txn) => {
        await this.handleEvents(events, txn);
      }
    );
  }

  get consumer(): string {
    return this.worker.consumer;
  }

  get isRunning(): boolean {
    return this.worker.isRunning;
  }

  get lastError(): Error | null {
    return this.worker.lastError;
  }

  get embeddedCount(): number {
    return this.count;
  }

  async ensureIndex(): Promise<void> {
    if (this.indexEnsured || !this.ensureIndexFlag) {
      this.indexEnsured = true;
      return;
    }
    const exists = await this.db.hasNodeVectorIndex(this.label, this.vectorProperty);
    if (!exists) {
      await this.db.createNodeVectorIndex(
        this.label,
        this.vectorProperty,
        this.dimensions,
        this.indexOptions
      );
    }
    this.indexEnsured = true;
  }

  /**
   * Embed existing nodes carrying `label` that have source text.
   * Skips nodes that already store `vectorProperty` unless `force` is true.
   */
  async backfill(force = false): Promise<number> {
    await this.ensureIndex();
    let updated = 0;
    await this.db.write(async (txn) => {
      const nodeIds = await txn.getNodesByLabel(this.label);
      const pendingIds: bigint[] = [];
      const pendingTexts: string[] = [];
      for (const nodeId of nodeIds) {
        if (!force) {
          const existing = await txn.getVector(nodeId, this.vectorProperty);
          if (existing !== null) {
            continue;
          }
        }
        const text = await this.extractText(txn, nodeId);
        if (text.length > 0) {
          pendingIds.push(nodeId);
          pendingTexts.push(text);
        }
      }
      if (pendingTexts.length > 0) {
        const vectors = await this.computeVectors(pendingTexts);
        for (let i = 0; i < pendingIds.length; i++) {
          const nodeId = pendingIds[i];
          const vec = vectors[i];
          if (nodeId !== undefined && vec !== undefined) {
            await txn.setVector(nodeId, this.vectorProperty, vec);
            updated++;
          }
        }
      }
    });
    return updated;
  }

  async step(timeoutMs = 0): Promise<number> {
    await this.ensureIndex();
    return this.worker.step(timeoutMs);
  }

  async drain(maxBatches?: number): Promise<number> {
    await this.ensureIndex();
    return this.worker.drain(maxBatches);
  }

  async start(): Promise<void> {
    await this.ensureIndex();
    this.worker.start();
  }

  async stop(): Promise<void> {
    await this.worker.stop();
  }

  private async computeVector(text: string): Promise<Float32Array> {
    const raw = await this.embedFn(text);
    this.count++;
    return raw instanceof Float32Array ? raw : new Float32Array(raw);
  }

  private async computeVectors(texts: string[]): Promise<Float32Array[]> {
    if (this.batchEmbedder !== null) {
      const vecs = await this.batchEmbedder.embedBatch(texts);
      this.count += vecs.length;
      return vecs;
    }
    const out: Float32Array[] = [];
    for (const text of texts) {
      out.push(await this.computeVector(text));
    }
    return out;
  }

  private async extractText(txn: Transaction, nodeId: bigint): Promise<string> {
    const parts: string[] = [];
    for (const prop of this.sourceProperties) {
      let val = await txn.getProperty(nodeId, prop);
      if (val instanceof Span) {
        val = await txn.readSpanText(val);
      }
      if (typeof val === 'string') {
        const trimmed = val.trim();
        if (trimmed.length > 0) {
          parts.push(trimmed);
        }
      }
    }
    return parts.join(this.separator);
  }

  private async handleEvents(events: StreamRecord[], txn: Transaction): Promise<void> {
    const candidateIds: bigint[] = [];
    const seen = new Set<bigint>();

    for (const ev of events) {
      const payload =
        typeof ev.payload === 'object' && ev.payload !== null
          ? (ev.payload as Record<string, unknown>)
          : {};
      if (ev.kind === 'node.property_set' || ev.kind === 'node.property_remove') {
        const key = payload.key;
        if (typeof key !== 'string' || !this.sourceSet.has(key)) {
          continue;
        }
      }
      const rawId = payload.node_id;
      const nodeId =
        typeof rawId === 'bigint' ? rawId : typeof rawId === 'number' ? BigInt(rawId) : null;
      if (nodeId !== null && !seen.has(nodeId)) {
        seen.add(nodeId);
        candidateIds.push(nodeId);
      }
    }

    const pendingIds: bigint[] = [];
    const pendingTexts: string[] = [];
    for (const nodeId of candidateIds) {
      const node = await txn.getNode(nodeId);
      if (!node) {
        continue;
      }
      if (!node.labels.includes(this.label)) {
        try {
          await txn.removeVector(nodeId, this.vectorProperty);
        } catch (err) {
          if (
            !(err instanceof LatticeError) ||
            (err.code !== LatticeErrorCode.NotFound && err.code !== LatticeErrorCode.Unsupported)
          ) {
            throw err;
          }
        }
        continue;
      }

      const text = await this.extractText(txn, nodeId);
      if (text.length > 0) {
        pendingIds.push(nodeId);
        pendingTexts.push(text);
      } else {
        try {
          await txn.removeVector(nodeId, this.vectorProperty);
        } catch (err) {
          if (
            !(err instanceof LatticeError) ||
            (err.code !== LatticeErrorCode.NotFound && err.code !== LatticeErrorCode.Unsupported)
          ) {
            throw err;
          }
        }
      }
    }

    if (pendingTexts.length > 0) {
      const vectors = await this.computeVectors(pendingTexts);
      for (let i = 0; i < pendingIds.length; i++) {
        const nodeId = pendingIds[i];
        const vec = vectors[i];
        if (nodeId !== undefined && vec !== undefined) {
          await txn.setVector(nodeId, this.vectorProperty, vec);
        }
      }
    }
  }
}
