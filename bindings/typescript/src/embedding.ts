/**
 * High-level embedding utilities for LatticeDB.
 *
 * Provides hash-based embeddings (built-in, no external service) and
 * an HTTP embedding client for services like Ollama and OpenAI.
 */

import { getFFI, EmbeddingClientHandle } from './ffi';
import { EmbeddingConfig } from './types';

export { EmbeddingApiFormat, EmbeddingConfig } from './types';

/**
 * Generate a hash embedding for text (built-in, no external service).
 *
 * Deterministic and fast. Useful for testing or simple keyword-based similarity.
 *
 * @param text - The text to embed.
 * @param dimensions - Number of embedding dimensions (default 128).
 * @returns A Float32Array of the specified dimensions.
 */
export function hashEmbed(text: string, dimensions: number = 128): Float32Array {
  return getFFI().hashEmbed(text, dimensions);
}

/**
 * HTTP embedding client for services like Ollama and OpenAI.
 *
 * @example
 * ```typescript
 * const client = new EmbeddingClient({ endpoint: "http://localhost:11434/api/embeddings" });
 * const vec = client.embed("hello world");
 * client.close();
 * ```
 */
export class EmbeddingClient {
  private handle: EmbeddingClientHandle | null;

  /**
   * Create an embedding client connected to an HTTP service.
   *
   * @param config - Embedding service configuration.
   */
  constructor(config: EmbeddingConfig) {
    const ffi = getFFI();
    this.handle = ffi.embeddingClientCreate({
      endpoint: config.endpoint,
      model: config.model,
      apiFormat: config.apiFormat,
      apiKey: config.apiKey,
      timeoutMs: config.timeoutMs,
    });
  }

  /**
   * Generate an embedding for text via the HTTP service.
   *
   * @param text - The text to embed.
   * @returns A Float32Array embedding vector.
   */
  embed(text: string): Float32Array {
    if (this.handle === null) {
      throw new Error('EmbeddingClient has been closed');
    }
    return getFFI().embeddingClientEmbed(this.handle, text);
  }

  /**
   * Free the underlying native client. Safe to call multiple times.
   */
  close(): void {
    if (this.handle !== null) {
      getFFI().embeddingClientFree(this.handle);
      this.handle = null;
    }
  }
}


export type LocalSingleEmbedFn = (
  text: string
) => Promise<Float32Array | number[]> | Float32Array | number[];

export type LocalBatchEmbedFn = (
  texts: string[]
) => Promise<Array<Float32Array | number[]>> | Array<Float32Array | number[]>;

export interface LocalEmbedderOptions {
  /**
   * Local embedding backend: `'transformers'` (`@huggingface/transformers` or
   * `@xenova/transformers` loaded lazily) or `'hash'` (built-in deterministic hash).
   * Omit when providing `embedFn` or `batchFn`.
   */
  backend?: 'transformers' | 'hash';
  /** Model identifier for `'transformers'` (default: `'Xenova/all-MiniLM-L6-v2'`). */
  model?: string;
  /** Expected vector dimensionality (default: 128 for `'hash'`, auto-detected otherwise). */
  dimensions?: number;
  /** Custom single-string embedding callback. */
  embedFn?: LocalSingleEmbedFn;
  /** Custom batch embedding callback. */
  batchFn?: LocalBatchEmbedFn;
  /** Apply L2 unit normalization to returned vectors (default: false). */
  normalize?: boolean;
}

type TransformersExtractor = (
  input: string[],
  options?: { pooling?: string; normalize?: boolean }
) => Promise<{ tolist?: () => unknown; data?: Float32Array | number[]; dims?: number[] }>;

/**
 * Zero-hard-dependency local embedding adapter for offline vector pipelines.
 *
 * Supports custom single/batch callbacks, built-in `'hash'`, or lazy dynamic loading
 * of `@huggingface/transformers` / `@xenova/transformers`.
 */
export class LocalEmbedder {
  private readonly backend: 'custom' | 'transformers' | 'hash';
  private readonly modelName: string;
  private dims: number | undefined;
  private readonly singleFn: LocalSingleEmbedFn | undefined;
  private readonly batchFn: LocalBatchEmbedFn | undefined;
  private readonly normalizeFlag: boolean;
  private extractorPromise: Promise<TransformersExtractor> | null = null;

  constructor(options: LocalEmbedderOptions = {}) {
    if (options.dimensions !== undefined && options.dimensions <= 0) {
      throw new Error('dimensions must be positive');
    }
    if (options.embedFn || options.batchFn) {
      if (options.backend) {
        throw new Error('backend cannot be combined with embedFn or batchFn');
      }
      this.backend = 'custom';
    } else {
      this.backend = options.backend ?? 'transformers';
    }

    this.modelName = options.model ?? 'Xenova/all-MiniLM-L6-v2';
    this.dims =
      options.dimensions !== undefined
        ? options.dimensions
        : this.backend === 'hash'
          ? 128
          : undefined;
    this.singleFn = options.embedFn;
    this.batchFn = options.batchFn;
    this.normalizeFlag = options.normalize ?? false;
  }

  /** Known vector dimensionality, or `undefined` until the first embedding runs. */
  get dimensions(): number | undefined {
    return this.dims;
  }

  private postprocess(raw: Float32Array | number[]): Float32Array {
    const arr = raw instanceof Float32Array ? new Float32Array(raw) : new Float32Array(raw);
    if (this.dims === undefined) {
      this.dims = arr.length;
    } else if (arr.length !== this.dims) {
      throw new Error(`Embedder produced ${arr.length} dimensions, expected ${this.dims}`);
    }
    if (this.normalizeFlag) {
      let sumSq = 0;
      for (let i = 0; i < arr.length; i++) {
        const v = arr[i] ?? 0;
        sumSq += v * v;
      }
      const norm = Math.sqrt(sumSq);
      if (norm > 0) {
        for (let i = 0; i < arr.length; i++) {
          arr[i] = (arr[i] ?? 0) / norm;
        }
      }
    }
    return arr;
  }

  private async ensureExtractor(): Promise<TransformersExtractor> {
    if (this.extractorPromise !== null) {
      return this.extractorPromise;
    }
    this.extractorPromise = (async () => {
      const dynamicImport = new Function('specifier', 'return import(specifier)') as (
        specifier: string
      ) => Promise<{ pipeline?: (task: string, model: string) => Promise<TransformersExtractor> }>;

      let mod: { pipeline?: (task: string, model: string) => Promise<TransformersExtractor> } | null =
        null;
      for (const pkg of ['@huggingface/transformers', '@xenova/transformers']) {
        try {
          mod = await dynamicImport(pkg);
          if (mod && typeof mod.pipeline === 'function') {
            break;
          }
        } catch {
          // Try next candidate
        }
      }
      if (!mod || typeof mod.pipeline !== 'function') {
        throw new Error(
          "No local transformers package found; install '@huggingface/transformers' " +
            "or pass backend: 'hash' / a custom embedFn"
        );
      }
      return mod.pipeline('feature-extraction', this.modelName);
    })();
    return this.extractorPromise;
  }

  /** Embed a single string into a `Float32Array` vector. */
  async embed(text: string): Promise<Float32Array> {
    const batch = await this.embedBatch([text]);
    const first = batch[0];
    if (!first) {
      throw new Error('LocalEmbedder returned empty batch');
    }
    return first;
  }

  /** Embed a batch of strings into `Float32Array` vectors. */
  async embedBatch(texts: string[]): Promise<Float32Array[]> {
    if (texts.length === 0) {
      return [];
    }

    if (this.backend === 'hash') {
      const dims = this.dims ?? 128;
      return texts.map((t) => this.postprocess(hashEmbed(t, dims)));
    }

    if (this.backend === 'custom') {
      if (this.batchFn) {
        const rawBatch = await this.batchFn(texts);
        return rawBatch.map((item) => this.postprocess(item));
      }
      if (!this.singleFn) {
        throw new Error('Custom LocalEmbedder requires embedFn or batchFn');
      }
      const out: Float32Array[] = [];
      for (const text of texts) {
        out.push(this.postprocess(await this.singleFn(text)));
      }
      return out;
    }

    const extractor = await this.ensureExtractor();
    const tensor = await extractor(texts, { pooling: 'mean', normalize: true });
    if (typeof tensor.tolist === 'function') {
      const list = tensor.tolist() as number[][];
      return list.map((row) => this.postprocess(row));
    }
    if (tensor.data && tensor.dims && tensor.dims.length >= 2) {
      const width = tensor.dims[tensor.dims.length - 1] ?? 0;
      const flat =
        tensor.data instanceof Float32Array ? tensor.data : new Float32Array(tensor.data);
      const out: Float32Array[] = [];
      for (let i = 0; i < texts.length; i++) {
        out.push(this.postprocess(flat.subarray(i * width, (i + 1) * width)));
      }
      return out;
    }
    throw new Error('Unexpected tensor format returned by transformers feature-extraction pipeline');
  }

  /** Return a callback compatible with {@link AutoEmbedder}. */
  asEmbedFunction(): (text: string) => Promise<Float32Array> {
    return (text: string) => this.embed(text);
  }
}
