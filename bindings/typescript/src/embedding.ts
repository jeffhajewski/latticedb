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

export interface NativeEmbedModelInfo {
  dimensions: number;
  backend: string;
  path: string;
}

const PRESET_384_ALIASES = new Set([
  '',
  'default',
  'bge-small',
  'bge-small-en-v1.5',
  'baai/bge-small-en-v1.5',
  'bge-small-q8_0',
  'bge-small-f16',
  'bge-small-en-v1.5-f16',
  'minilm',
  'all-minilm-l6-v2',
  'sentence-transformers/all-minilm-l6-v2',
  'minilm-l6-v2',
  'ms-marco-minilm',
  'ms-marco-minilm-l-6-v2',
  'reranker',
]);

function resolveModelArg(model?: string): string | undefined {
  if (model !== undefined && model.trim().length > 0) {
    return model;
  }
  const envModel = process.env.LATTICE_EMBED_MODEL;
  if (envModel !== undefined && envModel.trim().length > 0) {
    return envModel.trim();
  }
  return model;
}

/**
 * Generate a neural embedding locally using LatticeDB's native GGUF BERT engine
 * (Apple Accelerate AMX, Apple Metal GPU, or cross-platform SIMD).
 *
 * Automatically downloads and SHA-256 verifies built-in presets (`'bge-small'` by default).
 */
export function nativeEmbed(text: string, model?: string): Float32Array {
  return getFFI().localEmbed(text, resolveModelArg(model));
}

/**
 * Embed a batch of strings in one native GGUF forward pass (activating Metal GPU
 * or multi-core SIMD batch execution).
 */
export function nativeEmbedBatch(texts: string[], model?: string): Float32Array[] {
  return getFFI().localEmbedBatch(texts, resolveModelArg(model));
}

/**
 * Inspect or pre-pull a local GGUF embedding model.
 */
export function nativeEmbedInfo(
  model?: string,
  options: { pull?: boolean } = {}
): NativeEmbedModelInfo {
  return getFFI().localEmbedInfo(resolveModelArg(model), options.pull ?? true);
}

function resolveRerankModelArg(model?: string): string | undefined {
  if (model !== undefined && model.trim().length > 0) {
    return model;
  }
  const envRerank = process.env.LATTICE_RERANK_MODEL;
  if (envRerank !== undefined && envRerank.trim().length > 0) {
    return envRerank.trim();
  }
  return resolveModelArg(model);
}

/**
 * Score candidate documents against `query` in `[0.0, 1.0]` locally using
 * LatticeDB's native GGUF cross-encoder sequence-classification engine (Apple
 * Accelerate AMX / Metal GPU / SIMD), falling back to bi-encoder cosine similarity
 * on bi-encoder GGUFs.
 */
export function nativeRerank(query: string, docs: string[], model?: string): number[] {
  return getFFI().localRerank(query, docs, resolveRerankModelArg(model));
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
   * Local embedding backend:
   * - `'native'` (default): LatticeDB's built-in GGUF BERT engine (Accelerate AMX / Metal GPU / SIMD)
   * - `'transformers'`: `@huggingface/transformers` or `@xenova/transformers` loaded lazily
   * - `'hash'`: built-in deterministic feature-hashed vector
   * Omit when providing `embedFn` or `batchFn`.
   */
  backend?: 'native' | 'transformers' | 'hash';
  /** Model identifier (default: `'bge-small'` for `'native'`, `'Xenova/all-MiniLM-L6-v2'` for `'transformers'`). */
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
 * Zero-dependency local embedding engine & adapter for offline vector pipelines.
 *
 * Defaults to `'native'` (LatticeDB's built-in GGUF BERT engine with automatic
 * `'bge-small'` download & SHA-256 caching). Also supports `'hash'`, custom single/batch
 * callbacks, or lazy dynamic loading of `@huggingface/transformers`.
 */
export class LocalEmbedder {
  private readonly backend: 'custom' | 'native' | 'transformers' | 'hash';
  private readonly modelName: string;
  private readonly rawModelOption: string | undefined;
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
      this.backend = options.backend ?? 'native';
    }

    this.rawModelOption = options.model;
    this.modelName =
      options.model ??
      (this.backend === 'transformers' ? 'Xenova/all-MiniLM-L6-v2' : 'bge-small');

    let resolvedDims = options.dimensions;
    if (resolvedDims === undefined) {
      if (this.backend === 'hash') {
        resolvedDims = 128;
      } else if (this.backend === 'native') {
        try {
          const info = nativeEmbedInfo(this.rawModelOption, { pull: false });
          resolvedDims = info.dimensions;
        } catch {
          const effective = (
            this.rawModelOption ??
            process.env.LATTICE_EMBED_MODEL ??
            'bge-small'
          )
            .trim()
            .toLowerCase();
          if (PRESET_384_ALIASES.has(effective)) {
            resolvedDims = 384;
          }
        }
      }
    }
    this.dims = resolvedDims;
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

    if (this.backend === 'native') {
      const vecs = nativeEmbedBatch(texts, this.rawModelOption);
      return vecs.map((v) => this.postprocess(v));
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
