/**
 * Lattice: Embedded Property-Graph Database
 *
 * TypeScript bindings for the Lattice database.
 * Root embedding helpers are deprecated. Prefer the dedicated
 * `@hajewski/latticedb/embedding` entrypoint.
 *
 * @example
 * ```typescript
 * import { Database } from 'lattice-db';
 *
 * const db = new Database('knowledge.db', { create: true });
 * await db.open();
 *
 * await db.write(async (txn) => {
 *   const node = await txn.createNode({
 *     labels: ['Person'],
 *     properties: { name: 'Alice', age: 30 }
 *   });
 *   console.log('Created node:', node.id);
 * });
 *
 * const result = await db.query('MATCH (n:Person) RETURN n.name');
 * for (const row of result.rows) {
 *   console.log(row);
 * }
 *
 * await db.close();
 * ```
 */

export {
  Database,
  DatabaseOptions,
  deserialize,
  snapshotManifestBytes,
  snapshotDiffBytes,
  snapshotApplyBytes,
  snapshotInspectDelta,
} from './database';
export { Transaction } from './transaction';
export {
  ChangefeedWorker,
  ChangefeedWorkerOptions,
  ChangefeedHandler,
  OnTrimmedPolicy,
} from './worker';
export { AutoEmbedder, AutoEmbedderOptions, EmbedFunction } from './auto_embed';
export {
  AddChatMessageOptions,
  AgentMemoryToolkit,
  AgentMemoryToolkitOptions,
  AgentToolDefinition,
  AnthropicToolSpec,
  ChatMessage,
  CreateLatticeToolsOptions,
  LangChainDocument,
  LangChainEmbeddingsInterface,
  LangChainMessageLike,
  LatticeChatMemory,
  LatticeChatMemoryOptions,
  LatticeChatMessageHistory,
  LatticeEmbedderSource,
  LatticeGraphRAGRetriever,
  LatticeGraphRAGRetrieverOptions,
  LatticeLangChainEmbedder,
  LatticeRetriever,
  LatticeRetrieverOptions,
  LatticeSandboxManager,
  LatticeToolDictionary,
  LatticeToolSpec,
  LatticeVectorStore,
  LatticeVectorStoreFromConfig,
  LatticeVectorStoreOptions,
  LatticeVectorStoreRetriever,
  LinkEntitiesOptions,
  OpenAiFunctionTool,
  RememberOptions,
  RetrievedDocument,
  SimpleLangChainMessage,
  SnapshotSession,
  SyncSnapshotOptions,
  ToolkitEmbedder,
  VercelAiToolEntry,
  createAgentMemoryToolkit,
  createLatticeTools,
  createVercelAiTools,
  syncSnapshot,
  toAnthropicTools,
  toOpenAiTools,
} from './integrations';
export {
  Node,
  Edge,
  Span,
  PutBlobOptions,
  ReadSpanOptions,
  BlobsGcStats,
  Value,
  QueryResult,
  StreamRecord,
  CheckpointStats,
  BackupStats,
  MergeStats,
  GraphDiff,
  LatencyHistogramMetrics,
  SlowQueryEntry,
  StreamConsumerLag,
  DatabaseMetrics,
  VectorSearchResult,
  PropertyValue,
  CreateNodeOptions,
  CreateEdgeOptions,
  BatchEdgeSpec,
  DeleteNodeOptions,
  VectorIndexOptions,
  VectorSearchOptions,
  FtsIndexOptions,
  FtsSearchOptions,
  PprSeed,
  PprOptions,
  PprNode,
  ContextOptions,
  ContextNode,
  ContextEdge,
  ContextResult,
  EntityMatchKind,
  ResolveEntityOptions,
  ResolveEntityResult,
  UpsertNodeResult,
  AssertTemporalEdgeOptions,
  TemporalEdgeResult,
  ForgetMode,
  ForgetClosureOptions,
  ForgetClosureStats,
  IndexOptions,
  IndexStats,
  HierarchyOptions,
  HierarchyStats,
  SnapshotDeltaInfo,
  SearchOptions,
  SearchHit,
} from './types';
import {
  hashEmbed as embeddingHashEmbed,
  EmbeddingClient as EmbeddingClientClass,
  EmbeddingApiFormat as embeddingApiFormat,
  type EmbeddingConfig as EmbeddingConfigType,
} from './embedding';
export {
  isLibraryAvailable,
  getLibraryPath,
  resolveLibraryPath,
  isElectronRuntime,
  ELECTRON_ASAR_UNPACK_GLOB,
  LatticeError,
  LatticeChangesTrimmedError,
  LatticeErrorCode,
  LatticeQueryError,
  QueryErrorStage,
  QueryErrorLocation,
  SyncMode,
  VectorMetric,
  ChangefeedRetention,
  ChangefeedStatus,
  CheckpointMode,
} from './ffi';

/**
 * @deprecated Use `@hajewski/latticedb/embedding` instead.
 */
export const hashEmbed: typeof embeddingHashEmbed = embeddingHashEmbed;

/**
 * @deprecated Use `@hajewski/latticedb/embedding` instead.
 */
export const EmbeddingClient: typeof EmbeddingClientClass = EmbeddingClientClass;

/**
 * @deprecated Use `@hajewski/latticedb/embedding` instead.
 */
export const EmbeddingApiFormat: typeof embeddingApiFormat = embeddingApiFormat;

/**
 * @deprecated Use `@hajewski/latticedb/embedding` instead.
 */
export type EmbeddingConfig = EmbeddingConfigType;

/**
 * Get the library version.
 */
export function version(): string {
  try {
    // eslint-disable-next-line @typescript-eslint/no-var-requires
    const { getFFI } = require('./ffi');
    return getFFI().version();
  } catch {
    return '0.25.0';
  }
}

/**
 * Invoke the embedded native LatticeDB CLI (`mcp`, `studio`, `query`, `info`, etc.)
 * with arguments following the program name.
 */
export function runCli(args: string[] = process.argv.slice(2)): number {
  // eslint-disable-next-line @typescript-eslint/no-var-requires
  const { getFFI } = require('./ffi');
  return getFFI().runCli(['latticedb', ...args]);
}
