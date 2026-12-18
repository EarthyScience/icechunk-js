/**
 * icechunk-js - Read-only JavaScript/TypeScript reader for Icechunk repositories.
 *
 * @example
 * ```typescript
 * import { IcechunkStore } from 'icechunk-js';
 * import { open, get } from 'zarrita';
 *
 * const store = await IcechunkStore.open('https://bucket.s3.amazonaws.com/repo', {
 *   branch: 'main'
 * });
 *
 * const array = await open(store.resolve('/temperature'), { kind: 'array' });
 * const data = await get(array, [0, 0, null]);
 * ```
 */

// Main store class
export { IcechunkStore } from "./store.js";
export type {
  IcechunkStoreOptions,
  AsyncReadable,
  AbsolutePath,
  RangeQuery,
} from "./store.js";

// Repository and session
export { Repository } from "./reader/repository.js";
export type { RepositoryOptions, RefData } from "./reader/repository.js";
export { ReadSession } from "./reader/session.js";
export type {
  ReadOptions,
  PaginatedListOptions,
  PaginatedNodesOptions,
  PaginatedResult,
} from "./reader/session.js";
export { createRangeCoalescer } from "./reader/range-coalescer.js";
export type {
  RangeCoalescingFn,
  RangeCoalescer,
  RangeCoalesceOptions,
  RangeCoalesceStats,
} from "./reader/range-coalescer.js";

// Storage backends
export { HttpStorage } from "./storage/http-storage.js";
export type { HttpStorageOptions } from "./storage/http-storage.js";
export type {
  Storage,
  ByteRange,
  RequestOptions,
  FetchClient,
} from "./storage/storage.js";
export {
  NotFoundError,
  StorageError,
  DefaultFetchClient,
} from "./storage/storage.js";

// Format types (for advanced usage)
export type {
  Snapshot,
  NodeSnapshot,
  NodeData,
  ArrayNodeData,
  GroupNodeData,
  Manifest,
  ArrayManifest,
  ChunkRef,
  ChunkPayload,
  InlineChunkPayload,
  NativeChunkPayload,
  NativeV3ChunkPayload,
  VirtualChunkPayload,
  ManifestRef,
  ManifestFileInfo,
  DimensionShape,
  ChunkIndexRange,
  MetadataItem,
  ObjectId12,
  ObjectId8,
  ObjectId20,
  TransactionLogEntry,
  ArrayUpdatedChunksInfo,
  UpdatedChunkIndices,
  MoveOperationInfo,
} from "./format/flatbuffers/types.js";

// Cache utilities
export { LRUCache } from "./cache/lru.js";

// Format utilities
export {
  SpecVersion,
  FileType,
  CompressionAlgorithm,
  HeaderParseError,
} from "./format/header.js";
export {
  encodeBase32,
  decodeBase32,
  encodeObjectId12,
  decodeObjectId12,
  encodeObjectId8,
  decodeObjectId8,
} from "./format/object-id.js";

// Icechunk 3 secondary index querying & errors
export {
  DEFAULT_V3_PAGE_CACHE_SIZE,
  UnsupportedIndexError,
  V3CorruptRepositoryError,
} from "./format/v3/index.js";
export type {
  IndexListing,
  BTreeIndexDefinition,
  IndexPipeline,
  IndexSelector,
  IndexMetaField,
  IndexTransform,
  IndexRoundMode,
  IndexPredicate,
  IndexAttrTest,
  IndexValueType,
  IndexValue,
  IndexQueryExpr,
  IndexQueryOutput,
  IndexQueryOptions,
  IndexQueryRecord,
  IndexQueryResult,
} from "./format/v3/index.js";
