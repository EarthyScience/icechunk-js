/**
 * ReadSession - Read-only session for accessing icechunk data.
 */

import type {
  FetchClient,
  Storage,
  RequestOptions,
} from "../storage/storage.js";
import { decompress } from "../vendor/fzstd/index.js";
import { LRUCache } from "../cache/lru.js";
import { singleFlight, type SingleFlight } from "../cache/single-flight.js";
import {
  parseHeader,
  validateFileType,
  getDataAfterHeader,
  FileType,
  CompressionAlgorithm,
  SpecVersion,
} from "../format/header.js";
import {
  getSnapshotPath,
  getManifestPath,
  getChunkPath,
  getTransactionLogPath,
} from "../format/constants.js";
import { encodeObjectId12 } from "../format/object-id.js";
import {
  parseSnapshot,
  parseManifest,
  parseTransactionLog,
  findChunkRef,
  getChunkPayload,
  deserializeMetadata,
  type Snapshot,
  type Manifest,
  type NodeSnapshot,
  type ChunkPayload,
  type ObjectId12,
  type TransactionLogEntry,
} from "../format/flatbuffers/index.js";
import { NotFoundError, StorageError } from "../storage/storage.js";
import {
  makeStorageStore,
  makeUrlStore,
  type AsyncReadable,
  type RangeCoalescingFn,
} from "./range-coalescer.js";
import type {
  VirtualChunkContainer,
  S3ContainerConfig,
} from "../format/flatbuffers/repo-parser.js";
import {
  V3_CHUNK_REFS_TREE_SPEC,
  V3_NODES_TREE_SPEC,
  V3CorruptRepositoryError,
  V3PageCache,
  V3NodeLeafPage,
  bytesEqual,
  childrenPrefix,
  chunkPathV3,
  chunkRefsKey,
  compareBytes,
  coordsInGrid,
  densePosition,
  findInV3Tree,
  findManyInV3Tree,
  findSparseRef,
  groupPrefix,
  listV3Indexes,
  nodeKey,
  parseV3Snapshot,
  prefixSuccessor,
  runV3Query,
  scanV3Tree,
  snapshotPathV3,
  type IndexListing,
  type IndexQueryExpr,
  type IndexQueryOptions,
  type IndexQueryResult,
  type ParsedV3Snapshot,
  type V3NodeRecord,
} from "../format/v3/index.js";

/**
 * Byte-gap hint handed to a caller-supplied `withRangeCoalescing` wrapper
 * (zarrita's `coalesceSize`; matches its own default). The built-in
 * coalescer from `createRangeCoalescer` fixes its gap (`maxGap`) when it is
 * created and ignores this hint.
 */
const RANGE_COALESCE_SIZE = 32 * 1024;
// Per-session cap on wrapped range stores. Eviction only reduces future
// coalescing reuse for older backing objects; it does not affect read
// correctness. 256 keeps the cache bounded while covering many active virtual
// URLs or native objects in typical concurrent reads.
const RANGE_STORE_CACHE_SIZE = 256;
type RangeStoreKeyPart = string | number | null | readonly RangeStoreKeyPart[];

function makeRangeStoreCacheKey(parts: readonly RangeStoreKeyPart[]): string {
  return JSON.stringify(parts);
}

/** Options for paginated child/node listing. */
export interface PaginatedListOptions extends RequestOptions {
  /** Maximum number of items to return per page (default: 1000). */
  limit?: number;
  /** Opaque cursor returned by a previous page's `nextCursor`. */
  cursor?: string;
}

/** Options for paginated node listing across the snapshot or a subtree prefix. */
export interface PaginatedNodesOptions extends PaginatedListOptions {
  /** Optional group path prefix (e.g. `"/scenes"`) to scope the listing to that subtree. */
  prefix?: string;
}

/** Result of a paginated listing call. */
export interface PaginatedResult<T> {
  /** Items in this page. */
  items: T[];
  /** Opaque cursor to fetch the next page, or `null` if no more items exist. */
  nextCursor: string | null;
}

/** Options for chunk reads from a ReadSession. */
export interface ReadOptions extends RequestOptions {
  /**
   * Zarrita-backed range coalescing function for chunk payload reads.
   *
   * Pass `zarrita.withRangeCoalescing` to opt in. Concurrent range reads
   * against the same backing object may be merged into one larger request,
   * matching zarrita's abort behavior for merged signals.
   */
  withRangeCoalescing?: RangeCoalescingFn;
}

/**
 * ReadSession provides read access to a specific snapshot.
 *
 * Use this class to:
 * - Get nodes (arrays/groups) by path
 * - Read chunk data
 * - Access Zarr metadata
 */
export class ReadSession {
  private storage: Storage;
  private snapshot: Snapshot | null;
  private v3Snapshot: ParsedV3Snapshot | null;
  private v3PageCache?: V3PageCache;
  private specVersion: SpecVersion;
  private manifestCache: LRUCache<string, Manifest>;
  /**
   * Single-flight loader over `manifestCache`: concurrent misses for the
   * same manifest share one fetch instead of racing N identical GETs.
   * Critical for fan-out reads that all need the same manifest (e.g. the
   * many parallel chunk reads issued when a renderer crosses into a new
   * pyramid level).
   */
  private manifestLoader: SingleFlight<string, Manifest>;
  /**
   * Bounded cache of `AsyncReadable`s wrapped with zarrita's range coalescer.
   * The cache key includes request-option identities that must not share one
   * coalescing queue, notably virtual fetch clients and checksum headers.
   *
   * Promise slots are inserted synchronously on first use, so
   * concurrent requests for the same partition share one coalescing window
   * instead of racing to create parallel stores.
   */
  private rangeStores?: LRUCache<string, Promise<AsyncReadable>>;
  private nativeStore?: AsyncReadable;
  private fetchClientIds?: WeakMap<FetchClient, number>;
  private nextFetchClientId = 1;
  private rangeCoalescerIds?: WeakMap<RangeCoalescingFn, number>;
  private nextRangeCoalescerId = 1;
  /** Virtual chunk containers (from repo config) for resolving chunk locations. */
  private virtualChunkContainers: VirtualChunkContainer[];

  private constructor(
    storage: Storage,
    snapshot: Snapshot | null,
    v3Snapshot: ParsedV3Snapshot | null,
    specVersion: SpecVersion,
    maxManifestCacheSize: number = 100,
    virtualChunkContainers?: VirtualChunkContainer[],
    v3PageCache?: V3PageCache,
    v3PageCacheSize?: number,
  ) {
    this.storage = storage;
    this.snapshot = snapshot;
    this.v3Snapshot = v3Snapshot;
    this.specVersion = specVersion;
    this.manifestCache = new LRUCache(maxManifestCacheSize);
    this.manifestLoader = singleFlight(this.manifestCache);
    if (v3Snapshot) {
      this.v3PageCache = v3PageCache ?? new V3PageCache(v3PageCacheSize);
    }
    this.virtualChunkContainers = virtualChunkContainers ?? [];
  }

  private getFetchClientKey(fetchClient: FetchClient | undefined): string {
    if (!fetchClient) return "default";
    if (!this.fetchClientIds) this.fetchClientIds = new WeakMap();

    let id = this.fetchClientIds.get(fetchClient);
    if (id === undefined) {
      id = this.nextFetchClientId;
      this.nextFetchClientId = id + 1;
      this.fetchClientIds.set(fetchClient, id);
    }
    return String(id);
  }

  private getRangeCoalescerKey(withRangeCoalescing: RangeCoalescingFn): string {
    if (!this.rangeCoalescerIds) this.rangeCoalescerIds = new WeakMap();

    let id = this.rangeCoalescerIds.get(withRangeCoalescing);
    if (id === undefined) {
      id = this.nextRangeCoalescerId;
      this.nextRangeCoalescerId = id + 1;
      this.rangeCoalescerIds.set(withRangeCoalescing, id);
    }
    return String(id);
  }

  private getRangeStore(
    partitionKey: readonly RangeStoreKeyPart[],
    createStore: () => AsyncReadable,
    withRangeCoalescing: RangeCoalescingFn,
  ): Promise<AsyncReadable> {
    if (!this.rangeStores) {
      this.rangeStores = new LRUCache(RANGE_STORE_CACHE_SIZE);
    }
    const stores = this.rangeStores;
    const cacheKey = makeRangeStoreCacheKey([
      ...partitionKey,
      ["coalescer", this.getRangeCoalescerKey(withRangeCoalescing)],
    ]);

    const cached = stores.get(cacheKey);
    if (cached) return cached;

    const raw = createStore();
    const promise: Promise<AsyncReadable> = Promise.resolve()
      .then(() =>
        withRangeCoalescing(raw, { coalesceSize: RANGE_COALESCE_SIZE }),
      )
      .catch((error: unknown) => {
        if (stores.get(cacheKey) === promise) stores.delete(cacheKey);
        throw error;
      });
    stores.set(cacheKey, promise);
    return promise;
  }

  private getNativeStore(options?: ReadOptions): Promise<AsyncReadable> {
    if (!this.nativeStore) {
      this.nativeStore = makeStorageStore(this.storage);
    }
    const raw = this.nativeStore;
    const withRangeCoalescing = options?.withRangeCoalescing;
    if (!withRangeCoalescing) {
      return Promise.resolve(raw);
    }
    return this.getRangeStore(["native"], () => raw, withRangeCoalescing);
  }

  private getVirtualStoreForPayload(
    httpUrl: string,
    payload: {
      checksumEtag: string | null;
      checksumLastModified: number;
    },
    options: ReadOptions | undefined,
  ): Promise<AsyncReadable> {
    const validate = !!options?.validateChecksums;
    let conditionalHeaders: Record<string, string> | undefined;
    if (validate) {
      conditionalHeaders = {};
      if (payload.checksumEtag) {
        conditionalHeaders["If-Match"] = payload.checksumEtag;
      }
      if (payload.checksumLastModified > 0) {
        conditionalHeaders["If-Unmodified-Since"] = new Date(
          payload.checksumLastModified * 1000,
        ).toUTCString();
      }
    }

    const checksumKey = validate
      ? ["checked", payload.checksumEtag ?? "", payload.checksumLastModified]
      : ["unchecked"];

    const createStore = () =>
      makeUrlStore({
        url: httpUrl,
        fetchClient: options?.fetchClient,
        conditionalHeaders,
      });

    const withRangeCoalescing = options?.withRangeCoalescing;
    if (!withRangeCoalescing) {
      return Promise.resolve(createStore());
    }

    return this.getRangeStore(
      [
        "virtual",
        httpUrl,
        ["fetch", this.getFetchClientKey(options?.fetchClient)],
        checksumKey,
      ],
      createStore,
      withRangeCoalescing,
    );
  }

  /**
   * Open a read session for a specific snapshot.
   *
   * @param storage - Storage backend
   * @param snapshotId - Snapshot ID (12 bytes)
   * @param options - Optional request options (signal for cancellation)
   * @returns ReadSession instance
   */
  static async open(
    storage: Storage,
    snapshotId: Uint8Array,
    options?: RequestOptions & {
      maxManifestCacheSize?: number;
      virtualChunkContainers?: VirtualChunkContainer[];
      specVersion?: SpecVersion;
      v3PageCache?: V3PageCache;
      v3PageCacheSize?: number;
    },
  ): Promise<ReadSession> {
    const loaded = await ReadSession.loadSnapshot(storage, snapshotId, options);
    return new ReadSession(
      storage,
      loaded.snapshot,
      loaded.v3Snapshot,
      loaded.specVersion,
      options?.maxManifestCacheSize,
      options?.virtualChunkContainers,
      options?.v3PageCache,
      options?.v3PageCacheSize,
    );
  }

  /**
   * Load and parse a snapshot (v1, v2, or v3) from storage.
   *
   * When `specVersion` is omitted, tries the Icechunk 3 sharded snapshot path
   * (`snapshots/<xx>/<yy>/<id>`) first and falls back to the v1/v2 flat path
   * (`snapshots/<id>`) on 404/403, so upgraded v2->v3 repositories prefer the
   * v3 representation even before legacy cleanup runs.
   */
  private static async loadSnapshot(
    storage: Storage,
    snapshotId: Uint8Array,
    options?: RequestOptions & { specVersion?: SpecVersion },
  ): Promise<{
    snapshot: Snapshot | null;
    v3Snapshot: ParsedV3Snapshot | null;
    specVersion: SpecVersion;
  }> {
    const idStr = encodeObjectId12(snapshotId);
    let data: Uint8Array;
    let fromV3Path = false;

    if (options?.specVersion === SpecVersion.V3_0) {
      data = await storage.getObject(snapshotPathV3(idStr), undefined, options);
      fromV3Path = true;
    } else if (
      options?.specVersion === SpecVersion.V1_0 ||
      options?.specVersion === SpecVersion.V2_0
    ) {
      data = await storage.getObject(
        getSnapshotPath(idStr),
        undefined,
        options,
      );
    } else {
      try {
        data = await storage.getObject(
          snapshotPathV3(idStr),
          undefined,
          options,
        );
        fromV3Path = true;
      } catch (err) {
        const isMissing =
          err instanceof NotFoundError ||
          (err instanceof StorageError && err.status === 403);
        if (isMissing) {
          data = await storage.getObject(
            getSnapshotPath(idStr),
            undefined,
            options,
          );
        } else {
          throw err;
        }
      }
    }

    if (fromV3Path) {
      // Strictly validate v3 envelope (SpecVersion 3, FileType.Snapshot,
      // single Zstd frame with content size, XXH64 checksum, and decoded cap)
      const v3Snapshot = parseV3Snapshot(data);
      if (!bytesEqual(v3Snapshot.id, snapshotId)) {
        throw new Error(
          `Snapshot ID mismatch: requested ${idStr}, but file holds ${encodeObjectId12(v3Snapshot.id)}`,
        );
      }
      return {
        snapshot: null,
        v3Snapshot,
        specVersion: SpecVersion.V3_0,
      };
    }

    // Parse v1/v2 header
    const header = parseHeader(data);
    validateFileType(header, FileType.Snapshot);

    if (header.specVersion === SpecVersion.V3_0) {
      const v3Snapshot = parseV3Snapshot(data);
      if (!bytesEqual(v3Snapshot.id, snapshotId)) {
        throw new Error(
          `Snapshot ID mismatch: requested ${idStr}, but file holds ${encodeObjectId12(v3Snapshot.id)}`,
        );
      }
      return {
        snapshot: null,
        v3Snapshot,
        specVersion: SpecVersion.V3_0,
      };
    }

    // Decompress v1/v2 if needed
    let flatbufferData = getDataAfterHeader(data);
    if (header.compression === CompressionAlgorithm.Zstd) {
      flatbufferData = decompress(flatbufferData);
    }

    const snapshot = parseSnapshot(flatbufferData);
    if (!bytesEqual(snapshot.id, snapshotId)) {
      throw new Error(
        `Snapshot ID mismatch: requested ${idStr}, but file holds ${encodeObjectId12(snapshot.id)}`,
      );
    }

    return {
      snapshot,
      v3Snapshot: null,
      specVersion: header.specVersion,
    };
  }

  /**
   * Load and parse a manifest from storage.
   *
   * Concurrent calls for the same manifest are coalesced through
   * `manifestLoader` so a fan-out of chunk reads — the typical case
   * when many tiles cross into a new pyramid level at once — issues one
   * HTTP GET instead of one per caller. A caller's `signal` rejects only
   * that caller's await; the shared fetch is aborted only once every
   * active waiter has aborted.
   */
  private loadManifest(
    manifestId: ObjectId12,
    options?: RequestOptions,
  ): Promise<Manifest> {
    const idStr = encodeObjectId12(manifestId);
    return this.manifestLoader.load(
      idStr,
      (signal) => this.fetchManifest(idStr, signal),
      options?.signal,
    );
  }

  /**
   * Fetch and parse a single manifest. The `signal` here is the
   * single-flight loader's own signal — it fires only when every waiter
   * has aborted, so a hung manifest fetch doesn't trap later callers
   * behind it.
   */
  private async fetchManifest(
    idStr: string,
    signal: AbortSignal,
  ): Promise<Manifest> {
    const path = getManifestPath(idStr);
    const data = await this.storage.getObject(path, undefined, { signal });

    const header = parseHeader(data);
    validateFileType(header, FileType.Manifest);

    let flatbufferData = getDataAfterHeader(data);
    if (header.compression === CompressionAlgorithm.Zstd) {
      flatbufferData = decompress(flatbufferData);
    }

    return parseManifest(flatbufferData);
  }

  /**
   * Get the snapshot ID.
   */
  getSnapshotId(): ObjectId12 {
    return this.v3Snapshot ? this.v3Snapshot.id : this.snapshot!.id;
  }

  /**
   * Get the spec version of the snapshot.
   */
  getSpecVersion(): SpecVersion {
    return this.specVersion;
  }

  /**
   * Get the parent snapshot ID, or null for root snapshots.
   */
  getParentSnapshotId(): ObjectId12 | null {
    return this.v3Snapshot ? this.v3Snapshot.parentId : this.snapshot!.parentId;
  }

  /**
   * Get the commit message for this snapshot.
   */
  getMessage(): string {
    return this.v3Snapshot ? this.v3Snapshot.message : this.snapshot!.message;
  }

  /**
   * Get the timestamp when this snapshot was created.
   */
  getFlushedAt(): Date {
    // flushedAt is microseconds since epoch
    const flushedAt = this.v3Snapshot
      ? this.v3Snapshot.flushedAt
      : this.snapshot!.flushedAt;
    return new Date(Number(flushedAt / 1000n));
  }

  /**
   * Get deserialized snapshot metadata.
   *
   * Decodes MessagePack (v1), FlexBuffers (v2), or JSON (v3) metadata items
   * into a plain key-value object.
   */
  getSnapshotMetadata(): Record<string, unknown> {
    const metadata = this.v3Snapshot
      ? this.v3Snapshot.metadata
      : this.snapshot!.metadata;
    return deserializeMetadata(metadata, this.specVersion);
  }

  /**
   * Load and parse the transaction log for this snapshot.
   *
   * Returns null if no transaction log exists (e.g., root snapshot or v3
   * repositories, which do not write transaction log files).
   *
   * @param options - Optional request options (signal for cancellation)
   * @returns Parsed transaction log entry or null
   */
  async loadTransactionLog(
    options?: RequestOptions,
  ): Promise<TransactionLogEntry | null> {
    if (this.v3Snapshot) {
      return null;
    }
    const path = getTransactionLogPath(encodeObjectId12(this.snapshot!.id));

    let data: Uint8Array;
    try {
      data = await this.storage.getObject(path, undefined, options);
    } catch (error) {
      if (error instanceof NotFoundError) return null;
      throw error;
    }

    const header = parseHeader(data);
    validateFileType(header, FileType.TransactionLog);

    let flatbufferData = getDataAfterHeader(data);
    if (header.compression === CompressionAlgorithm.Zstd) {
      flatbufferData = decompress(flatbufferData);
    }

    return parseTransactionLog(flatbufferData);
  }

  /** Return the embedded root NodeLeaf for height-0 v3 snapshots, or throw for paged trees. */
  private requireEmbeddedV3Nodes(syncMethod: string): V3NodeLeafPage {
    const v3 = this.v3Snapshot!;
    if (v3.nodes.height !== 0 || !(v3.nodes.root instanceof V3NodeLeafPage)) {
      throw new Error(
        `Cannot call synchronous ${syncMethod}() on a paged Icechunk v3 snapshot (node tree height ${v3.nodes.height}); use ${syncMethod}Async() instead`,
      );
    }
    return v3.nodes.root;
  }

  /** Look up a v3 node record synchronously (height 0) or lazily through the B-tree (height > 0). */
  private async findV3NodeRecord(
    path: string,
    options?: RequestOptions,
  ): Promise<V3NodeRecord | null> {
    const v3 = this.v3Snapshot!;
    const key = nodeKey(path);
    if (v3.nodes.height === 0 && v3.nodes.root instanceof V3NodeLeafPage) {
      const idx = v3.nodes.root.keys.find(key);
      return idx === null ? null : v3.nodes.root.nodeRecordWithKey(idx, key);
    }
    const hit = await findInV3Tree(
      this.storage,
      this.v3PageCache!,
      v3.nodes,
      V3_NODES_TREE_SPEC,
      key,
      options,
    );
    return hit ? hit.leaf.nodeRecordWithKey(hit.index, key) : null;
  }

  /** Resolve a chunk payload from a v3 array record (dense, sparse, or in-tree). */
  private async resolveV3ChunkPayload(
    record: V3NodeRecord,
    coords: number[],
    options?: RequestOptions,
  ): Promise<ChunkPayload | null> {
    const meta = record.arrayMeta;
    if (!meta || !coordsInGrid(meta, coords)) {
      return null;
    }
    switch (meta.refs.type) {
      case "dense": {
        const pos = densePosition(meta, coords);
        return meta.refs.refs[pos] ?? null;
      }
      case "sparse":
        return findSparseRef(
          coords,
          meta.refs.coords,
          meta.refs.refs,
          meta.keyOrder,
        );
      case "in_tree": {
        const key = chunkRefsKey(record.node.id, coords, meta.keyOrder);
        const hit = await findInV3Tree(
          this.storage,
          this.v3PageCache!,
          this.v3Snapshot!.chunkRefs,
          V3_CHUNK_REFS_TREE_SPEC,
          key,
          options,
        );
        return hit ? hit.leaf.chunkRef(hit.index) : null;
      }
    }
  }

  /** Defensive copy of node.id so callers cannot mutate cached page state. */
  private static clonePublicNode(node: NodeSnapshot): NodeSnapshot {
    return { ...node, id: node.id.slice() };
  }

  /**
   * List secondary indexes defined on this snapshot (Icechunk 3).
   * Returns an empty array for Icechunk 1/2 snapshots.
   */
  listIndexes(): IndexListing[] {
    if (!this.v3Snapshot) return [];
    return listV3Indexes(this.v3Snapshot);
  }

  /**
   * Run a query against the snapshot's Icechunk 3 secondary B-tree indexes.
   *
   * Supports `eq`, `range`, `missing`, `and`, and `or` predicates returning
   * `"paths"` (default), `"count"`, or `"records"` (`zarr.json` bytes), with
   * optional `limit` and `signal`.
   */
  async query(
    expr: IndexQueryExpr,
    options?: IndexQueryOptions,
  ): Promise<IndexQueryResult> {
    if (!this.v3Snapshot) {
      throw new Error(
        "Secondary index queries are only supported on Icechunk 3 repositories",
      );
    }
    return runV3Query(
      this.storage,
      this.v3PageCache!,
      this.v3Snapshot,
      expr,
      options,
    );
  }

  /**
   * Get a node by path.
   *
   * Works synchronously on v1/v2 snapshots and embedded (height 0) v3 snapshots.
   * For paged v3 snapshots (`nodes.height > 0`), use {@link getNodeAsync}.
   *
   * @param path - Absolute path (e.g., "/array" or "/group/nested")
   * @returns NodeSnapshot or null if not found
   */
  getNode(path: string): NodeSnapshot | null {
    // Normalize path
    const normalizedPath = path.startsWith("/") ? path : `/${path}`;

    if (this.v3Snapshot) {
      const leaf = this.requireEmbeddedV3Nodes("getNode");
      const key = nodeKey(normalizedPath);
      const idx = leaf.keys.find(key);
      return idx === null
        ? null
        : ReadSession.clonePublicNode(leaf.nodeRecordWithKey(idx, key).node);
    }

    // Binary search since v1/v2 nodes are sorted by path
    const node = this.binarySearchNode(normalizedPath);
    return node ? ReadSession.clonePublicNode(node) : null;
  }

  /**
   * Get a node by path asynchronously.
   *
   * Supports all format versions including paged Icechunk v3 node trees.
   */
  async getNodeAsync(
    path: string,
    options?: RequestOptions,
  ): Promise<NodeSnapshot | null> {
    options?.signal?.throwIfAborted();
    if (!this.v3Snapshot) {
      return this.getNode(path);
    }
    const record = await this.findV3NodeRecord(path, options);
    return record ? ReadSession.clonePublicNode(record.node) : null;
  }

  /**
   * Batch lookup of multiple node paths in one level-by-level traversal.
   *
   * On paged Icechunk 3 repositories, paths that land in the same B-tree leaf
   * share a single page read. Preserves the caller's input order.
   */
  async getNodesAsync(
    paths: readonly string[],
    options?: RequestOptions,
  ): Promise<Array<NodeSnapshot | null>> {
    options?.signal?.throwIfAborted();
    if (paths.length === 0) return [];
    if (!this.v3Snapshot) {
      return paths.map((p) => this.getNode(p));
    }

    // Sort encoded keys while tracking original caller positions
    const indexed = paths.map((p, origIdx) => ({
      origIdx,
      key: nodeKey(p.startsWith("/") ? p : `/${p}`),
    }));
    indexed.sort((a, b) => compareBytes(a.key, b.key));
    const sortedKeys = indexed.map((item) => item.key);

    const hits = await findManyInV3Tree(
      this.storage,
      this.v3PageCache!,
      this.v3Snapshot.nodes,
      V3_NODES_TREE_SPEC,
      sortedKeys,
      options,
    );

    const out: Array<NodeSnapshot | null> = new Array(paths.length).fill(null);
    for (let i = 0; i < indexed.length; i++) {
      const hit = hits[i];
      if (hit) {
        const rec = hit.leaf.nodeRecordWithKey(hit.index, indexed[i]!.key);
        out[indexed[i]!.origIdx] = ReadSession.clonePublicNode(rec.node);
      }
    }
    return out;
  }

  /**
   * Total number of nodes (groups and arrays) in the snapshot.
   *
   * Zero I/O on all format versions — reads `nodes.entryCount` on Icechunk 3
   * (including paged snapshots where sync `listNodes()` throws) and
   * `nodes.length` on Icechunk 1/2.
   */
  nodeCount(): number {
    if (this.v3Snapshot) {
      const nodes = this.v3Snapshot.nodes;
      if (nodes.root.kind === "node_leaf") {
        return nodes.root.length;
      }
      if (nodes.entryCount > BigInt(Number.MAX_SAFE_INTEGER)) {
        throw new Error(
          `Snapshot node count ${nodes.entryCount} exceeds Number.MAX_SAFE_INTEGER`,
        );
      }
      return Number(nodes.entryCount);
    }
    return this.snapshot!.nodes.length;
  }

  /**
   * List all nodes in the snapshot.
   *
   * Works synchronously on v1/v2 snapshots and embedded (height 0) v3 snapshots.
   * For paged v3 snapshots, use {@link listNodesAsync} or {@link listNodesPaginated}.
   *
   * @returns Array of all nodes
   */
  listNodes(): NodeSnapshot[] {
    if (this.v3Snapshot) {
      const leaf = this.requireEmbeddedV3Nodes("listNodes");
      return leaf
        .nodeRecordsIn(0, leaf.length)
        .map((r) => ReadSession.clonePublicNode(r.node));
    }
    return this.snapshot!.nodes.map((node) =>
      ReadSession.clonePublicNode(node),
    );
  }

  /**
   * List all nodes in the snapshot asynchronously.
   *
   * Supports all format versions including paged Icechunk v3 node trees.
   */
  async listNodesAsync(options?: RequestOptions): Promise<NodeSnapshot[]> {
    options?.signal?.throwIfAborted();
    if (!this.v3Snapshot) {
      return this.listNodes();
    }
    const out: NodeSnapshot[] = [];
    for await (const { leaf, start, end } of scanV3Tree(
      this.storage,
      this.v3PageCache!,
      this.v3Snapshot.nodes,
      V3_NODES_TREE_SPEC,
      new Uint8Array(0),
      null,
      options,
    )) {
      for (const rec of leaf.nodeRecordsIn(start, end)) {
        out.push(ReadSession.clonePublicNode(rec.node));
      }
    }
    return out;
  }

  /**
   * Paginated listing of nodes in the snapshot (optionally scoped to a subtree `prefix`).
   *
   * On paged Icechunk 3 trees, resuming from `cursor` jumps directly to the next
   * key in O(height) without re-scanning earlier pages.
   */
  async listNodesPaginated(
    options?: PaginatedNodesOptions,
  ): Promise<PaginatedResult<NodeSnapshot>> {
    options?.signal?.throwIfAborted();
    const limit = validatePageLimit(options?.limit);

    if (!this.v3Snapshot) {
      let nodes = this.snapshot!.nodes;
      if (options?.prefix && options.prefix !== "/") {
        const norm = options.prefix.startsWith("/")
          ? options.prefix
          : `/${options.prefix}`;
        const pfx = norm.endsWith("/") ? norm : `${norm}/`;
        nodes = nodes.filter((n) => n.path.startsWith(pfx));
      }
      if (options?.cursor !== undefined) {
        const afterPath = decodeStringCursor(options.cursor);
        nodes = nodes.filter((n) => compareUtf8Bytes(n.path, afterPath) > 0);
      }
      const items = nodes
        .slice(0, limit)
        .map((n) => ReadSession.clonePublicNode(n));
      const nextCursor =
        nodes.length > limit
          ? encodeStringCursor(items[items.length - 1]!.path)
          : null;
      return { items, nextCursor };
    }

    const baseLo =
      options?.prefix && options.prefix !== "/"
        ? groupPrefix(options.prefix)
        : new Uint8Array(0);
    const hi =
      options?.prefix && options.prefix !== "/"
        ? prefixSuccessor(baseLo)
        : null;
    return this.scanV3NodesPage(baseLo, hi, limit, options?.cursor, options);
  }

  /**
   * List children of a group.
   *
   * Works synchronously on v1/v2 snapshots and embedded (height 0) v3 snapshots.
   * For paged v3 snapshots, use {@link listChildrenAsync} or {@link listChildrenPaginated}.
   *
   * @param parentPath - Path to the parent group (use "/" for root)
   * @returns Array of child nodes
   */
  listChildren(parentPath: string): NodeSnapshot[] {
    if (this.v3Snapshot) {
      const leaf = this.requireEmbeddedV3Nodes("listChildren");
      const lo = childrenPrefix(parentPath);
      const hi = prefixSuccessor(lo);
      const start = leaf.keys.lowerBound(lo);
      const end =
        hi !== null ? Math.max(start, leaf.keys.lowerBound(hi)) : leaf.length;
      return leaf
        .nodeRecordsIn(start, end)
        .map((r) => ReadSession.clonePublicNode(r.node));
    }

    const normalizedParent = parentPath === "/" ? "" : parentPath;
    const prefix = normalizedParent + "/";

    return this.snapshot!.nodes.filter((node) => {
      if (!node.path.startsWith(prefix)) return false;
      // Check it's a direct child (nonempty segment, no more slashes after prefix)
      const rest = node.path.slice(prefix.length);
      return rest.length > 0 && !rest.includes("/");
    }).map((node) => ReadSession.clonePublicNode(node));
  }

  /**
   * List direct children of a group asynchronously.
   *
   * Supports all format versions including paged Icechunk v3 node trees.
   */
  async listChildrenAsync(
    parentPath: string,
    options?: RequestOptions,
  ): Promise<NodeSnapshot[]> {
    options?.signal?.throwIfAborted();
    if (!this.v3Snapshot) {
      return this.listChildren(parentPath);
    }
    const lo = childrenPrefix(parentPath);
    const hi = prefixSuccessor(lo);
    const out: NodeSnapshot[] = [];
    for await (const { leaf, start, end } of scanV3Tree(
      this.storage,
      this.v3PageCache!,
      this.v3Snapshot.nodes,
      V3_NODES_TREE_SPEC,
      lo,
      hi,
      options,
    )) {
      for (const rec of leaf.nodeRecordsIn(start, end)) {
        out.push(ReadSession.clonePublicNode(rec.node));
      }
    }
    return out;
  }

  /**
   * Paginated listing of direct children of a group.
   *
   * Ideal for huge Icechunk 3 collections where a single group may hold millions
   * of scenes/arrays. Resuming from `cursor` seeks in O(height).
   */
  async listChildrenPaginated(
    parentPath: string,
    options?: PaginatedListOptions,
  ): Promise<PaginatedResult<NodeSnapshot>> {
    options?.signal?.throwIfAborted();
    const limit = validatePageLimit(options?.limit);

    if (!this.v3Snapshot) {
      let children = this.listChildren(parentPath);
      if (options?.cursor !== undefined) {
        const afterPath = decodeStringCursor(options.cursor);
        children = children.filter(
          (n) => compareUtf8Bytes(n.path, afterPath) > 0,
        );
      }
      const items = children.slice(0, limit);
      const nextCursor =
        children.length > limit
          ? encodeStringCursor(items[items.length - 1]!.path)
          : null;
      return { items, nextCursor };
    }

    const baseLo = childrenPrefix(parentPath);
    const hi = prefixSuccessor(baseLo);
    return this.scanV3NodesPage(baseLo, hi, limit, options?.cursor, options);
  }

  /** Read one page of v3 nodes in `[baseLo, hi)` starting after `cursor`. */
  private async scanV3NodesPage(
    baseLo: Uint8Array,
    hi: Uint8Array | null,
    limit: number,
    cursor: string | undefined,
    options?: RequestOptions,
  ): Promise<PaginatedResult<NodeSnapshot>> {
    let lo = baseLo;
    if (cursor !== undefined) {
      const resumeKey = decodeKeyCursor(cursor);
      if (compareBytes(resumeKey, baseLo) > 0) {
        lo = resumeKey;
      }
    }
    if (hi !== null && compareBytes(lo, hi) >= 0) {
      return { items: [], nextCursor: null };
    }

    const items: NodeSnapshot[] = [];
    let lastKey: Uint8Array | null = null;
    let hasMore = false;

    for await (const { leaf, start, end } of scanV3Tree(
      this.storage,
      this.v3PageCache!,
      this.v3Snapshot!.nodes,
      V3_NODES_TREE_SPEC,
      lo,
      hi,
      options,
    )) {
      const remaining = limit - items.length;
      if (remaining === 0) {
        hasMore = true;
        break;
      }
      const available = end - start;
      if (available > remaining) {
        // Take exactly `remaining` entries and note that more exist
        const recs = leaf.nodeRecordsIn(start, start + remaining);
        for (const rec of recs) {
          items.push(ReadSession.clonePublicNode(rec.node));
          lastKey = rec.key;
        }
        hasMore = true;
        break;
      }
      const recs = leaf.nodeRecordsIn(start, end);
      for (const rec of recs) {
        items.push(ReadSession.clonePublicNode(rec.node));
        lastKey = rec.key;
      }
    }

    return {
      items,
      nextCursor: hasMore && lastKey !== null ? encodeKeyCursor(lastKey) : null,
    };
  }

  /**
   * Get the Zarr metadata for a node.
   *
   * @param path - Path to the node
   * @returns Parsed JSON metadata or null if node not found
   */
  getMetadata(path: string): unknown | null {
    const node = this.getNode(path);
    if (!node) return null;

    const json = new TextDecoder().decode(node.userData);
    return JSON.parse(json);
  }

  /**
   * Get the Zarr metadata for a node asynchronously.
   *
   * Supports all format versions including paged Icechunk v3 node trees.
   */
  async getMetadataAsync(
    path: string,
    options?: RequestOptions,
  ): Promise<unknown | null> {
    const raw = await this.getRawMetadataAsync(path, options);
    if (!raw) return null;
    return JSON.parse(new TextDecoder().decode(raw));
  }

  /**
   * Get raw user data (Zarr metadata bytes) for a node.
   *
   * @param path - Path to the node
   * @returns Raw metadata bytes or null if node not found
   */
  getRawMetadata(path: string): Uint8Array | null {
    const node = this.getNode(path);
    if (!node) return null;
    return node.userData;
  }

  /**
   * Get raw user data (Zarr metadata bytes) for a node asynchronously.
   *
   * Supports all format versions including paged Icechunk v3 node trees.
   */
  async getRawMetadataAsync(
    path: string,
    options?: RequestOptions,
  ): Promise<Uint8Array | null> {
    options?.signal?.throwIfAborted();
    if (!this.v3Snapshot) {
      return this.getRawMetadata(path);
    }
    const record = await this.findV3NodeRecord(path, options);
    return record ? record.node.userData : null;
  }

  /**
   * Read chunk data for an array.
   *
   * @param path - Path to the array
   * @param coords - Chunk coordinates (N-dimensional)
   * @param options - Optional request options (signal for cancellation)
   * @returns Chunk data bytes or null if not found
   */
  async getChunk(
    path: string,
    coords: number[],
    options?: ReadOptions,
  ): Promise<Uint8Array | null> {
    options?.signal?.throwIfAborted();
    const requestOptions = toRequestOptions(options);

    if (this.v3Snapshot) {
      const record = await this.findV3NodeRecord(path, requestOptions);
      if (!record || !record.arrayMeta) return null;
      const payload = await this.resolveV3ChunkPayload(
        record,
        coords,
        requestOptions,
      );
      if (!payload) return null;
      return this.fetchChunkPayload(payload, options);
    }

    const node = this.getNode(path);
    if (!node || node.nodeData.type !== "array") {
      return null;
    }

    // Find the manifest that contains this chunk
    const arrayData = node.nodeData;

    for (const manifestRef of arrayData.manifests) {
      // Check if this manifest covers the requested coordinates
      if (!this.coordsInExtents(coords, manifestRef.extents)) {
        continue;
      }

      // Load the manifest with signal
      const manifest = await this.loadManifest(
        manifestRef.objectId,
        requestOptions,
      );

      // Find the chunk reference
      const chunkRef = findChunkRef(manifest, node.id, coords);
      if (!chunkRef) continue;

      // Fetch the chunk data based on payload type with signal
      const payload = getChunkPayload(chunkRef);
      return this.fetchChunkPayload(payload, options);
    }

    return null;
  }

  /**
   * Read a byte range of chunk data for an array.
   *
   * Like getChunk, but fetches only the requested byte range from storage
   * instead of the full chunk. Used by IcechunkStore.getRange to support
   * zarrita's sharded array reads efficiently.
   *
   * @param path - Path to the array
   * @param coords - Chunk coordinates (N-dimensional)
   * @param range - Byte range within the chunk data
   * @param options - Optional request options (signal for cancellation)
   * @returns Chunk data bytes or null if not found
   */
  async getChunkRange(
    path: string,
    coords: number[],
    range: { offset: number; length: number } | { suffixLength: number },
    options?: ReadOptions,
  ): Promise<Uint8Array | null> {
    options?.signal?.throwIfAborted();
    const requestOptions = toRequestOptions(options);

    if (this.v3Snapshot) {
      const record = await this.findV3NodeRecord(path, requestOptions);
      if (!record || !record.arrayMeta) return null;
      const payload = await this.resolveV3ChunkPayload(
        record,
        coords,
        requestOptions,
      );
      if (!payload) return null;
      return this.fetchChunkPayloadRange(payload, range, options);
    }

    const node = this.getNode(path);
    if (!node || node.nodeData.type !== "array") {
      return null;
    }

    const arrayData = node.nodeData;

    for (const manifestRef of arrayData.manifests) {
      if (!this.coordsInExtents(coords, manifestRef.extents)) {
        continue;
      }

      const manifest = await this.loadManifest(
        manifestRef.objectId,
        requestOptions,
      );
      const chunkRef = findChunkRef(manifest, node.id, coords);
      if (!chunkRef) continue;

      const payload = getChunkPayload(chunkRef);
      return this.fetchChunkPayloadRange(payload, range, options);
    }

    return null;
  }

  /** Check if coordinates fall within extent ranges */
  private coordsInExtents(
    coords: number[],
    extents: Array<{ from: number; to: number }>,
  ): boolean {
    if (coords.length !== extents.length) return false;

    for (let i = 0; i < coords.length; i++) {
      const { from, to } = extents[i];
      if (coords[i] < from || coords[i] >= to) {
        return false;
      }
    }

    return true;
  }

  /** Fetch a byte range from a native repository chunk object. */
  private async fetchNativeRange(
    path: string,
    requestedStart: number,
    expectedSize: number,
    options?: ReadOptions,
  ): Promise<Uint8Array> {
    if (expectedSize === 0) {
      return new Uint8Array(0);
    }
    const requestedEnd = requestedStart + expectedSize;
    const store = await this.getNativeStore(options);
    let data: Uint8Array | undefined;
    try {
      data = await store.getRange(
        path,
        { offset: requestedStart, length: expectedSize },
        { signal: options?.signal },
      );
    } catch (err) {
      if (err instanceof NotFoundError) {
        throw new V3CorruptRepositoryError(
          `Missing referenced chunk object: ${path}`,
          path,
          err,
        );
      }
      throw err;
    }
    if (!data) {
      throw new V3CorruptRepositoryError(
        `Missing or empty referenced chunk object ${path} range ${requestedStart}-${requestedEnd - 1}`,
        path,
      );
    }
    if (data.length === expectedSize) return data;

    throw new Error(
      `Storage returned ${data.length} bytes for ${path} range ${requestedStart}-${requestedEnd - 1}; expected ${expectedSize} bytes`,
    );
  }

  /** Fetch chunk data based on payload type */
  private async fetchChunkPayload(
    payload: ChunkPayload,
    options?: ReadOptions,
  ): Promise<Uint8Array> {
    switch (payload.type) {
      case "inline":
        return payload.data;

      case "native": {
        const path = getChunkPath(encodeObjectId12(payload.chunkId));
        return this.fetchNativeRange(
          path,
          payload.offset,
          payload.length,
          options,
        );
      }

      case "native_v3": {
        const path = chunkPathV3(payload.writer, payload.seq);
        return this.fetchNativeRange(
          path,
          payload.offset,
          payload.length,
          options,
        );
      }

      case "virtual": {
        // Virtual chunks reference external URLs
        // Expand any vcc://name/path → absolute URL, then translate s3:// etc. → HTTPS
        const { url: absoluteLocation, container } =
          resolveVirtualChunkLocation(
            payload.location,
            this.virtualChunkContainers,
          );
        const httpUrl = translateToHttpUrl(absoluteLocation, {
          azureAccount: options?.azureAccount,
          s3: container?.s3,
        });

        const store = await this.getVirtualStoreForPayload(
          httpUrl,
          payload,
          options,
        );
        const data = await store.getRange(
          "/",
          { offset: payload.offset, length: payload.length },
          { signal: options?.signal },
        );
        if (!data) {
          throw new Error(
            `Failed to fetch virtual chunk from ${httpUrl}: empty response`,
          );
        }
        if (data.length !== payload.length) {
          throw new Error(
            `Virtual range response size mismatch for ${httpUrl}: expected ${payload.length} bytes, got ${data.length}`,
          );
        }
        return data;
      }
    }
  }

  /** Fetch a byte range of chunk data based on payload type */
  private async fetchChunkPayloadRange(
    payload: ChunkPayload,
    range: { offset: number; length: number } | { suffixLength: number },
    options?: ReadOptions,
  ): Promise<Uint8Array> {
    const payloadLength =
      payload.type === "inline" ? payload.data.length : payload.length;

    // Validate and normalize range strictly within [0, payloadLength] so a
    // range request can never read neighboring chunks in a shared chunk object.
    let rangeStart: number;
    let rangeEnd: number;

    if ("suffixLength" in range) {
      if (!Number.isSafeInteger(range.suffixLength) || range.suffixLength < 0) {
        throw new RangeError(
          `Invalid chunk suffixLength: ${range.suffixLength}`,
        );
      }
      rangeStart = Math.max(0, payloadLength - range.suffixLength);
      rangeEnd = payloadLength;
    } else {
      if (
        !Number.isSafeInteger(range.offset) ||
        range.offset < 0 ||
        !Number.isSafeInteger(range.length) ||
        range.length < 0
      ) {
        throw new RangeError(
          `Invalid chunk range: offset=${range.offset}, length=${range.length}`,
        );
      }
      if (
        range.offset > payloadLength ||
        range.length > payloadLength - range.offset
      ) {
        throw new RangeError(
          `Chunk range [${range.offset}, ${range.offset + range.length}) exceeds chunk length ${payloadLength}`,
        );
      }
      rangeStart = range.offset;
      rangeEnd = range.offset + range.length;
    }

    const expectedSize = rangeEnd - rangeStart;
    if (expectedSize === 0) {
      return new Uint8Array(0);
    }

    switch (payload.type) {
      case "inline":
        return payload.data.slice(rangeStart, rangeEnd);

      case "native": {
        const absoluteStart = checkedAbsoluteOffset(
          payload.offset,
          rangeStart,
          expectedSize,
        );
        const path = getChunkPath(encodeObjectId12(payload.chunkId));
        return this.fetchNativeRange(
          path,
          absoluteStart,
          expectedSize,
          options,
        );
      }

      case "native_v3": {
        const absoluteStart = checkedAbsoluteOffset(
          payload.offset,
          rangeStart,
          expectedSize,
        );
        const path = chunkPathV3(payload.writer, payload.seq);
        return this.fetchNativeRange(
          path,
          absoluteStart,
          expectedSize,
          options,
        );
      }

      case "virtual": {
        const absoluteStart = checkedAbsoluteOffset(
          payload.offset,
          rangeStart,
          expectedSize,
        );

        const { url: absoluteLocation, container } =
          resolveVirtualChunkLocation(
            payload.location,
            this.virtualChunkContainers,
          );
        const httpUrl = translateToHttpUrl(absoluteLocation, {
          azureAccount: options?.azureAccount,
          s3: container?.s3,
        });

        const store = await this.getVirtualStoreForPayload(
          httpUrl,
          payload,
          options,
        );
        const data = await store.getRange(
          "/",
          { offset: absoluteStart, length: expectedSize },
          { signal: options?.signal },
        );
        if (!data) {
          throw new Error(
            `Failed to fetch virtual chunk from ${httpUrl}: empty response`,
          );
        }
        if (data.length !== expectedSize) {
          throw new Error(
            `Virtual range response size mismatch for ${httpUrl}: expected ${expectedSize} bytes, got ${data.length}`,
          );
        }
        return data;
      }
    }
  }

  /** Binary search for a node by path */
  private binarySearchNode(path: string): NodeSnapshot | null {
    const nodes = this.snapshot!.nodes;
    let low = 0;
    let high = nodes.length - 1;

    while (low <= high) {
      const mid = Math.floor((low + high) / 2);
      const cmp = compareUtf8Bytes(nodes[mid].path, path);

      if (cmp === 0) {
        return nodes[mid];
      } else if (cmp < 0) {
        low = mid + 1;
      } else {
        high = mid - 1;
      }
    }

    return null;
  }
}

/** UTF-8 encoder for byte comparisons */
const utf8Encoder = new TextEncoder();

function toRequestOptions(options?: ReadOptions): RequestOptions | undefined {
  if (!options) return undefined;
  return {
    ...(options.signal && { signal: options.signal }),
    ...(options.fetchClient && { fetchClient: options.fetchClient }),
    ...(options.validateChecksums !== undefined && {
      validateChecksums: options.validateChecksums,
    }),
    ...(options.azureAccount !== undefined && {
      azureAccount: options.azureAccount,
    }),
  };
}

/**
 * Compare two strings by UTF-8 byte order to match Rust's str::cmp.
 *
 * JavaScript's native string comparison uses UTF-16 code units, which differs
 * from UTF-8 byte order for characters outside the Basic Multilingual Plane
 * (code points > 0xFFFF, like emoji).
 */
function compareUtf8Bytes(a: string, b: string): number {
  const bytesA = utf8Encoder.encode(a);
  const bytesB = utf8Encoder.encode(b);

  const minLen = Math.min(bytesA.length, bytesB.length);
  for (let i = 0; i < minLen; i++) {
    if (bytesA[i] !== bytesB[i]) {
      return bytesA[i] - bytesB[i];
    }
  }

  return bytesA.length - bytesB.length;
}

/** URL scheme for relative Virtual Chunk Container references. */
const VCC_SCHEME = "vcc://";

/**
 * Resolve a virtual chunk location to an absolute URL and its matching
 * container. `vcc://name/...` references resolve by container name; absolute
 * locations match the container whose `urlPrefix` is a prefix (the list is
 * pre-sorted longest-first, so the most specific wins). The matched
 * container's S3 store config drives endpoint/region selection in
 * `translateToHttpUrl`.
 *
 * Pass-through with no container when the location isn't `vcc://` and no
 * prefix matches, or when there are no containers at all (e.g. a `ReadSession`
 * built without a `Repository`, where a caller's `fetchClient` resolves
 * `vcc://` itself).
 *
 * Persisted configs may carry legacy prefixes without a trailing slash;
 * normalize before joining so `vcc://name/path` resolves under the container
 * root rather than against the last prefix segment.
 *
 * @throws Error when a `vcc://` URL is malformed, or names an unknown
 *   container despite a populated container list.
 */
export function resolveVirtualChunkLocation(
  location: string,
  containers: VirtualChunkContainer[],
): { url: string; container?: VirtualChunkContainer } {
  if (location.startsWith(VCC_SCHEME)) {
    const rest = location.slice(VCC_SCHEME.length);
    const slash = rest.indexOf("/");
    if (slash === -1) {
      throw new Error(
        `Invalid vcc:// URL "${location}": missing "/" after container name`,
      );
    }
    const name = rest.slice(0, slash);
    const relativePath = rest.slice(slash + 1);
    const container = containers.find((c) => c.name === name);
    if (!container) {
      if (containers.length === 0) return { url: location };
      throw new Error(
        `Unknown virtual chunk container "${name}" referenced by ${location}`,
      );
    }
    return {
      url: ensureTrailingSlash(container.urlPrefix) + relativePath,
      container,
    };
  }

  // Match on a normalized (trailing-slash) prefix so a legacy prefix like
  // `s3://bucket` can't claim a sibling such as `s3://bucket2/key`.
  const container = containers.find((c) =>
    location.startsWith(ensureTrailingSlash(c.urlPrefix)),
  );
  return { url: location, container };
}

/** Append a trailing `/` if absent, so prefix matches respect a path boundary. */
function ensureTrailingSlash(prefix: string): string {
  return prefix.endsWith("/") ? prefix : `${prefix}/`;
}

/**
 * Build an HTTPS URL for an `s3://bucket/key` location, honoring the
 * container's S3 store config (mirrors how Rust builds the request):
 *
 * - `endpointUrl` (S3-compatible / Tigris) overrides the host, path-style.
 * - dotted bucket names force path-style — virtual-hosted breaks TLS cert
 *   validation; `forcePathStyle` forces it for any bucket.
 * - `region`, when known, targets the regional endpoint directly. This is
 *   required for browser reads of dotted buckets: the global endpoint's
 *   region redirect carries no CORS headers, so the browser can't follow it.
 *   Without a region we use the global endpoint and `makeUrlStore` resolves
 *   the redirect at fetch time (works server-side only).
 */
function buildS3HttpUrl(
  bucket: string,
  key: string,
  s3?: S3ContainerConfig,
): string {
  if (s3?.endpointUrl) {
    const base = s3.endpointUrl.replace(/\/+$/, "");
    return `${base}/${bucket}/${key}`;
  }
  const region = s3?.region;
  const pathStyle = s3?.forcePathStyle === true || bucket.includes(".");
  if (pathStyle) {
    const host = region
      ? `s3.${region}.${awsEndpointSuffix(region)}`
      : "s3.amazonaws.com";
    return `https://${host}/${bucket}/${key}`;
  }
  const host = region
    ? `${bucket}.s3.${region}.${awsEndpointSuffix(region)}`
    : `${bucket}.s3.amazonaws.com`;
  return `https://${host}/${key}`;
}

/**
 * AWS partition endpoint suffix for an S3 region. China (`cn-*`) uses
 * `amazonaws.com.cn`; GovCloud uses the commercial suffix, and ISO partitions
 * are air-gapped (not web-reachable), so the commercial suffix covers them.
 */
function awsEndpointSuffix(region: string): string {
  return region.startsWith("cn-") ? "amazonaws.com.cn" : "amazonaws.com";
}

/**
 * Translate cloud storage URLs to HTTP(S) endpoints for public buckets.
 *
 * Supports:
 * - s3://bucket/key → https://bucket.s3.amazonaws.com/key (or path-style for dotted buckets)
 * - gs://bucket/key or gcs://bucket/key → https://storage.googleapis.com/bucket/key
 * - az://container/path or azure://container/path → https://{azureAccount}.blob.core.windows.net/container/path
 * - abfs://container@account.dfs.core.windows.net/path → https://account.blob.core.windows.net/container/path
 * - http(s):// URLs pass through unchanged
 *
 * Azure az:// and azure:// URLs follow the Rust convention where the host is
 * the container name (not the account). The account must be supplied separately
 * via the azureAccount parameter.
 *
 * Note: S3 addressing follows the container's store config (region, endpoint,
 * path-style); see `buildS3HttpUrl`. When no region is known, dotted-name
 * buckets use the global path-style endpoint, whose region redirect
 * `makeUrlStore` resolves at fetch time (server only).
 */
function translateToHttpUrl(
  url: string,
  options?: { azureAccount?: string; s3?: S3ContainerConfig },
): string {
  const azureAccount = options?.azureAccount;
  // S3: addressing is driven by the container's S3 store config — see
  // buildS3HttpUrl for the virtual-hosted vs path-style and region rules.
  if (url.startsWith("s3://")) {
    const rest = url.slice(5); // Remove 's3://'
    const slashIndex = rest.indexOf("/");
    const bucket = slashIndex === -1 ? rest : rest.slice(0, slashIndex);
    const key = slashIndex === -1 ? "" : rest.slice(slashIndex + 1);
    return buildS3HttpUrl(bucket, key, options?.s3);
  }

  // GCS: gs://bucket/key or gcs://bucket/key → https://storage.googleapis.com/bucket/key
  if (url.startsWith("gs://") || url.startsWith("gcs://")) {
    const prefixLen = url.startsWith("gs://") ? 5 : 6;
    const rest = url.slice(prefixLen);
    return `https://storage.googleapis.com/${rest}`;
  }

  // Azure: az://container/path or azure://container/path
  // → https://{azureAccount}.blob.core.windows.net/container/path
  // Matches Rust convention: container is in the host position, account from config.
  if (url.startsWith("az://") || url.startsWith("azure://")) {
    if (!azureAccount) {
      throw new Error(
        `Cannot translate Azure URL "${url}": azureAccount option is required. ` +
          `az:// and azure:// URLs encode only the container name; ` +
          `pass azureAccount in store options to supply the storage account.`,
      );
    }
    const prefixLen = url.startsWith("az://") ? 5 : 8;
    const rest = url.slice(prefixLen);
    const firstSlash = rest.indexOf("/");
    if (firstSlash === -1) {
      // Just container, no path
      return `https://${azureAccount}.blob.core.windows.net/${rest}`;
    }
    const container = rest.slice(0, firstSlash);
    const path = rest.slice(firstSlash + 1);
    return `https://${azureAccount}.blob.core.windows.net/${container}/${path}`;
  }

  // ABFS: abfs://container@account.dfs.core.windows.net/path
  // → https://account.blob.core.windows.net/container/path
  if (url.startsWith("abfs://")) {
    const rest = url.slice(7); // Remove 'abfs://'
    const atIndex = rest.indexOf("@");
    if (atIndex !== -1) {
      const container = rest.slice(0, atIndex);
      const hostAndPath = rest.slice(atIndex + 1);
      // Extract account from account.dfs.core.windows.net/path
      const firstSlash = hostAndPath.indexOf("/");
      const host =
        firstSlash === -1 ? hostAndPath : hostAndPath.slice(0, firstSlash);
      const path = firstSlash === -1 ? "" : hostAndPath.slice(firstSlash + 1);
      // Extract account name from host (account.dfs.core.windows.net)
      const dotIndex = host.indexOf(".");
      const account = dotIndex === -1 ? host : host.slice(0, dotIndex);
      const suffix = path ? `${container}/${path}` : container;
      return `https://${account}.blob.core.windows.net/${suffix}`;
    }
  }

  // Already HTTP(S) or unsupported scheme - pass through
  return url;
}

const DEFAULT_PAGE_LIMIT = 1000;
const cursorDecoder = new TextDecoder("utf-8", { fatal: true });

function checkedAbsoluteOffset(
  payloadOffset: number,
  rangeStart: number,
  expectedSize: number,
): number {
  const start = payloadOffset + rangeStart;
  if (
    !Number.isSafeInteger(start) ||
    !Number.isSafeInteger(start + expectedSize)
  ) {
    throw new RangeError(
      `Chunk absolute byte range [${start}, ${start + expectedSize}) exceeds Number.MAX_SAFE_INTEGER`,
    );
  }
  return start;
}

function validatePageLimit(limit: number | undefined): number {
  if (limit === undefined) return DEFAULT_PAGE_LIMIT;
  if (!Number.isInteger(limit) || limit < 1) {
    throw new RangeError(
      `Invalid pagination limit: ${limit} (must be a positive integer)`,
    );
  }
  return limit;
}

function bytesToHex(bytes: Uint8Array): string {
  let out = "";
  for (let i = 0; i < bytes.length; i++) {
    out += bytes[i]!.toString(16).padStart(2, "0");
  }
  return out;
}

function hexToBytes(hex: string): Uint8Array {
  if (hex.length % 2 !== 0 || !/^[0-9a-f]*$/.test(hex)) {
    throw new Error("Invalid pagination cursor");
  }
  const out = new Uint8Array(hex.length / 2);
  for (let i = 0; i < out.length; i++) {
    out[i] = parseInt(hex.slice(2 * i, 2 * i + 2), 16);
  }
  return out;
}

function encodeKeyCursor(lastKey: Uint8Array): string {
  // Append 0x00 to produce the smallest byte string strictly greater than lastKey
  const next = new Uint8Array(lastKey.length + 1);
  next.set(lastKey, 0);
  next[lastKey.length] = 0;
  return `k:${bytesToHex(next)}`;
}

function decodeKeyCursor(cursor: string): Uint8Array {
  if (!cursor.startsWith("k:")) {
    throw new Error("Invalid pagination cursor");
  }
  return hexToBytes(cursor.slice(2));
}

function encodeStringCursor(path: string): string {
  return `p:${bytesToHex(utf8Encoder.encode(path))}`;
}

function decodeStringCursor(cursor: string): string {
  if (!cursor.startsWith("p:")) {
    throw new Error("Invalid pagination cursor");
  }
  return cursorDecoder.decode(hexToBytes(cursor.slice(2)));
}
