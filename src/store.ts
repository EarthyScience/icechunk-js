/**
 * IcechunkStore - zarrita-compatible store adapter.
 *
 * Implements zarrita's AsyncReadable interface to allow using
 * zarrita for array operations on icechunk repositories.
 */

import { Repository } from "./reader/repository.js";
import {
  ReadSession,
  type PaginatedListOptions,
  type PaginatedNodesOptions,
  type PaginatedResult,
} from "./reader/session.js";
import { HttpStorage } from "./storage/http-storage.js";
import type { Storage, FetchClient } from "./storage/storage.js";
import { NotFoundError } from "./storage/storage.js";
import type { NodeSnapshot } from "./format/flatbuffers/types.js";
import type {
  IndexListing,
  IndexQueryExpr,
  IndexQueryOptions,
  IndexQueryResult,
} from "./format/v3/index.js";
import {
  createRangeCoalescer,
  isRangeCoalescer,
  type RangeCoalescer,
  type RangeCoalesceOptions,
  type RangeCoalescingFn,
} from "./reader/range-coalescer.js";

/**
 * zarrita's AbsolutePath type - paths must start with "/"
 */
export type AbsolutePath<Rest extends string = string> = `/${Rest}`;

/**
 * zarrita's RangeQuery type for partial reads
 */
export type RangeQuery =
  | { offset: number; length: number }
  | { suffixLength: number };

/**
 * zarrita's AsyncReadable interface
 */
export interface AsyncReadable<Options = unknown> {
  get(key: AbsolutePath, opts?: Options): Promise<Uint8Array | undefined>;
  getRange?(
    key: AbsolutePath,
    range: RangeQuery,
    opts?: Options,
  ): Promise<Uint8Array | undefined>;
}

/** Options for IcechunkStore */
export interface IcechunkStoreOptions {
  /** Branch name to checkout (default: "main") */
  branch?: string;

  /** Tag name to checkout (mutually exclusive with branch) */
  tag?: string;

  /** Specific snapshot ID to checkout (Base32 string) */
  snapshot?: string;

  /** AbortSignal for cancelling initialization */
  signal?: AbortSignal;

  /** Format version hint to skip auto-detection. 'v1' skips /repo and v3 catalog requests. */
  formatVersion?: "v1" | "v2" | "v3";

  /**
   * Pluggable HTTP client for virtual chunk fetching.
   *
   * Use this to:
   * - Generate pre-signed S3 URLs
   * - Add authentication headers
   * - Route through a proxy
   */
  fetchClient?: FetchClient;

  /**
   * Maximum number of manifests to keep in the LRU cache (default: 100).
   *
   * This bounds the *number* of cached manifests, not their total bytes. Each
   * entry retains a whole decompressed manifest shard — hundreds of MB for
   * fine-level virtual stores — so a single oversized shard, or a few held at
   * once, can still dominate memory. Lower this when reading stores with very
   * large manifests.
   */
  maxManifestCacheSize?: number;

  /**
   * Maximum number of decoded Icechunk 3 B-tree pages to keep in the LRU cache
   * (default: 256). Increase this when browsing wide multi-array collections.
   */
  v3PageCacheSize?: number;

  /**
   * Range coalescing for chunk reads. On by default: reads issued in the
   * same microtask turn for nearby byte ranges of one backing object (a
   * virtual-chunk file or a native chunk object) are merged into one Range
   * request and sliced apart on return. Pass options to tune the gap, request
   * size, waste bound and batching window, or `false` to issue one request
   * per chunk.
   *
   * Each `IcechunkStore.open` call builds its own coalescer, so stores opened
   * separately from one `ReadSession` batch separately and each adds its own
   * entries to the session's bounded cache of wrapped stores; derive
   * sub-stores with `resolve()` to share one. Ignored when
   * `withRangeCoalescing` is set.
   */
  coalesce?: RangeCoalesceOptions | false;

  /**
   * Custom range-coalescing wrapper for chunk payload reads, replacing the
   * built-in one — for example `zarrita.withRangeCoalescing` (zarrita >= 0.7).
   * Note that zarrita's wrapper merges abort signals with `AbortSignal.any`:
   * aborting one read in a merged batch may reject the others.
   */
  withRangeCoalescing?: RangeCoalescingFn;

  /**
   * Send If-Match / If-Unmodified-Since headers on virtual chunk requests.
   *
   * Defaults to false because these headers trigger CORS preflight in browsers.
   */
  validateChecksums?: boolean;

  /**
   * Azure storage account name for translating az:// and azure:// URLs.
   *
   * Required when virtual chunks reference az:// or azure:// URLs.
   * Not needed for abfs:// URLs which embed the account in the host.
   */
  azureAccount?: string;
}

/**
 * IcechunkStore - zarrita-compatible store for icechunk repositories.
 *
 * This store implements zarrita's AsyncReadable interface, allowing you
 * to use zarrita's array operations on icechunk data.
 *
 * @example
 * ```typescript
 * import { IcechunkStore } from 'icechunk-js';
 * import { open, get } from 'zarrita';
 *
 * const store = await IcechunkStore.open('https://bucket.s3.amazonaws.com/repo');
 * const array = await open(store.resolve('/temperature'), { kind: 'array' });
 * const data = await get(array, [0, 0, null]);
 * ```
 */
export class IcechunkStore implements AsyncReadable {
  /** The underlying read session. Exposed for advanced usage. */
  readonly session: ReadSession;
  private fetchClient?: FetchClient;
  private validateChecksums: boolean;
  private azureAccount?: string;
  private withRangeCoalescing?: RangeCoalescingFn;
  private basePath: string = "";

  private constructor(
    session: ReadSession,
    fetchClient?: FetchClient,
    validateChecksums?: boolean,
    azureAccount?: string,
    withRangeCoalescing?: RangeCoalescingFn,
  ) {
    if (!(session instanceof ReadSession)) {
      throw new Error(
        "IcechunkStore constructor is private. Use IcechunkStore.open() instead.",
      );
    }
    this.session = session;
    this.fetchClient = fetchClient;
    this.validateChecksums = validateChecksums ?? false;
    this.azureAccount = azureAccount;
    this.withRangeCoalescing = withRangeCoalescing;
  }

  /**
   * Open an IcechunkStore from a URL.
   *
   * @param url - URL to the icechunk repository
   * @param options - Store options (branch, tag, or snapshot to checkout)
   */
  static async open(
    url: string,
    options?: IcechunkStoreOptions,
  ): Promise<IcechunkStore>;

  /**
   * Open an IcechunkStore from an existing ReadSession.
   *
   * @param session - Existing ReadSession
   * @param options - Store options for virtual chunk reads
   */
  static async open(
    session: ReadSession,
    options?: Pick<
      IcechunkStoreOptions,
      | "fetchClient"
      | "validateChecksums"
      | "azureAccount"
      | "coalesce"
      | "withRangeCoalescing"
    >,
  ): Promise<IcechunkStore>;

  /**
   * Open an IcechunkStore from a custom Storage backend.
   *
   * @param storage - Custom Storage implementation
   * @param options - Store options (branch, tag, or snapshot to checkout)
   */
  static async open(
    storage: Storage,
    options?: IcechunkStoreOptions,
  ): Promise<IcechunkStore>;

  static async open(
    arg: string | ReadSession | Storage,
    options: IcechunkStoreOptions = {},
  ): Promise<IcechunkStore> {
    const withRangeCoalescing = resolveRangeCoalescing(options);
    if (arg instanceof ReadSession) {
      return new IcechunkStore(
        arg,
        options.fetchClient,
        options.validateChecksums,
        options.azureAccount,
        withRangeCoalescing,
      );
    }

    const storage = typeof arg === "string" ? new HttpStorage(arg) : arg;
    const requestOptions = options.signal
      ? { signal: options.signal }
      : undefined;
    const repo = await Repository.open(
      {
        storage,
        formatVersion: options.formatVersion,
        v3PageCacheSize: options.v3PageCacheSize,
      },
      requestOptions,
    );

    // Build session options: merge request options with cache size
    const sessionOptions = {
      ...requestOptions,
      maxManifestCacheSize: options.maxManifestCacheSize,
    };

    let session: ReadSession;
    if (options.snapshot) {
      session = await repo.checkoutSnapshot(options.snapshot, sessionOptions);
    } else if (options.tag) {
      session = await repo.checkoutTag(options.tag, sessionOptions);
    } else {
      session = await repo.checkoutBranch(
        options.branch ?? "main",
        sessionOptions,
      );
    }

    return new IcechunkStore(
      session,
      options.fetchClient,
      options.validateChecksums,
      options.azureAccount,
      withRangeCoalescing,
    );
  }

  /**
   * The built-in range coalescer this store reads chunks through, with its
   * counters (`stats`: requests issued, bytes fetched and discarded, ...).
   * `undefined` when coalescing is off or a custom wrapper was supplied.
   */
  get rangeCoalescer(): RangeCoalescer | undefined {
    return isRangeCoalescer(this.withRangeCoalescing)
      ? this.withRangeCoalescing
      : undefined;
  }

  /**
   * Get data for a zarr key.
   *
   * zarrita calls this method with keys like:
   * - "/zarr.json" - root metadata
   * - "/array/zarr.json" - array metadata
   * - "/array/c/0/1/2" - chunk at coords [0, 1, 2]
   *
   * @param key - Absolute path (must start with "/")
   * @param opts - Optional request options (supports AbortSignal for cancellation)
   * @returns Data bytes or undefined if not found
   */
  async get(
    key: AbsolutePath,
    opts?: { signal?: AbortSignal },
  ): Promise<Uint8Array | undefined> {
    opts?.signal?.throwIfAborted();

    const parsed = parseZarrKey(key);
    const resolvedPath = this.resolvePath(parsed.path);

    try {
      if (parsed.type === "metadata") {
        const data =
          typeof this.session.getRawMetadataAsync === "function"
            ? await this.session.getRawMetadataAsync(resolvedPath, opts)
            : this.session.getRawMetadata(resolvedPath);
        return data ?? undefined;
      }

      const chunk = await this.session.getChunk(resolvedPath, parsed.coords, {
        signal: opts?.signal,
        ...(this.fetchClient && { fetchClient: this.fetchClient }),
        validateChecksums: this.validateChecksums,
        azureAccount: this.azureAccount,
        ...(this.withRangeCoalescing && {
          withRangeCoalescing: this.withRangeCoalescing,
        }),
      });
      return chunk ?? undefined;
    } catch (err) {
      // Only treat "chunk legitimately absent" as undefined. Propagate
      // everything else — swallowing aborts/network errors here causes
      // zarrita's Array.getChunk to return a fillValue chunk, which
      // downstream consumers cache as valid data (e.g. zarr-layer commits
      // it to region.data, producing permanent blank regions even after
      // repainting).
      if (err instanceof NotFoundError) return undefined;
      throw err;
    }
  }

  /**
   * Get partial data for a zarr key.
   *
   * Required by zarrita for sharded arrays. zarrita uses this to read the
   * shard index (via suffixLength) and extract individual inner chunks
   * (via offset/length) from shard data.
   *
   * @param key - Absolute path
   * @param range - Byte range to fetch
   * @param opts - Optional request options (supports AbortSignal for cancellation)
   * @returns Data bytes or undefined if not found
   */
  async getRange(
    key: AbsolutePath,
    range: RangeQuery,
    opts?: { signal?: AbortSignal },
  ): Promise<Uint8Array | undefined> {
    opts?.signal?.throwIfAborted();

    const parsed = parseZarrKey(key);
    const resolvedPath = this.resolvePath(parsed.path);

    try {
      if (parsed.type === "chunk") {
        // Use targeted byte-range read through the session
        const data = await this.session.getChunkRange(
          resolvedPath,
          parsed.coords,
          range,
          {
            signal: opts?.signal,
            ...(this.fetchClient && { fetchClient: this.fetchClient }),
            validateChecksums: this.validateChecksums,
            azureAccount: this.azureAccount,
            ...(this.withRangeCoalescing && {
              withRangeCoalescing: this.withRangeCoalescing,
            }),
          },
        );
        return data ?? undefined;
      }

      // For metadata keys, fetch full data and slice
      const data =
        typeof this.session.getRawMetadataAsync === "function"
          ? await this.session.getRawMetadataAsync(resolvedPath, opts)
          : this.session.getRawMetadata(resolvedPath);
      if (!data) return undefined;

      if ("suffixLength" in range) {
        return data.slice(-range.suffixLength);
      }
      return data.slice(range.offset, range.offset + range.length);
    } catch (err) {
      // Same rationale as `get()`: don't swallow aborts or real errors,
      // or zarrita will silently fall back to a fillValue chunk and
      // consumers will cache that garbage as valid data.
      if (err instanceof NotFoundError) return undefined;
      throw err;
    }
  }

  /** Prepend basePath to a parsed path. */
  private resolvePath(path: string): string {
    if (!this.basePath) return path;
    // path is "/" for root or "/group/array" for nested
    if (path === "/") return `/${this.basePath}`;
    return `/${this.basePath}${path}`;
  }

  /**
   * Create a store scoped to a subpath.
   *
   * The returned store shares the same session (and manifest cache)
   * but prepends `path` to all key lookups. This matches zarrita's
   * `root(store).resolve(path)` pattern.
   *
   * @param path - Subpath to scope to (e.g., "group/array")
   * @returns A new IcechunkStore scoped to the subpath
   */
  resolve(path: string): IcechunkStore {
    const scoped = new IcechunkStore(
      this.session,
      this.fetchClient,
      this.validateChecksums,
      this.azureAccount,
      this.withRangeCoalescing,
    );
    const cleanPath = path.replace(/^\/+|\/+$/g, "");
    scoped.basePath = this.basePath
      ? `${this.basePath}/${cleanPath}`
      : cleanPath;
    return scoped;
  }

  /** Resolve an optional group path for `listChildren*` relative to `basePath`. */
  private resolveGroupPath(parentPath?: string): string {
    if (parentPath == null) {
      return this.basePath ? `/${this.basePath}` : "/";
    }
    if (this.basePath) {
      return (
        `/${this.basePath}/${parentPath.replace(/^\//, "")}`
          .replace(/\/+/g, "/")
          .replace(/\/+$/, "") || "/"
      );
    }
    return (
      (parentPath.startsWith("/") ? parentPath : `/${parentPath}`).replace(
        /\/+$/,
        "",
      ) || "/"
    );
  }

  /**
   * List direct children of a group by name.
   *
   * @param parentPath - Path to the parent group (use "/" for root).
   *                     When omitted, uses the store's base path (or root).
   * @returns Array of child names (e.g., ["temperature", "precipitation"])
   */
  listChildren(parentPath?: string): string[] {
    const nodes = this.session.listChildren(this.resolveGroupPath(parentPath));
    return nodes.map((node) => {
      // Extract the last path segment as the child name
      const segments = node.path.split("/");
      return segments[segments.length - 1];
    });
  }

  /**
   * List direct children of a group by name asynchronously.
   *
   * Supports all format versions including paged Icechunk v3 node trees.
   */
  async listChildrenAsync(
    parentPath?: string,
    opts?: { signal?: AbortSignal },
  ): Promise<string[]> {
    const nodes = await this.session.listChildrenAsync(
      this.resolveGroupPath(parentPath),
      opts,
    );
    return nodes.map((node) => {
      const segments = node.path.split("/");
      return segments[segments.length - 1];
    });
  }

  /**
   * Paginated listing of direct child names in a group.
   *
   * Ideal for huge Icechunk 3 collections where a single group holds millions
   * of arrays/scenes. Resuming from `cursor` seeks in O(height).
   */
  async listChildrenPaginated(
    parentPath?: string,
    opts?: PaginatedListOptions,
  ): Promise<PaginatedResult<string>> {
    const page = await this.session.listChildrenPaginated(
      this.resolveGroupPath(parentPath),
      opts,
    );
    return {
      items: page.items.map((node) => {
        const segments = node.path.split("/");
        return segments[segments.length - 1]!;
      }),
      nextCursor: page.nextCursor,
    };
  }

  /**
   * Total number of nodes (groups and arrays) in the snapshot.
   *
   * Zero I/O on all format versions (including paged Icechunk 3 snapshots).
   */
  nodeCount(): number {
    return this.session.nodeCount();
  }

  /**
   * List all nodes in the snapshot.
   *
   * @returns Array of all nodes
   */
  listNodes(): NodeSnapshot[] {
    return this.session.listNodes();
  }

  /**
   * List all nodes in the snapshot asynchronously.
   *
   * Supports all format versions including paged Icechunk v3 node trees.
   */
  listNodesAsync(opts?: { signal?: AbortSignal }): Promise<NodeSnapshot[]> {
    return this.session.listNodesAsync(opts);
  }

  /** Resolve a node/group path relative to this store's `basePath` scope. */
  private resolveScopedPath(path: string): string {
    return (
      (this.basePath
        ? `/${this.basePath}/${path.replace(/^\//, "")}`.replace(/\/+/g, "/")
        : path
      ).replace(/\/+$/, "") || "/"
    );
  }

  /**
   * Paginated listing of nodes across the snapshot (optionally scoped to `prefix`).
   * Note: like `listNodes()`, this operates on the full snapshot unless `prefix` is given.
   */
  listNodesPaginated(
    opts?: PaginatedNodesOptions,
  ): Promise<PaginatedResult<NodeSnapshot>> {
    return this.session.listNodesPaginated(opts);
  }

  /**
   * Batch lookup of multiple node paths in one B-tree traversal.
   * Paths are resolved relative to this store's scope (`resolve()`).
   */
  getNodesAsync(
    paths: readonly string[],
    opts?: { signal?: AbortSignal },
  ): Promise<Array<NodeSnapshot | null>> {
    return this.session.getNodesAsync(
      paths.map((p) => this.resolveScopedPath(p)),
      opts,
    );
  }

  /**
   * List Icechunk 3 secondary indexes defined on this snapshot.
   * Returns an empty array for Icechunk 1/2 repositories.
   */
  listIndexes(): IndexListing[] {
    return this.session.listIndexes();
  }

  /**
   * Query Icechunk 3 secondary B-tree indexes across the snapshot
   * (`eq`, `range`, `missing`, `and`, `or`).
   */
  query(
    expr: IndexQueryExpr,
    opts?: IndexQueryOptions,
  ): Promise<IndexQueryResult> {
    return this.session.query(expr, opts);
  }

  /**
   * Get a node by path.
   *
   * @param path - Absolute path (e.g., "/array" or "/group/nested")
   * @returns NodeSnapshot or null if not found
   */
  getNode(path: string): NodeSnapshot | null {
    return this.session.getNode(this.resolveScopedPath(path));
  }

  /**
   * Get a node by path asynchronously.
   *
   * Supports all format versions including paged Icechunk v3 node trees.
   */
  getNodeAsync(
    path: string,
    opts?: { signal?: AbortSignal },
  ): Promise<NodeSnapshot | null> {
    return this.session.getNodeAsync(this.resolveScopedPath(path), opts);
  }

  /**
   * Get parsed Zarr metadata for a node.
   *
   * @param path - Path to the node
   * @returns Parsed JSON metadata or null if node not found
   */
  getMetadata(path: string): unknown | null {
    return this.session.getMetadata(this.resolveScopedPath(path));
  }

  /**
   * Get parsed Zarr metadata for a node asynchronously.
   *
   * Supports all format versions including paged Icechunk v3 node trees.
   */
  getMetadataAsync(
    path: string,
    opts?: { signal?: AbortSignal },
  ): Promise<unknown | null> {
    return this.session.getMetadataAsync(this.resolveScopedPath(path), opts);
  }
}

/** Pick the chunk-read coalescer for the options given to `open`. */
function resolveRangeCoalescing(
  options: Pick<IcechunkStoreOptions, "coalesce" | "withRangeCoalescing">,
): RangeCoalescingFn | undefined {
  if (options.withRangeCoalescing) return options.withRangeCoalescing;
  if (options.coalesce === false) return undefined;
  return createRangeCoalescer(options.coalesce);
}

/** Parsed zarr key */
type ParsedKey =
  | { type: "metadata"; path: string }
  | { type: "chunk"; path: string; coords: number[] };

/**
 * Parse a zarr key into its components.
 *
 * Keys follow the pattern:
 * - "/zarr.json" → root metadata
 * - "/path/to/node/zarr.json" → node metadata
 * - "/path/to/array/c/0/1/2" → chunk at coords [0, 1, 2]
 */
function parseZarrKey(key: AbsolutePath): ParsedKey {
  // Remove leading slash for easier parsing
  const path = key.slice(1);

  // Root metadata
  if (path === "zarr.json") {
    return { type: "metadata", path: "/" };
  }

  // Node metadata
  if (path.endsWith("/zarr.json")) {
    const nodePath = "/" + path.slice(0, -"/zarr.json".length);
    return { type: "metadata", path: nodePath };
  }

  // Chunk key: "path/to/array/c/0/1/2" or "c/0/1/2" for root arrays
  const chunkMatch = path.match(/^(?:(.*)\/)?c(?:\/(.*))?$/);
  if (chunkMatch) {
    const arrayPath = chunkMatch[1] ? "/" + chunkMatch[1] : "/";
    const coordsStr = chunkMatch[2] ?? "";
    const coords = coordsStr ? coordsStr.split("/").map(Number) : [];
    return { type: "chunk", path: arrayPath, coords };
  }

  // Default to metadata
  return { type: "metadata", path: "/" + path };
}
