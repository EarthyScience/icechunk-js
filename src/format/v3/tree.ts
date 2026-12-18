/**
 * Lazy B-tree reader for Icechunk 3 trees (`icechunk/src/ic3/tree.rs`).
 *
 * Supports point lookups (`findInV3Tree`), batched sorted probes (`findManyInV3Tree`),
 * exact O(height) rank counts (`countInV3Tree`), zero-I/O root estimates (`rootEstimateV3Tree`),
 * and bounded-prefetch range scans (`scanV3Tree`) across embedded (height 0) and
 * paged (height > 0) trees.
 */

import { LRUCache } from "../../cache/lru.js";
import { singleFlight, type SingleFlight } from "../../cache/single-flight.js";
import {
  NotFoundError,
  type RequestOptions,
  type Storage,
} from "../../storage/storage.js";
import { PATHS } from "../constants.js";
import { FileType } from "../header.js";
import { encodeObjectId12 } from "../object-id.js";
import { fanoutPath } from "./ids.js";
import {
  V3InternalPage,
  parseV3PageObject,
  type V3LeafPage,
  type V3Page,
  type V3TreeRoot,
} from "./page.js";
import { compareBytes } from "./varint.js";

/** Default maximum number of decoded v3 pages kept in a page cache. */
export const DEFAULT_V3_PAGE_CACHE_SIZE = 256;

/** Default bounded prefetch window for ordered leaf scans. */
export const DEFAULT_V3_SCAN_PREFETCH = 8;

/**
 * Thrown when a referenced Icechunk 3 internal object (tree page or chunk)
 * cannot be found in storage. Intentionally NOT an instance of `NotFoundError`
 * so store layers never mistake repository corruption for a missing Zarr key.
 */
export class V3CorruptRepositoryError extends Error {
  readonly path: string;

  constructor(message: string, path: string, cause?: unknown) {
    super(message, { cause });
    this.name = "V3CorruptRepositoryError";
    this.path = path;
  }
}

export type V3LeafFileType =
  | FileType.V3NodeLeaf
  | FileType.V3ChunkRefsLeaf
  | FileType.V3BTreeLeaf
  | FileType.V3BTreeDeltaLeaf
  | FileType.V3RecordLeaf;

export interface V3TreeSpec {
  dir: string;
  leafFileType: V3LeafFileType;
}

export const V3_NODES_TREE_SPEC: V3TreeSpec = {
  dir: PATHS.NODES,
  leafFileType: FileType.V3NodeLeaf,
};

export const V3_CHUNK_REFS_TREE_SPEC: V3TreeSpec = {
  dir: PATHS.CHUNK_REFS,
  leafFileType: FileType.V3ChunkRefsLeaf,
};

export const V3_INDEX_BASE_TREE_SPEC: V3TreeSpec = {
  dir: PATHS.INDEX_BASE,
  leafFileType: FileType.V3BTreeLeaf,
};

export const V3_INDEX_DELTA_TREE_SPEC: V3TreeSpec = {
  dir: PATHS.INDEX_DELTA,
  leafFileType: FileType.V3BTreeDeltaLeaf,
};

export const V3_CATALOG_SNAPSHOTS_TREE_SPEC: V3TreeSpec = {
  dir: PATHS.CATALOG_SNAPSHOTS,
  leafFileType: FileType.V3RecordLeaf,
};

/** Shared page cache + single-flight loader for Icechunk 3 tree pages. */
export class V3PageCache {
  private readonly cache: LRUCache<string, V3Page>;
  private readonly loader: SingleFlight<string, V3Page>;

  constructor(maxPages: number = DEFAULT_V3_PAGE_CACHE_SIZE) {
    this.cache = new LRUCache(maxPages);
    this.loader = singleFlight(this.cache);
  }

  /** Fetch (or retrieve from cache) a single v3 tree page. */
  loadPage(
    storage: Storage,
    dir: string,
    fileType: V3LeafFileType | FileType.V3Internal,
    pageId: Uint8Array,
    options?: RequestOptions,
  ): Promise<V3Page> {
    const idStr = encodeObjectId12(pageId);
    const cacheKey = `${dir}:${fileType}:${idStr}`;
    return this.loader.load(
      cacheKey,
      async (signal) => {
        const path = fanoutPath(dir, idStr);
        let data: Uint8Array;
        try {
          data = await storage.getObject(path, undefined, { signal });
        } catch (err) {
          if (err instanceof NotFoundError) {
            throw new V3CorruptRepositoryError(
              `Missing referenced Icechunk 3 page: ${path}`,
              path,
              err,
            );
          }
          throw err;
        }
        return parseV3PageObject(data, fileType);
      },
      options?.signal,
    );
  }
}

function validateChildBounds(
  page: V3Page,
  expectedMin: Uint8Array,
  expectedMax: Uint8Array | null,
): void {
  const first = page.keys.firstKey();
  if (first === null) {
    throw new Error("Malformed v3 tree: empty child page");
  }
  if (compareBytes(first, expectedMin) !== 0) {
    throw new Error(
      "Malformed v3 tree: child page first key does not match parent separator",
    );
  }
  if (expectedMax !== null) {
    const last = page.keys.lastKey()!;
    if (compareBytes(last, expectedMax) >= 0) {
      throw new Error(
        "Malformed v3 tree: child page last key meets or exceeds next parent separator",
      );
    }
  }
}

function parentChildBounds(
  parent: V3InternalPage,
  childIdx: number,
  parentMax: Uint8Array | null,
): { min: Uint8Array; max: Uint8Array | null } {
  const min = parent.keys.get(childIdx);
  const max =
    childIdx + 1 < parent.length ? parent.keys.get(childIdx + 1) : parentMax;
  return { min, max };
}

async function fetchChildPage<TLeaf extends V3LeafPage>(
  storage: Storage,
  pageCache: V3PageCache,
  spec: V3TreeSpec,
  parent: V3InternalPage,
  childIdx: number,
  parentMax: Uint8Array | null,
  options?: RequestOptions,
): Promise<{ page: V3InternalPage | TLeaf; max: Uint8Array | null }> {
  const childId = parent.childIds[childIdx]!;
  const nextLevel = parent.level - 1;
  const { min, max } = parentChildBounds(parent, childIdx, parentMax);

  if (nextLevel === 0) {
    const page = (await pageCache.loadPage(
      storage,
      spec.dir,
      spec.leafFileType,
      childId,
      options,
    )) as TLeaf;
    validateChildBounds(page, min, max);
    return { page, max };
  }

  const internal = (await pageCache.loadPage(
    storage,
    spec.dir,
    FileType.V3Internal,
    childId,
    options,
  )) as V3InternalPage;
  if (internal.level !== nextLevel) {
    throw new Error(
      `Malformed v3 tree: internal page level ${internal.level}, expected ${nextLevel}`,
    );
  }
  validateChildBounds(internal, min, max);
  return { page: internal, max };
}

/**
 * Find the exact leaf and entry index for `key` in a v3 tree, or `null` if absent.
 */
export async function findInV3Tree<TLeaf extends V3LeafPage>(
  storage: Storage,
  pageCache: V3PageCache,
  treeRoot: V3TreeRoot<TLeaf>,
  spec: V3TreeSpec,
  key: Uint8Array,
  options?: RequestOptions,
): Promise<{ leaf: TLeaf; index: number } | null> {
  options?.signal?.throwIfAborted();

  let current: V3InternalPage | TLeaf = treeRoot.root;
  let currentMax: Uint8Array | null = null;

  while (current.kind === "internal") {
    const childIdx = current.childIndex(key);
    const next: { page: V3InternalPage | TLeaf; max: Uint8Array | null } =
      await fetchChildPage<TLeaf>(
        storage,
        pageCache,
        spec,
        current,
        childIdx,
        currentMax,
        options,
      );
    current = next.page;
    currentMax = next.max;
  }

  const idx = current.keys.find(key);
  if (idx === null) return null;
  return { leaf: current, index: idx };
}

/**
 * Batched lookup of sorted keys in a v3 tree, traversing one level at a time
 * with bounded concurrency so keys sharing a leaf share one fetch.
 */
export async function findManyInV3Tree<TLeaf extends V3LeafPage>(
  storage: Storage,
  pageCache: V3PageCache,
  treeRoot: V3TreeRoot<TLeaf>,
  spec: V3TreeSpec,
  sortedKeys: readonly Uint8Array[],
  options?: RequestOptions & { concurrency?: number },
): Promise<Array<{ leaf: TLeaf; index: number } | null>> {
  options?.signal?.throwIfAborted();
  const out: Array<{ leaf: TLeaf; index: number } | null> = new Array(
    sortedKeys.length,
  ).fill(null);
  if (sortedKeys.length === 0) return out;

  const concurrency = Math.max(
    1,
    options?.concurrency ?? DEFAULT_V3_SCAN_PREFETCH,
  );

  interface FrontierItem {
    node: V3InternalPage | TLeaf;
    max: Uint8Array | null;
    start: number;
    end: number;
  }

  let frontier: FrontierItem[] = [
    { node: treeRoot.root, max: null, start: 0, end: sortedKeys.length },
  ];

  while (frontier.length > 0) {
    options?.signal?.throwIfAborted();

    interface NextFetch {
      parent: V3InternalPage;
      childIdx: number;
      parentMax: Uint8Array | null;
      start: number;
      end: number;
    }

    const nextFetches: NextFetch[] = [];

    for (const item of frontier) {
      if (item.node.kind !== "internal") {
        const leaf = item.node;
        for (let j = item.start; j < item.end; j++) {
          const idx = leaf.keys.find(sortedKeys[j]!);
          if (idx !== null) {
            out[j] = { leaf, index: idx };
          }
        }
        continue;
      }

      const internal = item.node;
      let s = item.start;
      while (s < item.end) {
        const c = internal.childIndex(sortedKeys[s]!);
        let e: number;
        if (c + 1 < internal.length) {
          const upper = internal.keys.get(c + 1);
          // Binary search for first key in [s + 1, item.end) >= upper
          let lo = s + 1;
          let hi = item.end;
          while (lo < hi) {
            const mid = lo + ((hi - lo) >>> 1);
            if (compareBytes(sortedKeys[mid]!, upper) < 0) {
              lo = mid + 1;
            } else {
              hi = mid;
            }
          }
          e = lo;
        } else {
          e = item.end;
        }
        nextFetches.push({
          parent: internal,
          childIdx: c,
          parentMax: item.max,
          start: s,
          end: e,
        });
        s = e;
      }
    }

    if (nextFetches.length === 0) break;

    const nextFrontier: FrontierItem[] = new Array(nextFetches.length);
    let cursor = 0;
    const worker = async (): Promise<void> => {
      while (true) {
        const i = cursor++;
        if (i >= nextFetches.length) return;
        options?.signal?.throwIfAborted();
        const f = nextFetches[i]!;
        const { page, max } = await fetchChildPage<TLeaf>(
          storage,
          pageCache,
          spec,
          f.parent,
          f.childIdx,
          f.parentMax,
          options,
        );
        nextFrontier[i] = {
          node: page,
          max,
          start: f.start,
          end: f.end,
        };
      }
    };

    const workers = Math.min(concurrency, nextFetches.length);
    await Promise.all(Array.from({ length: workers }, () => worker()));
    frontier = nextFrontier;
  }

  return out;
}

/**
 * Zero-I/O upper-bound estimate of keys in `[lo, hi)` using only the embedded
 * tree root. Exact when height === 0; sum of overlapping root child entry counts
 * when height > 0.
 */
export function rootEstimateV3Tree<TLeaf extends V3LeafPage>(
  treeRoot: V3TreeRoot<TLeaf>,
  lo: Uint8Array,
  hi: Uint8Array | null,
): bigint {
  if (hi !== null && compareBytes(hi, lo) <= 0) {
    return 0n;
  }
  const root = treeRoot.root;
  if (root.kind !== "internal") {
    const start = root.keys.lowerBound(lo);
    const end =
      hi !== null ? Math.max(start, root.keys.lowerBound(hi)) : root.length;
    return BigInt(end - start);
  }
  const [first, last] = root.overlapping(lo, hi);
  return root.entriesInRange(first, last);
}

/**
 * Exact count of keys in `[lo, hi)` using internal page child entry counts;
 * reads only the two boundary descent paths (O(height)).
 */
export async function countInV3Tree<TLeaf extends V3LeafPage>(
  storage: Storage,
  pageCache: V3PageCache,
  treeRoot: V3TreeRoot<TLeaf>,
  spec: V3TreeSpec,
  lo: Uint8Array,
  hi: Uint8Array | null,
  options?: RequestOptions,
): Promise<bigint> {
  if (hi !== null && compareBytes(hi, lo) <= 0) {
    return 0n;
  }

  const rank = async (key: Uint8Array | null): Promise<bigint> => {
    options?.signal?.throwIfAborted();
    let current: V3InternalPage | TLeaf = treeRoot.root;
    let currentMax: Uint8Array | null = null;
    let below = 0n;

    while (true) {
      if (current.kind !== "internal") {
        const idx =
          key !== null ? current.keys.lowerBound(key) : current.length;
        return below + BigInt(idx);
      }
      if (key === null) {
        return below + current.entriesBefore(current.length);
      }
      const c = current.childIndex(key);
      below += current.entriesBefore(c);
      const next: { page: V3InternalPage | TLeaf; max: Uint8Array | null } =
        await fetchChildPage<TLeaf>(
          storage,
          pageCache,
          spec,
          current,
          c,
          currentMax,
          options,
        );
      current = next.page;
      currentMax = next.max;
    }
  };

  const [belowLo, belowHi] = await Promise.all([rank(lo), rank(hi)]);
  if (belowHi < belowLo) {
    throw new Error("Malformed v3 tree: inconsistent child entry counts");
  }
  return belowHi - belowLo;
}

/**
 * Scan all leaves overlapping `[lo, hi)` (where `hi === null` is unbounded),
 * yielding each overlapping leaf with its entry slice `[start, end)`.
 *
 * Uses bounded ordered prefetching (`prefetch`, default 8) so concurrent reads
 * stay bounded even across huge trees while keeping latency low.
 */
export async function* scanV3Tree<TLeaf extends V3LeafPage>(
  storage: Storage,
  pageCache: V3PageCache,
  treeRoot: V3TreeRoot<TLeaf>,
  spec: V3TreeSpec,
  lo: Uint8Array,
  hi: Uint8Array | null,
  options?: RequestOptions & { prefetch?: number },
): AsyncGenerator<{ leaf: TLeaf; start: number; end: number }> {
  options?.signal?.throwIfAborted();

  if (hi !== null && compareBytes(hi, lo) <= 0) {
    return;
  }

  const prefetch = Math.max(1, options?.prefetch ?? DEFAULT_V3_SCAN_PREFETCH);

  async function* walkNode(
    node: V3InternalPage | TLeaf,
    nodeMax: Uint8Array | null,
  ): AsyncGenerator<{ leaf: TLeaf; start: number; end: number }> {
    options?.signal?.throwIfAborted();

    if (node.kind !== "internal") {
      const start = node.keys.lowerBound(lo);
      const end =
        hi !== null ? Math.max(start, node.keys.lowerBound(hi)) : node.length;
      if (end > start) {
        yield { leaf: node, start, end };
      }
      return;
    }

    const [first, last] = node.overlapping(lo, hi);
    const nextLevel = node.level - 1;

    if (nextLevel === 0) {
      // Bounded ordered prefetch window over overlapping leaf children
      const queue: Array<Promise<{ page: V3InternalPage | TLeaf }>> = [];
      let nextToLaunch = first;

      const launchNext = (): void => {
        if (nextToLaunch < last) {
          const c = nextToLaunch++;
          const p = fetchChildPage<TLeaf>(
            storage,
            pageCache,
            spec,
            node,
            c,
            nodeMax,
            options,
          );
          // Prevent unhandled rejection if caller stops iterating early
          p.catch(() => {});
          queue.push(p);
        }
      };

      const initial = Math.min(prefetch, last - first);
      for (let i = 0; i < initial; i++) {
        launchNext();
      }

      while (queue.length > 0) {
        options?.signal?.throwIfAborted();
        const { page } = await queue.shift()!;
        if (prefetch > 1) {
          launchNext();
        }
        const leaf = page as TLeaf;
        const start = leaf.keys.lowerBound(lo);
        const end =
          hi !== null ? Math.max(start, leaf.keys.lowerBound(hi)) : leaf.length;
        if (end > start) {
          yield { leaf, start, end };
        }
        if (prefetch === 1) {
          launchNext();
        }
      }
      return;
    }

    for (let c = first; c < last; c++) {
      options?.signal?.throwIfAborted();
      const { page, max } = await fetchChildPage<TLeaf>(
        storage,
        pageCache,
        spec,
        node,
        c,
        nodeMax,
        options,
      );
      yield* walkNode(page, max);
    }
  }

  yield* walkNode(treeRoot.root, null);
}
