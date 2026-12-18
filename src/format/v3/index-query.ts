/**
 * Read-only secondary B-tree index query engine for Icechunk 3
 * (`icechunk/src/ic3/query.rs` and `icechunk/src/ic3/index/delta.rs`).
 *
 * Supports `eq`, `range`, `missing`, `and`, `or` predicates over named B-tree
 * indexes, incrementally merging overlapping deltas (newest wins, tombstones
 * dropped), O(height) exact counts when possible, early stopping for ordered
 * limited queries, bounded concurrency, and automatic scan-vs-probe planning.
 */

import type {
  ByteRange,
  RequestOptions,
  Storage,
} from "../../storage/storage.js";
import {
  UnsupportedIndexError,
  parseBTreeIndexDefinition,
  convertQueryValue,
  type BTreeIndexDefinition,
  type IndexListing,
} from "./index-def.js";
import { pathFromNodeKey, prefixSuccessor } from "./keys.js";
import type {
  ParsedV3Snapshot,
  V3BTreeDelta,
  V3BTreeIndex,
  V3IndexEntry,
} from "./page.js";
import {
  DEFAULT_V3_SCAN_PREFETCH,
  V3_INDEX_BASE_TREE_SPEC,
  V3_INDEX_DELTA_TREE_SPEC,
  V3_NODES_TREE_SPEC,
  countInV3Tree,
  findManyInV3Tree,
  rootEstimateV3Tree,
  scanV3Tree,
  type V3PageCache,
} from "./tree.js";
import {
  MISSING_PREFIX,
  PRESENT_PREFIX,
  indexValuePrefix,
  splitIndexKey,
  type IndexValue,
  type IndexValueType,
} from "./values.js";
import { bytesEqual, compareBytes } from "./varint.js";

/** Query expression over named Icechunk 3 secondary indexes. */
export type IndexQueryExpr =
  | { eq: { index: string; value: unknown } }
  | { range: { index: string; lo?: unknown; hi?: unknown } }
  | { missing: { index: string } }
  | { and: IndexQueryExpr[] }
  | { or: IndexQueryExpr[] };

/** Desired output shape of an index query. */
export type IndexQueryOutput = "count" | "paths" | "records";

/** Options for running an index query. */
export interface IndexQueryOptions extends RequestOptions {
  /** Output format: `"paths"` (default), `"count"`, or `"records"`. */
  output?: IndexQueryOutput;
  /** Maximum number of results to return for `"paths"` or `"records"` (ignored for `"count"`). */
  limit?: number;
}

/** A single matching node record returned by `output: "records"`. */
export interface IndexQueryRecord {
  /** Normalized Zarr path (starting with `"/"`). */
  path: string;
  /** Raw reassembled `zarr.json` UTF-8 bytes. */
  rawMetadata: Uint8Array;
}

/** Result of an Icechunk 3 secondary index query. */
export type IndexQueryResult =
  | { type: "count"; count: number }
  | { type: "paths"; paths: string[] }
  | { type: "records"; records: IndexQueryRecord[] };

/** A delta entry: a put (`put: true`) or a tombstone (`put: false`). */
export interface V3DeltaEntry {
  key: Uint8Array;
  put: boolean;
}

const MAX_PROBE_VALUES = 1024n;
const MAX_PROBE_KEYS = 1 << 20;
const MAX_PROBE_KEY_BYTES = 16 * 1024 * 1024;
const MAX_QUERY_CONCURRENCY = DEFAULT_V3_SCAN_PREFETCH;
const MAX_SAFE_BIGINT = BigInt(Number.MAX_SAFE_INTEGER);

/**
 * Shared query-wide concurrency limiter gating leaf storage I/O so recursive
 * `and`/`or` predicates, delta merges, and probes never multiply concurrency.
 */
class AsyncSemaphore {
  private active = 0;
  private readonly waiters: Array<{
    resolve: () => void;
    reject: (err: unknown) => void;
    cleanup?: () => void;
  }> = [];

  constructor(private readonly max: number) {}

  acquire(signal?: AbortSignal): Promise<void> {
    if (signal?.aborted) {
      return Promise.reject(
        signal.reason ??
          new DOMException("The operation was aborted", "AbortError"),
      );
    }
    if (this.active < this.max) {
      this.active++;
      return Promise.resolve();
    }
    return new Promise<void>((resolve, reject) => {
      const entry: {
        resolve: () => void;
        reject: (err: unknown) => void;
        cleanup?: () => void;
      } = { resolve, reject };
      if (signal) {
        const onAbort = () => {
          const idx = this.waiters.indexOf(entry);
          if (idx !== -1) {
            this.waiters.splice(idx, 1);
            reject(
              signal.reason ??
                new DOMException("The operation was aborted", "AbortError"),
            );
          }
        };
        signal.addEventListener("abort", onAbort, { once: true });
        entry.cleanup = () => signal.removeEventListener("abort", onAbort);
      }
      this.waiters.push(entry);
    });
  }

  release(): void {
    while (this.waiters.length > 0) {
      const next = this.waiters.shift()!;
      next.cleanup?.();
      next.resolve();
      return;
    }
    this.active--;
  }

  async run<T>(fn: () => Promise<T>, signal?: AbortSignal): Promise<T> {
    await this.acquire(signal);
    try {
      return await fn();
    } finally {
      this.release();
    }
  }
}

const limitedStorages = new WeakSet<Storage>();

/** Wrap `storage` once with a single query-wide I/O concurrency ceiling. */
function limitStorage(
  storage: Storage,
  maxConcurrency = MAX_QUERY_CONCURRENCY,
): Storage {
  if (limitedStorages.has(storage)) {
    return storage;
  }
  const sem = new AsyncSemaphore(Math.max(1, maxConcurrency));
  const wrapped: Storage = {
    getObject(
      path: string,
      range?: ByteRange,
      options?: RequestOptions,
    ): Promise<Uint8Array> {
      return sem.run(
        () => storage.getObject(path, range, options),
        options?.signal,
      );
    },
    exists(path: string, options?: RequestOptions): Promise<boolean> {
      return sem.run(() => storage.exists(path, options), options?.signal);
    },
    listPrefix(prefix: string): AsyncIterable<string> {
      return storage.listPrefix(prefix);
    },
  };
  limitedStorages.add(wrapped);
  return wrapped;
}

/** Run an async mapper over `items` with a bounded worker pool. */
async function mapBounded<T, R>(
  items: readonly T[],
  concurrency: number,
  fn: (item: T, index: number) => Promise<R>,
): Promise<R[]> {
  if (items.length === 0) return [];
  const results = new Array<R>(items.length);
  let cursor = 0;
  let failed = false;
  const worker = async (): Promise<void> => {
    while (!failed) {
      const i = cursor++;
      if (i >= items.length) return;
      try {
        results[i] = await fn(items[i]!, i);
      } catch (err) {
        failed = true;
        throw err;
      }
    }
  };
  const workers = Math.min(Math.max(1, concurrency), items.length);
  await Promise.all(Array.from({ length: workers }, () => worker()));
  return results;
}

// ---------------------------------------------------------------------------
// Index listing
// ---------------------------------------------------------------------------

/**
 * List all secondary indexes recorded on a v3 snapshot.
 * Unsupported kinds/versions/definitions are reported with `supported: false`
 * without failing the call.
 */
export function listV3Indexes(snapshot: ParsedV3Snapshot): IndexListing[] {
  return snapshot.indexes.map((entry): IndexListing => {
    try {
      const definition = parseBTreeIndexDefinition(entry.def);
      if (entry.btree === null) {
        return {
          supported: false,
          name: entry.def.name,
          kind: entry.def.kind,
          kindVersion: entry.def.kindVersion,
          definition: entry.def.definition.slice(),
          reason: "index data not decoded",
        };
      }
      return {
        supported: true,
        name: definition.name,
        kind: "btree",
        definition,
      };
    } catch (err) {
      if (err instanceof UnsupportedIndexError) {
        return {
          supported: false,
          name: entry.def.name,
          kind: entry.def.kind,
          kindVersion: entry.def.kindVersion,
          definition: entry.def.definition.slice(),
          reason: err.reason,
        };
      }
      throw err;
    }
  });
}

// ---------------------------------------------------------------------------
// Delta overlay merging (`icechunk/src/ic3/index/delta.rs`)
// ---------------------------------------------------------------------------

/** Return the deltas whose `[minKey, maxKey]` overlaps `[lo, hi)`, oldest first. */
export function overlappingDeltas(
  deltas: readonly V3BTreeDelta[],
  lo: Uint8Array,
  hi: Uint8Array | null,
): V3BTreeDelta[] {
  return deltas.filter(
    (d) =>
      compareBytes(d.maxKey, lo) >= 0 &&
      (hi === null || compareBytes(d.minKey, hi) < 0),
  );
}

/**
 * Merge delta entry lists (oldest first), keeping the newest entry per key
 * (including tombstones). Validates that each input is strictly ascending.
 */
export function mergeNewestWins(
  inputs: readonly (readonly V3DeltaEntry[])[],
): V3DeltaEntry[] {
  if (inputs.length === 0) return [];
  if (inputs.length === 1) {
    const only = inputs[0]!;
    for (let i = 1; i < only.length; i++) {
      if (compareBytes(only[i - 1]!.key, only[i]!.key) >= 0) {
        throw new Error(
          `Malformed v3 delta: entries out of order at index ${i}`,
        );
      }
    }
    return [...only];
  }

  const cursors = new Array<number>(inputs.length).fill(0);
  const out: V3DeltaEntry[] = [];

  while (true) {
    let minKey: Uint8Array | null = null;
    for (let s = 0; s < inputs.length; s++) {
      const idx = cursors[s]!;
      const arr = inputs[s]!;
      if (idx >= arr.length) continue;
      const k = arr[idx]!.key;
      if (minKey === null || compareBytes(k, minKey) < 0) {
        minKey = k;
      }
    }
    if (minKey === null) break;

    let winner: V3DeltaEntry | null = null;
    for (let s = 0; s < inputs.length; s++) {
      const idx = cursors[s]!;
      const arr = inputs[s]!;
      if (idx >= arr.length) continue;
      const entry = arr[idx]!;
      if (bytesEqual(entry.key, minKey)) {
        winner = entry;
        const nextIdx = idx + 1;
        if (
          nextIdx < arr.length &&
          compareBytes(arr[nextIdx]!.key, entry.key) <= 0
        ) {
          throw new Error(
            `Malformed v3 delta input ${s}: keys out of order at ${nextIdx}`,
          );
        }
        cursors[s] = nextIdx;
      }
    }
    out.push(winner!);
  }

  return out;
}

/** Stream entries of a single delta in `[lo, hi)` without materializing the full delta. */
async function* streamDeltaEntries(
  storage: Storage,
  pageCache: V3PageCache,
  delta: V3BTreeDelta,
  lo: Uint8Array,
  hi: Uint8Array | null,
  options?: RequestOptions,
): AsyncGenerator<V3DeltaEntry> {
  let prevKey: Uint8Array | null = null;
  for await (const { leaf, start, end } of scanV3Tree(
    storage,
    pageCache,
    delta.tree,
    V3_INDEX_DELTA_TREE_SPEC,
    lo,
    hi,
    { ...options, prefetch: 4 },
  )) {
    let idx = start;
    for (const key of leaf.keys.keysIter(start, end)) {
      if (
        compareBytes(key, delta.minKey) < 0 ||
        compareBytes(key, delta.maxKey) > 0
      ) {
        throw new Error(
          "Malformed v3 delta: entry key outside declared [min_key, max_key]",
        );
      }
      if (prevKey !== null && compareBytes(key, prevKey) <= 0) {
        throw new Error("Malformed v3 delta: keys out of order across leaves");
      }
      prevKey = key;
      yield { key, put: leaf.isPut(idx++) };
    }
  }
}

/**
 * Incrementally merge `deltas` (oldest first) into a single newest-wins stream
 * without materializing every overlapping delta up front.
 */
async function* streamMergeDeltas(
  storage: Storage,
  pageCache: V3PageCache,
  deltas: readonly V3BTreeDelta[],
  lo: Uint8Array,
  hi: Uint8Array | null,
  options?: RequestOptions,
): AsyncGenerator<V3DeltaEntry> {
  if (deltas.length === 0) return;
  if (deltas.length === 1) {
    yield* streamDeltaEntries(storage, pageCache, deltas[0]!, lo, hi, options);
    return;
  }

  const iters = deltas.map((d) =>
    streamDeltaEntries(storage, pageCache, d, lo, hi, options),
  );
  const heads: Array<V3DeltaEntry | null> = new Array(iters.length).fill(null);

  try {
    // Prime heads with bounded concurrency
    await mapBounded(iters, MAX_QUERY_CONCURRENCY, async (it, s) => {
      const res = await it.next();
      heads[s] = res.done ? null : res.value;
    });

    while (true) {
      let minKey: Uint8Array | null = null;
      for (let s = 0; s < heads.length; s++) {
        const h = heads[s];
        if (
          h !== null &&
          (minKey === null || compareBytes(h.key, minKey) < 0)
        ) {
          minKey = h.key;
        }
      }
      if (minKey === null) break;

      let winner: V3DeltaEntry | null = null;
      const toAdvance: number[] = [];
      for (let s = 0; s < heads.length; s++) {
        const h = heads[s];
        if (h !== null && bytesEqual(h.key, minKey)) {
          winner = h;
          toAdvance.push(s);
        }
      }

      yield winner!;

      await mapBounded(toAdvance, MAX_QUERY_CONCURRENCY, async (s) => {
        const res = await iters[s]!.next();
        heads[s] = res.done ? null : res.value;
      });
    }
  } finally {
    await Promise.all(iters.map((it) => it.return?.(undefined)));
  }
}

/**
 * Stream visible index keys in `[lo, hi)`: base B-tree merged incrementally
 * with all overlapping deltas (newest wins, tombstones removed).
 */
export async function* visibleIndexEntries(
  storage: Storage,
  pageCache: V3PageCache,
  btree: V3BTreeIndex,
  lo: Uint8Array,
  hi: Uint8Array | null,
  options?: RequestOptions,
): AsyncGenerator<Uint8Array> {
  if (hi !== null && compareBytes(hi, lo) <= 0) {
    return;
  }

  const boundedStorage = limitStorage(storage, MAX_QUERY_CONCURRENCY);
  const deltas = overlappingDeltas(btree.deltas, lo, hi);
  const overlayIter = streamMergeDeltas(
    boundedStorage,
    pageCache,
    deltas,
    lo,
    hi,
    options,
  );
  let nextOverlay = await overlayIter.next();

  try {
    for await (const { leaf, start, end } of scanV3Tree(
      boundedStorage,
      pageCache,
      btree.tree,
      V3_INDEX_BASE_TREE_SPEC,
      lo,
      hi,
      options,
    )) {
      for (const key of leaf.keys.keysIter(start, end)) {
        while (
          !nextOverlay.done &&
          compareBytes(nextOverlay.value.key, key) < 0
        ) {
          const e = nextOverlay.value;
          nextOverlay = await overlayIter.next();
          if (e.put) yield e.key;
        }
        if (!nextOverlay.done && bytesEqual(nextOverlay.value.key, key)) {
          const e = nextOverlay.value;
          nextOverlay = await overlayIter.next();
          if (e.put) yield key;
        } else {
          yield key;
        }
      }
    }

    while (!nextOverlay.done) {
      const e = nextOverlay.value;
      nextOverlay = await overlayIter.next();
      if (e.put) yield e.key;
    }
  } finally {
    await overlayIter.return?.(undefined);
  }
}

// ---------------------------------------------------------------------------
// Query compilation & execution (`icechunk/src/ic3/query.rs`)
// ---------------------------------------------------------------------------

interface CompiledLeaf {
  kind: "leaf";
  entry: V3IndexEntry;
  btree: V3BTreeIndex;
  vt: IndexValueType;
  lo: Uint8Array;
  hi: Uint8Array | null;
  /** Enumerable encoded value prefixes for probing, or null if not enumerable. */
  values: Uint8Array[] | null;
  /** True for `eq` / `missing` (each node appears at most once in the range). */
  eq: boolean;
}

type CompiledPred =
  | CompiledLeaf
  | { kind: "and"; children: CompiledPred[] }
  | { kind: "or"; children: CompiledPred[] };

function resolveIndex(
  snapshot: ParsedV3Snapshot,
  name: string,
): { entry: V3IndexEntry; btree: V3BTreeIndex; def: BTreeIndexDefinition } {
  const entry = snapshot.indexes.find((i) => i.def.name === name);
  if (!entry) {
    throw new Error(`Unknown index "${name}"`);
  }
  const def = parseBTreeIndexDefinition(entry.def);
  if (entry.btree === null) {
    throw new UnsupportedIndexError(entry.def, "index data not decoded");
  }
  return { entry, btree: entry.btree, def };
}

function compileRangeLeaf(
  entry: V3IndexEntry,
  btree: V3BTreeIndex,
  vt: IndexValueType,
  lo: IndexValue | null,
  hi: IndexValue | null,
): CompiledLeaf {
  const empty: CompiledLeaf = {
    kind: "leaf",
    entry,
    btree,
    vt,
    lo: new Uint8Array(0),
    hi: new Uint8Array(0),
    values: [],
    eq: false,
  };

  const isNan = (v: IndexValue | null): boolean =>
    v !== null && v.type === "float64" && Number.isNaN(v.value);
  if (isNan(lo) || isNan(hi)) {
    return empty;
  }

  const loEnc = lo !== null ? indexValuePrefix(lo) : PRESENT_PREFIX;
  let hiEnc: Uint8Array | null;
  if (hi !== null) {
    hiEnc = indexValuePrefix(hi);
  } else if (vt === "float64") {
    // Canonical NaN sorts after every other float64; range never matches NaN
    hiEnc = indexValuePrefix({ type: "float64", value: Number.NaN });
  } else {
    hiEnc = null;
  }

  if (hiEnc !== null && compareBytes(hiEnc, loEnc) <= 0) {
    return empty;
  }

  let values: Uint8Array[] | null = null;
  if (
    lo !== null &&
    hi !== null &&
    lo.type === "int64" &&
    hi.type === "int64" &&
    hi.value - lo.value <= MAX_PROBE_VALUES
  ) {
    const enumerated: Uint8Array[] = [];
    for (let v = lo.value; v < hi.value; v++) {
      enumerated.push(indexValuePrefix({ type: "int64", value: v }));
    }
    values = enumerated;
  } else if (vt === "bool") {
    values = [false, true]
      .map((b) => indexValuePrefix({ type: "bool", value: b }))
      .filter(
        (v) =>
          compareBytes(v, loEnc) >= 0 &&
          (hiEnc === null || compareBytes(v, hiEnc) < 0),
      );
  }

  return {
    kind: "leaf",
    entry,
    btree,
    vt,
    lo: loEnc,
    hi: hiEnc,
    values,
    eq: false,
  };
}

function compileQuery(
  snapshot: ParsedV3Snapshot,
  expr: IndexQueryExpr,
): CompiledPred {
  if ("eq" in expr) {
    const { entry, btree, def } = resolveIndex(snapshot, expr.eq.index);
    const enc = indexValuePrefix(convertQueryValue(def, expr.eq.value));
    return {
      kind: "leaf",
      entry,
      btree,
      vt: def.valueType,
      lo: enc,
      hi: prefixSuccessor(enc),
      values: [enc],
      eq: true,
    };
  }
  if ("range" in expr) {
    const { entry, btree, def } = resolveIndex(snapshot, expr.range.index);
    const lo =
      expr.range.lo !== undefined && expr.range.lo !== null
        ? convertQueryValue(def, expr.range.lo)
        : null;
    const hi =
      expr.range.hi !== undefined && expr.range.hi !== null
        ? convertQueryValue(def, expr.range.hi)
        : null;
    return compileRangeLeaf(entry, btree, def.valueType, lo, hi);
  }
  if ("missing" in expr) {
    const { entry, btree, def } = resolveIndex(snapshot, expr.missing.index);
    if (!def.indexMissing) {
      throw new Error(
        `Index "${def.name}" does not index missing values (index_missing is false)`,
      );
    }
    return {
      kind: "leaf",
      entry,
      btree,
      vt: def.valueType,
      lo: MISSING_PREFIX,
      hi: PRESENT_PREFIX,
      values: [MISSING_PREFIX],
      eq: true,
    };
  }
  if ("and" in expr) {
    if (expr.and.length === 0) {
      throw new Error("Invalid index query: empty 'and'");
    }
    return {
      kind: "and",
      children: expr.and.map((c) => compileQuery(snapshot, c)),
    };
  }
  if ("or" in expr) {
    if (expr.or.length === 0) {
      throw new Error("Invalid index query: empty 'or'");
    }
    return {
      kind: "or",
      children: expr.or.map((c) => compileQuery(snapshot, c)),
    };
  }
  throw new Error("Invalid index query expression");
}

function estimateLeaf(l: CompiledLeaf): bigint {
  let est = rootEstimateV3Tree(l.btree.tree, l.lo, l.hi);
  for (const d of overlappingDeltas(l.btree.deltas, l.lo, l.hi)) {
    est += d.puts;
  }
  return est;
}

function estimatePred(p: CompiledPred): bigint {
  if (p.kind === "leaf") return estimateLeaf(p);
  if (p.kind === "or") {
    let sum = 0n;
    for (const c of p.children) sum += estimatePred(c);
    return sum;
  }
  let min: bigint | null = null;
  for (const c of p.children) {
    const e = estimatePred(c);
    if (min === null || e < min) min = e;
  }
  return min ?? 0n;
}

function sortAndDedupKeys(keys: Uint8Array[]): Uint8Array[] {
  if (keys.length <= 1) return keys;
  let sorted = true;
  for (let i = 1; i < keys.length; i++) {
    if (compareBytes(keys[i - 1]!, keys[i]!) >= 0) {
      sorted = false;
      break;
    }
  }
  if (sorted) return keys;
  keys.sort(compareBytes);
  const out: Uint8Array[] = [keys[0]!];
  for (let i = 1; i < keys.length; i++) {
    if (!bytesEqual(keys[i]!, out[out.length - 1]!)) {
      out.push(keys[i]!);
    }
  }
  return out;
}

function intersectSortedKeys(
  a: readonly Uint8Array[],
  b: readonly Uint8Array[],
): Uint8Array[] {
  const out: Uint8Array[] = [];
  let i = 0;
  let j = 0;
  while (i < a.length && j < b.length) {
    const cmp = compareBytes(a[i]!, b[j]!);
    if (cmp === 0) {
      out.push(a[i]!);
      i++;
      j++;
    } else if (cmp < 0) {
      i++;
    } else {
      j++;
    }
  }
  return out;
}

function mergeSortedKeys(
  a: readonly Uint8Array[],
  b: readonly Uint8Array[],
): Uint8Array[] {
  if (a.length === 0) return [...b];
  if (b.length === 0) return [...a];
  const out: Uint8Array[] = [];
  let i = 0;
  let j = 0;
  while (i < a.length && j < b.length) {
    const cmp = compareBytes(a[i]!, b[j]!);
    if (cmp === 0) {
      out.push(a[i]!);
      i++;
      j++;
    } else if (cmp < 0) {
      out.push(a[i++]!);
    } else {
      out.push(b[j++]!);
    }
  }
  while (i < a.length) out.push(a[i++]!);
  while (j < b.length) out.push(b[j++]!);
  return out;
}

async function scanLeaf(
  storage: Storage,
  pageCache: V3PageCache,
  leaf: CompiledLeaf,
  options?: RequestOptions,
  earlyLimit?: number,
): Promise<Uint8Array[]> {
  const out: Uint8Array[] = [];
  // Only `eq` / `missing` leaves emit keys strictly in nodeKey order so we can
  // safely stop as soon as `earlyLimit` entries have been collected.
  const canStopEarly = earlyLimit !== undefined && leaf.eq;
  for await (const key of visibleIndexEntries(
    storage,
    pageCache,
    leaf.btree,
    leaf.lo,
    leaf.hi,
    options,
  )) {
    const { nodeKey } = splitIndexKey(leaf.vt, key);
    out.push(nodeKey.slice());
    if (canStopEarly && out.length >= earlyLimit) {
      return out;
    }
  }
  return sortAndDedupKeys(out);
}

async function scanPred(
  storage: Storage,
  pageCache: V3PageCache,
  pred: CompiledPred,
  options?: RequestOptions,
  earlyLimit?: number,
): Promise<Uint8Array[]> {
  if (pred.kind === "leaf") {
    return scanLeaf(storage, pageCache, pred, options, earlyLimit);
  }
  if (pred.kind === "and") {
    return evaluateAnd(storage, pageCache, pred.children, options);
  }
  // `or`: evaluate children concurrently (query-wide `limitStorage` bounds total
  // in-flight storage requests to MAX_QUERY_CONCURRENCY) and merge sorted lists.
  const lists = await mapBounded(
    pred.children,
    MAX_QUERY_CONCURRENCY,
    (child) => scanPred(storage, pageCache, child, options),
  );
  let acc: Uint8Array[] = [];
  for (const list of lists) {
    acc = mergeSortedKeys(acc, list);
  }
  return acc;
}

function concatBytes(a: Uint8Array, b: Uint8Array): Uint8Array {
  const out = new Uint8Array(a.length + b.length);
  out.set(a, 0);
  out.set(b, a.length);
  return out;
}

function lowerBoundSorted(
  keys: readonly Uint8Array[],
  target: Uint8Array,
): number {
  let lo = 0;
  let hi = keys.length;
  while (lo < hi) {
    const mid = lo + ((hi - lo) >>> 1);
    if (compareBytes(keys[mid]!, target) < 0) lo = mid + 1;
    else hi = mid;
  }
  return lo;
}

function upperBoundSorted(
  keys: readonly Uint8Array[],
  target: Uint8Array,
): number {
  let lo = 0;
  let hi = keys.length;
  while (lo < hi) {
    const mid = lo + ((hi - lo) >>> 1);
    if (compareBytes(keys[mid]!, target) <= 0) lo = mid + 1;
    else hi = mid;
  }
  return lo;
}

function estimateProbeBytes(
  values: readonly Uint8Array[],
  candidates: readonly Uint8Array[],
): number {
  let valBytes = 0;
  for (const v of values) valBytes += v.length;
  let candBytes = 0;
  for (const c of candidates) candBytes += c.length;
  return valBytes * candidates.length + candBytes * values.length;
}

async function probeLeaf(
  storage: Storage,
  pageCache: V3PageCache,
  leaf: CompiledLeaf,
  values: readonly Uint8Array[],
  candidates: readonly Uint8Array[],
  options?: RequestOptions,
): Promise<Uint8Array[]> {
  if (values.length === 0 || candidates.length === 0) return [];

  const keys: Uint8Array[] = new Array(values.length * candidates.length);
  let pos = 0;
  for (const v of values) {
    for (const c of candidates) {
      keys[pos++] = concatBytes(v, c);
    }
  }

  const deltas = overlappingDeltas(leaf.btree.deltas, leaf.lo, leaf.hi);
  const deltaSlices = deltas.map((d) => {
    const start = lowerBoundSorted(keys, d.minKey);
    const end = Math.max(start, upperBoundSorted(keys, d.maxKey));
    return { delta: d, start, end };
  });

  const [baseFound, deltaFoundLists] = await Promise.all([
    findManyInV3Tree(
      storage,
      pageCache,
      leaf.btree.tree,
      V3_INDEX_BASE_TREE_SPEC,
      keys,
      options,
    ),
    mapBounded(
      deltaSlices,
      MAX_QUERY_CONCURRENCY,
      async ({ delta, start, end }) => {
        if (start >= end) return [] as Array<{ j: number; put: boolean }>;
        const slice = keys.slice(start, end);
        const found = await findManyInV3Tree(
          storage,
          pageCache,
          delta.tree,
          V3_INDEX_DELTA_TREE_SPEC,
          slice,
          options,
        );
        const puts: Array<{ j: number; put: boolean }> = [];
        for (let k = 0; k < found.length; k++) {
          const hit = found[k];
          if (hit !== null) {
            puts.push({ j: start + k, put: hit.leaf.isPut(hit.index) });
          }
        }
        return puts;
      },
    ),
  ]);

  const visible = baseFound.map((f) => f !== null);
  for (const list of deltaFoundLists) {
    for (const { j, put } of list) {
      visible[j] = put;
    }
  }

  const keep = new Uint8Array(candidates.length);
  for (let j = 0; j < visible.length; j++) {
    if (visible[j]) {
      keep[j % candidates.length] = 1;
    }
  }

  const matched: Uint8Array[] = [];
  for (let i = 0; i < candidates.length; i++) {
    if (keep[i]) matched.push(candidates[i]!);
  }
  return matched;
}

async function evaluateAnd(
  storage: Storage,
  pageCache: V3PageCache,
  children: readonly CompiledPred[],
  options?: RequestOptions,
): Promise<Uint8Array[]> {
  const estimates = children.map((c) => estimatePred(c));
  const order = children.map((_, i) => i);
  order.sort((a, b) => {
    const ea = estimates[a]!;
    const eb = estimates[b]!;
    if (ea < eb) return -1;
    if (ea > eb) return 1;
    return a - b;
  });

  const useProbe =
    order.length >= 2 && estimates[order[0]!]! * 8n <= estimates[order[1]!]!;

  if (!useProbe) {
    let acc = await scanPred(storage, pageCache, children[order[0]!]!, options);
    for (let k = 1; k < order.length && acc.length > 0; k++) {
      const next = await scanPred(
        storage,
        pageCache,
        children[order[k]!]!,
        options,
      );
      acc = intersectSortedKeys(acc, next);
    }
    return acc;
  }

  const driver = order[0]!;
  const rest = order.slice(1);
  let candidates = await scanPred(
    storage,
    pageCache,
    children[driver]!,
    options,
  );
  if (candidates.length === 0) return candidates;

  // Evaluate non-probeable predicates first, shrinking candidates incrementally
  for (const i of rest) {
    const c = children[i]!;
    if (c.kind === "leaf" && c.values !== null) continue;
    const list = await scanPred(storage, pageCache, c, options);
    candidates = intersectSortedKeys(candidates, list);
    if (candidates.length === 0) return candidates;
  }

  // Probe remaining enumerable leaves sequentially, shrinking candidates at each step
  for (const i of rest) {
    const c = children[i]!;
    if (!(c.kind === "leaf" && c.values !== null)) continue;
    if (
      c.values.length * candidates.length <= MAX_PROBE_KEYS &&
      estimateProbeBytes(c.values, candidates) <= MAX_PROBE_KEY_BYTES
    ) {
      candidates = await probeLeaf(
        storage,
        pageCache,
        c,
        c.values,
        candidates,
        options,
      );
    } else {
      const list = await scanLeaf(storage, pageCache, c, options);
      candidates = intersectSortedKeys(candidates, list);
    }
    if (candidates.length === 0) return candidates;
  }

  return candidates;
}

/**
 * Execute an Icechunk 3 secondary index query against `snapshot`.
 */
export async function runV3Query(
  storage: Storage,
  pageCache: V3PageCache,
  snapshot: ParsedV3Snapshot,
  expr: IndexQueryExpr,
  options?: IndexQueryOptions,
): Promise<IndexQueryResult> {
  options?.signal?.throwIfAborted();
  const output: IndexQueryOutput = options?.output ?? "paths";
  if (
    options?.limit !== undefined &&
    (!Number.isInteger(options.limit) || options.limit < 0)
  ) {
    throw new Error(
      `Invalid query limit: ${options.limit} (must be a nonnegative integer)`,
    );
  }

  const pred = compileQuery(snapshot, expr);

  // Zero-limit short-circuit after compilation/validation (avoids unnecessary I/O)
  if (output !== "count" && options?.limit === 0) {
    return output === "paths"
      ? { type: "paths", paths: [] }
      : { type: "records", records: [] };
  }

  const boundedStorage = limitStorage(storage, MAX_QUERY_CONCURRENCY);

  // Fast path: O(height) rank count for `eq` / `missing` without overlapping deltas
  if (
    output === "count" &&
    pred.kind === "leaf" &&
    pred.eq &&
    overlappingDeltas(pred.btree.deltas, pred.lo, pred.hi).length === 0
  ) {
    const count = await countInV3Tree(
      boundedStorage,
      pageCache,
      pred.btree.tree,
      V3_INDEX_BASE_TREE_SPEC,
      pred.lo,
      pred.hi,
      options,
    );
    if (count > MAX_SAFE_BIGINT) {
      throw new Error(
        `Index query count ${count} exceeds Number.MAX_SAFE_INTEGER`,
      );
    }
    return { type: "count", count: Number(count) };
  }

  const earlyLimit = output !== "count" ? options?.limit : undefined;
  const keys =
    pred.kind === "and"
      ? await evaluateAnd(boundedStorage, pageCache, pred.children, options)
      : await scanPred(boundedStorage, pageCache, pred, options, earlyLimit);

  if (output === "count") {
    return { type: "count", count: keys.length };
  }

  const limited =
    options?.limit !== undefined ? keys.slice(0, options.limit) : keys;

  if (output === "paths") {
    return {
      type: "paths",
      paths: limited.map((k) => pathFromNodeKey(k)),
    };
  }

  // output === "records": batch fetch matching nodes from snapshot.nodes
  const found = await findManyInV3Tree(
    boundedStorage,
    pageCache,
    snapshot.nodes,
    V3_NODES_TREE_SPEC,
    limited,
    options,
  );
  const records: IndexQueryRecord[] = new Array(limited.length);
  for (let i = 0; i < limited.length; i++) {
    const key = limited[i]!;
    const path = pathFromNodeKey(key);
    const hit = found[i];
    if (!hit) {
      throw new Error(
        `Malformed v3 repository: index references missing node "${path}"`,
      );
    }
    const rec = hit.leaf.nodeRecordWithKey(hit.index, key);
    records[i] = { path, rawMetadata: rec.node.userData };
  }
  return { type: "records", records };
}
