/**
 * Icechunk 3 node record & array_meta decoding (`icechunk-format/src/v3/record.rs`
 * and `icechunk/src/ic3/read.rs`).
 */

import type {
  ChunkPayload,
  DimensionShape,
  NodeSnapshot,
} from "../flatbuffers/types.js";
import { V3_STAMP_LEN } from "./ids.js";
import { isValidKeyOrder } from "./keys.js";
import { getUvarintNumber, getUvarintU32 } from "./varint.js";

export const NODE_TYPE_GROUP = 0;
export const NODE_TYPE_ARRAY = 1;

const PLACEMENT_IN_TREE = 0;
const PLACEMENT_DENSE = 1;
const PLACEMENT_SPARSE = 2;

const utf8Decoder = new TextDecoder("utf-8", { fatal: true, ignoreBOM: true });

export type V3RefPlacement =
  | { type: "in_tree" }
  | { type: "dense"; block: number }
  | { type: "sparse"; block: number; coords: number[][] };

export interface V3ArrayMetaEntry {
  shape: DimensionShape[];
  numChunks: number[];
  dimensionNames: (string | null)[];
  keyOrder: number[] | null;
  refsStamp: Uint8Array | null;
  placement: V3RefPlacement;
}

export type V3RecordRefs =
  | { type: "in_tree" }
  | { type: "dense"; refs: ChunkPayload[] }
  | { type: "sparse"; coords: number[][]; refs: ChunkPayload[] };

export interface V3ArrayMeta {
  shape: DimensionShape[];
  numChunks: number[];
  dimensionNames: (string | null)[];
  keyOrder: number[] | null;
  refsStamp: Uint8Array | null;
  refs: V3RecordRefs;
}

export interface V3NodeRecord {
  key: Uint8Array;
  node: NodeSnapshot;
  arrayMeta: V3ArrayMeta | null;
}

/** Compare two coordinate tuples in key order (dimension `order[0]` first). */
export function compareCoordsInKeyOrder(
  a: readonly number[],
  b: readonly number[],
  keyOrder: readonly number[] | null,
): number {
  const ndim = a.length;
  for (let i = 0; i < ndim; i++) {
    const dim = keyOrder !== null ? keyOrder[i] : i;
    if (a[dim] !== b[dim]) return a[dim] - b[dim];
  }
  return 0;
}

/** Compute the total chunk count in `numChunks` grid, or null on overflow. */
export function gridLen(numChunks: readonly number[]): number | null {
  let acc = 1;
  for (let i = 0; i < numChunks.length; i++) {
    acc *= numChunks[i];
    if (!Number.isSafeInteger(acc)) return null;
  }
  return acc;
}

/** Whether `coords` falls inside `meta`'s chunk grid. */
export function coordsInGrid(
  meta: Pick<V3ArrayMeta, "numChunks">,
  coords: readonly number[],
): boolean {
  if (coords.length !== meta.numChunks.length) return false;
  for (let i = 0; i < coords.length; i++) {
    const c = coords[i];
    if (!Number.isInteger(c) || c < 0 || c >= meta.numChunks[i]) {
      return false;
    }
  }
  return true;
}

/** Position of `coords` in a dense in-record refs block (in key order). */
export function densePosition(
  meta: Pick<V3ArrayMeta, "numChunks" | "keyOrder">,
  coords: readonly number[],
): number {
  const ndim = meta.numChunks.length;
  let pos = 0;
  for (let i = 0; i < ndim; i++) {
    const dim = meta.keyOrder !== null ? meta.keyOrder[i] : i;
    pos = pos * meta.numChunks[dim] + coords[dim];
  }
  return pos;
}

/** Look up `coords` in a sparse in-record refs list using binary search in key order. */
export function findSparseRef(
  coords: readonly number[],
  sparseCoords: readonly number[][],
  refs: readonly ChunkPayload[],
  keyOrder: readonly number[] | null,
): ChunkPayload | null {
  let lo = 0;
  let hi = sparseCoords.length - 1;
  while (lo <= hi) {
    const mid = (lo + hi) >>> 1;
    const cmp = compareCoordsInKeyOrder(sparseCoords[mid], coords, keyOrder);
    if (cmp === 0) return refs[mid];
    if (cmp < 0) lo = mid + 1;
    else hi = mid - 1;
  }
  return null;
}

/** Decode a single `array_meta` entry from a `NodeLeaf`. */
export function parseArrayMeta(buf: Uint8Array): V3ArrayMetaEntry {
  const cursor = { pos: 0 };
  const remaining = () => buf.length - cursor.pos;
  const readByte = (): number => {
    if (remaining() < 1) {
      throw new Error("Malformed v3 array_meta: unexpected end of buffer");
    }
    return buf[cursor.pos++];
  };
  const readFlag = (): boolean => {
    const b = readByte();
    if (b === 0) return false;
    if (b === 1) return true;
    throw new Error(`Malformed v3 array_meta: invalid presence byte ${b}`);
  };
  const readBytes = (n: number): Uint8Array => {
    if (n > remaining()) {
      throw new Error(`Malformed v3 array_meta: ${n} bytes past end`);
    }
    const slice = buf.subarray(cursor.pos, cursor.pos + n);
    cursor.pos += n;
    return slice;
  };

  const ndim = getUvarintNumber(buf, cursor);
  if (ndim * 2 > remaining()) {
    throw new Error(
      `Malformed v3 array_meta: ${ndim} dimensions in ${buf.length} bytes`,
    );
  }

  const shape: DimensionShape[] = new Array(ndim);
  const numChunks: number[] = new Array(ndim);
  for (let i = 0; i < ndim; i++) {
    const arrayLength = getUvarintNumber(buf, cursor);
    const nChunks = getUvarintU32(buf, cursor);
    numChunks[i] = nChunks;
    shape[i] = {
      arrayLength,
      chunkLength: nChunks > 0 ? Math.ceil(arrayLength / nChunks) : 0,
      numChunks: nChunks,
    };
  }

  let dimensionNames: (string | null)[] = [];
  if (readFlag()) {
    const count = getUvarintNumber(buf, cursor);
    if (count > remaining()) {
      throw new Error(
        `Malformed v3 array_meta: ${count} dimension names exceed remaining bytes`,
      );
    }
    dimensionNames = new Array(count);
    for (let i = 0; i < count; i++) {
      const len = getUvarintNumber(buf, cursor);
      if (len === 0) {
        dimensionNames[i] = null;
      } else {
        dimensionNames[i] = utf8Decoder.decode(readBytes(len - 1));
      }
    }
  }

  let keyOrder: number[] | null = null;
  if (readFlag()) {
    const order: number[] = new Array(ndim);
    for (let i = 0; i < ndim; i++) {
      const d = getUvarintNumber(buf, cursor);
      if (d > 255) {
        throw new Error(`Malformed v3 array_meta: key order dimension ${d}`);
      }
      order[i] = d;
    }
    if (!isValidKeyOrder(order, ndim)) {
      throw new Error(
        `Malformed v3 array_meta: key order [${order.join(",")}] is not a permutation of ${ndim} dimensions`,
      );
    }
    keyOrder = order;
  }

  let refsStamp: Uint8Array | null = null;
  if (readFlag()) {
    refsStamp = readBytes(V3_STAMP_LEN).slice();
  }

  const placementByte = readByte();
  let placement: V3RefPlacement;
  if (placementByte === PLACEMENT_IN_TREE) {
    placement = { type: "in_tree" };
  } else if (placementByte === PLACEMENT_DENSE) {
    const block = getUvarintU32(buf, cursor);
    placement = { type: "dense", block };
  } else if (placementByte === PLACEMENT_SPARSE) {
    const block = getUvarintU32(buf, cursor);
    const count = getUvarintNumber(buf, cursor);
    const coords: number[][] = [];
    for (let i = 0; i < count; i++) {
      const c: number[] = new Array(ndim);
      for (let d = 0; d < ndim; d++) {
        c[d] = getUvarintU32(buf, cursor);
      }
      if (
        coords.length > 0 &&
        compareCoordsInKeyOrder(coords[coords.length - 1], c, keyOrder) >= 0
      ) {
        throw new Error(
          `Malformed v3 array_meta: sparse coordinates do not ascend in key order`,
        );
      }
      coords.push(c);
    }
    placement = { type: "sparse", block, coords };
  } else {
    throw new Error(
      `Malformed v3 array_meta: unknown placement ${placementByte}`,
    );
  }

  if (remaining() !== 0) {
    throw new Error(`Malformed v3 array_meta: ${remaining()} trailing bytes`);
  }

  return {
    shape,
    numChunks,
    dimensionNames,
    keyOrder,
    refsStamp,
    placement,
  };
}
