/**
 * Icechunk 3 node keys and chunk-refs keys (`icechunk-format/src/v3/keys.rs`).
 *
 * Node keys encode `(parent_segments, name)` with:
 * - `0x00 0x01` (CHILD) before the node name
 * - `0x00 0x02` (GROUP) after each parent segment
 * - `0x00 0xFF` for a literal NUL byte inside a segment
 * The root `"/"` has the empty key `[]`.
 */

import { V3_NODE_ID_LEN } from "./ids.js";

const CHILD_SEP_1 = 0x01;
const GROUP_SEP_2 = 0x02;
const ESCAPED_NUL = 0xff;

const utf8Encoder = new TextEncoder();
const utf8Decoder = new TextDecoder("utf-8", { fatal: true, ignoreBOM: true });

/** Escape NUL bytes (`0x00` -> `0x00 0xFF`) for memcomparable key segments. */
export function escapeKeySegment(bytes: Uint8Array): Uint8Array {
  const out: number[] = [];
  escapeInto(out, bytes);
  return new Uint8Array(out);
}

/** Unescape a key segment starting at `start`, stopping at any `0x00 <non-0xFF>` terminator. */
export function unescapeKeySegment(
  buf: Uint8Array,
  start: number,
): { bytes: Uint8Array; nextPos: number; terminator: number | null } {
  const state = { pos: start };
  const { bytes, term } = unescape(buf, state);
  return { bytes, nextPos: state.pos, terminator: term };
}

function escapeInto(out: number[], bytes: Uint8Array): void {
  for (let i = 0; i < bytes.length; i++) {
    const b = bytes[i];
    out.push(b);
    if (b === 0) {
      out.push(ESCAPED_NUL);
    }
  }
}

function unescape(
  buf: Uint8Array,
  state: { pos: number },
): { bytes: Uint8Array; term: number | null } {
  const out: number[] = [];
  while (state.pos < buf.length) {
    const b = buf[state.pos++];
    if (b !== 0) {
      out.push(b);
      continue;
    }
    if (state.pos >= buf.length) {
      throw new Error(
        `Malformed v3 key: escaped name ends in lone 0x00 at ${state.pos - 1}`,
      );
    }
    const next = buf[state.pos++];
    if (next === ESCAPED_NUL) {
      out.push(0);
    } else {
      return { bytes: new Uint8Array(out), term: next };
    }
  }
  return { bytes: new Uint8Array(out), term: null };
}

function splitPathSegments(path: string): string[] {
  const normalized = path.startsWith("/") ? path : `/${path}`;
  return normalized.split("/").filter((s) => s.length > 0);
}

/** `E(P)`: each segment of `group` followed by `00 02`. `E("/")` is empty. */
export function groupPrefix(group: string): Uint8Array {
  const segs = splitPathSegments(group);
  const out: number[] = [];
  for (const seg of segs) {
    escapeInto(out, utf8Encoder.encode(seg));
    out.push(0x00, GROUP_SEP_2);
  }
  return new Uint8Array(out);
}

/** `E(P) || 00 01`: the prefix of the keys of `group`'s direct children. */
export function childrenPrefix(group: string): Uint8Array {
  const prefix = groupPrefix(group);
  const out = new Uint8Array(prefix.length + 2);
  out.set(prefix, 0);
  out[prefix.length] = 0x00;
  out[prefix.length + 1] = CHILD_SEP_1;
  return out;
}

/** Encode a Zarr path as a v3 node key. `nodeKey("/")` is empty. */
export function nodeKey(path: string): Uint8Array {
  const segs = splitPathSegments(path);
  if (segs.length === 0) {
    return new Uint8Array(0);
  }
  const out: number[] = [];
  for (let i = 0; i < segs.length - 1; i++) {
    escapeInto(out, utf8Encoder.encode(segs[i]));
    out.push(0x00, GROUP_SEP_2);
  }
  out.push(0x00, CHILD_SEP_1);
  escapeInto(out, utf8Encoder.encode(segs[segs.length - 1]));
  return new Uint8Array(out);
}

/** Decode a v3 node key back to a normalized Zarr path (starting with `"/"`). */
export function pathFromNodeKey(key: Uint8Array): string {
  if (key.length === 0) {
    return "/";
  }

  let result = "";
  const pushSegment = (bytes: Uint8Array): void => {
    let seg: string;
    try {
      seg = utf8Decoder.decode(bytes);
    } catch {
      throw new Error("Malformed v3 node key: segment is not valid UTF-8");
    }
    if (seg.length === 0 || seg === "." || seg === ".." || seg.includes("/")) {
      throw new Error(`Malformed v3 node key: invalid segment "${seg}"`);
    }
    result += `/${seg}`;
  };

  const state = { pos: 0 };
  while (true) {
    const start = state.pos;
    const { bytes: seg, term } = unescape(key, state);
    if (term === GROUP_SEP_2) {
      pushSegment(seg);
    } else if (term === CHILD_SEP_1 && state.pos === start + 2) {
      const { bytes: name, term: afterName } = unescape(key, state);
      if (afterName !== null) {
        throw new Error("Malformed v3 node key: separator after node name");
      }
      pushSegment(name);
      break;
    } else {
      throw new Error(`Malformed v3 node key: unexpected separator ${term}`);
    }
  }

  return result;
}

/**
 * Least byte string strictly greater than every byte string with `prefix`,
 * or `null` if `prefix` is empty or all `0xFF`.
 */
export function prefixSuccessor(prefix: Uint8Array): Uint8Array | null {
  let last = -1;
  for (let i = prefix.length - 1; i >= 0; i--) {
    if (prefix[i] !== 0xff) {
      last = i;
      break;
    }
  }
  if (last === -1) return null;
  const out = prefix.slice(0, last + 1);
  out[last] += 1;
  return out;
}

/** Validate that `order` is a permutation of `0..ndim-1`. */
export function isValidKeyOrder(
  order: readonly number[],
  ndim: number,
): boolean {
  if (order.length !== ndim) return false;
  const seen = new Uint8Array(ndim);
  for (let i = 0; i < ndim; i++) {
    const d = order[i];
    if (d < 0 || d >= ndim || seen[d] !== 0) return false;
    seen[d] = 1;
  }
  return true;
}

/**
 * Encode a v3 chunk-refs tree key:
 * `nodeId20 || c[order[0]] || ... || c[order[ndim-1]]` (each coord u32 BE).
 * When `keyOrder` is null, dimensions are stored in C order (`0..ndim-1`).
 */
export function chunkRefsKey(
  nodeId: Uint8Array,
  coords: readonly number[],
  keyOrder: readonly number[] | null,
): Uint8Array {
  if (nodeId.length !== V3_NODE_ID_LEN) {
    throw new Error(
      `Invalid v3 NodeId: expected ${V3_NODE_ID_LEN} bytes, got ${nodeId.length}`,
    );
  }
  const ndim = coords.length;
  if (keyOrder !== null && !isValidKeyOrder(keyOrder, ndim)) {
    throw new Error(
      `Key order [${keyOrder.join(",")}] is not a permutation of ${ndim} dimensions`,
    );
  }
  const out = new Uint8Array(V3_NODE_ID_LEN + 4 * ndim);
  out.set(nodeId, 0);
  const view = new DataView(out.buffer);
  for (let i = 0; i < ndim; i++) {
    const dim = keyOrder !== null ? keyOrder[i] : i;
    const c = coords[dim];
    if (!Number.isInteger(c) || c < 0 || c > 0xffffffff) {
      throw new Error(`Invalid chunk coordinate: ${c}`);
    }
    view.setUint32(V3_NODE_ID_LEN + 4 * i, c, false);
  }
  return out;
}
