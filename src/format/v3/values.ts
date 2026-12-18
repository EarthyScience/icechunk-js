/**
 * Memcomparable index value encodings and index keys for Icechunk 3 B-tree indexes.
 *
 * Wire format matches upstream `icechunk-format/src/v3/values.rs`:
 * - Index keys are `0x00 || node_key` (missing) or `0x01 || enc(value) || node_key` (present).
 * - Value encodings are self-delimiting and preserve total order under unsigned byte comparison.
 */

import { escapeKeySegment, unescapeKeySegment } from "./keys.js";

const SIGN_BIT = 1n << 63n;
const MASK64 = 0xffffffffffffffffn;
const CANONICAL_NAN_BITS = 0x7ff8000000000000n;
const STRING_END = 1;
const MISSING_TAG = 0;
const PRESENT_TAG = 1;

/** Key prefix for missing entries of an index (`[0x00]`). */
export const MISSING_PREFIX = new Uint8Array([MISSING_TAG]);
/** Key prefix for present entries of an index (`[0x01]`). */
export const PRESENT_PREFIX = new Uint8Array([PRESENT_TAG]);

/** Supported scalar value types for Icechunk 3 B-tree indexes. */
export type IndexValueType =
  | "int64"
  | "float64"
  | "timestamp"
  | "bool"
  | "string";

/** Typed value stored in an Icechunk 3 B-tree index. */
export type IndexValue =
  | { type: "int64"; value: bigint }
  | { type: "float64"; value: number }
  | { type: "timestamp"; secs: bigint; nanos: number }
  | { type: "bool"; value: boolean }
  | { type: "string"; value: string };

const textEncoder = new TextEncoder();
const textDecoder = new TextDecoder("utf-8", { fatal: true, ignoreBOM: true });

// Reusable 8-byte scratch for float64 <-> IEEE-754 bit conversion
const f64Buf = new ArrayBuffer(8);
const f64View = new DataView(f64Buf);

function float64ToBits(v: number): bigint {
  f64View.setFloat64(0, v, false);
  return f64View.getBigUint64(0, false);
}

function bitsToFloat64(bits: bigint): number {
  f64View.setBigUint64(0, bits, false);
  return f64View.getFloat64(0, false);
}

function writeU64BEBytes(out: number[], v: bigint): void {
  const u = BigInt.asUintN(64, v);
  out.push(
    Number((u >> 56n) & 0xffn),
    Number((u >> 48n) & 0xffn),
    Number((u >> 40n) & 0xffn),
    Number((u >> 32n) & 0xffn),
    Number((u >> 24n) & 0xffn),
    Number((u >> 16n) & 0xffn),
    Number((u >> 8n) & 0xffn),
    Number(u & 0xffn),
  );
}

function readU64BEBytes(buf: Uint8Array, offset: number): bigint {
  let v = 0n;
  for (let i = 0; i < 8; i++) {
    v = (v << 8n) | BigInt(buf[offset + i]!);
  }
  return v;
}

function encodeI64(v: bigint, out: number[]): void {
  const u = BigInt.asUintN(64, v) ^ SIGN_BIT;
  writeU64BEBytes(out, u);
}

function decodeI64(buf: Uint8Array, offset: number): bigint {
  const u = readU64BEBytes(buf, offset) ^ SIGN_BIT;
  return BigInt.asIntN(64, u);
}

function encodeF64Bits(v: number): bigint {
  let bits: bigint;
  if (Number.isNaN(v)) {
    bits = CANONICAL_NAN_BITS;
  } else if (v === 0) {
    // Canonicalize -0.0 to +0.0
    bits = 0n;
  } else {
    bits = float64ToBits(v);
  }
  return (bits & SIGN_BIT) !== 0n ? ~bits & MASK64 : bits ^ SIGN_BIT;
}

function decodeF64(buf: Uint8Array, offset: number): number {
  const raw = readU64BEBytes(buf, offset);
  const bits = (raw & SIGN_BIT) !== 0n ? raw ^ SIGN_BIT : ~raw & MASK64;
  const v = bitsToFloat64(bits);
  if (encodeF64Bits(v) !== raw) {
    throw new Error("Non-canonical float64 in index value");
  }
  return v;
}

/**
 * Append the self-delimiting, memcomparable encoding of `val` into `out`.
 */
export function encodeIndexValueInto(val: IndexValue, out: number[]): void {
  switch (val.type) {
    case "int64":
      encodeI64(val.value, out);
      return;
    case "float64":
      writeU64BEBytes(out, encodeF64Bits(val.value));
      return;
    case "timestamp": {
      if (
        !Number.isInteger(val.nanos) ||
        val.nanos < 0 ||
        val.nanos >= 1_000_000_000
      ) {
        throw new Error(`Invalid timestamp nanos: ${val.nanos}`);
      }
      encodeI64(val.secs, out);
      out.push(
        (val.nanos >>> 24) & 0xff,
        (val.nanos >>> 16) & 0xff,
        (val.nanos >>> 8) & 0xff,
        val.nanos & 0xff,
      );
      return;
    }
    case "bool":
      out.push(val.value ? 1 : 0);
      return;
    case "string": {
      const bytes = textEncoder.encode(val.value);
      const escaped = escapeKeySegment(bytes);
      for (let i = 0; i < escaped.length; i++) {
        out.push(escaped[i]!);
      }
      out.push(0, STRING_END);
      return;
    }
  }
}

/**
 * Encode an `IndexValue` to its memcomparable byte sequence.
 */
export function encodeIndexValue(val: IndexValue): Uint8Array {
  const out: number[] = [];
  encodeIndexValueInto(val, out);
  return new Uint8Array(out);
}

/**
 * Decode a single memcomparable `IndexValue` of type `vt` at the start of `buf`.
 * Rejects non-canonical float64 encodings, invalid timestamps, invalid bools, and
 * malformed strings.
 */
export function decodeIndexValue(
  vt: IndexValueType,
  buf: Uint8Array,
): { value: IndexValue; bytesRead: number } {
  switch (vt) {
    case "int64": {
      if (buf.length < 8) {
        throw new Error(`int64 value truncated (${buf.length} bytes, need 8)`);
      }
      return {
        value: { type: "int64", value: decodeI64(buf, 0) },
        bytesRead: 8,
      };
    }
    case "float64": {
      if (buf.length < 8) {
        throw new Error(
          `float64 value truncated (${buf.length} bytes, need 8)`,
        );
      }
      return {
        value: { type: "float64", value: decodeF64(buf, 0) },
        bytesRead: 8,
      };
    }
    case "timestamp": {
      if (buf.length < 12) {
        throw new Error(
          `timestamp value truncated (${buf.length} bytes, need 12)`,
        );
      }
      const secs = decodeI64(buf, 0);
      const nanos =
        ((buf[8]! << 24) | (buf[9]! << 16) | (buf[10]! << 8) | buf[11]!) >>> 0;
      if (nanos >= 1_000_000_000) {
        throw new Error(`Invalid timestamp nanos: ${nanos}`);
      }
      return { value: { type: "timestamp", secs, nanos }, bytesRead: 12 };
    }
    case "bool": {
      if (buf.length < 1) {
        throw new Error("bool value truncated (0 bytes, need 1)");
      }
      const b = buf[0]!;
      if (b !== 0 && b !== 1) {
        throw new Error(`Invalid bool value byte: ${b}`);
      }
      return { value: { type: "bool", value: b === 1 }, bytesRead: 1 };
    }
    case "string": {
      const { bytes, nextPos, terminator } = unescapeKeySegment(buf, 0);
      if (terminator !== STRING_END) {
        throw new Error(
          `String value terminated with ${terminator}, expected 0x00 0x01`,
        );
      }
      let str: string;
      try {
        str = textDecoder.decode(bytes);
      } catch {
        throw new Error("Index string value is not valid UTF-8");
      }
      return { value: { type: "string", value: str }, bytesRead: nextPos };
    }
  }
}

/**
 * `0x01 || enc(value)`: the key prefix of all index entries holding `value`.
 */
export function indexValuePrefix(val: IndexValue): Uint8Array {
  const out: number[] = [PRESENT_TAG];
  encodeIndexValueInto(val, out);
  return new Uint8Array(out);
}

/**
 * `0x01 || enc(value) || nodeKey`, or `0x00 || nodeKey` for a missing entry.
 */
export function encodeIndexKey(
  val: IndexValue | null,
  nodeKey: Uint8Array,
): Uint8Array {
  const prefix = val !== null ? indexValuePrefix(val) : MISSING_PREFIX;
  const out = new Uint8Array(prefix.length + nodeKey.length);
  out.set(prefix, 0);
  out.set(nodeKey, prefix.length);
  return out;
}

/**
 * Split an index key into its decoded value (`null` for missing) and its trailing `nodeKey`.
 */
export function splitIndexKey(
  vt: IndexValueType,
  key: Uint8Array,
): { value: IndexValue | null; nodeKey: Uint8Array } {
  if (key.length === 0) {
    throw new Error("Empty index key");
  }
  const tag = key[0]!;
  if (tag === MISSING_TAG) {
    return { value: null, nodeKey: key.subarray(1) };
  }
  if (tag === PRESENT_TAG) {
    const rest = key.subarray(1);
    const { value, bytesRead } = decodeIndexValue(vt, rest);
    return { value, nodeKey: rest.subarray(bytesRead) };
  }
  throw new Error(`Invalid index key tag: ${tag}`);
}
