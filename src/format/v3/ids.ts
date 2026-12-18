/**
 * Icechunk 3 object IDs and fan-out storage paths.
 */

import { PATHS } from "../constants.js";
import { encodeBase32, encodeObjectId12 } from "../object-id.js";
import { sha256 } from "./sha256.js";

/** Byte length of a v3 NodeId or IndexId (16-byte CommitStamp + 4-byte counter). */
export const V3_NODE_ID_LEN = 20;

/** Byte length of a v3 WriterId. */
export const V3_WRITER_ID_LEN = 16;

/** Byte length of a v3 CommitStamp. */
export const V3_STAMP_LEN = 16;

/** Write an unsigned 64-bit integer in big-endian byte order. */
export function writeU64BE(
  buf: Uint8Array,
  offset: number,
  value: bigint,
): void {
  const view = new DataView(buf.buffer, buf.byteOffset + offset, 8);
  view.setUint32(0, Number((value >> 32n) & 0xffffffffn), false);
  view.setUint32(4, Number(value & 0xffffffffn), false);
}

/** Read an unsigned 64-bit integer in big-endian byte order. */
export function readU64BE(buf: Uint8Array, offset: number): bigint {
  const view = new DataView(buf.buffer, buf.byteOffset + offset, 8);
  const hi = BigInt(view.getUint32(0, false));
  const lo = BigInt(view.getUint32(4, false));
  return (hi << 32n) | lo;
}

/**
 * Fan-out key `<name[0..2]>/<name[2..4]>/<name>` under `dir`.
 * Used for tree pages and native v3 chunks.
 */
export function fanoutPath(dir: string, name: string): string {
  const xx = name.slice(0, 2);
  const yy = name.slice(2, 4);
  return `${dir}/${xx}/${yy}/${name}`;
}

/**
 * Storage path for a v3 snapshot: `snapshots/<xx>/<yy>/<id>`, where `xx` and
 * `yy` come from characters 10..14 of the Crockford Base32 ID (the random half).
 */
export function snapshotPathV3(id: Uint8Array | string): string {
  const name = typeof id === "string" ? id : encodeObjectId12(id);
  const xx = name.slice(10, 12);
  const yy = name.slice(12, 14);
  return `${PATHS.SNAPSHOTS}/${xx}/${yy}/${name}`;
}

/**
 * Storage path for a v3 catalog root version `n`:
 * `catalog/roots/<xx>/<yy>/<n>`, where `xx` and `yy` are the first 4 characters
 * of Crockford Base32 of `SHA-256(n as u64 BE)[0..3]`.
 */
export function catalogRootPath(n: bigint): string {
  if (n < 0n || n > 0xffffffffffffffffn) {
    throw new Error(`Invalid catalog version number: ${n}`);
  }
  const be = new Uint8Array(8);
  writeU64BE(be, 0, n);
  const digest = sha256(be);
  const hash = encodeBase32(digest.subarray(0, 3));
  const xx = hash.slice(0, 2);
  const yy = hash.slice(2, 4);
  return `${PATHS.CATALOG_ROOTS}/${xx}/${yy}/${n.toString()}`;
}

/**
 * Compute the 44-character Crockford Base32 name of a v3 native chunk:
 * `Base32(H3 || writer || seq_u64_be)` where `H3 = SHA-256(writer || seq_u64_be)[0..3]`.
 */
export function chunkNameV3(writer: Uint8Array, seq: bigint): string {
  if (writer.length !== V3_WRITER_ID_LEN) {
    throw new Error(
      `Invalid WriterId16: expected ${V3_WRITER_ID_LEN} bytes, got ${writer.length}`,
    );
  }
  const key = new Uint8Array(27);
  key.set(writer, 3);
  writeU64BE(key, 19, seq);
  const digest = sha256(key.subarray(3, 27));
  key.set(digest.subarray(0, 3), 0);
  return encodeBase32(key);
}

/** Storage path for a v3 native chunk: `chunks/<xx>/<yy>/<chunkName>`. */
export function chunkPathV3(writer: Uint8Array, seq: bigint): string {
  return fanoutPath(PATHS.CHUNKS, chunkNameV3(writer, seq));
}

/** Parsed contents of `catalog/created`. */
export interface CatalogCreated {
  n: bigint;
  token: Uint8Array;
}

const CANONICAL_DECIMAL_RE = /^(?:0|[1-9][0-9]*)$/;
const HEX24_RE = /^[0-9a-f]{24}$/;

/**
 * Parse `catalog/created`: `<canonical_decimal_u64> <24_lowercase_hex_chars>`.
 */
export function parseCatalogCreated(bytes: Uint8Array): CatalogCreated {
  const text = new TextDecoder("utf-8", {
    fatal: true,
    ignoreBOM: true,
  }).decode(bytes);
  const space = text.indexOf(" ");
  if (space === -1) {
    if (CANONICAL_DECIMAL_RE.test(text)) {
      throw new Error(
        `Unsupported pre-alpha Icechunk 3 catalog/created ("${text}" without 24-char hex token); current Icechunk 3 format requires "<version> <token>"`,
      );
    }
    throw new Error(`Malformed catalog/created: missing space separator`);
  }
  const nStr = text.slice(0, space);
  const tokenHex = text.slice(space + 1);
  if (!CANONICAL_DECIMAL_RE.test(nStr)) {
    throw new Error(`Malformed catalog/created: invalid version "${nStr}"`);
  }
  const n = BigInt(nStr);
  if (n > 0xffffffffffffffffn) {
    throw new Error(`Malformed catalog/created: version ${n} overflows u64`);
  }
  if (!HEX24_RE.test(tokenHex)) {
    throw new Error(`Malformed catalog/created: invalid token "${tokenHex}"`);
  }
  const token = new Uint8Array(12);
  for (let i = 0; i < 12; i++) {
    token[i] = parseInt(tokenHex.slice(2 * i, 2 * i + 2), 16);
  }
  return { n, token };
}
