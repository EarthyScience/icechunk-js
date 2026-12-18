/**
 * Minimal unsigned LEB128 varints, zigzag decoding, and byte comparisons
 * matching Icechunk 3 (`icechunk-format/src/v3/varint.rs`).
 */

const MAX_VARINT_LEN = 10;

/** Cursor passed by reference to varint/binary decoders. */
export interface ByteCursor {
  pos: number;
}

/**
 * Read a minimal unsigned LEB128 varint (u64) from `buf` at `cursor.pos`.
 * Rejects truncated, >10 byte, non-minimal, and overflowing encodings.
 */
export function getUvarint(buf: Uint8Array, cursor: ByteCursor): bigint {
  const start = cursor.pos;
  let v = 0n;
  for (let i = 0; i < MAX_VARINT_LEN; i++) {
    if (start + i >= buf.length) {
      throw new Error(
        `Varint at ${start} ends past buffer length ${buf.length}`,
      );
    }
    const b = buf[start + i];
    if (i === MAX_VARINT_LEN - 1 && b > 1) {
      throw new Error(`Varint at ${start} overflows u64`);
    }
    v |= BigInt(b & 0x7f) << BigInt(7 * i);
    if (b < 0x80) {
      if (b === 0 && i > 0) {
        throw new Error(`Non-minimal varint at ${start}`);
      }
      cursor.pos = start + i + 1;
      return v;
    }
  }
  throw new Error(`Varint at ${start} longer than ${MAX_VARINT_LEN} bytes`);
}

/** Read a minimal unsigned LEB128 varint as a safe JS integer. */
export function getUvarintNumber(buf: Uint8Array, cursor: ByteCursor): number {
  const v = getUvarint(buf, cursor);
  if (v > BigInt(Number.MAX_SAFE_INTEGER)) {
    throw new Error(`Varint ${v} exceeds safe integer range`);
  }
  return Number(v);
}

/** Read a minimal unsigned LEB128 varint validated to fit in u32. */
export function getUvarintU32(buf: Uint8Array, cursor: ByteCursor): number {
  const v = getUvarint(buf, cursor);
  if (v > 0xffffffffn) {
    throw new Error(`Varint ${v} exceeds u32`);
  }
  return Number(v);
}

/**
 * Decode a 64-bit zigzag-encoded unsigned value back to a signed 64-bit bigint:
 * `0, 1, 2, 3, ... -> 0, -1, 1, -2, ...`
 */
export function unzigzag(v: bigint): bigint {
  return (v >> 1n) ^ -(v & 1n);
}

/** Unsigned lexicographic byte array comparison (<0, 0, >0). */
export function compareBytes(a: Uint8Array, b: Uint8Array): number {
  const len = Math.min(a.length, b.length);
  for (let i = 0; i < len; i++) {
    if (a[i] !== b[i]) return a[i] - b[i];
  }
  return a.length - b.length;
}

/** Check exact byte-for-byte equality of two Uint8Arrays. */
export function bytesEqual(a: Uint8Array, b: Uint8Array): boolean {
  if (a.length !== b.length) return false;
  for (let i = 0; i < a.length; i++) {
    if (a[i] !== b[i]) return false;
  }
  return true;
}
