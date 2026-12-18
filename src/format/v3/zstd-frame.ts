/**
 * Strict Zstandard single-frame validation and XXH64 content checksum verification
 * for Icechunk 3 envelopes.
 *
 * Icechunk 3 requires every metadata object (snapshots, pages, repo info) to be
 * compressed as a single Zstandard frame that:
 * - Declares a Frame_Content_Size <= decodedCap
 * - Uses a bounded window size <= min(decodedCap, MAX_V3_ZSTD_WINDOW_BYTES)
 * - Sets the Content_Checksum_flag (low 32 bits of XXH64 over decoded bytes)
 * - Has no trailing bytes / concatenated frames
 * - Produces the exact declared number of decoded bytes during block decoding
 * - Matches the 32-bit XXH64 content checksum
 */

import { Decompress as FzstdDecompress } from "../../vendor/fzstd/index.js";

/** Default decoded-size cap for Icechunk 3 objects (256 MiB). */
export const DEFAULT_V3_DECODED_CAP = 256 * 1024 * 1024;

/** Maximum allowed Zstandard window size (128 MiB, Zstd standard max windowLog 27). */
export const MAX_V3_ZSTD_WINDOW_BYTES = 128 * 1024 * 1024;

const ZSTD_MAX_BLOCK_SIZE = 128 * 1024;
const ZSTD_MAGIC_0 = 0x28;
const ZSTD_MAGIC_1 = 0xb5;
const ZSTD_MAGIC_2 = 0x2f;
const ZSTD_MAGIC_3 = 0xfd;

// XXH64 64-bit prime constants split into unsigned 32-bit (hi, lo) limbs
const P1_HI = 0x9e3779b1;
const P1_LO = 0x85ebca87;
const P1_LO0 = P1_LO & 0xffff;
const P1_LO1 = P1_LO >>> 16;

const P2_HI = 0xc2b2ae3d;
const P2_LO = 0x27d4eb4f;
const P2_LO0 = P2_LO & 0xffff;
const P2_LO1 = P2_LO >>> 16;

const P3_HI = 0x165667b1;
const P3_LO = 0x9e3779f9;
const P3_LO0 = P3_LO & 0xffff;
const P3_LO1 = P3_LO >>> 16;

const P4_HI = 0x85ebca77;
const P4_LO = 0xc2b2ae63;

const P5_HI = 0x27d4eb2f;
const P5_LO = 0x165667c5;
const P5_LO0 = P5_LO & 0xffff;
const P5_LO1 = P5_LO >>> 16;

function readU32LE(buf: Uint8Array, offset: number): number {
  return (
    (buf[offset]! |
      (buf[offset + 1]! << 8) |
      (buf[offset + 2]! << 16) |
      (buf[offset + 3]! << 24)) >>>
    0
  );
}

function readU64LE(buf: Uint8Array, offset: number): bigint {
  const lo = readU32LE(buf, offset);
  const hi = readU32LE(buf, offset + 4);
  return (BigInt(hi) << 32n) | BigInt(lo);
}

// Reusable 2-element scratch output for 64-bit limb helpers (zero allocations)
let tmpLo = 0;
let tmpHi = 0;

function mul64(
  aLo: number,
  aHi: number,
  bLo0: number,
  bLo1: number,
  bLo: number,
  bHi: number,
): void {
  const a00 = aLo & 0xffff;
  const a16 = aLo >>> 16;
  const m00 = a00 * bLo0;
  const m16a = a16 * bLo0;
  const m16b = a00 * bLo1;
  const mid = (m00 >>> 16) + (m16a & 0xffff) + (m16b & 0xffff);
  tmpLo = ((mid << 16) | (m00 & 0xffff)) >>> 0;
  tmpHi =
    ((mid >>> 16) +
      (m16a >>> 16) +
      (m16b >>> 16) +
      Math.imul(a16, bLo1) +
      Math.imul(aLo, bHi) +
      Math.imul(aHi, bLo)) >>>
    0;
}

function xxh64Round32(
  accLo: number,
  accHi: number,
  inLo: number,
  inHi: number,
): void {
  mul64(inLo, inHi, P2_LO0, P2_LO1, P2_LO, P2_HI);
  const sLo = (accLo + tmpLo) >>> 0;
  const sHi = (accHi + tmpHi + (sLo < accLo ? 1 : 0)) >>> 0;
  const rLo = ((sLo << 31) | (sHi >>> 1)) >>> 0;
  const rHi = ((sHi << 31) | (sLo >>> 1)) >>> 0;
  mul64(rLo, rHi, P1_LO0, P1_LO1, P1_LO, P1_HI);
}

function xxh64MergeRound32(
  accLo: number,
  accHi: number,
  vLo: number,
  vHi: number,
): void {
  xxh64Round32(0, 0, vLo, vHi);
  const xLo = (accLo ^ tmpLo) >>> 0;
  const xHi = (accHi ^ tmpHi) >>> 0;
  mul64(xLo, xHi, P1_LO0, P1_LO1, P1_LO, P1_HI);
  const outLo = (tmpLo + P4_LO) >>> 0;
  const outHi = (tmpHi + P4_HI + (outLo < tmpLo ? 1 : 0)) >>> 0;
  tmpLo = outLo;
  tmpHi = outHi;
}

function xxh64Limbs(data: Uint8Array, seedLo: number, seedHi: number): void {
  const len = data.length;
  let pos = 0;
  let hLo: number;
  let hHi: number;

  if (len >= 32) {
    let v1Lo = (seedLo + P1_LO) >>> 0;
    let v1Hi = (seedHi + P1_HI + (v1Lo < seedLo ? 1 : 0)) >>> 0;
    let c = v1Lo;
    v1Lo = (v1Lo + P2_LO) >>> 0;
    v1Hi = (v1Hi + P2_HI + (v1Lo < c ? 1 : 0)) >>> 0;

    let v2Lo = (seedLo + P2_LO) >>> 0;
    let v2Hi = (seedHi + P2_HI + (v2Lo < seedLo ? 1 : 0)) >>> 0;

    let v3Lo = seedLo >>> 0;
    let v3Hi = seedHi >>> 0;

    let v4Lo = (seedLo - P1_LO) >>> 0;
    let v4Hi = (seedHi - P1_HI - (seedLo < P1_LO ? 1 : 0)) >>> 0;

    const limit = len - 32;
    while (pos <= limit) {
      // Lane 1
      let inLo =
        (data[pos]! |
          (data[pos + 1]! << 8) |
          (data[pos + 2]! << 16) |
          (data[pos + 3]! << 24)) >>>
        0;
      let inHi =
        (data[pos + 4]! |
          (data[pos + 5]! << 8) |
          (data[pos + 6]! << 16) |
          (data[pos + 7]! << 24)) >>>
        0;
      let a00 = inLo & 0xffff;
      let a16 = inLo >>> 16;
      let m00 = a00 * P2_LO0;
      let m16a = a16 * P2_LO0;
      let m16b = a00 * P2_LO1;
      let mid = (m00 >>> 16) + (m16a & 0xffff) + (m16b & 0xffff);
      let pLo = ((mid << 16) | (m00 & 0xffff)) >>> 0;
      let pHi =
        ((mid >>> 16) +
          (m16a >>> 16) +
          (m16b >>> 16) +
          Math.imul(a16, P2_LO1) +
          Math.imul(inLo, P2_HI) +
          Math.imul(inHi, P2_LO)) >>>
        0;
      let sLo = (v1Lo + pLo) >>> 0;
      let sHi = (v1Hi + pHi + (sLo < v1Lo ? 1 : 0)) >>> 0;
      let rLo = ((sLo << 31) | (sHi >>> 1)) >>> 0;
      let rHi = ((sHi << 31) | (sLo >>> 1)) >>> 0;
      a00 = rLo & 0xffff;
      a16 = rLo >>> 16;
      m00 = a00 * P1_LO0;
      m16a = a16 * P1_LO0;
      m16b = a00 * P1_LO1;
      mid = (m00 >>> 16) + (m16a & 0xffff) + (m16b & 0xffff);
      v1Lo = ((mid << 16) | (m00 & 0xffff)) >>> 0;
      v1Hi =
        ((mid >>> 16) +
          (m16a >>> 16) +
          (m16b >>> 16) +
          Math.imul(a16, P1_LO1) +
          Math.imul(rLo, P1_HI) +
          Math.imul(rHi, P1_LO)) >>>
        0;

      // Lane 2
      inLo =
        (data[pos + 8]! |
          (data[pos + 9]! << 8) |
          (data[pos + 10]! << 16) |
          (data[pos + 11]! << 24)) >>>
        0;
      inHi =
        (data[pos + 12]! |
          (data[pos + 13]! << 8) |
          (data[pos + 14]! << 16) |
          (data[pos + 15]! << 24)) >>>
        0;
      a00 = inLo & 0xffff;
      a16 = inLo >>> 16;
      m00 = a00 * P2_LO0;
      m16a = a16 * P2_LO0;
      m16b = a00 * P2_LO1;
      mid = (m00 >>> 16) + (m16a & 0xffff) + (m16b & 0xffff);
      pLo = ((mid << 16) | (m00 & 0xffff)) >>> 0;
      pHi =
        ((mid >>> 16) +
          (m16a >>> 16) +
          (m16b >>> 16) +
          Math.imul(a16, P2_LO1) +
          Math.imul(inLo, P2_HI) +
          Math.imul(inHi, P2_LO)) >>>
        0;
      sLo = (v2Lo + pLo) >>> 0;
      sHi = (v2Hi + pHi + (sLo < v2Lo ? 1 : 0)) >>> 0;
      rLo = ((sLo << 31) | (sHi >>> 1)) >>> 0;
      rHi = ((sHi << 31) | (sLo >>> 1)) >>> 0;
      a00 = rLo & 0xffff;
      a16 = rLo >>> 16;
      m00 = a00 * P1_LO0;
      m16a = a16 * P1_LO0;
      m16b = a00 * P1_LO1;
      mid = (m00 >>> 16) + (m16a & 0xffff) + (m16b & 0xffff);
      v2Lo = ((mid << 16) | (m00 & 0xffff)) >>> 0;
      v2Hi =
        ((mid >>> 16) +
          (m16a >>> 16) +
          (m16b >>> 16) +
          Math.imul(a16, P1_LO1) +
          Math.imul(rLo, P1_HI) +
          Math.imul(rHi, P1_LO)) >>>
        0;

      // Lane 3
      inLo =
        (data[pos + 16]! |
          (data[pos + 17]! << 8) |
          (data[pos + 18]! << 16) |
          (data[pos + 19]! << 24)) >>>
        0;
      inHi =
        (data[pos + 20]! |
          (data[pos + 21]! << 8) |
          (data[pos + 22]! << 16) |
          (data[pos + 23]! << 24)) >>>
        0;
      a00 = inLo & 0xffff;
      a16 = inLo >>> 16;
      m00 = a00 * P2_LO0;
      m16a = a16 * P2_LO0;
      m16b = a00 * P2_LO1;
      mid = (m00 >>> 16) + (m16a & 0xffff) + (m16b & 0xffff);
      pLo = ((mid << 16) | (m00 & 0xffff)) >>> 0;
      pHi =
        ((mid >>> 16) +
          (m16a >>> 16) +
          (m16b >>> 16) +
          Math.imul(a16, P2_LO1) +
          Math.imul(inLo, P2_HI) +
          Math.imul(inHi, P2_LO)) >>>
        0;
      sLo = (v3Lo + pLo) >>> 0;
      sHi = (v3Hi + pHi + (sLo < v3Lo ? 1 : 0)) >>> 0;
      rLo = ((sLo << 31) | (sHi >>> 1)) >>> 0;
      rHi = ((sHi << 31) | (sLo >>> 1)) >>> 0;
      a00 = rLo & 0xffff;
      a16 = rLo >>> 16;
      m00 = a00 * P1_LO0;
      m16a = a16 * P1_LO0;
      m16b = a00 * P1_LO1;
      mid = (m00 >>> 16) + (m16a & 0xffff) + (m16b & 0xffff);
      v3Lo = ((mid << 16) | (m00 & 0xffff)) >>> 0;
      v3Hi =
        ((mid >>> 16) +
          (m16a >>> 16) +
          (m16b >>> 16) +
          Math.imul(a16, P1_LO1) +
          Math.imul(rLo, P1_HI) +
          Math.imul(rHi, P1_LO)) >>>
        0;

      // Lane 4
      inLo =
        (data[pos + 24]! |
          (data[pos + 25]! << 8) |
          (data[pos + 26]! << 16) |
          (data[pos + 27]! << 24)) >>>
        0;
      inHi =
        (data[pos + 28]! |
          (data[pos + 29]! << 8) |
          (data[pos + 30]! << 16) |
          (data[pos + 31]! << 24)) >>>
        0;
      a00 = inLo & 0xffff;
      a16 = inLo >>> 16;
      m00 = a00 * P2_LO0;
      m16a = a16 * P2_LO0;
      m16b = a00 * P2_LO1;
      mid = (m00 >>> 16) + (m16a & 0xffff) + (m16b & 0xffff);
      pLo = ((mid << 16) | (m00 & 0xffff)) >>> 0;
      pHi =
        ((mid >>> 16) +
          (m16a >>> 16) +
          (m16b >>> 16) +
          Math.imul(a16, P2_LO1) +
          Math.imul(inLo, P2_HI) +
          Math.imul(inHi, P2_LO)) >>>
        0;
      sLo = (v4Lo + pLo) >>> 0;
      sHi = (v4Hi + pHi + (sLo < v4Lo ? 1 : 0)) >>> 0;
      rLo = ((sLo << 31) | (sHi >>> 1)) >>> 0;
      rHi = ((sHi << 31) | (sLo >>> 1)) >>> 0;
      a00 = rLo & 0xffff;
      a16 = rLo >>> 16;
      m00 = a00 * P1_LO0;
      m16a = a16 * P1_LO0;
      m16b = a00 * P1_LO1;
      mid = (m00 >>> 16) + (m16a & 0xffff) + (m16b & 0xffff);
      v4Lo = ((mid << 16) | (m00 & 0xffff)) >>> 0;
      v4Hi =
        ((mid >>> 16) +
          (m16a >>> 16) +
          (m16b >>> 16) +
          Math.imul(a16, P1_LO1) +
          Math.imul(rLo, P1_HI) +
          Math.imul(rHi, P1_LO)) >>>
        0;

      pos += 32;
    }

    hLo = ((v1Lo << 1) | (v1Hi >>> 31)) >>> 0;
    hHi = ((v1Hi << 1) | (v1Lo >>> 31)) >>> 0;

    let rLo = ((v2Lo << 7) | (v2Hi >>> 25)) >>> 0;
    let rHi = ((v2Hi << 7) | (v2Lo >>> 25)) >>> 0;
    c = hLo;
    hLo = (hLo + rLo) >>> 0;
    hHi = (hHi + rHi + (hLo < c ? 1 : 0)) >>> 0;

    rLo = ((v3Lo << 12) | (v3Hi >>> 20)) >>> 0;
    rHi = ((v3Hi << 12) | (v3Lo >>> 20)) >>> 0;
    c = hLo;
    hLo = (hLo + rLo) >>> 0;
    hHi = (hHi + rHi + (hLo < c ? 1 : 0)) >>> 0;

    rLo = ((v4Lo << 18) | (v4Hi >>> 14)) >>> 0;
    rHi = ((v4Hi << 18) | (v4Lo >>> 14)) >>> 0;
    c = hLo;
    hLo = (hLo + rLo) >>> 0;
    hHi = (hHi + rHi + (hLo < c ? 1 : 0)) >>> 0;

    xxh64MergeRound32(hLo, hHi, v1Lo, v1Hi);
    hLo = tmpLo;
    hHi = tmpHi;
    xxh64MergeRound32(hLo, hHi, v2Lo, v2Hi);
    hLo = tmpLo;
    hHi = tmpHi;
    xxh64MergeRound32(hLo, hHi, v3Lo, v3Hi);
    hLo = tmpLo;
    hHi = tmpHi;
    xxh64MergeRound32(hLo, hHi, v4Lo, v4Hi);
    hLo = tmpLo;
    hHi = tmpHi;
  } else {
    hLo = (seedLo + P5_LO) >>> 0;
    hHi = (seedHi + P5_HI + (hLo < seedLo ? 1 : 0)) >>> 0;
  }

  const lenLo = len >>> 0;
  const lenHi = Math.floor(len / 0x100000000) >>> 0;
  const prevLo = hLo;
  hLo = (hLo + lenLo) >>> 0;
  hHi = (hHi + lenHi + (hLo < prevLo ? 1 : 0)) >>> 0;

  while (pos + 8 <= len) {
    xxh64Round32(0, 0, readU32LE(data, pos), readU32LE(data, pos + 4));
    const xLo = (hLo ^ tmpLo) >>> 0;
    const xHi = (hHi ^ tmpHi) >>> 0;
    const rLo = ((xLo << 27) | (xHi >>> 5)) >>> 0;
    const rHi = ((xHi << 27) | (xLo >>> 5)) >>> 0;
    mul64(rLo, rHi, P1_LO0, P1_LO1, P1_LO, P1_HI);
    hLo = (tmpLo + P4_LO) >>> 0;
    hHi = (tmpHi + P4_HI + (hLo < tmpLo ? 1 : 0)) >>> 0;
    pos += 8;
  }

  if (pos + 4 <= len) {
    mul64(readU32LE(data, pos), 0, P1_LO0, P1_LO1, P1_LO, P1_HI);
    const xLo = (hLo ^ tmpLo) >>> 0;
    const xHi = (hHi ^ tmpHi) >>> 0;
    const rLo = ((xLo << 23) | (xHi >>> 9)) >>> 0;
    const rHi = ((xHi << 23) | (xLo >>> 9)) >>> 0;
    mul64(rLo, rHi, P2_LO0, P2_LO1, P2_LO, P2_HI);
    hLo = (tmpLo + P3_LO) >>> 0;
    hHi = (tmpHi + P3_HI + (hLo < tmpLo ? 1 : 0)) >>> 0;
    pos += 4;
  }

  while (pos < len) {
    mul64(data[pos]!, 0, P5_LO0, P5_LO1, P5_LO, P5_HI);
    const xLo = (hLo ^ tmpLo) >>> 0;
    const xHi = (hHi ^ tmpHi) >>> 0;
    const rLo = ((xLo << 11) | (xHi >>> 21)) >>> 0;
    const rHi = ((xHi << 11) | (xLo >>> 21)) >>> 0;
    mul64(rLo, rHi, P1_LO0, P1_LO1, P1_LO, P1_HI);
    hLo = tmpLo;
    hHi = tmpHi;
    pos += 1;
  }

  hLo = (hLo ^ (hHi >>> 1)) >>> 0;
  mul64(hLo, hHi, P2_LO0, P2_LO1, P2_LO, P2_HI);
  hLo = tmpLo;
  hHi = tmpHi;

  hLo = (hLo ^ ((hLo >>> 29) | (hHi << 3))) >>> 0;
  hHi = (hHi ^ (hHi >>> 29)) >>> 0;
  mul64(hLo, hHi, P3_LO0, P3_LO1, P3_LO, P3_HI);
  hLo = tmpLo;
  hHi = tmpHi;

  tmpLo = (hLo ^ hHi) >>> 0;
  tmpHi = hHi;
}

/**
 * Compute XXH64 (RFC / Zstandard content checksum algorithm) with seed 0.
 */
export function xxh64(data: Uint8Array, seed = 0n): bigint {
  const seedLo = Number(seed & 0xffffffffn) >>> 0;
  const seedHi = Number((seed >> 32n) & 0xffffffffn) >>> 0;
  xxh64Limbs(data, seedLo, seedHi);
  return (BigInt(tmpHi) << 32n) | BigInt(tmpLo);
}

/**
 * Compute the 32-bit Zstandard content checksum (low 32 bits of XXH64 seed 0).
 */
export function zstdContentChecksum(data: Uint8Array): number {
  xxh64Limbs(data, 0, 0);
  return tmpLo >>> 0;
}

interface ParsedZstdFrameInfo {
  declaredSize: number;
  checksum: number;
  windowSize: number;
  blocksOffset: number;
}

/**
 * Inspect a Zstandard frame header and block structure without allocating
 * the decoded buffer. Enforces single frame, declared content size <= cap,
 * bounded window descriptor, checksum flag present, valid block types,
 * and zero trailing bytes.
 */
function inspectV3ZstdFrame(
  frame: Uint8Array,
  decodedCap: number,
): ParsedZstdFrameInfo {
  if (
    frame.length < 5 ||
    frame[0] !== ZSTD_MAGIC_0 ||
    frame[1] !== ZSTD_MAGIC_1 ||
    frame[2] !== ZSTD_MAGIC_2 ||
    frame[3] !== ZSTD_MAGIC_3
  ) {
    throw new Error("Icechunk 3 object is not a valid Zstandard frame");
  }

  const fhd = frame[4]!;
  // Reserved bit (bit 3) MUST be 0 per RFC 8878
  if ((fhd & 0x08) !== 0) {
    throw new Error("Invalid Zstandard frame header: reserved bit set");
  }
  const hasChecksum = (fhd & 0x04) !== 0;
  if (!hasChecksum) {
    throw new Error(
      "Icechunk 3 Zstandard frame missing required content checksum",
    );
  }

  const singleSegment = (fhd & 0x20) !== 0;
  const dictIdFlag = fhd & 0x03;
  const fcsFlag = (fhd >>> 6) & 0x03;

  let pos = 5;
  let parsedWindowSize: number | null = null;
  // Window_Descriptor is present when Single_Segment_flag is 0
  if (!singleSegment) {
    if (pos >= frame.length) {
      throw new Error("Truncated Zstandard frame header (window descriptor)");
    }
    const wd = frame[pos++]!;
    const exponent = wd >>> 3;
    const mantissa = wd & 0x07;
    const windowBase = 1n << BigInt(10 + exponent);
    const windowSizeBig = windowBase + (windowBase >> 3n) * BigInt(mantissa);
    const windowCap = BigInt(Math.min(decodedCap, MAX_V3_ZSTD_WINDOW_BYTES));
    if (windowSizeBig > windowCap) {
      throw new Error(
        `Icechunk 3 Zstandard window size ${windowSizeBig} exceeds cap of ${windowCap}`,
      );
    }
    parsedWindowSize = Number(windowSizeBig);
  }

  // Dictionary_ID_Field
  const dictIdLen = dictIdFlag === 0 ? 0 : 1 << (dictIdFlag - 1);
  if (pos + dictIdLen > frame.length) {
    throw new Error("Truncated Zstandard frame header (dictionary ID)");
  }
  if (dictIdLen > 0) {
    throw new Error("Icechunk 3 Zstandard frame must not use a dictionary");
  }

  // Frame_Content_Size
  let fcsSize: number;
  if (fcsFlag === 0) {
    fcsSize = singleSegment ? 1 : 0;
  } else {
    fcsSize = 1 << fcsFlag; // 2, 4, or 8
  }
  if (fcsSize === 0) {
    throw new Error(
      "Icechunk 3 Zstandard frame missing required frame content size",
    );
  }
  if (pos + fcsSize > frame.length) {
    throw new Error("Truncated Zstandard frame header (frame content size)");
  }

  let declaredSizeBig: bigint;
  if (fcsSize === 1) {
    declaredSizeBig = BigInt(frame[pos]!);
  } else if (fcsSize === 2) {
    declaredSizeBig = BigInt((frame[pos]! | (frame[pos + 1]! << 8)) + 256);
  } else if (fcsSize === 4) {
    declaredSizeBig = BigInt(readU32LE(frame, pos));
  } else {
    declaredSizeBig = readU64LE(frame, pos);
  }
  pos += fcsSize;

  if (declaredSizeBig > BigInt(decodedCap)) {
    throw new Error(
      `Icechunk 3 object of ${declaredSizeBig} decoded bytes exceeds cap of ${decodedCap}`,
    );
  }
  const declaredSize = Number(declaredSizeBig);
  const blocksOffset = pos;

  // Walk blocks to locate exact frame end, verify no trailing bytes, and check
  // deterministic decoded size bounds for Raw/RLE blocks before decoding.
  let knownDecodedBytes = 0;
  let allDeterministic = true;
  let lastBlock = false;
  while (!lastBlock) {
    if (pos + 3 > frame.length) {
      throw new Error("Truncated Zstandard block header");
    }
    const bh = frame[pos]! | (frame[pos + 1]! << 8) | (frame[pos + 2]! << 16);
    pos += 3;
    lastBlock = (bh & 1) !== 0;
    const blockType = (bh >>> 1) & 3;
    const blockSize = bh >>> 3;

    if (blockType === 3) {
      throw new Error("Invalid Zstandard block type (reserved)");
    }
    if (blockSize > ZSTD_MAX_BLOCK_SIZE) {
      throw new Error(`Zstandard block size ${blockSize} exceeds 128 KiB`);
    }
    if (blockType === 0 || blockType === 1) {
      knownDecodedBytes += blockSize;
      if (knownDecodedBytes > declaredSize) {
        throw new Error(
          `Icechunk 3 Zstandard decoded size exceeds declared frame content size (${declaredSize})`,
        );
      }
    } else {
      allDeterministic = false;
    }
    const payloadLen = blockType === 1 ? 1 : blockSize; // RLE stores 1 byte
    if (pos + payloadLen > frame.length) {
      throw new Error("Truncated Zstandard block payload");
    }
    pos += payloadLen;
  }

  if (allDeterministic && knownDecodedBytes !== declaredSize) {
    throw new Error(
      `Icechunk 3 Zstandard decoded size mismatch: declared ${declaredSize}, blocks produce ${knownDecodedBytes}`,
    );
  }

  // 4-byte LE XXH64 content checksum
  if (pos + 4 > frame.length) {
    throw new Error("Truncated Zstandard content checksum");
  }
  const checksum = readU32LE(frame, pos);
  pos += 4;

  if (pos !== frame.length) {
    throw new Error(
      `Icechunk 3 Zstandard frame has ${frame.length - pos} trailing byte(s)`,
    );
  }

  return {
    declaredSize,
    checksum,
    windowSize: parsedWindowSize ?? declaredSize,
    blocksOffset,
  };
}

/**
 * Encode a Zstandard window descriptor byte whose window size is >= `target`
 * (and >= 128 KiB, <= 2145386496).
 */
function encodeWindowDescriptor(target: number): number {
  const minWindow = Math.min(2145386496, Math.max(ZSTD_MAX_BLOCK_SIZE, target));
  // Find smallest exponent where (1 << (10 + exp)) * (1 + mant/8) >= minWindow.
  // exp <= 20 keeps `1 << (10 + exp)` <= 1 GiB (safe signed 32-bit int).
  let exp = 0;
  while (exp < 20 && 1 << (10 + exp + 1) <= minWindow) {
    exp++;
  }
  const base = 1 << (10 + exp);
  if (base >= minWindow) {
    return exp << 3;
  }
  const step = base >>> 3;
  const mant = Math.ceil((minWindow - base) / step);
  if (mant >= 8) {
    return (exp + 1) << 3;
  }
  return (exp << 3) | mant;
}

/**
 * Strictly decode an Icechunk 3 Zstandard frame:
 * validates single frame, window size, declared size <= decodedCap, no trailing
 * bytes, exact actual decoded length emitted by blocks, and XXH64 content checksum.
 */
export function decompressV3ZstdFrame(
  frame: Uint8Array,
  decodedCap = DEFAULT_V3_DECODED_CAP,
): Uint8Array {
  const { declaredSize, checksum, windowSize, blocksOffset } =
    inspectV3ZstdFrame(frame, decodedCap);

  // Rewrite only the frame header passed into vendored `fzstd` so `singleSegment = 0`
  // and `windowSize >= 128 KiB` (full max block size). Without this, fzstd sizes
  // its internal block buffer to `min(128 KiB, declaredSize)` on single-segment
  // frames and silently truncates a compressed block that emits more bytes than
  // `declaredSize` before the streaming callback runs.
  const bodyAndChecksum = frame.subarray(blocksOffset);
  const normalized = new Uint8Array(6 + bodyAndChecksum.length);
  normalized[0] = ZSTD_MAGIC_0;
  normalized[1] = ZSTD_MAGIC_1;
  normalized[2] = ZSTD_MAGIC_2;
  normalized[3] = ZSTD_MAGIC_3;
  // FHD: fcsFlag=0, singleSegment=0, checksum=1, dictIdFlag=0
  normalized[4] = 0x04;
  normalized[5] = encodeWindowDescriptor(windowSize);
  normalized.set(bodyAndChecksum, 6);

  const out = new Uint8Array(declaredSize);
  let written = 0;
  const decoder = new FzstdDecompress((chunk) => {
    if (chunk.length === 0) return;
    if (written + chunk.length > declaredSize) {
      throw new Error(
        `Icechunk 3 Zstandard decoded output exceeds declared size ${declaredSize}`,
      );
    }
    out.set(chunk, written);
    written += chunk.length;
  });

  decoder.push(normalized, true);

  if (written !== declaredSize) {
    throw new Error(
      `Icechunk 3 Zstandard decoded size mismatch: expected ${declaredSize}, decoded ${written}`,
    );
  }

  const actualChecksum = zstdContentChecksum(out);
  if (actualChecksum !== checksum) {
    throw new Error(
      `Icechunk 3 Zstandard checksum mismatch: expected 0x${checksum.toString(16)}, got 0x${actualChecksum.toString(16)}`,
    );
  }
  return out;
}
