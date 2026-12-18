/**
 * Icechunk 3 `PackedRefs` decoder (`icechunk-format/src/v3/refs.rs`).
 *
 * Decodes columnar block-packed chunk references:
 * - kind 0: native v3 chunk (writer table index, zigzag seq delta, offset, length)
 * - kind 1: virtual chunk (location dict index, zigzag offset delta from previous end, length)
 * - kind 2: inline chunk (slice of payloads via payload_ends)
 * - kind 3: Icechunk 2 chunk (12-byte chunk id in v2_chunk_ids, offset, length)
 */

import type { ChunkPayload } from "../flatbuffers/types.js";
import { getUvarint, getUvarintNumber, unzigzag } from "./varint.js";

export const KIND_NATIVE = 0;
export const KIND_VIRTUAL = 1;
export const KIND_INLINE = 2;
export const KIND_V2_CHUNK = 3;

const V2_CHUNK_ID_LEN = 12;
const COLS = 7;
const MAX_SAFE_BIGINT = BigInt(Number.MAX_SAFE_INTEGER);

function checkedSafeRange(
  offset: bigint,
  length: bigint,
  kind: string,
): { offset: number; length: number } {
  if (
    offset > MAX_SAFE_BIGINT ||
    length > MAX_SAFE_BIGINT ||
    offset + length > MAX_SAFE_BIGINT
  ) {
    throw new Error(
      `Malformed v3 PackedRefs: ${kind} chunk range (${offset} + ${length}) exceeds Number.MAX_SAFE_INTEGER`,
    );
  }
  return { offset: Number(offset), length: Number(length) };
}

export interface LocationEntry {
  url: string;
  etag: string | null;
  lastModified: number;
}

export interface PackedRefsData {
  blockPos: Uint32Array;
  kinds: Uint8Array;
  uniformKind: number;
  writersCol: Uint8Array;
  seqs: Uint8Array;
  locationsCol: Uint8Array;
  offsets: Uint8Array;
  lengths: Uint8Array;
  payloadEnds: Uint32Array;
  payloads: Uint8Array;
  v2ChunkPos: Uint32Array;
  v2ChunkIds: Uint8Array;
  writerTable: Uint8Array[];
  locationTable: LocationEntry[];
}

function isSortedU32(arr: Uint32Array): boolean {
  for (let i = 1; i < arr.length; i++) {
    if (arr[i] < arr[i - 1]) return false;
  }
  return true;
}

export class PackedRefsView {
  private readonly s: PackedRefsData;
  readonly blockCount: number;

  constructor(s: PackedRefsData) {
    const n = s.blockPos.length;
    if (n === 0 || n % COLS !== 0) {
      throw new Error(`Malformed v3 PackedRefs: ${n} block positions`);
    }
    const blocks = n / COLS - 1;
    const refs = s.blockPos[COLS * blocks];
    const expected = [
      refs,
      s.writersCol.length,
      s.seqs.length,
      s.locationsCol.length,
      s.offsets.length,
      s.lengths.length,
      s.payloadEnds.length,
    ];
    for (let j = 0; j < COLS; j++) {
      if (
        s.blockPos[j] !== 0 ||
        s.blockPos[COLS * blocks + j] !== expected[j]
      ) {
        throw new Error(
          `Malformed v3 PackedRefs: boundary mismatch at column ${j}`,
        );
      }
    }
    if (s.kinds.length !== 0 && s.kinds.length !== refs) {
      throw new Error(
        `Malformed v3 PackedRefs: ${s.kinds.length} kinds for ${refs} refs`,
      );
    }
    const lastPayload =
      s.payloadEnds.length > 0 ? s.payloadEnds[s.payloadEnds.length - 1] : 0;
    if (!isSortedU32(s.payloadEnds) || lastPayload !== s.payloads.length) {
      throw new Error(
        `Malformed v3 PackedRefs: payloads end at ${lastPayload} of ${s.payloads.length}`,
      );
    }
    const idsLen = s.v2ChunkIds.length;
    if (s.v2ChunkPos.length === 0) {
      if (idsLen !== 0) {
        throw new Error(
          `Malformed v3 PackedRefs: ${idsLen} v2 chunk id bytes without v2_chunk_pos`,
        );
      }
    } else {
      if (
        s.v2ChunkPos.length !== blocks + 1 ||
        s.v2ChunkPos[0] !== 0 ||
        !isSortedU32(s.v2ChunkPos) ||
        idsLen === 0 ||
        s.v2ChunkPos[blocks] * V2_CHUNK_ID_LEN !== idsLen
      ) {
        throw new Error(
          `Malformed v3 PackedRefs: inconsistent v2_chunk_pos / v2_chunk_ids`,
        );
      }
    }

    this.s = s;
    this.blockCount = blocks;
  }

  private getRow(b: number): number[] {
    const base = COLS * b;
    return [
      this.s.blockPos[base],
      this.s.blockPos[base + 1],
      this.s.blockPos[base + 2],
      this.s.blockPos[base + 3],
      this.s.blockPos[base + 4],
      this.s.blockPos[base + 5],
      this.s.blockPos[base + 6],
    ];
  }

  private getBlockRows(b: number): { start: number[]; end: number[] } {
    if (b < 0 || b >= this.blockCount) {
      throw new Error(
        `PackedRefs block ${b} out of bounds (${this.blockCount})`,
      );
    }
    const start = this.getRow(b);
    const end = this.getRow(b + 1);
    const last = this.getRow(this.blockCount);
    for (let j = 0; j < COLS; j++) {
      if (start[j] > end[j] || end[j] > last[j]) {
        throw new Error(`Malformed v3 PackedRefs: invalid rows for block ${b}`);
      }
    }
    const refs = end[0] - start[0];
    const bound = end[5] - start[5] + (end[6] - start[6]);
    if (refs > bound) {
      throw new Error(
        `Malformed v3 PackedRefs: block ${b} has ${refs} refs in ${bound} values`,
      );
    }
    return { start, end };
  }

  blockLength(b: number): number {
    const { start, end } = this.getBlockRows(b);
    return end[0] - start[0];
  }

  /** Decode all chunk payloads in block `b`. */
  decodeBlock(b: number): ChunkPayload[] {
    const { start, end } = this.getBlockRows(b);
    const s = this.s;

    let idPos = 0;
    let idEnd = 0;
    if (s.v2ChunkPos.length > 0) {
      idPos = s.v2ChunkPos[b];
      idEnd = s.v2ChunkPos[b + 1];
    }

    const writersCol = s.writersCol.subarray(0, end[1]);
    const seqsCol = s.seqs.subarray(0, end[2]);
    const locationsCol = s.locationsCol.subarray(0, end[3]);
    const offsetsCol = s.offsets.subarray(0, end[4]);
    const lengthsCol = s.lengths.subarray(0, end[5]);

    const writersCur = { pos: start[1] };
    const seqsCur = { pos: start[2] };
    const locationsCur = { pos: start[3] };
    const offsetsCur = { pos: start[4] };
    const lengthsCur = { pos: start[5] };
    let payloadPos = start[6];

    let prevSeq = 0n;
    let prevEnd = 0n;
    const out: ChunkPayload[] = new Array(end[0] - start[0]);

    for (let r = start[0]; r < end[0]; r++) {
      const kind = s.kinds.length === 0 ? s.uniformKind : s.kinds[r];
      const outIdx = r - start[0];

      switch (kind) {
        case KIND_NATIVE: {
          const w = getUvarintNumber(writersCol, writersCur);
          if (w >= s.writerTable.length) {
            throw new Error(
              `Malformed v3 PackedRefs: writer index ${w} of ${s.writerTable.length}`,
            );
          }
          const delta = unzigzag(getUvarint(seqsCol, seqsCur));
          const seq = BigInt.asUintN(64, prevSeq + delta);
          prevSeq = seq;
          const offsetBig = getUvarint(offsetsCol, offsetsCur);
          const lengthBig = getUvarint(lengthsCol, lengthsCur);
          const { offset, length } = checkedSafeRange(
            offsetBig,
            lengthBig,
            "native_v3",
          );
          out[outIdx] = {
            type: "native_v3",
            writer: s.writerTable[w],
            seq,
            offset,
            length,
          };
          break;
        }

        case KIND_VIRTUAL: {
          const l = getUvarintNumber(locationsCol, locationsCur);
          if (l >= s.locationTable.length) {
            throw new Error(
              `Malformed v3 PackedRefs: location index ${l} of ${s.locationTable.length}`,
            );
          }
          const loc = s.locationTable[l];
          const delta = unzigzag(getUvarint(offsetsCol, offsetsCur));
          const offsetBig = BigInt.asUintN(64, prevEnd + delta);
          const lengthBig = getUvarint(lengthsCol, lengthsCur);
          prevEnd = BigInt.asUintN(64, offsetBig + lengthBig);
          const { offset, length } = checkedSafeRange(
            offsetBig,
            lengthBig,
            "virtual",
          );
          out[outIdx] = {
            type: "virtual",
            location: loc.url,
            offset,
            length,
            checksumEtag: loc.etag,
            checksumLastModified: loc.lastModified,
          };
          break;
        }

        case KIND_INLINE: {
          if (payloadPos >= end[6]) {
            throw new Error(
              `Malformed v3 PackedRefs: block ${b} payloads short`,
            );
          }
          const from = payloadPos === 0 ? 0 : s.payloadEnds[payloadPos - 1];
          const to = s.payloadEnds[payloadPos];
          payloadPos++;
          out[outIdx] = {
            type: "inline",
            data: s.payloads.slice(from, to),
          };
          break;
        }

        case KIND_V2_CHUNK: {
          if (idPos >= idEnd) {
            throw new Error(
              `Malformed v3 PackedRefs: block ${b} v2 chunk ids short`,
            );
          }
          const chunkId = s.v2ChunkIds.slice(
            V2_CHUNK_ID_LEN * idPos,
            V2_CHUNK_ID_LEN * (idPos + 1),
          );
          idPos++;
          const offsetBig = getUvarint(offsetsCol, offsetsCur);
          const lengthBig = getUvarint(lengthsCol, lengthsCur);
          const { offset, length } = checkedSafeRange(
            offsetBig,
            lengthBig,
            "v2",
          );
          out[outIdx] = {
            type: "native",
            chunkId,
            offset,
            length,
          };
          break;
        }

        default:
          throw new Error(
            `Malformed v3 PackedRefs: ref ${r} has unknown kind ${kind}`,
          );
      }
    }

    if (
      writersCur.pos !== end[1] ||
      seqsCur.pos !== end[2] ||
      locationsCur.pos !== end[3] ||
      offsetsCur.pos !== end[4] ||
      lengthsCur.pos !== end[5] ||
      payloadPos !== end[6] ||
      idPos !== idEnd
    ) {
      throw new Error(
        `Malformed v3 PackedRefs: block ${b} has trailing column values`,
      );
    }

    return out;
  }
}
