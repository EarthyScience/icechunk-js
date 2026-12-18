/**
 * Pure TypeScript builder for Icechunk 3 binary objects in tests.
 *
 * Uses `flatbuffers.Builder` matching `flatbuffers/v3.fbs` and wraps each
 * object with the 39-byte Icechunk header + zstd compression (when Node's
 * built-in `zlib.zstdCompressSync` is available, falling back to uncompressed
 * on Node 20).
 */

import * as flatbuffers from "flatbuffers";
import * as flexbuffers from "flatbuffers/js/flexbuffers.js";
import * as zlib from "node:zlib";
import {
  CompressionAlgorithm,
  FileType,
  HEADER_SIZE,
  MAGIC_BYTES,
  SpecVersion,
} from "../../src/format/header.js";
import { Page as FbsPageType } from "../../src/format/flatbuffers/ic3/page.js";
import { IndexData as FbsIndexData } from "../../src/format/flatbuffers/ic3/index-data.js";
import type { ChunkPayload } from "../../src/format/flatbuffers/types.js";
import {
  KIND_INLINE,
  KIND_NATIVE,
  KIND_V2_CHUNK,
  KIND_VIRTUAL,
  NODE_TYPE_ARRAY,
  NODE_TYPE_GROUP,
  RESTART_INTERVAL,
  compareBytes,
  nodeKey,
  writeU64BE,
  zstdContentChecksum,
} from "../../src/format/v3/index.js";

const utf8Encoder = new TextEncoder();

function putUvarint(out: number[], v: bigint): void {
  let val = v;
  while (val >= 0x80n) {
    out.push(Number(val & 0x7fn) | 0x80);
    val >>= 7n;
  }
  out.push(Number(val));
}

function zigzag(v: bigint): bigint {
  return BigInt.asUintN(64, (v << 1n) ^ (v >> 63n));
}

/**
 * Pure-JS RFC 8878 single-frame Zstandard encoder using raw blocks, with
 * declared Frame_Content_Size and XXH64 content checksum.
 * Works identically on Node 20, Node 22/24, and browsers.
 */
export function encodeZstdRawFrame(payload: Uint8Array): Uint8Array {
  const MAX_BLOCK = 128 * 1024;
  const numBlocks = Math.max(1, Math.ceil(payload.length / MAX_BLOCK));
  const headerLen = 4 + 1 + 4;
  const totalLen = headerLen + numBlocks * 3 + payload.length + 4;
  const out = new Uint8Array(totalLen);
  const view = new DataView(out.buffer);

  out[0] = 0x28;
  out[1] = 0xb5;
  out[2] = 0x2f;
  out[3] = 0xfd;
  // FHD: FCS_Field_Size=2 (4-byte FCS), Single_Segment=1, Checksum=1
  out[4] = (2 << 6) | 0x20 | 0x04;
  view.setUint32(5, payload.length, true);

  let pos = headerLen;
  let offset = 0;
  for (let b = 0; b < numBlocks; b++) {
    const isLast = b === numBlocks - 1 ? 1 : 0;
    const chunkLen = Math.min(MAX_BLOCK, payload.length - offset);
    const bh = isLast | (0 << 1) | (chunkLen << 3);
    out[pos++] = bh & 0xff;
    out[pos++] = (bh >>> 8) & 0xff;
    out[pos++] = (bh >>> 16) & 0xff;
    if (chunkLen > 0) {
      out.set(payload.subarray(offset, offset + chunkLen), pos);
      pos += chunkLen;
      offset += chunkLen;
    }
  }

  view.setUint32(pos, zstdContentChecksum(payload), true);
  return out;
}

function compressV3Zstd(payload: Uint8Array): Uint8Array {
  const zstdFn = (
    zlib as unknown as {
      zstdCompressSync?: (
        buf: Uint8Array,
        opts?: { params?: Record<number, number> },
      ) => Buffer;
    }
  ).zstdCompressSync;
  const checksumParam = (
    zlib.constants as unknown as { ZSTD_c_checksumFlag?: number }
  ).ZSTD_c_checksumFlag;

  if (typeof zstdFn === "function" && typeof checksumParam === "number") {
    return new Uint8Array(zstdFn(payload, { params: { [checksumParam]: 1 } }));
  }
  return encodeZstdRawFrame(payload);
}

/** Wrap a FlatBuffer payload in a 39-byte Icechunk v3 binary header + checksummed Zstd frame. */
export function encodeV3Object(
  fileType: FileType,
  payload: Uint8Array,
  specVersion: SpecVersion = SpecVersion.V3_0,
): Uint8Array {
  const body = compressV3Zstd(payload);
  const out = new Uint8Array(HEADER_SIZE + body.length);
  out.set(MAGIC_BYTES, 0);
  out.set(utf8Encoder.encode("ic-3.0.0-test".padEnd(24, " ")), 12);
  out[36] = specVersion;
  out[37] = fileType;
  out[38] = CompressionAlgorithm.Zstd;
  out.set(body, HEADER_SIZE);
  return out;
}

function createByteVector(
  b: flatbuffers.Builder,
  bytes: Uint8Array | number[],
): number {
  b.startVector(1, bytes.length, 1);
  for (let i = bytes.length - 1; i >= 0; i--) {
    b.addInt8(bytes[i]);
  }
  return b.endVector();
}

function createU32Vector(b: flatbuffers.Builder, vals: number[]): number {
  b.startVector(4, vals.length, 4);
  for (let i = vals.length - 1; i >= 0; i--) {
    b.addInt32(vals[i]);
  }
  return b.endVector();
}

function createU64Vector(b: flatbuffers.Builder, vals: bigint[]): number {
  b.startVector(8, vals.length, 8);
  for (let i = vals.length - 1; i >= 0; i--) {
    b.addInt64(vals[i]);
  }
  return b.endVector();
}

function writeStructBytes(b: flatbuffers.Builder, bytes: Uint8Array): number {
  b.prep(1, bytes.length);
  for (let i = bytes.length - 1; i >= 0; i--) {
    b.writeInt8(bytes[i]);
  }
  return b.offset();
}

function createStructVector(
  b: flatbuffers.Builder,
  items: Uint8Array[],
  elemSize: number,
): number {
  b.startVector(elemSize, items.length, 1);
  for (let i = items.length - 1; i >= 0; i--) {
    writeStructBytes(b, items[i]);
  }
  return b.endVector();
}

function createOffsetVector(b: flatbuffers.Builder, offsets: number[]): number {
  b.startVector(4, offsets.length, 4);
  for (let i = offsets.length - 1; i >= 0; i--) {
    b.addOffset(offsets[i]);
  }
  return b.endVector();
}

function writeKeysTable(b: flatbuffers.Builder, keys: Uint8Array[]): number {
  const entries: number[] = [];
  const restarts: number[] = [];
  let prev = new Uint8Array(0);
  for (let i = 0; i < keys.length; i++) {
    const k = keys[i];
    let shared = 0;
    if (i % RESTART_INTERVAL === 0) {
      restarts.push(entries.length);
      shared = 0;
    } else {
      const lim = Math.min(prev.length, k.length);
      while (shared < lim && prev[shared] === k[shared]) shared++;
    }
    putUvarint(entries, BigInt(shared));
    putUvarint(entries, BigInt(k.length - shared));
    for (let j = shared; j < k.length; j++) entries.push(k[j]);
    prev = k;
  }

  const entriesOff = createByteVector(b, entries);
  const restartsOff = createU32Vector(b, restarts);
  b.startObject(4);
  b.addFieldOffset(0, entriesOff, 0);
  b.addFieldOffset(1, restartsOff, 0);
  b.addFieldInt32(2, keys.length, 0);
  b.addFieldInt8(3, RESTART_INTERVAL, 16);
  return b.endObject();
}

function writePackedRefs(
  b: flatbuffers.Builder,
  blocks: ChunkPayload[][],
): {
  refsOff: number;
  writersOff: number;
  locationsOff: number;
} {
  const blockPos: number[] = [];
  const kinds: number[] = [];
  const writersCol: number[] = [];
  const seqs: number[] = [];
  const locationsCol: number[] = [];
  const offsets: number[] = [];
  const lengths: number[] = [];
  const payloadEnds: number[] = [];
  const payloads: number[] = [];
  const v2ChunkPos: number[] = [];
  const v2ChunkIds: number[] = [];

  const writerTable: Uint8Array[] = [];
  const writerMap = new Map<string, number>();
  const locationTable: {
    url: string;
    etag: string | null;
    lastModified: number;
  }[] = [];
  const locMap = new Map<string, number>();

  const getWriterIdx = (w: Uint8Array): number => {
    const k = Buffer.from(w).toString("hex");
    let idx = writerMap.get(k);
    if (idx === undefined) {
      idx = writerTable.length;
      writerTable.push(w);
      writerMap.set(k, idx);
    }
    return idx;
  };

  const getLocIdx = (
    url: string,
    etag: string | null,
    lastModified: number,
  ): number => {
    const k = `${url}\0${etag ?? ""}\0${lastModified}`;
    let idx = locMap.get(k);
    if (idx === undefined) {
      idx = locationTable.length;
      locationTable.push({ url, etag, lastModified });
      locMap.set(k, idx);
    }
    return idx;
  };

  for (const block of blocks) {
    blockPos.push(
      kinds.length,
      writersCol.length,
      seqs.length,
      locationsCol.length,
      offsets.length,
      lengths.length,
      payloadEnds.length,
    );
    v2ChunkPos.push(v2ChunkIds.length / 12);

    let prevSeq = 0n;
    let prevEnd = 0n;

    for (const ref of block) {
      if (ref.type === "native_v3") {
        kinds.push(KIND_NATIVE);
        putUvarint(writersCol, BigInt(getWriterIdx(ref.writer)));
        putUvarint(seqs, zigzag(BigInt.asIntN(64, ref.seq - prevSeq)));
        putUvarint(offsets, BigInt(ref.offset));
        putUvarint(lengths, BigInt(ref.length));
        prevSeq = ref.seq;
      } else if (ref.type === "virtual") {
        kinds.push(KIND_VIRTUAL);
        putUvarint(
          locationsCol,
          BigInt(
            getLocIdx(ref.location, ref.checksumEtag, ref.checksumLastModified),
          ),
        );
        const offBig = BigInt(ref.offset);
        const lenBig = BigInt(ref.length);
        putUvarint(offsets, zigzag(BigInt.asIntN(64, offBig - prevEnd)));
        putUvarint(lengths, lenBig);
        prevEnd = BigInt.asUintN(64, offBig + lenBig);
      } else if (ref.type === "inline") {
        kinds.push(KIND_INLINE);
        for (const byte of ref.data) payloads.push(byte);
        payloadEnds.push(payloads.length);
      } else if (ref.type === "native") {
        kinds.push(KIND_V2_CHUNK);
        for (const byte of ref.chunkId) v2ChunkIds.push(byte);
        putUvarint(offsets, BigInt(ref.offset));
        putUvarint(lengths, BigInt(ref.length));
      }
    }
  }

  // End row
  blockPos.push(
    kinds.length,
    writersCol.length,
    seqs.length,
    locationsCol.length,
    offsets.length,
    lengths.length,
    payloadEnds.length,
  );
  if (v2ChunkIds.length === 0) {
    v2ChunkPos.length = 0;
  } else {
    v2ChunkPos.push(v2ChunkIds.length / 12);
  }

  let uniformKind = 0;
  let kindsToWrite = kinds;
  if (kinds.length > 0 && kinds.every((k) => k === kinds[0])) {
    uniformKind = kinds[0];
    kindsToWrite = [];
  }

  const blockPosOff = createU32Vector(b, blockPos);
  const kindsOff =
    kindsToWrite.length > 0 ? createByteVector(b, kindsToWrite) : 0;
  const writersColOff = createByteVector(b, writersCol);
  const seqsOff = createByteVector(b, seqs);
  const locationsColOff = createByteVector(b, locationsCol);
  const offsetsOff = createByteVector(b, offsets);
  const lengthsOff = createByteVector(b, lengths);
  const payloadEndsOff = createU32Vector(b, payloadEnds);
  const payloadsOff = createByteVector(b, payloads);
  const v2PosOff = v2ChunkPos.length > 0 ? createU32Vector(b, v2ChunkPos) : 0;
  const v2IdsOff = v2ChunkIds.length > 0 ? createByteVector(b, v2ChunkIds) : 0;

  b.startObject(12);
  b.addFieldOffset(0, blockPosOff, 0);
  if (kindsOff) b.addFieldOffset(1, kindsOff, 0);
  b.addFieldInt8(2, uniformKind, 0);
  b.addFieldOffset(3, writersColOff, 0);
  b.addFieldOffset(4, seqsOff, 0);
  b.addFieldOffset(5, locationsColOff, 0);
  b.addFieldOffset(6, offsetsOff, 0);
  b.addFieldOffset(7, lengthsOff, 0);
  b.addFieldOffset(8, payloadEndsOff, 0);
  b.addFieldOffset(9, payloadsOff, 0);
  if (v2PosOff) b.addFieldOffset(10, v2PosOff, 0);
  if (v2IdsOff) b.addFieldOffset(11, v2IdsOff, 0);
  const refsOff = b.endObject();

  const writersOff = createStructVector(b, writerTable, 16);

  const locOffsets = locationTable.map((loc) => {
    const urlOff = b.createString(loc.url);
    const etagOff = loc.etag !== null ? b.createString(loc.etag) : 0;
    b.startObject(3);
    b.addFieldOffset(0, urlOff, 0);
    if (etagOff) b.addFieldOffset(1, etagOff, 0);
    if (loc.etag === null && loc.lastModified > 0) {
      b.addFieldInt32(2, loc.lastModified, null);
    }
    return b.endObject();
  });
  const locationsOff = createOffsetVector(b, locOffsets);

  return { refsOff, writersOff, locationsOff };
}

export interface TestV3ArrayConfig {
  shape: Array<{ arrayLength: number; numChunks: number }>;
  dimensionNames?: (string | null)[];
  keyOrder?: number[];
  placement:
    | { type: "in_tree" }
    | { type: "dense"; refs: ChunkPayload[] }
    | {
        type: "sparse";
        entries: Array<{ coords: number[]; payload: ChunkPayload }>;
      };
}

export interface TestV3Node {
  path: string;
  id: Uint8Array; // 20 bytes
  zarrJson: Record<string, unknown>;
  array?: TestV3ArrayConfig;
}

function writeFieldsForDocs(
  b: flatbuffers.Builder,
  docs: Record<string, unknown>[],
): number {
  const scopes: number[] = [];
  const names: number[] = [];
  const nameEnds: number[] = [];
  const values: number[] = [];
  const valueEnds: number[] = [];
  const recordIds: number[] = [];
  const recordEnds: number[] = [];
  const fieldMap = new Map<string, number>();

  const addField = (scope: number, name: string, value: unknown): number => {
    const nameBytes = utf8Encoder.encode(JSON.stringify(name));
    const valBytes = utf8Encoder.encode(JSON.stringify(value));
    const key = `${scope}\0${JSON.stringify(name)}\0${JSON.stringify(value)}`;
    let id = fieldMap.get(key);
    if (id === undefined) {
      id = scopes.length;
      scopes.push(scope);
      for (const byte of nameBytes) names.push(byte);
      nameEnds.push(names.length);
      for (const byte of valBytes) values.push(byte);
      valueEnds.push(values.length);
      fieldMap.set(key, id);
    }
    return id;
  };

  for (const doc of docs) {
    const topKeys = Object.keys(doc).sort();
    for (const k of topKeys) {
      const v = doc[k];
      if (
        k === "attributes" &&
        typeof v === "object" &&
        v !== null &&
        !Array.isArray(v) &&
        Object.keys(v).length > 0
      ) {
        const attrObj = v as Record<string, unknown>;
        for (const ak of Object.keys(attrObj).sort()) {
          putUvarint(recordIds, BigInt(addField(1, ak, attrObj[ak])));
        }
      } else {
        putUvarint(recordIds, BigInt(addField(0, k, v)));
      }
    }
    recordEnds.push(recordIds.length);
  }

  const scopesOff = createByteVector(b, scopes);
  const namesOff = createByteVector(b, names);
  const nameEndsOff = createU32Vector(b, nameEnds);
  const valuesOff = createByteVector(b, values);
  const valueEndsOff = createU32Vector(b, valueEnds);
  const recordIdsOff = createByteVector(b, recordIds);
  const recordEndsOff = createU32Vector(b, recordEnds);

  b.startObject(7);
  b.addFieldOffset(0, scopesOff, 0);
  b.addFieldOffset(1, namesOff, 0);
  b.addFieldOffset(2, nameEndsOff, 0);
  b.addFieldOffset(3, valuesOff, 0);
  b.addFieldOffset(4, valueEndsOff, 0);
  b.addFieldOffset(5, recordIdsOff, 0);
  b.addFieldOffset(6, recordEndsOff, 0);
  return b.endObject();
}

function writeNodeLeafTable(
  b: flatbuffers.Builder,
  nodes: TestV3Node[],
): number {
  const sorted = [...nodes]
    .map((n) => ({ ...n, key: nodeKey(n.path) }))
    .sort((a, c) => compareBytes(a.key, c.key));

  const types: number[] = [];
  const arrayMeta: number[] = [];
  const arrayMetaEnds: number[] = [];
  const refBlocks: ChunkPayload[][] = [];

  for (const n of sorted) {
    if (!n.array) {
      types.push(NODE_TYPE_GROUP);
      continue;
    }
    types.push(NODE_TYPE_ARRAY);
    const a = n.array;
    putUvarint(arrayMeta, BigInt(a.shape.length));
    for (const d of a.shape) {
      putUvarint(arrayMeta, BigInt(d.arrayLength));
      putUvarint(arrayMeta, BigInt(d.numChunks));
    }
    if (a.dimensionNames) {
      arrayMeta.push(1);
      putUvarint(arrayMeta, BigInt(a.dimensionNames.length));
      for (const name of a.dimensionNames) {
        if (name === null) {
          putUvarint(arrayMeta, 0n);
        } else {
          const bytes = utf8Encoder.encode(name);
          putUvarint(arrayMeta, BigInt(bytes.length + 1));
          for (const byte of bytes) arrayMeta.push(byte);
        }
      }
    } else {
      arrayMeta.push(0);
    }
    if (a.keyOrder) {
      arrayMeta.push(1);
      for (const d of a.keyOrder) putUvarint(arrayMeta, BigInt(d));
    } else {
      arrayMeta.push(0);
    }
    // refs_stamp absent
    arrayMeta.push(0);

    if (a.placement.type === "in_tree") {
      arrayMeta.push(0);
    } else if (a.placement.type === "dense") {
      const blockIdx = refBlocks.length;
      refBlocks.push(a.placement.refs);
      arrayMeta.push(1);
      putUvarint(arrayMeta, BigInt(blockIdx));
    } else {
      const blockIdx = refBlocks.length;
      refBlocks.push(a.placement.entries.map((e) => e.payload));
      arrayMeta.push(2);
      putUvarint(arrayMeta, BigInt(blockIdx));
      putUvarint(arrayMeta, BigInt(a.placement.entries.length));
      for (const entry of a.placement.entries) {
        for (const coord of entry.coords) putUvarint(arrayMeta, BigInt(coord));
      }
    }
    arrayMetaEnds.push(arrayMeta.length);
  }

  const keysOff = writeKeysTable(
    b,
    sorted.map((n) => n.key),
  );
  const nodeIdsOff = createStructVector(
    b,
    sorted.map((n) => n.id),
    20,
  );
  const typesOff = createByteVector(b, types);
  const fieldsOff = writeFieldsForDocs(
    b,
    sorted.map((n) => n.zarrJson),
  );
  const arrayMetaOff = createByteVector(b, arrayMeta);
  const arrayMetaEndsOff = createU32Vector(b, arrayMetaEnds);
  const { refsOff, writersOff, locationsOff } = writePackedRefs(b, refBlocks);

  b.startObject(9);
  b.addFieldOffset(0, keysOff, 0);
  b.addFieldOffset(1, nodeIdsOff, 0);
  b.addFieldOffset(2, typesOff, 0);
  b.addFieldOffset(3, fieldsOff, 0);
  b.addFieldOffset(4, arrayMetaOff, 0);
  b.addFieldOffset(5, arrayMetaEndsOff, 0);
  b.addFieldOffset(6, refsOff, 0);
  b.addFieldOffset(7, writersOff, 0);
  b.addFieldOffset(8, locationsOff, 0);
  return b.endObject();
}

function writeChunkRefsLeafTable(
  b: flatbuffers.Builder,
  entries: Array<{ key: Uint8Array; payload: ChunkPayload }>,
): number {
  const sorted = [...entries].sort((a, c) => compareBytes(a.key, c.key));
  const blocks: ChunkPayload[][] = [];
  for (let i = 0; i < sorted.length; i += RESTART_INTERVAL) {
    blocks.push(sorted.slice(i, i + RESTART_INTERVAL).map((e) => e.payload));
  }
  const keysOff = writeKeysTable(
    b,
    sorted.map((e) => e.key),
  );
  const { refsOff, writersOff, locationsOff } = writePackedRefs(b, blocks);
  b.startObject(4);
  b.addFieldOffset(0, keysOff, 0);
  b.addFieldOffset(1, refsOff, 0);
  b.addFieldOffset(2, writersOff, 0);
  b.addFieldOffset(3, locationsOff, 0);
  return b.endObject();
}

function writeRecordLeafTable(
  b: flatbuffers.Builder,
  entries: Array<{ key: Uint8Array; value: Uint8Array }>,
): number {
  const sorted = [...entries].sort((a, c) => compareBytes(a.key, c.key));
  const values: number[] = [];
  const valueEnds: number[] = [];
  for (const e of sorted) {
    for (const byte of e.value) values.push(byte);
    valueEnds.push(values.length);
  }
  const keysOff = writeKeysTable(
    b,
    sorted.map((e) => e.key),
  );
  const valuesOff = createByteVector(b, values);
  const valueEndsOff = createU32Vector(b, valueEnds);
  b.startObject(3);
  b.addFieldOffset(0, keysOff, 0);
  b.addFieldOffset(1, valuesOff, 0);
  b.addFieldOffset(2, valueEndsOff, 0);
  return b.endObject();
}

export interface TestInternalChild {
  firstKey: Uint8Array;
  id: Uint8Array; // 12 bytes
  entries?: bigint;
}

function writeInternalPageTable(
  b: flatbuffers.Builder,
  level: number,
  children: TestInternalChild[],
): number {
  const keysOff = writeKeysTable(
    b,
    children.map((c) => c.firstKey),
  );
  const childIdsOff = createStructVector(
    b,
    children.map((c) => c.id),
    12,
  );
  const entriesOff = createU64Vector(
    b,
    children.map((c) => c.entries ?? 1n),
  );
  const storedOff = createU64Vector(
    b,
    children.map(() => 100n),
  );
  const objectsOff = createU64Vector(
    b,
    children.map(() => 1n),
  );

  b.startObject(6);
  b.addFieldInt8(0, level, 0);
  b.addFieldOffset(1, keysOff, 0);
  b.addFieldOffset(2, childIdsOff, 0);
  b.addFieldOffset(3, entriesOff, 0);
  b.addFieldOffset(4, storedOff, 0);
  b.addFieldOffset(5, objectsOff, 0);
  return b.endObject();
}

function writeTreeRootTable(
  b: flatbuffers.Builder,
  height: number,
  rootType: FbsPageType,
  rootOff: number,
  entryCount: bigint,
  objectCount: bigint = 0n,
): number {
  b.startObject(6);
  b.addFieldInt8(0, height, 0);
  b.addFieldInt8(1, rootType, 0);
  b.addFieldOffset(2, rootOff, 0);
  b.addFieldInt64(3, entryCount, 0n);
  b.addFieldInt64(4, objectCount, 0n);
  b.addFieldInt64(5, 0n, 0n);
  return b.endObject();
}

export function buildV3NodeLeafObject(nodes: TestV3Node[]): Uint8Array {
  const b = new flatbuffers.Builder(1024);
  const off = writeNodeLeafTable(b, nodes);
  b.finish(off);
  return encodeV3Object(FileType.V3NodeLeaf, b.asUint8Array());
}

export function buildV3ChunkRefsLeafObject(
  entries: Array<{ key: Uint8Array; payload: ChunkPayload }>,
): Uint8Array {
  const b = new flatbuffers.Builder(1024);
  const off = writeChunkRefsLeafTable(b, entries);
  b.finish(off);
  return encodeV3Object(FileType.V3ChunkRefsLeaf, b.asUint8Array());
}

export function buildV3RecordLeafObject(
  entries: Array<{ key: Uint8Array; value: Uint8Array }>,
): Uint8Array {
  const b = new flatbuffers.Builder(1024);
  const off = writeRecordLeafTable(b, entries);
  b.finish(off);
  return encodeV3Object(FileType.V3RecordLeaf, b.asUint8Array());
}

export function buildV3InternalPageObject(
  level: number,
  children: TestInternalChild[],
): Uint8Array {
  const b = new flatbuffers.Builder(1024);
  const off = writeInternalPageTable(b, level, children);
  b.finish(off);
  return encodeV3Object(FileType.V3Internal, b.asUint8Array());
}

export type TestTreeInput<TLeaf> =
  | { type: "embedded"; entries: TLeaf }
  | { type: "paged"; height: number; children: TestInternalChild[] };

function writeBTreeLeafTable(
  b: flatbuffers.Builder,
  keys: Uint8Array[],
): number {
  const sorted = [...keys].sort(compareBytes);
  const keysOff = writeKeysTable(b, sorted);
  b.startObject(1);
  b.addFieldOffset(0, keysOff, 0);
  return b.endObject();
}

export function buildBTreeLeafObject(keys: Uint8Array[]): Uint8Array {
  const b = new flatbuffers.Builder(512);
  const off = writeBTreeLeafTable(b, keys);
  b.finish(off);
  return encodeV3Object(FileType.V3BTreeLeaf, b.asUint8Array());
}

function writeBTreeDeltaLeafTable(
  b: flatbuffers.Builder,
  entries: Array<{ key: Uint8Array; put: boolean }>,
): number {
  const sorted = [...entries].sort((a, c) => compareBytes(a.key, c.key));
  const keysOff = writeKeysTable(
    b,
    sorted.map((e) => e.key),
  );
  const puts = new Uint8Array(Math.ceil(sorted.length / 8));
  for (let i = 0; i < sorted.length; i++) {
    if (sorted[i]!.put) {
      puts[i >>> 3] |= 1 << (i & 7);
    }
  }
  const putsOff = createByteVector(b, puts);
  b.startObject(2);
  b.addFieldOffset(0, keysOff, 0);
  b.addFieldOffset(1, putsOff, 0);
  return b.endObject();
}

export function buildBTreeDeltaLeafObject(
  entries: Array<{ key: Uint8Array; put: boolean }>,
): Uint8Array {
  const b = new flatbuffers.Builder(512);
  const off = writeBTreeDeltaLeafTable(b, entries);
  b.finish(off);
  return encodeV3Object(FileType.V3BTreeDeltaLeaf, b.asUint8Array());
}

export interface TestV3BTreeDeltaInput {
  id: Uint8Array;
  tier?: number;
  tree: TestTreeInput<Array<{ key: Uint8Array; put: boolean }>>;
  minKey: Uint8Array;
  maxKey: Uint8Array;
  puts: bigint;
  tombstones?: bigint;
}

export interface TestV3IndexInput {
  id: Uint8Array;
  name: string;
  kind?: string;
  kindVersion?: number;
  definition: Uint8Array | Record<string, unknown>;
  /** Omit to emit an unsupported/unknown index kind without BTreeIndex data. */
  btree?: {
    tree: TestTreeInput<Uint8Array[]>;
    deltas?: TestV3BTreeDeltaInput[];
  };
}

export function buildV3SnapshotObject(opts: {
  id: Uint8Array;
  parentId?: Uint8Array | null;
  flushedAt?: bigint;
  message?: string;
  metadata?: Record<string, unknown>;
  generation?: bigint;
  nodes: TestTreeInput<TestV3Node[]>;
  chunkRefs?: TestTreeInput<Array<{ key: Uint8Array; payload: ChunkPayload }>>;
  indexes?: TestV3IndexInput[];
}): Uint8Array {
  const b = new flatbuffers.Builder(2048);

  const msgOff = b.createString(opts.message ?? "commit");

  const metaEntries = Object.entries(opts.metadata ?? {}).sort(([a], [c]) =>
    a < c ? -1 : a > c ? 1 : 0,
  );
  const metaOffsets = metaEntries.map(([name, val]) => {
    const nameOff = b.createString(name);
    const valOff = createByteVector(b, utf8Encoder.encode(JSON.stringify(val)));
    b.startObject(2);
    b.addFieldOffset(0, nameOff, 0);
    b.addFieldOffset(1, valOff, 0);
    return b.endObject();
  });
  const metaVecOff = createOffsetVector(b, metaOffsets);

  let nodesRootOff: number;
  if (opts.nodes.type === "embedded") {
    const leafOff = writeNodeLeafTable(b, opts.nodes.entries);
    nodesRootOff = writeTreeRootTable(
      b,
      0,
      FbsPageType.NodeLeaf,
      leafOff,
      BigInt(opts.nodes.entries.length),
    );
  } else {
    const internalOff = writeInternalPageTable(
      b,
      opts.nodes.height,
      opts.nodes.children,
    );
    const totalEntries = opts.nodes.children.reduce(
      (sum, c) => sum + c.entries,
      0n,
    );
    nodesRootOff = writeTreeRootTable(
      b,
      opts.nodes.height,
      FbsPageType.InternalPage,
      internalOff,
      totalEntries,
      BigInt(opts.nodes.children.length),
    );
  }

  const chunkRefsInput = opts.chunkRefs ?? { type: "embedded", entries: [] };
  let chunkRefsRootOff: number;
  if (chunkRefsInput.type === "embedded") {
    const leafOff = writeChunkRefsLeafTable(b, chunkRefsInput.entries);
    chunkRefsRootOff = writeTreeRootTable(
      b,
      0,
      FbsPageType.ChunkRefsLeaf,
      leafOff,
      BigInt(chunkRefsInput.entries.length),
    );
  } else {
    const internalOff = writeInternalPageTable(
      b,
      chunkRefsInput.height,
      chunkRefsInput.children,
    );
    const totalEntries = chunkRefsInput.children.reduce(
      (sum, c) => sum + c.entries,
      0n,
    );
    chunkRefsRootOff = writeTreeRootTable(
      b,
      chunkRefsInput.height,
      FbsPageType.InternalPage,
      internalOff,
      totalEntries,
      BigInt(chunkRefsInput.children.length),
    );
  }

  const indexOffsets: number[] = [];
  if (opts.indexes) {
    for (const idx of opts.indexes) {
      const nameOff = b.createString(idx.name);
      const kindOff = b.createString(idx.kind ?? "btree");
      const defBytes =
        idx.definition instanceof Uint8Array
          ? idx.definition
          : utf8Encoder.encode(JSON.stringify(idx.definition));
      const defBytesOff = createByteVector(b, defBytes);
      b.startObject(5);
      b.addFieldStruct(0, writeStructBytes(b, idx.id), 0);
      b.addFieldOffset(1, nameOff, 0);
      b.addFieldOffset(2, kindOff, 0);
      b.addFieldInt8(3, idx.kindVersion ?? 1, 0);
      b.addFieldOffset(4, defBytesOff, 0);
      const defOff = b.endObject();

      let dataType = FbsIndexData.NONE;
      let dataOff = 0;
      if (idx.btree) {
        let baseRootOff: number;
        if (idx.btree.tree.type === "embedded") {
          const leafOff = writeBTreeLeafTable(b, idx.btree.tree.entries);
          baseRootOff = writeTreeRootTable(
            b,
            0,
            FbsPageType.BTreeLeaf,
            leafOff,
            BigInt(idx.btree.tree.entries.length),
          );
        } else {
          const internalOff = writeInternalPageTable(
            b,
            idx.btree.tree.height,
            idx.btree.tree.children,
          );
          const totalEntries = idx.btree.tree.children.reduce(
            (sum, c) => sum + c.entries,
            0n,
          );
          baseRootOff = writeTreeRootTable(
            b,
            idx.btree.tree.height,
            FbsPageType.InternalPage,
            internalOff,
            totalEntries,
            BigInt(idx.btree.tree.children.length),
          );
        }

        const deltaOffsets: number[] = [];
        for (const d of idx.btree.deltas ?? []) {
          let deltaRootOff: number;
          if (d.tree.type === "embedded") {
            const dLeafOff = writeBTreeDeltaLeafTable(b, d.tree.entries);
            deltaRootOff = writeTreeRootTable(
              b,
              0,
              FbsPageType.BTreeDeltaLeaf,
              dLeafOff,
              BigInt(d.tree.entries.length),
            );
          } else {
            const internalOff = writeInternalPageTable(
              b,
              d.tree.height,
              d.tree.children,
            );
            const totalEntries = d.tree.children.reduce(
              (sum, c) => sum + c.entries,
              0n,
            );
            deltaRootOff = writeTreeRootTable(
              b,
              d.tree.height,
              FbsPageType.InternalPage,
              internalOff,
              totalEntries,
              BigInt(d.tree.children.length),
            );
          }
          const minKeyOff = createByteVector(b, d.minKey);
          const maxKeyOff = createByteVector(b, d.maxKey);
          b.startObject(7);
          b.addFieldStruct(0, writeStructBytes(b, d.id), 0);
          b.addFieldInt8(1, d.tier ?? 0, 0);
          b.addFieldOffset(2, deltaRootOff, 0);
          b.addFieldOffset(3, minKeyOff, 0);
          b.addFieldOffset(4, maxKeyOff, 0);
          b.addFieldInt64(5, d.puts, 0n);
          b.addFieldInt64(6, d.tombstones ?? 0n, 0n);
          deltaOffsets.push(b.endObject());
        }
        const deltasVecOff = createOffsetVector(b, deltaOffsets);
        b.startObject(2);
        b.addFieldOffset(0, baseRootOff, 0);
        b.addFieldOffset(1, deltasVecOff, 0);
        dataOff = b.endObject();
        dataType = FbsIndexData.BTreeIndex;
      }

      b.startObject(3);
      b.addFieldOffset(0, defOff, 0);
      b.addFieldInt8(1, dataType, 0);
      if (dataOff) {
        b.addFieldOffset(2, dataOff, 0);
      }
      indexOffsets.push(b.endObject());
    }
  }
  const indexesVecOff =
    indexOffsets.length > 0 ? createOffsetVector(b, indexOffsets) : 0;

  b.startObject(10);
  b.addFieldStruct(0, writeStructBytes(b, opts.id), 0);
  b.addFieldInt64(1, opts.flushedAt ?? 1_765_000_000_000_000n, 0n);
  b.addFieldOffset(2, msgOff, 0);
  b.addFieldOffset(3, metaVecOff, 0);
  b.addFieldInt8(4, 0, 0); // Commit
  b.addFieldInt64(5, opts.generation ?? 0n, 0n);
  b.addFieldOffset(6, nodesRootOff, 0);
  b.addFieldOffset(7, chunkRefsRootOff, 0);
  if (indexesVecOff) {
    b.addFieldOffset(8, indexesVecOff, 0);
  }
  if (opts.parentId) {
    b.addFieldStruct(9, writeStructBytes(b, opts.parentId), 0);
  }
  const snapOff = b.endObject();
  b.finish(snapOff);
  return encodeV3Object(FileType.Snapshot, b.asUint8Array());
}

/** Encode a v3 `SnapshotEntry` record value for `RepoInfo.snapshots` / `snapshot_tree`. */
export function encodeV3SnapshotEntry(opts: {
  parentId?: Uint8Array | null;
  flushedAt?: bigint;
  generation?: bigint;
  message?: string;
  metadata?: Record<string, unknown>;
}): Uint8Array {
  const out: number[] = [];
  const flags = opts.parentId ? 1 : 0;
  out.push(flags);
  if (opts.parentId) {
    for (const byte of opts.parentId) out.push(byte);
  }
  putUvarint(out, opts.flushedAt ?? 1_765_000_000_000_000n);
  putUvarint(out, opts.generation ?? 0n);
  const msgBytes = utf8Encoder.encode(opts.message ?? "commit");
  putUvarint(out, BigInt(msgBytes.length));
  for (const byte of msgBytes) out.push(byte);

  const metaEntries = Object.entries(opts.metadata ?? {}).sort(([a], [c]) =>
    a < c ? -1 : a > c ? 1 : 0,
  );
  putUvarint(out, BigInt(metaEntries.length));
  for (const [k, v] of metaEntries) {
    const kb = utf8Encoder.encode(k);
    const vb = utf8Encoder.encode(JSON.stringify(v));
    putUvarint(out, BigInt(kb.length));
    for (const byte of kb) out.push(byte);
    putUvarint(out, BigInt(vb.length));
    for (const byte of vb) out.push(byte);
  }
  return new Uint8Array(out);
}

export function buildV3RepoInfoObject(opts: {
  version: bigint;
  token: Uint8Array;
  baseToken: Uint8Array;
  changeId?: Uint8Array;
  branches: Record<string, Uint8Array>;
  tags?: Record<string, Uint8Array>;
  config?: Record<string, unknown>;
  inlineSnapshots?: Array<{ id: Uint8Array; entry: Uint8Array }>;
  snapshotTree?: TestTreeInput<Array<{ key: Uint8Array; value: Uint8Array }>>;
}): Uint8Array {
  const b = new flatbuffers.Builder(2048);

  // Status
  b.startObject(3);
  b.addFieldInt8(0, 0, 0); // Online
  b.addFieldInt64(1, 1_765_000_000_000_000n, 0n);
  const statusOff = b.endObject();

  // Optional flexbuffers config
  let configOff = 0;
  if (opts.config) {
    const fb = flexbuffers.builder();
    fb.add(opts.config);
    configOff = createByteVector(b, fb.finish());
  }

  const writeRefs = (refs: Record<string, Uint8Array>): number => {
    const entries = Object.entries(refs).sort(([a], [c]) =>
      a < c ? -1 : a > c ? 1 : 0,
    );
    const offs = entries.map(([name, snapId]) => {
      const nameOff = b.createString(name);
      b.startObject(2);
      b.addFieldOffset(0, nameOff, 0);
      b.addFieldStruct(1, writeStructBytes(b, snapId), 0);
      return b.endObject();
    });
    return createOffsetVector(b, offs);
  };

  const branchesOff = writeRefs(opts.branches);
  const tagsOff = writeRefs(opts.tags ?? {});

  const snapshotsLeafOff = writeRecordLeafTable(
    b,
    (opts.inlineSnapshots ?? []).map((s) => ({ key: s.id, value: s.entry })),
  );

  const snapTreeInput = opts.snapshotTree ?? { type: "embedded", entries: [] };
  let snapshotTreeOff: number;
  if (snapTreeInput.type === "embedded") {
    const leafOff = writeRecordLeafTable(b, snapTreeInput.entries);
    snapshotTreeOff = writeTreeRootTable(
      b,
      0,
      FbsPageType.RecordLeaf,
      leafOff,
      BigInt(snapTreeInput.entries.length),
    );
  } else {
    const internalOff = writeInternalPageTable(
      b,
      snapTreeInput.height,
      snapTreeInput.children,
    );
    snapshotTreeOff = writeTreeRootTable(
      b,
      snapTreeInput.height,
      FbsPageType.InternalPage,
      internalOff,
      BigInt(snapTreeInput.children.length),
      BigInt(snapTreeInput.children.length),
    );
  }

  // Ops leaf containing the current version key (8-byte BE u64)
  const opKey = new Uint8Array(8);
  writeU64BE(opKey, 0, opts.version);
  const opVal: number[] = [];
  putUvarint(opVal, 1_765_000_000_000_000n);
  opVal.push(1); // RepoInitializedUpdate
  const opsLeafOff = writeRecordLeafTable(b, [
    { key: opKey, value: new Uint8Array(opVal) },
  ]);

  const emptyOpsTreeLeafOff = writeRecordLeafTable(b, []);
  const opsTreeOff = writeTreeRootTable(
    b,
    0,
    FbsPageType.RecordLeaf,
    emptyOpsTreeLeafOff,
    0n,
  );

  const changeId = opts.changeId ?? opts.token;

  b.startObject(16);
  b.addFieldInt8(0, 3, 0); // spec_version = 3
  b.addFieldStruct(1, writeStructBytes(b, opts.token), 0);
  b.addFieldStruct(2, writeStructBytes(b, changeId), 0);
  b.addFieldStruct(3, writeStructBytes(b, opts.baseToken), 0);
  b.addFieldOffset(4, statusOff, 0);
  if (configOff) b.addFieldOffset(5, configOff, 0);
  b.addFieldOffset(9, branchesOff, 0);
  b.addFieldOffset(10, tagsOff, 0);
  b.addFieldOffset(12, snapshotsLeafOff, 0);
  b.addFieldOffset(13, snapshotTreeOff, 0);
  b.addFieldOffset(14, opsLeafOff, 0);
  b.addFieldOffset(15, opsTreeOff, 0);
  const repoOff = b.endObject();
  b.finish(repoOff);
  return encodeV3Object(FileType.RepoInfo, b.asUint8Array());
}

/** Format `catalog/created` content bytes for version `n` and 12-byte `token`. */
export function encodeCatalogCreated(n: bigint, token: Uint8Array): Uint8Array {
  const hex = Array.from(token, (b) => b.toString(16).padStart(2, "0")).join(
    "",
  );
  return utf8Encoder.encode(`${n.toString()} ${hex}`);
}

/** Build a 20-byte test NodeId. */
export function makeNodeId20(seed: number): Uint8Array {
  const id = new Uint8Array(20);
  id[5] = 1; // native salt non-zero
  id[19] = seed & 0xff;
  id[18] = (seed >> 8) & 0xff;
  return id;
}

/** Build a 12-byte test ObjectId12. */
export function makeObjectId12(seed: number): Uint8Array {
  const id = new Uint8Array(12);
  id[0] = 0x01;
  id[5] = seed & 0xff;
  id[6] = (seed * 17 + 3) & 0xff;
  id[7] = (seed * 31 + 7) & 0xff;
  id[11] = seed & 0xff;
  return id;
}
