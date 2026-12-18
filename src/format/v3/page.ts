/**
 * Icechunk 3 object decoding, pages, tree roots, snapshots, and repo info
 * (`icechunk-format/src/v3/page.rs` and `icechunk-format/src/v3/repo_info.rs`).
 */

import { ByteBuffer } from "flatbuffers";
import {
  CompressionAlgorithm,
  FileType,
  HEADER_SIZE,
  SpecVersion,
  getDataAfterHeader,
  parseHeader,
  validateFileType,
} from "../header.js";
import {
  parseVirtualChunkContainersFromBytes,
  type VirtualChunkContainer,
} from "../flatbuffers/repo-parser.js";
import type { ChunkPayload, MetadataItem } from "../flatbuffers/types.js";
import { BTreeDeltaLeaf as FbsBTreeDeltaLeaf } from "../flatbuffers/ic3/btree-delta-leaf.js";
import { BTreeIndex as FbsBTreeIndex } from "../flatbuffers/ic3/btree-index.js";
import { BTreeLeaf as FbsBTreeLeaf } from "../flatbuffers/ic3/btree-leaf.js";
import { ChunkRefsLeaf as FbsChunkRefsLeaf } from "../flatbuffers/ic3/chunk-refs-leaf.js";
import { Fields as FbsFields } from "../flatbuffers/ic3/fields.js";
import { IndexData as FbsIndexData } from "../flatbuffers/ic3/index-data.js";
import { InternalPage as FbsInternalPage } from "../flatbuffers/ic3/internal-page.js";
import { Keys as FbsKeys } from "../flatbuffers/ic3/keys.js";
import { Location as FbsLocation } from "../flatbuffers/ic3/location.js";
import { NodeLeaf as FbsNodeLeaf } from "../flatbuffers/ic3/node-leaf.js";
import { ObjectId12 as FbsObjectId12 } from "../flatbuffers/ic3/object-id12.js";
import { PackedRefs as FbsPackedRefs } from "../flatbuffers/ic3/packed-refs.js";
import { Page as FbsPageType } from "../flatbuffers/ic3/page.js";
import { RecordLeaf as FbsRecordLeaf } from "../flatbuffers/ic3/record-leaf.js";
import { RepoInfo as FbsRepoInfo } from "../flatbuffers/ic3/repo-info.js";
import { Snapshot as FbsSnapshot } from "../flatbuffers/ic3/snapshot.js";
import { TreeRoot as FbsTreeRoot } from "../flatbuffers/ic3/tree-root.js";
import { WriterId16 as FbsWriterId16 } from "../flatbuffers/ic3/writer-id16.js";
import { FcKeys, RESTART_INTERVAL } from "./fckey.js";
import { FieldsView } from "./fields.js";
import { V3_NODE_ID_LEN, readU64BE } from "./ids.js";
import {
  V3_BTREE_INDEX_KIND,
  V3_BTREE_INDEX_KIND_VERSION,
  type V3IndexDefData,
} from "./index-def.js";
import { pathFromNodeKey } from "./keys.js";
import {
  NODE_TYPE_ARRAY,
  NODE_TYPE_GROUP,
  gridLen,
  parseArrayMeta,
  type V3ArrayMeta,
  type V3NodeRecord,
  type V3RecordRefs,
} from "./record.js";
import { PackedRefsView, type LocationEntry } from "./refs.js";
import { compareBytes, getUvarint, getUvarintNumber } from "./varint.js";
import { DEFAULT_V3_DECODED_CAP, decompressV3ZstdFrame } from "./zstd-frame.js";

const EMPTY_U8 = new Uint8Array(0);
const EMPTY_U32 = new Uint32Array(0);
const utf8Decoder = new TextDecoder("utf-8", { fatal: true, ignoreBOM: true });

/**
 * Per-object apparent-size budget for FlatBuffer decoding (prevents DAG/alias
 * amplification where many vector slots reference one large table/vector).
 */
class FbsBudget {
  private used = 0;
  private readonly limit: number;

  constructor(payloadLength: number) {
    this.limit = Math.max(64 * 1024, payloadLength * 8);
  }

  charge(bytes: number, label: string): void {
    this.used += bytes;
    if (this.used > this.limit) {
      throw new Error(
        `Malformed v3 ${label}: apparent decoded size exceeds budget (${this.limit} bytes)`,
      );
    }
  }
}

interface FbsTableLike {
  bb: ByteBuffer | null;
  bb_pos: number;
}

/** Validate that a table's position and vtable header lie inside the ByteBuffer. */
function assertTableValid(
  table: FbsTableLike | null,
  label: string,
): asserts table is { bb: ByteBuffer; bb_pos: number } {
  if (!table || !table.bb) {
    throw new Error(`Malformed v3 ${label}: missing table`);
  }
  const bb = table.bb;
  const cap = bb.capacity();
  if (table.bb_pos < 0 || table.bb_pos + 4 > cap) {
    throw new Error(`Malformed v3 ${label}: table position out of bounds`);
  }
  const vtablePos = table.bb_pos - bb.readInt32(table.bb_pos);
  if (vtablePos < 0 || vtablePos + 4 > cap) {
    throw new Error(`Malformed v3 ${label}: vtable out of bounds`);
  }
  const vtableLen = bb.readUint16(vtablePos);
  if (vtableLen < 4 || vtablePos + vtableLen > cap) {
    throw new Error(`Malformed v3 ${label}: vtable length out of bounds`);
  }
}

/** Validate that a FlatBuffer payload has a valid root table header within bounds. */
function assertFlatBufferRoot(bb: ByteBuffer, label: string): void {
  const cap = bb.capacity();
  if (cap < 8) {
    throw new Error(`Malformed v3 ${label}: payload too small (${cap} bytes)`);
  }
  const rootOff = bb.readInt32(0);
  if (rootOff < 4 || rootOff + 4 > cap) {
    throw new Error(`Malformed v3 ${label}: root table offset out of bounds`);
  }
  const vtableRel = bb.readInt32(rootOff);
  const vtablePos = rootOff - vtableRel;
  if (vtablePos < 0 || vtablePos + 4 > cap) {
    throw new Error(`Malformed v3 ${label}: root vtable out of bounds`);
  }
  const vtableLen = bb.readUint16(vtablePos);
  if (vtableLen < 4 || vtablePos + vtableLen > cap) {
    throw new Error(`Malformed v3 ${label}: root vtable length out of bounds`);
  }
}

/**
 * Validate a vector's declared length and byte span inside the enclosing ByteBuffer
 * BEFORE allocating or iterating over elements.
 */
function assertVectorBounds(
  table: FbsTableLike,
  vtableSlotOffset: number,
  elemSize: number,
  label: string,
  budget?: FbsBudget,
): number {
  assertTableValid(table, label);
  const bb = table.bb;
  const cap = bb.capacity();
  const vtablePos = table.bb_pos - bb.readInt32(table.bb_pos);
  const vtableLen = bb.readUint16(vtablePos);
  if (vtableSlotOffset >= vtableLen) {
    return 0;
  }
  const fieldOff = bb.readUint16(vtablePos + vtableSlotOffset);
  if (fieldOff === 0) {
    return 0;
  }
  const fieldPos = table.bb_pos + fieldOff;
  if (fieldPos + 4 > cap) {
    throw new Error(`Malformed v3 ${label}: vector pointer out of bounds`);
  }
  const vecRel = bb.readInt32(fieldPos);
  const vecPos = fieldPos + vecRel;
  if (vecPos < 0 || vecPos + 4 > cap) {
    throw new Error(`Malformed v3 ${label}: vector header out of bounds`);
  }
  const len = bb.readInt32(vecPos);
  if (len < 0) {
    throw new Error(`Malformed v3 ${label}: negative vector length ${len}`);
  }
  const dataStart = vecPos + 4;
  if (len > Math.floor((cap - dataStart) / elemSize)) {
    throw new Error(
      `Malformed v3 ${label}: vector of ${len} x ${elemSize} bytes exceeds buffer (${cap} bytes)`,
    );
  }
  budget?.charge(len * elemSize + 4, label);
  return len;
}

/**
 * Validate and decode a FlatBuffer UTF-8 string field (checking pointer, length,
 * UTF-8 validity without stripping BOM, and charging the apparent-size budget).
 */
function readValidatedString(
  table: FbsTableLike,
  vtableSlotOffset: number,
  budget: FbsBudget,
  label: string,
): string | null {
  assertTableValid(table, label);
  const bb = table.bb;
  const cap = bb.capacity();
  const vtablePos = table.bb_pos - bb.readInt32(table.bb_pos);
  const vtableLen = bb.readUint16(vtablePos);
  if (vtableSlotOffset >= vtableLen) {
    return null;
  }
  const fieldOff = bb.readUint16(vtablePos + vtableSlotOffset);
  if (fieldOff === 0) {
    return null;
  }
  const fieldPos = table.bb_pos + fieldOff;
  if (fieldPos + 4 > cap) {
    throw new Error(`Malformed v3 ${label}: string pointer out of bounds`);
  }
  const strPos = fieldPos + bb.readInt32(fieldPos);
  if (strPos < 0 || strPos + 4 > cap) {
    throw new Error(`Malformed v3 ${label}: string header out of bounds`);
  }
  const len = bb.readInt32(strPos);
  if (len < 0 || strPos + 4 + len > cap) {
    throw new Error(
      `Malformed v3 ${label}: string length ${len} out of bounds`,
    );
  }
  budget.charge(len + 16, label);
  try {
    return utf8Decoder.decode(
      bb.bytes().subarray(strPos + 4, strPos + 4 + len),
    );
  } catch {
    throw new Error(`Malformed v3 ${label}: invalid UTF-8 string`);
  }
}

function readU8Array(
  table: FbsTableLike,
  vtableSlotOffset: number,
  getArray: () => Uint8Array | null,
  label: string,
  budget?: FbsBudget,
): Uint8Array {
  const len = assertVectorBounds(table, vtableSlotOffset, 1, label, budget);
  if (len === 0) return EMPTY_U8;
  return getArray() ?? EMPTY_U8;
}

function readU32Array(
  table: FbsTableLike,
  vtableSlotOffset: number,
  getAt: (i: number) => number | null,
  getArray: () => Uint32Array | null,
  label: string,
  budget?: FbsBudget,
): Uint32Array {
  const length = assertVectorBounds(table, vtableSlotOffset, 4, label, budget);
  if (length === 0) return EMPTY_U32;
  const bb = table.bb!;
  const fieldOff = bb.__offset(table.bb_pos, vtableSlotOffset);
  const vecStart = bb.__vector(table.bb_pos + fieldOff);
  const byteOffset = bb.bytes().byteOffset + vecStart;
  if (byteOffset % 4 === 0) {
    const arr = getArray();
    if (arr) return arr;
  }
  const out = new Uint32Array(length);
  for (let i = 0; i < length; i++) {
    out[i] = getAt(i) ?? 0;
  }
  return out;
}

function readFixedStruct(
  obj: FbsTableLike | null,
  byteLen: number,
  label: string,
  budget?: FbsBudget,
): Uint8Array {
  if (!obj || !obj.bb) {
    throw new Error(`Malformed v3 object: missing ${label}`);
  }
  const bytes = obj.bb.bytes();
  if (obj.bb_pos < 0 || obj.bb_pos + byteLen > bytes.length) {
    throw new Error(
      `Malformed v3 object: ${label} truncated (need ${byteLen} bytes at ${obj.bb_pos} of ${bytes.length})`,
    );
  }
  budget?.charge(byteLen, label);
  return bytes.slice(obj.bb_pos, obj.bb_pos + byteLen);
}

function readObjectId12(
  obj: FbsObjectId12 | null,
  label: string,
  budget?: FbsBudget,
): Uint8Array {
  return readFixedStruct(obj, 12, label, budget);
}

/**
 * Decode an Icechunk 3 object envelope: verify header (spec version 3, expected
 * file type, Zstd compression) and strictly decompress + checksum-verify the
 * single Zstandard frame with a decoded-size cap.
 */
export function decodeV3Object(
  data: Uint8Array,
  expectedType: FileType,
  decodedCap = DEFAULT_V3_DECODED_CAP,
): Uint8Array {
  if (data.length < HEADER_SIZE) {
    throw new Error(
      `V3 object too small: ${data.length} bytes, need at least ${HEADER_SIZE}`,
    );
  }
  const header = parseHeader(data);
  if (header.specVersion !== SpecVersion.V3_0) {
    throw new Error(
      `Expected Icechunk v3 object, got spec version ${header.specVersion}`,
    );
  }
  validateFileType(header, expectedType);

  if (header.compression !== CompressionAlgorithm.Zstd) {
    throw new Error(
      `Malformed Icechunk 3 object: expected Zstd compression, got ${header.compression}`,
    );
  }
  const frame = getDataAfterHeader(data);
  return decompressV3ZstdFrame(frame, decodedCap);
}

function parseKeysTable(k: FbsKeys | null, budget: FbsBudget): FcKeys {
  assertTableValid(k, "Keys");
  const entries = readU8Array(
    k,
    4,
    () => k.entriesArray(),
    "Keys.entries",
    budget,
  );
  const restarts = readU32Array(
    k,
    6,
    (i) => k.restarts(i),
    () => k.restartsArray(),
    "Keys.restarts",
    budget,
  );
  const count = k.count();
  budget.charge(count * 4 + 16, "Keys.count");
  return new FcKeys(entries, restarts, count, k.interval());
}

function parseFieldsTable(f: FbsFields | null, budget: FbsBudget): FieldsView {
  assertTableValid(f, "Fields");
  budget.charge(32, "Fields");
  return new FieldsView({
    scopes: readU8Array(f, 4, () => f.scopesArray(), "Fields.scopes", budget),
    names: readU8Array(f, 6, () => f.namesArray(), "Fields.names", budget),
    nameEnds: readU32Array(
      f,
      8,
      (i) => f.nameEnds(i),
      () => f.nameEndsArray(),
      "Fields.name_ends",
      budget,
    ),
    values: readU8Array(f, 10, () => f.valuesArray(), "Fields.values", budget),
    valueEnds: readU32Array(
      f,
      12,
      (i) => f.valueEnds(i),
      () => f.valueEndsArray(),
      "Fields.value_ends",
      budget,
    ),
    recordIds: readU8Array(
      f,
      14,
      () => f.recordIdsArray(),
      "Fields.record_ids",
      budget,
    ),
    recordEnds: readU32Array(
      f,
      16,
      (i) => f.recordEnds(i),
      () => f.recordEndsArray(),
      "Fields.record_ends",
      budget,
    ),
  });
}

function parsePackedRefsTable(
  owner: FbsTableLike,
  writersSlot: number,
  locationsSlot: number,
  r: FbsPackedRefs | null,
  getWriter: (i: number, obj?: FbsWriterId16) => FbsWriterId16 | null,
  getLocation: (i: number, obj?: FbsLocation) => FbsLocation | null,
  budget: FbsBudget,
): PackedRefsView {
  assertTableValid(r, "PackedRefs");
  budget.charge(32, "PackedRefs");

  const writersLength = assertVectorBounds(
    owner,
    writersSlot,
    16,
    "PackedRefs.writers",
    budget,
  );
  const locationsLength = assertVectorBounds(
    owner,
    locationsSlot,
    4,
    "PackedRefs.locations",
    budget,
  );

  const writerTable: Uint8Array[] = new Array(writersLength);
  const wReusable = new FbsWriterId16();
  for (let i = 0; i < writersLength; i++) {
    writerTable[i] = readFixedStruct(
      getWriter(i, wReusable),
      16,
      `writers[${i}]`,
      budget,
    );
  }

  const locationTable: LocationEntry[] = new Array(locationsLength);
  const lReusable = new FbsLocation();
  for (let i = 0; i < locationsLength; i++) {
    const loc = getLocation(i, lReusable);
    assertTableValid(loc, `locations[${i}]`);
    const url = readValidatedString(loc, 4, budget, `locations[${i}].url`);
    if (url === null) {
      throw new Error(`Malformed v3 page: location ${i} missing url`);
    }
    const etag = readValidatedString(loc, 6, budget, `locations[${i}].etag`);
    const lastModified = loc.lastModified();
    if (etag !== null && lastModified !== null) {
      throw new Error(
        `Malformed v3 page: location ${url} has both etag and last_modified`,
      );
    }
    locationTable[i] = {
      url,
      etag,
      lastModified: lastModified ?? 0,
    };
  }

  return new PackedRefsView({
    blockPos: readU32Array(
      r,
      4,
      (i) => r.blockPos(i),
      () => r.blockPosArray(),
      "PackedRefs.block_pos",
      budget,
    ),
    kinds: readU8Array(r, 6, () => r.kindsArray(), "PackedRefs.kinds", budget),
    uniformKind: r.uniformKind(),
    writersCol: readU8Array(
      r,
      10,
      () => r.writersArray(),
      "PackedRefs.writers",
      budget,
    ),
    seqs: readU8Array(r, 12, () => r.seqsArray(), "PackedRefs.seqs", budget),
    locationsCol: readU8Array(
      r,
      14,
      () => r.locationsArray(),
      "PackedRefs.locations",
      budget,
    ),
    offsets: readU8Array(
      r,
      16,
      () => r.offsetsArray(),
      "PackedRefs.offsets",
      budget,
    ),
    lengths: readU8Array(
      r,
      18,
      () => r.lengthsArray(),
      "PackedRefs.lengths",
      budget,
    ),
    payloadEnds: readU32Array(
      r,
      20,
      (i) => r.payloadEnds(i),
      () => r.payloadEndsArray(),
      "PackedRefs.payload_ends",
      budget,
    ),
    payloads: readU8Array(
      r,
      22,
      () => r.payloadsArray(),
      "PackedRefs.payloads",
      budget,
    ),
    v2ChunkPos: readU32Array(
      r,
      24,
      (i) => r.v2ChunkPos(i),
      () => r.v2ChunkPosArray(),
      "PackedRefs.v2_chunk_pos",
      budget,
    ),
    v2ChunkIds: readU8Array(
      r,
      26,
      () => r.v2ChunkIdsArray(),
      "PackedRefs.v2_chunk_ids",
      budget,
    ),
    writerTable,
    locationTable,
  });
}

// =============================================================================
// Decoded Page Representations
// =============================================================================

export class V3InternalPage {
  readonly kind = "internal" as const;
  readonly level: number;
  readonly keys: FcKeys;
  readonly childIds: Uint8Array[];
  readonly childEntries: bigint[];

  constructor(
    level: number,
    keys: FcKeys,
    childIds: Uint8Array[],
    childEntries: bigint[],
  ) {
    this.level = level;
    this.keys = keys;
    this.childIds = childIds;
    this.childEntries = childEntries;
  }

  get length(): number {
    return this.keys.length;
  }

  /** Total entries stored under children `[0, count)`. */
  entriesBefore(count: number): bigint {
    let sum = 0n;
    for (let i = 0; i < count; i++) {
      sum += this.childEntries[i]!;
    }
    return sum;
  }

  /** Total entries stored under children `[start, end)`. */
  entriesInRange(start: number, end: number): bigint {
    let sum = 0n;
    for (let i = start; i < end; i++) {
      sum += this.childEntries[i]!;
    }
    return sum;
  }

  /** Index of the child whose key interval holds `key`. */
  childIndex(key: Uint8Array): number {
    const pp = this.keys.partitionPoint((k) => compareBytes(k, key) <= 0);
    return Math.max(0, pp - 1);
  }

  /** Exclusive range `[first, last)` of children overlapping `[lo, hi)`. */
  overlapping(lo: Uint8Array, hi: Uint8Array | null): [number, number] {
    const first = this.childIndex(lo);
    let last: number;
    if (hi !== null) {
      const pp = this.keys.partitionPoint((k) => compareBytes(k, hi) < 0);
      last = Math.max(first, Math.max(0, pp - 1));
    } else {
      last = Math.max(0, this.length - 1);
    }
    return [first, last + 1];
  }
}

export class V3NodeLeafPage {
  readonly kind = "node_leaf" as const;
  readonly keys: FcKeys;
  private readonly nodeIds: Uint8Array[];
  private readonly types: Uint8Array;
  private readonly fields: FieldsView;
  private readonly arrayMeta: Uint8Array;
  private readonly arrayMetaEnds: Uint32Array;
  private readonly arrayOfRecord: Uint32Array;
  private readonly refs: PackedRefsView;

  constructor(params: {
    keys: FcKeys;
    nodeIds: Uint8Array[];
    types: Uint8Array;
    fields: FieldsView;
    arrayMeta: Uint8Array;
    arrayMetaEnds: Uint32Array;
    arrayOfRecord: Uint32Array;
    refs: PackedRefsView;
  }) {
    this.keys = params.keys;
    this.nodeIds = params.nodeIds;
    this.types = params.types;
    this.fields = params.fields;
    this.arrayMeta = params.arrayMeta;
    this.arrayMetaEnds = params.arrayMetaEnds;
    this.arrayOfRecord = params.arrayOfRecord;
    this.refs = params.refs;
  }

  get length(): number {
    return this.keys.length;
  }

  nodeRecordWithKey(i: number, key: Uint8Array): V3NodeRecord {
    if (i < 0 || i >= this.length) {
      throw new Error(`Node record index ${i} out of bounds (${this.length})`);
    }
    const id = this.nodeIds[i];
    const path = pathFromNodeKey(key);
    const userData = this.fields.reassembleJson(i);
    const t = this.types[i];

    if (t === NODE_TYPE_GROUP) {
      return {
        key,
        node: {
          id,
          path,
          userData,
          nodeData: { type: "group" },
        },
        arrayMeta: null,
      };
    }

    if (t === NODE_TYPE_ARRAY) {
      const a = this.arrayOfRecord[i];
      const start = a === 0 ? 0 : this.arrayMetaEnds[a - 1];
      const end = this.arrayMetaEnds[a];
      const metaEntry = parseArrayMeta(this.arrayMeta.subarray(start, end));

      let refs: V3RecordRefs;
      if (metaEntry.placement.type === "in_tree") {
        refs = { type: "in_tree" };
      } else if (metaEntry.placement.type === "dense") {
        const blockRefs = this.refs.decodeBlock(metaEntry.placement.block);
        const grid = gridLen(metaEntry.numChunks);
        if (grid !== blockRefs.length) {
          throw new Error(
            `Malformed v3 NodeLeaf: ${blockRefs.length} dense refs for grid of ${grid} chunks`,
          );
        }
        refs = { type: "dense", refs: blockRefs };
      } else {
        const blockRefs = this.refs.decodeBlock(metaEntry.placement.block);
        if (blockRefs.length !== metaEntry.placement.coords.length) {
          throw new Error(
            `Malformed v3 NodeLeaf: ${blockRefs.length} sparse refs for ${metaEntry.placement.coords.length} coords`,
          );
        }
        refs = {
          type: "sparse",
          coords: metaEntry.placement.coords,
          refs: blockRefs,
        };
      }

      const arrayMeta: V3ArrayMeta = {
        shape: metaEntry.shape,
        numChunks: metaEntry.numChunks,
        dimensionNames: metaEntry.dimensionNames,
        keyOrder: metaEntry.keyOrder,
        refsStamp: metaEntry.refsStamp,
        refs,
      };

      return {
        key,
        node: {
          id,
          path,
          userData,
          nodeData: {
            type: "array",
            shape: metaEntry.shape,
            dimensionNames: metaEntry.dimensionNames,
            manifests: [],
          },
        },
        arrayMeta,
      };
    }

    throw new Error(`Malformed v3 NodeLeaf: unknown node type ${t}`);
  }

  nodeRecord(i: number): V3NodeRecord {
    return this.nodeRecordWithKey(i, this.keys.get(i));
  }

  nodeRecordsIn(start: number, end: number): V3NodeRecord[] {
    const keys = this.keys.keysIn(start, end);
    const out: V3NodeRecord[] = new Array(keys.length);
    for (let k = 0; k < keys.length; k++) {
      out[k] = this.nodeRecordWithKey(start + k, keys[k]);
    }
    return out;
  }
}

export class V3ChunkRefsLeafPage {
  readonly kind = "chunk_refs_leaf" as const;
  readonly keys: FcKeys;
  private readonly refs: PackedRefsView;

  constructor(keys: FcKeys, refs: PackedRefsView) {
    const n = keys.length;
    const expectedBlocks = Math.ceil(n / RESTART_INTERVAL);
    if (refs.blockCount !== expectedBlocks) {
      throw new Error(
        `Malformed v3 ChunkRefsLeaf: ${refs.blockCount} blocks for ${n} keys`,
      );
    }
    for (let b = 0; b < expectedBlocks; b++) {
      const expected = Math.min(n - b * RESTART_INTERVAL, RESTART_INTERVAL);
      const len = refs.blockLength(b);
      if (len !== expected) {
        throw new Error(
          `Malformed v3 ChunkRefsLeaf: block ${b} has ${len} refs, expected ${expected}`,
        );
      }
    }
    this.keys = keys;
    this.refs = refs;
  }

  get length(): number {
    return this.keys.length;
  }

  chunkRef(i: number): ChunkPayload {
    if (i < 0 || i >= this.length) {
      throw new Error(`ChunkRef index ${i} out of bounds (${this.length})`);
    }
    const blockIdx = Math.floor(i / RESTART_INTERVAL);
    const offsetInBlock = i % RESTART_INTERVAL;
    const block = this.refs.decodeBlock(blockIdx);
    return block[offsetInBlock];
  }
}

export class V3RecordLeafPage {
  readonly kind = "record_leaf" as const;
  readonly keys: FcKeys;
  private readonly values: Uint8Array;
  private readonly valueEnds: Uint32Array;

  constructor(keys: FcKeys, values: Uint8Array, valueEnds: Uint32Array) {
    const n = keys.length;
    if (valueEnds.length !== n) {
      throw new Error(
        `Malformed v3 RecordLeaf: ${valueEnds.length} value ends for ${n} keys`,
      );
    }
    let prev = 0;
    for (let i = 0; i < n; i++) {
      if (valueEnds[i] < prev) {
        throw new Error(`Malformed v3 RecordLeaf: value ends not sorted`);
      }
      prev = valueEnds[i];
    }
    const last = n > 0 ? valueEnds[n - 1] : 0;
    if (last !== values.length) {
      throw new Error(
        `Malformed v3 RecordLeaf: value ends stop at ${last} of ${values.length}`,
      );
    }
    this.keys = keys;
    this.values = values;
    this.valueEnds = valueEnds;
  }

  get length(): number {
    return this.keys.length;
  }

  recordValue(i: number): Uint8Array {
    if (i < 0 || i >= this.length) {
      throw new Error(`Record index ${i} out of bounds (${this.length})`);
    }
    const start = i === 0 ? 0 : this.valueEnds[i - 1];
    return this.values.subarray(start, this.valueEnds[i]);
  }
}

export class V3BTreeLeafPage {
  readonly kind = "btree_leaf" as const;
  readonly keys: FcKeys;

  constructor(keys: FcKeys) {
    this.keys = keys;
  }

  get length(): number {
    return this.keys.length;
  }
}

export class V3BTreeDeltaLeafPage {
  readonly kind = "btree_delta_leaf" as const;
  readonly keys: FcKeys;
  private readonly puts: Uint8Array;

  constructor(keys: FcKeys, puts: Uint8Array) {
    const expectedBytes = Math.ceil(keys.length / 8);
    if (puts.length !== expectedBytes) {
      throw new Error(
        `Malformed v3 BTreeDeltaLeaf: ${puts.length} puts bytes for ${keys.length} keys (expected ${expectedBytes})`,
      );
    }
    this.keys = keys;
    this.puts = puts;
  }

  get length(): number {
    return this.keys.length;
  }

  /** True if entry `i` is a put; false if it is a tombstone. */
  isPut(i: number): boolean {
    if (i < 0 || i >= this.length) {
      throw new Error(`Delta entry index ${i} out of bounds (${this.length})`);
    }
    return (this.puts[i >>> 3]! & (1 << (i & 7))) !== 0;
  }
}

export type V3LeafPage =
  | V3NodeLeafPage
  | V3ChunkRefsLeafPage
  | V3RecordLeafPage
  | V3BTreeLeafPage
  | V3BTreeDeltaLeafPage;

export type V3Page = V3InternalPage | V3LeafPage;

export interface V3TreeRoot<TLeaf extends V3LeafPage> {
  height: number;
  root: V3InternalPage | TLeaf;
  entryCount: bigint;
  objectCount: bigint;
  storedBytes: bigint;
}

// =============================================================================
// FlatBuffer Table Parsers
// =============================================================================

function parseInternalPageTable(
  p: FbsInternalPage,
  budget: FbsBudget,
): V3InternalPage {
  assertTableValid(p, "InternalPage");
  const keys = parseKeysTable(p.keys(), budget);
  const n = keys.length;
  const level = p.level();
  const childrenLen = assertVectorBounds(
    p,
    8,
    12,
    "InternalPage.children",
    budget,
  );
  const childEntriesLen = assertVectorBounds(
    p,
    10,
    8,
    "InternalPage.child_entries",
    budget,
  );
  const childStoredBytesLen = assertVectorBounds(
    p,
    12,
    8,
    "InternalPage.child_stored_bytes",
    budget,
  );
  const childObjectsLen = assertVectorBounds(
    p,
    14,
    8,
    "InternalPage.child_objects",
    budget,
  );
  if (
    level === 0 ||
    n === 0 ||
    childrenLen !== n ||
    childEntriesLen !== n ||
    childStoredBytesLen !== n ||
    childObjectsLen !== n
  ) {
    throw new Error(
      `Malformed v3 InternalPage: level=${level}, keys=${n}, children=${childrenLen}`,
    );
  }
  budget.charge(n * 16 + 32, "InternalPage.arrays");
  const childIds: Uint8Array[] = new Array(n);
  const childEntries: bigint[] = new Array(n);
  const reusable = new FbsObjectId12();
  for (let i = 0; i < n; i++) {
    childIds[i] = readObjectId12(
      p.children(i, reusable),
      `children[${i}]`,
      budget,
    );
    childEntries[i] = p.childEntries(i) ?? 0n;
  }
  return new V3InternalPage(level, keys, childIds, childEntries);
}

function parseNodeLeafTable(l: FbsNodeLeaf, budget: FbsBudget): V3NodeLeafPage {
  assertTableValid(l, "NodeLeaf");
  const keys = parseKeysTable(l.keys(), budget);
  const n = keys.length;
  const nodeIdsLen = assertVectorBounds(
    l,
    6,
    V3_NODE_ID_LEN,
    "NodeLeaf.node_ids",
    budget,
  );
  const types = readU8Array(
    l,
    8,
    () => l.typesArray(),
    "NodeLeaf.types",
    budget,
  );
  const fields = parseFieldsTable(l.fields(), budget);
  const arrayMeta = readU8Array(
    l,
    12,
    () => l.arrayMetaArray(),
    "NodeLeaf.array_meta",
    budget,
  );
  const arrayMetaEnds = readU32Array(
    l,
    14,
    (i) => l.arrayMetaEnds(i),
    () => l.arrayMetaEndsArray(),
    "NodeLeaf.array_meta_ends",
    budget,
  );
  const refs = parsePackedRefsTable(
    l,
    18,
    20,
    l.refs(),
    (i, obj) => l.writers(i, obj),
    (i, obj) => l.locations(i, obj),
    budget,
  );

  if (nodeIdsLen !== n || types.length !== n || fields.recordCount !== n) {
    throw new Error(
      `Malformed v3 NodeLeaf: ${n} keys, ${nodeIdsLen} nodeIds, ${types.length} types, ${fields.recordCount} docs`,
    );
  }

  budget.charge(n * 4 + 32, "NodeLeaf.arrays");
  const nodeIds: Uint8Array[] = new Array(n);
  const idReusable = n > 0 ? l.nodeIds(0) : null;
  for (let i = 0; i < n; i++) {
    const idObj = i === 0 ? idReusable : l.nodeIds(i, idReusable ?? undefined);
    nodeIds[i] = readFixedStruct(
      idObj,
      V3_NODE_ID_LEN,
      `node_ids[${i}]`,
      budget,
    );
  }

  let arrays = 0;
  const arrayOfRecord = new Uint32Array(n);
  for (let i = 0; i < n; i++) {
    arrayOfRecord[i] = arrays;
    const t = types[i];
    if (t === NODE_TYPE_GROUP) {
      // group
    } else if (t === NODE_TYPE_ARRAY) {
      arrays++;
    } else {
      throw new Error(`Malformed v3 NodeLeaf: unknown node type ${t}`);
    }
  }

  const lastMetaEnd =
    arrayMetaEnds.length > 0 ? arrayMetaEnds[arrayMetaEnds.length - 1] : 0;
  let metaSorted = true;
  for (let i = 1; i < arrayMetaEnds.length; i++) {
    if (arrayMetaEnds[i] < arrayMetaEnds[i - 1]) {
      metaSorted = false;
      break;
    }
  }
  if (
    arrayMetaEnds.length !== arrays ||
    !metaSorted ||
    lastMetaEnd !== arrayMeta.length
  ) {
    throw new Error(
      `Malformed v3 NodeLeaf: ${arrays} arrays, ${arrayMetaEnds.length} meta ends ending at ${lastMetaEnd} of ${arrayMeta.length}`,
    );
  }

  return new V3NodeLeafPage({
    keys,
    nodeIds,
    types,
    fields,
    arrayMeta,
    arrayMetaEnds,
    arrayOfRecord,
    refs,
  });
}

function parseChunkRefsLeafTable(
  l: FbsChunkRefsLeaf,
  budget: FbsBudget,
): V3ChunkRefsLeafPage {
  assertTableValid(l, "ChunkRefsLeaf");
  const keys = parseKeysTable(l.keys(), budget);
  const refs = parsePackedRefsTable(
    l,
    8,
    10,
    l.refs(),
    (i, obj) => l.writers(i, obj),
    (i, obj) => l.locations(i, obj),
    budget,
  );
  return new V3ChunkRefsLeafPage(keys, refs);
}

function parseRecordLeafTable(
  l: FbsRecordLeaf,
  budget: FbsBudget,
): V3RecordLeafPage {
  assertTableValid(l, "RecordLeaf");
  const keys = parseKeysTable(l.keys(), budget);
  const values = readU8Array(
    l,
    6,
    () => l.valuesArray(),
    "RecordLeaf.values",
    budget,
  );
  const valueEnds = readU32Array(
    l,
    8,
    (i) => l.valueEnds(i),
    () => l.valueEndsArray(),
    "RecordLeaf.value_ends",
    budget,
  );
  return new V3RecordLeafPage(keys, values, valueEnds);
}

function parseBTreeLeafTable(
  l: FbsBTreeLeaf,
  budget: FbsBudget,
): V3BTreeLeafPage {
  assertTableValid(l, "BTreeLeaf");
  return new V3BTreeLeafPage(parseKeysTable(l.keys(), budget));
}

function parseBTreeDeltaLeafTable(
  l: FbsBTreeDeltaLeaf,
  budget: FbsBudget,
): V3BTreeDeltaLeafPage {
  assertTableValid(l, "BTreeDeltaLeaf");
  const keys = parseKeysTable(l.keys(), budget);
  const puts = readU8Array(
    l,
    6,
    () => l.putsArray(),
    "BTreeDeltaLeaf.puts",
    budget,
  );
  return new V3BTreeDeltaLeafPage(keys, puts);
}

function parseTreeRoot<TLeaf extends V3LeafPage>(
  tr: FbsTreeRoot | null,
  expectedLeafUnion: FbsPageType,
  parseLeaf: (tr: FbsTreeRoot) => TLeaf,
  label: string,
  budget: FbsBudget,
): V3TreeRoot<TLeaf> {
  assertTableValid(tr, `${label} TreeRoot`);
  budget.charge(32, `${label} TreeRoot`);
  const height = tr.height();
  const rootType = tr.rootType();

  if (height === 0) {
    if (rootType !== expectedLeafUnion) {
      throw new Error(
        `Malformed v3 ${label} TreeRoot: height 0 with root type ${rootType}`,
      );
    }
    return {
      height,
      root: parseLeaf(tr),
      entryCount: tr.entryCount(),
      objectCount: tr.objectCount(),
      storedBytes: tr.storedBytes(),
    };
  }

  if (rootType !== FbsPageType.InternalPage) {
    throw new Error(
      `Malformed v3 ${label} TreeRoot: height ${height} with non-internal root type ${rootType}`,
    );
  }
  const internalTable = tr.root(
    new FbsInternalPage(),
  ) as FbsInternalPage | null;
  assertTableValid(internalTable, `${label} TreeRoot.root`);
  const internal = parseInternalPageTable(internalTable, budget);
  if (internal.level !== height) {
    throw new Error(
      `Malformed v3 ${label} TreeRoot: height ${height} != internal level ${internal.level}`,
    );
  }
  return {
    height,
    root: internal,
    entryCount: tr.entryCount(),
    objectCount: tr.objectCount(),
    storedBytes: tr.storedBytes(),
  };
}

/** Decode a fetched page object (including 39-byte header + zstd frame). */
export function parseV3PageObject(
  data: Uint8Array,
  expectedType:
    | FileType.V3NodeLeaf
    | FileType.V3ChunkRefsLeaf
    | FileType.V3BTreeLeaf
    | FileType.V3BTreeDeltaLeaf
    | FileType.V3RecordLeaf
    | FileType.V3Internal,
): V3Page {
  const payload = decodeV3Object(data, expectedType);
  const bb = new ByteBuffer(payload);
  assertFlatBufferRoot(bb, `Page(${expectedType})`);
  const budget = new FbsBudget(payload.length);
  switch (expectedType) {
    case FileType.V3Internal:
      return parseInternalPageTable(
        FbsInternalPage.getRootAsInternalPage(bb),
        budget,
      );
    case FileType.V3NodeLeaf:
      return parseNodeLeafTable(FbsNodeLeaf.getRootAsNodeLeaf(bb), budget);
    case FileType.V3ChunkRefsLeaf:
      return parseChunkRefsLeafTable(
        FbsChunkRefsLeaf.getRootAsChunkRefsLeaf(bb),
        budget,
      );
    case FileType.V3BTreeLeaf:
      return parseBTreeLeafTable(FbsBTreeLeaf.getRootAsBTreeLeaf(bb), budget);
    case FileType.V3BTreeDeltaLeaf:
      return parseBTreeDeltaLeafTable(
        FbsBTreeDeltaLeaf.getRootAsBTreeDeltaLeaf(bb),
        budget,
      );
    case FileType.V3RecordLeaf:
      return parseRecordLeafTable(
        FbsRecordLeaf.getRootAsRecordLeaf(bb),
        budget,
      );
  }
}

// =============================================================================
// V3 Secondary Indexes
// =============================================================================

export interface V3BTreeDelta {
  id: Uint8Array;
  tier: number;
  tree: V3TreeRoot<V3BTreeDeltaLeafPage>;
  minKey: Uint8Array;
  maxKey: Uint8Array;
  puts: bigint;
  tombstones: bigint;
}

export interface V3BTreeIndex {
  tree: V3TreeRoot<V3BTreeLeafPage>;
  /** Oldest first. */
  deltas: V3BTreeDelta[];
}

export interface V3IndexEntry {
  def: V3IndexDefData;
  /** Decoded B-tree index data, or `null` if the index kind/version is unsupported. */
  btree: V3BTreeIndex | null;
}

// =============================================================================
// V3 Snapshot
// =============================================================================

export interface ParsedV3Snapshot {
  id: Uint8Array;
  parentId: Uint8Array | null;
  flushedAt: bigint;
  message: string;
  metadata: MetadataItem[];
  generation: bigint;
  nodes: V3TreeRoot<V3NodeLeafPage>;
  chunkRefs: V3TreeRoot<V3ChunkRefsLeafPage>;
  indexes: V3IndexEntry[];
}

/** Parse a v3 snapshot object from raw bytes (header + zstd + FlatBuffer). */
export function parseV3Snapshot(data: Uint8Array): ParsedV3Snapshot {
  const payload = decodeV3Object(data, FileType.Snapshot);
  return parseV3SnapshotPayload(payload);
}

/** Parse a v3 snapshot from decompressed FlatBuffer bytes. */
export function parseV3SnapshotPayload(payload: Uint8Array): ParsedV3Snapshot {
  const bb = new ByteBuffer(payload);
  assertFlatBufferRoot(bb, "Snapshot");
  const budget = new FbsBudget(payload.length);
  const snap = FbsSnapshot.getRootAsSnapshot(bb);

  const id = readObjectId12(snap.id(), "Snapshot.id", budget);
  const parentObj = snap.parentId();
  const parentId =
    parentObj !== null
      ? readObjectId12(parentObj, "Snapshot.parent_id", budget)
      : null;

  const message = readValidatedString(snap, 8, budget, "Snapshot.message");
  if (message === null) {
    throw new Error("Malformed v3 Snapshot: missing message");
  }

  const metaLen = assertVectorBounds(snap, 10, 4, "Snapshot.metadata", budget);
  const metadata: MetadataItem[] = new Array(metaLen);
  for (let i = 0; i < metaLen; i++) {
    const item = snap.metadata(i);
    assertTableValid(item, `Snapshot.metadata[${i}]`);
    const name = readValidatedString(
      item,
      4,
      budget,
      `Snapshot.metadata[${i}].name`,
    );
    const val = readU8Array(
      item,
      6,
      () => item.valueArray(),
      `Snapshot.metadata[${i}].value`,
      budget,
    );
    if (name === null) {
      throw new Error(`Malformed v3 Snapshot: invalid metadata item at ${i}`);
    }
    budget.charge(val.length, `Snapshot.metadata[${i}].value`);
    metadata[i] = { name, value: val.slice() };
  }

  const nodes = parseTreeRoot<V3NodeLeafPage>(
    snap.nodes(),
    FbsPageType.NodeLeaf,
    (tr) => {
      const leaf = tr.root(new FbsNodeLeaf()) as FbsNodeLeaf | null;
      assertTableValid(leaf, "Snapshot.nodes");
      return parseNodeLeafTable(leaf, budget);
    },
    "nodes",
    budget,
  );

  const chunkRefs = parseTreeRoot<V3ChunkRefsLeafPage>(
    snap.chunkRefs(),
    FbsPageType.ChunkRefsLeaf,
    (tr) => {
      const leaf = tr.root(new FbsChunkRefsLeaf()) as FbsChunkRefsLeaf | null;
      assertTableValid(leaf, "Snapshot.chunk_refs");
      return parseChunkRefsLeafTable(leaf, budget);
    },
    "chunk_refs",
    budget,
  );

  const indexesLen = assertVectorBounds(
    snap,
    20,
    4,
    "Snapshot.indexes",
    budget,
  );
  const indexes: V3IndexEntry[] = new Array(indexesLen);
  for (let i = 0; i < indexesLen; i++) {
    const idxTable = snap.indexes(i);
    assertTableValid(idxTable, `Snapshot.indexes[${i}]`);
    const defTable = idxTable.def();
    assertTableValid(defTable, `Snapshot.indexes[${i}].def`);
    const defId = readFixedStruct(
      defTable.id(),
      V3_NODE_ID_LEN,
      `Snapshot.indexes[${i}].def.id`,
      budget,
    );
    const name = readValidatedString(
      defTable,
      6,
      budget,
      `Snapshot.indexes[${i}].def.name`,
    );
    const kind = readValidatedString(
      defTable,
      8,
      budget,
      `Snapshot.indexes[${i}].def.kind`,
    );
    const kindVersion = defTable.kindVersion();
    if (name === null || kind === null || kindVersion === 0) {
      throw new Error(
        `Malformed v3 Snapshot: index ${i} has invalid def metadata`,
      );
    }
    const defView = readU8Array(
      defTable,
      12,
      () => defTable.definitionArray(),
      `Snapshot.indexes[${i}].def.definition`,
      budget,
    );
    budget.charge(defView.length, `Snapshot.indexes[${i}].def.definition`);
    const definition = defView.slice();

    const def: V3IndexDefData = {
      id: defId,
      name,
      kind,
      kindVersion,
      definition,
    };

    let btree: V3BTreeIndex | null = null;
    if (
      kind === V3_BTREE_INDEX_KIND &&
      kindVersion === V3_BTREE_INDEX_KIND_VERSION
    ) {
      const dataType = idxTable.dataType();
      if (dataType !== FbsIndexData.BTreeIndex) {
        throw new Error(
          `Malformed v3 Snapshot: index "${name}" has unexpected dataType ${dataType}`,
        );
      }
      const btreeTable = idxTable.data(
        new FbsBTreeIndex(),
      ) as FbsBTreeIndex | null;
      assertTableValid(btreeTable, `Snapshot.indexes[${i}].data`);
      const tree = parseTreeRoot<V3BTreeLeafPage>(
        btreeTable.tree(),
        FbsPageType.BTreeLeaf,
        (tr) => {
          const leaf = tr.root(new FbsBTreeLeaf()) as FbsBTreeLeaf | null;
          assertTableValid(leaf, `index(${name}).root`);
          return parseBTreeLeafTable(leaf, budget);
        },
        `index(${name})`,
        budget,
      );

      const deltasLen = assertVectorBounds(
        btreeTable,
        6,
        4,
        `index(${name}).deltas`,
        budget,
      );
      const deltas: V3BTreeDelta[] = new Array(deltasLen);
      for (let d = 0; d < deltasLen; d++) {
        const deltaTable = btreeTable.deltas(d);
        assertTableValid(deltaTable, `index(${name}).deltas[${d}]`);
        const deltaId = readObjectId12(
          deltaTable.id(),
          `index(${name}).deltas[${d}].id`,
          budget,
        );
        const deltaTree = parseTreeRoot<V3BTreeDeltaLeafPage>(
          deltaTable.tree(),
          FbsPageType.BTreeDeltaLeaf,
          (tr) => {
            const leaf = tr.root(
              new FbsBTreeDeltaLeaf(),
            ) as FbsBTreeDeltaLeaf | null;
            assertTableValid(leaf, `index(${name}).delta(${d}).root`);
            return parseBTreeDeltaLeafTable(leaf, budget);
          },
          `index(${name}).delta(${d})`,
          budget,
        );
        const minKeyView = readU8Array(
          deltaTable,
          10,
          () => deltaTable.minKeyArray(),
          `index(${name}).deltas[${d}].min_key`,
          budget,
        );
        const maxKeyView = readU8Array(
          deltaTable,
          12,
          () => deltaTable.maxKeyArray(),
          `index(${name}).deltas[${d}].max_key`,
          budget,
        );
        budget.charge(
          minKeyView.length + maxKeyView.length,
          `index(${name}).deltas[${d}].bounds`,
        );
        const minKey = minKeyView.slice();
        const maxKey = maxKeyView.slice();
        const puts = deltaTable.puts();
        const tombstones = deltaTable.tombstones();

        // Validate delta key bounds and entry count invariants (M3)
        if (compareBytes(minKey, maxKey) > 0) {
          throw new Error(
            `Malformed v3 Snapshot: index "${name}" delta ${d} has min_key > max_key`,
          );
        }
        if (deltaTree.root.kind === "btree_delta_leaf") {
          const leaf = deltaTree.root;
          if (leaf.length === 0) {
            throw new Error(
              `Malformed v3 Snapshot: index "${name}" delta ${d} is empty`,
            );
          }
          if (
            compareBytes(leaf.keys.firstKey()!, minKey) !== 0 ||
            compareBytes(leaf.keys.lastKey()!, maxKey) !== 0
          ) {
            throw new Error(
              `Malformed v3 Snapshot: index "${name}" delta ${d} bounds disagree with leaf keys`,
            );
          }
          if (puts + tombstones !== BigInt(leaf.length)) {
            throw new Error(
              `Malformed v3 Snapshot: index "${name}" delta ${d} puts+tombstones (${puts + tombstones}) != leaf length (${leaf.length})`,
            );
          }
        } else {
          const rootFirst = deltaTree.root.keys.firstKey();
          if (!rootFirst || compareBytes(rootFirst, minKey) !== 0) {
            throw new Error(
              `Malformed v3 Snapshot: index "${name}" paged delta ${d} root first key != min_key`,
            );
          }
          const rootLast = deltaTree.root.keys.lastKey();
          if (!rootLast || compareBytes(rootLast, maxKey) > 0) {
            throw new Error(
              `Malformed v3 Snapshot: index "${name}" paged delta ${d} root last separator > max_key`,
            );
          }
          if (puts + tombstones !== deltaTree.entryCount) {
            throw new Error(
              `Malformed v3 Snapshot: index "${name}" paged delta ${d} puts+tombstones != entry_count`,
            );
          }
        }

        deltas[d] = {
          id: deltaId,
          tier: deltaTable.tier(),
          tree: deltaTree,
          minKey,
          maxKey,
          puts,
          tombstones,
        };
      }

      btree = { tree, deltas };
    }

    indexes[i] = { def, btree };
  }

  return {
    id,
    parentId,
    flushedAt: snap.flushedAt(),
    message,
    metadata,
    generation: snap.generation(),
    nodes,
    chunkRefs,
    indexes,
  };
}

// =============================================================================
// V3 RepoInfo & SnapshotEntry
// =============================================================================

const SNAP_HAS_PARENT = 1;
const SNAP_HAS_MERGE_SOURCE = 2;
const SNAP_HAS_MERGED_ANCESTORS = 4;
const SNAP_HISTORY_MAY_BE_MISSING = 8;
const SNAP_KNOWN_FLAGS =
  SNAP_HAS_PARENT |
  SNAP_HAS_MERGE_SOURCE |
  SNAP_HAS_MERGED_ANCESTORS |
  SNAP_HISTORY_MAY_BE_MISSING;

export interface V3SnapshotEntry {
  parentId: Uint8Array | null;
  mergeSource: Uint8Array | null;
  mergedAncestors: Uint8Array[];
  historyMayBeMissing: boolean;
  flushedAt: bigint;
  generation: bigint;
  message: string;
  metadata: Record<string, unknown>;
}

/** Decode a binary `SnapshotEntry` record value from a v3 RepoInfo / snapshot tree. */
export function decodeV3SnapshotEntry(buf: Uint8Array): V3SnapshotEntry {
  const cursor = { pos: 0 };
  const take = (n: number): Uint8Array => {
    if (cursor.pos + n > buf.length) {
      throw new Error(
        `Malformed v3 SnapshotEntry: need ${n} bytes at ${cursor.pos} of ${buf.length}`,
      );
    }
    const slice = buf.subarray(cursor.pos, cursor.pos + n);
    cursor.pos += n;
    return slice;
  };
  const readBytes = (): Uint8Array => {
    const len = getUvarintNumber(buf, cursor);
    return take(len);
  };
  const readString = (): string => utf8Decoder.decode(readBytes());

  const flags = take(1)[0];
  if ((flags & ~SNAP_KNOWN_FLAGS) !== 0) {
    throw new Error(
      `Malformed v3 SnapshotEntry: unknown flags 0x${flags.toString(16)}`,
    );
  }

  const parentId = (flags & SNAP_HAS_PARENT) !== 0 ? take(12).slice() : null;
  const mergeSource =
    (flags & SNAP_HAS_MERGE_SOURCE) !== 0 ? take(12).slice() : null;
  const mergedAncestors: Uint8Array[] = [];
  if ((flags & SNAP_HAS_MERGED_ANCESTORS) !== 0) {
    const count = getUvarintNumber(buf, cursor);
    if (count === 0) {
      throw new Error(
        "Malformed v3 SnapshotEntry: HAS_MERGED_ANCESTORS flag set with 0 entries",
      );
    }
    for (let i = 0; i < count; i++) {
      mergedAncestors.push(take(12).slice());
    }
  }

  const flushedAt = getUvarint(buf, cursor);
  const generation = getUvarint(buf, cursor);
  const message = readString();
  const metaCount = getUvarintNumber(buf, cursor);
  const metadata: Record<string, unknown> = Object.create(null);
  for (let i = 0; i < metaCount; i++) {
    const name = readString();
    const jsonBytes = readBytes();
    metadata[name] = JSON.parse(utf8Decoder.decode(jsonBytes));
  }

  if (cursor.pos !== buf.length) {
    throw new Error(
      `Malformed v3 SnapshotEntry: ${buf.length - cursor.pos} trailing bytes`,
    );
  }

  return {
    parentId,
    mergeSource,
    mergedAncestors,
    historyMayBeMissing: (flags & SNAP_HISTORY_MAY_BE_MISSING) !== 0,
    flushedAt,
    generation,
    message,
    metadata,
  };
}

export interface ParsedV3RepoInfo {
  specVersion: 3;
  /** Version number of this root (key of the newest op), or null if ops is empty. */
  version: bigint | null;
  token: Uint8Array;
  changeId: Uint8Array;
  baseToken: Uint8Array;
  branches: Map<string, Uint8Array>;
  tags: Map<string, Uint8Array>;
  virtualChunkContainers: VirtualChunkContainer[];
  /** Inline recent snapshot entries (RecordLeaf keyed by 12-byte SnapshotId). */
  snapshots: V3RecordLeafPage;
  /** Snapshot tree for older snapshot entries (under `catalog/snapshots/`). */
  snapshotTree: V3TreeRoot<V3RecordLeafPage>;
}

/** Parse a v3 RepoInfo object from raw bytes (header + zstd + FlatBuffer). */
export function parseV3RepoInfo(data: Uint8Array): ParsedV3RepoInfo {
  const payload = decodeV3Object(data, FileType.RepoInfo);
  return parseV3RepoInfoPayload(payload);
}

/** Parse a v3 RepoInfo from decompressed FlatBuffer bytes. */
export function parseV3RepoInfoPayload(payload: Uint8Array): ParsedV3RepoInfo {
  const bb = new ByteBuffer(payload);
  assertFlatBufferRoot(bb, "RepoInfo");
  const budget = new FbsBudget(payload.length);
  const r = FbsRepoInfo.getRootAsRepoInfo(bb);

  const specVersion = r.specVersion();
  if (specVersion !== 3) {
    throw new Error(
      `Unsupported v3 RepoInfo spec version: ${specVersion}, expected 3`,
    );
  }

  const token = readObjectId12(r.token(), "RepoInfo.token", budget);
  const changeId = readObjectId12(r.changeId(), "RepoInfo.change_id", budget);
  const baseToken = readObjectId12(
    r.baseToken(),
    "RepoInfo.base_token",
    budget,
  );

  const branchesLen = assertVectorBounds(r, 22, 4, "RepoInfo.branches", budget);
  const branches = new Map<string, Uint8Array>();
  for (let i = 0; i < branchesLen; i++) {
    const ref = r.branches(i);
    assertTableValid(ref, `RepoInfo.branches[${i}]`);
    const name = readValidatedString(
      ref,
      4,
      budget,
      `RepoInfo.branches[${i}].name`,
    );
    if (name === null) {
      throw new Error(`Malformed v3 RepoInfo: null branch name at ${i}`);
    }
    if (branches.has(name)) {
      throw new Error(`Malformed v3 RepoInfo: duplicate branch "${name}"`);
    }
    branches.set(
      name,
      readObjectId12(ref.snapshot(), `branches[${i}].snapshot`, budget),
    );
  }

  const tagsLen = assertVectorBounds(r, 24, 4, "RepoInfo.tags", budget);
  const tags = new Map<string, Uint8Array>();
  for (let i = 0; i < tagsLen; i++) {
    const ref = r.tags(i);
    assertTableValid(ref, `RepoInfo.tags[${i}]`);
    const name = readValidatedString(
      ref,
      4,
      budget,
      `RepoInfo.tags[${i}].name`,
    );
    if (name === null) {
      throw new Error(`Malformed v3 RepoInfo: null tag name at ${i}`);
    }
    if (tags.has(name)) {
      throw new Error(`Malformed v3 RepoInfo: duplicate tag "${name}"`);
    }
    tags.set(
      name,
      readObjectId12(ref.snapshot(), `tags[${i}].snapshot`, budget),
    );
  }

  const configBytes = readU8Array(
    r,
    14,
    () => r.configArray(),
    "RepoInfo.config",
    budget,
  );
  const virtualChunkContainers = parseVirtualChunkContainersFromBytes(
    configBytes.length > 0 ? configBytes : null,
  );

  const snapshotsLeaf = r.snapshots();
  assertTableValid(snapshotsLeaf, "RepoInfo.snapshots");
  const snapshots = parseRecordLeafTable(snapshotsLeaf, budget);

  const snapshotTree = parseTreeRoot<V3RecordLeafPage>(
    r.snapshotTree(),
    FbsPageType.RecordLeaf,
    (tr) => {
      const leaf = tr.root(new FbsRecordLeaf()) as FbsRecordLeaf | null;
      assertTableValid(leaf, "RepoInfo.snapshot_tree");
      return parseRecordLeafTable(leaf, budget);
    },
    "snapshot_tree",
    budget,
  );

  const opsLeaf = r.ops();
  assertTableValid(opsLeaf, "RepoInfo.ops");
  const ops = parseRecordLeafTable(opsLeaf, budget);

  let version: bigint | null = null;
  if (ops.length > 0) {
    const lastOpKey = ops.keys.get(ops.length - 1);
    if (lastOpKey.length !== 8) {
      throw new Error(
        `Malformed v3 RepoInfo: op key length ${lastOpKey.length}, expected 8`,
      );
    }
    version = readU64BE(lastOpKey, 0);
  }

  return {
    specVersion: 3,
    version,
    token,
    changeId,
    baseToken,
    branches,
    tags,
    virtualChunkContainers,
    snapshots,
    snapshotTree,
  };
}
