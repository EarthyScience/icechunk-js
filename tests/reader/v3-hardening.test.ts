import { describe, it, expect, vi } from "vitest";
import * as flatbuffers from "flatbuffers";
import {
  IcechunkStore,
  ReadSession,
  Repository,
  SpecVersion,
  V3CorruptRepositoryError,
  encodeObjectId12,
} from "../../src/index.js";
import { PATHS, getSnapshotPath } from "../../src/format/constants.js";
import {
  CompressionAlgorithm,
  FileType,
  HEADER_SIZE,
  MAGIC_BYTES,
} from "../../src/format/header.js";
import {
  DEFAULT_V3_SCAN_PREFETCH,
  FcKeys,
  FieldsView,
  PackedRefsView,
  UnsupportedIndexError,
  V3PageCache,
  V3_BTREE_INDEX_KIND,
  V3_BTREE_INDEX_KIND_VERSION,
  V3_INDEX_BASE_TREE_SPEC,
  catalogRootPath,
  chunkPathV3,
  convertQueryValue,
  decodeIndexValue,
  decodeV3Object,
  decompressV3ZstdFrame,
  encodeIndexKey,
  encodeIndexValue,
  fanoutPath,
  nodeKey,
  parseArrayMeta,
  parseBTreeIndexDefinition,
  parseV3RepoInfo,
  parseV3Snapshot,
  pathFromNodeKey,
  scanV3Tree,
  snapshotPathV3,
  zstdContentChecksum,
} from "../../src/format/v3/index.js";
import { Page as FbsPageType } from "../../src/format/flatbuffers/ic3/page.js";
import { IndexData as FbsIndexData } from "../../src/format/flatbuffers/ic3/index-data.js";
import { StorageError } from "../../src/storage/storage.js";
import {
  MockStorageNoList,
  createMockSnapshotId,
} from "../fixtures/mock-storage.js";
import {
  buildBTreeDeltaLeafObject,
  buildBTreeLeafObject,
  buildV3NodeLeafObject,
  buildV3RepoInfoObject,
  buildV3SnapshotObject,
  encodeCatalogCreated,
  encodeV3SnapshotEntry,
  encodeZstdRawFrame,
  makeNodeId20,
} from "../fixtures/v3-builder.js";

function makeTestWriterId(seed: number): Uint8Array {
  const w = new Uint8Array(16);
  w[0] = 0xaa;
  w[15] = seed;
  return w;
}

function wrapRawHeader(
  fileType: FileType,
  compression: CompressionAlgorithm,
  body: Uint8Array,
): Uint8Array {
  const out = new Uint8Array(HEADER_SIZE + body.length);
  out.set(MAGIC_BYTES, 0);
  out.set(new TextEncoder().encode("ic-3.0.0-test".padEnd(24, " ")), 12);
  out[36] = SpecVersion.V3_0;
  out[37] = fileType;
  out[38] = compression;
  out.set(body, HEADER_SIZE);
  return out;
}

describe("Icechunk 3 security, corruption, and hardening checks", () => {
  it("enforces strict v3 Zstd envelopes (checksum, content size, single frame, decoded cap)", () => {
    const payload = new TextEncoder().encode("hello icechunk 3");
    const validFrame = encodeZstdRawFrame(payload);
    const validObj = wrapRawHeader(
      FileType.RepoInfo,
      CompressionAlgorithm.Zstd,
      validFrame,
    );
    expect(decodeV3Object(validObj, FileType.RepoInfo)).toEqual(payload);

    // 1. Rejects uncompressed v3 object
    const uncompressedObj = wrapRawHeader(
      FileType.RepoInfo,
      CompressionAlgorithm.None,
      payload,
    );
    expect(() => decodeV3Object(uncompressedObj, FileType.RepoInfo)).toThrow(
      /Zstd/,
    );

    // 2. Rejects corrupted checksum byte
    const badChecksumFrame = validFrame.slice();
    badChecksumFrame[badChecksumFrame.length - 1]! ^= 0xff;
    expect(() =>
      decodeV3Object(
        wrapRawHeader(
          FileType.RepoInfo,
          CompressionAlgorithm.Zstd,
          badChecksumFrame,
        ),
        FileType.RepoInfo,
      ),
    ).toThrow(/checksum/i);

    // 3. Rejects frame without Content_Checksum_flag
    const noChecksumFrame = validFrame.slice(0, validFrame.length - 4);
    noChecksumFrame[4]! &= ~0x04;
    expect(() =>
      decodeV3Object(
        wrapRawHeader(
          FileType.RepoInfo,
          CompressionAlgorithm.Zstd,
          noChecksumFrame,
        ),
        FileType.RepoInfo,
      ),
    ).toThrow(/checksum/i);

    // 4. Rejects trailing bytes / concatenated frames
    const trailingFrame = new Uint8Array(validFrame.length + 4);
    trailingFrame.set(validFrame, 0);
    expect(() =>
      decodeV3Object(
        wrapRawHeader(
          FileType.RepoInfo,
          CompressionAlgorithm.Zstd,
          trailingFrame,
        ),
        FileType.RepoInfo,
      ),
    ).toThrow(/trailing/i);

    // 5. Rejects frame declaring size > decodedCap before allocating
    expect(() => decodeV3Object(validObj, FileType.RepoInfo, 8)).toThrow(
      /exceeds cap/,
    );
  });

  it("throws V3CorruptRepositoryError (not undefined) when referenced page or chunk is missing", async () => {
    const storage = new MockStorageNoList({});
    const snapId = createMockSnapshotId(80);
    const missingLeafId = createMockSnapshotId(81);
    const token = createMockSnapshotId(82);
    const baseToken = createMockSnapshotId(83);

    const snapBytes = buildV3SnapshotObject({
      id: snapId,
      nodes: {
        type: "paged",
        height: 1,
        children: [{ firstKey: nodeKey("/"), id: missingLeafId, entries: 1n }],
      },
    });
    storage.addFile(snapshotPathV3(encodeObjectId12(snapId)), snapBytes);

    const repoBytes = buildV3RepoInfoObject({
      version: 1n,
      token,
      baseToken,
      branches: { main: snapId },
      inlineSnapshots: [
        { id: snapId, entry: encodeV3SnapshotEntry({ generation: 0n }) },
      ],
    });
    storage.addFile("catalog/created", encodeCatalogCreated(1n, baseToken));
    storage.addFile(catalogRootPath(1n), repoBytes);
    storage.addFile("recent", repoBytes);

    const store = await IcechunkStore.open(storage);
    await expect(store.get("/zarr.json")).rejects.toThrow(
      V3CorruptRepositoryError,
    );

    // Also test missing referenced native v3 chunk object
    const snapId2 = createMockSnapshotId(84);
    const writer = makeTestWriterId(9);
    const snapBytes2 = buildV3SnapshotObject({
      id: snapId2,
      nodes: {
        type: "embedded",
        entries: [
          {
            id: makeNodeId20(1),
            path: "/",
            zarrJson: { zarr_format: 3, node_type: "group", attributes: {} },
          },
          {
            id: makeNodeId20(2),
            path: "/a",
            zarrJson: {
              zarr_format: 3,
              node_type: "array",
              shape: [4],
              data_type: "uint8",
              chunk_grid: {
                name: "regular",
                configuration: { chunk_shape: [4] },
              },
              chunk_key_encoding: { name: "default" },
              fill_value: 0,
              codecs: [{ name: "bytes" }],
              attributes: {},
            },
            array: {
              shape: [{ arrayLength: 4, numChunks: 1 }],
              placement: {
                type: "dense",
                refs: [
                  { type: "native_v3", writer, seq: 1n, offset: 0, length: 4 },
                ],
              },
            },
          },
        ],
      },
    });
    storage.addFile(snapshotPathV3(encodeObjectId12(snapId2)), snapBytes2);
    const session2 = await ReadSession.open(storage, snapId2, {
      specVersion: SpecVersion.V3_0,
    });
    const store2 = await IcechunkStore.open(session2);
    await expect(store2.get("/a/c/0")).rejects.toThrow(
      V3CorruptRepositoryError,
    );
  });

  it("clamps suffixLength and rejects out-of-bounds ranges so neighboring chunks never leak", async () => {
    const storage = new MockStorageNoList({});
    const snapId = createMockSnapshotId(85);
    const writer = makeTestWriterId(10);
    // Shared packed chunk object: [0,1,2,3 | 4,5 | 6,7] — our chunk is [4, 5] at offset 4, length 2
    storage.addFile(
      chunkPathV3(writer, 0n),
      new Uint8Array([0, 1, 2, 3, 4, 5, 6, 7]),
    );

    const snapBytes = buildV3SnapshotObject({
      id: snapId,
      nodes: {
        type: "embedded",
        entries: [
          {
            id: makeNodeId20(1),
            path: "/",
            zarrJson: { zarr_format: 3, node_type: "group", attributes: {} },
          },
          {
            id: makeNodeId20(2),
            path: "/packed",
            zarrJson: {
              zarr_format: 3,
              node_type: "array",
              shape: [2],
              data_type: "uint8",
              chunk_grid: {
                name: "regular",
                configuration: { chunk_shape: [2] },
              },
              chunk_key_encoding: { name: "default" },
              fill_value: 0,
              codecs: [{ name: "bytes" }],
              attributes: {},
            },
            array: {
              shape: [{ arrayLength: 2, numChunks: 1 }],
              placement: {
                type: "dense",
                refs: [
                  { type: "native_v3", writer, seq: 0n, offset: 4, length: 2 },
                ],
              },
            },
          },
        ],
      },
    });
    storage.addFile(snapshotPathV3(encodeObjectId12(snapId)), snapBytes);

    const session = await ReadSession.open(storage, snapId, {
      specVersion: SpecVersion.V3_0,
    });

    // Full chunk is [4, 5]
    expect(Array.from((await session.getChunk("/packed", [0]))!)).toEqual([
      4, 5,
    ]);
    // suffixLength: 4 MUST clamp to [4, 5], NOT read [2, 3, 4, 5]!
    expect(
      Array.from(
        (await session.getChunkRange("/packed", [0], { suffixLength: 4 }))!,
      ),
    ).toEqual([4, 5]);
    // offset+length extending past chunk length MUST reject (never read [6, 7]!)
    await expect(
      session.getChunkRange("/packed", [0], { offset: 1, length: 3 }),
    ).rejects.toThrow(RangeError);
    await expect(
      session.getChunkRange("/packed", [0], { offset: -1, length: 1 }),
    ).rejects.toThrow(RangeError);
  });

  it("rejects duplicate field IDs, duplicate names, and memory amplification in FieldsView", () => {
    const enc = new TextEncoder();
    const name = enc.encode('"big"');
    const bigVal = new Uint8Array(256).fill(0x61); // 256 'a' bytes
    const view = new FieldsView({
      scopes: new Uint8Array([0]),
      names: name,
      nameEnds: new Uint32Array([name.length]),
      values: bigVal,
      valueEnds: new Uint32Array([bigVal.length]),
      // Record 0 repeats field id 0 three times
      recordIds: new Uint8Array([0, 0, 0]),
      recordEnds: new Uint32Array([3]),
    });
    expect(() => view.reassembleJson(0)).toThrow(/duplicate field id/i);

    // Document exceeding custom maxBytes cap rejects before allocating
    const singleView = new FieldsView({
      scopes: new Uint8Array([0]),
      names: name,
      nameEnds: new Uint32Array([name.length]),
      values: bigVal,
      valueEnds: new Uint32Array([bigVal.length]),
      recordIds: new Uint8Array([0]),
      recordEnds: new Uint32Array([1]),
    });
    expect(() => singleView.reassembleJson(0, 100)).toThrow(/exceeds cap/i);
  });

  it("rejects out-of-order keys across FcKeys restart boundaries", () => {
    // 16 keys in restart block 0 ("k00".."k15"), followed by restart block 1 starting with "k10" (< "k15")
    const entries: number[] = [];
    const restarts: number[] = [];
    const push = (shared: number, suffix: string) => {
      entries.push(shared, suffix.length);
      for (let i = 0; i < suffix.length; i++)
        entries.push(suffix.charCodeAt(i));
    };
    restarts.push(0);
    push(0, "k00");
    for (let i = 1; i < 16; i++) {
      push(1, String(i).padStart(2, "0"));
    }
    restarts.push(entries.length);
    push(0, "k10"); // > "k00" (passes restart-to-restart check) but < "k15" (fails block-end check!)

    expect(
      () =>
        new FcKeys(new Uint8Array(entries), new Uint32Array(restarts), 17, 16),
    ).toThrow(/ascend/i);
  });

  it("rejects snapshot ID mismatch and verifies direct ReadSession.open prefers v3 path", async () => {
    const storage = new MockStorageNoList({});
    const snapA = createMockSnapshotId(90);
    const snapB = createMockSnapshotId(91);

    const bytesB = buildV3SnapshotObject({
      id: snapB,
      message: "snapshot B",
      nodes: { type: "embedded", entries: [] },
    });
    // Place B's bytes at A's path
    storage.addFile(snapshotPathV3(encodeObjectId12(snapA)), bytesB);

    await expect(
      ReadSession.open(storage, snapA, { specVersion: SpecVersion.V3_0 }),
    ).rejects.toThrow(/Snapshot ID mismatch/);

    // Direct open without version hint prefers v3 sharded path when both exist
    const bytesA = buildV3SnapshotObject({
      id: snapA,
      message: "v3 snapshot A",
      nodes: { type: "embedded", entries: [] },
    });
    storage.addFile(snapshotPathV3(encodeObjectId12(snapA)), bytesA);
    storage.addFile(
      getSnapshotPath(encodeObjectId12(snapA)),
      new Uint8Array([1, 2, 3]), // invalid legacy placeholder — must not be read!
    );
    const session = await ReadSession.open(storage, snapA);
    expect(session.getSpecVersion()).toBe(SpecVersion.V3_0);
    expect(session.getMessage()).toBe("v3 snapshot A");
  });

  it("rejects nondecreasing generations in v3 walkHistory without fetching ancestor snapshot files", async () => {
    const storage = new MockStorageNoList({});
    const snap1 = createMockSnapshotId(92);
    const snap2 = createMockSnapshotId(93);
    const token = createMockSnapshotId(94);
    const baseToken = createMockSnapshotId(95);

    // Only snap2 snapshot object is stored; snap1 snapshot object is intentionally absent!
    storage.addFile(
      snapshotPathV3(encodeObjectId12(snap2)),
      buildV3SnapshotObject({
        id: snap2,
        parentId: snap1,
        generation: 2n,
        message: "second",
        nodes: { type: "embedded", entries: [] },
      }),
    );

    // Valid strictly-decreasing catalog history walks cleanly with zero extra snapshot GETs
    const goodRepoBytes = buildV3RepoInfoObject({
      version: 1n,
      token,
      baseToken,
      branches: { main: snap2 },
      inlineSnapshots: [
        {
          id: snap1,
          entry: encodeV3SnapshotEntry({ generation: 1n, message: "first" }),
        },
        {
          id: snap2,
          entry: encodeV3SnapshotEntry({
            parentId: snap1,
            generation: 2n,
            message: "second",
          }),
        },
      ],
    });
    storage.addFile("catalog/created", encodeCatalogCreated(1n, baseToken));
    storage.addFile(catalogRootPath(1n), goodRepoBytes);
    storage.addFile("recent", goodRepoBytes);

    const repo = await Repository.open({ storage });
    const session = await repo.checkoutBranch("main");
    const msgs: string[] = [];
    for await (const e of repo.walkHistory(session)) {
      msgs.push(e.message);
    }
    expect(msgs).toEqual(["second", "first"]);

    // Nondecreasing generation (parent has generation 2 >= child generation 2) MUST throw
    const badRepoBytes = buildV3RepoInfoObject({
      version: 1n,
      token,
      baseToken,
      branches: { main: snap2 },
      inlineSnapshots: [
        {
          id: snap1,
          entry: encodeV3SnapshotEntry({
            generation: 2n,
            message: "bad parent",
          }),
        },
        {
          id: snap2,
          entry: encodeV3SnapshotEntry({
            parentId: snap1,
            generation: 2n,
            message: "second",
          }),
        },
      ],
    });
    storage.addFile(catalogRootPath(1n), badRepoBytes);
    storage.addFile("recent", badRepoBytes);
    const badRepo = await Repository.open({ storage });
    const badSession = await badRepo.checkoutBranch("main");
    const walkBad = async () => {
      for await (const _ of badRepo.walkHistory(badSession)) {
        // drain
      }
    };
    await expect(walkBad()).rejects.toThrow(/generation/i);
  });

  it("defensively copies node.id so caller mutations cannot corrupt internal state", async () => {
    const storage = new MockStorageNoList({});
    const snapId = createMockSnapshotId(96);
    const origId = makeNodeId20(77);
    storage.addFile(
      snapshotPathV3(encodeObjectId12(snapId)),
      buildV3SnapshotObject({
        id: snapId,
        nodes: {
          type: "embedded",
          entries: [
            {
              id: origId,
              path: "/",
              zarrJson: { zarr_format: 3, node_type: "group", attributes: {} },
            },
          ],
        },
      }),
    );
    const session = await ReadSession.open(storage, snapId, {
      specVersion: SpecVersion.V3_0,
    });
    const n1 = session.getNode("/")!;
    n1.id.fill(0xff);
    const n2 = session.getNode("/")!;
    expect(n2.id).toEqual(origId);
  });

  it("rejects virtual chunk offset/length overflowing MAX_SAFE_INTEGER in PackedRefsView", () => {
    // Varint encoding of zigzag(2^54) > MAX_SAFE_INTEGER
    const hugeOffset = 1n << 54n;
    const zz = (hugeOffset << 1n) ^ (hugeOffset >> 63n);
    const offBytes: number[] = [];
    let v = zz;
    while (v >= 0x80n) {
      offBytes.push(Number(v & 0x7fn) | 0x80);
      v >>= 7n;
    }
    offBytes.push(Number(v));

    const view = new PackedRefsView({
      blockPos: new Uint32Array([
        0,
        0,
        0,
        0,
        0,
        0,
        0,
        1,
        0,
        0,
        1,
        offBytes.length,
        1,
        0,
      ]),
      kinds: new Uint8Array(0),
      uniformKind: 1, // KIND_VIRTUAL
      writersCol: new Uint8Array(0),
      seqs: new Uint8Array(0),
      locationsCol: new Uint8Array([0]),
      offsets: new Uint8Array(offBytes),
      lengths: new Uint8Array([4]),
      payloadEnds: new Uint32Array(0),
      payloads: new Uint8Array(0),
      v2ChunkPos: new Uint32Array(0),
      v2ChunkIds: new Uint8Array(0),
      writerTable: [],
      locationTable: [
        { url: "https://example.com/file.bin", etag: null, lastModified: 0 },
      ],
    });
    expect(() => view.decodeBlock(0)).toThrow(/MAX_SAFE_INTEGER/);
  });

  it("rejects truncated or bogus-length FlatBuffer payloads without huge allocation", () => {
    // Craft a minimal FlatBuffer root claiming a huge vector length in RepoInfo
    const bogus = new Uint8Array(32);
    const dv = new DataView(bogus.buffer);
    dv.setInt32(0, 16, true); // root at 16
    dv.setInt32(16, 12, true); // vtable at 4
    dv.setUint16(4, 10, true); // vtable len
    dv.setUint16(6, 8, true); // table size
    const framed = wrapRawHeader(
      FileType.RepoInfo,
      CompressionAlgorithm.Zstd,
      encodeZstdRawFrame(bogus),
    );
    expect(() => parseV3RepoInfo(framed)).toThrow();

    // Truncated payload
    const tiny = wrapRawHeader(
      FileType.Snapshot,
      CompressionAlgorithm.Zstd,
      encodeZstdRawFrame(new Uint8Array(4)),
    );
    expect(() => parseV3Snapshot(tiny)).toThrow(/too small/i);
  });

  it("falls back to valid v2/v1 repo during auto-detect if catalog/created is malformed or 403", async () => {
    const storage = new MockStorageNoList({});
    // Put a malformed catalog/created alongside a valid v1 main branch ref
    storage.addFile(
      "catalog/created",
      new TextEncoder().encode("not-a-v3-file"),
    );
    storage.addFile(
      "refs/branch.main/ref.json",
      new TextEncoder().encode(
        JSON.stringify({ snapshot: encodeObjectId12(createMockSnapshotId(1)) }),
      ),
    );
    // Auto-detect must NOT fail on unrelated catalog/created when v1 main exists
    const repo = await Repository.open({ storage });
    expect(repo).toBeDefined();

    // Explicit formatVersion: "v3" stays strict!
    await expect(
      Repository.open({ storage, formatVersion: "v3" }),
    ).rejects.toThrow();

    // Also test 403 on v3 snapshot fallback during direct ReadSession.open
    const snapId = createMockSnapshotId(97);
    const inner = new MockStorageNoList({});
    const sBytes = buildV3SnapshotObject({
      id: snapId,
      nodes: { type: "embedded", entries: [] },
    });
    inner.addFile(getSnapshotPath(encodeObjectId12(snapId)), sBytes);
    const throwingStorage: typeof inner = Object.create(inner);
    throwingStorage.getObject = async (path, range, opts) => {
      if (path === snapshotPathV3(encodeObjectId12(snapId))) {
        throw new StorageError("Access Denied", path, 403);
      }
      return inner.getObject(path, range, opts);
    };
    const fallbackSession = await ReadSession.open(throwingStorage, snapId);
    expect(fallbackSession.getSpecVersion()).toBe(SpecVersion.V3_0);
  });

  it("H1: rejects Zstd frames with mismatched decoded lengths and oversized windows", () => {
    // 1. Frame declares 2 bytes, contains 1 raw byte (0x41), checksum over [0x41, 0x00]
    const underflowFrame = new Uint8Array(4 + 1 + 4 + 3 + 1 + 4);
    const uv = new DataView(underflowFrame.buffer);
    underflowFrame.set([0x28, 0xb5, 0x2f, 0xfd], 0);
    underflowFrame[4] = (2 << 6) | 0x20 | 0x04; // 4-byte FCS, single-segment, checksum
    uv.setUint32(5, 2, true); // declares 2 bytes
    const bh1 = 1 | (0 << 1) | (1 << 3); // last=1, raw, size=1
    underflowFrame[9] = bh1 & 0xff;
    underflowFrame[10] = (bh1 >>> 8) & 0xff;
    underflowFrame[11] = (bh1 >>> 16) & 0xff;
    underflowFrame[12] = 0x41;
    uv.setUint32(13, zstdContentChecksum(new Uint8Array([0x41, 0x00])), true);
    expect(() =>
      decodeV3Object(
        wrapRawHeader(
          FileType.RepoInfo,
          CompressionAlgorithm.Zstd,
          underflowFrame,
        ),
        FileType.RepoInfo,
      ),
    ).toThrow(/decoded size mismatch/i);

    // 2. Frame declares 2 bytes, contains 3-byte RLE block (0x41), checksum over [0x41, 0x41]
    const overflowFrame = new Uint8Array(4 + 1 + 4 + 3 + 1 + 4);
    const ov = new DataView(overflowFrame.buffer);
    overflowFrame.set([0x28, 0xb5, 0x2f, 0xfd], 0);
    overflowFrame[4] = (2 << 6) | 0x20 | 0x04;
    ov.setUint32(5, 2, true); // declares 2 bytes
    const bh2 = 1 | (1 << 1) | (3 << 3); // last=1, RLE, size=3
    overflowFrame[9] = bh2 & 0xff;
    overflowFrame[10] = (bh2 >>> 8) & 0xff;
    overflowFrame[11] = (bh2 >>> 16) & 0xff;
    overflowFrame[12] = 0x41;
    ov.setUint32(13, zstdContentChecksum(new Uint8Array([0x41, 0x41])), true);
    expect(() =>
      decodeV3Object(
        wrapRawHeader(
          FileType.RepoInfo,
          CompressionAlgorithm.Zstd,
          overflowFrame,
        ),
        FileType.RepoInfo,
      ),
    ).toThrow(/exceeds declared/i);

    // 3. Non-single-segment frame declaring 0 content size with 256 MiB window descriptor
    const hugeWindowFrame = new Uint8Array(4 + 1 + 1 + 4 + 3 + 4);
    const wv = new DataView(hugeWindowFrame.buffer);
    hugeWindowFrame.set([0x28, 0xb5, 0x2f, 0xfd], 0);
    hugeWindowFrame[4] = (2 << 6) | 0x04; // 4-byte FCS, single-segment=0, checksum=1
    // Window descriptor: exponent=18 -> 1 << (10 + 18) = 256 MiB (> 128 MiB cap)
    hugeWindowFrame[5] = 18 << 3;
    wv.setUint32(6, 0, true); // declares 0 bytes
    const bh3 = 1 | (0 << 1) | (0 << 3); // last=1, raw, size=0
    hugeWindowFrame[10] = bh3 & 0xff;
    hugeWindowFrame[11] = (bh3 >>> 8) & 0xff;
    hugeWindowFrame[12] = (bh3 >>> 16) & 0xff;
    wv.setUint32(13, zstdContentChecksum(new Uint8Array(0)), true);
    expect(() =>
      decodeV3Object(
        wrapRawHeader(
          FileType.RepoInfo,
          CompressionAlgorithm.Zstd,
          hugeWindowFrame,
        ),
        FileType.RepoInfo,
      ),
    ).toThrow(/window size/i);
  });

  it("H2: rejects FlatBuffer DAG/alias amplification via per-object apparent-size budget", () => {
    // Build a Snapshot whose metadata vector references the SAME 16 KiB MetadataItem 200 times
    const b = new flatbuffers.Builder(32768);
    const msgOff = b.createString("amplified");
    const nameOff = b.createString("k");
    const bigVal = new Uint8Array(16 * 1024).fill(0x61);
    b.startVector(1, bigVal.length, 1);
    for (let i = bigVal.length - 1; i >= 0; i--) b.addInt8(bigVal[i]!);
    const valOff = b.endVector();
    b.startObject(2);
    b.addFieldOffset(0, nameOff, 0);
    b.addFieldOffset(1, valOff, 0);
    const sharedItemOff = b.endObject();

    // Repeat sharedItemOff 200 times -> 3.2 MiB apparent size from ~17 KiB buffer
    b.startVector(4, 200, 4);
    for (let i = 0; i < 200; i++) b.addOffset(sharedItemOff);
    const metaVecOff = b.endVector();

    b.startObject(10);
    b.prep(1, 12);
    for (let i = 0; i < 12; i++) b.writeInt8(1);
    b.addFieldStruct(0, b.offset(), 0);
    b.addFieldInt64(1, 1n, 0n);
    b.addFieldOffset(2, msgOff, 0);
    b.addFieldOffset(3, metaVecOff, 0);
    b.finish(b.endObject());

    const framed = wrapRawHeader(
      FileType.Snapshot,
      CompressionAlgorithm.Zstd,
      encodeZstdRawFrame(b.asUint8Array()),
    );
    expect(() => parseV3Snapshot(framed)).toThrow(/budget/i);
  });

  it("M3: rejects child pages not matching parent separator and malformed delta bounds", async () => {
    const storage = new MockStorageNoList({});
    const snapId = createMockSnapshotId(98);
    const leafId = createMockSnapshotId(99);
    // Child leaf starts at "/b", but parent separator claims "/a"
    storage.addFile(
      fanoutPath(PATHS.NODES, encodeObjectId12(leafId)),
      buildV3NodeLeafObject([
        {
          id: makeNodeId20(1),
          path: "/b",
          zarrJson: { zarr_format: 3, node_type: "group", attributes: {} },
        },
      ]),
    );
    storage.addFile(
      snapshotPathV3(encodeObjectId12(snapId)),
      buildV3SnapshotObject({
        id: snapId,
        nodes: {
          type: "paged",
          height: 1,
          children: [{ firstKey: nodeKey("/a"), id: leafId, entries: 1n }],
        },
      }),
    );
    const session = await ReadSession.open(storage, snapId, {
      specVersion: SpecVersion.V3_0,
    });
    await expect(session.getNodeAsync("/b")).rejects.toThrow(
      /does not match parent separator/i,
    );

    // Malformed delta with minKey > maxKey rejected at snapshot parse time
    const kA = encodeIndexKey({ type: "int64", value: 1n }, nodeKey("/a"));
    const kB = encodeIndexKey({ type: "int64", value: 2n }, nodeKey("/b"));
    const badDeltaSnap = buildV3SnapshotObject({
      id: snapId,
      nodes: { type: "embedded", entries: [] },
      indexes: [
        {
          id: makeNodeId20(9),
          name: "x",
          definition: {
            value_type: "int64",
            pipeline: { selector: { attr: "/x" } },
          },
          btree: {
            tree: { type: "embedded", entries: [] },
            deltas: [
              {
                id: createMockSnapshotId(100),
                tree: {
                  type: "embedded",
                  entries: [{ key: kA, put: true }],
                },
                minKey: kB,
                maxKey: kA,
                puts: 1n,
                tombstones: 0n,
              },
            ],
          },
        },
      ],
    });
    expect(() => parseV3Snapshot(badDeltaSnap)).toThrow(/min_key > max_key/i);
  });

  it("M5: rejects JSON-escaped duplicate field names and escaped attributes collision", () => {
    const enc = new TextEncoder();
    const n1 = enc.encode('"a"');
    const n2 = enc.encode('"\\u0061"');
    const v1 = enc.encode("1");
    const v2 = enc.encode("2");
    const names = new Uint8Array(n1.length + n2.length);
    names.set(n1, 0);
    names.set(n2, n1.length);
    const values = new Uint8Array(v1.length + v2.length);
    values.set(v1, 0);
    values.set(v2, v1.length);

    const view = new FieldsView({
      scopes: new Uint8Array([0, 0]),
      names,
      nameEnds: new Uint32Array([n1.length, names.length]),
      values,
      valueEnds: new Uint32Array([v1.length, values.length]),
      recordIds: new Uint8Array([0, 1]),
      recordEnds: new Uint32Array([2]),
    });
    expect(() => view.reassembleJson(0)).toThrow(/duplicate document field/i);
  });

  it("M6: explicit v1 Repository checkout never probes v3 sharded snapshot paths", async () => {
    const snapId = createMockSnapshotId(101);
    const idStr = encodeObjectId12(snapId);
    const storage = new MockStorageNoList({});
    storage.addFile(
      "refs/branch.main/ref.json",
      new TextEncoder().encode(JSON.stringify({ snapshot: idStr })),
    );
    const spy = vi.spyOn(storage, "getObject");
    const repo = await Repository.open({ storage, formatVersion: "v1" });
    await expect(repo.checkoutBranch("main")).rejects.toThrow();
    const paths = spy.mock.calls.map((c) => c[0]);
    expect(paths).not.toContain(snapshotPathV3(idStr));
    expect(paths).toContain(getSnapshotPath(idStr));
  });

  it("M7: legacy v1/v2 listChildren('/') omits root itself and defensively copies node IDs", async () => {
    const storage = new MockStorageNoList({});
    const rootId = new Uint8Array([1, 2, 3, 4, 5, 6, 7, 8]);
    const childId = new Uint8Array([9, 10, 11, 12, 13, 14, 15, 16]);
    const session = Object.create(ReadSession.prototype) as ReadSession;
    Object.assign(session as unknown as Record<string, unknown>, {
      storage,
      v3Snapshot: null,
      specVersion: SpecVersion.V1_0,
      snapshot: {
        id: createMockSnapshotId(1),
        parentId: null,
        flushedAt: 0n,
        message: "legacy",
        metadata: [],
        manifestFiles: [],
        nodes: [
          {
            id: rootId,
            path: "/",
            userData: new TextEncoder().encode("{}"),
            nodeData: { type: "group" },
          },
          {
            id: childId,
            path: "/child",
            userData: new TextEncoder().encode("{}"),
            nodeData: { type: "group" },
          },
        ],
      },
    });

    expect(session.nodeCount()).toBe(2);
    expect(session.listChildren("/").map((n) => n.path)).toEqual(["/child"]);
    const page = await session.listChildrenPaginated("/", { limit: 10 });
    expect(page.items.map((n) => n.path)).toEqual(["/child"]);

    // Mutating returned legacy node.id must not mutate internal snapshot state
    const got = session.getNode("/child")!;
    got.id.fill(0xff);
    expect(session.getNode("/child")!.id).toEqual(
      new Uint8Array([9, 10, 11, 12, 13, 14, 15, 16]),
    );
  });

  it("L2: preserves leading U+FEFF (BOM) in node paths, index string values, and dimension names", () => {
    expect(pathFromNodeKey(nodeKey("/\uFEFFfoo"))).toBe("/\uFEFFfoo");
    const val = { type: "string" as const, value: "\uFEFFbar" };
    expect(decodeIndexValue("string", encodeIndexValue(val)).value).toEqual(
      val,
    );

    // ArrayMeta with a single dimension named "\uFEFFtime"
    const dimName = new TextEncoder().encode("\uFEFFtime");
    const meta = new Uint8Array([
      1, // ndim = 1
      4, // array_length = 4
      1, // num_chunks = 1
      1, // has_dimension_names = true
      1, // count = 1
      dimName.length + 1, // len + 1 (0 = null)
      ...dimName,
      0, // has_key_order = false
      0, // has_refs_stamp = false
      0, // placement = in_tree
    ]);
    const parsed = parseArrayMeta(meta);
    expect(parsed.dimensionNames).toEqual(["\uFEFFtime"]);
  });

  it("H1 (round 3): rejects compressed Zstd block that overflows declared Frame_Content_Size", () => {
    // Authentic libzstd single-segment compressed block encoding 100 'A' bytes (0x41)
    // with 1-byte FCS (offset 5 = 100) and 4-byte XXH64 checksum (offsets 17..20).
    const valid100 = new Uint8Array([
      40, 181, 47, 253, 36, 100, 69, 0, 0, 16, 65, 65, 1, 0, 63, 1, 44, 211,
      114, 71, 94,
    ]);
    const decoded = decompressV3ZstdFrame(valid100);
    expect(decoded.length).toBe(100);
    expect(decoded.every((b) => b === 0x41)).toBe(true);

    // Tamper declared FCS from 100 -> 99 and recompute checksum over 99 'A' bytes
    const tampered99 = valid100.slice();
    tampered99[5] = 99;
    const csum99 = zstdContentChecksum(new Uint8Array(99).fill(0x41));
    new DataView(tampered99.buffer).setUint32(17, csum99, true);
    expect(() => decompressV3ZstdFrame(tampered99)).toThrow(
      /exceeds declared size/i,
    );
  });

  it("H2 (round 3): rejects aliased InternalPage tables in Snapshot indexes via shared budget", () => {
    // Build one InternalPage with 128 children (~5 KiB) and alias it across 80 indexes
    // -> apparent decoded size > 8x payload size, must trip FbsBudget!
    const b = new flatbuffers.Builder(16384);
    const numChildren = 128;
    const entriesArr: number[] = [];
    const restartsArr: number[] = [];
    for (let i = 0; i < numChildren; i++) {
      if (i % 16 === 0) restartsArr.push(entriesArr.length);
      const keyStr = `k${String(i).padStart(4, "0")}`;
      entriesArr.push(0, keyStr.length);
      for (let j = 0; j < keyStr.length; j++)
        entriesArr.push(keyStr.charCodeAt(j));
    }
    const entriesVec = b.createByteVector(new Uint8Array(entriesArr));
    b.startVector(4, restartsArr.length, 4);
    for (let i = restartsArr.length - 1; i >= 0; i--)
      b.addInt32(restartsArr[i]!);
    const restartsVec = b.endVector();
    b.startObject(4);
    b.addFieldOffset(0, entriesVec, 0);
    b.addFieldOffset(1, restartsVec, 0);
    b.addFieldInt32(2, numChildren, 0);
    b.addFieldInt16(3, 16, 16);
    const keysOff = b.endObject();

    b.startVector(12, numChildren, 1);
    for (let i = numChildren - 1; i >= 0; i--) {
      b.prep(1, 12);
      for (let j = 11; j >= 0; j--) b.writeInt8((i + j) & 0xff);
    }
    const childrenVec = b.endVector();

    const makeU64Vec = (val: bigint) => {
      b.startVector(8, numChildren, 8);
      for (let i = 0; i < numChildren; i++) b.addInt64(val);
      return b.endVector();
    };
    const ceVec = makeU64Vec(1n);
    const sbVec = makeU64Vec(1n);
    const objVec = makeU64Vec(1n);

    b.startObject(6);
    b.addFieldInt8(0, 1, 0); // level = 1
    b.addFieldOffset(1, keysOff, 0);
    b.addFieldOffset(2, childrenVec, 0);
    b.addFieldOffset(3, ceVec, 0);
    b.addFieldOffset(4, sbVec, 0);
    b.addFieldOffset(5, objVec, 0);
    const sharedInternalOff = b.endObject();

    b.startObject(6);
    b.addFieldInt8(0, 1, 0); // height = 1
    b.addFieldInt8(1, FbsPageType.InternalPage, 0);
    b.addFieldOffset(2, sharedInternalOff, 0);
    b.addFieldInt64(3, BigInt(numChildren), 0n);
    b.addFieldInt64(4, BigInt(numChildren), 0n);
    b.addFieldInt64(5, 100n, 0n);
    const sharedTreeRootOff = b.endObject();

    // Minimal embedded NodeLeaf and ChunkRefsLeaf for Snapshot
    const emptyBytes = b.createByteVector(new Uint8Array(0));
    b.startVector(4, 0, 4);
    const emptyU32 = b.endVector();
    b.startObject(4);
    b.addFieldOffset(0, emptyBytes, 0);
    b.addFieldOffset(1, emptyU32, 0);
    b.addFieldInt32(2, 0, 0);
    b.addFieldInt16(3, 16, 16);
    const emptyKeysOff = b.endObject();
    b.startObject(7);
    b.addFieldOffset(0, emptyBytes, 0);
    b.addFieldOffset(1, emptyBytes, 0);
    b.addFieldOffset(2, emptyU32, 0);
    b.addFieldOffset(3, emptyBytes, 0);
    b.addFieldOffset(4, emptyU32, 0);
    b.addFieldOffset(5, emptyBytes, 0);
    b.addFieldOffset(6, emptyU32, 0);
    const emptyFieldsOff = b.endObject();
    b.startVector(4, 7, 4);
    for (let i = 0; i < 7; i++) b.addInt32(0);
    const emptyBlockPos = b.endVector();
    b.startObject(12);
    b.addFieldOffset(0, emptyBlockPos, 0);
    b.addFieldOffset(1, emptyBytes, 0);
    b.addFieldInt8(2, 0, 0);
    const emptyRefsOff = b.endObject();
    b.startObject(9);
    b.addFieldOffset(0, emptyKeysOff, 0);
    b.addFieldOffset(3, emptyFieldsOff, 0);
    b.addFieldOffset(6, emptyRefsOff, 0);
    const emptyNodeLeafOff = b.endObject();
    b.startObject(4);
    b.addFieldOffset(0, emptyKeysOff, 0);
    b.addFieldOffset(1, emptyRefsOff, 0);
    const emptyChunkLeafOff = b.endObject();

    b.startObject(6);
    b.addFieldInt8(0, 0, 0);
    b.addFieldInt8(1, FbsPageType.NodeLeaf, 0);
    b.addFieldOffset(2, emptyNodeLeafOff, 0);
    const nodesRootOff = b.endObject();
    b.startObject(6);
    b.addFieldInt8(0, 0, 0);
    b.addFieldInt8(1, FbsPageType.ChunkRefsLeaf, 0);
    b.addFieldOffset(2, emptyChunkLeafOff, 0);
    const chunksRootOff = b.endObject();

    // One BTreeIndex pointing to sharedTreeRootOff, aliased 80 times in Snapshot.indexes
    b.startObject(2);
    b.addFieldOffset(0, sharedTreeRootOff, 0);
    const sharedBTreeOff = b.endObject();

    const idxNameOff = b.createString("aliased");
    const idxKindOff = b.createString(V3_BTREE_INDEX_KIND);
    const idxDefOff = b.createByteVector(
      new TextEncoder().encode(
        JSON.stringify({
          value_type: "int64",
          pipeline: { selector: { attr: "/x" } },
        }),
      ),
    );
    b.startObject(5);
    b.prep(1, 20);
    for (let i = 0; i < 20; i++) b.writeInt8(7);
    b.addFieldStruct(0, b.offset(), 0);
    b.addFieldOffset(1, idxNameOff, 0);
    b.addFieldOffset(2, idxKindOff, 0);
    b.addFieldInt16(3, V3_BTREE_INDEX_KIND_VERSION, 0);
    b.addFieldOffset(4, idxDefOff, 0);
    const sharedDefOff = b.endObject();

    b.startObject(3);
    b.addFieldOffset(0, sharedDefOff, 0);
    b.addFieldInt8(1, FbsIndexData.BTreeIndex, 0);
    b.addFieldOffset(2, sharedBTreeOff, 0);
    const sharedIndexEntryOff = b.endObject();

    b.startVector(4, 80, 4);
    for (let i = 0; i < 80; i++) b.addOffset(sharedIndexEntryOff);
    const indexesVecOff = b.endVector();

    const msgOff = b.createString("aliased-internal");
    b.startObject(10);
    b.prep(1, 12);
    for (let i = 0; i < 12; i++) b.writeInt8(2);
    b.addFieldStruct(0, b.offset(), 0);
    b.addFieldInt64(1, 1n, 0n);
    b.addFieldOffset(2, msgOff, 0);
    b.addFieldOffset(6, nodesRootOff, 0);
    b.addFieldOffset(7, chunksRootOff, 0);
    b.addFieldOffset(8, indexesVecOff, 0);
    b.finish(b.endObject());

    const framed = wrapRawHeader(
      FileType.Snapshot,
      CompressionAlgorithm.Zstd,
      encodeZstdRawFrame(b.asUint8Array()),
    );
    expect(() => parseV3Snapshot(framed)).toThrow(/budget/i);
  });

  it("H3 (round 3): enforces global query concurrency limit and zero extra prefetch when prefetch=1", async () => {
    const baseStorage = new MockStorageNoList({});
    const snapId = createMockSnapshotId(110);

    // Build 20 paged base leaves under one index so nested `or` queries would
    // multiply concurrency if recursive predicates spawned independent pools.
    const children: Array<{
      firstKey: Uint8Array;
      id: Uint8Array;
      entries: bigint;
    }> = [];
    for (let i = 0; i < 20; i++) {
      const leafId = createMockSnapshotId(120 + i);
      const key = encodeIndexKey(
        { type: "int64", value: BigInt(i) },
        nodeKey(`/n${String(i).padStart(2, "0")}`),
      );
      baseStorage.addFile(
        fanoutPath(PATHS.INDEX_BASE, encodeObjectId12(leafId)),
        buildBTreeLeafObject([key]),
      );
      children.push({ firstKey: key, id: leafId, entries: 1n });
    }

    baseStorage.addFile(
      snapshotPathV3(encodeObjectId12(snapId)),
      buildV3SnapshotObject({
        id: snapId,
        nodes: { type: "embedded", entries: [] },
        indexes: [
          {
            id: makeNodeId20(11),
            name: "num",
            definition: {
              value_type: "int64",
              pipeline: { selector: { attr: "/num" } },
            },
            btree: {
              tree: { type: "paged", height: 1, children },
              deltas: [],
            },
          },
        ],
      }),
    );

    // 1. Check scanV3Tree with prefetch=1 fetches strictly 1 page before first yield
    let scanFetches = 0;
    const countingStorage = Object.create(baseStorage) as typeof baseStorage;
    countingStorage.getObject = async (path, range, opts) => {
      if (path.startsWith(PATHS.INDEX_BASE)) scanFetches++;
      return baseStorage.getObject(path, range, opts);
    };
    const snap = parseV3Snapshot(
      await baseStorage.getObject(snapshotPathV3(encodeObjectId12(snapId))),
    );
    const cache1 = new V3PageCache();
    const iter = scanV3Tree(
      countingStorage,
      cache1,
      snap.indexes[0]!.btree!.tree,
      V3_INDEX_BASE_TREE_SPEC,
      new Uint8Array(0),
      null,
      { prefetch: 1 },
    );
    const first = await iter.next();
    expect(first.done).toBe(false);
    expect(scanFetches).toBe(1);
    await iter.return?.(undefined);

    // 2. Check deeply nested `or` of `and`s never exceeds DEFAULT_V3_SCAN_PREFETCH in flight
    let inFlight = 0;
    let maxInFlight = 0;
    const meteredStorage = Object.create(baseStorage) as typeof baseStorage;
    meteredStorage.getObject = async (path, range, opts) => {
      inFlight++;
      if (inFlight > maxInFlight) maxInFlight = inFlight;
      await new Promise((r) => setTimeout(r, 2));
      try {
        return await baseStorage.getObject(path, range, opts);
      } finally {
        inFlight--;
      }
    };
    const session = await ReadSession.open(meteredStorage, snapId, {
      specVersion: SpecVersion.V3_0,
    });
    const res = await session.query({
      or: Array.from({ length: 10 }, (_, i) => ({
        and: [
          { range: { index: "num", lo: i * 2, hi: i * 2 + 2 } },
          { range: { index: "num", lo: 0, hi: 20 } },
        ],
      })),
    });
    expect(res.type).toBe("paths");
    if (res.type === "paths") {
      expect(res.paths.length).toBe(20);
    }
    expect(maxInFlight).toBeLessThanOrEqual(DEFAULT_V3_SCAN_PREFETCH);
  });

  it("M3 (round 3): detects understated paged delta maxKey before pruning tombstones", async () => {
    const storage = new MockStorageNoList({});
    const snapId = createMockSnapshotId(150);
    const deltaLeafId = createMockSnapshotId(151);

    const k1 = encodeIndexKey({ type: "int64", value: 1n }, nodeKey("/a"));
    const k2 = encodeIndexKey({ type: "int64", value: 2n }, nodeKey("/b"));

    // Paged delta leaf contains BOTH k1 (put) and k2 (tombstone for /b)
    storage.addFile(
      fanoutPath(PATHS.INDEX_DELTA, encodeObjectId12(deltaLeafId)),
      buildBTreeDeltaLeafObject([
        { key: k1, put: true },
        { key: k2, put: false },
      ]),
    );

    // Tampered snapshot declares paged delta maxKey = k1 (while leaf also has k2)
    const k3 = encodeIndexKey({ type: "int64", value: 3n }, nodeKey("/c"));
    storage.addFile(
      snapshotPathV3(encodeObjectId12(snapId)),
      buildV3SnapshotObject({
        id: snapId,
        nodes: { type: "embedded", entries: [] },
        indexes: [
          {
            id: makeNodeId20(15),
            name: "v",
            definition: {
              value_type: "int64",
              pipeline: { selector: { attr: "/v" } },
            },
            btree: {
              tree: { type: "embedded", entries: [k2, k3] },
              deltas: [
                {
                  id: createMockSnapshotId(152),
                  tree: {
                    type: "paged",
                    height: 1,
                    children: [{ firstKey: k1, id: deltaLeafId, entries: 2n }],
                  },
                  minKey: k1,
                  maxKey: k1,
                  puts: 1n,
                  tombstones: 1n,
                },
              ],
            },
          },
        ],
      }),
    );

    const spy = vi.spyOn(storage, "getObject");
    const session = await ReadSession.open(storage, snapId, {
      specVersion: SpecVersion.V3_0,
    });
    spy.mockClear();

    // Disjoint query eq(3) prunes the paged delta with zero delta I/O (matching upstream)
    const countRes = await session.query(
      { eq: { index: "v", value: 3 } },
      { output: "count" },
    );
    expect(countRes).toEqual({ type: "count", count: 1 });
    expect(spy).not.toHaveBeenCalled();

    // Overlapping scan still catches out-of-bounds entry k2 > maxKey during streaming
    await expect(
      session.query({ range: { index: "v", lo: 1, hi: 3 } }),
    ).rejects.toThrow(/outside declared \[min_key, max_key\]/i);
  });

  it("M4: matches Chrono %Z rejection, %::z offset parsing, Date/RFC3339 fallback, and %s conflict checks", () => {
    const makeTsDef = (format: string) => ({
      id: makeNodeId20(20),
      name: "ts",
      kind: V3_BTREE_INDEX_KIND,
      kindVersion: V3_BTREE_INDEX_KIND_VERSION,
      definition: new TextEncoder().encode(
        JSON.stringify({
          value_type: "timestamp",
          pipeline: {
            selector: { attr: "/ts" },
            transforms: [{ parse_timestamp: format }],
          },
        }),
      ),
    });

    // %Z is rejected at definition parse time (matching upstream pipeline.rs:151)
    expect(() =>
      parseBTreeIndexDefinition(makeTsDef("%Y-%m-%d %H:%M:%S %Z")),
    ).toThrow(UnsupportedIndexError);

    // %::z parses like %z (+HHMM / +HH:MM, matching Chrono 0.4.45)
    const tzDef = parseBTreeIndexDefinition(makeTsDef("%Y-%m-%d %H:%M:%S%::z"));
    expect(convertQueryValue(tzDef, "1970-01-01 02:00:00+02:00")).toEqual({
      type: "timestamp",
      secs: 0n,
      nanos: 0,
    });

    // Indexes using unimplemented Chrono directives (e.g. %-d) stay supported
    // and remain queryable with Date or RFC 3339 strings
    const customDef = parseBTreeIndexDefinition(makeTsDef("%Y-%m-%-d"));
    expect(
      convertQueryValue(customDef, new Date("1970-01-01T00:00:00Z")),
    ).toEqual({ type: "timestamp", secs: 0n, nanos: 0 });
    expect(convertQueryValue(customDef, "1970-01-01T00:00:00Z")).toEqual({
      type: "timestamp",
      secs: 0n,
      nanos: 0,
    });

    // %s alone works; %s combined with calendar/time fields or duplicate conflicting %s rejects
    const epochOnly = parseBTreeIndexDefinition(makeTsDef("%s"));
    expect(convertQueryValue(epochOnly, "42")).toEqual({
      type: "timestamp",
      secs: 42n,
      nanos: 0,
    });
    const conflictDate = parseBTreeIndexDefinition(makeTsDef("%s %Y-%m-%d"));
    expect(() => convertQueryValue(conflictDate, "0 2025-05-01")).toThrow(
      /does not convert to timestamp/i,
    );
    const conflictDup = parseBTreeIndexDefinition(makeTsDef("%s %s"));
    expect(() => convertQueryValue(conflictDup, "0 1")).toThrow(
      /does not convert to timestamp/i,
    );
  });
});
