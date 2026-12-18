/**
 * End-to-end tests for Icechunk 3 (spec version 3) support across
 * Repository, ReadSession, IcechunkStore, and zarrita.
 */

import { describe, it, expect, vi } from "vitest";
import * as z from "zarrita";
import {
  IcechunkStore,
  Repository,
  ReadSession,
  SpecVersion,
  FileType,
  encodeObjectId12,
} from "../../src/index.js";
import {
  PATHS,
  REPO_INFO_PATH,
  V3_CATALOG_CREATED_PATH,
  V3_RECENT_PATH,
  getChunkPath,
} from "../../src/format/constants.js";
import {
  catalogRootPath,
  chunkPathV3,
  chunkRefsKey,
  fanoutPath,
  nodeKey,
  snapshotPathV3,
} from "../../src/format/v3/index.js";
import { MockStorage, MockStorageNoList } from "../fixtures/mock-storage.js";
import {
  buildV3ChunkRefsLeafObject,
  buildV3InternalPageObject,
  buildV3NodeLeafObject,
  buildV3RecordLeafObject,
  buildV3RepoInfoObject,
  buildV3SnapshotObject,
  encodeCatalogCreated,
  encodeV3Object,
  encodeV3SnapshotEntry,
  makeNodeId20,
  makeObjectId12,
  type TestV3Node,
} from "../fixtures/v3-builder.js";

function f32ArrayZarrJson(
  shape: number[],
  chunkShape: number[],
  attrs: Record<string, unknown> = {},
): Record<string, unknown> {
  return {
    zarr_format: 3,
    node_type: "array",
    shape,
    data_type: "float32",
    chunk_grid: {
      name: "regular",
      configuration: { chunk_shape: chunkShape },
    },
    chunk_key_encoding: {
      name: "default",
      configuration: { separator: "/" },
    },
    fill_value: 0.0,
    codecs: [{ name: "bytes", configuration: { endian: "little" } }],
    attributes: attrs,
  };
}

function f32Bytes(values: number[]): Uint8Array {
  const arr = new Float32Array(values);
  return new Uint8Array(arr.buffer, arr.byteOffset, arr.byteLength).slice();
}

describe("Icechunk 3 (spec version 3)", () => {
  describe("Repository catalog protocol", () => {
    it("opens via recent and probes forward through catalog/roots to latest version", async () => {
      const baseTok = makeObjectId12(1);
      const tok1 = makeObjectId12(2);
      const tok2 = makeObjectId12(3);
      const tok3 = makeObjectId12(4);
      const snap1 = makeObjectId12(10);
      const snap2 = makeObjectId12(11);
      const snap3 = makeObjectId12(12);

      const root1 = buildV3RepoInfoObject({
        version: 1n,
        token: tok1,
        baseToken: baseTok,
        branches: { main: snap1 },
      });
      const root2 = buildV3RepoInfoObject({
        version: 2n,
        token: tok2,
        baseToken: tok1,
        branches: { main: snap2 },
        tags: { "v1.0": snap1 },
      });
      const root3 = buildV3RepoInfoObject({
        version: 3n,
        token: tok3,
        baseToken: tok2,
        branches: { main: snap3, dev: snap2 },
        tags: { "v1.0": snap1, "v2.0": snap3 },
      });

      // Stale `recent` points to version 1; versions 2 and 3 live in catalog/roots
      const storage = new MockStorageNoList({
        [V3_CATALOG_CREATED_PATH]: encodeCatalogCreated(1n, baseTok),
        [V3_RECENT_PATH]: root1,
        [catalogRootPath(1n)]: root1,
        [catalogRootPath(2n)]: root2,
        [catalogRootPath(3n)]: root3,
        [snapshotPathV3(snap3)]: buildV3SnapshotObject({
          id: snap3,
          parentId: snap2,
          message: "third commit",
          metadata: { author: "alice", rev: 3 },
          nodes: {
            type: "embedded",
            entries: [
              {
                path: "/",
                id: makeNodeId20(1),
                zarrJson: { zarr_format: 3, node_type: "group" },
              },
            ],
          },
        }),
      });

      const repo = await Repository.open({ storage });
      expect(await repo.listBranches()).toEqual(["dev", "main"]);
      expect(await repo.listTags()).toEqual(["v1.0", "v2.0"]);

      const session = await repo.checkoutBranch("main");
      expect(session.getSpecVersion()).toBe(SpecVersion.V3_0);
      expect(encodeObjectId12(session.getSnapshotId())).toBe(
        encodeObjectId12(snap3),
      );
      expect(session.getMessage()).toBe("third commit");
      expect(session.getSnapshotMetadata()).toEqual({
        author: "alice",
        rev: 3,
      });
      // v3 has no transaction log files
      expect(await session.loadTransactionLog()).toBeNull();
    });

    it("falls back to catalog/created when recent is missing or torn", async () => {
      const baseTok = makeObjectId12(1);
      const tok1 = makeObjectId12(2);
      const snap1 = makeObjectId12(10);

      const root1 = buildV3RepoInfoObject({
        version: 100n,
        token: tok1,
        baseToken: baseTok,
        branches: { main: snap1 },
      });

      const storage = new MockStorageNoList({
        [V3_CATALOG_CREATED_PATH]: encodeCatalogCreated(100n, baseTok),
        [V3_RECENT_PATH]: new Uint8Array([1, 2, 3]), // torn/corrupt hint
        [catalogRootPath(100n)]: root1,
      });

      const repo = await Repository.open({ storage });
      expect(await repo.listBranches()).toEqual(["main"]);
    });

    it("stops below a forked root whose baseToken does not match", async () => {
      const baseTok = makeObjectId12(1);
      const tok1 = makeObjectId12(2);
      const wrongBase = makeObjectId12(99);
      const tok2 = makeObjectId12(3);
      const snap1 = makeObjectId12(10);
      const snap2 = makeObjectId12(11);

      const root1 = buildV3RepoInfoObject({
        version: 1n,
        token: tok1,
        baseToken: baseTok,
        branches: { main: snap1 },
      });
      const forkedRoot2 = buildV3RepoInfoObject({
        version: 2n,
        token: tok2,
        baseToken: wrongBase,
        branches: { main: snap2, forked: snap2 },
      });

      const storage = new MockStorageNoList({
        [V3_RECENT_PATH]: root1,
        [catalogRootPath(1n)]: root1,
        [catalogRootPath(2n)]: forkedRoot2,
      });

      const repo = await Repository.open({ storage });
      expect(await repo.listBranches()).toEqual(["main"]);
    });

    it("supports explicit formatVersion: 'v3' and errors if missing", async () => {
      const empty = new MockStorageNoList({});
      await expect(
        Repository.open({ storage: empty, formatVersion: "v3" }),
      ).rejects.toThrow("v3 format was specified");
    });

    it("reports half-switched v2->v3 upgrade when repo has v3 header and no v3 root exists", async () => {
      const replacedRepo = encodeV3Object(
        FileType.RepoInfo,
        new Uint8Array([0, 0, 0, 0]),
        SpecVersion.V3_0,
      );
      const storage = new MockStorageNoList({
        [REPO_INFO_PATH]: replacedRepo,
      });

      await expect(Repository.open({ storage })).rejects.toThrow(
        "stopped half way",
      );
      await expect(
        Repository.open({ storage, formatVersion: "v2" }),
      ).rejects.toThrow("upgraded to Icechunk 3");
    });

    it("opens an upgraded v2->v3 repo that still retains a replaced repo file", async () => {
      const baseTok = makeObjectId12(1);
      const tok1 = makeObjectId12(2);
      const snap1 = makeObjectId12(10);
      const replacedRepo = encodeV3Object(
        FileType.RepoInfo,
        new Uint8Array([0, 0, 0, 0]),
        SpecVersion.V3_0,
      );
      const root1 = buildV3RepoInfoObject({
        version: 1n,
        token: tok1,
        baseToken: baseTok,
        branches: { main: snap1 },
      });

      const storage = new MockStorageNoList({
        [REPO_INFO_PATH]: replacedRepo,
        [V3_RECENT_PATH]: root1,
        [catalogRootPath(1n)]: root1,
      });

      const repo = await Repository.open({ storage });
      expect(await repo.listBranches()).toEqual(["main"]);
    });
  });

  describe("Chunk placements, payload types, and zarrita integration", () => {
    it("reads inline, native v3, upgraded v2 chunks, and virtual chunks across dense/sparse/in_tree placements", async () => {
      const writer = new Uint8Array(16).fill(0x5a);
      const v2ChunkId = makeObjectId12(77);

      const denseNodeId = makeNodeId20(10);
      const sparseNodeId = makeNodeId20(11);
      const inTreeNodeId = makeNodeId20(12);
      const virtualNodeId = makeNodeId20(13);

      const c0 = f32Bytes([1, 2]);
      const c1 = f32Bytes([3, 4]);
      const c2 = f32Bytes([5, 6]);
      const c3 = f32Bytes([7, 8]);

      // Native v3 chunk file holds c1 at offset 4 (testing non-zero offset)
      const nativeV3Blob = new Uint8Array(4 + c1.length);
      nativeV3Blob.set(c1, 4);

      // Upgraded v2 chunk file holds c2 at offset 0
      const v2ChunkBlob = c2;

      // Virtual chunk blob (returned via fetchClient)
      const virtualBlob = new Uint8Array(10 + c3.length);
      virtualBlob.set(c3, 10);

      // In-tree chunk refs live in a paged ChunkRefsLeaf under chunk-refs/
      const chunkRefsLeafId = makeObjectId12(40);
      const inTreeKey0 = chunkRefsKey(inTreeNodeId, [0, 0], null);
      const inTreeKey1 = chunkRefsKey(inTreeNodeId, [1, 0], null);
      // Stale out-of-grid key [5, 0] (array only has 2x1 chunks) — must be ignored!
      const staleOutOfGridKey = chunkRefsKey(inTreeNodeId, [5, 0], null);
      const chunkRefsLeafObj = buildV3ChunkRefsLeafObject([
        {
          key: inTreeKey0,
          payload: {
            type: "native_v3",
            writer,
            seq: 42n,
            offset: 4,
            length: c1.length,
          },
        },
        {
          key: inTreeKey1,
          payload: {
            type: "native",
            chunkId: v2ChunkId,
            offset: 0,
            length: c2.length,
          },
        },
        {
          key: staleOutOfGridKey,
          payload: { type: "inline", data: c0 },
        },
      ]);

      const snapId = makeObjectId12(20);
      const baseTok = makeObjectId12(1);
      const tok1 = makeObjectId12(2);

      const nodes: TestV3Node[] = [
        {
          path: "/",
          id: makeNodeId20(1),
          zarrJson: {
            zarr_format: 3,
            node_type: "group",
            attributes: { title: "v3 test" },
          },
        },
        {
          path: "/dense",
          id: denseNodeId,
          zarrJson: f32ArrayZarrJson([4], [2], { kind: "dense" }),
          array: {
            shape: [{ arrayLength: 4, numChunks: 2 }],
            dimensionNames: ["x"],
            placement: {
              type: "dense",
              refs: [
                { type: "inline", data: c0 },
                {
                  type: "native_v3",
                  writer,
                  seq: 42n,
                  offset: 4,
                  length: c1.length,
                },
              ],
            },
          },
        },
        {
          path: "/sparse",
          id: sparseNodeId,
          zarrJson: f32ArrayZarrJson([4, 4], [2, 2]),
          array: {
            shape: [
              { arrayLength: 4, numChunks: 2 },
              { arrayLength: 4, numChunks: 2 },
            ],
            // Custom keyOrder [1, 0]: [1, 0] sorts before [0, 1]
            keyOrder: [1, 0],
            placement: {
              type: "sparse",
              entries: [
                {
                  coords: [1, 0],
                  payload: { type: "inline", data: f32Bytes([10, 11, 12, 13]) },
                },
                {
                  coords: [0, 1],
                  payload: { type: "inline", data: f32Bytes([20, 21, 22, 23]) },
                },
              ],
            },
          },
        },
        {
          path: "/in_tree",
          id: inTreeNodeId,
          zarrJson: f32ArrayZarrJson([4, 1], [2, 1]),
          array: {
            shape: [
              { arrayLength: 4, numChunks: 2 },
              { arrayLength: 1, numChunks: 1 },
            ],
            placement: { type: "in_tree" },
          },
        },
        {
          path: "/virtual",
          id: virtualNodeId,
          zarrJson: f32ArrayZarrJson([2], [2]),
          array: {
            shape: [{ arrayLength: 2, numChunks: 1 }],
            placement: {
              type: "dense",
              refs: [
                {
                  type: "virtual",
                  location: "vcc://ext/data.bin",
                  offset: 10,
                  length: c3.length,
                  checksumEtag: '"v3etag"',
                  checksumLastModified: 0,
                },
              ],
            },
          },
        },
      ];

      const rootObj = buildV3RepoInfoObject({
        version: 1n,
        token: tok1,
        baseToken: baseTok,
        branches: { main: snapId },
        config: {
          virtual_chunk_containers: {
            ext: {
              name: "ext",
              url_prefix: "s3://v3-bucket/prefix/",
              store: { s3: { region: "us-west-2" } },
            },
          },
        },
      });

      const snapObj = buildV3SnapshotObject({
        id: snapId,
        message: "all placements",
        nodes: { type: "embedded", entries: nodes },
        chunkRefs: {
          type: "paged",
          height: 1,
          children: [
            { firstKey: inTreeKey0, id: chunkRefsLeafId, entries: 3n },
          ],
        },
      });

      const storage = new MockStorage({
        [V3_RECENT_PATH]: rootObj,
        [catalogRootPath(1n)]: rootObj,
        [snapshotPathV3(snapId)]: snapObj,
        [fanoutPath(PATHS.CHUNK_REFS, encodeObjectId12(chunkRefsLeafId))]:
          chunkRefsLeafObj,
        [chunkPathV3(writer, 42n)]: nativeV3Blob,
        [getChunkPath(encodeObjectId12(v2ChunkId))]: v2ChunkBlob,
      });

      const fetchClient = {
        fetch: vi.fn(async (url: string, init?: RequestInit) => {
          expect(url).toBe(
            "https://v3-bucket.s3.us-west-2.amazonaws.com/prefix/data.bin",
          );
          const headers = new Headers(init?.headers);
          expect(headers.get("If-Match")).toBe('"v3etag"');
          expect(headers.get("Range")).toBe(`bytes=10-${10 + c3.length - 1}`);
          return new Response(c3.slice(), {
            status: 206,
            headers: {
              "Content-Range": `bytes 10-${10 + c3.length - 1}/${virtualBlob.length}`,
            },
          });
        }),
      };

      const store = await IcechunkStore.open(storage, {
        fetchClient,
        validateChecksums: true,
      });

      // Sync hierarchy inspection works for embedded (height 0) v3 snapshots
      expect(store.listChildren("/")).toEqual([
        "dense",
        "in_tree",
        "sparse",
        "virtual",
      ]);
      expect(store.getMetadata("/")).toEqual({
        attributes: { title: "v3 test" },
        node_type: "group",
        zarr_format: 3,
      });

      // 1. Dense array (inline + native v3 chunk) via zarrita
      const denseArr = await z.open(store.resolve("/dense"), { kind: "array" });
      const denseData = await z.get(denseArr);
      expect(Array.from(denseData.data as Float32Array)).toEqual([1, 2, 3, 4]);

      // 2. Sparse array with custom key_order [1, 0] via zarrita
      const sparseArr = await z.open(store.resolve("/sparse"), {
        kind: "array",
      });
      const sparseData = await z.get(sparseArr);
      // Row 0..1 col 0..1 is missing -> fill value 0
      // Row 0..1 col 2..3 is [20, 21, 22, 23]
      // Row 2..3 col 0..1 is [10, 11, 12, 13]
      // Row 2..3 col 2..3 is missing -> fill value 0
      expect(Array.from(sparseData.data as Float32Array)).toEqual([
        0, 0, 20, 21, 0, 0, 22, 23, 10, 11, 0, 0, 12, 13, 0, 0,
      ]);

      // 3. In-tree paged ChunkRefsLeaf (native v3 + upgraded v2 chunk)
      const inTreeArr = await z.open(store.resolve("/in_tree"), {
        kind: "array",
      });
      const inTreeData = await z.get(inTreeArr);
      expect(Array.from(inTreeData.data as Float32Array)).toEqual([3, 4, 5, 6]);

      // Out-of-grid chunk coordinate returns null even though stale ref is in tree
      expect(await store.session.getChunk("/in_tree", [5, 0])).toBeNull();

      // Partial range read (getChunkRange) on native v3 and upgraded v2 chunk
      const subV3 = await store.session.getChunkRange("/in_tree", [0, 0], {
        offset: 4,
        length: 4,
      });
      expect(
        Array.from(new Float32Array(subV3!.buffer, subV3!.byteOffset, 1)),
      ).toEqual([4]);
      const subV2 = await store.session.getChunkRange("/in_tree", [1, 0], {
        suffixLength: 4,
      });
      expect(
        Array.from(new Float32Array(subV2!.buffer, subV2!.byteOffset, 1)),
      ).toEqual([6]);

      // 4. Virtual chunk with VCC expansion + S3 region + ETag validation
      const virtArr = await z.open(store.resolve("/virtual"), {
        kind: "array",
      });
      const virtData = await z.get(virtArr);
      expect(Array.from(virtData.data as Float32Array)).toEqual([7, 8]);
      expect(fetchClient.fetch).toHaveBeenCalledTimes(1);
    });
  });

  describe("Paged node trees (height > 0)", () => {
    it("lazily traverses multi-level node pages via IcechunkStore, zarrita, and *Async APIs", async () => {
      const leaf1Id = makeObjectId12(50);
      const leaf2Id = makeObjectId12(51);
      const internalL1Id = makeObjectId12(52);
      const snapId = makeObjectId12(53);
      const baseTok = makeObjectId12(1);
      const tok1 = makeObjectId12(2);

      const leaf1Nodes: TestV3Node[] = [
        {
          path: "/",
          id: makeNodeId20(1),
          zarrJson: { zarr_format: 3, node_type: "group" },
        },
        {
          path: "/alpha",
          id: makeNodeId20(2),
          zarrJson: f32ArrayZarrJson([2], [2]),
          array: {
            shape: [{ arrayLength: 2, numChunks: 1 }],
            placement: {
              type: "dense",
              refs: [{ type: "inline", data: f32Bytes([100, 200]) }],
            },
          },
        },
      ];

      const leaf2Nodes: TestV3Node[] = [
        {
          path: "/beta",
          id: makeNodeId20(3),
          zarrJson: { zarr_format: 3, node_type: "group" },
        },
        {
          path: "/beta/nested",
          id: makeNodeId20(4),
          zarrJson: f32ArrayZarrJson([2], [2]),
          array: {
            shape: [{ arrayLength: 2, numChunks: 1 }],
            placement: {
              type: "dense",
              refs: [{ type: "inline", data: f32Bytes([300, 400]) }],
            },
          },
        },
      ];

      // Build a height-2 node tree: root (level 2) -> internalL1 (level 1) -> [leaf1, leaf2]
      const leaf1Obj = buildV3NodeLeafObject(leaf1Nodes);
      const leaf2Obj = buildV3NodeLeafObject(leaf2Nodes);
      const internalL1Obj = buildV3InternalPageObject(1, [
        { firstKey: nodeKey("/"), id: leaf1Id, entries: 2n },
        { firstKey: nodeKey("/beta"), id: leaf2Id, entries: 2n },
      ]);

      const snapObj = buildV3SnapshotObject({
        id: snapId,
        message: "paged nodes",
        nodes: {
          type: "paged",
          height: 2,
          children: [{ firstKey: nodeKey("/"), id: internalL1Id, entries: 4n }],
        },
      });

      const rootObj = buildV3RepoInfoObject({
        version: 1n,
        token: tok1,
        baseToken: baseTok,
        branches: { main: snapId },
      });

      const storage = new MockStorage({
        [V3_RECENT_PATH]: rootObj,
        [catalogRootPath(1n)]: rootObj,
        [snapshotPathV3(snapId)]: snapObj,
        [fanoutPath(PATHS.NODES, encodeObjectId12(internalL1Id))]:
          internalL1Obj,
        [fanoutPath(PATHS.NODES, encodeObjectId12(leaf1Id))]: leaf1Obj,
        [fanoutPath(PATHS.NODES, encodeObjectId12(leaf2Id))]: leaf2Obj,
      });

      const store = await IcechunkStore.open(storage);

      // Sync methods throw helpful error pointing to *Async on paged trees
      expect(() => store.getNode("/alpha")).toThrow("getNodeAsync");
      expect(() => store.listNodes()).toThrow("listNodesAsync");
      expect(() => store.listChildren("/")).toThrow("listChildrenAsync");

      // Reading /beta/nested via zarrita fetches only internalL1 + leaf2 (NOT leaf1!)
      storage.requestLog.length = 0;
      const arr = await z.open(store.resolve("/beta/nested"), {
        kind: "array",
      });
      const data = await z.get(arr);
      expect(Array.from(data.data as Float32Array)).toEqual([300, 400]);

      const leaf1Path = fanoutPath(PATHS.NODES, encodeObjectId12(leaf1Id));
      expect(storage.requestLog).not.toContain(`getObject:${leaf1Path}`);

      // Async listing methods traverse across leaves accurately
      expect(await store.listChildrenAsync("/")).toEqual(["alpha", "beta"]);
      expect(await store.listChildrenAsync("/beta")).toEqual(["nested"]);
      const allNodes = await store.listNodesAsync();
      expect(allNodes.map((n) => n.path)).toEqual([
        "/",
        "/alpha",
        "/beta",
        "/beta/nested",
      ]);
      expect(await store.getMetadataAsync("/alpha")).toMatchObject({
        node_type: "array",
        shape: [2],
      });
      expect(await store.getNodeAsync("/does-not-exist")).toBeNull();
    });
  });

  describe("walkHistory across inline snapshots and paged snapshot_tree", () => {
    it("walks ancestry from inline snapshots into paged catalog/snapshots pages", async () => {
      const snap0 = makeObjectId12(1);
      const snap1 = makeObjectId12(2);
      const snap2 = makeObjectId12(3);
      const treeLeafId = makeObjectId12(60);
      const baseTok = makeObjectId12(10);
      const tok1 = makeObjectId12(11);

      const entry0 = encodeV3SnapshotEntry({
        parentId: null,
        generation: 0n,
        flushedAt: 1_000_000n,
        message: "root",
      });
      const entry1 = encodeV3SnapshotEntry({
        parentId: snap0,
        generation: 1n,
        flushedAt: 2_000_000n,
        message: "middle",
      });
      const entry2 = encodeV3SnapshotEntry({
        parentId: snap1,
        generation: 2n,
        flushedAt: 3_000_000n,
        message: "tip",
      });

      // Older snapshots (snap0, snap1) live in snapshot_tree; snap2 is inline in RepoInfo
      const snapTreeLeaf = buildV3RecordLeafObject([
        { key: snap0, value: entry0 },
        { key: snap1, value: entry1 },
      ]);

      const firstKey = snap0[5] < snap1[5] ? snap0 : snap1;

      const rootObj = buildV3RepoInfoObject({
        version: 1n,
        token: tok1,
        baseToken: baseTok,
        branches: { main: snap2 },
        inlineSnapshots: [{ id: snap2, entry: entry2 }],
        snapshotTree: {
          type: "paged",
          height: 1,
          children: [{ firstKey, id: treeLeafId, entries: 2n }],
        },
      });

      const makeSnap = (
        id: Uint8Array,
        message: string,
        flushedAt: bigint,
        generation: bigint,
      ) =>
        buildV3SnapshotObject({
          id,
          message,
          flushedAt,
          generation,
          nodes: { type: "embedded", entries: [] },
        });

      const storage = new MockStorage({
        [V3_RECENT_PATH]: rootObj,
        [catalogRootPath(1n)]: rootObj,
        [fanoutPath(PATHS.CATALOG_SNAPSHOTS, encodeObjectId12(treeLeafId))]:
          snapTreeLeaf,
        [snapshotPathV3(snap0)]: makeSnap(snap0, "root", 1_000_000n, 0n),
        [snapshotPathV3(snap1)]: makeSnap(snap1, "middle", 2_000_000n, 1n),
        [snapshotPathV3(snap2)]: makeSnap(snap2, "tip", 3_000_000n, 2n),
      });

      const repo = await Repository.open({ storage });
      const session = await repo.checkoutBranch("main");

      const walked: Array<{ id: string; message: string }> = [];
      for await (const entry of repo.walkHistory(session)) {
        walked.push({ id: entry.id, message: entry.message });
      }

      expect(walked).toEqual([
        { id: encodeObjectId12(snap2), message: "tip" },
        { id: encodeObjectId12(snap1), message: "middle" },
        { id: encodeObjectId12(snap0), message: "root" },
      ]);
    });

    it("allows direct ReadSession.open on a v3 snapshot without specifying specVersion", async () => {
      const snapId = makeObjectId12(88);
      const storage = new MockStorage({
        [snapshotPathV3(snapId)]: buildV3SnapshotObject({
          id: snapId,
          message: "direct open",
          nodes: {
            type: "embedded",
            entries: [
              {
                path: "/",
                id: makeNodeId20(1),
                zarrJson: { zarr_format: 3, node_type: "group" },
              },
            ],
          },
        }),
      });

      const session = await ReadSession.open(storage, snapId);
      expect(session.getSpecVersion()).toBe(SpecVersion.V3_0);
      expect(session.getMessage()).toBe("direct open");
      expect(session.getNode("/")?.path).toBe("/");
      expect(session.nodeCount()).toBe(1);
      const store = await IcechunkStore.open(session);
      expect(store.nodeCount()).toBe(1);
    });

    it("returns nodeCount() with zero I/O on paged v3 snapshots", async () => {
      const snapId = makeObjectId12(89);
      const leafId1 = makeObjectId12(90);
      const leafId2 = makeObjectId12(91);
      // Intentionally omit leaf pages from storage to prove nodeCount() does zero I/O
      const storage = new MockStorage({
        [snapshotPathV3(snapId)]: buildV3SnapshotObject({
          id: snapId,
          nodes: {
            type: "paged",
            height: 1,
            children: [
              { firstKey: nodeKey("/"), id: leafId1, entries: 120n },
              { firstKey: nodeKey("/scenes/120"), id: leafId2, entries: 380n },
            ],
          },
        }),
      });

      const session = await ReadSession.open(storage, snapId, {
        specVersion: SpecVersion.V3_0,
      });
      expect(session.nodeCount()).toBe(500);
      const store = await IcechunkStore.open(session);
      expect(store.nodeCount()).toBe(500);
    });
  });
});
