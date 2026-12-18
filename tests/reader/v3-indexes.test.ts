import { describe, it, expect, vi } from "vitest";
import {
  IcechunkStore,
  Repository,
  UnsupportedIndexError,
  encodeObjectId12,
} from "../../src/index.js";
import { PATHS } from "../../src/format/constants.js";
import {
  MISSING_PREFIX,
  PRESENT_PREFIX,
  V3_CATALOG_CREATED_PATH,
  V3_RECENT_PATH,
  catalogRootPath,
  compareBytes,
  convertQueryValue,
  decodeIndexValue,
  encodeIndexKey,
  encodeIndexValue,
  fanoutPath,
  indexValuePrefix,
  mergeNewestWins,
  nodeKey,
  parseBTreeIndexDefinition,
  snapshotPathV3,
  splitIndexKey,
  type IndexValue,
} from "../../src/format/v3/index.js";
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
  makeNodeId20,
  type TestV3Node,
} from "../fixtures/v3-builder.js";

function makeIndexId(seed: number): Uint8Array {
  const id = new Uint8Array(20);
  id[0] = 0x11;
  id[19] = seed;
  return id;
}

describe("Icechunk 3 index values, definitions, and delta merges", () => {
  it("encodes and decodes all value types in strict memcomparable order", () => {
    const ints: IndexValue[] = [
      { type: "int64", value: -(1n << 63n) },
      { type: "int64", value: -100n },
      { type: "int64", value: -1n },
      { type: "int64", value: 0n },
      { type: "int64", value: 1n },
      { type: "int64", value: (1n << 63n) - 1n },
    ];
    for (let i = 1; i < ints.length; i++) {
      expect(
        compareBytes(
          encodeIndexValue(ints[i - 1]!),
          encodeIndexValue(ints[i]!),
        ),
      ).toBeLessThan(0);
    }
    for (const v of ints) {
      const enc = encodeIndexValue(v);
      const dec = decodeIndexValue("int64", enc);
      expect(dec.bytesRead).toBe(8);
      expect(dec.value).toEqual(v);
    }

    // Float64: -Inf < -1.5 < -0.0 == +0.0 < 1.5 < +Inf < NaN
    expect(encodeIndexValue({ type: "float64", value: -0 })).toEqual(
      encodeIndexValue({ type: "float64", value: 0 }),
    );
    const floats: IndexValue[] = [
      { type: "float64", value: Number.NEGATIVE_INFINITY },
      { type: "float64", value: -1.5 },
      { type: "float64", value: 0 },
      { type: "float64", value: 1.5 },
      { type: "float64", value: Number.POSITIVE_INFINITY },
      { type: "float64", value: Number.NaN },
    ];
    for (let i = 1; i < floats.length; i++) {
      expect(
        compareBytes(
          encodeIndexValue(floats[i - 1]!),
          encodeIndexValue(floats[i]!),
        ),
      ).toBeLessThan(0);
    }

    // Timestamps
    const tsList: IndexValue[] = [
      { type: "timestamp", secs: -1n, nanos: 999_999_999 },
      { type: "timestamp", secs: 0n, nanos: 0 },
      { type: "timestamp", secs: 1_752_575_400n, nanos: 0 },
      { type: "timestamp", secs: 1_752_575_400n, nanos: 500_000_000 },
    ];
    for (let i = 1; i < tsList.length; i++) {
      expect(
        compareBytes(
          encodeIndexValue(tsList[i - 1]!),
          encodeIndexValue(tsList[i]!),
        ),
      ).toBeLessThan(0);
      expect(
        decodeIndexValue("timestamp", encodeIndexValue(tsList[i]!)).value,
      ).toEqual(tsList[i]);
    }

    // Strings with embedded NUL bytes
    const sVal: IndexValue = { type: "string", value: "a\0b" };
    const sKey = encodeIndexKey(sVal, nodeKey("/scene/1"));
    const split = splitIndexKey("string", sKey);
    expect(split.value).toEqual(sVal);
    expect(split.nodeKey).toEqual(nodeKey("/scene/1"));

    // Missing entries sort before present entries
    const missingKey = encodeIndexKey(null, nodeKey("/scene/0"));
    expect(compareBytes(missingKey, sKey)).toBeLessThan(0);
    const splitMissing = splitIndexKey("string", missingKey);
    expect(splitMissing.value).toBeNull();
    expect(splitMissing.nodeKey).toEqual(nodeKey("/scene/0"));
  });

  it("converts query values through pipeline transforms (round, assume_tz, parse_timestamp)", () => {
    const roundDef = parseBTreeIndexDefinition({
      id: makeIndexId(1),
      name: "cloud",
      kind: "btree",
      kindVersion: 1,
      definition: new TextEncoder().encode(
        JSON.stringify({
          value_type: "int64",
          pipeline: {
            selector: { attr: "/cloud" },
            transforms: [{ round: "nearest" }],
          },
        }),
      ),
    });
    expect(convertQueryValue(roundDef, 12.5)).toEqual({
      type: "int64",
      value: 12n,
    });
    expect(convertQueryValue(roundDef, 13.5)).toEqual({
      type: "int64",
      value: 14n,
    });

    const tsDef = parseBTreeIndexDefinition({
      id: makeIndexId(2),
      name: "acquired",
      kind: "btree",
      kindVersion: 1,
      definition: new TextEncoder().encode(
        JSON.stringify({
          value_type: "timestamp",
          pipeline: {
            selector: { attr: "/acquired" },
            transforms: [
              { parse_timestamp: "%Y%jT%H%M%S" },
              { assume_tz: "+02:00" },
            ],
          },
        }),
      ),
    });
    // Day 196 of 2025 is 2025-07-15; 12:30+02:00 == 10:30 UTC (1752575400)
    expect(convertQueryValue(tsDef, "2025196T123000")).toEqual({
      type: "timestamp",
      secs: 1_752_575_400n,
      nanos: 0,
    });
    // Query values also accept RFC 3339 even with parse_timestamp
    expect(convertQueryValue(tsDef, "2025-07-15T10:30:00Z")).toEqual({
      type: "timestamp",
      secs: 1_752_575_400n,
      nanos: 0,
    });
    // JS Date objects also convert cleanly
    expect(
      convertQueryValue(tsDef, new Date("2025-07-15T10:30:00.250Z")),
    ).toEqual({
      type: "timestamp",
      secs: 1_752_575_400n,
      nanos: 250_000_000,
    });

    // M4: Chrono parity for %f (integer nanoseconds) vs %.f (fractional seconds) and %F/%T/%.3f
    const intNanosDef = parseBTreeIndexDefinition({
      id: makeIndexId(3),
      name: "ts_int_nanos",
      kind: "btree",
      kindVersion: 1,
      definition: new TextEncoder().encode(
        JSON.stringify({
          value_type: "timestamp",
          pipeline: {
            selector: { attr: "/t" },
            transforms: [{ parse_timestamp: "%Y-%m-%d %H:%M:%S.%f" }],
          },
        }),
      ),
    });
    expect(convertQueryValue(intNanosDef, "1970-01-01 00:00:00.1")).toEqual({
      type: "timestamp",
      secs: 0n,
      nanos: 1,
    });

    const fracDef = parseBTreeIndexDefinition({
      id: makeIndexId(4),
      name: "ts_frac",
      kind: "btree",
      kindVersion: 1,
      definition: new TextEncoder().encode(
        JSON.stringify({
          value_type: "timestamp",
          pipeline: {
            selector: { attr: "/t" },
            transforms: [{ parse_timestamp: "%F %T%.3f %:z" }],
          },
        }),
      ),
    });
    expect(
      convertQueryValue(fracDef, "1970-01-01 00:00:00.123 +00:00"),
    ).toEqual({
      type: "timestamp",
      secs: 0n,
      nanos: 123_000_000,
    });

    // Unsupported chrono directive reports UnsupportedIndexError at definition parse time
    expect(() =>
      parseBTreeIndexDefinition({
        id: makeIndexId(5),
        name: "ts_bad",
        kind: "btree",
        kindVersion: 1,
        definition: new TextEncoder().encode(
          JSON.stringify({
            value_type: "timestamp",
            pipeline: {
              selector: { attr: "/t" },
              transforms: [{ parse_timestamp: "%Y-%m-%d %Z" }],
            },
          }),
        ),
      }),
    ).toThrow(UnsupportedIndexError);
  });

  it("merges delta overlays with newest-wins and validates order", () => {
    const enc = (s: string) => new TextEncoder().encode(s);
    const merged = mergeNewestWins([
      [
        { key: enc("a"), put: true },
        { key: enc("c"), put: true },
        { key: enc("g"), put: false },
      ],
      [
        { key: enc("a"), put: false },
        { key: enc("b"), put: true },
        { key: enc("g"), put: true },
      ],
      [
        { key: enc("a"), put: true },
        { key: enc("c"), put: false },
      ],
    ]);
    expect(merged.map((e) => [new TextDecoder().decode(e.key), e.put])).toEqual(
      [
        ["a", true],
        ["b", true],
        ["c", false],
        ["g", true],
      ],
    );

    expect(() =>
      mergeNewestWins([
        [
          { key: enc("b"), put: true },
          { key: enc("a"), put: true },
        ],
      ]),
    ).toThrow(/out of order/);
  });
});

describe("Icechunk 3 secondary index querying & pagination", () => {
  function buildIndexedCollectionRepo() {
    const storage = new MockStorageNoList({});
    const snapId = createMockSnapshotId(40);
    const token = createMockSnapshotId(41);
    const baseToken = createMockSnapshotId(42);

    // 12 scenes under /scenes/s00..s11 split across 3 paged node leaves (4 scenes per leaf + root/group)
    const scenes: Array<{
      path: string;
      tile: string;
      cloud: number | null;
      acquired: string;
    }> = [
      {
        path: "/scenes/s00",
        tile: "T01",
        cloud: 5,
        acquired: "2025-07-01T00:00:00Z",
      },
      {
        path: "/scenes/s01",
        tile: "T01",
        cloud: 15,
        acquired: "2025-07-02T00:00:00Z",
      },
      {
        path: "/scenes/s02",
        tile: "T01",
        cloud: 3,
        acquired: "2025-07-03T00:00:00Z",
      },
      {
        path: "/scenes/s03",
        tile: "T02",
        cloud: 8,
        acquired: "2025-07-04T00:00:00Z",
      },
      {
        path: "/scenes/s04",
        tile: "T02",
        cloud: 50,
        acquired: "2025-07-05T00:00:00Z",
      },
      {
        path: "/scenes/s05",
        tile: "T02",
        cloud: null,
        acquired: "2025-07-06T00:00:00Z",
      },
      {
        path: "/scenes/s06",
        tile: "T03",
        cloud: 2,
        acquired: "2025-07-07T00:00:00Z",
      },
      {
        path: "/scenes/s07",
        tile: "T03",
        cloud: 9,
        acquired: "2025-07-08T00:00:00Z",
      },
      {
        path: "/scenes/s08",
        tile: "T03",
        cloud: 90,
        acquired: "2025-07-09T00:00:00Z",
      },
      {
        path: "/scenes/s09",
        tile: "T01",
        cloud: 7,
        acquired: "2025-07-10T00:00:00Z",
      },
      {
        path: "/scenes/s10",
        tile: "T02",
        cloud: 4,
        acquired: "2025-07-11T00:00:00Z",
      },
      {
        path: "/scenes/s11",
        tile: "T03",
        cloud: null,
        acquired: "2025-07-12T00:00:00Z",
      },
    ];

    const allNodes: TestV3Node[] = [
      {
        id: makeNodeId20(1),
        path: "/",
        zarrJson: { zarr_format: 3, node_type: "group", attributes: {} },
      },
      {
        id: makeNodeId20(2),
        path: "/scenes",
        zarrJson: { zarr_format: 3, node_type: "group", attributes: {} },
      },
      ...scenes.map(
        (s, i): TestV3Node => ({
          id: makeNodeId20(10 + i),
          path: s.path,
          zarrJson: {
            zarr_format: 3,
            node_type: "group",
            attributes: {
              tile: s.tile,
              ...(s.cloud !== null ? { cloud: s.cloud } : {}),
              acquired: s.acquired,
            },
          },
        }),
      ),
    ].sort((a, b) => compareBytes(nodeKey(a.path), nodeKey(b.path)));

    // Split nodes across 3 leaves of 5, 5, 4 entries
    const nodeLeafChunks = [
      allNodes.slice(0, 5),
      allNodes.slice(5, 10),
      allNodes.slice(10),
    ];
    const nodeLeafChildren = nodeLeafChunks.map((chunk, i) => {
      const pageId = createMockSnapshotId(50 + i);
      storage.addFile(
        fanoutPath(PATHS.NODES, encodeObjectId12(pageId)),
        buildV3NodeLeafObject(chunk),
      );
      return {
        firstKey: nodeKey(chunk[0]!.path),
        id: pageId,
        entries: BigInt(chunk.length),
      };
    });

    // Index 1: "tile" (string, paged across 2 leaves, NO deltas -> tests O(height) rank count!)
    const tileKeys = scenes
      .map((s) =>
        encodeIndexKey({ type: "string", value: s.tile }, nodeKey(s.path)),
      )
      .sort(compareBytes);
    const tileLeafA = createMockSnapshotId(60);
    const tileLeafB = createMockSnapshotId(61);
    const tilePartA = tileKeys.slice(0, 6);
    const tilePartB = tileKeys.slice(6);
    storage.addFile(
      fanoutPath(PATHS.INDEX_BASE, encodeObjectId12(tileLeafA)),
      buildBTreeLeafObject(tilePartA),
    );
    storage.addFile(
      fanoutPath(PATHS.INDEX_BASE, encodeObjectId12(tileLeafB)),
      buildBTreeLeafObject(tilePartB),
    );

    // Index 2: "cloud" (int64, index_missing: true, embedded base + 2 deltas with put & tombstone!)
    // Base has s00..s09 (with s00 cloud=5, s01 cloud=15, s02 cloud=3, s03 cloud=8, s05 missing, etc.)
    // Delta 0 (older): tombstones s00@5 and puts s00@25, puts s10@4
    // Delta 1 (newer): tombstones s00@25 and puts s00@6 (newest wins!), puts s11 missing
    const cloudBaseKeys = scenes
      .slice(0, 10)
      .map((s) =>
        encodeIndexKey(
          s.cloud !== null ? { type: "int64", value: BigInt(s.cloud) } : null,
          nodeKey(s.path),
        ),
      )
      .sort(compareBytes);

    const kS00_5 = encodeIndexKey(
      { type: "int64", value: 5n },
      nodeKey("/scenes/s00"),
    );
    const kS00_25 = encodeIndexKey(
      { type: "int64", value: 25n },
      nodeKey("/scenes/s00"),
    );
    const kS00_6 = encodeIndexKey(
      { type: "int64", value: 6n },
      nodeKey("/scenes/s00"),
    );
    const kS10_4 = encodeIndexKey(
      { type: "int64", value: 4n },
      nodeKey("/scenes/s10"),
    );
    const kS11_missing = encodeIndexKey(null, nodeKey("/scenes/s11"));

    const delta0Entries = [
      { key: kS10_4, put: true },
      { key: kS00_5, put: false },
      { key: kS00_25, put: true },
    ].sort((a, b) => compareBytes(a.key, b.key));
    const delta1Entries = [
      { key: kS11_missing, put: true },
      { key: kS00_6, put: true },
      { key: kS00_25, put: false },
    ].sort((a, b) => compareBytes(a.key, b.key));

    // Put delta1 in a paged delta leaf to test paged delta reading too!
    const delta1LeafId = createMockSnapshotId(70);
    storage.addFile(
      fanoutPath(PATHS.INDEX_DELTA, encodeObjectId12(delta1LeafId)),
      buildBTreeDeltaLeafObject(delta1Entries),
    );

    // Index 3: unsupported future index kind ("ivf_rq" v2) to verify graceful reporting
    const snapBytes = buildV3SnapshotObject({
      id: snapId,
      message: "indexed collection",
      generation: 1n,
      nodes: { type: "paged", height: 1, children: nodeLeafChildren },
      indexes: [
        {
          id: makeIndexId(1),
          name: "tile",
          definition: {
            value_type: "string",
            pipeline: { selector: { attr: "/tile" } },
          },
          btree: {
            tree: {
              type: "paged",
              height: 1,
              children: [
                {
                  firstKey: tilePartA[0]!,
                  id: tileLeafA,
                  entries: BigInt(tilePartA.length),
                },
                {
                  firstKey: tilePartB[0]!,
                  id: tileLeafB,
                  entries: BigInt(tilePartB.length),
                },
              ],
            },
          },
        },
        {
          id: makeIndexId(2),
          name: "cloud",
          definition: {
            value_type: "int64",
            where: { path_glob: "/scenes/*" },
            pipeline: { selector: { attr: "/cloud" } },
            index_missing: true,
          },
          btree: {
            tree: { type: "embedded", entries: cloudBaseKeys },
            deltas: [
              {
                id: createMockSnapshotId(68),
                tier: 0,
                tree: { type: "embedded", entries: delta0Entries },
                minKey: delta0Entries[0]!.key,
                maxKey: delta0Entries[delta0Entries.length - 1]!.key,
                puts: 2n,
                tombstones: 1n,
              },
              {
                id: createMockSnapshotId(69),
                tier: 0,
                tree: {
                  type: "paged",
                  height: 1,
                  children: [
                    {
                      firstKey: delta1Entries[0]!.key,
                      id: delta1LeafId,
                      entries: BigInt(delta1Entries.length),
                    },
                  ],
                },
                minKey: delta1Entries[0]!.key,
                maxKey: delta1Entries[delta1Entries.length - 1]!.key,
                puts: 2n,
                tombstones: 1n,
              },
            ],
          },
        },
        {
          id: makeIndexId(3),
          name: "embeddings",
          kind: "ivf_rq",
          kindVersion: 2,
          definition: { dim: 128 },
        },
      ],
    });

    storage.addFile(snapshotPathV3(encodeObjectId12(snapId)), snapBytes);

    const repoBytes = buildV3RepoInfoObject({
      version: 1n,
      token,
      baseToken,
      branches: { main: snapId },
      inlineSnapshots: [
        {
          id: snapId,
          entry: encodeV3SnapshotEntry({
            generation: 1n,
            message: "indexed collection",
          }),
        },
      ],
    });
    storage.addFile("catalog/created", encodeCatalogCreated(1n, baseToken));
    storage.addFile(catalogRootPath(1n), repoBytes);
    storage.addFile("recent", repoBytes);

    return { storage, snapId, scenes };
  }

  it("lists supported and unsupported indexes without failing snapshot open", async () => {
    const { storage } = buildIndexedCollectionRepo();
    const store = await IcechunkStore.open(storage);
    const listings = store.listIndexes();
    expect(listings).toHaveLength(3);
    expect(listings[0]).toMatchObject({
      supported: true,
      name: "tile",
      kind: "btree",
    });
    expect(listings[1]).toMatchObject({
      supported: true,
      name: "cloud",
      kind: "btree",
    });
    expect(listings[2]).toMatchObject({
      supported: false,
      name: "embeddings",
      kind: "ivf_rq",
      kindVersion: 2,
    });

    await expect(
      store.query({ eq: { index: "embeddings", value: "x" } }),
    ).rejects.toThrow(UnsupportedIndexError);
  });

  it("executes eq, range, missing, and, or queries across paged trees and delta overlays", async () => {
    const { storage } = buildIndexedCollectionRepo();
    const store = await IcechunkStore.open(storage, { v3PageCacheSize: 64 });

    // O(height) rank count on paged "tile" index (no deltas)
    const countT01 = await store.query(
      { eq: { index: "tile", value: "T01" } },
      { output: "count" },
    );
    expect(countT01).toEqual({ type: "count", count: 4 });

    // Delta overlay: s00 moved 5 -> 25 -> 6 (newest wins!), s10 added at 4
    const lowCloud = await store.query(
      { range: { index: "cloud", lo: 0, hi: 10 } },
      { output: "paths" },
    );
    expect(lowCloud).toEqual({
      type: "paths",
      paths: [
        "/scenes/s00", // cloud=6 via delta1
        "/scenes/s02", // cloud=3
        "/scenes/s03", // cloud=8
        "/scenes/s06", // cloud=2
        "/scenes/s07", // cloud=9
        "/scenes/s09", // cloud=7
        "/scenes/s10", // cloud=4 via delta0
      ],
    });

    // Missing query (base s05 + delta1 s11)
    const missingCloud = await store.query(
      { missing: { index: "cloud" } },
      { output: "paths" },
    );
    expect(missingCloud).toEqual({
      type: "paths",
      paths: ["/scenes/s05", "/scenes/s11"],
    });

    // Missing on index with index_missing=false throws
    await expect(store.query({ missing: { index: "tile" } })).rejects.toThrow(
      /index_missing/,
    );

    // AND query: tile == T01 AND cloud in [0, 10)
    // Matches s00 (6), s02 (3), s09 (7); excludes s01 (15)
    const andRes = await store.query(
      {
        and: [
          { eq: { index: "tile", value: "T01" } },
          { range: { index: "cloud", lo: 0, hi: 10 } },
        ],
      },
      { output: "records", limit: 2 },
    );
    expect(andRes.type).toBe("records");
    if (andRes.type === "records") {
      expect(andRes.records.map((r) => r.path)).toEqual([
        "/scenes/s00",
        "/scenes/s02",
      ]);
      const parsed = JSON.parse(
        new TextDecoder().decode(andRes.records[0]!.rawMetadata),
      );
      expect(parsed.attributes.tile).toBe("T01");
    }

    // OR query: tile == T03 OR missing(cloud)
    const orRes = await store.query(
      {
        or: [
          { eq: { index: "tile", value: "T03" } },
          { missing: { index: "cloud" } },
        ],
      },
      { output: "paths" },
    );
    expect(orRes).toEqual({
      type: "paths",
      paths: [
        "/scenes/s05",
        "/scenes/s06",
        "/scenes/s07",
        "/scenes/s08",
        "/scenes/s11",
      ],
    });
  });

  it("paginates direct children and subtree nodes with O(height) cursors and batch-loads nodes", async () => {
    const { storage, scenes } = buildIndexedCollectionRepo();
    const store = await IcechunkStore.open(storage);

    // Page through /scenes 5 at a time (12 scenes -> pages of 5, 5, 2)
    const collected: string[] = [];
    let cursor: string | undefined;
    let pageCount = 0;
    while (true) {
      const page = await store.listChildrenPaginated("/scenes", {
        limit: 5,
        cursor,
      });
      pageCount++;
      collected.push(...page.items);
      if (!page.nextCursor) break;
      cursor = page.nextCursor;
    }
    expect(pageCount).toBe(3);
    expect(collected).toEqual(scenes.map((s) => s.path.split("/").pop()!));

    // Exact boundary test: 12 scenes with limit=4 -> exactly 3 pages, last page has nextCursor === null
    const p1 = await store.listChildrenPaginated("/scenes", { limit: 4 });
    const p2 = await store.listChildrenPaginated("/scenes", {
      limit: 4,
      cursor: p1.nextCursor!,
    });
    const p3 = await store.listChildrenPaginated("/scenes", {
      limit: 4,
      cursor: p2.nextCursor!,
    });
    expect(p1.items).toHaveLength(4);
    expect(p2.items).toHaveLength(4);
    expect(p3.items).toHaveLength(4);
    expect(p3.nextCursor).toBeNull();

    // listNodesPaginated with prefix
    const subPage = await store.listNodesPaginated({
      prefix: "/scenes",
      limit: 3,
    });
    expect(subPage.items.map((n) => n.path)).toEqual([
      "/scenes/s00",
      "/scenes/s01",
      "/scenes/s02",
    ]);
    expect(subPage.nextCursor).not.toBeNull();

    // getNodesAsync batch lookup preserving caller order
    const batch = await store.getNodesAsync([
      "/scenes/s11",
      "/nonexistent",
      "/scenes/s00",
    ]);
    expect(batch.map((n) => n?.path ?? null)).toEqual([
      "/scenes/s11",
      null,
      "/scenes/s00",
    ]);
  });

  it("shares V3PageCache across checkouts from one Repository", async () => {
    const { storage, snapId } = buildIndexedCollectionRepo();
    const repo = await Repository.open({ storage, v3PageCacheSize: 128 });
    const s1 = await repo.checkoutBranch("main");
    const s2 = await repo.checkoutSnapshot(snapId);

    const spy = vi.spyOn(storage, "getObject");
    const n1 = await s1.getNodeAsync("/scenes/s00");
    const afterFirst = spy.mock.calls.length;
    expect(afterFirst).toBeGreaterThan(0);

    // Second session reading the same node page hits the shared V3PageCache (0 extra GETs!)
    const n2 = await s2.getNodeAsync("/scenes/s00");
    expect(spy.mock.calls.length).toBe(afterFirst);
    expect(n1?.path).toBe("/scenes/s00");
    expect(n2?.path).toBe("/scenes/s00");
  });

  it("M1 & H3: resolves scoped store getNodesAsync and short-circuits limit:0 / early-stops eq limit:1", async () => {
    const { storage } = buildIndexedCollectionRepo();
    const store = await IcechunkStore.open(storage);
    const scoped = store.resolve("scenes");

    // M1: scoped getNodesAsync resolves relative to /scenes (including duplicate & missing paths)
    const batch = await scoped.getNodesAsync(["s00", "/s01", "missing", "s00"]);
    expect(batch.map((n) => n?.path ?? null)).toEqual([
      "/scenes/s00",
      "/scenes/s01",
      null,
      "/scenes/s00",
    ]);

    // H3: limit: 0 performs zero tree page GETs after compilation
    const spy = vi.spyOn(storage, "getObject");
    const zeroRes = await store.query(
      { eq: { index: "tile", value: "T01" } },
      { output: "paths", limit: 0 },
    );
    expect(zeroRes).toEqual({ type: "paths", paths: [] });
    expect(spy).not.toHaveBeenCalled();

    // H3: eq with limit: 1 stops after reading only the first matching leaf
    const oneRes = await store.query(
      { eq: { index: "tile", value: "T01" } },
      { output: "paths", limit: 1 },
    );
    expect(oneRes).toEqual({ type: "paths", paths: ["/scenes/s00"] });
    expect(spy.mock.calls.length).toBe(1);
  });
});
