import { describe, it, expect } from "vitest";
import { createHash } from "node:crypto";
import { decodeBase32 } from "../../../src/format/object-id.js";
import {
  sha256,
  catalogRootPath,
  snapshotPathV3,
  chunkNameV3,
  chunkPathV3,
  fanoutPath,
  parseCatalogCreated,
  getUvarint,
  unzigzag,
  nodeKey,
  pathFromNodeKey,
  groupPrefix,
  childrenPrefix,
  prefixSuccessor,
  chunkRefsKey,
  FcKeys,
  FieldsView,
  PackedRefsView,
  KIND_NATIVE,
  KIND_VIRTUAL,
  KIND_INLINE,
  KIND_V2_CHUNK,
  parseArrayMeta,
  coordsInGrid,
  densePosition,
  findSparseRef,
} from "../../../src/format/v3/index.js";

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

function encodeFcKeys(keys: Uint8Array[]): {
  entries: Uint8Array;
  restarts: Uint32Array;
  count: number;
} {
  const entries: number[] = [];
  const restarts: number[] = [];
  let prev = new Uint8Array(0);
  for (let i = 0; i < keys.length; i++) {
    const k = keys[i];
    let shared = 0;
    if (i % 16 === 0) {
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
  return {
    entries: new Uint8Array(entries),
    restarts: new Uint32Array(restarts),
    count: keys.length,
  };
}

describe("Icechunk 3 primitives", () => {
  describe("sha256", () => {
    it("matches Node crypto SHA-256 across empty, short, and multi-block inputs", () => {
      const inputs = [
        new Uint8Array(0),
        new TextEncoder().encode("abc"),
        new TextEncoder().encode(
          "abcdbcdecdefdefgefghfghighijhijkijkljklmklmnlmnomnopnopq",
        ),
        new Uint8Array(200).map((_, i) => (i * 37) & 0xff),
      ];
      for (const input of inputs) {
        const expected = new Uint8Array(
          createHash("sha256").update(input).digest(),
        );
        expect(sha256(input)).toEqual(expected);
      }
    });
  });

  describe("ids and paths (matching Rust v3/ids.rs test vectors)", () => {
    it("computes catalogRootPath matching Rust vectors", () => {
      expect(catalogRootPath(7n)).toBe("catalog/roots/MF/NR/7");
      expect(catalogRootPath(1_765_000_000_000n)).toBe(
        "catalog/roots/16/1Q/1765000000000",
      );
    });

    it("computes snapshotPathV3 using the random half (chars 10..14)", () => {
      expect(snapshotPathV3("1CECHNKREP0F1RSTCMT0")).toBe(
        "snapshots/0F/1R/1CECHNKREP0F1RSTCMT0",
      );
    });

    it("computes fanoutPath", () => {
      expect(fanoutPath("nodes", "XP44D64XGR6Y157T7B7G")).toBe(
        "nodes/XP/44/XP44D64XGR6Y157T7B7G",
      );
    });

    it("computes 44-char chunkNameV3 encoding H3 || writer || seq", () => {
      const writer = new Uint8Array(16).fill(0xab);
      const seq = 0x0102030405060708n;
      const name = chunkNameV3(writer, seq);
      expect(name).toHaveLength(44);
      const decoded = decodeBase32(name);
      expect(decoded).toHaveLength(27);
      expect(decoded.slice(3, 19)).toEqual(writer);
      expect(decoded.slice(19, 27)).toEqual(
        new Uint8Array([1, 2, 3, 4, 5, 6, 7, 8]),
      );
      expect(chunkPathV3(writer, seq)).toBe(
        `chunks/${name.slice(0, 2)}/${name.slice(2, 4)}/${name}`,
      );
    });

    it("parses valid catalog/created and rejects malformed ones", () => {
      const enc = new TextEncoder();
      const parsed = parseCatalogCreated(
        enc.encode("1765000000000 0123456789abcdef00112233"),
      );
      expect(parsed.n).toBe(1765000000000n);
      expect(parsed.token).toEqual(
        new Uint8Array([
          0x01, 0x23, 0x45, 0x67, 0x89, 0xab, 0xcd, 0xef, 0x00, 0x11, 0x22,
          0x33,
        ]),
      );

      expect(() =>
        parseCatalogCreated(enc.encode("01 000000000000000000000000")),
      ).toThrow();
      expect(() => parseCatalogCreated(enc.encode("1 0000"))).toThrow();
      expect(() =>
        parseCatalogCreated(enc.encode("1 ABCDEF012345678900112233")),
      ).toThrow();
    });
  });

  describe("varint and zigzag", () => {
    it("decodes known varints and rejects bad encodings", () => {
      const cases: [number[], bigint][] = [
        [[0], 0n],
        [[0x7f], 127n],
        [[0x80, 0x01], 128n],
        [
          [0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x01],
          0xffffffffffffffffn,
        ],
      ];
      for (const [bytes, expected] of cases) {
        const cur = { pos: 0 };
        expect(getUvarint(new Uint8Array(bytes), cur)).toBe(expected);
        expect(cur.pos).toBe(bytes.length);
      }

      const bad = [
        [],
        [0x80],
        [0x80, 0x00],
        [0xff, 0x80, 0x00],
        [0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x02],
        [0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x01],
      ];
      for (const b of bad) {
        expect(() => getUvarint(new Uint8Array(b), { pos: 0 })).toThrow();
      }
    });

    it("decodes zigzag values including negatives and extremes", () => {
      expect(unzigzag(0n)).toBe(0n);
      expect(unzigzag(1n)).toBe(-1n);
      expect(unzigzag(2n)).toBe(1n);
      expect(unzigzag(3n)).toBe(-2n);
      expect(unzigzag(zigzag(-123456789n))).toBe(-123456789n);
      expect(unzigzag(zigzag(9876543210n))).toBe(9876543210n);
    });
  });

  describe("node keys and chunk-refs keys", () => {
    it("matches Rust known_keys vectors", () => {
      const enc = new TextEncoder();
      expect(nodeKey("/")).toEqual(new Uint8Array(0));
      expect(nodeKey("/a")).toEqual(new Uint8Array([0, 1, 0x61]));
      expect(nodeKey("/a/b\0c")).toEqual(
        new Uint8Array([0x61, 0, 2, 0, 1, 0x62, 0, 0xff, 0x63]),
      );
      expect(pathFromNodeKey(nodeKey("/"))).toBe("/");
      expect(pathFromNodeKey(nodeKey("/a"))).toBe("/a");
      expect(pathFromNodeKey(nodeKey("/a/b\0c"))).toBe("/a/b\0c");
      expect(groupPrefix("/")).toEqual(new Uint8Array(0));
      expect(childrenPrefix("/")).toEqual(new Uint8Array([0, 1]));
      expect(prefixSuccessor(new Uint8Array([0x61, 0, 1]))).toEqual(
        new Uint8Array([0x61, 0, 2]),
      );
      expect(prefixSuccessor(new Uint8Array([0x61, 0xff, 0xff]))).toEqual(
        enc.encode("b"),
      );
      expect(prefixSuccessor(new Uint8Array([0xff]))).toBeNull();
      expect(prefixSuccessor(new Uint8Array(0))).toBeNull();
    });

    it("encodes chunkRefsKey with C order and custom keyOrder", () => {
      const id = new Uint8Array(20).fill(0x05);
      const kC = chunkRefsKey(id, [1, 2], null);
      expect(kC.slice(20)).toEqual(new Uint8Array([0, 0, 0, 1, 0, 0, 0, 2]));
      const kPerm = chunkRefsKey(id, [1, 2], [1, 0]);
      expect(kPerm.slice(20)).toEqual(new Uint8Array([0, 0, 0, 2, 0, 0, 0, 1]));
      expect(() => chunkRefsKey(id, [1, 2], [0, 0])).toThrow();
    });
  });

  describe("FcKeys", () => {
    it("supports multi-restart binary search, lowerBound, find, get, and keysIn", () => {
      const enc = new TextEncoder();
      const rawKeys = Array.from({ length: 50 }, (_, i) =>
        enc.encode(`prefix/item-${String(i).padStart(3, "0")}`),
      );
      const encoded = encodeFcKeys(rawKeys);
      const fc = new FcKeys(encoded.entries, encoded.restarts, encoded.count);

      expect(fc.length).toBe(50);
      for (let i = 0; i < 50; i++) {
        expect(fc.get(i)).toEqual(rawKeys[i]);
        expect(fc.find(rawKeys[i])).toBe(i);
        expect(fc.lowerBound(rawKeys[i])).toBe(i);
      }
      expect(fc.find(enc.encode("prefix/item-025x"))).toBeNull();
      expect(fc.lowerBound(enc.encode("prefix/item-025x"))).toBe(26);
      expect(fc.lowerBound(enc.encode("aaa"))).toBe(0);
      expect(fc.lowerBound(enc.encode("zzz"))).toBe(50);
      expect(fc.keysIn(14, 20)).toEqual(rawKeys.slice(14, 20));
    });
  });

  describe("FieldsView", () => {
    it("reassembles document and attributes fields into valid JSON", () => {
      const enc = new TextEncoder();
      const names = [
        enc.encode('"band"'),
        enc.encode('"units"'),
        enc.encode('"node_type"'),
        enc.encode('"zarr_format"'),
      ];
      const values = [
        enc.encode('"B01"'),
        enc.encode('"K"'),
        enc.encode('"array"'),
        enc.encode("3"),
      ];
      const scopes = new Uint8Array([1, 1, 0, 0]);

      const concat = (parts: Uint8Array[]) => {
        const total = parts.reduce((s, p) => s + p.length, 0);
        const out = new Uint8Array(total);
        const ends = new Uint32Array(parts.length);
        let p = 0;
        for (let i = 0; i < parts.length; i++) {
          out.set(parts[i], p);
          p += parts[i].length;
          ends[i] = p;
        }
        return { bytes: out, ends };
      };
      const nameBlob = concat(names);
      const valBlob = concat(values);
      const view = new FieldsView({
        scopes,
        names: nameBlob.bytes,
        nameEnds: nameBlob.ends,
        values: valBlob.bytes,
        valueEnds: valBlob.ends,
        recordIds: new Uint8Array([0, 1, 2, 3]),
        recordEnds: new Uint32Array([4]),
      });

      const jsonBytes = view.reassembleJson(0);
      const parsed = JSON.parse(new TextDecoder().decode(jsonBytes));
      expect(parsed).toEqual({
        attributes: { band: "B01", units: "K" },
        node_type: "array",
        zarr_format: 3,
      });
    });
  });

  describe("PackedRefsView", () => {
    it("decodes mixed blocks with native v3, virtual, inline, and v2 chunk refs", () => {
      const w0 = new Uint8Array(16).fill(0x11);
      const v2ChunkId = new Uint8Array(12).fill(0x22);
      const inlineBytes = new TextEncoder().encode("hello");

      const writersCol: number[] = [];
      const seqs: number[] = [];
      const locationsCol: number[] = [];
      const offsets: number[] = [];
      const lengths: number[] = [];

      // Ref 0: native v3 (writer 0, seq 10, offset 0, len 50)
      putUvarint(writersCol, 0n);
      putUvarint(seqs, zigzag(10n));
      putUvarint(offsets, 0n);
      putUvarint(lengths, 50n);

      // Ref 1: virtual (loc 0, offset 100, len 20 -> prevEnd = 120)
      putUvarint(locationsCol, 0n);
      putUvarint(offsets, zigzag(100n));
      putUvarint(lengths, 20n);

      // Ref 2: virtual (loc 0, offset 90 (delta -30 from 120), len 15)
      putUvarint(locationsCol, 0n);
      putUvarint(offsets, zigzag(-30n));
      putUvarint(lengths, 15n);

      // Ref 3: inline ("hello")

      // Ref 4: v2 chunk (v2ChunkId, offset 8, len 16)
      putUvarint(offsets, 8n);
      putUvarint(lengths, 16n);

      // Ref 5: native v3 (writer 0, seq 7 -> delta -3 from 10, offset 4, len 12)
      putUvarint(writersCol, 0n);
      putUvarint(seqs, zigzag(-3n));
      putUvarint(offsets, 4n);
      putUvarint(lengths, 12n);

      const view = new PackedRefsView({
        blockPos: new Uint32Array([
          0,
          0,
          0,
          0,
          0,
          0,
          0,
          6,
          writersCol.length,
          seqs.length,
          locationsCol.length,
          offsets.length,
          lengths.length,
          1,
        ]),
        kinds: new Uint8Array([
          KIND_NATIVE,
          KIND_VIRTUAL,
          KIND_VIRTUAL,
          KIND_INLINE,
          KIND_V2_CHUNK,
          KIND_NATIVE,
        ]),
        uniformKind: 0,
        writersCol: new Uint8Array(writersCol),
        seqs: new Uint8Array(seqs),
        locationsCol: new Uint8Array(locationsCol),
        offsets: new Uint8Array(offsets),
        lengths: new Uint8Array(lengths),
        payloadEnds: new Uint32Array([inlineBytes.length]),
        payloads: inlineBytes,
        v2ChunkPos: new Uint32Array([0, 1]),
        v2ChunkIds: v2ChunkId,
        writerTable: [w0],
        locationTable: [
          { url: "vcc://data/file.nc", etag: '"e1"', lastModified: 0 },
        ],
      });

      const block = view.decodeBlock(0);
      expect(block).toEqual([
        { type: "native_v3", writer: w0, seq: 10n, offset: 0, length: 50 },
        {
          type: "virtual",
          location: "vcc://data/file.nc",
          offset: 100,
          length: 20,
          checksumEtag: '"e1"',
          checksumLastModified: 0,
        },
        {
          type: "virtual",
          location: "vcc://data/file.nc",
          offset: 90,
          length: 15,
          checksumEtag: '"e1"',
          checksumLastModified: 0,
        },
        { type: "inline", data: inlineBytes },
        { type: "native", chunkId: v2ChunkId, offset: 8, length: 16 },
        { type: "native_v3", writer: w0, seq: 7n, offset: 4, length: 12 },
      ]);
    });
  });

  describe("parseArrayMeta and coordinate helpers", () => {
    it("decodes sparse array_meta with dimension_names, key_order, and refs_stamp", () => {
      const out: number[] = [];
      // ndim = 2, dims = [(100, 10), (20, 2)]
      putUvarint(out, 2n);
      putUvarint(out, 100n);
      putUvarint(out, 10n);
      putUvarint(out, 20n);
      putUvarint(out, 2n);
      // dimension_names: present, count 2: "x", null
      out.push(1);
      putUvarint(out, 2n);
      putUvarint(out, 2n); // 1 + len("x")
      out.push("x".charCodeAt(0));
      putUvarint(out, 0n); // NotSpecified
      // key_order: present [1, 0]
      out.push(1);
      putUvarint(out, 1n);
      putUvarint(out, 0n);
      // refs_stamp: present (16 bytes)
      out.push(1);
      for (let i = 0; i < 16; i++) out.push(i);
      // placement: sparse (2), block 4, 3 coords ascending in key_order [1, 0]
      out.push(2);
      putUvarint(out, 4n);
      putUvarint(out, 3n);
      for (const [c0, c1] of [
        [5, 0],
        [0, 1],
        [3, 1],
      ]) {
        putUvarint(out, BigInt(c0));
        putUvarint(out, BigInt(c1));
      }

      const meta = parseArrayMeta(new Uint8Array(out));
      expect(meta.numChunks).toEqual([10, 2]);
      expect(meta.dimensionNames).toEqual(["x", null]);
      expect(meta.keyOrder).toEqual([1, 0]);
      expect(meta.refsStamp).toEqual(
        new Uint8Array([0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15]),
      );
      expect(meta.placement).toEqual({
        type: "sparse",
        block: 4,
        coords: [
          [5, 0],
          [0, 1],
          [3, 1],
        ],
      });

      expect(coordsInGrid(meta, [5, 0])).toBe(true);
      expect(coordsInGrid(meta, [10, 0])).toBe(false);
      expect(densePosition(meta, [3, 1])).toBe(1 * 10 + 3);

      const refs = [
        { type: "inline" as const, data: new Uint8Array([1]) },
        { type: "inline" as const, data: new Uint8Array([2]) },
        { type: "inline" as const, data: new Uint8Array([3]) },
      ];
      expect(
        findSparseRef([0, 1], meta.placement.coords, refs, meta.keyOrder),
      ).toEqual(refs[1]);
      expect(
        findSparseRef([1, 0], meta.placement.coords, refs, meta.keyOrder),
      ).toBeNull();
    });
  });
});
