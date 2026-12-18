/**
 * Icechunk 3 `Fields` section reader (`icechunk-format/src/v3/fields.rs`).
 *
 * Stores deduplicated `(scope, json_name, json_value)` entries and per-record
 * varint lists of field IDs. Reassembles raw `zarr.json` UTF-8 bytes directly
 * without JSON parsing.
 */

import { getUvarintNumber } from "./varint.js";

const SCOPE_DOCUMENT = 0;
const SCOPE_ATTRIBUTES = 1;

const OPEN_BRACE = 0x7b; // '{'
const CLOSE_BRACE = 0x7d; // '}'
const COMMA = 0x2c; // ','
const COLON = 0x3a; // ':'
const ATTRS_PREFIX = new TextEncoder().encode('"attributes":{');
const nameDecoder = new TextDecoder("utf-8", { fatal: true, ignoreBOM: true });

/** Maximum allowed size of a single reassembled zarr.json document (16 MiB). */
export const MAX_REASSEMBLED_DOC_BYTES = 16 * 1024 * 1024;

function decodeJsonFieldName(raw: Uint8Array): string {
  let text: string;
  try {
    text = nameDecoder.decode(raw);
  } catch {
    throw new Error("Malformed v3 Fields: field name is not valid UTF-8");
  }
  let parsed: unknown;
  try {
    parsed = JSON.parse(text);
  } catch {
    throw new Error(
      `Malformed v3 Fields: field name is not a valid JSON string`,
    );
  }
  if (typeof parsed !== "string") {
    throw new Error("Malformed v3 Fields: field name must be a JSON string");
  }
  return parsed;
}

function checkEnds(ends: Uint32Array, blobLen: number, what: string): void {
  let prev = 0;
  for (let i = 0; i < ends.length; i++) {
    const e = ends[i];
    if (e < prev) {
      throw new Error(
        `Malformed v3 Fields: ${what} offsets not sorted at index ${i}`,
      );
    }
    prev = e;
  }
  const last = ends.length > 0 ? ends[ends.length - 1] : 0;
  if (last !== blobLen) {
    throw new Error(
      `Malformed v3 Fields: ${what} offsets end at ${last} of ${blobLen}`,
    );
  }
}

function sliceItem(blob: Uint8Array, ends: Uint32Array, i: number): Uint8Array {
  const start = i === 0 ? 0 : ends[i - 1];
  return blob.subarray(start, ends[i]);
}

export class FieldsView {
  private readonly scopes: Uint8Array;
  private readonly names: Uint8Array;
  private readonly nameEnds: Uint32Array;
  private readonly values: Uint8Array;
  private readonly valueEnds: Uint32Array;
  private readonly recordIds: Uint8Array;
  private readonly recordEnds: Uint32Array;

  constructor(params: {
    scopes: Uint8Array;
    names: Uint8Array;
    nameEnds: Uint32Array;
    values: Uint8Array;
    valueEnds: Uint32Array;
    recordIds: Uint8Array;
    recordEnds: Uint32Array;
  }) {
    const n = params.scopes.length;
    if (params.nameEnds.length !== n || params.valueEnds.length !== n) {
      throw new Error(
        `Malformed v3 Fields: ${n} scopes, ${params.nameEnds.length} names, ${params.valueEnds.length} values`,
      );
    }
    checkEnds(params.nameEnds, params.names.length, "name");
    checkEnds(params.valueEnds, params.values.length, "value");
    checkEnds(params.recordEnds, params.recordIds.length, "record");
    for (let i = 0; i < n; i++) {
      const s = params.scopes[i];
      if (s !== SCOPE_DOCUMENT && s !== SCOPE_ATTRIBUTES) {
        throw new Error(`Malformed v3 Fields: invalid scope ${s}`);
      }
    }

    this.scopes = params.scopes;
    this.names = params.names;
    this.nameEnds = params.nameEnds;
    this.values = params.values;
    this.valueEnds = params.valueEnds;
    this.recordIds = params.recordIds;
    this.recordEnds = params.recordEnds;
  }

  get recordCount(): number {
    return this.recordEnds.length;
  }

  /** Reassemble record `recordIndex`'s `zarr.json` as UTF-8 bytes. */
  reassembleJson(
    recordIndex: number,
    maxBytes = MAX_REASSEMBLED_DOC_BYTES,
  ): Uint8Array {
    if (recordIndex < 0 || recordIndex >= this.recordEnds.length) {
      throw new Error(
        `Record index ${recordIndex} out of bounds (${this.recordEnds.length})`,
      );
    }

    const idsSlice = sliceItem(this.recordIds, this.recordEnds, recordIndex);
    const fieldIds: number[] = [];
    const seenIds = new Set<number>();
    const seenDocNames = new Set<string>();
    const seenAttrNames = new Set<string>();
    const cursor = { pos: 0 };

    let attrRuns = 0;
    let prevWasAttr = false;
    let hasDocAttrs = false;
    let totalLen = 2; // '{' and '}'

    // Validate IDs, decoded JSON member names, and output byte budget inline
    // during ID decoding so malformed/amplified records fail before large allocations.
    while (cursor.pos < idsSlice.length) {
      const id = getUvarintNumber(idsSlice, cursor);
      if (id >= this.scopes.length) {
        throw new Error(
          `Malformed v3 Fields: field id ${id} out of range (${this.scopes.length})`,
        );
      }
      if (seenIds.has(id)) {
        throw new Error(`Malformed v3 Fields: duplicate field id ${id}`);
      }
      seenIds.add(id);

      const i = fieldIds.length;
      const scope = this.scopes[id];
      const name = sliceItem(this.names, this.nameEnds, id);
      const value = sliceItem(this.values, this.valueEnds, id);
      const decodedName = decodeJsonFieldName(name);

      if (scope === SCOPE_ATTRIBUTES) {
        if (seenAttrNames.has(decodedName)) {
          throw new Error(
            `Malformed v3 Fields: duplicate attribute name "${decodedName}"`,
          );
        }
        seenAttrNames.add(decodedName);
        if (prevWasAttr) {
          totalLen += 1; // ','
        } else {
          attrRuns++;
          if (i > 0) totalLen += 1; // ','
          totalLen += ATTRS_PREFIX.length; // '"attributes":{'
        }
        prevWasAttr = true;
      } else {
        if (seenDocNames.has(decodedName)) {
          throw new Error(
            `Malformed v3 Fields: duplicate document field name "${decodedName}"`,
          );
        }
        seenDocNames.add(decodedName);
        if (decodedName === "attributes") {
          hasDocAttrs = true;
        }
        if (prevWasAttr) {
          totalLen += 1; // '}' closing attributes
          prevWasAttr = false;
        }
        if (i > 0) totalLen += 1; // ','
      }

      totalLen += name.length + 1 + value.length; // name + ':' + value
      if (totalLen > maxBytes) {
        throw new Error(
          `Malformed v3 Fields: reassembled document exceeds cap of ${maxBytes} bytes`,
        );
      }

      fieldIds.push(id);
    }

    if (prevWasAttr) {
      totalLen += 1; // '}' closing attributes
      if (totalLen > maxBytes) {
        throw new Error(
          `Malformed v3 Fields: reassembled document exceeds cap of ${maxBytes} bytes`,
        );
      }
    }

    if (attrRuns > 1 || (attrRuns > 0 && hasDocAttrs)) {
      throw new Error("Malformed v3 Fields: attributes appear twice");
    }

    // Write reassembled JSON bytes
    const out = new Uint8Array(totalLen);
    let p = 0;
    out[p++] = OPEN_BRACE;
    let inAttrs = false;

    for (let i = 0; i < fieldIds.length; i++) {
      const id = fieldIds[i];
      const scope = this.scopes[id];
      const name = sliceItem(this.names, this.nameEnds, id);
      const value = sliceItem(this.values, this.valueEnds, id);

      if (scope === SCOPE_ATTRIBUTES) {
        if (inAttrs) {
          out[p++] = COMMA;
        } else {
          if (i > 0) out[p++] = COMMA;
          out.set(ATTRS_PREFIX, p);
          p += ATTRS_PREFIX.length;
          inAttrs = true;
        }
      } else {
        if (inAttrs) {
          out[p++] = CLOSE_BRACE;
          inAttrs = false;
        }
        if (i > 0) out[p++] = COMMA;
      }

      out.set(name, p);
      p += name.length;
      out[p++] = COLON;
      out.set(value, p);
      p += value.length;
    }

    if (inAttrs) {
      out[p++] = CLOSE_BRACE;
    }
    out[p++] = CLOSE_BRACE;

    return out;
  }
}
