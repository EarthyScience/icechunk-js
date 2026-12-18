/**
 * Metadata deserialization for icechunk snapshot metadata.
 *
 * v1 snapshots use MessagePack encoding, v2 uses FlexBuffers, and v3 uses JSON.
 */

import { decode } from "@msgpack/msgpack";
import * as flexbuffers from "flatbuffers/js/flexbuffers.js";
import { SpecVersion } from "../header.js";
import type { MetadataItem } from "./types.js";

const utf8Decoder = new TextDecoder();

/**
 * Deserialize snapshot metadata items into a key-value record.
 *
 * @param items - Raw metadata items from the snapshot
 * @param specVersion - Spec version determines encoding format
 * @returns Deserialized metadata as a plain object
 */
export function deserializeMetadata(
  items: MetadataItem[],
  specVersion: SpecVersion,
): Record<string, unknown> {
  const result: Record<string, unknown> = Object.create(null);
  for (const item of items) {
    if (specVersion === SpecVersion.V1_0) {
      result[item.name] = decode(item.value);
    } else if (specVersion === SpecVersion.V3_0) {
      result[item.name] = JSON.parse(utf8Decoder.decode(item.value));
    } else {
      result[item.name] = flexbuffers.toObject(
        item.value.buffer.slice(
          item.value.byteOffset,
          item.value.byteOffset + item.value.byteLength,
        ) as ArrayBuffer,
      );
    }
  }
  return result;
}
