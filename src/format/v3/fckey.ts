/**
 * Front-coded keys reader (`icechunk-format/src/v3/fckey.rs`).
 *
 * Each entry is `shared varint || unshared varint || unshared bytes`.
 * Every 16th key starting at 0 is a restart point stored whole (`shared = 0`);
 * `restarts` holds their byte offsets into `entries`.
 */

import { compareBytes, getUvarintNumber } from "./varint.js";

export const RESTART_INTERVAL = 16;

export class FcKeys {
  readonly entries: Uint8Array;
  readonly restarts: Uint32Array;
  readonly length: number;

  constructor(
    entries: Uint8Array,
    restarts: Uint32Array,
    count: number,
    interval: number = RESTART_INTERVAL,
  ) {
    if (interval !== RESTART_INTERVAL) {
      throw new Error(
        `Malformed v3 Keys: unsupported restart interval ${interval}`,
      );
    }
    const expectedRestarts = Math.ceil(count / RESTART_INTERVAL);
    if (restarts.length !== expectedRestarts) {
      throw new Error(
        `Malformed v3 Keys: ${restarts.length} restarts for ${count} keys`,
      );
    }
    if (count * 2 > entries.length || (count === 0 && entries.length > 0)) {
      throw new Error(
        `Malformed v3 Keys: ${count} keys in ${entries.length} bytes`,
      );
    }
    let prev = -1;
    for (let i = 0; i < restarts.length; i++) {
      const r = restarts[i];
      if (i === 0 ? r !== 0 : r <= prev || r >= entries.length) {
        throw new Error(
          `Malformed v3 Keys: invalid restart offset ${r} at index ${i}`,
        );
      }
      prev = r;
    }

    this.entries = entries;
    this.restarts = restarts;
    this.length = count;

    // Validate the entire key section once at parse time: strict ascending order
    // across all entries and restart boundaries, exact restart offsets, and zero
    // trailing bytes. Guarantees binary search can never miss an existing key.
    if (count > 0) {
      const state = { i: 0, pos: 0, key: new Uint8Array(0) };
      this.decodeNext(state, true);
      while (state.i < count) {
        this.advanceCursor(state);
      }
    }
  }

  /** Borrow the key at restart `b` (always has shared = 0). */
  private restartKey(b: number): Uint8Array {
    const cursor = { pos: this.restarts[b] };
    const shared = getUvarintNumber(this.entries, cursor);
    if (shared !== 0) {
      throw new Error(`Malformed v3 Keys: restart ${b} shares ${shared} bytes`);
    }
    const unshared = getUvarintNumber(this.entries, cursor);
    const end = cursor.pos + unshared;
    if (end > this.entries.length) {
      throw new Error(`Malformed v3 Keys: restart ${b} extends past end`);
    }
    return this.entries.subarray(cursor.pos, end);
  }

  private decodeNext(
    state: { i: number; pos: number; key: Uint8Array },
    isRestart: boolean,
  ): void {
    const cursor = { pos: state.pos };
    const shared = getUvarintNumber(this.entries, cursor);
    const unshared = getUvarintNumber(this.entries, cursor);
    if (shared > state.key.length || (isRestart && shared !== 0)) {
      throw new Error(
        `Malformed v3 Keys: key ${state.i} shares ${shared} bytes of ${state.key.length}`,
      );
    }
    const end = cursor.pos + unshared;
    if (end > this.entries.length) {
      throw new Error(`Malformed v3 Keys: key ${state.i} extends past end`);
    }
    const suffix = this.entries.subarray(cursor.pos, end);
    if (isRestart) {
      if (
        state.i > 0 &&
        state.key.length > 0 &&
        compareBytes(suffix, state.key) <= 0
      ) {
        throw new Error(
          `Malformed v3 Keys: restart key ${state.i} does not strictly ascend`,
        );
      }
    } else if (compareBytes(suffix, state.key.subarray(shared)) <= 0) {
      throw new Error(`Malformed v3 Keys: key ${state.i} does not ascend`);
    }
    const nextKey = new Uint8Array(shared + unshared);
    if (shared > 0) {
      nextKey.set(state.key.subarray(0, shared), 0);
    }
    nextKey.set(suffix, shared);
    state.key = nextKey;
    state.pos = end;
  }

  private createCursor(index: number): {
    i: number;
    pos: number;
    key: Uint8Array;
  } {
    const state = { i: this.length, pos: 0, key: new Uint8Array(0) };
    if (index < this.length) {
      const b = Math.floor(index / RESTART_INTERVAL);
      state.i = b * RESTART_INTERVAL;
      state.pos = this.restarts[b];
      state.key = new Uint8Array(0);
      this.decodeNext(state, true);
      const rem = index % RESTART_INTERVAL;
      for (let step = 0; step < rem; step++) {
        this.advanceCursor(state);
      }
    }
    return state;
  }

  private advanceCursor(state: {
    i: number;
    pos: number;
    key: Uint8Array;
  }): void {
    if (state.i >= this.length) return;
    state.i += 1;
    if (state.i === this.length) {
      if (state.pos !== this.entries.length) {
        throw new Error(
          `Malformed v3 Keys: ${this.entries.length - state.pos} trailing bytes`,
        );
      }
      return;
    }
    const isRestart = state.i % RESTART_INTERVAL === 0;
    if (isRestart) {
      const b = state.i / RESTART_INTERVAL;
      if (state.pos !== this.restarts[b]) {
        throw new Error(
          `Malformed v3 Keys: restart ${b} at ${this.restarts[b]}, block ended at ${state.pos}`,
        );
      }
      // Keep state.key intact so decodeNext can verify restart key > previous block's last key
    }
    this.decodeNext(state, isRestart);
  }

  /** First key in this section, or null if empty. */
  firstKey(): Uint8Array | null {
    return this.length === 0 ? null : this.restartKey(0);
  }

  /** Last key in this section, or null if empty. */
  lastKey(): Uint8Array | null {
    return this.length === 0 ? null : this.get(this.length - 1);
  }

  /** Get key at index `i`. */
  get(i: number): Uint8Array {
    if (i < 0 || i >= this.length) {
      throw new Error(`Key index ${i} out of bounds (length ${this.length})`);
    }
    return this.createCursor(i).key;
  }

  /**
   * First index whose key `pred` rejects, or `length` if all keys satisfy `pred`.
   * `pred` must be monotonic (true on a prefix, false on the suffix).
   */
  partitionPoint(pred: (key: Uint8Array) => boolean): number {
    if (this.length === 0) return 0;

    // Check first key
    const firstKey = this.restartKey(0);
    if (!pred(firstKey)) return 0;

    // Binary search restarts to find the last restart where pred holds
    let lo = 0;
    let up = this.restarts.length;
    while (up - lo > 1) {
      const mid = lo + ((up - lo) >>> 1);
      if (pred(this.restartKey(mid))) {
        lo = mid;
      } else {
        up = mid;
      }
    }

    // Scan forward within block `lo`
    const state = {
      i: lo * RESTART_INTERVAL,
      pos: this.restarts[lo],
      key: new Uint8Array(0),
    };
    this.decodeNext(state, true);
    while (true) {
      this.advanceCursor(state);
      if (state.i >= this.length || !pred(state.key)) {
        return state.i;
      }
    }
  }

  /** First index whose key is >= `target`, or `length`. */
  lowerBound(target: Uint8Array): number {
    return this.partitionPoint((k) => compareBytes(k, target) < 0);
  }

  /** Find exact index of `target`, or `null` if absent. */
  find(target: Uint8Array): number | null {
    if (this.length === 0) return null;

    const firstKey = this.restartKey(0);
    const firstCmp = compareBytes(firstKey, target);
    if (firstCmp === 0) return 0;
    if (firstCmp > 0) return null;

    let lo = 0;
    let up = this.restarts.length;
    while (up - lo > 1) {
      const mid = lo + ((up - lo) >>> 1);
      if (compareBytes(this.restartKey(mid), target) < 0) {
        lo = mid;
      } else {
        up = mid;
      }
    }

    const state = {
      i: lo * RESTART_INTERVAL,
      pos: this.restarts[lo],
      key: new Uint8Array(0),
    };
    this.decodeNext(state, true);
    while (true) {
      this.advanceCursor(state);
      if (state.i >= this.length) return null;
      const cmp = compareBytes(state.key, target);
      if (cmp === 0) return state.i;
      if (cmp > 0) return null;
    }
  }

  /** Lazily yield keys in `[start, end)` in O(1) extra memory. */
  *keysIter(start: number, end: number): IterableIterator<Uint8Array> {
    if (start < 0 || end < start || end > this.length) {
      throw new Error(
        `Invalid key range [${start}, ${end}) for length ${this.length}`,
      );
    }
    if (start === end) return;
    const state = this.createCursor(start);
    for (let k = 0; k < end - start; k++) {
      yield state.key;
      if (k + 1 < end - start) {
        this.advanceCursor(state);
      }
    }
  }

  /** Decode all keys in `[start, end)` in a single forward pass. */
  keysIn(start: number, end: number): Uint8Array[] {
    if (start < 0 || end < start || end > this.length) {
      throw new Error(
        `Invalid key range [${start}, ${end}) for length ${this.length}`,
      );
    }
    if (start === end) return [];
    const out: Uint8Array[] = new Array(end - start);
    const state = this.createCursor(start);
    for (let k = 0; k < end - start; k++) {
      out[k] = state.key;
      if (k + 1 < end - start) {
        this.advanceCursor(state);
      }
    }
    return out;
  }
}
