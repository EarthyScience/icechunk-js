/**
 * Icechunk 3 secondary index definitions, listings, and query value conversion.
 *
 * Matches upstream `icechunk/src/ic3/index/{def,pipeline,predicate}.rs`.
 */

import type { IndexValue, IndexValueType } from "./values.js";

export const V3_BTREE_INDEX_KIND = "btree";
export const V3_BTREE_INDEX_KIND_VERSION = 1;

export type IndexMetaField = "dtype" | "shape" | "dimension_names";

export type IndexSelector = { attr: string } | { meta: IndexMetaField };

export type IndexRoundMode = "floor" | "ceil" | "nearest";

export type IndexTransform =
  | { assume_tz: string }
  | { parse_timestamp: string }
  | { round: IndexRoundMode };

export interface IndexPipeline {
  selector: IndexSelector;
  transforms: IndexTransform[];
}

export interface IndexAttrTest {
  pointer: string;
  exists?: boolean;
  eq?: unknown;
  lo?: unknown;
  hi?: unknown;
}

export type IndexPredicate =
  | { and: IndexPredicate[] }
  | { or: IndexPredicate[] }
  | { not: IndexPredicate }
  | { path_glob: string }
  | { node_type: "group" | "array" }
  | { dtype: string }
  | { ndim: number }
  | { attr: IndexAttrTest };

export interface BTreeIndexDefinition {
  name: string;
  kind: "btree";
  valueType: IndexValueType;
  where?: IndexPredicate;
  pipeline: IndexPipeline;
  strict: boolean;
  indexMissing: boolean;
}

/**
 * An index entry as reported by `listIndexes()`.
 * Indexes with unknown kinds, versions, or unsupported definition fields are
 * reported as `supported: false` without breaking snapshot opening or other indexes.
 */
export type IndexListing =
  | {
      supported: true;
      name: string;
      kind: "btree";
      definition: BTreeIndexDefinition;
    }
  | {
      supported: false;
      name: string;
      kind: string;
      kindVersion: number;
      definition: Uint8Array;
      reason: string;
    };

/** Raw stored definition metadata from a v3 Snapshot's `IndexDef` table. */
export interface V3IndexDefData {
  id: Uint8Array;
  name: string;
  kind: string;
  kindVersion: number;
  definition: Uint8Array;
}

export class UnsupportedIndexError extends Error {
  readonly indexName: string;
  readonly kind: string;
  readonly kindVersion: number;
  readonly reason: string;

  constructor(def: V3IndexDefData, reason: string) {
    super(
      `Unsupported index "${def.name}" (kind="${def.kind}", version=${def.kindVersion}): ${reason}`,
    );
    this.name = "UnsupportedIndexError";
    this.indexName = def.name;
    this.kind = def.kind;
    this.kindVersion = def.kindVersion;
    this.reason = reason;
  }
}

const VALID_VALUE_TYPES = new Set<string>([
  "int64",
  "float64",
  "timestamp",
  "bool",
  "string",
]);
const VALID_META_FIELDS = new Set<string>([
  "dtype",
  "shape",
  "dimension_names",
]);
const VALID_ROUND_MODES = new Set<string>(["floor", "ceil", "nearest"]);
const textDecoder = new TextDecoder("utf-8", { fatal: true, ignoreBOM: true });

function readStrftimeToken(
  format: string,
  pos: number,
): { spec: string; nextPos: number } | null {
  if (pos >= format.length) return null;
  const c1 = format[pos]!;
  if (c1 === ".") {
    if (pos + 1 >= format.length) return null;
    const c2 = format[pos + 1]!;
    if (c2 === "f") return { spec: ".f", nextPos: pos + 2 };
    if ((c2 === "3" || c2 === "6" || c2 === "9") && format[pos + 2] === "f") {
      return { spec: `.${c2}f`, nextPos: pos + 3 };
    }
    return null;
  }
  if (c1 === ":") {
    if (format[pos + 1] === "z") return { spec: ":z", nextPos: pos + 2 };
    if (format[pos + 1] === ":" && format[pos + 2] === "z") {
      return { spec: "::z", nextPos: pos + 3 };
    }
    if (
      format[pos + 1] === ":" &&
      format[pos + 2] === ":" &&
      format[pos + 3] === "z"
    ) {
      return { spec: ":::z", nextPos: pos + 4 };
    }
    return null;
  }
  if ((c1 === "3" || c1 === "6" || c1 === "9") && format[pos + 1] === "f") {
    return { spec: `${c1}f`, nextPos: pos + 2 };
  }
  return { spec: c1, nextPos: pos + 1 };
}

/**
 * Validate `parse_timestamp` format string at definition-parse time, matching
 * upstream `pipeline.rs:151` (which rejects `%Z` and trailing bare `%`, while
 * accepting all other Chrono directives so indexes remain queryable via `Date`
 * or RFC 3339 strings even if a directive is unimplemented in `parseWithStrftime`).
 */
function validateStrftimeFormatDefinition(format: string): string | null {
  let i = 0;
  while (i < format.length) {
    if (format[i] !== "%") {
      i++;
      continue;
    }
    if (i + 1 >= format.length) {
      return `dangling '%' at end of parse_timestamp format "${format}"`;
    }
    if (format[i + 1] === "Z") {
      return `unsupported timezone name directive '%Z' in parse_timestamp format "${format}"`;
    }
    const tok = readStrftimeToken(format, i + 1);
    i = tok ? tok.nextPos : i + 2;
  }
  return null;
}

function isPlainObject(v: unknown): v is Record<string, unknown> {
  return typeof v === "object" && v !== null && !Array.isArray(v);
}

function checkOnlyKeys(
  obj: Record<string, unknown>,
  allowed: Set<string>,
  ctx: string,
): string | null {
  for (const key of Object.keys(obj)) {
    if (!allowed.has(key)) {
      return `unknown field "${key}" in ${ctx}`;
    }
  }
  return null;
}

function parsePredicate(raw: unknown): IndexPredicate | string {
  if (!isPlainObject(raw)) {
    return "predicate must be an object";
  }
  const keys = Object.keys(raw);
  if (keys.length !== 1) {
    return "predicate must have exactly one variant key";
  }
  const variant = keys[0]!;
  const val = raw[variant];

  switch (variant) {
    case "and":
    case "or": {
      if (!Array.isArray(val)) return `predicate "${variant}" must be an array`;
      const children: IndexPredicate[] = [];
      for (const child of val) {
        const parsed = parsePredicate(child);
        if (typeof parsed === "string") return parsed;
        children.push(parsed);
      }
      return variant === "and" ? { and: children } : { or: children };
    }
    case "not": {
      const parsed = parsePredicate(val);
      if (typeof parsed === "string") return parsed;
      return { not: parsed };
    }
    case "path_glob":
      if (typeof val !== "string") return "path_glob must be a string";
      return { path_glob: val };
    case "node_type":
      if (val !== "group" && val !== "array") {
        return `unknown node_type "${String(val)}"`;
      }
      return { node_type: val };
    case "dtype":
      if (typeof val !== "string") return "dtype predicate must be a string";
      return { dtype: val };
    case "ndim":
      if (typeof val !== "number" || !Number.isInteger(val) || val < 0) {
        return "ndim predicate must be a nonnegative integer";
      }
      return { ndim: val };
    case "attr": {
      if (!isPlainObject(val)) return "attr predicate must be an object";
      const badKey = checkOnlyKeys(
        val,
        new Set(["pointer", "exists", "eq", "lo", "hi"]),
        "attr predicate",
      );
      if (badKey) return badKey;
      if (typeof val.pointer !== "string") {
        return "attr predicate missing string pointer";
      }
      if (val.exists !== undefined && typeof val.exists !== "boolean") {
        return "attr predicate exists must be a boolean";
      }
      const test: IndexAttrTest = { pointer: val.pointer };
      if (val.exists !== undefined) test.exists = val.exists;
      if (val.eq !== undefined) test.eq = val.eq;
      if (val.lo !== undefined) test.lo = val.lo;
      if (val.hi !== undefined) test.hi = val.hi;
      return { attr: test };
    }
    default:
      return `unknown predicate variant "${variant}"`;
  }
}

function parsePipeline(raw: unknown): IndexPipeline | string {
  if (!isPlainObject(raw)) {
    return "pipeline must be an object";
  }
  const badKey = checkOnlyKeys(
    raw,
    new Set(["selector", "transforms"]),
    "pipeline",
  );
  if (badKey) return badKey;

  if (!isPlainObject(raw.selector)) {
    return "pipeline.selector must be an object";
  }
  const selKeys = Object.keys(raw.selector);
  if (selKeys.length !== 1) {
    return "pipeline.selector must have exactly one variant key";
  }
  const selKind = selKeys[0]!;
  let selector: IndexSelector;
  if (selKind === "attr") {
    if (typeof raw.selector.attr !== "string") {
      return "pipeline.selector.attr must be a string";
    }
    selector = { attr: raw.selector.attr };
  } else if (selKind === "meta") {
    if (
      typeof raw.selector.meta !== "string" ||
      !VALID_META_FIELDS.has(raw.selector.meta)
    ) {
      return `unknown meta selector "${String(raw.selector.meta)}"`;
    }
    selector = { meta: raw.selector.meta as IndexMetaField };
  } else {
    return `unknown selector variant "${selKind}"`;
  }

  const transforms: IndexTransform[] = [];
  if (raw.transforms !== undefined) {
    if (!Array.isArray(raw.transforms)) {
      return "pipeline.transforms must be an array";
    }
    for (const item of raw.transforms) {
      if (!isPlainObject(item)) {
        return "transform must be an object";
      }
      const tKeys = Object.keys(item);
      if (tKeys.length !== 1) {
        return "transform must have exactly one variant key";
      }
      const tKind = tKeys[0]!;
      const tVal = item[tKind];
      if (tKind === "assume_tz") {
        if (typeof tVal !== "string") return "assume_tz must be a string";
        transforms.push({ assume_tz: tVal });
      } else if (tKind === "parse_timestamp") {
        if (typeof tVal !== "string") return "parse_timestamp must be a string";
        const fmtErr = validateStrftimeFormatDefinition(tVal);
        if (fmtErr) return fmtErr;
        transforms.push({ parse_timestamp: tVal });
      } else if (tKind === "round") {
        if (typeof tVal !== "string" || !VALID_ROUND_MODES.has(tVal)) {
          return `unknown round mode "${String(tVal)}"`;
        }
        transforms.push({ round: tVal as IndexRoundMode });
      } else {
        return `unknown transform "${tKind}"`;
      }
    }
  }

  return { selector, transforms };
}

/**
 * Parse a stored `IndexDefData` into a `BTreeIndexDefinition`.
 *
 * - Malformed JSON throws a standard format `Error`.
 * - Unknown kind, kind version, or unrecognized definition fields/variants throw
 *   `UnsupportedIndexError` (matching Rust `IndexDefinition::from_data`).
 */
export function parseBTreeIndexDefinition(
  def: V3IndexDefData,
): BTreeIndexDefinition {
  if (def.kind !== V3_BTREE_INDEX_KIND) {
    throw new UnsupportedIndexError(def, "unknown kind");
  }
  if (def.kindVersion !== V3_BTREE_INDEX_KIND_VERSION) {
    throw new UnsupportedIndexError(def, "unknown kind version");
  }

  let jsonText: string;
  try {
    jsonText = textDecoder.decode(def.definition);
  } catch {
    throw new Error(`Malformed index "${def.name}" definition: invalid UTF-8`);
  }

  let parsed: unknown;
  try {
    parsed = JSON.parse(jsonText);
  } catch (err) {
    throw new Error(
      `Malformed index "${def.name}" definition: ${err instanceof Error ? err.message : String(err)}`,
    );
  }

  if (!isPlainObject(parsed)) {
    throw new UnsupportedIndexError(def, "definition must be a JSON object");
  }

  const badKey = checkOnlyKeys(
    parsed,
    new Set(["value_type", "where", "pipeline", "strict", "index_missing"]),
    "btree definition",
  );
  if (badKey) {
    throw new UnsupportedIndexError(def, badKey);
  }

  if (
    typeof parsed.value_type !== "string" ||
    !VALID_VALUE_TYPES.has(parsed.value_type)
  ) {
    throw new UnsupportedIndexError(
      def,
      `unknown value_type "${String(parsed.value_type)}"`,
    );
  }

  const pipeline = parsePipeline(parsed.pipeline);
  if (typeof pipeline === "string") {
    throw new UnsupportedIndexError(def, pipeline);
  }

  let where: IndexPredicate | undefined;
  if (parsed.where !== undefined && parsed.where !== null) {
    const pred = parsePredicate(parsed.where);
    if (typeof pred === "string") {
      throw new UnsupportedIndexError(def, pred);
    }
    where = pred;
  }

  const strict = parsed.strict === undefined ? false : parsed.strict;
  if (typeof strict !== "boolean") {
    throw new UnsupportedIndexError(def, "strict must be a boolean");
  }

  const indexMissing =
    parsed.index_missing === undefined ? false : parsed.index_missing;
  if (typeof indexMissing !== "boolean") {
    throw new UnsupportedIndexError(def, "index_missing must be a boolean");
  }

  return {
    name: def.name,
    kind: "btree",
    valueType: parsed.value_type as IndexValueType,
    where,
    pipeline,
    strict,
    indexMissing,
  };
}

// ---------------------------------------------------------------------------
// Query value conversion (matching Rust `pipeline.rs`)
// ---------------------------------------------------------------------------

const I64_MIN = -(1n << 63n);
const I64_MAX = (1n << 63n) - 1n;
const TWO_63 = 9_223_372_036_854_775_808.0; // exact in f64 (2^63)

interface PipelineSteps {
  tzOffsetSeconds: number;
  format: string | null;
  round: IndexRoundMode | null;
}

function parseTzOffsetSeconds(tz: string): number {
  if (tz === "UTC") return 0;
  const m = /^([+-])(\d{2}):(\d{2})$/.exec(tz);
  if (!m) {
    throw new Error(`Invalid assume_tz "${tz}": expected "UTC" or ±HH:MM`);
  }
  const sign = m[1] === "+" ? 1 : -1;
  const hh = Number(m[2]);
  const mm = Number(m[3]);
  if (hh > 23 || mm > 59) {
    throw new Error(`Invalid assume_tz "${tz}": offset out of range`);
  }
  return sign * (hh * 3600 + mm * 60);
}

function extractPipelineSteps(
  pipeline: IndexPipeline,
  vt: IndexValueType,
): PipelineSteps {
  let tzOffsetSeconds: number | null = null;
  let format: string | null = null;
  let round: IndexRoundMode | null = null;

  for (const t of pipeline.transforms) {
    if ("assume_tz" in t) {
      if (vt !== "timestamp") {
        throw new Error("assume_tz transform requires a timestamp index");
      }
      if (tzOffsetSeconds !== null) {
        throw new Error("assume_tz transform specified twice");
      }
      tzOffsetSeconds = parseTzOffsetSeconds(t.assume_tz);
    } else if ("parse_timestamp" in t) {
      if (vt !== "timestamp") {
        throw new Error("parse_timestamp transform requires a timestamp index");
      }
      if (format !== null) {
        throw new Error("parse_timestamp transform specified twice");
      }
      format = t.parse_timestamp;
    } else if ("round" in t) {
      if (vt !== "int64") {
        throw new Error("round transform requires an int64 index");
      }
      if (round !== null) {
        throw new Error("round transform specified twice");
      }
      round = t.round;
    }
  }

  return {
    tzOffsetSeconds: tzOffsetSeconds ?? 0,
    format,
    round,
  };
}

function roundTiesEven(f: number): number {
  const floor = Math.floor(f);
  const diff = f - floor;
  if (diff < 0.5) return floor;
  if (diff > 0.5) return floor + 1;
  // Exact halfway: pick even integer
  return floor % 2 === 0 ? floor : floor + 1;
}

function applyRoundMode(f: number, mode: IndexRoundMode): number {
  switch (mode) {
    case "floor":
      return Math.floor(f);
    case "ceil":
      return Math.ceil(f);
    case "nearest":
      return roundTiesEven(f);
  }
}

function isLeapYear(year: number): boolean {
  return (year % 4 === 0 && year % 100 !== 0) || year % 400 === 0;
}

function daysInMonth(year: number, month: number): number {
  switch (month) {
    case 1:
    case 3:
    case 5:
    case 7:
    case 8:
    case 10:
    case 12:
      return 31;
    case 4:
    case 6:
    case 9:
    case 11:
      return 30;
    case 2:
      return isLeapYear(year) ? 29 : 28;
    default:
      return 0;
  }
}

function civilToEpochDays(year: number, month: number, day: number): bigint {
  // Howard Hinnant's proleptic Gregorian algorithm
  const y = BigInt(month <= 2 ? year - 1 : year);
  const era = y >= 0n ? y / 400n : (y - 399n) / 400n;
  const yoe = y - era * 400n; // [0, 399]
  const m = BigInt(month);
  const d = BigInt(day);
  const doy = (153n * (m + (m > 2n ? -3n : 9n)) + 2n) / 5n + d - 1n; // [0, 365]
  const doe = yoe * 365n + yoe / 4n - yoe / 100n + doy; // [0, 146096]
  return era * 146097n + doe - 719468n;
}

function makeTimestamp(
  year: number,
  month: number,
  day: number,
  hour: number,
  minute: number,
  second: number,
  nanos: number,
  tzOffsetSeconds: number,
): IndexValue | null {
  if (month < 1 || month > 12) return null;
  if (day < 1 || day > daysInMonth(year, month)) return null;
  if (hour < 0 || hour > 23) return null;
  if (minute < 0 || minute > 59) return null;
  // Allow leap second (60) which rolls over into the next second (matching chrono/Rust)
  if (second < 0 || second > 60) return null;
  if (nanos < 0 || nanos >= 1_000_000_000) return null;

  const days = civilToEpochDays(year, month, day);
  let secs =
    days * 86400n +
    BigInt(hour * 3600 + minute * 60 + second) -
    BigInt(tzOffsetSeconds);
  if (secs < I64_MIN || secs > I64_MAX) return null;
  return { type: "timestamp", secs, nanos };
}

function parseFractionNanos(fracDigits: string): number {
  const padded = (fracDigits + "000000000").slice(0, 9);
  return Number(padded);
}

function parseRfc3339(s: string): IndexValue | null {
  const m =
    /^(\d{4})-(\d{2})-(\d{2})[Tt ](\d{2}):(\d{2}):(\d{2})(?:\.(\d+))?(?:([Zz])|([+-])(\d{2}):(\d{2}))$/.exec(
      s,
    );
  if (!m) return null;
  const year = Number(m[1]);
  const month = Number(m[2]);
  const day = Number(m[3]);
  const hour = Number(m[4]);
  const minute = Number(m[5]);
  const second = Number(m[6]);
  const nanos = m[7] !== undefined ? parseFractionNanos(m[7]) : 0;
  let offsetSecs = 0;
  if (!m[8]) {
    const sign = m[9] === "+" ? 1 : -1;
    const oh = Number(m[10]);
    const om = Number(m[11]);
    if (oh > 23 || om > 59) return null;
    offsetSecs = sign * (oh * 3600 + om * 60);
  }
  return makeTimestamp(
    year,
    month,
    day,
    hour,
    minute,
    second,
    nanos,
    offsetSecs,
  );
}

function parseDefaultTimestamp(
  s: string,
  tzOffsetSeconds: number,
): IndexValue | null {
  const rfc = parseRfc3339(s);
  if (rfc) return rfc;

  // YYYY-MM-DD as midnight UTC (regardless of assume_tz, matching Rust pipeline.rs:316-319)
  const dateOnly = /^(\d{4})-(\d{2})-(\d{2})$/.exec(s);
  if (dateOnly) {
    return makeTimestamp(
      Number(dateOnly[1]),
      Number(dateOnly[2]),
      Number(dateOnly[3]),
      0,
      0,
      0,
      0,
      0,
    );
  }

  // Naive YYYY-MM-DDTHH:MM:SS[.f] in assume_tz
  const naive =
    /^(\d{4})-(\d{2})-(\d{2})T(\d{2}):(\d{2}):(\d{2})(?:\.(\d+))?$/.exec(s);
  if (!naive) return null;
  const nanos = naive[7] !== undefined ? parseFractionNanos(naive[7]) : 0;
  return makeTimestamp(
    Number(naive[1]),
    Number(naive[2]),
    Number(naive[3]),
    Number(naive[4]),
    Number(naive[5]),
    Number(naive[6]),
    nanos,
    tzOffsetSeconds,
  );
}

const SHORT_MONTHS = [
  "jan",
  "feb",
  "mar",
  "apr",
  "may",
  "jun",
  "jul",
  "aug",
  "sep",
  "oct",
  "nov",
  "dec",
];

const FULL_MONTHS = [
  "january",
  "february",
  "march",
  "april",
  "may",
  "june",
  "july",
  "august",
  "september",
  "october",
  "november",
  "december",
];

/**
 * Chrono-compatible strftime timestamp parser.
 *
 * Matches Chrono 0.4 semantics:
 * - `%f` parses an integer nanosecond count (e.g. `.1` -> 1 ns, NOT 100_000_000 ns)
 * - `%.f`, `%.3f`, `%.6f`, `%.9f` parse optional `.` + decimal fraction of a second
 * - `%3f`, `%6f`, `%9f` parse fixed-width decimal fractions of a second
 * - `%z`, `%:z`, `%::z`, `%:::z` parse `[+-]HHMM` or `[+-]HH:MM` (matching Chrono)
 * - Supports `%F`, `%T`, `%R`, `%Y`, `%y`, `%m`, `%b`/`%h`, `%B`, `%d`, `%j`,
 *   `%H`, `%I`, `%M`, `%S`, `%p`/`%P`, `%s`, `%n`, `%t`, `%%`.
 */
function parseWithStrftime(
  s: string,
  format: string,
  tzOffsetSeconds: number,
): IndexValue | null {
  let fi = 0;
  let si = 0;
  let year: number | null = null;
  let month: number | null = null;
  let day: number | null = null;
  let doy: number | null = null;
  let hour24: number | null = null;
  let hour12: number | null = null;
  let isPm: boolean | null = null;
  let minute: number | null = null;
  let second: number | null = null;
  let nanos = 0;
  let parsedOffset: number | null = null;
  let epochSecs: bigint | null = null;

  const setNum = (cur: number | null, next: number): number | null => {
    if (cur !== null && cur !== next) return null;
    return next;
  };

  const readDigits = (min: number, max: number): string | null => {
    const start = si;
    while (
      si < s.length &&
      si - start < max &&
      s.charCodeAt(si) >= 0x30 &&
      s.charCodeAt(si) <= 0x39
    ) {
      si++;
    }
    if (si - start < min) return null;
    return s.slice(start, si);
  };

  // Chrono parses %z, %:z, %::z, and %:::z identically as [+-]HHMM or [+-]HH:MM.
  const parseOffset = (): boolean => {
    if (si >= s.length || (s[si] !== "+" && s[si] !== "-")) return false;
    const sign = s[si++] === "+" ? 1 : -1;
    const hh = readDigits(2, 2);
    if (!hh) return false;
    if (si < s.length && s[si] === ":") si++;
    const mm = readDigits(2, 2);
    if (!mm) return false;
    const hNum = Number(hh);
    const mNum = Number(mm);
    if (hNum > 23 || mNum > 59) return false;
    const off = sign * (hNum * 3600 + mNum * 60);
    if (parsedOffset !== null && parsedOffset !== off) return false;
    parsedOffset = off;
    return true;
  };

  while (fi < format.length) {
    const ch = format[fi]!;
    if (ch !== "%") {
      if (si >= s.length || s[si] !== ch) return null;
      fi++;
      si++;
      continue;
    }
    const tok = readStrftimeToken(format, fi + 1);
    if (!tok) return null;
    fi = tok.nextPos;
    const spec = tok.spec;

    switch (spec) {
      case "%":
        if (si >= s.length || s[si] !== "%") return null;
        si++;
        break;
      case "n":
      case "t": {
        const wsStart = si;
        while (si < s.length && /\s/.test(s[si]!)) si++;
        if (si === wsStart) return null;
        break;
      }
      case "Y": {
        const d = readDigits(4, 4);
        if (!d) return null;
        year = setNum(year, Number(d));
        if (year === null) return null;
        break;
      }
      case "y": {
        const d = readDigits(2, 2);
        if (!d) return null;
        const y2 = Number(d);
        year = setNum(year, y2 >= 70 ? 1900 + y2 : 2000 + y2);
        if (year === null) return null;
        break;
      }
      case "m": {
        const d = readDigits(2, 2);
        if (!d) return null;
        month = setNum(month, Number(d));
        if (month === null) return null;
        break;
      }
      case "b":
      case "h": {
        const word = s.slice(si, si + 3).toLowerCase();
        const idx = SHORT_MONTHS.indexOf(word);
        if (idx === -1) return null;
        si += 3;
        month = setNum(month, idx + 1);
        if (month === null) return null;
        break;
      }
      case "B": {
        let matchedMonth = -1;
        for (let m = 0; m < FULL_MONTHS.length; m++) {
          const name = FULL_MONTHS[m]!;
          if (s.slice(si, si + name.length).toLowerCase() === name) {
            matchedMonth = m + 1;
            si += name.length;
            break;
          }
        }
        if (matchedMonth === -1) return null;
        month = setNum(month, matchedMonth);
        if (month === null) return null;
        break;
      }
      case "d": {
        const d = readDigits(2, 2);
        if (!d) return null;
        day = setNum(day, Number(d));
        if (day === null) return null;
        break;
      }
      case "j": {
        const d = readDigits(3, 3);
        if (!d) return null;
        doy = setNum(doy, Number(d));
        if (doy === null) return null;
        break;
      }
      case "F": {
        const yStr = readDigits(4, 4);
        if (!yStr || s[si++] !== "-") return null;
        const mStr = readDigits(2, 2);
        if (!mStr || s[si++] !== "-") return null;
        const dStr = readDigits(2, 2);
        if (!dStr) return null;
        year = setNum(year, Number(yStr));
        month = setNum(month, Number(mStr));
        day = setNum(day, Number(dStr));
        if (year === null || month === null || day === null) return null;
        break;
      }
      case "T": {
        const hStr = readDigits(2, 2);
        if (!hStr || s[si++] !== ":") return null;
        const mStr = readDigits(2, 2);
        if (!mStr || s[si++] !== ":") return null;
        const sStr = readDigits(2, 2);
        if (!sStr) return null;
        hour24 = setNum(hour24, Number(hStr));
        minute = setNum(minute, Number(mStr));
        second = setNum(second, Number(sStr));
        if (hour24 === null || minute === null || second === null) return null;
        break;
      }
      case "R": {
        const hStr = readDigits(2, 2);
        if (!hStr || s[si++] !== ":") return null;
        const mStr = readDigits(2, 2);
        if (!mStr) return null;
        hour24 = setNum(hour24, Number(hStr));
        minute = setNum(minute, Number(mStr));
        if (hour24 === null || minute === null) return null;
        break;
      }
      case "H": {
        const d = readDigits(2, 2);
        if (!d) return null;
        hour24 = setNum(hour24, Number(d));
        if (hour24 === null) return null;
        break;
      }
      case "I": {
        const d = readDigits(2, 2);
        if (!d) return null;
        const h12 = Number(d);
        if (h12 < 1 || h12 > 12) return null;
        hour12 = setNum(hour12, h12);
        if (hour12 === null) return null;
        break;
      }
      case "p":
      case "P": {
        const ap = s.slice(si, si + 2).toUpperCase();
        if (ap !== "AM" && ap !== "PM") return null;
        si += 2;
        const nextPm = ap === "PM";
        if (isPm !== null && isPm !== nextPm) return null;
        isPm = nextPm;
        break;
      }
      case "M": {
        const d = readDigits(2, 2);
        if (!d) return null;
        minute = setNum(minute, Number(d));
        if (minute === null) return null;
        break;
      }
      case "S": {
        const d = readDigits(2, 2);
        if (!d) return null;
        second = setNum(second, Number(d));
        if (second === null) return null;
        break;
      }
      case "f": {
        // Chrono `%f`: integer nanosecond count (1..9 digits, NOT right-padded!)
        const d = readDigits(1, 9);
        if (!d) return null;
        nanos = Number(d);
        break;
      }
      case ".f": {
        if (si < s.length && s[si] === ".") {
          si++;
          const d = readDigits(1, 9);
          if (!d) return null;
          nanos = parseFractionNanos(d);
        }
        break;
      }
      case ".3f":
      case ".6f":
      case ".9f": {
        const w = Number(spec[1]);
        if (si < s.length && s[si] === ".") {
          si++;
          const d = readDigits(w, w);
          if (!d) return null;
          nanos = parseFractionNanos(d);
        }
        break;
      }
      case "3f":
      case "6f":
      case "9f": {
        const w = Number(spec[0]);
        const d = readDigits(w, w);
        if (!d) return null;
        nanos = parseFractionNanos(d);
        break;
      }
      case "z":
      case ":z":
      case "::z":
      case ":::z": {
        if (!parseOffset()) return null;
        break;
      }
      case "s": {
        let neg = false;
        if (si < s.length && s[si] === "-") {
          neg = true;
          si++;
        }
        const d = readDigits(1, 19);
        if (!d) return null;
        const v = BigInt(neg ? `-${d}` : d);
        if (v < I64_MIN || v > I64_MAX) return null;
        if (epochSecs !== null && epochSecs !== v) return null;
        epochSecs = v;
        break;
      }
      default:
        return null;
    }
  }

  if (si !== s.length) return null;

  if (epochSecs !== null) {
    // Reject `%s` combined with any calendar/time fields (avoids silent conflicts)
    if (
      year !== null ||
      month !== null ||
      day !== null ||
      doy !== null ||
      hour24 !== null ||
      hour12 !== null ||
      isPm !== null ||
      minute !== null ||
      second !== null
    ) {
      return null;
    }
    return { type: "timestamp", secs: epochSecs, nanos };
  }

  if (year === null) return null;
  if (doy !== null) {
    const maxDoy = isLeapYear(year) ? 366 : 365;
    if (doy < 1 || doy > maxDoy) return null;
    let rem = doy;
    let derivedMonth = 1;
    let derivedDay = 1;
    while (derivedMonth <= 12) {
      const dim = daysInMonth(year, derivedMonth);
      if (rem <= dim) {
        derivedDay = rem;
        break;
      }
      rem -= dim;
      derivedMonth++;
    }
    if (month !== null && month !== derivedMonth) return null;
    if (day !== null && day !== derivedDay) return null;
    month = derivedMonth;
    day = derivedDay;
  }
  if (month === null || day === null) return null;

  let resolvedHour: number | null = hour24;
  if (hour12 !== null) {
    if (isPm === null) return null;
    const hFrom12 = (hour12 % 12) + (isPm ? 12 : 0);
    if (resolvedHour !== null && resolvedHour !== hFrom12) return null;
    resolvedHour = hFrom12;
  }

  // Match chrono: if no hour was provided, default to midnight (00:00:00);
  // if hour was provided, minute must also be provided.
  let h = 0;
  let min = 0;
  let sec = 0;
  if (resolvedHour !== null) {
    if (minute === null) return null;
    h = resolvedHour;
    min = minute;
    sec = second ?? 0;
  }

  return makeTimestamp(
    year,
    month,
    day,
    h,
    min,
    sec,
    nanos,
    parsedOffset ?? tzOffsetSeconds,
  );
}

/**
 * Convert a user-provided query value through the index's value pipeline into an
 * `IndexValue` in the index's value space.
 */
export function convertQueryValue(
  def: BTreeIndexDefinition,
  input: unknown,
): IndexValue {
  const steps = extractPipelineSteps(def.pipeline, def.valueType);
  const converted = convertScalarForQuery(def.valueType, input, steps);
  if (!converted) {
    throw new Error(
      `Query value ${JSON.stringify(typeof input === "bigint" ? input.toString() : input)} does not convert to ${def.valueType} for index "${def.name}"`,
    );
  }
  return converted;
}

function convertScalarForQuery(
  vt: IndexValueType,
  v: unknown,
  steps: PipelineSteps,
): IndexValue | null {
  switch (vt) {
    case "int64": {
      if (typeof v === "bigint") {
        if (v < I64_MIN || v > I64_MAX) return null;
        return { type: "int64", value: v };
      }
      if (typeof v === "number") {
        if (!Number.isFinite(v)) return null;
        const f = steps.round ? applyRoundMode(v, steps.round) : v;
        if (!Number.isInteger(f) || f < -TWO_63 || f >= TWO_63) {
          return null;
        }
        return { type: "int64", value: BigInt(f) };
      }
      if (typeof v === "string") {
        if (!/^-?\d+$/.test(v)) return null;
        const bi = BigInt(v);
        if (bi < I64_MIN || bi > I64_MAX) return null;
        return { type: "int64", value: bi };
      }
      return null;
    }
    case "float64": {
      if (typeof v === "number") {
        return { type: "float64", value: v };
      }
      if (typeof v === "bigint") {
        const f = Number(v);
        if (!Number.isFinite(f) || BigInt(Math.trunc(f)) !== v) return null;
        return { type: "float64", value: f };
      }
      if (typeof v === "string") {
        const trimmed = v.trim();
        if (trimmed.length === 0) return null;
        // Reject "NaN"/"Infinity" strings (matching Rust pipeline.rs:243-245)
        const f = Number(trimmed);
        if (!Number.isFinite(f)) return null;
        return { type: "float64", value: f };
      }
      return null;
    }
    case "timestamp": {
      if (v instanceof Date) {
        const ms = v.getTime();
        if (!Number.isFinite(ms)) return null;
        const secs = BigInt(Math.floor(ms / 1000));
        const remMs = ms - Math.floor(ms / 1000) * 1000;
        return {
          type: "timestamp",
          secs,
          nanos: Math.round(remMs) * 1_000_000,
        };
      }
      if (typeof v === "string") {
        if (steps.format !== null) {
          return (
            parseWithStrftime(v, steps.format, steps.tzOffsetSeconds) ??
            parseRfc3339(v)
          );
        }
        return parseDefaultTimestamp(v, steps.tzOffsetSeconds);
      }
      return null;
    }
    case "bool":
      return typeof v === "boolean" ? { type: "bool", value: v } : null;
    case "string":
      return typeof v === "string" ? { type: "string", value: v } : null;
  }
}
