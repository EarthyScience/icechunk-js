/**
 * Icechunk 3 catalog protocol (read-only) and snapshot ancestry lookups
 * (`icechunk/src/ic3/catalog/store.rs` and `snapshots.rs`).
 */

import {
  V3_CATALOG_CREATED_PATH,
  V3_RECENT_PATH,
} from "../format/constants.js";
import {
  V3_CATALOG_SNAPSHOTS_TREE_SPEC,
  V3PageCache,
  bytesEqual,
  catalogRootPath,
  decodeV3SnapshotEntry,
  findInV3Tree,
  parseCatalogCreated,
  parseV3RepoInfo,
  type ParsedV3RepoInfo,
  type V3SnapshotEntry,
} from "../format/v3/index.js";
import {
  NotFoundError,
  StorageError,
  isAbortError,
  type RequestOptions,
  type Storage,
} from "../storage/storage.js";

const FIRST_PROBES = 2;
const MAX_PROBES = 32;

/** Error thrown when `catalog/created` exists without a first root. */
export class V3CreationUnfinishedError extends Error {
  constructor() {
    super("The repository's creation did not finish");
    this.name = "V3CreationUnfinishedError";
  }
}

function isMissingOrDenied(err: unknown): boolean {
  if (err instanceof NotFoundError) return true;
  if (err instanceof StorageError && err.status === 403) return true;
  return false;
}

/**
 * Fetch the latest Icechunk 3 `RepoInfo` using the read-only catalog protocol:
 * 1. Read `recent` and `catalog/created` in parallel (no-cache).
 * 2. Probe forward from `recent.version + 1` (or `catalog/created.n`) in
 *    doubling batches up to the first missing root or token fork.
 *
 * Returns `null` if neither `recent` nor `catalog/created` exists (not a v3 repo).
 * Throws `V3CreationUnfinishedError` if `catalog/created` exists with no first root.
 */
export async function loadV3RepoInfo(
  storage: Storage,
  options?: RequestOptions,
): Promise<ParsedV3RepoInfo | null> {
  const noCacheOpts: RequestOptions = { ...options, cache: "no-cache" };

  type FetchOutcome =
    | { ok: true; data: Uint8Array }
    | { ok: false; missing: boolean; error: unknown };

  const fetchOptional = async (path: string): Promise<FetchOutcome> => {
    try {
      const data = await storage.getObject(path, undefined, noCacheOpts);
      return { ok: true, data };
    } catch (error) {
      if (isAbortError(error)) throw error;
      return { ok: false, missing: error instanceof NotFoundError, error };
    }
  };

  const [recentRes, createdRes] = await Promise.all([
    fetchOptional(V3_RECENT_PATH),
    fetchOptional(V3_CATALOG_CREATED_PATH),
  ]);

  let current: ParsedV3RepoInfo | null = null;
  let next: bigint | null = null;
  let belowToken: Uint8Array | null = null;

  // `recent` is a best-effort hint: ignore a torn/malformed `recent` and fall
  // back to `catalog/created`, matching Rust `fetch_recent`.
  if (recentRes.ok) {
    try {
      const recent = parseV3RepoInfo(recentRes.data);
      if (recent.version !== null) {
        current = recent;
        next = recent.version + 1n;
        belowToken = recent.token;
      }
    } catch {
      // Torn or malformed `recent` — fall back to `catalog/created`
    }
  }

  if (next === null) {
    if (createdRes.ok) {
      const created = parseCatalogCreated(createdRes.data);
      next = created.n;
      belowToken = created.token;
    } else if (createdRes.missing) {
      // Neither `recent` nor `catalog/created` exists.
      // If `recent` failed with a non-404/non-403 error, surface it.
      if (!recentRes.ok && !isMissingOrDenied(recentRes.error)) {
        throw recentRes.error;
      }
      return null;
    } else {
      // S3/GCS without list permission answer missing keys with 403.
      // When both are 403/missing, let auto-detection check v2/v1 before failing.
      if (
        isMissingOrDenied(createdRes.error) &&
        !recentRes.ok &&
        isMissingOrDenied(recentRes.error)
      ) {
        return null;
      }
      throw createdRes.error;
    }
  }

  // Probe forward from `next` in doubling batches, verifying the `baseToken` chain.
  let batch = FIRST_PROBES;
  const maxU64 = 0xffffffffffffffffn;

  probeLoop: while (next !== null && next <= maxU64) {
    const targets: bigint[] = [];
    for (let i = 0; i < batch; i++) {
      const n = next + BigInt(i);
      if (n > maxU64) break;
      targets.push(n);
    }

    const results = await Promise.all(
      targets.map(async (n) => {
        try {
          const data = await storage.getObject(
            catalogRootPath(n),
            undefined,
            noCacheOpts,
          );
          return { n, status: "present" as const, data };
        } catch (error) {
          if (isAbortError(error)) throw error;
          if (isMissingOrDenied(error)) {
            return { n, status: "missing" as const };
          }
          return { n, status: "error" as const, error };
        }
      }),
    );

    for (const res of results) {
      if (res.status === "missing") {
        break probeLoop;
      }
      if (res.status === "error") {
        throw res.error;
      }

      const root = parseV3RepoInfo(res.data);
      if (root.version !== res.n) {
        throw new Error(
          `Malformed v3 catalog root ${catalogRootPath(res.n)}: holds version ${root.version}`,
        );
      }

      // A root not built on the previous root's token: readers stop below it
      // (matching Rust `Confirmer::Reader` fork handling).
      if (belowToken !== null && !bytesEqual(root.baseToken, belowToken)) {
        break probeLoop;
      }

      current = root;
      belowToken = root.token;
      next = res.n < maxU64 ? res.n + 1n : null;
    }

    batch = Math.min(batch * 2, MAX_PROBES);
  }

  if (current === null) {
    throw new V3CreationUnfinishedError();
  }

  return current;
}

/**
 * Resolve a snapshot's authoritative catalog entry from a v3 RepoInfo:
 * checks the inline `snapshots` RecordLeaf first, then the `snapshotTree`
 * under `catalog/snapshots/`.
 *
 * Returns `undefined` if the snapshot is absent from the repo info.
 */
export async function resolveV3SnapshotEntry(
  storage: Storage,
  pageCache: V3PageCache,
  repoInfo: ParsedV3RepoInfo,
  snapshotId: Uint8Array,
  options?: RequestOptions,
): Promise<V3SnapshotEntry | undefined> {
  const inlineIdx = repoInfo.snapshots.keys.find(snapshotId);
  if (inlineIdx !== null) {
    return decodeV3SnapshotEntry(repoInfo.snapshots.recordValue(inlineIdx));
  }

  const treeHit = await findInV3Tree(
    storage,
    pageCache,
    repoInfo.snapshotTree,
    V3_CATALOG_SNAPSHOTS_TREE_SPEC,
    snapshotId,
    options,
  );
  if (treeHit) {
    return decodeV3SnapshotEntry(treeHit.leaf.recordValue(treeHit.index));
  }

  return undefined;
}

/**
 * Resolve a snapshot's authoritative parent ID from a v3 RepoInfo.
 *
 * Returns:
 * - `Uint8Array`: parent snapshot ID (12 bytes)
 * - `null`: root snapshot (no parent)
 * - `undefined`: snapshot is absent from the repo info
 */
export async function resolveV3SnapshotParent(
  storage: Storage,
  pageCache: V3PageCache,
  repoInfo: ParsedV3RepoInfo,
  snapshotId: Uint8Array,
  options?: RequestOptions,
): Promise<Uint8Array | null | undefined> {
  const entry = await resolveV3SnapshotEntry(
    storage,
    pageCache,
    repoInfo,
    snapshotId,
    options,
  );
  return entry === undefined ? undefined : entry.parentId;
}
