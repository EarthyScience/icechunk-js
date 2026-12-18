/**
 * Icechunk format constants.
 */

/** Storage path constants */
export const PATHS = {
  /** Refs directory */
  REFS: "refs",

  /** Snapshots directory */
  SNAPSHOTS: "snapshots",

  /** Manifests directory */
  MANIFESTS: "manifests",

  /** Chunks directory */
  CHUNKS: "chunks",

  /** Transaction logs directory */
  TRANSACTIONS: "transactions",

  /** V3 node tree pages directory */
  NODES: "nodes",

  /** V3 chunk-refs tree pages directory */
  CHUNK_REFS: "chunk-refs",

  /** V3 index base tree pages directory */
  INDEX_BASE: "indexes/base",

  /** V3 index delta tree pages directory */
  INDEX_DELTA: "indexes/delta",

  /** V3 catalog roots directory */
  CATALOG_ROOTS: "catalog/roots",

  /** V3 catalog snapshots tree pages directory */
  CATALOG_SNAPSHOTS: "catalog/snapshots",

  /** V3 catalog ops tree pages directory */
  CATALOG_OPS: "catalog/ops",
} as const;

/** Repository info file path (v2 format) */
export const REPO_INFO_PATH = "repo";

/** Repository config file path (v1 format; v2/v3 keep the config in the repo file) */
export const CONFIG_PATH = "config.yaml";

/** V3 recent repo info hint file path */
export const V3_RECENT_PATH = "recent";

/** V3 catalog creation reservation file path */
export const V3_CATALOG_CREATED_PATH = "catalog/created";

/**
 * Get the storage path prefix for a branch ref directory.
 *
 * When storage supports listPrefix(), refs may use versioned filenames
 * (e.g., AAAAAAAA.json) for optimistic concurrency control. When listing
 * is not supported (e.g., HTTP storage), only the legacy ref.json path
 * is checked.
 *
 * @param name - Branch name
 * @returns Path to the branch ref directory (with trailing slash)
 */
export function getBranchRefDirPath(name: string): string {
  return `${PATHS.REFS}/branch.${name}/`;
}

/**
 * Get the storage path prefix for a tag ref directory.
 *
 * When storage supports listPrefix(), refs may use versioned filenames.
 * When listing is not supported (e.g., HTTP storage), only the legacy
 * ref.json path is checked.
 *
 * @param name - Tag name
 * @returns Path to the tag ref directory (with trailing slash)
 */
export function getTagRefDirPath(name: string): string {
  return `${PATHS.REFS}/tag.${name}/`;
}

/**
 * Default ref file name for legacy compatibility.
 * When storage supports listPrefix(), refs may use versioned filenames
 * for optimistic concurrency control. When listing is not supported,
 * this legacy filename is used as the fallback.
 */
export const REF_FILE_NAME = "ref.json";

/**
 * Get the storage path for a branch ref file (legacy format).
 * Note: In production, refs use versioned filenames. Use getBranchRefDirPath
 * and findLatestRefFile for reading refs.
 *
 * @param name - Branch name
 * @returns Path to the branch ref file (legacy format)
 */
export function getBranchRefPath(name: string): string {
  return `${PATHS.REFS}/branch.${name}/${REF_FILE_NAME}`;
}

/**
 * Get the storage path for a tag ref file (legacy format).
 * Note: In production, refs use versioned filenames. Use getTagRefDirPath
 * and findLatestRefFile for reading refs.
 *
 * @param name - Tag name
 * @returns Path to the tag ref file (legacy format)
 */
export function getTagRefPath(name: string): string {
  return `${PATHS.REFS}/tag.${name}/${REF_FILE_NAME}`;
}

/**
 * Get the storage path for a snapshot.
 *
 * @param id - Snapshot ID as Base32 string
 * @returns Path to the snapshot file
 */
export function getSnapshotPath(id: string): string {
  return `${PATHS.SNAPSHOTS}/${id}`;
}

/**
 * Get the storage path for a manifest.
 *
 * @param id - Manifest ID as Base32 string
 * @returns Path to the manifest file
 */
export function getManifestPath(id: string): string {
  return `${PATHS.MANIFESTS}/${id}`;
}

/**
 * Get the storage path for a chunk.
 *
 * @param id - Chunk ID as Base32 string
 * @returns Path to the chunk file
 */
export function getChunkPath(id: string): string {
  return `${PATHS.CHUNKS}/${id}`;
}

/**
 * Get the storage path for a transaction log.
 *
 * @param id - Snapshot ID as Base32 string
 * @returns Path to the transaction log file
 */
export function getTransactionLogPath(id: string): string {
  return `${PATHS.TRANSACTIONS}/${id}`;
}
