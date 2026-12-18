/**
 * Repository - Entry point for reading icechunk repositories.
 */

import type { Storage, RequestOptions } from "../storage/storage.js";
import {
  NotFoundError,
  StorageError,
  isAbortError,
} from "../storage/storage.js";
import {
  getBranchRefDirPath,
  getBranchRefPath,
  getTagRefDirPath,
  getTagRefPath,
  CONFIG_PATH,
  PATHS,
  REPO_INFO_PATH,
} from "../format/constants.js";
import { decodeObjectId12, encodeObjectId12 } from "../format/object-id.js";
import {
  parseRepo,
  resolveBranch,
  resolveTag,
  listBranchesFromRepo,
  listTagsFromRepo,
  resolveSnapshotParent,
  type ParsedRepo,
  type VirtualChunkContainer,
} from "../format/flatbuffers/repo-parser.js";
import { parseConfigYamlContainers } from "../format/config-yaml.js";
import {
  FileType,
  HEADER_SIZE,
  SpecVersion,
  parseHeader,
} from "../format/header.js";
import { V3PageCache, type ParsedV3RepoInfo } from "../format/v3/index.js";
import {
  V3CreationUnfinishedError,
  loadV3RepoInfo,
  resolveV3SnapshotEntry,
} from "./v3-catalog.js";
import { ReadSession } from "./session.js";

/** Reference data stored in ref.json files */
export interface RefData {
  /** Base32-encoded snapshot ID */
  snapshot: string;
}

/** Options for opening a repository */
export interface RepositoryOptions {
  /** Storage backend to use */
  storage: Storage;
  /** Format version hint to skip auto-detection. 'v1' skips /repo and v3 catalog requests. */
  formatVersion?: "v1" | "v2" | "v3";
  /** Maximum decoded Icechunk 3 tree pages to retain in the shared LRU cache (default: 256). */
  v3PageCacheSize?: number;
}

/** Sentinel error when a v2 `repo` file was replaced by an Icechunk 2 -> 3 upgrade switch. */
class ReplacedV2RepoError extends Error {
  constructor() {
    super("Repository v2 info file was replaced during Icechunk 3 upgrade");
    this.name = "ReplacedV2RepoError";
  }
}

/**
 * Repository provides access to an icechunk repository.
 *
 * Use this class to:
 * - List branches and tags
 * - Checkout a specific version to get a ReadSession
 */
export class Repository {
  private storage: Storage;
  private repoInfo: ParsedRepo | null = null;
  private repoInfoAttempted = false;
  private v1Containers: VirtualChunkContainer[] | null = null;
  private repoInfoV3: ParsedV3RepoInfo | null = null;
  private repoInfoV3Attempted = false;
  private v3PageCache?: V3PageCache;
  private readonly v3PageCacheSize?: number;

  private constructor(storage: Storage, v3PageCacheSize?: number) {
    this.storage = storage;
    this.v3PageCacheSize = v3PageCacheSize;
  }

  private getV3PageCache(): V3PageCache {
    if (!this.v3PageCache) {
      this.v3PageCache = new V3PageCache(this.v3PageCacheSize);
    }
    return this.v3PageCache;
  }

  /**
   * Load and cache the v3 repo info via the Icechunk 3 catalog protocol.
   */
  private async loadRepoInfoV3(
    options?: RequestOptions,
  ): Promise<ParsedV3RepoInfo | null> {
    if (this.repoInfoV3Attempted) {
      return this.repoInfoV3;
    }
    this.repoInfoV3Attempted = true;

    try {
      this.repoInfoV3 = await loadV3RepoInfo(this.storage, options);
      return this.repoInfoV3;
    } catch (error) {
      if (isAbortError(error)) {
        this.repoInfoV3Attempted = false;
      }
      throw error;
    }
  }

  /**
   * Load and cache the v2 repo info file.
   *
   * Uses getObject() directly to avoid race conditions with exists().
   * - NotFoundError => v1 format (no repo file)
   * - ReplacedV2RepoError => repo file has a v3 header from an Icechunk 2->3 upgrade
   * - Any other error => hard error (parse failure, etc.)
   *
   * @param options - Optional request options (signal for cancellation)
   * @returns ParsedRepo if v2 format, null if v1 format
   * @throws Error if repo file exists but fails to parse
   * @throws An error named "AbortError" if the operation was aborted
   */
  private async loadRepoInfo(
    options?: RequestOptions,
  ): Promise<ParsedRepo | null> {
    if (this.repoInfoAttempted) {
      return this.repoInfo;
    }
    this.repoInfoAttempted = true;

    try {
      const data = await this.storage.getObject(REPO_INFO_PATH, undefined, {
        ...options,
        cache: "no-cache",
      });
      if (data.length >= HEADER_SIZE) {
        let header;
        try {
          header = parseHeader(data);
        } catch {
          // Let parseRepo produce the standard error message
        }
        if (
          header &&
          header.specVersion === SpecVersion.V3_0 &&
          header.fileType === FileType.RepoInfo
        ) {
          throw new ReplacedV2RepoError();
        }
      }
      this.repoInfo = parseRepo(data);
      return this.repoInfo;
    } catch (error) {
      // Propagate abort errors
      if (isAbortError(error)) {
        this.repoInfoAttempted = false; // Allow retry
        throw error;
      }
      if (error instanceof ReplacedV2RepoError) {
        throw error;
      }
      // NotFoundError means v1 format (no repo file)
      if (error instanceof NotFoundError) {
        return null;
      }
      // Any other error is fatal
      throw new Error(
        `Failed to parse v2 repo file: ${error instanceof Error ? error.message : error}`,
      );
    }
  }

  /**
   * Load and cache the virtual chunk containers of a v1 repository, which
   * keeps its config in `config.yaml` rather than in a repo file.
   *
   * Best-effort, like the v2 config. A repository that never saved a config
   * has no such file (S3 answers 403 rather than 404 for a missing key of a
   * bucket that cannot be listed), and a file that cannot be parsed declares
   * no containers; chunk locations then resolve as they would without a
   * config. Any other failure also yields no containers but is not cached, so
   * the next checkout asks again.
   *
   * @throws An error named "AbortError" if the operation was aborted
   */
  private async loadV1Containers(
    options?: RequestOptions,
  ): Promise<VirtualChunkContainer[]> {
    if (this.v1Containers) {
      return this.v1Containers;
    }
    let containers: VirtualChunkContainer[] = [];
    let settled = true;
    try {
      const data = await this.storage.getObject(CONFIG_PATH, undefined, {
        ...options,
        cache: "no-cache",
      });
      containers = parseConfigYamlContainers(new TextDecoder().decode(data));
    } catch (error) {
      if (isAbortError(error)) {
        throw error;
      }
      settled =
        error instanceof NotFoundError ||
        (error instanceof StorageError && error.status === 403);
    }
    if (settled) {
      this.v1Containers = containers;
    }
    return containers;
  }

  /**
   * Open an icechunk repository.
   *
   * - Try v3 catalog (`recent` / `catalog/created` + `catalog/roots/`) first
   * - Fall back to v2 `repo` info file (detecting half-switched v2->v3 upgrades)
   * - Fall back to v1 main branch ref
   * - Parse failures are hard errors (matching Rust behavior)
   *
   * @param options - Repository options including storage backend
   * @param requestOptions - Optional request options (signal for cancellation)
   * @returns A Repository instance
   */
  static async open(
    options: RepositoryOptions,
    requestOptions?: RequestOptions,
  ): Promise<Repository> {
    const repo = new Repository(options.storage, options.v3PageCacheSize);

    if (options.formatVersion === "v1") {
      // User asserts v1 format - skip all validation, defer errors to checkout
      repo.repoInfoAttempted = true;
      repo.repoInfoV3Attempted = true;
      return repo;
    }

    if (options.formatVersion === "v3") {
      repo.repoInfoAttempted = true;
      const repoInfoV3 = await repo.loadRepoInfoV3(requestOptions);
      if (repoInfoV3) {
        return repo;
      }
      throw new Error("Repository info not found but v3 format was specified");
    }

    if (options.formatVersion === "v2") {
      repo.repoInfoV3Attempted = true;
      try {
        const repoInfo = await repo.loadRepoInfo(requestOptions);
        if (repoInfo) {
          return repo;
        }
      } catch (error) {
        if (error instanceof ReplacedV2RepoError) {
          throw new Error(
            "Repository has been upgraded to Icechunk 3, but v2 format was specified",
          );
        }
        throw error;
      }
      throw new Error("Repository info not found but v2 format was specified");
    }

    // Auto-detect: probe v3 catalog and v2 `/repo` concurrently so v1/v2 repos
    // never pay an extra round trip waiting for v3 404s, while still preferring
    // v3 when present (matching Rust `fetch_spec_version_labelled`).
    const [v3Res, v2Res] = await Promise.allSettled([
      repo.loadRepoInfoV3(requestOptions),
      repo.loadRepoInfo(requestOptions),
    ]);

    if (v3Res.status === "rejected" && isAbortError(v3Res.reason)) {
      throw v3Res.reason;
    }
    if (v2Res.status === "rejected" && isAbortError(v2Res.reason)) {
      throw v2Res.reason;
    }

    if (v3Res.status === "fulfilled" && v3Res.value) {
      repo.repoInfo = null;
      repo.repoInfoAttempted = true;
      return repo;
    }

    const v3DiscoveryError: unknown =
      v3Res.status === "rejected" ? v3Res.reason : null;

    if (v2Res.status === "fulfilled") {
      if (v2Res.value) {
        return repo; // v2 format - repo file exists and parsed successfully
      }
    } else {
      const error = v2Res.reason;
      if (error instanceof ReplacedV2RepoError) {
        // The switch of an Icechunk 2 -> 3 upgrade replaced `repo` and writes
        // the first v3 root right after: re-check v3 once before declaring the
        // upgrade half-switched.
        repo.repoInfoV3Attempted = false;
        try {
          const retryV3 = await repo.loadRepoInfoV3(requestOptions);
          if (retryV3) {
            return repo;
          }
        } catch (retryErr) {
          if (!(retryErr instanceof V3CreationUnfinishedError)) {
            throw retryErr;
          }
        }
        throw new Error(
          "An upgrade of this repository to Icechunk 3 stopped half way",
        );
      }
      throw error;
    }

    // Auto-detect: check for main branch (v1 format)
    const mainBranchDir = getBranchRefDirPath("main");
    const mainExists = await repo.hasAnyRefFile(
      mainBranchDir,
      getBranchRefPath("main"),
      requestOptions,
    );
    if (mainExists) {
      return repo;
    }

    if (v3DiscoveryError !== null) {
      throw v3DiscoveryError;
    }

    throw new Error(
      "Not a valid icechunk repository: neither repo info file nor main branch found",
    );
  }

  /**
   * Check if any ref file exists in a directory.
   * Ref files are .json files that are not .deleted files.
   *
   * @param dirPrefix - Directory prefix to check
   * @param legacyPath - Optional legacy ref.json path to check if listing fails
   * @param options - Optional request options (signal for cancellation)
   */
  private async hasAnyRefFile(
    dirPrefix: string,
    legacyPath?: string,
    options?: RequestOptions,
  ): Promise<boolean> {
    try {
      for await (const path of this.storage.listPrefix(dirPrefix)) {
        if (path.endsWith(".json") && !path.endsWith(".deleted")) {
          return true;
        }
      }
    } catch (error) {
      // Propagate abort errors
      if (isAbortError(error)) {
        throw error;
      }
      // Listing not supported - try legacy path only
      if (legacyPath) {
        return await this.storage.exists(legacyPath, options);
      }
    }
    return false;
  }

  /**
   * Find the latest non-deleted ref file in a directory.
   * When storage supports listPrefix(), refs may use versioned filenames
   * (e.g., AAAAAAAA.json) for optimistic concurrency control. The latest
   * version has the highest filename. Deletion tombstones are checked.
   *
   * When listing is not supported (e.g., HTTP storage), only the legacy
   * ref.json path is returned (caller must handle NotFoundError on read).
   *
   * @param dirPrefix - Directory prefix to search
   * @param legacyPath - Optional legacy ref.json path to try if listing fails
   */
  private async findLatestRefFile(
    dirPrefix: string,
    legacyPath?: string,
  ): Promise<string | null> {
    const jsonFiles: string[] = [];
    const deletedFiles = new Set<string>();

    try {
      for await (const path of this.storage.listPrefix(dirPrefix)) {
        if (path.endsWith(".deleted")) {
          // Track deletion tombstones (e.g., "ABC.json.deleted" -> "ABC.json")
          deletedFiles.add(path.slice(0, -".deleted".length));
        } else if (path.endsWith(".json")) {
          jsonFiles.push(path);
        }
      }
    } catch (error) {
      // Propagate abort errors
      if (isAbortError(error)) {
        throw error;
      }
      // Listing not supported - return legacy path without checking exists.
      // Caller will handle NotFoundError when reading.
      return legacyPath || null;
    }

    if (jsonFiles.length === 0) {
      return null;
    }

    // Sort lexicographically and find the latest non-deleted version
    jsonFiles.sort();

    // Start from the latest and find the first non-deleted file
    for (let i = jsonFiles.length - 1; i >= 0; i--) {
      if (!deletedFiles.has(jsonFiles[i])) {
        return jsonFiles[i];
      }
    }

    // All versions are deleted
    return null;
  }

  /**
   * List all branches in the repository.
   *
   * Unlike tags, branches in icechunk v1 have no tombstone mechanism —
   * deletion removes the ref file outright. A branch is present iff it has
   * at least one ref file in its directory.
   *
   * @returns Array of branch names
   */
  async listBranches(): Promise<string[]> {
    // Try v3 format first
    const repoInfoV3 = await this.loadRepoInfoV3();
    if (repoInfoV3) {
      return [...repoInfoV3.branches.keys()];
    }

    // Try v2 format next
    const repoInfo = await this.loadRepoInfo();
    if (repoInfo) {
      return listBranchesFromRepo(repoInfo);
    }

    // V1 fallback - file-based lookup
    const branches = new Set<string>();

    try {
      for await (const path of this.storage.listPrefix(
        `${PATHS.REFS}/branch.`,
      )) {
        // Match ref files like "refs/branch.main/ref.json" (ignore tombstones
        // for defensiveness — Rust never writes them for branches).
        const match = path.match(/^refs\/branch\.(.+)\/([^/]+\.json)$/);
        if (match) {
          branches.add(match[1]);
        }
      }
    } catch (error) {
      if (isAbortError(error)) {
        throw error;
      }
      throw new Error("Cannot list branches: storage does not support listing");
    }

    return [...branches];
  }

  /**
   * List all tags in the repository.
   *
   * Tags with deletion tombstones on their latest ref file are excluded.
   *
   * @returns Array of tag names
   */
  async listTags(): Promise<string[]> {
    // Try v3 format first
    const repoInfoV3 = await this.loadRepoInfoV3();
    if (repoInfoV3) {
      return [...repoInfoV3.tags.keys()];
    }

    // Try v2 format next
    const repoInfo = await this.loadRepoInfo();
    if (repoInfo) {
      return listTagsFromRepo(repoInfo);
    }

    // V1 fallback - file-based lookup
    // Track files per tag: tag name -> { jsonFiles, deletedFiles }
    const tagFiles = new Map<
      string,
      { jsonFiles: string[]; deletedFiles: Set<string> }
    >();

    try {
      for await (const path of this.storage.listPrefix(`${PATHS.REFS}/tag.`)) {
        // Extract tag name from paths like:
        // - "refs/tag.v1.0/ZZZZZZZZ.json" (versioned)
        // - "refs/tag.v1.0/ref.json" (legacy)
        // - "refs/tag.v1.0/ZZZZZZZZ.json.deleted" (deletion tombstone)
        const jsonMatch = path.match(/^refs\/tag\.(.+)\/([^/]+\.json)$/);
        const deletedMatch = path.match(
          /^refs\/tag\.(.+)\/([^/]+\.json)\.deleted$/,
        );

        if (deletedMatch) {
          const tagName = deletedMatch[1];
          const refFile = `refs/tag.${tagName}/${deletedMatch[2]}`;
          if (!tagFiles.has(tagName)) {
            tagFiles.set(tagName, { jsonFiles: [], deletedFiles: new Set() });
          }
          tagFiles.get(tagName)!.deletedFiles.add(refFile);
        } else if (jsonMatch) {
          const tagName = jsonMatch[1];
          if (!tagFiles.has(tagName)) {
            tagFiles.set(tagName, { jsonFiles: [], deletedFiles: new Set() });
          }
          tagFiles.get(tagName)!.jsonFiles.push(path);
        }
      }
    } catch (error) {
      if (isAbortError(error)) {
        throw error;
      }
      throw new Error("Cannot list tags: storage does not support listing");
    }

    // Filter to only include tags where latest ref is not deleted
    const result: string[] = [];
    for (const [tagName, { jsonFiles, deletedFiles }] of tagFiles) {
      if (jsonFiles.length === 0) continue;

      // Sort to find latest
      jsonFiles.sort();
      const latestRef = jsonFiles[jsonFiles.length - 1];

      // Include only if latest ref is not deleted
      if (!deletedFiles.has(latestRef)) {
        result.push(tagName);
      }
    }

    return result;
  }

  /**
   * Checkout a branch to get a read session.
   *
   * @param name - Branch name
   * @param options - Optional request options (signal for cancellation)
   * @returns Read session at the branch's current snapshot
   */
  async checkoutBranch(
    name: string,
    options?: RequestOptions,
  ): Promise<ReadSession> {
    // Try v3 format first
    const repoInfoV3 = await this.loadRepoInfoV3(options);
    if (repoInfoV3) {
      const snapshotId = repoInfoV3.branches.get(name);
      if (!snapshotId) {
        throw new Error(`Branch not found: ${name}`);
      }
      return ReadSession.open(this.storage, snapshotId, {
        ...options,
        specVersion: SpecVersion.V3_0,
        virtualChunkContainers: repoInfoV3.virtualChunkContainers,
        v3PageCache: this.getV3PageCache(),
      });
    }

    // Try v2 format next
    const repoInfo = await this.loadRepoInfo(options);
    if (repoInfo) {
      const snapshotId = resolveBranch(repoInfo, name);
      if (!snapshotId) {
        throw new Error(`Branch not found: ${name}`);
      }
      return ReadSession.open(this.storage, snapshotId, {
        ...options,
        specVersion: SpecVersion.V2_0,
        virtualChunkContainers: repoInfo.virtualChunkContainers,
      });
    }

    // V1 fallback - file-based lookup, alongside the read of config.yaml
    const resolveSnapshotId = async (): Promise<Uint8Array> => {
      const refDirPath = getBranchRefDirPath(name);
      const refPath = await this.findLatestRefFile(
        refDirPath,
        getBranchRefPath(name),
      );
      if (!refPath) {
        throw new Error(`Reference not found: ${refDirPath}`);
      }
      return this.readSnapshotIdFromRef(refPath, options);
    };
    const [snapshotId, virtualChunkContainers] = await Promise.all([
      resolveSnapshotId(),
      this.loadV1Containers(options),
    ]);
    return ReadSession.open(this.storage, snapshotId, {
      ...options,
      specVersion: SpecVersion.V1_0,
      virtualChunkContainers,
    });
  }

  /**
   * Checkout a tag to get a read session.
   *
   * @param name - Tag name
   * @param options - Optional request options (signal for cancellation)
   * @returns Read session at the tag's snapshot
   */
  async checkoutTag(
    name: string,
    options?: RequestOptions,
  ): Promise<ReadSession> {
    // Try v3 format first
    const repoInfoV3 = await this.loadRepoInfoV3(options);
    if (repoInfoV3) {
      const snapshotId = repoInfoV3.tags.get(name);
      if (!snapshotId) {
        throw new Error(`Tag not found: ${name}`);
      }
      return ReadSession.open(this.storage, snapshotId, {
        ...options,
        specVersion: SpecVersion.V3_0,
        virtualChunkContainers: repoInfoV3.virtualChunkContainers,
        v3PageCache: this.getV3PageCache(),
      });
    }

    // Try v2 format next
    const repoInfo = await this.loadRepoInfo(options);
    if (repoInfo) {
      const snapshotId = resolveTag(repoInfo, name);
      if (!snapshotId) {
        throw new Error(`Tag not found: ${name}`);
      }
      return ReadSession.open(this.storage, snapshotId, {
        ...options,
        specVersion: SpecVersion.V2_0,
        virtualChunkContainers: repoInfo.virtualChunkContainers,
      });
    }

    // V1 fallback - file-based lookup, alongside the read of config.yaml
    const resolveSnapshotId = async (): Promise<Uint8Array> => {
      const refDirPath = getTagRefDirPath(name);
      const legacyPath = getTagRefPath(name);
      const refPath = await this.findLatestRefFile(refDirPath, legacyPath);
      if (!refPath) {
        throw new Error(`Reference not found: ${refDirPath}`);
      }

      // Check for tombstone only in no-list fallback path (list-capable storage
      // already handles tombstones in findLatestRefFile). Matches Rust behavior.
      if (
        refPath === legacyPath &&
        (await this.storage.exists(`${refPath}.deleted`, options))
      ) {
        throw new Error(`Tag not found: ${name}`);
      }

      return this.readSnapshotIdFromRef(refPath, options);
    };
    const [snapshotId, virtualChunkContainers] = await Promise.all([
      resolveSnapshotId(),
      this.loadV1Containers(options),
    ]);
    return ReadSession.open(this.storage, snapshotId, {
      ...options,
      specVersion: SpecVersion.V1_0,
      virtualChunkContainers,
    });
  }

  /**
   * Checkout a specific snapshot by ID.
   *
   * @param snapshotId - Snapshot ID (12 bytes or Base32 string)
   * @param options - Optional request options (signal for cancellation)
   * @returns Read session at the specified snapshot
   */
  async checkoutSnapshot(
    snapshotId: Uint8Array | string,
    options?: RequestOptions,
  ): Promise<ReadSession> {
    const id =
      typeof snapshotId === "string"
        ? decodeObjectId12(snapshotId)
        : snapshotId;
    // Sessions get VCC resolution from the repo file (v3/v2) or, when there is
    // none, from config.yaml (v1).
    const repoInfoV3 = await this.loadRepoInfoV3(options);
    if (repoInfoV3) {
      return ReadSession.open(this.storage, id, {
        ...options,
        specVersion: SpecVersion.V3_0,
        virtualChunkContainers: repoInfoV3.virtualChunkContainers,
        v3PageCache: this.getV3PageCache(),
      });
    }
    const repoInfo = await this.loadRepoInfo(options);
    return ReadSession.open(this.storage, id, {
      ...options,
      specVersion: repoInfo ? SpecVersion.V2_0 : SpecVersion.V1_0,
      virtualChunkContainers: repoInfo
        ? repoInfo.virtualChunkContainers
        : await this.loadV1Containers(options),
    });
  }

  /**
   * Walk the snapshot history chain starting from the given session.
   *
   * Yields `{ id, message, flushedAt, metadata }` for each snapshot,
   * walking from the current snapshot back to the root.
   *
   * @param session - Read session to start from
   * @param options - Optional request options (signal for cancellation)
   */
  async *walkHistory(
    session: ReadSession,
    options?: RequestOptions,
  ): AsyncGenerator<{
    id: string;
    message: string;
    flushedAt: Date;
    metadata: Record<string, unknown>;
  }> {
    if (session.getSpecVersion() === SpecVersion.V3_0) {
      const repoInfoV3 = await this.loadRepoInfoV3(options);
      if (!repoInfoV3) {
        throw new Error("Repository v3 info not available for history walk");
      }
      let currentId: Uint8Array | null = session.getSnapshotId();
      const seen = new Set<string>();
      let prevGeneration: bigint | null = null;

      while (currentId) {
        options?.signal?.throwIfAborted();
        const idStr = encodeObjectId12(currentId);
        if (seen.has(idStr)) {
          throw new Error(`Cycle in snapshot history at ${idStr}`);
        }
        seen.add(idStr);

        const entry = await resolveV3SnapshotEntry(
          this.storage,
          this.getV3PageCache(),
          repoInfoV3,
          currentId,
          options,
        );
        if (entry === undefined) {
          throw new Error(`Snapshot ${idStr} not found in repo info`);
        }
        if (prevGeneration !== null && entry.generation >= prevGeneration) {
          throw new Error(
            `Malformed v3 snapshot history: generation ${entry.generation} at ${idStr} is not less than child generation ${prevGeneration}`,
          );
        }
        prevGeneration = entry.generation;

        yield {
          id: idStr,
          message: entry.message,
          flushedAt: new Date(Number(entry.flushedAt / 1000n)),
          metadata: entry.metadata,
        };

        currentId = entry.parentId;
      }
      return;
    }

    let current: ReadSession | null = session;
    const seen = new Set<string>();

    while (current) {
      const id = encodeObjectId12(current.getSnapshotId());
      if (seen.has(id)) {
        throw new Error(`Cycle in snapshot history at ${id}`);
      }
      seen.add(id);

      yield {
        id,
        message: current.getMessage(),
        flushedAt: current.getFlushedAt(),
        metadata: current.getSnapshotMetadata(),
      };

      const parentId =
        current.getParentSnapshotId() ??
        (await this.resolveParentFromRepoInfo(current, options));
      if (!parentId) break;

      current = await this.checkoutSnapshot(parentId, options);
    }
  }

  /** v2 repos record authoritative ancestry in the repo info. */
  private async resolveParentFromRepoInfo(
    session: ReadSession,
    options?: RequestOptions,
  ): Promise<Uint8Array | null> {
    const repoInfo = await this.loadRepoInfo(options);
    if (!repoInfo) return null;

    const snapshotId = session.getSnapshotId();
    const parent = resolveSnapshotParent(repoInfo, snapshotId);
    if (parent === undefined) {
      throw new Error(
        `Snapshot ${encodeObjectId12(snapshotId)} not found in repo info`,
      );
    }
    return parent;
  }

  /**
   * Get the storage backend.
   */
  getStorage(): Storage {
    return this.storage;
  }

  /** Read and parse a ref file */
  private async readRef(
    path: string,
    options?: RequestOptions,
  ): Promise<RefData> {
    const data = await this.storage.getObject(path, undefined, {
      ...options,
      cache: "no-cache",
    });
    const json = new TextDecoder().decode(data);
    return JSON.parse(json) as RefData;
  }

  /** Read snapshot ID from a ref file */
  private async readSnapshotIdFromRef(
    path: string,
    options?: RequestOptions,
  ): Promise<Uint8Array> {
    try {
      const ref = await this.readRef(path, options);
      return decodeObjectId12(ref.snapshot);
    } catch (error) {
      if (error instanceof NotFoundError) {
        throw new Error(`Reference not found: ${path}`);
      }
      throw error;
    }
  }
}
