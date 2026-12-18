#!/usr/bin/env node
/**
 * Sync files from the main icechunk repo via sparse clone.
 *
 * Usage:
 *   node scripts/sync.mjs fixtures                    # sync test fixtures
 *   node scripts/sync.mjs flatbuffers                 # sync FlatBuffer schemas
 *   node scripts/sync.mjs fixtures flatbuffers        # sync both
 *   node scripts/sync.mjs --if-missing fixtures       # only if required files are missing
 *   node scripts/sync.mjs --branch some-branch fixtures
 */
import { execFileSync } from "node:child_process";
import {
  mkdtempSync,
  rmSync,
  mkdirSync,
  cpSync,
  existsSync,
  readdirSync,
  renameSync,
} from "node:fs";
import { join, dirname, basename } from "node:path";
import { tmpdir } from "node:os";
import { fileURLToPath } from "node:url";

const REPO = "https://github.com/earth-mover/icechunk.git";
// Upstream branch holding the current Icechunk 3 v3.fbs until ic3 merges to main.
const V3_SCHEMA_BRANCH = "ic3";

const __dirname = dirname(fileURLToPath(import.meta.url));
const PROJECT_DIR = dirname(__dirname);

const TARGETS = {
  fixtures: {
    sparse: "icechunk-python/tests/data/",
    src: ["icechunk-python", "tests", "data"],
    dest: join(PROJECT_DIR, "tests", "data"),
    requiredFiles: ["test-repo-v1", "test-repo-v2"],
    label: "Fixtures",
  },
  flatbuffers: {
    sparse: "icechunk-format/flatbuffers/",
    src: ["icechunk-format", "flatbuffers"],
    dest: join(PROJECT_DIR, "flatbuffers"),
    requiredFiles: [
      "all.fbs",
      "common.fbs",
      "manifest.fbs",
      "repo.fbs",
      "snapshot.fbs",
      "transaction_log.fbs",
      "v3.fbs",
    ],
    label: "FlatBuffer schemas",
  },
};

function hasRequiredFiles(dir, requiredFiles) {
  if (!existsSync(dir)) return false;
  return requiredFiles.every((f) => existsSync(join(dir, f)));
}

function targetIsComplete(target) {
  return hasRequiredFiles(target.dest, target.requiredFiles);
}

/**
 * Recover from a previously interrupted swap (if `dest` is missing and a
 * complete staged `.new-*` or backup `.old-*` sibling exists) and clean up
 * any remaining stale sibling directories.
 */
function recoverAndCleanupSiblings(target) {
  const { dest, requiredFiles } = target;
  const parent = dirname(dest);
  if (!existsSync(parent)) return;
  const base = basename(dest);
  const newPrefix = `.${base}.new-`;
  const oldPrefix = `.${base}.old-`;
  const entries = readdirSync(parent);

  if (!existsSync(dest)) {
    const newMatch = entries.find(
      (e) =>
        e.startsWith(newPrefix) &&
        hasRequiredFiles(join(parent, e), requiredFiles),
    );
    const oldMatch = entries.find(
      (e) =>
        e.startsWith(oldPrefix) &&
        hasRequiredFiles(join(parent, e), requiredFiles),
    );
    const candidate = newMatch ?? oldMatch;
    if (candidate) {
      renameSync(join(parent, candidate), dest);
    }
  }

  for (const entry of readdirSync(parent)) {
    if (entry.startsWith(newPrefix) || entry.startsWith(oldPrefix)) {
      rmSync(join(parent, entry), { recursive: true, force: true });
    }
  }
}

/**
 * Replace `dest` with `stagedDir` by staging next to `dest` on the same
 * filesystem and swapping via rename with rollback on error.
 */
function replaceDirAtomically(stagedDir, target) {
  const { dest } = target;
  const parent = dirname(dest);
  mkdirSync(parent, { recursive: true });
  recoverAndCleanupSiblings(target);
  const suffix = `${process.pid}-${Date.now()}`;
  const siblingNew = join(parent, `.${basename(dest)}.new-${suffix}`);
  const siblingOld = join(parent, `.${basename(dest)}.old-${suffix}`);

  cpSync(stagedDir, siblingNew, { recursive: true });

  let movedOld = false;
  try {
    if (existsSync(dest)) {
      renameSync(dest, siblingOld);
      movedOld = true;
    }
    renameSync(siblingNew, dest);
  } catch (err) {
    // Roll back to previous directory if replacement failed
    if (movedOld && !existsSync(dest) && existsSync(siblingOld)) {
      try {
        renameSync(siblingOld, dest);
      } catch {
        // Best-effort rollback
      }
    }
    rmSync(siblingNew, { recursive: true, force: true });
    throw err;
  }

  if (movedOld) {
    rmSync(siblingOld, { recursive: true, force: true });
  }
}

// Parse args
let branch = "main";
let ifMissing = false;
const targets = [];

const args = process.argv.slice(2);
for (let i = 0; i < args.length; i++) {
  if (args[i] === "--branch") {
    branch = args[++i];
    if (branch === undefined) {
      console.error("Error: --branch requires an argument");
      process.exit(1);
    }
  } else if (args[i] === "--if-missing") {
    ifMissing = true;
  } else if (TARGETS[args[i]]) {
    targets.push(args[i]);
  } else {
    console.error(`Unknown argument: ${args[i]}`);
    console.error(`Targets: ${Object.keys(TARGETS).join(", ")}`);
    process.exit(1);
  }
}

if (targets.length === 0) {
  console.error(
    "Usage: node scripts/sync.mjs [--if-missing] [--branch <branch>] <fixtures|flatbuffers> ...",
  );
  process.exit(1);
}

// Recover any interrupted swap before checking completeness
for (const t of targets) {
  recoverAndCleanupSiblings(TARGETS[t]);
}

// Filter out targets whose required files already exist when --if-missing is set
const toSync = targets.filter(
  (t) => !(ifMissing && targetIsComplete(TARGETS[t])),
);

if (toSync.length === 0) {
  process.exit(0);
}

function git(args, opts = {}) {
  execFileSync("git", args, { stdio: "inherit", ...opts });
}

const tmp = mkdtempSync(join(tmpdir(), "icechunk-sync-"));
const stageRoot = mkdtempSync(join(tmpdir(), "icechunk-stage-"));

try {
  console.log(`Cloning icechunk repo (sparse, branch=${branch})...`);
  git([
    "clone",
    "--depth",
    "1",
    "--no-checkout",
    "--branch",
    branch,
    REPO,
    tmp,
  ]);
  git(["sparse-checkout", "init", "--no-cone"], { cwd: tmp });
  git(["sparse-checkout", "set", ...toSync.map((t) => TARGETS[t].sparse)], {
    cwd: tmp,
  });
  git(["checkout"], { cwd: tmp });

  // Stage each target completely before touching the project destination
  for (const name of toSync) {
    const t = TARGETS[name];
    const staged = join(stageRoot, name);
    mkdirSync(staged, { recursive: true });
    cpSync(join(tmp, ...t.src), staged, { recursive: true });
  }

  // Until v3.fbs lands on the target branch (e.g., main), fetch it from ic3
  if (
    toSync.includes("flatbuffers") &&
    !existsSync(join(stageRoot, "flatbuffers", "v3.fbs"))
  ) {
    const v3Tmp = mkdtempSync(join(tmpdir(), "icechunk-sync-v3-"));
    try {
      console.log(`Fetching v3.fbs from ${REPO} @ ${V3_SCHEMA_BRANCH}...`);
      git([
        "clone",
        "--depth",
        "1",
        "--no-checkout",
        "--branch",
        V3_SCHEMA_BRANCH,
        REPO,
        v3Tmp,
      ]);
      git(["sparse-checkout", "init", "--no-cone"], { cwd: v3Tmp });
      git(["sparse-checkout", "set", "icechunk-format/flatbuffers/v3.fbs"], {
        cwd: v3Tmp,
      });
      git(["checkout"], { cwd: v3Tmp });
      const srcV3 = join(v3Tmp, "icechunk-format", "flatbuffers", "v3.fbs");
      if (!existsSync(srcV3)) {
        throw new Error(`v3.fbs not found in ${REPO} @ ${V3_SCHEMA_BRANCH}`);
      }
      cpSync(srcV3, join(stageRoot, "flatbuffers", "v3.fbs"));
      console.log(`v3.fbs synced from ${REPO} @ ${V3_SCHEMA_BRANCH}`);
    } finally {
      rmSync(v3Tmp, { recursive: true, force: true });
    }
  }

  // Validate every staged target has all required files before replacing destinations
  for (const name of toSync) {
    const t = TARGETS[name];
    const staged = join(stageRoot, name);
    if (!hasRequiredFiles(staged, t.requiredFiles)) {
      const missing = t.requiredFiles.filter(
        (f) => !existsSync(join(staged, f)),
      );
      throw new Error(
        `Staged ${t.label} missing required file(s): ${missing.join(", ")}`,
      );
    }
  }

  // Atomically replace destinations only after all downloads & validations succeed
  for (const name of toSync) {
    const t = TARGETS[name];
    replaceDirAtomically(join(stageRoot, name), t);
    console.log(`${t.label} synced from ${REPO} @ ${branch}`);
  }
} finally {
  rmSync(tmp, { recursive: true, force: true });
  rmSync(stageRoot, { recursive: true, force: true });
}
