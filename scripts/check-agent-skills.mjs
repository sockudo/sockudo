#!/usr/bin/env node
// Verify the vendored agent skills under .agents/skills against skills-lock.json.
//
// Skills are prose: no compiler reads them, so a hand-edited copy or an upstream
// that moved underneath the lock goes unnoticed until an agent acts on stale
// guidance. This re-restores every skill that carries a commit pin from that exact
// commit and fails on any difference in vendored files. Top-level evals/ fixtures
// are upstream test material, not runtime guidance, and are excluded. Entries
// without a commit pin predate commit pinning (see the skills CLI changelog);
// they are reported and skipped.
//
// Usage: node scripts/check-agent-skills.mjs
// Requires Git, tar, and network access to fetch the pinned commits.

import { execFileSync } from "node:child_process";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { fileURLToPath } from "node:url";

const ROOT = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
// Keep in step with the lockfile version the repo is on.
const SKILLS_CLI = "skills@1.11.0";
const SKILLS_DIR = path.join(ROOT, ".agents", "skills");
const AGENT_LINK_DIR = path.join(ROOT, ".claude", "skills");
const LOCK_PATH = path.join(ROOT, "skills-lock.json");
// Ignore upstream eval fixtures in the reference and reject them locally.
const NON_VENDORED_ROOT_ENTRIES = new Set(["evals"]);

const problems = [];

function fail(message) {
  problems.push(message);
}

function readLock() {
  if (!fs.existsSync(LOCK_PATH)) {
    throw new Error(`missing ${path.relative(ROOT, LOCK_PATH)}`);
  }
  const lock = JSON.parse(fs.readFileSync(LOCK_PATH, "utf8"));
  if (!lock.skills || typeof lock.skills !== "object") {
    throw new Error("skills-lock.json has no skills object");
  }
  return lock;
}

// Every locked skill must be a vendored directory, and every vendored entry must be locked.
export function checkSets(lock, { skillsDir = SKILLS_DIR } = {}) {
  const problems = [];
  const fail = (message) => problems.push(message);
  const locked = new Set(Object.keys(lock.skills));
  const entries = fs.existsSync(skillsDir)
    ? fs.readdirSync(skillsDir, { withFileTypes: true })
    : [];
  const vendored = new Set();

  for (const entry of entries) {
    if (entry.isSymbolicLink()) {
      fail(`${entry.name}: .agents/skills/${entry.name} must be a directory, not a symbolic link`);
    } else if (entry.isDirectory()) {
      vendored.add(entry.name);
    } else {
      fail(`${entry.name}: .agents/skills/${entry.name} must be a directory`);
    }
  }

  for (const name of locked) {
    if (!vendored.has(name)) fail(`${name}: locked but not present in .agents/skills`);
  }
  for (const name of vendored) {
    if (!locked.has(name)) fail(`${name}: present in .agents/skills but missing from skills-lock.json`);
  }

  for (const name of locked) {
    if (!vendored.has(name)) continue;
    if (!fs.existsSync(path.join(skillsDir, name, "SKILL.md"))) {
      fail(`${name}: .agents/skills/${name}/SKILL.md is missing`);
    }
  }
  return problems;
}

// A vendored tree must match its pinned commit in contents and file metadata.
// Top-level evals/ is excluded from the reference and forbidden in the copy.
export function compareTrees(expectedRoot, actualRoot, name) {
  const problems = [];
  const fail = (message) => problems.push(message);

  function fileType(stats) {
    if (stats.isDirectory()) return "directory";
    if (stats.isFile()) return "file";
    if (stats.isSymbolicLink()) return "symlink";
    return "other";
  }

  const walk = (root, { skipExcluded = false } = {}) => {
    const found = new Map();
    const visit = (dir) => {
      for (const entry of fs.readdirSync(dir)) {
        const full = path.join(dir, entry);
        const rel = path.relative(root, full).split(path.sep).join("/");
        if (!rel.includes("/") && NON_VENDORED_ROOT_ENTRIES.has(rel)) {
          if (skipExcluded) continue;
          fail(`${name}: ${rel}/ is excluded from vendored skills`);
          continue;
        }
        const stats = fs.lstatSync(full);
        const type = fileType(stats);
        found.set(rel, { full, stats, type });
        if (type === "directory") visit(full);
      }
    };
    visit(root);
    return found;
  };

  const expected = walk(expectedRoot, { skipExcluded: true });
  const actual = walk(actualRoot);

  for (const [rel, expectedEntry] of expected) {
    const actualEntry = actual.get(rel);
    if (!actualEntry) {
      fail(`${name}: missing ${rel}`);
      continue;
    }
    if (expectedEntry.type !== actualEntry.type) {
      fail(`${name}: ${rel} file type differs from the pinned commit`);
      continue;
    }

    if (expectedEntry.type === "symlink") {
      if (fs.readlinkSync(expectedEntry.full) !== fs.readlinkSync(actualEntry.full)) {
        fail(`${name}: ${rel} symlink target differs from the pinned commit`);
      }
      continue;
    }
    if (expectedEntry.type !== "file") continue;

    const expectedExecutable = (expectedEntry.stats.mode & 0o111) !== 0;
    const actualExecutable = (actualEntry.stats.mode & 0o111) !== 0;
    if (expectedExecutable !== actualExecutable) {
      fail(`${name}: ${rel} executable bit differs from the pinned commit`);
    }
    if (!fs.readFileSync(expectedEntry.full).equals(fs.readFileSync(actualEntry.full))) {
      fail(`${name}: ${rel} differs from the pinned commit`);
    }
  }
  for (const rel of actual.keys()) {
    if (!expected.has(rel)) fail(`${name}: ${rel} is not in the pinned commit`);
  }
  return problems;
}

function restorePinned(pinned) {
  const workdir = fs.mkdtempSync(path.join(os.tmpdir(), "sockudo-skills-"));
  const run = (command, args) =>
    execFileSync(command, args, { cwd: workdir, stdio: "pipe", encoding: "utf8" });

  try {
    const sources = new Map();
    for (const [name, entry] of Object.entries(pinned.skills)) {
      if (!name || name === "." || name === ".." || name.includes("/") || name.includes("\\")) {
        throw new Error(`${name}: invalid skill name in skills-lock.json`);
      }
      if (entry.sourceType !== "github" || !/^[\w.-]+\/[\w.-]+$/.test(entry.source ?? "")) {
        throw new Error(`${name}: pinned skills must use a valid GitHub source`);
      }
      if (!/^[0-9a-f]{40}$/i.test(entry.commit ?? "")) {
        throw new Error(`${name}: pinned commit must be a full Git SHA`);
      }
      const skillPath = entry.skillPath ?? "";
      if (
        path.posix.basename(skillPath) !== "SKILL.md" ||
        skillPath.startsWith("/") ||
        skillPath.includes("\\") ||
        skillPath.split("/").includes("..")
      ) {
        throw new Error(`${name}: invalid skillPath in skills-lock.json`);
      }
      if (!sources.has(entry.source)) sources.set(entry.source, []);
      sources.get(entry.source).push({
        name,
        commit: entry.commit,
        skillDir: path.posix.dirname(skillPath),
      });
    }

    const skillsRoot = path.join(workdir, "skills");
    fs.mkdirSync(skillsRoot);
    let sourceIndex = 0;
    for (const [source, skills] of sources) {
      const repository = `https://github.com/${source}.git`;
      const repo = path.join(workdir, `repo-${sourceIndex}`);
      run("git", ["init", "--quiet", repo]);
      for (const commit of new Set(skills.map((skill) => skill.commit))) {
        run("git", ["-C", repo, "fetch", "--quiet", "--depth=1", repository, commit]);
      }

      for (const [skillIndex, skill] of skills.entries()) {
        const archive = path.join(workdir, `skill-${sourceIndex}-${skillIndex}.tar`);
        const checkout = path.join(workdir, `checkout-${sourceIndex}-${skillIndex}`);
        fs.mkdirSync(checkout);
        run("git", [
          "-C",
          repo,
          "archive",
          "--format=tar",
          `--output=${archive}`,
          skill.commit,
          "--",
          skill.skillDir,
        ]);
        run("tar", ["-xf", archive, "-C", checkout]);
        const extracted = path.join(checkout, skill.skillDir);
        const destination = path.join(skillsRoot, skill.name);
        fs.mkdirSync(path.dirname(destination), { recursive: true });
        fs.renameSync(extracted, destination);
      }
      sourceIndex += 1;
    }
    return { workdir, skillsRoot };
  } catch (error) {
    fs.rmSync(workdir, { recursive: true, force: true });
    const detail = (error.stderr || error.stdout || error.message || "").trim();
    throw new Error(`restoring pinned skills failed:\n${detail}`);
  }
}

// Claude Code does not auto-discover .agents/skills, so the links are part of the install.
// Pinned skills need an exact link; legacy entries may opt out by being unpinned.
export function checkAgentLinks(
  lock,
  { skillsDir = SKILLS_DIR, linkDir = AGENT_LINK_DIR } = {},
) {
  const problems = [];
  const fail = (message) => problems.push(message);
  const linked = new Set(
    fs.existsSync(linkDir) ? fs.readdirSync(linkDir) : [],
  );

  for (const [name, entry] of Object.entries(lock.skills)) {
    if (!entry.commit) continue;
    const full = path.join(linkDir, name);
    if (!linked.has(name)) {
      fail(`.claude/skills/${name}: missing link for pinned skill`);
      continue;
    }
    if (!fs.lstatSync(full).isSymbolicLink()) {
      fail(`.claude/skills/${name}: expected a symbolic link`);
      continue;
    }

    const linkTarget = fs.readlinkSync(full);
    const expectedTarget = `../../.agents/skills/${name}`;
    if (linkTarget !== expectedTarget) {
      fail(`.claude/skills/${name}: expected exact link target ${expectedTarget}`);
      continue;
    }
    const target = path.resolve(linkDir, linkTarget);
    if (target !== path.join(skillsDir, name)) {
      fail(`.claude/skills/${name}: link resolves outside .agents/skills/${name}`);
    } else if (!fs.existsSync(path.join(target, "SKILL.md"))) {
      fail(`.claude/skills/${name}: link does not resolve to a SKILL.md`);
    }
  }

  for (const name of linked) {
    if (name in lock.skills) continue;
    fail(`.claude/skills/${name}: links a skill that is not in skills-lock.json`);
  }
  return problems;
}

function main() {
  const lock = readLock();
  for (const problem of checkSets(lock)) fail(problem);
  for (const problem of checkAgentLinks(lock)) fail(problem);

  const pinned = Object.fromEntries(
    Object.entries(lock.skills).filter(([, entry]) => entry.commit),
  );
  const unpinned = Object.keys(lock.skills).filter((name) => !lock.skills[name].commit);

  for (const name of unpinned) {
    console.log(`skip ${name}: no commit pin in skills-lock.json`);
  }

  if (Object.keys(pinned).length > 0) {
    const { workdir, skillsRoot } = restorePinned({ version: lock.version, skills: pinned });
    try {
      for (const name of Object.keys(pinned)) {
        const expectedRoot = path.join(skillsRoot, name);
        const actualRoot = path.join(SKILLS_DIR, name);
        if (!fs.existsSync(expectedRoot)) {
          fail(`${name}: pinned commit does not contain the skill`);
          continue;
        }
        if (!fs.existsSync(actualRoot)) continue; // already reported by checkSets
        for (const problem of compareTrees(expectedRoot, actualRoot, name)) fail(problem);
      }
    } finally {
      fs.rmSync(workdir, { recursive: true, force: true });
    }
  }

  if (problems.length > 0) {
    for (const problem of problems) console.error(`error: ${problem}`);
    console.error(
      `\n${problems.length} problem(s). Reinstall from the lockfile with:\n  npx -y ${SKILLS_CLI} install --force\nKeep top-level evals/ fixtures out of .agents/skills, then commit the result, or bump the pin with \`npx -y ${SKILLS_CLI} update\`.`,
    );
    process.exit(1);
  }

  const verified = Object.keys(pinned).length;
  console.log(`ok: ${verified} pinned skill(s) match skills-lock.json, ${unpinned.length} skipped`);
}

if (process.argv[1] && path.resolve(process.argv[1]) === fileURLToPath(import.meta.url)) {
  main();
}
