import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import test from "node:test";
import { fileURLToPath } from "node:url";

import { checkAgentLinks, checkSets, compareTrees } from "./check-agent-skills.mjs";

const SCRIPT_PATH = fileURLToPath(new URL("./check-agent-skills.mjs", import.meta.url));

const lock = {
  skills: {
    "rust-review": { commit: "pinned" },
    "security-audit": {},
  },
};

function fixture(t) {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), "agent-skills-test-"));
  t.after(() => fs.rmSync(root, { recursive: true, force: true }));

  const skillsDir = path.join(root, ".agents", "skills");
  const linkDir = path.join(root, ".claude", "skills");
  fs.mkdirSync(path.join(skillsDir, "rust-review"), { recursive: true });
  fs.mkdirSync(linkDir, { recursive: true });
  fs.writeFileSync(path.join(skillsDir, "rust-review", "SKILL.md"), "# Rust review\n");

  return {
    skillsDir,
    linkDir,
    check: () => checkAgentLinks(lock, { skillsDir, linkDir }),
    link: (name, target = `../../.agents/skills/${name}`) =>
      fs.symlinkSync(target, path.join(linkDir, name)),
  };
}

test("accepts exact links and does not require links for unpinned skills", (t) => {
  const { check, link } = fixture(t);
  link("rust-review");

  assert.deepEqual(check(), []);
});

test("rejects a missing link for a pinned skill", (t) => {
  const { check } = fixture(t);

  assert.deepEqual(check(), [
    ".claude/skills/rust-review: missing link for pinned skill",
  ]);
});

test("rejects a regular file replacing a skill link", (t) => {
  const { check, linkDir } = fixture(t);
  fs.writeFileSync(path.join(linkDir, "rust-review"), "not a symlink");

  assert.deepEqual(check(), [
    ".claude/skills/rust-review: expected a symbolic link",
  ]);
});

test("rejects a link to the wrong skill", (t) => {
  const { check, link, skillsDir } = fixture(t);
  fs.mkdirSync(path.join(skillsDir, "rust-port"), { recursive: true });
  fs.writeFileSync(path.join(skillsDir, "rust-port", "SKILL.md"), "# Rust port\n");
  link("rust-review", "../../.agents/skills/rust-port");

  assert.deepEqual(check(), [
    ".claude/skills/rust-review: expected exact link target ../../.agents/skills/rust-review",
  ]);
});

test("rejects a non-canonical link that resolves to the right skill", (t) => {
  const { check, link } = fixture(t);
  link("rust-review", "../../.agents/skills/./rust-review");

  assert.deepEqual(check(), [
    ".claude/skills/rust-review: expected exact link target ../../.agents/skills/rust-review",
  ]);
});

test("rejects a broken skill link", (t) => {
  const { check, link, skillsDir } = fixture(t);
  link("rust-review");
  fs.rmSync(path.join(skillsDir, "rust-review", "SKILL.md"));

  assert.deepEqual(check(), [
    ".claude/skills/rust-review: link does not resolve to a SKILL.md",
  ]);
});

test("rejects a link for a skill absent from the lockfile", (t) => {
  const { check, link } = fixture(t);
  link("rust-review");
  link("unknown");

  assert.deepEqual(check(), [
    ".claude/skills/unknown: links a skill that is not in skills-lock.json",
  ]);
});

test("rejects an unlisted symlink in the vendored skills directory", (t) => {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), "agent-set-test-"));
  t.after(() => fs.rmSync(root, { recursive: true, force: true }));
  const skillsDir = path.join(root, "skills");
  const outside = path.join(root, "outside");
  fs.mkdirSync(skillsDir);
  fs.mkdirSync(outside);
  fs.writeFileSync(path.join(outside, "SKILL.md"), "# Unlisted\n");
  fs.symlinkSync(outside, path.join(skillsDir, "unlisted"), "dir");

  assert.deepEqual(checkSets({ skills: {} }, { skillsDir }), [
    "unlisted: .agents/skills/unlisted must be a directory, not a symbolic link",
  ]);
});

function treeFixture(t) {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), "agent-tree-test-"));
  t.after(() => fs.rmSync(root, { recursive: true, force: true }));

  const expected = path.join(root, "expected");
  const actual = path.join(root, "actual");
  fs.mkdirSync(expected);
  fs.mkdirSync(actual);

  const write = (root, relativePath, contents, executable = false) => {
    const full = path.join(root, relativePath);
    fs.mkdirSync(path.dirname(full), { recursive: true });
    fs.writeFileSync(full, contents);
    fs.chmodSync(full, executable ? 0o755 : 0o644);
  };
  const link = (root, relativePath, target) => {
    const full = path.join(root, relativePath);
    fs.mkdirSync(path.dirname(full), { recursive: true });
    fs.symlinkSync(target, full);
  };
  const pair = (relativePath, contents, executable = false) => {
    write(expected, relativePath, contents, executable);
    write(actual, relativePath, contents, executable);
  };

  return {
    expected,
    actual,
    write,
    link,
    pair,
    compare: () => compareTrees(expected, actual, "rust-review"),
  };
}

test("accepts identical contents, executable bits, and symlink targets", (t) => {
  const { expected, actual, pair, link, compare } = treeFixture(t);
  pair("SKILL.md", "# Rust review\n");
  pair("place-files.sh", "#!/bin/sh\n", true);
  pair("target.txt", "same contents\n");
  link(expected, "alias.txt", "target.txt");
  link(actual, "alias.txt", "target.txt");

  assert.deepEqual(compare(), []);
});

test("ignores upstream eval fixtures absent from the vendored copy", (t) => {
  const { expected, pair, write, compare } = treeFixture(t);
  pair("SKILL.md", "# Rust review\n");
  write(expected, "evals/case/prompt.md", "upstream test fixture\n");

  assert.deepEqual(compare(), []);
});

test("rejects eval fixtures restored into the vendored copy", (t) => {
  const { expected, actual, pair, write, compare } = treeFixture(t);
  pair("SKILL.md", "# Rust review\n");
  write(expected, "evals/case/prompt.md", "upstream test fixture\n");
  write(actual, "evals/case/prompt.md", "upstream test fixture\n");

  assert.deepEqual(compare(), [
    "rust-review: evals/ is excluded from vendored skills",
  ]);
});

test("does not exclude nested directories named evals", (t) => {
  const { expected, actual, pair, write, compare } = treeFixture(t);
  pair("SKILL.md", "# Rust review\n");
  write(expected, "references/evals/guide.md", "expected guidance\n");
  write(actual, "references/evals/guide.md", "changed guidance\n");

  assert.deepEqual(compare(), [
    "rust-review: references/evals/guide.md differs from the pinned commit",
  ]);
});

test("rejects an executable bit change", (t) => {
  const { actual, pair, compare } = treeFixture(t);
  pair("place-files.sh", "#!/bin/sh\n", true);
  fs.chmodSync(path.join(actual, "place-files.sh"), 0o644);

  assert.deepEqual(compare(), [
    "rust-review: place-files.sh executable bit differs from the pinned commit",
  ]);
});

test("rejects a regular file replaced by a symlink with identical contents", (t) => {
  const { actual, pair, compare } = treeFixture(t);
  pair("SKILL.md", "same contents\n");
  pair("target.txt", "same contents\n");
  fs.rmSync(path.join(actual, "SKILL.md"));
  fs.symlinkSync("target.txt", path.join(actual, "SKILL.md"));

  assert.deepEqual(compare(), [
    "rust-review: SKILL.md file type differs from the pinned commit",
  ]);
});

test("rejects changed symlink targets with identical contents", (t) => {
  const { expected, actual, pair, link, compare } = treeFixture(t);
  pair("first.txt", "same contents\n");
  pair("second.txt", "same contents\n");
  link(expected, "alias.txt", "first.txt");
  link(actual, "alias.txt", "second.txt");

  assert.deepEqual(compare(), [
    "rust-review: alias.txt symlink target differs from the pinned commit",
  ]);
});

function cliFixture(t) {
  const root = fs.realpathSync(
    fs.mkdtempSync(path.join(os.tmpdir(), "agent-restore-test-")),
  );
  t.after(() => fs.rmSync(root, { recursive: true, force: true }));

  const repo = path.join(root, "repo");
  const scriptsDir = path.join(repo, "scripts");
  const binDir = path.join(root, "bin");
  const tempDir = path.join(root, "tmp");
  const skillDir = path.join(repo, ".agents", "skills", "rust-review");
  const linkDir = path.join(repo, ".claude", "skills");
  fs.mkdirSync(scriptsDir, { recursive: true });
  fs.mkdirSync(binDir);
  fs.mkdirSync(tempDir);
  fs.mkdirSync(skillDir, { recursive: true });
  fs.mkdirSync(linkDir, { recursive: true });
  fs.copyFileSync(SCRIPT_PATH, path.join(scriptsDir, "check-agent-skills.mjs"));
  fs.writeFileSync(path.join(skillDir, "SKILL.md"), "# Rust review\n");
  fs.symlinkSync("../../.agents/skills/rust-review", path.join(linkDir, "rust-review"));

  return {
    root,
    binDir,
    tempDir,
    skillDir,
    writeLock(entry) {
      fs.writeFileSync(
        path.join(repo, "skills-lock.json"),
        `${JSON.stringify({ version: 2, skills: { "rust-review": entry } })}\n`,
      );
    },
    run(extraEnv = {}) {
      return spawnSync(process.execPath, [path.join(scriptsDir, "check-agent-skills.mjs")], {
        encoding: "utf8",
        env: {
          ...process.env,
          PATH: `${binDir}${path.delimiter}${process.env.PATH ?? ""}`,
          TMPDIR: tempDir,
          ...extraEnv,
        },
      });
    },
  };
}

test("removes the temporary directory when pinned restoration fails", (t) => {
  const { binDir, tempDir, writeLock, run } = cliFixture(t);
  writeLock({
    commit: "0".repeat(40),
    source: "example/skills",
    sourceType: "github",
    skillPath: "skills/rust-review/SKILL.md",
  });
  const fakeGit = path.join(binDir, "git");
  fs.writeFileSync(
    fakeGit,
    '#!/bin/sh\nprintf partial > "$PWD/partial-install.txt"\nprintf "simulated git failure\\n" >&2\nexit 42\n',
  );
  fs.chmodSync(fakeGit, 0o755);

  const result = run();

  assert.notEqual(result.status, 0, result.stdout);
  assert.match(result.stderr, /restoring pinned skills failed:\nsimulated git failure/);
  assert.deepEqual(fs.readdirSync(tempDir), []);
});

for (const [layout, skillPath] of [
  ["nested", "skills/rust-review/SKILL.md"],
  ["root-level", "SKILL.md"],
]) {
  test(`restores pinned symlinks and executable bits from Git: ${layout}`, (t) => {
    const { root, skillDir, writeLock, run } = cliFixture(t);
    const upstream = path.join(root, "upstream");
    const upstreamSkill = path.join(upstream, path.posix.dirname(skillPath));
    fs.mkdirSync(path.join(upstreamSkill, "evals"), { recursive: true });
    fs.writeFileSync(path.join(upstreamSkill, "SKILL.md"), "# Rust review\n");
    fs.writeFileSync(path.join(upstreamSkill, "target.txt"), "target\n");
    fs.writeFileSync(path.join(upstreamSkill, "run.sh"), "#!/bin/sh\n");
    fs.chmodSync(path.join(upstreamSkill, "run.sh"), 0o755);
    fs.symlinkSync("target.txt", path.join(upstreamSkill, "alias.txt"));
    fs.writeFileSync(path.join(upstreamSkill, "evals", "prompt.md"), "excluded\n");

    fs.writeFileSync(path.join(skillDir, "target.txt"), "target\n");
    fs.writeFileSync(path.join(skillDir, "run.sh"), "#!/bin/sh\n");
    fs.chmodSync(path.join(skillDir, "run.sh"), 0o755);
    fs.symlinkSync("target.txt", path.join(skillDir, "alias.txt"));

    const git = (args) =>
      spawnSync("git", args, { cwd: upstream, encoding: "utf8" });
    assert.equal(git(["init", "--quiet"]).status, 0);
    assert.equal(git(["config", "user.name", "Skill Test"]).status, 0);
    assert.equal(git(["config", "user.email", "skill@example.com"]).status, 0);
    assert.equal(git(["add", "."]).status, 0);
    assert.equal(git(["commit", "--quiet", "-m", "skill fixture"]).status, 0);
    const commit = git(["rev-parse", "HEAD"]).stdout.trim();
    writeLock({
      commit,
      source: "example/skills",
      sourceType: "github",
      skillPath,
    });

    const gitConfig = path.join(root, "gitconfig");
    fs.writeFileSync(
      gitConfig,
      `[url "file://${upstream}"]\n\tinsteadOf = https://github.com/example/skills.git\n`,
    );
    const result = run({ GIT_CONFIG_GLOBAL: gitConfig, GIT_CONFIG_NOSYSTEM: "1" });

    assert.equal(result.status, 0, result.stderr);
    assert.match(result.stdout, /ok: 1 pinned skill\(s\) match skills-lock.json, 0 skipped/);
  });
}
