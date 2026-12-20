import assert from "node:assert/strict";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import test from "node:test";

import { checkAgentLinks } from "./check-agent-skills.mjs";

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
    ".claude/skills/rust-review: expected link to .agents/skills/rust-review",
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
