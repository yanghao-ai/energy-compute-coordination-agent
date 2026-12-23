import assert from "node:assert/strict";
import test from "node:test";
import { mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { readMetadata, updateMetadata } from "../lib/run-metadata.mjs";

test("existing settings gain Z/priority tags without losing annotations or undoing later tag deletions", async () => {
  const dir = await mkdtemp(path.join(os.tmpdir(), "showcase-metadata-"));
  try {
    const file = path.join(dir, "metadata.json");
    const id = `attempt-${"a".repeat(64)}`;
    const original = { version: 1, revision: 3, tags: [{ id: "strategy-p", name: "My P", color: "#059669" }],
      runs: { [id]: { alias: "Existing run", tagIDs: ["strategy-p"] } }, comparisons: [] };
    await writeFile(file, JSON.stringify(original));
    const migrated = await readMetadata(file, "dynamic");
    assert.equal(migrated.tags.find(tag => tag.id === "strategy-z").name, "Zeus GPU Power Limit Optimization");
    assert.equal(migrated.tags.find(tag => tag.id === "strategy-p").name, "My P");
    assert.deepEqual(migrated.runs, original.runs);
    assert.deepEqual(JSON.parse(await readFile(file, "utf8")), original);
    await updateMetadata(file, { type: "delete-tag", id: "strategy-z", revision: 3 }, [], "dynamic");
    assert.equal((await readMetadata(file, "dynamic")).tags.some(tag => tag.id === "strategy-z"), false);
  } finally {
    await rm(dir, { recursive: true });
  }
});

test("legacy strategy names and Zeus color migrate without changing aliases, combinations or custom tags", async () => {
  const dir = await mkdtemp(path.join(os.tmpdir(), "showcase-strategy-labels-"));
  try {
    const file = path.join(dir, "metadata.json");
    const id = `attempt-${"b".repeat(64)}`;
    const original = { version: 1, revision: 8, strategyDimensionsVersion: 1,
      tags: [{ id: "strategy-z", name: "Zeus · GPU Power Limit Optimization", color: "#087f86" },
        { id: "strategy-r", name: "Native Request Priority", color: "#795548" }],
      runs: { [id]: { alias: "My experiment", tagIDs: ["strategy-z"] } },
      comparisons: [{ id: "saved", name: "Existing comparison", runIDs: [id] }] };
    await writeFile(file, JSON.stringify(original));
    const migrated = await readMetadata(file, "dynamic");
    assert.deepEqual(migrated.tags, [
      { id: "strategy-z", name: "Zeus GPU Power Limit Optimization", color: "#c65300" },
      { id: "strategy-r", name: "vLLM Native Request Priority", color: "#795548" },
    ]);
    assert.deepEqual(migrated.runs, original.runs);
    assert.deepEqual(migrated.comparisons, original.comparisons);
    assert.equal(migrated.revision, original.revision);
    assert.deepEqual(JSON.parse(await readFile(file, "utf8")), original);
    original.tags[0] = { id: "strategy-z", name: "Custom Zeus", color: "#123456" };
    original.tags[1].name = "Custom priority";
    await writeFile(file, JSON.stringify(original));
    assert.deepEqual((await readMetadata(file, "dynamic")).tags, original.tags);
  } finally {
    await rm(dir, { recursive: true });
  }
});
