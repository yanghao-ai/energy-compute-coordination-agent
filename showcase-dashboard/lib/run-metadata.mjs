import { randomUUID } from "node:crypto";
import { mkdir, open, rename, unlink } from "node:fs/promises";
import path from "node:path";

export class MetadataError extends Error {
  constructor(status, key) { super(key); this.status = status; }
}

export function defaultMetadata(profile = "fixed") {
  if (profile === "dynamic") return { version: 1, revision: 0, tags: [
    { id: "strategy-p", name: "Aitra CPCA", color: "#059669" },
    { id: "strategy-f", name: "Fixed", color: "#64748b" },
    { id: "strategy-k", name: "KEDA/HPA-num_requests_waiting", color: "#6366f1" },
    { id: "strategy-v", name: "KEDA/HPA-KV-Cache", color: "#d97706" },
    { id: "strategy-a", name: "AIBrix", color: "#0284c7" },
    { id: "strategy-w", name: "KEDA/HPA-gpu_power_watts", color: "#e11d48" },
    { id: "strategy-g", name: "KEDA/HPA-GPU_UTIL", color: "#9333ea" },
    { id: "strategy-z", name: "Zeus GPU Power Limit Optimization", color: "#c65300" },
    { id: "strategy-r", name: "vLLM Native Request Priority", color: "#795548" },
  ], runs: {}, strategyDimensionsVersion: 1 };
  return { version: 1, revision: 0, tags: [
    { id: "strategy-p", name: "Aitra CPCA", color: "#059669" },
    { id: "strategy-f", name: "Fixed", color: "#64748b" },
    { id: "strategy-k", name: "KEDA/HPA", color: "#6366f1" },
    { id: "strategy-g", name: "KEDA/HPA-GPU", color: "#d97706" },
  ], runs: {} };
}

export function runAnnotation(metadata, run) {
  return metadata.runs[run.id] ?? {
    alias: "", tagIDs: metadata.tags.some(tag => tag.id === `strategy-${run.group.toLowerCase()}`)
      ? [`strategy-${run.group.toLowerCase()}`] : [],
  };
}

const object = value => value !== null && typeof value === "object" && !Array.isArray(value);
const text = (value, max, empty = false) => typeof value === "string" && value === value.trim()
  && (empty || value.length > 0) && value.length <= max && !/[\u0000-\u001f\u007f]/.test(value);
const id = (value, profile) => typeof value === "string"
  && (profile === "dynamic" ? /^attempt-[a-f0-9]{64}$/ : /^run-[a-f0-9]{64}$/).test(value);
const validTag = tag => object(tag) && text(tag.id, 80) && /^[a-zA-Z0-9-]+$/.test(tag.id)
  && text(tag.name, 60) && /^#[a-fA-F0-9]{6}$/.test(tag.color);
const validComparison = comparison => object(comparison) && text(comparison.id, 80)
  && /^[a-zA-Z0-9-]+$/.test(comparison.id) && text(comparison.name, 80)
  && Array.isArray(comparison.runIDs) && comparison.runIDs.length >= 1 && comparison.runIDs.length <= 4
  && new Set(comparison.runIDs).size === comparison.runIDs.length
  && comparison.runIDs.every(runID => id(runID, "dynamic"));

export function validateMetadata(value, profile = "fixed") {
  if (!object(value) || value.version !== 1 || !Number.isSafeInteger(value.revision) || value.revision < 0
    || !Array.isArray(value.tags) || value.tags.length > 200 || !value.tags.every(validTag)
    || new Set(value.tags.map(tag => tag.id)).size !== value.tags.length
    || new Set(value.tags.map(tag => tag.name.toLocaleLowerCase())).size !== value.tags.length
    || (value.comparisons !== undefined && (profile !== "dynamic" || !Array.isArray(value.comparisons)
      || value.comparisons.length > 100 || !value.comparisons.every(validComparison)
      || new Set(value.comparisons.map(comparison => comparison.id)).size !== value.comparisons.length
      || new Set(value.comparisons.map(comparison => comparison.name.toLocaleLowerCase())).size !== value.comparisons.length))
    || !object(value.runs) || Object.entries(value.runs).some(([key, run]) =>
      !id(key, profile) || !object(run) || !text(run.alias, 80, true) || !Array.isArray(run.tagIDs)
      || run.tagIDs.length > 30 || new Set(run.tagIDs).size !== run.tagIDs.length
      || run.tagIDs.some(tagID => !value.tags.some(tag => tag.id === tagID)))) {
    throw new MetadataError(422, "compare.invalidMetadata");
  }
  return value;
}

export async function readMetadata(file, profile = "fixed") {
  try {
    const handle = await open(file, "r");
    try {
      const metadata = validateMetadata(JSON.parse(await handle.readFile("utf8")), profile);
      const fixed = metadata.tags.find(tag => tag.id === "strategy-f" && tag.name === "F");
      if (fixed && !metadata.tags.some(tag => tag.id !== fixed.id && tag.name.toLowerCase() === "fixed")) fixed.name = "Fixed";
      if (profile === "dynamic") {
        if (metadata.strategyDimensionsVersion !== 1) {
          for (const tag of defaultMetadata("dynamic").tags.filter(tag => ["strategy-z", "strategy-r"].includes(tag.id))) {
            if (metadata.tags.length < 200 && !metadata.tags.some(old => old.id === tag.id || old.name.toLowerCase() === tag.name.toLowerCase())) {
              metadata.tags.push(tag);
            }
          }
          metadata.strategyDimensionsVersion = 1;
        }
        for (const [id, names, name] of [
          ["strategy-k", ["KEDA/HPA-Queue", "KEDA/HPA-队列", "HPA-队列"], "KEDA/HPA-num_requests_waiting"],
          ["strategy-w", ["KEDA/HPA-GPU-Power", "KEDA/HPA-GPU功率", "HPA-GPU功率"], "KEDA/HPA-gpu_power_watts"],
          ["strategy-g", ["KEDA/HPA-GPU", "KEDA/HPA-GPU 策略", "KEDA/HPA-GPU strategy"], "KEDA/HPA-GPU_UTIL"],
          ["strategy-z", ["Zeus · GPU Power Limit Optimization", "Zeus GPU Power Limit Optimizatio"], "Zeus GPU Power Limit Optimization"],
          ["strategy-r", ["Native Request Priority"], "vLLM Native Request Priority"],
        ]) {
          const tag = metadata.tags.find(tag => tag.id === id && names.includes(tag.name));
          if (tag && !metadata.tags.some(other => other.id !== id && other.name.toLowerCase() === name.toLowerCase())) tag.name = name;
        }
        const zeus = metadata.tags.find(tag => tag.id === "strategy-z");
        if (zeus?.color.toLowerCase() === "#087f86") zeus.color = "#c65300";
      }
      return metadata;
    }
    finally { await handle.close(); }
  } catch (error) {
    if (error.code === "ENOENT") return defaultMetadata(profile);
    if (error instanceof MetadataError) throw error;
    throw new MetadataError(422, "compare.invalidMetadata");
  }
}

export function applyMetadataAction(current, action, availableRuns, profile = "fixed") {
  if (!object(action)) throw new MetadataError(400, "compare.invalidEdit");
  if (action.revision !== current.revision) throw new MetadataError(409, "compare.editConflict");
  const next = structuredClone(current);
  if (action.type === "save-tag") {
    const tag = { id: action.id ?? randomUUID(), name: action.name, color: action.color };
    if (!validTag(tag) || next.tags.some(old =>
      old.id !== tag.id && old.name.toLocaleLowerCase() === tag.name.toLocaleLowerCase())) {
      throw new MetadataError(400, "compare.invalidEdit");
    }
    const index = next.tags.findIndex(old => old.id === tag.id);
    if (action.id && index < 0) throw new MetadataError(404, "compare.tagMissing");
    if (index < 0 && next.tags.length >= 200) throw new MetadataError(400, "compare.invalidEdit");
    if (index < 0) next.tags.push(tag); else next.tags[index] = tag;
  } else if (action.type === "delete-tag") {
    if (!next.tags.some(tag => tag.id === action.id)) throw new MetadataError(404, "compare.tagMissing");
    next.tags = next.tags.filter(tag => tag.id !== action.id);
    for (const run of Object.values(next.runs)) run.tagIDs = run.tagIDs.filter(tagID => tagID !== action.id);
  } else if (action.type === "save-run") {
    if (!id(action.id, profile) || !availableRuns.some(run => run.id === action.id)) {
      throw new MetadataError(404, "compare.runMissing");
    }
    if (profile === "dynamic" && text(action.alias, 80) && Object.entries(next.runs).some(([key, run]) =>
      key !== action.id && run.alias.toLocaleLowerCase() === action.alias.toLocaleLowerCase())) {
      throw new MetadataError(400, "dynamic.aliasDuplicate");
    }
    next.runs[action.id] = { alias: action.alias, tagIDs: action.tagIDs };
  } else if (profile === "dynamic" && action.type === "save-comparison") {
    const comparison = { id: randomUUID(), name: action.name, runIDs: action.runIDs };
    if (!validComparison(comparison) || comparison.runIDs.some(id => !availableRuns.some(run => run.id === id))
      || (next.comparisons ?? []).length >= 100) throw new MetadataError(400, "dynamic.invalidComparison");
    if ((next.comparisons ?? []).some(old => old.name.toLocaleLowerCase() === comparison.name.toLocaleLowerCase())) {
      throw new MetadataError(400, "dynamic.comparisonDuplicate");
    }
    next.comparisons = [...next.comparisons ?? [], comparison];
  } else if (profile === "dynamic" && action.type === "remove-comparison-run") {
    const comparison = next.comparisons?.find(comparison => comparison.id === action.id);
    if (!comparison) throw new MetadataError(404, "dynamic.comparisonMissing");
    if (!comparison.runIDs.includes(action.runID)) throw new MetadataError(404, "dynamic.comparisonRunMissing");
    comparison.runIDs = comparison.runIDs.filter(id => id !== action.runID);
    if (!comparison.runIDs.length) next.comparisons = next.comparisons.filter(preset => preset.id !== comparison.id);
  } else if (profile === "dynamic" && action.type === "delete-comparison") {
    if (!(next.comparisons ?? []).some(comparison => comparison.id === action.id)) {
      throw new MetadataError(404, "dynamic.comparisonMissing");
    }
    next.comparisons = next.comparisons.filter(comparison => comparison.id !== action.id);
  } else if (profile === "dynamic" && action.type === "deduplicate-aliases") {
    const groups = new Map();
    const used = new Set(Object.values(next.runs).filter(run => run.alias).map(run => run.alias.toLocaleLowerCase()));
    for (const [key, run] of Object.entries(next.runs).sort(([left], [right]) => left.localeCompare(right))) {
      if (!run.alias) continue;
      const name = run.alias.toLocaleLowerCase();
      groups.set(name, [...groups.get(name) ?? [], key]);
    }
    for (const ids of groups.values()) {
      if (ids.length < 2) continue;
      let index = 1;
      for (const id of ids) {
        const base = Array.from(next.runs[id].alias);
        let name;
        do {
          const suffix = ` (${index++})`;
          while (base.join("").length + suffix.length > 80) base.pop();
          name = base.join("") + suffix;
        } while (used.has(name.toLocaleLowerCase()));
        next.runs[id].alias = name;
        used.add(name.toLocaleLowerCase());
      }
    }
  } else if (profile === "dynamic" && action.type === "import-aliases") {
    if (!object(action.aliases) || Object.keys(action.aliases).length > 200) throw new MetadataError(400, "compare.invalidEdit");
    for (const [key, alias] of Object.entries(action.aliases)) {
      if (!id(key, profile) || !text(alias, 80)) throw new MetadataError(400, "compare.invalidEdit");
      const run = availableRuns.find(run => run.id === key);
      if (run && !Object.hasOwn(next.runs, key)
        && !Object.values(next.runs).some(run => run.alias.toLocaleLowerCase() === alias.toLocaleLowerCase())) {
        next.runs[key] = { ...runAnnotation(next, run), alias };
      }
    }
  } else throw new MetadataError(400, "compare.invalidEdit");
  next.revision++;
  return validateMetadata(next, profile);
}

export async function updateMetadata(file, action, availableRuns, profile = "fixed") {
  await mkdir(path.dirname(file), { recursive: true });
  let lock;
  const lockPath = file + ".lock";
  const staging = file + "." + randomUUID() + ".tmp";
  try {
    try { lock = await open(lockPath, "wx", 0o600); }
    catch (error) {
      if (error.code === "EEXIST") throw new MetadataError(409, "compare.editConflict");
      throw error;
    }
    const result = applyMetadataAction(await readMetadata(file, profile), action, availableRuns, profile);
    const handle = await open(staging, "wx", 0o600);
    try { await handle.writeFile(JSON.stringify(result, null, 2) + "\n"); await handle.sync(); }
    finally { await handle.close(); }
    await rename(staging, file);
    // Windows cannot fsync a directory; the rename is already durable there.
    if (process.platform !== "win32") {
      const directory = await open(path.dirname(file), "r");
      try { await directory.sync(); } finally { await directory.close(); }
    }
    return result;
  } finally {
    await unlink(staging).catch(() => {});
    if (lock) { await lock.close(); await unlink(lockPath); }
  }
}
