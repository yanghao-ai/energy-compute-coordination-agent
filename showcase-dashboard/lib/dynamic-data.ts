import { readFile } from "node:fs/promises";
import type { DynamicSnapshot } from "./dynamic-types";

export async function loadDynamicSnapshot(): Promise<DynamicSnapshot> {
  const file = process.env.ENERGYOPS_DYNAMIC_DATA_FILE;
  if (!file) throw new Error("Dynamic archive is not configured.");
  const data = JSON.parse(await readFile(file, "utf8")) as DynamicSnapshot;
  if (data.schemaVersion !== "energyops-dynamic-dashboard-v1" || !Array.isArray(data.rounds)
    || !data.rounds.every(round => /^dynamic-[a-f0-9]{64}$/.test(round.id) && Array.isArray(round.attempts))) {
    throw new Error("Dynamic archive is invalid.");
  }
  return data;
}
