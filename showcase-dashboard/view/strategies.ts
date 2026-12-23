import type { DynamicGroup } from "@/lib/dynamic-types";

// One colour per strategy, fixed: a filter that changes which runs are shown
// never repaints the ones that stay. Aitra CPCA keeps green, Zeus uses orange,
// and Fixed is a dashed gray. Red is reserved for "SLO not met".
export const STRATEGY: Record<DynamicGroup, { short: string; color: string; dash?: string }> = {
  P: { short: "Aitra CPCA", color: "#10703a" },
  A: { short: "AIBrix", color: "#2841b9" },
  K: { short: "KEDA · queue", color: "#b48710" },
  W: { short: "KEDA · power", color: "#cc5fbf" },
  V: { short: "KEDA · KV-cache", color: "#388efa" },
  G: { short: "KEDA · GPU util", color: "#890076" },
  F: { short: "Fixed", color: "#6c7584", dash: "5 4" },
  Z: { short: "Zeus GPU Power Limit Optimization", color: "#c65300" },
  R: { short: "vLLM Native Request Priority", color: "#795548" },
};

/** Preferred display order: the product's own policy first, the static baseline last. */
export const STRATEGY_ORDER: DynamicGroup[] = ["P", "A", "K", "W", "V", "G", "F", "Z", "R"];

export const DIMENSIONS = [
  { id: "power-shaping", name: "Power shaping" },
  { id: "power-steering", name: "Power steering" },
  { id: "workload-priority", name: "Workload priority" },
] as const;
export type StrategyDimension = typeof DIMENSIONS[number]["id"];

export const STRATEGY_DIMENSION: Record<DynamicGroup, StrategyDimension> = {
  P: "power-shaping", A: "power-shaping", F: "power-shaping", K: "power-shaping",
  W: "power-shaping", V: "power-shaping", G: "power-shaping",
  Z: "power-steering", R: "workload-priority",
};

export function inDimension(group: DynamicGroup, dimension: StrategyDimension | null): boolean {
  return !dimension || STRATEGY_DIMENSION[group] === dimension;
}

export function resourceMode(groups: DynamicGroup[]): "replicas" | "power" | "mixed" {
  return groups.includes("Z") ? groups.every(group => group === "Z") ? "power" : "mixed" : "replicas";
}

export function resourceParts(groups: DynamicGroup[]): ("load" | "priority" | "replicas" | "power")[] {
  return ["load" as const, ...(groups.includes("R") ? ["priority" as const] : []),
    ...(groups.some(group => group !== "R" && group !== "Z") ? ["replicas" as const] : []),
    ...(groups.includes("Z") ? ["power" as const] : [])];
}

/** When one strategy is selected more than once, colour by position instead. */
export const REPEAT_COLORS = [STRATEGY.P.color, STRATEGY.K.color, STRATEGY.W.color, STRATEGY.A.color];
