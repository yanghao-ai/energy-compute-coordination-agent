import type { Translate } from "./i18n";

/** Localize familiar presentation names without changing stored names or comparison identity. */
export function comparisonLabel(name: string, t: Translate): string {
  if (name === "不同策略维度") return t("c.comparison.crossDimensions");
  const replicas = /^([1-9]\d*)副本$/.exec(name);
  if (replicas) return t(replicas[1] === "1" ? "c.comparison.oneReplica" : "c.comparison.replicas", { count: replicas[1] });
  return name;
}
