import { DYNAMIC_STRATEGY_KEYS } from "@/lib/dynamic-catalogue";
import { dynamicJoulesPerToken, dynamicTrend } from "@/lib/dynamic-trends";
import type { DynamicAttempt, DynamicGroup } from "@/lib/dynamic-types";
import type { RunMetadata } from "@/lib/comparison-runs";
import type { Translate } from "@/lib/i18n";
import { REPEAT_COLORS, STRATEGY } from "./strategies";

export interface RunView {
  id: string;
  attempt: DynamicAttempt;
  group: DynamicGroup;
  /** Alias if one was saved, else the full technical strategy name (hover titles); made unique within the selection. */
  name: string;
  /** Compact name for chart labels and the legend. */
  short: string;
  /** Hover title: the full name, only when it says more than `short`. */
  title?: string;
  /** Start time and id tail, the stable identity under the name. */
  stamp: string;
  color: string;
  dash?: string;
  jpt: number | null;
}

/** Full technical strategy names (KEDA/HPA-num_requests_waiting), for hover titles. */
export function strategyFullNames(t: Translate): Record<DynamicGroup, string> {
  return Object.fromEntries((Object.keys(DYNAMIC_STRATEGY_KEYS) as DynamicGroup[]).map(group =>
    [group, t(DYNAMIC_STRATEGY_KEYS[group])])) as Record<DynamicGroup, string>;
}

/**
 * The one name a strategy is shown by everywhere: the short form (KEDA · queue).
 * A tag renamed in the tag library still wins, but a tag that only carries the default
 * technical name does not, so a run without an alias reads the same in every table.
 */
export function strategyNames(t: Translate, metadata?: RunMetadata): Record<DynamicGroup, string> {
  const full = strategyFullNames(t);
  return Object.fromEntries((Object.keys(DYNAMIC_STRATEGY_KEYS) as DynamicGroup[]).map(group => {
    const name = metadata?.tags.find(value => value.id === `strategy-${group.toLowerCase()}`)?.name.trim();
    const renamed = !!name && group !== "P" && group !== "Z" && name.toLocaleLowerCase() !== full[group].toLocaleLowerCase();
    return [group, renamed ? name : STRATEGY[group].short];
  })) as Record<DynamicGroup, string>;
}

/**
 * The alias to show as a run's name: none when it only repeats the strategy's own name
 * (short or full), so such a run reads like any unnamed run of that strategy.
 */
export function shownAlias(alias: string | null | undefined, group: DynamicGroup, names: Record<DynamicGroup, string>,
  full: Record<DynamicGroup, string>): string {
  const value = alias?.trim() ?? "", key = value.toLocaleLowerCase();
  return key && (key === names[group].toLocaleLowerCase() || key === full[group].toLocaleLowerCase()) ? "" : value;
}

/** A hover title only where it adds something: the full name when it differs from the text shown. */
export const titleIfDifferent = (full: string, shown: string) => full.toLocaleLowerCase() === shown.toLocaleLowerCase() ? undefined : full;

const clock = (at: string | null) => at && Number.isFinite(Date.parse(at))
  ? new Intl.DateTimeFormat("en-CA", { month: "2-digit", day: "2-digit", hour: "2-digit", minute: "2-digit", hour12: false })
    .format(new Date(at)).replace(",", "") : "—";

export function runStamp(run: { id: string; startedAt?: string | null; t0?: string | null }): string {
  return `${clock(run.startedAt ?? run.t0 ?? null)} · ${run.id.slice(-6)}`;
}

/** Runs in best-first order (lowest J/token first; runs without a valid figure last). */
export function buildRuns(attempts: DynamicAttempt[], t: Translate, metadata?: RunMetadata): RunView[] {
  const names = strategyFullNames(t), shortNames = strategyNames(t, metadata);
  const sorted = [...attempts].sort((a, b) => (dynamicJoulesPerToken(a) ?? Infinity) - (dynamicJoulesPerToken(b) ?? Infinity));
  const repeated = new Set(sorted.map(attempt => attempt.group)).size < sorted.length;
  const base = sorted.map(attempt => ({ attempt, alias: shownAlias(metadata?.runs[attempt.id]?.alias, attempt.group, shortNames, names) }));
  const count = (key: (value: typeof base[number]) => string) => base.reduce<Record<string, number>>((total, value) =>
    ({ ...total, [key(value)]: (total[key(value)] ?? 0) + 1 }), {});
  const long = count(value => value.alias || names[value.attempt.group]);
  const brief = count(value => value.alias || shortNames[value.attempt.group]);
  return base.map(({ attempt, alias }, index) => {
    const name = alias || names[attempt.group], short = alias || shortNames[attempt.group];
    const suffix = ` · ${clock(attempt.t0).slice(-5)}`;
    const shown = brief[short] > 1 ? short + suffix : short;
    return {
      id: attempt.id, attempt, group: attempt.group,
      name: long[name] > 1 ? name + suffix : name,
      short: shown,
      // Under an alias the title names the strategy; without one, its full technical name.
      title: titleIfDifferent(names[attempt.group], shown.replace(suffix, "")),
      stamp: runStamp(attempt),
      color: repeated ? REPEAT_COLORS[index % REPEAT_COLORS.length] : STRATEGY[attempt.group].color,
      dash: repeated ? undefined : STRATEGY[attempt.group].dash,
      jpt: dynamicJoulesPerToken(attempt),
    };
  });
}

/** Desired-replica path over the run, e.g. 4 → 1 → 2 → 1. */
export function replicaPath(attempt: DynamicAttempt): number[] {
  const values = [attempt.initialReplicas, ...dynamicTrend(attempt, "desired").map(point => point.value)]
    .filter((value): value is number => typeof value === "number");
  return values.filter((value, index) => !index || value !== values[index - 1]);
}

/** How much lower the reference is than this run, as a fraction of this run. */
export function savingAgainst(reference: number | null, value: number | null): number | null {
  return reference == null || value == null || value <= 0 ? null : 1 - reference / value;
}
