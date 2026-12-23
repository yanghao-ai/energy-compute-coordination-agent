import type { DynamicAttempt, DynamicGroup, DynamicSnapshot } from "./dynamic-types";
import type { RunMetadata } from "./comparison-runs";

export const DYNAMIC_STRATEGY_KEYS = { P: "strategy.acca", F: "dynamic.fixedStrategy", K: "dynamic.queueStrategy", V: "dynamic.kvStrategy",
  A: "dynamic.aibrixStrategy", W: "dynamic.powerStrategy", G: "dynamic.gpuStrategy",
  Z: "dynamic.zeusStrategy", R: "dynamic.priorityStrategy" } as const;
export const DYNAMIC_COMPARISON_LIMIT = 4;

export function dynamicDeploymentKey(deployment: DynamicAttempt["deployment"]): string {
  return JSON.stringify([deployment.clusterID, deployment.namespace, deployment.name, deployment.uid]);
}

export function dynamicCatalogue(snapshot: DynamicSnapshot) {
  return {
    schemaVersion: snapshot.schemaVersion, exportedAt: snapshot.exportedAt, skippedCount: snapshot.skipped.length,
    rounds: snapshot.rounds.filter(round => round.attempts.length).map(round => ({
      id: round.id, comparisonID: round.comparisonID, startedAt: round.startedAt,
      arrivalMode: round.attempts[0].arrivalMode,
      groups: [...new Set(round.attempts.map(attempt => attempt.group))],
      attempts: round.attempts.length,
      runs: round.attempts.map(attempt => ({
        id: attempt.id, roundID: round.id, comparisonID: attempt.comparisonID,
        runID: attempt.runID, group: attempt.group as DynamicGroup,
        startedAt: attempt.t0, deployment: attempt.deployment,
        arrivalMode: attempt.arrivalMode, initialReplicas: attempt.initialReplicas, formalSeconds: attempt.formalSeconds,
        error: attempt.metrics.error, chainPass: attempt.metrics.chainPass,
        energyValid: attempt.metrics.energyValid, sloPass: attempt.metrics.sloPass,
        qpsMin: Math.min(...attempt.stages.flatMap(stage => [stage.startQps, stage.endQps])),
        qpsMax: Math.max(...attempt.stages.flatMap(stage => [stage.startQps, stage.endQps])),
      })),
    })),
  };
}
export type DynamicCatalogue = ReturnType<typeof dynamicCatalogue>;
export type DynamicCandidate = DynamicCatalogue["rounds"][number]["runs"][number];

export function parseDynamicSelection(value: string | null): string[] | null {
  if (!value) return [];
  const ids = value.split(",");
  return ids.length <= DYNAMIC_COMPARISON_LIMIT && new Set(ids).size === ids.length && ids.every(id => /^attempt-[a-f0-9]{64}$/.test(id)) ? ids : null;
}

export interface DynamicCandidateFilters {
  query: string; deployment: string; replicas: string; since: string; until: string; tags?: string[]; group?: string;
}

export function dynamicTimeBoundary(value: string): number {
  if (!/^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}(:\d{2})?$/.test(value)) return NaN;
  return Date.parse(value); // no offset: the reader's own time zone, as every time on the page
}

export function filterDynamicCandidates(runs: DynamicCandidate[], filters: DynamicCandidateFilters,
  names: Record<string, string>, aliases: Record<string, string>, metadata?: RunMetadata) {
  const since = filters.since ? dynamicTimeBoundary(filters.since) : null;
  const until = filters.until ? dynamicTimeBoundary(filters.until) : null;
  return runs.filter(run => {
    const started = run.startedAt && !run.startedAt.startsWith("0001-") ? Date.parse(run.startedAt) : NaN;
    const tagIDs = metadata?.runs[run.id]?.tagIDs ?? metadata?.tags
      .filter(tag => tag.id === `strategy-${run.group.toLowerCase()}`).map(tag => tag.id) ?? [];
    const tagNames = metadata?.tags.filter(tag => tagIDs.includes(tag.id)).map(tag => tag.name) ?? [];
    return (!filters.deployment || dynamicDeploymentKey(run.deployment) === filters.deployment)
    && (!filters.group || run.group === filters.group)
    && (!filters.replicas || run.initialReplicas === Number(filters.replicas))
    && (since === null || Number.isFinite(started) && started >= since)
    && (until === null || Number.isFinite(started) && started <= until)
    && (filters.tags ?? []).every(id => tagIDs.includes(id))
    && (!filters.query.trim() || [run.id, run.runID, run.comparisonID, run.deployment.uid, run.deployment.name, run.deployment.servedModel,
      run.deployment.namespace, run.deployment.clusterID, run.group, names[run.group], aliases[run.id], run.startedAt, ...tagNames]
      .join(" ").toLowerCase().includes(filters.query.trim().toLowerCase()));
  });
}
