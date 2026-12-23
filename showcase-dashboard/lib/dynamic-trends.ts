import type { DynamicAttempt, DynamicPoint } from "./dynamic-types";

export type DynamicMetric = "offered" | "scheduled" | "desired" | "ready" | "gpu" | "energy"
  | "power" | "ttft" | "tpot" | "success" | "goodput" | "running" | "waiting";

export function dynamicJoulesPerToken(attempt: DynamicAttempt): number | null {
  const { energyValid, serverOutputTokens, joulesPerOutputToken } = attempt.metrics;
  return energyValid && (serverOutputTokens ?? 0) > 0 && joulesPerOutputToken != null
    && Number.isFinite(joulesPerOutputToken) && joulesPerOutputToken >= 0 ? joulesPerOutputToken : null;
}

export function dynamicReplicaTimeline(attempt: DynamicAttempt): DynamicPoint[] {
  const boundary = attempt.initialObservation;
  if (!boundary || !Number.isFinite(boundary.tSeconds) || boundary.tSeconds >= 0
    || typeof boundary.at !== "string" || attempt.timeline.some(point => point.tSeconds === 0)) return attempt.timeline;
  return [{ ...boundary, tSeconds: 0, sourceTSeconds: boundary.tSeconds }, ...attempt.timeline];
}

export function dynamicTrend(attempt: DynamicAttempt, metric: DynamicMetric): DynamicPoint[] {
  const project = <T extends { tSeconds: number; sourceTSeconds?: number; at?: string | number | null | number[] }>(points: T[], key: keyof T, scale = 1) =>
    points.map(point => {
      const value = point[key];
      return { tSeconds: point.tSeconds, ...(typeof point.at === "string" ? { at: point.at } : {}),
        ...(point.sourceTSeconds == null ? {} : { sourceTSeconds: point.sourceTSeconds }),
        value: typeof value === "number" ? value * scale : null };
    });
  switch (metric) {
    case "offered": return project(attempt.arrivalSeries, "recordedOfferedQps");
    case "scheduled": return project(attempt.arrivalSeries, "scheduledQps");
    case "desired": return project(dynamicReplicaTimeline(attempt), "desiredReplicas");
    case "ready": return project(dynamicReplicaTimeline(attempt), "readyReplicas");
    case "gpu": return project(dynamicReplicaTimeline(attempt), "residentGPUCount");
    case "energy": return attempt.metrics.energyValid ? project(attempt.energySeries.points, "energyJ") : [];
    case "power": return attempt.metrics.energyValid ? project(attempt.energySeries.points, "averageWatts") : [];
    case "running": case "waiting": return project(attempt.serviceSeries, metric);
    default: {
      const key = ({ ttft: "ttftP99Ms", tpot: "tpotP99Ms", success: "successRate", goodput: "goodputRate" } as const)[metric];
      return attempt.qualitySeries.map(point => ({
        tSeconds: point.tSeconds,
        value: point.quality[key] == null ? null : point.quality[key] * (["success", "goodput"].includes(metric) ? 100 : 1),
      }));
    }

  }
}

export function dynamicSampleAt<T extends { tSeconds: number }>(points: T[], seconds: number): T | null {
  if (!Number.isFinite(seconds) || seconds > (points.at(-1)?.tSeconds ?? -Infinity)) return null;
  return points.findLast(point => point.tSeconds <= seconds) ?? null;
}

export function targetQpsAt(attempt: DynamicAttempt, seconds: number): number | null {
  if (!Number.isFinite(seconds) || seconds < 0) return null;
  if (seconds >= attempt.formalSeconds) return 0;
  const stage = attempt.stages.find(value => value.beginSeconds <= seconds && seconds < value.endSeconds);
  return stage ? stage.startQps + (stage.endQps - stage.startQps)
    * (seconds - stage.beginSeconds) / (stage.endSeconds - stage.beginSeconds) : null;
}

export function dynamicDuration(attempts: DynamicAttempt[]): number {
  return Math.max(0, ...attempts.flatMap(attempt => [
    attempt.formalSeconds + attempt.drainSeconds,
    attempt.t0 && attempt.windowEndedAt ? (Date.parse(attempt.windowEndedAt) - Date.parse(attempt.t0)) / 1000 : 0,
    ...attempt.timeline.map(point => point.tSeconds),
  ]));
}

export function targetDemand(attempt: DynamicAttempt): DynamicPoint[] {
  const stages = attempt.stages.flatMap(stage => [
    { tSeconds: stage.beginSeconds, value: stage.startQps },
    { tSeconds: stage.endSeconds, value: stage.endQps },
  ]).filter((point, index, points) => !index || point.tSeconds !== points[index - 1].tSeconds || point.value !== points[index - 1].value);
  return [...stages, { tSeconds: attempt.formalSeconds, value: 0 },
    { tSeconds: dynamicDuration([attempt]), value: 0 }];
}

export function compatibleDynamicAttempts(attempts: DynamicAttempt[]): boolean {
  if (attempts.length < 2 || attempts.some(attempt => !attempt.traceVerified)) return false;
  const signature = (attempt: DynamicAttempt) => JSON.stringify([
    attempt.traceSHA256, attempt.formalTraceID, attempt.formalRequests,
    attempt.deployment, attempt.initialReplicas, attempt.arrivalMode, attempt.slo,
    attempt.stages.map(stage => [stage.name, stage.beginSeconds, stage.endSeconds, stage.startQps, stage.endQps]),
  ]);
  return attempts.every(attempt => signature(attempt) === signature(attempts[0]));
}
