export type DynamicGroup = "P" | "F" | "K" | "V" | "A" | "W" | "G" | "Z" | "R";
export type DynamicPoint = { tSeconds: number; sourceTSeconds?: number; [key: string]: number | string | null | number[] | undefined };
export interface DynamicQuality {
  expected: number; completed: number; pending: number;
  successRate: number | null; goodputRate: number | null;
  ttftP99Ms: number | null; tpotP99Ms: number | null;
}
export interface DynamicStage {
  name: string; durationSeconds: number; startQps: number; endQps: number;
  beginSeconds: number; endSeconds: number; quality: DynamicQuality | null;
}
export interface DynamicServicePoint {
  at?: string; tSeconds: number; running: number | null; waiting: number | null;
  quality?: (DynamicQuality & { beginAt?: string; endAt?: string }) | null;
}
export interface DynamicAttempt {
  priorityScheduling?: {
    status: "available" | "unavailable"; reason?: string;
    binSeconds?: number; fixedReplicas?: number; powerLimitWatts?: number; gatewayWaitMs?: number; timeSource?: string;
    replicas?: { uid: string; name: string }[];
    totals?: { live: number; batch: number };
    arrivalSeries?: { tSeconds: number; liveQps: number; batchQps: number }[];
    bins?: Record<"live" | "batch", { beginSeconds: number; endSeconds: number; counts: Record<string, number> }[]>;
  };
  powerControl?: {
    status: "available" | "unavailable";
    initialLimitsWatts: Record<string, number>;
    events: { tSeconds: number; previousLimitsWatts: Record<string, number>; limitsWatts: Record<string, number>;
      kind: "decision" | "restoration"; timeSource: "decision-start" | "restoration-complete" }[];
  };
  id: string; group: DynamicGroup; runID: string; comparisonID: string;
  t0: string | null; initialReplicas: number; finalReplicas: number | null;
  finalReadyReplicas: number | null; formalSeconds: number; drainSeconds: number;
  arrivalMode: string;
  deployment: { clusterID: string; namespace: string; name: string; uid: string; servedModel: string | null };
  slo: { ttftP99MaxMs: number; tpotP99MaxMs: number; minCompletionRate: number; minGoodputRate: number;
    /** Nanoseconds, as in the run's input. */ window: number; step: number };
  control: { scaleUpLookahead: number | null; reevalCooldown: number | null; observationWindow: number | null };
  metrics: {
    chainPass: boolean | null; sloPass: boolean | null; cleanupComplete: boolean | null;
    energyValid: boolean; error: string | null; quality: DynamicQuality | null;
    energyJ: number | null; energyLowerJ: number | null; energyUpperJ: number | null;
    joulesPerOutputToken: number | null; serverOutputTokens: number | null;
  };
  windowStartedAt: string | null; windowEndedAt: string | null;
  timeline: DynamicPoint[]; initialObservation?: DynamicPoint | null; serviceSeries: DynamicServicePoint[];
  energySeries: { status: string; reason: string | null; points: DynamicPoint[] };
  arrivalSeries: DynamicPoint[];
  qualitySeries: { tSeconds: number; beginSeconds: number; quality: DynamicQuality }[];
  stages: DynamicStage[];
  actions: { id: number; fromReplicas: number; toReplicas: number;
    desiredFromT0Seconds: number | null; readyFromT0Seconds: number | null;
    gpuReleaseFromT0Seconds: number | null; status: string }[];
  decisions: { id: number; fromReplicas: number; toReplicas: number; observationAt: string | null;
    observedQps: number | null; predictedQps: number | null; protectedQps: number | null;
    decisionAt: string | null; scaleRequestedAt: string | null; readyObservedAt: string | null; status: string }[];
  evidence: { summarySHA256: string; inputSHA256: string; ledgerSHA256: string | null;
    requestsSHA256: string | null; boundarySHA256: string | null };
  traceVerified: boolean; formalTraceID: string | null; traceSHA256: string | null;
  formalRequests: number | null; recordedRequests: number | null;
}
export interface DynamicRound {
  id: string; comparisonID: string; startedAt: string | null; defaults: string[]; attempts: DynamicAttempt[];
}
export interface DynamicSnapshot {
  schemaVersion: "energyops-dynamic-dashboard-v1"; exportedAt: string; rounds: DynamicRound[];
  skipped: { source: string; reason: string }[];
}
