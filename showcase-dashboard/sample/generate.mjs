// Writes a small snapshot in the exporter's "energyops-dynamic-dashboard-v1" format, so the
// dashboard can be tried without a cluster:
//
//   node sample/generate.mjs sample/dynamic.json
//
// Every number is invented. It says nothing about how the strategies compare on real GPUs.
import { createHash } from "node:crypto";
import { mkdirSync, writeFileSync } from "node:fs";
import path from "node:path";

const output = process.argv[2];
if (!output) throw new Error("usage: node sample/generate.mjs OUTPUT.json");

const sha = text => createHash("sha256").update(text).digest("hex");
const START = Date.parse("2026-01-01T00:00:00Z"), FORMAL = 720, DRAIN = 30, TOKENS_PER_REQUEST = 180;
const slo = { ttftP99MaxMs: 2000, tpotP99MaxMs: 100, minCompletionRate: .99, minGoodputRate: .95,
  window: 60e9, step: 30e9, minRequests: 50 };
const deployment = { clusterID: "synthetic", namespace: "synthetic", name: "synthetic-sample",
  uid: "00000000-0000-4000-8000-000000000001", servedModel: "synthetic-model" };

const stages = [["valley", 0, 180, 6, 6], ["ramp", 180, 300, 6, 24], ["peak", 300, 540, 24, 24],
  ["ramp", 540, 600, 24, 6], ["valley", 600, 720, 6, 6]]
  .map(([name, beginSeconds, endSeconds, startQps, endQps]) => ({ name, durationSeconds: endSeconds - beginSeconds,
    startQps, endQps, beginSeconds, endSeconds, quality: null }));

function qpsAt(t) {
  const stage = stages.find(value => value.beginSeconds <= t && t < value.endSeconds);
  return stage ? stage.startQps + (stage.endQps - stage.startQps) * (t - stage.beginSeconds) / stage.durationSeconds : 0;
}

// Desired replicas over time; the fixed-replica strategies hold their starting count.
const replicas = {
  P: t => t < 60 ? 4 : t < 180 ? 1 : t < 600 ? 3 : 1,
  A: t => t < 90 ? 4 : t < 280 ? 2 : t < 600 ? 4 : 2,
  K: t => t < 330 ? 1 : t < 660 ? 4 : 3,
  W: t => t < 120 ? 4 : t < 300 ? 2 : t < 640 ? 4 : 2,
  V: t => t < 640 ? 4 : 3,
  G: t => t < 310 ? 2 : 4,
  F: () => 4, Z: () => 4, R: () => 4,
};

// Latency follows load per replica but stays within the SLO: the sample ranks nothing.
function quality(expected, load, extra = {}) {
  const pressure = Math.min(1.5, load);
  return { expected, completed: expected, pending: 0, successRate: 1, goodputRate: .995,
    ttftP99Ms: 180 + 400 * pressure ** 3, tpotP99Ms: 22 + 30 * pressure, ...extra };
}

function attempt(group, round, hour, extra = {}) {
  const at = seconds => new Date(START + hour * 3600e3 + seconds * 1000).toISOString();
  const target = replicas[group], load = t => qpsAt(t) / (target(t) * 8);
  const timeline = [], energy = [], service = [], actions = [];
  let joules = 0, tokens = 0, current = target(0);
  for (let t = 5; t <= FORMAL + DRAIN; t += 5) {
    const desired = target(t);
    if (desired !== current) {
      actions.push({ id: actions.length + 1, fromReplicas: current, toReplicas: desired, desiredFromT0Seconds: t,
        readyFromT0Seconds: desired > current ? t + 40 : t + 2, gpuReleaseFromT0Seconds: desired < current ? t + 12 : null,
        status: "completed" });
      current = desired;
    }
    const watts = desired * (70 + (group === "Z" ? 150 : 260) * Math.min(1, load(t)));
    joules += watts * 5;
    tokens += qpsAt(t) * 5 * TOKENS_PER_REQUEST;
    timeline.push({ at: at(t), tSeconds: t, desiredReplicas: desired, readyReplicas: Math.min(desired, target(Math.max(0, t - 40))),
      residentGPUCount: desired, residentGPUCountBounds: [desired, desired] });
    energy.push({ at: at(t), tSeconds: t, energyJ: joules, energyLowerJ: joules * .98, energyUpperJ: joules * 1.02, averageWatts: watts });
    service.push({ at: at(t), tSeconds: t, running: Math.round(qpsAt(t) * 2), waiting: load(t) >= 1 ? 6 : 0,
      observedQps: qpsAt(t), quality: quality(Math.round(qpsAt(t) * 60), load(t), { clientOutputTokens: Math.round(tokens) }) });
  }
  const arrivalSeries = Array.from({ length: FORMAL + DRAIN }, (_, t) => {
    const qps = qpsAt(t) && Math.max(0, Math.round(qpsAt(t) + 3 * Math.sin(t * 1.7)));
    return { tSeconds: t, scheduledQps: qps, recordedOfferedQps: qps };
  });
  const qualitySeries = [];
  for (let t = 60; t <= FORMAL; t += 30) qualitySeries.push({ tSeconds: t, beginSeconds: t - 60, quality: quality(Math.round(qpsAt(t) * 60), load(t)) });
  const requests = arrivalSeries.reduce((sum, point) => sum + point.scheduledQps, 0);
  return {
    id: `attempt-${sha(`${round}/${group}/${hour}`)}`, group, runID: `synthetic-${group.toLowerCase()}-${hour}`, comparisonID: round, t0: at(0),
    initialReplicas: target(0), finalReplicas: current, finalReadyReplicas: current, formalSeconds: FORMAL, drainSeconds: DRAIN,
    arrivalMode: "poisson", deployment, slo, control: { scaleUpLookahead: 60, reevalCooldown: 60, observationWindow: 30 },
    metrics: { chainPass: true, sloPass: true, cleanupComplete: true, energyValid: true, error: null,
      quality: quality(requests, .8), energyJ: joules, energyLowerJ: joules * .98, energyUpperJ: joules * 1.02,
      joulesPerOutputToken: joules / tokens, serverOutputTokens: Math.round(tokens) },
    windowStartedAt: at(-5), windowEndedAt: at(FORMAL + DRAIN), timeline,
    initialObservation: { at: at(-.8), tSeconds: -.8, desiredReplicas: target(0), readyReplicas: target(0), residentGPUCount: target(0), residentGPUCountBounds: null },
    serviceSeries: service, energySeries: { status: "available", reason: null, points: energy }, arrivalSeries, qualitySeries, stages, actions,
    decisions: group !== "P" ? [] : actions.map(({ id, fromReplicas, toReplicas, desiredFromT0Seconds: t, readyFromT0Seconds }) => ({
      id, fromReplicas, toReplicas, observationAt: at(t - 2), observedQps: qpsAt(t), predictedQps: qpsAt(t + 30), protectedQps: qpsAt(t + 30) + 1,
      decisionAt: at(t - 1), scaleRequestedAt: at(t - .5), readyObservedAt: at(readyFromT0Seconds), status: "completed" })),
    evidence: Object.fromEntries(["summary", "input", "ledger", "requests", "boundary"].map(name => [`${name}SHA256`, sha(`${round}/${group}/${name}`)])),
    traceVerified: true, formalTraceID: `${round}-trace`, traceSHA256: sha(round), formalRequests: requests, recordedRequests: requests, ...extra,
  };
}

const limits = watts => Object.fromEntries([1, 2, 3, 4].map(n => [`GPU-00000000-0000-4000-8000-00000000000${n}`, watts]));
const powerControl = { status: "available", initialLimitsWatts: limits(400), events: [
  { tSeconds: 3, previousLimitsWatts: limits(400), limitsWatts: limits(300), kind: "decision", timeSource: "decision-start" },
  { tSeconds: 733, previousLimitsWatts: limits(300), limitsWatts: limits(400), kind: "restoration", timeSource: "restoration-complete" }] };

const pods = [1, 2, 3, 4].map(n => ({ uid: `00000000-0000-4000-8000-00000000010${n}`, name: `synthetic-sample-${n}` }));
const requestsPerPod = share => Array.from({ length: (FORMAL + DRAIN) / 30 }, (_, bin) => ({ beginSeconds: bin * 30, endSeconds: (bin + 1) * 30,
  counts: Object.fromEntries(pods.map(pod => [pod.uid, Math.round(share * qpsAt(bin * 30) * 30 / pods.length)])) }));
const arrivals = Array.from({ length: FORMAL }, (_, t) => ({ tSeconds: t, liveQps: Math.round(qpsAt(t) * .7), batchQps: Math.round(qpsAt(t) * .3) }));
const priorityScheduling = { status: "available", binSeconds: 30, fixedReplicas: pods.length, powerLimitWatts: 400, gatewayWaitMs: 0,
  timeSource: "synthetic", replicas: pods, arrivalSeries: arrivals, bins: { live: requestsPerPod(.7), batch: requestsPerPod(.3) },
  totals: { live: arrivals.reduce((sum, point) => sum + point.liveQps, 0), batch: arrivals.reduce((sum, point) => sum + point.batchQps, 0) } };

const failed = attempt("K", "synthetic-round-4", 12);
Object.assign(failed.metrics, { error: "synthetic failure: the target Deployment was not Ready", sloPass: false, energyValid: false, energyJ: null, joulesPerOutputToken: null });

const rounds = Object.entries({
  "synthetic-round-1": ["P", "A", "K", "W", "V", "G", "F"].map((group, hour) => attempt(group, "synthetic-round-1", hour)),
  "synthetic-round-2": [attempt("Z", "synthetic-round-2", 8, { powerControl })],
  "synthetic-round-3": [attempt("R", "synthetic-round-3", 10, { priorityScheduling })],
  "synthetic-round-4": [failed],
}).map(([comparisonID, attempts]) => ({ id: `dynamic-${sha(comparisonID)}`, comparisonID, attempts, startedAt: attempts[0].t0,
  defaults: attempts.slice(0, 4).map(value => value.id) })).reverse();

mkdirSync(path.dirname(path.resolve(output)), { recursive: true });
writeFileSync(output, JSON.stringify({ schemaVersion: "energyops-dynamic-dashboard-v1", exportedAt: "2026-01-02T00:00:00+00:00", rounds, skipped: [] }));
