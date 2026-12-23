import { dynamicReplicaTimeline, dynamicTrend } from "@/lib/dynamic-trends";
import type { DynamicAttempt } from "@/lib/dynamic-types";
import type { Pt } from "@/components/charts/util";

/** Trailing window for the rate lines; the power line uses the same one, so power ÷ token rate = J/token on the chart. */
export const RATE_WINDOW = 30;

type Sample = { t: number; v: number };

/** Cumulative output tokens of finished requests (client side), from t0. */
function tokens(attempt: DynamicAttempt): Sample[] {
  return attempt.serviceSeries
    .map(point => ({ t: point.tSeconds, v: (point.quality as { clientOutputTokens?: number } | null | undefined)?.clientOutputTokens }))
    .filter((point): point is Sample => typeof point.v === "number" && Number.isFinite(point.v));
}

function energy(attempt: DynamicAttempt): Sample[] {
  return dynamicTrend(attempt, "energy")
    .map(point => ({ t: point.tSeconds, v: point.value }))
    .filter((point): point is Sample => typeof point.v === "number" && Number.isFinite(point.v));
}

/** Linear interpolation of a cumulative counter; null outside its samples. */
function at(samples: Sample[], t: number): number | null {
  if (!samples.length || t < samples[0].t || t > samples[samples.length - 1].t) return null;
  let low = 0, high = samples.length - 1;
  while (high - low > 1) { const middle = (low + high) >> 1; if (samples[middle].t <= t) low = middle; else high = middle; }
  const a = samples[low], b = samples[high];
  return b.t === a.t ? a.v : a.v + (b.v - a.v) * (t - a.t) / (b.t - a.t);
}

/** Change of a counter over the trailing window ending at each sample; the first third of a window is left blank. */
function trailing(samples: Sample[], window: number) {
  return samples.map(point => {
    const from = Math.max(samples[0]?.t ?? 0, point.t - window);
    return { t: point.t, from, span: point.t - from, delta: point.v - (at(samples, from) ?? point.v) };
  });
}

/** Output tokens per second over the trailing window, while load is applied. */
export function tokenRate(attempt: DynamicAttempt, window = RATE_WINDOW): Pt[] {
  return trailing(tokens(attempt), window).filter(point => point.t <= attempt.formalSeconds)
    .map(point => ({ t: point.t, v: point.span >= window / 3 ? point.delta / point.span : null }));
}

/**
 * J/token over the trailing window: GPU energy used in the window ÷ output tokens finished in it.
 * Drawn only while load is applied; once it stops, tokens dry up and the ratio says nothing.
 */
export function windowJoulesPerToken(attempt: DynamicAttempt, window = RATE_WINDOW): Pt[] {
  if (!attempt.metrics.energyValid) return [];
  const used = tokens(attempt);
  if (!used.length) return [];
  return trailing(energy(attempt), window).filter(point => point.t <= attempt.formalSeconds).map(point => {
    const now = at(used, point.t), then = at(used, point.from);
    const made = now == null || then == null ? 0 : now - then;
    return { t: point.t, v: point.span >= window / 3 && made > 0 ? point.delta / made : null };
  });
}

/**
 * GPU time held by the deployment: resident GPU count integrated over the replica timeline (GPU·s).
 * The few seconds where the count is unknown mid-transition take the middle of the recorded bounds.
 */
export function gpuSeconds(attempt: DynamicAttempt): number | null {
  const timeline = dynamicReplicaTimeline(attempt);
  if (timeline.length < 2) return null;
  let total = 0;
  for (let index = 0; index < timeline.length - 1; index++) {
    const point = timeline[index], span = timeline[index + 1].tSeconds - point.tSeconds;
    const bounds = point.residentGPUCountBounds;
    const count = typeof point.residentGPUCount === "number" ? point.residentGPUCount
      : Array.isArray(bounds) && bounds.length === 2 ? (bounds[0] + bounds[1]) / 2 : null;
    if (count == null) return null;
    total += count * span;
  }
  return total;
}
