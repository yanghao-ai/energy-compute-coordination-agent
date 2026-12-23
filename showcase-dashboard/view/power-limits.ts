import type { DynamicAttempt } from "@/lib/dynamic-types";

export function powerLimitGroups(attempt: DynamicAttempt, end: number) {
  const control = attempt.powerControl;
  if (control?.status !== "available") return [];
  const groups = new Map<string, { gpuUUIDs: string[]; points: { t: number; v: number }[] }>();
  for (const [uuid, original] of Object.entries(control.initialLimitsWatts)) {
    const before = control.events.filter(event => event.tSeconds < 0).at(-1);
    const points = [{ t: 0, v: before?.limitsWatts[uuid] ?? original },
      ...control.events.filter(event => event.tSeconds >= 0 && event.tSeconds <= end)
        .map(event => ({ t: event.tSeconds, v: event.limitsWatts[uuid] }))];
    points.push({ t: end, v: points.at(-1)!.v });
    const key = JSON.stringify(points);
    const group = groups.get(key) ?? { gpuUUIDs: [], points };
    group.gpuUUIDs.push(uuid);
    groups.set(key, group);
  }
  return [...groups.values()];
}
