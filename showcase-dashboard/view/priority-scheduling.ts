import type { DynamicAttempt } from "@/lib/dynamic-types";

export interface SchedulingLane {
  id: string; run: string; runName?: string; name: string; available: boolean; total: number | null;
  color?: string; dash?: string;
  replicas: { uid: string; name: string; color: string; label: string }[];
  bins: { beginSeconds: number; endSeconds: number; counts: Record<string, number> }[];
}

export interface SchedulingLaneLayout {
  lane: SchedulingLane; top: number;
  header?: { top: number; lines: string[] };
}

export function schedulingLayout(lanes: SchedulingLane[], top: number, laneHeight: number, gap: number, groupGap: number, labelWidth: number) {
  let next = top;
  const items: SchedulingLaneLayout[] = lanes.map((lane, index) => {
    let header: SchedulingLaneLayout["header"];
    if (!index || lanes[index - 1].run !== lane.run) {
      if (index) next += groupGap;
      const lines: string[] = [];
      let line = "", units = 0;
      const limit = Math.max(4, Math.floor(labelWidth / 8));
      for (const char of lane.runName ?? lane.run) {
        const width = char.codePointAt(0)! > 127 ? 2 : 1;
        if (units + width > limit && line) { lines.push(line); line = ""; units = 0; }
        line += char; units += width;
      }
      if (line) lines.push(line);
      header = { top: next, lines };
      next += Math.max(1, lines.length) * 17 + 12;
    }
    const item = { lane, top: next, ...(header ? { header } : {}) };
    next += laneHeight + gap;
    return item;
  });
  return { items, height: next - top };
}

export type ResourceLaneBlock =
  | { kind: "replica" | "power"; run: string; index: number; top: number }
  | { kind: "priority"; run: string; top: number; layout: SchedulingLaneLayout[] };

export function resourceLaneLayout({ order, lanes, powerLanes, priorityLanes, top, laneHeight, powerHeight,
  priorityHeight, gap, groupGap, labelWidth }: {
  order: string[]; lanes: { id: string }[]; powerLanes: { id: string; run?: string }[];
  priorityLanes: SchedulingLane[]; top: number; laneHeight: number; powerHeight: number;
  priorityHeight: number; gap: number; groupGap: number; labelWidth: number;
}) {
  const items: ResourceLaneBlock[] = [], replicaTops: number[] = [], powerTops: number[] = [];
  let next = top;
  const runs = new Set([...order, ...priorityLanes.map(lane => lane.run), ...lanes.map(lane => lane.id),
    ...powerLanes.map(lane => lane.run ?? lane.id)]);
  for (const run of runs) {
    const priority = priorityLanes.filter(lane => lane.run === run);
    if (priority.length) {
      if (items.at(-1)?.kind === "priority") next += groupGap;
      const layout = schedulingLayout(priority, next, priorityHeight, gap, groupGap, labelWidth);
      items.push({ kind: "priority", run, top: next, layout: layout.items });
      next += layout.height;
    }
    lanes.forEach((lane, index) => {
      if (lane.id !== run) return;
      replicaTops[index] = next;
      items.push({ kind: "replica", run, index, top: next });
      next += laneHeight + gap;
    });
    powerLanes.forEach((lane, index) => {
      if ((lane.run ?? lane.id) !== run) return;
      powerTops[index] = next;
      items.push({ kind: "power", run, index, top: next });
      next += powerHeight + gap;
    });
  }
  return { items, replicaTops, powerTops, priorityItems: items.flatMap(item => item.kind === "priority" ? item.layout : []),
    height: Math.max(0, next - top - gap) };
}

const COLORS = ["#2841b9", "#10703a", "#b48710", "#890076"];

export function schedulingLanes(attempt: DynamicAttempt, names: [string, string], replicaLabel: (index: number) => string,
  runName = attempt.runID): SchedulingLane[] {
  const data = attempt.priorityScheduling;
  const available = data?.status === "available" && !!data.replicas && !!data.bins && !!data.totals;
  const replicas = available ? data.replicas!.map((replica, index) => ({
    ...replica, color: COLORS[index % COLORS.length], label: replicaLabel(index + 1),
  })) : [];
  return (["live", "batch"] as const).map((kind, index) => ({
    id: `${attempt.id}-${kind}`, run: attempt.id, runName, name: names[index], available,
    replicas, bins: available ? data.bins![kind] : [], total: available ? data.totals![kind] : null,
  }));
}

export function schedulingBinAt(lane: SchedulingLane, seconds: number) {
  return lane.bins.find(bin => bin.beginSeconds <= seconds && seconds < bin.endSeconds) ?? null;
}
