"use client";

import { useMemo, useState } from "react";
import { scaleLinear } from "d3-scale";
import { area, curveLinear, curveStepAfter, line } from "d3-shape";
import { useI18n } from "@/components/I18nProvider";
import { cursorStore, hoverStore, useFocus, useStore } from "@/view/store";
import { axisNumber, sampleAt, Swatch, useCursorHandlers, usePlotWidth, valueOf } from "./util";
import type { Pt, Series } from "./util";
import type { Mark } from "./TimeChart";
import { PriorityLanes, PriorityTip } from "./PriorityLanes";
import type { ResourceLaneBlock, SchedulingLane } from "@/view/priority-scheduling";
import { resourceLaneLayout } from "@/view/priority-scheduling";

export interface Lane {
  id: string; name: string; color: string; dash?: string;
  path: number[];
  desired: Pt[]; ready: Pt[]; gpu: Pt[];
}

interface Props {
  id: string;
  title: string;
  lanes: Lane[];
  runOrder: string[];
  powerLanes?: (Series & { unit?: string })[];
  priorityLanes?: SchedulingLane[];
  /** Load lines drawn above the lanes: configured target, planned and recorded QPS. */
  load: Series[];
  end: number;
  marks: Mark[];
  /** One method sentence under the chart. */
  note?: string;
  words: { load: string; desired: string; ready: string; pending: string; gpu: string; gpuStart: string; replicas: string; target: string; scheduled: string; recorded: string; power: string; unavailablePower: string };
}

const GPU_INK = "#3d4358";

/** Step values of desired and Ready on one time base: lo = Ready, hi = desired where it is above Ready. */
function pendingSteps(desired: Pt[], ready: Pt[], end: number): { t: number; lo: number; hi: number }[] {
  const times = [...new Set([...desired, ...ready].map(point => point.t))].sort((a, b) => a - b);
  return [...times, end].map(t => {
    const want = sampleAt(desired, t)?.v ?? desired.at(-1)?.v ?? null, have = sampleAt(ready, t)?.v ?? ready.at(-1)?.v ?? 0;
    return { t, lo: have ?? 0, hi: want != null && want > (have ?? 0) ? want : have ?? 0 };
  });
}

function Hatch({ id, color }: { id: string; color: string }) {
  return <pattern id={id} width="6" height="6" patternUnits="userSpaceOnUse" patternTransform="rotate(45)">
    <line x1="0" y1="0" x2="0" y2="6" stroke={color} strokeWidth="1.6" />
  </pattern>;
}

/**
 * Load on top, one lane per run underneath, all on one time axis. Each lane
 * carries three replica series: desired (line), Ready (filled) and resident
 * GPUs (dotted).
 * The filled area is replica-time actually held, which is what the energy
 * figures follow.
 */
export function ReplicaLanes({ id, title, lanes, runOrder, powerLanes = [], priorityLanes = [], load, end, marks, note, words }: Props) {
  const { number } = useI18n();
  const [ref, width] = usePlotWidth<HTMLDivElement>();
  const focus = useFocus();
  const [priorityHover, setPriorityHover] = useState<string | null>(null);

  const single = lanes.length + powerLanes.length === 1;
  const gutter = width >= 760 || powerLanes.length || priorityLanes.length ? 178 : 132;
  const loadH = 108, laneH = single ? 132 : lanes.length > 4 ? 46 : 58, laneGap = 12, axisH = 24, top = 20;
  const plot = { left: gutter, right: Math.max(gutter + 10, width - 14) };
  const resourceTop = top + loadH + 18;
  const priorityH = 112, priorityGroupGap = 24;
  const powerH = Math.max(single ? 132 : 124,
    ...powerLanes.map(lane => Math.ceil(lane.name.length / 12) * 17 + 48));
  const resourceLayout = resourceLaneLayout({ order: runOrder, lanes, powerLanes, priorityLanes, top: resourceTop,
    laneHeight: laneH, powerHeight: powerH, priorityHeight: priorityH, gap: laneGap,
    groupGap: priorityGroupGap, labelWidth: gutter - 55 });
  const laneTop = (index: number) => resourceLayout.replicaTops[index];
  const height = resourceTop + resourceLayout.height + axisH;

  const x = useMemo(() => scaleLinear().domain([0, Math.max(end, 1)]).range([plot.left, plot.right]), [end, plot.left, plot.right]);
  const maxQps = useMemo(() => Math.max(1, ...load.flatMap(item => (item.draw ?? item.points).map(point => point.v ?? 0))), [load]);
  const yLoad = useMemo(() => scaleLinear().domain([0, maxQps * 1.05]).range([top + loadH, top]).nice(3), [maxQps]);
  const maxReplicas = useMemo(() => Math.max(1, ...lanes.flatMap(lane => [...lane.desired, ...lane.ready, ...lane.gpu].map(point => point.v ?? 0))), [lanes]);
  const yLane = (index: number) => scaleLinear().domain([0, maxReplicas]).range([laneTop(index) + laneH, laneTop(index) + 6]);
  const maxPower = Math.max(1, ...powerLanes.flatMap(lane => lane.points.map(point => point.v ?? 0)));
  const maxLimit = Math.max(1, ...powerLanes.filter(lane => lane.unit).flatMap(lane => lane.points.map(point => point.v ?? 0)));
  const maxAssigned = Math.max(1, ...priorityLanes.flatMap(lane =>
    lane.bins.map(bin => Object.values(bin.counts).reduce((sum, value) => sum + value, 0))));
  const yPower = (index: number) => scaleLinear().domain([0, (powerLanes[index].unit ? maxLimit : maxPower) * 1.05])
    .range([resourceLayout.powerTops[index] + powerH, resourceLayout.powerTops[index] + 6]).nice(3);

  const xTicks = x.ticks(Math.max(3, Math.min(8, Math.floor((plot.right - plot.left) / 84))));
  const loadPaths = useMemo(() => load.map(item => ({ item,
    d: line<Pt>().defined(point => point.v != null).x(point => x(point.t)).y(point => yLoad(point.v as number)).curve(curveLinear)(item.draw ?? item.points) ?? "" })), [load, x, yLoad]);
  const handlers = useCursorHandlers(id, px => Math.min(end, Math.max(0, x.invert(px + plot.left))));
  // The arrow comes from the CJK face and is a full em wide, so long paths wrap inside the gutter.
  const perLine = gutter >= 178 ? 8 : 6, maxLines = single ? 4 : 2;
  const pathLines = (path: number[]) => {
    const lines: string[] = [];
    for (let i = 0; i < path.length && lines.length < maxLines; i += perLine)
      lines.push(`${i ? "→" : ""}${path.slice(i, i + perLine).join("→")}${i + perLine < path.length && lines.length === maxLines - 1 ? "→…" : ""}`);
    return lines;
  };

  return <section className="panel" aria-label={title}>
    <header className="panel-h">
      <h3>{title}</h3>
      <div className="end">
        <span className="keyline"><Swatch color="var(--ink)" width={1.75} />{words.target}</span>
        <span className="keyline"><Swatch color="#7b8296" dash="3 3" width={1.5} />{words.recorded}</span>
        {priorityLanes.length > 0 && load.filter(item => /-(live|batch)-offered$/.test(item.id)).map(item =>
          <span key={item.id} className="keyline"><Swatch color={item.color} width={1.5} />{item.name}</span>)}
        {lanes.length > 0 && <><span className="keyline"><Swatch color="var(--text-2)" width={2.25} />{words.desired}</span>
        <span className="keyline"><svg className="swatch" width="16" height="10" aria-hidden="true"><rect x="1" y="1" width="14" height="8" fill="var(--text-2)" opacity="0.2" /></svg>{words.ready}</span>
        <span className="keyline"><svg className="swatch" width="16" height="10" aria-hidden="true"><defs><Hatch id={`${id}-hatch-key`} color="var(--text-2)" /></defs>
          <rect x="1" y="1" width="14" height="8" fill={`url(#${id}-hatch-key)`} /></svg>{words.pending}</span>
        <span className="keyline"><Swatch color={GPU_INK} dash="1.5 3" width={1.5} />{words.gpu}</span></>}
        {powerLanes.length > 0 && <span className="keyline"><Swatch color="var(--text-2)" width={2} />{words.power} · {powerLanes.every(lane => lane.unit) ? "W/GPU" : "W"}</span>}
        {priorityLanes[0]?.replicas.map(replica => <span key={replica.uid} className="keyline" title={`${replica.name} · ${replica.uid}`}>
          <Swatch color={replica.color} width={3} />{replica.label}</span>)}
        {lanes.some(lane => lane.gpu.some(point => point.t === 0 && point.v != null)) && <span className="keyline">
          <svg className="swatch" width="12" height="10" aria-hidden="true"><circle cx="6" cy="5" r="3.5" fill="none" stroke={GPU_INK} strokeWidth="1.5" /></svg>{words.gpuStart}</span>}
      </div>
    </header>
    <div className="panel-b">
      <div className="plot" ref={ref} style={{ height }}>
        {width > 0 && <>
          <svg width={width} height={height} role="img" aria-label={title}>
            <defs>{lanes.map((lane, index) => <Hatch key={lane.id} id={`${id}-hatch-${index}`} color={lane.color} />)}</defs>
            {/* Load */}
            <text className="lane-name" x={0} y={top + 12}>{words.load}</text>
            <text className="lane-cap" x={0} y={top + 30}>QPS</text>
            {yLoad.ticks(3).map(value => <g key={value}>
              <line x1={plot.left} x2={plot.right} y1={yLoad(value)} y2={yLoad(value)} stroke="var(--grid)" />
              <text className="tick-label" x={plot.left - 8} y={yLoad(value)} dy="0.32em" textAnchor="end">{axisNumber(value, maxQps)}</text>
            </g>)}
            <line x1={plot.left} x2={plot.right} y1={top + loadH} y2={top + loadH} stroke="var(--line-2)" />
            {loadPaths.map(({ item, d }) => <path key={item.id} d={d} fill="none" stroke={item.color} strokeWidth={item.width ?? 1.5}
              strokeDasharray={item.dash} strokeLinejoin="round"
              opacity={(item.opacity ?? 1) * (focus && item.run && item.run !== focus ? 0.15 : 1)} />)}

            {resourceLayout.items.map(block => {
              if (block.kind === "priority") return <g key={block.run} data-resource-run={block.run} data-resource-kind="priority">
                <PriorityLanes layout={block.layout} laneHeight={priorityH} max={maxAssigned}
                  x={x} left={plot.left} right={plot.right} focus={focus} />
              </g>;
              const { index } = block;
              if (block.kind === "replica") {
                const lane = lanes[index];
                const y = yLane(index), base = laneTop(index) + laneH, t0 = laneTop(index);
                const step = line<Pt>().defined(point => point.v != null).x(point => x(point.t)).y(point => y(point.v as number)).curve(curveStepAfter);
                const fill = area<Pt>().defined(point => point.v != null).x(point => x(point.t)).y0(base).y1(point => y(point.v as number)).curve(curveStepAfter);
                const closed = (points: Pt[]) => points.length ? [...points, { t: end, v: points.at(-1)!.v }] : points;
                return <g key={lane.id} data-resource-run={lane.id} data-resource-kind="replica" opacity={focus && focus !== lane.id ? 0.28 : 1}>
                  <line x1={0} x2={plot.right} y1={t0 - laneGap / 2} y2={t0 - laneGap / 2} stroke="var(--grid)" />
                  <line x1={2} x2={18} y1={t0 + 9} y2={t0 + 9} stroke={lane.color} strokeWidth={3} strokeLinecap="round" strokeDasharray={lane.dash} />
                  <text className="lane-name" x={25} y={t0 + 13}>{lane.name}</text>
                  {pathLines(lane.path).map((text, row) => <text key={row} className="lane-path" x={2} y={t0 + 32 + row * 16}>{text}</text>)}
                  {Array.from({ length: maxReplicas <= 8 ? maxReplicas : 0 }, (_, value) => value + 1).map(value =>
                    <line key={value} x1={plot.left} x2={plot.right} y1={y(value)} y2={y(value)} stroke="var(--grid)" />)}
                  {[0, maxReplicas].map(value => <text key={value} className="tick-label" x={plot.left - 8} y={y(value)} dy="0.32em" textAnchor="end">{value}</text>)}
                  <path d={fill(closed(lane.ready)) ?? ""} fill={lane.color} opacity={0.17} />
                  <path d={area<{ t: number; lo: number; hi: number }>().x(point => x(point.t)).y0(point => y(point.lo)).y1(point => y(point.hi))
                    .curve(curveStepAfter)(pendingSteps(lane.desired, lane.ready, end)) ?? ""} fill={`url(#${id}-hatch-${index})`} opacity={0.55} />
                  <line x1={plot.left} x2={plot.right} y1={base} y2={base} stroke="var(--line-2)" />
                  <path d={step(closed(lane.gpu)) ?? ""} fill="none" stroke={GPU_INK} strokeWidth={1.5} strokeDasharray="1.5 3.5" strokeLinecap="round" />
                  <path d={step(closed(lane.desired)) ?? ""} fill="none" stroke={lane.color} strokeWidth={2.25} strokeLinejoin="round" />
                  {/* The resident-GPU count actually observed at 0 s, as a ring; a gap in the dotted line is a span where it is not known. */}
                  {(() => { const first = lane.gpu.find(point => point.t === 0 && point.v != null);
                    return first ? <circle cx={x(0)} cy={y(first.v as number)} r={4} fill="var(--panel)" stroke={GPU_INK} strokeWidth={1.5} /> : null; })()}
                </g>;
              }
              const lane = powerLanes[index];
              const y = yPower(index), start = block.top;
              const characters = Math.max(8, Math.floor((gutter - 72) / 7));
              const chunks = lane.name.match(new RegExp(`.{1,${characters}}(?:\\s|$)|\\S{1,${characters}}`, "g")) ?? [lane.name];
              return <g key={lane.id} data-resource-run={block.run} data-resource-kind="power" data-power-lane={!lane.unit ? lane.id : undefined} data-power-limit-lane={lane.unit ? lane.id : undefined}
                opacity={focus && focus !== (lane.run ?? lane.id) ? 0.28 : 1}>
                <line x1={0} x2={plot.right} y1={start - laneGap / 2} y2={start - laneGap / 2} stroke="var(--grid)" />
                <line x1={2} x2={18} y1={start + 9} y2={start + 9} stroke={lane.color} strokeWidth={3} />
                {chunks.map((name, row) => <text key={row} className="lane-name" x={25} y={start + 13 + row * 17}>{name.trim()}</text>)}
                <text className="lane-cap" x={2} y={start + 30 + chunks.length * 17}>{lane.unit ?? "W"}</text>
                {y.ticks(3).map(value => <g key={value}>
                  <line x1={plot.left} x2={plot.right} y1={y(value)} y2={y(value)} stroke="var(--grid)" />
                  <text className="tick-label" x={plot.left - 8} y={y(value)} dy="0.32em" textAnchor="end">{axisNumber(value, maxPower)}</text>
                </g>)}
                <path d={line<Pt>().defined(point => point.v != null).x(point => x(point.t)).y(point => y(point.v as number))
                  .curve(lane.step ? curveStepAfter : curveLinear)(lane.points) ?? ""} fill="none" stroke={lane.color} strokeWidth={2} strokeDasharray={lane.dash} />
                {!lane.points.some(point => point.v != null) && <text className="lane-cap"
                  x={(plot.left + plot.right) / 2} y={start + powerH / 2} textAnchor="middle">{words.unavailablePower}</text>}
              </g>;
            })}

            {marks.map(mark => <g key={mark.label}>
              <line x1={x(mark.t)} x2={x(mark.t)} y1={top - 4} y2={height - axisH} stroke="var(--line-2)" strokeDasharray="2 3" />
              <text className="mark-label" x={x(mark.t)} y={top - 8} textAnchor="middle">{mark.label}</text>
            </g>)}
            {xTicks.map(value => <text key={value} className="tick-label" x={x(value)} y={height - 6} textAnchor="middle">{value}s</text>)}

            <LaneCursor id={id} lanes={lanes} powerLanes={powerLanes} yPower={yPower} load={load} x={x} yLoad={yLoad} yLane={yLane} top={top} bottom={height - axisH} end={end} />
            <rect className="hit" x={plot.left} y={0} width={Math.max(0, plot.right - plot.left)} height={height} fill="transparent"
              onPointerMove={event => {
                handlers.onPointerMove(event);
                const py = event.clientY - event.currentTarget.getBoundingClientRect().top;
                const item = resourceLayout.priorityItems.find(item => py >= item.top && py <= item.top + priorityH);
                setPriorityHover(item?.lane.id ?? null);
              }} onPointerLeave={() => { handlers.onPointerLeave(); setPriorityHover(null); }} />
          </svg>
          <LaneTip id={id} lanes={lanes} powerLanes={powerLanes} layout={resourceLayout.items} priorityHover={priorityHover}
            load={load} x={x} width={width} end={end} words={words} number={number} />
        </>}
      </div>
    </div>
    {note && <p className="source">{note}</p>}
  </section>;
}

/** Same crosshair rule as TimeChart: dark line and full dots on the hovered chart, lighter line and small dots elsewhere. */
function LaneCursor({ id, lanes, powerLanes, yPower, load, x, yLoad, yLane, top, bottom, end }: {
  id: string; lanes: Lane[]; load: Series[]; x: (value: number) => number; yLoad: (value: number) => number;
  powerLanes: Series[]; yPower: (index: number) => (value: number) => number;
  yLane: (index: number) => (value: number) => number; top: number; bottom: number; end: number;
}) {
  const cursor = useStore(cursorStore);
  const hover = useStore(hoverStore);
  if (cursor == null || cursor > end) return null;
  const px = x(cursor), active = hover === id, r = active ? 3.5 : 2.5, ring = active ? 1.5 : 1;
  const target = load.find(item => item.valueAt);
  const demand = target ? valueOf(target, cursor) : null;
  return <g pointerEvents="none">
    <line x1={px} x2={px} y1={top} y2={bottom} stroke={active ? "var(--ink)" : "var(--text-2)"} strokeWidth={1} opacity={active ? 1 : 0.7} />
    {demand != null && <circle cx={px} cy={yLoad(demand)} r={r} fill="var(--ink)" stroke="#fff" strokeWidth={ring} />}
    {lanes.map((lane, index) => {
      const value = sampleAt(lane.desired, cursor)?.v;
      return value == null ? null : <circle key={lane.id} cx={px} cy={yLane(index)(value)} r={r} fill={lane.color} stroke="#fff" strokeWidth={ring} />;
    })}
    {powerLanes.map((lane, index) => {
      const value = valueOf(lane, cursor);
      return value == null ? null : <circle key={lane.id} cx={px} cy={yPower(index)(value)} r={r} fill={lane.color} stroke="#fff" strokeWidth={ring} />;
    })}
  </g>;
}

function LaneTip({ id, lanes, powerLanes, layout, priorityHover, load, x, width, end, words, number }: {
  id: string; lanes: Lane[]; load: Series[]; x: (value: number) => number; width: number; end: number;
  powerLanes: (Series & { unit?: string })[];
  layout: ResourceLaneBlock[]; priorityHover: string | null;
  words: Props["words"]; number: (value: number | null | undefined, digits?: number) => string;
}) {
  const cursor = useStore(cursorStore);
  const hover = useStore(hoverStore);
  if (hover !== id || cursor == null || cursor > end) return null;
  const px = x(cursor);
  const side = px > width / 2 ? { right: width - px + 12 } : { left: px + 12 };
  const shared = load.filter(item => !item.run);
  return <div className="tip" role="status" style={side}>
    <div className="tip-t">t0 + {number(cursor, 1)} s</div>
    {shared.map(item => <div key={item.id} className="tip-r">
      <Swatch color={item.color} dash={item.dash} width={2} /><span>{item.name}</span><b>{number(valueOf(item, cursor))} QPS</b>
    </div>)}
    {layout.some(block => block.kind === "priority") && load.filter(item => item.run && item.bucket).map(item => <div key={item.id} className="tip-r">
      <Swatch color={item.color} width={2} /><span>{item.name}</span><b>{number(valueOf(item, cursor))} QPS</b>
    </div>)}
    {layout.map(block => {
      if (block.kind === "priority") return block.layout.filter(item => item.lane.id === priorityHover)
        .map(({ lane }) => <PriorityTip key={lane.id} lane={lane} seconds={cursor} />);
      if (block.kind === "replica") {
        const lane = lanes[block.index];
        const recorded = load.find(item => item.run === lane.id && item.bucket);
        const at = (points: Pt[]) => number(sampleAt(points, cursor)?.v, 0);
        return <div key={lane.id} className="tip-r">
          <Swatch color={lane.color} dash={lane.dash} width={2} /><span>{lane.name}</span>
          <b>{at(lane.desired)} / {at(lane.ready)} / {at(lane.gpu)}</b>
          {recorded && lanes.length === 1 && <div className="tip-sub">{words.recorded} {number(valueOf(recorded, cursor))} QPS</div>}
        </div>;
      }
      const lane = powerLanes[block.index];
      return <div key={lane.id} className="tip-r">
        <Swatch color={lane.color} width={2} /><span>{lane.name}</span><b>{number(valueOf(lane, cursor), 1)} {lane.unit ?? "W"}</b>
      </div>;
    })}
    {!lanes.length && powerLanes.length === 1 && load.filter(item => item.run === powerLanes[0].id && item.bucket)
      .map(item => <div key={item.id} className="tip-sub">{words.recorded} {number(valueOf(item, cursor))} QPS</div>)}
    {lanes.length > 0 && <div className="tip-sub" style={{ gridColumn: "auto", marginTop: 4 }}>{words.desired} / {words.ready} / {words.gpu}</div>}
  </div>;
}
