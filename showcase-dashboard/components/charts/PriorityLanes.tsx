"use client";

import { scaleLinear } from "d3-scale";
import { useI18n } from "@/components/I18nProvider";
import { cursorStore, useStore } from "@/view/store";
import { schedulingBinAt } from "@/view/priority-scheduling";
import type { SchedulingLane, SchedulingLaneLayout } from "@/view/priority-scheduling";
import { Swatch } from "./util";

export function PriorityLanes({ layout, laneHeight, max, x, left, right, focus }: {
  layout: SchedulingLaneLayout[]; laneHeight: number; max: number;
  x: (seconds: number) => number; left: number; right: number; focus: string | null;
}) {
  const { t, number } = useI18n();
  const cursor = useStore(cursorStore);
  return <>{layout.map(({ lane, top: start, header }, index) => {
    const bottom = start + laneHeight;
    const y = scaleLinear().domain([0, max]).range([bottom, start + 8]);
    const words = lane.name.split(" · ");
    return <g key={lane.id} data-scheduling-lane={lane.id} aria-label={lane.name}
      opacity={focus && focus !== lane.run ? .28 : 1}>
      {header && <g data-priority-run-header={lane.run} aria-label={lane.runName}>
        <line x1={0} x2={right} y1={header.top - 6} y2={header.top - 6} stroke="var(--grid)" />
        <line data-priority-run-swatch x1={2} x2={18} y1={header.top + 9} y2={header.top + 9}
          stroke={lane.color ?? "#795548"} strokeWidth={3} strokeLinecap="round" strokeDasharray={lane.dash} />
        <text data-priority-run-name className="lane-name" x={25} y={header.top + 13}>
          <title>{lane.runName}</title>
          {header.lines.map((line, row) => <tspan key={row} x={25} dy={row ? 17 : 0}>{line}</tspan>)}
        </text>
        <path data-priority-children d={`M10,${start - 6}V${layout[index + 1]?.lane.run === lane.run ? layout[index + 1].top + 14 : start + 14}`}
          fill="none" stroke="var(--line-2)" />
      </g>}
      <path d={`M10,${start + 14}H22`} fill="none" stroke="var(--line-2)" />
      <line x1={left} x2={right} y1={start - 6} y2={start - 6} stroke="var(--grid)" />
      <text data-priority-class className="lane-cap" style={{ fontWeight: 600 }} x={28} y={start + 14}>{words[0]}</text>
      <text className="lane-cap" x={28} y={start + 33}>{words[1]}</text>
      <text className="lane-cap" x={28} y={start + 51}>{words.slice(2).join(" · ")}</text>
      <text className="lane-cap" x={28} y={start + 71}>{lane.total == null ? "—" : t("c.priorityTotal", { count: number(lane.total, 0) })}</text>
      <text className="lane-cap" x={28} y={start + 91}>{t("c.assignedPerWindow")}</text>
      {[0, max].map(value => <text key={value} className="tick-label" x={left - 8} y={y(value)} dy=".32em" textAnchor="end">{number(value, 0)}</text>)}
      <line x1={left} x2={right} y1={bottom} y2={bottom} stroke="var(--line-2)" />
      {lane.bins.map(bin => {
        let count = 0;
        const current = cursor != null && bin.beginSeconds <= cursor && cursor < bin.endSeconds;
        return <g key={bin.beginSeconds} data-scheduling-bin={bin.beginSeconds} opacity={current ? 1 : .85}>
          {lane.replicas.map(replica => {
            const value = bin.counts[replica.uid], from = count;
            count += value;
            return <rect key={replica.uid} data-replica={replica.uid} data-count={value}
              x={x(bin.beginSeconds) + .5} width={Math.max(0, x(bin.endSeconds) - x(bin.beginSeconds) - 1)}
              y={y(count)} height={Math.max(0, y(from) - y(count))} fill={replica.color} />;
          })}
          {current && <rect x={x(bin.beginSeconds)} width={x(bin.endSeconds) - x(bin.beginSeconds)}
            y={y(count)} height={bottom - y(count)} fill="none" stroke="var(--ink)" strokeWidth={1.5} />}
        </g>;
      })}
      {!lane.available && <text className="lane-cap" x={(left + right) / 2} y={start + laneHeight / 2}
        textAnchor="middle">{t("c.priorityUnavailable")}</text>}
    </g>;
  })}</>;
}

export function PriorityTip({ lane, seconds }: { lane: SchedulingLane; seconds: number }) {
  const { t, number, percent } = useI18n();
  const bin = schedulingBinAt(lane, seconds);
  if (!bin) return <div className="tip-sub">{lane.name} · {t(lane.available ? "c.priorityNoInterval" : "c.priorityUnavailable")}</div>;
  const total = Object.values(bin.counts).reduce((sum, value) => sum + value, 0);
  return <div data-scheduling-tip>
    <div className="tip-t">{lane.runName}</div>
    <div className="tip-t">{lane.name}</div>
    <div className="tip-sub">{`[${number(bin.beginSeconds, 0)}, ${number(bin.endSeconds, 0)}) s · ${t("c.assignedRequests")}`}</div>
    {lane.replicas.map(replica => <div key={replica.uid} className="tip-r" title={`${replica.name} · ${replica.uid}`}>
      <Swatch color={replica.color} width={3} /><span>{replica.label}</span>
      <b>{number(bin.counts[replica.uid], 0)} · {total ? percent(bin.counts[replica.uid] / total) : "—"}</b>
    </div>)}
    <div className="tip-sub">{t("c.priorityTotal", { count: number(total, 0) })}</div>
  </div>;
}
