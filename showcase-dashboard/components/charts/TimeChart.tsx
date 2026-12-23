"use client";

import { useMemo, useState } from "react";
import { scaleLinear, scaleLog } from "d3-scale";
import { curveLinear, curveStepAfter, line } from "d3-shape";
import { useI18n } from "@/components/I18nProvider";
import { cursorStore, hoverStore, useFocus, useStore } from "@/view/store";
import { axisNumber, spread, Swatch, useCursorHandlers, usePlotWidth, valueOf } from "./util";
import type { Pt, Series } from "./util";

/** An SLO line; "max" is breached above it, "min" below it. */
export interface Threshold { value: number; label: string; kind?: "max" | "min" }
export interface Mark { t: number; label: string }

interface Props {
  id: string;
  title: string;
  unit: string;
  /** One method sentence under the chart, e.g. how the line is averaged. */
  note?: string;
  series: Series[];
  /** Right edge of the time axis, seconds from t0. */
  end: number;
  height?: number;
  /** "auto" switches to a log axis when the values span more than ~1.5 decades. */
  log?: "auto" | false;
  /** Lower bound: zero (default) or fitted to the data, for rates that sit near 100%. */
  floor?: "zero" | "data";
  ceiling?: number;
  thresholds?: Threshold[];
  marks?: Mark[];
  warmup?: { until: number; label: string };
  digits?: number;
  /** Print each line's final value at its right end, with this many decimals (for cumulative charts). */
  endValues?: number;
  /** Extra header controls, e.g. a show/hide toggle. */
  actions?: React.ReactNode;
  emptyText: string;
}

/**
 * Time spans where any shown line is past its SLO. Each sample stands for the half-way points to its neighbours,
 * so a single breaching sample still gets a visible band; overlapping spans merge.
 */
function breachSpans(series: Series[], thresholds: Threshold[], end: number): [number, number][] {
  const max = thresholds.filter(value => value.kind === "max").map(value => value.value);
  const min = thresholds.filter(value => value.kind === "min").map(value => value.value);
  if (!max.length && !min.length) return [];
  const limitHigh = max.length ? Math.min(...max) : Infinity, limitLow = min.length ? Math.max(...min) : -Infinity;
  const spans: [number, number][] = [];
  for (const item of series) {
    const pts = item.points;
    pts.forEach((point, index) => {
      if (point.v == null || (point.v <= limitHigh && point.v >= limitLow)) return;
      const from = index > 0 ? (pts[index - 1].t + point.t) / 2 : point.t;
      const to = index < pts.length - 1 ? (point.t + pts[index + 1].t) / 2 : Math.min(end, point.t);
      spans.push([from, to]);
    });
  }
  spans.sort((a, b) => a[0] - b[0]);
  const merged: [number, number][] = [];
  for (const span of spans) {
    const last = merged.at(-1);
    if (last && span[0] <= last[1]) last[1] = Math.max(last[1], span[1]); else merged.push([...span]);
  }
  return merged;
}

type Scale = { (value: number): number; ticks: (count?: number) => number[] };

export function TimeChart({ id, title, unit, note, series, end, height = 196, log = false, floor = "zero", ceiling, thresholds = [], marks = [], warmup, digits = 3, endValues, actions, emptyText }: Props) {
  const { t, locale, number } = useI18n();
  const [ref, width] = usePlotWidth<HTMLDivElement>();
  const [logChoice, setLogChoice] = useState<boolean | null>(null);
  const focus = useFocus();

  const stats = useMemo(() => {
    const values = series.flatMap(item => item.points.map(point => point.v)).filter((value): value is number => typeof value === "number" && Number.isFinite(value));
    const positive = values.filter(value => value > 0);
    return { has: values.length > 0, min: Math.min(...values), max: Math.max(...values), minPositive: Math.min(...positive), allPositive: positive.length === values.length && values.length > 0 };
  }, [series]);
  const canLog = log === "auto" && stats.allPositive && stats.max / stats.minPositive >= 30;
  const useLog = canLog && (logChoice ?? true);

  const labelled = useMemo(() => series.filter(item => !item.quiet), [series]);
  const band = { top: 22, bottom: height - 24 };
  const y = useMemo<Scale>(() => {
    const visibleThresholds = thresholds.map(value => value.value).filter(value => value <= stats.max * 2.2 && value >= stats.min * 0.4);
    const high = Math.max(stats.max, ...visibleThresholds, ceiling ?? -Infinity);
    if (useLog) return scaleLog().domain([stats.minPositive * 0.7, high * 1.4]).range([band.bottom, band.top]);
    const low = floor === "data" ? Math.min(stats.min, ...visibleThresholds) : 0;
    const pad = floor === "data" ? Math.max((high - low) * 0.12, 0.5) : 0;
    // A count that stays at zero (no queue all run) still gets whole-number ticks.
    const top = ceiling ?? (high > 0 ? high * 1.06 : digits === 0 ? 4 : 1);
    const scale = scaleLinear().domain([Math.max(0, low - pad), top]).range([band.bottom, band.top]);
    return ceiling == null ? scale.nice(4) : scale;
  }, [stats, thresholds, ceiling, useLog, floor, digits, band.bottom, band.top]);

  // Only cumulative charts print final values; run names stay in the shared legend.
  const labels = useMemo(() => {
    if (endValues == null || width < 280 || !labelled.length) return [];
    const last = labelled.map(item => item.points.findLast(point => point.v != null && (!useLog || point.v > 0)) ?? null);
    if (last.some(point => !point)) return [];
    const anchors = last.map(point => y(point!.v as number));
    const ys = spread(anchors, 15, band.top + 4, band.bottom - 2);
    return labelled.map((item, index) => ({ item, y: ys[index], anchor: anchors[index],
      text: new Intl.NumberFormat(locale, { minimumFractionDigits: endValues, maximumFractionDigits: endValues }).format(last[index]!.v as number) }));
  }, [width, labelled, y, useLog, band.top, band.bottom, endValues, locale]);
  // Keep the time axes aligned whether or not a chart prints cumulative end values.
  const plot = { left: 46, right: Math.max(56, width - 58), top: band.top, bottom: band.bottom };
  const x = useMemo(() => scaleLinear().domain([0, Math.max(end, 1)]).range([plot.left, plot.right]), [end, plot.left, plot.right]);

  const yTicks = useMemo(() => {
    if (!useLog) return y.ticks(4);
    const [low, high] = (y as unknown as { domain: () => number[] }).domain();
    const decades: number[] = [];
    for (let power = Math.ceil(Math.log10(low)); power <= Math.floor(Math.log10(high)); power++) decades.push(10 ** power);
    return decades;
  }, [y, useLog]);
  const xTicks = useMemo(() => x.ticks(Math.max(3, Math.min(7, Math.floor((plot.right - plot.left) / 78)))), [x, plot.left, plot.right]);
  const yMax = (y as unknown as { domain: () => number[] }).domain()[1];
  const clampY = (value: number) => Math.min(plot.bottom, Math.max(plot.top, y(value)));

  const paths = useMemo(() => series.map(item => {
    const path = line<Pt>().defined(point => point.v != null && (!useLog || point.v > 0))
      .x(point => x(point.t)).y(point => y(point.v as number)).curve(item.step ? curveStepAfter : curveLinear);
    return { item, d: path(item.draw ?? item.points) ?? "" };
  }), [series, x, y, useLog]);

  const handlers = useCursorHandlers(id, px => Math.min(end, Math.max(0, x.invert(px + plot.left))));
  const shownThresholds = thresholds.filter(value => { const py = y(value.value); return py >= plot.top - 0.5 && py <= plot.bottom + 0.5; });
  // With a run singled out in the legend, only its breaches are shaded.
  const breaches = useMemo(() => breachSpans(labelled.filter(item => !focus || !item.run || item.run === focus), thresholds, end),
    [labelled, focus, thresholds, end]);

  return <section className="panel" aria-label={title}>
    <header className="panel-h">
      <h3>{title}<span className="unit">{unit}</span></h3>
      <div className="end">
        {breaches.length > 0 && <span className="keyline"><span className="breach-key" aria-hidden="true" />{t("c.breach")}</span>}
        {thresholds.map(value => <span key={value.label} className="keyline"><Swatch color="var(--threshold)" dash="4 3" width={1.5} />{value.label}</span>)}
        {actions}
        {canLog &&<button type="button" className="toggle" onClick={() => setLogChoice(!useLog)}>{t(useLog ? "c.axisLog" : "c.axisLinear")}</button>}
      </div>
    </header>
    <div className="panel-b">
      <div className="plot" ref={ref} style={{ height }}>
        {width > 0 && (stats.has ? <>
          <svg width={width} height={height} role="img" aria-label={`${title} (${unit})`}>
            {warmup && <g data-quality-warmup>
              <rect x={x(0)} y={plot.top} width={x(Math.min(warmup.until, end)) - x(0)} height={plot.bottom - plot.top}
                fill="var(--text-2)" opacity={0.08} />
              <text className="mark-label" x={plot.left + 5} y={plot.top + 13}>{`0–${warmup.until}s · ${warmup.label}`}</text>
            </g>}
            {breaches.map(([from, to]) => <rect key={from} className="breach" x={x(from)} y={plot.top} height={plot.bottom - plot.top}
              width={Math.max(2, x(Math.min(to, end)) - x(from))} />)}
            {yTicks.map(value => <g key={value}>
              <line x1={plot.left} x2={plot.right} y1={y(value)} y2={y(value)} stroke="var(--grid)" />
              <text className="tick-label" x={plot.left - 8} y={y(value)} dy="0.32em" textAnchor="end">{axisNumber(value, yMax)}</text>
            </g>)}
            <line x1={plot.left} x2={plot.right} y1={plot.bottom} y2={plot.bottom} stroke="var(--line-2)" />
            {xTicks.map(value => <text key={value} className="tick-label" x={x(value)} y={plot.bottom + 16} textAnchor="middle">{value}s</text>)}
            {marks.map(mark => <g key={mark.label}>
              <line x1={x(mark.t)} x2={x(mark.t)} y1={plot.top - 4} y2={plot.bottom} stroke="var(--line-2)" strokeDasharray="2 3" />
              <text className="mark-label" x={x(mark.t)} y={plot.top - 8} textAnchor="middle">{mark.label}</text>
            </g>)}
            {shownThresholds.map(value => <line key={value.label} x1={plot.left} x2={plot.right} y1={y(value.value)} y2={y(value.value)}
              stroke="var(--threshold)" strokeWidth={1.25} strokeDasharray="5 4" />)}
            {/* The singled-out run is drawn last and a little heavier, so it sits on top of the others. */}
            {[...paths].sort((a, b) => Number(!!focus && a.item.run === focus) - Number(!!focus && b.item.run === focus)).map(({ item, d }) => {
              const lead = !!focus && item.run === focus && !item.quiet;
              return <path key={item.id} d={d} fill="none" stroke={item.color}
                strokeWidth={(item.width ?? 2) + (lead ? 1 : 0)} strokeDasharray={item.dash} strokeLinejoin="round" strokeLinecap="round"
                opacity={(item.opacity ?? 1) * (focus && item.run && item.run !== focus ? 0.16 : 1)} />;
            })}
            {labels.map(({ item, y: at, anchor, text }) => <g key={item.id} opacity={focus && item.run && item.run !== focus ? 0.3 : 1}>
              {anchor != null && <line x1={plot.right + 2} x2={plot.right + 9} y1={anchor} y2={at} stroke={item.color} strokeWidth={1.25} />}
              <text className="end-label" x={plot.right + 13} y={at} dy="0.32em">{text}</text>
            </g>)}
            <CursorMarks id={id} series={series} x={x} y={clampY} top={plot.top} bottom={plot.bottom} end={end} log={useLog} />
            <rect className="hit" x={plot.left} y={0} width={Math.max(0, plot.right - plot.left)} height={height} fill="transparent"
              onPointerMove={handlers.onPointerMove} onPointerLeave={handlers.onPointerLeave} />
          </svg>
          <CursorTip id={id} series={series} x={x} width={width} unit={unit} digits={digits} end={end} />
        </> : <div className="plot-empty" style={{ height }}>{emptyText}</div>)}
      </div>
    </div>
    {note && <p className="source">{note}</p>}
  </section>;
}

/**
 * Shared crosshair, shown only while a chart is hovered. The hovered chart draws a dark line, full-size dots and
 * its tooltip; every other chart follows with a lighter line and small dots at the same time, so events line up.
 * Subscribes on its own so a pointer move repaints only this group.
 */
function CursorMarks({ id, series, x, y, top, bottom, end, log }: {
  id: string; series: Series[]; x: (value: number) => number; y: (value: number) => number; top: number; bottom: number; end: number; log: boolean;
}) {
  const cursor = useStore(cursorStore);
  const hover = useStore(hoverStore);
  const focus = useFocus();
  if (cursor == null || cursor > end) return null;
  const px = x(cursor);
  const active = hover === id;
  return <g pointerEvents="none">
    <line x1={px} x2={px} y1={top} y2={bottom} stroke={active ? "var(--ink)" : "var(--text-2)"} strokeWidth={1} opacity={active ? 1 : 0.7} />
    {series.map(item => {
      const value = valueOf(item, cursor);
      if (item.quiet || value == null || (log && value <= 0) || (focus && item.run && item.run !== focus)) return null;
      return <circle key={item.id} cx={px} cy={y(value)} r={active ? 3.5 : 2.5} fill={item.color} stroke="#fff" strokeWidth={active ? 1.5 : 1} />;
    })}
  </g>;
}

/** Value readout, shown only on the chart under the pointer; the other charts keep just the line. */
function CursorTip({ id, series, x, width, unit, digits, end }: {
  id: string; series: Series[]; x: (value: number) => number; width: number; unit: string; digits: number; end: number;
}) {
  const { number } = useI18n();
  const cursor = useStore(cursorStore);
  const hover = useStore(hoverStore);
  if (hover !== id || cursor == null || cursor > end) return null;
  const px = x(cursor);
  const side = px > width / 2 ? { right: width - px + 12 } : { left: px + 12 };
  return <div className="tip" role="status" style={side}>
    <div className="tip-t">t0 + {number(cursor, 1)} s</div>
    {series.filter(item => !item.quiet).map(item => <div key={item.id} className="tip-r">
      <Swatch color={item.color} dash={item.dash} width={2} /><span>{item.name}</span>
      <b>{number(valueOf(item, cursor), digits)} {unit}</b>
    </div>)}
  </div>;
}
