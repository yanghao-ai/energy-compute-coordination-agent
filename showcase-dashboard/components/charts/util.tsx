"use client";

import { useEffect, useRef, useState } from "react";
import { cursorStore, hoverStore } from "@/view/store";

export interface Pt { t: number; v: number | null }

export interface Series {
  id: string;
  /** Run this line belongs to; lines of other runs recede when one run is in focus. */
  run?: string;
  name: string;
  color: string;
  dash?: string;
  width?: number;
  opacity?: number;
  points: Pt[];
  /** Smoothed path to draw instead of `points`; the tooltip still reads `points`. */
  draw?: Pt[];
  step?: boolean;
  /** Per-second counts: read the bucket that contains the cursor, not the latest sample. */
  bucket?: boolean;
  /** Analytic value at a time (configured target rate), used instead of sampling. */
  valueAt?: (t: number) => number | null;
  /** Background line (raw samples behind a mean): no end label, no cursor dot, no tooltip row. */
  quiet?: boolean;
}

/** Latest sample at or before the cursor; nothing once the cursor is past the last sample. */
export function sampleAt(points: Pt[], t: number): Pt | null {
  if (!points.length || t > points[points.length - 1].t) return null;
  let low = 0, high = points.length - 1, found = -1;
  while (low <= high) {
    const middle = (low + high) >> 1;
    if (points[middle].t <= t) { found = middle; low = middle + 1; } else high = middle - 1;
  }
  return found < 0 ? null : points[found];
}

export function valueOf(series: Series, t: number): number | null {
  if (series.valueAt) return series.valueAt(t);
  if (series.bucket) return series.points.find(point => point.t === Math.floor(t))?.v ?? null;
  return sampleAt(series.points, t)?.v ?? null;
}

/** Width of the plot box, tracked with ResizeObserver so charts follow their container. */
export function usePlotWidth<T extends HTMLElement>() {
  const ref = useRef<T>(null);
  const [width, setWidth] = useState(0);
  useEffect(() => {
    const element = ref.current;
    if (!element) return;
    const observer = new ResizeObserver(entries => setWidth(Math.floor(entries[0].contentRect.width)));
    observer.observe(element);
    return () => observer.disconnect();
  }, []);
  return [ref, width] as const;
}

/** Pointer handlers shared by every time chart: one cursor for the page, one frame per update. */
export function useCursorHandlers(id: string, invert: (px: number) => number) {
  const frame = useRef(0);
  return {
    onPointerMove: (event: React.PointerEvent<Element>) => {
      const px = event.clientX - event.currentTarget.getBoundingClientRect().left;
      cancelAnimationFrame(frame.current);
      frame.current = requestAnimationFrame(() => { cursorStore.set(invert(px)); hoverStore.set(id); });
    },
    // Leaving the plot clears the shared crosshair everywhere, so no stray line stays on the page.
    onPointerLeave: () => { cancelAnimationFrame(frame.current); if (hoverStore.get() === id) { hoverStore.set(null); cursorStore.set(null); } },
  };
}

/** Push labels apart vertically so none overlap; keeps their order. */
export function spread(ys: number[], gap: number, top: number, bottom: number): number[] {
  const order = ys.map((y, index) => ({ y, index })).sort((a, b) => a.y - b.y);
  for (let i = 1; i < order.length; i++) order[i].y = Math.max(order[i].y, order[i - 1].y + gap);
  const overflow = (order.at(-1)?.y ?? 0) - bottom;
  if (overflow > 0) for (let i = order.length - 1; i >= 0; i--) {
    order[i].y = Math.min(order[i].y, i === order.length - 1 ? bottom : order[i + 1].y - gap);
  }
  const out: number[] = [];
  for (const item of order) out[item.index] = Math.max(top, item.y);
  return out;
}

/** Axis numbers stay short: 400k rather than 400,000. */
export function axisNumber(value: number, max: number): string {
  if (value === 0) return "0";
  if (max >= 10000 && Math.abs(value) >= 1000) return `${+(value / 1000).toFixed(1)}k`;
  if (Number.isInteger(value)) return String(value);
  return String(+value.toFixed(max < 1 ? 3 : max < 10 ? 2 : 1));
}

export function Swatch({ color, dash, width = 2.5 }: { color: string; dash?: string; width?: number }) {
  return <svg className="swatch" width="18" height="10" viewBox="0 0 18 10" aria-hidden="true">
    <line x1="1" x2="17" y1="5" y2="5" stroke={color} strokeWidth={width} strokeLinecap="round" strokeDasharray={dash} />
  </svg>;
}
