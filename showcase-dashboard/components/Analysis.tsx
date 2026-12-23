"use client";

import { useEffect, useMemo, useState } from "react";
import { useI18n } from "@/components/I18nProvider";
import { compatibleDynamicAttempts, dynamicDuration, dynamicTrend, targetDemand, targetQpsAt } from "@/lib/dynamic-trends";
import type { DynamicMetric } from "@/lib/dynamic-trends";
import type { DynamicAttempt } from "@/lib/dynamic-types";
import type { RunMetadata } from "@/lib/comparison-runs";
import { cursorStore, focusStore, hoverStore, pinStore } from "@/view/store";
import { buildRuns, replicaPath } from "@/view/runs";
import { tokenRate, windowJoulesPerToken } from "@/view/efficiency";
import type { RunView } from "@/view/runs";
import { ContextBar } from "./ContextBar";
import { Scoreboard } from "./Scoreboard";
import { SloTable } from "./SloTable";
import { Headline } from "./Headline";
import { CursorTable, RunLedger, SummaryTable } from "./Details";
import { TimeChart } from "./charts/TimeChart";
import type { Threshold } from "./charts/TimeChart";
import { ReplicaLanes } from "./charts/ReplicaLanes";
import type { Pt, Series } from "./charts/util";
import { resourceMode, resourceParts } from "@/view/strategies";
import { powerLimitGroups } from "@/view/power-limits";
import { schedulingLanes } from "@/view/priority-scheduling";

const INK = "#17163a", PLANNED = "#7b8296", POWER_WINDOW = 30, LOAD_WINDOW = 10;

/** Centred moving mean over per-second buckets, for drawing only. */
function smooth(points: Pt[], window = LOAD_WINDOW): Pt[] {
  const half = window / 2;
  return points.map((point, index) => {
    let sum = 0, count = 0;
    for (let j = index; j >= 0 && points[j].t > point.t - half; j--) if (points[j].v != null) { sum += points[j].v as number; count++; }
    for (let j = index + 1; j < points.length && points[j].t <= point.t + half; j++) if (points[j].v != null) { sum += points[j].v as number; count++; }
    return { t: point.t, v: count ? sum / count : null };
  });
}

const points = (attempt: DynamicAttempt, metric: DynamicMetric): Pt[] =>
  dynamicTrend(attempt, metric).map(point => ({ t: point.tSeconds, v: typeof point.value === "number" ? point.value : null }));

/** Run conditions that should match for a fair comparison; a field with more than one value is flagged. */
function useFacts(attempts: DynamicAttempt[]) {
  const { t, number } = useI18n();
  return useMemo(() => {
    const day = (at: string | null) => at && Number.isFinite(Date.parse(at)) ? new Intl.DateTimeFormat("en-CA",
      { year: "numeric", month: "2-digit", day: "2-digit" }).format(new Date(at)) : "—";
    const arrival = (mode: string) => { const key = `c.arrival.${mode}`, label = t(key); return label === key ? mode : label; };
    const rows: [string, (attempt: DynamicAttempt) => string][] = [
      [t("cross.model"), attempt => attempt.deployment.servedModel ?? "—"],
      // Arrival mode rides with the load it shapes ("12–30 QPS · Poisson arrivals") instead of a cell of its own.
      [t("ui.targetLoad"), attempt => { const qps = attempt.stages.flatMap(stage => [stage.startQps, stage.endQps]);
        return `${qps.length ? `${number(Math.min(...qps))}–${number(Math.max(...qps))} QPS` : "—"} · ${arrival(attempt.arrivalMode)}`; }],
      [t("ui.formalWindow"), attempt => `${number(attempt.formalSeconds)} s + ${number(attempt.drainSeconds)} s ${t("dynamic.drain")}`],
      [t("ui.initialReplicas"), attempt => number(attempt.initialReplicas, 0)],
      [t("c.plannedRequests"), attempt => number(attempt.formalRequests, 0)],
      [t("c.date"), attempt => day(attempt.t0)],
    ];
    return rows.map(([name, read]) => { const values = [...new Set(attempts.map(read))]; return { name, value: values.join(" / "), differs: values.length > 1 }; });
  }, [attempts, t, number]);
}

/** `brief` (the single-run page) leaves out the engineering tables: decisions, evidence hashes and the cursor readings. */
export function Analysis({ attempts, metadata, brief = false }: { attempts: DynamicAttempt[]; metadata?: RunMetadata; brief?: boolean }) {
  const { t, number, percent, locale } = useI18n();
  const runs = useMemo(() => buildRuns(attempts, t, metadata), [attempts, t, metadata]);
  const resourceRuns = useMemo(() => attempts.flatMap(attempt => runs.filter(run => run.id === attempt.id)), [attempts, runs]);
  const key = resourceRuns.map(run => run.id).join();
  useEffect(() => {
    cursorStore.set(null); pinStore.set(null); hoverStore.set(null);
    // A run picked in the address (?focus=) is singled out on arrival, if it is on this page.
    const wanted = new URLSearchParams(window.location.search).get("focus");
    focusStore.set(runs.length > 1 && runs.some(run => run.id === wanted) ? wanted : null);
  }, [key]); // eslint-disable-line react-hooks/exhaustive-deps

  const end = useMemo(() => dynamicDuration(attempts), [attempts]);
  const facts = useFacts(attempts);
  const single = runs.length === 1;
  const mode = resourceMode(runs.map(run => run.group));
  const hasPriority = runs.some(run => run.group === "R");
  const scalingTitle = hasPriority && runs.some(run => run.group !== "R")
    ? resourceParts(runs.map(run => run.group)).map(part => t(`c.resource.${part}`)).join(locale === "zh-CN" ? "、" : ", ")
    : t(hasPriority ? "c.sec.priority" : mode === "replicas" ? "c.sec.scalingFull" : mode === "power" ? "c.sec.power" : "c.sec.mixed");
  const sameWindow = new Set(attempts.map(attempt => attempt.formalSeconds)).size === 1;
  const marks = sameWindow && attempts[0].drainSeconds > 0 ? [{ t: attempts[0].formalSeconds, label: t("c.loadEnd") }] : [];
  const lineOf = (run: RunView, metric: DynamicMetric, step = false): Series => ({ id: `${run.id}-${metric}`, run: run.id, name: run.short,
    color: run.color, dash: run.dash, width: run.group === "P" ? 2.5 : 2, points: points(run.attempt, metric), step });
  const series = (metric: DynamicMetric) => runs.map(run => lineOf(run, metric));

  // Energy in kJ on the chart; the tables keep joules.
  const energy = useMemo(() => runs.map(run => ({ ...lineOf(run, "energy"),
    points: points(run.attempt, "energy").map(point => ({ t: point.t, v: point.v == null ? null : point.v / 1000 })) })), [runs]);
  // Sampled power alternates between polling phases, so the line is the mean over the trailing 30 s,
  // taken from the energy counter (dE / dt). The raw samples stay behind it and in the cursor table.
  const power = useMemo(() => {
    const raw: Series[] = [], mean: Series[] = [];
    for (const run of runs) {
      const joules = points(run.attempt, "energy").filter((point): point is { t: number; v: number } => point.v != null);
      let from = 0;
      const averaged: Pt[] = joules.map((point, index) => {
        while (joules[from].t < point.t - POWER_WINDOW) from++;
        const span = point.t - joules[from].t;
        return { t: point.t, v: index > from && span >= POWER_WINDOW / 3 ? (point.v - joules[from].v) / span : null };
      });
      raw.push({ ...lineOf(run, "power"), id: `${run.id}-power-raw`, width: 1, opacity: 0.2, quiet: true });
      mean.push({ ...lineOf(run, "power"), points: averaged });
    }
    return [...raw, ...mean];
  }, [runs]);

  // Token rate and J/token share the power line's 30 s window, so the three charts read as power ÷ rate = J/token.
  const rate = useMemo(() => runs.map(run => ({ ...lineOf(run, "energy"), id: `${run.id}-rate`, points: tokenRate(run.attempt) })), [runs]);
  const windowJpt = useMemo(() => runs.map(run => ({ ...lineOf(run, "energy"), id: `${run.id}-wjpt`, points: windowJoulesPerToken(run.attempt) })), [runs]);

  // Load lines: when every run replays the same trace, the target and the plan are drawn once.
  const load = useMemo(() => {
    const signature = (attempt: DynamicAttempt) => JSON.stringify([attempt.traceSHA256,
      attempt.stages.map(stage => [stage.beginSeconds, stage.endSeconds, stage.startQps, stage.endQps])]);
    const common = attempts.every(attempt => signature(attempt) === signature(attempts[0]));
    const lines: Series[] = resourceRuns.map(run => ({ id: `${run.id}-offered`, run: run.id, name: `${run.short} · ${t("dynamic.recorded")}`,
      color: run.color, width: 1.5, opacity: 0.85, points: points(run.attempt, "offered"), bucket: true }))
      .map(item => ({ ...item, draw: smooth(item.points) }));
    for (const run of resourceRuns.filter(run => run.group === "R" && run.attempt.priorityScheduling?.status === "available")) {
      for (const kind of ["live", "batch"] as const) {
        const samples = (run.attempt.priorityScheduling!.arrivalSeries ?? []).map(point => ({
          t: point.tSeconds, v: kind === "live" ? point.liveQps : point.batchQps,
        }));
        lines.push({ id: `${run.id}-${kind}-offered`, run: run.id,
          name: `${kind === "live" ? "Live" : "Batch"} · ${t("dynamic.recorded")}`,
          color: kind === "live" ? "#087f86" : "#b48710", points: samples, draw: smooth(samples), bucket: true });
      }
    }
    for (const run of common ? resourceRuns.slice(0, 1) : resourceRuns) {
      const scheduled = common ? attempts.find(attempt => attempt.traceVerified && attempt.arrivalSeries.length)
        : run.attempt.traceVerified && run.attempt.arrivalSeries.length ? run.attempt : null;
      if (scheduled) lines.push({ id: `${run.id}-scheduled`, run: common ? undefined : run.id,
        name: common ? t("dynamic.scheduled") : `${run.short} · ${t("dynamic.scheduled")}`,
        color: common ? PLANNED : run.color, dash: "3 3", width: 1.25, opacity: common ? 0.9 : 0.7, points: points(scheduled, "scheduled"), bucket: true,
        draw: smooth(points(scheduled, "scheduled")) });
      lines.push({ id: `${run.id}-target`, run: common ? undefined : run.id,
        name: common ? t("dynamic.target") : `${run.short} · ${t("dynamic.target")}`, color: common ? INK : run.color, width: 1.75,
        points: targetDemand(run.attempt).map(point => ({ t: point.tSeconds, v: point.value as number })),
        valueAt: seconds => targetQpsAt(run.attempt, seconds) });
    }
    return lines;
  }, [attempts, resourceRuns, t]);

  const lanes = useMemo(() => runs.filter(run => run.group !== "Z" && run.group !== "R").map(run => ({ id: run.id, name: run.short, color: run.color, dash: run.dash, path: replicaPath(run.attempt),
    desired: points(run.attempt, "desired"), ready: points(run.attempt, "ready"), gpu: points(run.attempt, "gpu") })), [runs]);
  const powerLanes = useMemo(() => runs.filter(run => run.group === "Z").flatMap(run => powerLimitGroups(run.attempt, Math.min(end, dynamicDuration([run.attempt]))).map((group, index) => ({
    id: `${run.id}-limit-${index}`, run: run.id, name: run.short,
    color: run.color, dash: "5 3", points: group.points, step: true, unit: "W/GPU",
  }))), [runs, end, t]);
  const priorityLanes = useMemo(() => runs.filter(run => run.group === "R").flatMap(run =>
    schedulingLanes(run.attempt, [t("c.priorityLive"), t("c.priorityBatch")],
      index => t("c.priorityReplica", { index }), run.short).map(lane => ({ ...lane, color: run.color, dash: run.dash }))), [runs, t]);

  const limits = (kind: Threshold["kind"], read: (attempt: DynamicAttempt) => number, label: (value: number) => string): Threshold[] =>
    [...new Set(attempts.map(read))].map(value => ({ value, label: label(value), kind }));
  // Raw power samples are noisy on a projector; the mean line carries the story and the samples are one click away.
  const [showRaw, setShowRaw] = useState(false);
  const sections = useMemo(() => [
    { id: "overview", label: t("c.sec.overview") }, { id: "scaling", label: !hasPriority && mode === "replicas" ? t("c.sec.scaling") : scalingTitle },
    { id: "energy", label: t("c.sec.energy") }, { id: "quality", label: t("c.sec.quality") },
    { id: "details", label: t("c.sec.details") },
  ], [t, mode, hasPriority, scalingTitle]);
  const chart = { end, marks, emptyText: t("ui.noAvailableTimeseries") };
  const sloSeconds = (key: "window" | "step") =>
    [...new Set(attempts.map(attempt => attempt.slo[key] / 1e9))].map(value => number(value)).join("/");
  const slo = { window: sloSeconds("window"), step: sloSeconds("step") };
  const priorityConditions = [...new Set(runs.flatMap(({ group, attempt: { priorityScheduling: data } }) =>
    group === "R" && data?.status === "available"
      ? [t("c.priorityConditions", { replicas: number(data.fixedReplicas, 0), watts: number(data.powerLimitWatts, 0) })] : []))];

  return <>
    <dl className="facts">
      {facts.map(fact => <div key={fact.name}><dt>{fact.name}</dt><dd className={fact.differs ? "differs" : undefined}>{fact.value}</dd></div>)}
    </dl>
    {runs.length > 1 && !compatibleDynamicAttempts(attempts) && <p className="notice" role="status">{t("dynamic.comparisonWarning")}</p>}
    {runs.filter(run => run.attempt.metrics.error).map(run => <p key={run.id} className="notice error" role="status">
      <strong title={run.title}>{run.short}</strong> · {run.attempt.metrics.error}</p>)}

    <ContextBar runs={runs} sections={sections} />

    <section className="section" id="overview" aria-labelledby="h-overview">
      <div className="section-h"><h2 id="h-overview">{t("dynamic.summary")}</h2></div>
      <div className="panel">
        <Headline runs={runs} />
        {!single && <Scoreboard runs={runs} />}
        <p className="source">{t("c.scoreNote")}{single ? "" : t("c.savingNote", { name: runs.find(run => run.jpt != null)?.short ?? "—" })}{t("c.gpuTimeNote")}</p>
      </div>
    </section>

    <section className="section" id="scaling" aria-labelledby="h-scaling">
      <div className="section-h"><h2 id="h-scaling">{scalingTitle}</h2></div>
      <ReplicaLanes id="lanes" title={!hasPriority && mode === "replicas" ? t("c.lanes") : scalingTitle} lanes={lanes}
        runOrder={resourceRuns.map(run => run.id)} powerLanes={powerLanes} priorityLanes={priorityLanes} load={load} end={end} marks={marks}
        note={hasPriority ? `${t("c.priorityClockNote")}${lanes.length ? ` ${t("c.clockNote", { clock: t("dynamic.chartClock") })}` : ""}${powerLanes.length ? ` ${t("c.powerLimitChartNote")}` : ""}`
          : mode === "replicas" ? t("c.clockNote", { clock: t(single ? "dynamic.analysis.chartClock" : "dynamic.chartClock") })
            : `${mode === "mixed" ? t("c.clockNote", { clock: t(single ? "dynamic.analysis.chartClock" : "dynamic.chartClock") }) : ""} ${t("c.powerLimitChartNote")}`}
        words={{ load: t("c.load"), desired: t("c.desired"), ready: "Ready", pending: t("c.pending"), gpu: t("ui.residentGpus"), gpuStart: t("c.gpuStart"), replicas: t("c.replicas"),
          target: t("dynamic.target"), scheduled: t("dynamic.scheduled"), recorded: t("dynamic.recorded"),
          power: t("c.powerLimit"), unavailablePower: t("c.powerUnavailable") }} />
      {priorityConditions.map(text => <p key={text} className="section-note">{text}</p>)}
    </section>

    <section className="section" id="energy" aria-labelledby="h-energy">
      <div className="section-h"><h2 id="h-energy">{t("c.sec.energyFull")}</h2></div>
      <div className="grid"><div className="grid-in">
        <TimeChart id="energy-c" title={t("c.chart.energy")} unit="kJ" series={energy} {...chart} />
        <TimeChart id="power-c" title={t("c.chart.power")} unit="W" note={showRaw ? t("c.powerMeanRaw") : undefined}
          series={showRaw ? power : power.filter(item => !item.quiet)} digits={0} {...chart}
          actions={<button type="button" className="toggle" aria-pressed={showRaw} onClick={() => setShowRaw(!showRaw)}>{t(showRaw ? "c.hideRaw" : "c.showRaw")}</button>} />
        <TimeChart id="rate-c" title={t("c.chart.tokenRate")} unit="token/s" series={rate} digits={0} {...chart} />
        <TimeChart id="wjpt-c" title={t("c.chart.windowJpt")} unit="J/token" series={windowJpt} digits={3} {...chart} />
      </div></div>
      <p className="section-note">{t("c.energyNote")}</p>
    </section>

    <section className="section" id="quality" aria-labelledby="h-quality">
      <div className="section-h"><h2 id="h-quality">{t("c.sec.qualityFull")}</h2></div>
      <div className="panel slo-panel">
        <SloTable runs={runs} />
        <p className="source">{t("c.slo.note", slo)}</p>
      </div>
      <div className="grid"><div className="grid-in">
        <TimeChart id="ttft-c" title={`TTFT p99${t("c.windowTitle", slo)}`} unit="ms" series={series("ttft")} log="auto" {...chart}
          thresholds={limits("max", attempt => attempt.slo.ttftP99MaxMs, value => `SLO ≤ ${number(value)} ms`)} />
        <TimeChart id="tpot-c" title={`TPOT p99${t("c.windowTitle", slo)}`} unit="ms/token" series={series("tpot")} {...chart}
          thresholds={limits("max", attempt => attempt.slo.tpotP99MaxMs, value => `SLO ≤ ${number(value)}`)} />
        <TimeChart id="goodput-c" title={`Goodput${t("c.windowTitle", slo)}`} unit="%" series={series("goodput")} floor="data" ceiling={100} {...chart}
          thresholds={limits("min", attempt => attempt.slo.minGoodputRate * 100, value => `SLO ≥ ${percent(value / 100)}`)} />
        <TimeChart id="waiting-c" title={t("c.chart.waiting")} unit={t("ui.requests")} series={series("waiting")} digits={0} {...chart} />
      </div></div>
      <p className="section-note">{[t("c.qualityWindow", slo), t("dynamic.qualityHint"), t("c.sloNote"), t("c.qualityWarmupNote", slo)].join(locale === "zh-CN" ? "" : " ")}</p>
    </section>

    <section className="section" id="details" aria-labelledby="h-details">
      <div className="section-h"><h2 id="h-details">{t(brief ? "c.sec.details" : "c.sec.detailsFull")}</h2></div>
      <details className="fold" open>
        <summary>{t("c.allMetrics")}<small>{t("c.allMetricsHint")}</small></summary>
        <div className="fold-b tbl-wrap"><SummaryTable runs={runs} /></div>
      </details>
      {!brief && <details className="fold">
        <summary>{t("dynamic.inspector")}<small>{t("dynamic.inspectorHint")}</small></summary>
        <div className="fold-b tbl-wrap"><CursorTable runs={runs} /></div>
      </details>}
      <div className="section-h" style={{ marginTop: 18 }}><h2>{t(brief ? "dynamic.transition" : "dynamic.actions")}</h2><p>{t(single ? "dynamic.analysis.actionHint" : "dynamic.actionHint")}</p></div>
      {runs.map(run => <RunLedger key={run.id} run={run} brief={brief} />)}
    </section>
  </>;
}
