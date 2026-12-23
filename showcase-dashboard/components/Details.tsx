"use client";

import { useI18n } from "@/components/I18nProvider";
import { dynamicDuration, dynamicJoulesPerToken, dynamicReplicaTimeline, dynamicSampleAt, targetQpsAt } from "@/lib/dynamic-trends";
import type { DynamicAttempt, DynamicPoint } from "@/lib/dynamic-types";
import { cursorStore, pinStore, useStore } from "@/view/store";
import type { RunView } from "@/view/runs";
import { Swatch } from "./charts/util";

function Head({ runs, first }: { runs: RunView[]; first: string }) {
  return <thead><tr>
    <th scope="col">{first}</th>
    {runs.map(run => <th key={run.id} scope="col"><span className="keyline" title={run.title}><Swatch color={run.color} dash={run.dash} />{run.short}</span></th>)}
  </tr></thead>;
}

/** One row's run cells; a value every run shares is written once across all run columns. */
function Cells({ runs, values, same }: { runs: RunView[]; values: string[]; same: string }) {
  if (runs.length > 1 && values.every(value => value === values[0]))
    return <td className="same" colSpan={runs.length}>{values[0]}<small>{same}</small></td>;
  return <>{values.map((value, index) => <td key={runs[index].id}>{value}</td>)}</>;
}

/** Every summary figure, one row per metric. */
export function SummaryTable({ runs }: { runs: RunView[] }) {
  const { t, number, percent, dateTime, locale } = useI18n();
  const fixed4 = (value: number | null | undefined) => value == null || !Number.isFinite(value) ? "—"
    : new Intl.NumberFormat(locale, { minimumFractionDigits: 4, maximumFractionDigits: 4 }).format(value);
  const verdict = (value: boolean | null | undefined) => value === true ? t("ui.pass") : value === false ? t("ui.fail") : "—";
  const rows: [string, (attempt: DynamicAttempt) => string][] = [
    [t("cross.deployment"), attempt => `${attempt.deployment.clusterID} / ${attempt.deployment.namespace} / ${attempt.deployment.name}`],
    [t("cross.model"), attempt => attempt.deployment.servedModel ?? "—"],
    [t("ui.formalWindow"), attempt => `${number(attempt.formalSeconds)} s + ${number(attempt.drainSeconds)} s ${t("dynamic.drain")}`],
    [t("ui.initialFinalReplicas"), attempt => `${number(attempt.initialReplicas, 0)} → ${number(attempt.finalReplicas, 0)}`],
    [t("dynamic.finalReady"), attempt => number(attempt.finalReadyReplicas, 0)],
    [t("dynamic.requests"), attempt => attempt.metrics.quality
      ? `${number(attempt.metrics.quality.completed, 0)} / ${number(attempt.metrics.quality.expected, 0)}` : "—"],
    [t("ui.cumulativeEnergy"), attempt => `${number(attempt.metrics.energyJ)} J`],
    [t("dynamic.energyBounds"), attempt => attempt.metrics.energyValid
      ? `${number(attempt.metrics.energyLowerJ)} — ${number(attempt.metrics.energyUpperJ)} J` : "—"],
    ["J/token", attempt => fixed4(dynamicJoulesPerToken(attempt))],
    [t("ui.serverOutputTokens"), attempt => number(attempt.metrics.serverOutputTokens, 0)],
    [t("ui.successRateGoodput"), attempt => attempt.metrics.quality
      ? `${percent(attempt.metrics.quality.successRate)} / ${percent(attempt.metrics.quality.goodputRate)}` : "—"],
    ["TTFT p99", attempt => `${number(attempt.metrics.quality?.ttftP99Ms)} ms`],
    ["TPOT p99", attempt => `${number(attempt.metrics.quality?.tpotP99Ms)} ms/token`],
    ["SLO", attempt => attempt.metrics.quality ? verdict(attempt.metrics.sloPass) : "—"],
    [t("cross.measurement"), attempt => verdict(attempt.metrics.energyValid)],
    [t("cross.execution"), attempt => verdict(attempt.metrics.chainPass)],
    [t("cross.cleanup"), attempt => verdict(attempt.metrics.cleanupComplete)],
    [t("compare.startTime"), attempt => dateTime(attempt.t0)],
    [t("compare.endTime"), attempt => dateTime(attempt.windowEndedAt)],
    [t("compare.duration"), attempt => attempt.t0 && attempt.windowEndedAt
      ? `${number((Date.parse(attempt.windowEndedAt) - Date.parse(attempt.t0)) / 1000)} s` : "—"],
  ];
  return <table className="kv">
    <Head runs={runs} first={t("ui.metric")} />
    <tbody>{rows.map(([name, render]) => <tr key={name}><th scope="row">{name}</th>
      <Cells runs={runs} values={runs.map(run => render(run.attempt))} same={t("c.sameAll")} /></tr>)}</tbody>
  </table>;
}

/** Readings at the shared cursor: the latest sample at or before it. */
export function CursorTable({ runs }: { runs: RunView[] }) {
  const { t, number, percent, dateTime } = useI18n();
  const cursor = useStore(cursorStore);
  const pin = useStore(pinStore);
  const attempts = runs.map(run => run.attempt);
  const end = dynamicDuration(attempts);
  // Follows the pointer while a chart is hovered, otherwise the time set with the slider.
  const seconds = Math.min(cursor ?? pin ?? 0, end);
  const time = (value: number | null | undefined) => value == null ? "—" : `${number(value)} s`;
  const pointNumber = (point: DynamicPoint | null, key: string) => typeof point?.[key] === "number" ? point[key] as number : null;
  const exact = (attempt: DynamicAttempt, at: number) => attempt.t0 ? new Date(Date.parse(attempt.t0) + at * 1000).toISOString() : null;
  const stamp = (point: { tSeconds: number; sourceTSeconds?: number; at?: string | number | null | number[] } | null) => point
    ? `${typeof point.at === "string" ? dateTime(point.at) : `t0 + ${time(point.tSeconds)}`}${point.sourceTSeconds == null ? ""
      : ` · ${t("dynamic.initialBoundarySample", { seconds: number(point.sourceTSeconds, 6) })}`} · ${t("dynamic.sampleAge")}${
      number(seconds - (point.sourceTSeconds ?? point.tSeconds), point.sourceTSeconds == null ? undefined : 6)} s` : "—";
  const columns = attempts.map(attempt => {
    const timeline = dynamicSampleAt(dynamicReplicaTimeline(attempt), seconds);
    const service = dynamicSampleAt(attempt.serviceSeries, seconds);
    const energy = attempt.metrics.energyValid ? dynamicSampleAt(attempt.energySeries.points, seconds) : null;
    const previousEnergy = energy ? attempt.energySeries.points[attempt.energySeries.points.indexOf(energy) - 1] : null;
    const arrivals = attempt.arrivalSeries.find(point => point.tSeconds === Math.floor(seconds));
    const q = service?.quality;
    const stage = seconds >= attempt.formalSeconds ? t("dynamic.drain")
      : attempt.stages.find(value => value.beginSeconds <= seconds && seconds < value.endSeconds)?.name;
    return [
      [t("dynamic.cursorTime"), dateTime(exact(attempt, seconds))],
      [t("dynamic.stage"), stage && ["valley", "ramp", "peak"].includes(stage) ? t(`dynamic.${stage}`) : stage ?? "—"],
      [t("dynamic.target"), `${number(targetQpsAt(attempt, seconds))} QPS`],
      [t("dynamic.bucketOffered"), `${number(typeof arrivals?.recordedOfferedQps === "number" ? arrivals.recordedOfferedQps : null)} QPS`],
      [t("dynamic.scheduled"), `${number(typeof arrivals?.scheduledQps === "number" ? arrivals.scheduledQps : null)} QPS`],
      [t("ui.desiredReady"), `${number(pointNumber(timeline, "desiredReplicas"), 0)} / ${number(pointNumber(timeline, "readyReplicas"), 0)}`],
      [t("ui.residentGpus"), number(pointNumber(timeline, "residentGPUCount"), 0)],
      [t("ui.runningWaiting"), `${number(service?.running, 0)} / ${number(service?.waiting, 0)}`],
      [t("ui.cumulativeEnergy"), `${number(pointNumber(energy, "energyJ"))} J`],
      [t("dynamic.energyBounds"), energy ? `${number(pointNumber(energy, "energyLowerJ"))} — ${number(pointNumber(energy, "energyUpperJ"))} J` : "—"],
      [t("ui.previousIntervalAveragePower"), `${number(previousEnergy ? pointNumber(energy, "averageWatts") : null)} W`],
      ["TTFT p99", `${number(q?.ttftP99Ms)} ms`],
      ["TPOT p99", `${number(q?.tpotP99Ms)} ms/token`],
      [t("ui.successRateGoodput"), q ? `${percent(q.successRate)} / ${percent(q.goodputRate)}` : "—"],
      [t("ui.windowCompletedExpected"), q ? `${number(q.completed, 0)} / ${number(q.expected, 0)}` : "—"],
      [t("ui.windowPending"), number(q?.pending, 0)],
      [t("dynamic.replicaSample"), stamp(timeline)],
      [t("dynamic.serviceSample"), stamp(service)],
      [t("dynamic.energySample"), stamp(energy)],
      [t("ui.averagePowerInterval"), previousEnergy && energy
        ? `${dateTime(typeof previousEnergy.at === "string" ? previousEnergy.at : null)} → ${dateTime(typeof energy.at === "string" ? energy.at : null)}` : "—"],
      [t("dynamic.liveQualityWindow"), q ? `${dateTime(q.beginAt ?? null)} → ${dateTime(q.endAt ?? null)}` : "—"],
    ] as [string, string][];
  });
  return <>
    <div className="toolbar">
      <label htmlFor="cursor-range" className="muted">{t("dynamic.cursor")}</label>
      <input id="cursor-range" className="grow" type="range" min={0} max={end} step={0.1} value={seconds}
        aria-valuetext={`t0 + ${number(seconds)} s`} onChange={event => pinStore.set(Number(event.target.value))}
        style={{ accentColor: "var(--brand)" }} />
      <label htmlFor="cursor-seconds" className="sr-only">{t("dynamic.enterSeconds")}</label>
      <input id="cursor-seconds" className="field tnum" type="number" min={0} max={end} step="any" value={+seconds.toFixed(1)} style={{ width: 96 }}
        onChange={event => { if (Number.isFinite(event.target.valueAsNumber)) pinStore.set(Math.min(end, Math.max(0, event.target.valueAsNumber))); }} />
      <span className="count">{t("dynamic.bucketHint", { begin: Math.floor(seconds), end: Math.floor(seconds) + 1 })}</span>
    </div>
    <table className="kv">
      <Head runs={runs} first={t("ui.metric")} />
      <tbody>{columns[0]?.map(([name], index) => <tr key={name}><th scope="row">{name}</th>
        <Cells runs={runs} values={columns.map(column => column[index][1])} same={t("c.sameAll")} /></tr>)}</tbody>
    </table>
  </>;
}

/** Replica actions, the controller's decisions, and the archive fingerprints for one run. */
export function RunLedger({ run, brief = false }: { run: RunView; brief?: boolean }) {
  const { t, number, state, locale } = useI18n();
  const attempt = run.attempt;
  // Fixed decimals per column so the figures line up; the unit sits in the header.
  const fixed = (value: number | null | undefined, digits: number) => value == null || !Number.isFinite(value) ? "—"
    : new Intl.NumberFormat(locale, { minimumFractionDigits: digits, maximumFractionDigits: digits }).format(value);
  const fromT0 = (at: string | null) => at && !at.startsWith("0001-") && attempt.t0 ? (Date.parse(at) - Date.parse(attempt.t0)) / 1000 : null;
  return <details className="fold">
    <summary title={run.title}><Swatch color={run.color} dash={run.dash} width={3} />{run.short}
      <small>{brief ? t("c.ledgerActions", { actions: attempt.actions.length }) : t("c.ledgerCount", { actions: attempt.actions.length, decisions: attempt.decisions.length })}</small></summary>
    <div className="fold-b">
      <div className="subhead">{t("dynamic.transition")}</div>
      {attempt.actions.length ? <div className="tbl-wrap"><table className="tbl ledger">
        <thead><tr>
          <th scope="col">{t("dynamic.transition")}</th>
          {(["dynamic.desiredAt", "dynamic.readyAt", "dynamic.releaseAt"] as const).map(key =>
            <th key={key} scope="col" className="num">{t(key)}<small>s</small></th>)}
          <th scope="col">{t("dynamic.status")}</th>
        </tr></thead>
        <tbody>{attempt.actions.map(action => <tr key={action.id}>
          <td>{number(action.fromReplicas, 0)} → {number(action.toReplicas, 0)}</td>
          {[action.desiredFromT0Seconds, action.readyFromT0Seconds, action.gpuReleaseFromT0Seconds].map((value, index) =>
            <td key={index} className="num">{fixed(value, 2)}</td>)}
          <td>{state(action.status)}</td>
        </tr>)}</tbody>
      </table></div> : <p className="panel-note">{t("dynamic.noActions")}</p>}
      {!brief && attempt.decisions.length > 0 && <>
        <div className="subhead">{t("c.decisions")}</div>
        <div className="tbl-wrap"><table className="tbl ledger">
          <thead><tr>
            <th scope="col">{t("dynamic.transition")}</th>
            {(["dynamic.observed", "dynamic.predicted", "dynamic.protected"] as const).map(key =>
              <th key={key} scope="col" className="num">{t(key)}<small>QPS</small></th>)}
            {(["dynamic.decisionAt", "dynamic.requestAt"] as const).map(key =>
              <th key={key} scope="col" className="num">{t(key)}<small>s</small></th>)}
          </tr></thead>
          <tbody>{attempt.decisions.map(decision => <tr key={decision.id}>
            <td>{decision.fromReplicas} → {decision.toReplicas}</td>
            {[decision.observedQps, decision.predictedQps, decision.protectedQps].map((value, index) =>
              <td key={index} className="num">{fixed(value, 1)}</td>)}
            <td className="num">{fixed(fromT0(decision.decisionAt), 2)}</td><td className="num">{fixed(fromT0(decision.scaleRequestedAt), 2)}</td>
          </tr>)}</tbody>
        </table></div>
      </>}
      {!brief && <><div className="subhead">{t("dynamic.evidence")}</div>
      <dl className="hashes">
        {([["Summary SHA256", attempt.evidence.summarySHA256], ["Input SHA256", attempt.evidence.inputSHA256],
          ["Ledger SHA256", attempt.evidence.ledgerSHA256], ["Requests SHA256", attempt.evidence.requestsSHA256],
          ["Boundary SHA256", attempt.evidence.boundarySHA256], ["Trace SHA256", attempt.traceSHA256],
          ["Run ID", attempt.runID], ["Comparison ID", attempt.comparisonID]] as [string, string | null][]).map(([name, value]) =>
          <div key={name} style={{ display: "contents" }}><dt>{name}</dt><dd>{value ?? "—"}</dd></div>)}
      </dl>
      </>}
    </div>
  </details>;
}
