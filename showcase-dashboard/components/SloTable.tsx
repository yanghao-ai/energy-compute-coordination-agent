"use client";

import { useI18n } from "@/components/I18nProvider";
import { useFocus } from "@/view/store";
import type { RunView } from "@/view/runs";
import type { DynamicAttempt } from "@/lib/dynamic-types";
import { RunName, Verdict } from "./Scoreboard";

type Item = "ttft" | "tpot" | "success" | "goodput";

/**
 * Worst 60 s window of each SLO item, over the windows the SLO is judged on (those with enough requests).
 * Against the exported data this reproduces the run's own SLO verdict for every run that finished.
 */
function worst(attempt: DynamicAttempt, item: Item): number | null {
  const least = (attempt.slo as { minRequests?: number }).minRequests ?? 0;
  const values = attempt.qualitySeries.filter(point => point.quality.expected >= least).map(point => {
    const quality = point.quality;
    return item === "ttft" ? quality.ttftP99Ms : item === "tpot" ? quality.tpotP99Ms
      : item === "success" ? quality.successRate : quality.goodputRate;
  }).filter((value): value is number => typeof value === "number" && Number.isFinite(value));
  if (!values.length) return null;
  return item === "ttft" || item === "tpot" ? Math.max(...values) : Math.min(...values);
}

function Cross() {
  return <svg width="12" height="12" viewBox="0 0 14 14" aria-hidden="true" style={{ marginRight: 4, verticalAlign: "-1px" }}>
    <path d="M3.2 3.2l7.6 7.6M10.8 3.2l-7.6 7.6" fill="none" stroke="currentColor" strokeWidth="2" strokeLinecap="round" />
  </svg>;
}

/** One row per run: the worst window of each SLO item next to its limit, then the run's verdict. */
export function SloTable({ runs }: { runs: RunView[] }) {
  const { t, locale } = useI18n();
  const focus = useFocus();
  const fixed = (value: number, digits: number) =>
    new Intl.NumberFormat(locale, { minimumFractionDigits: digits, maximumFractionDigits: digits }).format(value);
  const limits = (read: (attempt: DynamicAttempt) => number) => [...new Set(runs.map(run => read(run.attempt)))];
  const items: { key: Item; title: string; unit: string; kind: "max" | "min"; limit: (attempt: DynamicAttempt) => number;
    show: (value: number) => string }[] = [
    { key: "ttft", title: "TTFT p99", unit: "ms", kind: "max", limit: attempt => attempt.slo.ttftP99MaxMs, show: value => fixed(value, 0) },
    { key: "tpot", title: "TPOT p99", unit: "ms/token", kind: "max", limit: attempt => attempt.slo.tpotP99MaxMs, show: value => fixed(value, 1) },
    { key: "success", title: t("c.chart.success"), unit: "%", kind: "min", limit: attempt => attempt.slo.minCompletionRate * 100,
      show: value => fixed(value, value >= 99.995 ? 0 : 2) },
    { key: "goodput", title: "Goodput", unit: "%", kind: "min", limit: attempt => attempt.slo.minGoodputRate * 100,
      show: value => fixed(value, value >= 99.995 ? 0 : 2) },
  ];

  return <div className="tbl-wrap">
    <table className="tbl score slo">
      <caption className="sr-only">{t("c.slo.title")}</caption>
      <thead><tr>
        <th scope="col" style={{ width: "29%" }}>{t("c.run")}</th>
        {items.map(item => <th key={item.key} scope="col" className="num">{item.title}
          <small>{limits(item.limit).map(value => `${item.kind === "max" ? "≤" : "≥"} ${fixed(value, 0)}`).join(" / ")} {item.unit}</small></th>)}
        <th scope="col" className="verdict-col">SLO</th>
      </tr></thead>
      <tbody>{runs.map(run => {
        const { metrics } = run.attempt;
        return <tr key={run.id} data-dim={focus != null && focus !== run.id}>
          <th scope="row"><RunName run={run} /></th>
          {items.map(item => {
            const raw = worst(run.attempt, item.key);
            const value = raw == null ? null : item.unit === "%" ? raw * 100 : raw;
            const limit = item.limit(run.attempt);
            const breach = value != null && (item.kind === "max" ? value > limit : value < limit);
            return <td key={item.key} className={`num${breach ? " bad" : ""}`}>
              {value == null ? "—" : <>{breach && <Cross />}{item.show(value)}</>}</td>;
          })}
          <td className="verdict-col">{metrics.error ? <Verdict pass={false} label={t("dynamic.failed")} />
            : metrics.sloPass == null ? "—" : <Verdict pass={metrics.sloPass} label={t(metrics.sloPass ? "ui.pass" : "ui.fail")} />}</td>
        </tr>;
      })}</tbody>
    </table>
  </div>;
}
