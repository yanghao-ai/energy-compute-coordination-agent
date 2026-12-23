"use client";

import { useI18n } from "@/components/I18nProvider";
import { savingAgainst } from "@/view/runs";
import { gpuSeconds } from "@/view/efficiency";
import type { RunView } from "@/view/runs";
import { Swatch } from "./charts/util";

interface Tile { label: string; value: React.ReactNode; sub?: React.ReactNode; bad?: boolean }

function Tiles({ tiles }: { tiles: Tile[] }) {
  return <dl className={`stats${tiles.length > 4 ? " dense" : ""}`} style={{ gridTemplateColumns: `repeat(${tiles.length}, minmax(0, 1fr))` }}>
    {tiles.map(tile => <div key={tile.label}>
      <dt>{tile.label}</dt>
      <dd className={tile.bad ? "bad" : undefined}>{tile.value}</dd>
      {tile.sub != null && <dd className="stat-sub">{tile.sub}</dd>}
    </div>)}
  </dl>;
}

/**
 * The figures a reader takes away, computed from whichever runs are on the page:
 * nothing here names a strategy or a round, so it holds for any selection.
 */
export function Headline({ runs }: { runs: RunView[] }) {
  const { t, locale } = useI18n();
  const fixed = (value: number | null | undefined, digits: number) => value == null || !Number.isFinite(value) ? "—"
    : new Intl.NumberFormat(locale, { minimumFractionDigits: digits, maximumFractionDigits: digits }).format(value);
  const kJ = (run: RunView) => run.attempt.metrics.energyValid && run.attempt.metrics.energyJ != null ? run.attempt.metrics.energyJ / 1000 : null;
  const range = (values: number[], digits: number, unit = "") => !values.length ? "—"
    : Math.min(...values) === Math.max(...values) ? `${fixed(values[0], digits)}${unit}`
    : `${fixed(Math.min(...values), digits)}–${fixed(Math.max(...values), digits)}${unit}`;
  const minutes = (seconds: number | null) => seconds == null ? null : seconds / 60;
  const who = (run: RunView) => <span className="keyline"><Swatch color={run.color} dash={run.dash} />{run.short}</span>;

  // SLO results stay in the quality charts and the tables; the summary leads with energy and does not
  // single out a run's pass/fail, which depends on the SLO chosen for this scenario.
  if (runs.length === 1) {
    const run = runs[0], { metrics, slo } = run.attempt, quality = metrics.quality;
    return <Tiles tiles={[
      { label: "J/token", value: fixed(run.jpt, 4), sub: t("c.lowerBetter") },
      { label: t("c.gpuEnergy"), value: <>{fixed(kJ(run), 1)}<small>kJ</small></> },
      { label: t("c.gpuTime"), value: <>{fixed(minutes(gpuSeconds(run.attempt)), 1)}<small>GPU·min</small></> },
      { label: "TTFT p99", value: <>{fixed(quality?.ttftP99Ms, 1)}<small>ms</small></>, sub: `SLO ≤ ${fixed(slo.ttftP99MaxMs, 0)} ms` },
      { label: "TPOT p99", value: <>{fixed(quality?.tpotP99Ms, 1)}<small>ms</small></>, sub: `SLO ≤ ${fixed(slo.tpotP99MaxMs, 0)} ms` },
      { label: "Goodput", value: <>{quality?.goodputRate == null ? "—" : fixed(quality.goodputRate * 100, 2)}<small>%</small></>,
        sub: `SLO ≥ ${fixed(slo.minGoodputRate * 100, 0)}%` },
    ]} />;
  }

  const measured = runs.filter(run => run.jpt != null);
  const best = measured[0];
  if (!best) return null;
  const others = measured.slice(1);
  const savings = others.map(run => savingAgainst(best.jpt, run.jpt)).filter((value): value is number => value != null).map(value => value * 100);
  const otherEnergy = others.map(kJ).filter((value): value is number => value != null);

  // One sentence a presenter can read out: computed from the runs on the page, never written per round.
  const lead = rich(t(others.length === 1 ? "c.take.leadOne" : "c.take.lead"), {
    best: who(best), jpt: <b>{fixed(best.jpt, 4)}</b>, count: others.length, range: <b>{range(savings, 1, "%")}</b> });

  return <>
    <p className="takeaway">{lead}</p>
    <Tiles tiles={[
      { label: t("c.kpi.bestJpt"), value: fixed(best.jpt, 4), sub: who(best) },
      { label: t("c.saving", { name: best.short }), value: range(savings, 1, "%"), sub: t("c.kpi.savingSub", { count: others.length }) },
      { label: t("c.kpi.energy", { name: best.short }), value: <>{fixed(kJ(best), 1)}<small>kJ</small></>,
        sub: t("c.kpi.energySub", { range: range(otherEnergy, 1, " kJ") }) },
    ]} />
  </>;
}

/** Fill {placeholders} in a translated sentence with elements, so figures can be set in bold. */
function rich(template: string, values: Record<string, React.ReactNode>): React.ReactNode[] {
  return template.split(/(\{\w+\})/).map((part, index) => {
    const key = /^\{(\w+)\}$/.exec(part)?.[1];
    return key && key in values ? <span key={index}>{values[key]}</span> : part;
  });
}
