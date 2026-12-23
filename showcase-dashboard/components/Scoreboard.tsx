"use client";

import { useI18n } from "@/components/I18nProvider";
import { useFocus } from "@/view/store";
import { savingAgainst } from "@/view/runs";
import { gpuSeconds } from "@/view/efficiency";
import type { RunView } from "@/view/runs";
import { Swatch } from "./charts/util";

export function Verdict({ pass, label }: { pass: boolean; label: string }) {
  return <span className={`verdict ${pass ? "pass" : "fail"}`}>
    <svg width="14" height="14" viewBox="0 0 14 14" aria-hidden="true">
      {pass ? <path d="M2.5 7.4l3 3 6-6.6" fill="none" stroke="currentColor" strokeWidth="1.8" strokeLinecap="round" strokeLinejoin="round" />
        : <path d="M3.2 3.2l7.6 7.6M10.8 3.2l-7.6 7.6" fill="none" stroke="currentColor" strokeWidth="1.8" strokeLinecap="round" />}
    </svg>{label}
  </span>;
}

export function RunName({ run }: { run: RunView }) {
  return <div className="run">
    <Swatch color={run.color} dash={run.dash} width={3} />
    <div className="run-text" title={run.title}><div className="run-name">{run.short}</div><div className="run-id">{run.stamp}</div></div>
  </div>;
}

/** The headline table: one row per run, the figures a reader compares first. */
export function Scoreboard({ runs }: { runs: RunView[] }) {
  const { t, locale } = useI18n();
  const focus = useFocus();
  const fixed = (value: number | null | undefined, digits: number) => value == null || !Number.isFinite(value) ? "—"
    : new Intl.NumberFormat(locale, { minimumFractionDigits: digits, maximumFractionDigits: digits }).format(value);
  const many = runs.length > 1;
  const best = runs.find(run => run.jpt != null) ?? null;
  const max = Math.max(...runs.map(run => run.jpt ?? 0));

  return <div className="tbl-wrap">
    <table className="tbl score">
      <caption className="sr-only">{t("dynamic.summary")}</caption>
      <thead><tr>
        <th scope="col" style={{ width: many ? "29%" : undefined }}>{t("c.run")}</th>
        <th scope="col" style={{ width: many ? "19%" : undefined }}>J/token</th>
        {many && <th scope="col" className="num">{t("c.saving", { name: best?.short ?? "—" })}<small>%</small></th>}
        <th scope="col" className="num">{t("c.gpuEnergy")}<small>kJ</small></th>
        <th scope="col" className="num">{t("c.gpuTime")}<small>GPU·min</small></th>
        <th scope="col" className="num">TTFT p99<small>ms</small></th>
        <th scope="col" className="num">TPOT p99<small>ms/token</small></th>
        <th scope="col" className="num">Goodput<small>%</small></th>
        <th scope="col" className="verdict-col">SLO</th>
      </tr></thead>
      <tbody>{runs.map(run => {
        const { metrics } = run.attempt, quality = metrics.quality;
        const saving = savingAgainst(best?.jpt ?? null, run.jpt);
        return <tr key={run.id} data-dim={focus != null && focus !== run.id}>
          <th scope="row"><RunName run={run} /></th>
          <td>{many ? <div className="jpt">
            <div className="bar"><i style={{ width: `${run.jpt == null || max <= 0 ? 0 : (run.jpt / max) * 100}%`, background: run.color }} /></div>
            <span className="jpt-v">{fixed(run.jpt, 4)}</span>
          </div> : <span className="jpt-v">{fixed(run.jpt, 4)}</span>}</td>
          {many && <td className="num">{run === best ? <span className="best">{t("c.baseline")}</span>
            : saving == null ? "—" : `${fixed(saving * 100, 1)}%`}</td>}
          <td className="num">{metrics.energyValid && metrics.energyJ != null ? fixed(metrics.energyJ / 1000, 1) : "—"}</td>
          <td className="num">{(() => { const seconds = gpuSeconds(run.attempt); return seconds == null ? "—" : fixed(seconds / 60, 1); })()}</td>
          <td className="num">{fixed(quality?.ttftP99Ms, 1)}</td>
          <td className="num">{fixed(quality?.tpotP99Ms, 1)}</td>
          <td className="num">
            {quality?.goodputRate == null ? "—" : fixed(quality.goodputRate * 100, 2)}</td>
          <td className="verdict-col">{metrics.error ? <Verdict pass={false} label={t("dynamic.failed")} />
            : !quality || metrics.sloPass == null ? "—" : <Verdict pass={metrics.sloPass} label={t(metrics.sloPass ? "ui.pass" : "ui.fail")} />}</td>
        </tr>;
      })}</tbody>
    </table>
  </div>;
}
