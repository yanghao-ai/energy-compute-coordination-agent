"use client";

import Link from "next/link";
import { useEffect, useMemo, useRef, useState } from "react";
import { useI18n } from "@/components/I18nProvider";
import { dynamicDeploymentKey, filterDynamicCandidates } from "@/lib/dynamic-catalogue";
import type { DynamicCandidate, DynamicCatalogue } from "@/lib/dynamic-catalogue";
import type { DynamicGroup } from "@/lib/dynamic-types";
import type { RunMetadata } from "@/lib/comparison-runs";
import { useRouter, useSearchParams } from "next/navigation";
import { useCatalogue, useMetadata } from "@/view/data";
import { runStamp, strategyFullNames, strategyNames, titleIfDifferent } from "@/view/runs";
import { DIMENSIONS, inDimension, STRATEGY, STRATEGY_DIMENSION, STRATEGY_ORDER } from "@/view/strategies";
import type { StrategyDimension } from "@/view/strategies";
import { Crumbs, Shell } from "./Shell";
import { Swatch } from "./charts/util";
import { comparisonLabel } from "@/lib/comparison-label";
import { AliasCell, DuplicateAliases } from "./AliasEditing";

type Round = DynamicCatalogue["rounds"][number];
const RECENT = 10, PAGE = 20;

const newestFirst = (runs: DynamicCandidate[]) => [...runs].sort((a, b) => Date.parse(b.startedAt ?? "") - Date.parse(a.startedAt ?? ""));

/**
 * One row per run, newest first. Runs are listed on their own, not folded into rounds:
 * a round can hold several runs of one strategy, and each is analysed on its own page.
 */
function RunsTable({ runs, names, showDeployment = false, footer }: {
  runs: DynamicCandidate[]; names: Record<string, string>; showDeployment?: boolean; footer?: React.ReactNode;
}) {
  const { t, number, dateTime } = useI18n();
  const full = useMemo(() => strategyFullNames(t), [t]);
  const arrival = (mode: string) => { const key = `c.arrival.${mode}`, label = t(key); return label === key ? mode : label; };
  const href = (run: DynamicCandidate) => `/dynamic?deployment=${encodeURIComponent(dynamicDeploymentKey(run.deployment))}&attempt=${run.id}`;
  // When the table fits, the wrapper stops being a scroll box so the header row can stick to the page;
  // when it is wider (narrow window, longer English labels) it scrolls sideways instead of spilling out.
  const wrap = useRef<HTMLDivElement>(null);
  const [fits, setFits] = useState(false);
  useEffect(() => {
    const box = wrap.current, table = box?.querySelector("table");
    if (!box || !table) return;
    const check = () => setFits(table.offsetWidth <= box.clientWidth);
    const observer = new ResizeObserver(check);
    observer.observe(box); observer.observe(table);
    return () => observer.disconnect();
  }, []);
  return <>
    <div ref={wrap} className="tbl-wrap stick" data-fits={fits || undefined}><table className="tbl runs">
      <thead><tr>
        <th scope="col">{t("compare.startTime")}</th>
        <th scope="col">{t("ui.controlStrategy")}</th>
        <th scope="col">{t("compare.alias")}</th>
        {showDeployment && <th scope="col">{t("cross.deployment")}</th>}
        <th scope="col">{t("ui.targetLoad")}</th>
        <th scope="col" className="num">{t("ui.initialReplicas")}</th>
        <th scope="col" className="num">{t("ui.formalWindow")}</th>
        <th scope="col"><span className="sr-only">{t("c.actions")}</span></th>
      </tr></thead>
      <tbody>{runs.map(run => <tr key={run.id}>
        <th scope="row" className="nowrap" title={dateTime(run.startedAt)}>{runStamp(run).split(" · ")[0]}<small className="run-id">{run.id.slice(-6)}</small></th>
        <td className="nowrap"><span className="keyline" title={titleIfDifferent(full[run.group], names[run.group])}><Swatch color={STRATEGY[run.group].color} dash={STRATEGY[run.group].dash} width={3} />{names[run.group]}</span>
          {run.error && <span className="tag-bad">{t("dynamic.failed")}</span>}</td>
        <td><AliasCell run={run} /></td>
        {showDeployment && <td className="mono">{run.deployment.name}</td>}
        <td className="nowrap">{run.qpsMin === run.qpsMax ? number(run.qpsMin) : `${number(run.qpsMin)}–${number(run.qpsMax)}`} QPS
          <span className="muted"> · {arrival(run.arrivalMode)}</span></td>
        <td className="num">{number(run.initialReplicas, 0)}</td>
        <td className="num nowrap">{number(run.formalSeconds, 0)} s</td>
        <td className="nowrap" style={{ textAlign: "right" }}><Link href={href(run)} title={t("dynamic.runAnalysis")}>{t("c.openAnalysis")}</Link></td>
      </tr>)}</tbody>
    </table></div>
    {footer}
  </>;
}

/** Page numbers to show: all of them up to 7, else first, last and the neighbours of the current one, with gaps. */
function pageItems(page: number, pages: number): (number | null)[] {
  if (pages <= 7) return Array.from({ length: pages }, (_, i) => i + 1);
  const keep = [...new Set([1, 2, page - 1, page, page + 1, pages - 1, pages])].filter(n => n >= 1 && n <= pages).sort((a, b) => a - b);
  return keep.flatMap((n, i) => i && n - keep[i - 1] > 1 ? [null, n] : [n]);
}

/**
 * Numbered pages for a reference table: rows keep their place, the footer stays reachable,
 * and the page lives in the address (?page=), so Back and shared links return to the same rows.
 */
function Pager({ page, pages, total, href }: { page: number; pages: number; total: number; href: (page: number) => string }) {
  const { t, number } = useI18n();
  const from = (page - 1) * PAGE + 1, to = Math.min(page * PAGE, total);
  const step = (target: number, label: string, rel: "prev" | "next") => target >= 1 && target <= pages
    ? <Link className="btn" href={href(target)} scroll={false} rel={rel}>{label}</Link>
    : <span className="btn" aria-disabled="true">{label}</span>;
  return <nav className="pager" aria-label={t("c.pagination")}>
    <span className="muted tnum">{t("c.pageRange", { from: number(from, 0), to: number(to, 0), total: number(total, 0) })}</span>
    <ol>
      <li>{step(page - 1, `‹ ${t("c.prevPage")}`, "prev")}</li>
      {pageItems(page, pages).map((n, i) => <li key={n ?? `gap-${i}`}>{n === null ? <span className="gap" aria-hidden="true">…</span>
        : <Link className="btn tnum" href={href(n)} scroll={false} aria-current={n === page ? "page" : undefined} aria-label={t("c.pageN", { page: number(n, 0) })}>{number(n, 0)}</Link>}</li>)}
      <li>{step(page + 1, `${t("c.nextPage")} ›`, "next")}</li>
    </ol>
  </nav>;
}

/** Saved combinations as one-click entries into the comparison, for presenting. */
function SavedCombos({ catalogue, metadata, names }: { catalogue: DynamicCatalogue; metadata?: RunMetadata; names: Record<string, string> }) {
  const { t } = useI18n();
  const runs = catalogue.rounds.flatMap(round => round.runs);
  const combos = (metadata?.comparisons ?? []).map(combo => ({ ...combo, live: combo.runIDs.filter(id => runs.some(run => run.id === id)) }))
    .filter(combo => combo.live.length);
  if (!combos.length) return null;
  return <section className="section" aria-labelledby="h-combos">
    <div className="section-h"><h2 id="h-combos">{t("dynamic.savedComparisons")}</h2></div>
    <div className="combo-cards">{combos.map(combo => <Link key={combo.id} className="combo-card" href={`/compare?runs=${combo.live.join(",")}`}>
      <b>{comparisonLabel(combo.name, t)}</b>
      <span className="combo-swatches">{combo.live.map(id => { const run = runs.find(value => value.id === id)!;
        return <span key={id} className="keyline"><Swatch color={STRATEGY[run.group].color} dash={STRATEGY[run.group].dash} /><span>{names[run.group]}</span></span>; })}</span>
    </Link>)}</div>
  </section>;
}

export function DeploymentsPage({ selectedKey }: { selectedKey: string | null }) {
  const { t, number, dateTime } = useI18n();
  const [query, setQuery] = useState("");
  const { data, error, isLoading, isValidating, mutate } = useCatalogue();
  const metadata = useMetadata();
  const names = useMemo(() => strategyNames(t, metadata), [t, metadata]);
  const full = useMemo(() => strategyFullNames(t), [t]);
  const aliases = useMemo(() => Object.fromEntries(Object.entries(metadata?.runs ?? {}).map(([id, note]) => [id, note.alias])), [metadata]);
  // The strategy filter lives in the address (?group=P), so a filtered list can be linked.
  const params = useSearchParams();
  const router = useRouter();
  const dimension = DIMENSIONS.some(value => value.id === params.get("dimension"))
    ? params.get("dimension") as StrategyDimension
    : params.get("group") && STRATEGY_ORDER.includes(params.get("group") as DynamicGroup)
      ? STRATEGY_DIMENSION[params.get("group") as DynamicGroup] : null;
  const group = (STRATEGY_ORDER as readonly string[]).includes(params.get("group") ?? "") ? params.get("group") as DynamicGroup : null;
  const activeGroup = group && inDimension(group, dimension) ? group : null;
  const setDimension = (next: StrategyDimension | null) => {
    const query = new URLSearchParams(params.toString());
    if (next) query.set("dimension", next); else query.delete("dimension");
    query.delete("group"); query.delete("page");
    router.replace(`/?${query}`, { scroll: false });
  };
  const setGroup = (next: DynamicGroup | null) => {
    const query = new URLSearchParams(params.toString());
    if (next) query.set("group", next); else query.delete("group");
    query.delete("page"); // a new filter starts on its first page
    router.replace(`/?${query}`, { scroll: false });
  };

  const deployments = useMemo(() => {
    const map = new Map<string, { deployment: DynamicCandidate["deployment"]; rounds: Round[] }>();
    for (const round of data?.rounds ?? []) for (const key of new Set(round.runs.map(run => dynamicDeploymentKey(run.deployment)))) {
      const runs = round.runs.filter(run => dynamicDeploymentKey(run.deployment) === key);
      const entry = map.get(key) ?? { deployment: runs[0].deployment, rounds: [] };
      entry.rounds.push({ ...round, runs, attempts: runs.length, groups: [...new Set(runs.map(run => run.group))], arrivalMode: runs[0].arrivalMode });
      map.set(key, entry);
    }
    return map;
  }, [data]);
  const selected = selectedKey ? deployments.get(selectedKey) : null;
  const allRuns = useMemo(() => newestFirst(selected?.rounds.flatMap(round => round.runs) ?? []), [selected]);
  const scopedRuns = data ? newestFirst(selected?.rounds.flatMap(round => round.runs) ?? data.rounds.flatMap(round => round.runs)) : [];
  const dimensionRuns = scopedRuns.filter(run => inDimension(run.group, dimension));
  const listed = filterDynamicCandidates(dimensionRuns, {
    query, group: activeGroup ?? "", deployment: "", replicas: "", since: "", until: "",
  }, Object.fromEntries(STRATEGY_ORDER.map(group => [group, `${names[group]} ${full[group]}`])), aliases, metadata);
  const visibleIDs = new Set(listed.map(run => run.id));
  const pages = Math.max(1, Math.ceil(listed.length / PAGE));
  const page = Math.min(pages, Math.max(1, Number.parseInt(params.get("page") ?? "1", 10) || 1));
  const pageHref = (target: number) => {
    const query = new URLSearchParams(params.toString());
    if (target > 1) query.set("page", String(target)); else query.delete("page");
    return `/?${query}`;
  };
  // After turning a page from the pager under the table, bring the top of the list back into view.
  const runsSection = useRef<HTMLElement>(null);
  const lastPage = useRef(page);
  useEffect(() => {
    if (lastPage.current === page) return;
    lastPage.current = page;
    const section = runsSection.current;
    if (section && section.getBoundingClientRect().top < 0) section.scrollIntoView({ block: "start" });
  }, [page]);
  const matching = [...deployments].map(([key, entry]) => [key, { ...entry, rounds: entry.rounds.map(round => ({ ...round,
    runs: round.runs.filter(run => visibleIDs.has(run.id)),
  })).filter(round => round.runs.length) }] as const).filter(([, entry]) => entry.rounds.length);
  const models = (rounds: Round[]) => [...new Set(rounds.flatMap(round => round.runs.map(run => run.deployment.servedModel)))].filter(Boolean).join(" / ");
  const refresh = <button type="button" className="btn" disabled={isValidating} onClick={() => void mutate()}>{t("ui.refreshDeploymentsAndRuns")}</button>;

  return <Shell active="deployments">
    <div className="pagehead">
      <Crumbs items={selectedKey ? [{ label: t("c.deployments"), href: "/" },
        { label: selected ? `${selected.deployment.namespace}/${selected.deployment.name}` : "—" }] : [{ label: t("c.deployments") }]} />
      <div className="titlebar">
        <h1>{selectedKey ? selected?.deployment.name ?? t("ui.deploymentNotFound") : t("ui.deploymentDirectory").trim()}</h1>
        {!selectedKey && data && <span className="count">{t("deployment.counts", { deployments: number(deployments.size, 0), runs: number(data.rounds.reduce((total, round) => total + round.runs.length, 0), 0) })}</span>}
        <div className="titlebar-end">{refresh}</div>
      </div>
      {error && <p className="notice error" role="alert">{t("ui.unableToLoadTheDirectoryRefreshToRetry")}</p>}
    </div>
    {isLoading && <p className="status" role="status">{t("ui.loadingDeploymentsAndRuns")}</p>}

    {data && (!selectedKey || selected) && <section className="section" aria-labelledby="h-dimensions">
      <div className="section-h"><h2 id="h-dimensions">{t("c.dimensions")}</h2>
        <button type="button" className="btn" aria-pressed={!dimension} onClick={() => setDimension(null)}>{t("c.allDimensions")}</button></div>
      <div className="panel"><div className="tbl-wrap"><table className="tbl compact strategies"><tbody>
        {DIMENSIONS.map((value, index) => <tr key={value.id} aria-selected={dimension === value.id}>
          <th scope="row"><button type="button" className="row-button" aria-pressed={dimension === value.id}
            onClick={() => setDimension(dimension === value.id ? null : value.id)}>{index + 1}. {value.name}</button></th>
          <td>{t(`c.dimension.${value.id}`)}</td>
          <td className="num">{t("deployment.runCount", { count: number(scopedRuns.filter(run => inDimension(run.group, value.id)).length, 0) })}</td>
        </tr>)}
      </tbody></table></div></div>
    </section>}

    {data && dimension && (!selectedKey || selected) && <section className="section" aria-labelledby="h-strategies">
      <div className="section-h"><h2 id="h-strategies">{t("deployment.strategies")}</h2><p>{t("c.strategyFilterHint")}</p></div>
      <div className="panel"><div className="tbl-wrap"><table className="tbl compact strategies"><tbody>
        <tr aria-selected={!group}><th scope="row" colSpan={2}><button type="button" className="row-button" aria-pressed={!group}
          onClick={() => setGroup(null)}>{t("dynamic.allStrategies")}</button></th>
          <td className="num">{t("deployment.runCount", { count: number(dimensionRuns.length, 0) })}</td></tr>
        {STRATEGY_ORDER.filter(value => inDimension(value, dimension)).map(value => {
          const count = scopedRuns.filter(run => run.group === value).length;
          return <tr key={value} aria-selected={group === value} data-empty={!count || undefined}>
            <th scope="row"><button type="button" className="row-button" disabled={!count} aria-pressed={group === value}
              onClick={() => setGroup(group === value ? null : value)}>
              <span className="keyline" title={titleIfDifferent(full[value], names[value])}>
                <Swatch color={STRATEGY[value].color} dash={STRATEGY[value].dash} width={3} />{names[value]}</span>
            </button></th>
            <td className="muted">{t(`dynamic.strategyDescription${value}`)}</td>
            <td className="num">{t("deployment.runCount", { count: number(count, 0) })}</td>
          </tr>;
        })}
      </tbody></table></div></div>
    </section>}

    {data && (!selectedKey || selected) && <div className="toolbar">
        <label className="sr-only" htmlFor="deployment-search">{t("dynamic.search")}</label>
        <input id="deployment-search" className="field grow" type="search" value={query} onChange={event => setQuery(event.target.value)}
          placeholder={t("dynamic.search")} style={{ maxWidth: 420 }} />
    </div>}
    {data && !selectedKey && <section className="panel" aria-label={t("ui.deploymentDirectory")}>
      <div className="tbl-wrap"><table className="tbl">
        <thead><tr>
          <th scope="col">{t("cross.deployment")}</th><th scope="col">{t("ui.cluster")}</th><th scope="col">{t("ui.namespace")}</th>
          <th scope="col">{t("cross.model")}</th><th scope="col" className="num">{t("c.runs")}</th><th scope="col">{t("c.lastRun")}</th>
        </tr></thead>
        <tbody>{matching.map(([key, entry]) => <tr key={key}>
          <th scope="row"><Link className="mono" style={{ fontWeight: 600 }} href={`/?deployment=${encodeURIComponent(key)}${dimension ? `&dimension=${dimension}` : ""}${group ? `&group=${group}` : ""}`}>{entry.deployment.name}</Link></th>
          <td className="mono">{entry.deployment.clusterID}</td><td className="mono">{entry.deployment.namespace}</td>
          <td className="mono">{models(entry.rounds)}</td><td className="num">{number(entry.rounds.reduce((total, round) => total + round.runs.length, 0), 0)}</td>
          <td className="nowrap">{(() => { const last = newestFirst(entry.rounds.flatMap(round => round.runs))[0];
            return last ? <span title={dateTime(last.startedAt)}>{runStamp(last).split(" · ")[0]}</span> : "—"; })()}</td>
        </tr>)}</tbody>
      </table></div>
      {!matching.length && <p className="status" role="status">{t(query ? "ui.noMatchingDeployments" : "ui.noExperimentRuns")}</p>}
    </section>}

    {data && !selectedKey && <SavedCombos catalogue={data} metadata={metadata} names={names} />}

    {data && !selectedKey && data.rounds.length > 0 && <section className="section" aria-labelledby="h-recent">
      <div className="section-h"><h2 id="h-recent">{t("c.recentRuns")}</h2>
        <p>{t("c.recentRunsHint", { shown: number(Math.min(RECENT, listed.length), 0) })}</p></div>
      {/* A preview, not a second full list: with one deployment the way to every run is its page. */}
      <div className="panel"><RunsTable runs={listed.slice(0, RECENT)} names={names}
        showDeployment={deployments.size > 1} footer={matching.length === 1 && (() => { const [key] = matching[0];
          return listed.length > RECENT && <div className="more-row"><Link href={`/?deployment=${encodeURIComponent(key)}${dimension ? `&dimension=${dimension}` : ""}${group ? `&group=${group}` : ""}`}>{t("c.viewAllRuns", { count: number(listed.length, 0) })} →</Link></div>; })()} /></div>
      {!listed.length && <p className="status" role="status">{t(query ? "dynamic.noCandidates" : "ui.noExperimentRuns")}</p>}
    </section>}

    {data && selectedKey && selected && <>
      <dl className="facts" style={{ marginTop: 0 }}>
        {[[t("ui.cluster"), selected.deployment.clusterID], [t("ui.namespace"), selected.deployment.namespace],
          [t("cross.deployment"), selected.deployment.name], [t("cross.model"), models(selected.rounds)], ["UID", selected.deployment.uid]].map(([name, value]) =>
          <div key={name}><dt>{name}</dt><dd>{value}</dd></div>)}
      </dl>

      <section className="section" aria-labelledby="h-runs" ref={runsSection}>
        <div className="section-h"><h2 id="h-runs">{t("ui.experimentRuns40").trim()}</h2>
          <p>{group ? t("c.runsOfStrategy", { count: number(listed.length, 0), name: names[group] }) : t("deployment.runCount", { count: number(listed.length, 0) })}</p></div>
        <DuplicateAliases runs={allRuns} />
        <div className="panel"><RunsTable runs={listed.slice((page - 1) * PAGE, page * PAGE)} names={names}
          footer={pages > 1 && <Pager page={page} pages={pages} total={listed.length} href={pageHref} />} /></div>
      </section>
    </>}
    {data && selectedKey && !selected && <p className="notice error" role="alert">{t("ui.deploymentNotFound")}</p>}
  </Shell>;
}
