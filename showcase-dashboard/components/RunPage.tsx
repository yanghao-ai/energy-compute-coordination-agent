"use client";

import { useMemo } from "react";
import { useSearchParams } from "next/navigation";
import { useI18n } from "@/components/I18nProvider";
import { dynamicDeploymentKey } from "@/lib/dynamic-catalogue";
import type { DynamicAttempt } from "@/lib/dynamic-types";
import { useAttempts, useCatalogue, useMetadata } from "@/view/data";
import { runStamp, shownAlias, strategyFullNames, strategyNames, titleIfDifferent } from "@/view/runs";
import { STRATEGY } from "@/view/strategies";
import { Analysis } from "./Analysis";
import { Crumbs, Shell } from "./Shell";
import { Swatch } from "./charts/util";

/**
 * One run in depth, entered from a run in the deployment's run list. The page is fixed to that run:
 * there is no round or run switcher (go back to the list to pick another), and the engineering tables
 * (decisions, evidence hashes, cursor readings) stay on the comparison page.
 */
export function RunPage() {
  const { t, dateTime } = useI18n();
  const params = useSearchParams();
  const deploymentKey = params.get("deployment");
  const requested = params.get("attempt");
  const { data: catalogue, error, mutate } = useCatalogue();
  const metadata = useMetadata();
  const names = useMemo(() => strategyNames(t, metadata), [t, metadata]);

  // Without ?attempt= (an old link to a round), open the newest run of the deployment.
  const candidate = useMemo(() => {
    const runs = (catalogue?.rounds ?? []).flatMap(round => round.runs)
      .filter(run => !deploymentKey || dynamicDeploymentKey(run.deployment) === deploymentKey);
    return requested ? runs.find(run => run.id === requested)
      : [...runs].sort((a, b) => Date.parse(b.startedAt ?? "") - Date.parse(a.startedAt ?? ""))[0];
  }, [catalogue, deploymentKey, requested]);
  const selected = useMemo(() => candidate ? [candidate] : [], [candidate]);
  const { data: loaded, isLoading, mutate: reload } = useAttempts(selected);
  const attempt = loaded?.[0] ?? null;
  const attempts = useMemo<DynamicAttempt[]>(() => attempt ? [attempt] : [], [attempt]);
  const deployment = candidate?.deployment;
  const full = useMemo(() => strategyFullNames(t), [t]);
  // An alias that only repeats the strategy name (short or full) is not shown twice.
  const alias = candidate ? shownAlias(metadata?.runs[candidate.id]?.alias, candidate.group, names, full) : "";

  return <Shell active="deployments">
    <div className="pagehead">
      <Crumbs items={[{ label: t("c.deployments"), href: "/" },
        ...(deployment ? [{ label: `${deployment.namespace}/${deployment.name}`, href: `/?deployment=${encodeURIComponent(dynamicDeploymentKey(deployment))}` }] : []),
        { label: t("dynamic.runAnalysis") }]} />
      <div className="titlebar">
        <h1>{t("dynamic.runAnalysis")}</h1>
        <div className="titlebar-end">
          <button type="button" className="btn" onClick={() => { void mutate(); void reload(); }}>{t("dynamic.refresh")}</button>
        </div>
      </div>
      {candidate && <p className="run-identity">
        <span className="keyline" title={alias ? undefined : titleIfDifferent(full[candidate.group], names[candidate.group])}>
          <Swatch color={STRATEGY[candidate.group].color} dash={STRATEGY[candidate.group].dash} width={3} />
          <b>{alias || names[candidate.group]}</b></span>
        {alias && <span className="muted" title={titleIfDifferent(full[candidate.group], names[candidate.group])}>{names[candidate.group]}</span>}
        <span className="muted" title={dateTime(candidate.startedAt)}>{runStamp(candidate)}</span>
      </p>}
      {(error || (catalogue && !candidate) || (loaded && !attempt)) && <p className="notice error" role="alert">{t("dynamic.unavailable")}</p>}
    </div>
    {isLoading && <p className="status" role="status">{t("dynamic.loading")}</p>}
    {attempts.length > 0 && <Analysis attempts={attempts} metadata={metadata} brief />}
  </Shell>;
}
