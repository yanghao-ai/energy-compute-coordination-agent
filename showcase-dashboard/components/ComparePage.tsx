"use client";

import { useEffect, useMemo, useRef, useState } from "react";
import { useI18n } from "@/components/I18nProvider";
import { DYNAMIC_COMPARISON_LIMIT, dynamicDeploymentKey, parseDynamicSelection } from "@/lib/dynamic-catalogue";
import type { DynamicAttempt } from "@/lib/dynamic-types";
import { useAttempts, useCatalogue, useMetadata } from "@/view/data";
import { Analysis } from "./Analysis";
import { RunPicker } from "./RunPicker";
import { Crumbs, Shell } from "./Shell";

const STORAGE = "aitra-dynamic-comparison-v1";

export function ComparePage({ initialRuns }: { initialRuns?: string }) {
  const { t } = useI18n();
  const parsed = parseDynamicSelection(initialRuns ?? null);
  const [ids, setIDs] = useState<string[]>(parsed ?? []);
  const [invalid, setInvalid] = useState(parsed === null);
  const [draft, setDraft] = useState<string[]>([]);
  const dialog = useRef<HTMLDialogElement>(null);
  const restored = useRef(false);
  const { data: catalogue, error, isLoading, mutate } = useCatalogue();
  const metadata = useMetadata();

  const apply = (next: string[]) => {
    setIDs(next); setInvalid(false);
    const url = new URL(location.href);
    if (next.length) url.searchParams.set("runs", next.join(",")); else url.searchParams.delete("runs");
    history.replaceState(null, "", url);
    try { localStorage.setItem(STORAGE, next.join(",")); } catch { /* The URL stays shareable without storage. */ }
  };
  useEffect(() => {
    if (restored.current || !catalogue) return;
    restored.current = true;
    if (initialRuns !== undefined) return;
    try { const saved = parseDynamicSelection(localStorage.getItem(STORAGE)); if (saved?.length) apply(saved); } catch { /* optional */ }
  }, [catalogue, initialRuns]);

  const runs = useMemo(() => catalogue?.rounds.flatMap(round => round.runs) ?? [], [catalogue]);
  const selected = useMemo(() => ids.flatMap(id => runs.filter(run => run.id === id)), [ids, runs]);
  const { data: loaded, isLoading: loading, mutate: reload } = useAttempts(selected);
  const attempts = useMemo(() => (loaded ?? []).filter((value): value is DynamicAttempt => value != null), [loaded]);
  const missing = !!catalogue && ids.some(id => !runs.some(run => run.id === id));
  const deployments = [...new Map(selected.map(run => [dynamicDeploymentKey(run.deployment), run.deployment])).entries()];

  const open = () => { setDraft(ids); dialog.current?.showModal(); };
  // Clicking the backdrop closes the picker; closedby="any" covers browsers that support it natively.
  const backdrop = (event: React.MouseEvent<HTMLDialogElement>) => {
    if (event.target !== dialog.current) return;
    const box = dialog.current.getBoundingClientRect();
    if (event.clientX < box.left || event.clientX > box.right || event.clientY < box.top || event.clientY > box.bottom) dialog.current.close();
  };

  return <Shell active="compare">
    <div className="pagehead">
      <Crumbs items={[{ label: t("c.deployments"), href: "/" },
        ...(deployments.length === 1 ? [{ label: `${deployments[0][1].namespace}/${deployments[0][1].name}`, href: `/?deployment=${encodeURIComponent(deployments[0][0])}` }] : []),
        { label: t("ui.experimentComparison") }]} />
      <div className="titlebar">
        <h1>{t("ui.experimentComparison")}</h1>
        {ids.length > 0 && <span className="count">{t("c.selected", { count: ids.length, max: DYNAMIC_COMPARISON_LIMIT })}</span>}
        <div className="titlebar-end">
          {ids.length > 0 && <button type="button" className="btn" onClick={open} disabled={!catalogue}>{t("c.changeRuns")}</button>}
          <button type="button" className="btn" onClick={() => { void mutate(); void reload(); }}>{t("dynamic.refresh")}</button>
        </div>
      </div>
      {invalid && <p className="notice error" role="alert">{t("dynamic.invalidSelection")}</p>}
      {error && <p className="notice error" role="alert">{t("dynamic.unavailable")}</p>}
      {missing && <p className="notice error" role="alert">{t("dynamic.missingRun")}</p>}
      {loaded?.some(value => !value) && <p className="notice error" role="alert">{t("dynamic.unavailable")}</p>}
    </div>

    {(isLoading || loading) && !attempts.length && <p className="status" role="status">{t("dynamic.loading")}</p>}
    {catalogue && !ids.length && <section className="panel" aria-label={t("dynamic.candidates")}>
      <div className="modal-h"><h2>{t("c.pickRuns")}</h2></div>
      <RunPicker catalogue={catalogue} metadata={metadata} selected={ids} onChange={apply} />
    </section>}
    {attempts.length > 0 && <Analysis attempts={attempts} metadata={metadata} />}

    <dialog ref={dialog} className="modal" aria-labelledby="picker-title" onClick={backdrop} {...({ closedby: "any" } as object)}>
      <div className="modal-h">
        <h2 id="picker-title">{t("c.pickRuns")}</h2>
        <div className="end" style={{ display: "flex", gap: 8 }}>
          <button type="button" className="btn" onClick={() => dialog.current?.close()}>{t("c.cancel")}</button>
          <button type="button" className="btn btn-primary" disabled={!draft.length}
            onClick={() => { apply(draft); dialog.current?.close(); }}>{t("c.apply")}</button>
        </div>
      </div>
      {catalogue && <RunPicker catalogue={catalogue} metadata={metadata} selected={draft} onChange={setDraft} />}
    </dialog>
  </Shell>;
}
