"use client";

import { useMemo, useState } from "react";
import { useI18n } from "@/components/I18nProvider";
import type { RunMetadata } from "@/lib/comparison-runs";
import type { DynamicCandidate } from "@/lib/dynamic-catalogue";
import { MetadataUpdateError, useMetadataState } from "@/view/data";
import { toast } from "./Toast";

const fold = (value: string) => value.trim().toLocaleLowerCase();

/**
 * A run's alias, editable in place. Aliases are what the legend and tables show on screen, so they are curated
 * here in the run list and never on the chart pages. Duplicates are caught while typing, not after saving.
 */
export function AliasCell({ run }: { run: DynamicCandidate }) {
  const { t } = useI18n();
  const { metadata, update } = useMetadataState();
  const current = metadata?.runs[run.id]?.alias ?? "";
  const [draft, setDraft] = useState<string | null>(null);
  const [problem, setProblem] = useState("");
  const [busy, setBusy] = useState(false);
  const taken = useMemo(() => new Set(Object.entries(metadata?.runs ?? {})
    .filter(([id, note]) => id !== run.id && note.alias).map(([, note]) => fold(note.alias))), [metadata, run.id]);

  if (draft === null) return <span className="alias-cell">
    {current || <span className="muted">—</span>}
    <button type="button" className="btn btn-quiet alias-edit" aria-label={`${t("c.editAlias")} · ${current || run.id.slice(-6)}`}
      disabled={!metadata} onClick={() => { setDraft(current); setProblem(""); }}>{t("c.edit")}</button>
  </span>;

  const value = draft.trim();
  const duplicate = !!value && taken.has(fold(value));
  const unchanged = value === current;
  const save = async () => {
    if (duplicate || unchanged) { if (unchanged) setDraft(null); return; }
    setBusy(true); setProblem("");
    try {
      // The save-run action replaces the whole annotation, so the run's tags go along unchanged.
      const strategyTag = `strategy-${run.group.toLowerCase()}`;
      const tagIDs = metadata?.runs[run.id]?.tagIDs ?? (metadata?.tags.some(tag => tag.id === strategyTag) ? [strategyTag] : []);
      await update({ type: "save-run", id: run.id, alias: value, tagIDs });
      setDraft(null); toast(t("compare.saved"));
    } catch (error) { setProblem(t(error instanceof MetadataUpdateError ? error.message : "compare.saveFailed")); }
    finally { setBusy(false); }
  };
  const id = `alias-${run.id.slice(-12)}`;
  return <form className="alias-form" onSubmit={event => { event.preventDefault(); void save(); }}
    onKeyDown={event => { if (event.key === "Escape") { event.preventDefault(); setDraft(null); } }}>
    <label className="sr-only" htmlFor={id}>{t("compare.alias")}</label>
    <input id={id} className="field" value={draft} maxLength={80} autoFocus placeholder={t("c.aliasPlaceholder")}
      aria-invalid={duplicate || !!problem} aria-describedby={`${id}-msg`} onChange={event => { setDraft(event.target.value); setProblem(""); }} />
    <button type="submit" className="btn btn-primary" disabled={busy || duplicate}>{t("c.save")}</button>
    <button type="button" className="btn btn-quiet" onClick={() => setDraft(null)}>{t("c.cancel")}</button>
    <span id={`${id}-msg`} className="field-error" role="alert">{duplicate ? t("dynamic.aliasDuplicate") : problem}</span>
  </form>;
}

/** The names the "deduplicate-aliases" action will give, computed the same way so they can be shown first. */
function numbered(metadata: RunMetadata): { id: string; from: string; to: string }[] {
  const runs = metadata.runs;
  const used = new Set(Object.values(runs).filter(run => run.alias).map(run => run.alias.toLocaleLowerCase()));
  const groups = new Map<string, string[]>();
  for (const [key, run] of Object.entries(runs).sort(([a], [b]) => a.localeCompare(b))) {
    if (!run.alias) continue;
    const name = run.alias.toLocaleLowerCase();
    groups.set(name, [...groups.get(name) ?? [], key]);
  }
  const out: { id: string; from: string; to: string }[] = [];
  for (const ids of groups.values()) {
    if (ids.length < 2) continue;
    let index = 1;
    for (const id of ids) {
      const base = Array.from(runs[id].alias);
      let name: string;
      do {
        const suffix = ` (${index++})`;
        while (base.join("").length + suffix.length > 80) base.pop();
        name = base.join("") + suffix;
      } while (used.has(name.toLocaleLowerCase()));
      used.add(name.toLocaleLowerCase());
      out.push({ id, from: runs[id].alias, to: name });
    }
  }
  return out;
}

/**
 * Older aliases may repeat (saved before duplicates were refused). This only appears when they do, shows each
 * old → new name first, and numbers them only after an explicit confirmation. Renaming them properly afterwards
 * is done in the alias column.
 */
export function DuplicateAliases({ runs }: { runs: DynamicCandidate[] }) {
  const { t } = useI18n();
  const { metadata, update } = useMetadataState();
  const [open, setOpen] = useState(false);
  const [busy, setBusy] = useState(false);
  const plan = useMemo(() => metadata ? numbered(metadata) : [], [metadata]);
  if (!plan.length) return null;
  const groups = new Set(plan.map(item => fold(item.from))).size;
  const stamp = (id: string) => runs.find(run => run.id === id)?.id.slice(-6) ?? id.slice(-6);
  const apply = async () => {
    setBusy(true);
    try { await update({ type: "deduplicate-aliases" }); setOpen(false); toast(t("compare.saved")); }
    catch (error) { toast(t(error instanceof MetadataUpdateError ? error.message : "compare.saveFailed"), "error"); }
    finally { setBusy(false); }
  };
  return <div className="notice dup-aliases" role="status">
    <div className="dup-head">
      <span>{t("c.dupFound", { groups, runs: plan.length })}</span>
      {!open && <button type="button" className="btn" onClick={() => setOpen(true)}>{t("c.dupReview")}</button>}
    </div>
    {open && <>
      <p>{t("c.dupExplain")}</p>
      <table className="tbl compact dup-plan">
        <thead><tr><th scope="col">{t("c.dupRun")}</th><th scope="col">{t("c.dupFrom")}</th><th scope="col">{t("c.dupTo")}</th></tr></thead>
        <tbody>{plan.map(item => <tr key={item.id}><td className="run-id">{stamp(item.id)}</td><td>{item.from}</td><td><b>{item.to}</b></td></tr>)}</tbody>
      </table>
      <div className="dup-actions">
        <button type="button" className="btn btn-primary" disabled={busy} onClick={() => void apply()}>{t("c.dupApply")}</button>
        <button type="button" className="btn btn-quiet" onClick={() => setOpen(false)}>{t("c.cancel")}</button>
      </div>
    </>}
  </div>;
}
