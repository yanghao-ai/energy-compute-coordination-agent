"use client";

import { useMemo, useState } from "react";
import { MetadataUpdateError, useMetadataState } from "@/view/data";
import { toast } from "./Toast";
import { useI18n } from "@/components/I18nProvider";
import { DYNAMIC_COMPARISON_LIMIT, filterDynamicCandidates } from "@/lib/dynamic-catalogue";
import type { DynamicCandidate, DynamicCatalogue } from "@/lib/dynamic-catalogue";
import type { DynamicGroup } from "@/lib/dynamic-types";
import type { RunMetadata } from "@/lib/comparison-runs";
import { runStamp, shownAlias, strategyFullNames, strategyNames, titleIfDifferent } from "@/view/runs";
import { STRATEGY, STRATEGY_ORDER } from "@/view/strategies";
import { Swatch } from "./charts/util";
import { Verdict } from "./Scoreboard";
import { comparisonLabel } from "@/lib/comparison-label";

/** The newest run of each strategy in a round, own policy first, at most four. */
export function roundSelection(runs: DynamicCandidate[]): string[] {
  const latest = new Map<DynamicGroup, DynamicCandidate>();
  for (const run of runs) {
    const held = latest.get(run.group);
    if (!held || Date.parse(run.startedAt ?? "") > Date.parse(held.startedAt ?? "")) latest.set(run.group, run);
  }
  return STRATEGY_ORDER.flatMap(group => latest.has(group) ? [latest.get(group)!.id] : []).slice(0, DYNAMIC_COMPARISON_LIMIT);
}

export function RunStatus({ run }: { run: Pick<DynamicCandidate, "error" | "sloPass" | "energyValid" | "chainPass"> }) {
  const { t } = useI18n();
  if (run.error) return <Verdict pass={false} label={t("dynamic.failed")} />;
  if (run.sloPass == null) return <span className="muted">—</span>;
  return <Verdict pass={run.sloPass} label={`SLO ${t(run.sloPass ? "ui.pass" : "ui.fail")}`} />;
}

/** Choose up to four runs. Rows are grouped by round because runs of one round share a trace. */
export function RunPicker({ catalogue, metadata, selected, onChange }: {
  catalogue: DynamicCatalogue; metadata?: RunMetadata; selected: string[]; onChange: (ids: string[]) => void;
}) {
  const { t, number, dateTime } = useI18n();
  const [query, setQuery] = useState("");
  const [combo, setCombo] = useState("");
  const [replicas, setReplicas] = useState("");
  const [tags, setTags] = useState<string[]>([]);
  const names = useMemo(() => strategyNames(t, metadata), [t, metadata]);
  const fullNames = useMemo(() => strategyFullNames(t), [t]);
  const aliases = useMemo(() => Object.fromEntries(Object.entries(metadata?.runs ?? {}).map(([id, note]) => [id, note.alias])), [metadata]);
  const runs = useMemo(() => catalogue.rounds.flatMap(round => round.runs), [catalogue]);
  const combos = useMemo(() => metadata?.comparisons ?? [], [metadata]);
  const members = combos.find(value => value.id === combo)?.runIDs;
  const visible = useMemo(() => new Set(filterDynamicCandidates(runs, { query, deployment: "", replicas, since: "", until: "", tags }, names, aliases, metadata)
    .filter(run => !members || members.includes(run.id)).map(run => run.id)), [runs, query, replicas, tags, names, aliases, metadata, members]);
  const full = selected.length >= DYNAMIC_COMPARISON_LIMIT;
  const toggle = (id: string) => onChange(selected.includes(id) ? selected.filter(value => value !== id) : full ? selected : [...selected, id]);

  return <>
    <div className="toolbar">
      <label className="sr-only" htmlFor="picker-search">{t("dynamic.search")}</label>
      <input id="picker-search" className="field grow" type="search" placeholder={t("dynamic.search")} value={query}
        onChange={event => setQuery(event.target.value)} autoFocus />
      {/* Choosing a saved combination loads its runs and narrows the list to them. */}
      <label className="sr-only" htmlFor="picker-combo">{t("dynamic.combination")}</label>
      <select id="picker-combo" className="field" value={combo} onChange={event => {
        setCombo(event.target.value);
        const chosen = combos.find(value => value.id === event.target.value);
        if (chosen) onChange(chosen.runIDs.filter(id => runs.some(run => run.id === id)).slice(0, DYNAMIC_COMPARISON_LIMIT));
      }}>
        <option value="">{t("dynamic.combination")} · {t("cross.all")}</option>
        {combos.map(value => <option key={value.id} value={value.id}>{comparisonLabel(value.name, t)} ({value.runIDs.length})</option>)}
      </select>
      <label className="sr-only" htmlFor="picker-replicas">{t("ui.initialReplicas")}</label>
      <select id="picker-replicas" className="field" value={replicas} onChange={event => setReplicas(event.target.value)}>
        <option value="">{t("ui.initialReplicas")} · {t("cross.all")}</option>
        {[...new Set(runs.map(run => run.initialReplicas))].sort((a, b) => a - b).map(value => <option key={value} value={value}>{number(value, 0)}</option>)}
      </select>
      <div className="end">
        <span className="count" role="status">{t("c.selected", { count: selected.length, max: DYNAMIC_COMPARISON_LIMIT })}</span>
        <button type="button" className="btn btn-quiet" disabled={!selected.length} onClick={() => onChange([])}>{t("c.clear")}</button>
        <SaveCombo selected={selected} onSaved={setCombo} />
      </div>
    </div>
    <ComboManager runs={runs} names={names} aliases={aliases} />
    {!!metadata?.tags.length && <div className="toolbar" role="group" aria-label={t("compare.filterTags")}>
      <span className="muted">{t("c.tags")}</span>
      <div className="chips">{metadata.tags.map(tag => <label key={tag.id} className="chip" style={{ cursor: "pointer" }}>
        <input type="checkbox" checked={tags.includes(tag.id)}
          onChange={() => setTags(tags.includes(tag.id) ? tags.filter(id => id !== tag.id) : [...tags, tag.id])} />{tag.name}
      </label>)}</div>
    </div>}
    <div className="picker-scroll" tabIndex={0} role="region" aria-label={t("dynamic.candidates")}>
      <table className="tbl">
        <caption className="sr-only">{t("dynamic.candidates")}</caption>
        <thead><tr>
          <th scope="col" style={{ width: 36 }}><span className="sr-only">{t("c.select")}</span></th>
          <th scope="col">{t("ui.controlStrategy")}</th><th scope="col">{t("compare.alias")}</th>
          <th scope="col">{t("compare.startTime")}</th><th scope="col">{t("dynamic.status")}</th>
        </tr></thead>
        <tbody>{catalogue.rounds.map(round => {
          const shown = round.runs.filter(run => visible.has(run.id));
          if (!shown.length) return null;
          const qps = [Math.min(...round.runs.map(run => run.qpsMin)), Math.max(...round.runs.map(run => run.qpsMax))];
          return [<tr key={round.id} className="group-row"><th colSpan={5} scope="rowgroup">
            <span>{dateTime(round.startedAt)}</span> · {round.arrivalMode} · {number(qps[0])}–{number(qps[1])} QPS
            {" · "}{[...new Set(round.runs.map(run => run.formalSeconds))].join(" / ")} s
            {" · "}{t("ui.initialReplicas")} {[...new Set(round.runs.map(run => run.initialReplicas))].join(" / ")}
            <button type="button" className="btn btn-quiet" style={{ float: "right", height: 20 }}
              onClick={() => onChange(roundSelection(round.runs))}>{t("c.useRound")}</button>
          </th></tr>,
          ...shown.map(run => {
            const checked = selected.includes(run.id), blocked = !checked && full;
            return <tr key={run.id} className="clickable" aria-selected={checked} onClick={() => toggle(run.id)}>
              <td><input type="checkbox" checked={checked} aria-disabled={blocked} aria-label={`${names[run.group]} ${runStamp(run)}`}
                onChange={() => toggle(run.id)} onClick={event => event.stopPropagation()} /></td>
              <td><span className="keyline" title={titleIfDifferent(fullNames[run.group], names[run.group])}><Swatch color={STRATEGY[run.group].color} dash={STRATEGY[run.group].dash} />{names[run.group]}</span></td>
              <td>{shownAlias(aliases[run.id], run.group, names, fullNames) || <span className="muted">—</span>}</td>
              <td className="nowrap">{runStamp(run)}</td>
              <td><RunStatus run={run} /></td>
            </tr>;
          })];
        })}</tbody>
      </table>
      {!visible.size && <p className="status" role="status">{t("dynamic.noCandidates")}</p>}
    </div>
  </>;
}

/** "Save as combination": a name for the runs now selected, kept on the server for every browser. */
function SaveCombo({ selected, onSaved }: { selected: string[]; onSaved: (id: string) => void }) {
  const { t } = useI18n();
  const { metadata, update } = useMetadataState();
  const [name, setName] = useState<string | null>(null);
  const [problem, setProblem] = useState("");
  const [busy, setBusy] = useState(false);
  const clash = !!name?.trim() && (metadata?.comparisons ?? []).some(value => value.name.toLocaleLowerCase() === name.trim().toLocaleLowerCase());
  if (name === null) return <button type="button" className="btn" disabled={!selected.length || selected.length > DYNAMIC_COMPARISON_LIMIT}
    onClick={() => { setName(""); setProblem(""); }}>{t("dynamic.saveAsComparison")}</button>;
  const save = async () => {
    setBusy(true); setProblem("");
    try {
      const next = await update({ type: "save-comparison", name: name.trim(), runIDs: selected });
      onSaved(next.comparisons?.at(-1)?.id ?? ""); setName(null); toast(t("compare.saved"));
    } catch (error) { setProblem(t(error instanceof MetadataUpdateError ? error.message : "compare.saveFailed")); }
    finally { setBusy(false); }
  };
  return <form className="combo-save" onSubmit={event => { event.preventDefault(); if (!clash && name.trim()) void save(); }}>
    <label className="sr-only" htmlFor="combo-name">{t("dynamic.comparisonName")}</label>
    <input id="combo-name" className="field" value={name} maxLength={80} autoFocus placeholder={t("dynamic.comparisonName")}
      aria-invalid={clash || !!problem} aria-describedby="combo-problem" onChange={event => { setName(event.target.value); setProblem(""); }} />
    <button type="submit" className="btn btn-primary" disabled={busy || !name.trim() || clash}>{t("c.save")}</button>
    <button type="button" className="btn btn-quiet" onClick={() => setName(null)}>{t("c.cancel")}</button>
    <span id="combo-problem" className="field-error" role="alert">{clash ? t("dynamic.comparisonDuplicate") : problem}</span>
  </form>;
}

/** Saved combinations: who is in each (by alias), remove a member or the whole combination. Original runs are never touched. */
function ComboManager({ runs, names, aliases }: { runs: DynamicCandidate[]; names: Record<string, string>; aliases: Record<string, string> }) {
  const { t } = useI18n();
  const { metadata, update } = useMetadataState();
  const [pending, setPending] = useState<{ key: string; name: string; member?: string; label: string; action: Record<string, unknown> } | null>(null);
  const [busy, setBusy] = useState(false);
  const [problem, setProblem] = useState("");
  const combos = metadata?.comparisons ?? [];
  const act = async (action: Record<string, unknown>) => {
    if (busy) return;
    setBusy(true); setProblem("");
    try { await update(action); setPending(null); toast(t("compare.saved")); }
    catch (error) { setProblem(t(error instanceof MetadataUpdateError ? error.message : "compare.saveFailed")); }
    finally { setBusy(false); }
  };
  const pendingName = pending ? `${comparisonLabel(pending.name, t)}${pending.member ? ` · ${pending.member}` : ""}` : "";
  const confirmable = (key: string, name: string, label: string, confirm: string, action: Record<string, unknown>, member?: string) => <>
    <button type="button" className="btn btn-quiet" disabled={busy}
      onClick={() => { setProblem(""); setPending({ key, name, member, label: confirm, action }); }}>{label}</button>
    {pending?.key === key && <div className="combo-confirm" role="alertdialog" aria-label={`${pending.label} · ${pendingName}`} aria-busy={busy}>
      <p>{pending.label} · <b>{pendingName}</b></p>
      <p className="muted">{t("dynamic.combinationManagementHint")}</p>
      <div className="toolbar">
        <button type="button" className="btn danger" disabled={busy} onClick={() => void act(pending.action)}>{pending.label}</button>
        <button type="button" className="btn btn-quiet" disabled={busy}
          onClick={() => { setPending(null); setProblem(""); }}>{t("c.cancel")}</button>
      </div>
      {problem && <p className="field-error" role="alert">{problem}</p>}
    </div>}
  </>;
  return <details className="combo-manager">
    <summary>{t("dynamic.combinationManagement")} <span className="count">{combos.length}</span></summary>
    <p className="muted">{t("dynamic.combinationManagementHint")}</p>
    {!combos.length ? <p className="muted">{t("dynamic.noCombinations")}</p> : <ul className="combo-list">{combos.map(combo => <li key={combo.id}>
      <div className="combo-head"><b>{comparisonLabel(combo.name, t)}</b>
        {confirmable(`delete-${combo.id}`, combo.name, t("dynamic.deleteComparison"), t("dynamic.confirmDeleteComparison"), { type: "delete-comparison", id: combo.id })}</div>
      <ul className="combo-members">{combo.runIDs.map(runID => {
        const run = runs.find(value => value.id === runID);
        return <li key={runID}>
          {run ? <span className="keyline"><Swatch color={STRATEGY[run.group].color} dash={STRATEGY[run.group].dash} />
            {aliases[runID] || <span className="muted">{t("dynamic.unsetAlias")}</span>}</span> : <span className="muted">{runID.slice(-6)}</span>}
          {run && <span className="muted">{names[run.group]} · {runStamp(run)}</span>}
          {confirmable(`remove-${combo.id}-${runID}`, combo.name, t("dynamic.removeMember"), t("dynamic.confirmRemoveMember"),
            { type: "remove-comparison-run", id: combo.id, runID }, aliases[runID] || (run ? names[run.group] : runID.slice(-6)))}
        </li>;
      })}</ul>
      {combo.runIDs.length === 1 && <p className="muted">{t("dynamic.removeLastMemberHint")}</p>}
    </li>)}</ul>}
  </details>;
}
