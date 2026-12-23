"use client";

import { useEffect, useState } from "react";
import { useI18n } from "@/components/I18nProvider";
import { cursorStore, focusStore, peekStore, useFocus, useStore } from "@/view/store";
import type { RunView } from "@/view/runs";
import { Swatch } from "./charts/util";

/** The one sticky row: who is who (legend), where you are (section nav), and the shared cursor time. */
export function ContextBar({ runs, sections }: { runs: RunView[]; sections: { id: string; label: string }[] }) {
  const { t, number } = useI18n();
  const focus = useStore(focusStore);
  const shown = useFocus();
  useEffect(() => () => peekStore.set(null), []);
  const cursor = useStore(cursorStore);
  const [current, setCurrent] = useState(sections[0]?.id);

  // The singled-out run is kept in the address (?focus=<run id>), so a presenter can open a link with it already picked.
  const pick = (id: string | null) => {
    focusStore.set(id);
    const url = new URL(window.location.href);
    if (id) url.searchParams.set("focus", id); else url.searchParams.delete("focus");
    window.history.replaceState(null, "", url); // null state: Next.js then syncs its router with the new address
  };

  useEffect(() => {
    // A section is current while it crosses a line 40% down the viewport.
    const observer = new IntersectionObserver(entries => {
      for (const entry of entries) if (entry.isIntersecting) setCurrent(entry.target.id);
    }, { rootMargin: "-40% 0px -59% 0px" });
    for (const section of sections) { const element = document.getElementById(section.id); if (element) observer.observe(element); }
    return () => observer.disconnect();
  }, [sections]);

  return <div className="context">
    <div className="context-in">
      <div className="legend" role="group" aria-label={t("c.legend")} data-focus={shown ? "" : undefined}>
        {/* Hover previews a run (others fade); a click keeps it singled out. */}
        {/* When the row is short of room, long names give it up first: a strategy-length name (KEDA · KV-cache and shorter) keeps its full width. */}
        {runs.map(run => <button key={run.id} type="button" aria-pressed={focus === run.id} data-shown={shown === run.id ? "" : undefined}
          style={{ flexShrink: Math.max(0.02, [...run.short].length - 16) }}
          onPointerEnter={() => peekStore.set(run.id)} onPointerLeave={() => peekStore.set(null)}
          onFocus={() => peekStore.set(run.id)} onBlur={() => peekStore.set(null)}
          title={`${run.name} · ${run.stamp}
${t(focus === run.id ? "c.focusOff" : "c.focusOn")}`}
          onClick={() => pick(focus === run.id ? null : run.id)}>
          <Swatch color={run.color} dash={run.dash} /><span>{run.short}</span>
        </button>)}
        {focus && runs.length > 1 && <button type="button" className="legend-reset" onClick={() => pick(null)}>{t("c.showAll")}</button>}
      </div>
      <nav className="secnav" aria-label={t("c.sections")}>
        {sections.map(section => <a key={section.id} href={`#${section.id}`} aria-current={current === section.id ? "true" : undefined}>{section.label}</a>)}
      </nav>
      <output className="cursor-read" aria-label={t("dynamic.cursor")}>{cursor == null ? "" : `t0 + ${number(cursor, 1)} s`}</output>
    </div>
  </div>;
}
