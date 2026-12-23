"use client";

import { useEffect, useSyncExternalStore } from "react";

type Note = { text: string; tone: "ok" | "error"; at: number } | null;
let note: Note = null;
const listeners = new Set<() => void>();
const subscribe = (listener: () => void) => { listeners.add(listener); return () => { listeners.delete(listener); }; };

/** Show a short confirmation ("Saved") or error at the bottom of the screen; it goes away by itself after 3 s. */
export function toast(text: string, tone: "ok" | "error" = "ok") {
  note = { text, tone, at: Date.now() };
  listeners.forEach(listener => listener());
}

export function Toaster() {
  const current = useSyncExternalStore(subscribe, () => note, () => null);
  useEffect(() => {
    if (!current) return;
    const timer = setTimeout(() => { if (note === current) { note = null; listeners.forEach(listener => listener()); } }, 3000);
    return () => clearTimeout(timer);
  }, [current]);
  // The live region stays mounted so screen readers announce each new message.
  return <div className="toast-region" role="status" aria-live="polite">
    {current && <div key={current.at} className={`toast ${current.tone}`}>{current.text}</div>}
  </div>;
}
