"use client";

import { useSyncExternalStore } from "react";

// Tiny external stores: a cursor move re-renders only the chart overlays that
// subscribe, never the page or the line paths.
function createStore<T>(initial: T) {
  let value = initial;
  const listeners = new Set<() => void>();
  return {
    get: () => value,
    set: (next: T) => { if (Object.is(next, value)) return; value = next; listeners.forEach(listener => listener()); },
    subscribe: (listener: () => void) => { listeners.add(listener); return () => { listeners.delete(listener); }; },
  };
}
type Store<T> = ReturnType<typeof createStore<T>>;

/** Seconds from t0 under the pointer, shared by every time chart; null once the pointer leaves the charts. */
export const cursorStore = createStore<number | null>(null);
/** Seconds from t0 chosen with the details slider; the readings table falls back to it when no chart is hovered. */
export const pinStore = createStore<number | null>(null);
/** Id of the chart the pointer is over; only that chart shows its tooltip. */
export const hoverStore = createStore<string | null>(null);
/** Run id singled out by a click in the legend (kept in ?focus=); other runs recede. */
export const focusStore = createStore<string | null>(null);
/** Run id under the pointer in the legend: a preview that wins over the clicked one while it lasts. */
export const peekStore = createStore<string | null>(null);

export function useStore<T>(store: Store<T>): T {
  return useSyncExternalStore(store.subscribe, store.get, store.get);
}

/** The run to bring forward right now: the legend item being hovered, else the one clicked. */
export function useFocus(): string | null {
  const peek = useStore(peekStore), focus = useStore(focusStore);
  return peek ?? focus;
}
