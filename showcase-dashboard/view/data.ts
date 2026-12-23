"use client";

import useSWR from "swr";
import { useEffect } from "react";
import type { DynamicCatalogue, DynamicCandidate } from "@/lib/dynamic-catalogue";
import type { DynamicAttempt, DynamicRound } from "@/lib/dynamic-types";
import type { RunMetadata } from "@/lib/comparison-runs";

export const DYNAMIC_API = `${process.env.NEXT_PUBLIC_BASE_PATH ?? ""}/api/dynamic`;
const quiet = { revalidateOnFocus: false, shouldRetryOnError: false } as const;
const METADATA_CHANNEL = "aitra-run-metadata";

async function getJSON<T>(url: string): Promise<T> {
  const response = await fetch(url, { cache: "no-store" });
  if (!response.ok) throw new Error(`${response.status}`);
  return response.json();
}

export function useCatalogue() {
  return useSWR<DynamicCatalogue>(DYNAMIC_API, getJSON, { ...quiet, refreshInterval: 30_000 });
}

export function useRound(id: string | null) {
  return useSWR<{ round: DynamicRound; exportedAt: string }>(id ? `${DYNAMIC_API}?round=${encodeURIComponent(id)}` : null, getJSON, quiet);
}

export function useMetadata() {
  return useMetadataState().metadata;
}

/**
 * Run aliases, tags and saved combinations, plus a way to change them through the metadata API.
 * Each change carries the revision it was made against; the API refuses it (compare.editConflict) if someone saved in between.
 */
export function useMetadataState() {
  const { data, mutate } = useSWR<{ metadata: RunMetadata }>(`${DYNAMIC_API}/metadata`, getJSON,
    { ...quiet, revalidateOnFocus: true, refreshInterval: 5_000 });
  useEffect(() => {
    if (typeof BroadcastChannel === "undefined") return;
    const channel = new BroadcastChannel(METADATA_CHANNEL);
    channel.onmessage = () => { void mutate(); };
    return () => channel.close();
  }, [mutate]);
  const update = async (action: Record<string, unknown>): Promise<RunMetadata> => {
    const response = await fetch(`${DYNAMIC_API}/metadata`, { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify({ ...action, revision: data?.metadata.revision ?? 0 }) });
    const body = await response.json().catch(() => ({})) as { metadata?: RunMetadata; error?: string };
    if (!response.ok || !body.metadata) {
      if (response.status === 409) await mutate();
      throw new MetadataUpdateError(body.error ?? "compare.saveFailed");
    }
    await mutate({ metadata: body.metadata }, { revalidate: false });
    if (typeof BroadcastChannel !== "undefined") {
      const channel = new BroadcastChannel(METADATA_CHANNEL);
      channel.postMessage(body.metadata.revision);
      channel.close();
    }
    return body.metadata;
  };
  return { metadata: data?.metadata, update, reload: mutate };
}

/** The API answers with a translation key (e.g. dynamic.comparisonDuplicate); the message is that key. */
export class MetadataUpdateError extends Error {}

/** Load full attempts for the selected catalogue runs, one request per round. */
export function useAttempts(runs: DynamicCandidate[]) {
  const key = runs.length ? ["attempts", ...runs.map(run => run.id)] : null;
  return useSWR<(DynamicAttempt | null)[]>(key, async () => {
    const rounds = new Map<string, Promise<DynamicRound>>();
    return Promise.all(runs.map(async run => {
      try {
        if (!rounds.has(run.roundID)) rounds.set(run.roundID,
          getJSON<{ round: DynamicRound }>(`${DYNAMIC_API}?round=${encodeURIComponent(run.roundID)}`).then(value => value.round));
        const round = await rounds.get(run.roundID)!;
        return round.attempts.find(attempt => attempt.id === run.id && attempt.runID === run.runID
          && attempt.group === run.group && attempt.comparisonID === run.comparisonID) ?? null;
      } catch { return null; }
    }));
  }, quiet);
}
