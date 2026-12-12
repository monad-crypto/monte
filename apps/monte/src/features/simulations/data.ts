// Simulation results fetched from the backend, kept for as long as the
// console is open: a run's files do not change once written. The list is
// asked again when the page opens, so new runs appear.

import { useSyncExternalStore } from "react";
import * as api from "../../lib/api.ts";
import type { SimulationDetail, SimulationList } from "../../lib/types.ts";

export type Loadable<T> =
  | { status: "loading" }
  | { status: "ready"; data: T }
  /** The backend serves no simulations. */
  | { status: "unsupported" }
  | { status: "error"; message: string };

let list: Loadable<SimulationList> = { status: "loading" };
let listRequest: Promise<void> | null = null;
const details = new Map<string, Loadable<SimulationDetail>>();
let version = 0;
const listeners = new Set<() => void>();

function changed() {
  version += 1;
  for (const listener of listeners) listener();
}

function subscribe(listener: () => void) {
  listeners.add(listener);
  return () => listeners.delete(listener);
}

const message = (error: unknown) => (error instanceof Error ? error.message : String(error));

/** Asks for the list again; what was shown stays until the answer comes. */
export function reloadList(): Promise<void> {
  listRequest ??= api.fetchSimulations()
    .then(data => { list = data ? { status: "ready", data } : { status: "unsupported" }; })
    .catch(error => { if (list.status !== "ready") list = { status: "error", message: message(error) }; })
    .finally(() => { listRequest = null; changed(); });
  return listRequest;
}

export function loadDetail(id: string) {
  const known = details.get(id);
  if (known && known.status !== "error") return;
  details.set(id, { status: "loading" });
  changed();
  api.fetchSimulation(id)
    .then(data => details.set(id, { status: "ready", data }))
    .catch(error => details.set(id, { status: "error", message: message(error) }))
    .finally(changed);
}

export function useSimulationList(): Loadable<SimulationList> {
  useSyncExternalStore(subscribe, () => version);
  return list;
}

/** One case's results, fetched the first time they are asked for. */
export function useSimulation(id: string): Loadable<SimulationDetail> {
  useSyncExternalStore(subscribe, () => version);
  return details.get(id) ?? { status: "loading" };
}

/** Several cases at once, for a comparison. */
export function useSimulations(ids: string[]): Map<string, Loadable<SimulationDetail>> {
  useSyncExternalStore(subscribe, () => version);
  return new Map(ids.map(id => [id, details.get(id) ?? { status: "loading" as const }]));
}
