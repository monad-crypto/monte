// Strategy controls with their confirmations. Every change to a live strategy
// goes through `useStrategyControl`, so none can skip the dialog, none can be
// sent twice while one is on its way, and each ends in a plain outcome:
// applied, refused, not confirmed, or no reply (it may have applied).

import { useEffect } from "react";
import { CompareTable, ModalNote, useConfirm, useToast, type ConfirmOptions } from "../ds/index.ts";
import * as api from "../lib/api.ts";
import { controlsEnabled } from "../lib/api.ts";
import * as f from "../lib/format.ts";
import { telemetry, isReduceMode } from "../lib/health.ts";
import {
  dataFrozen, dataNow, pendingDone, putStrategy, setControlsRefused, setPending, startAction, state, useTopics, type Pending,
} from "../lib/store.ts";
import type { ControlPayload, ControlRefusal, Strategy } from "../lib/types.ts";

/** How long a strategy has to show an accepted change before the console says it has not. */
export const CONFIRM_TIMEOUT_MS = 5000;

export const MODE_CHOICES = [
  { mode: "Normal", label: "Normal", text: "Quote both sides" },
  { mode: "ReducePosition", label: "Reduce", text: "Only place orders that reduce the position" },
  { mode: "Stopped", label: "Stop", text: "Cancel orders and stop quoting" },
] as const;

/** The mode a control can set that matches the strategy's current mode. */
export function settableMode(mode: unknown): string {
  if (mode === "Stopped") return "Stopped";
  return isReduceMode(mode) ? "ReducePosition" : "Normal";
}

/** Modes that only lower risk, so they may be set even on old data. */
const SAFE_MODES = new Set(["Stopped", "ReducePosition"]);

/** A Stop for this strategy is already on its way or waiting to show. */
function stopping(id: string): boolean {
  const sent = state.inflight.get(id);
  const pending = state.pending.get(id);
  return (sent?.command === "set_mode" && sent.mode === "Stopped") || (pending?.kind === "mode" && pending.mode === "Stopped");
}

/** Why the backend refuses every control, in one line. */
/**
 * Asks the backend again whether it takes controls, and believes the answer:
 * a refusal is never kept past the backend changing its mind (a token set
 * right, a restart without --read-only). No answer changes nothing.
 */
export async function recheckControls(): Promise<void> {
  const refused = await api.backendRefusesControls();
  if (refused !== undefined) setControlsRefused(refused);
}

export function refusalNote(refusal: ControlRefusal): string {
  return refusal === "token"
    ? "The backend refuses controls: it wants a control token"
    : "The backend refuses controls: it runs read-only";
}

/**
 * Whether what the console shows of a strategy is current enough to act on.
 * Stopping and reducing are always allowed: they only lower risk, whatever
 * the state. Stopping is allowed even while another change is on its way,
 * which is when the backend is slow and a Stop matters most.
 * `allows(mode)` says whether a mode can be chosen now.
 */
export function controlState(strategy: Strategy): { busy: boolean; stale: boolean; reason: string; allows: (mode: string) => boolean } {
  const id = strategy.strategy_id;
  const busy = state.inflight.has(id) || state.pending.has(id);
  if (state.controlsRefused) {
    return { busy, stale: true, reason: refusalNote(state.controlsRefused), allows: () => false };
  }
  const frozen = dataFrozen();
  const tele = telemetry(strategy, dataNow());
  const stale = frozen || tele.state !== "online";
  const reason = busy
    ? "A change is on its way"
    : frozen ? "The data on screen is frozen; only stopping or reducing is allowed"
      : stale ? `Its last status is ${tele.ageMs == null ? "unknown" : f.age(tele.ageMs)}; only stopping or reducing is allowed` : "";
  const allows = (mode: string) =>
    controlsEnabled && (mode === "Stopped" ? !stopping(id) : !busy && (!stale || SAFE_MODES.has(mode)));
  return { busy, stale, reason, allows };
}

/** "Status from 2.1s ago." for a confirmation, so the operator knows what the change is based on. */
function statusAge(strategy: Strategy) {
  const tele = telemetry(strategy, dataNow());
  return <ModalNote tone="age">Based on its status from {tele.ageMs == null ? "an unknown time" : f.age(tele.ageMs)}.</ModalNote>;
}

export function useStrategyControl() {
  const confirm = useConfirm();
  const toast = useToast();

  // `held`: the operator already confirmed by holding a button down.
  // `pending`: what the strategy's status will show once the change took effect.
  async function send(strategy: Strategy, what: string, payload: ControlPayload, dialog: ConfirmOptions, held = false, pending: Pending | null = null) {
    const id = strategy.strategy_id;
    const name = f.strategyName(id);
    const stop = payload.command === "set_mode" && payload.mode === "Stopped";
    if (stop ? stopping(id) : state.inflight.has(id)) return false;
    if (!held && !(await confirm(dialog))) return false;
    const settle = startAction(id, what, payload);
    const watch = (note: string) => {
      if (pending) setPending(id, { ...pending, since: Date.now(), settle });
      else settle("unconfirmed", note);
    };
    try {
      const result = await api.sendControl(id, payload);
      if (result.status) putStrategy(result.status);
      if (result.unknown) {
        // It may have reached the strategy: watch its status as if accepted.
        toast(`No reply from ${name} (${result.message}). It may have applied; watching its status.`, "info");
        watch("no reply");
        if (pending) settle("waiting", "no reply yet");
        return false;
      }
      if (result.refused) {
        setControlsRefused(result.refused);
        void recheckControls();
      }
      if (!result.accepted) {
        const reason = result.message || "unknown reason";
        settle("refused", reason);
        // A bare status code says nothing to an operator; what matters is that nothing changed.
        const http = /^HTTP (\d+)$/.exec(reason);
        toast(`${name} refused ${what}: ${http ? `the backend answered HTTP ${http[1]} (nothing changed)` : reason}`, "error");
        return false;
      }
      const current = state.strategies.get(id);
      if (pending && !(current && pendingDone(current, pending))) {
        // Accepted is not applied: say so once the strategy's status shows it.
        settle("waiting");
        watch("accepted");
        toast(`${what} sent to ${name}; waiting for its status`, "info");
      } else {
        settle("applied");
        toast(`${name}: change applied`, "ok");
      }
      return true;
    } catch (error) {
      const reason = (error as Error).message;
      settle("refused", `could not send: ${reason}`);
      toast(`Could not send ${what} to ${name}: ${reason}`, "error");
      return false;
    }
  }

  return {
    setMode(strategy: Strategy, mode: string, held = false) {
      const name = f.strategyName(strategy.strategy_id);
      const effect = mode === "Stopped"
        ? "Stopping cancels its orders and it stops quoting until set back to Normal."
        : mode === "ReducePosition" ? "It will only place orders that reduce its position."
          : "It will quote both sides again.";
      // Stop is an action, not a place to switch to: it reads as one.
      const action = mode === "Stopped" ? "Stop" : `Switch to ${f.modeLabel(mode)}`;
      return send(strategy, action, { command: "set_mode", mode }, {
        title: mode === "Stopped" ? `Stop ${name}?` : `Switch ${name} to ${f.modeLabel(mode)}?`,
        body: <><b>{name}</b> is in <b>{f.modeLabel(strategy.mode)}</b>. {effect}{statusAge(strategy)}</>,
        confirmLabel: action,
        danger: mode === "Stopped",
      }, held, { kind: "mode", mode, from: String(strategy.mode ?? ""), since: Date.now() });
    },
    setLimits(strategy: Strategy, reduce: number, shutdown: number) {
      const name = f.strategyName(strategy.strategy_id);
      const drawdown = f.finite(strategy.drawdown);
      // A limit at or under the drawdown acts the moment it is applied; 0 is off.
      const trips = drawdown == null ? null
        : shutdown > 0 && shutdown <= drawdown ? "Stopped" : reduce > 0 && reduce <= drawdown ? "Reduce" : null;
      return send(strategy, `Limits ${f.limit(reduce)} / ${f.limit(shutdown)}`, { command: "set_drawdown_params", drawdown_reduce: reduce, drawdown_shutdown: shutdown }, {
        title: `Change ${name}'s drawdown limits?`,
        body: (
          <>
            <CompareTable rows={[
              { label: "Reduce at", before: f.limit(strategy.drawdown_reduce), after: f.limit(reduce) },
              { label: "Stop at", before: f.limit(strategy.drawdown_shutdown), after: f.limit(shutdown) },
            ]} />
            <ModalNote>{drawdown == null ? "Current drawdown is unknown: the PnL mark is invalid." : `Current drawdown is ${f.fixed(drawdown, 2)}.`}</ModalNote>
            {trips ? (
              <ModalNote tone="danger">
                The new {trips === "Stopped" ? "stop" : "reduce"} limit is at or below the current drawdown: {name} switches
                to <b>{trips}</b> as soon as it is applied.
              </ModalNote>
            ) : null}
            {statusAge(strategy)}
          </>
        ),
        confirmLabel: trips ? `Apply and switch to ${trips}` : "Apply limits",
        danger: trips != null,
      }, false, { kind: "limits", reduce, shutdown, since: Date.now() });
    },
    resetHighWaterMark(strategy: Strategy, held = false) {
      return send(strategy, "Reset high water mark", { command: "reset_high_water_mark" }, {
        title: `Reset ${f.strategyName(strategy.strategy_id)}'s high water mark?`,
        body: (
          <>
            The high water mark of <b>{f.strategyName(strategy.strategy_id)}</b> moves
            from {f.fixed(strategy.high_water_mark, 2)} to its current PnL, {f.signed(strategy.pnl, 2)}.
            Drawdown restarts from zero, which loosens the limits in effect.
            {statusAge(strategy)}
          </>
        ),
        confirmLabel: "Reset",
        danger: true,
      }, held);
    },
  };
}

/** What a pending change says, for tags and notes. */
export function pendingLabel(pending: Pending): string {
  return pending.kind === "mode"
    ? `Switching to ${f.modeLabel(pending.mode)}…`
    : `Applying limits ${f.limit(pending.reduce)} / ${f.limit(pending.shutdown)}…`;
}

/**
 * Settles pending changes: confirms one when the strategy's status shows it,
 * and says so plainly when it has not after a few seconds.
 */
export function PendingWatcher() {
  useTopics("strategies", "tick");
  const toast = useToast();
  useEffect(() => {
    for (const [id, pending] of state.pending) {
      const strategy = state.strategies.get(id);
      const name = f.strategyName(id);
      if (strategy && pendingDone(strategy, pending)) {
        setPending(id, null);
        pending.settle?.("applied");
        toast(pending.kind === "mode" ? `${name} is now ${f.modeLabel(strategy.mode)}` : `${name} limits applied`, "ok");
      } else if (Date.now() - pending.since > CONFIRM_TIMEOUT_MS) {
        setPending(id, null);
        const still = pending.kind === "mode" ? `it still reports ${f.modeLabel(strategy?.mode)}` : "its limits have not changed";
        pending.settle?.("unconfirmed", still);
        toast(`${name} has not confirmed the change: ${still}. Check its log.`, "error");
      }
    }
  });
  return null;
}
