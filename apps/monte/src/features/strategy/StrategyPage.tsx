// One strategy, to operate it: its books first (where its orders rest against
// the market), then its figures, charts, orders, log and controls.

import {
  Badge, Button, EmptyState, Grip, IconButton, PageHeader, Stepper, Tabs, cx, holdHeight, useAutoHeight, type Reorderable, type TabItem,
} from "../../ds/index.ts";
import * as f from "../../lib/format.ts";
import { telemetry } from "../../lib/health.ts";
import {
  LEVELS, dataNow, now, setPref, severityOf, state, strategyInstruments, tradedInstruments, useTopics, type StrategyTab,
} from "../../lib/store.ts";
import type { Strategy } from "../../lib/types.ts";
import { navigate } from "../../app/router.ts";
import { canPopOut, popOut } from "../../app/popout.ts";
import { LadderCard, toggleExpanded } from "../books/Ladder.tsx";
import { ModeState, SeverityDot, TelemetryLabel } from "../strategies/bits.tsx";
import { sortedStrategies } from "../strategies/model.tsx";
import { StatsStrip } from "./StrategyStats.tsx";
import { PerformanceTab } from "./PerformanceTab.tsx";
import { OrdersTab } from "./OrdersTab.tsx";
import { LogTab } from "./LogTab.tsx";
import { ControlsTab } from "./ControlsTab.tsx";
import { AlertDock } from "./AlertSlot.tsx";
import { MarketChart } from "./MarketChart.tsx";
import { openSection } from "./openSection.ts";
import { useSortable } from "../../app/sortable.tsx";
import "./strategy.css";

export const STRATEGY_TABS: { value: StrategyTab; label: string }[] = [
  { value: "performance", label: "Performance" },
  { value: "orders", label: "Orders" },
  { value: "log", label: "Log" },
  { value: "controls", label: "Controls" },
];


/** The strategies previous / next walks through: the table as the overview shows it. */
function walkOrder() {
  // The view the operator chose, not the overview's health filter, which is not on screen here.
  return sortedStrategies(null, state.prefs.strategyView);
}

/** The strategy `step` places away in table order, for previous / next. */
export function neighbour(id: string, step: number): string | null {
  const list = walkOrder();
  if (!list.length) return null;
  const index = list.findIndex(s => s.strategy_id === id);
  return list[Math.min(list.length - 1, Math.max(0, index < 0 ? 0 : index + step))].strategy_id;
}

/** A strategy's books, every one the same width, in the order they were dragged into. */
function Books({ strategy, reorder }: { strategy: Strategy; reorder?: Reorderable }) {
  useTopics("books", "prefs", "tick");
  const traded = new Set(tradedInstruments(strategy));
  const instruments = strategyInstruments(strategy);
  const references = instruments.length - traded.size;
  const sortable = useSortable(`books:${strategy.strategy_id}`, instruments, { label: instrument => instrument });
  const subtitle = `${traded.size} traded · ${references} reference`;
  const stepper = <Stepper label="Levels" value={state.prefs.bookLevels} min={LEVELS.min} max={LEVELS.max} onChange={value => setPref("bookLevels", value)} />;
  const grid = (
    <div ref={sortable.container} className="ladder-grid books">
      {instruments.length === 0 ? <EmptyState icon="book" title="This strategy reports no instruments" /> : null}
      {sortable.order.map(instrument => (
        <div key={instrument} {...sortable.slot()}>
          <LadderCard
            instrument={instrument}
            strategyId={strategy.strategy_id}
            levels={state.prefs.bookLevels}
            role={traded.has(instrument) ? "traded" : "reference"}
            expanded={state.prefs.expanded.includes(instrument)}
            onToggleChart={() => toggleExpanded(instrument)}
            reorder={instruments.length > 1 ? sortable.reorder(instrument) : undefined}
          />
        </div>
      ))}
      {sortable.live}
    </div>
  );
  return (
    <section className="books-flat" aria-labelledby="books-title">
      <header className={cx("books-flat__head", reorder && "ds-movable")} {...reorder?.handle}>
        {reorder ? <Grip {...reorder.grip} /> : null}
        <h2 id="books-title">Books</h2>
        <span className="muted">{subtitle}</span>
        <span className="books-flat__actions">{stepper}</span>
      </header>
      {grid}
    </section>
  );
}

/** The tabbed group: performance, orders, log and controls. */
function SectionTabs({ strategy, reorder }: { strategy: Strategy; reorder?: Reorderable }) {
  const id = strategy.strategy_id;
  const tab = state.prefs.strategyTab;
  const unread = state.unreadErrors.get(id) ?? 0;
  const panelBox = useAutoHeight();
  const tabs: TabItem<StrategyTab>[] = STRATEGY_TABS.map(item => ({
    ...item,
    badge: item.value === "log" && unread ? <Badge title={`${unread} unread errors`}>{unread}</Badge> : undefined,
  }));
  return (
    <section className="strategy__sections" aria-label="Strategy sections">
      <div className={cx("strategy__tabs-bar", reorder && "ds-movable")} {...reorder?.handle}>
        {reorder ? <Grip {...reorder.grip} /> : null}
        <Tabs label="Strategy sections" items={tabs} value={tab} onChange={value => { holdHeight(panelBox.current); setPref("strategyTab", value); }} />
      </div>
      <div className="strategy__tab" role="tabpanel" id="strategy-section" tabIndex={-1} aria-label={STRATEGY_TABS.find(item => item.value === tab)?.label as string | undefined} ref={panelBox}>
        {/* Keyed by tab: the new section fades in while the box eases to its height. */}
        <div key={tab} className="motion-enter">
          {tab === "performance" ? <PerformanceTab strategyId={id} /> : null}
          {tab === "orders" ? <OrdersTab strategy={strategy} /> : null}
          {tab === "log" ? <LogTab strategyId={id} /> : null}
          {tab === "controls" ? <ControlsTab strategy={strategy} /> : null}
        </div>
      </div>
    </section>
  );
}

const SECTION_LABEL: Record<string, string> = { market: "Price chart", books: "Books", tabs: "Performance, orders, log and controls" };

/** The page's sections, in the order they were dragged into. */
function Sections({ strategy }: { strategy: Strategy }) {
  const ids = ["market", "books", "tabs"];
  const sortable = useSortable("strategy", ids, { label: id => SECTION_LABEL[id] ?? id });
  return (
    <div ref={sortable.container} className="strategy__stack">
      {sortable.order.map(id => (
        <div key={id} {...sortable.slot()}>
          {id === "market" ? <MarketChart strategy={strategy} reorder={sortable.reorder(id)} /> : null}
          {id === "books" ? <Books strategy={strategy} reorder={sortable.reorder(id)} /> : null}
          {id === "tabs" ? <SectionTabs strategy={strategy} reorder={sortable.reorder(id)} /> : null}
        </div>
      ))}
      {sortable.live}
    </div>
  );
}

/**
 * When the run started, if known. The console knows it exactly only when it
 * saw the new session start; otherwise the backend's history begins when the
 * backend first saw the run, so the run is at least that old.
 */
function runStart(strategyId: string): { at: number; exact: boolean } | null {
  const restarted = state.restarts.get(strategyId);
  if (restarted != null) return { at: restarted, exact: true };
  const first = state.history.get(strategyId)?.points?.[0];
  return first ? { at: Number(first.timestamp_ns) / 1e6, exact: false } : null;
}

export function StrategyPage({ id }: { id: string }) {
  useTopics("strategies", "alerts", "tick", "prefs", "history");
  const strategy = state.strategies.get(id);
  if (!strategy) {
    return (
      <div className="page">
        <EmptyState
          icon="strategy"
          title={state.strategies.size ? `No strategy called ${f.strategyName(id)}` : "Waiting for strategies…"}
          action={<Button onClick={() => navigate({ page: "overview" })}>Back to overview</Button>}
        >
          {state.strategies.size ? "It may have stopped publishing its status." : null}
        </EmptyState>
      </div>
    );
  }
  const tele = telemetry(strategy, dataNow());
  const start = runStart(id);
  const prev = neighbour(id, -1);
  const next = neighbour(id, 1);
  const goPrev = () => prev && navigate({ page: "strategy", id: prev });
  const goNext = () => next && navigate({ page: "strategy", id: next });
  // With the side panel open, risk and position live there; the strip keeps the rest.
  const railOpen = !state.prefs.railCollapsed;
  const omit = railOpen ? ["drawdown", "position"] : [];

  // With the side panel folded, the worst alert floats at the foot of the
  // page, over the content: nothing in the page moves when one fires.
  const alertsInline = state.prefs.railCollapsed;
  return (
    <div className="page page--strategy">
      <PageHeader
        eyebrow={<><a href="#/overview">Strategies</a><span className="subtle">/</span><span>{f.strategyName(id)}</span></>}
        title={
          <>
            <SeverityDot severity={severityOf(id)} />
            {f.strategyName(id)}
          </>
        }
        subtitle={
          <>
            <TelemetryLabel strategy={strategy} />
            <ModeState strategy={strategy} />
            <span>Status {tele.ageMs == null ? "never received" : f.age(tele.ageMs)}</span>
            {start ? <span title={start.exact ? undefined : "Counted from when the backend first saw this run"}>{start.exact ? "Running for" : "Up for at least"} {f.duration(now() - start.at)}</span> : null}
          </>
        }
        actions={
          <>
            <IconButton morph icon="chevronUp" label="Previous strategy" shortcut="k" disabled={!prev || prev === id} onClick={goPrev} />
            <IconButton morph icon="chevronDown" label="Next strategy" shortcut="j" disabled={!next || next === id} onClick={goNext} />
            {canPopOut ? <IconButton variant="ghost" icon="popout" label="Open in a new window" shortcut="mod+n" onClick={() => popOut({ page: "strategy", id })} /> : null}
            <Button variant="ghost" icon="sliders" data-tip="Mode, limits and high water" data-kbd="c" onClick={() => openSection("controls")}>Controls</Button>
          </>
        }
      />
      <StatsStrip strategy={strategy} omit={omit} />
      <div className="strategy-layout">
        <div className="strategy">
          <Sections strategy={strategy} />
        </div>
      </div>
      {alertsInline ? <AlertDock strategyId={id} /> : null}
    </div>
  );
}
