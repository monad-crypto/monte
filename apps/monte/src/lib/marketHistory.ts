// What happened in each market over the last half hour, kept in the browser
// from the snapshots it already receives: best bid and ask, each strategy's
// fair value, how long each of our orders rested where, and our fills
// (partial ones included). Nothing here asks the backend for more.
//
// Pure: the store feeds it and the charts read it, so it can be tested alone.

import type { Book, Order, Strategy } from "./types.ts";
import { lowerBound } from "./search.ts";

export const MARKET_HISTORY_MS = 30 * 60_000;
/** Snapshots closer together than this update the last sample instead of adding one. */
const SAMPLE_EVERY_MS = 250;

export interface MarketSample {
  t: number;
  bid: number | null;
  ask: number | null;
  /** Fair value per strategy; null while the strategy reports it invalid. */
  fvs: Record<string, number | null>;
}

/** One stretch of an order resting at one price. A price change ends it and starts another. */
export interface OrderSpan {
  id: string;
  strategy: string;
  side: "buy" | "sell";
  price: number;
  remaining: number;
  filled: number;
  start: number;
  end: number | null;
  /** How the stretch ended: still resting, filled, canceled, or moved to another price. */
  outcome: "active" | "filled" | "canceled" | "moved";
}

export interface FillEvent {
  t: number;
  strategy: string;
  side: "buy" | "sell";
  price: number;
  /** What filled at that moment, not the order's total. */
  quantity: number;
  orderId: string;
  /** The order was not yet complete: a partial fill. */
  partial: boolean;
}

export interface InstrumentHistory {
  /** Smallest price step seen in the book: the market's tick, as far as can be told. */
  tick: number | null;
  samples: MarketSample[];
  spans: OrderSpan[];
  fills: FillEvent[];
}

export interface Contributor {
  strategy: Strategy;
  /** Telemetry is current: its fair values and orders describe now. */
  online: boolean;
}

/** When, on the backend's clock, something the bot stamped in nanoseconds happened. */
export type BotClock = (strategy: Strategy, timestampNs: unknown) => number | null;

const finite = (value: unknown): number | null => {
  if (value == null || value === "") return null;
  const number = Number(value);
  return Number.isFinite(number) ? number : null;
};

const orderId = (order: Order) => order.internal_order_id
  || `${order.side}|${order.instrument}|${order.price}|${order.created_timestamp}`;

/**
 * The smallest gap between any two prices of the book, or `previous` when
 * that is smaller: a tick is never inferred larger than one already seen.
 */
export function inferTick(previous: number | null, book: Pick<Book, "bids" | "asks">): number | null {
  const prices: number[] = [];
  for (const level of [...(book.asks ?? []), ...(book.bids ?? [])]) {
    const price = finite(level.price);
    if (price != null) prices.push(price);
  }
  prices.sort((a, b) => a - b);
  let tick = previous ?? Infinity;
  for (let i = 1; i < prices.length; i++) {
    // Rounded so float noise (0.30000000000000004) does not pass for a finer tick.
    const gap = Number((prices[i] - prices[i - 1]).toPrecision(8));
    if (gap > 0 && gap < tick) tick = gap;
  }
  return Number.isFinite(tick) ? tick : null;
}

interface Tracking {
  /** Open spans by order id. */
  open: Map<string, OrderSpan>;
  /** Filled quantity already turned into fill events, by order id, with when it was last listed. */
  filled: Map<string, { quantity: number; at: number }>;
}

/** An order no longer listed is forgotten after this, so one that reappears is not counted twice meanwhile. */
const FORGET_MS = 60_000;

export class MarketHistory {
  readonly byInstrument = new Map<string, InstrumentHistory>();
  private tracking = new Map<string, Tracking>();

  get(instrument: string): InstrumentHistory | undefined {
    return this.byInstrument.get(instrument);
  }

  private ensure(instrument: string): InstrumentHistory {
    let entry = this.byInstrument.get(instrument);
    if (!entry) {
      entry = { tick: null, samples: [], spans: [], fills: [] };
      this.byInstrument.set(instrument, entry);
    }
    return entry;
  }

  /**
   * Takes in the current books and strategies at `t` (backend clock). Prices
   * are kept for markets with a book; orders and fills for every market a
   * reporting strategy trades.
   */
  record(t: number, books: Map<string, Book>, contributors: Contributor[], clock: BotClock) {
    const cutoff = t - MARKET_HISTORY_MS;
    for (const [instrument, book] of books) {
      const entry = this.ensure(instrument);
      entry.tick = inferTick(entry.tick, book);
      // An unseeded book's touch is not the market's: leave a gap.
      const seeded = book.valid !== false;
      const bid = seeded ? finite(book.bids?.[0]?.price ?? book.best_bid?.price) : null;
      const ask = seeded ? finite(book.asks?.[0]?.price ?? book.best_ask?.price) : null;
      const fvs: Record<string, number | null> = {};
      for (const { strategy, online } of contributors) {
        if (!online) continue;
        for (const actor of strategy.actors ?? []) {
          if (actor.instrument !== instrument) continue;
          const value = actor.fair_value_is_valid ? finite(actor.fair_value_number ?? actor.fair_value) : null;
          // Several actors on one market: the first valid value stands for the strategy.
          if (!(strategy.strategy_id in fvs) || (fvs[strategy.strategy_id] == null && value != null)) fvs[strategy.strategy_id] = value;
        }
      }
      const sample = { t, bid, ask, fvs };
      const last = entry.samples[entry.samples.length - 1];
      if (last && t - last.t < SAMPLE_EVERY_MS && t >= last.t) entry.samples[entry.samples.length - 1] = { ...sample, t: last.t };
      else entry.samples.push(sample);
      // One splice for everything past the window, not a shift per sample.
      const stale = lowerBound(entry.samples, cutoff);
      if (stale) entry.samples.splice(0, stale);
    }

    for (const { strategy, online } of contributors) {
      const id = strategy.strategy_id;
      const tracking = this.tracking.get(id) ?? { open: new Map(), filled: new Map() };
      this.tracking.set(id, tracking);
      // A silent strategy's lists are its last word, not the present: leave its spans open until it speaks again.
      if (!online) continue;
      const active = new Map<string, Order>();
      // Every market it trades, shown or not, so a book opened later does not take old orders for new ones.
      for (const order of strategy.active_orders ?? []) active.set(orderId(order), order);
      const done = new Map<string, Order>();
      for (const order of strategy.recently_filled_orders ?? []) done.set(orderId(order), order);

      // Fills: growth of each order's filled quantity, placed when the bot says it happened.
      for (const [key, order] of [...active, ...done]) {
        const filled = finite(order.filled_quantity) ?? 0;
        const seen = tracking.filled.get(key);
        const before = seen?.quantity ?? 0;
        tracking.filled.set(key, { quantity: Math.max(before, filled), at: t });
        if (!(filled > before + 1e-12)) continue;
        const price = finite(order.price);
        if (price == null) continue;
        const when = clock(strategy, order.updated_timestamp);
        // A fill from before this page was watching, too old to place, is not drawn at now.
        if (!seen && (when == null || when < cutoff)) continue;
        this.ensure(order.instrument).fills.push({
          t: when != null && when <= t ? Math.max(when, cutoff) : t,
          strategy: id,
          side: order.side,
          price,
          quantity: filled - before,
          orderId: key,
          partial: !done.has(key),
        });
      }
      for (const [key, seen] of tracking.filled) {
        if (!active.has(key) && !done.has(key) && t - seen.at > FORGET_MS) tracking.filled.delete(key);
      }

      // Spans: open while listed at one price; closed when gone or moved.
      for (const [key, span] of tracking.open) {
        const order = active.get(key);
        const price = order ? finite(order.price) : null;
        if (order && price === span.price) {
          span.remaining = finite(order.remaining_quantity) ?? span.remaining;
          span.filled = finite(order.filled_quantity) ?? span.filled;
          continue;
        }
        span.end = t;
        span.outcome = order ? "moved" : done.has(key) ? "filled" : "canceled";
        tracking.open.delete(key);
      }
      for (const [key, order] of active) {
        if (tracking.open.has(key)) continue;
        const price = finite(order.price);
        if (price == null) continue;
        const created = clock(strategy, order.created_timestamp);
        const reopened = this.get(order.instrument)?.spans.some(span => span.id === key && span.strategy === id);
        // A new order starts when the bot made it; one that moved, or that predates the window, starts now.
        const start = !reopened && created != null && created <= t && created >= cutoff ? created : t;
        const span: OrderSpan = {
          id: key,
          strategy: id,
          side: order.side,
          price,
          remaining: finite(order.remaining_quantity) ?? 0,
          filled: finite(order.filled_quantity) ?? 0,
          start,
          end: null,
          outcome: "active",
        };
        tracking.open.set(key, span);
        this.ensure(order.instrument).spans.push(span);
      }
    }

    for (const entry of this.byInstrument.values()) {
      entry.spans = entry.spans.filter(span => span.end == null || span.end >= cutoff);
      while (entry.fills.length && entry.fills[0].t < cutoff) entry.fills.shift();
      entry.fills.sort((a, b) => a.t - b.t);
    }
  }
}
