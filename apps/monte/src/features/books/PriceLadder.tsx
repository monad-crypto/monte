// A book on a fixed price grid: every price a row, empty ones included, rows
// that stay put while the market moves inside them. Beside it, the market's
// chart uses the same rows as its price axis.

import { useEffect, useRef, useState } from "react";
import { cx } from "../../ds/index.ts";
import * as f from "../../lib/format.ts";
import { ZOOM_STEPS, autoZoom, buildGrid, guessTick, rowOf, type Grid } from "../../lib/priceGrid.ts";
import { now, state, ui } from "../../lib/store.ts";
import { ownOrdersAt, type OwnLevel } from "../../lib/ownOrders.ts";
import type { Book } from "../../lib/types.ts";
import { OwnStacks, midText, mergeTrades, spreadTrades, TradeMark, tradesByPrice, vars, type TradeMarkData } from "./marks.tsx";

/** Height of the column labels above the rows; the chart leaves the same room. */
export const GRID_HEADER_PX = 26;
/** A row this many times the median size is marked as a wall. */
const WALL_FACTOR = 4;

/** How far the touch ranged over the last few seconds, in price. */
const RECENT_MS = 15_000;
function recentMove(samples: { t: number; bid: number | null; ask: number | null }[]): number {
  const last = samples[samples.length - 1];
  if (!last) return 0;
  let low = Infinity;
  let high = -Infinity;
  for (let i = samples.length - 1; i >= 0 && samples[i].t >= last.t - RECENT_MS; i--) {
    for (const price of [samples[i].bid, samples[i].ask]) {
      if (price == null) continue;
      low = Math.min(low, price);
      high = Math.max(high, price);
    }
  }
  return Number.isFinite(low) ? high - low : 0;
}

/**
 * The grid for a market at `heightPx` of rows: zoom chosen automatically
 * unless set by hand, and kept in place between updates. `recenter` puts the
 * touch back in the middle.
 */
export function useGrid(instrument: string, book: Book | undefined, heightPx: number) {
  const anchor = useRef<{ top: number | null; group: number; rows: number } | null>(null);
  const auto = useRef<number | null>(null);
  const [, setRecentered] = useState(0);
  const history = state.market.get(instrument);
  // A book that has shown one price has no gap to tell the tick: lay it out
  // on its prices' last decimal until a second price does.
  const tick = history?.tick ?? (book ? guessTick(book) : null);
  const guessed = history?.tick == null && tick != null;
  let grid: Grid | null = null;
  let step = 0;
  const manual = ui.zoom.get(instrument);
  if (book && tick) {
    step = manual ?? autoZoom(book, tick, heightPx, auto.current, recentMove(history?.samples ?? []));
    if (manual == null) auto.current = step;
    const zoom = ZOOM_STEPS[step];
    const rows = Math.max(3, Math.floor(heightPx / zoom.rowPx));
    const previous = anchor.current;
    const keep = previous && previous.group === zoom.group && previous.rows === rows ? previous.top : null;
    grid = buildGrid(book, tick, rows, zoom, keep);
    anchor.current = { top: grid.top, group: zoom.group, rows };
  }
  return {
    grid,
    step,
    manual: manual != null,
    /** The tick is a guess from how prices are written, not seen in the book yet. */
    guessed,
    recenter: () => {
      anchor.current = null;
      setRecentered(n => n + 1);
    },
  };
}

/** Which row a price on `side` falls in; prices inside a folded spread land on it. */
function rowIndexer(grid: Grid) {
  const byKey = new Map<number, number>();
  grid.rows.forEach((row, i) => { if (!Number.isNaN(row.key)) byKey.set(row.key, i); });
  const folded = grid.rows.findIndex(row => Number.isNaN(row.key));
  const above = folded > 0 ? grid.rows[folded - 1].key : null;
  const below = folded >= 0 && folded < grid.rows.length - 1 ? grid.rows[folded + 1].key : null;
  return (price: number, side: "ask" | "bid") => {
    const key = rowOf(price, grid.tick, grid.group, side);
    const index = byKey.get(key);
    if (index != null) return index;
    if (folded >= 0 && above != null && below != null && key < above && key > below) return folded;
    return -1;
  };
}

function sizeClass(rowPx: number) {
  return rowPx >= 24 ? null : rowPx >= 18 ? "ladder--dense" : rowPx >= 14 ? "ladder--denser" : "ladder--densest";
}

export function PriceLadder({ instrument, book, grid, strategyId, decimals }: {
  instrument: string;
  book: Book;
  grid: Grid;
  strategyId?: string;
  decimals: number;
}) {
  const previous = useRef(new Map<number, number>());
  const indexOf = rowIndexer(grid);

  const own: OwnLevel[][] = grid.rows.map(() => []);
  for (const level of ownOrdersAt(instrument, strategyId).values()) {
    const index = indexOf(level.price, level.side === "sell" ? "ask" : "bid");
    if (index >= 0) own[index].push(level);
  }
  const trades: TradeMarkData[][] = grid.rows.map(() => []);
  const t = now();
  for (const trade of tradesByPrice(book, t).values()) {
    // A buy lifted an offer, a sell hit a bid.
    const index = indexOf(trade.price, trade.side === "buy" ? "ask" : "bid");
    if (index >= 0) trades[index].push(trade);
  }
  const foldedAt = grid.rows.findIndex(row => Number.isNaN(row.key));
  const inside = spreadTrades(book, t);
  if (foldedAt >= 0 && inside && !trades[foldedAt].length) trades[foldedAt].push(inside);

  const sizes = grid.rows.filter(row => row.quantity > 0).map(row => row.quantity).sort((a, b) => a - b);
  const median = sizes.length ? sizes[Math.floor(sizes.length / 2)] : 0;
  const scale = Math.max(1e-12, ...grid.rows.map(row => row.quantity));
  const bestAsk = [...grid.rows].reverse().find(row => row.side === "ask" && row.quantity > 0);
  const bestBid = grid.rows.find(row => row.side === "bid" && row.quantity > 0);

  useEffect(() => {
    const next = new Map<number, number>();
    for (const row of grid.rows) if (!Number.isNaN(row.key)) next.set(row.price, row.quantity);
    previous.current = next;
  });

  const unit = grid.group > 1 ? `${grid.group} ticks a row` : "one tick a row";
  return (
    <div
      className={cx("ladder", "ladder--grid", sizeClass(grid.rowPx), book.valid === false && "ladder--invalid", "ladder--motion")}
      style={vars({ "--ladder-row": `${grid.rowPx}px` })}
      role="group"
      aria-label={`${instrument} book, ${unit}`}
    >
      <div className="ladder__head" style={{ height: GRID_HEADER_PX }}>
        <span className="ladder__own" data-tip="Our orders at the price: remaining / filled; C is a cancel not yet acknowledged">Ours</span>
        <span className="ladder__price" data-tip={`Price, ${unit}`}>Price</span>
        <span className="ladder__size">Size</span>
        <span className="ladder__trade" data-tip="Market trades at the price in the last 3 s, by aggressor: buys blue, sells orange">Trades</span>
      </div>
      {grid.rows.map((row, i) => {
        if (Number.isNaN(row.key)) {
          return (
            <div key="spread" className="ladder__row ladder__row--spread ladder__row--folded">
              <span className="ladder__own"><OwnStacks levels={own[i]} /></span>
              <span className="ladder__fold" data-tip="The spread is too wide to show price by price">
                Spread {f.bps(book.spread_bps, 1)} · mid {midText(book.mid, decimals)}
              </span>
              <TradeMark trade={mergeTrades(trades[i])} title="Inside the spread" />
            </div>
          );
        }
        const before = previous.current.get(row.price);
        const flash = before != null && before !== row.quantity ? (row.quantity > before ? "up" : "down") : null;
        const mine = own[i];
        const wall = row.quantity > 0 && sizes.length >= 5 && row.quantity >= median * WALL_FACTOR;
        const split = row.side === "bid" && grid.rows[i - 1] && grid.rows[i - 1].side !== "bid";
        return (
          <div
            key={row.key}
            className={cx(
              "ladder__row",
              `ladder__row--${row.side}`,
              row.quantity === 0 && "ladder__row--empty",
              row.beyond && "ladder__row--beyond",
              row.crossedBid != null && "ladder__row--crossed",
              (row === bestAsk || row === bestBid) && "ladder__row--touch",
              split && "ladder__row--split",
              mine.some(level => level.count > 0) && "ladder__row--mine",
              wall && "ladder__row--wall",
            )}
            data-price={row.price}
          >
            <span className="ladder__bar" style={vars({ "--depth": (row.quantity / scale).toFixed(4) })} />
            <span className="ladder__own"><OwnStacks levels={mine} /></span>
            <span className="ladder__price">{f.price(row.price, decimals)}</span>
            <span className="ladder__size">
              {row.beyond ? (
                <span className="ladder__unknown" data-tip="Deeper than the book the backend sends: unknown">·</span>
              ) : row.quantity > 0 ? (
                <span
                  key={`${row.price}|${row.quantity}`}
                  className={cx("ladder__qty", flash && `ladder__qty--${flash}`)}
                  data-tip={wall ? `${f.quantity(row.quantity)}: ${(row.quantity / median).toFixed(0)}× the typical size here` : row.levels > 1 ? `${row.levels} levels` : undefined}
                >
                  {f.quantity(row.quantity)}
                </span>
              ) : null}
              {row.crossedBid ? (
                // A bid resting at an ask's price in a crossed book: shown, not dropped.
                <span className="ladder__qty ladder__qty--crossed" data-tip={`Bid at the same price: the book is crossed`}>
                  <span className="sr-only">bid </span>{f.quantity(row.crossedBid)}
                </span>
              ) : null}
            </span>
            <TradeMark trade={mergeTrades(trades[i])} />
          </div>
        );
      })}
    </div>
  );
}
