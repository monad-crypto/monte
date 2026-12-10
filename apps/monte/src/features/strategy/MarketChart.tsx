// The traded market over the last minutes: mid price, the strategy's fair
// value, and our fills where they happened. Answers "where did we buy and
// sell against the price?", which the books (only now) cannot.

import { useState } from "react";
import { Card, CardHeader, Legend, Segmented, TimeChart, type Marker, type Reorderable } from "../../ds/index.ts";
import * as f from "../../lib/format.ts";
import { botTimeMs, now, state, tradedInstruments, useTopics } from "../../lib/store.ts";
import type { Strategy } from "../../lib/types.ts";
import { parseMarket, venueName } from "../../lib/market.ts";

const WINDOWS = [
  { value: 5 * 60_000, label: "5m" },
  { value: 15 * 60_000, label: "15m" },
  { value: 30 * 60_000, label: "30m" },
];

export function MarketChart({ strategy, reorder }: { strategy: Strategy; reorder?: Reorderable }) {
  useTopics("tick");
  const markets = tradedInstruments(strategy);
  const [chosen, setChosen] = useState<string | null>(null);
  const [span, setSpan] = useState(WINDOWS[1].value);
  const instrument = chosen && markets.includes(chosen) ? chosen : markets[0];
  if (!instrument) return null;

  const from = now() - span;
  const samples = (state.mids.get(instrument) ?? []).filter(s => s.t >= from);
  const decimals = f.priceDecimals(samples[samples.length - 1]?.mid);
  const fills = (state.fillTape.get(strategy.strategy_id) ?? []).filter(order => order.instrument === instrument);
  const markers: Marker[] = fills
    // Placed on the backend's clock, like the mids they sit on.
    .map((order, i) => ({ order, i, t: botTimeMs(strategy, order.updated_timestamp) ?? Number(order.updated_timestamp) / 1e6 }))
    .filter(({ t }) => t >= from)
    .map(({ order, i, t }) => ({
      key: `${order.updated_timestamp}|${i}`,
      t,
      v: Number(order.price),
      dir: order.side === "buy" ? "up" as const : "down" as const,
      color: order.side === "buy" ? "var(--color-bid)" : "var(--color-ask)",
      label: `${order.side === "buy" ? "Buy" : "Sell"} ${f.quantity(order.filled_quantity)} @ ${f.price(order.price)}`,
    }));
  const hasFv = samples.some(s => s.fv != null);
  const market = parseMarket(instrument);

  return (
    <Card flush>
      <CardHeader
        reorder={reorder}
        title="Price chart"
        subtitle={`${market.pair} · ${venueName(market.venue)} · ${markers.length} ${f.plural(markers.length, "fill")} shown`}
        actions={
          <>
            {markets.length > 1 ? (
              <Segmented label="Instrument" value={instrument} onChange={setChosen} options={markets.map(m => ({ value: m, label: parseMarket(m).pair, title: m }))} />
            ) : null}
            <Segmented label="Window" value={span} onChange={setSpan} options={WINDOWS} />
          </>
        }
      />
      <div className="market-chart">
        <TimeChart
          label={`${instrument} mid price with our fills`}
          height={200}
          format={v => f.price(v, decimals)}
          series={[
            { key: "mid", label: "Mid", color: "var(--chart-neutral)", points: samples.map(s => ({ t: s.t, v: s.mid })) },
            ...(hasFv ? [{ key: "fv", label: "Fair value", color: "var(--chart-1)", dashed: true, points: samples.map(s => ({ t: s.t, v: s.fv ?? NaN })) }] : []),
          ]}
          markers={markers}
          empty="Collecting prices: the chart fills in as the page stays open"
        />
        <Legend
          items={[
            { label: "Mid", color: "var(--chart-neutral)" },
            ...(hasFv ? [{ label: "Fair value", color: "var(--chart-1)", kind: "dashed" as const }] : []),
            { label: "Our buys ▲", color: "var(--color-bid)", kind: "box" as const },
            { label: "Our sells ▼", color: "var(--color-ask)", kind: "box" as const },
          ]}
        />
      </div>
    </Card>
  );
}
