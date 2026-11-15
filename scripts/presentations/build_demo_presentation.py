#!/usr/bin/env python3
"""Build a small self-contained HTML presentation for the project demo."""

from __future__ import annotations

import argparse
import html
from dataclasses import dataclass
from pathlib import Path


PROJECT_ROOT = Path(__file__).resolve().parents[2]
DEFAULT_OUTPUT = PROJECT_ROOT / "docs/demo_presentation.html"


@dataclass(frozen=True)
class Slide:
    kicker: str
    title: str
    body: str


EMA_SIGNAL_SNIPPET = """impl EmaSignal {
    fn update_if_clocked(&mut self, ctx: &SignalContext) -> SignalUpdate {
        if !self.clock_active(ctx) {
            return SignalUpdate::none();
        }

        let input = ctx.number(&self.input)?;
        let length = ctx.number(&self.length)?.max(2.0);
        let alpha = 2.0 / (length + 1.0);

        let next = if self.is_valid {
            alpha * input + (1.0 - alpha) * self.value.as_f64()
        } else {
            input
        };
        self.set_number_and_validity(Some(next))
    }
}"""


EMA_PYTHON_SNIPPET = """from algo_trading.signals import Constant, EMA, Expression, TradeAttrImpulse

kuru = "KURU.MONUSDC"

trade_price = TradeAttrImpulse(kuru, "price")
trade_size = TradeAttrImpulse(kuru, "signed_quantity")

# Only update the EMA on trade events.
is_trade = Expression("!(s0 == 0)", [trade_size])

trade_price_ema = EMA(
    input=trade_price,
    clock=is_trade,
    length=Constant(60.0),
)"""


FEATURE_SAMPLING_SNIPPET = """from algo_trading.signal_sampling import SignalSamplingSpec, BookSampler, TradeSampler
from algo_trading.signals import Constant, EMA, Expression, PriceForSize, TradeAttrImpulse

kuru = "KURU.MONUSDC"
sizes = [1_000, 5_000, 10_000, 25_000]
depth = [PriceForSize("COINBASE.MONUSD", target_qty=s) for s in sizes]

trade_size = TradeAttrImpulse(kuru, "signed_quantity")
trade_price = TradeAttrImpulse(kuru, "price")
clock = Expression("!(s0 == 0)", [trade_size])
ema_depth = [EMA(input=s, clock=clock, length=Constant(60.0)) for s in depth]
features = depth + ema_depth + [trade_price, trade_size]

spec = SignalSamplingSpec(
    signals=features,
    output_signals=features,
    samplers=[
        BookSampler(kuru, bbo_price_only=True),
        TradeSampler(kuru),
    ],
    init_ts="2026-06-03T00:00:00 GMT",
    start_ts="2026-06-03T09:00:00 GMT",
    end_ts="2026-06-03T10:00:00 GMT",
    output_path="samples/kuru_features.csv",
    output_format="csv",
)"""


TARGET_SNIPPET = """# Build a supervised learning target from the same sampled rows.
# Example target: future Coinbase midpoint move, in basis points.

horizon = "30s"
df["mid_now"] = (df["best_bid_price_0"] + df["best_ask_price_0"]) / 2
df["mid_future"] = df["mid_now"].shift(-horizon)
df["target_bps"] = (df["mid_future"] / df["mid_now"] - 1.0) * 10_000

train = df.dropna(subset=["target_bps"])"""


MODEL_SNIPPET = """from sklearn.linear_model import LinearRegression

feature_cols = [
    "coinbase_pfs_1000",
    "coinbase_pfs_5000",
    "coinbase_pfs_10000",
    "ema_coinbase_pfs_10000",
    "trade_signed_quantity",
]

X = train[feature_cols].to_numpy()
y = train["target_bps"].to_numpy()
model = LinearRegression().fit(X, y)

weights = model.coef_
intercept = model.intercept_"""


ACTOR_SNIPPET = """from algo_trading.strategy import Quoter
from algo_trading.signals import LinearCombination, PriceForSize
from algo_trading.strategy import Strategy

kuru = "KURU.MONUSDC"
sizes = [1_000, 5_000, 10_000]
features = [PriceForSize("COINBASE.MONUSD", target_qty=s) for s in sizes]

# Learned by fitting the sample table against the future-price target.
fair_value = LinearCombination(weights=weights.tolist(), signals=features)

strategy = Strategy(
    actors=[
        Quoter(  # other option: Aggressor
            valuation=fair_value,
            instrument=kuru,
            quantity=1_000,
            iterations_widen=50,
            iterations_max=100,
            baseline_edge_bps=2,
            prop_skew_entry=0.5,
            prop_skew_exit=0.25,
            prop_maintain=0.3,
        ),
    ],
    pnl_monitor_params={"drawdown_reduce": 500, "drawdown_shutdown": 1_500},
)"""


LIVE_SNIPPET = """# Research path and live path both consume the Strategy JSON.
strategy_json = strategy.to_json()

# Validate or assemble locally before deployment.
cargo run -q -p algo-mm-runtime --bin algo_mm_bot -- \\
  --config runtime.json --strategy strategy.json --dry-run

# Production target:
# Market Data Publisher -> MarketDataEngine -> same Signals -> Actors -> venue"""


SLIDES = [
    Slide(
        "01",
        "How To NOT Do Algorithmic Trading",
        """
        <div class="split">
          <div>
            <p class="lede">Formulaic rules are not a strategy.</p>
            <ul>
              <li>No target.</li>
              <li>No backtest.</li>
              <li>No feedback loop.</li>
            </ul>
          </div>
          <div class="pipeline" aria-label="bad algorithmic trading path">
            <div>Idea</div>
            <span></span>
            <div>Formula</div>
            <span></span>
            <div>No Backtest</div>
            <span></span>
            <div>Live Losses</div>
          </div>
        </div>
        """,
    ),
    Slide(
        "02",
        "How To Do Algorithmic Trading",
        """
        <div class="split">
          <div>
            <p class="lede">Turn market data into Signals, fit those Signals against future price movement, then route the resulting fair value into trading Actors.</p>
            <ul>
              <li>Write parameterized Signals.</li>
              <li>Sample them at reasonable action moments.</li>
              <li>Fit a model against a future-price target.</li>
              <li>Plug the model into Quoter and Aggressor Actors.</li>
              <li>Run the same Strategy live and learn from post-trade data.</li>
            </ul>
          </div>
          <div class="pipeline" aria-label="shared live replay data recording path">
            <div>Signals</div>
            <span></span>
            <div>Feature Matrix</div>
            <span></span>
            <div>Fair Value Model</div>
            <span></span>
            <div>Actors</div>
          </div>
        </div>
        """,
    ),
    Slide(
        "03",
        "Have A Signal Idea",
        """
        <div class="split">
          <div>
            <p class="lede">Example: Exponential Moving Average over trade prices.</p>
            <div class="formula">ema_next = a * input_signal + (1 - a) * ema_prev</div>
            <div class="formula">a = 2 / (length + 1)</div>
          </div>
          <div class="param-stack">
            <div>
              <h3>input</h3>
              <p>The value to smooth, for example trade price.</p>
            </div>
            <div>
              <h3>clock</h3>
              <p>When to update, for example only on trade events.</p>
            </div>
            <div>
              <h3>length</h3>
              <p>Smoothing horizon. Larger length means slower updates.</p>
            </div>
          </div>
        </div>
        """,
    ),
    Slide(
        "04",
        "Write A Signal",
        f"""
        <p class="lede">A Signal is a reusable, parameterized feature. <code>EMA</code> depends on an input Signal, a clock Signal, and a smoothing length.</p>
        <pre><code>{html.escape(EMA_SIGNAL_SNIPPET)}</code></pre>
        """,
    ),
    Slide(
        "05",
        "Write A Signal",
        f"""
        <pre><code>{html.escape(EMA_PYTHON_SNIPPET)}</code></pre>
        """,
    ),
    Slide(
        "06",
        "Grab Signal Data",
        f"""
        <p class="lede">Use signal sampling to record many Signals over many reasonable moments in time: BBO changes, trades, and clock ticks.</p>
        <pre><code>{html.escape(FEATURE_SAMPLING_SNIPPET)}</code></pre>
        """,
    ),
    Slide(
        "07",
        "Grab The Target",
        f"""
        <p class="lede">For each sampled row, compute the thing you want to predict: how price changes from the sampling point to the future.</p>
        <div class="arch">
          <div>
            <h3>Sample Point</h3>
            <p>Signal values at a trade, BBO change, or clock tick.</p>
          </div>
          <div>
            <h3>Future Label</h3>
            <p>Future midpoint, return, edge, fill probability, or any target you can compute consistently.</p>
          </div>
        </div>
        <pre><code>{html.escape(TARGET_SNIPPET)}</code></pre>
        """,
    ),
    Slide(
        "08",
        "Fit A Model",
        f"""
        <p class="lede">Start simple. Linear regression turns Signal columns into model weights that can be used as a fair-value Signal.</p>
        <pre><code>{html.escape(MODEL_SNIPPET)}</code></pre>
        <div class="formula">X = Signal matrix, y = future price move, model(X) = fair value adjustment</div>
        """,
    ),
    Slide(
        "09",
        "Plug Into Actors",
        f"""
        <p class="lede">The fitted model becomes fair value. Actors decide how to express that fair value as passive quotes or IOC aggression.</p>
        <pre><code>{html.escape(ACTOR_SNIPPET)}</code></pre>
        """,
    ),
    Slide(
        "10",
        "Run The Same Strategy Live",
        """
        <p class="lede">The same Strategy JSON, Signal graph, and Actor path used in replay is the production path. Simulation helps choose Actor parameters before capital is live.</p>
        <div class="roadmap">
          <div><span>1</span><b>Simulate</b><p>Use replay and exchange-simulator assumptions to tune size, edge, skew, and risk limits.</p></div>
          <div><span>2</span><b>Validate</b><p>Assemble the runtime config, verify Signal dependencies, feeds, Actors, venue, and post-trade sink.</p></div>
          <div><span>3</span><b>Run Live</b><p>Market data enters the same engine, Signals update the same way, Actors emit the same intents.</p></div>
        </div>
        <pre><code>{html.escape(LIVE_SNIPPET)}</code></pre>
        """,
    ),
    Slide(
        "11",
        "How?",
        """
        <p class="lede">One system for research, replay, and live trading.</p>
        <div class="arch">
          <div>
            <h3>Data Writers</h3>
            <p>Record exchange market data into replayable files.</p>
          </div>
          <div>
            <h3>MarketDataEngine</h3>
            <p>Drives the Signal graph, where Signals are visited in topologically-sorted order.</p>
          </div>
          <div>
            <h3>SignalSampling</h3>
            <p>Runs Signals over historical files and writes training matrices.</p>
          </div>
          <div>
            <h3>Strategy Runner</h3>
            <p>Uses the same Signals live, then sends Actor intents through execution.</p>
          </div>
        </div>
        <div class="formula">normalized data -> Signals -> model -> Actors -> execution</div>
        """,
    ),
]


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--out",
        type=Path,
        default=DEFAULT_OUTPUT,
        help=f"output HTML path, default: {DEFAULT_OUTPUT.relative_to(PROJECT_ROOT)}",
    )
    args = parser.parse_args()

    output = args.out
    if not output.is_absolute():
        output = PROJECT_ROOT / output
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(render_deck(), encoding="utf-8")
    print(output)
    return 0


def render_deck() -> str:
    slides = "\n".join(render_slide(index, slide) for index, slide in enumerate(SLIDES))
    return f"""<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>Algo MM Demo</title>
  <style>
    :root {{
      color-scheme: dark;
      --bg: #101316;
      --panel: #181e23;
      --panel-2: #20272d;
      --text: #f3f4ee;
      --muted: #aab3ad;
      --green: #7fd18b;
      --yellow: #f0cc72;
      --blue: #75b7f0;
      --red: #e9796f;
      --line: #37434a;
    }}
    * {{ box-sizing: border-box; }}
    body {{
      margin: 0;
      min-height: 100vh;
      background: var(--bg);
      color: var(--text);
      font-family: Inter, ui-sans-serif, system-ui, -apple-system, BlinkMacSystemFont, "Segoe UI", sans-serif;
      letter-spacing: 0;
      overflow: hidden;
    }}
    main {{
      height: 100vh;
      width: 100vw;
      position: relative;
    }}
    .slide {{
      position: absolute;
      inset: 0;
      display: none;
      padding: clamp(28px, 5vh, 58px) clamp(28px, 5vw, 72px);
    }}
    .slide.active {{
      display: grid;
      grid-template-rows: auto 1fr auto;
      gap: clamp(18px, 3vh, 32px);
    }}
    header {{
      display: flex;
      align-items: center;
      justify-content: space-between;
      gap: 20px;
      border-bottom: 1px solid var(--line);
      padding-bottom: 16px;
    }}
    .kicker {{
      color: var(--yellow);
      font-size: 14px;
      font-weight: 700;
      text-transform: uppercase;
    }}
    h1 {{
      margin: 4px 0 0;
      font-size: clamp(40px, 6vw, 80px);
      line-height: 0.95;
      letter-spacing: 0;
    }}
    .count {{
      color: var(--muted);
      font-size: 16px;
      white-space: nowrap;
    }}
    .content {{
      align-self: center;
      min-height: 0;
    }}
    .lede {{
      margin: 0 0 26px;
      max-width: 920px;
      color: var(--muted);
      font-size: clamp(22px, 2.6vw, 34px);
      line-height: 1.2;
    }}
    ul {{
      margin: 0;
      padding-left: 1.2em;
      font-size: clamp(20px, 2.1vw, 30px);
      line-height: 1.42;
    }}
    li {{ margin: 10px 0; }}
    code {{
      color: var(--green);
      font-family: ui-monospace, SFMono-Regular, Menlo, Consolas, monospace;
      font-size: 0.9em;
    }}
    pre {{
      margin: 0;
      max-height: min(64vh, 680px);
      overflow: auto;
      border: 1px solid var(--line);
      background: #0b0e10;
      border-radius: 8px;
      padding: clamp(16px, 2vw, 24px);
      font-size: clamp(13px, 1.3vw, 18px);
      line-height: 1.42;
    }}
    .split {{
      display: grid;
      grid-template-columns: minmax(0, 1fr) minmax(280px, 420px);
      gap: clamp(26px, 5vw, 64px);
      align-items: center;
    }}
    .pipeline {{
      display: grid;
      gap: 12px;
    }}
    .pipeline div {{
      min-height: 74px;
      border: 1px solid var(--line);
      background: var(--panel);
      border-radius: 8px;
      display: grid;
      place-items: center;
      text-align: center;
      padding: 12px;
      font-weight: 750;
      font-size: clamp(18px, 2vw, 25px);
    }}
    .pipeline span {{
      width: 2px;
      height: 28px;
      background: var(--green);
      justify-self: center;
    }}
    .flow-grid {{
      display: grid;
      grid-template-columns: repeat(auto-fit, minmax(180px, 1fr));
      gap: 14px;
    }}
    .flow-grid div, .arch div, .roadmap div {{
      border: 1px solid var(--line);
      background: var(--panel);
      border-radius: 8px;
      padding: clamp(16px, 2vw, 24px);
    }}
    .flow-grid b, .roadmap b {{
      display: block;
      color: var(--text);
      font-size: clamp(18px, 2vw, 26px);
      margin-bottom: 10px;
    }}
    .flow-grid p, .arch p, .roadmap p {{
      margin: 0;
      color: var(--muted);
      font-size: clamp(15px, 1.5vw, 21px);
      line-height: 1.35;
    }}
    .formula {{
      margin-top: 26px;
      border: 1px solid var(--line);
      background: var(--panel-2);
      border-radius: 8px;
      padding: 18px 22px;
      color: var(--green);
      font: 700 clamp(18px, 2.2vw, 30px) ui-monospace, SFMono-Regular, Menlo, Consolas, monospace;
    }}
    .arch {{
      display: grid;
      grid-template-columns: repeat(2, minmax(0, 1fr));
      gap: 16px;
    }}
    .param-stack {{
      display: grid;
      gap: 14px;
    }}
    .param-stack div {{
      border: 1px solid var(--line);
      background: var(--panel);
      border-radius: 8px;
      padding: clamp(16px, 2vw, 24px);
    }}
    .arch h3, .param-stack h3 {{
      margin: 0 0 14px;
      font-size: clamp(22px, 2.5vw, 34px);
      color: var(--yellow);
    }}
    .roadmap {{
      display: grid;
      grid-template-columns: repeat(3, minmax(0, 1fr));
      gap: 18px;
    }}
    .roadmap span {{
      width: 42px;
      height: 42px;
      display: grid;
      place-items: center;
      margin-bottom: 22px;
      border-radius: 50%;
      background: var(--green);
      color: #0b0e10;
      font-weight: 850;
    }}
    footer {{
      display: flex;
      justify-content: space-between;
      align-items: center;
      color: var(--muted);
      border-top: 1px solid var(--line);
      padding-top: 14px;
      font-size: 14px;
    }}
    .controls {{
      display: flex;
      gap: 8px;
    }}
    button {{
      width: 40px;
      height: 40px;
      border-radius: 50%;
      border: 1px solid var(--line);
      background: var(--panel);
      color: var(--text);
      cursor: pointer;
      font-size: 22px;
      line-height: 1;
    }}
    button:hover {{ border-color: var(--green); }}
    @media (max-width: 900px) {{
      body {{ overflow: auto; }}
      main {{ min-height: 100vh; height: auto; }}
      .slide {{ position: relative; min-height: 100vh; }}
      .slide.active {{ display: grid; }}
      .split, .flow-grid, .arch, .roadmap {{
        grid-template-columns: 1fr;
      }}
      h1 {{ font-size: clamp(36px, 12vw, 58px); }}
      pre {{ max-height: none; }}
    }}
    @media print {{
      body {{ overflow: visible; background: #fff; color: #111; }}
      main {{ height: auto; width: auto; }}
      .slide, .slide.active {{
        display: grid;
        position: relative;
        min-height: 100vh;
        page-break-after: always;
        background: #fff;
        color: #111;
      }}
      button {{ display: none; }}
    }}
  </style>
</head>
<body>
  <main>
{slides}
  </main>
  <script>
    const slides = Array.from(document.querySelectorAll(".slide"));
    let current = 0;
    function show(index) {{
      current = Math.max(0, Math.min(slides.length - 1, index));
      slides.forEach((slide, i) => slide.classList.toggle("active", i === current));
    }}
    document.addEventListener("keydown", (event) => {{
      if (event.key === "ArrowRight" || event.key === "PageDown" || event.key === " ") show(current + 1);
      if (event.key === "ArrowLeft" || event.key === "PageUp") show(current - 1);
    }});
    document.querySelectorAll("[data-prev]").forEach((button) => button.addEventListener("click", () => show(current - 1)));
    document.querySelectorAll("[data-next]").forEach((button) => button.addEventListener("click", () => show(current + 1)));
    show(0);
  </script>
</body>
</html>
"""


def render_slide(index: int, slide: Slide) -> str:
    active = " active" if index == 0 else ""
    number = f"{index + 1:02d}"
    total = f"{len(SLIDES):02d}"
    body = "\n".join(line.rstrip() for line in slide.body.strip("\n").splitlines())
    return f"""    <section class="slide{active}">
      <header>
        <div>
          <div class="kicker">{html.escape(slide.kicker)}</div>
          <h1>{html.escape(slide.title)}</h1>
        </div>
        <div class="count">{number} / {total}</div>
      </header>
      <div class="content">
{body}
      </div>
      <footer>
        <span>algo-mm demo</span>
        <div class="controls">
          <button type="button" data-prev aria-label="Previous slide">&#8249;</button>
          <button type="button" data-next aria-label="Next slide">&#8250;</button>
        </div>
      </footer>
    </section>"""


if __name__ == "__main__":
    raise SystemExit(main())
