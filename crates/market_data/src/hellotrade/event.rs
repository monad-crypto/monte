//! Receive-ordered normalization shared by recording and historical replay.
use algo_mm_core::{InstrumentId, Side};
use algo_mm_engine::{BookSnapshot, MarketDataUpdate};
use algo_mm_feed::{FeedBookLevel, TradeUpdate};
use anyhow::{Context, Result, bail, ensure};
use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub(crate) struct Level {
    pub price: f64,
    pub quantity: f64,
    pub number_of_orders: Option<i64>,
}
#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq)]
pub(crate) enum Direction {
    Buy,
    Sell,
}
impl Direction {
    fn side(self) -> Side {
        match self {
            Self::Buy => Side::Buy,
            Self::Sell => Side::Sell,
        }
    }
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub(crate) enum Payload {
    Book {
        bids: Vec<Level>,
        asks: Vec<Level>,
    },
    Trade {
        price: f64,
        quantity: f64,
        side: Option<Direction>,
        snapshot: bool,
    },
    SnapshotEnd,
    Correction {
        price: f64,
        quantity: f64,
    },
    Instrument(super::metadata::Instrument),
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub(crate) struct Event {
    pub timestamp_ns: i64,
    pub source_timestamp_ns: i64,
    pub raw_symbol: String,
    pub sequence: i64,
    pub session: String,
    #[serde(default)]
    pub checkpoint: bool,
    pub payload: Payload,
}
impl Event {
    pub fn updates(&self, instrument: &str) -> Result<Vec<MarketDataUpdate>> {
        let timestamp = u64::try_from(self.timestamp_ns)?;
        let instrument = InstrumentId::from(instrument);
        Ok(match &self.payload {
            Payload::Book { bids, asks } => {
                vec![MarketDataUpdate::book_snapshot(BookSnapshot::new(
                    timestamp,
                    instrument,
                    feed_levels(bids),
                    feed_levels(asks),
                ))]
            }
            Payload::Trade {
                price,
                quantity,
                side: Some(side),
                snapshot: false,
            } => vec![MarketDataUpdate::trade_update(
                instrument,
                TradeUpdate::new(timestamp, side.side(), *price, *quantity),
            )],
            // A correction has no unique trade ID. Never turn it into a new sell
            // or silently produce an uncorrected backtest.
            Payload::Correction { .. } => bail!(
                "HelloTrade trade cancellation at {}: raw correction archived; historical trade retraction is unsupported",
                self.timestamp_ns
            ),
            _ => Vec::new(),
        })
    }
}
#[derive(Default)]
pub(crate) struct MarketState {
    snapshot_done: bool,
    bbo: Option<(f64, f64)>,
    last_trade: Option<(f64, Direction)>,
}
impl MarketState {
    pub fn parse(
        &mut self,
        message: &Value,
        timestamp_ns: i64,
        sequence: i64,
        session: &str,
    ) -> Result<Event> {
        ensure!(timestamp_ns > 0, "invalid receive timestamp");
        let data = &message["data"];
        let raw_symbol = data["symbol"]
            .as_str()
            .context("HelloTrade symbol missing")?
            .to_owned();
        let channel = message["channel"]
            .as_str()
            .context("HelloTrade channel missing")?;
        let (payload, source_ms) = match channel {
            "orderbook" => {
                let bids = levels(&data["bids"], true)?;
                let asks = levels(&data["asks"], false)?;
                self.bbo = bids.first().zip(asks.first()).and_then(|(bid, ask)| {
                    (bid.price < ask.price).then_some((bid.price, ask.price))
                });
                (
                    Payload::Book { bids, asks },
                    data["timeStamp"]
                        .as_i64()
                        .context("book timestamp missing")?,
                )
            }
            "trades" => {
                let price = decimal(&data["price"])?;
                let quantity = decimal(&data["quantity"])?;
                let ts = data["timestamp"]
                    .as_i64()
                    .context("trade timestamp missing")?;
                let payload = if quantity == 0.0 {
                    self.snapshot_done = true;
                    Payload::SnapshotEnd
                } else {
                    ensure!(price > 0.0, "trade price must be positive");
                    if quantity < 0.0 {
                        Payload::Correction { price, quantity }
                    } else {
                        let snapshot = !self.snapshot_done;
                        let side = if snapshot {
                            None
                        } else {
                            self.infer_side(price)
                        };
                        Payload::Trade {
                            price,
                            quantity,
                            side,
                            snapshot,
                        }
                    }
                };
                (payload, ts)
            }
            "instruments" => (
                Payload::Instrument(
                    super::metadata::Instrument::parse(data).map_err(anyhow::Error::msg)?,
                ),
                0,
            ),
            _ => bail!("unsupported HelloTrade channel {channel}"),
        };
        ensure!(source_ms >= 0, "negative source timestamp");
        Ok(Event {
            timestamp_ns,
            source_timestamp_ns: source_ms
                .checked_mul(1_000_000)
                .context("source timestamp overflow")?,
            raw_symbol,
            sequence,
            session: session.into(),
            checkpoint: false,
            payload,
        })
    }
    fn infer_side(&mut self, price: f64) -> Option<Direction> {
        let side = match self.bbo {
            Some((_, ask)) if price >= ask => Some(Direction::Buy),
            Some((bid, _)) if price <= bid => Some(Direction::Sell),
            _ => self
                .last_trade
                .map(|(last, side)| {
                    if price > last {
                        Direction::Buy
                    } else if price < last {
                        Direction::Sell
                    } else {
                        side
                    }
                })
                .or_else(|| {
                    self.bbo.map(|(bid, ask)| {
                        if price >= (bid + ask) / 2.0 {
                            Direction::Buy
                        } else {
                            Direction::Sell
                        }
                    })
                }),
        };
        if let Some(side) = side {
            self.last_trade = Some((price, side));
        }
        side
    }
}
/// A count the venue never sends, or sends outside the range a level holds,
/// reads as unknown rather than failing the book: nothing prices against it,
/// and `None` is the state every level already takes once the feed changes
/// its quantity.
fn feed_levels(levels: &[Level]) -> Vec<FeedBookLevel> {
    levels
        .iter()
        .map(|l| {
            let order_count = l
                .number_of_orders
                .and_then(|count| u32::try_from(count).ok());
            FeedBookLevel::aggregate(l.price, l.quantity).with_order_count(order_count)
        })
        .collect()
}
fn decimal(value: &Value) -> Result<f64> {
    let number = value
        .as_str()
        .context("expected decimal string")?
        .parse::<f64>()?;
    ensure!(number.is_finite(), "non-finite HelloTrade number");
    Ok(number)
}
fn levels(value: &Value, descending: bool) -> Result<Vec<Level>> {
    let levels = value
        .as_array()
        .context("book side must be an array")?
        .iter()
        .map(|l| {
            let price = decimal(&l["price"])?;
            let quantity = decimal(&l["quantity"])?;
            ensure!(
                price > 0.0 && quantity > 0.0,
                "invalid HelloTrade book level"
            );
            let number_of_orders = l
                .get("numberOfOrders")
                .filter(|v| !v.is_null())
                .map(|v| {
                    let count = v
                        .as_str()
                        .context("order count must be a string")?
                        .parse::<i64>()?;
                    ensure!(count >= 0, "negative order count");
                    Ok::<_, anyhow::Error>(count)
                })
                .transpose()?;
            Ok(Level {
                price,
                quantity,
                number_of_orders,
            })
        })
        .collect::<Result<Vec<_>>>()?;
    ensure!(
        levels.windows(2).all(|w| if descending {
            w[0].price > w[1].price
        } else {
            w[0].price < w[1].price
        }),
        "unordered or duplicate HelloTrade levels"
    );
    Ok(levels)
}
