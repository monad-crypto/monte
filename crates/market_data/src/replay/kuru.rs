use super::continuation::ReplayContinuation;
use crate::avro_files::{
    discover_avro_files, discover_avro_files_at_or_before, ensure_avro_files_cover_end,
    ensure_avro_files_cover_start,
};
use crate::kuru::normalize::{
    KuruBookEventKind, KuruBookState, KuruIncrementalAction, KuruOrderCanceledAction,
    KuruOrderCreatedAction, KuruRestingOrder, KuruTradeAction,
};
use crate::replay::avro_cursor::read_records;
use algo_mm_core::{InstrumentId, Side, Timestamp};
use algo_mm_engine::{KuruSourceEventType, MarketDataPacket};
use algo_mm_feed::BlockchainAttrs;
use anyhow::{Context, Result, anyhow, bail};
use apache_avro::{Reader, types::Value as AvroValue};
use serde::Deserialize;
use std::{
    fs::{self, File},
    path::{Path, PathBuf},
};

use super::{
    ChainPosition, array_field, blockchain_attrs, canonical_market_data_config_path,
    collect_packets, decimal_field, decimal_to_f64, fixed_hex_field, is_after_seed_position,
    long_field, optional_chain_position, optional_long_field, record_fields,
    replay_incremental_start_ns, side_field, union_record_field,
};
#[cfg(feature = "profiling")]
use super::{HistoricalReplayProfile, record_replay_avro_read, replay_profile_start};

pub(crate) struct KuruHistoricalSource {
    markets: Vec<KuruMarketConfig>,
}

impl KuruHistoricalSource {
    pub(crate) fn new(market_data_config: Option<PathBuf>) -> Result<Self> {
        let config = KuruMarketDataConfigFile::load(market_data_config)?;
        if config.markets.is_empty() {
            bail!("market data config must contain at least one market");
        }
        Ok(Self {
            markets: config
                .markets
                .into_iter()
                .map(|market| {
                    Ok(KuruMarketConfig {
                        symbol: market.symbol,
                        address: normalize_address(&market.address)?,
                    })
                })
                .collect::<Result<Vec<_>>>()?,
        })
    }

    pub(crate) fn load_packets(
        &self,
        market_data_root: &Path,
        instrument: &InstrumentId,
        start_ns: Timestamp,
        end_ns: Timestamp,
        require_end_coverage: bool,
        continuation: Option<&mut ReplayContinuation>,
        #[cfg(feature = "profiling")] mut profile: Option<&mut HistoricalReplayProfile>,
    ) -> Result<Vec<MarketDataPacket>> {
        let continuing = continuation.as_ref().is_some_and(|state| state.initialized);
        let market = self.market_for_instrument(instrument)?;
        let start_ns_i64 = i64::try_from(start_ns).context("start_ts exceeds i64")?;
        let end_ns_i64 = i64::try_from(end_ns).context("end_ts exceeds i64")?;
        // Preserve Avro replay order: use one seed snapshot, then consume
        // incremental records in their file order without timestamp sorting.
        #[cfg(feature = "profiling")]
        let snapshot_read_start = replay_profile_start(profile.as_deref());
        let seed_snapshot = if continuing {
            None
        } else {
            self.latest_snapshot(market_data_root, &market.address, start_ns_i64)?
        };
        #[cfg(feature = "profiling")]
        record_replay_avro_read(
            profile.as_deref_mut(),
            snapshot_read_start,
            usize::from(seed_snapshot.is_some()),
        );
        let seed_position = seed_snapshot
            .as_ref()
            .and_then(|snapshot| snapshot.chain_position);
        let snapshot_start_ns = seed_snapshot
            .as_ref()
            .map(|snapshot| snapshot.timestamp_ns)
            .unwrap_or(start_ns_i64);
        let incremental_start_ns = replay_incremental_start_ns(seed_position, snapshot_start_ns);

        let mut local_state = KuruBookState::default();
        let book = match continuation {
            Some(state) => state.book::<KuruBookState>(),
            None => &mut local_state,
        };
        let mut packets = Vec::new();
        #[cfg(feature = "profiling")]
        let seed_normalize_start = replay_profile_start(profile.as_deref());
        if let Some(raw_event) = seed_snapshot {
            let updates = book.apply_to_updates(
                raw_event.kind,
                raw_event.timestamp_ns,
                raw_event.blockchain_attrs,
                instrument.clone(),
            )?;
            if !updates.is_empty() {
                packets.push(MarketDataPacket::new(updates));
            }
        }
        #[cfg(feature = "profiling")]
        if let (Some(profile), Some(seed_normalize_start)) =
            (profile.as_deref_mut(), seed_normalize_start)
        {
            profile.record_packet_normalize(seed_normalize_start.elapsed());
        }

        let mut raw_events = Vec::new();
        let dataset_name = format!("{instrument} incremental");
        #[cfg(feature = "profiling")]
        let raw_events_before = raw_events.len();
        #[cfg(feature = "profiling")]
        let incremental_read_start = replay_profile_start(profile.as_deref());
        self.read_incrementals(
            market_data_root,
            &market.address,
            incremental_start_ns,
            end_ns_i64,
            seed_position.is_some(),
            &dataset_name,
            require_end_coverage,
            &mut raw_events,
        )?;
        raw_events
            .retain(|event| is_after_seed_position(seed_position, event.blockchain_attrs.as_ref()));
        #[cfg(feature = "profiling")]
        record_replay_avro_read(
            profile.as_deref_mut(),
            incremental_read_start,
            raw_events.len().saturating_sub(raw_events_before),
        );
        packets.extend(collect_packets(
            raw_events,
            |event| event.timestamp_ns,
            i64::MAX,
            |event| {
                book.apply_to_updates(
                    event.kind,
                    event.timestamp_ns,
                    event.blockchain_attrs,
                    instrument.clone(),
                )
            },
            #[cfg(feature = "profiling")]
            profile.as_deref_mut(),
        )?);
        Ok(packets)
    }

    fn latest_snapshot(
        &self,
        market_data_root: &Path,
        market_address: &str,
        target_ns: i64,
    ) -> Result<Option<KuruRawBookEvent>> {
        let mut latest = None;
        let partition_root =
            market_data_partition_root(market_data_root, "snapshot", market_address);
        for path in discover_avro_files_at_or_before(&partition_root, target_ns)? {
            read_latest_snapshot_file(&path, i64::MIN, target_ns, &mut latest)?;
            if latest.is_some() {
                break;
            }
        }
        Ok(latest)
    }

    fn read_incrementals(
        &self,
        market_data_root: &Path,
        market_address: &str,
        start_ns: i64,
        end_ns: i64,
        require_start_coverage: bool,
        dataset_name: &str,
        require_end_coverage: bool,
        events: &mut Vec<KuruRawBookEvent>,
    ) -> Result<()> {
        let partition_root =
            market_data_partition_root(market_data_root, "incremental", market_address);
        let paths = discover_avro_files(&partition_root, start_ns, end_ns)?;
        if require_start_coverage {
            ensure_avro_files_cover_start(&paths, start_ns, dataset_name)?;
        }
        if require_end_coverage {
            ensure_avro_files_cover_end(&paths, end_ns, dataset_name)?;
        }
        for path in paths {
            read_incremental_file(&path, start_ns, end_ns, events)?;
        }
        Ok(())
    }

    fn market_for_instrument(&self, instrument: &InstrumentId) -> Result<&KuruMarketConfig> {
        self.markets
            .iter()
            .find(|market| market.instrument() == instrument.as_str())
            .ok_or_else(|| anyhow!("no Kuru market configured for instrument {instrument}"))
    }
}

#[derive(Default, Deserialize)]
struct KuruMarketDataConfigFile {
    #[serde(default)]
    markets: Vec<KuruMarketDataConfigMarket>,
}

impl KuruMarketDataConfigFile {
    fn load(path: Option<PathBuf>) -> Result<Self> {
        let path =
            path.unwrap_or_else(|| canonical_market_data_config_path("kuru-market-data.json"));
        let raw = fs::read_to_string(&path)
            .with_context(|| format!("failed to read config {}", path.display()))?;
        serde_json::from_str(&raw)
            .with_context(|| format!("failed to parse config {}", path.display()))
    }
}

#[derive(Deserialize)]
struct KuruMarketDataConfigMarket {
    symbol: String,
    address: String,
}

struct KuruMarketConfig {
    symbol: String,
    address: String,
}

impl KuruMarketConfig {
    fn instrument(&self) -> String {
        format!("KURU.{}", self.symbol.replace('/', "").to_ascii_uppercase())
    }
}

#[derive(Clone, Debug)]
struct KuruRawBookEvent {
    timestamp_ns: i64,
    blockchain_attrs: Option<BlockchainAttrs>,
    chain_position: Option<ChainPosition>,
    kind: KuruBookEventKind,
}

fn read_latest_snapshot_file(
    path: &Path,
    start_ns: i64,
    target_ns: i64,
    latest: &mut Option<KuruRawBookEvent>,
) -> Result<()> {
    let file = File::open(path).with_context(|| format!("failed to open {}", path.display()))?;
    let reader = Reader::new(file).with_context(|| format!("failed to read {}", path.display()))?;
    for value in reader {
        let value = value.with_context(|| format!("failed to decode {}", path.display()))?;
        let fields = record_fields(&value)?;
        let timestamp_ns = long_field(fields, "snapshotTimestampNs")?;
        if timestamp_ns < start_ns {
            continue;
        }
        if timestamp_ns > target_ns {
            break;
        }
        let mut orders = Vec::new();
        orders.extend(snapshot_orders(array_field(fields, "bids")?, Side::Buy)?);
        orders.extend(snapshot_orders(array_field(fields, "asks")?, Side::Sell)?);
        *latest = Some(KuruRawBookEvent {
            timestamp_ns,
            blockchain_attrs: None,
            chain_position: optional_chain_position(fields)?,
            kind: KuruBookEventKind::Snapshot { orders },
        });
    }
    Ok(())
}

fn snapshot_orders(values: &[AvroValue], side: Side) -> Result<Vec<KuruRestingOrder>> {
    let mut orders = Vec::new();
    for value in values {
        let fields = record_fields(value)?;
        orders.push(KuruRestingOrder {
            order_id: long_field(fields, "orderId")?,
            side,
            price: decimal_to_f64(fields, "price", 6)?,
            size: decimal_to_f64(fields, "size", 6)?,
        });
    }
    Ok(orders)
}

fn read_incremental_file(
    path: &Path,
    start_ns: i64,
    end_ns: i64,
    events: &mut Vec<KuruRawBookEvent>,
) -> Result<()> {
    read_records(path, |value| {
        let fields = record_fields(&value)?;
        let timestamp_ns = long_field(fields, "timestampNs")?;
        if timestamp_ns < start_ns || timestamp_ns >= end_ns {
            return Ok(());
        }
        let blockchain_attrs = blockchain_attrs(fields)?;
        events.push(KuruRawBookEvent {
            timestamp_ns,
            chain_position: Some(ChainPosition::from_attrs(&blockchain_attrs)),
            blockchain_attrs: Some(blockchain_attrs),
            kind: KuruBookEventKind::Incremental {
                action: incremental_action(fields)?,
            },
        });
        Ok(())
    })
}

fn incremental_action(fields: &[(String, AvroValue)]) -> Result<KuruIncrementalAction> {
    let (payload_index, payload_fields) = union_record_field(fields, "payload")?;
    match payload_index {
        0 => {
            let source_event_type = source_event_type_field(fields, payload_index)?;
            Ok(KuruIncrementalAction::OrderCreated(
                KuruOrderCreatedAction {
                    source_event_type,
                    resting_order: KuruRestingOrder {
                        order_id: long_field(payload_fields, "orderId")?,
                        side: side_field(payload_fields, "side")?,
                        price: decimal_to_f64(payload_fields, "price", 6)?,
                        size: decimal_to_f64(payload_fields, "size", 6)?,
                    },
                    owner: fixed_hex_field(payload_fields, "owner")?,
                    price_raw: long_field(payload_fields, "priceRaw")?,
                    size_raw: decimal_string_field(payload_fields, "sizeRaw")?,
                    flipped_id: optional_long_field(payload_fields, "flippedId")?.unwrap_or(0),
                    flipped_price_raw: optional_long_field(payload_fields, "flippedPriceRaw")?
                        .unwrap_or(0),
                    flipped_price: optional_decimal_to_f64(payload_fields, "flippedPrice", 6)?
                        .unwrap_or(0.0),
                },
            ))
        }
        1 => Ok(KuruIncrementalAction::OrderCanceled(
            KuruOrderCanceledAction {
                order_id: long_field(payload_fields, "orderId")?,
                side: side_field(payload_fields, "side")?,
                price: decimal_to_f64(payload_fields, "price", 6)?,
                owner: fixed_hex_field(payload_fields, "owner")?,
                price_raw: long_field(payload_fields, "priceRaw")?,
                size_raw: decimal_string_field(payload_fields, "sizeRaw")?,
                size: decimal_to_f64(payload_fields, "size", 6)?,
            },
        )),
        2 => Ok(KuruIncrementalAction::Trade(KuruTradeAction {
            order_id: long_field(payload_fields, "orderId")?,
            taker_side: side_field(payload_fields, "side")?,
            price: decimal_to_f64(payload_fields, "price", 6)?,
            maker: fixed_hex_field(payload_fields, "maker")?,
            taker: fixed_hex_field(payload_fields, "taker")?,
            price_raw: decimal_string_field(payload_fields, "priceRaw")?,
            filled_size_raw: decimal_string_field(payload_fields, "filledSizeRaw")?,
            filled_size: decimal_to_f64(payload_fields, "filledSize", 6)?,
            remaining_size_raw: decimal_string_field(payload_fields, "remainingSizeRaw")?,
            remaining_size: decimal_to_f64(payload_fields, "remainingSize", 6)?,
            notional: decimal_to_f64(payload_fields, "notional", 6)?,
        })),
        other => bail!("unsupported Kuru incremental payload union index {other}"),
    }
}

fn source_event_type_field(
    fields: &[(String, AvroValue)],
    payload_index: u32,
) -> Result<KuruSourceEventType> {
    let Some(value) = fields
        .iter()
        .find_map(|(field_name, value)| (field_name == "sourceEventType").then_some(value))
    else {
        return Ok(match payload_index {
            0 => KuruSourceEventType::OrderCreated,
            1 => KuruSourceEventType::OrderCanceled,
            2 => KuruSourceEventType::Trade,
            _ => bail!("unsupported Kuru payload union index {payload_index}"),
        });
    };
    let AvroValue::Enum(_, symbol) = value else {
        bail!("field sourceEventType expected enum, got {value:?}");
    };
    match symbol.as_str() {
        "OrderCreated" => Ok(KuruSourceEventType::OrderCreated),
        "FlipOrderCreated" => Ok(KuruSourceEventType::FlipOrderCreated),
        "FlippedOrderCreated" => Ok(KuruSourceEventType::FlippedOrderCreated),
        "OrderCanceled" => Ok(KuruSourceEventType::OrderCanceled),
        "Trade" => Ok(KuruSourceEventType::Trade),
        other => bail!("unsupported Kuru sourceEventType {other}"),
    }
}

fn decimal_string_field(fields: &[(String, AvroValue)], name: &str) -> Result<String> {
    Ok(decimal_field(fields, name)?.to_str_radix(10))
}

fn optional_decimal_to_f64(
    fields: &[(String, AvroValue)],
    name: &str,
    scale: i32,
) -> Result<Option<f64>> {
    if fields.iter().any(|(field_name, _)| field_name == name) {
        decimal_to_f64(fields, name, scale).map(Some)
    } else {
        Ok(None)
    }
}

fn market_data_partition_root(
    market_data_root: &Path,
    dataset: &str,
    market_address: &str,
) -> PathBuf {
    market_data_root
        .join("kuru")
        .join(dataset)
        .join(market_address)
}

fn normalize_address(value: &str) -> Result<String> {
    let raw = value.trim_start_matches("0x");
    let bytes = hex::decode(raw).with_context(|| format!("invalid hex address {value}"))?;
    if bytes.len() != 20 {
        bail!("expected 20 byte address, got {} for {value}", bytes.len());
    }
    Ok(format!("0x{}", hex::encode(bytes)))
}

#[cfg(test)]
mod tests {
    use super::*;
    use algo_mm_engine::{MarketDataUpdatePayload, TradeOrderUpdate};

    #[test]
    fn trade_preserves_active_order_side_when_event_side_is_taker_side() {
        let mut book = KuruBookState::default();
        book.insert_order(KuruRestingOrder {
            order_id: 61722943,
            side: Side::Sell,
            price: 0.021063,
            size: 24_976.270219,
        });

        let updates = book
            .apply_incremental_action(
                KuruIncrementalAction::Trade(KuruTradeAction {
                    order_id: 61722943,
                    taker_side: Side::Buy,
                    price: 0.021063,
                    maker: "0xd0f8a6422ccdd812f29d8fb75cf5fcd41483badc".to_string(),
                    taker: "0xdc5166f35250d36b2151036e9e7c6390e0eee552".to_string(),
                    price_raw: "21063000000000000".to_string(),
                    filled_size_raw: "57976810886179".to_string(),
                    filled_size: 5_797.6810886179,
                    remaining_size_raw: "191785891304365".to_string(),
                    remaining_size: 19_178.5891304365,
                    notional: 122.116557,
                }),
                1,
                None,
                InstrumentId::from("KURU.MONUSDC"),
            )
            .unwrap();

        assert_eq!(updates.len(), 1);
        let book_update = updates[0].as_book_update().unwrap();
        assert_eq!(book_update.side, Side::Sell);
        assert_eq!(book_update.price, 0.021063);
        assert_eq!(book_update.qty_before, 24_976.270219);
        assert_eq!(book_update.qty_after, 19_178.5891304365);
        let order_book_update = updates[0].as_order_book_update().unwrap();
        assert_eq!(order_book_update.order_qty_after, 19_178.5891304365);

        let trade_update = updates[0].as_trade_update().unwrap();
        assert_eq!(trade_update.side, Side::Buy);

        let MarketDataUpdatePayload::TradeOrder(TradeOrderUpdate::Kuru(update)) =
            &updates[0].payload
        else {
            panic!("expected Kuru TradeOrderUpdate");
        };
        assert_eq!(update.maker_side, Side::Sell);
        assert_eq!(update.taker_side, Side::Buy);
    }
}
